/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package managed

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the control plane's delete flow. Deleting the control plane deletes the IBM cluster, and IBM's DELETE
// cascades to every worker pool, so the flow first waits until no worker pool of the Cluster is left; in a Cluster
// deletion CAPI has already removed them, and only a control plane deleted on its own ever waits here. The IBM
// cluster to delete is the one DecideBinding binds in delete mode: never a same-named cluster CAPIBM cannot prove it
// created. Nothing in this flow is Terminal: every answer either removes the finalizer or is checked again later, and
// a human-needed state keeps the finalizer with a condition that names the way out.

// The events of the delete flow.
const (
	// EventReasonLeftoverResources is the Warning event, once the IBM cluster is gone, that names the VPC resources IKS
	// leaves behind and says what happened to the cluster's storage (LeftoverResourcesMessage).
	EventReasonLeftoverResources = "LeftoverResources"
	// EventReasonIBMClusterNotDeleted is the Warning event that names a same-named IBM cluster the deletion leaves alone,
	// because CAPIBM cannot prove it created it for this Cluster (DecideBinding rows 7 and 10).
	EventReasonIBMClusterNotDeleted = "IBMClusterNotDeleted"
)

// cpDeleteMaxNamedWorkers bounds the pool names in the WaitingForWorkersDeletion message, so that a Cluster with many
// pools does not produce an oversized condition.
const cpDeleteMaxNamedWorkers = 5

// ReconcileDelete runs the delete flow for a control plane whose deletion is not part of clusterctl move (the
// controller removes the finalizer for that without calling the scope). It reports progress in the Deleting
// condition (True, with the specific reason) and Available (False, Deleting). ctx is the reconcile context.
//
// It returns the outcome of the step and whether the finalizer may be removed: true once no IBM cluster of this control
// plane is left (nothing to delete, or IBM reports the cluster gone after CAPIBM's DELETE), or the cluster cannot be
// one of this control plane's. The finalizer stays while the IBM cluster may exist and CAPIBM cannot delete it.
func (s *ControlPlaneScope) ReconcileDelete(ctx context.Context) (Outcome, bool) {
	// Of the reconciles of a run of 404 answers, only consecutive checks of the stored kubeconfig make up the grace
	// period: every return below that did not check ends the series. A pause never reaches this method and ends it in
	// cpNotFoundSince; time without any reconcile is seen by nothing and counts (DecideNotFoundProbe).
	defer s.endNotFoundSeriesUnlessChecked()
	cp := s.ControlPlane
	s.setAvailable(controlplanev1.IBMCloudManagedControlPlaneAvailableDeletingReason, "The control plane is being deleted")
	if NoIBMClusterCanExist(cp) {
		// NoIBMClusterCanExist, the same test the admission webhooks apply to a delete: CAPIBM never sent a create for this
		// control plane and never bound it, so its deletion cannot leave an IBM cluster behind, and a same-named IBM cluster
		// is never this control plane's (DecideBinding rows 7 and 10). The finalizer goes whatever IBM answers, so that a
		// control plane that never reached IBM can be deleted even when its credentials or its IBMCloudManagedCluster are
		// broken; the lookup only names a same-named cluster.
		s.warnSameNamedCluster(ctx)
		return Done(), true
	}

	workers, err := s.workersBlockingDelete(ctx)
	if err != nil {
		return s.deleteTransient(Transient(err), "CAPIBM could not list the worker pools of the Cluster; it retries"), false
	}
	if len(workers) > 0 {
		s.setDeleting(controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason, cpWorkersMessage(workers, s.Cluster.Name))
		return NotDone(IntervalDelete, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason), false
	}

	infra, err := s.loadInfraCluster(ctx)
	var configErr *controlPlaneConfigError
	if err != nil && !errors.As(err, &configErr) {
		return s.deleteTransient(Transient(err), fmt.Sprintf("CAPIBM could not read %s; it retries", s.infraRefName())), false
	}
	if infra == nil {
		return s.deleteWithoutInfraCluster()
	}

	name, err := EffectiveClusterName(cp.Spec.IBMCloudClusterName, s.Cluster.Name)
	if err != nil {
		// No IBM cluster can carry a name IBM refuses: CAPIBM never sent a create for it, and every binding row checks the
		// name, so this control plane was never bound to an IBM cluster.
		return Done(), true
	}
	clients, err := s.ibm(ctx)
	if err != nil {
		return s.deleteTransient(Transient(err), "CAPIBM cannot resolve the IBM Cloud credentials of this control plane; the "+
			"controller log names the cause"), false
	}
	decision, err := s.decideBinding(ctx, clients, name, true)
	if err != nil {
		return s.deleteCallProblem(ctx, err), false
	}
	return s.actOnDeleteBinding(ctx, clients, decision, name)
}

// deleteWithoutInfraCluster handles a deletion whose IBMCloudManagedCluster is gone. Without it, CAPIBM has neither
// the identity holder nor the resource group of the candidate checks, so it cannot prove which IBM cluster to delete.
// ReconcileDelete has already removed the finalizer of a control plane that cannot have an IBM cluster
// (NoIBMClusterCanExist), so here one may exist: the finalizer stays, with no IBM call.
func (s *ControlPlaneScope) deleteWithoutInfraCluster() (Outcome, bool) {
	reason := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason
	s.setDeleting(reason, fmt.Sprintf("%s is gone; CAPIBM needs its resource group to prove which IBM cluster to delete; "+
		"re-apply it from its manifest with the same spec.resourceGroup.id, the IBM cluster's resource group, which CAPIBM "+
		"sends with every lookup, or remove the finalizer %s by hand to orphan the IBM cluster", s.infraRefName(),
		controlplanev1.IBMCloudManagedControlPlaneFinalizer))
	return NotDone(IntervalDelete, reason), false
}

// actOnDeleteBinding carries out a delete-mode binding decision.
// A decision that names no ID IBM answered with 404 (BindingDecision.NotFoundID is set for rows 3 and 4 only) ends a run
// of 404 answers whose stored kubeconfig was checked: its record goes (forgetClusterNotFound), so that a later 404
// starts a new run with its own grace period.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - decision is DecideBinding's answer in delete mode.
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) actOnDeleteBinding(ctx context.Context, clients *controlPlaneClients, decision BindingDecision,
	name string) (Outcome, bool) {
	if decision.NotFoundID == "" {
		s.forgetClusterNotFound()
	}
	switch decision.Action {
	case BindingKnown:
		return s.deleteKnownCluster(ctx, clients, decision)
	case BindingWait:
		// Row 3 or 9: a create of CAPIBM's may still show up; DeleteLookupGracePeriod bounds both in delete mode. Row 2w or
		// 5w: the proof of possession waits for IBM to report the URL spec.endpoints.management selects; the cluster is not
		// proven yet (OwnershipNotProven), so nothing is deleted and the finalizer stays until the proof has run.
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		if decision.Reason == controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason {
			reason = controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		}
		s.setDeleting(reason, decision.Message)
		return NotDone(IntervalDelete, reason), false
	case BindingNothingToDelete:
		s.recordPossiblyQueuedCreate(name)
		return Done(), true
	case BindingTerminal:
		return s.deleteUnprovenCluster(ctx, clients, decision, name)
	default:
		return Transient(fmt.Errorf("managed: binding decision %q (row %s) has no action in the delete flow (programming error)",
			decision.Action, decision.Row)), false
	}
}

// deleteUnprovenCluster handles a terminal binding decision in delete mode: the finalizer stays while the cluster may
// be this control plane's (PossibleOwnClusterFound, BindingMismatch, OwnershipNotProven), and goes when it cannot be
// (a cluster that is gone, or a same-named cluster with neither a create attempt of unknown outcome nor the recorded
// spec.controlPlaneEndpoint, which rows 5b and 7b keep the finalizer for). Each kept finalizer's message names the ways
// out that can change the decision.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - decision is a BindingTerminal decision.
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) deleteUnprovenCluster(ctx context.Context, clients *controlPlaneClients, decision BindingDecision,
	name string) (Outcome, bool) {
	finalizer := controlplanev1.IBMCloudManagedControlPlaneFinalizer
	switch decision.Reason {
	case controlplanev1.IBMCloudManagedControlPlaneDeletingPossibleOwnClusterFoundReason:
		s.setDeleting(decision.Reason, decision.Message)
		return NotDone(IntervalTerminalRecheck, decision.Reason), false
	case controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedBindingMismatchReason:
		// Row 1b is decided from status.clusterID and IBM's answer alone; no kubeconfig Secret and no proof enter it, so
		// a fresh admin kubeconfig changes nothing. The decision changes only when the cluster is deleted in IBM Cloud
		// (a later check then finds it gone, row 4), or the finalizer goes by hand.
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		s.setDeleting(reason, decision.Message+fmt.Sprintf("; CAPIBM never deletes it. Check it in IBM Cloud: if it belongs to "+
			"this Cluster, delete it there, and CAPIBM removes the finalizer once it finds the cluster gone; otherwise remove "+
			"the finalizer %s by hand, which leaves the IBM cluster alone", finalizer))
		return NotDone(IntervalTerminalRecheck, reason), false
	case controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason:
		// Row 2b is decided by the proof of possession with the kubeconfig Secret's credential, so a fresh admin
		// kubeconfig of that cluster can still bind and then delete it. Rows 5b and 7b, a same-named cluster with the
		// recorded endpoint that CAPIBM cannot prove, are decided in delete mode only, and their messages name their own
		// ways out (endpointCandidateNotProven). Every one keeps the finalizer and is decided again at the recheck, so a
		// proof that failed because the API server did not answer runs again.
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		message := decision.Message
		if decision.Row == "2b" {
			message += fmt.Sprintf("; CAPIBM never deletes it: put a fresh admin kubeconfig (ibmcloud ks cluster config "+
				"--admin) into the kubeconfig Secret, or remove the finalizer %s by hand to orphan the IBM cluster", finalizer)
		}
		s.setDeleting(reason, message)
		return NotDone(IntervalTerminalRecheck, reason), false
	case controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason:
		if decision.Row == "4" {
			// The lookup sent the IBMCloudManagedCluster's resource group, which differs from the cluster's after a
			// re-pointed Cluster.spec.infrastructureRef: IBM's account-wide listing, which sends none, must not show the
			// cluster alive.
			if outcome, kept := s.keepWhileListedAlive(ctx, clients, decision.NotFoundID); kept {
				return outcome, false
			}
			// A known ID that IBM answers with 404 is gone only if its stored kubeconfig no longer authenticates: the 404 may
			// only mean that the credentials cannot see the cluster.
			if outcome, kept := s.keepWhileKubeconfigAuthenticates(ctx, clients); kept {
				return outcome, false
			}
			s.reportGoneCluster(ctx, clients, name)
		}
		if decision.Row == "8" {
			// The endpoint says a cluster existed, and the lookup by name sent the IBMCloudManagedCluster's resource group,
			// which IBM answers with 404 alike for a cluster that is gone and a live one of another group (observed on IBM
			// Cloud 2026-11-29): the account-wide listing must not show a cluster of that name alive.
			if outcome, kept := s.keepWhileNameListedAlive(ctx, clients, name); kept {
				return outcome, false
			}
			s.recordEndpointClusterNotListed(name)
		}
		return Done(), true
	default:
		// Row 7 without an attempt of unknown outcome and without spec.controlPlaneEndpoint evidence (rows 5b and 7b): a
		// same-named cluster CAPIBM cannot prove it created.
		if decision.Cluster != nil {
			s.recordNotDeleted(decision.Cluster)
		}
		return Done(), true
	}
}

// keepWhileListedAlive keeps the finalizer of a deleting control plane after binding row 4, a lookup by ID that IBM
// answered with 404, while IBM's account-wide cluster listing still shows that cluster alive. The lookup sent
// spec.resourceGroup.id of the IBMCloudManagedCluster as X-Auth-Resource-Group, as every request that names a cluster
// must, and that group is not the cluster's when Cluster.spec.infrastructureRef was pointed at an IBMCloudManagedCluster
// of another resource group; IBM then answers 404 G0004 for a live cluster, exactly as for a cluster that is gone
// (observed on IBM Cloud 2026-11-29 for a group the credentials cannot see, see assumptions.go "Binding:"), and removing
// the finalizer would leave it running unmanaged and billed. The listing names no cluster, so it carries no resource
// group and shows the clusters of every resource group the credentials can see (IBM's API description; observed on IBM
// Cloud 2026-11-29 to answer with every cluster of credentials scoped to one group; not yet verified across resource
// groups). A listed cluster that IBM is not deleting (any
// state but deleting, deleted and aborted; delete_failed is a cluster IBM could not delete) keeps the finalizer with
// OwnershipNotProven, and no DELETE is sent: CAPIBM never deletes a cluster outside the resource group of the
// IBMCloudManagedCluster it works with. The message names where IBM lists the cluster and the ways out. kept is false
// when IBM does not list the cluster or lists it as being deleted; the deletion then goes on as before. A failed listing
// keeps the finalizer and is reported like every other IBM call of the delete flow (deleteCallProblem).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - clusterID is the ID IBM answered with 404 (BindingDecision.NotFoundID).
func (s *ControlPlaneScope) keepWhileListedAlive(ctx context.Context, clients *controlPlaneClients, clusterID string) (Outcome, bool) {
	listed, err := clients.kubernetes.ListClusters(ctx)
	if err != nil {
		return s.deleteCallProblem(ctx, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpListClusters,
			action: "listing the IBM clusters of the account to check whether IBM cluster " + clusterID + " is gone", err: err}), true
	}
	index := slices.IndexFunc(listed, func(c kubernetesservice.ListedCluster) bool { return c.ID == clusterID })
	if index < 0 {
		return Outcome{}, false
	}
	c := listed[index]
	switch c.State {
	case ibmStateDeleting, ibmStateDeleted, ibmStateAborted:
		return Outcome{}, false
	}
	reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
	finalizer := controlplanev1.IBMCloudManagedControlPlaneFinalizer
	group := s.InfraCluster.Spec.ResourceGroup.ID
	if c.ResourceGroupID == "" || c.ResourceGroupID == group {
		// IBM's two answers disagree (getCluster 404, the listing alive): most likely a read lag between them. The cluster
		// is not gone, so the check is repeated at the delete cadence.
		s.setDeleting(reason, fmt.Sprintf("IBM Cloud answers 404 for IBM cluster %s in resource group %s, but its listing of "+
			"the account still shows the cluster (resource group %q, state %s); CAPIBM counts a cluster as gone only once "+
			"IBM no longer lists it alive, so it keeps the finalizer %s, sends no DELETE and checks again", clusterID, group,
			c.ResourceGroupID, c.State, finalizer))
		return NotDone(IntervalDelete, reason), true
	}
	s.setDeleting(reason, fmt.Sprintf("IBM Cloud answers 404 for IBM cluster %s in resource group %s, spec.resourceGroup.id "+
		"of %s, but lists it in resource group %s (state %s), so the cluster is not gone; CAPIBM never deletes a cluster "+
		"outside the resource group of the IBMCloudManagedCluster that Cluster.spec.infrastructureRef names, and keeps the "+
		"finalizer %s. If that reference was pointed at another IBMCloudManagedCluster, point it back at the one with "+
		"spec.resourceGroup.id %s, and CAPIBM deletes the cluster; or delete the cluster in IBM Cloud, and CAPIBM removes "+
		"the finalizer once IBM no longer lists it alive; or remove the finalizer by hand, which leaves the IBM cluster alone",
		clusterID, group, s.infraRefName(), c.ResourceGroupID, c.State, finalizer, c.ResourceGroupID))
	return NotDone(IntervalTerminalRecheck, reason), true
}

// keepWhileNameListedAlive keeps the finalizer of a deleting control plane after binding row 8 (no cluster ID known,
// spec.controlPlaneEndpoint set, so an IBM cluster existed, and a lookup by name that IBM answered with 404) while IBM's
// account-wide cluster listing shows a cluster of that name alive. It is keepWhileListedAlive for a lookup by name: the
// lookup sent spec.resourceGroup.id of the IBMCloudManagedCluster, which is not the cluster's group after
// Cluster.spec.infrastructureRef was pointed at an IBMCloudManagedCluster of another group, and IBM answers such a
// lookup with 404 G0004 as for a cluster that is gone (observed on IBM Cloud 2026-11-29, by ID and by name, for a group
// the credentials cannot see). Without this check the finalizer went and left the live cluster, which binding row 5
// could have proven by its endpoint and deleted, running unmanaged and billed. The listing carries no resource group
// and shows the clusters of every group the credentials can see (IBM's API description; observed on IBM Cloud
// 2026-11-29 to answer with every cluster of credentials scoped to one group; not yet verified across resource groups,
// see assumptions.go "Binding:" for the fallback). A listed cluster of that name in any state but deleting, deleted and
// aborted keeps the finalizer with OwnershipNotProven and no DELETE is sent: CAPIBM never deletes a cluster outside the
// resource group of the IBMCloudManagedCluster it works with, and a name alone does not prove the cluster is this
// Cluster's, so the message names where IBM lists it and the ways out. kept is false when IBM lists no such cluster
// alive; the deletion then ends. A failed listing keeps the finalizer and is reported like every other IBM call of the
// delete flow (deleteCallProblem).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - name is the effective IBM cluster name the lookup used.
func (s *ControlPlaneScope) keepWhileNameListedAlive(ctx context.Context, clients *controlPlaneClients, name string) (Outcome, bool) {
	listed, err := clients.kubernetes.ListClusters(ctx)
	if err != nil {
		return s.deleteCallProblem(ctx, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpListClusters,
			action: "listing the IBM clusters of the account to check whether IBM cluster " + name + " is gone", err: err}), true
	}
	var alive []kubernetesservice.ListedCluster
	for _, c := range listed {
		switch {
		case c.Name != name:
		case c.State == ibmStateDeleting, c.State == ibmStateDeleted, c.State == ibmStateAborted:
		default:
			alive = append(alive, c)
		}
	}
	if len(alive) == 0 {
		return Outcome{}, false
	}
	slices.SortFunc(alive, func(a, b kubernetesservice.ListedCluster) int { return strings.Compare(a.ID, b.ID) })
	reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
	finalizer := controlplanev1.IBMCloudManagedControlPlaneFinalizer
	group := s.InfraCluster.Spec.ResourceGroup.ID
	described := make([]string, 0, len(alive))
	for _, c := range alive {
		described = append(described, fmt.Sprintf("ID %s in resource group %q, state %s", c.ID, c.ResourceGroupID, c.State))
	}
	if slices.ContainsFunc(alive, func(c kubernetesservice.ListedCluster) bool {
		return c.ResourceGroupID == "" || c.ResourceGroupID == group
	}) {
		// IBM's two answers disagree (the lookup by name 404, the listing alive in the same group): most likely a read lag
		// between them, so the check is repeated at the delete cadence.
		s.setDeleting(reason, fmt.Sprintf("IBM Cloud reports no cluster named %s in resource group %s, but its listing of "+
			"the account shows one (%s); CAPIBM counts the cluster as gone only once IBM no longer lists it alive, so it keeps "+
			"the finalizer %s, sends no DELETE and checks again", name, group, strings.Join(described, "; "), finalizer))
		return NotDone(IntervalDelete, reason), true
	}
	s.setDeleting(reason, fmt.Sprintf("spec.controlPlaneEndpoint is set, so an IBM cluster existed for this Cluster, and IBM "+
		"Cloud reports no cluster named %s in resource group %s, spec.resourceGroup.id of %s, but lists a cluster of that "+
		"name elsewhere (%s), so it may not be gone; CAPIBM never deletes a cluster outside the resource group of the "+
		"IBMCloudManagedCluster that Cluster.spec.infrastructureRef names, and keeps the finalizer %s. If that reference was "+
		"pointed at another IBMCloudManagedCluster, point it back at the one of the cluster's resource group, and CAPIBM "+
		"proves the cluster by its endpoint and deletes it; or delete the cluster in IBM Cloud, and CAPIBM removes the "+
		"finalizer once IBM no longer lists it alive; or, if that cluster is not this Cluster's, remove the finalizer by "+
		"hand, which leaves it alone", name, group, s.infraRefName(), strings.Join(described, "; "), finalizer))
	return NotDone(IntervalTerminalRecheck, reason), true
}

// recordEndpointClusterNotListed emits the IBMClusterNotDeleted Warning when a deletion ends at binding row 8 (no
// cluster ID known, spec.controlPlaneEndpoint set) because IBM lists no cluster of the effective name alive in any
// resource group the credentials can see (keepWhileNameListedAlive): the endpoint says that an IBM cluster existed for
// this Cluster, and CAPIBM deleted none, so the event names what to look for should the cluster still exist where these
// credentials cannot see it (another account, or a resource group they have no access to).
//
// Parameters:
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) recordEndpointClusterNotListed(name string) {
	s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeWarning, EventReasonIBMClusterNotDeleted,
		"spec.controlPlaneEndpoint (%s) says an IBM cluster existed for this Cluster, but IBM Cloud lists no cluster named "+
			"%s alive in any resource group these credentials can see, so CAPIBM deleted none; if the cluster still exists "+
			"where these credentials cannot see it, delete it in IBM Cloud", bindingEndpoint(s.ControlPlane.Spec.ControlPlaneEndpoint),
		name)
}

// deleteKnownCluster deletes the bound IBM cluster: it waits while IBM deletes it, never sends DELETE again for
// delete_failed, and otherwise records status.deletionRequestTime before it sends DELETE, at most once per
// DeleteReissueAfter. Each DELETE carries spec.deletion as it is when the DELETE is sent (deletionRequestOf): it asks
// IBM to keep the storage and the registry bucket unless the user asked for Delete. What it carries is recorded in
// status.deletionRequest in the same status write as the time, and the DELETE is built from that record
// (deleteOptions), so that the record and the request cannot differ and the LeftoverResources event can name what the
// DELETE carried even after spec.deletion changed. On VPC, IBM's DELETE never deletes VPC resources either way, which
// matters because CAPIBM only references the user's VPC.
// When row 1 found the cluster by its ID, IBM lists it, so status.createIntent is cleared as observe does in the normal
// flow: an intent left on record would make reportGoneCluster take a cluster that IBM listed, and someone else then
// deleted, for a create IBM may still have queued (recordQueuedCreate).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - decision is a BindingKnown decision.
func (s *ControlPlaneScope) deleteKnownCluster(ctx context.Context, clients *controlPlaneClients, decision BindingDecision) (Outcome, bool) {
	cp := s.ControlPlane
	c := decision.Cluster
	cp.Status.ClusterID = decision.ClusterID
	if decision.Row == "1" {
		cp.Status.CreateIntent = controlplanev1.CreateIntent{}
	}
	label := fmt.Sprintf("IBM cluster %s (ID %s)", c.Name, c.ID)
	waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
	requested := controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason

	switch c.State {
	case ibmStateDeleting, ibmStateDeleted, ibmStateAborted:
		s.setDeleting(waiting, fmt.Sprintf("IBM is deleting %s (state %s)", label, c.State))
		return NotDone(IntervalDelete, waiting), false
	case ibmStateDeleteFailed:
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingDeleteFailedReason
		s.setDeleting(reason, fmt.Sprintf("IBM reports %s in state %s; CAPIBM never sends DELETE again: open an IBM support case "+
			"for cluster %s, and remove the finalizer %s by hand once IBM has deleted it", label, c.State, c.ID,
			controlplanev1.IBMCloudManagedControlPlaneFinalizer))
		return NotDone(IntervalTerminalRecheck, reason), false
	}

	last, lastRequest := cp.Status.DeletionRequestTime, cp.Status.DeletionRequest
	if !last.IsZero() && s.params.Clock.Now().Before(last.Add(DeleteReissueAfter)) {
		s.setDeleting(requested, fmt.Sprintf("CAPIBM requested the deletion of %s at %s; IBM reports state %s", label,
			bindingTime(last.Time), c.State))
		return NotDone(IntervalDelete, requested), false
	}

	cp.Status.DeletionRequestTime = s.now()
	cp.Status.DeletionRequest = deletionRequestOf(cp)
	s.setDeleting(requested, fmt.Sprintf("CAPIBM requests the deletion of %s at %s", label, bindingTime(cp.Status.DeletionRequestTime.Time)))
	if err := s.persist(ctx); err != nil {
		// No DELETE without its time and its choices on record: the reissue delay is measured from the time, and the
		// LeftoverResources event names the choices.
		cp.Status.DeletionRequestTime, cp.Status.DeletionRequest = last, lastRequest
		return Transient(fmt.Errorf("recording the deletion request time and choices of %s before the DELETE: %w", label, err)), false
	}
	options := deleteOptions(cp.Status.DeletionRequest)
	if err := clients.kubernetes.DeleteCluster(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID, options); err != nil {
		return s.deleteCallFailed(ctx, clients, label, err), false
	}
	s.setDeleting(requested, fmt.Sprintf("CAPIBM requested the deletion of %s at %s; IBM reports state %s", label,
		bindingTime(cp.Status.DeletionRequestTime.Time), c.State))
	return NotDone(IntervalDelete, requested), false
}

// deleteCallFailed handles an error of DeleteCluster, which is never Terminal in the delete flow: 404 lets the next
// GetCluster decide; 400 or 409 most likely means IBM is already deleting the cluster or runs another operation on it
// (not yet verified against IBM Cloud), so CAPIBM waits, and the message of a DELETE that asked IBM to delete the
// registry bucket names the setting that drops that choice (registryBucketRefusalNote); the other classes follow the
// delete flow's call handling.
// IBM's 404 A0022 says nothing about the cluster: IBM does not find the resource group of the request, or the
// credentials cannot see it (observed on IBM Cloud 2026-11-29), which kubernetesservice classifies as
// ClassPermissionDenied, so it is reported as such (deleteCallProblem) instead of as a 404 of the cluster.
// Messages carry IBM's code only (cpIBMCode): a message that changed with IBM's incident ID would rewrite status on
// every reconcile; the controller log has IBM's whole answer.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - clients are this reconcile's IBM clients.
//   - label names the IBM cluster in messages.
//   - err is DeleteCluster's error.
func (s *ControlPlaneScope) deleteCallFailed(ctx context.Context, clients *controlPlaneClients, label string, err error) Outcome {
	callErr := &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpDeleteCluster, action: "deleting " + label, err: err}
	status := cpIBMStatus(err)
	if kubernetesservice.Classify(kubernetesservice.OpDeleteCluster, err) == kubernetesservice.ClassPermissionDenied {
		return s.deleteCallProblem(ctx, callErr)
	}
	switch status {
	case http.StatusNotFound:
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason
		s.setDeleting(reason, fmt.Sprintf("IBM answered the deletion of %s with HTTP 404; the next check decides whether it is gone", label))
		return NotDone(IntervalDelete, reason)
	case http.StatusBadRequest, http.StatusConflict:
		logIBMRefusal(ctx, callErr)
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		s.setDeleting(reason, fmt.Sprintf("IBM answered the deletion of %s with HTTP %d%s, most likely because it already deletes the "+
			"cluster or runs another operation on it; CAPIBM checks again%s", label, status, cpIBMCode(err),
			s.registryBucketRefusalNote()))
		return NotDone(IntervalDelete, reason)
	default:
		return s.deleteCallProblem(ctx, callErr)
	}
}

// registryBucketRefusalNote is the note that a DELETE IBM answered with 400 or 409 adds when that DELETE asked IBM to
// delete the registry bucket (status.deletionRequest.registryBucket Delete, deleteOpenShiftRegistryCOSBucket=true), and
// "" otherwise. CAPIBM sends that choice whatever the distribution, and what IBM answers to it for a cluster without a
// registry bucket (an IKS cluster today) is not verified (RegistryBucketOnDelete): should IBM refuse the DELETE for it,
// the generic text alone would keep the user waiting while CAPIBM sends the same DELETE every DeleteReissueAfter. So the
// note names the one setting the user can change to let the next DELETE through; it claims no cause, because a 400 or
// 409 can also mean that IBM already deletes the cluster.
func (s *ControlPlaneScope) registryBucketRefusalNote() string {
	if s.ControlPlane.Status.DeletionRequest.RegistryBucket != controlplanev1.RegistryBucketDelete {
		return ""
	}
	return "; the DELETE also asked IBM to delete the cluster's registry bucket (spec.deletion.registryBucket Delete, " +
		"deleteOpenShiftRegistryCOSBucket=true): if IBM refuses that for this cluster, for example because it has no " +
		"registry bucket, set spec.deletion.registryBucket to Retain or remove it, and the next DELETE asks for nothing " +
		"about the bucket"
}

// deleteCallProblem reports a failed IBM call of the delete flow. Unlike the normal flow nothing is Terminal: a 401
// rebuilds the identity's authenticator and retries at the steady interval, a 403 (or IBM's 404 A0022, whose message
// names the resource group, cpPermissionDeniedMessage) is PermissionDenied and is checked again at terminalRecheck, a
// 429 backs off, and anything else is retried. Messages carry IBM's code only: a message that changed with IBM's
// incident ID would rewrite status on every reconcile and re-trigger it; the controller log has IBM's whole answer.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - err is the failure.
func (s *ControlPlaneScope) deleteCallProblem(ctx context.Context, err error) Outcome {
	var callErr *controlPlaneCallError
	if !errors.As(err, &callErr) {
		return s.deleteTransient(Transient(err), "CAPIBM could not decide which IBM cluster to delete; it retries, and the "+
			"controller log names the cause")
	}
	permissionDenied := controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason
	identity := callErr.identity.Description
	switch kubernetesservice.Classify(callErr.op, callErr.err) {
	case kubernetesservice.ClassUnauthorized:
		logIBMRefusal(ctx, callErr)
		s.params.ClientBuilder.InvalidateAuthenticator(callErr.identity.Key)
		s.setDeleting(permissionDenied, cpUnauthorizedMessage(identity, callErr.action, callErr.err))
		return NotDone(IntervalSteadyState, permissionDenied)
	case kubernetesservice.ClassPermissionDenied:
		logIBMRefusal(ctx, callErr)
		s.setDeleting(permissionDenied, cpPermissionDeniedMessage(identity, callErr.action, cpIBMStatus(callErr.err),
			cpIBMCode(callErr.err), s.InfraCluster.Spec.ResourceGroup.ID))
		return NotDone(IntervalTerminalRecheck, permissionDenied)
	case kubernetesservice.ClassRateLimited:
		return s.deleteTransient(RateLimited(kubernetesservice.RateLimitBackoff(callErr.err)),
			fmt.Sprintf("IBM Cloud rate limited CAPIBM (HTTP 429) while %s; CAPIBM retries", callErr.action))
	default:
		return s.deleteTransient(Transient(callErr), fmt.Sprintf("CAPIBM could not complete %s%s; it retries, and the controller "+
			"log names the cause", callErr.action, cpIBMCode(callErr.err)))
	}
}

// deleteTransient returns outcome for a failure that a retry may fix. It keeps a Deleting reason that an earlier
// reconcile set, because a blip says nothing about the deletion; only when Deleting is not True yet (the first
// reconcile of the deletion) does it set WaitingForIBMDeletion with message, so that Deleting is True while deleting.
//
// Parameters:
//   - outcome is the step's outcome.
//   - message describes the failure.
func (s *ControlPlaneScope) deleteTransient(outcome Outcome, message string) Outcome {
	if !conditions.IsTrue(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition) {
		s.setDeleting(controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason, message)
	}
	return outcome
}

// reportGoneCluster reports binding row 4 in delete mode, an IBM cluster ID that IBM answers with 404, before the
// finalizer goes. What CAPIBM may say depends on where the ID came from:
//   - status.clusterID is CAPIBM's own record, so that cluster existed and IKS leaves its resources in the VPC whoever
//     deleted it (observed on IBM Cloud): the LeftoverResources Warning names them. The exception is a cluster IBM
//     accepted the create of (it returned the ID) but that CAPIBM never saw listed: status.createIntent still records
//     the attempt (row 1 clears it once IBM lists the cluster) and CAPIBM sent no DELETE. Such a create may still be
//     queued at IBM, so recordQueuedCreate names the ID to look for instead, and no leftovers are claimed for a cluster
//     that may never have existed.
//   - The cluster-id annotation of the kubeconfig Secret is untrusted (anyone in the namespace can write it, and it
//     survives a move without status): it proves no cluster, so no deletion is claimed and no resource is named.
//
// Unless CAPIBM's own DELETE preceded the 404 (status.deletionRequestTime, the later-poll case of the delete flow),
// this is row 4 proper, and a same-named IBM cluster in the resource group is named as not deleted
// (recordSameNamedCluster).
// It runs only once keepWhileKubeconfigAuthenticates found no stored CAPIBM kubeconfig of that ID that still authenticates
// (IBMClusterNotVisible keeps the finalizer otherwise).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) reportGoneCluster(ctx context.Context, clients *controlPlaneClients, name string) {
	cp := s.ControlPlane
	if cp.Status.ClusterID != "" {
		accepted, neverListed := (BindingInput{Intent: cp.Status.CreateIntent, Name: name}).latestAttempt()
		if neverListed && cp.Status.DeletionRequestTime.IsZero() {
			s.recordQueuedCreate(cp.Status.ClusterID, name, accepted)
		} else {
			s.recordLeftovers(cp.Status.ClusterID)
		}
	}
	if cp.Status.ClusterID == "" || cp.Status.DeletionRequestTime.IsZero() {
		s.recordSameNamedCluster(ctx, clients, name)
	}
}

// recordQueuedCreate emits an IBMClusterNotDeleted Warning event when a deletion ends at binding row 4 for a cluster
// whose create IBM accepted (it returned clusterID) but never listed, before DeleteLookupGracePeriod ran out. IBM
// documents no maximum delay before it lists a new cluster, and during an IBM incident a create it accepted can stay
// queued indefinitely (Confirmed by the IKS API team, 2026-11-23), so IBM may still create that cluster after the
// finalizer is gone; the event names the ID, the name, the resource group and the time of the accepted create, so that
// such a cluster can be found and deleted by hand, as recordPossiblyQueuedCreate does for a create without an ID.
//
// Parameters:
//   - clusterID is status.clusterID, the ID IBM returned for the accepted create.
//   - name is the effective IBM cluster name.
//   - accepted is the time of the accepted create request (status.createIntent).
func (s *ControlPlaneScope) recordQueuedCreate(clusterID, name string, accepted time.Time) {
	s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeWarning, EventReasonIBMClusterNotDeleted,
		"IBM accepted the create request CAPIBM sent at %s for cluster %s (ID %s) in resource group %s, but never listed "+
			"the cluster, and IBM Cloud reports no cluster %s now, so CAPIBM deleted none; IBM documents no maximum delay "+
			"before it lists a new cluster, and during an IBM incident a create can stay queued. If cluster %s appears in "+
			"that resource group later, it was created for this Cluster: delete it in IBM Cloud", bindingTime(accepted), name,
		clusterID, s.InfraCluster.Spec.ResourceGroup.ID, clusterID, clusterID)
}

// recordLeftovers emits the LeftoverResources Warning once the IBM cluster is gone. clusterID is the deleted cluster's
// ID, always status.clusterID: CAPIBM never names leftovers of a cluster it has no record of.
//
// What the event says about the cluster's data depends on whether CAPIBM sent a DELETE. status.deletionRequestTime is
// recorded before every DELETE and kept when the DELETE fails, whatever IBM answers (400, 401, 403, 404, 409, 429, 5xx)
// and when the call times out, so it proves only that CAPIBM sent one, not that IBM accepted it: a refused DELETE
// followed by a deletion in the IBM Cloud console ends the same way as an accepted one. The event therefore names what
// CAPIBM's last DELETE asked for, as status.deletionRequest recorded it (lastDeleteOptions), and adds that whoever
// deleted the cluster decided if that DELETE failed; it claims no outcome. Without the time, the cluster was deleted
// outside CAPIBM.
func (s *ControlPlaneScope) recordLeftovers(clusterID string) {
	vpcID := ""
	if s.InfraCluster != nil {
		vpcID = s.InfraCluster.Status.VPC.ID
	}
	s.params.Recorder.Event(s.ControlPlane, corev1.EventTypeWarning, EventReasonLeftoverResources,
		LeftoverResourcesMessage(clusterID, vpcID, leftoverRegistryBucketOf(s.ControlPlane), lastDeleteOptions(s.ControlPlane)))
}

// lastDeleteOptions returns the choices of CAPIBM's last DELETE of the control plane's IBM cluster, or the zero value
// when CAPIBM sent none (status.deletionRequestTime is not set). They come from status.deletionRequest, which
// deleteKnownCluster writes with the time before every DELETE and builds the DELETE from, so a change of spec.deletion
// after that DELETE, which IBM never received unless CAPIBM sent the DELETE again, does not change what the event
// names. A time without a record can only come from a status that was edited or restored by hand, because CAPIBM
// writes both in one status write; then spec.deletion as it is now is the best remaining account of that DELETE.
//
// Parameters:
//   - cp is the control plane whose IBM cluster is gone.
func lastDeleteOptions(cp *controlplanev1.IBMCloudManagedControlPlane) kubernetesservice.DeleteClusterOptions {
	if cp.Status.DeletionRequestTime.IsZero() {
		return kubernetesservice.DeleteClusterOptions{}
	}
	request := cp.Status.DeletionRequest
	if request.PersistentStorage == "" {
		request = deletionRequestOf(cp)
	}
	return deleteOptions(request)
}

// deletionRequestOf returns what a DELETE sent now asks IBM to delete with the control plane's IBM cluster, in the
// form status.deletionRequest records it: spec.deletion with every value other than Delete recorded as Retain,
// because only an explicit Delete asks IBM to delete anything (storageOnDelete, RegistryBucketOnDelete), and a registry
// bucket choice whenever the spec names a registry bucket (registryBucketInSpec), whatever the distribution.
//
// Parameters:
//   - cp is the control plane being deleted.
func deletionRequestOf(cp *controlplanev1.IBMCloudManagedControlPlane) controlplanev1.DeletionRequest {
	request := controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain}
	if cp.Spec.Deletion.PersistentStorage == controlplanev1.PersistentStorageDelete {
		request.PersistentStorage = controlplanev1.PersistentStorageDelete
	}
	if registryBucketInSpec(cp) {
		request.RegistryBucket = controlplanev1.RegistryBucketRetain
		if cp.Spec.Deletion.RegistryBucket == controlplanev1.RegistryBucketDelete {
			request.RegistryBucket = controlplanev1.RegistryBucketDelete
		}
	}
	return request
}

// registryBucketInSpec reports whether the control plane's spec names a registry bucket that a DELETE decides about:
// spec.imageRegistry is set, because IBM creates the registry bucket in that instance when it creates the cluster
// (today for an OpenShift cluster, which needs the instance), or spec.deletion.registryBucket is set, because the user
// asked for a choice, which CAPIBM sends whatever the distribution. It never looks at the distribution: which clusters
// have a registry bucket is IBM's business, and IBM decides what a choice means for a cluster without one.
//
// Parameters:
//   - cp is the control plane.
func registryBucketInSpec(cp *controlplanev1.IBMCloudManagedControlPlane) bool {
	return hasImageRegistry(cp) || cp.Spec.Deletion.RegistryBucket != ""
}

// LeftoverRegistryBucket is what the LeftoverResources event of a deleted IBM cluster can say about the cluster's
// registry bucket, from what its control plane names (leftoverRegistryBucketOf). The event never claims a bucket or a
// Cloud Object Storage instance that the control plane does not name: CAPIBM sends a registry bucket choice whatever the
// distribution, and which clusters have a registry bucket is IBM's business (IBM creates one for a ROKS cluster in the
// instance named at create, and none for an IKS cluster today).
type LeftoverRegistryBucket int

const (
	// LeftoverRegistryBucketNone is a control plane that names no registry bucket: neither spec.imageRegistry nor a
	// registry bucket choice. The event says nothing about a bucket.
	LeftoverRegistryBucketNone LeftoverRegistryBucket = iota
	// LeftoverRegistryBucketInInstance is a control plane whose spec.imageRegistry names the Cloud Object Storage
	// instance in which IBM creates the registry bucket when it creates the cluster. The event names the bucket by the
	// pattern IBM was observed to use (RegistryBucketNamePattern) in that instance.
	LeftoverRegistryBucketInInstance
	// LeftoverRegistryBucketChoiceOnly is a control plane that names a registry bucket choice
	// (spec.deletion.registryBucket, or the one its last DELETE recorded) but no instance. CAPIBM does not know whether
	// IBM created a registry bucket for the cluster, so the event names the choice the DELETE carried without claiming
	// that a bucket or an instance exists.
	LeftoverRegistryBucketChoiceOnly
)

// leftoverRegistryBucketOf returns what the LeftoverResources event of the control plane's deleted IBM cluster says
// about its registry bucket: LeftoverRegistryBucketInInstance when spec.imageRegistry names the instance;
// LeftoverRegistryBucketChoiceOnly when only a choice names a bucket, in the spec (registryBucketInSpec) or recorded by
// the last DELETE (status.deletionRequest.registryBucket), so that the event names what that DELETE carried even after
// spec.deletion.registryBucket was removed; LeftoverRegistryBucketNone otherwise.
//
// Parameters:
//   - cp is the control plane whose IBM cluster is gone.
func leftoverRegistryBucketOf(cp *controlplanev1.IBMCloudManagedControlPlane) LeftoverRegistryBucket {
	switch {
	case hasImageRegistry(cp):
		return LeftoverRegistryBucketInInstance
	case registryBucketInSpec(cp) || cp.Status.DeletionRequest.RegistryBucket != "":
		return LeftoverRegistryBucketChoiceOnly
	default:
		return LeftoverRegistryBucketNone
	}
}

// deleteOptions maps a deletion request to the choices of IBM's DELETE: the persistent storage (storageOnDelete) and
// the registry bucket (RegistryBucketOnDelete, which also decides whether Retain sends a parameter at all); a request
// that records no registry bucket choice names none.
//
// Parameters:
//   - request is what the DELETE asks for (deletionRequestOf, or status.deletionRequest).
func deleteOptions(request controlplanev1.DeletionRequest) kubernetesservice.DeleteClusterOptions {
	return kubernetesservice.DeleteClusterOptions{
		PersistentStorage: storageOnDelete(request.PersistentStorage),
		RegistryBucket:    RegistryBucketOnDelete(request.RegistryBucket),
	}
}

// storageOnDelete maps a persistent storage policy to the persistent storage choice of IBM's DELETE. Only an explicit
// Delete asks IBM to delete the storage: an omitted value means Retain, and a value the schema would refuse keeps the
// storage too, because deleted data cannot be recovered and must never be deleted on a guess.
//
// Parameters:
//   - policy is spec.deletion.persistentStorage, or the persistentStorage of status.deletionRequest.
func storageOnDelete(policy controlplanev1.PersistentStoragePolicy) kubernetesservice.PersistentStorage {
	if policy == controlplanev1.PersistentStorageDelete {
		return kubernetesservice.DeletePersistentStorage
	}
	return kubernetesservice.RetainPersistentStorage
}

// LeftoverResourcesMessage is the LeftoverResources event of a deleted IBM cluster. The IBMCloudManagedCluster only
// references the user's VPC, so CAPIBM deletes nothing in it and names what IKS leaves there:
//   - permanently the shared VPE gateways iks-*-<vpcID> and the security group kube-vpegw-<vpcID>, which IBM documents
//     it never deletes, because other resources may use them (observed on IBM Cloud: they stayed 3 hours after the
//     last IKS 1.36 cluster of a VPC was deleted, and 30 minutes after the last ROKS 4.22 cluster on 2026-11-26);
//   - possibly the VPE gateway for IAM that IKS adds to every VPC with a cluster since November 2026
//     (https://cloud.ibm.com/docs/containers?topic=containers-vpc-iam-vpe-gateway, which names neither the gateway nor
//     its deletion). Observed on IBM Cloud: no such gateway appeared in eu-de, neither with the IKS 1.36 clusters of
//     2026-11-16 to 2026-11-18 nor with two ROKS 4.22 clusters on 2026-11-26, so its name and its deletion are still
//     unknown and the message says "possibly" and names no ID;
//   - for about 10 minutes the per-cluster load balancers, security groups and VPE gateway, which IKS removes by itself
//     (observed on IBM Cloud: IKS 1.36 within 10 to 13 minutes of the cluster's 404; ROKS 4.22 on 2026-11-26 the load
//     balancers within 5 and the VPE gateway within 10 minutes). The security groups stay while something still uses
//     them: on ROKS 4.22 the mount target of a VPC File share that remained, a network interface in kube-<clusterID>
//     and in the subnet, kept all three groups until it was deleted 37 minutes after the cluster's 404, and IKS removed
//     them within about 7 minutes after that (gone 44 minutes after the 404). The run deleted the share 12 seconds
//     after its mount target, so it did not separate the two; that the mount target, not the share, holds the groups
//     follows from IBM's VPC File model: a mount target can be deleted on its own, which deletes its network interface
//     and leaves the share (https://cloud.ibm.com/docs/vpc?topic=vpc-file-storage-managing). So the message names the
//     mount target, which a user who keeps the share for its data deletes alone.
//
// It ends with the cluster's data (leftoverStorageText): what CAPIBM's last DELETE asked IBM to do with the storage of
// its persistent volumes and, when the control plane names a registry bucket (leftoverRegistryBucketOf), with the
// registry bucket, never what IBM did.
//
// Parameters:
//   - clusterID is the deleted cluster's ID.
//   - vpcID is status.vpc.id of the IBMCloudManagedCluster; "" when unknown, then the names show <vpc-id>.
//   - registryBucket is what the control plane names about the registry bucket (leftoverRegistryBucketOf). The
//     distribution plays no part: which clusters have a registry bucket is IBM's business.
//   - sent are the choices of CAPIBM's last DELETE as status.deletionRequest recorded them (lastDeleteOptions), which
//     IBM may have refused, or the zero value when CAPIBM sent no DELETE for the cluster.
func LeftoverResourcesMessage(clusterID, vpcID string, registryBucket LeftoverRegistryBucket,
	sent kubernetesservice.DeleteClusterOptions) string {
	if vpcID == "" {
		vpcID = "<vpc-id>"
	}
	return fmt.Sprintf("IBM cluster %[1]s is deleted. CAPIBM deletes nothing in VPC %[2]s, so these resources remain there. "+
		"Permanently, because IBM never deletes them, even when the last cluster leaves the VPC (delete them only when no "+
		"cluster or other resource in the VPC uses them): the VPE gateways iks-api-%[2]s, iks-cos-%[2]s, iks-cos-config-%[2]s, "+
		"iks-riaas-%[2]s and iks-registry-%[2]s and the security group kube-vpegw-%[2]s. Possibly also the VPE gateway for "+
		"IAM that IKS adds to every VPC with a cluster since November 2026 (IBM documents neither its name nor whether it "+
		"is ever deleted). Removed by IKS within about 10 minutes, and until then blocking the deletion of the subnets or "+
		"the VPC: the load balancers kube-%[1]s-*, the security groups kube-%[1]s, kube-lbaas-%[1]s and kube-vpegw-%[1]s "+
		"and the VPE gateway iks-%[1]s. IKS removes the security groups only once nothing uses them: a VPC File share of "+
		"the cluster that remains keeps its mount target (a network interface in kube-%[1]s and in the subnet), and with "+
		"it all three groups and the subnet, until that mount target is deleted: delete the mount target to keep the "+
		"share and its data, or the share itself. %[3]s",
		clusterID, vpcID, leftoverStorageText(clusterID, registryBucket, sent))
}

// leftoverStorageText is the last part of the LeftoverResources event: what CAPIBM asked IBM to do with the cluster's
// data, and what such a request leaves for the user to check. It never says what IBM did with this cluster's storage:
// CAPIBM cannot tell whether IBM accepted its last DELETE (see recordLeftovers), so every variant that names a DELETE
// adds that whoever deleted the cluster decided if that DELETE failed.
//
// What each choice leaves comes from two sources, kept apart in the text. Confirmed by the IKS API team (2026-11-23):
// IBM deletes nothing that the cluster does not own, so statically provisioned storage remains. Observed on IBM Cloud
// on VPC (IKS 1.36 on 2026-11-18 for volumes of ibmc-vpc-block-10iops-tier; ROKS 4.22 in eu-de on 2026-11-26 for the
// rest): deleteResources=true deleted the VPC Block volumes and VPC File shares of storage classes with reclaimPolicy
// Delete and kept those of storage classes with reclaimPolicy Retain and every VPC Block snapshot, also one of a
// VolumeSnapshotClass with deletionPolicy Delete; deleteResources=false kept all of them. Retain-class storage is
// created by the cluster, so that it stays is an observation, not a consequence of the confirmed rule, and the event
// goes to IKS clusters too, where only the first of those rows was observed: the Delete text therefore says what such
// a DELETE "was observed to" remove and keep. IBM's documentation adds that the storage of a cluster deleted in an
// unhealthy state may remain, so the Delete text still asks the user to check. It replaces two IBM pages that conflict
// on Delete-class VPC Block volumes ("Removing Block Storage for VPC",
// https://cloud.ibm.com/docs/containers?topic=containers-storage-block-vpc-remove, and "Removing clusters",
// https://cloud.ibm.com/docs/containers?topic=containers-remove); the observations side with the first.
//
// How the user finds what remains, observed on IBM Cloud 2026-11-26 (ROKS 4.22 in eu-de, with IBM's add-ons
// vpc-block-csi-driver 5.1 and vpc-file-csi-driver 2.0): IBM's storage drivers named each VPC Block volume and VPC File
// share after its PersistentVolume (pvc-<uid>) and tagged it clusterid:<clusterID>, besides namespace:, pvc:,
// reclaimpolicy: and others, while the VPC Block snapshots (named snapshot-<VolumeSnapshotContent UID>) carried no
// tags. The tag is the one selector left once the cluster is gone and its PersistentVolumes can no longer be listed,
// so the Delete text names it; the open-source VPC Block driver adds no such tag and it was not checked on IKS, so the
// text also keeps the names and says the tag was seen, not that it is always there.
//
// Parameters:
//   - clusterID is the deleted cluster's ID, which IBM's storage drivers were seen to put into the clusterid: tag.
//   - registryBucket is what the control plane names about the registry bucket (leftoverRegistryBucketOf).
//   - sent are the choices of CAPIBM's last DELETE, which IBM may have refused, or the zero value when CAPIBM sent no
//     DELETE for the cluster.
func leftoverStorageText(clusterID string, registryBucket LeftoverRegistryBucket, sent kubernetesservice.DeleteClusterOptions) string {
	decided := "what happened to the storage of its persistent volumes, such as VPC Block volumes, VPC File shares and " +
		"VPC Block snapshots"
	switch registryBucket {
	case LeftoverRegistryBucketInInstance:
		decided += ", and to the registry bucket " + RegistryBucketNamePattern(clusterID) + " in the Cloud Object " +
			"Storage instance"
	case LeftoverRegistryBucketChoiceOnly:
		// The control plane names no instance, so no bucket is claimed: IBM creates none for an IKS cluster today.
		decided += ", and to any registry bucket IBM created for the cluster"
	}
	bucket := leftoverRegistryBucketText(clusterID, registryBucket, sent.RegistryBucket)
	// status.deletionRequestTime is kept when the DELETE fails, and a cluster deleted elsewhere afterwards disappears
	// all the same, so a sent DELETE proves nothing about the outcome.
	failed := ". If that DELETE failed, or the cluster was deleted elsewhere, whoever deleted it decided " + decided
	switch sent.PersistentStorage {
	case kubernetesservice.DeletePersistentStorage:
		return "CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage (spec.deletion.persistentStorage " +
			"Delete, deleteResources=true). Such a DELETE was observed to remove only the VPC Block volumes and VPC File " +
			"shares that a storage class with reclaimPolicy Delete provisioned, and to keep those of a storage class with " +
			"reclaimPolicy Retain and the VPC Block snapshots; statically provisioned storage is not the cluster's and " +
			"remains too. Check the account for the cluster's volumes and file shares, which IBM's storage drivers name " +
			"after its PersistentVolumes (pvc-<uid>) and were seen to tag clusterid:" + clusterID + ", and for the " +
			"snapshots of its VolumeSnapshots, which carry no tags, and delete those that remain: they are billed" +
			bucket + failed
	case kubernetesservice.RetainPersistentStorage:
		return "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage (spec.deletion.persistentStorage " +
			"Retain, also when omitted; deleteResources=false), such as the VPC Block volumes, VPC File shares and VPC " +
			"Block snapshots of its persistent volumes, which are billed until you delete them" + bucket + failed
	default:
		return "CAPIBM sent no DELETE for this cluster, so whoever deleted it decided " + decided
	}
}

// leftoverRegistryBucketText is the sentence of the LeftoverResources event about the registry bucket of a cluster whose
// control plane names one (leftoverRegistryBucketOf), which follows the storage sentence of a DELETE that CAPIBM sent:
// what that DELETE asked IBM to do with the bucket (RegistryBucketOnDelete). Like the storage sentence it never says what
// IBM did: CAPIBM cannot tell whether IBM accepted that DELETE (see recordLeftovers), and when IBM deletes a bucket it
// was asked to delete is not verified (see RegistryBucketOnDelete). So:
//   - DeleteRegistryBucket: IBM was asked to delete the bucket, its images and its service key.
//   - NoRegistryBucket, the form in which CAPIBM sends Retain (IBM's default, which keeps the bucket): CAPIBM did not
//     ask IBM to delete the bucket, and what a kept bucket means for the user is said only for a bucket that IBM keeps.
//   - RetainRegistryBucket, an explicit false, the IBM Cloud CLI's form of the same default, which
//     RegistryBucketOnDelete does not send (it sends Retain as no parameter): CAPIBM asked IBM to keep the bucket, with
//     the same condition.
//
// For a control plane whose spec.imageRegistry names the instance (LeftoverRegistryBucketInInstance), the bucket is
// named by its pattern in that instance, so that the user can find it. For one that names only a choice
// (LeftoverRegistryBucketChoiceOnly), CAPIBM does not know whether IBM created a bucket, so the sentence speaks of the
// cluster's registry bucket "if IBM created one", claims no instance, and ends with what IBM does today (no bucket for
// an IKS cluster, the pattern for a ROKS cluster's bucket in the instance it was created with), so that the user knows
// where to look. It is "" when the control plane names no registry bucket, and for a choice that is none of these.
//
// Parameters:
//   - clusterID is the deleted cluster's ID, which the bucket's name carries (RegistryBucketNamePattern).
//   - registryBucket is what the control plane names about the registry bucket (leftoverRegistryBucketOf).
//   - sent is the registry bucket choice of CAPIBM's last DELETE.
func leftoverRegistryBucketText(clusterID string, registryBucket LeftoverRegistryBucket, sent kubernetesservice.RegistryBucket) string {
	switch registryBucket {
	case LeftoverRegistryBucketInInstance:
		bucket := RegistryBucketNamePattern(clusterID)
		const kept = "a bucket IBM keeps stays in the Cloud Object Storage instance with the registry's images until you delete it"
		switch sent {
		case kubernetesservice.DeleteRegistryBucket:
			return ". It asked IBM to delete the registry bucket " + bucket + " in the Cloud Object Storage instance, with " +
				"the images in it, and the bucket's service key (spec.deletion.registryBucket Delete, " +
				"deleteOpenShiftRegistryCOSBucket=true)"
		case kubernetesservice.NoRegistryBucket:
			return ". It did not ask IBM to delete the registry bucket " + bucket + " (spec.deletion.registryBucket Retain, " +
				"also when omitted, sends no deleteOpenShiftRegistryCOSBucket): " + kept
		case kubernetesservice.RetainRegistryBucket:
			return ". It asked IBM to keep the registry bucket " + bucket + " (spec.deletion.registryBucket Retain, also " +
				"when omitted; deleteOpenShiftRegistryCOSBucket=false): " + kept
		}
	case LeftoverRegistryBucketChoiceOnly:
		unknown := "; the control plane names no Cloud Object Storage instance (spec.imageRegistry), so CAPIBM does not " +
			"know whether IBM created a registry bucket for the cluster: IBM creates none for an IKS cluster today, and " +
			"names the bucket of a ROKS cluster " + RegistryBucketNamePattern(clusterID) + " in the instance the cluster " +
			"was created with"
		switch sent {
		case kubernetesservice.DeleteRegistryBucket:
			return ". It asked IBM to delete the cluster's registry bucket, if IBM created one, with the images in it and " +
				"the bucket's service key (spec.deletion.registryBucket Delete, deleteOpenShiftRegistryCOSBucket=true)" + unknown
		case kubernetesservice.NoRegistryBucket:
			return ". It did not ask IBM to delete a registry bucket of the cluster (spec.deletion.registryBucket Retain, " +
				"also when omitted, sends no deleteOpenShiftRegistryCOSBucket)" + unknown
		case kubernetesservice.RetainRegistryBucket:
			return ". It asked IBM to keep any registry bucket of the cluster (spec.deletion.registryBucket Retain, also " +
				"when omitted; deleteOpenShiftRegistryCOSBucket=false)" + unknown
		}
	}
	return ""
}

// workersBlockingDelete returns, sorted, the worker pools of the Cluster that must be gone before the IBM cluster is
// deleted: every MachinePool of the Cluster and every IBMCloudManagedMachinePool that still carries the pool
// finalizer. A pool without the finalizer was never owned by a MachinePool, so an orphan cannot block. ctx is the
// reconcile context.
func (s *ControlPlaneScope) workersBlockingDelete(ctx context.Context) ([]string, error) {
	inCluster := []client.ListOption{client.InNamespace(s.Cluster.Namespace), client.MatchingLabels{clusterv1.ClusterNameLabel: s.Cluster.Name}}
	machinePools := &clusterv1.MachinePoolList{}
	if err := s.params.Client.List(ctx, machinePools, inCluster...); err != nil {
		return nil, fmt.Errorf("listing the MachinePools of Cluster %s: %w", s.Cluster.Name, err)
	}
	pools := &infrav1.IBMCloudManagedMachinePoolList{}
	if err := s.params.Client.List(ctx, pools, inCluster...); err != nil {
		return nil, fmt.Errorf("listing the IBMCloudManagedMachinePools of Cluster %s: %w", s.Cluster.Name, err)
	}
	var workers []string
	for _, mp := range machinePools.Items {
		workers = append(workers, "MachinePool/"+mp.Name)
	}
	for i := range pools.Items {
		if controllerutil.ContainsFinalizer(&pools.Items[i], infrav1.IBMCloudManagedMachinePoolFinalizer) {
			workers = append(workers, "IBMCloudManagedMachinePool/"+pools.Items[i].Name)
		}
	}
	slices.Sort(workers)
	return workers, nil
}

// cpWorkersMessage is the WaitingForWorkersDeletion message; it names at most cpDeleteMaxNamedWorkers pools.
//
// Parameters:
//   - workers are the pools, sorted.
//   - clusterName is the Cluster's name.
func cpWorkersMessage(workers []string, clusterName string) string {
	named := strings.Join(workers, ", ")
	if len(workers) > cpDeleteMaxNamedWorkers {
		named = fmt.Sprintf("%s and %d more", strings.Join(workers[:cpDeleteMaxNamedWorkers], ", "), len(workers)-cpDeleteMaxNamedWorkers)
	}
	return fmt.Sprintf("Waiting for %s of Cluster %s to be deleted: deleting the IBM cluster deletes every worker pool, so it "+
		"is deleted only after them; delete Cluster %s to delete everything in order", named, clusterName, clusterName)
}

// setDeleting sets Deleting to True with reason and message (CAPI v1beta2 polarity).
//
// Parameters:
//   - reason is the Deleting reason.
//   - message describes the deletion's state.
func (s *ControlPlaneScope) setDeleting(reason, message string) {
	conditions.Set(s.ControlPlane, metav1.Condition{
		Type:    controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
		Status:  metav1.ConditionTrue,
		Reason:  reason,
		Message: message,
	})
}

// warnSameNamedCluster emits the IBMClusterNotDeleted Warning when an IBM cluster with this control plane's name exists
// in the IBMCloudManagedCluster's resource group, so that the operator knows the deletion left it alone. It is best
// effort: without the IBMCloudManagedCluster, credentials or an answer from IBM it only logs, because the deletion of
// a control plane that cannot have an IBM cluster never waits for IBM. ctx is the reconcile context.
func (s *ControlPlaneScope) warnSameNamedCluster(ctx context.Context) {
	log := ctrl.LoggerFrom(ctx)
	name, err := EffectiveClusterName(s.ControlPlane.Spec.IBMCloudClusterName, s.Cluster.Name)
	if err != nil {
		return // IBM refuses such a name, so no IBM cluster carries it.
	}
	infra, err := s.loadInfraCluster(ctx)
	if err != nil || infra == nil {
		log.V(4).Info("Not looking for a same-named IBM cluster: the IBMCloudManagedCluster is not available")
		return
	}
	clients, err := s.ibm(ctx)
	if err != nil {
		log.Info("Not looking for a same-named IBM cluster: the IBM Cloud credentials did not resolve", "error", err.Error())
		return
	}
	s.recordSameNamedCluster(ctx, clients, name)
}

// recordSameNamedCluster looks up an IBM cluster named name in the IBMCloudManagedCluster's resource group and, when
// one exists, emits the IBMClusterNotDeleted Warning for it (DecideBinding rows 4, 7, 8 and 10). It is best effort: a
// failed lookup is only logged, because the deletion it accompanies does not depend on it.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) recordSameNamedCluster(ctx context.Context, clients *controlPlaneClients, name string) {
	c, err := clients.kubernetes.GetCluster(ctx, name, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		if kubernetesservice.Classify(kubernetesservice.OpGetCluster, err) != kubernetesservice.ClassNotFound {
			ctrl.LoggerFrom(ctx).Info("Could not look for a same-named IBM cluster", "error", err.Error())
		}
		return
	}
	s.recordNotDeleted(c)
}

// recordPossiblyQueuedCreate emits an IBMClusterNotDeleted Warning event when a deletion ends without an IBM cluster
// (DecideBinding row 10 in delete mode) while status.createIntent still records a create request of unknown outcome
// for the name. IBM documents no maximum delay before it lists a new cluster, and during an IBM incident a create it
// accepted can stay queued indefinitely (Confirmed by the IKS API team, 2026-11-23), so DeleteLookupGracePeriod cannot
// prove that the request created nothing. The finalizer still goes, so that a deletion never hangs for as long as an
// incident lasts, and the event names what to look for, so that a cluster IBM creates later can be found and deleted
// by hand. Nothing is emitted without such a request.
//
// Parameters:
//   - name is the effective IBM cluster name.
func (s *ControlPlaneScope) recordPossiblyQueuedCreate(name string) {
	first, last, ok := (BindingInput{Intent: s.ControlPlane.Status.CreateIntent, Name: name}).unknownOutcomeWindow()
	if !ok {
		return
	}
	sent := "at " + bindingTime(first)
	if !last.Equal(first) {
		sent = fmt.Sprintf("between %s and %s", bindingTime(first), bindingTime(last))
	}
	s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeWarning, EventReasonIBMClusterNotDeleted,
		"IBM Cloud lists no cluster named %s in resource group %s, so CAPIBM deleted none, but a create request CAPIBM sent "+
			"%s has an unknown outcome and IBM documents no maximum delay before it lists a new cluster; if a cluster named "+
			"%s appears in that resource group later, it was created for this Cluster: delete it in IBM Cloud", name,
		s.InfraCluster.Spec.ResourceGroup.ID, sent, name)
}

// recordNotDeleted emits the IBMClusterNotDeleted Warning for a same-named IBM cluster the deletion leaves alone. c is
// that cluster.
func (s *ControlPlaneScope) recordNotDeleted(c *kubernetesservice.Cluster) {
	s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeWarning, EventReasonIBMClusterNotDeleted,
		"IBM cluster %s (ID %s, created %s) was not deleted: CAPIBM cannot prove it created it for this Cluster", c.Name, c.ID,
		bindingCreatedDate(c))
}
