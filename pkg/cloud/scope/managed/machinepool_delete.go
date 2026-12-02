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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterctlv1 "sigs.k8s.io/cluster-api/cmd/clusterctl/api/v1alpha3"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"
)

// This file is the deletion of an IBMCloudManagedMachinePool. When its Cluster is not being deleted, the IBM pool is
// removed only after every Node of the pool was drained (IBM is never asked to remove a worker whose Node still runs
// evictable pods, unless a drain time limit ran out or drain is excluded), behind the cluster-wide disruption guards
// and the Cluster's disruption token (one disruption per Cluster at a time), as one DeletePool removal that
// DecideDisruptionStep advances one step per reconcile. When the Cluster, the control plane or a clusterctl move
// deletes the pool, nothing is drained and no IBM call is made: the IBM cluster deletion takes every pool with it (the
// CAPZ pattern; CAPI does not drain during a Cluster deletion either).

// EventPoolNotRemoved is the Warning event of a deletion that leaves the IBM pool alone because it is not this
// object's to remove: another IBMCloudManagedMachinePool still claims the name, or the IBM pool has another flavor.
const EventPoolNotRemoved = "WorkerPoolNotRemoved"

// MachinePoolIBMClusterNotVisibleReason is the Deleting reason of a pool deletion whose GetCluster IBM answers with 404
// while the workload cluster still answers with its kubeconfig (clusterGoneForDelete). The pool's Deleting condition
// defines no such reason of its own; it is the control plane's token for the same finding, so that one token matches it
// on both kinds.
const MachinePoolIBMClusterNotVisibleReason = controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason

// The annotations of a pool deletion whose GetCluster IBM answers with 404 (clusterGoneForDelete): the deletion's
// memory of that run of 404 answers. The Deleting reason cannot be that memory, because the other reports of the same
// deletion replace it: a 401, 403 or 400 to GetCluster and a credentials problem report IBMAPIError (ibmProblem,
// credentialsProblem), and a missing IBMCloudManagedCluster reports WaitingForInfrastructure. A controller restart, a
// ClusterCache without a connection and every other report leave the answered record alone, and every reconcile of the
// deletion adds to it (noteWorkloadAnswer), not only the 404 checks. They are annotations, like the control plane's
// create hold (controlplanev1.CreateHoldAnnotation), so that no status field is spent on them; the reconcile's patch
// persists them. Only clusterGoneForDelete and noteWorkloadAnswer write them, and observeClusterForDelete removes both
// once IBM finds the cluster again, which ends the run. Anyone who can edit the pool can change them, as they can
// remove the finalizer: an edited start only ever lengthens the wait (poolNotFoundSince), and removing the answered
// record lets the grace period decide again.
const (
	// PoolIBMClusterNotFoundSinceAnnotation is the start of the current series of 404 checks (RFC 3339, UTC): the first
	// check of this deletion that got IBM's 404 since IBM last found the cluster, since a reconcile of the deletion last
	// reported another reason (notFoundSeriesInterrupted) and since the pool was last paused (poolNotFoundSince).
	// DeleteLookupGracePeriod runs from it, not from the deletionTimestamp, so that a deletion that ran long before its
	// first 404 (a drain that a PodDisruptionBudget blocks) still gives the workload cluster the whole grace period to
	// answer, and not from the first 404 of the run, so that time in which the deletion reported something else or was
	// paused does not count towards the grace period. Time in which the controller does not reconcile the pool at all
	// (stopped, or not the leader) still counts; after it, the ClusterCache of the restarted controller must still fail
	// a try of its own (DecidePoolClusterNotFound).
	PoolIBMClusterNotFoundSinceAnnotation = "ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/ibm-cluster-not-found-since"
	// PoolIBMClusterNotFoundAnsweredAnnotation is when the workload cluster first answered with its kubeconfig in the run
	// (RFC 3339, UTC): at a reconcile of the deletion, whatever it went on to report, the ClusterCache was connected or
	// its latest successful probe was not older than the start of the series. Its presence keeps the finalizer, whatever
	// its value, until IBM finds the cluster again or a human removes the finalizer; a new series keeps it.
	PoolIBMClusterNotFoundAnsweredAnnotation = "ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/ibm-cluster-not-found-workload-answered-at"
)

// ReconcileDelete runs the pool deletion once. It returns the outcome and whether the controller may remove the
// finalizer. Every skip path decides from management-cluster objects only: no IBM and no workload-cluster call, no
// credential resolution. A deletion that leaves the IBM pool to another object that still claims it makes no IBM call
// and no credential resolution either, but reads the workload cluster's Nodes to revert this pool's own unfinished
// drain (releaseOwnDrain). ctx is the reconcile context.
func (s *MachinePoolScope) ReconcileDelete(ctx context.Context) (Outcome, bool) {
	if err := s.loadOwners(ctx); err != nil {
		return Transient(err), false
	}
	if why := s.deleteSkipReason(); why != "" {
		ctrl.LoggerFrom(ctx).Info("Removing the finalizer without touching the IBM pool", "reason", why)
		return Done(), true
	}
	// Before any step can end the reconcile with another report: an answer of the workload cluster since IBM's 404 must
	// reach the record also when this reconcile never gets to the 404 check.
	s.noteWorkloadAnswer(ctx)
	if others := s.liveClaimants(); len(others) > 0 {
		reverted, outcome, released := s.releaseOwnDrain(ctx)
		if !released {
			return outcome, false
		}
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, EventPoolNotRemoved, "IBM worker pool %s stays: "+
			"IBMCloudManagedMachinePool %s still claims it%s", s.Pool.Spec.PoolName, boundedList(others), revertedNote(reverted))
		return Done(), true
	}
	if s.ControlPlane.Status.ClusterID == "" {
		return s.deleteWithoutClusterID()
	}
	if s.InfraCluster == nil {
		reason := infrav1.IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason
		s.report(reason, fmt.Sprintf("IBM cluster %s exists, but IBMCloudManagedCluster %s, which holds the credentials "+
			"of its IBM calls, is gone; restore it to remove pool %s", s.ControlPlane.Status.ClusterID,
			s.Cluster.Spec.InfrastructureRef.Name, s.Pool.Spec.PoolName))
		return NotDone(IntervalSteadyState, reason), false
	}
	clients, err := s.ibm(ctx)
	if err != nil {
		return s.credentialsProblem(err), false
	}
	state, outcome, done := s.observeClusterForDelete(ctx, clients)
	if done {
		return outcome, outcome.Kind == OutcomeDone
	}
	pool, outcome, done := s.poolToRemove(ctx, clients)
	if done {
		return outcome, outcome.Kind == OutcomeDone
	}
	workers, err := clients.kubernetes.ListWorkers(ctx, s.ControlPlane.Status.ClusterID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return s.ibmProblem(clients, kubernetesservice.OpListWorkers,
			fmt.Sprintf("listing the workers of IBM cluster %s", s.ControlPlane.Status.ClusterID), err), false
	}
	s.recordListing(workers)
	if err := s.publishProviderIDs(pool.ID, workers); err != nil {
		// The list only shrinks as IBM reports workers deleted; an unreadable list stays as it is.
		ctrl.LoggerFrom(ctx).Info("spec.providerIDList is left unchanged while the pool is deleted", "cause", err.Error())
	}
	removal := &poolRemoval{s: s, clients: clients, pool: pool, workers: workers, clusterState: state}
	return removal.run(ctx)
}

// deleteSkipReason returns why the deletion leaves the IBM pool alone and removes the finalizer at once, or "": a
// clusterctl move deletes the source object (delete-for-move), the Cluster is being deleted, or the control plane is
// gone or being deleted. In each case the IBM cluster deletion, or the moved object, takes care of the pool, and a
// drain would only push pods onto Nodes that are going away too.
func (s *MachinePoolScope) deleteSkipReason() string {
	if hasAnnotation(s.Pool, clusterctlv1.DeleteForMoveAnnotation) {
		return "clusterctl move deletes the source object"
	}
	if why := s.clusterDeletingReason(); why != "" {
		return why
	}
	if s.ControlPlane == nil {
		return "the control plane is gone"
	}
	return ""
}

// liveClaimants returns the sorted names of the other IBMCloudManagedMachinePools of the Cluster that claim the same
// IBM pool and are not being deleted: the IBM pool goes only with its last claimant.
func (s *MachinePoolScope) liveClaimants() []string {
	var others []string
	for i := range s.clusterPools {
		other := &s.clusterPools[i]
		if other.Name == s.Pool.Name || other.Spec.PoolName != s.Pool.Spec.PoolName || !other.DeletionTimestamp.IsZero() {
			continue
		}
		others = append(others, other.Name)
	}
	slices.Sort(others)
	return others
}

// deleteWithoutClusterID decides a deletion while the control plane knows no IBM cluster ID: with an endpoint the
// cluster exists and the control plane has not observed it again yet (after a clusterctl move), so the deletion waits;
// without one no IBM cluster was ever created and nothing is left to remove.
func (s *MachinePoolScope) deleteWithoutClusterID() (Outcome, bool) {
	if s.ControlPlane.Spec.ControlPlaneEndpoint.Host == "" {
		return Done(), true
	}
	// The Deleting condition has no WaitingForControlPlane reason of its own; the token is WorkerPoolReady's.
	reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForControlPlaneReason
	s.report(reason, fmt.Sprintf("IBMCloudManagedControlPlane %s has an endpoint but no IBM cluster ID yet; pool %s is "+
		"removed once the control plane has observed the IBM cluster again", s.ControlPlane.Name, s.Pool.Spec.PoolName))
	return NotDone(IntervalClusterProvisioning, reason), false
}

// observeClusterForDelete reads the IBM cluster and returns its state. A cluster that IBM is deleting, or that is gone,
// takes the pool with it, so the deletion ends; a 404 counts as gone only once the workload cluster no longer answers
// and IBM's account-wide cluster listing does not show the cluster alive (clusterGoneForDelete). An answer with the
// cluster ends a run of 404 answers: the record of the run is removed, so that a later 404 starts a new run with its
// own grace period.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
func (s *MachinePoolScope) observeClusterForDelete(ctx context.Context, clients *poolClients) (string, Outcome, bool) {
	clusterID := s.ControlPlane.Status.ClusterID
	cluster, err := clients.kubernetes.GetCluster(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID)
	switch {
	case kubernetesservice.Classify(kubernetesservice.OpGetCluster, err) == kubernetesservice.ClassNotFound:
		return "", s.clusterGoneForDelete(ctx, clients, clusterID, err), true
	case err != nil:
		return "", s.ibmProblem(clients, kubernetesservice.OpGetCluster, fmt.Sprintf("reading IBM cluster %s", clusterID), err), true
	case cluster == nil:
		return "", Transient(fmt.Errorf("reading IBM cluster %s: IBM Cloud answered without a cluster", clusterID)), true
	}
	s.forgetClusterNotFound()
	if ClassifyClusterState(cluster.State) == ClusterStateGoneOutOfBand {
		return "", Done(), true
	}
	return cluster.State, Outcome{}, false
}

// clusterGoneForDelete decides a pool deletion whose GetCluster IBM answered with 404 (ClassNotFound). The request named
// the IBMCloudManagedCluster's resource group, and IBM's 404 codes do not tell a cluster that is gone from one IBM does
// not find in that resource group (IBM answers 404 G0004 also for a live cluster asked for with a resource group the
// credentials cannot see, observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537 cx2.2x4; for a cluster the
// credentials cannot see at all it is not yet verified against IBM Cloud), so the 404 alone does not prove that the IBM pool
// went with its cluster. The workload cluster confirms it, as the stored kubeconfig does in the control plane's delete
// flow (DecidePoolClusterNotFound): while the ClusterCache is connected to the workload cluster, its API server accepted
// the Cluster's kubeconfig within Cluster API's health probes (Cluster API disconnects at once on a 401 and after
// consecutive failed probes), so the cluster lives, and removing the finalizer would leave its IBM pool and workers
// running unmanaged and the drained Nodes cordoned.
//
// A cache that is not connected says nothing about why: it has no connection yet after every controller restart,
// retries a failed connect only every 30 seconds, and disconnects after a network failure of about a minute. So the
// deletion keeps a record of the run of 404 answers on the pool (PoolIBMClusterNotFoundSinceAnnotation and
// PoolIBMClusterNotFoundAnsweredAnnotation, which no other report replaces and a restart keeps): once the workload
// cluster answered in the run, at a 404 check or at any other reconcile of the deletion (noteWorkloadAnswer), the
// finalizer stays; otherwise it stays for DeleteLookupGracePeriod after the start of the current series of 404 checks,
// which a 404 check that follows another report (notFoundSeriesInterrupted) or a pause of the pool (poolNotFoundSince)
// starts again, and after that until the ClusterCache of this controller process has tried to connect to the workload
// cluster since the start of the series, and failed. Cluster API keeps that health checking state only in memory, so
// after a restart no earlier try counts, and a deletion whose grace period ran out while the controller was stopped
// still waits for one. Even then the workload cluster's silence does not rule out a live cluster that the request's
// resource group hides (a re-pointed Cluster.spec.infrastructureRef, with a workload cluster that the management
// cluster cannot reach), so IBM's account-wide cluster listing, which names no cluster and carries no resource group,
// must not show the cluster alive either (keepWhileListedAlive). Only then does the cluster count as gone, as IBM
// deletes a cluster's pools with it. While the finalizer stays, Deleting says why and names the ways out, and no IBM
// call is made beyond GetCluster and, at that last step, the listing. Any other error of the cache is transient.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - clusterID is the IBM cluster ID GetCluster named.
//   - err is GetCluster's 404; the message names its IBM code, never its description or incident.
func (s *MachinePoolScope) clusterGoneForDelete(ctx context.Context, clients *poolClients, clusterID string, err error) Outcome {
	connected, health, cacheErr := s.workloadView(ctx)
	if cacheErr != nil {
		return Transient(fmt.Errorf("getting the workload cluster client of Cluster %s to check whether IBM cluster %s is "+
			"gone: %w", s.Cluster.Name, clusterID, cacheErr))
	}
	answer := "HTTP 404"
	var apiErr *kubernetesservice.APIError
	if errors.As(err, &apiErr) && apiErr.Code != "" {
		answer += ", code " + apiErr.Code
	}
	group := s.InfraCluster.Spec.ResourceGroup.ID
	notVisible := MachinePoolIBMClusterNotVisibleReason
	now := s.params.Clock.Now()
	// Read before this check reports: the reason is the previous reconcile's (nothing on the 404 path reports before).
	since := s.poolNotFoundSince(now, s.notFoundSeriesInterrupted())
	if answeredSince(connected, health, since) {
		s.recordWorkloadAnswered(now)
	}
	_, seen := s.Pool.Annotations[PoolIBMClusterNotFoundAnsweredAnnotation]
	graceEnds := since.Add(DeleteLookupGracePeriod)
	withinGrace := now.Before(graceEnds)
	checks := fmt.Sprintf("Check that the cluster is in that resource group (spec.resourceGroup.id of IBMCloudManagedCluster "+
		"%s, which Cluster.spec.infrastructureRef names) and the account and IAM scope of the credentials; if the IBM cluster "+
		"is gone, or to leave the IBM pool alone, remove the finalizer %s by hand", s.InfraCluster.Name,
		infrav1.IBMCloudManagedMachinePoolFinalizer)
	verdict := DecidePoolClusterNotFound(PoolClusterNotFoundInput{
		Connected:     connected,
		SeenAnswering: seen,
		WithinGrace:   withinGrace,
		ConnectFailed: health.ConsecutiveFailures > 0 && !health.LastProbeTime.Before(since),
	})
	switch verdict {
	case PoolClusterAlive:
		s.report(notVisible, fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s, but the workload "+
			"cluster still answers with its kubeconfig, so the cluster is not gone; CAPIBM keeps the finalizer and removes IBM "+
			"worker pool %s once IBM finds the cluster again. %s", answer, clusterID, group, s.Pool.Spec.PoolName, checks))
		return NotDone(IntervalTerminalRecheck, notVisible)
	case PoolClusterNotChecked:
		s.report(notVisible, fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s; the workload cluster "+
			"answered with its kubeconfig after IBM's first 404 of this deletion and is not connected now, which does not tell "+
			"a cluster that is gone from a connection that is not back yet, so CAPIBM keeps the finalizer and removes IBM "+
			"worker pool %s once IBM finds the cluster again. %s", answer, clusterID, group, s.Pool.Spec.PoolName, checks))
		return NotDone(IntervalTerminalRecheck, notVisible)
	case PoolClusterRecheck:
		waiting := string(ReasonWaitingForWorkloadCluster)
		message := fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s since %s, and the workload "+
			"cluster is not connected, so CAPIBM cannot yet tell a cluster that is gone from one IBM does not find in that "+
			"resource group; it checks again every minute until %s; then, once a connection attempt to the workload cluster "+
			"has failed since %s, it counts IBM worker pool %s as gone with its cluster unless IBM's account-wide cluster listing "+
			"shows the cluster alive", answer, clusterID, group,
			bindingTime(since), bindingTime(graceEnds), bindingTime(since), s.Pool.Spec.PoolName)
		if !withinGrace {
			message = fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s since %s, and the workload "+
				"cluster is not connected, but this controller has not tried to connect to it since then (as after a restart), "+
				"so CAPIBM cannot yet tell a cluster that is gone from one IBM does not find in that resource group; it checks "+
				"again every minute and counts IBM worker pool %s as gone with its cluster once a connection attempt has failed, "+
				"unless IBM's account-wide cluster listing shows the cluster alive",
				answer, clusterID, group, bindingTime(since), s.Pool.Spec.PoolName)
		}
		s.report(waiting, message)
		return NotDone(IntervalDelete, waiting)
	default:
		if outcome, kept := s.keepWhileListedAlive(ctx, clients, clusterID, answer); kept {
			return outcome
		}
		ctrl.LoggerFrom(ctx).Info("IBM reports no IBM cluster, the workload cluster is not connected, and IBM's account-wide "+
			"cluster listing does not show the cluster alive; the pool went with its cluster", "ibmCluster", clusterID,
			"resourceGroup", group, "notFoundSince", bindingTime(since))
		return Done()
	}
}

// keepWhileListedAlive keeps the finalizer of a pool deletion whose GetCluster IBM answered with 404, at the last step
// of clusterGoneForDelete (PoolClusterGone: the workload cluster has not answered in the run, the grace period is over
// and this controller's connection attempt failed), while IBM's account-wide cluster listing still shows that cluster
// alive. It is the pool's counterpart of the control plane's check before binding row 4 lets its finalizer go
// (ControlPlaneScope.keepWhileListedAlive). The lookup sent spec.resourceGroup.id of the IBMCloudManagedCluster that
// Cluster.spec.infrastructureRef names, and that group is not the cluster's when the reference was pointed at an
// IBMCloudManagedCluster of another resource group. IBM then answers 404 G0004 for a live cluster, as for one that is
// gone (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537 cx2.2x4, for a resource group the credentials cannot
// see; for a group they can see that does not hold the cluster not yet verified against IBM Cloud, see assumptions.go
// "Binding:"). The workload cluster cannot rule that out when the management cluster cannot reach its API server (a
// network outage, a private-only endpoint) or the API server rejects a kubeconfig that the control plane, which sees
// the same 404, no longer refreshes; removing the finalizer would then leave the IBM pool and its billed workers
// running unmanaged. The listing names no cluster, so it carries no resource group and shows the clusters of every
// resource group the credentials can see (IBM's API description; observed on IBM Cloud 2026-11-29 to answer with every
// cluster of credentials scoped to one group; not yet verified across resource groups). It is sent only at this step,
// once the workload cluster's evidence is complete, not on every reconcile of the deletion: a deletion that the listing
// keeps lists once per recheck.
//
// The listing stands in for the GetCluster that the resource group prevented, so it ends the deletion in every case in
// which a GetCluster answer would (DecidePoolClusterListing). Any other listed state keeps the finalizer with
// IBMClusterNotVisible, which continues the series of 404 checks (notFoundSeriesInterrupted), so that the next check
// lists again; nothing else is sent to IBM. A cluster IBM lists in another resource group is checked again at
// IntervalTerminalRecheck, and the message names that group and the ways out; one IBM lists in the group the lookup
// sent, or without a group, is checked again at IntervalDelete, because IBM's two answers disagree (most likely a read
// lag). A failed listing keeps the finalizer too (listingProblem). kept is false when IBM does not list the cluster
// alive; the pool then counts as gone with its cluster.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - clusterID is the IBM cluster ID GetCluster named.
//   - answer is IBM's 404 to GetCluster as the messages name it ("HTTP 404, code A0006").
func (s *MachinePoolScope) keepWhileListedAlive(ctx context.Context, clients *poolClients, clusterID, answer string) (Outcome, bool) {
	listed, err := clients.kubernetes.ListClusters(ctx)
	if err != nil {
		return s.listingProblem(clients, clusterID, err), true
	}
	group := s.InfraCluster.Spec.ResourceGroup.ID
	notVisible := MachinePoolIBMClusterNotVisibleReason
	finalizer := infrav1.IBMCloudManagedMachinePoolFinalizer
	listing, c := DecidePoolClusterListing(listed, clusterID, group)
	switch listing {
	case PoolClusterListedInAnotherGroup:
		s.report(notVisible, fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s, spec.resourceGroup.id "+
			"of IBMCloudManagedCluster %s, which Cluster.spec.infrastructureRef names, but lists the cluster in resource group "+
			"%s (state %s), so neither the cluster nor IBM worker pool %s is gone; CAPIBM never counts a pool as gone with a "+
			"cluster that IBM lists alive, keeps the finalizer %s and removes nothing. If that reference was pointed at another "+
			"IBMCloudManagedCluster, point it back at the one with spec.resourceGroup.id %s, and CAPIBM removes the IBM pool; "+
			"or delete the cluster in IBM Cloud, and CAPIBM removes the finalizer once IBM no longer lists it alive; or remove "+
			"the finalizer by hand, which leaves the IBM pool alone", answer, clusterID, group, s.InfraCluster.Name,
			c.ResourceGroupID, c.State, s.Pool.Spec.PoolName, finalizer, c.ResourceGroupID))
		return NotDone(IntervalTerminalRecheck, notVisible), true
	case PoolClusterListedInTheGroup:
		s.report(notVisible, fmt.Sprintf("IBM Cloud answered %s for IBM cluster %s in resource group %s, but its listing of "+
			"the account still shows the cluster (resource group %q, state %s); CAPIBM counts IBM worker pool %s as gone with "+
			"its cluster only once IBM no longer lists the cluster alive, so it keeps the finalizer %s, removes nothing and "+
			"checks again every minute", answer, clusterID, group, c.ResourceGroupID, c.State, s.Pool.Spec.PoolName, finalizer))
		return NotDone(IntervalDelete, notVisible), true
	default:
		return Outcome{}, false
	}
}

// listingProblem reports a failed account-wide cluster listing of keepWhileListedAlive; the finalizer stays in every
// case. A 401, a 403, a 429 and a transient failure are reported as ibmProblem reports them for any pool call. A 400 and
// a 404 are not: the listing names no cluster and no pool and carries none of the pool's spec fields, so ibmProblem's
// texts for them ("IBM finds no such cluster or pool", "check <spec fields>") would send the operator to a wrong cause.
// They are reported as IBM's answer to the listing, with IntervalSteadyState rather than IntervalTerminalRecheck,
// because nothing in the pool can have caused them and no human needs to act first. Every report here replaces the
// reason of the 404 check, so the next 404 check starts a new series (notFoundSeriesInterrupted): the listing is sent
// again only once that series is DeleteLookupGracePeriod old and a connection attempt to the workload cluster has failed
// since its start, and the steady interval only makes that series start earlier. That only lengthens the wait; a
// transient failure reports nothing and keeps the series, so its retry lists again.
//
// Parameters:
//   - clients are this reconcile's IBM clients; their identity made the call.
//   - clusterID is the IBM cluster ID the listing is sent for.
//   - err is ListClusters' error.
func (s *MachinePoolScope) listingProblem(clients *poolClients, clusterID string, err error) Outcome {
	action := fmt.Sprintf("listing the IBM clusters of the account to check whether IBM cluster %s is gone", clusterID)
	switch kubernetesservice.Classify(kubernetesservice.OpListClusters, err) {
	case kubernetesservice.ClassBadRequest, kubernetesservice.ClassNotFound:
		status, code := 0, ""
		var apiErr *kubernetesservice.APIError
		if errors.As(err, &apiErr) {
			status, code = apiErr.StatusCode, apiErr.Code
		}
		answer := fmt.Sprintf("HTTP %d", status)
		if code != "" {
			answer += ", code " + code
		}
		reason := MachinePoolIBMAPIErrorReason
		s.report(reason, fmt.Sprintf("IBM Cloud answered %s while %s; the listing names no cluster or pool, so CAPIBM keeps the "+
			"finalizer %s and lists again; the controller log has IBM's description", answer, action,
			infrav1.IBMCloudManagedMachinePoolFinalizer))
		return NotDone(IntervalSteadyState, reason)
	default:
		return s.ibmProblem(clients, kubernetesservice.OpListClusters, action, err)
	}
}

// PoolClusterListing is what IBM's account-wide cluster listing shows of a cluster whose GetCluster IBM answered with
// 404 in a pool deletion (DecidePoolClusterListing).
type PoolClusterListing string

const (
	// PoolClusterNotListedAlive means: IBM does not list the cluster, or lists it in a state in which a GetCluster answer
	// would end the pool deletion (ClusterStateGoneOutOfBand); the pool counts as gone with its cluster.
	PoolClusterNotListedAlive PoolClusterListing = "NotListedAlive"
	// PoolClusterListedInAnotherGroup means: IBM lists the cluster alive in another resource group than the one the
	// lookup sent (Cluster.spec.infrastructureRef names an IBMCloudManagedCluster of another resource group).
	PoolClusterListedInAnotherGroup PoolClusterListing = "ListedInAnotherResourceGroup"
	// PoolClusterListedInTheGroup means: IBM lists the cluster alive in the resource group the lookup sent, or without a
	// resource group, so IBM's two answers disagree.
	PoolClusterListedInTheGroup PoolClusterListing = "ListedInTheResourceGroup"
)

// DecidePoolClusterListing judges IBM's account-wide cluster listing for a pool deletion whose GetCluster IBM answered
// with 404 (keepWhileListedAlive). The listing stands in for the GetCluster that the resource group prevented, so a
// listed state ends the deletion exactly when a GetCluster answer with that state would end it in
// observeClusterForDelete (ClassifyClusterState gives ClusterStateGoneOutOfBand: deleting, deleted, aborted and
// delete_failed). That is where the pool differs from the control plane, whose listing check keeps its finalizer for
// delete_failed: the control plane owns the cluster and reports DeleteFailed for a cluster IBM could not delete, while
// a pool goes with such a cluster, as it does when GetCluster reports that state. Every other state, an unknown or
// empty one included, is alive. It returns the verdict and the listed entry (the zero value when IBM does not list the
// cluster); a cluster listed twice is judged by its first entry.
//
// Parameters:
//   - listed is IBM's listing (kubernetesservice.ListClusters).
//   - clusterID is the IBM cluster ID GetCluster named.
//   - resourceGroupID is the resource group the GetCluster sent (spec.resourceGroup.id of the IBMCloudManagedCluster).
func DecidePoolClusterListing(listed []kubernetesservice.ListedCluster, clusterID, resourceGroupID string) (PoolClusterListing,
	kubernetesservice.ListedCluster) {
	index := slices.IndexFunc(listed, func(c kubernetesservice.ListedCluster) bool { return c.ID == clusterID })
	if index < 0 {
		return PoolClusterNotListedAlive, kubernetesservice.ListedCluster{}
	}
	c := listed[index]
	switch {
	case ClassifyClusterState(c.State) == ClusterStateGoneOutOfBand:
		return PoolClusterNotListedAlive, c
	case c.ResourceGroupID == "" || c.ResourceGroupID == resourceGroupID:
		return PoolClusterListedInTheGroup, c
	default:
		return PoolClusterListedInAnotherGroup, c
	}
}

// poolNotFoundSince returns the start of the current series of 404 checks of this deletion's GetCluster
// (PoolIBMClusterNotFoundSinceAnnotation), and starts a series at now, to the second, when none is on record
// (recordedNotFoundSince), when the previous reconcile interrupted it, or when the pool was paused after the recorded
// start (pausedAfter, as for the control plane): a paused pool returns from Reconcile before its scope exists, so its
// Deleting condition keeps the reason of the last 404 check through the pause and notFoundSeriesInterrupted cannot see
// it. In this process the ClusterCache keeps probing during a pause, but a restart in the middle of it loses what the
// cache saw, so the pause would otherwise count as checks; starting the series again only lengthens the wait. The
// answered record stays, and noteWorkloadAnswer, which runs before this check, still compares the cache's last answer
// with the start before the pause, so an answer seen during the pause is kept.
//
// Parameters:
//   - now is the clock's time.
//   - interrupted is notFoundSeriesInterrupted: the reconcile before this 404 check reported another reason, so the
//     recorded start no longer begins a series of consecutive 404 checks and is replaced; the answered record stays.
func (s *MachinePoolScope) poolNotFoundSince(now time.Time, interrupted bool) time.Time {
	if since, recorded := s.recordedNotFoundSince(now); recorded && !interrupted && !pausedAfter(s.Pool, since, now) {
		return since
	}
	since := now.UTC().Truncate(time.Second)
	metav1.SetMetaDataAnnotation(&s.Pool.ObjectMeta, PoolIBMClusterNotFoundSinceAnnotation, bindingTime(since))
	return since
}

// recordedNotFoundSince returns the start of the series of 404 checks on record (PoolIBMClusterNotFoundSinceAnnotation)
// and whether one is on record that this deletion can have written. A value that does not parse, lies after now, or
// lies before the pool's deletionTimestamp was not written by this deletion (CAPIBM writes it only while the pool is
// deleted) and counts as none, so that poolNotFoundSince replaces it by now: an edited value can only lengthen the
// wait, never shorten it below DeleteLookupGracePeriod from a check that saw the 404. now is the clock's time.
func (s *MachinePoolScope) recordedNotFoundSince(now time.Time) (time.Time, bool) {
	since, err := time.Parse(time.RFC3339, s.Pool.Annotations[PoolIBMClusterNotFoundSinceAnnotation])
	var deleted time.Time
	if s.Pool.DeletionTimestamp != nil {
		deleted = s.Pool.DeletionTimestamp.Truncate(time.Second)
	}
	if err != nil || since.After(now) || since.Before(deleted) {
		return time.Time{}, false
	}
	return since, true
}

// notFoundSeriesInterrupted reports whether the reconcile before this 404 check reported something else than a 404
// check: the pool's Deleting condition, as this reconcile read it, is not True with one of the two reasons
// clusterGoneForDelete reports (WaitingForWorkloadCluster, IBMClusterNotVisible). A 401, 403 or 400 to GetCluster and a
// credentials problem report IBMAPIError, a missing IBMCloudManagedCluster WaitingForInfrastructure, and a status that
// did not reach the API server none: in each case the series of 404 checks was broken, and the grace period starts
// again at this check (poolNotFoundSince), so that DeleteLookupGracePeriod is never made of time in which the deletion
// reported something else. Cluster API keeps the ClusterCache's observations only in memory, and noteWorkloadAnswer
// carries them into the record only at a reconcile, so an answer between the last reconcile of such a report and a
// controller restart would otherwise be lost while the grace period kept running. A transient failure (a 5xx, a
// timeout, a 429) reports nothing and does not break the series: the ClusterCache keeps trying in the meantime and
// noteWorkloadAnswer records what it sees. Using the reason only ever lengthens the wait. The caller reads it before
// the 404 check reports: nothing on the path from ReconcileDelete to clusterGoneForDelete reports before it.
func (s *MachinePoolScope) notFoundSeriesInterrupted() bool {
	deleting := conditions.Get(s.Pool, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
	if deleting == nil || deleting.Status != metav1.ConditionTrue {
		return true
	}
	return deleting.Reason != string(ReasonWaitingForWorkloadCluster) && deleting.Reason != MachinePoolIBMClusterNotVisibleReason
}

// noteWorkloadAnswer records, on a reconcile of a pool deletion with a series of 404 checks on record
// (recordedNotFoundSince), that the workload cluster answered since the series began
// (PoolIBMClusterNotFoundAnsweredAnnotation), before the reconcile goes on to report whatever it reports: a 401, 403 or
// 400 to GetCluster, a credentials problem, a missing IBMCloudManagedCluster, a transient failure or the 404 check
// itself. The ClusterCache keeps probing the
// workload cluster while the deletion reports something else, but Cluster API keeps what it saw only in memory, so an
// answer that only the next 404 check would read is lost when the controller restarts before that check. It makes no
// IBM call and reports nothing; a cache error other than not connected records nothing (the 404 check reports it as
// transient). ctx is the reconcile context.
func (s *MachinePoolScope) noteWorkloadAnswer(ctx context.Context) {
	now := s.params.Clock.Now()
	since, recorded := s.recordedNotFoundSince(now)
	if !recorded {
		return
	}
	connected, health, err := s.workloadView(ctx)
	if err != nil {
		ctrl.LoggerFrom(ctx).V(4).Info("The ClusterCache could not tell whether the workload cluster answered since IBM's 404",
			"cause", err.Error())
		return
	}
	if answeredSince(connected, health, since) {
		s.recordWorkloadAnswered(now)
	}
}

// workloadView returns what this controller process's ClusterCache knows of the Cluster's workload cluster: whether it
// is connected (GetClient returned a client) and its health checking state, in which Cluster API counts every
// connection attempt and every health probe (cluster-api v1.14.4 controllers/clustercache cluster_accessor.go Connect
// and HealthCheck), empty until the cache has tried. err is GetClient's error other than ErrClusterNotConnected. ctx is
// the reconcile context.
func (s *MachinePoolScope) workloadView(ctx context.Context) (connected bool, health clustercache.HealthCheckingState, err error) {
	key := client.ObjectKeyFromObject(s.Cluster)
	_, cacheErr := s.params.ClusterCache.GetClient(ctx, key)
	if cacheErr != nil && !errors.Is(cacheErr, clustercache.ErrClusterNotConnected) {
		return false, clustercache.HealthCheckingState{}, cacheErr
	}
	return cacheErr == nil, s.params.ClusterCache.GetHealthCheckingState(ctx, key), nil
}

// answeredSince reports whether the workload cluster answered with its kubeconfig since since: the ClusterCache is
// connected now, or its latest successful probe is not older than since, which also catches a cache that connected and
// disconnected again between two reconciles.
//
// Parameters:
//   - connected is whether the ClusterCache is connected now (workloadView).
//   - health is its health checking state (workloadView).
//   - since is the start of the series of 404 checks.
func answeredSince(connected bool, health clustercache.HealthCheckingState, since time.Time) bool {
	return connected || !health.LastProbeSuccessTime.Before(since)
}

// recordWorkloadAnswered records in PoolIBMClusterNotFoundAnsweredAnnotation that the workload cluster answered in the
// current run of 404 answers, at now, unless a record exists: the first answer is kept, so that later checks do not
// rewrite the pool. now is the clock's time.
func (s *MachinePoolScope) recordWorkloadAnswered(now time.Time) {
	if _, recorded := s.Pool.Annotations[PoolIBMClusterNotFoundAnsweredAnnotation]; recorded {
		return
	}
	metav1.SetMetaDataAnnotation(&s.Pool.ObjectMeta, PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(now))
}

// forgetClusterNotFound removes the record of a run of 404 answers once IBM answers GetCluster with the cluster: the
// run is over, and a later 404 starts a new one.
func (s *MachinePoolScope) forgetClusterNotFound() {
	delete(s.Pool.Annotations, PoolIBMClusterNotFoundSinceAnnotation)
	delete(s.Pool.Annotations, PoolIBMClusterNotFoundAnsweredAnnotation)
}

// PoolClusterNotFoundVerdict is what a pool deletion does when IBM answers its GetCluster with 404
// (DecidePoolClusterNotFound).
type PoolClusterNotFoundVerdict string

const (
	// PoolClusterAlive means: the ClusterCache is connected, so the workload cluster lives; the finalizer stays
	// (IBMClusterNotVisible) until IBM finds the cluster again or a human removes it.
	PoolClusterAlive PoolClusterNotFoundVerdict = "Alive"
	// PoolClusterNotChecked means: the ClusterCache is not connected, but the workload cluster answered earlier in the
	// run of 404 answers (PoolIBMClusterNotFoundAnsweredAnnotation). The cluster may still run, so the finalizer stays
	// (IBMClusterNotVisible) until the cache connects again, IBM finds the cluster again, or a human removes it.
	PoolClusterNotChecked PoolClusterNotFoundVerdict = "NotChecked"
	// PoolClusterRecheck means: the ClusterCache is not connected and the workload cluster has not answered in the run,
	// but the evidence that it is gone is not complete: the series of 404 checks is younger than DeleteLookupGracePeriod,
	// or the ClusterCache of this controller process has not tried to connect since the series began. CAPIBM waits for
	// the cache (WaitingForWorkloadCluster) and checks again.
	PoolClusterRecheck PoolClusterNotFoundVerdict = "Recheck"
	// PoolClusterGone means: the workload cluster's evidence is complete and counts the cluster as gone, and the pool with
	// it; the finalizer goes unless IBM's account-wide cluster listing still shows the cluster alive
	// (keepWhileListedAlive).
	PoolClusterGone PoolClusterNotFoundVerdict = "Gone"
)

// PoolClusterNotFoundInput is what DecidePoolClusterNotFound judges.
type PoolClusterNotFoundInput struct {
	// Connected is true when the ClusterCache returned a client for the workload cluster.
	Connected bool
	// SeenAnswering is true when the workload cluster answered earlier in the run of 404 answers
	// (PoolIBMClusterNotFoundAnsweredAnnotation is on the pool).
	SeenAnswering bool
	// WithinGrace is true while the current series of 404 checks began less than DeleteLookupGracePeriod ago
	// (PoolIBMClusterNotFoundSinceAnnotation).
	WithinGrace bool
	// ConnectFailed is true when the ClusterCache of this controller process tried to connect to, or probe, the
	// workload cluster after the series began, and its latest try failed (its health checking state counts consecutive
	// failures since a try that is not older than the series).
	ConnectFailed bool
}

// DecidePoolClusterNotFound judges a pool deletion whose GetCluster IBM answered with 404, by the ClusterCache's
// connection to the workload cluster, as DecideNotFoundProbe judges the control plane's stored kubeconfig: a connection
// shows the cluster alive, and a missing one is inconclusive, because the cache also has none right after a controller
// restart, while it retries a failed connect, and after a network failure. A deletion that saw the cluster answering in
// the run of 404 answers keeps its finalizer. Any other waits until the series of 404 checks is DeleteLookupGracePeriod
// old and this controller's ClusterCache has tried and failed to connect since the series began, so that neither a
// restart nor a stopped controller turns a cache that has not tried yet into evidence; a cluster that was deleted out
// of band, whose API server never answers again, then still loses its pools' finalizers, once IBM's account-wide
// cluster listing does not show it alive either (keepWhileListedAlive, which runs only after this verdict). in is what
// was observed.
func DecidePoolClusterNotFound(in PoolClusterNotFoundInput) PoolClusterNotFoundVerdict {
	switch {
	case in.Connected:
		return PoolClusterAlive
	case in.SeenAnswering:
		return PoolClusterNotChecked
	case in.WithinGrace || !in.ConnectFailed:
		return PoolClusterRecheck
	default:
		return PoolClusterGone
	}
}

// poolToRemove finds the IBM pool to remove. When IBM no longer lists it, or lists it as deleted, the deletion is
// complete: the token is released (it is held only by a removal of this pool) and the finalizer may go. A pool of
// another flavor is not this object's: it stays, with a Warning event, once this pool's own unfinished drain is
// reverted (releaseOwnDrain).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
func (s *MachinePoolScope) poolToRemove(ctx context.Context, clients *poolClients) (*kubernetesservice.WorkerPool, Outcome, bool) {
	clusterID := s.ControlPlane.Status.ClusterID
	pools, err := clients.kubernetes.ListWorkerPools(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return nil, s.ibmProblem(clients, kubernetesservice.OpListWorkerPools,
			fmt.Sprintf("listing the worker pools of IBM cluster %s", clusterID), err), true
	}
	pool := poolNamed(pools, s.Pool.Spec.PoolName)
	if pool == nil || pool.ActualState == WorkerStateDeleted {
		if err := s.releaseToken(ctx); err != nil {
			return nil, Transient(err), true
		}
		s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
		return nil, Done(), true
	}
	if pool.Flavor != s.Pool.Spec.Flavor {
		reverted, outcome, released := s.releaseOwnDrain(ctx)
		if !released {
			return nil, outcome, true
		}
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, EventPoolNotRemoved, "IBM worker pool %s stays: it has "+
			"flavor %s, not this object's %s, so it is not this object's pool%s", pool.Name, pool.Flavor, s.Pool.Spec.Flavor,
			revertedNote(reverted))
		return nil, Done(), true
	}
	return pool, Outcome{}, false
}

// releaseOwnDrain ends this pool's worker removal when its deletion leaves the IBM pool alone (another object still
// claims it, or it has another flavor): once the finalizer is gone, nothing carries that removal on. It reverts
// CAPIBM's cordon of every Node that carries this pool's drain-owner marker (drain.Helper.Uncordon reverts only CAPIBM's
// own changes, so a cordon a human set stays), clears status.disruption and releases the disruption token. Left behind,
// the markers would keep those Nodes cordoned and out of the load balancers for good, and the object that keeps the IBM
// pool could never drain them (drain.ErrDrainOwnerConflict). It returns how many Nodes it reverted and true when the
// finalizer may go; otherwise the outcome to return.
//
// A removal whose IBM call went out is waited out first, however long it takes, as DecideDisruptionStep waits out a
// removal whose reason went away after its call: IBM may still remove those workers (it retries an accepted worker
// operation until it is done, which during a large IBM disruption can take hours, as the IKS API team confirmed), and
// their Nodes must stay drained until it has. The wait ends once no Node carries the marker (IBM removed the workers,
// and their Nodes with them, or a human removed the marker after checking that IBM never took the call); once the call
// is older than WorkerStuckAfter, the message says so and names that way out. CAPIBM then reverts its cordon and
// load-balancer exclusion on the recorded victims' Nodes that no longer carry a drain-owner marker
// (revertUnownedVictims), so that way out leaves no cordoned Node behind. Time alone never reverts the cordons.
// While the workload cluster is not connected the markers cannot be read: a removal that status.disruption records
// waits for the connection, unless both exclusion annotations say that the pool needs nothing from the workload
// cluster; without a recorded removal nothing is known to revert, and the finalizer goes.
//
// Parameters:
//   - ctx is the reconcile context.
func (s *MachinePoolScope) releaseOwnDrain(ctx context.Context) (int, Outcome, bool) {
	disruption := s.Pool.Status.Disruption
	workload, err := s.params.ClusterCache.GetClient(ctx, client.ObjectKeyFromObject(s.Cluster))
	switch {
	case errors.Is(err, clustercache.ErrClusterNotConnected):
		knobs := DrainKnobsFor(s.MachinePool, s.Pool)
		if disruption.Operation == "" || (knobs.ExcludeDraining && knobs.ExcludeVolumeDetachWait) {
			return s.dropOwnDrain(ctx, 0)
		}
		reason := string(ReasonWaitingForWorkloadCluster)
		s.report(reason, fmt.Sprintf("IBM worker pool %s stays, and the %s removal of this pool is unfinished; CAPIBM "+
			"reverts its cordons once the workload cluster is connected, and then removes the finalizer", s.Pool.Spec.PoolName,
			disruption.Operation))
		return 0, NotDone(IntervalGuarded, reason), false
	case err != nil:
		return 0, Transient(fmt.Errorf("getting the workload cluster client of Cluster %s: %w", s.Cluster.Name, err)), false
	}
	nodes := &corev1.NodeList{}
	if err := workload.List(ctx, nodes); err != nil {
		return 0, Transient(fmt.Errorf("listing the Nodes of Cluster %s: %w", s.Cluster.Name, err)), false
	}
	var marked []corev1.Node
	for i := range nodes.Items {
		if hasDrainOwner(&nodes.Items[i], s.Pool) {
			marked = append(marked, nodes.Items[i])
		}
	}
	if len(marked) == 0 {
		reverted, err := s.revertUnownedVictims(ctx, workload, nodes.Items)
		if err != nil {
			return 0, Transient(err), false
		}
		return s.dropOwnDrain(ctx, reverted)
	}
	if sent := disruption.IBMRequestTime.Time; !sent.IsZero() {
		// Deleting's own reason: the removal's reason (Resizing, ReplacingWorker) belongs to WorkerPoolReady and
		// WorkersUpToDate, and would say that the pool is resized or a worker replaced while the deletion only waits.
		reason := infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason
		message := fmt.Sprintf("IBM worker pool %s stays, and the %s removal of this pool asked IBM at %s to remove "+
			"workers; their %d Nodes stay cordoned until IBM has removed them, then CAPIBM removes the finalizer",
			s.Pool.Spec.PoolName, disruption.Operation, sent.UTC().Format(time.RFC3339), len(marked))
		if s.params.Clock.Now().Sub(sent) > WorkerStuckAfter {
			message += fmt.Sprintf("; %s: IBM has shown no end of it for more than %d minutes. IBM retries an accepted "+
				"call until it is done; if IBM never took it, remove the annotation %s%s from those Nodes to let CAPIBM revert "+
				"its cordons and load-balancer exclusions and remove the finalizer", ReasonWorkerOperationStuck,
				int(WorkerStuckAfter.Minutes()), infrav1.NodeAnnotationPrefix, drain.MarkerDrainOwner)
		}
		s.report(reason, message)
		return 0, NotDone(IntervalPoolTransition, reason), false
	}
	helper := &drain.Helper{Client: workload, Clock: s.params.Clock, EvictionBudget: EvictionBudgetPerReconcile,
		AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	for i := range marked {
		if err := helper.Uncordon(ctx, &marked[i]); err != nil {
			return 0, Transient(err), false
		}
	}
	return s.dropOwnDrain(ctx, len(marked))
}

// revertUnownedVictims reverts CAPIBM's cordon and load-balancer exclusion on the Nodes of the workers status.disruption
// records (workerIDs) that no longer carry any drain-owner marker, and returns how many Nodes it changed. That is the
// way out releaseOwnDrain names once a removal call is older than WorkerStuckAfter: a human who checked that IBM never
// took the call removes the drain-owner annotation from those Nodes, and CAPIBM then reverts the rest of its drain
// before the finalizer goes. Without this, removing the annotation would only stop the wait: the Nodes would stay
// cordoned, labelled node.kubernetes.io/exclude-from-external-load-balancers and carrying CAPIBM's other markers, with
// no object left to revert them. drain.Helper.Uncordon reverts only what CAPIBM's cordoned and excluded-from-lb markers
// record, so a cordon or label a human set stays; a Node another pool's drain-owner marker is on is left alone, as is
// every Node whose worker is gone (IBM removed it, and its Node with it).
//
// Parameters:
//   - ctx is the reconcile context.
//   - workload is the workload cluster's client.
//   - nodes are every Node of the workload cluster, as releaseOwnDrain listed them.
//
// It returns the error of finding the Nodes (the cluster's account) or of an Uncordon; the caller requeues.
func (s *MachinePoolScope) revertUnownedVictims(ctx context.Context, workload client.Client, nodes []corev1.Node) (int, error) {
	victims := s.Pool.Status.Disruption.WorkerIDs
	if len(victims) == 0 {
		return 0, nil
	}
	account, err := AccountIDFromCRN(s.ControlPlane.Status.ClusterCRN)
	if err != nil {
		return 0, fmt.Errorf("finding the Nodes of pool %s: %w", s.Pool.Spec.PoolName, err)
	}
	helper := &drain.Helper{Client: workload, Clock: s.params.Clock, EvictionBudget: EvictionBudgetPerReconcile,
		AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	reverted := 0
	victimNodes := VictimNodes(nodes, account, s.ControlPlane.Status.ClusterID, victims)
	for i := range victimNodes {
		node := &victimNodes[i]
		if _, owned := node.Annotations[helper.MarkerKey(drain.MarkerDrainOwner)]; owned {
			continue
		}
		_, cordoned := node.Annotations[helper.MarkerKey(drain.MarkerCordoned)]
		_, excluded := node.Annotations[helper.MarkerKey(drain.MarkerExcludedFromLB)]
		if !cordoned && !excluded {
			continue
		}
		if err := helper.Uncordon(ctx, node); err != nil {
			return 0, err
		}
		reverted++
	}
	return reverted, nil
}

// dropOwnDrain releases the disruption token when this pool holds it and clears status.disruption: the last step of
// releaseOwnDrain, which then lets the finalizer go.
//
// Parameters:
//   - ctx is the reconcile context.
//   - reverted is how many Nodes releaseOwnDrain reverted, passed through.
func (s *MachinePoolScope) dropOwnDrain(ctx context.Context, reverted int) (int, Outcome, bool) {
	if err := s.releaseToken(ctx); err != nil {
		return 0, Transient(err), false
	}
	s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
	return reverted, Done(), true
}

// revertedNote is the part of the WorkerPoolNotRemoved event that says how many Nodes releaseOwnDrain reverted; "" for
// none.
//
// Parameters:
//   - reverted is that number.
func revertedNote(reverted int) string {
	if reverted == 0 {
		return ""
	}
	return fmt.Sprintf("; CAPIBM reverted its cordon of %d Nodes of this pool's unfinished removal", reverted)
}

// disruptionToken returns the handle of the Cluster's disruption token for this pool.
func (s *MachinePoolScope) disruptionToken() (*DisruptionToken, error) {
	return NewDisruptionToken(DisruptionTokenParams{Client: s.params.Client, APIReader: s.params.APIReader,
		Clock: s.params.Clock, Cluster: s.Cluster, Pool: s.Pool})
}

// releaseToken releases the disruption token when this pool holds it; another pool's token is never touched. ctx is
// the reconcile context.
func (s *MachinePoolScope) releaseToken(ctx context.Context) error {
	token, err := s.disruptionToken()
	if err != nil {
		return err
	}
	return token.Release(ctx)
}

// poolRemoval is one reconcile of the DeletePool removal: what was observed, and the handles that carry out the step
// DecideDisruptionStep chooses. The steps every removal shares (recording status.disruption, the drain, the IBM call
// and the hold after a refusal) are its runner's (removal_runner.go).
type poolRemoval struct {
	s            *MachinePoolScope
	clients      *poolClients
	pool         *kubernetesservice.WorkerPool
	workers      []kubernetesservice.Worker
	clusterState string

	// victims are the IDs of the pool's workers that IBM does not list as deleted, sorted.
	victims []string
	// token is the Cluster's disruption token.
	token *DisruptionToken
	// allNodes are every Node of the workload cluster; none while it is not connected.
	allNodes []corev1.Node
	// runner carries out the shared removal steps for the pool's workers; observe builds it.
	runner *removalRunner
}

// maxDeleteDecisions bounds the decisions of one reconcile: acquiring the token and handing a replace or scale-down
// over each ask for a new decision, and neither can repeat.
const maxDeleteDecisions = 3

// run observes, decides and carries out one step of the removal. ctx is the reconcile context.
func (r *poolRemoval) run(ctx context.Context) (Outcome, bool) {
	if err := r.observe(ctx); err != nil {
		return Transient(err), false
	}
	if len(r.victims) == 0 {
		return r.removeEmptyPool(ctx)
	}
	o, err := r.observation(ctx)
	if err != nil {
		return Transient(err), false
	}
	for range maxDeleteDecisions {
		decision, err := DecideDisruptionStep(o)
		if err != nil {
			return Transient(err), false
		}
		switch decision.Step {
		case StepAcquireToken:
			status, err := r.token.Acquire(ctx)
			if err != nil {
				return Transient(err), false
			}
			o.Token = status.State
		case StepHandOver:
			// A replace or scale-down of this pool becomes the pool deletion, in any phase, keeping every cordon and
			// the token.
			r.handOver(decision.Phase)
			o.Operation, o.Phase = infrav1.WorkerDisruptionOperationDeletePool, decision.Phase
		default:
			return r.apply(ctx, decision)
		}
		if o.Drain, err = r.drainProgress(ctx, o); err != nil {
			return Transient(err), false
		}
	}
	return Transient(errors.New("managed: the pool deletion did not settle on a step (programming error)")), false
}

// observe lists the victims, builds the token handle, reads the workload cluster's Nodes when it is connected, and
// builds the runner of the removal: the pool's RemoveWorkerPool call, reported on Deleting, with the cluster state that
// observeClusterForDelete read from IBM in this reconcile. ctx is the reconcile context.
func (r *poolRemoval) observe(ctx context.Context) error {
	for _, w := range r.workers {
		if w.PoolID == r.pool.ID && w.ActualState != WorkerStateDeleted && !slices.Contains(r.victims, w.ID) {
			r.victims = append(r.victims, w.ID)
		}
	}
	slices.Sort(r.victims)
	token, err := r.s.disruptionToken()
	if err != nil {
		return err
	}
	r.token = token
	workload, victimNodes, err := r.observeWorkload(ctx)
	if err != nil {
		return err
	}
	clusterID, resourceGroupID := r.s.ControlPlane.Status.ClusterID, r.s.InfraCluster.Spec.ResourceGroup.ID
	poolID := r.pool.ID
	r.runner, err = newRemovalRunner(removalRunnerInput{
		scope: r.s, clients: r.clients, pool: r.pool,
		operation: infrav1.WorkerDisruptionOperationDeletePool, victims: r.victims, clusterState: r.clusterState,
		call: removalCall{op: kubernetesservice.OpRemoveWorkerPool,
			action: fmt.Sprintf("removing worker pool %s of IBM cluster %s", r.pool.Name, clusterID),
			send: func(ctx context.Context) error {
				return r.clients.kubernetes.RemoveWorkerPool(ctx, clusterID, resourceGroupID, poolID)
			}},
		// Deleting is True while the pool is deleted (MachinePoolScope.report). The deletion reads the record only
		// within DisruptionSettleDelay of its latest call, so the reason alone is the record (refusalRecord.message).
		refusal: refusalRecord{condition: infrav1.IBMCloudManagedMachinePoolDeletingCondition, status: metav1.ConditionTrue},
		report:  r.reportDeleting, workload: workload, victimNodes: victimNodes,
	})
	return err
}

// observeWorkload reads every Node of the workload cluster through ClusterCache and returns the client and the Nodes of
// the victims; it keeps every Node for the drain-owner markers of other pools (allNodes). A workload cluster that is not
// connected is no error: it returns no client and no Node, and every step that needs them waits
// (WaitingForWorkloadCluster). ctx is the reconcile context.
func (r *poolRemoval) observeWorkload(ctx context.Context) (client.Client, []corev1.Node, error) {
	workload, err := r.s.params.ClusterCache.GetClient(ctx, client.ObjectKeyFromObject(r.s.Cluster))
	if errors.Is(err, clustercache.ErrClusterNotConnected) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("getting the workload cluster client of Cluster %s: %w", r.s.Cluster.Name, err)
	}
	nodes := &corev1.NodeList{}
	if err := workload.List(ctx, nodes); err != nil {
		return nil, nil, fmt.Errorf("listing the Nodes of Cluster %s: %w", r.s.Cluster.Name, err)
	}
	account, err := AccountIDFromCRN(r.s.ControlPlane.Status.ClusterCRN)
	if err != nil {
		return nil, nil, fmt.Errorf("finding the Nodes of pool %s: %w", r.s.Pool.Spec.PoolName, err)
	}
	r.allNodes = nodes.Items
	return workload, VictimNodes(nodes.Items, account, r.s.ControlPlane.Status.ClusterID, r.victims), nil
}

// needsNoWorkloadCluster reports whether the removal can run without the workload cluster: with both exclusion
// annotations set nothing is cordoned, evicted or waited for, and a Cluster API Machine with both is deleted without
// its workload cluster too. It keeps the documented escape hatch open for a pool whose workload cluster is unreachable
// (a private-only cluster, an expired admin certificate after a long pause, a broken API server). Another pool's
// drain-owner marker cannot be read then; the token and CheckDisruption still apply.
func (r *poolRemoval) needsNoWorkloadCluster() bool {
	return r.runner.knobs.ExcludeDraining && r.runner.knobs.ExcludeVolumeDetachWait
}

// observation is what DecideDisruptionStep reads for the removal. ctx is the reconcile context.
func (r *poolRemoval) observation(ctx context.Context) (DisruptionObservation, error) {
	disruption := r.s.Pool.Status.Disruption
	operation := disruption.Operation
	if operation == "" {
		operation = infrav1.WorkerDisruptionOperationDeletePool
	}
	if operation == infrav1.WorkerDisruptionOperationSurge {
		// A surge cycle is handed over as a removal of chosen workers by name. Before its first cordon (Surging) and after
		// its victims are gone (WaitingForReplacement, or WaitingForRemoval without victims) nothing of it is drained,
		// so the deletion starts at its own Gated step; from Draining on its cordons are kept and the deletion restarts
		// at Draining (StepHandOver, handOver drops the cycle's record and annotation).
		operation = infrav1.WorkerDisruptionOperationScaleDown
		if disruption.Phase == infrav1.WorkerDisruptionPhaseSurging || len(disruption.WorkerIDs) == 0 ||
			disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForReplacement {
			disruption.Phase = ""
		}
	}
	tokenStatus, err := r.token.Status(ctx)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The drain-owner markers of a pool that no longer exists hold no drain: they are left out of the gate, and the drain
	// step takes them over on a Node of this pool.
	owners, err := r.runner.drainingPools(ctx, r.token, r.allNodes)
	if err != nil {
		return DisruptionObservation{}, err
	}
	gate, err := r.check(false)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The pre-call gate checks the cluster state of this reconcile again before CheckDisruption: RemoveWorkerPool is
	// never sent to a cluster that turned scaled_down or unsupported during a long drain.
	preCall, err := r.runner.preCallGate(r.check)
	if err != nil {
		return DisruptionObservation{}, err
	}
	o := DisruptionObservation{
		Operation:             operation,
		Phase:                 disruption.Phase,
		ResumeFromNodeMarkers: disruption.Phase == "" && r.ownsADrain(),
		Now:                   r.s.params.Clock.Now(),
		IBMRequestTime:        disruption.IBMRequestTime.Time,
		PoolDeleting:          true,
		TriggerActive:         true,
		Token:                 tokenStatus.State,
		// The Gated step of DecideDisruptionStep holds while this is false. A removal that needs nothing from the
		// workload cluster reports it as reachable for what it does, so that an unreachable workload cluster does not
		// hold it for ever; with both exclusions every later step counts the drain and the detach wait as finished
		// before it looks at the connection.
		WorkloadClusterConnected: r.runner.drain != nil || r.needsNoWorkloadCluster(),
		Gates: DisruptionGates{
			ClusterStateAllows: r.runner.clusterStateCheck().Allowed,
			Disruption:         gate,
			OtherDrainOwners:   owners,
		},
		PreCallGate: preCall,
		IBM:         RemovalProgress{Removing: slices.Contains(PoolNameReleasedStates(), r.pool.ActualState)},
	}
	r.runner.resumed = o.ResumeFromNodeMarkers
	o.Drain, err = r.drainProgress(ctx, o)
	return o, err
}

// check is CheckDisruption for removing every ready worker of the pool. skipSettleDelay selects the pre-call gate,
// which leaves out the settle delay. Both the gate and the pre-call gate get the controller's first-seen times
// (MachinePoolScopeInput.TransitionalSince), so that a worker IBM has left transitional for longer than
// WorkerStuckAfter, in any pool, is reported as WorkerOperationStuck; it still holds the deletion.
func (r *poolRemoval) check(skipSettleDelay bool) (DisruptionCheckResult, error) {
	ready := 0
	for _, w := range r.workers {
		if w.PoolID == r.pool.ID && IsWorkerReady(w) {
			ready++
		}
	}
	return CheckDisruption(DisruptionCheck{
		Operation:         infrav1.WorkerDisruptionOperationDeletePool,
		Distribution:      r.s.ControlPlane.Spec.Distribution,
		Now:               r.s.params.Clock.Now(),
		Workers:           r.workers,
		TransitionalSince: r.s.firstSeen,
		Pools:             r.s.clusterPools,
		RemovedReady:      ready,
		SkipSettleDelay:   skipSettleDelay,
	})
}

// ownsADrain reports whether a victim Node carries this pool's drain-owner marker: a clusterctl move or a lost status
// patch cleared status.disruption mid-drain, and the drain resumes instead of starting over.
func (r *poolRemoval) ownsADrain() bool {
	key := infrav1.NodeAnnotationPrefix + drain.MarkerDrainOwner
	owner := DrainOwner(r.s.Pool)
	for i := range r.runner.victimNodes {
		if r.runner.victimNodes[i].Annotations[key] == owner {
			return true
		}
	}
	return false
}

// drainProgress observes the drain for the effective phase of o: Draining evicts, the phases after it check without
// evicting, and earlier or later phases need no drain observation. Nothing is cordoned or evicted before this pool
// holds the disruption token, so that a Cluster has one disruption at a time; DecideDisruptionStep asks for the token
// before it reads the drain. The exclusions are known without the workload cluster, and so are the time limits
// (disconnectedProgress): the drain limit once a drain start is recorded, the detach limit once the step into
// WaitingForVolumeDetach recorded its start. Each kind of observation runs at most once per reconcile.
//
// Parameters:
//   - ctx is the reconcile context.
//   - o is the observation so far.
func (r *poolRemoval) drainProgress(ctx context.Context, o DisruptionObservation) (DrainProgress, error) {
	runner := r.runner
	phase := o.Phase
	if phase == "" && o.ResumeFromNodeMarkers {
		phase = infrav1.WorkerDisruptionPhaseDraining
	}
	if o.Token != TokenHeld || !isPreCallPhase(phase) || o.Operation != infrav1.WorkerDisruptionOperationDeletePool {
		return DrainProgress{Excluded: runner.knobs.ExcludeDraining, DetachExcluded: runner.knobs.ExcludeVolumeDetachWait}, nil
	}
	if runner.drain == nil {
		return runner.disconnectedProgress(), nil
	}
	if runner.drainResult == nil || (phase == infrav1.WorkerDisruptionPhaseDraining && !runner.evicted) {
		if err := runner.runDrain(ctx, phase == infrav1.WorkerDisruptionPhaseDraining); err != nil {
			return DrainProgress{}, err
		}
	}
	return runner.drainResult.Progress, nil
}

// handOver rewrites status.disruption as the pool deletion of every worker of the pool, keeping drainStartTime and
// ibmRequestTime, so that the drain time limits and DisruptionSettleDelay still count from the earlier drain and IBM
// call. It clears volumeDetachStartTime: the pool deletion adds Nodes that are not drained yet, and their volumes only
// start to detach once they are, so a detach wait counted from the earlier, smaller removal could end before theirs
// began. The detach wait of the whole pool begins anew when it reaches WaitingForVolumeDetach, which can only make the
// wait of the earlier victims longer. phase is the decision's phase: Draining for a removal in flight, "" when nothing
// was cordoned yet. A surge cycle's record (status.disruption.surge) and its surge-cycle annotation go with the
// hand-over: the pool deletion drains and removes every worker, the cycle's own ones too, so nothing is left for them to
// resume.
func (r *poolRemoval) handOver(phase infrav1.WorkerDisruptionPhase) {
	disruption := &r.s.Pool.Status.Disruption
	delete(r.s.Pool.Annotations, infrav1.SurgeCycleAnnotation)
	if phase == "" {
		*disruption = infrav1.WorkerDisruptionStatus{}
		return
	}
	disruption.Operation = infrav1.WorkerDisruptionOperationDeletePool
	disruption.Phase = phase
	disruption.WorkerIDs = slices.Clone(r.victims)
	disruption.VolumeDetachStartTime = metav1.Time{}
	disruption.Surge = infrav1.SurgeCycleStatus{}
}

// apply carries out the decision of this reconcile (the DecideDisruptionStep steps, as the pool deletion uses them).
//
// Parameters:
//   - ctx is the reconcile context.
//   - d is the decision.
func (r *poolRemoval) apply(ctx context.Context, d DisruptionDecision) (Outcome, bool) {
	runner := r.runner
	switch d.Step {
	case StepWait:
		if d.ReleaseToken {
			if err := r.token.Release(ctx); err != nil {
				return Transient(err), false
			}
		}
		return runner.wait(d, IntervalGuarded), false
	case StepDrain:
		if !runner.evicted {
			if err := runner.runDrain(ctx, true); err != nil {
				return Transient(err), false
			}
		}
		if runner.drainResult.Progress.Blocked {
			// The first drain of a removal runs after the decision; its refusals are reported right away, so that the
			// next reconcile sees DrainBlocked as the previous reason and does not announce it again.
			d.DrainingReason = ReasonDrainBlocked
		}
		runner.record(d.Phase)
		return runner.wait(d, IntervalDrainRetry), false
	case StepWaitForVolumeDetach:
		runner.record(d.Phase)
		return runner.wait(d, IntervalDrainRetry), false
	case StepHold:
		runner.record(d.Phase)
		return runner.wait(d, IntervalGuarded), false
	case StepCallIBM:
		return runner.callIBM(ctx, d), false
	case StepWaitForIBM:
		runner.record(d.Phase)
		if hold, held := runner.refusalHold(d); held {
			return runner.wait(hold, IntervalGuarded), false
		}
		return runner.wait(d, IntervalPoolTransition), false
	case StepWaitForRemoval:
		r.recordRemoval(d.Phase)
		return runner.wait(d, IntervalPoolTransition), false
	default:
		// StepComplete cannot come: the deletion completes in poolToRemove once IBM no longer lists the pool, before any
		// decision. Abort, Stop and None belong to other operations or to a Cluster deletion.
		return Transient(fmt.Errorf("managed: step %s is not a step of a pool deletion (programming error)", d.Step)), false
	}
}

// recordRemoval records phase (WaitingForRemoval) like every step, and sets ibmRequestTime to now when it is still
// zero: IBM removes the pool without a CAPIBM call (out of band, or after a clusterctl move lost the status of a call),
// and the stuck timer of the removal counts from it (StepWaitForRemoval).
//
// Parameters:
//   - phase is the phase the step records.
func (r *poolRemoval) recordRemoval(phase infrav1.WorkerDisruptionPhase) {
	disruption := &r.s.Pool.Status.Disruption
	if disruption.IBMRequestTime.IsZero() {
		disruption.IBMRequestTime = metav1.NewTime(r.s.params.Clock.Now())
	}
	r.runner.record(phase)
}

// reportDeleting reports a decision on Deleting=True with the decision's reason and message (MachinePoolScope.report);
// a decision without a reason leaves Deleting as it is. It is the runner's report of the pool deletion. d is the
// decision.
func (r *poolRemoval) reportDeleting(d DisruptionDecision) {
	if d.Reason != "" {
		r.s.report(string(d.Reason), d.Message)
	}
}

// removeEmptyPool removes a pool without workers: no Node to drain and no ready capacity to take away, so neither the
// token nor status.disruption (whose workerIDs need a worker) is used. The cluster state and IBM's minimum still gate
// the call, and lastDisruptionTime keeps a second call out of DisruptionSettleDelay. As in callIBM, Deleting names the
// call before the persist, for refusalHold. ctx is the reconcile context.
func (r *poolRemoval) removeEmptyPool(ctx context.Context) (Outcome, bool) {
	if err := r.token.Release(ctx); err != nil {
		return Transient(err), false
	}
	r.s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
	if d, blocked, err := r.emptyPoolGate(); err != nil || blocked {
		if err != nil {
			return Transient(err), false
		}
		return r.runner.wait(d, IntervalGuarded), false
	}
	r.s.Pool.Status.LastDisruptionTime = metav1.NewTime(r.s.params.Clock.Now())
	r.runner.report(DisruptionDecision{Reason: ReasonRemovingWorkerPool, Message: "the pool has no workers; asking IBM to remove it"})
	result, outcome, done := r.runner.sendCall(ctx, r.runner.call)
	if done {
		return outcome, false
	}
	result.Decision.DrainingReason = ""
	interval := IntervalPoolTransition
	if result.Decision.Step == StepHold {
		interval = IntervalGuarded
	}
	return r.runner.wait(result.Decision, interval), false
}

// emptyPoolGate returns the wait of a pool without workers, and true, while IBM removes the pool, while the last
// removal call of this pool is less than DisruptionSettleDelay old (keeping the hold of a refused call, refusalHold),
// while the cluster state forbids the removal, or while IBM's minimum would be broken (CheckDisruption rule 3; rules 1
// and 2 are skipped for a removal that takes no ready worker away).
func (r *poolRemoval) emptyPoolGate() (DisruptionDecision, bool, error) {
	now := r.s.params.Clock.Now()
	last := r.s.Pool.Status.LastDisruptionTime
	switch {
	case slices.Contains(PoolNameReleasedStates(), r.pool.ActualState):
		return DisruptionDecision{Reason: ReasonRemovingWorkerPool, Message: "IBM removes the pool, which has no workers"}, true, nil
	case !last.IsZero() && now.Before(last.Add(DisruptionSettleDelay)):
		wait, _ := r.runner.refusalHold(DisruptionDecision{Reason: ReasonRemovingWorkerPool, Message: fmt.Sprintf("the pool has "+
			"no workers; it is removed from %s, %d minutes after the last removal request of this pool",
			last.Add(DisruptionSettleDelay).UTC().Format(time.RFC3339), int(DisruptionSettleDelay.Minutes()))})
		return wait, true, nil
	}
	if state := r.runner.clusterStateCheck(); !state.Allowed {
		return DisruptionDecision{Reason: state.Reason, Message: state.Message}, true, nil
	}
	gate, err := r.check(false)
	if err != nil || gate.Allowed {
		return DisruptionDecision{}, false, err
	}
	return DisruptionDecision{Reason: gate.Reason, Message: gate.Message}, true, nil
}

// hasAnnotation reports whether obj carries the annotation, whatever its value.
//
// Parameters:
//   - obj is the object.
//   - annotation is the key.
func hasAnnotation(obj metav1.Object, annotation string) bool {
	_, found := obj.GetAnnotations()[annotation]
	return found
}
