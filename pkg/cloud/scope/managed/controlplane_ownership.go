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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/secret"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"
)

// This file is the proof of possession of DecideBinding rows 2 and 5 (ProvesOwnership) and the stored-kubeconfig probe
// of the delete flow (binding row 4, and the 404 of a later poll after CAPIBM's own DELETE).
//
// The proof answers "does the kubeconfig Secret hold cluster-admin on this candidate cluster?" without trusting anything
// in the Secret but its credential: the kubeconfig is rebuilt from the Secret's user entry with the candidate's own
// control plane URL and the flavor's trust (the candidate's getCACert CA or the system roots), so the credential is
// sent only to IBM's control plane of the candidate and a forged server or CA in the Secret cannot pass. No credential
// is fetched from IBM for a candidate that is not proven (getCACert returns a CA only). The proof is
// credential-identity-agnostic: it reads only the access review's answer, never the certificate's subject or the
// SelfSubjectReview user name, so it passes after a key rotation and on a clusterctl move target that runs with other
// credentials.

// proveOwnership runs the proof of possession for candidate c of DecideBinding rows 2 and 5 and returns its result and,
// when it failed, the failing check for the condition message (BindingInput.ProofFailure), which quotes neither the
// API server nor a user name: the user name of IBM's admin certificate names an IAM identity. When IBM does not report
// the candidate's URL that spec.endpoints.management selects yet, the proof does not run and the result is
// OwnershipProofWaiting with what it waits for (proofURLWait). The kubeconfig is rebuilt with managedkubeconfig.Build,
// which takes only an inline client certificate and key, so a Secret whose user holds a bearer token, an exec plugin
// or an auth-provider cannot be proven: that is reported as a failed proof that names the client-certificate
// kubeconfig the proof needs.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the candidate GetCluster returned; it passed the candidate checks.
//
// It returns a *controlPlaneCallError when getCACert failed, and any other error when the Secret could not be read; the
// binding is then decided again on the next reconcile.
func (s *ControlPlaneScope) proveOwnership(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster) (OwnershipProof, string, error) {
	stored, err := s.loadKubeconfigSecret(ctx)
	if err != nil {
		return "", "", err
	}
	if stored == nil {
		return OwnershipProofFailed, fmt.Sprintf("there is no Secret %s", s.kubeconfigSecretName()), nil
	}
	credential, err := managedkubeconfig.ExtractClientCredential(stored.Data[secret.KubeconfigDataName])
	if err != nil {
		return OwnershipProofFailed, credentialProblem(err), nil
	}
	server, err := ManagementServerURL(s.ControlPlane.Spec.Distribution, s.ControlPlane.Spec.Endpoints.Management, c)
	if waitsFor := proofURLWait(err); waitsFor != "" {
		return OwnershipProofWaiting, waitsFor, nil
	}
	if err != nil {
		return OwnershipProofFailed, controlPlaneURLProblemText(err), nil
	}
	return s.probeOwnership(ctx, clients, c, server, credential)
}

// proofURLWait says what the proof waits for when IBM does not report the candidate's private service endpoint or VPE
// URL that spec.endpoints.management selects, and returns "" for any other result of ManagementServerURL. IBM sets
// those URLs once the control plane is deployed and may report them after masterURL (observed on IBM Cloud, see
// ManagementServerURL), and the credential goes to no other URL, so the proof has not run: the binding waits (rows 2w
// and 5w) instead of reporting a failed review and asking for a new Secret, which would not help. An empty masterURL
// (Default) keeps the failed proof of controlPlaneURLProblemText, as before the management endpoint existed: a Secret
// to prove exists only for a cluster whose control plane was deployed, which always had a masterURL. err is
// ManagementServerURL's error.
func proofURLWait(err error) string {
	var notReported *ManagementURLNotReportedError
	if !errors.As(err, &notReported) || notReported.Field == "masterURL" {
		return ""
	}
	return fmt.Sprintf("IBM does not report the cluster's %s yet (IBM sets it once the control plane is deployed)", notReported.Field)
}

// controlPlaneURLProblemText says that the candidate has no control plane URL the proof can use. The URL itself is
// IBM's (it is named by the endpoint step once the cluster is bound), so the proof's text stays the same for every bad
// value. err is ManagementServerURL's error.
func controlPlaneURLProblemText(err error) string {
	if err == nil {
		return ""
	}
	return "IBM reports no control plane URL of the cluster that CAPIBM can use"
}

// credentialProblem describes a Secret whose credential the proof cannot use. err is the error of
// managedkubeconfig.ExtractClientCredential; its text names kubeconfig entries and stays in no condition.
func credentialProblem(err error) string {
	if errors.Is(err, managedkubeconfig.ErrUnsupportedCredential) {
		return "the Secret's kubeconfig user holds no inline client certificate and key; a bearer token, an exec plugin or an " +
			"auth-provider cannot be rebuilt for the cluster's control plane URL, so the proof needs a client-certificate kubeconfig " +
			"(ibmcloud ks cluster config --admin)"
	}
	return "the Secret's value is not a kubeconfig whose current context names a user"
}

// probeOwnership rebuilds the kubeconfig for the candidate with the trust mode of the flavor, the management endpoint
// and the host of server (CATrustFor) and, after a TLS failure, the other one (a changed URL may need it; see
// CATrustFor), probes it, and reads the cluster-admin access review (ProvesOwnership).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the candidate.
//   - server is the candidate's control plane URL (ManagementServerURL), never the Secret's server.
//   - credential is the Secret's client certificate and key.
func (s *ControlPlaneScope) probeOwnership(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster, server string,
	credential managedkubeconfig.ClientCredential) (OwnershipProof, string, error) {
	primary := CATrustFor(s.ControlPlane.Spec.Distribution, s.ControlPlane.Spec.Endpoints.Management, server)
	var ca []byte
	for _, trust := range []managedkubeconfig.CATrust{primary, primary.Other()} {
		in := managedkubeconfig.Input{ClusterName: s.Cluster.Name, Server: server, Trust: trust, Credential: credential}
		if trust == managedkubeconfig.ClusterCA {
			if ca == nil {
				answer, err := clients.kubernetes.GetCACertificate(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID)
				if err != nil {
					return "", "", &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpGetCACertificate,
						action: "fetching the CA of IBM cluster " + c.ID + " for the ownership proof", err: err}
				}
				ca = answer.PEM
			}
			in.CertificateAuthorityPEM = ca
		}
		value, err := managedkubeconfig.Build(in)
		if err != nil {
			ctrl.LoggerFrom(ctx).Info("The ownership proof cannot build a kubeconfig", "ibmCluster", c.ID, "error", err.Error())
			return OwnershipProofFailed, "the Secret's credential and the cluster's CA do not form a usable kubeconfig", nil
		}
		result, err := s.params.Prober.Probe(ctx, value)
		if err == nil {
			if ProvesOwnership(result) {
				return OwnershipProofProven, "", nil
			}
			return OwnershipProofFailed, "the SelfSubjectAccessReview for verb * on resource * in group * was not allowed", nil
		}
		logProbeFailure(ctx, "ownership proof with trust "+string(trust), err)
		if workloadprobe.ReasonOf(err) != workloadprobe.FailureTLS {
			return OwnershipProofFailed, probeFailureText(err), nil
		}
	}
	return OwnershipProofFailed, fmt.Sprintf("the server certificate of %s did not verify with the cluster CA or the system roots", server), nil
}

// The delete flow's stored-kubeconfig probe: a 404 from IBM alone does not prove that a known cluster is gone.

// The annotations of a deleting control plane whose stored kubeconfig is checked because IBM answers its known IBM
// cluster ID with 404 (keepWhileKubeconfigAuthenticates): the deletion's memory of that run of 404 answers. The Deleting
// reason cannot be that memory, because the other reports of the same deletion replace it: a 401 or 403 to the lookup
// or to the account-wide listing reports PermissionDenied (deleteCallProblem), a listing that still shows the cluster
// reports OwnershipNotProven (keepWhileListedAlive), and a missing IBMCloudManagedCluster reports
// WaitingForInfrastructure. A controller restart and every other report leave the authenticated record alone; the start
// of the series of checks goes with every deletion reconcile that does not check (endNotFoundSeriesUnlessChecked), and
// the first check after a pause replaces it (cpNotFoundSince). They
// are annotations, like controlplanev1.CreateHoldAnnotation, so that no status field is spent on them; the reconcile's
// patch persists them. Only keepWhileKubeconfigAuthenticates writes them, before CAPIBM's own DELETE, and the delete
// flow removes both once a lookup no longer answers 404 for a known ID (actOnDeleteBinding, forgetClusterNotFound),
// which ends the run. Anyone who can edit the control plane can change them, as they can remove the finalizer: an
// edited start only ever lengthens the wait (cpNotFoundSince), and removing the authenticated record lets the grace
// period decide again.
const (
	// ControlPlaneIBMClusterNotFoundSinceAnnotation is the start of the current series of checks (RFC 3339, UTC): the
	// first of the consecutive deletion reconciles that each checked the stored kubeconfig because IBM answered 404,
	// since a lookup last found the cluster and since the control plane was last paused. DeleteLookupGracePeriod runs
	// from it, not from the deletionTimestamp, so that a deletion that waited long before its first 404 (for its worker
	// pools, or in PermissionDenied) still gives the API server the whole grace period to answer, and not from the first
	// 404 of the run, so that the time of a reconcile that did not check (another report, a transient failure) and of a
	// pause does not count towards the grace period. Time in which the controller does not reconcile the control plane
	// at all (stopped, or not the leader) ends no series and still counts: nothing runs then that could record it.
	ControlPlaneIBMClusterNotFoundSinceAnnotation = "ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-since"
	// ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation is when the stored kubeconfig first authenticated against the
	// cluster in the run (RFC 3339, UTC). Its presence keeps the finalizer while the kubeconfig cannot be checked,
	// whatever its value, until the kubeconfig is rejected, a lookup finds the cluster again or a human removes the
	// finalizer; the end of a series of checks keeps it.
	ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation = "ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-kubeconfig-authenticated-at"
)

// keepWhileKubeconfigAuthenticates keeps the finalizer of a deleting control plane whose IBM cluster ID IBM answers
// with 404 (binding row 4, and the 404 of a later poll after CAPIBM's own DELETE) while the CAPIBM-owned kubeconfig
// Secret recorded for that ID still authenticates against its stored server. IBM may answer 404 instead of 403 when the
// credentials CAPIBM acts with cannot see the cluster (another account or IAM scope, for example after a clusterctl
// move to a management cluster with other credentials; not yet verified against IBM Cloud), and IBM answers 404 for a
// cluster it does not find in the resource group the lookup sends as X-Auth-Resource-Group, which every lookup sends,
// Confirmed by the IKS API team (2026-11-28); IBM's codes do not tell that from a cluster that is gone. Removing the
// finalizer then would orphan a live cluster: Deleting is IBMClusterNotVisible, which names the identity by its
// Description, never by an IAM ID, the resource group and the account recorded on the Secret, and no DELETE is sent. It
// applies whether the ID came from status.clusterID (the trusted ID, row 1) or from the Secret's cluster-id with empty
// status (row 2). A probe that fails is judged by DecideNotFoundProbe: only an answer that the kubeconfig no longer
// authenticates removes the finalizer at once, unless CAPIBM's own DELETE preceded the 404
// (keepWhileProbeInconclusive). Before CAPIBM's own DELETE the check records the run of 404 answers on the control
// plane (ControlPlaneIBMClusterNotFoundSinceAnnotation, and ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation once
// the kubeconfig authenticated), so that neither a later report of the deletion nor a controller restart erases what it
// saw, and marks this reconcile as a check (notFoundChecked), which keeps the series of checks going; after that DELETE
// the record would decide nothing. kept is false when the finalizer may go; the caller then removes it as before.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
func (s *ControlPlaneScope) keepWhileKubeconfigAuthenticates(ctx context.Context, clients *controlPlaneClients) (Outcome, bool) {
	stored, err := s.loadKubeconfigSecret(ctx)
	if err != nil {
		// Without the Secret CAPIBM cannot tell a cluster it cannot see from one that is gone: keep the finalizer, retry.
		return s.deleteTransient(Transient(err), "CAPIBM could not read the kubeconfig Secret to check whether the IBM cluster "+
			"is gone; it retries"), true
	}
	clusterID := s.ControlPlane.Status.ClusterID
	if clusterID == "" && stored != nil {
		clusterID = stored.Annotations[controlplanev1.KubeconfigClusterIDAnnotation]
	}
	if !storedKubeconfigFor(stored, s.ControlPlane, clusterID) {
		return Outcome{}, false
	}
	now := s.params.Clock.Now()
	// After CAPIBM's own DELETE the 404 is the expected answer, and DecideNotFoundProbe counts every failed probe as gone
	// without the record, so no run is recorded: the common deletion writes no annotation.
	deleteRequested := !s.ControlPlane.Status.DeletionRequestTime.IsZero()
	var since time.Time
	if !deleteRequested {
		since = s.cpNotFoundSince(now)
		s.notFoundChecked = true
	}
	if _, err := s.params.Prober.Probe(ctx, stored.Data[secret.KubeconfigDataName]); err != nil {
		logProbeFailure(ctx, "stored kubeconfig of a cluster IBM reports as not found", err)
		return s.keepWhileProbeInconclusive(clients, clusterID, stored, err, since)
	}
	if _, recorded := s.ControlPlane.Annotations[ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation]; !recorded && !deleteRequested {
		// The first authentication of the run is kept, so that later checks do not rewrite the control plane.
		metav1.SetMetaDataAnnotation(&s.ControlPlane.ObjectMeta, ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation,
			bindingTime(now))
	}
	reason := controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason
	message := IBMClusterNotVisibleMessage(clients.identity.Description, clusterID, s.InfraCluster.Spec.ResourceGroup.ID,
		recordedAccount(stored))
	interval := IntervalTerminalRecheck
	if requested := s.ControlPlane.Status.DeletionRequestTime; !requested.IsZero() {
		// CAPIBM's own DELETE preceded the 404: IBM was observed to answer 404 about 5 minutes after it, and the
		// control plane may answer for a while longer, so the check is repeated at the delete cadence rather than after
		// a human's terminalRecheck.
		interval = IntervalDelete
		message += fmt.Sprintf(". CAPIBM requested its deletion at %s; this clears once IBM has removed its control plane", bindingTime(requested.Time))
	}
	s.setDeleting(reason, message)
	return NotDone(interval, reason), true
}

// cpNotFoundSince returns the start of the current series of checks of the stored kubeconfig of a known IBM cluster
// that IBM answers with 404 (ControlPlaneIBMClusterNotFoundSinceAnnotation), and starts a series at now, to the second,
// when none is on record: at the first check of a run, and at the first check after a deletion reconcile that did not
// check (endNotFoundSeriesUnlessChecked). It also starts one when the control plane was paused after the recorded
// start (pausedAfter): a paused control plane returns from Reconcile before its scope exists, so no reconcile during
// the pause can end the series, and the time of the pause would otherwise count as checks. A value that does not
// parse, lies after now, or lies before the control plane's deletionTimestamp was not written by this deletion
// (CAPIBM writes it only while the control plane is deleted): it is replaced by now, so that an edited value can only
// lengthen the wait, never shorten it below DeleteLookupGracePeriod from a check that saw the 404. now is the clock's
// time.
func (s *ControlPlaneScope) cpNotFoundSince(now time.Time) time.Time {
	cp := s.ControlPlane
	since, err := time.Parse(time.RFC3339, cp.Annotations[ControlPlaneIBMClusterNotFoundSinceAnnotation])
	var deleted time.Time
	if cp.DeletionTimestamp != nil {
		deleted = cp.DeletionTimestamp.Truncate(time.Second)
	}
	if err == nil && !since.After(now) && !since.Before(deleted) && !pausedAfter(cp, since, now) {
		return since
	}
	since = now.UTC().Truncate(time.Second)
	metav1.SetMetaDataAnnotation(&cp.ObjectMeta, ControlPlaneIBMClusterNotFoundSinceAnnotation, bindingTime(since))
	return since
}

// pausedAfter reports whether obj was paused after since: its Paused condition (clusterv1.PausedCondition) last changed
// after since and not after now. A paused object (Cluster.spec.paused, or the cluster.x-k8s.io/paused annotation on
// obj) returns from Reconcile at Cluster API's util/paused EnsurePausedCondition, which sets the condition with a new
// lastTransitionTime and persists it at each flip, before the scope exists; no reconcile of the pause runs any CAPIBM
// code, so the pause leaves no other trace. A scope only runs for an object that is not paused, so a change after since
// is an unpause (or the first time the condition was set) after the series began, and the time in between was not
// checked. The series of 404 checks of a deletion (cpNotFoundSince here, poolNotFoundSince for a pool) starts again
// then, so that a pause, which Cluster API offers exactly to stop a controller while someone looks at an object, never
// counts towards DeleteLookupGracePeriod. The condition is read, never written, so a pause writes nothing on top of
// Cluster API's own condition, and a restart in the middle of a pause loses nothing: the condition is on the object.
//
// The condition's time comes from the wall clock of the process that flipped it (Cluster API's conditions.Set stamps
// metav1.Now, to the second), and since and now come from this scope's clock. In production both are a controller's
// wall clock (clock.RealClock), but not always the same controller's: with several replicas the flip can come from the
// leader before a leader change, whose clock may run ahead of this one, and an edit of the status can set any time. A
// change after now is therefore not counted (yet). Counting it would start the series again at every check, because the
// new start always lies before such a time: each check would write a new start, each write would trigger the next
// reconcile at once (neither managed controller filters its own object on generation), and the series would never age,
// so that the deletion of a cluster that is gone would never finish. Once the clock passes such a time, the next check
// starts the series again, once, and the checks after it keep the new start, as after any unpause; the next real flip
// replaces an edited time. The cost is a window as long as the skew, in which a check after an unpause stamped ahead of
// this clock still continues the series from before the pause. Both times are kept to the second, so the check right
// after an unpause, in the same second, starts a series that the next check keeps. An object without the condition (a
// scope test) counts as not paused.
//
// Parameters:
//   - obj is the deleting object (control plane or pool).
//   - since is the start of the series on record.
//   - now is the scope clock's time of this check; a change of the condition after it is not counted.
func pausedAfter(obj conditions.Getter, since, now time.Time) bool {
	paused := conditions.Get(obj, clusterv1.PausedCondition)
	if paused == nil {
		return false
	}
	changed := paused.LastTransitionTime.Time
	return changed.After(since) && !changed.After(now)
}

// endNotFoundSeriesUnlessChecked ends the series of checks of a run of 404 answers at the end of a deletion reconcile
// that did not check the stored kubeconfig (notFoundChecked): it removes ControlPlaneIBMClusterNotFoundSinceAnnotation
// and keeps ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation, so that the next check starts the grace period again
// (cpNotFoundSince). ReconcileDelete defers it.
//
// The probe of the stored kubeconfig is the only evidence of the control plane's delete flow, and only the check sends
// it. A reconcile that reports something else probes nothing: PermissionDenied after a 401 or 403, OwnershipNotProven
// while IBM's listing shows the cluster or the proof waits, WaitingForInfrastructure, WaitingForWorkersDeletion, the
// wait for a create IBM does not list yet. Neither does one that ends with a transient failure, which keeps the
// Deleting reason (deleteTransient), so that the reason cannot tell such a reconcile from a check.
// DeleteLookupGracePeriod must not be made of that time: one inconclusive probe before and one after 30 minutes of
// PermissionDenied would otherwise count a cluster as gone that the credentials only cannot see. So each such
// reconcile ends the series where it happens, and its deferred patch persists the end, so that a restart keeps it. The
// annotation goes once, at the first reconcile without a check, and the next check writes the new start once: a long
// interruption writes the object twice, not on every reconcile. Ending the series only ever lengthens the wait;
// transient failures every few checks keep the finalizer until IBM answers steadily, which is the safe side for a
// cluster CAPIBM cannot see. A paused control plane never gets here (Reconcile returns before the scope exists), so a
// pause ends the series from the Paused condition instead (pausedAfter in cpNotFoundSince).
func (s *ControlPlaneScope) endNotFoundSeriesUnlessChecked() {
	if s.notFoundChecked {
		return
	}
	delete(s.ControlPlane.Annotations, ControlPlaneIBMClusterNotFoundSinceAnnotation)
}

// forgetClusterNotFound removes the record of a run of 404 answers (ControlPlaneIBMClusterNotFoundSinceAnnotation and
// ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation): the delete flow calls it once a lookup no longer answers 404
// for a known ID, which ends the run, so that a later 404 starts a new one with its own grace period.
func (s *ControlPlaneScope) forgetClusterNotFound() {
	delete(s.ControlPlane.Annotations, ControlPlaneIBMClusterNotFoundSinceAnnotation)
	delete(s.ControlPlane.Annotations, ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation)
}

// NotFoundProbeVerdict is what a failed probe of the stored kubeconfig means for a known IBM cluster that IBM answers
// with 404 in the delete flow (binding row 4, and the 404 of a later poll after CAPIBM's own DELETE).
type NotFoundProbeVerdict string

const (
	// NotFoundProbeGone means: the cluster counts as gone and the finalizer goes. The kubeconfig no longer authenticates
	// (401, a server certificate that no longer verifies, a value that is not a kubeconfig), or CAPIBM's own DELETE
	// preceded the 404, after which an API server that does not answer is the expected sign that IBM removed the
	// control plane (IBM was observed to answer 404 about 5 minutes after the DELETE).
	NotFoundProbeGone NotFoundProbeVerdict = "Gone"
	// NotFoundProbeStillNotVisible means: the kubeconfig authenticated against the cluster earlier in the run of 404
	// answers (ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation) and cannot be checked now. The cluster may still
	// run, so the finalizer stays until the kubeconfig is rejected, a lookup finds the cluster again or a human removes
	// it.
	NotFoundProbeStillNotVisible NotFoundProbeVerdict = "StillNotVisible"
	// NotFoundProbeRecheck means: the kubeconfig could not be checked yet; within DeleteLookupGracePeriod of the start of
	// the current series of checks (ControlPlaneIBMClusterNotFoundSinceAnnotation) CAPIBM checks again at deletePoll
	// before it counts the cluster as gone.
	NotFoundProbeRecheck NotFoundProbeVerdict = "Recheck"
)

// DecideNotFoundProbe judges a failed probe of the stored kubeconfig of a known IBM cluster that IBM answers with 404.
// IBM may answer 404 for a live cluster that the credentials CAPIBM acts with cannot see (not yet verified against IBM
// Cloud), so a probe that says nothing about the credential, because the API server did not answer (Unreachable: a
// timeout, a DNS failure) or did not answer with success (Other: a 5xx, a 429), must not orphan that cluster on a
// single network blip. Such an inconclusive probe keeps the finalizer when the kubeconfig was seen authenticating
// earlier in the run of 404 answers, and otherwise while the current series of checks, which a deletion reconcile
// without a check ends (endNotFoundSeriesUnlessChecked) and a pause ends (cpNotFoundSince), is younger than
// DeleteLookupGracePeriod; a cluster that was deleted out of band, whose API server never answers again, then still
// loses its finalizer after that grace period. Each reconcile probes the API server itself, so the probe that fails
// after the grace period is this controller's own try, also right after a restart (the pool's ClusterCache needs a try
// of its own, DecidePoolClusterNotFound). Time in which the controller does not reconcile the control plane at all
// (stopped, crash-looping, or without the leader lease) is not interrupted by anything that could be recorded and
// counts towards the grace period: after such a stop of DeleteLookupGracePeriod or more, the first inconclusive probe
// ends the deletion of a cluster that was never seen authenticating.
//
// Parameters:
//   - failure is the probe failure's class (workloadprobe.ReasonOf).
//   - deleteRequested is true when CAPIBM's own DELETE preceded the 404 (status.deletionRequestTime is set).
//   - seenAuthenticating is true when the kubeconfig authenticated earlier in the run
//     (ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation is on the control plane).
//   - withinGrace is true while the current series of checks began less than DeleteLookupGracePeriod ago
//     (ControlPlaneIBMClusterNotFoundSinceAnnotation).
func DecideNotFoundProbe(failure workloadprobe.FailureReason, deleteRequested, seenAuthenticating, withinGrace bool) NotFoundProbeVerdict {
	inconclusive := failure == workloadprobe.FailureUnreachable || failure == workloadprobe.FailureOther
	switch {
	case deleteRequested || !inconclusive:
		return NotFoundProbeGone
	case seenAuthenticating:
		return NotFoundProbeStillNotVisible
	case withinGrace:
		return NotFoundProbeRecheck
	default:
		return NotFoundProbeGone
	}
}

// keepWhileProbeInconclusive applies DecideNotFoundProbe to a failed probe of the stored kubeconfig and reports a kept
// finalizer in Deleting: IBMClusterNotVisible (rechecked at terminalRecheck, like a passing probe) when the kubeconfig
// was seen authenticating in the run of 404 answers, and WaitingForIBMDeletion with the end of the grace period
// (rechecked at deletePoll) when it was not yet. kept is false when the finalizer may go.
//
// Parameters:
//   - clients are this reconcile's IBM clients.
//   - clusterID is the known IBM cluster ID.
//   - stored is the kubeconfig Secret.
//   - probeErr is the probe's error.
//   - since is the start of the current series of checks (cpNotFoundSince); zero after CAPIBM's own DELETE, which
//     DecideNotFoundProbe judges before the grace period.
func (s *ControlPlaneScope) keepWhileProbeInconclusive(clients *controlPlaneClients, clusterID string, stored *corev1.Secret,
	probeErr error, since time.Time) (Outcome, bool) {
	cp := s.ControlPlane
	notVisible := controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason
	// The record of the run, not the Deleting reason: other reports of the deletion replace the reason.
	_, seen := cp.Annotations[ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation]
	graceEnds := since.Add(DeleteLookupGracePeriod)
	withinGrace := s.params.Clock.Now().Before(graceEnds)
	identity := clients.identity.Description
	switch DecideNotFoundProbe(workloadprobe.ReasonOf(probeErr), !cp.Status.DeletionRequestTime.IsZero(), seen, withinGrace) {
	case NotFoundProbeStillNotVisible:
		s.setDeleting(notVisible, IBMClusterNotCheckedMessage(identity, clusterID, s.InfraCluster.Spec.ResourceGroup.ID,
			recordedAccount(stored), probeFailureText(probeErr)))
		return NotDone(IntervalTerminalRecheck, notVisible), true
	case NotFoundProbeRecheck:
		waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		s.setDeleting(waiting, fmt.Sprintf("IBM answers 404 for cluster %s, and its kubeconfig Secret could not be checked against "+
			"it (%s), so CAPIBM cannot yet tell a cluster that the credentials of %s cannot see from one that is gone; it checks "+
			"again every minute until %s and then counts the cluster as gone", clusterID, probeFailureText(probeErr), identity,
			bindingTime(graceEnds)))
		return NotDone(IntervalDelete, waiting), true
	default:
		return Outcome{}, false
	}
}

// IBMClusterNotCheckedMessage is the Deleting message of a known IBM cluster that IBM answers with 404 while its stored
// kubeconfig, which authenticated against it before, cannot be checked now (DecideNotFoundProbe,
// NotFoundProbeStillNotVisible). Like IBMClusterNotVisibleMessage it names the identity only by its Description, never
// by an IAM ID or e-mail address, and the recorded account; the probe is named by its step and class only, never by
// the API server's answer.
//
// Parameters:
//   - identity is the Description of the identity CAPIBM acts with.
//   - clusterID is the known IBM cluster ID.
//   - resourceGroupID is the resource group the lookup sent (spec.resourceGroup.id of the IBMCloudManagedCluster).
//   - accountID is the recorded account; "" when none is recorded.
//   - probeText is probeFailureText of the failed probe.
func IBMClusterNotCheckedMessage(identity, clusterID, resourceGroupID, accountID, probeText string) string {
	account := "its IBM Cloud account"
	if accountID != "" {
		account = "account " + accountID
	}
	return fmt.Sprintf("The credentials of %s cannot see IBM cluster %s in resource group %s of %s; its kubeconfig Secret "+
		"authenticated against it before but cannot be checked now (%s); check that the cluster is in that resource group "+
		"(spec.resourceGroup.id of the IBMCloudManagedCluster), and the account and IAM scope of those credentials. CAPIBM "+
		"keeps the finalizer %s and never deletes a cluster it cannot see; remove the finalizer by hand to orphan the IBM "+
		"cluster", identity, clusterID, resourceGroupID, account, probeText, controlplanev1.IBMCloudManagedControlPlaneFinalizer)
}

// storedKubeconfigFor reports whether stored is a kubeconfig Secret CAPIBM owns, recorded for clusterID, with a
// kubeconfig to probe. A user-provided Secret proves nothing about which cluster its credential belongs to.
//
// Parameters:
//   - stored is the Secret; nil is none.
//   - cp is the control plane.
//   - clusterID is the known IBM cluster ID.
func storedKubeconfigFor(stored *corev1.Secret, cp *controlplanev1.IBMCloudManagedControlPlane, clusterID string) bool {
	return stored != nil && clusterID != "" && kubeconfigSecretOwned(stored, cp) &&
		stored.Annotations[controlplanev1.KubeconfigClusterIDAnnotation] == clusterID &&
		len(stored.Data[secret.KubeconfigDataName]) > 0
}

// maxRecordedAccountLength bounds the account-id annotation that a message quotes. IBM Cloud account IDs are 32
// hexadecimal characters; the bound leaves room for another shape, while an annotation (up to 256 KiB) could otherwise
// push the Deleting message past the CRD's limit of 32768 characters on a condition message, and every status patch of
// the deleting control plane would fail.
const maxRecordedAccountLength = 64

// recordedAccount returns the account-id annotation of a kubeconfig Secret for a message, or "" when it is absent or not
// an account ID (letters and digits only, at most maxRecordedAccountLength of them): anyone in the namespace can write
// the annotation. stored is the Secret.
func recordedAccount(stored *corev1.Secret) string {
	account := stored.Annotations[KubeconfigAccountIDAnnotation]
	if account == "" || len(account) > maxRecordedAccountLength || !isAlphanumeric(account) {
		return ""
	}
	return account
}

// IBMClusterNotVisibleMessage is the Deleting message of a known IBM cluster that IBM answers with 404 while the stored
// kubeconfig still authenticates against it. It names the identity only by its Description, never by an IAM ID or
// e-mail address, the resource group the lookup sent, the account from the Secret's account-id annotation, which
// CAPIBM read from the cluster CRN, what to check (IBM may answer 404 also for a cluster outside that resource group)
// and the two ways out.
//
// Parameters:
//   - identity is the Description of the identity CAPIBM acts with.
//   - clusterID is the known IBM cluster ID.
//   - resourceGroupID is the resource group the lookup sent (spec.resourceGroup.id of the IBMCloudManagedCluster).
//   - accountID is the recorded account; "" when none is recorded.
func IBMClusterNotVisibleMessage(identity, clusterID, resourceGroupID, accountID string) string {
	account := "its IBM Cloud account"
	if accountID != "" {
		account = "account " + accountID
	}
	return fmt.Sprintf("The credentials of %s cannot see IBM cluster %s in resource group %s of %s, but its kubeconfig "+
		"Secret still authenticates against it; check that the cluster is in that resource group (spec.resourceGroup.id of "+
		"the IBMCloudManagedCluster), and the account and IAM scope of those credentials. CAPIBM keeps the finalizer %s and "+
		"never deletes a cluster it cannot see; remove the finalizer by hand to orphan the IBM cluster", identity, clusterID,
		resourceGroupID, account, controlplanev1.IBMCloudManagedControlPlaneFinalizer)
}
