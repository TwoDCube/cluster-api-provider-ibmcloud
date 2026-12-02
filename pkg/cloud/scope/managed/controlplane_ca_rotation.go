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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the CA rotation step of the control plane flow. The owner asks for a rotation declaratively, with
// spec.certificateAuthority.rotateAfter, and CAPIBM carries out all of it: it asks IBM for a new CA (createCA), waits
// through IBM's create step (30 to 50 minutes, masterState "updating"), during which it lists the cluster's workers once
// (IBM reports no creation date for a worker, and the listing tells the pools which workers IBM had created when the
// rotation began), lets every IBMCloudManagedMachinePool of the Cluster replace the workers IBM created before the
// cutoff (the end of IBM's create step, CARotationReplaceWorkersCutoff), also those that never joined as a Node,
// through the drained replacement path (the pool rollout's CA cutoff, one disruption per Cluster), asks IBM to rotate
// to the new CA (rotateCACert) once every pool reports its
// workers replaced, and waits for rotation_complete. The kubeconfig step refreshes the kubeconfig at every step on its
// own (the ca-rotation-marker annotation), and the version step holds control plane minor updates while IBM
// rotates (DecideControlPlaneAction row 4), because IBM refuses them then; IBM's own patches, which IBM applies during
// a rotation, hold no step of it.
//
// The decision is the pure DecideCARotation; the scope only gathers its inputs, makes the IBM calls it names and writes
// its answer into status.certificateAuthority.rotation and the CertificateAuthorityUpToDate condition. A request is
// written to status before it is sent (as status.versionUpdateRequest is), so that a request whose answer was lost is
// not sent again before caCreateGrace or caRotateRetry has passed, whatever starts the next reconcile. The step runs
// after the control plane version step of the same reconcile, on the same GetCluster answer, so that a control plane
// update requested in this reconcile goes first (WaitingForVersionUpdate), and only for an initialized control plane:
// until then IBM is still creating the cluster and its CA.

// The waits of the CA rotation step. They are CAPIBM's choices, not facts about IBM (those are in assumptions.go).
const (
	// caCreateGrace is how long after a createCA request CAPIBM waits for IBM to show the new create step before it
	// sends the request again. IBM showed create_in_progress two seconds after its 201 (observed on IBM Cloud
	// 2026-11-26), so ten minutes only ever covers a request whose answer was lost, and a second createCA is never sent
	// into a create step IBM already runs (IBM's answer to that is not known).
	caCreateGrace = 10 * time.Minute
	// caRotateRetry is how long after a rotateCACert request CAPIBM waits before it asks again: IBM refuses the rotate
	// with 400 Effc1 until every worker of the cluster has been replaced, which, for workers CAPIBM does not manage,
	// only the owner can do; five minutes is the steady poll, so a refused rotate costs one call per poll.
	caRotateRetry = 5 * time.Minute
	// caRefusalRetry is how long after a CA request that IBM refused with an answer a retry does not fix (a 403 for a
	// missing role, a 400) CAPIBM sends it again, unless the spec changes first; it is the control plane update's
	// resend time (VersionUpdateResendAfter), so that a role granted later takes effect within the hour without a
	// manual trigger.
	caRefusalRetry = time.Hour
)

// The events of a CA rotation CAPIBM drives. Each marks a step the owner may want to see in `kubectl get events`; the
// condition carries the progress in between.
const (
	// EventCARotationCreateRequested is the Normal event emitted when IBM took CAPIBM's request for a new CA.
	EventCARotationCreateRequested = "CARotationCreateRequested"
	// EventCARotationRotateRequested is the Normal event emitted when IBM took CAPIBM's request to rotate to the new CA.
	EventCARotationRotateRequested = "CARotationRotateRequested"
	// EventCARotationCompleted is the Normal event emitted when CAPIBM sees a rotation it drove completed.
	EventCARotationCompleted = "CARotationCompleted"
	// EventCARotationUnmanagedWorkers is the Warning event emitted once per rotation when the cluster has IBM pools no
	// IBMCloudManagedMachinePool manages: IBM refuses the rotate until their workers are replaced, which CAPIBM does not
	// do.
	EventCARotationUnmanagedWorkers = "CARotationUnmanagedWorkers"
)

// caWorkersReplacedBy says, in the messages of the steps before IBM waits for the workers, who replaces them: CAPIBM
// only in pools whose policy is Automatic, and the owner's spec.rollout.after in Manual pools, because CAPIBM replaces
// no worker of a Manual pool on its own (caRotationReplacementOf).
const caWorkersReplacedBy = "the workers are replaced (by CAPIBM in pools whose spec.workerUpdates.policy is Automatic, " +
	"by the pool's spec.rollout.after in Manual pools)"

// caUnmanagedNote starts the part of a CertificateAuthorityUpToDate message that names the IBM pools no
// IBMCloudManagedMachinePool manages; its presence in the current message tells that the Warning event was emitted for
// this rotation already.
const caUnmanagedNote = "IBM pools no IBMCloudManagedMachinePool manages"

// CARotationInput is everything DecideCARotation decides on.
type CARotationInput struct {
	// RotateAfter is spec.certificateAuthority.rotateAfter; the zero time means unset.
	RotateAfter time.Time

	// Record is status.certificateAuthority.rotation as read; the zero value when none.
	Record controlplanev1.CertificateAuthorityRotation

	// Cluster is this reconcile's GetCluster answer: caCertRotationStatus, createdDate, state and masterState are read.
	// Required.
	Cluster *kubernetesservice.Cluster

	// VersionUpdateRequest names a control plane update in flight that is not a patch IBM applies on its own, "" when
	// none: IBM shows one (IsVersionUpdatePending, not IsControlPlanePatchUpdate), or CAPIBM requested one that IBM
	// does not show yet (RollingOut True). A rotation does not start while it is set, because IBM refuses minor updates
	// during a CA rotation; a patch holds nothing, because IBM applies patches during one.
	VersionUpdateRequest string

	// UpdateIsMinor is true when the update VersionUpdateRequest names is known to be a control plane minor update:
	// CAPIBM's own request (CAPIBM requests only minors), or IBM names a target on another minor. It is false for an
	// update CAPIBM cannot classify (IBM shows no target, or one CAPIBM cannot read): the rotation waits for it all the
	// same (fail safe), and the message says that CAPIBM cannot tell a patch from a minor instead of naming IBM's
	// refusal.
	UpdateIsMinor bool

	// Pools are the cluster's pools, read only while IBM reports ready_for_rotation for a rotation CAPIBM drives; when
	// they are needed and not listed, the decision is NeedsPools.
	Pools CARotationPools

	// Workers is IBM's listing of the cluster's workers, read only once per rotation CAPIBM drives, when the record has
	// none for it (CARotationWorkerListing); when it is needed and not listed, the decision is NeedsWorkers.
	Workers CARotationClusterWorkers

	// Current is the CertificateAuthorityUpToDate condition the object carries now (a copy; nil when none). It is the
	// record of IBM's refusal of the last request (RotationRefused), and tells whether the unmanaged-pools Warning was
	// emitted for this rotation.
	Current *metav1.Condition

	// Generation is the object's metadata.generation; a refusal is kept only while it was written for it, so that a
	// change of the spec (a new rotateAfter, for example after a role was granted) asks again at once.
	Generation int64

	// Now is the caller's clock reading, at the API's second precision. Required.
	Now time.Time
}

// CARotationPools are the pools DecideCARotation reads while IBM waits for the workers to be replaced.
type CARotationPools struct {
	// Listed is true when IBM and Managed hold this reconcile's listings.
	Listed bool
	// IBM are every pool of the cluster, from one ListWorkerPools call.
	IBM []kubernetesservice.WorkerPool
	// Managed are the IBMCloudManagedMachinePools of the Cluster.
	Managed []CARotationPool
}

// CARotationClusterWorkers is IBM's listing of the cluster's workers that DecideCARotation records for a rotation it
// drives (status.certificateAuthority.rotation.workers).
type CARotationClusterWorkers struct {
	// Listed is true when IBM holds this reconcile's listing.
	Listed bool
	// IBM are every worker of the cluster, from one ListWorkers call (deleted ones included, which are not recorded).
	IBM []kubernetesservice.Worker
}

// caRotationWorkerListing returns the record of IBM's listing of the cluster's workers for a rotation: when it was
// taken, IBM's step then, and the IDs of the workers IBM did not report deleted, sorted and without duplicates. IBM's
// API reports no creation date for a worker, and IBM's rotate waits for every worker it lists that it created before
// the cutoff, also one that never joined the cluster as a Node (CARotationReplaceWorkersCutoff); the listing is how the
// pools tell those workers (CARotationCutoff). A listing of more than CARotationMaxListedWorkers workers is recorded
// without IDs (the API holds no more), and the pools then tell the workers by their Nodes alone. It is pure.
//
// Parameters:
//   - workers: every worker of the cluster, as ListWorkers returned them.
//   - step: IBM's CA rotation status when the workers were listed: create_in_progress or ready_for_rotation.
//   - now: when they were listed.
func caRotationWorkerListing(workers []kubernetesservice.Worker, step string, now time.Time) controlplanev1.CertificateAuthorityRotationWorkers {
	listing := controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(now), Step: step,
		IDs: caRotationWorkerIDs(workers)}
	if len(listing.IDs) > CARotationMaxListedWorkers {
		listing.IDs = nil
	}
	return listing
}

// caRotationWorkerIDs returns the IDs of the workers IBM did not report deleted, sorted and without duplicates; nil
// for none. workers are every worker of the cluster, as ListWorkers returned them.
func caRotationWorkerIDs(workers []kubernetesservice.Worker) []string {
	var ids []string
	for _, w := range workers {
		if w.ID != "" && w.ActualState != WorkerStateDeleted {
			ids = append(ids, w.ID)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// caRotationListingFor reports whether the record holds a listing of the cluster's workers for the rotation it
// describes: one CAPIBM took while IBM ran this rotation's create step or waited for its workers. decideCreating and
// decideReady drop a listing of an earlier rotation when they see a new start, so a listing on record always belongs
// to the record's start. record is the record.
func caRotationListingFor(record controlplanev1.CertificateAuthorityRotation) bool {
	return !record.Workers.ListTime.IsZero()
}

// CARotationPool is what DecideCARotation reads of one IBMCloudManagedMachinePool.
type CARotationPool struct {
	// Name is the object's name, for messages.
	Name string
	// PoolID is status.poolID; "" while the pool was never seen at IBM.
	PoolID string
	// Report is status.caRotation, the pool's count for a cutoff.
	Report infrav1.PoolCARotationStatus
	// Policy is spec.workerUpdates.policy; "" means Manual. Under Manual CAPIBM replaces none of the pool's workers for
	// the rotation on its own (caRotationReplacementOf), so the messages name the pool as waiting for its owner.
	Policy infrav1.WorkerUpdatePolicy
	// RolloutAfter is spec.rollout.after; the zero time means unset. Under Manual it is the only way the pool's workers
	// are replaced for the rotation.
	RolloutAfter time.Time
}

// caRotationReplacement is how the workers of one IBMCloudManagedMachinePool that a CA rotation needs replaced (those
// IBM created before the rotation's cutoff, by their Node or by IBM's listing of the workers) are replaced.
// caRotationReplacementOf decides it from the pool's spec and the rotation's rollout time alone, so that the pool
// (WorkersUpToDate) and the control plane (CertificateAuthorityUpToDate) tell the owner the same. Manual stays manual:
// CAPIBM replaces the workers of a pool on its own only under the Automatic policy, and under Manual only the owner's
// spec.rollout.after replaces them (a RolloutRequested replace, with update=true), so that a rotation upgrades no
// worker the owner did not ask to be replaced.
type caRotationReplacement int

const (
	// caReplacedByCAPIBM is a pool whose policy is Automatic: CAPIBM replaces the workers itself
	// (CARotationRequested).
	caReplacedByCAPIBM caRotationReplacement = iota
	// caReplacedByRollout is a Manual pool whose spec.rollout.after has passed and lies at or after the rotation's
	// rollout time (caRotationRolloutFrom): it replaces every such worker now, because each Node created before the
	// cutoff is older than it, and IBM's listing of the workers places every other one before it.
	caReplacedByRollout
	// caRolloutScheduled is a Manual pool whose spec.rollout.after lies ahead, at or after the rollout time: it replaces
	// the workers once it has passed.
	caRolloutScheduled
	// caWaitsForRollout is a Manual pool whose spec.rollout.after is unset or before the rollout time: CAPIBM replaces
	// none of the workers until the owner sets it to a time at or after it.
	caWaitsForRollout
)

// caRotationRolloutFrom returns the earliest spec.rollout.after that replaces every worker of a Manual pool that a CA
// rotation needs replaced: the cutoff, or the time the control plane listed the cluster's workers for the rotation when
// that is later. A worker whose Node is older than the cutoff is older than any rollout.after at or after it. A worker
// that the rotation counts by the listing (one that never joined, or one IBM was creating at the listing) is known only
// to have been created before the listing's time (CARotationListing.CreatedBefore). The control plane normally takes
// the listing while IBM runs the create step, so before the cutoff, which is the end of that step
// (CARotationReplaceWorkersCutoff): the cutoff is then the later time and replaces every such worker. Only a listing
// taken once IBM waits for the workers (CAPIBM did not see the create step, for example after a clusterctl move) lies
// after the cutoff; then only a rollout.after at or after the listing's time replaces such a worker, and a
// rollout.after between the two replaces no worker IBM created after it. It is pure; the pool's and the control plane's
// messages name it, so both tell the owner the same time.
//
// Parameters:
//   - cutoff: the rotation's replaceWorkersCreatedBefore.
//   - listTime: status.certificateAuthority.rotation.workers.listTime; the zero time when no listing is recorded.
func caRotationRolloutFrom(cutoff, listTime time.Time) time.Time {
	if listTime.After(cutoff) {
		return listTime
	}
	return cutoff
}

// caPoolRolloutFrom returns the rollout time of one pool (caRotationRolloutFrom for its own workers): the cutoff when
// the pool counts no worker by IBM's listing alone (status.caRotation.workersByListing 0), since every worker it counts
// then has a Node older than the cutoff, which a rollout.after at or after the cutoff replaces; otherwise the later of
// the cutoff and the listing's time. Asking such a pool for the later time would also make every worker it replaced for
// this rotation between the cutoff and a late listing due again (a listing taken at ready_for_rotation, after a
// clusterctl move lost the record of the create step), a second full rollout of a Manual pool for nothing. It is pure;
// the pool's and the control plane's messages name it, so both tell the owner the same time.
//
// Parameters:
//   - cutoff: the rotation's replaceWorkersCreatedBefore.
//   - listTime: status.certificateAuthority.rotation.workers.listTime; the zero time when no listing is recorded.
//   - byListing: the pool's status.caRotation.workersByListing for this cutoff; nil when the pool did not report it
//     (an older report), which gives the later time, the one that replaces every worker the pool may count.
func caPoolRolloutFrom(cutoff, listTime time.Time, byListing *int32) time.Time {
	if byListing != nil && *byListing == 0 {
		return cutoff
	}
	return caRotationRolloutFrom(cutoff, listTime)
}

// caRotationReplacementOf decides how the workers of one pool that a CA rotation needs replaced are replaced. It is
// pure.
//
// Parameters:
//   - policy: the pool's spec.workerUpdates.policy; anything but Automatic is Manual, as for ClassifyWorkerUpdate.
//   - rolloutAfter: the pool's spec.rollout.after; the zero time means unset.
//   - from: the rotation's rollout time, caRotationRolloutFrom (the cutoff, or the later time of IBM's listing).
//   - now: the caller's clock reading.
func caRotationReplacementOf(policy infrav1.WorkerUpdatePolicy, rolloutAfter, from, now time.Time) caRotationReplacement {
	switch {
	case policy == infrav1.WorkerUpdatePolicyAutomatic:
		return caReplacedByCAPIBM
	case rolloutAfter.IsZero() || rolloutAfter.Before(from):
		// A Node created before the cutoff but not before rollout.after is not older than rollout.after, and a worker of
		// IBM's listing is not known to be older than a rollout.after before the listing's time: such a rollout.after does
		// not replace every worker the rotation waits for.
		return caWaitsForRollout
	case rolloutAfter.After(now):
		return caRolloutScheduled
	default:
		return caReplacedByRollout
	}
}

// CARotationAction is DecideCARotation's answer.
type CARotationAction struct {
	// NeedsPools is true when IBM waits for the workers to be replaced, the listing of the cluster's workers is on
	// record (a NeedsWorkers decision comes first and does not ask for the pools), and Pools is not listed: the caller
	// lists the IBMCloudManagedMachinePools of the Cluster and IBM's pools (one ListWorkerPools call), sets Pools and
	// decides again. Record and Condition then say as much as is known without the pools (the step, the start and the cutoff
	// the pools read; ReplacingWorkers), and Poll is the steady poll: the caller writes them when a listing fails, so
	// that the pools get the cutoff and the condition does not keep describing the create step. Nothing is sent.
	NeedsPools bool

	// NeedsWorkers is true when the record holds no listing of the cluster's workers for a rotation CAPIBM drives
	// (create_in_progress or ready_for_rotation) and Workers is not listed: the caller lists them (one ListWorkers call),
	// sets Workers and decides again. Record and Condition then say as much as is known without the listing, and the
	// caller writes them when the listing fails, so that the step and the start are on record; the record then carries no
	// cutoff (decideReady), so the pools replace nothing for the rotation until the listing is on record. The next poll
	// lists again. Nothing is sent.
	NeedsWorkers bool

	// CreateCA is true when the caller asks IBM for a new CA: first a direct status patch of Record (which carries the
	// request), then CreateCA, then CARotationCallOutcome on the answer.
	CreateCA bool

	// RotateCA is true when the caller asks IBM to rotate to the new CA, in the same way as CreateCA.
	RotateCA bool

	// Record is status.certificateAuthority.rotation as the decision leaves it; it is written whatever the decision.
	Record controlplanev1.CertificateAuthorityRotation

	// Condition is the CertificateAuthorityUpToDate condition (type, status, reason, message).
	Condition metav1.Condition

	// Poll is the interval of the next look while the rotation moves: IntervalCARotation while IBM works on a step,
	// IntervalSteadyState otherwise. Empty for a True condition, which needs no faster look than the flow's.
	Poll Interval

	// RecheckAt is when the decision may change without any watched change: a scheduled rotateAfter, the end of
	// caCreateGrace or caRotateRetry, or the resend time of a refused request. The zero time means none.
	RecheckAt time.Time

	// Unmanaged names each IBM pool no IBMCloudManagedMachinePool manages with its workers ("default (2 workers)"),
	// while IBM waits for the workers to be replaced; the caller's message for IBM's Effc1 names them.
	Unmanaged []string

	// WarnUnmanaged is true when the caller emits the EventCARotationUnmanagedWorkers Warning: Unmanaged is not empty
	// and the current condition does not name them yet.
	WarnUnmanaged bool

	// Completed is true when this decision sees a rotation CAPIBM drove completed for the first time: the caller emits
	// EventCARotationCompleted.
	Completed bool
}

// DecideCARotation decides the CA rotation step by the rows below, in this order (the code and its tests cite them).
// The request of spec.certificateAuthority.rotateAfter (R) is satisfied when (a) IBM reports rotation_complete for a
// rotation whose create step began at or after R (status.certificateAuthority.rotation.startTime, recorded while IBM
// reports create_in_progress or ready_for_rotation; without it, after clusterctl move, IBM's rotate request date stands
// in for it), or (b) IBM reports no rotation ever (an empty status) and created the cluster at or after R: such a
// cluster already has a newer CA, so a template that carries R does not rotate every new cluster. Both compare with a
// margin of CARotationStartSkew.
//
// The record (status.certificateAuthority.rotation) describes one rotation: the one in flight once IBM has shown its
// create step (startTime set, completionTime empty), otherwise the last one CAPIBM saw completed (completionTime set).
// A createCA does not change what the record says about IBM's last rotation, so that a request IBM refused, lost or does
// not show yet is never taken for satisfied by the rotation before it.
//
//   - Unknown. IBM reports a status that is none of the four (IsKnownCARotationStatus), an empty status after CAPIBM
//     recorded a step (IBM's error path, since the status never returns to empty once a rotation started), or a date
//     CAPIBM cannot read: Unknown UnknownRotationStatus, nothing is sent (fail safe), the record is kept.
//   - Row 1. R unset: True NoRotationRequested, nothing is sent; for a rotation IBM shows in create_in_progress or
//     ready_for_rotation (started outside CAPIBM, or one CAPIBM drove until R was removed) the message says to set R to
//     its start to let CAPIBM finish it. The record is kept as the history of the last rotation, with IBM's step and, at
//     rotation_complete, its completion brought up to date (observedRecord), so that the pools never get the cutoff of a
//     step IBM has left.
//   - Row 2. R in the future: True RotationScheduled, RecheckAt R; the record as in row 1.
//   - Row 3. The request is satisfied: True RotationComplete; the first time CAPIBM sees a rotation it drove completed,
//     Completed.
//   - Row 4. IBM reports no rotation, or rotation_complete, and the request is not satisfied: IBM takes no createCA
//     while a rotation runs, so this is the only row that starts one. In this order: IBM's refusal of the last request
//     is kept until caRefusalRetry after it (RotationRefused, written for this generation); a createCA sent less than
//     caCreateGrace ago that IBM does not show yet waits (CreatingCertificateAuthority, or WaitingForIBM while IBM's
//     answer to it is the current condition: a busy answer, a 404, a 401, a 429 or another 4xx without a row of its
//     own, CARotationCallOutcome, with IBM's status, code and description), unless IBM refused it with a refusal's hour
//     that a change of the spec has ended (refusalReleased), which asks again at once; a cluster or control plane IBM
//     takes no CA request in (CARotationRequestAllowed: warning and critical are not among them, and neither is a patch
//     IBM applies) is WaitingForIBM; a control plane update in flight that is not a patch goes first
//     (WaitingForVersionUpdate: IBM refuses minor updates during a rotation, DecideControlPlaneAction row 4, while it
//     applies patches during one, so a patch holds nothing; an update CAPIBM cannot classify holds the start too, fail
//     safe, and its message says so, UpdateIsMinor); otherwise CreateCA, recording the request. A minor that
//     spec.version asks for and that the version step does not request yet, because IBM applies a patch first
//     (DecideControlPlaneAction row 1), is not in flight: the rotation starts, and the minor follows once the rotation
//     has completed (row 4 there).
//   - Rows 5 to 7 drive only a rotation that serves the request (drives): one CAPIBM already drives, or one that began
//     while R was not satisfied yet. A rotation that began after R was already satisfied (by the cluster's creation, or
//     by the completed rotation on record), for example one started with the CLI, is not CAPIBM's: True
//     RotationComplete, nothing is sent and no worker is replaced for it (decideUnrequested), and the message names the
//     time to set R to so that CAPIBM drives it. Without this, a template that carries R would make CAPIBM replace every
//     worker and remove the old CA whenever someone runs IBM's create step by hand.
//   - Row 5. create_in_progress: the record's startTime is IBM's trigger date; CreatingCertificateAuthority, polled
//     every minute (IntervalCARotation). The first time CAPIBM sees the step, it lists the cluster's workers
//     (NeedsWorkers) and records the listing (CARotationClusterWorkers), seconds after IBM's trigger when CAPIBM sent the
//     createCA, before the cutoff: IBM reports no creation date for a worker, and the listing tells the pools which
//     workers IBM had created when the rotation began.
//   - Row 6. ready_for_rotation: the record's startTime is IBM's trigger date and replaceWorkersCreatedBefore the
//     cutoff (CARotationReplaceWorkersCutoff, the end of the create step), which the pools read together with IBM's listing
//     of the cluster's workers. A rotation whose create step CAPIBM did not see is listed now (NeedsWorkers, step
//     ready_for_rotation), and until that listing is on record the record carries no cutoff, so that no pool counts for
//     the cutoff without the listing (decideReady). With the pools listed (NeedsPools after that), a managed pool is
//     done when its status.caRotation reports 0 workers for exactly that cutoff. While one is not:
//     ReplacingWorkers, counting what is left per pool, naming the Manual pools that wait for their owner's
//     spec.rollout.after (CAPIBM replaces the workers of a pool on its own only under the Automatic policy:
//     caRotationReplacementOf) and saying to set it to a time after the rotation's rollout time (caRotationRolloutFrom:
//     the cutoff, or the later time of the listing), and naming a control plane update IBM shows that is not a patch:
//     the pools wait for one IBM applies now, not for one it only shows queued, which IBM does not apply before the
//     rotation has completed, and not for a patch, which IBM applies during the rotation (VersionUpdateHoldsWorkers).
//     When every pool left is such a Manual pool, nothing moves until the owner
//     acts: WaitingForWorkerRollout. Once every pool is done: IBM's refusal is kept as in row 4; a rotateCACert sent
//     less than caRotateRetry ago waits (IBM may answer Effc1 or another refusal without a refusal's hour, whose
//     condition stays until then, or show rotating at the next look), unless a change of the spec has ended IBM's
//     refusal of it, as in row 4; a cluster IBM takes no CA request in is WaitingForIBM; otherwise RotateCA, recording
//     the request. IBM pools no IBMCloudManagedMachinePool manages (Unmanaged) do not stop CAPIBM, because a CA
//     rotation can be urgent: they are named in every message of the step (IBM's refusals of the rotate included,
//     CARotationCallOutcome), the caller warns once, and IBM's Effc1 tells whether their workers still need replacing.
//   - Row 7. rotating: RotatingCertificateAuthority, polled every minute.
//
// A rotation CAPIBM drives is driven to its end whatever its start, because IBM takes no createCA during a rotation.
// When it began before R, its messages say that CAPIBM starts another one once it has completed (row 4 then, two worker
// replacements in all), and that setting R to its start or earlier accepts it instead.
//
// Parameters:
//   - in: the observation; see CARotationInput.
//
// It returns an error naming the field when in is invalid (no cluster, no clock reading); nothing is sent then.
func DecideCARotation(in CARotationInput) (CARotationAction, error) {
	if in.Cluster == nil {
		return CARotationAction{}, errors.New("DecideCARotation needs this reconcile's GetCluster answer; CARotationInput.Cluster is nil")
	}
	if in.Now.IsZero() {
		return CARotationAction{}, errors.New("DecideCARotation needs the controller clock's current time; CARotationInput.Now is not set")
	}
	c := in.Cluster
	status := strings.TrimSpace(c.CARotationStatus)
	if !IsKnownCARotationStatus(status) {
		return in.unknown(fmt.Sprintf("IBM reports CA rotation status %q for cluster %s, which CAPIBM does not know; CAPIBM "+
			"sends no CA request until IBM reports a known status", status, c.ID)), nil
	}
	if in.RotateAfter.IsZero() {
		// Row 1.
		return CARotationAction{Record: in.observedRecord(status), Condition: caCondition(metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateNoRotationRequestedReason, in.unrequestedMessage(status))}, nil
	}
	if in.RotateAfter.After(in.Now) {
		// Row 2.
		message := fmt.Sprintf("CAPIBM rotates the CA of cluster %s once spec.certificateAuthority.rotateAfter (%s) has passed",
			c.ID, bindingTime(in.RotateAfter))
		return CARotationAction{Record: in.observedRecord(status), RecheckAt: in.RotateAfter, Condition: caCondition(metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationScheduledReason, message)}, nil
	}
	record := in.currentRecord()
	if status != "" {
		record.Step = status
	}
	switch status {
	case "", CARotationStatusComplete:
		return in.decideIdle(record, status), nil
	}
	return in.decideRunning(record, status), nil
}

// decideRunning decides rows 5 to 7: IBM runs a step of a rotation. A rotation the request does not ask for (drives) is
// decideUnrequested; one CAPIBM drives is decided by its step.
//
// Parameters:
//   - record: the record so far.
//   - status: IBM's status, create_in_progress, ready_for_rotation or rotating.
func (in CARotationInput) decideRunning(record controlplanev1.CertificateAuthorityRotation, status string) CARotationAction {
	drives, why, err := in.drives(record, status)
	switch {
	case err != nil:
		return in.unknown(err.Error() + "; CAPIBM sends no CA request and replaces no worker until IBM reports dates it can read")
	case !drives:
		return in.decideUnrequested(record, status, why)
	}
	switch status {
	case CARotationStatusCreateInProgress:
		return in.decideCreating(record)
	case CARotationStatusReadyForRotation:
		return in.decideReady(record)
	default:
		return in.decideRotating(record)
	}
}

// currentRecord returns the record this decision starts from: the record as read, serving R. A record of another R
// keeps what it says about IBM's rotation and CAPIBM's requests in flight (the start, the cutoff, the request times),
// because those describe the cluster, not the request; only the attempts, which count the requests for one R, start
// again.
func (in CARotationInput) currentRecord() controlplanev1.CertificateAuthorityRotation {
	record := in.Record
	if !record.RequestedAfter.Time.Equal(in.RotateAfter) {
		record.RequestedAfter = metav1.NewTime(in.RotateAfter)
		record.CreateAttempts = 0
	}
	return record
}

// observedRecord returns the record of rows 1 and 2, which serve no request and keep the record as the history of the
// last rotation, with what IBM reports brought up to date: its step, and at rotation_complete the completion
// (withCompletion), when IBM's date can be read. The pools read the step (CARotationCutoff), and rows 5 to 7 read the
// completion (drives), so neither may keep describing a step IBM has left. A cluster without a record keeps none: a
// record names the request it serves (requestedAfter), and these rows serve none.
//
// Parameters:
//   - status: IBM's status, trimmed.
func (in CARotationInput) observedRecord(status string) controlplanev1.CertificateAuthorityRotation {
	record := in.Record
	if record.RequestedAfter.IsZero() || status == "" {
		return record
	}
	record.Step = status
	if status == CARotationStatusComplete {
		if completed, err := ParseCARotationDate("actionCompletedDate", in.Cluster.CARotationCompletedDate); err == nil {
			record = withCompletion(record, completed)
		}
	}
	return record
}

// withCompletion returns record with completionTime set to IBM's completion of the rotation IBM reports complete. A
// record that holds another completion describes an older rotation, which CAPIBM saw complete before; the start it
// holds is that rotation's, not this one's, so it is dropped (satisfied then reads IBM's rotate request in its place).
//
// Parameters:
//   - record: the record.
//   - completed: IBM's actionCompletedDate at rotation_complete.
func withCompletion(record controlplanev1.CertificateAuthorityRotation, completed time.Time) controlplanev1.CertificateAuthorityRotation {
	if !record.CompletionTime.IsZero() && !record.CompletionTime.Time.Equal(completed) {
		record.StartTime = metav1.Time{}
	}
	record.CompletionTime = metav1.NewTime(completed)
	return record
}

// caRotationInFlight reports whether record describes a rotation CAPIBM drives and has seen IBM's create step of: a
// start, and no completion yet. record is the record.
func caRotationInFlight(record controlplanev1.CertificateAuthorityRotation) bool {
	return !record.StartTime.IsZero() && record.CompletionTime.IsZero()
}

// decideIdle decides rows 3 and 4: IBM runs no rotation (status "" or rotation_complete).
//
// Parameters:
//   - record: the record so far.
//   - status: IBM's status, "" or rotation_complete.
func (in CARotationInput) decideIdle(record controlplanev1.CertificateAuthorityRotation, status string) CARotationAction {
	c := in.Cluster
	completedBefore := !record.CompletionTime.IsZero()
	if status == CARotationStatusComplete {
		completed, err := ParseCARotationDate("actionCompletedDate", c.CARotationCompletedDate)
		if err != nil {
			return in.unknown(err.Error() + "; CAPIBM sends no CA request until IBM reports dates it can read")
		}
		record = withCompletion(record, completed)
	} else if record.Step != "" {
		// Confirmed by the IKS API team (2026-11-23): once a CA rotation has started the status never returns to empty,
		// and IBM answers the empty struct when it cannot read its own dates. Taken for "never rotated", it would compare
		// rotateAfter with the creation and start a rotation the cluster may not need.
		return in.unknown(fmt.Sprintf("IBM reports no CA rotation status for cluster %s although it reported %s before, which is "+
			"IBM's answer when it cannot read its own rotation dates; CAPIBM sends no CA request until IBM reports the status again",
			c.ID, record.Step))
	}
	satisfied, why, err := in.satisfied(record, status)
	if err != nil {
		return in.unknown(err.Error() + "; CAPIBM sends no CA request until IBM reports dates it can read")
	}
	if satisfied {
		// Row 3.
		action := CARotationAction{Record: record, Condition: caCondition(metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason, why)}
		action.Completed = status == CARotationStatusComplete && !completedBefore && caRotationDriven(record)
		return action
	}
	return in.decideStart(record, why)
}

// satisfied reports whether the request of R is satisfied while IBM runs no rotation, and the sentence that says why
// or why not, for the condition message. It returns an error when a date it needs does not parse.
//
// Parameters:
//   - record: the record, with completionTime set for rotation_complete.
//   - status: IBM's status, "" or rotation_complete.
func (in CARotationInput) satisfied(record controlplanev1.CertificateAuthorityRotation, status string) (bool, string, error) {
	c := in.Cluster
	after := bindingTime(in.RotateAfter)
	earliest := in.RotateAfter.Add(-CARotationStartSkew)
	if status == "" {
		created, err := ParseCreatedDate(c.CreatedDate)
		if err != nil {
			return false, "", err
		}
		if !created.Before(earliest) {
			return true, fmt.Sprintf("IBM created cluster %s at %s, not before spec.certificateAuthority.rotateAfter (%s), and "+
				"never rotated its CA, so its CA is newer than requested", c.ID, bindingTime(created), after), nil
		}
		return false, fmt.Sprintf("the CA of cluster %s dates from its creation at %s, before spec.certificateAuthority.rotateAfter (%s)",
			c.ID, bindingTime(created), after), nil
	}
	start, known := record.StartTime.Time, !record.StartTime.IsZero()
	if !known {
		// The record lost the start (clusterctl move, or the create step passed while CAPIBM did not run): IBM's rotate
		// request is the latest the create can have begun, so a rotate before R means a CA created before R.
		rotated, err := ParseCARotationDate("actionTriggerDate", c.CARotationTriggerDate)
		if err != nil {
			return false, "", err
		}
		start = rotated
	}
	completed := bindingTime(record.CompletionTime.Time)
	switch {
	case !start.Before(earliest) && known:
		return true, fmt.Sprintf("IBM completed a CA rotation of cluster %s at %s whose new CA was created from %s, not before "+
			"spec.certificateAuthority.rotateAfter (%s)", c.ID, completed, bindingTime(start), after), nil
	case !start.Before(earliest):
		return true, fmt.Sprintf("IBM completed a CA rotation of cluster %s at %s; CAPIBM has no record of when its create step "+
			"began, and IBM's rotate request at %s is not before spec.certificateAuthority.rotateAfter (%s)", c.ID, completed,
			bindingTime(start), after), nil
	default:
		return false, fmt.Sprintf("the last CA rotation of cluster %s, completed at %s, created its CA from %s, before "+
			"spec.certificateAuthority.rotateAfter (%s)", c.ID, completed, bindingTime(start), after), nil
	}
}

// decideStart decides row 4: the request is not satisfied and IBM runs no rotation, so CAPIBM starts one unless
// something holds it. A createCA records only the request (createRequestTime, createAttempts): the rest of the record
// keeps describing IBM's last rotation until IBM shows the new create step (decideCreating), so that the reconciles in
// between, which may still see IBM's rotation_complete of that rotation, decide on its real start and keep the request
// unsatisfied whatever IBM answered (refused, lost, or not shown yet), and the grace and refusal holds below apply.
//
// The holds of the last request come first, before the state check, as in row 6 (decideReady): while one holds, nothing
// is sent whatever IBM's state, and the condition reports that request, so that a state CAPIBM saw in between neither
// ends a refusal's hour early nor stays in the condition after IBM has left it. A change of the spec ends a refusal's
// hour (keptRefusal) and with it the grace of the refused request (refusalReleased), so the request goes out at once
// instead of the grace text "IBM does not show the create step yet" for a request IBM refused.
//
// Parameters:
//   - record: the record so far.
//   - why: the sentence that says why the request is not satisfied.
func (in CARotationInput) decideStart(record controlplanev1.CertificateAuthorityRotation, why string) CARotationAction {
	c := in.Cluster
	creating := controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason
	if refusal, until, ok := in.keptRefusal(record.CreateRequestTime.Time); ok {
		return CARotationAction{Record: record, Poll: IntervalSteadyState, RecheckAt: until, Condition: refusal}
	}
	if sent := record.CreateRequestTime.Time; !sent.IsZero() && in.Now.Before(sent.Add(caCreateGrace)) && !in.refusalReleased() {
		again := sent.Add(caCreateGrace)
		action := CARotationAction{Record: record, Poll: IntervalCARotation, RecheckAt: again, Condition: caCondition(metav1.ConditionFalse,
			creating, fmt.Sprintf("CAPIBM asked IBM for a new CA of cluster %s at %s; IBM does not show the create step yet, "+
				"and CAPIBM asks again at %s if it still does not", c.ID, bindingTime(sent), bindingTime(again)))}
		if in.Current != nil && in.Current.Status == metav1.ConditionFalse &&
			in.Current.Reason == controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason {
			// IBM refused that request without a refusal's hour (CARotationCallOutcome: a busy answer, a 404, a 401, a 429 or
			// another 4xx without a row of its own; IBM took nothing): its answer, with IBM's status, code and description,
			// is the report until the next request, as for the rotate (decideReady). Within the grace the condition can be
			// WaitingForIBM only by that answer: the decision's own WaitingForIBM below comes only after the grace, and every
			// request writes CreatingCertificateAuthority before it is sent.
			action.Poll, action.Condition = IntervalSteadyState, caCondition(metav1.ConditionFalse, in.Current.Reason, in.Current.Message)
		}
		return action
	}
	if allowed, state := CARotationRequestAllowed(c); !allowed {
		return CARotationAction{Record: record, Poll: IntervalSteadyState, Condition: caCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason,
			fmt.Sprintf("%s; IBM reports %s, and CAPIBM asks IBM for a new CA once IBM reports the control plane deployed and a "+
				"cluster state that allows control plane updates", capitalize(why), state))}
	}
	if in.VersionUpdateRequest != "" {
		// IBM's refusal is the reason only for an update known to be a minor; one CAPIBM cannot classify holds the start
		// because it might be one (fail safe), and the message says so instead of quoting a refusal that may not apply.
		hold := "CAPIBM cannot tell whether it is a patch, which IBM applies during a CA rotation, or a minor update, " +
			"which IBM refuses during one, so CAPIBM starts the rotation once it has finished"
		if in.UpdateIsMinor {
			hold = caMinorUpdateRefusal + ", so the update goes first and CAPIBM starts the rotation once it has finished"
		}
		return CARotationAction{Record: record, Poll: IntervalSteadyState, Condition: caCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForVersionUpdateReason,
			fmt.Sprintf("%s; %s, and %s", capitalize(why), in.VersionUpdateRequest, hold))}
	}
	record.CreateRequestTime = metav1.NewTime(in.Now)
	record.CreateAttempts++
	message := fmt.Sprintf("%s; CAPIBM asks IBM for a new CA (attempt %d); IBM's create step takes 30 to 50 minutes, then "+
		"%s and CAPIBM rotates to the new CA", capitalize(why), record.CreateAttempts, caWorkersReplacedBy)
	return CARotationAction{CreateCA: true, Record: record, Poll: IntervalCARotation,
		Condition: caCondition(metav1.ConditionFalse, creating, message)}
}

// decideCreating decides row 5: IBM creates the new CA.
//
// Parameters:
//   - record: the record so far.
func (in CARotationInput) decideCreating(record controlplanev1.CertificateAuthorityRotation) CARotationAction {
	c := in.Cluster
	started, err := ParseCARotationDate("actionTriggerDate", c.CARotationTriggerDate)
	if err != nil {
		return in.unknown(err.Error() + "; CAPIBM sends no CA request until IBM reports dates it can read")
	}
	if !record.StartTime.Time.Equal(started) {
		// A create step CAPIBM has not seen before: nothing of an earlier rotation applies to it.
		record.ReplaceWorkersCreatedBefore, record.RotateRequestTime = metav1.Time{}, metav1.Time{}
		record.Workers = controlplanev1.CertificateAuthorityRotationWorkers{}
	}
	record.StartTime, record.CompletionTime = metav1.NewTime(started), metav1.Time{}
	record, needsWorkers := in.withWorkerListing(record, CARotationStatusCreateInProgress)
	message := fmt.Sprintf("IBM is creating a new CA for cluster %s since %s (CA rotation status %s, 30 to 50 minutes); then "+
		"%s and CAPIBM rotates to the new CA%s", c.ID, bindingTime(started), CARotationStatusCreateInProgress,
		caWorkersReplacedBy, in.earlyStartNote(started))
	return CARotationAction{NeedsWorkers: needsWorkers, Record: record, Poll: IntervalCARotation, Condition: caCondition(metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason, message)}
}

// withWorkerListing returns record with IBM's listing of the cluster's workers for the rotation it describes, and
// whether the caller has to list them first (NeedsWorkers): a record that holds a listing for this rotation keeps it
// (caRotationListingFor; it is taken once per rotation), one without a listing gets this reconcile's (Workers), taken at
// step. IBM reports no creation date for a worker, and IBM's rotate waits for every worker it lists that it created
// before the cutoff, also one that never joined the cluster as a Node: the listing is how the pools tell those workers
// (CARotationCutoff). Taken in create_in_progress it is taken before the cutoff, the end of the step (seconds after IBM's
// trigger when CAPIBM sent the createCA, later when CAPIBM first saw the step later), so every worker in it counts as
// created before the cutoff (CARotationListing.DuringCreate); taken in ready_for_rotation, because CAPIBM did not see
// the create step, only a worker in it that never joined does (the others count by their Nodes).
//
// Parameters:
//   - record: the record so far, for the rotation IBM runs.
//   - step: IBM's status, create_in_progress or ready_for_rotation.
func (in CARotationInput) withWorkerListing(record controlplanev1.CertificateAuthorityRotation,
	step string) (controlplanev1.CertificateAuthorityRotation, bool) {
	switch {
	case caRotationListingFor(record):
		return record, false
	case !in.Workers.Listed:
		return record, true
	}
	record.Workers = caRotationWorkerListing(in.Workers.IBM, step, in.Now)
	return record, false
}

// decideReady decides row 6: IBM created the new CA and waits for the workers to be replaced and for the rotate.
//
// The cutoff goes on record only together with IBM's listing of the cluster's workers: a pool reads both
// (CARotationCutoff, CARotationListingOf), and a pool that counted for the cutoff without the listing would leave out
// its workers that never joined, which IBM's rotate counts (Confirmed by the IKS API team, 2026-11-28); the rotate
// would then trust that count. So while the listing of a rotation whose create step CAPIBM did not see is still to be
// taken (NeedsWorkers), the record carries no cutoff and the pools replace nothing for the rotation, also while that
// listing fails; once it is taken, the record carries both, and every pool report for that cutoff was computed with
// the listing.
//
// Parameters:
//   - record: the record so far.
func (in CARotationInput) decideReady(record controlplanev1.CertificateAuthorityRotation) CARotationAction {
	c := in.Cluster
	started, err := ParseCARotationDate("actionTriggerDate", c.CARotationTriggerDate)
	if err != nil {
		return in.unknown(err.Error() + "; CAPIBM replaces no worker and sends no CA request until IBM reports dates it can read")
	}
	cutoff, err := CARotationReplaceWorkersCutoff(c)
	if err != nil {
		return in.unknown(err.Error() + "; CAPIBM replaces no worker and sends no CA request until IBM reports dates it can read")
	}
	if !record.StartTime.Time.Equal(started) {
		// CAPIBM did not see this rotation's create step: a listing on record belongs to an earlier rotation.
		record.Workers = controlplanev1.CertificateAuthorityRotationWorkers{}
	}
	record.StartTime, record.CompletionTime = metav1.NewTime(started), metav1.Time{}
	record, needsWorkers := in.withWorkerListing(record, CARotationStatusReadyForRotation)
	replacing := fmt.Sprintf("IBM created a new CA for cluster %s (CA rotation status %s) and rotates to it once every worker IBM "+
		"created before %s, also one that never joined as a Node, is replaced: CAPIBM replaces those of pools whose "+
		"spec.workerUpdates.policy is Automatic, drained, as each pool's spec.rollout.strategy says, and those of Manual "+
		"pools once the pool's spec.rollout.after asks for them, then asks IBM to rotate", c.ID,
		CARotationStatusReadyForRotation, bindingTime(cutoff))
	if needsWorkers {
		// No cutoff without the listing (see above); a cutoff on record without one is dropped, so that no pool counts
		// for it any longer.
		record.ReplaceWorkersCreatedBefore = metav1.Time{}
		return CARotationAction{NeedsWorkers: true, Record: record, Poll: IntervalSteadyState, Condition: caCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason,
			replacing+"; CAPIBM did not see the rotation's create step, so it lists the cluster's workers for the rotation "+
				"first, and the pools replace workers for it once that listing is on record"+in.earlyStartNote(started)+
				in.versionUpdateNote())}
	}
	record.ReplaceWorkersCreatedBefore = metav1.NewTime(cutoff)
	if !in.Pools.Listed {
		return CARotationAction{NeedsPools: true, Record: record, Poll: IntervalSteadyState, Condition: caCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason,
			replacing+in.earlyStartNote(started)+in.versionUpdateNote())}
	}
	action := CARotationAction{Record: record, Unmanaged: in.unmanagedPools()}
	action.WarnUnmanaged = len(action.Unmanaged) > 0 && (in.Current == nil || !strings.Contains(in.Current.Message, caUnmanagedNote))
	note := in.earlyStartNote(started) + unmanagedNote(action.Unmanaged)
	if left := in.workersLeft(cutoff, record.Workers.ListTime.Time); len(left.pools) > 0 {
		action.Poll = IntervalSteadyState
		reason := controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason
		if len(left.waiting) == len(left.pools) {
			// Nothing replaces a worker until the owner sets spec.rollout.after on these pools.
			reason = controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason
		}
		action.Condition = caCondition(metav1.ConditionFalse, reason, fmt.Sprintf("%s; left: %s%s%s%s", replacing,
			strings.Join(left.pools, ", "), waitingForRolloutNote(left.waiting, cutoff), in.versionUpdateNote(), note))
		return action
	}
	rotating := controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason
	if refusal, until, ok := in.keptRefusal(record.RotateRequestTime.Time); ok && !record.RotateRequestTime.Time.Before(cutoff) {
		action.Poll, action.RecheckAt, action.Condition = IntervalSteadyState, until, refusal
		return action
	}
	if sent := record.RotateRequestTime.Time; !sent.Before(cutoff) && in.Now.Before(sent.Add(caRotateRetry)) && !in.refusalReleased() {
		// A rotate of this rotation was sent a moment ago: IBM shows rotating at the next look, or refused it with Effc1,
		// whose condition stays until the next attempt.
		action.Poll, action.RecheckAt = IntervalSteadyState, sent.Add(caRotateRetry)
		action.Condition = caCondition(metav1.ConditionFalse, rotating, fmt.Sprintf("CAPIBM asked IBM at %s to rotate cluster %s "+
			"to its new CA; IBM does not show the rotation yet, and CAPIBM asks again at %s if it still does not%s", bindingTime(sent),
			c.ID, bindingTime(action.RecheckAt), note))
		if in.Current != nil && in.Current.Status == metav1.ConditionFalse && slices.Contains([]string{
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForUnmanagedWorkersReason,
		}, in.Current.Reason) {
			// IBM's answer to that request (Effc1, or a refusal without a refusal's hour: a busy answer, a 404, a 401, a 429
			// or another 4xx without a row of its own, CARotationCallOutcome) is the report until the next one.
			action.Condition = caCondition(metav1.ConditionFalse, in.Current.Reason, in.Current.Message)
		}
		return action
	}
	if allowed, state := CARotationRequestAllowed(c); !allowed {
		action.Poll = IntervalSteadyState
		action.Condition = caCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason,
			fmt.Sprintf("Every managed worker of cluster %s was replaced for its new CA; IBM reports %s, and CAPIBM asks IBM to "+
				"rotate once IBM reports the control plane deployed and a cluster state that allows control plane updates%s", c.ID, state, note))
		return action
	}
	action.RotateCA = true
	action.Record.RotateRequestTime = metav1.NewTime(in.Now)
	action.Poll = IntervalCARotation
	action.Condition = caCondition(metav1.ConditionFalse, rotating, fmt.Sprintf("Every managed worker of cluster %s was replaced "+
		"for its new CA; CAPIBM asks IBM to rotate to it, which takes 30 to 45 minutes and invalidates every certificate of "+
		"the old CA%s", c.ID, note))
	return action
}

// versionUpdateNote is the part of a ReplacingWorkers message that names a control plane update IBM shows while the
// pools replace workers for the rotation, and whether the pools wait for it: they do while IBM applies it
// (IsVersionUpdateRunning), not while IBM only shows it queued, because IBM refuses minor updates until the rotation
// has completed, which waits for these workers (VersionUpdateHoldsWorkers); "" without such an update in flight. A
// patch IBM applies on its own is never named (VersionUpdateRequest is "" for it): IBM applies patches during a CA
// rotation, and the pools do not wait for one. A queued minor update (UpdateIsMinor) is one IBM does not apply before
// the rotation has completed (caMinorUpdateRefusal); a queued update CAPIBM cannot classify is only named as queued.
func (in CARotationInput) versionUpdateNote() string {
	switch {
	case in.VersionUpdateRequest == "":
		return ""
	case IsVersionUpdateRunning(in.Cluster):
		return "; " + in.VersionUpdateRequest + ", and the pools replace workers once IBM has finished it"
	case in.UpdateIsMinor:
		return "; " + in.VersionUpdateRequest + ": " + caMinorUpdateRefusal + ", so IBM applies it only after the rotation, and the " +
			"pools do not wait for it"
	default:
		return "; " + in.VersionUpdateRequest + ", which IBM shows queued and does not apply yet, so the pools do not wait for it"
	}
}

// decideRotating decides row 7: IBM rotates to the new CA.
//
// Parameters:
//   - record: the record so far.
func (in CARotationInput) decideRotating(record controlplanev1.CertificateAuthorityRotation) CARotationAction {
	c := in.Cluster
	requested, err := ParseCARotationDate("actionTriggerDate", c.CARotationTriggerDate)
	if err != nil {
		return in.unknown(err.Error() + "; CAPIBM sends no CA request until IBM reports dates it can read")
	}
	if !record.CompletionTime.IsZero() {
		// CAPIBM did not see this rotation's create step: the start on record is that of the completed rotation before
		// it, so at rotation_complete IBM's rotate request stands in for the unknown start (satisfied).
		record.StartTime = metav1.Time{}
	}
	record.CompletionTime = metav1.Time{}
	start := record.StartTime.Time
	if start.IsZero() {
		start = requested
	}
	message := fmt.Sprintf("IBM is rotating cluster %s to its new CA since %s (CA rotation status %s, 30 to 45 minutes); the "+
		"rotation invalidates every certificate of the old CA, and CAPIBM refreshes the kubeconfig when it completes%s", c.ID,
		bindingTime(requested), CARotationStatusRotating, in.earlyStartNote(start))
	return CARotationAction{Record: record, Poll: IntervalCARotation, Condition: caCondition(metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason, message)}
}

// drives reports whether CAPIBM drives the rotation IBM runs (create_in_progress, ready_for_rotation or rotating) for
// the request R, and, when it does not, the sentence that says why, for the message. CAPIBM drives:
//
//   - a rotation it drives already: the record holds it in flight (caRotationInFlight), and for create_in_progress and
//     ready_for_rotation its start is IBM's trigger date (a later create step is another rotation);
//   - otherwise a rotation that began while R was not satisfied: a request whose CA is older than R needs this rotation
//     to finish first (IBM takes no createCA during a rotation), and a rotation that began at or after R satisfies it.
//     This covers CAPIBM's own createCA, which it sends only while R is not satisfied.
//
// It does not drive a rotation that began after R was satisfied already: by the cluster's creation (created at or after
// R minus CARotationStartSkew; any CA since is newer than R), or by the completed rotation the record holds (its start
// at or after R minus the skew). Such a rotation, for example one started with the CLI on a cluster whose template
// carries R, was not asked for by R, and driving it would replace the workers of every Automatic pool and invalidate
// every certificate of the old CA without a request. After clusterctl move the record is empty and only the creation can tell.
//
// It returns an error when a date it needs does not parse.
//
// Parameters:
//   - record: the record so far (currentRecord with IBM's step).
//   - status: IBM's status, one of the three steps.
func (in CARotationInput) drives(record controlplanev1.CertificateAuthorityRotation, status string) (bool, string, error) {
	c := in.Cluster
	if caRotationInFlight(record) {
		if status == CARotationStatusRotating {
			return true, "", nil
		}
		started, err := ParseCARotationDate("actionTriggerDate", c.CARotationTriggerDate)
		if err != nil {
			return false, "", err
		}
		if record.StartTime.Time.Equal(started) {
			return true, "", nil
		}
	}
	earliest := in.RotateAfter.Add(-CARotationStartSkew)
	created, err := ParseCreatedDate(c.CreatedDate)
	if err != nil {
		return false, "", err
	}
	if !created.Before(earliest) {
		return false, fmt.Sprintf("IBM created cluster %s at %s, not before spec.certificateAuthority.rotateAfter (%s), so its CA "+
			"satisfied the request before this rotation began", c.ID, bindingTime(created), bindingTime(in.RotateAfter)), nil
	}
	if !record.CompletionTime.IsZero() && !record.StartTime.IsZero() && !record.StartTime.Time.Before(earliest) {
		return false, fmt.Sprintf("the CA rotation of cluster %s that began at %s and completed at %s satisfied "+
			"spec.certificateAuthority.rotateAfter (%s) before this rotation began", c.ID, bindingTime(record.StartTime.Time),
			bindingTime(record.CompletionTime.Time), bindingTime(in.RotateAfter)), nil
	}
	return true, "", nil
}

// decideUnrequested decides rows 5 to 7 for a rotation the request does not ask for (drives): True RotationComplete,
// nothing sent, and the record only follows IBM's step (its cutoff stays that of the rotation it describes, so the
// pools get none: CARotationCutoff). The message says what IBM runs and, while IBM waits on its create step or for the
// rotate, the time to set R to so that CAPIBM drives this rotation (caRotationUnrequestedHint); a rotating step needs
// nobody.
//
// Parameters:
//   - record: the record so far.
//   - status: IBM's status, one of the three steps.
//   - why: the sentence that says why the request was satisfied before this rotation began.
func (in CARotationInput) decideUnrequested(record controlplanev1.CertificateAuthorityRotation, status, why string) CARotationAction {
	c := in.Cluster
	message := fmt.Sprintf("IBM shows a CA rotation of cluster %s (CA rotation status %s) that spec.certificateAuthority.rotateAfter "+
		"does not ask for, so CAPIBM does not drive it: %s; %s", c.ID, status, why, caRotationUnrequestedHint(c))
	if status == CARotationStatusRotating {
		message = fmt.Sprintf("IBM is rotating cluster %s to a new CA (CA rotation status %s) in a rotation "+
			"spec.certificateAuthority.rotateAfter does not ask for: %s; IBM completes it on its own", c.ID, status, why)
	}
	return CARotationAction{Record: record, Condition: caCondition(metav1.ConditionTrue,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason, message)}
}

// unknown is the decision for a status or a date CAPIBM cannot read: Unknown, nothing sent, the record kept.
//
// Parameters:
//   - message: what CAPIBM cannot read, and that it sends nothing.
func (in CARotationInput) unknown(message string) CARotationAction {
	return CARotationAction{Record: in.Record, Poll: IntervalSteadyState, Condition: caCondition(metav1.ConditionUnknown,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateUnknownRotationStatusReason, message)}
}

// unrequestedMessage is the message of row 1: empty, or, for a rotation IBM shows waiting on its own steps, what
// finishes it (caRotationUnrequestedHint).
//
// Parameters:
//   - status: IBM's status.
func (in CARotationInput) unrequestedMessage(status string) string {
	c := in.Cluster
	switch status {
	case CARotationStatusCreateInProgress, CARotationStatusReadyForRotation:
		return fmt.Sprintf("IBM shows a CA rotation of cluster %s (CA rotation status %s) that CAPIBM does not drive: %s", c.ID,
			status, caRotationUnrequestedHint(c))
	case CARotationStatusRotating:
		return fmt.Sprintf("IBM is rotating cluster %s to its new CA (CA rotation status %s); IBM completes it on its own",
			c.ID, status)
	default:
		return ""
	}
}

// earlyStartNote is the part of a message of rows 5 to 7 that says, for a rotation whose create step began before R,
// that CAPIBM starts another one after it, and how to accept this one instead; "" otherwise.
//
// Parameters:
//   - start: when the rotation's create step began (or IBM's rotate request, when that is all CAPIBM knows).
func (in CARotationInput) earlyStartNote(start time.Time) string {
	if !start.Before(in.RotateAfter.Add(-CARotationStartSkew)) {
		return ""
	}
	return fmt.Sprintf("; this rotation began at %s, before spec.certificateAuthority.rotateAfter (%s), so CAPIBM finishes it "+
		"and then starts another one, which needs every worker replaced again; set rotateAfter to %s or earlier to accept this one",
		bindingTime(start), bindingTime(in.RotateAfter), bindingTime(start))
}

// refusalReleased reports whether the current condition is IBM's refusal of the last CA request with a refusal's hour
// (RotationRefused) that a change of the spec has ended: it was written for an older generation, so keptRefusal no
// longer keeps it. The refusal's message promises that CAPIBM asks again at once after a change of the spec, and the
// request's own hold (caCreateGrace, caRotateRetry) must not delay that: the hold protects a request IBM may have taken,
// and a refused request is in nobody's hands. Within that hold a RotationRefused can only be IBM's answer to the
// request on record, because every request writes CreatingCertificateAuthority or RotatingCertificateAuthority before
// it is sent and only CARotationCallOutcome writes RotationRefused, after the answer.
func (in CARotationInput) refusalReleased() bool {
	current := in.Current
	return current != nil && current.Status == metav1.ConditionFalse &&
		current.Reason == controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason &&
		current.ObservedGeneration != in.Generation
}

// keptRefusal returns IBM's refusal of the last CA request, as the current condition records it (RotationRefused,
// written for this generation), while caRefusalRetry after the request has not passed, and the time it ends; ok is false
// when no refusal holds.
//
// Parameters:
//   - sent: when the refused request was sent (the record's createRequestTime or rotateRequestTime).
func (in CARotationInput) keptRefusal(sent time.Time) (metav1.Condition, time.Time, bool) {
	current := in.Current
	if current == nil || sent.IsZero() || current.Reason != controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason ||
		current.ObservedGeneration != in.Generation {
		return metav1.Condition{}, time.Time{}, false
	}
	until := sent.Add(caRefusalRetry)
	if !in.Now.Before(until) {
		return metav1.Condition{}, time.Time{}, false
	}
	return caCondition(metav1.ConditionFalse, current.Reason, current.Message), until, true
}

// caWorkersLeft is what workersLeft finds for a cutoff: the pools that still have workers to replace, as the message
// names them, and the Manual pools among them that wait for their owner's spec.rollout.after.
type caWorkersLeft struct {
	// pools are the entries of the message, one per pool with workers left, sorted by name: "dev-default: 2 workers",
	// "dev-spare: 1 worker, waiting for its spec.rollout.after (Manual policy)", "dev-gpu: 3 workers, replaced from
	// 2026-11-28T10:00:00Z (spec.rollout.after)" or "dev-new: not counted yet".
	pools []string
	// waiting are the pools that wait for their owner (caWaitsForRollout), with each pool's rollout time, sorted by name.
	waiting []caWaitingPool
}

// caWaitingPool is a Manual pool that waits for its owner's spec.rollout.after (caWorkersLeft.waiting).
type caWaitingPool struct {
	// name is the IBMCloudManagedMachinePool's name.
	name string
	// from is the pool's rollout time (caPoolRolloutFrom): a spec.rollout.after at or after it replaces every worker the
	// pool counts for the rotation.
	from time.Time
}

// workersLeft returns, per IBMCloudManagedMachinePool with an IBM pool, what it still has to replace for cutoff, and
// how it is replaced (caRotationReplacementOf, against the pool's own rollout time, caPoolRolloutFrom): CAPIBM replaces
// the workers of an Automatic pool and of a Manual pool whose spec.rollout.after asks for them, a Manual pool whose
// spec.rollout.after lies ahead replaces them from then on, and any other Manual pool waits for its owner. Both lists
// are empty when every pool reported 0 for exactly that cutoff. A pool that has not reported for this cutoff yet is
// "not counted yet". A pool IBM no longer lists has no workers to replace.
//
// Parameters:
//   - cutoff: the record's replaceWorkersCreatedBefore.
//   - listTime: the record's workers.listTime, when CAPIBM listed the cluster's workers for the rotation.
func (in CARotationInput) workersLeft(cutoff, listTime time.Time) caWorkersLeft {
	ibmPools := map[string]bool{}
	for _, pool := range in.Pools.IBM {
		ibmPools[pool.ID] = true
	}
	var left caWorkersLeft
	for _, pool := range in.Pools.Managed {
		if pool.PoolID == "" || !ibmPools[pool.PoolID] {
			continue
		}
		report := pool.Report
		switch {
		case !report.WorkersCreatedBefore.Time.Equal(cutoff) || report.WorkersToReplace == nil:
			left.pools = append(left.pools, pool.Name+": not counted yet")
			continue
		case *report.WorkersToReplace <= 0:
			continue
		}
		entry := fmt.Sprintf("%s: %d %s", pool.Name, *report.WorkersToReplace, plural(int(*report.WorkersToReplace), "worker"))
		from := caPoolRolloutFrom(cutoff, listTime, report.WorkersByListing)
		switch caRotationReplacementOf(pool.Policy, pool.RolloutAfter, from, in.Now) {
		case caWaitsForRollout:
			entry += ", waiting for its spec.rollout.after (Manual policy)"
			left.waiting = append(left.waiting, caWaitingPool{name: pool.Name, from: from})
		case caRolloutScheduled:
			entry += fmt.Sprintf(", replaced from %s (spec.rollout.after)", bindingTime(pool.RolloutAfter))
		case caReplacedByCAPIBM, caReplacedByRollout:
		}
		left.pools = append(left.pools, entry)
	}
	slices.Sort(left.pools)
	slices.SortFunc(left.waiting, func(a, b caWaitingPool) int { return strings.Compare(a.name, b.name) })
	return left
}

// waitingForRolloutNote is the part of a ReplacingWorkers or WaitingForWorkerRollout message that tells the owner how
// the Manual pools that wait for them get their workers replaced; "" when no pool waits. CAPIBM never replaces the
// workers of a Manual pool on its own, for a CA rotation neither: the owner's spec.rollout.after, set to a time after
// the pool's rollout time (caPoolRolloutFrom), replaces every worker the rotation counts in that pool (drained, as the
// pool's spec.rollout.strategy says, with IBM's update), and the Automatic policy would let CAPIBM replace them (and
// take IBM's updates from then on). Pools with the same rollout time are named together, in the order of their first
// pool's name; a pool whose workers all have a Node older than the cutoff is asked for the cutoff, never for the time
// of a later listing, which would make the workers it replaced since the cutoff due again.
//
// Parameters:
//   - waiting: caWorkersLeft.waiting.
//   - cutoff: the record's replaceWorkersCreatedBefore.
func waitingForRolloutNote(waiting []caWaitingPool, cutoff time.Time) string {
	if len(waiting) == 0 {
		return ""
	}
	var times []time.Time
	names := map[time.Time][]string{}
	for _, pool := range waiting {
		if _, seen := names[pool.from]; !seen {
			times = append(times, pool.from)
		}
		names[pool.from] = append(names[pool.from], pool.name)
	}
	parts := make([]string, 0, len(times))
	for _, from := range times {
		parts = append(parts, fmt.Sprintf("of %s to a time after %s", strings.Join(names[from], ", "), caRolloutFromText(cutoff, from)))
	}
	return fmt.Sprintf("; CAPIBM replaces no worker of a Manual pool on its own: set spec.rollout.after %s, which replaces "+
		"the workers, drained, as the pool's spec.rollout.strategy says (with IBM's update, onto the control plane's minor), "+
		"or set spec.workerUpdates.policy: Automatic", strings.Join(parts, ", and "))
}

// caRolloutFromText names the rotation's rollout time (caRotationRolloutFrom) in the messages that ask the owner of a
// Manual pool for a spec.rollout.after: the cutoff, or, when IBM's listing of the workers was taken later, the
// listing's time with the cutoff beside it, so that the time to copy is the one that replaces every worker the rotation
// counts. It is pure and deterministic.
//
// Parameters:
//   - cutoff: the rotation's replaceWorkersCreatedBefore.
//   - from: caRotationRolloutFrom of the cutoff and the listing's time.
func caRolloutFromText(cutoff, from time.Time) string {
	if !from.After(cutoff) {
		return bindingTime(cutoff)
	}
	return fmt.Sprintf("%s (when CAPIBM listed the cluster's workers for the rotation; the cutoff is %s)", bindingTime(from),
		bindingTime(cutoff))
}

// unmanagedPools names each IBM pool of the cluster that no IBMCloudManagedMachinePool manages and that has workers,
// with its worker count, sorted by name.
func (in CARotationInput) unmanagedPools() []string {
	managed := map[string]bool{}
	for _, pool := range in.Pools.Managed {
		if pool.PoolID != "" {
			managed[pool.PoolID] = true
		}
	}
	var names []string
	for _, pool := range in.Pools.IBM {
		workers := poolWorkerCount(pool)
		if managed[pool.ID] || workers == 0 {
			continue
		}
		names = append(names, fmt.Sprintf("%s (%d %s)", pool.Name, workers, plural(int(workers), "worker")))
	}
	slices.Sort(names)
	return names
}

// poolWorkerCount returns the workers of an IBM pool: the sum over its zones, or its size per zone when IBM lists no
// zone. pool is the pool as ListWorkerPools returned it.
func poolWorkerCount(pool kubernetesservice.WorkerPool) int64 {
	if len(pool.Zones) == 0 {
		return pool.SizePerZone
	}
	var workers int64
	for _, zone := range pool.Zones {
		workers += zone.WorkerCount
	}
	return workers
}

// unmanagedNote is the part of a message of row 6 that names the IBM pools no IBMCloudManagedMachinePool manages; ""
// when there are none. unmanaged is CARotationAction.Unmanaged.
func unmanagedNote(unmanaged []string) string {
	if len(unmanaged) == 0 {
		return ""
	}
	return fmt.Sprintf("; %s: %s; IBM refuses the rotate until their workers are replaced as well, which CAPIBM does not do: "+
		"replace them (`ibmcloud ks worker replace`) or manage the pools with IBMCloudManagedMachinePools",
		caUnmanagedNote, strings.Join(unmanaged, ", "))
}

// caRotationDriven reports whether CAPIBM sent a request of the rotation record describes, so that its completion is
// CAPIBM's to announce. record is the record.
func caRotationDriven(record controlplanev1.CertificateAuthorityRotation) bool {
	return !record.CreateRequestTime.IsZero() || !record.RotateRequestTime.IsZero()
}

// caCondition returns a CertificateAuthorityUpToDate condition.
//
// Parameters:
//   - status: the condition's status.
//   - reason: the reason constant.
//   - message: the message; "" for none.
func caCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition,
		Status: status, Reason: reason, Message: message}
}

// capitalize returns sentence with its first letter in upper case, for a clause that starts a message.
func capitalize(sentence string) string {
	if sentence == "" {
		return ""
	}
	return strings.ToUpper(sentence[:1]) + sentence[1:]
}

// plural returns noun, with an "s" unless n is 1.
//
// Parameters:
//   - n: the count.
//   - noun: the singular noun.
func plural(n int, noun string) string {
	if n == 1 {
		return noun
	}
	return noun + "s"
}

// CARotationCallResult is what CARotationCallOutcome makes of IBM's answer to a CA request.
type CARotationCallResult struct {
	// Accepted is true when IBM took the request (any 2xx): the caller emits the step's Normal event.
	Accepted bool
	// Condition replaces the condition of the decision; its Type is empty when the decision's stays. It is set exactly
	// for a refusal (caRequestRefused), also when Handled is false.
	Condition metav1.Condition
	// Terminal is true for an answer a retry does not fix (RotationRefused): the outcome is Terminal.
	Terminal bool
	// RecheckAt is when the request is sent again: the end of the request's hold (caCreateGrace, caRotateRetry) or of
	// the refusal hold (caRefusalRetry); the zero time when the decision's condition stays.
	RecheckAt time.Time
	// Handled is false for an answer whose outcome the caller's common error handling picks (caCallFailed: a 401
	// rebuilds the authenticator, a 429 waits for Retry-After, anything else goes to controller-runtime's backoff).
	// Condition and RecheckAt still apply when they are set.
	Handled bool
}

// caMaxIBMDescription is the longest description of IBM's that a CertificateAuthorityUpToDate message quotes, in
// characters; a longer one is cut there and ends in "...". The descriptions IBM was observed to send are under 300
// characters (the error fixtures of kubernetesservice), so the cut only guards the condition against an unusual answer.
const caMaxIBMDescription = 400

// CARotationCallOutcome maps IBM's answer to a CA request to what the step reports. It is pure.
//
// The CA step sends a request only on the answer of this reconcile's GetCluster, which found the cluster
// (reconcileCARotation runs only for a bound cluster that exists). So any answer is IBM's answer about the request, and
// a refusal is reported as one: every refusal (caRequestRefused: an answer that says IBM took nothing, or a request that
// was not sent because CAPIBM's own check or the IAM token service refused it) sets the condition with IBM's status,
// code and description (caIBMReference; for a request that was not sent, why), so that the condition never keeps the
// decision's "IBM does not show the step yet" text for a request IBM refused, and no other answer sets it. The
// message never carries IBM's incident ID, which changes with every answer. For the rotate, every refusal's message
// ends with the IBM pools no IBMCloudManagedMachinePool manages (unmanagedNote of action.Unmanaged), as every other
// message of row 6 does: the decision keeps a refusal's message until the next request, and the note in it tells the
// decision that the caller has warned about those pools already (WarnUnmanaged), so the Warning is not emitted again
// at every reconcile of the hold. The rows:
//
//   - Success: Accepted; the decision's condition stays.
//   - No refusal (ClassTransient: a 5xx, IBM's internal error E0004 whatever its status, a lost or undecodable answer;
//     or an answer outside 4xx that no row classifies, for example a 3xx): not Handled, and no condition. IBM may have
//     taken the request, so the decision's condition stays (CreatingCertificateAuthority or
//     RotatingCertificateAuthority: a request that may be in flight, which also holds the outbound traffic protection
//     step, caStepInFlight); the record holds the next request for its hold, and the controller log has IBM's answer.
//   - 400 Effc1 to the rotate (ClassWorkersNotReplaced): IBM wants more workers replaced. WaitingForUnmanagedWorkers when
//     the cluster has IBM pools no IBMCloudManagedMachinePool manages, else WaitingForIBM, quoting IBM's description;
//     the rotate is sent again caRotateRetry after this request. Never terminal.
//   - IBM's busy answers (ClassControlPlaneNotDeployed: Ef9cc; ClassCARotationInProgress: E27fd, and IBM's answers that
//     the rotation is in another step than the request needs, E4474, E0413, E1955, E0ade and Ed6a3, which a request
//     sent again after a lost answer meets, observed on IBM Cloud 2026-11-29; ClassOperationInProgress: any other 409):
//     IBM took nothing. WaitingForIBM with IBM's answer and what it means, never terminal; the request is
//     sent again when its hold ends, caCreateGrace after a createCA and caRotateRetry after a rotateCACert, for which its
//     record already holds it. A busy control plane is no refusal: CAPIBM's other day-2 requests (a control plane
//     update, an outbound traffic protection change) and IBM's own control plane patches refresh the control plane, and
//     a CA request that meets such a refresh waits for it, not for an hour.
//   - 404 (ClassNotFound): IBM did not find the cluster for the request although this reconcile's GetCluster found it
//     in resourceGroupID, which the binding checked and the request carried as X-Auth-Resource-Group. WaitingForIBM with
//     IBM's answer, never terminal, sent again when the request's hold ends, as after a busy answer: the record holds
//     it (the same retry as a lost answer's), and the steady poll looks at IBM in between. IBM took nothing: observed on
//     IBM Cloud 2026-11-27 for createCA (404 A0006 without the header, caCertRotationStatus unchanged); for rotateCACert
//     the same is assumed. A cluster that is really gone (deleted between the GetCluster and the request) is reported by
//     the next reconcile's GetCluster through the binding, and the CA step does not run then.
//   - 403, a 400 or 422 that no row above names, and a request kubernetesservice refused to send
//     (ClassPermissionDenied, ClassBadRequest): RotationRefused, Terminal, sent again caRefusalRetry after this request
//     or at once after a spec change (the decision ends the request's own hold for such a refusal of an older
//     generation, refusalReleased). The message names IBM's code and description, or, for a request that was not sent,
//     kubernetesservice's reason.
//   - 401 (IBM's, or the IAM token service's refusal before the request was sent), 429, and another 4xx without a row of
//     its own (ClassUnknown with a 4xx status, for example 405): WaitingForIBM with the answer and the end of the
//     request's hold, but not Handled: the caller's common handling picks the outcome (caCallFailed), and the record
//     holds the next request until the hold ends.
//
// Parameters:
//   - op: kubernetesservice.OpCreateCA or OpRotateCACertificate.
//   - err: IBM's answer; nil for success.
//   - action: the decision that sent the request; its Record holds the request time and its Unmanaged the IBM pools
//     no IBMCloudManagedMachinePool manages, which every refusal's message names (only a decision of row 6 sets it).
//   - clusterID: the IBM cluster ID, for the message.
//   - identityDescription: credentials.Identity.Description of the identity the call used, for a 401 or a 403.
//   - resourceGroupID: the resource group the request carried (spec.resourceGroup.id, which the binding checked against
//     the cluster this reconcile's GetCluster found), for a 404, and the one the roles are needed on, for a 403.
//
// It returns an error when op is neither CA operation or the action carries no request time for it.
func CARotationCallOutcome(op kubernetesservice.Operation, err error, action CARotationAction, clusterID, identityDescription,
	resourceGroupID string) (CARotationCallResult, error) {
	var sent time.Time
	var what string
	// hold is how long the record keeps the request from being sent again, which a busy answer waits out.
	var hold time.Duration
	switch op {
	case kubernetesservice.OpCreateCA:
		sent, what, hold = action.Record.CreateRequestTime.Time, "asking for a new CA of IBM cluster "+clusterID, caCreateGrace
	case kubernetesservice.OpRotateCACertificate:
		sent, what, hold = action.Record.RotateRequestTime.Time, "asking to rotate IBM cluster "+clusterID+" to its new CA",
			caRotateRetry
	default:
		return CARotationCallResult{}, fmt.Errorf("CARotationCallOutcome handles %s and %s, not %s", kubernetesservice.OpCreateCA,
			kubernetesservice.OpRotateCACertificate, op)
	}
	if sent.IsZero() {
		return CARotationCallResult{}, fmt.Errorf("CARotationCallOutcome needs the request time of %s in the decision's record", op)
	}
	reference := caIBMReference(err)
	refused := controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason
	waiting := controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason
	// refusal is the condition of every refusal: the message ends with the IBM pools no IBMCloudManagedMachinePool
	// manages, which only a rotate's decision names ("" otherwise), so that a kept refusal names them as every message
	// of row 6 does and the decision does not warn about them again (WarnUnmanaged reads caUnmanagedNote).
	unmanaged := unmanagedNote(action.Unmanaged)
	refusal := func(reason, message string) metav1.Condition {
		return caCondition(metav1.ConditionFalse, reason, message+unmanaged)
	}
	// waitFor is the result of a refusal after which the request is sent again when its own hold ends; handled says
	// whether this function picks the outcome (the caller's NotDone at the steady poll) or the caller's common handling
	// does (caCallFailed).
	waitFor := func(message string, handled bool) CARotationCallResult {
		return CARotationCallResult{Handled: handled, RecheckAt: sent.Add(hold), Condition: refusal(waiting, message)}
	}
	again := bindingTime(sent.Add(hold))
	switch class := kubernetesservice.Classify(op, err); {
	case class == kubernetesservice.ClassNone:
		return CARotationCallResult{Accepted: true, Handled: true}, nil
	case !caRequestRefused(op, err):
		// Not a refusal: IBM may have taken the request (a 5xx, a lost answer, IBM's internal error E0004 whatever its
		// status, or an answer outside 4xx without a row), so the decision's condition stays.
		return CARotationCallResult{}, nil
	case class == kubernetesservice.ClassWorkersNotReplaced:
		// IBM's fixed description, quoted after the code as before caIBMReference existed: the text the book and the
		// opt-in e2e lane quote.
		retry := sent.Add(caRotateRetry)
		reason := waiting
		if len(action.Unmanaged) > 0 {
			reason = controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForUnmanagedWorkersReason
		}
		return CARotationCallResult{Handled: true, RecheckAt: retry, Condition: refusal(reason, fmt.Sprintf("Every worker of the "+
			"cluster's IBMCloudManagedMachinePools was replaced for the new CA, but IBM refused the rotate of cluster %s with "+
			"HTTP 400%s: %q; CAPIBM asks again at %s", clusterID, cpIBMCode(err), ibmDescription(err), bindingTime(retry)))}, nil
	case class == kubernetesservice.ClassControlPlaneNotDeployed, class == kubernetesservice.ClassCARotationInProgress,
		class == kubernetesservice.ClassOperationInProgress:
		return waitFor(fmt.Sprintf("IBM Cloud answered CAPIBM's request %s with HTTP %d%s: %s, so IBM took nothing; CAPIBM asks "+
			"again at %s", what, cpIBMStatus(err), reference, busyAnswerMeaning(class), again), true), nil
	case class == kubernetesservice.ClassNotFound:
		return waitFor(fmt.Sprintf("IBM Cloud answered CAPIBM's request %s with HTTP %d%s, although GetCluster found the cluster "+
			"in resource group %s a moment before and the request targeted that resource group; IBM took nothing, and CAPIBM "+
			"asks again at %s (a cluster that is gone is reported by IBMClusterProvisioned)", what, cpIBMStatus(err), reference,
			resourceGroupID, again), true), nil
	case class == kubernetesservice.ClassPermissionDenied:
		retry := sent.Add(caRefusalRetry)
		message := cpPermissionDeniedMessage(identityDescription, what, cpIBMStatus(err), reference, resourceGroupID) +
			fmt.Sprintf("; CAPIBM asks again at %s or after a change of the spec", bindingTime(retry))
		return CARotationCallResult{Handled: true, Terminal: true, RecheckAt: retry, Condition: refusal(refused, message)}, nil
	case class == kubernetesservice.ClassBadRequest:
		retry := sent.Add(caRefusalRetry)
		answer := fmt.Sprintf("IBM Cloud refused %s with HTTP %d%s", what, cpIBMStatus(err), reference)
		if errors.Is(err, kubernetesservice.ErrInvalidRequest) {
			// Nothing was sent, so there is no answer of IBM's: kubernetesservice's own reason says what is wrong.
			answer = fmt.Sprintf("CAPIBM did not send its request %s: %v", what, err)
		}
		return CARotationCallResult{Handled: true, Terminal: true, RecheckAt: retry, Condition: refusal(refused,
			fmt.Sprintf("%s; CAPIBM asks again at %s or after a change of the spec", answer, bindingTime(retry)))}, nil
	case class == kubernetesservice.ClassUnauthorized:
		message := credentialsRejection(identityDescription, what, err) + reference
		if !errors.Is(err, kubernetesservice.ErrCredentialsRejected) {
			message += "; IBM took nothing"
		}
		return waitFor(fmt.Sprintf("%s; CAPIBM rebuilds its authenticator and asks again at %s; check that the API key of %s is "+
			"valid and not deleted", message, again, identityDescription), false), nil
	case class == kubernetesservice.ClassRateLimited:
		return waitFor(fmt.Sprintf("IBM Cloud answered CAPIBM's request %s with HTTP %d%s: IBM limits the rate of requests, so IBM "+
			"took nothing; CAPIBM asks again at %s, and not before IBM's Retry-After", what, cpIBMStatus(err), reference, again), false), nil
	default:
		// Another 4xx, which no row of kubernetesservice classifies (ClassUnknown; caRequestRefused let only a 4xx of
		// that class through): a refusal all the same.
		return waitFor(fmt.Sprintf("IBM Cloud answered CAPIBM's request %s with HTTP %d%s, an answer CAPIBM has no rule for; IBM "+
			"took nothing, and CAPIBM asks again at %s", what, cpIBMStatus(err), reference, again), false), nil
	}
}

// caRequestRefused reports whether err, the answer to the CA request op, is a refusal, so that IBM took nothing. It
// decides by kubernetesservice's class of the answer (Classify), as CARotationCallOutcome does, so that the two agree
// for every answer: CARotationCallOutcome sets the condition exactly when this returns true.
//
//   - A refusal: every class that names one (Effc1, a busy answer, a 404, a 400 or 422, a 401, a 403, a 429), which
//     includes a request that was never sent because kubernetesservice refused it (ErrInvalidRequest, ClassBadRequest)
//     or the IAM token service rejected the credentials (ErrCredentialsRejected, ClassUnauthorized); and another
//     answer of IBM's with an HTTP 4xx status that no row classifies (ClassUnknown), a client error on which IBM does
//     not act.
//   - No refusal: success; ClassTransient, for which IBM may have taken the request: a 5xx, IBM's internal error E0004
//     whatever its status (kubernetesservice classifies it Transient also with a 4xx status), a lost answer and one
//     kubernetesservice could not decode; and an answer outside 4xx that no row classifies (for example a 3xx).
//
// Parameters:
//   - op: kubernetesservice.OpCreateCA or OpRotateCACertificate; the classes depend on the operation (Effc1 is a row of
//     the rotate only).
//   - err: the error CreateCA or RotateCACertificate returned; nil is no refusal.
func caRequestRefused(op kubernetesservice.Operation, err error) bool {
	switch kubernetesservice.Classify(op, err) {
	case kubernetesservice.ClassNone, kubernetesservice.ClassTransient:
		return false
	case kubernetesservice.ClassUnknown:
		status := cpIBMStatus(err)
		return status >= http.StatusBadRequest && status < http.StatusInternalServerError
	default:
		return true
	}
}

// caIBMReference returns IBM's code and description of an answer for a CertificateAuthorityUpToDate message, to follow
// the HTTP status: ` (IBM code A0006, "The specified cluster could not be found. ...")`, only the one IBM sent, or ""
// when IBM sent neither or err is not one of IBM's answers. The description is folded to one line and cut at
// caMaxIBMDescription characters; the incident ID is never included, because it changes with every answer. IBM sends
// the same description for the same refusal, so a repeated refusal writes the same condition; and the CA step writes a
// refusal only when a request is answered (at most once per caRotateRetry, caCreateGrace or caRefusalRetry), and the
// decision keeps that condition unchanged until the next request, so even a description that changed would cost one
// status write per request, not one per reconcile.
//
// Parameters:
//   - err: the error a KubernetesService method returned.
func caIBMReference(err error) string {
	var apiErr *kubernetesservice.APIError
	if !errors.As(err, &apiErr) {
		return ""
	}
	var parts []string
	if apiErr.Code != "" {
		parts = append(parts, "IBM code "+apiErr.Code)
	}
	if description := strings.Join(strings.Fields(apiErr.Description), " "); description != "" {
		if utf8.RuneCountInString(description) > caMaxIBMDescription {
			description = string([]rune(description)[:caMaxIBMDescription]) + "..."
		}
		parts = append(parts, strconv.Quote(description))
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

// ibmDescription returns IBM's description of an answer, "" when err is not one. Only the Effc1 message quotes it
// this way, after the code (IBM's text is fixed and says what to do); every other refusal names IBM's description
// through caIBMReference.
//
// Parameters:
//   - err: the error a KubernetesService method returned.
func ibmDescription(err error) string {
	var apiErr *kubernetesservice.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Description
	}
	return ""
}

// caRotationStep is what the CA rotation step of one reconcile left for the controller's requeue.
type caRotationStep struct {
	// outcome is the step's outcome; the zero Outcome when the step did not run in this reconcile.
	outcome Outcome
	// recheckAt is CARotationAction.RecheckAt (or the call's): when the decision may change without a watched change.
	recheckAt time.Time
}

// CARotationOutcome returns the outcome of the CA rotation step (reconcileCARotation) in this reconcile: the zero
// Outcome (Kind "") when the step did not run. The controller merges it with the control plane version step's.
func (s *ControlPlaneScope) CARotationOutcome() Outcome {
	return s.caStep.outcome
}

// CARotationRequeueAfter returns how long from now the CA rotation decision may change without any watched change
// (CARotationAction.RecheckAt: a scheduled rotateAfter, the end of a request's grace or retry, the resend time of a
// refused request), or 0 when there is no such time. A time already reached gives one second.
func (s *ControlPlaneScope) CARotationRequeueAfter() time.Duration {
	recheck := s.caStep.recheckAt
	if recheck.IsZero() {
		return 0
	}
	return max(recheck.Sub(s.params.Clock.Now()), time.Second)
}

// reconcileCARotation runs the CA rotation step for a bound IBM cluster that exists, once the control plane is
// initialized, after the control plane version step, and keeps its outcome and recheck time for the controller. Like
// the control plane version step it does nothing before initialization and after a 429 of the access steps of this
// reconcile, whose Retry-After holds every call of the identity. It also does nothing after a control plane version
// step of this reconcile that ended in a 429 (the same Retry-After) or in an error: that step ends so only while it
// fetches what it needs to request a control plane update for spec.version (during a CA rotation it holds every control
// plane update without a call, DecideControlPlaneAction row 4), and a requested control plane update goes first (a
// request IBM took is followed to its end), so the CA step waits for the next reconcile, which controller-runtime's
// backoff or Retry-After brings, instead of starting a rotation that would hold that update for two to three hours.
// Status is not touched then.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
//   - flow is the outcome of the access steps of this reconcile.
func (s *ControlPlaneScope) reconcileCARotation(ctx context.Context, c *kubernetesservice.Cluster, flow Outcome) {
	if !ptr.Deref(s.ControlPlane.Status.Initialization.ControlPlaneInitialized, false) || flow.Kind == OutcomeRateLimited {
		return
	}
	if controlPlane := s.controlPlaneStep.outcome.Kind; controlPlane == OutcomeRateLimited || controlPlane == OutcomeTransient {
		return
	}
	s.caStep = s.caRotation(ctx, c)
}

// caRotation decides the CA rotation, lists the cluster's workers and the pools when the decision asks for them,
// writes the decision, and sends the request it names. When a listing fails, it still writes what the decision knows
// without it (the record with the step and the start, with the cutoff, which the pools read, only once the workers
// are listed, and the condition of the step), so that the pools go on replacing workers when only the pools' listing
// failed and the condition does not keep describing an earlier step; a definitive answer of IBM to the listing is named
// in the message, and the next poll lists again.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) caRotation(ctx context.Context, c *kubernetesservice.Cluster) caRotationStep {
	in := s.caRotationInput(c)
	action, err := DecideCARotation(in)
	if err != nil {
		return caRotationStep{outcome: Transient(fmt.Errorf("deciding the CA rotation: %w", err))}
	}
	if action.NeedsWorkers {
		workers, failure := s.caRotationWorkers(ctx, c)
		if failure != nil {
			return s.caRotationListingFailed(ctx, action, failure, "list the cluster's workers for the rotation")
		}
		in.Workers = workers
		if action, err = DecideCARotation(in); err != nil {
			return caRotationStep{outcome: Transient(fmt.Errorf("deciding the CA rotation with the workers: %w", err))}
		}
	}
	if action.NeedsPools {
		pools, failure := s.caRotationPools(ctx, c)
		if failure != nil {
			return s.caRotationListingFailed(ctx, action, failure, "count the workers left")
		}
		in.Pools = pools
		if action, err = DecideCARotation(in); err != nil {
			return caRotationStep{outcome: Transient(fmt.Errorf("deciding the CA rotation with the pools: %w", err))}
		}
	}
	if action.WarnUnmanaged {
		s.params.Recorder.Event(s.ControlPlane, corev1.EventTypeWarning, EventCARotationUnmanagedWorkers,
			fmt.Sprintf("IBM cluster %s has %s: %s; IBM refuses the CA rotate until their workers are replaced, which CAPIBM "+
				"does not do", c.ID, caUnmanagedNote, strings.Join(action.Unmanaged, ", ")))
	}
	if action.Completed {
		s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeNormal, EventCARotationCompleted,
			"IBM completed the CA rotation of cluster %s at %s", c.ID, bindingTime(action.Record.CompletionTime.Time))
	}
	switch {
	case action.CreateCA:
		return s.sendCARequest(ctx, c, action, kubernetesservice.OpCreateCA)
	case action.RotateCA:
		return s.sendCARequest(ctx, c, action, kubernetesservice.OpRotateCACertificate)
	}
	s.applyCARotation(action.Record, action.Condition)
	return caRotationStep{outcome: caWaitOutcome(action), recheckAt: action.RecheckAt}
}

// caRotationInput returns the CARotationInput of this reconcile without the pools, which cost calls: the spec, the
// record, the control plane update in flight after this reconcile's control plane version step, and the current
// condition.
//
// Parameters:
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) caRotationInput(c *kubernetesservice.Cluster) CARotationInput {
	cp := s.ControlPlane
	update, minor := versionUpdateInFlight(cp, c)
	return CARotationInput{
		RotateAfter:          cp.Spec.CertificateAuthority.RotateAfter.Time,
		Record:               cp.Status.CertificateAuthority.Rotation,
		Cluster:              c,
		VersionUpdateRequest: update,
		UpdateIsMinor:        minor,
		Current:              controlPlaneConditionCopy(cp, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition),
		Generation:           cp.Generation,
		Now:                  s.now().Time,
	}
}

// versionUpdateInFlight names a control plane update in flight for the WaitingForVersionUpdate message, "" when none,
// and reports whether it is known to be a minor update (CARotationInput.UpdateIsMinor): IBM shows one
// (IsVersionUpdatePending:
// a minor when IBM names a target on another minor, IsControlPlaneMinorUpdate; an update IBM shows without a target, or
// with one CAPIBM cannot read, is not known to be one), or the control plane's RollingOut is True, which it is from
// CAPIBM's own UpdateControlPlaneVersion request until IBM shows the update or VersionUpdatePendingGrace has passed
// (DecideControlPlaneAction row 10), and CAPIBM requests only minors. A request IBM refused or that failed sets
// RollingOut False and holds nothing. A patch IBM applies on its own (IsControlPlanePatchUpdate) is none, although
// DecideControlPlaneAction row 1 sets RollingOut True for it as well: IBM applies patches during a CA rotation and
// refuses only minor updates (Confirmed by the IKS API team, 2026-11-28), so nothing of the rotation waits for a patch.
// That holds also while spec.version asks for a newer minor that the version step does not request yet because of that
// patch: the minor is not in flight, so the rotation starts first and the minor follows once it has completed (a minor
// CAPIBM has already requested still goes first, so that a request IBM took is followed to its end). Holding the start
// for a minor in flight is CAPIBM's choice, not IBM's rule: observed on IBM Cloud 2026-11-29 (eu-de, IKS
// cx2.2x4/1.36.5_1537), IBM took a createCA while a minor update it had accepted was pending and ran both as one
// control plane operation of 41.5 minutes that ended on the new minor in ready_for_rotation. CAPIBM keeps one operation
// at a time, each with its own condition, and a minor CAPIBM requested that IBM does not show yet is never met by a
// rotation that started first, which IBM would refuse it for.
//
// Parameters:
//   - cp is the control plane after this reconcile's control plane version step.
//   - c is this reconcile's GetCluster answer.
func versionUpdateInFlight(cp *controlplanev1.IBMCloudManagedControlPlane, c *kubernetesservice.Cluster) (string, bool) {
	switch {
	case IsVersionUpdatePending(c) && IsControlPlanePatchUpdate(c):
		return "", false
	case IsVersionUpdatePending(c):
		target := c.TargetVersion
		if target == "" || target == c.ControlPlaneKubeVersion {
			return fmt.Sprintf("IBM is updating the control plane of cluster %s (masterState %s)", c.ID, cpToken(c.ControlPlaneState)),
				IsControlPlaneMinorUpdate(c)
		}
		return fmt.Sprintf("IBM is updating the control plane of cluster %s to %s", c.ID, target), IsControlPlaneMinorUpdate(c)
	case conditions.IsTrue(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition):
		return fmt.Sprintf("CAPIBM requested a control plane update of cluster %s that IBM does not show yet", c.ID), true
	default:
		return "", false
	}
}

// caListingFailure is a failed listing of caRotationWorkers or caRotationPools: the call of IBM's that failed, or an
// error of CAPIBM's own (the IBMCloudManagedMachinePool list, the IBM client).
type caListingFailure struct {
	// call is IBM's failed ListWorkers or ListWorkerPools; nil for an error of CAPIBM's own.
	call *controlPlaneCallError
	// err is CAPIBM's own error; nil when call is set.
	err error
}

// caRotationPools lists what DecideCARotation reads while IBM waits for the workers to be replaced: the
// IBMCloudManagedMachinePools of the Cluster (from the cache, by the cluster-name label) and IBM's pools (one
// ListWorkerPools call). It returns the failure when a listing failed (caRotationListingFailed handles it).
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) caRotationPools(ctx context.Context, c *kubernetesservice.Cluster) (CARotationPools, *caListingFailure) {
	managed := &infrav1.IBMCloudManagedMachinePoolList{}
	if err := s.params.Client.List(ctx, managed, client.InNamespace(s.Cluster.Namespace),
		client.MatchingLabels{clusterv1.ClusterNameLabel: s.Cluster.Name}); err != nil {
		return CARotationPools{}, &caListingFailure{err: fmt.Errorf("listing the IBMCloudManagedMachinePools of Cluster %s for the "+
			"CA rotation: %w", s.Cluster.Name, err)}
	}
	clients, err := s.ibm(ctx)
	if err != nil {
		return CARotationPools{}, &caListingFailure{err: err}
	}
	ibmPools, err := clients.kubernetes.ListWorkerPools(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return CARotationPools{}, &caListingFailure{call: &controlPlaneCallError{identity: clients.identity,
			op: kubernetesservice.OpListWorkerPools, action: fmt.Sprintf("listing the worker pools of IBM cluster %s for the "+
				"CA rotation", c.ID), err: err}}
	}
	pools := CARotationPools{Listed: true, IBM: ibmPools}
	for i := range managed.Items {
		pool := &managed.Items[i]
		pools.Managed = append(pools.Managed, CARotationPool{Name: pool.Name, PoolID: pool.Status.PoolID, Report: pool.Status.CARotation,
			Policy: pool.Spec.WorkerUpdates.Policy, RolloutAfter: pool.Spec.Rollout.After.Time})
	}
	return pools, nil
}

// caRotationWorkers lists the cluster's workers for the record of a rotation CAPIBM drives (one ListWorkers call,
// NeedsWorkers). The request carries the cluster's resource group (spec.resourceGroup.id of the IBMCloudManagedCluster)
// as X-Auth-Resource-Group, as IBM needs on every request that names a cluster, Confirmed by the IKS API team
// (2026-11-28). It returns the failure when the listing failed (caRotationListingFailed handles it).
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) caRotationWorkers(ctx context.Context, c *kubernetesservice.Cluster) (CARotationClusterWorkers, *caListingFailure) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return CARotationClusterWorkers{}, &caListingFailure{err: err}
	}
	workers, err := clients.kubernetes.ListWorkers(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return CARotationClusterWorkers{}, &caListingFailure{call: &controlPlaneCallError{identity: clients.identity,
			op: kubernetesservice.OpListWorkers, action: fmt.Sprintf("listing the workers of IBM cluster %s for the CA rotation",
				c.ID), err: err}}
	}
	if live := len(caRotationWorkerIDs(workers)); live > CARotationMaxListedWorkers {
		ctrl.LoggerFrom(ctx).Info("IBM listed more workers than the CA rotation record holds; the pools tell the workers IBM "+
			"created before the rotation's cutoff by their Nodes alone", "cluster", c.ID, "workers", live,
			"recorded", CARotationMaxListedWorkers)
	}
	return CARotationClusterWorkers{Listed: true, IBM: workers}, nil
}

// caRotationListingFailed writes what a NeedsWorkers or NeedsPools decision knows without its listing and returns how
// to go on after the listing failed. The record is always written (the pools read its step, and its cutoff, which a
// NeedsWorkers decision does not carry yet, decideReady). The condition
// is the decision's (CreatingCertificateAuthority or ReplacingWorkers): with a definitive answer of IBM (403, 400, 404),
// which a retry does not fix, the message names it (for a 403, the roles the identity needs); with any other failure
// (401, 429, 5xx, a lost answer, CAPIBM's own) it is written only when the condition still describes an earlier step,
// so that a passing failure does not replace the report of this step (an Effc1 answer, the workers left) for one
// poll. The outcome is caCallFailed's for IBM's answer (a 401 rebuilds the authenticator, a 429 waits for Retry-After,
// a definitive answer waits for the steady poll, anything else goes to controller-runtime's backoff) and Transient for
// an error of CAPIBM's own.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - action is the NeedsWorkers or NeedsPools decision.
//   - failure is the failed listing.
//   - what says what CAPIBM cannot do without the listing, for the message ("count the workers left").
func (s *ControlPlaneScope) caRotationListingFailed(ctx context.Context, action CARotationAction, failure *caListingFailure,
	what string) caRotationStep {
	cp := s.ControlPlane
	recorded := cp.Status.CertificateAuthority.Rotation
	sameStep := recorded.Step == action.Record.Step && recorded.StartTime.Equal(&action.Record.StartTime) &&
		recorded.ReplaceWorkersCreatedBefore.Equal(&action.Record.ReplaceWorkersCreatedBefore)
	condition := action.Condition
	definitive := failure.call != nil && controlPlaneCallDefinitive(kubernetesservice.Classify(failure.call.op, failure.call.err))
	if definitive {
		condition.Message += "; CAPIBM cannot " + what + ": " + s.caListingRefusal(failure.call)
	}
	if definitive || !sameStep {
		s.applyCARotation(action.Record, condition)
	} else {
		cp.Status.CertificateAuthority.Rotation = action.Record
	}
	if failure.call == nil {
		return caRotationStep{outcome: Transient(failure.err)}
	}
	return caRotationStep{outcome: s.caCallFailed(ctx, failure.call)}
}

// caListingRefusal says how IBM refused the pool listing of the CA rotation with a definitive answer: for a 403 the
// roles the identity needs (cpPermissionDeniedMessage), otherwise IBM's status and code; never IBM's incident ID, so a
// repeated refusal writes the same condition. callErr is the failed call.
func (s *ControlPlaneScope) caListingRefusal(callErr *controlPlaneCallError) string {
	reference := cpIBMCode(callErr.err)
	if kubernetesservice.Classify(callErr.op, callErr.err) == kubernetesservice.ClassPermissionDenied {
		resourceGroupID := ""
		if s.InfraCluster != nil {
			resourceGroupID = s.InfraCluster.Spec.ResourceGroup.ID
		}
		return cpPermissionDeniedMessage(callErr.identity.Description, callErr.action, cpIBMStatus(callErr.err), reference,
			resourceGroupID)
	}
	return fmt.Sprintf("IBM Cloud refused %s with HTTP %d%s; the controller log has IBM's description", callErr.action,
		cpIBMStatus(callErr.err), reference)
}

// sendCARequest sends the request a decision names: it writes the decision (the record carries the request time) in a
// direct status patch first, so that a request IBM may have received is on record and its grace or retry holds the
// next one, then sends op and reports IBM's answer (CARotationCallOutcome). When the write fails, nothing is sent and
// the record is put back in memory, so that the deferred patch does not record a request that was never made.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
//   - action is the CreateCA or RotateCA decision.
//   - op is kubernetesservice.OpCreateCA or OpRotateCACertificate.
func (s *ControlPlaneScope) sendCARequest(ctx context.Context, c *kubernetesservice.Cluster, action CARotationAction,
	op kubernetesservice.Operation) caRotationStep {
	cp := s.ControlPlane
	clients, err := s.ibm(ctx)
	if err != nil {
		return caRotationStep{outcome: Transient(err)}
	}
	previous := cp.Status.CertificateAuthority.Rotation
	s.applyCARotation(action.Record, action.Condition)
	if err := s.persist(ctx); err != nil {
		cp.Status.CertificateAuthority.Rotation = previous
		return caRotationStep{outcome: Transient(fmt.Errorf("recording the CA request %s for IBM cluster %s before sending it: %w",
			op, c.ID, err))}
	}
	ctrl.LoggerFrom(ctx).Info("Sending a CA rotation request", "operation", op, "cluster", c.ID,
		"rotateAfter", bindingTime(action.Record.RequestedAfter.Time))
	// The cluster's resource group goes out as X-Auth-Resource-Group: without it IBM answered createCA with 404 A0006 for a
	// cluster outside the account's default resource group (observed on IBM Cloud 2026-11-27); rotateCACert, never sent
	// without it, carries it too. s.ibm has checked that the InfraCluster is loaded, and its spec.resourceGroup.id is
	// required and immutable.
	resourceGroupID := s.InfraCluster.Spec.ResourceGroup.ID
	var callErr error
	event := EventCARotationCreateRequested
	if op == kubernetesservice.OpCreateCA {
		callErr = clients.kubernetes.CreateCA(ctx, c.ID, resourceGroupID)
	} else {
		event = EventCARotationRotateRequested
		callErr = clients.kubernetes.RotateCACertificate(ctx, c.ID, resourceGroupID)
	}
	result, err := CARotationCallOutcome(op, callErr, action, c.ID, clients.identity.Description, resourceGroupID)
	if err != nil {
		return caRotationStep{outcome: Transient(err)}
	}
	failure := &controlPlaneCallError{identity: clients.identity, op: op, action: fmt.Sprintf("sending %s for IBM cluster %s", op, c.ID),
		err: callErr}
	switch {
	case result.Accepted:
		s.params.Recorder.Eventf(cp, corev1.EventTypeNormal, event, "IBM took the request %s for cluster %s (%s)", op, c.ID,
			action.Condition.Message)
		return caRotationStep{outcome: NotDone(IntervalCARotation, action.Condition.Reason)}
	case result.Handled:
		logIBMRefusal(ctx, failure)
		conditions.Set(cp, result.Condition)
		step := caRotationStep{recheckAt: result.RecheckAt, outcome: NotDone(IntervalSteadyState, result.Condition.Reason)}
		if result.Terminal {
			step.outcome = Terminal(result.Condition.Reason, result.Condition.Message)
		}
		return step
	default:
		// The common handling picks the outcome; a refusal (a 401, a 429, another 4xx without a row) still replaces the
		// decision's condition, which would otherwise keep saying that IBM may show the step yet.
		if result.Condition.Type != "" {
			conditions.Set(cp, result.Condition)
		}
		return caRotationStep{outcome: s.caCallFailed(ctx, failure), recheckAt: result.RecheckAt}
	}
}

// applyCARotation writes a decision into the control plane: the record (omitted while it is the zero value) and the
// CertificateAuthorityUpToDate condition (util/conditions keeps its transition time and records the generation, which keptRefusal compares).
//
// Parameters:
//   - record is the record to write.
//   - condition is the condition to set.
func (s *ControlPlaneScope) applyCARotation(record controlplanev1.CertificateAuthorityRotation, condition metav1.Condition) {
	cp := s.ControlPlane
	cp.Status.CertificateAuthority.Rotation = record
	conditions.Set(cp, condition)
}

// caWaitOutcome returns the outcome of a decision that sends nothing: Done for a True condition (the flow's steady poll,
// and RecheckAt for a scheduled rotation), otherwise NotDone at the decision's poll.
//
// Parameters:
//   - action is DecideCARotation's answer.
func caWaitOutcome(action CARotationAction) Outcome {
	if action.Condition.Status == metav1.ConditionTrue {
		return Done()
	}
	poll := action.Poll
	if poll == "" {
		poll = IntervalSteadyState
	}
	return NotDone(poll, action.Condition.Reason)
}

// caCallFailed returns how to go on after an IBM call of the CA rotation step that CARotationCallOutcome leaves to the
// common handling, by its class: a 401 rebuilds only this identity's authenticator and retries at the steady interval;
// a 429 waits for the rate-limit backoff; a definitive answer to the pool listing (403, 400, 404) is logged and looked at
// again at the next poll; anything else (5xx, a lost answer, a 4xx without a row) goes to controller-runtime's backoff.
// The record holds the next request for its grace or retry whatever the class, so none of them resends a CA request
// early. It writes no condition: its callers do (sendCARequest the refusal CARotationCallOutcome names, or keeps the
// decision's; caRotationListingFailed the listing's).
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - callErr is the failed call.
func (s *ControlPlaneScope) caCallFailed(ctx context.Context, callErr *controlPlaneCallError) Outcome {
	reason := conditions.GetReason(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
	switch class := kubernetesservice.Classify(callErr.op, callErr.err); {
	case class == kubernetesservice.ClassUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(callErr.identity.Key)
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalSteadyState, reason)
	case class == kubernetesservice.ClassRateLimited:
		return RateLimited(kubernetesservice.RateLimitBackoff(callErr.err))
	case controlPlaneCallDefinitive(class):
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalSteadyState, reason)
	default:
		return Transient(callErr)
	}
}

// caRotationNextStep says what finishes a CA rotation IBM shows waiting in ready_for_rotation, for the KubeconfigReady
// note (CARotationWaiting) and the BlockedByCARotation message of a control plane update: the workers are replaced (by
// CAPIBM in Automatic pools, by spec.rollout.after in Manual ones) and CAPIBM rotates while
// spec.certificateAuthority.rotateAfter asks for this rotation (DecideCARotation's drives), at rotateAfter when it
// lies ahead; without the field, or for a rotation that began after the request was satisfied already, the owner sets
// the field to the rotation's start (caRotationUnrequestedHint). The owner never runs `ibmcloud ks cluster ca rotate`.
//
// Parameters:
//   - c: the cluster IBM reports in ready_for_rotation.
//   - rotateAfter: spec.certificateAuthority.rotateAfter; the zero time means unset.
//   - record: status.certificateAuthority.rotation, which tells whether CAPIBM drives the rotation already.
//   - now: the controller's clock reading.
func caRotationNextStep(c *kubernetesservice.Cluster, rotateAfter time.Time, record controlplanev1.CertificateAuthorityRotation,
	now time.Time) string {
	switch {
	case rotateAfter.IsZero():
		return caRotationUnrequestedHint(c)
	case rotateAfter.After(now):
		return fmt.Sprintf("once spec.certificateAuthority.rotateAfter (%s) has passed, %s, and CAPIBM rotates to the new CA",
			bindingTime(rotateAfter), caWorkersReplacedBy)
	}
	in := CARotationInput{RotateAfter: rotateAfter, Record: record, Cluster: c, Now: now}
	if drives, _, err := in.drives(in.currentRecord(), CARotationStatusReadyForRotation); err == nil && !drives {
		return caRotationUnrequestedHint(c)
	}
	return caWorkersReplacedBy + ", and then CAPIBM rotates to the new CA (spec.certificateAuthority.rotateAfter; " +
		"CertificateAuthorityUpToDate shows the progress)"
}

// caRotationUnrequestedHint says how to let CAPIBM finish a CA rotation IBM shows in create_in_progress or
// ready_for_rotation that spec.certificateAuthority.rotateAfter does not ask for (the field is not set, or the rotation
// began after the request was satisfied; started outside CAPIBM, for example with the CLI, or driven by CAPIBM until
// the field was removed): set rotateAfter to the start of its create step (IBM's actionTriggerDate in those steps), so
// that the rotation serves the request and CAPIBM finishes it without starting another. An earlier time is not offered:
// one at or before the cluster's creation or the start of the rotation before this one would be satisfied already and
// not ask for this rotation (DecideCARotation's drives). c is the cluster.
func caRotationUnrequestedHint(c *kubernetesservice.Cluster) string {
	start := strings.TrimSpace(c.CARotationTriggerDate)
	if parsed, err := ParseCARotationDate("actionTriggerDate", start); err == nil {
		start = bindingTime(parsed)
	}
	return fmt.Sprintf("set spec.certificateAuthority.rotateAfter to %s, when its create step began, to let CAPIBM finish it: "+
		"%s, and CAPIBM rotates to the new CA", start, caWorkersReplacedBy)
}
