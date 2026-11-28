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
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file decides the master minor update. The master minor is the user's: it is requested by raising
// spec.version by one. Master patches are IBM's: IBM applies them on its own schedule and CAPIBM only
// reports them, so no row here ever requests a patch. DecideMasterAction evaluates the guards of its rows and names at
// most one IBM call, UpdateMaster; MasterUpdateCallOutcome maps IBM's answer to it, with an UpdateMaster 403 meaning a
// missing role, not a version skip: CAPIBM requests only the master's next minor, so IBM's documented refusal to skip
// versions cannot be the cause. IBM shows nothing after it refuses a call, so the refusal outlives the reconcile that
// made the call only in the condition the caller wrote from that answer: DecideMasterAction reads it back
// (MasterVersionInput.CurrentUpToDate) and keeps it until the resend time, instead of reporting an update IBM never
// took. An update IBM took and that then failed is never requested again (Confirmed by the IKS API team, 2026-11-23:
// only IBM can repair it); the condition asks for an IBM support case. The
// inputs that may cost a call, the offered versions (VersionsCache) and the worker listing, are asked for only when a
// row needs them; the worker listing is therefore made only right before a request. (The caller reads the offered
// versions on every run anyway, for the newer minors in status; the VersionsCache asks IBM for them at most once an
// hour per identity and region.) Every version named in a condition comes from masterKubeVersion or targetVersion
// through ibmversion.Version.WithoutPending, so IBM's " (pending)" marker never reaches status. Two answers keep
// MasterVersionUpToDate from claiming more than CAPIBM knows: a masterKubeVersion that does not parse is Unknown, and
// masterInputFailure reports a call for an input that IBM refused after a raise of spec.version, where the
// condition of the old minor no longer holds. A newer minor that IBM offers never makes the master outdated: the True
// condition only names it (MasterVersionInput.Available, status.availableDistributionVersions), because the master runs
// what the spec asks for and only the user decides when to raise it.

// masterHeldRetry is how long after a request IBM held (MasterUpdateCallResult.Held) CAPIBM sends no other while its
// GetCluster does not show the state IBM held it for; a CAPIBM choice, the CA rotation poll (IntervalCARotation), so
// that a GetCluster older than IBM's state is looked at again within a minute, at most one request a minute is sent
// while IBM's answers disagree, and the request follows within a minute once the state has passed.
const masterHeldRetry = time.Minute

// masterEndOfSupportNotice is how long before IBM's versionEOS the MasterVersionUpToDate message mentions the end of
// support; a CAPIBM choice, not an IBM fact.
const masterEndOfSupportNotice = 45 * 24 * time.Hour

// masterPermissionDeniedReason is the MasterVersionUpToDate reason of an UpdateMaster 403: the credentials lack the
// Kubernetes Service role. A 403 to a call for an input of the decision (masterInputFailure) has it too; only the
// message tells them apart (masterUpdateDeniedPrefix).
const masterPermissionDeniedReason = controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDatePermissionDeniedReason

// masterMaxWorkerSkew returns how many minors IBM lets workers run behind the master: 2 for Kubernetes (IKS worker
// nodes may be up to two minors behind the master) and 1 for OpenShift (ROKS: one minor), so a master update to target
// is refused while a worker runs a minor below target - skew (BlockedByWorkerSkew). CAPIBM checks it before the call
// because the only way past IBM's check is force, which CAPIBM never sends. An unknown distribution gets the stricter
// 1.
//
// Parameters:
//   - d: spec.distribution.
func masterMaxWorkerSkew(d controlplanev1.Distribution) int {
	if d == controlplanev1.DistributionKubernetes {
		return 2
	}
	return 1
}

// MasterVersionInput is everything DecideMasterAction decides on.
type MasterVersionInput struct {
	// Distribution is spec.distribution. Required.
	Distribution controlplanev1.Distribution

	// DesiredVersion is spec.version, MAJOR.MINOR such as "1.37" or "4.22". Required.
	DesiredVersion string

	// Cluster is this reconcile's GetCluster answer: state, masterState, masterKubeVersion, targetVersion,
	// caCertRotationStatus and versionEOS are read. Required.
	Cluster *kubernetesservice.Cluster

	// MasterUpdate is status.masterUpdate, the latest update CAPIBM requested; the zero value when none.
	MasterUpdate controlplanev1.MasterUpdateRequest

	// CurrentUpToDate is the MasterVersionUpToDate condition the object carries now (util/conditions Get; nil when it
	// has none). It is the only record of IBM's terminal answer to UpdateMaster: IBM shows nothing after it refuses a
	// call, and status.masterUpdate only records that the call was sent. When it carries the Reason of a Terminal
	// MasterUpdateCallResult (PermissionDenied or VersionSkipNotAllowed), was written for Generation, and
	// status.masterUpdate is for the version spec.version asks for, DecideMasterAction keeps it instead of
	// reporting UpgradePending and then UpgradeFailed, which would send the operator after a failed IBM update instead
	// of the missing Kubernetes Service role.
	CurrentUpToDate *metav1.Condition

	// Generation is the object's metadata.generation. A refusal in CurrentUpToDate is kept only while its
	// observedGeneration (which util/conditions Set records) equals it: a version-skip refusal lasts until the spec
	// changes, and row 7 writes the same VersionSkipNotAllowed reason for a spec that may since have been changed back
	// to the next minor, which must not be taken for IBM's refusal.
	Generation int64

	// Offered are the versions IBM offers (ListVersions through the VersionsCache, cached per identity and region).
	// Read only when spec.version is the master's next minor and every guard before row 8 passed; nil
	// otherwise. When it is needed and nil, the decision is NeedsOfferedVersions.
	Offered *kubernetesservice.Versions

	// Workers are every worker of the cluster from one ListWorkers call, for the worker skew guard. Read only right
	// before a request; when they are needed and not listed, the decision is NeedsWorkers.
	Workers []kubernetesservice.Worker

	// WorkersListed is true when Workers holds the answer of a ListWorkers call (an empty list then means no workers).
	WorkersListed bool

	// Pools are the Cluster's IBMCloudManagedMachinePools, read together with Workers (from the management cluster's
	// cache, no IBM call), for the BlockedByWorkerSkew message: it names, per pool, how the skewed workers reach the
	// master's minor, because under the Manual policy only the owner's spec.rollout.after (or the Automatic policy)
	// replaces them. A worker of an IBM pool none of them manages is named with its IBM pool ID. Optional.
	Pools []MasterSkewPool

	// Available is status.availableDistributionVersions as this reconcile leaves it: the minors newer than the master's
	// that IBM offers for the distribution (newerOfferedMinors). The True MasterVersionUpToDate message names them, so
	// that an available update is visible while the condition stays True; nil or empty names nothing. Optional.
	Available []string

	// CARotateAfter is spec.certificateAuthority.rotateAfter (the zero time when unset); the BlockedByCARotation message
	// of row 4 says from it what finishes a rotation IBM waits on (caRotationNextStep). Optional.
	CARotateAfter time.Time

	// CARotation is status.certificateAuthority.rotation, the record of the CA rotation CAPIBM drives; with
	// CARotateAfter it tells whether CAPIBM drives the rotation IBM waits on (caRotationNextStep). Optional.
	CARotation controlplanev1.CertificateAuthorityRotation

	// Now is the caller's clock reading. Required.
	Now time.Time
}

// MasterSkewPool is one IBMCloudManagedMachinePool of the Cluster as the BlockedByWorkerSkew message names it.
type MasterSkewPool struct {
	// Name is the IBMCloudManagedMachinePool's name.
	Name string

	// PoolID is its status.poolID, the IBM pool it manages; "" while it has recorded none (a new pool, or right after
	// clusterctl move until it adopts its IBM pool again): no worker is then known to be its, and while any pool has none,
	// the BlockedByWorkerSkew message calls no IBM pool unmanaged (skewRemedy).
	PoolID string

	// Policy is its spec.workerUpdates.policy; "" means Manual, the API's documented default.
	Policy infrav1.WorkerUpdatePolicy
}

// MasterAction is DecideMasterAction's answer.
type MasterAction struct {
	// NeedsOfferedVersions is true when spec.version is the master's next minor, every guard before row 8
	// passed, and Offered is nil: the caller sets Offered from the VersionsCache and decides again. No other field is
	// set then.
	NeedsOfferedVersions bool

	// NeedsWorkers is true when the decision would request the update and WorkersListed is false: the caller lists the
	// workers (one ListWorkers call), sets Workers and WorkersListed, and decides again. No other field is set then. It
	// is never set for a minor IBM does not offer, or for a request that waits out its grace or refusal, or failed, so
	// those reconciles make no ListWorkers call.
	NeedsWorkers bool

	// RequestUpdate is true when the caller requests the update: first a direct status patch of status.masterUpdate to
	// MasterUpdate, which must succeed, then UpdateMaster(clusterID, UpdateVersion) without force, and
	// MasterUpdateCallOutcome on its answer (row 12 of DecideMasterAction).
	RequestUpdate bool

	// UpdateVersion is the version UpdateMaster sends, MasterUpdateVersion(distribution, desired minor), for example
	// "1.37" or "4.22_openshift" (the minor-only form IBM intends, confirmed by the IKS API team); set with
	// RequestUpdate.
	UpdateVersion string

	// MasterUpdate is the status.masterUpdate to write before the call: this version, now, and the attempts for this
	// version plus one; set with RequestUpdate.
	MasterUpdate controlplanev1.MasterUpdateRequest

	// ClearMasterUpdate is true when status.masterUpdate is removed: the master reached its minor (row 2 of
	// DecideMasterAction), or it records a request IBM refused and took nothing for (a Held answer, heldRefusal) and the
	// decision no longer keeps that refusal, because IBM's state now shows the hold or something else decides.
	ClearMasterUpdate bool

	// UpdatePending is true while IBM shows a master update (IsMasterUpdatePending), a requested minor or a patch IBM
	// applies on its own: the caller polls at masterUpdatePoll and makes no call.
	UpdatePending bool

	// UpToDate is the MasterVersionUpToDate condition (type, status, reason, message; the caller sets it with
	// util/conditions, which keeps the transition time). It is Unknown with the reason UnparsableMasterVersion when IBM's
	// masterKubeVersion does not parse; no other field is set then.
	UpToDate metav1.Condition

	// RollingOut is the RollingOut contract condition. Its Type is empty, and the caller leaves the condition as it is,
	// when the decision does not know whether a master update is in progress (an unparsable masterKubeVersion).
	RollingOut metav1.Condition

	// RecheckAt is when the decision may change without any watched change: the end of MasterUpdatePendingGrace
	// (UpgradePending), the resend time of a kept PermissionDenied refusal or of a canceled update (UpgradeCanceled), or
	// the end of masterHeldRetry after a Held answer. The zero time means the caller's own interval.
	RecheckAt time.Time

	// AcceptedTime is set when IBM shows the update of status.masterUpdate pending, with a target on the requested minor
	// (requestInFlight), while the record has no acceptedTime yet (row 1): the caller writes it to
	// status.masterUpdate.acceptedTime, so that a master that later falls back to the old minor counts as a failed update
	// even when the answer to the request itself was lost. The zero time otherwise.
	AcceptedTime metav1.Time
}

// masterVersions holds the parsed versions of a MasterVersionInput.
type masterVersions struct {
	// desired is the minor of spec.version.
	desired ibmversion.Minor
	// master is IBM's masterKubeVersion without the " (pending)" marker, the form every message uses, so the marker
	// never reaches status.
	master ibmversion.Version
	// marked is true when masterKubeVersion carried the " (pending)" marker.
	marked bool
	// observed is the master's minor, parsed from masterKubeVersion.
	observed ibmversion.Minor
	// masterParsed is true when masterKubeVersion parsed; master, marked and observed are meaningful only then.
	masterParsed bool
	// requested is the minor of status.masterUpdate.version; meaningful only when requestedOK.
	requested ibmversion.Minor
	// requestedOK is true when status.masterUpdate names a version.
	requestedOK bool
}

// DecideMasterAction decides the master minor update by the rows below, in this order (the code and its tests cite the
// row numbers; the failure rows, the refusal row and row 9 are out of numeric order on purpose, see below):
//
//   - IBM's masterKubeVersion does not parse (every form IBM was seen to report parses, the pending
//     "<actual> --> <desired> (pending)" included, but a form the parser does not know is still possible): CAPIBM
//     cannot tell which minor the master runs, so MasterVersionUpToDate is Unknown with the reason
//     UnparsableMasterVersion and the version IBM reported, nothing is requested, and RollingOut is left as it is. A
//     True of an earlier reconcile would claim a minor CAPIBM no longer knows.
//   - Row F. IBM reports a failed master update (IsMasterUpdateFailed) and the master is not on spec.version:
//     UpgradeFailed, terminal: only IBM can repair it, so the message asks for an IBM support case and nothing is
//     requested while IBM reports it. It comes before row 1 because IBM may keep showing the update as pending after it
//     failed. On spec.version a reported failure (of a patch IBM applied, for example) cannot concern an update of
//     CAPIBM's, so row 3 decides and its True message names the failure: the condition means "observed minor =
//     spec.version", and no request is made on spec.version anyway.
//   - Row C. IBM reports a canceled master update (IsMasterUpdateCanceled) and the master is not on spec.version:
//     UpgradeCanceled, naming what the user must fix (admission webhooks; on OpenShift also ClusterOperators with
//     Upgradeable=False) and when CAPIBM sends the update again, MasterUpdateResendAfter after the canceled request. It
//     does not hold a request sent less than MasterUpdatePendingGrace ago (row 10 reports it), and once the resend time
//     has passed the rows below request the update again. Without a request of CAPIBM's for this version on record
//     (IBM canceled an update of its own) the rows below request it at once.
//   - Row 1. IBM shows an update (IsMasterUpdatePending: " (pending)", state updating, masterState updating outside a
//     CA rotation step (IsMasterRefreshingForCA; row 4 decides then), or targetVersion above the master, including a patch IBM applies on its own) and reports no failed or canceled update (rows F and
//     C; IBM may keep its pending markers after either, and neither runs): wait, RollingOut=True
//     MasterUpdateInProgress naming the target. The update is the one status.masterUpdate records only when IBM's
//     target (the <desired> of "<actual> --> <desired> (pending)", else targetVersion) is on the requested minor; when
//     the record has no acceptedTime yet, the decision then sets AcceptedTime: IBM took the request. Any other update
//     (an IBM patch of the old minor, or masterState updating without a target on the requested minor) records nothing,
//     since row 11 would take its end for a failure of CAPIBM's request, and a refusal of that request that
//     CurrentUpToDate holds is kept.
//   - Row 2. status.masterUpdate names a minor the master reached, or another minor than spec.version while the master
//     runs spec.version (the spec was set back after a failed update): clear it, continue.
//   - Row 3. The master runs the minor of spec.version: UpToDate, whatever patch IBM runs, mentioning an
//     end of support within 45 days, for state unsupported that IBM no longer supports the minor, and a failure IBM
//     reports (IsMasterUpdateFailed) with the IBM support case it needs. This row is
//     checked before the guards below because they only block an update, and UpToDate means "observed minor =
//     spec.version"; a CA rotation or a cluster state must not make an up-to-date master look outdated.
//   - Row 4. A CA rotation before rotation_complete, or a CA rotation status CAPIBM does not know
//     (CARotationBlocksMasterUpdate, fail safe): BlockedByCARotation, with a message for the step IBM reports
//     (caRotationBlockMessage); for ready_for_rotation it names what finishes the rotation (CAPIBM, while
//     spec.certificateAuthority.rotateAfter asks for it).
//   - Row 5. A state in MasterUpdateBlockedStates, or a masterState IBM takes no update in (MasterAcceptsUpdate): in
//     practice a master IBM still deploys; a master IBM refreshes (refused with 400 Ef9cc) is decided earlier, by row 4
//     during a CA rotation step and by row 1 otherwise: BlockedByClusterState. IBM's master
//     health never blocks (Confirmed by the IKS API team, 2026-11-23: it does not mean that the master is unusable).
//     unsupported, scaled_down and update_canceled are not blocked: IBM accepts an update in all three.
//   - Row 6. spec.version below the master's minor: DowngradeNotAllowed (IBM cannot roll back).
//   - Row 7. More than one minor above: VersionSkipNotAllowed.
//   - Row 8. The next minor, not offered by IBM: VersionNotAvailable.
//   - Held. status.masterUpdate is for this version and CurrentUpToDate holds IBM's Held answer to it (heldRefusal: a
//     CA rotation in progress, 409 E27fd, or a master that is not deployed, 400 Ef9cc), while this GetCluster does not
//     show that state: keep it, no call, until masterHeldRetry after the request; then request again as the same
//     attempt, because IBM took nothing. The record of a Held answer lives only as long as its condition: every other
//     decision drops it (MasterAction.ClearMasterUpdate), so the grace and failure rows (10 and 11) never hold a
//     request IBM never took.
//   - Refusal. status.masterUpdate is for this version and CurrentUpToDate holds IBM's terminal answer to it, written
//     for this generation: keep it, no call; a PermissionDenied until MasterUpdateResendAfter after the refused
//     request, a version-skip refusal until the spec changes.
//   - Row 10. Requested, or taken by IBM, less than MasterUpdatePendingGrace ago: UpgradePending, no call.
//   - Row 11. IBM took the request (status.masterUpdate.acceptedTime), nothing is pending and the master is still on
//     the old minor: the update failed at IBM, which returns such a master to its previous version. UpgradeFailed,
//     terminal, no call ever again for this version (Confirmed by the IKS API team, 2026-11-23: a failed update cannot
//     be fixed without IBM, do not retry). The message says how to request it again once IBM has repaired the master:
//     set spec.version back to the master's minor (row 2 clears the record), then raise it again.
//   - Row 9. A worker more than masterMaxWorkerSkew minors below the target: BlockedByWorkerSkew (never force). The
//     message names, pool by pool, how the skewed workers reach the master's minor (skewRemedy): under the Manual
//     policy, which holds minors, only through the owner's spec.rollout.after or the Automatic policy.
//   - Row 12. Otherwise: request the update (RequestUpdate). After the rows above, a request on record that gets here
//     is one IBM never took (the call failed in transit, or its answer was lost and IBM shows nothing), one whose
//     refusal or cancellation reached its resend time, or one for another version.
//
// Row 9 comes after the rows that hold a request (refusal, 10, 11) because it needs a ListWorkers call and protects
// only a request: those rows send nothing, and row 9 is evaluated again before every request, so the order changes no
// call, only that a hold is reported instead of a skew that appeared after the request, and a reconcile that holds a
// request makes no ListWorkers call.
//
// Parameters:
//   - in: the observation; see MasterVersionInput.
//
// It returns an error naming the field when in is invalid: a missing input, or a spec.version or
// status.masterUpdate.version that does not parse; no IBM call is then made.
func DecideMasterAction(in MasterVersionInput) (MasterAction, error) {
	v, err := in.parse()
	if err != nil {
		return MasterAction{}, err
	}
	_, held := in.heldRefusal()
	if !v.masterParsed {
		return MasterAction{UpToDate: in.unparsableMasterCondition(v), ClearMasterUpdate: held}, nil
	}
	failure, failed := IsMasterUpdateFailed(in.Cluster)
	if failed && v.desired != v.observed {
		return in.decideFailed(v, failure, held), nil
	}
	if canceled, ok := in.decideCanceled(v, held); ok {
		return canceled, nil
	}
	// A failed or canceled update is not in progress, whatever pending markers IBM keeps after it (IBM shows them while
	// its desired version differs from the running one, and nothing says that a failure or a cancellation clears it):
	// row 1 would wait for it forever, and a canceled update would never be sent again.
	_, canceled := IsMasterUpdateCanceled(in.Cluster)
	if !failed && !canceled && IsMasterUpdatePending(in.Cluster) {
		return in.decidePending(v, held), nil
	}
	action := MasterAction{
		// A Held record is dropped unless the decision keeps its refusal (holdRequest) or replaces it (row 12).
		ClearMasterUpdate: v.requestedOK && (v.requested.Compare(v.observed) <= 0 || v.desired == v.observed) || held,
		RollingOut:        masterRollingOut(false, ""),
	}
	if v.desired == v.observed {
		action.UpToDate = in.upToDateCondition(v)
		return action, nil
	}
	target := v.desired.String()
	switch {
	case CARotationBlocksMasterUpdate(in.Cluster.CARotationStatus):
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByCARotationReason,
			caRotationBlockMessage(in.Cluster, target, in.CARotateAfter, in.CARotation, in.Now))
		return action, nil
	case slices.Contains(MasterUpdateBlockedStates(), in.Cluster.State):
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByClusterStateReason,
			fmt.Sprintf("IBM cluster state %s does not allow a master update; the update to %s waits", in.Cluster.State, target))
		return action, nil
	case !MasterAcceptsUpdate(in.Cluster):
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByClusterStateReason,
			fmt.Sprintf("IBM reports masterState %s for cluster %s; IBM takes no master update while it refreshes or deploys "+
				"the master, so the update to %s waits", in.Cluster.MasterState, in.Cluster.ID, target))
		return action, nil
	}
	if condition, ok := in.specProblem(v); ok {
		// Rows 6 and 7: the spec asks for something IBM cannot do.
		action.UpToDate = condition
		return action, nil
	}
	return in.decideUpdate(v, action), nil
}

// decideFailed decides row F: IBM reports a failed master update while the master is not on spec.version. Only IBM
// can repair it (Confirmed by the IKS API team, 2026-11-23), so the condition asks for a support case, nothing is
// requested, and status.masterUpdate is kept as the record of what CAPIBM asked for, unless it records a request IBM
// held (a Held answer: IBM took nothing, so the failure is not of that request, and the record is dropped as by every
// row but the Held row). It names the update CAPIBM requested for spec.version when IBM took one; otherwise a master
// update, or a deployment of the master for masterState deploy_failed, which IBM reports for any master deployment.
//
// Parameters:
//   - v: the parsed versions.
//   - failure: the field and value that report the failure (IsMasterUpdateFailed), for example "cluster state
//     update_failed".
//   - held: heldRefusal holds: status.masterUpdate records a request IBM held and took nothing for.
func (in MasterVersionInput) decideFailed(v masterVersions, failure string, held bool) MasterAction {
	update := "a master update"
	switch {
	case v.requestedOK && v.requested == v.desired && !held:
		update = "the master update to " + v.requested.String()
	case strings.HasSuffix(strings.ToLower(failure), "deploy_failed"):
		update = "a deployment of the master"
	}
	id := in.Cluster.ID
	return MasterAction{
		RollingOut:        masterRollingOut(false, ""),
		ClearMasterUpdate: held,
		UpToDate: masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradeFailedReason,
			fmt.Sprintf("IBM reports that %s of IBM cluster %s failed (%s); the master runs %s. Only IBM can repair "+
				"it: IBM is notified, and if it persists for more than a day, open an IBM support case for cluster %s. "+
				"CAPIBM requests no master update while IBM reports the failure", update, id, failure, v.master, id)),
	}
}

// decideCanceled decides row C: IBM canceled a master update and the master is not on spec.version. ok is false, and
// the rows after it decide, when IBM reports no cancellation, the master runs spec.version, spec.version is one IBM
// cannot reach (rows 6 and 7 report that), no request of CAPIBM's for spec.version is on record (the request rows
// then send one) or the one on record is a request IBM held and took nothing for (a Held answer: the request rows hold
// it for masterHeldRetry and then send it again), the request on record was sent less than MasterUpdatePendingGrace
// ago (IBM may not have left the canceled state yet), or its resend time has passed (the request rows send it again).
//
// Parameters:
//   - v: the parsed versions.
//   - held: heldRefusal holds: status.masterUpdate records a request IBM held and took nothing for.
func (in MasterVersionInput) decideCanceled(v masterVersions, held bool) (MasterAction, bool) {
	where, canceled := IsMasterUpdateCanceled(in.Cluster)
	if !canceled || held || v.desired == v.observed || in.MasterUpdate.Version != MasterUpdateVersion(in.Distribution, v.desired) {
		return MasterAction{}, false
	}
	if _, problem := in.specProblem(v); problem {
		return MasterAction{}, false
	}
	requested := in.MasterUpdate.LastRequestTime.Time
	resend := requested.Add(MasterUpdateResendAfter)
	if in.Now.Before(requested.Add(MasterUpdatePendingGrace)) || !in.Now.Before(resend) {
		return MasterAction{}, false
	}
	blockers := "admission webhooks of the cluster that fail or time out"
	if in.Distribution == controlplanev1.DistributionOpenShift {
		blockers += ", or ClusterOperators with Upgradeable=False (oc get clusteroperators)"
	}
	return MasterAction{
		RollingOut: masterRollingOut(false, ""),
		RecheckAt:  resend,
		UpToDate: masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradeCanceledReason,
			fmt.Sprintf("IBM canceled the master update to %s of IBM cluster %s (%s), because the cluster was not healthy "+
				"enough for it; the master still runs %s. Fix what blocks the update first: %s. CAPIBM requests the update "+
				"again at %s", v.desired, in.Cluster.ID, where, v.master, blockers, bindingTime(resend))),
	}, true
}

// parse validates in and parses its versions. CAPIBM's own inputs (spec.version, status.masterUpdate) are
// validated first and fail with an error. IBM's masterKubeVersion is parsed last: when it does not parse, the result
// has masterParsed false and no error, because that is IBM's answer, which DecideMasterAction reports as a condition.
func (in MasterVersionInput) parse() (masterVersions, error) {
	switch {
	case bindingClusterType(in.Distribution) == "":
		return masterVersions{}, fmt.Errorf("MasterVersionInput.Distribution is %q; want %q or %q", in.Distribution,
			controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift)
	case in.Cluster == nil:
		return masterVersions{}, errors.New("MasterVersionInput.Cluster is nil; pass this reconcile's GetCluster answer")
	case in.Now.IsZero():
		return masterVersions{}, errors.New("MasterVersionInput.Now is not set; pass the controller clock's current time")
	case in.CurrentUpToDate != nil &&
		in.CurrentUpToDate.Type != controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateCondition:
		return masterVersions{}, fmt.Errorf("MasterVersionInput.CurrentUpToDate is a %q condition; pass the object's %s "+
			"condition, or nil when it has none", in.CurrentUpToDate.Type,
			controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateCondition)
	}
	desired, err := ibmversion.ParseMinor(in.DesiredVersion)
	if err != nil {
		return masterVersions{}, fmt.Errorf("MasterVersionInput.DesiredVersion (spec.version): %w", err)
	}
	v := masterVersions{desired: desired}
	if in.MasterUpdate.Version != "" {
		requested, err := ibmversion.Parse(in.MasterUpdate.Version)
		if err != nil {
			return masterVersions{}, fmt.Errorf("MasterVersionInput.MasterUpdate.Version (status.masterUpdate.version): %w", err)
		}
		v.requested, v.requestedOK = requested.MinorVersion(), true
	}
	if master, err := ibmversion.Parse(in.Cluster.MasterKubeVersion); err == nil {
		v.master, v.marked, v.observed, v.masterParsed = master.WithoutPending(), master.Pending, master.MinorVersion(), true
	}
	return v, nil
}

// unparsableMasterCondition returns MasterVersionUpToDate=Unknown for a masterKubeVersion that does not parse. The
// message quotes IBM's value, which stays the same while IBM reports it, so a repeated reconcile writes the same
// condition and no status; the parse error itself is left out, since it only restates the value.
//
// Parameters:
//   - v: the parsed versions; masterParsed is false.
func (in MasterVersionInput) unparsableMasterCondition(v masterVersions) metav1.Condition {
	return metav1.Condition{
		Type:   controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateCondition,
		Status: metav1.ConditionUnknown,
		Reason: controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUnparsableMasterVersionReason,
		Message: fmt.Sprintf("IBM reports master version %q for IBM cluster %s, which CAPIBM cannot parse, so it cannot tell "+
			"whether the master runs spec.version %s; CAPIBM requests no master update until IBM reports a "+
			"version it can parse", in.Cluster.MasterKubeVersion, in.Cluster.ID, v.desired),
	}
}

// upToDateCondition returns MasterVersionUpToDate=True for a master on the minor of spec.version (row 3).
//
// Parameters:
//   - v: the parsed versions.
func (in MasterVersionInput) upToDateCondition(v masterVersions) metav1.Condition {
	return metav1.Condition{
		Type:    controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateCondition,
		Status:  metav1.ConditionTrue,
		Reason:  controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateReason,
		Message: in.upToDateMessage(v),
	}
}

// specProblem returns the MasterVersionUpToDate condition of a spec.version IBM cannot reach (rows 6 and
// 7): DowngradeNotAllowed below the master's minor, VersionSkipNotAllowed more than one minor above it. ok is false
// for the master's minor and its next minor.
//
// TODO: the skip rule (row 7) and its message assume that the master's next version is its next minor. After
// OpenShift 4.22 a master can move to 4.23 or to 5.0; once IBM's per-cluster upgrade-path endpoint is stable, accept
// every version it lists for the cluster and name those in the message (see the TODO on ibmversion.Minor.Next).
//
// Parameters:
//   - v: the parsed versions.
func (in MasterVersionInput) specProblem(v masterVersions) (metav1.Condition, bool) {
	switch {
	case v.desired == v.observed:
		return metav1.Condition{}, false
	case v.desired.Compare(v.observed) < 0:
		return masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateDowngradeNotAllowedReason,
			fmt.Sprintf("spec.version %s is below the master's minor %s (IBM version %s); IBM cannot roll a "+
				"master back, so set spec.version to %s", v.desired, v.observed, v.master, v.observed)), true
	case v.desired != v.observed.Next():
		return masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionSkipNotAllowedReason,
			fmt.Sprintf("spec.version %s is more than one minor above the master's minor %s; IBM updates a "+
				"master one minor at a time, so set spec.version to %s first", v.desired, v.observed,
				v.observed.Next())), true
	default:
		return metav1.Condition{}, false
	}
}

// upToDateMessage is the message of MasterVersionUpToDate=True: the IBM version the master runs, and, when they apply,
// a failure IBM reports (failureNote), that IBM no longer supports the minor (state unsupported) or ends its support
// within 45 days (supportNote), and the newer minors IBM offers (availableNote).
//
// Parameters:
//   - v: the parsed versions.
func (in MasterVersionInput) upToDateMessage(v masterVersions) string {
	return fmt.Sprintf("the master runs %s, minor %s as spec.version asks; IBM applies master patches itself",
		v.master, v.observed) + in.failureNote() + in.supportNote(v) + availableNote(in.Available)
}

// failureNote returns the part of the True MasterVersionUpToDate message about a failed master update or deployment
// that IBM reports while the master runs spec.version (IsMasterUpdateFailed; a failed patch IBM applied, for example),
// or "" when IBM reports none. The condition stays True, because the master runs the minor the spec asks for and CAPIBM
// requests nothing then; the note says that only IBM can repair it and when to open a support case, as row F does.
func (in MasterVersionInput) failureNote() string {
	failure, failed := IsMasterUpdateFailed(in.Cluster)
	if !failed {
		return ""
	}
	return fmt.Sprintf("; IBM reports a failed master update or deployment (%s), which only IBM can repair: IBM is "+
		"notified, and if it persists for more than a day, open an IBM support case for cluster %s", failure, in.Cluster.ID)
}

// supportNote returns the part of the True MasterVersionUpToDate message about the end of IBM's support of the master's
// minor: that IBM no longer supports it (state unsupported), or the end of support when it is less than 45 days away
// or cannot be parsed; "" otherwise.
//
// TODO: both notes name the master's next minor as the version to update to. After OpenShift 4.22 a master can move to
// 4.23 or to 5.0; once IBM's per-cluster upgrade-path endpoint is stable, name the versions it lists for the cluster
// (see the TODO on ibmversion.Minor.Next).
//
// Parameters:
//   - v: the parsed versions.
func (in MasterVersionInput) supportNote(v masterVersions) string {
	if in.Cluster.State == clusterStateUnsupported {
		return fmt.Sprintf("; IBM no longer supports %s: upgrade one minor at a time, starting with "+
			"spec.version %s", v.observed, v.observed.Next())
	}
	eos := in.Cluster.VersionEOS
	if eos == "" {
		return ""
	}
	end, err := ParseCreatedDate(eos)
	switch {
	case err != nil:
		return fmt.Sprintf("; IBM reports the end of support of %s as %s", v.observed, eos)
	case end.Before(in.Now.Add(masterEndOfSupportNotice)):
		return fmt.Sprintf("; IBM ends support for %s on %s, so plan the update to %s", v.observed,
			end.UTC().Format(time.DateOnly), v.observed.Next())
	default:
		return ""
	}
}

// availableNote returns the part of the True MasterVersionUpToDate message that names the newer minors IBM offers
// (status.availableDistributionVersions), or "" when there are none. It only informs: the condition stays True because
// the master runs the minor the spec asks for, and the master changes only when the user raises
// spec.version.
//
// Parameters:
//   - available: the newer minors, MAJOR.MINOR in ascending order (MasterVersionInput.Available).
func availableNote(available []string) string {
	if len(available) == 0 {
		return ""
	}
	return fmt.Sprintf("; update available: IBM offers %s; raise spec.version to update",
		strings.Join(available, ", "))
}

// maxAvailableDistributionVersions is the MaxItems bound of status.availableDistributionVersions. IBM offers about
// five minors per distribution, so the bound is never reached in practice; should it be, the nearest minors are kept,
// because an upgrade starts with them.
const maxAvailableDistributionVersions = 16

// maxAvailableDistributionVersionLength is the items MaxLength bound of status.availableDistributionVersions. A minor
// whose MAJOR.MINOR is longer is left out, because the API server would refuse the whole status write for it.
const maxAvailableDistributionVersionLength = 8

// newerOfferedMinors returns the minors that IBM offers for distribution d above the master's minor, MAJOR.MINOR in
// ascending order and each once, for status.availableDistributionVersions. Only the list of the master's distribution
// counts (Kubernetes minors for IKS, OpenShift minors for ROKS), and a minor is newer when Minor.Compare puts it above
// the master's, so a new major counts too. It is pure.
//
// TODO: the list is every newer minor of IBM's /versions list, which is what IBM offers for new clusters. Once IBM's
// per-cluster upgrade-path endpoint is stable, list the versions it offers this cluster instead (after OpenShift 4.22
// both 4.23 and 5.0), and also report a master patch that IBM offers but has not applied (see the TODO on
// ibmversion.Minor.Next).
//
// Parameters:
//   - d: spec.distribution.
//   - master: the master's minor.
//   - offered: IBM's offered versions; nil gives nil.
func newerOfferedMinors(d controlplanev1.Distribution, master ibmversion.Minor, offered *kubernetesservice.Versions) []string {
	if offered == nil {
		return nil
	}
	in := MasterVersionInput{Distribution: d, Offered: offered}
	var newer []ibmversion.Minor
	for _, version := range in.offeredVersions() {
		if minor := (ibmversion.Minor{Major: version.Major, Minor: version.Minor}); minor.Compare(master) > 0 {
			newer = append(newer, minor)
		}
	}
	return availableMinorNames(newer)
}

// keptNewerMinors returns the entries of an earlier status.availableDistributionVersions that are still above the
// master's minor, in the same form as newerOfferedMinors. It is the list a reconcile keeps when IBM cannot be asked: the
// last answer, without the minors the master has reached since, which are no longer an update. An entry that does not
// parse is dropped; only CAPIBM writes the field. It is pure.
//
// Parameters:
//   - kept: status.availableDistributionVersions as the reconcile read it.
//   - master: the master's minor.
func keptNewerMinors(kept []string, master ibmversion.Minor) []string {
	var newer []ibmversion.Minor
	for _, entry := range kept {
		if minor, err := ibmversion.ParseMinor(entry); err == nil && minor.Compare(master) > 0 {
			newer = append(newer, minor)
		}
	}
	return availableMinorNames(newer)
}

// availableMinorNames sorts minors in ascending order, drops duplicates and names that the API bounds would refuse
// (maxAvailableDistributionVersionLength), and returns at most maxAvailableDistributionVersions of them, the lowest
// first, as MAJOR.MINOR; nil when none is left.
//
// Parameters:
//   - minors: the minors to name; the slice is sorted in place.
func availableMinorNames(minors []ibmversion.Minor) []string {
	slices.SortFunc(minors, ibmversion.Minor.Compare)
	var names []string
	for _, minor := range slices.Compact(minors) {
		name := minor.String()
		if len(name) > maxAvailableDistributionVersionLength {
			continue
		}
		names = append(names, name)
		if len(names) == maxAvailableDistributionVersions {
			break
		}
	}
	return names
}

// decidePending decides row 1: IBM shows a master update, so CAPIBM waits and reports it.
//
// Parameters:
//   - v: the parsed versions.
//   - held: heldRefusal holds: status.masterUpdate records a request IBM held and took nothing for.
func (in MasterVersionInput) decidePending(v masterVersions, held bool) MasterAction {
	// requestInFlight already requires IBM's target on the requested minor, so for a Held record (IBM took nothing of
	// the request) an update it counts was requested by someone else; row 2 removes the record once the master
	// reaches it, and recording its acceptance is right (IBM runs that minor's update).
	inFlight := in.requestInFlight(v)
	// Any other Held record is dropped, so that the grace and failure rows never hold a request IBM never took.
	action := MasterAction{UpdatePending: true, RollingOut: masterRollingOut(true, in.pendingMessage(v, inFlight)),
		ClearMasterUpdate: held && !inFlight}
	if inFlight && in.MasterUpdate.AcceptedTime.IsZero() {
		// IBM shows the update CAPIBM requested, so IBM took the request; recorded for row 11 even when the answer to the
		// request itself was lost.
		action.AcceptedTime = metav1.NewTime(in.Now)
	}
	rolling := action.RollingOut.Message
	problem, isProblem := in.specProblem(v)
	refusal, refused := in.refusal()
	switch {
	case inFlight:
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradePendingReason, rolling)
	case v.desired == v.observed:
		action.UpToDate = in.upToDateCondition(v)
	case isProblem:
		action.UpToDate = problem
	case refused && in.MasterUpdate.Version == MasterUpdateVersion(in.Distribution, v.desired):
		// IBM refused CAPIBM's request and now runs another update (an IBM patch): the refusal still says what the user
		// must fix, and the refusal row reads it back once IBM has finished, so it is kept rather than overwritten.
		action.UpToDate = masterCondition(refusal.Reason, refusal.Message)
	default:
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradePendingReason,
			fmt.Sprintf("%s; the update to %s waits until IBM finishes it", rolling, v.desired))
	}
	return action
}

// requestInFlight reports whether the master update IBM shows (row 1) is the one status.masterUpdate records for
// spec.version: IBM's target (pendingTarget) is on the requested minor, and the master is below that minor, or already
// names it with the " (pending)" marker. Only then does row 1 record that IBM took the request (AcceptedTime), so an
// update IBM runs for another reason, such as a patch of the old minor, or masterState updating with no target on the
// requested minor, is never taken for it: when such an update ended, row 11 would report CAPIBM's request as failed at
// IBM, a terminal condition only IBM support or a spec change clears, for a request IBM may never have received.
//
// Parameters:
//   - v: the parsed versions.
func (in MasterVersionInput) requestInFlight(v masterVersions) bool {
	if !v.requestedOK || v.requested != v.desired {
		return false
	}
	if v.requested.Compare(v.observed) <= 0 && (v.requested != v.observed || !v.marked) {
		return false
	}
	target, ok := in.pendingTarget()
	return ok && target.MinorVersion() == v.requested
}

// pendingTarget returns the version IBM shows the master moving to: the <desired> of the masterKubeVersion form
// "<actual> --> <desired> (pending)" (observed on IBM Cloud for an update requested with updateMaster), else
// targetVersion when it parses. ok is false when neither names a version.
func (in MasterVersionInput) pendingTarget() (ibmversion.Version, bool) {
	if master, err := ibmversion.Parse(in.Cluster.MasterKubeVersion); err == nil {
		if target, ok := master.PendingTarget(); ok {
			return target, true
		}
	}
	if target, err := ibmversion.Parse(in.Cluster.TargetVersion); err == nil {
		return target, true
	}
	return ibmversion.Version{}, false
}

// pendingMessage names the master update IBM shows (row 1: the message names the target, pendingTarget; for an IBM
// patch it says "IBM is applying master patch <target>"; without a newer target, the marker or the field that reports
// "updating"). Every version in it is without the " (pending)" marker.
//
// Parameters:
//   - v: the parsed versions.
//   - inFlight: whether the update is the minor CAPIBM requested.
func (in MasterVersionInput) pendingMessage(v masterVersions, inFlight bool) string {
	target, ok := in.pendingTarget()
	switch {
	case ok && isNewerIBMVersion(target, v.master) && target.MinorVersion() == v.observed && !inFlight:
		return fmt.Sprintf("IBM is applying master patch %s", target.WithoutPending())
	case ok && isNewerIBMVersion(target, v.master):
		return fmt.Sprintf("IBM is updating the master to %s", target.WithoutPending())
	case v.marked:
		return fmt.Sprintf("IBM shows master version %s as pending", v.master)
	case in.Cluster.State != clusterStateUpdating && in.Cluster.MasterState == clusterStateUpdating:
		// IBM was observed to report a master update in masterState while the cluster state stayed normal, so the field
		// that says "updating" is named, never a cluster state that does not.
		return fmt.Sprintf("IBM is updating the master from %s (masterState %s)", v.master, in.Cluster.MasterState)
	default:
		return fmt.Sprintf("IBM is updating the master from %s (cluster state %s)", v.master, in.Cluster.State)
	}
}

// decideUpdate decides the rows for the master's next minor: offered (8), the rows that hold a request already sent
// (refusal, 10 and 11; holdRequest), worker skew (9) and the request (12). It asks for the offered versions and the
// worker listing only when a row needs them.
//
// Parameters:
//   - v: the parsed versions.
//   - action: the decision so far (ClearMasterUpdate and RollingOut set).
func (in MasterVersionInput) decideUpdate(v masterVersions, action MasterAction) MasterAction {
	d := in.Distribution
	if in.Offered == nil {
		return MasterAction{NeedsOfferedVersions: true}
	}
	if !in.offers(v.desired) {
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionNotAvailableReason,
			fmt.Sprintf("IBM Cloud does not offer %s %s (offered: %s)", masterProduct(d), v.desired, in.offeredMinors()))
		return action
	}
	version := MasterUpdateVersion(d, v.desired)
	attempts := int32(1)
	if in.MasterUpdate.Version == version {
		if held, ok := in.holdRequest(v, action); ok {
			return held
		}
		attempts = max(in.MasterUpdate.Attempts, 0) + 1
		if _, held := in.heldRefusal(); held {
			// IBM took nothing of the request it held, so the next one is the same attempt: the attempt count says
			// how often IBM was really asked.
			attempts = max(in.MasterUpdate.Attempts, 1)
		}
	}
	// Row 9 only now: it costs a ListWorkers call and protects only the request below.
	if !in.WorkersListed {
		return MasterAction{NeedsWorkers: true}
	}
	if skewed := in.skewedWorkers(v.desired); len(skewed) > 0 {
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByWorkerSkewReason,
			fmt.Sprintf("IBM refuses a master update to %s while a worker runs more than %d minor(s) below it: %s; CAPIBM "+
				"never forces it, so the update waits until they run the master's minor: %s", v.desired,
				masterMaxWorkerSkew(d), listWorkers(skewed), in.skewRemedy(skewed)))
		return action
	}
	action.RequestUpdate, action.UpdateVersion = true, version
	action.MasterUpdate = controlplanev1.MasterUpdateRequest{Version: version, LastRequestTime: metav1.NewTime(in.Now),
		Attempts: attempts}
	action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradePendingReason,
		fmt.Sprintf("CAPIBM requests the master update from %s to %s", v.master, v.desired))
	action.RollingOut = masterRollingOut(true, fmt.Sprintf("CAPIBM requests the master update to %s", v.desired))
	return action
}

// holdRequest decides the rows that hold the request status.masterUpdate records for the desired version, while IBM
// shows nothing pending and the master is still on the old minor: IBM's Held answer to it, IBM's refusal of it, the
// pending grace (row 10) and the failed update (row 11). ok is false when none of them holds, and the update is then
// requested again: a request IBM held whose hold has passed, a request IBM never took, one whose refusal reached its
// resend time, or one IBM canceled whose resend time row C let pass.
//
// The Held answer is kept until masterHeldRetry after the request, whatever starts the reconcile: the status writes of
// the request and of its answer enqueue the control plane again at once, and its GetCluster may still not show the
// state IBM refused the request for (a GetCluster older than IBM's state, IBM's empty caCertRotationStatus of its error
// path, or IBM's update check and masterState disagreeing). Without the hold every such reconcile would send another
// request.
//
// Parameters:
//   - v: the parsed versions.
//   - action: the decision so far (ClearMasterUpdate and RollingOut set).
func (in MasterVersionInput) holdRequest(v masterVersions, action MasterAction) (MasterAction, bool) {
	request := in.MasterUpdate
	requestedAt := request.LastRequestTime.Time
	if held, ok := in.heldRefusal(); ok {
		if until := requestedAt.Add(masterHeldRetry); in.Now.Before(until) {
			action.UpToDate, action.RecheckAt = masterCondition(held.Reason, held.Message), until
			action.ClearMasterUpdate = false
			return action, true
		}
		// The hold has passed: request again (as the same attempt, decideUpdate). A Held record has no acceptedTime
		// (IBM took nothing), so the grace and row 11 below would not hold it either.
		return MasterAction{}, false
	}
	resend := requestedAt.Add(MasterUpdateResendAfter)
	if refusal, ok := in.refusal(); ok {
		// IBM refused the call, so it shows nothing pending, and rows 10 and 11 would report an update IBM never took.
		// A missing role is asked again MasterUpdateResendAfter after the refused request, so that a role granted later
		// takes effect without a spec change; a version skip only after the spec changes.
		kept := masterCondition(refusal.Reason, refusal.Message)
		switch {
		case refusal.Reason == controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionSkipNotAllowedReason:
			action.UpToDate = kept
			return action, true
		case in.Now.Before(resend):
			action.UpToDate, action.RecheckAt = kept, resend
			return action, true
		default:
			// The resend time has passed (and with it the grace): request the update again.
			return MasterAction{}, false
		}
	}
	// The grace runs from the request, or from when IBM took it if that came later (row 1 recorded it).
	seen := requestedAt
	if accepted := request.AcceptedTime.Time; accepted.After(seen) {
		seen = accepted
	}
	if grace := seen.Add(MasterUpdatePendingGrace); in.Now.Before(grace) {
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradePendingReason,
			fmt.Sprintf("CAPIBM requested the master update to %s at %s; waiting for IBM to show it", v.desired,
				bindingTime(requestedAt)))
		action.RollingOut = masterRollingOut(true, fmt.Sprintf("CAPIBM requested the master update to %s", v.desired))
		action.RecheckAt = grace
		return action, true
	}
	if _, canceled := IsMasterUpdateCanceled(in.Cluster); canceled {
		// Row C held this canceled request until its resend time, which has passed: request it again.
		return MasterAction{}, false
	}
	if !request.AcceptedTime.IsZero() {
		// Row 11: IBM took the update and the master is back on the old minor with nothing pending, which is how IBM
		// documents a failed update ("the master returns to deployed on the previous version"). Only IBM can repair it.
		id := in.Cluster.ID
		action.UpToDate = masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateUpgradeFailedReason,
			fmt.Sprintf("IBM took the master update to %s of IBM cluster %s at %s, but the master still runs %s and IBM "+
				"shows no update in progress: the update failed at IBM, which returns a master whose update failed to its "+
				"previous version. Only IBM can repair it: open an IBM support case for cluster %s. CAPIBM does not request "+
				"this update again; to request it once IBM has repaired the master, set spec.version to %s and, once "+
				"MasterVersionUpToDate is True, back to %s", v.desired, id, bindingTime(request.AcceptedTime.Time), v.master,
				id, v.observed, v.desired))
		return action, true
	}
	// IBM never took the request (the call failed in transit, or its answer was lost and IBM shows nothing; IBM shows
	// an update it took at once, as the IKS API team confirmed): request it again.
	return MasterAction{}, false
}

// refusal returns CurrentUpToDate when it records IBM's terminal answer to UpdateMaster for the current generation: a
// False condition with a Reason that MasterUpdateCallOutcome sets for a Terminal answer. ok is false otherwise. The
// caller has checked that status.masterUpdate is for the desired version, the version that answer refused.
//
// A PermissionDenied counts only when its message starts with masterUpdateDeniedPrefix of that version: a 403 to the
// ListVersions call of this step has the same reason (masterInputFailure), and taking it for IBM's refusal of
// UpdateMaster would keep its message, which names a listing that may work again by now, until the resend time, instead
// of rows 10 and 11. The message is the record because status has no field for IBM's answer, as with the removal
// runner's refusalRecord.
func (in MasterVersionInput) refusal() (metav1.Condition, bool) {
	c := in.CurrentUpToDate
	if c == nil || c.Status != metav1.ConditionFalse || c.ObservedGeneration != in.Generation {
		return metav1.Condition{}, false
	}
	switch c.Reason {
	case masterPermissionDeniedReason:
		if !strings.HasPrefix(c.Message, masterUpdateDeniedPrefix(in.MasterUpdate.Version)) {
			return metav1.Condition{}, false
		}
		return *c, true
	case controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionSkipNotAllowedReason:
		return *c, true
	default:
		return metav1.Condition{}, false
	}
}

// heldRefusal returns CurrentUpToDate when it records IBM's Held answer (MasterUpdateCallResult.Held) to the request
// status.masterUpdate records: a False condition with the reason BlockedByCARotation or BlockedByClusterState whose
// message starts with masterUpdateHeldPrefix of that version. ok is false otherwise, and also when status.masterUpdate
// names no version. The message is the record because status has no field for IBM's answer, as with refusal. The
// generation is not compared, unlike refusal: IBM held the request for its own state, which no spec change alters, and
// the version in the message must match the record.
func (in MasterVersionInput) heldRefusal() (metav1.Condition, bool) {
	c := in.CurrentUpToDate
	if c == nil || c.Status != metav1.ConditionFalse || in.MasterUpdate.Version == "" {
		return metav1.Condition{}, false
	}
	switch c.Reason {
	case controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByCARotationReason,
		controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByClusterStateReason:
		if strings.HasPrefix(c.Message, masterUpdateHeldPrefix(in.MasterUpdate.Version)) {
			return *c, true
		}
	}
	return metav1.Condition{}, false
}

// keptVersionSkip reports whether CurrentUpToDate records IBM's version-skip refusal (ClassVersionSkipNotAllowed, whose
// IBM error code is not yet verified against IBM Cloud) of the request that status.masterUpdate records for the desired
// minor: the record the refusal row keeps until the spec changes (holdRequest). The version check is the one
// decideUpdate makes before it asks refusal; it also tells IBM's refusal apart from row 7's own VersionSkipNotAllowed,
// which is written for a desired minor CAPIBM never requests. It is pure.
//
// Parameters:
//   - v: the parsed versions; masterParsed is true.
func (in MasterVersionInput) keptVersionSkip(v masterVersions) bool {
	if in.MasterUpdate.Version != MasterUpdateVersion(in.Distribution, v.desired) {
		return false
	}
	refusal, ok := in.refusal()
	return ok && refusal.Reason == controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionSkipNotAllowedReason
}

// offers reports whether IBM offers minor for the distribution (row 8).
//
// Parameters:
//   - minor: the requested minor.
func (in MasterVersionInput) offers(minor ibmversion.Minor) bool {
	for _, offered := range in.offeredVersions() {
		if offered.Major == minor.Major && offered.Minor == minor.Minor {
			return true
		}
	}
	return false
}

// offeredVersions returns IBM's offered versions of the distribution.
func (in MasterVersionInput) offeredVersions() []kubernetesservice.ReleaseVersion {
	if in.Distribution == controlplanev1.DistributionOpenShift {
		return in.Offered.OpenShift
	}
	return in.Offered.Kubernetes
}

// offeredMinors lists IBM's offered minors of the distribution in ascending order, for the VersionNotAvailable message
// (for example "IBM Cloud does not offer Kubernetes 1.33 (offered: 1.34, 1.35, 1.36, 1.37)").
func (in MasterVersionInput) offeredMinors() string {
	minors := make([]ibmversion.Minor, 0, len(in.offeredVersions()))
	for _, offered := range in.offeredVersions() {
		minors = append(minors, ibmversion.Minor{Major: offered.Major, Minor: offered.Minor})
	}
	slices.SortFunc(minors, ibmversion.Minor.Compare)
	minors = slices.Compact(minors)
	names := make([]string, 0, len(minors))
	for _, minor := range minors {
		names = append(names, minor.String())
	}
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// skewedWorkers returns, sorted, the IDs of the workers that run a minor more than masterMaxWorkerSkew below target, or
// whose version does not parse (fail safe: CAPIBM cannot show they are close enough). Deleted workers and workers
// without an actual version yet (provisioning) are left out.
//
// TODO: the lowest allowed minor is counted back within the target's major, which assumes that versions follow each
// other minor by minor. A master update from OpenShift 4.22 to 5.0 would find every 4.x worker skewed. Once IBM's
// per-cluster upgrade-path endpoint is stable, take the allowed worker versions from IBM's upgrade graph (see the TODO on
// ibmversion.Minor.Next).
//
// Parameters:
//   - target: the minor the master would be updated to.
func (in MasterVersionInput) skewedWorkers(target ibmversion.Minor) []string {
	lowest := ibmversion.Minor{Major: target.Major, Minor: target.Minor - masterMaxWorkerSkew(in.Distribution)}
	var skewed []string
	for _, w := range in.Workers {
		if w.ActualState == WorkerStateDeleted || w.KubeVersionActual == "" {
			continue
		}
		actual, err := ibmversion.Parse(w.KubeVersionActual)
		if err != nil || actual.MinorVersion().Compare(lowest) < 0 {
			skewed = append(skewed, w.ID)
		}
	}
	slices.Sort(skewed)
	return skewed
}

// skewRemedy says, pool by pool, how the skewed workers come to run the master's minor, for the BlockedByWorkerSkew
// message: the workers of an IBMCloudManagedMachinePool under the Automatic policy are replaced by CAPIBM; those of one
// under Manual (also when the policy is omitted) only once the owner sets the pool's spec.rollout.after or switches it to
// Automatic, because the Manual policy holds minors as it holds fix packs; and those of an IBM pool no
// IBMCloudManagedMachinePool manages only by the owner, with IBM's CLI. An IBM pool is called unmanaged only while every
// IBMCloudManagedMachinePool of the Cluster has recorded its IBM pool (status.poolID): one that has not yet (a new pool,
// or every pool right after clusterctl move, until it adopts its IBM pool again) may stand for any IBM pool none of the
// others records, and the owner's replace with IBM's CLI would bypass CAPIBM's drain and that pool's policy. The
// message then names the pools without a status.poolID and says that the remedy follows once each has recorded its
// IBM pool; the guard is decided again before every request. The pools are named, sorted, at most maxNamedSkewPools of
// each kind, so that the message is deterministic and bounded; an IBM pool by its IBM ID.
//
// Parameters:
//   - skewed: the skewed workers' IDs (skewedWorkers); at least one.
func (in MasterVersionInput) skewRemedy(skewed []string) string {
	poolOf := make(map[string]string, len(in.Workers))
	for _, w := range in.Workers {
		poolOf[w.ID] = w.PoolID
	}
	managed := make(map[string]MasterSkewPool, len(in.Pools))
	var unrecorded []string
	for _, pool := range in.Pools {
		if pool.PoolID == "" {
			unrecorded = append(unrecorded, pool.Name)
			continue
		}
		managed[pool.PoolID] = pool
	}
	var automatic, manual, unmanaged []string
	seen := map[string]bool{}
	for _, id := range skewed {
		poolID := poolOf[id]
		if seen[poolID] {
			continue
		}
		seen[poolID] = true
		pool, found := managed[poolID]
		switch {
		case !found:
			unmanaged = append(unmanaged, cmp.Or(poolID, "(unknown)"))
		case pool.Policy == infrav1.WorkerUpdatePolicyAutomatic:
			automatic = append(automatic, pool.Name)
		default:
			manual = append(manual, pool.Name)
		}
	}
	// pick agrees a phrase with a count of pools.
	pick := func(n int, one, many string) string {
		if n == 1 {
			return one
		}
		return many
	}
	var remedies []string
	if len(manual) > 0 {
		slices.Sort(manual)
		remedies = append(remedies, fmt.Sprintf("%s (spec.workerUpdates.policy Manual) %s on their minor: set %s "+
			"spec.rollout.after to replace them onto the master's minor, or set %s spec.workerUpdates.policy: Automatic",
			nameSkewPools("IBMCloudManagedMachinePool", manual), pick(len(manual), "keeps its workers", "keep their workers"),
			pick(len(manual), "its", "their"), pick(len(manual), "its", "their")))
	}
	if len(automatic) > 0 {
		slices.Sort(automatic)
		remedies = append(remedies, fmt.Sprintf("%s (spec.workerUpdates.policy Automatic) %s onto the master's minor, one "+
			"at a time once the disruption checks allow it", nameSkewPools("IBMCloudManagedMachinePool", automatic),
			pick(len(automatic), "replaces its workers", "replace their workers")))
	}
	switch {
	case len(unmanaged) > 0 && len(unrecorded) > 0:
		slices.Sort(unmanaged)
		slices.Sort(unrecorded)
		remedies = append(remedies, fmt.Sprintf("%s, which no IBMCloudManagedMachinePool has recorded as its own yet: %s %s "+
			"no status.poolID yet (for example right after clusterctl move, until %s again), so CAPIBM names how %s workers "+
			"reach the master's minor once every pool has recorded its IBM pool", nameSkewPools("IBM pool", unmanaged),
			nameSkewPools("IBMCloudManagedMachinePool", unrecorded), pick(len(unrecorded), "has", "have"),
			pick(len(unrecorded), "it adopts its IBM pool", "they adopt their IBM pools"), pick(len(unmanaged), "its", "their")))
	case len(unmanaged) > 0:
		slices.Sort(unmanaged)
		remedies = append(remedies, fmt.Sprintf("%s, which no IBMCloudManagedMachinePool manages: replace %s workers "+
			"yourself with `ibmcloud ks worker replace --update`", nameSkewPools("IBM pool", unmanaged),
			pick(len(unmanaged), "its", "their")))
	}
	return strings.Join(remedies, "; ")
}

// maxNamedSkewPools bounds the pools of one kind that the BlockedByWorkerSkew message names, so that a Cluster with many
// pools cannot grow the condition message without bound.
const maxNamedSkewPools = 3

// nameSkewPools names sorted pools in a message: "<kind> a", "<kind>s a, b, c" or "<kind>s a, b, c and 2 more".
//
// Parameters:
//   - kind: what the pools are, for example "IBMCloudManagedMachinePool"; "s" makes the plural.
//   - names: the sorted names; at least one.
func nameSkewPools(kind string, names []string) string {
	if len(names) == 1 {
		return kind + " " + names[0]
	}
	if len(names) <= maxNamedSkewPools {
		return kind + "s " + strings.Join(names, ", ")
	}
	return fmt.Sprintf("%ss %s and %d more", kind, strings.Join(names[:maxNamedSkewPools], ", "), len(names)-maxNamedSkewPools)
}

// masterProduct names the IBM product of a distribution in messages.
//
// Parameters:
//   - d: spec.distribution.
func masterProduct(d controlplanev1.Distribution) string {
	if d == controlplanev1.DistributionOpenShift {
		return "Red Hat OpenShift"
	}
	return "Kubernetes"
}

// caRotationBlockMessage returns the BlockedByCARotation message of row 4 for the step of the CA rotation IBM reports:
// what IBM works on, or, for ready_for_rotation, what finishes the rotation (caRotationNextStep: the workers are
// replaced, by CAPIBM in Automatic pools and by spec.rollout.after in Manual ones, and CAPIBM rotates while
// spec.certificateAuthority.rotateAfter asks for this rotation; otherwise that field is what lets CAPIBM finish it),
// because IBM holds master updates until the rotation completes. CAPIBM drives the rotation to its end before it
// requests the update; the owner never runs a CLI step.
//
// Parameters:
//   - c: the cluster; CARotationBlocksMasterUpdate is true for its status.
//   - target: the minor the update waits to request, for example "1.37".
//   - rotateAfter: spec.certificateAuthority.rotateAfter; the zero time means unset.
//   - record: status.certificateAuthority.rotation, which tells whether CAPIBM drives the rotation.
//   - now: the decision's clock reading.
func caRotationBlockMessage(c *kubernetesservice.Cluster, target string, rotateAfter time.Time,
	record controlplanev1.CertificateAuthorityRotation, now time.Time) string {
	status := strings.TrimSpace(c.CARotationStatus)
	switch status {
	case CARotationStatusCreateInProgress:
		return fmt.Sprintf("IBM is creating a new CA for cluster %s (CA rotation status %s); IBM holds master updates during a "+
			"CA rotation, so the update to %s waits until the rotation completes", c.ID, status, target)
	case CARotationStatusReadyForRotation:
		return fmt.Sprintf("IBM created a new CA for cluster %s and waits for its rotation (CA rotation status %s): %s; IBM "+
			"holds master updates until the rotation completes, so the update to %s waits", c.ID, status,
			caRotationNextStep(c, rotateAfter, record, now), target)
	case CARotationStatusRotating:
		return fmt.Sprintf("IBM is rotating cluster %s to its new CA (CA rotation status %s); the master update to %s waits "+
			"until the rotation completes", c.ID, status, target)
	default:
		return fmt.Sprintf("IBM reports CA rotation status %q for cluster %s, which CAPIBM does not know; the master update "+
			"to %s waits until IBM reports %s or another known status", status, c.ID, target, CARotationStatusComplete)
	}
}

// masterCondition returns a MasterVersionUpToDate=False condition.
//
// Parameters:
//   - reason: the reason constant.
//   - message: the message.
func masterCondition(reason, message string) metav1.Condition {
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// masterRollingOut returns the RollingOut condition: True with MasterUpdateInProgress and the message while a master
// update is requested or in progress, False with NotRollingOut otherwise.
//
// Parameters:
//   - rolling: whether a master update is requested or in progress.
//   - message: what is rolling, for the True condition.
func masterRollingOut(rolling bool, message string) metav1.Condition {
	if rolling {
		return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: metav1.ConditionTrue,
			Reason: controlplanev1.IBMCloudManagedControlPlaneRollingOutMasterUpdateInProgressReason, Message: message}
	}
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: metav1.ConditionFalse,
		Reason: controlplanev1.IBMCloudManagedControlPlaneNotRollingOutReason}
}

// MasterUpdateCallResult is MasterUpdateCallOutcome's answer.
type MasterUpdateCallResult struct {
	// Class is kubernetesservice.Classify(OpUpdateMaster, err).
	Class kubernetesservice.ErrorClass

	// Handled is false when the caller applies its common error handling for Class (Transient, RateLimited,
	// Unauthorized with InvalidateAuthenticator, BadRequest, NotFound); status.masterUpdate already records the attempt,
	// so the next request follows the grace row of DecideMasterAction: IBM took no request it answered this way.
	Handled bool

	// Accepted is true when IBM took the request (204) or already had it (409, ClassMasterUpdateAlreadyRequested):
	// MasterVersionUpToDate=False UpgradePending, RollingOut=True, poll at masterUpdatePoll.
	Accepted bool

	// Held is true when IBM refused the request for a state that passes without anyone acting, and took nothing (observed
	// on IBM Cloud 2026-11-26): a CA rotation in progress (409 E27fd, ClassCARotationInProgress, reason
	// BlockedByCARotation) or a master that is not deployed (400 Ef9cc, ClassMasterNotDeployed, reason
	// BlockedByClusterState). The caller keeps status.masterUpdate as it wrote it before the call and sets
	// MasterVersionUpToDate=False with Reason and Message, which start with masterUpdateHeldPrefix and so record the
	// answer, and RollingOut=False. DecideMasterAction then sends no request for masterHeldRetry after it, whatever starts
	// the reconcile, drops the record once IBM's state shows the hold (rows 4 and 5) or another row decides, so that the
	// grace and failure rows never hold a request IBM never took, and otherwise requests again as the same attempt.
	Held bool

	// Terminal is true when a human must act (ClassPermissionDenied, ClassVersionSkipNotAllowed): the caller sets
	// MasterVersionUpToDate=False with Reason and Message in place of the UpgradePending of MasterAction.UpToDate, and
	// decides again with the request on record. From then on the refusal row of DecideMasterAction reads that condition
	// back (MasterVersionInput.CurrentUpToDate) and keeps it, with no call: a missing role until the resend time the
	// Message names, which the decision returns as MasterAction.RecheckAt, so that the control plane is requeued no
	// later than that time and requests the update again then; a version skip until the spec changes, looked at again
	// at the control plane's own polls.
	Terminal bool

	// Reason is the MasterVersionUpToDate reason of a Terminal or Held answer: PermissionDenied for a missing role,
	// VersionSkipNotAllowed for IBM's version-skip code, BlockedByCARotation or BlockedByClusterState for a hold; ""
	// otherwise.
	Reason string

	// Message explains the outcome for the condition message; for a 403 it names the missing Kubernetes Service roles,
	// the credentials by Identity.Description, never an IAM ID, key or e-mail, and when CAPIBM requests the update
	// again. It names IBM's error code only, never the incident ID or IBM's description, so that a repeated refusal
	// gives the same message (masterIBMReference).
	Message string
}

// MasterUpdateCallOutcome maps IBM's answer to UpdateMaster. A 403 is ClassPermissionDenied, a missing Kubernetes
// Service role, unless IBM sent an error code recorded as its version-skip refusal (kubernetesservice.Classify):
// DecideMasterAction only ever requests the master's next minor, so IBM's documented skip refusal cannot be the cause,
// and VersionSkipNotAllowed would send the operator after the wrong cause.
//
// Parameters:
//   - err: the error UpdateMaster returned; nil for success.
//   - request: the status.masterUpdate written before the call (MasterAction.MasterUpdate): its version is the one
//     requested, and its lastRequestTime gives the resend time a refusal message names.
//   - identityDescription: credentials.Identity.Description of the identity the call used, for example "the CAPIBM
//     controller identity".
//
// It returns an error when request has no version or no lastRequestTime, or identityDescription is empty.
func MasterUpdateCallOutcome(err error, request controlplanev1.MasterUpdateRequest, identityDescription string) (MasterUpdateCallResult, error) {
	switch {
	case request.Version == "":
		return MasterUpdateCallResult{}, errors.New("MasterUpdateCallOutcome needs the status.masterUpdate written before " +
			"the call (MasterAction.MasterUpdate); its version is empty")
	case request.LastRequestTime.IsZero():
		return MasterUpdateCallResult{}, errors.New("MasterUpdateCallOutcome needs the status.masterUpdate written before " +
			"the call (MasterAction.MasterUpdate); its lastRequestTime is not set")
	case identityDescription == "":
		return MasterUpdateCallResult{}, errors.New("MasterUpdateCallOutcome needs the Description of the credentials.Identity " +
			"the call used, for the permission message")
	}
	return masterUpdateOutcome(kubernetesservice.Classify(kubernetesservice.OpUpdateMaster, err), err, request,
		identityDescription), nil
}

// masterUpdateOutcome builds MasterUpdateCallOutcome's answer for a class. It takes the class as a parameter so that
// the tests can show the VersionSkipNotAllowed row, which Classify returns only once IBM's error code for the skip
// refusal is recorded (it is not yet verified against IBM Cloud).
//
// TODO: both refusal messages assume that the master's next version is its next minor ("CAPIBM requests one minor at a
// time", "set spec.version to the master's next minor"). After OpenShift 4.22 a master can move to 4.23 or
// to 5.0; once IBM's per-cluster upgrade-path endpoint is stable, name the versions it lists for the cluster (see the
// TODO on ibmversion.Minor.Next).
//
// Parameters:
//   - class: the class of IBM's answer.
//   - err: IBM's answer, for its code in the message (masterIBMReference; never the incident ID).
//   - request: the status.masterUpdate written before the call.
//   - identityDescription: credentials.Identity.Description of the identity the call used.
func masterUpdateOutcome(class kubernetesservice.ErrorClass, err error, request controlplanev1.MasterUpdateRequest,
	identityDescription string,
) MasterUpdateCallResult {
	version := request.Version
	result := MasterUpdateCallResult{Class: class, Handled: true}
	switch class {
	case kubernetesservice.ClassNone:
		result.Accepted = true
		result.Message = fmt.Sprintf("IBM accepted the master update to %s", version)
	case kubernetesservice.ClassMasterUpdateAlreadyRequested:
		result.Accepted = true
		result.Message = fmt.Sprintf("IBM already has the master update to %s; waiting for it to start", version)
	case kubernetesservice.ClassPermissionDenied:
		result.Terminal, result.Reason = true, masterPermissionDeniedReason
		result.Message = masterUpdateDeniedPrefix(version) + fmt.Sprintf("%s: the credentials of %s need the Administrator "+
			"platform role and the Manager service role of Kubernetes Service on the cluster's resource group. CAPIBM "+
			"requests one minor at a time, so this is not IBM's refusal to skip versions; CAPIBM requests the update "+
			"again at %s", masterIBMReference(err), identityDescription, bindingTime(request.LastRequestTime.Add(MasterUpdateResendAfter)))
	case kubernetesservice.ClassVersionSkipNotAllowed:
		result.Terminal = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateVersionSkipNotAllowedReason
		result.Message = fmt.Sprintf("IBM refused the master update to %s as a version skip%s; set "+
			"spec.version to the master's next minor; CAPIBM requests no update until the spec changes",
			version, masterIBMReference(err))
	case kubernetesservice.ClassCARotationInProgress:
		result.Held = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByCARotationReason
		result.Message = masterUpdateHeldPrefix(version) + fmt.Sprintf("a CA rotation of the cluster is in progress%s; "+
			"IBM holds master updates until the rotation completes, and CAPIBM requests the update again then",
			masterIBMReference(err))
	case kubernetesservice.ClassMasterNotDeployed:
		result.Held = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateBlockedByClusterStateReason
		result.Message = masterUpdateHeldPrefix(version) + fmt.Sprintf("the master is not in the deployed state%s, "+
			"for example while IBM refreshes it; CAPIBM requests the update again once IBM reports the master deployed",
			masterIBMReference(err))
	default:
		result.Handled = false
	}
	return result
}

// masterUpdateDeniedPrefix returns the start of the PermissionDenied message of IBM's 403 to UpdateMaster for version
// (masterUpdateOutcome). It is the record of that refusal, which the refusal row reads (MasterVersionInput.refusal):
// a 403 to a call for an input of the decision has the same reason but another message (masterInputFailure).
//
// Parameters:
//   - version: the version UpdateMaster was sent, status.masterUpdate.version.
func masterUpdateDeniedPrefix(version string) string {
	return fmt.Sprintf("IBM Cloud Kubernetes Service refused the master update to %s with HTTP 403", version)
}

// masterUpdateHeldPrefix returns the start of the message of IBM's Held answer to UpdateMaster for version
// (masterUpdateOutcome). It is the record of that answer, which heldRefusal reads: rows 4 and 5 report the same reasons
// with other messages.
//
// Parameters:
//   - version: the version UpdateMaster was sent, status.masterUpdate.version.
func masterUpdateHeldPrefix(version string) string {
	return fmt.Sprintf("IBM refused the master update to %s because ", version)
}

// masterCallDefinitive reports whether IBM's answer of class to a call of the master version step is one that a retry
// with backoff does not fix (a 403, 400 or 404, or a request kubernetesservice refused to send), so that it is reported
// and looked at again at the next poll. The other classes are retried by their own handling
// (ControlPlaneScope.masterCallFailed): 401 with a rebuilt authenticator, 429 after Retry-After, and 5xx, network
// errors and unclassified answers with controller-runtime's backoff. ClassNone is no failure. It is the single rule for
// both masterCallFailed and masterInputFailure, so the condition and the requeue always agree.
//
// Parameters:
//   - class: kubernetesservice.Classify of the call's error.
func masterCallDefinitive(class kubernetesservice.ErrorClass) bool {
	switch class {
	case kubernetesservice.ClassNone, kubernetesservice.ClassUnauthorized, kubernetesservice.ClassRateLimited,
		kubernetesservice.ClassTransient, kubernetesservice.ClassUnknown:
		return false
	default:
		return true
	}
}

// masterInputFailure returns the MasterVersionUpToDate condition for a call that fetched an input of DecideMasterAction
// (ListVersions for NeedsOfferedVersions, ListWorkers for NeedsWorkers) and failed with a definitive answer
// (masterCallDefinitive), and true. DecideMasterAction asks for these inputs only after a raise of
// spec.version, when the condition of an earlier reconcile may still be the True of the old minor ("the
// master runs ... as spec.version asks"), which would stay until the call succeeds. A 403 is
// PermissionDenied, named like the UpdateMaster 403: the call, the Kubernetes Service roles (the Administrator platform
// role and the Manager service role) and the identity by its Description. Every other definitive answer (400, 404, a
// request kubernetesservice refused to send) is IBMAPIError. The messages carry IBM's HTTP status and error code only,
// never the incident ID or IBM's description (masterIBMReference), and no time, so the same failure writes the same
// condition on every reconcile and no status; the caller logs IBM's whole answer. It is pure.
//
// It returns false, and the caller writes no condition, for:
//   - an answer that its own handling retries soon (401, 429, 5xx, network errors, unclassified answers): such a blip
//     says nothing about the update, and a condition written for it would flap;
//   - a desired minor equal to the observed one: row 3's condition is still accurate. DecideMasterAction asks for no
//     input then; the check keeps the condition right should that ever change;
//   - an input that DecideMasterAction itself rejects or reports (parse);
//   - IBM's version-skip refusal of the request on record, which the refusal row keeps until the spec changes
//     (keptVersionSkip). The version listing comes before that row (row 8), so a failed listing would otherwise replace
//     the record: once the listing worked again, the refusal row would no longer find it, and row 12 would send
//     UpdateMaster once more, only for IBM to refuse it again. The failure is still logged
//     (masterCallFailed), and the call is made again at the next poll.
//
// A kept PermissionDenied refusal of UpdateMaster, by contrast, is replaced, and the condition then names the input
// call that fails now: the refusal row keeps that record only until its resend time (MasterUpdateResendAfter after the
// refused request), so losing it costs at most one UpdateMaster before that time once the listing works again, which
// IBM refuses with 403 again while the role is still missing.
//
// Parameters:
//   - in: the input of the decision that asked for the call.
//   - class: kubernetesservice.Classify of the call's error.
//   - action: what the call did, for example "listing the workers of IBM cluster <id>".
//   - err: the call's error, for IBM's HTTP status and code.
//   - identityDescription: credentials.Identity.Description of the identity the call used, for example "the CAPIBM
//     controller identity".
func masterInputFailure(in MasterVersionInput, class kubernetesservice.ErrorClass, action string, err error,
	identityDescription string,
) (metav1.Condition, bool) {
	if !masterCallDefinitive(class) {
		return metav1.Condition{}, false
	}
	v, parseErr := in.parse()
	if parseErr != nil || !v.masterParsed || v.desired == v.observed || in.keptVersionSkip(v) {
		return metav1.Condition{}, false
	}
	const retry = "CAPIBM tries again at the next poll of the control plane"
	reference := masterIBMReference(err)
	switch status := cpIBMStatus(err); {
	case class == kubernetesservice.ClassPermissionDenied:
		return masterCondition(masterPermissionDeniedReason, fmt.Sprintf("IBM Cloud Kubernetes Service refused %s with "+
			"HTTP 403%s, so the master update to %s waits: the credentials of %s need %s on the cluster's resource group; %s",
			action, reference, v.desired, identityDescription, cpKubernetesServiceRoles, retry)), true
	case status != 0:
		return masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateIBMAPIErrorReason,
			fmt.Sprintf("IBM Cloud Kubernetes Service refused %s with HTTP %d%s, so the master update to %s waits; %s, and "+
				"the controller log has IBM's description", action, status, reference, v.desired, retry)), true
	default:
		// A request that kubernetesservice refused to send (ErrInvalidRequest) has no HTTP status.
		return masterCondition(controlplanev1.IBMCloudManagedControlPlaneMasterVersionUpToDateIBMAPIErrorReason,
			fmt.Sprintf("CAPIBM could not complete %s, so the master update to %s waits; %s, and the controller log names "+
				"the cause", action, v.desired, retry)), true
	}
}

// masterIBMReference returns " (IBM code <c>)" for an IBM answer that carries a code, else "": the same form as every
// other condition message of the control plane (cpIBMCode). It never names IBM's incident ID: IBM sends a new incident
// ID with every answer, so a MasterVersionUpToDate message carrying it would change with each refusal and rewrite
// status, whose own watch event starts the next reconcile. The caller logs IBM's whole answer, incident ID included,
// for IBM support (ControlPlaneScope.requestMasterUpdate).
//
// Parameters:
//   - err: the error UpdateMaster returned.
func masterIBMReference(err error) string {
	return cpIBMCode(err)
}
