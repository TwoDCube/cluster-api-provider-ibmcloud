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
	"net/http"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file decides the control plane minor update. The control plane minor is the user's: it is requested by raising
// spec.version to a minor that IBM's upgrade path lists for the cluster. Control plane patches are IBM's: IBM applies
// them on its own schedule and CAPIBM only reports them, so no row here ever requests a patch. DecideControlPlaneAction
// evaluates the guards of its rows and names at most one IBM call, UpdateControlPlaneVersion; VersionUpdateCallOutcome
// maps IBM's answer to it, with an UpdateControlPlaneVersion 403 meaning a missing role, not a version skip: CAPIBM
// requests only a version IBM's upgrade path lists for the cluster, so IBM's documented refusal to skip versions cannot
// be the cause.
//
// IBM's upgrade path (kubernetesservice.ListControlPlaneUpgrades) is the only source of the versions a control plane
// may move to, for both distributions (Confirmed by the IKS API team, 2026-11-23: "Everything should use that endpoint
// for determining the next version"): the versions no longer form a line, because from OpenShift 4.22 a control plane
// can move to 4.23 or to 5.0, so "the next minor" is not a rule CAPIBM can apply. No update is ever requested for a
// version the path does not list; when IBM cannot be asked for it, the update waits and the condition says why
// (controlPlaneUpgradePathFailure).
//
// IBM shows nothing after it refuses a call, so the refusal outlives the reconcile that made the call only in the
// condition the caller wrote from that answer: DecideControlPlaneAction reads it back
// (ControlPlaneVersionInput.CurrentUpToDate) and keeps it until the resend time, instead of reporting an update IBM
// never took. An update IBM took and that then failed is never requested again (Confirmed by the IKS API team,
// 2026-11-23: only IBM can repair it); the condition asks for an IBM support case. The inputs that may cost a call, the
// upgrade path (through the VersionsCache) and the worker listing, are asked for only when a row needs them, which is
// right before a request. (The caller reads the upgrade path on every run anyway, for the newer minors and the control
// plane patch in status; the VersionsCache asks IBM for it at most once an hour per cluster and whenever the control
// plane's version changes.) Every version named in a condition comes from masterKubeVersion or targetVersion through
// ibmversion.Version.WithoutPending, or from the upgrade path, so IBM's " (pending)" marker never reaches status. Two
// answers keep VersionUpToDate from claiming more than CAPIBM knows: a masterKubeVersion that does not parse is
// Unknown, and a failed call for an input after a raise of spec.version is reported (controlPlaneInputFailure,
// controlPlaneUpgradePathFailure), where the condition of the old minor no longer holds. A newer version that IBM lists
// never makes the control plane outdated: the True condition only names it (ControlPlaneVersionInput.Available and
// AvailablePatch, status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch), because the
// control plane runs what the spec asks for and only the user decides when to raise it.

// controlPlaneHeldRetry is how long after a request IBM held (VersionUpdateCallResult.Held) CAPIBM sends no other while
// its GetCluster does not show the state IBM held it for; a CAPIBM choice, the CA rotation poll (IntervalCARotation),
// so that a GetCluster older than IBM's state is looked at again within a minute, at most one request a minute is sent
// while IBM's answers disagree, and the request follows within a minute once the state has passed.
const controlPlaneHeldRetry = time.Minute

// controlPlaneEndOfSupportNotice is how long before IBM's versionEOS the VersionUpToDate message mentions the end of
// support; a CAPIBM choice, not an IBM fact.
const controlPlaneEndOfSupportNotice = 45 * 24 * time.Hour

// controlPlanePermissionDeniedReason is the VersionUpToDate reason of an UpdateControlPlaneVersion 403: the credentials
// lack the Kubernetes Service role. A 403 to a call for an input of the decision (controlPlaneInputFailure) has it too;
// only the message tells them apart (versionUpdateDeniedPrefix).
const controlPlanePermissionDeniedReason = controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason

// controlPlaneMaxWorkerSkew returns how many minors IBM lets workers run behind the control plane: 2 for Kubernetes
// (IKS worker nodes may be up to two minors behind the control plane) and 1 for OpenShift (ROKS: one minor), so a
// control plane update to a target is refused while a worker runs more than this many minors below it, counted in IBM's
// order of minors (MinorsApart: OpenShift 5.0 is one minor above 4.22), as workerMinorSkewed decides
// (BlockedByWorkerSkew). The target minus this number is no rule: across OpenShift's major no such minor exists. CAPIBM
// checks it before the call because the only way past IBM's check is force, which CAPIBM never sends. An unknown
// distribution gets the stricter 1.
//
// Parameters:
//   - d: spec.distribution.
func controlPlaneMaxWorkerSkew(d controlplanev1.Distribution) int {
	if d == controlplanev1.DistributionKubernetes {
		return 2
	}
	return 1
}

// ControlPlaneVersionInput is everything DecideControlPlaneAction decides on.
type ControlPlaneVersionInput struct {
	// Distribution is spec.distribution. Required.
	Distribution controlplanev1.Distribution

	// DesiredVersion is spec.version, MAJOR.MINOR such as "1.37" or "4.22". Required.
	DesiredVersion string

	// Cluster is this reconcile's GetCluster answer: state, masterState, masterKubeVersion, targetVersion,
	// caCertRotationStatus and versionEOS are read. Required.
	Cluster *kubernetesservice.Cluster

	// VersionUpdateRequest is status.versionUpdateRequest, the latest update CAPIBM requested; the zero value when
	// none.
	VersionUpdateRequest controlplanev1.VersionUpdateRequest

	// CurrentUpToDate is the VersionUpToDate condition the object carries now (util/conditions Get; nil when it
	// has none). It is the only record of IBM's terminal answer to UpdateControlPlaneVersion: IBM shows nothing after
	// it refuses a call, and status.versionUpdateRequest only records that the call was sent. When it carries the
	// Reason of a Terminal VersionUpdateCallResult (PermissionDenied or VersionSkipNotAllowed), was written for
	// Generation, and status.versionUpdateRequest is for the version spec.version asks for, DecideControlPlaneAction
	// keeps it instead of reporting UpgradePending and then UpgradeFailed, which would send the operator after a failed
	// IBM update instead of the missing Kubernetes Service role.
	CurrentUpToDate *metav1.Condition

	// Generation is the object's metadata.generation. A refusal in CurrentUpToDate is kept only while its
	// observedGeneration (which util/conditions Set records) equals it: a version-skip refusal lasts until the spec
	// changes. Row 7 writes the same VersionSkipNotAllowed reason from IBM's upgrade path, which can list another set
	// of minors at the next read; only the message prefix of IBM's refusal (versionUpdateSkipPrefix) tells the two
	// apart, so row 7's own condition is never kept as IBM's refusal (refusal).
	Generation int64

	// Offered are the versions IBM offers for new clusters (ListVersions through the VersionsCache, cached per identity
	// and region). Only the create check reads them (checkVersionOffered, through offers and offeredMinors);
	// DecideControlPlaneAction does not, because where an existing control plane can go is IBM's upgrade path
	// (UpgradePath), not the list of versions a new cluster can be created with.
	Offered *kubernetesservice.Versions

	// UpgradePath is IBM's upgrade path of this cluster's control plane (kubernetesservice.ListControlPlaneUpgrades
	// through the VersionsCache, cached per identity, cluster and control plane version): the versions the control
	// plane may be updated to, the only ones a request may name. Read only when spec.version is above the control
	// plane's minor, every guard before row 7 passed and no request on record is held (rows 7 and 8); nil otherwise.
	// When it is needed and nil, the decision is NeedsUpgradePath.
	UpgradePath *kubernetesservice.ControlPlaneUpgrades

	// Workers are every worker of the cluster from one ListWorkers call, for the worker skew guard. Read only right
	// before a request; when they are needed and not listed, the decision is NeedsWorkers.
	Workers []kubernetesservice.Worker

	// WorkersListed is true when Workers holds the answer of a ListWorkers call (an empty list then means no workers).
	WorkersListed bool

	// Pools are the Cluster's IBMCloudManagedMachinePools, read together with Workers (from the management cluster's
	// cache, no IBM call), for the BlockedByWorkerSkew message: it names, per pool, how the skewed workers reach the
	// control plane's minor, because under the Manual policy only the owner's spec.rollout.after (or the Automatic
	// policy) replaces them. A worker of an IBM pool none of them manages is named with its IBM pool ID. Optional.
	Pools []ControlPlaneSkewPool

	// Available is status.controlPlaneVersion.available as this reconcile leaves it: the minors above the control
	// plane's that IBM's upgrade path lists for the cluster (upgradeMinors). The True VersionUpToDate message names
	// them, so that an available update is visible while the condition stays True; nil or empty names nothing.
	// Optional.
	Available []string

	// AvailablePatch is status.controlPlaneVersion.availablePatch as this reconcile leaves it: the newest fix pack of
	// the control plane's minor that IBM's upgrade path lists above the control plane's version (upgradePatch), in
	// IBM's form such as "1.37.2_1530". The True VersionUpToDate message names it; IBM applies it itself, so it never
	// changes the decision. "" names nothing. Optional.
	AvailablePatch string

	// UpgradePathProblem says why this reconcile could not read IBM's upgrade path for status (reconcileAvailableVersions):
	// a clause such as "CAPIBM cannot read IBM's upgrade path for IBM cluster <id> at <URL>: IBM answered HTTP 404"
	// (upgradePathUnreadable). The True VersionUpToDate message names it (upgradePathNote), because Available and
	// AvailablePatch then keep their last values, and an empty status.controlPlaneVersion.available would otherwise
	// read as "IBM lists nothing newer" while the admission webhook rejects every raise of spec.version for it. "" when
	// the path was read or not asked for. It never changes the decision. Optional.
	UpgradePathProblem string

	// CARotateAfter is spec.certificateAuthority.rotateAfter (the zero time when unset); the BlockedByCARotation message
	// of row 4 says from it what finishes a rotation IBM waits on (caRotationNextStep). Optional.
	CARotateAfter time.Time

	// CARotation is status.certificateAuthority.rotation, the record of the CA rotation CAPIBM drives; with
	// CARotateAfter it tells whether CAPIBM drives the rotation IBM waits on (caRotationNextStep). Optional.
	CARotation controlplanev1.CertificateAuthorityRotation

	// Now is the caller's clock reading. Required.
	Now time.Time
}

// ControlPlaneSkewPool is one IBMCloudManagedMachinePool of the Cluster as the BlockedByWorkerSkew message names it.
type ControlPlaneSkewPool struct {
	// Name is the IBMCloudManagedMachinePool's name.
	Name string

	// PoolID is its status.poolID, the IBM pool it manages; "" while it has recorded none (a new pool, or right after
	// clusterctl move until it adopts its IBM pool again): no worker is then known to be its, and while any pool has none,
	// the BlockedByWorkerSkew message calls no IBM pool unmanaged (skewRemedy).
	PoolID string

	// Policy is its spec.workerUpdates.policy; "" means Manual, the API's documented default.
	Policy infrav1.WorkerUpdatePolicy
}

// ControlPlaneAction is DecideControlPlaneAction's answer.
type ControlPlaneAction struct {
	// NeedsUpgradePath is true when spec.version is above the control plane's minor, every guard before row 7 passed,
	// no request on record is held, and UpgradePath is nil: the caller sets UpgradePath from the VersionsCache (IBM's
	// upgrade path of the cluster) and decides again. No other field is set then.
	NeedsUpgradePath bool

	// NeedsWorkers is true when the decision would request the update and WorkersListed is false: the caller lists the
	// workers (one ListWorkers call), sets Workers and WorkersListed, and decides again. No other field is set then. It
	// is never set for a version IBM's upgrade path does not list, or for a request that waits out its grace or
	// refusal, or failed, so those reconciles make no ListWorkers call.
	NeedsWorkers bool

	// RequestUpdate is true when the caller requests the update: first a direct status patch of
	// status.versionUpdateRequest to VersionUpdateRequest, which must succeed, then
	// UpdateControlPlaneVersion(clusterID, UpdateVersion) without force, and VersionUpdateCallOutcome on its answer
	// (row 12 of DecideControlPlaneAction).
	RequestUpdate bool

	// UpdateVersion is the version UpdateControlPlaneVersion sends, UpdateRequestVersion(distribution, desired minor),
	// for example "1.37" or "4.22_openshift" (the minor-only form IBM intends, confirmed by the IKS API team); set with
	// RequestUpdate.
	UpdateVersion string

	// VersionUpdateRequest is the status.versionUpdateRequest to write before the call: this version, now, and the
	// attempts for this version plus one; set with RequestUpdate.
	VersionUpdateRequest controlplanev1.VersionUpdateRequest

	// ClearVersionUpdate is true when status.versionUpdateRequest is removed: the control plane reached its minor (row
	// 2 of DecideControlPlaneAction), or it records a request IBM refused and took nothing for (a Held answer,
	// heldRefusal) and the decision no longer keeps that refusal, because IBM's state now shows the hold or something
	// else decides.
	ClearVersionUpdate bool

	// UpdatePending is true while IBM shows a control plane update (IsVersionUpdatePending), a requested minor or a
	// patch IBM applies on its own: the caller polls at versionUpdatePoll and makes no call.
	UpdatePending bool

	// UpToDate is the VersionUpToDate condition (type, status, reason, message; the caller sets it with
	// util/conditions, which keeps the transition time). It is Unknown with the reason UnparsableVersion when IBM's
	// masterKubeVersion does not parse; no other field is set then.
	UpToDate metav1.Condition

	// RollingOut is the RollingOut contract condition. Its Type is empty, and the caller leaves the condition as it is,
	// when the decision does not know whether a control plane update is in progress (an unparsable masterKubeVersion).
	RollingOut metav1.Condition

	// RecheckAt is when the decision may change without any watched change: the end of VersionUpdatePendingGrace
	// (UpgradePending), the resend time of a kept PermissionDenied refusal or of a canceled update (UpgradeCanceled), or
	// the end of controlPlaneHeldRetry after a Held answer. The zero time means the caller's own interval.
	RecheckAt time.Time

	// AcceptedTime is set when IBM shows the update of status.versionUpdateRequest pending, with a target on the
	// requested minor (requestInFlight), while the record has no acceptedTime yet (row 1): the caller writes it to
	// status.versionUpdateRequest.acceptedTime, so that a control plane that later falls back to the old minor counts
	// as a failed update even when the answer to the request itself was lost. The zero time otherwise.
	AcceptedTime metav1.Time
}

// controlPlaneVersions holds the parsed versions of a ControlPlaneVersionInput.
type controlPlaneVersions struct {
	// desired is the minor of spec.version.
	desired ibmversion.Minor
	// controlPlane is IBM's masterKubeVersion without the " (pending)" marker, the form every message uses, so the
	// marker never reaches status.
	controlPlane ibmversion.Version
	// marked is true when masterKubeVersion carried the " (pending)" marker.
	marked bool
	// observed is the control plane's minor, parsed from masterKubeVersion.
	observed ibmversion.Minor
	// controlPlaneParsed is true when masterKubeVersion parsed; controlPlane, marked and observed are meaningful only
	// then.
	controlPlaneParsed bool
	// requested is the minor of status.versionUpdateRequest.version; meaningful only when requestedOK.
	requested ibmversion.Minor
	// requestedOK is true when status.versionUpdateRequest names a version.
	requestedOK bool
}

// DecideControlPlaneAction decides the control plane minor update by the rows below, in this order (the code and its
// tests cite the row numbers; the failure rows, the refusal row and row 9 are out of numeric order on purpose, see
// below):
//
//   - IBM's masterKubeVersion does not parse (every form IBM was seen to report parses, the pending
//     "<actual> --> <desired> (pending)" included, but a form the parser does not know is still possible): CAPIBM
//     cannot tell which minor the control plane runs, so VersionUpToDate is Unknown with the reason
//     UnparsableVersion and the version IBM reported, nothing is requested, and RollingOut is left as it is. A
//     True of an earlier reconcile would claim a minor CAPIBM no longer knows.
//   - Row F. IBM reports a failed control plane update (IsVersionUpdateFailed) and the control plane is not on
//     spec.version:
//     UpgradeFailed, terminal: only IBM can repair it, so the message asks for an IBM support case and nothing is
//     requested while IBM reports it. It comes before row 1 because IBM may keep showing the update as pending after it
//     failed. On spec.version a reported failure (of a patch IBM applied, for example) cannot concern an update of
//     CAPIBM's, so row 3 decides and its True message names the failure: the condition means "observed minor =
//     spec.version", and no request is made on spec.version anyway.
//   - Row C. IBM reports a canceled control plane update (IsVersionUpdateCanceled) and the control plane is not on
//     spec.version:
//     UpgradeCanceled, naming what the user must fix (admission webhooks; on OpenShift also ClusterOperators with
//     Upgradeable=False) and when CAPIBM sends the update again, VersionUpdateResendAfter after the canceled request.
//     It does not hold a request sent less than VersionUpdatePendingGrace ago (row 10 reports it), and once the resend
//     time has passed the rows below request the update again. Without a request of CAPIBM's for this version on record
//     (IBM canceled an update of its own) the rows below request it at once.
//   - Row 1. IBM shows an update (IsVersionUpdatePending: " (pending)", state updating, masterState updating outside a
//     CA rotation step (IsControlPlaneRefreshingForCA; row 4 decides then), or targetVersion above the control plane,
//     including a patch IBM applies on its own) and reports no failed or canceled update (rows F and C; IBM may keep
//     its pending markers after either, and neither runs): wait, RollingOut=True VersionUpdateInProgress naming the
//     target. The update is the one status.versionUpdateRequest records only when IBM's target (the <desired> of
//     "<actual> --> <desired> (pending)", else targetVersion) is on the requested minor; when the record has no
//     acceptedTime yet, the decision then sets AcceptedTime: IBM took the request. Any other update (an IBM patch of
//     the old minor, or masterState updating without a target on the requested minor) records nothing, since row 11
//     would take its end for a failure of CAPIBM's request, and a refusal of that request that CurrentUpToDate holds is
//     kept.
//   - Row 2. status.versionUpdateRequest names a minor the control plane reached, or another minor than spec.version
//     while the control plane runs spec.version (the spec was set back after a failed update): clear it, continue.
//   - Row 3. The control plane runs the minor of spec.version: UpToDate, whatever patch IBM runs, mentioning an
//     end of support within 45 days, for state unsupported that IBM no longer supports the minor, and a failure IBM
//     reports (IsVersionUpdateFailed) with the IBM support case it needs. This row is
//     checked before the guards below because they only block an update, and UpToDate means "observed minor =
//     spec.version"; a CA rotation or a cluster state must not make an up-to-date control plane look outdated.
//   - Row 4. A CA rotation before rotation_complete, or a CA rotation status CAPIBM does not know
//     (CARotationBlocksVersionUpdate, fail safe): BlockedByCARotation, with a message for the step IBM reports
//     (caRotationBlockMessage); for ready_for_rotation it names what finishes the rotation (CAPIBM, while
//     spec.certificateAuthority.rotateAfter asks for it).
//   - Row 5. A state in VersionUpdateBlockedStates, or a masterState IBM takes no update in
//     (ControlPlaneAcceptsUpdate): in practice a control plane IBM still deploys; a control plane IBM refreshes
//     (refused with 400 Ef9cc) is decided earlier, by row 4 during a CA rotation step and by row 1 otherwise:
//     BlockedByClusterState. IBM's control plane health never blocks (Confirmed by the IKS API team, 2026-11-23: it
//     does not mean that the control plane is unusable).
//     unsupported, scaled_down and update_canceled are not blocked: IBM accepts an update in all three.
//   - Row 6. spec.version below the control plane's minor: DowngradeNotAllowed (IBM cannot roll back).
//   - Held. status.versionUpdateRequest is for this version and CurrentUpToDate holds IBM's Held answer to it
//     (heldRefusal: a CA rotation in progress, 409 E27fd, or a control plane that is not deployed, 400 Ef9cc), while
//     this GetCluster does not show that state: keep it, no call, until controlPlaneHeldRetry after the request; then
//     request again as the same attempt, because IBM took nothing. The record of a Held answer lives only as long as
//     its condition: every other decision drops it (ControlPlaneAction.ClearVersionUpdate), so the grace and failure
//     rows (10 and 11) never hold a request IBM never took.
//   - Refusal. status.versionUpdateRequest is for this version and CurrentUpToDate holds IBM's terminal answer to it,
//     written for this generation and recognized by its message prefix (refusal): keep it, no call; a PermissionDenied
//     until VersionUpdateResendAfter after the refused request, a version-skip refusal until the spec changes.
//   - Row 10. Requested, or taken by IBM, less than VersionUpdatePendingGrace ago: UpgradePending, no call.
//   - Row 11. IBM took the request (status.versionUpdateRequest.acceptedTime), nothing is pending and the control plane
//     is still on the old minor: the update failed at IBM, which returns such a control plane to its previous version.
//     UpgradeFailed, terminal, no call ever again for this version (Confirmed by the IKS API team, 2026-11-23: a failed
//     update cannot be fixed without IBM, do not retry). The message says how to request it again once IBM has repaired
//     the control plane:
//     set spec.version back to the control plane's minor (row 2 clears the record), then raise it again.
//   - Path numbering. IBM's upgrade path (UpgradePath) lists a version numbered for the other product
//     (upgradePathNumbering; a guard: IBM was observed on IBM Cloud 2026-11-29 to send OpenShift's numbers for
//     OpenShift): IBMAPIError, CAPIBM cannot read the path, and nothing is requested from it.
//   - Row 7. IBM's upgrade path for the cluster (UpgradePath) does not list spec.version but lists a minor between the
//     control plane's and spec.version, below spec.version in IBM's order of minors (belowInIBMOrder: OpenShift 4.23 is
//     not on the way from 4.22 to 5.0): VersionSkipNotAllowed, naming the listed minors to set first.
//   - Row 8. IBM's upgrade path does not list spec.version, and no listed minor lies below it: VersionNotAvailable,
//     naming what IBM lists (often nothing: a control plane on the newest version).
//   - Row 9. A worker further below the target than IBM allows, counted in IBM's order of minors, where OpenShift 5.0
//     is one minor above 4.22 (skewedWorkers, workerMinorSkewed, MinorsApart); across a major IBM has not placed,
//     below the control plane's minor (CAPIBM's own default): BlockedByWorkerSkew (never force; skewMessage). The
//     message names, pool by pool, how the skewed workers reach the control plane's minor (skewRemedy): under the
//     Manual policy, which holds minors, only through the owner's spec.rollout.after or the Automatic policy.
//   - Row 12. Otherwise: request the update (RequestUpdate). After the rows above, a request on record that gets here
//     is one IBM never took (the call failed in transit, or its answer was lost and IBM shows nothing), one whose
//     refusal or cancellation reached its resend time, or one for another version.
//
// Rows 7 and 8 come after the rows that hold a request (Held, refusal, 10, 11) because they need IBM's upgrade path,
// which costs a call (through the VersionsCache), and they protect only a request: a request on record was sent for a
// version the path listed then, and the hold rows send nothing, so a reconcile that holds a request asks IBM for
// nothing, and a request IBM took and that then failed is reported as failed (row 11) whatever IBM lists now. They are
// evaluated again before every request, so no request ever names a version the path does not list. Row 9 comes last
// for the same reason: it needs a ListWorkers call and protects only a request.
//
// Parameters:
//   - in: the observation; see ControlPlaneVersionInput.
//
// It returns an error naming the field when in is invalid: a missing input, or a spec.version or
// status.versionUpdateRequest.version that does not parse; no IBM call is then made.
func DecideControlPlaneAction(in ControlPlaneVersionInput) (ControlPlaneAction, error) {
	v, err := in.parse()
	if err != nil {
		return ControlPlaneAction{}, err
	}
	_, held := in.heldRefusal()
	if !v.controlPlaneParsed {
		return ControlPlaneAction{UpToDate: in.unparsableControlPlaneCondition(v), ClearVersionUpdate: held}, nil
	}
	failure, failed := IsVersionUpdateFailed(in.Cluster)
	if failed && v.desired != v.observed {
		return in.decideFailed(v, failure, held), nil
	}
	if canceled, ok := in.decideCanceled(v, held); ok {
		return canceled, nil
	}
	// A failed or canceled update is not in progress, whatever pending markers IBM keeps after it (IBM shows them while
	// its desired version differs from the running one, and nothing says that a failure or a cancellation clears it):
	// row 1 would wait for it forever, and a canceled update would never be sent again.
	_, canceled := IsVersionUpdateCanceled(in.Cluster)
	if !failed && !canceled && IsVersionUpdatePending(in.Cluster) {
		return in.decidePending(v, held), nil
	}
	action := ControlPlaneAction{
		// A Held record is dropped unless the decision keeps its refusal (holdRequest) or replaces it (row 12).
		ClearVersionUpdate: v.requestedOK && (v.requested.Compare(v.observed) <= 0 || v.desired == v.observed) || held,
		RollingOut:         controlPlaneRollingOut(false, ""),
	}
	if v.desired == v.observed {
		action.UpToDate = in.upToDateCondition(v)
		return action, nil
	}
	target := v.desired.String()
	switch {
	case CARotationBlocksVersionUpdate(in.Cluster.CARotationStatus):
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			caRotationBlockMessage(in.Cluster, target, in.CARotateAfter, in.CARotation, in.Now))
		return action, nil
	case slices.Contains(VersionUpdateBlockedStates(), in.Cluster.State):
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			fmt.Sprintf("IBM cluster state %s does not allow a control plane update; the update to %s waits", in.Cluster.State, target))
		return action, nil
	case !ControlPlaneAcceptsUpdate(in.Cluster):
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			fmt.Sprintf("IBM reports masterState %s for cluster %s; IBM takes no control plane update while it refreshes or deploys "+
				"the control plane, so the update to %s waits", in.Cluster.ControlPlaneState, in.Cluster.ID, target))
		return action, nil
	}
	if condition, ok := in.specProblem(v); ok {
		// Row 6: the spec asks for something IBM cannot do.
		action.UpToDate = condition
		return action, nil
	}
	return in.decideUpdate(v, action), nil
}

// decideFailed decides row F: IBM reports a failed control plane update while the control plane is not on spec.version.
// Only IBM can repair it (Confirmed by the IKS API team, 2026-11-23), so the condition asks for a support case, nothing
// is requested, and status.versionUpdateRequest is kept as the record of what CAPIBM asked for, unless it records a
// request IBM held (a Held answer: IBM took nothing, so the failure is not of that request, and the record is dropped
// as by every row but the Held row). It names the update CAPIBM requested for spec.version when IBM took one; otherwise
// a control plane update, or a deployment of the control plane for masterState deploy_failed, which IBM reports for any
// control plane deployment.
//
// Parameters:
//   - v: the parsed versions.
//   - failure: the field and value that report the failure (IsVersionUpdateFailed), for example "cluster state
//     update_failed".
//   - held: heldRefusal holds: status.versionUpdateRequest records a request IBM held and took nothing for.
func (in ControlPlaneVersionInput) decideFailed(v controlPlaneVersions, failure string, held bool) ControlPlaneAction {
	update := "a control plane update"
	switch {
	case v.requestedOK && v.requested == v.desired && !held:
		update = "the control plane update to " + v.requested.String()
	case strings.HasSuffix(strings.ToLower(failure), "deploy_failed"):
		update = "a deployment of the control plane"
	}
	id := in.Cluster.ID
	return ControlPlaneAction{
		RollingOut:         controlPlaneRollingOut(false, ""),
		ClearVersionUpdate: held,
		UpToDate: controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			fmt.Sprintf("IBM reports that %s of IBM cluster %s failed (%s); the control plane runs %s. Only IBM can repair "+
				"it: IBM is notified, and if it persists for more than a day, open an IBM support case for cluster %s. "+
				"CAPIBM requests no control plane update while IBM reports the failure", update, id, failure, v.controlPlane, id)),
	}
}

// decideCanceled decides row C: IBM canceled a control plane update and the control plane is not on spec.version. ok is
// false, and the rows after it decide, when IBM reports no cancellation, the control plane runs spec.version,
// spec.version is below the control plane's minor (row 6 reports that), no request of CAPIBM's for spec.version is on
// record (the request rows then send one) or the one on record is a request IBM held and took nothing for (a Held
// answer: the request rows hold it for controlPlaneHeldRetry and then send it again), the request on record was sent
// less than VersionUpdatePendingGrace ago (IBM may not have left the canceled state yet), or its resend time has passed
// (the request rows send it again).
//
// Parameters:
//   - v: the parsed versions.
//   - held: heldRefusal holds: status.versionUpdateRequest records a request IBM held and took nothing for.
func (in ControlPlaneVersionInput) decideCanceled(v controlPlaneVersions, held bool) (ControlPlaneAction, bool) {
	where, canceled := IsVersionUpdateCanceled(in.Cluster)
	if !canceled || held || v.desired == v.observed || in.VersionUpdateRequest.Version != UpdateRequestVersion(in.Distribution, v.desired) {
		return ControlPlaneAction{}, false
	}
	if _, problem := in.specProblem(v); problem {
		return ControlPlaneAction{}, false
	}
	requested := in.VersionUpdateRequest.LastRequestTime.Time
	resend := requested.Add(VersionUpdateResendAfter)
	if in.Now.Before(requested.Add(VersionUpdatePendingGrace)) || !in.Now.Before(resend) {
		return ControlPlaneAction{}, false
	}
	blockers := "admission webhooks of the cluster that fail or time out"
	if in.Distribution == controlplanev1.DistributionOpenShift {
		blockers += ", or ClusterOperators with Upgradeable=False (oc get clusteroperators)"
	}
	return ControlPlaneAction{
		RollingOut: controlPlaneRollingOut(false, ""),
		RecheckAt:  resend,
		UpToDate: controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason,
			fmt.Sprintf("IBM canceled the control plane update to %s of IBM cluster %s (%s), because the cluster was not healthy "+
				"enough for it; the control plane still runs %s. Fix what blocks the update first: %s. CAPIBM requests the update "+
				"again at %s", v.desired, in.Cluster.ID, where, v.controlPlane, blockers, bindingTime(resend))),
	}, true
}

// parse validates in and parses its versions. CAPIBM's own inputs (spec.version, status.versionUpdateRequest) are
// validated first and fail with an error. IBM's masterKubeVersion is parsed last: when it does not parse, the result
// has controlPlaneParsed false and no error, because that is IBM's answer, which DecideControlPlaneAction reports as a
// condition.
func (in ControlPlaneVersionInput) parse() (controlPlaneVersions, error) {
	switch {
	case bindingClusterType(in.Distribution) == "":
		return controlPlaneVersions{}, fmt.Errorf("ControlPlaneVersionInput.Distribution is %q; want %q or %q", in.Distribution,
			controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift)
	case in.Cluster == nil:
		return controlPlaneVersions{}, errors.New("ControlPlaneVersionInput.Cluster is nil; pass this reconcile's GetCluster answer")
	case in.Now.IsZero():
		return controlPlaneVersions{}, errors.New("ControlPlaneVersionInput.Now is not set; pass the controller clock's current time")
	case in.CurrentUpToDate != nil &&
		in.CurrentUpToDate.Type != controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition:
		return controlPlaneVersions{}, fmt.Errorf("ControlPlaneVersionInput.CurrentUpToDate is a %q condition; pass the object's %s "+
			"condition, or nil when it has none", in.CurrentUpToDate.Type,
			controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	}
	desired, err := ibmversion.ParseMinor(in.DesiredVersion)
	if err != nil {
		return controlPlaneVersions{}, fmt.Errorf("ControlPlaneVersionInput.DesiredVersion (spec.version): %w", err)
	}
	v := controlPlaneVersions{desired: desired}
	if in.VersionUpdateRequest.Version != "" {
		requested, err := ibmversion.Parse(in.VersionUpdateRequest.Version)
		if err != nil {
			return controlPlaneVersions{}, fmt.Errorf("ControlPlaneVersionInput.VersionUpdateRequest.Version (status.versionUpdateRequest.version): %w", err)
		}
		v.requested, v.requestedOK = requested.MinorVersion(), true
	}
	if controlPlane, err := ibmversion.Parse(in.Cluster.ControlPlaneKubeVersion); err == nil {
		v.controlPlane, v.marked, v.observed, v.controlPlaneParsed = controlPlane.WithoutPending(), controlPlane.Pending, controlPlane.MinorVersion(), true
	}
	return v, nil
}

// unparsableControlPlaneCondition returns VersionUpToDate=Unknown for a masterKubeVersion that does not parse. The
// message quotes IBM's value, which stays the same while IBM reports it, so a repeated reconcile writes the same
// condition and no status; the parse error itself is left out, since it only restates the value.
//
// Parameters:
//   - v: the parsed versions; controlPlaneParsed is false.
func (in ControlPlaneVersionInput) unparsableControlPlaneCondition(v controlPlaneVersions) metav1.Condition {
	return metav1.Condition{
		Type:   controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionUnknown,
		Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason,
		Message: fmt.Sprintf("IBM reports control plane version %q for IBM cluster %s, which CAPIBM cannot parse, so it cannot tell "+
			"whether the control plane runs spec.version %s; CAPIBM requests no control plane update until IBM reports a "+
			"version it can parse", in.Cluster.ControlPlaneKubeVersion, in.Cluster.ID, v.desired),
	}
}

// upToDateCondition returns VersionUpToDate=True for a control plane on the minor of spec.version (row 3).
//
// Parameters:
//   - v: the parsed versions.
func (in ControlPlaneVersionInput) upToDateCondition(v controlPlaneVersions) metav1.Condition {
	return metav1.Condition{
		Type:    controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status:  metav1.ConditionTrue,
		Reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
		Message: in.upToDateMessage(v),
	}
}

// specProblem returns the VersionUpToDate condition of a spec.version below the control plane's minor (row 6:
// DowngradeNotAllowed), which IBM can never reach. ok is false for every other spec.version: whether IBM can move the
// control plane to a version above its minor is IBM's upgrade path's to say (pathProblem, rows 7 and 8), and the rows
// that call specProblem before the path is read (row C and row 1) must not guess it. It is pure.
//
// Parameters:
//   - v: the parsed versions.
func (in ControlPlaneVersionInput) specProblem(v controlPlaneVersions) (metav1.Condition, bool) {
	if v.desired.Compare(v.observed) >= 0 {
		return metav1.Condition{}, false
	}
	return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason,
		fmt.Sprintf("spec.version %s is below the control plane's minor %s (IBM version %s); IBM cannot roll a "+
			"control plane back, so set spec.version to %s", v.desired, v.observed, v.controlPlane, v.observed)), true
}

// pathProblem returns the VersionUpToDate condition of a spec.version above the control plane's minor that IBM's
// upgrade path for the cluster does not list (in.UpgradePath, which must be set): VersionSkipNotAllowed when the path
// lists a minor between the control plane's and spec.version (row 7: the user sets that one first), VersionNotAvailable
// otherwise (row 8: IBM lists nothing on the way to spec.version, often nothing at all for a control plane on the
// newest version). ok is false when the path lists the minor of spec.version, whatever patch it lists for it: CAPIBM
// sends the minor and IBM picks the patch (UpdateRequestVersion). It is pure.
//
// A listed minor is on the way to spec.version only when IBM's order of minors puts it below spec.version
// (belowInIBMOrder), not when ibmversion order does: OpenShift 4.22 forks into 4.23 and 5.0, which IBM counts as the
// same distance from 4.22, so a path that lists 4.23 but not 5.0 is VersionNotAvailable for spec.version 5.0. Naming
// 4.23 as the step to take first would move the control plane onto the other branch, from which IBM need not list 5.0
// at all; the message names 4.23 as what IBM lists instead.
//
// Parameters:
//   - v: the parsed versions; desired is above observed.
func (in ControlPlaneVersionInput) pathProblem(v controlPlaneVersions) (metav1.Condition, bool) {
	listed := upgradeMinorList(in.Distribution, v.observed, in.UpgradePath)
	if slices.Contains(listed, v.desired) {
		return metav1.Condition{}, false
	}
	id := in.Cluster.ID
	var before []string
	for _, minor := range listed {
		if belowInIBMOrder(in.Distribution, minor, v.desired) {
			before = append(before, minor.String())
		}
	}
	if len(before) > 0 {
		return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			fmt.Sprintf("IBM's upgrade path for IBM cluster %s lists %s above the control plane's minor %s, not spec.version %s: "+
				"IBM updates a control plane only to a version it lists, so set spec.version to %s first and raise it again once "+
				"the control plane runs it", id, minorNames(listed), v.observed, v.desired, oneOf(before))), true
	}
	return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
		fmt.Sprintf("IBM's upgrade path for IBM cluster %s does not list %s %s for its control plane, which runs %s (IBM lists: %s); "+
			"CAPIBM requests only a version IBM lists, and status.controlPlaneVersion.available shows them",
			id, controlPlaneProduct(in.Distribution), v.desired, v.controlPlane, minorNames(listed))), true
}

// upToDateMessage is the message of VersionUpToDate=True: the IBM version the control plane runs, and, when they apply,
// a failure IBM reports (failureNote), that IBM no longer supports the minor (state unsupported) or ends its support
// within 45 days (supportNote), the control plane patch IBM lists and applies itself (patchNote), the newer minors
// IBM's upgrade path lists (availableNote), and that CAPIBM cannot read that path (upgradePathNote).
//
// Parameters:
//   - v: the parsed versions.
func (in ControlPlaneVersionInput) upToDateMessage(v controlPlaneVersions) string {
	return fmt.Sprintf("the control plane runs %s, minor %s as spec.version asks; IBM applies control plane patches itself",
		v.controlPlane, v.observed) + in.failureNote() + in.supportNote(v) + patchNote(in.AvailablePatch) +
		availableNote(in.Available) + upgradePathNote(in.UpgradePathProblem)
}

// upgradePathNote returns the part of the True VersionUpToDate message that says CAPIBM cannot read IBM's upgrade
// path for the cluster (ControlPlaneVersionInput.UpgradePathProblem), or "" when it could. The condition stays True:
// the control plane runs the minor the spec asks for. The note is what tells "IBM lists nothing newer" from "CAPIBM
// could not ask", which status.controlPlaneVersion.available alone cannot, so that an operator whose raise of
// spec.version the admission webhook rejects sees why the list is empty or old. It carries no time and no incident ID,
// so the same failure gives the same message.
//
// Parameters:
//   - problem: ControlPlaneVersionInput.UpgradePathProblem.
func upgradePathNote(problem string) string {
	if problem == "" {
		return ""
	}
	return "; " + problem + ", so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values"
}

// failureNote returns the part of the True VersionUpToDate message about a failed control plane update or deployment
// that IBM reports while the control plane runs spec.version (IsVersionUpdateFailed; a failed patch IBM applied, for
// example), or "" when IBM reports none. The condition stays True, because the control plane runs the minor the spec
// asks for and CAPIBM requests nothing then; the note says that only IBM can repair it and when to open a support case,
// as row F does.
func (in ControlPlaneVersionInput) failureNote() string {
	failure, failed := IsVersionUpdateFailed(in.Cluster)
	if !failed {
		return ""
	}
	return fmt.Sprintf("; IBM reports a failed control plane update or deployment (%s), which only IBM can repair: IBM is "+
		"notified, and if it persists for more than a day, open an IBM support case for cluster %s", failure, in.Cluster.ID)
}

// supportNote returns the part of the True VersionUpToDate message about the end of IBM's support of the control
// plane's minor: that IBM no longer supports it (state unsupported), or the end of support when it is less than 45 days
// away or cannot be parsed; "" otherwise. Where it names the version to update to, it names the minors IBM's upgrade
// path lists for the cluster (ControlPlaneVersionInput.Available), never a minor CAPIBM computes, because after
// OpenShift 4.22 both 4.23 and 5.0 follow.
//
// Parameters:
//   - v: the parsed versions.
func (in ControlPlaneVersionInput) supportNote(v controlPlaneVersions) string {
	if in.Cluster.State == clusterStateUnsupported {
		if len(in.Available) == 0 {
			return fmt.Sprintf("; IBM no longer supports %s: raise spec.version once IBM's upgrade path for this cluster "+
				"lists a newer version (status.controlPlaneVersion.available)", v.observed)
		}
		return fmt.Sprintf("; IBM no longer supports %s: raise spec.version to %s, which IBM's upgrade path for this "+
			"cluster lists", v.observed, oneOf(in.Available))
	}
	eos := in.Cluster.VersionEOS
	if eos == "" {
		return ""
	}
	end, err := ParseCreatedDate(eos)
	switch {
	case err != nil:
		return fmt.Sprintf("; IBM reports the end of support of %s as %s", v.observed, eos)
	case end.Before(in.Now.Add(controlPlaneEndOfSupportNotice)):
		target := "a version IBM's upgrade path for this cluster lists"
		if len(in.Available) > 0 {
			target = oneOf(in.Available)
		}
		return fmt.Sprintf("; IBM ends support for %s on %s, so plan the update to %s", v.observed,
			end.UTC().Format(time.DateOnly), target)
	default:
		return ""
	}
}

// patchNote returns the part of the True VersionUpToDate message that names the control plane patch IBM's upgrade path
// lists for the cluster above the version the control plane runs (status.controlPlaneVersion.availablePatch), or ""
// when there is none. It only informs: IBM applies control plane patches itself on its own schedule, and CAPIBM never
// requests one.
//
// Parameters:
//   - patch: the patch in IBM's form (ControlPlaneVersionInput.AvailablePatch).
func patchNote(patch string) string {
	if patch == "" {
		return ""
	}
	return fmt.Sprintf("; IBM lists control plane patch %s for this cluster, which IBM applies itself", patch)
}

// availableNote returns the part of the True VersionUpToDate message that names the newer minors IBM's upgrade
// path lists for the cluster (status.controlPlaneVersion.available), or "" when there are none. It only informs: the
// condition stays True because the control plane runs the minor the spec asks for, and the control plane changes only
// when the user raises spec.version.
//
// Parameters:
//   - available: the newer minors, MAJOR.MINOR in ascending order (ControlPlaneVersionInput.Available).
func availableNote(available []string) string {
	if len(available) == 0 {
		return ""
	}
	return fmt.Sprintf("; update available: IBM's upgrade path for this cluster lists %s; raise spec.version to update",
		strings.Join(available, ", "))
}

// oneOf names versions as a choice: "1.37" for one, "one of 4.23, 5.0" for more.
//
// Parameters:
//   - versions: the names, in the order to name them; at least one.
func oneOf(versions []string) string {
	if len(versions) == 1 {
		return versions[0]
	}
	return "one of " + strings.Join(versions, ", ")
}

// noMinorListed names an empty list of minors in a message.
const noMinorListed = "none"

// minorNames names minors for a message, ascending as given: "1.37", "4.23, 5.0", or noMinorListed.
//
// Parameters:
//   - minors: the minors.
func minorNames(minors []ibmversion.Minor) string {
	if len(minors) == 0 {
		return noMinorListed
	}
	names := make([]string, 0, len(minors))
	for _, minor := range minors {
		names = append(names, minor.String())
	}
	return strings.Join(names, ", ")
}

// maxAvailableVersions is the MaxItems bound of status.controlPlaneVersion.available. IBM's upgrade path
// lists one or two minors (two where IBM's versions fork, after OpenShift 4.22), so the bound is never reached in
// practice; should it be, the nearest minors are kept, because an upgrade starts with them.
const maxAvailableVersions = 16

// maxAvailableVersionLength is the items MaxLength bound of status.controlPlaneVersion.available. A minor
// whose MAJOR.MINOR is longer is left out, because the API server would refuse the whole status write for it.
const maxAvailableVersionLength = 8

// maxAvailablePatchLength is the MaxLength bound of status.controlPlaneVersion.availablePatch. A patch whose IBM
// form is longer is not reported, because the API server would refuse the whole status write for it.
const maxAvailablePatchLength = 64

// upgradeVersions returns the versions of IBM's upgrade path as IBM versions of distribution d, with the "_openshift"
// suffix for OpenShift, the form of every other IBM version CAPIBM reads and writes: IBM's path entries carry their
// numbers without the suffix, and the distribution, not the entry's flavor, says which product it is. Observed on IBM
// Cloud 2026-11-29 (eu-de, ROKS 4.21.35_1537_openshift, bx2.4x16): a ROKS control plane's entries carry OpenShift's
// numbers ({4, 22, 16, build 1526}) and flavor "openshift"; IKS entries carry flavor null. A path whose numbers belong
// to the other product is still refused before this is called (upgradePathNumbering), so that it would be reported
// instead of read as "nothing listed". nil gives nil. It is pure.
//
// Parameters:
//   - d: spec.distribution.
//   - path: IBM's upgrade path; may be nil.
func upgradeVersions(d controlplanev1.Distribution, path *kubernetesservice.ControlPlaneUpgrades) []ibmversion.Version {
	if path == nil {
		return nil
	}
	versions := make([]ibmversion.Version, 0, len(path.Versions))
	for _, entry := range path.Versions {
		versions = append(versions, ibmversion.Version{Major: entry.Major, Minor: entry.Minor, Patch: entry.Patch,
			Build: entry.Build, HasFixPack: true, OpenShift: d == controlplanev1.DistributionOpenShift})
	}
	return versions
}

// upgradePathNumbering returns what makes IBM's upgrade path unreadable for a control plane of distribution d, or ""
// when nothing does: an entry numbered for the other product, a 1.x entry for an OpenShift control plane or another
// major than 1 for a Kubernetes control plane, the same split the API's distribution rule makes for spec.version. Such
// an entry cannot be mapped to a version of the control plane's product: under an OpenShift 4.22 control plane a 1.35
// entry would be dropped as "below the control plane's minor", and the path would silently read as "IBM lists nothing
// newer". IBM sends OpenShift's numbers for an OpenShift control plane (observed on IBM Cloud 2026-11-29, eu-de, ROKS
// 4.21.35_1537_openshift, bx2.4x16; see kubernetesservice.ControlPlaneUpgradeVersion), so this check is a guard against
// an answer IBM was never seen to send: the decision reports it (IBMAPIError) and requests nothing, and the True
// message names it (upgradePathNote). The text completes "IBM's upgrade path ...", for example "lists
// 1.35.2_1520 (openshift), and CAPIBM reads the path of a Red Hat OpenShift control plane only as OpenShift versions
// (not 1.x)". It is pure.
//
// Parameters:
//   - d: spec.distribution.
//   - path: IBM's upgrade path; nil gives "".
func upgradePathNumbering(d controlplanev1.Distribution, path *kubernetesservice.ControlPlaneUpgrades) string {
	if path == nil {
		return ""
	}
	openShift := d == controlplanev1.DistributionOpenShift
	want := "Kubernetes 1.x versions"
	if openShift {
		want = "OpenShift versions (not 1.x)"
	}
	for _, entry := range path.Versions {
		if kubernetesNumbered := entry.Major == 1; kubernetesNumbered == openShift {
			return fmt.Sprintf("lists %s, and CAPIBM reads the path of a %s control plane only as %s", entry, controlPlaneProduct(d), want)
		}
	}
	return ""
}

// upgradePathUnreadable returns the clause a message uses for a failed read of IBM's upgrade path: "CAPIBM cannot read
// IBM's upgrade path for IBM cluster <id> at <URL>: <IBM's answer>". The URL is the one the request went to when the
// error names it (kubernetesservice.UpgradePathError), because the GraphQL API's host follows the configured service
// URL (public by default, a private service endpoint only when configured), so the operator sees which of the hosts
// they configured, or which proxy, refused or could not be reached. The answer is upgradePathAnswer's, stable for the
// same failure. It is pure.
//
// Parameters:
//   - clusterID: the IBM cluster ID.
//   - err: the error of the read.
func upgradePathUnreadable(clusterID string, err error) string {
	at := ""
	var pathErr *kubernetesservice.UpgradePathError
	if errors.As(err, &pathErr) && pathErr.URL != "" {
		at = " at " + pathErr.URL
	}
	return fmt.Sprintf("CAPIBM cannot read IBM's upgrade path for IBM cluster %s%s: %s", clusterID, at, upgradePathAnswer(err))
}

// upgradeMinorList returns the minors above the control plane's minor that IBM's upgrade path lists, ascending and each
// once, for rows 7 and 8. Entries on the control plane's own minor (a control plane patch) or below it are left out:
// they are no minor update. It is pure.
//
// Parameters:
//   - d: spec.distribution.
//   - controlPlane: the control plane's minor.
//   - path: IBM's upgrade path; nil gives nil.
func upgradeMinorList(d controlplanev1.Distribution, controlPlane ibmversion.Minor, path *kubernetesservice.ControlPlaneUpgrades) []ibmversion.Minor {
	var minors []ibmversion.Minor
	for _, version := range upgradeVersions(d, path) {
		if minor := version.MinorVersion(); minor.Compare(controlPlane) > 0 {
			minors = append(minors, minor)
		}
	}
	slices.SortFunc(minors, ibmversion.Minor.Compare)
	return slices.Compact(minors)
}

// upgradeMinors returns the minors above the control plane's minor that IBM's upgrade path lists, MAJOR.MINOR in
// ascending order and each once, for status.controlPlaneVersion.available (availableMinorNames bounds them). A new
// major counts as any other minor: the path, not CAPIBM, says which comes next. It is pure.
//
// Parameters:
//   - d: spec.distribution.
//   - controlPlane: the control plane's minor.
//   - path: IBM's upgrade path; nil gives nil.
func upgradeMinors(d controlplanev1.Distribution, controlPlane ibmversion.Minor, path *kubernetesservice.ControlPlaneUpgrades) []string {
	return availableMinorNames(upgradeMinorList(d, controlPlane, path))
}

// upgradePatch returns the newest fix pack of the control plane's minor that IBM's upgrade path lists above the version
// the control plane runs, in IBM's form ("1.37.2_1530", "4.22.17_1540_openshift"), for
// status.controlPlaneVersion.availablePatch; "" when the path lists none, or the control plane's version names no fix
// pack. IBM's path lists the newer patches of the control plane's own minor next to the minors above it, so an entry on
// that minor above the version it runs is such a patch.
// Confirmed by the IKS API team (2026-11-28): "possibleUpgrades lists newer patch of own minor". The patch is reported
// only; CAPIBM never requests it, because IBM applies control plane patches itself. It is pure.
//
// Parameters:
//   - d: spec.distribution.
//   - controlPlane: the version the control plane runs, without the " (pending)" marker.
//   - path: IBM's upgrade path; nil gives "".
func upgradePatch(d controlplanev1.Distribution, controlPlane ibmversion.Version, path *kubernetesservice.ControlPlaneUpgrades) string {
	var newest ibmversion.Version
	found := false
	for _, version := range upgradeVersions(d, path) {
		if version.MinorVersion() != controlPlane.MinorVersion() {
			continue
		}
		if newer, err := version.CompareFixPack(controlPlane); err != nil || newer <= 0 {
			continue
		}
		if !found {
			newest, found = version, true
			continue
		}
		if newer, err := version.CompareFixPack(newest); err == nil && newer > 0 {
			newest = version
		}
	}
	if !found || len(newest.String()) > maxAvailablePatchLength {
		return ""
	}
	return newest.String()
}

// keptPatch returns an earlier status.controlPlaneVersion.availablePatch while it is still a patch of the control
// plane's minor above the version the control plane runs: the value a reconcile keeps when IBM cannot be asked, without
// a patch IBM has applied since.
// A value that does not parse is dropped; only CAPIBM writes the field. It is pure.
//
// Parameters:
//   - kept: status.controlPlaneVersion.availablePatch as the reconcile read it.
//   - controlPlane: the version the control plane runs, without the " (pending)" marker.
func keptPatch(kept string, controlPlane ibmversion.Version) string {
	if kept == "" {
		return ""
	}
	patch, err := ibmversion.Parse(kept)
	if err != nil || patch.Pending || patch.MinorVersion() != controlPlane.MinorVersion() {
		return ""
	}
	if newer, err := patch.CompareFixPack(controlPlane); err != nil || newer <= 0 {
		return ""
	}
	return kept
}

// keptNewerMinors returns the entries of an earlier status.controlPlaneVersion.available that are still above the
// control plane's minor, in the same form as upgradeMinors. It is the list a reconcile keeps when IBM cannot be asked:
// the last answer, without the minors the control plane has reached since, which are no longer an update. An entry that
// does not parse is dropped; only CAPIBM writes the field. It is pure.
//
// Parameters:
//   - kept: status.controlPlaneVersion.available as the reconcile read it.
//   - controlPlane: the control plane's minor.
func keptNewerMinors(kept []string, controlPlane ibmversion.Minor) []string {
	var newer []ibmversion.Minor
	for _, entry := range kept {
		if minor, err := ibmversion.ParseMinor(entry); err == nil && minor.Compare(controlPlane) > 0 {
			newer = append(newer, minor)
		}
	}
	return availableMinorNames(newer)
}

// availableMinorNames sorts minors in ascending order, drops duplicates and names that the API bounds would refuse
// (maxAvailableVersionLength), and returns at most maxAvailableVersions of them, the lowest
// first, as MAJOR.MINOR; nil when none is left.
//
// Parameters:
//   - minors: the minors to name; the slice is sorted in place.
func availableMinorNames(minors []ibmversion.Minor) []string {
	slices.SortFunc(minors, ibmversion.Minor.Compare)
	var names []string
	for _, minor := range slices.Compact(minors) {
		name := minor.String()
		if len(name) > maxAvailableVersionLength {
			continue
		}
		names = append(names, name)
		if len(names) == maxAvailableVersions {
			break
		}
	}
	return names
}

// decidePending decides row 1: IBM shows a control plane update, so CAPIBM waits and reports it.
//
// Parameters:
//   - v: the parsed versions.
//   - held: heldRefusal holds: status.versionUpdateRequest records a request IBM held and took nothing for.
func (in ControlPlaneVersionInput) decidePending(v controlPlaneVersions, held bool) ControlPlaneAction {
	// requestInFlight already requires IBM's target on the requested minor, so for a Held record (IBM took nothing of
	// the request) an update it counts was requested by someone else; row 2 removes the record once the control plane
	// reaches it, and recording its acceptance is right (IBM runs that minor's update).
	inFlight := in.requestInFlight(v)
	// Any other Held record is dropped, so that the grace and failure rows never hold a request IBM never took.
	action := ControlPlaneAction{UpdatePending: true, RollingOut: controlPlaneRollingOut(true, in.pendingMessage(v, inFlight)),
		ClearVersionUpdate: held && !inFlight}
	if inFlight && in.VersionUpdateRequest.AcceptedTime.IsZero() {
		// IBM shows the update CAPIBM requested, so IBM took the request; recorded for row 11 even when the answer to the
		// request itself was lost.
		action.AcceptedTime = metav1.NewTime(in.Now)
	}
	rolling := action.RollingOut.Message
	problem, isProblem := in.specProblem(v)
	refusal, refused := in.refusal()
	switch {
	case inFlight:
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason, rolling)
	case v.desired == v.observed:
		action.UpToDate = in.upToDateCondition(v)
	case isProblem:
		action.UpToDate = problem
	case refused && in.VersionUpdateRequest.Version == UpdateRequestVersion(in.Distribution, v.desired):
		// IBM refused CAPIBM's request and now runs another update (an IBM patch): the refusal still says what the user
		// must fix, and the refusal row reads it back once IBM has finished, so it is kept rather than overwritten.
		action.UpToDate = controlPlaneCondition(refusal.Reason, refusal.Message)
	default:
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			fmt.Sprintf("%s; the update to %s waits until IBM finishes it", rolling, v.desired))
	}
	return action
}

// requestInFlight reports whether the control plane update IBM shows (row 1) is the one status.versionUpdateRequest
// records for spec.version: IBM's target (pendingTarget) is on the requested minor, and the control plane is below that
// minor, or already names it with the " (pending)" marker. Only then does row 1 record that IBM took the request
// (AcceptedTime), so an update IBM runs for another reason, such as a patch of the old minor, or masterState updating
// with no target on the requested minor, is never taken for it: when such an update ended, row 11 would report CAPIBM's
// request as failed at IBM, a terminal condition only IBM support or a spec change clears, for a request IBM may never
// have received.
//
// Parameters:
//   - v: the parsed versions.
func (in ControlPlaneVersionInput) requestInFlight(v controlPlaneVersions) bool {
	if !v.requestedOK || v.requested != v.desired {
		return false
	}
	if v.requested.Compare(v.observed) <= 0 && (v.requested != v.observed || !v.marked) {
		return false
	}
	target, ok := in.pendingTarget()
	return ok && target.MinorVersion() == v.requested
}

// pendingTarget returns the version IBM shows the control plane moving to: the <desired> of the masterKubeVersion form
// "<actual> --> <desired> (pending)" (observed on IBM Cloud for an update requested with updateMaster), else
// targetVersion when it parses. ok is false when neither names a version.
func (in ControlPlaneVersionInput) pendingTarget() (ibmversion.Version, bool) {
	if controlPlane, err := ibmversion.Parse(in.Cluster.ControlPlaneKubeVersion); err == nil {
		if target, ok := controlPlane.PendingTarget(); ok {
			return target, true
		}
	}
	if target, err := ibmversion.Parse(in.Cluster.TargetVersion); err == nil {
		return target, true
	}
	return ibmversion.Version{}, false
}

// pendingMessage names the control plane update IBM shows (row 1: the message names the target, pendingTarget; for an
// IBM patch it says "IBM is applying control plane patch <target>"; without a newer target, the marker or the field
// that reports "updating"). Every version in it is without the " (pending)" marker.
//
// Parameters:
//   - v: the parsed versions.
//   - inFlight: whether the update is the minor CAPIBM requested.
func (in ControlPlaneVersionInput) pendingMessage(v controlPlaneVersions, inFlight bool) string {
	target, ok := in.pendingTarget()
	switch {
	case ok && isNewerIBMVersion(target, v.controlPlane) && target.MinorVersion() == v.observed && !inFlight:
		return fmt.Sprintf("IBM is applying control plane patch %s", target.WithoutPending())
	case ok && isNewerIBMVersion(target, v.controlPlane):
		return fmt.Sprintf("IBM is updating the control plane to %s", target.WithoutPending())
	case v.marked:
		return fmt.Sprintf("IBM shows control plane version %s as pending", v.controlPlane)
	case in.Cluster.State != clusterStateUpdating && in.Cluster.ControlPlaneState == clusterStateUpdating:
		// IBM was observed to report a control plane update in masterState while the cluster state stayed normal, so
		// the field that says "updating" is named, never a cluster state that does not.
		return fmt.Sprintf("IBM is updating the control plane from %s (masterState %s)", v.controlPlane, in.Cluster.ControlPlaneState)
	default:
		return fmt.Sprintf("IBM is updating the control plane from %s (cluster state %s)", v.controlPlane, in.Cluster.State)
	}
}

// decideUpdate decides the rows for a spec.version above the control plane's minor: the rows that hold a request
// already sent (Held, refusal, 10 and 11; holdRequest), IBM's upgrade path (7 and 8; pathProblem), worker skew (9) and
// the request (12). It asks for the upgrade path and the worker listing only when a row needs them, in that order, so
// that a request is never sent for a version the path does not list.
//
// Parameters:
//   - v: the parsed versions.
//   - action: the decision so far (ClearVersionUpdate and RollingOut set).
func (in ControlPlaneVersionInput) decideUpdate(v controlPlaneVersions, action ControlPlaneAction) ControlPlaneAction {
	d := in.Distribution
	version := UpdateRequestVersion(d, v.desired)
	attempts := int32(1)
	if in.VersionUpdateRequest.Version == version {
		if held, ok := in.holdRequest(v, action); ok {
			return held
		}
		attempts = max(in.VersionUpdateRequest.Attempts, 0) + 1
		if _, held := in.heldRefusal(); held {
			// IBM took nothing of the request it held, so the next one is the same attempt: the attempt count says
			// how often IBM was really asked.
			attempts = max(in.VersionUpdateRequest.Attempts, 1)
		}
	}
	// Rows 7 and 8 only now: the upgrade path costs a call (through the VersionsCache), and it decides only whether
	// the request below may go out.
	if in.UpgradePath == nil {
		return ControlPlaneAction{NeedsUpgradePath: true}
	}
	if problem := upgradePathNumbering(d, in.UpgradePath); problem != "" {
		// A path CAPIBM cannot map to the control plane's product is no answer to decide on (IBM was observed to send each
		// product's own numbers, upgradePathNumbering): reported, never read as "nothing listed", and nothing is requested.
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			fmt.Sprintf("CAPIBM cannot read IBM's upgrade path for IBM cluster %s: it %s, so the control plane update to %s waits "+
				"(CAPIBM requests only a version that path lists); CAPIBM reads the path again within the hour",
				in.Cluster.ID, problem, v.desired))
		return action
	}
	if condition, ok := in.pathProblem(v); ok {
		action.UpToDate = condition
		return action
	}
	// Row 9 only now: it costs a ListWorkers call and protects only the request below.
	if !in.WorkersListed {
		return ControlPlaneAction{NeedsWorkers: true}
	}
	if skew := in.skewedWorkers(v); len(skew.ids) > 0 {
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			in.skewMessage(v, skew))
		return action
	}
	action.RequestUpdate, action.UpdateVersion = true, version
	action.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{Version: version, LastRequestTime: metav1.NewTime(in.Now),
		Attempts: attempts}
	action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
		fmt.Sprintf("CAPIBM requests the control plane update from %s to %s", v.controlPlane, v.desired))
	action.RollingOut = controlPlaneRollingOut(true, fmt.Sprintf("CAPIBM requests the control plane update to %s", v.desired))
	return action
}

// holdRequest decides the rows that hold the request status.versionUpdateRequest records for the desired version, while
// IBM shows nothing pending and the control plane is still on the old minor: IBM's Held answer to it, IBM's refusal of
// it, the pending grace (row 10) and the failed update (row 11). ok is false when none of them holds, and the update is
// then requested again: a request IBM held whose hold has passed, a request IBM never took, one whose refusal reached
// its resend time, or one IBM canceled whose resend time row C let pass.
//
// The Held answer is kept until controlPlaneHeldRetry after the request, whatever starts the reconcile: the status
// writes of the request and of its answer enqueue the control plane again at once, and its GetCluster may still not
// show the state IBM refused the request for (a GetCluster older than IBM's state, IBM's empty caCertRotationStatus of
// its error path, or IBM's update check and masterState disagreeing). Without the hold every such reconcile would send
// another request.
//
// Parameters:
//   - v: the parsed versions.
//   - action: the decision so far (ClearVersionUpdate and RollingOut set).
func (in ControlPlaneVersionInput) holdRequest(v controlPlaneVersions, action ControlPlaneAction) (ControlPlaneAction, bool) {
	request := in.VersionUpdateRequest
	requestedAt := request.LastRequestTime.Time
	if held, ok := in.heldRefusal(); ok {
		if until := requestedAt.Add(controlPlaneHeldRetry); in.Now.Before(until) {
			action.UpToDate, action.RecheckAt = controlPlaneCondition(held.Reason, held.Message), until
			action.ClearVersionUpdate = false
			return action, true
		}
		// The hold has passed: request again (as the same attempt, decideUpdate). A Held record has no acceptedTime
		// (IBM took nothing), so the grace and row 11 below would not hold it either.
		return ControlPlaneAction{}, false
	}
	resend := requestedAt.Add(VersionUpdateResendAfter)
	if refusal, ok := in.refusal(); ok {
		// IBM refused the call, so it shows nothing pending, and rows 10 and 11 would report an update IBM never took.
		// A missing role is asked again VersionUpdateResendAfter after the refused request, so that a role granted
		// later takes effect without a spec change; a version skip only after the spec changes.
		kept := controlPlaneCondition(refusal.Reason, refusal.Message)
		switch {
		case refusal.Reason == controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason:
			action.UpToDate = kept
			return action, true
		case in.Now.Before(resend):
			action.UpToDate, action.RecheckAt = kept, resend
			return action, true
		default:
			// The resend time has passed (and with it the grace): request the update again.
			return ControlPlaneAction{}, false
		}
	}
	// The grace runs from the request, or from when IBM took it if that came later (row 1 recorded it).
	seen := requestedAt
	if accepted := request.AcceptedTime.Time; accepted.After(seen) {
		seen = accepted
	}
	if grace := seen.Add(VersionUpdatePendingGrace); in.Now.Before(grace) {
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			fmt.Sprintf("CAPIBM requested the control plane update to %s at %s; waiting for IBM to show it", v.desired,
				bindingTime(requestedAt)))
		action.RollingOut = controlPlaneRollingOut(true, fmt.Sprintf("CAPIBM requested the control plane update to %s", v.desired))
		action.RecheckAt = grace
		return action, true
	}
	if _, canceled := IsVersionUpdateCanceled(in.Cluster); canceled {
		// Row C held this canceled request until its resend time, which has passed: request it again.
		return ControlPlaneAction{}, false
	}
	if !request.AcceptedTime.IsZero() {
		// Row 11: IBM took the update and the control plane is back on the old minor with nothing pending, which is how
		// IBM documents a failed update ("If the update is unsuccessful, the master returns to a deployed state and
		// continues running the previous version"). Only IBM can repair it.
		id := in.Cluster.ID
		action.UpToDate = controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			fmt.Sprintf("IBM took the control plane update to %s of IBM cluster %s at %s, but the control plane still runs %s and IBM "+
				"shows no update in progress: the update failed at IBM, which returns a control plane whose update failed to its "+
				"previous version. Only IBM can repair it: open an IBM support case for cluster %s. CAPIBM does not request "+
				"this update again; to request it once IBM has repaired the control plane, set spec.version to %s and, once "+
				"VersionUpToDate is True, back to %s", v.desired, id, bindingTime(request.AcceptedTime.Time), v.controlPlane,
				id, v.observed, v.desired))
		return action, true
	}
	// IBM never took the request (the call failed in transit, or its answer was lost and IBM shows nothing; IBM shows
	// an update it took at once, as the IKS API team confirmed): request it again.
	return ControlPlaneAction{}, false
}

// refusal returns CurrentUpToDate when it records IBM's terminal answer to UpdateControlPlaneVersion for the current
// generation: a False condition with a Reason that VersionUpdateCallOutcome sets for a Terminal answer. ok is false
// otherwise. The caller has checked that status.versionUpdateRequest is for the desired version, the version that
// answer refused.
//
// A PermissionDenied counts only when its message starts with versionUpdateDeniedPrefix of that version: a 403 to a
// call for an input of this step (the upgrade path or the worker listing) has the same reason
// (controlPlaneInputFailure, controlPlaneUpgradePathFailure), and taking it for IBM's refusal of
// UpdateControlPlaneVersion would keep its message, which names a call that may work again by now, until the resend
// time, instead of rows 10 and 11. A VersionSkipNotAllowed counts only when its message starts with
// versionUpdateSkipPrefix of that version: row 7 writes the same reason from IBM's upgrade path, also while a request
// for spec.version is on record (a request IBM never took, after which the path lists another minor first), and taking
// row 7's condition for IBM's refusal would hold it until the spec changes, without ever reading the path again, even
// once IBM lists spec.version again. The message is the record because status has no field for IBM's answer, as with
// the removal runner's refusalRecord.
func (in ControlPlaneVersionInput) refusal() (metav1.Condition, bool) {
	c := in.CurrentUpToDate
	if c == nil || c.Status != metav1.ConditionFalse || c.ObservedGeneration != in.Generation {
		return metav1.Condition{}, false
	}
	prefix := ""
	switch c.Reason {
	case controlPlanePermissionDeniedReason:
		prefix = versionUpdateDeniedPrefix(in.VersionUpdateRequest.Version)
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason:
		prefix = versionUpdateSkipPrefix(in.VersionUpdateRequest.Version)
	default:
		return metav1.Condition{}, false
	}
	if !strings.HasPrefix(c.Message, prefix) {
		return metav1.Condition{}, false
	}
	return *c, true
}

// heldRefusal returns CurrentUpToDate when it records IBM's Held answer (VersionUpdateCallResult.Held) to the request
// status.versionUpdateRequest records: a False condition with the reason BlockedByCARotation or BlockedByClusterState
// whose message starts with versionUpdateHeldPrefix of that version. ok is false otherwise, and also when
// status.versionUpdateRequest names no version. The message is the record because status has no field for IBM's answer,
// as with refusal. The generation is not compared, unlike refusal: IBM held the request for its own state, which no
// spec change alters, and the version in the message must match the record.
func (in ControlPlaneVersionInput) heldRefusal() (metav1.Condition, bool) {
	c := in.CurrentUpToDate
	if c == nil || c.Status != metav1.ConditionFalse || in.VersionUpdateRequest.Version == "" {
		return metav1.Condition{}, false
	}
	switch c.Reason {
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason:
		if strings.HasPrefix(c.Message, versionUpdateHeldPrefix(in.VersionUpdateRequest.Version)) {
			return *c, true
		}
	}
	return metav1.Condition{}, false
}

// keptVersionSkip reports whether CurrentUpToDate records IBM's version-skip refusal (ClassVersionSkipNotAllowed, whose
// IBM error code is not yet verified against IBM Cloud) of the request that status.versionUpdateRequest records for the
// desired minor: the record the refusal row keeps until the spec changes (holdRequest). The version check is the one
// decideUpdate makes before it asks refusal; refusal tells IBM's refusal apart from row 7's own VersionSkipNotAllowed by
// the message prefix (versionUpdateSkipPrefix), because row 7 can be written while a request for the desired minor is
// on record. It is pure.
//
// Parameters:
//   - v: the parsed versions; controlPlaneParsed is true.
func (in ControlPlaneVersionInput) keptVersionSkip(v controlPlaneVersions) bool {
	if in.VersionUpdateRequest.Version != UpdateRequestVersion(in.Distribution, v.desired) {
		return false
	}
	refusal, ok := in.refusal()
	return ok && refusal.Reason == controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason
}

// offers reports whether IBM offers minor for new clusters of the distribution (the create check, checkVersionOffered).
//
// Parameters:
//   - minor: the requested minor.
func (in ControlPlaneVersionInput) offers(minor ibmversion.Minor) bool {
	for _, offered := range in.offeredVersions() {
		if offered.Major == minor.Major && offered.Minor == minor.Minor {
			return true
		}
	}
	return false
}

// offeredVersions returns IBM's offered versions of the distribution.
func (in ControlPlaneVersionInput) offeredVersions() []kubernetesservice.ReleaseVersion {
	if in.Distribution == controlplanev1.DistributionOpenShift {
		return in.Offered.OpenShift
	}
	return in.Offered.Kubernetes
}

// offeredMinors lists IBM's offered minors of the distribution in ascending order, for the VersionNotAvailable message
// (for example "IBM Cloud does not offer Kubernetes 1.33 (offered: 1.34, 1.35, 1.36, 1.37)").
func (in ControlPlaneVersionInput) offeredMinors() string {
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

// workerSkew is what skewedWorkers found: the workers that block a control plane update, and which rule judged them,
// so that skewMessage names the rule that holds the update.
type workerSkew struct {
	// ids are the IDs of the skewed workers, sorted; empty when no worker blocks the update.
	ids []string
	// uncounted is true when CAPIBM's own default judged a skewed worker: its minor and the target are of different
	// majors, one of them a major IBM has not placed in its order of minors (workerMinorSkewed).
	uncounted bool
	// acrossMajor is true when IBM's rule judged a skewed worker whose minor is of another major than the target, for
	// example a 4.22 worker under an update from 5.0 to 5.1, so that the message says how IBM counts across the major.
	acrossMajor bool
}

// skewedWorkers returns the workers that block the update from the control plane's minor v.observed to v.desired
// (workerMinorSkewed), or whose version does not parse (fail safe: CAPIBM cannot show they are close enough). Deleted
// workers and workers without an actual version yet (provisioning) are left out.
//
// Parameters:
//   - v: the parsed versions; controlPlaneParsed is true and desired is above observed (row 9).
func (in ControlPlaneVersionInput) skewedWorkers(v controlPlaneVersions) workerSkew {
	var skew workerSkew
	for _, w := range in.Workers {
		if w.ActualState == WorkerStateDeleted || w.KubeVersionActual == "" {
			continue
		}
		actual, err := ibmversion.Parse(w.KubeVersionActual)
		if err != nil {
			skew.ids = append(skew.ids, w.ID)
			continue
		}
		minor := actual.MinorVersion()
		skewed, counted := workerMinorSkewed(in.Distribution, v.observed, v.desired, minor)
		if !skewed {
			continue
		}
		skew.ids = append(skew.ids, w.ID)
		switch {
		case !counted:
			skew.uncounted = true
		case minor.Major != v.desired.Major:
			skew.acrossMajor = true
		}
	}
	slices.Sort(skew.ids)
	return skew
}

// skewRemedy says, pool by pool, how the skewed workers come to run the control plane's minor, for the
// BlockedByWorkerSkew message: the workers of an IBMCloudManagedMachinePool under the Automatic policy are replaced by
// CAPIBM; those of one under Manual (also when the policy is omitted) only once the owner sets the pool's
// spec.rollout.after or switches it to Automatic, because the Manual policy holds minors as it holds fix packs; and
// those of an IBM pool no IBMCloudManagedMachinePool manages only by the owner, with IBM's CLI. An IBM pool is called
// unmanaged only while every IBMCloudManagedMachinePool of the Cluster has recorded its IBM pool (status.poolID): one
// that has not yet (a new pool, or every pool right after clusterctl move, until it adopts its IBM pool again) may
// stand for any IBM pool none of the others records, and the owner's replace with IBM's CLI would bypass CAPIBM's drain
// and that pool's policy. The message then names the pools without a status.poolID and says that the remedy follows
// once each has recorded its IBM pool; the guard is decided again before every request. The pools are named, sorted, at
// most maxNamedSkewPools of each kind, so that the message is deterministic and bounded; an IBM pool by its IBM ID.
//
// Parameters:
//   - skewed: the skewed workers' IDs (skewedWorkers); at least one.
func (in ControlPlaneVersionInput) skewRemedy(skewed []string) string {
	poolOf := make(map[string]string, len(in.Workers))
	for _, w := range in.Workers {
		poolOf[w.ID] = w.PoolID
	}
	managed := make(map[string]ControlPlaneSkewPool, len(in.Pools))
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
			"spec.rollout.after to replace them onto the control plane's minor, or set %s spec.workerUpdates.policy: Automatic",
			nameSkewPools("IBMCloudManagedMachinePool", manual), pick(len(manual), "keeps its workers", "keep their workers"),
			pick(len(manual), "its", "their"), pick(len(manual), "its", "their")))
	}
	if len(automatic) > 0 {
		slices.Sort(automatic)
		remedies = append(remedies, fmt.Sprintf("%s (spec.workerUpdates.policy Automatic) %s onto the control plane's minor, as "+
			"spec.rollout.strategy says once the disruption checks allow it", nameSkewPools("IBMCloudManagedMachinePool", automatic),
			pick(len(automatic), "replaces its workers", "replace their workers")))
	}
	switch {
	case len(unmanaged) > 0 && len(unrecorded) > 0:
		slices.Sort(unmanaged)
		slices.Sort(unrecorded)
		remedies = append(remedies, fmt.Sprintf("%s, which no IBMCloudManagedMachinePool has recorded as its own yet: %s %s "+
			"no status.poolID yet (for example right after clusterctl move, until %s again), so CAPIBM names how %s workers "+
			"reach the control plane's minor once every pool has recorded its IBM pool", nameSkewPools("IBM pool", unmanaged),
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

// skewAcrossMajorNote is the clause the BlockedByWorkerSkew message adds when IBM's rule holds a worker of another
// major than the target (workerSkew.acrossMajor), so that an operator counts minors across OpenShift's major as IBM
// does (MinorsApart) instead of guessing: 4.22 workers block an update from 5.0 to 5.1, two minors in IBM's count.
// MinorsApart counts across a major only for OpenShift 4 and 5, so the clause names those.
const skewAcrossMajorNote = " (IBM counts OpenShift 5.0 as one minor above 4.22, as it counts 4.23)"

// skewMessage returns the BlockedByWorkerSkew message of row 9 for the workers that block the update to v.desired
// (skewedWorkers). It names IBM's documented rule (IKS 2, ROKS 1 minor behind the target), with skewAcrossMajorNote
// when it holds a worker of another major. When CAPIBM's own default held a worker (workerSkew.uncounted: a major IBM
// has not placed in its order of minors), the message names that default and the minor it checks instead, so that an
// operator does not take it for IBM's refusal. Both end with skewRemedy: pool by pool, how the skewed workers reach the
// control plane's minor under the pool's policy, because under Manual CAPIBM replaces none of them on its own.
//
// Parameters:
//   - v: the parsed versions; controlPlaneParsed is true and desired is above observed.
//   - skew: what skewedWorkers found; ids holds at least one worker.
func (in ControlPlaneVersionInput) skewMessage(v controlPlaneVersions, skew workerSkew) string {
	if skew.uncounted {
		return fmt.Sprintf("CAPIBM cannot count how many minors IBM puts between a worker of another major and %s, so it "+
			"requests the update to %s only once every worker runs at least %s, the control plane's minor (CAPIBM never "+
			"forces an update), and an older minor runs on %s; the update waits until they run the control plane's minor: %s",
			v.desired, v.desired, v.observed, listWorkers(skew.ids), in.skewRemedy(skew.ids))
	}
	note := ""
	if skew.acrossMajor {
		note = skewAcrossMajorNote
	}
	return fmt.Sprintf("IBM refuses a control plane update to %s while a worker runs more than %d minor(s) below it%s: %s; CAPIBM "+
		"never forces it, so the update waits until they run the control plane's minor: %s", v.desired,
		controlPlaneMaxWorkerSkew(in.Distribution), note, listWorkers(skew.ids), in.skewRemedy(skew.ids))
}

// workerMinorSkewed reports whether a worker on the minor worker blocks an update of a control plane of distribution d
// from the minor current to the minor target, and whether IBM's count decided it (counted). IBM refuses the update
// while a worker runs more than controlPlaneMaxWorkerSkew minors (IKS 2, ROKS 1) below target, counted in IBM's order
// of minors (MinorsApart), where OpenShift 5.0 is one minor above 4.22 (Confirmed by the IKS API team, 2026-11-28):
// workers on 4.22 do not block an update from 4.22 to 5.0, and they do block one from 5.0 to 5.1. CAPIBM checks it
// before the request because the only way past IBM's check is force, which CAPIBM never sends.
//
// When MinorsApart cannot count (worker and target are of different majors, and IBM has not placed one of them; no
// such major exists as of 2026-11-28), counted is false and CAPIBM's own default decides: a worker below current, the
// minor the update leads from, blocks, and one on it does not, because a worker on the control plane's minor is one
// minor behind the target, as in every update IBM's upgrade path lists. Not yet verified against IBM Cloud (no such
// major exists yet): default as above; fallback: IBM refuses an update this lets through, which
// VersionUpdateCallOutcome reports with IBM's code, and CAPIBM never forces it.
//
// It is pure, and the one rule for every caller that asks whether workers would block a control plane update: row 9,
// and a pool that reports whether its workers would block the next one.
//
// Parameters:
//   - d: spec.distribution.
//   - current: the control plane's minor now, the minor the update leads from.
//   - target: the minor the control plane would be updated to.
//   - worker: the minor the worker runs.
func workerMinorSkewed(d controlplanev1.Distribution, current, target, worker ibmversion.Minor) (skewed, counted bool) {
	if behind, ok := MinorsApart(d, worker, target); ok {
		return behind > controlPlaneMaxWorkerSkew(d), true
	}
	return worker.Compare(current) < 0, false
}

// belowInIBMOrder reports whether IBM's order of minors puts the minor lower below the minor higher of distribution d:
// at least one minor below in IBM's count (MinorsApart). It differs from ibmversion order across OpenShift's major,
// where 4.23 and 5.0 stand at the same place and neither is below the other (CAPIBM's default for that pair, not yet
// verified against IBM Cloud; see MinorsApart for the fallback). Where IBM's count is unknown (two majors, one of
// them a major IBM has not placed), ibmversion order decides, which puts every minor of the new major above the old
// major's; that is all CAPIBM knows of such a pair.
//
// It is pure. Row 7 uses it to tell which listed minors lie on the way to spec.version (pathProblem), and a pool's
// report to tell which listed minor is the control plane's next minor update.
//
// Parameters:
//   - d: spec.distribution.
//   - lower: the minor that may stand below.
//   - higher: the minor it is compared with.
func belowInIBMOrder(d controlplanev1.Distribution, lower, higher ibmversion.Minor) bool {
	if apart, ok := MinorsApart(d, lower, higher); ok {
		return apart > 0
	}
	return lower.Compare(higher) < 0
}

// controlPlaneProduct names the IBM product of a distribution in messages.
//
// Parameters:
//   - d: spec.distribution.
func controlPlaneProduct(d controlplanev1.Distribution) string {
	if d == controlplanev1.DistributionOpenShift {
		return "Red Hat OpenShift"
	}
	return "Kubernetes"
}

// caRotationBlockMessage returns the BlockedByCARotation message of row 4 for the step of the CA rotation IBM reports:
// what IBM works on, or, for ready_for_rotation, what finishes the rotation (caRotationNextStep: the workers are
// replaced, by CAPIBM in Automatic pools and by spec.rollout.after in Manual ones, and CAPIBM rotates while
// spec.certificateAuthority.rotateAfter asks for this rotation; otherwise that field is what lets CAPIBM finish it),
// and IBM's refusal that holds the update (caMinorUpdateRefusal): IBM refuses control plane minor updates until the
// rotation completes, and CAPIBM requests only minors. CAPIBM drives the rotation to its end before it requests the
// update; the owner never runs a CLI step.
//
// Parameters:
//   - c: the cluster; CARotationBlocksVersionUpdate is true for its status.
//   - target: the minor the update waits to request, for example "1.37".
//   - rotateAfter: spec.certificateAuthority.rotateAfter; the zero time means unset.
//   - record: status.certificateAuthority.rotation, which tells whether CAPIBM drives the rotation.
//   - now: the decision's clock reading.
func caRotationBlockMessage(c *kubernetesservice.Cluster, target string, rotateAfter time.Time,
	record controlplanev1.CertificateAuthorityRotation, now time.Time) string {
	status := strings.TrimSpace(c.CARotationStatus)
	switch status {
	case CARotationStatusCreateInProgress:
		return fmt.Sprintf("IBM is creating a new CA for cluster %s (CA rotation status %s); %s, so the update to %s waits "+
			"until the rotation completes", c.ID, status, caMinorUpdateRefusal, target)
	case CARotationStatusReadyForRotation:
		return fmt.Sprintf("IBM created a new CA for cluster %s and waits for its rotation (CA rotation status %s): %s; %s, so "+
			"the update to %s waits until the rotation completes", c.ID, status, caRotationNextStep(c, rotateAfter, record, now),
			caMinorUpdateRefusal, target)
	case CARotationStatusRotating:
		return fmt.Sprintf("IBM is rotating cluster %s to its new CA (CA rotation status %s); %s, so the update to %s waits "+
			"until the rotation completes", c.ID, status, caMinorUpdateRefusal, target)
	default:
		return fmt.Sprintf("IBM reports CA rotation status %q for cluster %s, which CAPIBM does not know; CAPIBM holds the "+
			"update to %s as it does during a rotation, in which IBM refuses control plane minor updates, and the update waits "+
			"until IBM reports %s or another known status", status, c.ID, target, CARotationStatusComplete)
	}
}

// caMinorUpdateRefusal is the reason the BlockedByCARotation messages give for holding a control plane update: IBM's
// own refusal. Confirmed by the IKS API team (2026-11-28): IBM applies control plane patches while a CA rotation is in
// progress and denies minor updates; observed on IBM Cloud 2026-11-26: updateMaster answered 409 E27fd in every step
// (CARotationBlocksVersionUpdate). CAPIBM requests only minors, so what it holds is what IBM refuses, and the patches
// IBM applies meanwhile need nothing from CAPIBM.
const caMinorUpdateRefusal = "IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile)"

// controlPlaneCondition returns a VersionUpToDate=False condition.
//
// Parameters:
//   - reason: the reason constant.
//   - message: the message.
func controlPlaneCondition(reason, message string) metav1.Condition {
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// controlPlaneRollingOut returns the RollingOut condition: True with VersionUpdateInProgress and the message while a
// control plane update is requested or in progress, False with NotRollingOut otherwise.
//
// Parameters:
//   - rolling: whether a control plane update is requested or in progress.
//   - message: what is rolling, for the True condition.
func controlPlaneRollingOut(rolling bool, message string) metav1.Condition {
	if rolling {
		return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: metav1.ConditionTrue,
			Reason: controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason, Message: message}
	}
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: metav1.ConditionFalse,
		Reason: controlplanev1.IBMCloudManagedControlPlaneNotRollingOutReason}
}

// VersionUpdateCallResult is VersionUpdateCallOutcome's answer.
type VersionUpdateCallResult struct {
	// Class is kubernetesservice.Classify(OpUpdateControlPlaneVersion, err).
	Class kubernetesservice.ErrorClass

	// Handled is false when the caller applies its common error handling for Class (Transient, RateLimited,
	// Unauthorized with InvalidateAuthenticator, BadRequest, NotFound); status.versionUpdateRequest already records the
	// attempt, so the next request follows the grace row of DecideControlPlaneAction: IBM took no request it answered
	// this way.
	Handled bool

	// Accepted is true when IBM took the request (204): VersionUpToDate=False UpgradePending, RollingOut=True,
	// poll at versionUpdatePoll, and status.versionUpdateRequest.acceptedTime records that IBM took it.
	Accepted bool

	// UpdatePending is true when IBM answered that an update of the control plane is already pending (409,
	// ClassVersionUpdateAlreadyRequested: IBM's code E0118, or a 409 without a more specific code). The answer does not
	// say which update: IBM answered E0118 to every updateMaster while an update it had accepted was pending, whatever
	// version was asked, and took nothing new (observed on IBM Cloud 2026-11-29, eu-de, IKS cx2.2x4/1.36.5_1537). The
	// pending update may be this request, sent again after its first answer was lost, or another one, such as a patch
	// IBM applies to the old minor or an update someone else requested. So the caller polls as for an accepted request,
	// but records no acceptedTime: DecideControlPlaneAction records it once IBM shows its pending target on the
	// requested minor (row 1, requestInFlight). Until then the grace row holds the next request, and once another
	// update ends with the control plane still on the old minor the request is sent again; recorded as accepted, row 11
	// would report a terminal UpgradeFailed for a request IBM never took.
	UpdatePending bool

	// Held is true when IBM refused the request for a state that passes without anyone acting, and took nothing (observed
	// on IBM Cloud 2026-11-26): a CA rotation in progress (409 E27fd, ClassCARotationInProgress, reason
	// BlockedByCARotation) or a control plane that is not deployed (400 Ef9cc, ClassControlPlaneNotDeployed, reason
	// BlockedByClusterState). The caller keeps status.versionUpdateRequest as it wrote it before the call and sets
	// VersionUpToDate=False with Reason and Message, which start with versionUpdateHeldPrefix and so record the
	// answer, and RollingOut=False. DecideControlPlaneAction then sends no request for controlPlaneHeldRetry after it,
	// whatever starts the reconcile, drops the record once IBM's state shows the hold (rows 4 and 5) or another row
	// decides, so that the grace and failure rows never hold a request IBM never took, and otherwise requests again as
	// the same attempt.
	Held bool

	// Terminal is true when a human must act (ClassPermissionDenied, ClassVersionSkipNotAllowed): the caller sets
	// VersionUpToDate=False with Reason and Message in place of the UpgradePending of ControlPlaneAction.UpToDate, and
	// decides again with the request on record. From then on the refusal row of DecideControlPlaneAction reads that
	// condition back (ControlPlaneVersionInput.CurrentUpToDate) and keeps it, with no call: a missing role until the
	// resend time the Message names, which the decision returns as ControlPlaneAction.RecheckAt, so that the control
	// plane is requeued no later than that time and requests the update again then; a version skip until the spec
	// changes, looked at again at the control plane's own polls.
	Terminal bool

	// Reason is the VersionUpToDate reason of a Terminal or Held answer: PermissionDenied for a missing role,
	// VersionSkipNotAllowed for IBM's version-skip code, BlockedByCARotation or BlockedByClusterState for a hold; ""
	// otherwise.
	Reason string

	// Message explains the outcome for the condition message; for a 403 it names the missing Kubernetes Service roles,
	// the credentials by Identity.Description, never an IAM ID, key or e-mail, and when CAPIBM requests the update
	// again. It names IBM's error code only, never the incident ID or IBM's description, so that a repeated refusal
	// gives the same message (controlPlaneIBMReference).
	Message string
}

// VersionUpdateCallOutcome maps IBM's answer to UpdateControlPlaneVersion. A 403 is ClassPermissionDenied, a missing
// Kubernetes Service role, unless IBM sent an error code recorded as its version-skip refusal
// (kubernetesservice.Classify):
// DecideControlPlaneAction only ever requests a version IBM's upgrade path lists for the cluster, so IBM's documented
// skip refusal cannot be the cause, and VersionSkipNotAllowed would send the operator after the wrong cause.
//
// Parameters:
//   - err: the error UpdateControlPlaneVersion returned; nil for success.
//   - request: the status.versionUpdateRequest written before the call (ControlPlaneAction.VersionUpdateRequest): its
//     version is the one requested, and its lastRequestTime gives the resend time a refusal message names.
//   - identityDescription: credentials.Identity.Description of the identity the call used, for example "the CAPIBM
//     controller identity".
//
// It returns an error when request has no version or no lastRequestTime, or identityDescription is empty.
func VersionUpdateCallOutcome(err error, request controlplanev1.VersionUpdateRequest, identityDescription string) (VersionUpdateCallResult, error) {
	switch {
	case request.Version == "":
		return VersionUpdateCallResult{}, errors.New("VersionUpdateCallOutcome needs the status.versionUpdateRequest written before " +
			"the call (ControlPlaneAction.VersionUpdateRequest); its version is empty")
	case request.LastRequestTime.IsZero():
		return VersionUpdateCallResult{}, errors.New("VersionUpdateCallOutcome needs the status.versionUpdateRequest written before " +
			"the call (ControlPlaneAction.VersionUpdateRequest); its lastRequestTime is not set")
	case identityDescription == "":
		return VersionUpdateCallResult{}, errors.New("VersionUpdateCallOutcome needs the Description of the credentials.Identity " +
			"the call used, for the permission message")
	}
	return versionUpdateOutcome(kubernetesservice.Classify(kubernetesservice.OpUpdateControlPlaneVersion, err), err, request,
		identityDescription), nil
}

// versionUpdateOutcome builds VersionUpdateCallOutcome's answer for a class. It takes the class as a parameter so that
// the tests can show the VersionSkipNotAllowed row, which Classify returns only once IBM's error code for the skip
// refusal is recorded (it is not yet verified against IBM Cloud).
//
// Both refusal messages name IBM's upgrade path, not a next minor: CAPIBM requests only a version the path lists, and
// after OpenShift 4.22 it lists both 4.23 and 5.0, so the versions to choose from are in
// status.controlPlaneVersion.available.
//
// Parameters:
//   - class: the class of IBM's answer.
//   - err: IBM's answer, for its code in the message (controlPlaneIBMReference; never the incident ID).
//   - request: the status.versionUpdateRequest written before the call.
//   - identityDescription: credentials.Identity.Description of the identity the call used.
func versionUpdateOutcome(class kubernetesservice.ErrorClass, err error, request controlplanev1.VersionUpdateRequest,
	identityDescription string,
) VersionUpdateCallResult {
	version := request.Version
	result := VersionUpdateCallResult{Class: class, Handled: true}
	switch class {
	case kubernetesservice.ClassNone:
		result.Accepted = true
		result.Message = fmt.Sprintf("IBM accepted the control plane update to %s", version)
	case kubernetesservice.ClassVersionUpdateAlreadyRequested:
		// Not Accepted: the answer says that some update is pending, not that it is this one (UpdatePending).
		result.UpdatePending = true
		result.Message = fmt.Sprintf("IBM answered that an update of the control plane is already pending%s; CAPIBM waits "+
			"for IBM to show which one before it counts the update to %s as taken", controlPlaneIBMReference(err), version)
	case kubernetesservice.ClassPermissionDenied:
		// IBM's status: a 403 (a missing role) or its 404 A0022 (the resource group), cpPermissionDeniedFix. The class
		// comes with an IBM answer (kubernetesservice.Classify); one without a status reads as the 403 the class names.
		status := cpIBMStatus(err)
		if status == 0 {
			status = http.StatusForbidden
		}
		result.Terminal, result.Reason = true, controlPlanePermissionDeniedReason
		result.Message = versionUpdateDeniedPrefix(version) + fmt.Sprintf("%d%s: %s. CAPIBM requests only a version IBM's "+
			"upgrade path lists for the cluster, so this is not IBM's refusal to skip versions; CAPIBM requests the update "+
			"again at %s", status, controlPlaneIBMReference(err), cpPermissionDeniedFix(identityDescription, status, "the cluster's resource group"),
			bindingTime(request.LastRequestTime.Add(VersionUpdateResendAfter)))
	case kubernetesservice.ClassVersionSkipNotAllowed:
		result.Terminal = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason
		result.Message = versionUpdateSkipPrefix(version) + fmt.Sprintf("%s; set spec.version to a version "+
			"status.controlPlaneVersion.available lists; CAPIBM requests no update until the spec changes",
			controlPlaneIBMReference(err))
	case kubernetesservice.ClassCARotationInProgress:
		result.Held = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason
		result.Message = versionUpdateHeldPrefix(version) + fmt.Sprintf("a CA rotation of the cluster is in progress%s: "+
			caMinorUpdateRefusal+", and CAPIBM requests the update again once the rotation completes",
			controlPlaneIBMReference(err))
	case kubernetesservice.ClassControlPlaneNotDeployed:
		result.Held = true
		result.Reason = controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason
		result.Message = versionUpdateHeldPrefix(version) + fmt.Sprintf("the control plane is not in the deployed state%s, "+
			"for example while IBM refreshes it; CAPIBM requests the update again once IBM reports the control plane deployed",
			controlPlaneIBMReference(err))
	default:
		result.Handled = false
	}
	return result
}

// versionUpdateDeniedPrefix returns the start of the PermissionDenied message of IBM's refusal of
// UpdateControlPlaneVersion for version (versionUpdateOutcome), up to IBM's HTTP status, which follows it: 403, or 404
// for IBM's A0022. It is the record of that refusal, which the refusal row reads (ControlPlaneVersionInput.refusal), so
// it does not depend on the status, and a message recorded with "with HTTP 403" by an earlier version still matches it;
// a refusal of a call for an input of the decision has the same reason but another message (controlPlaneInputFailure).
//
// Parameters:
//   - version: the version UpdateControlPlaneVersion was sent, status.versionUpdateRequest.version.
func versionUpdateDeniedPrefix(version string) string {
	return fmt.Sprintf("IBM Cloud Kubernetes Service refused the control plane update to %s with HTTP ", version)
}

// versionUpdateSkipPrefix returns the start of the VersionSkipNotAllowed message of IBM's version-skip refusal of
// UpdateControlPlaneVersion for version (versionUpdateOutcome). It is the record of that refusal, which the refusal row
// reads (ControlPlaneVersionInput.refusal): row 7 reports the same reason from IBM's upgrade path with another message.
//
// Parameters:
//   - version: the version UpdateControlPlaneVersion was sent, status.versionUpdateRequest.version.
func versionUpdateSkipPrefix(version string) string {
	return fmt.Sprintf("IBM refused the control plane update to %s as a version skip", version)
}

// versionUpdateHeldPrefix returns the start of the message of IBM's Held answer to UpdateControlPlaneVersion for
// version (versionUpdateOutcome). It is the record of that answer, which heldRefusal reads: rows 4 and 5 report the
// same reasons with other messages.
//
// Parameters:
//   - version: the version UpdateControlPlaneVersion was sent, status.versionUpdateRequest.version.
func versionUpdateHeldPrefix(version string) string {
	return fmt.Sprintf("IBM refused the control plane update to %s because ", version)
}

// controlPlaneCallDefinitive reports whether IBM's answer of class to a call of the control plane version step is one
// that a retry with backoff does not fix (a 403, 400 or 404, or a request kubernetesservice refused to send), so that
// it is reported and looked at again at the next poll. The other classes are retried by their own handling
// (ControlPlaneScope.controlPlaneCallFailed): 401 with a rebuilt authenticator, 429 after Retry-After, and 5xx, network
// errors and unclassified answers with controller-runtime's backoff. ClassNone is no failure. It is the single rule for
// both controlPlaneCallFailed and controlPlaneInputFailure, so the condition and the requeue always agree.
//
// Parameters:
//   - class: kubernetesservice.Classify of the call's error.
func controlPlaneCallDefinitive(class kubernetesservice.ErrorClass) bool {
	switch class {
	case kubernetesservice.ClassNone, kubernetesservice.ClassUnauthorized, kubernetesservice.ClassRateLimited,
		kubernetesservice.ClassTransient, kubernetesservice.ClassUnknown:
		return false
	default:
		return true
	}
}

// controlPlaneInputFailure returns the VersionUpToDate condition for a call that fetched an input of
// DecideControlPlaneAction other than IBM's upgrade path (ListWorkers for NeedsWorkers; the upgrade path has
// controlPlaneUpgradePathFailure) and failed with a definitive answer (controlPlaneCallDefinitive), and true.
// DecideControlPlaneAction asks for these inputs only after a raise of spec.version, when the condition of an earlier
// reconcile may still be the True of the old minor ("the control plane runs ... as spec.version asks"), which would
// stay until the call succeeds. A 403 is PermissionDenied, named like the UpdateControlPlaneVersion 403: the call, the
// Kubernetes Service roles (the Administrator platform role and the Manager service role) and the identity by its
// Description. Every other definitive answer (400, 404, a request kubernetesservice refused to send) is IBMAPIError.
// The messages carry IBM's HTTP status and error code only, never the incident ID or IBM's description
// (controlPlaneIBMReference), and no time, so the same failure writes the same condition on every reconcile and no
// status; the caller logs IBM's whole answer. It is pure.
//
// It returns false, and the caller writes no condition, for:
//   - an answer that its own handling retries soon (401, 429, 5xx, network errors, unclassified answers): such a blip
//     says nothing about the update, and a condition written for it would flap;
//   - a desired minor equal to the observed one: row 3's condition is still accurate. DecideControlPlaneAction asks for
//     no input then; the check keeps the condition right should that ever change;
//   - an input that DecideControlPlaneAction itself rejects or reports (parse);
//   - IBM's version-skip refusal of the request on record, which the refusal row keeps until the spec changes
//     (keptVersionSkip). DecideControlPlaneAction decides that row before it asks for any input, so no input call is
//     made while it holds; the check keeps the record should that order ever change, because a failed call would
//     otherwise replace it: once the call worked again, the refusal row would no longer find it, and row 12 would send
//     UpdateControlPlaneVersion once more, only for IBM to refuse it again. The failure is still logged
//     (controlPlaneCallFailed), and the call is made again at the next poll.
//
// A kept PermissionDenied refusal of UpdateControlPlaneVersion needs no such check: the refusal row holds it, and asks
// for no input, until its resend time (VersionUpdateResendAfter after the refused request), so an input call follows it
// only once that time has passed, when the update is due to be requested again anyway; a failure of that call then
// replaces the refusal with the condition of the call that fails now, which is what blocks the update at that point.
//
// Parameters:
//   - in: the input of the decision that asked for the call.
//   - class: kubernetesservice.Classify of the call's error.
//   - action: what the call did, for example "listing the workers of IBM cluster <id>".
//   - err: the call's error, for IBM's HTTP status and code.
//   - identityDescription: credentials.Identity.Description of the identity the call used, for example "the CAPIBM
//     controller identity".
func controlPlaneInputFailure(in ControlPlaneVersionInput, class kubernetesservice.ErrorClass, action string, err error,
	identityDescription string,
) (metav1.Condition, bool) {
	if !controlPlaneCallDefinitive(class) {
		return metav1.Condition{}, false
	}
	v, parseErr := in.parse()
	if parseErr != nil || !v.controlPlaneParsed || v.desired == v.observed || in.keptVersionSkip(v) {
		return metav1.Condition{}, false
	}
	const retry = "CAPIBM tries again at the next poll of the control plane"
	reference := controlPlaneIBMReference(err)
	switch status := cpIBMStatus(err); {
	case class == kubernetesservice.ClassPermissionDenied:
		// IBM's status: a 403 (a missing role) or its 404 A0022 (the resource group), cpPermissionDeniedFix.
		return controlPlaneCondition(controlPlanePermissionDeniedReason, fmt.Sprintf("IBM Cloud Kubernetes Service refused %s with "+
			"HTTP %d%s, so the control plane update to %s waits: %s; %s", action, status, reference, v.desired,
			cpPermissionDeniedFix(identityDescription, status, "the cluster's resource group"), retry)), true
	case status != 0:
		return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			fmt.Sprintf("IBM Cloud Kubernetes Service refused %s with HTTP %d%s, so the control plane update to %s waits; %s, and "+
				"the controller log has IBM's description", action, status, reference, v.desired, retry)), true
	default:
		// A request that kubernetesservice refused to send (ErrInvalidRequest) has no HTTP status.
		return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			fmt.Sprintf("CAPIBM could not complete %s, so the control plane update to %s waits; %s, and the controller log names "+
				"the cause", action, v.desired, retry)), true
	}
}

// controlPlaneUpgradePathFailure returns the VersionUpToDate condition for a failed read of IBM's upgrade path that
// DecideControlPlaneAction asked for (NeedsUpgradePath), and true. Unlike controlPlaneInputFailure it reports every
// failure, the ones the step retries with backoff included (401, 429, 5xx, no answer, an answer CAPIBM cannot read):
// without the path CAPIBM may not request any update, because it never requests a version the path did not list, so the
// update waits for as long as the path cannot be read, and the condition must say so instead of keeping the True of the
// old minor or a stale UpgradePending. The reason is PermissionDenied for a refusal of the credentials (HTTP 403, or
// the GraphQL code FORBIDDEN), IBMAPIError otherwise. The message names IBM's answer by its HTTP status, IBM code or
// GraphQL code only, never the incident ID or IBM's text, and no time, so the same failure writes the same condition
// on every reconcile and no status; the caller logs IBM's whole answer (controlPlaneCallFailed). It is pure.
//
// It returns false, and the caller writes no condition, for a desired minor equal to the observed one (row 3's condition
// is still accurate; DecideControlPlaneAction asks for no path then), for an input DecideControlPlaneAction itself
// rejects or reports (parse), and for a kept version-skip refusal (keptVersionSkip, as controlPlaneInputFailure).
//
// Parameters:
//   - in: the input of the decision that asked for the path.
//   - class: kubernetesservice.Classify of the call's error.
//   - err: the call's error.
//   - identityDescription: credentials.Identity.Description of the identity the call used.
func controlPlaneUpgradePathFailure(in ControlPlaneVersionInput, class kubernetesservice.ErrorClass, err error,
	identityDescription string,
) (metav1.Condition, bool) {
	v, parseErr := in.parse()
	if parseErr != nil || !v.controlPlaneParsed || v.desired == v.observed || in.keptVersionSkip(v) {
		return metav1.Condition{}, false
	}
	retry := "CAPIBM asks again at the next poll of the control plane"
	switch class {
	case kubernetesservice.ClassRateLimited:
		retry = "CAPIBM asks again once IBM's Retry-After has passed"
	case kubernetesservice.ClassUnauthorized:
		retry = "CAPIBM renews the credentials and asks again at the next poll of the control plane"
	case kubernetesservice.ClassTransient, kubernetesservice.ClassUnknown:
		retry = "CAPIBM asks again with backoff"
	}
	prefix := fmt.Sprintf("%s, so the control plane update to %s waits (CAPIBM requests only a version that path lists)",
		upgradePathUnreadable(in.Cluster.ID, err), v.desired)
	if class == kubernetesservice.ClassPermissionDenied {
		return controlPlaneCondition(controlPlanePermissionDeniedReason, fmt.Sprintf("%s: the credentials of %s need %s on the "+
			"cluster's resource group; %s", prefix, identityDescription, cpKubernetesServiceRoles, retry)), true
	}
	return controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
		fmt.Sprintf("%s; %s, and the controller log has IBM's answer", prefix, retry)), true
}

// upgradePathAnswer names a failed upgrade path read for a condition message: IBM's HTTP status and code, the GraphQL
// code, IBM's answer that it does not know the cluster, a request CAPIBM refused to send, or no usable answer. It is
// stable for the same failure: no incident ID, no IBM text.
//
// Parameters:
//   - err: the error of KubernetesService.ListControlPlaneUpgrades (through the VersionsCache).
func upgradePathAnswer(err error) string {
	var apiErr *kubernetesservice.APIError
	var graphQLErr *kubernetesservice.GraphQLError
	switch {
	case errors.As(err, &apiErr):
		return fmt.Sprintf("IBM answered HTTP %d%s", apiErr.StatusCode, controlPlaneIBMReference(err))
	case errors.As(err, &graphQLErr) && graphQLErr.Code != "":
		return fmt.Sprintf("IBM answered with GraphQL errors (code %s)", graphQLErr.Code)
	case errors.As(err, &graphQLErr):
		return "IBM answered with GraphQL errors"
	case errors.Is(err, kubernetesservice.ErrUpgradePathClusterNotFound):
		// IBM's GraphQL API does not read X-Auth-Resource-Group (observed on IBM Cloud 2026-11-29), so the message does not
		// send the owner to spec.resourceGroup.id.
		return "IBM returned no cluster for its ID (IBM's GraphQL API does not read the resource group, so " +
			"spec.resourceGroup.id is not the cause)"
	case errors.Is(err, kubernetesservice.ErrCredentialsRejected):
		return "the IAM token service rejected the credentials before the request was sent"
	case errors.Is(err, kubernetesservice.ErrInvalidRequest):
		return "CAPIBM could not build the request"
	default:
		return "IBM gave no usable answer (a timeout, a connection error, or an answer CAPIBM cannot read)"
	}
}

// controlPlaneIBMReference returns " (IBM code <c>)" for an IBM answer that carries a code, else "": the same form as
// every other condition message of the control plane (cpIBMCode). It never names IBM's incident ID: IBM sends a new
// incident ID with every answer, so a VersionUpToDate message carrying it would change with each refusal and rewrite
// status, whose own watch event starts the next reconcile. The caller logs IBM's whole answer, incident ID included,
// for IBM support (ControlPlaneScope.requestVersionUpdate).
//
// Parameters:
//   - err: the error UpdateControlPlaneVersion returned.
func controlPlaneIBMReference(err error) string {
	return cpIBMCode(err)
}
