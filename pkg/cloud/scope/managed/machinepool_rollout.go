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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/index"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file is the worker rollout of an IBMCloudManagedMachinePool: under the Automatic policy workers follow the
// control plane minor, take IBM's newer fix packs, move to the pool's operating system after a change of it
// (machinepool_os.go) and are replaced for a CA rotation the control plane drives; under Manual (the default) CAPIBM
// replaces no worker on its own, and all four are only reported (MinorUpdateAvailable, PatchUpdateAvailable,
// OperatingSystemUpdateAvailable, CARotationWaitingForRollout) until spec.rollout.after recycles the workers (CAPI
// MachineDeployment semantics), which the owner sets. IBM's only way to update a VPC worker is to replace it (IBM
// deletes the old worker before it creates the new one, as observed on IBM Cloud), so each due worker is one Replace
// removal of the state machine that DecideDisruptionStep drives: the gates, the drain of its Node, the pre-call gate,
// ReplaceWorker with update=true (whatever made the worker due), the wait for IBM's removal and for the replacement,
// one worker per Cluster at a time. IBM's cluster minimum holds no replace (ClusterMinimumHoldsReplace): a replace
// keeps the pool's size, so the cluster may run below the minimum until the replacement is up. Workers IBM adds to a
// lagging pool (a scale-up) come on the control plane's minor (ResizeAddsWorkersOnControlPlaneMinor); the rollout
// reports such a mixed pool and changes nothing about it. ClassifyWorkerUpdate and PickReplacement decide which worker
// is due and which goes next; the shared removal runner (removal_runner.go) carries out the steps every removal shares.
// This file only gathers the inputs those pure functions read and reports the rollout on WorkersUpToDate. A worker's
// Node is found by its provider ID through ClusterCache's NodeProviderIDIndex, and only when the decision needs one:
// the Node's creation time for spec.rollout.after, its Ready time for minReadySeconds.

const (
	// EventWorkerReplaceRequested is the Normal event emitted when IBM accepted the replace of a worker.
	EventWorkerReplaceRequested = "WorkerReplaceRequested"

	// maxRolloutDecisions bounds the decisions of one rollout reconcile: acquiring the token asks for one more
	// decision, and it cannot repeat.
	maxRolloutDecisions = 2
)

// RolloutInput is the input of SummarizeRollout: one worker listing and the pool's rollout settings.
type RolloutInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID; only its workers count. Required.
	PoolID string

	// SizePerZone is IBM's workerCount of the pool, and Zones the number of zones a resize of the pool changes; their
	// product is the pool's size, the "of n" of the progress (RolloutSummary.Workers). Neither may be negative.
	SizePerZone int64
	Zones       int

	// ControlPlaneMinor is the control plane's minor, as for UpdateAvailability.
	ControlPlaneMinor ibmversion.Minor

	// PoolOperatingSystem is the operating system IBM records for the pool (ListWorkerPools); "" when IBM reports none.
	PoolOperatingSystem string

	// DesiredOperatingSystem is spec.operatingSystem; "" means no opinion, and then no worker is replaced for its
	// operating system (PlanOperatingSystemRollout).
	DesiredOperatingSystem string

	// OperatingSystemSince is status.operatingSystemObservedTime: when CAPIBM first observed IBM's pool on
	// PoolOperatingSystem.
	OperatingSystemSince time.Time

	// Policy is the pool's spec.workerUpdates.policy; "" means Manual.
	Policy infrav1.WorkerUpdatePolicy

	// RolloutAfter is the pool's spec.rollout.after; the zero time means unset.
	RolloutAfter time.Time

	// CARotationCutoff is the cutoff of a CA rotation the control plane drives while IBM waits for the workers
	// (CARotationCutoff); the zero time means none.
	CARotationCutoff time.Time

	// CARotationListing is IBM's listing of the cluster's workers at the start of that CA rotation
	// (CARotationListingOf); the zero value when the control plane recorded none.
	CARotationListing CARotationListing

	// NodeCreated maps a worker ID to the creationTimestamp of its Node. A worker without an entry has no Node.
	NodeCreated map[string]time.Time

	// NodesListed is true when NodeCreated holds the Node of every worker of the pool that has one (the workload cluster
	// was read), as for ReplacementCandidates.NodesListed.
	NodesListed bool

	// Now is the controller's clock reading. Required.
	Now time.Time
}

// RolloutSummary is SummarizeRollout's answer: what the WorkersUpToDate condition reports and which worker goes next.
type RolloutSummary struct {
	// Workers is the pool's size for the progress: the larger of IBM's size (SizePerZone × Zones) and the workers of the
	// pool that IBM is not removing. A replaced worker that IBM is removing has handed its place to the replacement, so
	// the count stays the same while IBM swaps them.
	Workers int

	// Due counts the workers of the pool that are due (ClassifyWorkerUpdate) and that IBM is not removing.
	Due int

	// CARotationWorkers are the IDs of the pool's workers, IBM is not removing, that IBM created before CARotationCutoff
	// (CreatedBeforeCARotationCutoff: by their Node, or by CARotationListing, which also holds the workers that never
	// joined the cluster as a Node), whatever else makes them due: the workers IBM still wants replaced before it rotates
	// the CA. Empty without a cutoff. Sorted.
	CARotationWorkers []string

	// ReplacedWithoutNode are the IDs of the CARotationWorkers that are due and have no Node
	// (WorkerUpdateDecision.WithoutNode): workers that never joined the cluster, which IBM's rotate counts and this
	// rollout replaces. They hold no capacity, so the replace of another worker of the pool waits for none of them
	// (ReplaceProgressInput.ReplacedWithoutNode); otherwise two of them in one pool would hold each other's replace for
	// good. A worker without a Node that is due for another reason only (a fix pack, a minor, an operating system) is not
	// among them: nothing but the CA rotation's listing proves that IBM did not create it a moment ago as a replacement
	// that is still to join, so it holds the pool's other replaces as before (DisruptionGates.OthersAvailable). In the
	// order of the listing of workers; empty without a cutoff.
	ReplacedWithoutNode []string

	// MinorBehind counts the workers of the pool, IBM is not removing, that run a minor below the control plane's
	// (UpdateAvailability MinorBehind), due or not.
	MinorBehind int

	// BehindMinors are the minors those workers run, for example ["1.36"], sorted from the oldest; empty when there are
	// none.
	BehindMinors []string

	// MixedMinors is true when the pool runs several minors: workers a minor behind (MinorBehind) next to workers, IBM
	// is not removing, on the control plane's minor or a newer one, as a Manual pool that lags the control plane runs
	// after it grew (ResizeAddsWorkersOnControlPlaneMinor).
	MixedMinors bool

	// PatchAvailable counts the workers of the pool IBM offers a newer fix pack of their minor (UpdateAvailability
	// PatchAvailable), due or not.
	PatchAvailable int

	// FixPack is the newest kubeVersion.target of those workers; "" when there are none.
	FixPack string

	// OtherOperatingSystem counts the workers of the pool that IBM is not removing and that run another operating system
	// than the pool's (WorkerRunsOtherOperatingSystem), due or not.
	OtherOperatingSystem int

	// OperatingSystem is the pool's OperatingSystemRollout (PlanOperatingSystemRollout): whether those workers are
	// replaced, and the workers that keep them from it. The messages name its Pool.
	OperatingSystem OperatingSystemRollout

	// Next is the worker PickReplacement replaces next; HasNext is false when no worker is due.
	Next    ReplacementPick
	HasNext bool
}

// Replaced is the "replaced k of n" count of the progress: the pool's workers that are no longer due.
func (r RolloutSummary) Replaced() int {
	return max(r.Workers-r.Due, 0)
}

// SummarizeRollout summarizes the rollout of one pool for WorkersUpToDate. It is pure: it classifies every worker of
// the pool with ClassifyWorkerUpdate, whose class precedence it keeps (the reported class is the first match, but a
// worker is due when any class makes it due), and asks PickReplacement for the next worker, so the counts and the
// pick never disagree on what is due. A worker that IBM is removing (WorkerBeingRemoved) is no candidate, as for
// PickReplacement.
//
// Parameters:
//   - in: the workers and the pool's rollout settings; see RolloutInput.
//
// It returns an error naming the field to fix when in is invalid.
func SummarizeRollout(in RolloutInput) (RolloutSummary, error) {
	if in.SizePerZone < 0 || in.Zones < 0 {
		return RolloutSummary{}, fmt.Errorf("RolloutInput has SizePerZone %d and Zones %d; want IBM's workerCount and the "+
			"pool's zones, neither negative", in.SizePerZone, in.Zones)
	}
	operatingSystem := PlanOperatingSystemRollout(OperatingSystemRolloutInput{Workers: in.Workers, PoolID: in.PoolID,
		Desired: in.DesiredOperatingSystem, Pool: in.PoolOperatingSystem, Since: in.OperatingSystemSince, NodeCreated: in.NodeCreated})
	candidates := ReplacementCandidates{Workers: in.Workers, PoolID: in.PoolID, ControlPlaneMinor: in.ControlPlaneMinor,
		OperatingSystem: operatingSystem, Policy: in.Policy, RolloutAfter: in.RolloutAfter, CARotationCutoff: in.CARotationCutoff,
		CARotationListing: in.CARotationListing, NodeCreated: in.NodeCreated, NodesListed: in.NodesListed, Now: in.Now}
	pick, found, err := PickReplacement(candidates)
	if err != nil {
		return RolloutSummary{}, err
	}
	summary := RolloutSummary{Next: pick, HasNext: found, OperatingSystem: operatingSystem}
	listed := 0
	var fixPack ibmversion.Version
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || WorkerBeingRemoved(w) {
			continue
		}
		listed++
		decision, err := classifyWorker(candidates.classification(w))
		if err != nil {
			return RolloutSummary{}, err
		}
		if decision.Due {
			summary.Due++
		}
		if CreatedBeforeCARotationCutoff(w, in.CARotationCutoff, in.CARotationListing, in.NodeCreated[w.ID], in.NodesListed) {
			summary.CARotationWorkers = append(summary.CARotationWorkers, w.ID)
			if decision.Due && decision.WithoutNode {
				summary.ReplacedWithoutNode = append(summary.ReplacedWithoutNode, w.ID)
			}
		}
		if WorkerRunsOtherOperatingSystem(w, in.PoolOperatingSystem) {
			summary.OtherOperatingSystem++
		}
		if UpdateAvailability(w, in.ControlPlaneMinor) != WorkerUpdatePatchAvailable {
			continue
		}
		summary.PatchAvailable++
		// WorkerHasNewerFixPack parsed the target already.
		if target, err := ibmversion.Parse(w.KubeVersionTarget); err == nil && (summary.FixPack == "" || compareIBMVersions(target, fixPack) > 0) {
			fixPack, summary.FixPack = target, target.String()
		}
	}
	slices.Sort(summary.CARotationWorkers)
	summary.MinorBehind, summary.BehindMinors, summary.MixedMinors = summarizeMinors(in)
	summary.Workers = max(listed, int(in.SizePerZone)*in.Zones)
	return summary, nil
}

// summarizeMinors returns RolloutSummary.MinorBehind, BehindMinors and MixedMinors: over the workers of the pool that IBM
// is not removing, how many run a minor below the control plane's (UpdateAvailability MinorBehind, due or not), those
// minors from the oldest, and whether others run the control plane's minor or a newer one next to them. It is pure.
//
// Parameters:
//   - in: the workers and the control plane's minor; see RolloutInput.
func summarizeMinors(in RolloutInput) (int, []string, bool) {
	count, onControlPlaneMinor := 0, false
	var behind []ibmversion.Minor
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || WorkerBeingRemoved(w) {
			continue
		}
		actual, err := ibmversion.Parse(w.KubeVersionActual)
		if err != nil {
			// UpdateAvailability finds no version CAPIBM cannot read MinorBehind either.
			continue
		}
		switch minor := actual.MinorVersion(); {
		case UpdateAvailability(w, in.ControlPlaneMinor) != WorkerUpdateMinorBehind:
			onControlPlaneMinor = true
		case !slices.Contains(behind, minor):
			count++
			behind = append(behind, minor)
		default:
			count++
		}
	}
	if count == 0 {
		return 0, nil, false
	}
	slices.SortFunc(behind, ibmversion.Minor.Compare)
	minors := make([]string, 0, len(behind))
	for _, minor := range behind {
		minors = append(minors, minor.String())
	}
	return count, minors, onControlPlaneMinor
}

// ReplaceProgressInput is the input of ReplaceProgress: the latest IBM listing, the Nodes, and the worker being
// replaced.
type ReplaceProgressInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID. Required.
	PoolID string

	// Victim is the worker being replaced, status.disruption.workerIDs[0]. Required.
	Victim string

	// SizePerZone is IBM's workerCount of the pool: the victim's zone is back at full size once it holds that many
	// workers other than the victim. Zones is the number of zones of the pool; the whole pool must be back at
	// SizePerZone × Zones when IBM no longer lists the victim, so that its zone is not known.
	SizePerZone int64
	Zones       int

	// StillPublished is true while the victim's provider ID is in spec.providerIDList after this reconcile's
	// BuildProviderIDList: it leaves the list once IBM lists the worker deleted or two listings poolTransitionPoll apart
	// omit it, which is when its removal counts as complete.
	StillPublished bool

	// NodeReadySince maps a worker ID to the time its Node became Ready (nodeReadySince); a worker without an entry has
	// no Node that is Ready.
	NodeReadySince map[string]time.Time

	// MinReadySeconds is the MachinePool's spec.template.spec.minReadySeconds: how long every Node of the pool must have
	// been Ready before the next worker is touched. Must not be negative.
	MinReadySeconds int32

	// ReplacedWithoutNode are workers of the pool that never joined the cluster and that the rollout replaces for the
	// control plane's CA rotation (RolloutSummary.ReplacedWithoutNode). The replace waits for none of them, neither to
	// start (Waiting before the replace, DisruptionGates.OthersAvailable) nor to complete (ReplacementReady): they hold
	// no capacity, and each is replaced in its turn, so waiting for one would hold the rollout, and with it IBM's rotate,
	// for as long as it stays broken. They still count toward the size of their zone and pool (ReplacementCreated),
	// because IBM counts them in the pool's size. Optional.
	ReplacedWithoutNode []string

	// Now is the controller's clock reading. Required.
	Now time.Time
}

// ReplaceProgressResult is ReplaceProgress's answer.
type ReplaceProgressResult struct {
	// Progress is DisruptionObservation.IBM for the replace.
	Progress RemovalProgress

	// ReadyAt is when the last Node of the pool has been Ready for minReadySeconds, while that is still ahead; zero
	// otherwise. The caller rechecks then instead of only at its poll interval.
	ReadyAt time.Time

	// Waiting are the workers of the pool, sorted, that keep ReplacementReady false: not deployed and normal (in the
	// victim's zone), or without a Node that has been Ready for minReadySeconds, except the workers of
	// ReplaceProgressInput.ReplacedWithoutNode. The condition message names them. Before the replace starts they are the
	// workers that keep it from starting (DisruptionGates.OthersAvailable).
	Waiting []string
}

// ReplaceProgress says how far IBM has got with the replace of one worker (the phases WaitingForRemoval and
// WaitingForReplacement). It is pure.
//
// Progress.Removing holds once IBM removes the victim (WorkerBeingRemoved) or no longer lists it; Progress.Removed once
// the victim is no longer published (StillPublished). The replacement is created once the victim's zone holds
// SizePerZone workers of the pool other than the victim that IBM does not list as deleted, and ready once, in
// addition, each of them is deployed and normal and every worker of the pool has a Node that has been Ready for
// MinReadySeconds: the next worker starts only after that. When IBM no longer lists the victim, its zone is not known
// and the whole pool must be back at its size. A worker of ReplacedWithoutNode is waited for by neither check.
//
// Parameters:
//   - in: the observation; see ReplaceProgressInput.
//
// It returns an error naming the field to fix when in is invalid.
func ReplaceProgress(in ReplaceProgressInput) (ReplaceProgressResult, error) {
	switch {
	case in.PoolID == "" || in.Victim == "":
		return ReplaceProgressResult{}, errors.New("ReplaceProgressInput needs PoolID and Victim; pass status.poolID and " +
			"status.disruption.workerIDs[0]")
	case in.Now.IsZero():
		return ReplaceProgressResult{}, errors.New("ReplaceProgressInput.Now is not set; pass the controller clock's current time")
	case in.MinReadySeconds < 0 || in.SizePerZone < 0 || in.Zones < 0:
		return ReplaceProgressResult{}, fmt.Errorf("ReplaceProgressInput has MinReadySeconds %d, SizePerZone %d and Zones %d; "+
			"none may be negative", in.MinReadySeconds, in.SizePerZone, in.Zones)
	}
	victim, listed := workerByID(in.Workers, in.Victim)
	result := ReplaceProgressResult{Progress: RemovalProgress{
		Removing: !listed || WorkerBeingRemoved(victim),
		Removed:  !in.StillPublished,
	}}
	inZone, inPool := 0, 0
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || w.ID == in.Victim || w.ActualState == WorkerStateDeleted {
			continue
		}
		inPool++
		// A worker that never joined and that the rollout replaces anyway is waited for by no replace (it holds no
		// capacity), but it fills its place in the zone.
		replacedAnyway := slices.Contains(in.ReplacedWithoutNode, w.ID)
		if listed && w.Zone == victim.Zone {
			inZone++
			if !IsWorkerReady(w) && !replacedAnyway {
				result.Waiting = append(result.Waiting, w.ID)
			}
		}
		if !replacedAnyway {
			result.addNodeWait(w.ID, in)
		}
	}
	if listed {
		result.Progress.ReplacementCreated = int64(inZone) >= in.SizePerZone
	} else {
		result.Progress.ReplacementCreated = int64(inPool) >= in.SizePerZone*int64(in.Zones)
	}
	result.Waiting = slices.Compact(slices.Sorted(slices.Values(result.Waiting)))
	result.Progress.ReplacementReady = result.Progress.ReplacementCreated && len(result.Waiting) == 0
	return result, nil
}

// addNodeWait records the worker as waiting while its Node is not Ready or has been Ready for less than
// MinReadySeconds, and moves ReadyAt to the end of that soak.
//
// Parameters:
//   - id is the worker ID.
//   - in is the validated input.
func (r *ReplaceProgressResult) addNodeWait(id string, in ReplaceProgressInput) {
	since, ready := in.NodeReadySince[id]
	if !ready {
		r.Waiting = append(r.Waiting, id)
		return
	}
	readyAt := since.Add(time.Duration(in.MinReadySeconds) * time.Second)
	if in.Now.Before(readyAt) {
		r.Waiting = append(r.Waiting, id)
		if readyAt.After(r.ReadyAt) {
			r.ReadyAt = readyAt
		}
	}
}

// workerByID returns the worker with the ID, and whether the listing has it.
//
// Parameters:
//   - workers are the listed workers.
//   - id is the worker ID.
func workerByID(workers []kubernetesservice.Worker, id string) (kubernetesservice.Worker, bool) {
	for _, w := range workers {
		if w.ID == id {
			return w, true
		}
	}
	return kubernetesservice.Worker{}, false
}

// VersionUpdateHoldsWorkers reports whether a control plane update holds the worker rollout (the control plane is
// pending or updating, an IBM-driven control plane patch included: WaitingForControlPlaneUpgrade), with the message
// that says why. A worker replaced now would come back on a version that is about to change. It is pure and reads only
// the control plane's status, so the pool makes no GetCluster call for it: IBM's state and versions as the control
// plane last observed them (IsVersionUpdatePending on those values; status.controlPlaneVersion.current carries no "
// (pending)" marker, so a pending update shows through the control plane state, the cluster state or the target
// version; IBM was observed to report a control plane update as masterState updating while the cluster state stayed
// normal), and the control plane's RollingOut condition, which is True from CAPIBM's own UpdateControlPlaneVersion
// request until IBM shows the update or VersionUpdatePendingGrace has passed. An unknown control plane version holds
// the rollout too: the control plane minor the workers follow is not known yet (fail safe). The status carries no CA
// rotation status and no masterURL, so the masterState "updating" of IBM's control plane refresh during a CA rotation
// step (IsControlPlaneRefreshingForCA) holds the rollout too, with the same message; that is the safe side, because IBM
// wants the workers replaced only at ready_for_rotation, where it reports the control plane deployed.
//
// While the control plane's CA rotation waits for the workers (CARotationCutoff), only an update IBM applies right now
// (IsVersionUpdateRunning) that is not a patch holds them. An update IBM only shows queued (a newer targetVersion,
// which also makes the control plane's RollingOut True) does not: IBM refuses minor updates until the CA rotation has
// completed, and the rotation waits for these very workers, so holding them would hold both for good. Nor does a patch
// IBM applies on its own (IsControlPlanePatchUpdate), running or queued: IBM applies patches during a CA rotation
// (Confirmed by the IKS API team, 2026-11-28), a replacement lands on the control plane's minor whatever its patch, and
// nothing of the rotation waits for one. The replaced workers then come back on the control plane's minor, and a patch
// IBM applies after the rotation is followed like any other.
//
// Parameters:
//   - cp is the Cluster's IBMCloudManagedControlPlane.
//   - now is the controller's clock reading, for CARotationCutoff.
func VersionUpdateHoldsWorkers(cp *controlplanev1.IBMCloudManagedControlPlane, now time.Time) (bool, string) {
	status := cp.Status
	if status.ControlPlaneVersion.Current == "" {
		return true, fmt.Sprintf("the control plane version of IBM cluster %s is not known yet; workers are replaced once "+
			"IBMCloudManagedControlPlane %s has observed it", status.ClusterID, cp.Name)
	}
	observed := &kubernetesservice.Cluster{State: status.State, ControlPlaneState: status.ControlPlaneState,
		ControlPlaneKubeVersion: status.ControlPlaneVersion.Current, TargetVersion: status.ControlPlaneVersion.Target}
	if _, waits := CARotationCutoff(cp, now); waits && (!IsVersionUpdateRunning(observed) || IsControlPlanePatchUpdate(observed)) {
		return false, ""
	}
	if IsVersionUpdatePending(observed) {
		update := "updating its control plane (state " + status.State + ")"
		if status.State != clusterStateUpdating && status.ControlPlaneState == clusterStateUpdating {
			update = "updating its control plane (masterState " + status.ControlPlaneState + ")"
		}
		if status.ControlPlaneVersion.Target != "" && status.ControlPlaneVersion.Target != status.ControlPlaneVersion.Current {
			update = fmt.Sprintf("updating its control plane from %s to %s", status.ControlPlaneVersion.Current, status.ControlPlaneVersion.Target)
		}
		return true, fmt.Sprintf("IBM cluster %s is %s; workers are replaced once the control plane update has finished, so that "+
			"they come back on the control plane's version", status.ClusterID, update)
	}
	if conditions.IsTrue(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition) {
		return true, fmt.Sprintf("IBMCloudManagedControlPlane %s reports a control plane update in progress (RollingOut); workers are "+
			"replaced once it has finished", cp.Name)
	}
	return false, ""
}

// CARotationCutoff returns the cutoff of the CA rotation the control plane drives, and true, while IBM waits for the
// workers to be replaced: spec.certificateAuthority.rotateAfter is set, has passed and is the request the control
// plane's record of the rotation (status.certificateAuthority.rotation) serves (requestedAfter), the record describes
// a rotation in flight (a startTime and no completionTime) with a replaceWorkersCreatedBefore, and the step IBM last
// reported is ready_for_rotation. Every worker of the Cluster's IBMCloudManagedMachinePools that IBM created before the
// cutoff (CreatedBeforeCARotationCutoff: by its Node, or by IBM's listing of the cluster's workers at the rotation's
// start, CARotationListingOf, which also holds the workers that never joined the cluster as a Node) is then to be
// replaced (WorkerUpdateCARotationRequested): by CAPIBM in a pool whose policy is
// Automatic, by the owner's spec.rollout.after in a Manual pool, which reports the workers until then
// (CARotationWaitingForRollout); every pool counts them in status.caRotation. It is pure and reads only the control
// plane, so the pool makes no GetCluster call for it.
//
// A removed rotateAfter stops new replacements at once. A changed rotateAfter stops them until the control plane has
// decided for it (it reconciles on the spec change), because the record still names the old one. A step IBM has left
// stops them at the control plane's next poll (5 minutes while IBM waits for the workers): DecideCARotation writes IBM's
// step into the record in every row except Unknown, the rows without a request (no or a future rotateAfter) included,
// and marks a completed rotation with its completionTime; a rotation the request does not ask for never gets a cutoff.
//
// Parameters:
//   - cp is the Cluster's IBMCloudManagedControlPlane.
//   - now is the controller's clock reading.
func CARotationCutoff(cp *controlplanev1.IBMCloudManagedControlPlane, now time.Time) (time.Time, bool) {
	if cp == nil {
		return time.Time{}, false
	}
	rotateAfter := cp.Spec.CertificateAuthority.RotateAfter
	record := cp.Status.CertificateAuthority.Rotation
	if rotateAfter.IsZero() || rotateAfter.After(now) || !record.RequestedAfter.Equal(&rotateAfter) ||
		!caRotationInFlight(record) || record.ReplaceWorkersCreatedBefore.IsZero() || record.Step != CARotationStatusReadyForRotation {
		return time.Time{}, false
	}
	return record.ReplaceWorkersCreatedBefore.Time, true
}

// CARotationListingOf returns IBM's listing of the cluster's workers that the control plane recorded for its CA
// rotation (status.certificateAuthority.rotation.workers) while that rotation waits for the workers (CARotationCutoff),
// the zero value otherwise or while it recorded none. It is pure and reads only the control plane, so the pool makes
// no call for it. A listing taken while IBM ran the create step (step create_in_progress) is DuringCreate, and its
// ListTime is the record's listTime.
//
// Parameters:
//   - cp is the Cluster's IBMCloudManagedControlPlane.
//   - now is the controller's clock reading.
func CARotationListingOf(cp *controlplanev1.IBMCloudManagedControlPlane, now time.Time) CARotationListing {
	if _, waits := CARotationCutoff(cp, now); !waits {
		return CARotationListing{}
	}
	recorded := cp.Status.CertificateAuthority.Rotation.Workers
	if recorded.ListTime.IsZero() {
		return CARotationListing{}
	}
	ids := slices.Clone(recorded.IDs)
	slices.Sort(ids)
	return CARotationListing{DuringCreate: recorded.Step == CARotationStatusCreateInProgress, ListTime: recorded.ListTime.Time,
		WorkerIDs: ids}
}

// replaceRefusalMessage is the WorkersUpToDate message while IBM's synchronous refusal of ReplaceWorker holds, and the
// replace's refusal record (refusalRecord.message): no other step of the rollout writes it. The reason alone is no
// record, because the Gated step reports ExternallyAutoscaled for an autoscaled pool too; only this message tells
// IBM's refusal apart. It is fixed per reason, so that the hold writes the same condition on every reconcile and status
// does not churn, and it carries no IBM text. IBM does not apply its cluster minimum to a replace
// (ClusterMinimumHoldsReplace), so an E1437 here is unexpected: the message says so and names what to do should it
// stay.
//
// Parameters:
//   - reason is the refusal's reason: WaitingForClusterMinimum (E1437) or ExternallyAutoscaled.
func replaceRefusalMessage(reason DisruptionReason) string {
	if upToDateReason(reason) == infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason {
		return "IBM refused the replace because its cluster autoscaler owns this pool; the drained Node stays cordoned; " +
			"disable the autoscaler of the pool to let CAPIBM replace its workers"
	}
	return fmt.Sprintf("IBM refused the replace because the cluster would fall below its minimum workers (%s), which IBM "+
		"does not apply to a replace (it keeps the pool's size); the drained Node stays cordoned, and the replace is "+
		"requested again at most once every %d minutes while CAPIBM's own guards allow it; should IBM keep refusing it, "+
		"add ready workers to the cluster or open an IBM support case", ClusterMinimumErrorCode, int(DisruptionSettleDelay.Minutes()))
}

// workerRollout is one reconcile of the worker rollout of a pool: what was observed, the worker being replaced (in
// flight, resumed from this pool's drain-owner marker, or the next due one), and the handles that carry out the step
// DecideDisruptionStep chooses. The steps every removal shares are its runner's (removal_runner.go).
type workerRollout struct {
	s       *MachinePoolScope
	clients *poolClients
	pool    *kubernetesservice.WorkerPool
	workers []kubernetesservice.Worker
	// workload is the workload cluster's Nodes; no client while not connected.
	workload workloadNodes
	// marked are the pool's workers whose Nodes carry this pool's drain-owner marker (scaleDownInput.marked).
	marked []string
	// account is the IBM account of the cluster, for provider IDs.
	account string
	// summary is SummarizeRollout's answer of this reconcile.
	summary RolloutSummary
	// caCutoff is the cutoff of the CA rotation the control plane drives while IBM waits for the workers
	// (CARotationCutoff); the zero time while there is none.
	caCutoff time.Time
	// caListing is IBM's listing of the cluster's workers at the start of that rotation (CARotationListingOf); the zero
	// value while there is none.
	caListing CARotationListing
	// countsKnown is false while the workload cluster is not connected and a decision needs the Nodes' creation times:
	// spec.rollout.after has passed, a CA rotation waits for the workers, or workers run another operating system than
	// the pool's while CAPIBM replaces them for it. The summary then does not know which workers are due.
	countsKnown bool
	// nodesRead is true when this reconcile read the Nodes of the pool's workers (readNodes): only then does
	// ReplaceProgress know which Nodes are Ready, and only then may the report name the workers it waits for.
	nodesRead bool

	// victim is the worker being replaced or replaced next; "" when no worker is due and none is in flight.
	victim string
	// victimClass is why the victim is replaced (WorkerUpdateDecision.DueBecause), or its class when it is no longer due.
	victimClass WorkerUpdateClass
	// triggerActive is DisruptionObservation.TriggerActive: the victim is listed and still due.
	triggerActive bool
	// needsNodeDate is true while the workload cluster is not connected and only spec.rollout.after keeps the victim due
	// (classifyVictim): only the creation time of its Node, which is read there, says whether it does, so the replace
	// makes no IBM call (holdForNodeDate) until the workload cluster is connected.
	needsNodeDate bool
	// resumed is true when the replace resumes from the victim's drain-owner marker because status.disruption was lost.
	resumed bool
	// replacement is IBM's progress with the victim's replace.
	replacement ReplaceProgressResult
	// token is the Cluster's disruption token; runner carries out the shared steps. Both nil without a victim.
	token  *DisruptionToken
	runner *removalRunner
	// preCall is the pre-call gate of this reconcile, which the report reads to tell the settle delay between workers.
	preCall DisruptionCheckResult
	// calledIBM is true once this reconcile's step went for the replace's IBM call (StepCallIBM), whether or not IBM
	// answered: growWhileReplacing then sends no growth in the same reconcile.
	calledIBM bool
	// operatingSystemPending is the WorkersUpToDate message of a change of the pool's operating system that CAPIBM
	// requested and IBM's pool listing does not show yet (machinepool_os.go); "" when none is pending. While no worker is
	// due, reportIdle reports it instead of an up-to-date pool.
	operatingSystemPending string
}

// newWorkerRollout observes the worker rollout of the pool: the Nodes of the pool's workers when a decision needs
// them, the summary, the victim, and, with a victim, IBM's progress with it, the token and the runner. It also
// records the time the rollout decision changes without a watched change (MachinePoolScope.RolloutRecheckAt).
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the observations of reconcileSize (newScaleDownInput).
//   - triggerGone treats the replace in flight as no longer wanted: a failing pool guard leaves the pool without a valid
//     spec, and every failing guard forbids an IBM mutation.
func (s *MachinePoolScope) newWorkerRollout(ctx context.Context, in scaleDownInput, triggerGone bool) (*workerRollout, error) {
	ro := &workerRollout{s: s, clients: in.clients, pool: in.pool, workers: in.workers, workload: in.workload, marked: in.marked}
	ro.caCutoff, _ = CARotationCutoff(s.ControlPlane, s.params.Clock.Now())
	ro.caListing = CARotationListingOf(s.ControlPlane, s.params.Clock.Now())
	var err error
	if ro.account, err = AccountIDFromCRN(s.ControlPlane.Status.ClusterCRN); err != nil {
		return nil, fmt.Errorf("finding the Nodes of pool %s: %w", s.Pool.Spec.PoolName, err)
	}
	nodes, err := ro.readNodes(ctx)
	if err != nil {
		return nil, err
	}
	created := nodeCreationTimes(nodes)
	if !ro.nodesRead && ro.workload.client != nil {
		// The class of a worker on another operating system than the pool's, and whether IBM gave the workers it created
		// since the change that operating system, need the Nodes' creation times whatever spec.rollout.after and a CA
		// rotation say (PlanOperatingSystemRollout). The listing of every Node of this reconcile (readWorkloadNodes) has
		// them, so no further workload-cluster read is made, and they change no other decision: rollout.after and the CA
		// rotation's cutoff read them only while in force (datesNeeded), and then readNodes has read them already.
		created = nodeCreationTimes(ro.listedPoolNodes())
	}
	if ro.summary, err = ro.summarize(created); err != nil {
		return nil, err
	}
	// After the summary, which tells whether the operating system needs the Nodes, and before recordCARotation, which
	// leaves status.caRotation as it is while the counts are not known.
	ro.countsKnown = ro.workload.client != nil || (!ro.datesNeeded() && !ro.operatingSystemNeedsNodes())
	ro.recordCARotation()
	ro.chooseVictim(in, created)
	if ro.victim == "" {
		ro.recordRecheck(time.Time{})
		return ro, nil
	}
	if !ro.nodesRead && ro.workload.client != nil && s.Pool.Status.Disruption.Operation == "" && !ro.resumed {
		// A replace starts only while every other worker of the pool has a Node that is Ready for minReadySeconds
		// (DisruptionGates.OthersAvailable), so its Gated step needs their Nodes too. The listing of every Node of this
		// reconcile (readWorkloadNodes) has them, so no further workload-cluster read is made.
		nodes, ro.nodesRead = ro.listedPoolNodes(), true
	}
	ro.triggerActive = ro.triggerActive && !triggerGone
	if err := ro.observeReplace(nodes); err != nil {
		return nil, err
	}
	if ro.token, err = s.disruptionToken(); err != nil {
		return nil, err
	}
	if ro.runner, err = ro.newRunner(); err != nil {
		return nil, err
	}
	// The victim comes from its Node's drain-owner marker because status.disruption was lost: the drain is not
	// announced again (removalRunner.record).
	ro.runner.resumed = ro.resumed
	return ro, nil
}

// readNodes returns the Node of every worker of the pool that IBM does not list as deleted, by worker ID, when this
// reconcile's decision needs them: spec.rollout.after has passed or a CA rotation waits for the workers (the Nodes'
// creation times, datesNeeded), or a replace waits for its replacement (the Nodes' Ready times). Otherwise, and while
// the workload cluster is not connected, it returns none and makes no workload-cluster call. It records whether it read
// them (nodesRead). ctx is the reconcile context.
func (ro *workerRollout) readNodes(ctx context.Context) (map[string]*corev1.Node, error) {
	waitsForReplacement := ro.s.Pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForReplacement
	if ro.workload.client == nil || (!ro.datesNeeded() && !waitsForReplacement) {
		return nil, nil
	}
	var ids []string
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && w.ActualState != WorkerStateDeleted {
			ids = append(ids, w.ID)
		}
	}
	nodes, err := workerNodes(ctx, ro.workload.client, ro.account, ro.s.ControlPlane.Status.ClusterID, ids)
	if err != nil {
		return nil, err
	}
	ro.nodesRead = true
	return nodes, nil
}

// listedPoolNodes returns the Node of every worker of the pool that IBM does not list as deleted, by worker ID, from the
// Nodes this reconcile listed (workloadNodes.nodes), with the same answer workerNodes gives through the provider ID
// index: a worker without a Node has no entry, and of two Nodes with one provider ID the first by name is taken.
func (ro *workerRollout) listedPoolNodes() map[string]*corev1.Node {
	clusterID := ro.s.ControlPlane.Status.ClusterID
	byProviderID := map[string]string{}
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && w.ActualState != WorkerStateDeleted {
			byProviderID[ProviderID(ro.account, clusterID, w.ID)] = w.ID
		}
	}
	nodes := map[string]*corev1.Node{}
	for i := range ro.workload.nodes {
		node := &ro.workload.nodes[i]
		id, found := byProviderID[node.Spec.ProviderID]
		if !found || node.Spec.ProviderID == "" {
			continue
		}
		if first, seen := nodes[id]; !seen || node.Name < first.Name {
			nodes[id] = node
		}
	}
	return nodes
}

// workerNodes finds the Node of each worker by its provider ID through ClusterCache's NodeProviderIDIndex (the index
// is registered in SetupClusterCache), as Cluster API's Machine controller finds a Machine's Node. A worker without a
// Node has no entry; should two Nodes carry one provider ID, the first by name is taken, so that the answer is
// deterministic.
//
// Parameters:
//   - ctx is the reconcile context.
//   - workload is the workload cluster's cached client.
//   - account, clusterID name the IBM cluster (AccountIDFromCRN, status.clusterID).
//   - workerIDs are the workers.
func workerNodes(ctx context.Context, workload client.Client, account, clusterID string, workerIDs []string) (map[string]*corev1.Node, error) {
	nodes := make(map[string]*corev1.Node, len(workerIDs))
	for _, id := range workerIDs {
		list := &corev1.NodeList{}
		if err := workload.List(ctx, list, client.MatchingFields{index.NodeProviderIDField: ProviderID(account, clusterID, id)}); err != nil {
			return nil, fmt.Errorf("finding the Node of worker %s by its provider ID: %w", id, err)
		}
		if len(list.Items) == 0 {
			continue
		}
		slices.SortFunc(list.Items, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
		nodes[id] = &list.Items[0]
	}
	return nodes, nil
}

// nodeCreationTimes returns the creationTimestamp of each worker's Node, for ClassifyWorkerUpdate. nodes are the Nodes
// by worker ID.
func nodeCreationTimes(nodes map[string]*corev1.Node) map[string]time.Time {
	created := make(map[string]time.Time, len(nodes))
	for id, node := range nodes {
		created[id] = node.CreationTimestamp.Time
	}
	return created
}

// nodeReadySince returns when node became Ready, and false when it is not Ready. The Ready condition's
// lastTransitionTime is the time; a Node that reports none counts from its creation.
//
// Parameters:
//   - node is the Node.
func nodeReadySince(node *corev1.Node) (time.Time, bool) {
	for _, c := range node.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		if c.Status != corev1.ConditionTrue {
			return time.Time{}, false
		}
		if c.LastTransitionTime.IsZero() {
			return node.CreationTimestamp.Time, true
		}
		return c.LastTransitionTime.Time, true
	}
	return time.Time{}, false
}

// rolloutAfterPassed reports whether spec.rollout.after is set and has passed.
func (ro *workerRollout) rolloutAfterPassed() bool {
	after := ro.s.Pool.Spec.Rollout.After
	return !after.IsZero() && !after.After(ro.s.params.Clock.Now())
}

// datesNeeded reports whether this reconcile's decision needs the creation times of the pool's Nodes: spec.rollout.after
// has passed, or a CA rotation waits for the workers (caCutoff; whatever the policy, since status.caRotation counts the
// pool's workers older than the cutoff, a Manual pool's too).
func (ro *workerRollout) datesNeeded() bool {
	return ro.rolloutAfterPassed() || !ro.caCutoff.IsZero()
}

// recordCARotation writes status.caRotation, the pool's part of a CA rotation the control plane drives: while there is
// a cutoff and the summary knows the Nodes' creation times, the cutoff and the number of the pool's workers still to
// replace for it, which is every worker IBM created before it (RolloutSummary.CARotationWorkers: by its Node or by
// IBM's listing at the rotation's start, so also the workers that never joined, which IBM's rotate counts) plus a
// replace of this pool in flight whose victim is no longer listed among them (IBM removes it, and its replacement has
// no Node yet), so that the control plane does not ask IBM to rotate while a replace runs. Without a cutoff the field
// is removed. While the counts are not known (the workload cluster is not connected) the field is left as it is: the
// control plane then waits on the last count, which only a newer Node, never an older one, could have changed.
func (ro *workerRollout) recordCARotation() {
	status := &ro.s.Pool.Status
	switch {
	case ro.caCutoff.IsZero():
		status.CARotation = infrav1.PoolCARotationStatus{}
	case ro.countsKnown:
		left := len(ro.summary.CARotationWorkers)
		disruption := status.Disruption
		if disruption.Operation == infrav1.WorkerDisruptionOperationReplace && len(disruption.WorkerIDs) > 0 &&
			!slices.Contains(ro.summary.CARotationWorkers, disruption.WorkerIDs[0]) {
			left++
		}
		status.CARotation = infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(ro.caCutoff),
			WorkersToReplace: ptr.To(clampInt32(int64(left)))}
	}
}

// summarize is SummarizeRollout for this reconcile.
//
// Parameters:
//   - created are the creation times of the workers' Nodes (nodeCreationTimes).
func (ro *workerRollout) summarize(created map[string]time.Time) (RolloutSummary, error) {
	summary, err := SummarizeRollout(ro.rolloutInput(created))
	if err != nil {
		return RolloutSummary{}, fmt.Errorf("summarizing the worker rollout of pool %s: %w", ro.s.Pool.Spec.PoolName, err)
	}
	return summary, nil
}

// rolloutInput is the RolloutInput of this reconcile.
//
// Parameters:
//   - created are the creation times of the workers' Nodes.
func (ro *workerRollout) rolloutInput(created map[string]time.Time) RolloutInput {
	return RolloutInput{Workers: ro.workers, PoolID: ro.pool.ID, SizePerZone: ro.pool.SizePerZone,
		Zones: len(scaleDownZones(ro.pool, ro.s.Pool)), ControlPlaneMinor: ro.s.controlPlaneMinor(), PoolOperatingSystem: ro.pool.OperatingSystem,
		DesiredOperatingSystem: ro.s.Pool.Spec.OperatingSystem, OperatingSystemSince: ro.s.Pool.Status.OperatingSystemObservedTime.Time,
		Policy: ro.s.Pool.Spec.WorkerUpdates.Policy, RolloutAfter: ro.s.Pool.Spec.Rollout.After.Time, CARotationCutoff: ro.caCutoff,
		CARotationListing: ro.caListing, NodeCreated: created, NodesListed: ro.workload.client != nil, Now: ro.s.params.Clock.Now()}
}

// chooseVictim picks the worker the rollout works on: the replace in flight (status.disruption), a replace whose status
// was lost and whose victim's Node still carries this pool's drain-owner marker (as after a controller restart or a
// clusterctl move), or the next due worker (PickReplacement). A lost status resumes as a replace only when exactly one
// Node of the pool is marked, the MachinePool asks for no fewer workers than IBM's pool has, and that worker is still
// due; any other marked set is a scale-down's, which the scale-down resumes or gives up. It also decides whether the
// trigger of the replace is active: the victim is listed, not deleted, and still due.
//
// Parameters:
//   - in are the observations of reconcileSize.
//   - created are the creation times of the workers' Nodes.
func (ro *workerRollout) chooseVictim(in scaleDownInput, created map[string]time.Time) {
	disruption := ro.s.Pool.Status.Disruption
	switch {
	case disruption.Operation == infrav1.WorkerDisruptionOperationReplace && len(disruption.WorkerIDs) > 0:
		ro.victim = disruption.WorkerIDs[0]
	case disruption.Operation == "" && len(in.marked) == 1 && in.desired >= ro.pool.SizePerZone:
		ro.victim, ro.resumed = in.marked[0], true
	case ro.summary.HasNext:
		ro.victim, ro.victimClass, ro.triggerActive = ro.summary.Next.Worker.ID, ro.summary.Next.Decision.DueBecause, true
		return
	default:
		return
	}
	ro.classifyVictim(created)
	if ro.resumed && !ro.triggerActive {
		ro.victim, ro.resumed = "", false
	}
}

// classifyVictim decides whether the victim of a replace in flight, or of one resumed from its marker, is still due
// (TriggerActive), and why. While the workload cluster is not connected the victim's Node cannot be read; its creation
// time never changes, and it was before spec.rollout.after, the CA rotation's cutoff, or the time IBM's pool showed its
// operating system (status.operatingSystemObservedTime) when the victim was picked for that reason, so the victim keeps
// that classification for as long as a trigger stays (earliestTrigger): spec.rollout.after set and passed, the CA
// rotation's cutoff in force, or the operating system replaced (OperatingSystemRollout.Replace). A rollout.after removed
// meanwhile, a CA rotation that moved on or whose rotateAfter was removed, or a spec.operatingSystem removed still ends
// the trigger, and so does a policy set back to Manual, which ends every trigger but spec.rollout.after.
//
// That made-up Node time is older than any spec.rollout.after that has passed, whether or not the real Node is, and
// CAPIBM never clears the field: a pool that rolled once keeps a passed one that asks for no worker any more, so
// spec.rollout.after alone would keep every disconnected victim due. A victim that only spec.rollout.after keeps due
// (DueBecause RolloutRequested; under Manual that is every due victim, also the victim of a CA rotation's or an
// operating system's replace that CAPIBM started under Automatic before the policy was set back to Manual) therefore
// stays due but makes no IBM call until the workload cluster dates its Node (needsNodeDate, holdForNodeDate). The
// made-up time changes nothing else: every replace sends update=true. A victim that IBM's listing at the start of the CA
// rotation places before the cutoff (CARotationListing, CreatedBeforeCARotationCutoff) stays due for the rotation by
// that listing, also when it has no Node.
//
// Parameters:
//   - created are the creation times of the workers' Nodes.
func (ro *workerRollout) classifyVictim(created map[string]time.Time) {
	w, listed := workerByID(ro.workers, ro.victim)
	if !listed || w.ActualState == WorkerStateDeleted {
		return
	}
	in := ro.rolloutInput(created)
	nodeCreated := created[ro.victim]
	madeUp := false
	if trigger := earliestTrigger(in); ro.workload.client == nil && !trigger.IsZero() {
		nodeCreated, madeUp = trigger.Add(-time.Nanosecond), true
	}
	decision, err := classifyWorker(workerClassification{worker: w, controlPlaneMinor: in.ControlPlaneMinor,
		operatingSystem: ro.summary.OperatingSystem, policy: in.Policy, rolloutAfter: in.RolloutAfter, caCutoff: in.CARotationCutoff,
		caListing: in.CARotationListing, nodeCreated: nodeCreated, nodesListed: in.NodesListed, now: in.Now})
	if err != nil {
		// The policy and the clock were validated by SummarizeRollout; an error here leaves the trigger inactive.
		return
	}
	ro.victimClass, ro.triggerActive = decision.DueBecause, decision.Due
	if !decision.Due {
		ro.victimClass = decision.Class
	}
	// The victim stays due, so the replace is not given up (abort needs the workload cluster anyway), and a call IBM may
	// have taken is still followed; only a new IBM call waits.
	ro.needsNodeDate = madeUp && decision.DueBecause == WorkerUpdateRolloutRequested
}

// holdForNodeDate is the decision that replaces the IBM call (StepCallIBM, the first call or one repeated after
// DisruptionSettleDelay) of a replace that only spec.rollout.after keeps due while the workload cluster is not connected
// (needsNodeDate). It holds in phase WaitingForIBM with the Nodes as they are (WaitingForWorkloadCluster), rechecked at
// guardedPoll; once the workload cluster is connected the victim's Node is dated, and the replace goes on while a
// trigger keeps the victim due, or is given up (its Node not older than spec.rollout.after, and nothing else asking for
// it under the pool's policy). This costs a replace that the owner did ask for little: it
// could not complete without the workload cluster anyway, because its replacement's Node is only seen there (the
// replace waits in WaitingForReplacement until then). It is deterministic, so a repeated reconcile writes no status.
func (ro *workerRollout) holdForNodeDate() DisruptionDecision {
	return DisruptionDecision{Step: StepHold, Phase: infrav1.WorkerDisruptionPhaseWaitingForIBM,
		Reason: ReasonWaitingForWorkloadCluster, Message: fmt.Sprintf("the workload cluster is not connected, and only "+
			"spec.rollout.after (%s) can make this worker due, which the creation time of its Node decides: no IBM call is "+
			"made until CAPIBM reads it there, then the replace goes on or is given up; the drained Nodes stay cordoned",
			rfc3339(ro.s.Pool.Spec.Rollout.After.Time))}
}

// observeReplace computes IBM's progress with the victim's replace (ReplaceProgress) from this reconcile's listing, the
// published provider IDs and the Nodes, and records when the replacement's soak ends.
//
// Parameters:
//   - nodes are the Nodes of the pool's workers, by worker ID (readNodes).
func (ro *workerRollout) observeReplace(nodes map[string]*corev1.Node) error {
	readySince := make(map[string]time.Time, len(nodes))
	for id, node := range nodes {
		if since, ready := nodeReadySince(node); ready {
			readySince[id] = since
		}
	}
	clusterID := ro.s.ControlPlane.Status.ClusterID
	progress, err := ReplaceProgress(ReplaceProgressInput{Workers: ro.workers, PoolID: ro.pool.ID, Victim: ro.victim,
		SizePerZone: ro.pool.SizePerZone, Zones: len(scaleDownZones(ro.pool, ro.s.Pool)),
		StillPublished:      slices.Contains(ro.s.Pool.Spec.ProviderIDList, ProviderID(ro.account, clusterID, ro.victim)),
		NodeReadySince:      readySince,
		MinReadySeconds:     ptr.Deref(ro.s.MachinePool.Spec.Template.Spec.MinReadySeconds, 0),
		ReplacedWithoutNode: ro.summary.ReplacedWithoutNode,
		Now:                 ro.s.params.Clock.Now()})
	if err != nil {
		return fmt.Errorf("observing the replace of worker %s of pool %s: %w", ro.victim, ro.s.Pool.Spec.PoolName, err)
	}
	ro.replacement = progress
	ro.recordRecheck(progress.ReadyAt)
	return nil
}

// recordRecheck records on the scope the earliest time at which the rollout decision changes without a watched
// change: spec.rollout.after while it is ahead (the rollout starts then), or the end of the soak of a Node the replace
// waits for (ReplaceProgressResult.ReadyAt), before it starts or for its replacement.
//
// Parameters:
//   - soakEnds is ReplaceProgressResult.ReadyAt; zero for none.
func (ro *workerRollout) recordRecheck(soakEnds time.Time) {
	at := soakEnds
	if after := ro.s.Pool.Spec.Rollout.After.Time; after.After(ro.s.params.Clock.Now()) && (at.IsZero() || after.Before(at)) {
		at = after
	}
	ro.s.rolloutRecheckAt = at
}

// newRunner builds the replace's runner (removal_runner.go): the victim and its Node, ReplaceWorker with update=true
// (IBM's newest fix pack of the control plane's minor, ReplaceWithUpdateLandsOnControlPlaneMinor) whatever made the
// victim due, reports on WorkersUpToDate in the rollout's words (reportUpToDate), IBM's refusal recorded there with
// replaceRefusalMessage, which only a refusal writes (lastCallRefused tells it apart from the pre-call gate's holds
// that way), and the cluster state the control plane observed. IBM's answers that the common error handling
// classifies (a 403 for a missing Kubernetes Service role, a 401, a 400) are reported on WorkersUpToDate too, with the
// reason IBMAPIError and IBM's code only (an incident ID changes with every call): WorkerPoolReady is reported afresh
// from IBM's pool on every reconcile (reportReadiness), so the answer would be gone from status by the reconcile that
// the status patch triggers, and the runner's refusalHold keeps it on WorkersUpToDate for the rest of
// DisruptionSettleDelay.
func (ro *workerRollout) newRunner() (*removalRunner, error) {
	clusterID, resourceGroupID := ro.s.ControlPlane.Status.ClusterID, ro.s.InfraCluster.Spec.ResourceGroup.ID
	victim, kubernetes, s := ro.victim, ro.clients.kubernetes, ro.s
	return newRemovalRunner(removalRunnerInput{
		scope: s, clients: ro.clients, pool: ro.pool,
		operation: infrav1.WorkerDisruptionOperationReplace, victims: []string{victim}, clusterState: s.ControlPlane.Status.State,
		call: removalCall{op: kubernetesservice.OpReplaceWorker,
			action: fmt.Sprintf("replacing worker %s of IBM cluster %s", victim, clusterID),
			send: func(ctx context.Context) error {
				// update=true always: the worker comes back on IBM's newest fix pack of the control plane minor. No
				// replace of CAPIBM's keeps a worker's version: under Automatic the pool takes IBM's updates anyway,
				// and under Manual only the owner's spec.rollout.after makes a worker due, which asks for the update.
				err := kubernetes.ReplaceWorker(ctx, clusterID, resourceGroupID, victim, true)
				if err == nil {
					s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventWorkerReplaceRequested,
						"asked IBM to replace worker %s of pool %s with update=true (%s)", victim, s.Pool.Spec.PoolName, ro.victimClass)
				}
				return err
			}},
		refusal: refusalRecord{condition: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, status: metav1.ConditionFalse,
			message: replaceRefusalMessage},
		report: ro.reportUpToDate, reportCallError: ro.reportCallError, workload: ro.workload.client,
		victimNodes: VictimNodes(ro.workload.nodes, ro.account, clusterID, []string{victim}),
	})
}

// reportCallError reports IBM's answer to ReplaceWorker that the common error handling classified (the runner's
// reportCallError) on WorkersUpToDate=False, in the rollout's words: the progress and the worker, then ibmProblemOn's
// message, which names the call and carries IBM's code only, never the incident ID.
//
// Parameters:
//   - reason is the condition reason, IBMAPIError, which reportUpToDate writes as WorkersUpToDate's own constant.
//   - message is ibmProblemOn's message.
func (ro *workerRollout) reportCallError(reason, message string) {
	ro.reportUpToDate(DisruptionDecision{Reason: DisruptionReason(reason), Message: message})
}

// reconcile runs the rollout once: one step of the replace in flight or of the next due worker, or, when no worker is
// due, the WorkersUpToDate report. ctx is the reconcile context; readiness is the WorkerPoolReady outcome of this
// reconcile, which is returned when the rollout has nothing to wait for, and when it requeues sooner than a rollout
// that only waits (rolloutOutcome). Without a worker to replace the pool is idle, and a disruption token it kept from a
// removal that never recorded itself is released (MachinePoolScope.releaseIdleToken): no other step of the pool would
// release it.
func (ro *workerRollout) reconcile(ctx context.Context, readiness Outcome) Outcome {
	if ro.victim == "" {
		if err := ro.s.releaseIdleToken(ctx, ro.workload, ro.marked); err != nil {
			return Transient(err)
		}
		ro.reportIdle()
		return readiness
	}
	return rolloutOutcome(ro.run(ctx), readiness)
}

// growthRetryDelay is how long CAPIBM waits before it asks IBM again for a growth that IBM refused (a 400, or a 403 for
// a missing role) while a replace of the pool runs. It is the 15 minutes after which the controllers recheck a condition
// that needs a human (IntervalTerminalRecheck), so that a refused growth is asked again as often with a replace in
// flight as without one. Without a replace the Terminal outcome alone spaces the calls; with one the reconciles come at
// the replace's cadence (every drainRetryInterval while it drains), and each of them would send the refused resize again.
const growthRetryDelay = 15 * time.Minute

// growthRetryNote is the end of the WorkerPoolReady message of a growth that IBM refused while a replace of the pool
// runs: it says when CAPIBM asks IBM again. Status has no field for IBM's answer to a call (no API change), so the
// condition is the record, as for the refused call of a removal (refusalRecord), and heldGrowth reads the time back
// (growthRetryTime). The note names the size per zone asked for, so that a request for another size is not held by it,
// and gives the time in RFC 3339 UTC, the form the operator reads too.
//
// Parameters:
//   - desired is the size per zone that IBM refused.
//   - at is when CAPIBM asks again.
func growthRetryNote(desired int64, at time.Time) string {
	return "; while a worker of the pool is replaced, " + growthRetryMarker(desired) + bindingTime(at)
}

// growthRetryMarker is the part of growthRetryNote that precedes the retry time; growthRetryTime looks for it.
//
// Parameters:
//   - desired is the size per zone that IBM refused.
func growthRetryMarker(desired int64) string {
	return fmt.Sprintf("CAPIBM asks IBM again for %d workers per zone at ", desired)
}

// growthRetryTime returns the retry time that growthRetryNote wrote into message for desired, and true. It returns the
// zero time and false when message carries no note for desired or its time does not parse, so that a damaged record
// never holds a growth.
//
// Parameters:
//   - message is the WorkerPoolReady message; notes of the reconcile may follow the note.
//   - desired is the size per zone the MachinePool asks for now.
func growthRetryTime(message string, desired int64) (time.Time, bool) {
	_, rest, found := strings.Cut(message, growthRetryMarker(desired))
	if !found {
		return time.Time{}, false
	}
	if end := strings.IndexAny(rest, "; "); end >= 0 {
		rest = rest[:end]
	}
	at, err := time.Parse(time.RFC3339, rest)
	if err != nil {
		return time.Time{}, false
	}
	return at, true
}

// heldGrowth returns the outcome of a growth to desired that IBM refused less than growthRetryDelay ago while a replace
// of the pool ran, and true, when WorkerPoolReady still records that refusal as it was written: status False, reason
// IBMAPIError, the growthRetryNote of desired with a time still ahead, and the pool's current generation. An edit of the
// pool's spec, such as the spec.flavor or spec.zones that a 400 asks to check, changes the generation and asks again at
// once; a MachinePool that asks for another size does too, since the note names the size. The condition is left as it
// was written. Otherwise it returns false and the growth is asked for.
//
// Parameters:
//   - desired is the size per zone the MachinePool asks for.
func (ro *workerRollout) heldGrowth(desired int64) (Outcome, bool) {
	recorded := conditions.Get(ro.s.Pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
	if recorded == nil || recorded.Status != metav1.ConditionFalse || recorded.Reason != MachinePoolIBMAPIErrorReason ||
		recorded.ObservedGeneration != ro.s.Pool.Generation {
		return Outcome{}, false
	}
	retryAt, found := growthRetryTime(recorded.Message, desired)
	if !found || !ro.s.params.Clock.Now().Before(retryAt) {
		return Outcome{}, false
	}
	return Terminal(recorded.Reason, recorded.Message), true
}

// growWhileReplacing runs the replace in flight and the growth the MachinePool asks for in the same reconcile. Growth is
// requested at once, and the replace must keep running meanwhile: IBM may refuse the growth (a 400, or a 403 for a
// missing role) or the cluster state may forbid it (an unsupported or scaled-down cluster takes no growth), and a replace that waited
// for the growth would then never complete, with its Node cordoned and the Cluster's disruption token held, so that
// every other pool's scale-down, replace and deletion would wait too. The replace goes first: its steps after the IBM
// call only observe and wait, and when its step goes for the IBM call (ReplaceWorker), the growth waits for the next
// reconcile, so that a reconcile still sends at most one IBM mutation.
//
// A growth that IBM refuses is a Terminal outcome, which the controller would recheck after IntervalTerminalRecheck, but
// the replace keeps the reconciles at its own cadence. So while the replace stays in flight, the refusal's message ends
// with when CAPIBM asks again (growthRetryNote), and the growth is not sent before then (heldGrowth). Returning the
// Terminal outcome instead would slow the replace's drain and waits to the terminal recheck.
//
// An error or IBM's rate limit (Transient, RateLimited) of either is returned, the replace's first, so that its error
// and backoff reach the controller. Otherwise the outcome is the replace's while it runs, or the growth's when the
// replace is done or the growth requeues sooner (rolloutOutcome); a refused growth is thus returned once the replace is
// done.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - desired is the size per zone the MachinePool asks for; larger than the pool's.
func (ro *workerRollout) growWhileReplacing(ctx context.Context, clients *poolClients, desired int64) Outcome {
	replace := ro.run(ctx)
	if ro.calledIBM {
		return replace
	}
	grow, held := ro.heldGrowth(desired)
	if !held {
		grow = ro.s.growPool(ctx, clients, ro.pool, desired)
		// A replace that completed in this reconcile needs no hold: the next reconcile grows without one, and the note
		// would name a replace that is over.
		if grow.Kind == OutcomeTerminal && grow.Reason == MachinePoolIBMAPIErrorReason &&
			ro.s.Pool.Status.Disruption.Operation == infrav1.WorkerDisruptionOperationReplace {
			grow.Message += growthRetryNote(desired, ro.s.params.Clock.Now().Add(growthRetryDelay))
			ro.s.report(grow.Reason, grow.Message)
		}
	}
	switch {
	case replace.Kind == OutcomeTransient || replace.Kind == OutcomeRateLimited:
		return replace
	case grow.Kind == OutcomeTransient || grow.Kind == OutcomeRateLimited:
		return grow
	}
	return rolloutOutcome(replace, grow)
}

// rolloutOutcome returns the outcome of a pool reconcile that ran a step of the rollout. A step that is done leaves the
// pool's readiness outcome. A rollout that only waits (a gate, a hold, the settle delay between workers) polls at
// guardedPoll, and the pool's readiness then goes first when it polls IBM's provisioning at poolTransitionPoll: after a
// control plane minor upgrade every worker is due and gated, and a guardedPoll requeue would show the pool's growth and
// provisioning up to four times later than without a rollout. An active step (the drain, the call, the waits for
// IBM, at drainRetryInterval or poolTransitionPoll), a failure, a 429 and a condition that needs a human keep the
// rollout's outcome: none of them requeues later than the readiness poll, and a 429's Retry-After and an error's
// backoff must not be shortened. It is pure.
//
// Parameters:
//   - rollout is the outcome of the rollout's step.
//   - readiness is the WorkerPoolReady outcome of the reconcile (reportReadiness), or Done.
func rolloutOutcome(rollout, readiness Outcome) Outcome {
	switch {
	case rollout.Kind == OutcomeDone:
		return readiness
	case rollout.Kind == OutcomeNotDone && rollout.Interval == IntervalGuarded &&
		readiness.Kind == OutcomeNotDone && readiness.Interval == IntervalPoolTransition:
		return readiness
	}
	return rollout
}

// run observes, decides and carries out one step of the replace. ctx is the reconcile context.
func (ro *workerRollout) run(ctx context.Context) Outcome {
	o, err := ro.observation(ctx)
	if err != nil {
		return Transient(err)
	}
	for range maxRolloutDecisions {
		decision, err := DecideDisruptionStep(o)
		if err != nil {
			return Transient(err)
		}
		if decision.Step != StepAcquireToken {
			return ro.apply(ctx, decision)
		}
		status, err := ro.token.Acquire(ctx)
		if err != nil {
			return Transient(err)
		}
		o.Token = status.State
		if o.Drain, err = ro.drainProgress(ctx, o); err != nil {
			return Transient(err)
		}
	}
	return Transient(errors.New("managed: the worker replace did not settle on a step (programming error)"))
}

// observation is what DecideDisruptionStep reads for the replace. The gates follow the order of the Gated step; the
// workload cluster counts as connected only with a ClusterCache connection, also under both exclusion annotations: a
// replace waits in WaitingForWorkloadCluster where a pool removal would not, because it must see its replacement's
// Node become Ready, at the Gated step and, through drainProgress, in every phase before its IBM call. ctx is the
// reconcile context.
func (ro *workerRollout) observation(ctx context.Context) (DisruptionObservation, error) {
	tokenStatus, err := ro.token.Status(ctx)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The drain-owner markers of a pool that no longer exists hold no drain: they are left out of the gate, and the drain
	// step takes them over on the victim's Node.
	owners, err := ro.runner.drainingPools(ctx, ro.token, ro.workload.nodes)
	if err != nil {
		return DisruptionObservation{}, err
	}
	gate, err := ro.check(false)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The pre-call gate re-reads the cluster state of this reconcile before the settled and capacity rules: a long
	// drain can outlive the Gated check, and ReplaceWorker is never sent to a cluster that turned scaled_down or
	// unsupported meanwhile (PoolMutationAllowed; unavailable allows it).
	if ro.preCall, err = ro.runner.preCallGate(ro.check); err != nil {
		return DisruptionObservation{}, err
	}
	victim, _ := workerByID(ro.workers, ro.victim)
	controlPlaneHolds, _ := VersionUpdateHoldsWorkers(ro.s.ControlPlane, ro.s.params.Clock.Now())
	o := DisruptionObservation{
		Operation:                infrav1.WorkerDisruptionOperationReplace,
		ResumeFromNodeMarkers:    ro.resumed,
		Now:                      ro.s.params.Clock.Now(),
		IBMRequestTime:           ro.s.Pool.Status.Disruption.IBMRequestTime.Time,
		LastCallRefused:          ro.lastCallRefused(),
		CallNotTaken:             ro.callNotTaken(),
		TriggerActive:            ro.triggerActive,
		Token:                    tokenStatus.State,
		WorkloadClusterConnected: ro.runner.drain != nil,
		Gates: DisruptionGates{
			ClusterStateAllows:   ro.runner.clusterStateCheck().Allowed,
			ControlPlaneUpdating: controlPlaneHolds,
			Disruption:           gate,
			Autoscaled:           ro.pool.AutoscaleEnabled,
			AutobalanceEnabled:   zoneAutobalance(ro.pool, victim.Zone),
			// Before the replace, ReplaceProgress's waiting workers are the other workers of the pool that are not yet
			// what the replace waits for before it completes. Without the Nodes (not connected) nothing is known, which
			// fails closed.
			OthersAvailable:    ro.nodesRead && len(ro.replacement.Waiting) == 0,
			UnavailableWorkers: ro.replacement.Waiting,
			OtherDrainOwners:   owners,
		},
		PreCallGate: ro.preCall,
		IBM:         ro.replacement.Progress,
	}
	if ro.s.Pool.Status.Disruption.Operation == infrav1.WorkerDisruptionOperationReplace {
		o.Phase = ro.s.Pool.Status.Disruption.Phase
	}
	o.Drain, err = ro.drainProgress(ctx, o)
	return o, err
}

// drainProgress is DisruptionObservation.Drain for the replace: the runner's checkDrain, except that while the workload
// cluster is not connected the exclusion annotations do not count as a finished drain or volume detach. The runner's
// disconnectedProgress counts them, which lets a pool removal go on without the workload cluster, but a replace that
// did so would send ReplaceWorker without workload access, then wait in WaitingForReplacement with the Cluster's token
// held until the cluster came back, since its replacement's Node can only be seen there; and a replace given up
// meanwhile could not revert its cordon. So it holds in WaitingForWorkloadCluster before the call, with both
// annotations set, as at the Gated step. A drain or detach time limit that ran out still counts: Cluster API does the
// same, and a human set that limit deliberately. The call then goes out only when a trigger other than
// spec.rollout.after keeps the victim due (holdForNodeDate).
//
// Parameters:
//   - ctx is the reconcile context.
//   - o is the observation so far.
func (ro *workerRollout) drainProgress(ctx context.Context, o DisruptionObservation) (DrainProgress, error) {
	progress, err := ro.runner.checkDrain(ctx, o)
	if err != nil {
		return DrainProgress{}, err
	}
	if ro.runner.drain == nil {
		progress.Excluded, progress.DetachExcluded = false, false
	}
	return progress, nil
}

// check is CheckDisruption for one replace (removedReady = 1: a replace takes one ready worker away for a while, so
// rules 1 and 2 apply). IBM's cluster minimum does not hold a replace (ClusterMinimumHoldsReplace): a 1-worker IKS or
// a 2-worker ROKS cluster replaces its workers with a gap and needs no temporary extra worker. skipSettleDelay selects
// the pre-call gate. Both get the controller's first-seen times, so that a worker IBM has left transitional for longer
// than WorkerStuckAfter is reported as WorkerOperationStuck while it still holds the rollout (CheckDisruption rule 1),
// and the settle delay reads this object's lastDisruptionTime as this reconcile set it.
func (ro *workerRollout) check(skipSettleDelay bool) (DisruptionCheckResult, error) {
	pools := slices.Clone(ro.s.clusterPools)
	for i := range pools {
		if pools[i].Name == ro.s.Pool.Name {
			pools[i].Status.LastDisruptionTime = ro.s.Pool.Status.LastDisruptionTime
		}
	}
	return CheckDisruption(DisruptionCheck{
		Operation:         infrav1.WorkerDisruptionOperationReplace,
		Distribution:      ro.s.ControlPlane.Spec.Distribution,
		Now:               ro.s.params.Clock.Now(),
		Workers:           ro.workers,
		TransitionalSince: ro.s.firstSeen,
		Pools:             pools,
		RemovedReady:      1,
		SkipSettleDelay:   skipSettleDelay,
	})
}

// lastCallRefused is DisruptionObservation.LastCallRefused for the replace: a ReplaceWorker was sent, WorkersUpToDate
// still records IBM's synchronous refusal of it (the runner's recordedRefusal, whose record needs
// replaceRefusalMessage, which no other step writes), and IBM shows no effect of it: the victim is listed and IBM is
// not removing it. A replace whose trigger went away after such a refusal is then given up at once. Without the record
// (a later step reported over it, or its status patch was lost) this is false, and the replace waits for IBM as after
// any other call attempt: until IBM removes the victim, however long that takes, or until callNotTaken shows that IBM
// never took the call.
func (ro *workerRollout) lastCallRefused() bool {
	victim, listed := workerByID(ro.workers, ro.victim)
	return !ro.s.Pool.Status.Disruption.IBMRequestTime.IsZero() && listed && !WorkerBeingRemoved(victim) &&
		ro.runner.recordedRefusal() != ""
}

// callNotTaken is DisruptionObservation.CallNotTaken for the replace: a ReplaceWorker was sent DisruptionSettleDelay or
// more ago, and IBM's listing still shows the victim with no removal (no lifecycle.pendingOperation, not deleting or
// deleted). Observed on IBM Cloud 2026-11-26, IKS 1.36 in eu-de: IBM set the victim's pendingOperation to "delete"
// (and desiredState to "deleted") within seconds of replaceWorker's 204, before it drained or deleted the worker, and
// kept it until the worker was deleting; so a victim without it DisruptionSettleDelay after the call was never taken,
// for example after a server error or a timeout whose request never reached IBM. A replace whose trigger went away is
// then given up at once (uncordon, token released) instead of waiting for ever for a removal IBM never received; while
// the trigger holds, the replace is sent again (DecideDisruptionStep never repeats it within DisruptionSettleDelay).
func (ro *workerRollout) callNotTaken() bool {
	sent := ro.s.Pool.Status.Disruption.IBMRequestTime.Time
	if sent.IsZero() || ro.s.params.Clock.Now().Before(sent.Add(DisruptionSettleDelay)) {
		return false
	}
	victim, listed := workerByID(ro.workers, ro.victim)
	return listed && !WorkerBeingRemoved(victim)
}

// zoneAutobalance returns autobalanceEnabled of the zone of IBM's pool; false when IBM does not list the zone, so that
// a replace that might create no replacement never starts (fail safe).
//
// Parameters:
//   - pool is the IBM pool.
//   - zone is the victim's zone.
func zoneAutobalance(pool *kubernetesservice.WorkerPool, zone string) bool {
	for _, z := range pool.Zones {
		if z.ID == zone {
			return z.AutobalanceEnabled
		}
	}
	return false
}

// apply carries out the decision of this reconcile, one step of the replace.
//
// Parameters:
//   - ctx is the reconcile context.
//   - d is the decision.
func (ro *workerRollout) apply(ctx context.Context, d DisruptionDecision) Outcome {
	runner := ro.runner
	switch d.Step {
	case StepNone, StepWait:
		if d.ReleaseToken {
			if err := ro.token.Release(ctx); err != nil {
				return Transient(err)
			}
		}
		return runner.wait(ro.betweenWorkers(d), IntervalGuarded)
	case StepDrain:
		return runner.drainVictims(ctx, d)
	case StepWaitForVolumeDetach:
		if err := runner.announceTimeout(ctx); err != nil {
			return Transient(err)
		}
		runner.record(d.Phase)
		return runner.wait(d, IntervalDrainRetry)
	case StepHold:
		runner.record(d.Phase)
		return runner.wait(d, IntervalGuarded)
	case StepCallIBM:
		if ro.needsNodeDate {
			// Only spec.rollout.after keeps the victim due, and only the workload cluster can date its Node.
			hold := ro.holdForNodeDate()
			runner.record(hold.Phase)
			return runner.wait(hold, IntervalGuarded)
		}
		// ReplaceWorker(update=true); IBM's E1437 holds as WaitingForClusterMinimum with the Node cordoned, and the call
		// is repeated at most once per DisruptionSettleDelay (DisruptionCallOutcome).
		ro.calledIBM = true
		return runner.callIBM(ctx, d)
	case StepWaitForIBM:
		runner.record(d.Phase)
		// With the trigger gone, decideTriggerGone's message says what happens; the refusal's would promise a call.
		if hold, held := runner.refusalHold(d); held && ro.triggerActive {
			return runner.wait(hold, IntervalGuarded)
		}
		return runner.wait(d, IntervalPoolTransition)
	case StepWaitForRemoval, StepWaitForReplacement:
		runner.record(d.Phase)
		return runner.wait(d, IntervalPoolTransition)
	case StepComplete:
		return ro.finish(ctx, "")
	case StepAbort:
		return ro.abort(ctx, d)
	default:
		// StepHandOver and StepStop belong to a pool or Cluster deletion, which never reach the normal flow.
		return Transient(fmt.Errorf("managed: step %s is not a step of a worker replace (programming error)", d.Step))
	}
}

// abort carries out StepAbort: the worker is no longer due before the IBM call, or after a call IBM refused, or IBM
// removed it out of band. It uncordons what CAPIBM cordoned (only CAPIBM's changes: a cordon a human set stays),
// emits NodeUncordoned and releases the token. The replace needs the workload cluster for that: while it is not
// connected, nothing is given up. ctx is the reconcile context; d is the decision.
func (ro *workerRollout) abort(ctx context.Context, d DisruptionDecision) Outcome {
	reverted, outcome, held := ro.runner.uncordon(ctx, ro.account, []string{ro.victim}, ro.s.Pool.Status.Disruption.Phase, false)
	if held {
		return outcome
	}
	if reverted > 0 {
		ro.s.params.Recorder.Eventf(ro.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: %s", reverted, ro.s.Pool.Spec.PoolName, d.Message)
	}
	return ro.finish(ctx, d.Message)
}

// finish ends the replace: it releases the token, clears status.disruption, sets Draining False and reports
// WorkersUpToDate for the workers left. With more workers due it waits guardedPoll, so that the next worker starts
// from idle after the settle delay.
//
// Parameters:
//   - ctx is the reconcile context.
//   - givenUp says why the replace was given up, for the log; "" when it completed.
func (ro *workerRollout) finish(ctx context.Context, givenUp string) Outcome {
	if err := ro.token.Release(ctx); err != nil {
		return Transient(err)
	}
	ro.s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
	conditions.Set(ro.s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDrainingCondition,
		Status: metav1.ConditionFalse, Reason: infrav1.IBMCloudManagedMachinePoolNotDrainingReason})
	if givenUp != "" {
		ctrl.LoggerFrom(ctx).Info("The worker replace ends without replacing the worker", "worker", ro.victim, "reason", givenUp)
	}
	// The summary of this reconcile counts the workers still due: a completed victim is deleted or gone, and one that is
	// given up counts only while it is still due, as it will be picked again.
	if ro.summary.Due == 0 {
		ro.reportIdle()
		return Done()
	}
	reason := infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason
	ro.setUpToDate(metav1.ConditionFalse, reason, fmt.Sprintf("%s; the next worker starts once the cluster has settled",
		ro.progress(ro.summary.Replaced())))
	return NotDone(IntervalGuarded, reason)
}

// reportUpToDate reports a decision on WorkersUpToDate=False (the runner's report of the replace, which adds the
// Draining condition): the step's reason as WorkersUpToDate names it (upToDateReason), with the progress and the worker
// in the message. A decision without a reason leaves WorkersUpToDate as it is. d is the decision.
func (ro *workerRollout) reportUpToDate(d DisruptionDecision) {
	if d.Reason == "" {
		return
	}
	reason, detail := upToDateReason(d.Reason), d.Message
	switch {
	case d.Step != StepWait:
	case d.Reason == ReasonWaitingForClusterState:
		// The gate's generic text, replaced by the state and, on an unsupported cluster, the fix.
		detail = ro.runner.clusterStateCheck().Message
	case d.Reason == ReasonWaitingForControlPlaneUpgrade:
		_, detail = VersionUpdateHoldsWorkers(ro.s.ControlPlane, ro.s.params.Clock.Now())
	}
	if d.Reason == ReasonWaitingForReplacement {
		detail += ro.replacementDetail()
	}
	worker := "worker " + ro.victim
	if ro.victimClass != "" {
		worker += " (" + string(ro.victimClass) + ")"
	}
	ro.setUpToDate(metav1.ConditionFalse, reason, fmt.Sprintf("%s; %s: %s", ro.progress(ro.summary.Replaced()), worker, detail))
}

// replacementDetail is the part of the WaitingForReplacement message that says what the replace waits for: the workers
// that ReplaceProgress found not deployed, normal and Ready for minReadySeconds, when this reconcile read their Nodes
// (nodesRead). While the workload cluster is not connected no Node can be read, and ReplaceProgress then finds every
// worker waiting; naming them would send the operator after IBM's worker health when the connection is what holds the
// replace (and the Cluster's disruption token), so it says that instead. The reconcile that enters
// WaitingForReplacement has read no Node yet and adds nothing; the next one names the workers.
func (ro *workerRollout) replacementDetail() string {
	switch {
	case ro.workload.client == nil:
		return " (the workload cluster is not connected, so CAPIBM cannot read whether the Nodes are Ready; the replace " +
			"goes on once it is connected)"
	case !ro.nodesRead || len(ro.replacement.Waiting) == 0:
		return ""
	}
	return fmt.Sprintf(" (%s not yet deployed, normal and Ready for spec.template.spec.minReadySeconds)", listWorkers(ro.replacement.Waiting))
}

// progress is the progress part of a rollout message: "replaced <k> of <n>" (reason RollingOut), or, while the Nodes'
// creation times cannot be read, only that the pool is rolling out; either way followed by the count of workers that
// still run another operating system than the pool's while CAPIBM replaces them for it (operatingSystemNote).
//
// Parameters:
//   - replaced is k.
func (ro *workerRollout) progress(replaced int) string {
	if !ro.countsKnown {
		return "rolling out pool " + ro.s.Pool.Spec.PoolName + ro.operatingSystemNote()
	}
	return fmt.Sprintf("replaced %d of %d", max(replaced, 0), ro.summary.Workers) + ro.operatingSystemNote()
}

// operatingSystemNote says how many workers of the pool a change of its operating system still has to replace, for
// example " (3 workers still run another operating system than the pool's UBUNTU_24_64)"; "" when none does or CAPIBM
// does not replace them for it (OperatingSystemRollout.Replace), which the idle report then names.
func (ro *workerRollout) operatingSystemNote() string {
	plan := ro.summary.OperatingSystem
	switch n := ro.summary.OtherOperatingSystem; {
	case n == 0 || !plan.Replace:
		return ""
	case n == 1:
		return fmt.Sprintf(" (1 worker still runs another operating system than the pool's %s)", plan.Pool)
	default:
		return fmt.Sprintf(" (%d workers still run another operating system than the pool's %s)", n, plan.Pool)
	}
}

// operatingSystemNeedsNodes reports whether this reconcile's decision about the workers' operating systems needs the
// Nodes' creation times: workers run another operating system than the pool's, and CAPIBM replaces them for it, which
// it does only under the Automatic policy. Under Manual CAPIBM only reports such workers, which needs no Node, so a
// workload cluster that is not connected does not hold the report; the Nodes this reconcile lists anyway still tell a
// replacement IBM did not give the pool's operating system (OperatingSystemRollout.NotApplied).
func (ro *workerRollout) operatingSystemNeedsNodes() bool {
	return ro.automatic() && ro.summary.OperatingSystem.Replace && ro.summary.OtherOperatingSystem > 0
}

// automatic reports whether the pool's spec.workerUpdates.policy is Automatic, the only policy under which CAPIBM
// replaces workers on its own; any other value, the omitted field too, is Manual.
func (ro *workerRollout) automatic() bool {
	return ro.s.Pool.Spec.WorkerUpdates.Policy == infrav1.WorkerUpdatePolicyAutomatic
}

// reportIdle reports WorkersUpToDate while no worker is due and none is replaced, in this order:
//   - WaitingForWorkloadCluster while the workload cluster is not connected and a decision needs the Nodes' creation
//     times (a CA rotation waits for the workers, spec.rollout.after has passed, or workers run another operating system
//     that CAPIBM replaces), instead of a state it does not know;
//   - CARotationWaitingForRollout under the Manual policy while the control plane's CA rotation waits for workers of the
//     pool that only the owner's spec.rollout.after replaces (caRotationWaiting): IBM rotates only once they are
//     replaced, so this goes before every other report;
//   - RollingOut while a change of the pool's operating system that CAPIBM requested is not yet in IBM's pool listing,
//     was not taken by IBM yet, or waits for the cluster state (operatingSystemPending);
//   - OperatingSystemNotApplied while a worker that joined after IBM's pool showed its operating system runs another
//     one (OperatingSystemRollout.NotApplied): CAPIBM replaces no worker for its operating system then;
//   - OperatingSystemUpdateAvailable while workers run another operating system than the pool's that
//     spec.operatingSystem does not name (omitted, or not yet shown by IBM's pool), or, under the Manual policy, the one
//     it names (operatingSystemUpdateAvailable);
//   - RollingOut while the only workers on another operating system have not joined yet, so their turn is not decided;
//   - MinorUpdateAvailable under the Manual policy while workers run a minor below the control plane's (a newer fix
//     pack of other workers is named in the same message), and the pool is mixed when others run the control plane's
//     minor already;
//   - PatchUpdateAvailable under the Manual policy while IBM offers workers a newer fix pack and none is a minor behind;
//   - else UpToDate.
//
// Under Automatic no worker a minor behind, with a newer fix pack, on another operating system that CAPIBM replaces or
// older than a CA rotation's cutoff is ever idle (each is due), so these reasons only report what the Manual policy
// holds.
func (ro *workerRollout) reportIdle() {
	poolName := ro.s.Pool.Spec.PoolName
	after := ro.s.Pool.Spec.Rollout.After
	plan, other := ro.summary.OperatingSystem, ro.summary.OtherOperatingSystem
	switch {
	case !ro.countsKnown && !ro.caCutoff.IsZero() && ro.automatic():
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason,
			fmt.Sprintf("the control plane rotates the cluster's CA; CAPIBM replaces every worker of pool %s that IBM "+
				"created before %s, and it reads the Nodes through the workload cluster, which is not connected", poolName,
				rfc3339(ro.caCutoff)))
	case !ro.countsKnown && !ro.caCutoff.IsZero():
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason,
			fmt.Sprintf("the control plane rotates the cluster's CA, which IBM finishes only once every worker of pool %s that "+
				"IBM created before %s is replaced (under the Manual policy, by spec.rollout.after); CAPIBM counts them "+
				"through the workload cluster, which is not connected", poolName, rfc3339(ro.caCutoff)))
	case !ro.countsKnown && ro.rolloutAfterPassed():
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason,
			fmt.Sprintf("spec.rollout.after %s has passed; CAPIBM replaces every worker of pool %s whose Node is older, and "+
				"it reads the Nodes through the workload cluster, which is not connected", rfc3339(after.Time), poolName))
	case !ro.countsKnown:
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason,
			fmt.Sprintf("%s of pool %s %s another operating system than the pool's %s; CAPIBM replaces those whose Node joined "+
				"before IBM's pool showed it, and it reads the Nodes through the workload cluster, which is not connected",
				countWorkers(other), poolName, verbFor(other, "runs", "run"), plan.Pool))
	case ro.caRotationWaiting():
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			ro.caRotationWaitingMessage())
	case ro.operatingSystemPending != "":
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason, ro.operatingSystemPending)
	case len(plan.NotApplied) > 0:
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemNotAppliedReason,
			fmt.Sprintf("%s joined after IBM's pool %s showed %s (%s) and still %s another operating system: IBM did not give a "+
				"worker it created since then the pool's operating system, so CAPIBM replaces no worker of the pool for its "+
				"operating system while such a worker remains (%s another operating system than %s); check the pool and the "+
				"workers at IBM (`ibmcloud ks worker-pool get`, `ibmcloud ks worker get`), then replace them, for example with "+
				"spec.rollout.after", listWorkers(plan.NotApplied), poolName, plan.Pool, rfc3339(plan.Since),
				verbFor(len(plan.NotApplied), "runs", "run"), countWorkers(other)+" "+verbFor(other, "runs", "run"), plan.Pool))
	case other > 0 && (!plan.Replace || !ro.automatic()):
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason,
			ro.operatingSystemUpdateAvailable(other))
	case other > 0:
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason,
			fmt.Sprintf("%s of pool %s %s another operating system than the pool's %s and %s not joined the cluster yet; "+
				"CAPIBM looks at %s again once %s joined", countWorkers(other), poolName, verbFor(other, "runs", "run"),
				plan.Pool, verbFor(other, "has", "have"), verbFor(other, "it", "them"), verbFor(other, "its Node has", "their Nodes have")))
	case ro.summary.MinorBehind > 0:
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			ro.updateAvailableMessage())
	case ro.summary.PatchAvailable > 0:
		ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason,
			ro.updateAvailableMessage())
	default:
		message := fmt.Sprintf("no worker of pool %s is due for replacement, and IBM offers none of them a newer fix pack or minor", poolName)
		if after.After(ro.s.params.Clock.Now()) {
			message += fmt.Sprintf("; spec.rollout.after replaces every worker whose Node is older at %s", rfc3339(after.Time))
		}
		ro.setUpToDate(metav1.ConditionTrue, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReason, message)
	}
}

// caRotationWaiting reports whether the control plane's CA rotation waits for workers of this pool that CAPIBM does not
// replace on its own: the pool is not Automatic, the summary counts workers IBM created before the rotation's cutoff
// (RolloutSummary.CARotationWorkers, which needs the Nodes: countsKnown), and the pool's spec.rollout.after does not
// replace them now (caRotationReplacementOf against the rotation's rollout time, caRotationRolloutFrom: unset, before
// that time, or ahead). It is read only while no worker is due.
func (ro *workerRollout) caRotationWaiting() bool {
	if ro.caCutoff.IsZero() || !ro.countsKnown || ro.automatic() || len(ro.summary.CARotationWorkers) == 0 {
		return false
	}
	switch caRotationReplacementOf(ro.s.Pool.Spec.WorkerUpdates.Policy, ro.s.Pool.Spec.Rollout.After.Time, ro.caRolloutFrom(),
		ro.s.params.Clock.Now()) {
	case caWaitsForRollout, caRolloutScheduled:
		return true
	default:
		return false
	}
}

// caRolloutFrom is the CA rotation's rollout time (caRotationRolloutFrom): the earliest spec.rollout.after that
// replaces every worker of the pool the rotation counts, the cutoff or the later time of IBM's listing of the workers.
func (ro *workerRollout) caRolloutFrom() time.Time {
	return caRotationRolloutFrom(ro.caCutoff, ro.caListing.ListTime)
}

// caRotationWaitingMessage is the CARotationWaitingForRollout message: how many workers of the pool, and which, were
// created before the CA rotation's cutoff, that IBM finishes the rotation only once they are replaced, that CAPIBM
// replaces no worker of a Manual pool on its own, and what replaces them: a spec.rollout.after ahead at its time;
// otherwise the owner sets spec.rollout.after to a time after the rotation's rollout time (caRolloutFrom: the cutoff,
// or the later time of IBM's listing; a passed one before it is named, since it does not replace them all), which
// replaces them with IBM's update, or the Automatic policy. It is deterministic, so a repeated reconcile writes no
// status.
func (ro *workerRollout) caRotationWaitingMessage() string {
	workers, cutoff, from := ro.summary.CARotationWorkers, rfc3339(ro.caCutoff), ro.caRolloutFrom()
	message := fmt.Sprintf("%d of %d workers of pool %s (%s) %s created before %s, the cutoff of the control plane's CA "+
		"rotation, which IBM finishes only once they are replaced; under the Manual policy CAPIBM replaces none of them on its "+
		"own", len(workers), ro.summary.Workers, ro.s.Pool.Spec.PoolName, listWorkers(workers), verbFor(len(workers), "was", "were"),
		cutoff)
	after := ro.s.Pool.Spec.Rollout.After.Time
	switch {
	case after.After(ro.s.params.Clock.Now()) && !after.Before(from):
		return message + fmt.Sprintf(": spec.rollout.after replaces them at %s, one at a time and drained, with IBM's update "+
			"(onto the control plane's minor and IBM's newest fix pack of it)", rfc3339(after))
	case !after.IsZero() && from.After(ro.caCutoff):
		message += fmt.Sprintf(", and spec.rollout.after %s lies before %s, when CAPIBM listed the cluster's workers for the "+
			"rotation", rfc3339(after), rfc3339(from))
	case !after.IsZero():
		message += fmt.Sprintf(", and spec.rollout.after %s lies before the cutoff", rfc3339(after))
	}
	return message + fmt.Sprintf(": set spec.rollout.after to a time after %s to replace them, one at a time and drained, "+
		"with IBM's update (onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: "+
		"Automatic", caRolloutFromText(ro.caCutoff, from))
}

// operatingSystemUpdateAvailable is the OperatingSystemUpdateAvailable message: other workers of the pool run another
// operating system than IBM's pool, and CAPIBM does not replace them for it, because spec.operatingSystem does not name
// the pool's, or because the pool keeps the Manual policy, under which only the owner's spec.rollout.after replaces
// workers; it names the fix. Under Manual it names the time spec.rollout.after must be later than (the change's
// status.operatingSystemObservedTime: a worker whose Node joined since has had the pool's operating system to get), and
// a spec.rollout.after ahead.
//
// Parameters:
//   - other is the number of those workers.
func (ro *workerRollout) operatingSystemUpdateAvailable(other int) string {
	plan, desired := ro.summary.OperatingSystem, ro.s.Pool.Spec.OperatingSystem
	head := fmt.Sprintf("%d of %d workers run another operating system than IBM's pool %s (%s)", other, ro.summary.Workers,
		ro.s.Pool.Spec.PoolName, plan.Pool)
	switch {
	case desired == "":
		return fmt.Sprintf("%s, and spec.operatingSystem is omitted (no opinion), so CAPIBM does not replace them for it; set "+
			"spec.operatingSystem: %s to have CAPIBM replace them, one at a time and drained", head, plan.Pool)
	case plan.Replace:
		// spec.operatingSystem names the pool's, and the pool is Manual.
		after := ro.s.Pool.Spec.Rollout.After.Time
		if after.After(ro.s.params.Clock.Now()) {
			return fmt.Sprintf("%s, which spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on "+
				"its own: spec.rollout.after replaces every worker whose Node is older at %s, with IBM's update (which also "+
				"brings them onto the control plane's minor and IBM's newest fix pack of it)", head, rfc3339(after))
		}
		return fmt.Sprintf("%s, which spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on "+
			"its own: set spec.rollout.after to a time after %s to replace them, one at a time and drained, with IBM's "+
			"update (which also brings them onto the control plane's minor and IBM's newest fix pack of it), or set "+
			"spec.workerUpdates.policy: Automatic", head, rfc3339(plan.Since))
	}
	return fmt.Sprintf("%s, which is not spec.operatingSystem %s; CAPIBM replaces workers for their operating system once "+
		"IBM's pool shows %s", head, desired, desired)
}

// updateAvailableMessage is the message of MinorUpdateAvailable and PatchUpdateAvailable: what the Manual policy
// holds, then what rolls it. It names the workers a minor behind and the minors they run, the workers IBM offers a newer
// fix pack and the newest such fix pack, and how spec.rollout.after stands: unset ("set spec.rollout.after to roll
// them"), ahead ("spec.rollout.after rolls them at <t>"), or passed, when it rolls only workers whose Node is older and
// these are not ("set a later spec.rollout.after"); in each case the alternative is the Automatic policy. When workers
// are a minor behind it adds that the pool runs several minors, when some run the control plane's minor already (IBM
// creates the workers it adds on the control plane's minor, ResizeAddsWorkersOnControlPlaneMinor: CAPIBM reports that
// and leaves it), and that the next control plane minor upgrade waits for them when they would block it
// (nextControlPlaneMinorBlocked: the nearest minor IBM's upgrade path lists that IBM counts as a minor step, with the
// rule of BlockedByWorkerSkew). It is deterministic, so a repeated reconcile writes no status.
func (ro *workerRollout) updateAvailableMessage() string {
	summary := ro.summary
	var held []string
	if summary.MinorBehind > 0 {
		held = append(held, fmt.Sprintf("%d of %d workers run %s, below the control plane's minor %s", summary.MinorBehind,
			summary.Workers, joinWords(summary.BehindMinors), ro.s.controlPlaneMinor()))
	}
	if summary.PatchAvailable > 0 {
		held = append(held, fmt.Sprintf("%d of %d workers can move to IBM fix pack %s", summary.PatchAvailable, summary.Workers,
			summary.FixPack))
	}
	message := strings.Join(held, ", and ")
	switch after := ro.s.Pool.Spec.Rollout.After; {
	case after.IsZero():
		message += "; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic"
	case after.After(ro.s.params.Clock.Now()):
		message += fmt.Sprintf("; spec.rollout.after rolls them at %s, or set spec.workerUpdates.policy: Automatic", rfc3339(after.Time))
	default:
		message += fmt.Sprintf("; spec.rollout.after %s has passed and rolls only workers whose Node is older: set a later "+
			"time to roll them, or set spec.workerUpdates.policy: Automatic", rfc3339(after.Time))
	}
	if summary.MinorBehind == 0 {
		return message
	}
	if summary.MixedMinors {
		message += "; the pool runs several minors"
		if ResizeAddsWorkersOnControlPlaneMinor {
			message += " (IBM creates the workers it adds, a scale-up's too, on the control plane's minor; the Manual policy holds " +
				"only the workers the pool has, and CAPIBM leaves the pool so)"
		}
	}
	if ro.nextControlPlaneMinorBlocked() {
		message += "; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"
	}
	return message
}

// nextControlPlaneMinorBlocked reports whether a minor the pool's workers run would block the control plane's next
// minor update (nextControlPlaneMinor), by the rule of DecideControlPlaneAction's BlockedByWorkerSkew row
// (workerMinorSkewed: at most controlPlaneMaxWorkerSkew minors below the target, counted in IBM's order of minors,
// where OpenShift 5.0 is one minor above 4.22; across a major IBM has not placed, not below the control plane's minor).
// Every minor of the summary's BehindMinors is judged, not only the first: they are in ibmversion order, which IBM's
// count need not follow across OpenShift's major (in CAPIBM's default count a 4.24 worker would stand above a 5.0 one,
// MinorsApart). An entry that does not parse is no minor to block. False while the control plane's minor or the
// workers' minors are not known, and while the list names no minor above the control plane's: no minor update can be
// requested then, and the list is empty until the control plane has read the path.
func (ro *workerRollout) nextControlPlaneMinorBlocked() bool {
	current := ro.s.controlPlaneMinor()
	if current == (ibmversion.Minor{}) || len(ro.summary.BehindMinors) == 0 {
		return false
	}
	d := ro.s.ControlPlane.Spec.Distribution
	next, found := nextControlPlaneMinor(d, current, ro.s.ControlPlane.Status.ControlPlaneVersion.Available)
	if !found {
		return false
	}
	for _, behind := range ro.summary.BehindMinors {
		minor, err := ibmversion.ParseMinor(behind)
		if err != nil {
			continue
		}
		if skewed, _ := workerMinorSkewed(d, current, next, minor); skewed {
			return true
		}
	}
	return false
}

// nextControlPlaneMinor returns the minor the control plane's next minor update moves to, for a pool's report of
// whether its workers would block it: of the minors IBM's upgrade path lists above current (listed, the control
// plane's status.controlPlaneVersion.available), the nearest one that IBM's order of minors puts at least one minor
// above current (belowInIBMOrder). The path, not CAPIBM, says which minors come next; IBM's count says which of them is
// a minor step. OpenShift 5.0 stands at 4.23's place (MinorsApart; CAPIBM's default for that pair, not yet verified
// against IBM Cloud), so for a 4.23 control plane whose path lists 5.0 and 5.1 the next minor step is 5.1, which 4.22
// workers block although 5.0 would take them. Only when no listed minor is a step in IBM's count (a 4.23 control plane
// whose path lists 5.0 alone) is the nearest listed one in ibmversion order the next update, as the only one the
// control plane can move to. Minors at the same place (4.23 and 5.0 above a 4.22 control plane) give every worker the
// same count, so the lower one in ibmversion order is returned, which keeps the answer independent of the list's
// order. ok is false when the list holds no minor above current; an entry that does not parse is left out. It is pure.
//
// The control plane writes only minors above its own, ascending (upgradeMinors, keptNewerMinors); this still filters
// and compares every entry, so that its answer depends neither on that order nor on how the list is kept.
//
// Parameters:
//   - d: spec.distribution of the control plane.
//   - current: the control plane's minor.
//   - listed: the control plane's status.controlPlaneVersion.available, MAJOR.MINOR.
func nextControlPlaneMinor(d controlplanev1.Distribution, current ibmversion.Minor, listed []string) (ibmversion.Minor, bool) {
	var next ibmversion.Minor
	found, nextIsStep := false, false
	for _, entry := range listed {
		minor, err := ibmversion.ParseMinor(entry)
		if err != nil || minor.Compare(current) <= 0 {
			continue
		}
		isStep := belowInIBMOrder(d, current, minor)
		switch {
		case !found, isStep && !nextIsStep:
			next, found, nextIsStep = minor, true, isStep
		case isStep != nextIsStep:
			// next is a minor step in IBM's count and this one is not: next stays.
		case belowInIBMOrder(d, minor, next), !belowInIBMOrder(d, next, minor) && minor.Compare(next) < 0:
			next = minor
		}
	}
	return next, found
}

// joinWords joins words as a sentence lists them: "a", "a and b", "a, b and c".
//
// Parameters:
//   - words are the words, in order; at least one.
func joinWords(words []string) string {
	if len(words) < 2 {
		return strings.Join(words, "")
	}
	return strings.Join(words[:len(words)-1], ", ") + " and " + words[len(words)-1]
}

// countWorkers is "1 worker" or "<n> workers".
//
// Parameters:
//   - n is the number of workers.
func countWorkers(n int) string {
	if n == 1 {
		return "1 worker"
	}
	return fmt.Sprintf("%d workers", n)
}

// verbFor returns one when n is 1 and many otherwise, so that a message agrees with a count.
//
// Parameters:
//   - n is the count.
//   - one, many are the words for one and for several.
func verbFor(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// reportHeldByScaleDown reports WorkersUpToDate while a scale-down of this pool runs or is wanted, which goes before a
// rollout (a removal in flight goes first, then a scale-down, then a rollout): RollingOut with the progress while
// workers are due, the idle report otherwise.
func (ro *workerRollout) reportHeldByScaleDown() {
	ro.reportHeld(fmt.Sprintf("the next replacement waits until the scale-down of pool %s has finished", ro.s.Pool.Spec.PoolName))
}

// reportHeldByOperatingSystemRefusal reports WorkersUpToDate while IBM's refusal of spec.operatingSystem holds every new
// mutation of the pool (machinepool_os.go): RollingOut with the progress while workers are due, the idle report
// otherwise. WorkerPoolReady carries the refusal itself.
func (ro *workerRollout) reportHeldByOperatingSystemRefusal() {
	ro.reportHeld("the next replacement waits until IBM's refusal of spec.operatingSystem is resolved (WorkerPoolReady)")
}

// reportHeld reports WorkersUpToDate while something else of the pool goes before its rollout: RollingOut with the
// progress and why while workers are due, the idle report otherwise.
//
// Parameters:
//   - why says what the next replacement waits for.
func (ro *workerRollout) reportHeld(why string) {
	if ro.summary.Due == 0 {
		ro.reportIdle()
		return
	}
	ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason,
		fmt.Sprintf("%s; %s", ro.progress(ro.summary.Replaced()), why))
}

// setUpToDate sets WorkersUpToDate, with the VersionIgnored note when the MachinePool sets spec.template.spec.version
// (whatever the status).
//
// Parameters:
//   - status is the condition status.
//   - reason is the condition reason.
//   - message explains it; deterministic and free of IBM text, so that status does not churn.
func (ro *workerRollout) setUpToDate(status metav1.ConditionStatus, reason, message string) {
	if note := versionMessage(ro.s.MachinePool); note != "" {
		message += "; " + note
	}
	conditions.Set(ro.s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition,
		Status: status, Reason: reason, Message: message})
}

// upToDateReason returns the WorkersUpToDate reason of a decision of the replace. The decisions of
// DecideDisruptionStep and of the removal runner carry DisruptionReason values, which are the reason constants of the
// condition the flow reports on. Two of a replace's come from other conditions: ExternallyAutoscaled
// (WorkerPoolReady's: the autoscaler gate, and DisruptionCallOutcome's hold for an autoscaled pool) and IBMAPIError
// (the runner's report of a failed call, MachinePoolIBMAPIErrorReason); they become WorkersUpToDate's own constants.
// Every other reason of a replace already is a WorkersUpToDate constant and is returned as it is. The tokens are the
// same on every condition, which the runner relies on: it reads its records back from WorkersUpToDate by those tokens
// (refusalRecord.read, recordedCallError). It is pure.
//
// Parameters:
//   - reason is the decision's reason.
func upToDateReason(reason DisruptionReason) string {
	switch reason {
	case ReasonExternallyAutoscaled:
		return infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason
	case DisruptionReason(MachinePoolIBMAPIErrorReason):
		return infrav1.IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason
	default:
		return string(reason)
	}
}

// rfc3339 formats t for a condition message.
//
// Parameters:
//   - t is the time.
func rfc3339(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// settleReplace runs a replace in flight on while a pool guard fails (reconcileGuardBlocked): the pool has no valid
// spec, so the replace is no longer wanted (TriggerActive false). Before its IBM call it is given up (uncordon,
// NodeUncordoned, token released); after the call it follows IBM to its end; it never makes an IBM mutation. Freezing
// it instead would keep its Node cordoned and the Cluster's disruption token held until a human fixed the spec. The
// replace reports on WorkersUpToDate, so WorkerPoolReady reports the guard all along; the replace's outcome is
// returned while it runs, the guard's once it ended.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the observations of the guard path (newScaleDownInput).
//   - guards is PoolGuards' answer; it is blocked.
func (s *MachinePoolScope) settleReplace(ctx context.Context, in scaleDownInput, guards PoolGuardResult) Outcome {
	rollout, err := s.newWorkerRollout(ctx, in, true)
	if err != nil {
		return Transient(err)
	}
	outcome := Done()
	if rollout.victim != "" {
		outcome = rollout.run(ctx)
	}
	guarded := s.guardOutcome(guards)
	if outcome.Kind == OutcomeTransient || s.Pool.Status.Disruption.Operation != "" {
		return outcome
	}
	return guarded
}

// RolloutRecheckAt returns the time at which the worker rollout of this reconcile may decide differently without any
// watched change: spec.rollout.after while it lies ahead (the replacements start then), or the end of the
// minReadySeconds of a Node the replace waits for (its replacement's, or, before a replace starts, another worker's);
// zero when neither applies. The controller requeues no later than that. Call it after ReconcileNormal.
func (s *MachinePoolScope) RolloutRecheckAt() time.Time {
	return s.rolloutRecheckAt
}

// betweenWorkers returns the wait of a gate as the rollout reports it: when only the settle delay holds the next
// worker (CheckDisruption rule 2; the pre-call gate, which leaves it out, passes) and this pool removed a worker less
// than DisruptionSettleDelay ago, the rollout is between its own workers and the reason is RollingOut (a rollout is in
// progress between workers), with the settle delay's message. The first observation of a pool, which sets its
// lastDisruptionTime to now, counts as its own removal too. Another pool's recent removal keeps
// WaitingForSettledCluster, which names that pool, and every other gate keeps its reason.
//
// Parameters:
//   - d is the decision of a gate (StepWait).
func (ro *workerRollout) betweenWorkers(d DisruptionDecision) DisruptionDecision {
	ownDelay := ro.s.params.Clock.Now().Before(ro.s.Pool.Status.LastDisruptionTime.Add(DisruptionSettleDelay))
	if d.Step == StepWait && d.Reason == ReasonWaitingForSettledCluster && ro.preCall.Allowed && ownDelay {
		d.Reason = DisruptionReason(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)
	}
	return d
}

// earliestTrigger returns the earliest of the time triggers in force for in: spec.rollout.after once it has passed, the
// CA rotation's cutoff, and the time IBM's pool was first seen on its operating system (OperatingSystemSince, which
// makes a worker on another operating system due only while ClassifyWorkerUpdate's OperatingSystemRollout replaces
// it). A Node created before it is due by every trigger in force, which is what a victim picked while the workload
// cluster was connected was; for spec.rollout.after, which stays passed after its rollout, that is not proof enough to
// call IBM (classifyVictim, needsNodeDate). It returns the zero time when none is set. in is the rollout input.
func earliestTrigger(in RolloutInput) time.Time {
	earliest := in.CARotationCutoff
	if after := in.RolloutAfter; !after.IsZero() && !after.After(in.Now) && (earliest.IsZero() || after.Before(earliest)) {
		earliest = after
	}
	if since := in.OperatingSystemSince; !since.IsZero() && (earliest.IsZero() || since.Before(earliest)) {
		earliest = since
	}
	return earliest
}
