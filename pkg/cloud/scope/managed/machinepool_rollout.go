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
// deletes the old worker before it creates the new one, as observed on IBM Cloud), so on the in-place path (maxSurge
// 0) due workers are replaced by Replace removals of the state machine that DecideDisruptionStep drives: the gates, the
// drain of their Nodes, the pre-call gate, ReplaceWorker with update=true (whatever made a worker due), the wait for
// IBM's removal and for the replacements, one pool of the Cluster at a time. One such removal replaces a batch of up to
// maxUnavailable due workers spread across the zones (PickReplacementBatch, ConcurrentReplacesAllowed), one worker when
// maxUnavailable is 1. The surge path (maxSurge above 0, machinepool_surge.go) replaces them by growing the pool and
// removing them by name instead. IBM's cluster minimum holds no replace (ClusterMinimumHoldsReplace): a replace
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

	// CARotationWorkersByListing are the IDs of the CARotationWorkers that only CARotationListing places before
	// CARotationCutoff: their Node was not created before it, or they have none. A Manual pool's spec.rollout.after
	// replaces them only when it lies at or after the listing's time (CARotationListing.CreatedBefore), every other one
	// when it lies at or after the cutoff, so the pool and the control plane name the listing's time only while this is
	// not empty (status.caRotation.workersByListing, caPoolRolloutFrom). Sorted.
	CARotationWorkersByListing []string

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

	// DueWorkers are every due worker of the pool that IBM is not removing, in PickReplacement's order
	// (compareReplacementOrder): Next is the first, and Due counts them. The rolling update strategy takes them as they
	// come (machinepool_surge.go); which workers are due is the classifier's alone.
	DueWorkers []ReplacementPick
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
			summary.DueWorkers = append(summary.DueWorkers, ReplacementPick{Worker: w, Decision: decision})
		}
		if CreatedBeforeCARotationCutoff(w, in.CARotationCutoff, in.CARotationListing, in.NodeCreated[w.ID], in.NodesListed) {
			summary.CARotationWorkers = append(summary.CARotationWorkers, w.ID)
			if created := in.NodeCreated[w.ID]; created.IsZero() || !created.Before(in.CARotationCutoff) {
				summary.CARotationWorkersByListing = append(summary.CARotationWorkersByListing, w.ID)
			}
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
	slices.SortFunc(summary.DueWorkers, compareReplacementOrder)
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

// ReplaceProgressInput is the input of ReplaceProgress: the latest IBM listing, the Nodes, and the workers being
// replaced.
type ReplaceProgressInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID. Required.
	PoolID string

	// Victims are the workers being replaced, status.disruption.workerIDs: one, or an in-place batch of up to
	// maxUnavailable (PickReplacementBatch). At least one is required.
	Victims []string

	// SizePerZone is IBM's workerCount of the pool: a victim's zone is back at full size once it holds that many
	// workers that are no victim. Zones is the number of zones of the pool; the whole pool must be back at
	// SizePerZone × Zones when IBM no longer lists a victim, so that its zone is not known.
	SizePerZone int64
	Zones       int

	// StillPublished are the victims whose provider ID is still in spec.providerIDList after this reconcile's
	// BuildProviderIDList: an ID leaves the list once IBM lists the worker deleted or two listings poolTransitionPoll
	// apart omit it, which is when its removal counts as complete.
	StillPublished []string

	// BeforeCall is true while CAPIBM has sent no ReplaceWorker for the victims (status.disruption.ibmRequestTime is
	// zero). A victim IBM removes or no longer lists then was removed without CAPIBM (a person's `ibmcloud ks worker rm`
	// or `ibmcloud ks worker replace`, or IBM's autorecovery), which Progress reports for any one victim
	// (ReplaceProgress).
	BeforeCall bool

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

	// Waiting are the workers of the pool, sorted, that keep ReplacementReady false: not deployed and normal (in a
	// victim's zone), or without a Node that has been Ready for minReadySeconds, except the workers of
	// ReplaceProgressInput.ReplacedWithoutNode. The condition message names them. Before the replace starts they are the
	// workers that keep it from starting (DisruptionGates.OthersAvailable).
	Waiting []string

	// RemovedWithoutCall are the victims, sorted, that IBM removes or no longer lists while BeforeCall: removed without
	// a CAPIBM call. Empty after the call, and while IBM removes no victim.
	RemovedWithoutCall []string
}

// ReplaceProgress says how far IBM has got with the replace of the victims (the phases WaitingForRemoval and
// WaitingForReplacement): one worker, or an in-place batch. It is pure.
//
// Progress.Removing holds once IBM removes every victim (WorkerBeingRemoved) or no longer lists it; Progress.Removed once
// no victim is published any more (StillPublished). Before CAPIBM's call (BeforeCall) a victim IBM removes or no longer
// lists was removed without a CAPIBM call (RemovedWithoutCall), and one such victim is enough: Progress.Removing then
// holds, and Progress.Removed once no such victim is published any more, so that DecideDisruptionStep waits that removal
// out and gives the whole batch up (decideRemovedOutOfBand), as for a replace of one worker. Following the rest of the
// batch instead would send ReplaceWorker for its other victims: a removal by name turns IBM's auto-rebalance off in its
// zone (observed on IBM Cloud 2026-11-26 and 2026-11-29), so another victim of that zone would be deleted without a
// replacement, and the batch would wait without end, the Cluster's disruption token held, for a replacement of the
// removed victim that a removal by name never brings. The replacements are created once every victim's zone holds
// SizePerZone workers of the pool that are no victim and that IBM does not list as deleted, and ready once, in
// addition, each of them is deployed and normal and every worker of the pool that is no victim has a Node that has been
// Ready for MinReadySeconds: the next batch starts only after that. When IBM no longer lists a victim, its zone is not
// known and the whole pool must be back at its size. Two victims of one zone need that zone back at SizePerZone workers
// that are neither: IBM created both replacements of one zone together, as soon as the first old worker was deleted
// (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1540). A worker of ReplacedWithoutNode is waited for by neither
// check.
//
// Parameters:
//   - in: the observation; see ReplaceProgressInput.
//
// It returns an error naming the field to fix when in is invalid.
func ReplaceProgress(in ReplaceProgressInput) (ReplaceProgressResult, error) {
	if err := in.validate(); err != nil {
		return ReplaceProgressResult{}, err
	}
	var result ReplaceProgressResult
	victimZones := map[string]bool{}
	anyUnlisted := false
	var removing []string
	for _, id := range in.Victims {
		victim, listed := workerByID(in.Workers, id)
		if !listed {
			anyUnlisted = true
			removing = append(removing, id)
			continue
		}
		victimZones[victim.Zone] = true
		if WorkerBeingRemoved(victim) {
			removing = append(removing, id)
		}
	}
	published := func(id string) bool { return slices.Contains(in.StillPublished, id) }
	if in.BeforeCall && len(removing) > 0 {
		result.RemovedWithoutCall = slices.Sorted(slices.Values(removing))
		result.Progress = RemovalProgress{Removing: true, Removed: !slices.ContainsFunc(removing, published)}
	} else {
		result.Progress = RemovalProgress{Removing: len(removing) == len(in.Victims), Removed: len(in.StillPublished) == 0}
	}
	inZone := make(map[string]int64, len(victimZones))
	inPool := int64(0)
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || slices.Contains(in.Victims, w.ID) || w.ActualState == WorkerStateDeleted {
			continue
		}
		inPool++
		// A worker that never joined and that the rollout replaces anyway is waited for by no replace (it holds no
		// capacity), but it fills its place in the zone.
		replacedAnyway := slices.Contains(in.ReplacedWithoutNode, w.ID)
		if victimZones[w.Zone] {
			inZone[w.Zone]++
			if !IsWorkerReady(w) && !replacedAnyway {
				result.Waiting = append(result.Waiting, w.ID)
			}
		}
		if !replacedAnyway {
			result.addNodeWait(w.ID, in)
		}
	}
	created := !anyUnlisted || inPool >= in.SizePerZone*int64(in.Zones)
	for zone := range victimZones {
		created = created && inZone[zone] >= in.SizePerZone
	}
	result.Progress.ReplacementCreated = created
	result.Waiting = slices.Compact(slices.Sorted(slices.Values(result.Waiting)))
	result.Progress.ReplacementReady = result.Progress.ReplacementCreated && len(result.Waiting) == 0
	return result, nil
}

// validate returns an error naming the field of in to fix: PoolID and at least one victim, none of them empty, are
// required, Now must be set, and no count may be negative.
func (in ReplaceProgressInput) validate() error {
	switch {
	case in.PoolID == "" || len(in.Victims) == 0 || slices.Contains(in.Victims, ""):
		return errors.New("ReplaceProgressInput needs PoolID and Victims; pass status.poolID and status.disruption.workerIDs")
	case in.Now.IsZero():
		return errors.New("ReplaceProgressInput.Now is not set; pass the controller clock's current time")
	case in.MinReadySeconds < 0 || in.SizePerZone < 0 || in.Zones < 0:
		return fmt.Errorf("ReplaceProgressInput has MinReadySeconds %d, SizePerZone %d and Zones %d; none may be negative",
			in.MinReadySeconds, in.SizePerZone, in.Zones)
	}
	return nil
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

	// victims are the workers being replaced or replaced next, sorted: one, or an in-place batch of up to batchLimit;
	// none when no worker is due and none is in flight.
	victims []string
	// classes says why each victim is replaced (WorkerUpdateDecision.DueBecause), or its class when it is no longer due.
	classes map[string]WorkerUpdateClass
	// due are the victims that are still due (classifyVictims); a victim that is not listed, deleted or no longer due has
	// no entry.
	due map[string]bool
	// dropped are the victims of the batch in flight that are no longer due and whose replace IBM did not take
	// (NarrowReplaceBatch): run uncordons them and leaves them out of the batch (narrow) before anything else, or, while
	// the workload cluster is not connected, holds the IBM call until it can (holdForNarrowing). They are still among
	// victims until then.
	dropped []string
	// batchLimit is the most workers a new in-place batch takes (PickReplacementBatch): the strategy's resolved
	// maxUnavailable on the in-place path while concurrentReplacesAllowed, else 1. It also bounds how many marked Nodes a
	// lost status may resume as one batch.
	batchLimit int64
	// triggerActive is DisruptionObservation.TriggerActive: a victim the batch keeps is listed and still due.
	triggerActive bool
	// needsNodeDate is true while the workload cluster is not connected and only spec.rollout.after keeps a victim due
	// (classifyVictims): only the creation time of its Node, which is read there, says whether it does, so the replace
	// makes no IBM call (holdForNodeDate) until the workload cluster is connected.
	needsNodeDate bool
	// resumed is true when the replace resumes from the victims' drain-owner markers because status.disruption was lost.
	resumed bool
	// replacement is IBM's progress with the victims' replace.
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
	// desired is the size per zone the MachinePool asks for (scaleDownInput.desired).
	desired int64
	// inPlaceLimit is true on the in-place path (maxSurge 0) with maxUnavailable above 1 while concurrentReplacesAllowed
	// is false: CAPIBM then replaces one worker at a time (inPlaceLimitNote).
	inPlaceLimit bool
}

// concurrentReplacesAllowed is ConcurrentReplacesAllowed as the in-place path reads it. It is a variable only so that the
// tests can run the fallback (batches of one worker whatever maxUnavailable says); production code never writes it.
var concurrentReplacesAllowed = ConcurrentReplacesAllowed

// InPlaceBatchLimit returns the most workers one in-place batch replaces at once for strategy: its resolved
// maxUnavailable on the in-place path (maxSurge 0) while ConcurrentReplacesAllowed, else 1. The surge path never
// starts an in-place batch, and a strategy that could not be resolved replaces nothing, so both get 1, which only
// bounds the resume of a lost status. It is pure.
//
// Parameters:
//   - strategy: spec.rollout.strategy resolved for the pool's size (ResolveRolloutStrategy).
//   - concurrent: ConcurrentReplacesAllowed (concurrentReplacesAllowed).
func InPlaceBatchLimit(strategy ResolvedStrategy, concurrent bool) int64 {
	if strategy.Surges() || !concurrent {
		return 1
	}
	return max(strategy.MaxUnavailable, 1)
}

// newWorkerRollout observes the worker rollout of the pool: the Nodes of the pool's workers when a decision needs
// them, the summary, the victims, and, with victims, IBM's progress with them, the token and the runner. It also
// records the time the rollout decision changes without a watched change (MachinePoolScope.RolloutRecheckAt).
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the observations of reconcileSize (newScaleDownInput).
//   - triggerGone treats the replace in flight as no longer wanted: a failing pool guard leaves the pool without a valid
//     spec, and every failing guard forbids an IBM mutation.
//   - batchLimit is the most workers a new in-place batch takes (InPlaceBatchLimit); at least 1. A batch in flight
//     keeps the workers it recorded whatever it says now.
func (s *MachinePoolScope) newWorkerRollout(ctx context.Context, in scaleDownInput, triggerGone bool, batchLimit int64) (*workerRollout, error) {
	ro := &workerRollout{s: s, clients: in.clients, pool: in.pool, workers: in.workers, workload: in.workload, marked: in.marked,
		desired: in.desired, batchLimit: max(batchLimit, 1)}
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
	ro.chooseVictims(in, created)
	if len(ro.victims) == 0 {
		ro.recordRecheck(time.Time{})
		return ro, nil
	}
	if !ro.nodesRead && ro.workload.client != nil && s.Pool.Status.Disruption.Operation == "" && !ro.resumed {
		// A replace starts only while every worker of the pool that is no victim has a Node that is Ready for
		// minReadySeconds (DisruptionGates.OthersAvailable), so its Gated step needs their Nodes too. The listing of every
		// Node of this reconcile (readWorkloadNodes) has them, so no further workload-cluster read is made.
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
	// The victims come from their Nodes' drain-owner markers because status.disruption was lost: the drain is not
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
// IBM's listing at the rotation's start, so also the workers that never joined, which IBM's rotate counts) plus every
// victim of a replace of this pool in flight (one worker or an in-place batch) that is no longer listed among them (IBM
// removes it, and its replacement has no Node yet), so that the control plane does not ask IBM to rotate while a
// replace runs, plus every victim of a surge cycle in flight, older than the cycle, that IBM does not list as deleted
// and that is no longer counted among them. IBM's own check (Effc1) did not count a worker IBM was already removing
// (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537: rotateCACert was accepted 8 seconds after the last old
// worker's removeWorker), but CAPIBM counts such a victim until IBM lists it deleted, about a minute later: a single
// observation does not make the earlier rotate request safe, and the later one costs a control plane poll at most.
// Without a cutoff the field is removed. While the counts are not known (the workload cluster is not connected) the
// field is left as it is: the
// control plane then waits on the last count, which only a newer Node, never an older one, could have changed.
func (ro *workerRollout) recordCARotation() {
	status := &ro.s.Pool.Status
	switch {
	case ro.caCutoff.IsZero():
		status.CARotation = infrav1.PoolCARotationStatus{}
	case ro.countsKnown:
		left := len(ro.summary.CARotationWorkers)
		disruption := status.Disruption
		if disruption.Operation == infrav1.WorkerDisruptionOperationReplace {
			for _, id := range disruption.WorkerIDs {
				if !slices.Contains(ro.summary.CARotationWorkers, id) {
					left++
				}
			}
		}
		if disruption.Operation == infrav1.WorkerDisruptionOperationSurge {
			for _, id := range disruption.WorkerIDs {
				w, listed := workerByID(ro.workers, id)
				if listed && w.ActualState != WorkerStateDeleted && !surgeWorkerOfCycle(id, disruption.Surge.NewestWorkerBefore) &&
					!slices.Contains(ro.summary.CARotationWorkers, id) {
					left++
				}
			}
		}
		status.CARotation = infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(ro.caCutoff),
			WorkersToReplace: ptr.To(clampInt32(int64(left))),
			WorkersByListing: ptr.To(clampInt32(int64(len(ro.summary.CARotationWorkersByListing))))}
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

// chooseVictims picks the workers the rollout works on: the replace in flight (status.disruption: one worker or an
// in-place batch), a replace whose status was lost and whose victims' Nodes still carry this pool's drain-owner marker
// (as after a controller restart or a clusterctl move), or the next batch of due workers (PickReplacementBatch: up to
// batchLimit, spread across the zones; one worker, PickReplacement's pick, when batchLimit is 1). A lost status resumes
// as a replace only when at least one and at most batchLimit Nodes of the pool are marked, the MachinePool asks for no
// fewer workers than IBM's pool has, and every marked worker is still due; any other marked set is a scale-down's, which
// the scale-down resumes or gives up. It also decides whether the trigger of the replace is active (classifyVictims).
//
// Parameters:
//   - in are the observations of reconcileSize.
//   - created are the creation times of the workers' Nodes.
func (ro *workerRollout) chooseVictims(in scaleDownInput, created map[string]time.Time) {
	disruption := ro.s.Pool.Status.Disruption
	switch {
	case disruption.Operation == infrav1.WorkerDisruptionOperationReplace && len(disruption.WorkerIDs) > 0:
		ro.victims = sortedCopy(disruption.WorkerIDs)
	case disruption.Operation == "" && len(in.marked) > 0 && int64(len(in.marked)) <= ro.batchLimit &&
		in.desired >= ro.pool.SizePerZone:
		ro.victims, ro.resumed = sortedCopy(in.marked), true
	case ro.summary.HasNext:
		// SummarizeRollout validated the inputs PickReplacementBatch reads, and batchLimit is at least 1.
		batch, _ := PickReplacementBatch(ro.summary.DueWorkers, ro.batchLimit)
		ro.classes, ro.due = make(map[string]WorkerUpdateClass, len(batch)), make(map[string]bool, len(batch))
		for _, pick := range batch {
			ro.victims = append(ro.victims, pick.Worker.ID)
			ro.classes[pick.Worker.ID], ro.due[pick.Worker.ID] = pick.Decision.DueBecause, true
		}
		slices.Sort(ro.victims)
		ro.triggerActive = len(ro.victims) > 0
		return
	default:
		return
	}
	ro.classifyVictims(created)
	if ro.resumed && (len(ro.due) != len(ro.victims) || len(ro.dropped) > 0) {
		ro.victims, ro.resumed, ro.classes, ro.due, ro.dropped = nil, false, nil, nil, nil
		ro.triggerActive, ro.needsNodeDate = false, false
	}
}

// classifyVictims decides, for a replace in flight or one resumed from its markers, which victims are still due, why
// (classes), which victims the batch drops (NarrowReplaceBatch: no longer due, and IBM did not take their replace), and
// whether the trigger of the replace is active: a victim the batch keeps is still due. While the workload cluster is not
// connected a victim's Node cannot be read; its creation time never changes, and it was before spec.rollout.after, the
// CA rotation's cutoff, or the time IBM's pool showed its operating system (status.operatingSystemObservedTime) when the
// victim was picked for that reason, so the victim keeps that classification for as long as a trigger stays
// (earliestTrigger): spec.rollout.after set and passed, the CA rotation's cutoff in force, or the operating system
// replaced (OperatingSystemRollout.Replace). A rollout.after removed meanwhile, a CA rotation that moved on or whose
// rotateAfter was removed, or a spec.operatingSystem removed still ends the trigger, and so does a policy set back to
// Manual, which ends every trigger but spec.rollout.after.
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
func (ro *workerRollout) classifyVictims(created map[string]time.Time) {
	in := ro.rolloutInput(created)
	trigger := earliestTrigger(in)
	ro.classes, ro.due = make(map[string]WorkerUpdateClass, len(ro.victims)), make(map[string]bool, len(ro.victims))
	needsDate := map[string]bool{}
	for _, id := range ro.victims {
		w, listed := workerByID(ro.workers, id)
		if !listed || w.ActualState == WorkerStateDeleted {
			continue
		}
		nodeCreated := created[id]
		madeUp := false
		if ro.workload.client == nil && !trigger.IsZero() {
			nodeCreated, madeUp = trigger.Add(-time.Nanosecond), true
		}
		decision, err := classifyWorker(workerClassification{worker: w, controlPlaneMinor: in.ControlPlaneMinor,
			operatingSystem: ro.summary.OperatingSystem, policy: in.Policy, rolloutAfter: in.RolloutAfter, caCutoff: in.CARotationCutoff,
			caListing: in.CARotationListing, nodeCreated: nodeCreated, nodesListed: in.NodesListed, now: in.Now})
		if err != nil {
			// The policy and the clock were validated by SummarizeRollout; an error here leaves the victim not due.
			continue
		}
		ro.classes[id] = decision.Class
		if decision.Due {
			ro.classes[id], ro.due[id] = decision.DueBecause, true
			// The victim stays due, so the replace is not given up (abort needs the workload cluster anyway), and a call IBM
			// may have taken is still followed; only a new IBM call waits.
			needsDate[id] = madeUp && decision.DueBecause == WorkerUpdateRolloutRequested
		}
	}
	keep, drop := NarrowReplaceBatch(ReplaceBatchInput{Victims: ro.victims, Workers: ro.workers, Due: ro.due,
		Sent: ro.s.Pool.Status.Disruption.IBMRequestTime.Time, Now: in.Now})
	ro.dropped = drop
	for _, id := range keep {
		ro.triggerActive = ro.triggerActive || ro.due[id]
		ro.needsNodeDate = ro.needsNodeDate || needsDate[id]
	}
}

// holdForNodeDate is the decision that replaces the IBM call (StepCallIBM, the first call or one repeated after
// DisruptionSettleDelay) of a replace that only spec.rollout.after keeps due while the workload cluster is not connected
// (needsNodeDate). It holds in phase WaitingForIBM with the Nodes as they are (WaitingForWorkloadCluster), rechecked at
// guardedPoll; once the workload cluster is connected the victims' Nodes are dated, and the replace goes on while a
// trigger keeps a victim due, or is given up (their Nodes not older than spec.rollout.after, and nothing else asking for
// them under the pool's policy). This costs a replace that the owner did ask for little: it could not complete without
// the workload cluster anyway, because its replacements' Nodes are only seen there (the replace waits in
// WaitingForReplacement until then). It is deterministic, so a repeated reconcile writes no status.
func (ro *workerRollout) holdForNodeDate() DisruptionDecision {
	return DisruptionDecision{Step: StepHold, Phase: infrav1.WorkerDisruptionPhaseWaitingForIBM,
		Reason: ReasonWaitingForWorkloadCluster, Message: fmt.Sprintf("the workload cluster is not connected, and only "+
			"spec.rollout.after (%s) can make %s due, which the creation time of its Node decides: no IBM call is made "+
			"until CAPIBM reads it there, then the replace goes on or is given up; the drained Nodes stay cordoned",
			rfc3339(ro.s.Pool.Spec.Rollout.After.Time), verbFor(len(ro.victims), "this worker", "these workers"))}
}

// holdForNarrowing is the decision that replaces the IBM call of an in-place batch while victims it drops
// (ro.dropped: no longer due, and IBM did not take their replace) cannot be uncordoned because the workload cluster is
// not connected. ReplaceWorker would replace them with the others, and a worker that is not due is never replaced, so
// no IBM call is made until narrow has uncordoned them and left them out of the batch. It holds in phase WaitingForIBM
// with the Nodes as they are (WaitingForWorkloadCluster). It is deterministic, so a repeated reconcile writes no status.
func (ro *workerRollout) holdForNarrowing() DisruptionDecision {
	return DisruptionDecision{Step: StepHold, Phase: infrav1.WorkerDisruptionPhaseWaitingForIBM,
		Reason: ReasonWaitingForWorkloadCluster, Message: fmt.Sprintf("%s no longer due, and the workload cluster is not "+
			"connected, so CAPIBM cannot uncordon %s yet: no IBM call is made until it is connected, then the other workers "+
			"of the batch are replaced; the drained Nodes stay cordoned", listWorkers(ro.dropped)+" "+verbFor(len(ro.dropped), "is", "are"),
			verbFor(len(ro.dropped), "it", "them"))}
}

// narrow leaves the victims the in-place batch drops (ro.dropped: no longer due, and IBM did not take their replace,
// NarrowReplaceBatch) out of the batch while the workload cluster is connected: it uncordons their Nodes (only CAPIBM's
// own changes), emits NodeUncordoned, and records the batch without them, so that the other victims go on and a worker
// that is not due is never replaced. It requeues at once to decide the narrowed batch on a fresh listing. Without the
// workload cluster nothing is narrowed (holdForNarrowing holds the IBM call instead). ctx is the reconcile context.
func (ro *workerRollout) narrow(ctx context.Context) Outcome {
	nodes := VictimNodes(ro.workload.nodes, ro.account, ro.s.ControlPlane.Status.ClusterID, ro.dropped)
	reverted, err := uncordonNodes(ctx, ro.workload.client, ro.s.params.Clock, ro.s.Pool, nodes)
	if err != nil {
		return Transient(fmt.Errorf("uncordoning %s of pool %s, which the replace no longer takes: %w", listWorkers(ro.dropped),
			ro.s.Pool.Spec.PoolName, err))
	}
	kept := slices.DeleteFunc(slices.Clone(ro.victims), func(id string) bool { return slices.Contains(ro.dropped, id) })
	ro.s.Pool.Status.Disruption.WorkerIDs = kept
	if reverted > 0 {
		ro.s.params.Recorder.Eventf(ro.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: %s no longer due and IBM did not take %s replace; the replace "+
				"goes on with %s", reverted, ro.s.Pool.Spec.PoolName, listWorkers(ro.dropped)+" "+verbFor(len(ro.dropped), "is", "are"),
			verbFor(len(ro.dropped), "its", "their"), listWorkers(kept))
	}
	ctrl.LoggerFrom(ctx).Info("The worker replace leaves workers out that are no longer due", "dropped", ro.dropped, "kept", kept)
	return NotDone(IntervalDrainRetry, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)
}

// observeReplace computes IBM's progress with the victims' replace (ReplaceProgress) from this reconcile's listing, the
// published provider IDs and the Nodes, and records when the replacements' soak ends.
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
	published := slices.DeleteFunc(slices.Clone(ro.victims), func(id string) bool {
		return !slices.Contains(ro.s.Pool.Spec.ProviderIDList, ProviderID(ro.account, clusterID, id))
	})
	progress, err := ReplaceProgress(ReplaceProgressInput{Workers: ro.workers, PoolID: ro.pool.ID, Victims: ro.victims,
		SizePerZone: ro.pool.SizePerZone, Zones: len(scaleDownZones(ro.pool, ro.s.Pool)),
		StillPublished:      published,
		BeforeCall:          ro.s.Pool.Status.Disruption.IBMRequestTime.IsZero(),
		NodeReadySince:      readySince,
		MinReadySeconds:     ptr.Deref(ro.s.MachinePool.Spec.Template.Spec.MinReadySeconds, 0),
		ReplacedWithoutNode: ro.summary.ReplacedWithoutNode,
		Now:                 ro.s.params.Clock.Now()})
	if err != nil {
		return fmt.Errorf("observing the replace of %s of pool %s: %w", listWorkers(ro.victims), ro.s.Pool.Spec.PoolName, err)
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

// newRunner builds the replace's runner (removal_runner.go): the victims and their Nodes, the replace call
// (replaceCall), reports on WorkersUpToDate in the rollout's words (reportUpToDate), IBM's refusal recorded there with
// replaceRefusalMessage, which only a refusal writes (lastCallRefused tells it apart from the pre-call gate's holds
// that way), and the cluster state the control plane observed. IBM's answers that the common error handling
// classifies (a 403 for a missing Kubernetes Service role, a 401, a 400) are reported on WorkersUpToDate too, with the
// reason IBMAPIError and IBM's code only (an incident ID changes with every call): WorkerPoolReady is reported afresh
// from IBM's pool on every reconcile (reportReadiness), so the answer would be gone from status by the reconcile that
// the status patch triggers, and the runner's refusalHold keeps it on WorkersUpToDate for the rest of
// DisruptionSettleDelay.
func (ro *workerRollout) newRunner() (*removalRunner, error) {
	clusterID, s := ro.s.ControlPlane.Status.ClusterID, ro.s
	return newRemovalRunner(removalRunnerInput{
		scope: s, clients: ro.clients, pool: ro.pool,
		operation: infrav1.WorkerDisruptionOperationReplace, victims: ro.victims, clusterState: s.ControlPlane.Status.State,
		call: ro.replaceCall(),
		refusal: refusalRecord{condition: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, status: metav1.ConditionFalse,
			message: replaceRefusalMessage},
		report: ro.reportUpToDate, reportCallError: ro.reportCallError, workload: ro.workload.client,
		victimNodes: VictimNodes(ro.workload.nodes, ro.account, clusterID, ro.victims),
	})
}

// replaceCall is the replace's IBM call of StepCallIBM: one ReplaceWorker with update=true (IBM's newest fix pack of the
// control plane's minor, ReplaceWithUpdateLandsOnControlPlaneMinor) per victim that IBM still lists, is not removing
// yet in this reconcile's listing and that is still due, in ID order, so that a call repeated after a partial failure
// sends only what is missing and a worker that is not due is never replaced. IBM took two such calls on one pool at
// once, in one zone and in two (ConcurrentReplacesAllowed). A 404 does not stop the call, so the next victim is still
// sent: IBM answers 404 for a worker it already deleted or does not know (the removeWorker answers E0117 and E0011,
// observed on IBM Cloud 2026-11-26); a 404 is never taken as the replace, though: a victim IBM still lists with no
// removal DisruptionSettleDelay after the call goes back to this call (retakeUntaken). Any other answer stops the call
// there and is returned, and DisruptionCallOutcome maps it (a refusal holds with the Nodes cordoned). Every
// ReplaceWorker is preceded by the persisted ibmRequestTime of the runner's sendCall, so a restart never sends one
// twice within DisruptionSettleDelay. Each replace IBM accepted is announced (WorkerReplaceRequested) with why the
// worker is due.
func (ro *workerRollout) replaceCall() removalCall {
	clusterID, resourceGroupID := ro.s.ControlPlane.Status.ClusterID, ro.s.InfraCluster.Spec.ResourceGroup.ID
	kubernetes, s := ro.clients.kubernetes, ro.s
	return removalCall{op: kubernetesservice.OpReplaceWorker,
		action: fmt.Sprintf("replacing %s of IBM cluster %s", listWorkers(ro.victims), clusterID),
		send: func(ctx context.Context) error {
			for _, id := range ro.callVictims() {
				// update=true always: the worker comes back on IBM's newest fix pack of the control plane's minor. No replace
				// of CAPIBM's keeps a worker's version: under Automatic the pool takes IBM's updates anyway, and under Manual
				// only the owner's spec.rollout.after makes a worker due, which asks for the update.
				err := kubernetes.ReplaceWorker(ctx, clusterID, resourceGroupID, id, true)
				switch {
				case err == nil:
					s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventWorkerReplaceRequested,
						"asked IBM to replace worker %s of pool %s with update=true (%s)", id, s.Pool.Spec.PoolName, ro.classes[id])
				case kubernetesservice.Classify(kubernetesservice.OpReplaceWorker, err) != kubernetesservice.ClassNotFound:
					return err
				}
			}
			return nil
		}}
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
	if len(ro.victims) == 0 {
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

// run observes, decides and carries out one step of the replace. An in-place batch that drops victims (no longer due,
// replace not taken by IBM) first leaves them out (narrow) while the workload cluster is connected, so that the
// decision is taken for the narrowed batch. ctx is the reconcile context.
func (ro *workerRollout) run(ctx context.Context) Outcome {
	if len(ro.dropped) > 0 && ro.workload.client != nil {
		return ro.narrow(ctx)
	}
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
			AutobalanceEnabled:   ro.victimZonesAutobalance(),
			// Before the replace, ReplaceProgress's waiting workers are the workers of the pool that are no victim and not
			// yet what the replace waits for before it completes. Without the Nodes (not connected) nothing is known, which
			// fails closed.
			OthersAvailable:    ro.nodesRead && len(ro.replacement.Waiting) == 0,
			UnavailableWorkers: ro.replacement.Waiting,
			OtherDrainOwners:   owners,
		},
		PreCallGate: ro.preCallGate(),
		IBM:         ro.replacement.Progress,
	}
	if ro.s.Pool.Status.Disruption.Operation == infrav1.WorkerDisruptionOperationReplace {
		o.Phase = ro.s.Pool.Status.Disruption.Phase
		if ro.retakeUntaken() {
			// IBM never took the call for some victims: the replace is before its call again for them.
			o.Phase = infrav1.WorkerDisruptionPhaseWaitingForIBM
		}
	}
	o.Drain, err = ro.drainProgress(ctx, o)
	return o, err
}

// victimZonesAutobalance is DisruptionGates.AutobalanceEnabled for the replace: IBM's auto-rebalance is on in the zone of
// every victim (zoneAutobalance), because a replace in a zone without it creates no replacement (observed on IBM Cloud
// 2026-11-26). A victim IBM does not list has no known zone and fails it (fail safe).
func (ro *workerRollout) victimZonesAutobalance() bool {
	for _, id := range ro.victims {
		w, _ := workerByID(ro.workers, id)
		if !zoneAutobalance(ro.pool, w.Zone) {
			return false
		}
	}
	return len(ro.victims) > 0
}

// callVictims returns the victims replaceCall sends ReplaceWorker for, in ID order: the ones IBM still lists, is not
// removing yet in this reconcile's listing, and that are still due.
func (ro *workerRollout) callVictims() []string {
	var send []string
	for _, id := range ro.victims {
		if w, listed := workerByID(ro.workers, id); listed && !WorkerBeingRemoved(w) && ro.due[id] {
			send = append(send, id)
		}
	}
	return send
}

// preCallGate is DisruptionObservation.PreCallGate for the replace: the runner's pre-call gate of this reconcile
// (ro.preCall: the cluster state and CheckDisruption without the settle delay), then the auto-rebalance of the zones the
// call would send ReplaceWorker to (callZonesAutobalance).
func (ro *workerRollout) preCallGate() DisruptionCheckResult {
	if !ro.preCall.Allowed {
		return ro.preCall
	}
	return ro.callZonesAutobalance()
}

// callZonesAutobalance is the auto-rebalance part of the replace's pre-call gate: allowed when IBM's auto-rebalance is
// on in the zone of every victim the call would send (callVictims), else a hold with reason AutoRebalanceDisabled
// naming the zones, which DecideDisruptionStep keeps in WaitingForIBM with the drained Nodes cordoned until a person
// turns it back on. The Gated step checked the same for every victim (victimZonesAutobalance), but a long drain can
// outlive that check: a worker of a victim's zone that a person removes by name meanwhile (`ibmcloud ks worker rm`)
// turns that zone's auto-rebalance off (observed on IBM Cloud 2026-11-26 and 2026-11-29), and a replace sent there
// would delete the victim without a replacement and leave the replace waiting for one without end, the Cluster's
// disruption token held. A replace of one worker gets the same gate.
func (ro *workerRollout) callZonesAutobalance() DisruptionCheckResult {
	var zones, victims []string
	for _, id := range ro.callVictims() {
		w, _ := workerByID(ro.workers, id)
		if !zoneAutobalance(ro.pool, w.Zone) {
			victims = append(victims, id)
			if !slices.Contains(zones, w.Zone) {
				zones = append(zones, w.Zone)
			}
		}
	}
	if len(zones) == 0 {
		return DisruptionCheckResult{Allowed: true}
	}
	slices.Sort(zones)
	return DisruptionCheckResult{Reason: ReasonAutoRebalanceDisabled, Message: fmt.Sprintf("IBM auto-rebalance is disabled "+
		"in %s of %s, so a replace would create no replacement there (a worker removed by name, for example with "+
		"`ibmcloud ks worker rm`, turns it off); run `ibmcloud ks worker-pool rebalance` for this pool to enable it, and "+
		"the replace goes on", listZones(zones), listWorkers(victims))}
}

// untaken returns the victims IBM still lists without a removal (not WorkerBeingRemoved), sorted: the victims whose
// replace IBM has not taken (yet).
func (ro *workerRollout) untaken() []string {
	var untaken []string
	for _, id := range ro.victims {
		if w, listed := workerByID(ro.workers, id); listed && !WorkerBeingRemoved(w) {
			untaken = append(untaken, id)
		}
	}
	return untaken
}

// settledAfterCall reports whether a ReplaceWorker was sent and at least DisruptionSettleDelay has passed since, so that
// IBM's listing shows every replace IBM took.
func (ro *workerRollout) settledAfterCall() bool {
	sent := ro.s.Pool.Status.Disruption.IBMRequestTime.Time
	return !sent.IsZero() && !ro.s.params.Clock.Now().Before(sent.Add(DisruptionSettleDelay))
}

// retakeUntaken reports whether a replace recorded in phase WaitingForRemoval goes back to its call for victims IBM never
// took: the call is DisruptionSettleDelay or more old and IBM still lists a victim with no removal. IBM marks a replace it
// accepted at once (callNotTaken), so such a victim was not replaced by the call: for example IBM answered 404 for a
// worker its listing still shows, which replaceCall does not stop on, or the call of an in-place batch stopped after its
// first ReplaceWorker. Waiting in WaitingForRemoval, which only reads whether the victims are removed, would then wait
// for ever with the Nodes cordoned and the token held. Back in WaitingForIBM, DecideDisruptionStep sends the call again
// for those victims only (behind the drain re-check and the pre-call gate) while one is still due, and NarrowReplaceBatch
// leaves out the ones that are not.
func (ro *workerRollout) retakeUntaken() bool {
	return ro.s.Pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForRemoval && ro.settledAfterCall() &&
		len(ro.untaken()) > 0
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

// check is CheckDisruption for the replace (removedReady = the victims: a replace takes each of them away for a while,
// so rules 1 and 2 apply). IBM's cluster minimum does not hold a replace (ClusterMinimumHoldsReplace): a 1-worker IKS or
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
		RemovedReady:      max(len(ro.victims), 1),
		SkipSettleDelay:   skipSettleDelay,
	})
}

// lastCallRefused is DisruptionObservation.LastCallRefused for the replace: a ReplaceWorker was sent, WorkersUpToDate
// still records IBM's synchronous refusal of it (the runner's recordedRefusal, whose record needs
// replaceRefusalMessage, which no other step writes), and IBM shows no effect of it: every victim is listed and IBM is
// removing none of them (an in-place batch whose call stopped at a refusal after IBM took a first victim is followed,
// not given up). A replace whose trigger went away after such a refusal is then given up at once. Without the record (a
// later step reported over it, or its status patch was lost) this is false, and the replace waits for IBM as after any
// other call attempt: until IBM removes the victims, however long that takes, or until callNotTaken shows that IBM never
// took the call.
func (ro *workerRollout) lastCallRefused() bool {
	return !ro.s.Pool.Status.Disruption.IBMRequestTime.IsZero() && len(ro.untaken()) == len(ro.victims) &&
		ro.runner.recordedRefusal() != ""
}

// callNotTaken is DisruptionObservation.CallNotTaken for the replace: a ReplaceWorker was sent DisruptionSettleDelay or
// more ago, and IBM's listing still shows every victim with no removal (no lifecycle.pendingOperation, not deleting or
// deleted). Observed on IBM Cloud 2026-11-26, IKS 1.36 in eu-de: IBM set the victim's pendingOperation to "delete"
// (and desiredState to "deleted") within seconds of replaceWorker's 204, before it drained or deleted the worker, and
// kept it until the worker was deleting (the same for both workers of two concurrent replaces, observed on IBM Cloud
// 2026-11-29, eu-de, IKS 1.36.5_1540); so a victim without it DisruptionSettleDelay after the call was never taken, for
// example after a server error or a timeout whose request never reached IBM. A replace whose trigger went away is then
// given up at once (uncordon, token released) instead of waiting for ever for a removal IBM never received; while the
// trigger holds, the replace is sent again (DecideDisruptionStep never repeats it within DisruptionSettleDelay). When
// IBM took some victims of a batch but not all, the call is neither "not taken" nor finished: the victims IBM did not
// take are sent again while still due (retakeUntaken) or left out of the batch (NarrowReplaceBatch).
func (ro *workerRollout) callNotTaken() bool {
	return ro.settledAfterCall() && len(ro.victims) > 0 && len(ro.untaken()) == len(ro.victims)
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
		if ro.needsNodeDate || len(ro.dropped) > 0 {
			// Only spec.rollout.after keeps a victim due, and only the workload cluster can date its Node; or victims the
			// batch drops are still cordoned, and only the workload cluster lets CAPIBM uncordon them (run narrows first
			// while it is connected).
			hold := ro.holdForNodeDate()
			if len(ro.dropped) > 0 {
				hold = ro.holdForNarrowing()
			}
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

// abort carries out StepAbort: no victim is due any more before the IBM call, or after a call IBM refused or never took,
// or IBM removed the victims out of band. It uncordons what CAPIBM cordoned (only CAPIBM's changes: a cordon a human set
// stays), emits NodeUncordoned and releases the token. The replace needs the workload cluster for that: while it is not
// connected, nothing is given up. ctx is the reconcile context; d is the decision.
func (ro *workerRollout) abort(ctx context.Context, d DisruptionDecision) Outcome {
	reverted, outcome, held := ro.runner.uncordon(ctx, ro.account, ro.victims, ro.s.Pool.Status.Disruption.Phase, false)
	if held {
		return outcome
	}
	if reverted > 0 {
		ro.s.params.Recorder.Eventf(ro.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: %s%s", reverted, ro.s.Pool.Spec.PoolName, d.Message, ro.outOfBandNote())
	}
	return ro.finish(ctx, d.Message)
}

// finish ends the replace: it releases the token, clears status.disruption, sets Draining False and reports
// WorkersUpToDate for the workers left. With more workers due it waits guardedPoll, so that the next worker (or batch)
// starts from idle after the settle delay.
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
		ctrl.LoggerFrom(ctx).Info("The worker replace ends without replacing the workers", "workers", ro.victims, "reason", givenUp)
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
// Draining condition): the step's reason as WorkersUpToDate names it (upToDateReason), with the progress and the workers
// in the message (victimsText). A decision without a reason leaves WorkersUpToDate as it is. d is the decision.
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
	detail += ro.outOfBandNote()
	ro.setUpToDate(metav1.ConditionFalse, reason, fmt.Sprintf("%s; %s: %s", ro.progress(ro.summary.Replaced()), ro.victimsText(), detail))
}

// maxNamedVictims is the most victims victimsText names; it counts the others, with the same bound as listWorkers.
const maxNamedVictims = 3

// victimsText names the victims of the replace with why each is replaced, for example "worker w0 (MinorBehind)" or
// "workers w0 (MinorBehind) and w1 (PatchAvailable)"; a victim with no class (IBM no longer lists it) is named alone.
// It names at most maxNamedVictims of them and counts the rest ("workers w0 (MinorBehind), w1 (MinorBehind),
// w2 (MinorBehind) and 497 more"), as listWorkers does: an in-place batch holds up to maxUnavailable workers (500, or
// 100% of the pool, status.disruption.workerIDs), every WorkersUpToDate message of the replace carries this text, and a
// message longer than the condition's 32768 characters would make the API server refuse every status write of the pool,
// so that the batch could never record its next step (with an IBM worker ID of about 60 characters, naming every
// victim passes that at about 435 of them). It is deterministic: the victims are sorted.
func (ro *workerRollout) victimsText() string {
	named := make([]string, 0, min(len(ro.victims), maxNamedVictims+1))
	for _, id := range ro.victims[:min(len(ro.victims), maxNamedVictims)] {
		if class := ro.classes[id]; class != "" {
			id += " (" + string(class) + ")"
		}
		named = append(named, id)
	}
	if more := len(ro.victims) - len(named); more > 0 {
		named = append(named, fmt.Sprintf("%d more", more))
	}
	return verbFor(len(ro.victims), "worker ", "workers ") + joinWords(named)
}

// outOfBandNote names, for an in-place batch of which IBM removes or removed some victims but not all without a CAPIBM
// call (ReplaceProgressResult.RemovedWithoutCall), those victims and why the whole batch is given up; "" otherwise (one
// victim, or every victim of the batch, which DecideDisruptionStep's own message covers). Before CAPIBM's call such a
// removal is a person's or IBM's own, and DecideDisruptionStep waits it out and gives the batch up
// (decideRemovedOutOfBand): no decision before the call reads it otherwise. It is deterministic.
func (ro *workerRollout) outOfBandNote() string {
	removed := ro.replacement.RemovedWithoutCall
	if len(removed) == 0 || len(removed) == len(ro.victims) {
		return ""
	}
	return fmt.Sprintf(" (IBM removes %s without a CAPIBM call: a person's `ibmcloud ks worker rm` or `ibmcloud ks "+
		"worker replace`, or IBM's autorecovery; CAPIBM sends no replace for the other workers of the batch, because a "+
		"removal by name turns IBM's auto-rebalance off in its zone, and gives the whole batch up once IBM has removed %s)",
		listWorkers(removed), verbFor(len(removed), "it", "them"))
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
// still run another operating system than the pool's while CAPIBM replaces them for it (operatingSystemNote), and, on
// the in-place path with maxUnavailable above 1 while ConcurrentReplacesAllowed is switched off, that CAPIBM replaces one
// worker at a time (inPlaceLimitNote).
//
// Parameters:
//   - replaced is k.
func (ro *workerRollout) progress(replaced int) string {
	if !ro.countsKnown {
		return "rolling out pool " + ro.s.Pool.Spec.PoolName + ro.operatingSystemNote() + ro.inPlaceLimitNote()
	}
	return fmt.Sprintf("replaced %d of %d", max(replaced, 0), ro.summary.Workers) + ro.operatingSystemNote() + ro.inPlaceLimitNote()
}

// inPlaceLimitNote says, on the in-place path (maxSurge 0) with maxUnavailable above 1, that CAPIBM replaces one worker at
// a time because ConcurrentReplacesAllowed is switched off in this CAPIBM (its fallback); "" otherwise, also in every
// release that keeps it on, where a batch replaces up to maxUnavailable workers at once.
func (ro *workerRollout) inPlaceLimitNote() string {
	if !ro.inPlaceLimit {
		return ""
	}
	return " (in place one worker at a time whatever maxUnavailable says: replacements of several workers of one pool at " +
		"once are switched off in this CAPIBM, ConcurrentReplacesAllowed)"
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

// caRolloutFrom is the pool's rollout time for the CA rotation (caPoolRolloutFrom): the earliest spec.rollout.after that
// replaces every worker of the pool the rotation counts: the cutoff while the pool counts no worker by IBM's listing
// alone (RolloutSummary.CARotationWorkersByListing), otherwise the later of the cutoff and the listing's time. The
// control plane reads the same count from status.caRotation and names the same time.
func (ro *workerRollout) caRolloutFrom() time.Time {
	return caPoolRolloutFrom(ro.caCutoff, ro.caListing.ListTime, ptr.To(clampInt32(int64(len(ro.summary.CARotationWorkersByListing)))))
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
		return message + fmt.Sprintf(": spec.rollout.after replaces them at %s, drained, as spec.rollout.strategy says, with IBM's update "+
			"(onto the control plane's minor and IBM's newest fix pack of it)", rfc3339(after))
	case !after.IsZero() && from.After(ro.caCutoff):
		message += fmt.Sprintf(", and spec.rollout.after %s lies before %s, when CAPIBM listed the cluster's workers for the "+
			"rotation", rfc3339(after), rfc3339(from))
	case !after.IsZero():
		message += fmt.Sprintf(", and spec.rollout.after %s lies before the cutoff", rfc3339(after))
	}
	return message + fmt.Sprintf(": set spec.rollout.after to a time after %s to replace them, drained, as spec.rollout.strategy says, "+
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
			"spec.operatingSystem: %s to have CAPIBM replace them, drained, as spec.rollout.strategy says", head, plan.Pool)
	case plan.Replace:
		// spec.operatingSystem names the pool's, and the pool is Manual.
		after := ro.s.Pool.Spec.Rollout.After.Time
		if after.After(ro.s.params.Clock.Now()) {
			return fmt.Sprintf("%s, which spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on "+
				"its own: spec.rollout.after replaces every worker whose Node is older at %s, with IBM's update (which also "+
				"brings them onto the control plane's minor and IBM's newest fix pack of it)", head, rfc3339(after))
		}
		return fmt.Sprintf("%s, which spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on "+
			"its own: set spec.rollout.after to a time after %s to replace them, drained, as spec.rollout.strategy says, with IBM's "+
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
	// A batch limit of 1: no new batch starts under a failing guard, and a lost status with several marked Nodes is left
	// to the scale-down, which gives it up (uncordons) under the guard as well.
	rollout, err := s.newWorkerRollout(ctx, in, true, 1)
	if err != nil {
		return Transient(err)
	}
	outcome := Done()
	if len(rollout.victims) > 0 {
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
