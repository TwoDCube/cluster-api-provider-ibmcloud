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

package managedtools

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The opt-in split mode of the IKS lane. The IKS lane is one Ordered container of fourteen specs on one cluster, about
// 4 h end to end, because every spec builds on what the earlier ones left (the pool sizes, the added pool, the
// PodDisruptionBudget probe, the upgraded control plane, the moved management cluster). That is right for CI, which
// runs one lane per account under a Boskos lease, but slow for a local feedback loop that may run several clusters at
// once. In the split mode,
// E2E_MANAGED_LANE_PART selects one independent part of the lane: it creates its own cluster, runs only its specs, and
// deletes the cluster, so that several suite processes can run the parts side by side. Without the variable the suite
// runs today's lanes, unchanged.
//
// The lane and its parts are built from one table of steps (IKSLaneSteps, IKSLaneParts), and every part is checked
// against the same rules as the whole lane (ValidateLaneSteps): a step runs only after the steps whose results it
// relies on, the initial pool has the size per zone the step needs, and the whole lane's steps are split between the
// parts without gaps, and without repeating a step other than the create, the deletion and the added pool that two
// parts need (ValidateLaneParts). So a step added to the lane fails the unit tests until it is given to a part, and a
// part cannot drop a step that a later step of it needs.

// LanePartVariable is the e2e configuration variable that selects one part of the IKS lane. Empty (the default) runs
// the whole lanes.
const LanePartVariable = "E2E_MANAGED_LANE_PART"

// LaneStep names one spec of the IKS lane or of one of its parts.
type LaneStep string

const (
	// StepCreate applies the managed-iks flavor and waits for the cluster; every lane and part starts with it.
	StepCreate LaneStep = "create"
	// StepHATopology checks IBM's HA topology: 3 zones with 2 workers each.
	StepHATopology LaneStep = "ha-topology"
	// StepContract checks the CAPI control plane and MachinePool contracts against the workload cluster.
	StepContract LaneStep = "contract"
	// StepScaleDown scales the initial pool from 2 to 1 worker per zone, drained; it starts the spread probe.
	StepScaleDown LaneStep = "scale-down"
	// StepAddPool adds the extra pool of 1 worker per zone, with the initial pool's flavor and zones.
	StepAddPool LaneStep = "add-pool"
	// StepSpreadProbe starts the PodDisruptionBudget spread probe. Only a part runs it: in the whole lane, the
	// scale-down starts the probe that the later drain steps rely on.
	StepSpreadProbe LaneStep = "spread-probe"
	// StepUpgrade upgrades the control plane by one minor; the workers of the initial pool, set to the Automatic policy
	// for the step, follow, drained, and the extra pool, on the Manual policy, keeps its workers.
	StepUpgrade LaneStep = "upgrade"
	// StepManualHold checks, after the control plane minor upgrade, that the extra pool, on the Manual policy, keeps
	// every worker on the previous minor and reports MinorUpdateAvailable (expectManualPoolHeld).
	StepManualHold LaneStep = "manual-hold"
	// StepRolloutAfter holds a replacement while a PodDisruptionBudget blocks the drain, then recycles the extra pool
	// after spec.rollout.after through the default strategy's surge cycle.
	StepRolloutAfter LaneStep = "rollout-after"
	// StepRolloutSurge recycles the initial pool of 2 workers per zone after spec.rollout.after with the default strategy
	// (maxSurge 1 per zone, maxUnavailable 0): two surge cycles, IBM's pool 2 -> 3 -> 2 workers per zone in each, never
	// fewer Ready and schedulable Nodes than the 6 desired, every old worker removed by name.
	StepRolloutSurge LaneStep = "rollout-surge"
	// StepRolloutInPlace recycles the initial pool of 2 workers per zone again after spec.rollout.after with the in-place
	// strategy (maxSurge 0, maxUnavailable 1): replaceWorker with update=true, one worker at a time, never above 2 workers
	// per zone and never fewer than 5 Ready Nodes.
	StepRolloutInPlace LaneStep = "rollout-in-place"
	// StepRolloutInPlaceTwo recycles the initial pool in place with maxUnavailable 2 (maxSurge 0): batches of two
	// replacements in flight, every batch in two different zones, never more than 2 workers per zone and never fewer than
	// 4 Ready Nodes.
	StepRolloutInPlaceTwo LaneStep = "rollout-in-place-two"
	// StepDeleteInitialPool deletes the initial pool, drained; the extra pool keeps the cluster above IKS's minimum.
	StepDeleteInitialPool LaneStep = "delete-initial-pool"
	// StepMove moves the cluster with clusterctl to a second management cluster, which re-adopts it.
	StepMove LaneStep = "move"
	// StepDelete deletes the cluster; every lane and part ends with it.
	StepDelete LaneStep = "delete"
)

// laneFact is something a step leaves for the steps after it.
type laneFact string

const (
	// factCluster: the cluster and its initial pool exist.
	factCluster laneFact = "the cluster (" + laneFact(StepCreate) + ")"
	// factInitialPool: the initial pool exists; StepDeleteInitialPool removes it.
	factInitialPool laneFact = "the initial pool (" + laneFact(StepCreate) + ", until " + laneFact(StepDeleteInitialPool) + ")"
	// factExtraPool: the extra pool exists.
	factExtraPool laneFact = "the extra pool (" + laneFact(StepAddPool) + ")"
	// factSpreadProbe: the PodDisruptionBudget spread probe runs.
	factSpreadProbe laneFact = "the PodDisruptionBudget spread probe (" + laneFact(StepScaleDown) + " or " +
		laneFact(StepSpreadProbe) + ")"
	// factRolloutAfterDone: the extra pool, which was created after the cluster, has its spec.rollout.after set and
	// fulfilled: every one of its workers was replaced after that time.
	factRolloutAfterDone laneFact = "the extra pool's fulfilled spec.rollout.after (" + laneFact(StepRolloutAfter) + ")"
	// factManualPoolBehind: the control plane runs the next minor, and the extra pool, on the Manual policy, still has
	// the workers that the upgrade step recorded before it raised spec.version (managedLane.manualPoolBefore).
	factManualPoolBehind laneFact = "the control plane minor upgrade with the Manual extra pool's workers recorded (" +
		laneFact(StepUpgrade) + ")"
)

// laneStepRule is what a step needs and what it leaves.
type laneStepRule struct {
	// estimate is how long the step takes on IBM Cloud, as the IKS lane's timing notes give it (iksLaneTimeout in
	// test/e2e/managed_test.go and the e2e config's interval notes): the estimate of a part's timeout.
	estimate time.Duration
	// needs are the facts that earlier steps must have left: what the step's body waits for or works on, and, for a
	// step that proves something about the state it finds (StepMove), that state.
	needs []laneFact
	// provides are the facts the step leaves.
	provides []laneFact
	// removes are the facts the step ends.
	removes []laneFact
	// needsInitialPerZone, when not 0, is the initial pool's size per zone the step must start with.
	needsInitialPerZone int32
	// leavesInitialPerZone, when not 0, is the initial pool's size per zone after the step.
	leavesInitialPerZone int32
	// partOnly is true for a step that only a part runs.
	partOnly bool
	// repeatable is true for a step that several parts may run, because a later step of theirs needs what it leaves:
	// the create and the deletion, which every part runs, and the added pool, which the upgrade and the pool changes
	// both need. Every other step of the whole lane belongs to exactly one part, so that no long step runs twice.
	repeatable bool
}

// laneStepRules are the rules of every step. The estimates add up to about the lane's notes: set-up and create 24
// (create measured at 20 to 23 minutes), an in-place worker replacement 10 (8 to 10 estimated), a surge cycle 15 (about
// 4.5 for IBM's growth, the drain, about 1 for IBM's removal and two 3-minute settle waits, with room to spare), each
// drain step 1 more for its pinned probe pods, the move 17 plus about 5 for the target's kind cluster and providers, the deletion 18 (measured
// on ROKS).
var laneStepRules = map[LaneStep]laneStepRule{
	StepCreate: {estimate: 24 * time.Minute, provides: []laneFact{factCluster, factInitialPool}, repeatable: true},
	StepHATopology: {estimate: time.Minute, needs: []laneFact{factCluster, factInitialPool},
		needsInitialPerZone: 2},
	StepContract: {estimate: time.Minute, needs: []laneFact{factCluster}},
	StepScaleDown: {estimate: 7 * time.Minute, needs: []laneFact{factCluster, factInitialPool},
		provides: []laneFact{factSpreadProbe}, needsInitialPerZone: 2, leavesInitialPerZone: 1},
	StepAddPool: {estimate: 5 * time.Minute, needs: []laneFact{factCluster, factInitialPool},
		provides: []laneFact{factExtraPool}, repeatable: true},
	// The probe's pods are to spread over the workers of both pools, as they do in the whole lane by the time of the
	// upgrade, so the step first waits for both pools at 1 worker per zone (startSpreadProbe waits for iksRollingPools:
	// the initial pool at scaledDownReplicas Nodes and the extra pool at extraPoolReplicas).
	StepSpreadProbe: {estimate: 2 * time.Minute, needs: []laneFact{factCluster, factInitialPool, factExtraPool},
		provides: []laneFact{factSpreadProbe}, needsInitialPerZone: 1, partOnly: true},
	// The control plane upgrade (19, measured from 1.35 to 1.36), 2 until the pools see it, and one surge cycle (15) for
	// the initial pool's 3 workers, 1 per zone, plus 1 for the pinned probe pods: only the initial pool, which the step
	// sets to the Automatic policy, follows the control plane; the extra pool stays on Manual.
	StepUpgrade: {estimate: 37 * time.Minute, needs: []laneFact{factCluster, factInitialPool, factExtraPool, factSpreadProbe},
		provides: []laneFact{factManualPoolBehind}, needsInitialPerZone: 1},
	// The hold of manualHold (7, test/e2e/managed_test.go): DisruptionSettleDelay plus two pool polls. It checks the
	// workers that the upgrade step recorded, so it needs that step before it.
	StepManualHold: {estimate: 7 * time.Minute, needs: []laneFact{factCluster, factExtraPool, factManualPoolBehind}},
	// The blocked-drain check and hold (6), one surge cycle (15) for the extra pool's 3 workers, 1 per zone, and 1 for the
	// pinned probe pods.
	StepRolloutAfter: {estimate: 22 * time.Minute, needs: []laneFact{factCluster, factInitialPool, factExtraPool,
		factSpreadProbe}, provides: []laneFact{factRolloutAfterDone}, needsInitialPerZone: 1},
	// The rollout steps run on the initial pool while it has 2 workers per zone and is the cluster's only pool: every
	// zone keeps a second worker for IBM's Ingress ALB replica while one is drained, and the steps start the spread probe
	// themselves (deployProbe applies it again unchanged where the scale-down started it already), so they need no other
	// step. Two surge cycles (15 each) for the 6 workers, 1 per zone in each, and 1 for the pinned probe pods.
	StepRolloutSurge: {estimate: 31 * time.Minute, needs: []laneFact{factCluster, factInitialPool}, needsInitialPerZone: 2},
	// 6 in-place replacements (10 each), one at a time, and 1 for the pinned probe pods.
	StepRolloutInPlace: {estimate: 61 * time.Minute, needs: []laneFact{factCluster, factInitialPool}, needsInitialPerZone: 2},
	// 3 in-place batches of 2 replacements (11 each: two drains at once, IBM replaced two workers of one pool in about 5
	// minutes against about 4 for one, observed on IBM Cloud 2026-11-29, and the 3-minute settle delay), and 1 for the
	// pinned probe pods.
	StepRolloutInPlaceTwo: {estimate: 34 * time.Minute, needs: []laneFact{factCluster, factInitialPool}, needsInitialPerZone: 2},
	StepDeleteInitialPool: {estimate: 4 * time.Minute, needs: []laneFact{factCluster, factInitialPool, factExtraPool,
		factSpreadProbe}, removes: []laneFact{factInitialPool}, needsInitialPerZone: 1},
	// The move itself needs only a cluster, but what it proves needs more. clusterctl move drops status, and the move
	// hold (moveHold in test/e2e/managed_test.go) proves that CAPIBM on the target re-adopts the cluster without IBM
	// writes and starts no worker disruption. In the whole lane it finds a pool created after the cluster (Creation
	// AfterCluster) whose spec.rollout.after was set and fulfilled before the move, so it also proves that the target
	// re-adopts such a pool and does not apply rollout.after a second time, although the status that recorded the
	// recycle is gone. A part must keep that, so the move needs the extra pool and the rollout.after recycle before it.
	StepMove: {estimate: 22 * time.Minute, needs: []laneFact{factCluster, factExtraPool, factRolloutAfterDone}},
	StepDelete: {estimate: 18 * time.Minute, needs: []laneFact{factCluster}, removes: []laneFact{factCluster},
		repeatable: true},
}

// iksLaneWorkersPerZone is the initial pool's size per zone of the whole IKS lane (iksWorkerMachineCount 6 over 3
// zones in test/e2e/managed_test.go).
const iksLaneWorkersPerZone = 2

// IKSLaneSteps returns the whole IKS lane's steps in their order, what a run without LanePartVariable runs. Each call
// returns a new slice. The rollout steps run first, on the initial pool of 2 workers per zone, which they need and which
// the scale-down halves after them.
func IKSLaneSteps() []LaneStep {
	return []LaneStep{StepCreate, StepHATopology, StepContract, StepRolloutSurge, StepRolloutInPlace, StepRolloutInPlaceTwo,
		StepScaleDown, StepAddPool, StepUpgrade, StepManualHold, StepRolloutAfter, StepDeleteInitialPool, StepMove, StepDelete}
}

// LanePartName is a value of LanePartVariable.
type LanePartName string

const (
	// PartCore creates the HA cluster and checks its topology and the CAPI contracts.
	PartCore LanePartName = "core"
	// PartUpgrade upgrades the control plane by one minor with the workers of the Automatic pool following and those of
	// the Manual pool held on their minor.
	PartUpgrade LanePartName = "upgrade"
	// PartPools exercises the pool changes, scale-down, a new pool, rollout.after with a blocked drain and pool
	// deletion, and then moves the cluster with clusterctl, as the whole lane does after them.
	PartPools LanePartName = "pools"
	// PartRollout recycles an HA pool of 2 workers per zone through spec.rollout.after with each rolling update strategy:
	// the default surge (two cycles), in place one worker at a time, and in place two at a time (maxUnavailable 2).
	PartRollout LanePartName = "rollout"
)

// LanePart is one independent part of the IKS lane: a cluster of its own, its steps, and its hard timeout.
type LanePart struct {
	// Name is the value of LanePartVariable that selects the part; the part's ginkgo label is "lane-part-<Name>".
	Name LanePartName
	// ClusterNameCode ends the part's cluster name, "<prefix>-<run-id>-iks-<code>" (LanePartClusterName). It has at
	// most 3 lowercase letters or digits, so that the name fits IBM's 32 characters wherever "<prefix>-<run-id>" fits
	// its 24.
	ClusterNameCode string
	// WorkersPerZone is the initial pool's size per zone at create, in each of the flavor's 3 zones.
	WorkersPerZone int32
	// Timeout is the part's hard timeout, counted from its set-up like a lane's. It must cover the part's estimate
	// with minimumPartSlack to spare and must not exceed JanitorMinimumAge.
	Timeout time.Duration
	// Steps are the part's steps in their order: StepCreate first, StepDelete last.
	Steps []LaneStep
}

// Label returns the part's ginkgo label, "lane-part-<name>", with which a run selects the part's specs.
func (p LanePart) Label() string {
	return LanePartLabel + "-" + string(p.Name)
}

// Estimate returns the sum of the estimates of the part's steps.
func (p LanePart) Estimate() time.Duration {
	return StepsEstimate(p.Steps)
}

// LanePartLabel is the ginkgo label of every part's specs. The parts carry neither the "iks" nor the "roks" label, so
// a label filter that selects a whole lane never selects a part.
const LanePartLabel = "lane-part"

const (
	// minimumPartSlack is the least time a lane's or a part's hard timeout must leave beyond its estimate, for a
	// slower IBM: the whole IKS lane leaves about 36 minutes of its 5 h 10 m beyond the 274 minutes of laneStepRules.
	minimumPartSlack = 30 * time.Minute
	// iksLaneZones is the number of zones of the managed-iks flavor that the parts use.
	iksLaneZones = 3
)

// clusterNameCodePattern is the form of LanePart.ClusterNameCode.
var clusterNameCodePattern = regexp.MustCompile(`^[a-z0-9]{1,3}$`)

// IKSLaneParts returns the parts of the IKS lane, in the order of their first step of the whole lane. Each call
// returns new values. The split follows the steps' durations and dependencies (ValidateLaneParts): the upgrade, the
// longest step, gets a part of its own on a cluster that starts at 1 worker per zone and adds the extra pool, so it
// needs no scale-down, and the Manual pool's hold after it, which checks the workers the upgrade recorded; the pool
// changes keep the lane's order, because the rollout.after recycle and the pool deletion need both pools; and the move
// ends the pool changes, as it ends the whole lane, because what it proves needs the pool created after the cluster
// with its spec.rollout.after fulfilled (laneStepRules); the rolling update strategies get a part of their own, on a
// cluster of 2 workers per zone whose only pool they recycle three times, because the in-place recycle of 6 workers one
// at a time is the lane's longest wait after the upgrade (rs-design section 12, D-rs-23). The pools part then takes
// about 102 minutes, the rollout part about 168 and the upgrade part about 93 (since only the Automatic pool follows the
// upgrade, in one surge cycle), and the move costs no cluster of its own. What the move still does not find in a part
// is a control plane and workers upgraded by a minor before it, which only the whole lane gives it; and in the pools
// part the rollout.after recycles replace workers that already run the control plane's minor, while in the whole lane
// the first one brings the Manual pool, a minor behind since the upgrade, onto the control plane's minor.
func IKSLaneParts() []LanePart {
	return []LanePart{
		{Name: PartCore, ClusterNameCode: "cor", WorkersPerZone: 2, Timeout: 2 * time.Hour,
			Steps: []LaneStep{StepCreate, StepHATopology, StepContract, StepDelete}},
		{Name: PartRollout, ClusterNameCode: "rol", WorkersPerZone: 2, Timeout: 3*time.Hour + 20*time.Minute,
			Steps: []LaneStep{StepCreate, StepRolloutSurge, StepRolloutInPlace, StepRolloutInPlaceTwo, StepDelete}},
		{Name: PartPools, ClusterNameCode: "pol", WorkersPerZone: 2, Timeout: 3 * time.Hour,
			Steps: []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepRolloutAfter, StepDeleteInitialPool, StepMove,
				StepDelete}},
		{Name: PartUpgrade, ClusterNameCode: "upg", WorkersPerZone: 1, Timeout: 4 * time.Hour,
			Steps: []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepUpgrade, StepManualHold, StepDelete}},
	}
}

// IKSLanePartNames returns the names of the IKS lane's parts, in IKSLaneParts order, for messages.
func IKSLanePartNames() []string {
	parts := IKSLaneParts()
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		names = append(names, string(part.Name))
	}
	return names
}

// ParseLanePart returns the part of the IKS lane that the value of LanePartVariable selects, or nil for "" (unset):
// the whole lanes run.
//
// Parameters:
//   - value is the variable's value: "" or one of IKSLanePartNames.
func ParseLanePart(value string) (*LanePart, error) {
	if value == "" {
		return nil, nil
	}
	for _, part := range IKSLaneParts() {
		if string(part.Name) == value {
			return &part, nil
		}
	}
	return nil, fmt.Errorf("%s %q is not a part of the IKS lane: use one of %s (each creates, tests and deletes a "+
		"cluster of its own, so that the parts can run side by side), or leave it unset to run the whole lanes",
		LanePartVariable, value, strings.Join(IKSLanePartNames(), ", "))
}

// LanePartDecision is what one Ordered container of the suite does with the selected part: run, or skip with a
// reason. A selection that would run nothing at all is an error instead (DecideLanePart).
type LanePartDecision struct {
	// Run is true when the container runs.
	Run bool
	// SkipReason says why it does not run; it is empty when Run is true.
	SkipReason string
}

// LanePartRun is what a suite run selects, as DecideLanePart needs it.
type LanePartRun struct {
	// Flavor is the run's -e2e.flavor (E2E_FLAVOR); the suite's default is empty.
	Flavor string
	// Selected is the part that LanePartVariable selects (ParseLanePart); nil when the variable is unset.
	Selected *LanePart
	// SelectedInRun is true when the run's ginkgo label filter selects the specs of Selected. The caller matches the
	// labels of Selected's specs against the filter (ginkgo's Labels.MatchesLabelFilter with GinkgoLabelFilter), so
	// that this package needs no ginkgo. Ignored when Selected is nil.
	SelectedInRun bool
	// LabelFilter is the run's ginkgo label filter, for messages only.
	LabelFilter string
}

// LanePartContainer is one Ordered container of the suite, as DecideLanePart needs it: a whole lane or one part of
// the IKS lane.
type LanePartContainer struct {
	// Name names the container's lane in messages, for example "managed-iks" or "managed-roks".
	Name string
	// Flavor is the clusterctl flavor the container runs on; it runs only when the run's flavor is the same.
	Flavor string
	// Part is the container's part of the IKS lane; nil for a whole lane.
	Part *LanePart
	// HasParts is true for the whole IKS lane, whose parts IKSLaneParts lists.
	HasParts bool
}

// DecideLanePart decides whether one Ordered container of the suite runs, skips, or fails the run, given the run's
// flavor and the part that LanePartVariable selects. The containers of the managed lanes ask it in their BeforeAll,
// before anything is created; a whole lane of another flavor skips before it asks, which comes to the same.
//
// A skip is right only for a container that the run did not ask for. The rules therefore fail every selection that
// would let a run pass having tested nothing, or test more than was asked for:
//   - a whole lane of another flavor skips, as it always has;
//   - no part selected: a whole lane runs; a part skips on another flavor (nothing asked for it: the suite's other
//     runs, for example the VPC and PowerVS flavors, select every container), and fails on its own flavor, because
//     it runs only with the variable;
//   - a part selected: a whole lane of the run's flavor fails, because the run selects both the whole lane and a part,
//     or because the lane has no parts (HasParts false: the ROKS and CA rotation lanes). A part container fails when
//     the run's flavor is not its own, because no part can run then. Otherwise the selected part runs, and the other
//     parts skip only while the run's label filter selects the selected part's specs: if it does not, no container
//     runs it, and the other parts fail instead, naming the label filter to use.
//
// Selections that no container can see, such as a focus or skip regular expression that leaves out the selected
// part's specs, are caught after the run by CheckLanePartRan.
//
// Parameters:
//   - run is what the run selects: its flavor, the selected part, and whether its label filter selects that part.
//   - container is the container that asks.
func DecideLanePart(run LanePartRun, container LanePartContainer) (LanePartDecision, error) {
	selected, part := run.Selected, container.Part
	flavorMatches := run.Flavor == container.Flavor
	switch {
	case part == nil && !flavorMatches:
		return LanePartDecision{SkipReason: fmt.Sprintf("the %s lane runs only with -e2e.flavor=%s (E2E_FLAVOR); this "+
			"run uses %q", container.Name, container.Flavor, run.Flavor)}, nil
	case part == nil && selected == nil:
		return LanePartDecision{Run: true}, nil
	case part == nil && container.HasParts:
		return LanePartDecision{}, fmt.Errorf("%s=%s selects one part of the %s lane, but this run selects the whole "+
			"%s lane too: select only the part's specs (label filter %q), or unset %s to run the whole lane",
			LanePartVariable, selected.Name, container.Name, container.Name, selected.Label(), LanePartVariable)
	case part == nil:
		return LanePartDecision{}, fmt.Errorf("%s=%s selects a part of the IKS lane, but the %s lane has no parts: "+
			"unset %s to run the %s lane, or use -e2e.flavor=managed-iks (E2E_FLAVOR) for the IKS lane's parts",
			LanePartVariable, selected.Name, container.Name, LanePartVariable, container.Name)
	case selected == nil && !flavorMatches:
		return LanePartDecision{SkipReason: fmt.Sprintf("the IKS lane part %s runs only with %s=%s and -e2e.flavor=%s "+
			"(E2E_FLAVOR); this run uses %q", part.Name, LanePartVariable, part.Name, container.Flavor, run.Flavor)}, nil
	case selected == nil:
		return LanePartDecision{}, fmt.Errorf("the IKS lane part %s runs only with %s=%s, which is unset: set it to "+
			"run the part (with the label filter %q), or select the whole IKS lane instead (label iks, focus "+
			"\"Managed Kubernetes\")", part.Name, LanePartVariable, part.Name, part.Label())
	case !flavorMatches:
		return LanePartDecision{}, fmt.Errorf("%s=%s selects a part of the IKS lane, which runs only with "+
			"-e2e.flavor=%s (E2E_FLAVOR), but this run uses %q, so that no part would run: set E2E_FLAVOR=%s, or "+
			"unset %s", LanePartVariable, selected.Name, container.Flavor, run.Flavor, container.Flavor,
			LanePartVariable)
	case part.Name == selected.Name:
		return LanePartDecision{Run: true}, nil
	case !run.SelectedInRun:
		return LanePartDecision{}, fmt.Errorf("%s=%s selects the IKS lane part %s, but this run's label filter %q "+
			"leaves its specs out, so that no part would run: use the label filter %q for the part %s, or set %s=%s "+
			"for the part this filter selects", LanePartVariable, selected.Name, selected.Name, run.LabelFilter,
			selected.Label(), selected.Name, LanePartVariable, part.Name)
	default:
		return LanePartDecision{SkipReason: fmt.Sprintf("%s=%s runs the IKS lane part %s only", LanePartVariable,
			selected.Name, selected.Name)}, nil
	}
}

// LanePartSpecResult is one spec of a finished suite run, as CheckLanePartRan needs it from the ginkgo report.
type LanePartSpecResult struct {
	// Labels are the spec's labels, its containers' included (ginkgo's SpecReport.Labels).
	Labels []string
	// Ran is true when the spec ran, whatever its outcome; false when it was skipped or pending.
	Ran bool
}

// CheckLanePartRan returns an error when LanePartVariable selects a part but none of the part's specs ran. It is the
// backstop of DecideLanePart, which the suite runs after all specs (a ReportAfterSuite node): a part's containers
// cannot see every way in which a run leaves out the part's specs, for example a focus or skip regular expression, and
// a run that left them out would otherwise pass with nothing tested. A part whose specs ran and failed has failed the
// run already; it counts as run here.
//
// Parameters:
//   - selected is the ParseLanePart result; nil when the variable is unset, which passes.
//   - specs are the run's specs.
func CheckLanePartRan(selected *LanePart, specs []LanePartSpecResult) error {
	if selected == nil {
		return nil
	}
	for _, spec := range specs {
		if spec.Ran && slices.Contains(spec.Labels, selected.Label()) {
			return nil
		}
	}
	return fmt.Errorf("%s=%s asks for the IKS lane part %s, but none of its specs ran (label %s), so the run tested "+
		"nothing: select them with --label-filter='%s', with no focus or skip that leaves them out, and run with "+
		"-e2e.flavor=managed-iks (E2E_FLAVOR)", LanePartVariable, selected.Name, selected.Name, selected.Label(),
		selected.Label())
}

// ValidateLanePartSharing returns an error unless a part runs with the sharing switches that let it run next to the
// other parts: no janitor, which would delete the other parts' clusters once they are JanitorMinimumAge old, and the
// cluster scope, because the account scope and the lane scope would hold the part responsible for the other parts'
// clusters and, in a shared VPC, for their load balancers and security groups.
//
// Parameters:
//   - part is the selected part, for the message.
//   - janitor is the ParseJanitorSwitch result.
//   - scope is the ParseLeftoverScope result.
func ValidateLanePartSharing(part LanePart, janitor bool, scope LeftoverScope) error {
	var problems []string
	if janitor {
		problems = append(problems, JanitorVariable+"=false (the janitor would delete the other parts' clusters)")
	}
	if scope != LeftoverScopeCluster {
		problems = append(problems, fmt.Sprintf("%s=%s (the %s scope would count the other parts' clusters and VPC "+
			"resources as this part's leftovers)", LeftoverScopeVariable, LeftoverScopeCluster, scope))
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("%s=%s runs one part of the IKS lane, which is built to run next to the other parts; set %s",
		LanePartVariable, part.Name, strings.Join(problems, " and "))
}

// StepsEstimate returns the sum of the estimates of steps; a step without a rule counts 0 (ValidateLaneSteps refuses
// it).
//
// Parameters:
//   - steps are the steps of a lane or part.
func StepsEstimate(steps []LaneStep) time.Duration {
	var total time.Duration
	for _, step := range steps {
		total += laneStepRules[step].estimate
	}
	return total
}

// ValidateLaneSteps returns an error unless steps can run in their order on a cluster created with workersPerZone
// workers per zone in its initial pool: StepCreate first, StepDelete last, each step once, every step after the steps
// that leave what it needs, and the initial pool at the size per zone each step needs. It checks the whole lane and
// each part alike.
//
// Parameters:
//   - name names the lane or part in the error, for example "the IKS lane" or "the IKS lane part upgrade".
//   - steps are the steps in their order.
//   - workersPerZone is the initial pool's size per zone at create, 1 or 2.
//   - allowPartOnly is true for a part, which may run the steps that only parts run (StepSpreadProbe).
func ValidateLaneSteps(name string, steps []LaneStep, workersPerZone int32, allowPartOnly bool) error {
	if workersPerZone < 1 || workersPerZone > 2 {
		return fmt.Errorf("%s: the initial pool needs 1 or 2 workers per zone, not %d", name, workersPerZone)
	}
	if len(steps) < 2 || steps[0] != StepCreate || steps[len(steps)-1] != StepDelete {
		return fmt.Errorf("%s: the steps %v must start with %s and end with %s, so that it creates and deletes a "+
			"cluster of its own", name, steps, StepCreate, StepDelete)
	}
	facts := map[laneFact]bool{}
	seen := map[LaneStep]bool{}
	var perZone int32
	for i, step := range steps {
		rule, ok := laneStepRules[step]
		if !ok {
			return fmt.Errorf("%s: step %d, %q, is not a step of the IKS lane", name, i+1, step)
		}
		if seen[step] {
			return fmt.Errorf("%s: step %s runs twice", name, step)
		}
		seen[step] = true
		if rule.partOnly && !allowPartOnly {
			return fmt.Errorf("%s: step %s runs only in a part", name, step)
		}
		for _, need := range rule.needs {
			if !facts[need] {
				return fmt.Errorf("%s: step %s needs %s from an earlier step", name, step, need)
			}
		}
		if step == StepCreate {
			perZone = workersPerZone
		}
		if rule.needsInitialPerZone != 0 && perZone != rule.needsInitialPerZone {
			return fmt.Errorf("%s: step %s needs the initial pool at %d workers per zone, but it has %d there", name,
				step, rule.needsInitialPerZone, perZone)
		}
		if rule.leavesInitialPerZone != 0 {
			perZone = rule.leavesInitialPerZone
		}
		for _, fact := range rule.provides {
			facts[fact] = true
		}
		for _, fact := range rule.removes {
			delete(facts, fact)
		}
	}
	return nil
}

// ValidateLaneParts returns an error unless parts split the whole lane: the lane itself passes ValidateLaneSteps;
// every part passes it too, has a unique name, cluster name code and label, and a timeout that covers its estimate
// with minimumPartSlack to spare and does not exceed JanitorMinimumAge; every step of the lane belongs to a part, and
// every step that is not repeatable (laneStepRule.repeatable: the create, the deletion and the added pool) to exactly
// one; and a part runs the lane's steps in the lane's order.
//
// Parameters:
//   - lane is the whole lane's steps (IKSLaneSteps).
//   - laneTimeout is the whole lane's hard timeout (iksLaneTimeout in test/e2e/managed_test.go).
//   - parts are the parts (IKSLaneParts).
func ValidateLaneParts(lane []LaneStep, laneTimeout time.Duration, parts []LanePart) error {
	var errs []error
	if err := ValidateLaneSteps("the IKS lane", lane, iksLaneWorkersPerZone, false); err != nil {
		errs = append(errs, err)
	}
	if err := validateTimeout("the IKS lane", laneTimeout, StepsEstimate(lane)); err != nil {
		errs = append(errs, err)
	}
	position := make(map[LaneStep]int, len(lane))
	for i, step := range lane {
		position[step] = i
	}
	owner := map[LaneStep]LanePartName{}
	names := map[LanePartName]bool{}
	codes := map[string]LanePartName{}
	for _, part := range parts {
		name := "the IKS lane part " + string(part.Name)
		if part.Name == "" || names[part.Name] {
			errs = append(errs, fmt.Errorf("the IKS lane parts need unique non-empty names; %q is empty or repeated", part.Name))
		}
		names[part.Name] = true
		if !clusterNameCodePattern.MatchString(part.ClusterNameCode) {
			errs = append(errs, fmt.Errorf("%s: cluster name code %q must be 1 to 3 lowercase letters or digits", name,
				part.ClusterNameCode))
		} else if other, ok := codes[part.ClusterNameCode]; ok {
			errs = append(errs, fmt.Errorf("%s: cluster name code %q is the code of part %s too", name,
				part.ClusterNameCode, other))
		}
		codes[part.ClusterNameCode] = part.Name
		if err := ValidateLaneSteps(name, part.Steps, part.WorkersPerZone, true); err != nil {
			errs = append(errs, err)
		}
		if err := validateTimeout(name, part.Timeout, part.Estimate()); err != nil {
			errs = append(errs, err)
		}
		last := -1
		for _, step := range part.Steps {
			rule := laneStepRules[step]
			if rule.partOnly {
				continue
			}
			at, ok := position[step]
			if !ok {
				errs = append(errs, fmt.Errorf("%s: step %s is not a step of the whole lane", name, step))
				continue
			}
			if at < last {
				errs = append(errs, fmt.Errorf("%s: step %s runs before a step that the whole lane runs before it", name, step))
			}
			last = at
			if other, ok := owner[step]; ok && !rule.repeatable {
				errs = append(errs, fmt.Errorf("step %s belongs to the IKS lane parts %s and %s; give it to one", step,
					other, part.Name))
			}
			owner[step] = part.Name
		}
	}
	for _, step := range lane {
		if _, ok := owner[step]; !ok {
			errs = append(errs, fmt.Errorf("step %s of the IKS lane belongs to no part: give it to one in IKSLaneParts", step))
		}
	}
	return errors.Join(errs...)
}

// validateTimeout returns an error unless timeout covers estimate with minimumPartSlack to spare and does not exceed
// JanitorMinimumAge, which assumes that no lane's steps last longer.
//
// Parameters:
//   - name names the lane or part.
//   - timeout is its hard timeout.
//   - estimate is the sum of its steps' estimates.
func validateTimeout(name string, timeout, estimate time.Duration) error {
	if timeout > JanitorMinimumAge {
		return fmt.Errorf("%s: the hard timeout %s exceeds the janitor's minimum age %s, which assumes that no lane's "+
			"steps last longer", name, timeout, JanitorMinimumAge)
	}
	if timeout < estimate+minimumPartSlack {
		return fmt.Errorf("%s: the hard timeout %s leaves less than %s beyond the steps' estimate of %s", name,
			timeout, minimumPartSlack, estimate)
	}
	return nil
}

// LanePartClusterName returns the cluster name of an IKS lane part, "<prefix>-<run-id>-iks-<code>", after checking the
// whole name contract as ClusterName does. The code keeps the names of parts that share a run ID apart, which the
// IBM backstop needs (it deletes the run's clusters by exact name); each part should still get its own E2E_RUN_ID,
// because IBM builds the Ingress subdomain from the start of the name (UniqueNameLength).
//
// Parameters:
//   - prefix is E2E_NAME_PREFIX (see ValidateNamePrefix).
//   - runID is E2E_RUN_ID, or the ID NewRunID generated.
//   - part is the selected part.
func LanePartClusterName(prefix, runID string, part LanePart) (string, error) {
	if !clusterNameCodePattern.MatchString(part.ClusterNameCode) {
		return "", fmt.Errorf("the IKS lane part %s has the cluster name code %q; it must be 1 to 3 lowercase letters "+
			"or digits", part.Name, part.ClusterNameCode)
	}
	runPrefix, err := RunNamePrefix(prefix, runID)
	if err != nil {
		return "", err
	}
	name := runPrefix + string(LaneIKS) + "-" + part.ClusterNameCode
	if err := validateIBMClusterName(name); err != nil {
		return "", err
	}
	return name, nil
}

// LanePartWorkerMachineCount returns the part's initial pool size, its WorkersPerZone in each of the managed-iks
// flavor's 3 zones, which the part passes to clusterctl as --worker-machine-count.
//
// Parameters:
//   - part is the selected part.
func LanePartWorkerMachineCount(part LanePart) int64 {
	return int64(part.WorkersPerZone) * iksLaneZones
}

// HasStep reports whether the part runs step.
//
// Parameters:
//   - step is a step of the IKS lane.
func (p LanePart) HasStep(step LaneStep) bool {
	return slices.Contains(p.Steps, step)
}
