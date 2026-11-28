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
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
)

// iksLaneTimeout is the whole IKS lane's hard timeout, iksLaneTimeout in test/e2e/managed_test.go (which needs the e2e
// build tag, so the tests here repeat it); change both together.
const iksLaneTimeout = 5*time.Hour + 10*time.Minute

// harnessNamePrefix is the longest E2E_NAME_PREFIX in use (the local live harness): with a 3-character run ID,
// "<prefix>-<run-id>" uses all of UniqueNameLength.
const harnessNamePrefix = "managed-cluster-capi"

// TestIKSLanePartsSplitTheLane guards the real part table: every part can run on its own (the steps it relies on run
// before it, the initial pool has the size each step needs), together the parts run every step of the whole lane and
// no long step twice, and each part's hard timeout covers its estimate and stays within the janitor's minimum age.
func TestIKSLanePartsSplitTheLane(t *testing.T) {
	g := NewWithT(t)
	g.Expect(ValidateLaneParts(IKSLaneSteps(), iksLaneTimeout, IKSLaneParts())).To(Succeed())
}

// TestIKSLaneStepsAreTodaysLane guards the default: without LanePartVariable the suite registers exactly these specs,
// in this order, which is the IKS lane that CI runs. A change here changes the CI lane.
func TestIKSLaneStepsAreTodaysLane(t *testing.T) {
	g := NewWithT(t)
	g.Expect(IKSLaneSteps()).To(Equal([]LaneStep{StepCreate, StepHATopology, StepContract, StepRolloutSurge,
		StepRolloutInPlace, StepRolloutInPlaceTwo, StepScaleDown, StepAddPool, StepUpgrade, StepManualHold, StepRolloutAfter,
		StepDeleteInitialPool, StepMove, StepDelete}))
	g.Expect(StepsEstimate(IKSLaneSteps())).To(BeNumerically("<=", iksLaneTimeout-minimumPartSlack),
		"the whole lane's estimate must leave the slack in its 5 h 10 m")
}

// TestIKSLanePartsShortenTheWallTime guards the point of the split mode: run side by side, the parts take no longer
// than their longest estimate, which must be clearly below the whole lane's.
func TestIKSLanePartsShortenTheWallTime(t *testing.T) {
	g := NewWithT(t)
	var longest time.Duration
	for _, part := range IKSLaneParts() {
		longest = max(longest, part.Estimate())
	}
	whole := StepsEstimate(IKSLaneSteps())
	g.Expect(longest).To(BeNumerically("<=", whole*3/4), "the longest part (%s) against the whole lane (%s)", longest, whole)
}

// TestIKSLaneTableReturnsCopies guards the table against a caller that changes what it got: the next call must return
// the table as declared.
func TestIKSLaneTableReturnsCopies(t *testing.T) {
	g := NewWithT(t)
	steps := IKSLaneSteps()
	steps[0] = StepDelete
	parts := IKSLaneParts()
	parts[0].Steps[1] = StepMove
	parts[0].Timeout = time.Minute
	g.Expect(IKSLaneSteps()[0]).To(Equal(StepCreate))
	g.Expect(IKSLaneParts()[0].Steps[1]).To(Equal(StepHATopology))
	g.Expect(ValidateLaneParts(IKSLaneSteps(), iksLaneTimeout, IKSLaneParts())).To(Succeed())
}

// TestIKSLanePartsFitTheNameContract checks every part's cluster name with the longest prefix in use and with the
// default prefix: within IBM's 32 characters, distinct, and recognisable as the part's.
func TestIKSLanePartsFitTheNameContract(t *testing.T) {
	g := NewWithT(t)
	seen := map[string]bool{}
	for _, part := range IKSLaneParts() {
		for _, prefix := range []string{harnessNamePrefix, DefaultNamePrefix} {
			name, err := LanePartClusterName(prefix, "x7k", part)
			g.Expect(err).NotTo(HaveOccurred(), "part %s with prefix %s", part.Name, prefix)
			g.Expect(len(name)).To(BeNumerically("<=", MaxClusterNameLength), name)
			g.Expect(name).To(HaveSuffix("-iks-"+part.ClusterNameCode), name)
			g.Expect(seen[name]).To(BeFalse(), "the cluster name %s is not unique to part %s", name, part.Name)
			seen[name] = true
		}
		whole, err := ClusterName(harnessNamePrefix, "x7k", LaneIKS)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(seen[whole]).To(BeFalse(), "a part's cluster name must differ from the whole lane's")
	}
}

func TestLanePartClusterName(t *testing.T) {
	core := IKSLaneParts()[0]
	testCases := []struct {
		name    string
		prefix  string
		runID   string
		code    string
		want    string
		wantErr string
	}{
		{name: "default prefix", prefix: DefaultNamePrefix, runID: "k3x9q2", code: "cor", want: "capibm-e2e-k3x9q2-iks-cor"},
		{name: "the harness prefix uses all 32 characters", prefix: harnessNamePrefix, runID: "x7k", code: "upg",
			want: "managed-cluster-capi-x7k-iks-upg"},
		{name: "a run prefix over 24 characters", prefix: harnessNamePrefix, runID: "x7k9", code: "cor",
			wantErr: "shorten E2E_NAME_PREFIX or E2E_RUN_ID by 1 characters"},
		{name: "an invalid prefix", prefix: "c", runID: "x7k", code: "cor", wantErr: "E2E_NAME_PREFIX"},
		{name: "an invalid run ID", prefix: DefaultNamePrefix, runID: "X7K", code: "cor", wantErr: "E2E_RUN_ID"},
		{name: "a code that is too long", prefix: DefaultNamePrefix, runID: "x7k", code: "core",
			wantErr: "1 to 3 lowercase letters or digits"},
		{name: "an empty code", prefix: DefaultNamePrefix, runID: "x7k", code: "", wantErr: "1 to 3 lowercase letters"},
		{name: "a code with a hyphen", prefix: DefaultNamePrefix, runID: "x7k", code: "c-r", wantErr: "1 to 3 lowercase"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			part := core
			part.ClusterNameCode = tc.code
			got, err := LanePartClusterName(tc.prefix, tc.runID, part)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestParseLanePart(t *testing.T) {
	testCases := []struct {
		name    string
		value   string
		want    LanePartName
		wantNil bool
		wantErr bool
	}{
		{name: "unset runs the whole lanes", value: "", wantNil: true},
		{name: "core", value: "core", want: PartCore},
		{name: "upgrade", value: "upgrade", want: PartUpgrade},
		{name: "pools", value: "pools", want: PartPools},
		{name: "rollout", value: "rollout", want: PartRollout},
		// The move runs at the end of the pools part, after the rollout.after recycle, which is what it must prove a
		// re-adoption on (laneStepRules); there is no move part.
		{name: "move is not a part", value: "move", wantErr: true},
		{name: "upper case is refused", value: "Core", wantErr: true},
		{name: "white space is refused", value: "core ", wantErr: true},
		{name: "a lane is not a part", value: "roks", wantErr: true},
		{name: "a step is not a part", value: "scale-down", wantErr: true},
		{name: "all is not a part", value: "all", wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ParseLanePart(tc.value)
			switch {
			case tc.wantErr:
				g.Expect(err).To(MatchError(And(ContainSubstring(LanePartVariable), ContainSubstring(
					"use one of core, rollout, pools, upgrade (each"), ContainSubstring("leave it unset to run the whole lanes"))))
			case tc.wantNil:
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got).To(BeNil())
			default:
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got).NotTo(BeNil())
				g.Expect(got.Name).To(Equal(tc.want))
				g.Expect(got.Label()).To(Equal("lane-part-" + tc.value))
			}
		})
	}
}

// partNamed returns the real part called name, failing the test when IKSLaneParts has none.
//
// Parameters:
//   - t is the test.
//   - name is the part's name.
func partNamed(t *testing.T, name LanePartName) *LanePart {
	t.Helper()
	for _, part := range IKSLaneParts() {
		if part.Name == name {
			return &part
		}
	}
	t.Fatalf("IKSLaneParts has no part %s", name)
	return nil
}

// TestDecideLanePart covers every way a run can select a part, or not, against every kind of container, in particular
// the selections that would let a run pass with nothing tested: a part asked for on a flavor that cannot run it, and a
// part asked for whose specs the run's label filter leaves out (the other parts' containers would only skip).
func TestDecideLanePart(t *testing.T) {
	core, upgrade := partNamed(t, PartCore), partNamed(t, PartUpgrade)
	iksLane := LanePartContainer{Name: "IKS", Flavor: "managed-iks", HasParts: true}
	roksLane := LanePartContainer{Name: "ROKS", Flavor: "managed-roks-single-zone"}
	caLane := LanePartContainer{Name: "managed-iks-ca", Flavor: "managed-iks-single-zone"}
	corePart := LanePartContainer{Name: "managed-iks-core", Flavor: "managed-iks", Part: core}
	upgradePart := LanePartContainer{Name: "managed-iks-upgrade", Flavor: "managed-iks", Part: upgrade}
	testCases := []struct {
		name      string
		run       LanePartRun
		container LanePartContainer
		wantRun   bool
		wantSkip  string
		wantErr   []string
	}{
		{name: "no part: the whole IKS lane runs", run: LanePartRun{Flavor: "managed-iks"}, container: iksLane,
			wantRun: true},
		{name: "no part: the ROKS lane runs", run: LanePartRun{Flavor: "managed-roks-single-zone"}, container: roksLane,
			wantRun: true},
		{name: "no part: a whole lane of another flavor skips", run: LanePartRun{Flavor: "managed-roks-single-zone"},
			container: iksLane,
			wantSkip:  `the IKS lane runs only with -e2e.flavor=managed-iks (E2E_FLAVOR); this run uses "managed-roks-single-zone"`},
		{name: "no part: a part container fails rather than pass having tested nothing",
			run: LanePartRun{Flavor: "managed-iks"}, container: corePart,
			wantErr: []string{"runs only with E2E_MANAGED_LANE_PART=core, which is unset", `label filter "lane-part-core"`}},
		{name: "no part: a part container on another flavor skips, nothing asked for it",
			run: LanePartRun{Flavor: "managed-iks-single-zone"}, container: corePart,
			wantSkip: `the IKS lane part core runs only with E2E_MANAGED_LANE_PART=core and -e2e.flavor=managed-iks ` +
				`(E2E_FLAVOR); this run uses "managed-iks-single-zone"`},
		{name: "no part: a part container without a flavor skips (the suite's non-managed runs)",
			run: LanePartRun{}, container: corePart,
			wantSkip: `the IKS lane part core runs only with E2E_MANAGED_LANE_PART=core and -e2e.flavor=managed-iks ` +
				`(E2E_FLAVOR); this run uses ""`},
		{name: "a part: the whole IKS lane fails, the run selects both",
			run:       LanePartRun{Flavor: "managed-iks", Selected: upgrade, SelectedInRun: true},
			container: iksLane,
			wantErr: []string{"E2E_MANAGED_LANE_PART=upgrade selects one part of the IKS lane",
				"selects the whole IKS lane too", `label filter "lane-part-upgrade"`}},
		{name: "a part: the ROKS lane on its flavor fails, it has none",
			run:       LanePartRun{Flavor: "managed-roks-single-zone", Selected: upgrade},
			container: roksLane, wantErr: []string{"the ROKS lane has no parts", "-e2e.flavor=managed-iks"}},
		{name: "a part: a whole lane of another flavor skips, the part's own containers decide",
			run:       LanePartRun{Flavor: "managed-iks", Selected: upgrade, SelectedInRun: true},
			container: caLane,
			wantSkip:  `the managed-iks-ca lane runs only with -e2e.flavor=managed-iks-single-zone (E2E_FLAVOR); this run uses "managed-iks"`},
		{name: "a part: its container runs",
			run:       LanePartRun{Flavor: "managed-iks", Selected: upgrade, SelectedInRun: true},
			container: upgradePart, wantRun: true},
		{name: "a part: another part's container skips while the run selects the part's specs",
			run:       LanePartRun{Flavor: "managed-iks", Selected: upgrade, SelectedInRun: true, LabelFilter: "lane-part"},
			container: corePart, wantSkip: "E2E_MANAGED_LANE_PART=upgrade runs the IKS lane part upgrade only"},
		{name: "a part whose specs the label filter leaves out: another part's container fails instead of skipping",
			run: LanePartRun{Flavor: "managed-iks", Selected: core, SelectedInRun: false,
				LabelFilter: "lane-part-upgrade"},
			container: upgradePart,
			wantErr: []string{"E2E_MANAGED_LANE_PART=core selects the IKS lane part core",
				`label filter "lane-part-upgrade" leaves its specs out`, `use the label filter "lane-part-core"`,
				"set E2E_MANAGED_LANE_PART=upgrade"}},
		{name: "a part on another flavor: its container fails instead of skipping",
			run:       LanePartRun{Flavor: "managed-iks-single-zone", Selected: upgrade, SelectedInRun: true},
			container: upgradePart,
			wantErr: []string{"E2E_MANAGED_LANE_PART=upgrade selects a part of the IKS lane",
				"runs only with -e2e.flavor=managed-iks (E2E_FLAVOR)", `this run uses "managed-iks-single-zone"`}},
		{name: "a part on another flavor: another part's container fails too",
			run:       LanePartRun{Flavor: "managed-roks-single-zone", Selected: upgrade, SelectedInRun: true},
			container: corePart,
			wantErr:   []string{"runs only with -e2e.flavor=managed-iks (E2E_FLAVOR)", `this run uses "managed-roks-single-zone"`}},
		{name: "a part without a flavor: its container fails (the default -e2e.flavor is empty)",
			run:       LanePartRun{Selected: upgrade, SelectedInRun: true},
			container: upgradePart,
			wantErr:   []string{"runs only with -e2e.flavor=managed-iks (E2E_FLAVOR)", `this run uses ""`}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := DecideLanePart(tc.run, tc.container)
			if len(tc.wantErr) > 0 {
				for _, want := range tc.wantErr {
					g.Expect(err).To(MatchError(ContainSubstring(want)))
				}
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Run).To(Equal(tc.wantRun))
			g.Expect(got.SkipReason).To(Equal(tc.wantSkip))
		})
	}
}

// TestCheckLanePartRan covers the backstop of the selection rules: a run that asks for a part fails unless at least
// one of the part's specs ran, whatever kept them from running (a focus, a skip, a label filter, a flavor).
func TestCheckLanePartRan(t *testing.T) {
	upgrade := partNamed(t, PartUpgrade)
	partSpec := func(part LanePartName, ran bool) LanePartSpecResult {
		return LanePartSpecResult{Labels: []string{"managed", LanePartLabel, LanePartLabel + "-" + string(part)}, Ran: ran}
	}
	wholeLaneSpec := LanePartSpecResult{Labels: []string{"managed", "iks"}, Ran: true}
	testCases := []struct {
		name     string
		selected *LanePart
		specs    []LanePartSpecResult
		wantErr  []string
	}{
		{name: "no part asked for: nothing to check", specs: []LanePartSpecResult{wholeLaneSpec}},
		{name: "no part asked for and no spec at all", specs: nil},
		{name: "the part ran", selected: upgrade,
			specs: []LanePartSpecResult{partSpec(PartCore, false), partSpec(PartUpgrade, true), partSpec(PartUpgrade, true)}},
		{name: "the part ran in part: the first spec failed and skipped the rest", selected: upgrade,
			specs: []LanePartSpecResult{partSpec(PartUpgrade, true), partSpec(PartUpgrade, false)}},
		{name: "only the other parts' specs were selected, and they skipped", selected: upgrade,
			specs: []LanePartSpecResult{partSpec(PartCore, false), partSpec(PartPools, false), wholeLaneSpec},
			wantErr: []string{"E2E_MANAGED_LANE_PART=upgrade asks for the IKS lane part upgrade, but none of its specs ran",
				`label lane-part-upgrade`, `--label-filter='lane-part-upgrade'`, "-e2e.flavor=managed-iks"}},
		{name: "the part's specs were all skipped", selected: upgrade,
			specs:   []LanePartSpecResult{partSpec(PartUpgrade, false), partSpec(PartUpgrade, false)},
			wantErr: []string{"none of its specs ran"}},
		{name: "no spec at all was selected", selected: upgrade, wantErr: []string{"none of its specs ran"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			err := CheckLanePartRan(tc.selected, tc.specs)
			if len(tc.wantErr) == 0 {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			for _, want := range tc.wantErr {
				g.Expect(err).To(MatchError(ContainSubstring(want)))
			}
		})
	}
}

func TestValidateLanePartSharing(t *testing.T) {
	part := IKSLaneParts()[0]
	testCases := []struct {
		name    string
		janitor bool
		scope   LeftoverScope
		wantErr []string
	}{
		{name: "no janitor and the cluster scope", scope: LeftoverScopeCluster},
		{name: "the janitor on", janitor: true, scope: LeftoverScopeCluster,
			wantErr: []string{"E2E_MANAGED_JANITOR=false (the janitor would delete the other parts' clusters)"}},
		{name: "the account scope", scope: LeftoverScopeAccount,
			wantErr: []string{"E2E_MANAGED_LEFTOVER_SCOPE=cluster (the account scope would count"}},
		{name: "the lane scope", scope: LeftoverScopeLane,
			wantErr: []string{"E2E_MANAGED_LEFTOVER_SCOPE=cluster (the lane scope would count"}},
		{name: "both, as the configuration's defaults give them", janitor: true, scope: LeftoverScopeAccount,
			wantErr: []string{"E2E_MANAGED_LANE_PART=core runs one part of the IKS lane", "E2E_MANAGED_JANITOR=false",
				" and E2E_MANAGED_LEFTOVER_SCOPE=cluster"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			err := ValidateLanePartSharing(part, tc.janitor, tc.scope)
			if len(tc.wantErr) == 0 {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			for _, want := range tc.wantErr {
				g.Expect(err).To(MatchError(ContainSubstring(want)))
			}
		})
	}
}

func TestValidateLaneSteps(t *testing.T) {
	testCases := []struct {
		name           string
		steps          []LaneStep
		workersPerZone int32
		allowPartOnly  bool
		wantErr        string
	}{
		{name: "the whole lane", steps: IKSLaneSteps(), workersPerZone: 2},
		{name: "create and delete only", steps: []LaneStep{StepCreate, StepDelete}, workersPerZone: 1},
		{name: "the upgrade on a cluster of 1 worker per zone with the probe started by a part",
			steps:          []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepUpgrade, StepDelete},
			workersPerZone: 1, allowPartOnly: true},
		{name: "3 workers per zone", steps: []LaneStep{StepCreate, StepDelete}, workersPerZone: 3,
			wantErr: "1 or 2 workers per zone, not 3"},
		{name: "no create first", steps: []LaneStep{StepContract, StepDelete}, workersPerZone: 2,
			wantErr: "must start with create and end with delete"},
		{name: "no delete last", steps: []LaneStep{StepCreate, StepDelete, StepContract}, workersPerZone: 2,
			wantErr: "must start with create and end with delete"},
		{name: "an unknown step", steps: []LaneStep{StepCreate, "resize", StepDelete}, workersPerZone: 2,
			wantErr: `step 2, "resize", is not a step of the IKS lane`},
		{name: "a step twice", steps: []LaneStep{StepCreate, StepContract, StepContract, StepDelete}, workersPerZone: 2,
			wantErr: "step contract runs twice"},
		{name: "the upgrade without the added pool",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepUpgrade, StepDelete},
			workersPerZone: 2, wantErr: "step upgrade needs the extra pool (add-pool) from an earlier step"},
		{name: "the upgrade without the spread probe",
			steps:          []LaneStep{StepCreate, StepAddPool, StepUpgrade, StepDelete},
			workersPerZone: 1, wantErr: "step upgrade needs the PodDisruptionBudget spread probe"},
		// The spread probe, which the upgrade needs, already refuses 2 workers per zone; the upgrade's own rule says the
		// same for any later way to start the probe.
		{name: "the upgrade part's steps on 2 workers per zone",
			steps:          []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepUpgrade, StepDelete},
			workersPerZone: 2, allowPartOnly: true,
			wantErr: "step spread-probe needs the initial pool at 1 workers per zone, but it has 2 there"},
		{name: "the HA topology after the scale-down",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepHATopology, StepDelete},
			workersPerZone: 2, wantErr: "step ha-topology needs the initial pool at 2 workers per zone, but it has 1"},
		{name: "the scale-down on 1 worker per zone",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepDelete},
			workersPerZone: 1, wantErr: "step scale-down needs the initial pool at 2 workers per zone, but it has 1"},
		{name: "the rollout.after recycle after the initial pool's deletion",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepDeleteInitialPool, StepRolloutAfter, StepDelete},
			workersPerZone: 2, wantErr: "step rollout-after needs the initial pool"},
		{name: "a part's own step in the whole lane",
			steps:          []LaneStep{StepCreate, StepSpreadProbe, StepDelete},
			workersPerZone: 2, wantErr: "step spread-probe runs only in a part"},
		{name: "a step after the deletion", steps: []LaneStep{StepCreate, StepDelete, StepDelete}, workersPerZone: 2,
			wantErr: "step delete runs twice"},
		// The spread probe waits for both pools at 1 worker per zone (startSpreadProbe, iksRollingPools): before the
		// pool add it would wait for the Nodes of a pool that does not exist yet, and on an initial pool of 2 per zone
		// for 3 Nodes where there are 6, and either would fail only on IBM Cloud, after the wait.
		{name: "the spread probe before the pool add",
			steps:          []LaneStep{StepCreate, StepSpreadProbe, StepAddPool, StepUpgrade, StepDelete},
			workersPerZone: 1, allowPartOnly: true,
			wantErr: "step spread-probe needs the extra pool (add-pool) from an earlier step"},
		{name: "the spread probe without any pool add",
			steps:          []LaneStep{StepCreate, StepSpreadProbe, StepHATopology, StepDelete},
			workersPerZone: 2, allowPartOnly: true,
			wantErr: "step spread-probe needs the extra pool (add-pool) from an earlier step"},
		{name: "the spread probe on an initial pool of 2 workers per zone",
			steps:          []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepDelete},
			workersPerZone: 2, allowPartOnly: true,
			wantErr: "step spread-probe needs the initial pool at 1 workers per zone, but it has 2 there"},
		// The move must prove the re-adoption of a pool created after the cluster whose spec.rollout.after is fulfilled,
		// as it does in the whole lane, so it needs the rollout.after recycle before it.
		{name: "the pool changes with the move at their end",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepRolloutAfter, StepDeleteInitialPool, StepMove, StepDelete},
			workersPerZone: 2},
		// The rollout steps recycle the initial pool while it has 2 workers per zone and is the only pool: each zone keeps
		// a second worker for IBM's ALB replica while one is drained, and the 6 workers make two surge cycles.
		{name: "the rollout part",
			steps:          []LaneStep{StepCreate, StepRolloutSurge, StepRolloutInPlace, StepRolloutInPlaceTwo, StepDelete},
			workersPerZone: 2},
		{name: "the surge recycle on 1 worker per zone",
			steps: []LaneStep{StepCreate, StepRolloutSurge, StepDelete}, workersPerZone: 1,
			wantErr: "step rollout-surge needs the initial pool at 2 workers per zone, but it has 1 there"},
		{name: "the in-place recycle after the scale-down",
			steps: []LaneStep{StepCreate, StepScaleDown, StepRolloutInPlace, StepDelete}, workersPerZone: 2,
			wantErr: "step rollout-in-place needs the initial pool at 2 workers per zone, but it has 1 there"},
		{name: "the in-place batch step after the initial pool's deletion",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepDeleteInitialPool, StepRolloutInPlaceTwo, StepDelete},
			workersPerZone: 2, wantErr: "step rollout-in-place-two needs the initial pool"},
		{name: "the move on a fresh cluster",
			steps:          []LaneStep{StepCreate, StepMove, StepDelete},
			workersPerZone: 1, wantErr: "step move needs the extra pool (add-pool) from an earlier step"},
		{name: "the move before the rollout.after recycle",
			steps:          []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepMove, StepRolloutAfter, StepDeleteInitialPool, StepDelete},
			workersPerZone: 2, wantErr: "step move needs the extra pool's fulfilled spec.rollout.after (rollout-after)"},
		// The Manual pool's hold checks the workers that the upgrade step recorded before it raised spec.version
		// (managedLane.manualPoolBefore), so it needs the upgrade before it.
		{name: "the upgrade part with the Manual pool's hold after the upgrade",
			steps:          []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepUpgrade, StepManualHold, StepDelete},
			workersPerZone: 1, allowPartOnly: true},
		{name: "the Manual pool's hold without the upgrade",
			steps:          []LaneStep{StepCreate, StepAddPool, StepManualHold, StepDelete},
			workersPerZone: 1,
			wantErr: "step manual-hold needs the control plane minor upgrade with the Manual extra pool's workers recorded " +
				"(upgrade) from an earlier step"},
		{name: "the Manual pool's hold before the upgrade",
			steps:          []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepManualHold, StepUpgrade, StepDelete},
			workersPerZone: 1, allowPartOnly: true,
			wantErr: "step manual-hold needs the control plane minor upgrade with the Manual extra pool's workers recorded"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			err := ValidateLaneSteps("the test lane", tc.steps, tc.workersPerZone, tc.allowPartOnly)
			if tc.wantErr == "" {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			g.Expect(err).To(MatchError(And(HavePrefix("the test lane: "), ContainSubstring(tc.wantErr))))
		})
	}
}

func TestValidateLanePartsRefuses(t *testing.T) {
	// edit returns the real parts with one change made by change.
	edit := func(change func(parts []LanePart) []LanePart) []LanePart {
		return change(IKSLaneParts())
	}
	byName := func(parts []LanePart, name LanePartName) *LanePart {
		i := slices.IndexFunc(parts, func(p LanePart) bool { return p.Name == name })
		if i < 0 {
			t.Fatalf("no part %s", name)
		}
		return &parts[i]
	}
	testCases := []struct {
		name        string
		lane        []LaneStep
		laneTimeout time.Duration
		parts       []LanePart
		wantErr     string
	}{
		{
			name: "a step of the lane in no part",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartCore).Steps = []LaneStep{StepCreate, StepContract, StepDelete}
				return parts
			}),
			wantErr: "step ha-topology of the IKS lane belongs to no part",
		},
		{
			name: "a long step in two parts",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartPools).Steps = []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepUpgrade,
					StepRolloutAfter, StepDeleteInitialPool, StepMove, StepDelete}
				return parts
			}),
			wantErr: "step upgrade belongs to the IKS lane parts pools and upgrade",
		},
		{
			name: "a move part of its own, on a fresh cluster",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartPools).Steps = []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepRolloutAfter,
					StepDeleteInitialPool, StepDelete}
				return append(parts, LanePart{Name: "move", ClusterNameCode: "mov", WorkersPerZone: 1,
					Timeout: 2 * time.Hour, Steps: []LaneStep{StepCreate, StepMove, StepDelete}})
			}),
			wantErr: "the IKS lane part move: step move needs the extra pool (add-pool) from an earlier step",
		},
		{
			name: "a part that runs the lane's steps out of their order",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartCore).Steps = []LaneStep{StepCreate, StepContract, StepHATopology, StepDelete}
				return parts
			}),
			wantErr: "the IKS lane part core: step ha-topology runs before a step that the whole lane runs before it",
		},
		{
			name: "a part that cannot run on its own",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).Steps = []LaneStep{StepCreate, StepAddPool, StepUpgrade, StepDelete}
				return parts
			}),
			wantErr: "the IKS lane part upgrade: step upgrade needs the PodDisruptionBudget spread probe",
		},
		{
			name: "the Manual pool's hold in a part without the upgrade",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).Steps = []LaneStep{StepCreate, StepAddPool, StepSpreadProbe, StepUpgrade,
					StepDelete}
				byName(parts, PartPools).Steps = []LaneStep{StepCreate, StepScaleDown, StepAddPool, StepManualHold,
					StepRolloutAfter, StepDeleteInitialPool, StepMove, StepDelete}
				return parts
			}),
			wantErr: "the IKS lane part pools: step manual-hold needs the control plane minor upgrade with the Manual extra " +
				"pool's workers recorded (upgrade) from an earlier step",
		},
		{
			name: "a repeated name",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).Name = PartCore
				return parts
			}),
			wantErr: `unique non-empty names; "core" is empty or repeated`,
		},
		{
			name: "a repeated cluster name code",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).ClusterNameCode = "cor"
				return parts
			}),
			wantErr: `the IKS lane part upgrade: cluster name code "cor" is the code of part core too`,
		},
		{
			name: "a cluster name code that does not fit",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).ClusterNameCode = "upgr"
				return parts
			}),
			wantErr: `cluster name code "upgr" must be 1 to 3 lowercase letters or digits`,
		},
		{
			name: "a part's timeout beyond the janitor's minimum age",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartUpgrade).Timeout = 5*time.Hour + 30*time.Minute
				return parts
			}),
			wantErr: "the IKS lane part upgrade: the hard timeout 5h30m0s exceeds the janitor's minimum age 5h10m0s",
		},
		{
			name: "a part's timeout that leaves no slack",
			parts: edit(func(parts []LanePart) []LanePart {
				byName(parts, PartPools).Timeout = 2*time.Hour + 10*time.Minute
				return parts
			}),
			wantErr: "the IKS lane part pools: the hard timeout 2h10m0s leaves less than 30m0s beyond the steps' estimate " +
				"of 1h42m0s",
		},
		{
			name:        "the whole lane's timeout that leaves no slack",
			laneTimeout: 3 * time.Hour,
			parts:       IKSLaneParts(),
			wantErr:     "the IKS lane: the hard timeout 3h0m0s leaves less than 30m0s",
		},
		{
			name:    "a whole lane that cannot run",
			lane:    []LaneStep{StepCreate, StepUpgrade, StepDelete},
			parts:   IKSLaneParts(),
			wantErr: "the IKS lane: step upgrade needs",
		},
		{
			name:    "a part's step that the whole lane does not have",
			lane:    slices.DeleteFunc(IKSLaneSteps(), func(step LaneStep) bool { return step == StepMove }),
			parts:   IKSLaneParts(),
			wantErr: "the IKS lane part pools: step move is not a step of the whole lane",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			lane, laneTimeout := tc.lane, tc.laneTimeout
			if lane == nil {
				lane = IKSLaneSteps()
			}
			if laneTimeout == 0 {
				laneTimeout = iksLaneTimeout
			}
			err := ValidateLaneParts(lane, laneTimeout, tc.parts)
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
		})
	}
}

func TestLanePartWorkerMachineCount(t *testing.T) {
	g := NewWithT(t)
	counts := map[LanePartName]int64{}
	for _, part := range IKSLaneParts() {
		counts[part.Name] = LanePartWorkerMachineCount(part)
	}
	// The core, rollout and pools parts start from IBM's HA topology (the HA check, the rolling update recycles and the
	// scale-down need it), the upgrade part from 1 worker per zone, which the upgrade needs.
	g.Expect(counts).To(Equal(map[LanePartName]int64{PartCore: 6, PartRollout: 6, PartPools: 6, PartUpgrade: 3}))
}

func TestLanePartHasStepAndNames(t *testing.T) {
	g := NewWithT(t)
	g.Expect(IKSLanePartNames()).To(Equal([]string{"core", "rollout", "pools", "upgrade"}))
	// The rolling update strategies have a part of their own, on a cluster whose only pool they recycle, and no other part
	// runs one of their steps.
	rollout := partNamed(t, PartRollout)
	g.Expect(rollout.Steps).To(Equal([]LaneStep{StepCreate, StepRolloutSurge, StepRolloutInPlace, StepRolloutInPlaceTwo, StepDelete}))
	g.Expect(rollout.WorkersPerZone).To(Equal(int32(2)))
	for _, name := range []LanePartName{PartCore, PartPools, PartUpgrade} {
		for _, step := range []LaneStep{StepRolloutSurge, StepRolloutInPlace, StepRolloutInPlaceTwo} {
			g.Expect(partNamed(t, name).HasStep(step)).To(BeFalse(), "part %s runs %s", name, step)
		}
	}
	// The move runs where the whole lane runs it: after the rollout.after recycle and the initial pool's deletion, on
	// the pool created after the cluster.
	pools := partNamed(t, PartPools)
	g.Expect(pools.HasStep(StepMove)).To(BeTrue())
	g.Expect(pools.Steps[len(pools.Steps)-2:]).To(Equal([]LaneStep{StepMove, StepDelete}))
	g.Expect(partNamed(t, PartCore).HasStep(StepMove)).To(BeFalse())
	g.Expect(partNamed(t, PartUpgrade).HasStep(StepMove)).To(BeFalse())
	parts := IKSLaneParts()
	for _, part := range parts {
		g.Expect(part.Label()).To(HavePrefix(LanePartLabel+"-"), part.Name)
		g.Expect(strings.Contains(part.Label(), " ")).To(BeFalse(), "a ginkgo label has no white space")
	}
}
