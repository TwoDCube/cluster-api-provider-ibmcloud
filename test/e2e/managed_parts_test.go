//go:build e2e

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

package e2e

import (
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/onsi/ginkgo/v2/types"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/test/e2e/managedtools"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The opt-in split mode of the IKS lane, for a fast local feedback loop. The IKS lane (managed_test.go) runs its fourteen
// specs on one cluster, one after the other, for about 4 h. E2E_MANAGED_LANE_PART=<part> instead runs one of its
// independent parts (managedtools.IKSLaneParts: core, rollout, pools, upgrade), each an Ordered container of its own that
// creates its own cluster, runs only its specs and deletes the cluster, so that several suite processes, each with its
// own kind management cluster, can run the parts side by side: the wall time is then that of the longest part (the
// rolling update strategies on their own HA pool, about 2 h 15 m).
//
// The parts are their own Describe, "Managed IKS lane parts", labelled "managed" and "lane-part", each part
// "lane-part-<part>"; they carry neither "iks" nor "roks". So neither the focus of the managed CI jobs ("Managed
// Kubernetes", hack/scripts/ci/ci-e2e.sh) nor a label filter for a whole lane selects a part, and the default stays
// the single ordered IKS lane. Select a part with its label filter (or "lane-part") and the variable; every other
// selection fails instead of passing with nothing tested: each container decides in its BeforeAll
// (managedtools.DecideLanePart), and what no container can see, such as a focus that leaves the part out, fails after
// the run (the ReportAfterSuite below, managedtools.CheckLanePartRan). A part runs only next to the sharing switches
// E2E_MANAGED_JANITOR=false and E2E_MANAGED_LEFTOVER_SCOPE=cluster, so that it neither deletes nor counts the other
// parts' clusters, and puts its cluster into the existing VPC and subnets the usual variables name, which the parts
// may share.
var _ = Describe("Managed IKS lane parts", lanePartsLabels, func() {
	for _, part := range managedtools.IKSLaneParts() {
		Context(fmt.Sprintf("IKS lane part %s on the managed-iks flavor", part.Name), Ordered, Label(part.Label()), func() {
			input := iksLaneInput("managed-iks-"+string(part.Name), managedtools.LanePartWorkerMachineCount(part), part.Timeout)
			input.Intervals = "managed-iks"
			input.Part = &part
			lane := &managedLane{input: input}
			BeforeAll(lane.setUp)
			registerIKSLaneSpecs(lane, part.Steps, part.WorkersPerZone)
		})
	}
})

// The backstop of the selection rules: a run that asks for a part fails unless at least one of the part's specs ran.
// The part's containers fail the selections they can see (DecideLanePart), but a focus or skip regular expression
// that leaves the part's specs out, for example, reaches no BeforeAll at all, and the run would pass with nothing
// tested. A ReportAfterSuite runs once, on the first process, with every process's specs, and it also runs when no
// spec was selected and in a dry run (whose selected specs count as run), so the harness's dry-run listing fails on
// such a selection too.
var _ = ReportAfterSuite("the IKS lane part that E2E_MANAGED_LANE_PART selects ran", func(report Report) {
	selected, err := managedtools.ParseLanePart(lanePartValue())
	Expect(err).NotTo(HaveOccurred())
	specs := make([]managedtools.LanePartSpecResult, 0, len(report.SpecReports))
	for _, spec := range report.SpecReports {
		if spec.LeafNodeType != types.NodeTypeIt {
			continue
		}
		specs = append(specs, managedtools.LanePartSpecResult{
			Labels: spec.Labels(),
			Ran:    !spec.State.Is(types.SpecStateSkipped | types.SpecStatePending),
		})
	}
	Expect(managedtools.CheckLanePartRan(selected, specs)).To(Succeed())
})

// lanePartsLabels are the labels of the parts' Describe, which every part's specs carry; each part's Context adds the
// part's own label (managedtools.LanePart.Label).
var lanePartsLabels = Label("managed", managedtools.LanePartLabel)

// lanePartLabels returns every label of a part's specs, the Describe's and the part's own, so that selectPart can
// match them against the run's label filter as Ginkgo does.
//
// Parameters:
//   - part is the part whose specs' labels are wanted.
func lanePartLabels(part managedtools.LanePart) Labels {
	return append(slices.Clone(lanePartsLabels), part.Label())
}

// lanePartValue returns the value of E2E_MANAGED_LANE_PART. A ReportAfterSuite also runs when no spec ran, and then
// the SynchronizedBeforeSuite loaded no e2e config; the config takes the variable from the environment only
// ("${E2E_MANAGED_LANE_PART:-}"), so the environment is the same source then.
func lanePartValue() string {
	if e2eConfig != nil {
		return e2eConfig.GetVariableOrEmpty(managedtools.LanePartVariable)
	}
	return os.Getenv(managedtools.LanePartVariable)
}

// iksLaneInput returns the input of the whole IKS lane or of one of its parts: the managed-iks flavor with its three
// zones and subnets, the controller's identity on both management clusters (the move target's is used only by a lane
// with the move step), and the variables every IKS step may read.
//
// Parameters:
//   - specName prefixes the namespace: "managed-iks" for the whole lane, "managed-iks-<part>" for a part.
//   - workers is the initial pool's size, passed to clusterctl as --worker-machine-count.
//   - timeout is the hard timeout.
func iksLaneInput(specName string, workers int64, timeout time.Duration) managedLaneInput {
	return managedLaneInput{
		SpecName:           specName,
		Lane:               managedtools.LaneIKS,
		Flavor:             iksFlavor,
		WorkerMachineCount: workers,
		Timeout:            timeout,
		Identity:           ControllerIdentityFixture{},
		MoveTargetIdentity: ControllerIdentityFixture{},
		RequiredVariables: []string{varRegion, varResourceGroupID, varVPCName,
			"IBMCLOUD_ZONE_1", "IBMCLOUD_ZONE_2", "IBMCLOUD_ZONE_3",
			"IBMCLOUD_SUBNET_NAME_1", "IBMCLOUD_SUBNET_NAME_2", "IBMCLOUD_SUBNET_NAME_3",
			varIKSVersion, varIKSUpgradeTo, varProbeImage},
	}
}

// iksLaneSpec is how the IKS lane and each of its parts register one managedtools.LaneStep as a spec.
type iksLaneSpec struct {
	// text returns the spec's text. workersPerZone is the initial pool's size per zone at create; only the create's
	// text depends on it.
	text func(workersPerZone int32) string
	// run is the spec's body, on the lane that registered it.
	run func(l *managedLane, specCtx SpecContext)
}

// fixedText returns a spec text that does not depend on the initial pool's size.
//
// Parameters:
//   - text is the spec's text.
func fixedText(text string) func(int32) string {
	return func(int32) string { return text }
}

// iksLaneSpecs are the specs of the IKS lane's steps. The whole lane registers them in managedtools.IKSLaneSteps
// order, with 2 workers per zone, and gets exactly the specs, texts and order it has always had; a part registers its
// own steps. A step without an entry here panics while the suite builds its spec tree (registerIKSLaneSpecs).
var iksLaneSpecs = map[managedtools.LaneStep]iksLaneSpec{
	managedtools.StepCreate: {
		text: func(workersPerZone int32) string {
			workers := "workers"
			if workersPerZone == 1 {
				workers = "worker"
			}
			return fmt.Sprintf("creates an IKS cluster with %d zones x %d %s from the managed-iks flavor", iksZones,
				workersPerZone, workers)
		},
		run: (*managedLane).create,
	},
	managedtools.StepHATopology: {
		text: fixedText("has IBM's HA topology: three zones, two workers per zone, six provider IDs"),
		run:  (*managedLane).expectHATopology,
	},
	managedtools.StepContract: {
		text: fixedText("fulfils the CAPI control plane and MachinePool contracts"),
		run:  (*managedLane).expectContract,
	},
	managedtools.StepScaleDown: {
		text: fixedText("scales the initial pool down to 1 worker per zone, evicting the pods of exactly the removed " +
			"workers through the Eviction API without a PodDisruptionBudget violation"),
		run: (*managedLane).scaleDownInitialPool,
	},
	managedtools.StepAddPool: {
		text: fixedText("adds a worker pool"),
		run:  (*managedLane).addPool,
	},
	managedtools.StepSpreadProbe: {
		text: fixedText("starts the PodDisruptionBudget spread probe on the workers of both pools"),
		run:  (*managedLane).startSpreadProbe,
	},
	managedtools.StepUpgrade: {
		text: fixedText("upgrades the control plane by one minor and the workers of the Automatic pool follow, each drained " +
			"through the Eviction API without a PodDisruptionBudget violation"),
		run: (*managedLane).upgrade,
	},
	managedtools.StepManualHold: {
		text: fixedText("keeps every worker of the Manual pool on its minor after the control plane minor upgrade and reports " +
			"MinorUpdateAvailable"),
		run: (*managedLane).expectManualPoolHeld,
	},
	managedtools.StepRolloutAfter: {
		text: fixedText("holds a worker replacement while a PodDisruptionBudget blocks the drain, then recycles every " +
			"worker of the Manual pool after rollout.after onto the control plane's minor, each drained through the Eviction API"),
		run: (*managedLane).rolloutAfterWithBlockedDrain,
	},
	managedtools.StepRolloutSurge: {
		text: fixedText("recycles every worker of the initial pool after rollout.after with the default strategy in two " +
			"surge cycles, IBM's pool 2 -> 3 -> 2 workers per zone in each, never fewer Ready and schedulable Nodes than " +
			"desired, each removed by name after a drain through the Eviction API"),
		run: (*managedLane).rolloutSurge,
	},
	managedtools.StepRolloutInPlace: {
		text: fixedText("recycles every worker of the initial pool again after rollout.after with the in-place strategy " +
			"(maxSurge 0, maxUnavailable 1): replaceWorker with update=true one worker at a time, never above the pool's " +
			"size, each drained through the Eviction API"),
		run: (*managedLane).rolloutInPlace,
	},
	managedtools.StepRolloutInPlaceTwo: {
		text: fixedText("recycles every worker of the initial pool in place two at a time (maxSurge 0, maxUnavailable 2), " +
			"in different zones, never fewer than 4 Ready Nodes"),
		run: (*managedLane).rolloutInPlaceTwo,
	},
	managedtools.StepDeleteInitialPool: {
		text: fixedText("deletes the initial worker pool after draining each of its workers through the Eviction API"),
		run:  (*managedLane).deleteInitialPool,
	},
	managedtools.StepMove: {
		text: fixedText("re-adopts the cluster after clusterctl move without IBM writes"),
		run:  (*managedLane).move,
	},
	managedtools.StepDelete: {
		text: fixedText("deletes the cluster: IBM answers 404 and the LeftoverResources event is recorded"),
		run:  (*managedLane).delete,
	},
}

// registerIKSLaneSpecs registers one It per step, in the order of steps, on lane. It runs while the suite builds its
// spec tree, inside the lane's Ordered container.
//
// Parameters:
//   - lane is the container's lane; every spec runs on it.
//   - steps are the steps of the whole lane or of a part.
//   - workersPerZone is the initial pool's size per zone at create.
func registerIKSLaneSpecs(lane *managedLane, steps []managedtools.LaneStep, workersPerZone int32) {
	for _, step := range steps {
		spec, ok := iksLaneSpecs[step]
		if !ok {
			// A programming error, caught by any run of the suite, a dry run included: the step was added to the
			// managedtools table without its spec here.
			panic(fmt.Sprintf("the IKS lane step %q has no spec in iksLaneSpecs (test/e2e/managed_parts_test.go)", step))
		}
		It(spec.text(workersPerZone), func(specCtx SpecContext) { spec.run(lane, specCtx) })
	}
}

// selectPart applies -e2e.flavor and E2E_MANAGED_LANE_PART to the lane's container (managedtools.DecideLanePart): it
// returns when the container runs, skips the container when the run did not ask for it (another flavor, or another
// part while the run's label filter selects the asked-for part's specs), and fails the container when the selection
// would let the run pass having tested nothing (a part's specs selected without the variable, a part asked for on a
// flavor other than managed-iks, a part asked for whose specs the label filter leaves out) or run more than asked for
// (the whole IKS lane selected with the variable set, or a lane without parts). For a part that runs it also checks
// the part table against the whole lane's hard timeout: every part must still be able to run on its own.
func (l *managedLane) selectPart() {
	selected, err := managedtools.ParseLanePart(lanePartValue())
	Expect(err).NotTo(HaveOccurred())
	run := managedtools.LanePartRun{Flavor: flavor, Selected: selected, LabelFilter: GinkgoLabelFilter()}
	if selected != nil {
		run.SelectedInRun = lanePartLabels(*selected).MatchesLabelFilter(run.LabelFilter)
	}
	decision, err := managedtools.DecideLanePart(run, managedtools.LanePartContainer{
		Name: l.input.SpecName, Flavor: l.input.Flavor, Part: l.input.Part, HasParts: l.input.HasParts,
	})
	Expect(err).NotTo(HaveOccurred())
	if !decision.Run {
		Skip(decision.SkipReason)
	}
	if l.input.Part == nil {
		return
	}
	Expect(managedtools.ValidateLaneParts(managedtools.IKSLaneSteps(), iksLaneTimeout, managedtools.IKSLaneParts())).
		To(Succeed(), "the parts of the IKS lane (managedtools.IKSLaneParts)")
	Byf("Running the IKS lane part %s only (%s=%s): %v, hard timeout %s", l.input.Part.Name,
		managedtools.LanePartVariable, l.input.Part.Name, l.input.Part.Steps, l.input.Part.Timeout)
}

// startSpreadProbe starts the PodDisruptionBudget spread probe (deployProbe) and waits until it is healthy. Only a
// part runs it (managedtools.StepSpreadProbe): in the whole lane the scale-down starts the probe, and the drain steps
// after it wait for it to be healthy before they pin their probe pods. The upgrade part has no scale-down, so it starts
// the probe here, after the pool add, when its pods can spread over the workers of both pools, as they do in the whole
// lane by the time of the upgrade.
func (l *managedLane) startSpreadProbe(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	workloadProxy, workload := l.workload(ctx)
	for _, pool := range iksRollingPools {
		waitForPoolNodes(ctx, workload, pool.name, int(pool.replicas), l.intervals("wait-contract")...)
	}
	l.deployProbe(ctx, workloadProxy, workload)
}
