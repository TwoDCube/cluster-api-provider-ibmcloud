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
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"

	. "github.com/onsi/gomega"
)

// The rollout tests check the pure parts of the worker rollout directly (SummarizeRollout, ReplaceProgress,
// VersionUpdateHoldsWorkers) and drive the replace flow reconcile by reconcile against a fake management cluster (which
// keeps the disruption token), a fake workload cluster with a Node and a pod per worker behind a fake ClusterCache, and
// a gomock IBM Cloud Kubernetes Service. gomock fails a test on any call it does not expect, which is how "no
// ReplaceWorker" is proven. The cases that need the controller (persisted phases, events, two pools) are in
// internal/controllers/managed.

// rolloutControlPlaneMinor is the fixture control plane's minor, 1.36 (control plane status.controlPlaneVersion.current
// 1.36.5_1537).
var rolloutControlPlaneMinor = ibmversion.Minor{Major: 1, Minor: 36}

// behind returns w with a kubeVersion of the minor before the control plane's.
func behind(w kubernetesservice.Worker) kubernetesservice.Worker {
	w.KubeVersionActual, w.KubeVersionTarget, w.KubeVersionDesired = "1.35.9_1530", "1.35.9_1530", "1.35.9_1530"
	return w
}

// onOperatingSystem returns w running operatingSystem (lifecycle.actualOperatingSystem).
func onOperatingSystem(w kubernetesservice.Worker, operatingSystem string) kubernetesservice.Worker {
	w.ActualOperatingSystem = operatingSystem
	return w
}

// withFixPack returns w with IBM offering it fix pack 1.36.5_1545 of the control plane minor.
func withFixPack(w kubernetesservice.Worker) kubernetesservice.Worker {
	w.KubeVersionTarget = "1.36.5_1545"
	return w
}

func TestSummarizeRollout(t *testing.T) {
	after := poolTestNow.Add(-time.Hour)
	older, newer := map[string]time.Time{}, map[string]time.Time{}
	for _, id := range []string{"w0", "w1", "w2", "w3"} {
		older[id], newer[id] = after.Add(-time.Hour), after.Add(time.Minute)
	}
	upToDate := readyWorkers(4)
	// osWorkers: w0 and w1 run the operating system before the pool's, w2 the pool's, w3 reports none yet.
	osWorkers := []kubernetesservice.Worker{onOperatingSystem(upToDate[0], "UBUNTU_20_64"), onOperatingSystem(upToDate[1], "UBUNTU_20_64"),
		onOperatingSystem(upToDate[2], "UBUNTU_24_64"), upToDate[3]}
	replaceOS := OperatingSystemRollout{Pool: "UBUNTU_24_64", Replace: true, Since: after}
	testCases := []struct {
		name    string
		in      RolloutInput
		want    RolloutSummary
		wantErr string
	}{
		{name: "nothing due, nothing available", in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2},
			want: RolloutSummary{Workers: 4}},
		{name: "manual_patch_available_is_counted_not_due",
			in:   RolloutInput{Workers: []kubernetesservice.Worker{withFixPack(upToDate[0]), withFixPack(upToDate[1]), upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2},
			want: RolloutSummary{Workers: 4, PatchAvailable: 2, FixPack: "1.36.5_1545"}},
		{name: "automatic patch available is due",
			in: RolloutInput{Workers: []kubernetesservice.Worker{withFixPack(upToDate[0]), upToDate[1], upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2,
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 1, PatchAvailable: 1, FixPack: "1.36.5_1545", HasNext: true,
				Next: ReplacementPick{Worker: withFixPack(upToDate[0]), Decision: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable,
					Due: true, DueBecause: WorkerUpdatePatchAvailable}}}},
		// The Manual policy holds minors as it holds fix packs: counted with their minors, never due on their own.
		{name: "a minor behind under Manual is counted with its minor, not due, and the pool is mixed",
			in:   RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), behind(upToDate[1]), upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2},
			want: RolloutSummary{Workers: 4, MinorBehind: 2, BehindMinors: []string{"1.35"}, MixedMinors: true}},
		{name: "a pool wholly a minor behind is not mixed",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), behind(upToDate[1])}, SizePerZone: 1, Zones: 2,
				Policy: infrav1.WorkerUpdatePolicyManual},
			want: RolloutSummary{Workers: 2, MinorBehind: 2, BehindMinors: []string{"1.35"}}},
		{name: "workers on several older minors name each, oldest first",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), versioned(upToDate[1], "1.34.12_1520", "1.36.5_1545"),
				behind(upToDate[2])}, SizePerZone: 2, Zones: 2},
			want: RolloutSummary{Workers: 4, MinorBehind: 3, BehindMinors: []string{"1.34", "1.35"}}},
		{name: "a minor behind under Automatic is due and goes onto the control plane's minor",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), behind(upToDate[1]), upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2,
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 2, MinorBehind: 2, BehindMinors: []string{"1.35"}, MixedMinors: true, HasNext: true,
				Next: ReplacementPick{Worker: behind(upToDate[0]),
					Decision: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind}}}},
		{name: "rollout.after takes a Manual pool's minor",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), upToDate[1], upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2,
				RolloutAfter: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, Due: 4, MinorBehind: 1, BehindMinors: []string{"1.35"}, MixedMinors: true, HasNext: true,
				Next: ReplacementPick{Worker: behind(upToDate[0]),
					Decision: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateRolloutRequested}}}},
		{name: "rollout.after passed recycles workers whose Node is older, under both policies",
			in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2, RolloutAfter: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, Due: 4, HasNext: true, Next: ReplacementPick{Worker: upToDate[0],
				Decision: WorkerUpdateDecision{Class: WorkerUpdateRolloutRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested}}}},
		{name: "rollout.after passed leaves newer Nodes alone", in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2,
			RolloutAfter: after, NodeCreated: newer}, want: RolloutSummary{Workers: 4}},
		{name: "a worker IBM removes is no candidate and keeps its place",
			in: RolloutInput{Workers: withState([]kubernetesservice.Worker{behind(upToDate[0]), behind(upToDate[1]), upToDate[2], upToDate[3]}, WorkerStateDeleting, "w0"), SizePerZone: 2, Zones: 2,
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 1, MinorBehind: 1, BehindMinors: []string{"1.35"}, MixedMinors: true, HasNext: true, Next: ReplacementPick{Worker: behind(upToDate[1]),
				Decision: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind}}}},
		{name: "a replacement next to its deleting worker counts once", in: RolloutInput{SizePerZone: 2, Zones: 2,
			Workers: append(withState(upToDate, WorkerStateDeleting, "w0"), poolWorker("w4", "us-south-1", "provisioning", "normal"))},
			want: RolloutSummary{Workers: 4}},
		{name: "workers of other pools do not count", in: RolloutInput{Workers: append(upToDate, behind(sdWorker("o0", "other-pool", "us-south-1"))),
			SizePerZone: 2, Zones: 2}, want: RolloutSummary{Workers: 4}},
		{name: "more workers than IBM's size count all", in: RolloutInput{Workers: readyWorkers(6), SizePerZone: 2, Zones: 2},
			want: RolloutSummary{Workers: 6}},
		// The CA rotation's cutoff: every Node older than it is listed for the control plane, whatever the policy and
		// whatever else makes it due; a worker without a Node is not. Under Automatic every listed worker is due; under
		// Manual CAPIBM replaces none on its own (the pool reports them, CARotationWaitingForRollout), and the owner's
		// rollout.after replaces them.
		{name: "a CA rotation cutoff lists every older Node and makes none due under Manual",
			in:   RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2, CARotationCutoff: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, CARotationWorkers: []string{"w0", "w1", "w2", "w3"}}},
		{name: "a CA rotation cutoff recycles every older Node under Automatic",
			in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2, CARotationCutoff: after, NodeCreated: older,
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 4, CARotationWorkers: []string{"w0", "w1", "w2", "w3"}, HasNext: true,
				Next: ReplacementPick{Worker: upToDate[0], Decision: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested,
					Due: true, DueBecause: WorkerUpdateCARotationRequested}}}},
		{name: "under Manual a rollout.after after the CA cutoff recycles every worker the rotation waits for",
			in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2, CARotationCutoff: after.Add(-30 * time.Minute),
				RolloutAfter: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, Due: 4, CARotationWorkers: []string{"w0", "w1", "w2", "w3"}, HasNext: true,
				Next: ReplacementPick{Worker: upToDate[0], Decision: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested,
					Due: true, DueBecause: WorkerUpdateRolloutRequested}}}},
		{name: "a CA rotation cutoff lists a minor-behind worker too, which under Manual is only reported",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), upToDate[1], upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2,
				CARotationCutoff: after, NodeCreated: map[string]time.Time{"w0": after.Add(-time.Hour), "w1": after.Add(time.Minute)}},
			want: RolloutSummary{Workers: 4, CARotationWorkers: []string{"w0"}, MinorBehind: 1, BehindMinors: []string{"1.35"},
				MixedMinors: true}},
		{name: "a CA rotation cutoff lists a minor-behind worker too, which under Automatic goes for its minor",
			in: RolloutInput{Workers: []kubernetesservice.Worker{behind(upToDate[0]), upToDate[1], upToDate[2], upToDate[3]}, SizePerZone: 2, Zones: 2,
				CARotationCutoff: after, NodeCreated: map[string]time.Time{"w0": after.Add(-time.Hour), "w1": after.Add(time.Minute)},
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 1, CARotationWorkers: []string{"w0"}, MinorBehind: 1, BehindMinors: []string{"1.35"},
				MixedMinors: true, HasNext: true,
				Next: ReplacementPick{Worker: behind(upToDate[0]), Decision: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind,
					Due: true, DueBecause: WorkerUpdateMinorBehind}}}},
		{name: "a CA rotation cutoff leaves newer Nodes and workers without a Node alone",
			in: RolloutInput{Workers: upToDate, SizePerZone: 2, Zones: 2, CARotationCutoff: after,
				NodeCreated: map[string]time.Time{"w0": after, "w1": after.Add(time.Minute)}, Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4}},
		{name: "a worker IBM removes is not listed for the CA rotation",
			in: RolloutInput{Workers: withState(upToDate, WorkerStateDeleting, "w0"), SizePerZone: 2, Zones: 2, CARotationCutoff: after,
				NodeCreated: older, Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 3, CARotationWorkers: []string{"w1", "w2", "w3"}, HasNext: true,
				Next: ReplacementPick{Worker: upToDate[2], Decision: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested,
					Due: true, DueBecause: WorkerUpdateCARotationRequested}}}},
		// A change of the pool's operating system: under Automatic the workers whose Node joined before it are due; under
		// Manual they are counted and reported until the owner's rollout.after replaces them.
		{name: "workers on another operating system than the pool's, which spec.operatingSystem names, are counted and not " +
			"due under Manual",
			in: RolloutInput{Workers: osWorkers, SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				DesiredOperatingSystem: "UBUNTU_24_64", OperatingSystemSince: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, OtherOperatingSystem: 2, OperatingSystem: replaceOS}},
		{name: "under Automatic workers on another operating system whose Node joined before the change are due",
			in: RolloutInput{Workers: osWorkers, SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				DesiredOperatingSystem: "UBUNTU_24_64", OperatingSystemSince: after, NodeCreated: older,
				Policy: infrav1.WorkerUpdatePolicyAutomatic},
			want: RolloutSummary{Workers: 4, Due: 2, OtherOperatingSystem: 2, OperatingSystem: replaceOS, HasNext: true,
				Next: ReplacementPick{Worker: osWorkers[0], Decision: WorkerUpdateDecision{
					Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateOperatingSystemChanged}}}},
		{name: "under Manual a passed rollout.after replaces the workers on another operating system with the others",
			in: RolloutInput{Workers: osWorkers, SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				DesiredOperatingSystem: "UBUNTU_24_64", OperatingSystemSince: after.Add(-30 * time.Minute), RolloutAfter: after,
				NodeCreated: older},
			want: RolloutSummary{Workers: 4, Due: 4, OtherOperatingSystem: 2,
				OperatingSystem: OperatingSystemRollout{Pool: "UBUNTU_24_64", Replace: true, Since: after.Add(-30 * time.Minute)}, HasNext: true,
				Next: ReplacementPick{Worker: osWorkers[0], Decision: WorkerUpdateDecision{
					Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateRolloutRequested}}}},
		{name: "with spec.operatingSystem omitted they are counted, never due",
			in: RolloutInput{Workers: osWorkers, SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				OperatingSystemSince: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, OtherOperatingSystem: 2, OperatingSystem: OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: after}}},
		{name: "a worker whose Node joined after the change and still runs another operating system makes none due",
			in: RolloutInput{Workers: osWorkers, SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				DesiredOperatingSystem: "UBUNTU_24_64", OperatingSystemSince: after,
				NodeCreated: map[string]time.Time{"w0": after.Add(-time.Hour), "w1": after.Add(time.Minute), "w2": after, "w3": after}},
			want: RolloutSummary{Workers: 4, OtherOperatingSystem: 2, OperatingSystem: OperatingSystemRollout{Pool: "UBUNTU_24_64",
				Since: after, NotApplied: []string{"w1"}}}},
		{name: "a worker IBM removes is not counted as another operating system",
			in: RolloutInput{Workers: withState([]kubernetesservice.Worker{onOperatingSystem(upToDate[0], "UBUNTU_20_64"),
				upToDate[1], upToDate[2], upToDate[3]}, WorkerStateDeleting, "w0"), SizePerZone: 2, Zones: 2, PoolOperatingSystem: "UBUNTU_24_64",
				DesiredOperatingSystem: "UBUNTU_24_64", OperatingSystemSince: after, NodeCreated: older},
			want: RolloutSummary{Workers: 4, OperatingSystem: replaceOS}},
		{name: "a negative size is rejected", in: RolloutInput{SizePerZone: -1}, wantErr: "neither negative"},
		{name: "an unknown policy is rejected", in: RolloutInput{Policy: "Sometimes"}, wantErr: "spec.workerUpdates.policy is \"Sometimes\""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in
			in.PoolID, in.ControlPlaneMinor, in.Now = poolTestPoolID, rolloutControlPlaneMinor, poolTestNow
			got, err := SummarizeRollout(in)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			// DueWorkers lists every due worker in PickReplacement's order: Next first, as many as Due counts.
			g.Expect(got.DueWorkers).To(HaveLen(got.Due))
			if got.Due > 0 {
				g.Expect(got.DueWorkers[0]).To(Equal(got.Next))
				g.Expect(slices.IsSortedFunc(got.DueWorkers, compareReplacementOrder)).To(BeTrue())
			}
			got.DueWorkers = nil
			g.Expect(got).To(Equal(tc.want))
		})
	}
	t.Run("Replaced is n minus the due workers, never negative", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(RolloutSummary{Workers: 6, Due: 4}.Replaced()).To(Equal(2))
		g.Expect(RolloutSummary{Workers: 1, Due: 2}.Replaced()).To(BeZero())
	})
}

// withoutNode returns a copy of the Ready times of the Nodes without those of the workers ids: workers without a Node.
//
// Parameters:
//   - ready: the Ready times, by worker ID.
//   - ids: the workers whose Node is removed.
func withoutNode(ready map[string]time.Time, ids ...string) map[string]time.Time {
	out := maps.Clone(ready)
	for _, id := range ids {
		delete(out, id)
	}
	return out
}

func TestReplaceProgress(t *testing.T) {
	ready := map[string]time.Time{"w1": poolTestNow.Add(-time.Hour), "w2": poolTestNow.Add(-time.Hour), "w3": poolTestNow.Add(-time.Hour),
		"w4": poolTestNow.Add(-time.Minute)}
	replaced := append(withState(readyWorkers(4), WorkerStateDeleted, "w0"), poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal"))
	testCases := []struct {
		name    string
		in      ReplaceProgressInput
		want    ReplaceProgressResult
		wantErr string
	}{
		{name: "before the call nothing is removed and the zone is one short", in: ReplaceProgressInput{Workers: readyWorkers(4),
			StillPublished: []string{"w0"}}, want: ReplaceProgressResult{Waiting: []string{"w1", "w2", "w3"}}},
		{name: "IBM removes the victim", in: ReplaceProgressInput{Workers: withState(readyWorkers(4), WorkerStateDeleting, "w0"), StillPublished: []string{"w0"},
			NodeReadySince: ready}, want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true}}},
		{name: "the victim is no longer published: removed, no replacement yet",
			in:   ReplaceProgressInput{Workers: withState(readyWorkers(4), WorkerStateDeleted, "w0"), NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}}},
		{name: "the replacement is created but provisioning",
			in: ReplaceProgressInput{Workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0"),
				poolWorker("w4", "us-south-1", "provisioning", "normal")), NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true}, Waiting: []string{"w4"}}},
		{name: "the_replacement_Node_soaks_for_minReadySeconds",
			in: ReplaceProgressInput{Workers: replaced, NodeReadySince: ready, MinReadySeconds: 300},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true},
				ReadyAt: poolTestNow.Add(4 * time.Minute), Waiting: []string{"w4"}}},
		{name: "the replacement is ready", in: ReplaceProgressInput{Workers: replaced, NodeReadySince: ready, MinReadySeconds: 60},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true, ReplacementReady: true}}},
		{name: "a Node of another zone that is not Ready holds the next worker",
			in:   ReplaceProgressInput{Workers: replaced, NodeReadySince: map[string]time.Time{"w1": poolTestNow, "w2": poolTestNow, "w4": poolTestNow}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true}, Waiting: []string{"w3"}}},
		{name: "a victim IBM no longer lists needs the whole pool back",
			in: ReplaceProgressInput{Workers: append(readyWorkers(4)[1:], poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal")),
				NodeReadySince: ready, Zones: 2},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true, ReplacementReady: true}}},
		{name: "a victim IBM no longer lists, the pool still short", in: ReplaceProgressInput{Workers: readyWorkers(4)[1:], NodeReadySince: ready, Zones: 2},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}}},
		// A worker that never joined and that the CA rotation counts and replaces anyway (w2, no Node) is waited for by no
		// replace, so that two such workers of one pool do not hold each other for good; it still fills its place.
		{name: "a worker without a Node that the rollout does not replace holds the replace from starting",
			in:   ReplaceProgressInput{Workers: readyWorkers(4), StillPublished: []string{"w0"}, NodeReadySince: withoutNode(ready, "w2")},
			want: ReplaceProgressResult{Waiting: []string{"w2"}}},
		{name: "a worker that never joined and that the CA rotation replaces holds no replace from starting",
			in: ReplaceProgressInput{Workers: readyWorkers(4), StillPublished: []string{"w0"}, NodeReadySince: withoutNode(ready, "w2"),
				ReplacedWithoutNode: []string{"w2"}},
			want: ReplaceProgressResult{}},
		{name: "nor from completing, and it fills its place in the victim's zone",
			in:   ReplaceProgressInput{Workers: replaced, NodeReadySince: withoutNode(ready, "w2"), ReplacedWithoutNode: []string{"w2"}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true, ReplacementReady: true}}},
		{name: "it does not stand in for the replacement IBM has not created yet",
			in: ReplaceProgressInput{Workers: withState(readyWorkers(4), WorkerStateDeleted, "w0"), NodeReadySince: withoutNode(ready, "w2"),
				ReplacedWithoutNode: []string{"w2"}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}}},
		{name: "a worker IBM failed to deploy that the CA rotation replaces holds nothing in the victim's zone either",
			in: ReplaceProgressInput{Workers: withState(replaced, "deploy_failed", "w2"), NodeReadySince: withoutNode(ready, "w2"),
				ReplacedWithoutNode: []string{"w2"}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true, ReplacementReady: true}}},
		{name: "the replacement of such a worker is waited for like any other",
			in:   ReplaceProgressInput{Workers: replaced, NodeReadySince: withoutNode(ready, "w2", "w4"), ReplacedWithoutNode: []string{"w2"}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true}, Waiting: []string{"w4"}}},
		// An in-place batch (maxUnavailable 2): w0 in us-south-1 and w1 in us-south-2.
		{name: "a batch before the call: nothing removed, every worker that is no victim waits for its Node",
			in:   ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: readyWorkers(4), StillPublished: []string{"w0", "w1"}},
			want: ReplaceProgressResult{Waiting: []string{"w2", "w3"}}},
		{name: "a batch whose first victim IBM removes is not yet removing",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: withState(readyWorkers(4), WorkerStateDeleting, "w0"),
				StillPublished: []string{"w0", "w1"}, NodeReadySince: ready}},
		// Before CAPIBM's call (BeforeCall) a victim IBM removes or no longer lists was removed without CAPIBM's call: one
		// is enough to report the batch as removing, and its own removal as removed.
		{name: "before the call, one victim of a batch that IBM removes is removed out of band",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: withState(readyWorkers(4), WorkerStateDeleting, "w1"),
				StillPublished: []string{"w0", "w1"}, BeforeCall: true, NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true}, RemovedWithoutCall: []string{"w1"}}},
		{name: "before the call, the out-of-band victim is removed once it is no longer published",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: withState(readyWorkers(4), WorkerStateDeleted, "w1"),
				StillPublished: []string{"w0"}, BeforeCall: true, NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}, RemovedWithoutCall: []string{"w1"}}},
		{name: "before the call, a victim IBM no longer lists is removed out of band",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: slices.Delete(readyWorkers(4), 1, 2),
				StillPublished: []string{"w0"}, BeforeCall: true, NodeReadySince: ready, Zones: 2},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}, RemovedWithoutCall: []string{"w1"}}},
		{name: "before the call, a batch IBM removes nothing of reads as after it",
			in:   ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: readyWorkers(4), StillPublished: []string{"w0", "w1"}, BeforeCall: true},
			want: ReplaceProgressResult{Waiting: []string{"w2", "w3"}}},
		{name: "after the call, a batch with one victim deleted still waits for the other",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: withState(readyWorkers(4), WorkerStateDeleted, "w1"),
				StillPublished: []string{"w0"}, NodeReadySince: ready}},
		{name: "a batch IBM removes completely",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: withState(readyWorkers(4), WorkerStateDeleting, "w0", "w1"),
				StillPublished: []string{"w0", "w1"}, NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true}}},
		{name: "a batch with one replacement created waits for the other zone",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"),
				poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal")), NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}}},
		{name: "a batch with both replacements deployed and Ready is done",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"),
				poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal"), poolWorker("w5", "us-south-2", WorkerStateDeployed, "normal")),
				NodeReadySince: map[string]time.Time{"w2": poolTestNow.Add(-time.Hour), "w3": poolTestNow.Add(-time.Hour),
					"w4": poolTestNow.Add(-time.Hour), "w5": poolTestNow.Add(-time.Hour)}},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true, ReplacementReady: true}}},
		{name: "two victims of one zone need two replacements there",
			in: ReplaceProgressInput{Victims: []string{"w0", "w2"}, Workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w2"),
				poolWorker("w4", "us-south-1", "provisioning", "")), NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}, Waiting: []string{"w4"}}},
		{name: "two victims of one zone with both replacements created",
			in: ReplaceProgressInput{Victims: []string{"w0", "w2"}, Workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w2"),
				poolWorker("w4", "us-south-1", "provisioning", ""), poolWorker("w6", "us-south-1", "provisioning", "")), NodeReadySince: ready},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true, ReplacementCreated: true},
				Waiting: []string{"w4", "w6"}}},
		{name: "a batch with a victim IBM no longer lists needs the whole pool back",
			in: ReplaceProgressInput{Victims: []string{"w0", "w1"}, Workers: append(withState(readyWorkers(4)[1:], WorkerStateDeleted, "w1"),
				poolWorker("w5", "us-south-2", WorkerStateDeployed, "normal")), NodeReadySince: ready, Zones: 2},
			want: ReplaceProgressResult{Progress: RemovalProgress{Removing: true, Removed: true}, Waiting: []string{"w5"}}},
		{name: "the victim is required", in: ReplaceProgressInput{Victims: []string{}}, wantErr: "needs PoolID and Victims"},
		{name: "an empty victim ID is rejected", in: ReplaceProgressInput{Victims: []string{"w0", ""}}, wantErr: "needs PoolID and Victims"},
		{name: "the clock is required", in: ReplaceProgressInput{Now: time.Time{}}, wantErr: "Now is not set"},
		{name: "a negative soak is rejected", in: ReplaceProgressInput{MinReadySeconds: -1}, wantErr: "none may be negative"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in
			in.PoolID, in.SizePerZone = poolTestPoolID, 2
			if in.Victims == nil {
				in.Victims = []string{"w0"}
			}
			if tc.name != "the clock is required" {
				in.Now = poolTestNow
			}
			got, err := ReplaceProgress(in)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// changeOperatingSystem changes the fixture pool's operating system to osNew: IBM's pool and spec.operatingSystem name
// it, CAPIBM first saw IBM's pool on it an hour ago (after every Node of the fixture joined), and every worker still
// runs osOld, so each is to be replaced for its operating system (by CAPIBM under Automatic, by spec.rollout.after under
// Manual).
func changeOperatingSystem(f *rolloutFixture) {
	f.pool.Spec.OperatingSystem, f.ibmPool.OperatingSystem, f.pool.Status.OperatingSystem = osNew, osNew, osNew
	f.pool.Status.OperatingSystemObservedTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
	for i := range f.workers {
		f.workers[i].ActualOperatingSystem, f.workers[i].DesiredOperatingSystem = osOld, osNew
	}
}

// withCACutoff makes c's CA rotation wait for the workers (CARotationCutoff in force at poolTestNow): rotateAfter three
// hours ago, and the record of a rotation in flight in ready_for_rotation with a cutoff two hours ago. c is the control
// plane; it is changed and returned.
func withCACutoff(c *controlplanev1.IBMCloudManagedControlPlane) *controlplanev1.IBMCloudManagedControlPlane {
	rotateAfter := metav1.NewTime(poolTestNow.Add(-3 * time.Hour))
	c.Spec.CertificateAuthority.RotateAfter = rotateAfter
	c.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{RequestedAfter: rotateAfter,
		StartTime: metav1.NewTime(poolTestNow.Add(-150 * time.Minute)), ReplaceWorkersCreatedBefore: metav1.NewTime(poolTestNow.Add(-2 * time.Hour)),
		Step: CARotationStatusReadyForRotation}
	return c
}

func TestVersionUpdateHoldsWorkers(t *testing.T) {
	cp := func(state, version, target string, rolling bool) *controlplanev1.IBMCloudManagedControlPlane {
		c := &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"},
			Status: controlplanev1.IBMCloudManagedControlPlaneStatus{ClusterID: "c1", State: state, ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
				Current: version,
				Target:  target,
			}}}
		if rolling {
			c.Status.Conditions = []metav1.Condition{{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition,
				Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason}}
		}
		return c
	}
	testCases := []struct {
		name        string
		cp          *controlplanev1.IBMCloudManagedControlPlane
		wantHold    bool
		wantMessage string
	}{
		{name: "a steady control plane holds nothing", cp: cp("normal", "1.36.5_1537", "1.36.5_1537", false)},
		{name: "a steady control plane without a target holds nothing", cp: cp("normal", "1.36.5_1537", "", false)},
		{name: "IBM updating the control plane holds the rollout", cp: cp("updating", "1.36.5_1537", "1.36.5_1537", false), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane (state updating); workers are replaced once the control plane update has " +
				"finished, so that they come back on the control plane's version"},
		// Observed on IBM Cloud (IKS e2e lane, 2026-11-17 and 2026-11-18): masterState updating while the cluster state
		// stays normal; the hold must see it even with a target equal to the control plane's version. The status cannot
		// tell IBM's control plane refresh during a CA rotation step (observed on IBM Cloud 2026-11-26, the same
		// values) from an update, so this row also pins that such a step holds the rollout.
		{name: "masterState updating with the cluster state normal holds the rollout", cp: func() *controlplanev1.IBMCloudManagedControlPlane {
			c := cp("normal", "1.36.5_1537", "1.36.5_1537", false)
			c.Status.ControlPlaneState = "updating"
			return c
		}(), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane (masterState updating); workers are replaced once the control plane update " +
				"has finished, so that they come back on the control plane's version"},
		{name: "a deployed control plane with a normal cluster holds nothing", cp: func() *controlplanev1.IBMCloudManagedControlPlane {
			c := cp("normal", "1.36.5_1537", "1.36.5_1537", false)
			c.Status.ControlPlaneState = "deployed"
			return c
		}()},
		{name: "an IBM control plane patch holds the rollout", cp: cp("normal", "1.36.5_1537", "1.36.6_1540", false), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane from 1.36.5_1537 to 1.36.6_1540; workers are replaced once the control plane " +
				"update has finished, so that they come back on the control plane's version"},
		{name: "a requested minor holds the rollout", cp: cp("normal", "1.36.5_1537", "1.37.1_1550", false), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane from 1.36.5_1537 to 1.37.1_1550; workers are replaced once the control plane " +
				"update has finished, so that they come back on the control plane's version"},
		{name: "CAPIBM's own request before IBM shows it holds the rollout (RollingOut)", cp: cp("normal", "1.36.5_1537", "", true),
			wantHold: true, wantMessage: "IBMCloudManagedControlPlane dev reports a control plane update in progress (RollingOut); workers are " +
				"replaced once it has finished"},
		// While the CA rotation waits for the workers, IBM refuses minor updates until the rotation has completed and applies
		// its own patches meanwhile (Confirmed by the IKS API team, 2026-11-28), and the rotation waits for these
		// workers: neither a queued update nor a patch holds them (it would hold both for good, or wait for a patch for
		// nothing); an update IBM applies now that is not a patch still does.
		{name: "a control plane patch IBM only shows queued does not hold the CA rotation's replacements",
			cp: withCACutoff(cp("normal", "1.36.5_1537", "1.36.6_1540", false))},
		{name: "RollingOut for a queued control plane patch does not hold the CA rotation's replacements",
			cp: withCACutoff(cp("normal", "1.36.5_1537", "1.36.6_1540", true))},
		{name: "a patch IBM applies now does not hold the CA rotation's replacements",
			cp: withCACutoff(cp("updating", "1.36.5_1537", "1.36.6_1540", false))},
		{name: "a patch IBM applies now with RollingOut does not hold the CA rotation's replacements",
			cp: withCACutoff(cp("updating", "1.36.5_1537", "1.36.6_1540", true))},
		{name: "a minor update IBM applies now still holds the CA rotation's replacements",
			cp: withCACutoff(cp("updating", "1.36.5_1537", "1.37.1_1550", false)), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane from 1.36.5_1537 to 1.37.1_1550; workers are replaced once the control plane " +
				"update has finished, so that they come back on the control plane's version"},
		{name: "a patch IBM applies without the CA rotation still holds the rollout",
			cp: cp("updating", "1.36.5_1537", "1.36.6_1540", false), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane from 1.36.5_1537 to 1.36.6_1540; workers are replaced once the control plane " +
				"update has finished, so that they come back on the control plane's version"},
		{name: "a control plane refresh IBM runs now still holds the CA rotation's replacements", cp: func() *controlplanev1.IBMCloudManagedControlPlane {
			c := withCACutoff(cp("normal", "1.36.5_1537", "1.36.5_1537", false))
			c.Status.ControlPlaneState = "updating"
			return c
		}(), wantHold: true,
			wantMessage: "IBM cluster c1 is updating its control plane (masterState updating); workers are replaced once the control plane update " +
				"has finished, so that they come back on the control plane's version"},
		{name: "an unknown control plane version holds the CA rotation's replacements too", cp: withCACutoff(cp("normal", "", "", false)),
			wantHold: true, wantMessage: "the control plane version of IBM cluster c1 is not known yet; workers are replaced once " +
				"IBMCloudManagedControlPlane dev has observed it"},
		{name: "an unknown control plane version holds the rollout", cp: cp("normal", "", "", false), wantHold: true,
			wantMessage: "the control plane version of IBM cluster c1 is not known yet; workers are replaced once IBMCloudManagedControlPlane dev " +
				"has observed it"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			hold, message := VersionUpdateHoldsWorkers(tc.cp, poolTestNow)
			g.Expect(hold).To(Equal(tc.wantHold))
			g.Expect(message).To(Equal(tc.wantMessage))
		})
	}
}

func TestReplaceRefusalMessage(t *testing.T) {
	g := NewWithT(t)
	g.Expect(replaceRefusalMessage(ReasonWaitingForClusterMinimum)).To(Equal("IBM refused the replace because the cluster would " +
		"fall below its minimum workers (E1437), which IBM does not apply to a replace (it keeps the pool's size); the drained " +
		"Node stays cordoned, and the replace is requested again at most once every 3 minutes while CAPIBM's own guards allow " +
		"it; should IBM keep refusing it, add ready workers to the cluster or open an IBM support case"))
	g.Expect(replaceRefusalMessage(ReasonExternallyAutoscaled)).To(HavePrefix("IBM refused the replace because its cluster autoscaler owns this pool"))
	g.Expect(replaceRefusalMessage(DisruptionReason(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason))).To(
		Equal(replaceRefusalMessage(ReasonExternallyAutoscaled)), "the record read back from WorkersUpToDate has the same message")
}

// TestUpToDateReason checks that every reason a replace reports on WorkersUpToDate is a WorkersUpToDate API constant,
// the two that the disruption machinery takes from other conditions included, and that their tokens stay those the
// removal runner reads its records back by (refusalRecord.read, recordedCallError), so that the replace's refusal hold
// and call-error hold keep working.
func TestUpToDateReason(t *testing.T) {
	testCases := []struct {
		reason DisruptionReason
		want   string
	}{
		{reason: ReasonExternallyAutoscaled, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason},
		{reason: DisruptionReason(MachinePoolIBMAPIErrorReason), want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason},
		{reason: ReasonWaitingForClusterState, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterStateReason},
		{reason: ReasonWaitingForControlPlaneUpgrade, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForControlPlaneUpgradeReason},
		{reason: ReasonWaitingForSettledCluster, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForSettledClusterReason},
		{reason: ReasonWaitingForClusterMinimum, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterMinimumReason},
		{reason: ReasonAutoRebalanceDisabled, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateAutoRebalanceDisabledReason},
		{reason: ReasonWaitingForWorkloadCluster, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason},
		{reason: ReasonWaitingForDisruptionToken, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForDisruptionTokenReason},
		{reason: ReasonDrainingNode, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateDrainingNodeReason},
		{reason: ReasonReplacingWorker, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReplacingWorkerReason},
		{reason: ReasonWaitingForReplacement, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForReplacementReason},
		{reason: ReasonReplacementNotCreated, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReplacementNotCreatedReason},
		{reason: ReasonWorkerOperationStuck, want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWorkerOperationStuckReason},
		{reason: DisruptionReason(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason),
			want: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason},
	}
	for _, tc := range testCases {
		t.Run(string(tc.reason), func(t *testing.T) {
			NewWithT(t).Expect(upToDateReason(tc.reason)).To(Equal(tc.want))
		})
	}
	t.Run("the_WorkersUpToDate_tokens_are_the_runner's_record_tokens", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason).To(Equal(string(ReasonExternallyAutoscaled)))
		g.Expect(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason).To(Equal(MachinePoolIBMAPIErrorReason))
	})
}

func TestNodeReadySince(t *testing.T) {
	created := metav1.NewTime(poolTestNow.Add(-time.Hour))
	testCases := []struct {
		name      string
		node      corev1.Node
		wantSince time.Time
		wantReady bool
	}{
		{name: "no Ready condition", node: corev1.Node{}},
		{name: "not Ready", node: corev1.Node{Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}}}},
		{name: "Ready since its transition", wantReady: true, wantSince: poolTestNow.Add(-time.Minute),
			node: corev1.Node{Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(poolTestNow.Add(-time.Minute))}}}}},
		{name: "Ready without a transition time counts from its creation", wantReady: true, wantSince: created.Time,
			node: corev1.Node{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: created},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			since, ready := nodeReadySince(&tc.node)
			g.Expect(ready).To(Equal(tc.wantReady))
			g.Expect(since).To(Equal(tc.wantSince))
		})
	}
}

func TestWorkerNodes(t *testing.T) {
	t.Run("finds each worker's Node by provider ID through the index", func(t *testing.T) {
		g := NewWithT(t)
		calls := &workloadCalls{}
		workload := newWorkloadClient(t, calls, nil, victimNode("10.0.0.1", "w0"), victimNode("10.0.0.2", "w1"))
		nodes, err := workerNodes(context.Background(), workload, poolTestAccount, poolTestClusterID, []string{"w0", "w1", "w9"})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(nodes).To(HaveLen(2), "a worker without a Node has no entry")
		g.Expect(nodes["w0"].Name).To(Equal("10.0.0.1"))
		g.Expect(nodes["w1"].Name).To(Equal("10.0.0.2"))
		g.Expect(calls.all()).To(Equal([]string{"find node " + providerIDOf("w0"), "find node " + providerIDOf("w1"),
			"find node " + providerIDOf("w9")}))
	})
	t.Run("two Nodes with one provider ID: the first by name", func(t *testing.T) {
		g := NewWithT(t)
		workload := newWorkloadClient(t, &workloadCalls{}, nil, victimNode("10.0.0.9", "w0"), victimNode("10.0.0.1", "w0"))
		nodes, err := workerNodes(context.Background(), workload, poolTestAccount, poolTestClusterID, []string{"w0"})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(nodes["w0"].Name).To(Equal("10.0.0.1"))
	})
	t.Run("a cache without the index fails with the worker named", func(t *testing.T) {
		g := NewWithT(t)
		workload := fake.NewClientBuilder().WithScheme(poolScheme(t)).Build()
		_, err := workerNodes(context.Background(), workload, poolTestAccount, poolTestClusterID, []string{"w0"})
		g.Expect(err).To(MatchError(ContainSubstring("finding the Node of worker w0 by its provider ID")))
	})
}

func TestRolloutOutcome(t *testing.T) {
	gated := NotDone(IntervalGuarded, string(ReasonWaitingForSettledCluster))
	provisioning := NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyProvisioningReason)
	notReady := NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWorkersNotReadyReason)
	draining := NotDone(IntervalDrainRetry, string(ReasonDrainingNode))
	failed := Transient(errors.New("boom"))
	throttled := RateLimited(time.Minute)
	refused := Terminal(MachinePoolIBMAPIErrorReason, "grant it the roles")
	for _, tc := range []struct {
		name               string
		rollout, readiness Outcome
		want               Outcome
	}{
		{name: "a finished step leaves readiness", rollout: Done(), readiness: provisioning, want: provisioning},
		{name: "a wait gives way to a sooner readiness poll", rollout: gated, readiness: provisioning, want: provisioning},
		{name: "a wait stays when readiness polls no sooner", rollout: gated, readiness: notReady, want: gated},
		{name: "a wait stays when the pool is ready", rollout: gated, readiness: Done(), want: gated},
		{name: "an active step keeps its outcome", rollout: draining, readiness: provisioning, want: draining},
		{name: "a failure keeps its backoff", rollout: failed, readiness: provisioning, want: failed},
		{name: "a 429 keeps its Retry-After", rollout: throttled, readiness: provisioning, want: throttled},
		{name: "a condition for a human stays", rollout: refused, readiness: provisioning, want: refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(rolloutOutcome(tc.rollout, tc.readiness)).To(Equal(tc.want))
		})
	}
}

func TestZoneAutobalance(t *testing.T) {
	g := NewWithT(t)
	pool := ibmPool("workers", 2, "us-south-1")
	pool.Zones = append(pool.Zones, kubernetesservice.WorkerPoolZone{ID: "us-south-2"})
	g.Expect(zoneAutobalance(&pool, "us-south-1")).To(BeTrue())
	g.Expect(zoneAutobalance(&pool, "us-south-2")).To(BeFalse())
	g.Expect(zoneAutobalance(&pool, "us-south-3")).To(BeFalse(), "a zone IBM does not list fails safe")
}

// rolloutNodeCreated is the creation time of every Node of the rollout fixture: a day before the clock starts.
var rolloutNodeCreated = poolTestNow.Add(-24 * time.Hour)

// rolloutFixture is a pool fixture with four ready workers w0..w3 of the pool (w0, w2 in us-south-1; w1, w3 in
// us-south-2) on fix pack 1.36.5_1540 of the control plane minor 1.36, two ready workers o0, o1 of another pool, which
// keep IBM's minimum, and a connected workload cluster with a Node (created a day ago) and a pod for every worker.
// IBM's pool and the MachinePool ask for two workers per zone, and the last removal of the Cluster was an hour ago.
type rolloutFixture struct {
	*poolFixture
	calls    *workloadCalls
	workload client.Client
	// workers are what ListWorkers answers; ibmPool is what ListWorkerPools answers.
	workers []kubernetesservice.Worker
	ibmPool kubernetesservice.WorkerPool
}

// newRolloutFixture returns the rollout fixture.
//
// Parameters:
//   - t is the test.
//   - refusals are the evictions a PodDisruptionBudget refuses, by pod name.
func newRolloutFixture(t *testing.T, refusals map[string]error) *rolloutFixture {
	t.Helper()
	f := &rolloutFixture{poolFixture: newPoolFixture(t), calls: &workloadCalls{}, workers: sdWorkers(),
		ibmPool: ibmPool("workers", 2, "us-south-1", "us-south-2")}
	f.pool.Status.PoolID = poolTestPoolID
	f.pool.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
	objs := make([]client.Object, 0, 12)
	for _, w := range f.workers {
		node := victimNode(sdNodeName(w.ID), w.ID)
		node.CreationTimestamp = metav1.NewTime(rolloutNodeCreated)
		objs = append(objs, node, workloadPod("web-"+w.ID, sdNodeName(w.ID)))
	}
	f.workload = newWorkloadClient(t, f.calls, refusals, objs...)
	f.clusterCache = clustercache.NewFakeClusterCache(f.workload, client.ObjectKey{Namespace: poolTestNamespace, Name: poolTestCluster})
	return f
}

// minorBehind puts the workers a minor behind the control plane and sets the pool's policy to Automatic, which makes
// them due:
// the Manual policy only reports them (lagBehind keeps the policy).
func (f *rolloutFixture) minorBehind(ids ...string) {
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	f.lagBehind(ids...)
}

// lagBehind puts the workers a minor behind the control plane and leaves the pool's policy as it is.
func (f *rolloutFixture) lagBehind(ids ...string) {
	for i := range f.workers {
		for _, id := range ids {
			if f.workers[i].ID == id {
				f.workers[i] = behind(f.workers[i])
			}
		}
	}
}

// expect expects one ListWorkerPools and one ListWorkers answering the fixture's pool and workers, and returns the
// calls for gomock.InOrder.
func (f *rolloutFixture) expect() []any {
	return []any{
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{f.ibmPool}, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil),
	}
}

// reconcile runs ReconcileNormal once with a new scope, as the controller does, and returns the scope too.
func (f *rolloutFixture) reconcile() Outcome {
	outcome, _ := f.reconcileScope()
	return outcome
}

// reconcileScope runs ReconcileNormal once with a new scope and returns its outcome and the scope.
func (f *rolloutFixture) reconcileScope() (Outcome, *MachinePoolScope) {
	scope := f.scope()
	return scope.ReconcileNormal(context.Background()), scope
}

// upToDate returns the WorkersUpToDate condition of the pool.
func (f *rolloutFixture) upToDate() *metav1.Condition {
	return condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
}

// cordoned returns the names of the cordoned Nodes, sorted.
func (f *rolloutFixture) cordoned() []string {
	var names []string
	for _, node := range readNodes(f.t, f.workload) {
		if node.Spec.Unschedulable {
			names = append(names, node.Name)
		}
	}
	return names
}

// lease returns the disruption token Lease, or nil.
func (f *rolloutFixture) lease() *coordinationv1.Lease {
	f.t.Helper()
	lease := &coordinationv1.Lease{}
	err := f.mgmt.Get(context.Background(), client.ObjectKey{Namespace: poolTestNamespace, Name: DisruptionTokenName(poolTestCluster)}, lease)
	if apierrors.IsNotFound(err) {
		return nil
	}
	NewWithT(f.t).Expect(err).NotTo(HaveOccurred())
	return lease
}

// inPhase records a replace of w0 in phase whose drain started ten minutes ago, with the token held; past Draining its
// volume detach wait began five minutes ago (detachWaitBegan).
func (f *rolloutFixture) inPhase(phase infrav1.WorkerDisruptionPhase) {
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace, Phase: phase,
		WorkerIDs: []string{"w0"}, DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
		VolumeDetachStartTime: detachWaitBegan(phase)}
}

// drainedVictim cordons w0's Node for the pool as an earlier reconcile would have and removes its pod.
func (f *rolloutFixture) drainedVictim() {
	f.t.Helper()
	g := NewWithT(f.t)
	helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0"})
	g.Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
	g.Expect(f.workload.Delete(context.Background(), workloadPod("web-w0", ""))).To(Succeed())
	f.calls.all()
}

// setClusterCache makes cache the scope's ClusterCache from the next reconcile on, also once a first reconcile has
// built the scope parameters (poolFixture.scope keeps them, with the management cluster, across reconciles): the empty
// fake for a workload cluster that is not connected, the fixture's own for one that is connected (again). cache is the
// ClusterCache.
func (f *rolloutFixture) setClusterCache(cache clustercache.ClusterCache) {
	f.clusterCache = cache
	if f.params != nil {
		f.params.ClusterCache = cache
	}
}

// afterCall records the replace of w0 in phase WaitingForIBM with the call sent at sentAt, the victim drained.
func (f *rolloutFixture) afterCall(sentAt time.Time) {
	f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
	f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(sentAt)
	f.pool.Status.LastDisruptionTime = metav1.NewTime(sentAt)
	f.drainedVictim()
}

// addReplacement lists w0 as deleted and its replacement w4 in us-south-1 in state, deletes w0's Node as IBM does while it
// deletes a replaced worker (observed on IBM Cloud), and creates w4's Node, Ready since readySince.
func (f *rolloutFixture) addReplacement(state string, readySince time.Time) {
	f.t.Helper()
	NewWithT(f.t).Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w0")}})).To(Succeed())
	w4 := poolWorker("w4", "us-south-1", state, "normal")
	f.workers = append(withState(f.workers, WorkerStateDeleted, "w0"), w4)
	node := victimNode("10.0.0.5", "w4")
	node.CreationTimestamp = metav1.NewTime(readySince)
	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readySince)
	NewWithT(f.t).Expect(f.workload.Create(context.Background(), node)).To(Succeed())
}

func TestMachinePoolScopeRollout(t *testing.T) {
	t.Run("one_replace_drains_then_calls_ReplaceWorker_update_true_then_waits_for_the_replacement", testRolloutReplacesOneWorker)
}

// testRolloutReplacesOneWorker follows one replace reconcile by reconcile: every worker is a minor behind after a
// control plane upgrade, IBM's order picks w0, and the phases run Draining → WaitingForVolumeDetach → WaitingForIBM →
// WaitingForRemoval → WaitingForReplacement → idle. gomock.InOrder proves that ReplaceWorker comes once, with
// update=true, after the drain, and its DoAndReturn that phase WaitingForIBM is persisted and the pod gone when it is
// sent.
func testRolloutReplacesOneWorker(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).DoAndReturn(
		func(context.Context, string, string, string, bool) error {
			g.Expect(f.persisted).To(HaveLen(1), "status is persisted before the call")
			g.Expect(f.persisted[0].Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			g.Expect(f.persisted[0].IBMRequestTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
			pods := &corev1.PodList{}
			g.Expect(f.workload.List(context.Background(), pods, client.MatchingFields{"spec.nodeName": sdNodeName("w0")})).To(Succeed())
			g.Expect(pods.Items).To(BeEmpty(), "no replace while the victim still runs evictable pods")
			return nil
		})
	gomock.InOrder(append(append(append(f.expect(), f.expect()...), f.expect()...), replace)...)

	// 1. Every gate passes, the token is taken, w0's Node is cordoned and its pod evicted; no other Node is touched.
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.calls.all()).To(Equal([]string{"list nodes", "cordon 10.0.0.1", "list pods 10.0.0.1", "evict apps/web-w0"}))
	g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
		Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0"}, DrainStartTime: metav1.NewTime(poolTestNow)}))
	g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateDrainingNodeReason))
	g.Expect(f.upToDate().Message).To(Equal("replaced 0 of 4; worker w0 (MinorBehind): cordoning every victim Node, then evicting their pods"))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Status).To(Equal(metav1.ConditionTrue),
		"WorkersUpToDate is not part of the pool's readiness")
	g.Expect(f.events()).To(ConsistOf("Normal DrainStarted cordoning 1 Nodes of pool workers, then evicting their pods"))

	// 2. The pod is gone: on to the volume detach wait.
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	g.Expect(f.events()).To(ConsistOf("Normal DrainCompleted the 1 Nodes of pool workers are drained"))

	// 3. Volumes detached, the pre-call gate passes: WaitingForIBM is persisted, then ReplaceWorker(update=true) once.
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
	g.Expect(f.events()).To(ConsistOf("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with update=true (MinorBehind)"))
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReplacingWorkerReason))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "the victim stays cordoned")

	// 4. IBM deletes w0: wait, no second call.
	f.workers = withState(f.workers, WorkerStateDeleting, "w0")
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 1 of 4; worker w0 (MinorBehind): "),
		"the worker IBM removes has handed its place over")

	// 5. w0 is deleted and its replacement w4 provisions: WaitingForReplacement.
	f.addReplacement("provisioning", poolTestNow.Add(2*time.Minute))
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))
	g.Expect(f.pool.Spec.ProviderIDList).NotTo(ContainElement(providerIDOf("w0")))

	// 6. w4 is provisioning: the replace waits for it.
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("worker w4 not yet deployed, normal and Ready"))

	// 7. w4 is deployed and its Node Ready: the token is released, status.disruption cleared, and the rollout moves on.
	f.workers = withState(f.workers, WorkerStateDeployed, "w4")
	// The replacement runs IBM's newest fix pack of the control plane minor, which IBM offers it no newer one of.
	f.workers[len(f.workers)-1].KubeVersionActual, f.workers[len(f.workers)-1].KubeVersionTarget = "1.36.5_1545", "1.36.5_1545"
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
	g.Expect(f.upToDate().Message).To(Equal("replaced 1 of 4; the next worker starts once the cluster has settled"))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Status).To(Equal(metav1.ConditionFalse))
	g.Expect(f.resolver.holders).To(HaveEach(BeAssignableToTypeOf(&infrav1.IBMCloudManagedCluster{})), "every holder is the InfraCluster")

	// 8. Between workers only the settle delay holds the next one: RollingOut, w1 not cordoned yet.
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 1 of 4; worker w2 (MinorBehind): IBMCloudManagedMachinePool workers removed workers at "),
		"IBM's order picks the next worker by zone, then ID")
	g.Expect(f.cordoned()).To(BeEmpty())
}

// TestMachinePoolScopeRolloutGates checks every gate of the Gated step for a due worker: each one reports its reason
// on WorkersUpToDate, cordons nothing, records no status.disruption and sends no ReplaceWorker (gomock).
func TestMachinePoolScopeRolloutGates(t *testing.T) {
	testCases := []struct {
		name        string
		modify      func(f *rolloutFixture)
		wantReason  string
		wantMessage string
		wantOutcome Outcome
	}{
		{name: "unsupported_cluster_state", wantReason: string(ReasonWaitingForClusterState),
			modify:      func(f *rolloutFixture) { f.cp.Status.State = "unsupported" },
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): " + clusterStateMessage(poolTestClusterID, "unsupported")},
		{name: "scaled_down_cluster_state", wantReason: string(ReasonWaitingForClusterState),
			modify:      func(f *rolloutFixture) { f.cp.Status.State = "scaled_down" },
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): " + clusterStateMessage(poolTestClusterID, "scaled_down")},
		{name: "control_plane_pending_IBM_patch", wantReason: string(ReasonWaitingForControlPlaneUpgrade),
			modify: func(f *rolloutFixture) { f.cp.Status.ControlPlaneVersion.Target = "1.36.6_1540" },
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): IBM cluster " + poolTestClusterID + " is updating its control plane from " +
				"1.36.5_1537 to 1.36.6_1540; workers are replaced once the control plane update has finished, so that they come back on the control plane's version"},
		{name: "control_plane_update_requested_by_CAPIBM", wantReason: string(ReasonWaitingForControlPlaneUpgrade),
			modify: func(f *rolloutFixture) {
				f.cp.Status.Conditions = []metav1.Condition{{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition,
					Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason}}
			}},
		{name: "another_worker_is_changing", wantReason: string(ReasonWaitingForSettledCluster),
			modify: func(f *rolloutFixture) { f.workers = withState(f.workers, "provisioning", "o1") },
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): worker o1 is provisioning; workers are removed only while no " +
				"worker of the cluster is changing"},
		{name: "the_settle_delay_of_another_pool_names_it", wantReason: string(ReasonWaitingForSettledCluster),
			modify: func(f *rolloutFixture) {
				other := poolObject("other", "other")
				other.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Minute))
				f.others = append(f.others, other)
			},
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): IBMCloudManagedMachinePool other removed workers at " +
				"2026-11-16T11:59:00Z; the next removal waits until 2026-11-16T12:02:00Z, so that IBM's worker list shows the last one"},
		{name: "an autoscaled pool", wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason, wantOutcome: Done(),
			modify: func(f *rolloutFixture) { f.ibmPool.AutoscaleEnabled = true }},
		{name: "auto-rebalance disabled in the worker's zone", wantReason: string(ReasonAutoRebalanceDisabled),
			modify: func(f *rolloutFixture) { f.ibmPool.Zones[0].AutobalanceEnabled = false }},
		{name: "the workload cluster is not connected", wantReason: string(ReasonWaitingForWorkloadCluster),
			modify: func(f *rolloutFixture) { f.clusterCache = clustercache.NewFakeEmptyClusterCache() }},
		{name: "both_exclusions_still_need_the_workload_cluster_for_a_replace", wantReason: string(ReasonWaitingForWorkloadCluster),
			modify: func(f *rolloutFixture) {
				f.clusterCache = clustercache.NewFakeEmptyClusterCache()
				f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: "",
					clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: ""}
			}},
		{name: "another pool holds the token", wantReason: string(ReasonWaitingForDisruptionToken),
			modify: func(f *rolloutFixture) {
				f.others = append(f.others, heldLease("other/uid-other"), poolObject("other", "other"))
			},
			wantMessage: "replaced 0 of 4; worker w0 (MinorBehind): another pool of the Cluster holds the disruption token; one pool of " +
				"the Cluster removes workers at a time"},
		{name: "another pool's drain-owner marker on a Node", wantReason: string(ReasonWaitingForDisruptionToken),
			modify: func(f *rolloutFixture) {
				f.others = append(f.others, poolObject("other", "other"))
				helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
				nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"o0"})
				NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: poolTestNamespace + "/other"})).To(Succeed())
			}},
		// A worker IBM failed to provision has no Node and no version, so it is never due; a replace that started next to
		// it would wait for it after its IBM call for as long as it stays broken, holding the Cluster's token.
		{name: "a_worker_IBM_failed_to_provision_holds_the_rollout_of_its_pool", wantReason: string(ReasonWorkersNotReady),
			modify: func(f *rolloutFixture) {
				f.workers = withState(f.workers, "provision_failed", "w3")
				f.workers[3].KubeVersionActual, f.workers[3].KubeVersionTarget = "", ""
				NewWithT(f.t).Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w3")}})).To(Succeed())
			},
			// w3 is not due, so the progress counts it as up to date.
			wantMessage: "replaced 1 of 4; worker w0 (MinorBehind): a replace starts only once every other worker of the pool is " +
				"deployed, healthy and Ready for spec.template.spec.minReadySeconds, because it waits for all of them before it " +
				"completes; waiting for worker w3 of the pool; repair or replace a worker that stays broken (for example " +
				"`ibmcloud ks worker replace`)"},
		{name: "a_worker_of_the_victim's_zone_that_is_not_healthy_holds_the_rollout", wantReason: string(ReasonWorkersNotReady),
			modify: func(f *rolloutFixture) {
				// w2 is on the control plane minor, so not due; an unhealthy worker that is due would be replaced
				// first.
				f.workers[2] = poolWorker("w2", "us-south-1", WorkerStateDeployed, "critical")
			}},
		{name: "a_Node_of_another_zone_that_is_not_Ready_holds_the_rollout", wantReason: string(ReasonWorkersNotReady),
			modify: func(f *rolloutFixture) {
				node := &corev1.Node{}
				NewWithT(f.t).Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: sdNodeName("w3")}, node)).To(Succeed())
				node.Status.Conditions[0].Status = corev1.ConditionFalse
				NewWithT(f.t).Expect(f.workload.Status().Update(context.Background(), node)).To(Succeed())
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0", "w1", "w2", "w3")
			tc.modify(f)
			cordonedBefore := f.cordoned()
			f.expect()
			want := tc.wantOutcome
			if want.Kind == "" {
				want = NotDone(IntervalGuarded, tc.wantReason)
			}
			g.Expect(f.reconcile()).To(Equal(want))
			g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
			g.Expect(f.upToDate().Reason).To(Equal(tc.wantReason))
			if tc.wantMessage != "" {
				g.Expect(f.upToDate().Message).To(Equal(tc.wantMessage))
			}
			g.Expect(f.cordoned()).To(Equal(cordonedBefore), "nothing is cordoned before every gate passed")
			g.Expect(f.calls.count("evict")).To(BeZero())
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			if lease := f.lease(); lease != nil {
				g.Expect(lease.Spec.HolderIdentity).NotTo(Equal(ptr.To(DisruptionTokenHolder(f.pool))), "the token is not taken")
			}
		})
	}
	// A pool that went mid-drain without reverting its cordons (its finalizer removed by hand) left its marker on the Node
	// of the worker to replace; it holds nothing, and the replace drains that Node as its own.
	t.Run("the_victim's_Node_marked_by_a_pool_that_no_longer_exists_is_drained_for_this_pool", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](3600)
		cordonForGonePool(t, f.workload, sdNodeName("w0"), poolTestNamespace+"/gone")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		expectTakenOver(t, f.workload, sdNodeName("w0"), f.pool, poolTestNow)
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(BeTemporally("==", poolTestNow))
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonDrainingNode)))
	})
}

// TestMachinePoolScopeRolloutBelowClusterMinimum replaces a worker of a cluster that has only IBM's minimum of workers:
// a 1-worker IKS cluster and a 2-worker ROKS cluster. IBM's minimum does not hold a replace, which keeps the pool's size
// (ClusterMinimumHoldsReplace, confirmed by the IKS API team on 2026-11-28), so no gate asks for a temporary extra
// worker: the replace takes the token, drains, sends ReplaceWorker once, and then waits for the replacement while the
// cluster runs below its minimum (no ready worker on IKS, one on ROKS), without any hold for it.
func TestMachinePoolScopeRolloutBelowClusterMinimum(t *testing.T) {
	testCases := []struct {
		name string
		// modify gives the cluster its minimum of workers, all in us-south-1 and a minor behind.
		modify func(f *rolloutFixture)
		// readyDuringGap is the number of ready workers while IBM replaces w0.
		readyDuringGap int
	}{
		{name: "a_1_worker_IKS_cluster_replaces_its_only_worker", readyDuringGap: 0, modify: func(f *rolloutFixture) {
			f.pool.Spec.Zones = []infrav1.WorkerPoolZone{{Name: "us-south-1"}}
			f.machinePool.Spec.Replicas = ptr.To[int32](1)
			f.ibmPool = ibmPool("workers", 1, "us-south-1")
			f.workers = []kubernetesservice.Worker{behind(poolWorker("w0", "us-south-1", WorkerStateDeployed, "normal"))}
		}},
		{name: "a_2_worker_ROKS_cluster_replaces_a_worker_without_a_third_one", readyDuringGap: 1, modify: func(f *rolloutFixture) {
			f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
			f.pool.Spec.Zones = []infrav1.WorkerPoolZone{{Name: "us-south-1"}}
			f.machinePool.Spec.Replicas = ptr.To[int32](2)
			f.ibmPool = ibmPool("workers", 2, "us-south-1")
			f.workers = []kubernetesservice.Worker{behind(poolWorker("w0", "us-south-1", WorkerStateDeployed, "normal")),
				behind(poolWorker("w2", "us-south-1", WorkerStateDeployed, "normal"))}
		}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0")
			tc.modify(f)
			replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
			gomock.InOrder(append(append(append(f.expect(), f.expect()...), f.expect()...), replace)...)

			// 1. Every gate passes at the minimum: the token is taken and w0's Node cordoned.
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
			g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}))
			g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))

			// 2. and 3. The drain ends, the pre-call gate passes too, and ReplaceWorker goes out once.
			f.clock.Step(20 * time.Second)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
			f.clock.Step(20 * time.Second)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))

			// 4. IBM deleted w0 and provisions w4: the cluster runs below its minimum, and the replace just waits for w4.
			f.addReplacement("provisioning", poolTestNow.Add(2*time.Minute))
			ready := 0
			for _, w := range f.workers {
				if IsWorkerReady(w) {
					ready++
				}
			}
			g.Expect(ready).To(Equal(tc.readyDuringGap))
			g.Expect(ready).To(BeNumerically("<", ClusterMinimumWorkers(f.cp.Spec.Distribution)), "the gap is below IBM's minimum")
			f.expect()
			f.clock.Step(30 * time.Second)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))
			g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForReplacementReason))
		})
	}
}

// TestMachinePoolScopeRolloutWaitsForTheOtherWorkers follows a rollout in a pool with a worker IBM failed to provision
// (it has no Node and no version, so it is never due): the replace waits before its first cordon, without the Cluster's
// disruption token, and starts once the worker is repaired; a worker whose Node soaks for minReadySeconds holds the
// replace until the soak ends, and the scope names that time for the requeue.
func TestMachinePoolScopeRolloutWaitsForTheOtherWorkers(t *testing.T) {
	t.Run("a_rollout_after_waits_for_a_broken_worker_then_starts", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(-time.Hour))
		f.workers = withState(f.workers, "provision_failed", "w3")
		f.workers[3].KubeVersionActual, f.workers[3].KubeVersionTarget = "", ""
		g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w3")}})).To(Succeed())
		for range 3 {
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWorkersNotReady))))
			g.Expect(f.upToDate().Message).To(ContainSubstring("worker w0 (RolloutRequested): a replace starts only once every other worker"))
			g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for worker w3 of the pool"))
			g.Expect(f.lease()).To(BeNil(), "the Cluster's disruption token stays free for the other pools")
			g.Expect(f.cordoned()).To(BeEmpty())
			f.clock.Step(6 * time.Hour)
		}

		// A human replaced w3; its new Node is newer than spec.rollout.after, so it is not due itself.
		f.workers[3] = poolWorker("w3", "us-south-2", WorkerStateDeployed, "normal")
		node := victimNode(sdNodeName("w3"), "w3")
		node.CreationTimestamp = metav1.NewTime(f.clock.Now())
		g.Expect(f.workload.Create(context.Background(), node)).To(Succeed())
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	})
	t.Run("a_Node_that_soaks_for_minReadySeconds_holds_the_replace_until_the_soak_ends", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2")
		f.machinePool.Spec.Template.Spec.MinReadySeconds = ptr.To[int32](300)
		node := &corev1.Node{}
		g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: sdNodeName("w3")}, node)).To(Succeed())
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(poolTestNow.Add(-time.Minute))
		g.Expect(f.workload.Status().Update(context.Background(), node)).To(Succeed())
		f.expect()
		outcome, scope := f.reconcileScope()
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWorkersNotReady))))
		g.Expect(scope.RolloutRecheckAt()).To(BeTemporally("==", poolTestNow.Add(4*time.Minute)))
		g.Expect(f.lease()).To(BeNil())

		f.clock.Step(4 * time.Minute)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	})
}

// TestMachinePoolScopeRolloutReleasesAnIdleToken plays a disruption token this pool took for a replace that recorded
// nothing (its first cordon failed, or the controller stopped right after the Lease create) and whose worker is no
// longer due: an idle pool releases it, or every other pool of the Cluster would wait for it until a human deleted the
// Lease. Without the workload cluster this pool's drain-owner markers cannot be read, so the token is kept.
func TestMachinePoolScopeRolloutReleasesAnIdleToken(t *testing.T) {
	t.Run("an_idle_pool_releases_it_and_another_pool_can_take_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		other := poolObject("other", "other")
		f.others = append(f.others, other, heldLease(DisruptionTokenHolder(f.pool)))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.lease()).To(BeNil())
		otherToken, err := NewDisruptionToken(DisruptionTokenParams{Client: f.mgmt, APIReader: f.mgmt, Clock: f.clock,
			Cluster: f.cluster, Pool: other})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(otherToken.Status(context.Background())).To(Equal(TokenStatus{State: TokenNotHeld}))
	})
	t.Run("a_growing_pool_releases_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("another_pool's_token_is_kept", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		other := poolObject("other", "other")
		f.others = append(f.others, other, heldLease(DisruptionTokenHolder(other)))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(other))))
	})
	t.Run("without_the_workload_cluster_it_is_kept", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	})
}

// TestMachinePoolScopeRolloutCordonsTheVictimBeforeTheCall: the in-place replace of w0 has drained its Node and waits
// for its volumes when the Node is registered again (its Node object deleted and created again, which drops CAPIBM's
// cordon, markers and load-balancer label) with no pod on it. The drain check cordons it again before it reads it as
// drained, so ReplaceWorker goes out with the Node cordoned and out of the load balancers' pools, and the scheduler
// cannot place a pod there between the check and the call.
func TestMachinePoolScopeRolloutCordonsTheVictimBeforeTheCall(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0")
	f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	f.drainedVictim()
	registerNodeAgain(t, f.workload, sdNodeName("w0"), "w0")
	g.Expect(f.cordoned()).To(BeEmpty())
	f.expect()
	f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).DoAndReturn(
		func(context.Context, string, string, string, bool) error {
			g.Expect(cordonedFor(t, f.workload, sdNodeName("w0"), f.pool)).To(BeTrue(), "w0's Node is cordoned at the call")
			return nil
		})
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.calls.count("evict")).To(BeZero(), "no pod to evict")
}

// TestMachinePoolScopeRolloutPreCallGate checks the pre-call cluster-state gate of the replace: the cluster turns
// scaled_down or unsupported during the drain, so the pre-call gate sends no ReplaceWorker and holds with the Node
// cordoned; back to normal, exactly one call goes out. unavailable does not hold it (confirmed by the IKS API team).
func TestMachinePoolScopeRolloutPreCallGate(t *testing.T) {
	for _, state := range []string{"scaled_down", "unsupported"} {
		t.Run("no_ReplaceWorker_while_"+state, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0")
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
			f.drainedVictim()
			f.cp.Status.State = state
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue())
			g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "the drained Node stays cordoned")
			g.Expect(f.upToDate().Message).To(ContainSubstring("IBM cluster " + poolTestClusterID))

			// The cluster is normal again: exactly one ReplaceWorker.
			f.cp.Status.State = "normal"
			f.mgmt = nil
			f.params = nil
			f.expect()
			f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		})
	}
}

// TestMachinePoolScopeRolloutCallOutcomes checks IBM's answers to ReplaceWorker: 404 and 204 go on to the removal,
// 409 waits, a 5xx is retried only after DisruptionSettleDelay, E1437 holds with the Node cordoned and is repeated at
// most once per DisruptionSettleDelay.
func TestMachinePoolScopeRolloutCallOutcomes(t *testing.T) {
	ready := func(t *testing.T) *rolloutFixture {
		t.Helper()
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.drainedVictim()
		return f
	}
	t.Run("404_the_worker_is_gone_and_the_replace_goes_on", func(t *testing.T) {
		g := NewWithT(t)
		f := ready(t)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(apiError(kubernetesservice.OpReplaceWorker, http.StatusNotFound, ""))
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
		g.Expect(f.events()).To(BeEmpty(), "WorkerReplaceRequested only for an accepted call")
	})
	t.Run("409_waits_without_a_second_call", func(t *testing.T) {
		g := NewWithT(t)
		f := ready(t)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(apiError(kubernetesservice.OpReplaceWorker, http.StatusConflict, ""))
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.upToDate().Message).To(ContainSubstring("IBM reports an operation in progress on the workers"))
		f.expect()
		f.clock.Step(DisruptionSettleDelay - time.Second)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))), "no second call within the delay")
	})
	t.Run("5xx_is_transient_and_retried_only_after_DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := ready(t)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(apiError(kubernetesservice.OpReplaceWorker, http.StatusInternalServerError, "E0004"))
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow), "the attempt is recorded")
		f.expect()
		f.clock.Step(time.Minute)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))), "the workers are re-listed, no call")
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
		f.clock.Step(DisruptionSettleDelay)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("E1437_holds_with_the_Node_cordoned_and_is_repeated_at_most_once_per_DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := ready(t)
		e1437 := apiError(kubernetesservice.OpReplaceWorker, http.StatusBadRequest, ClusterMinimumErrorCode)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(e1437)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}))
		refused := f.upToDate().DeepCopy()
		g.Expect(refused.Reason).To(Equal(string(ReasonWaitingForClusterMinimum)))
		g.Expect(refused.Message).To(Equal("replaced 3 of 4; worker w0 (MinorBehind): " + replaceRefusalMessage(ReasonWaitingForClusterMinimum)))

		// Within the delay: the hold is kept, the same condition, no call.
		f.expect()
		f.clock.Step(time.Minute)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.upToDate().Message).To(Equal(refused.Message), "no churn: the hold writes nothing new")

		// After the delay the call is repeated once.
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(e1437)
		f.clock.Step(DisruptionSettleDelay)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
	})
	// A 403 for a missing Kubernetes Service role is reported on WorkersUpToDate, where the replace reports its steps, and
	// kept there while the replace waits out DisruptionSettleDelay: WorkerPoolReady is reported afresh from IBM's pool
	// on every reconcile, and the reconcile that the status patch triggers at once would otherwise hide the cause behind
	// "the IBM call was sent at ...", with the Node cordoned and the Cluster's token held.
	t.Run("an answer DisruptionCallOutcome leaves alone goes to the common error handling", func(t *testing.T) {
		g := NewWithT(t)
		f := ready(t)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(apiError(kubernetesservice.OpReplaceWorker, http.StatusForbidden, "E3e8a"))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM), "the phase stays")
		refused := f.upToDate().DeepCopy()
		g.Expect(refused.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason))
		g.Expect(refused.Message).To(Equal("replaced 3 of 4; worker w0 (MinorBehind): IBM Cloud refused the CAPIBM controller " +
			"identity (HTTP 403, code E3e8a) while replacing worker w0 of IBM cluster " + poolTestClusterID + "; grant it " +
			poolKubernetesServiceRoles + " (the IAM roles of the managed Kubernetes book)"))
		poolReady := condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).DeepCopy()
		g.Expect(poolReady.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReason), "the pool itself is ready")

		f.clock.Step(time.Second)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, MachinePoolIBMAPIErrorReason)), "no second call")
		g.Expect(f.upToDate()).To(Equal(refused), "the permission message stays")
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)).To(Equal(poolReady), "no flip")
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}))

		// After the delay the replace is requested again, and the same answer writes the same condition.
		f.clock.Step(DisruptionSettleDelay)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(apiError(kubernetesservice.OpReplaceWorker, http.StatusForbidden, "E3e8a"))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.upToDate()).To(Equal(refused))
	})
}

// TestMachinePoolScopeRolloutAborts checks how a replace is given up: a trigger gone before the call or after a call
// IBM refused synchronously (LastCallRefused) aborts at once; after any other call attempt the replace waits
// WorkerStuckAfter; a worker IBM removes out of band is waited out, then the replace aborts without a call. Without the
// workload cluster nothing is given up, and a replace that only spec.rollout.after keeps due makes no IBM call (its
// first or a repeated one) until the workload cluster dates the victim's Node.
func TestMachinePoolScopeRolloutAborts(t *testing.T) {
	automatic := func(t *testing.T) *rolloutFixture {
		t.Helper()
		f := newRolloutFixture(t, nil)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.workers[0] = withFixPack(f.workers[0])
		return f
	}
	t.Run("the_policy_set_back_to_Manual_before_the_call_reverts_only_CAPIBM's_cordon", func(t *testing.T) {
		g := NewWithT(t)
		f := automatic(t)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()), "nothing is left to roll")
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: the reason " +
			"for the removal went away before the IBM call; uncordoning what CAPIBM cordoned"))
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason))
	})
	t.Run("the_policy_set_back_to_Manual_before_the_call_gives_up_a_minor-behind_replace_too", func(t *testing.T) {
		// The Manual policy holds minors as it holds fix packs, so a minor-behind victim is no longer due either.
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect() // no ReplaceWorker: gomock fails the test on one
		g.Expect(f.reconcile()).To(Equal(Done()), "nothing is left to roll")
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason))
	})
	t.Run("the_policy_set_back_to_Manual_before_the_call_gives_up_a_CA_rotation's_replace_and_reports_the_wait", func(t *testing.T) {
		// Manual stays manual: CAPIBM replaces a worker for a CA rotation only under Automatic, so the victim is no longer
		// due, and the pool reports the workers the rotation waits for instead.
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		withCACutoff(f.cp)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect() // no ReplaceWorker: gomock fails the test on one
		g.Expect(f.reconcile()).To(Equal(Done()), "nothing is left to roll")
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason))
		g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](4)), "the rotation still waits for every worker")
	})
	t.Run("E1437_then_the_trigger_goes_away_aborts_at_once", func(t *testing.T) {
		g := NewWithT(t)
		f := automatic(t)
		f.afterCall(poolTestNow.Add(-time.Minute))
		f.pool.Status.Conditions = append(f.pool.Status.Conditions, metav1.Condition{
			Type: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, Status: metav1.ConditionFalse,
			Reason: string(ReasonWaitingForClusterMinimum), LastTransitionTime: metav1.NewTime(poolTestNow),
			Message: "replaced 0 of 4; worker w0 (PatchAvailable): " + replaceRefusalMessage(ReasonWaitingForClusterMinimum)})
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect()
		f.reconcile()
		g.Expect(f.cordoned()).To(BeEmpty(), "IBM never acts on a refused call")
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: " +
			"the reason for the removal went away after IBM refused the call of")))
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	// IBM retries an accepted worker operation until it is done, so the replace never gives up on a call IBM took
	// because of the time alone; past WorkerStuckAfter the wait is only reported.
	t.Run("a call IBM's listing shows it took is waited out however long, and reported", func(t *testing.T) {
		g := NewWithT(t)
		f := automatic(t)
		f.afterCall(poolTestNow.Add(-time.Minute))
		f.workers = withPendingDelete(f.workers, "w0")
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "IBM removes the worker")
		f.expect()
		f.clock.Step(WorkerStuckAfter)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWorkerOperationStuck))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "time alone never uncordons a worker IBM may still remove")
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkerOperationStuck)))
		g.Expect(f.upToDate().Message).To(ContainSubstring("IBM has not removed the workers 60 minutes after the call"))
		g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationReplace))
		g.Expect(f.lease()).NotTo(BeNil(), "the disruption token stays held")
	})
	// A replace IBM accepted shows pendingOperation "delete" on its victim at once (observed on IBM Cloud), so a victim
	// without it DisruptionSettleDelay after the call was never taken (a server error or timeout whose request went
	// nowhere): a replace that is no longer wanted is then given up instead of waiting for ever.
	t.Run("without the refusal record a call IBM's listing shows it never took is given up after DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := automatic(t)
		f.afterCall(poolTestNow.Add(-time.Minute))
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "IBM's listing may not show the call yet")
		g.Expect(f.upToDate().Message).To(ContainSubstring("no second call is made, and the Nodes stay cordoned until IBM has removed the workers"))
		f.events()

		f.clock.Step(DisruptionSettleDelay)
		f.expect()
		f.reconcile()
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: " +
			"the reason for the removal went away, and IBM's listing shows that IBM never took the call of")))
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	t.Run("restart_idempotency_a_worker_already_deleting_gets_no_call", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-10 * time.Minute))
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("a worker IBM removes out of band before the call is waited out, then the replace aborts", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.drainedVictim()
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.expect()
		// The replace holds (guardedPoll); the pool, whose worker IBM is deleting, polls sooner (rolloutOutcome).
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyProvisioningReason)))
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonReplacingWorker)))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}))
		g.Expect(f.upToDate().Message).To(ContainSubstring("IBM removes the workers without a CAPIBM call"))

		f.workers = withState(f.workers, WorkerStateDeleted, "w0")
		f.expect()
		f.clock.Step(30 * time.Second)
		f.reconcile()
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("an abort waits for the workload cluster to uncordon", func(t *testing.T) {
		g := NewWithT(t)
		f := automatic(t)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining), "nothing is given up")
		g.Expect(f.lease()).NotTo(BeNil())
	})
	// Without the workload cluster the victim's Node cannot be dated, and only its creation time says whether a passed
	// spec.rollout.after asks for it. CAPIBM never clears that field, so a pool that rolled once keeps a passed one that
	// asks for no worker any more. A replace that CAPIBM picked under Automatic and that the policy set back to Manual
	// no longer allows must not go out on it, even once the drain and volume-detach time limits have run out: it waits
	// for the workload cluster, which then dates the Node and gives the replace up.
	for _, tc := range []struct {
		name     string
		modify   func(f *rolloutFixture)
		wantIdle string
	}{
		{name: "a_CA_rotation's_replace", modify: func(f *rolloutFixture) { withCACutoff(f.cp) },
			wantIdle: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason},
		{name: "a_CA_rotation's_replace_of_a_worker_a_minor_behind", modify: func(f *rolloutFixture) {
			withCACutoff(f.cp)
			f.lagBehind("w0")
		}, wantIdle: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason},
		{name: "an_operating_system_replace", modify: changeOperatingSystem,
			wantIdle: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason},
		{name: "a_minor-behind_replace", modify: func(f *rolloutFixture) { f.lagBehind("w0") },
			wantIdle: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason},
	} {
		t.Run("the_policy_set_back_to_Manual_without_the_workload_cluster_holds_"+tc.name+"_until_the_Node_is_dated_then_gives_it_up", func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
			tc.modify(f)
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
			f.drainedVictim()
			f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
			// A rollout.after of an earlier rollout: passed, and older than every Node, so it asks for no worker.
			f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-6 * time.Hour))
			f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](300)
			f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](300)
			connected := f.clusterCache
			f.clusterCache = clustercache.NewFakeEmptyClusterCache()
			for range 2 {
				f.expect() // no ReplaceWorker: gomock fails the test on one
				g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
				g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
				g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "no IBM call")
				g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
				g.Expect(f.upToDate().Message).To(ContainSubstring("the workload cluster is not connected, and only " +
					"spec.rollout.after (" + rfc3339(f.pool.Spec.Rollout.After.Time) + ") can make this worker due"))
				g.Expect(f.events()).To(BeEmpty())
				g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the replace")
				g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}))
				f.clock.Step(DisruptionSettleDelay)
			}

			// The workload cluster is back: the Node is a day old, newer than spec.rollout.after, so the replace is given up.
			f.setClusterCache(connected)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(Done()), "nothing is left to roll")
			g.Expect(f.cordoned()).To(BeEmpty())
			g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: the reason " +
				"for the removal went away before the IBM call; uncordoning what CAPIBM cordoned"))
			g.Expect(f.lease()).To(BeNil())
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			g.Expect(f.upToDate().Reason).To(Equal(tc.wantIdle))
		})
	}
	t.Run("without_the_workload_cluster_a_call_IBM_never_took_is_not_sent_again_for_spec.rollout.after_alone", func(t *testing.T) {
		// The repeat of a call that IBM's listing shows it never took (CallNotTaken) is an IBM call too: while only
		// spec.rollout.after keeps the victim due it waits for the workload cluster, and it goes out once the Node is
		// dated older than spec.rollout.after.
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(-time.Hour))
		sent := poolTestNow.Add(-DisruptionSettleDelay - time.Minute)
		f.afterCall(sent)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](300)
		f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](300)
		connected := f.clusterCache
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect() // no ReplaceWorker: gomock fails the test on one
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(BeTemporally("==", sent), "no second call")
		g.Expect(f.events()).To(BeEmpty())

		f.setClusterCache(connected)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.events()).To(ConsistOf("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with " +
			"update=true (RolloutRequested)"))
	})
}

// TestMachinePoolScopeRolloutReplacement checks the end of a replace (the phases WaitingForRemoval and
// WaitingForReplacement): WorkerOperationStuck, ReplacementNotCreated, and the minReadySeconds soak with its recheck
// time.
func TestMachinePoolScopeRolloutReplacement(t *testing.T) {
	t.Run("WorkerOperationStuck_after_WorkerStuckAfter", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-WorkerStuckAfter - time.Minute))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForRemoval
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWorkerOperationStuck))))
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkerOperationStuck)))
	})
	t.Run("ReplacementNotCreated_after_ReplacementNotCreatedAfter", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-ReplacementNotCreatedAfter))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForReplacement
		f.workers = withState(f.workers, WorkerStateDeleted, "w0")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacementNotCreated))))
		g.Expect(f.upToDate().Message).To(ContainSubstring("run `ibmcloud ks worker-pool rebalance` for this pool"))
	})
	// Without the Nodes, ReplaceProgress finds no Ready time for any worker; the message must blame the connection, not
	// IBM's worker health: every worker here is deployed, normal and Ready.
	t.Run("WaitingForReplacement_without_the_workload_cluster_says_the_Nodes_cannot_be_read", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-10 * time.Minute))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForReplacement
		f.addReplacement(WorkerStateDeployed, poolTestNow.Add(-5*time.Minute))
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
		// IBM lists the victim as deleted, so it has no class any more.
		g.Expect(f.upToDate().Message).To(Equal("replaced 4 of 4; worker w0: waiting for the replacement worker to be deployed " +
			"and its Node Ready (the workload cluster is not connected, so CAPIBM cannot read whether the Nodes are Ready; the " +
			"replace goes on once it is connected)"))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("the reconcile that enters WaitingForReplacement names no worker before it has read the Nodes", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-10 * time.Minute))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForRemoval
		f.addReplacement(WorkerStateDeployed, poolTestNow.Add(-5*time.Minute))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))
		g.Expect(f.upToDate().Message).To(Equal("replaced 4 of 4; worker w0: IBM removed the worker; waiting for its replacement"))
	})
	t.Run("the_next_worker_waits_for_minReadySeconds_and_the_scope_names_the_recheck_time", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1")
		f.machinePool.Spec.Template.Spec.MinReadySeconds = ptr.To[int32](300)
		f.afterCall(poolTestNow.Add(-10 * time.Minute))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForReplacement
		f.addReplacement(WorkerStateDeployed, poolTestNow.Add(-time.Minute))
		f.expect()
		outcome, scope := f.reconcileScope()
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
		g.Expect(scope.RolloutRecheckAt()).To(BeTemporally("==", poolTestNow.Add(4*time.Minute)))
		g.Expect(f.cordoned()).To(BeEmpty(), "w1 is not touched; w0's Node is gone")
		g.Expect(f.calls.count("find node")).To(Equal(4), "the pool's Nodes are found by provider ID")

		f.expect()
		f.clock.Step(4*time.Minute + time.Second)
		outcome, scope = f.reconcileScope()
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
		g.Expect(scope.RolloutRecheckAt().IsZero()).To(BeTrue())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
}

// TestMachinePoolScopeRolloutReports checks WorkersUpToDate while no worker is replaced, and the recheck time of a
// scheduled spec.rollout.after.
func TestMachinePoolScopeRolloutReports(t *testing.T) {
	future := poolTestNow.Add(2 * time.Hour)
	testCases := []struct {
		name        string
		modify      func(f *rolloutFixture)
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
		wantRecheck time.Time
	}{
		{name: "every worker up to date", wantStatus: metav1.ConditionTrue, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReason,
			wantMessage: "no worker of pool workers is due for replacement, and IBM offers none of them a newer fix pack or minor"},
		{name: "Manual_with_a_fix_pack_reports_PatchUpdateAvailable", wantStatus: metav1.ConditionFalse,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				for i := range 3 {
					f.workers[i] = withFixPack(f.workers[i])
				}
			},
			wantMessage: "3 of 4 workers can move to IBM fix pack 1.36.5_1545; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		{name: "a scheduled rollout.after is named and rechecked", wantStatus: metav1.ConditionFalse,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason, wantRecheck: future,
			modify: func(f *rolloutFixture) {
				f.workers[0] = withFixPack(f.workers[0])
				f.pool.Spec.Rollout.After = metav1.NewTime(future)
			},
			wantMessage: "1 of 4 workers can move to IBM fix pack 1.36.5_1545; spec.rollout.after rolls them at 2026-11-16T14:00:00Z, " +
				"or set spec.workerUpdates.policy: Automatic"},
		{name: "a passed rollout.after that the workers with a fix pack are newer than asks for a later time",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.workers[0] = withFixPack(f.workers[0])
				f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-time.Minute))
			},
			wantMessage: "1 of 4 workers can move to IBM fix pack 1.36.5_1545; spec.rollout.after 2026-11-15T11:59:00Z has passed and " +
				"rolls only workers whose Node is older: set a later time to roll them, or set spec.workerUpdates.policy: Automatic"},
		// The Manual policy holds minors as it holds fix packs: reported, never replaced on their own.
		{name: "Manual with workers a minor behind reports MinorUpdateAvailable and the mixed pool",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) { f.lagBehind("w0", "w1") },
			wantMessage: "2 of 4 workers run 1.35, below the control plane's minor 1.36; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the pool runs several minors (IBM creates the workers it adds, a scale-up's " +
				"too, on the control plane's minor; the Manual policy holds only the workers the pool has, and CAPIBM leaves the pool so)"},
		{name: "a minor behind and a fix pack of other workers are named together",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.lagBehind("w0")
				f.workers[2] = withFixPack(f.workers[2])
				f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
			},
			wantMessage: "1 of 4 workers run 1.35, below the control plane's minor 1.36, and 1 of 4 workers can move to IBM fix pack " +
				"1.36.5_1545; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic; the pool runs several " +
				"minors (IBM creates the workers it adds, a scale-up's too, on the control plane's minor; the Manual policy holds only the " +
				"workers the pool has, and CAPIBM leaves the pool so)"},
		// The next control plane minor is the nearest one IBM's upgrade path lists
		// (status.controlPlaneVersion.available of the control plane), and the rule is that of the control plane's
		// BlockedByWorkerSkew row (workerMinorSkewed).
		{name: "workers that would block the next control plane minor upgrade say so",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Status.ControlPlaneVersion.Available = []string{"1.37"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "1.34.12_1520", "1.36.5_1545")
				}
			},
			wantMessage: "4 of 4 workers run 1.34, below the control plane's minor 1.36; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		{name: "without a newer minor in IBM's upgrade path no control plane minor upgrade is named",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "1.34.12_1520", "1.36.5_1545")
				}
			},
			wantMessage: "4 of 4 workers run 1.34, below the control plane's minor 1.36; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		{name: "the nearest listed minor decides, whatever the order and entries at or below the control plane's",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				// 1.39 alone would block 1.35 workers (lowest 1.37); the nearest, 1.37, does not (lowest 1.35).
				f.cp.Status.ControlPlaneVersion.Available = []string{"1.39", "1.36", "not-a-minor", "1.37", "1.35"}
				f.lagBehind("w0", "w1", "w2", "w3")
			},
			wantMessage: "4 of 4 workers run 1.35, below the control plane's minor 1.36; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		// ROKS allows 1 minor of skew (IKS 2): workers one minor behind already block the next control plane minor
		// upgrade, while IKS workers one minor behind (the rows above) do not.
		{name: "ROKS workers one minor behind would block the next control plane minor upgrade",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "4.22.3_1537_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"4.23", "5.0"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.21.40_1540_openshift", "4.22.3_1540_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.21, below the control plane's minor 4.22; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		// Across OpenShift's major IBM counts 5.0 as one minor above 4.22, in 4.23's place (workerMinorSkewed, MinorsApart;
		// confirmed by the IKS API team, 2026-11-28): 4.21 workers are two minors below 5.0 and block it.
		{name: "ROKS workers two minors below a new major IBM lists would block it",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "4.22.3_1537_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.0"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.21.40_1540_openshift", "4.22.3_1540_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.21, below the control plane's minor 4.22; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		// While IBM's path lists no minor above the control plane's, no minor update can be requested, so the pool names
		// no block whatever its workers run: 4.21 workers, two minors below 5.0, would block any update from it.
		{name: "ROKS workers under a 5.0 control plane name no block while no newer minor is listed",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "5.0.2_1560_openshift"
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.21.40_1540_openshift", "5.0.2_1560_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.21, below the control plane's minor 5.0; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		// 4.22 workers are two minors below 5.1 in IBM's count, so they block the update from 5.0 to 5.1.
		{name: "ROKS 4.22 workers under a 5.0 control plane would block 5.1",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "5.0.2_1560_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.1"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.22.17_1545_openshift", "5.0.2_1560_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.22, below the control plane's minor 5.0; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		// 4.23 stands at 5.0's place in CAPIBM's default count (MinorsApart; not yet verified against IBM Cloud), so 4.23
		// workers are one minor below 5.1 and block nothing.
		{name: "ROKS 4.23 workers under a 5.0 control plane do not block 5.1",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "5.0.2_1560_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.1"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.23.3_1560_openshift", "5.0.2_1560_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.23, below the control plane's minor 5.0; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		// The next update is the nearest listed minor IBM counts as a minor step (nextControlPlaneMinor). For a 4.23
		// control plane 5.0 stands at its own place (CAPIBM's default count), so the next step is 5.1, two minors above
		// 4.22 workers, which block it although 5.0 would take them. Whether IBM lists 5.0 for a 4.23 control plane is
		// not yet known; the row pins what the pool says if it does.
		{name: "ROKS 4.22 workers under a 4.23 control plane listing 5.0 and 5.1 would block 5.1, the next minor step",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "4.23.3_1560_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.0", "5.1"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.22.17_1545_openshift", "4.23.3_1560_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.22, below the control plane's minor 4.23; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		// With 5.0 alone listed it is the only update the control plane can take, and 4.22 workers are one minor below 5.0
		// (confirmed by the IKS API team, 2026-11-28), so the pool names no block.
		{name: "ROKS 4.22 workers under a 4.23 control plane listing 5.0 alone block nothing",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "4.23.3_1560_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.0"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "4.22.17_1545_openshift", "4.23.3_1560_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.22, below the control plane's minor 4.23; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic"},
		// A major IBM has not placed in its order of minors (none exists as of 2026-11-28): CAPIBM's own default, as in
		// the control plane's BlockedByWorkerSkew row, holds every worker below the control plane's minor.
		{name: "ROKS workers below the control plane's minor would block a major IBM has not placed",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "5.9.1_1600_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"6.0"}
				for i := range 4 {
					f.workers[i] = versioned(f.workers[i], "5.8.4_1600_openshift", "5.9.1_1600_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 5.8, below the control plane's minor 5.9; set spec.rollout.after to roll them, or set " +
				"spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced (BlockedByWorkerSkew)"},
		// Every behind minor is judged, not only the first in ibmversion order: in CAPIBM's default count a 4.24 worker
		// (a hypothetical minor) would stand one minor below 5.2 and a 5.0 worker two, so the 5.0 workers block 5.2
		// although the first behind minor, 4.24, would not.
		{name: "ROKS workers of every behind minor are judged, not only the first",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				f.cp.Status.ControlPlaneVersion.Current = "5.1.1_1600_openshift"
				f.cp.Status.ControlPlaneVersion.Available = []string{"5.2"}
				for i := range 2 {
					f.workers[i] = versioned(f.workers[i], "4.24.2_1580_openshift", "5.1.1_1600_openshift")
				}
				for i := 2; i < 4; i++ {
					f.workers[i] = versioned(f.workers[i], "5.0.4_1580_openshift", "5.1.1_1600_openshift")
				}
			},
			wantMessage: "4 of 4 workers run 4.24 and 5.0, below the control plane's minor 5.1; set spec.rollout.after to roll them, " +
				"or set spec.workerUpdates.policy: Automatic; the next control plane minor upgrade waits until they are replaced " +
				"(BlockedByWorkerSkew)"},
		{name: "a scheduled rollout.after names when it takes the minor", wantRecheck: future,
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				f.lagBehind("w0", "w1", "w2", "w3")
				f.pool.Spec.Rollout.After = metav1.NewTime(future)
			},
			wantMessage: "4 of 4 workers run 1.35, below the control plane's minor 1.36; spec.rollout.after rolls them at 2026-11-16T14:00:00Z, " +
				"or set spec.workerUpdates.policy: Automatic"},
		{name: "up to date with a scheduled rollout.after", wantStatus: metav1.ConditionTrue, wantRecheck: future,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReason,
			modify:     func(f *rolloutFixture) { f.pool.Spec.Rollout.After = metav1.NewTime(future) },
			wantMessage: "no worker of pool workers is due for replacement, and IBM offers none of them a newer fix pack or minor; " +
				"spec.rollout.after replaces every worker whose Node is older at 2026-11-16T14:00:00Z"},
		{name: "MachinePool_version_is_ignored_and_named", wantStatus: metav1.ConditionTrue,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReason,
			modify:     func(f *rolloutFixture) { f.machinePool.Spec.Template.Spec.Version = "v1.30.0" },
			wantMessage: "no worker of pool workers is due for replacement, and IBM offers none of them a newer fix pack or minor; " +
				VersionIgnoredMessage},
		{name: "a passed rollout.after with Nodes newer than it replaces nothing", wantStatus: metav1.ConditionTrue,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateReason,
			modify: func(f *rolloutFixture) {
				f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-time.Minute))
			}},
		{name: "a passed rollout.after without the workload cluster says what it cannot read", wantStatus: metav1.ConditionFalse,
			wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason,
			modify: func(f *rolloutFixture) {
				f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(-time.Minute))
				f.clusterCache = clustercache.NewFakeEmptyClusterCache()
			},
			wantMessage: "spec.rollout.after 2026-11-16T11:59:00Z has passed; CAPIBM replaces every worker of pool workers whose " +
				"Node is older, and it reads the Nodes through the workload cluster, which is not connected"},
		// Manual stays manual: a CA rotation the control plane drives replaces no worker of a Manual pool on its own. The pool
		// reports the workers created before the cutoff and what replaces them; status.caRotation counts them
		// (TestMachinePoolScopeRolloutManualCARotation).
		{name: "under Manual a CA rotation reports the workers it waits for and how to replace them",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) { withCACutoff(f.cp) },
			wantMessage: "4 of 4 workers of pool workers (workers w0, w1, w2 and 1 more) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own: set spec.rollout.after to a time after 2026-11-16T10:00:00Z to replace them, " +
				"drained, as spec.rollout.strategy says, with IBM's update (onto the control plane's minor and IBM's newest fix pack of it), or set " +
				"spec.workerUpdates.policy: Automatic"},
		{name: "under Manual a CA rotation names a passed rollout.after that lies before its cutoff",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) {
				withCACutoff(f.cp)
				f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-time.Minute))
			},
			wantMessage: "4 of 4 workers of pool workers (workers w0, w1, w2 and 1 more) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own, and spec.rollout.after 2026-11-15T11:59:00Z lies before the cutoff: set " +
				"spec.rollout.after to a time after 2026-11-16T10:00:00Z to replace them, drained, as spec.rollout.strategy says, with IBM's update " +
				"(onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: Automatic"},
		// A listing the control plane took after the cutoff also holds workers IBM created in between, so a Manual
		// pool's spec.rollout.after replaces a worker that only the listing counts (here w3, which never joined) only at or
		// after the listing's time, which the message names (the control plane's message names the same time).
		{name: "under Manual a CA rotation with a later listing names the listing's time for a worker only it counts",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) {
				withCACutoff(f.cp)
				rotation := &f.cp.Status.CertificateAuthority.Rotation
				rotation.Workers = controlplanev1.CertificateAuthorityRotationWorkers{
					ListTime: metav1.NewTime(rotation.ReplaceWorkersCreatedBefore.Add(10 * time.Minute)),
					Step:     CARotationStatusCreateInProgress, IDs: []string{"w0", "w1", "w2", "w3"}}
				f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-time.Minute))
				NewWithT(f.t).Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w3")}})).To(Succeed())
			},
			wantMessage: "4 of 4 workers of pool workers (workers w0, w1, w2 and 1 more) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own, and spec.rollout.after 2026-11-15T11:59:00Z lies before 2026-11-16T10:10:00Z, " +
				"when CAPIBM listed the cluster's workers for the rotation: set spec.rollout.after to a time after 2026-11-16T10:10:00Z " +
				"(when CAPIBM listed the cluster's workers for the rotation; the cutoff is 2026-11-16T10:00:00Z) to replace them, " +
				"drained, as spec.rollout.strategy says, with IBM's update (onto the control plane's minor and IBM's newest fix pack " +
				"of it), or set spec.workerUpdates.policy: Automatic"},
		// The same later listing (as after a clusterctl move, which lost the record of the create step) when every worker the
		// pool counts has a Node older than the cutoff: a spec.rollout.after at or after the cutoff replaces them all, so the
		// cutoff is named, and the workers the pool replaced since the cutoff are not made due again by a later time.
		{name: "under Manual a CA rotation with a later listing names the cutoff when the Nodes date every worker",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) {
				withCACutoff(f.cp)
				rotation := &f.cp.Status.CertificateAuthority.Rotation
				rotation.Workers = controlplanev1.CertificateAuthorityRotationWorkers{
					ListTime: metav1.NewTime(rotation.ReplaceWorkersCreatedBefore.Add(10 * time.Minute)),
					Step:     CARotationStatusReadyForRotation, IDs: []string{"w0", "w1", "w2", "w3"}}
				f.pool.Spec.Rollout.After = metav1.NewTime(rolloutNodeCreated.Add(-time.Minute))
			},
			wantMessage: "4 of 4 workers of pool workers (workers w0, w1, w2 and 1 more) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own, and spec.rollout.after 2026-11-15T11:59:00Z lies before the cutoff: set " +
				"spec.rollout.after to a time after 2026-11-16T10:00:00Z to replace them, drained, as spec.rollout.strategy says, with IBM's update " +
				"(onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: Automatic"},
		{name: "under Manual a CA rotation names the rollout.after ahead that replaces the workers", wantRecheck: future,
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) {
				withCACutoff(f.cp)
				f.pool.Spec.Rollout.After = metav1.NewTime(future)
			},
			wantMessage: "4 of 4 workers of pool workers (workers w0, w1, w2 and 1 more) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own: spec.rollout.after replaces them at 2026-11-16T14:00:00Z, drained, as " +
				"spec.rollout.strategy says, with IBM's update (onto the control plane's minor and IBM's newest fix pack of it)"},
		{name: "under Manual a CA rotation is reported before a minor the policy holds, and counts only older Nodes",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason,
			modify: func(f *rolloutFixture) {
				withCACutoff(f.cp)
				f.lagBehind("w0", "w1")
				// w3's Node registered again after the cutoff: it no longer counts.
				g := NewWithT(f.t)
				node := &corev1.Node{}
				g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: sdNodeName("w3")}, node)).To(Succeed())
				g.Expect(f.workload.Delete(context.Background(), node)).To(Succeed())
				newer := victimNode(sdNodeName("w3"), "w3")
				newer.CreationTimestamp = metav1.NewTime(poolTestNow.Add(-time.Hour))
				g.Expect(f.workload.Create(context.Background(), newer)).To(Succeed())
			},
			wantMessage: "3 of 4 workers of pool workers (workers w0, w1, w2) were created before 2026-11-16T10:00:00Z, the " +
				"cutoff of the control plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy " +
				"CAPIBM replaces none of them on its own: set spec.rollout.after to a time after 2026-11-16T10:00:00Z to replace them, " +
				"drained, as spec.rollout.strategy says, with IBM's update (onto the control plane's minor and IBM's newest fix pack of it), or set " +
				"spec.workerUpdates.policy: Automatic"},
		// Manual stays manual: a change of spec.operatingSystem sets the pool's operating system and replaces no worker of
		// a Manual pool on its own; the pool reports the workers until the owner's rollout.after replaces them.
		{name: "under Manual workers on another operating system than spec.operatingSystem names are reported with the fix",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason,
			modify: changeOperatingSystem,
			wantMessage: "4 of 4 workers run another operating system than IBM's pool workers (UBUNTU_24_64), which " +
				"spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on its own: set spec.rollout.after " +
				"to a time after 2026-11-16T11:00:00Z to replace them, drained, as spec.rollout.strategy says, with IBM's update (which also " +
				"brings them onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: Automatic"},
		{name: "under Manual workers on another operating system name the rollout.after ahead", wantRecheck: future,
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				changeOperatingSystem(f)
				f.pool.Spec.Rollout.After = metav1.NewTime(future)
			},
			wantMessage: "4 of 4 workers run another operating system than IBM's pool workers (UBUNTU_24_64), which " +
				"spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on its own: spec.rollout.after " +
				"replaces every worker whose Node is older at 2026-11-16T14:00:00Z, with IBM's update (which also brings them onto " +
				"the control plane's minor and IBM's newest fix pack of it)"},
		{name: "under Manual workers on another operating system are reported without the workload cluster too",
			wantStatus: metav1.ConditionFalse, wantReason: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason,
			modify: func(f *rolloutFixture) {
				changeOperatingSystem(f)
				f.clusterCache = clustercache.NewFakeEmptyClusterCache()
			},
			wantMessage: "4 of 4 workers run another operating system than IBM's pool workers (UBUNTU_24_64), which " +
				"spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on its own: set spec.rollout.after " +
				"to a time after 2026-11-16T11:00:00Z to replace them, drained, as spec.rollout.strategy says, with IBM's update (which also " +
				"brings them onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: Automatic"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			if tc.modify != nil {
				tc.modify(f)
			}
			f.expect()
			outcome, scope := f.reconcileScope()
			g.Expect(outcome).To(Equal(Done()), "a pool that rolls nothing is done")
			g.Expect(f.upToDate().Status).To(Equal(tc.wantStatus))
			g.Expect(f.upToDate().Reason).To(Equal(tc.wantReason))
			if tc.wantMessage != "" {
				g.Expect(f.upToDate().Message).To(Equal(tc.wantMessage))
			}
			g.Expect(scope.RolloutRecheckAt()).To(Equal(tc.wantRecheck))
			g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Status).To(Equal(metav1.ConditionTrue),
				"the pool stays Ready")
			g.Expect(f.lease()).To(BeNil(), "no token for a pool that rolls nothing")
		})
	}
	// Without the workload cluster the pool cannot date the Nodes: it says so, in the words of its policy, and keeps the
	// count it last reported, which the control plane waits on.
	for _, tc := range []struct {
		policy      infrav1.WorkerUpdatePolicy
		wantMessage string
	}{
		{policy: infrav1.WorkerUpdatePolicyAutomatic, wantMessage: "the control plane rotates the cluster's CA; CAPIBM replaces " +
			"every worker of pool workers that IBM created before 2026-11-16T10:00:00Z, and it reads the Nodes through the " +
			"workload cluster, which is not connected"},
		{policy: "", wantMessage: "the control plane rotates the cluster's CA, which IBM finishes only once every worker of pool " +
			"workers that IBM created before 2026-11-16T10:00:00Z is replaced (under the Manual policy, by " +
			"spec.rollout.after); CAPIBM counts them through the workload cluster, which is not connected"},
	} {
		t.Run("a_CA_rotation_without_the_workload_cluster_says_what_it_cannot_read_and_keeps_the_pool's_count_"+string(tc.policy), func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			withCACutoff(f.cp)
			f.pool.Spec.WorkerUpdates.Policy = tc.policy
			f.clusterCache = clustercache.NewFakeEmptyClusterCache()
			cutoff := f.cp.Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore
			reported := infrav1.PoolCARotationStatus{WorkersCreatedBefore: cutoff, WorkersToReplace: ptr.To[int32](3)}
			f.pool.Status.CARotation = reported
			f.expect() // no ReplaceWorker: gomock fails the test on one
			outcome := f.reconcile()
			g.Expect(outcome).To(Equal(Done()), "the pool waits for the workload cluster without a replace")
			g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
			g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason))
			g.Expect(f.upToDate().Message).To(Equal(tc.wantMessage))
			g.Expect(f.pool.Status.CARotation).To(Equal(reported), "the last count stays while the Nodes cannot be read")
			g.Expect(f.lease()).To(BeNil(), "no token without a victim")
		})
	}
	t.Run("workersWithUpdateAvailable_counts_the_fix_packs_whatever_the_policy", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.workers[0], f.workers[1] = withFixPack(f.workers[0]), withFixPack(f.workers[1])
		f.expect()
		f.reconcile()
		g.Expect(f.pool.Status.WorkersWithUpdateAvailable).To(Equal(ptr.To[int32](2)))
	})
	t.Run("workersWithUpdateAvailable_counts_the_minors_the_Manual_policy_holds", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.lagBehind("w0", "w1", "w2")
		f.workers[3] = withFixPack(f.workers[3])
		f.expect() // no ReplaceWorker: gomock fails the test on one
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.pool.Status.WorkersWithUpdateAvailable).To(Equal(ptr.To[int32](4)))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}), "nothing is replaced under Manual")
		g.Expect(f.cordoned()).To(BeEmpty())
	})
}

// TestMachinePoolScopeRolloutUpdateFlag checks the update flag of ReplaceWorker through the scope: no replace of
// CAPIBM's keeps a worker's version, so every replace sends update=true, whatever made the worker due: the CA rotation
// and the change of the operating system of an Automatic pool, and spec.rollout.after on a Manual pool, whose owner set
// it to replace the workers a CA rotation or a change of the operating system waits for (Manual stays manual: nothing
// else replaces a worker of such a pool). The same holds while the workload cluster is not connected: a replace that
// another trigger keeps due calls IBM once the drain and volume-detach time limits have run out, and one that only
// spec.rollout.after keeps due (every replace of a Manual pool) calls IBM once the workload cluster is back and dates
// the victim's Node older than spec.rollout.after. The event names the flag and the reason.
func TestMachinePoolScopeRolloutUpdateFlag(t *testing.T) {
	// passedRolloutAfter is a passed spec.rollout.after newer than every Node of the fixture and than the fixture's CA
	// cutoff: it asks for every worker.
	passedRolloutAfter := metav1.NewTime(poolTestNow.Add(-time.Minute))
	// osChange ends the fixture's CA rotation and changes the pool's operating system instead: IBM's pool and
	// spec.operatingSystem name osNew, CAPIBM first saw IBM's pool on it an hour ago (after every Node of the fixture
	// joined), and every worker still runs osOld.
	osChange := func(f *rolloutFixture) {
		f.cp.Spec.CertificateAuthority.RotateAfter = metav1.Time{}
		f.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{}
		f.pool.Spec.OperatingSystem, f.ibmPool.OperatingSystem, f.pool.Status.OperatingSystem = osNew, osNew, osNew
		f.pool.Status.OperatingSystemObservedTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
		for i := range f.workers {
			f.workers[i].ActualOperatingSystem, f.workers[i].DesiredOperatingSystem = osOld, osNew
		}
	}
	automatic := func(f *rolloutFixture) { f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic }
	testCases := []struct {
		name   string
		modify func(f *rolloutFixture)
		// disconnected leaves the workload cluster unconnected, with the drain and volume-detach time limits run out, so
		// that the call can go out without reading the victim's Node.
		disconnected bool
		// heldUntilDated is set for a disconnected replace that only spec.rollout.after keeps due: it makes no IBM call
		// while the workload cluster is not connected, and calls IBM in the first reconcile after it is back.
		heldUntilDated bool
		wantReason     WorkerUpdateClass
	}{
		{name: "a CA rotation of an Automatic pool takes the update", modify: automatic, wantReason: WorkerUpdateCARotationRequested},
		{name: "a CA rotation of an Automatic pool takes the minor of a worker a minor behind",
			modify: func(f *rolloutFixture) {
				automatic(f)
				f.lagBehind("w0")
			},
			wantReason: WorkerUpdateMinorBehind},
		{name: "the owner's rollout.after on a Manual pool during a CA rotation takes the update",
			modify:     func(f *rolloutFixture) { f.pool.Spec.Rollout.After = passedRolloutAfter },
			wantReason: WorkerUpdateRolloutRequested},
		{name: "the owner's rollout.after on a Manual pool during a CA rotation takes the minor of a worker a minor behind",
			modify: func(f *rolloutFixture) {
				f.lagBehind("w0")
				f.pool.Spec.Rollout.After = passedRolloutAfter
			},
			wantReason: WorkerUpdateRolloutRequested},
		{name: "a change of the operating system of an Automatic pool takes the update",
			modify: func(f *rolloutFixture) {
				osChange(f)
				automatic(f)
			},
			wantReason: WorkerUpdateOperatingSystemChanged},
		{name: "the owner's rollout.after on a Manual pool after a change of the operating system takes the update",
			modify: func(f *rolloutFixture) {
				osChange(f)
				f.lagBehind("w0")
				f.pool.Spec.Rollout.After = passedRolloutAfter
			},
			wantReason: WorkerUpdateRolloutRequested},
		{name: "without the workload cluster a CA rotation of an Automatic pool takes the update",
			disconnected: true, modify: automatic, wantReason: WorkerUpdateCARotationRequested},
		{name: "without the workload cluster the owner's rollout.after on a Manual pool during a CA rotation takes the update once the Node is dated",
			disconnected: true, heldUntilDated: true,
			modify: func(f *rolloutFixture) {
				f.lagBehind("w0")
				f.pool.Spec.Rollout.After = passedRolloutAfter
			},
			wantReason: WorkerUpdateRolloutRequested},
		{name: "without the workload cluster a rollout.after replace without a CA rotation takes the update once the Node is dated",
			disconnected: true, heldUntilDated: true,
			modify: func(f *rolloutFixture) {
				f.pool.Spec.Rollout.After = passedRolloutAfter
				f.cp.Spec.CertificateAuthority.RotateAfter = metav1.Time{}
				f.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{}
			},
			wantReason: WorkerUpdateRolloutRequested},
		{name: "without the workload cluster a rollout.after replace of an Automatic pool that nothing else asks for takes the update once the Node is dated",
			disconnected: true, heldUntilDated: true,
			modify: func(f *rolloutFixture) {
				automatic(f)
				f.pool.Spec.Rollout.After = passedRolloutAfter
				f.cp.Spec.CertificateAuthority.RotateAfter = metav1.Time{}
				f.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{}
			},
			wantReason: WorkerUpdateRolloutRequested},
		{name: "without the workload cluster the owner's rollout.after on a Manual pool after a change of the operating system takes the update once the Node is dated",
			disconnected: true, heldUntilDated: true,
			modify: func(f *rolloutFixture) {
				osChange(f)
				f.pool.Spec.Rollout.After = passedRolloutAfter
			},
			wantReason: WorkerUpdateRolloutRequested},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			withCACutoff(f.cp)
			tc.modify(f)
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
			if tc.disconnected {
				// The drain began 10 minutes ago (inPhase); both time limits of 5 minutes have run out, which counts as a
				// finished drain and volume detach without the workload cluster, as in Cluster API.
				f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](300)
				f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](300)
				connected := f.clusterCache
				f.clusterCache = clustercache.NewFakeEmptyClusterCache()
				if tc.heldUntilDated {
					f.drainedVictim()
					f.expect() // no ReplaceWorker: gomock fails the test on one
					g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
					g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue())
					g.Expect(f.events()).To(BeEmpty())
					f.setClusterCache(connected)
				}
			} else {
				f.drainedVictim()
			}
			f.expect()
			// No replace sends update=false: gomock fails the test on ReplaceWorker(..., false).
			f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil).Times(1)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
			g.Expect(f.events()).To(ConsistOf("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with " +
				"update=true (" + string(tc.wantReason) + ")"))
		})
	}
}

// TestMachinePoolScopeRolloutManualCARotation follows a CA rotation of the control plane on a Manual pool through the
// scope. Manual stays manual: CAPIBM replaces none of the pool's workers on its own (gomock fails the test on a
// ReplaceWorker, and nothing is cordoned or leased), however long it waits, while status.caRotation counts every worker
// whose Node is older than the cutoff, so that the control plane does not rotate, and WorkersUpToDate says so
// (CARotationWaitingForRollout). Once the owner sets spec.rollout.after to a time after the cutoff, the workers are
// replaced drained, as spec.rollout.strategy says, with update=true for RolloutRequested, and the count keeps the worker in flight.
func TestMachinePoolScopeRolloutManualCARotation(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	withCACutoff(f.cp)
	cutoff := f.cp.Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore
	for range 3 {
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()), "a Manual pool replaces nothing for the rotation on its own")
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil(), "no token without a victim")
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.pool.Status.CARotation.WorkersCreatedBefore.Time).To(BeTemporally("==", cutoff.Time))
		g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](4)),
			"the control plane must not rotate while the workers wait")
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason))
		f.clock.Step(DisruptionSettleDelay)
	}

	// The owner sets spec.rollout.after to now, after the cutoff: every worker is older, and w0 goes first.
	f.pool.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 0 of 4; worker w0 (RolloutRequested): "))
	g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}), "one worker at a time")
	g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](4)))
	replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
	gomock.InOrder(append(append(f.expect(), f.expect()...), replace)...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.events()).To(ContainElement("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with " +
		"update=true (RolloutRequested)"))
	g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](4)), "w0 counts until its replacement is up")
}

// TestMachinePoolScopeRolloutTriggers checks which workers a rollout replaces: a passed rollout.after recycles
// workers with an older Node under both policies, Manual plus a fix pack plus a passed rollout.after replaces with the
// reason RolloutRequested, and the minor follow, which only the Automatic policy makes (under Manual a worker a minor
// behind is only reported), needs no Node.
func TestMachinePoolScopeRolloutTriggers(t *testing.T) {
	passed := metav1.NewTime(poolTestNow.Add(-time.Minute))
	testCases := []struct {
		name    string
		modify  func(f *rolloutFixture)
		wantMsg string
	}{
		{name: "rollout_after_recycles_up_to_date_workers_under_Manual", modify: func(f *rolloutFixture) { f.pool.Spec.Rollout.After = passed },
			wantMsg: "replaced 0 of 4; worker w0 (RolloutRequested): "},
		{name: "rollout.after under Automatic", modify: func(f *rolloutFixture) {
			f.pool.Spec.Rollout.After, f.pool.Spec.WorkerUpdates.Policy = passed, infrav1.WorkerUpdatePolicyAutomatic
		}, wantMsg: "replaced 0 of 4; worker w0 (RolloutRequested): "},
		{name: "Manual patch with a passed rollout.after is due", modify: func(f *rolloutFixture) {
			f.pool.Spec.Rollout.After = passed
			f.workers[0] = withFixPack(f.workers[0])
		}, wantMsg: "replaced 0 of 4; worker w0 (RolloutRequested): "},
		{name: "minor_follow_under_Automatic", modify: func(f *rolloutFixture) { f.minorBehind("w2") },
			wantMsg: "replaced 3 of 4; worker w2 (MinorBehind): "},
		{name: "an unhealthy due worker goes first", modify: func(f *rolloutFixture) {
			f.pool.Spec.Rollout.After = passed
			f.workers = withState(f.workers, "provision_failed", "w3")
			f.workers[3].HealthState = "critical"
		}, wantMsg: "replaced 0 of 4; worker w3 (RolloutRequested): "},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			tc.modify(f)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
			g.Expect(f.upToDate().Message).To(HavePrefix(tc.wantMsg))
			g.Expect(f.pool.Status.Disruption.WorkerIDs).To(HaveLen(1))
		})
	}
}

// TestMachinePoolScopeRolloutResumes checks a replace after a controller restart: a replace whose status was lost
// resumes from its victim's drain-owner marker with the original drain start, re-acquiring the token, and is not
// announced again; a marker of a worker that is no longer due is reverted by the scale-down flow instead.
func TestMachinePoolScopeRolloutResumes(t *testing.T) {
	markW0 := func(f *rolloutFixture, start time.Time) {
		helper := &drain.Helper{Client: f.workload, Clock: clocktesting.NewFakeClock(start), EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
		nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0"})
		NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
		f.calls.all()
	}
	t.Run("status_lost_mid_drain_resumes_with_the_original_drain_start", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1")
		markW0(f, poolTestNow.Add(-7*time.Minute))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationReplace))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(Equal(poolTestNow.Add(-7 * time.Minute)))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))), "the token is re-acquired")
		g.Expect(f.events()).To(BeEmpty(), "the drain is not announced again")
	})
	t.Run("a marker on a worker that is no longer due is reverted", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		markW0(f, poolTestNow.Add(-7*time.Minute))
		f.expect()
		f.reconcile()
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
}

// TestMachinePoolScopeRolloutRequeue checks which outcome a reconcile with a due worker returns: a rollout that only
// waits (a gate, a hold, guardedPoll) never slows the pool's readiness poll, which follows IBM's provisioning at
// poolTransitionPoll; a ready pool keeps the rollout's wait, and an active step of the rollout keeps its own outcome.
func TestMachinePoolScopeRolloutRequeue(t *testing.T) {
	provisioning := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyProvisioningReason
	for _, tc := range []struct {
		name         string
		modify       func(f *rolloutFixture)
		want         Outcome
		wantUpToDate string
	}{
		{name: "a gated rollout returns the readiness poll of a provisioning pool",
			modify:       func(f *rolloutFixture) { f.workers = withState(f.workers, "provisioning", "w3") },
			want:         NotDone(IntervalPoolTransition, provisioning),
			wantUpToDate: string(ReasonWaitingForSettledCluster)},
		{name: "a gated rollout of a ready pool keeps its own wait",
			modify: func(f *rolloutFixture) {
				f.others = append(f.others, heldLease("other/uid-other"), poolObject("other", "other"))
			},
			want:         NotDone(IntervalGuarded, string(ReasonWaitingForDisruptionToken)),
			wantUpToDate: string(ReasonWaitingForDisruptionToken)},
		{name: "a hold of the rollout returns the readiness poll of a provisioning pool",
			modify: func(f *rolloutFixture) {
				f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
				f.clusterCache = clustercache.NewFakeEmptyClusterCache()
				f.workers = withState(f.workers, "provisioning", "w3")
			},
			want:         NotDone(IntervalPoolTransition, provisioning),
			wantUpToDate: string(ReasonWaitingForWorkloadCluster)},
		{name: "an active step keeps the rollout's outcome",
			modify:       func(f *rolloutFixture) { f.inPhase(infrav1.WorkerDisruptionPhaseDraining) },
			want:         NotDone(IntervalDrainRetry, string(ReasonDrainingNode)),
			wantUpToDate: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateDrainingNodeReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0", "w1", "w2", "w3")
			tc.modify(f)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(tc.want))
			g.Expect(f.upToDate().Reason).To(Equal(tc.wantUpToDate), "WorkersUpToDate still reports the rollout")
		})
	}
}

// TestMachinePoolScopeRolloutDispatch checks the order of a pool's flows around a replace: growth runs at once (it
// removes nothing) and a replace in flight runs on beside it, a replace in flight goes before a scale-down, a failing
// pool guard settles a replace in flight, and a status that cannot be persisted sends no ReplaceWorker.
func TestMachinePoolScopeRolloutDispatch(t *testing.T) {
	t.Run("growth runs while a replace is in flight, and the replace goes on", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))), "the drain's retry comes sooner")
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.calls.count("evict")).To(Equal(1), "the victim is drained in the same reconcile")
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).
			To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason))
	})
	t.Run("the_replace's_IBM_call_puts_the_growth_off_to_the_next_reconcile", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.drainedVictim()
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		// gomock fails on a ResizeWorkerPool: one IBM mutation per reconcile.
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))

		f.clock.Step(30 * time.Second)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	})
	// A replace past its IBM call needs nothing from the growth: when IBM refuses the growth or the cluster state forbids
	// it, the replace still completes and gives the Cluster's disruption token back.
	growthBlocked := []struct {
		name   string
		modify func(f *rolloutFixture)
		want   Outcome
	}{
		{name: "IBM_refuses_the_growth", want: Terminal(MachinePoolIBMAPIErrorReason, "IBM Cloud refused the request (HTTP 400, code E0000) "+
			"while growing worker pool workers of IBM cluster "+poolTestClusterID+" to 3 workers per zone; check spec.flavor and "+
			"spec.zones of IBMCloudManagedMachinePool/workers; the controller log has IBM's description"),
			modify: func(f *rolloutFixture) {
				f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).
					Return(apiError(kubernetesservice.OpResizeWorkerPool, http.StatusBadRequest, "E0000"))
			}},
		{name: "the_cluster_state_forbids_the_growth", want: NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForClusterStateReason),
			modify: func(f *rolloutFixture) { f.cp.Status.State = "unsupported" }},
	}
	for _, tc := range growthBlocked {
		t.Run("a_replace_past_its_call_completes_when_"+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0")
			f.afterCall(poolTestNow.Add(-10 * time.Minute))
			f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForReplacement
			f.addReplacement(WorkerStateDeployed, poolTestNow.Add(-5*time.Minute))
			f.machinePool.Spec.Replicas = ptr.To[int32](6)
			f.expect()
			tc.modify(f)
			g.Expect(f.reconcile()).To(Equal(tc.want))
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			g.Expect(f.lease()).To(BeNil(), "the Cluster's disruption token is released")
			g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
		})
	}
	t.Run("a failing pool guard settles a replace in flight before its call", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
		g.Expect(outcome.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	t.Run("a failing pool guard follows a replace after its call to its end, without a call", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-time.Minute))
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForRemoval
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).
			To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason))
	})
	t.Run("no ReplaceWorker when the status cannot be persisted", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.drainedVictim()
		f.persistErr = errors.New("conflict")
		f.expect()
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(outcome.Err).To(MatchError(ContainSubstring("persisting the replace of pool workers before the IBM call")))
	})
	t.Run("a scale-down waits while workers are due and says so on WorkersUpToDate", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2", "w3")
		f.machinePool.Spec.Replicas = ptr.To[int32](2)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationScaleDown))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
		g.Expect(f.upToDate().Message).To(Equal("replaced 0 of 4; the next replacement waits until the scale-down of pool workers has finished"))
	})
	t.Run("a workload cluster lost mid-drain holds the replace with its Node cordoned", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(-time.Hour))
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.drainedVictim()
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.upToDate().Message).To(Equal("rolling out pool workers; worker w0 (RolloutRequested): the workload cluster is "+
			"not connected; CAPIBM drains no Node, keeps any cordon it set and makes no IBM call until it is"),
			"the victim keeps its classification")
	})
}

// TestMachinePoolScopeRolloutHoldsARefusedGrowth plays a growth that IBM refuses while a replace drains its worker behind
// a PodDisruptionBudget. The replace requeues at the drain's retry interval, so the refused resize must not ride along on
// each of those reconciles: it is asked again once growthRetryDelay has passed since the refusal, as often as without a
// replace in flight, or at once when the MachinePool asks for another size or the pool's spec changes. The drain goes on
// meanwhile.
func TestMachinePoolScopeRolloutHoldsARefusedGrowth(t *testing.T) {
	growth := func(f *rolloutFixture, perZone int64, answer error) {
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, perZone).Return(answer)
	}
	// newDrainingReplace returns a replace of w0 that a PodDisruptionBudget keeps in Draining while the MachinePool asks
	// for three workers per zone, and runs the reconcile in which IBM refuses the growth with refusal.
	newDrainingReplace := func(t *testing.T, refusal error) *rolloutFixture {
		t.Helper()
		g := NewWithT(t)
		f := newRolloutFixture(t, map[string]error{"web-w0": pdbRefusal()})
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		growth(f, 3, refusal)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))), "the replace keeps its cadence")
		return f
	}
	refusals := []struct {
		name    string
		refusal error
		answer  string
	}{
		{name: "a_400", refusal: apiError(kubernetesservice.OpResizeWorkerPool, http.StatusBadRequest, "E0000"),
			answer: "IBM Cloud refused the request (HTTP 400, code E0000) while growing worker pool workers of IBM cluster " +
				poolTestClusterID + " to 3 workers per zone; check spec.flavor and spec.zones of IBMCloudManagedMachinePool/workers; " +
				"the controller log has IBM's description"},
		{name: "a_403", refusal: apiError(kubernetesservice.OpResizeWorkerPool, http.StatusForbidden, ""),
			answer: "(HTTP 403) while growing worker pool workers of IBM cluster " + poolTestClusterID + " to 3 workers per zone"},
	}
	for _, tc := range refusals {
		t.Run(tc.name+"_is_asked_again_only_after_the_retry_delay", func(t *testing.T) {
			g := NewWithT(t)
			f := newDrainingReplace(t, tc.refusal)
			ready := *condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
			g.Expect(ready.Reason).To(Equal(MachinePoolIBMAPIErrorReason))
			g.Expect(ready.Message).To(ContainSubstring(tc.answer))
			g.Expect(ready.Message).To(HaveSuffix("; while a worker of the pool is replaced, CAPIBM asks IBM again for 3 workers per " +
				"zone at 2026-11-16T12:15:00Z"))
			evictions := f.calls.count("evict")
			for range 4 {
				f.clock.Step(DrainRetryInterval)
				f.expect()
				// gomock fails on a ResizeWorkerPool.
				g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
				g.Expect(*condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)).To(Equal(ready),
					"the refusal stays on WorkerPoolReady as it was written")
			}
			g.Expect(f.calls.count("evict")).To(Equal(evictions+4), "the drain goes on")

			f.clock.SetTime(poolTestNow.Add(growthRetryDelay))
			f.expect()
			growth(f, 3, tc.refusal)
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
			g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Message).To(HaveSuffix(
				"CAPIBM asks IBM again for 3 workers per zone at 2026-11-16T12:30:00Z"))
		})
	}
	t.Run("another_size_is_asked_for_at_once", func(t *testing.T) {
		g := NewWithT(t)
		f := newDrainingReplace(t, refusals[0].refusal)
		f.clock.Step(DrainRetryInterval)
		f.machinePool.Spec.Replicas = ptr.To[int32](8)
		f.expect()
		growth(f, 4, nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).
			To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason))
	})
	t.Run("a_spec_change_of_the_pool_asks_again_at_once", func(t *testing.T) {
		g := NewWithT(t)
		f := newDrainingReplace(t, refusals[0].refusal)
		f.clock.Step(DrainRetryInterval)
		f.pool.Generation++
		f.expect()
		growth(f, 3, nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).
			To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason))
	})
	t.Run("a_growth_that_failed_for_another_reason_is_not_held", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, map[string]error{"web-w0": pdbRefusal()})
		f.minorBehind("w0")
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		growth(f, 3, apiError(kubernetesservice.OpResizeWorkerPool, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
		f.clock.Step(DrainRetryInterval)
		f.expect()
		growth(f, 3, nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	})
}

// TestGrowthRetryTime checks that the retry time of a refused growth is read back only from the note that names the
// size asked for, so that a request for another size is never held by an older refusal.
func TestGrowthRetryTime(t *testing.T) {
	at := time.Date(2026, 11, 16, 12, 15, 0, 0, time.UTC)
	testCases := []struct {
		name    string
		message string
		perZone int64
		want    time.Time
		found   bool
	}{
		{name: "the note of the size asked for", message: "IBM Cloud refused the request" + growthRetryNote(3, at), perZone: 3,
			want: at, found: true},
		{name: "notes appended after it", message: "IBM Cloud refused the request" + growthRetryNote(3, at) + "; VersionIgnored: x",
			perZone: 3, want: at, found: true},
		{name: "the note of another size", message: "IBM Cloud refused the request" + growthRetryNote(3, at), perZone: 4},
		{name: "no note", message: "IBM Cloud refused the request", perZone: 3},
		{name: "a time that does not parse", message: "CAPIBM asks IBM again for 3 workers per zone at soon", perZone: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, found := growthRetryTime(tc.message, tc.perZone)
			g.Expect(found).To(Equal(tc.found))
			g.Expect(got).To(BeTemporally("==", tc.want))
		})
	}
}

// TestMachinePoolScopeRolloutWorkloadClusterLost checks that a replace needs the workload cluster past the Gated
// step: a replace whose workload cluster goes away before its IBM call waits in WaitingForWorkloadCluster with both
// exclusion annotations set, in every phase before the call, because it could neither revert its cordon on an abort
// nor see its replacement's Node become Ready. Only a drain or detach time limit that runs out still allows the call
// (CAPI parity).
func TestMachinePoolScopeRolloutWorkloadClusterLost(t *testing.T) {
	excluded := map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: "", clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: ""}
	for _, phase := range []infrav1.WorkerDisruptionPhase{infrav1.WorkerDisruptionPhaseDraining,
		infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, infrav1.WorkerDisruptionPhaseWaitingForIBM} {
		t.Run("both_exclusions_in_"+string(phase)+"_wait_for_the_workload_cluster_without_a_call", func(t *testing.T) {
			g := NewWithT(t)
			f := newRolloutFixture(t, nil)
			f.minorBehind("w0")
			f.pool.Annotations = excluded
			f.inPhase(phase)
			f.clusterCache = clustercache.NewFakeEmptyClusterCache()
			for _, step := range []time.Duration{0, time.Second} {
				f.clock.Step(step)
				f.expect()
				g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))), "no ReplaceWorker")
				g.Expect(f.pool.Status.Disruption.Phase).To(Equal(phase))
				g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue())
				g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
				g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Reason).
					To(Equal(string(ReasonWaitingForWorkloadCluster)))
			}
			g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the replace")
			g.Expect(f.events()).To(BeEmpty())
		})
	}
	t.Run("the_workload_cluster_back_lets_the_excluded_replace_call_IBM", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.pool.Annotations = excluded
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("a drain and detach time limit that ran out still allow the call without the workload cluster", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0")
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](300)
		f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](300)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	})
}

// TestCARotationCutoff pins when the pools replace workers for a CA rotation: only while the control plane asks for a
// rotation that has passed, its record serves exactly that request and describes a rotation in flight, and IBM, as the
// control plane last saw it, waits for the workers (ready_for_rotation) with a recorded cutoff. A record kept from
// another request or from a completed rotation never hands the pools a cutoff.
func TestCARotationCutoff(t *testing.T) {
	now := poolTestNow
	cutoff := now.Add(-2 * time.Hour)
	requested := now.Add(-3 * time.Hour)
	inFlight := func(rotateAfter time.Time, step string, recorded time.Time) controlplanev1.CertificateAuthorityRotation {
		return controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(rotateAfter),
			StartTime: metav1.NewTime(cutoff.Add(-30 * time.Minute)), ReplaceWorkersCreatedBefore: metav1.NewTime(recorded), Step: step}
	}
	cp := func(rotateAfter time.Time, record controlplanev1.CertificateAuthorityRotation) *controlplanev1.IBMCloudManagedControlPlane {
		c := &controlplanev1.IBMCloudManagedControlPlane{}
		c.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(rotateAfter)
		c.Status.CertificateAuthority.Rotation = record
		return c
	}
	completed := inFlight(requested, CARotationStatusReadyForRotation, cutoff)
	completed.CompletionTime = metav1.NewTime(now.Add(-time.Hour))
	notStarted := inFlight(requested, CARotationStatusReadyForRotation, cutoff)
	notStarted.StartTime = metav1.Time{}
	testCases := []struct {
		name string
		cp   *controlplanev1.IBMCloudManagedControlPlane
		want bool
	}{
		{name: "a rotation waiting for the workers has a cutoff",
			cp: cp(requested, inFlight(requested, CARotationStatusReadyForRotation, cutoff)), want: true},
		{name: "no rotateAfter, no cutoff (removed mid-rotation)", cp: cp(time.Time{}, inFlight(requested, CARotationStatusReadyForRotation, cutoff))},
		{name: "a future rotateAfter, no cutoff", cp: cp(now.Add(time.Hour), inFlight(now.Add(time.Hour), CARotationStatusReadyForRotation, cutoff))},
		{name: "a record of another rotateAfter, no cutoff until the control plane has decided for the new one",
			cp: cp(now.Add(-time.Minute), inFlight(requested, CARotationStatusReadyForRotation, cutoff))},
		{name: "a record of a completed rotation, no cutoff", cp: cp(requested, completed)},
		{name: "a record without the rotation's start, no cutoff", cp: cp(requested, notStarted)},
		{name: "IBM rotating, no cutoff", cp: cp(requested, inFlight(requested, CARotationStatusRotating, cutoff))},
		{name: "IBM creating, no cutoff", cp: cp(requested, inFlight(requested, CARotationStatusCreateInProgress, time.Time{}))},
		{name: "no recorded cutoff", cp: cp(requested, inFlight(requested, CARotationStatusReadyForRotation, time.Time{}))},
		{name: "no control plane", cp: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, ok := CARotationCutoff(tc.cp, now)
			g.Expect(ok).To(Equal(tc.want))
			if tc.want {
				g.Expect(got).To(BeTemporally("==", cutoff))
			} else {
				g.Expect(got.IsZero()).To(BeTrue())
			}
		})
	}

	// The reviewer's scenario: CAPIBM drove a rotation to ready_for_rotation, the owner removed rotateAfter and finished
	// the rotation with the CLI, then set a new rotateAfter. The control plane's decisions without a request keep the
	// record in step with IBM, so the new request finds no cutoff of the finished rotation, also before the control
	// plane has decided for it.
	t.Run("a rotation finished while rotateAfter was removed leaves no cutoff for a later request", func(t *testing.T) {
		g := NewWithT(t)
		c := loadCluster(t, "iks-getCluster-ca-rotation_complete.json")
		start := time.Date(2026, 11, 26, 0, 18, 14, 0, time.UTC)
		kept := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(start.Add(-time.Minute)),
			StartTime: metav1.NewTime(start), ReplaceWorkersCreatedBefore: metav1.NewTime(start.Add(33 * time.Minute)),
			Step: CARotationStatusReadyForRotation}
		later := time.Date(2026, 11, 26, 3, 0, 0, 0, time.UTC)
		row1, err := DecideCARotation(CARotationInput{Record: kept, Cluster: &c, Now: later})
		g.Expect(err).NotTo(HaveOccurred())
		row2, err := DecideCARotation(CARotationInput{RotateAfter: later.Add(time.Hour), Record: row1.Record, Cluster: &c, Now: later})
		g.Expect(err).NotTo(HaveOccurred())
		for _, rotateAfter := range []time.Time{later.Add(time.Hour), start.Add(-time.Minute)} {
			_, ok := CARotationCutoff(cp(rotateAfter, row2.Record), later.Add(2*time.Hour))
			g.Expect(ok).To(BeFalse(), "rotateAfter %s", rotateAfter)
		}
	})
}

// TestEarliestTrigger pins the time a victim's Node is taken to be older than while the workload cluster is not
// connected: the earliest trigger in force, so that the victim stays due for every trigger it was picked for.
func TestEarliestTrigger(t *testing.T) {
	g := NewWithT(t)
	now := poolTestNow
	early, late := now.Add(-3*time.Hour), now.Add(-time.Hour)
	g.Expect(earliestTrigger(RolloutInput{RolloutAfter: early, CARotationCutoff: late, Now: now})).To(Equal(early))
	g.Expect(earliestTrigger(RolloutInput{RolloutAfter: late, CARotationCutoff: early, Now: now})).To(Equal(early))
	g.Expect(earliestTrigger(RolloutInput{CARotationCutoff: late, Now: now})).To(Equal(late))
	g.Expect(earliestTrigger(RolloutInput{RolloutAfter: now.Add(time.Hour), CARotationCutoff: late, Now: now})).To(Equal(late),
		"a rollout.after ahead is no trigger yet")
	g.Expect(earliestTrigger(RolloutInput{RolloutAfter: early, Now: now})).To(Equal(early))
	// The time IBM's pool was first seen on its operating system is a trigger too (the operating system replacement).
	g.Expect(earliestTrigger(RolloutInput{OperatingSystemSince: late, Now: now})).To(Equal(late))
	g.Expect(earliestTrigger(RolloutInput{OperatingSystemSince: early, CARotationCutoff: late, Now: now})).To(Equal(early))
	g.Expect(earliestTrigger(RolloutInput{RolloutAfter: early, OperatingSystemSince: late, Now: now})).To(Equal(early))
	g.Expect(earliestTrigger(RolloutInput{Now: now})).To(BeZero(), "no trigger in force")
}

// TestRecordCARotation pins the pool's share of a CA rotation (status.caRotation): the cutoff and the workers whose Node
// is older, plus a replace in flight whose victim is no longer listed among them; left as it is while the Nodes cannot
// be read; removed without a cutoff.
func TestRecordCARotation(t *testing.T) {
	cutoff := poolTestNow.Add(-time.Hour)
	previous := infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(cutoff), WorkersToReplace: ptr.To[int32](3)}
	replace := infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
		Phase: infrav1.WorkerDisruptionPhaseWaitingForReplacement, WorkerIDs: []string{"w0"}}
	testCases := []struct {
		name        string
		cutoff      time.Time
		countsKnown bool
		listed      []string
		byListing   []string
		disruption  infrav1.WorkerDisruptionStatus
		want        *int32
	}{
		{name: "the older Nodes are counted", cutoff: cutoff, countsKnown: true, listed: []string{"w1", "w2"}, want: ptr.To[int32](2)},
		{name: "a pool that is done reports zero", cutoff: cutoff, countsKnown: true, want: ptr.To[int32](0)},
		// status.caRotation.workersByListing: the counted workers that only the control plane's listing dates, for which
		// the control plane asks a Manual pool for a spec.rollout.after after the listing's time (caPoolRolloutFrom).
		{name: "the workers only the listing counts are counted apart", cutoff: cutoff, countsKnown: true, listed: []string{"w1", "w2"},
			byListing: []string{"w2"}, want: ptr.To[int32](2)},
		{name: "a replace in flight whose victim IBM removes counts once", cutoff: cutoff, countsKnown: true, listed: []string{"w1"},
			disruption: replace, want: ptr.To[int32](2)},
		{name: "a replace in flight whose victim is still listed is not counted twice", cutoff: cutoff, countsKnown: true,
			listed: []string{"w0", "w1"}, disruption: replace, want: ptr.To[int32](2)},
		{name: "every victim of an in-place batch IBM removes counts once", cutoff: cutoff, countsKnown: true, listed: []string{"w2"},
			disruption: infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
				Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval, WorkerIDs: []string{"w0", "w1"}}, want: ptr.To[int32](3)},
		{name: "a batch victim still listed is not counted twice", cutoff: cutoff, countsKnown: true, listed: []string{"w1", "w2"},
			disruption: infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
				Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval, WorkerIDs: []string{"w0", "w1"}}, want: ptr.To[int32](3)},
		{name: "unknown counts keep the last report", cutoff: cutoff, countsKnown: false, listed: []string{"w1"}, want: ptr.To[int32](3)},
		{name: "no cutoff removes the report", countsKnown: true, listed: []string{"w1"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			pool := &infrav1.IBMCloudManagedMachinePool{Status: infrav1.IBMCloudManagedMachinePoolStatus{CARotation: previous,
				Disruption: tc.disruption}}
			ro := &workerRollout{s: &MachinePoolScope{Pool: pool}, caCutoff: tc.cutoff, countsKnown: tc.countsKnown,
				summary: RolloutSummary{CARotationWorkers: tc.listed, CARotationWorkersByListing: tc.byListing}}
			ro.recordCARotation()
			if tc.want == nil {
				g.Expect(pool.Status.CARotation).To(Equal(infrav1.PoolCARotationStatus{}))
				return
			}
			g.Expect(pool.Status.CARotation.WorkersToReplace).To(Equal(tc.want))
			g.Expect(pool.Status.CARotation.WorkersCreatedBefore.Time).To(BeTemporally("==", cutoff))
			if tc.countsKnown {
				g.Expect(pool.Status.CARotation.WorkersByListing).To(HaveValue(BeEquivalentTo(len(tc.byListing))))
			}
		})
	}
}

// TestNextControlPlaneMinor is the decision table of which listed minor a pool judges its workers against: the nearest
// one IBM counts as a minor step above the control plane's (belowInIBMOrder), the nearest in ibmversion order only
// when none is a step, the lower of two minors at the same place, and nothing for an empty or unreadable list.
func TestNextControlPlaneMinor(t *testing.T) {
	minor := func(major, minor int) ibmversion.Minor { return ibmversion.Minor{Major: major, Minor: minor} }
	testCases := []struct {
		name    string
		d       controlplanev1.Distribution
		current ibmversion.Minor
		listed  []string
		want    ibmversion.Minor
		wantOK  bool
	}{
		{name: "IKS: the nearest listed minor", d: controlplanev1.DistributionKubernetes, current: minor(1, 36),
			listed: []string{"1.38", "1.37"}, want: minor(1, 37), wantOK: true},
		{name: "nothing listed", d: controlplanev1.DistributionKubernetes, current: minor(1, 36)},
		{name: "minors at or below the control plane's and unreadable entries are left out",
			d: controlplanev1.DistributionKubernetes, current: minor(1, 36), listed: []string{"1.35", "1.36", "garbage"}},
		{name: "ROKS 4.22 forks: 4.23 and 5.0 stand at the same place, the lower one in ibmversion order is returned",
			d: controlplanev1.DistributionOpenShift, current: minor(4, 22), listed: []string{"5.0", "4.23"},
			want: minor(4, 23), wantOK: true},
		// CAPIBM's default count between 4.23 and OpenShift 5, not yet verified against IBM Cloud (MinorsApart).
		{name: "ROKS 4.23: 5.0 at its own place is no step, so 5.1 is next", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 23), listed: []string{"5.0", "5.1"}, want: minor(5, 1), wantOK: true},
		{name: "ROKS 4.23 with 5.0 alone: the only listed minor is next", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 23), listed: []string{"5.0"}, want: minor(5, 0), wantOK: true},
		{name: "ROKS within OpenShift 5", d: controlplanev1.DistributionOpenShift, current: minor(5, 0),
			listed: []string{"5.2", "5.1"}, want: minor(5, 1), wantOK: true},
		{name: "a major IBM has not placed follows ibmversion order", d: controlplanev1.DistributionOpenShift,
			current: minor(5, 9), listed: []string{"6.0", "5.10"}, want: minor(5, 10), wantOK: true},
		{name: "a major IBM has not placed alone is next", d: controlplanev1.DistributionOpenShift, current: minor(5, 9),
			listed: []string{"6.0"}, want: minor(6, 0), wantOK: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, ok := nextControlPlaneMinor(tc.d, tc.current, tc.listed)
			g.Expect(ok).To(Equal(tc.wantOK))
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestCARotationListingOf pins how a pool reads IBM's listing of the cluster's workers that the control plane recorded
// for its CA rotation: only while the rotation waits for the workers (CARotationCutoff), sorted, with the time it
// was taken (a Manual pool's spec.rollout.after is compared with it), and DuringCreate exactly for a listing taken in
// create_in_progress.
func TestCARotationListingOf(t *testing.T) {
	now := poolTestNow
	requested := now.Add(-3 * time.Hour)
	cutoff := now.Add(-2 * time.Hour)
	cp := func(step string, listing controlplanev1.CertificateAuthorityRotationWorkers) *controlplanev1.IBMCloudManagedControlPlane {
		c := &controlplanev1.IBMCloudManagedControlPlane{}
		c.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(requested)
		c.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(requested),
			StartTime: metav1.NewTime(cutoff), ReplaceWorkersCreatedBefore: metav1.NewTime(cutoff), Step: step, Workers: listing}
		return c
	}
	atCreate := controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(cutoff.Add(time.Second)),
		Step: CARotationStatusCreateInProgress, IDs: []string{"w2", "w1"}}
	late := atCreate
	late.Step = CARotationStatusReadyForRotation
	testCases := []struct {
		name string
		cp   *controlplanev1.IBMCloudManagedControlPlane
		want CARotationListing
	}{
		{name: "the create step's listing while the rotation waits for the workers", cp: cp(CARotationStatusReadyForRotation, atCreate),
			want: CARotationListing{DuringCreate: true, ListTime: cutoff.Add(time.Second), WorkerIDs: []string{"w1", "w2"}}},
		{name: "a listing taken once IBM waited for the workers", cp: cp(CARotationStatusReadyForRotation, late),
			want: CARotationListing{ListTime: cutoff.Add(time.Second), WorkerIDs: []string{"w1", "w2"}}},
		{name: "no listing on record", cp: cp(CARotationStatusReadyForRotation, controlplanev1.CertificateAuthorityRotationWorkers{})},
		{name: "a step without a cutoff for the pools", cp: cp(CARotationStatusCreateInProgress, atCreate)},
		{name: "no control plane"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(CARotationListingOf(tc.cp, now)).To(Equal(tc.want))
		})
	}
}

// TestSummarizeRolloutCountsWorkersThatNeverJoined pins the pool's count of a CA rotation (status.caRotation): every
// worker IBM created before the cutoff by the listing at the rotation's start, also one without a Node, which IBM's
// rotate counts; a worker IBM created after the listing (a replacement) is not counted, whether or not it joined yet.
func TestSummarizeRolloutCountsWorkersThatNeverJoined(t *testing.T) {
	g := NewWithT(t)
	now := poolTestNow
	cutoff := now.Add(-2 * time.Hour)
	worker := func(id string) kubernetesservice.Worker {
		return kubernetesservice.Worker{ID: id, PoolID: "p1", Zone: "z1", ActualState: WorkerStateDeployed, HealthState: "normal",
			KubeVersionActual: "1.36.5_1540", KubeVersionTarget: "1.36.5_1540"}
	}
	in := RolloutInput{Workers: []kubernetesservice.Worker{worker("old-joined"), worker("old-never-joined"), worker("new-joining")},
		PoolID: "p1", SizePerZone: 3, Zones: 1, ControlPlaneMinor: mustMinor(t, "1.36"), Policy: infrav1.WorkerUpdatePolicyAutomatic,
		CARotationCutoff:  cutoff,
		CARotationListing: CARotationListing{DuringCreate: true, ListTime: cutoff, WorkerIDs: []string{"old-joined", "old-never-joined"}},
		NodeCreated:       map[string]time.Time{"old-joined": cutoff.Add(-time.Hour)}, NodesListed: true, Now: now}
	summary, err := SummarizeRollout(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(summary.CARotationWorkers).To(Equal([]string{"old-joined", "old-never-joined"}))
	g.Expect(summary.Due).To(Equal(2))
	g.Expect(summary.Next.Worker.ID).To(Equal("old-never-joined"), "the worker without a Node goes first")
	g.Expect(summary.ReplacedWithoutNode).To(Equal([]string{"old-never-joined"}),
		"the replaces of the pool do not wait for it; the worker IBM is still creating is not among them")
	g.Expect(summary.CARotationWorkersByListing).To(Equal([]string{"old-never-joined"}),
		"only the listing counts the worker without a Node; the Node dates the other (status.caRotation.workersByListing)")

	// Under Manual without spec.rollout.after nothing is due, so no replace waits on anything for it either.
	manual := in
	manual.Policy = ""
	summary, err = SummarizeRollout(manual)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(summary.CARotationWorkers).To(Equal([]string{"old-joined", "old-never-joined"}))
	g.Expect(summary.ReplacedWithoutNode).To(BeEmpty(), "not due under Manual")
	manual.RolloutAfter = cutoff
	summary, err = SummarizeRollout(manual)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(summary.ReplacedWithoutNode).To(Equal([]string{"old-never-joined"}), "due through spec.rollout.after at the listing's time")

	// A worker without a Node that is due only for a fix pack is not one of them: nothing proves that IBM did not just
	// create it as a replacement that is still to join.
	patch := in
	patch.CARotationCutoff, patch.CARotationListing = time.Time{}, CARotationListing{}
	patch.Workers = slices.Clone(in.Workers)
	patch.Workers[1].KubeVersionTarget = "1.36.6_1541"
	summary, err = SummarizeRollout(patch)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(summary.Next.Worker.ID).To(Equal("old-never-joined"))
	g.Expect(summary.Next.Decision.DueBecause).To(Equal(WorkerUpdatePatchAvailable))
	g.Expect(summary.ReplacedWithoutNode).To(BeEmpty())

	// Without the listing (one too long to record) only the Node tells.
	in.CARotationListing = CARotationListing{}
	summary, err = SummarizeRollout(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(summary.CARotationWorkers).To(Equal([]string{"old-joined"}))
	g.Expect(summary.ReplacedWithoutNode).To(BeEmpty())
	g.Expect(summary.CARotationWorkersByListing).To(BeEmpty(), "the Node dates every counted worker")
}
