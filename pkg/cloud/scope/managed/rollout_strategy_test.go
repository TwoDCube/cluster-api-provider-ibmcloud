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
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// strategyOf returns a strategy with maxSurge and maxUnavailable parsed as an int or a percentage; "" omits a field.
func strategyOf(maxSurge, maxUnavailable string) infrav1.PoolRolloutStrategy {
	var s infrav1.PoolRolloutStrategy
	if maxSurge != "" {
		v := intstr.Parse(maxSurge)
		s.RollingUpdate.MaxSurge = &v
	}
	if maxUnavailable != "" {
		v := intstr.Parse(maxUnavailable)
		s.RollingUpdate.MaxUnavailable = &v
	}
	return s
}

// TestResolveRolloutStrategy is the decision table of the strategy's resolution: MachineDeployment's defaults,
// Deployment's rounding (maxSurge up per zone, maxUnavailable down across the pool) and both-zero rule.
func TestResolveRolloutStrategy(t *testing.T) {
	testCases := []struct {
		name                 string
		maxSurge, maxUnavail string
		perZone              int64
		zones                int
		want                 ResolvedStrategy
	}{
		{name: "defaults on a 1-worker IKS pool", perZone: 1, zones: 1, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "defaults on a 3x2 pool", perZone: 2, zones: 3, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "50% of 2 per zone rounds to 1", maxSurge: "50%", perZone: 2, zones: 3, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "50% of 3 per zone rounds up to 2", maxSurge: "50%", perZone: 3, zones: 3, want: ResolvedStrategy{MaxSurgePerZone: 2}},
		{name: "1% of 2 per zone rounds up to 1", maxSurge: "1%", perZone: 2, zones: 1, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "100% surges the whole zone", maxSurge: "100%", perZone: 2, zones: 3, want: ResolvedStrategy{MaxSurgePerZone: 2}},
		{name: "999% of 1 per zone", maxSurge: "999%", perZone: 1, zones: 2, want: ResolvedStrategy{MaxSurgePerZone: 10}},
		{name: "in place one at a time", maxSurge: "0", maxUnavail: "1", perZone: 2, zones: 3,
			want: ResolvedStrategy{MaxUnavailable: 1}},
		{name: "34% of 6 rounds down to 2", maxSurge: "0", maxUnavail: "34%", perZone: 2, zones: 3,
			want: ResolvedStrategy{MaxUnavailable: 2}},
		{name: "both resolve to 0: maxUnavailable becomes 1", maxSurge: "0%", maxUnavail: "10%", perZone: 2, zones: 3,
			want: ResolvedStrategy{MaxUnavailable: 1, UnavailableRaised: true}},
		{name: "100% unavailable in place is Recreate", maxSurge: "0", maxUnavail: "100%", perZone: 2, zones: 3,
			want: ResolvedStrategy{MaxUnavailable: 6}},
		{name: "surge with extras", maxSurge: "1", maxUnavail: "1", perZone: 4, zones: 1,
			want: ResolvedStrategy{MaxSurgePerZone: 1, MaxUnavailable: 1}},
		{name: "maxUnavailable 0 alone keeps the default surge", maxUnavail: "0", perZone: 2, zones: 2,
			want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "a pool without workers resolves a percentage to 0 and raises maxUnavailable", maxSurge: "50%", perZone: 0, zones: 2,
			want: ResolvedStrategy{MaxUnavailable: 1, UnavailableRaised: true}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ResolveRolloutStrategy(strategyOf(tc.maxSurge, tc.maxUnavail), tc.perZone, tc.zones)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got.Surges()).To(Equal(tc.want.MaxSurgePerZone > 0))
		})
	}
	for _, tc := range []struct {
		name     string
		strategy infrav1.PoolRolloutStrategy
		perZone  int64
		zones    int
		want     string
	}{
		{name: "Recreate", strategy: infrav1.PoolRolloutStrategy{Type: "Recreate"}, perZone: 1, zones: 1, want: `type is "Recreate"`},
		{name: "a digit string", strategy: infrav1.PoolRolloutStrategy{RollingUpdate: infrav1.PoolRolloutStrategyRollingUpdate{
			MaxSurge: &intstr.IntOrString{Type: intstr.String, StrVal: "5"}}}, perZone: 1, zones: 1, want: `maxSurge is "5"`},
		{name: "a negative integer", strategy: strategyOf("-1", ""), perZone: 1, zones: 1, want: "maxSurge is -1"},
		{name: "above 500", strategy: strategyOf("", "501"), perZone: 1, zones: 1, want: "maxUnavailable is 501"},
		{name: "above 100%", strategy: strategyOf("", "101%"), perZone: 1, zones: 1, want: `maxUnavailable is "101%"`},
		{name: "a negative size", strategy: strategyOf("", ""), perZone: -1, zones: 1, want: "desired workers per zone are -1"},
		{name: "no zone", strategy: strategyOf("", ""), perZone: 1, zones: 0, want: "has 0 zones"},
	} {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			_, err := ResolveRolloutStrategy(tc.strategy, tc.perZone, tc.zones)
			NewWithT(t).Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

// TestResolveCycleStrategy covers the strategy of a surge cycle in flight: its percentages resolve against the cycle's
// base, so that neither a failing pool guard (no valid MachinePool size) nor a MachinePool change during the cycle
// changes what they mean; a base raised by a folded growth moves them; the owner's own values (maxSurge 0%, an invalid
// value) still apply; and a record without a base is rejected.
func TestResolveCycleStrategy(t *testing.T) {
	record := func(base int32) infrav1.SurgeCycleStatus {
		return infrav1.SurgeCycleStatus{BaseSizePerZone: base, SurgePerZone: 1, NewestWorkerBefore: "w3"}
	}
	testCases := []struct {
		name                 string
		maxSurge, maxUnavail string
		base                 int32
		zones                int
		want                 ResolvedStrategy
	}{
		{name: "the defaults", base: 2, zones: 2, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "maxSurge 50% of the base's 2 per zone is 1, never 0 with maxUnavailable raised", maxSurge: "50%", base: 2,
			zones: 2, want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "maxUnavailable 25% of the base's 4 workers is 1", maxUnavail: "25%", base: 2, zones: 2,
			want: ResolvedStrategy{MaxSurgePerZone: 1, MaxUnavailable: 1}},
		{name: "both as percentages against a 1-worker base", maxSurge: "50%", maxUnavail: "25%", base: 1, zones: 1,
			want: ResolvedStrategy{MaxSurgePerZone: 1}},
		{name: "a base raised to 8 per zone moves the percentages", maxSurge: "50%", maxUnavail: "25%", base: 8, zones: 2,
			want: ResolvedStrategy{MaxSurgePerZone: 4, MaxUnavailable: 4}},
		{name: "the owner's maxSurge 0% still selects no surge", maxSurge: "0%", maxUnavail: "10%", base: 2, zones: 2,
			want: ResolvedStrategy{MaxUnavailable: 1, UnavailableRaised: true}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			strategy := strategyOf(tc.maxSurge, tc.maxUnavail)
			got, err := ResolveCycleStrategy(strategy, record(tc.base), tc.zones)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
			same, err := ResolveRolloutStrategy(strategy, int64(tc.base), tc.zones)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(same), "a cycle resolves as a MachinePool at its base would")
		})
	}
	for _, tc := range []struct {
		name     string
		strategy infrav1.PoolRolloutStrategy
		base     int32
		want     string
	}{
		{name: "a record without a base", strategy: strategyOf("50%", ""), base: 0,
			want: "status.disruption.surge.baseSizePerZone is 0"},
		{name: "a negative base", strategy: strategyOf("", ""), base: -1, want: "baseSizePerZone is -1"},
		{name: "a value stored past CEL", strategy: strategyOf("", "101%"), base: 2, want: `maxUnavailable is "101%"`},
	} {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			_, err := ResolveCycleStrategy(tc.strategy, record(tc.base), 2)
			NewWithT(t).Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

// TestSurgeHoldBackoff covers the backoff of a held surge (3, 6, 12, 24, 48, 60, 60 minutes), the hold's end on a new
// hash, on another IBM version (SurgeNotApplied), when nothing is due and at its retry time, and that attempts count
// only while the inputs stay the same.
func TestSurgeHoldBackoff(t *testing.T) {
	g := NewWithT(t)
	last := poolTestNow
	for attempts, minutes := range map[int32]int{0: 3, 1: 3, 2: 6, 3: 12, 4: 24, 5: 48, 6: 60, 7: 60, 20: 60} {
		g.Expect(SurgeRetryTime(attempts, last)).To(Equal(last.Add(time.Duration(minutes)*time.Minute)), "attempt %d", attempts)
	}
	spec := poolObject("p", "p").Spec
	hash := SurgeInputsHash(spec)
	g.Expect(hash).To(MatchRegexp(`^[0-9a-f]{64}$`))

	first := NextSurgeHold(infrav1.PoolSurgeHold{}, infrav1.PoolSurgeHoldSurgeRefused, hash, "", "IBM refused it\n(HTTP 400)", last)
	g.Expect(first.Attempts).To(Equal(int32(1)))
	g.Expect(first.Message).To(Equal("IBM refused it (HTTP 400)"), "the cause is kept on one line")
	g.Expect(first.RetryTime.Time).To(Equal(last.Add(3 * time.Minute)))
	second := NextSurgeHold(first, infrav1.PoolSurgeHoldSurgeWorkerFailed, hash, "", strings.Repeat("x", 600), last.Add(time.Hour))
	g.Expect(second.Attempts).To(Equal(int32(2)), "the same inputs failed again")
	g.Expect(second.RetryTime.Time).To(Equal(last.Add(time.Hour + 6*time.Minute)))
	g.Expect(second.Message).To(HaveLen(512), "the cause fits status.rollout.surgeHold.message")
	g.Expect(second.Message).To(HaveSuffix("..."))
	other := NextSurgeHold(second, infrav1.PoolSurgeHoldSurgeRefused, "other", "", "", last)
	g.Expect(other.Attempts).To(Equal(int32(1)), "new inputs count from 1")

	g.Expect(SurgeHeld(first, hash, "", 1, last.Add(2*time.Minute))).To(BeTrue())
	g.Expect(SurgeHeld(first, hash, "", 1, last.Add(3*time.Minute))).To(BeFalse(), "the retry time has passed")
	g.Expect(SurgeHeld(first, "changed", "", 1, last)).To(BeFalse(), "the owner changed a rollout input")
	g.Expect(SurgeHeld(first, hash, "", 0, last)).To(BeFalse(), "nothing is due")
	g.Expect(SurgeHeld(infrav1.PoolSurgeHold{}, hash, "", 1, last)).To(BeFalse())

	notApplied := NextSurgeHold(infrav1.PoolSurgeHold{}, infrav1.PoolSurgeHoldSurgeNotApplied, hash, "1.36.5_1540", "", last)
	g.Expect(notApplied.Message).To(BeEmpty(), "no cause, no message")
	g.Expect(notApplied.RetryTime.IsZero()).To(BeTrue(), "SurgeNotApplied waits for another version, not for a time")
	g.Expect(SurgeHeld(notApplied, hash, "1.36.5_1540", 1, last.Add(24*time.Hour))).To(BeTrue())
	g.Expect(SurgeHeld(notApplied, hash, "1.36.5_1545", 1, last)).To(BeFalse(), "IBM lists another newest version")
}

// TestSurgeCycleNumber checks the number a cycle in flight carries in messages and events: its recorded number, or, for
// a record without one (rebuilt from the surge-cycle annotation), the count of completed cycles + 1, with a missing or
// broken count read as 0.
func TestSurgeCycleNumber(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cycle     int32
		completed *int32
		want      int32
	}{
		{name: "the recorded number wins over the count", cycle: 2, completed: ptr.To[int32](5), want: 2},
		{name: "a rebuilt record without a count is cycle 1", want: 1},
		{name: "a rebuilt record follows the count", completed: ptr.To[int32](2), want: 3},
		{name: "a negative count (stored past the schema) reads as 0", completed: ptr.To[int32](-4), want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(SurgeCycleNumber(infrav1.SurgeCycleStatus{Cycle: tc.cycle}, tc.completed)).To(Equal(tc.want))
		})
	}
}

// TestRolloutBegins is the decision table of the start of a rollout, which restarts status.rollout.removedWorkers and
// completedCycles: due workers after the last published count was none (0 or absent) with no surge cycle or in-place
// replacement in flight. A due count that stays above 0 or rises during a cycle or a replacement is the same rollout,
// due workers that first appear during a scale-down or a pool deletion begin one (the count published then would
// otherwise hide the start from every later reconcile), and an empty due list (nothing due, or a reconcile that cannot
// date the Nodes) never begins one.
func TestRolloutBegins(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lastDue  *int32
		due      int
		inFlight infrav1.WorkerDisruptionOperation
		want     bool
	}{
		{name: "due workers after a count of none begin a rollout", lastDue: ptr.To[int32](0), due: 4, want: true},
		{name: "due workers on the first count begin a rollout", due: 2, want: true},
		{name: "due workers after a count of some go on with the rollout", lastDue: ptr.To[int32](2), due: 2},
		{name: "more due workers than counted before go on with the rollout", lastDue: ptr.To[int32](2), due: 5},
		{name: "nothing due begins nothing (the last rollout's counts stay)", lastDue: ptr.To[int32](0)},
		{name: "an empty due list after a count of some begins nothing (Nodes not dated)", lastDue: ptr.To[int32](2)},
		{name: "due workers that appear during a surge cycle join its rollout", lastDue: ptr.To[int32](0), due: 3,
			inFlight: infrav1.WorkerDisruptionOperationSurge},
		{name: "due workers that appear during an in-place replacement join its rollout", lastDue: ptr.To[int32](0), due: 3,
			inFlight: infrav1.WorkerDisruptionOperationReplace},
		{name: "due workers that appear during a scale-down begin a rollout", lastDue: ptr.To[int32](0), due: 4,
			inFlight: infrav1.WorkerDisruptionOperationScaleDown, want: true},
		{name: "due workers on the first count during a scale-down begin a rollout", due: 1,
			inFlight: infrav1.WorkerDisruptionOperationScaleDown, want: true},
		{name: "due workers that appear during a pool deletion begin a rollout", lastDue: ptr.To[int32](0), due: 2,
			inFlight: infrav1.WorkerDisruptionOperationDeletePool, want: true},
		{name: "a rollout a scale-down interrupts goes on", lastDue: ptr.To[int32](2), due: 2,
			inFlight: infrav1.WorkerDisruptionOperationScaleDown},
		{name: "nothing due during a scale-down begins nothing", lastDue: ptr.To[int32](0),
			inFlight: infrav1.WorkerDisruptionOperationScaleDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(RolloutBegins(tc.lastDue, tc.due, tc.inFlight)).To(Equal(tc.want))
		})
	}
}

// TestSurgeCycleProgress is the decision table of "replaced k of n" while a cycle is in flight: n is always the desired
// workers (the base times the zones), and k counts every desired slot whose due worker is gone or being removed. The
// surge workers IBM lists never count as replaced, nor do they count against k when one of them is due itself.
func TestSurgeCycleProgress(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2", "us-south-3"}
	workers := surgePool(2, zones...) // aa..af: the 6 old workers, 2 per zone
	watermark := surgeID(5)
	for i := 6; i < 9; i++ { // ag, ah, ai: the cycle's new workers, one per zone
		workers = append(workers, poolWorker(surgeID(i), zones[i%3], WorkerStateDeployed, "normal"))
	}
	old := []string{surgeID(0), surgeID(1), surgeID(2), surgeID(3), surgeID(4), surgeID(5)}
	rec := infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: watermark}
	for _, tc := range []struct {
		name         string
		rec          infrav1.SurgeCycleStatus
		zones        int
		due          []string
		wantReplaced int64
		wantDesired  int64
	}{
		{name: "every old worker due, the pool grown: nothing replaced yet", rec: rec, zones: 3, due: old,
			wantReplaced: 0, wantDesired: 6},
		{name: "the victims IBM removes are no longer due: replaced", rec: rec, zones: 3, due: old[3:],
			wantReplaced: 3, wantDesired: 6},
		{name: "a due surge worker (another version) is not an old worker still to replace", rec: rec, zones: 3,
			due: append(slices.Clone(old[3:]), surgeID(6)), wantReplaced: 3, wantDesired: 6},
		{name: "nothing due any more: all replaced", rec: rec, zones: 3, wantReplaced: 6, wantDesired: 6},
		{name: "a base raised by a MachinePool growth raises n", rec: infrav1.SurgeCycleStatus{BaseSizePerZone: 3,
			SurgePerZone: 1, NewestWorkerBefore: watermark}, zones: 3, due: old[3:], wantReplaced: 6, wantDesired: 9},
		{name: "more due workers than desired (a zone IBM grew beyond the record) report 0, never below", rec: infrav1.SurgeCycleStatus{
			BaseSizePerZone: 1, SurgePerZone: 1, NewestWorkerBefore: watermark}, zones: 3, due: old, wantReplaced: 0, wantDesired: 3},
		{name: "a record without a watermark counts every due worker as old", rec: infrav1.SurgeCycleStatus{BaseSizePerZone: 2,
			SurgePerZone: 1}, zones: 3, due: append(slices.Clone(old[3:]), surgeID(6)), wantReplaced: 2, wantDesired: 6},
		{name: "zones below 1 count as one zone", rec: rec, zones: 0, due: old[:1], wantReplaced: 1, wantDesired: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			replaced, desired := SurgeCycleProgress(tc.rec, tc.zones, surgeTestPicks(workers, tc.due...))
			g.Expect(replaced).To(Equal(tc.wantReplaced), "replaced")
			g.Expect(desired).To(Equal(tc.wantDesired), "desired")
		})
	}
}

// TestSurgeInputsHash checks that the hash covers exactly the owner's rollout inputs, with the defaults resolved: an
// omitted field and its default hash alike, CAPIBM's own writes (spec.providerIDList, metadata.generation) change
// nothing, and every owner input changes it.
func TestSurgeInputsHash(t *testing.T) {
	g := NewWithT(t)
	base := poolObject("p", "p")
	base.Spec.Rollout.Strategy = infrav1.PoolRolloutStrategy{}
	hash := SurgeInputsHash(base.Spec)

	defaults := base.DeepCopy()
	defaults.Spec.Rollout.Strategy = strategyOf("1", "0")
	defaults.Spec.Rollout.Strategy.Type = infrav1.PoolRolloutStrategyTypeRollingUpdate
	defaults.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
	g.Expect(SurgeInputsHash(defaults.Spec)).To(Equal(hash), "an omitted field and its default hash alike")

	own := base.DeepCopy()
	own.Spec.ProviderIDList = []string{providerIDOf("w9")}
	own.Generation = 7
	g.Expect(SurgeInputsHash(own.Spec)).To(Equal(hash), "CAPIBM's own writes never end a hold")

	for name, change := range map[string]func(p *infrav1.IBMCloudManagedMachinePool){
		"rollout.after":  func(p *infrav1.IBMCloudManagedMachinePool) { p.Spec.Rollout.After = metav1.NewTime(poolTestNow) },
		"maxSurge":       func(p *infrav1.IBMCloudManagedMachinePool) { p.Spec.Rollout.Strategy = strategyOf("2", "") },
		"maxUnavailable": func(p *infrav1.IBMCloudManagedMachinePool) { p.Spec.Rollout.Strategy = strategyOf("", "1") },
		"policy": func(p *infrav1.IBMCloudManagedMachinePool) {
			p.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		},
		"operating system": func(p *infrav1.IBMCloudManagedMachinePool) { p.Spec.OperatingSystem = "UBUNTU_24_64" },
	} {
		changed := base.DeepCopy()
		change(changed)
		g.Expect(SurgeInputsHash(changed.Spec)).NotTo(Equal(hash), name)
	}
}

// TestCompareWorkerIDs checks the age order of IBM worker IDs: the hexadecimal counter after a shared prefix decides,
// also across a change of the counter's width, and other IDs compare as text.
func TestCompareWorkerIDs(t *testing.T) {
	g := NewWithT(t)
	g.Expect(compareWorkerIDs("kube-c1-pool-0000015f", "kube-c1-pool-000001a0")).To(Equal(-1))
	g.Expect(compareWorkerIDs("kube-c1-pool-00000fff", "kube-c1-pool-0001000")).To(Equal(-1), "by the counter's value")
	g.Expect(compareWorkerIDs("kube-c1-pool-000001a0", "kube-c1-pool-000001a0")).To(Equal(0))
	g.Expect(compareWorkerIDs("w4", "w3")).To(Equal(1))
	g.Expect(surgeWorkerOfCycle("kube-c1-pool-000001a1", "kube-c1-pool-000001a0")).To(BeTrue())
	g.Expect(surgeWorkerOfCycle("kube-c1-pool-0000019f", "kube-c1-pool-000001a0")).To(BeFalse())
}

// surgeTestPicks returns due picks for the workers, in the order given (the classifier's order in the tests).
func surgeTestPicks(workers []kubernetesservice.Worker, ids ...string) []ReplacementPick {
	picks := make([]ReplacementPick, 0, len(ids))
	for _, id := range ids {
		w, _ := workerByID(workers, id)
		picks = append(picks, ReplacementPick{Worker: w, Decision: WorkerUpdateDecision{Due: true, DueBecause: WorkerUpdateRolloutRequested}})
	}
	return picks
}

// surgePool returns workers of the test pool: perZone deployed, normal workers in each of the zones, named
// w0..w<n-1> round-robin over the zones (w0 in the first zone).
func surgePool(perZone int, zones ...string) []kubernetesservice.Worker {
	workers := make([]kubernetesservice.Worker, 0, perZone*len(zones))
	for i := range perZone * len(zones) {
		workers = append(workers, poolWorker(surgeID(i), zones[i%len(zones)], WorkerStateDeployed, "normal"))
	}
	return workers
}

// surgeID is the test worker ID of index i: fixed width, so that compareWorkerIDs orders them by i.
func surgeID(i int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	return "kube-c-p-" + letters[i/26%26:i/26%26+1] + letters[i%26:i%26+1]
}

// readyAll returns Node Ready times long past for the workers.
func readyAll(workers []kubernetesservice.Worker) map[string]time.Time {
	ready := map[string]time.Time{}
	for _, w := range workers {
		ready[w.ID] = poolTestNow.Add(-time.Hour)
	}
	return ready
}

// TestPlanSurgeCycle is the decision table of a cycle's start and size.
func TestPlanSurgeCycle(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	workers := surgePool(2, zones...) // aa ac in zone 1, ab ad in zone 2
	pool := ibmPool("workers", 2, zones...)
	testCases := []struct {
		name    string
		workers []kubernetesservice.Worker
		pool    kubernetesservice.WorkerPool
		desired int64
		due     []string
		surge   int64
		want    SurgeCyclePlan
	}{
		{name: "nothing due plans nothing", workers: workers, pool: pool, desired: 2, surge: 1, want: SurgeCyclePlan{}},
		{name: "one due worker per zone with maxSurge 1", workers: workers, pool: pool, desired: 2, due: []string{"kube-c-p-aa", "kube-c-p-ab"},
			surge: 1, want: SurgeCyclePlan{Start: true, SurgePerZone: 1, GrownSizePerZone: 3,
				PlannedVictims: []string{"kube-c-p-aa", "kube-c-p-ab"}, NewestWorkerBefore: "kube-c-p-ad"}},
		{name: "the surge is capped by the most due workers of a zone", workers: workers, pool: pool, desired: 2,
			due: []string{"kube-c-p-aa"}, surge: 3, want: SurgeCyclePlan{Start: true, SurgePerZone: 1, GrownSizePerZone: 3,
				PlannedVictims: []string{"kube-c-p-aa"}, NewestWorkerBefore: "kube-c-p-ad"}},
		{name: "two due in one zone with maxSurge 2", workers: workers, pool: pool, desired: 2,
			due: []string{"kube-c-p-aa", "kube-c-p-ac"}, surge: 2, want: SurgeCyclePlan{Start: true, SurgePerZone: 2,
				GrownSizePerZone: 4, PlannedVictims: []string{"kube-c-p-aa", "kube-c-p-ac"}, NewestWorkerBefore: "kube-c-p-ad"}},
		{name: "IBM's pool not at the MachinePool's size waits", workers: workers, pool: ibmPool("workers", 3, zones...), desired: 2,
			due: []string{"kube-c-p-aa"}, surge: 1, want: SurgeCyclePlan{Reason: ReasonWaitingForPoolSize,
				NewestWorkerBefore: "kube-c-p-ad"}},
		{name: "a short zone waits", workers: withState(workers, WorkerStateDeleted, "kube-c-p-ab"), pool: pool, desired: 2,
			due: []string{"kube-c-p-aa"}, surge: 1, want: SurgeCyclePlan{Reason: ReasonWaitingForPoolSize, NewestWorkerBefore: "kube-c-p-ad"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			plan, err := PlanSurgeCycle(SurgeCycleInput{Workers: tc.workers, Pool: &tc.pool, Zones: zones, Desired: tc.desired,
				Due: surgeTestPicks(tc.workers, tc.due...), Strategy: ResolvedStrategy{MaxSurgePerZone: tc.surge}})
			g.Expect(err).NotTo(HaveOccurred())
			plan.Message = ""
			g.Expect(plan).To(Equal(tc.want))
		})
	}
	t.Run("auto-rebalance off in a zone waits", func(t *testing.T) {
		g := NewWithT(t)
		off := ibmPool("workers", 2, zones...)
		off.Zones[1].AutobalanceEnabled = false
		plan, err := PlanSurgeCycle(SurgeCycleInput{Workers: workers, Pool: &off, Zones: zones, Desired: 2,
			Due: surgeTestPicks(workers, "kube-c-p-aa"), Strategy: ResolvedStrategy{MaxSurgePerZone: 1}})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(plan.Start).To(BeFalse())
		g.Expect(plan.Reason).To(Equal(ReasonAutoRebalanceDisabled))
		g.Expect(plan.Message).To(ContainSubstring("ibmcloud ks worker-pool rebalance"))
	})
	t.Run("the 500 workers of spec.providerIDList bound the surge", func(t *testing.T) {
		g := NewWithT(t)
		for _, tc := range []struct {
			perZone, surge, want int64
			reason               DisruptionReason
		}{
			{perZone: 250, surge: 1, want: 0, reason: ReasonSurgeExceedsPoolLimit},
			{perZone: 249, surge: 1, want: 1},
			{perZone: 200, surge: 200, want: 50},
		} {
			big := surgePool(int(tc.perZone), zones...)
			bigPool := ibmPool("workers", tc.perZone, zones...)
			var due []string
			for _, w := range big {
				due = append(due, w.ID)
			}
			plan, err := PlanSurgeCycle(SurgeCycleInput{Workers: big, Pool: &bigPool, Zones: zones, Desired: tc.perZone,
				Due: surgeTestPicks(big, due...), Strategy: ResolvedStrategy{MaxSurgePerZone: tc.surge}})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(plan.SurgePerZone).To(Equal(tc.want), "%d per zone", tc.perZone)
			g.Expect(plan.Reason).To(Equal(tc.reason))
			g.Expect((tc.perZone + plan.SurgePerZone) * 2).To(BeNumerically("<=", MaxPoolWorkers))
		}
	})
	t.Run("rejects invalid input", func(t *testing.T) {
		g := NewWithT(t)
		_, err := PlanSurgeCycle(SurgeCycleInput{Pool: &pool, Zones: zones, Desired: 0, Strategy: ResolvedStrategy{MaxSurgePerZone: 1}})
		g.Expect(err).To(MatchError(ContainSubstring("Desired is 0")))
		_, err = PlanSurgeCycle(SurgeCycleInput{Pool: &pool, Zones: zones, Desired: 1})
		g.Expect(err).To(MatchError(ContainSubstring("does not surge")))
		_, err = PlanSurgeCycle(SurgeCycleInput{Pool: &pool, Zones: []string{"z", "z"}, Desired: 1, Strategy: ResolvedStrategy{MaxSurgePerZone: 1}})
		g.Expect(err).To(MatchError(ContainSubstring("zone z twice")))
	})
}

// TestSelectSurgeVictims is the decision table of the victims of a cycle once its new workers are ready: base 2 per
// zone, the cycle's own new workers ba (zone 1) and bb (zone 2) above the watermark ad.
func TestSelectSurgeVictims(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	grown := append(surgePool(2, zones...), poolWorker("kube-c-p-ba", "us-south-1", WorkerStateDeployed, "normal"),
		poolWorker("kube-c-p-bb", "us-south-2", WorkerStateDeployed, "normal"))
	testCases := []struct {
		name     string
		workers  []kubernetesservice.Worker
		due      []string
		u        int64
		notReady []string
		marked   []string
		// withoutNode is SurgeVictimsInput.ReplacedWithoutNode: due workers that never joined, which the CA rotation replaces.
		withoutNode []string
		want        SurgeVictims
	}{
		{name: "each zone gives up its due worker", workers: grown, due: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"},
			want: SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-ab"}, DueVictims: []string{"kube-c-p-aa", "kube-c-p-ab"}}},
		{name: "a zone without a due worker gives back its own new worker", workers: grown, due: []string{"kube-c-p-aa"},
			want: SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-bb"}, DueVictims: []string{"kube-c-p-aa"},
				OwnSurplus: []string{"kube-c-p-bb"}}},
		{name: "nothing due gives back every own worker", workers: grown,
			want: SurgeVictims{Victims: []string{"kube-c-p-ba", "kube-c-p-bb"}, OwnSurplus: []string{"kube-c-p-ba", "kube-c-p-bb"}}},
		{name: "maxUnavailable adds due workers across the pool", workers: grown, u: 1,
			due: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"},
			want: SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac"},
				DueVictims: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac"}, Extras: []string{"kube-c-p-ac"}}},
		{name: "an unavailable due worker goes first and costs the bound nothing", workers: grown,
			due: []string{"kube-c-p-aa", "kube-c-p-ac"}, notReady: []string{"kube-c-p-ac"},
			want: SurgeVictims{Victims: []string{"kube-c-p-ac", "kube-c-p-bb"}, DueVictims: []string{"kube-c-p-ac"},
				OwnSurplus: []string{"kube-c-p-bb"}}},
		{name: "a worker that is not due became unavailable: blocked", workers: grown, due: []string{"kube-c-p-aa"},
			notReady: []string{"kube-c-p-ac"},
			want:     SurgeVictims{Blocked: true, Unavailable: []string{"kube-c-p-ac"}}},
		{name: "the same with maxUnavailable 1 goes on", workers: grown, due: []string{"kube-c-p-aa"}, u: 1,
			notReady: []string{"kube-c-p-ac"},
			want: SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-bb"}, DueVictims: []string{"kube-c-p-aa"},
				OwnSurplus: []string{"kube-c-p-bb"}}},
		{name: "a marked due worker is kept, a marked worker that is neither due nor own is unchosen", workers: grown,
			due: []string{"kube-c-p-aa", "kube-c-p-ac"}, marked: []string{"kube-c-p-ac", "kube-c-p-ad"},
			want: SurgeVictims{Victims: []string{"kube-c-p-ac", "kube-c-p-bb"}, DueVictims: []string{"kube-c-p-ac"},
				OwnSurplus: []string{"kube-c-p-bb"}, Unchosen: []string{"kube-c-p-ad"}}},
		{name: "victims removed before a move leave nothing to remove", workers: withState(grown, WorkerStateDeleted, "kube-c-p-aa", "kube-c-p-ab"),
			due: []string{"kube-c-p-ac", "kube-c-p-ad"}, want: SurgeVictims{}},
		// A CA rotation through the strategy: both workers of us-south-1 never joined as a Node, and the CA rotation counts and replaces
		// them. They never held capacity, so the bound does not wait for them: without the rule the second one would block
		// every cycle for good (maxSurge 1 takes one per zone), and with it IBM's rotate.
		{name: "two workers of one zone that never joined and that the CA rotation replaces do not block", workers: grown,
			due: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"}, notReady: []string{"kube-c-p-aa", "kube-c-p-ac"},
			withoutNode: []string{"kube-c-p-aa", "kube-c-p-ac"},
			want:        SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-ab"}, DueVictims: []string{"kube-c-p-aa", "kube-c-p-ab"}}},
		{name: "the same workers unavailable for another reason block, as for any broken worker", workers: grown,
			due: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"}, notReady: []string{"kube-c-p-aa", "kube-c-p-ac"},
			want: SurgeVictims{Blocked: true, Unavailable: []string{"kube-c-p-ac"}}},
		{name: "with maxUnavailable 1 the second worker that never joined goes as an extra, costing the bound nothing",
			workers: grown, u: 1, due: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"},
			notReady: []string{"kube-c-p-aa", "kube-c-p-ac"}, withoutNode: []string{"kube-c-p-aa", "kube-c-p-ac"},
			want: SurgeVictims{Victims: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac"},
				DueVictims: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac"}, Extras: []string{"kube-c-p-ac"}}},
		{name: "a block names the broken workers, not those that never joined and that the rollout replaces", workers: grown,
			due: []string{"kube-c-p-aa", "kube-c-p-ac"}, notReady: []string{"kube-c-p-aa", "kube-c-p-ab", "kube-c-p-ac", "kube-c-p-ad"},
			withoutNode: []string{"kube-c-p-aa", "kube-c-p-ac"},
			want:        SurgeVictims{Blocked: true, Unavailable: []string{"kube-c-p-ab", "kube-c-p-ad"}}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ready := readyAll(tc.workers)
			for _, id := range tc.notReady {
				delete(ready, id)
			}
			got, err := SelectSurgeVictims(SurgeVictimsInput{Workers: tc.workers, PoolID: poolTestPoolID, Zones: zones,
				BaseSizePerZone: 2, NewestWorkerBefore: "kube-c-p-ad", Due: surgeTestPicks(tc.workers, tc.due...),
				MaxUnavailable: tc.u, ReadySince: ready, Now: poolTestNow, Marked: tc.marked, ReplacedWithoutNode: tc.withoutNode})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
	t.Run("rejects invalid input", func(t *testing.T) {
		g := NewWithT(t)
		_, err := SelectSurgeVictims(SurgeVictimsInput{PoolID: "p", Zones: zones, NewestWorkerBefore: "w", Now: poolTestNow})
		g.Expect(err).To(MatchError(ContainSubstring("BaseSizePerZone is 0")))
		_, err = SelectSurgeVictims(SurgeVictimsInput{PoolID: "p", Zones: zones, BaseSizePerZone: 1, Now: poolTestNow})
		g.Expect(err).To(MatchError(ContainSubstring("NewestWorkerBefore is empty")))
	})
}

// TestSelectSurgeVictimsOwnOrder is the decision table of the order in which a zone gives back the cycle's own workers
// when it keeps some of them: a growth of the MachinePool from 2 to 3 workers per zone folded into a cycle with the
// watermark ad, so that each zone holds its 2 old workers and 2 new ones (ba and bc in us-south-1, bb and bd in
// us-south-2) and gives one new worker back. Nothing is due, and MaxUnavailable covers the pool, as for a give-back
// (ownOnlyInput). A failed new worker goes first, then one that is not available otherwise, then a marked one, then the
// newest: a give-back for a failed or stuck worker removes that worker and keeps a working one.
func TestSelectSurgeVictimsOwnOrder(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	newWorkers := []kubernetesservice.Worker{poolWorker("kube-c-p-ba", "us-south-1", WorkerStateDeployed, "normal"),
		poolWorker("kube-c-p-bb", "us-south-2", WorkerStateDeployed, "normal"),
		poolWorker("kube-c-p-bc", "us-south-1", WorkerStateDeployed, "normal"),
		poolWorker("kube-c-p-bd", "us-south-2", WorkerStateDeployed, "normal")}
	for _, tc := range []struct {
		name     string
		failed   []string
		notReady []string
		marked   []string
		want     SurgeVictims
	}{
		{name: "every new worker available: the newest of each zone",
			want: SurgeVictims{Victims: []string{"kube-c-p-bc", "kube-c-p-bd"}, OwnSurplus: []string{"kube-c-p-bc", "kube-c-p-bd"}}},
		{name: "a failed new worker goes before a newer working one", failed: []string{"kube-c-p-bb"},
			want: SurgeVictims{Victims: []string{"kube-c-p-bb", "kube-c-p-bc"}, OwnSurplus: []string{"kube-c-p-bb", "kube-c-p-bc"}}},
		{name: "a new worker without a Ready Node goes before a newer working one", notReady: []string{"kube-c-p-ba"},
			want: SurgeVictims{Victims: []string{"kube-c-p-ba", "kube-c-p-bd"}, OwnSurplus: []string{"kube-c-p-ba", "kube-c-p-bd"}}},
		{name: "a failed new worker goes before one that is only not available", failed: []string{"kube-c-p-ba"},
			notReady: []string{"kube-c-p-bc"},
			want:     SurgeVictims{Victims: []string{"kube-c-p-ba", "kube-c-p-bd"}, OwnSurplus: []string{"kube-c-p-ba", "kube-c-p-bd"}}},
		{name: "an unavailable new worker goes before a marked one, which is uncordoned", notReady: []string{"kube-c-p-ba"},
			marked: []string{"kube-c-p-bc"},
			want: SurgeVictims{Victims: []string{"kube-c-p-ba", "kube-c-p-bd"}, OwnSurplus: []string{"kube-c-p-ba", "kube-c-p-bd"},
				Unchosen: []string{"kube-c-p-bc"}}},
		{name: "among working new workers a marked one goes before the newest", marked: []string{"kube-c-p-bb"},
			want: SurgeVictims{Victims: []string{"kube-c-p-bb", "kube-c-p-bc"}, OwnSurplus: []string{"kube-c-p-bb", "kube-c-p-bc"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			workers := append(surgePool(2, zones...), newWorkers...)
			for i := range workers {
				if slices.Contains(tc.failed, workers[i].ID) {
					workers[i].ActualState = "provision_failed"
				}
			}
			ready := readyAll(workers)
			for _, id := range append(slices.Clone(tc.failed), tc.notReady...) {
				delete(ready, id)
			}
			got, err := SelectSurgeVictims(SurgeVictimsInput{Workers: workers, PoolID: poolTestPoolID, Zones: zones,
				BaseSizePerZone: 3, NewestWorkerBefore: "kube-c-p-ad", MaxUnavailable: 6, ReadySince: ready, Now: poolTestNow,
				Marked: tc.marked})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestSelectSurgeVictimsProperties checks the safety properties over generated listings: a victim is always due or the
// cycle's own (the due-only rule); the available workers that stay are at least the desired workers minus
// maxUnavailable, or nothing is chosen (the availability bound); no zone loses more than its excess plus the extras;
// with every worker available and maxUnavailable 0 a cycle is never blocked; and no zone gives back an available new
// worker of the cycle while it keeps one that is not available.
func TestSelectSurgeVictimsProperties(t *testing.T) {
	zones := []string{"z1", "z2", "z3"}
	rng := rand.New(rand.NewPCG(28, 11)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 2000 {
		base := 1 + rng.IntN(3)
		surge := 1 + rng.IntN(2)
		u := int64(rng.IntN(3))
		workers := make([]kubernetesservice.Worker, 0, (base+surge)*len(zones))
		index := 0
		for _, z := range zones {
			for range base {
				workers = append(workers, kubernetesservice.Worker{ID: surgeID(index), PoolID: poolTestPoolID, Zone: z,
					ActualState: WorkerStateDeployed, HealthState: "normal"})
				index++
			}
		}
		watermark := surgeID(index - 1)
		for _, z := range zones {
			for range surge {
				workers = append(workers, kubernetesservice.Worker{ID: surgeID(index), PoolID: poolTestPoolID, Zone: z,
					ActualState: WorkerStateDeployed, HealthState: "normal"})
				index++
			}
		}
		ready := readyAll(workers)
		var due, marked []string
		allAvailable := rng.IntN(2) == 0
		for _, w := range workers {
			if !surgeWorkerOfCycle(w.ID, watermark) && rng.IntN(2) == 0 {
				due = append(due, w.ID)
			}
			if !allAvailable && rng.IntN(5) == 0 {
				delete(ready, w.ID)
			}
			// Drain-owner markers on any worker, due or not (a cycle rebuilt after a move, or sent back to Surging).
			if rng.IntN(4) == 0 {
				marked = append(marked, w.ID)
			}
		}
		got, err := SelectSurgeVictims(SurgeVictimsInput{Workers: workers, PoolID: poolTestPoolID, Zones: zones,
			BaseSizePerZone: int64(base), NewestWorkerBefore: watermark, Due: surgeTestPicks(workers, due...),
			MaxUnavailable: u, ReadySince: ready, Now: poolTestNow, Marked: marked})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		if allAvailable && u == 0 {
			g.Expect(got.Blocked).To(BeFalse(), "every worker available: never blocked")
		}
		if got.Blocked {
			g.Expect(got.Victims).To(BeEmpty())
			continue
		}
		stay := 0
		for _, w := range workers {
			if !slices.Contains(got.Victims, w.ID) && workerAvailable(w, ready, 0, poolTestNow) {
				stay++
			}
		}
		g.Expect(int64(stay)).To(BeNumerically(">=", int64(base*len(zones))-u), "availability bound")
		for _, id := range got.Victims {
			g.Expect(slices.Contains(due, id) || surgeWorkerOfCycle(id, watermark)).To(BeTrue(), "due-only rule: %s", id)
		}
		for _, id := range marked {
			// The due-only rule with markers: a marked worker is either a victim (due or the cycle's own) or uncordoned, never both.
			g.Expect(slices.Contains(got.Victims, id) != slices.Contains(got.Unchosen, id)).To(BeTrue(), "due-only rule, marked: %s", id)
		}
		for _, id := range got.Unchosen {
			g.Expect(slices.Contains(marked, id)).To(BeTrue(), "only marked workers are uncordoned: %s", id)
		}
		g.Expect(int64(len(got.Extras))).To(BeNumerically("<=", u))
		// No broken new worker kept for a working one: a zone never gives back an available new worker of the cycle while
		// it keeps one that is not available.
		for _, victim := range got.OwnSurplus {
			v, _ := workerByID(workers, victim)
			if !workerAvailable(v, ready, 0, poolTestNow) {
				continue
			}
			for _, w := range workers {
				if w.Zone == v.Zone && surgeWorkerOfCycle(w.ID, watermark) && !slices.Contains(got.Victims, w.ID) {
					g.Expect(workerAvailable(w, ready, 0, poolTestNow)).To(BeTrue(),
						"zone %s gives back the available %s and keeps the unavailable %s", v.Zone, victim, w.ID)
				}
			}
		}
	}
}

// surgeRecord is a cycle of base 2 and surge 1 begun at the watermark kube-c-p-ad, its resize sent at sent.
func surgeRecord(sent time.Time) infrav1.SurgeCycleStatus {
	return infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-c-p-ad",
		ResizeRequestTime: metav1.NewTime(sent)}
}

// TestFollowSurgeCycle is the decision table of a cycle in phase Surging.
func TestFollowSurgeCycle(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	old := surgePool(2, zones...)
	newWorkers := func(state string) []kubernetesservice.Worker {
		return append(slices.Clone(old), poolWorker("kube-c-p-ba", "us-south-1", state, "normal"),
			poolWorker("kube-c-p-bb", "us-south-2", state, "normal"))
	}
	grownPool, basePool := ibmPool("workers", 3, zones...), ibmPool("workers", 2, zones...)
	rebalanceOff := ibmPool("workers", 3, zones...)
	rebalanceOff.Zones[1].AutobalanceEnabled = false
	oneZone := append(slices.Clone(old), poolWorker("kube-c-p-ba", "us-south-1", WorkerStateDeployed, "normal"))
	sent := poolTestNow.Add(-time.Minute)
	// us-south-1 holds its new worker kube-c-p-ba, but kube-c-p-ac, a worker it had before the cycle, is gone (a removal
	// by name): 2 of the grown 3. depletedOff has IBM's auto-rebalance off there, as IBM leaves it after such a removal.
	depleted := withState(newWorkers(WorkerStateDeployed), WorkerStateDeleted, "kube-c-p-ac")
	depletedOff := ibmPool("workers", 3, zones...)
	depletedOff.Zones[0].AutobalanceEnabled = false
	// us-south-1 holds every worker it had before the cycle, but its new worker kube-c-p-ba went again (a give-back or an
	// extra round that IBM took only there), deleted or still being removed.
	ownGone := func(state string) []kubernetesservice.Worker {
		return withState(newWorkers(WorkerStateDeployed), state, "kube-c-p-ba")
	}
	testCases := []struct {
		name    string
		workers []kubernetesservice.Worker
		pool    kubernetesservice.WorkerPool
		sent    time.Time
		modify  func(o *SurgeCycleObservation)
		check   func(g Gomega, step SurgeCycleStep)
	}{
		{name: "the growth not listed yet: wait naming the short zones", workers: old, pool: basePool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("waiting for IBM to list the new workers in zones us-south-1 (2 of 3 " +
					"workers), us-south-2 (2 of 3 workers)"))
				g.Expect(s.SendResize).To(BeZero())
				g.Expect(s.GiveBack || s.Ready || s.Settle || s.Drop).To(BeFalse())
			}},
		{name: "taken, one zone without its new worker: wait naming the zone and the deadline", workers: oneZone, pool: grownPool,
			sent: poolTestNow.Add(-SurgeReadyDeadline + time.Second),
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Ready || s.GiveBack).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("in zone us-south-2 (2 of 3 workers); the cycle gives its new workers " +
					"back at 2026-11-16T12:00:01Z"))
			}},
		{name: "a zone without its new worker and auto-rebalance off there: AutoRebalanceDisabled", workers: oneZone,
			pool: rebalanceOff, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonAutoRebalanceDisabled))
				g.Expect(s.Message).To(HavePrefix("IBM's auto-rebalance is off in zone us-south-2 of pool workers"))
			}},
		{name: "a zone without its new worker at the deadline gives back, naming the zone", workers: oneZone, pool: grownPool,
			sent: poolTestNow.Add(-SurgeReadyDeadline),
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
				g.Expect(s.ShortZones).To(Equal([]string{"us-south-2"}))
				g.Expect(s.Stuck).To(BeEmpty(), "the worker IBM listed is available")
			}},
		{name: "a zone that lost a worker it had, auto-rebalance off: depleted, gives back at once without a hold",
			workers: depleted, pool: depletedOff, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue(), "IBM adds no worker there until the next resize: no wait ends it")
				g.Expect(s.GiveBackHold).To(BeEmpty(), "no SurgeWorkerStuck: IBM gave the zone its new worker")
				g.Expect(s.ShortZones).To(BeEmpty())
				g.Expect(s.Stuck).To(BeEmpty())
				g.Expect(s.Reason).To(BeEmpty(), "no AutoRebalanceDisabled asking a person to rebalance the pool")
			}},
		{name: "a zone that lost a worker it had, auto-rebalance on: wait, IBM may still refill it",
			workers: depleted, pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack || s.Ready || s.Settle).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("waiting for IBM to list the new workers in zone us-south-1 (2 of 3 workers)"))
			}},
		{name: "a zone that lost a worker it had, auto-rebalance on, at the deadline: gives back as SurgeWorkerStuck",
			workers: depleted, pool: grownPool, sent: poolTestNow.Add(-SurgeReadyDeadline),
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
				g.Expect(s.ShortZones).To(Equal([]string{"us-south-1"}))
			}},
		{name: "a zone whose new worker IBM lists deleted, auto-rebalance off: depleted, gives back at once without a hold",
			workers: ownGone(WorkerStateDeleted), pool: depletedOff, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(BeEmpty())
				g.Expect(s.ShortZones).To(BeEmpty())
				g.Expect(s.Reason).To(BeEmpty(), "no AutoRebalanceDisabled asking a person to rebalance the pool")
				g.Expect(s.SurgeWorkers).To(Equal([]string{"kube-c-p-bb"}), "only the live new worker is given back")
			}},
		{name: "a zone whose new worker IBM is still removing, auto-rebalance off: depleted, gives back at once",
			workers: ownGone(WorkerStateDeleting), pool: depletedOff, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(BeEmpty())
				g.Expect(s.SurgeWorkers).To(Equal([]string{"kube-c-p-bb"}))
			}},
		{name: "a zone whose new worker IBM lists deleted, auto-rebalance on: wait, IBM may still add a worker",
			workers: ownGone(WorkerStateDeleted), pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("in zone us-south-1 (2 of 3 workers)"))
			}},
		{name: "trigger gone while IBM shows the growth but lists no new worker: wait, no give-back", workers: old, pool: grownPool,
			sent: sent, modify: func(o *SurgeCycleObservation) { o.TriggerActive = false },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack || s.Drop || s.Settle).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
			}},
		{name: "trigger gone and a zone still short at the deadline: gives back", workers: oneZone, pool: grownPool,
			sent: poolTestNow.Add(-SurgeReadyDeadline), modify: func(o *SurgeCycleObservation) { o.TriggerActive = false },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.ShortZones).To(Equal([]string{"us-south-2"}))
			}},
		{name: "a failed new worker while another zone is not listed yet: wait", workers: append(slices.Clone(old),
			poolWorker("kube-c-p-ba", "us-south-1", "provision_failed", "normal")), pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.GiveBack).To(BeFalse()) }},
		{name: "the growth not shown after the settle delay: sent again with the same size", workers: old, pool: basePool,
			sent:  poolTestNow.Add(-DisruptionSettleDelay),
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.SendResize).To(Equal(int64(3))) }},
		{name: "taken, new workers provisioning: wait naming them", workers: newWorkers("provisioning"), pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Ready).To(BeFalse())
				g.Expect(s.Waiting).To(Equal([]string{"kube-c-p-ba", "kube-c-p-bb"}))
				g.Expect(s.SendResize).To(BeZero(), "never resent while IBM shows it")
			}},
		{name: "taken, new workers available: ready", workers: newWorkers(WorkerStateDeployed), pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Ready).To(BeTrue())
				g.Expect(s.SurgeWorkers).To(Equal([]string{"kube-c-p-ba", "kube-c-p-bb"}))
			}},
		{name: "a failed new worker gives back", workers: newWorkers("provision_failed"), pool: grownPool, sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerFailed))
				g.Expect(s.Failed).To(Equal([]string{"kube-c-p-ba", "kube-c-p-bb"}))
			}},
		{name: "a stuck new worker one second before the deadline: wait", workers: newWorkers("provision_pending"), pool: grownPool,
			sent:  poolTestNow.Add(-SurgeReadyDeadline + time.Second),
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.GiveBack).To(BeFalse()) }},
		{name: "a stuck new worker at the deadline gives back", workers: newWorkers("provision_pending"), pool: grownPool,
			sent: poolTestNow.Add(-SurgeReadyDeadline),
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
				g.Expect(s.Stuck).To(Equal([]string{"kube-c-p-ba", "kube-c-p-bb"}))
			}},
		{name: "trigger gone before IBM took the growth: wait out the settle delay", workers: old, pool: basePool, sent: sent,
			modify: func(o *SurgeCycleObservation) { o.TriggerActive = false },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
			}},
		{name: "trigger gone and IBM never took the growth: drop", workers: old, pool: basePool, sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) { o.TriggerActive = false },
			check:  func(g Gomega, s SurgeCycleStep) { g.Expect(s.Drop).To(BeTrue()) }},
		{name: "maxSurge 0 after IBM took the growth gives back", workers: newWorkers(WorkerStateDeployed), pool: grownPool, sent: sent,
			modify: func(o *SurgeCycleObservation) { o.Surges = false },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(BeEmpty())
			}},
		{name: "a refused resend that IBM never applied: drop", workers: old, pool: basePool, sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) { o.LastResizeRefused = true },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop).To(BeTrue())
				g.Expect(s.Unanswered).To(BeFalse(), "the refusal recorded its hold already")
			}},
		{name: "a refused resend within the settle delay: SurgeRefused names IBM's answer and the time of the drop",
			workers: old, pool: basePool, sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.LastResizeRefused, o.RefusedAnswer = true, "IBM refused to grow the pool to 3 workers per zone (HTTP 400, code E3d61: quota)"
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop || s.SendResize > 0).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurgeRefused))
				g.Expect(s.Message).To(HavePrefix("IBM refused to grow the pool to 3 workers per zone (HTTP 400, code E3d61: quota), " +
					"a request sent again"))
				g.Expect(s.Message).To(ContainSubstring("waits until 2026-11-16T12:02:00Z"))
			}},
		{name: "a lost answer within the settle delay: the wait carries IBM's answer and the next request", workers: old,
			pool: basePool, sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError, o.Record.ResizeRequests = "HTTP 500, code E0000: Internal error", 1
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop || s.SendResize > 0).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("IBM did not say whether it took the resize to 3 workers per zone (HTTP 500, " +
					"code E0000: Internal error); CAPIBM sends the same size again at 2026-11-16T12:02:00Z unless IBM's pool shows it " +
					"by then, at most 2 more times"))
			}},
		{name: "a lost answer with IBM's pool at the grown size: no note, the growth is followed",
			workers: newWorkers("provisioning"), pool: grownPool, sent: sent,
			modify: func(o *SurgeCycleObservation) { o.Record.LastResizeError = "HTTP 500, code E0000: Internal error" },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Waiting).To(Equal([]string{"kube-c-p-ba", "kube-c-p-bb"}))
				g.Expect(s.Message).NotTo(ContainSubstring("did not say"))
			}},
		{name: "a lost answer under a 429's Retry-After: no request before it", workers: old, pool: basePool,
			sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError = "HTTP 429, code E429: Too many requests"
				o.Record.RateLimitRetryTime = metav1.NewTime(poolTestNow.Add(time.Second))
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.SendResize).To(BeZero(), "IBM's Retry-After holds the request")
				g.Expect(s.Message).To(ContainSubstring("CAPIBM sends the same size again at 2026-11-16T12:00:01Z"))
			}},
		{name: "a lost answer at a 429's Retry-After: sent again", workers: old, pool: basePool,
			sent: poolTestNow.Add(-10 * time.Minute),
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError = "HTTP 429, code E429: Too many requests"
				o.Record.RateLimitRetryTime = metav1.NewTime(poolTestNow)
			},
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.SendResize).To(Equal(int64(3))) }},
		{name: "a MachinePool growth under a 429's Retry-After waits for it before the fold", workers: old, pool: basePool,
			sent: poolTestNow.Add(-time.Minute),
			modify: func(o *SurgeCycleObservation) {
				o.Desired = 3
				o.Record.RateLimitRetryTime = metav1.NewTime(poolTestNow.Add(5 * time.Minute))
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.NewBase).To(BeZero())
				g.Expect(s.SendResize).To(BeZero())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(Equal("the MachinePool asks for 3 workers per zone; CAPIBM folds them into the rolling " +
					"update cycle of pool workers at 2026-11-16T12:05:00Z, when IBM's rate limit (HTTP 429) on the cycle's latest " +
					"resize request ends"))
			}},
		{name: "two growths sent again, the third lost: sent again once more", workers: old, pool: basePool,
			sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError, o.Record.ResizeRequests = "HTTP 500, code E0000: Internal error", SurgeResizeResends-1
			},
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.SendResize).To(Equal(int64(3))) }},
		{name: "SurgeResizeResends growths sent again and IBM shows none: drop and hold (Unanswered)", workers: old, pool: basePool,
			sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError, o.Record.ResizeRequests = "HTTP 500, code E0000: Internal error", SurgeResizeResends
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop).To(BeTrue())
				g.Expect(s.Unanswered).To(BeTrue())
				g.Expect(s.SendResize).To(BeZero(), "no fifth request")
			}},
		{name: "SurgeResizeResends growths sent again, within the settle delay: wait naming IBM's answer and the drop",
			workers: old, pool: basePool, sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError, o.Record.ResizeRequests = "HTTP 409, code E4c2a: pending", SurgeResizeResends
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop || s.Unanswered).To(BeFalse())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(Equal("IBM's pool did not show the resize to 3 workers per zone after 4 requests (the " +
					"latest answer: HTTP 409, code E4c2a: pending); CAPIBM sends it no more and waits until 2026-11-16T12:02:00Z to " +
					"see whether IBM took one, and if not, ends the cycle and holds the surge path (SurgeRefused)"))
			}},
		{name: "SurgeResizeResends growths sent again and the cycle no longer wanted: drop without a hold", workers: old,
			pool: basePool, sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.ResizeRequests, o.TriggerActive = SurgeResizeResends, false
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop).To(BeTrue())
				g.Expect(s.Unanswered).To(BeFalse(), "a cancelled rollout is no refusal")
			}},
		{name: "SurgeResizeResends growths sent again, IBM lists a new worker: no drop, no request, the growth is followed",
			workers: append(slices.Clone(old), poolWorker("kube-c-p-ba", "us-south-1", "provisioning", "normal")),
			pool:    basePool, sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.LastResizeError, o.Record.ResizeRequests = "HTTP 500, code E0000: Internal error", SurgeResizeResends
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop || s.Unanswered || s.GiveBack).To(BeFalse())
				g.Expect(s.SendResize).To(BeZero())
				g.Expect(s.Message).To(ContainSubstring("CAPIBM sent that size 4 times and sends it no more"))
			}},
		{name: "SurgeResizeResends growths sent again, a new worker listed and the deadline passed: gives back",
			workers: append(slices.Clone(old), poolWorker("kube-c-p-ba", "us-south-1", WorkerStateDeployed, "normal")),
			pool:    basePool, sent: poolTestNow.Add(-SurgeReadyDeadline),
			modify: func(o *SurgeCycleObservation) { o.Record.ResizeRequests = SurgeResizeResends },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue(), "bounded: the deadline no longer moves with each request")
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
			}},
		{name: "the MachinePool grew: the growth is folded in", workers: newWorkers("provisioning"), pool: grownPool, sent: sent,
			modify: func(o *SurgeCycleObservation) { o.Desired = 3 },
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.NewBase).To(Equal(int64(3)))
				g.Expect(s.SendResize).To(Equal(int64(4)))
			}},
		{name: "the MachinePool shrank after IBM took the growth: the cycle goes on", workers: newWorkers(WorkerStateDeployed),
			pool: grownPool, sent: sent, modify: func(o *SurgeCycleObservation) { o.Desired = 1 },
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.Ready).To(BeTrue()) }},
		{name: "a failing guard after IBM took the growth: the cycle goes on", workers: newWorkers(WorkerStateDeployed),
			pool: grownPool, sent: sent, modify: func(o *SurgeCycleObservation) { o.GuardBlocked = true },
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.Ready).To(BeTrue()) }},
		{name: "IBM's pool asks for more than the grown size: hold", workers: newWorkers(WorkerStateDeployed),
			pool: ibmPool("workers", 5, zones...), sent: sent,
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Hold).To(BeTrue())
				g.Expect(s.Reason).To(Equal(ReasonWaitingForPoolSize))
			}},
		{name: "the zones at the base with the cycle's workers gone after the delay: settle",
			workers: withState(withState(newWorkers(WorkerStateDeployed), WorkerStateDeleted, "kube-c-p-aa", "kube-c-p-ab"),
				WorkerStateDeployed), pool: grownPool, sent: poolTestNow.Add(-DisruptionSettleDelay),
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.Settle).To(BeTrue()) }},
		{name: "no zone above the base but a zone without a new worker listed: wait naming it, no settle",
			workers: withState(slices.Clone(oneZone), WorkerStateDeleted, "kube-c-p-aa"), pool: grownPool,
			sent: poolTestNow.Add(-DisruptionSettleDelay),
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Settle || s.GiveBack || s.Ready).To(BeFalse())
				g.Expect(s.SendResize).To(BeZero())
				g.Expect(s.Reason).To(Equal(ReasonSurging))
				g.Expect(s.Message).To(ContainSubstring("IBM lists no new worker of the cycle in zone us-south-2 yet"))
			}},
		{name: "no zone above the base and a zone without a new worker at the deadline: settle",
			workers: withState(slices.Clone(oneZone), WorkerStateDeleted, "kube-c-p-aa"), pool: grownPool,
			sent:  poolTestNow.Add(-SurgeReadyDeadline),
			check: func(g Gomega, s SurgeCycleStep) { g.Expect(s.Settle).To(BeTrue()) }},
		{name: "the MachinePool grew near the pool limit: folded with the surge lowered to fit", workers: newWorkers("provisioning"),
			pool: grownPool, sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.Record.BaseSizePerZone, o.Record.SurgePerZone, o.Desired = 240, 2, 249
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.NewBase).To(Equal(int64(249)))
				g.Expect(s.NewSurge).To(Equal(int64(1)))
				g.Expect(s.SendResize).To(Equal(int64(250)))
				g.Expect(s.SendResize*2).To(BeNumerically("<=", MaxPoolWorkers), "spec.providerIDList can list them")
			}},
		{name: "the MachinePool grew to the pool limit before IBM took the growth: drop", workers: surgePool(240, zones...),
			pool: ibmPool("workers", 240, zones...), sent: poolTestNow.Add(-DisruptionSettleDelay),
			modify: func(o *SurgeCycleObservation) {
				o.Record.BaseSizePerZone, o.Record.NewestWorkerBefore, o.Desired = 240, surgeID(479), 250
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.Drop).To(BeTrue())
				g.Expect(s.SendResize).To(BeZero(), "never a resize past the limit")
			}},
		{name: "the MachinePool grew to the pool limit after IBM took the growth: give back", pool: ibmPool("workers", 241, zones...),
			workers: append(surgePool(240, zones...), poolWorker(surgeID(480), "us-south-1", WorkerStateDeployed, "normal"),
				poolWorker(surgeID(481), "us-south-2", WorkerStateDeployed, "normal")),
			sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.Record.BaseSizePerZone, o.Record.NewestWorkerBefore, o.Desired = 240, surgeID(479), 250
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(BeEmpty())
				g.Expect(s.Reason).To(Equal(ReasonSurgeExceedsPoolLimit))
				g.Expect(s.SendResize).To(BeZero())
			}},
		{name: "a new worker on an older fix pack: not applied", workers: newWorkers(WorkerStateDeployed), pool: grownPool, sent: sent,
			modify: func(o *SurgeCycleObservation) {
				o.NotApplied = func(w kubernetesservice.Worker) bool { return w.ID == "kube-c-p-bb" }
			},
			check: func(g Gomega, s SurgeCycleStep) {
				g.Expect(s.GiveBack).To(BeTrue())
				g.Expect(s.GiveBackHold).To(Equal(infrav1.PoolSurgeHoldSurgeNotApplied))
				g.Expect(s.NotApplied).To(Equal([]string{"kube-c-p-bb"}))
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			o := SurgeCycleObservation{Workers: tc.workers, Pool: &tc.pool, Zones: zones, Record: surgeRecord(tc.sent),
				Desired: 2, TriggerActive: true, Surges: true, ReadySince: readyAll(tc.workers), Now: poolTestNow}
			if tc.modify != nil {
				tc.modify(&o)
			}
			step, err := FollowSurgeCycle(o)
			g.Expect(err).NotTo(HaveOccurred())
			tc.check(g, step)
		})
	}
	t.Run("rejects a record without a base", func(t *testing.T) {
		_, err := FollowSurgeCycle(SurgeCycleObservation{Pool: &basePool, Zones: zones, Now: poolTestNow})
		NewWithT(t).Expect(err).To(MatchError(ContainSubstring("a cycle records a base")))
	})
}

// TestFollowSurgeCycleNeverSettlesEarly is the no-early-settle property over generated listings: never Settle while a
// zone holds more than the base, nor before DisruptionSettleDelay after the latest resize; and never a resize request
// for more than the grown size.
func TestFollowSurgeCycleNeverSettlesEarly(t *testing.T) {
	zones := []string{"z1", "z2"}
	states := []string{WorkerStateDeployed, WorkerStateDeleting, WorkerStateDeleted, "provisioning", "provision_failed"}
	rng := rand.New(rand.NewPCG(28, 12)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 2000 {
		count := 2 + rng.IntN(6)
		workers := make([]kubernetesservice.Worker, 0, count)
		for i := range count {
			workers = append(workers, kubernetesservice.Worker{ID: surgeID(i), PoolID: poolTestPoolID, Zone: zones[rng.IntN(2)],
				ActualState: states[rng.IntN(len(states))], HealthState: "normal"})
		}
		pool := ibmPool("p", int64(1+rng.IntN(3)), zones...)
		sent := poolTestNow.Add(-time.Duration(rng.IntN(10)) * time.Minute)
		rec := infrav1.SurgeCycleStatus{BaseSizePerZone: 1, SurgePerZone: 1, NewestWorkerBefore: surgeID(1),
			ResizeRequestTime: metav1.NewTime(sent)}
		step, err := FollowSurgeCycle(SurgeCycleObservation{Workers: workers, Pool: &pool, Zones: zones, Record: rec, Desired: 1,
			TriggerActive: rng.IntN(2) == 0, Surges: true, ReadySince: readyAll(workers), Now: poolTestNow})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(step.SendResize).To(BeNumerically("<=", 2), "never more than base + surge")
		if step.Settle {
			g.Expect(poolTestNow.Sub(sent)).To(BeNumerically(">=", DisruptionSettleDelay))
			for z, n := range poolLiveByZone(workers, poolTestPoolID, zones) {
				g.Expect(n).To(BeNumerically("<=", 1), "zone %s", z)
			}
		}
	}
}

// TestFollowSurgeCycleNeverGivesBackBlind is the no-blind-give-back property over generated listings: a give-back (and
// the resize back that ends it) never starts while a zone holds fewer than base + surge live workers before
// SurgeReadyDeadline, because IBM may still create a worker there that it does not list yet; and a cycle that waits
// past the deadline for a short zone always gives back, so it never waits without end.
func TestFollowSurgeCycleNeverGivesBackBlind(t *testing.T) {
	zones := []string{"z1", "z2"}
	states := []string{WorkerStateDeployed, WorkerStateDeleting, WorkerStateDeleted, "provisioning", "provision_failed"}
	rng := rand.New(rand.NewPCG(28, 13)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 2000 {
		// Two old workers per zone (base 2), then 0 to 4 workers of the cycle in random zones and states.
		workers := surgePool(2, zones...)
		for i := range rng.IntN(5) {
			workers = append(workers, kubernetesservice.Worker{ID: surgeID(10 + i), PoolID: poolTestPoolID,
				Zone: zones[rng.IntN(2)], ActualState: states[rng.IntN(len(states))], HealthState: "normal"})
		}
		pool := ibmPool("p", 3, zones...)
		sent := poolTestNow.Add(-time.Duration(rng.IntN(90)) * time.Minute)
		rec := infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: surgeID(3),
			ResizeRequestTime: metav1.NewTime(sent)}
		step, err := FollowSurgeCycle(SurgeCycleObservation{Workers: workers, Pool: &pool, Zones: zones, Record: rec, Desired: 2,
			TriggerActive: rng.IntN(2) == 0, Surges: rng.IntN(4) > 0, ReadySince: readyAll(workers), Now: poolTestNow})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		live := poolLiveByZone(workers, poolTestPoolID, zones)
		short := live["z1"] < 3 || live["z2"] < 3
		expired := poolTestNow.Sub(sent) >= SurgeReadyDeadline
		if step.GiveBack && short {
			g.Expect(expired).To(BeTrue(), "a give-back with a short zone before the deadline: %+v", live)
		}
		if expired && short && !step.Settle {
			g.Expect(step.GiveBack).To(BeTrue(), "a short zone past the deadline gives back: %+v", live)
		}
		ownIn := map[string]bool{}
		for _, w := range workers {
			if surgeWorkerOfCycle(w.ID, rec.NewestWorkerBefore) {
				ownIn[w.Zone] = true
			}
		}
		if step.Settle && !expired {
			g.Expect(ownIn["z1"] && ownIn["z2"]).To(BeTrue(),
				"a settle (the resize back) before the deadline needs a worker of the cycle listed in every zone: %+v", workers)
		}
	}
}

// TestFollowSurgeCycleBoundsResends is the resend bound over generated listings and records: a cycle never sends its
// growth size again once it has done so SurgeResizeResends times (only a folded growth of the MachinePool asks for a
// new size), and it ends as Unanswered only while it is still wanted, no refusal is recorded, DisruptionSettleDelay has
// passed since the last request, and IBM shows no sign of the growth; so a growth IBM never shows ends the cycle within
// (1 + SurgeResizeResends) DisruptionSettleDelays instead of holding the Cluster's disruption token without end.
func TestFollowSurgeCycleBoundsResends(t *testing.T) {
	zones := []string{"z1", "z2"}
	states := []string{WorkerStateDeployed, WorkerStateDeleting, WorkerStateDeleted, "provisioning", "provision_failed"}
	rng := rand.New(rand.NewPCG(28, 14)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 3000 {
		workers := surgePool(2, zones...)
		for i := range rng.IntN(3) {
			workers = append(workers, kubernetesservice.Worker{ID: surgeID(10 + i), PoolID: poolTestPoolID,
				Zone: zones[rng.IntN(2)], ActualState: states[rng.IntN(len(states))], HealthState: "normal"})
		}
		pool := ibmPool("p", int64(1+rng.IntN(3)), zones...)
		sent := poolTestNow.Add(-time.Duration(rng.IntN(8)) * time.Minute)
		rec := infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: surgeID(3),
			ResizeRequestTime: metav1.NewTime(sent), ResizeRequests: rng.Int32N(SurgeResizeResends + 2)}
		if rng.IntN(2) == 0 {
			rec.LastResizeError = "HTTP 500, code E0000: Internal error"
		}
		o := SurgeCycleObservation{Workers: workers, Pool: &pool, Zones: zones, Record: rec, Desired: int64(1 + rng.IntN(3)),
			TriggerActive: rng.IntN(3) > 0, Surges: rng.IntN(4) > 0, LastResizeRefused: rng.IntN(4) == 0,
			ReadySince: readyAll(workers), Now: poolTestNow}
		step, err := FollowSurgeCycle(o)
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		if rec.ResizeRequests >= SurgeResizeResends && step.NewBase == 0 {
			g.Expect(step.SendResize).To(BeZero(), "no request after SurgeResizeResends resends: %+v", rec)
		}
		if step.Unanswered {
			live := poolLiveByZone(workers, poolTestPoolID, zones)
			g.Expect(step.Drop).To(BeTrue())
			g.Expect(rec.ResizeRequests).To(BeNumerically(">=", SurgeResizeResends))
			g.Expect(o.LastResizeRefused).To(BeFalse())
			g.Expect(o.TriggerActive && o.Surges && o.Desired >= 2).To(BeTrue(), "only a cycle still wanted is held")
			g.Expect(poolTestNow.Sub(sent)).To(BeNumerically(">=", DisruptionSettleDelay))
			g.Expect(pool.SizePerZone).To(BeNumerically("<=", 2))
			g.Expect(live["z1"] <= 2 && live["z2"] <= 2).To(BeTrue())
			for _, w := range workers {
				g.Expect(surgeWorkerOfCycle(w.ID, rec.NewestWorkerBefore)).To(BeFalse(), "IBM lists a worker of the cycle")
			}
		}
	}
}

// TestGrowthResendTime checks when a cycle sends its growth again while IBM's pool does not show it: DisruptionSettleDelay
// after the latest request, or the end of a 429's Retry-After when that is later.
func TestGrowthResendTime(t *testing.T) {
	sent := metav1.NewTime(poolTestNow)
	for _, tc := range []struct {
		name    string
		limited time.Duration
		want    time.Time
	}{
		{name: "no rate limit: the settle delay", want: poolTestNow.Add(DisruptionSettleDelay)},
		{name: "a Retry-After shorter than the settle delay", limited: time.Minute, want: poolTestNow.Add(DisruptionSettleDelay)},
		{name: "a Retry-After longer than the settle delay", limited: 10 * time.Minute, want: poolTestNow.Add(10 * time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := infrav1.SurgeCycleStatus{ResizeRequestTime: sent}
			if tc.limited > 0 {
				rec.RateLimitRetryTime = metav1.NewTime(poolTestNow.Add(tc.limited))
			}
			NewWithT(t).Expect(GrowthResendTime(rec)).To(Equal(tc.want))
		})
	}
}

// TestRateLimitRetryTime checks status.disruption.surge.rateLimitRetryTime after a resize's answer: a 429 holds the next
// request for IBM's Retry-After, at least kubernetesservice.MinRateLimitBackoff; any other answer holds nothing.
func TestRateLimitRetryTime(t *testing.T) {
	limited := func(after time.Duration) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusTooManyRequests,
			RetryAfter: after}
	}
	for _, tc := range []struct {
		name string
		err  error
		want metav1.Time
	}{
		{name: "answered", want: metav1.Time{}},
		{name: "a 429 with a Retry-After", err: limited(10 * time.Minute), want: metav1.NewTime(poolTestNow.Add(10 * time.Minute))},
		{name: "a 429 without one: the shortest backoff", err: limited(0),
			want: metav1.NewTime(poolTestNow.Add(kubernetesservice.MinRateLimitBackoff))},
		{name: "a 500", err: &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
			StatusCode: http.StatusInternalServerError}, want: metav1.Time{}},
		{name: "no answer", err: context.DeadlineExceeded, want: metav1.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(rateLimitRetryTime(tc.err, poolTestNow)).To(Equal(tc.want))
		})
	}
}

// TestUnansweredGrowthTexts checks the texts that carry IBM's lost answer to a growth: the hold's cause after the last
// request (UnansweredGrowthCause) and the note of the waits between requests (UnansweredGrowthNote), with the count
// of requests left and the time of the next, or none once the requests are spent.
func TestUnansweredGrowthTexts(t *testing.T) {
	rec := func(requests int32, answer string) infrav1.SurgeCycleStatus {
		return infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w", ResizeRequests: requests,
			ResizeRequestTime: metav1.NewTime(poolTestNow), LastResizeError: answer}
	}
	answer := "HTTP 500, code E0000: Internal error"
	testCases := []struct {
		name      string
		rec       infrav1.SurgeCycleStatus
		wantCause string
		wantNote  string
	}{
		{name: "answered: no note", rec: rec(1, ""),
			wantCause: "IBM's pool did not show the resize to 3 workers per zone after 2 requests (IBM accepted the latest)"},
		{name: "the first request lost: three more at most", rec: rec(0, answer),
			wantCause: "IBM's pool did not show the resize to 3 workers per zone after 1 request (the latest answer: " + answer + ")",
			wantNote: "IBM did not say whether it took the resize to 3 workers per zone (" + answer + "); CAPIBM sends the same " +
				"size again at 2026-11-16T12:03:00Z unless IBM's pool shows it by then, at most 3 more times, and then holds " +
				"the surge path (SurgeRefused)"},
		{name: "two sent again: one more", rec: rec(2, answer),
			wantCause: "IBM's pool did not show the resize to 3 workers per zone after 3 requests (the latest answer: " + answer + ")",
			wantNote: "IBM did not say whether it took the resize to 3 workers per zone (" + answer + "); CAPIBM sends the same " +
				"size again at 2026-11-16T12:03:00Z unless IBM's pool shows it by then, at most 1 more time, and then holds the " +
				"surge path (SurgeRefused)"},
		{name: "spent: no more requests", rec: rec(SurgeResizeResends, answer),
			wantCause: "IBM's pool did not show the resize to 3 workers per zone after 4 requests (the latest answer: " + answer + ")",
			wantNote:  "IBM did not say whether it took the resize to 3 workers per zone (" + answer + "); CAPIBM sent that size 4 times and sends it no more"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(UnansweredGrowthCause(tc.rec)).To(Equal(tc.wantCause))
			g.Expect(UnansweredGrowthNote(tc.rec)).To(Equal(tc.wantNote))
		})
	}
}

// TestSurgeWorkerNotApplied checks that a surge worker is judged by versions and operating systems, never by "due":
// an older fix pack than the newest IBM lists, a minor behind, a patch IBM offers or another operating system than the
// pool's are not what a replacement with update=true gives; a newer fix pack is the update.
func TestSurgeWorkerNotApplied(t *testing.T) {
	minor := ibmversion.Minor{Major: 1, Minor: 36}
	in := SurgeNotAppliedInput{ControlPlaneMinor: minor, PoolOperatingSystem: "UBUNTU_24_64", TargetWorkerVersion: "1.36.5_1545",
		Now: poolTestNow}
	worker := func(actual, target, os string) kubernetesservice.Worker {
		w := poolWorker("kube-c-p-ba", "us-south-1", WorkerStateDeployed, "normal")
		w.KubeVersionActual, w.KubeVersionTarget, w.ActualOperatingSystem = actual, target, os
		return w
	}
	g := NewWithT(t)
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1545", "1.36.5_1545", "UBUNTU_24_64"), in)).To(BeFalse(), "the newest fix pack")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1550", "1.36.5_1550", "UBUNTU_24_64"), in)).To(BeFalse(), "a newer fix pack is the update")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1540", "1.36.5_1540", "UBUNTU_24_64"), in)).To(BeTrue(), "older than the target")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1540", "1.36.5_1545", "UBUNTU_24_64"), in)).To(BeTrue(), "IBM offers it a patch")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1545", "1.36.5_1550", "UBUNTU_24_64"), in)).To(BeFalse(),
		"IBM offers a fix pack it published after the cycle began: the growth gave what it was asked for")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1545", "1.36.5_1550", "UBUNTU_24_64"), SurgeNotAppliedInput{ControlPlaneMinor: minor,
		Now: poolTestNow})).To(BeTrue(), "without a known target IBM's offer of a fix pack counts")
	g.Expect(SurgeWorkerNotApplied(worker("1.35.9_1530", "1.35.9_1530", "UBUNTU_24_64"), in)).To(BeTrue(), "a minor behind")
	g.Expect(SurgeWorkerNotApplied(worker("1.36.5_1545", "1.36.5_1545", "UBUNTU_20_64"), in)).To(BeTrue(), "another operating system")
}

// TestParseSurgeAnnotation covers the annotation's round trip and its validation: a value without resizeRequestTime or
// without sizePerZoneBefore (written before the field existed) is read on the safe side, and a sizePerZoneBefore below
// 1 or above the base (which a cycle only ever raises) is refused.
func TestParseSurgeAnnotation(t *testing.T) {
	g := NewWithT(t)
	rec := surgeRecord(poolTestNow.Truncate(time.Second))
	rec.BaseSizePerZone, rec.SizePerZoneBefore = 3, 2 // a growth of the MachinePool from 2 to 3 folded in
	encoded, err := encodeSurgeAnnotation(rec)
	g.Expect(err).NotTo(HaveOccurred())
	got, err := ParseSurgeAnnotation(encoded, poolTestNow.Add(time.Hour))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got.BaseSizePerZone).To(Equal(rec.BaseSizePerZone))
	g.Expect(got.SizePerZoneBefore).To(Equal(int32(2)))
	g.Expect(got.SurgePerZone).To(Equal(rec.SurgePerZone))
	g.Expect(got.NewestWorkerBefore).To(Equal(rec.NewestWorkerBefore))
	g.Expect(got.ResizeRequestTime.Time).To(BeTemporally("==", rec.ResizeRequestTime.Time))

	legacy, err := ParseSurgeAnnotation(`{"baseSizePerZone":1,"surgePerZone":1,"newestWorkerBefore":"w"}`, poolTestNow)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(legacy.ResizeRequestTime.Time).To(Equal(poolTestNow), "no request time reads as now, the safe side")
	g.Expect(legacy.SizePerZoneBefore).To(BeZero(), "no size before the cycle: the cycle reads its base instead")
	withoutSize := rec
	withoutSize.SizePerZoneBefore = 0
	encoded, err = encodeSurgeAnnotation(withoutSize)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(encoded).NotTo(ContainSubstring("sizePerZoneBefore"), "a record without the size writes none, never a 0")

	for _, bad := range []string{`{`, `{"baseSizePerZone":0,"surgePerZone":1,"newestWorkerBefore":"w"}`,
		`{"baseSizePerZone":1,"surgePerZone":1,"newestWorkerBefore":""}`, `{"baseSizePerZone":1,"surgePerZone":1,"newestWorkerBefore":"w","x":1}`,
		`{"baseSizePerZone":1,"surgePerZone":1,"newestWorkerBefore":"w","resizeRequestTime":"yesterday"}`,
		`{"baseSizePerZone":2,"sizePerZoneBefore":0,"surgePerZone":1,"newestWorkerBefore":"w"}`,
		`{"baseSizePerZone":2,"sizePerZoneBefore":-1,"surgePerZone":1,"newestWorkerBefore":"w"}`,
		`{"baseSizePerZone":2,"sizePerZoneBefore":3,"surgePerZone":1,"newestWorkerBefore":"w"}`} {
		_, err := ParseSurgeAnnotation(bad, poolTestNow)
		g.Expect(err).To(MatchError(ContainSubstring(infrav1.SurgeCycleAnnotation)), bad)
	}
}

// TestPickReplacementBatch is the decision table of the in-place batch (maxSurge 0): the first due worker first, then
// one worker of each zone before a second of any zone, a zone whose next due worker is not ready first, then the zone
// with the most due workers left, then the zone with the first due worker; at most the limit; a limit of 1 is
// PickReplacement's pick.
func TestPickReplacementBatch(t *testing.T) {
	workers := surgePool(3, "z1", "z2", "z3") // aa ad ag in z1, ab ae ah in z2, ac af ai in z3
	allDue := surgeTestPicks(workers, surgeID(0), surgeID(3), surgeID(6), surgeID(1), surgeID(4), surgeID(7), surgeID(2),
		surgeID(5), surgeID(8))
	ids := func(picks []ReplacementPick) []string {
		out := make([]string, 0, len(picks))
		for _, p := range picks {
			out = append(out, p.Worker.ID)
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		due   []ReplacementPick
		limit int64
		want  []string
	}{
		{name: "a limit of 1 takes the first due worker", due: allDue, limit: 1, want: []string{surgeID(0)}},
		{name: "a limit of 2 takes a worker of each of the first two zones", due: allDue, limit: 2,
			want: []string{surgeID(0), surgeID(1)}},
		{name: "a limit of 3 takes a worker of every zone", due: allDue, limit: 3,
			want: []string{surgeID(0), surgeID(1), surgeID(2)}},
		{name: "a limit of 4 takes a second worker of the first zone only then", due: allDue, limit: 4,
			want: []string{surgeID(0), surgeID(1), surgeID(2), surgeID(3)}},
		{name: "a limit above the due workers takes them all", due: allDue[:2], limit: 5,
			want: []string{surgeID(0), surgeID(3)}},
		{name: "among zones with as many due workers left, the one with the first due worker gives, not by name",
			due: surgeTestPicks(workers, surgeID(2), surgeID(0), surgeID(5)), limit: 2, want: []string{surgeID(2), surgeID(0)}},
		{name: "the zone with the most due workers left gives the next worker, before an earlier zone",
			due: surgeTestPicks(workers, surgeID(0), surgeID(1), surgeID(2), surgeID(5)), limit: 2,
			want: []string{surgeID(0), surgeID(2)}},
		{name: "the first worker is the first due one even when its zone has the fewest due workers left",
			due: surgeTestPicks(workers, surgeID(0), surgeID(1), surgeID(4), surgeID(7)), limit: 1, want: []string{surgeID(0)}},
		{name: "a zone whose next due worker is not ready gives before a zone with more due workers left",
			due: surgeTestPicks(withHealth(workers, "critical", surgeID(0), surgeID(1)), surgeID(0), surgeID(1), surgeID(2),
				surgeID(5), surgeID(8)), limit: 2, want: []string{surgeID(0), surgeID(1)}},
		{name: "a second round takes the zone with the most due workers left first",
			due: surgeTestPicks(workers, surgeID(0), surgeID(3), surgeID(1), surgeID(2), surgeID(5), surgeID(8)), limit: 4,
			want: []string{surgeID(0), surgeID(2), surgeID(1), surgeID(5)}},
		{name: "a single-zone pool takes two workers of its one zone", due: allDue[:3], limit: 2,
			want: []string{surgeID(0), surgeID(3)}},
		{name: "nothing due, no batch", due: nil, limit: 2, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			batch, err := PickReplacementBatch(tc.due, tc.limit)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(ids(batch)).To(Equal(tc.want))
		})
	}
	t.Run("a limit below 1 is an error that names maxUnavailable", func(t *testing.T) {
		_, err := PickReplacementBatch(allDue, 0)
		NewWithT(t).Expect(err).To(MatchError(ContainSubstring("maxUnavailable")))
	})
}

// TestPickReplacementBatchRollout is the decision table of whole in-place rollouts (replayInPlaceRollout: every batch
// picked from the due workers the previous batches left, its workers replaced in their zones): the zones of every batch.
// The first row is e2e StepRolloutInPlaceTwo's pool, which taking the zones only in the order of their first due worker
// took to the batches [z1, z2], [z1, z2], [z3, z3], the last one cordoning both workers of z3 at once.
func TestPickReplacementBatchRollout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		perZone int64
		zones   []string
		due     map[string]int
		limit   int64
		want    [][]string
	}{
		{name: "3 zones x 2 with maxUnavailable 2: every batch takes two zones", perZone: 2, zones: propertyZones(3),
			limit: 2, want: [][]string{{"z1", "z2"}, {"z1", "z3"}, {"z2", "z3"}}},
		{name: "3 zones x 2 with maxUnavailable 3: one worker of every zone per batch", perZone: 2, zones: propertyZones(3),
			limit: 3, want: [][]string{{"z1", "z2", "z3"}, {"z1", "z2", "z3"}}},
		{name: "3 zones x 2 with maxUnavailable 4: the first batch must take a zone twice, the second needs not",
			perZone: 2, zones: propertyZones(3), limit: 4, want: [][]string{{"z1", "z2", "z3", "z1"}, {"z2", "z3"}}},
		{name: "3 zones x 3 with maxUnavailable 2", perZone: 3, zones: propertyZones(3), limit: 2,
			want: [][]string{{"z1", "z2"}, {"z1", "z3"}, {"z1", "z2"}, {"z2", "z3"}, {"z3"}}},
		{name: "a zone with most of the due workers gives one to every batch", perZone: 3, zones: propertyZones(3),
			due: map[string]int{"z1": 1, "z2": 1, "z3": 3}, limit: 2, want: [][]string{{"z1", "z3"}, {"z2", "z3"}, {"z3"}}},
		{name: "two zones, one with 3 due workers: the last batch cannot be spread", perZone: 3, zones: propertyZones(2),
			due: map[string]int{"z1": 1, "z2": 3}, limit: 2, want: [][]string{{"z1", "z2"}, {"z2", "z2"}}},
		{name: "a single-zone pool takes two workers of its one zone", perZone: 3, zones: propertyZones(1), limit: 2,
			want: [][]string{{"z1", "z1"}, {"z1"}}},
		{name: "maxUnavailable 1 replaces one worker at a time in replacement order", perZone: 2, zones: propertyZones(2),
			limit: 1, want: [][]string{{"z1"}, {"z1"}, {"z2"}, {"z2"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workers := generatedPool(tc.perZone, tc.zones)
			left := maps.Clone(tc.due)
			for i, w := range workers {
				switch {
				case tc.due == nil:
					workers[i] = behind(w)
				case left[w.Zone] > 0:
					workers[i] = behind(w)
					left[w.Zone]--
				}
			}
			NewWithT(t).Expect(replayInPlaceRollout(t, workers, tc.perZone, len(tc.zones), tc.limit)).To(Equal(tc.want))
		})
	}
}

// TestNarrowReplaceBatch is the decision table of which victims an in-place batch in flight keeps: a victim is dropped
// only when it is no longer due and IBM did not take its replace (listed, no removal, no call yet or the call settled);
// when every victim would be dropped, nothing is.
func TestNarrowReplaceBatch(t *testing.T) {
	workers := surgePool(1, "z1", "z2", "z3") // aa z1, ab z2, ac z3
	a, b, c := surgeID(0), surgeID(1), surgeID(2)
	sentRecently, sentLongAgo := poolTestNow.Add(-time.Minute), poolTestNow.Add(-DisruptionSettleDelay)
	for _, tc := range []struct {
		name       string
		workers    []kubernetesservice.Worker
		due        []string
		sent       time.Time
		keep, drop []string
	}{
		{name: "every victim still due: all kept", workers: workers, due: []string{a, b}, keep: []string{a, b}},
		{name: "before the call a victim no longer due is dropped", workers: workers, due: []string{a}, keep: []string{a},
			drop: []string{b}},
		{name: "a victim IBM removes is kept although it is no longer due", due: []string{a},
			workers: withPending(workers, b), sent: sentRecently, keep: []string{a, b}},
		{name: "a victim IBM deleted is kept", due: []string{a}, workers: withState(workers, WorkerStateDeleted, b),
			sent: sentLongAgo, keep: []string{a, b}},
		{name: "a victim IBM no longer lists is kept", due: []string{a}, workers: workers[:1], sent: sentLongAgo,
			keep: []string{a, b}},
		{name: "a victim whose call is younger than the settle delay is kept", workers: workers, due: []string{a},
			sent: sentRecently, keep: []string{a, b}},
		{name: "a victim whose settled call IBM did not take is dropped", workers: workers, due: []string{a},
			sent: sentLongAgo, keep: []string{a}, drop: []string{b}},
		{name: "no victim due before the call: nothing is narrowed", workers: workers, keep: []string{a, b}},
		{name: "taken victims stay while the rest is dropped", due: nil, workers: withPending(workers, a), sent: sentLongAgo,
			keep: []string{a}, drop: []string{b, c}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			due := map[string]bool{}
			for _, id := range tc.due {
				due[id] = true
			}
			victims := []string{a, b}
			if tc.name == "taken victims stay while the rest is dropped" {
				victims = []string{c, a, b}
			}
			keep, drop := NarrowReplaceBatch(ReplaceBatchInput{Victims: victims, Workers: tc.workers, Due: due, Sent: tc.sent,
				Now: poolTestNow})
			g.Expect(keep).To(Equal(tc.keep))
			g.Expect(drop).To(Equal(tc.drop))
		})
	}
}

// withPending returns a copy of workers in which the workers ids carry IBM's pendingOperation "delete", as IBM lists a
// worker whose replace it accepted (observed on IBM Cloud).
func withPending(workers []kubernetesservice.Worker, ids ...string) []kubernetesservice.Worker {
	out := slices.Clone(workers)
	for i := range out {
		if slices.Contains(ids, out[i].ID) {
			out[i].PendingOperation = "delete"
		}
	}
	return out
}

// TestInPlaceBatchLimit pins how many workers one in-place batch takes: maxUnavailable on the in-place path while
// ConcurrentReplacesAllowed, else 1.
func TestInPlaceBatchLimit(t *testing.T) {
	g := NewWithT(t)
	g.Expect(InPlaceBatchLimit(ResolvedStrategy{MaxUnavailable: 3}, true)).To(Equal(int64(3)))
	g.Expect(InPlaceBatchLimit(ResolvedStrategy{MaxUnavailable: 1, UnavailableRaised: true}, true)).To(Equal(int64(1)))
	g.Expect(InPlaceBatchLimit(ResolvedStrategy{MaxUnavailable: 3}, false)).To(Equal(int64(1)), "the fallback")
	g.Expect(InPlaceBatchLimit(ResolvedStrategy{MaxSurgePerZone: 1, MaxUnavailable: 3}, true)).To(Equal(int64(1)),
		"the surge path starts no in-place batch")
}
