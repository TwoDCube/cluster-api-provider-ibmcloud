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
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// The property tests of the rolling update strategy's size bound and batch rule, each over generated inputs like
// TestPlanChosenRemovalNeverRemovesByResize, so that they state the rule for every input instead of for the rows of a
// decision table. The properties of the planner's single steps (the growth bound, the due-only rule, the availability
// bound, no early settle, no blind give-back, the resend bound) are in rollout_strategy_test.go; the size bound's flow
// half and the end state run the surge flow against a simulated IBM pool (machinepool_surge_sim_test.go).
//
//   - The size bound: a cycle never makes the pool hold more than desired + s' x zones workers, and desired + s' x
//     zones never exceeds MaxPoolWorkers, the 500 workers spec.providerIDList can list: PlanSurgeCycle's surge and the
//     growth of a MachinePool folded into a cycle in flight (FollowSurgeCycle's NewBase and NewSurge) both stay within
//     it.
//   - The batch rule: an in-place batch (maxSurge 0, PickReplacementBatch) holds at most maxUnavailable workers and at
//     most the due ones, every one of them due and none that IBM is removing, it takes a second worker of a zone only
//     once every zone with a due worker gave one, and its first worker is the first due one (RolloutSummary.Next), so
//     that a batch of one is exactly the replace of one worker at a time. Over a whole in-place rollout, batch after
//     batch, the batches take two workers of one zone no more often than the fewest any schedule of batches of
//     min(maxUnavailable, due) workers can (TestInPlaceRolloutBalancesZones).

// propertyZones names n zones for the generated pools.
func propertyZones(n int) []string {
	zones := make([]string, 0, n)
	for i := range n {
		zones = append(zones, fmt.Sprintf("z%d", i+1))
	}
	return zones
}

// generatedPool returns perZone deployed, normal workers of the test pool in each of zones, named by surgeID in the
// order of their creation.
func generatedPool(perZone int64, zones []string) []kubernetesservice.Worker {
	workers := make([]kubernetesservice.Worker, 0, perZone*int64(len(zones)))
	for i := range perZone * int64(len(zones)) {
		workers = append(workers, poolWorker(surgeID(int(i)), zones[int(i)%len(zones)], WorkerStateDeployed, "normal"))
	}
	return workers
}

// generatedDesired returns a desired size per zone: mostly small pools, and every third one at the edge of
// MaxPoolWorkers for zones, where the surge must shrink or stop.
func generatedDesired(rng *rand.Rand, zones int) int64 {
	if rng.IntN(3) > 0 {
		return 1 + rng.Int64N(4)
	}
	edge := MaxPoolWorkers / int64(zones)
	return max(1, edge-3+rng.Int64N(5))
}

// TestPlanSurgeCycleBoundsThePool is the size bound for a new cycle over generated pools of 1 to 3 zones, from 1 worker
// per zone to beyond the 500-worker bound, with random due workers and a random resolved maxSurge: a cycle that starts
// adds at least one worker per zone, never more than maxSurge or the most due workers of a zone, and grows the pool to
// at most MaxPoolWorkers; its planned victims are due workers, at most s' of a zone; a cycle that cannot add one worker
// per zone within the bound does not start and says SurgeExceedsPoolLimit; and nothing due starts nothing.
func TestPlanSurgeCycleBoundsThePool(t *testing.T) {
	rng := rand.New(rand.NewPCG(28, 41)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 2000 {
		zones := propertyZones(1 + rng.IntN(3))
		desired := generatedDesired(rng, len(zones))
		workers := generatedPool(desired, zones)
		var dueIDs []string
		for _, w := range workers {
			if rng.IntN(3) == 0 {
				dueIDs = append(dueIDs, w.ID)
			}
		}
		due := surgeTestPicks(workers, dueIDs...)
		maxSurge := 1 + rng.Int64N(500)
		pool := ibmPool("p", desired, zones...)
		plan, err := PlanSurgeCycle(SurgeCycleInput{Workers: workers, Pool: &pool, Zones: zones, Desired: desired, Due: due,
			Strategy: ResolvedStrategy{MaxSurgePerZone: maxSurge, MaxUnavailable: rng.Int64N(3)}})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		label := fmt.Sprintf("desired %d x %d zones, %d due, maxSurge %d", desired, len(zones), len(due), maxSurge)
		if len(due) == 0 {
			g.Expect(plan.Start).To(BeFalse(), label)
			g.Expect(plan.Reason).To(BeEmpty(), label)
			continue
		}
		mostDue := int64(0)
		perZone := map[string]int64{}
		for _, pick := range due {
			perZone[pick.Worker.Zone]++
			mostDue = max(mostDue, perZone[pick.Worker.Zone])
		}
		if !plan.Start {
			g.Expect(plan.Reason).To(Equal(ReasonSurgeExceedsPoolLimit), label)
			g.Expect((desired+1)*int64(len(zones))).To(BeNumerically(">", MaxPoolWorkers), "size bound: held only when not even "+
				"one surge worker per zone fits: %s", label)
			continue
		}
		g.Expect(plan.SurgePerZone).To(BeNumerically(">=", 1), label)
		g.Expect(plan.SurgePerZone).To(BeNumerically("<=", maxSurge), label)
		g.Expect(plan.SurgePerZone).To(BeNumerically("<=", mostDue), "no zone gets more new workers than due ones: %s", label)
		g.Expect(plan.GrownSizePerZone).To(Equal(desired+plan.SurgePerZone), label)
		g.Expect(plan.GrownSizePerZone*int64(len(zones))).To(BeNumerically("<=", MaxPoolWorkers), "size bound: %s", label)
		victimsPerZone := map[string]int64{}
		for _, id := range plan.PlannedVictims {
			g.Expect(dueIDs).To(ContainElement(id), "a planned victim is due: %s", label)
			w, _ := workerByID(workers, id)
			victimsPerZone[w.Zone]++
			g.Expect(victimsPerZone[w.Zone]).To(BeNumerically("<=", plan.SurgePerZone), label)
		}
	}
}

// TestFollowSurgeCycleFoldBoundsThePool is the size bound for a cycle in flight: whatever the MachinePool asks for
// meanwhile, a growth folded into the cycle (NewBase) keeps at least one surge worker per zone, never more than the
// cycle's recorded surge, and asks IBM for exactly the new base plus that surge, within MaxPoolWorkers; no other step
// asks IBM for more than the recorded base plus surge.
func TestFollowSurgeCycleFoldBoundsThePool(t *testing.T) {
	rng := rand.New(rand.NewPCG(28, 42)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	folds := 0
	for range 2000 {
		zones := propertyZones(1 + rng.IntN(3))
		base := generatedDesired(rng, len(zones))
		surge := 1 + rng.Int64N(3)
		workers := generatedPool(base, zones)
		watermark := surgeID(len(workers) - 1)
		// IBM lists none, some or all of the cycle's new workers.
		if listed := rng.IntN(3); listed > 0 {
			for i, z := range zones {
				if listed == 1 && i > 0 {
					break
				}
				for range surge {
					workers = append(workers, poolWorker(surgeID(len(workers)), z, WorkerStateDeployed, "normal"))
				}
			}
		}
		poolSize := base
		if rng.IntN(2) == 0 {
			poolSize = base + surge
		}
		pool := ibmPool("p", poolSize, zones...)
		desired := base + rng.Int64N(6) - 1
		rec := infrav1.SurgeCycleStatus{BaseSizePerZone: clampInt32(base), SurgePerZone: clampInt32(surge),
			NewestWorkerBefore: watermark, ResizeRequestTime: metav1.NewTime(poolTestNow.Add(-time.Duration(rng.IntN(10)) * time.Minute))}
		step, err := FollowSurgeCycle(SurgeCycleObservation{Workers: workers, Pool: &pool, Zones: zones, Record: rec,
			Desired: max(desired, 1), TriggerActive: true, Surges: true, ReadySince: readyAll(workers), Now: poolTestNow})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		label := fmt.Sprintf("base %d + surge %d x %d zones, desired %d, IBM at %d", base, surge, len(zones), desired, poolSize)
		if step.NewBase == 0 {
			if step.SendResize > 0 {
				g.Expect(step.SendResize).To(Equal(base+surge), "a resend asks for the recorded size: %s", label)
			}
			continue
		}
		folds++
		g.Expect(step.NewBase).To(BeNumerically(">", base), "a fold follows a MachinePool growth: %s", label)
		g.Expect(step.NewSurge).To(BeNumerically(">=", 1), label)
		g.Expect(step.NewSurge).To(BeNumerically("<=", surge), "a fold never raises the surge: %s", label)
		g.Expect(step.SendResize).To(Equal(step.NewBase+step.NewSurge), label)
		g.Expect(step.SendResize*int64(len(zones))).To(BeNumerically("<=", MaxPoolWorkers), "size bound: %s", label)
	}
	NewWithT(t).Expect(folds).To(BeNumerically(">", 0), "the generated observations exercise the fold")
}

// checkInPlaceBatch is the batch rule for one batch: at most maxUnavailable workers and at most the due ones, every one
// due, none that IBM is removing, no worker twice, and a zone's second worker only once every zone with a due worker
// gave one. It returns the broken rules; none for a valid batch.
//
// Parameters:
//   - batch: the in-place batch, in the order the flow would replace it.
//   - due: the pool's due workers (RolloutSummary.DueWorkers).
//   - maxUnavailable: the resolved maxUnavailable of the in-place path; at least 1.
func checkInPlaceBatch(batch, due []ReplacementPick, maxUnavailable int64) []string {
	var broken []string
	if int64(len(batch)) > maxUnavailable {
		broken = append(broken, fmt.Sprintf("%d workers in one batch, more than maxUnavailable %d", len(batch), maxUnavailable))
	}
	if len(batch) > len(due) {
		broken = append(broken, fmt.Sprintf("%d workers in one batch, more than the %d due ones", len(batch), len(due)))
	}
	dueZones := map[string]bool{}
	for _, pick := range due {
		dueZones[pick.Worker.Zone] = true
	}
	taken := map[string]int{}
	seen := map[string]bool{}
	for _, pick := range batch {
		id := pick.Worker.ID
		switch {
		case seen[id]:
			broken = append(broken, "worker "+id+" twice in one batch")
		case !slices.ContainsFunc(due, func(p ReplacementPick) bool { return p.Worker.ID == id }):
			broken = append(broken, "worker "+id+" is not due")
		case WorkerBeingRemoved(pick.Worker):
			broken = append(broken, "worker "+id+" is being removed by IBM")
		}
		seen[id] = true
		zone := pick.Worker.Zone
		if taken[zone] > 0 {
			for z := range dueZones {
				if taken[z] == 0 {
					broken = append(broken, fmt.Sprintf("a second worker of zone %s before one of zone %s", zone, z))
				}
			}
		}
		taken[zone]++
	}
	return broken
}

// TestInPlaceBatchProperties is the batch rule over generated pools of 1 to 3 zones and 1 to 3 workers per zone, each
// worker on the control plane's minor or a minor behind, healthy or not, some being removed by IBM, under either policy
// with or without a passed spec.rollout.after, and maxUnavailable 1 to 4: the batch the in-place path starts
// (PickReplacementBatch over the summary's due list) keeps the batch rule, holds min(maxUnavailable, due) workers,
// starts with RolloutSummary.Next, and is empty exactly when nothing is due.
func TestInPlaceBatchProperties(t *testing.T) {
	controlPlane := ibmversion.Minor{Major: 1, Minor: 36}
	states := []string{WorkerStateDeployed, WorkerStateDeployed, WorkerStateDeployed, WorkerStateDeleting, "provisioning"}
	rng := rand.New(rand.NewPCG(28, 43)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	nonEmpty := 0
	for range 2000 {
		zones := propertyZones(1 + rng.IntN(3))
		workers := generatedPool(1+rng.Int64N(3), zones)
		created := map[string]time.Time{}
		for i := range workers {
			workers[i].ActualState = states[rng.IntN(len(states))]
			if rng.IntN(2) == 0 {
				workers[i] = behind(workers[i])
			}
			if rng.IntN(5) == 0 {
				workers[i].HealthState = "critical"
			}
			created[workers[i].ID] = poolTestNow.Add(-24 * time.Hour)
		}
		policy := infrav1.WorkerUpdatePolicyManual
		if rng.IntN(2) == 0 {
			policy = infrav1.WorkerUpdatePolicyAutomatic
		}
		var after time.Time
		if rng.IntN(2) == 0 {
			after = poolTestNow.Add(-time.Hour)
		}
		summary, err := SummarizeRollout(RolloutInput{Workers: workers, PoolID: poolTestPoolID, SizePerZone: 1,
			Zones: len(zones), ControlPlaneMinor: controlPlane, Policy: policy, RolloutAfter: after, NodeCreated: created, Now: poolTestNow})
		g := NewWithT(t)
		g.Expect(err).NotTo(HaveOccurred())
		maxUnavailable := 1 + rng.Int64N(4)
		batch, err := PickReplacementBatch(summary.DueWorkers, maxUnavailable)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(checkInPlaceBatch(batch, summary.DueWorkers, maxUnavailable)).To(BeEmpty(), "batch rule: workers %+v", workers)
		g.Expect(batch).To(HaveLen(int(min(maxUnavailable, int64(summary.Due)))), "as many as maxUnavailable allows and are due")
		g.Expect(summary.DueWorkers).To(HaveLen(summary.Due))
		if len(batch) > 0 {
			nonEmpty++
			g.Expect(summary.HasNext).To(BeTrue())
			g.Expect(batch[0]).To(Equal(summary.Next), "the first worker is the one a batch of one replaces")
			g.Expect(batch[0]).To(Equal(summary.DueWorkers[0]), "the first due worker in replacement order")
		}
	}
	NewWithT(t).Expect(nonEmpty).To(BeNumerically(">", 0), "the generated pools have due workers")
}

// withHealth returns a copy of workers in which the workers ids have health state.
//
// Parameters:
//   - workers: the listing to copy.
//   - health: the health state to set (for example "critical", so that IsWorkerReady is false).
//   - ids: the workers to change.
func withHealth(workers []kubernetesservice.Worker, health string, ids ...string) []kubernetesservice.Worker {
	changed := slices.Clone(workers)
	for i := range changed {
		if slices.Contains(ids, changed[i].ID) {
			changed[i].HealthState = health
		}
	}
	return changed
}

// replayInPlaceRollout runs a whole in-place rollout of workers (all of the test pool, sizePerZone in each of zones
// zones) as the in-place path does, without IBM: SummarizeRollout under the Automatic policy picks the due workers,
// PickReplacementBatch takes the next batch of up to limit, and every worker of the batch is replaced in its zone (IBM
// lists it deleted and a new worker on the control plane's minor, Ready at once). It checks every batch with the batch
// rule (checkInPlaceBatch, the first worker RolloutSummary.Next) and returns the zones of every batch in the order the
// batch took its workers. It fails t when the rollout does not end within as many batches as there are workers.
//
// Parameters:
//   - t: the test.
//   - workers: the pool's workers; due are the ones a minor behind (behind).
//   - sizePerZone, zones: IBM's pool size per zone and its number of zones.
//   - limit: maxUnavailable.
func replayInPlaceRollout(t *testing.T, workers []kubernetesservice.Worker, sizePerZone int64, zones int, limit int64) [][]string {
	t.Helper()
	g := NewWithT(t)
	workers = slices.Clone(workers)
	created := map[string]time.Time{}
	for _, w := range workers {
		created[w.ID] = poolTestNow.Add(-24 * time.Hour)
	}
	var batches [][]string
	for range len(workers) + 1 {
		summary, err := SummarizeRollout(RolloutInput{Workers: workers, PoolID: poolTestPoolID, SizePerZone: sizePerZone,
			Zones: zones, ControlPlaneMinor: ibmversion.Minor{Major: 1, Minor: 36}, Policy: infrav1.WorkerUpdatePolicyAutomatic,
			NodeCreated: created, Now: poolTestNow})
		g.Expect(err).NotTo(HaveOccurred())
		if !summary.HasNext {
			return batches
		}
		batch, err := PickReplacementBatch(summary.DueWorkers, limit)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(checkInPlaceBatch(batch, summary.DueWorkers, limit)).To(BeEmpty(), "batch rule for the batch after %v", batches)
		g.Expect(batch[0]).To(Equal(summary.Next), "the first worker of every batch is RolloutSummary.Next")
		batchZones := make([]string, 0, len(batch))
		for _, pick := range batch {
			batchZones = append(batchZones, pick.Worker.Zone)
			workers = withState(workers, WorkerStateDeleted, pick.Worker.ID)
			replacement := poolWorker(surgeID(len(workers)), pick.Worker.Zone, WorkerStateDeployed, "normal")
			created[replacement.ID] = poolTestNow
			workers = append(workers, replacement)
		}
		batches = append(batches, batchZones)
	}
	t.Fatalf("the in-place rollout did not end within %d batches: %v", len(batches), batches)
	return nil
}

// batchPeak returns the most workers any one batch takes of one zone: 1 when every batch takes each zone at most once,
// 0 for no batch. A batch that takes two workers of a zone of two leaves that zone without a schedulable worker for
// minutes, so the rollout keeps it as low as it can.
//
// Parameters:
//   - batches: the zones of every batch (replayInPlaceRollout).
func batchPeak(batches [][]string) int {
	peak := 0
	for _, zones := range batches {
		taken := map[string]int{}
		for _, z := range zones {
			taken[z]++
			peak = max(peak, taken[z])
		}
	}
	return peak
}

// lowestSpreadPeak returns the lowest batchPeak that any in-place rollout of due workers counts per zone can reach when
// every batch takes min(limit, due workers left) of them and keeps the batch rule's spread (a second worker of a zone
// only once every zone with due workers left gave one), by an exhaustive search over every split of every batch over
// the zones, also the splits PickReplacementBatch never makes (the pools of the property test are small enough for it).
//
// Parameters:
//   - counts: the due workers of each zone.
//   - limit: maxUnavailable, at least 1.
//   - memo: the answers so far, keyed by the sorted counts; shared across calls with the same limit.
func lowestSpreadPeak(counts []int, limit int, memo map[string]int) int {
	counts = slices.Sorted(slices.Values(counts))
	total := 0
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return 0
	}
	key := fmt.Sprint(counts)
	if known, found := memo[key]; found {
		return known
	}
	best := total
	// take is one split of the next batch over the zones, built zone by zone.
	take := make([]int, len(counts))
	var split func(zone, left int)
	split = func(zone, left int) {
		if zone == len(counts) {
			if left > 0 {
				return
			}
			peak, skipped := 0, false
			rest := slices.Clone(counts)
			for i, n := range take {
				rest[i] -= n
				peak = max(peak, n)
				skipped = skipped || (counts[i] > 0 && n == 0)
			}
			if peak >= 2 && skipped {
				// A second worker of a zone while another zone with due workers gave none: not spread.
				return
			}
			best = min(best, max(peak, lowestSpreadPeak(rest, limit, memo)))
			return
		}
		for n := 0; n <= min(counts[zone], left); n++ {
			take[zone] = n
			split(zone+1, left-n)
		}
		take[zone] = 0
	}
	split(0, min(limit, total))
	memo[key] = best
	return best
}

// TestInPlaceRolloutBalancesZones is the batch rule over whole in-place rollouts: over generated pools of 1 to 3 zones
// and 1 to 4 workers per zone, a random subset of them due (a minor behind under Automatic, all ready), and
// maxUnavailable 1 to 5, the rollout replays batch after batch (replayInPlaceRollout); every batch keeps the batch
// rule, every due worker is replaced once, and no batch takes more workers of one zone than the lowest such peak any
// rollout whose batches keep the batch rule's spread can reach (batchPeak, lowestSpreadPeak). Taking the zones only in
// the order of their first due worker failed it: a pool of 3 zones x 2 with maxUnavailable 2 got a batch of two workers
// of one zone, where batches of two workers of two zones each replace the whole pool.
func TestInPlaceRolloutBalancesZones(t *testing.T) {
	rng := rand.New(rand.NewPCG(28, 53)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	memos := map[int64]map[string]int{}
	unavoidable := 0
	for range 1500 {
		zones := propertyZones(1 + rng.IntN(3))
		perZone := 1 + rng.Int64N(4)
		workers := generatedPool(perZone, zones)
		due := map[string]int{}
		for i := range workers {
			if rng.IntN(3) > 0 {
				workers[i] = behind(workers[i])
				due[workers[i].Zone]++
			}
		}
		limit := 1 + rng.Int64N(5)
		batches := replayInPlaceRollout(t, workers, perZone, len(zones), limit)
		replaced := map[string]int{}
		for _, batch := range batches {
			for _, z := range batch {
				replaced[z]++
			}
		}
		counts := make([]int, 0, len(zones))
		for _, z := range zones {
			counts = append(counts, due[z])
		}
		if memos[limit] == nil {
			memos[limit] = map[string]int{}
		}
		lowest := lowestSpreadPeak(counts, int(limit), memos[limit])
		g := NewWithT(t)
		g.Expect(replaced).To(Equal(due), "every due worker replaced once")
		g.Expect(batchPeak(batches)).To(Equal(lowest), "batches %v of due workers per zone %v with maxUnavailable %d take "+
			"more workers of one zone at once than a spread rollout must", batches, counts, limit)
		if lowest > 1 {
			unavoidable++
		}
	}
	NewWithT(t).Expect(unavoidable).To(BeNumerically(">", 0), "some generated rollouts cannot avoid a batch with a zone twice")
}

// TestLowestSpreadPeak checks the exhaustive optimum TestInPlaceRolloutBalancesZones compares against, so that the
// property cannot pass because the optimum is wrong.
func TestLowestSpreadPeak(t *testing.T) {
	for _, tc := range []struct {
		counts []int
		limit  int
		want   int
	}{
		{counts: []int{2, 2, 2}, limit: 2, want: 1},
		{counts: []int{2, 2, 2}, limit: 4, want: 2},
		{counts: []int{3}, limit: 2, want: 2},
		{counts: []int{1, 3}, limit: 2, want: 2},
		{counts: []int{1, 1, 4}, limit: 2, want: 2},
		// (2, 2) then (0, 2); taking (1, 3) first would reach 3.
		{counts: []int{2, 4}, limit: 4, want: 2},
		// The spread forces (1, 1, 1) twice, then (0, 0, 3); a rollout that is not spread could take (1, 0, 2),
		// (0, 1, 2) and (1, 1, 1), whose peak is 2.
		{counts: []int{2, 2, 5}, limit: 3, want: 3},
		{counts: []int{2, 2}, limit: 1, want: 1},
		{counts: []int{0, 0}, limit: 3, want: 0},
	} {
		NewWithT(t).Expect(lowestSpreadPeak(tc.counts, tc.limit, map[string]int{})).To(Equal(tc.want), "%v, limit %d",
			tc.counts, tc.limit)
	}
}

// TestCheckInPlaceBatch checks the batch rule's checker on batches that break each rule, so that
// TestInPlaceBatchProperties cannot pass because the checker accepts everything.
func TestCheckInPlaceBatch(t *testing.T) {
	zones := []string{"z1", "z2"}
	workers := generatedPool(2, zones) // aa ac in z1, ab ad in z2
	due := surgeTestPicks(workers, surgeID(0), surgeID(1), surgeID(2))
	removing := surgeTestPicks(withState(workers, WorkerStateDeleting, surgeID(3)), surgeID(3))
	for _, tc := range []struct {
		name  string
		batch []ReplacementPick
		u     int64
		want  []string
	}{
		{name: "one due worker", batch: due[:1], u: 1},
		{name: "spread over both zones", batch: []ReplacementPick{due[0], due[1]}, u: 2},
		{name: "more than maxUnavailable", batch: []ReplacementPick{due[0], due[1]}, u: 1,
			want: []string{"2 workers in one batch, more than maxUnavailable 1"}},
		{name: "a second worker of a zone before the other zone gave one", batch: []ReplacementPick{due[0], due[2]}, u: 2,
			want: []string{"a second worker of zone z1 before one of zone z2"}},
		{name: "a worker that is not due and is being removed", batch: removing, u: 2,
			want: []string{"worker " + surgeID(3) + " is not due"}},
		{name: "a worker twice", batch: []ReplacementPick{due[1], due[1]}, u: 2,
			want: []string{"worker " + surgeID(1) + " twice in one batch"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := checkInPlaceBatch(tc.batch, due, tc.u)
			if len(tc.want) == 0 {
				NewWithT(t).Expect(got).To(BeEmpty())
				return
			}
			NewWithT(t).Expect(got).To(ContainElements(tc.want))
		})
	}
	t.Run("more workers than due ones", func(t *testing.T) {
		NewWithT(t).Expect(checkInPlaceBatch(due, due[:1], 3)).To(ContainElement("3 workers in one batch, more than the 1 due ones"))
	})
	t.Run("a due worker IBM is removing", func(t *testing.T) {
		NewWithT(t).Expect(checkInPlaceBatch(removing, removing, 1)).To(ContainElement("worker " + surgeID(3) +
			" is being removed by IBM"))
	})
}
