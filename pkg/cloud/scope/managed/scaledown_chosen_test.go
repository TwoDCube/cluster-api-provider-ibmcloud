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
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// The tests of this file cover the pure part of the scale-down that removes chosen workers: CAPIBM's order
// (SelectScaleDownVictims) and the removal sequence over IBM's listing (PlanChosenRemoval).

// TestSelectScaleDownVictimsOrder checks every rank of CAPIBM's order: the workers are given in an order that the
// ranking reverses, and with IDs that sort against it, so growing k must take them exactly in the expected order.
func TestSelectScaleDownVictimsOrder(t *testing.T) {
	const deployed, normal, v = "deployed", "normal", "1.36.5_1540"
	pending := victimWorker("w08", "z1", deployed, normal, v)
	pending.PendingOperation = "some IBM operation"
	testCases := []struct {
		name string
		// expected is in the order CAPIBM removes the workers; each ID sorts after the next one.
		expected []kubernetesservice.Worker
	}{
		{
			name: "workers IBM already removes go first, then failed and changing ones, then unhealthy, outdated, oldest",
			expected: []kubernetesservice.Worker{
				victimWorker("w10", "z1", "deleting", normal, v),
				pending,
				victimWorker("w07", "z1", "provision_failed", normal, v),
				victimWorker("w06", "z1", "provisioning", "", ""),
				victimWorker("w05", "z1", deployed, "critical", v),
				victimWorker("w04", "z1", deployed, "warning", v),
				victimWorker("w03", "z1", deployed, normal, "1.35.9_1530"),
				victimWorker("w02", "z1", deployed, normal, "1.36.4_1535"),
				victimWorker("w01", "z1", deployed, normal, v),
			},
		},
		{
			// Without PendingOperationBlocks a pending operation would not mark a removal; the constant is true today.
			name: "a deleting worker goes before a failed one, unlike IBM's own order",
			expected: []kubernetesservice.Worker{
				victimWorker("w02", "z1", "deleting", normal, v),
				victimWorker("w01", "z1", "provision_failed", normal, v),
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			given := slices.Clone(tc.expected)
			slices.Reverse(given)
			for k := 0; k <= len(tc.expected); k++ {
				var want []string
				for _, w := range tc.expected[:k] {
					want = append(want, w.ID)
				}
				victims, err := SelectScaleDownVictims(given, "p1", []string{"z1"}, k)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(victims).To(ConsistOf(want), "k=%d", k)
				g.Expect(slices.IsSorted(victims)).To(BeTrue(), "victims are sorted as status records them")
			}
		})
	}
}

// TestSelectScaleDownVictims covers the zones, the pool filter and the arguments.
func TestSelectScaleDownVictims(t *testing.T) {
	const deployed, normal, v = "deployed", "normal", "1.36.5_1540"
	steady := func(id, zone string) kubernetesservice.Worker { return victimWorker(id, zone, deployed, normal, v) }
	otherPool := steady("w00", "z1")
	otherPool.PoolID = "p2"
	testCases := []struct {
		name    string
		workers []kubernetesservice.Worker
		zones   []string
		k       int
		want    []string
	}{
		{name: "k per zone, the oldest of each zone", k: 1, zones: []string{"z1", "z2"},
			workers: []kubernetesservice.Worker{steady("w1", "z1"), steady("w2", "z2"), steady("w3", "z1"), steady("w4", "z2")},
			want:    []string{"w1", "w2"}},
		{name: "a zone with fewer workers gives all of them", k: 2, zones: []string{"z1", "z2"},
			workers: []kubernetesservice.Worker{steady("w1", "z1"), steady("w2", "z2"), steady("w3", "z1")},
			want:    []string{"w1", "w2", "w3"}},
		{name: "a deleting worker of one zone never stands in for a victim of another zone", k: 1, zones: []string{"z1", "z2"},
			workers: []kubernetesservice.Worker{victimWorker("w1", "z1", "deleting", normal, v), steady("w3", "z1"),
				steady("w2", "z2"), steady("w4", "z2")},
			want: []string{"w1", "w2"}},
		{name: "workers of another pool, another zone or deleted are never chosen", k: 1, zones: []string{"z1"},
			workers: []kubernetesservice.Worker{otherPool, steady("w1", "z9"), victimWorker("w2", "z1", WorkerStateDeleted, normal, v),
				steady("w3", "z1")},
			want: []string{"w3"}},
		{name: "k=0 chooses none", k: 0, zones: []string{"z1"}, workers: []kubernetesservice.Worker{steady("w1", "z1")},
			want: []string{}},
	}
	rng := rand.New(rand.NewPCG(26, 1)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			victims, err := SelectScaleDownVictims(tc.workers, "p1", tc.zones, tc.k)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(victims).To(Equal(tc.want))
			// The order of the listing never changes the choice.
			shuffled := slices.Clone(tc.workers)
			rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			again, err := SelectScaleDownVictims(shuffled, "p1", tc.zones, tc.k)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(again).To(Equal(tc.want))
		})
	}
	for _, tc := range []struct {
		name   string
		poolID string
		zones  []string
		k      int
		want   string
	}{
		{name: "no pool ID", zones: []string{"z1"}, k: 1, want: "needs the pool ID"},
		{name: "no zones", poolID: "p1", k: 1, want: "needs the pool's zones"},
		{name: "a zone twice", poolID: "p1", zones: []string{"z1", "z1"}, k: 1, want: "got zone z1 twice"},
		{name: "a negative k", poolID: "p1", zones: []string{"z1"}, k: -1, want: "got k=-1"},
	} {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			_, err := SelectScaleDownVictims(nil, tc.poolID, tc.zones, tc.k)
			NewWithT(t).Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

// TestPlanChosenRemoval follows the removal of chosen workers through IBM's listings: the calls still to send, the
// removal, the final resize to the size the zones hold, and what IBM changes on its own.
func TestPlanChosenRemoval(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	victims := []string{"w0", "w1"}
	called := poolTestNow.Add(-5 * time.Minute)
	newWorker := func(id, zone, state string) kubernetesservice.Worker {
		return poolWorker(id, zone, state, "")
	}
	testCases := []struct {
		name      string
		workers   []kubernetesservice.Worker
		published []string
		size      int64
		called    time.Time
		since     map[string]time.Time
		want      ChosenRemovalStep
	}{
		{name: "before the call every victim needs its removal", workers: readyWorkers(4), published: victims, size: 2,
			want: ChosenRemovalStep{Remove: victims, SettleSize: 1}},
		{name: "a victim IBM already removes needs no call", workers: withState(readyWorkers(4), WorkerStateDeleting, "w0"),
			published: victims, size: 2, called: called,
			want: ChosenRemovalStep{Remove: []string{"w1"}, SettleSize: 1}},
		{name: "every victim being removed: no call, wait", workers: withState(readyWorkers(4), WorkerStateDeleting, "w0", "w1"),
			published: victims, size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true}, SettleSize: 1}},
		{name: "a victim IBM no longer lists counts as removed", workers: readyWorkers(4)[2:], published: nil, size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 1, Resize: true}},
		{name: "every victim removed and IBM's pool still asks for the old size: resize to what the zones hold",
			workers: withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"), size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 1, Resize: true}},
		{name: "IBM's pool shows the settle size: done",
			workers: withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"), size: 1, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 1, Done: true}},
		{name: "a zone that was already short settles at the fullest zone, so the resize removes nothing",
			// us-south-1 keeps w2 and w4, us-south-2 only w3 (an out-of-band removal); w9 is an old deleted record.
			workers:   append(withState(readyWorkers(5), WorkerStateDeleted, "w0", "w1"), newWorker("w9", "us-south-1", WorkerStateDeleted)),
			published: nil, size: 3, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 2, Resize: true}},
		{name: "a worker IBM created after the call is reported and counted, so the resize still removes nothing",
			workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"), newWorker("w4", "us-south-1", "provisioning")),
			size:    2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 2, ReAdded: []string{"w4"},
				Done: true}},
		{name: "a worker IBM was creating before the call is no re-creation",
			workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"), newWorker("w4", "us-south-1", "provisioning")),
			size:    3, called: called, since: map[string]time.Time{"w4": called.Add(-time.Minute)},
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 2, Resize: true}},
		{name: "a worker IBM removes although CAPIBM did not choose it is reported",
			workers:   withState(withState(readyWorkers(4), WorkerStateDeleting, "w0", "w1"), WorkerStateDeleting, "w2"),
			published: victims, size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true}, SettleSize: 1, Unexpected: []string{"w2"}}},
		{name: "a deleted record of an earlier removal is no surprise",
			workers:   append(withState(readyWorkers(4), WorkerStateDeleting, "w0", "w1"), newWorker("w7", "us-south-1", WorkerStateDeleted)),
			published: victims, size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true}, SettleSize: 1}},
		{name: "nothing is a surprise before the call",
			workers:   append(withState(readyWorkers(4), WorkerStateDeleting, "w2"), newWorker("w4", "us-south-1", "provisioning")),
			published: victims, size: 2,
			want: ChosenRemovalStep{Remove: victims, SettleSize: 2}},
		{name: "a pool whose zones hold no worker any more is not resized to 0",
			workers: withState(readyWorkers(2), WorkerStateDeleted, "w0", "w1"), size: 1, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, Done: true}},
		{name: "workers of other pools and zones are ignored",
			workers: append(withState(readyWorkers(4), WorkerStateDeleted, "w0", "w1"), sdWorker("o0", "other-pool", "us-south-1"),
				poolWorker("w8", "eu-de-1", WorkerStateDeployed, "normal")),
			size: 2, called: called,
			want: ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 1, Resize: true}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			step, err := PlanChosenRemoval(ChosenRemovalInput{Workers: tc.workers, PoolID: poolTestPoolID, Zones: zones,
				Victims: victims, StillPublished: tc.published, PoolSizePerZone: tc.size, IBMRequestTime: tc.called,
				TransitionalSince: tc.since})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(step).To(Equal(tc.want))
			g.Expect(step.Resize && step.Done).To(BeFalse(), "a step resizes or is done, never both")
		})
	}
	for _, tc := range []struct {
		name string
		in   ChosenRemovalInput
		want string
	}{
		{name: "no pool ID", in: ChosenRemovalInput{Zones: zones, Victims: victims}, want: "PoolID is empty"},
		{name: "no zones", in: ChosenRemovalInput{PoolID: "p", Victims: victims}, want: "Zones is empty"},
		{name: "no victims", in: ChosenRemovalInput{PoolID: "p", Zones: zones}, want: "Victims is empty"},
		{name: "a negative pool size", in: ChosenRemovalInput{PoolID: "p", Zones: zones, Victims: victims, PoolSizePerZone: -1},
			want: "PoolSizePerZone is -1"},
		{name: "a zone twice", in: ChosenRemovalInput{PoolID: "p", Zones: []string{"z", "z"}, Victims: victims}, want: "zone z twice"},
	} {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			_, err := PlanChosenRemoval(tc.in)
			NewWithT(t).Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

// TestPlanChosenRemovalNeverRemovesByResize is the safety property of the sequence over generated listings: the final
// resize is decided only when every victim is removed, and its size is at least what every zone of the pool holds, so
// IBM's resize can never pick a worker to remove.
func TestPlanChosenRemovalNeverRemovesByResize(t *testing.T) {
	zones := []string{"z1", "z2", "z3"}
	states := []string{WorkerStateDeployed, WorkerStateDeleting, WorkerStateDeleted, "provisioning", "provision_failed"}
	rng := rand.New(rand.NewPCG(26, 11)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for range 2000 {
		count := 1 + rng.IntN(9)
		workers := make([]kubernetesservice.Worker, 0, count)
		var victims, published []string
		for i := range count {
			w := kubernetesservice.Worker{ID: "w" + string(rune('a'+i)), PoolID: "p", Zone: zones[rng.IntN(len(zones))],
				ActualState: states[rng.IntN(len(states))]}
			workers = append(workers, w)
			if rng.IntN(3) == 0 {
				victims = append(victims, w.ID)
				if w.ActualState != WorkerStateDeleted {
					published = append(published, w.ID)
				}
			}
		}
		if len(victims) == 0 {
			continue
		}
		size := int64(rng.IntN(5))
		step, err := PlanChosenRemoval(ChosenRemovalInput{Workers: workers, PoolID: "p", Zones: zones, Victims: victims,
			StillPublished: published, PoolSizePerZone: size, IBMRequestTime: poolTestNow})
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		if !step.Resize {
			continue
		}
		g := NewWithT(t)
		g.Expect(published).To(BeEmpty(), "resized before every victim was removed: %+v", workers)
		perZone := map[string]int64{}
		for _, w := range workers {
			if w.ActualState != WorkerStateDeleted && !slices.Contains(victims, w.ID) {
				perZone[w.Zone]++
			}
		}
		for zone, n := range perZone {
			g.Expect(step.SettleSize).To(BeNumerically(">=", n), "zone %s holds %d workers: %+v", zone, n, workers)
		}
		g.Expect(step.SettleSize).To(BeNumerically("<", size), "a resize that does not shrink IBM's pool is not sent")
	}
}

// TestPlanChosenRemovalLiveListings replays the listings IBM Cloud gave for a removal by name (2026-11-26, IKS 1.36,
// eu-de; kubernetesservice/testdata): right after removeWorker's 204 the worker already counts as being removed, so no
// second removeWorker is sent; while it is deleting the scale-down waits; once IBM lists it deleted and it left
// spec.providerIDList the removal is complete. IBM kept the pool's size per zone (2) throughout.
func TestPlanChosenRemovalLiveListings(t *testing.T) {
	const poolID = "iksclusterid00000001-e981877"
	worker := func(suffix string) string { return "kube-iksclusterid00000001-exampletest-default-" + suffix }
	called := time.Date(2026, 11, 26, 0, 16, 55, 0, time.UTC)
	plan := func(g Gomega, fixture string, victims, published []string) ChosenRemovalStep {
		step, err := PlanChosenRemoval(ChosenRemovalInput{Workers: loadWorkers(t, fixture), PoolID: poolID,
			Zones: []string{"eu-de-1", "eu-de-2"}, Victims: victims, StillPublished: published, PoolSizePerZone: 2,
			IBMRequestTime: called})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(step.ReAdded).To(BeEmpty(), "IBM created no replacement")
		g.Expect(step.Unexpected).To(BeEmpty(), "IBM removed no other worker")
		return step
	}
	t.Run("the worker removed in eu-de-1 alone", func(t *testing.T) {
		g := NewWithT(t)
		victims := []string{worker("0000022b")}
		for _, fixture := range []string{"iks-getWorkers-removeWorker-requested.json", "iks-getWorkers-removeWorker-deleting.json"} {
			step := plan(g, fixture, victims, victims)
			g.Expect(step.Remove).To(BeEmpty(), "%s: IBM removes the victim; no second removeWorker", fixture)
			g.Expect(step.Progress).To(Equal(RemovalProgress{Removing: true}), fixture)
			g.Expect(step.Resize || step.Done).To(BeFalse(), fixture)
		}
		// Deleted: eu-de-2 still holds two workers, so the pool keeps its size of 2 and no resize is needed.
		step := plan(g, "iks-getWorkers-removeWorker-deleted.json", victims, nil)
		g.Expect(step).To(Equal(ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 2, Done: true}))
	})
	t.Run("one worker per zone, the newest of eu-de-2, which IBM's resize order would have kept", func(t *testing.T) {
		g := NewWithT(t)
		// F1b run 1 removed ...00000493 next; it is listed deleted here as IBM listed it 48 seconds after its removeWorker.
		workers := withState(loadWorkers(t, "iks-getWorkers-removeWorker-deleted.json"), WorkerStateDeleted, worker("00000493"))
		step, err := PlanChosenRemoval(ChosenRemovalInput{Workers: workers, PoolID: poolID, Zones: []string{"eu-de-1", "eu-de-2"},
			Victims: []string{worker("0000022b"), worker("00000493")}, PoolSizePerZone: 2, IBMRequestTime: called})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(step).To(Equal(ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: true}, SettleSize: 1, Resize: true}),
			"the zones hold ...00000133 and ...000003d1, so the resize to 1 removes no worker")
	})
}
