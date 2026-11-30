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
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// The surge path's flow-level property tests of the size bound and the end state, which a planner table cannot state:
// they need IBM's pool to change in answer to CAPIBM's calls. ibmSimulation stands in for IBM behind the rollout
// fixture: a resize changes the pool's size and adds the missing workers of every zone after a random lag (listed
// later, deployed later still, their Nodes Ready once deployed), a removal by name turns the zone's auto-rebalance off
// and deletes the worker after a lag, and each call may fail in the ways the surge path must survive (a 500 or a
// timeout IBM applied anyway or not, a 409, a 400 to a resize, a 500 to a removal). The default fixture rolls out its
// four due workers (spec.rollout.after) with maxSurge 1 and maxUnavailable 0, two workers per zone in two zones,
// reconciled once a minute for at most a day.
//
//   - The size bound: no zone ever holds more than base + surge workers, counting those IBM created and does not list
//     yet, and IBM's pool never asks for more than base + surge per zone (so the pool stays far within MaxPoolWorkers).
//   - The end state: without changes out of band, the rollout ends with every old worker removed, no cycle in flight,
//     no annotation, the token released, IBM's pool at the base and every zone holding exactly the base.
//
// Along the way the simulation also checks the safety rules every step relies on: no resize below the workers a zone
// holds (IBM would choose which worker goes), no removal of a worker that is neither due nor the cycle's own (the
// due-only rule), and never fewer than the desired workers available (maxUnavailable 0).

// simChange is a change IBM makes at a later step of the simulation.
type simChange struct {
	at int
	do func()
}

// ibmSimulation simulates IBM's pool behind a rollout fixture. The probabilities make IBM's answers fail.
type ibmSimulation struct {
	t   *testing.T
	f   *rolloutFixture
	rng *rand.Rand
	// step counts the reconciles; next numbers the workers IBM creates.
	step, next int
	changes    []simChange
	// pending counts, per zone, the workers IBM created and does not list yet.
	pending map[string]int
	// violations are the broken rules, each with the step and what happened.
	violations []string
	// calls records every resize and removal with its step, for a failure message.
	calls []string
	// due are the workers the rollout replaces (w0 to w3 unless a test makes fewer due); a removal of any other worker
	// that is not the cycle's own breaks the due-only rule, and the rollout is over once each of them is deleted.
	due []string

	resize500, resize409, resizeTimeout, resize400, appliedAnyway, remove500 float64
}

// newIBMSimulation answers the fixture's ResizeWorkerPool and RemoveWorker calls with the simulation.
//
// Parameters:
//   - t: the test.
//   - f: the rollout fixture; its pool is the simulated one.
//   - seed: the seed of the simulation's randomness, so that a failing run can be repeated.
func newIBMSimulation(t *testing.T, f *rolloutFixture, seed uint64) *ibmSimulation {
	t.Helper()
	sim := &ibmSimulation{t: t, f: f, rng: rand.New(rand.NewPCG(seed, seed*7+1)), //nolint:gosec // G404: reproducible test inputs
		pending: map[string]int{}, due: []string{"w0", "w1", "w2", "w3"}}
	f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, _ string, size int64) error { return sim.resize(size) }).AnyTimes()
	f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, id string) error { return sim.remove(id) }).AnyTimes()
	return sim
}

// later schedules do delay steps from now.
func (sim *ibmSimulation) later(delay int, do func()) {
	sim.changes = append(sim.changes, simChange{at: sim.step + delay, do: do})
}

// worker returns the listed worker id, or nil.
func (sim *ibmSimulation) worker(id string) *kubernetesservice.Worker {
	for i := range sim.f.workers {
		if sim.f.workers[i].ID == id {
			return &sim.f.workers[i]
		}
	}
	return nil
}

// zones are the pool's zones.
func (sim *ibmSimulation) zones() []string { return []string{"us-south-1", "us-south-2"} }

// live returns the pool's listed live workers in zone.
func (sim *ibmSimulation) live(zone string) []string {
	var ids []string
	for _, w := range sim.f.workers {
		if w.PoolID == poolTestPoolID && w.Zone == zone && liveWorker(w) {
			ids = append(ids, w.ID)
		}
	}
	return ids
}

// resize answers ResizeWorkerPool: an answer drawn from the probabilities, and IBM's change applied after 0 or 1 steps
// unless the answer says IBM did not take it (a 409 or a 400 always; a 500 or a timeout unless appliedAnyway).
func (sim *ibmSimulation) resize(size int64) error {
	sim.calls = append(sim.calls, fmt.Sprintf("resize %d @%d", size, sim.step))
	r, apply := sim.rng.Float64(), true
	var answer error
	switch {
	case r < sim.resize500:
		answer = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusInternalServerError,
			Code: "E0000", Description: "Internal error"}
		apply = sim.rng.Float64() < sim.appliedAnyway
	case r < sim.resize500+sim.resize409:
		answer = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusConflict,
			Code: "E4c2a", Description: "The worker pool has a pending operation."}
		apply = false
	case r < sim.resize500+sim.resize409+sim.resizeTimeout:
		answer = fmt.Errorf("kubernetesservice: ResizeWorkerPool: %w", context.DeadlineExceeded)
		apply = sim.rng.Float64() < sim.appliedAnyway
	case r < sim.resize500+sim.resize409+sim.resizeTimeout+sim.resize400:
		answer = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusBadRequest,
			Code: "E3d61", Description: "The worker quota of the account is reached."}
		apply = false
	}
	if apply {
		sim.later(sim.rng.IntN(2), func() { sim.applyResize(size) })
	}
	return answer
}

// applyResize is IBM's change for a resize to size: the pool's size, auto-rebalance on in every zone, and the missing
// workers of each zone created (listed after 0 to 2 steps, deployed 2 to 6 steps later). A zone that holds more than
// size is a violation: IBM would choose which of its workers goes.
func (sim *ibmSimulation) applyResize(size int64) {
	f := sim.f
	f.ibmPool.SizePerZone = size
	for i := range f.ibmPool.Zones {
		f.ibmPool.Zones[i].WorkerCount = size
		f.ibmPool.Zones[i].AutobalanceEnabled = true
	}
	for _, z := range sim.zones() {
		held := int64(len(sim.live(z)) + sim.pending[z])
		if held > size {
			sim.violations = append(sim.violations, fmt.Sprintf("step %d: a resize to %d with zone %s holding %d workers: IBM "+
				"would choose which worker goes", sim.step, size, z, held))
			continue
		}
		for range size - held {
			sim.create(z)
		}
	}
}

// create makes IBM create a worker in zone: it counts as pending until IBM lists it, provisioning, and is deployed with
// a Ready Node a few steps later.
func (sim *ibmSimulation) create(zone string) {
	f := sim.f
	sim.next++
	id := fmt.Sprintf("x%03d", sim.next)
	sim.pending[zone]++
	listed := sim.rng.IntN(3)
	sim.later(listed, func() {
		sim.pending[zone]--
		f.workers = append(f.workers, poolWorker(id, zone, "provisioning", "normal"))
	})
	sim.later(listed+2+sim.rng.IntN(5), func() {
		w := sim.worker(id)
		if w == nil || w.ActualState != "provisioning" {
			return
		}
		w.ActualState = WorkerStateDeployed
		node := victimNode("node-"+id, id)
		node.CreationTimestamp = metav1.NewTime(f.clock.Now())
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(f.clock.Now())
		NewWithT(sim.t).Expect(f.workload.Create(context.Background(), node)).To(Succeed())
	})
}

// remove answers RemoveWorker: a removal of a worker that is neither due (sim.due) nor the cycle's own is a violation
// (the due-only rule); a 500 at random; otherwise the zone's auto-rebalance goes off (observed on IBM Cloud) and IBM
// deletes the worker after a lag.
func (sim *ibmSimulation) remove(id string) error {
	f := sim.f
	sim.calls = append(sim.calls, fmt.Sprintf("remove %s @%d", id, sim.step))
	rec := f.pool.Status.Disruption
	due := slices.Contains(sim.due, id)
	own := rec.Operation == infrav1.WorkerDisruptionOperationSurge && rec.Surge.NewestWorkerBefore != "" &&
		compareWorkerIDs(id, rec.Surge.NewestWorkerBefore) > 0
	if !due && !own {
		sim.violations = append(sim.violations, fmt.Sprintf("step %d: RemoveWorker(%s), neither due nor the cycle's own", sim.step, id))
	}
	if sim.rng.Float64() < sim.remove500 {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker, StatusCode: http.StatusInternalServerError,
			Code: "E0000", Description: "Internal error"}
	}
	w := sim.worker(id)
	if w == nil {
		return nil
	}
	for i := range f.ibmPool.Zones {
		if f.ibmPool.Zones[i].ID == w.Zone {
			f.ibmPool.Zones[i].AutobalanceEnabled = false
		}
	}
	sim.later(sim.rng.IntN(2), func() { sim.startDelete(id) })
	return nil
}

// startDelete makes IBM delete worker id: deleting at once, its Node gone, deleted 2 to 4 steps later.
func (sim *ibmSimulation) startDelete(id string) {
	f := sim.f
	w := sim.worker(id)
	if w == nil || w.ActualState == WorkerStateDeleted || w.ActualState == WorkerStateDeleting {
		return
	}
	w.ActualState = WorkerStateDeleting
	for _, node := range readNodes(sim.t, f.workload) {
		if node.Spec.ProviderID == providerIDOf(id) {
			NewWithT(sim.t).Expect(f.workload.Delete(context.Background(), &node)).To(Succeed())
		}
	}
	sim.later(2+sim.rng.IntN(3), func() {
		if w := sim.worker(id); w != nil {
			w.ActualState = WorkerStateDeleted
		}
	})
}

// available counts the pool's live workers that IBM lists deployed and healthy and whose Node is Ready and schedulable.
func (sim *ibmSimulation) available() int {
	nodes := readNodes(sim.t, sim.f.workload)
	n := 0
	for _, w := range sim.f.workers {
		if w.PoolID != poolTestPoolID || !liveWorker(w) || !IsWorkerReady(w) {
			continue
		}
		for _, node := range nodes {
			if node.Spec.ProviderID == providerIDOf(w.ID) && !node.Spec.Unschedulable {
				n++
			}
		}
	}
	return n
}

// tick advances the simulation one step and applies IBM's changes that are due.
func (sim *ibmSimulation) tick() {
	sim.step++
	var keep, run []simChange
	for _, c := range sim.changes {
		if c.at <= sim.step {
			run = append(run, c)
		} else {
			keep = append(keep, c)
		}
	}
	sim.changes = keep
	for _, c := range run {
		c.do()
	}
}

// checkSizeBound records a violation of the size bound: a zone holding more than base + surge workers (listed live or
// pending), or IBM's pool asking for more than base + surge per zone.
func (sim *ibmSimulation) checkSizeBound(grown int64) {
	for _, z := range sim.zones() {
		if held := int64(len(sim.live(z)) + sim.pending[z]); held > grown {
			sim.violations = append(sim.violations, fmt.Sprintf("step %d: size bound: zone %s holds %d workers, more than %d", sim.step, z,
				held, grown))
		}
	}
	if sim.f.ibmPool.SizePerZone > grown {
		sim.violations = append(sim.violations, fmt.Sprintf("step %d: size bound: IBM's pool asks for %d per zone", sim.step,
			sim.f.ibmPool.SizePerZone))
	}
}

// rolledOut reports whether the rollout is over: every due worker deleted and no cycle in flight.
func (sim *ibmSimulation) rolledOut() bool {
	for _, id := range sim.due {
		if w := sim.worker(id); w != nil && w.ActualState != WorkerStateDeleted {
			return false
		}
	}
	return sim.f.pool.Status.Disruption.Operation == ""
}

// TestSurgeCycleSimulation runs the default rollout against the simulated IBM pool, healthy and failing in several
// ways, and checks the size bound and the safety rules at every step and the end state at the end.
func TestSurgeCycleSimulation(t *testing.T) {
	configs := map[string]func(*ibmSimulation){
		"healthy": func(*ibmSimulation) {},
		"resizes fail": func(s *ibmSimulation) {
			s.resize500, s.resize409, s.resizeTimeout, s.appliedAnyway = 0.25, 0.15, 0.1, 0.5
		},
		"everything fails": func(s *ibmSimulation) {
			s.resize500, s.resize409, s.resizeTimeout, s.resize400, s.appliedAnyway, s.remove500 = 0.2, 0.1, 0.1, 0.05, 0.5, 0.2
		},
		"resizes mostly fail": func(s *ibmSimulation) { s.resize500, s.resizeTimeout, s.appliedAnyway = 0.6, 0.2, 0.3 },
	}
	for name, configure := range configs {
		for seed := uint64(1); seed <= 25; seed++ {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				g := NewWithT(t)
				f := newSurgeFixture(t)
				sim := newIBMSimulation(t, f, seed)
				configure(sim)
				for sim.step < 24*60 && !sim.rolledOut() {
					sim.tick()
					f.step(time.Minute)
					f.events()
					sim.checkSizeBound(3)
					if available := sim.available(); available < 4 {
						sim.violations = append(sim.violations, fmt.Sprintf("step %d: %d workers available, fewer than the "+
							"4 desired with maxUnavailable 0", sim.step, available))
					}
				}
				g.Expect(sim.violations).To(BeEmpty(), "IBM calls: %v", sim.calls)
				// The end state: the rollout ended, at the base in every zone, with nothing of the cycle left.
				g.Expect(sim.rolledOut()).To(BeTrue(), "not rolled out after a day: %+v; %s", f.pool.Status.Disruption,
					f.upToDate().Message)
				f.step(time.Minute)
				g.Expect(f.ibmPool.SizePerZone).To(Equal(int64(2)))
				for _, z := range sim.zones() {
					g.Expect(sim.live(z)).To(HaveLen(2), "end state: zone %s ends at the base; IBM calls: %v", z, sim.calls)
					g.Expect(sim.pending[z]).To(BeZero())
				}
				f.ended(g)
			})
		}
	}
}

// TestSurgeRolloutEndsAtTheBase is the end state (and the size bound's flow half) over generated rollouts: each draws a
// strategy (maxSurge 1, 2, 50% or 100% per zone; maxUnavailable 0, 1, 2, 25% or 50% of the pool) and a non-empty set of
// due workers (the Automatic policy with those workers a minor behind the control plane), and IBM healthy or with
// failing resizes, and runs the rollout against the simulated IBM pool for at most a day. At every step no zone holds
// more than base + s' workers (s', the resolved maxSurge, at most the most due workers of a zone), IBM is never asked
// for more, no resize goes below a zone's workers, no worker is removed that is neither due nor the cycle's own, and
// the available workers never drop below the desired 4 minus maxUnavailable. At the end (the end state) every due
// worker is deleted, every worker that was not due is still there, no cycle, annotation or token is left, and IBM's
// pool and every zone hold the base.
func TestSurgeRolloutEndsAtTheBase(t *testing.T) {
	surges := []string{"1", "2", "50%", "100%"}
	unavailables := []string{"0", "1", "2", "25%", "50%"}
	old := []string{"w0", "w1", "w2", "w3"}
	rng := rand.New(rand.NewPCG(28, 44)) //nolint:gosec // G404: reproducible test inputs, not security relevant
	for run := range uint64(60) {
		maxSurge, maxUnavailable := surges[rng.IntN(len(surges))], unavailables[rng.IntN(len(unavailables))]
		var due []string
		for len(due) == 0 {
			for _, id := range old {
				if rng.IntN(2) == 0 {
					due = append(due, id)
				}
			}
		}
		failing := rng.IntN(3) == 0
		t.Run(fmt.Sprintf("%d/maxSurge %s, maxUnavailable %s, due %v, failing %t", run, maxSurge, maxUnavailable, due, failing),
			func(t *testing.T) {
				g := NewWithT(t)
				f := newSurgeFixture(t)
				f.pool.Spec.Rollout.After = metav1.Time{}
				f.pool.Spec.Rollout.Strategy = strategyOf(maxSurge, maxUnavailable)
				f.minorBehind(due...)
				resolved, err := ResolveRolloutStrategy(f.pool.Spec.Rollout.Strategy, 2, 2)
				g.Expect(err).NotTo(HaveOccurred())
				mostDue := int64(0)
				for _, zone := range []string{"us-south-1", "us-south-2"} {
					n := int64(0)
					for _, w := range f.workers {
						if w.Zone == zone && slices.Contains(due, w.ID) {
							n++
						}
					}
					mostDue = max(mostDue, n)
				}
				grown := 2 + min(resolved.MaxSurgePerZone, mostDue)
				sim := newIBMSimulation(t, f, run+101)
				sim.due = due
				if failing {
					sim.resize500, sim.resize409, sim.resizeTimeout, sim.appliedAnyway = 0.2, 0.1, 0.1, 0.5
				}
				floor := 4 - int(resolved.MaxUnavailable)
				for sim.step < 24*60 && !sim.rolledOut() {
					sim.tick()
					f.step(time.Minute)
					f.events()
					sim.checkSizeBound(grown)
					if available := sim.available(); available < floor {
						sim.violations = append(sim.violations, fmt.Sprintf("step %d: %d workers available, fewer than the "+
							"4 desired minus maxUnavailable %d", sim.step, available, resolved.MaxUnavailable))
					}
				}
				g.Expect(sim.violations).To(BeEmpty(), "IBM calls: %v", sim.calls)
				g.Expect(sim.rolledOut()).To(BeTrue(), "end state: not rolled out after a day: %+v; %s", f.pool.Status.Disruption,
					f.upToDate().Message)
				f.step(time.Minute)
				g.Expect(f.ibmPool.SizePerZone).To(Equal(int64(2)), "end state: IBM's pool ends at the base")
				for _, z := range sim.zones() {
					g.Expect(sim.live(z)).To(HaveLen(2), "end state: zone %s ends at the base; IBM calls: %v", z, sim.calls)
					g.Expect(sim.pending[z]).To(BeZero())
				}
				for _, id := range old {
					if !slices.Contains(due, id) {
						w := sim.worker(id)
						g.Expect(w).NotTo(BeNil())
						g.Expect(liveWorker(*w)).To(BeTrue(), "end state: %s was not due and stays", id)
					}
				}
				f.ended(g)
			})
	}
}

// TestSurgeCARotationWithWorkersThatNeverJoined runs a CA rotation's replacements through the default strategy (maxSurge
// 1, maxUnavailable 0) against the simulated IBM pool, with both workers of us-south-1 listed by IBM but never joined
// to the workload cluster as a Node (Confirmed by the IKS API team (2026-11-28): IBM's rotate counts every worker it
// lists). The control plane's listing at the rotation's start places them before the cutoff, so an Automatic pool
// replaces them with the other two, and a Manual pool's spec.rollout.after set after the listing does the same. They
// never held capacity, so the availability bound does not wait for them (surgeAvailabilityFloor): without that rule
// the first cycle removes one of them and the second keeps every later choice Blocked in WorkersNotReady for good, and
// with it IBM's rotate. The rollout ends with every old worker removed, at the base, and the available workers never
// drop below the two the pool had.
func TestSurgeCARotationWithWorkersThatNeverJoined(t *testing.T) {
	for _, policy := range []infrav1.WorkerUpdatePolicy{infrav1.WorkerUpdatePolicyAutomatic, infrav1.WorkerUpdatePolicyManual} {
		for seed := uint64(1); seed <= 5; seed++ {
			t.Run(fmt.Sprintf("%s/seed %d", policy, seed), func(t *testing.T) {
				testSurgeCARotationWithWorkersThatNeverJoined(t, policy, seed)
			})
		}
	}
}

// testSurgeCARotationWithWorkersThatNeverJoined is one run of TestSurgeCARotationWithWorkersThatNeverJoined.
//
// Parameters:
//   - t: the test.
//   - policy: the pool's spec.workerUpdates.policy; Manual also sets spec.rollout.after a minute after the control
//     plane's listing of the workers, which replaces the listed workers.
//   - seed: the seed of the simulation's randomness.
func testSurgeCARotationWithWorkersThatNeverJoined(t *testing.T, policy infrav1.WorkerUpdatePolicy, seed uint64) {
	t.Helper()
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Spec.Rollout.After = metav1.Time{}
	f.pool.Spec.WorkerUpdates.Policy = policy
	withCACutoff(f.cp)
	rotation := &f.cp.Status.CertificateAuthority.Rotation
	rotation.Workers = controlplanev1.CertificateAuthorityRotationWorkers{
		ListTime: metav1.NewTime(rotation.ReplaceWorkersCreatedBefore.Add(time.Second)),
		Step:     CARotationStatusCreateInProgress, IDs: []string{"w0", "w1", "w2", "w3"}}
	if policy == infrav1.WorkerUpdatePolicyManual {
		f.pool.Spec.Rollout.After = metav1.NewTime(rotation.Workers.ListTime.Add(time.Minute))
	}
	for _, id := range []string{"w0", "w2"} {
		g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName(id)}})).
			To(Succeed())
	}
	sim := newIBMSimulation(t, f, seed)
	for sim.step < 24*60 && !sim.rolledOut() {
		sim.tick()
		f.step(time.Minute)
		f.events()
		sim.checkSizeBound(3)
		if available := sim.available(); available < 2 {
			sim.violations = append(sim.violations, fmt.Sprintf("step %d: %d workers available, fewer than the 2 the pool "+
				"had (4 desired, 2 never joined, maxUnavailable 0)", sim.step, available))
		}
	}
	g.Expect(sim.violations).To(BeEmpty(), "IBM calls: %v", sim.calls)
	g.Expect(sim.rolledOut()).To(BeTrue(), "not rolled out after a day: %+v; %s", f.pool.Status.Disruption,
		f.upToDate().Message)
	f.step(time.Minute)
	g.Expect(f.ibmPool.SizePerZone).To(Equal(int64(2)))
	for _, z := range sim.zones() {
		g.Expect(sim.live(z)).To(HaveLen(2), "zone %s ends at the base; IBM calls: %v", z, sim.calls)
	}
	f.ended(g)
	g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(HaveValue(BeZero()),
		"no worker IBM created before the cutoff is left, also none without a Node")
}
