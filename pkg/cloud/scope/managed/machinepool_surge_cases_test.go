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
	"net/http"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// The flow tests of the surge path's cases that the verify review of round 3 found unprotected or wrong: a MachinePool
// growth during the refill, the extra removal round and the token, IBM's rate limit, a workload cluster that is not
// connected during a cycle, the documented behaviours no test pinned (each named by the mutation that survived the
// suite), and the edge cases of rs-design section 7 that had only a planner row. They use the edge-case fixture
// (machinepool_surge_edge_test.go): surgeCalls records every resize and removal with what the latest Persist had
// written, and gomock fails a test on any other IBM call, ReplaceWorker included.

// TestMachinePoolScopeSurgeCases runs the flow tests of the surge path's verified cases.
func TestMachinePoolScopeSurgeCases(t *testing.T) {
	// A MachinePool growth during the refill (verify finding 1).
	t.Run("a MachinePool growth during the refill is sent at once, the base raised only with the request", testSurgeRefillGrowthSentAtOnce)
	t.Run("a MachinePool growth after a lost resize back does not inherit its backoff", testSurgeRefillGrowthAfterLostResizeBack)
	t.Run("a MachinePool growth during a cluster-state wait keeps the base until the resize is sent", testSurgeRefillGrowthDuringClusterStateWait)
	t.Run("a resize to a raised base IBM's pool does not show yet is sent again, never reported as done", testSurgeRaisedBaseNotShown)
	// The extra removal round (verify finding 2).
	t.Run("an extra removal round the token holds is recorded only once it starts", testSurgeExtraRoundWaitsForToken)
	// IBM's rate limit (verify finding 3).
	t.Run("a 429 to the growth holds the resend until IBM's Retry-After", testSurgeRateLimitedGrowth)
	t.Run("a 429 to the growth holds a fold of the MachinePool's growth too", testSurgeRateLimitedFold)
	t.Run("a 429 to every growth holds the next cycle until IBM's Retry-After", testSurgeRateLimitedHold)
	t.Run("a 429 to the resize back holds its next request until IBM's Retry-After", testSurgeRateLimitedResizeBack)
	// A workload cluster that is not connected during a cycle (verify finding 5).
	t.Run("a workload cluster lost before IBM shows the growth drops nothing", testSurgeDisconnectBeforeGrowth)
	t.Run("a workload cluster lost for one reconcile after the growth gives nothing back", testSurgeDisconnectAfterGrowth)
	t.Run("a workload cluster lost past SurgeReadyDeadline gives nothing back", testSurgeDisconnectPastDeadline)
	t.Run("a workload cluster lost during the drain holds the removal without an IBM call", testSurgeDisconnectDuringDrain)
	t.Run("a workload cluster lost during the refill says so and ends at the deadline", testSurgeDisconnectDuringRefill)
	// Documented behaviours no test pinned (verify finding 6).
	t.Run("an answered growth after a lost answer clears lastResizeError at once", testSurgeAnsweredGrowthClearsLostAnswer)
	t.Run("removedWorkers and completedCycles keep the last rollout's counts until the next one begins", testSurgeCountsOfTheLastRollout)
	t.Run("IBM's autoscaler switched on mid-cycle ends the cycle without a resize", testSurgeAutoscalerTookOver)
	t.Run("a completed cycle clears an expired hold, so the next refusal starts at attempt 1", testSurgeCompletedCycleClearsHold)
	t.Run("the in-place path with maxUnavailable 2 replaces a worker of each zone at once", testSurgeInPlaceMaxUnavailableTwo)
	t.Run("the in-place path with ConcurrentReplacesAllowed off replaces one worker and says so", testSurgeInPlaceBatchesSwitchedOff)
	t.Run("IBM's pool above the grown size holds the cycle and releases the token", testSurgeHoldStepReleasesToken)
	// rs-design section 7 at flow level (verify finding 7).
	t.Run("surge workers on an older fix pack are given back and held until IBM lists another version", testSurgeNotAppliedFlow)
	t.Run("maxSurge 0 after IBM took the growth gives the new workers back, then replaces in place", testSurgeMaxSurgeZeroWhileSurging)
	t.Run("maxSurge 0 after the victims were chosen lets the cycle run to its end", testSurgeMaxSurgeZeroAfterVictimsChosen)
	t.Run("a MachinePool shrink during a cycle waits until the cycle ends at its base", testSurgeShrinkDuringCycle)
	t.Run("a 1-worker single-zone pool goes 1, 2, 1", testSurgeSingleWorkerPool)
	t.Run("a listed surge worker still provisioning at the deadline is given back with IBM's message", testSurgeStuckListedWorker)
	// A give-back of an address-starved worker next to a Ready one (completeB review round 1, D-r3rs-55).
	t.Run("a give-back of a worker IBM keeps pending removes it and ends the cycle", testSurgeStuckGiveBackRemovesPending)
	t.Run("a give-back waits for its own changing worker only until SurgeReadyDeadline", testSurgeGiveBackWaitsUntilDeadline)
	t.Run("an autoscaled pool with the default strategy holds every rollout", testSurgeAutoscaledPool)
	t.Run("a zone without a due worker gives back its own new worker, which is not counted", testSurgeZoneWithoutDue)
	t.Run("another pool that took the token while the cycle was blocked holds it with nothing drained", testSurgeOtherPoolTookToken)
	t.Run("an operating system change is rolled out through the surge", testSurgeOperatingSystemChange)
	t.Run("a surge worker on the old operating system is given back as SurgeNotApplied", testSurgeOperatingSystemNotApplied)
	// The cycle numbering between cycles and a growth IBM applied without an answer (completion part A review round 1).
	t.Run("a workload cluster lost between two cycles keeps the counts and the next cycle's number", testSurgeDisconnectBetweenCycles)
	t.Run("every wait before the next cycle names the cycles so far and the next one", testSurgeWaitBetweenCycles)
	t.Run("a growth IBM applied although its answer was lost gets its SurgeRequested event", testSurgeLostGrowthAnswerShown)
	// A rollout whose due workers first appear while a scale-down is in flight (completeA review round 2).
	t.Run("a rollout that begins during a scale-down restarts the counts, its first cycle is cycle 1", testSurgeRolloutBeginsDuringScaleDown)
}

// refillWithExtra drives a cycle with maxUnavailable 1 through its growth and its removal of w0, w1 and the extra w2,
// lets IBM list them deleted, and returns once the resize back to 2 was sent. IBM's pool then shows it and starts to
// re-create the extra's worker as w6 in us-south-1, still provisioning.
func (f *rolloutFixture) refillWithExtra(calls *surgeCalls) {
	f.t.Helper()
	g := NewWithT(f.t)
	f.withStrategy("1", "1")
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w2"}))
	f.workers = withState(f.workers, WorkerStateDeleted, calls.removes()...)
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.workers = append(f.workers, poolWorker("w6", "us-south-1", "provisioning", "normal"))
}

// addNode creates the Node of the listed worker id, created and Ready since readySince.
//
// Parameters:
//   - id: the worker.
//   - readySince: the Node's creation time and the start of its Ready condition.
func (f *rolloutFixture) addNode(id string, readySince time.Time) {
	f.t.Helper()
	node := victimNode("node-"+id, id)
	node.CreationTimestamp = metav1.NewTime(readySince)
	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readySince)
	NewWithT(f.t).Expect(f.workload.Create(context.Background(), node)).To(Succeed())
}

// setClusterState sets the control plane's status.state in the management cluster, which every later reconcile reads.
//
// Parameters:
//   - state: IBM's cluster state.
func (f *rolloutFixture) setClusterState(state string) {
	f.t.Helper()
	g := NewWithT(f.t)
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	g.Expect(f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.cp), cp)).To(Succeed())
	cp.Status.State = state
	g.Expect(f.mgmt.Update(context.Background(), cp)).To(Succeed())
	f.cp.Status.State = state
}

// updateControlPlane applies change to the control plane in the management cluster, which every later reconcile reads,
// and to the fixture's copy.
//
// Parameters:
//   - change: the change, applied to both.
func (f *rolloutFixture) updateControlPlane(change func(cp *controlplanev1.IBMCloudManagedControlPlane)) {
	f.t.Helper()
	g := NewWithT(f.t)
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	g.Expect(f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.cp), cp)).To(Succeed())
	change(cp)
	g.Expect(f.mgmt.Update(context.Background(), cp)).To(Succeed())
	change(f.cp)
}

// testSurgeRefillGrowthSentAtOnce (verify finding 1): the MachinePool grows to 3 per zone a minute after IBM's pool
// showed the resize back. The cycle resizes to 3 once DisruptionSettleDelay has passed since its resize back, not after
// the refill's deadline; the reconciles that only wait persist the old base, so the next one still sees the growth, and
// the base is raised in the persist before the request. Once IBM's pool shows 3 and refills the zones, the cycle ends
// at 3, with the token held until then.
func testSurgeRefillGrowthSentAtOnce(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.refillWithExtra(calls)
	resizedBack := calls.last(t).at
	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))

	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "not before DisruptionSettleDelay after the resize back")
	g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)), "a reconcile that waits keeps the base")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSettlingPoolSize)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("asking IBM for 3 workers per zone"))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("back at 3"))

	f.stepUntil(time.Minute, 3, func() bool { return len(calls.resizes()) == 3 })
	growth := calls.last(t)
	g.Expect(growth.size).To(Equal(int64(3)))
	g.Expect(growth.at).To(Equal(resizedBack.Add(DisruptionSettleDelay)))
	g.Expect(growth.persisted.disruption.Surge.BaseSizePerZone).To(Equal(int32(3)), "raised in the persist before the request")
	g.Expect(growth.persisted.disruption.Surge.ResizeBackRequests).To(Equal(int32(1)), "a new size counts its own requests")
	g.Expect(growth.persisted.annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"baseSizePerZone":3`))
	g.Expect(f.lease()).NotTo(BeNil())

	// IBM shows 3 and refills both zones; the cycle ends at 3.
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.workers = withState(f.workers, WorkerStateDeployed, "w6")
	f.addNode("w6", f.clock.Now())
	f.addWorker("w7", "us-south-1", f.clock.Now())
	f.addWorker("w8", "us-south-2", f.clock.Now())
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted rolling update cycle 1 of pool workers is back at 3 workers per zone")))
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2, 3}))
}

// testSurgeRefillGrowthAfterLostResizeBack (verify finding 1): the first resize back gets a 500 and the second is shown,
// so the resize back has sent 2 requests; the MachinePool grows 4 minutes after the second. The resize to 3 is a new
// size and does not wait for the 6 minutes the third request for 2 would have: it is sent on the next reconcile.
func testSurgeRefillGrowthAfterLostResizeBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.withStrategy("1", "1")
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 3 })
	f.workers = withState(f.workers, WorkerStateDeleted, calls.removes()...)
	calls.refuseResize = internalError()
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	calls.refuseResize = nil
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2, 2}))
	second := calls.last(t).at
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.workers = append(f.workers, poolWorker("w6", "us-south-1", "provisioning", "normal"))
	for f.clock.Now().Before(second.Add(4 * time.Minute)) {
		f.step(time.Minute)
	}
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))
	g.Expect(f.pool.Status.Disruption.Surge.ResizeBackRequests).To(Equal(int32(2)))
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	grewAt := f.clock.Now()
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2, 2, 3}))
	g.Expect(calls.last(t).at.Sub(grewAt)).To(Equal(time.Minute))
	g.Expect(calls.last(t).persisted.disruption.Surge.ResizeBackRequests).To(Equal(int32(1)))
}

// testSurgeRefillGrowthDuringClusterStateWait (verify finding 1): the MachinePool grows while a cluster state that
// allows no pool mutation holds the cycle in WaitingForReplacement. The wait never raises the base and never reports
// the pool at 3; once the state allows, the resize to 3 is sent at once.
func testSurgeRefillGrowthDuringClusterStateWait(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.refillWithExtra(calls)
	f.step(time.Minute)
	f.setClusterState("unsupported")
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	for range 10 {
		f.step(time.Minute)
		g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)), "the base waits for the request")
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForClusterState)))
	}
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.setClusterState("normal")
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2, 3}), "sent once the state allows")
	g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
}

// testSurgeRaisedBaseNotShown (verify finding 1): the resize to a raised base is sent and IBM's pool still asks for 2.
// The refill wait never reports the pool back at 3: the cycle waits as SettlingPoolSize and sends the size again after
// the backoff of that size.
func testSurgeRaisedBaseNotShown(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.refillWithExtra(calls)
	f.step(time.Minute)
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.stepUntil(time.Minute, 4, func() bool { return len(calls.resizes()) == 3 })
	sent := calls.last(t).at
	for range 2 {
		f.step(time.Minute)
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSettlingPoolSize)))
		g.Expect(f.upToDate().Message).NotTo(ContainSubstring("back at 3"))
	}
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM's pool does not show the resize back to 3 workers per zone after 1 request"))
	f.stepUntil(time.Minute, 3, func() bool { return len(calls.resizes()) == 4 })
	g.Expect(calls.last(t).size).To(Equal(int64(3)))
	g.Expect(calls.last(t).at).To(Equal(sent.Add(DisruptionSettleDelay)))
}

// testSurgeExtraRoundWaitsForToken (verify finding 2): four resize back requests IBM answers with a 500 release the
// token (D-r3rs-27), another pool takes it, and IBM adds w6, the cycle's own by its ID, to us-south-1. The extra round
// waits for the token and is not recorded meanwhile; once the other pool released the token, the round runs: w6 is
// removed by name and the round is recorded with its victims.
func testSurgeExtraRoundWaitsForToken(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	calls.refuseResize = internalError()
	f.stepUntil(time.Minute, 60, func() bool { return len(calls.resizes()) == 5 })
	f.step(time.Minute)
	g.Expect(f.lease()).To(BeNil(), "released after four resize back requests")

	calls.refuseResize = nil
	g.Expect(f.mgmt.Create(context.Background(), heldLease("IBMCloudManagedMachinePool/default/other"))).To(Succeed())
	f.addWorker("w6", "us-south-1", f.clock.Now())
	for range 3 {
		f.step(time.Minute)
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForDisruptionToken)))
		g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(BeZero(), "a round the token holds has not run")
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(BeEmpty())
	}
	g.Expect(f.mgmt.Delete(context.Background(), f.lease())).To(Succeed())
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6"}))
	g.Expect(calls.last(t).persisted.disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	g.Expect(calls.last(t).persisted.disruption.WorkerIDs).To(Equal([]string{"w6"}))
	g.Expect(calls.resizes()).To(HaveLen(5), "no resize above the base")
	f.workers = withState(f.workers, WorkerStateDeleted, "w6")
	f.stepUntil(time.Minute, 90, func() bool { return len(calls.resizes()) == 6 })
	g.Expect(calls.last(t).size).To(Equal(int64(2)))
}

// rateLimited is IBM's 429 to a resize with a Retry-After of after.
func rateLimited(after time.Duration) *kubernetesservice.APIError {
	return &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusTooManyRequests,
		Code: "E429", Description: "Too many requests", RetryAfter: after}
}

// testSurgeRateLimitedGrowth (verify finding 3): IBM answers the growth with a 429 and a Retry-After of 10 minutes. The
// status write of that reconcile triggers the next one and the waits requeue every 30 seconds, but the same size is
// sent again only at the Retry-After, which status.disruption.surge.rateLimitRetryTime records and the condition names.
// The answered resend lifts it.
func testSurgeRateLimitedGrowth(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = rateLimited(10 * time.Minute)
	g.Expect(f.step(0)).To(Equal(RateLimited(10 * time.Minute)))
	g.Expect(f.pool.Status.Disruption.Surge.RateLimitRetryTime).To(Equal(metav1.NewTime(poolTestNow.Add(10 * time.Minute))))
	calls.refuseResize = nil
	for range 19 {
		f.step(30 * time.Second)
	}
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "nothing before IBM's Retry-After")
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM sends the same size again at 2026-11-16T12:10:00Z"))
	f.step(30 * time.Second)
	g.Expect(resizeTimes(calls)).To(Equal([]time.Time{poolTestNow, poolTestNow.Add(10 * time.Minute)}))
	g.Expect(f.pool.Status.Disruption.Surge.RateLimitRetryTime.IsZero()).To(BeTrue(), "the answered request lifts it")
	g.Expect(f.pool.Status.Disruption.Surge.ResizeRequests).To(Equal(int32(1)))
}

// testSurgeRateLimitedFold (verify finding 3): the MachinePool grows while IBM's 429 to the growth holds the next
// request; the fold waits for the Retry-After too, then sends the new size.
func testSurgeRateLimitedFold(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = rateLimited(10 * time.Minute)
	f.step(0)
	calls.refuseResize = nil
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM folds them into the rolling update cycle of pool workers at " +
		"2026-11-16T12:10:00Z, when IBM's rate limit (HTTP 429)"))
	g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)))
	f.step(9 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4}))
	g.Expect(calls.last(t).persisted.disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
}

// testSurgeRateLimitedHold (verify finding 3): every growth request gets a 429 with a Retry-After of 10 minutes. The
// requests are 10 minutes apart, and after the fourth the cycle ends with SurgeRefused, its retry not before IBM's
// Retry-After to the last request, although the hold's own backoff (3 minutes at attempt 1) would come sooner.
func testSurgeRateLimitedHold(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = rateLimited(10 * time.Minute)
	f.step(0)
	f.stepUntil(time.Minute, 40, func() bool { return f.pool.Status.Disruption.Operation == "" })
	g.Expect(resizeTimes(calls)).To(Equal([]time.Time{poolTestNow, poolTestNow.Add(10 * time.Minute),
		poolTestNow.Add(20 * time.Minute), poolTestNow.Add(30 * time.Minute)}))
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))
	g.Expect(hold.Attempts).To(Equal(int32(1)))
	g.Expect(hold.RetryTime.Time).To(Equal(poolTestNow.Add(40*time.Minute)), "IBM's Retry-After, not the 3-minute backoff")
	g.Expect(hold.Message).To(ContainSubstring("HTTP 429"))
}

// testSurgeRateLimitedResizeBack (verify finding 3): IBM answers the resize back with a 429 and a Retry-After of 20
// minutes. The second request waits for it, not for the 3 minutes of the resize back's own backoff.
func testSurgeRateLimitedResizeBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	calls.refuseResize = rateLimited(20 * time.Minute)
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	first := calls.last(t).at
	g.Expect(f.pool.Status.Disruption.Surge.RateLimitRetryTime.Time).To(Equal(first.Add(20 * time.Minute)))
	calls.refuseResize = nil
	f.stepUntil(time.Minute, 30, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(calls.last(t).at).To(Equal(first.Add(20 * time.Minute)))
}

// disconnect makes the workload cluster unreachable from the next reconcile on and returns its ClusterCache, for the
// reconnect.
func (f *rolloutFixture) disconnect() clustercache.ClusterCache {
	connected := f.clusterCache
	f.setClusterCache(clustercache.NewFakeEmptyClusterCache())
	return connected
}

// testSurgeDisconnectBeforeGrowth (verify finding 5): the workload cluster is not connected while IBM does not show
// the growth yet. Nothing can date the Nodes, so the due list is empty, which is no sign that the rollout is over: the
// cycle is not dropped, its growth is sent again with the same size, and once IBM shows it and the workload cluster is
// back, the due workers w0 and w1 are removed.
func testSurgeDisconnectBeforeGrowth(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.step(0)
	connected := f.disconnect()
	for range 4 {
		f.step(time.Minute)
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	}
	g.Expect(calls.resizes()).To(Equal([]int64{3, 3}), "sent again, never dropped")
	g.Expect(f.lease()).NotTo(BeNil())
	f.setClusterCache(connected)
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, f.clock.Now())
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeDisconnectAfterGrowth (verify finding 5): IBM took the growth and w4, w5 are provisioning when the workload
// cluster is unreachable for one reconcile. The cycle waits in Surging, says why without counting "0 due workers",
// and after the reconnect removes the due workers w0 and w1, never its own new ones.
func testSurgeDisconnectAfterGrowth(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.step(0)
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers("provisioning", time.Time{})
	f.step(time.Minute)
	connected := f.disconnect()
	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "nothing given back")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the planned victims are kept")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the workload cluster is not connected"))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("0 due workers"))
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}))
	f.setClusterCache(connected)
	f.workers = f.workers[:len(f.workers)-2]
	f.addSurgeWorkers(WorkerStateDeployed, f.clock.Now())
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "the due workers, never the cycle's new ones")
}

// testSurgeDisconnectPastDeadline (verify finding 6, M12): the workload cluster stays unreachable past
// SurgeReadyDeadline after IBM took the growth. Without it no Node can be read Ready, which is no proof that IBM is
// stuck: no give-back, no hold, the cycle keeps waiting in Surging (no other pool can drain meanwhile either). Once the
// workload cluster is back and the new Nodes are Ready, the due workers are removed.
func testSurgeDisconnectPastDeadline(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	connected := f.disconnect()
	f.step(time.Minute)
	f.step(SurgeReadyDeadline)
	f.step(time.Hour)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}), "no SurgeWorkerStuck")
	g.Expect(calls.removes()).To(BeEmpty())
	g.Expect(f.upToDate().Message).To(ContainSubstring("the workload cluster is not connected, so CAPIBM cannot read whether the new Nodes are Ready"))
	g.Expect(f.lease()).NotTo(BeNil())
	f.setClusterCache(connected)
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeDisconnectDuringDrain (verify finding 5): the workload cluster is lost while the victims w0 and w1 are
// drained. The removal keeps its victims, the phase and the token and makes no IBM call, saying that neither the due
// list nor the availability bound can be read; after the reconnect it removes them.
func testSurgeDisconnectDuringDrain(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	connected := f.disconnect()
	for range 5 {
		f.step(time.Minute)
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	}
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM can read neither whether workers w0, w1 are still due"))
	g.Expect(calls.removes()).To(BeEmpty())
	g.Expect(f.lease()).NotTo(BeNil())
	f.setClusterCache(connected)
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeDisconnectDuringRefill (verify finding 5): the workload cluster is lost while the cycle waits after its
// resize back for w6, the worker IBM re-creates for the extra w2. Without it none of the cycle's workers can be read
// available; the wait says so and, as any refill, ends at SurgeReadyDeadline with SurgeRefillIncomplete and the token
// released.
func testSurgeDisconnectDuringRefill(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.refillWithExtra(calls)
	f.workers = withState(f.workers, WorkerStateDeployed, "w6")
	f.disconnect()
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForReplacement)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for the cycle's workers w4, w5, w6 to be deployed, healthy and " +
		"Ready for spec.template.spec.minReadySeconds; the workload cluster is not connected, so CAPIBM cannot read whether " +
		"their Nodes are Ready"))
	f.step(SurgeReadyDeadline)
	f.ended(g)
	g.Expect(f.warnings(EventSurgeRefillIncomplete)).To(Equal(1))
}

// testSurgeAnsweredGrowthClearsLostAnswer (verify finding 6, M5): IBM answers the first growth with a 500 and the
// resend with a 2xx while its pool does not show the size yet. lastResizeError is cleared by the answered request, at
// once, not only when the growth ends, so the condition stops repeating an answer that is no longer IBM's latest.
func testSurgeAnsweredGrowthClearsLostAnswer(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = internalError()
	f.step(0)
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(Equal("HTTP 500, code E0000: Internal error"))
	calls.refuseResize = nil
	f.stepUntil(time.Minute, 4, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(BeEmpty())
	f.step(time.Minute)
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("HTTP 500"))
}

// testSurgeCountsOfTheLastRollout (verify finding 6, M14; completion part A review round 1, finding 4):
// status.rollout.removedWorkers and completedCycles count the latest rollout. Only w0 and w1 are due, and one cycle
// removes them; once the rollout has ended the counts stay (2 removed, 1 cycle) with dueWorkers 0 on every later
// reconcile, so that the status shows what the last rollout did. A new rollout (spec.rollout.after moved past every
// Node) restarts them in its first reconcile, before its first cycle, which is cycle 1 again.
func testSurgeCountsOfTheLastRollout(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(2))))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	for range 3 {
		f.step(time.Minute)
		g.Expect(f.pool.Status.Rollout.DueWorkers).To(HaveValue(BeZero()))
		g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(2))), "the count of the rollout that has ended")
		g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(Equal(int32(1))))
		g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
	}

	f.events()
	f.pool.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.step(time.Second)
	g.Expect(f.pool.Status.Rollout.DueWorkers).To(HaveValue(Equal(int32(4))))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "a new rollout restarts the counts")
	g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(BeZero()))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("so far"), "no cycle of the new rollout ran yet")
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(f.pool.Status.Disruption.Surge.Cycle).To(Equal(int32(1)), "the new rollout's first cycle")
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Normal SurgeRequested"), HaveSuffix("(cycle 1)"))))
}

// testSurgeDisconnectBetweenCycles (completion part A review round 1, finding 1): the workload cluster is not connected
// for one reconcile between two cycles of a rollout through spec.rollout.after. Nothing can date the Nodes then, so the
// summary has no due worker, which is no sign that the rollout ended: status.rollout keeps the last count of due
// workers, the removed workers and the cycles, and once the workload cluster is back the next cycle is cycle 2, in its
// record, its messages and its SurgeRequested event.
func testSurgeDisconnectBetweenCycles(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.stepUntil(20*time.Second, 20, func() bool { return len(calls.removes()) == 2 })
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.stepUntil(time.Minute, 5, func() bool { return f.pool.Status.Disruption.Operation == "" })
	kept := infrav1.PoolRolloutStatus{MaxSurgePerZone: ptr.To[int32](1), MaxUnavailable: ptr.To[int32](0),
		DueWorkers: ptr.To[int32](2), SurgeWorkers: ptr.To[int32](0), RemovedWorkers: ptr.To[int32](2),
		CompletedCycles: ptr.To[int32](1)}
	g.Expect(f.pool.Status.Rollout).To(Equal(kept))

	connected := f.disconnect()
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	g.Expect(f.pool.Status.Rollout).To(Equal(kept), "a reconcile that cannot date the Nodes changes no count")
	f.setClusterCache(connected)
	f.events()
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(f.pool.Status.Disruption.Surge.Cycle).To(Equal(int32(2)), "the second cycle of the rollout")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 2 (replaced 2 of 4): "))
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Normal SurgeRequested"), HaveSuffix("(cycle 2)"))))
}

// testSurgeWaitBetweenCycles (completion part A review round 1, finding 3): the reconcile that ends cycle 1 reports
// RollingOut with the cycles so far and the next cycle's number, and every wait of the surge path before cycle 2 starts
// (here the settle delay after the cycle's removal) keeps both in its message, until cycle 2 begins.
func testSurgeWaitBetweenCycles(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.stepUntil(20*time.Second, 20, func() bool { return len(calls.removes()) == 2 })
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.stepUntil(time.Minute, 5, func() bool { return f.pool.Status.Disruption.Operation == "" })
	g.Expect(f.upToDate().Message).To(Equal("replaced 2 of 4; 1 rolling update cycle so far (maxSurge 1 per zone, " +
		"maxUnavailable 0); cycle 2 starts once the cluster has settled"))
	f.step(30 * time.Second)
	g.Expect(f.pool.Status.Disruption.Operation).To(BeEmpty(), "cycle 2 waits for the settle delay")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, replaced 2 of 4; 1 rolling update cycle " +
		"so far; cycle 2 waits: "))
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 2 (replaced 2 of 4): "))
}

// testSurgeLostGrowthAnswerShown (completion part A review round 1, finding 2): IBM answers the cycle's growth with a
// 500 but applies it. sendGrowth emits no SurgeRequested for an answer that does not say whether IBM took the request,
// so the reconcile that sees IBM's pool at the grown size emits it, with the cycle's number and IBM's lost answer, and
// clears status.disruption.surge.lastResizeError; the later reconciles emit none, and the cycle goes on (removes the due
// workers w0 and w1). Every cycle of the rollout so has a SurgeRequested event, which the e2e check reads.
func testSurgeLostGrowthAnswerShown(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = internalError()
	f.step(0)
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(Equal("HTTP 500, code E0000: Internal error"))
	g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Normal SurgeRequested")), "IBM's answer did not say it took it")
	calls.refuseResize = nil
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.step(20 * time.Second)
	g.Expect(f.events()).To(ContainElement("Normal SurgeRequested asked IBM to grow pool workers to 3 workers per zone for " +
		"the rolling update of workers w0, w1, w2 and 1 more (cycle 1); IBM's pool shows the size, although IBM's answer " +
		"did not say whether it took the request (HTTP 500, code E0000: Internal error)"))
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(BeEmpty())
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "nothing sent again: IBM's pool shows the size")
	var later []string
	for range 20 {
		if len(calls.removes()) == 2 {
			break
		}
		f.step(20 * time.Second)
		later = append(later, f.events()...)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	g.Expect(later).NotTo(ContainElement(HavePrefix("Normal SurgeRequested")), "one event for the growth")
}

// testSurgeRolloutBeginsDuringScaleDown (completeA review round 2): a rollout of w0 and w1 ends with 2 removed in 1
// cycle. The owner then lowers the MachinePool to 1 worker per zone, and once the scale-down is in flight sets a new
// spec.rollout.after, so the new rollout's due workers first appear during the scale-down and its reconciles publish
// them. The rollout begins there: removedWorkers and completedCycles restart in that reconcile, stay 0 through the
// scale-down, and the rollout's first cycle after it is cycle 1, in its record, its message and its SurgeRequested
// event. With the restart held back by the scale-down, the count above 0 published during it hid the start from every
// later reconcile, and the first cycle was cycle 2.
func testSurgeRolloutBeginsDuringScaleDown(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	f.step(time.Minute)
	last := f.pool.Status.Rollout
	g.Expect(last.DueWorkers).To(HaveValue(BeZero()))
	g.Expect(last.RemovedWorkers).To(HaveValue(Equal(int32(2))), "the rollout that ended")
	g.Expect(last.CompletedCycles).To(HaveValue(Equal(int32(1))))

	f.machinePool.Spec.Replicas = ptr.To[int32](2)
	f.stepUntil(time.Minute, 10, func() bool {
		return f.pool.Status.Disruption.Operation == infrav1.WorkerDisruptionOperationScaleDown
	})
	f.pool.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.step(time.Second)
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationScaleDown), "still scaling down")
	g.Expect(f.pool.Status.Rollout.DueWorkers).To(HaveValue(Equal(int32(4))))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "the new rollout begins during the scale-down")
	g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(BeZero()))

	// IBM removes the scale-down's victims by name, then shows the resize to 1 per zone.
	before := len(calls.removes())
	f.stepUntil(20*time.Second, 30, func() bool { return len(calls.removes()) == before+2 })
	f.workers = withState(f.workers, WorkerStateDeleted, calls.removes()[before:]...)
	resizes := len(calls.resizes())
	f.stepUntil(time.Minute, 30, func() bool { return len(calls.resizes()) > resizes })
	g.Expect(calls.resizes()[resizes:]).To(Equal([]int64{1}), "the scale-down's resize to the size its zones hold")
	f.ibmPool = ibmPool("workers", 1, "us-south-1", "us-south-2")
	f.stepUntil(time.Minute, 30, func() bool {
		return f.pool.Status.Disruption.Operation != infrav1.WorkerDisruptionOperationScaleDown
	})
	g.Expect(f.pool.Status.Rollout.DueWorkers).To(HaveValue(Equal(int32(2))))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "the scale-down counts nothing")
	g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(BeZero()))

	f.events()
	growths := len(calls.resizes())
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) > growths })
	g.Expect(calls.resizes()[growths:]).To(Equal([]int64{2}), "the new rollout's growth")
	g.Expect(f.pool.Status.Disruption.Surge.Cycle).To(Equal(int32(1)), "the new rollout's first cycle")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 2): "))
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Normal SurgeRequested"), HaveSuffix("(cycle 1)"))))
}

// testSurgeAutoscalerTookOver (verify finding 6, M17): IBM's cluster autoscaler is switched on for the pool after the
// cycle removed its victims. The cycle does not resize a pool IBM's autoscaler owns: it ends without a resize back and
// releases the token.
func testSurgeAutoscalerTookOver(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.ibmPool.AutoscaleEnabled = true
	f.step(DisruptionSettleDelay)
	f.ended(g)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize of a pool IBM's autoscaler owns")
}

// testSurgeCompletedCycleClearsHold (verify finding 6, M37): a SurgeRefused hold of 3 attempts has expired; the next
// cycle removes due workers and completes, which clears the hold, so a refusal after it starts again at attempt 1
// with the 3-minute backoff instead of continuing from the old count.
func testSurgeCompletedCycleClearsHold(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Status.Rollout.SurgeHold = infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeRefused, Attempts: 3,
		InputsHash: SurgeInputsHash(f.pool.Spec), LastAttemptTime: metav1.NewTime(poolTestNow.Add(-time.Hour)),
		RetryTime: metav1.NewTime(poolTestNow.Add(-time.Minute)), Message: "IBM refused to grow the pool"}
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}), "a cycle that removed due workers clears the hold")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)

	calls.refuseResize = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusBadRequest,
		Code: "E3d61", Description: "The worker quota of the account is reached."}
	f.stepUntil(time.Minute, 10, func() bool { return f.pool.Status.Rollout.SurgeHold.Reason != "" })
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Attempts).To(Equal(int32(1)))
	g.Expect(hold.RetryTime.Time).To(Equal(hold.LastAttemptTime.Add(DisruptionSettleDelay)))
}

// testSurgeInPlaceMaxUnavailableTwo (completion part B, D-r3rs-46; replaces D-r3rs-2): maxSurge 0 with maxUnavailable 2
// replaces two due workers at once in place, one of each zone (PickReplacementBatch), with one ReplaceWorker each in
// the same reconcile, as IBM took two concurrent replaceWorker calls on one pool (ConcurrentReplacesAllowed), and no
// message names a limit any more.
func testSurgeInPlaceMaxUnavailableTwo(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.withStrategy("0", "2")
	var replaced []string
	f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any(), true).DoAndReturn(
		func(_ context.Context, _, _, id string, _ bool) error { replaced = append(replaced, id); return nil }).AnyTimes()
	for range 8 {
		f.step(20 * time.Second)
		g.Expect(f.upToDate().Message).NotTo(ContainSubstring("one worker at a time"))
	}
	g.Expect(replaced).To(Equal([]string{"w0", "w1"}), "a worker of each zone, in one call")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.pool.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(2))))
}

// testSurgeInPlaceBatchesSwitchedOff (verify finding 6, M41; ConcurrentReplacesAllowed's fallback): with the batches
// switched off, maxSurge 0 with maxUnavailable 2 replaces one worker at a time in place, and WorkersUpToDate names the
// limit on every message of the replace.
func testSurgeInPlaceBatchesSwitchedOff(t *testing.T) {
	g := NewWithT(t)
	concurrentReplacesAllowed = false
	t.Cleanup(func() { concurrentReplacesAllowed = ConcurrentReplacesAllowed })
	f := newSurgeFixture(t)
	f.withStrategy("0", "2")
	var replaced []string
	f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any(), true).DoAndReturn(
		func(_ context.Context, _, _, id string, _ bool) error { replaced = append(replaced, id); return nil }).AnyTimes()
	noted := 0
	for range 8 {
		f.step(20 * time.Second)
		if strings.Contains(f.upToDate().Message, "in place one worker at a time whatever maxUnavailable says") {
			noted++
		}
	}
	g.Expect(replaced).To(Equal([]string{"w0"}), "one at a time")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(noted).To(Equal(8), "every message of the replace names the limit")
	g.Expect(f.pool.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(2))))
}

// testSurgeHoldStepReleasesToken (verify finding 6, M47): IBM's pool asks for 4 workers per zone, more than the cycle's
// grown size of 3, which no record explains. The cycle holds with WaitingForPoolSize, makes no IBM call and releases
// the Cluster's token, which a wait for a person must not keep.
func testSurgeHoldStepReleasesToken(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.step(0)
	g.Expect(f.lease()).NotTo(BeNil())
	f.ibmPool = ibmPool("workers", 4, "us-south-1", "us-south-2")
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForPoolSize)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("asks for 4 workers per zone, which neither the cycle's base 2 nor its grown size 3 is"))
	g.Expect(f.lease()).To(BeNil(), "the hold releases the token")
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "the record is kept")
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
}

// testSurgeNotAppliedFlow (verify finding 7; rs-design 7.13): under Manual through spec.rollout.after, IBM creates the
// surge workers on 1.36.5_1540 although it listed 1.36.6_1550 as the newest when the cycle began. The cycle gives them
// back, holds SurgeNotApplied, and starts no new cycle while that version stays the newest, also across CAPIBM's own
// spec writes (generation bumps); once IBM lists another newest version, the next cycle starts.
func testSurgeNotAppliedFlow(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Status.TargetWorkerVersion = "1.36.6_1550"
	for i := range f.workers {
		if f.workers[i].PoolID == poolTestPoolID {
			f.workers[i].KubeVersionTarget = "1.36.6_1550"
		}
	}
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	for _, id := range []string{"w4", "w5"} {
		f.setWorker(id, func(w *kubernetesservice.Worker) {
			w.KubeVersionActual, w.KubeVersionTarget = "1.36.5_1540", "1.36.5_1540"
		})
	}
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeNotApplied))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Version).To(Equal("1.36.6_1550"))
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the cycle's own workers, never a due one")
	f.workers = withState(f.workers, WorkerStateDeleted, "w4", "w5")
	f.stepUntil(time.Minute, 8, func() bool { return len(calls.resizes()) == 2 })
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	f.pool.Generation += 3
	for range 10 {
		f.step(30 * time.Minute)
	}
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "no new cycle while the hold lasts")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurgeNotApplied)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM starts no surge until IBM lists another newest worker version than 1.36.6_1550"))

	f.pool.Status.TargetWorkerVersion = "1.36.6_1560"
	for i := range f.workers {
		if f.workers[i].PoolID == poolTestPoolID {
			f.workers[i].KubeVersionTarget = "1.36.6_1560"
		}
	}
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2, 3}), "another newest version ends the hold")
}

// testSurgeMaxSurgeZeroWhileSurging (verify finding 7; rs-design 7.3): the owner sets maxSurge 0 and maxUnavailable 1
// while the cycle waits for its new workers after IBM took the growth. The cycle gives its own workers back (no due
// worker touched), resizes back and ends without a hold; then the in-place path replaces w0.
func testSurgeMaxSurgeZeroWhileSurging(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	var replaced []string
	f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any(), true).DoAndReturn(
		func(_ context.Context, _, _, id string, _ bool) error { replaced = append(replaced, id); return nil }).AnyTimes()
	f.step(0)
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers("provisioning", time.Time{})
	f.step(time.Minute)
	f.withStrategy("0", "1")
	f.workers = f.workers[:len(f.workers)-2]
	f.addSurgeWorkers(WorkerStateDeployed, f.clock.Now())
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}))
	g.Expect(replaced).To(BeEmpty())
	f.workers = withState(f.workers, WorkerStateDeleted, "w4", "w5")
	f.stepUntil(time.Minute, 8, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}), "the owner's choice is no failure")
	f.stepUntil(time.Minute, 12, func() bool { return len(replaced) > 0 })
	g.Expect(replaced).To(Equal([]string{"w0"}))
}

// testSurgeMaxSurgeZeroAfterVictimsChosen (verify finding 7; rs-design 7.3): maxSurge set to 0 once the victims are
// chosen and drained does not undo the cycle: it removes w0 and w1 by name and replaces nothing in place.
func testSurgeMaxSurgeZeroAfterVictimsChosen(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	f.withStrategy("0", "1")
	f.stepUntil(20*time.Second, 8, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeShrinkDuringCycle (verify finding 7; rs-design 7.9): the MachinePool shrinks to 1 per zone after IBM took
// the growth. The cycle completes at its base of 2 (it removes only due workers or its own), and only then may the
// normal scale-down apply the new size.
func testSurgeShrinkDuringCycle(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.machinePool.Spec.Replicas = ptr.To[int32](2)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 8, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "the cycle ends at its base, not at the new size")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeSingleWorkerPool (verify finding 7; rs-design 7.15): a 1-worker single-zone pool goes 1, 2, 1: the new
// worker joins before the old one is removed, so the pool never has no worker.
func testSurgeSingleWorkerPool(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.machinePool.Spec.Replicas = ptr.To[int32](1)
	f.pool.Spec.Zones = []infrav1.WorkerPoolZone{{Name: "us-south-1"}}
	f.ibmPool = ibmPool("workers", 1, "us-south-1")
	var keep []kubernetesservice.Worker
	for _, w := range f.workers {
		if w.PoolID != poolTestPoolID || w.ID == "w0" {
			keep = append(keep, w)
		}
	}
	f.workers = keep
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(calls.resizes()).To(Equal([]int64{2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1")
	f.addWorker("w4", "us-south-1", poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 1 })
	g.Expect(calls.removes()).To(Equal([]string{"w0"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 8, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{2, 1}))
	f.ibmPool = ibmPool("workers", 1, "us-south-1")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeStuckListedWorker (verify finding 7; rs-design 7.4): IBM lists w5 but keeps it provision_pending. One second
// before SurgeReadyDeadline the cycle still waits; at the deadline it gives its workers back as SurgeWorkerStuck, and
// the hold carries IBM's lifecycle message.
func testSurgeStuckListedWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.recordSurgeCalls()
	f.step(0)
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow)
	f.workers = append(f.workers, poolWorker("w5", "us-south-2", "provision_pending", "normal"))
	f.setWorker("w5", func(w *kubernetesservice.Worker) { w.Message = "Waiting for subnet capacity" })
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	f.step(SurgeReadyDeadline - 5*time.Minute - time.Second)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "one second before the deadline")
	f.step(time.Second)
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
	g.Expect(hold.Message).To(Equal("worker w5: w5 provision_pending (Waiting for subnet capacity)"))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(ConsistOf("w4", "w5"))
	g.Expect(f.warnings(string(ReasonSurgeWorkerStuck))).To(Equal(1))
}

// addressStarved lists the cycle's new worker w5 in us-south-2 as IBM lists a worker whose subnet has no free address:
// provision_pending for good, no version yet, the reason only in lifecycle.messageDetails (observed on IBM Cloud
// 2026-11-29).
func (f *rolloutFixture) addressStarved() {
	starved := poolWorker("w5", "us-south-2", workerStateProvisionPending, "")
	starved.KubeVersionActual = ""
	starved.Message, starved.MessageDetails = "Attempting to provision worker (attempt 2)", "The subnet 'sn-2' has no available IPv4 addresses."
	f.workers = append(f.workers, starved)
}

// ibmTakesRemovals lists every worker the cycle asked IBM to remove as deleted, as IBM does within a minute.
func (f *rolloutFixture) ibmTakesRemovals(calls *surgeCalls) {
	for _, id := range calls.removes() {
		f.setWorker(id, func(w *kubernetesservice.Worker) { w.ActualState = WorkerStateDeleted })
	}
}

// testSurgeStuckGiveBackRemovesPending (completeB review round 1, D-r3rs-55): the growth's w4 (us-south-1) is deployed
// and Ready, w5 (us-south-2) stays provision_pending because its subnet has no free address (SV-6). At
// SurgeReadyDeadline the cycle gives both back (SurgeWorkerStuck). w4 is Ready, so CheckDisruption's rule 1 applies to
// the removal, and w5 is the only changing worker of the cluster: the removal is not held for its own victim, sends
// removeWorker for both, resizes the pool back to 2 once IBM lists them deleted, and ends with the token released.
// Before the fix the removal waited in WaitingForIBM ("worker w5 is provision_pending; workers are removed only while no
// worker of the cluster is changing") for as long as IBM kept w5 pending, which is for good, with the token held.
func testSurgeStuckGiveBackRemovesPending(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow.Add(4*time.Minute))
	f.addressStarved()
	f.step(time.Minute)
	f.step(SurgeReadyDeadline)
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4", "w5"}))
	f.stepUntil(time.Minute, 10, func() bool {
		f.ibmTakesRemovals(calls)
		return len(calls.resizes()) == 2
	})
	g.Expect(calls.removes()).To(ConsistOf("w4", "w5"), "the give-back removes its pending worker without waiting for IBM")
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck),
		"the hold stays for the next cycle's backoff")
}

// testSurgeGiveBackWaitsUntilDeadline (completeB review round 1, D-r3rs-55): spec.rollout.after is taken back while the
// growth's w5 is still provisioning and w4 is Ready, so the cycle gives both back before SurgeReadyDeadline. Until the
// deadline the removal waits for w5 as for any changing worker of the cluster (CheckDisruption rule 1): IBM normally
// finishes a new worker within minutes. From the deadline on it no longer waits for its own victim and sends
// removeWorker for both.
func testSurgeGiveBackWaitsUntilDeadline(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.step(0)
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow.Add(4*time.Minute))
	f.workers = append(f.workers, poolWorker("w5", "us-south-2", "provisioning", ""))
	f.pool.Spec.Rollout.After = metav1.Time{}
	f.stepUntil(time.Minute, 10, func() bool {
		return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForIBM
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4", "w5"}))
	f.step(SurgeReadyDeadline - 10*time.Minute)
	g.Expect(f.clock.Now().Before(poolTestNow.Add(SurgeReadyDeadline))).To(BeTrue())
	g.Expect(calls.removes()).To(BeEmpty(), "before the deadline the removal waits for w5")
	g.Expect(f.upToDate().Message).To(ContainSubstring("worker w5 is provisioning; workers are removed only while no " +
		"worker of the cluster is changing"))
	g.Expect(f.lease()).NotTo(BeNil())
	f.step(poolTestNow.Add(SurgeReadyDeadline).Sub(f.clock.Now()))
	g.Expect(calls.removes()).To(ConsistOf("w4", "w5"), "from the deadline on it no longer waits for its own victim")
}

// testSurgeAutoscaledPool (verify finding 7; rs-design 7.5): a pool IBM's autoscaler owns holds every rollout with
// ExternallyAutoscaled, the default surge strategy too: no resize, no cycle.
func testSurgeAutoscaledPool(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.ibmPool.AutoscaleEnabled = true
	calls := f.recordSurgeCalls()
	for range 3 {
		f.step(time.Minute)
	}
	g.Expect(f.upToDate().Reason).To(Equal(upToDateReason(ReasonExternallyAutoscaled)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(calls.calls).To(BeEmpty())
}

// testSurgeZoneWithoutDue (verify finding 7; rs-design 7.1): only w0 in us-south-1 is due. us-south-2 still gets its
// new worker w5 (IBM's growth is uniform) and gives it back: the cycle removes w0 and w5 by name, the event says w5 is
// the cycle's own, and removedWorkers counts 1, never a worker that is not due.
func testSurgeZoneWithoutDue(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	for _, id := range []string{"w1", "w2", "w3"} {
		f.renewNode(id, poolTestNow.Add(-30*time.Second))
	}
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w5"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}))
	g.Expect(f.events()).To(ContainElement(ContainSubstring("worker w5 of pool workers by name for the rolling update " +
		"(the cycle's own new worker, given back)")))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w5")
	f.stepUntil(time.Minute, 8, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(1))))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeOtherPoolTookToken (verify finding 7; rs-design 7.14): the victim choice is blocked by a broken worker that
// is not due, so the cycle releases the token; another pool takes it. Once the worker recovers, the cycle waits for
// the token with its new workers up and drains nothing.
func testSurgeOtherPoolTookToken(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.step(5 * time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.lease()).To(BeNil(), "the blocked choice releases the token")
	ctx := context.Background()
	g.Expect(f.mgmt.Create(ctx, poolObject("other", "other"))).To(Succeed())
	g.Expect(f.mgmt.Create(ctx, heldLease("other/uid-other"))).To(Succeed())
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForDisruptionToken)))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(f.cordoned()).To(BeEmpty(), "nothing drained while another pool holds the token")
	g.Expect(calls.removes()).To(BeEmpty())
}

// osSurgeFixture is the surge fixture with spec.operatingSystem changed to osNew under the Automatic policy, IBM's pool
// on osNew for an hour and every worker still on osOld: every worker is due for OperatingSystemChanged.
func osSurgeFixture(t *testing.T) *rolloutFixture {
	t.Helper()
	f := newOSFixture(t, osNew, osNew, osOld)
	f.pool.Spec.Rollout = infrav1.PoolRolloutSpec{}
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	f.pool.Status.OperatingSystemUpdate = infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew,
		LastRequestTime: metav1.NewTime(poolTestNow.Add(-time.Hour)), Attempts: 1}
	f.pool.Status.OperatingSystem = osNew
	f.pool.Status.OperatingSystemObservedTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
	return f
}

// grownOnNewOS is grown for osSurgeFixture: IBM's pool keeps osNew, and the new workers w4 and w5 come on the operating
// systems given.
//
// Parameters:
//   - calls: the recorded IBM calls.
//   - w4, w5: the operating system IBM gives each new worker.
func (f *rolloutFixture) grownOnNewOS(calls *surgeCalls, w4, w5 string) {
	f.t.Helper()
	f.grown(calls, poolTestNow)
	f.ibmPool.OperatingSystem = osNew
	for id, os := range map[string]string{"w4": w4, "w5": w5} {
		f.setWorker(id, func(w *kubernetesservice.Worker) { w.ActualOperatingSystem, w.DesiredOperatingSystem = os, osNew })
	}
}

// testSurgeOperatingSystemChange (verify finding 7; rs-design 7.7): a change of the pool's operating system makes every
// worker due; the default strategy replaces them through surge cycles, the new workers on the new operating system,
// and the removals name OperatingSystemChanged.
func testSurgeOperatingSystemChange(t *testing.T) {
	g := NewWithT(t)
	f := osSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grownOnNewOS(calls, osNew, osNew)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.events()).To(ContainElement("Normal WorkerRemoveRequested asked IBM to remove worker w0 of pool workers by " +
		"name for the rolling update (OperatingSystemChanged)"))
}

// testSurgeOperatingSystemNotApplied (verify finding 7; rs-design 7.7, 7.13): IBM creates a surge worker on the old
// operating system. The cycle gives its workers back as SurgeNotApplied, naming the operating system IBM gave it, and
// removes no due worker.
func testSurgeOperatingSystemNotApplied(t *testing.T) {
	g := NewWithT(t)
	f := osSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grownOnNewOS(calls, osNew, osOld)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeNotApplied))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Message).To(ContainSubstring("w5 on 1.36.5_1540 (" + osOld + ")"))
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "never a due worker")
}
