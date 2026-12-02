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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"
)

// The edge-case flow tests of the surge path, each driven reconcile by reconcile through ReconcileNormal (or ReconcileDelete) with the gomock IBM service and
// the fake workload cluster. surgeCalls records every resize and removal, so a test asserts which IBM calls a cycle
// sent and what the latest Persist had written when each was sent (crash safety); gomock fails a test on any other IBM
// call, ReplaceWorker included, which is how "never in place on its own" is proven.

// surgeCall is one IBM call of a surge cycle and what the latest Persist had written when it was sent.
type surgeCall struct {
	// op is "resize" or "remove"; size or worker name its argument.
	op     string
	size   int64
	worker string
	// persisted is the fixture's latest snapshot when the call was sent; persists counts the Persist calls before it.
	persisted poolSnapshot
	persists  int
	// at is the clock's reading when the call was sent.
	at time.Time
}

// surgeCalls records the surge path's IBM calls. refuseRemoval, when set, is what RemoveWorker returns; refuseOnce
// answers the first RemoveWorker of a worker with its error (IBM took the removal of the others in the same call).
type surgeCalls struct {
	calls         []surgeCall
	refuseRemoval error
	refuseResize  error
	refuseOnce    map[string]error
}

// resizes returns the sizes of the resizes, in order.
func (c *surgeCalls) resizes() []int64 {
	var sizes []int64
	for _, call := range c.calls {
		if call.op == "resize" {
			sizes = append(sizes, call.size)
		}
	}
	return sizes
}

// removes returns the workers of the removals, in order.
func (c *surgeCalls) removes() []string {
	var workers []string
	for _, call := range c.calls {
		if call.op == "remove" {
			workers = append(workers, call.worker)
		}
	}
	return workers
}

// last returns the latest call; it fails the test without one.
func (c *surgeCalls) last(t *testing.T) surgeCall {
	t.Helper()
	if len(c.calls) == 0 {
		t.Fatalf("no IBM call was sent")
	}
	return c.calls[len(c.calls)-1]
}

// recordSurgeCalls expects any number of ResizeWorkerPool and RemoveWorker calls for the fixture's pool and records
// them with the snapshot of the latest Persist.
func (f *rolloutFixture) recordSurgeCalls() *surgeCalls {
	calls := &surgeCalls{}
	record := func(call surgeCall) {
		if len(f.snapshots) > 0 {
			call.persisted = f.lastSnapshot()
		}
		call.persists, call.at = len(f.snapshots), f.clock.Now()
		calls.calls = append(calls.calls, call)
	}
	f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, _ string, size int64) error {
			record(surgeCall{op: "resize", size: size})
			return calls.refuseResize
		}).AnyTimes()
	f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, id string) error {
			record(surgeCall{op: "remove", worker: id})
			if err, once := calls.refuseOnce[id]; once {
				delete(calls.refuseOnce, id)
				return err
			}
			return calls.refuseRemoval
		}).AnyTimes()
	return calls
}

// step advances the clock by d, expects one listing of the fixture's IBM pool and workers, and reconciles once.
func (f *rolloutFixture) step(d time.Duration) Outcome {
	f.t.Helper()
	f.expect()
	f.clock.Step(d)
	return f.reconcile()
}

// stepUntil reconciles every interval until done reports true, at most limit times; it fails the test otherwise.
func (f *rolloutFixture) stepUntil(interval time.Duration, limit int, done func() bool) {
	f.t.Helper()
	for range limit {
		if done() {
			return
		}
		f.step(interval)
	}
	if !done() {
		f.t.Fatalf("the condition did not hold after %d reconciles; WorkersUpToDate: %+v", limit, f.upToDate())
	}
}

// setWorker changes the listed worker id with change.
func (f *rolloutFixture) setWorker(id string, change func(w *kubernetesservice.Worker)) {
	for i := range f.workers {
		if f.workers[i].ID == id {
			change(&f.workers[i])
		}
	}
}

// grown runs the first reconcile of a default cycle (ResizeWorkerPool(3)) and lists IBM's pool at 3 workers per zone
// with the new workers w4 (us-south-1) and w5 (us-south-2) deployed and Ready since readySince.
func (f *rolloutFixture) grown(calls *surgeCalls, readySince time.Time) {
	f.t.Helper()
	g := NewWithT(f.t)
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, readySince)
}

// renewNode recreates the Node of worker id as created and Ready at created, so that a spec.rollout.after before it
// leaves the worker not due.
func (f *rolloutFixture) renewNode(id string, created time.Time) {
	f.t.Helper()
	g := NewWithT(f.t)
	for _, node := range readNodes(f.t, f.workload) {
		if node.Name != sdNodeName(id) {
			continue
		}
		g.Expect(f.workload.Delete(context.Background(), &node)).To(Succeed())
		node.ResourceVersion = ""
		node.CreationTimestamp = metav1.NewTime(created)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(created)
		g.Expect(f.workload.Create(context.Background(), &node)).To(Succeed())
	}
}

// warnings counts the Warning events with reason.
func (f *rolloutFixture) warnings(reason string) int {
	n := 0
	for _, e := range f.events() {
		if strings.HasPrefix(e, "Warning "+reason+" ") {
			n++
		}
	}
	return n
}

// ended checks that the cycle ended: no record, no annotation, the token released.
func (f *rolloutFixture) ended(g Gomega) {
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(f.lease()).To(BeNil(), "the Cluster's disruption token is released")
}

// TestMachinePoolScopeSurgeEdgeCases runs the edge-case flow tests of the surge path.
func TestMachinePoolScopeSurgeEdgeCases(t *testing.T) {
	t.Run("a give-back removes its workers although a worker it keeps is broken (maxUnavailable 0)", testSurgeGiveBackWithBrokenWorker)
	t.Run("a cancelled rollout gives back although a worker it keeps is broken", testSurgeTriggerGoneWithBrokenWorker)
	t.Run("a give-back after a MachinePool growth folded into the cycle does not wait for a worker it keeps", testSurgeFoldGiveBackWithBrokenWorker)
	t.Run("a give-back after a fold for a failed new worker removes that worker, never waits for it", testSurgeFoldFailedWorkerGivenBack)
	t.Run("a worker the pool had that is gone after a fold still makes the give-back keep the bound", testSurgeFoldThenWorkerGoneKeepsBound)
	t.Run("a cycle rebuilt after a move from a fold reads the size before the cycle from its annotation", testSurgeMovedAfterFold)
	t.Run("a cycle rebuilt after a move waits until IBM lists its victims deleted", testSurgeMovedDuringRemoval)
	t.Run("no settle before IBM lists a new worker in every zone", testSurgeSettleWaitsForEveryZone)
	t.Run("a worker IBM adds after the removal is removed by name, never kept by a resize", testSurgeZoneAboveBase)
	t.Run("a zone IBM fills again holds the cycle", testSurgeZoneRefilledAgain)
	t.Run("a failed worker removeWorker does not take is left to a person", testSurgeFailedWorkerLeftToAPerson)
	t.Run("IBM's answer stays on the condition while the hold lasts", testSurgeHoldKeepsIBMAnswer)
	t.Run("a worker that breaks during the drain sends the cycle back to choose again", testSurgeBackToSurgingOnBound)
	t.Run("a victim no longer due before the call sends the cycle back, which then gives back", testSurgeBackToSurgingTriggerGone)
	t.Run("a victim IBM did not take that is no longer due on a Manual pool is left out, never sent again", testSurgePartialRemovalRolloutAfterMoved)
	t.Run("a victim IBM did not take that the policy set back to Manual no longer asks for is left out", testSurgePartialRemovalPolicyManual)
	t.Run("a victim IBM did not take that a removed CA rotation request no longer asks for is left out", testSurgePartialRemovalCARotationRemoved)
	t.Run("a victim IBM did not take is not sent again while a new worker of the cycle is unavailable", testSurgePartialRemovalKeepsTheBound)
	t.Run("a victim IBM did not take that is still wanted is sent again after the settle delay", testSurgePartialRemovalRetaken)
	t.Run("a victim IBM did not take is not sent again while the workload cluster is not connected", testSurgePartialRemovalWaitsForWorkload)
	t.Run("a call IBM took for no victim is given up once the victims are no longer due", testSurgeUntakenCallGivenUp)
	t.Run("a call IBM took for no victim is given up as a whole when only some victims stop being due", testSurgeUntakenCallMixedGivenUp)
	t.Run("a victim IBM did not take is left out while a new worker in another zone is unavailable, and its zone gives the cycle's worker back only within the bound", testSurgePartialRemovalBoundAcrossZones)
	t.Run("a removal of the cycle's own worker that is not available goes although the bound fails", testSurgePartialRemovalUnavailableOwnGoes)
	t.Run("an available victim of the cycle's own that IBM did not take is left out while the bound fails, the token released, and given back within the bound", testSurgePartialRemovalOwnVictimLeftOut)
	t.Run("a victim of the cycle's own that IBM did not take and that is not available is sent again although the bound fails", testSurgePartialRemovalUnavailableOwnVictimSent)
	t.Run("a victim the extra round leaves out holds the cycle for a person, never a second round", testSurgeExtraRoundLeavesOwnVictimOut)
	t.Run("the extra round drains and waits for volume detach with its own time limits", testSurgeExtraRoundOwnDrainTimes)
	t.Run("a removal cordons its victims' Nodes before the IBM call although they hold no pod", testSurgeGiveBackCordonsNodesWithoutPods)
	t.Run("a victim's Node registered again without the cordon is cordoned again before the call, also beside a drain that ran out of time", testSurgeNodeRegisteredAgainCordonedAgain)
	t.Run("a victim's Node registered again while the disruption token is taken again is cordoned before the call", testSurgeTokenRetakenCordonsBeforeTheCall)
	t.Run("a victim of the cycle's own that IBM did not take is not sent again while the workload cluster is not connected", testSurgePartialRemovalOwnVictimWaitsForWorkload)
	t.Run("the extra round after a worker the pool had is gone sends nothing while the workload cluster is not connected", testSurgeExtraRoundWaitsForWorkloadCluster)
	t.Run("a cycle rebuilt after a move whose removal IBM took in part gives back only within the bound", testSurgeMovedAfterPartialRemoval)
	t.Run("a cycle rebuilt after a move reads the zone its own removal left short as a lost worker, not as a growth",
		testSurgeMovedAfterPartialRemovalRebalanceOff)
	t.Run("a cycle rebuilt after a move reads the zone whose new worker its give-back removed as depleted, not as a growth",
		testSurgeMovedAfterPartialGiveBack)
	t.Run("a cycle rebuilt after a move during its drain uncordons the drained Nodes before a blocked choice waits without the token",
		testSurgeMovedDuringDrainBlockedUncordons)
	t.Run("a cycle rebuilt after a move during its drain uncordons the drained Nodes before a hold goes on without the token",
		testSurgeHoldUncordonsLeftoverCordons)
	t.Run("a cycle rebuilt after a move while IBM still removes a victim keeps its cordon while the give-back waits without the token",
		testSurgeMovedWhileIBMRemovesWaitKeepsItsCordon)
	t.Run("a cycle rebuilt after a move while IBM still removes a victim keeps its cordon when the give-back starts",
		testSurgeMovedWhileIBMRemovesGiveBackKeepsItsCordon)
	t.Run("a victim IBM removes without a CAPIBM call during the drain keeps its cordon when the cycle chooses again",
		testSurgeOutOfBandPartialRemovalKeepsItsCordon)
	t.Run("a cycle rebuilt after a move while IBM still removes a victim keeps its cordon when a hold goes on without the token",
		testSurgeHoldKeepsCordonOfWorkerIBMRemoves)
	t.Run("an extra round the bound stops before its call goes back to the resize back, not to Surging", testSurgeExtraRoundBackToResizeBack)
	t.Run("a victim left out that never joined emits no NodeUncordoned", testSurgePartialRemovalWithoutNode)
	t.Run("a failing pool guard lets a taken cycle complete at its base", testSurgeGuardBlockedMidCycle)
	t.Run("a failing pool guard drops a cycle IBM never took", testSurgeGuardBlockedDrops)
	t.Run("a failing pool guard keeps a percentage maxSurge: the cycle completes at its base", testSurgeGuardBlockedPercentSurge)
	t.Run("a failing pool guard never raises maxUnavailable 0 to 1 for the cycle", testSurgeGuardBlockedKeepsMaxUnavailable)
	t.Run("a failing pool guard keeps a percentage maxUnavailable: the same victims", testSurgeGuardBlockedPercentUnavailable)
	t.Run("a MachinePool growth during the removal keeps the bound of the base", testSurgeGrowthDuringRemovalKeepsBound)
	t.Run("a cycle record without a base fails with an error naming it", testSurgeRecordWithoutBase)
	t.Run("the CA rotation counts a cycle's victims until IBM lists them deleted", testSurgeCARotationCount)
	t.Run("a CA rotation waits while IBM keeps a never-joined worker it counts pending, and replaces it once IBM settles it", testSurgeCARotationWaitsForPendingWorker)
	t.Run("a MachinePool that grew during the removal raises the base of the resize back", testSurgeResizeBackRaisesBase)
	t.Run("a MachinePool that grew during the refill resizes to the new base", testSurgeRefillRaisesBase)
	t.Run("a growth of the MachinePool is folded in, persisted before the resize", testSurgeFoldPersisted)
	t.Run("a lost answer is sent again with the same size, persisted first; a refused resend drops the cycle", testSurgeResendThenRefused)
	t.Run("a growth IBM answers with a 500 every time ends after four requests with SurgeRefused and backoff", testSurgeServerErrorBounded)
	t.Run("a 409, a 429 and a timeout to every growth end the same way, with IBM's answer", testSurgeLostAnswersBounded)
	t.Run("a growth IBM shows after its last request is followed, not dropped", testSurgeLostAnswersThenGrowth)
	t.Run("a growth of the MachinePool starts the count of requests sent again", testSurgeFoldRestartsResendCount)
	t.Run("a rejected API key keeps its own report, and the wait after it IBM's answer", testSurgeUnauthorizedGrowth)
	t.Run("a resize back IBM answers with a 500 backs off and releases the token after four requests", testSurgeResizeBackServerError)
	t.Run("a move with IBM's pool at the base waits one settle delay, then drops the annotation", testSurgeMovedAtBase)
	t.Run("a move with IBM's pool above the grown size holds as InvalidConfiguration", testSurgeMovedAboveGrownSize)
	t.Run("IBM's refusal of a removal by name holds the drained Nodes and retries", testSurgeRemovalRefused)
	t.Run("a moved cycle prefers its drained victims and uncordons the marked worker it keeps", testSurgeMarkersAfterMove)
	t.Run("a replace in flight finishes in place after a switch to the default strategy", testSurgeReplaceInFlightKeepsInPlace)
	t.Run("a strategy stored past CEL holds as InvalidConfiguration", testSurgeStrategyPastCEL)
	t.Run("every IBM call of a cycle is sent after its intent is persisted", testSurgeIntentPersistedBeforeEveryCall)
	t.Run("a crash after each IBM call resumes from the persisted state without a second call", testSurgeCrashAfterEachCall)
	t.Run("a persist whose status half fails sends nothing and its annotation is dropped later", testSurgeStatusHalfFails)
	t.Run("a persist whose metadata half fails sends nothing and the cycle resends later", testSurgeMetadataHalfFails)
}

// testSurgeGiveBackWithBrokenWorker: with the default maxUnavailable 0, a failed surge worker gives the cycle back
// while w2, a worker the give-back keeps, is critical. The give-back was chosen without the availability bound (its
// workers took no capacity the pool had before the cycle), and the pre-call check applies the same rule, so it removes
// w4 and w5 by name, records the hold once (one attempt, one Warning event), resizes back and releases the token. IBM's
// message stays on WorkersUpToDate during the give-back and for as long as the hold lasts.
func testSurgeGiveBackWithBrokenWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	// Earlier attempts make the backoff an hour, so the hold outlasts the cycle and its message can be read afterwards.
	f.pool.Status.Rollout.SurgeHold = infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeWorkerFailed, Attempts: 5,
		InputsHash: SurgeInputsHash(f.pool.Spec), LastAttemptTime: metav1.NewTime(poolTestNow.Add(-3 * time.Hour)),
		RetryTime: metav1.NewTime(poolTestNow.Add(-2 * time.Hour))}
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.setWorker("w5", func(w *kubernetesservice.Worker) {
		w.ActualState, w.Message = "provision_failed", "Insufficient IP addresses in subnet"
	})
	f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })

	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4", "w5"}), "only the cycle's own workers")
	g.Expect(f.upToDate().Message).To(ContainSubstring("the cycle gives its new workers back because of worker w5: w5 " +
		"provision_failed (Insufficient IP addresses in subnet)"))
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the give-back is not sent back to Surging")
	g.Expect(f.cordoned()).NotTo(ContainElement(sdNodeName("w2")), "no due worker is touched")
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Attempts).To(Equal(int32(6)), "one more attempt, recorded once")
	g.Expect(hold.Message).To(Equal("worker w5: w5 provision_failed (Insufficient IP addresses in subnet)"))
	g.Expect(f.warnings(string(ReasonSurgeWorkerFailed))).To(Equal(1))

	f.workers = withState(f.workers, WorkerStateDeleted, "w4", "w5")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)

	// The hold keeps IBM's message on the condition after the cycle (status.rollout.surgeHold.message).
	g.Expect(f.step(time.Minute)).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeWorkerFailed))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the last rolling update cycle gave its new workers back because of " +
		"worker w5: w5 provision_failed (Insufficient IP addresses in subnet)"))
	g.Expect(f.warnings(string(ReasonSurgeWorkerFailed))).To(BeZero(), "no further Warning event while the hold lasts")
}

// testSurgeTriggerGoneWithBrokenWorker: the owner moves spec.rollout.after ahead after IBM grew the pool, while w2 is
// critical: the give-back removes the cycle's workers, resizes back and releases the token instead of going back to
// Surging for good.
func testSurgeTriggerGoneWithBrokenWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "a cancelled rollout is no failure")
	f.workers = withState(f.workers, WorkerStateDeleted, "w4", "w5")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// foldedCycle runs the first reconcile of a default cycle, lists its new workers w4 (us-south-1) and w5 (us-south-2)
// deployed and Ready, and grows the MachinePool from 2 to 3 workers per zone while the cycle waits for them: the cycle
// folds the growth in (base 3, IBM asked for 4) and keeps 2 as the size before it. IBM then lists its pool at 4 per zone
// with w6 (us-south-1) and w7 (us-south-2) deployed and Ready as well. No worker the pool had before the cycle (w0 to
// w3) is gone, and every worker is available.
func (f *rolloutFixture) foldedCycle(calls *surgeCalls) {
	f.t.Helper()
	g := NewWithT(f.t)
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4}), "the growth is folded into the cycle: base 3 plus its surge")
	surge := f.pool.Status.Disruption.Surge
	g.Expect([]int32{surge.BaseSizePerZone, surge.SizePerZoneBefore}).To(Equal([]int32{3, 2}))
	f.ibmPool = ibmPool("workers", 4, "us-south-1", "us-south-2")
	for i, w := range []kubernetesservice.Worker{poolWorker("w6", "us-south-1", WorkerStateDeployed, "normal"),
		poolWorker("w7", "us-south-2", WorkerStateDeployed, "normal")} {
		f.workers = append(f.workers, w)
		node := victimNode(fmt.Sprintf("10.0.9.%d", 3+i), w.ID)
		node.CreationTimestamp = metav1.NewTime(poolTestNow)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(poolTestNow)
		g.Expect(f.workload.Create(context.Background(), node)).To(Succeed())
	}
}

// testSurgeFoldGiveBackWithBrokenWorker: testSurgeTriggerGoneWithBrokenWorker after a growth of the MachinePool was
// folded into the cycle (foldedCycle). The owner moves spec.rollout.after ahead while w2, a worker the give-back keeps,
// is critical. The fold raised the base above the workers the pool had, but none of them is gone, so the give-back
// removes the cycle's surplus above the new base (w6, w7) without waiting for w2, resizes back to the MachinePool's 3
// and ends, keeping every worker the pool had and w4 and w5.
func testSurgeFoldGiveBackWithBrokenWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.foldedCycle(calls)
	f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w6", "w7"}), "the give-back does not wait for w2, which it keeps")
	g.Expect(f.cordoned()).NotTo(ContainElement(sdNodeName("w2")))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "a cancelled rollout is no failure")
	f.workers = withState(f.workers, WorkerStateDeleted, "w6", "w7")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4, 3}), "the resize back asks for the MachinePool's new size")
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeFoldFailedWorkerGivenBack: after a fold (foldedCycle), w5, the cycle's first new worker in us-south-2, fails
// to provision. The give-back keeps one new worker per zone (the base is 3), and keeps a working one: it removes the
// failed w5 itself, and w6, the newest in us-south-1, so it never waits for w5 to become available; it records the hold
// once and ends with w4 and w7 in the pool.
func testSurgeFoldFailedWorkerGivenBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.foldedCycle(calls)
	f.setWorker("w5", func(w *kubernetesservice.Worker) {
		w.ActualState, w.Message = "provision_failed", "Insufficient IP addresses in subnet"
	})
	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w5", "w6"}), "the failed new worker, not the working w7")
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w5", "w6"}))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerFailed))
	g.Expect(f.warnings(string(ReasonSurgeWorkerFailed))).To(Equal(1))
	f.workers = withState(f.workers, WorkerStateDeleted, "w5", "w6")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 3 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4, 3}))
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeFoldThenWorkerGoneKeepsBound: after a fold (foldedCycle), another actor removes w1, a worker the pool had
// before the cycle (IBM lists it deleted), and w2 is critical when the owner moves spec.rollout.after ahead.
// us-south-2 then holds fewer workers that are not the cycle's own than the pool had before the cycle, so a new worker
// of the cycle stands in for w1, and the fold does not hide that: once the zone's wait for its fourth worker ends
// (SurgeReadyDeadline), the give-back keeps the availability bound of the 6 desired workers and waits with
// WorkersNotReady, the token released, while removing w6 would leave 5 available; it removes only w6 once w2 is
// healthy again.
func testSurgeFoldThenWorkerGoneKeepsBound(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.foldedCycle(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w1")
	f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	for range int(SurgeReadyDeadline/time.Minute) + 10 {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(BeEmpty(), "w6 stays while w2 is critical")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the rolling update cycle gives its new workers back, but a worker " +
		"the pool had before the cycle is gone, and removing worker w6 now would leave fewer available workers than the 6 " +
		"desired minus maxUnavailable 0 while worker w2 is not available"))
	g.Expect(f.lease()).To(BeNil(), "the waiting give-back releases the Cluster's disruption token")

	f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w6"}), "only the cycle's surplus above the base, never a worker the pool had")
	g.Expect(availableBesides(f, "w6")).To(BeNumerically(">=", 6))
}

// testSurgeMovedAfterFold: the state of testSurgeFoldGiveBackWithBrokenWorker moved by clusterctl, which drops
// status.disruption: the cycle is rebuilt from its annotation, which carries the size before the cycle, so the give-back
// of the cancelled rollout removes w6 and w7 although w2 is critical, as the cycle before the move would. An annotation
// written without the size (by a CAPIBM before the field existed) is read with the base in its place, the safe side:
// the same give-back then keeps the availability bound and waits for w2.
func testSurgeMovedAfterFold(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withoutSize bool
		wantRemoves []string
		wantReason  DisruptionReason
	}{
		{name: "the annotation carries the size before the cycle", wantRemoves: []string{"w6", "w7"},
			wantReason: ReasonReplacingWorker},
		{name: "an annotation without it keeps the bound", withoutSize: true, wantReason: ReasonWorkersNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			calls := f.recordSurgeCalls()
			f.foldedCycle(calls)
			g.Expect(f.pool.Annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"sizePerZoneBefore":2`))
			if tc.withoutSize {
				rec := f.pool.Status.Disruption.Surge
				rec.SizePerZoneBefore = 0
				encoded, err := encodeSurgeAnnotation(rec)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(encoded).NotTo(ContainSubstring("sizePerZoneBefore"))
				f.pool.Annotations[infrav1.SurgeCycleAnnotation] = encoded
			}
			f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}
			f.setWorker("w2", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
			f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
			for range 20 {
				if len(calls.removes()) > 0 {
					break
				}
				f.step(time.Minute)
			}
			g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "rebuilt from the annotation")
			g.Expect(calls.removes()).To(Equal(tc.wantRemoves))
			g.Expect(f.upToDate().Reason).To(Equal(string(tc.wantReason)))
		})
	}
}

// testSurgeMovedDuringRemoval: a cycle moved by clusterctl after its removeWorker calls comes back from its annotation,
// which knows neither its victims nor when it removed them. While IBM still lists w0 as pending delete and w1 as
// deleting, no resize back is sent, also once the empty-status settle delay has passed; it follows
// DisruptionSettleDelay after IBM lists both deleted.
func testSurgeMovedDuringRemoval(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	encoded, err := encodeSurgeAnnotation(infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w3",
		ResizeRequestTime: metav1.NewTime(poolTestNow.Add(-20 * time.Minute))})
	g.Expect(err).NotTo(HaveOccurred())
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	f.pool.Status.LastDisruptionTime = metav1.Time{}
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow.Add(-15*time.Minute))
	f.setWorker("w0", func(w *kubernetesservice.Worker) { w.PendingOperation = "delete" })
	f.workers = withState(f.workers, WorkerStateDeleting, "w1")
	calls := f.recordSurgeCalls()

	f.step(0)
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "rebuilt from the annotation")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSettlingPoolSize)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM is still removing workers w0, w1 of the pool"))
	f.setWorker("w0", func(w *kubernetesservice.Worker) { w.ActualState, w.PendingOperation = WorkerStateDeleting, "" })
	f.step(4 * time.Minute)
	g.Expect(calls.resizes()).To(BeEmpty(), "no resize back while IBM removes workers it may still count")
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(BeEmpty(), "DisruptionSettleDelay after IBM was last seen removing them")
	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{2}))
	g.Expect(calls.last(t).persisted.annotations).To(HaveKey(infrav1.SurgeCycleAnnotation), "the record goes with the call")
}

// testSurgeSettleWaitsForEveryZone: after the growth IBM lists w4 in us-south-1 only, and w0 of that zone is deleted
// out of band, so no zone holds more than the base: the cycle does not settle while us-south-2 shows no new worker of
// the cycle, and names the zone; at SurgeReadyDeadline it settles.
func testSurgeSettleWaitsForEveryZone(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.step(5 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize back before IBM lists the new worker of us-south-2")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM lists no new worker of the cycle in zone us-south-2 yet"))
	f.step(SurgeReadyDeadline - 5*time.Minute)
	f.stepUntil(time.Minute, 5, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "at the deadline the cycle settles")
}

// toRemoval drives the default cycle through the growth, the choice of w0 and w1, their drain and their removal by name.
func (f *rolloutFixture) toRemoval(calls *surgeCalls) {
	f.t.Helper()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) == 2 })
	NewWithT(f.t).Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeZoneAboveBase: only w0 and w1 are due (w2 and w3 joined after spec.rollout.after). After their removal IBM
// adds w6 to us-south-1, which then holds 3 workers. The cycle never resizes above its base, which would end the cycle
// with the pool above the MachinePool's size and let the scale-down remove w2 (not due): it removes w6, its own, by
// name in one more round, then resizes back, and SurgeCompleted names the base IBM's pool is at.
func testSurgeZoneAboveBase(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.addWorker("w6", "us-south-1", poolTestNow)
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6"}), "w6 removed by name, never w2")
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize above the base")
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	f.workers = withState(f.workers, WorkerStateDeleted, "w6")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted rolling update cycle 1 of pool workers is back at 2 workers per zone")))
	g.Expect(calls.removes()).NotTo(ContainElement("w2"))
}

// testSurgeZoneRefilledAgain: IBM adds a worker to us-south-1 again after the cycle removed the one it added before:
// the cycle holds with WaitingForPoolSize, the token released, its record and annotation kept, and neither resizes nor
// removes; once a person removed the worker, it resizes back and ends.
func testSurgeZoneRefilledAgain(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.addWorker("w6", "us-south-1", poolTestNow)
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) == 3 })
	f.workers = withState(f.workers, WorkerStateDeleted, "w6")
	f.addWorker("w7", "us-south-1", poolTestNow)
	f.stepUntil(time.Minute, 6, func() bool { return f.upToDate().Reason == string(ReasonWaitingForPoolSize) })
	g.Expect(f.upToDate().Message).To(ContainSubstring("zone us-south-1 (3 workers) still holds more than the base of 2 " +
		"workers after the cycle's one removal round above the base: IBM added workers there again"))
	g.Expect(f.lease()).To(BeNil(), "the hold releases the Cluster's token")
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "the record is kept")
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	f.step(10 * time.Minute)
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6"}), "no second round")
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize above the base")

	f.workers = withState(f.workers, WorkerStateDeleted, "w7")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeFailedWorkerLeftToAPerson: with RemoveWorkerTakesFailedWorkers' fallback (false), the give-back removes w4
// only and leaves the failed w5 to a person: the cycle holds with SurgeWorkerFailed naming w5 and the command, the
// token released and the record and annotation kept; once IBM lists w5 deleted it resizes back and ends.
func testSurgeFailedWorkerLeftToAPerson(t *testing.T) {
	g := NewWithT(t)
	removeWorkerTakesFailedWorkers = false
	t.Cleanup(func() { removeWorkerTakesFailedWorkers = RemoveWorkerTakesFailedWorkers })
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.setWorker("w5", func(w *kubernetesservice.Worker) { w.ActualState = "provision_failed" })
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4"}), "the failed worker is left out")
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w4"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w4")
	f.stepUntil(time.Minute, 6, func() bool { return f.upToDate().Reason == string(ReasonSurgeWorkerFailed) })
	g.Expect(f.upToDate().Message).To(ContainSubstring("the cycle's failed worker w5 keeps zone us-south-2 (3 workers) above the base"))
	g.Expect(f.upToDate().Message).To(ContainSubstring("`ibmcloud ks worker rm --cluster " + poolTestClusterID))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "never a resize above the base")

	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeHoldKeepsIBMAnswer: IBM's refusal of the growth stays on WorkersUpToDate on every reconcile of the hold, not
// only on the refusing one (status.rollout.surgeHold.message), and the message does not change between them.
func testSurgeHoldKeepsIBMAnswer(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusBadRequest, Code: "E3d61", Description: "The worker quota of the account is reached.", IncidentID: "abc"}
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	first := f.upToDate().Message
	g.Expect(f.pool.Status.Rollout.SurgeHold.Message).To(Equal("IBM refused to grow the pool to 3 workers per zone (HTTP 400, " +
		"code E3d61: The worker quota of the account is reached.)"))
	g.Expect(f.step(time.Minute)).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	g.Expect(f.upToDate().Message).To(Equal(first), "the same message on the next reconcile of the hold")
	g.Expect(first).To(ContainSubstring("HTTP 400, code E3d61: The worker quota of the account is reached."))
	g.Expect(first).NotTo(ContainSubstring("abc"))
}

// testSurgeBackToSurgingOnBound: w3, which is not due, breaks while the victims w0 and w1 drain. Before the IBM call
// the availability bound no longer holds, so the cycle goes back to Surging: the victims are uncordoned, no removal is
// sent, and the cycle waits with WorkersNotReady, its new workers up and the token released.
func testSurgeBackToSurgingOnBound(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(f.cordoned()).NotTo(BeEmpty())
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(20*time.Second, 5, func() bool { return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseSurging })
	g.Expect(f.cordoned()).To(BeEmpty(), "the victims are uncordoned")
	g.Expect(f.events()).To(ContainElement(ContainSubstring("the rolling update cycle chooses its workers again")))
	g.Expect(calls.removes()).To(BeEmpty())
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the rolling update cycle waits for worker w3"))
	g.Expect(f.lease()).To(BeNil(), "the blocked choice releases the token")
	g.Expect(calls.removes()).To(BeEmpty())
}

// testSurgeBackToSurgingTriggerGone: the owner moves spec.rollout.after ahead while w0 and w1 drain: before the IBM
// call no victim is due any more, so the cycle goes back to Surging, and there gives its own workers back.
func testSurgeBackToSurgingTriggerGone(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the cycle's own workers, never w0 or w1")
	g.Expect(f.cordoned()).NotTo(ContainElements(sdNodeName("w0"), sdNodeName("w1")))
}

// partlyTaken runs a default cycle to its removal call of w0 and w1, in which IBM takes the removal of w0 and answers
// w1's with a 500 (IBM took nothing for w1), and lists w0 as deleting: a removal IBM took only in part, as after a 5xx,
// a 429 or a timeout on a later call of the send loop.
func (f *rolloutFixture) partlyTaken(calls *surgeCalls) {
	f.t.Helper()
	g := NewWithT(f.t)
	calls.refuseOnce = map[string]error{"w1": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeFalse())
	f.workers = withState(f.workers, WorkerStateDeleting, "w0")
}

// leavesOutW1 checks that, once DisruptionSettleDelay has passed since the call, the cycle left w1 out of its removal
// (narrowAfterCall): never sent again, its Node uncordoned with a NodeUncordoned event that says why, and the removal
// going on with w0 alone; then that w1's zone gives the cycle's own new worker w5 back by name once w0 is gone
// (settleZonesAboveBase), never w1, and that the pool is resized back to its base. It returns after the resize back.
//
// Parameters:
//   - g is the test's Gomega.
//   - f is the fixture after partlyTaken.
//   - calls are the cycle's recorded IBM calls.
//   - why is the event's reason for leaving w1 out, after "IBM did not take the removal of worker w1, and ".
func leavesOutW1(g Gomega, f *rolloutFixture, calls *surgeCalls, why string) {
	f.t.Helper()
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "w1 is never sent again")
	g.Expect(f.cordoned()).NotTo(ContainElement(sdNodeName("w1")))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not take the removal of worker w1, and " + why))
	g.Expect(f.events()).To(ContainElement("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: IBM " +
		"did not take the removal of worker w1, and " + why + "; the rolling update cycle leaves it out and goes on with worker w0"))

	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "w1's zone gives the cycle's own worker back, never w1")
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}))
}

// testSurgePartialRemovalRolloutAfterMoved: Manual stays manual after a partly taken removal. IBM took w0's removal
// but not w1's; the owner then moves spec.rollout.after of the Manual pool ahead, so w1 is no longer due. The removal
// of w0 runs to its end, but w1, which IBM never took, is left out and kept, never replaced; the cycle ends at the
// base.
func testSurgePartialRemovalRolloutAfterMoved(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	leavesOutW1(g, f, calls, "worker w1 is no longer due")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgePartialRemovalPolicyManual: testSurgePartialRemovalRolloutAfterMoved with a pool whose workers are a minor
// behind under Automatic, set back to Manual after the partly taken call: w1 is not due under Manual and is never
// replaced.
func testSurgePartialRemovalPolicyManual(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.minorBehind("w0", "w1", "w2", "w3")
	f.pool.Spec.Rollout.After = metav1.Time{}
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
	leavesOutW1(g, f, calls, "worker w1 is no longer due")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgePartialRemovalCARotationRemoved: a cycle that only a CA rotation drives (an Automatic pool whose workers
// are older than the rotation's cutoff, no spec.rollout.after); after the partly taken call the owner removes
// spec.certificateAuthority.rotateAfter, so the rotation no longer asks for w1, which is never replaced.
func testSurgePartialRemovalCARotationRemoved(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	f.pool.Spec.Rollout.After = metav1.Time{}
	withCACutoff(f.cp)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.updateControlPlane(func(cp *controlplanev1.IBMCloudManagedControlPlane) {
		cp.Spec.CertificateAuthority.RotateAfter = metav1.Time{}
	})
	leavesOutW1(g, f, calls, "worker w1 is no longer due")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgePartialRemovalKeepsTheBound: with the default maxUnavailable 0, IBM took w0's removal but not w1's, and w5,
// the cycle's new worker in w1's zone, turns critical before the call is repeated. Sending w1 again would leave 3
// available workers (w2, w3, w4) of the 4 desired: w1 is left out and kept, so the pool never goes below desired, and
// w1's zone gives the critical w5 back instead. w1 stays due for a later cycle.
func testSurgePartialRemovalKeepsTheBound(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.setWorker("w5", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	leavesOutW1(g, f, calls, "removing it would leave fewer available workers than the 4 desired minus maxUnavailable 0")
}

// testSurgePartialRemovalRetaken: the control of the four tests above. Nothing changes after the partly taken call: w1
// is still due and the bound holds, so once DisruptionSettleDelay has passed the call is sent again for w1 alone, and
// the removal goes on with both victims.
func testSurgePartialRemovalRetaken(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	// IBM deletes w0: the pre-call gate holds every call while a worker of the cluster changes (CheckDisruption rule 1).
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w1"}), "the call is repeated for w1 only")
	g.Expect(calls.last(t).at.Sub(calls.calls[1].at)).To(BeNumerically(">=", DisruptionSettleDelay))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.cordoned()).To(ContainElement(sdNodeName("w1")))
}

// testSurgePartialRemovalWaitsForWorkload: a repeated call needs the same reading as the first (whether w1 is still due,
// whether the bound holds), and neither can be read without the workload cluster. With it not connected and the drain
// time limits run out (so the drain alone would not hold the call), w1 is neither sent again nor left out: the cycle
// keeps its choice and its cordons and waits. Once the workload cluster is back, w1 is still wanted and sent again.
func testSurgePartialRemovalWaitsForWorkload(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	connected := f.clusterCache
	f.setClusterCache(clustercache.NewFakeEmptyClusterCache())
	for range 2 * int(DisruptionSettleDelay/time.Minute) {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "no call without the workload cluster")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "nothing is left out without it either")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("can read neither whether worker w1 is still due nor whether removing " +
		"it keeps the available workers at or above the 4 desired minus maxUnavailable 0"))
	g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the cycle")

	f.setClusterCache(connected)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w1"}))
}

// testSurgeUntakenCallGivenUp: IBM answered the removal of w0 with a 500, which stops the send loop, so IBM took
// neither victim. The owner then moves spec.rollout.after of the Manual pool ahead. Once IBM's listing shows that it
// took nothing (DisruptionSettleDelay after the call), the removal is given up as before a call (CallNotTaken): back to
// Surging, the victims uncordoned, and the cycle gives its own new workers back; w0 and w1 are never sent again.
func testSurgeUntakenCallGivenUp(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w0": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w0"}), "the send loop stops at IBM's first error")
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+10, func() bool { return slices.Contains(calls.removes(), "w4") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w4", "w5"}), "the cycle's own workers, never w0 or w1 again")
	g.Expect(f.cordoned()).NotTo(ContainElements(sdNodeName("w0"), sdNodeName("w1")))
}

// testSurgeUntakenCallMixedGivenUp: IBM took neither victim (a 500 for w0 stops the send loop), and then only w1 stops
// being due (its Node is renewed after spec.rollout.after) while w0 stays due. A call IBM took for no victim is decided
// as a whole, as before the call: the removal is given up (both Nodes uncordoned, back to Surging) and the cycle
// chooses again, never narrowed to w0 alone.
func testSurgeUntakenCallMixedGivenUp(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w0": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w0"}), "the send loop stops at IBM's first error")
	g.Expect(f.cordoned()).To(ContainElements(sdNodeName("w0"), sdNodeName("w1")))
	f.renewNode("w1", f.clock.Now())
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+10, func() bool {
		return !slices.Equal(f.pool.Status.Disruption.WorkerIDs, []string{"w0", "w1"})
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).NotTo(Equal([]string{"w0"}), "never narrowed to the victim still due")
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "the removal is given up")
	g.Expect(f.cordoned()).NotTo(ContainElements(sdNodeName("w0"), sdNodeName("w1")), "both Nodes are uncordoned")
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes"),
		HaveSuffix("the rolling update cycle chooses its workers again"))))
	g.Expect(calls.removes()).To(Equal([]string{"w0"}), "w0 is not sent again on its own")
}

// availableBesides counts the pool's workers that IBM lists deployed and normal, except skip: the available workers a
// removal of skip leaves (the fixture's Nodes are Ready and soaked, so IBM's state decides).
func availableBesides(f *rolloutFixture, skip ...string) int {
	n := 0
	for _, w := range f.workers {
		if w.PoolID == poolTestPoolID && w.ActualState == WorkerStateDeployed && w.HealthState == "normal" &&
			w.PendingOperation == "" && !slices.Contains(skip, w.ID) {
			n++
		}
	}
	return n
}

// testSurgePartialRemovalBoundAcrossZones: with the default maxUnavailable 0, IBM took w0's removal (us-south-1) but not
// w1's (us-south-2), and then w4, the cycle's new worker in w0's zone, turns critical. Sending w1 again would leave 3
// available workers of the 4 desired, so w1 is left out. Its zone then holds three workers, and the cycle's own w5 there
// is given back only within the bound: removing it while w4 is critical would leave 3 as well. The extra round waits
// with WorkersNotReady, the token released, and gives w5 back once w4 is healthy again; the pool never has fewer than 4
// available workers when a removal is sent.
func testSurgePartialRemovalBoundAcrossZones(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "w1 is never sent again")
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not take the removal of worker w1, and removing it would " +
		"leave fewer available workers than the 4 desired minus maxUnavailable 0: the rolling update cycle leaves it out"))

	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	for range 30 {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "w5 stays while w4 is critical")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("zone us-south-2 (3 workers) holds more than the base of 2 workers " +
		"after the cycle's removal, and a worker the pool had before the cycle is gone, and removing worker w5 now would " +
		"leave fewer available workers than the 4 desired minus maxUnavailable 0 while worker w4 is not available"))
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(BeZero(), "the round has not run")
	g.Expect(f.lease()).To(BeNil(), "the waiting round releases the Cluster's disruption token")

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "w1's zone gives the cycle's own worker back, never w1")
	g.Expect(availableBesides(f, "w5")).To(BeNumerically(">=", 4), "w5 goes only while 4 workers stay available")
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgePartialRemovalUnavailableOwnGoes: testSurgePartialRemovalBoundAcrossZones with both new workers critical,
// w4 and w5. The bound fails for the extra round as well, but the round would remove only w5, which is not available:
// its removal costs the pool nothing, so it goes at once, and the cycle resizes back; the critical w4 is the next
// cycle's to wait for.
func testSurgePartialRemovalUnavailableOwnGoes(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.setWorker("w5", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}))
	g.Expect(f.upToDate().Reason).NotTo(Equal(string(ReasonWorkersNotReady)), "an unavailable worker's removal does not wait")
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
}

// testSurgePartialRemovalOwnVictimWaitsForWorkload: the victims of testSurgePartialRemovalOwnVictimLeftOut (the due w0 and
// the cycle's own w5; IBM took w0's removal only) with the workload cluster not connected. Whether the repeated call
// for w5 keeps the bound needs the Nodes' Ready conditions, and without them every worker reads as unavailable, so w5's
// removal would read as one that costs nothing: the cycle sends nothing and waits for the workload cluster, and sends
// w5 again once it is back.
func testSurgePartialRemovalOwnVictimWaitsForWorkload(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
	f.renewNode("w1", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w5": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	connected := f.clusterCache
	f.setClusterCache(clustercache.NewFakeEmptyClusterCache())
	for range 2 * int(DisruptionSettleDelay/time.Minute) {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}), "no call without the workload cluster")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM cannot read whether removing worker w5, the cycle's own, " +
		"keeps the available workers at or above the 4 desired minus maxUnavailable 0"))

	f.setClusterCache(connected)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5", "w5"}))
}

// testSurgePartialRemovalOwnVictimLeftOut: us-south-2 has no due worker (w1 and w3 joined after spec.rollout.after), so
// the cycle's victims are the due w0 and its own w5. IBM takes w0's removal and answers w5's with a 500; then w4, the
// cycle's new worker in w0's zone, turns critical. Sending w5 again would leave 3 available workers of the 4 desired,
// and so, in schedulable workers, would keeping w5's Node cordoned, which the bound counts as available: w5 is left out,
// its Node uncordoned, while IBM still removes w0, whose removal runs to its end with the token. Once IBM lists w0
// deleted, us-south-2 holds three workers, and the resize back's extra round waits for the bound with the Cluster's
// disruption token released, for as long as w4 stays critical (12 hours here), with no Node of the cycle cordoned and
// no IBM call. Once w4 is healthy again, w5 is drained again (the pod it took meanwhile is evicted) and given back by
// name within the bound, and the cycle resizes back and ends.
func testSurgePartialRemovalOwnVictimLeftOut(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w1", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w5": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w5"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}))
	g.Expect(f.cordoned()).To(ContainElement("10.0.9.2"), "w5's Node (addSurgeWorkers) is drained for the call")
	f.workers = withState(f.workers, WorkerStateDeleting, "w0")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w5")
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}), "the removal goes on with the worker IBM took")
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}), "w5 is not sent again while w4 is critical")
	g.Expect(f.cordoned()).NotTo(ContainElement("10.0.9.2"), "w5's Node is uncordoned")
	g.Expect(f.events()).To(ContainElement("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: IBM " +
		"did not take the removal of worker w5, the cycle's own new worker, and removing it would leave fewer available " +
		"workers than the 4 desired minus maxUnavailable 0; the rolling update cycle leaves it out and goes on with worker w0"))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not take the removal of worker w5, the cycle's own new " +
		"worker, and removing it would leave fewer available workers than the 4 desired minus maxUnavailable 0: the " +
		"rolling update cycle leaves it out, with CAPIBM's cordon reverted, and goes on with worker w0; a zone left above " +
		"the base gives the cycle's own new worker back once the availability bound allows"))
	g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the removal IBM carries out")

	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	for range 12 * 12 { // 12 hours in 5-minute reconciles
		f.step(5 * time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}), "no IBM call while w4 is critical")
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize back while us-south-2 holds more than the base")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("zone us-south-2 (3 workers) holds more than the base of 2 workers " +
		"after the cycle's removal, and a worker the pool had before the cycle is gone, and removing worker w5 now would " +
		"leave fewer available workers than the 4 desired minus maxUnavailable 0 while worker w4 is not available"))
	g.Expect(f.lease()).To(BeNil(), "the waiting round releases the Cluster's disruption token")
	g.Expect(f.cordoned()).NotTo(ContainElement("10.0.9.2"), "w5 serves the workload meanwhile")
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(BeZero(), "the round has not run")
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(1))), "w0, the worker IBM took, is counted")
	// Uncordoned, w5 takes workload again.
	g.Expect(f.workload.Create(context.Background(), workloadPod("web-w5", "10.0.9.2"))).To(Succeed())

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5", "w5"}), "the extra round gives w5 back by name")
	g.Expect(f.cordoned()).To(ContainElement("10.0.9.2"), "w5 is drained again before the call")
	g.Expect(f.calls.all()).To(ContainElement("evict apps/web-w5"), "the pod w5 took meanwhile is evicted")
	g.Expect(availableBesides(f, "w5")).To(BeNumerically(">=", 4), "w5 goes only while 4 workers stay available")
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgePartialRemovalUnavailableOwnVictimSent: the victims of testSurgePartialRemovalOwnVictimLeftOut, but w5, the
// cycle's own victim IBM did not take, turns critical as well as w4. The bound fails (3 available workers besides w5),
// yet removing w5 takes away no available worker: it is neither left out nor uncordoned, and the removal is sent again
// for it once DisruptionSettleDelay has passed, rather than giving it back in an extra round later.
func testSurgePartialRemovalUnavailableOwnVictimSent(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w1", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w5": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.setWorker("w5", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	g.Expect(availableBesides(f, "w5")).To(Equal(3), "the bound fails: w4 is critical")
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w5", "w5"}), "w5's removal costs the pool nothing")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w5"}), "w5 is never left out")
	g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Normal NodeUncordoned")))
}

// testSurgeExtraRoundLeavesOwnVictimOut: only w0 and w1 are due; after their removal IBM adds w6 to us-south-1 and w7
// to us-south-2, so both zones hold three workers, and the extra round drains w6 and w7 (both took workload) and
// removes them by name. IBM takes w6's removal and answers w7's with a 500; then w4 turns critical, so sending w7 again
// would leave 3 available workers of the 4 desired: w7 is left out, its Node uncordoned (event NodeUncordoned), and the
// message says that this round is the cycle's one. Once IBM lists
// w6 deleted, us-south-2 still holds three workers, and the cycle holds as WaitingForPoolSize with the token released
// and no Node of the cycle cordoned. It runs no second round, also once w4 is healthy again: the one round is what keeps
// the cycle from following workers IBM adds again without end, and IBM's listing cannot tell w7 from such a worker.
// Once a person removed w7, the cycle resizes back and ends.
func testSurgeExtraRoundLeavesOwnVictimOut(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.addWorker("w6", "us-south-1", poolTestNow)
	f.addWorker("w7", "us-south-2", poolTestNow)
	for _, id := range []string{"w6", "w7"} {
		g.Expect(f.workload.Create(context.Background(), workloadPod("web-"+id, "node-"+id))).To(Succeed())
	}
	calls.refuseOnce = map[string]error{"w7": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.stepUntil(20*time.Second, 20, func() bool { return len(calls.removes()) == 4 })
	g.Expect(f.cordoned()).To(ContainElements("node-w6", "node-w7"), "the round drains its workers before the call")
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6", "w7"}))
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	f.workers = withState(f.workers, WorkerStateDeleting, "w6")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w7")
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w6"}))
	g.Expect(f.cordoned()).NotTo(ContainElement("node-w7"))
	g.Expect(f.events()).To(ContainElement("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: IBM " +
		"did not take the removal of worker w7, the cycle's own new worker, and removing it would leave fewer available " +
		"workers than the 4 desired minus maxUnavailable 0; the rolling update cycle leaves it out and goes on with worker w6"))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not take the removal of worker w7, the cycle's own new " +
		"worker, and removing it would leave fewer available workers than the 4 desired minus maxUnavailable 0: the " +
		"rolling update cycle leaves it out, with CAPIBM's cordon reverted, and goes on with worker w6; this is the " +
		"cycle's one removal round above the base, so a zone it leaves above the base holds the cycle until the workers " +
		"above the base are removed by name"))

	f.workers = withState(f.workers, WorkerStateDeleted, "w6")
	f.stepUntil(time.Minute, 20, func() bool { return f.upToDate().Reason == string(ReasonWaitingForPoolSize) })
	g.Expect(f.upToDate().Message).To(ContainSubstring("zone us-south-2 (3 workers) still holds more than the base of 2 " +
		"workers after the cycle's one removal round above the base: IBM added workers there again, or did not take the " +
		"round's removal of a worker that the round then left out because too few workers were available to send it again"))
	g.Expect(f.lease()).To(BeNil(), "the hold releases the Cluster's disruption token")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	for range 12 {
		f.step(10 * time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6", "w7"}), "no second round, also once w4 is healthy")
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resize above the base")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForPoolSize)))
	g.Expect(f.cordoned()).NotTo(ContainElement("node-w7"))

	f.workers = withState(f.workers, WorkerStateDeleted, "w7")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
}

// testSurgeExtraRoundOwnDrainTimes: the extra round of testSurgeZoneAboveBase on a MachinePool with
// nodeVolumeDetachTimeoutSeconds 600, starting 12 minutes after the cycle's removal began its volume detach wait. The
// round is a removal of its own: its drain and its volume detach wait start with it, so w6, whose volume is still
// attached, is not removed while the round's own detach limit runs, and IBM is asked to remove it once the volume is
// detached. With the times of the cycle's removal the detach limit had run out before the round began, and IBM was
// asked to remove w6 with its volume attached.
func testSurgeExtraRoundOwnDrainTimes(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](600)
	f.renewNode("w2", poolTestNow.Add(-30*time.Second))
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	g.Expect(f.pool.Status.Disruption.VolumeDetachStartTime.IsZero()).To(BeFalse(), "the cycle's removal waited for detach")
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	for range 12 {
		f.step(time.Minute)
	}
	f.addWorker("w6", "us-south-1", poolTestNow)
	g.Expect(f.workload.Create(context.Background(), attachedVolume("node-w6"))).To(Succeed())
	f.stepUntil(20*time.Second, 10, func() bool { return slices.Equal(f.pool.Status.Disruption.WorkerIDs, []string{"w6"}) })
	roundStart := f.clock.Now()
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(BeTemporally("==", roundStart), "the round's drain starts with it")
	for range 15 { // 5 minutes, within the round's detach limit of 600 seconds
		f.step(20 * time.Second)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "w6's volume is still attached")
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	g.Expect(f.pool.Status.Disruption.VolumeDetachStartTime.Time).To(BeTemporally(">=", roundStart), "the round's own detach wait")
	g.Expect(f.workload.Delete(context.Background(), attachedVolume("node-w6"))).To(Succeed())
	f.stepUntil(20*time.Second, 10, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w6"}))
}

// testSurgeGiveBackCordonsNodesWithoutPods: the owner moves spec.rollout.after of the Manual pool ahead once IBM grew
// it, so the cycle gives its new workers w4 and w5 back; their Nodes hold no pod to evict. The drain still cordons both
// Nodes and excludes them from load balancers before IBM is asked to remove the workers, as before every removal of a
// worker (Cluster API's drain before it deletes a Machine), so that neither the scheduler nor a load balancer sends them
// anything while IBM removes them. Under the exclude-node-draining annotation nothing is cordoned, by design, and the
// removal goes on.
func testSurgeGiveBackCordonsNodesWithoutPods(t *testing.T) {
	for _, excluded := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclude-node-draining %t", excluded), func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			if excluded {
				f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: ""}
			}
			calls := f.recordSurgeCalls()
			f.grown(calls, poolTestNow)
			f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
			var atCall []corev1.Node
			for range 30 {
				f.step(20 * time.Second)
				if len(calls.removes()) > 0 {
					atCall = readNodes(t, f.workload)
					break
				}
			}
			g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the cycle gives its own new workers back")
			victims := 0
			for _, node := range atCall {
				if node.Name != "10.0.9.1" && node.Name != "10.0.9.2" {
					continue
				}
				victims++
				if excluded {
					g.Expect(node.Spec.Unschedulable).To(BeFalse(), node.Name)
					g.Expect(node.Labels).NotTo(HaveKey(corev1.LabelNodeExcludeBalancers), node.Name)
					continue
				}
				g.Expect(node.Spec.Unschedulable).To(BeTrue(), "%s is cordoned before the removal by name", node.Name)
				g.Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelNodeExcludeBalancers, "true"), node.Name)
			}
			g.Expect(victims).To(Equal(2))
		})
	}
}

// testSurgeNodeRegisteredAgainCordonedAgain: the give-back of testSurgeGiveBackCordonsNodesWithoutPods with
// nodeDrainTimeoutSeconds 60, held in its volume detach wait by a volume still attached to w4's Node. Meanwhile both
// drains pass their time limit, and w5's Node is registered again without CAPIBM's cordon (its Node object deleted and
// created again). w4's drain alone reads as timed out, which would let the removal go on; w5's Node is cordoned and
// excluded from load balancers again before IBM is asked to remove the workers.
func testSurgeNodeRegisteredAgainCordonedAgain(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	f := newSurgeFixture(t)
	f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	g.Expect(f.workload.Create(ctx, attachedVolume("10.0.9.1"))).To(Succeed())
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(20*time.Second, 30, func() bool {
		return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach
	})
	g.Expect(f.cordoned()).To(ContainElements("10.0.9.1", "10.0.9.2"))
	for range 6 {
		f.step(20 * time.Second)
	}
	g.Expect(calls.removes()).To(BeEmpty(), "w4's volume is still attached")
	for _, node := range readNodes(t, f.workload) {
		if node.Name != "10.0.9.2" {
			continue
		}
		g.Expect(f.workload.Delete(ctx, &node)).To(Succeed())
		node.ResourceVersion, node.Spec.Unschedulable, node.Annotations = "", false, nil
		delete(node.Labels, corev1.LabelNodeExcludeBalancers)
		g.Expect(f.workload.Create(ctx, &node)).To(Succeed())
	}
	g.Expect(f.cordoned()).NotTo(ContainElement("10.0.9.2"))
	g.Expect(f.workload.Delete(ctx, attachedVolume("10.0.9.1"))).To(Succeed())
	var atCall []corev1.Node
	for range 30 {
		f.step(20 * time.Second)
		if len(calls.removes()) > 0 {
			atCall = readNodes(t, f.workload)
			break
		}
	}
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the cycle gives its own new workers back")
	found := false
	for _, node := range atCall {
		if node.Name == "10.0.9.2" {
			found = true
			g.Expect(node.Spec.Unschedulable).To(BeTrue(), "w5's Node is cordoned again before the removal by name")
			g.Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelNodeExcludeBalancers, "true"))
		}
	}
	g.Expect(found).To(BeTrue())
}

// testSurgeTokenRetakenCordonsBeforeTheCall: the give-back of testSurgeGiveBackCordonsNodesWithoutPods waits for a volume
// still attached to w4's Node when the Cluster's disruption token is lost (its Lease deleted, as by a person or a
// restore) and w5's Node is registered again without CAPIBM's cordon, with no pod on it. The removal takes the token
// again (the decision loop's StepAcquireToken) and observes the drain afresh, which cordons w5's Node and excludes it
// from load balancers again before IBM is asked to remove the workers.
func testSurgeTokenRetakenCordonsBeforeTheCall(t *testing.T) {
	g := NewWithT(t)
	ctx := context.Background()
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	g.Expect(f.workload.Create(ctx, attachedVolume("10.0.9.1"))).To(Succeed())
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(20*time.Second, 30, func() bool {
		return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach
	})
	g.Expect(f.cordoned()).To(ContainElements("10.0.9.1", "10.0.9.2"))
	lease := f.lease()
	g.Expect(lease).NotTo(BeNil())
	g.Expect(f.mgmt.Delete(ctx, lease)).To(Succeed())
	registerNodeAgain(t, f.workload, "10.0.9.2", "w5")
	g.Expect(f.cordoned()).NotTo(ContainElement("10.0.9.2"))
	g.Expect(f.workload.Delete(ctx, attachedVolume("10.0.9.1"))).To(Succeed())
	cordonedAtCall := map[string]bool{}
	for range 30 {
		f.step(20 * time.Second)
		if len(calls.removes()) > 0 {
			for _, name := range []string{"10.0.9.1", "10.0.9.2"} {
				cordonedAtCall[name] = cordonedFor(t, f.workload, name, f.pool)
			}
			break
		}
	}
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the cycle gives its own new workers back")
	g.Expect(cordonedAtCall).To(Equal(map[string]bool{"10.0.9.1": true, "10.0.9.2": true}),
		"both Nodes are cordoned at the call, w5's again after it registered anew")
	g.Expect(f.lease()).NotTo(BeNil(), "the removal holds the token it took again")
}

// testSurgeExtraRoundWaitsForWorkloadCluster: IBM took the cycle's removal only in part (w0 removed, w1 left out, so
// us-south-2 holds w1, w3 and the cycle's own w5 above the base). Once IBM lists w0 deleted and w4 is healthy, the extra
// round of settleZonesAboveBase chooses w5 and drains it. Then the workload cluster is no longer connected and w4, the
// cycle's new worker in us-south-1, turns critical, while the drain and volume detach limits (60 seconds each) run out.
// A worker the pool had is gone, so the round's removal of w5 must keep the availability bound, which cannot be read
// without the Nodes (without them every worker reads as unavailable, and w5's removal as one that costs nothing): no
// IBM call goes out, WaitingForWorkloadCluster names w5 and the bound, and the cycle keeps its choice. Removing w5
// would leave 3 available workers of the 4 desired with maxUnavailable 0. Once w4 is healthy and the workload cluster
// connected again, the round removes w5 by name.
func testSurgeExtraRoundWaitsForWorkloadCluster(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 20, func() bool { return f.upToDate().Reason == string(ReasonWorkersNotReady) })
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(20*time.Second, 20, func() bool { return slices.Equal(f.pool.Status.Disruption.WorkerIDs, []string{"w5"}) })
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "the round has not called IBM yet")

	connected := f.disconnect()
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	for range 30 {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}),
		"w5 is not removed while the bound cannot be read, although both time limits ran out")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM cannot read whether removing worker w5, the cycle's own, " +
		"keeps the available workers at or above the 4 desired minus maxUnavailable 0; the cycle keeps its choice and " +
		"makes no IBM call until it is connected"))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w5"}), "the cycle keeps its choice")
	g.Expect(f.lease()).NotTo(BeNil(), "and the token: no other pool can drain without the Nodes either")

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.setClusterCache(connected)
	f.stepUntil(20*time.Second, 20, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}))
	g.Expect(availableBesides(f, "w5")).To(BeNumerically(">=", 4), "the bound holds at the call")
}

// testSurgeMovedAfterPartialRemoval: the state of testSurgePartialRemovalBoundAcrossZones (IBM removed w0 but never took
// w1's removal, w4 critical) moved by clusterctl, which drops status.disruption: the cycle is rebuilt from its
// annotation, knows neither its victims nor what IBM took, and in time gives its new workers back (us-south-1 never
// reaches the grown size again). IBM's auto-rebalance is on in us-south-1 (the fixture's), so IBM may still refill the
// zone: the cycle waits for it until SurgeReadyDeadline, then gives back as SurgeWorkerStuck. IBM's listing shows that a
// worker the pool had is gone, so the give-back keeps the bound too: w5 stays while w4 is critical (WorkersNotReady, the
// token released), and goes once w4 is healthy again. While the give-back waits without the token, w1, which IBM never
// removed, is uncordoned (its Node schedulable, back in the load balancers' pools, without this pool's drain-owner
// marker, which would hold every other pool's removal).
func testSurgeMovedAfterPartialRemoval(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)), "auto-rebalance on: IBM may still refill us-south-1")
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for IBM to list the new workers in zone us-south-1 (2 of 3 workers)"))
	for range 119 {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "w5 stays while w4 is critical")
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "rebuilt from the annotation")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck),
		"the give-back came at SurgeReadyDeadline")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the rolling update cycle gives its new workers back, but a worker " +
		"the pool had before the cycle is gone, and removing worker w5 now would leave fewer available workers than the 4 " +
		"desired minus maxUnavailable 0 while worker w4 is not available"))
	g.Expect(f.lease()).To(BeNil(), "the waiting give-back releases the Cluster's disruption token")
	expectUncordoned(g, f, sdNodeName("w1"))
	g.Expect(f.events()).To(ContainElement(lostRemovalUncordoned(1)))

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "only the cycle's own surplus, never w1")
	g.Expect(availableBesides(f, "w5")).To(BeNumerically(">=", 4))
}

// testSurgeMovedAfterPartialRemovalRebalanceOff: the state of testSurgeMovedAfterPartialRemoval with every worker healthy
// and IBM's answer to removeWorker, which turns the victim zone's auto-rebalance off until the next resize. us-south-1
// holds its new worker w4 but only 2 of the grown 3 workers: IBM owes no growth there, so the rebuilt cycle neither waits
// for one until SurgeReadyDeadline nor asks for `ibmcloud ks worker-pool rebalance` (which would make IBM add a worker),
// records no SurgeWorkerStuck hold, gives w5 back within minutes as the cycle before the move would, and resizes back.
func testSurgeMovedAfterPartialRemovalRebalanceOff(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	for i := range f.ibmPool.Zones {
		if f.ibmPool.Zones[i].ID == "us-south-1" {
			f.ibmPool.Zones[i].AutobalanceEnabled = false
		}
	}
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).NotTo(Equal(string(ReasonAutoRebalanceDisabled)))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("worker-pool rebalance"))
	f.stepUntil(time.Minute, 10, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "only the cycle's own surplus, never w1")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "no SurgeWorkerStuck hold for a zone IBM never failed to grow")
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
}

// testSurgeMovedAfterPartialGiveBack: the cycle gives its new workers back (spec.rollout.after moved ahead, so no worker
// is due any more), and IBM takes the removal of w4 but answers w5's with a 500 (it took nothing for w5); IBM lists w4
// deleted and turns us-south-1's auto-rebalance off, as after every removal by name. Then clusterctl move drops the
// status. The rebuilt cycle finds us-south-1 at 2 of the grown 3 workers without a live new worker, but with its new
// worker w4 gone: IBM owes no growth there and adds no worker until the next resize. So the cycle neither asks for
// `ibmcloud ks worker-pool rebalance` (which would make IBM add a worker the cycle then gives back) nor waits until
// SurgeReadyDeadline to give back as SurgeWorkerStuck naming the zone's subnet; it gives w5 back at once, without a
// hold, never touches a worker the pool had, and resizes back.
func testSurgeMovedAfterPartialGiveBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w5": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(24 * time.Hour))
	f.stepUntil(20*time.Second, 30, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5"}), "the give-back")
	f.workers = withState(f.workers, WorkerStateDeleted, "w4")
	autobalanceOffIn(f, "us-south-1")
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "rebuilt from the annotation")
	g.Expect(f.upToDate().Reason).NotTo(Equal(string(ReasonAutoRebalanceDisabled)))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("worker-pool rebalance"))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w5"}), "the give-back of w5 starts at once")
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w4", "w5", "w5"}), "only w5 again, never a worker the pool had")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "no SurgeWorkerStuck hold for a zone IBM gave its new worker")
	g.Expect(f.warnings(string(surgeHoldReason(infrav1.PoolSurgeHoldSurgeWorkerStuck)))).To(BeZero())
	f.workers = withState(f.workers, WorkerStateDeleted, "w5")
	f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}))
}

// testSurgeMovedDuringDrainBlockedUncordons: clusterctl move drops the status while the cycle drains its victims w0
// and w1 (their Nodes cordoned, with this pool's drain-owner marker), and w3, which is not due, breaks. The rebuilt
// cycle chooses again, the availability bound blocks the choice, and the cycle waits without the token: it first
// uncordons the Nodes the lost removal drained (NodeUncordoned), so they take pods and load balancer traffic again and
// their marker holds no other pool's removal while it waits. Once w3 is healthy, the cycle drains and removes w0 and w1,
// both cordoned again at the call.
func testSurgeMovedDuringDrainBlockedUncordons(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })

	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "rebuilt from the annotation")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the rolling update cycle waits for worker w3"))
	g.Expect(f.lease()).To(BeNil(), "the blocked choice releases the token")
	g.Expect(f.cordoned()).To(BeEmpty(), "the Nodes the lost removal drained are uncordoned before the release")
	expectUncordoned(g, f, sdNodeName("w0"))
	expectUncordoned(g, f, sdNodeName("w1"))
	g.Expect(f.events()).To(ContainElement(lostRemovalUncordoned(2)))
	g.Expect(calls.removes()).To(BeEmpty())

	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	cordonedAtCall := map[string]bool{}
	for range 30 {
		f.step(20 * time.Second)
		if len(calls.removes()) > 0 {
			for _, id := range []string{"w0", "w1"} {
				cordonedAtCall[id] = cordonedFor(t, f.workload, sdNodeName(id), f.pool)
			}
			break
		}
	}
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	g.Expect(cordonedAtCall).To(Equal(map[string]bool{"w0": true, "w1": true}), "both cordoned again at the call")
}

// testSurgeHoldUncordonsLeftoverCordons: clusterctl move drops the status while the cycle drains w0 and w1, and w4, a
// new worker of the cycle, is not healthy, so the rebuilt cycle waits for it with the token held and the drained Nodes
// left as they are (its next choice prefers them). Then another actor resizes IBM's pool beyond the cycle's grown size:
// the cycle holds (WaitingForPoolSize) and goes on without the token, so it first uncordons the Nodes the lost removal
// drained, and calls IBM for nothing.
func testSurgeHoldUncordonsLeftoverCordons(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })

	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "rebuilt from the annotation")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)), "waiting for w4")
	g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the cycle while it waits for its new worker")
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))

	f.ibmPool = ibmPool("workers", 5, "us-south-1", "us-south-2")
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForPoolSize)))
	g.Expect(f.lease()).To(BeNil(), "the hold releases the token")
	g.Expect(f.cordoned()).To(BeEmpty(), "the Nodes the lost removal drained are uncordoned before the release")
	expectUncordoned(g, f, sdNodeName("w0"))
	expectUncordoned(g, f, sdNodeName("w1"))
	g.Expect(f.events()).To(ContainElement(lostRemovalUncordoned(2)))
	g.Expect(calls.removes()).To(BeEmpty())
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no IBM call while IBM's pool asks for more than the grown size")
}

// testSurgeMovedWhileIBMRemovesWaitKeepsItsCordon: the state of testSurgeMovedAfterPartialRemoval, but clusterctl move
// drops the status while IBM still deletes w0 (deleting, which takes IBM minutes), with IBM's auto-rebalance off in
// us-south-1 (IBM's answer to every removal by name) and w4 critical. The rebuilt cycle reads us-south-1 as depleted
// and gives its new workers back at once, but the availability bound holds w5 (WorkersNotReady), so the give-back waits
// without the token. Before the release it uncordons w1, whose removal IBM never took, and only w1: w0's Node keeps
// CAPIBM's cordon, its drain-owner marker and its load-balancer exclusion until IBM deletes the worker, so it takes no
// pod (which IBM's delete would stop without eviction or PodDisruptionBudgets) and no load-balancer traffic. The
// NodeUncordoned event counts w1 alone and says what the cycle does next. Once IBM has deleted w0 and w4 is healthy, the
// give-back removes w5 within the bound.
func testSurgeMovedWhileIBMRemovesWaitKeepsItsCordon(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	autobalanceOffIn(f, "us-south-1")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))
	f.events()
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "rebuilt from the annotation")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)), "the give-back waits for the bound")
	g.Expect(f.lease()).To(BeNil(), "the waiting give-back releases the Cluster's disruption token")
	expectCordonKept(g, f, sdNodeName("w0"))
	expectUncordoned(g, f, sdNodeName("w1"))
	g.Expect(nodeUncordonedEvents(f.events())).To(ConsistOf(lostRemovalUncordoned(1)), "w0's Node is not counted")

	for range 10 {
		f.step(time.Minute)
	}
	expectCordonKept(g, f, sdNodeName("w0"))
	g.Expect(nodeUncordonedEvents(f.events())).To(BeEmpty())
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))

	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "only the cycle's own surplus, never w1")
	g.Expect(availableBesides(f, "w5")).To(BeNumerically(">=", 4))
}

// testSurgeMovedWhileIBMRemovesGiveBackKeepsItsCordon: the state of testSurgeMovedWhileIBMRemovesWaitKeepsItsCordon
// with every worker healthy, once while IBM lists w0 deleting and once with the pending operation "delete" IBM shows
// from its acceptance of the removal until the worker is deleting (WorkerBeingRemoved). The rebuilt cycle's give-back
// of w5 starts at once; startRemoval uncordons the marked workers it does not remove, w1 only: w0's Node keeps CAPIBM's
// cordon, marker and load-balancer exclusion. The give-back's removeWorker waits while IBM changes w0
// (WaitingForSettledCluster, CheckDisruption rule 1) and goes out once IBM lists w0 deleted.
func testSurgeMovedWhileIBMRemovesGiveBackKeepsItsCordon(t *testing.T) {
	for _, tc := range []struct {
		name     string
		removing func(w *kubernetesservice.Worker)
		activity string
	}{
		{name: "deleting", removing: func(w *kubernetesservice.Worker) { w.ActualState = WorkerStateDeleting },
			activity: "worker w0 is deleting"},
		{name: "with IBM's pending delete", removing: func(w *kubernetesservice.Worker) {
			w.ActualState, w.PendingOperation = WorkerStateDeployed, "delete"
		}, activity: "worker w0 is running an IBM operation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			calls := f.recordSurgeCalls()
			f.partlyTaken(calls)
			f.setWorker("w0", tc.removing)
			autobalanceOffIn(f, "us-south-1")
			f.events()
			f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

			f.step(time.Minute)
			g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w5"}), "the give-back of w5 starts at once")
			expectCordonKept(g, f, sdNodeName("w0"))
			expectUncordoned(g, f, sdNodeName("w1"))
			g.Expect(nodeUncordonedEvents(f.events())).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 "+
				"Nodes of pool workers that the rolling update cycle does not remove"), "w0's Node is not counted")

			for range 8 {
				f.step(time.Minute)
			}
			g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
			g.Expect(f.upToDate().Message).To(ContainSubstring(tc.activity))
			g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "no removeWorker while IBM changes w0")
			expectCordonKept(g, f, sdNodeName("w0"))
			g.Expect(nodeUncordonedEvents(f.events())).To(BeEmpty())

			f.workers = withState(f.workers, WorkerStateDeleted, "w0")
			f.stepUntil(time.Minute, 10, func() bool { return slices.Contains(calls.removes(), "w5") })
			g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}), "only w5, never w1")
		})
	}
}

// testSurgeHoldKeepsCordonOfWorkerIBMRemoves: the variant of testSurgeHoldUncordonsLeftoverCordons whose lost removal IBM
// took in part: IBM still deletes w0 and never took w1's removal when clusterctl move drops the status. The rebuilt
// cycle waits for IBM to refill us-south-1 (auto-rebalance on) with the token; then another actor resizes IBM's pool
// beyond the grown size, and the hold (WaitingForPoolSize) goes on without the token. It uncordons w1 first, but w0's
// Node keeps CAPIBM's cordon, marker and load-balancer exclusion while IBM deletes the worker, and the NodeUncordoned
// event counts w1 alone.
func testSurgeHoldKeepsCordonOfWorkerIBMRemoves(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.events()
	f.pool.Status.Disruption, f.pool.Status.Rollout = infrav1.WorkerDisruptionStatus{}, infrav1.PoolRolloutStatus{}

	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)), "waiting for IBM to refill us-south-1")
	g.Expect(f.lease()).NotTo(BeNil())
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))

	f.ibmPool = ibmPool("workers", 5, "us-south-1", "us-south-2")
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForPoolSize)))
	g.Expect(f.lease()).To(BeNil(), "the hold releases the token")
	expectCordonKept(g, f, sdNodeName("w0"))
	expectUncordoned(g, f, sdNodeName("w1"))
	g.Expect(nodeUncordonedEvents(f.events())).To(ConsistOf(lostRemovalUncordoned(1)), "w0's Node is not counted")
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no IBM call while IBM's pool asks for more than the grown size")
}

// testSurgeOutOfBandPartialRemovalKeepsItsCordon: a cycle that has lost nothing drains w0 and w1 before its IBM call,
// and IBM starts removing w0 without a CAPIBM call (a person's `ibmcloud ks worker rm` or `ibmcloud ks worker replace`
// of a worker the cycle drains, or IBM's autorecovery): deleting, or with IBM's pending "delete"; IBM leaves w1 alone.
// Only part of the victims is being removed, so DecideDisruptionStep does not hold the removal for IBM
// (decideRemovedOutOfBand); w0 is no longer due, so the removal's reason goes away and the cycle goes back to Surging
// with the token (backToSurging). It uncordons w1 only: w0's Node keeps CAPIBM's cordon, its drain-owner marker and its
// load-balancer exclusion while IBM deletes the worker, so it takes no pod (which IBM's delete would stop without
// eviction or PodDisruptionBudgets) and no load-balancer traffic, and the NodeUncordoned event counts w1 alone and names
// w0. With IBM's auto-rebalance on, the cycle then waits for IBM to fill w0's zone and removes nothing for 15 minutes,
// w0's Node cordoned throughout. With it off in w0's zone (IBM's answer to a removal by name), the cycle reads the zone
// as having lost a worker and gives its new worker of the other zone back; CheckDisruption rule 1 holds that
// removeWorker while IBM still deletes w0, and once IBM lists w0 deleted only w5 goes, never w1.
func testSurgeOutOfBandPartialRemovalKeepsItsCordon(t *testing.T) {
	for _, tc := range []struct {
		name         string
		removing     func(w *kubernetesservice.Worker)
		rebalanceOff bool
	}{
		{name: "deleting", removing: func(w *kubernetesservice.Worker) { w.ActualState = WorkerStateDeleting }},
		{name: "with IBM's pending delete", removing: func(w *kubernetesservice.Worker) { w.PendingOperation = "delete" }},
		{name: "deleting, with IBM's auto-rebalance off in its zone", rebalanceOff: true,
			removing: func(w *kubernetesservice.Worker) { w.ActualState = WorkerStateDeleting }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			calls := f.recordSurgeCalls()
			f.grown(calls, poolTestNow)
			f.step(5 * time.Minute)
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
			g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
			g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "before the cycle's IBM call")
			g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))
			f.events()

			f.setWorker("w0", tc.removing)
			if tc.rebalanceOff {
				autobalanceOffIn(f, "us-south-1")
			}
			f.step(20 * time.Second)
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "back to choose again")
			g.Expect(f.pool.Status.Disruption.WorkerIDs).To(BeEmpty())
			g.Expect(f.lease()).NotTo(BeNil(), "the cycle keeps the Cluster's disruption token")
			expectCordonKept(g, f, sdNodeName("w0"))
			expectUncordoned(g, f, sdNodeName("w1"))
			g.Expect(nodeUncordonedEvents(f.events())).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 "+
				"Nodes of pool workers: the reason for the removal went away before the IBM call; uncordoning what CAPIBM "+
				"cordoned (IBM removes worker w0 without a CAPIBM call: a person's `ibmcloud ks worker rm` or `ibmcloud ks "+
				"worker replace`, or IBM's autorecovery; its Node keeps CAPIBM's cordon until IBM deletes it); the rolling "+
				"update cycle chooses its workers again"), "w0's Node is not counted")

			if !tc.rebalanceOff {
				for range 15 {
					f.step(time.Minute)
					expectCordonKept(g, f, sdNodeName("w0"))
				}
				g.Expect(nodeUncordonedEvents(f.events())).To(BeEmpty())
				g.Expect(calls.removes()).To(BeEmpty(), "no removeWorker while IBM removes w0")
				return
			}
			for range 8 {
				f.step(time.Minute)
			}
			g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w5"}), "the cycle gives its new worker back")
			g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
			g.Expect(f.upToDate().Message).To(ContainSubstring("worker w0 is deleting"))
			g.Expect(calls.removes()).To(BeEmpty(), "no removeWorker while IBM removes w0")
			expectCordonKept(g, f, sdNodeName("w0"))

			f.workers = withState(f.workers, WorkerStateDeleted, "w0")
			f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) > 0 })
			g.Expect(calls.removes()).To(Equal([]string{"w5"}), "only the cycle's own new worker, never w1")
		})
	}
}

// lostRemovalUncordoned is the NodeUncordoned event of a wait in phase Surging that goes on without the token after it
// reverted the cordon of n Nodes that a removal whose status was lost left cordoned (releaseTokenUncordoned).
func lostRemovalUncordoned(n int) string {
	return fmt.Sprintf("Normal NodeUncordoned reverted CAPIBM's cordon of %d Nodes of pool workers that a removal whose "+
		"status was lost left cordoned; the rolling update cycle waits without the Cluster's disruption token and cordons "+
		"each Node again before it removes its worker", n)
}

// nodeUncordonedEvents returns the NodeUncordoned events among events, in order.
func nodeUncordonedEvents(events []string) []string {
	return slices.DeleteFunc(slices.Clone(events), func(e string) bool { return !strings.HasPrefix(e, "Normal NodeUncordoned ") })
}

// expectCordonKept checks that Node name of the fixture's workload cluster still carries the pool's whole cordon:
// unschedulable, with the pool's drain-owner marker, and excluded from external load balancers.
//
// Parameters:
//   - g is the test's Gomega.
//   - f is the fixture.
//   - name is the Node.
func expectCordonKept(g Gomega, f *rolloutFixture, name string) {
	f.t.Helper()
	for _, node := range readNodes(f.t, f.workload) {
		if node.Name != name {
			continue
		}
		_, excluded := node.Labels[corev1.LabelNodeExcludeBalancers]
		g.Expect(node.Spec.Unschedulable).To(BeTrue(), "Node %s stays unschedulable", name)
		g.Expect(hasDrainOwner(&node, f.pool)).To(BeTrue(), "Node %s keeps the pool's drain-owner marker", name)
		g.Expect(excluded).To(BeTrue(), "Node %s stays out of the load balancers' pools", name)
		return
	}
	f.t.Fatalf("the workload cluster has no Node %s", name)
}

// autobalanceOffIn turns IBM's auto-rebalance of the fixture's IBM pool off in zone, as IBM does after a removal by name.
func autobalanceOffIn(f *rolloutFixture, zone string) {
	for i := range f.ibmPool.Zones {
		if f.ibmPool.Zones[i].ID == zone {
			f.ibmPool.Zones[i].AutobalanceEnabled = false
		}
	}
}

// expectUncordoned checks that Node name of the fixture's workload cluster carries none of the pool's cordon:
// schedulable, without the pool's drain-owner marker, and not excluded from external load balancers.
//
// Parameters:
//   - g is the test's Gomega.
//   - f is the fixture.
//   - name is the Node.
func expectUncordoned(g Gomega, f *rolloutFixture, name string) {
	f.t.Helper()
	for _, node := range readNodes(f.t, f.workload) {
		if node.Name != name {
			continue
		}
		_, excluded := node.Labels[corev1.LabelNodeExcludeBalancers]
		g.Expect(node.Spec.Unschedulable).To(BeFalse(), "Node %s is schedulable", name)
		g.Expect(hasDrainOwner(&node, f.pool)).To(BeFalse(), "Node %s carries no drain-owner marker of the pool", name)
		g.Expect(excluded).To(BeFalse(), "Node %s is back in the load balancers' pools", name)
		return
	}
	f.t.Fatalf("the workload cluster has no Node %s", name)
}

// testSurgeExtraRoundBackToResizeBack: the extra round of testSurgePartialRemovalBoundAcrossZones starts once w4 is
// healthy, and w4 turns critical again before the round's removeWorker. The pre-call check applies the bound to the
// round as the choice did, and the round goes back to the resize back (never to Surging, whose growth rules would take
// us-south-1, left short by the cycle's removal, for a growth IBM has not finished): w5 is uncordoned, the round is not
// counted, and it starts again once w4 is healthy.
func testSurgeExtraRoundBackToResizeBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.partlyTaken(calls)
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	f.workers = withState(f.workers, WorkerStateDeleted, "w0")
	f.stepUntil(time.Minute, 20, func() bool { return f.upToDate().Reason == string(ReasonWorkersNotReady) })
	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(20*time.Second, 20, func() bool { return slices.Equal(f.pool.Status.Disruption.WorkerIDs, []string{"w5"}) })
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "the round has not called IBM yet")

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(20*time.Second, 20, func() bool { return len(f.pool.Status.Disruption.WorkerIDs) == 0 })
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval), "back to the resize back")
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(BeZero(), "a round that made no call is not counted")
	g.Expect(f.cordoned()).NotTo(ContainElement("10.0.9.2"), "w5's Node (addSurgeWorkers) is uncordoned")
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))

	f.setWorker("w4", func(w *kubernetesservice.Worker) { w.HealthState = "normal" })
	f.stepUntil(time.Minute, 20, func() bool { return slices.Contains(calls.removes(), "w5") })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1", "w5"}))
	g.Expect(f.pool.Status.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
}

// testSurgePartialRemovalWithoutNode: an Automatic pool whose CA rotation counts w1 by the control plane's listing only
// (w1 never joined: it has no Node). IBM takes w0's removal but not w1's; the owner then removes rotateAfter, so w1 is
// no longer due and is left out. No Node was uncordoned, so no NodeUncordoned event is emitted, and the condition says
// that the cycle leaves w1 out without claiming an uncordon.
func testSurgePartialRemovalWithoutNode(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	f.pool.Spec.Rollout.After = metav1.Time{}
	withCACutoff(f.cp)
	f.cp.Status.CertificateAuthority.Rotation.Workers = controlplanev1.CertificateAuthorityRotationWorkers{
		ListTime: metav1.NewTime(poolTestNow.Add(-time.Hour)), Step: CARotationStatusReadyForRotation,
		IDs: []string{"w0", "w1", "w2", "w3"}}
	g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w1")}})).To(Succeed())
	calls := f.recordSurgeCalls()
	calls.refuseOnce = map[string]error{"w1": &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusInternalServerError, Code: "E0004"}}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) == 2 })
	f.workers = withState(f.workers, WorkerStateDeleting, "w0")
	f.updateControlPlane(func(cp *controlplanev1.IBMCloudManagedControlPlane) {
		cp.Spec.CertificateAuthority.RotateAfter = metav1.Time{}
	})
	f.stepUntil(time.Minute, 2*int(DisruptionSettleDelay/time.Minute)+4, func() bool {
		return !slices.Contains(f.pool.Status.Disruption.WorkerIDs, "w1")
	})
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Normal NodeUncordoned")), "no Node was uncordoned")
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not take the removal of worker w1, and worker w1 is no " +
		"longer due: the rolling update cycle leaves it out and goes on with worker w0"))
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeGuardBlockedMidCycle: MachinePool spec.replicas becomes 5, which two zones cannot divide, after IBM took the
// growth: the cycle completes at its recorded base (settleSurge), and WorkerPoolReady reports the guard.
func testSurgeGuardBlockedMidCycle(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.machinePool.Spec.Replicas = ptr.To[int32](5)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the cycle goes on at its base")
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).To(
		Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason))
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) == 2 })
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "back to the recorded base")
}

// withStrategy sets spec.rollout.strategy.rollingUpdate's maxSurge and maxUnavailable; "" leaves a field omitted.
func (f *rolloutFixture) withStrategy(maxSurge, maxUnavailable string) {
	f.pool.Spec.Rollout.Strategy = strategyOf(maxSurge, maxUnavailable)
}

// testSurgeGuardBlockedPercentSurge (Surging): testSurgeGuardBlockedMidCycle with maxSurge 50%, 1 of the 2 workers per
// zone. The guard leaves no valid size; the cycle resolves the percentage against its recorded base
// (ResolveCycleStrategy), not against 0, so it still surges: it removes the due w0 and w1, never its own w4 and w5, and
// resizes back to the base.
func testSurgeGuardBlockedPercentSurge(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.withStrategy("50%", "")
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.machinePool.Spec.Replicas = ptr.To[int32](5)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the cycle goes on at its base, as with maxSurge 1")
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).To(
		Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason))
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) == 2 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "never the cycle's own w4 and w5")
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "back to the recorded base")
}

// testSurgeGuardBlockedKeepsMaxUnavailable (Draining): testSurgeBackToSurgingOnBound with maxSurge 50% and a guard that
// fails while w0 and w1 drain. Resolved against 0, maxSurge and maxUnavailable would both be 0 and Deployment's rule
// would raise maxUnavailable to 1, which let the removal take the pool to 3 available workers of the 4 desired.
// Resolved against the base, maxUnavailable stays 0: the cycle goes back to Surging, sends no removal and waits with
// WorkersNotReady, the token released.
func testSurgeGuardBlockedKeepsMaxUnavailable(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.withStrategy("50%", "")
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.machinePool.Spec.Replicas = ptr.To[int32](5)
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(20*time.Second, 5, func() bool { return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseSurging })
	for range 3 {
		f.step(time.Minute)
	}
	g.Expect(calls.removes()).To(BeEmpty(), "with maxUnavailable 0 no due worker goes while w3 is unavailable")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWorkersNotReady)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("than the 4 desired minus maxUnavailable 0"))
	g.Expect(f.lease()).To(BeNil(), "the blocked choice releases the token")
}

// testSurgeGuardBlockedPercentUnavailable: maxUnavailable 25%, 1 of the 4 desired workers. A guard that fails after the
// growth keeps it 1 (resolved against 0 it was 0, one victim fewer than the owner allows): the cycle chooses the same
// victims as the same cycle without the guard, the per-zone excess w0 and w1 and one extra due worker, and removes
// them.
func testSurgeGuardBlockedPercentUnavailable(t *testing.T) {
	g := NewWithT(t)
	victims := func(guard bool) ([]string, []string) {
		f := newSurgeFixture(t)
		f.withStrategy("", "25%")
		calls := f.recordSurgeCalls()
		f.grown(calls, poolTestNow)
		if guard {
			f.machinePool.Spec.Replicas = ptr.To[int32](5)
		}
		f.step(5 * time.Minute)
		chosen := slices.Clone(f.pool.Status.Disruption.WorkerIDs)
		f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) == len(chosen) })
		return chosen, calls.removes()
	}
	reference, referenceRemoved := victims(false)
	g.Expect(reference).To(HaveLen(3), "the per-zone excess and one extra due worker")
	g.Expect(reference).To(ContainElements("w0", "w1"))
	chosen, removed := victims(true)
	g.Expect(chosen).To(Equal(reference), "a failing guard does not change what maxUnavailable 25% means for the cycle")
	g.Expect(removed).To(Equal(referenceRemoved))
}

// testSurgeGrowthDuringRemovalKeepsBound (the same rule while the guards pass): maxUnavailable 25% lets the cycle
// remove w0, w1 and w2 (1 of the base's 4 desired workers more than it added). The MachinePool grows to 8 workers per
// zone while they drain, and w3, which is not due, breaks. The bound before the IBM call is the base's 4 desired minus
// 25% of them: resolved against the MachinePool's 16, maxUnavailable 4 let the removal leave 2 available workers. The
// cycle goes back to Surging without a removal and then folds the growth into its base.
func testSurgeGrowthDuringRemovalKeepsBound(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.withStrategy("", "25%")
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1", "w2"}))
	f.machinePool.Spec.Replicas = ptr.To[int32](16)
	f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
	f.stepUntil(20*time.Second, 5, func() bool { return f.pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseSurging })
	g.Expect(calls.removes()).To(BeEmpty(), "2 available workers are fewer than the base's 4 desired minus 1")
	g.Expect(f.pool.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(4))),
		"status.rollout publishes the strategy for the MachinePool's size, the next cycle's")
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 9}), "the growth is folded into the cycle: base 8 plus its surge")
	g.Expect(calls.removes()).To(BeEmpty())
}

// testSurgeRecordWithoutBase: a cycle record without a base (which neither the API nor the annotation parser accepts)
// fails the reconcile with an error naming it, whether the guards pass (ResolveCycleStrategy) or not (FollowSurgeCycle's
// validation, after settleSurge fell back to the defaults), and sends no IBM call (gomock fails the test on any).
func testSurgeRecordWithoutBase(t *testing.T) {
	for _, tc := range []struct {
		replicas int32
		want     string
	}{{4, "status.disruption.surge.baseSizePerZone is 0"}, {5, "Record has base 0"}} {
		g := NewWithT(t)
		f := newSurgeFixture(t)
		f.machinePool.Spec.Replicas = ptr.To(tc.replicas)
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
			Phase: infrav1.WorkerDisruptionPhaseSurging, Surge: infrav1.SurgeCycleStatus{SurgePerZone: 1,
				NewestWorkerBefore: "w3", ResizeRequestTime: metav1.NewTime(poolTestNow)}}
		outcome := f.step(0)
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient), "replicas %d", tc.replicas)
		g.Expect(outcome.Err).To(MatchError(ContainSubstring(tc.want)), "replicas %d", tc.replicas)
	}
}

// testSurgeGuardBlockedDrops: a failing guard while IBM never showed the growth drops the cycle after the settle delay,
// without an IBM call.
func testSurgeGuardBlockedDrops(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.machinePool.Spec.Replicas = ptr.To[int32](5)
	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "IBM may still take it")
	f.step(3 * time.Minute)
	f.ended(g)
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
}

// testSurgeCARotationWaitsForPendingWorker: the control plane's CA rotation counts w0 by its create-step listing; w0
// never joined (no Node) and IBM keeps it provision_pending, as it does for a worker whose subnet has no free address
// (IBM retries it about every 92 seconds and never fails it, observed on IBM Cloud 2026-11-29; RemoveWorkerTakesFailedWorkers).
// Like every worker IBM is still changing, it holds every removal of the cluster (CheckDisruption rule 1), the
// rotation's replacement of w0 itself included, under the default surge strategy and the in-place one alike: IBM retries
// such a worker until it recovers (confirmed by the IKS API team, 2026-11-23), and replacing it would not help while its
// zone cannot place a worker, because the replacement, or a surge cycle's new worker there, waits for an address too
// and then holds rule 1 in turn. So nothing is sent, and after WorkerStuckAfter WorkersUpToDate names w0 as
// WorkerOperationStuck, which is how the owner learns what the rotation waits for. Once IBM settles w0 (a person freed
// an address, and IBM deployed it at its next attempt), the rotation's replacements start: the surge path grows the
// pool, the in-place path replaces w0 first (it has no Node).
func testSurgeCARotationWaitsForPendingWorker(t *testing.T) {
	for _, strategy := range []string{"surge", "in-place"} {
		t.Run(strategy, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			f.pool.Spec.Rollout.After = metav1.Time{}
			f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
			if strategy == "in-place" {
				f.pool.Spec.Rollout.Strategy = strategyOf("0", "1")
			}
			withCACutoff(f.cp)
			rotation := &f.cp.Status.CertificateAuthority.Rotation
			rotation.Workers = controlplanev1.CertificateAuthorityRotationWorkers{
				ListTime: metav1.NewTime(rotation.ReplaceWorkersCreatedBefore.Add(-time.Minute)),
				Step:     CARotationStatusCreateInProgress, IDs: []string{"w0", "w1", "w2", "w3"}}
			g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w0")}})).
				To(Succeed())
			f.setWorker("w0", func(w *kubernetesservice.Worker) { w.ActualState = "provision_pending" })
			f.transitionalSince = map[string]time.Time{"w0": poolTestNow}
			calls := f.recordSurgeCalls()
			var replaced []string
			f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, gomock.Any(), true).DoAndReturn(
				func(_ context.Context, _, _, id string, _ bool) error { replaced = append(replaced, id); return nil }).AnyTimes()
			for range 6 * 60 {
				f.step(time.Minute)
			}
			g.Expect(calls.calls).To(BeEmpty(), "no growth and no removal while IBM keeps w0 pending")
			g.Expect(replaced).To(BeEmpty(), "no replace while IBM keeps w0 pending")
			g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
			g.Expect(f.upToDate().Message).To(ContainSubstring("worker w0 is provision_pending; workers are removed only " +
				"while no worker of the cluster is changing; WorkerOperationStuck: IBM has been changing worker w0 for more than 60 minutes"))
			g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(HaveValue(BeEquivalentTo(4)), "w0 still counts for the rotation")

			f.setWorker("w0", func(w *kubernetesservice.Worker) { w.ActualState = WorkerStateDeployed })
			f.stepUntil(time.Minute, 10, func() bool { return len(calls.calls)+len(replaced) > 0 })
			if strategy == "surge" {
				g.Expect(calls.resizes()).To(Equal([]int64{3}), "the cycle grows the pool for the rotation")
				return
			}
			g.Expect(replaced).To(Equal([]string{"w0"}), "the worker without a Node is replaced first")
		})
	}
}

// testSurgeCARotationCount: while a CA rotation waits for the workers, the pool counts the cycle's victims IBM is
// removing until IBM lists them deleted, so the control plane does not ask IBM to rotate in between.
func testSurgeCARotationCount(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	withCACutoff(f.cp)
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w1")
	NewWithT(t).Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w0")}})).To(Succeed())
	NewWithT(t).Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w1")}})).To(Succeed())
	f.step(time.Minute)
	g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(HaveValue(Equal(int32(4))),
		"w2 and w3 are older than the cutoff; w0 and w1 are still removed by IBM")
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.step(time.Minute)
	g.Expect(f.pool.Status.CARotation.WorkersToReplace).To(HaveValue(Equal(int32(2))))
}

// testSurgeResizeBackRaisesBase: the MachinePool asks for 4 workers per zone while the victims are removed: the resize
// back raises the base first (record and annotation) and asks IBM for 4, never for 2. The size the pool had before the
// cycle stays 2.
func testSurgeResizeBackRaisesBase(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.machinePool.Spec.Replicas = ptr.To[int32](8)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4}))
	persisted := calls.last(t).persisted
	g.Expect(persisted.disruption.Surge.BaseSizePerZone).To(Equal(int32(4)), "the raised base is persisted before the resize")
	g.Expect(persisted.disruption.Surge.SizePerZoneBefore).To(Equal(int32(2)), "raising the base keeps the size before")
	g.Expect(persisted.annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"baseSizePerZone":4`))
	g.Expect(persisted.annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"sizePerZoneBefore":2`))
}

// testSurgeRefillRaisesBase: the MachinePool grows while the cycle waits for its refill: it resizes to the new base at
// once.
func testSurgeRefillRaisesBase(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.refillCycle(10 * time.Minute)
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
	g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
}

// testSurgeFoldPersisted: the MachinePool grows to 3 per zone while the cycle waits for its new workers: the new base
// and the request time are persisted, the annotation with them, before IBM is asked for 4. The size the pool had before
// the cycle (2, recorded with the growth) is never raised: it is what tells a fold from a worker the pool lost.
func testSurgeFoldPersisted(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(calls.last(t).persisted.disruption.Surge.SizePerZoneBefore).To(Equal(int32(2)), "recorded before the growth")
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers("provisioning", time.Time{})
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 4}))
	fold := calls.last(t)
	g.Expect(fold.persisted.disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
	g.Expect(fold.persisted.disruption.Surge.SizePerZoneBefore).To(Equal(int32(2)))
	g.Expect(fold.persisted.disruption.Surge.ResizeRequestTime.Time).To(Equal(fold.at))
	g.Expect(fold.persisted.annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"baseSizePerZone":3`))
	g.Expect(fold.persisted.annotations[infrav1.SurgeCycleAnnotation]).To(ContainSubstring(`"sizePerZoneBefore":2`))
}

// testSurgeResendThenRefused: IBM's answer to the growth is lost (a 500): the cycle stays; IBM's pool still shows the
// base DisruptionSettleDelay later, so the same size is sent again, its count and time persisted first. IBM refuses the
// resend: the cycle is kept until IBM's pool shows the earlier request was not applied either, then dropped with
// SurgeRefused.
func testSurgeResendThenRefused(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusInternalServerError, Code: "E0000", Description: "Internal error"}
	f.step(0)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "the record stays")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "a lost answer is no refusal")
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no resend within the settle delay")

	calls.refuseResize = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusBadRequest, Code: "E3d61", Description: "The worker quota of the account is reached."}
	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 3}), "the same absolute size")
	resend := calls.last(t)
	g.Expect(resend.persisted.disruption.Surge.ResizeRequests).To(Equal(int32(1)))
	g.Expect(resend.persisted.disruption.Surge.ResizeRequestTime.Time).To(Equal(resend.at))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging), "the first request may still apply")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))

	f.step(time.Minute)
	g.Expect(calls.resizes()).To(HaveLen(2), "no further request after a refusal")
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurgeRefused)), "the wait before the drop names the refusal")
	g.Expect(f.upToDate().Message).To(ContainSubstring("HTTP 400, code E3d61: The worker quota of the account is reached."))
	f.step(2 * time.Minute)
	f.ended(g)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurgeRefused)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("its pool did not grow"))
}

// internalError is IBM's answer of the lost-answer flow tests: a 500 with an incident ID, which no condition carries.
func internalError() *kubernetesservice.APIError {
	return &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusInternalServerError, Code: "E0000", Description: "Internal error", IncidentID: "inc-1"}
}

// resizeTimes returns when each resize of calls was sent, in order.
func resizeTimes(calls *surgeCalls) []time.Time {
	var at []time.Time
	for _, call := range calls.calls {
		if call.op == "resize" {
			at = append(at, call.at)
		}
	}
	return at
}

// testSurgeServerErrorBounded: IBM answers every growth with a 500. The cycle sends the same size 1 +
// SurgeResizeResends times, DisruptionSettleDelay apart, each resend's count and time persisted before it, with IBM's
// answer on WorkersUpToDate on every reconcile between the requests, not only on the one that got it.
// DisruptionSettleDelay after the last, with IBM's pool still at the base, the cycle ends: the Cluster's disruption
// token released, the SurgeRefused hold recorded once with IBM's answer and the refusal's backoff, one Warning event,
// nothing sent until the retry time, and never a replacement in place (gomock fails on ReplaceWorker). At the retry
// time the next cycle asks again.
func testSurgeServerErrorBounded(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = internalError()

	g.Expect(f.step(0).Kind).To(Equal(OutcomeTransient), "the controller logs IBM's error and retries")
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(Equal("HTTP 500, code E0000: Internal error"))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not say whether it took the resize to 3 workers per zone " +
		"(HTTP 500, code E0000: Internal error); CAPIBM sends the same size again at 2026-11-16T12:03:00Z unless IBM's pool " +
		"shows it by then, at most 3 more times"))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("inc-1"), "the incident ID changes with every call")
	for resend := int32(1); resend <= SurgeResizeResends; resend++ {
		f.step(time.Minute)
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurging)))
		g.Expect(f.upToDate().Message).To(ContainSubstring("(HTTP 500, code E0000: Internal error)"),
			"IBM's answer stays on the condition between the requests")
		g.Expect(calls.resizes()).To(HaveLen(int(resend)), "no request within the settle delay")
		g.Expect(f.lease()).NotTo(BeNil())
		f.step(2 * time.Minute)
		g.Expect(calls.resizes()).To(HaveLen(int(resend) + 1))
		last := calls.last(t)
		g.Expect(last.size).To(Equal(int64(3)), "the same absolute size")
		g.Expect(last.persisted.disruption.Surge.ResizeRequests).To(Equal(resend), "counted before the request")
		g.Expect(last.persisted.disruption.Surge.ResizeRequestTime.Time).To(Equal(last.at))
	}

	f.step(time.Minute)
	g.Expect(calls.resizes()).To(HaveLen(1+SurgeResizeResends), "no fifth request")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 4): IBM's pool did not show the resize to 3 " +
		"workers per zone after 4 requests (the latest answer: HTTP 500, code E0000: Internal error); CAPIBM sends it no " +
		"more and waits until 2026-11-16T12:12:00Z"))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty(), "no hold before the growth is known not to show")

	g.Expect(f.step(2 * time.Minute)).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	f.ended(g)
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))
	g.Expect(hold.Attempts).To(Equal(int32(1)))
	g.Expect(hold.RetryTime.Time).To(Equal(poolTestNow.Add(15*time.Minute)), "the refusal's backoff: 3 minutes first")
	g.Expect(hold.Message).To(Equal("IBM's pool did not show the resize to 3 workers per zone after 4 requests (the " +
		"latest answer: HTTP 500, code E0000: Internal error)"))
	held := f.upToDate().Message
	g.Expect(held).To(ContainSubstring("CAPIBM asks again at 2026-11-16T12:15:00Z (attempt 2)"))
	g.Expect(held).To(ContainSubstring("maxSurge: 0 and maxUnavailable: 1"))
	g.Expect(f.warnings(EventSurgeRefused)).To(Equal(1))

	g.Expect(f.step(time.Minute)).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	g.Expect(f.upToDate().Message).To(Equal(held), "the same message on every reconcile of the hold")
	g.Expect(calls.resizes()).To(HaveLen(1+SurgeResizeResends), "nothing within the backoff")

	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(HaveLen(2+SurgeResizeResends), "the next cycle asks again at the retry time")
	g.Expect(f.lease()).NotTo(BeNil())
}

// testSurgeLostAnswersBounded: every answer that does not say whether IBM took the growth, a 409 no classifier row
// names, a 429 and a timeout, is sent again at most SurgeResizeResends times and then ends the cycle with SurgeRefused,
// IBM's answer in the hold and on the condition, the token released.
func testSurgeLostAnswersBounded(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer error
		want   string
	}{
		{name: "409", answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
			StatusCode: http.StatusConflict, Code: "E4c2a", Description: "The worker pool has a pending operation."},
			want: "HTTP 409, code E4c2a: The worker pool has a pending operation."},
		{name: "429", answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
			StatusCode: http.StatusTooManyRequests, Description: "Too many requests"},
			want: "HTTP 429: Too many requests"},
		{name: "timeout", answer: fmt.Errorf("kubernetesservice: ResizeWorkerPool: %w", context.DeadlineExceeded),
			want: "no answer from IBM Cloud Kubernetes Service: kubernetesservice: ResizeWorkerPool: context deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			calls := f.recordSurgeCalls()
			calls.refuseResize = tc.answer
			f.step(0)
			f.step(time.Minute)
			g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not say whether it took the resize to 3 workers per zone (" +
				tc.want + ")"))
			f.stepUntil(time.Minute, 20, func() bool { return f.pool.Status.Rollout.SurgeHold.Reason != "" })
			g.Expect(calls.resizes()).To(Equal([]int64{3, 3, 3, 3}))
			f.ended(g)
			g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))
			g.Expect(f.pool.Status.Rollout.SurgeHold.Message).To(HaveSuffix("(the latest answer: " + tc.want + ")"))
			g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSurgeRefused)))
			g.Expect(f.upToDate().Message).To(ContainSubstring(tc.want))
		})
	}
}

// testSurgeLostAnswersThenGrowth: IBM answers the first four growth requests with a 500 but applies the last: its pool
// shows the grown size and the new workers before the settle delay ends, so the cycle follows the growth (no drop, no
// hold), removes the due workers and resizes back; leaving the growth clears the growth's lost answer.
func testSurgeLostAnswersThenGrowth(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = internalError()
	f.step(0)
	for range SurgeResizeResends {
		f.step(3 * time.Minute)
	}
	g.Expect(calls.resizes()).To(Equal([]int64{3, 3, 3, 3}))
	calls.refuseResize = nil
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, f.clock.Now())

	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining), "the growth is followed")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(BeEmpty())
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("did not say"), "IBM's pool shows the size")
	f.stepUntil(20*time.Second, 6, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.step(time.Minute)
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(BeEmpty(), "the growth is over")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 5 })
	g.Expect(calls.last(t).size).To(Equal(int64(2)), "the resize back")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted")))
}

// testSurgeFoldRestartsResendCount: two growth requests are sent again after lost answers, then the MachinePool grows to
// 3 workers per zone: the fold asks IBM for 4 with the count started again, persisted before its request, so the new
// size gets its own SurgeResizeResends requests before the cycle ends with SurgeRefused.
func testSurgeFoldRestartsResendCount(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = internalError()
	f.step(0)
	f.step(3 * time.Minute)
	f.step(3 * time.Minute)
	g.Expect(f.pool.Status.Disruption.Surge.ResizeRequests).To(Equal(int32(2)))
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.step(time.Minute)
	fold := calls.last(t)
	g.Expect(fold.size).To(Equal(int64(4)))
	g.Expect(fold.persisted.disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
	g.Expect(fold.persisted.disruption.Surge.ResizeRequests).To(BeZero(), "a new size, its own count")
	f.stepUntil(time.Minute, 20, func() bool { return f.pool.Status.Rollout.SurgeHold.Reason != "" })
	g.Expect(calls.resizes()).To(Equal([]int64{3, 3, 3, 4, 4, 4, 4}))
	f.ended(g)
	g.Expect(f.pool.Status.Rollout.SurgeHold.Message).To(HavePrefix("IBM's pool did not show the resize to 4 workers per " +
		"zone after 4 requests"))
}

// testSurgeUnauthorizedGrowth: IBM answers the growth with a 401: ibmProblemOn's report (rebuild the authenticator,
// check the API key) is kept on the reconcile that got it, the answer is recorded, and the wait after it carries it.
func testSurgeUnauthorizedGrowth(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseResize = &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusUnauthorized, Description: "Token is expired"}
	f.step(0)
	g.Expect(f.upToDate().Message).To(ContainSubstring("CAPIBM rebuilds its authenticator and retries"))
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(Equal("HTTP 401: Token is expired"))
	f.step(time.Minute)
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM did not say whether it took the resize to 3 workers per zone " +
		"(HTTP 401: Token is expired)"))
}

// testSurgeResizeBackServerError: IBM answers every resize back with a 500. The cycle sends it again 3, 6 and 12
// minutes after the one before, each request counted (resizeBackRequests) and persisted before it, with IBM's answer on
// WorkersUpToDate between the requests; after the fourth it releases the Cluster's disruption token (the resize removes
// no worker) and keeps its record and annotation, so it goes on: the fifth request 24 minutes after the fourth, which
// IBM answers, ends the cycle once IBM's pool shows the base.
func testSurgeResizeBackServerError(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.grown(calls, poolTestNow)
	f.stepUntil(time.Minute, 10, func() bool { return len(calls.removes()) > 0 })
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	calls.refuseResize = internalError()

	f.stepUntil(time.Minute, 10, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.last(t).size).To(Equal(int64(2)))
	g.Expect(calls.last(t).persisted.disruption.Surge.ResizeBackRequests).To(Equal(int32(1)), "counted before the request")
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(Equal("HTTP 500, code E0000: Internal error"))
	f.step(time.Minute)
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonSettlingPoolSize)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM's pool does not show the resize back to 2 workers per zone after " +
		"1 request, and IBM did not say whether it took the latest (HTTP 500, code E0000: Internal error)"))
	g.Expect(f.lease()).NotTo(BeNil(), "the first requests keep the token")
	for _, requests := range []int{2, 3} {
		// Only the fourth request releases the token: the second and the third keep it.
		f.stepUntil(time.Minute, 20, func() bool { return len(calls.resizes()) == 1+requests })
		f.step(time.Minute)
		g.Expect(f.lease()).NotTo(BeNil(), "the token is kept after resize back request %d", requests)
	}

	f.stepUntil(time.Minute, 40, func() bool { return len(calls.resizes()) == 5 })
	at := resizeTimes(calls)
	g.Expect([]time.Duration{at[2].Sub(at[1]), at[3].Sub(at[2]), at[4].Sub(at[3])}).To(Equal(
		[]time.Duration{3 * time.Minute, 6 * time.Minute, 12 * time.Minute}), "a doubling delay")
	g.Expect(calls.last(t).persisted.disruption.Surge.ResizeBackRequests).To(Equal(int32(4)))
	f.step(time.Minute)
	g.Expect(f.lease()).To(BeNil(), "released after the fourth request")
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "the record stays")
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(f.upToDate().Message).To(ContainSubstring("has released the Cluster's disruption token meanwhile"))

	calls.refuseResize = nil
	f.stepUntil(time.Minute, 30, func() bool { return len(calls.resizes()) == 6 })
	at = resizeTimes(calls)
	g.Expect(at[5].Sub(at[4])).To(Equal(24 * time.Minute))
	g.Expect(f.pool.Status.Disruption.Surge.LastResizeError).To(BeEmpty(), "an answered request clears it")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted")))
}

// testSurgeMovedAtBase: status lost, the annotation present and IBM's pool at the base: within DisruptionSettleDelay of
// the annotation's resize CAPIBM waits (WaitingForPoolSize, no IBM call, no new cycle); after it the annotation is
// dropped and a new cycle starts through its gates.
func testSurgeMovedAtBase(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	encoded, err := encodeSurgeAnnotation(infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w3",
		ResizeRequestTime: metav1.NewTime(poolTestNow.Add(-time.Minute))})
	g.Expect(err).NotTo(HaveOccurred())
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForPoolSize))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("may still show at IBM; CAPIBM looks again at 2026-11-16T12:02:00Z"))
	g.Expect(calls.calls).To(BeEmpty())
	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "the annotation dropped, a new cycle begins")
	g.Expect(f.pool.Status.Disruption.Surge.ResizeRequestTime.Time).To(Equal(poolTestNow.Add(2 * time.Minute)))
}

// testSurgeMovedAboveGrownSize: IBM's pool asks for more workers than the annotation's cycle can explain:
// InvalidConfiguration names the annotation, and nothing is sent.
func testSurgeMovedAboveGrownSize(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	encoded, err := encodeSurgeAnnotation(surgeRecord(poolTestNow.Add(-time.Hour)))
	g.Expect(err).NotTo(HaveOccurred())
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	f.ibmPool = ibmPool("workers", 4, "us-south-1", "us-south-2")
	f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalGuarded, string(ReasonRolloutInvalidConfiguration))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("asks for 4 workers per zone, more than the 3 of the rolling update cycle"))
}

// testSurgeRemovalRefused: IBM refuses the removal by name: WorkersUpToDate carries the fixed refusal message, the
// drained Nodes stay cordoned, and the removal is sent again only after DisruptionSettleDelay.
func testSurgeRemovalRefused(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	calls.refuseRemoval = &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
		StatusCode: http.StatusBadRequest, Code: ClusterMinimumErrorCode, Description: "The cluster would have too few workers."}
	f.grown(calls, poolTestNow)
	f.step(5 * time.Minute)
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) > 0 })
	g.Expect(calls.removes()).To(Equal([]string{"w0"}), "the call stops at the refusal")
	f.step(time.Minute)
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM refused to remove the rolling update cycle's workers by name"))
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")), "the drained Nodes stay cordoned")
	g.Expect(calls.removes()).To(Equal([]string{"w0"}), "not again within the settle delay")
	calls.refuseRemoval = nil
	f.stepUntil(time.Minute, 4, func() bool { return len(calls.removes()) == 3 })
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w0", "w1"}))
}

// testSurgeMarkersAfterMove: a cycle moved while it drained: the annotation names it, w0 carries this pool's
// drain-owner marker, and so does w3, which is not due (its Node joined after spec.rollout.after). The rebuilt cycle
// chooses w0 (already drained) and w1, and uncordons w3, which it never removes.
func testSurgeMarkersAfterMove(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.renewNode("w3", poolTestNow.Add(-30*time.Second))
	encoded, err := encodeSurgeAnnotation(infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w3",
		ResizeRequestTime: metav1.NewTime(poolTestNow.Add(-20 * time.Minute))})
	g.Expect(err).NotTo(HaveOccurred())
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow.Add(-15*time.Minute))
	helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0", "w3"})
	for i := range nodes {
		g.Expect(helper.Cordon(context.Background(), &nodes[i], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
	}
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.recordSurgeCalls()
	f.step(0)
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(ContainElement("w0"), "the drained due worker is kept as a victim")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).NotTo(ContainElement("w3"))
	g.Expect(f.cordoned()).NotTo(ContainElement(sdNodeName("w3")), "the marked worker that is not due is uncordoned")
}

// testSurgeReplaceInFlightKeepsInPlace: the owner switches from the in-place path to the default strategy while a
// replace of w0 is in flight (IBM took the call): the replace finishes in place, and no resize is sent.
func testSurgeReplaceInFlightKeepsInPlace(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	f.afterCall(poolTestNow.Add(-time.Minute))
	f.pool.Spec.Rollout.Strategy = infrav1.PoolRolloutStrategy{}
	f.addReplacement("provisioning", time.Time{})
	f.expect() // gomock fails on a ResizeWorkerPool
	f.reconcile()
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationReplace))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
}

// testSurgeStrategyPastCEL: a strategy CEL would reject, stored past it (a CRD downgrade), holds the pool's rollout with
// InvalidConfiguration naming the field, and sends nothing.
func testSurgeStrategyPastCEL(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Spec.Rollout.Strategy.Type = "Recreate"
	f.expect() // gomock fails on any resize or replace
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonRolloutInvalidConfiguration))))
	g.Expect(f.upToDate().Message).To(ContainSubstring(`spec.rollout.strategy.type is "Recreate"`))
}

// testSurgeIntentPersistedBeforeEveryCall (crash safety): every IBM call of a cycle follows a Persist that wrote its
// intent, the surge-cycle annotation with it: the growth (Surging, base, size before the cycle, surge, watermark, request
// time), each removal (WaitingForIBM with ibmRequestTime and lastDisruptionTime at the call) and the resize back
// (lastDisruptionTime at the call). Each call's snapshot is the one a crash right after it would leave.
func testSurgeIntentPersistedBeforeEveryCall(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.toRemoval(calls)
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	g.Expect(calls.calls).To(HaveLen(4))
	for _, call := range calls.calls {
		g.Expect(call.persists).To(BeNumerically(">", 0), "a Persist precedes %s", call.op)
		g.Expect(call.persisted.annotations).To(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation goes with %s", call.op)
		g.Expect(call.persisted.disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge))
	}
	growth, remove0, remove1, back := calls.calls[0], calls.calls[1], calls.calls[2], calls.calls[3]
	g.Expect(growth.persisted.disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(growth.persisted.disruption.Surge.ResizeRequestTime.Time).To(Equal(growth.at))
	parsed, err := ParseSurgeAnnotation(growth.persisted.annotations[infrav1.SurgeCycleAnnotation], poolTestNow)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(parsed).To(Equal(infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SizePerZoneBefore: 2, SurgePerZone: 1,
		NewestWorkerBefore: "w3", ResizeRequestTime: metav1.NewTime(growth.at)}))
	for _, remove := range []surgeCall{remove0, remove1} {
		g.Expect(remove.persisted.disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(remove.persisted.disruption.IBMRequestTime.Time).To(Equal(remove.at))
		g.Expect(remove.persisted.lastDisruptionTime.Time).To(Equal(remove.at))
	}
	g.Expect(remove1.persists).To(Equal(remove0.persists), "one Persist before all removals of the call")
	g.Expect(back.persisted.lastDisruptionTime.Time).To(Equal(back.at), "the resize back is not sent twice in a settle delay")
}

// testSurgeCrashAfterEachCall (crash safety): the controller crashes right after each IBM call, before the end of the
// reconcile, and restarts from what the API server holds. It never sends a call twice within DisruptionSettleDelay
// and never removes a worker it did not choose: after the growth it follows IBM's pool, after the removals it waits for
// IBM, after the resize back it ends once IBM shows the base.
func testSurgeCrashAfterEachCall(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	g.Expect(f.step(0)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.crashAndRestart()
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "no second growth while IBM may not show the first")

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.step(4 * time.Minute)
	f.stepUntil(20*time.Second, 5, func() bool { return len(calls.removes()) == 2 })
	f.crashAndRestart()
	f.step(time.Minute)
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}), "no second removal while IBM may still take the first")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the victims come back from the API server")

	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.stepUntil(time.Minute, 6, func() bool { return len(calls.resizes()) == 2 })
	f.crashAndRestart()
	f.step(time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3, 2}), "no second resize back within the settle delay")
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.step(time.Minute)
	f.ended(g)
	g.Expect(calls.removes()).To(Equal([]string{"w0", "w1"}))
}

// testSurgeStatusHalfFails (crash safety): the persist before the growth writes the annotation but not the status: no
// IBM call; the restarted controller sees only the annotation with IBM's pool at the base, waits one settle delay (the
// resize might show), then drops the annotation and starts the cycle afresh.
func testSurgeStatusHalfFails(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.persistHalf = persistStatusFails
	g.Expect(f.step(0).Kind).To(Equal(OutcomeTransient))
	g.Expect(calls.calls).To(BeEmpty(), "no IBM call after a failed persist")
	f.crashAndRestart()
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
	f.persistHalf = persistBothLand
	g.Expect(f.step(time.Minute)).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForPoolSize))))
	g.Expect(calls.calls).To(BeEmpty())
	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}), "the stale annotation dropped, a new cycle grows the pool once")
}

// testSurgeMetadataHalfFails (crash safety): the persist before the growth writes the status but not the annotation: no
// IBM call; the restarted controller follows the recorded cycle, sends the growth once DisruptionSettleDelay has passed
// (IBM's pool still at the base), and that persist writes the annotation.
func testSurgeMetadataHalfFails(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	calls := f.recordSurgeCalls()
	f.persistHalf = persistMetadataFails
	g.Expect(f.step(0).Kind).To(Equal(OutcomeTransient))
	g.Expect(calls.calls).To(BeEmpty())
	f.crashAndRestart()
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	f.persistHalf = persistBothLand
	f.step(time.Minute)
	g.Expect(calls.calls).To(BeEmpty(), "IBM may not show a request yet: none was sent, but CAPIBM cannot know")
	f.step(2 * time.Minute)
	g.Expect(calls.resizes()).To(Equal([]int64{3}))
	g.Expect(calls.last(t).persisted.annotations).To(HaveKey(infrav1.SurgeCycleAnnotation))
}

// TestMachinePoolScopeDeleteTakesOverSurge: a pool deleted while a surge cycle runs hands the cycle over to
// the deletion, which drains and removes every worker anyway: before the cycle cordoned anything the deletion starts
// at its own Gated step, from Draining on it keeps the cycle's cordons; either way the cycle's record and the
// surge-cycle annotation go.
func TestMachinePoolScopeDeleteTakesOverSurge(t *testing.T) {
	surging := func(f *deleteFixture, phase infrav1.WorkerDisruptionPhase, victims ...string) {
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge, Phase: phase,
			WorkerIDs: victims, Surge: surgeRecord(poolTestNow.Add(-10 * time.Minute))}
		if phase != infrav1.WorkerDisruptionPhaseSurging {
			f.pool.Status.Disruption.DrainStartTime = metav1.NewTime(poolTestNow.Add(-5 * time.Minute))
		}
		encoded, err := encodeSurgeAnnotation(f.pool.Status.Disruption.Surge)
		NewWithT(f.t).Expect(err).NotTo(HaveOccurred())
		f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	}
	for _, tc := range []struct {
		name    string
		phase   infrav1.WorkerDisruptionPhase
		victims []string
	}{
		{name: "while it grows", phase: infrav1.WorkerDisruptionPhaseSurging, victims: []string{"w0", "w1"}},
		{name: "while it drains", phase: infrav1.WorkerDisruptionPhaseDraining, victims: []string{"w0", "w1"}},
		{name: "while it waits for the refill", phase: infrav1.WorkerDisruptionPhaseWaitingForReplacement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			surging(f, tc.phase, tc.victims...)
			f.expectIBM(ourPool(""))
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
			disruption := f.pool.Status.Disruption
			g.Expect(disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationDeletePool))
			g.Expect(disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
			g.Expect(disruption.WorkerIDs).To(Equal([]string{"w0", "w1", "w2", "w3"}), "every worker of the pool")
			g.Expect(disruption.Surge).To(Equal(infrav1.SurgeCycleStatus{}), "the cycle's record goes")
			g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
		})
	}
}

// TestMachinePoolScopeSurgeGates checks the gates of a new cycle: each holds it with its reason on WorkersUpToDate,
// records nothing, cordons nothing and sends no resize (gomock fails on one).
func TestMachinePoolScopeSurgeGates(t *testing.T) {
	testCases := []struct {
		name       string
		modify     func(f *rolloutFixture)
		wantReason DisruptionReason
		wantText   string
		// wantDone is set when the pool reports the wait as idle (Done): without the workload cluster no Node can be dated,
		// so no worker is known to be due.
		wantDone bool
	}{
		{name: "another pool holds the token", wantReason: ReasonWaitingForDisruptionToken,
			wantText: "one pool of the Cluster removes workers at a time",
			modify: func(f *rolloutFixture) {
				f.others = append(f.others, heldLease("other/uid-other"), poolObject("other", "other"))
			}},
		{name: "another pool's drain-owner marker on a Node", wantReason: ReasonWaitingForDisruptionToken,
			wantText: "Nodes are still drained by IBMCloudManagedMachinePool",
			modify: func(f *rolloutFixture) {
				f.others = append(f.others, poolObject("other", "other"))
				helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
				nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"o0"})
				NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: poolTestNamespace + "/other"})).To(Succeed())
			}},
		{name: "a control plane update holds the workers", wantReason: ReasonWaitingForControlPlaneUpgrade,
			modify: func(f *rolloutFixture) { f.cp.Status.ControlPlaneVersion.Target = "1.36.6_1540" }},
		{name: "a cluster state that forbids resizes", wantReason: ReasonWaitingForClusterState,
			modify: func(f *rolloutFixture) { f.cp.Status.State = "unsupported" }},
		{name: "a worker that is not due is not available", wantReason: ReasonWorkersNotReady, wantText: "waiting for worker w3",
			modify: func(f *rolloutFixture) {
				f.renewNode("w3", poolTestNow.Add(-30*time.Second))
				f.setWorker("w3", func(w *kubernetesservice.Worker) { w.HealthState = "critical" })
			}},
		{name: "another worker of the cluster is changing", wantReason: ReasonWaitingForSettledCluster,
			modify: func(f *rolloutFixture) { f.workers = withState(f.workers, "provisioning", "o1") }},
		{name: "IBM's pool not at the MachinePool's size", wantReason: ReasonWaitingForPoolSize, wantText: "zone us-south-2 holds 1",
			modify: func(f *rolloutFixture) { f.workers = withState(f.workers, WorkerStateDeleted, "w3") }},
		{name: "IBM's auto-rebalance off in a zone", wantReason: ReasonAutoRebalanceDisabled,
			modify: func(f *rolloutFixture) { f.ibmPool.Zones[1].AutobalanceEnabled = false }},
		{name: "the workload cluster is not connected", wantReason: ReasonWaitingForWorkloadCluster, wantDone: true,
			modify: func(f *rolloutFixture) { f.clusterCache = clustercache.NewFakeEmptyClusterCache() }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newSurgeFixture(t)
			tc.modify(f)
			f.expect()
			outcome := f.reconcile()
			if tc.wantDone {
				g.Expect(outcome.Kind).To(Equal(OutcomeDone))
			} else {
				g.Expect(outcome.Kind).To(Equal(OutcomeNotDone))
			}
			g.Expect(f.upToDate().Reason).To(Equal(upToDateReason(tc.wantReason)))
			if tc.wantText != "" {
				g.Expect(f.upToDate().Message).To(ContainSubstring(tc.wantText))
			}
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
			g.Expect(slices.DeleteFunc(f.cordoned(), func(n string) bool { return n == sdNodeName("o0") })).To(BeEmpty())
		})
	}
	// The control plane's own rolling update holds the workers too (VersionUpdateHoldsWorkers).
	t.Run("a control plane update CAPIBM requested holds the workers", func(t *testing.T) {
		g := NewWithT(t)
		f := newSurgeFixture(t)
		f.cp.Status.Conditions = []metav1.Condition{{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition,
			Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason}}
		f.expect()
		f.reconcile()
		g.Expect(f.upToDate().Reason).To(Equal(upToDateReason(ReasonWaitingForControlPlaneUpgrade)))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
}
