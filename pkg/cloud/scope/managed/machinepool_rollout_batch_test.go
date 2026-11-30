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
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"
)

// The in-place batch of the rolling update strategy (maxSurge 0, maxUnavailable above 1; D-r3rs-46): the rollout
// fixture's four workers are a minor behind under the Automatic policy, w0 and w2 in us-south-1, w1 and w3 in
// us-south-2, and maxUnavailable 2 makes one batch replace a worker of each zone at once (PickReplacementBatch). IBM
// took two concurrent replaceWorker calls on one pool, in one zone and in two (observed on IBM Cloud 2026-11-29,
// ConcurrentReplacesAllowed), so the batch sends one ReplaceWorker per victim in the same call.

// inPlaceBatchOf sets the fixture pool's strategy to the in-place path with maxUnavailable u.
//
// Parameters:
//   - f is the fixture.
//   - u is maxUnavailable.
func inPlaceBatchOf(f *rolloutFixture, u int32) {
	zero, unavailable := intstr.FromInt32(0), intstr.FromInt32(u)
	f.pool.Spec.Rollout.Strategy = infrav1.PoolRolloutStrategy{RollingUpdate: infrav1.PoolRolloutStrategyRollingUpdate{
		MaxSurge: &zero, MaxUnavailable: &unavailable}}
}

// batchInPhase records an in-place batch of w0 and w1 in phase whose drain started ten minutes ago, with the token held,
// both Nodes cordoned for the pool and their pods gone (as an earlier reconcile would have left them).
//
// Parameters:
//   - f is the fixture.
//   - phase is the phase to record.
func batchInPhase(f *rolloutFixture, phase infrav1.WorkerDisruptionPhase) {
	f.t.Helper()
	batchOfInPhase(f, phase, "w0", "w1")
}

// batchOfInPhase is batchInPhase for the batch of the workers ids.
//
// Parameters:
//   - f is the fixture.
//   - phase is the phase to record.
//   - ids are the batch's workers, sorted.
func batchOfInPhase(f *rolloutFixture, phase infrav1.WorkerDisruptionPhase, ids ...string) {
	f.t.Helper()
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace, Phase: phase,
		WorkerIDs: ids, DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
		VolumeDetachStartTime: detachWaitBegan(phase)}
	markForPool(f, poolTestNow.Add(-10*time.Minute), ids...)
	for _, id := range ids {
		NewWithT(f.t).Expect(f.workload.Delete(context.Background(), workloadPod("web-"+id, ""))).To(Succeed())
	}
	f.calls.all()
}

// removedByName lists the workers ids as IBM lists a worker a person removed by name (`ibmcloud ks worker rm`) once it is
// gone: deleted, its Node deleted, and IBM's auto-rebalance off in its zone with the zone one worker short (observed on
// IBM Cloud 2026-11-26 and 2026-11-29).
//
// Parameters:
//   - f is the fixture.
//   - ids are the workers.
func removedByName(f *rolloutFixture, ids ...string) {
	f.t.Helper()
	for _, id := range ids {
		w, _ := workerByID(f.workers, id)
		for i := range f.ibmPool.Zones {
			if f.ibmPool.Zones[i].ID == w.Zone {
				f.ibmPool.Zones[i].AutobalanceEnabled = false
				f.ibmPool.Zones[i].WorkerCount--
			}
		}
		NewWithT(f.t).Expect(f.workload.Delete(context.Background(),
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName(id)}})).To(Succeed())
	}
	f.workers = withState(f.workers, WorkerStateDeleted, ids...)
}

// markForPool cordons the Nodes of the workers for the fixture pool with its drain-owner marker, the drain started at
// start, as CAPIBM's drain does.
//
// Parameters:
//   - f is the fixture.
//   - start is the drain start the markers carry.
//   - ids are the workers.
func markForPool(f *rolloutFixture, start time.Time, ids ...string) {
	f.t.Helper()
	helper := &drain.Helper{Client: f.workload, Clock: clocktesting.NewFakeClock(start), EvictionBudget: time.Second,
		AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, ids)
	NewWithT(f.t).Expect(nodes).To(HaveLen(len(ids)))
	for i := range nodes {
		NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[i], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
	}
	f.calls.all()
}

// replaceBoth lists w0 and w1 as deleted and their replacements w4 (us-south-1) and w5 (us-south-2) in state, deletes
// the old Nodes as IBM does, and creates the new ones, Ready since readySince.
//
// Parameters:
//   - f is the fixture.
//   - state is the replacements' lifecycle.actualState.
//   - readySince is when their Nodes became Ready.
func replaceBoth(f *rolloutFixture, state string, readySince time.Time) {
	f.t.Helper()
	g := NewWithT(f.t)
	for _, id := range []string{"w0", "w1"} {
		g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName(id)}})).To(Succeed())
	}
	f.workers = append(withState(f.workers, WorkerStateDeleted, "w0", "w1"), poolWorker("w4", "us-south-1", state, "normal"),
		poolWorker("w5", "us-south-2", state, "normal"))
	for name, id := range map[string]string{"10.0.0.5": "w4", "10.0.0.6": "w5"} {
		node := victimNode(name, id)
		node.CreationTimestamp = metav1.NewTime(readySince)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readySince)
		g.Expect(f.workload.Create(context.Background(), node)).To(Succeed())
	}
}

func TestMachinePoolScopeRolloutBatch(t *testing.T) {
	t.Run("a batch of two drains both, replaces both in one call, then waits for both replacements", testRolloutBatchOfTwo)
	t.Run("a call that IBM took for one victim only sends the other again after the settle delay", testRolloutBatchPartlyTaken)
	t.Run("a 404 for a victim IBM still lists goes back to the call for it", testRolloutBatchRetakesA404)
	t.Run("a victim that is no longer due is uncordoned and left out, the other goes on", testRolloutBatchNarrows)
	t.Run("a victim no longer due holds the call until the workload cluster can uncordon it", testRolloutBatchHoldsNarrowingWithoutWorkload)
	t.Run("a batch whose victims are no longer due is given up", testRolloutBatchGivenUp)
	t.Run("a lost status with two marked Nodes resumes as one batch while maxUnavailable allows it", testRolloutBatchResumes)
	t.Run("the batches of a 3-zone pool take two zones each over the whole rollout", testRolloutBatchesSpreadOverRollout)
	// Removals CAPIBM did not ask for, before its call (completeB review round 1, D-r3rs-54).
	t.Run("a victim a person removes before the call gives the whole batch up", testRolloutBatchPartRemovedOutOfBand)
	t.Run("a victim removed before the call gives up a batch of its own zone too", testRolloutBatchSameZoneRemovedOutOfBand)
	t.Run("auto-rebalance turned off during the drain holds the call", testRolloutPreCallAutobalance)
}

// testRolloutBatchPartRemovedOutOfBand: a batch of w0 (us-south-1) and w1 (us-south-2) is drained, and before CAPIBM's
// call a person removes w1 by name. While IBM removes it, no IBM call is made and both Nodes stay cordoned, the message
// naming w1; once IBM removed it, the whole batch is given up as a replace of one worker would be: w0 uncordoned, the
// token released, still no IBM call. Sending ReplaceWorker for w0 instead, and then waiting for a replacement of w1,
// which a removal by name never brings (IBM turned us-south-2's auto-rebalance off), held the token without end. The
// next batch then waits at its gate for us-south-2's auto-rebalance, without the token.
func testRolloutBatchPartRemovedOutOfBand(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForIBM)

	// 1. IBM removes w1 (deleting): hold, no call, both Nodes cordoned, the token held.
	f.workers = withState(f.workers, WorkerStateDeleting, "w1")
	f.expect()
	f.reconcile()
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonReplacingWorker)))
	g.Expect(f.upToDate().Message).To(Equal("replaced 1 of 4; workers w0 (MinorBehind) and w1 (MinorBehind): IBM removes the workers " +
		"without a CAPIBM call; no call is made, and the Nodes stay cordoned until IBM has removed them (IBM removes worker " +
		"w1 without a CAPIBM call: a person's `ibmcloud ks worker rm` or `ibmcloud ks worker replace`, or IBM's " +
		"autorecovery; CAPIBM sends no replace for the other workers of the batch, because a removal by name turns IBM's " +
		"auto-rebalance off in its zone, and gives the whole batch up once IBM has removed it)"))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	g.Expect(f.lease()).NotTo(BeNil())

	// 2. IBM removed w1 and turned us-south-2's auto-rebalance off: the batch is given up, w0 uncordoned, no call.
	removedByName(f, "w1")
	f.expect()
	f.clock.Step(time.Minute)
	f.reconcile()
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.lease()).To(BeNil(), "the Cluster's disruption token is released")
	g.Expect(f.events()).To(ContainElement(And(
		HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: IBM removed the workers "+
			"without a CAPIBM call"),
		ContainSubstring("(IBM removes worker w1 without a CAPIBM call"))))

	// 3. The next batch (w0 and w3) waits at its gate for us-south-2's auto-rebalance; nothing is cordoned.
	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	f.reconcile()
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonAutoRebalanceDisabled)))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 1 of 4; workers w0 (MinorBehind) and w3 (MinorBehind): IBM " +
		"auto-rebalance is disabled"))
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.lease()).To(BeNil())
}

// testRolloutBatchSameZoneRemovedOutOfBand: only w1 and w3, both of us-south-2, are due, so maxUnavailable 2 makes them
// one batch. A person removes w1 by name before CAPIBM's call: the batch is given up, w3 uncordoned and the token
// released, and no ReplaceWorker goes to us-south-2, where IBM turned auto-rebalance off and would delete w3 without a
// replacement. The next batch, w3 alone, waits at its gate for the zone's auto-rebalance.
func testRolloutBatchSameZoneRemovedOutOfBand(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w1", "w3")
	inPlaceBatchOf(f, 2)
	batchOfInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w1", "w3")
	removedByName(f, "w1")
	f.expect()
	f.reconcile()
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.lease()).To(BeNil())

	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	f.reconcile()
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonAutoRebalanceDisabled)))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 3 of 4; worker w3 (MinorBehind): IBM auto-rebalance is disabled"))
	g.Expect(f.cordoned()).To(BeEmpty())
}

// testRolloutPreCallAutobalance: during the drain of a batch of w0 and w1 a person removes w2, a worker of us-south-1 that
// is no victim, by name, which turns us-south-1's auto-rebalance off. The pre-call gate re-checks the auto-rebalance of
// the victims' zones: the call holds in WaitingForIBM with the Nodes cordoned and names the zone and w0, and goes out
// for both once the auto-rebalance is back on (`ibmcloud ks worker-pool rebalance`). A replace of one worker gets the
// same gate.
func testRolloutPreCallAutobalance(t *testing.T) {
	t.Run("a batch", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2", "w3")
		inPlaceBatchOf(f, 2)
		batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForIBM)
		removedByName(f, "w2")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonAutoRebalanceDisabled))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue())
		g.Expect(f.upToDate().Message).To(ContainSubstring("IBM auto-rebalance is disabled in zone us-south-1 of worker w0, " +
			"so a replace would create no replacement there (a worker removed by name, for example with `ibmcloud ks " +
			"worker rm`, turns it off); run `ibmcloud ks worker-pool rebalance` for this pool to enable it, and the replace " +
			"goes on; the drained Nodes stay cordoned"))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		g.Expect(f.lease()).NotTo(BeNil())

		f.ibmPool.Zones[0].AutobalanceEnabled = true
		gomock.InOrder(append(f.expect(),
			f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil),
			f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).Return(nil))...)
		f.clock.Step(time.Minute)
		f.reconcile()
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(f.clock.Now()))
	})
	t.Run("one worker", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2", "w3")
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForIBM)
		f.drainedVictim()
		removedByName(f, "w2")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonAutoRebalanceDisabled))))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue())
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}))
	})
}

// newThreeZoneRolloutFixture is the rollout fixture of e2e StepRolloutInPlaceTwo's pool: IBM's pool of 3 zones x 2 workers
// (us-south-1 to us-south-3) listing workers, every one with a Node created a day ago, the MachinePool at 6 workers, the
// Automatic policy, and maxSurge 0 with maxUnavailable 2. It starts from idle, the last removal an hour ago.
//
// Parameters:
//   - t is the test.
//   - workers are what ListWorkers answers; the ones a minor behind (behind) are due.
func newThreeZoneRolloutFixture(t *testing.T, workers []kubernetesservice.Worker) *rolloutFixture {
	t.Helper()
	zones := []string{"us-south-1", "us-south-2", "us-south-3"}
	f := &rolloutFixture{poolFixture: newPoolFixture(t), calls: &workloadCalls{}, workers: workers,
		ibmPool: ibmPool("workers", 2, zones...)}
	f.infra.Spec.Zones = append(f.infra.Spec.Zones, infrav1.ZoneSubnet{Name: "us-south-3", Subnet: infrav1.ResourceIdentifier{ID: "sn-3"}})
	f.infra.Status.Zones = append(f.infra.Status.Zones, infrav1.ResolvedZone{Name: "us-south-3",
		Subnet: infrav1.ResolvedResource{ID: "sn-3"}})
	f.pool.Spec.Zones = []infrav1.WorkerPoolZone{{Name: "us-south-1"}, {Name: "us-south-2"}, {Name: "us-south-3"}}
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.pool.Status.PoolID = poolTestPoolID
	f.pool.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	inPlaceBatchOf(f, 2)
	objs := make([]client.Object, 0, len(workers))
	for _, w := range workers {
		node := victimNode("node-"+w.ID, w.ID)
		node.CreationTimestamp = metav1.NewTime(rolloutNodeCreated)
		objs = append(objs, node)
	}
	f.workload = newWorkloadClient(t, f.calls, nil, objs...)
	f.clusterCache = clustercache.NewFakeClusterCache(f.workload, client.ObjectKey{Namespace: poolTestNamespace, Name: poolTestCluster})
	return f
}

// testRolloutBatchesSpreadOverRollout runs e2e StepRolloutInPlaceTwo's rollout through ReconcileNormal: a pool of 3
// zones x 2 workers, all a minor behind, maxSurge 0 and maxUnavailable 2. Each batch starts from idle on the listing the
// previous batch left (its workers replaced by new ones on the control plane's minor in their zones). Every batch
// cordons the Nodes of two different zones, [us-south-1, us-south-2], [us-south-1, us-south-3], [us-south-2,
// us-south-3]; taking the zones only in the order of their first due worker cordoned both Nodes of us-south-3 in the
// last batch, where IBM's Ingress ALB budget keeps an IKS drain blocked.
func testRolloutBatchesSpreadOverRollout(t *testing.T) {
	g := NewWithT(t)
	zones := map[string]string{"a": "us-south-1", "b": "us-south-2", "c": "us-south-3"}
	var workers []kubernetesservice.Worker
	for _, id := range []string{"a1", "b1", "c1", "a2", "b2", "c2"} {
		workers = append(workers, behind(poolWorker(id, zones[id[:1]], WorkerStateDeployed, "normal")))
	}
	var cordoned [][]string
	for batch := range 4 {
		f := newThreeZoneRolloutFixture(t, workers)
		f.expect()
		outcome := f.reconcile()
		if len(f.pool.Status.Disruption.WorkerIDs) == 0 {
			g.Expect(batch).To(Equal(3), "the rollout ends after three batches")
			g.Expect(outcome.Kind).To(Equal(Done().Kind), "nothing is due any more")
			break
		}
		g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))), "batch %d", batch+1)
		cordoned = append(cordoned, f.cordoned())
		// IBM replaces the batch: each victim deleted, a new worker on the control plane's minor in its zone.
		for _, id := range f.pool.Status.Disruption.WorkerIDs {
			victim, _ := workerByID(workers, id)
			workers = append(withState(workers, WorkerStateDeleted, id),
				poolWorker(fmt.Sprintf("n%d", len(workers)), victim.Zone, WorkerStateDeployed, "normal"))
		}
	}
	g.Expect(cordoned).To(Equal([][]string{{"node-a1", "node-b1"}, {"node-a2", "node-c1"}, {"node-b2", "node-c2"}}))
}

// testRolloutBatchOfTwo follows one in-place batch reconcile by reconcile: the gates pass for both victims, w0 and w1
// (one per zone) are cordoned and drained together, one reconcile sends ReplaceWorker(update=true) for both after the
// persisted WaitingForIBM, IBM removes both, and the batch completes once both replacements are deployed and Ready;
// the next batch then takes w2 and w3.
func testRolloutBatchOfTwo(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)

	// 1. Every gate passes for the batch; both Nodes are cordoned and drained, no other Node is touched.
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
		Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0", "w1"}, DrainStartTime: metav1.NewTime(poolTestNow)}))
	g.Expect(f.upToDate().Message).To(Equal("replaced 0 of 4; workers w0 (MinorBehind) and w1 (MinorBehind): cordoning every " +
		"victim Node, then evicting their pods"))
	g.Expect(f.events()).To(ConsistOf("Normal DrainStarted cordoning 2 Nodes of pool workers, then evicting their pods"))

	// 2. The pods are gone: on to the volume detach wait.
	f.expect()
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	// 3. WaitingForIBM is persisted, then one ReplaceWorker(update=true) per victim, in ID order, in the same reconcile.
	persisted := func(context.Context, string, string, string, bool) error {
		g.Expect(f.persisted).NotTo(BeEmpty(), "status is persisted before the call")
		g.Expect(f.persisted[len(f.persisted)-1].Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		return nil
	}
	gomock.InOrder(append(f.expect(),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).DoAndReturn(persisted),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).DoAndReturn(persisted))...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.events()).To(ConsistOf("Normal DrainCompleted the 2 Nodes of pool workers are drained",
		"Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with update=true (MinorBehind)",
		"Normal WorkerReplaceRequested asked IBM to replace worker w1 of pool workers with update=true (MinorBehind)"))

	// 4. IBM removes both (w0 deleting, w1 marked for its replace): no second call.
	f.workers = withPending(withState(f.workers, WorkerStateDeleting, "w0"), "w1")
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 2 of 4; workers w0 (MinorBehind) and w1 (MinorBehind): "),
		"the workers IBM removes have handed their places over")

	// 5. Both are deleted and their replacements provision: WaitingForReplacement, both named.
	replaceBoth(f, "provisioning", poolTestNow.Add(2*time.Minute))
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForReplacement))
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("workers w4, w5 not yet deployed, normal and Ready"))

	// 6. Both replacements are deployed and Ready: the batch completes, and the token is released.
	f.workers = withState(f.workers, WorkerStateDeployed, "w4", "w5")
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.upToDate().Message).To(Equal("replaced 2 of 4; the next worker starts once the cluster has settled"))

	// 7. After the settle delay the next batch takes the remaining worker of each zone.
	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w2", "w3"}))
}

// testRolloutBatchPartlyTaken: the call of a batch stops at a server error after IBM took w0's replace. The next
// reconcile waits for IBM (no call within the settle delay); once the delay has passed the call for w1 waits behind the
// pre-call gate while IBM still changes w0 (CheckDisruption rule 1, as for the scale-down's partly taken removal), and
// once w0's replacement is deployed it sends ReplaceWorker for w1 only.
func testRolloutBatchPartlyTaken(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	gomock.InOrder(append(f.expect(),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).Return(
			apiError(kubernetesservice.OpReplaceWorker, http.StatusInternalServerError, "")))...)
	f.reconcile()
	sent := f.pool.Status.Disruption.IBMRequestTime.Time
	g.Expect(sent).To(Equal(poolTestNow))
	g.Expect(f.events()).To(ContainElement(HaveSuffix("replace worker w0 of pool workers with update=true (MinorBehind)")))

	// IBM took w0's replace; w1 is untouched. Within the settle delay nothing is sent again.
	f.workers = withPending(f.workers, "w0")
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))

	// After the delay the call for w1 waits while IBM changes w0: the drained Nodes stay cordoned.
	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForSettledCluster))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))

	// w0 is replaced and its replacement deployed: only w1 is sent, and the batch then waits for IBM to remove both.
	f.workers = append(withState(f.workers, WorkerStateDeleted, "w0"), poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal"))
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).Return(nil))...)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
}

// testRolloutBatchRetakesA404: IBM answers 404 for w1, which its listing still shows, while it takes w0. The call does
// not stop on the 404 and the batch goes to WaitingForRemoval; DisruptionSettleDelay later IBM still lists w1 with no
// removal, so the batch goes back to its call for w1 instead of waiting there for ever, and sends it once IBM is done
// with w0 (the pre-call gate).
func testRolloutBatchRetakesA404(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	gomock.InOrder(append(f.expect(),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil),
		f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).Return(
			apiError(kubernetesservice.OpReplaceWorker, http.StatusNotFound, "E0011")))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))

	f.workers = withPending(f.workers, "w0")
	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForSettledCluster))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM), "back before the call for w1")

	f.workers = append(withState(f.workers, WorkerStateDeleted, "w0"), poolWorker("w4", "us-south-1", WorkerStateDeployed, "normal"))
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1", true).Return(nil))...)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow.Add(DisruptionSettleDelay + time.Minute)))
}

// testRolloutBatchNarrows: while the batch drains, w1 stops being due (IBM lists it on the control plane's minor). The
// next reconcile uncordons w1's Node, records the batch as w0 alone and announces it; the one after goes on with w0, and
// the call replaces w0 only.
func testRolloutBatchNarrows(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	f.workers[1] = poolWorker("w1", "us-south-2", WorkerStateDeployed, "normal")

	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "w1's Node is uncordoned, w0's stays cordoned")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: worker w1 is " +
		"no longer due and IBM did not take its replace; the replace goes on with worker w0"))
	g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the batch")

	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil))...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
}

// testRolloutBatchHoldsNarrowingWithoutWorkload (holdForNarrowing): testRolloutBatchNarrows with the workload cluster
// not connected and both time limits run out, so that the drain and the volume detach count as finished and the batch
// reaches its IBM call. w1 is no longer due (IBM lists it on the control plane's minor) but its Node cannot be
// uncordoned, and ReplaceWorker would replace it with w0: a worker that is not due is never replaced, so no call is
// made, both Nodes stay cordoned and the token stays with the batch. Once the workload cluster is back, narrow
// uncordons w1 (NodeUncordoned) and the call replaces w0 alone.
func testRolloutBatchHoldsNarrowingWithoutWorkload(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForIBM)
	f.workers[1] = poolWorker("w1", "us-south-2", WorkerStateDeployed, "normal")
	f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](300)
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
	connected := f.clusterCache
	f.clusterCache = clustercache.NewFakeEmptyClusterCache()

	for range 2 {
		f.expect() // no ReplaceWorker: gomock fails the test on one
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "nothing is narrowed without the workload cluster")
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "no IBM call")
		g.Expect(f.upToDate().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
		g.Expect(f.upToDate().Message).To(ContainSubstring("worker w1 is no longer due, and the workload cluster is not " +
			"connected, so CAPIBM cannot uncordon it yet: no IBM call is made until it is connected, then the other workers " +
			"of the batch are replaced; the drained Nodes stay cordoned"))
		g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")))
		g.Expect(f.events()).To(BeEmpty())
		g.Expect(f.lease()).NotTo(BeNil(), "the token stays with the batch")
		f.clock.Step(DisruptionSettleDelay)
	}

	// The workload cluster is back: w1 is uncordoned and left out, then w0 alone is replaced.
	f.setClusterCache(connected)
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: worker w1 is " +
		"no longer due and IBM did not take its replace; the replace goes on with worker w0"))
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil))...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
}

// testRolloutBatchGivenUp: before the call both victims stop being due (the policy is set back to Manual, under which
// CAPIBM replaces no worker on its own). Nothing is narrowed: the whole batch is given up as one replace would be, both
// Nodes uncordoned, the token released, and no ReplaceWorker is sent.
func testRolloutBatchGivenUp(t *testing.T) {
	g := NewWithT(t)
	f := newRolloutFixture(t, nil)
	f.minorBehind("w0", "w1", "w2", "w3")
	inPlaceBatchOf(f, 2)
	batchInPhase(f, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyManual
	f.expect()
	f.reconcile()
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool workers")))
}

// testRolloutBatchResumes: status.disruption was lost (a clusterctl move) while w0 and w1 were drained as one batch.
// With maxUnavailable 2 the markers resume as that batch, with the original drain start and no new announcement; with
// maxUnavailable 1 two marked Nodes are no replace of this strategy, so the rollout does not claim them and the
// scale-down's resume gives them up (uncordon).
func testRolloutBatchResumes(t *testing.T) {
	t.Run("maxUnavailable 2", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2", "w3")
		inPlaceBatchOf(f, 2)
		markForPool(f, poolTestNow.Add(-7*time.Minute), "w0", "w1")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationReplace))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(Equal(poolTestNow.Add(-7 * time.Minute)))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
		g.Expect(f.events()).To(BeEmpty(), "the drain is not announced again")
	})
	t.Run("maxUnavailable 1", func(t *testing.T) {
		g := NewWithT(t)
		f := newRolloutFixture(t, nil)
		f.minorBehind("w0", "w1", "w2", "w3")
		markForPool(f, poolTestNow.Add(-7*time.Minute), "w0", "w1")
		f.expect()
		f.reconcile()
		g.Expect(f.pool.Status.Disruption.Operation).NotTo(Equal(infrav1.WorkerDisruptionOperationReplace))
		g.Expect(f.cordoned()).To(BeEmpty(), "the scale-down's resume gives the unclaimed markers up")
	})
}

// TestVictimsText is the decision table of how WorkersUpToDate names the victims of a replace (victimsText): every
// victim with its class up to maxNamedVictims, then a count of the others. A batch of 500 workers (maxUnavailable 500
// or 100%) with IBM's worker IDs keeps the whole message far below the condition's 32768 characters: the API server
// refuses a longer one, and the batch could then record no next step.
func TestVictimsText(t *testing.T) {
	rollout := func(n int, id func(int) string) *workerRollout {
		ro := &workerRollout{classes: map[string]WorkerUpdateClass{}}
		for i := range n {
			ro.victims = append(ro.victims, id(i))
			ro.classes[id(i)] = WorkerUpdateMinorBehind
		}
		return ro
	}
	short := func(i int) string { return fmt.Sprintf("w%d", i) }
	for _, tc := range []struct {
		victims int
		want    string
	}{
		{victims: 1, want: "worker w0 (MinorBehind)"},
		{victims: 2, want: "workers w0 (MinorBehind) and w1 (MinorBehind)"},
		{victims: 3, want: "workers w0 (MinorBehind), w1 (MinorBehind) and w2 (MinorBehind)"},
		{victims: 4, want: "workers w0 (MinorBehind), w1 (MinorBehind), w2 (MinorBehind) and 1 more"},
		{victims: 9, want: "workers w0 (MinorBehind), w1 (MinorBehind), w2 (MinorBehind) and 6 more"},
	} {
		NewWithT(t).Expect(rollout(tc.victims, short).victimsText()).To(Equal(tc.want), "%d victims", tc.victims)
	}
	t.Run("a victim IBM no longer lists is named without a class", func(t *testing.T) {
		ro := rollout(2, short)
		delete(ro.classes, "w1")
		NewWithT(t).Expect(ro.victimsText()).To(Equal("workers w0 (MinorBehind) and w1"))
	})
	t.Run("a batch of 500 workers keeps WorkersUpToDate within the condition's limit", func(t *testing.T) {
		g := NewWithT(t)
		// IBM's worker ID form, as in the scrubbed fixtures (kube-<cluster ID>-<cluster name>-<pool>-<8 hex digits>).
		ro := rollout(500, func(i int) string { return fmt.Sprintf("kube-iksclusterid00000001-exampletest-addrpro-%08x", i) })
		ro.s = &MachinePoolScope{Pool: &infrav1.IBMCloudManagedMachinePool{}, MachinePool: &clusterv1.MachinePool{}}
		ro.countsKnown, ro.summary = true, RolloutSummary{Workers: 500, Due: 500}
		ro.reportUpToDate(DisruptionDecision{Step: StepDrain, Reason: ReasonDrainingNode,
			Message: "cordoning every victim Node, then evicting their pods"})
		message := condition(ro.s.Pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition).Message
		g.Expect(message).To(Equal("replaced 0 of 500; workers kube-iksclusterid00000001-exampletest-addrpro-00000000 " +
			"(MinorBehind), kube-iksclusterid00000001-exampletest-addrpro-00000001 (MinorBehind), " +
			"kube-iksclusterid00000001-exampletest-addrpro-00000002 (MinorBehind) and 497 more: cordoning every victim " +
			"Node, then evicting their pods"))
		g.Expect(len(message)).To(BeNumerically("<", 1024))
	})
}
