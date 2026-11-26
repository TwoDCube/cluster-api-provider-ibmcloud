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
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// The tests of this file drive the scale-down that removes chosen workers (ScaleDownRemoveChosenWorkers) reconcile by
// reconcile, with the scale-down fixture: a fake management cluster with the disruption token, a fake workload cluster
// and a gomock IBM Cloud Kubernetes Service. ScaleDownRemoveChosenWorkers is ScaleDownMode, the default,
// and the scale-down fixture pins the resize-based fallback for the tests of that mode; chosenReconcile runs the
// default.

// chosenReconcile runs ReconcileNormal once with a new scope in the default mode, ScaleDownRemoveChosenWorkers, as the
// controller does (the fixture's own scope pins the resize-based fallback for the tests of that mode).
func (f *scaleDownFixture) chosenReconcile() Outcome {
	scope := f.poolFixture.scope()
	NewWithT(f.t).Expect(scope.scaleDownMode).To(Equal(ScaleDownRemoveChosenWorkers), "the controller's scope runs ScaleDownMode")
	return scope.ReconcileNormal(context.Background())
}

// drainChosen runs the first two reconciles of a scale-down of chosen workers: the gates pass and w0 and w1 are
// cordoned and drained, then their volumes are taken as detached. It leaves the clock 40 seconds after poolTestNow and
// the scale-down in phase WaitingForVolumeDetach.
func (f *scaleDownFixture) drainChosen() {
	f.t.Helper()
	g := NewWithT(f.t)
	f.expect()
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	f.clock.Step(20 * time.Second)
	f.expect()
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	f.clock.Step(20 * time.Second)
	f.events()
}

// TestMachinePoolScopeScaleDownRemovesChosenWorkers follows one scale-down of chosen workers from the drain to the
// final resize. gomock.InOrder proves the order of the IBM calls: a RemoveWorker per victim only after the drain, with
// status persisted first, and the one resize only once IBM lists every victim deleted, to the size the zones then
// hold, so that IBM's resize removes no worker.
func TestMachinePoolScopeScaleDownRemovesChosenWorkers(t *testing.T) {
	g := NewWithT(t)
	f := newScaleDownFixture(t, nil)
	removing := withState(sdWorkers(), WorkerStateDeleting, "w0", "w1")
	removed := withState(sdWorkers(), WorkerStateDeleted, "w0", "w1")
	smaller := []kubernetesservice.WorkerPool{ibmPool("workers", 1, "us-south-1", "us-south-2")}
	listings := append(append(f.expect(), f.expect()...), f.expect()...)
	removeCall := func(id string) any {
		return f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, id).DoAndReturn(func(context.Context, string, string) error {
			g.Expect(f.persisted).To(HaveLen(1), "status is persisted before the first removal")
			g.Expect(f.persisted[0].Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			pods := &corev1.PodList{}
			g.Expect(f.workload.List(context.Background(), pods, client.MatchingFields{"spec.nodeName": sdNodeName(id)})).To(Succeed())
			g.Expect(pods.Items).To(BeEmpty(), "no removal while a victim still runs evictable pods")
			return nil
		})
	}
	waitRemoving := []any{
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID).Return([]kubernetesservice.WorkerPool{f.ibmPool}, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID).Return(removing, nil),
	}
	settle := []any{
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID).Return([]kubernetesservice.WorkerPool{f.ibmPool}, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID).Return(removed, nil),
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID).Return([]kubernetesservice.WorkerPool{f.ibmPool}, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID).Return(removed, nil),
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, poolTestPoolID, int64(1)).Return(nil),
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID).Return(smaller, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID).Return(removed, nil),
	}
	calls := append(append(listings, removeCall("w0"), removeCall("w1")), waitRemoving...)
	gomock.InOrder(append(calls, settle...)...)

	// 1. CAPIBM chooses w0 and w1 (the oldest of each zone), takes the token, cordons both, then evicts their pods.
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{
		Operation: infrav1.WorkerDisruptionOperationScaleDown, Phase: infrav1.WorkerDisruptionPhaseDraining,
		WorkerIDs: []string{"w0", "w1"}, DrainStartTime: metav1.NewTime(poolTestNow),
	}))
	g.Expect(f.ready().Message).To(Equal("scale-down of pool workers removing workers w0, w1: cordoning every victim Node, then evicting their pods"))
	g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))

	// 2. The pods are gone: on to the volume detach wait.
	f.clock.Step(20 * time.Second)
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	// 3. The pre-call gate passes: WaitingForIBM is persisted, then RemoveWorker is sent for w0 and for w1, and no resize.
	f.clock.Step(20 * time.Second)
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), "the victims stay cordoned")

	// 4. IBM removes the victims: wait, no second call.
	f.clock.Step(30 * time.Second)
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))

	// 5. IBM lists them deleted, but its pool still asks for 2 workers per zone: the resize to the 1 worker per zone
	//    that the zones hold waits until DisruptionSettleDelay after the removal call; the token stays held.
	f.clock.Step(30 * time.Second)
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
	g.Expect(f.pool.Spec.ProviderIDList).To(Equal([]string{providerIDOf("w2"), providerIDOf("w3")}))
	g.Expect(f.ready().Message).To(ContainSubstring("the chosen workers are removed; IBM's pool is resized to 1 workers per zone, " +
		"which removes no worker, from 2026-11-16T12:03:40Z"))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.lease()).NotTo(BeNil())

	// 6. Then the resize is sent once, with lastDisruptionTime persisted before it.
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(f.clock.Now()))
	g.Expect(f.persisted[len(f.persisted)-1].Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.ready().Message).To(ContainSubstring("asking IBM for 1 workers per zone, which the zones hold"))

	// 7. IBM's pool shows the size: the token is released, status.disruption cleared, and the pool is ready.
	f.clock.Step(30 * time.Second)
	g.Expect(f.chosenReconcile()).To(Equal(Done()))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.ready().Status).To(Equal(metav1.ConditionTrue))
	g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Warning")), "nothing unexpected happened")
}

// TestScaleDownChosenRunner checks how the default scale-down parameterises the removal runner: its IBM call removes
// the chosen workers by name, one RemoveWorker per victim IBM is not removing yet.
func TestScaleDownChosenRunner(t *testing.T) {
	g := NewWithT(t)
	f := newScaleDownFixture(t, nil)
	f.workers = withState(f.workers, WorkerStateDeleting, "w0")
	scope := f.poolFixture.scope()
	scope.ControlPlane = f.cp
	sd, err := scope.newScaleDown(scaleDownInput{clients: &poolClients{kubernetes: f.ibm}, pool: &f.ibmPool, workers: f.workers,
		desired: 1, workload: workloadNodes{client: f.workload, nodes: readNodes(t, f.workload)}})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sd.plan.Victims).To(Equal([]string{"w0", "w1"}), "the worker IBM already removes is chosen first")
	g.Expect(sd.runner.call.op).To(Equal(kubernetesservice.OpRemoveWorker))
	g.Expect(sd.runner.call.action).To(Equal("removing the chosen workers w0, w1 of worker pool workers of IBM cluster " + poolTestClusterID))
	g.Expect(sd.chosen.Remove).To(Equal([]string{"w1"}))
	f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w1").Return(nil)
	g.Expect(sd.runner.call.send(context.Background())).To(Succeed(), "only the victim IBM is not removing yet is sent")
	g.Expect(sd.runner.drainsNothing).To(BeFalse())
}

// TestMachinePoolScopeScaleDownChosenCalls covers the removal calls of a scale-down of chosen workers: a repeated call
// sends only what IBM is not removing yet, a 404 is a removal already done, and a refusal holds with the Nodes cordoned.
func TestMachinePoolScopeScaleDownChosenCalls(t *testing.T) {
	e1437 := apiError(kubernetesservice.OpRemoveWorker, http.StatusBadRequest, ClusterMinimumErrorCode)
	t.Run("a 404 for one victim is a removal already done: the next victim is still sent", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.expect()
		gomock.InOrder(
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w0").Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusNotFound, "")),
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w1").Return(nil),
		)
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("a refusal after a first removal holds; the next attempt sends only the missing removal", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.expect()
		gomock.InOrder(
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w0").Return(nil),
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w1").Return(e1437),
		)
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))

		// IBM removes w0; within DisruptionSettleDelay nothing is sent again.
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))

		// After it, the pre-call gate holds while IBM still changes w0 (one worker removal at a time, rule 1).
		f.clock.Step(DisruptionSettleDelay)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForSettledCluster))))
		g.Expect(f.ready().Message).To(ContainSubstring("worker w0 is deleting"))

		// Once IBM lists w0 deleted, only w1 is removed.
		f.workers = withState(f.workers, WorkerStateDeleted, "w0")
		f.clock.Step(time.Minute)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w1").Return(nil)
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("a refusal of the first removal while the replicas go back up aborts at once", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w0").Return(e1437)
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		f.events()

		f.clock.Step(time.Minute)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(Done()))
		g.Expect(f.cordoned()).To(BeEmpty(), "IBM took no removal, so nothing is left to drain for")
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool workers")))
	})
	t.Run("replicas back up after a server error whose removals IBM never took: abort once IBM's listing shows it", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w0").Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.chosenReconcile().Kind).To(Equal(OutcomeTransient))
		f.events()
		f.machinePool.Spec.Replicas = ptr.To[int32](4)

		// Within DisruptionSettleDelay IBM's listing may not show an accepted removal yet: wait.
		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))

		// After it, no victim shows a removal: IBM never took the call, so the scale-down is given up.
		f.clock.Step(DisruptionSettleDelay)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(Done()))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.events()).To(ConsistOf(ContainSubstring("IBM's listing shows that IBM never took the call")))
	})
	t.Run("replicas back up after IBM took one removal: the removal is followed, never given up on a timer", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.expect()
		gomock.InOrder(
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w0").Return(nil),
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, "w1").Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, "")),
		)
		g.Expect(f.chosenReconcile().Kind).To(Equal(OutcomeTransient))

		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.clock.Step(2 * WorkerStuckAfter)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWorkerOperationStuck))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), "IBM may still remove the workers")
		g.Expect(f.lease()).NotTo(BeNil())
	})
}

// TestMachinePoolScopeScaleDownChosenSurprises covers what IBM does on its own during a removal of chosen workers: a
// worker IBM re-creates, or one it removes although CAPIBM did not choose it, is reported once and never acted on; the
// final resize still removes no worker.
func TestMachinePoolScopeScaleDownChosenSurprises(t *testing.T) {
	afterCall := func(f *scaleDownFixture) {
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForRemoval)
		f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(poolTestNow.Add(-10 * time.Minute))
		f.pool.Status.LastDisruptionTime = f.pool.Status.Disruption.IBMRequestTime
		f.cordonVictims(true)
	}
	t.Run("a worker IBM re-creates is reported once, and the resize keeps it", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		afterCall(f)
		f.workers = append(withState(f.workers, WorkerStateDeleting, "w0", "w1"), poolWorker("w4", "us-south-1", "provisioning", ""))
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.events()).To(ConsistOf("Warning UnexpectedScaleDownVictim scale-down of pool workers removing workers w0, w1: " +
			"IBM created worker w4 after the removal began, although a removal by name turns the pool's auto-rebalance off; " +
			"the final resize keeps it, and the next scale-down removes it"))
		g.Expect(f.ready().Message).To(ContainSubstring("IBM created worker w4 after the removal began"))

		f.expect()
		f.chosenReconcile()
		g.Expect(f.events()).To(BeEmpty(), "reported once")

		// The victims are deleted: us-south-1 holds w2 and w4, so the pool keeps 2 workers per zone and IBM's resize
		// removes nothing; no resize is sent because IBM's pool already asks for 2.
		f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
		f.expect()
		g.Expect(f.chosenReconcile().Kind).To(Equal(OutcomeNotDone))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("a worker IBM removes although CAPIBM did not choose it is reported", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		afterCall(f)
		f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w1", "w2")
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.events()).To(ConsistOf(ContainSubstring("IBM also removes worker w2, which CAPIBM did not choose and did not drain")))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the victims stay CAPIBM's choice")
	})
}

// TestMachinePoolScopeScaleDownChosenCompletion covers the final resize of a scale-down of chosen workers once IBM lists
// every victim deleted: it waits for a cluster state that allows a shrink, IBM's answer to it is handled like any
// removal call, and the token is held until IBM's pool shows the size.
func TestMachinePoolScopeScaleDownChosenCompletion(t *testing.T) {
	removed := func(f *scaleDownFixture) {
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForRemoval)
		f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(poolTestNow.Add(-10 * time.Minute))
		f.pool.Status.LastDisruptionTime = f.pool.Status.Disruption.IBMRequestTime
		f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	}
	t.Run("a cluster state that forbids a shrink holds the final resize, with the token", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		removed(f)
		f.cp.Status.State = "unavailable"
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))))
		g.Expect(f.ready().Message).To(ContainSubstring("the chosen workers are removed and the pool is resized once it allows"))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("a server error on the final resize is retried after DisruptionSettleDelay, never at once", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		removed(f)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, poolTestPoolID, int64(1)).
			Return(apiError(kubernetesservice.OpResizeWorkerPool, http.StatusInternalServerError, ""))
		g.Expect(f.chosenReconcile().Kind).To(Equal(OutcomeTransient))
		g.Expect(f.persisted).NotTo(BeEmpty(), "lastDisruptionTime is persisted before the resize")
		g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow))

		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))), "no second resize yet")

		f.clock.Step(DisruptionSettleDelay)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, poolTestPoolID, int64(1)).Return(nil)
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.lease()).NotTo(BeNil(), "the token is held until IBM's pool shows the size")
	})
}

// TestMachinePoolScopeScaleDownChosenClusterMinimum covers CAPIBM's own minimum guard of a removal by name. IBM applies
// no cluster minimum to removeWorker (observed on IBM Cloud: it removed a cluster's last worker), so CheckDisruption's
// capacity rule must hold the scale-down before the first cordon, and again right before the call when the cluster lost
// ready workers during the drain; gomock fails on any RemoveWorker.
func TestMachinePoolScopeScaleDownChosenClusterMinimum(t *testing.T) {
	t.Run("a removal that would leave fewer ready workers than IBM's minimum never starts", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		// An OpenShift cluster (minimum 2) whose only ready workers are w0 and w2 of a one-zone pool that shrinks from 2
		// to 1: the removal of w0 would leave 1 ready worker.
		f.cp.Spec.Distribution = "OpenShift"
		f.pool.Spec.Zones = f.pool.Spec.Zones[:1]
		f.machinePool.Spec.Replicas = ptr.To[int32](1)
		f.ibmPool = ibmPool("workers", 2, "us-south-1")
		f.workers = withState([]kubernetesservice.Worker{f.workers[0], f.workers[2], f.workers[4], f.workers[5]},
			"provision_failed", "o0", "o1")
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.ready().Message).To(ContainSubstring("removing 1 would leave 1, below IBM's minimum of 2 workers"))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("CAPIBM's order removes a broken worker before a ready one, which keeps the minimum", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		// Only w0 and w1 are ready; CAPIBM chooses the failed w2 and w3 instead, which takes no ready capacity away.
		f.workers = withState(f.workers, "provision_failed", "o0", "o1", "w2", "w3")
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w2", "w3"}))
	})
	t.Run("ready workers lost during the drain hold the removal right before the call, with the Nodes cordoned", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.drainChosen()
		f.workers = withState(f.workers, "provision_failed", "o0", "o1", "w2", "w3")
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "no removal was sent")
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
	t.Run("a victim that is not ready takes no ready capacity away, so it is removed next to the minimum", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		// w0 and w1 failed to deploy; the other pool's two ready workers keep the minimum.
		f.workers = withState(f.workers, "deploy_failed", "w0", "w1", "w2", "w3")
		f.expect()
		g.Expect(f.chosenReconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	})
}
