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
	"sync"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// rolloutEnvtestMinReady is the MachinePool's spec.template.spec.minReadySeconds in the whole-rollout envtest: the
// soak a surge worker's Node must pass before the cycle removes a due worker.
const rolloutEnvtestMinReady = 20

// TestIBMCloudManagedMachinePoolSurgeRolloutEnvtest runs a whole rolling update of the default strategy (maxSurge 1 per
// zone, maxUnavailable 0) through spec.rollout.after against the envtest API server, which also plays the workload
// cluster: a Manual pool of 2 zones x 2 workers, all four due, is replaced in two surge cycles. The test plays IBM (a
// fake KubernetesService whose pool and workers it changes between reconciles), the kubelet (it deletes an evicted pod)
// and the Deployment and disruption controllers (it starts a replacement pod on a new worker and writes the
// PodDisruptionBudget's status), so the evictions are real: the budget (minAvailable 3 of 4) allows one disruption at a
// time, the Eviction subresource refuses the second victim's pod until the first pod's replacement runs, and the drain
// reports DrainBlocked meanwhile.
//
// It checks what a whole rollout does end to end, through the real API server and the real patch helper:
//   - IBM refuses the first growth (worker quota): the SurgeRefused hold with its backoff, and the reconcile in the
//     backoff requeues for the hold's retry time (RolloutRecheckAt), not later;
//   - each cycle: the record and the surge-cycle annotation stored (CRD schema) before every IBM call, the cycle's number
//     in the record, the events and WorkersUpToDate, the soak of the new workers' Nodes (minReadySeconds) rechecked at
//     its end, the victims cordoned and drained through the Eviction API before removeWorker, the resize back after
//     DisruptionSettleDelay, WorkerPoolReady True throughout (judged against the base), the disruption token a real
//     Lease held from the growth to the end of the cycle;
//   - the phases Surging, Draining, WaitingForIBM and WaitingForRemoval in that order, the counts (removedWorkers,
//     completedCycles), SurgeCompleted per cycle, and the end: every old worker removed, the pool at its base,
//     WorkersUpToDate True, no record, no annotation, no token, and the rollout's counts kept (4 removed in 2 cycles)
//     after it ended, until the next rollout begins.
//
// Reconcile is called directly with a fake clock; the Cluster is paused at cleanup so that no manager of another test
// acts on it. Nodes are cluster-scoped, so their names and worker IDs (sr-w0 to sr-w7, 10.0.21.1 to 10.0.21.8) are unique
// to this test.
func TestIBMCloudManagedMachinePoolSurgeRolloutEnvtest(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "pool-surge-rollout")
	cluster, pool := envtestDeletablePool(t, namespace, "dev")
	pauseAtCleanup(t, cluster, client.ObjectKeyFromObject(pool))
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	g.Expect(testEnv.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "dev"}, cp)).To(Succeed())
	cp.Status.ControlPlaneVersion.Current = "1.36.5_1537"
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())
	machinePool := &clusterv1.MachinePool{}
	g.Expect(testEnv.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "workers"}, machinePool)).To(Succeed())
	soak := client.MergeFrom(machinePool.DeepCopy())
	machinePool.Spec.Template.Spec.MinReadySeconds = ptr.To[int32](rolloutEnvtestMinReady)
	g.Expect(testEnv.Patch(ctx, machinePool, soak)).To(Succeed())

	ibm := &rolloutEnvtestIBM{sizePerZone: 2}
	clock := clocktesting.NewFakeClock(time.Now())
	zones := []string{"us-south-1", "us-south-2"}
	for i := range 4 {
		ibm.add(fmt.Sprintf("sr-w%d", i), zones[i%2])
		rolloutEnvtestNode(t, i, clock.Now().Add(-time.Hour))
		surgeEnvtestPod(t, namespace, fmt.Sprintf("web-%d", i), rolloutEnvtestNodeName(i))
	}
	// spec.rollout.after lies between the creation of the old workers' Nodes and that of the new ones: the API server
	// sets creationTimestamp from the real clock (to the second), so the test waits until the real clock is past it.
	after := metav1.NewTime(time.Now().Truncate(time.Second).Add(2 * time.Second))
	g.Eventually(func() bool { return time.Now().After(after.Add(time.Second)) }, 5*time.Second, 100*time.Millisecond).Should(BeTrue())
	clock.SetTime(time.Now())
	rolloutAfter := client.MergeFrom(pool.DeepCopy())
	pool.Spec.Rollout.After = after
	g.Expect(testEnv.Patch(ctx, pool, rolloutAfter)).To(Succeed())

	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "web"},
		Spec: policyv1.PodDisruptionBudgetSpec{MinAvailable: ptr.To(intstr.FromInt32(3)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}}}
	g.Expect(testEnv.Create(ctx, pdb)).To(Succeed())
	reader := testEnv.GetAPIReader()
	key := client.ObjectKeyFromObject(pool)
	stored := func() *infrav1.IBMCloudManagedMachinePool {
		latest := &infrav1.IBMCloudManagedMachinePool{}
		g.Expect(reader.Get(ctx, key, latest)).To(Succeed())
		return latest
	}
	pods := &rolloutEnvtestPods{t: t, namespace: namespace, pdb: client.ObjectKeyFromObject(pdb), minAvailable: 3}
	pods.settle()

	mock := ksmock.NewMockKubernetesService(gomock.NewController(t))
	mock.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) ([]kubernetesservice.WorkerPool, error) {
		return []kubernetesservice.WorkerPool{ibm.pool(zones)}, nil
	}).AnyTimes()
	mock.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) ([]kubernetesservice.Worker, error) {
		return ibm.list(), nil
	}).AnyTimes()
	var calls []string
	mock.EXPECT().ResizeWorkerPool(gomock.Any(), mpTestClusterID, testResourceGroupID, mpTestPoolID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, _ string, size int64) error {
			persisted := stored()
			g.Expect(persisted.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation is stored before every resize")
			disruption := persisted.Status.Disruption
			g.Expect(disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "the record is stored before every resize")
			g.Expect(disruption.Surge.BaseSizePerZone).To(Equal(int32(2)))
			if size == 3 {
				g.Expect(disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
				g.Expect(disruption.Surge.Cycle).To(BeNumerically(">=", 1), "the cycle's number is stored with its record")
			}
			calls = append(calls, fmt.Sprintf("resize %d (cycle %d)", size, disruption.Surge.Cycle))
			if len(calls) == 1 {
				// The worker quota of the account is reached: IBM refuses the first growth and changes nothing.
				return &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusBadRequest,
					Code: "E3d61", Description: "The worker quota of the account is reached.", IncidentID: "inc-1"}
			}
			return nil
		}).AnyTimes()
	var phases []infrav1.WorkerDisruptionPhase
	// notePhase records a phase of the cycle as the API server stores it, once per change: after each reconcile, and
	// inside the IBM call, which a reconcile moves past before it returns.
	notePhase := func(phase infrav1.WorkerDisruptionPhase) {
		if phase != "" && (len(phases) == 0 || phases[len(phases)-1] != phase) {
			phases = append(phases, phase)
		}
	}
	mock.EXPECT().RemoveWorker(gomock.Any(), mpTestClusterID, testResourceGroupID, gomock.Any()).DoAndReturn(func(_ context.Context, _, _, id string) error {
		notePhase(stored().Status.Disruption.Phase)
		g.Expect(stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM), "persisted before the call")
		g.Expect(pods.on(rolloutEnvtestNodeName(rolloutEnvtestIndex(id)))).To(BeEmpty(), "the victim's pods are gone before the call")
		calls = append(calls, "remove "+id)
		return nil
	}).AnyTimes()

	recorder := record.NewFakeRecorder(1000)
	var events []string
	r := &IBMCloudManagedMachinePoolReconciler{Client: uncachedClient(t), APIReader: reader, Recorder: recorder,
		Resolver: &recordingResolver{}, ClientBuilder: &stubClientBuilder{kubernetes: mock},
		ClusterCache: clustercache.NewFakeClusterCache(roIndexedClient{uncachedClient(t)}, client.ObjectKeyFromObject(cluster)), Clock: clock}
	poolReadySeen := false
	reconcile := func(step time.Duration) ctrl.Result {
		t.Helper()
		clock.Step(step)
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		for len(recorder.Events) > 0 {
			events = append(events, <-recorder.Events)
		}
		latest := stored()
		notePhase(latest.Status.Disruption.Phase)
		if ready := conditions.Get(latest, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition); ready != nil {
			if ready.Status == metav1.ConditionTrue {
				poolReadySeen = true
			} else if poolReadySeen {
				t.Errorf("WorkerPoolReady went %s (%s: %s) during the rollout; a cycle is judged against its base", ready.Status,
					ready.Reason, ready.Message)
			}
		}
		return result
	}
	// until reconciles every step, settling the pods first (the kubelet, the Deployment and the disruption controller),
	// until done holds, at most limit times.
	until := func(what string, limit int, step time.Duration, done func() bool) {
		t.Helper()
		for range limit {
			pods.settle()
			reconcile(step)
			if done() {
				return
			}
		}
		t.Fatalf("%s: not reached after %d reconciles; IBM calls %v; phases %v; WorkersUpToDate %+v", what, limit, calls, phases,
			conditions.Get(stored(), infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition))
	}
	upToDate := func() *metav1.Condition {
		return conditions.Get(stored(), infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	}
	lease := func() error {
		return reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "dev-ibm-worker-disruption"}, &coordinationv1.Lease{})
	}

	// The first reconciles add the finalizer, record the pause state and observe the pool; DisruptionSettleDelay later
	// the rollout asks IBM to grow the pool, and IBM refuses: the SurgeRefused hold with its 3-minute backoff.
	for range 3 {
		reconcile(0)
	}
	reconcile(managedscope.DisruptionSettleDelay + time.Second)
	g.Expect(calls).To(Equal([]string{"resize 3 (cycle 1)"}))
	hold := stored().Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))
	g.Expect(hold.Attempts).To(Equal(int32(1)))
	g.Expect(hold.RetryTime.Time).To(BeTemporally("==", managedscope.SurgeRetryTime(1, hold.LastAttemptTime.Time)), "the first backoff")
	g.Expect(upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeRefusedReason))
	g.Expect(upToDate().Message).To(ContainSubstring("HTTP 400, code E3d61: The worker quota of the account is reached."))
	g.Expect(stored().Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation), "a refused first growth ends its cycle")
	g.Expect(apierrors.IsNotFound(lease())).To(BeTrue(), "the token is released while the surge is held")
	g.Expect(events).To(ContainElement(HavePrefix("Warning SurgeRefused IBM refused to grow pool workers to 3 workers per zone")))

	// Within the backoff nothing is sent, and the reconcile requeues for the hold's retry time, not at its own interval.
	result := reconcile(2 * time.Minute)
	g.Expect(calls).To(HaveLen(1))
	g.Expect(result.RequeueAfter).To(Equal(hold.RetryTime.Sub(clock.Now())+time.Second), "RolloutRecheckAt for the backoff")

	// Cycle 1 at the retry time: the growth IBM accepts.
	reconcile(hold.RetryTime.Sub(clock.Now()) + time.Second)
	g.Expect(calls).To(Equal([]string{"resize 3 (cycle 1)", "resize 3 (cycle 1)"}))
	g.Expect(stored().Status.Disruption.WorkerIDs).To(Equal([]string{"sr-w0", "sr-w1"}), "the planned victims, one per zone")
	g.Expect(lease()).To(Succeed(), "the cycle holds the Cluster's disruption token")
	g.Expect(events).To(ContainElement(HaveSuffix("(cycle 1)")))
	g.Expect(upToDate().Message).To(ContainSubstring("rolling update of pool workers, cycle 1 (replaced 0 of 4): "))

	for cycle, run := range []struct {
		surge   []int
		victims []int
	}{{surge: []int{4, 5}, victims: []int{0, 1}}, {surge: []int{6, 7}, victims: []int{2, 3}}} {
		number := cycle + 1
		if number == 2 {
			// Cycle 2 starts once the cluster has settled after cycle 1 (DisruptionSettleDelay after its last change).
			until("cycle 2's growth", 10, time.Minute, func() bool { return len(calls) == 6 })
			g.Expect(calls[5]).To(Equal("resize 3 (cycle 2)"))
			g.Expect(events).To(ContainElement(HaveSuffix("(cycle 2)")))
			g.Expect(stored().Status.Disruption.WorkerIDs).To(Equal([]string{"sr-w2", "sr-w3"}))
		}
		// IBM grows every zone by one; the new workers are deployed and their Nodes Ready now. The cycle waits for their
		// soak and rechecks at its end.
		for _, i := range run.surge {
			ibm.add(fmt.Sprintf("sr-w%d", i), zones[i%2])
			rolloutEnvtestNode(t, i, clock.Now())
		}
		ibm.resize(3)
		result := reconcile(0)
		g.Expect(stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
		g.Expect(result.RequeueAfter).To(Equal(rolloutEnvtestMinReady*time.Second+time.Second), "RolloutRecheckAt for the soak")
		g.Expect(upToDate().Message).To(ContainSubstring(fmt.Sprintf("cycle %d (replaced %d of 4): ", number, 2*cycle)))
		g.Expect(upToDate().Message).To(ContainSubstring(fmt.Sprintf("waiting for workers sr-w%d, sr-w%d to be deployed, "+
			"healthy and Ready", run.surge[0], run.surge[1])))
		g.Expect(stored().Status.Rollout.SurgeWorkers).To(HaveValue(Equal(int32(2))))

		// After the soak the victims are cordoned and drained: the budget lets one pod go at a time, so the drain is
		// blocked until the first pod's replacement runs, and the victims are removed by name once both pods are gone.
		replacements := []string{rolloutEnvtestNodeName(run.surge[0]), rolloutEnvtestNodeName(run.surge[1])}
		pods.replaceOn = replacements
		blocked := false
		until(fmt.Sprintf("cycle %d's removal", number), 20, 20*time.Second, func() bool {
			if draining := conditions.Get(stored(), infrav1.IBMCloudManagedMachinePoolDrainingCondition); draining != nil &&
				draining.Reason == infrav1.IBMCloudManagedMachinePoolDrainingDrainBlockedReason {
				blocked = true
			}
			return slices.Contains(calls, fmt.Sprintf("remove sr-w%d", run.victims[1]))
		})
		g.Expect(blocked).To(BeTrue(), "the budget refused the second eviction until the first pod's replacement ran")
		g.Expect(pods.evicted).To(ContainElements(fmt.Sprintf("web-%d", run.victims[0]), fmt.Sprintf("web-%d", run.victims[1])),
			"the victims' pods went through the Eviction API")
		for _, i := range run.victims {
			node := &corev1.Node{}
			g.Expect(reader.Get(ctx, client.ObjectKey{Name: rolloutEnvtestNodeName(i)}, node)).To(Succeed())
			g.Expect(node.Spec.Unschedulable).To(BeTrue(), "sr-w%d is cordoned", i)
		}
		g.Expect(stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))

		// IBM lists the victims deleted and their Nodes go: DisruptionSettleDelay after the removal the pool is resized
		// back to 2, and once IBM shows it the cycle ends.
		ibm.deleted(fmt.Sprintf("sr-w%d", run.victims[0]), fmt.Sprintf("sr-w%d", run.victims[1]))
		for _, i := range run.victims {
			g.Expect(testEnv.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: rolloutEnvtestNodeName(i)}})).To(Succeed())
		}
		until(fmt.Sprintf("cycle %d's resize back", number), 10, time.Minute, func() bool {
			return calls[len(calls)-1] == "resize 2 (cycle "+
				fmt.Sprint(number)+")"
		})
		g.Expect(stored().Status.Rollout.CompletedCycles).To(HaveValue(Equal(int32(number))), "counted when its removal ended")
		g.Expect(stored().Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(2 * number))))
		ibm.resize(2)
		until(fmt.Sprintf("cycle %d's end", number), 5, 30*time.Second, func() bool {
			return stored().Status.Disruption.Operation == ""
		})
		g.Expect(events).To(ContainElement(fmt.Sprintf("Normal SurgeCompleted rolling update cycle %d of pool workers is back at "+
			"2 workers per zone; %d due workers left", number, 4-2*number)))
		g.Expect(stored().Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation ends with the cycle")
		g.Expect(apierrors.IsNotFound(lease())).To(BeTrue(), "the token is released at the end of the cycle")
		if number == 1 {
			g.Expect(upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
			g.Expect(upToDate().Message).To(ContainSubstring("replaced 2 of 4; 1 rolling update cycle so far (maxSurge 1 per " +
				"zone, maxUnavailable 0); cycle 2 starts once the cluster has settled"))
		}
	}

	// The rollout is over: every old worker removed by name, the pool at its base, WorkersUpToDate True, and the counts
	// of the rollout kept (status.rollout shows what the last rollout did until the next one begins).
	g.Expect(calls).To(Equal([]string{"resize 3 (cycle 1)", "resize 3 (cycle 1)", "remove sr-w0", "remove sr-w1",
		"resize 2 (cycle 1)", "resize 3 (cycle 2)", "remove sr-w2", "remove sr-w3", "resize 2 (cycle 2)"}))
	g.Expect(phases).To(ContainElements(infrav1.WorkerDisruptionPhaseSurging, infrav1.WorkerDisruptionPhaseDraining,
		infrav1.WorkerDisruptionPhaseWaitingForIBM, infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(rolloutEnvtestOrdered(phases, infrav1.WorkerDisruptionPhaseSurging, infrav1.WorkerDisruptionPhaseDraining,
		infrav1.WorkerDisruptionPhaseWaitingForIBM, infrav1.WorkerDisruptionPhaseWaitingForRemoval)).To(BeTrue(), "phases %v", phases)
	reconcile(time.Minute)
	final := stored()
	g.Expect(upToDate().Status).To(Equal(metav1.ConditionTrue), "%s: %s", upToDate().Reason, upToDate().Message)
	g.Expect(final.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(final.Status.Rollout.DueWorkers).To(HaveValue(BeZero()))
	g.Expect(final.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(4))), "the count of the rollout that has ended")
	g.Expect(final.Status.Rollout.CompletedCycles).To(HaveValue(Equal(int32(2))), "its two cycles")
	g.Expect(final.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}), "a completed cycle ended the hold")
	g.Expect(final.Spec.ProviderIDList).To(HaveLen(4))
	for i := range 4 {
		g.Expect(final.Spec.ProviderIDList).NotTo(ContainElement(HaveSuffix(fmt.Sprintf("/sr-w%d", i))), "sr-w%d was replaced", i)
	}
	g.Expect(events).NotTo(ContainElement(HavePrefix("Normal WorkerReplaceRequested")), "never an in-place replace")
	g.Expect(poolReadySeen).To(BeTrue())
}

// rolloutEnvtestOrdered reports whether want appear in seen in their order, others between them allowed.
func rolloutEnvtestOrdered(seen []infrav1.WorkerDisruptionPhase, want ...infrav1.WorkerDisruptionPhase) bool {
	i := 0
	for _, phase := range seen {
		if i < len(want) && phase == want[i] {
			i++
		}
	}
	return i == len(want)
}

// rolloutEnvtestIBM is IBM's pool in the whole-rollout envtest: its size per zone and its workers, which the test changes
// between reconciles and the fake KubernetesService serves.
type rolloutEnvtestIBM struct {
	mu          sync.Mutex
	sizePerZone int64
	workers     []kubernetesservice.Worker
}

// add lists a new deployed, healthy worker of the pool in zone.
func (i *rolloutEnvtestIBM) add(id, zone string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.workers = append(i.workers, roWorker(id, mpTestPoolID, zone))
}

// resize sets IBM's size per zone.
func (i *rolloutEnvtestIBM) resize(size int64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.sizePerZone = size
}

// deleted lists the workers as deleted.
func (i *rolloutEnvtestIBM) deleted(ids ...string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for k := range i.workers {
		if slices.Contains(ids, i.workers[k].ID) {
			i.workers[k].ActualState = "deleted"
		}
	}
}

// pool returns IBM's pool with its zones, auto-rebalance on.
func (i *rolloutEnvtestIBM) pool(zones []string) kubernetesservice.WorkerPool {
	i.mu.Lock()
	defer i.mu.Unlock()
	pool := kubernetesservice.WorkerPool{ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: i.sizePerZone}
	for _, z := range zones {
		pool.Zones = append(pool.Zones, kubernetesservice.WorkerPoolZone{ID: z, WorkerCount: i.sizePerZone, AutobalanceEnabled: true})
	}
	return pool
}

// list returns a copy of IBM's workers.
func (i *rolloutEnvtestIBM) list() []kubernetesservice.Worker {
	i.mu.Lock()
	defer i.mu.Unlock()
	return slices.Clone(i.workers)
}

// rolloutEnvtestNodeName is the Node name of worker sr-w<i>: 10.0.21.<i+1>. The range is this test's alone: envtest runs no
// namespace controller, so the pods of another test stay bound to the Node names it used, and a drain of a Node of the
// same name would wait for them.
func rolloutEnvtestNodeName(i int) string {
	return fmt.Sprintf("10.0.21.%d", i+1)
}

// rolloutEnvtestIndex is i of worker ID sr-w<i>.
func rolloutEnvtestIndex(id string) int {
	var i int
	if _, err := fmt.Sscanf(id, "sr-w%d", &i); err != nil {
		panic(fmt.Sprintf("worker ID %q is not sr-w<i>: %v", id, err))
	}
	return i
}

// rolloutEnvtestNode creates the Node of worker sr-w<i>, Ready since readySince, and deletes it when the test ends (if a
// step has not already).
func rolloutEnvtestNode(t *testing.T, i int, readySince time.Time) {
	t.Helper()
	g := NewWithT(t)
	name := rolloutEnvtestNodeName(i)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.NodeSpec{ProviderID: fmt.Sprintf("ibm://%s///%s/sr-w%d", mpTestAccount, mpTestClusterID, i)}}
	g.Expect(testEnv.Create(ctx, node)).To(Succeed())
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(readySince)}}
	g.Expect(testEnv.Status().Update(ctx, node)).To(Succeed())
	t.Cleanup(func() {
		g.Expect(client.IgnoreNotFound(testEnv.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	})
}

// rolloutEnvtestPods plays the kubelet, the Deployment and the disruption controller for the pods with app=web: an
// evicted pod is deleted, a replacement starts on one of the nodes in replaceOn, and the PodDisruptionBudget's status
// counts the healthy pods against minAvailable.
type rolloutEnvtestPods struct {
	t         *testing.T
	namespace string
	pdb       client.ObjectKey
	// minAvailable is the budget's spec.minAvailable.
	minAvailable int32
	// replaceOn are the Nodes the replacements of evicted pods start on, in turn.
	replaceOn []string
	// evicted are the names of the pods the Eviction API took; created counts the replacements.
	evicted []string
	created int
}

// on returns the pods bound to node.
func (p *rolloutEnvtestPods) on(node string) []corev1.Pod {
	pods := &corev1.PodList{}
	NewWithT(p.t).Expect(testEnv.GetAPIReader().List(ctx, pods, client.InNamespace(p.namespace),
		client.MatchingFields{"spec.nodeName": node})).To(Succeed())
	return pods.Items
}

// settle deletes every evicted pod (the kubelet confirms the eviction), starts its replacement Running and Ready on the
// next Node of replaceOn (the Deployment), and writes the budget's status for the pods that are left (the disruption
// controller): the healthy pods, and the disruptions they allow.
func (p *rolloutEnvtestPods) settle() {
	g := NewWithT(p.t)
	pods := &corev1.PodList{}
	g.Expect(testEnv.GetAPIReader().List(ctx, pods, client.InNamespace(p.namespace), client.MatchingLabels{"app": "web"})).To(Succeed())
	healthy := int32(0)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp == nil {
			healthy++
			continue
		}
		p.evicted = append(p.evicted, pod.Name)
		g.Expect(client.IgnoreNotFound(testEnv.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		g.Eventually(func() bool {
			return apierrors.IsNotFound(testEnv.GetAPIReader().Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}))
		}, 10*time.Second, 100*time.Millisecond).Should(BeTrue())
		g.Expect(p.replaceOn).NotTo(BeEmpty(), "pod %s was evicted before the test named the Nodes of its replacement", pod.Name)
		surgeEnvtestPod(p.t, p.namespace, fmt.Sprintf("web-r%d", p.created), p.replaceOn[p.created%len(p.replaceOn)])
		p.created++
		healthy++
	}
	pdb := &policyv1.PodDisruptionBudget{}
	g.Expect(testEnv.Get(ctx, p.pdb, pdb)).To(Succeed())
	pdb.Status.ObservedGeneration = pdb.Generation
	pdb.Status.ExpectedPods = healthy
	pdb.Status.DesiredHealthy = p.minAvailable
	pdb.Status.CurrentHealthy = healthy
	pdb.Status.DisruptionsAllowed = max(healthy-p.minAvailable, 0)
	pdb.Status.DisruptedPods = nil
	g.Expect(testEnv.Status().Update(ctx, pdb)).To(Succeed())
}
