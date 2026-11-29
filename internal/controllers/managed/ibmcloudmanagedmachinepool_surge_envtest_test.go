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
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// TestIBMCloudManagedMachinePoolSurgeEnvtest runs one surge cycle of the default rollout strategy against the envtest
// API server, which also plays the workload cluster, with a PodDisruptionBudget over the pool's pods: every persisted
// status.disruption (the cycle record included) and the surge-cycle annotation pass the CRD schema and land before the
// IBM call they announce, the disruption token is a real Lease, the cordons are real Node patches, and the evictions go
// through the real Eviction subresource, which refuses them while the budget allows no disruption. No disruption
// controller runs in envtest, so the test sets the budget's status as that controller would. Reconcile is called
// directly with a fake clock; the Cluster is paused at cleanup so that no manager of another test acts on it. Nodes are
// cluster-scoped, so their names and worker IDs are unique to this test.
func TestIBMCloudManagedMachinePoolSurgeEnvtest(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "pool-surge")
	cluster, pool := envtestDeletablePool(t, namespace, "dev")
	pauseAtCleanup(t, cluster, client.ObjectKeyFromObject(pool))
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	g.Expect(testEnv.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "dev"}, cp)).To(Succeed())
	cp.Status.ControlPlaneVersion.Current = "1.36.5_1537"
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())

	// Every worker runs the minor before the control plane's, so under the Automatic policy all four are due; the
	// default strategy (maxSurge 1, maxUnavailable 0) replaces them by surge cycles.
	automatic := client.MergeFrom(pool.DeepCopy())
	pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	g.Expect(testEnv.Patch(ctx, pool, automatic)).To(Succeed())

	zones := []string{"us-south-1", "us-south-2"}
	var mu sync.Mutex
	sizePerZone := int64(2)
	workers := make([]kubernetesservice.Worker, 0, 6)
	for i, id := range []string{"su-w0", "su-w1", "su-w2", "su-w3"} {
		w := roWorker(id, mpTestPoolID, zones[i%2])
		w.KubeVersionActual, w.KubeVersionTarget = "1.35.9_1530", "1.35.9_1530"
		workers = append(workers, w)
		envtestScaleDownNode(t, surgeEnvtestNode(id), id)
		surgeEnvtestPod(t, namespace, "web-"+id, surgeEnvtestNode(id))
	}
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "web"},
		Spec: policyv1.PodDisruptionBudgetSpec{MinAvailable: ptr.To(intstr.FromInt32(2)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}}}
	g.Expect(testEnv.Create(ctx, pdb)).To(Succeed())
	setSurgeEnvtestBudget(t, client.ObjectKeyFromObject(pdb), 0)

	ibm := ksmock.NewMockKubernetesService(gomock.NewController(t))
	ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) ([]kubernetesservice.WorkerPool, error) {
		mu.Lock()
		defer mu.Unlock()
		pool := kubernetesservice.WorkerPool{ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: sizePerZone}
		for _, z := range zones {
			pool.Zones = append(pool.Zones, kubernetesservice.WorkerPoolZone{ID: z, WorkerCount: sizePerZone, AutobalanceEnabled: true})
		}
		return []kubernetesservice.WorkerPool{pool}, nil
	}).AnyTimes()
	ibm.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) ([]kubernetesservice.Worker, error) {
		mu.Lock()
		defer mu.Unlock()
		return append([]kubernetesservice.Worker(nil), workers...), nil
	}).AnyTimes()
	reader := testEnv.GetAPIReader()
	key := client.ObjectKeyFromObject(pool)
	stored := func() *infrav1.IBMCloudManagedMachinePool {
		latest := &infrav1.IBMCloudManagedMachinePool{}
		g.Expect(reader.Get(ctx, key, latest)).To(Succeed())
		return latest
	}
	podsOn := func(node string) []corev1.Pod {
		pods := &corev1.PodList{}
		g.Expect(reader.List(ctx, pods, client.InNamespace(namespace), client.MatchingFields{"spec.nodeName": node})).To(Succeed())
		return pods.Items
	}
	var resizes []int64
	ibm.EXPECT().ResizeWorkerPool(gomock.Any(), mpTestClusterID, testResourceGroupID, mpTestPoolID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _, _ string, size int64) error {
			persisted := stored()
			g.Expect(persisted.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation is stored before every resize")
			g.Expect(persisted.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge))
			g.Expect(persisted.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)))
			switch size {
			case 3:
				g.Expect(persisted.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
				g.Expect(persisted.Status.Disruption.Surge.NewestWorkerBefore).To(Equal("su-w3"))
			case 2:
				g.Expect(persisted.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
				g.Expect(persisted.Status.Disruption.Surge.ResizeBackRequests).To(Equal(int32(1)), "counted before the request")
			default:
				t.Errorf("unexpected resize to %d workers per zone", size)
			}
			resizes = append(resizes, size)
			return nil
		}).Times(2)
	var removed []string
	ibm.EXPECT().RemoveWorker(gomock.Any(), mpTestClusterID, testResourceGroupID, gomock.Any()).DoAndReturn(func(_ context.Context, _, _, id string) error {
		g.Expect(stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM), "persisted before the call")
		g.Expect(podsOn(surgeEnvtestNode(id))).To(BeEmpty(), "the victim's pod is gone before the IBM call")
		removed = append(removed, id)
		return nil
	}).Times(2)

	clock := clocktesting.NewFakeClock(time.Now())
	recorder := newMachinePoolFixture(t).recorder
	r := &IBMCloudManagedMachinePoolReconciler{Client: uncachedClient(t), APIReader: reader, Recorder: recorder,
		Resolver: &recordingResolver{}, ClientBuilder: &stubClientBuilder{kubernetes: ibm},
		ClusterCache: clustercache.NewFakeClusterCache(roIndexedClient{uncachedClient(t)}, client.ObjectKeyFromObject(cluster)), Clock: clock}
	reconcile := func(step time.Duration) {
		t.Helper()
		clock.Step(step)
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
	}
	lease := func() error {
		return reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "dev-ibm-worker-disruption"}, &coordinationv1.Lease{})
	}
	// The first two reconciles add the finalizer and record the pause state; the third observes the pool and starts the
	// settle delay. After it, the cycle grows the pool to 3 workers per zone.
	for range 3 {
		reconcile(0)
	}
	reconcile(managedscope.DisruptionSettleDelay + time.Second)
	g.Expect(resizes).To(Equal([]int64{3}))
	g.Expect(lease()).To(Succeed(), "the cycle holds the Cluster's disruption token")
	g.Expect(stored().Status.Disruption.WorkerIDs).To(Equal([]string{"su-w0", "su-w1"}), "the planned victims")

	// IBM grows every zone by one: su-w4 and su-w5, deployed, their Nodes Ready.
	mu.Lock()
	sizePerZone = 3
	workers = append(workers, roWorker("su-w4", mpTestPoolID, "us-south-1"), roWorker("su-w5", mpTestPoolID, "us-south-2"))
	mu.Unlock()
	for _, id := range []string{"su-w4", "su-w5"} {
		envtestScaleDownNode(t, surgeEnvtestNode(id), id)
	}

	// The victims are cordoned and their evictions refused: the budget allows no disruption.
	reconcile(30 * time.Second)
	disruption := stored().Status.Disruption
	g.Expect(disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(disruption.WorkerIDs).To(Equal([]string{"su-w0", "su-w1"}))
	draining := conditions.Get(stored(), infrav1.IBMCloudManagedMachinePoolDrainingCondition)
	g.Expect(draining).NotTo(BeNil())
	g.Expect(draining.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDrainingDrainBlockedReason))
	for _, id := range []string{"su-w0", "su-w1"} {
		node := &corev1.Node{}
		g.Expect(reader.Get(ctx, client.ObjectKey{Name: surgeEnvtestNode(id)}, node)).To(Succeed())
		g.Expect(node.Spec.Unschedulable).To(BeTrue(), "%s is cordoned", id)
		g.Expect(podsOn(surgeEnvtestNode(id))).To(HaveLen(1))
		g.Expect(podsOn(surgeEnvtestNode(id))[0].DeletionTimestamp).To(BeNil(), "the budget refused the eviction")
	}

	// The budget allows two disruptions: the evictions go through, the kubelet (played by the test) confirms them, and
	// the victims are removed by name once their pods are gone.
	setSurgeEnvtestBudget(t, client.ObjectKeyFromObject(pdb), 2)
	reconcile(20 * time.Second)
	for _, id := range []string{"su-w0", "su-w1"} {
		for _, pod := range podsOn(surgeEnvtestNode(id)) {
			g.Expect(pod.DeletionTimestamp).NotTo(BeNil(), "the eviction of %s was accepted", pod.Name)
			g.Expect(testEnv.Delete(ctx, &pod, client.GracePeriodSeconds(0))).To(Succeed())
		}
		g.Eventually(func() []corev1.Pod { return podsOn(surgeEnvtestNode(id)) }, 10*time.Second, 100*time.Millisecond).Should(BeEmpty())
	}
	for range 4 {
		if len(removed) == 2 {
			break
		}
		reconcile(20 * time.Second)
	}
	g.Expect(removed).To(Equal([]string{"su-w0", "su-w1"}))
	g.Expect(podsOn(surgeEnvtestNode("su-w2"))).To(HaveLen(1), "a worker the cycle does not remove keeps its pod")

	// IBM lists the victims deleted; DisruptionSettleDelay after the removal the pool is resized back to 2.
	mu.Lock()
	workers[0].ActualState, workers[1].ActualState = "deleted", "deleted"
	mu.Unlock()
	for _, id := range []string{"su-w0", "su-w1"} {
		g.Expect(testEnv.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: surgeEnvtestNode(id)}})).To(Succeed())
	}
	reconcile(30 * time.Second)
	g.Expect(resizes).To(Equal([]int64{3}), "not before DisruptionSettleDelay after the removal")
	reconcile(managedscope.DisruptionSettleDelay)
	g.Expect(resizes).To(Equal([]int64{3, 2}))

	// IBM shows the base: the cycle ends, its annotation and the token go, and the removed due workers are counted.
	mu.Lock()
	sizePerZone = 2
	mu.Unlock()
	reconcile(30 * time.Second)
	final := stored()
	g.Expect(final.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(final.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(apierrors.IsNotFound(lease())).To(BeTrue(), "the token is released")
	g.Expect(final.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(2))))
	upToDate := conditions.Get(final, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	g.Expect(upToDate.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
}

// surgeEnvtestNode is the Node name of a worker of the surge envtest: 10.0.7.1 to 10.0.7.6 for su-w0 to su-w5.
func surgeEnvtestNode(workerID string) string {
	return "10.0.7." + string(rune('1'+workerID[len(workerID)-1]-'0'))
}

// surgeEnvtestPod creates a Running, Ready pod with the label app=web bound to node: the label puts it under the test's
// PodDisruptionBudget, and Ready makes the API server's eviction check count it as healthy.
func surgeEnvtestPod(t *testing.T, namespace, name, node string) {
	t.Helper()
	g := NewWithT(t)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: map[string]string{"app": "web"}},
		Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "app", Image: "registry.example/app:1"}}}}
	g.Expect(testEnv.Create(ctx, pod)).To(Succeed())
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	g.Expect(testEnv.Status().Update(ctx, pod)).To(Succeed())
}

// setSurgeEnvtestBudget writes the status the disruption controller would write for the test's PodDisruptionBudget
// (minAvailable 2 of the four pods): the generation observed, allowed disruptions, and as many healthy pods as that
// allows.
//
// Parameters:
//   - t: the test.
//   - key: the PodDisruptionBudget.
//   - allowed: the disruptions it allows; 0 refuses every eviction.
func setSurgeEnvtestBudget(t *testing.T, key client.ObjectKey, allowed int32) {
	t.Helper()
	g := NewWithT(t)
	pdb := &policyv1.PodDisruptionBudget{}
	g.Expect(testEnv.Get(ctx, key, pdb)).To(Succeed())
	pdb.Status.ObservedGeneration = pdb.Generation
	pdb.Status.DisruptionsAllowed = allowed
	pdb.Status.CurrentHealthy, pdb.Status.DesiredHealthy, pdb.Status.ExpectedPods = 2+allowed, 2, 4
	g.Expect(testEnv.Status().Update(ctx, pdb)).To(Succeed())
}
