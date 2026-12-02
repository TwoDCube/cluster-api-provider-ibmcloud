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
	"sync"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	clusterctlv1 "sigs.k8s.io/cluster-api/cmd/clusterctl/api/v1alpha3"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/kubeconfig"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// The pool deletion tests call Reconcile on a deleting pool: the skip paths (a deleting Cluster, a clusterctl move)
// remove the finalizer with zero IBM and zero workload-cluster calls; a stand-alone deletion drains every Node before
// RemoveWorkerPool, reports Deleting=True with its reason and removes the finalizer once IBM no longer lists the pool.
// The envtest cases use a real API server for the finalizer and a real ClusterCache for the connect event.

// noWorkloadCallsClusterCache is a ClusterCache for paths that must make no workload-cluster call.
type noWorkloadCallsClusterCache struct {
	clustercache.ClusterCache
	t *testing.T
}

// GetClient implements clustercache.ClusterCache; it fails the test.
func (c noWorkloadCallsClusterCache) GetClient(context.Context, client.ObjectKey) (client.Client, error) {
	c.t.Errorf("ClusterCache.GetClient called, but this path must make no workload-cluster call")
	return nil, clustercache.ErrClusterNotConnected
}

// orderedCalls records the cordons and evictions of the workload cluster, in order.
type orderedCalls struct {
	mu    sync.Mutex
	calls []string
}

// add records one call.
func (o *orderedCalls) add(call string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, call)
}

// all returns the calls so far.
func (o *orderedCalls) all() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.calls...)
}

// deletingMachinePool marks the fixture's pool as deleting and gives it a connected workload cluster with one Node and
// one pod per worker w0..w3; it returns the recorder of the workload calls.
func (f *machinePoolFixture) deletingMachinePool(t *testing.T) *orderedCalls {
	t.Helper()
	f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow.Add(-time.Minute)))
	f.pool.Status.PoolID = mpTestPoolID
	calls := &orderedCalls{}
	objs := make([]client.Object, 0, 8)
	for i, id := range []string{"w0", "w1", "w2", "w3"} {
		name := "10.0.0." + string(rune('1'+i))
		objs = append(objs,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.NodeSpec{ProviderID: "ibm://" + mpTestAccount + "///" + mpTestClusterID + "/" + id}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web-" + id}, Spec: corev1.PodSpec{NodeName: name}})
	}
	workload := fake.NewClientBuilder().WithScheme(machinePoolScheme(t)).WithObjects(objs...).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				calls.add("cordon " + obj.GetName())
				return c.Patch(ctx, obj, patch, opts...)
			},
			SubResourceCreate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, sub client.Object, opts ...client.SubResourceCreateOption) error {
				calls.add("evict " + obj.GetName())
				return c.SubResource(subResource).Create(ctx, obj, sub, opts...)
			},
		}).Build()
	f.clusterCache = clustercache.NewFakeClusterCache(workload, client.ObjectKey{Namespace: mpTestNamespace, Name: mpTestCluster})
	return calls
}

// expectDeleteObservation expects the IBM reads of one delete reconcile: the cluster, the pools (ours in state
// poolState, or none when poolState is "gone") and four ready workers of ours plus two of another pool.
func (f *machinePoolFixture) expectDeleteObservation(poolState string) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
	if poolState == "gone" {
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, nil)
		return
	}
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{{
		ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: 2, ActualState: poolState,
	}}, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(mpTestWorkers(), nil)
}

// mpTestWorkers are four ready workers w0..w3 of the test pool and two of another pool.
func mpTestWorkers() []kubernetesservice.Worker {
	workers := make([]kubernetesservice.Worker, 0, 6)
	for i, id := range []string{"w0", "w1", "w2", "w3", "o0", "o1"} {
		poolID := mpTestPoolID
		if i > 3 {
			poolID = "other-pool"
		}
		workers = append(workers, kubernetesservice.Worker{ID: id, PoolID: poolID, ActualState: "deployed", HealthState: "normal",
			KubeVersionActual: "1.36.5_1540", KubeVersionTarget: "1.36.5_1540"})
	}
	return workers
}

func TestIBMCloudManagedMachinePoolReconcileDeleteSkips(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(f *machinePoolFixture)
	}{
		{name: "the_Cluster_is_being_deleted", modify: func(f *machinePoolFixture) {
			f.cluster.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow))
			f.cluster.Finalizers = []string{clusterv1.ClusterFinalizer}
		}},
		{name: "delete_for_move", modify: func(f *machinePoolFixture) {
			f.pool.Annotations = map[string]string{clusterctlv1.DeleteForMoveAnnotation: ""}
		}},
		{name: "the_Cluster_is_being_deleted_makes_no_workload_call", modify: func(f *machinePoolFixture) {
			f.cluster.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow))
			f.cluster.Finalizers = []string{clusterv1.ClusterFinalizer}
			f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
				Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newMachinePoolFixture(t)
			f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow))
			tc.modify(f)
			r := f.reconciler()
			r.Resolver, r.ClientBuilder, r.ClusterCache = failIfCalledResolver{t: t}, failIfCalledBuilder{t: t}, noWorkloadCallsClusterCache{t: t}
			result, err := f.reconcile(r)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result).To(Equal(ctrl.Result{}))
			err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer is removed, so the object is gone")
		})
	}
}

func TestIBMCloudManagedMachinePoolReconcileDeletePaused(t *testing.T) {
	g := NewWithT(t)
	f := newMachinePoolFixture(t)
	f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow))
	f.cluster.Spec.Paused = ptr.To(true)
	r := f.reconciler()
	r.Resolver, r.ClientBuilder, r.ClusterCache = failIfCalledResolver{t: t}, failIfCalledBuilder{t: t}, noWorkloadCallsClusterCache{t: t}
	_, err := f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	stored := f.stored()
	g.Expect(stored.Finalizers).To(ConsistOf(infrav1.IBMCloudManagedMachinePoolFinalizer), "a paused pool keeps its finalizer")
	g.Expect(conditions.IsTrue(stored, clusterv1.PausedCondition)).To(BeTrue())
}

func TestIBMCloudManagedMachinePoolReconcileDeleteForeignFinalizer(t *testing.T) {
	g := NewWithT(t)
	f := newMachinePoolFixture(t)
	f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(mpTestNow))
	f.pool.Finalizers = []string{"example.com/other"}
	r := f.reconciler()
	r.Resolver, r.ClientBuilder = failIfCalledResolver{t: t}, failIfCalledBuilder{t: t}
	_, err := f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Finalizers).To(ConsistOf("example.com/other"), "an object this controller never finalized is left alone")
}

func TestIBMCloudManagedMachinePoolReconcileDelete(t *testing.T) {
	t.Run("every_Node_is_cordoned_before_the_first_eviction_and_the_pool_removed_after_the_drain", testDeleteDrainsThenRemoves)
	t.Run("the_delete_path_resolves_from_the_IBMCloudManagedCluster", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		f.expectDeleteObservation("")
		_, err := f.reconcile(f.reconciler())
		g.Expect(err).NotTo(HaveOccurred())
		holders := f.resolver.Holders()
		g.Expect(holders).To(HaveLen(1))
		g.Expect(holders[0]).To(BeAssignableToTypeOf(&infrav1.IBMCloudManagedCluster{}))
		g.Expect(holders[0].GetName()).To(Equal(mpTestCluster))
	})
	t.Run("a_deleting_pool_reports_Deleting_True_with_its_reason", testDeleteWaitsForTheWorkloadCluster)
}

// testDeleteDrainsThenRemoves follows one stand-alone pool deletion from the first cordon to the finalizer removal.
func testDeleteDrainsThenRemoves(t *testing.T) {
	g := NewWithT(t)
	f := newMachinePoolFixture(t)
	calls := f.deletingMachinePool(t)
	r := f.reconciler()

	// 1. Every Node is cordoned before the first eviction.
	f.expectDeleteObservation("")
	result, err := f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(BeNumerically("~", 20*time.Second, 3*time.Second), "drainRetryInterval")
	g.Expect(calls.all()).To(Equal([]string{"cordon 10.0.0.1", "cordon 10.0.0.2", "cordon 10.0.0.3", "cordon 10.0.0.4",
		"evict web-w0", "evict web-w1", "evict web-w2", "evict web-w3"}))
	stored := f.stored()
	g.Expect(stored.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	deleting := conditions.Get(stored, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
	g.Expect(deleting.Status).To(Equal(metav1.ConditionTrue), "Deleting is True with its reason while deleting")
	g.Expect(deleting.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingDrainingNodesReason))
	g.Expect(conditions.IsTrue(stored, infrav1.IBMCloudManagedMachinePoolDrainingCondition)).To(BeTrue())

	// 2. Drained: wait for volume detach.
	f.clock.Step(20 * time.Second)
	f.expectDeleteObservation("")
	_, err = f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	// 3. RemoveWorkerPool only after the drain, with phase WaitingForIBM already persisted.
	f.clock.Step(20 * time.Second)
	f.expectDeleteObservation("")
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), mpTestClusterID, testResourceGroupID, mpTestPoolID).DoAndReturn(func(context.Context, string, string, string) error {
		persisted := f.stored().Status.Disruption
		g.Expect(persisted.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(persisted.IBMRequestTime.IsZero()).To(BeFalse())
		return nil
	})
	_, err = f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(conditions.Get(f.stored(), infrav1.IBMCloudManagedMachinePoolDeletingCondition).Reason).
		To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingRemovingWorkerPoolReason))

	// 4. IBM no longer lists the pool: the token goes, then the finalizer, then the object.
	f.clock.Step(30 * time.Second)
	f.expectDeleteObservation("gone")
	result, err = f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{}))
	err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
	lease := &coordinationv1.Lease{}
	err = f.mgmt.Get(context.Background(), client.ObjectKey{Namespace: mpTestNamespace, Name: mpTestCluster + "-ibm-worker-disruption"}, lease)
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the disruption token is released")
}

// testDeleteWaitsForTheWorkloadCluster deletes a pool whose workload cluster is not connected: Deleting is True with the
// gate's reason, and nothing is removed.
func testDeleteWaitsForTheWorkloadCluster(t *testing.T) {
	g := NewWithT(t)
	f := newMachinePoolFixture(t)
	f.deletingMachinePool(t)
	f.clusterCache = clustercache.NewFakeEmptyClusterCache()
	f.expectDeleteObservation("")
	result, err := f.reconcile(f.reconciler())
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(BeNumerically("~", 2*time.Minute, 15*time.Second), "guardedPoll is the backstop of the connect event")
	deleting := conditions.Get(f.stored(), infrav1.IBMCloudManagedMachinePoolDeletingCondition)
	g.Expect(deleting.Status).To(Equal(metav1.ConditionTrue))
	g.Expect(deleting.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason), "no RemoveWorkerPool")
}

// triedClusterCache is a ClusterCache without a connection to the workload cluster whose health checking state is
// health, as Cluster API reports it after the connection attempts of this controller process.
type triedClusterCache struct {
	clustercache.ClusterCache
	health clustercache.HealthCheckingState
}

// GetHealthCheckingState implements clustercache.ClusterCache; it returns the configured state.
func (c triedClusterCache) GetHealthCheckingState(context.Context, client.ObjectKey) clustercache.HealthCheckingState {
	return c.health
}

// TestIBMCloudManagedMachinePoolReconcileDeleteIBMClusterNotFound runs a pool deletion whose GetCluster IBM answers with
// 404 A0006 through the reconciler (the scope's decision table is TestDecidePoolClusterNotFound). IBM's code does not
// tell a cluster that is gone from one IBM does not find in the resource group of the request, so the workload cluster
// decides: while it is connected, and after a controller restart for a deletion that saw it answering, the finalizer
// stays with Deleting IBMClusterNotVisible, no other IBM call is made (gomock fails on one) and nothing is cordoned; a
// deletion that never saw it answering waits for the connection until DeleteLookupGracePeriod after the first 404 of
// the series of 404 checks and a failed connection attempt of this controller since then, and only then removes the
// finalizer. The record of the run of 404 answers is persisted on the object, so that a restart keeps it, also when a
// reconcile in between reported something else.
func TestIBMCloudManagedMachinePoolReconcileDeleteIBMClusterNotFound(t *testing.T) {
	notFound := ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, "A0006")
	checks := func(f *machinePoolFixture) string {
		return " removes IBM worker pool " + f.pool.Spec.PoolName + " once IBM finds the cluster again. Check that the cluster " +
			"is in that resource group (spec.resourceGroup.id of IBMCloudManagedCluster " + f.infra.Name + ", which " +
			"Cluster.spec.infrastructureRef names) and the account and IAM scope of the credentials; if the IBM cluster is gone, " +
			"or to leave the IBM pool alone, remove the finalizer " + infrav1.IBMCloudManagedMachinePoolFinalizer + " by hand"
	}
	expectKept := func(g Gomega, f *machinePoolFixture, result ctrl.Result, reason, message string, requeue time.Duration) {
		g.Expect(result.RequeueAfter).To(BeNumerically("~", requeue, requeue/4))
		stored := f.stored()
		g.Expect(stored.Finalizers).To(ConsistOf(infrav1.IBMCloudManagedMachinePoolFinalizer))
		deleting := conditions.Get(stored, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
		g.Expect(deleting.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(deleting.Reason).To(Equal(reason))
		g.Expect(deleting.Message).To(Equal(message))
	}
	since := "2026-11-16T12:00:00Z"

	t.Run("a connected workload cluster keeps the finalizer, also after a controller restart", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		r := f.reconciler()
		f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(2)

		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		notVisible := managedscope.MachinePoolIBMClusterNotVisibleReason
		expectKept(g, f, result, notVisible, "IBM Cloud answered HTTP 404, code A0006 for IBM cluster "+mpTestClusterID+
			" in resource group "+testResourceGroupID+", but the workload cluster still answers with its kubeconfig, so the "+
			"cluster is not gone; CAPIBM keeps the finalizer and"+checks(f), 15*time.Minute)
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundAnsweredAnnotation, since))
		g.Expect(calls.all()).To(BeEmpty(), "nothing is cordoned for a pool whose cluster IBM does not find")

		// A restart long after the grace period: the ClusterCache has no connection until it connects again, and its
		// tries since the 404 failed so far.
		f.clock.SetTime(mpTestNow.Add(2 * managedscope.DeleteLookupGracePeriod))
		r.ClusterCache = triedClusterCache{ClusterCache: clustercache.NewFakeEmptyClusterCache(),
			health: clustercache.HealthCheckingState{LastProbeTime: f.clock.Now(), ConsecutiveFailures: 2}}
		result, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		expectKept(g, f, result, notVisible, "IBM Cloud answered HTTP 404, code A0006 for IBM cluster "+mpTestClusterID+
			" in resource group "+testResourceGroupID+"; the workload cluster answered with its kubeconfig after IBM's first 404 "+
			"of this deletion and is not connected now, which does not tell a cluster that is gone from a connection that is "+
			"not back yet, so CAPIBM keeps the finalizer and"+checks(f), 15*time.Minute)
		g.Expect(calls.all()).To(BeEmpty())
	})

	t.Run("a workload cluster never seen answering is waited for, then the finalizer goes", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t) // deleted a minute ago
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(3)

		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		waiting := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason
		expectKept(g, f, result, waiting, "IBM Cloud answered HTTP 404, code A0006 for IBM cluster "+mpTestClusterID+
			" in resource group "+testResourceGroupID+" since "+since+", and the workload cluster is not connected, so CAPIBM "+
			"cannot yet tell a cluster that is gone from one IBM does not find in that resource group; it checks again every "+
			"minute until 2026-11-16T12:30:00Z; then, once a connection attempt to the workload cluster has failed since "+since+
			", it counts IBM worker pool "+f.pool.Spec.PoolName+" as gone with its cluster unless IBM's account-wide cluster "+
			"listing shows the cluster alive", time.Minute)
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))

		// The grace period is over, but this controller (restarted) has not tried to connect since the 404.
		f.clock.SetTime(mpTestNow.Add(managedscope.DeleteLookupGracePeriod))
		result, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		expectKept(g, f, result, waiting, "IBM Cloud answered HTTP 404, code A0006 for IBM cluster "+mpTestClusterID+
			" in resource group "+testResourceGroupID+" since "+since+", and the workload cluster is not connected, but this "+
			"controller has not tried to connect to it since then (as after a restart), so CAPIBM cannot yet tell a cluster "+
			"that is gone from one IBM does not find in that resource group; it checks again every minute and counts IBM "+
			"worker pool "+f.pool.Spec.PoolName+" as gone with its cluster once a connection attempt has failed, unless IBM's "+
			"account-wide cluster listing shows the cluster alive", time.Minute)

		// A try fails and IBM's account-wide listing does not show the cluster: the cluster counts as gone, and the
		// finalizer goes.
		r.ClusterCache = triedClusterCache{ClusterCache: clustercache.NewFakeEmptyClusterCache(),
			health: clustercache.HealthCheckingState{LastProbeTime: f.clock.Now(), ConsecutiveFailures: 1}}
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, nil)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer went, and the object with it")
	})

	// restarted gives the reconciler a ClusterCache as after a controller restart at the fixture clock's time, whose one
	// try to connect since then failed.
	restarted := func(f *machinePoolFixture, r *IBMCloudManagedMachinePoolReconciler) {
		r.ClusterCache = triedClusterCache{ClusterCache: clustercache.NewFakeEmptyClusterCache(),
			health: clustercache.HealthCheckingState{LastProbeTime: f.clock.Now().Add(-5 * time.Second), ConsecutiveFailures: 1}}
	}
	forbidden := ibmError(kubernetesservice.OpGetCluster, http.StatusForbidden, "")

	t.Run("an answer of the workload cluster during a GetCluster 403 is persisted and kept after a restart", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		live := f.clusterCache
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		gomock.InOrder(
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound),
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, forbidden),
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound),
		)
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))

		// IBM refuses the lookup while the ClusterCache is connected: the answer reaches the object with this reconcile.
		f.clock.SetTime(mpTestNow.Add(time.Minute))
		r.ClusterCache = live
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		stored := f.stored()
		g.Expect(conditions.Get(stored, infrav1.IBMCloudManagedMachinePoolDeletingCondition).Reason).To(Equal(managedscope.MachinePoolIBMAPIErrorReason))
		g.Expect(stored.Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundAnsweredAnnotation, "2026-11-16T12:01:00Z"))

		// A manager restart an hour after the first 404, and one failed try: the pool is still not counted as gone.
		f.clock.SetTime(mpTestNow.Add(time.Hour))
		restarted(f, r)
		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		expectKept(g, f, result, managedscope.MachinePoolIBMClusterNotVisibleReason, "IBM Cloud answered HTTP 404, code A0006 for "+
			"IBM cluster "+mpTestClusterID+" in resource group "+testResourceGroupID+"; the workload cluster answered with its "+
			"kubeconfig after IBM's first 404 of this deletion and is not connected now, which does not tell a cluster that is "+
			"gone from a connection that is not back yet, so CAPIBM keeps the finalizer and"+checks(f), 15*time.Minute)
		g.Expect(calls.all()).To(BeEmpty())
	})

	t.Run("a GetCluster 403 between two 404 checks starts the grace period again", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		gomock.InOrder(
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound),
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, forbidden).Times(2),
			f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(2),
		)
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		for _, minute := range []time.Duration{1, 31} {
			f.clock.SetTime(mpTestNow.Add(minute * time.Minute))
			_, err = f.reconcile(r)
			g.Expect(err).NotTo(HaveOccurred())
		}

		// 45 minutes after the first 404, right after a restart with one failed try: the 30 minutes after that 404 were
		// mostly a 403, so a new series of 404 checks begins.
		f.clock.SetTime(mpTestNow.Add(45 * time.Minute))
		restarted(f, r)
		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically("~", time.Minute, 15*time.Second))
		stored := f.stored()
		g.Expect(stored.Finalizers).To(ConsistOf(infrav1.IBMCloudManagedMachinePoolFinalizer))
		g.Expect(stored.Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, "2026-11-16T12:45:00Z"))
		deleting := conditions.Get(stored, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
		g.Expect(deleting.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason))
		g.Expect(deleting.Message).To(ContainSubstring("it checks again every minute until 2026-11-16T13:15:00Z"))

		// 30 minutes of 404 checks later, another failed try and no listed cluster: the finalizer goes.
		f.clock.SetTime(mpTestNow.Add(75 * time.Minute))
		restarted(f, r)
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, nil)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer went, and the object with it")
	})

	// A pause of the Cluster between two 404 checks, with a controller restart during it: a paused pool returns from
	// Reconcile before the deletion runs, so its Deleting condition still says WaitingForWorkloadCluster after the
	// unpause, and only the Paused condition shows the pause. Without the pause rule, the first 404 check after the
	// unpause at +35 removed the finalizer, since the series looked 35 minutes old.
	t.Run("a pause of the Cluster between two 404 checks starts the grace period again", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		// Three 404 checks in all: none while paused (gomock fails on any other IBM call).
		f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(3)
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))

		setPaused := func(paused bool) {
			cluster := &clusterv1.Cluster{}
			g.Expect(f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.cluster), cluster)).To(Succeed())
			cluster.Spec.Paused = ptr.To(paused)
			g.Expect(f.mgmt.Update(context.Background(), cluster)).To(Succeed())
		}
		setPaused(true)
		for _, minute := range []time.Duration{1, 16, 31} {
			f.clock.SetTime(mpTestNow.Add(minute * time.Minute))
			_, err = f.reconcile(r)
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(conditions.IsTrue(f.stored(), clusterv1.PausedCondition)).To(BeTrue())
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since),
			"a pause writes nothing but Cluster API's own condition")

		// The unpause at +35 flips Paused to False and requeues; then the first 404 check after it, right after the
		// restart, with one failed try: a new series begins.
		setPaused(false)
		f.clock.SetTime(mpTestNow.Add(35 * time.Minute))
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		f.alignPausedTransition(t, f.clock.Now())
		restarted(f, r)
		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically("~", time.Minute, 15*time.Second))
		stored := f.stored()
		g.Expect(stored.Finalizers).To(ConsistOf(infrav1.IBMCloudManagedMachinePoolFinalizer))
		g.Expect(stored.Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, "2026-11-16T12:35:00Z"))
		deleting := conditions.Get(stored, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
		g.Expect(deleting.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason))
		g.Expect(deleting.Message).To(ContainSubstring("it checks again every minute until 2026-11-16T13:05:00Z"))

		// 30 minutes of 404 checks after the unpause, another failed try and no listed cluster: the finalizer goes.
		f.clock.SetTime(mpTestNow.Add(65 * time.Minute))
		restarted(f, r)
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, nil)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer went, and the object with it")
	})

	// A Paused lastTransitionTime after the controller's clock (a leader whose clock ran ahead of this one, or an edited
	// status). Counted at once, it lay after every new start, so every 404 check wrote a new start, each write triggered
	// the next reconcile (the controller has no generation predicate on its own object), and the pool of a cluster that
	// is gone never lost its finalizer. Such a time is not counted until the clock passes it (pausedAfter), so the
	// checks write nothing and the grace period ends.
	t.Run("a Paused time ahead of the clock writes nothing and the grace period still ends", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		// One 404 check a minute from +0 to +30.
		f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(31)
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))
		f.alignPausedTransition(t, mpTestNow.Add(6*time.Hour))
		version := f.stored().ResourceVersion

		for minute := time.Duration(1); minute < 30; minute++ {
			f.clock.SetTime(mpTestNow.Add(minute * time.Minute))
			result, err := f.reconcile(r)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.RequeueAfter).To(BeNumerically("~", time.Minute, 15*time.Second))
			stored := f.stored()
			g.Expect(stored.ResourceVersion).To(Equal(version), "the 404 check at minute %d writes nothing", minute)
			g.Expect(stored.Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since))
		}

		// 30 minutes of 404 checks after the first, right after a restart with one failed try, and no listed cluster: the
		// finalizer goes.
		f.clock.SetTime(mpTestNow.Add(30 * time.Minute))
		restarted(f, r)
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, nil)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer went, and the object with it")
	})

	// Cluster.spec.infrastructureRef names an IBMCloudManagedCluster of another resource group than the IBM cluster's, so
	// IBM answers the pool's lookup with 404, and the management cluster cannot reach the workload cluster. Without the
	// account-wide listing the finalizer went after 30 minutes and one failed try, and the IBM pool and its workers kept
	// running unmanaged.
	t.Run("a cluster IBM lists alive in another resource group keeps the finalizer until IBM lists it as deleting", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		r := f.reconciler()
		otherGroup := "ffffffffffffffffffffffffffffffff"
		listed := func(state string) []kubernetesservice.ListedCluster {
			return []kubernetesservice.ListedCluster{{ID: mpTestClusterID, Name: "c", ResourceGroupID: otherGroup, State: state}}
		}
		f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(nil, notFound).Times(3)
		gomock.InOrder(
			f.ibm.EXPECT().ListClusters(gomock.Any()).Return(listed("normal"), nil),
			f.ibm.EXPECT().ListClusters(gomock.Any()).Return(listed("deleting"), nil),
		)
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())

		// 30 minutes of 404 checks later, right after a restart with one failed try: IBM lists the cluster alive in its
		// own resource group, so the finalizer stays, persisted with its reason and message.
		f.clock.SetTime(mpTestNow.Add(managedscope.DeleteLookupGracePeriod))
		restarted(f, r)
		result, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		expectKept(g, f, result, managedscope.MachinePoolIBMClusterNotVisibleReason, "IBM Cloud answered HTTP 404, code "+
			"A0006 for IBM cluster "+mpTestClusterID+" in resource group "+testResourceGroupID+", spec.resourceGroup.id of "+
			"IBMCloudManagedCluster "+f.infra.Name+", which Cluster.spec.infrastructureRef names, but lists the cluster in "+
			"resource group "+otherGroup+" (state normal), so neither the cluster nor IBM worker pool "+f.pool.Spec.PoolName+
			" is gone; CAPIBM never counts a pool as gone with a cluster that IBM lists alive, keeps the finalizer "+
			infrav1.IBMCloudManagedMachinePoolFinalizer+" and removes nothing. If that reference was pointed at another "+
			"IBMCloudManagedCluster, point it back at the one with spec.resourceGroup.id "+otherGroup+", and CAPIBM removes "+
			"the IBM pool; or delete the cluster in IBM Cloud, and CAPIBM removes the finalizer once IBM no longer lists it "+
			"alive; or remove the finalizer by hand, which leaves the IBM pool alone", 15*time.Minute)
		g.Expect(f.stored().Annotations).To(HaveKeyWithValue(managedscope.PoolIBMClusterNotFoundSinceAnnotation, since),
			"the series goes on, so the next check lists again")
		g.Expect(calls.all()).To(BeEmpty(), "nothing is cordoned")

		// The cluster is deleted in IBM Cloud: IBM lists it as deleting, and the pool goes with it.
		f.clock.SetTime(mpTestNow.Add(managedscope.DeleteLookupGracePeriod + 15*time.Minute))
		restarted(f, r)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		err = f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.pool), &infrav1.IBMCloudManagedMachinePool{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the finalizer went, and the object with it")
	})
}

// alignPausedTransition sets the lastTransitionTime of the persisted pool's Paused condition to at. Cluster API's
// EnsurePausedCondition stamps a flip with the wall clock (conditions.Set uses metav1.Now), while the reconciler of
// these tests runs on a fake clock that lies before it, and pausedAfter does not count a flip after the scope clock's
// now: without this, a flip in a test would not count at all. In production the flip and the checks after it read a
// controller's wall clock, which this restores for the flip that just happened. A time after the fake clock stands for
// a stamp from a clock ahead of the controller's, or an edited status.
//
// Parameters:
//   - t is the running test.
//   - at is the time of the flip on the fake clock.
func (f *machinePoolFixture) alignPausedTransition(t *testing.T, at time.Time) {
	t.Helper()
	g := NewWithT(t)
	pool := f.stored()
	aligned := false
	// conditions.Set keeps the lastTransitionTime of a condition whose status does not change, so the slice element is
	// written directly.
	for i := range pool.Status.Conditions {
		if pool.Status.Conditions[i].Type == clusterv1.PausedCondition {
			pool.Status.Conditions[i].LastTransitionTime = metav1.NewTime(at)
			aligned = true
		}
	}
	g.Expect(aligned).To(BeTrue(), "EnsurePausedCondition set the Paused condition")
	g.Expect(f.mgmt.Status().Update(context.Background(), pool)).To(Succeed())
}

// expectDeleteObservationIn expects the IBM reads of one delete reconcile of the steady pool, whose IBM cluster is in
// state.
//
// Parameters:
//   - state is the IBM cluster state GetCluster answers.
func (f *machinePoolFixture) expectDeleteObservationIn(state string) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: state}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{{
		ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: 2,
	}}, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(mpTestWorkers(), nil)
}

// TestIBMCloudManagedMachinePoolReconcileDeletePreCallClusterState checks the pre-call cluster-state gate of a pool
// deletion in the controller: an IBM cluster that turns scaled_down while the pool's Nodes drain gets no
// RemoveWorkerPool (gomock fails on an unexpected one); Deleting says why, the Nodes stay cordoned, the reconcile
// comes back at guardedPoll, and the call is sent once the cluster is normal again.
func TestIBMCloudManagedMachinePoolReconcileDeletePreCallClusterState(t *testing.T) {
	g := NewWithT(t)
	f := newMachinePoolFixture(t)
	calls := f.deletingMachinePool(t)
	r := f.reconciler()

	// 1. The cluster is normal: the drain starts.
	f.expectDeleteObservationIn("normal")
	_, err := f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))

	// 2. The cluster turns scaled_down while the Nodes drain: the drain finishes, as it makes no IBM call.
	f.clock.Step(20 * time.Second)
	f.expectDeleteObservationIn("scaled_down")
	_, err = f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	drainCalls := calls.all()

	// 3. The pre-call gate reads the state of this reconcile: no RemoveWorkerPool, and the Nodes are left as they are.
	f.clock.Step(20 * time.Second)
	f.expectDeleteObservationIn("scaled_down")
	result, err := f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(BeNumerically("~", 2*time.Minute, 15*time.Second), "rechecked at guardedPoll")
	stored := f.stored()
	g.Expect(stored.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
	g.Expect(stored.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "no call was attempted")
	reason, message := f.deletingReason()
	g.Expect(reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingWaitingForClusterStateReason))
	g.Expect(message).To(Equal("IBM cluster " + mpTestClusterID + " is scaled_down; worker operations are not safe in that " +
		"state, so CAPIBM waits until IBM reports another state; the drained Nodes stay cordoned"))
	g.Expect(calls.all()).To(Equal(drainCalls), "no Node is patched: the cordons stay")

	// 4. The cluster is normal again: RemoveWorkerPool is sent, once.
	f.clock.Step(2 * time.Minute)
	f.expectDeleteObservationIn("normal")
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), mpTestClusterID, testResourceGroupID, mpTestPoolID).Return(nil)
	_, err = f.reconcile(r)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.stored().Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	reason, _ = f.deletingReason()
	g.Expect(reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingRemovingWorkerPoolReason))
}

// expectDeleteObservationWith expects the IBM reads of one delete reconcile of the steady pool, whose IBM cluster also
// lists extra.
func (f *machinePoolFixture) expectDeleteObservationWith(extra ...kubernetesservice.Worker) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{{
		ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: 2,
	}}, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(append(mpTestWorkers(), extra...), nil)
}

// deletingReason returns the reason and message of the stored pool's Deleting condition.
func (f *machinePoolFixture) deletingReason() (string, string) {
	f.t.Helper()
	deleting := conditions.Get(f.stored(), infrav1.IBMCloudManagedMachinePoolDeletingCondition)
	if deleting == nil {
		return "", ""
	}
	return deleting.Reason, deleting.Message
}

// restarted returns a reconciler with r's dependencies and an empty first-seen map, as after a controller restart.
func restarted(r *IBMCloudManagedMachinePoolReconciler) *IBMCloudManagedMachinePoolReconciler {
	return &IBMCloudManagedMachinePoolReconciler{Client: r.Client, APIReader: r.APIReader, Recorder: r.Recorder,
		Resolver: r.Resolver, ClientBuilder: r.ClientBuilder, ClusterCache: r.ClusterCache, Clock: r.Clock,
		WatchFilterValue: r.WatchFilterValue}
}

// holdUntil reconciles the deleting pool every 10 minutes while o2 stays provision_pending, as the deletion's own
// requeue (guardedPoll, 2 minutes) would, and expects every reconcile to hold at the settled-cluster gate; then it
// sets the clock to at. The listings keep the reconciler's first-seen map current (transitionalObservationMaxGap).
//
// Parameters:
//   - r is the reconciler.
//   - at is the clock reading to stop at.
func (f *machinePoolFixture) holdUntil(r *IBMCloudManagedMachinePoolReconciler, at time.Time) {
	f.t.Helper()
	g := NewWithT(f.t)
	const every = 10 * time.Minute
	for f.clock.Now().Add(every).Before(at) {
		f.clock.Step(every)
		f.expectDeleteObservationWith(mpTestOtherWorker("provision_pending"))
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		reason, _ := f.deletingReason()
		g.Expect(reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingWaitingForSettledClusterReason), "held at %s", f.clock.Now())
	}
	f.clock.SetTime(at)
}

// TestIBMCloudManagedMachinePoolReconcileDeleteStuckWorker checks CheckDisruption rule 1 in the controller: another
// pool's provision_pending worker holds a pool deletion's gates however long IBM takes (IBM retries a worker that
// is not in a definitive failed state until it recovers), and the reconciler's first-seen map, fed by its own listings
// and read through the fake clock, only decides when the wait is reported as WorkerOperationStuck. The map lives in
// memory only, so after a restart the report starts again from the restart.
func TestIBMCloudManagedMachinePoolReconcileDeleteStuckWorker(t *testing.T) {
	settled := infrav1.IBMCloudManagedMachinePoolDeletingWaitingForSettledClusterReason
	const stuckReport = "WorkerOperationStuck: IBM has been changing worker o2 for more than 60 minutes"
	// firstReconcile reconciles the deleting pool once at mpTestNow, while o2 is provision_pending: the gate holds.
	firstReconcile := func(t *testing.T, f *machinePoolFixture, r *IBMCloudManagedMachinePoolReconciler) {
		t.Helper()
		g := NewWithT(t)
		f.expectDeleteObservationWith(mpTestOtherWorker("provision_pending"))
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		reason, message := f.deletingReason()
		g.Expect(reason).To(Equal(settled))
		g.Expect(message).To(ContainSubstring("worker o2 is provision_pending"))
	}
	// lastReconcile reconciles once more with o2 still provision_pending and returns the Deleting reason and message.
	lastReconcile := func(t *testing.T, f *machinePoolFixture, r *IBMCloudManagedMachinePoolReconciler) (string, string) {
		t.Helper()
		f.expectDeleteObservationWith(mpTestOtherWorker("provision_pending"))
		_, err := f.reconcile(r)
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		return f.deletingReason()
	}
	t.Run("first_seen_more_than_60m_ago_it_still_blocks_and_is_reported", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		r := f.reconciler()
		firstReconcile(t, f, r)
		f.holdUntil(r, mpTestNow.Add(managedscope.WorkerStuckAfter+time.Minute))
		g.Expect(calls.all()).To(BeEmpty(), "nothing is cordoned while the gate holds")

		reason, message := lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled), "the gate still holds")
		g.Expect(message).To(ContainSubstring(stuckReport))
		g.Expect(calls.all()).To(BeEmpty())
	})
	t.Run("first_seen_less_than_60m_ago_it_blocks_without_the_report", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		r := f.reconciler()
		firstReconcile(t, f, r)
		f.holdUntil(r, mpTestNow.Add(managedscope.WorkerStuckAfter-time.Minute))
		reason, message := lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled))
		g.Expect(message).NotTo(ContainSubstring("WorkerOperationStuck"))
		g.Expect(calls.all()).To(BeEmpty())
	})
	t.Run("a_restart_reports_again_only_WorkerStuckAfter_after_the_restart", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		calls := f.deletingMachinePool(t)
		r := f.reconciler()
		firstReconcile(t, f, r)
		f.holdUntil(r, mpTestNow.Add(managedscope.WorkerStuckAfter+time.Minute))

		// The controller restarts after the worker has been provision_pending for more than WorkerStuckAfter.
		r = restarted(r)
		restart := f.clock.Now()
		reason, message := lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled))
		g.Expect(message).NotTo(ContainSubstring("WorkerOperationStuck"), "the empty map starts the report again")
		f.holdUntil(r, restart.Add(managedscope.WorkerStuckAfter-time.Minute))
		reason, message = lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled))
		g.Expect(message).NotTo(ContainSubstring("WorkerOperationStuck"), "still within WorkerStuckAfter of the restart")

		f.holdUntil(r, restart.Add(managedscope.WorkerStuckAfter+time.Minute))
		reason, message = lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled), "the gate holds however long IBM takes")
		g.Expect(message).To(ContainSubstring(stuckReport))
		g.Expect(calls.all()).To(BeEmpty())
	})
	t.Run("a_gap_in_the_listings_longer_than_WorkerStuckAfter_counts_like_a_restart", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		r := f.reconciler()
		firstReconcile(t, f, r)
		// No pool of the Cluster listed the workers in between (a paused Cluster, a stalled controller).
		f.clock.Step(managedscope.WorkerStuckAfter + time.Minute)
		reason, message := lastReconcile(t, f, r)
		g.Expect(reason).To(Equal(settled))
		g.Expect(message).NotTo(ContainSubstring("WorkerOperationStuck"), "nothing shows that o2 stayed transitional in between")
	})
	t.Run("the entry is dropped once the worker is deployed", func(t *testing.T) {
		g := NewWithT(t)
		f := newMachinePoolFixture(t)
		f.deletingMachinePool(t)
		r := f.reconciler()
		f.expectDeleteObservationWith(mpTestOtherWorker("provision_pending"))
		_, err := f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(r.transitional.snapshot("cluster-uid", f.clock.Now())).To(HaveKey("o2"), "the deletion's listing feeds the map")

		f.clock.Step(10 * time.Minute)
		deployed := mpTestOtherWorker("deployed")
		deployed.HealthState = "normal"
		f.expectDeleteObservationWith(deployed)
		_, err = f.reconcile(r)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(r.transitional.snapshot("cluster-uid", f.clock.Now())).To(BeNil())
		reason, _ := f.deletingReason()
		g.Expect(reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingDrainingNodesReason), "a settled cluster lets the deletion drain")
	})
}

// envtestDeletablePool creates, in namespace, a managed Cluster named name with its IBMCloudManagedCluster, an
// IBMCloudManagedControlPlane whose IBM cluster exists, a MachinePool and the IBMCloudManagedMachinePool "workers" it
// owns.
func envtestDeletablePool(t *testing.T, namespace, name string) (*clusterv1.Cluster, *infrav1.IBMCloudManagedMachinePool) {
	t.Helper()
	g := NewWithT(t)
	cluster := createTestCluster(t, namespace, name, managedControlPlaneRef(name))
	infra := createTestInfra(t, namespace, name, cluster)
	infra.Status.VPC = infrav1.ResolvedResource{ID: testVPCID}
	infra.Status.Zones = []infrav1.ResolvedZone{
		{Name: "us-south-1", Subnet: infrav1.ResolvedResource{ID: "sn-1"}},
		{Name: "us-south-2", Subnet: infrav1.ResolvedResource{ID: "sn-2"}},
	}
	g.Expect(testEnv.Status().Update(ctx, infra)).To(Succeed())
	labels := map[string]string{clusterv1.ClusterNameLabel: name}
	cp := &controlplanev1.IBMCloudManagedControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels},
		Spec:       controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionKubernetes, Version: "1.36"},
	}
	g.Expect(testEnv.Create(ctx, cp)).To(Succeed())
	cp.Status = controlplanev1.IBMCloudManagedControlPlaneStatus{
		ClusterID:  mpTestClusterID,
		ClusterCRN: "crn:v1:bluemix:public:containers-kubernetes:us-south:a/" + mpTestAccount + ":" + mpTestClusterID + "::",
		State:      "normal",
	}
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())
	machinePool := &clusterv1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "workers", Labels: labels},
		Spec: clusterv1.MachinePoolSpec{ClusterName: name, Replicas: ptr.To[int32](4), Template: clusterv1.MachineTemplateSpec{
			Spec: clusterv1.MachineSpec{ClusterName: name, InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: infrav1.GroupVersion.Group, Kind: ibmCloudManagedMachinePoolKind, Name: "workers",
			}},
		}},
	}
	g.Expect(testEnv.Create(ctx, machinePool)).To(Succeed())
	pool := &infrav1.IBMCloudManagedMachinePool{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "workers", Labels: labels, OwnerReferences: []metav1.OwnerReference{{
			APIVersion: clusterv1.GroupVersion.String(), Kind: "MachinePool", Name: "workers", UID: machinePool.UID,
		}}},
		Spec: infrav1.IBMCloudManagedMachinePoolSpec{PoolName: "workers", Flavor: mpTestFlavor,
			Zones: []infrav1.WorkerPoolZone{{Name: "us-south-1"}, {Name: "us-south-2"}}},
	}
	g.Expect(testEnv.Create(ctx, pool)).To(Succeed())
	return cluster, pool
}

func TestIBMCloudManagedMachinePoolFinalizerEnvtest(t *testing.T) {
	t.Run("a_pool_no_MachinePool_owns_gets_no_finalizer_and_is_deleted", func(t *testing.T) {
		g := NewWithT(t)
		namespace := newTestNamespace(t, "pool-unowned")
		pool := &infrav1.IBMCloudManagedMachinePool{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "typo"},
			Spec: infrav1.IBMCloudManagedMachinePoolSpec{PoolName: "typo", Flavor: mpTestFlavor,
				Zones: []infrav1.WorkerPoolZone{{Name: "us-south-1"}}},
		}
		g.Expect(testEnv.Create(ctx, pool)).To(Succeed())
		r := &IBMCloudManagedMachinePoolReconciler{Client: uncachedClient(t), APIReader: testEnv.GetAPIReader(),
			Recorder: newMachinePoolFixture(t).recorder, Resolver: failIfCalledResolver{t: t}, ClientBuilder: failIfCalledBuilder{t: t},
			ClusterCache: noWorkloadCallsClusterCache{t: t}, Clock: clocktesting.NewFakeClock(time.Now())}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pool)})
		g.Expect(err).NotTo(HaveOccurred())
		stored := &infrav1.IBMCloudManagedMachinePool{}
		g.Expect(testEnv.GetAPIReader().Get(ctx, client.ObjectKeyFromObject(pool), stored)).To(Succeed())
		g.Expect(stored.Finalizers).To(BeEmpty())
		g.Expect(testEnv.Delete(ctx, stored)).To(Succeed())
		g.Eventually(func() bool {
			return apierrors.IsNotFound(testEnv.GetAPIReader().Get(ctx, client.ObjectKeyFromObject(pool), &infrav1.IBMCloudManagedMachinePool{}))
		}, 10*time.Second, 100*time.Millisecond).Should(BeTrue())
	})
	t.Run("an_owned_pool_gets_the_finalizer_and_a_Cluster_deletion_removes_it", func(t *testing.T) {
		g := NewWithT(t)
		namespace := newTestNamespace(t, "pool-owned")
		cluster, pool := envtestDeletablePool(t, namespace, "dev")
		r := &IBMCloudManagedMachinePoolReconciler{Client: uncachedClient(t), APIReader: testEnv.GetAPIReader(),
			Recorder: newMachinePoolFixture(t).recorder, Resolver: failIfCalledResolver{t: t}, ClientBuilder: failIfCalledBuilder{t: t},
			ClusterCache: noWorkloadCallsClusterCache{t: t}, Clock: clocktesting.NewFakeClock(time.Now())}
		key := client.ObjectKeyFromObject(pool)
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
		stored := &infrav1.IBMCloudManagedMachinePool{}
		g.Expect(testEnv.GetAPIReader().Get(ctx, key, stored)).To(Succeed())
		g.Expect(stored.Finalizers).To(ConsistOf(infrav1.IBMCloudManagedMachinePoolFinalizer), "the finalizer comes after the owner")

		// The Cluster is being deleted (a test finalizer holds it): the pool goes with no IBM and no workload call.
		cluster.Finalizers = []string{"test.cluster.x-k8s.io/hold"}
		g.Expect(testEnv.Update(ctx, cluster)).To(Succeed())
		g.Expect(testEnv.Delete(ctx, cluster)).To(Succeed())
		g.Expect(testEnv.Delete(ctx, stored)).To(Succeed())
		for i := 0; i < 3; i++ {
			// First the paused condition is recorded, then the deletion runs.
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Eventually(func() bool {
			return apierrors.IsNotFound(testEnv.GetAPIReader().Get(ctx, key, &infrav1.IBMCloudManagedMachinePool{}))
		}, 10*time.Second, 100*time.Millisecond).Should(BeTrue())
		latest := &clusterv1.Cluster{}
		g.Expect(testEnv.GetAPIReader().Get(ctx, client.ObjectKeyFromObject(cluster), latest)).To(Succeed())
		latest.Finalizers = nil
		g.Expect(client.IgnoreNotFound(testEnv.Update(ctx, latest))).To(Succeed())
	})
}

// TestIBMCloudManagedMachinePoolConnectEventEnvtest runs the pool controller behind a real manager and a real
// ClusterCache: a deletion that waits for the workload cluster is reconciled on the connect event, long before
// guardedPoll. Test isolation: the manager's cache, and so its watches and the ClusterCache, see only this test's
// namespace, so that objects other tests leave in the shared API server never reach this reconciler and its IBM mock;
// and the Cluster is paused when the test ends, after the manager stopped, so that a manager of a later test leaves
// the objects left behind alone.
func TestIBMCloudManagedMachinePoolConnectEventEnvtest(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "pool-connect")
	cluster, pool := envtestDeletablePool(t, namespace, "dev")
	// Registered before the manager starts, so it runs after the manager has stopped (cleanups run last in, first out).
	pauseAtCleanup(t, cluster, client.ObjectKeyFromObject(pool))
	mgr := newNamespacedTestManager(t, namespace)
	clusterCache, err := SetupClusterCache(ctx, mgr, ClusterCacheOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	shutdownClusterCacheOnCleanup(t, clusterCache)

	ibm := ksmock.NewMockKubernetesService(gomock.NewController(t))
	ibm.EXPECT().GetCluster(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil).AnyTimes()
	ibm.EXPECT().ListWorkerPools(gomock.Any(), mpTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{{
		ID: mpTestPoolID, Name: "workers", Flavor: mpTestFlavor, SizePerZone: 2,
	}}, nil).AnyTimes()
	ibm.EXPECT().ListWorkers(gomock.Any(), mpTestClusterID, testResourceGroupID).Return(mpTestWorkers(), nil).AnyTimes()
	ibm.EXPECT().RemoveWorkerPool(gomock.Any(), mpTestClusterID, testResourceGroupID, mpTestPoolID).Return(nil).AnyTimes()
	clock := clocktesting.NewFakeClock(time.Now())
	r := &IBMCloudManagedMachinePoolReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(),
		Recorder: mgr.GetEventRecorderFor("ibmcloudmanagedmachinepool-controller"), Resolver: &recordingResolver{},
		ClientBuilder: &stubClientBuilder{kubernetes: ibm}, ClusterCache: clusterCache, Clock: clock}
	g.Expect(r.SetupWithManager(ctx, mgr)).To(Succeed())
	startTestManager(t, mgr)

	key := client.ObjectKeyFromObject(pool)
	read := func() *infrav1.IBMCloudManagedMachinePool {
		stored := &infrav1.IBMCloudManagedMachinePool{}
		g.Expect(testEnv.GetAPIReader().Get(ctx, key, stored)).To(Succeed())
		return stored
	}
	g.Eventually(func() bool { return !read().Status.LastDisruptionTime.IsZero() }, 30*time.Second, 200*time.Millisecond).
		Should(BeTrue(), "the pool is observed")
	// The first observation started the settle delay; move the controller's clock past it.
	clock.Step(10 * time.Minute)

	g.Expect(testEnv.Delete(ctx, read())).To(Succeed())
	deletingReason := func() string {
		if c := conditions.Get(read(), infrav1.IBMCloudManagedMachinePoolDeletingCondition); c != nil && c.Status == metav1.ConditionTrue {
			return c.Reason
		}
		return ""
	}
	g.Eventually(deletingReason, 30*time.Second, 200*time.Millisecond).Should(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason))
	g.Consistently(deletingReason, 2*time.Second, 200*time.Millisecond).Should(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason),
		"nothing else re-triggers the pool")

	// The workload cluster connects: its kubeconfig Secret appears and the infrastructure is provisioned.
	g.Expect(testEnv.Create(ctx, kubeconfig.GenerateSecret(cluster, kubeconfig.FromEnvTestConfig(testEnv.Config, cluster)))).To(Succeed())
	cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
	g.Expect(testEnv.Status().Update(ctx, cluster)).To(Succeed())
	// guardedPoll is 2 minutes; a reconcile within 30 seconds can only come from the connect event.
	g.Eventually(deletingReason, 30*time.Second, 200*time.Millisecond).ShouldNot(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason))
	g.Expect(read().Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationDeletePool))
}
