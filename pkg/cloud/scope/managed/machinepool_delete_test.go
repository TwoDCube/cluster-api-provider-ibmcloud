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
	"errors"
	"net/http"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	clusterctlv1 "sigs.k8s.io/cluster-api/cmd/clusterctl/api/v1alpha3"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"

	. "github.com/onsi/gomega"
)

// The delete tests drive ReconcileDelete reconcile by reconcile against a fake management cluster (which keeps the
// disruption token), a fake workload cluster behind a fake ClusterCache and a gomock IBM Cloud Kubernetes Service.

// failIfCalledClusterCache is a ClusterCache for paths that must make no workload-cluster call.
type failIfCalledClusterCache struct {
	clustercache.ClusterCache
	t *testing.T
}

// GetClient implements clustercache.ClusterCache; it fails the test.
func (c failIfCalledClusterCache) GetClient(context.Context, client.ObjectKey) (client.Client, error) {
	c.t.Errorf("ClusterCache.GetClient called, but this path must make no workload-cluster call")
	return nil, clustercache.ErrClusterNotConnected
}

// deleteFixture is a pool fixture whose pool is being deleted, with a connected workload cluster.
type deleteFixture struct {
	*poolFixture
	calls    *workloadCalls
	workload client.Client
	// workers are this pool's four ready workers and two ready workers of another pool, which keep IBM's minimum.
	workers []kubernetesservice.Worker
	// clusterState is the IBM cluster state the gate tests answer.
	clusterState string
}

// newDeleteFixture returns the fixture of a deleting pool "workers" with four ready workers w0..w3, one Node and one pod
// each, and a pool "other" with two ready workers, whose Nodes the drain never touches.
//
// Parameters:
//   - t is the test.
//   - refusals are the evictions a PodDisruptionBudget refuses, by pod name.
func newDeleteFixture(t *testing.T, refusals map[string]error) *deleteFixture {
	t.Helper()
	f := &deleteFixture{poolFixture: newPoolFixture(t), calls: &workloadCalls{}}
	f.pool.Status.PoolID = poolTestPoolID
	f.pool.Finalizers = []string{infrav1.IBMCloudManagedMachinePoolFinalizer}
	f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-time.Minute)))
	f.workers = append(readyWorkers(4),
		kubernetesservice.Worker{ID: "o0", PoolID: "other-pool", Zone: "us-south-1", ActualState: WorkerStateDeployed, HealthState: "normal"},
		kubernetesservice.Worker{ID: "o1", PoolID: "other-pool", Zone: "us-south-2", ActualState: WorkerStateDeployed, HealthState: "normal"})
	objs := make([]client.Object, 0, 10)
	objs = append(objs, victimNode("10.0.1.1", "o0"), victimNode("10.0.1.2", "o1"))
	for i, id := range []string{"w0", "w1", "w2", "w3"} {
		name := "10.0.0." + string(rune('1'+i))
		objs = append(objs, victimNode(name, id), workloadPod("web-"+id, name))
	}
	f.workload = newWorkloadClient(t, f.calls, refusals, objs...)
	f.clusterCache = clustercache.NewFakeClusterCache(f.workload, client.ObjectKey{Namespace: poolTestNamespace, Name: poolTestCluster})
	return f
}

// expectIBM expects one GetCluster answering a normal cluster, one ListWorkerPools answering pools and one ListWorkers
// answering the fixture's workers.
func (f *deleteFixture) expectIBM(pools ...kubernetesservice.WorkerPool) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{ID: poolTestClusterID, State: "normal"}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(pools, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil)
}

// ourPool is the IBM pool of the fixture with state ("" steady, "deleting").
func ourPool(state string) kubernetesservice.WorkerPool {
	pool := ibmPool("workers", 2, "us-south-1", "us-south-2")
	pool.ActualState = state
	return pool
}

// heldLease is the disruption token Lease held by holder.
func heldLease(holder string) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: poolTestNamespace, Name: DisruptionTokenName(poolTestCluster)},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder)},
	}
}

// lease returns the disruption token Lease, or nil.
func (f *deleteFixture) lease() *coordinationv1.Lease {
	f.t.Helper()
	lease := &coordinationv1.Lease{}
	err := f.mgmt.Get(context.Background(), client.ObjectKey{Namespace: poolTestNamespace, Name: DisruptionTokenName(poolTestCluster)}, lease)
	if apierrors.IsNotFound(err) {
		return nil
	}
	NewWithT(f.t).Expect(err).NotTo(HaveOccurred())
	return lease
}

// deleting returns the Deleting condition of the pool.
func (f *deleteFixture) deleting() *metav1.Condition {
	return condition(f.pool, infrav1.IBMCloudManagedMachinePoolDeletingCondition)
}

// cordoned returns the names of the cordoned Nodes, sorted.
func (f *deleteFixture) cordoned() []string {
	var names []string
	for _, node := range readNodes(f.t, f.workload) {
		if node.Spec.Unschedulable {
			names = append(names, node.Name)
		}
	}
	return names
}

func TestMachinePoolScopeDeleteSkips(t *testing.T) {
	testCases := []struct {
		name   string
		modify func(f *deleteFixture)
	}{
		{name: "the_Cluster_is_being_deleted", modify: func(f *deleteFixture) {
			f.cluster.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow))
			f.cluster.Finalizers = []string{"cluster.cluster.x-k8s.io"}
		}},
		{name: "delete_for_move", modify: func(f *deleteFixture) {
			f.pool.Annotations = map[string]string{clusterctlv1.DeleteForMoveAnnotation: ""}
		}},
		{name: "the control plane is gone", modify: func(f *deleteFixture) { f.cp = nil }},
		{name: "the control plane is being deleted", modify: func(f *deleteFixture) {
			f.cp.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow))
			f.cp.Finalizers = []string{"test"}
		}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			f.clusterCache = failIfCalledClusterCache{t: t}
			tc.modify(f)
			// A run of 404 answers on record does not make a skip path look at the workload cluster (noteWorkloadAnswer
			// comes after the skip).
			metav1.SetMetaDataAnnotation(&f.pool.ObjectMeta, PoolIBMClusterNotFoundSinceAnnotation,
				bindingTime(poolTestNow.Add(-30*time.Second)))
			// gomock fails on any IBM call.
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(Done()))
			g.Expect(remove).To(BeTrue())
			g.Expect(f.resolver.holders).To(BeEmpty(), "the skip paths never resolve credentials")
			g.Expect(f.calls.all()).To(BeEmpty())
		})
	}
}

func TestMachinePoolScopeDeleteOwners(t *testing.T) {
	t.Run("another_live_claimant_keeps_the_IBM_pool", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.others = []client.Object{poolObject("workers-copy", "workers")}
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		g.Expect(f.events()).To(ConsistOf(ContainSubstring("Warning WorkerPoolNotRemoved IBM worker pool workers stays: IBMCloudManagedMachinePool workers-copy still claims it")))
	})
	t.Run("a claimant that is being deleted does not keep it", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		other := poolObject("workers-copy", "workers")
		other.Finalizers, other.DeletionTimestamp = []string{"test"}, ptr.To(metav1.NewTime(poolTestNow))
		f.others = []client.Object{other}
		f.scope()
		g.Expect(f.loadedScope(t).liveClaimants()).To(BeEmpty())
	})
	t.Run("the IBMCloudManagedCluster is gone while the IBM cluster exists", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.infra = nil
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalSteadyState, infrav1.IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason)))
		g.Expect(f.deleting().Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.resolver.holders).To(BeEmpty())
	})
	t.Run("no cluster ID with an endpoint waits for the control plane", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.cp.Status.ClusterID = ""
		f.cp.Spec.ControlPlaneEndpoint.Host = "c100.us-south.containers.cloud.ibm.com"
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalClusterProvisioning, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForControlPlaneReason)))
	})
	t.Run("no IBM cluster was ever created", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.cp.Status.ClusterID = ""
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})
}

// leftDrain records a scale-down of w0 and w1 in phase that this pool started before another object claimed its IBM pool:
// the Nodes of w0 and w1 carry this pool's cordon and drain-owner marker, and the pool holds the disruption token. A
// zero sentAt records no IBM call.
//
// Parameters:
//   - phase is the phase of the scale-down.
//   - sentAt is when the scale-down's IBM call went out; zero for none.
func (f *deleteFixture) leftDrain(phase infrav1.WorkerDisruptionPhase, sentAt time.Time) {
	f.t.Helper()
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationScaleDown, Phase: phase,
		WorkerIDs: []string{"w0", "w1"}, DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
		IBMRequestTime: metav1.NewTime(sentAt)}
	helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0", "w1"})
	for i := range nodes {
		NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[i], drain.CordonOptions{Owner: DrainOwner(f.pool),
			ExcludeFromLoadBalancers: true})).To(Succeed())
	}
	f.calls.all()
}

// TestMachinePoolScopeDeleteRevertsItsDrainForAClaimant deletes a pool that has a scale-down in flight while another
// object claims the same IBM pool: the IBM pool stays with that object, so nothing would carry the scale-down on once
// the finalizer is gone. Its cordons, load-balancer exclusions and drain-owner markers would otherwise stay on the Nodes
// for good, and the marker would hold every worker removal of the Cluster. No IBM call and no credential resolution are
// made (gomock fails on any IBM call).
func TestMachinePoolScopeDeleteRevertsItsDrainForAClaimant(t *testing.T) {
	newFixture := func(t *testing.T) *deleteFixture {
		t.Helper()
		f := newDeleteFixture(t, nil)
		f.others = []client.Object{poolObject("workers-copy", "workers")}
		return f
	}
	reverted := func(g Gomega, f *deleteFixture) {
		g.Expect(f.cordoned()).To(BeEmpty())
		for _, node := range readNodes(f.t, f.workload) {
			g.Expect(node.Annotations).NotTo(HaveKey(infrav1.NodeAnnotationPrefix+drain.MarkerDrainOwner), node.Name)
			g.Expect(node.Labels).NotTo(HaveKey(corev1.LabelNodeExcludeBalancers), node.Name)
		}
		g.Expect(f.lease()).To(BeNil(), "the token is released")
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.resolver.holders).To(BeEmpty())
	}
	t.Run("a_drain_before_the_IBM_call_is_reverted_at_once", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.leftDrain(infrav1.WorkerDisruptionPhaseDraining, time.Time{})
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		reverted(g, f)
		g.Expect(f.events()).To(ConsistOf("Warning WorkerPoolNotRemoved IBM worker pool workers stays: IBMCloudManagedMachinePool " +
			"workers-copy still claims it; CAPIBM reverted its cordon of 2 Nodes of this pool's unfinished removal"))
	})
	t.Run("a_call_IBM_may_still_carry_out_is_waited_out", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		sent := poolTestNow.Add(-5 * time.Minute)
		f.leftDrain(infrav1.WorkerDisruptionPhaseWaitingForRemoval, sent)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition,
			infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason)))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), "IBM may still remove these workers")
		g.Expect(f.lease()).NotTo(BeNil())
		g.Expect(f.deleting().Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.deleting().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason),
			"Deleting's own reason, not the scale-down's Resizing")
		g.Expect(f.deleting().Message).To(Equal("IBM worker pool workers stays, and the ScaleDown removal of this pool asked IBM " +
			"at 2026-11-16T11:55:00Z to remove workers; their 2 Nodes stay cordoned until IBM has removed them, then CAPIBM " +
			"removes the finalizer"))
		g.Expect(f.events()).To(BeEmpty())

		// IBM retries an accepted call until it is done, so time alone never reverts the cordons; it is reported.
		f.clock.SetTime(sent.Add(WorkerStuckAfter + time.Minute))
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition,
			infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason)))
		g.Expect(remove).To(BeFalse())
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		g.Expect(f.deleting().Message).To(HaveSuffix("; WorkerOperationStuck: IBM has shown no end of it for more than 60 " +
			"minutes. IBM retries an accepted call until it is done; if IBM never took it, remove the annotation " +
			infrav1.NodeAnnotationPrefix + "drain-owner from those Nodes to let CAPIBM revert its cordons and load-balancer " +
			"exclusions and remove the finalizer"))

		// The way out the message names: a human removes the drain-owner annotation, CAPIBM reverts the rest of its drain
		// (the cordon, the exclude-from-external-load-balancers label and its other markers), and the deletion goes on.
		for _, name := range []string{"10.0.0.1", "10.0.0.2"} {
			node := &corev1.Node{}
			g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: name}, node)).To(Succeed())
			delete(node.Annotations, infrav1.NodeAnnotationPrefix+"drain-owner")
			g.Expect(f.workload.Update(context.Background(), node)).To(Succeed())
		}
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		reverted(g, f)
		for _, node := range readNodes(f.t, f.workload) {
			for _, marker := range []string{drain.MarkerCordoned, drain.MarkerExcludedFromLB, drain.MarkerDrainStartTime} {
				g.Expect(node.Annotations).NotTo(HaveKey(infrav1.NodeAnnotationPrefix+marker), node.Name)
			}
		}
		g.Expect(f.events()).To(ConsistOf(HaveSuffix("CAPIBM reverted its cordon of 2 Nodes of this pool's unfinished removal")))
	})
	t.Run("a_replace_IBM_may_still_carry_out_is_waited_out_with_the_same_reason", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.leftDrain(infrav1.WorkerDisruptionPhaseWaitingForRemoval, poolTestNow.Add(-5*time.Minute))
		f.pool.Status.Disruption.Operation = infrav1.WorkerDisruptionOperationReplace
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition,
			infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason)))
		g.Expect(f.deleting().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason),
			"Deleting's own reason, not the replace's ReplacingWorker")
		g.Expect(f.deleting().Message).To(HavePrefix("IBM worker pool workers stays, and the Replace removal of this pool asked IBM"))
	})
	t.Run("the_wait_ends_once_IBM_removed_the_workers_and_their_Nodes", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.leftDrain(infrav1.WorkerDisruptionPhaseWaitingForRemoval, poolTestNow.Add(-5*time.Minute))
		for _, name := range []string{"10.0.0.1", "10.0.0.2"} {
			g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
		}
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		reverted(g, f)
		g.Expect(f.events()).To(ConsistOf("Warning WorkerPoolNotRemoved IBM worker pool workers stays: IBMCloudManagedMachinePool " +
			"workers-copy still claims it"))
	})
	t.Run("without_the_workload_cluster_a_recorded_removal_waits", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.leftDrain(infrav1.WorkerDisruptionPhaseDraining, time.Time{})
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.deleting().Message).To(Equal("IBM worker pool workers stays, and the ScaleDown removal of this pool is " +
			"unfinished; CAPIBM reverts its cordons once the workload cluster is connected, and then removes the finalizer"))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("without_the_workload_cluster_and_both_exclusions_the_finalizer_goes", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.leftDrain(infrav1.WorkerDisruptionPhaseDraining, time.Time{})
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: "", clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: ""}
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("without_the_workload_cluster_and_no_recorded_removal_the_finalizer_goes", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})
	t.Run("a_Node_another_pool_cordoned_is_left_alone", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
		nodes := VictimNodes(readNodes(t, f.workload), poolTestAccount, poolTestClusterID, []string{"o0"})
		g.Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: poolTestNamespace + "/other"})).To(Succeed())
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.1.1"}))
	})
}

// erroringClusterCache is a ClusterCache whose GetClient fails with err, an error other than ErrClusterNotConnected.
type erroringClusterCache struct {
	clustercache.ClusterCache
	err error
}

// GetClient implements clustercache.ClusterCache; it returns the configured error.
func (c erroringClusterCache) GetClient(context.Context, client.ObjectKey) (client.Client, error) {
	return nil, c.err
}

// probedClusterCache is a ClusterCache without a connection to the workload cluster whose health checking state is
// health, as Cluster API reports it after the connection attempts of this controller process; the zero state is a cache
// that has not tried yet (right after a restart).
type probedClusterCache struct {
	clustercache.ClusterCache
	health clustercache.HealthCheckingState
}

// newProbedClusterCache returns a probedClusterCache with health.
func newProbedClusterCache(health clustercache.HealthCheckingState) *probedClusterCache {
	return &probedClusterCache{ClusterCache: clustercache.NewFakeEmptyClusterCache(), health: health}
}

// GetHealthCheckingState implements clustercache.ClusterCache; it returns the configured state.
func (c *probedClusterCache) GetHealthCheckingState(context.Context, client.ObjectKey) clustercache.HealthCheckingState {
	return c.health
}

// failedTries is the health checking state of a ClusterCache whose tries to connect have failed, the latest at at, and
// that never connected in this controller process.
func failedTries(at time.Time) clustercache.HealthCheckingState {
	return clustercache.HealthCheckingState{LastProbeTime: at, ConsecutiveFailures: 3}
}

// checkedBefore sets the pool's Deleting condition as the 404 check of the reconcile before leaves it: True with
// reason, so that a start of a series of 404 checks a test puts on record continues that series
// (notFoundSeriesInterrupted).
//
// Parameters:
//   - f is the fixture.
//   - reason is the reason the earlier 404 check reported (WaitingForWorkloadCluster or IBMClusterNotVisible).
func checkedBefore(f *deleteFixture, reason string) {
	conditions.Set(f.pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDeletingCondition,
		Status: metav1.ConditionTrue, Reason: reason, Message: "the 404 check of the reconcile before"})
}

// unpausedAt sets the pool's Paused condition as Cluster API's EnsurePausedCondition leaves it after an unpause at at:
// False, with at as its lastTransitionTime. The scope never runs while the pool is paused, so this is all a pause
// leaves for it to see.
//
// Parameters:
//   - f is the fixture.
//   - at is the time of the unpause.
func unpausedAt(f *deleteFixture, at time.Time) {
	unpaused := metav1.Condition{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse,
		Reason: clusterv1.NotPausedReason, LastTransitionTime: metav1.NewTime(at)}
	// conditions.Set keeps the lastTransitionTime of a condition whose status does not change, so an existing Paused
	// condition is overwritten in place.
	for i := range f.pool.Status.Conditions {
		if f.pool.Status.Conditions[i].Type == clusterv1.PausedCondition {
			f.pool.Status.Conditions[i] = unpaused
			return
		}
	}
	conditions.Set(f.pool, unpaused)
}

// TestPoolNotFoundAnnotations pins the keys of the pool deletion's record of a run of 404 answers: they persist on
// IBMCloudManagedMachinePools across controller versions, and the book names them.
func TestPoolNotFoundAnnotations(t *testing.T) {
	g := NewWithT(t)
	g.Expect(PoolIBMClusterNotFoundSinceAnnotation).To(Equal(
		"ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/ibm-cluster-not-found-since"))
	g.Expect(PoolIBMClusterNotFoundAnsweredAnnotation).To(Equal(
		"ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/ibm-cluster-not-found-workload-answered-at"))
}

// TestDecidePoolClusterNotFound pins every combination: only a connection shows the cluster alive, a deletion that saw
// it answering in the run keeps its finalizer without one, and any other keeps it until the run is older than the grace
// period and this controller's ClusterCache has tried and failed to connect since the run began.
func TestDecidePoolClusterNotFound(t *testing.T) {
	testCases := []struct {
		in   PoolClusterNotFoundInput
		want PoolClusterNotFoundVerdict
	}{
		{in: PoolClusterNotFoundInput{Connected: true, SeenAnswering: true, WithinGrace: true, ConnectFailed: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, SeenAnswering: true, WithinGrace: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, SeenAnswering: true, ConnectFailed: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, SeenAnswering: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, WithinGrace: true, ConnectFailed: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, WithinGrace: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true, ConnectFailed: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{Connected: true}, want: PoolClusterAlive},
		{in: PoolClusterNotFoundInput{SeenAnswering: true, WithinGrace: true, ConnectFailed: true}, want: PoolClusterNotChecked},
		{in: PoolClusterNotFoundInput{SeenAnswering: true, WithinGrace: true}, want: PoolClusterNotChecked},
		{in: PoolClusterNotFoundInput{SeenAnswering: true, ConnectFailed: true}, want: PoolClusterNotChecked},
		{in: PoolClusterNotFoundInput{SeenAnswering: true}, want: PoolClusterNotChecked},
		{in: PoolClusterNotFoundInput{WithinGrace: true, ConnectFailed: true}, want: PoolClusterRecheck},
		{in: PoolClusterNotFoundInput{WithinGrace: true}, want: PoolClusterRecheck},
		// After the grace period, a controller that has not tried to connect since the run began (a restart, or a
		// controller that was stopped for the whole grace period) still waits for a try of its own.
		{in: PoolClusterNotFoundInput{}, want: PoolClusterRecheck},
		{in: PoolClusterNotFoundInput{ConnectFailed: true}, want: PoolClusterGone},
	}
	for _, tc := range testCases {
		NewWithT(t).Expect(DecidePoolClusterNotFound(tc.in)).To(Equal(tc.want), "%+v", tc.in)
	}
}

// useClusterCache gives the fixture's scope cache instead of the connected one, also after the first scope was built.
//
// Parameters:
//   - f is the fixture.
//   - cache is the ClusterCache.
func useClusterCache(f *deleteFixture, cache clustercache.ClusterCache) {
	f.clusterCache = cache
	if f.params != nil {
		f.params.ClusterCache = cache
	}
}

// expectGetClusterNotFound expects one GetCluster that IBM answers with 404 and code.
//
// Parameters:
//   - f is the fixture.
//   - code is IBM's error code.
func expectGetClusterNotFound(f *deleteFixture, code string) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).
		Return(nil, apiError(kubernetesservice.OpGetCluster, http.StatusNotFound, code))
}

// poolTestOtherGroup is a resource group of the account other than the IBMCloudManagedCluster's (testResourceGroupID).
const poolTestOtherGroup = "ffffffffffffffffffffffffffffffff"

// otherListedCluster is another cluster of the account in IBM's account-wide listing, never the pool's.
var otherListedCluster = kubernetesservice.ListedCluster{ID: "c0othercluster000009", Name: "other",
	ResourceGroupID: testResourceGroupID, State: "normal"}

// listedCluster is the pool's IBM cluster as IBM's account-wide listing shows it.
//
// Parameters:
//   - group is the resource group IBM lists it in.
//   - state is IBM's cluster state.
func listedCluster(group, state string) kubernetesservice.ListedCluster {
	return kubernetesservice.ListedCluster{ID: poolTestClusterID, Name: poolTestCluster, ResourceGroupID: group, State: state}
}

// expectListed expects one account-wide cluster listing (keepWhileListedAlive) that answers clusters.
//
// Parameters:
//   - f is the fixture.
//   - clusters are the clusters IBM lists.
func expectListed(f *deleteFixture, clusters ...kubernetesservice.ListedCluster) {
	f.ibm.EXPECT().ListClusters(gomock.Any()).Return(clusters, nil)
}

// expectNotListed expects one account-wide cluster listing that does not show the pool's IBM cluster: the last step
// before a pool deletion counts the pool as gone with its cluster (keepWhileListedAlive). f is the fixture.
func expectNotListed(f *deleteFixture) {
	expectListed(f, otherListedCluster)
}

// poolNotVisibleMessage is the Deleting message of a pool deletion kept in IBMClusterNotVisible; middle is the part
// between the resource group and "removes IBM worker pool".
//
// Parameters:
//   - f is the fixture.
//   - code is IBM's error code.
//   - middle is the verdict's own text.
func poolNotVisibleMessage(f *deleteFixture, code, middle string) string {
	return "IBM Cloud answered HTTP 404, code " + code + " for IBM cluster " + poolTestClusterID + " in resource group " +
		testResourceGroupID + middle + " removes IBM worker pool workers once IBM finds the cluster again. Check that the " +
		"cluster is in that resource group (spec.resourceGroup.id of IBMCloudManagedCluster " + f.infra.Name + ", which " +
		"Cluster.spec.infrastructureRef names) and the account and IAM scope of the credentials; if the IBM cluster is " +
		"gone, or to leave the IBM pool alone, remove the finalizer " + infrav1.IBMCloudManagedMachinePoolFinalizer + " by hand"
}

// poolNotCheckedMiddle is the verdict's own text of IBMClusterNotVisible for a workload cluster seen answering in the run
// and not connected now.
const poolNotCheckedMiddle = "; the workload cluster answered with its kubeconfig after IBM's first 404 of this deletion " +
	"and is not connected now, which does not tell a cluster that is gone from a connection that is not back yet, so CAPIBM " +
	"keeps the finalizer and"

// TestMachinePoolScopeDeleteEnds covers the ends of a pool deletion that need no IBM pool call. A 404 to GetCluster
// (G0004, or A0006, which IBM may also answer for a cluster outside the resource group the request names) never ends it
// on its own, because IBM's codes do not tell a cluster that is gone from one IBM does not find in that resource group,
// and every request names it, Confirmed by the IKS API team (2026-11-28). The workload cluster decides
// (DecidePoolClusterNotFound): connected, the finalizer stays; not connected, the finalizer stays for a deletion that saw
// the cluster answering in the run of 404 answers, and otherwise until DeleteLookupGracePeriod after the first 404 of
// the series of 404 checks has passed and this controller's ClusterCache has failed to connect since.
func TestMachinePoolScopeDeleteEnds(t *testing.T) {
	// disconnect gives the scope a ClusterCache without a connection to the workload cluster that has not tried to
	// connect yet, as after a controller restart.
	disconnect := func(f *deleteFixture) { useClusterCache(f, clustercache.NewFakeEmptyClusterCache()) }
	now := bindingTime(poolTestNow)
	for _, code := range []string{"G0004", "A0006"} {
		t.Run("a 404 "+code+" while the workload cluster answers keeps the finalizer, records the run and calls IBM no more", func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			// The fixture's ClusterCache is connected: the API server accepted the Cluster's kubeconfig.
			expectGetClusterNotFound(f, code)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, MachinePoolIBMClusterNotVisibleReason)))
			g.Expect(remove).To(BeFalse(), "a cluster the workload cluster shows alive is never counted as gone")
			g.Expect(f.deleting().Reason).To(Equal(MachinePoolIBMClusterNotVisibleReason))
			g.Expect(f.deleting().Message).To(Equal(poolNotVisibleMessage(f, code, ", but the workload cluster still answers "+
				"with its kubeconfig, so the cluster is not gone; CAPIBM keeps the finalizer and")))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, now))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, now))
			g.Expect(f.cordoned()).To(BeEmpty(), "nothing is drained for a pool whose cluster IBM does not find")
		})
		t.Run("a 404 "+code+" while the workload cluster is not connected waits for it within the grace period", func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil) // deleted a minute ago
			disconnect(f)
			expectGetClusterNotFound(f, code)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			waiting := string(ReasonWaitingForWorkloadCluster)
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
			g.Expect(remove).To(BeFalse(), "a cache without a connection after a restart says nothing about the cluster")
			g.Expect(f.deleting().Reason).To(Equal(waiting))
			g.Expect(f.deleting().Message).To(Equal("IBM Cloud answered HTTP 404, code " + code + " for IBM cluster " +
				poolTestClusterID + " in resource group " + testResourceGroupID + " since 2026-11-16T12:00:00Z, and the workload " +
				"cluster is not connected, so CAPIBM cannot yet tell a cluster that is gone from one IBM does not find in that " +
				"resource group; it checks again every minute until 2026-11-16T12:30:00Z; then, once a connection attempt to the " +
				"workload cluster has failed since 2026-11-16T12:00:00Z, it counts IBM worker pool workers as gone with its cluster unless " +
				"IBM's account-wide cluster listing shows the cluster alive"))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, now))
			g.Expect(f.pool.Annotations).NotTo(HaveKey(PoolIBMClusterNotFoundAnsweredAnnotation))
		})
		t.Run("the IBM cluster is gone: 404 "+code+", the grace period over since the first 404, a failed connection since, "+
			"and IBM's listing without it", func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-time.Hour)))
			f.pool.Annotations = map[string]string{
				PoolIBMClusterNotFoundSinceAnnotation: bindingTime(poolTestNow.Add(-DeleteLookupGracePeriod))}
			checkedBefore(f, string(ReasonWaitingForWorkloadCluster))
			useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(-30*time.Second))))
			expectGetClusterNotFound(f, code)
			expectNotListed(f)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(Done()))
			g.Expect(remove).To(BeTrue())
		})
	}
	// A deletion held because the workload cluster answered loses its connection: after a controller restart the
	// ClusterCache has none until it connects again, and a network failure of about a minute disconnects it. The pool
	// was seen alive, so the finalizer stays, also after the grace period and after failed connection attempts, until the
	// cache connects again or a human removes it.
	t.Run("a pool seen alive keeps its finalizer after a restart or a disconnect, also after the grace period", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).
			Return(nil, apiError(kubernetesservice.OpGetCluster, http.StatusNotFound, "A0006")).Times(3)
		notVisible := MachinePoolIBMClusterNotVisibleReason
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))

		disconnect(f)
		notChecked := poolNotVisibleMessage(f, "A0006", poolNotCheckedMiddle)
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse(), "a pool seen alive a reconcile ago never loses its finalizer because the cache is not connected")
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
		g.Expect(f.deleting().Reason).To(Equal(notVisible))
		g.Expect(f.deleting().Message).To(Equal(notChecked))

		f.clock.SetTime(poolTestNow.Add(2 * DeleteLookupGracePeriod))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(2*DeleteLookupGracePeriod-time.Minute))))
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse(), "neither time nor failed connection attempts count a cluster seen alive as gone")
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
		g.Expect(f.deleting().Message).To(Equal(notChecked))
	})

	t.Run("a ClusterCache error other than not connected is transient", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.clusterCache = erroringClusterCache{err: errors.New("cache stopped")}
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).
			Return(nil, apiError(kubernetesservice.OpGetCluster, http.StatusNotFound, "A0006"))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(outcome.Err).To(MatchError(ContainSubstring("cache stopped")))
		g.Expect(remove).To(BeFalse())
	})
	t.Run("an empty answer is transient", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(nil, nil)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(remove).To(BeFalse())
	})
	t.Run("IBM deletes the cluster", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "deleting"}, nil)
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeTrue())
	})
	t.Run("the pool is gone and the token is released", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.others = []client.Object{heldLease(DisruptionTokenHolder(f.pool))}
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
			Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval, WorkerIDs: []string{"w0"}}
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(nil, nil)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	t.Run("a deleted pool is gone", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{ourPool(WorkerStateDeleted)}, nil)
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeTrue())
	})
	t.Run("a_pool_of_another_flavor_is_left_alone", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		foreign := ourPool("")
		foreign.Flavor = "cx2.2x4"
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{foreign}, nil)
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeTrue())
		g.Expect(f.events()).To(ConsistOf(ContainSubstring("Warning WorkerPoolNotRemoved IBM worker pool workers stays: it has flavor cx2.2x4")))
		g.Expect(f.calls.all()).To(Equal([]string{"list nodes"}), "only this pool's own drain markers are looked for")
	})
	t.Run("a_pool_of_another_flavor_is_left_alone_after_this_pool's_drain_is_reverted", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.leftDrain(infrav1.WorkerDisruptionPhaseDraining, time.Time{})
		foreign := ourPool("")
		foreign.Flavor = "cx2.2x4"
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{foreign}, nil)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.events()).To(ConsistOf(HaveSuffix("so it is not this object's pool; CAPIBM reverted its cordon of 2 Nodes of this " +
			"pool's unfinished removal")))
	})
	t.Run("a failed listing is classified", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(nil, apiError(kubernetesservice.OpListWorkerPools, http.StatusForbidden, ""))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.deleting().Reason).To(Equal(MachinePoolIBMAPIErrorReason))
		g.Expect(f.deleting().Status).To(Equal(metav1.ConditionTrue))
	})
}

// TestMachinePoolScopeDeleteKeepsTheNotFoundRun covers the record of a run of 404 answers on the pool
// (PoolIBMClusterNotFoundSinceAnnotation, PoolIBMClusterNotFoundAnsweredAnnotation): no other report of the deletion
// replaces it, the grace period runs from the first 404 of the series of 404 checks and not from the deletionTimestamp,
// a controller whose ClusterCache has not tried to connect since the series began waits for a try of its own, and a
// value this deletion did not write cannot shorten the wait (TestMachinePoolScopeDeleteNotFoundSeries covers the
// reconciles between two 404 checks). In every kept case no RemoveWorkerPool is sent (gomock fails on one) and nothing
// is cordoned.
func TestMachinePoolScopeDeleteKeepsTheNotFoundRun(t *testing.T) {
	waiting := string(ReasonWaitingForWorkloadCluster)
	notVisible := MachinePoolIBMClusterNotVisibleReason
	// seenThenReplaced runs the first two reconciles of the interleaving cases: a 404 while the workload cluster answers,
	// then, 30 minutes later, a reconcile whose report replaces IBMClusterNotVisible.
	seenThenReplaced := func(t *testing.T, replace func(f *deleteFixture), replacedBy string) *deleteFixture {
		t.Helper()
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))

		f.clock.SetTime(poolTestNow.Add(30 * time.Minute))
		replace(f)
		_, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(f.deleting().Reason).To(Equal(replacedBy), "the report in between replaces the Deleting reason")
		g.Expect(f.pool.Annotations).To(HaveKey(PoolIBMClusterNotFoundAnsweredAnnotation), "but not the record of the run")
		return f
	}
	// stillKept runs the third reconcile of the interleaving cases: 35 minutes after the first 404, past the grace period,
	// the cache is not connected and its latest try since the run began failed. The workload cluster answered in the
	// run, so the finalizer stays.
	stillKept := func(t *testing.T, f *deleteFixture) {
		t.Helper()
		g := NewWithT(t)
		f.clock.SetTime(poolTestNow.Add(35 * time.Minute))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(34*time.Minute))))
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse(), "a cluster seen answering in the run is never counted as gone")
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
		g.Expect(f.deleting().Message).To(Equal(poolNotVisibleMessage(f, "A0006", poolNotCheckedMiddle)))
		g.Expect(f.cordoned()).To(BeEmpty())
	}
	for _, tc := range []struct {
		name   string
		status int
	}{
		{name: "401", status: http.StatusUnauthorized},
		{name: "403", status: http.StatusForbidden},
		{name: "400", status: http.StatusBadRequest},
	} {
		t.Run("a GetCluster "+tc.name+" between two 404s does not erase that the workload cluster answered", func(t *testing.T) {
			f := seenThenReplaced(t, func(f *deleteFixture) {
				f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).
					Return(nil, apiError(kubernetesservice.OpGetCluster, tc.status, ""))
			}, MachinePoolIBMAPIErrorReason)
			stillKept(t, f)
		})
	}
	t.Run("a credentials problem between two 404s does not erase that the workload cluster answered", func(t *testing.T) {
		f := seenThenReplaced(t, func(f *deleteFixture) {
			f.resolver.err = errors.New("the API key Secret is gone")
		}, MachinePoolIBMAPIErrorReason)
		f.resolver.err = nil
		stillKept(t, f)
	})
	t.Run("a missing IBMCloudManagedCluster between two 404s does not erase that the workload cluster answered", func(t *testing.T) {
		var infra *infrav1.IBMCloudManagedCluster
		f := seenThenReplaced(t, func(f *deleteFixture) {
			infra = &infrav1.IBMCloudManagedCluster{}
			NewWithT(t).Expect(f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.infra), infra)).To(Succeed())
			NewWithT(t).Expect(f.mgmt.Delete(context.Background(), infra.DeepCopy())).To(Succeed())
		}, infrav1.IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason)
		infra.ResourceVersion = ""
		NewWithT(t).Expect(f.mgmt.Create(context.Background(), infra)).To(Succeed())
		stillKept(t, f)
	})

	t.Run("a first 404 long after the deletion began right after a restart waits the whole grace period from that 404", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		// A drain that a PodDisruptionBudget blocked for an hour, then a manager restart with credentials that cannot
		// see the cluster: the first 404 meets a ClusterCache that has not tried to connect yet.
		f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-time.Hour)))
		useClusterCache(f, clustercache.NewFakeEmptyClusterCache())
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse(), "an hour-old deletion does not count a cluster as gone on its first 404")
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(poolTestNow)))
		g.Expect(f.deleting().Message).To(ContainSubstring("it checks again every minute until 2026-11-16T12:30:00Z"))

		// The cache tries and fails, but the run is younger than the grace period.
		f.clock.SetTime(poolTestNow.Add(DeleteLookupGracePeriod - time.Second))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(DeleteLookupGracePeriod-2*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))

		// The grace period from the first 404 is over, the latest try failed and IBM does not list the cluster: the cluster
		// counts as gone.
		f.clock.SetTime(poolTestNow.Add(DeleteLookupGracePeriod))
		expectGetClusterNotFound(f, "A0006")
		expectNotListed(f)
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})

	t.Run("after the grace period a controller that has not tried to connect since the first 404 waits for its own try", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		// The first 404 was 40 minutes ago, and the controller was stopped for most of that time.
		f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-45 * time.Minute)))
		since := poolTestNow.Add(-40 * time.Minute)
		f.pool.Annotations = map[string]string{PoolIBMClusterNotFoundSinceAnnotation: bindingTime(since)}
		checkedBefore(f, waiting)
		notTried := "IBM Cloud answered HTTP 404, code A0006 for IBM cluster " + poolTestClusterID + " in resource group " +
			testResourceGroupID + " since 2026-11-16T11:20:00Z, and the workload cluster is not connected, but this controller " +
			"has not tried to connect to it since then (as after a restart), so CAPIBM cannot yet tell a cluster that is gone " +
			"from one IBM does not find in that resource group; it checks again every minute and counts IBM worker pool workers " +
			"as gone with its cluster once a connection attempt has failed, unless IBM's account-wide cluster listing shows the cluster " +
			"alive"
		for _, health := range []clustercache.HealthCheckingState{
			{},                                      // right after a restart: no try yet
			failedTries(since.Add(-time.Second)),    // a failed try older than the run
			{LastProbeTime: since.Add(time.Minute)}, // a try since the run without a failure on record
		} {
			useClusterCache(f, newProbedClusterCache(health))
			expectGetClusterNotFound(f, "A0006")
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse(), "health %+v", health)
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
			g.Expect(f.deleting().Message).To(Equal(notTried))
		}

		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(-20*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		expectNotListed(f)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})

	t.Run("a cache that connected between two checks counts as the workload cluster answering", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-time.Hour)))
		f.pool.Annotations = map[string]string{
			PoolIBMClusterNotFoundSinceAnnotation: bindingTime(poolTestNow.Add(-DeleteLookupGracePeriod - time.Minute))}
		// The 404 check of the reconcile before found the workload cluster not connected.
		checkedBefore(f, waiting)
		// Connected 5 minutes ago, after the run began, and disconnected again after failed probes.
		useClusterCache(f, newProbedClusterCache(clustercache.HealthCheckingState{LastProbeTime: poolTestNow.Add(-time.Minute),
			LastProbeSuccessTime: poolTestNow.Add(-5 * time.Minute), ConsecutiveFailures: 5}))
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
		g.Expect(f.deleting().Message).To(Equal(poolNotVisibleMessage(f, "A0006", poolNotCheckedMiddle)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(poolTestNow)))
	})

	for _, tc := range []struct {
		name, value string
	}{
		{name: "a value that does not parse", value: "yesterday"},
		{name: "a time in the future", value: bindingTime(poolTestNow.Add(time.Hour))},
		{name: "a time before the deletion began", value: bindingTime(poolTestNow.Add(-2 * time.Hour))},
	} {
		t.Run(tc.name+" is replaced by the time of the check, so it cannot shorten the wait", func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil) // deleted a minute ago
			f.pool.Annotations = map[string]string{PoolIBMClusterNotFoundSinceAnnotation: tc.value}
			useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(-time.Second))))
			expectGetClusterNotFound(f, "A0006")
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(poolTestNow)))
		})
	}

	t.Run("IBM finding the cluster again ends the run", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.pool.Annotations = map[string]string{
			PoolIBMClusterNotFoundSinceAnnotation:    bindingTime(poolTestNow.Add(-10 * time.Second)),
			PoolIBMClusterNotFoundAnsweredAnnotation: bindingTime(poolTestNow.Add(-10 * time.Second)),
			"example.com/other":                      "kept",
		}
		f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).
			Return(nil, apiError(kubernetesservice.OpListWorkerPools, http.StatusForbidden, ""))
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(f.pool.Annotations).To(Equal(map[string]string{"example.com/other": "kept"}))
	})
}

// seriesInterruption is one reconcile of a pool deletion that ends before the 404 check, while a run of 404 answers is
// on record (TestMachinePoolScopeDeleteNotFoundSeries).
type seriesInterruption struct {
	// name says what ends the reconcile.
	name string
	// arrange prepares one such reconcile; the func it returns undoes what it changed.
	arrange func(t *testing.T, f *deleteFixture) (undo func())
	// reported is the Deleting reason the reconcile reports, or "" for a transient failure, which reports nothing.
	reported string
}

// seriesInterruptions are every way a reconcile of a pool deletion ends before the 404 check while IBM answers 404.
func seriesInterruptions() []seriesInterruption {
	getClusterAnswers := func(status int) func(*testing.T, *deleteFixture) func() {
		return func(_ *testing.T, f *deleteFixture) func() {
			f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).
				Return(nil, apiError(kubernetesservice.OpGetCluster, status, ""))
			return func() {}
		}
	}
	return []seriesInterruption{
		{name: "a GetCluster 401", arrange: getClusterAnswers(http.StatusUnauthorized), reported: MachinePoolIBMAPIErrorReason},
		{name: "a GetCluster 403", arrange: getClusterAnswers(http.StatusForbidden), reported: MachinePoolIBMAPIErrorReason},
		{name: "a GetCluster 400", arrange: getClusterAnswers(http.StatusBadRequest), reported: MachinePoolIBMAPIErrorReason},
		{name: "a credentials problem", arrange: func(_ *testing.T, f *deleteFixture) func() {
			f.resolver.err = errors.New("the API key Secret is gone")
			return func() { f.resolver.err = nil }
		}, reported: MachinePoolIBMAPIErrorReason},
		{name: "a missing IBMCloudManagedCluster", arrange: func(t *testing.T, f *deleteFixture) func() {
			t.Helper()
			g := NewWithT(t)
			infra := &infrav1.IBMCloudManagedCluster{}
			g.Expect(f.mgmt.Get(context.Background(), client.ObjectKeyFromObject(f.infra), infra)).To(Succeed())
			g.Expect(f.mgmt.Delete(context.Background(), infra.DeepCopy())).To(Succeed())
			return func() {
				infra.ResourceVersion = ""
				g.Expect(f.mgmt.Create(context.Background(), infra)).To(Succeed())
			}
		}, reported: infrav1.IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason},
		{name: "a transient GetCluster 500", arrange: getClusterAnswers(http.StatusInternalServerError)},
	}
}

// TestMachinePoolScopeDeleteNotFoundSeries covers the reconciles of a pool deletion between two 404 checks of a run of
// 404 answers. Every reconcile records an answer of the workload cluster since the series began (noteWorkloadAnswer),
// whatever it then reports, because Cluster API keeps the ClusterCache's observations only in memory and a controller
// restart after the report would lose them. A 404 check that follows a report of another reason starts the grace period
// again (notFoundSeriesInterrupted), so that DeleteLookupGracePeriod is never made of time in which the deletion
// reported something else; a transient failure reports nothing and does not, because the ClusterCache keeps trying
// meanwhile. Every case ends with a controller restart and one failed connection attempt, the evidence that otherwise
// counts a cluster as gone. In every kept case no RemoveWorkerPool is sent (gomock fails on one) and nothing is
// cordoned.
func TestMachinePoolScopeDeleteNotFoundSeries(t *testing.T) {
	waiting := string(ReasonWaitingForWorkloadCluster)
	at := func(minutes time.Duration) time.Time { return poolTestNow.Add(minutes * time.Minute) }
	connected := func(f *deleteFixture) clustercache.ClusterCache {
		return clustercache.NewFakeClusterCache(f.workload, client.ObjectKey{Namespace: poolTestNamespace, Name: poolTestCluster})
	}
	// firstCheck runs the first 404 check of the run at 12:00, with a ClusterCache that has not connected yet.
	firstCheck := func(t *testing.T, f *deleteFixture) {
		t.Helper()
		g := NewWithT(t)
		useClusterCache(f, clustercache.NewFakeEmptyClusterCache())
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(0))))
	}
	// interrupted runs the reconcile of tc at the minute with cache and checks what it reported.
	interrupted := func(t *testing.T, f *deleteFixture, tc seriesInterruption, minute time.Duration, cache clustercache.ClusterCache) {
		t.Helper()
		g := NewWithT(t)
		f.clock.SetTime(at(minute))
		useClusterCache(f, cache)
		undo := tc.arrange(t, f)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		undo()
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome.Kind).NotTo(Equal(OutcomeDone))
		want := tc.reported
		if want == "" {
			want = waiting // a transient failure leaves the reason of the 404 check before
		}
		g.Expect(f.deleting().Reason).To(Equal(want))
		g.Expect(f.cordoned()).To(BeEmpty())
	}
	// restartedCheck runs a 404 check at the minute right after a controller restart, whose ClusterCache has tried to
	// connect once since and failed.
	restartedCheck := func(f *deleteFixture, minute time.Duration) (Outcome, bool) {
		f.clock.SetTime(at(minute))
		useClusterCache(f, newProbedClusterCache(clustercache.HealthCheckingState{
			LastProbeTime: at(minute).Add(-5 * time.Second), ConsecutiveFailures: 1}))
		expectGetClusterNotFound(f, "A0006")
		return f.scope().ReconcileDelete(context.Background())
	}

	for _, tc := range seriesInterruptions() {
		t.Run("an answer of the workload cluster during "+tc.name+" is kept after a restart", func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			firstCheck(t, f)
			// The ClusterCache connects while the deletion reports something else: the answer is recorded at once.
			interrupted(t, f, tc, 1, connected(f))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(at(1))))
			interrupted(t, f, tc, 31, connected(f))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(at(1))),
				"the first answer is kept, so later reconciles do not rewrite the pool")

			// A manager restart (for example to fix the API key) an hour after the first 404, and one failed try.
			outcome, remove := restartedCheck(f, 60)
			g.Expect(remove).To(BeFalse(), "a workload cluster that answered in the run is never counted as gone")
			g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, MachinePoolIBMClusterNotVisibleReason)))
			g.Expect(f.deleting().Message).To(Equal(poolNotVisibleMessage(f, "A0006", poolNotCheckedMiddle)))
			g.Expect(f.cordoned()).To(BeEmpty())
		})

		effect := "starts the grace period again"
		if tc.reported == "" {
			effect = "keeps the series"
		}
		t.Run("without an answer, "+tc.name+" between two 404 checks "+effect, func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			firstCheck(t, f)
			interrupted(t, f, tc, 1, clustercache.NewFakeEmptyClusterCache())
			interrupted(t, f, tc, 31, clustercache.NewFakeEmptyClusterCache())
			g.Expect(f.pool.Annotations).NotTo(HaveKey(PoolIBMClusterNotFoundAnsweredAnnotation))

			if tc.reported == "" {
				// The last step before the cluster counts as gone: IBM's account-wide listing does not show it.
				expectNotListed(f)
			}
			outcome, remove := restartedCheck(f, 45)
			if tc.reported == "" {
				// The ClusterCache kept trying through the transient failure and saw no answer: the series went on, and
				// the cluster counts as gone.
				g.Expect(outcome).To(Equal(Done()))
				g.Expect(remove).To(BeTrue())
				return
			}
			g.Expect(remove).To(BeFalse(), "the 30 minutes after the first 404 were not 30 minutes of 404 checks")
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(45))))
			g.Expect(f.deleting().Message).To(ContainSubstring(" since 2026-11-16T12:45:00Z, and the workload cluster is not connected"))
			g.Expect(f.deleting().Message).To(ContainSubstring("it checks again every minute until 2026-11-16T13:15:00Z"))
			g.Expect(f.cordoned()).To(BeEmpty())

			// 30 minutes of 404 checks later, after another failed try, the cluster counts as gone.
			expectNotListed(f)
			outcome, remove = restartedCheck(f, 75)
			g.Expect(outcome).To(Equal(Done()))
			g.Expect(remove).To(BeTrue())
		})
	}

	// A pause: a paused pool returns from Reconcile before its scope exists, so no scope code runs from the pause to the
	// unpause, and the Deleting condition keeps the reason of the 404 check before it. The unpause is what the scope sees:
	// the Paused condition changed after the start of the series (unpausedAt).
	t.Run("without an answer, a pause between two 404 checks starts the grace period again", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		firstCheck(t, f)
		unpausedAt(f, at(35)) // paused from +1, unpaused at +35, and the controller restarted during the pause

		outcome, remove := restartedCheck(f, 35)
		g.Expect(remove).To(BeFalse(), "35 minutes of which 34 were a pause are not 30 minutes of 404 checks")
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(35))))
		g.Expect(f.deleting().Message).To(ContainSubstring("it checks again every minute until 2026-11-16T13:05:00Z"))

		// The next check keeps the new series, and 30 minutes of 404 checks after the unpause the cluster counts as gone.
		outcome, remove = restartedCheck(f, 50)
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(35))))
		expectNotListed(f)
		outcome, remove = restartedCheck(f, 65)
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})

	t.Run("an answer of the workload cluster during a pause is kept", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		firstCheck(t, f)
		unpausedAt(f, at(35))

		// This process's ClusterCache answered at +20, during the pause, and has failed since: the first reconcile after
		// the unpause records the answer against the start before the pause (noteWorkloadAnswer), then starts a new series.
		f.clock.SetTime(at(35))
		useClusterCache(f, newProbedClusterCache(clustercache.HealthCheckingState{LastProbeTime: at(35).Add(-5 * time.Second),
			LastProbeSuccessTime: at(20), ConsecutiveFailures: 1}))
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, MachinePoolIBMClusterNotVisibleReason)))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(at(35))))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(35))))
		g.Expect(f.cordoned()).To(BeEmpty())
	})

	// A Paused time after the scope clock's now (a leader whose clock ran ahead of this one, or an edited status) is not
	// counted until the clock passes it (pausedAfter). Counted at once, it lay after every new start, so every 404 check
	// wrote a new start, each write triggered the next reconcile, and the deletion of a pool whose cluster is gone never
	// finished.
	t.Run("without an answer, a Paused time ahead of the clock writes nothing and the grace period still ends", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		firstCheck(t, f)
		unpausedAt(f, at(6*60))

		for minute := time.Duration(1); minute < 30; minute++ {
			outcome, remove := restartedCheck(f, minute)
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, waiting)))
			g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(0))),
				"the check at minute %d keeps the start", minute)
		}
		expectNotListed(f)
		outcome, remove := restartedCheck(f, 30)
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue(), "30 minutes of 404 checks, a failed try and no listed cluster: the cluster counts as gone")
		g.Expect(f.cordoned()).To(BeEmpty())
	})

	t.Run("a Paused time ahead of the clock starts the series again once, when the clock passes it", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		firstCheck(t, f)
		unpausedAt(f, at(20).Add(10*time.Second)) // an unpause stamped by a clock 10 seconds ahead of this one

		s := f.scope()
		writes := 0
		for minute := time.Duration(1); minute <= 60; minute++ {
			before := f.pool.Annotations[PoolIBMClusterNotFoundSinceAnnotation]
			s.poolNotFoundSince(at(minute), false)
			if f.pool.Annotations[PoolIBMClusterNotFoundSinceAnnotation] != before {
				writes++
			}
		}
		g.Expect(writes).To(Equal(1), "writes of the start in 60 checks")
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation, bindingTime(at(21))),
			"the first check after the clock passed the unpause starts the series again")
	})

	t.Run("a series is kept by the reasons of the 404 check and broken by every other report", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			deleting  *metav1.Condition
			interrupt bool
		}{
			{name: "no Deleting condition (a status that did not reach the API server)", interrupt: true},
			{name: "Deleting False", deleting: &metav1.Condition{Status: metav1.ConditionFalse, Reason: waiting}, interrupt: true},
			{name: "WaitingForWorkloadCluster", deleting: &metav1.Condition{Status: metav1.ConditionTrue, Reason: waiting}},
			{name: "IBMClusterNotVisible", deleting: &metav1.Condition{Status: metav1.ConditionTrue,
				Reason: MachinePoolIBMClusterNotVisibleReason}},
			{name: "IBMAPIError", deleting: &metav1.Condition{Status: metav1.ConditionTrue, Reason: MachinePoolIBMAPIErrorReason},
				interrupt: true},
			{name: "WaitingForInfrastructure", deleting: &metav1.Condition{Status: metav1.ConditionTrue,
				Reason: infrav1.IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason}, interrupt: true},
		} {
			f := newDeleteFixture(t, nil)
			if tc.deleting != nil {
				tc.deleting.Type = infrav1.IBMCloudManagedMachinePoolDeletingCondition
				tc.deleting.Message = "the reconcile before"
				conditions.Set(f.pool, *tc.deleting)
			}
			NewWithT(t).Expect(f.scope().notFoundSeriesInterrupted()).To(Equal(tc.interrupt), tc.name)
		}
	})

	t.Run("noteWorkloadAnswer records only an answer since a series on record", func(t *testing.T) {
		// After the fixture's deletionTimestamp (a minute ago), so that this deletion can have written it.
		start := poolTestNow.Add(-30 * time.Second)
		since := bindingTime(start)
		for _, tc := range []struct {
			name   string
			since  string
			cache  func(f *deleteFixture) clustercache.ClusterCache
			answer bool
		}{
			{name: "connected", since: since, cache: connected, answer: true},
			{name: "a successful probe since the start", since: since, answer: true, cache: func(*deleteFixture) clustercache.ClusterCache {
				return newProbedClusterCache(clustercache.HealthCheckingState{LastProbeTime: poolTestNow,
					LastProbeSuccessTime: start, ConsecutiveFailures: 1})
			}},
			{name: "a successful probe before the start", since: since, cache: func(*deleteFixture) clustercache.ClusterCache {
				return newProbedClusterCache(clustercache.HealthCheckingState{LastProbeTime: poolTestNow,
					LastProbeSuccessTime: start.Add(-time.Second), ConsecutiveFailures: 1})
			}},
			{name: "no try yet", since: since, cache: func(*deleteFixture) clustercache.ClusterCache {
				return clustercache.NewFakeEmptyClusterCache()
			}},
			{name: "a ClusterCache error other than not connected", since: since, cache: func(*deleteFixture) clustercache.ClusterCache {
				return erroringClusterCache{err: errors.New("cache stopped")}
			}},
			{name: "no series on record", cache: func(*deleteFixture) clustercache.ClusterCache {
				return failIfCalledClusterCache{t: t}
			}},
			{name: "a start this deletion cannot have written", since: bindingTime(poolTestNow.Add(time.Hour)),
				cache: func(*deleteFixture) clustercache.ClusterCache { return failIfCalledClusterCache{t: t} }},
		} {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			if tc.since != "" {
				f.pool.Annotations = map[string]string{PoolIBMClusterNotFoundSinceAnnotation: tc.since}
			}
			useClusterCache(f, tc.cache(f))
			f.scope().noteWorkloadAnswer(context.Background())
			if tc.answer {
				g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundAnsweredAnnotation, bindingTime(poolTestNow)), tc.name)
			} else {
				g.Expect(f.pool.Annotations).NotTo(HaveKey(PoolIBMClusterNotFoundAnsweredAnnotation), tc.name)
			}
			g.Expect(f.pool.Annotations[PoolIBMClusterNotFoundSinceAnnotation]).To(Equal(tc.since), "%s: the start is the 404 check's", tc.name)
		}
	})
}

// TestDecidePoolClusterListing pins how a pool deletion reads IBM's account-wide cluster listing: a listed state ends the
// deletion exactly when a GetCluster answer with that state would (ClusterStateGoneOutOfBand), and every other listed
// state, an unknown or empty one included, is alive, in the lookup's resource group (or none) or in another one.
func TestDecidePoolClusterListing(t *testing.T) {
	testCases := []struct {
		name   string
		listed []kubernetesservice.ListedCluster
		want   PoolClusterListing
		entry  kubernetesservice.ListedCluster
	}{
		{name: "an empty listing", want: PoolClusterNotListedAlive},
		{name: "only other clusters", listed: []kubernetesservice.ListedCluster{otherListedCluster}, want: PoolClusterNotListedAlive},
		{name: "normal in another resource group", want: PoolClusterListedInAnotherGroup,
			listed: []kubernetesservice.ListedCluster{otherListedCluster, listedCluster(poolTestOtherGroup, "normal")},
			entry:  listedCluster(poolTestOtherGroup, "normal")},
		{name: "warning in another resource group", listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "warning")},
			want: PoolClusterListedInAnotherGroup, entry: listedCluster(poolTestOtherGroup, "warning")},
		{name: "deploying in another resource group", listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "deploying")},
			want: PoolClusterListedInAnotherGroup, entry: listedCluster(poolTestOtherGroup, "deploying")},
		{name: "a state IBM does not document", listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "hibernating")},
			want: PoolClusterListedInAnotherGroup, entry: listedCluster(poolTestOtherGroup, "hibernating")},
		{name: "no state", listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "")},
			want: PoolClusterListedInAnotherGroup, entry: listedCluster(poolTestOtherGroup, "")},
		{name: "normal in the lookup's resource group", listed: []kubernetesservice.ListedCluster{listedCluster(testResourceGroupID, "normal")},
			want: PoolClusterListedInTheGroup, entry: listedCluster(testResourceGroupID, "normal")},
		{name: "normal without a resource group", listed: []kubernetesservice.ListedCluster{listedCluster("", "normal")},
			want: PoolClusterListedInTheGroup, entry: listedCluster("", "normal")},
		{name: "listed twice: the first entry decides", want: PoolClusterListedInAnotherGroup,
			listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "normal"), listedCluster(poolTestOtherGroup, "deleted")},
			entry:  listedCluster(poolTestOtherGroup, "normal")},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, entry := DecidePoolClusterListing(tc.listed, poolTestClusterID, testResourceGroupID)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(entry).To(Equal(tc.entry))
		})
	}
	// Every state ClassifyClusterState counts as ClusterStateGoneOutOfBand, in either resource group.
	for _, state := range []string{"deleting", "deleted", "aborted", "delete_failed"} {
		for _, group := range []string{poolTestOtherGroup, testResourceGroupID} {
			t.Run(state+" in resource group "+group, func(t *testing.T) {
				g := NewWithT(t)
				got, entry := DecidePoolClusterListing([]kubernetesservice.ListedCluster{listedCluster(group, state)},
					poolTestClusterID, testResourceGroupID)
				g.Expect(got).To(Equal(PoolClusterNotListedAlive))
				g.Expect(entry).To(Equal(listedCluster(group, state)))
			})
		}
	}
}

// TestMachinePoolScopeDeleteListsTheAccountBeforeGone covers the last step before a pool deletion counts the pool as
// gone with its cluster (keepWhileListedAlive): the workload cluster has not answered since IBM's first 404, the series
// of 404 checks is 30 minutes old and this controller's latest connection attempt failed, which a live cluster also
// shows when Cluster.spec.infrastructureRef names an IBMCloudManagedCluster of another resource group (so IBM answers
// the lookup with 404) and the management cluster cannot reach the workload cluster. IBM's account-wide listing, which
// names no cluster and carries no resource group, must not show the cluster alive. In every kept case no
// ListWorkerPools or RemoveWorkerPool is sent (gomock fails on one) and nothing is cordoned.
func TestMachinePoolScopeDeleteListsTheAccountBeforeGone(t *testing.T) {
	notVisible := MachinePoolIBMClusterNotVisibleReason
	since := poolTestNow.Add(-DeleteLookupGracePeriod)
	// lastCheck returns a fixture whose next reconcile is a 404 check with the workload cluster's evidence complete.
	lastCheck := func(t *testing.T) *deleteFixture {
		t.Helper()
		f := newDeleteFixture(t, nil)
		f.pool.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow.Add(-time.Hour)))
		f.pool.Annotations = map[string]string{PoolIBMClusterNotFoundSinceAnnotation: bindingTime(since)}
		checkedBefore(f, string(ReasonWaitingForWorkloadCluster))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(-30*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		return f
	}
	// kept checks what every reconcile that keeps the finalizer for a listed cluster leaves: the series and no answer.
	kept := func(g Gomega, f *deleteFixture) {
		g.Expect(f.pool.Annotations).To(Equal(map[string]string{PoolIBMClusterNotFoundSinceAnnotation: bindingTime(since)}),
			"the listing writes no record: the series goes on, and the next check lists again")
		// Before cordoned, which reads the Nodes through the same recording client.
		g.Expect(f.calls.all()).To(BeEmpty(), "no workload-cluster call")
		g.Expect(f.cordoned()).To(BeEmpty())
	}
	elsewhere := func(f *deleteFixture, state string) string {
		return "IBM Cloud answered HTTP 404, code A0006 for IBM cluster " + poolTestClusterID + " in resource group " +
			testResourceGroupID + ", spec.resourceGroup.id of IBMCloudManagedCluster " + f.infra.Name + ", which " +
			"Cluster.spec.infrastructureRef names, but lists the cluster in resource group " + poolTestOtherGroup + " (state " +
			state + "), so neither the cluster nor IBM worker pool workers is gone; CAPIBM never counts a pool as gone with a " +
			"cluster that IBM lists alive, keeps the finalizer " + infrav1.IBMCloudManagedMachinePoolFinalizer + " and removes " +
			"nothing. If that reference was pointed at another IBMCloudManagedCluster, point it back at the one with " +
			"spec.resourceGroup.id " + poolTestOtherGroup + ", and CAPIBM removes the IBM pool; or delete the cluster in IBM " +
			"Cloud, and CAPIBM removes the finalizer once IBM no longer lists it alive; or remove the finalizer by hand, which " +
			"leaves the IBM pool alone"
	}

	for _, state := range []string{"normal", "warning", "critical", "updating"} {
		t.Run("a cluster IBM lists "+state+" in another resource group keeps the finalizer", func(t *testing.T) {
			g := NewWithT(t)
			f := lastCheck(t)
			expectListed(f, otherListedCluster, listedCluster(poolTestOtherGroup, state))
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse(), "the IBM pool and its billed workers would keep running unmanaged")
			g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
			g.Expect(f.deleting().Status).To(Equal(metav1.ConditionTrue))
			g.Expect(f.deleting().Reason).To(Equal(notVisible))
			g.Expect(f.deleting().Message).To(Equal(elsewhere(f, state)))
			kept(g, f)
		})
	}

	t.Run("the next check lists again, and the finalizer goes once IBM lists the cluster as deleting", func(t *testing.T) {
		g := NewWithT(t)
		f := lastCheck(t)
		expectListed(f, listedCluster(poolTestOtherGroup, "normal"))
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())

		// 15 minutes later: IBMClusterNotVisible continues the series, so the evidence is still complete, and the
		// listing decides again.
		f.clock.SetTime(poolTestNow.Add(15 * time.Minute))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(15*time.Minute-20*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		expectListed(f, listedCluster(poolTestOtherGroup, "normal"))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)))
		kept(g, f)

		// Someone deletes the cluster in IBM Cloud: IBM lists it as deleting, and the pool goes with it.
		f.clock.SetTime(poolTestNow.Add(30 * time.Minute))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(30*time.Minute-20*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		expectListed(f, listedCluster(poolTestOtherGroup, "deleting"))
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})

	for _, where := range []struct{ name, group string }{
		{name: "in the lookup's resource group", group: testResourceGroupID},
		{name: "without a resource group"},
	} {
		group := where.group
		t.Run("a cluster IBM lists alive "+where.name+" keeps the finalizer and checks every minute", func(t *testing.T) {
			g := NewWithT(t)
			f := lastCheck(t)
			expectListed(f, listedCluster(group, "normal"))
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse(), "IBM's two answers disagree")
			g.Expect(outcome).To(Equal(NotDone(IntervalDelete, notVisible)))
			g.Expect(f.deleting().Reason).To(Equal(notVisible))
			g.Expect(f.deleting().Message).To(Equal("IBM Cloud answered HTTP 404, code A0006 for IBM cluster " + poolTestClusterID +
				" in resource group " + testResourceGroupID + ", but its listing of the account still shows the cluster " +
				"(resource group \"" + group + "\", state normal); CAPIBM counts IBM worker pool workers as gone with its cluster " +
				"only once IBM no longer lists the cluster alive, so it keeps the finalizer " +
				infrav1.IBMCloudManagedMachinePoolFinalizer + ", removes nothing and checks again every minute"))
			kept(g, f)
		})
	}

	for _, tc := range []struct {
		name   string
		listed []kubernetesservice.ListedCluster
	}{
		{name: "IBM lists no cluster"},
		{name: "IBM lists only other clusters", listed: []kubernetesservice.ListedCluster{otherListedCluster}},
		{name: "IBM lists the cluster deleted in another resource group",
			listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "deleted")}},
		{name: "IBM lists the cluster aborted in the lookup's resource group",
			listed: []kubernetesservice.ListedCluster{listedCluster(testResourceGroupID, "aborted")}},
		// As when GetCluster reports delete_failed (observeClusterForDelete): the pool goes with a cluster IBM could not
		// delete.
		{name: "IBM lists the cluster delete_failed in another resource group",
			listed: []kubernetesservice.ListedCluster{listedCluster(poolTestOtherGroup, "delete_failed")}},
	} {
		t.Run(tc.name+": the pool goes with its cluster", func(t *testing.T) {
			g := NewWithT(t)
			f := lastCheck(t)
			expectListed(f, tc.listed...)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(Done()))
			g.Expect(remove).To(BeTrue())
			g.Expect(f.cordoned()).To(BeEmpty())
		})
	}

	action := "listing the IBM clusters of the account to check whether IBM cluster " + poolTestClusterID + " is gone"
	for _, tc := range []struct {
		name        string
		err         error
		want        Outcome
		message     string
		invalidated bool
	}{
		{name: "a 401", err: apiError(kubernetesservice.OpListClusters, http.StatusUnauthorized, ""),
			want: NotDone(IntervalSteadyState, MachinePoolIBMAPIErrorReason), invalidated: true,
			message: "IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while " + action +
				"; CAPIBM rebuilds its authenticator and retries; check that the API key of the CAPIBM controller identity is " +
				"valid and not deleted"},
		{name: "a 403", err: apiError(kubernetesservice.OpListClusters, http.StatusForbidden, "E3e8a"),
			want: Terminal(MachinePoolIBMAPIErrorReason, "IBM Cloud refused the CAPIBM controller identity (HTTP 403, code E3e8a) "+
				"while "+action+"; grant it the Administrator platform role and the Manager service role on Kubernetes Service "+
				"(the IAM roles of the managed Kubernetes book)"),
			message: "IBM Cloud refused the CAPIBM controller identity (HTTP 403, code E3e8a) while " + action + "; grant it " +
				"the Administrator platform role and the Manager service role on Kubernetes Service (the IAM roles of the " +
				"managed Kubernetes book)"},
		{name: "a 400", err: apiError(kubernetesservice.OpListClusters, http.StatusBadRequest, "E0001"),
			want: NotDone(IntervalSteadyState, MachinePoolIBMAPIErrorReason),
			message: "IBM Cloud answered HTTP 400, code E0001 while " + action + "; the listing names no cluster or pool, so " +
				"CAPIBM keeps the finalizer " + infrav1.IBMCloudManagedMachinePoolFinalizer + " and lists again; the controller " +
				"log has IBM's description"},
		{name: "a 404", err: apiError(kubernetesservice.OpListClusters, http.StatusNotFound, ""),
			want: NotDone(IntervalSteadyState, MachinePoolIBMAPIErrorReason),
			message: "IBM Cloud answered HTTP 404 while " + action + "; the listing names no cluster or pool, so CAPIBM keeps " +
				"the finalizer " + infrav1.IBMCloudManagedMachinePoolFinalizer + " and lists again; the controller log has " +
				"IBM's description"},
		{name: "a 429", err: apiError(kubernetesservice.OpListClusters, http.StatusTooManyRequests, ""),
			want: RateLimited(kubernetesservice.MinRateLimitBackoff)},
	} {
		t.Run(tc.name+" to the listing keeps the finalizer", func(t *testing.T) {
			g := NewWithT(t)
			f := lastCheck(t)
			f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, tc.err)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(tc.want))
			if tc.message == "" {
				g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)), "a 429 reports nothing")
			} else {
				g.Expect(f.deleting().Reason).To(Equal(MachinePoolIBMAPIErrorReason))
				g.Expect(f.deleting().Message).To(Equal(tc.message))
			}
			if tc.invalidated {
				g.Expect(f.builder.invalidated).To(ConsistOf(credentials.ControllerKey()))
			} else {
				g.Expect(f.builder.invalidated).To(BeEmpty())
			}
			g.Expect(f.cordoned()).To(BeEmpty())
		})
	}

	t.Run("a transient failure of the listing keeps the finalizer and the series", func(t *testing.T) {
		g := NewWithT(t)
		f := lastCheck(t)
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, apiError(kubernetesservice.OpListClusters, http.StatusServiceUnavailable, ""))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(outcome.Err).To(MatchError(ContainSubstring(action)))
		g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)), "a transient failure reports nothing")
		kept(g, f)

		// The retry lists again with the series unchanged, and IBM does not list the cluster: the pool goes.
		expectGetClusterNotFound(f, "A0006")
		expectNotListed(f)
		outcome, remove = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(remove).To(BeTrue())
	})

	t.Run("a refused listing ends the series, so the next 404 check waits the grace period again", func(t *testing.T) {
		g := NewWithT(t)
		f := lastCheck(t)
		f.ibm.EXPECT().ListClusters(gomock.Any()).Return(nil, apiError(kubernetesservice.OpListClusters, http.StatusForbidden, ""))
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())

		f.clock.SetTime(poolTestNow.Add(15 * time.Minute))
		useClusterCache(f, newProbedClusterCache(failedTries(poolTestNow.Add(15*time.Minute-20*time.Second))))
		expectGetClusterNotFound(f, "A0006")
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDelete, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Annotations).To(HaveKeyWithValue(PoolIBMClusterNotFoundSinceAnnotation,
			bindingTime(poolTestNow.Add(15*time.Minute))))
	})

	// A live cluster that the request's resource group hides: Cluster.spec.infrastructureRef names an
	// IBMCloudManagedCluster of another resource group, IBM answers every lookup with 404 A0006, and the workload cluster
	// does not answer for 30 minutes (every try of the ClusterCache fails). Without the listing, the finalizer would go at
	// minute 30 without removeWorkerPool.
	t.Run("a pool of a cluster IBM lists in another resource group keeps its finalizer through the grace period and after", func(t *testing.T) {
		g := NewWithT(t)
		at := func(minutes time.Duration) time.Time { return poolTestNow.Add(minutes * time.Minute) }
		f := newDeleteFixture(t, nil) // deleted a minute ago
		listings := 0
		f.ibm.EXPECT().ListClusters(gomock.Any()).DoAndReturn(func(context.Context) ([]kubernetesservice.ListedCluster, error) {
			listings++
			return []kubernetesservice.ListedCluster{otherListedCluster, listedCluster(poolTestOtherGroup, "normal")}, nil
		}).AnyTimes()
		for minute := time.Duration(0); minute <= 45; minute++ {
			f.clock.SetTime(at(minute))
			var cache clustercache.ClusterCache = newProbedClusterCache(failedTries(at(minute).Add(-5 * time.Second)))
			if minute == 0 {
				cache = clustercache.NewFakeEmptyClusterCache()
			}
			useClusterCache(f, cache)
			expectGetClusterNotFound(f, "A0006")
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse(), "minute %d", minute)
			if minute < 30 {
				g.Expect(outcome).To(Equal(NotDone(IntervalDelete, string(ReasonWaitingForWorkloadCluster))), "minute %d", minute)
				g.Expect(listings).To(BeZero(), "no listing before the workload cluster's evidence is complete (minute %d)", minute)
				continue
			}
			g.Expect(outcome).To(Equal(NotDone(IntervalTerminalRecheck, notVisible)), "minute %d", minute)
		}
		g.Expect(listings).To(Equal(16), "one listing per check from minute 30 on, none before")
		g.Expect(f.deleting().Message).To(Equal(elsewhere(f, "normal")))
		g.Expect(f.cordoned()).To(BeEmpty())
	})
}

func TestMachinePoolScopeDeleteDrainsThenRemoves(t *testing.T) {
	t.Run("the_pool_is_drained_then_removed", testScopeDeleteDrainsThenRemoves)
	t.Run("a_Node_registered_again_during_the_detach_wait_is_cordoned_before_the_call", testScopeDeleteCordonsANodeRegisteredAgain)
}

// testScopeDeleteCordonsANodeRegisteredAgain: the pool deletion of testScopeDeleteDrainsThenRemoves has drained its
// Nodes and waits for their volumes when w1's Node is registered again (its Node object deleted and created again,
// which drops CAPIBM's cordon, markers and load-balancer label), with no pod on it yet. The drain check of the next
// reconcile cordons it again before it reads it as drained, so RemoveWorkerPool goes out with every Node of the pool
// cordoned and out of the load balancers' pools: the scheduler cannot place a pod there between the check and the call.
func testScopeDeleteCordonsANodeRegisteredAgain(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	reconcile := func() Outcome {
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		return outcome
	}
	f.expectIBM(ourPool(""))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	registerNodeAgain(t, f.workload, "10.0.0.2", "w1")
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.3", "10.0.0.4"}))
	f.calls.all()
	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).DoAndReturn(
		func(context.Context, string, string, string) error {
			for _, name := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"} {
				g.Expect(cordonedFor(t, f.workload, name, f.pool)).To(BeTrue(), "Node %s is cordoned at the call", name)
			}
			return nil
		})
	g.Expect(reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.calls.count("evict")).To(BeZero(), "no pod to evict")
}

// testScopeDeleteDrainsThenRemoves follows one stand-alone pool deletion reconcile by reconcile.
func testScopeDeleteDrainsThenRemoves(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	reconcile := func() (Outcome, bool) { return f.scope().ReconcileDelete(context.Background()) }

	// 1. Gates pass, the token is taken, every Node of the pool is cordoned before the first eviction.
	f.expectIBM(ourPool(""))
	outcome, remove := reconcile()
	g.Expect(remove).To(BeFalse())
	g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	g.Expect(f.calls.all()).To(Equal([]string{"list nodes",
		"cordon 10.0.0.1", "cordon 10.0.0.2", "cordon 10.0.0.3", "cordon 10.0.0.4",
		"list pods 10.0.0.1", "evict apps/web-w0", "list pods 10.0.0.2", "evict apps/web-w1",
		"list pods 10.0.0.3", "evict apps/web-w2", "list pods 10.0.0.4", "evict apps/web-w3"}),
		"every Node cordoned before the first eviction; the other pool's Nodes untouched")
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{
		Operation: infrav1.WorkerDisruptionOperationDeletePool, Phase: infrav1.WorkerDisruptionPhaseDraining,
		WorkerIDs: []string{"w0", "w1", "w2", "w3"}, DrainStartTime: metav1.NewTime(poolTestNow),
	}))
	g.Expect(f.deleting().Reason).To(Equal(string(ReasonDrainingNodes)))
	draining := condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition)
	g.Expect(draining.Status).To(Equal(metav1.ConditionTrue))
	g.Expect(draining.Reason).To(Equal(string(ReasonDrainingNode)))
	g.Expect(draining.Message).To(ContainSubstring("Node 10.0.0.1: Drain not completed yet"))
	g.Expect(f.events()).To(ConsistOf(ContainSubstring("Normal DrainStarted cordoning 4 Nodes of pool workers")))

	// 2. The pods are gone: on to the volume detach wait.
	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	g.Expect(f.events()).To(ConsistOf(ContainSubstring("Normal DrainCompleted the 4 Nodes of pool workers are drained")))

	// 3. Volumes detached and the pre-call gate passes: status is persisted, then RemoveWorkerPool is sent once.
	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).DoAndReturn(func(context.Context, string, string, string) error {
		g.Expect(f.persisted).To(HaveLen(1), "status is persisted before the call")
		g.Expect(f.persisted[0].Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.persisted[0].IBMRequestTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
		return nil
	})
	outcome, remove = reconcile()
	g.Expect(remove).To(BeFalse())
	g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow.Add(40 * time.Second)))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Status).To(Equal(metav1.ConditionFalse))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}), "the Nodes stay cordoned")

	// 4. IBM removes the pool: wait, no second call.
	f.clock.Step(30 * time.Second)
	f.expectIBM(ourPool("deleting"))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))

	// 5. The pool is gone: the token is released and the finalizer may go.
	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "normal"}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(nil, nil)
	outcome, remove = reconcile()
	g.Expect(outcome).To(Equal(Done()))
	g.Expect(remove).To(BeTrue())
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.resolver.holders).To(HaveEach(BeAssignableToTypeOf(&infrav1.IBMCloudManagedCluster{})), "every holder is the InfraCluster")
}

func TestMachinePoolScopeDeleteGates(t *testing.T) {
	testCases := []struct {
		name       string
		modify     func(f *deleteFixture)
		wantReason DisruptionReason
	}{
		{name: "the workload cluster is not connected", wantReason: ReasonWaitingForWorkloadCluster,
			modify: func(f *deleteFixture) { f.clusterCache = clustercache.NewFakeEmptyClusterCache() }},
		{name: "IBM's minimum would be broken", wantReason: ReasonWaitingForClusterMinimum,
			modify: func(f *deleteFixture) { f.workers = f.workers[:4] }},
		{name: "the cluster state forbids the removal", wantReason: ReasonWaitingForClusterState,
			modify: func(f *deleteFixture) { f.clusterState = "unsupported" }},
		{name: "a worker of the cluster is changing", wantReason: ReasonWaitingForSettledCluster,
			modify: func(f *deleteFixture) { f.workers[5].ActualState = "provisioning" }},
		{name: "a_provision_pending_worker_of_another_pool_first_seen_less_than_WorkerStuckAfter_ago_blocks",
			wantReason: ReasonWaitingForSettledCluster, modify: func(f *deleteFixture) {
				f.workers = append(f.workers, otherPoolWorker("provision_pending"))
				f.transitionalSince = map[string]time.Time{"o2": poolTestNow.Add(-WorkerStuckAfter + time.Minute)}
			}},
		{name: "a_provision_pending_worker_the_controller_has_not_timed_blocks", wantReason: ReasonWaitingForSettledCluster,
			modify: func(f *deleteFixture) { f.workers = append(f.workers, otherPoolWorker("provision_pending")) }},
		{name: "another pool holds the token", wantReason: ReasonWaitingForDisruptionToken,
			modify: func(f *deleteFixture) {
				other := poolObject("other", "other")
				f.others = []client.Object{other, heldLease(DisruptionTokenHolder(other))}
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			f.clusterState = "normal"
			tc.modify(f)
			f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: f.clusterState}, nil)
			f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{ourPool("")}, nil)
			f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil)
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(tc.wantReason))))
			g.Expect(f.deleting().Reason).To(Equal(string(tc.wantReason)))
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}), "nothing is recorded before the first cordon")
			g.Expect(f.cordoned()).To(BeEmpty())
		})
	}
}

// TestMachinePoolScopeDeleteDrainOwnerMarkers checks the pool deletion's gate on other pools' drain-owner markers: a
// marker whose pool exists holds the deletion, as a drain half done before a clusterctl move must; the marker of a pool
// that no longer exists holds nothing, or one deleted mid-drain would hold every removal of the Cluster for good.
func TestMachinePoolScopeDeleteDrainOwnerMarkers(t *testing.T) {
	markOtherNode := func(f *deleteFixture, owner string) {
		f.t.Helper()
		helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
		nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"o0"})
		NewWithT(f.t).Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: owner})).To(Succeed())
		f.calls.all()
	}
	t.Run("the_marker_of_a_live_pool_defers", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.others = []client.Object{poolObject("other", "other")}
		markOtherNode(f, poolTestNamespace+"/other")
		f.expectIBM(ourPool(""))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForDisruptionToken))))
		g.Expect(f.deleting().Message).To(Equal("Nodes are still drained by IBMCloudManagedMachinePool capi-managed/other; " +
			"one pool of the Cluster removes workers at a time"))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.1.1"}))
	})
	t.Run("the_marker_of_a_pool_that_is_gone_holds_nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		markOtherNode(f, poolTestNamespace+"/gone")
		f.expectIBM(ourPool(""))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.1.1"}))
	})
	// A pool that claimed the same IBM pool went mid-drain without reverting its cordons (its finalizer removed by hand):
	// its marker on a Node of this pool holds nothing, and the deletion drains that Node as its own.
	t.Run("a_Node_of_this_pool_marked_by_a_pool_that_is_gone_is_drained_for_this_pool", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](3600)
		cordonForGonePool(t, f.workload, "10.0.0.1", poolTestNamespace+"/gone")
		f.expectIBM(ourPool(""))
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
		expectTakenOver(t, f.workload, "10.0.0.1", f.pool, poolTestNow)
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(BeTemporally("==", poolTestNow))
		g.Expect(f.deleting().Reason).To(Equal(string(ReasonDrainingNodes)))
	})
}

// expectIBMIn expects the IBM reads of one delete reconcile, like expectIBM, with the IBM cluster in state.
//
// Parameters:
//   - state is the IBM cluster state GetCluster answers.
//   - pools are the pools ListWorkerPools answers.
func (f *deleteFixture) expectIBMIn(state string, pools ...kubernetesservice.WorkerPool) {
	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{ID: poolTestClusterID, State: state}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(pools, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil)
}

// TestMachinePoolScopeDeletePreCallClusterState checks that the pool deletion's pre-call gate reads the IBM cluster
// state of the reconcile again: a cluster that turns scaled_down or unsupported during a long drain gets no
// RemoveWorkerPool, the drained Nodes stay cordoned, and the removal goes on once the state allows it again. gomock
// fails on any RemoveWorkerPool the test does not expect.
func TestMachinePoolScopeDeletePreCallClusterState(t *testing.T) {
	for _, state := range []string{"scaled_down", "unsupported"} {
		t.Run("no_RemoveWorkerPool_when_the_cluster_turned_"+state+"_during_the_drain", func(t *testing.T) {
			testDeletePreCallClusterState(t, state)
		})
	}
	// Worker operations are safe in unavailable (confirmed by the IKS API team).
	t.Run("unavailable_allows_the_removal_after_the_drain", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
			Phase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, WorkerIDs: []string{"w0", "w1", "w2", "w3"},
			DrainStartTime:        metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
			VolumeDetachStartTime: detachWaitBegan(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)}
		drainedAll(t, f)
		f.expectIBMIn("unavailable", ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	})
	t.Run("unavailable_allows_the_drain_to_start", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.expectIBMIn("unavailable", ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
		g.Expect(f.cordoned()).To(HaveLen(4))
	})
}

// testDeletePreCallClusterState follows a pool deletion whose IBM cluster turns state while its Nodes drain: the drain
// goes on (it makes no IBM call), the pre-call gate then holds without RemoveWorkerPool, and the removal resumes once
// the cluster is normal again.
//
// Parameters:
//   - t is the test.
//   - state is the IBM cluster state that forbids every pool change: scaled_down or unsupported.
func testDeletePreCallClusterState(t *testing.T, state string) {
	t.Helper()
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	reconcile := func() (Outcome, bool) { return f.scope().ReconcileDelete(context.Background()) }

	// 1. The cluster is normal: the gates pass and the drain starts.
	f.expectIBMIn("normal", ourPool(""))
	outcome, _ := reconcile()
	g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.cordoned()).To(HaveLen(4))

	// 2. The cluster turns state while the Nodes drain: the drain finishes, as it makes no IBM call.
	f.clock.Step(20 * time.Second)
	f.expectIBMIn(state, ourPool(""))
	outcome, _ = reconcile()
	g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	// 3. The drain is done, and the pre-call gate reads the state again: no RemoveWorkerPool, the Nodes stay cordoned.
	held := func(when string) {
		t.Helper()
		f.expectIBMIn(state, ourPool(""))
		outcome, remove := reconcile()
		g.Expect(remove).To(BeFalse())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))), when)
		g.Expect(f.deleting().Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.deleting().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDeletingWaitingForClusterStateReason))
		g.Expect(f.deleting().Message).To(Equal(clusterStateMessage(poolTestClusterID, state)+"; the drained Nodes stay cordoned"), when)
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM), when)
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.IsZero()).To(BeTrue(), "%s: no call was attempted", when)
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}), when)
		g.Expect(f.persisted).To(BeEmpty(), "%s: nothing is persisted for a call that is not sent", when)
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))), "%s: the token stays held", when)
	}
	f.clock.Step(20 * time.Second)
	held("right after the drain")
	f.clock.Step(2 * time.Minute)
	held("at the recheck")

	// 4. The cluster is normal again: the removal resumes with its one call.
	f.clock.Step(2 * time.Minute)
	f.expectIBMIn("normal", ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
	outcome, _ = reconcile()
	g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.persisted).To(HaveLen(1), "status is persisted before the call")
}

// otherPoolWorker is the worker o2 of another pool in state; ready capacity elsewhere keeps IBM's minimum, so only the
// settled-cluster rule can hold the deletion for it.
func otherPoolWorker(state string) kubernetesservice.Worker {
	return kubernetesservice.Worker{ID: "o2", PoolID: "other-pool", Zone: "us-south-1", ActualState: state}
}

// TestMachinePoolScopeDeleteStuckWorker checks that both disruption gates of a pool deletion read the controller's
// first-seen times (MachinePoolScopeInput.TransitionalSince) for the report only: a worker IBM has left transitional for
// longer than WorkerStuckAfter still holds the deletion, because IBM retries a worker that is not in a definitive failed
// state until it recovers (confirmed by the IKS API team), and the condition names it as WorkerOperationStuck.
func TestMachinePoolScopeDeleteStuckWorker(t *testing.T) {
	stuckSince := map[string]time.Time{"o2": poolTestNow.Add(-WorkerStuckAfter - time.Minute)}
	t.Run("a_provision_pending_worker_of_another_pool_first_seen_more_than_WorkerStuckAfter_ago_still_blocks", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.workers = append(f.workers, otherPoolWorker("provision_pending"))
		f.transitionalSince = stuckSince
		f.expectIBM(ourPool(""))
		_, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
		g.Expect(f.deleting().Message).To(ContainSubstring("worker o2 is provision_pending; workers are removed only while no " +
			"worker of the cluster is changing; WorkerOperationStuck: IBM has been changing worker o2 for more than 60 minutes"))
		g.Expect(f.cordoned()).To(BeEmpty(), "nothing is cordoned while IBM still changes a worker")
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	for _, tc := range []struct {
		name      string
		since     map[string]time.Time
		wantCall  bool
		wantPhase infrav1.WorkerDisruptionPhase
		wantStuck bool
	}{
		{name: "the_pre_call_gate_holds_for_a_stuck_worker_too", since: stuckSince,
			wantPhase: infrav1.WorkerDisruptionPhaseWaitingForIBM, wantStuck: true},
		{name: "the_pre_call_gate_holds_for_a_worker_changing_for_less_than_WorkerStuckAfter",
			since: map[string]time.Time{"o2": poolTestNow.Add(-time.Minute)}, wantPhase: infrav1.WorkerDisruptionPhaseWaitingForIBM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newDeleteFixture(t, nil)
			f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
			f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
				Phase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, WorkerIDs: []string{"w0", "w1", "w2", "w3"},
				DrainStartTime:        metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
				VolumeDetachStartTime: detachWaitBegan(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)}
			drainedAll(t, f)
			f.workers = append(f.workers, otherPoolWorker("provisioning"))
			f.transitionalSince = tc.since
			f.expectIBM(ourPool(""))
			if tc.wantCall {
				f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
			}
			_, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(tc.wantPhase))
			if !tc.wantCall {
				g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForSettledCluster)))
				g.Expect(f.deleting().Message).To(ContainSubstring("worker o2 is provisioning"))
			}
			if tc.wantStuck {
				g.Expect(f.deleting().Message).To(ContainSubstring("WorkerOperationStuck: IBM has been changing worker o2 for more than 60 minutes"))
			} else {
				g.Expect(f.deleting().Message).NotTo(ContainSubstring("WorkerOperationStuck"))
			}
		})
	}
	t.Run("the_deletion_hands_its_listing_back_for_the_first_seen_map", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.workers = append(f.workers, otherPoolWorker("provision_pending"))
		f.expectIBM(ourPool(""))
		scope := f.scope()
		scope.ReconcileDelete(context.Background())
		listed, ok := scope.ListedWorkers()
		g.Expect(ok).To(BeTrue())
		g.Expect(listed).To(Equal(f.workers))
	})
	t.Run("the skip path of a Cluster deletion lists nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.cluster.DeletionTimestamp = ptr.To(metav1.NewTime(poolTestNow))
		f.cluster.Finalizers = []string{clusterv1.ClusterFinalizer}
		scope := f.scope()
		_, remove := scope.ReconcileDelete(context.Background())
		g.Expect(remove).To(BeTrue())
		_, ok := scope.ListedWorkers()
		g.Expect(ok).To(BeFalse())
	})
}

func TestMachinePoolScopeDeleteInFlight(t *testing.T) {
	inPhase := func(f *deleteFixture, op infrav1.WorkerDisruptionOperation, phase infrav1.WorkerDisruptionPhase, workerIDs ...string) {
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: op, Phase: phase, WorkerIDs: workerIDs,
			DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)), VolumeDetachStartTime: detachWaitBegan(phase)}
	}
	t.Run("E1437_holds_with_the_Nodes_cordoned", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		drainedAll(t, f)
		e1437 := apiError(kubernetesservice.OpRemoveWorkerPool, http.StatusBadRequest, ClusterMinimumErrorCode)
		refusal := "IBM refused the removal because the cluster would fall below its minimum workers (E1437); the drained Nodes stay cordoned"
		holds := func(when string) {
			t.Helper()
			outcome, remove := f.scope().ReconcileDelete(context.Background())
			g.Expect(remove).To(BeFalse())
			g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))), when)
			g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForClusterMinimum)), when+": never RemovingWorkerPool in between")
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			g.Expect(f.cordoned()).To(HaveLen(4))
		}

		// 1. IBM refuses: hold in WaitingForIBM with the Nodes cordoned.
		f.expectIBM(ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(e1437)
		holds("the refusal")
		g.Expect(f.deleting().Message).To(Equal(refusal))
		g.Expect(f.persisted).To(HaveLen(1))
		g.Expect(f.persisted[0].IBMRequestTime.Time).To(Equal(poolTestNow), "the call time is persisted before the call")
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow), "and kept: it rate-limits the retry")

		// 2. The reconcile that the pool's own status patch triggers at once sends no second call, and neither does one
		//    within DisruptionSettleDelay; the hold stays instead of RemovingWorkerPool ("the IBM call was sent at ...").
		f.expectIBM(ourPool(""))
		holds("the reconcile right after the refusal")
		g.Expect(f.deleting().Message).To(Equal(refusal))
		f.clock.Step(2 * time.Minute)
		f.expectIBM(ourPool(""))
		holds("within the settle delay")

		// 3. After the settle delay the call is retried while CAPIBM's own gate passes ...
		f.clock.Step(2 * time.Minute)
		f.expectIBM(ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(e1437)
		holds("the retry")
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow.Add(4 * time.Minute)))

		// 4. ... and held without a call once that gate fails.
		f.clock.Step(4 * time.Minute)
		f.workers[4].HealthState, f.workers[5].HealthState = "critical", "critical"
		f.expectIBM(ourPool(""))
		holds("CAPIBM's own gate")
		g.Expect(f.deleting().Message).To(ContainSubstring("below IBM's minimum"))
	})
	t.Run("a refused removal of an autoscaled pool holds as ExternallyAutoscaled", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		drainedAll(t, f)
		autoscaled := ourPool("")
		autoscaled.AutoscaleEnabled = true
		f.expectIBM(autoscaled)
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(&kubernetesservice.APIError{
			Operation: kubernetesservice.OpRemoveWorkerPool, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."})
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonExternallyAutoscaled))))

		f.expectIBM(autoscaled)
		outcome, _ = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonExternallyAutoscaled))), "no second call, the hold stays")
		g.Expect(f.cordoned()).To(HaveLen(4))
	})
	t.Run("the autoscaled-pool 403 on a pool that is not autoscaled needs a role", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		drainedAll(t, f)
		f.expectIBM(ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(&kubernetesservice.APIError{
			Operation: kubernetesservice.OpRemoveWorkerPool, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."})
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome.Kind).To(Equal(OutcomeTerminal), "a missing role is PermissionDenied, not a transient failure")
		g.Expect(f.deleting().Reason).To(Equal(MachinePoolIBMAPIErrorReason))
		g.Expect(f.deleting().Message).To(ContainSubstring("grant it " + poolKubernetesServiceRoles))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
	})
	t.Run("a refused removal is classified and keeps the phase", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		// An earlier call was refused with E1437.
		f.pool.Status.Conditions = append(f.pool.Status.Conditions, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDeletingCondition,
			Status: metav1.ConditionTrue, Reason: string(ReasonWaitingForClusterMinimum), Message: "IBM refused the removal"})
		drainedAll(t, f)
		f.expectIBM(ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).
			Return(apiError(kubernetesservice.OpRemoveWorkerPool, http.StatusInternalServerError, ""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))

		// The outcome of a 5xx is unknown, so the next reconcile waits for IBM's listing as after any call; the earlier
		// refusal's hold is not brought back.
		f.expectIBM(ourPool(""))
		outcome, _ = f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
		g.Expect(f.deleting().Message).To(HavePrefix("the IBM call was sent at 2026-11-16T12:00:00Z"))
	})
	t.Run("no call when status cannot be persisted", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		drainedAll(t, f)
		f.persistErr = errors.New("conflict")
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
	})
	t.Run("the workload cluster down holds before the call", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationDeletePool, infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, "w0", "w1", "w2", "w3")
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))), "no RemoveWorkerPool")
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	})
	t.Run("a replace of the pool is handed over to the deletion", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		inPhase(f, infrav1.WorkerDisruptionOperationReplace, infrav1.WorkerDisruptionPhaseWaitingForRemoval, "w0")
		f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(poolTestNow.Add(-5 * time.Minute))
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{
			Operation: infrav1.WorkerDisruptionOperationDeletePool, Phase: infrav1.WorkerDisruptionPhaseDraining,
			WorkerIDs:      []string{"w0", "w1", "w2", "w3"},
			DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)), IBMRequestTime: metav1.NewTime(poolTestNow.Add(-5 * time.Minute)),
		}), "every cordon, the drain start and the earlier call are kept; the detach wait of the whole pool begins anew")
		g.Expect(f.cordoned()).To(HaveLen(4))
	})
	t.Run("a drain the Node markers show resumes after a lost status", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.clock.Step(-5 * time.Minute)
		cordonAll(t, f)
		f.clock.Step(5 * time.Minute)
		f.expectIBM(ourPool(""))
		f.scope().ReconcileDelete(context.Background())
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(Equal(poolTestNow.Add(-5*time.Minute)), "the start comes from the Node markers")
		g.Expect(f.events()).To(BeEmpty(), "a resumed drain is not a new one")
	})
	t.Run("the_time_limit_stops_evicting_and_the_removal_proceeds", func(t *testing.T) {
		g := NewWithT(t)
		refusals := map[string]error{"web-w0": pdbRefusal(), "web-w1": pdbRefusal(), "web-w2": pdbRefusal(), "web-w3": pdbRefusal()}
		f := newDeleteFixture(t, refusals)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
		f.expectIBM(ourPool(""))
		f.scope().ReconcileDelete(context.Background())
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Reason).To(Equal(string(ReasonDrainBlocked)))
		g.Expect(f.events()).To(ContainElement(HavePrefix("Warning DrainBlocked")))
		f.calls.all()

		f.clock.Step(61 * time.Second)
		f.expectIBM(ourPool(""))
		f.scope().ReconcileDelete(context.Background())
		g.Expect(f.calls.count("evict")).To(BeZero(), "no eviction after the limit")
		g.Expect(f.calls.count("list pods")).To(Equal(4), "one RemainingPods listing per Node")
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
		events := f.events()
		g.Expect(events).To(ContainElement(HavePrefix("Warning DrainTimeoutExceeded the drain time limit of 60s")))
		g.Expect(events).To(ContainElement(HavePrefix("Normal DrainCompleted")))

		f.clock.Step(20 * time.Second)
		f.calls.all()
		f.expectIBM(ourPool(""))
		f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
		g.Expect(f.calls.count("list pods")).To(BeZero(), "timed-out Nodes need no listing")
	})
}

// drainedAll cordons the Nodes of the pool's workers and removes their pods, as earlier reconciles of this pool's
// deletion would have.
func drainedAll(t *testing.T, f *deleteFixture) {
	t.Helper()
	cordonAll(t, f)
	for _, id := range []string{"w0", "w1", "w2", "w3"} {
		NewWithT(t).Expect(f.workload.Delete(context.Background(), workloadPod("web-"+id, ""))).To(Succeed())
	}
	f.calls.all()
}

// cordonAll cordons the Nodes of the pool's workers as an earlier reconcile of this pool would have.
func cordonAll(t *testing.T, f *deleteFixture) {
	t.Helper()
	helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0", "w1", "w2", "w3"})
	for i := range nodes {
		NewWithT(t).Expect(helper.Cordon(context.Background(), &nodes[i], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
	}
	f.calls.all()
}

// TestMachinePoolScopeDeleteWithoutTheWorkloadCluster deletes a pool whose workload cluster is not connected (a
// private-only cluster, an expired admin certificate, a broken API server): no RemoveWorkerPool while the drain or the
// detach wait is unknown, until a set time limit runs out and then allows the call (as for a Cluster API Machine), or
// both waits are excluded (the escape hatch for an unreachable workload cluster).
func TestMachinePoolScopeDeleteWithoutTheWorkloadCluster(t *testing.T) {
	// midDrain is a deletion in phase Draining whose drain started two hours ago, while the workload cluster is gone.
	midDrain := func(t *testing.T) *deleteFixture {
		t.Helper()
		f := newDeleteFixture(t, nil)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
			Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0", "w1", "w2", "w3"},
			DrainStartTime: metav1.NewTime(poolTestNow.Add(-2 * time.Hour))}
		return f
	}
	detachLimits := []struct {
		name   string
		modify func(f *deleteFixture)
		// detachWait is how long the removal waits for the volumes after the drain ran out: nothing when that wait is
		// excluded, else the whole detach limit, counted from the step into WaitingForVolumeDetach as in Cluster API,
		// never from the drain start two hours ago.
		detachWait time.Duration
	}{
		{name: "excluded", modify: func(f *deleteFixture) {
			f.pool.Annotations = map[string]string{clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: ""}
		}},
		{name: "timed out", modify: func(f *deleteFixture) {
			f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
		}, detachWait: 60 * time.Second},
	}
	for _, tc := range detachLimits {
		t.Run("the drain time limit runs out and allows the call, detach wait "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := midDrain(t)
			f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
			tc.modify(f)
			f.expectIBM(ourPool(""))
			outcome, _ := f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
			g.Expect(f.events()).To(ConsistOf(HavePrefix("Warning DrainTimeoutExceeded the drain time limit of 60s "+
				"(MachinePool spec.template.spec.deletion.nodeDrainTimeoutSeconds) has passed since 2026-11-16T10:00:00Z while "+
				"the workload cluster is not connected")), "no DrainCompleted: no Node was seen drained")
			g.Expect(f.pool.Status.Disruption.VolumeDetachStartTime.Time).To(Equal(poolTestNow))

			f.clock.Step(20 * time.Second)
			if tc.detachWait > 20*time.Second {
				f.expectIBM(ourPool(""))
				outcome, _ = f.scope().ReconcileDelete(context.Background())
				g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))),
					"20 s into the detach wait: no RemoveWorkerPool")
				f.clock.Step(tc.detachWait - 20*time.Second)
			}
			f.expectIBM(ourPool(""))
			f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
			outcome, _ = f.scope().ReconcileDelete(context.Background())
			g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
			g.Expect(f.calls.all()).To(BeEmpty(), "no workload-cluster call")
		})
	}
	t.Run("without a drain time limit the drain waits for the workload cluster", func(t *testing.T) {
		g := NewWithT(t)
		f := midDrain(t)
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))), "no RemoveWorkerPool")
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	})
	t.Run("without a detach limit the detach wait holds after the drain timed out (CAPI parity)", func(t *testing.T) {
		g := NewWithT(t)
		f := midDrain(t)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
		f.pool.Status.Disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))), "no RemoveWorkerPool")
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	})
	t.Run("both exclusions need no workload cluster from the first step", testDeleteBothExclusionsWithoutTheWorkloadCluster)
	t.Run("the drain exclusion alone still waits for the workload cluster before the first cordon", func(t *testing.T) {
		g := NewWithT(t)
		f := newDeleteFixture(t, nil)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: ""}
		f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
		f.expectIBM(ourPool(""))
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.lease()).To(BeNil())
	})
}

// testDeleteBothExclusionsWithoutTheWorkloadCluster deletes a pool with both exclusion annotations while its workload
// cluster was never reachable: nothing is cordoned, evicted or waited for, so the removal goes from the gates to
// RemoveWorkerPool without it.
func testDeleteBothExclusionsWithoutTheWorkloadCluster(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.clusterCache = clustercache.NewFakeEmptyClusterCache()
	f.pool.Annotations = map[string]string{
		clusterv1.ExcludeNodeDrainingAnnotation:            "",
		clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: "",
	}
	reconcile := func() Outcome {
		outcome, remove := f.scope().ReconcileDelete(context.Background())
		g.Expect(remove).To(BeFalse())
		return outcome
	}

	f.expectIBM(ourPool(""))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))), "the token still applies")
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))

	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
	g.Expect(reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.events()).To(BeEmpty(), "no drain ran, so no drain event")
	g.Expect(f.calls.all()).To(BeEmpty(), "no workload-cluster call")
	g.Expect(f.cordoned()).To(BeEmpty())
}

func TestMachinePoolScopeDeleteExcludedDrainDetachLimit(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: ""}
	f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
	g.Expect(f.workload.Create(context.Background(), attachedVolume("10.0.0.1"))).To(Succeed())
	reconcile := func() Outcome {
		outcome, _ := f.scope().ReconcileDelete(context.Background())
		return outcome
	}

	// Nothing is cordoned, so no Node carries a drain start; the detach limit counts from
	// status.disruption.volumeDetachStartTime, which the step into WaitingForVolumeDetach records. Neither the conditions
	// nor the events say "cordon"; they say that the drain is excluded.
	f.expectIBM(ourPool(""))
	reconcile()
	g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(Equal(poolTestNow))
	g.Expect(f.cordoned()).To(BeEmpty())
	excluded := "the drain is excluded (machine.cluster.x-k8s.io/exclude-node-draining): CAPIBM leaves the victim Nodes " +
		"schedulable and evicts no pod"
	g.Expect(f.deleting().Message).To(Equal(excluded))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition).Message).To(Equal(excluded))
	g.Expect(f.events()).To(Equal([]string{"Normal DrainStarted the drain of the 4 Nodes of pool workers is excluded " +
		"(machine.cluster.x-k8s.io/exclude-node-draining): CAPIBM leaves them schedulable and evicts no pod"}))
	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	reconcile()
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	g.Expect(f.pool.Status.Disruption.VolumeDetachStartTime.Time).To(Equal(poolTestNow.Add(20 * time.Second)))
	g.Expect(f.events()).To(Equal([]string{"Normal DrainCompleted the 4 Nodes of pool workers are not drained: " +
		"machine.cluster.x-k8s.io/exclude-node-draining is set, so CAPIBM evicts no more pods"}))

	waited := func(when string) {
		t.Helper()
		f.expectIBM(ourPool(""))
		g.Expect(reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNodes))), when)
		draining := condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition)
		g.Expect(draining.Reason).To(Equal(string(ReasonWaitingForVolumeDetach)), when)
		g.Expect(draining.Message).To(ContainSubstring("pv-data"), when)
	}
	f.clock.Step(20 * time.Second)
	waited("20 s into the detach wait: the volume is waited for")
	f.clock.Step(20 * time.Second)
	waited("60 s after the drain start but 40 s into the detach wait: the volume is still waited for")

	f.clock.Step(20 * time.Second)
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
	g.Expect(reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))), "60 s into the detach wait: the limit ran out")
	g.Expect(f.cordoned()).To(BeEmpty())
}

// TestMachinePoolScopeDeleteRemovedWithoutACall checks a pool that IBM removes after the drain without a CAPIBM call
// (out of band, or after a clusterctl move lost the status of the call): no RemoveWorkerPool, and ibmRequestTime is set
// once, when the removal is first seen, so that the stuck timer of WaitingForRemoval has a start (StepWaitForRemoval).
func TestMachinePoolScopeDeleteRemovedWithoutACall(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
		Phase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, WorkerIDs: []string{"w0", "w1", "w2", "w3"},
		DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute))}
	drainedAll(t, f)
	// gomock fails on a RemoveWorkerPool.
	f.expectIBM(ourPool("deleting"))
	outcome, remove := f.scope().ReconcileDelete(context.Background())
	g.Expect(remove).To(BeFalse())
	g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow), "the removal is first seen now")

	f.clock.Step(time.Minute)
	f.expectIBM(ourPool("deleting"))
	f.scope().ReconcileDelete(context.Background())
	g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow), "and the start is kept")
	g.Expect(f.persisted).To(BeEmpty(), "no call, so nothing is persisted before one")
}

func TestMachinePoolScopeDeleteEmptyPool(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.workers = f.workers[4:]
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).Return(nil)
	outcome, remove := f.scope().ReconcileDelete(context.Background())
	g.Expect(remove).To(BeFalse())
	g.Expect(outcome).To(Equal(NotDone(IntervalPoolTransition, string(ReasonRemovingWorkerPool))))
	g.Expect(f.persisted).To(HaveLen(1))
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow))
	g.Expect(f.lease()).To(BeNil(), "a pool without workers takes no token")
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))

	f.clock.Step(time.Minute)
	f.expectIBM(ourPool(""))
	outcome, _ = f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonRemovingWorkerPool))), "no second call within the settle delay")

	f.expectIBM(ourPool("deleting"))
	outcome, _ = f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonRemovingWorkerPool))))
}

func TestMachinePoolScopeDeleteEmptyPoolGates(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.workers = nil
	f.expectIBM(ourPool(""))
	outcome, _ := f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))), "IBM's minimum is still checked")

	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "scaled_down"}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{ourPool("")}, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(nil, nil)
	outcome, _ = f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))))
}

func TestMachinePoolScopeDeleteReleasesAnIdleToken(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.others = []client.Object{heldLease(DisruptionTokenHolder(f.pool))}
	f.ibm.EXPECT().GetCluster(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(&kubernetesservice.Cluster{State: "unsupported"}, nil)
	f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{ourPool("")}, nil)
	f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil)
	outcome, _ := f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))))
	g.Expect(f.lease()).To(BeNil(), "a removal that has not cordoned anything does not keep the Cluster's token")
}

func TestMachinePoolScopeDeleteEmptyPoolAtTheMinimum(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.workers = f.workers[4:]
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).
		Return(apiError(kubernetesservice.OpRemoveWorkerPool, http.StatusBadRequest, ClusterMinimumErrorCode))
	outcome, remove := f.scope().ReconcileDelete(context.Background())
	g.Expect(remove).To(BeFalse())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
	g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForClusterMinimum)))
	g.Expect(f.persisted).To(HaveLen(1), "lastDisruptionTime is persisted before the call")
	g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow), "and kept: it rate-limits the retry")

	// The reconcile right after the refusal sends no second call and keeps WaitingForClusterMinimum instead of
	// RemovingWorkerPool for the settle delay; after it the call is retried.
	f.expectIBM(ourPool(""))
	outcome, _ = f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
	g.Expect(f.deleting().Message).To(ContainSubstring("(E1437)"))
	f.clock.Step(4 * time.Minute)
	f.expectIBM(ourPool(""))
	f.ibm.EXPECT().RemoveWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID).
		Return(apiError(kubernetesservice.OpRemoveWorkerPool, http.StatusBadRequest, ClusterMinimumErrorCode))
	outcome, _ = f.scope().ReconcileDelete(context.Background())
	g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
	g.Expect(f.deleting().Reason).To(Equal(string(ReasonWaitingForClusterMinimum)))
}

func TestPoolRemovalHandOverWithNothingCordoned(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
		Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0"}}
	removal := &poolRemoval{s: f.scope(), victims: []string{"w0", "w1"}}
	removal.handOver("")
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	removal.handOver(infrav1.WorkerDisruptionPhaseDraining)
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
		Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0", "w1"}}))
}

// TestPoolRemovalHandOverRestartsTheDetachWait checks that a scale-down handed over in its volume detach wait keeps
// its drain start and IBM call but not its detach start: the Nodes the pool deletion adds are not drained yet, and a
// detach limit counted from the smaller removal's wait could end before their volumes began to detach.
func TestPoolRemovalHandOverRestartsTheDetachWait(t *testing.T) {
	g := NewWithT(t)
	f := newDeleteFixture(t, nil)
	drainStart, call := metav1.NewTime(poolTestNow.Add(-10*time.Minute)), metav1.NewTime(poolTestNow.Add(-4*time.Minute))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationScaleDown,
		Phase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, WorkerIDs: []string{"w0"}, DrainStartTime: drainStart,
		VolumeDetachStartTime: metav1.NewTime(poolTestNow.Add(-5 * time.Minute)), IBMRequestTime: call}
	removal := &poolRemoval{s: f.scope(), victims: []string{"w0", "w1"}}
	removal.handOver(infrav1.WorkerDisruptionPhaseDraining)
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationDeletePool,
		Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w0", "w1"}, DrainStartTime: drainStart, IBMRequestTime: call}))
}
