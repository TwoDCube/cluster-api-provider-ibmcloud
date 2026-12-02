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
	"slices"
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
	"sigs.k8s.io/cluster-api/controllers/clustercache"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/drain"

	. "github.com/onsi/gomega"
)

// The scale-down tests drive ReconcileNormal reconcile by reconcile against a fake management cluster (which keeps the
// disruption token), a fake workload cluster behind a fake ClusterCache and a gomock IBM Cloud Kubernetes Service. The
// pure planning and verification are tested on their own first.

// sdWorker is a ready worker of the test pool, or of another pool when poolID is "other-pool".
//
// Parameters:
//   - id is the worker ID.
//   - poolID is the IBM pool ID.
//   - zone is its zone.
func sdWorker(id, poolID, zone string) kubernetesservice.Worker {
	w := poolWorker(id, zone, WorkerStateDeployed, "normal")
	w.PoolID = poolID
	return w
}

// sdWorkers are the four ready workers w0..w3 of the test pool (w0, w2 in us-south-1; w1, w3 in us-south-2) and the two
// ready workers o0, o1 of another pool, which keep IBM's minimum. CAPIBM's order chooses w0 and w1, the oldest of each
// zone, when the pool shrinks by one worker per zone.
func sdWorkers() []kubernetesservice.Worker {
	return append(readyWorkers(4), sdWorker("o0", "other-pool", "us-south-1"), sdWorker("o1", "other-pool", "us-south-2"))
}

// withState returns workers with the worker id in state.
//
// Parameters:
//   - workers are the workers; they are copied.
//   - state is the new lifecycle.actualState.
//   - ids are the workers to change.
func withState(workers []kubernetesservice.Worker, state string, ids ...string) []kubernetesservice.Worker {
	changed := append([]kubernetesservice.Worker(nil), workers...)
	for i := range changed {
		for _, id := range ids {
			if changed[i].ID == id {
				changed[i].ActualState = state
			}
		}
	}
	return changed
}

func TestPlanScaleDown(t *testing.T) {
	zones := []string{"us-south-1", "us-south-2"}
	provisioning := withState(readyWorkers(4), "provisioning", "w0", "w1", "w2", "w3")
	// An out-of-band `worker rm` of w3 left us-south-2 with w1 only.
	unbalanced := withState(sdWorkers(), WorkerStateDeleted, "w3")
	testCases := []struct {
		name string
		in   ScaleDownPlanInput
		want ScaleDownPlan
	}{
		{name: "a new plan chooses one victim per zone, the oldest of each",
			in:   ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, TriggerActive: true, RemovedReady: 2}},
		{name: "a new plan to zero takes every worker",
			in:   ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 0},
			want: ScaleDownPlan{Victims: []string{"w0", "w1", "w2", "w3"}, Target: 0, TriggerActive: true, RemovedReady: 4}},
		{name: "no plan when the MachinePool does not ask for fewer workers",
			in:   ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 2},
			want: ScaleDownPlan{Target: 2}},
		{name: "no victims when IBM lists no worker of the pool",
			in:   ScaleDownPlanInput{Workers: sdWorkers()[4:], PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{}, Target: 1}},
		{name: "zero-ready exemption: a pool without ready workers removes no ready capacity",
			in:   ScaleDownPlanInput{Workers: provisioning, PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, TriggerActive: true, RemovedReady: 0}},
		{name: "a plan in flight keeps its victims",
			in: ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1,
				Victims: []string{"w1", "w0"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, TriggerActive: true, RemovedReady: 2}},
		{name: "replicas raised back: the trigger is gone",
			in: ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 2,
				Victims: []string{"w0", "w1"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, RemovedReady: 2}},
		{name: "replicas raised part of the way: more victims than wanted, so the plan is redone",
			in: ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1,
				Victims: []string{"w0", "w1", "w2", "w3"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1", "w2", "w3"}, Target: 0, RemovedReady: 4}},
		{name: "replicas lowered further: the drained victims go first, at their own target",
			in: ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 0,
				Victims: []string{"w0", "w1"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, TriggerActive: true, RemovedReady: 2}},
		{name: "victims in one zone only would unbalance the zones, so the plan is redone",
			in: ScaleDownPlanInput{Workers: sdWorkers(), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1,
				Victims: []string{"w0"}},
			want: ScaleDownPlan{Victims: []string{"w0"}, Target: 2, RemovedReady: 1}},
		{name: "a smaller zone gives all its workers",
			in: ScaleDownPlanInput{Workers: readyWorkers(3), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 0,
				Victims: []string{"w0", "w1", "w2"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1", "w2"}, Target: 0, TriggerActive: true, RemovedReady: 3}},
		{name: "a deleted victim no longer counts",
			in: ScaleDownPlanInput{Workers: withState(sdWorkers(), WorkerStateDeleted, "w0", "w1"), PoolID: poolTestPoolID,
				Zones: zones, SizePerZone: 2, Desired: 1, Victims: []string{"w0", "w1"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, RemovedReady: 0}},

		// A scale-down leaves Target workers in every zone, so a short zone loses fewer.
		{name: "an unbalanced pool: the short zone gives no victim",
			in:   ScaleDownPlanInput{Workers: unbalanced, PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w0"}, Target: 1, TriggerActive: true, RemovedReady: 1}},
		{name: "an unbalanced pool in flight keeps its target",
			in: ScaleDownPlanInput{Workers: unbalanced, PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1,
				Victims: []string{"w0"}},
			want: ScaleDownPlan{Victims: []string{"w0"}, Target: 1, TriggerActive: true, RemovedReady: 1}},
		{name: "an unbalanced pool in flight whose victims cover the short zone too would empty it, so the plan is redone",
			in: ScaleDownPlanInput{Workers: unbalanced, PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1,
				Victims: []string{"w0", "w1"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, RemovedReady: 2}},
		{name: "a zone above the pool size gives its extra workers",
			in: ScaleDownPlanInput{Workers: append(sdWorkers(), sdWorker("w4", poolTestPoolID, "us-south-1")), PoolID: poolTestPoolID,
				Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w0", "w1", "w2"}, Target: 1, TriggerActive: true, RemovedReady: 3}},
		{name: "no zone above Desired: no victims",
			in:   ScaleDownPlanInput{Workers: withState(sdWorkers(), WorkerStateDeleted, "w2", "w3"), PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{}, Target: 1}},
		{name: "every zone of IBM's pool, also one spec.zones leaves out",
			in: ScaleDownPlanInput{Workers: append(sdWorkers(), sdWorker("w4", poolTestPoolID, "us-south-3"), sdWorker("w5", poolTestPoolID, "us-south-3")),
				PoolID: poolTestPoolID, Zones: []string{"us-south-1", "us-south-2", "us-south-3"}, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w0", "w1", "w4"}, Target: 1, TriggerActive: true, RemovedReady: 3}},

		// CAPIBM's order picks the victims, and RemovedReady is exact.
		{name: "chosen victims: a provisioning worker goes before a ready one and takes no ready capacity",
			in: ScaleDownPlanInput{Workers: withState(sdWorkers(), "provisioning", "w2"), PoolID: poolTestPoolID, Zones: zones,
				SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w1", "w2"}, Target: 1, TriggerActive: true, RemovedReady: 1}},
		{name: "chosen victims: a worker IBM already removes is chosen first",
			in: ScaleDownPlanInput{Workers: withState(withState(sdWorkers(), WorkerStateDeleting, "w2"), "provision_failed", "w0"),
				PoolID: poolTestPoolID, Zones: zones, SizePerZone: 2, Desired: 1},
			want: ScaleDownPlan{Victims: []string{"w1", "w2"}, Target: 1, TriggerActive: true, RemovedReady: 1}},
		{name: "chosen victims in flight: RemovedReady counts the ready victims only",
			in: ScaleDownPlanInput{Workers: withState(sdWorkers(), WorkerStateDeleting, "w0"), PoolID: poolTestPoolID, Zones: zones,
				SizePerZone: 2, Desired: 1, Victims: []string{"w0", "w1"}},
			want: ScaleDownPlan{Victims: []string{"w0", "w1"}, Target: 1, TriggerActive: true, RemovedReady: 1}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			plan, err := PlanScaleDown(tc.in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(plan).To(Equal(tc.want))
		})
	}
	invalid := []struct {
		name string
		in   ScaleDownPlanInput
		want string
	}{
		{name: "no pool ID", in: ScaleDownPlanInput{Zones: zones}, want: "PoolID is empty"},
		{name: "no zones", in: ScaleDownPlanInput{PoolID: poolTestPoolID}, want: "Zones is empty"},
		{name: "negative size", in: ScaleDownPlanInput{PoolID: poolTestPoolID, Zones: zones, SizePerZone: -1}, want: "neither negative"},
		{name: "negative desired", in: ScaleDownPlanInput{PoolID: poolTestPoolID, Zones: zones, Desired: -1}, want: "neither negative"},
		{name: "a zone twice", in: ScaleDownPlanInput{PoolID: poolTestPoolID, Zones: []string{"us-south-1", "us-south-1"}, SizePerZone: 2},
			want: "zone us-south-1 twice"},
	}
	for _, tc := range invalid {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			_, err := PlanScaleDown(tc.in)
			NewWithT(t).Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

func TestScaleDownZones(t *testing.T) {
	g := NewWithT(t)
	object := poolObject("workers", "workers")
	g.Expect(scaleDownZones(ptr.To(ibmPool("workers", 2, "us-south-2", "us-south-1")), object)).
		To(Equal([]string{"us-south-1", "us-south-2"}), "the same zones once each")
	g.Expect(scaleDownZones(ptr.To(ibmPool("workers", 2, "us-south-1", "us-south-2", "us-south-3")), object)).
		To(Equal([]string{"us-south-1", "us-south-2", "us-south-3"}), "an IBM zone spec.zones leaves out")
	g.Expect(scaleDownZones(ptr.To(ibmPool("workers", 2, "us-south-1")), object)).
		To(Equal([]string{"us-south-1", "us-south-2"}), "a spec zone IBM's listing leaves out")
	g.Expect(scaleDownZones(&kubernetesservice.WorkerPool{Zones: []kubernetesservice.WorkerPoolZone{{}}}, object)).
		To(Equal([]string{"us-south-1", "us-south-2"}), "a zone without an ID is no zone")
}

func TestRefusalMessage(t *testing.T) {
	g := NewWithT(t)
	g.Expect(refusalMessage(ReasonWaitingForClusterMinimum)).To(Equal("IBM refused to shrink the pool because the cluster " +
		"would fall below its minimum workers (E1437); the victim Nodes stay as they are, and the call is sent again at most " +
		"once every 3 minutes while CAPIBM's own guards allow it"))
	g.Expect(refusalMessage(ReasonExternallyAutoscaled)).To(HavePrefix("IBM refused to shrink the pool because its cluster " +
		"autoscaler owns this pool"))
	g.Expect(settleRefusalMessage(ReasonWaitingForClusterMinimum)).To(Equal("IBM refused the final resize of the scale-down, to " +
		"the size the pool's zones hold, which removes no worker, because the cluster would fall below its minimum workers " +
		"(E1437); the chosen workers are removed, and the resize is sent again at most once every 3 minutes"))
	g.Expect(settleRefusalMessage(ReasonExternallyAutoscaled)).To(ContainSubstring("because its cluster autoscaler owns this pool"))
	for _, reason := range []DisruptionReason{ReasonWaitingForClusterMinimum, ReasonExternallyAutoscaled} {
		g.Expect(settleRefusalMessage(reason)).NotTo(ContainSubstring(refusalMessage(reason)),
			"a refusal of the removal is never taken for one of the final resize, or the other way round")
	}
}

// scaleDownFixture is a pool fixture whose MachinePool asks for one worker per zone (replicas 2) while IBM's pool has
// two, with a connected workload cluster that holds a Node and a pod for every worker of sdWorkers.
type scaleDownFixture struct {
	*poolFixture
	calls    *workloadCalls
	workload client.Client
	// workers are what ListWorkers answers; ibmPool is what ListWorkerPools answers.
	workers []kubernetesservice.Worker
	ibmPool kubernetesservice.WorkerPool
}

// sdNodeName is the Node name of a test worker: 10.0.0.1-4 for w0-w3 and 10.0.1.1-2 for o0, o1.
func sdNodeName(workerID string) string {
	names := map[string]string{"w0": "10.0.0.1", "w1": "10.0.0.2", "w2": "10.0.0.3", "w3": "10.0.0.4", "o0": "10.0.1.1", "o1": "10.0.1.2"}
	return names[workerID]
}

// newScaleDownFixture returns the scale-down fixture; the settle delay of the last removal has passed.
//
// Parameters:
//   - t is the test.
//   - refusals are the evictions a PodDisruptionBudget refuses, by pod name.
func newScaleDownFixture(t *testing.T, refusals map[string]error) *scaleDownFixture {
	t.Helper()
	f := &scaleDownFixture{poolFixture: newPoolFixture(t), calls: &workloadCalls{}, workers: sdWorkers(),
		ibmPool: ibmPool("workers", 2, "us-south-1", "us-south-2")}
	f.machinePool.Spec.Replicas = ptr.To[int32](2)
	f.pool.Status.PoolID = poolTestPoolID
	f.pool.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Hour))
	objs := make([]client.Object, 0, 12)
	for _, w := range f.workers {
		objs = append(objs, victimNode(sdNodeName(w.ID), w.ID), workloadPod("web-"+w.ID, sdNodeName(w.ID)))
	}
	f.workload = newWorkloadClient(t, f.calls, refusals, objs...)
	f.clusterCache = clustercache.NewFakeClusterCache(f.workload, client.ObjectKey{Namespace: poolTestNamespace, Name: poolTestCluster})
	return f
}

// expect expects one ListWorkerPools and one ListWorkers answering the fixture's pool and workers, and returns the
// calls for gomock.InOrder.
func (f *scaleDownFixture) expect() []any {
	return []any{
		f.ibm.EXPECT().ListWorkerPools(gomock.Any(), poolTestClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{f.ibmPool}, nil),
		f.ibm.EXPECT().ListWorkers(gomock.Any(), poolTestClusterID, testResourceGroupID).Return(f.workers, nil),
	}
}

// reconcile runs ReconcileNormal once with a new scope, as the controller does.
func (f *scaleDownFixture) reconcile() Outcome {
	return f.scope().ReconcileNormal(context.Background())
}

// ready returns the WorkerPoolReady condition of the pool.
func (f *scaleDownFixture) ready() *metav1.Condition {
	return condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
}

// draining returns the Draining condition of the pool.
func (f *scaleDownFixture) draining() *metav1.Condition {
	return condition(f.pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition)
}

// cordoned returns the names of the cordoned Nodes, sorted.
func (f *scaleDownFixture) cordoned() []string {
	var names []string
	for _, node := range readNodes(f.t, f.workload) {
		if node.Spec.Unschedulable {
			names = append(names, node.Name)
		}
	}
	return names
}

// lease returns the disruption token Lease, or nil.
func (f *scaleDownFixture) lease() *coordinationv1.Lease {
	f.t.Helper()
	lease := &coordinationv1.Lease{}
	err := f.mgmt.Get(context.Background(), client.ObjectKey{Namespace: poolTestNamespace, Name: DisruptionTokenName(poolTestCluster)}, lease)
	if apierrors.IsNotFound(err) {
		return nil
	}
	NewWithT(f.t).Expect(err).NotTo(HaveOccurred())
	return lease
}

// inPhase records a scale-down of w0 and w1 in phase whose drain started ten minutes ago, with the token held; past
// Draining its volume detach wait began five minutes ago (detachWaitBegan).
func (f *scaleDownFixture) inPhase(phase infrav1.WorkerDisruptionPhase) {
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationScaleDown, Phase: phase,
		WorkerIDs: []string{"w0", "w1"}, DrainStartTime: metav1.NewTime(poolTestNow.Add(-10 * time.Minute)),
		VolumeDetachStartTime: detachWaitBegan(phase)}
}

// cordonVictims cordons the Nodes of w0 and w1 for the pool, as an earlier reconcile would have; with drained the
// pods are gone too.
func (f *scaleDownFixture) cordonVictims(drained bool) {
	f.t.Helper()
	g := NewWithT(f.t)
	helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
	nodes := VictimNodes(readNodes(f.t, f.workload), poolTestAccount, poolTestClusterID, []string{"w0", "w1"})
	for i := range nodes {
		g.Expect(helper.Cordon(context.Background(), &nodes[i], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
	}
	if drained {
		for _, id := range []string{"w0", "w1"} {
			g.Expect(f.workload.Delete(context.Background(), workloadPod("web-"+id, ""))).To(Succeed())
		}
	}
	f.calls.all()
}

// afterRemoval records the scale-down of w0 and w1 in phase WaitingForRemoval with the removal call sent five minutes
// ago and the victims drained. IBM's pool keeps its two workers per zone, as it does on a removal by name, and IBM lists
// both victims with pendingOperation "delete" (observed on IBM Cloud 2026-11-26 right after removeWorker's 204).
func (f *scaleDownFixture) afterRemoval() {
	f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForRemoval)
	f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(poolTestNow.Add(-5 * time.Minute))
	f.pool.Status.LastDisruptionTime = f.pool.Status.Disruption.IBMRequestTime
	f.workers = withPendingDelete(f.workers, "w0", "w1")
	f.cordonVictims(true)
}

// withPendingDelete returns workers with the workers ids as IBM lists them right after it accepted their removal:
// lifecycle.pendingOperation "delete" while still deployed.
//
// Parameters:
//   - workers are the workers; they are copied.
//   - ids are the workers to change.
func withPendingDelete(workers []kubernetesservice.Worker, ids ...string) []kubernetesservice.Worker {
	changed := append([]kubernetesservice.Worker(nil), workers...)
	for i := range changed {
		if slices.Contains(ids, changed[i].ID) {
			changed[i].PendingOperation = "delete"
		}
	}
	return changed
}

func TestMachinePoolScopeScaleDownGates(t *testing.T) {
	testCases := []struct {
		name       string
		modify     func(f *scaleDownFixture)
		wantReason DisruptionReason
	}{
		{name: "the settle delay of another removal", wantReason: ReasonWaitingForSettledCluster, modify: func(f *scaleDownFixture) {
			other := poolObject("other", "other")
			other.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Minute))
			f.others = append(f.others, other)
		}},
		{name: "a changing worker of the cluster", wantReason: ReasonWaitingForSettledCluster, modify: func(f *scaleDownFixture) {
			f.workers = withState(f.workers, "provisioning", "o1")
		}},
		{name: "IBM's minimum", wantReason: ReasonWaitingForClusterMinimum, modify: func(f *scaleDownFixture) {
			// OpenShift needs 2 ready workers; only w0 and w2 are ready, and CAPIBM's order takes w0 in us-south-1 (the
			// failed w1 in us-south-2), which would leave 1.
			f.cp.Spec.Distribution = "OpenShift"
			f.workers = withState(f.workers, "provision_failed", "o0", "o1", "w1", "w3")
		}},
		{name: "the cluster is unsupported", wantReason: ReasonWaitingForClusterState, modify: func(f *scaleDownFixture) {
			f.cp.Status.State = "unsupported"
		}},
		{name: "the cluster is scaled_down", wantReason: ReasonWaitingForClusterState, modify: func(f *scaleDownFixture) {
			f.cp.Status.State = "scaled_down"
		}},
		{name: "the workload cluster is not connected", wantReason: ReasonWaitingForWorkloadCluster, modify: func(f *scaleDownFixture) {
			f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		}},
		{name: "another pool holds the token", wantReason: ReasonWaitingForDisruptionToken, modify: func(f *scaleDownFixture) {
			other := poolObject("other", "other")
			f.others = append(f.others, other, heldLease(DisruptionTokenHolder(other)))
		}},
		{name: "a worker of another pool changing for more than WorkerStuckAfter (IBM retries it until it recovers)",
			wantReason: ReasonWaitingForSettledCluster, modify: func(f *scaleDownFixture) {
				f.workers = append(f.workers, otherPoolWorker("provision_pending"))
				f.transitionalSince = map[string]time.Time{"o2": poolTestNow.Add(-WorkerStuckAfter - time.Minute)}
			}},
		{name: "a worker of another pool changing for less than WorkerStuckAfter", wantReason: ReasonWaitingForSettledCluster,
			modify: func(f *scaleDownFixture) {
				f.workers = append(f.workers, otherPoolWorker("provision_pending"))
				f.transitionalSince = map[string]time.Time{"o2": poolTestNow.Add(-WorkerStuckAfter + time.Minute)}
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			tc.modify(f)
			f.expect()
			// gomock fails on a RemoveWorker or a ResizeWorkerPool.
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(tc.wantReason))))
			g.Expect(f.ready().Reason).To(Equal(string(tc.wantReason)))
			g.Expect(f.ready().Message).To(HavePrefix("scale-down of pool workers removing workers "))
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}), "nothing is recorded before the first cordon")
			g.Expect(f.cordoned()).To(BeEmpty())
		})
	}
	markOtherNode := func(g Gomega, f *scaleDownFixture, owner string) {
		node := &corev1.Node{}
		g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: "10.0.1.1"}, node)).To(Succeed())
		node.Annotations = map[string]string{infrav1.NodeAnnotationPrefix + drain.MarkerDrainOwner: owner}
		g.Expect(f.workload.Update(context.Background(), node)).To(Succeed())
	}
	t.Run("another pool's drain on a Node holds the scale-down", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.others = append(f.others, poolObject("other", "other"))
		markOtherNode(g, f, poolTestNamespace+"/other")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForDisruptionToken))))
		g.Expect(f.ready().Message).To(ContainSubstring("Nodes are still drained by IBMCloudManagedMachinePool " + poolTestNamespace + "/other"))
	})
	t.Run("the_drain_marker_of_a_pool_that_no_longer_exists_holds_nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		markOtherNode(g, f, poolTestNamespace+"/gone")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
	// A pool that went mid-drain without reverting its cordons (its finalizer removed by hand) left its marker on a victim:
	// the scale-down takes the token and drains that Node as its own, with the time limit counted from its own cordon.
	t.Run("a_victim_marked_by_a_pool_that_no_longer_exists_is_drained_for_this_pool", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](3600)
		cordonForGonePool(t, f.workload, "10.0.0.1", poolTestNamespace+"/gone")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		expectTakenOver(t, f.workload, "10.0.0.1", f.pool, poolTestNow)
		expectTakenOver(t, f.workload, "10.0.0.2", f.pool, poolTestNow)
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(BeTemporally("==", poolTestNow))
		g.Expect(f.ready().Reason).To(Equal(string(ReasonDrainingNode)))
		g.Expect(f.draining().Status).To(Equal(metav1.ConditionTrue))
	})
	t.Run("an autoscaled pool is not shrunk", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.ibmPool.AutoscaleEnabled = true
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.ready().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyExternallyAutoscaledReason))
		g.Expect(f.cordoned()).To(BeEmpty())
	})
}

// TestMachinePoolScopeScaleDownAllowed covers the gates that let a scale-down through: a shrink on an unsupported
// cluster (that state only stops adding or reloading workers) and the zero-ready exemption (a pool without ready
// workers takes no ready capacity away). A worker IBM has been changing for longer than WorkerStuckAfter does not let
// it through (TestMachinePoolScopeScaleDownGates).
func TestMachinePoolScopeScaleDownAllowed(t *testing.T) {
	testCases := []struct {
		name        string
		modify      func(f *scaleDownFixture)
		wantMessage string
	}{
		// Worker operations are safe in unavailable (confirmed by the IKS API team).
		{name: "a shrink is allowed on an unavailable cluster", modify: func(f *scaleDownFixture) { f.cp.Status.State = "unavailable" },
			wantMessage: "scale-down of pool workers removing workers w0, w1: cordoning every victim Node, then evicting their pods"},
		{name: "zero-ready exemption while the pool's own workers provision", modify: func(f *scaleDownFixture) {
			f.workers = withState(f.workers, "provisioning", "w0", "w1", "w2", "w3")
			other := poolObject("other", "other")
			other.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-time.Minute))
			f.others = append(f.others, other)
		}, wantMessage: "scale-down of pool workers removing workers w0, w1: cordoning every victim Node, then evicting their pods"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			tc.modify(f)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
			g.Expect(f.ready().Message).To(Equal(tc.wantMessage))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
			g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		})
	}
}

// TestMachinePoolScopeScaleDownClusterMinimum covers IBM's refusals of the removal by name. IBM applied no cluster
// minimum to removeWorker when observed on IBM Cloud, so E1437 here stands for any refusal that IBM may add; it is held
// with the Nodes cordoned and never as an error storm.
func TestMachinePoolScopeScaleDownClusterMinimum(t *testing.T) {
	t.Run("an E1437 holds with the Nodes cordoned and sends no second removal within DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		e1437 := apiError(kubernetesservice.OpRemoveWorker, http.StatusBadRequest, ClusterMinimumErrorCode)
		refusal := "scale-down of pool workers removing workers w0, w1: " + refusalMessage(ReasonWaitingForClusterMinimum)
		holds := func(when string) {
			t.Helper()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))), when)
			g.Expect(f.ready().Reason).To(Equal(string(ReasonWaitingForClusterMinimum)), when+": never Resizing in between")
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), when+": the Nodes stay cordoned")
		}

		// 1. IBM refuses the first removal: hold in WaitingForIBM, never an error, and the second victim is not sent.
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(e1437)
		holds("the refusal")
		g.Expect(f.ready().Message).To(Equal(refusal))
		g.Expect(f.persisted).To(HaveLen(1))
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow))

		// 2. The reconcile the own status patch triggers, and one within the settle delay, send no second call.
		f.expect()
		holds("the reconcile right after the refusal")
		g.Expect(f.ready().Message).To(Equal(refusal), "the same message: nothing new is written")
		f.clock.Step(2 * time.Minute)
		f.expect()
		holds("within the settle delay")

		// 3. After DisruptionSettleDelay the removal is sent again while CAPIBM's own gate passes ...
		f.clock.Step(2 * time.Minute)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(e1437)
		holds("the retry")
		g.Expect(f.pool.Status.Disruption.IBMRequestTime.Time).To(Equal(poolTestNow.Add(4 * time.Minute)))

		// 4. ... and held without a call once that gate fails.
		f.clock.Step(4 * time.Minute)
		f.workers = withState(f.workers, "provision_failed", "o0", "o1", "w2", "w3")
		f.expect()
		holds("CAPIBM's own gate")
		g.Expect(f.ready().Message).To(ContainSubstring("below IBM's minimum"))
	})
	t.Run("a refused removal from an autoscaled pool holds as ExternallyAutoscaled", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.ibmPool.AutoscaleEnabled = true
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(&kubernetesservice.APIError{
			Operation: kubernetesservice.OpRemoveWorker, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."})
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonExternallyAutoscaled))))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonExternallyAutoscaled))), "no second call; the hold stays")
		g.Expect(f.ready().Status).To(Equal(metav1.ConditionFalse))
		g.Expect(f.ready().Message).To(ContainSubstring(refusalMessage(ReasonExternallyAutoscaled)))
	})
}

func TestMachinePoolScopeScaleDownCallFailures(t *testing.T) {
	t.Run("no removal when status cannot be persisted", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.persistErr = errors.New("conflict")
		f.expect()
		// gomock fails on a RemoveWorker.
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
	})
	t.Run("an unknown outcome is never repeated within DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))

		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.ready().Message).To(ContainSubstring("the IBM call was sent at 2026-11-16T12:00:00Z"))
	})
	t.Run("a refused removal needs a role", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusForbidden, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.ready().Reason).To(Equal(MachinePoolIBMAPIErrorReason))
		g.Expect(f.ready().Message).To(ContainSubstring("while removing the chosen workers w0, w1 of worker pool workers of IBM " +
			"cluster " + poolTestClusterID + "; grant it " + poolKubernetesServiceRoles))
	})
	t.Run("a refused removal keeps its report while it waits out DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusForbidden, "E3e8a"))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		refused := f.ready().DeepCopy()
		g.Expect(refused.Message).To(ContainSubstring("(HTTP 403, code E3e8a) while removing the chosen workers w0, w1"))

		// The reconcile that the status patch triggers a second later sends no call and keeps the cause in view.
		f.clock.Step(time.Second)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, MachinePoolIBMAPIErrorReason)))
		g.Expect(f.ready()).To(Equal(refused), "no churn: nothing new is written")
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
	t.Run("the workload cluster down before the call holds", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))), "no RemoveWorker")
		g.Expect(f.draining().Reason).To(Equal(string(ReasonWaitingForWorkloadCluster)))
	})
}

// TestMachinePoolScopeScaleDownFollowsIBM covers the wait after the removal call: CAPIBM follows IBM's listing, sends no
// second call while IBM removes the victims, and gives up on nothing because of time alone (IBM finishes what it accepted).
func TestMachinePoolScopeScaleDownFollowsIBM(t *testing.T) {
	t.Run("one victim deleted, the other still deleting: wait, no second call", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.afterRemoval()
		f.workers = withState(withState(f.workers, WorkerStateDeleted, "w0"), WorkerStateDeleting, "w1")
		f.expect()
		// gomock fails on a RemoveWorker or a ResizeWorkerPool.
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.events()).To(BeEmpty())
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
	// IBM carries out a removal it accepted however long that takes, so time alone never gives one up.
	t.Run("IBM removed nothing for WorkerStuckAfter: the victims stay cordoned and the wait is reported", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.afterRemoval()
		f.pool.Status.Disruption.IBMRequestTime = metav1.NewTime(poolTestNow.Add(-WorkerStuckAfter - time.Minute))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWorkerOperationStuck))))
		g.Expect(f.events()).To(BeEmpty())
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		g.Expect(f.ready().Message).To(ContainSubstring("IBM has not removed the workers 60 minutes after the call"))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("raised replicas after the removal call do not stop the removal", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.afterRemoval()
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w1")
		f.expect()
		// gomock fails on a ResizeWorkerPool: the growth waits until the removal in flight is done.
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
}

func TestMachinePoolScopeScaleDownAborts(t *testing.T) {
	t.Run("replicas raised before the removal call: uncordon and release", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		// A human cordoned w1's Node before the scale-down: CAPIBM's cordon did not flip it, so it stays cordoned.
		node := &corev1.Node{}
		g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: "10.0.0.2"}, node)).To(Succeed())
		node.Spec.Unschedulable = true
		g.Expect(f.workload.Update(context.Background(), node)).To(Succeed())
		f.cordonVictims(false)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.2"}), "only CAPIBM's cordon is reverted")
		g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool workers: the reason " +
			"for the removal went away before the IBM call; uncordoning what CAPIBM cordoned"))
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.draining().Status).To(Equal(metav1.ConditionFalse))
		g.Expect(f.ready().Status).To(Equal(metav1.ConditionTrue))
	})
	t.Run("an abort waits for the workload cluster to uncordon", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.cordonVictims(false)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForWorkloadCluster))))
		g.Expect(f.lease()).NotTo(BeNil(), "the token is kept until the Nodes are uncordoned")
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	})
	t.Run("IBM removes the victims without a CAPIBM call: hold, then end", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w1")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonResizing))), "no ResizeWorkerPool")
		f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
		f.expect()
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("replicas raised before the removal call while IBM removes one victim without a CAPIBM call: that Node "+
		"keeps the cordon until IBM deletes the worker", testScaleDownAbortKeepsCordonOfWorkerIBMRemoves)
}

// testScaleDownAbortKeepsCordonOfWorkerIBMRemoves: the scale-down drains w0 and w1 before its IBM call; IBM starts
// removing w0 without a CAPIBM call (a person's `ibmcloud ks worker rm`, deleting or with IBM's pending "delete"), and
// spec.replicas then goes back up. Only part of the victims is being removed, so DecideDisruptionStep does not hold
// the removal for IBM (decideRemovedOutOfBand) but gives it up (decideTriggerGone). The abort uncordons w1 only: w0's
// Node keeps CAPIBM's cordon, its drain-owner marker and its load-balancer exclusion, so it takes no pod (which IBM's
// delete would stop without eviction or PodDisruptionBudgets) and no load-balancer traffic, and the NodeUncordoned event
// counts w1 alone and names w0. While IBM still removes w0, the removal resumes from w0's marker and holds without a
// call, the cordon kept; once IBM lists w0 deleted it ends.
func testScaleDownAbortKeepsCordonOfWorkerIBMRemoves(t *testing.T) {
	for _, tc := range []struct {
		name     string
		removing func([]kubernetesservice.Worker) []kubernetesservice.Worker
	}{
		{name: "deleting", removing: func(ws []kubernetesservice.Worker) []kubernetesservice.Worker {
			return withState(ws, WorkerStateDeleting, "w0")
		}},
		{name: "with IBM's pending delete", removing: func(ws []kubernetesservice.Worker) []kubernetesservice.Worker {
			return withPendingDelete(ws, "w0")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
			f.cordonVictims(false)
			f.workers = tc.removing(f.workers)
			f.machinePool.Spec.Replicas = ptr.To[int32](4)
			f.expect()
			f.reconcile()
			g.Expect(cordonedFor(t, f.workload, sdNodeName("w0"), f.pool)).To(BeTrue(),
				"w0's Node, which IBM is removing, keeps CAPIBM's cordon, marker and load-balancer exclusion")
			node := &corev1.Node{}
			g.Expect(f.workload.Get(context.Background(), client.ObjectKey{Name: sdNodeName("w1")}, node)).To(Succeed())
			g.Expect(node.Spec.Unschedulable).To(BeFalse(), "w1's Node is uncordoned")
			g.Expect(hasDrainOwner(node, f.pool)).To(BeFalse())
			g.Expect(node.Labels).NotTo(HaveKey(corev1.LabelNodeExcludeBalancers))
			g.Expect(f.events()).To(ConsistOf("Normal NodeUncordoned reverted CAPIBM's cordon of 1 Nodes of pool workers: " +
				"the reason for the removal went away before the IBM call; uncordoning what CAPIBM cordoned (IBM removes " +
				"worker w0 without a CAPIBM call: a person's `ibmcloud ks worker rm` or `ibmcloud ks worker replace`, or " +
				"IBM's autorecovery; its Node keeps CAPIBM's cordon until IBM deletes it)"))
			g.Expect(f.lease()).To(BeNil())
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))

			for range 3 {
				f.clock.Step(time.Minute)
				f.expect()
				g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonResizing))), "no IBM call")
				g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}), "resumed from w0's marker")
				g.Expect(cordonedFor(t, f.workload, sdNodeName("w0"), f.pool)).To(BeTrue())
			}
			g.Expect(f.events()).To(BeEmpty(), "nothing more is uncordoned while IBM removes w0")

			f.workers = withState(f.workers, WorkerStateDeleted, "w0")
			f.clock.Step(time.Minute)
			f.expect()
			g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}), "ended once IBM deleted w0")
			g.Expect(f.lease()).To(BeNil())
		})
	}
}

func TestMachinePoolScopeScaleDownResumes(t *testing.T) {
	t.Run("a drain the Node markers show resumes after a lost status", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.clock.Step(-5 * time.Minute)
		f.cordonVictims(false)
		f.clock.Step(5 * time.Minute)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
		g.Expect(f.pool.Status.Disruption.DrainStartTime.Time).To(Equal(poolTestNow.Add(-5*time.Minute)), "the start comes from the Node markers")
		g.Expect(f.lease()).NotTo(BeNil(), "the token is taken again")
		g.Expect(f.events()).To(BeEmpty(), "a resumed drain is not a new one")
	})
	t.Run("Node markers without a wanted scale-down are reverted", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.cordonVictims(false)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool workers")))
	})
	t.Run("Node markers that would unbalance the zones are reverted and the scale-down is planned anew", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		helper := &drain.Helper{Client: f.workload, Clock: f.clock, EvictionBudget: time.Second, AnnotationPrefix: infrav1.NodeAnnotationPrefix}
		nodes := VictimNodes(readNodes(t, f.workload), poolTestAccount, poolTestClusterID, []string{"w3"})
		g.Expect(helper.Cordon(context.Background(), &nodes[0], drain.CordonOptions{Owner: DrainOwner(f.pool)})).To(Succeed())
		f.expect()
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))

		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	})
	t.Run("a replace in flight comes first", func(t *testing.T) {
		// A removal in flight goes before a scale-down. w3 is a minor behind the control plane and the pool is
		// Automatic, so its replace runs on (machinepool_rollout.go) while the MachinePool asks for fewer workers.
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.workers[3].KubeVersionActual = "1.35.9_1530"
		f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationReplace,
			Phase: infrav1.WorkerDisruptionPhaseDraining, WorkerIDs: []string{"w3"}}
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w3")}), "the scale-down's victims are not touched")
		g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationReplace))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w3"}))
	})
}

func TestMachinePoolScopeScaleDownWithoutVictims(t *testing.T) {
	t.Run("a pool IBM lists no worker of is resized without a drain", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.workers = f.workers[4:]
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).DoAndReturn(
			func(context.Context, string, string, string, int64) error {
				g.Expect(f.persisted).To(HaveLen(1), "lastDisruptionTime is persisted before the call")
				return nil
			})
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
		g.Expect(f.pool.Status.LastDisruptionTime.Time).To(Equal(poolTestNow))
		g.Expect(f.lease()).To(BeNil(), "no token for a resize that removes no worker")

		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonResizing))), "no second call within the settle delay")
	})
	t.Run("a refusal holds", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.workers = f.workers[4:]
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).
			Return(apiError(kubernetesservice.OpResizeWorkerPool, http.StatusBadRequest, ClusterMinimumErrorCode))
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		message := f.ready().Message
		f.clock.Step(time.Minute)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.ready().Message).To(Equal(message))
	})
	t.Run("a 403 keeps its report, unwrapped, while the resize waits out DisruptionSettleDelay", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.workers = f.workers[4:]
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).
			Return(apiError(kubernetesservice.OpResizeWorkerPool, http.StatusForbidden, "E3e8a"))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		refused := f.ready().DeepCopy()
		g.Expect(refused.Reason).To(Equal(MachinePoolIBMAPIErrorReason))
		for _, step := range []time.Duration{time.Second, time.Minute} {
			f.clock.Step(step)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, MachinePoolIBMAPIErrorReason)), "no second call")
			g.Expect(f.ready()).To(Equal(refused), "the gate's prefix never wraps the report")
		}
	})
	for _, tc := range []struct {
		name       string
		modify     func(f *scaleDownFixture)
		wantReason string
	}{
		{name: "the cluster state forbids it", wantReason: string(ReasonWaitingForClusterState),
			modify: func(f *scaleDownFixture) { f.cp.Status.State = "scaled_down" }},
		{name: "IBM's minimum would be broken", wantReason: string(ReasonWaitingForClusterMinimum),
			modify: func(f *scaleDownFixture) { f.workers = nil }},
		{name: "a failed persist", modify: func(f *scaleDownFixture) { f.persistErr = errors.New("conflict") }},
	} {
		t.Run("no resize when "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.workers = f.workers[4:]
			tc.modify(f)
			f.expect()
			outcome := f.reconcile()
			if tc.wantReason == "" {
				g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
				return
			}
			g.Expect(outcome).To(Equal(NotDone(IntervalGuarded, tc.wantReason)))
		})
	}
}

// TestMachinePoolScopeScaleDownCordonsEveryVictimBeforeTheCall: the scale-down of w0 and w1 has drained both Nodes and
// waits for their volumes when w1's Node is registered again (its Node object deleted and created again, which drops
// CAPIBM's cordon, markers and load-balancer label) with no pod on it. The drain check cordons it again before it reads
// it as drained, so both RemoveWorker calls go out with both Nodes cordoned and out of the load balancers' pools, and
// the scheduler cannot place a pod there between the check and the call.
func TestMachinePoolScopeScaleDownCordonsEveryVictimBeforeTheCall(t *testing.T) {
	g := NewWithT(t)
	f := newScaleDownFixture(t, nil)
	f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
	f.cordonVictims(true)
	registerNodeAgain(t, f.workload, sdNodeName("w1"), "w1")
	g.Expect(f.cordoned()).To(Equal([]string{sdNodeName("w0")}))
	f.expect()
	remove := func(_ context.Context, _, _, id string) error {
		g.Expect(cordonedFor(t, f.workload, sdNodeName(id), f.pool)).To(BeTrue(), "%s's Node is cordoned at the call", id)
		return nil
	}
	gomock.InOrder(
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").DoAndReturn(remove),
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1").DoAndReturn(remove),
	)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
	g.Expect(f.calls.count("evict")).To(BeZero(), "no pod to evict")
}

// TestMachinePoolScopeScaleDownDrainLimits covers the MachinePool's drain knobs in a scale-down: a blocking
// PodDisruptionBudget holds the removal until the drain time limit, which then names the pods left; a time limit also
// runs out while the workload cluster is gone; and both exclusions need no workload cluster.
func TestMachinePoolScopeScaleDownDrainLimits(t *testing.T) {
	t.Run("a blocking budget holds the removal until the time limit", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, map[string]error{"web-w0": pdbRefusal()})
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.draining().Reason).To(Equal(string(ReasonDrainBlocked)))
		g.Expect(f.events()).To(ContainElement(HavePrefix("Warning DrainBlocked")))

		f.clock.Step(20 * time.Second)
		f.calls.all()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))), "no removal while a budget blocks")
		g.Expect(f.calls.count("evict apps/web-w0")).To(Equal(1), "the eviction is retried, never forced")
		g.Expect(f.draining().Reason).To(Equal(string(ReasonDrainBlocked)))
		g.Expect(f.events()).To(BeEmpty(), "DrainBlocked is not announced again")

		f.clock.Step(45 * time.Second)
		f.calls.all()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
		g.Expect(f.calls.count("evict")).To(BeZero(), "no eviction after the limit")
		events := f.events()
		g.Expect(events).To(ContainElement(HavePrefix("Warning DrainTimeoutExceeded the drain time limit of 60s")))
		g.Expect(events).To(ContainElement(HavePrefix("Normal DrainCompleted")))

		f.clock.Step(20 * time.Second)
		f.expect()
		gomock.InOrder(
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(nil),
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1").Return(nil),
		)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.events()).To(BeEmpty(), "the timeout is announced once")
	})
	t.Run("a time limit runs out while the workload cluster is gone", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.machinePool.Spec.Template.Spec.Deletion.NodeDrainTimeoutSeconds = ptr.To[int32](60)
		f.machinePool.Spec.Template.Spec.Deletion.NodeVolumeDetachTimeoutSeconds = ptr.To[int32](60)
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Warning DrainTimeoutExceeded the drain time limit of 60s (MachinePool " +
			"spec.template.spec.deletion.nodeDrainTimeoutSeconds) has passed since 2026-11-16T11:50:00Z while the workload cluster is not connected")))
	})
	t.Run("both exclusions need no workload cluster", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.pool.Annotations = map[string]string{clusterv1.ExcludeNodeDrainingAnnotation: "",
			clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation: ""}
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.ready().Message).To(ContainSubstring("the drain is excluded"))
		g.Expect(f.ready().Message).NotTo(ContainSubstring("cordon"), "the drain is excluded: nothing is cordoned")
		g.Expect(f.events()).To(BeEmpty(), "nothing is announced without the workload cluster")
	})
}

func TestMachinePoolScopeMarkedWorkers(t *testing.T) {
	g := NewWithT(t)
	f := newScaleDownFixture(t, nil)
	f.cordonVictims(false)
	scope := f.loadedScope(t)
	view, err := scope.readWorkloadNodes(context.Background())
	g.Expect(err).NotTo(HaveOccurred())
	marked, err := scope.markedWorkers(view, poolTestPoolID, f.workers)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(marked).To(Equal([]string{"w0", "w1"}))
	marked, err = scope.markedWorkers(view, poolTestPoolID, withState(f.workers, WorkerStateDeleted, "w0"))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(marked).To(Equal([]string{"w1"}), "a deleted worker is no victim")
	marked, err = scope.markedWorkers(workloadNodes{}, poolTestPoolID, f.workers)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(marked).To(BeEmpty(), "nothing is known without the workload cluster")
	scope.ControlPlane.Status.ClusterCRN = "not-a-crn"
	_, err = scope.markedWorkers(view, poolTestPoolID, f.workers)
	g.Expect(err).To(HaveOccurred())
}

// addWorker adds a ready worker of the test pool to IBM's listing, with its Node and a pod on that Node.
//
// Parameters:
//   - id is the worker ID.
//   - zone is its zone.
//   - nodeName is the name of its Node.
func (f *scaleDownFixture) addWorker(id, zone, nodeName string) {
	f.t.Helper()
	g := NewWithT(f.t)
	f.workers = append(f.workers, sdWorker(id, poolTestPoolID, zone))
	g.Expect(f.workload.Create(context.Background(), victimNode(nodeName, id))).To(Succeed())
	g.Expect(f.workload.Create(context.Background(), workloadPod("web-"+id, nodeName))).To(Succeed())
}

// TestMachinePoolScopeScaleDownZones checks that the scale-down plans over every zone of IBM's pool, which can be more
// than spec.zones for a hand-made pool the object took over by name, and over an unbalanced zone, which gives fewer
// workers. No zone may keep more workers than the final resize asks for, or IBM's resize would remove one undrained.
func TestMachinePoolScopeScaleDownZones(t *testing.T) {
	t.Run("an adopted pool with a zone more than spec.zones drains the victims of every IBM zone", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2", "us-south-3")
		f.addWorker("w4", "us-south-3", "10.0.0.5")
		f.addWorker("w5", "us-south-3", "10.0.0.6")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1", "w4"}))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2", "10.0.0.5"}))
	})
	t.Run("workers listed only in a zone outside spec.zones are chosen and drained, never resized away undrained", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2", "us-south-3")
		f.workers = f.workers[4:]
		f.addWorker("w4", "us-south-3", "10.0.0.5")
		f.addWorker("w5", "us-south-3", "10.0.0.6")
		f.expect()
		// gomock fails on a RemoveWorker or a ResizeWorkerPool: the chosen worker is drained first.
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4"}))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.5"}))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("an unbalanced pool drains only the zones IBM shrinks", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		// An out-of-band `worker rm` left us-south-2 with w1 only.
		f.workers = withState(f.workers, WorkerStateDeleted, "w3")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "us-south-2's only Node stays schedulable")
	})
}

// TestMachinePoolScopeScaleDownPreCallClusterState checks that the pre-call gate reads the IBM cluster state again: a
// cluster that turns scaled_down or unsupported during a long drain gets no removal call (PoolMutationAllowed).
func TestMachinePoolScopeScaleDownPreCallClusterState(t *testing.T) {
	for _, state := range []string{"scaled_down", "unsupported"} {
		t.Run("no_removal_when_the_cluster_turned_"+state+"_during_the_drain", func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
			f.cordonVictims(true)
			f.cp.Status.State = state
			f.expect()
			// gomock fails on a RemoveWorker.
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterState))))
			g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
			g.Expect(f.ready().Message).To(ContainSubstring(clusterStateMessage(poolTestClusterID, state) +
				"; the drained Nodes stay cordoned"))
			g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
			g.Expect(f.persisted).To(BeEmpty(), "nothing is persisted for a call that is not sent")
		})
	}
}

// TestMachinePoolScopeScaleDownRefusedThenRaised checks that raising spec.replicas after IBM refused the removal gives
// the scale-down up at once (IBM removed no victim, so the Nodes are uncordoned and the token released, as before the
// call), while a call whose outcome is unknown keeps the Nodes cordoned until IBM's listing shows that IBM never took
// it (CallNotTaken), however long that takes.
func TestMachinePoolScopeScaleDownRefusedThenRaised(t *testing.T) {
	refusals := []struct {
		name string
		err  error
		auto bool
	}{
		{name: "E1437", err: apiError(kubernetesservice.OpRemoveWorker, http.StatusBadRequest, ClusterMinimumErrorCode)},
		{name: "autoscaled_403", auto: true, err: &kubernetesservice.APIError{Operation: kubernetesservice.OpRemoveWorker,
			StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."}},
	}
	for _, tc := range refusals {
		t.Run(tc.name+"_then_replicas_raised_uncordons_and_releases", func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
			f.cordonVictims(true)
			f.ibmPool.AutoscaleEnabled = tc.auto
			f.expect()
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(tc.err)
			g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
			f.events()

			f.clock.Step(time.Minute)
			f.machinePool.Spec.Replicas = ptr.To[int32](4)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(Done()))
			g.Expect(f.cordoned()).To(BeEmpty())
			g.Expect(f.lease()).To(BeNil())
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool " +
				"workers: the reason for the removal went away after IBM refused the call of 2026-11-16T12:00:00Z")))
			g.Expect(f.ready().Status).To(Equal(metav1.ConditionTrue))
		})
	}
	t.Run("replicas raised after an unknown answer whose removals IBM's listing does not show: abort", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
		f.events()

		f.clock.Step(10 * time.Minute)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes of pool " +
			"workers: the reason for the removal went away, and IBM's listing shows that IBM never took the call of " +
			"2026-11-16T12:00:00Z")))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})
	t.Run("replicas raised after an unknown answer within DisruptionSettleDelay keep the Nodes cordoned", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))

		f.clock.Step(time.Minute)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.ready().Message).To(ContainSubstring("no second call is made, and the Nodes stay cordoned until IBM has removed the workers"))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), "IBM's listing may not show the call yet")
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("replicas raised after an unknown answer whose removal IBM's listing shows for every victim: wait for IBM however long", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))

		f.clock.Step(2 * WorkerStuckAfter)
		f.workers = withPendingDelete(f.workers, "w0", "w1")
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWorkerOperationStuck))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}), "IBM took the removal and will carry it out")
		g.Expect(f.lease()).NotTo(BeNil())
	})
	t.Run("replicas raised after an unknown answer whose removal IBM's listing shows for one victim: the removal is completed", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusInternalServerError, ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))

		// IBM took w0, so its zone stays short; w1's removal is sent once IBM has settled w0 (rule 1 of the pre-call gate).
		f.clock.Step(2 * WorkerStuckAfter)
		f.workers = withPendingDelete(f.workers, "w0")
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForSettledCluster))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		g.Expect(f.lease()).NotTo(BeNil())
	})
	// The record of a refusal is the WorkerPoolReady condition; whenever it no longer proves that IBM took nothing,
	// the removal waits as for a call IBM may still carry out (fails closed), unless IBM's listing shows that IBM never
	// took a removal (CallNotTaken); a removal IBM took for some victims only is completed (partlyTaken).
	t.Run("E1437_then_replicas_raised_aborts_when_the_record_is_gone_but_no_victim_is_being_removed", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
		f.cordonVictims(true)
		f.expect()
		f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
			Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusBadRequest, ClusterMinimumErrorCode))
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		// The capacity rule of the pre-call gate reports over the refusal record.
		f.clock.Step(DisruptionSettleDelay)
		f.workers = withState(f.workers, "provision_failed", "o0", "o1", "w2", "w3")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
		g.Expect(f.ready().Message).NotTo(ContainSubstring(refusalMessage(ReasonWaitingForClusterMinimum)))
		f.events()

		f.clock.Step(time.Minute)
		f.machinePool.Spec.Replicas = ptr.To[int32](4)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyWorkersNotReadyReason)))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.events()).To(ConsistOf(ContainSubstring("IBM's listing shows that IBM never took the call")))
	})
	notProven := []struct {
		name   string
		modify func(f *scaleDownFixture)
	}{
		{name: "IBM lists a victim as being removed", modify: func(f *scaleDownFixture) {
			f.workers = withPendingDelete(f.workers, "w0")
		}},
	}
	for _, tc := range notProven {
		t.Run("E1437_then_replicas_raised_completes_the_removal_when_"+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach)
			f.cordonVictims(true)
			f.expect()
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").
				Return(apiError(kubernetesservice.OpRemoveWorker, http.StatusBadRequest, ClusterMinimumErrorCode))
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
			tc.modify(f)

			f.clock.Step(time.Minute)
			f.machinePool.Spec.Replicas = ptr.To[int32](4)
			f.expect()
			g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForClusterMinimum))))
			g.Expect(f.ready().Message).To(ContainSubstring(refusalMessage(ReasonWaitingForClusterMinimum)), "the missing removal is sent again")
			g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
			g.Expect(f.lease()).NotTo(BeNil())
		})
	}
}

// TestMachinePoolScopeScaleDownPreexistingRemoval checks that a worker IBM was already removing before the removal call
// is no change of the scale-down (PlanChosenRemoval with the controller's first-seen times): it is not reported as
// unexpected, and the scale-down waits for its own victims only.
func TestMachinePoolScopeScaleDownPreexistingRemoval(t *testing.T) {
	g := NewWithT(t)
	f := newScaleDownFixture(t, nil)
	f.afterRemoval()
	f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w2")
	f.transitionalSince = map[string]time.Time{"w2": poolTestNow.Add(-WorkerStuckAfter - time.Hour)}
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
	g.Expect(f.events()).To(BeEmpty(), "no UnexpectedScaleDownVictim")
	g.Expect(f.ready().Message).NotTo(ContainSubstring("w2"))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
}

// TestMachinePoolScopeScaleDownGuardBlocked checks that a guard failing while a scale-down is in flight does not
// freeze it: before the IBM call it is given up (uncordon, release), after the call it follows IBM, and the guard is
// reported once nothing is in flight, when a disruption token this pool kept is released too. A pool name conflict is
// the exception: no claimant may act, so the removal waits without an IBM call and says so.
func TestMachinePoolScopeScaleDownGuardBlocked(t *testing.T) {
	guards := []struct {
		name       string
		modify     func(f *scaleDownFixture)
		wantReason string
	}{
		{name: "replicas_not_divisible_by_the_zones", wantReason: infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason,
			modify: func(f *scaleDownFixture) { f.machinePool.Spec.Replicas = ptr.To[int32](3) }},
		{name: "zero_replicas_without_AllowZeroReplicaPools", wantReason: infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyZeroReplicasNotSupportedReason,
			modify: func(f *scaleDownFixture) { f.machinePool.Spec.Replicas = ptr.To[int32](0) }},
	}
	for _, tc := range guards {
		t.Run(tc.name+"_before_the_call_uncordons_and_releases", func(t *testing.T) {
			g := NewWithT(t)
			f := newScaleDownFixture(t, nil)
			f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
			f.cordonVictims(false)
			tc.modify(f)
			f.expect()
			outcome := f.reconcile()
			g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
			g.Expect(outcome.Reason).To(Equal(tc.wantReason))
			g.Expect(f.cordoned()).To(BeEmpty())
			g.Expect(f.lease()).To(BeNil())
			g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
			g.Expect(f.draining().Status).To(Equal(metav1.ConditionFalse))
			g.Expect(f.ready().Reason).To(Equal(tc.wantReason))
			g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes")))
		})
	}
	t.Run("after the call the removal follows IBM to its end, the final resize included, then the guard is reported", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.afterRemoval()
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.workers = withState(f.workers, WorkerStateDeleting, "w0", "w1")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
		g.Expect(f.ready().Message).To(ContainSubstring("replicas=3 is not a multiple of 2 zones"), "the guard is named")

		// IBM removed the victims: the resize to the size the zones hold ends the removal IBM carried out. It neither adds
		// nor removes a worker and does not follow the MachinePool's invalid size, so the guard does not stop it; without
		// it the pool would keep auto-rebalance off in both zones.
		f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonResizing))))
		g.Expect(f.lease()).NotTo(BeNil(), "the token is held until IBM's pool shows the size")

		f.ibmPool = ibmPool("workers", 1, "us-south-1", "us-south-2")
		f.expect()
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.lease()).To(BeNil())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.ready().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason))
		g.Expect(f.ready().Message).NotTo(ContainSubstring("; replicas=3"), "the guard is not named twice")
	})
	t.Run("the Node markers of a lost status are reverted too", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.cordonVictims(false)
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal NodeUncordoned reverted CAPIBM's cordon of 2 Nodes")))
	})
	t.Run("without a scale-down in flight the guard is reported at once", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Terminal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason,
			"replicas=3 is not a multiple of 2 zones; use 2 or 4 (IBM sizes worker pools per zone)")))
		g.Expect(f.calls.all()).To(Equal([]string{"list nodes"}), "only the Nodes are read, for this pool's markers")
	})
	t.Run("a pool name conflict makes no IBM call and says that the removal waits", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseDraining)
		f.cordonVictims(false)
		f.others = append(f.others, poolObject("twin", "workers"))
		// gomock fails on any IBM call.
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.ready().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyPoolNameConflictReason))
		g.Expect(f.ready().Message).To(ContainSubstring("the ScaleDown removal of this pool is in flight; while the conflict lasts"))
		g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1", "10.0.0.2"}))
	})
	t.Run("without_a_scale-down_in_flight_a_token_this_pool_kept_is_released", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		// The token was taken for a removal that recorded nothing: its first cordon failed, then the replicas changed.
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.lease()).To(BeNil())
	})
}

// TestMachinePoolScopeScaleDownReleasesAnIdleToken checks the sizing paths of a pool that run no removal (a resize
// without victims, a growth): a token this pool took for a removal that recorded nothing (its first cordon failed, or
// the controller stopped right after the Lease create) is released there, or every other pool of the Cluster would wait
// for it until a human deleted the Lease. Without the workload cluster this pool's drain-owner markers cannot be read,
// so the token is kept.
func TestMachinePoolScopeScaleDownReleasesAnIdleToken(t *testing.T) {
	t.Run("a_resize_without_victims_releases_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.workers = f.workers[4:]
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("a_growth_releases_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
		g.Expect(f.lease()).To(BeNil())
	})
	t.Run("another_pool's_token_is_kept", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		other := poolObject("other", "other")
		f.others = append(f.others, other, heldLease(DisruptionTokenHolder(other)))
		f.workers = f.workers[4:]
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(1)).Return(nil)
		f.reconcile()
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(other))))
	})
	t.Run("without_the_workload_cluster_it_is_kept", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.machinePool.Spec.Replicas = ptr.To[int32](3)
		f.expect()
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	})
}

// TestScaleDownRunner checks how the scale-down parameterises the removal runner it shares with the pool deletion
// (removal_runner.go): its operation and victims, the cluster state the control plane observed, the removal of the
// victims by name, and its refusal record on WorkerPoolReady with refusalMessage. The scale-down's flow tests cover the
// steps themselves.
func TestScaleDownRunner(t *testing.T) {
	newScaleDown := func(f *scaleDownFixture, desired int64) *scaleDown {
		f.t.Helper()
		scope := f.scope()
		scope.ControlPlane, scope.InfraCluster = f.cp, f.infra
		sd, err := scope.newScaleDown(scaleDownInput{clients: &poolClients{kubernetes: f.ibm}, pool: &f.ibmPool, workers: f.workers,
			desired: desired, workload: workloadNodes{client: f.workload, nodes: readNodes(f.t, f.workload)}})
		NewWithT(f.t).Expect(err).NotTo(HaveOccurred())
		return sd
	}
	t.Run("a planned scale-down runs on the plan's victims and removes them by name", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.cp.Status.State = "unavailable"
		sd := newScaleDown(f, 1)
		runner := sd.runner
		g.Expect(runner.operation).To(Equal(infrav1.WorkerDisruptionOperationScaleDown))
		g.Expect(runner.victims).To(Equal(sd.plan.Victims))
		g.Expect(runner.victims).To(HaveLen(2))
		g.Expect(runner.victimNodes).To(HaveLen(2))
		g.Expect(runner.clusterState).To(Equal("unavailable"))
		g.Expect(runner.clusterStateCheck().Allowed).To(BeTrue(), "a shrink is allowed on an unavailable cluster")
		g.Expect(runner.drain).NotTo(BeNil())
		g.Expect(runner.call.op).To(Equal(kubernetesservice.OpRemoveWorker))
		g.Expect(runner.call.action).To(Equal("removing the chosen workers w0, w1 of worker pool workers of IBM cluster " + poolTestClusterID))
		gomock.InOrder(
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").Return(nil),
			f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1").Return(nil),
		)
		g.Expect(runner.call.send(context.Background())).To(Succeed())
		resize := sd.resizeCall(1)
		g.Expect(resize.op).To(Equal(kubernetesservice.OpResizeWorkerPool))
		g.Expect(resize.action).To(Equal("shrinking worker pool workers of IBM cluster " + poolTestClusterID + " to 1 workers per zone"))
		g.Expect(runner.refusal.condition).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition))
		g.Expect(runner.refusal.status).To(Equal(metav1.ConditionFalse))
		g.Expect(runner.refusal.message(ReasonWaitingForClusterMinimum)).To(Equal(refusalMessage(ReasonWaitingForClusterMinimum)))
	})
	t.Run("the refusal record needs refusalMessage", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		sd := newScaleDown(f, 1)
		ready := metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition, Status: metav1.ConditionFalse,
			Reason: string(ReasonWaitingForClusterMinimum), Message: "scale-down of pool workers removing workers w0, w1: the cluster has " +
				"4 ready workers; removing 2 would leave 2, below IBM's minimum"}
		f.pool.Status.Conditions = []metav1.Condition{ready}
		g.Expect(sd.runner.recordedRefusal()).To(BeEmpty(), "the pre-call gate's capacity hold is no refusal")
		f.pool.Status.Conditions[0].Message = "scale-down of pool workers removing workers w0, w1: " + refusalMessage(ReasonWaitingForClusterMinimum)
		g.Expect(sd.runner.recordedRefusal()).To(Equal(ReasonWaitingForClusterMinimum))
	})
	t.Run("a resize without victims has a runner too, for its gate and its call", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.workers = withState(f.workers, WorkerStateDeleted, "w2", "w3")
		sd := newScaleDown(f, 1)
		g.Expect(sd.plan.Victims).To(BeEmpty())
		g.Expect(sd.runner).NotTo(BeNil())
		g.Expect(sd.runner.victims).To(BeEmpty())
		g.Expect(sd.token).To(BeNil(), "no token without victims")
	})
	t.Run("once every victim is removed, the runner's call is the final resize, with its own refusal record", func(t *testing.T) {
		g := NewWithT(t)
		f := newScaleDownFixture(t, nil)
		f.inPhase(infrav1.WorkerDisruptionPhaseWaitingForRemoval)
		f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
		sd := newScaleDown(f, 1)
		g.Expect(sd.chosen.Progress).To(Equal(RemovalProgress{Removing: true, Removed: true}))
		g.Expect(sd.runner.call.op).To(Equal(kubernetesservice.OpResizeWorkerPool))
		g.Expect(sd.runner.call.action).To(Equal(sd.resizeCall(1).action), "refusalHold finds IBM's answer to the resize by it")
		g.Expect(sd.runner.refusal.message(ReasonWaitingForClusterMinimum)).To(Equal(settleRefusalMessage(ReasonWaitingForClusterMinimum)))
	})
}
