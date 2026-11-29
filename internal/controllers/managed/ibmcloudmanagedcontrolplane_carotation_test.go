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

	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// The CA rotation tests run Reconcile of a bound, initialized control plane through the CA rotation step
// (ControlPlaneScope.reconcileCARotation, DecideCARotation), with the user-provided kubeconfig Secret of the control
// plane version tests, so that the kubeconfig step makes no IBM call: every IBM call a test sees is the GetCluster of
// the binding, the upgrade path read of the control plane version step, or a call of the CA rotation step, and gomock
// fails a test on every call it does not expect. IBM's steps follow the live rotation of 2026-11-26 (create about 33
// minutes, rotate about 34), moved to the fake clock. The pool side, which replaces the workers, runs in the flow test
// (crosscutting_test.go); here a pool's status.caRotation is written by the test.

// caTestRotateAfter is spec.certificateAuthority.rotateAfter of the CA rotation tests: an hour after the cluster's
// creation, so the cluster's CA is older and the request is not satisfied.
var caTestRotateAfter = cpTestStart.Add(time.Hour)

// caTestPoolID is the IBM pool of the test's IBMCloudManagedMachinePool.
const caTestPoolID = cpIKSClusterID + "-a1b2c3d"

// ibmDate formats t in the layout of IBM's caCertRotationStatus dates ("2026-11-26T00:18:14+0000").
func ibmDate(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05-0700")
}

// caTestCreateStep is how long the test's IBM create step takes (33 minutes, as on IKS on 2026-11-26). The cutoff of
// the worker replacement is the step's end, because IBM's Effc1 check counted a worker created during the step
// (observed on IBM Cloud 2026-11-29; managed.CARotationReplaceWorkersCutoff).
const caTestCreateStep = 33 * time.Minute

// caReady returns the test's IBM cluster in ready_for_rotation for a create step that began at start.
func caReady(start time.Time) *kubernetesservice.Cluster {
	return caStep("ready_for_rotation", start, start.Add(caTestCreateStep))
}

// caTestListing returns the record of IBM's listing of the cluster's workers that the control plane took a second after
// IBM began the create step at start (status.certificateAuthority.rotation.workers), so that a test of a later step does
// not list them again.
func caTestListing(start time.Time) controlplanev1.CertificateAuthorityRotationWorkers {
	return controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(start.Add(time.Second)),
		Step: managedscope.CARotationStatusCreateInProgress, IDs: []string{cpIKSClusterID + "-w1"}}
}

// caStep returns the test's IBM cluster in a CA rotation step, with the dates IBM sets for it, and masterState as IBM
// reported it during the step (updating while IBM works, deployed otherwise).
//
// Parameters:
//   - status is IBM's caCertRotationStatus.status.
//   - trigger and completed are its actionTriggerDate and actionCompletedDate; the zero time leaves a date empty.
func caStep(status string, trigger, completed time.Time) *kubernetesservice.Cluster {
	c := cpCluster("normal")
	c.CARotationStatus = status
	if !trigger.IsZero() {
		c.CARotationTriggerDate = ibmDate(trigger)
	}
	if !completed.IsZero() {
		c.CARotationCompletedDate = ibmDate(completed)
	}
	if status == "create_in_progress" || status == "rotating" {
		c.ControlPlaneState, c.ControlPlaneStatus = "updating", "Refresh in progress."
	}
	return c
}

// newCARotationFixture returns the fixture of a bound, initialized control plane that asks for a CA rotation after
// caTestRotateAfter, with one IBMCloudManagedMachinePool of IBM pool caTestPoolID, and the read of IBM's upgrade path
// allowed at any time. setup changes the objects first.
func newCARotationFixture(t *testing.T, setup func(objs *cpObjects)) *cpFixture {
	t.Helper()
	f := newControlPlaneFixture(t, "1.36", func(objs *cpObjects) {
		objs.cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(caTestRotateAfter)
		// The pool keeps the Automatic policy, so that CAPIBM replaces its workers for the rotation itself; a Manual pool
		// waits for its owner's spec.rollout.after (testCARotationWaitsForAManualPool).
		objs.extra = append(objs.extra, &infrav1.IBMCloudManagedMachinePool{
			ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: cpTestName + "-default",
				Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
			Spec: infrav1.IBMCloudManagedMachinePoolSpec{PoolName: "default", Flavor: "cx2.2x4", Zones: []infrav1.WorkerPoolZone{{Name: "us-south-1"}},
				WorkerUpdates: infrav1.WorkerUpdatesSpec{Policy: infrav1.WorkerUpdatePolicyAutomatic}, Rollout: inPlaceRollout()},
			Status: infrav1.IBMCloudManagedMachinePoolStatus{PoolID: caTestPoolID},
		})
		if setup != nil {
			setup(objs)
		}
	})
	f.allowUpgrades(controlPlaneTestUpgrades())
	return f
}

// caIBMPools is IBM's pool list of the test cluster: the managed pool "default" with two workers, and the pools extra.
func caIBMPools(extra ...kubernetesservice.WorkerPool) []kubernetesservice.WorkerPool {
	return append([]kubernetesservice.WorkerPool{{ID: caTestPoolID, Name: "default", SizePerZone: 2,
		Zones: []kubernetesservice.WorkerPoolZone{{ID: "us-south-1", WorkerCount: 2}}}}, extra...)
}

// expectPools expects one ListWorkerPools of the bound cluster, answered with pools.
func (f *cpFixture) expectPools(pools []kubernetesservice.WorkerPool) *gomock.Call {
	return f.kube.EXPECT().ListWorkerPools(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(pools, nil)
}

// setPoolCARotation writes the test pool's status.caRotation, as the pool controller does.
func (f *cpFixture) setPoolCARotation(cutoff time.Time, left int32) {
	f.t.Helper()
	g := NewWithT(f.t)
	pool := &infrav1.IBMCloudManagedMachinePool{}
	g.Expect(f.client.Get(ctx, types.NamespacedName{Namespace: cpTestNamespace, Name: cpTestName + "-default"}, pool)).To(Succeed())
	pool.Status.CARotation = infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(cutoff), WorkersToReplace: ptr.To(left)}
	g.Expect(f.client.Status().Update(ctx, pool)).To(Succeed())
}

// caCondition returns the persisted CertificateAuthorityUpToDate condition, checking its status and reason.
func (f *cpFixture) caCondition(g Gomega, status metav1.ConditionStatus, reason string) *metav1.Condition {
	return expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition, status, reason)
}

// caEvents returns the events of a CA rotation emitted so far.
func (f *cpFixture) caEvents() []string {
	var ca []string
	for _, event := range f.events() {
		if strings.Contains(event, " CARotation") {
			ca = append(ca, event)
		}
	}
	return ca
}

func TestControlPlaneCARotation(t *testing.T) {
	t.Run("drives_a_rotation_through_IBM_s_steps_with_one_createCA_and_one_rotateCACert", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		start := caTestRotateAfter.Add(time.Minute)
		// The cutoff is the end of IBM's create step, caTestCreateStep after its trigger (CARotationReplaceWorkersCutoff).
		createEnd := start.Add(caTestCreateStep)
		cutoff := createEnd
		rotate := createEnd.Add(40 * time.Minute)

		// The request: the record is on the API server before createCA goes out.
		f.clock.SetTime(start)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) error {
				record := f.controlPlane().Status.CertificateAuthority.Rotation
				if !record.CreateRequestTime.Time.Equal(start) || record.CreateAttempts != 1 {
					t.Errorf("CreateCA was called before the request was recorded: %+v", record)
				}
				return nil
			}))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 66*time.Second)
		f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority")
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationCreateRequested IBM took the request CreateCA")))
		record := f.controlPlane().Status.CertificateAuthority.Rotation
		g.Expect(record.RequestedAfter.Time).To(BeTemporally("==", caTestRotateAfter))

		// IBM creates the new CA (masterState updating for the whole step): CAPIBM records its start and polls every minute.
		f.clock.SetTime(start.Add(time.Minute))
		gomock.InOrder(f.expectObserve(caStep("create_in_progress", start, time.Time{})), f.expectWorkers(controlPlaneTestWorkers("1.36.5_1540")))
		result, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 66*time.Second)
		condition := f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority")
		g.Expect(condition.Message).To(ContainSubstring("IBM is creating a new CA for cluster iksclusterid00000001 since"))
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.StartTime.Time).To(BeTemporally("==", start))
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)

		// IBM waits for the workers: the cutoff is recorded and the pools are asked; one still has workers to replace.
		f.clock.SetTime(createEnd.Add(3 * time.Minute))
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()))
		result, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 330*time.Second)
		condition = f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers")
		g.Expect(condition.Message).To(ContainSubstring("left: " + cpTestName + "-default: not counted yet"))
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore.Time).To(BeTemporally("==", cutoff))

		// A control plane update requested meanwhile waits for the rotation (row 4 of the control plane version step).
		cp := f.controlPlane()
		cp.Spec.Version = "1.37"
		g.Expect(f.client.Update(ctx, cp)).To(Succeed())
		f.setPoolCARotation(cutoff, 1)
		f.clock.SetTime(createEnd.Add(15 * time.Minute))
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers").Message).To(ContainSubstring(cpTestName + "-default: 1 worker"))
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason))
		g.Expect(upToDate.Message).To(ContainSubstring("the workers are replaced (by CAPIBM in pools whose spec.workerUpdates.policy " +
			"is Automatic, by the pool's spec.rollout.after in Manual pools), and then CAPIBM rotates"))

		// Every pool done: one rotateCACert, recorded before it goes out.
		f.setPoolCARotation(cutoff, 0)
		f.clock.SetTime(rotate)
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).DoAndReturn(func(context.Context, string, string) error {
				if sent := f.controlPlane().Status.CertificateAuthority.Rotation.RotateRequestTime; !sent.Time.Equal(rotate) {
					t.Errorf("RotateCACertificate was called before the request was recorded: %s", sent)
				}
				return nil
			}))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "RotatingCertificateAuthority")
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationRotateRequested IBM took the request RotateCACertificate")))

		// The reconcile the status write starts sees IBM's old answer once more: nothing is sent again.
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())

		// IBM rotates, then completes: True, one completion event, nothing more is sent.
		f.clock.SetTime(rotate.Add(time.Minute))
		f.expectObserve(caStep("rotating", rotate, time.Time{}))
		result, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 66*time.Second)
		f.caCondition(g, metav1.ConditionFalse, "RotatingCertificateAuthority")

		completed := rotate.Add(34 * time.Minute)
		for _, after := range []time.Duration{3 * time.Minute, time.Hour} {
			f.clock.SetTime(completed.Add(after))
			f.expectObserve(caStep("rotation_complete", rotate, completed))
			f.kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(controlPlaneTestWorkers("1.36.5_1540"), nil).MaxTimes(1)
			f.kube.EXPECT().UpdateControlPlaneVersion(gomock.Any(), cpIKSClusterID, testResourceGroupID, "1.37").Return(nil).MaxTimes(1)
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
		}
		condition = f.caCondition(g, metav1.ConditionTrue, "RotationComplete")
		g.Expect(condition.Message).To(ContainSubstring("whose new CA was created from"))
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CompletionTime.Time).To(BeTemporally("==", completed))
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationCompleted IBM completed the CA rotation of cluster")))
	})

	t.Run("a_Manual_pool_waits_for_its_owner's_rollout.after,_which_lets_the_rotation_go_on", testCARotationWaitsForAManualPool)

	t.Run("Effc1_waits_five_minutes_names_the_unmanaged_pools_and_warns_once", func(t *testing.T) {
		g := NewWithT(t)
		start := caTestRotateAfter.Add(time.Minute)
		// The cutoff is the end of IBM's create step, caTestCreateStep after its trigger (CARotationReplaceWorkersCutoff).
		createEnd := start.Add(caTestCreateStep)
		cutoff := createEnd
		f := newCARotationFixture(t, func(objs *cpObjects) {
			objs.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{
				RequestedAfter: metav1.NewTime(caTestRotateAfter), StartTime: metav1.NewTime(start), Step: "ready_for_rotation",
				Workers: caTestListing(start)}
		})
		f.setPoolCARotation(cutoff, 0)
		legacy := kubernetesservice.WorkerPool{ID: cpIKSClusterID + "-legacy0", Name: "legacy", SizePerZone: 1,
			Zones: []kubernetesservice.WorkerPoolZone{{ID: "us-south-1", WorkerCount: 1}}}
		ready := caReady(start)
		effc1 := &kubernetesservice.APIError{Operation: kubernetesservice.OpRotateCACertificate, StatusCode: http.StatusBadRequest,
			Code: "Effc1", Description: "Before you can start this operation, update or reload the classic cluster's worker nodes, " +
				"or replace the VPC cluster worker nodes.", IncidentID: "incident-effc1"}

		f.clock.SetTime(createEnd.Add(time.Hour))
		gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools(legacy)),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(effc1))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForUnmanagedWorkers")
		g.Expect(condition.Message).To(ContainSubstring("(IBM code Effc1): \"Before you can start this operation"))
		g.Expect(condition.Message).To(ContainSubstring("IBM pools no IBMCloudManagedMachinePool manages: legacy (1 worker)"))
		g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Warning CARotationUnmanagedWorkers IBM cluster iksclusterid00000001 has " +
			"IBM pools no IBMCloudManagedMachinePool manages: legacy (1 worker)")))

		// Within five minutes nothing is sent, whatever starts the reconcile, and the condition stays.
		for _, after := range []time.Duration{time.Second, time.Minute, 4*time.Minute + 59*time.Second} {
			f.clock.SetTime(createEnd.Add(time.Hour).Add(after))
			gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools(legacy)))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForUnmanagedWorkers").Message).To(Equal(condition.Message))
		}
		g.Expect(f.caEvents()).To(BeEmpty(), "the warning is emitted once per rotation")

		// After five minutes the rotate goes out again; the owner has replaced the legacy workers meanwhile.
		f.clock.SetTime(createEnd.Add(time.Hour + caRotateRetryForTest))
		gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools(legacy)),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "RotatingCertificateAuthority")
	})

	t.Run("a_403_to_createCA_is_RotationRefused_and_held_for_an_hour", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusForbidden, "E0033")))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		condition := f.caCondition(g, metav1.ConditionFalse, "RotationRefused")
		g.Expect(condition.Message).To(ContainSubstring("with HTTP 403 (IBM code E0033): the credentials of"))
		g.Expect(condition.Message).To(ContainSubstring("CAPIBM asks again at " + at.Add(time.Hour).UTC().Format(time.RFC3339)))
		expectRequeueWithin(g, result, 5*time.Minute+30*time.Second)
		g.Expect(f.caEvents()).To(BeEmpty())

		for _, after := range []time.Duration{time.Second, 10 * time.Minute, 59 * time.Minute} {
			f.clock.SetTime(at.Add(after))
			f.expectObserve(cpCluster("normal"))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			f.caCondition(g, metav1.ConditionFalse, "RotationRefused")
		}
		f.clock.SetTime(at.Add(time.Hour))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
	})

	// The refusal's message promises "or after a change of the spec": a change within the create grace sends the request
	// at once, because the grace protects only a request IBM may have taken, and IBM refused this one.
	t.Run("a_spec_change_after_a_403_to_createCA_sends_the_request_at_once_also_within_the_grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusForbidden, "E0033")))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		refusal := f.caCondition(g, metav1.ConditionFalse, "RotationRefused")
		g.Expect(refusal.Message).To(HaveSuffix("CAPIBM asks again at " + bindingTimeForTest(at.Add(time.Hour)) + " or after a change of the spec"))

		// Without a change of the spec the refusal holds, also within the grace.
		f.clock.SetTime(at.Add(time.Minute))
		f.expectObserve(cpCluster("normal")) // no CreateCA
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "RotationRefused").Message).To(Equal(refusal.Message))

		// A spec change raises metadata.generation (the fake client does not, so the test does), for example after the
		// owner granted the role: two minutes after the refused request, well within the ten-minute grace.
		cp := f.controlPlane()
		cp.Generation++
		g.Expect(f.client.Update(ctx, cp)).To(Succeed())
		f.clock.SetTime(at.Add(2 * time.Minute))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		record := f.controlPlane().Status.CertificateAuthority.Rotation
		g.Expect(record.CreateAttempts).To(Equal(int32(2)))
		g.Expect(record.CreateRequestTime.Time).To(BeTemporally("==", at.Add(2*time.Minute)))
		condition := f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority")
		g.Expect(condition.Message).To(ContainSubstring("(attempt 2)"))
		g.Expect(condition.Message).NotTo(ContainSubstring("does not show"), "IBM refused the request; it is not in flight")
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationCreateRequested IBM took the request CreateCA")))
	})

	t.Run("a_lost_createCA_answer_is_not_sent_again_within_the_grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusInternalServerError, "")))
		_, err := f.reconcile()
		g.Expect(err).To(HaveOccurred(), "a 5xx goes to controller-runtime's backoff")
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(1)))

		f.clock.SetTime(at.Add(9 * time.Minute))
		f.expectObserve(cpCluster("normal"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority").Message).To(ContainSubstring("IBM does not show the create step yet"))

		f.clock.SetTime(at.Add(10 * time.Minute))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
	})

	t.Run("a_failed_status_write_sends_no_createCA", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
		f.failStatusPatch = func(body string) bool { return strings.Contains(body, "createRequestTime") }
		f.expectObserve(cpCluster("normal"))
		_, err := f.reconcile()
		g.Expect(err).To(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateRequestTime.IsZero()).To(BeTrue())
	})

	t.Run("a_control_plane_update_in_flight_goes_first", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
		pending := cpCluster("normal")
		pending.ControlPlaneKubeVersion, pending.TargetVersion = "1.36.5_1537 --> 1.37.1_1549 (pending)", "1.37.1_1549"
		f.expectObserve(pending)
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForVersionUpdate").Message).To(ContainSubstring("IBM is updating the control plane"))
	})

	t.Run("a_future_rotateAfter_schedules_and_requeues_at_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		f.clock.SetTime(caTestRotateAfter.Add(-3 * time.Minute))
		f.expectObserve(cpCluster("normal"))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionTrue, "RotationScheduled")
		expectRequeueWithin(g, result, 3*time.Minute+20*time.Second)
	})

	t.Run("rotateAfter_removed_mid_rotation_sends_nothing_and_names_the_field", func(t *testing.T) {
		g := NewWithT(t)
		start := caTestRotateAfter.Add(time.Minute)
		f := newCARotationFixture(t, func(objs *cpObjects) {
			objs.cp.Spec.CertificateAuthority = controlplanev1.CertificateAuthoritySpec{}
		})
		f.setPoolCARotation(start.Add(33*time.Minute), 0)
		f.clock.SetTime(start.Add(time.Hour))
		f.expectObserve(caStep("ready_for_rotation", start, start.Add(33*time.Minute)))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		condition := f.caCondition(g, metav1.ConditionTrue, "NoRotationRequested")
		g.Expect(condition.Message).To(ContainSubstring("set spec.certificateAuthority.rotateAfter to " + start.UTC().Format(time.RFC3339)))
		g.Expect(conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition)).NotTo(BeNil())
	})

	t.Run("an_unknown_status_sends_nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
		f.expectObserve(caStep("rotation_paused", caTestRotateAfter, time.Time{}))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionUnknown, "UnknownRotationStatus")
	})
}

// caReadyFixture returns the fixture of a rotation IBM shows in ready_for_rotation, with the CA record still at IBM's
// create step and CreatingCertificateAuthority current, as the reconcile that first sees ready_for_rotation finds them,
// and the clock an hour after the create step ended. It returns the fixture, the start and the cutoff.
func caReadyFixture(t *testing.T) (*cpFixture, time.Time, time.Time) {
	t.Helper()
	start := caTestRotateAfter.Add(time.Minute)
	// The cutoff is the end of IBM's create step, caTestCreateStep after its trigger (CARotationReplaceWorkersCutoff).
	createEnd := start.Add(caTestCreateStep)
	cutoff := createEnd
	f := newCARotationFixture(t, func(objs *cpObjects) {
		objs.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{
			RequestedAfter: metav1.NewTime(caTestRotateAfter), StartTime: metav1.NewTime(start), CreateRequestTime: metav1.NewTime(start),
			CreateAttempts: 1, Step: managedscope.CARotationStatusCreateInProgress, Workers: caTestListing(start)}
		objs.cp.Status.Conditions = append(objs.cp.Status.Conditions, metav1.Condition{
			Type: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition, Status: metav1.ConditionFalse,
			Reason:  controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason,
			Message: "IBM is creating a new CA", LastTransitionTime: metav1.NewTime(start), ObservedGeneration: controlPlaneTestGeneration})
	})
	f.clock.SetTime(createEnd.Add(time.Hour))
	return f, start, cutoff
}

// caTestA0006 is IBM's live answer to the createCA of 2026-11-27T20:57:02Z for an existing cluster (kubernetesservice
// testdata/error-A0006-createCA-no-resource-group.json; incident ID scrubbed), as an answer to op.
func caTestA0006(op kubernetesservice.Operation) error {
	return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusNotFound, Code: "A0006",
		Description: "The specified cluster could not be found. If applicable, make sure that you target the correct resource " +
			"group or region.", IncidentID: "00000000-0000-4000-8000-0000000000f8"}
}

// TestControlPlaneCARotationCallFailures covers the answers of IBM that are no acceptance and no refusal for an hour,
// and a failed pool listing. IBM's 404 to a CA request while the reconcile's GetCluster finds the cluster (the live
// A0006 of 2026-11-27) reaches CertificateAuthorityUpToDate with IBM's status, code and description, stays there for the
// request's hold (ten minutes for createCA, five for rotateCACert) whatever IBM reports in between, and the request goes
// out again when the hold ends. A 401 rebuilds the identity's authenticator, a 429 waits for Retry-After and a 4xx
// without a row (405) goes to controller-runtime's backoff (the common handling, caCallFailed), and their answers reach
// the condition too. A refusal of the rotate names the IBM pools no IBMCloudManagedMachinePool manages, so the Warning
// about them is emitted once. None of them sends the request again within its hold, because the request was on record
// before it went out. A failed ListWorkerPools sends no rotate but still
// records IBM's step and the cutoff, which the pools read, and says what failed when IBM's answer is definitive.
func TestControlPlaneCARotationCallFailures(t *testing.T) {
	t.Run("a_401_to_createCA_rebuilds_the_authenticator_reaches_the_condition_and_is_not_sent_again_within_the_grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusUnauthorized, "")))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		g.Expect(f.builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
		record := f.controlPlane().Status.CertificateAuthority.Rotation
		g.Expect(record.CreateAttempts).To(Equal(int32(1)), "the request stays on record")
		g.Expect(record.CreateRequestTime.Time).To(BeTemporally("==", at))
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(ContainSubstring("IBM Cloud rejected the credentials of the CAPIBM controller identity with " +
			"HTTP 401 while asking for a new CA of IBM cluster iksclusterid00000001; IBM took nothing; CAPIBM rebuilds its " +
			"authenticator and asks again at " + bindingTimeForTest(at.Add(10*time.Minute))))
		g.Expect(f.caEvents()).To(BeEmpty(), "IBM took nothing")

		f.clock.SetTime(at.Add(5 * time.Minute))
		f.expectObserve(cpCluster("normal")) // no CreateCA within the grace
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message), "IBM's answer stays")
	})

	t.Run("IBM_s_404_A0006_to_createCA_while_GetCluster_finds_the_cluster_reaches_the_condition_and_is_sent_again_after_the_grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(caTestA0006(kubernetesservice.OpCreateCA)))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(Equal("IBM Cloud answered CAPIBM's request asking for a new CA of IBM cluster " +
			"iksclusterid00000001 with HTTP 404 (IBM code A0006, \"The specified cluster could not be found. If applicable, make " +
			"sure that you target the correct resource group or region.\"), although GetCluster found the cluster in resource " +
			"group " + testResourceGroupID + " a moment before and the request targeted that resource group; IBM took nothing, " +
			"and CAPIBM asks again at " + bindingTimeForTest(at.Add(10*time.Minute)) + " (a cluster that is gone is reported by " +
			"IBMClusterProvisioned)"))
		g.Expect(f.builder.invalidated).To(BeEmpty())
		g.Expect(f.caEvents()).To(BeEmpty(), "IBM took nothing")
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(1)))
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedReason)

		// Within the grace nothing is sent and IBM's answer stays, also while IBM refreshes the control plane for
		// another change.
		refreshing := cpCluster("normal")
		refreshing.ControlPlaneState, refreshing.ControlPlaneStatus = "updating", "Refresh in progress."
		for _, step := range []struct {
			after   time.Duration
			cluster *kubernetesservice.Cluster
		}{{time.Second, cpCluster("normal")}, {3 * time.Minute, refreshing}, {9*time.Minute + 59*time.Second, cpCluster("normal")}} {
			f.clock.SetTime(at.Add(step.after))
			f.expectObserve(step.cluster) // no CreateCA
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message),
				"IBM's answer stays %s after the request", step.after)
		}

		// When the grace ends, the request goes out again; IBM takes it.
		f.clock.SetTime(at.Add(10 * time.Minute))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority").Message).To(ContainSubstring("(attempt 2)"))
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationCreateRequested IBM took the request CreateCA")))
	})

	t.Run("IBM_s_404_to_rotateCACert_reaches_the_condition_and_is_sent_again_after_five_minutes", func(t *testing.T) {
		g := NewWithT(t)
		f, start, cutoff := caReadyFixture(t)
		f.setPoolCARotation(cutoff, 0)
		at := f.clock.Now()
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(
				ibmError(kubernetesservice.OpRotateCACertificate, http.StatusNotFound, "G0004")))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(HavePrefix("IBM Cloud answered CAPIBM's request asking to rotate IBM cluster " +
			"iksclusterid00000001 to its new CA with HTTP 404 (IBM code G0004), although GetCluster found the cluster"))
		g.Expect(condition.Message).To(ContainSubstring("CAPIBM asks again at " + bindingTimeForTest(at.Add(caRotateRetryForTest))))
		g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
		g.Expect(f.caEvents()).To(BeEmpty())

		f.clock.SetTime(at.Add(4 * time.Minute))
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools())) // no rotate
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message))

		f.clock.SetTime(at.Add(caRotateRetryForTest))
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "RotatingCertificateAuthority")
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationRotateRequested")))
	})

	t.Run("a_429_to_rotateCACert_waits_for_Retry-After_reaches_the_condition_and_sends_no_second_rotate", func(t *testing.T) {
		g := NewWithT(t)
		f, start, cutoff := caReadyFixture(t)
		createEnd := start.Add(caTestCreateStep)
		f.setPoolCARotation(cutoff, 0)
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools()),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.APIError{
				Operation: kubernetesservice.OpRotateCACertificate, StatusCode: http.StatusTooManyRequests, RetryAfter: 4 * time.Minute}))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 4*time.Minute), "never before Retry-After")
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.RotateRequestTime.IsZero()).To(BeFalse())
		g.Expect(f.caEvents()).To(BeEmpty())
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(ContainSubstring("with HTTP 429: IBM limits the rate of requests, so IBM took nothing; " +
			"CAPIBM asks again at " + bindingTimeForTest(createEnd.Add(time.Hour+caRotateRetryForTest)) + ", and not before IBM's Retry-After"))

		f.clock.SetTime(createEnd.Add(time.Hour + 2*time.Minute))
		gomock.InOrder(f.expectObserve(caReady(start)), f.expectPools(caIBMPools())) // no rotate
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message), "IBM's answer stays")
	})

	// A 4xx that kubernetesservice has no row for (ClassUnknown) is a refusal whose outcome is controller-runtime's
	// backoff: Reconcile returns the error, and the condition persists through the deferred status patch, not through
	// the steady poll of a NotDone outcome as after a 401 or a 429.
	t.Run("a_405_to_createCA_returns_the_error_persists_the_condition_and_is_sent_again_after_the_grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.APIError{
				Operation: kubernetesservice.OpCreateCA, StatusCode: http.StatusMethodNotAllowed, Description: "Method Not Allowed",
				IncidentID: "incident-405"}))
		_, err := f.reconcile()
		g.Expect(err).To(MatchError(ContainSubstring("HTTP 405")), "controller-runtime's backoff brings the next reconcile")
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(Equal("IBM Cloud answered CAPIBM's request asking for a new CA of IBM cluster " +
			"iksclusterid00000001 with HTTP 405 (\"Method Not Allowed\"), an answer CAPIBM has no rule for; IBM took nothing, and " +
			"CAPIBM asks again at " + bindingTimeForTest(at.Add(10*time.Minute))))
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(1)), "the request stays on record")
		g.Expect(f.builder.invalidated).To(BeEmpty())
		g.Expect(f.caEvents()).To(BeEmpty(), "IBM took nothing")

		// The backoff's reconciles within the grace send nothing and keep IBM's answer word for word.
		for _, after := range []time.Duration{time.Second, 9*time.Minute + 59*time.Second} {
			f.clock.SetTime(at.Add(after))
			f.expectObserve(cpCluster("normal")) // no CreateCA
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message),
				"IBM's answer stays %s after the request", after)
		}

		f.clock.SetTime(at.Add(10 * time.Minute))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority").Message).To(ContainSubstring("(attempt 2)"))
	})

	// The unmanaged pools are named in IBM's refusal of the rotate too, so the condition the decision keeps through the
	// rotate's five minutes names them and the Warning is emitted once, as after Effc1.
	t.Run("a_404_to_rotateCACert_with_unmanaged_pools_names_them_and_warns_once", func(t *testing.T) {
		g := NewWithT(t)
		f, start, cutoff := caReadyFixture(t)
		f.setPoolCARotation(cutoff, 0)
		legacy := kubernetesservice.WorkerPool{ID: cpIKSClusterID + "-legacy0", Name: "legacy", SizePerZone: 1,
			Zones: []kubernetesservice.WorkerPoolZone{{ID: "us-south-1", WorkerCount: 1}}}
		ready := caReady(start)
		at := f.clock.Now()
		gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools(legacy)),
			f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(
				ibmError(kubernetesservice.OpRotateCACertificate, http.StatusNotFound, "G0004")))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(HavePrefix("IBM Cloud answered CAPIBM's request asking to rotate IBM cluster " +
			"iksclusterid00000001 to its new CA with HTTP 404 (IBM code G0004)"))
		g.Expect(condition.Message).To(ContainSubstring("; IBM pools no IBMCloudManagedMachinePool manages: legacy (1 worker); IBM " +
			"refuses the rotate until their workers are replaced as well"))
		g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Warning CARotationUnmanagedWorkers IBM cluster iksclusterid00000001 has " +
			"IBM pools no IBMCloudManagedMachinePool manages: legacy (1 worker)")))

		for _, after := range []time.Duration{time.Second, time.Minute, 4*time.Minute + 59*time.Second} {
			f.clock.SetTime(at.Add(after))
			gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools(legacy))) // no rotate
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message))
		}
		g.Expect(f.caEvents()).To(BeEmpty(), "the warning is emitted once per rotation")
	})

	t.Run("ListWorkerPools_answering_403_sends_no_rotate_records_the_cutoff_and_names_the_roles", func(t *testing.T) {
		g := NewWithT(t)
		f, start, cutoff := caReadyFixture(t)
		f.setPoolCARotation(cutoff, 0)
		gomock.InOrder(f.expectObserve(caReady(start)),
			f.kube.EXPECT().ListWorkerPools(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil,
				ibmError(kubernetesservice.OpListWorkerPools, http.StatusForbidden, "E0033"))) // no rotate
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		record := f.controlPlane().Status.CertificateAuthority.Rotation
		g.Expect(record.Step).To(Equal(managedscope.CARotationStatusReadyForRotation), "the pools read IBM's step")
		g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(BeTemporally("==", cutoff), "the pools read the cutoff")
		g.Expect(record.RotateRequestTime.IsZero()).To(BeTrue())
		condition := f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers")
		g.Expect(condition.Message).To(ContainSubstring("CAPIBM cannot count the workers left: IBM Cloud refused listing the worker " +
			"pools of IBM cluster iksclusterid00000001 for the CA rotation with HTTP 403 (IBM code E0033): the credentials of"))
		g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
	})

	t.Run("ListWorkerPools_answering_500_sends_no_rotate_and_goes_to_the_backoff", func(t *testing.T) {
		g := NewWithT(t)
		f, start, cutoff := caReadyFixture(t)
		f.setPoolCARotation(cutoff, 0)
		gomock.InOrder(f.expectObserve(caReady(start)),
			f.kube.EXPECT().ListWorkerPools(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil,
				ibmError(kubernetesservice.OpListWorkerPools, http.StatusInternalServerError, ""))) // no rotate
		_, err := f.reconcile()
		g.Expect(err).To(HaveOccurred(), "a 5xx goes to controller-runtime's backoff")
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.Step).To(Equal(managedscope.CARotationStatusReadyForRotation))
		condition := f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers")
		g.Expect(condition.Message).To(HavePrefix("IBM created a new CA for cluster iksclusterid00000001 (CA rotation status "+
			"ready_for_rotation)"), "the create step's condition is replaced")
	})
}

// TestControlPlaneCARotationWaitsForTheControlPlaneStep checks D-dca-9 when the control plane version step cannot
// finish: a spec.version raise and a rotateAfter in the same reconcile, with ListWorkers (the input of the control
// plane update request) answering 429 or 500, send no createCA; once the control plane step can request the update, it
// goes first and the CA step waits for it (WaitingForVersionUpdate).
func TestControlPlaneCARotationWaitsForTheControlPlaneStep(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		wantErr bool
	}{
		{name: "a_429_of_ListWorkers", err: &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers,
			StatusCode: http.StatusTooManyRequests, RetryAfter: 3 * time.Minute}},
		{name: "a_500_of_ListWorkers", err: ibmError(kubernetesservice.OpListWorkers, http.StatusInternalServerError, ""), wantErr: true},
	} {
		t.Run(tc.name+"_holds_the_createCA_and_the_control_plane_update_goes_first", func(t *testing.T) {
			g := NewWithT(t)
			f := newCARotationFixture(t, nil)
			cp := f.controlPlane()
			cp.Spec.Version = "1.37" // a raise of spec.version together with the rotateAfter of the fixture
			g.Expect(f.client.Update(ctx, cp)).To(Succeed())
			f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
			gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil, tc.err))
			result, err := f.reconcile() // no CreateCA: gomock fails the test on one
			if tc.wantErr {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(BeNumerically(">=", 3*time.Minute), "never before Retry-After")
			}
			g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateRequestTime.IsZero()).To(BeTrue())

			f.clock.SetTime(caTestRotateAfter.Add(5 * time.Minute))
			f.expectRequest(cpCluster("normal"), controlPlaneTestWorkers("1.36.5_1540"), "1.37", nil) // still no CreateCA
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForVersionUpdate").Message).To(
				ContainSubstring("CAPIBM requested a control plane update of cluster iksclusterid00000001 that IBM does not show yet"))
		})
	}
}

// TestControlPlaneCARotationSecondRotation drives the case of the first review finding through the controller: the
// last rotation began before rotateAfter and was rotated after it (rotateAfter lies between its create and its rotate),
// so CAPIBM asks for a second one. IBM refuses the createCA with 403 and keeps reporting rotation_complete of the first
// rotation: the refusal stays visible for an hour, nothing reports RotationComplete, and the request goes out again an
// hour later.
func TestControlPlaneCARotationSecondRotation(t *testing.T) {
	g := NewWithT(t)
	firstStart := caTestRotateAfter.Add(-10 * time.Minute)
	firstRotate := firstStart.Add(70 * time.Minute)
	firstDone := firstRotate.Add(34 * time.Minute)
	f := newCARotationFixture(t, func(objs *cpObjects) {
		objs.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{
			RequestedAfter: metav1.NewTime(caTestRotateAfter), StartTime: metav1.NewTime(firstStart),
			ReplaceWorkersCreatedBefore: metav1.NewTime(firstStart.Add(33 * time.Minute)), CompletionTime: metav1.NewTime(firstDone),
			Step: managedscope.CARotationStatusComplete}
	})
	complete := caStep("rotation_complete", firstRotate, firstDone)
	at := firstDone.Add(time.Hour)
	f.clock.SetTime(at)
	gomock.InOrder(f.expectObserve(complete),
		f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusForbidden, "E0033")))
	_, err := f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	f.caCondition(g, metav1.ConditionFalse, "RotationRefused")
	g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.StartTime.Time).To(BeTemporally("==", firstStart),
		"the first rotation's start stays on record")

	for _, after := range []time.Duration{time.Second, 30 * time.Minute, 59 * time.Minute} {
		f.clock.SetTime(at.Add(after))
		f.expectObserve(complete)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "RotationRefused")
	}
	f.clock.SetTime(at.Add(time.Hour))
	gomock.InOrder(f.expectObserve(complete), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
	_, err = f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
	g.Expect(f.caEvents()).To(ConsistOf(ContainSubstring("Normal CARotationCreateRequested")), "no completion is announced")

	// IBM's next answer still shows the first rotation complete (a read before the create shows): no RotationComplete.
	f.clock.SetTime(at.Add(time.Hour + time.Second))
	f.expectObserve(complete)
	_, err = f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority").Message).To(ContainSubstring("IBM does not show the create step yet"))
}

// caRotateRetryForTest is caRotateRetry of the scope (five minutes), which this package cannot read.
const caRotateRetryForTest = 5 * time.Minute

// TestMergeDayTwoStepsControlPlaneAndCA pins how mergeDayTwoSteps merges the outcomes of the control plane version step
// and the CA rotation step of one reconcile before resultWithControlPlaneVersion merges them with the flow's
// (TestMergeDayTwoSteps covers the rules with the outbound traffic protection step).
func TestMergeDayTwoStepsControlPlaneAndCA(t *testing.T) {
	steady := managedscope.NotDone(managedscope.IntervalSteadyState, "x")
	caPoll := managedscope.NotDone(managedscope.IntervalCARotation, "y")
	terminal := managedscope.Terminal("PermissionDenied", "refused")
	testCases := []struct {
		name              string
		controlPlane, ca  managedscope.Outcome
		controlPlaneAfter time.Duration
		caAfter           time.Duration
		want              managedscope.Outcome
		wantRecheck       time.Duration
	}{
		{name: "the CA step alone", ca: caPoll, want: caPoll},
		{name: "the control plane step alone", controlPlane: steady, want: steady},
		{name: "the earlier requeue wins", controlPlane: steady, ca: caPoll, want: caPoll},
		{name: "a terminal control plane step is slower than a CA step IBM works on", controlPlane: terminal, ca: caPoll, want: caPoll},
		{name: "a Done step leaves the other one's", controlPlane: terminal, ca: managedscope.Done(), controlPlaneAfter: time.Minute, want: terminal,
			wantRecheck: time.Minute},
		{name: "two Done steps with a recheck become the steady poll", controlPlane: managedscope.Done(), ca: managedscope.Done(),
			caAfter: time.Hour, want: managedscope.NotDone(managedscope.IntervalSteadyState, ""), wantRecheck: time.Hour},
		{name: "two Done steps without a recheck stay Done", controlPlane: managedscope.Done(), ca: managedscope.Done(), want: managedscope.Done()},
		{name: "the earlier recheck wins", controlPlane: steady, ca: steady, controlPlaneAfter: 2 * time.Minute, caAfter: time.Minute, want: steady,
			wantRecheck: time.Minute},
		{name: "an error wins", controlPlane: steady, ca: managedscope.Transient(context.Canceled), want: managedscope.Transient(context.Canceled)},
		{name: "a rate limit wins over a wait", controlPlane: managedscope.RateLimited(time.Minute), ca: caPoll,
			want: managedscope.RateLimited(time.Minute)},
		{name: "the longer rate limit wins", controlPlane: managedscope.RateLimited(time.Minute), ca: managedscope.RateLimited(2 * time.Minute),
			want: managedscope.RateLimited(2 * time.Minute)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, recheck, err := mergeDayTwoSteps(ctx, dayTwoStep{outcome: tc.controlPlane, recheck: tc.controlPlaneAfter},
				dayTwoStep{outcome: tc.ca, recheck: tc.caAfter})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Kind).To(Equal(tc.want.Kind))
			g.Expect(got.Interval).To(Equal(tc.want.Interval))
			g.Expect(got.RetryAfter).To(Equal(tc.want.RetryAfter))
			g.Expect(recheck).To(Equal(tc.wantRecheck))
		})
	}
	_, _, err := mergeDayTwoSteps(ctx, dayTwoStep{outcome: steady}, dayTwoStep{outcome: managedscope.NotDone("Bogus", "")})
	NewWithT(t).Expect(err).To(MatchError(ContainSubstring("unknown requeue interval")))
}

// otpCAFixture is the CA rotation fixture with spec.outboundTrafficProtection Disabled, so that the outbound traffic
// protection step wants to change a cluster IBM reports enabled in the same reconciles as the CA rotation step.
func otpCAFixture(t *testing.T) *cpFixture {
	t.Helper()
	return newCARotationFixture(t, withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
}

// otpEnabled returns c with IBM's outbound traffic protection reported enabled.
func otpEnabled(c *kubernetesservice.Cluster) *kubernetesservice.Cluster {
	c.OutboundTrafficProtection = kubernetesservice.OutboundTrafficProtectionEnabled
	return c
}

// TestControlPlaneDayTwoStepsShareTheControlPlane checks how the CA rotation step and the outbound traffic protection
// step of one reconcile interact: a CA request CAPIBM has just sent, or one whose step IBM does not show
// yet, holds the protection change, because IBM's getCluster answer of the reconcile predates it and IBM refreshes the
// control plane for the step; a 429 to the CA request holds it for IBM's Retry-After; IBM's busy answer to a CA request
// is no refusal; and while the pools replace workers (ready_for_rotation, a state IBM does not refresh the control
// plane in) the change goes out.
func TestControlPlaneDayTwoStepsShareTheControlPlane(t *testing.T) {
	t.Run("a_createCA_sent_in_this_reconcile_holds_the_protection_change_until_IBM_shows_its_step_done", func(t *testing.T) {
		g := NewWithT(t)
		f := otpCAFixture(t)
		start := caTestRotateAfter.Add(time.Minute)
		createEnd := start.Add(caTestCreateStep)
		f.clock.SetTime(start)
		gomock.InOrder(f.expectObserve(otpEnabled(cpCluster("normal"))),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil)) // no SetOutboundTrafficProtection
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority")
		condition := f.otpCondition()
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason))
		g.Expect(condition.Message).To(ContainSubstring("CAPIBM changes it once IBM has finished the step of the CA rotation that " +
			"CAPIBM asked for (CertificateAuthorityUpToDate is CreatingCertificateAuthority)"))
		g.Expect(f.controlPlane().Status.OutboundTrafficProtectionChange).To(BeZero(), "nothing was requested")

		// IBM works on the create step: still held, now by IBM's own state.
		f.clock.SetTime(start.Add(time.Minute))
		gomock.InOrder(f.expectObserve(otpEnabled(caStep("create_in_progress", start, time.Time{}))), f.expectWorkers(controlPlaneTestWorkers("1.36.5_1540")))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.otpCondition().Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason))

		// IBM waits for the workers: the pools replace them, IBM's control plane is deployed, and the change goes out.
		f.clock.SetTime(createEnd.Add(3 * time.Minute))
		gomock.InOrder(f.expectObserve(otpEnabled(caReady(start))), f.expectPools(caIBMPools()),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled, nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers")
		g.Expect(f.otpCondition().Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason))
	})

	t.Run("a_429_to_createCA_holds_the_protection_change_for_IBM_s_Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		f := otpCAFixture(t)
		f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
		gomock.InOrder(f.expectObserve(otpEnabled(cpCluster("normal"))),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.APIError{
				Operation: kubernetesservice.OpCreateCA, StatusCode: http.StatusTooManyRequests, RetryAfter: 3 * time.Minute}))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 3*time.Minute), "never before Retry-After")
		g.Expect(f.otpCondition()).To(BeNil(), "the step did not run")
		g.Expect(f.controlPlane().Status.OutboundTrafficProtectionChange).To(BeZero())
	})

	t.Run("IBM_s_404_to_createCA_is_no_step_in_flight_and_the_protection_change_goes_out", func(t *testing.T) {
		g := NewWithT(t)
		f := otpCAFixture(t)
		f.clock.SetTime(caTestRotateAfter.Add(time.Minute))
		gomock.InOrder(f.expectObserve(otpEnabled(cpCluster("normal"))),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(caTestA0006(kubernetesservice.OpCreateCA)),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled, nil))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(ContainSubstring("with HTTP 404 (IBM code A0006"))
		g.Expect(f.otpCondition().Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason),
			"IBM took nothing, so it refreshes no control plane for the CA request")
	})

	t.Run("a_400_Ef9cc_to_createCA_is_WaitingForIBM_kept_through_the_grace_and_asked_again_after_it", func(t *testing.T) {
		g := NewWithT(t)
		f := newCARotationFixture(t, nil)
		at := caTestRotateAfter.Add(time.Minute)
		f.clock.SetTime(at)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(ibmError(kubernetesservice.OpCreateCA, http.StatusBadRequest, "Ef9cc")))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute+31*time.Second)
		condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM")
		g.Expect(condition.Message).To(ContainSubstring("with HTTP 400 (IBM code Ef9cc): the control plane is not in the deployed state"))
		g.Expect(condition.Message).To(ContainSubstring("so IBM took nothing; CAPIBM asks again at " + bindingTimeForTest(at.Add(10*time.Minute))))
		g.Expect(f.caEvents()).To(BeEmpty(), "IBM took nothing")

		f.clock.SetTime(at.Add(5 * time.Minute))
		f.expectObserve(cpCluster("normal")) // no CreateCA within the grace, and IBM's answer stays
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.caCondition(g, metav1.ConditionFalse, "WaitingForIBM").Message).To(Equal(condition.Message))

		f.clock.SetTime(at.Add(10 * time.Minute))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().CreateCA(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
		f.caCondition(g, metav1.ConditionFalse, "CreatingCertificateAuthority")
	})
}

// bindingTimeForTest formats t as the controller's messages do (RFC 3339, UTC).
func bindingTimeForTest(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// testCARotationWaitsForAManualPool follows a rotation through Reconcile whose only pool keeps the Manual policy
// (Manual stays manual): while IBM waits for the workers, the control plane reads the pool's spec from the cache and
// reports WaitingForWorkerRollout, naming the pool and the cutoff to set spec.rollout.after after, and sends no rotate
// (gomock fails the test on RotateCACertificate); once the owner has set spec.rollout.after after the cutoff, the same
// count is ReplacingWorkers, and once the pool reports none left the rotate goes out as for any pool.
func testCARotationWaitsForAManualPool(t *testing.T) {
	g := NewWithT(t)
	start := caTestRotateAfter.Add(time.Minute)
	// The cutoff is the end of IBM's create step, caTestCreateStep after its trigger (CARotationReplaceWorkersCutoff).
	createEnd := start.Add(caTestCreateStep)
	cutoff := createEnd
	f := newCARotationFixture(t, func(objs *cpObjects) {
		objs.cp.Status.CertificateAuthority.Rotation = controlplanev1.CertificateAuthorityRotation{
			RequestedAfter: metav1.NewTime(caTestRotateAfter), StartTime: metav1.NewTime(start), Step: "ready_for_rotation",
			Workers: caTestListing(start)}
		for _, obj := range objs.extra {
			if pool, ok := obj.(*infrav1.IBMCloudManagedMachinePool); ok {
				pool.Spec.WorkerUpdates.Policy = ""
			}
		}
	})
	f.setPoolCARotation(cutoff, 2)
	ready := caReady(start)
	f.clock.SetTime(createEnd.Add(time.Hour))
	gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools()))
	result, err := f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	expectRequeueWithin(g, result, 330*time.Second)
	condition := f.caCondition(g, metav1.ConditionFalse, "WaitingForWorkerRollout")
	// The listing of the create step lies before the cutoff, the end of the step, so the message names the cutoff alone.
	g.Expect(condition.Message).To(ContainSubstring("left: " + cpTestName + "-default: 2 workers, waiting for its spec.rollout.after " +
		"(Manual policy); CAPIBM replaces no worker of a Manual pool on its own: set spec.rollout.after of " + cpTestName +
		"-default to a time after " + cutoff.UTC().Format(time.RFC3339) + ", which replaces the workers"))
	g.Expect(condition.Message).NotTo(ContainSubstring("when CAPIBM listed the cluster's workers"))

	// The owner sets spec.rollout.after to now, after the cutoff: the pool replaces its workers, the same count is progress.
	pool := &infrav1.IBMCloudManagedMachinePool{}
	g.Expect(f.client.Get(ctx, types.NamespacedName{Namespace: cpTestNamespace, Name: cpTestName + "-default"}, pool)).To(Succeed())
	pool.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	g.Expect(f.client.Update(ctx, pool)).To(Succeed())
	f.setPoolCARotation(cutoff, 1)
	f.clock.SetTime(f.clock.Now().Add(5 * time.Minute))
	gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools()))
	_, err = f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	condition = f.caCondition(g, metav1.ConditionFalse, "ReplacingWorkers")
	g.Expect(condition.Message).To(ContainSubstring("left: " + cpTestName + "-default: 1 worker"))
	g.Expect(condition.Message).NotTo(ContainSubstring("waiting for its spec.rollout.after"))

	// The pool reports none left: the rotate goes out.
	f.setPoolCARotation(cutoff, 0)
	f.clock.SetTime(f.clock.Now().Add(5 * time.Minute))
	gomock.InOrder(f.expectObserve(ready), f.expectPools(caIBMPools()),
		f.kube.EXPECT().RotateCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil))
	_, err = f.reconcile()
	g.Expect(err).NotTo(HaveOccurred())
	f.caCondition(g, metav1.ConditionFalse, "RotatingCertificateAuthority")
}
