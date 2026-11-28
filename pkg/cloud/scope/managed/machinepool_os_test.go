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
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-api/controllers/clustercache"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// The operating system tests check DecideOperatingSystemUpdate as a table and drive a change of spec.operatingSystem
// through ReconcileNormal with the rollout fixture: gomock fails a test on any SetWorkerPoolOperatingSystem,
// ResizeWorkerPool or ReplaceWorker call it does not expect, which is how "sent once" and "no other mutation" are
// proven. The test pool runs on UBUNTU_20_64 and is changed to UBUNTU_24_64, IBM's operating systems before and after
// IBM's Ubuntu migration.

const (
	// osOld and osNew are the pool's operating system before and after the change.
	osOld = "UBUNTU_20_64"
	osNew = "UBUNTU_24_64"
)

func TestDecideOperatingSystemUpdate(t *testing.T) {
	now := poolTestNow
	sent := func(ago time.Duration, attempts int32) infrav1.OperatingSystemUpdateRequest {
		return infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew, LastRequestTime: metav1.NewTime(now.Add(-ago)), Attempts: attempts}
	}
	refused := func(reason string, generation int64) *metav1.Condition {
		return &metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition, Status: metav1.ConditionFalse,
			Reason: reason, Message: "IBM refused", ObservedGeneration: generation}
	}
	invalid := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason
	forbidden := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason
	testCases := []struct {
		name string
		in   OperatingSystemUpdateInput
		want OperatingSystemUpdateDecision
	}{
		{name: "1: omitted spec.operatingSystem is no opinion",
			in:   OperatingSystemUpdateInput{PoolOperatingSystem: osOld},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateNone}},
		{name: "2: IBM reports no operating system for the pool",
			in:   OperatingSystemUpdateInput{Desired: osNew},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateNone}},
		{name: "3: IBM's pool already has it",
			in:   OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osNew, Request: sent(time.Minute, 1)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateNone}},
		{name: "3: letter case aside",
			in:   OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: strings.ToLower(osNew)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateNone}},
		{name: "4: a 400 holds until an hour after the request",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(59*time.Minute, 1),
				WorkerPoolReady: refused(invalid, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateHold, Refusal: *refused(invalid, 3),
				Until: now.Add(time.Minute)}},
		{name: "4: a 400 is sent again an hour after the request: an IBM 400 is not always about the value",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(time.Hour, 1),
				WorkerPoolReady: refused(invalid, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 2}},
		{name: "4: a 403 holds until an hour after the request",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(59*time.Minute, 1),
				WorkerPoolReady: refused(forbidden, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateHold, Refusal: *refused(forbidden, 3),
				Until: now.Add(time.Minute)}},
		{name: "4: a 403 is sent again an hour after the request",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(time.Hour, 1),
				WorkerPoolReady: refused(forbidden, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 2}},
		{name: "4: a refusal holds whatever its observedGeneration: CAPIBM bumps the generation itself (spec.providerIDList)",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(time.Minute, 1),
				WorkerPoolReady: refused(invalid, 2)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateHold, Refusal: *refused(invalid, 2),
				Until: now.Add(59 * time.Minute)}},
		{name: "4: another WorkerPoolReady reason is no refusal",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(time.Minute, 1),
				WorkerPoolReady: refused(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdatePending, Until: now.Add(14 * time.Minute)}},
		{name: "4: a True WorkerPoolReady is no refusal",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(time.Minute, 1),
				WorkerPoolReady: &metav1.Condition{Status: metav1.ConditionTrue, Reason: invalid, ObservedGeneration: 3}},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdatePending, Until: now.Add(14 * time.Minute)}},
		{name: "5: a request IBM's pool does not show yet waits out the grace",
			in:   OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(14*time.Minute, 1)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdatePending, Until: now.Add(time.Minute)}},
		{name: "6: after the grace the request is sent again and counted",
			in:   OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld, Request: sent(15*time.Minute, 2)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 3}},
		{name: "6: a new operating system is sent at once, counted from 1",
			in: OperatingSystemUpdateInput{Desired: "UBUNTU_26_64", PoolOperatingSystem: osOld, Request: sent(time.Minute, 4),
				WorkerPoolReady: refused(invalid, 3)},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 1}},
		{name: "6: no record: sent",
			in:   OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 1}},
		{name: "6: a record without a time is no request",
			in: OperatingSystemUpdateInput{Desired: osNew, PoolOperatingSystem: osOld,
				Request: infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew, Attempts: 5}},
			want: OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 1}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in
			in.Now = now
			got, err := DecideOperatingSystemUpdate(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
	t.Run("the clock is required", func(t *testing.T) {
		_, err := DecideOperatingSystemUpdate(OperatingSystemUpdateInput{Desired: osNew})
		NewWithT(t).Expect(err).To(MatchError(ContainSubstring("OperatingSystemUpdateInput.Now is not set")))
	})
}

func TestIBMAnswerAndExplanation(t *testing.T) {
	g := NewWithT(t)
	withCode := &kubernetesservice.APIError{Operation: kubernetesservice.OpSetWorkerPoolOperatingSystem, StatusCode: http.StatusBadRequest,
		Code: "E3c1f", Description: "  The operating system\n 'UBUNTU_18_64' is   not supported.  ", IncidentID: "incident-1"}
	g.Expect(ibmAnswer(withCode)).To(Equal("HTTP 400, code E3c1f"), "never the incident ID")
	g.Expect(ibmExplanation(withCode)).To(Equal("The operating system 'UBUNTU_18_64' is not supported."))
	g.Expect(ibmAnswer(&kubernetesservice.APIError{StatusCode: http.StatusForbidden})).To(Equal("HTTP 403"))
	g.Expect(ibmExplanation(&kubernetesservice.APIError{StatusCode: http.StatusForbidden})).To(Equal("IBM gave no explanation"))
	long := ibmExplanation(&kubernetesservice.APIError{Description: strings.Repeat("é", 500)})
	g.Expect(long).To(Equal(strings.Repeat("é", maxIBMExplanationLength) + "..."))
	wrapped := fmt.Errorf("kubernetesservice: %w: SetWorkerPoolOperatingSystem: bad name", kubernetesservice.ErrInvalidRequest)
	g.Expect(ibmAnswer(wrapped)).To(Equal("not sent: CAPIBM's own check refused it"))
	g.Expect(ibmExplanation(wrapped)).To(ContainSubstring("bad name"))
	g.Expect(ibmAnswer(errors.New("timeout"))).To(Equal("not sent: CAPIBM's own check refused it"))
}

// newOSFixture returns the rollout fixture with IBM's pool on poolOS and every worker of the pool on workerOS, and
// spec.operatingSystem desired ("" for omitted).
func newOSFixture(t *testing.T, desired, poolOS, workerOS string) *rolloutFixture {
	t.Helper()
	f := newRolloutFixture(t, nil)
	f.pool.Spec.OperatingSystem = desired
	f.ibmPool.OperatingSystem = poolOS
	for i := range f.workers {
		f.workers[i].ActualOperatingSystem, f.workers[i].DesiredOperatingSystem = workerOS, poolOS
	}
	return f
}

// osRefusal is IBM's answer to SetWorkerPoolOperatingSystem with status and IBM's description.
func osRefusal(status int, code, description string) error {
	return &kubernetesservice.APIError{Operation: kubernetesservice.OpSetWorkerPoolOperatingSystem, StatusCode: status, Code: code,
		Description: description, IncidentID: "incident-" + code}
}

func TestMachinePoolScopeOperatingSystem(t *testing.T) {
	t.Run("an omitted spec.operatingSystem sends nothing and replaces nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, "", osOld, osOld)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{}))
		g.Expect(f.pool.Status.OperatingSystem).To(Equal(osOld))
		g.Expect(f.cordoned()).To(BeEmpty())
	})

	t.Run("a spec.operatingSystem IBM's pool already has sends nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osNew)
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{{OperatingSystem: osNew, Count: 4}}))
	})

	for _, policy := range []infrav1.WorkerUpdatePolicy{"", infrav1.WorkerUpdatePolicyAutomatic} {
		t.Run("a new spec.operatingSystem is sent once, recorded and persisted first, then waited for, under "+policyName(policy),
			testOSChangeSentOnce(policy))
	}

	t.Run("once IBM's pool shows it, every worker on another operating system is replaced under Automatic, drained, with update=true",
		testOSReplacements)

	t.Run("under Manual the workers on another operating system are reported until spec.rollout.after replaces them",
		testOSReplacementsUnderManual)

	t.Run("a replacement IBM brings back on the old operating system is not replaced again, and the others are spared",
		testOSReplacementNotApplied)

	for _, policy := range []infrav1.WorkerUpdatePolicy{infrav1.WorkerUpdatePolicyManual, infrav1.WorkerUpdatePolicyAutomatic} {
		t.Run("an omitted spec.operatingSystem reports workers on another operating system than a pool changed by hand "+
			"and replaces none, under "+string(policy), func(t *testing.T) {
			g := NewWithT(t)
			f := newOSFixture(t, "", osNew, osOld)
			f.pool.Spec.WorkerUpdates.Policy = policy
			f.workers[1].ActualOperatingSystem = osNew
			f.expect()
			g.Expect(f.reconcile()).To(Equal(Done()))
			g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
			g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason))
			g.Expect(f.upToDate().Message).To(Equal("3 of 4 workers run another operating system than IBM's pool workers (" + osNew +
				"), and spec.operatingSystem is omitted (no opinion), so CAPIBM does not replace them for it; set " +
				"spec.operatingSystem: " + osNew + " to have CAPIBM replace them, drained, as spec.rollout.strategy says"))
			g.Expect(f.cordoned()).To(BeEmpty(), "no request and no replacement for a pool changed outside CAPIBM")
			g.Expect(f.pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{}))
		})
	}

	t.Run("setting spec.operatingSystem to the pool's finishes a change made by hand, under Automatic", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osOld)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
		g.Expect(f.upToDate().Message).To(HavePrefix("replaced 0 of 4 (4 workers still run another operating system than the "+
			"pool's "+osNew+"); worker w0 (OperatingSystemChanged): "), "no request: IBM's pool already has its operating system")
	})

	t.Run("a worker whose Node joined after IBM's pool showed its operating system is never replaced for it", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osOld)
		// IBM's pool was first seen on osNew twelve hours before every Node of the fixture joined.
		f.pool.Status.OperatingSystem = osNew
		f.pool.Status.OperatingSystemObservedTime = metav1.NewTime(rolloutNodeCreated.Add(-12 * time.Hour))
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemNotAppliedReason))
		g.Expect(f.upToDate().Message).To(HavePrefix("workers w0, w1, w2 and 1 more joined after IBM's pool workers showed " +
			osNew + " (2026-11-15T00:00:00Z) and still run another operating system: "))
		g.Expect(f.pool.Status.OperatingSystemObservedTime).To(Equal(metav1.NewTime(rolloutNodeCreated.Add(-12*time.Hour))), "kept")
	})

	t.Run("a worker that has not joined yet is not replaced for its operating system", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osNew)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.workers[0].ActualOperatingSystem = osOld
		g.Expect(f.workload.Delete(context.Background(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: sdNodeName("w0")}})).To(Succeed())
		f.expect()
		f.reconcile()
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
		g.Expect(f.upToDate().Message).To(Equal("1 worker of pool workers runs another operating system than the pool's " + osNew +
			" and has not joined the cluster yet; CAPIBM looks at it again once its Node has joined"))
	})

	t.Run("without the workload cluster no worker is replaced for its operating system", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osOld)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.clusterCache = clustercache.NewFakeEmptyClusterCache()
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason))
		g.Expect(f.upToDate().Message).To(Equal("4 workers of pool workers run another operating system than the pool's " + osNew +
			"; CAPIBM replaces those whose Node joined before IBM's pool showed it, and it reads the Nodes through the " +
			"workload cluster, which is not connected"))
	})

	t.Run("a control plane update holds the replacements", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osOld)
		f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
		f.cp.Status.ControlPlaneVersion.Target = "1.36.6_1540"
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonWaitingForControlPlaneUpgrade))))
		g.Expect(f.upToDate().Message).To(HavePrefix("replaced 0 of 4 (4 workers still run another operating system than the " +
			"pool's " + osNew + "); worker w0 (OperatingSystemChanged): IBM cluster " + poolTestClusterID + " is updating its control plane"))
		g.Expect(f.cordoned()).To(BeEmpty())
	})

	t.Run("a worker that reports no operating system yet is not replaced for it", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osNew, osNew)
		f.workers[0].ActualOperatingSystem = ""
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
	})

	t.Run("a 400 is InvalidConfiguration with IBM's text and holds every mutation for an hour or until the spec changes",
		testOSInvalidConfiguration)

	t.Run("a 403 is OperatingSystemChangeRefused and asked again an hour later", testOSChangeRefused)

	t.Run("a refusal holds across a generation CAPIBM bumps itself by rewriting spec.providerIDList", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, "UBUNTU_18_64", osOld, osOld)
		f.pool.Generation = 2
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "UBUNTU_18_64").
			Return(osRefusal(http.StatusBadRequest, "E3c1f", "The operating system 'UBUNTU_18_64' is not supported."))
		reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason
		g.Expect(f.reconcile().Reason).To(Equal(reason))

		// IBM's worker set changed, so the persist of spec.providerIDList bumped the generation: the refusal still holds.
		f.pool.Generation = 3
		f.expect()
		f.clock.Step(time.Minute)
		g.Expect(f.reconcile().Reason).To(Equal(reason), "no second request: the refused request is the same")
		g.Expect(f.events()).To(HaveLen(1), "one Warning event, for the one refusal")
	})

	t.Run("a transient answer to the resend after a 403 does not hold the pool for another hour", testOSResendTransient)

	t.Run("IBM's Ef9cc (the control plane is not deployed) is no refusal: the request waits out its grace and the pool goes on",
		testOSControlPlaneNotDeployed)

	t.Run("a refusal while workers are due holds the next replacement and says why", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, "UBUNTU_18_64", osOld, osOld)
		f.minorBehind("w0")
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "UBUNTU_18_64").
			Return(osRefusal(http.StatusBadRequest, "E3c1f", "The operating system 'UBUNTU_18_64' is not supported."))
		held := "replaced 3 of 4; the next replacement waits until IBM's refusal of spec.operatingSystem is resolved (WorkerPoolReady)"
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
		g.Expect(f.upToDate().Message).To(Equal(held))

		// The refusal holds: w0 stays due but is not drained or replaced (gomock fails on a ReplaceWorker call).
		f.expect()
		f.clock.Step(time.Minute)
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTerminal))
		g.Expect(f.upToDate().Message).To(Equal(held))
		g.Expect(f.cordoned()).To(BeEmpty())
		g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	})

	t.Run("a 5xx leaves the request to its grace, and the pool goes on meanwhile", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).
			Return(osRefusal(http.StatusBadGateway, "", ""))
		g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
		g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(1)))

		// The MachinePool asks for more workers: the growth goes out while the request waits for its grace.
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		f.clock.Step(time.Minute)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
	})

	t.Run("nothing is sent in a cluster state that allows no worker operation", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.cp.Status.State = "scaled_down"
		f.expect()
		g.Expect(f.reconcile()).To(Equal(Done()))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
		g.Expect(f.upToDate().Message).To(Equal(clusterStateMessage(poolTestClusterID, "scaled_down") + "; the operating system " +
			"of pool workers changes from " + osOld + " to " + osNew + " once the cluster state allows it"))
		g.Expect(f.pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{}))
	})

	t.Run("a removal in flight goes first: no request while a replace runs", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.minorBehind("w0")
		f.afterCall(poolTestNow.Add(-time.Minute))
		f.workers = withState(f.workers, WorkerStateDeleting, "w0")
		f.expect()
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
		g.Expect(f.pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{}))
	})

	t.Run("a growth waits for the request, so that it already comes on the new operating system", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).
			To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason))

		f.ibmPool.OperatingSystem = osNew
		f.expect()
		f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
		f.clock.Step(30 * time.Second)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))
	})

	t.Run("an autoscaled pool keeps WorkerPoolReady ExternallyAutoscaled after the request", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.ibmPool.AutoscaleEnabled = true
		f.machinePool.Spec.Replicas = ptr.To[int32](6)
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(nil)
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
		ready := condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
		g.Expect(ready.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(ready.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyExternallyAutoscaledReason))
	})

	t.Run("a failed persist sends no request", func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.persistErr = errors.New("conflict")
		f.expect()
		outcome := f.reconcile()
		g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
		g.Expect(outcome.Err).To(MatchError(ContainSubstring("recording the operating system change of pool workers before the IBM call")))
	})
}

// testOSChangeSentOnce follows a new spec.operatingSystem: the request is recorded and persisted before it is sent, it
// is sent once, reported as RollingOut with an event, and not sent again while IBM's pool does not show it yet, until
// the grace has passed. The messages say what follows, in the words of the pool's policy: under Automatic CAPIBM
// replaces the workers, under Manual (also omitted) the owner's spec.rollout.after does.
//
// Parameters:
//   - policy is the pool's spec.workerUpdates.policy.
func testOSChangeSentOnce(policy infrav1.WorkerUpdatePolicy) func(t *testing.T) {
	return func(t *testing.T) {
		g := NewWithT(t)
		f := newOSFixture(t, osNew, osOld, osOld)
		f.pool.Spec.WorkerUpdates.Policy = policy
		replacements := "every worker that runs another operating system is replaced, drained, as spec.rollout.strategy says,"
		if policy != infrav1.WorkerUpdatePolicyAutomatic {
			replacements = "under the Manual policy CAPIBM replaces no worker for it on its own: spec.rollout.after replaces the " +
				"workers that run another operating system, drained, as spec.rollout.strategy says,"
		}
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).DoAndReturn(
			func(context.Context, string, string, string, string) error {
				g.Expect(f.persisted).To(HaveLen(1), "status is persisted before the call")
				g.Expect(f.pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew,
					LastRequestTime: metav1.NewTime(poolTestNow), Attempts: 1}))
				return nil
			})
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
		g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
		g.Expect(f.upToDate().Message).To(Equal("asked IBM to change the operating system of pool workers from " + osOld + " to " +
			osNew + "; " + replacements + " once IBM's pool shows it"))
		g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.events()).To(ConsistOf("Normal OperatingSystemChangeRequested asked IBM to change the operating system of pool " +
			"workers from " + osOld + " to " + osNew))
		g.Expect(f.cordoned()).To(BeEmpty())

		// IBM's pool does not show it yet: no second request, the pool reports the pending change.
		f.expect()
		f.clock.Step(time.Minute)
		outcome, scope := f.reconcileScope()
		g.Expect(outcome).To(Equal(Done()))
		g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
		g.Expect(f.upToDate().Message).To(Equal("CAPIBM asked IBM at 2026-11-16T12:00:00Z to change the operating system of pool " +
			"workers from " + osOld + " to " + osNew + "; IBM's pool does not show it yet (CAPIBM asks again at 2026-11-16T12:15:00Z " +
			"if it still does not then), and " + replacements + " once it does"))
		g.Expect(scope.RolloutRecheckAt()).To(Equal(poolTestNow.Add(OperatingSystemUpdatePendingGrace)))

		// The grace has passed and IBM's pool still has the old one: the request is sent again, counted.
		f.expect()
		f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(nil)
		f.clock.SetTime(poolTestNow.Add(OperatingSystemUpdatePendingGrace))
		g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
		g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(2)))
	}
}

// testOSReplacements follows the replacements of an Automatic pool once IBM's pool shows the new operating system: w0
// is drained and replaced with update=true for OperatingSystemChanged, and the progress names the workers left.
func testOSReplacements(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, osNew, osNew, osOld)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	f.pool.Status.OperatingSystemUpdate = infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew,
		LastRequestTime: metav1.NewTime(poolTestNow.Add(-time.Minute)), Attempts: 1}
	replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
	gomock.InOrder(append(append(append(f.expect(), f.expect()...), f.expect()...), replace)...)

	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.upToDate().Message).To(Equal("replaced 0 of 4 (4 workers still run another operating system than the pool's " +
		osNew + "); worker w0 (OperatingSystemChanged): cordoning every victim Node, then evicting their pods"))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "one worker at a time")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0"}))
	g.Expect(f.pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{{OperatingSystem: osOld, Count: 4}}))
	g.Expect(f.pool.Status.OperatingSystem).To(Equal(osNew))

	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.events()).To(ContainElement("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with " +
		"update=true (OperatingSystemChanged)"))

	// IBM deletes w0, and its replacement w4 comes on the pool's operating system: three workers are left.
	f.addReplacement(WorkerStateDeployed, poolTestNow)
	f.workers[len(f.workers)-1].ActualOperatingSystem = osNew
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 1 of 4 (3 workers still run another operating system than the pool's " +
		osNew + "); worker w0: "))
	g.Expect(f.pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{{OperatingSystem: osOld, Count: 3},
		{OperatingSystem: osNew, Count: 1}}))
}

// testOSReplacementsUnderManual follows a change of the operating system of a Manual pool (Manual stays manual): once
// IBM's pool shows it, CAPIBM replaces no worker on its own (gomock fails the test on a ReplaceWorker, and nothing is
// cordoned) and reports the workers with the time spec.rollout.after must be later than; the owner then sets
// spec.rollout.after to now, and w0 is drained and replaced with update=true for RolloutRequested, which brings the
// pool's operating system with IBM's update.
func testOSReplacementsUnderManual(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, osNew, osNew, osOld)
	f.pool.Status.OperatingSystemUpdate = infrav1.OperatingSystemUpdateRequest{OperatingSystem: osNew,
		LastRequestTime: metav1.NewTime(poolTestNow.Add(-time.Minute)), Attempts: 1}
	f.expect()
	g.Expect(f.reconcile()).To(Equal(Done()), "nothing is replaced under Manual")
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Status.OperatingSystemObservedTime).To(Equal(metav1.NewTime(poolTestNow)), "IBM's pool first seen on osNew now")
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason))
	g.Expect(f.upToDate().Message).To(Equal("4 of 4 workers run another operating system than IBM's pool workers (" + osNew +
		"), which spec.operatingSystem names; under the Manual policy CAPIBM replaces none of them on its own: set " +
		"spec.rollout.after to a time after 2026-11-16T12:00:00Z to replace them, drained, as spec.rollout.strategy says, with IBM's update " +
		"(which also brings them onto the control plane's minor and IBM's newest fix pack of it), or set spec.workerUpdates.policy: " +
		"Automatic"))
	g.Expect(f.pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{{OperatingSystem: osOld, Count: 4}}))

	// Long after the cluster has settled, still nothing is replaced.
	f.expect()
	f.clock.Step(DisruptionSettleDelay + time.Minute)
	g.Expect(f.reconcile()).To(Equal(Done()))
	g.Expect(f.cordoned()).To(BeEmpty())

	// The owner sets spec.rollout.after to now: every worker on the old operating system is older, and w0 goes first.
	f.pool.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
	gomock.InOrder(append(append(append(f.expect(), f.expect()...), f.expect()...), replace)...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 0 of 4 (4 workers still run another operating system than the pool's " +
		osNew + "); worker w0 (RolloutRequested): "))
	g.Expect(f.cordoned()).To(Equal([]string{"10.0.0.1"}), "one worker at a time")
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.events()).To(ContainElement("Normal WorkerReplaceRequested asked IBM to replace worker w0 of pool workers with " +
		"update=true (RolloutRequested)"))
}

// policyName names a spec.workerUpdates.policy in a test name; the omitted policy is "omitted (Manual)".
//
// Parameters:
//   - policy is the policy.
func policyName(policy infrav1.WorkerUpdatePolicy) string {
	if policy == "" {
		return "omitted (Manual)"
	}
	return string(policy)
}

// testOSInvalidConfiguration follows IBM's 400: WorkerPoolReady InvalidConfiguration with IBM's text and a Warning
// event; then no second request and no other mutation (a growth the MachinePool asks for) while the refusal holds; the
// same request an hour after the refused one, because an IBM 400 is not always about the value; and an edit of
// spec.operatingSystem sends the corrected value at once.
func testOSInvalidConfiguration(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, "UBUNTU_18_64", osOld, osOld)
	f.pool.Generation = 2
	refusal := osRefusal(http.StatusBadRequest, "E3c1f", "The operating system 'UBUNTU_18_64' is not supported for version 1.36.")
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "UBUNTU_18_64").Return(refusal)
	wantAt := func(resend string) string {
		return "IBM refused operating system UBUNTU_18_64 for pool workers (HTTP 400, code E3c1f): The operating system " +
			"'UBUNTU_18_64' is not supported for version 1.36.; CAPIBM makes no other change to the pool (no growth, scale-down " +
			"or worker replacement) and asks IBM again at " + resend + ", or at once when spec.operatingSystem changes: correct " +
			"it, or remove it to keep the pool's operating system " + osOld
	}
	want := wantAt("2026-11-16T13:00:00Z")
	reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason
	g.Expect(f.reconcile()).To(Equal(Terminal(reason, want)))
	ready := condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
	g.Expect(ready.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(ready.Reason).To(Equal(reason))
	g.Expect(ready.Message).To(Equal(want))
	g.Expect(ready.Message).NotTo(ContainSubstring("incident"), "never IBM's incident ID")
	g.Expect(f.events()).To(ConsistOf("Warning OperatingSystemChangeRefused " + want))

	// The refusal holds: no request, no growth, the condition kept as it was, a recheck at the resend time.
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.expect()
	f.clock.Step(59 * time.Minute)
	outcome, scope := f.reconcileScope()
	g.Expect(outcome).To(Equal(Terminal(reason, want)))
	g.Expect(scope.RolloutRecheckAt()).To(Equal(poolTestNow.Add(OperatingSystemUpdateResendAfter)))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).LastTransitionTime).To(Equal(ready.LastTransitionTime))
	g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue), "the workers run IBM's pool operating system")

	// An hour after the refused request the same request goes out again, and IBM refuses it again.
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "UBUNTU_18_64").Return(refusal)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(Terminal(reason, wantAt("2026-11-16T14:00:00Z"))))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(2)))

	// spec.operatingSystem corrected: the new value goes out at once.
	f.pool.Spec.OperatingSystem, f.pool.Generation = osNew, 3
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(nil)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(1)))
}

// testOSChangeRefused follows IBM's 403: OperatingSystemChangeRefused with IBM's text, both causes and the resend time;
// no request within the hour, the same request once it has passed.
func testOSChangeRefused(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, "RHCOS", "RHEL_9_64", "RHEL_9_64")
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "RHCOS").
		Return(osRefusal(http.StatusForbidden, "", "The worker pool's operating system is not suitable for an upgrade this way."))
	reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason
	outcome := f.reconcile()
	g.Expect(outcome.Kind).To(Equal(OutcomeTerminal))
	g.Expect(outcome.Reason).To(Equal(reason))
	ready := condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
	g.Expect(ready.Reason).To(Equal(reason))
	g.Expect(ready.Message).To(Equal("IBM refused to change the operating system of pool workers from RHEL_9_64 to RHCOS (HTTP 403): " +
		"The worker pool's operating system is not suitable for an upgrade this way.; IBM gives this answer for an operating system " +
		"it does not change this way (on OpenShift, IBM's way from RHEL to RHCOS is a new pool: add one with spec.operatingSystem " +
		"RHCOS and delete this one) and for a missing Operator role on Kubernetes Service of " + credentials.ControllerDescription +
		"; CAPIBM makes no other change to the pool and asks IBM again at 2026-11-16T13:00:00Z, or at once when " +
		"spec.operatingSystem changes"))

	f.expect()
	f.clock.Step(59 * time.Minute)
	outcome, scope := f.reconcileScope()
	g.Expect(outcome.Reason).To(Equal(reason))
	g.Expect(scope.RolloutRecheckAt()).To(Equal(poolTestNow.Add(time.Hour)))

	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "RHCOS").Return(nil)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(2)))
}

// testOSReplacementNotApplied follows a replacement that IBM brings back on the old operating system: w0 of an
// Automatic pool is replaced once for OperatingSystemChanged; its replacement w4 joins after IBM's pool showed the new
// operating system but runs the old one. CAPIBM then replaces neither w4 nor the three workers left (gomock fails the
// test on a second ReplaceWorker, and nothing is cordoned) and reports OperatingSystemNotApplied instead.
func testOSReplacementNotApplied(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, osNew, osNew, osOld)
	f.pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	replace := f.ibm.EXPECT().ReplaceWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0", true).Return(nil)
	gomock.InOrder(append(append(append(f.expect(), f.expect()...), f.expect()...), replace)...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.OperatingSystemObservedTime).To(Equal(metav1.NewTime(poolTestNow)), "IBM's pool first seen on osNew now")
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))

	// IBM deletes w0; its replacement w4 joins two minutes after the change, deployed and Ready, on the old operating
	// system although IBM lists the new one as its desired one.
	f.addReplacement(WorkerStateDeployed, poolTestNow.Add(2*time.Minute))
	w4 := &f.workers[len(f.workers)-1]
	w4.ActualOperatingSystem, w4.DesiredOperatingSystem = osOld, osNew
	f.clock.SetTime(poolTestNow.Add(3 * time.Minute))
	for range 2 {
		// WaitingForRemoval to WaitingForReplacement, then the replacement is Ready and the replace of w0 ends.
		f.expect()
		f.reconcile()
		f.clock.Step(30 * time.Second)
	}
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}), "the replace of w0 has ended")

	// Long after the cluster has settled, no worker is drained or replaced for its operating system.
	f.expect()
	f.clock.Step(DisruptionSettleDelay + time.Minute)
	g.Expect(f.reconcile()).To(Equal(Done()))
	g.Expect(f.cordoned()).To(BeEmpty())
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionFalse))
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemNotAppliedReason))
	g.Expect(f.upToDate().Message).To(Equal("worker w4 joined after IBM's pool workers showed " + osNew + " (2026-11-16T12:00:00Z) " +
		"and still runs another operating system: IBM did not give a worker it created since then the pool's operating " +
		"system, so CAPIBM replaces no worker of the pool for its operating system while such a worker remains (4 workers " +
		"run another operating system than " + osNew + "); check the pool and the workers at IBM (`ibmcloud ks worker-pool " +
		"get`, `ibmcloud ks worker get`), then replace them, for example with spec.rollout.after"))
	g.Expect(f.pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{{OperatingSystem: osOld, Count: 4}}))
}

// testOSResendTransient follows a 403 whose hourly resend gets no answer from IBM (a 502): the refusal of the earlier
// request is no longer kept as the record, so the resend waits out the usual grace, during which the pool goes on (a
// growth goes out), instead of holding the pool for another hour; after the grace the request goes out again.
func testOSResendTransient(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, "RHCOS", "RHEL_9_64", "RHEL_9_64")
	refusedReason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "RHCOS").
		Return(osRefusal(http.StatusForbidden, "", "The worker pool's operating system is not suitable for an upgrade this way."))
	g.Expect(f.reconcile().Reason).To(Equal(refusedReason))

	// An hour later the resend gets no answer.
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "RHCOS").
		Return(osRefusal(http.StatusBadGateway, "", ""))
	f.clock.Step(time.Hour)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeTransient))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(2)))
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Reason).NotTo(BeElementOf(refusedReason,
		infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason), "IBM refused nothing this time")

	// A minute later the pool goes on: the growth the MachinePool asks for goes out.
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.expect()
	f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))

	// The grace of the resend has passed: the request goes out again.
	f.machinePool.Spec.Replicas = ptr.To[int32](4)
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, "RHCOS").Return(nil)
	f.clock.SetTime(poolTestNow.Add(time.Hour + OperatingSystemUpdatePendingGrace))
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(3)))
}

// testOSControlPlaneNotDeployed follows IBM's 400 Ef9cc ("The master must be in the deployed state"), observed on IBM
// Cloud for updateMaster while the control plane was updating during a CA rotation step: it is no refusal of the
// operating system.
// WorkerPoolReady keeps the pool's readiness, no Warning event is emitted, WorkersUpToDate says when CAPIBM asks again,
// the pool goes on meanwhile (a growth goes out), and the request goes out again once its grace has passed.
func testOSControlPlaneNotDeployed(t *testing.T) {
	g := NewWithT(t)
	f := newOSFixture(t, osNew, osOld, osOld)
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(osRefusal(
		http.StatusBadRequest, "Ef9cc", "The cluster could not be updated. The master must be in the deployed state to perform and update."))
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	ready := condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
	g.Expect(ready.Status).To(Equal(metav1.ConditionTrue), "IBM refused nothing about the pool")
	g.Expect(f.events()).To(BeEmpty())
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
	g.Expect(f.upToDate().Message).To(Equal("IBM did not take the change of the operating system of pool workers from " + osOld +
		" to " + osNew + " (HTTP 400, code Ef9cc): The cluster could not be updated. The master must be in the deployed state " +
		"to perform and update.; IBM takes no change of a pool while the control plane is not deployed (for example while IBM " +
		"updates it or rotates its CA), so CAPIBM asks again at 2026-11-16T12:15:00Z"))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(1)))

	// The pool goes on meanwhile: the growth the MachinePool asks for goes out.
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	f.expect()
	f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil)
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason)))

	// The grace has passed: the request goes out again.
	f.machinePool.Spec.Replicas = ptr.To[int32](4)
	f.expect()
	f.ibm.EXPECT().SetWorkerPoolOperatingSystem(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, osNew).Return(nil)
	f.clock.SetTime(poolTestNow.Add(OperatingSystemUpdatePendingGrace))
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.OperatingSystemUpdate.Attempts).To(Equal(int32(2)))
}
