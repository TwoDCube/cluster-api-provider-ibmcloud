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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// The outbound traffic protection tests run Reconcile of a bound, initialized control plane that runs
// spec.version (so the control plane version step requests nothing) through the outbound traffic protection step, first
// on the fake client with gomock (every IBM call is expected), then through the API server with a manager, to show that
// a change, its confirmation and a refusal settle without a hot loop. The create request's mapping of the field is
// covered here too, because it is what a cluster created Disabled starts from.

// otpProtectionCluster returns the bound IKS cluster, normal, with IBM's outbound traffic protection value protection.
func otpProtectionCluster(protection string) *kubernetesservice.Cluster {
	c := cpCluster("normal")
	c.OutboundTrafficProtection = protection
	return c
}

// withProtection sets spec.outboundTrafficProtection of the fixture's control plane.
func withProtection(value controlplanev1.OutboundTrafficProtectionPolicy) func(objs *cpObjects) {
	return func(objs *cpObjects) { objs.cp.Spec.OutboundTrafficProtection = value }
}

// otpCondition returns the OutboundTrafficProtectionUpToDate condition of the persisted control plane.
func (f *cpFixture) otpCondition() *metav1.Condition {
	return conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
}

// expectProtectionChange expects one SetOutboundTrafficProtection of the bound cluster to protection, answered with
// answer. Before it answers, it checks that the request is on record in the API server
// (status.outboundTrafficProtectionChange at the fake clock's time, and the Changing condition).
func (f *cpFixture) expectProtectionChange(protection string, answer error) *gomock.Call {
	return f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), cpIKSClusterID, testResourceGroupID, protection).DoAndReturn(
		func(context.Context, string, string, string) error {
			persisted := f.controlPlane()
			if !persisted.Status.OutboundTrafficProtectionChange.LastRequestTime.Time.Equal(f.clock.Now()) {
				f.t.Errorf("SetOutboundTrafficProtection was called before the request was persisted: %+v",
					persisted.Status.OutboundTrafficProtectionChange)
			}
			if reason := conditions.GetReason(persisted, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition); reason != controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason {
				f.t.Errorf("SetOutboundTrafficProtection was called before the Changing condition was persisted: %q", reason)
			}
			return answer
		})
}

func TestControlPlaneOutboundTrafficProtection(t *testing.T) {
	t.Run("a cluster IBM reports enabled is changed to Disabled, confirmed at the next poll, and settles", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
		f.expectUpgrades()
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("enabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled, nil),
		)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, time.Minute+6*time.Second)
		cp := f.controlPlane()
		g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionEnabled), "status follows IBM")
		g.Expect(cp.Status.OutboundTrafficProtectionChange.Value).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled))
		g.Expect(cp.Status.OutboundTrafficProtectionChange.Attempts).To(Equal(int32(1)))
		g.Expect(cp.Status.OutboundTrafficProtectionChange.AcceptedTime.IsZero()).To(BeFalse())
		condition := f.otpCondition()
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason))
		g.Expect(condition.Message).To(ContainSubstring("and IBM accepted it; IBM still reports Enabled"))
		g.Expect(f.events()).To(ContainElement(HavePrefix("Normal OutboundTrafficProtectionChanged IBM accepted CAPIBM's request " +
			"to disable outbound traffic protection of IBM cluster iksclusterid00000001")))

		// The next poll, a minute later, finds IBM reporting the new value: True, the record cleared, no other call.
		f.clock.SetTime(f.clock.Now().Add(time.Minute))
		f.expectObserve(otpProtectionCluster("disabled"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		cp = f.controlPlane()
		g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled))
		g.Expect(cp.Status.OutboundTrafficProtectionChange).To(BeZero())
		condition = f.otpCondition()
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(condition.Message).To(Equal("IBM reports outbound traffic protection Disabled for IBM cluster iksclusterid00000001"))

		// And the reconcile after it writes nothing.
		patches := f.patches()
		f.expectObserve(otpProtectionCluster("disabled"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.patches()).To(HaveLen(len(patches)))
	})

	t.Run("a change made outside CAPIBM is changed back", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", withProtection(controlplanev1.OutboundTrafficProtectionEnabled))
		f.expectUpgrades()
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("disabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionEnabled, nil),
		)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.OutboundTrafficProtectionChange.Value).To(Equal(controlplanev1.OutboundTrafficProtectionEnabled),
			"an explicit spec.outboundTrafficProtection is the truth")
	})

	t.Run("a bound cluster without the field is left as IBM reports it", func(t *testing.T) {
		// A control plane written before the field existed, or one that binds an existing cluster through "Recovering
		// ownership", has no spec.outboundTrafficProtection: CAPIBM must not cut or open the egress of the running cluster.
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		f.expectUpgrades()
		f.expectObserve(otpProtectionCluster("disabled"))
		// No SetOutboundTrafficProtection: gomock fails the test on a call.

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled), "status reports IBM's value")
		g.Expect(cp.Status.OutboundTrafficProtectionChange).To(BeZero())
		condition := f.otpCondition()
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason))
		g.Expect(condition.Message).To(ContainSubstring("IBM reports outbound traffic protection Disabled for IBM cluster iksclusterid00000001"))
		g.Expect(f.events()).NotTo(ContainElement(ContainSubstring("OutboundTrafficProtection")))
	})

	t.Run("a busy answer waits like a lost answer and is sent again after the backoff, without a refusal", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
		f.expectUpgrades()
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("enabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled,
				ibmErrorWithIncident(kubernetesservice.OpSetOutboundTrafficProtection, http.StatusConflict, "E27fd", "incident-1")),
		)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, time.Minute+6*time.Second)
		condition := f.otpCondition()
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason))
		g.Expect(condition.Message).To(ContainSubstring("with HTTP 409 (IBM code E27fd): a step of a CA rotation of the cluster is in progress"))
		g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Warning OutboundTrafficProtectionChangeRefused")))

		// A minute later the backoff of the first request is over, and the change is sent again.
		f.clock.SetTime(f.clock.Now().Add(time.Minute))
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("enabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled, nil),
		)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.OutboundTrafficProtectionChange.Attempts).To(Equal(int32(2)))
	})

	t.Run("IBM not reporting it is Unknown and sends nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
		f.expectUpgrades()
		f.expectObserve(otpProtectionCluster(""))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		condition := f.otpCondition()
		g.Expect(condition.Status).To(Equal(metav1.ConditionUnknown))
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason))
		g.Expect(f.controlPlane().Status.OutboundTrafficProtection).To(BeEmpty())
	})

	t.Run("a refusal is held for an hour, and the hold brings the next request", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
		f.expectUpgrades()
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("enabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled,
				ibmErrorWithIncident(kubernetesservice.OpSetOutboundTrafficProtection, http.StatusBadRequest, "E0000", "incident-1")),
		)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred(), "a refusal is a condition, not an error")
		condition := f.otpCondition()
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason))
		g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
		g.Expect(f.events()).To(ContainElement(HavePrefix("Warning OutboundTrafficProtectionChangeRefused")))

		// Within the hold the next reconcile writes nothing and calls nothing but GetCluster.
		patches := f.patches()
		f.clock.SetTime(f.clock.Now().Add(30 * time.Minute))
		f.expectObserve(otpProtectionCluster("enabled"))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.patches()).To(HaveLen(len(patches)))
		expectRequeue(g, result, 5*time.Minute)

		// After the hold the request is sent again as the second attempt.
		f.clock.SetTime(f.clock.Now().Add(30 * time.Minute))
		// An hour on, the versions cache of the control plane version step asks IBM again.
		f.expectUpgrades()
		gomock.InOrder(
			f.expectObserve(otpProtectionCluster("enabled")),
			f.expectProtectionChange(kubernetesservice.OutboundTrafficProtectionDisabled, nil),
		)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.OutboundTrafficProtectionChange.Attempts).To(Equal(int32(2)))
	})

	t.Run("a control plane update CAPIBM requests in the same reconcile holds the change", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withProtection(controlplanev1.OutboundTrafficProtectionDisabled))
		f.expectUpgrades()
		f.expectRequest(otpProtectionCluster("enabled"), controlPlaneTestWorkers("1.36.5_1540"), "1.37", nil)
		// No SetOutboundTrafficProtection: gomock fails the test on a call.

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := f.otpCondition()
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason))
		g.Expect(condition.Message).To(ContainSubstring("IBM shows the control plane update CAPIBM requested at"))
	})

	t.Run("a cluster created Disabled starts from a create request that disables it", func(t *testing.T) {
		g := NewWithT(t)
		objs := newCPObjects()
		withInitialPool(objs)
		objs.cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
		objs.infra.Spec.SecurityGroups = []infrav1.ResourceIdentifier{{Name: "allow-registry"}}
		objs.infra.Status.SecurityGroups = []infrav1.ResolvedResource{{ID: "r006-sg-1", Name: "allow-registry"}}
		f := newCPFixture(t, objs)
		var sent kubernetesservice.CreateClusterRequest
		gomock.InOrder(
			f.expectLookupByName(nil),
			f.kube.EXPECT().ListVersions(gomock.Any()).Return(cpOfferedVersions(), nil),
			f.expectCreate(&kubernetesservice.CreateClusterResult{ClusterID: cpIKSClusterID}, nil).
				Do(func(_ context.Context, req kubernetesservice.CreateClusterRequest) { sent = req }),
		)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(sent.OutboundTrafficProtectionDisabled).To(BeTrue())
		g.Expect(sent.SecurityGroupIDs).To(Equal([]string{"r006-sg-1"}))
		g.Expect(sent.NetworkPlugin).To(BeEmpty(), "IKS sends no network plugin")
	})
}

func TestMergeDayTwoSteps(t *testing.T) {
	notDone := func(interval managedscope.Interval) managedscope.Outcome {
		return managedscope.NotDone(interval, "Reason")
	}
	failure := managedscope.Transient(errors.New("boom"))
	testCases := []struct {
		name        string
		steps       []dayTwoStep
		want        managedscope.Outcome
		wantRecheck time.Duration
	}{
		{name: "no step ran", steps: []dayTwoStep{{}, {}}},
		{name: "one step ran", steps: []dayTwoStep{{}, {outcome: notDone(managedscope.IntervalSteadyState), recheck: time.Minute}},
			want: notDone(managedscope.IntervalSteadyState), wantRecheck: time.Minute},
		{name: "the earlier requeue wins", steps: []dayTwoStep{{outcome: notDone(managedscope.IntervalVersionUpdate)},
			{outcome: notDone(managedscope.IntervalSteadyState)}}, want: notDone(managedscope.IntervalVersionUpdate)},
		{name: "a step that is Done never shortens the requeue", steps: []dayTwoStep{{outcome: managedscope.Done()},
			{outcome: notDone(managedscope.IntervalSteadyState)}}, want: notDone(managedscope.IntervalSteadyState)},
		{name: "a Terminal recheck loses to an earlier NotDone", steps: []dayTwoStep{{outcome: managedscope.Terminal("A", "a")},
			{outcome: notDone(managedscope.IntervalSteadyState)}}, want: notDone(managedscope.IntervalSteadyState)},
		{name: "an error wins", steps: []dayTwoStep{{outcome: notDone(managedscope.IntervalCARotation)}, {outcome: failure}}, want: failure},
		{name: "a rate limit wins over a requeue", steps: []dayTwoStep{{outcome: managedscope.RateLimited(time.Minute)},
			{outcome: notDone(managedscope.IntervalCARotation)}}, want: managedscope.RateLimited(time.Minute)},
		{name: "the longer Retry-After wins", steps: []dayTwoStep{{outcome: managedscope.RateLimited(time.Minute)},
			{outcome: managedscope.RateLimited(2 * time.Minute)}}, want: managedscope.RateLimited(2 * time.Minute)},
		// Two Done steps with a recheck time become the steady poll, so that resultWithControlPlaneVersion applies the
		// recheck time (a rotation scheduled for later); the earliest one is kept.
		{name: "the earliest recheck is kept", steps: []dayTwoStep{{outcome: managedscope.Done(), recheck: time.Hour},
			{outcome: managedscope.Done(), recheck: time.Minute}}, want: managedscope.NotDone(managedscope.IntervalSteadyState, ""),
			wantRecheck: time.Minute},
		{name: "Done without a recheck stays Done", steps: []dayTwoStep{{outcome: managedscope.Done()}, {outcome: managedscope.Done()}},
			want: managedscope.Done()},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, recheck, err := mergeDayTwoSteps(context.Background(), tc.steps...)
			g.Expect(err).NotTo(HaveOccurred())
			if tc.want.Err != nil {
				g.Expect(got.Err).To(MatchError(tc.want.Err))
				got.Err, tc.want.Err = nil, nil
			}
			g.Expect(got).To(Equal(tc.want))
			g.Expect(recheck).To(Equal(tc.wantRecheck))
		})
	}

	t.Run("an unknown interval is a programming error", func(t *testing.T) {
		g := NewWithT(t)
		_, _, err := mergeDayTwoSteps(context.Background(), dayTwoStep{outcome: notDone("Other")})
		g.Expect(err).To(MatchError(ContainSubstring(`unknown requeue interval "Other"`)))
	})

	t.Run("a Terminal step that does not win is logged", func(t *testing.T) {
		g := NewWithT(t)
		var logged []string
		var mu sync.Mutex
		log := logr.New(&recordingSink{record: func(message string) { mu.Lock(); logged = append(logged, message); mu.Unlock() }})
		_, _, err := mergeDayTwoSteps(logr.NewContext(context.Background(), log),
			dayTwoStep{outcome: managedscope.Terminal("A", "needs a human")}, dayTwoStep{outcome: failure})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(logged).To(ContainElement("The control plane needs a human"))
	})
}

// recordingSink is a logr.LogSink that hands every message to record.
type recordingSink struct {
	record func(message string)
}

// Init implements logr.LogSink.
func (s *recordingSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink.
func (s *recordingSink) Enabled(int) bool { return true }

// Info implements logr.LogSink.
func (s *recordingSink) Info(_ int, message string, _ ...any) { s.record(message) }

// Error implements logr.LogSink.
func (s *recordingSink) Error(_ error, message string, _ ...any) { s.record(message) }

// WithValues implements logr.LogSink.
func (s *recordingSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *recordingSink) WithName(string) logr.LogSink { return s }

// otpEnvtestIBM is an IBM cluster whose outbound traffic protection changes when CAPIBM asks: SetOutboundTrafficProtection
// answers with answer and, when it accepts, the next GetCluster reports the new value.
type otpEnvtestIBM struct {
	mu         sync.Mutex
	protection string
	answer     error
	gets       atomic.Int64
	changes    atomic.Int64
	sent       []string
}

// cluster returns the IBM cluster as GetCluster reports it now.
func (i *otpEnvtestIBM) cluster() *kubernetesservice.Cluster {
	i.mu.Lock()
	defer i.mu.Unlock()
	return otpProtectionCluster(i.protection)
}

// change applies CAPIBM's request unless the configured answer refuses it.
func (i *otpEnvtestIBM) change(protection string) error {
	i.changes.Add(1)
	i.mu.Lock()
	defer i.mu.Unlock()
	i.sent = append(i.sent, protection)
	if i.answer == nil {
		i.protection = protection
	}
	return i.answer
}

// requests returns the values CAPIBM asked for, in order.
func (i *otpEnvtestIBM) requests() []string {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]string(nil), i.sent...)
}

// TestControlPlaneEnvtestOutboundTrafficProtection runs the manager against the API server: a cluster IBM reports
// enabled is changed to the Disabled spec with one request and confirmed; a spec flip back to Enabled sends one more;
// and a refused request settles with one request and no hot loop.
func TestControlPlaneEnvtestOutboundTrafficProtection(t *testing.T) {
	start := func(t *testing.T, ibm *otpEnvtestIBM) func() *controlplanev1.IBMCloudManagedControlPlane {
		t.Helper()
		g := NewWithT(t)
		namespace := newTestNamespace(t, "cp-outbound")
		key := createEnvtestVersionTestControlPlane(t, namespace)
		// createEnvtestVersionTestControlPlane raises spec.version for the control plane tests; this test keeps the
		// control plane on it.
		cp := getEnvtestControlPlane(t, key)
		cp.Spec.Version = "1.36"
		cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
		g.Expect(testEnv.Update(ctx, cp)).To(Succeed())

		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).DoAndReturn(
			func(context.Context, string, string) (*kubernetesservice.Cluster, error) {
				ibm.gets.Add(1)
				return ibm.cluster(), nil
			}).AnyTimes()
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(controlPlaneTestUpgrades(), nil).AnyTimes()
		kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), cpIKSClusterID, testResourceGroupID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _, protection string) error { return ibm.change(protection) }).AnyTimes()
		prober := &kubeconfigProber{t: t}
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		startVersionTestManager(t, namespace, kube, prober)
		return func() *controlplanev1.IBMCloudManagedControlPlane { return getEnvtestControlPlane(t, key) }
	}
	expectReason := func(g Gomega, cp *controlplanev1.IBMCloudManagedControlPlane, reason string) {
		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Reason).To(Equal(reason), condition.Message)
	}

	t.Run("change_confirm_and_flip_back", func(t *testing.T) {
		t.Parallel()
		g := NewWithT(t)
		ibm := &otpEnvtestIBM{protection: kubernetesservice.OutboundTrafficProtectionEnabled}
		get := start(t, ibm)

		// The change is sent once, and the one-minute confirm poll is not needed: the status patch of the request
		// starts the reconcile that reads IBM's new value.
		g.Eventually(func(g Gomega) {
			cp := get()
			expectReason(g, cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason)
			g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled))
			g.Expect(cp.Status.OutboundTrafficProtectionChange).To(BeZero())
		}, 30*time.Second, 100*time.Millisecond).Should(Succeed())
		g.Expect(ibm.requests()).To(Equal([]string{kubernetesservice.OutboundTrafficProtectionDisabled}))

		cp := get()
		cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionEnabled
		g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
		g.Eventually(func(g Gomega) {
			cp := get()
			g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionEnabled))
			expectReason(g, cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason)
		}, 30*time.Second, 100*time.Millisecond).Should(Succeed())
		g.Expect(ibm.requests()).To(Equal([]string{kubernetesservice.OutboundTrafficProtectionDisabled,
			kubernetesservice.OutboundTrafficProtectionEnabled}))
		g.Consistently(ibm.changes.Load, noHotLoopWindow, 100*time.Millisecond).Should(Equal(int64(2)))
	})

	t.Run("refusal_settles", func(t *testing.T) {
		t.Parallel()
		g := NewWithT(t)
		ibm := &otpEnvtestIBM{protection: kubernetesservice.OutboundTrafficProtectionEnabled,
			answer: ibmErrorWithIncident(kubernetesservice.OpSetOutboundTrafficProtection, http.StatusBadRequest, "E0000", "incident-1")}
		get := start(t, ibm)

		g.Eventually(func(g Gomega) {
			cp := get()
			expectReason(g, cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason)
			g.Expect(cp.Status.OutboundTrafficProtectionChange.Attempts).To(Equal(int32(1)))
		}, 30*time.Second, 100*time.Millisecond).Should(Succeed())

		settled := int64(-1)
		g.Eventually(func() bool {
			n := ibm.gets.Load()
			stable := n == settled
			settled = n
			return stable
		}, 10*time.Second, 500*time.Millisecond).Should(BeTrue(), "GetCluster calls keep growing")
		g.Consistently(ibm.gets.Load, noHotLoopWindow, 100*time.Millisecond).Should(Equal(settled))
		g.Expect(ibm.changes.Load()).To(Equal(int64(1)), "a refused change is not sent again within the hold")
		g.Expect(ptr.Deref(get().Status.Initialization.ControlPlaneInitialized, false)).To(BeTrue())
	})
}
