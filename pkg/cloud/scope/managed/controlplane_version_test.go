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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// The control plane version step tests cover the parts of controlplane_version.go that the controller tests
// (internal/controllers/managed) do not reach directly: the requeue mapping of every decision, the handling of every
// class of a failed call, the recheck time and the initialization gate. The flows themselves are tested through the
// controller.

func TestControlPlaneWaitOutcome(t *testing.T) {
	condition := func(status metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition, Status: status,
			Reason: reason, Message: "message of " + reason}
	}
	testCases := []struct {
		name         string
		action       ControlPlaneAction
		wantKind     OutcomeKind
		wantInterval Interval
	}{
		{name: "IBM shows an update", wantKind: OutcomeNotDone, wantInterval: IntervalVersionUpdate,
			action: ControlPlaneAction{UpdatePending: true, UpToDate: condition(metav1.ConditionTrue, "UpToDate"),
				RollingOut: controlPlaneRollingOut(true, "IBM is applying control plane patch 1.36.6_1541")}},
		{name: "up to date", wantKind: OutcomeDone, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionTrue, "UpToDate")}},
		{name: "a request waits for IBM", wantKind: OutcomeNotDone, wantInterval: IntervalVersionUpdate,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "UpgradePending")}},
		{name: "failed update waits for the retry", wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "UpgradeFailed")}},
		{name: "CA rotation", wantKind: OutcomeNotDone, wantInterval: IntervalCARotation,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByCARotation")}},
		{name: "cluster state", wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByClusterState")}},
		{name: "worker skew", wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByWorkerSkew")}},
		{name: "version skip", wantKind: OutcomeTerminal, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "VersionSkipNotAllowed")}},
		{name: "downgrade", wantKind: OutcomeTerminal, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "DowngradeNotAllowed")}},
		{name: "minor not offered", wantKind: OutcomeTerminal, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "VersionNotAvailable")}},
		{name: "kept refusal", wantKind: OutcomeTerminal, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "PermissionDenied")}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := controlPlaneWaitOutcome(tc.action)
			g.Expect(got.Kind).To(Equal(tc.wantKind))
			g.Expect(got.Interval).To(Equal(tc.wantInterval))
			if tc.wantKind == OutcomeTerminal {
				g.Expect(got.Reason).To(Equal(tc.action.UpToDate.Reason))
				g.Expect(got.Message).To(Equal(tc.action.UpToDate.Message))
			}
		})
	}
}

func TestControlPlaneCallFailed(t *testing.T) {
	identity := credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}
	apiError := func(status int) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers, StatusCode: status, Code: "E1234", IncidentID: "inc-7",
			RetryAfter: 2 * time.Minute}
	}
	testCases := []struct {
		name           string
		err            error
		wantKind       OutcomeKind
		wantInterval   Interval
		wantRetryAfter time.Duration
		wantInvalidate bool
	}{
		{name: "401 rebuilds the identity's authenticator", err: apiError(http.StatusUnauthorized), wantKind: OutcomeNotDone,
			wantInterval: IntervalSteadyState, wantInvalidate: true},
		{name: "429 waits for Retry-After", err: apiError(http.StatusTooManyRequests), wantKind: OutcomeRateLimited,
			wantRetryAfter: 2 * time.Minute},
		{name: "5xx is returned for the backoff", err: apiError(http.StatusBadGateway), wantKind: OutcomeTransient},
		{name: "a network error is returned for the backoff", err: errors.New("connection reset"), wantKind: OutcomeTransient},
		{name: "403 is looked at again at terminalRecheck", err: apiError(http.StatusForbidden), wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck},
		{name: "400 is looked at again at terminalRecheck", err: apiError(http.StatusBadRequest), wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck},
		{name: "404 is looked at again at terminalRecheck", err: apiError(http.StatusNotFound), wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			builder := &cpScopeBuilder{}
			cp := &controlplanev1.IBMCloudManagedControlPlane{}
			conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionFalse, Reason: "UpgradePending", Message: "m"})
			before := cp.DeepCopy()
			scope := &ControlPlaneScope{params: newCPScopeParams(builder), ControlPlane: cp}

			got := scope.controlPlaneCallFailed(context.Background(), &controlPlaneCallError{identity: identity,
				op: kubernetesservice.OpListWorkers, action: "listing the workers of IBM cluster c1", err: tc.err})

			g.Expect(got.Kind).To(Equal(tc.wantKind))
			g.Expect(got.Interval).To(Equal(tc.wantInterval))
			if tc.wantRetryAfter > 0 {
				g.Expect(got.RetryAfter).To(BeNumerically(">=", tc.wantRetryAfter))
			}
			if tc.wantKind == OutcomeTransient {
				g.Expect(got.Err).To(MatchError(ContainSubstring("listing the workers of IBM cluster c1")))
			}
			if tc.wantInvalidate {
				g.Expect(builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
			} else {
				g.Expect(builder.invalidated).To(BeEmpty())
			}
			g.Expect(cp).To(Equal(before), "a failed call of the step writes no condition")
		})
	}
}

func TestControlPlaneScopeControlPlaneVersionRequeueAfter(t *testing.T) {
	now := time.Date(2026, 11, 16, 3, 5, 30, 0, time.UTC)
	testCases := []struct {
		name      string
		recheckAt time.Time
		want      time.Duration
	}{
		{name: "no recheck time", want: 0},
		{name: "a future recheck time", recheckAt: now.Add(10 * time.Minute), want: 10 * time.Minute},
		{name: "a recheck time already reached waits one second", recheckAt: now.Add(-time.Second), want: time.Second},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			params := newCPScopeParams(&cpScopeBuilder{})
			params.Clock = clocktesting.NewFakePassiveClock(now)
			scope := &ControlPlaneScope{params: params, controlPlaneStep: controlPlaneVersionStep{outcome: Done(), recheckAt: tc.recheckAt}}
			g.Expect(scope.ControlPlaneVersionRequeueAfter()).To(Equal(tc.want))
			g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Done()))
		})
	}
}

// TestReconcileControlPlaneVersionWaitsForInitialization checks that the control plane version step runs only after
// initialization: an uninitialized control plane gets no condition, no IBM call (gomock fails the test on one) and no
// outcome.
func TestReconcileControlPlaneVersionWaitsForInitialization(t *testing.T) {
	for _, initialized := range []*bool{nil, ptr.To(false)} {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
		cp.Status.Initialization.ControlPlaneInitialized = initialized
		scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
		g.Expect(err).NotTo(HaveOccurred())
		scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: "us-south"}}

		scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537"}, Done())

		g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Outcome{}))
		g.Expect(scope.ControlPlaneVersionRequeueAfter()).To(BeZero())
		g.Expect(cp.Status.Conditions).To(BeEmpty())
	}
}

// TestReconcileControlPlaneVersionAfterTheAccessSteps checks that IBM's Retry-After of a call of the access steps holds
// the calls of the control plane version step as well: after a RateLimited flow the step makes no IBM call (gomock
// fails the test on one), writes no condition and reports no outcome, so the controller keeps the flow's requeue. Every
// other outcome of the access steps lets the step run; its first call, ListVersions for a raised spec, is answered with
// a 403 here so that the step ends at once.
func TestReconcileControlPlaneVersionAfterTheAccessSteps(t *testing.T) {
	testCases := []struct {
		name    string
		flow    Outcome
		wantRun bool
	}{
		{name: "a rate limit of the access steps holds every call until Retry-After", flow: RateLimited(10 * time.Minute)},
		{name: "a steady flow runs the step", flow: Done(), wantRun: true},
		{name: "a waiting flow runs the step", flow: NotDone(IntervalTerminalRecheck, "CredentialFetchFailed"), wantRun: true},
		{name: "a transient failure of the flow runs the step", flow: Transient(errors.New("boom")), wantRun: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			if tc.wantRun {
				kube.EXPECT().ListVersions(gomock.Any()).Return(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions,
					StatusCode: http.StatusForbidden})
			}
			cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
				Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
			cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
			scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
			g.Expect(err).NotTo(HaveOccurred())
			scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: "us-south"}}

			scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537"}, tc.flow)

			if !tc.wantRun {
				g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Outcome{}))
				g.Expect(scope.ControlPlaneVersionRequeueAfter()).To(BeZero())
				g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
				g.Expect(cp.Status.Conditions).To(BeEmpty())
				return
			}
			g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(NotDone(IntervalTerminalRecheck, "")),
				"the 403 of ListVersions ended the step (controlPlaneCallFailed)")
		})
	}
}

// TestReconcileControlPlaneVersionRejectedInput checks that a masterKubeVersion CAPIBM cannot parse makes no IBM call,
// writes no condition and waits for the steady poll instead of an error backoff.
func TestReconcileControlPlaneVersionRejectedInput(t *testing.T) {
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
		Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
	g.Expect(err).NotTo(HaveOccurred())

	scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "not-a-version"}, Done())

	g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Done()))
	g.Expect(cp.Status.Conditions).To(BeEmpty())
}

func TestControlPlaneConditionCopy(t *testing.T) {
	g := NewWithT(t)
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	g.Expect(controlPlaneConditionCopy(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(BeNil())
	conditions.Set(cp, controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason, "refused"))
	copied := controlPlaneConditionCopy(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	conditions.Set(cp, controlPlaneCondition(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason, "requested"))
	g.Expect(copied.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason),
		"a later Set does not change the copy a decision read")
	g.Expect(copied.Message).To(Equal("refused"))
}
