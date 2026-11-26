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
		caRotation   string
		wantKind     OutcomeKind
		wantInterval Interval
	}{
		{name: "IBM shows an update", wantKind: OutcomeNotDone, wantInterval: IntervalVersionUpdate,
			action: ControlPlaneAction{UpdatePending: true, UpToDate: condition(metav1.ConditionTrue, "UpToDate"),
				RollingOut: controlPlaneRollingOut(true, "IBM is applying control plane patch 1.36.6_1541")}},
		{name: "up to date", wantKind: OutcomeDone, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionTrue, "UpToDate")}},
		{name: "a request waits for IBM", wantKind: OutcomeNotDone, wantInterval: IntervalVersionUpdate,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "UpgradePending")}},
		// A failed update needs IBM support and is never requested again.
		{name: "failed update is terminal", wantKind: OutcomeTerminal,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "UpgradeFailed")}},
		// A canceled update waits for the user's fix; RecheckAt brings the resend.
		{name: "canceled update waits at the steady interval", wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState,
			action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "UpgradeCanceled")}},
		// Row 4 polls every minute only while IBM works on a step of the CA rotation; while IBM waits for the owner's
		// ca rotate, or reports a status CAPIBM does not know, the hold can last for days and polls at the steady interval.
		{name: "CA rotation: IBM creates the new CA", caRotation: CARotationStatusCreateInProgress, wantKind: OutcomeNotDone,
			wantInterval: IntervalCARotation, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByCARotation")}},
		{name: "CA rotation: IBM waits for the owner", caRotation: CARotationStatusReadyForRotation, wantKind: OutcomeNotDone,
			wantInterval: IntervalSteadyState, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByCARotation")}},
		{name: "CA rotation: IBM rotates", caRotation: CARotationStatusRotating, wantKind: OutcomeNotDone,
			wantInterval: IntervalCARotation, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByCARotation")}},
		{name: "CA rotation: unknown status", caRotation: "rotation_paused", wantKind: OutcomeNotDone,
			wantInterval: IntervalSteadyState, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByCARotation")}},
		{name: "a finished CA rotation does not shorten another hold", caRotation: CARotationStatusComplete, wantKind: OutcomeNotDone,
			wantInterval: IntervalSteadyState, action: ControlPlaneAction{UpToDate: condition(metav1.ConditionFalse, "BlockedByClusterState")}},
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
			got := controlPlaneWaitOutcome(tc.action, tc.caRotation)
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
			g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(NotDone(IntervalTerminalRecheck,
				controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason)),
				"the 403 of ListVersions ended the step (controlPlaneInputFailed)")
			g.Expect(conditions.GetReason(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(
				Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason))
		})
	}
}

// TestReconcileControlPlaneVersionUnparsableControlPlane checks in the scope that a masterKubeVersion CAPIBM cannot
// parse makes no IBM call (gomock fails the test on one), replaces an earlier True with
// VersionUpToDate=Unknown/UnparsableVersion, leaves RollingOut as it is, and waits for the steady poll
// instead of an error backoff. Once IBM reports a version that parses, the next run makes the normal decision: the
// Unknown is no record that holds anything.
func TestReconcileControlPlaneVersionUnparsableControlPlane(t *testing.T) {
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
		Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
	cp.Generation = 4
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
		Message: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"})
	conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: metav1.ConditionTrue,
		Reason:  controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason,
		Message: "IBM is updating the control plane to 1.37.1_1517"})
	rollingBefore := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition).DeepCopy()
	scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
	g.Expect(err).NotTo(HaveOccurred())
	scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: "us-south"}}

	scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "not-a-version"}, Done())

	reason := controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason
	g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(NotDone(IntervalSteadyState, reason)))
	g.Expect(scope.ControlPlaneVersionRequeueAfter()).To(BeZero())
	upToDate := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	g.Expect(upToDate.Status).To(Equal(metav1.ConditionUnknown))
	g.Expect(upToDate.Reason).To(Equal(reason))
	g.Expect(upToDate.Message).To(Equal(`IBM reports control plane version "not-a-version" for IBM cluster c1, which CAPIBM cannot parse, ` +
		"so it cannot tell whether the control plane runs spec.version 1.37; CAPIBM requests no control plane update until IBM " +
		"reports a version it can parse"))
	g.Expect(upToDate.ObservedGeneration).To(Equal(int64(4)))
	g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)).To(Equal(rollingBefore),
		"RollingOut is left as it is")
	g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())

	// IBM reports a version that parses again, the minor spec.version asks for: row 3 replaces the Unknown
	// with True and RollingOut is reported again. The only IBM call is the listing of the newer minors for status.
	kube.EXPECT().ListVersions(gomock.Any()).Return(&kubernetesservice.Versions{
		Kubernetes: []kubernetesservice.ReleaseVersion{{Major: 1, Minor: 37, Patch: 1}}}, nil)
	scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.37.1_1517",
		TargetVersion: "1.37.1_1517"}, Done())

	g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Done()))
	upToDate = conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue))
	g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
	g.Expect(upToDate.Message).To(HavePrefix("the control plane runs 1.37.1_1517, minor 1.37 as spec.version asks"))
	rolling := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)
	g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(rolling.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneNotRollingOutReason))
	g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
}

// TestReconcileControlPlaneVersionKeepsAVersionSkipRefusal checks the refusal row in the scope: IBM's version-skip
// refusal of the request on record, which the refusal row keeps until the spec changes, survives a failed ListVersions
// (the listing comes before that row), and once the listing works again it is still kept, after the retry time of row
// 11 too, so no further UpdateControlPlaneVersion is sent (gomock fails the test on one).
func TestReconcileControlPlaneVersionKeepsAVersionSkipRefusal(t *testing.T) {
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	const refused = "IBM refused the control plane update to 1.37 as a version skip; set spec.version to the control plane's " +
		"next minor; CAPIBM requests no update until the spec changes"
	cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
		Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
	cp.Generation = 4
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
	clk := params.Clock.(*clocktesting.FakePassiveClock)
	cp.Status.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{Version: "1.37", LastRequestTime: metav1.NewTime(clk.Now().Add(-10 * time.Minute)),
		Attempts: 1}
	conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
		Message: refused})
	kept := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).DeepCopy()
	run := func() Outcome {
		scope, err := NewControlPlaneScope(params, &clusterv1.Cluster{}, cp, cpNoPersist)
		g.Expect(err).NotTo(HaveOccurred())
		scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: "us-south"}}
		scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537",
			TargetVersion: "1.36.5_1537"}, Done())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(Equal(kept),
			"the refusal stays as IBM's answer wrote it")
		g.Expect(cp.Status.VersionUpdateRequest.Attempts).To(Equal(int32(1)), "no UpdateControlPlaneVersion")
		return scope.ControlPlaneVersionOutcome()
	}

	kube.EXPECT().ListVersions(gomock.Any()).Return(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions,
		StatusCode: http.StatusForbidden, Code: "E3c1a"})
	g.Expect(run()).To(Equal(NotDone(IntervalTerminalRecheck, kept.Reason)), "the failed listing is looked at again at the next poll")

	// The listing works again two hours later, past the retry time of row 11 (1 hour after one attempt).
	clk.SetTime(clk.Now().Add(2 * time.Hour))
	kube.EXPECT().ListVersions(gomock.Any()).Return(&kubernetesservice.Versions{
		Kubernetes: []kubernetesservice.ReleaseVersion{{Major: 1, Minor: 36, Patch: 5}, {Major: 1, Minor: 37, Patch: 1}}}, nil)
	g.Expect(run()).To(Equal(Terminal(kept.Reason, refused)), "the refusal row keeps it until the spec changes")
}

// TestReconcileControlPlaneVersionRejectedInput checks that an input of CAPIBM's own that does not parse (here a
// status.versionUpdateRequest.version written by hand) makes no IBM call, writes no condition and waits for the steady
// poll instead of an error backoff.
func TestReconcileControlPlaneVersionRejectedInput(t *testing.T) {
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
		Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	cp.Status.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{Version: "v1.37", LastRequestTime: metav1.Now(), Attempts: 1}
	scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
	g.Expect(err).NotTo(HaveOccurred())

	scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537"}, Done())

	g.Expect(scope.ControlPlaneVersionOutcome()).To(Equal(Done()))
	g.Expect(cp.Status.Conditions).To(BeEmpty())
}

// TestControlPlaneInputFailed checks in the scope that a definitive failure of an input call after a raise of
// spec.version replaces the stale True of the old minor with False (PermissionDenied or IBMAPIError) and
// requeues at terminalRecheck with that reason; every other answer leaves the condition as it is and keeps its own
// handling (controlPlaneCallFailed). The same failure with a new incident ID changes nothing.
func TestControlPlaneInputFailed(t *testing.T) {
	identity := credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}
	answer := func(status int, incident string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers, StatusCode: status, Code: "E1234",
			IncidentID: incident, RetryAfter: 2 * time.Minute}
	}
	const stale = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"
	const call = "listing the workers of IBM cluster c1"
	testCases := []struct {
		name    string
		desired string
		// err is IBM's answer; incident makes a second answer of the same kind with another incident ID.
		err      func(incident string) error
		wantKind OutcomeKind
		// wantInterval is the requeue of a NotDone outcome.
		wantInterval Interval
		// wantReason and wantMessage are the condition's; wantReason "" keeps the stale True.
		wantReason     string
		wantMessage    string
		wantInvalidate bool
	}{
		{name: "403 replaces the stale True with PermissionDenied", desired: "1.37",
			err: func(incident string) error { return answer(http.StatusForbidden, incident) }, wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck, wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + call + " with HTTP 403 (IBM code E1234), so the control plane update to " +
				"1.37 waits: the credentials of the CAPIBM controller identity need the Administrator platform role and the " +
				"Manager service role of Kubernetes Service on the cluster's resource group; CAPIBM tries again at the next poll " +
				"of the control plane"},
		{name: "404 replaces the stale True with IBMAPIError", desired: "1.37",
			err: func(incident string) error { return answer(http.StatusNotFound, incident) }, wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck, wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + call + " with HTTP 404 (IBM code E1234), so the control plane update to " +
				"1.37 waits; CAPIBM tries again at the next poll of the control plane, and the controller log has IBM's description"},
		{name: "400 replaces the stale True with IBMAPIError", desired: "1.37",
			err: func(incident string) error { return answer(http.StatusBadRequest, incident) }, wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck, wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + call + " with HTTP 400 (IBM code E1234), so the control plane update to " +
				"1.37 waits; CAPIBM tries again at the next poll of the control plane, and the controller log has IBM's description"},
		{name: "a 401 keeps the condition and rebuilds the authenticator", desired: "1.37", wantInvalidate: true,
			err: func(incident string) error { return answer(http.StatusUnauthorized, incident) }, wantKind: OutcomeNotDone,
			wantInterval: IntervalSteadyState},
		{name: "a 429 keeps the condition", desired: "1.37", wantKind: OutcomeRateLimited,
			err: func(incident string) error { return answer(http.StatusTooManyRequests, incident) }},
		{name: "a 5xx keeps the condition", desired: "1.37", wantKind: OutcomeTransient,
			err: func(incident string) error { return answer(http.StatusBadGateway, incident) }},
		{name: "a network error keeps the condition", desired: "1.37", wantKind: OutcomeTransient,
			err: func(string) error { return errors.New("connection reset") }},
		{name: "a spec on the control plane's minor keeps its condition", desired: "1.36", wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck, err: func(incident string) error { return answer(http.StatusForbidden, incident) }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := &controlplanev1.IBMCloudManagedControlPlane{}
			cp.Generation = 2
			conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason, Message: stale})
			cp.Generation = 3 // spec.version was raised after the True was written
			builder := &cpScopeBuilder{}
			scope := &ControlPlaneScope{params: newCPScopeParams(builder), ControlPlane: cp}
			in := ControlPlaneVersionInput{Distribution: controlplanev1.DistributionKubernetes, DesiredVersion: tc.desired, Generation: 3,
				Cluster: &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537"}, Now: time.Now()}
			failed := func(incident string) Outcome {
				return scope.controlPlaneInputFailed(context.Background(), in, &controlPlaneCallError{identity: identity,
					op: kubernetesservice.OpListWorkers, action: call, err: tc.err(incident)})
			}

			got := failed("incident-a")

			g.Expect(got.Kind).To(Equal(tc.wantKind))
			g.Expect(got.Interval).To(Equal(tc.wantInterval))
			if tc.wantInvalidate {
				g.Expect(builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
			} else {
				g.Expect(builder.invalidated).To(BeEmpty())
			}
			upToDate := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
			if tc.wantReason == "" {
				g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(upToDate.Message).To(Equal(stale), "the condition is left as it is")
				g.Expect(upToDate.ObservedGeneration).To(Equal(int64(2)))
				if got.Kind == OutcomeNotDone {
					g.Expect(got.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
				}
				return
			}
			g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(upToDate.Reason).To(Equal(tc.wantReason))
			g.Expect(upToDate.Message).To(Equal(tc.wantMessage))
			g.Expect(upToDate.ObservedGeneration).To(Equal(int64(3)))
			g.Expect(got.Reason).To(Equal(tc.wantReason), "the outcome carries the condition's reason")

			// The same failure with a new incident ID writes the same condition, so a repeat writes no status.
			written := cp.DeepCopy()
			g.Expect(failed("incident-b")).To(Equal(got))
			g.Expect(cp).To(Equal(written))
		})
	}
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

// TestReconcileControlPlaneVersionAvailableVersions checks the informational "update available" signal of the step: the
// minors IBM offers above the control plane's go to status.controlPlaneVersion.available and into the True message, a
// repeat changes nothing and asks the VersionsCache instead of IBM, and a failed listing keeps the last list and never
// touches VersionUpToDate or the step's outcome.
func TestReconcileControlPlaneVersionAvailableVersions(t *testing.T) {
	const upToDate = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"
	offered := func(minors ...int) *kubernetesservice.Versions {
		versions := &kubernetesservice.Versions{OpenShift: []kubernetesservice.ReleaseVersion{{Major: 4, Minor: 22, Patch: 16}}}
		for _, minor := range minors {
			versions.Kubernetes = append(versions.Kubernetes, kubernetesservice.ReleaseVersion{Major: 1, Minor: minor, Patch: 1})
		}
		return versions
	}
	controlPlane := &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.5_1537", State: "normal"}
	// newControlPlane returns an initialized IKS control plane whose spec asks for desired.
	newControlPlane := func(desired string) *controlplanev1.IBMCloudManagedControlPlane {
		cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionKubernetes, Version: desired}}
		cp.Generation = 2
		cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
		return cp
	}
	// run runs the step once on cp with params and returns its outcome.
	run := func(g Gomega, params *ScopeParams, cp *controlplanev1.IBMCloudManagedControlPlane, c *kubernetesservice.Cluster) Outcome {
		scope, err := NewControlPlaneScope(params, &clusterv1.Cluster{}, cp, cpNoPersist)
		g.Expect(err).NotTo(HaveOccurred())
		scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: testRegion}}
		scope.reconcileControlPlaneVersion(context.Background(), c, Done())
		return scope.ControlPlaneVersionOutcome()
	}

	t.Run("newer minors are listed and named while the control plane stays True, and a repeat changes nothing", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListVersions(gomock.Any()).Return(offered(38, 35, 36, 37), nil) // once: the cache answers the repeat
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		cp := newControlPlane("1.36")

		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37", "1.38"}))
		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
		g.Expect(condition.Message).To(Equal(upToDate + "; update available: IBM offers 1.37, 1.38; raise spec.version to update"))
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "an available minor is never requested")

		written := cp.DeepCopy()
		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp).To(Equal(written), "the same list writes nothing")
	})

	t.Run("nothing newer leaves the field empty and the message without a note", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListVersions(gomock.Any()).Return(offered(35, 36), nil)
		cp := newControlPlane("1.36")

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(BeNil())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(Equal(upToDate))
	})

	for _, answer := range []error{
		&kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions, StatusCode: http.StatusServiceUnavailable},
		&kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions, StatusCode: http.StatusForbidden, Code: "E3c1a"},
		&kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions, StatusCode: http.StatusUnauthorized},
		&kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions, StatusCode: http.StatusTooManyRequests, RetryAfter: time.Minute},
		errors.New("connection reset"),
	} {
		t.Run("a failed listing keeps the last list and the condition: "+answer.Error(), func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			kube.EXPECT().ListVersions(gomock.Any()).Return(nil, answer) // once: the cache holds the failure for the repeat
			builder := &cpScopeBuilder{kubernetes: kube}
			params := newCPScopeParams(builder)
			cp := newControlPlane("1.36")
			cp.Status.ControlPlaneVersion.Available = []string{"1.37"}
			conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
				Message: upToDate + "; update available: IBM offers 1.37; raise spec.version to update"})
			conditions.Set(cp, controlPlaneRollingOut(false, ""))
			before := cp.DeepCopy()

			for range 2 {
				g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()), "the listing never changes the step's outcome")
				g.Expect(cp).To(Equal(before), "neither the list nor a condition changes")
			}
			g.Expect(builder.invalidated).To(BeEmpty(), "an informational listing rebuilds no authenticator; GetCluster does on a 401")
		})
	}

	t.Run("a failed listing after the control plane reached a listed minor drops that minor", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListVersions(gomock.Any()).Return(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions,
			StatusCode: http.StatusBadGateway})
		cp := newControlPlane("1.37")
		cp.Status.ControlPlaneVersion.Available = []string{"1.37", "1.38"}
		reached := &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.37.1_1517", TargetVersion: "1.37.1_1517", State: "normal"}

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, reached)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.38"}))
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(HaveSuffix(
			"; update available: IBM offers 1.38; raise spec.version to update"))
	})

	t.Run("a raise reuses the decision's listing for the list", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListVersions(gomock.Any()).Return(offered(36, 37), nil)
		cp := newControlPlane("1.37")
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		// A request on record a minute ago: the pending grace holds it, so no ListWorkers or UpdateControlPlaneVersion
		// (gomock).
		cp.Status.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{Version: "1.37",
			LastRequestTime: metav1.NewTime(params.Clock.Now().Add(-time.Minute)), Attempts: 1}

		run(g, params, cp, controlPlane)

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}), "the control plane still runs 1.36")
		g.Expect(conditions.GetReason(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(
			Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
	})

	t.Run("a failed listing that a raise needs ends the step before the list changes", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListVersions(gomock.Any()).Return(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListVersions,
			StatusCode: http.StatusForbidden, Code: "E3c1a"})
		cp := newControlPlane("1.37")
		cp.Status.ControlPlaneVersion.Available = []string{"1.37"}

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane)).To(Equal(NotDone(IntervalTerminalRecheck,
			controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason)))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
	})

	t.Run("an unparsable control plane leaves the list and makes no call", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		cp := newControlPlane("1.36")
		cp.Status.ControlPlaneVersion.Available = []string{"1.37"}

		run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "odd"})

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
	})
}
