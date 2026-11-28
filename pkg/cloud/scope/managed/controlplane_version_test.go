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

	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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

// controlPlaneTestInfra is the IBMCloudManagedCluster of the control plane version step tests: the region of the
// clients and the resource group that IBM's upgrade path read sends as X-Auth-Resource-Group.
func controlPlaneTestInfra() *infrav1.IBMCloudManagedCluster {
	return &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: testRegion,
		ResourceGroup: infrav1.ResourceGroupReference{ID: testResourceGroupID}}}
}

// controlPlaneTestPath returns IBM's upgrade path listing an IKS minor per argument (patch 1, build 1517), never nil:
// no argument is IBM's empty list.
func controlPlaneTestPath(minors ...int) *kubernetesservice.ControlPlaneUpgrades {
	path := &kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{}}
	for _, minor := range minors {
		path.Versions = append(path.Versions, kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: minor, Patch: 1, Build: 1517})
	}
	return path
}

// TestReconcileControlPlaneVersionAfterTheAccessSteps checks that IBM's Retry-After of a call of the access steps holds
// the calls of the control plane version step as well: after a RateLimited flow the step makes no IBM call (gomock
// fails the test on one), writes no condition and reports no outcome, so the controller keeps the flow's requeue. Every
// other outcome of the access steps lets the step run; its first call, the upgrade path read for a raised spec, is
// answered with a 403 here so that the step ends at once.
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
				kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil,
					&kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusForbidden})
			}
			cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
				Distribution: controlplanev1.DistributionKubernetes, Version: "1.37"}}
			cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
			scope, err := NewControlPlaneScope(newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), &clusterv1.Cluster{}, cp, cpNoPersist)
			g.Expect(err).NotTo(HaveOccurred())
			scope.InfraCluster = controlPlaneTestInfra()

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
				"the 403 of the upgrade path read ended the step (controlPlaneInputFailed)")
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
	scope.InfraCluster = controlPlaneTestInfra()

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
	// with True and RollingOut is reported again. The only IBM call is the upgrade path read for status.
	kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(), nil)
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
// refusal of the request on record, which the refusal row keeps until the spec changes, is decided before the upgrade
// path is read, so a failed read (made for status only) leaves it as it is, and once the read works again it is still
// kept, after the retry time of row 11 too, so no further UpdateControlPlaneVersion is sent (gomock fails the test on
// one).
func TestReconcileControlPlaneVersionKeepsAVersionSkipRefusal(t *testing.T) {
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	const refused = "IBM refused the control plane update to 1.37 as a version skip; set spec.version to a version " +
		"status.controlPlaneVersion.available lists; CAPIBM requests no update until the spec changes"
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
		scope.InfraCluster = controlPlaneTestInfra()
		scope.reconcileControlPlaneVersion(context.Background(), &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537",
			TargetVersion: "1.36.5_1537"}, Done())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(Equal(kept),
			"the refusal stays as IBM's answer wrote it")
		g.Expect(cp.Status.VersionUpdateRequest.Attempts).To(Equal(int32(1)), "no UpdateControlPlaneVersion")
		return scope.ControlPlaneVersionOutcome()
	}

	kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil,
		&kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusForbidden, Code: "E3c1a"})
	g.Expect(run()).To(Equal(Terminal(kept.Reason, refused)), "the refusal row decides before any read")

	// The read works again two hours later, past the retry time of row 11 (1 hour after one attempt).
	clk.SetTime(clk.Now().Add(2 * time.Hour))
	kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(37), nil)
	g.Expect(run()).To(Equal(Terminal(kept.Reason, refused)), "the refusal row keeps it until the spec changes")
	g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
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

// TestControlPlaneUpgradePathFailed checks in the scope that every failed read of IBM's upgrade path after a raise of
// spec.version replaces the stale True of the old minor with False, the answers the step retries with backoff
// included, while the outcome keeps each class's own handling (controlPlaneCallFailed). The same failure with a new
// incident ID changes nothing.
func TestControlPlaneUpgradePathFailed(t *testing.T) {
	identity := credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}
	answer := func(status int, incident string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: status,
			IncidentID: incident, RetryAfter: 2 * time.Minute}
	}
	const stale = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"
	const prefix = "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: "
	const waits = ", so the control plane update to 1.37 waits (CAPIBM requests only a version that path lists)"
	testCases := []struct {
		name         string
		err          func(incident string) error
		wantKind     OutcomeKind
		wantInterval Interval
		wantReason   string
		wantMessage  string
	}{
		{name: "a 5xx is reported and returned for the backoff", wantKind: OutcomeTransient,
			err:        func(incident string) error { return answer(http.StatusBadGateway, incident) },
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 502" + waits + "; CAPIBM asks again with backoff, and the controller log " +
				"has IBM's answer"},
		{name: "a 429 is reported and waits for Retry-After", wantKind: OutcomeRateLimited,
			err:        func(incident string) error { return answer(http.StatusTooManyRequests, incident) },
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 429" + waits + "; CAPIBM asks again once IBM's Retry-After has passed, and " +
				"the controller log has IBM's answer"},
		{name: "a 403 is PermissionDenied, looked at again at terminalRecheck", wantKind: OutcomeNotDone,
			wantInterval: IntervalTerminalRecheck,
			err:          func(incident string) error { return answer(http.StatusForbidden, incident) },
			wantReason:   controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason,
			wantMessage: prefix + "IBM answered HTTP 403" + waits + ": the credentials of the CAPIBM controller identity need " +
				"the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource " +
				"group; CAPIBM asks again at the next poll of the control plane"},
		{name: "an answer CAPIBM cannot read is reported and returned for the backoff", wantKind: OutcomeTransient,
			err:        func(string) error { return errors.New("IBM's GraphQL answer has controlPlane.possibleUpgrades null") },
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM gave no usable answer (a timeout, a connection error, or an answer CAPIBM cannot " +
				"read)" + waits + "; CAPIBM asks again with backoff, and the controller log has IBM's answer"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := &controlplanev1.IBMCloudManagedControlPlane{}
			cp.Generation = 2
			conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason, Message: stale})
			cp.Generation = 3 // spec.version was raised after the True was written
			scope := &ControlPlaneScope{params: newCPScopeParams(&cpScopeBuilder{}), ControlPlane: cp}
			in := ControlPlaneVersionInput{Distribution: controlplanev1.DistributionKubernetes, DesiredVersion: "1.37", Generation: 3,
				Cluster: &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.5_1537"}, Now: time.Now()}
			failed := func(incident string) Outcome {
				return scope.controlPlaneInputFailed(context.Background(), in, &controlPlaneCallError{identity: identity,
					op: kubernetesservice.OpListControlPlaneUpgrades, action: "reading IBM's upgrade path for IBM cluster c1",
					err: tc.err(incident)})
			}

			got := failed("incident-a")

			g.Expect(got.Kind).To(Equal(tc.wantKind))
			g.Expect(got.Interval).To(Equal(tc.wantInterval))
			upToDate := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
			g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(upToDate.Reason).To(Equal(tc.wantReason))
			g.Expect(upToDate.Message).To(Equal(tc.wantMessage))
			g.Expect(upToDate.ObservedGeneration).To(Equal(int64(3)))

			written := cp.DeepCopy()
			second := failed("incident-b")
			g.Expect(second.Kind).To(Equal(got.Kind))
			g.Expect(cp).To(Equal(written), "the same failure writes the same condition")
		})
	}
}

// TestReconcileControlPlaneVersionAvailableVersions checks the informational "update available" signal of the step: the
// minors IBM's upgrade path lists above the control plane's go to status.controlPlaneVersion.available, the control
// plane patch it lists to status.controlPlaneVersion.availablePatch, both into the True message; a repeat changes
// nothing and asks the VersionsCache instead of IBM; a control plane whose version moved is asked again; and a failed
// read keeps the last values and never touches VersionUpToDate or the step's outcome.
func TestReconcileControlPlaneVersionAvailableVersions(t *testing.T) {
	const upToDate = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"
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
		scope.InfraCluster = controlPlaneTestInfra()
		scope.reconcileControlPlaneVersion(context.Background(), c, Done())
		return scope.ControlPlaneVersionOutcome()
	}
	withPatch := func(path *kubernetesservice.ControlPlaneUpgrades) *kubernetesservice.ControlPlaneUpgrades {
		path.Versions = append(path.Versions, kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 36, Patch: 6, Build: 1550})
		return path
	}

	t.Run("listed minors and the control plane patch are reported while the control plane stays True, and a repeat changes nothing", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		// Once: the cache answers the repeat. The request carries the cluster and its resource group.
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(withPatch(controlPlaneTestPath(37)), nil)
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		cp := newControlPlane("1.36")

		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))
		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
		g.Expect(condition.Message).To(Equal(upToDate + "; IBM lists control plane patch 1.36.6_1550 for this cluster, which IBM " +
			"applies itself; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update"))
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "a listed version is never requested before a raise")

		written := cp.DeepCopy()
		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp).To(Equal(written), "the same answer writes nothing")
	})

	t.Run("a control plane whose version moved is asked again at once", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		gomock.InOrder(
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(withPatch(controlPlaneTestPath(37)), nil),
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(37), nil))
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		cp := newControlPlane("1.36")
		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))

		// IBM applied the patch: the control plane's version is part of the cache key, so the path is read again.
		patched := &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.36.6_1550", TargetVersion: "1.36.6_1550", State: "normal"}
		g.Expect(run(g, params, cp, patched)).To(Equal(Done()))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(BeEmpty())
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
	})

	t.Run("the live answer of a control plane on the newest version leaves both empty and the message without a note", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(), nil)
		cp := newControlPlane("1.36")
		cp.Status.ControlPlaneVersion.Available, cp.Status.ControlPlaneVersion.AvailablePatch = []string{"1.37"}, "1.36.6_1550"

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(BeNil())
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(BeEmpty())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(Equal(upToDate))
	})

	// keptNote is the end of the True message while the path cannot be read: what it says and that the values stay.
	const keptNote = ", so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values"
	const listed = upToDate + "; IBM lists control plane patch 1.36.6_1550 for this cluster, which IBM applies itself; update " +
		"available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update"
	for _, tc := range []struct {
		answer error
		// wantProblem is the note of the True message (ControlPlaneVersionInput.UpgradePathProblem).
		wantProblem string
	}{
		{answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusServiceUnavailable},
			wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 503"},
		{answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusForbidden,
			Code: "E3c1a"}, wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 403 (IBM code E3c1a)"},
		{answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusUnauthorized},
			wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 401"},
		{answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusTooManyRequests,
			RetryAfter: time.Minute}, wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 429"},
		{answer: &kubernetesservice.GraphQLError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusOK,
			Code: "GRAPHQL_VALIDATION_FAILED", Count: 1},
			wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered with GraphQL errors (code GRAPHQL_VALIDATION_FAILED)"},
		{answer: errors.New("connection reset"), wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM gave no " +
			"usable answer (a timeout, a connection error, or an answer CAPIBM cannot read)"},
		{
			// A configured private service endpoint that the management cluster cannot reach (IBM serves the GraphQL API
			// there, but the management cluster need not run in IBM Cloud): the note names where CAPIBM asked.
			answer: &kubernetesservice.UpgradePathError{URL: "https://private.eu-de.containers.cloud.ibm.com/unsafe/graphql",
				Err: errors.New("dial tcp: i/o timeout")},
			wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1 at " +
				"https://private.eu-de.containers.cloud.ibm.com/unsafe/graphql: IBM gave no usable answer (a timeout, a " +
				"connection error, or an answer CAPIBM cannot read)",
		},
		{
			// A proxy in front of the configured host that does not pass IBM's GraphQL path answers in IBM's place.
			// CAPIBM cannot tell that answer from IBM's own, so the note attributes the status to IBM; it names the URL,
			// which is what lets the operator check the proxy and the configured host before suspecting IBM.
			answer: &kubernetesservice.UpgradePathError{URL: "https://containers.cloud.ibm.com/unsafe/graphql",
				Err: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusNotFound}},
			wantProblem: "CAPIBM cannot read IBM's upgrade path for IBM cluster c1 at " +
				"https://containers.cloud.ibm.com/unsafe/graphql: IBM answered HTTP 404",
		},
	} {
		t.Run("a failed read keeps the last values and the condition True, and says why: "+tc.answer.Error(), func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			// Once: the cache holds the failure for the repeat.
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil, tc.answer)
			builder := &cpScopeBuilder{kubernetes: kube}
			params := newCPScopeParams(builder)
			cp := newControlPlane("1.36")
			cp.Status.ControlPlaneVersion.Available, cp.Status.ControlPlaneVersion.AvailablePatch = []string{"1.37"}, "1.36.6_1550"
			conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionTrue, Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
				Message: listed})
			conditions.Set(cp, controlPlaneRollingOut(false, ""))

			g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()), "the read never changes the step's outcome")
			g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
			g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))
			condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
			g.Expect(condition.Status).To(Equal(metav1.ConditionTrue), "the control plane still runs spec.version")
			g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
			g.Expect(condition.Message).To(Equal(listed + "; " + tc.wantProblem + keptNote))

			written := cp.DeepCopy()
			g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
			g.Expect(cp).To(Equal(written), "the same failure writes the same message: no time, no incident ID")
			g.Expect(builder.invalidated).To(BeEmpty(), "an informational read rebuilds no authenticator; GetCluster does on a 401")
		})
	}

	t.Run("a path that can never be read is visible while the list is empty, and the note goes once it is read", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		clock := clocktesting.NewFakePassiveClock(time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC))
		gomock.InOrder(
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil,
				&kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusNotFound}),
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(37), nil))
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		versions, err := NewVersionsCache(clock, time.Hour)
		g.Expect(err).NotTo(HaveOccurred())
		params.Clock, params.VersionsCache = clock, versions
		cp := newControlPlane("1.36")

		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(BeEmpty())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(Equal(
			upToDate + "; CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 404" + keptNote))

		clock.SetTime(clock.Now().Add(VersionsFailureHold + time.Second))
		g.Expect(run(g, params, cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(Equal(
			upToDate + "; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update"))
	})

	t.Run("a path numbered for the other product is not read as nothing listed", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(&kubernetesservice.ControlPlaneUpgrades{
			Versions: []kubernetesservice.ControlPlaneUpgradeVersion{{Major: 4, Minor: 23, Patch: 3, Build: 1560}}}, nil)
		cp := newControlPlane("1.36")
		cp.Status.ControlPlaneVersion.Available = []string{"1.37"}

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane)).To(Equal(Done()))
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}), "the last value is kept")
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(Equal(
			upToDate + "; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update; " +
				"CAPIBM cannot read IBM's upgrade path for IBM cluster c1: it lists 4.23.3_1560, and CAPIBM reads the path " +
				"of a Kubernetes control plane only as Kubernetes 1.x versions" + keptNote))
	})

	t.Run("a failed read after the control plane reached a listed version drops it", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil,
			&kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusBadGateway})
		cp := newControlPlane("1.37")
		cp.Status.ControlPlaneVersion.Available, cp.Status.ControlPlaneVersion.AvailablePatch = []string{"1.37", "1.38"}, "1.36.6_1550"
		reached := &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "1.37.1_1517", TargetVersion: "1.37.1_1517", State: "normal"}

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, reached)).To(Equal(Done()))

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.38"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(BeEmpty(), "a patch of a minor the control plane left is no patch any more")
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).Message).To(HaveSuffix(
			"; update available: IBM's upgrade path for this cluster lists 1.38; raise spec.version to update; CAPIBM " +
				"cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 502, so " +
				"status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values"))
	})

	t.Run("a raise reuses the decision's read for the status", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		// Once for both: the decision reads it, and the status report reuses it.
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(37), nil)
		kube.EXPECT().ListWorkers(gomock.Any(), "c1", testResourceGroupID).Return(nil, nil)
		kube.EXPECT().UpdateControlPlaneVersion(gomock.Any(), "c1", testResourceGroupID, "1.37").Return(nil)
		cp := newControlPlane("1.37")
		// The worker skew guard also lists the Cluster's IBMCloudManagedMachinePools from the management cluster
		// (controlPlaneWorkers, for the pools the BlockedByWorkerSkew message names), so the client must know their
		// kind; with the default scheme that listing fails and no update is requested.
		params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
		params.Client = fake.NewClientBuilder().WithScheme(cpScopeScheme(t)).Build()

		run(g, params, cp, controlPlane)

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}), "the control plane still runs 1.36")
		g.Expect(cp.Status.VersionUpdateRequest.Version).To(Equal("1.37"))
		g.Expect(conditions.GetReason(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(
			Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
	})

	t.Run("a raise to a minor IBM does not list sends nothing and names what IBM lists", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t)) // gomock fails the test on ListWorkers or UpdateControlPlaneVersion
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(controlPlaneTestPath(37), nil)
		cp := newControlPlane("1.38")

		g.Expect(run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane).Kind).To(Equal(OutcomeTerminal))

		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason))
		g.Expect(condition.Message).To(ContainSubstring("lists 1.37 above the control plane's minor 1.36, not spec.version 1.38"))
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
	})

	t.Run("a failed read that a raise needs ends the step, reports it, and sends nothing", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), "c1", testResourceGroupID).Return(nil,
			&kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusServiceUnavailable})
		cp := newControlPlane("1.37")
		cp.Status.ControlPlaneVersion.Available = []string{"1.37"}

		got := run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, controlPlane)

		g.Expect(got.Kind).To(Equal(OutcomeTransient), "a 5xx goes to controller-runtime's backoff")
		g.Expect(conditions.GetReason(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(
			Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason), "the update waits, and says so")
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "no update without IBM's upgrade path")
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
	})

	t.Run("an unparsable control plane leaves the values and makes no call", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		cp := newControlPlane("1.36")
		cp.Status.ControlPlaneVersion.Available, cp.Status.ControlPlaneVersion.AvailablePatch = []string{"1.37"}, "1.36.6_1550"

		run(g, newCPScopeParams(&cpScopeBuilder{kubernetes: kube}), cp, &kubernetesservice.Cluster{ID: "c1", ControlPlaneKubeVersion: "odd"})

		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))
	})
}
