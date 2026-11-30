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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"

	. "github.com/onsi/gomega"
)

// The control plane version tests run Reconcile of a bound, initialized control plane through the control plane minor
// update (ControlPlaneScope.reconcileControlPlaneVersion, DecideControlPlaneAction). The kubeconfig Secret is
// user-provided and passes the probe, and CAPIBM never refreshes a user-provided Secret, so the kubeconfig step makes
// no IBM call at any clock time:
// every IBM call a test sees is the GetCluster of the binding or a call of the control plane version step, and gomock
// fails a test on every call it does not expect. The one exception is the test of a rate-limited kubeconfig refresh,
// which needs a CAPIBM-owned Secret. The fake clock moves through the grace and the backoff.

// controlPlaneTestGeneration is the metadata.generation of the control plane in the control plane version tests.
const controlPlaneTestGeneration = 3

// controlPlaneTestRequested is the time of the first request in the control plane version tests, as the API keeps it.
var controlPlaneTestRequested = cpTestStart.UTC().Format(time.RFC3339)

// newControlPlaneFixture returns the fixture of a bound, initialized control plane whose spec.version is desired,
// with a user-provided kubeconfig Secret that passes the probe. setup changes the objects first (withOpenShift makes it
// a ROKS one); t is the test.
func newControlPlaneFixture(t *testing.T, desired string, setup func(objs *cpObjects)) *cpFixture {
	t.Helper()
	creds := newKubeconfigCredentials(t, time.Hour)
	userProvided := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: cpTestName + "-kubeconfig",
			Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"value": buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, creds)},
	}
	f, prober := newBoundFixture(t, func(objs *cpObjects) {
		objs.cp.Generation = controlPlaneTestGeneration
		objs.cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
		objs.extra = append(objs.extra, userProvided)
		if setup != nil {
			setup(objs)
		}
		objs.cp.Spec.Version = desired
	})
	prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
	return f
}

// controlPlaneTestWorkers returns one deployed worker per version, with IDs w0, w1, ...
func controlPlaneTestWorkers(versions ...string) []kubernetesservice.Worker {
	workers := make([]kubernetesservice.Worker, 0, len(versions))
	for i, version := range versions {
		workers = append(workers, kubernetesservice.Worker{ID: "w" + string(rune('0'+i)), ActualState: managedscope.WorkerStateDeployed,
			HealthState: "normal", KubeVersionActual: version, KubeVersionTarget: version})
	}
	return workers
}

// controlPlaneRecorded returns a status.versionUpdateRequest for version, requested at cpTestStart + at, attempts
// times.
func controlPlaneRecorded(version string, at time.Duration, attempts int32) controlplanev1.VersionUpdateRequest {
	return controlplanev1.VersionUpdateRequest{Version: version, LastRequestTime: metav1.NewTime(cpTestStart.Add(at)), Attempts: attempts}
}

// expectVersionUpdate checks status.versionUpdateRequest against want. The times are compared as instants: the fake
// client returns them in the local time zone.
func expectVersionUpdate(g Gomega, got, want controlplanev1.VersionUpdateRequest) {
	g.ExpectWithOffset(1, got.Version).To(Equal(want.Version))
	g.ExpectWithOffset(1, got.Attempts).To(Equal(want.Attempts))
	g.ExpectWithOffset(1, got.LastRequestTime.Equal(&want.LastRequestTime)).To(BeTrue(), "lastRequestTime %s, want %s",
		got.LastRequestTime.UTC(), want.LastRequestTime.UTC())
}

// controlPlaneTestUpgrades is IBM's upgrade path of the fixtures' IKS control plane on 1.36 in the control plane
// version tests: it can move to 1.37 (1.37.1_1517), and IBM lists no newer patch of 1.36.
func controlPlaneTestUpgrades() *kubernetesservice.ControlPlaneUpgrades {
	return &kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{
		{Major: 1, Minor: 37, Patch: 1, Build: 1517}}}
}

// controlPlaneTestUpgradesOpenShift is controlPlaneTestUpgrades for the fixtures' ROKS control plane on 4.21: it can
// move to 4.22.
func controlPlaneTestUpgradesOpenShift() *kubernetesservice.ControlPlaneUpgrades {
	return &kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{
		{Major: 4, Minor: 22, Patch: 3, Build: 1540, Flavor: "openshift"}}}
}

// cpNoUpgrades is IBM's upgrade path of a control plane with nothing to move to: the empty list IBM answered on IBM
// Cloud for a control plane on the newest version.
func cpNoUpgrades() *kubernetesservice.ControlPlaneUpgrades {
	return &kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{}}
}

// expectUpgrades expects one read of IBM's upgrade path of the bound cluster, with its resource group, answered with
// controlPlaneTestUpgrades.
func (f *cpFixture) expectUpgrades() *gomock.Call {
	return f.expectUpgradesAnswer(controlPlaneTestUpgrades(), nil)
}

// expectUpgradesAnswer expects one read of IBM's upgrade path of the bound cluster, with its resource group, answered
// with upgrades or err.
func (f *cpFixture) expectUpgradesAnswer(upgrades *kubernetesservice.ControlPlaneUpgrades, err error) *gomock.Call {
	return f.kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(upgrades, err)
}

// allowUpgrades allows any number of reads of IBM's upgrade path of the bound cluster, answered with upgrades, for the
// tests that are not about it (the status report reads it on every reconcile through the cache).
func (f *cpFixture) allowUpgrades(upgrades *kubernetesservice.ControlPlaneUpgrades) {
	f.kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(upgrades, nil).AnyTimes()
}

// expectWorkers expects one ListWorkers of the bound cluster, answered with workers.
func (f *cpFixture) expectWorkers(workers []kubernetesservice.Worker) *gomock.Call {
	return f.kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(workers, nil)
}

// expectUpdateControlPlaneVersion expects one UpdateControlPlaneVersion of the bound cluster to version, answered with
// answer. Before it answers, it checks that the request is already on record in the API server, as
// DecideControlPlaneAction row 12 requires:
// status.versionUpdateRequest for version, VersionUpToDate=False/UpgradePending and RollingOut=True. The interface has
// no force parameter, so CAPIBM can never send force.
func (f *cpFixture) expectUpdateControlPlaneVersion(version string, answer error) *gomock.Call {
	return f.kube.EXPECT().UpdateControlPlaneVersion(gomock.Any(), cpIKSClusterID, testResourceGroupID, version).DoAndReturn(
		func(context.Context, string, string, string) error {
			persisted := f.controlPlane()
			if persisted.Status.VersionUpdateRequest.Version != version || !persisted.Status.VersionUpdateRequest.LastRequestTime.Time.Equal(f.clock.Now()) {
				f.t.Errorf("UpdateControlPlaneVersion was called before status.versionUpdateRequest was persisted: %+v", persisted.Status.VersionUpdateRequest)
			}
			upToDate := conditions.Get(persisted, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
			if upToDate == nil || upToDate.Reason != controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason {
				f.t.Errorf("UpdateControlPlaneVersion was called before VersionUpToDate=UpgradePending was persisted: %+v", upToDate)
			}
			if !conditions.IsTrue(persisted, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition) {
				f.t.Errorf("UpdateControlPlaneVersion was called before RollingOut=True was persisted")
			}
			return answer
		})
}

// expectRequest expects the calls of one request: GetCluster answering c, ListWorkers answering workers, and
// UpdateControlPlaneVersion to version answering answer, in this order. IBM's upgrade path comes from the cache or from
// an expectation the test sets.
func (f *cpFixture) expectRequest(c *kubernetesservice.Cluster, workers []kubernetesservice.Worker, version string, answer error) {
	gomock.InOrder(f.expectObserve(c), f.expectWorkers(workers), f.expectUpdateControlPlaneVersion(version, answer))
}

// controlPlaneConditions returns the VersionUpToDate and RollingOut conditions of the persisted control plane.
func (f *cpFixture) controlPlaneConditions() (*metav1.Condition, *metav1.Condition) {
	cp := f.controlPlane()
	return conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition),
		conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)
}

// expectRequeueWithin checks that result requeues after a positive time no later than limit.
func expectRequeueWithin(g Gomega, result ctrl.Result, limit time.Duration) {
	g.ExpectWithOffset(1, result.RequeueAfter).To(BeNumerically(">", 0))
	g.ExpectWithOffset(1, result.RequeueAfter).To(BeNumerically("<=", limit), "requeue after %s", result.RequeueAfter)
}

// capturedLog keeps every line a logger built by logger writes, for the tests that check what goes to the controller
// log rather than into status (IBM's incident ID, which changes with every answer). It is safe for concurrent use.
type capturedLog struct {
	mu    sync.Mutex
	lines []string
}

// logger returns a logger that formats each entry with funcr (`"msg"="..." "key"="value"` pairs) into the capture, at
// every verbosity.
func (c *capturedLog) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.lines = append(c.lines, strings.TrimSpace(prefix+" "+args))
	}, funcr.Options{Verbosity: 10})
}

// matching returns the captured lines that contain every one of parts. parts are substrings of one line.
func (c *capturedLog) matching(parts ...string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var matched []string
	for _, line := range c.lines {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(line, part)
		}
		if all {
			matched = append(matched, line)
		}
	}
	return matched
}

// reconcileLogged runs one Reconcile of the test control plane, like reconcile, with log as the logger of its context.
func (f *cpFixture) reconcileLogged(log logr.Logger) (ctrl.Result, error) {
	return f.r.Reconcile(ctrl.LoggerInto(ctx, log), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: cpTestNamespace, Name: cpTestName}})
}

func TestControlPlaneVersionUpdateRequest(t *testing.T) {
	t.Run("status versionUpdateRequest is written before UpdateControlPlaneVersion without force and IBM accepts", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), controlPlaneTestWorkers("1.36.5_1540", "1.35.9_1530"), "1.37", nil)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		// versionUpdatePoll (2 m): before the end of the grace (5 m), IBM may show the update.
		expectRequeue(g, result, 2*time.Minute)
		cp := f.controlPlane()
		expectVersionUpdate(g, cp.Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 1))
		upToDate, rolling := f.controlPlaneConditions()
		// The conditions are those the next reconcile computes (row 10), so its patch finds nothing to change.
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		g.Expect(upToDate.Message).To(Equal("CAPIBM requested the control plane update to 1.37 at " + controlPlaneTestRequested +
			"; waiting for IBM to show it"))
		g.Expect(upToDate.ObservedGeneration).To(Equal(int64(controlPlaneTestGeneration)))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(rolling.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason))
		g.Expect(rolling.Message).To(Equal("CAPIBM requested the control plane update to 1.37"))
		patches := f.patches()
		// The patch helper writes the conditions and the rest of status in separate requests: both precede the call.
		g.Expect(patches[0]).To(ContainSubstring("CAPIBM requests the control plane update from 1.36.5_1537 to 1.37"))
		g.Expect(patches[1]).To(ContainSubstring(`"versionUpdateRequest"`))

		// The reconcile that the controller's own status patch starts writes nothing and calls nothing but GetCluster.
		f.expectObserve(cpCluster("normal"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.patches()).To(HaveLen(len(patches)))
	})

	t.Run("ROKS requests the openshift minor", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "4.22", withOpenShift)
		f.expectUpgradesAnswer(controlPlaneTestUpgradesOpenShift(), nil)
		f.expectRequest(roksCluster(), controlPlaneTestWorkers("4.21.40_1540_openshift"), "4.22_openshift", nil)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("4.22_openshift", 0, 1))
	})

	// IBM's 409 says that some update is pending (E0118 to any updateMaster while one is, observed on IBM Cloud
	// 2026-11-29), not that it is this request: UpgradePending with the request on record but without acceptedTime, which
	// row 1 records once IBM shows the requested minor as its target.
	for _, code := range []string{"", "E0118"} {
		name := strings.TrimSpace("409 " + code)
		t.Run(name+" already requested is UpgradePending without acceptedTime", func(t *testing.T) {
			g := NewWithT(t)
			f := newControlPlaneFixture(t, "1.37", nil)
			f.expectUpgrades()
			f.expectRequest(cpCluster("normal"), nil, "1.37", ibmError(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusConflict, code))

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred(), "a 409 is never an error")
			expectRequeue(g, result, 2*time.Minute)
			upToDate, rolling := f.controlPlaneConditions()
			g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
			g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
			expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 1))
			g.Expect(f.controlPlane().Status.VersionUpdateRequest.AcceptedTime.IsZero()).To(BeTrue(),
				"the 409 does not say that IBM took this request")
		})
	}

	// IBM's refusals of a request while a CA rotation starts or the control plane refreshes (observed on IBM Cloud
	// 2026-11-26):
	// IBM took nothing. The record of the request stays with the Held condition until IBM's state shows the hold, which
	// drops it, and once that state has passed the request goes out as the first attempt, without the grace or the
	// failure row of a request IBM took.
	for _, tc := range []struct {
		name, code, wantReason, wantMessage, during string
		status                                      int
	}{
		{name: "409_E27fd_during_a_CA_rotation_is_BlockedByCARotation_and_its_record_goes_once_IBM_shows_the_hold", code: "E27fd", status: http.StatusConflict,
			wantReason: "BlockedByCARotation", during: "iks-getCluster-ca-create_in_progress-control_plane_updating.json",
			wantMessage: "IBM refused the control plane update to 1.37 because a CA rotation of the cluster is in progress (IBM code E27fd): " +
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), and CAPIBM requests the update again once the rotation completes"},
		{name: "400_Ef9cc_while_the_control_plane_refreshes_is_BlockedByClusterState_and_its_record_goes_once_IBM_shows_the_hold", code: "Ef9cc", status: http.StatusBadRequest,
			wantReason: "BlockedByClusterState", during: "iks-getCluster-ca-rotating-control_plane_updating.json",
			wantMessage: "IBM refused the control plane update to 1.37 because the control plane is not in the deployed state (IBM code Ef9cc), " +
				"for example while IBM refreshes it; CAPIBM requests the update again once IBM reports the control plane deployed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newControlPlaneFixture(t, "1.37", nil)
			f.expectUpgrades()
			f.expectRequest(cpCluster("normal"), nil, "1.37", ibmError(kubernetesservice.OpUpdateControlPlaneVersion, tc.status, tc.code))

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred(), "IBM's refusal of a passing state is never an error")
			expectRequeue(g, result, time.Minute)
			expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 1))
			upToDate, rolling := f.controlPlaneConditions()
			g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(upToDate.Reason).To(Equal(tc.wantReason))
			g.Expect(upToDate.Message).To(Equal(tc.wantMessage))
			g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))

			// The next poll sees IBM's CA rotation step, holds without a call and drops the record of the held request.
			_, err = f.reconcileAt(time.Minute, func() { f.expectObserve(withLiveControlPlane(t, cpCluster("normal"), tc.during)) })
			g.Expect(err).NotTo(HaveOccurred())
			upToDate, _ = f.controlPlaneConditions()
			g.Expect(upToDate.Reason).To(Equal("BlockedByCARotation"))
			g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(BeZero(), "IBM took nothing, so the record goes once IBM shows the hold")

			// After rotation_complete the request goes out at once, as the first attempt.
			_, err = f.reconcileAt(2*time.Hour, func() {
				f.expectUpgrades() // the hourly read of IBM's upgrade path
				f.expectRequest(withLiveControlPlane(t, cpCluster("normal"), "iks-getCluster-ca-rotation_complete.json"), nil, "1.37", nil)
			})
			g.Expect(err).NotTo(HaveOccurred())
			expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 2*time.Hour, 1))
			upToDate, _ = f.controlPlaneConditions()
			g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		})
	}

	// The status writes of a Held answer start the next reconcile at once (the watch of the control plane has no
	// generation filter), and its GetCluster may still not show the state IBM held the request for: here IBM's empty
	// caCertRotationStatus of its error path during a rotation, with the control plane deployed. Nothing is sent until
	// a minute after the request, which then goes out again as the same attempt.
	t.Run("a_Held_answer_sends_nothing_for_a_minute_whatever_starts_the_reconcile", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		e27fd := ibmError(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusConflict, "E27fd")
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), nil, "1.37", e27fd)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		patches := len(f.patches())
		for _, after := range []time.Duration{0, time.Second, 5 * time.Second, 30 * time.Second, 59 * time.Second} {
			result, err = f.reconcileAt(after, func() { f.expectObserve(cpCluster("normal")) }) // no ListWorkers, no UpdateControlPlaneVersion
			g.Expect(err).NotTo(HaveOccurred(), "after %s", after)
			expectRequeueWithin(g, result, (time.Minute-after)*11/10+time.Second) // the end of the hold, with the jitter
		}
		g.Expect(f.patches()).To(HaveLen(patches), "the hold writes nothing, so it starts no reconcile of its own")
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 1))
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal("BlockedByCARotation"))
		g.Expect(upToDate.Message).To(HavePrefix("IBM refused the control plane update to 1.37 because a CA rotation of the cluster is in progress"))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))

		// A minute after the request it goes out again as the same attempt; IBM holds it again, and later takes it.
		_, err = f.reconcileAt(time.Minute, func() { f.expectRequest(cpCluster("normal"), nil, "1.37", e27fd) })
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", time.Minute, 1))
		_, err = f.reconcileAt(time.Minute+time.Second, func() { f.expectObserve(cpCluster("normal")) })
		g.Expect(err).NotTo(HaveOccurred())
		_, err = f.reconcileAt(2*time.Minute, func() { f.expectRequest(cpCluster("normal"), nil, "1.37", nil) })
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 2*time.Minute, 1))
		upToDate, rolling = f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
	})

	t.Run("intent patch failure sends no UpdateControlPlaneVersion", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.failStatusPatch = func(body string) bool { return strings.Contains(body, `"versionUpdateRequest"`) }
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades(), f.expectWorkers(nil)) // no UpdateControlPlaneVersion

		_, err := f.reconcile()

		g.Expect(err).To(MatchError(ContainSubstring("recording the control plane update of IBM cluster iksclusterid00000001 to 1.37 before the request")))
		g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(BeZero(), "the deferred patch records no request that was never sent")

		// The next attempt, once the write succeeds, is the first request.
		f.failStatusPatch = nil
		_, err = f.reconcileAt(time.Second, func() { f.expectRequest(cpCluster("normal"), nil, "1.37", nil) })
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", time.Second, 1))
	})

	t.Run("a failed call is retried after the grace only", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), nil, "1.37", ibmError(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusBadGateway, ""))

		_, err := f.reconcile()

		g.Expect(err).To(MatchError(ContainSubstring("requesting the control plane update of IBM cluster iksclusterid00000001 to 1.37")))
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 1)) // the attempt is on record
		// controller-runtime's backoff brings the reconcile back at once: the grace holds the request.
		_, err = f.reconcileAt(time.Second, func() { f.expectObserve(cpCluster("normal")) })
		g.Expect(err).NotTo(HaveOccurred())
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
	})

	t.Run("a 401 rebuilds only this identity's authenticator", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), nil, "1.37", ibmError(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusUnauthorized, ""))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeueWithin(g, result, 5*time.Minute*11/10)
		g.Expect(f.builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
	})

	t.Run("a 429 waits for IBM's Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), nil, "1.37", &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion,
			StatusCode: http.StatusTooManyRequests, RetryAfter: 10 * time.Minute})

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 10*time.Minute), "never before Retry-After, not even for the grace end")
	})
}

func TestControlPlaneVersionUpdateBackoff(t *testing.T) {
	// Confirmed by the IKS API team: a control plane update that failed cannot be fixed without IBM, so it is never
	// requested again. IBM took this one (204), the control plane stays on the old minor and IBM shows nothing in
	// progress:
	// after the grace that is a failed update, reported once and never retried.
	t.Run("no second UpdateControlPlaneVersion within the grace and none ever after IBM took the update", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.allowUpgrades(controlPlaneTestUpgrades())
		normal := cpCluster("normal")
		observeOnly := func() { f.expectObserve(normal) }
		request := func(version string) func() {
			return func() { f.expectRequest(normal, nil, version, nil) }
		}

		for _, step := range []struct {
			after        time.Duration
			expect       func()
			wantReason   string
			wantAttempts int32
			// wantRequeueBy bounds the requeue: never later than the decision's recheck time.
			wantRequeueBy time.Duration
		}{
			{after: 0, expect: request("1.37"), wantReason: "UpgradePending", wantAttempts: 1, wantRequeueBy: 2 * time.Minute * 11 / 10},
			{after: time.Minute, expect: observeOnly, wantReason: "UpgradePending", wantAttempts: 1, wantRequeueBy: 2 * time.Minute * 11 / 10},
			{after: 4 * time.Minute, expect: observeOnly, wantReason: "UpgradePending", wantAttempts: 1, wantRequeueBy: time.Minute * 11 / 10},
			{after: 5 * time.Minute, expect: observeOnly, wantReason: "UpgradeFailed", wantAttempts: 1, wantRequeueBy: 15 * time.Minute * 11 / 10},
			{after: time.Hour, expect: observeOnly, wantReason: "UpgradeFailed", wantAttempts: 1, wantRequeueBy: 15 * time.Minute * 11 / 10},
			{after: 48 * time.Hour, expect: observeOnly, wantReason: "UpgradeFailed", wantAttempts: 1, wantRequeueBy: 15 * time.Minute * 11 / 10},
		} {
			result, err := f.reconcileAt(step.after, step.expect)
			g.Expect(err).NotTo(HaveOccurred(), "after %s", step.after)
			expectRequeueWithin(g, result, step.wantRequeueBy)
			upToDate, _ := f.controlPlaneConditions()
			g.Expect(upToDate.Reason).To(Equal(step.wantReason), "after %s: %s", step.after, upToDate.Message)
			g.Expect(f.controlPlane().Status.VersionUpdateRequest.Attempts).To(Equal(step.wantAttempts), "after %s", step.after)
		}
		g.Expect(f.controlPlane().Status.VersionUpdateRequest.AcceptedTime.Equal(&metav1.Time{Time: cpTestStart})).To(BeTrue(),
			"the 204 recorded that IBM took the request: %s", f.controlPlane().Status.VersionUpdateRequest.AcceptedTime)
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Message).To(ContainSubstring("the update failed at IBM"))
		g.Expect(upToDate.Message).To(ContainSubstring("open an IBM support case for cluster " + cpIKSClusterID))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))
	})

	t.Run("a request IBM never took is sent again after the grace", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -10*time.Minute, 1)
		})
		f.allowUpgrades(controlPlaneTestUpgrades())
		f.expectRequest(cpCluster("normal"), nil, "1.37", nil)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 0, 2))
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
	})

	t.Run("IBM showing the requested update records that it took it", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -time.Minute, 1)
		})
		updating := cpCluster("normal")
		updating.ControlPlaneKubeVersion, updating.TargetVersion = "1.36.5_1537 --> 1.37.1_1550 (pending)", "1.37.1_1550"
		f.allowUpgrades(controlPlaneTestUpgrades())
		f.expectObserve(updating)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		accepted := f.controlPlane().Status.VersionUpdateRequest.AcceptedTime
		g.Expect(accepted.Equal(&metav1.Time{Time: cpTestStart})).To(BeTrue(), "acceptedTime %s", accepted)
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
	})
}

func TestControlPlaneVersionUpdateRefusal(t *testing.T) {
	const deniedMessage = "IBM Cloud Kubernetes Service refused the control plane update to 1.37 with HTTP 403 (IBM code E3c1a): the " +
		"credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service role of " +
		"Kubernetes Service on the cluster's resource group. CAPIBM requests only a version IBM's upgrade path lists for " +
		"the cluster, so this is not IBM's refusal to skip versions; CAPIBM requests the update again at 2026-11-16T04:05:30Z"
	forbidden := func(incident string) error {
		return ibmErrorWithIncident(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusForbidden, "E3c1a", incident)
	}

	t.Run("403 without a skip code is PermissionDenied held until the retry time then one request", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.allowUpgrades(controlPlaneTestUpgrades())
		normal := cpCluster("normal")
		f.expectRequest(normal, nil, "1.37", forbidden("incident-a"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason),
			"a 403 is PermissionDenied, not VersionSkipNotAllowed")
		g.Expect(upToDate.Message).To(Equal(deniedMessage))
		expectNoIdentityDetails(g, upToDate.Message)
		g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse), "IBM took nothing, so nothing rolls")
		settled := len(f.patches())

		// No UpdateControlPlaneVersion before the retry time the message names, and no status write either.
		for _, after := range []time.Duration{time.Second, 15 * time.Minute, 50 * time.Minute, time.Hour - time.Second} {
			result, err := f.reconcileAt(after, func() { f.expectObserve(normal) })
			g.Expect(err).NotTo(HaveOccurred())
			expectRequeueWithin(g, result, min(15*time.Minute*11/10, (time.Hour-after)*11/10+time.Second))
			upToDate, _ := f.controlPlaneConditions()
			g.Expect(upToDate.Message).To(Equal(deniedMessage), "after %s", after)
		}
		g.Expect(f.patches()).To(HaveLen(settled), "the kept refusal writes no status")

		// Exactly one request at the retry time; a role granted meanwhile takes effect then.
		_, err = f.reconcileAt(time.Hour, func() { f.expectRequest(normal, nil, "1.37", nil) })
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", time.Hour, 2))
		upToDate, _ = f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		_, err = f.reconcileAt(time.Hour+time.Second, func() { f.expectObserve(normal) })
		g.Expect(err).NotTo(HaveOccurred())
	})

	t.Run("a new incident ID gives the same status", func(t *testing.T) {
		g := NewWithT(t)
		// Two control planes in the same state get the same refusal with different incident IDs. lastTransitionTime is
		// the real clock's (util/conditions), so the conditions are compared without it.
		type written struct {
			conditions map[string]string
			update     controlplanev1.VersionUpdateRequest
		}
		incidents := []string{"incident-a", "incident-b"}
		persisted := make([]written, 0, len(incidents))
		for _, incident := range incidents {
			f := newControlPlaneFixture(t, "1.37", nil)
			f.expectUpgrades()
			f.expectRequest(cpCluster("normal"), nil, "1.37", forbidden(incident))
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			for _, body := range f.patches() {
				g.Expect(body).NotTo(ContainSubstring(incident), "the incident ID goes to the controller log only")
			}
			cp := f.controlPlane()
			w := written{conditions: map[string]string{}, update: cp.Status.VersionUpdateRequest}
			for _, c := range cp.Status.Conditions {
				w.conditions[c.Type] = string(c.Status) + "/" + c.Reason + "/" + c.Message
			}
			persisted = append(persisted, w)
		}
		g.Expect(persisted[1]).To(Equal(persisted[0]), "the status does not depend on IBM's incident ID")
	})

	t.Run("the incident ID goes to the controller log and not into the condition", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", nil)
		f.expectUpgrades()
		f.expectRequest(cpCluster("normal"), nil, "1.37", forbidden("incident-a"))
		captured := &capturedLog{}

		_, err := f.reconcileLogged(captured.logger())

		g.Expect(err).NotTo(HaveOccurred())
		// IBM support needs the incident ID: the controller log keeps IBM's whole answer (requestVersionUpdate).
		refusals := captured.matching(`"msg"="IBM Cloud did not complete a call"`,
			`"call"="requesting the control plane update of IBM cluster iksclusterid00000001 to 1.37"`)
		g.Expect(refusals).To(HaveLen(1), "captured log: %v", captured.lines)
		g.Expect(refusals[0]).To(ContainSubstring("[incident incident-a]"))
		g.Expect(refusals[0]).To(ContainSubstring("(code E3c1a)"))
		// The condition carries IBM's code only.
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason))
		g.Expect(upToDate.Message).To(Equal(deniedMessage))
		g.Expect(upToDate.Message).NotTo(ContainSubstring("incident"))
	})

	t.Run("a recorded version skip refusal stays until the generation changes", func(t *testing.T) {
		g := NewWithT(t)
		refusal := "IBM refused the control plane update to 1.37 as a version skip (IBM code E9999); set spec.version to " +
			"a version status.controlPlaneVersion.available lists; CAPIBM requests no update until the spec changes"
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -2*time.Hour, 1)
			objs.cp.Status.Conditions = append(objs.cp.Status.Conditions, metav1.Condition{
				Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition, Status: metav1.ConditionFalse,
				Reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
				Message: refusal, ObservedGeneration: controlPlaneTestGeneration, LastTransitionTime: metav1.NewTime(cpTestStart.Add(-2 * time.Hour))})
		})
		f.allowUpgrades(controlPlaneTestUpgrades())

		result, err := f.reconcileAt(0, func() { f.expectObserve(cpCluster("normal")) })

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Message).To(Equal(refusal), "kept past the retry backoff, with no ListWorkers and no call")

		// A spec change raises metadata.generation (the fake client does not, so the test does).
		cp := f.controlPlane()
		cp.Generation++
		g.Expect(f.client.Update(ctx, cp)).To(Succeed())
		_, err = f.reconcileAt(time.Minute, func() { f.expectRequest(cpCluster("normal"), nil, "1.37", nil) })
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.VersionUpdateRequest.Attempts).To(Equal(int32(2)))
	})
}

func TestControlPlaneVersionCallBudget(t *testing.T) {
	t.Run("an up-to-date control plane costs GetCluster and an hourly upgrade path read", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(cpNoUpgrades(), nil))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason))
		g.Expect(upToDate.Message).To(Equal("the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM " +
			"applies control plane patches itself"))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(rolling.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneNotRollingOutReason))

		// Within the hour the VersionsCache answers: the steady polls cost GetCluster only.
		for _, after := range []time.Duration{5 * time.Minute, 59 * time.Minute} {
			_, err = f.reconcileAt(after, func() { f.expectObserve(cpCluster("normal")) })
			g.Expect(err).NotTo(HaveOccurred())
		}
		// An hour after the read IBM is asked again.
		_, err = f.reconcileAt(time.Hour, func() {
			gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(cpNoUpgrades(), nil))
		})
		g.Expect(err).NotTo(HaveOccurred())
	})

	t.Run("a held request lists no workers and reads the upgrade path through the cache", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -time.Minute, 1)
		})
		// One read for both reconciles, for status only (the grace row holds the request before the path is needed): the
		// cache answers the second.
		f.expectUpgrades().Times(1)

		for _, after := range []time.Duration{0, time.Minute} {
			_, err := f.reconcileAt(after, func() { f.expectObserve(cpCluster("normal")) })
			g.Expect(err).NotTo(HaveOccurred())
			upToDate, _ := f.controlPlaneConditions()
			g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		}
	})

	t.Run("a 429 of a kubeconfig refresh holds every call of the step until Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		// The Secret is CAPIBM's own and due for a refresh by age (a two-year certificate past the 15%-remaining point
		// from which IBM issues a new one), so the kubeconfig step asks IBM for the admin kubeconfig, and IBM answers 429.
		stored := newKubeconfigCredentials(t, cpTestAgingAge)
		value := buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, stored)
		f, prober := newBoundFixture(t, func(objs *cpObjects) {
			objs.cp.Generation = controlPlaneTestGeneration
			objs.cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
			objs.cp.Spec.Version = "1.37"
			objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-cpTestAgingAge), caFetchedRecently()))
		})
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		rateLimited := &kubernetesservice.APIError{Operation: kubernetesservice.OpGetAdminKubeconfig, StatusCode: http.StatusTooManyRequests,
			RetryAfter: 10 * time.Minute}
		// No upgrade path read, no ListWorkers and no UpdateControlPlaneVersion inside IBM's wait: gomock fails the
		// test on any of them.
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(nil, rateLimited))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 10*time.Minute), "never before Retry-After")
		g.Expect(result.RequeueAfter).To(BeNumerically("<", 11*time.Minute))
		cp := f.controlPlane()
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "no attempt on record for a request that was never sent")
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(BeNil(),
			"the step did not run")

		// Retry-After later the refresh attempt is on record, so the kubeconfig step waits for its own backoff, and the
		// step requests the update.
		_, err = f.reconcileAt(10*time.Minute, func() {
			f.expectUpgrades()
			f.expectRequest(cpCluster("normal"), nil, "1.37", nil)
		})
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 10*time.Minute, 1))
	})

	t.Run("a 429 of the step waits for Retry-After although the kubeconfig re-checks a CA near expiry every minute", func(t *testing.T) {
		g := NewWithT(t)
		// The Secret is CAPIBM's own and its CA expires in 6 h, so the kubeconfig step fetches the CA again and asks to
		// look at it again after MinRequeue (1 m). The control plane version step runs after it in the same reconcile,
		// and IBM answers its upgrade path read with 429 and a Retry-After of 10 m.
		ca := newTestClusterCA(t, cpTestStart.Add(6*time.Hour))
		creds := kubeconfigCredentials{ca: ca, admin: ca.issueAdmin(t, cpTestAdminCN, cpTestStart.Add(-time.Hour), cpTestStart.Add(5*time.Hour))}
		value := buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, creds)
		f, prober := newBoundFixture(t, func(objs *cpObjects) {
			objs.cp.Generation = controlPlaneTestGeneration
			objs.cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
			objs.cp.Spec.Version = "1.37"
			objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), map[string]string{
				managedscope.KubeconfigRefreshCheckedAtAnnotation: "2026-11-16T03:00:00Z"}))
		})
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: ca.pem}, nil),
			f.expectUpgradesAnswer(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades,
				StatusCode: http.StatusTooManyRequests, RetryAfter: 10 * time.Minute}))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(BeZero(), "no UpdateControlPlaneVersion without IBM's upgrade path")
		// The next reconcile starts with GetCluster, a call of the same identity, so the CA re-check waits too.
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 10*time.Minute), "never before Retry-After, not even for the CA re-check")
		g.Expect(result.RequeueAfter).To(BeNumerically("<", 11*time.Minute))
	})

	t.Run("an IBM control plane patch is RollingOut with no request", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		patching := cpCluster("normal")
		patching.TargetVersion = "1.36.6_1541"
		gomock.InOrder(f.expectObserve(patching), f.expectUpgrades())

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 2*time.Minute)
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue), "a patch never makes the control plane outdated")
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(rolling.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason))
		g.Expect(rolling.Message).To(Equal("IBM is applying control plane patch 1.36.6_1541"))
	})

	t.Run("a newer patch on the same minor is UpToDate with no request", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		patched := cpCluster("normal")
		patched.ControlPlaneKubeVersion, patched.TargetVersion = "1.36.6_1541", "1.36.6_1541"
		gomock.InOrder(f.expectObserve(patched), f.expectUpgrades())

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(f.controlPlane().Status.ControlPlaneVersion.Current).To(Equal("1.36.6_1541"))
	})

	t.Run("the step waits for initialization", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.Initialization.ControlPlaneInitialized = nil
		})
		// The user's Secret does not pass the probe, so the control plane stays uninitialized: no upgrade path read, no
		// ListWorkers and no condition of the control plane version step.
		f.r.Prober.(*kubeconfigProber).setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
		})
		f.expectObserve(cpCluster("normal"))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(BeNil())
		g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)).To(BeNil())
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
	})
}

// controlPlaneAvailableNote is the note the True VersionUpToDate message of the control plane version tests carries
// while IBM's upgrade path lists 1.37 and 1.38 above the control plane's 1.36.
const controlPlaneAvailableNote = "; update available: IBM's upgrade path for this cluster lists 1.37, 1.38; raise spec.version to update"

// controlPlaneTwoNewerUpgrades is IBM's upgrade path with two minors above the control plane's 1.36 and a newer patch
// of 1.36.
func controlPlaneTwoNewerUpgrades() *kubernetesservice.ControlPlaneUpgrades {
	upgrades := controlPlaneTestUpgrades()
	upgrades.Versions = append(upgrades.Versions, kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 38, Patch: 0, Build: 1520},
		kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 36, Patch: 6, Build: 1550})
	return upgrades
}

// TestControlPlaneVersionAvailableUpdates runs the informational "update available" signal through Reconcile: the
// minors IBM's upgrade path lists above the control plane's go to status.controlPlaneVersion.available, the control
// plane patch it lists to status.controlPlaneVersion.availablePatch, and both into the message of a VersionUpToDate
// that stays True; the VersionsCache keeps IBM's read to once an hour per control plane version, a repeat writes no
// status, and a failed read changes neither the values nor the condition.
func TestControlPlaneVersionAvailableUpdates(t *testing.T) {
	const upToDate136 = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"
	const patchNote = "; IBM lists control plane patch 1.36.6_1550 for this cluster, which IBM applies itself"

	t.Run("newer versions are listed and named while the control plane stays up to date, and a repeat writes nothing", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(controlPlaneTwoNewerUpgrades(), nil))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37", "1.38"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))
		upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason)
		g.Expect(upToDate.Message).To(Equal(upToDate136 + patchNote + controlPlaneAvailableNote))
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "an available minor or patch is never requested")
		settled := len(f.patches())

		// The next poll: the VersionsCache answers, and the same values and condition write no status.
		_, err = f.reconcileAt(5*time.Minute, func() { f.expectObserve(cpCluster("normal")) })
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.patches()).To(HaveLen(settled), "no status write for the same values")
	})

	t.Run("ROKS lists the OpenShift minors IBM's upgrade path lists for it", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "4.21", withOpenShift)
		gomock.InOrder(f.expectObserve(roksCluster()), f.expectUpgradesAnswer(controlPlaneTestUpgradesOpenShift(), nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"4.22"}))
		upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason)
		g.Expect(upToDate.Message).To(HaveSuffix("; update available: IBM's upgrade path for this cluster lists 4.22; raise " +
			"spec.version to update"))
	})

	t.Run("a failed read keeps the values and the True condition, which says why, until IBM answers again", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.36", nil)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades())
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		before := f.controlPlane()
		g.Expect(before.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}))
		kept := conditions.Get(before, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition).DeepCopy()
		g.Expect(kept.Message).To(Equal(upToDate136 + "; update available: IBM's upgrade path for this cluster lists 1.37; " +
			"raise spec.version to update"))

		failures := []struct {
			answer error
			// problem is the note the True message carries for it.
			problem string
		}{
			{answer: ibmError(kubernetesservice.OpListControlPlaneUpgrades, http.StatusInternalServerError, ""),
				problem: "IBM answered HTTP 500"},
			{answer: ibmErrorWithIncident(kubernetesservice.OpListControlPlaneUpgrades, http.StatusForbidden, "E3c1a", "incident-a"),
				problem: "IBM answered HTTP 403 (IBM code E3c1a)"},
			{answer: &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades,
				StatusCode: http.StatusTooManyRequests, RetryAfter: 3 * time.Minute}, problem: "IBM answered HTTP 429"},
			{answer: &kubernetesservice.GraphQLError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusOK,
				Code: "GRAPHQL_VALIDATION_FAILED", Count: 1}, problem: "IBM answered with GraphQL errors (code GRAPHQL_VALIDATION_FAILED)"},
		}
		for i, failure := range failures {
			// The first read is an hour old, and each failure comes once the VersionsCache's hold of the one before
			// is over, so IBM is asked each time.
			at := time.Hour + time.Duration(i)*managedscope.VersionsFailureHold
			result, err := f.reconcileAt(at, func() {
				gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(nil, failure.answer))
			})

			g.Expect(err).NotTo(HaveOccurred(), "the read is informational: its failure is no reconcile error (%v)", failure.answer)
			expectRequeue(g, result, 5*time.Minute)
			cp := f.controlPlane()
			g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}), "the last list is kept (%v)", failure.answer)
			upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason)
			g.Expect(upToDate.Message).To(Equal(kept.Message+"; CAPIBM cannot read IBM's upgrade path for IBM cluster "+
				cpIKSClusterID+": "+failure.problem+", so status.controlPlaneVersion.available and "+
				"status.controlPlaneVersion.availablePatch keep their last values"), "the True message says why (%v)", failure.answer)
			g.Expect(upToDate.LastTransitionTime.Equal(&kept.LastTransitionTime)).To(BeTrue(), "still True (%v)", failure.answer)
			settled := len(f.patches())

			// Within the hold the failure is answered from the cache: GetCluster only (gomock fails the test on a call),
			// and the same message, so no status write.
			_, err = f.reconcileAt(at+time.Minute, func() { f.expectObserve(cpCluster("normal")) })
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.patches()).To(HaveLen(settled), "the same failure writes nothing (%v)", failure.answer)
		}

		// IBM answers again, now with a second newer minor and a patch: the values and the message follow.
		_, err = f.reconcileAt(time.Hour+time.Duration(len(failures))*managedscope.VersionsFailureHold, func() {
			gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(controlPlaneTwoNewerUpgrades(), nil))
		})
		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37", "1.38"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(Equal("1.36.6_1550"))
		upToDate := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		g.Expect(upToDate.Message).To(Equal(upToDate136 + patchNote + controlPlaneAvailableNote))
		g.Expect(upToDate.LastTransitionTime.Equal(&kept.LastTransitionTime)).To(BeTrue(), "the condition stayed True throughout")
	})

	t.Run("a failed read after the control plane reached a listed minor drops that minor and the old patch", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -40*time.Minute, 1)
			objs.cp.Status.ControlPlaneVersion.Available = []string{"1.37", "1.38"}
			objs.cp.Status.ControlPlaneVersion.AvailablePatch = "1.36.6_1550"
		})
		done := cpCluster("normal")
		done.ControlPlaneKubeVersion, done.TargetVersion = "1.37.1_1517", "1.37.1_1517"
		gomock.InOrder(f.expectObserve(done), f.expectUpgradesAnswer(nil,
			ibmError(kubernetesservice.OpListControlPlaneUpgrades, http.StatusBadGateway, "")))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(Equal([]string{"1.38"}))
		g.Expect(cp.Status.ControlPlaneVersion.AvailablePatch).To(BeEmpty())
		upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason)
		g.Expect(upToDate.Message).To(Equal("the control plane runs 1.37.1_1517, minor 1.37 as spec.version asks; IBM " +
			"applies control plane patches itself; update available: IBM's upgrade path for this cluster lists 1.38; raise " +
			"spec.version to update; CAPIBM cannot read IBM's upgrade path for IBM cluster " + cpIKSClusterID + ": IBM " +
			"answered HTTP 502, so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values"))
	})
}

// TestControlPlaneVersionSkewNamesThePools checks through Reconcile that the worker skew guard reads the
// Cluster's IBMCloudManagedMachinePools (from the management cluster, no IBM call) and names, per pool, how its skewed
// workers reach the control plane's minor: the Manual pool needs its owner's spec.rollout.after or the Automatic
// policy, the Automatic pool replaces them itself. No UpdateControlPlaneVersion is sent: CAPIBM never forces the
// update.
func TestControlPlaneVersionSkewNamesThePools(t *testing.T) {
	g := NewWithT(t)
	pool := func(name, poolID string, policy infrav1.WorkerUpdatePolicy) *infrav1.IBMCloudManagedMachinePool {
		return &infrav1.IBMCloudManagedMachinePool{
			ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: name, Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
			Spec: infrav1.IBMCloudManagedMachinePoolSpec{PoolName: name, Flavor: "bx2.4x16", Zones: []infrav1.WorkerPoolZone{{Name: "us-south-1"}},
				WorkerUpdates: infrav1.WorkerUpdatesSpec{Policy: policy}},
			Status: infrav1.IBMCloudManagedMachinePoolStatus{PoolID: poolID},
		}
	}
	f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
		objs.extra = append(objs.extra, pool("held", "p-held", infrav1.WorkerUpdatePolicyManual),
			pool("follows", "p-follows", infrav1.WorkerUpdatePolicyAutomatic))
	})
	workers := controlPlaneTestWorkers("1.34.9_1520", "1.34.9_1520", "1.36.5_1540")
	workers[0].PoolID, workers[1].PoolID, workers[2].PoolID = "p-held", "p-follows", "p-held"
	f.expectObserve(cpCluster("normal"))
	gomock.InOrder(f.expectUpgrades(), f.expectWorkers(workers)) // no UpdateControlPlaneVersion: gomock fails the test on one

	_, err := f.reconcile()

	g.Expect(err).NotTo(HaveOccurred())
	upToDate := conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	g.Expect(upToDate).NotTo(BeNil())
	g.Expect(upToDate.Reason).To(Equal("BlockedByWorkerSkew"))
	g.Expect(upToDate.Message).To(Equal("IBM refuses a control plane update to 1.37 while a worker runs more than 2 minor(s) below it: " +
		"workers w0, w1; CAPIBM never forces it, so the update waits until they run the control plane's minor: " +
		"IBMCloudManagedMachinePool held (spec.workerUpdates.policy Manual) keeps its workers on their minor: set its " +
		"spec.rollout.after to replace them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic; " +
		"IBMCloudManagedMachinePool follows (spec.workerUpdates.policy Automatic) replaces its workers onto the control plane's minor, " +
		"as spec.rollout.strategy says once the disruption checks allow it"))
}

// TestControlPlaneVersionSkewPoolListFailure checks the failure path of the skew guard's pool listing: when the
// management cluster's cache cannot list the Cluster's IBMCloudManagedMachinePools for the BlockedByWorkerSkew message,
// the reconcile fails transiently with an error that names the listing, sends no UpdateControlPlaneVersion (although no
// worker is skewed, the guard's inputs are incomplete) and records no control plane update request. The listing fails
// only once ListWorkers has answered, so that every read of the reconcile before the guard goes through.
func TestControlPlaneVersionSkewPoolListFailure(t *testing.T) {
	g := NewWithT(t)
	f := newControlPlaneFixture(t, "1.37", nil)
	var workersListed atomic.Bool
	cache, ok := f.client.(client.WithWatch)
	g.Expect(ok).To(BeTrue(), "the fixture's client is a controller-runtime fake client")
	f.r.Client = interceptor.NewClient(cache, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, pools := list.(*infrav1.IBMCloudManagedMachinePoolList); pools && workersListed.Load() {
				return errors.New("the cache is not synced")
			}
			return c.List(ctx, list, opts...)
		},
	})
	f.expectObserve(cpCluster("normal"))
	listWorkers := f.expectWorkers(controlPlaneTestWorkers("1.36.5_1540", "1.36.5_1540")).
		Do(func(context.Context, string, string) { workersListed.Store(true) })
	gomock.InOrder(f.expectUpgrades(), listWorkers) // no UpdateControlPlaneVersion: gomock fails the test on one

	_, err := f.reconcile()

	g.Expect(err).To(MatchError(ContainSubstring("listing the IBMCloudManagedMachinePools of Cluster " + cpTestName +
		" for the worker skew guard: the cache is not synced")))
	g.Expect(workersListed.Load()).To(BeTrue(), "the failure hit the guard's listing, after ListWorkers")
	g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(Equal(controlplanev1.VersionUpdateRequest{}), "no request on record")
	rollingOut := conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)
	g.Expect(rollingOut == nil || rollingOut.Status != metav1.ConditionTrue).To(BeTrue(), "no control plane update rolls out")
}

func TestControlPlaneVersionGuards(t *testing.T) {
	testCases := []struct {
		name    string
		desired string
		// cluster changes the bound cluster IBM reports.
		cluster func(c *kubernetesservice.Cluster)
		// expect sets the IBM calls after the GetCluster; nil expects one upgrade path read answering
		// controlPlaneTestUpgrades, which the step makes for status.controlPlaneVersion.available when the decision
		// itself does not read it.
		expect      func(f *cpFixture)
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
		wantRequeue time.Duration
		// wantAvailable is status.controlPlaneVersion.available afterwards.
		wantAvailable []string
	}{
		{name: "a minor beyond the one IBM lists makes no request", desired: "1.38",
			wantStatus: metav1.ConditionFalse, wantReason: "VersionSkipNotAllowed", wantRequeue: 5 * time.Minute,
			wantMessage: "IBM's upgrade path for IBM cluster iksclusterid00000001 lists 1.37 above the control plane's minor 1.36, " +
				"not spec.version 1.38: IBM updates a control plane only to a version it lists, so set spec.version to 1.37 first " +
				"and raise it again once the control plane runs it", wantAvailable: []string{"1.37"}},
		{name: "downgrade makes no request", desired: "1.35",
			wantStatus: metav1.ConditionFalse, wantReason: "DowngradeNotAllowed", wantRequeue: 5 * time.Minute,
			wantMessage: "spec.version 1.35 is below the control plane's minor 1.36 (IBM version 1.36.5_1537); IBM cannot roll " +
				"a control plane back, so set spec.version to 1.36", wantAvailable: []string{"1.37"}},
		{name: "a minor IBM's upgrade path does not list lists no workers", desired: "1.37",
			expect: func(f *cpFixture) {
				f.expectUpgradesAnswer(cpNoUpgrades(), nil)
			},
			wantStatus: metav1.ConditionFalse, wantReason: "VersionNotAvailable", wantRequeue: 5 * time.Minute,
			wantMessage: "IBM's upgrade path for IBM cluster iksclusterid00000001 does not list Kubernetes 1.37 for its control plane, " +
				"which runs 1.36.5_1537 (IBM lists: none); CAPIBM requests only a version IBM lists, and " +
				"status.controlPlaneVersion.available shows them"},
		{name: "worker skew blocks the request", desired: "1.37",
			expect: func(f *cpFixture) {
				gomock.InOrder(f.expectUpgrades(), f.expectWorkers(controlPlaneTestWorkers("1.36.5_1540", "1.34.9_1520")))
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByWorkerSkew", wantRequeue: 5 * time.Minute,
			wantMessage: "IBM refuses a control plane update to 1.37 while a worker runs more than 2 minor(s) below it: worker w1; CAPIBM " +
				"never forces it, so the update waits until they run the control plane's minor: IBM pool (unknown), which no " +
				"IBMCloudManagedMachinePool manages: replace its workers yourself with `ibmcloud ks worker replace --update`",
			wantAvailable: []string{"1.37"}},
		// Row 4 at every step of a CA rotation, with IBM's exact values: the steps IBM works on poll every minute, the step
		// that waits for the workers and the rotate and an unknown status poll at the steady interval, and rotation_complete,
		// which stays for good after a rotation, holds nothing.
		{name: "IBM creating a new CA blocks the request and polls every minute", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.CARotationStatus, c.CARotationTriggerDate = "create_in_progress", "2026-11-16T03:00:00+0000"
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByCARotation", wantRequeue: time.Minute,
			wantMessage: "IBM is creating a new CA for cluster iksclusterid00000001 (CA rotation status create_in_progress); " +
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes",
			wantAvailable: []string{"1.37"}},
		{name: "IBM waiting for the workers and the rotate blocks the request and polls at the steady interval", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.CARotationStatus, c.CARotationTriggerDate, c.CARotationCompletedDate = "ready_for_rotation",
					"2026-11-16T02:00:00+0000", "2026-11-16T02:06:00+0000"
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByCARotation", wantRequeue: 5 * time.Minute,
			wantMessage: "IBM created a new CA for cluster iksclusterid00000001 and waits for its rotation (CA rotation status " +
				"ready_for_rotation): set spec.certificateAuthority.rotateAfter to 2026-11-16T02:00:00Z, when its create step began, to let " +
				"CAPIBM finish it: the workers are replaced (by CAPIBM in pools whose spec.workerUpdates.policy is Automatic, by " +
				"the pool's spec.rollout.after in Manual pools), and CAPIBM rotates to the new CA; " +
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes",
			wantAvailable: []string{"1.37"}},
		{name: "IBM rotating blocks the request and polls every minute", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.CARotationStatus, c.CARotationTriggerDate = "rotating", "2026-11-16T03:00:00+0000"
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByCARotation", wantRequeue: time.Minute,
			wantMessage: "IBM is rotating cluster iksclusterid00000001 to its new CA (CA rotation status rotating); " +
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes",
			wantAvailable: []string{"1.37"}},
		// IBM refreshes the control plane during the steps it works on (live captures of 2026-11-26, masterState
		// updating): the control plane stays available, and row 4 names the CA rotation.
		{name: "IBM refreshing the control plane for a CA rotation blocks the request and polls every minute", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				withLiveControlPlane(t, c, "iks-getCluster-ca-rotating-control_plane_updating.json")
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByCARotation", wantRequeue: time.Minute,
			wantMessage: "IBM is rotating cluster iksclusterid00000001 to its new CA (CA rotation status rotating); " +
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes",
			wantAvailable: []string{"1.37"}},
		// A control plane IBM refreshes outside a CA rotation takes no update (IBM answered 400 Ef9cc to one,
		// 2026-11-26): outside a CA step masterState updating counts as an update IBM runs (IsVersionUpdatePending), so
		// row 1 holds it.
		{name: "a control plane IBM refreshes outside a CA rotation holds the request as an update IBM runs", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.ControlPlaneState, c.ControlPlaneStatus = "updating", "Refresh in progress."
			},
			wantStatus: metav1.ConditionFalse, wantReason: "UpgradePending", wantRequeue: 2 * time.Minute,
			wantMessage: "IBM is updating the control plane from 1.36.5_1537 (masterState updating); the update to 1.37 waits until IBM " +
				"finishes it",
			wantAvailable: []string{"1.37"}},
		// Row 5: a control plane IBM still deploys takes no update.
		{name: "a control plane IBM still deploys blocks the request", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.ControlPlaneState, c.ControlPlaneStatus = "deploying", "Deploy in progress."
			},
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByClusterState", wantRequeue: time.Minute,
			wantMessage: "IBM reports masterState deploying for cluster iksclusterid00000001; IBM takes no control plane update while " +
				"it refreshes or deploys the control plane, so the update to 1.37 waits",
			wantAvailable: []string{"1.37"}},
		{name: "a CA rotation with an unknown status blocks the request and polls at the steady interval", desired: "1.37",
			cluster:    func(c *kubernetesservice.Cluster) { c.CARotationStatus = "rotation_paused" },
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByCARotation", wantRequeue: 5 * time.Minute,
			wantMessage: `IBM reports CA rotation status "rotation_paused" for cluster iksclusterid00000001, which CAPIBM does ` +
				"not know; CAPIBM holds the update to 1.37 as it does during a rotation, in which IBM refuses control plane minor " +
				"updates, and the update waits until IBM reports rotation_complete or another known status",
			wantAvailable: []string{"1.37"}},
		{name: "a completed CA rotation does not block the request", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) {
				c.CARotationStatus, c.CARotationTriggerDate, c.CARotationCompletedDate = "rotation_complete",
					"2026-11-01T10:00:00+0000", "2026-11-01T10:09:00+0000"
			},
			expect: func(f *cpFixture) {
				gomock.InOrder(f.expectUpgrades(), f.expectWorkers(nil), f.expectUpdateControlPlaneVersion("1.37", nil))
			},
			wantStatus: metav1.ConditionFalse, wantReason: "UpgradePending", wantRequeue: 2 * time.Minute, wantAvailable: []string{"1.37"}},
		{name: "an up-to-date control plane during a CA rotation is UpToDate", desired: "1.36",
			cluster: func(c *kubernetesservice.Cluster) {
				c.CARotationStatus, c.CARotationTriggerDate = "rotating", "2026-11-16T03:00:00+0000"
			},
			wantStatus: metav1.ConditionTrue, wantReason: "UpToDate", wantRequeue: 5 * time.Minute, wantAvailable: []string{"1.37"}},
		{name: "a deny-listed state blocks the request", desired: "1.37",
			cluster:    func(c *kubernetesservice.Cluster) { c.State = "unavailable" },
			wantStatus: metav1.ConditionFalse, wantReason: "BlockedByClusterState", wantRequeue: 5 * time.Minute,
			wantMessage: "IBM cluster state unavailable does not allow a control plane update; the update to 1.37 waits", wantAvailable: []string{"1.37"}},
		// H9, Confirmed by the IKS API team (2026-11-28): warning and critical do not prohibit state transitions.
		{name: "critical is not blocked", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) { c.State = "critical" },
			expect: func(f *cpFixture) {
				gomock.InOrder(f.expectUpgrades(), f.expectWorkers(nil), f.expectUpdateControlPlaneVersion("1.37", nil))
			},
			wantStatus: metav1.ConditionFalse, wantReason: "UpgradePending", wantRequeue: 2 * time.Minute, wantAvailable: []string{"1.37"}},
		{name: "update_canceled is not blocked", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) { c.State = "update_canceled" },
			expect: func(f *cpFixture) {
				gomock.InOrder(f.expectUpgrades(), f.expectWorkers(nil), f.expectUpdateControlPlaneVersion("1.37", nil))
			},
			wantStatus: metav1.ConditionFalse, wantReason: "UpgradePending", wantRequeue: 2 * time.Minute, wantAvailable: []string{"1.37"}},
		{name: "unsupported is not blocked", desired: "1.37",
			cluster: func(c *kubernetesservice.Cluster) { c.State = "unsupported" },
			expect: func(f *cpFixture) {
				gomock.InOrder(f.expectUpgrades(), f.expectWorkers(nil), f.expectUpdateControlPlaneVersion("1.37", nil))
			},
			wantStatus: metav1.ConditionFalse, wantReason: "UpgradePending", wantRequeue: 2 * time.Minute, wantAvailable: []string{"1.37"}},
		{name: "unsupported on the requested minor stays True with the note", desired: "1.36",
			cluster:    func(c *kubernetesservice.Cluster) { c.State = "unsupported" },
			wantStatus: metav1.ConditionTrue, wantReason: "UpToDate", wantRequeue: 5 * time.Minute,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself; IBM no longer supports 1.36: raise spec.version to 1.37, which IBM's upgrade path for this cluster " +
				"lists; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update",
			wantAvailable: []string{"1.37"}},
		{name: "an end of support within 45 days is mentioned", desired: "1.36",
			cluster:    func(c *kubernetesservice.Cluster) { c.VersionEOS = "2026-12-20T23:59:59+0000" },
			wantStatus: metav1.ConditionTrue, wantReason: "UpToDate", wantRequeue: 5 * time.Minute,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself; IBM ends support for 1.36 on 2026-12-20, so plan the update to 1.37; update available: IBM's upgrade " +
				"path for this cluster lists 1.37; raise spec.version to update", wantAvailable: []string{"1.37"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newControlPlaneFixture(t, tc.desired, nil)
			c := cpCluster("normal")
			if tc.cluster != nil {
				tc.cluster(c)
			}
			f.expectObserve(c)
			if tc.expect != nil {
				tc.expect(f)
			} else {
				f.expectUpgrades()
			}

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, tc.wantRequeue)
			upToDate, _ := f.controlPlaneConditions()
			g.Expect(upToDate.Status).To(Equal(tc.wantStatus), upToDate.Message)
			g.Expect(upToDate.Reason).To(Equal(tc.wantReason), upToDate.Message)
			if tc.wantMessage != "" {
				g.Expect(upToDate.Message).To(Equal(tc.wantMessage))
			}
			g.Expect(f.controlPlane().Status.ControlPlaneVersion.Available).To(Equal(tc.wantAvailable))
		})
	}
}

func TestControlPlaneVersionUpdateProgress(t *testing.T) {
	t.Run("a pending control plane writes no pending marker", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -10*time.Minute, 1)
		})
		pending := cpCluster("normal")
		pending.ControlPlaneKubeVersion, pending.TargetVersion = "1.37.1_1517 (pending)", "1.37.1_1517"
		gomock.InOrder(f.expectObserve(pending), f.expectUpgrades())

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 2*time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Status.ControlPlaneVersion.Current).To(Equal("1.37.1_1517"))
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(rolling.Message).To(Equal("IBM shows control plane version 1.37.1_1517 as pending"))
		for _, body := range f.patches() {
			g.Expect(body).NotTo(ContainSubstring("(pending)"), "no status write carries the (pending) marker")
		}
	})

	t.Run("IBM updating the control plane is RollingOut also while the control plane is not ready", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -10*time.Minute, 1)
		})
		updating := cpCluster("updating")
		updating.ControlPlaneState, updating.ControlPlaneStatus = "updating", "Version update in progress."
		updating.TargetVersion = "1.37.1_1517"
		gomock.InOrder(f.expectObserve(updating), f.expectUpgrades())

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		// IBM updates the control plane in service (IsControlPlaneUpdatingInService): the stored kubeconfig is probed
		// and decides Available, so the control plane update poll brings the next look, not the readiness poll of a
		// control plane that never became ready.
		expectRequeue(g, result, 2*time.Minute)
		available := conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition)
		g.Expect(available).NotTo(BeNil())
		g.Expect(available.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(available.Message).To(Equal(`IBM is updating the control plane of cluster iksclusterid00000001 (masterState updating, ` +
			`update in progress); IBM keeps the control plane serving during an update, so the probe of its API ` +
			`server decides Available`))
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(rolling.Message).To(Equal("IBM is updating the control plane to 1.37.1_1517"))
		g.Expect(f.controlPlane().Status.ControlPlaneVersion.Available).To(Equal([]string{"1.37"}),
			"the control plane still runs 1.36, so 1.37 is still newer")
	})

	t.Run("the control plane on the requested minor clears versionUpdateRequest", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = controlPlaneRecorded("1.37", -40*time.Minute, 1)
			objs.cp.Status.ControlPlaneVersion.Available = []string{"1.37"}
		})
		done := cpCluster("normal")
		done.ControlPlaneKubeVersion, done.TargetVersion = "1.37.1_1517", "1.37.1_1517"
		gomock.InOrder(f.expectObserve(done), f.expectUpgrades())

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(BeEmpty(), "IBM lists nothing above the minor the control plane reached")
		upToDate, rolling := f.controlPlaneConditions()
		g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(upToDate.Message).To(Equal("the control plane runs 1.37.1_1517, minor 1.37 as spec.version asks; IBM " +
			"applies control plane patches itself"))
		g.Expect(rolling.Status).To(Equal(metav1.ConditionFalse))
	})
}

// controlPlaneStaleUpToDate is the VersionUpToDate=True of the control plane's minor 1.36, as it was written for the
// generation before spec.version was raised to 1.37: the stale True that a definitive failure of an input call of the
// control plane update must replace.
const controlPlaneStaleUpToDate = "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself"

// withStaleUpToDate gives the control plane the True of controlPlaneStaleUpToDate, written for the generation before
// the raise of spec.version.
func withStaleUpToDate(objs *cpObjects) {
	objs.cp.Status.Conditions = append(objs.cp.Status.Conditions, metav1.Condition{
		Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition, Status: metav1.ConditionTrue,
		Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason, Message: controlPlaneStaleUpToDate,
		ObservedGeneration: controlPlaneTestGeneration - 1, LastTransitionTime: metav1.NewTime(cpTestStart.Add(-24 * time.Hour))})
}

// expectStaleUpToDate checks that the persisted control plane still carries the True of withStaleUpToDate.
func (f *cpFixture) expectStaleUpToDate(g Gomega) {
	upToDate, _ := f.controlPlaneConditions()
	g.ExpectWithOffset(1, upToDate).NotTo(BeNil())
	g.ExpectWithOffset(1, upToDate.Status).To(Equal(metav1.ConditionTrue))
	g.ExpectWithOffset(1, upToDate.Message).To(Equal(controlPlaneStaleUpToDate), "the condition is left as it is")
	g.ExpectWithOffset(1, upToDate.ObservedGeneration).To(Equal(int64(controlPlaneTestGeneration - 1)))
}

// TestControlPlaneVersionInputFailures runs the failures of the calls for the inputs of the control plane update (IBM's
// upgrade path, ListWorkers) through Reconcile: after a raise of spec.version every failed read of the upgrade path, and
// a definitive answer to ListWorkers, replace the stale VersionUpToDate=True of the old minor with False
// (PermissionDenied for a 403, IBMAPIError for the others) with IBM's code only, write no status while the same failure
// repeats, also with a new incident ID, and are looked at again at the next poll or with backoff; the ListWorkers answers
// that their own handling retries leave the condition as it is. No UpdateControlPlaneVersion is sent in any of them:
// CAPIBM never requests a version without IBM's upgrade path.
func TestControlPlaneVersionInputFailures(t *testing.T) {
	const workersDenied = "IBM Cloud Kubernetes Service refused listing the workers of IBM cluster iksclusterid00000001 with " +
		"HTTP 403 (IBM code E3e8a), so the control plane update to 1.37 waits: the credentials of the CAPIBM controller identity need " +
		"the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource group; " +
		"CAPIBM tries again at the next poll of the control plane"
	listWorkersFails := func(f *cpFixture, status int, code, incident string) *gomock.Call {
		return f.kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).
			Return(nil, ibmErrorWithIncident(kubernetesservice.OpListWorkers, status, code, incident))
	}

	t.Run("a 403 on ListWorkers after a raise is PermissionDenied and settles until the role is granted", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		normal := cpCluster("normal")
		gomock.InOrder(f.expectObserve(normal), f.expectUpgrades(), listWorkersFails(f, http.StatusForbidden, "E3e8a", "incident-a"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Status.VersionUpdateRequest).To(BeZero(), "no UpdateControlPlaneVersion")
		upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason)
		g.Expect(upToDate.Message).To(Equal(workersDenied))
		g.Expect(upToDate.ObservedGeneration).To(Equal(int64(controlPlaneTestGeneration)))
		expectNoIdentityDetails(g, upToDate.Message)
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedReason)
		for _, body := range f.patches() {
			g.Expect(body).NotTo(ContainSubstring("incident-a"), "the incident ID goes to the controller log only")
		}
		settled := len(f.patches())

		// The next poll gets the same refusal with a new incident ID: the same condition, so no status write.
		_, err = f.reconcileAt(5*time.Minute, func() {
			gomock.InOrder(f.expectObserve(normal), listWorkersFails(f, http.StatusForbidden, "E3e8a", "incident-b"))
		})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.patches()).To(HaveLen(settled), "a repeated refusal writes no status")

		// The role is granted: the next poll lists the workers and requests the update.
		_, err = f.reconcileAt(10*time.Minute, func() { f.expectRequest(normal, nil, "1.37", nil) })
		g.Expect(err).NotTo(HaveOccurred())
		upToDate, _ = f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 10*time.Minute, 1))
	})

	t.Run("a 403 on the upgrade path read after a raise replaces the stale UpToDate", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(nil,
			ibmErrorWithIncident(kubernetesservice.OpListControlPlaneUpgrades, http.StatusForbidden, "", "incident-a")))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason)
		g.Expect(upToDate.Message).To(Equal("CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM " +
			"answered HTTP 403, so the control plane update to 1.37 waits (CAPIBM requests only a version that path lists): the " +
			"credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service role " +
			"of Kubernetes Service on the cluster's resource group; CAPIBM asks again at the next poll of the control plane"))
		g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(BeZero(), "no UpdateControlPlaneVersion")
	})

	t.Run("a 404 on ListWorkers is IBMAPIError with IBM's code only", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades(),
			listWorkersFails(f, http.StatusNotFound, "G0004", "incident-a"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason)
		g.Expect(upToDate.Message).To(Equal("IBM Cloud Kubernetes Service refused listing the workers of IBM cluster " +
			"iksclusterid00000001 with HTTP 404 (IBM code G0004), so the control plane update to 1.37 waits; CAPIBM tries again at the " +
			"next poll of the control plane, and the controller log has IBM's description"))
	})

	t.Run("a 400 on the upgrade path read is IBMAPIError", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(nil,
			ibmErrorWithIncident(kubernetesservice.OpListControlPlaneUpgrades, http.StatusBadRequest, "E0001", "incident-a")))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		upToDate := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason)
		g.Expect(upToDate.Message).To(HavePrefix("CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: " +
			"IBM answered HTTP 400 (IBM code E0001), so the control plane update to 1.37 waits"))
	})

	t.Run("a failed update is reported whatever the upgrade path read answers", func(t *testing.T) {
		g := NewWithT(t)
		// A request IBM took is on record and the control plane is back on the old minor: a failed update. Row 11
		// decides before the upgrade path is needed, so a 403 to the read (made for status only) changes nothing, and
		// nothing is sent.
		recorded := controlPlaneRecorded("1.37", -10*time.Minute, 1)
		recorded.AcceptedTime = recorded.LastRequestTime
		f := newControlPlaneFixture(t, "1.37", func(objs *cpObjects) {
			objs.cp.Status.VersionUpdateRequest = recorded
		})
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgradesAnswer(nil,
			ibmErrorWithIncident(kubernetesservice.OpListControlPlaneUpgrades, http.StatusForbidden, "E3c1a", "incident-a")))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason))

		// The next poll after the VersionsCache's hold of the failed read reads the path again. No ListWorkers and no
		// UpdateControlPlaneVersion: a failed update is never requested again (gomock fails the test on a call).
		result, err := f.reconcileAt(managedscope.VersionsFailureHold, func() {
			gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades())
		})

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		upToDate, _ = f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason))
		g.Expect(upToDate.Message).To(HavePrefix("IBM took the control plane update to 1.37 of IBM cluster " + cpIKSClusterID +
			" at 2026-11-16T02:55:30Z, but the control plane still runs 1.36.5_1537 and IBM shows no update in progress"))
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", -10*time.Minute, 1))
	})

	t.Run("a 401 on ListWorkers keeps the condition and rebuilds only this identity's authenticator", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades(),
			listWorkersFails(f, http.StatusUnauthorized, "", "incident-a"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		g.Expect(f.builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
		f.expectStaleUpToDate(g)
	})

	t.Run("a 5xx on the upgrade path read is reported and returned for the backoff", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.expectUpgradesAnswer(nil, ibmError(kubernetesservice.OpListControlPlaneUpgrades, http.StatusInternalServerError, "")))

		_, err := f.reconcile()

		g.Expect(err).To(MatchError(ContainSubstring("reading IBM's upgrade path for IBM cluster iksclusterid00000001")))
		upToDate := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason)
		g.Expect(upToDate.Message).To(Equal("CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM " +
			"answered HTTP 500, so the control plane update to 1.37 waits (CAPIBM requests only a version that path lists); CAPIBM " +
			"asks again with backoff, and the controller log has IBM's answer"))
		g.Expect(f.controlPlane().Status.VersionUpdateRequest).To(BeZero(), "no UpdateControlPlaneVersion without IBM's upgrade path")
	})

	t.Run("a 429 on the upgrade path read is reported and waits for Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.expectUpgradesAnswer(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades,
				StatusCode: http.StatusTooManyRequests, RetryAfter: 3 * time.Minute}))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 3*time.Minute))
		upToDate := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason)
		g.Expect(upToDate.Message).To(ContainSubstring("IBM answered HTTP 429, so the control plane update to 1.37 waits"))
		g.Expect(upToDate.Message).To(ContainSubstring("CAPIBM asks again once IBM's Retry-After has passed"))
	})

	t.Run("a 429 on the upgrade path read is asked again at the requeue its Retry-After set", func(t *testing.T) {
		g := NewWithT(t)
		f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
		gomock.InOrder(f.expectObserve(cpCluster("normal")),
			f.expectUpgradesAnswer(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades,
				StatusCode: http.StatusTooManyRequests}))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, kubernetesservice.MinRateLimitBackoff)
		upToDate, _ := f.controlPlaneConditions()
		g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason))

		// The VersionsCache holds the 429 only until the Retry-After the requeue waits for, so the requeue reads the
		// upgrade path again and requests the raise; a longer hold would answer this requeue, and every one after it until
		// the hold ends, with the same 429 and nothing but a GetCluster. The time is rounded up to a whole second,
		// which status.versionUpdateRequest keeps.
		at := result.RequeueAfter.Truncate(time.Second) + time.Second
		_, err = f.reconcileAt(at, func() {
			f.expectUpgrades()
			f.expectRequest(cpCluster("normal"), nil, "1.37", nil)
		})
		g.Expect(err).NotTo(HaveOccurred())
		expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", at, 1))
	})
}

// TestControlPlaneVersionUnparsable runs a masterKubeVersion CAPIBM cannot parse through Reconcile:
// VersionUpToDate turns Unknown with the reason UnparsableVersion, no call is made beyond GetCluster,
// RollingOut is not written, and the next poll writes no status while IBM keeps the value. Once IBM reports a version
// that parses again, the next poll makes the normal decision: the Unknown holds nothing back, and the raised spec is
// requested.
func TestControlPlaneVersionUnparsable(t *testing.T) {
	g := NewWithT(t)
	f := newControlPlaneFixture(t, "1.37", withStaleUpToDate)
	odd := cpCluster("normal")
	odd.ControlPlaneKubeVersion = "1.37.1_1517(pending)"
	f.expectObserve(odd)

	result, err := f.reconcile()

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(BeNumerically(">", 0))
	g.Expect(result.RequeueAfter).To(BeNumerically("<=", 5*time.Minute*11/10))
	cp := f.controlPlane()
	upToDate := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		metav1.ConditionUnknown, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason)
	g.Expect(upToDate.Message).To(Equal(`IBM reports control plane version "1.37.1_1517(pending)" for IBM cluster iksclusterid00000001, ` +
		"which CAPIBM cannot parse, so it cannot tell whether the control plane runs spec.version 1.37; CAPIBM requests " +
		"no control plane update until IBM reports a version it can parse"))
	g.Expect(conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)).To(BeNil(), "RollingOut is not written")
	g.Expect(cp.Status.VersionUpdateRequest).To(BeZero())
	settled := len(f.patches())

	_, err = f.reconcileAt(5*time.Minute, func() { f.expectObserve(odd) })
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.patches()).To(HaveLen(settled), "the same value writes no status")

	// IBM reports 1.36.5_1537 again, one minor below the spec: the next poll lists the versions and the workers and
	// requests the update (expectUpdateControlPlaneVersion checks that the request is on record first).
	result, err = f.reconcileAt(10*time.Minute, func() {
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectUpgrades(), f.expectWorkers(controlPlaneTestWorkers("1.36.5_1540")),
			f.expectUpdateControlPlaneVersion("1.37", nil))
	})
	g.Expect(err).NotTo(HaveOccurred())
	expectRequeueWithin(g, result, 5*time.Minute)
	upToDate, rolling := f.controlPlaneConditions()
	g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(upToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason))
	g.Expect(rolling.Status).To(Equal(metav1.ConditionTrue))
	expectVersionUpdate(g, f.controlPlane().Status.VersionUpdateRequest, controlPlaneRecorded("1.37", 10*time.Minute, 1))
}

// TestResultWithControlPlaneVersion checks the composition of the control plane's requeue: the flow's outcome, the
// control plane version step's outcome, its recheck time and the kubeconfig deadline, where an error wins and IBM's
// Retry-After is a lower bound that no deadline shortens.
func TestResultWithControlPlaneVersion(t *testing.T) {
	transient := managedscope.Transient(errors.New("boom"))
	upgradePending := managedscope.NotDone(managedscope.IntervalVersionUpdate, "UpgradePending")
	testCases := []struct {
		name         string
		flow         managedscope.Outcome
		controlPlane managedscope.Outcome
		recheck      time.Duration
		// kubeconfig is the kubeconfig deadline (ControlPlaneScope.KubeconfigRequeueAfter); 0 when Decide did not run.
		kubeconfig time.Duration
		wantErr    bool
		// wantMin and wantMax bound the requeue.
		wantMin, wantMax time.Duration
	}{
		{name: "the recheck time brings a terminal recheck forward", flow: managedscope.Done(),
			controlPlane: managedscope.Terminal("PermissionDenied", "m"), recheck: 90 * time.Second, wantMin: 90 * time.Second, wantMax: 99 * time.Second},
		{name: "a later recheck time changes nothing", flow: managedscope.Done(),
			controlPlane: upgradePending, recheck: 5 * time.Minute,
			wantMin: 100 * time.Second, wantMax: 140 * time.Second},
		{name: "the recheck time never shortens a rate limit", flow: managedscope.Done(),
			controlPlane: managedscope.RateLimited(10 * time.Minute), recheck: time.Minute, wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "a step that did not run changes nothing", flow: managedscope.Done(),
			wantMin: 4 * time.Minute, wantMax: 6 * time.Minute},
		{name: "a Done step never shortens a terminal recheck", flow: managedscope.Terminal("PermissionDenied", "m"), controlPlane: managedscope.Done(),
			wantMin: 13 * time.Minute, wantMax: 17 * time.Minute},
		{name: "the control plane update poll is earlier than the steady poll", flow: managedscope.Done(),
			controlPlane: upgradePending, wantMin: 100 * time.Second, wantMax: 140 * time.Second},
		{name: "the flow's earlier poll stays", flow: managedscope.NotDone(managedscope.IntervalClusterProvisioning, "ControlPlaneNotReady"),
			controlPlane: upgradePending, wantMin: 50 * time.Second, wantMax: 70 * time.Second},
		{name: "a terminal step is rechecked no later than the steady poll", flow: managedscope.Done(),
			controlPlane: managedscope.Terminal("VersionNotAvailable", "m"), wantMin: 4 * time.Minute, wantMax: 6 * time.Minute},
		{name: "the flow's rate limit is never shortened", flow: managedscope.RateLimited(10 * time.Minute),
			controlPlane: upgradePending, wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the step's rate limit replaces the flow's poll", flow: managedscope.Done(),
			controlPlane: managedscope.RateLimited(10 * time.Minute), wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the flow's error wins", flow: transient, controlPlane: upgradePending, wantErr: true},
		{name: "the step's error wins", flow: managedscope.Done(), controlPlane: transient, wantErr: true},

		// The kubeconfig deadline of the same reconcile.
		{name: "the kubeconfig deadline never shortens the step's rate limit", flow: managedscope.Done(),
			controlPlane: managedscope.RateLimited(10 * time.Minute), kubeconfig: time.Minute, wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the kubeconfig deadline and the recheck time never shorten the step's rate limit", flow: managedscope.Done(),
			controlPlane: managedscope.RateLimited(10 * time.Minute), recheck: time.Minute, kubeconfig: time.Minute,
			wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the kubeconfig deadline never shortens the flow's rate limit", flow: managedscope.RateLimited(10 * time.Minute),
			kubeconfig: time.Minute, wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the kubeconfig deadline never shortens the flow's rate limit whatever the step reports",
			flow: managedscope.RateLimited(10 * time.Minute), controlPlane: upgradePending, kubeconfig: time.Minute,
			wantMin: 10 * time.Minute, wantMax: 11 * time.Minute},
		{name: "the kubeconfig deadline brings the steady poll forward when the step did not run", flow: managedscope.Done(),
			kubeconfig: time.Minute, wantMin: time.Minute, wantMax: time.Minute * 11 / 10},
		{name: "the kubeconfig deadline brings the steady poll forward after a Done step", flow: managedscope.Done(),
			controlPlane: managedscope.Done(), kubeconfig: time.Minute, wantMin: time.Minute, wantMax: time.Minute * 11 / 10},
		{name: "the kubeconfig deadline brings the control plane update poll forward", flow: managedscope.Done(),
			controlPlane: upgradePending, kubeconfig: time.Minute, wantMin: time.Minute, wantMax: time.Minute * 11 / 10},
		{name: "a later kubeconfig deadline changes nothing", flow: managedscope.Done(),
			controlPlane: upgradePending, kubeconfig: 12 * time.Hour, wantMin: 100 * time.Second, wantMax: 140 * time.Second},
		{name: "the kubeconfig deadline wins over a later recheck time", flow: managedscope.Done(),
			controlPlane: managedscope.Terminal("PermissionDenied", "m"), recheck: 90 * time.Second, kubeconfig: time.Minute,
			wantMin: time.Minute, wantMax: time.Minute * 11 / 10},
		{name: "the recheck time wins over a later kubeconfig deadline", flow: managedscope.Done(),
			controlPlane: managedscope.Terminal("PermissionDenied", "m"), recheck: time.Minute, kubeconfig: 90 * time.Second,
			wantMin: time.Minute, wantMax: time.Minute * 11 / 10},
		{name: "the step's error ignores the kubeconfig deadline", flow: managedscope.Done(), controlPlane: transient,
			kubeconfig: time.Minute, wantErr: true},
		{name: "the flow's error ignores the kubeconfig deadline", flow: transient, kubeconfig: time.Minute, wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			result, err := resultWithControlPlaneVersion(ctx, tc.flow, tc.controlPlane, tc.recheck, tc.kubeconfig)
			if tc.wantErr {
				g.Expect(err).To(MatchError("boom"))
				g.Expect(result.RequeueAfter).To(BeZero(), "controller-runtime ignores RequeueAfter next to an error")
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.RequeueAfter).To(BeNumerically(">=", tc.wantMin))
			g.Expect(result.RequeueAfter).To(BeNumerically("<=", tc.wantMax))
		})
	}
}

// startVersionTestManager starts the control plane controller for namespace behind a manager whose cache sees only that
// namespace, so that the objects of other tests never reach it, with its real watches and a real clock; kube answers
// its IBM calls and prober its kubeconfig probes. The manager stops when the test ends, before the cleanups
// registered earlier run.
func startVersionTestManager(t *testing.T, namespace string, kube kubernetesservice.KubernetesService, prober *kubeconfigProber) {
	t.Helper()
	mgr := newNamespacedTestManager(t, namespace)
	r := newEnvtestControlPlaneReconciler(t)
	r.Client, r.APIReader = mgr.GetClient(), mgr.GetAPIReader()
	r.Resolver, r.ClientBuilder, r.Prober = &recordingResolver{}, &stubClientBuilder{kubernetes: kube}, prober
	r.Clock = clock.RealClock{}
	NewWithT(t).Expect(r.SetupWithManager(ctx, mgr)).To(Succeed())
	startTestManager(t, mgr)
}

// createEnvtestVersionTestControlPlane creates, in namespace, a bound and initialized IKS control plane on IBM version
// 1.36.5_1537 whose spec asks for 1.37, with its Cluster, IBMCloudManagedCluster and a user-provided kubeconfig Secret,
// and pauses the Cluster when the test ends, so that a later test whose manager watches every namespace leaves it
// alone. It returns the control plane's key.
func createEnvtestVersionTestControlPlane(t *testing.T, namespace string) client.ObjectKey {
	t.Helper()
	g := NewWithT(t)
	cluster := createTestCluster(t, namespace, cpTestName, managedControlPlaneRef(cpTestName))
	cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
	g.Expect(testEnv.Status().Update(ctx, cluster)).To(Succeed())
	createTestInfra(t, namespace, cpTestName, cluster)
	cp := createEnvtestControlPlane(t, namespace, cpTestName, cluster)
	key := client.ObjectKeyFromObject(cp)
	cp.Finalizers = []string{controlplanev1.IBMCloudManagedControlPlaneFinalizer}
	cp.Spec.ControlPlaneEndpoint = cpTestEndpoint
	g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
	cp.Status.ClusterID, cp.Status.ControlPlaneVersion.Current = cpIKSClusterID, "1.36.5_1537"
	// The minors IBM's upgrade path lists for the control plane, as the controller reports them
	// (controlPlaneTestUpgrades).
	cp.Status.ControlPlaneVersion.Available = []string{"1.37"}
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())
	// The webhook allows a minor that status.controlPlaneVersion.available lists, so the spec is raised after status
	// records 1.36 and the path.
	cp.Spec.Version = "1.37"
	g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
	creds := newKubeconfigCredentials(t, time.Hour)
	g.Expect(testEnv.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: cpTestName + "-kubeconfig",
			Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"value": buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, creds)},
	})).To(Succeed())
	pauseAtCleanup(t, cluster, key)
	return key
}

// TestControlPlaneEnvtestVersionUpdateSettles runs a control plane update request behind a manager, with the real
// watches and a real clock, against the envtest API server with the CRD validation of every status write: the request's
// own status patches re-trigger the controller, which must neither send UpdateControlPlaneVersion again within
// VersionUpdatePendingGrace nor keep writing status, also when IBM refuses with a new incident ID on every answer, and
// when it refuses the worker listing the request needs first that way.
func TestControlPlaneEnvtestVersionUpdateSettles(t *testing.T) {
	answerWorkers := func(int64) ([]kubernetesservice.Worker, error) { return controlPlaneTestWorkers("1.36.5_1540"), nil }
	for _, tc := range []struct {
		name string
		// answer is IBM's answer to the n-th UpdateControlPlaneVersion.
		answer func(n int64) error
		// workers is IBM's answer to the n-th ListWorkers.
		workers    func(n int64) ([]kubernetesservice.Worker, error)
		wantReason string
		// wantUpdates is the number of UpdateControlPlaneVersion calls; wantRecorded the
		// status.versionUpdateRequest.version they leave.
		wantUpdates  int64
		wantRecorded string
	}{
		{name: "accepted_request", answer: func(int64) error { return nil }, workers: answerWorkers,
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			wantUpdates: 1, wantRecorded: "1.37"},
		{name: "UpdateControlPlaneVersion_403_with_a_new_incident_ID_on_every_answer", answer: func(n int64) error {
			return ibmErrorWithIncident(kubernetesservice.OpUpdateControlPlaneVersion, http.StatusForbidden, "E3c1a", fmt.Sprintf("incident-%d", n))
		}, workers: answerWorkers, wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason,
			wantUpdates: 1, wantRecorded: "1.37"},
		{name: "ListWorkers_403_with_a_new_incident_ID_on_every_answer", answer: func(int64) error { return nil },
			workers: func(n int64) ([]kubernetesservice.Worker, error) {
				return nil, ibmErrorWithIncident(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3e8a", fmt.Sprintf("incident-%d", n))
			}, wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason},
	} {
		t.Run(tc.name+"_manager_settles", func(t *testing.T) {
			t.Parallel()
			g := NewWithT(t)
			namespace := newTestNamespace(t, "cp-control-plane")
			key := createEnvtestVersionTestControlPlane(t, namespace)

			var gets, updates, listings atomic.Int64
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).DoAndReturn(
				func(context.Context, string, string) (*kubernetesservice.Cluster, error) {
					gets.Add(1)
					return cpCluster("normal"), nil
				}).AnyTimes()
			kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(controlPlaneTestUpgrades(), nil).AnyTimes()
			kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).DoAndReturn(
				func(context.Context, string, string) ([]kubernetesservice.Worker, error) {
					return tc.workers(listings.Add(1))
				}).AnyTimes()
			kube.EXPECT().UpdateControlPlaneVersion(gomock.Any(), cpIKSClusterID, testResourceGroupID, "1.37").DoAndReturn(
				func(context.Context, string, string, string) error {
					return tc.answer(updates.Add(1))
				}).AnyTimes()
			prober := &kubeconfigProber{t: t}
			prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
			startVersionTestManager(t, namespace, kube, prober)

			g.Eventually(func(g Gomega) {
				persisted := getEnvtestControlPlane(t, key)
				condition := conditions.Get(persisted, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
				g.Expect(condition).NotTo(BeNil())
				g.Expect(condition.Reason).To(Equal(tc.wantReason), condition.Message)
				g.Expect(persisted.Status.VersionUpdateRequest.Version).To(Equal(tc.wantRecorded))
			}, 30*time.Second, 100*time.Millisecond).Should(Succeed())

			// The start-up events of the Cluster and the control plane may add a reconcile or two; a hot loop makes
			// hundreds of GetCluster calls a second. The count must settle low and then stay put, with one request.
			settled := int64(-1)
			g.Eventually(func() bool {
				n := gets.Load()
				stable := n == settled
				settled = n
				return stable
			}, 10*time.Second, 500*time.Millisecond).Should(BeTrue(), "GetCluster calls keep growing")
			g.Expect(settled).To(BeNumerically("<=", 6), "GetCluster calls before the status settled")
			g.Consistently(gets.Load, noHotLoopWindow, 100*time.Millisecond).Should(Equal(settled))
			g.Expect(updates.Load()).To(Equal(tc.wantUpdates), "UpdateControlPlaneVersion calls")
			message := conditions.GetMessage(getEnvtestControlPlane(t, key), controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
			g.Expect(message).NotTo(ContainSubstring("incident"))
		})
	}
}
