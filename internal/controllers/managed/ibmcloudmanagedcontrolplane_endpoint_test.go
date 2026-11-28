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
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"

	. "github.com/onsi/gomega"
)

// The endpoint tests run a control plane URL change through Reconcile: IBM never gives a control plane URL to another
// cluster but can change a cluster's own, for example from a NodePort to port 443 when an OpenShift control plane goes
// from 4.21 to 4.22 in some regions (confirmed by the IKS API team, 2026-11-23). The URLs are those of the ca-mon
// captures (observed on IBM Cloud 2026-11-26, ROKS 4.21 -> 4.22): roks-ca-mon-getCluster-4.21-normal.json before and
// roks-ca-mon-getCluster-4.22-switched.json right after the move, in which the public URL kept its host and changed
// its port from 30089 to 443. The bound cluster is the fixture's own (cpIKSClusterID); only its control plane fields
// come from the captures. Observed on the same run: the new URL answered about 3 minutes (public) and 7 minutes
// (private) after IBM reported it, and the old public URL stopped answering at the moment the new one started to.

const (
	// epHost is the public control plane host of the captures, the same before and after the move.
	epHost = "roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com"
	// epBeforeServer is the captured control plane URL before the move (NodePort 30089).
	epBeforeServer = "https://" + epHost + ":30089"
	// epAfterServer is the captured control plane URL after the move, with the explicit :443 IBM wrote.
	epAfterServer = "https://" + epHost + ":443"
	// epBeforePrivate and epAfterPrivate are the captured private service endpoint URLs before and after the move: IBM
	// changed their host and their port.
	epBeforePrivate = "https://roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089"
	epAfterPrivate  = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"
)

var (
	// epBeforeEndpoint and epAfterEndpoint are the control plane endpoints of epBeforeServer and epAfterServer.
	epBeforeEndpoint = controlplanev1.APIEndpoint{Host: epHost, Port: 30089}
	epAfterEndpoint  = controlplanev1.APIEndpoint{Host: epHost, Port: 443}
)

// epCapture returns the bound ROKS cluster with the control plane fields (state, lifecycle, versions, control plane
// URL) of the ca-mon capture name. t is the test.
func epCapture(t *testing.T, name string) *kubernetesservice.Cluster {
	t.Helper()
	captured := liveCluster(t, name)
	c := roksCluster()
	c.State, c.ControlPlaneState, c.ControlPlaneHealth, c.ControlPlaneStatus = captured.State, captured.ControlPlaneState, captured.ControlPlaneHealth, captured.ControlPlaneStatus
	c.ControlPlaneKubeVersion, c.TargetVersion, c.ControlPlaneURL = captured.ControlPlaneKubeVersion, captured.TargetVersion, captured.ControlPlaneURL
	return c
}

// epCapturesMatch fails the test when the addresses above no longer match the captures. t is the test.
func epCapturesMatch(t *testing.T) {
	t.Helper()
	g := NewWithT(t)
	g.Expect(liveCluster(t, "roks-ca-mon-getCluster-4.21-normal.json").ControlPlaneURL).To(Equal(epBeforeServer))
	g.Expect(liveCluster(t, "roks-ca-mon-getCluster-4.22-switched.json").ControlPlaneURL).To(Equal(epAfterServer))
}

// epROKSCluster returns the bound ROKS cluster with masterURL url. url is the control plane URL.
func epROKSCluster(url string) *kubernetesservice.Cluster {
	c := roksCluster()
	c.ControlPlaneURL = url
	return c
}

// epFixture returns a bound, steady ROKS control plane on the control plane URL before the move: its endpoint, the
// Cluster's endpoint (Cluster API copied it once) and a CAPIBM-owned kubeconfig Secret with system-roots trust all name
// that address. setup changes the objects further; t is the test. It returns the fixture, the prober and the
// credentials the Secret holds.
func epFixture(t *testing.T, setup func(objs *cpObjects)) (*cpFixture, *kubeconfigProber, kubeconfigCredentials) {
	t.Helper()
	return epFixtureAt(t, epBeforeServer, nil, setup)
}

// epFixtureAt is epFixture on server, with extra annotations on the Secret.
//
// Parameters:
//   - t is the test.
//   - server is the control plane URL the endpoint, the Cluster and the Secret name.
//   - annotations are added to the Secret's.
//   - setup changes the objects further.
func epFixtureAt(t *testing.T, server string, annotations map[string]string, setup func(objs *cpObjects)) (*cpFixture,
	*kubeconfigProber, kubeconfigCredentials) {
	t.Helper()
	epCapturesMatch(t)
	endpoint, err := managedscope.EndpointFromServerURL(server)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	creds := newKubeconfigCredentials(t, time.Hour)
	value := buildTestKubeconfig(t, server, managedkubeconfig.SystemRoots, creds)
	f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
		withOpenShift(objs)
		objs.cp.Spec.ControlPlaneEndpoint = endpoint
		objs.cluster.Spec.ControlPlaneEndpoint = clusterv1.APIEndpoint{Host: endpoint.Host, Port: endpoint.Port}
		objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), annotations))
		if setup != nil {
			setup(objs)
		}
	})
	return f, prober, creds
}

// endpointChangedEvents returns the ControlPlaneEndpointChanged events among events.
func endpointChangedEvents(events []string) []string {
	var found []string
	for _, event := range events {
		if strings.Contains(event, managedscope.EventReasonControlPlaneEndpointChanged) {
			found = append(found, event)
		}
	}
	return found
}

// epAnswerByServer returns a prober answer that passes the kubeconfigs whose server is in passing and fails the others
// as unreachable, the way a DNS change moves a name from one IBM front end to another.
func epAnswerByServer(passing ...string) func(probedKubeconfig) (workloadprobe.Result, error) {
	return func(p probedKubeconfig) (workloadprobe.Result, error) {
		for _, server := range passing {
			if p.server == server {
				return passingResult(), nil
			}
		}
		return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
	}
}

// passingResult is a passing probe of the 4.22 API server the captures reached after the move.
func passingResult() workloadprobe.Result {
	return passing("v1.35.8")
}

// epKeptNote is the end of the KubeconfigReady message of a failed refresh that kept the Secret.
const epKeptNote = "; CAPIBM keeps Secret dev-kubeconfig as it is and tries the refresh again after a backoff"

func TestControlPlaneEndpointChange(t *testing.T) {
	t.Run("NodePort_to_443_moves_the_endpoint_and_the_Secret_and_explains_the_Cluster", func(t *testing.T) {
		g := NewWithT(t)
		f, prober, creds := epFixture(t, nil)
		prober.setAnswer(alwaysPassing("v1.35.8"))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			// System roots pass for the new address, so no CA is fetched (ROKS, CATrustFor).
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint), "the endpoint follows IBM's control plane URL")
		written := f.kubeconfigSecret()
		g.Expect(written.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, epAfterServer))
		g.Expect(written.Annotations).NotTo(HaveKey(managedscope.KubeconfigServerChangeSeenAtAnnotation), "no move is pending")
		g.Expect(mustInspect(t, written.Data["value"]).Server).To(Equal(epAfterServer), "written only after it passed the probe")
		g.Expect(prober.calls()).To(HaveLen(2), "the stored kubeconfig, then the new one")
		g.Expect(prober.calls()[1].server).To(Equal(epAfterServer))
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(Equal(managedscope.ClusterEndpointNote(cpTestName,
			clusterv1.APIEndpoint{Host: epHost, Port: 30089}, epAfterServer)))
		g.Expect(condition.Message).To(HavePrefix("EndpointChanged: IBM serves the API server at " + epAfterServer))
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		g.Expect(endpointChangedEvents(f.events())).To(ConsistOf(
			"Normal ControlPlaneEndpointChanged IBM moved the API server of cluster " + cpIKSClusterID + " from " +
				epHost + ":30089 to " + epHost + ":443; CAPIBM updated spec.controlPlaneEndpoint, and the kubeconfig Secret " +
				"follows once a kubeconfig for the new address passes the probe; Cluster dev keeps spec.controlPlaneEndpoint " +
				epHost + ":30089, because Cluster API copies the endpoint only once (KubeconfigReady explains)"))

		// IBM now spells the same address without the port: neither the endpoint nor the Secret changes, no credential
		// is fetched (gomock fails the test on GetAdminKubeconfig), and no event is emitted.
		before := f.kubeconfigSecret()
		f.clock.SetTime(cpTestStart.Add(5 * time.Minute))
		f.expectObserve(epROKSCluster("https://" + epHost))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint))
		g.Expect(f.kubeconfigSecret()).To(Equal(before))
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty())
	})

	t.Run("private_URL_moving_host_and_port_is_a_move", func(t *testing.T) {
		// The private service endpoint URL IBM reported in the same answers changed host and port; a cluster whose
		// masterURL is its private service endpoint URL (as on a private-only cluster) moves the same way.
		g := NewWithT(t)
		f, prober, creds := epFixtureAt(t, epBeforePrivate, nil, nil)
		prober.setAnswer(alwaysPassing("v1.35.8"))
		gomock.InOrder(f.expectObserve(epROKSCluster(epAfterPrivate)),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(controlplanev1.APIEndpoint{
			Host: "roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com", Port: 443}))
		g.Expect(f.kubeconfigSecret().Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, epAfterPrivate))
		g.Expect(endpointChangedEvents(f.events())).To(ConsistOf(ContainSubstring(
			"from roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089 to " +
				"roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443")))
	})

	t.Run("the_URL_moves_only_when_the_update_ends", func(t *testing.T) {
		// The captured answers of the update: while it runs the control plane is not ready and masterURL is unchanged,
		// so nothing follows and nothing is fetched; the answer that ends it carries the new URL.
		g := NewWithT(t)
		f, prober, creds := epFixture(t, func(objs *cpObjects) { objs.cp.Spec.Version = "4.22" })
		prober.setAnswer(alwaysPassing("v1.35.8"))
		before := f.kubeconfigSecret()
		for i, name := range []string{"roks-ca-mon-getCluster-update-requested.json", "roks-ca-mon-getCluster-updating.json"} {
			f.clock.SetTime(cpTestStart.Add(time.Duration(i) * 2 * time.Minute))
			f.expectObserve(epCapture(t, name)) // no GetAdminKubeconfig: gomock fails the test on one
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epBeforeEndpoint), name)
			g.Expect(f.kubeconfigSecret().Data).To(Equal(before.Data), name)
		}
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty())

		f.clock.SetTime(cpTestStart.Add(38 * time.Minute))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint))
		g.Expect(f.kubeconfigSecret().Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, epAfterServer))
		g.Expect(endpointChangedEvents(f.events())).To(HaveLen(1))
	})

	// The control plane update in service (IsControlPlaneUpdatingInService): IBM kept the control plane serving during
	// the 38-minute update of the captures (the old URL answered every probe until IBM reported the control plane Ready
	// again).
	initialized := func(objs *cpObjects) {
		objs.cp.Spec.Version = "4.22"
		objs.cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	}
	updateCaptures := []struct{ fixture, state, phase string }{
		{"roks-ca-mon-getCluster-update-requested.json", "deployed", "requested"},
		{"roks-ca-mon-getCluster-updating.json", "updating", "in progress"},
	}
	// The note names masterState and the phase in CAPIBM's words, never IBM's free-text masterStatus.
	updateNote := func(state, phase string) string {
		return "IBM is updating the control plane of cluster " + cpIKSClusterID + " (masterState " + state + ", update " + phase +
			"); IBM keeps the control plane serving during an update, so the probe of its API server decides Available"
	}

	t.Run("an_initialized_control_plane_stays_available_while_IBM_updates_the_control_plane", func(t *testing.T) {
		// The stored Secret is probed and decides Available, which names IBM's masterState and the phase; nothing is
		// fetched and the endpoint stays while the probe passes.
		g := NewWithT(t)
		f, prober, _ := epFixture(t, initialized)
		prober.setAnswer(alwaysPassing("v1.35.8"))
		before := f.kubeconfigSecret()
		for i, tc := range updateCaptures {
			f.clock.SetTime(cpTestStart.Add(time.Duration(i) * 2 * time.Minute))
			f.expectObserve(epCapture(t, tc.fixture)) // no GetAdminKubeconfig: gomock fails the test on one
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			cp := f.controlPlane()
			available := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
				controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
			g.Expect(available.Message).To(Equal(updateNote(tc.state, tc.phase)), tc.fixture)
			expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
				controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
			g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(epBeforeEndpoint), tc.fixture)
			g.Expect(f.kubeconfigSecret().Data).To(Equal(before.Data), tc.fixture)
			g.Expect(prober.calls()).To(HaveLen(i+1), "the stored Secret is probed during the update")
		}
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty())
	})

	t.Run("a_probe_that_fails_while_IBM_updates_the_control_plane_makes_the_control_plane_unavailable", func(t *testing.T) {
		// The probe is the ground truth: a control plane IBM updates that does not answer is unavailable, with the
		// update named.
		g := NewWithT(t)
		f, prober, _ := epFixture(t, initialized)
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
		})
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-updating.json"))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		available := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneAvailableWorkloadAPIUnreachableReason)
		g.Expect(available.Message).To(HavePrefix("The last probe of the API server of IBM cluster " + cpIKSClusterID + " did not pass: "))
		g.Expect(available.Message).To(HaveSuffix("; " + updateNote("updating", "in progress")))
	})

	t.Run("a_rejected_credential_while_IBM_updates_the_control_plane_is_fetched_again", func(t *testing.T) {
		// No refresh starts during the update while the stored Secret passes; one that fails (here with 401) is refreshed.
		g := NewWithT(t)
		f, prober, creds := epFixture(t, initialized)
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnauthorized, "SelfSubjectReview")
		})
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-updating.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneAvailableWorkloadAPIUnreachableReason)
	})

	t.Run("a_refresh_that_falls_due_while_IBM_updates_the_control_plane_waits_while_the_probe_passes", func(t *testing.T) {
		// Decide asks for a refresh (the stored certificate is past 85% of its two-year lifetime, cpTestAgingAge), but IBM
		// is mid-update and the stored Secret passes: nothing is fetched, the Secret stays, and the step.s own
		// interval (the control plane update poll, once the version step runs) brings the next look instead of Decide.s
		// one-minute MinRequeue.
		g := NewWithT(t)
		aged := newKubeconfigCredentials(t, cpTestAgingAge)
		f, prober, _ := epFixture(t, func(objs *cpObjects) {
			initialized(objs)
			for i, obj := range objs.extra {
				if secret, ok := obj.(*corev1.Secret); ok && secret.Name == "dev-kubeconfig" {
					objs.extra[i] = ownedKubeconfigSecret(t, buildTestKubeconfig(t, epBeforeServer, managedkubeconfig.SystemRoots, aged),
						cpTestStart.Add(-time.Hour), nil)
				}
			}
		})
		prober.setAnswer(alwaysPassing("v1.35.8"))
		before := f.kubeconfigSecret()
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-updating.json")) // no GetAdminKubeconfig: gomock fails the test on one
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.kubeconfigSecret().Data).To(Equal(before.Data))
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		g.Expect(result.RequeueAfter).To(BeNumerically(">", time.Minute), "not the one-minute MinRequeue of a due refresh")
	})

	t.Run("a_new_control_plane_URL_during_the_update_moves_the_endpoint_only_once_the_probe_fails", func(t *testing.T) {
		// IBM changes the control plane URL, if at all, in the answer that ends the update; should it report another
		// one while the update runs, the endpoint and the Secret stay as long as the stored kubeconfig passes, and the
		// endpoint follows IBM's URL in the reconcile whose probe fails.
		g := NewWithT(t)
		f, prober, creds := epFixture(t, initialized)
		prober.setAnswer(alwaysPassing("v1.35.8"))
		before := f.kubeconfigSecret()
		moved := func() *kubernetesservice.Cluster {
			c := epCapture(t, "roks-ca-mon-getCluster-updating.json")
			c.ControlPlaneURL = epAfterServer
			return c
		}
		f.expectObserve(moved()) // no GetAdminKubeconfig: gomock fails the test on one
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epBeforeEndpoint))
		g.Expect(f.kubeconfigSecret().Data).To(Equal(before.Data))
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty())

		f.clock.SetTime(cpTestStart.Add(2 * time.Minute))
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
		})
		f.expectObserve(moved())
		f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil).AnyTimes()
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint), "the endpoint follows IBM's URL once the probe fails")
		g.Expect(endpointChangedEvents(f.events())).To(HaveLen(1))
	})

	t.Run("a_control_plane_that_never_became_available_waits_for_IBM_Ready_during_an_update", func(t *testing.T) {
		// Unchanged for a cluster CAPIBM never initialized: ControlPlaneNotReady, and no probe (the prober has no
		// answer and fails the test if it is asked).
		g := NewWithT(t)
		f, _, _ := epFixture(t, func(objs *cpObjects) { objs.cp.Spec.Version = "4.22" })
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-updating.json"))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneAvailableControlPlaneNotReadyReason)
	})

	t.Run("the_switch_as_observed_retries_every_30_seconds_until_the_new_URL_answers", func(t *testing.T) {
		// Observed on IBM Cloud: right after IBM reported the new URL only the old one answered; when IBM moved the
		// host's DNS, the old one stopped answering and the new one started to, with no overlap.
		g := NewWithT(t)
		f, prober, creds := epFixture(t, nil)
		prober.setAnswer(epAnswerByServer(epBeforeServer))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))
		before := f.kubeconfigSecret()

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint), "the endpoint names where IBM serves the API server")
		kept := f.kubeconfigSecret()
		g.Expect(kept.Data).To(Equal(before.Data), "verify before write: the working Secret stays")
		g.Expect(kept.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, epBeforeServer))
		g.Expect(kept.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerChangeSeenAtAnnotation, "2026-11-16T03:05:30Z"),
			"the move is recorded by the first attempt that saw it")
		g.Expect(kept.Annotations).To(HaveKey(managedscope.KubeconfigRefreshCheckedAtAnnotation), "the attempt is recorded")
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(Equal(managedscope.MovedControlPlaneNote(cpIKSClusterID, epBeforeServer, epAfterServer,
			"dev-kubeconfig")+"; "+managedscope.ClusterEndpointNote(cpTestName, clusterv1.APIEndpoint{Host: epHost, Port: 30089},
			epAfterServer)), "a failure while IBM moves the control plane is not a problem of the management cluster yet")
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(Equal(ptr.To(true)), "the stored Secret still passes")
		expectRequeue(g, result, managedscope.MovedControlPlaneRetryInterval)
		g.Expect(endpointChangedEvents(f.events())).To(HaveLen(1))

		// 30 seconds later the old URL is dead and the new one answers: the Secret moves and the record goes.
		f.clock.SetTime(cpTestStart.Add(30 * time.Second))
		prober.setAnswer(epAnswerByServer(epAfterServer))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		_, err = f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		written := f.kubeconfigSecret()
		g.Expect(mustInspect(t, written.Data["value"]).Server).To(Equal(epAfterServer))
		g.Expect(written.Annotations).NotTo(HaveKey(managedscope.KubeconfigServerChangeSeenAtAnnotation))
		condition = expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(HavePrefix("EndpointChanged: "), "only the Cluster's copy is stale now")
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty(), "the endpoint moved in the first reconcile")
	})

	t.Run("old_and_new_URL_failing_while_IBM_moves_the_control_plane_retries_soon", func(t *testing.T) {
		g := NewWithT(t)
		f, prober, creds := epFixture(t, nil)
		prober.setAnswer(epAnswerByServer())
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason)
		g.Expect(condition.Message).To(Equal(managedscope.MovedControlPlaneProbeText(cpIKSClusterID, epBeforeServer, epAfterServer,
			probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview"), true) + epKeptNote))
		g.Expect(condition.Message).NotTo(ContainSubstring("allow TCP port"), "no network change is asked for yet")
		expectRequeue(g, result, managedscope.MovedControlPlaneRetryInterval)
	})

	t.Run("new_URL_still_unreachable_after_the_settling_time_names_what_to_allow", func(t *testing.T) {
		g := NewWithT(t)
		seenAt := "2026-11-16T02:50:30Z" // 15 minutes before cpTestStart
		f, prober, creds := epFixtureAt(t, epBeforeServer,
			map[string]string{managedscope.KubeconfigServerChangeSeenAtAnnotation: seenAt}, nil)
		prober.setAnswer(epAnswerByServer(epBeforeServer)) // for example a private address IBM still serves
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(f.kubeconfigSecret().Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerChangeSeenAtAnnotation, seenAt),
			"the record of the first attempt is kept")
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason)
		g.Expect(condition.Message).To(Equal("IBM moved the API server of cluster " + cpIKSClusterID + " from " + epHost +
			":30089 to " + epHost + ":443, and a kubeconfig for the new address did not pass the probe: SelfSubjectReview " +
			"failed (Unreachable); allow TCP port 443 from the management cluster to " + epHost + " (IBM's notice on " +
			"OpenShift 4.22 port-443 hostnames lists what to open)" + epKeptNote))
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		expectRequeue(g, result, 5*time.Minute)
	})

	t.Run("an_IBM_call_failing_while_IBM_moves_the_control_plane_records_the_move_and_keeps_its_own_retry", func(t *testing.T) {
		// The first attempt that sees the move can fail before any probe, here with a 429 of getKubeconfig. It records the
		// move all the same, so that the settling time runs from it, and the IBM error's class (Retry-After), not the
		// 30-second settling retry, sets the next reconcile.
		g := NewWithT(t)
		f, prober, creds := epFixture(t, nil)
		prober.setAnswer(epAnswerByServer(epBeforeServer))
		rateLimited := &kubernetesservice.APIError{Operation: kubernetesservice.OpGetAdminKubeconfig,
			StatusCode: http.StatusTooManyRequests, RetryAfter: 2 * time.Minute}
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(nil, rateLimited))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.RequeueAfter).To(BeNumerically(">=", 2*time.Minute), "Retry-After, not MovedControlPlaneRetryInterval")
		g.Expect(result.RequeueAfter).To(BeNumerically("<", 3*time.Minute))
		kept := f.kubeconfigSecret()
		g.Expect(kept.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerChangeSeenAtAnnotation, "2026-11-16T03:05:30Z"),
			"a failed IBM call records the move too")
		g.Expect(kept.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, epBeforeServer))
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint))
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)

		// Retry-After later the fetch succeeds and the new address still fails the probe: the move is within the settling
		// time of the record, so CAPIBM keeps the record and tries again after 30 seconds.
		f.clock.SetTime(cpTestStart.Add(2 * time.Minute))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		result, err = f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, managedscope.MovedControlPlaneRetryInterval)
		g.Expect(f.kubeconfigSecret().Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerChangeSeenAtAnnotation,
			"2026-11-16T03:05:30Z"), "the settling time runs from the first attempt that saw the move")
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(HavePrefix(managedscope.MovedControlPlaneNote(cpIKSClusterID, epBeforeServer, epAfterServer,
			"dev-kubeconfig")))
	})

	t.Run("an_endpoint_someone_else_wrote_is_set_back_without_blaming_IBM", func(t *testing.T) {
		// IBM's URL did not change (CAPIBM's Secret names it), but a user or a GitOps tool wrote another value into the
		// control plane's endpoint, which the CEL rule allows. CAPIBM sets it back; the event says so and does not say that
		// IBM moved anything, and nothing is fetched (gomock fails the test on GetAdminKubeconfig).
		g := NewWithT(t)
		f, prober, _ := epFixtureAt(t, epAfterServer, nil, func(objs *cpObjects) {
			objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "evil.example.com", Port: 6443}
		})
		prober.setAnswer(alwaysPassing("v1.35.8"))
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json"))
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint), "the field follows IBM's control plane URL")
		g.Expect(f.kubeconfigSecret()).To(Equal(before), "nothing about the kubeconfig changed")
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(BeEmpty())
		g.Expect(endpointChangedEvents(f.events())).To(ConsistOf("Normal ControlPlaneEndpointChanged spec.controlPlaneEndpoint " +
			"was evil.example.com:6443, which is not the control plane URL IBM reports for cluster " + cpIKSClusterID + "; that URL is " +
			"still " + epHost + ":443, the address the kubeconfig Secret names, so CAPIBM set the field back to it (the field " +
			"follows IBM's control plane URL, and a value written by anyone else is replaced)"))
	})

	t.Run("a_record_in_the_future_is_replaced_by_the_attempt", func(t *testing.T) {
		g := NewWithT(t)
		f, prober, creds := epFixtureAt(t, epBeforeServer,
			map[string]string{managedscope.KubeconfigServerChangeSeenAtAnnotation: "2099-01-01T00:00:00Z"}, nil)
		prober.setAnswer(epAnswerByServer(epBeforeServer))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.kubeconfigSecret().Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerChangeSeenAtAnnotation,
			"2026-11-16T03:05:30Z"))
		expectRequeue(g, result, managedscope.MovedControlPlaneRetryInterval)
	})

	t.Run("Cluster_endpoint_recopied_after_removal_has_no_note", func(t *testing.T) {
		g := NewWithT(t)
		// The user removed the Cluster's endpoint and Cluster API copied the control plane's current one.
		f, prober, creds := epFixture(t, func(objs *cpObjects) {
			objs.cluster.Spec.ControlPlaneEndpoint = clusterv1.APIEndpoint{Host: epAfterEndpoint.Host, Port: epAfterEndpoint.Port}
		})
		prober.setAnswer(alwaysPassing("v1.35.8"))
		gomock.InOrder(f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointDefault).Return(adminAnswer(creds, false), nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(BeEmpty())
		events := endpointChangedEvents(f.events())
		g.Expect(events).To(HaveLen(1))
		g.Expect(events[0]).NotTo(ContainSubstring("keeps spec.controlPlaneEndpoint"), "the Cluster has the current address")
	})

	t.Run("user_provided_Secret_on_the_old_URL_is_never_modified_and_gets_a_note", func(t *testing.T) {
		g := NewWithT(t)
		epCapturesMatch(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		userProvided := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: cpTestName + "-kubeconfig",
				Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"value": buildTestKubeconfig(t, epBeforeServer, managedkubeconfig.SystemRoots, creds)},
		}
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withOpenShift(objs)
			objs.cp.Spec.ControlPlaneEndpoint = epBeforeEndpoint
			objs.cluster.Spec.ControlPlaneEndpoint = clusterv1.APIEndpoint{Host: epBeforeEndpoint.Host, Port: epBeforeEndpoint.Port}
			objs.extra = append(objs.extra, userProvided)
		})
		prober.setAnswer(alwaysPassing("v1.35.8"))
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")) // no GetAdminKubeconfig: gomock fails the test on one
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.kubeconfigSecret()).To(Equal(before), "a user-provided Secret is never modified")
		cp := f.controlPlane()
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(epAfterEndpoint))
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretReason)
		g.Expect(condition.Message).To(HavePrefix("Secret dev-kubeconfig is provided by the user; CAPIBM probes it but never " +
			"modifies it; ServerNotControlPlaneURL: the server of Secret dev-kubeconfig is " + epHost + ":30089, none of the " +
			"addresses IBM reports for the cluster (its control plane URL is " + epAfterServer + ")"))
		g.Expect(condition.Message).To(ContainSubstring("; EndpointChanged: IBM serves the API server at " + epAfterServer))
		// No CAPIBM-owned Secret tells whether IBM moved the control plane or someone else wrote the field, so the
		// event names both.
		g.Expect(endpointChangedEvents(f.events())).To(ConsistOf(HavePrefix("Normal ControlPlaneEndpointChanged " +
			"spec.controlPlaneEndpoint was " + epHost + ":30089, but IBM serves the API server of cluster " + cpIKSClusterID +
			" at " + epHost + ":443 (IBM moved the control plane, or someone else wrote the field)")))
	})

	t.Run("user_provided_Secret_failing_on_the_old_URL_names_the_move", func(t *testing.T) {
		g := NewWithT(t)
		epCapturesMatch(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withOpenShift(objs)
			objs.cp.Spec.ControlPlaneEndpoint = epBeforeEndpoint
			objs.extra = append(objs.extra, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: cpTestName + "-kubeconfig",
					Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
				Type: corev1.SecretTypeOpaque,
				Data: map[string][]byte{"value": buildTestKubeconfig(t, epBeforeServer, managedkubeconfig.SystemRoots, creds)},
			})
		})
		// Observed on IBM Cloud: the old public URL stops answering minutes after the move.
		prober.setAnswer(epAnswerByServer(epAfterServer))
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json"))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason)
		g.Expect(condition.Message).To(ContainSubstring("did not pass the probe: SelfSubjectReview failed (Unreachable); CAPIBM " +
			"never modifies it, so put a working kubeconfig of the cluster into it; ServerNotControlPlaneURL: the server of Secret " +
			"dev-kubeconfig is " + epHost + ":30089, none of the addresses IBM reports for the cluster (its control plane URL is " +
			epAfterServer + ")"))
	})

	t.Run("unchanged_control_plane_URL_writes_nothing_and_emits_no_event", func(t *testing.T) {
		g := NewWithT(t)
		f, prober, _ := epFixture(t, nil)
		prober.setAnswer(alwaysPassing("v1.34.9"))
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.21-normal.json")) // no GetAdminKubeconfig: nothing is due
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(epBeforeEndpoint))
		g.Expect(f.kubeconfigSecret()).To(Equal(before))
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(condition.Message).To(BeEmpty())
		g.Expect(endpointChangedEvents(f.events())).To(BeEmpty())
	})

	t.Run("a_stale_move_record_is_removed_once_the_URLs_agree", func(t *testing.T) {
		g := NewWithT(t)
		f, prober, _ := epFixtureAt(t, epAfterServer,
			map[string]string{managedscope.KubeconfigServerChangeSeenAtAnnotation: "2026-11-16T03:00:00Z"}, nil)
		prober.setAnswer(alwaysPassing("v1.35.8"))
		f.expectObserve(epCapture(t, "roks-ca-mon-getCluster-4.22-switched.json")) // nothing is due

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.kubeconfigSecret().Annotations).NotTo(HaveKey(managedscope.KubeconfigServerChangeSeenAtAnnotation))
	})
}

// The management endpoint tests run spec.endpoints.management through Reconcile: CAPIBM manages the cluster through
// the URL the field selects, waits while IBM reports it as "" (the VPE and private service endpoint URLs are "" until
// the control plane is deployed, observed on IBM Cloud), fetches IBM's admin kubeconfig for that endpoint
// (endpointType), builds the Secret for the selected URL with the endpoint's trust first, and names the endpoint's
// network path when the management cluster cannot reach it. The URLs have the shape of the eu-de captures
// (iks-getCluster-*.json): a per-cluster .vpe. host and the shared private host on the control plane's port.

const (
	// mepVPEServer is the bound IKS cluster's virtual private endpoint URL.
	mepVPEServer = "https://iksclusterid00000001.vpe.private.us-south.containers.cloud.ibm.com:30101"
	// mepPrivateServer is the bound cluster's private service endpoint URL.
	mepPrivateServer = "https://c111.private.us-south.containers.cloud.ibm.com:30101"
)

var (
	// mepVPEEndpoint and mepPrivateEndpoint are the control plane endpoints of mepVPEServer and mepPrivateServer.
	mepVPEEndpoint     = controlplanev1.APIEndpoint{Host: "iksclusterid00000001.vpe.private.us-south.containers.cloud.ibm.com", Port: 30101}
	mepPrivateEndpoint = controlplanev1.APIEndpoint{Host: "c111.private.us-south.containers.cloud.ibm.com", Port: 30101}
)

// mepCluster returns the bound IKS cluster, control plane ready, with the private service endpoint and VPE URLs vpeURL
// and privateURL ("" while IBM has not reported one). vpeURL and privateURL are the URLs.
func mepCluster(vpeURL, privateURL string) *kubernetesservice.Cluster {
	c := cpCluster("normal")
	c.VirtualPrivateEndpointURL, c.PrivateServiceEndpointURL = vpeURL, privateURL
	return c
}

// mepServers returns the servers of every kubeconfig the prober saw.
func mepServers(prober *kubeconfigProber) []string {
	calls := prober.calls()
	servers := make([]string, 0, len(calls))
	for _, call := range calls {
		servers = append(servers, call.server)
	}
	return servers
}

func TestControlPlaneManagementEndpoint(t *testing.T) {
	// The VPE URL is "" until the control plane is deployed (observed on IBM Cloud) and may appear after masterURL.
	// CAPIBM waits for it, never uses masterURL instead, and then records the VPE as the control plane's endpoint and
	// writes a Secret for it from IBM's kubeconfig for endpointType vpe.
	t.Run("vpe_url_appearing_late_is_waited_for_then_used", func(t *testing.T) {
		g := NewWithT(t)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{}
			objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
		})
		f.expectObserve(mepCluster("", mepPrivateServer)) // control plane ready at masterURL, no VPE URL yet

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(BeZero(), "never masterURL instead of the selected endpoint")
		waiting := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyWaitingForControlPlaneReason)
		g.Expect(waiting.Message).To(Equal("spec.endpoints.management VirtualPrivateEndpoint selects IBM's virtualPrivateEndpointURL, " +
			"which IBM does not report for cluster " + cpIKSClusterID + " yet (IBM sets it once the control plane is deployed); CAPIBM writes " +
			"spec.controlPlaneEndpoint and the kubeconfig Secret once IBM reports it"))
		available := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason)
		g.Expect(available.Message).To(ContainSubstring("manages the cluster only through that endpoint and waits for it"))
		g.Expect(f.kubeconfigSecret()).To(BeNil())
		g.Expect(prober.calls()).To(BeEmpty())

		// IBM reports the VPE URL: the endpoint is recorded first, in a reconcile of its own.
		f.clock.SetTime(cpTestStart.Add(time.Minute))
		withVPE := mepCluster(mepVPEServer, mepPrivateServer)
		f.expectObserve(withVPE)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(mepVPEEndpoint))
		g.Expect(f.kubeconfigSecret()).To(BeNil(), "the kubeconfig follows in the next reconcile")

		// The kubeconfig: IBM's admin kubeconfig for endpointType vpe, built for the VPE URL with the cluster CA (IKS).
		creds := newKubeconfigCredentials(t, time.Hour)
		answer := adminAnswer(creds, true)
		answer.Server = mepVPEServer
		prober.setAnswer(func(p probedKubeconfig) (workloadprobe.Result, error) {
			if p.server != mepVPEServer {
				return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
			}
			return passing("v1.36.5+IKS"), nil
		})
		f.clock.SetTime(cpTestStart.Add(2 * time.Minute))
		gomock.InOrder(f.expectObserve(withVPE),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointVPE).Return(answer, nil),
			f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: creds.ca.pem}, nil))
		_, err = f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp = f.controlPlane()
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(Equal(ptr.To(true)))
		stored := f.kubeconfigSecret()
		g.Expect(stored).NotTo(BeNil())
		info := mustInspect(t, stored.Data["value"])
		g.Expect(info.Server).To(Equal(mepVPEServer))
		g.Expect(info.Trust).To(Equal(managedkubeconfig.ClusterCA), "IKS: the cluster CA first on every endpoint")
		g.Expect(stored.Annotations).To(HaveKeyWithValue(managedscope.KubeconfigServerAnnotation, mepVPEServer))
		g.Expect(mepServers(prober)).To(ConsistOf(mepVPEServer), "the credential goes only to the selected endpoint")
		g.Expect(f.events()).NotTo(ContainElement(ContainSubstring(managedscope.EventReasonAdminKubeconfigServerDiffers)),
			"IBM's kubeconfig names the VPE URL")
	})

	// ROKS's private service endpoint on IBM's shared c<NNN>.private host serves the cluster's own certificate (observed on
	// IBM Cloud on a private-only ROKS cluster), so the cluster CA is tried first for that host. IBM's kubeconfig for
	// endpointType private naming another server is reported once with a Warning, and the Secret is still built for the
	// URL getCluster reports.
	t.Run("roks_private_uses_the_cluster_ca_and_reports_a_differing_kubeconfig_server", func(t *testing.T) {
		g := NewWithT(t)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withOpenShift(objs)
			objs.cp.Spec.ControlPlaneEndpoint = mepPrivateEndpoint
			objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
		})
		c := roksCluster()
		c.PrivateServiceEndpointURL = mepPrivateServer
		creds := newKubeconfigCredentials(t, time.Hour)
		answer := adminAnswer(creds, false) // ROKS: no CA data; the server names masterURL instead of the private URL
		prober.setAnswer(func(p probedKubeconfig) (workloadprobe.Result, error) {
			if p.server != mepPrivateServer || p.trust != managedkubeconfig.ClusterCA {
				return workloadprobe.Result{}, probeFailure(workloadprobe.FailureTLS, "SelfSubjectReview")
			}
			return passing("v1.34.9"), nil
		})
		gomock.InOrder(f.expectObserve(c),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointPrivate).Return(answer, nil),
			f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: creds.ca.pem}, nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(mepPrivateEndpoint), "the endpoint stays on the private URL")
		info := mustInspect(t, f.kubeconfigSecret().Data["value"])
		g.Expect(info.Server).To(Equal(mepPrivateServer))
		g.Expect(info.Trust).To(Equal(managedkubeconfig.ClusterCA))
		g.Expect(prober.calls()).To(HaveLen(1), "the private endpoint's trust passed first")
		differs := []string{}
		for _, event := range f.events() {
			if strings.Contains(event, managedscope.EventReasonAdminKubeconfigServerDiffers) {
				differs = append(differs, event)
			}
		}
		g.Expect(differs).To(ConsistOf("Warning " + managedscope.EventReasonAdminKubeconfigServerDiffers + " IBM's admin kubeconfig for " +
			"endpointType private of cluster " + cpIKSClusterID + " names server c111.us-south.containers.cloud.ibm.com:30101, but the URL " +
			"IBM reports for spec.endpoints.management Private is c111.private.us-south.containers.cloud.ibm.com:30101; CAPIBM builds " +
			"the kubeconfig for c111.private.us-south.containers.cloud.ibm.com:30101, the address spec.controlPlaneEndpoint records, " +
			"and writes it only once it passes the probe"))
	})

	// A management cluster that cannot reach the VPE is told what the VPE needs, not that private-only clusters need
	// private connectivity.
	t.Run("unreachable_vpe_names_the_cluster_vpc_and_the_vpe_security_group", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		value := buildTestKubeconfig(t, mepVPEServer, managedkubeconfig.ClusterCA, creds)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			objs.cp.Spec.ControlPlaneEndpoint = mepVPEEndpoint
			objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
			objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), nil))
		})
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
		})
		f.expectObserve(mepCluster(mepVPEServer, mepPrivateServer)) // no refresh: a credential does not fix the network

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason)
		g.Expect(condition.Message).To(Equal("The management cluster cannot reach " + mepVPEServer + " (SelfSubjectReview failed " +
			"(Unreachable)); spec.endpoints.management VirtualPrivateEndpoint needs a management cluster in the cluster's VPC or in a " +
			"network connected to it, admitted by the security group kube-vpegw-" + cpIKSClusterID + " of the cluster's VPE gateway"))
		g.Expect(mepServers(prober)).To(ConsistOf(mepVPEServer))
	})

	// waitForManagementURL's second branch: an initialized control plane with a verified Secret whose selected URL IBM
	// reports as "" (never observed on a deployed control plane). The verified Secret keeps KubeconfigReady as it was,
	// Available goes False (WaitingForIBMCluster) because CAPIBM manages the cluster only through that endpoint, and
	// nothing is probed, fetched or written while CAPIBM waits at the provisioning cadence.
	t.Run("an_initialized_control_plane_whose_vpe_url_goes_empty_keeps_its_kubeconfig_and_waits", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		value := buildTestKubeconfig(t, mepVPEServer, managedkubeconfig.ClusterCA, creds)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			objs.cp.Spec.ControlPlaneEndpoint = mepVPEEndpoint
			objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
			objs.cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
			objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), nil))
		})
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		f.expectObserve(mepCluster(mepVPEServer, mepPrivateServer)) // the stored Secret passes: no fetch
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		ready := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		probes := len(prober.calls())
		secretBefore := f.kubeconfigSecret()

		// IBM reports the VPE URL as "" while the control plane stays ready at masterURL: no GetAdminKubeconfig or
		// GetCACertificate expectation, so gomock fails the test on a fetch.
		f.clock.SetTime(cpTestStart.Add(time.Minute))
		f.expectObserve(mepCluster("", mepPrivateServer))
		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := f.controlPlane()
		kept := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason)
		g.Expect(kept.Message).To(Equal(ready.Message), "a verified Secret is not invalidated by the wait")
		available := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason)
		g.Expect(available.Message).To(Equal("The control plane of IBM cluster " + cpIKSClusterID + " is ready, but spec.endpoints.management " +
			"VirtualPrivateEndpoint selects IBM's virtualPrivateEndpointURL, which IBM does not report for cluster " + cpIKSClusterID +
			" yet (IBM sets it once the control plane is deployed); CAPIBM manages the cluster only through that endpoint and waits for it"))
		g.Expect(prober.calls()).To(HaveLen(probes), "nothing is probed while the URL is not reported")
		g.Expect(cp.Spec.ControlPlaneEndpoint).To(Equal(mepVPEEndpoint), "the endpoint is not written")
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(Equal(ptr.To(true)))
		g.Expect(f.kubeconfigSecret().Data).To(Equal(secretBefore.Data), "the Secret is not written")
		g.Expect(f.kubeconfigSecret().Annotations).To(Equal(secretBefore.Annotations))
	})

	// IBM can move a control plane's URLs (confirmed by the IKS API team, 2026-11-23); the private service endpoint URL
	// moved host and port with masterURL in ca-mon (observed on IBM Cloud 2026-11-26). The endpoint follows the
	// selected URL, not masterURL.
	t.Run("the_endpoint_follows_the_selected_url_when_ibm_moves_it", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		value := buildTestKubeconfig(t, mepPrivateServer, managedkubeconfig.ClusterCA, creds)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			objs.cp.Spec.ControlPlaneEndpoint = mepPrivateEndpoint
			objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
			objs.extra = append(objs.extra, ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), nil))
		})
		const movedPrivate = "https://iksclusterid00000001.api.private.us-south.containers.cloud.ibm.com:443"
		moved := mepCluster(mepVPEServer, movedPrivate)
		answer := adminAnswer(creds, true)
		answer.Server = movedPrivate
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		gomock.InOrder(f.expectObserve(moved),
			f.kube.EXPECT().GetAdminKubeconfig(gomock.Any(), cpIKSClusterID, testResourceGroupID, kubernetesservice.KubeconfigEndpointPrivate).Return(answer, nil),
			f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: creds.ca.pem}, nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Spec.ControlPlaneEndpoint).To(Equal(controlplanev1.APIEndpoint{
			Host: "iksclusterid00000001.api.private.us-south.containers.cloud.ibm.com", Port: 443}))
		g.Expect(mustInspect(t, f.kubeconfigSecret().Data["value"]).Server).To(Equal(movedPrivate))
		g.Expect(endpointChangedEvents(f.events())).To(HaveLen(1))
	})
}
