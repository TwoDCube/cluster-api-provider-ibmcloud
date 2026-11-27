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
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"
)

// These tests cover the pure parts of how the control plane follows a control plane URL that IBM changes during the
// cluster's life (confirmed by the IKS API team, 2026-11-23: never reused by another cluster, but it can change, for
// example from a NodePort to port 443 when an OpenShift control plane goes from 4.21 to 4.22 in some regions). The
// flows (the endpoint write, the event, the Secret refresh and its retries) run through the controller tests
// (internal/controllers/managed/ibmcloudmanagedcontrolplane_endpoint_test.go).
//
// The addresses are those of the ca-mon captures (2026-11-26, ROKS 4.21 -> 4.22): roks-ca-mon-getCluster-4.21-normal.json
// before and roks-ca-mon-getCluster-4.22-switched.json after IBM moved the control plane; epCaptures checks that they
// still match the captures.
const (
	// epNodePortServer is the captured control plane URL before the move, as ManagementServerURL returns it.
	epNodePortServer = "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089"
	// ep443Server is the captured control plane URL after the move: the same host with an explicit port 443.
	ep443Server = "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"
	// epPrivateBefore is the captured private service endpoint URL before the move.
	epPrivateBefore = "https://roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089"
	// epPrivateAfter is the captured private service endpoint URL after the move: another host and port 443.
	epPrivateAfter = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"
)

// epCaptures fails the test when the addresses above no longer match the ca-mon captures, and returns the cluster after
// the move with the service endpoint URLs the binding reads. t is the test.
func epCaptures(t *testing.T) *kubernetesservice.Cluster {
	t.Helper()
	g := NewWithT(t)
	before, after := bindingCluster(t, bindingCaMonBefore), bindingCluster(t, bindingCaMonAfter)
	g.Expect([]string{before.ControlPlaneURL, before.PublicServiceEndpointURL, before.PrivateServiceEndpointURL}).To(
		Equal([]string{epNodePortServer, epNodePortServer, epPrivateBefore}), bindingCaMonBefore)
	g.Expect([]string{after.ControlPlaneURL, after.PublicServiceEndpointURL, after.PrivateServiceEndpointURL}).To(
		Equal([]string{ep443Server, ep443Server, epPrivateAfter}), bindingCaMonAfter)
	return after
}

// TestControlPlaneURLMovesWhenTheUpdateEnds pins the timing CAPIBM relies on, from the ca-mon captures: while the
// control plane update runs, the control plane is not ready (CAPIBM neither follows nor refreshes then) and masterURL
// is unchanged; the URL moves in the answer that ends the update, in which the control plane is ready again, so the
// first reconcile that may follow it sees it. The top-level state stayed normal during the update; the pending marker
// and targetVersion say it runs.
func TestControlPlaneURLMovesWhenTheUpdateEnds(t *testing.T) {
	epCaptures(t)
	testCases := []struct {
		fixture string
		ready   bool
		pending bool
		server  string
		state   string
	}{
		{fixture: bindingCaMonBefore, ready: true, pending: false, server: epNodePortServer, state: "normal"},
		{fixture: "roks-ca-mon-getCluster-update-requested.json", ready: false, pending: true, server: epNodePortServer, state: "normal"},
		{fixture: "roks-ca-mon-getCluster-updating.json", ready: false, pending: true, server: epNodePortServer, state: "normal"},
		{fixture: bindingCaMonAfter, ready: true, pending: false, server: ep443Server, state: "normal"},
		{fixture: "roks-ca-mon-getCluster-4.22-warning.json", ready: true, pending: false, server: ep443Server, state: "warning"},
	}
	for _, tc := range testCases {
		t.Run(tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			c := bindingCluster(t, tc.fixture)
			g.Expect(IsControlPlaneReady(c)).To(Equal(tc.ready))
			g.Expect(IsVersionUpdatePending(c)).To(Equal(tc.pending))
			g.Expect(c.State).To(Equal(tc.state))
			server, err := ManagementServerURL(controlplanev1.DistributionOpenShift, "", c)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(server).To(Equal(tc.server))
		})
	}
}

func TestSameEndpoint(t *testing.T) {
	nodePort := controlplanev1.APIEndpoint{Host: "roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com", Port: 30089}
	testCases := []struct {
		name string
		a, b controlplanev1.APIEndpoint
		want bool
	}{
		{name: "identical", a: nodePort, b: nodePort, want: true},
		{name: "host differs only in case", a: nodePort,
			b: controlplanev1.APIEndpoint{Host: "ROKSCLUSTERID0000002.API.ca-mon.containers.cloud.ibm.com", Port: 30089}, want: true},
		{name: "NodePort to 443 on the same host, as IBM moved the public URL", a: nodePort,
			b: controlplanev1.APIEndpoint{Host: nodePort.Host, Port: 443}, want: false},
		{name: "private NodePort to the 443 private host, as IBM moved the private URL",
			a: controlplanev1.APIEndpoint{Host: "roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com", Port: 30089},
			b: controlplanev1.APIEndpoint{Host: "roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com", Port: 443}, want: false},
		{name: "empty and set", a: controlplanev1.APIEndpoint{}, b: nodePort, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(SameEndpoint(tc.a, tc.b)).To(Equal(tc.want))
			g.Expect(SameEndpoint(tc.b, tc.a)).To(Equal(tc.want), "symmetric")
		})
	}
}

func TestClusterEndpointNote(t *testing.T) {
	stale := clusterv1.APIEndpoint{Host: "roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com", Port: 30089}
	testCases := []struct {
		name            string
		clusterEndpoint clusterv1.APIEndpoint
		server          string
		want            string
	}{
		{name: "Cluster keeps the NodePort after IBM moved the control plane to 443", clusterEndpoint: stale, server: ep443Server,
			want: "EndpointChanged: IBM serves the API server at https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443 " +
				"and spec.controlPlaneEndpoint follows it, but Cluster roks-a keeps spec.controlPlaneEndpoint " +
				"roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089, because Cluster API copies the endpoint only " +
				"once; Cluster API and CAPIBM reach the cluster through the kubeconfig Secret, so only tools that read the " +
				"Cluster's field see the old address, and removing that field from the Cluster makes Cluster API copy the current one"},
		{name: "Cluster already has IBM's address", clusterEndpoint: stale, server: epNodePortServer, want: ""},
		{name: "host case does not count",
			clusterEndpoint: clusterv1.APIEndpoint{Host: "ROKSCLUSTERID0000002.api.ca-mon.containers.cloud.ibm.com", Port: 30089},
			server:          epNodePortServer, want: ""},
		{name: "Cluster re-copied the current endpoint after the user removed it",
			clusterEndpoint: clusterv1.APIEndpoint{Host: "roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com", Port: 443},
			server:          ep443Server, want: ""},
		{name: "Cluster API has not copied the endpoint yet", clusterEndpoint: clusterv1.APIEndpoint{}, server: ep443Server, want: ""},
		{name: "server without a port is not a ManagementServerURL answer", clusterEndpoint: stale,
			server: "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com", want: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(ClusterEndpointNote("roks-a", tc.clusterEndpoint, tc.server)).To(Equal(tc.want))
		})
	}
}

func TestUserServerNote(t *testing.T) {
	start := time.Date(2026, 11, 16, 3, 0, 0, 0, time.UTC)
	cert := newCPTestCertificate(t, "KubeCert#<synthetic-iam-id>", start, start.AddDate(2, 0, 0))
	kubeconfigAt := func(server string) []byte {
		t.Helper()
		value, err := managedkubeconfig.Build(managedkubeconfig.Input{ClusterName: "roks-a", Server: server,
			Trust: managedkubeconfig.SystemRoots, Credential: cert.credential})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		return value
	}
	moved := epCaptures(t)
	noteAt := func(secretAddress, controlPlaneURL string) string {
		return "ServerNotControlPlaneURL: the server of Secret roks-a-kubeconfig is " + secretAddress + ", none of the addresses IBM " +
			"reports for the cluster (its control plane URL is " + controlPlaneURL + "); IBM can move a control plane (for example to port 443 " +
			"when an OpenShift control plane goes from 4.21 to 4.22) and CAPIBM never modifies a user-provided Secret, so update its " +
			"server unless that address reaches the cluster on purpose, through a proxy for example"
	}
	noteFor := func(secretAddress string) string { return noteAt(secretAddress, ep443Server) }
	euDeVPE := "https://roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:30102"
	euDeControlPlaneURL := "https://c113-e.eu-de.containers.cloud.ibm.com:30102"
	testCases := []struct {
		name       string
		kubeconfig []byte
		server     string
		cluster    *kubernetesservice.Cluster
		want       string
	}{
		{name: "user Secret still on the public NodePort after IBM moved the control plane to 443", kubeconfig: kubeconfigAt(epNodePortServer),
			server: ep443Server, cluster: moved, want: noteFor("roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089")},
		{name: "user Secret still on the old private URL after the move", kubeconfig: kubeconfigAt(epPrivateBefore),
			server: ep443Server, cluster: moved, want: noteFor("roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089")},
		{name: "without the cluster only the control plane URL counts", kubeconfig: kubeconfigAt(epPrivateAfter), server: ep443Server,
			want: noteFor("roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443")},
		{name: "user Secret on IBM's control plane URL", kubeconfig: kubeconfigAt(epNodePortServer), server: epNodePortServer, want: ""},
		{name: "user Secret on the moved private service endpoint on purpose", server: ep443Server, cluster: moved, want: "",
			kubeconfig: kubeconfigAt(epPrivateAfter)},
		{name: "user Secret names the moved control plane URL without a port", server: ep443Server, cluster: moved, want: "",
			kubeconfig: kubeconfigAt("https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com")},
		{name: "host case does not count", server: epNodePortServer, want: "",
			kubeconfig: kubeconfigAt("https://ROKSCLUSTERID0000002.api.ca-mon.containers.cloud.ibm.com:30089")},
		{name: "unreadable kubeconfig is left to the probe", kubeconfig: []byte("{not: [yaml"), server: ep443Server, want: ""},
		// Outside regions with per-cluster hosts the VPE URL names a host of its own (eu-de capture): a management cluster
		// inside the VPC that uses it gets no note; without the cluster's URLs the same Secret does.
		{name: "user Secret on the VPE URL of an eu-de cluster", server: euDeControlPlaneURL,
			cluster: bindingCluster(t, "roks-getCluster-normal.json"), kubeconfig: kubeconfigAt(euDeVPE), want: ""},
		{name: "the same Secret without the cluster's URLs gets the note", server: euDeControlPlaneURL, kubeconfig: kubeconfigAt(euDeVPE),
			want: noteAt("roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:30102", euDeControlPlaneURL)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(UserServerNote("roks-a-kubeconfig", tc.kubeconfig, tc.server, tc.cluster)).To(Equal(tc.want))
		})
	}
}

func TestMovedControlPlaneProbeText(t *testing.T) {
	unreachable := &workloadprobe.ProbeError{Reason: workloadprobe.FailureUnreachable, Step: "SelfSubjectReview",
		Err: fmt.Errorf("dial tcp: i/o timeout")}
	tlsFailure := &workloadprobe.ProbeError{Reason: workloadprobe.FailureTLS, Step: "SelfSubjectReview", Err: errors.New("x509")}
	const moved = "IBM moved the API server of cluster roksclusterid0000002 from " +
		"roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089 to roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443, " +
		"and a kubeconfig for the new address did not pass the probe: "
	testCases := []struct {
		name         string
		storedServer string
		server       string
		failure      error
		settling     bool
		want         string
	}{
		{name: "unreachable while IBM still moves the control plane says CAPIBM tries again soon", storedServer: epNodePortServer,
			server: ep443Server, failure: unreachable, settling: true,
			want: moved + "SelfSubjectReview failed (Unreachable); IBM makes a moved address reachable some minutes after it " +
				"reports it, so CAPIBM tries again every 30 seconds and asks for a network change only if it still fails 15 " +
				"minutes after the move"},
		{name: "unreachable after the settling time names what to allow", storedServer: epNodePortServer, server: ep443Server,
			failure: unreachable,
			want: moved + "SelfSubjectReview failed (Unreachable); allow TCP port 443 from the management cluster to " +
				"roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com (IBM's notice on OpenShift 4.22 port-443 hostnames " +
				"lists what to open)"},
		{name: "TLS failure after the settling time names the move only", storedServer: epNodePortServer, server: ep443Server,
			failure: tlsFailure, want: moved + "SelfSubjectReview failed (TLS)"},
		// Only an unreachable address gets the network hint after the settling time, so a TLS failure never promises it.
		{name: "TLS failure while IBM still moves the control plane says CAPIBM tries again soon, without a network promise",
			storedServer: epNodePortServer, server: ep443Server, failure: tlsFailure, settling: true,
			want: moved + "SelfSubjectReview failed (TLS); IBM makes a moved address reachable some minutes after it reports it, " +
				"so CAPIBM tries again every 30 seconds until 15 minutes after the move"},
		{name: "private URL moved host and port", storedServer: epPrivateBefore, server: epPrivateAfter, failure: unreachable,
			want: "IBM moved the API server of cluster roksclusterid0000002 from " +
				"roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089 to " +
				"roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443, and a kubeconfig for the new address did " +
				"not pass the probe: SelfSubjectReview failed (Unreachable); allow TCP port 443 from the management cluster to " +
				"roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com (IBM's notice on OpenShift 4.22 port-443 " +
				"hostnames lists what to open)"},
		{name: "same address is not a move", storedServer: epNodePortServer, server: epNodePortServer, failure: unreachable,
			settling: true, want: ""},
		{name: "spelling of the same address is not a move", storedServer: "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com",
			server: ep443Server, failure: unreachable, want: ""},
		{name: "unreadable stored server is not a move", storedServer: "", server: ep443Server, failure: unreachable, want: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(MovedControlPlaneProbeText("roksclusterid0000002", tc.storedServer, tc.server, tc.failure, tc.settling)).To(Equal(tc.want))
		})
	}
}

func TestMovedControlPlaneNote(t *testing.T) {
	g := NewWithT(t)
	g.Expect(MovedControlPlaneNote("roksclusterid0000002", epNodePortServer, ep443Server, "roks-a-kubeconfig")).To(Equal(
		"EndpointMoving: IBM moved the API server of cluster roksclusterid0000002 from " +
			"roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089 to roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443; " +
			"Secret roks-a-kubeconfig keeps the old address, which still passes the probe, until a kubeconfig for the new one " +
			"passes, which IBM makes reachable some minutes after it reports it (CAPIBM tries again every 30 seconds)"))
	g.Expect(MovedControlPlaneNote("roksclusterid0000002", ep443Server, "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com",
		"roks-a-kubeconfig")).To(BeEmpty(), "two spellings of one address are no move")
	g.Expect(MovedControlPlaneNote("roksclusterid0000002", "", ep443Server, "roks-a-kubeconfig")).To(BeEmpty())
}

func TestMovedControlPlaneSettling(t *testing.T) {
	// The values come from the ca-mon observation: the new private URL answered about 7 minutes after IBM reported it.
	NewWithT(t).Expect([]time.Duration{MovedControlPlaneSettleTime, MovedControlPlaneRetryInterval}).To(
		Equal([]time.Duration{15 * time.Minute, 30 * time.Second}))
	now := time.Date(2026, 11, 26, 1, 5, 31, 0, time.UTC)
	testCases := []struct {
		name   string
		seenAt time.Time
		want   bool
	}{
		{name: "not recorded: this attempt is the first to see the move", seenAt: time.Time{}, want: true},
		{name: "seen now", seenAt: now, want: true},
		{name: "seen 7 minutes ago, when the new private URL answered", seenAt: now.Add(-7 * time.Minute), want: true},
		{name: "one second before the settling time ends", seenAt: now.Add(-MovedControlPlaneSettleTime + time.Second), want: true},
		{name: "settling time over", seenAt: now.Add(-MovedControlPlaneSettleTime), want: false},
		{name: "long over", seenAt: now.Add(-24 * time.Hour), want: false},
		{name: "a record in the future is replaced, so it settles from now", seenAt: now.Add(time.Hour), want: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(MovedControlPlaneSettling(tc.seenAt, now)).To(Equal(tc.want))
		})
	}
}

func TestServerChangeSeenAtValue(t *testing.T) {
	g := NewWithT(t)
	now := time.Date(2026, 11, 26, 1, 5, 31, 500_000_000, time.UTC)
	earlier := time.Date(2026, 11, 26, 1, 5, 2, 0, time.UTC)
	g.Expect(ServerChangeSeenAtValue(time.Time{}, now)).To(Equal("2026-11-26T01:05:31Z"), "first attempt: now, whole seconds")
	g.Expect(ServerChangeSeenAtValue(earlier, now)).To(Equal("2026-11-26T01:05:02Z"), "kept from the first attempt")
	g.Expect(ServerChangeSeenAtValue(now.Add(time.Hour), now)).To(Equal("2026-11-26T01:05:31Z"), "a future value is replaced")
}

func TestDurationWords(t *testing.T) {
	g := NewWithT(t)
	g.Expect(durationWords(30 * time.Second)).To(Equal("30 seconds"))
	g.Expect(durationWords(time.Second)).To(Equal("1 second"))
	g.Expect(durationWords(time.Minute)).To(Equal("1 minute"))
	g.Expect(durationWords(15 * time.Minute)).To(Equal("15 minutes"))
	g.Expect(durationWords(90 * time.Second)).To(Equal("90 seconds"))
}

func TestJoinNotes(t *testing.T) {
	g := NewWithT(t)
	g.Expect(joinNotes("Secret s is provided by the user", "", "EndpointChanged: x")).To(Equal("Secret s is provided by the user; EndpointChanged: x"))
	g.Expect(joinNotes("", "")).To(BeEmpty())
	g.Expect(joinNotes("only")).To(Equal("only"))
}

// TestEndpointChangeMessage pins the wording of the ControlPlaneEndpointChanged event and its log line per cause: only a
// change CAPIBM can attribute to IBM (its own Secret named the old address) says that IBM moved the control plane, so
// that an edit of spec.controlPlaneEndpoint by a user or a GitOps tool is never blamed on IBM. endpointChangeCause,
// which picks the cause from the kubeconfig Secret, runs through the controller tests.
func TestEndpointChangeMessage(t *testing.T) {
	const from, to = "roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089",
		"roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"
	testCases := []struct {
		name      string
		cause     endpointChange
		wantLog   string
		wantEvent string
	}{
		{name: "IBM moved the control plane", cause: endpointMovedByIBM, wantLog: "IBM moved the control plane of the cluster; following it",
			wantEvent: "IBM moved the API server of cluster roksclusterid0000002 from " + from + " to " + to + "; CAPIBM updated " +
				"spec.controlPlaneEndpoint, and the kubeconfig Secret follows once a kubeconfig for the new address passes the probe"},
		{name: "someone else wrote the field", cause: endpointWrittenElsewhere,
			wantLog: "spec.controlPlaneEndpoint was not IBM's control plane URL; setting it back",
			wantEvent: "spec.controlPlaneEndpoint was evil.example.com:6443, which is not the control plane URL IBM reports for cluster " +
				"roksclusterid0000002; that URL is still " + to + ", the address the kubeconfig Secret names, so CAPIBM set the " +
				"field back to it (the field follows IBM's control plane URL, and a value written by anyone else is replaced)"},
		{name: "unknown cause names both possibilities", cause: endpointChangeUnknown,
			wantLog: "spec.controlPlaneEndpoint is not IBM's control plane URL; following IBM",
			wantEvent: "spec.controlPlaneEndpoint was " + from + ", but IBM serves the API server of cluster roksclusterid0000002 at " +
				to + " (IBM moved the control plane, or someone else wrote the field); CAPIBM set it to " + to + ", and the kubeconfig " +
				"Secret follows once a kubeconfig for the new address passes the probe (a user-provided Secret is never modified)"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			old := from
			if tc.cause == endpointWrittenElsewhere {
				old = "evil.example.com:6443"
			}
			logMessage, event := endpointChangeMessage(tc.cause, "roksclusterid0000002", old, to)
			g.Expect(logMessage).To(Equal(tc.wantLog))
			g.Expect(event).To(Equal(tc.wantEvent))
		})
	}
}
