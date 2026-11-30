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
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	"k8s.io/utils/ptr"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"
)

// The tests of this file pin every value of assumptions.go to its source, so that switching a decision point after a
// live check is a deliberate one-line change that also changes a test.

// TestAssumptionsCiteTheirSource enforces the rule of assumptions.go that every top-level declaration says where its
// value comes from: observed on IBM Cloud, confirmed by the IKS API team, not yet verified against IBM Cloud, or CAPI
// parity.
func TestAssumptionsCiteTheirSource(t *testing.T) {
	g := NewWithT(t)

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "assumptions.go", nil, parser.ParseComments)
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(file.Decls).NotTo(BeEmpty())
	g.Expect(uncitedDeclarations(fset, file)).To(BeEmpty(),
		"every declaration in assumptions.go must say where its value comes from, in a form its file comment lists")
}

// TestUncitedDeclarations proves that the check of TestAssumptionsCiteTheirSource finds an uncited declaration of
// every kind, so that the guard cannot pass vacuously.
func TestUncitedDeclarations(t *testing.T) {
	const source = `package managed

import "time"

// Cited is confirmed. Observed on IBM Cloud.
const Cited = 1

// Uncited has no source.
const Uncited = 2

// ConfirmedCited was confirmed by IBM. Confirmed by the IKS API team.
const ConfirmedCited = 6

const (
	// GroupedCited is open. Not yet verified against IBM Cloud.
	GroupedCited = 3
	GroupedUncited = 4 // no source either
	TrailingCited  = 5 // Not yet verified against IBM Cloud
)

// UncitedVar has no source.
var UncitedVar = time.Second

// UncitedType has no source.
type UncitedType string

// CitedFunc follows Cluster API. CAPI parity: machine_controller.go:73.
func CitedFunc() {}

// UncitedFunc has no source.
func UncitedFunc() {}

func undocumented() {}
`
	g := NewWithT(t)
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "synthetic.go", source, parser.ParseComments)
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(uncitedDeclarations(fset, file)).To(ConsistOf(
		HavePrefix("Uncited "), HavePrefix("GroupedUncited "), HavePrefix("UncitedVar "),
		HavePrefix("UncitedType "), HavePrefix("UncitedFunc "), HavePrefix("undocumented "),
	))
}

// uncitedDeclarations returns "<name> at <position>" for every top-level declaration of file whose comment cites no
// source. A grouped declaration (const ( ... )) is checked per name: each one needs its own doc or line comment,
// because a group comment would hide which value a later edit changed.
func uncitedDeclarations(fset *token.FileSet, file *ast.File) []string {
	marker := regexp.MustCompile(`[Oo]bserved on IBM Cloud|[Cc]onfirmed by the IKS API team|` +
		`[Nn]ot yet verified against IBM Cloud|CAPI parity`)
	var uncited []string
	check := func(names []string, pos token.Pos, comments ...*ast.CommentGroup) {
		var text strings.Builder
		for _, c := range comments {
			text.WriteString(c.Text())
		}
		if !marker.MatchString(text.String()) {
			uncited = append(uncited, strings.Join(names, ", ")+" at "+fset.Position(pos).String())
		}
	}
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			check([]string{d.Name.Name}, d.Pos(), d.Doc)
		case *ast.GenDecl:
			if d.Tok == token.IMPORT {
				continue
			}
			// An unparenthesized declaration carries its comment on the GenDecl.
			declDoc := d.Doc
			if d.Lparen.IsValid() {
				declDoc = nil
			}
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.ValueSpec:
					names := make([]string, 0, len(s.Names))
					for _, n := range s.Names {
						names = append(names, n.Name)
					}
					check(names, s.Pos(), declDoc, s.Doc, s.Comment)
				case *ast.TypeSpec:
					check([]string{s.Name.Name}, s.Pos(), declDoc, s.Doc, s.Comment)
				}
			}
		}
	}
	return uncited
}

// TestDrainCadence pins the Cluster API parity values of the drain.
func TestDrainCadence(t *testing.T) {
	g := NewWithT(t)
	g.Expect(DrainRetryInterval).To(Equal(20 * time.Second))
	g.Expect(EvictionBudgetPerReconcile).To(Equal(10 * time.Second))
	g.Expect(DrainBlockedEventInterval).To(Equal(30 * time.Minute))
}

// fixturePath returns the path of a scrubbed live fixture (probes of 2026-11-16) that the kubernetesservice package
// keeps in its testdata: the assumptions are tested against the same captures the service layer decodes.
func fixturePath(name string) string {
	return filepath.Join("..", "..", "services", "kubernetesservice", "testdata", name)
}

// clusterFixture holds the fields of a getCluster capture that the assumptions read.
type clusterFixture struct {
	ID                      string `json:"id"`
	CRN                     string `json:"crn"`
	State                   string `json:"state"`
	CreatedDate             string `json:"createdDate"`
	ControlPlaneKubeVersion string `json:"masterKubeVersion"`
	TargetVersion           string `json:"targetVersion"`
	ControlPlaneURL         string `json:"masterURL"`
	Lifecycle               struct {
		ControlPlaneState  string `json:"masterState"`
		ControlPlaneHealth string `json:"masterHealth"`
		ControlPlaneStatus string `json:"masterStatus"`
	} `json:"lifecycle"`
	CACertRotationStatus struct {
		Status              string `json:"status"`
		ActionTriggerDate   string `json:"actionTriggerDate"`
		ActionCompletedDate string `json:"actionCompletedDate"`
	} `json:"caCertRotationStatus"`
}

// loadCluster decodes a getCluster capture into the domain type, the way kubernetesservice.GetCluster fills it.
func loadCluster(t *testing.T, name string) kubernetesservice.Cluster {
	t.Helper()
	data, err := os.ReadFile(fixturePath(name))
	if err != nil {
		t.Fatalf("reading fixture %s: %v", name, err)
	}
	var f clusterFixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decoding fixture %s: %v", name, err)
	}
	return kubernetesservice.Cluster{
		ID:                      f.ID,
		CRN:                     f.CRN,
		State:                   f.State,
		CreatedDate:             f.CreatedDate,
		ControlPlaneKubeVersion: f.ControlPlaneKubeVersion,
		TargetVersion:           f.TargetVersion,
		ControlPlaneURL:         f.ControlPlaneURL,
		ControlPlaneState:       f.Lifecycle.ControlPlaneState,
		ControlPlaneHealth:      f.Lifecycle.ControlPlaneHealth,
		ControlPlaneStatus:      strings.TrimSpace(f.Lifecycle.ControlPlaneStatus),
		CARotationStatus:        f.CACertRotationStatus.Status,
		CARotationTriggerDate:   f.CACertRotationStatus.ActionTriggerDate,
		CARotationCompletedDate: f.CACertRotationStatus.ActionCompletedDate,
	}
}

func TestParseCreatedDate(t *testing.T) {
	ibmLayout := loadCluster(t, "iks-getCluster-deployed.json").CreatedDate
	testCases := []struct {
		name        string
		createdDate string
		want        time.Time
		wantErr     bool
	}{
		{name: "the layout of the live capture", createdDate: ibmLayout, want: time.Date(2026, 11, 16, 3, 5, 33, 0, time.UTC)},
		{name: "IBM layout with a non-UTC offset", createdDate: "2026-11-16T04:05:33+0100", want: time.Date(2026, 11, 16, 3, 5, 33, 0, time.UTC)},
		{name: "RFC 3339 with Z", createdDate: "2026-11-16T03:05:33Z", want: time.Date(2026, 11, 16, 3, 5, 33, 0, time.UTC)},
		{name: "RFC 3339 with an offset", createdDate: "2026-11-16T05:05:33+02:00", want: time.Date(2026, 11, 16, 3, 5, 33, 0, time.UTC)},
		{name: "empty", createdDate: "", wantErr: true},
		{name: "date only", createdDate: "2026-11-16", wantErr: true},
		{name: "free text", createdDate: "yesterday", wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ParseCreatedDate(tc.createdDate)
			if tc.wantErr {
				g.Expect(err).To(MatchError(ContainSubstring("known layouts are RFC 3339")))
				g.Expect(err.Error()).To(ContainSubstring("%q", tc.createdDate))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Equal(tc.want)).To(BeTrue(), "got %s, want %s", got, tc.want)
		})
	}
}

// TestBindingWindows pins the binding decision points: the createdDate layouts, the adoption and grace windows, and
// AdoptByEndpointMatch.
func TestBindingWindows(t *testing.T) {
	g := NewWithT(t)
	g.Expect(CreatedDateLayouts()).To(Equal([]string{time.RFC3339, "2006-01-02T15:04:05-0700"}))
	g.Expect(CreatedDateSkew).To(Equal(2 * time.Minute))
	g.Expect(CreatedDateSlack).To(Equal(10 * time.Minute))
	g.Expect(CreateGracePeriod).To(Equal(5 * time.Minute))
	g.Expect(DeleteLookupGracePeriod).To(Equal(30 * time.Minute))
	g.Expect(AdoptByEndpointMatch).To(BeTrue(), "a control plane URL is never reused by another cluster (confirmed by the IKS API team)")

	// A caller that modifies the returned list does not change the next caller's.
	layouts := CreatedDateLayouts()
	layouts[0] = "changed"
	g.Expect(CreatedDateLayouts()[0]).To(Equal(time.RFC3339))
}

func TestCreateVersion(t *testing.T) {
	testCases := []struct {
		name         string
		distribution controlplanev1.Distribution
		minor        ibmversion.Minor
		want         string
	}{
		{name: "IKS sends the minor", distribution: controlplanev1.DistributionKubernetes, minor: ibmversion.Minor{Major: 1, Minor: 36}, want: "1.36"},
		{name: "ROKS adds _openshift", distribution: controlplanev1.DistributionOpenShift, minor: ibmversion.Minor{Major: 4, Minor: 21}, want: "4.21_openshift"},
		{name: "unknown distribution sends nothing", distribution: "Other", minor: ibmversion.Minor{Major: 1, Minor: 36}, want: ""},
		{name: "empty distribution sends nothing", distribution: "", minor: ibmversion.Minor{Major: 4, Minor: 21}, want: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := CreateVersion(tc.distribution, tc.minor)
			g.Expect(got).To(Equal(tc.want))
			if got != "" {
				// The value is an IBM minor-only version, the form IBM was observed to resolve to its newest patch.
				parsed, err := ibmversion.Parse(got)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(parsed.MinorVersion()).To(Equal(tc.minor))
				g.Expect(parsed.HasFixPack).To(BeFalse())
			}
		})
	}
}

// TestMinWorkersAtCreate pins the create minimums: 1 worker per zone for both distributions, and in total 1 on IKS and
// 2 on OpenShift (an OpenShift minimum that counts in total, not per zone, as the IKS API team confirmed).
func TestMinWorkersAtCreate(t *testing.T) {
	g := NewWithT(t)
	g.Expect(MinWorkersPerZoneAtCreate(controlplanev1.DistributionKubernetes)).To(BeEquivalentTo(1))
	g.Expect(MinWorkersPerZoneAtCreate(controlplanev1.DistributionOpenShift)).To(BeEquivalentTo(1))
	g.Expect(MinWorkersPerZoneAtCreate("Other")).To(BeEquivalentTo(1))
	g.Expect(MinWorkersAtCreate(controlplanev1.DistributionKubernetes)).To(BeEquivalentTo(1))
	g.Expect(MinWorkersAtCreate(controlplanev1.DistributionOpenShift)).To(BeEquivalentTo(2))
	g.Expect(MinWorkersAtCreate("Other")).To(BeEquivalentTo(2), "an unknown distribution gets the stricter value")
}

func TestIsControlPlaneReady(t *testing.T) {
	deployed := loadCluster(t, "iks-getCluster-deployed.json")
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    bool
	}{
		{name: "iks_deployed_fixture_with_empty_health_is_ready", cluster: &deployed, want: true},
		{name: "iks_deploying_fixture_is_not_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-deploying.json")), want: false},
		{name: "roks_deployed_fixture_is_ready", cluster: ptr.To(loadCluster(t, "roks-getCluster-deployed.json")), want: true},
		{name: "roks_deploying_fixture_is_not_ready", cluster: ptr.To(loadCluster(t, "roks-getCluster-deploying.json")), want: false},
		{name: "normal cluster is ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-normal.json")), want: true},
		{name: "Ready with surrounding white space", cluster: withControlPlane(deployed, "deployed", " Ready \n", deployed.ControlPlaneURL), want: true},
		{name: "Ready with a suffix", cluster: withControlPlane(deployed, "deployed", "Ready (control plane health checks pending)", deployed.ControlPlaneURL), want: true},
		{name: "deployed without a control plane URL", cluster: withControlPlane(deployed, "deployed", "Ready", ""), want: false},
		{name: "deployed but not Ready", cluster: withControlPlane(deployed, "deployed", "Deploy in progress.", deployed.ControlPlaneURL), want: false},
		{name: "Ready but still deploying", cluster: withControlPlane(deployed, "deploying", "Ready", deployed.ControlPlaneURL), want: false},
		{name: "lower-case ready is not IBM's value", cluster: withControlPlane(deployed, "deployed", "ready", deployed.ControlPlaneURL), want: false},
		// IBM refreshes the control plane during the two steps of a CA rotation it works on (live captures of
		// 2026-11-26): the control plane stays usable, so it is ready; outside those steps a refresh is not.
		{name: "iks_create_in_progress_refresh_requested_is_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-create_in_progress.json")), want: true},
		{name: "iks_create_in_progress_control_plane_updating_is_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-create_in_progress-control_plane_updating.json")), want: true},
		{name: "iks_ready_for_rotation_is_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-ready_for_rotation.json")), want: true},
		{name: "iks_rotating_control_plane_updating_is_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json")), want: true},
		{name: "iks_rotation_complete_is_ready", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-rotation_complete.json")), want: true},
		{name: "roks_create_in_progress_control_plane_updating_is_ready", cluster: ptr.To(loadCluster(t, "roks-getCluster-ca-create_in_progress.json")), want: true},
		{name: "roks_rotating_control_plane_updating_is_ready", cluster: ptr.To(loadCluster(t, "roks-getCluster-ca-rotating-control_plane_updating.json")), want: true},
		{name: "a refresh outside a CA rotation is not ready", cluster: withControlPlane(deployed, "updating", "Refresh in progress.", deployed.ControlPlaneURL), want: false},
		{name: "a refresh while IBM waits for the owner is not ready", cluster: withCAStep(withControlPlane(deployed, "updating", "Refresh in progress.", deployed.ControlPlaneURL), "ready_for_rotation"), want: false},
		{name: "a refresh during an unknown CA status is not ready", cluster: withCAStep(withControlPlane(deployed, "updating", "Refresh in progress.", deployed.ControlPlaneURL), "rotation_paused"), want: false},
		{name: "a failed control plane during a CA step is not ready", cluster: withCAStep(withControlPlane(deployed, "update_failed", "Refresh failed.", deployed.ControlPlaneURL), "rotating"), want: false},
		{name: "a CA step without a control plane URL is not ready", cluster: withCAStep(withControlPlane(deployed, "updating", "Refresh in progress.", ""), "rotating"), want: false},
		{name: "nil", cluster: nil, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsControlPlaneReady(tc.cluster)).To(Equal(tc.want))
		})
	}
	// The point of the case: the live deployed capture has no control plane health yet.
	NewWithT(t).Expect(deployed.ControlPlaneHealth).To(BeEmpty())
}

func TestControlPlaneHealth(t *testing.T) {
	deployed := loadCluster(t, "iks-getCluster-deployed.json")
	with := func(health string) *kubernetesservice.Cluster {
		c := deployed
		c.ControlPlaneHealth = health
		return &c
	}
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    bool
	}{
		{name: "empty health right after Ready is not unhealthy", cluster: &deployed, want: false},
		{name: "normal", cluster: with("normal"), want: false},
		{name: "unsupported is end of support, not unhealthy", cluster: with("unsupported"), want: false},
		{name: "error", cluster: with("error"), want: true},
		{name: "unavailable", cluster: with("unavailable"), want: true},
		{name: "nil", cluster: nil, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsControlPlaneUnhealthy(tc.cluster)).To(Equal(tc.want))
		})
	}
	NewWithT(t).Expect(UnhealthyControlPlaneHealth()).To(Equal([]string{"error", "unavailable"}))
}

// TestCreateDecisionPoints pins the create decision points: the workers' operating system and the answers that clear
// a create intent.
func TestCreateDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	// The initial pool's name needs no constant: the pool sent in createCluster is the one with spec.creation
	// WithCluster, under its own spec.poolName, and IBM was observed to honour a custom pool name.
	g.Expect(OmittedWorkerOperatingSystem).To(BeEmpty(), "an omitted spec.operatingSystem sends none: IBM's default applies")
	// E0007 is resolved like a lost create, never cleared: IBM also answers it while CAPIBM's own earlier create of
	// the name is in flight (confirmed by the IKS API team).
	g.Expect(ClearIntentErrorCodes()).To(Equal([]string{"A0656"}))
	g.Expect(ClearIntentErrorCodes()).NotTo(ContainElement("E0007"))
	g.Expect(ClearIntentStatusCodes()).To(Equal([]int{400, 401, 403, 422}))
}

// withControlPlane returns a copy of c with the given control plane state, status and URL.
func withControlPlane(c kubernetesservice.Cluster, state, status, url string) *kubernetesservice.Cluster {
	c.ControlPlaneState, c.ControlPlaneStatus, c.ControlPlaneURL = state, status, url
	return &c
}

// withCAStep returns c with caCertRotationStatus.status set to status.
func withCAStep(c *kubernetesservice.Cluster, status string) *kubernetesservice.Cluster {
	c.CARotationStatus = status
	return c
}

// TestDeleteDecisionPoints pins the delete decision point, DeleteReissueAfter.
func TestDeleteDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(DeleteReissueAfter).To(Equal(10 * time.Minute))
	// IBM was observed to report 404 about 5 minutes after the DELETE, so a re-issue never races the normal deletion.
	g.Expect(DeleteReissueAfter).To(BeNumerically(">", 5*time.Minute))
}

func TestAdminKubeconfigAndTrust(t *testing.T) {
	g := NewWithT(t)
	g.Expect(AdminKubeconfigFormat).To(Equal("json"))
	g.Expect(CATrustFor(controlplanev1.DistributionKubernetes, "", "https://c111.eu-de.containers.cloud.ibm.com:30101")).
		To(Equal(managedkubeconfig.ClusterCA), "IKS needs the cluster CA: the cluster CA issues the API server certificate")
	g.Expect(CATrustFor(controlplanev1.DistributionOpenShift, "", "https://c113-e.eu-de.containers.cloud.ibm.com:30102")).
		To(Equal(managedkubeconfig.SystemRoots),
			"ROKS's -e masterURL serves a publicly trusted certificate, on the public control plane and on a private-only one alike")
	g.Expect(CATrustFor("Other", "", "https://c111.eu-de.containers.cloud.ibm.com:30101")).To(Equal(managedkubeconfig.ClusterCA),
		"an unknown distribution gets the narrower trust")
}

// TestCATrustForManagementEndpoint pins the first trust mode per distribution, management endpoint and host. IBM's
// front end picks the certificate by host name, so the host decides for OpenShift's Private and VPE: on a private-only
// ROKS 4.22 cluster (observed on IBM Cloud 2026-11-26 from inside its VPC) the shared private front end host c<NNN>.private
// served the cluster's own certificate, while masterURL's "-e" host and the per-cluster VPE host served the publicly
// trusted *.private.<region> certificate. The callers still try the other mode after a TLS failure, so a wrong first
// mode costs one handshake.
func TestCATrustForManagementEndpoint(t *testing.T) {
	const (
		iksControlPlane     = "https://c111.eu-de.containers.cloud.ibm.com:30101"
		iksPrivate          = "https://c111.private.eu-de.containers.cloud.ibm.com:30101"
		iksVPE              = "https://iksclusterid00000001.vpe.private.eu-de.containers.cloud.ibm.com:30101"
		roksControlPlane    = "https://c113-e.eu-de.containers.cloud.ibm.com:30102"
		roksPrivate         = "https://c113.private.eu-de.containers.cloud.ibm.com:30102"
		roksVPE             = "https://roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:30102"
		caMonBefore         = "https://roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089"
		caMonAfter          = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"
		prvROKSControlPlane = "https://c100-e.private.eu-de.containers.cloud.ibm.com:32352"
		prvROKSPrivate      = "https://C100.PRIVATE.eu-de.containers.cloud.ibm.com:32352"
	)
	testCases := []struct {
		name         string
		distribution controlplanev1.Distribution
		management   controlplanev1.ManagementEndpoint
		server       string
		want         managedkubeconfig.CATrust
	}{
		{name: "IKS omitted is Default", distribution: controlplanev1.DistributionKubernetes, server: iksControlPlane, want: managedkubeconfig.ClusterCA},
		{name: "IKS Default", distribution: controlplanev1.DistributionKubernetes, management: controlplanev1.ManagementEndpointDefault,
			server: iksControlPlane, want: managedkubeconfig.ClusterCA},
		{name: "IKS Private (observed on a private-only cluster, whose masterURL is the private service endpoint)", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointPrivate, server: iksPrivate, want: managedkubeconfig.ClusterCA},
		{name: "IKS VPE (not yet verified: the cluster CA, as on every IKS endpoint observed)", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, server: iksVPE, want: managedkubeconfig.ClusterCA},
		{name: "ROKS omitted is Default", distribution: controlplanev1.DistributionOpenShift, server: roksControlPlane, want: managedkubeconfig.SystemRoots},
		{name: "ROKS Default", distribution: controlplanev1.DistributionOpenShift, management: controlplanev1.ManagementEndpointDefault,
			server: roksControlPlane, want: managedkubeconfig.SystemRoots},
		{name: "ROKS Default on the private -e host of a private-only cluster", distribution: controlplanev1.DistributionOpenShift,
			server: prvROKSControlPlane, want: managedkubeconfig.SystemRoots},
		{name: "ROKS Private on the shared private host serves the cluster's own certificate", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: roksPrivate, want: managedkubeconfig.ClusterCA},
		{name: "ROKS Private on the shared private host, any case", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: prvROKSPrivate, want: managedkubeconfig.ClusterCA},
		{name: "ROKS VPE serves the publicly trusted certificate", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, server: roksVPE, want: managedkubeconfig.SystemRoots},
		// In ca-mon IBM names one per-cluster host for both endpoints: one host serves one certificate, so both get the
		// same first trust, the system roots of the publicly trusted certificate whose names cover *.private.<region> and
		// *.api.private.<region> (not yet verified for these hosts; the fallback is the cluster CA).
		{name: "ROKS ca-mon Private before the move", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: caMonBefore, want: managedkubeconfig.SystemRoots},
		{name: "ROKS ca-mon VPE before the move", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, server: caMonBefore, want: managedkubeconfig.SystemRoots},
		{name: "ROKS ca-mon Private after the move to 443", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: caMonAfter, want: managedkubeconfig.SystemRoots},
		{name: "ROKS ca-mon VPE after the move to 443", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, server: caMonAfter, want: managedkubeconfig.SystemRoots},
		// Hosts that only look like the shared front end are per-cluster hosts.
		{name: "ROKS Private on a host whose first label is c and letters", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: "https://cluster1.private.eu-de.containers.cloud.ibm.com:443",
			want: managedkubeconfig.SystemRoots},
		{name: "ROKS Private on a -e host", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: prvROKSControlPlane, want: managedkubeconfig.SystemRoots},
		{name: "ROKS Private on c<NNN> without .private", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: "https://c113.eu-de.containers.cloud.ibm.com:30102",
			want: managedkubeconfig.SystemRoots},
		{name: "ROKS Private on a server that is not a URL gets the narrower trust", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, server: "", want: managedkubeconfig.ClusterCA},
		{name: "unknown endpoint gets the narrower trust", distribution: controlplanev1.DistributionOpenShift, management: "Link",
			server: roksVPE, want: managedkubeconfig.ClusterCA},
		{name: "unknown distribution on the VPE gets the narrower trust", distribution: "Other",
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, server: roksVPE, want: managedkubeconfig.ClusterCA},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := CATrustFor(tc.distribution, tc.management, tc.server)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got.Validate()).To(Succeed(), "a mode the kubeconfig library accepts")
		})
	}
}

// TestCATrustForOneHostOneTrust checks on every getCluster capture that two management endpoints selecting the same URL
// get the same first trust: IBM's front end picks the certificate by host, so a trust chosen by the endpoint's name
// alone would be wrong for one of them wherever IBM names one host for both (the ca-mon captures, where the VPE URL
// equals the private service endpoint URL).
func TestCATrustForOneHostOneTrust(t *testing.T) {
	names, err := filepath.Glob(fixturePath("*getCluster*.json"))
	g := NewWithT(t)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(names).NotTo(BeEmpty())
	endpoints := []controlplanev1.ManagementEndpoint{controlplanev1.ManagementEndpointDefault, controlplanev1.ManagementEndpointPrivate,
		controlplanev1.ManagementEndpointVirtualPrivateEndpoint}
	shared := 0
	for _, name := range names {
		c := bindingCluster(t, filepath.Base(name))
		d := controlplanev1.DistributionKubernetes
		if c.Type == "openshift" {
			d = controlplanev1.DistributionOpenShift
		}
		for i, a := range endpoints {
			for _, b := range endpoints[i+1:] {
				serverA, errA := ManagementServerURL(d, a, c)
				serverB, errB := ManagementServerURL(d, b, c)
				if errA != nil || errB != nil || serverA != serverB || a == controlplanev1.ManagementEndpointDefault {
					// Default keeps its observed trust whatever the host; no capture names masterURL for another endpoint
					// on OpenShift.
					continue
				}
				shared++
				g.Expect(CATrustFor(d, a, serverA)).To(Equal(CATrustFor(d, b, serverB)), "%s: %s and %s select %s", name, a, b, serverA)
			}
		}
	}
	g.Expect(shared).To(BeNumerically(">", 0), "the ca-mon captures name one URL for Private and VirtualPrivateEndpoint")
}

// TestAdminKubeconfigEndpoint pins the endpointType of IBM's admin kubeconfig per management endpoint: none for Default,
// so the default request stays the one observed on IBM Cloud, and the swagger's private and vpe otherwise.
func TestAdminKubeconfigEndpoint(t *testing.T) {
	g := NewWithT(t)
	g.Expect(AdminKubeconfigEndpoint("")).To(Equal(kubernetesservice.KubeconfigEndpointDefault))
	g.Expect(AdminKubeconfigEndpoint(controlplanev1.ManagementEndpointDefault)).To(Equal(kubernetesservice.KubeconfigEndpointDefault))
	g.Expect(AdminKubeconfigEndpoint(controlplanev1.ManagementEndpointPrivate)).To(Equal(kubernetesservice.KubeconfigEndpointPrivate))
	g.Expect(AdminKubeconfigEndpoint(controlplanev1.ManagementEndpointVirtualPrivateEndpoint)).To(Equal(kubernetesservice.KubeconfigEndpointVPE))
	g.Expect(AdminKubeconfigEndpoint("Link")).To(Equal(kubernetesservice.KubeconfigEndpointDefault),
		"ManagementServerURL refuses an unknown endpoint before any kubeconfig is fetched")
}

// TestManagementServerURLByEndpoint selects the URL per management endpoint on the scrubbed getCluster captures: eu-de
// IKS and ROKS (2026-11-16), the ca-mon ROKS cluster after IBM moved its control plane to port 443 (2026-11-26), and
// the private-only URLs observed on IBM Cloud for IKS 1.36 (2026-11-17) and ROKS 4.22 (2026-11-26).
func TestManagementServerURLByEndpoint(t *testing.T) {
	iks := bindingCluster(t, "iks-getCluster-normal.json")
	roks := bindingCluster(t, "roks-getCluster-normal.json")
	caMon := bindingCluster(t, "roks-ca-mon-getCluster-4.22-switched.json")
	// deploying is the IKS capture while the control plane deploys: every URL is "".
	deploying := bindingCluster(t, "iks-getCluster-deploying.json")
	privateOnly := func(base *kubernetesservice.Cluster, controlPlaneURL, privateURL, vpeURL string) *kubernetesservice.Cluster {
		c := *base
		c.ControlPlaneURL, c.PublicServiceEndpointURL, c.PrivateServiceEndpointURL, c.VirtualPrivateEndpointURL = controlPlaneURL, "", privateURL, vpeURL
		return &c
	}
	with := func(base *kubernetesservice.Cluster, mutate func(c *kubernetesservice.Cluster)) *kubernetesservice.Cluster {
		c := *base
		mutate(&c)
		return &c
	}
	const (
		prvROKSControlPlane = "https://c100-e.private.eu-de.containers.cloud.ibm.com:32352"
		prvROKSSE           = "https://c100.private.eu-de.containers.cloud.ibm.com:32352"
		prvROKSVPE          = "https://roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:32352"
		prvIKSSE            = "https://c106.private.eu-de.containers.cloud.ibm.com:31328"
	)
	testCases := []struct {
		name         string
		distribution controlplanev1.Distribution
		management   controlplanev1.ManagementEndpoint
		cluster      *kubernetesservice.Cluster
		want         string
		wantPending  string
		wantErr      string
	}{
		{name: "IKS Default is masterURL", distribution: controlplanev1.DistributionKubernetes, management: controlplanev1.ManagementEndpointDefault,
			cluster: iks, want: "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{name: "IKS Private is the private service endpoint", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointPrivate, cluster: iks, want: "https://c111.private.eu-de.containers.cloud.ibm.com:30101"},
		{name: "IKS VPE is the per-cluster VPE host", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, cluster: iks,
			want: "https://iksclusterid00000001.vpe.private.eu-de.containers.cloud.ibm.com:30101"},
		{name: "ROKS Private is the non -e private host", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, cluster: roks, want: "https://c113.private.eu-de.containers.cloud.ibm.com:30102"},
		{name: "ROKS VPE", distribution: controlplanev1.DistributionOpenShift, management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			cluster: roks, want: "https://roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:30102"},
		// In ca-mon after the move to port 443, the VPE URL equals the private service endpoint URL.
		{name: "ROKS ca-mon VPE after the move to 443", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, cluster: caMon,
			want: "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"},
		{name: "ROKS ca-mon Private after the move to 443", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, cluster: caMon,
			want: "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"},
		// On a private-only IKS cluster, Default and Private are the same address.
		{name: "private-only IKS Private equals Default", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointPrivate, cluster: privateOnly(iks, prvIKSSE, prvIKSSE, ""), want: prvIKSSE},
		// On a private-only ROKS cluster they are two hosts: Private is the private service endpoint on purpose.
		{name: "private-only ROKS Default is the private -e host", distribution: controlplanev1.DistributionOpenShift,
			cluster: privateOnly(roks, prvROKSControlPlane, prvROKSSE, prvROKSVPE), want: prvROKSControlPlane},
		{name: "private-only ROKS Private is the private service endpoint, not masterURL", distribution: controlplanev1.DistributionOpenShift,
			management: controlplanev1.ManagementEndpointPrivate, cluster: privateOnly(roks, prvROKSControlPlane, prvROKSSE, prvROKSVPE), want: prvROKSSE},
		{name: "private-only ROKS VPE", distribution: controlplanev1.DistributionOpenShift, management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			cluster: privateOnly(roks, prvROKSControlPlane, prvROKSSE, prvROKSVPE), want: prvROKSVPE},
		// A URL IBM has not reported yet is waited for, never replaced by another one.
		{name: "VPE not reported while masterURL is set waits", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			cluster:    with(iks, func(c *kubernetesservice.Cluster) { c.VirtualPrivateEndpointURL = "" }), wantPending: "virtualPrivateEndpointURL"},
		{name: "Private not reported waits", distribution: controlplanev1.DistributionOpenShift, management: controlplanev1.ManagementEndpointPrivate,
			cluster: with(roks, func(c *kubernetesservice.Cluster) { c.PrivateServiceEndpointURL = "" }), wantPending: "privateServiceEndpointURL"},
		{name: "deploying capture: VPE not reported", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint, cluster: deploying, wantPending: "virtualPrivateEndpointURL"},
		{name: "deploying capture: Default not reported", distribution: controlplanev1.DistributionKubernetes, cluster: deploying, wantPending: "masterURL"},
		// The selected URL gets the masterURL checks, named by its field.
		{name: "VPE URL over http is refused", distribution: controlplanev1.DistributionKubernetes,
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			cluster: with(iks, func(c *kubernetesservice.Cluster) {
				c.VirtualPrivateEndpointURL = "http://x.vpe.private.eu-de.containers.cloud.ibm.com:1"
			}),
			wantErr: `IBM virtualPrivateEndpointURL "http://x.vpe.private.eu-de.containers.cloud.ibm.com:1" of cluster iksclusterid00000001 uses scheme "http"`},
		{name: "Private URL without a port gets 443", distribution: controlplanev1.DistributionKubernetes, management: controlplanev1.ManagementEndpointPrivate,
			cluster: with(iks, func(c *kubernetesservice.Cluster) {
				c.PrivateServiceEndpointURL = "https://c111.private.eu-de.containers.cloud.ibm.com"
			}),
			want: "https://c111.private.eu-de.containers.cloud.ibm.com:443"},
		{name: "unknown management endpoint", distribution: controlplanev1.DistributionKubernetes, management: "Link", cluster: iks,
			wantErr: `unknown spec.endpoints.management "Link"`},
		{name: "unknown distribution before the endpoint", distribution: "Other", management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			cluster: iks, wantErr: `unknown distribution "Other"`},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ManagementServerURL(tc.distribution, tc.management, tc.cluster)
			var notReported *ManagementURLNotReportedError
			switch {
			case tc.wantPending != "":
				g.Expect(errors.As(err, &notReported)).To(BeTrue(), "a URL not reported yet is waited for")
				g.Expect(notReported.Field).To(Equal(tc.wantPending))
				g.Expect(notReported.ClusterID).To(Equal(tc.cluster.ID))
				g.Expect(err.Error()).To(Equal("IBM reports no " + tc.wantPending + " for cluster " + tc.cluster.ID +
					" yet; it is set once the control plane is deployed"))
				g.Expect(got).To(BeEmpty())
			case tc.wantErr != "":
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				g.Expect(errors.As(err, &notReported)).To(BeFalse(), "a URL CAPIBM cannot use is terminal, not waited for")
				g.Expect(got).To(BeEmpty())
			default:
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got).To(Equal(tc.want))
			}
		})
	}
}

func TestKubeconfigPolicy(t *testing.T) {
	g := NewWithT(t)
	policy := KubeconfigPolicy()
	g.Expect(policy.Validate()).To(Succeed())
	g.Expect(policy).To(Equal(managedkubeconfig.Policy{
		RefreshFraction:       0.85,
		SameCertificateRetry:  24 * time.Hour,
		ExpiryWarningFraction: 0.9,
		CARecheckInterval:     12 * time.Hour,
		RotationPollInterval:  time.Minute,
		AuthFailureBackoffMin: time.Minute,
		AuthFailureBackoffMax: 10 * time.Minute,
		MinRequeue:            time.Minute,
		MaxRequeue:            12 * time.Hour,
	}))
	// IBM issues a new admin certificate once 15% of its lifetime is left (confirmed by the IKS API team): for the
	// two-year certificate observed on IBM Cloud, the refresh starts about 110 days before notAfter, the warning comes
	// about 73 days before it, and about 36 daily attempts lie between the two.
	twoYears := 2 * 365 * 24 * time.Hour
	remaining := func(fraction float64) float64 { return (1 - fraction) * twoYears.Hours() / 24 }
	g.Expect(remaining(policy.RefreshFraction)).To(BeNumerically("~", 109.5, 0.01))
	g.Expect(remaining(policy.ExpiryWarningFraction)).To(BeNumerically("~", 73, 0.01))
	g.Expect((policy.ExpiryWarningFraction - policy.RefreshFraction) * twoYears.Hours() / policy.SameCertificateRetry.Hours()).
		To(BeNumerically("~", 36.5, 0.01))
	// Every step of a CA rotation that IBM works on is polled at RotationPollInterval: those steps took 33 to 50 minutes
	// on IBM Cloud (2026-11-26), so a step ends at most a minute before CAPIBM refreshes the kubeconfig for the next one.
	g.Expect(policy.RotationPollInterval).To(Equal(policy.MinRequeue))
}

func TestManagementServerURL(t *testing.T) {
	iks := loadCluster(t, "iks-getCluster-normal.json")
	roks := loadCluster(t, "roks-getCluster-normal.json")
	withURL := func(controlPlaneURL string) *kubernetesservice.Cluster {
		c := iks
		c.ControlPlaneURL = controlPlaneURL
		return &c
	}
	// privateOnly is base as IBM reports it without a public service endpoint: the URLs are the ones observed on IBM
	// Cloud for a private-only IKS 1.36 cluster (2026-11-17) and a private-only ROKS 4.22 cluster (2026-11-26), both in
	// eu-de.
	privateOnly := func(base kubernetesservice.Cluster, controlPlaneURL, privateServiceEndpointURL string) *kubernetesservice.Cluster {
		base.ControlPlaneURL = controlPlaneURL
		base.PublicServiceEndpointURL = ""
		base.PrivateServiceEndpointURL = privateServiceEndpointURL
		return &base
	}
	testCases := []struct {
		name         string
		distribution controlplanev1.Distribution
		cluster      *kubernetesservice.Cluster
		want         string
		wantErr      string
	}{
		{name: "https_host_without_port_gets_443", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.eu-de.containers.cloud.ibm.com"), want: "https://c111.eu-de.containers.cloud.ibm.com:443"},
		{name: "https_host_with_port_keeps_it", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.eu-de.containers.cloud.ibm.com:30123"), want: "https://c111.eu-de.containers.cloud.ibm.com:30123"},
		{name: "http_is_rejected", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("http://c111.eu-de.containers.cloud.ibm.com"), wantErr: `uses scheme "http"`},
		{name: "IKS live capture", distribution: controlplanev1.DistributionKubernetes, cluster: &iks, want: "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{name: "ROKS live capture", distribution: controlplanev1.DistributionOpenShift, cluster: &roks, want: "https://c113-e.eu-de.containers.cloud.ibm.com:30102"},
		// IBM can move a ROKS control plane from a NodePort to port 443 on a 4.21 to 4.22 update. The host is the
		// captured ca-mon one. The explicit :443 is the spelling observed after the move; the port-less one is the form
		// of IBM's notice and has not been observed. Both are the same server, so a switch between them is no change.
		{name: "ROKS port-443 hostname with an explicit 443 (observed)", distribution: controlplanev1.DistributionOpenShift,
			cluster: withURL("https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"), want: "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"},
		{name: "ROKS port-443 hostname without a port", distribution: controlplanev1.DistributionOpenShift,
			cluster: withURL("https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com"), want: "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"},
		{
			// On private-only IKS, masterURL is the private service endpoint URL itself.
			name: "private-only IKS uses masterURL, which is the private service endpoint URL", distribution: controlplanev1.DistributionKubernetes,
			cluster: privateOnly(iks, "https://c106.private.eu-de.containers.cloud.ibm.com:31328", "https://c106.private.eu-de.containers.cloud.ibm.com:31328"),
			want:    "https://c106.private.eu-de.containers.cloud.ibm.com:31328",
		},
		{
			// On private-only ROKS, masterURL is the private "-e" host, which serves the publicly trusted certificate
			// that CATrustFor expects; the private service endpoint URL serves the cluster's own certificate and must
			// not be chosen.
			name: "private-only ROKS uses masterURL, not the private service endpoint URL", distribution: controlplanev1.DistributionOpenShift,
			cluster: privateOnly(roks, "https://c100-e.private.eu-de.containers.cloud.ibm.com:32352", "https://c100.private.eu-de.containers.cloud.ibm.com:32352"),
			want:    "https://c100-e.private.eu-de.containers.cloud.ibm.com:32352",
		},
		{
			name: "private-only ROKS without masterURL waits for it, even with a private service endpoint URL", distribution: controlplanev1.DistributionOpenShift,
			cluster: privateOnly(roks, "", "https://c100.private.eu-de.containers.cloud.ibm.com:32352"),
			wantErr: "reports no masterURL",
		},
		{name: "trailing slash is accepted", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.eu-de.containers.cloud.ibm.com:30101/"), want: "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{name: "IPv6 host keeps its brackets", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://[fd00::1]"), want: "https://[fd00::1]:443"},
		{name: "empty control plane URL", distribution: controlplanev1.DistributionKubernetes, cluster: withURL(""), wantErr: "reports no masterURL"},
		{name: "not a URL", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111 .example:1"), wantErr: "is not a URL"},
		{name: "user information", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://admin:secret@c111.example:30101"), wantErr: "carries user information"},
		{name: "path", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.example:30101/api"), wantErr: "carries a path"},
		{name: "query", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.example:30101?x=1"), wantErr: "carries a path, a query"},
		{name: "fragment", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.example:30101#top"), wantErr: "carries a path, a query or a fragment"},
		{name: "no host", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://:30101"), wantErr: "names no host"},
		{name: "port zero", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.example:0"), wantErr: `has port "0"`},
		{name: "port too large", distribution: controlplanev1.DistributionKubernetes, cluster: withURL("https://c111.example:65536"), wantErr: `has port "65536"`},
		{name: "unknown distribution", distribution: "Other", cluster: &iks, wantErr: `unknown distribution "Other"`},
		{name: "nil cluster", distribution: controlplanev1.DistributionKubernetes, cluster: nil, wantErr: "no IBM cluster"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ManagementServerURL(tc.distribution, "", tc.cluster)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				g.Expect(got).To(BeEmpty())
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestCARotationStatusValues pins the four values of caCertRotationStatus.status that the IKS API team confirmed and
// IBM Cloud showed (2026-11-26, TestCARotationLiveSteps).
func TestCARotationStatusValues(t *testing.T) {
	g := NewWithT(t)
	g.Expect([]string{CARotationStatusCreateInProgress, CARotationStatusReadyForRotation, CARotationStatusRotating,
		CARotationStatusComplete}).To(Equal([]string{"create_in_progress", "ready_for_rotation", "rotating", "rotation_complete"}))
}

// TestCARotationStatus decides every step of a CA rotation and the values around them: whether IBM works on the step
// (the one-minute poll and KubeconfigReady Unknown), whether it holds control plane updates, and whether CAPIBM knows
// it.
func TestCARotationStatus(t *testing.T) {
	testCases := []struct {
		name           string
		status         string
		wantInProgress bool
		wantBlocks     bool
		wantKnown      bool
	}{
		// "" is every cluster that never started a CA rotation, and IBM's error path: fail-open.
		{name: "no rotation ever started (live captures)", status: loadCluster(t, "iks-getCluster-normal.json").CARotationStatus,
			wantKnown: true},
		{name: "no rotation ever started (ROKS live capture)", status: loadCluster(t, "roks-getCluster-normal.json").CARotationStatus,
			wantKnown: true},
		{name: "white space only", status: "  ", wantKnown: true},
		// The four steps.
		{name: "IBM creates the new CA", status: "create_in_progress", wantInProgress: true, wantBlocks: true, wantKnown: true},
		{name: "IBM waits for the owner's ca rotate", status: "ready_for_rotation", wantBlocks: true, wantKnown: true},
		{name: "IBM rotates to the new CA", status: "rotating", wantInProgress: true, wantBlocks: true, wantKnown: true},
		// The bug this table guards: rotation_complete stays for good, so it must neither poll nor hold.
		{name: "rotation complete, for good", status: "rotation_complete", wantKnown: true},
		{name: "surrounding white space is ignored", status: " rotating\n", wantInProgress: true, wantBlocks: true, wantKnown: true},
		// Anything else is unknown: it holds control plane updates (fail-safe) but does not poll every minute.
		{name: "an unknown value", status: "rotation_paused", wantBlocks: true},
		{name: "another case of a known value", status: "Rotation_Complete", wantBlocks: true},
		{name: "the CLI's sentence for complete is not the API value", status: "CA certificate rotation complete.", wantBlocks: true},
		{name: "the CLI's sentence for in progress is not the API value", status: "CA certificate rotation in progress.", wantBlocks: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsCARotationInProgress(tc.status)).To(Equal(tc.wantInProgress), "IsCARotationInProgress")
			g.Expect(CARotationBlocksVersionUpdate(tc.status)).To(Equal(tc.wantBlocks), "CARotationBlocksVersionUpdate")
			g.Expect(IsKnownCARotationStatus(tc.status)).To(Equal(tc.wantKnown), "IsKnownCARotationStatus")
		})
	}
}

// TestCARotationMarkerOf checks the marker of every step, with the dates IBM sets per step, and that IBM's empty answer
// after a recorded marker (its error path: the status never returns to empty once a rotation started) keeps the
// recorded marker, so that it neither refreshes the kubeconfig nor clears the annotation.
func TestCARotationMarkerOf(t *testing.T) {
	never := loadCluster(t, "iks-getCluster-normal.json")
	step := func(status, trigger, completed string) *kubernetesservice.Cluster {
		c := never
		c.CARotationStatus, c.CARotationTriggerDate, c.CARotationCompletedDate = status, trigger, completed
		return &c
	}
	const (
		created  = "ready_for_rotation|2026-11-26T01:00:00+0000|2026-11-26T01:06:00+0000"
		complete = "rotation_complete|2026-11-26T02:00:00+0000|2026-11-26T02:09:00+0000"
	)
	testCases := []struct {
		name     string
		cluster  *kubernetesservice.Cluster
		recorded string
		want     string
	}{
		{name: "never rotated, nothing recorded (live capture)", cluster: &never, want: ""},
		{name: "no cluster keeps the recorded marker", recorded: created, want: created},
		{name: "create in progress", cluster: step("create_in_progress", "2026-11-26T01:00:00+0000", ""),
			want: "create_in_progress|2026-11-26T01:00:00+0000|"},
		{name: "ready for rotation replaces the create marker", recorded: "create_in_progress|2026-11-26T01:00:00+0000|",
			cluster: step("ready_for_rotation", "2026-11-26T01:00:00+0000", "2026-11-26T01:06:00+0000"), want: created},
		{name: "rotating", recorded: created, cluster: step("rotating", "2026-11-26T02:00:00+0000", ""),
			want: "rotating|2026-11-26T02:00:00+0000|"},
		{name: "rotation complete", recorded: "rotating|2026-11-26T02:00:00+0000|",
			cluster: step("rotation_complete", "2026-11-26T02:00:00+0000", "2026-11-26T02:09:00+0000"), want: complete},
		{name: "IBM's empty error-path answer keeps the recorded marker", recorded: complete, cluster: &never, want: complete},
		{name: "a marker in the earlier status|completed form is replaced", recorded: "rotation_complete|2026-11-26T02:09:00+0000",
			cluster: step("rotation_complete", "2026-11-26T02:00:00+0000", "2026-11-26T02:09:00+0000"), want: complete},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(CARotationMarkerOf(tc.cluster, tc.recorded)).To(Equal(tc.want))
		})
	}
}

// caRotationLiveStep is one getCluster capture of a CA rotation observed on IBM Cloud on 2026-11-26 (kubernetesservice
// testdata), with what the CA rotation decision points make of it.
type caRotationLiveStep struct {
	fixture string
	// inProgress: IBM works on the step (IsCARotationInProgress: one-minute poll, CARotationInProgress).
	inProgress bool
	// blocks: the step holds control plane updates (CARotationBlocksVersionUpdate).
	blocks bool
	// marker: the kubeconfig marker of the step (CARotationMarkerOf).
	marker string
}

// caRotationLiveSteps returns the captures of the CA rotations observed on IBM Cloud on 2026-11-26 in IBM's order:
// two rotations of one IKS 1.36 cluster and one of a ROKS 4.22 cluster, with a capture while the control plane still
// reported "deployed" and one while it refreshed ("updating") where both were captured.
func caRotationLiveSteps() map[string][]caRotationLiveStep {
	const (
		iksCreate   = "create_in_progress|2026-11-26T00:18:14+0000|"
		iksReady    = "ready_for_rotation|2026-11-26T00:18:14+0000|2026-11-26T00:51:41+0000"
		iksRotating = "rotating|2026-11-26T01:07:02+0000|"
		roksCreate  = "create_in_progress|2026-11-26T00:55:26+0000|"
		roksRotate  = "rotating|2026-11-26T02:04:33+0000|"
	)
	return map[string][]caRotationLiveStep{
		"IKS": {
			{fixture: "iks-getCluster-ca-none.json"},
			{fixture: "iks-getCluster-ca-create_in_progress.json", inProgress: true, blocks: true, marker: iksCreate},
			{fixture: "iks-getCluster-ca-create_in_progress-control_plane_updating.json", inProgress: true, blocks: true, marker: iksCreate},
			{fixture: "iks-getCluster-ca-create_in_progress-newCA.json", inProgress: true, blocks: true, marker: iksCreate},
			{fixture: "iks-getCluster-ca-ready_for_rotation.json", blocks: true, marker: iksReady},
			{fixture: "iks-getCluster-ca-rotating.json", inProgress: true, blocks: true, marker: iksRotating},
			{fixture: "iks-getCluster-ca-rotating-control_plane_updating.json", inProgress: true, blocks: true, marker: iksRotating},
			{fixture: "iks-getCluster-ca-rotation_complete.json",
				marker: "rotation_complete|2026-11-26T01:07:02+0000|2026-11-26T01:40:54+0000"},
			{fixture: "iks-getCluster-ca-second_create_in_progress.json", inProgress: true, blocks: true,
				marker: "create_in_progress|2026-11-26T01:55:16+0000|"},
			{fixture: "iks-getCluster-ca-second_rotating.json", inProgress: true, blocks: true,
				marker: "rotating|2026-11-26T02:43:36+0000|"},
		},
		"ROKS": {
			{fixture: "roks-getCluster-ca-none.json"},
			{fixture: "roks-getCluster-ca-create_in_progress.json", inProgress: true, blocks: true, marker: roksCreate},
			{fixture: "roks-getCluster-ca-ready_for_rotation.json", blocks: true,
				marker: "ready_for_rotation|2026-11-26T00:55:26+0000|2026-11-26T01:45:06+0000"},
			{fixture: "roks-getCluster-ca-rotating.json", inProgress: true, blocks: true, marker: roksRotate},
			{fixture: "roks-getCluster-ca-rotating-control_plane_updating.json", inProgress: true, blocks: true, marker: roksRotate},
			{fixture: "roks-getCluster-ca-rotation_complete.json",
				marker: "rotation_complete|2026-11-26T02:04:33+0000|2026-11-26T02:46:21+0000"},
		},
	}
}

// TestCARotationLiveSteps runs the CA rotation decision points over the captures of every step of the CA rotations
// observed on IBM Cloud on 2026-11-26, in IBM's order: whether IBM works on the step, whether it holds control plane
// updates, that the control plane counts as ready while IBM refreshes it for the step (IsControlPlaneRefreshingForCA),
// and that the kubeconfig marker changes at every step, never repeats across the two rotations of one cluster, and
// stays the same within a step, so that the kubeconfig is refreshed once per step.
func TestCARotationLiveSteps(t *testing.T) {
	for flavor, steps := range caRotationLiveSteps() {
		t.Run(flavor, func(t *testing.T) {
			recorded := ""
			seen := map[string]string{}
			for _, step := range steps {
				g := NewWithT(t)
				c := loadCluster(t, step.fixture)
				g.Expect(IsKnownCARotationStatus(c.CARotationStatus)).To(BeTrue(), "%s: IBM reported only known values", step.fixture)
				g.Expect(IsCARotationInProgress(c.CARotationStatus)).To(Equal(step.inProgress), "%s: IsCARotationInProgress", step.fixture)
				g.Expect(CARotationBlocksVersionUpdate(c.CARotationStatus)).To(Equal(step.blocks), "%s: CARotationBlocksVersionUpdate", step.fixture)
				g.Expect(IsControlPlaneRefreshingForCA(&c)).To(Equal(step.inProgress), "%s: IsControlPlaneRefreshingForCA", step.fixture)
				g.Expect(IsControlPlaneReady(&c)).To(BeTrue(), "%s: the control plane stayed usable in every step", step.fixture)
				// IBM reports masterState "updating" for the refresh of a CA step, with no version change: that is no
				// control plane update, which would hold worker rollouts and report VersionUpdateInProgress for the
				// whole step.
				g.Expect(IsVersionUpdatePending(&c)).To(BeFalse(), "%s: a CA step is no control plane update", step.fixture)
				g.Expect(IsControlPlaneUnhealthy(&c)).To(BeFalse(), "%s: IBM reported the control plane healthy", step.fixture)

				marker := CARotationMarkerOf(&c, recorded)
				g.Expect(marker).To(Equal(step.marker), "%s: marker", step.fixture)
				if first, ok := seen[marker]; ok && marker != recorded {
					t.Errorf("%s: marker %q of %s comes back", step.fixture, marker, first)
				}
				if _, ok := seen[marker]; !ok {
					seen[marker] = step.fixture
				}
				recorded = marker
			}
		})
	}
}

// TestIsControlPlaneUpdatingInService pins which control planes the access steps treat as updated in service, over the
// live captures: the ROKS 4.21 -> 4.22 update in ca-mon (both phases, before and after), the IKS e2e lane's update form
// (2026-11-17 and 2026-11-18) and the CA rotation steps (IsControlPlaneReady already covers those).
func TestIsControlPlaneUpdatingInService(t *testing.T) {
	normal := loadCluster(t, "iks-getCluster-normal.json")
	iksUpdate := func(state, status string) *kubernetesservice.Cluster {
		c := withControlPlane(normal, state, status, normal.ControlPlaneURL)
		c.ControlPlaneKubeVersion, c.TargetVersion = "1.35.9_1548 --> 1.36.5_1537 (pending)", "1.36.5_1537"
		return c
	}
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    bool
	}{
		{name: "ROKS before the update: ready (live capture)", cluster: ptr.To(loadCluster(t, "roks-ca-mon-getCluster-4.21-normal.json")), want: false},
		{name: "ROKS update requested, masterState still deployed (live capture)", cluster: ptr.To(loadCluster(t, "roks-ca-mon-getCluster-update-requested.json")), want: true},
		{name: "ROKS update in progress (live capture)", cluster: ptr.To(loadCluster(t, "roks-ca-mon-getCluster-updating.json")), want: true},
		{name: "ROKS after the update: ready on the new URL (live capture)", cluster: ptr.To(loadCluster(t, "roks-ca-mon-getCluster-4.22-switched.json")), want: false},
		{name: "IKS update in progress (e2e lane form)", cluster: iksUpdate("updating", "Version update in progress."), want: true},
		{name: "IKS update requested (e2e lane form)", cluster: iksUpdate("deployed", "Version update requested."), want: true},
		{name: "a version update masterStatus without the marker", cluster: withControlPlane(normal, "deployed", "Version update requested.", normal.ControlPlaneURL), want: true},
		{name: "IKS control plane refreshing for a CA step is ready, not updating (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json")), want: false},
		{name: "ROKS control plane refreshing for a CA step is ready, not updating (live capture)", cluster: ptr.To(loadCluster(t, "roks-getCluster-ca-rotating-control_plane_updating.json")), want: false},
		{name: "a refresh outside a CA rotation (not yet verified: counts)", cluster: withControlPlane(normal, "updating", "Refresh in progress.", normal.ControlPlaneURL), want: true},
		{name: "a refresh requested outside a CA rotation (not yet verified: counts)", cluster: withControlPlane(normal, "deployed", "Refresh requested.", normal.ControlPlaneURL), want: true},
		{name: "masterState deployed alone is no update", cluster: withControlPlane(normal, "deployed", "Deploy in progress.", normal.ControlPlaneURL), want: false},
		{name: "a control plane IBM still deploys", cluster: withControlPlane(normal, "deploying", "Deploy in progress.", normal.ControlPlaneURL), want: false},
		{name: "a failed update keeps its markers but is not in service", cluster: iksUpdate("update_failed", "Update failed."), want: false},
		{name: "a canceled update", cluster: iksUpdate("update_canceled", "Update canceled."), want: false},
		// IBM may report the failure or the cancellation in the cluster state while masterState is deployed and its pending
		// markers stay; DecideControlPlaneAction reports UpgradeFailed or UpgradeCanceled then, so the control plane is
		// not in service.
		{name: "a failed update in the cluster state, markers kept", cluster: func() *kubernetesservice.Cluster {
			c := iksUpdate("deployed", "Update failed.")
			c.State = "update_failed"
			return c
		}(), want: false},
		{name: "a canceled update in the cluster state, markers kept", cluster: func() *kubernetesservice.Cluster {
			c := iksUpdate("deployed", "Update canceled.")
			c.State = "update_cancelled"
			return c
		}(), want: false},
		{name: "a canceled update in masterState with a version update masterStatus", cluster: iksUpdate("update_canceled", "Version update canceled."), want: false},
		{name: "no control plane URL: a cluster that never became ready", cluster: func() *kubernetesservice.Cluster {
			c := iksUpdate("updating", "Version update in progress.")
			c.ControlPlaneURL = ""
			return c
		}(), want: false},
		{name: "nil", cluster: nil, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(IsControlPlaneUpdatingInService(tc.cluster)).To(Equal(tc.want))
		})
	}
}

func TestIsVersionUpdatePending(t *testing.T) {
	normal := loadCluster(t, "iks-getCluster-normal.json")
	roks := loadCluster(t, "roks-getCluster-normal.json")
	with := func(c kubernetesservice.Cluster, state, controlPlane, target string) *kubernetesservice.Cluster {
		c.State, c.ControlPlaneKubeVersion, c.TargetVersion = state, controlPlane, target
		return &c
	}
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    bool
	}{
		{name: "IKS live capture: target equals control plane", cluster: &normal, want: false},
		{name: "ROKS live capture: target equals control plane", cluster: &roks, want: false},
		{name: "(pending) marker", cluster: with(normal, "normal", "1.37.1_1517 (pending)", "1.37.1_1517"), want: true},
		{name: "state updating", cluster: with(normal, "updating", "1.36.5_1537", "1.36.5_1537"), want: true},
		// The form of the IKS e2e lane on IBM Cloud (2026-11-17 and 2026-11-18) for a requested update, and the assumed form
		// of a patch IBM applies on its own (not yet verified against IBM Cloud: the marker without an arrow).
		{name: "live requested update", cluster: with(normal, "normal", "1.35.9_1548 --> 1.36.5_1537 (pending)", "1.36.5_1537"), want: true},
		{name: "assumed IBM patch form", cluster: with(normal, "normal", "1.36.5_1537 (pending)", "1.36.5_1537"), want: true},
		{name: "masterState updating while the cluster state is normal (live)", cluster: func() *kubernetesservice.Cluster {
			c := with(normal, "normal", "1.36.5_1537", "1.36.5_1537")
			c.ControlPlaneState = "updating"
			return c
		}(), want: true},
		// IBM's refresh of the control plane for a CA step (masterState updating, live captures of 2026-11-26) is no
		// control plane update; the same masterState outside a CA step still counts.
		{name: "IKS control plane refreshing for a CA step (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json")), want: false},
		{name: "IKS control plane refreshing for the CA create (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-create_in_progress-control_plane_updating.json")), want: false},
		{name: "ROKS control plane refreshing for a CA step (live capture)", cluster: ptr.To(loadCluster(t, "roks-getCluster-ca-rotating-control_plane_updating.json")), want: false},
		{name: "a refresh after a completed CA rotation counts", cluster: func() *kubernetesservice.Cluster {
			c := ptr.To(loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json"))
			c.CARotationStatus = CARotationStatusComplete
			return c
		}(), want: true},
		{name: "a version update during a CA step still counts by its marker", cluster: func() *kubernetesservice.Cluster {
			c := ptr.To(loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json"))
			c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
			return c
		}(), want: true},
		{name: "target on the next minor", cluster: with(normal, "normal", "1.36.5_1537", "1.37.1_1517"), want: true},
		{name: "target a newer fix pack (IBM patch)", cluster: with(normal, "normal", "1.36.5_1537", "1.36.6_1540"), want: true},
		{name: "target a newer build of the same patch", cluster: with(normal, "normal", "1.36.5_1537", "1.36.5_1540"), want: true},
		{name: "ROKS target a newer fix pack", cluster: with(roks, "normal", "4.21.35_1537_openshift", "4.21.40_1540_openshift"), want: true},
		{name: "target older than the control plane", cluster: with(normal, "normal", "1.36.6_1540", "1.36.5_1537"), want: false},
		{name: "target on an older minor", cluster: with(normal, "normal", "1.37.1_1517", "1.36.6_1540"), want: false},
		{name: "no target", cluster: with(normal, "normal", "1.36.5_1537", ""), want: false},
		{name: "unparseable control plane version is fail-safe", cluster: with(normal, "normal", "garbage", "1.36.5_1537"), want: true},
		{name: "empty control plane version is fail-safe", cluster: with(normal, "deploying", "", ""), want: true},
		{name: "unparseable target is fail-safe", cluster: with(normal, "normal", "1.36.5_1537", "v1.36.5"), want: true},
		{name: "minor-only target on the same minor is fail-safe", cluster: with(normal, "normal", "1.36.5_1537", "1.36"), want: true},
		{name: "nil", cluster: nil, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsVersionUpdatePending(tc.cluster)).To(Equal(tc.want))
		})
	}
}

func TestReportedKubernetesVersion(t *testing.T) {
	testCases := []struct {
		name    string
		current string
		probe   string
		rolling bool
		want    string
	}{
		{name: "empty_status_takes_the_probe", current: "", probe: "v1.36.5+IKS", rolling: false, want: "v1.36.5+IKS"},
		{name: "empty_status_takes_the_probe_while_rolling", current: "", probe: "v1.36.6+IKS", rolling: true, want: "v1.36.6+IKS"},
		{name: "rolling_new_replica_keeps_the_old_version", current: "v1.36.5+IKS", probe: "v1.36.6+IKS", rolling: true, want: "v1.36.5+IKS"},
		{name: "rolling_old_replica_keeps_the_old_version", current: "v1.36.5+IKS", probe: "v1.36.5+IKS", rolling: true, want: "v1.36.5+IKS"},
		{name: "update_done_takes_the_new_version", current: "v1.36.5+IKS", probe: "v1.36.6+IKS", rolling: false, want: "v1.36.6+IKS"},
		{name: "lower_probe_outside_a_rollout_wins", current: "v1.36.6+IKS", probe: "v1.36.5+IKS", rolling: false, want: "v1.36.5+IKS"},
		{name: "rolling_lower_probe_lowers_the_minimum", current: "v1.36.6+IKS", probe: "v1.36.5+IKS", rolling: true, want: "v1.36.5+IKS"},
		{name: "ROKS reports a Kubernetes version", current: "", probe: "v1.34.9", rolling: false, want: "v1.34.9"},
		{name: "rolling over a minor keeps the old minor", current: "v1.34.9", probe: "v1.35.2", rolling: true, want: "v1.34.9"},
		{name: "empty probe keeps the published version", current: "v1.36.5+IKS", probe: "", rolling: false, want: "v1.36.5+IKS"},
		{name: "rolling with an unparseable probe keeps the published version", current: "v1.36.5+IKS", probe: "1.36.5_1537", rolling: true, want: "v1.36.5+IKS"},
		{name: "rolling with an unparseable published version keeps it", current: "garbage", probe: "v1.36.5+IKS", rolling: true, want: "garbage"},
		{name: "not rolling replaces an unparseable published version", current: "garbage", probe: "v1.36.5+IKS", rolling: false, want: "v1.36.5+IKS"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(ReportedKubernetesVersion(tc.current, tc.probe, tc.rolling)).To(Equal(tc.want))
		})
	}

	t.Run("alternating_probes_while_rolling_never_change_status", func(t *testing.T) {
		g := NewWithT(t)
		published := "v1.36.5+IKS"
		for _, probe := range []string{"v1.36.5+IKS", "v1.36.6+IKS", "v1.36.5+IKS", "v1.36.6+IKS"} {
			published = ReportedKubernetesVersion(published, probe, true)
			g.Expect(published).To(Equal("v1.36.5+IKS"))
		}
		// IBM reports the update done: the next probe is published.
		g.Expect(ReportedKubernetesVersion(published, "v1.36.6+IKS", false)).To(Equal("v1.36.6+IKS"))
	})
}

func TestProvesOwnership(t *testing.T) {
	ibmAdmins := []string{"ibm-admins", "system:authenticated"} // the admin certificate's groups observed on IBM Cloud
	testCases := []struct {
		name   string
		result workloadprobe.Result
		want   bool
	}{
		{
			// The certificate was fetched by another IAM identity than the one CAPIBM acts as now (a key rotation
			// or a clusterctl move target). The username is never compared, so the access review alone decides.
			name:   "other_callers_certificate_with_cluster_admin_proves_ownership",
			result: workloadprobe.Result{Username: "KubeCert#<synthetic-iam-id-of-another-caller>", Groups: ibmAdmins, GitVersion: "v1.36.5+IKS", ClusterAdmin: true},
			want:   true,
		},
		{
			name:   "same_result_without_a_username_proves_ownership",
			result: workloadprobe.Result{Groups: ibmAdmins, GitVersion: "v1.36.5+IKS", ClusterAdmin: true},
			want:   true,
		},
		{
			// The ROKS 4.22 shape observed on IBM Cloud (2026-11-26): the API server reports Kubernetes 1.35, and IBM's
			// ClusterRoleBinding ibm-admin allows the review for the certificate's user, from outside IBM Cloud on the
			// public control plane and from inside the VPC on a private-only one.
			name:   "roks_admin_certificate_allowed_through_its_user_proves_ownership",
			result: workloadprobe.Result{Username: "KubeCert#<synthetic-iam-id>", Groups: ibmAdmins, GitVersion: "v1.35.8", ClusterAdmin: true},
			want:   true,
		},
		{
			// The proof reads the access review only: the ibm-admins group is not a second proof (on ROKS 4.22 no RBAC
			// binding even names it), so a cluster-admin client certificate without that group proves ownership as well.
			name:   "cluster_admin_without_the_ibm_admins_group_proves_ownership",
			result: workloadprobe.Result{Groups: []string{"system:authenticated"}, GitVersion: "v1.36.5+IKS", ClusterAdmin: true},
			want:   true,
		},
		{
			name:   "denied access review does not prove ownership even with the ibm-admins group",
			result: workloadprobe.Result{Username: "KubeCert#<synthetic-iam-id>", Groups: ibmAdmins, GitVersion: "v1.34.9", ClusterAdmin: false},
			want:   false,
		},
		{
			name:   "empty result does not prove ownership",
			result: workloadprobe.Result{},
			want:   false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(ProvesOwnership(tc.result)).To(Equal(tc.want))
		})
	}
}

func TestClusterMinimum(t *testing.T) {
	g := NewWithT(t)
	g.Expect(ClusterMinimumWorkers(controlplanev1.DistributionKubernetes)).To(Equal(1))
	g.Expect(ClusterMinimumWorkers(controlplanev1.DistributionOpenShift)).To(Equal(2))
	g.Expect(ClusterMinimumWorkers("Other")).To(Equal(2), "an unknown distribution gets the higher minimum")
	// IBM's code for a change below the minimum, observed on both flavors. The live captures that show it arrive with
	// the pool removal, where TestDisruptionCallOutcome reads them.
	g.Expect(ClusterMinimumErrorCode).To(Equal("E1437"))
	// A replace keeps the pool's size and may take the cluster below its minimum for a while (confirmed by the IKS API
	// team, 2026-11-28); TestCheckDisruption covers what CheckDisruption does with it.
	g.Expect(ClusterMinimumHoldsReplace).To(BeFalse())
	// The create minimum in total is IBM's cluster minimum: a cluster created at it can never be refused for it later.
	for _, d := range []controlplanev1.Distribution{controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift, "Other"} {
		g.Expect(MinWorkersAtCreate(d)).To(BeEquivalentTo(ClusterMinimumWorkers(d)), "distribution %s", d)
	}
}

// workersFixture holds the fields of a getWorkers capture that the assumptions read.
type workersFixture []struct {
	ID        string `json:"id"`
	PoolID    string `json:"poolID"`
	Location  string `json:"location"`
	Lifecycle struct {
		ActualState            string `json:"actualState"`
		PendingOperation       string `json:"pendingOperation"`
		ActualOperatingSystem  string `json:"actualOperatingSystem"`
		DesiredOperatingSystem string `json:"desiredOperatingSystem"`
	} `json:"lifecycle"`
	Health struct {
		State string `json:"state"`
	} `json:"health"`
	KubeVersion struct {
		Desired string `json:"desired"`
		Actual  string `json:"actual"`
		Target  string `json:"target"`
	} `json:"kubeVersion"`
}

// loadWorkers decodes a getWorkers capture into the domain type, the way kubernetesservice.ListWorkers fills it.
func loadWorkers(t *testing.T, name string) []kubernetesservice.Worker {
	t.Helper()
	data, err := os.ReadFile(fixturePath(name))
	if err != nil {
		t.Fatalf("reading fixture %s: %v", name, err)
	}
	var f workersFixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decoding fixture %s: %v", name, err)
	}
	workers := make([]kubernetesservice.Worker, 0, len(f))
	for _, w := range f {
		workers = append(workers, kubernetesservice.Worker{
			ID:                     w.ID,
			PoolID:                 w.PoolID,
			Zone:                   w.Location,
			ActualState:            w.Lifecycle.ActualState,
			PendingOperation:       w.Lifecycle.PendingOperation,
			HealthState:            w.Health.State,
			KubeVersionActual:      w.KubeVersion.Actual,
			KubeVersionTarget:      w.KubeVersion.Target,
			KubeVersionDesired:     w.KubeVersion.Desired,
			ActualOperatingSystem:  w.Lifecycle.ActualOperatingSystem,
			DesiredOperatingSystem: w.Lifecycle.DesiredOperatingSystem,
		})
	}
	return workers
}

func TestWorkerStates(t *testing.T) {
	steady := loadWorkers(t, "iks-getWorkers-normal.json")[0]
	provisioning := loadWorkers(t, "iks-getWorkers-deploying.json")[0]
	with := func(w kubernetesservice.Worker, state, pending, health string) kubernetesservice.Worker {
		w.ActualState, w.PendingOperation, w.HealthState = state, pending, health
		return w
	}
	testCases := []struct {
		name             string
		worker           kubernetesservice.Worker
		wantReady        bool
		wantTransitional bool
	}{
		{name: "steady live worker", worker: steady, wantReady: true, wantTransitional: false},
		{name: "provisioning live worker", worker: provisioning, wantReady: false, wantTransitional: true},
		{name: "deleting", worker: with(steady, "deleting", "", "normal"), wantReady: false, wantTransitional: true},
		{name: "deleted is neither", worker: with(steady, "deleted", "", ""), wantReady: false, wantTransitional: false},
		{name: "deleted with a pending operation is not transitional", worker: with(steady, "deleted", "replace", ""), wantReady: false, wantTransitional: false},
		{name: "deployed with a pending operation", worker: with(steady, "deployed", "replace", "normal"), wantReady: true, wantTransitional: true},
		{name: "deployed with health warning is not ready", worker: with(steady, "deployed", "", "warning"), wantReady: false, wantTransitional: false},
		{name: "deployed with no health yet is not ready", worker: with(steady, "deployed", "", ""), wantReady: false, wantTransitional: false},
		{name: "provision_failed is not transitional", worker: with(steady, "provision_failed", "", "critical"), wantReady: false, wantTransitional: false},
		{name: "deploy_failed is not transitional", worker: with(steady, "deploy_failed", "", "critical"), wantReady: false, wantTransitional: false},
		{name: "unknown state is not transitional", worker: with(steady, "something_new", "", ""), wantReady: false, wantTransitional: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsWorkerReady(tc.worker)).To(Equal(tc.wantReady))
			g.Expect(IsWorkerTransitional(tc.worker)).To(Equal(tc.wantTransitional))
		})
	}
	for _, state := range TransitionalWorkerStates() {
		t.Run("transitional state "+state, func(t *testing.T) {
			g := NewWithT(t)
			w := with(steady, state, "", "")
			g.Expect(IsWorkerReady(w)).To(BeFalse())
			g.Expect(IsWorkerTransitional(w)).To(BeTrue())
		})
	}
}

// TestDisruptionDecisionPoints pins the disruption decision points: the worker states, the settle and stuck timings,
// the replacement wait and the load balancer exclusion.
func TestDisruptionDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(WorkerStateDeployed).To(Equal("deployed"))
	g.Expect(WorkerStateDeleting).To(Equal("deleting"))
	g.Expect(WorkerStateDeleted).To(Equal("deleted"))
	g.Expect(ReadyWorkerHealthStates()).To(Equal([]string{"normal"}))
	g.Expect(TransitionalWorkerStates()).To(Equal([]string{"provision_pending", "provisioning", "provisioned",
		"deploying", "deleting", "reload_pending", "reloading"}))
	g.Expect(PendingOperationBlocks).To(BeTrue())
	g.Expect(DisruptionSettleDelay).To(Equal(3 * time.Minute))
	g.Expect(WorkerStuckAfter).To(Equal(60 * time.Minute))
	g.Expect(ReplacementNotCreatedAfter).To(Equal(30 * time.Minute))
	g.Expect(ExcludeFromLoadBalancersDuringDrain).To(BeTrue())
	// On IBM Cloud one replace took about 5.7 minutes and the replacement was listed after about 1.7 minutes.
	g.Expect(WorkerStuckAfter).To(BeNumerically(">", 6*time.Minute))
	g.Expect(DisruptionSettleDelay).To(BeNumerically(">", 2*time.Minute))
}

func TestProviderID(t *testing.T) {
	// The account is the CRN's "a/<account>" segment, and the result equals Node.spec.providerID, as observed on IKS
	// and ROKS. The captures are scrubbed, so the IDs below are synthetic.
	for _, flavor := range []string{"iks", "roks"} {
		t.Run(flavor, func(t *testing.T) {
			g := NewWithT(t)
			cluster := loadCluster(t, flavor+"-getCluster-normal.json")
			workers := loadWorkers(t, flavor+"-getWorkers-normal.json")
			g.Expect(workers).NotTo(BeEmpty())
			segments := strings.Split(cluster.CRN, ":")
			account := strings.TrimPrefix(segments[6], "a/")
			got := ProviderID(account, cluster.ID, workers[0].ID)
			g.Expect(got).To(Equal("ibm://" + account + "///" + cluster.ID + "/" + workers[0].ID))
			g.Expect(got).To(MatchRegexp(`^ibm://[0-9a-f]{32}///[a-z0-9]{20}/kube-[a-z0-9]{20}-[a-z0-9-]+-[0-9a-f]{8}$`))
		})
	}
	NewWithT(t).Expect(ProviderID("<account-id>", "c0abcdefghijklmnopqr", "kube-c0abcdefghijklmnopqr-pool-default-00000001")).
		To(Equal("ibm://<account-id>///c0abcdefghijklmnopqr/kube-c0abcdefghijklmnopqr-pool-default-00000001"))
}

// TestPoolDecisionPoints pins the pool decision points AllowZeroReplicaPools and PoolNameReleasedStates.
func TestPoolDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(AllowZeroReplicaPools).To(BeFalse())
	g.Expect(PoolNameReleasedStates()).To(Equal([]string{"deleting", "deleted"}))
}

func TestWorkerHasNewerFixPack(t *testing.T) {
	steady := loadWorkers(t, "iks-getWorkers-normal.json")[0]
	roks := loadWorkers(t, "roks-getWorkers-normal.json")[0]
	with := func(w kubernetesservice.Worker, actual, target string) kubernetesservice.Worker {
		w.KubeVersionActual, w.KubeVersionTarget = actual, target
		return w
	}
	testCases := []struct {
		name   string
		worker kubernetesservice.Worker
		want   bool
	}{
		{name: "IKS live capture: target equals actual", worker: steady, want: false},
		{name: "ROKS live capture: target equals actual", worker: roks, want: false},
		{name: "newer build of the same patch", worker: with(steady, "1.36.5_1540", "1.36.5_1545"), want: true},
		{name: "newer patch", worker: with(steady, "1.36.5_1540", "1.36.6_1541"), want: true},
		{name: "ROKS newer fix pack", worker: with(roks, "4.21.40_1540_openshift", "4.21.41_1545_openshift"), want: true},
		{name: "IBM targets an older fix pack: still another fix pack", worker: with(steady, "1.36.6_1541", "1.36.5_1540"), want: true},
		{name: "provisioning worker without an actual version", worker: with(steady, "", "1.36.5_1540"), want: false},
		{name: "no target", worker: with(steady, "1.36.5_1540", ""), want: false},
		{name: "target on the next minor is not a fix pack", worker: with(steady, "1.35.9_1530", "1.36.5_1540"), want: false},
		{name: "unparseable actual", worker: with(steady, "v1.36.5", "1.36.5_1540"), want: false},
		{name: "unparseable target", worker: with(steady, "1.36.5_1540", "latest"), want: false},
		{name: "minor-only target names no fix pack", worker: with(steady, "1.36.5_1540", "1.36"), want: false},
		{name: "OpenShift target for a Kubernetes worker", worker: with(steady, "1.36.5_1540", "1.36.5_1540_openshift"), want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(WorkerHasNewerFixPack(tc.worker)).To(Equal(tc.want))
		})
	}
}

func TestPoolMutationAllowed(t *testing.T) {
	all := []PoolOperation{PoolOperationCreate, PoolOperationGrow, PoolOperationShrink, PoolOperationReplace, PoolOperationRemove,
		PoolOperationSetOperatingSystem}
	testCases := []struct {
		name    string
		state   string
		allowed []PoolOperation
	}{
		// Confirmed by the IKS API team: worker operations are safe in every state except unsupported and scaled_down.
		{name: "unsupported_blocks_every_mutation", state: "unsupported", allowed: nil},
		{name: "scaled_down_blocks_every_mutation", state: "scaled_down", allowed: nil},
		{name: "unavailable allows everything", state: "unavailable", allowed: all},
		{name: "updating allows everything", state: "updating", allowed: all},
		{name: "update_failed allows everything", state: "update_failed", allowed: all},
		{name: "critical allows everything", state: "critical", allowed: all},
		{name: "normal allows everything", state: "normal", allowed: all},
		{name: "deployed allows everything", state: "deployed", allowed: all},
		{name: "pending allows everything", state: "pending", allowed: all},
		{name: "warning allows everything", state: "warning", allowed: all},
		{name: "update_canceled allows everything", state: "update_canceled", allowed: all},
		{name: "an unknown state allows everything (forward compatible)", state: "something_new", allowed: all},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			for _, op := range all {
				want := false
				for _, allowed := range tc.allowed {
					want = want || allowed == op
				}
				g.Expect(PoolMutationAllowed(tc.state, op)).To(Equal(want), "operation %s in state %s", op, tc.state)
			}
		})
	}
	NewWithT(t).Expect(PoolMutationAllowed("normal", "Reboot")).To(BeFalse(), "an unknown operation is never allowed")
}

// TestScaleDownDecisionPoint pins how a scale-down ends: the resize to the size the zones hold, inside the operation
// (ScaleDownSettleResize). PlanChosenRemoval tests what it does.
func TestScaleDownDecisionPoint(t *testing.T) {
	NewWithT(t).Expect(ScaleDownSettleResize).To(BeTrue())
}

func TestUpdateRequestVersion(t *testing.T) {
	g := NewWithT(t)
	g.Expect(UpdateRequestVersion(controlplanev1.DistributionKubernetes, ibmversion.Minor{Major: 1, Minor: 37})).To(Equal("1.37"))
	g.Expect(UpdateRequestVersion(controlplanev1.DistributionOpenShift, ibmversion.Minor{Major: 4, Minor: 22})).To(Equal("4.22_openshift"))
	// A new major, which IBM's upgrade path lists after OpenShift 4.22, takes the same minor-only form (confirmed by the
	// IKS API team, 2026-11-28).
	g.Expect(UpdateRequestVersion(controlplanev1.DistributionOpenShift, ibmversion.Minor{Major: 5, Minor: 0})).To(Equal("5.0_openshift"))
	g.Expect(UpdateRequestVersion("Other", ibmversion.Minor{Major: 1, Minor: 37})).To(BeEmpty(), "an unknown distribution sends nothing")
}

// TestMinorsApart pins IBM's count of minors, which the worker skew rule uses: within one major the difference of the
// minors, and across OpenShift's major OpenShift 5.0 in the place of 4.23, one minor above 4.22 (confirmed by the IKS
// API team, 2026-11-28). The rows between 4.23 or a later OpenShift 4 minor and OpenShift 5 pin CAPIBM's default, not
// yet verified against IBM Cloud (MinorsApart names the fallback). A count across a major IBM has not placed is
// refused, never guessed.
func TestMinorsApart(t *testing.T) {
	minor := func(major, minor int) ibmversion.Minor { return ibmversion.Minor{Major: major, Minor: minor} }
	testCases := []struct {
		name     string
		d        controlplanev1.Distribution
		from, to ibmversion.Minor
		want     int
		wantOK   bool
	}{
		{name: "IKS within its major", d: controlplanev1.DistributionKubernetes, from: minor(1, 35), to: minor(1, 37),
			want: 2, wantOK: true},
		{name: "the same minor", d: controlplanev1.DistributionKubernetes, from: minor(1, 37), to: minor(1, 37), wantOK: true},
		{name: "downwards is negative", d: controlplanev1.DistributionKubernetes, from: minor(1, 37), to: minor(1, 36),
			want: -1, wantOK: true},
		{name: "ROKS within OpenShift 4", d: controlplanev1.DistributionOpenShift, from: minor(4, 21), to: minor(4, 23),
			want: 2, wantOK: true},
		{name: "ROKS within OpenShift 5", d: controlplanev1.DistributionOpenShift, from: minor(5, 0), to: minor(5, 2),
			want: 2, wantOK: true},
		{name: "4.22 to 5.0 is one minor, as 4.22 to 4.23 is", d: controlplanev1.DistributionOpenShift, from: minor(4, 22),
			to: minor(5, 0), want: 1, wantOK: true},
		{name: "4.22 to 5.1 is two minors", d: controlplanev1.DistributionOpenShift, from: minor(4, 22), to: minor(5, 1),
			want: 2, wantOK: true},
		{name: "4.21 to 5.0 is two minors", d: controlplanev1.DistributionOpenShift, from: minor(4, 21), to: minor(5, 0),
			want: 2, wantOK: true},
		// CAPIBM's default, not yet verified against IBM Cloud.
		{name: "4.23 and 5.0 stand at the same place (default)", d: controlplanev1.DistributionOpenShift,
			from: minor(4, 23), to: minor(5, 0), want: 0, wantOK: true},
		{name: "4.23 to 5.1 is one minor (default)", d: controlplanev1.DistributionOpenShift, from: minor(4, 23),
			to: minor(5, 1), want: 1, wantOK: true},
		{name: "4.24 stands where 5.1 does (default)", d: controlplanev1.DistributionOpenShift, from: minor(4, 24),
			to: minor(5, 1), want: 0, wantOK: true},
		{name: "5.0 down to 4.22 is negative", d: controlplanev1.DistributionOpenShift, from: minor(5, 0), to: minor(4, 22),
			want: -1, wantOK: true},
		{name: "OpenShift 6 has no place yet", d: controlplanev1.DistributionOpenShift, from: minor(5, 9), to: minor(6, 0)},
		{name: "OpenShift 3 has no place", d: controlplanev1.DistributionOpenShift, from: minor(3, 11), to: minor(4, 1)},
		{name: "Kubernetes has no count across a major", d: controlplanev1.DistributionKubernetes, from: minor(1, 40),
			to: minor(2, 0)},
		{name: "OpenShift numbers under another distribution are not placed", d: controlplanev1.DistributionKubernetes,
			from: minor(4, 22), to: minor(5, 0)},
		{name: "an unknown distribution counts within one major only", d: "Other", from: minor(4, 22), to: minor(5, 0)},
		{name: "an unknown distribution within one major", d: "Other", from: minor(4, 21), to: minor(4, 22), want: 1,
			wantOK: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, ok := MinorsApart(tc.d, tc.from, tc.to)
			g.Expect(ok).To(Equal(tc.wantOK))
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestControlPlaneAcceptsUpdate checks in which control plane states CAPIBM sends updateMaster: not while IBM refreshes
// the control plane, over the captures of the CA rotations observed on IBM Cloud on 2026-11-26, during which IBM
// refreshed the control plane (masterState "updating") and refused updateMaster with Ef9cc, and not while IBM still
// deploys it; every other state leaves the answer to IBM.
func TestControlPlaneAcceptsUpdate(t *testing.T) {
	normal := loadCluster(t, "iks-getCluster-normal.json")
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    bool
	}{
		{name: "a deployed control plane (live capture)", cluster: &normal, want: true},
		{name: "IKS refresh requested, still deployed (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-create_in_progress.json")), want: true},
		{name: "IKS control plane refreshing (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-create_in_progress-control_plane_updating.json")), want: false},
		{name: "IKS ready for rotation (live capture)", cluster: ptr.To(loadCluster(t, "iks-getCluster-ca-ready_for_rotation.json")), want: true},
		{name: "ROKS control plane refreshing (live capture)", cluster: ptr.To(loadCluster(t, "roks-getCluster-ca-rotating-control_plane_updating.json")), want: false},
		{name: "a control plane still deploying", cluster: withControlPlane(normal, "deploying", "Deploy in progress.", ""), want: false},
		{name: "a canceled update is requested again once its cause is fixed", cluster: withControlPlane(normal, "update_canceled", "Update canceled.", normal.ControlPlaneURL), want: true},
		{name: "a masterState CAPIBM does not know leaves the answer to IBM", cluster: withControlPlane(normal, "update_failed", "", normal.ControlPlaneURL), want: true},
		{name: "a masterState IBM does not report leaves the answer to IBM", cluster: withControlPlane(normal, "", "", normal.ControlPlaneURL), want: true},
		{name: "nil", cluster: nil, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(ControlPlaneAcceptsUpdate(tc.cluster)).To(Equal(tc.want))
		})
	}
}

// TestVersionUpdateDecisionPoints pins the control plane update decision points: the pending grace, the resend time of
// a refused or canceled request, and the cluster states that block an update.
func TestVersionUpdateDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(VersionUpdatePendingGrace).To(Equal(5 * time.Minute))
	g.Expect(VersionUpdateResendAfter).To(Equal(time.Hour))
	blocked := VersionUpdateBlockedStates()
	g.Expect(blocked).To(ConsistOf("requested", "deploying", "updating", "unavailable", "deleting", "deleted",
		"aborted", "delete_failed", "deploy_failed", "create_failed"))
	// IBM accepts an update in these states (scaled_down: confirmed by the IKS API team, 2026-11-23; warning and
	// critical: confirmed by the IKS API team, 2026-11-28, they do not prohibit state transitions), so they never block;
	// the failed and canceled states are decided before the blocked ones.
	g.Expect(blocked).NotTo(ContainElements("unsupported", "update_canceled", "scaled_down", "update_failed", "normal",
		"warning", "critical", "pending", "deployed"))
}

// TestIsVersionUpdateFailed pins the broad detection of a failed control plane update: the state IBM reports it as is
// not known, so update_failed counts in the cluster state and in masterState, and deploy_failed in masterState.
func TestIsVersionUpdateFailed(t *testing.T) {
	normal := loadCluster(t, "iks-getCluster-normal.json")
	with := func(state, controlPlaneState string) *kubernetesservice.Cluster {
		c := normal
		c.State, c.ControlPlaneState = state, controlPlaneState
		return &c
	}
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    string
	}{
		{name: "live capture is not failed", cluster: &normal},
		{name: "cluster state update_failed", cluster: with("update_failed", "deployed"), want: "cluster state update_failed"},
		{name: "cluster state in IBM's display case", cluster: with("Update_failed", "deployed"), want: "cluster state Update_failed"},
		{name: "masterState update_failed", cluster: with("normal", "update_failed"), want: "masterState update_failed"},
		{name: "masterState deploy_failed", cluster: with("normal", "deploy_failed"), want: "masterState deploy_failed"},
		{name: "masterState updating is not failed", cluster: with("normal", "updating")},
		{name: "cluster state deploy_failed is the create failure, not this", cluster: with("deploy_failed", "deployed")},
		{name: "update_canceled is not failed", cluster: with("update_canceled", "deployed")},
		{name: "nil", cluster: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, failed := IsVersionUpdateFailed(tc.cluster)
			g.Expect(failed).To(Equal(tc.want != ""))
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestIsVersionUpdateCanceled pins the detection of a canceled control plane update: both spellings, either field, any
// case.
func TestIsVersionUpdateCanceled(t *testing.T) {
	normal := loadCluster(t, "iks-getCluster-normal.json")
	with := func(state, controlPlaneState string) *kubernetesservice.Cluster {
		c := normal
		c.State, c.ControlPlaneState = state, controlPlaneState
		return &c
	}
	testCases := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    string
	}{
		{name: "live capture is not canceled", cluster: &normal},
		{name: "cluster state update_canceled", cluster: with("update_canceled", "deployed"), want: "cluster state update_canceled"},
		{name: "British spelling as the IKS API team wrote it", cluster: with("Update_cancelled", "deployed"),
			want: "cluster state Update_cancelled"},
		{name: "masterState update_canceled", cluster: with("normal", "update_canceled"), want: "masterState update_canceled"},
		{name: "masterState update_cancelled", cluster: with("normal", "update_cancelled"), want: "masterState update_cancelled"},
		{name: "update_failed is not canceled", cluster: with("update_failed", "deployed")},
		{name: "nil", cluster: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, canceled := IsVersionUpdateCanceled(tc.cluster)
			g.Expect(canceled).To(Equal(tc.want != ""))
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

// TestRolloutDecisionPoints pins the rollout decision points: how long IBM's own replace drain honours budgets, what
// IBM's replace and resize give a worker below the control plane's minor, and the surge path's switches.
func TestRolloutDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(IBMReplaceDrainForcesAfter).To(Equal(60 * time.Second))
	g.Expect(ReplaceWithUpdateLandsOnControlPlaneMinor).To(BeTrue(), "confirmed by the IKS API team, 2026-11-27")
	g.Expect(ResizeAddsWorkersOnControlPlaneMinor).To(BeTrue(), "observed on IBM Cloud, 2026-11-27")
	g.Expect(SurgeSupported).To(BeTrue(), "the surge path of spec.rollout.strategy; observed on IBM Cloud, 2026-11-29")
	g.Expect(WorkerIDOrderIsAge).To(BeTrue(), "IBM documents it; observed on IBM Cloud, 2026-11-26 and 2026-11-29")
	g.Expect(SurgeDuringCARotation).To(BeTrue(), "observed on IBM Cloud, 2026-11-29: resizes and removals by name during every step of a CA rotation")
	g.Expect(RemoveWorkerTakesFailedWorkers).To(BeTrue(), "not yet verified against IBM Cloud for a failed worker")
	g.Expect(ConcurrentReplacesAllowed).To(BeTrue(), "observed on IBM Cloud, 2026-11-29: two concurrent replaceWorker calls on one pool")
}

// TestOperatingSystemDecisionPoints pins the decision points of a change of a pool's operating system.
func TestOperatingSystemDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(OperatingSystemUpdatePendingGrace).To(Equal(15 * time.Minute))
	g.Expect(OperatingSystemUpdateResendAfter).To(Equal(time.Hour))
	g.Expect(OperatingSystemUpdateResendAfter).To(BeNumerically(">", OperatingSystemUpdatePendingGrace),
		"a refused request waits longer than one whose answer was lost")
}

func TestWorkerRunsOtherOperatingSystem(t *testing.T) {
	steady := loadWorkers(t, "iks-getWorkers-normal.json")[0]
	roksPending := loadWorkers(t, "roks-getWorkers-deployed.json")[0]
	withOS := func(w kubernetesservice.Worker, actual string) kubernetesservice.Worker {
		w.ActualOperatingSystem = actual
		return w
	}
	deleted := withOS(steady, "UBUNTU_20_64")
	deleted.ActualState = WorkerStateDeleted
	testCases := []struct {
		name   string
		worker kubernetesservice.Worker
		poolOS string
		want   bool
	}{
		{name: "a captured IKS worker runs its pool's operating system", worker: steady, poolOS: "UBUNTU_24_64"},
		{name: "a captured ROKS worker runs its pool's operating system",
			worker: loadWorkers(t, "roks-getWorkers-normal.json")[0], poolOS: "RHCOS"},
		{name: "a worker that runs another operating system than its pool", worker: withOS(steady, "UBUNTU_20_64"),
			poolOS: "UBUNTU_24_64", want: true},
		{name: "letter case aside", worker: withOS(steady, "ubuntu_24_64"), poolOS: "UBUNTU_24_64"},
		{name: "a captured ROKS worker that reports no operating system yet", worker: roksPending, poolOS: "RHEL_9_64"},
		{name: "a pool for which IBM reports no operating system", worker: withOS(steady, "UBUNTU_20_64"), poolOS: ""},
		{name: "a deleted worker", worker: deleted, poolOS: "UBUNTU_24_64"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(WorkerRunsOtherOperatingSystem(tc.worker, tc.poolOS)).To(Equal(tc.want))
		})
	}
}
