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
)

// The tests of this file pin every value of assumptions.go to its source, so that switching a decision point after a
// live check is a deliberate one-line change that also changes a test.

// TestAssumptionsCiteTheirSource enforces the rule of assumptions.go that every top-level declaration says where its
// value comes from: observed on IBM Cloud, not yet verified against IBM Cloud, or CAPI parity.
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
	marker := regexp.MustCompile(`[Oo]bserved on IBM Cloud|[Nn]ot yet verified against IBM Cloud|CAPI parity`)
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
		Status string `json:"status"`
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
	g.Expect(AdoptByEndpointMatch).To(BeFalse())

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

func TestMinWorkersPerZoneAtCreate(t *testing.T) {
	g := NewWithT(t)
	g.Expect(MinWorkersPerZoneAtCreate(controlplanev1.DistributionKubernetes)).To(BeEquivalentTo(1))
	g.Expect(MinWorkersPerZoneAtCreate(controlplanev1.DistributionOpenShift)).To(BeEquivalentTo(2))
	g.Expect(MinWorkersPerZoneAtCreate("Other")).To(BeEquivalentTo(2), "an unknown distribution gets the stricter value")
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
	g.Expect(InitialWorkerPoolName).To(Equal("default"))
	g.Expect(ROKSWorkerOperatingSystem).To(BeEmpty())
	g.Expect(ClearIntentErrorCodes()).To(Equal([]string{"E0007", "A0656"}))
	g.Expect(ClearIntentStatusCodes()).To(Equal([]int{400, 401, 403, 422}))
}

// withControlPlane returns a copy of c with the given control plane state, status and URL.
func withControlPlane(c kubernetesservice.Cluster, state, status, url string) *kubernetesservice.Cluster {
	c.ControlPlaneState, c.ControlPlaneStatus, c.ControlPlaneURL = state, status, url
	return &c
}

// TestDeleteDecisionPoints pins the delete decision point, DeleteReissueAfter.
func TestDeleteDecisionPoints(t *testing.T) {
	g := NewWithT(t)
	g.Expect(DeleteReissueAfter).To(Equal(10 * time.Minute))
	// IBM was observed to report 404 about 5 minutes after the DELETE, so a re-issue never races the normal deletion.
	g.Expect(DeleteReissueAfter).To(BeNumerically(">", 5*time.Minute))
}
