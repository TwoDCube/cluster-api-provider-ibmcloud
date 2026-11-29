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
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// The tests of the CA rotation requests' assumptions (assumptions.go, "CA rotation") live in a file of their own, so
// that they come with the slice that adds those assumptions without anchoring on the tests of later slices in
// assumptions_test.go.

// TestParseCARotationDate pins the layout of caCertRotationStatus's dates as IBM returned them on 2026-11-26 (every date
// of the captures parses, in UTC), and that a date in another layout is an error that names the value: DecideCARotation
// sends nothing on a date it cannot read.
func TestParseCARotationDate(t *testing.T) {
	g := NewWithT(t)
	for _, name := range []string{"iks-getCluster-ca-create_in_progress.json", "iks-getCluster-ca-ready_for_rotation.json",
		"iks-getCluster-ca-rotating.json", "iks-getCluster-ca-rotation_complete.json", "roks-getCluster-ca-ready_for_rotation.json",
		"roks-getCluster-ca-rotation_complete.json"} {
		c := loadCluster(t, name)
		for field, value := range map[string]string{"actionTriggerDate": c.CARotationTriggerDate, "actionCompletedDate": c.CARotationCompletedDate} {
			if value == "" {
				continue
			}
			parsed, err := ParseCARotationDate(field, value)
			g.Expect(err).NotTo(HaveOccurred(), "%s %s", name, field)
			g.Expect(parsed.Location()).To(Equal(time.UTC))
		}
	}
	parsed, err := ParseCARotationDate("actionTriggerDate", " 2026-11-26T00:18:14+0000 ")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(parsed).To(Equal(time.Date(2026, 11, 26, 0, 18, 14, 0, time.UTC)))
	_, err = ParseCARotationDate("actionCompletedDate", "2026-11-26T00:18:14Z")
	g.Expect(err).To(MatchError(ContainSubstring(`caCertRotationStatus.actionCompletedDate "2026-11-26T00:18:14Z" does not have the observed layout`)))
	_, err = ParseCARotationDate("actionCompletedDate", "")
	g.Expect(err).To(HaveOccurred())
}

// TestCARotationReplaceWorkersCutoff pins the cutoff of the worker replacement: the end of IBM's create step
// (actionCompletedDate at ready_for_rotation), from the IKS and ROKS captures, and that it exists in no other step. IBM's
// Effc1 check counted a worker created during the create step, after actionTriggerDate (observed on IBM Cloud
// 2026-11-29), so the start of the step would leave such a worker unreplaced and the rotation waiting for good.
func TestCARotationReplaceWorkersCutoff(t *testing.T) {
	g := NewWithT(t)
	iks := loadCluster(t, "iks-getCluster-ca-ready_for_rotation.json")
	cutoff, err := CARotationReplaceWorkersCutoff(&iks)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cutoff).To(Equal(time.Date(2026, 11, 26, 0, 51, 41, 0, time.UTC)), "IKS: the create step ended at 00:51:41Z; "+
		"it began at 00:18:14Z")
	roks := loadCluster(t, "roks-getCluster-ca-ready_for_rotation.json")
	cutoff, err = CARotationReplaceWorkersCutoff(&roks)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cutoff).To(Equal(time.Date(2026, 11, 26, 1, 45, 6, 0, time.UTC)), "ROKS: the create step ended at 01:45:06Z; "+
		"it began at 00:55:26Z")

	unreadable := iks
	unreadable.CARotationCompletedDate = "soon"
	_, err = CARotationReplaceWorkersCutoff(&unreadable)
	g.Expect(err).To(MatchError(ContainSubstring(`actionCompletedDate "soon"`)), "a date CAPIBM cannot read sets no cutoff")

	for _, name := range []string{"iks-getCluster-ca-none.json", "iks-getCluster-ca-create_in_progress.json",
		"iks-getCluster-ca-rotating.json", "iks-getCluster-ca-rotation_complete.json"} {
		c := loadCluster(t, name)
		_, err := CARotationReplaceWorkersCutoff(&c)
		g.Expect(err).To(MatchError(ContainSubstring("exists only in ready_for_rotation")), name)
	}
	_, err = CARotationReplaceWorkersCutoff(nil)
	g.Expect(err).To(HaveOccurred())
}

// TestCARotationRequestAllowed pins when CAPIBM sends a CA request: the control plane deployed, or updating for a patch
// IBM applies on its own (H8), and a cluster state in which a control plane update would be sent, warning and critical
// included (H9). The live captures at the two moments CAPIBM sends one (before the create, and at ready_for_rotation)
// are allowed; IBM's refresh of the control plane during a step, an update that is not a patch, and the states that
// hold control plane updates are not.
func TestCARotationRequestAllowed(t *testing.T) {
	for _, name := range []string{"iks-getCluster-ca-none.json", "iks-getCluster-ca-ready_for_rotation.json",
		"iks-getCluster-ca-rotation_complete.json", "roks-getCluster-ca-none.json", "roks-getCluster-ca-ready_for_rotation.json"} {
		t.Run(name, func(t *testing.T) {
			c := loadCluster(t, name)
			allowed, why := CARotationRequestAllowed(&c)
			NewWithT(t).Expect(allowed).To(BeTrue(), why)
		})
	}
	// D-dca-11: the control plane update's state rule, not "normal" alone. IBM reports warning for clusters with few
	// workers per zone or without a public gateway, and an ingress warning must never block a CA rotation.
	// H9, Confirmed by the IKS API team (2026-11-28): warning and critical do not prohibit state transitions. scaled_down
	// is still unknown and keeps the behaviour it had (allowed, as for a control plane update).
	for _, state := range []string{"warning", "critical", "pending", "unsupported", "normal", "scaled_down"} {
		t.Run("state "+state+" with the control plane deployed", func(t *testing.T) {
			c := kubernetesservice.Cluster{State: state, ControlPlaneState: "deployed"}
			allowed, why := CARotationRequestAllowed(&c)
			NewWithT(t).Expect(allowed).To(BeTrue(), why)
		})
	}
	refused := []struct {
		name string
		c    kubernetesservice.Cluster
		want string
	}{
		{name: "IBM refreshes the control plane", c: loadCluster(t, "iks-getCluster-ca-rotating-control_plane_updating.json"), want: "masterState updating"},
		{name: "IBM still deploys the control plane", c: kubernetesservice.Cluster{State: "deploying", ControlPlaneState: "deploying"}, want: "masterState deploying"},
		{name: "a cluster state that holds control plane updates", c: kubernetesservice.Cluster{State: "unavailable", ControlPlaneState: "deployed"}, want: "state unavailable"},
		{name: "a minor update IBM applies", c: kubernetesservice.Cluster{State: "normal", ControlPlaneState: "updating",
			ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)", TargetVersion: "1.37.1_1549"}, want: "masterState updating"},
		{name: "an update IBM shows without a target", c: kubernetesservice.Cluster{State: "updating", ControlPlaneState: "updating",
			ControlPlaneKubeVersion: "1.36.5_1537"}, want: "masterState updating"},
		{name: "a patch in a cluster state that holds control plane updates", c: kubernetesservice.Cluster{State: "deploying",
			ControlPlaneState: "updating", ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.6_1541"}, want: "state deploying"},
		{name: "no masterState reported", c: kubernetesservice.Cluster{State: "normal"}, want: "masterState not reported"},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			c := tc.c
			allowed, why := CARotationRequestAllowed(&c)
			g.Expect(allowed).To(BeFalse())
			g.Expect(why).To(Equal(tc.want))
		})
	}
	// H8, Confirmed by the IKS API team (2026-11-28): IBM applies control plane patches during a CA rotation, so a patch
	// IBM applies on its own holds no CA request, whether IBM reports it in masterState or in the cluster state.
	for name, c := range map[string]kubernetesservice.Cluster{
		"a patch in masterState": {State: "normal", ControlPlaneState: "updating", ControlPlaneKubeVersion: "1.36.5_1537",
			TargetVersion: "1.36.6_1541"},
		"a patch in the cluster state": {State: "updating", ControlPlaneState: "updating", ControlPlaneKubeVersion: "1.36.5_1537 --> 1.36.6_1541 (pending)"},
		"a patch queued with the control plane deployed": {State: "normal", ControlPlaneState: "deployed", ControlPlaneKubeVersion: "1.36.5_1537",
			TargetVersion: "1.36.6_1541"},
	} {
		t.Run(name, func(t *testing.T) {
			allowed, why := CARotationRequestAllowed(&c)
			NewWithT(t).Expect(allowed).To(BeTrue(), why)
		})
	}
	allowed, _ := CARotationRequestAllowed(nil)
	NewWithT(t).Expect(allowed).To(BeFalse())
}

// TestIsControlPlanePatchUpdate pins what counts as a patch IBM applies on its own (H8): a target IBM names, newer than
// the version the control plane runs and on its minor, in targetVersion or in the arrow form of masterKubeVersion. Any
// other update, and anything CAPIBM cannot read, is no patch (fail safe: it holds as a minor update would).
func TestIsControlPlanePatchUpdate(t *testing.T) {
	testCases := []struct {
		name string
		c    *kubernetesservice.Cluster
		want bool
	}{
		{name: "a newer fix pack of the minor in targetVersion", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537",
			TargetVersion: "1.36.6_1541"}, want: true},
		{name: "a newer build of the patch", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.5_1540"},
			want: true},
		{name: "the arrow form on the minor", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537 --> 1.36.6_1541 (pending)"},
			want: true},
		{name: "an OpenShift patch", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "4.22.16_1526_openshift",
			TargetVersion: "4.22.18_1530_openshift"}, want: true},
		{name: "a minor update in targetVersion", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.37.1_1549"}},
		{name: "a minor update in the arrow form", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)",
			TargetVersion: "1.37.1_1549"}},
		{name: "the arrow form wins over a patch in targetVersion", c: &kubernetesservice.Cluster{
			ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)", TargetVersion: "1.36.6_1541"}},
		{name: "nothing newer: a refresh", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.5_1537"}},
		{name: "no target", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537 (pending)"}},
		{name: "a target that does not parse", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.6"}},
		{name: "a version that does not parse", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "garbage", TargetVersion: "1.36.6_1541"}},
		{name: "a minor-only target", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36"}},
		{name: "no cluster", c: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(IsControlPlanePatchUpdate(tc.c)).To(Equal(tc.want))
		})
	}
}

// TestIsControlPlaneMinorUpdate pins which control plane update CAPIBM knows to be a minor update (H8: IBM denies them
// during a CA rotation, so the start of a rotation names that refusal): a target on another minor, in the arrow form or
// in targetVersion. A patch, a refresh without a newer target, an update without a target and a target CAPIBM cannot
// read are not known to be one; the last two hold the rotation all the same (fail safe).
func TestIsControlPlaneMinorUpdate(t *testing.T) {
	testCases := []struct {
		name string
		c    *kubernetesservice.Cluster
		want bool
	}{
		{name: "a minor update in targetVersion", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.37.1_1549"},
			want: true},
		{name: "a minor update in the arrow form", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)",
			TargetVersion: "1.37.1_1549"}, want: true},
		{name: "the arrow form wins over a patch in targetVersion", c: &kubernetesservice.Cluster{
			ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)", TargetVersion: "1.36.6_1541"}, want: true},
		{name: "an OpenShift minor across the major", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "4.22.16_1526_openshift",
			TargetVersion: "5.0.1_1540_openshift"}, want: true},
		{name: "a patch is no minor update", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.6_1541"}},
		{name: "a refresh is no minor update", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.5_1537"}},
		{name: "no target", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537 (pending)"}},
		{name: "a target that does not parse", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "next"}},
		{name: "a version that does not parse", c: &kubernetesservice.Cluster{ControlPlaneKubeVersion: "garbage", TargetVersion: "1.37.1_1549"}},
		{name: "no cluster", c: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(IsControlPlaneMinorUpdate(tc.c)).To(Equal(tc.want))
			if tc.want {
				g.Expect(IsControlPlanePatchUpdate(tc.c)).To(BeFalse(), "a minor update is never a patch")
			}
		})
	}
}

// TestCARotationMaxListedWorkers pins how many worker IDs the CA rotation's record holds: twice the 500 worker nodes IBM
// documents per cluster, and exactly the API's MaxItems of status.certificateAuthority.rotation.workers.ids in the
// generated CRD, so that the constant and the schema cannot drift apart (a listing the constant allows but the schema
// refuses would fail every status write of the rotation).
func TestCARotationMaxListedWorkers(t *testing.T) {
	g := NewWithT(t)
	g.Expect(CARotationMaxListedWorkers).To(Equal(1000))

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "config", "crd", "bases",
		"controlplane.cluster.x-k8s.io_ibmcloudmanagedcontrolplanes.yaml"))
	g.Expect(err).NotTo(HaveOccurred())
	crd := &apiextensionsv1.CustomResourceDefinition{}
	g.Expect(yaml.Unmarshal(raw, crd)).To(Succeed())
	g.Expect(crd.Spec.Versions).NotTo(BeEmpty())
	for _, version := range crd.Spec.Versions {
		schema := version.Schema.OpenAPIV3Schema
		g.Expect(schema).NotTo(BeNil())
		ids := schema.Properties["status"].Properties["certificateAuthority"].Properties["rotation"].Properties["workers"].Properties["ids"]
		g.Expect(ids.MaxItems).NotTo(BeNil(), "version %s: ids has a MaxItems", version.Name)
		g.Expect(*ids.MaxItems).To(BeNumerically("==", CARotationMaxListedWorkers), "version %s", version.Name)
	}
}

// TestIsVersionUpdateRunning pins what holds the workers while a CA rotation waits for them: an update or refresh IBM
// applies now (the cluster state or masterState updating), not one IBM only shows queued (a pending marker or a newer
// targetVersion with the control plane deployed), which IBM holds until the rotation has completed.
func TestIsVersionUpdateRunning(t *testing.T) {
	testCases := []struct {
		name string
		c    *kubernetesservice.Cluster
		want bool
	}{
		{name: "the cluster state updating", c: &kubernetesservice.Cluster{State: "updating", ControlPlaneState: "deployed"}, want: true},
		{name: "masterState updating with the cluster state normal", c: &kubernetesservice.Cluster{State: "normal", ControlPlaneState: "updating"},
			want: true},
		{name: "a newer targetVersion with the control plane deployed is only queued", c: &kubernetesservice.Cluster{State: "normal",
			ControlPlaneState: "deployed", ControlPlaneKubeVersion: "1.36.5_1537", TargetVersion: "1.36.6_1541"}},
		{name: "a pending marker with the control plane deployed is only queued", c: &kubernetesservice.Cluster{State: "normal",
			ControlPlaneState: "deployed", ControlPlaneKubeVersion: "1.36.5_1537 --> 1.37.1_1549 (pending)", TargetVersion: "1.37.1_1549"}},
		{name: "the live ready_for_rotation capture runs nothing", c: func() *kubernetesservice.Cluster {
			c := loadCluster(t, "iks-getCluster-ca-ready_for_rotation.json")
			return &c
		}()},
		{name: "no cluster", c: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(IsVersionUpdateRunning(tc.c)).To(Equal(tc.want))
		})
	}
}
