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
	"testing"
	"time"

	. "github.com/onsi/gomega"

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
// (actionCompletedDate at ready_for_rotation), from the IKS and ROKS captures, and that it exists in no other step.
func TestCARotationReplaceWorkersCutoff(t *testing.T) {
	g := NewWithT(t)
	iks := loadCluster(t, "iks-getCluster-ca-ready_for_rotation.json")
	cutoff, err := CARotationReplaceWorkersCutoff(&iks)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cutoff).To(Equal(time.Date(2026, 11, 26, 0, 51, 41, 0, time.UTC)), "IKS: the create step ended at 00:51:41Z")
	roks := loadCluster(t, "roks-getCluster-ca-ready_for_rotation.json")
	cutoff, err = CARotationReplaceWorkersCutoff(&roks)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cutoff).To(Equal(time.Date(2026, 11, 26, 1, 45, 6, 0, time.UTC)), "ROKS: the create step ended at 01:45:06Z")

	for _, name := range []string{"iks-getCluster-ca-none.json", "iks-getCluster-ca-create_in_progress.json",
		"iks-getCluster-ca-rotating.json", "iks-getCluster-ca-rotation_complete.json"} {
		c := loadCluster(t, name)
		_, err := CARotationReplaceWorkersCutoff(&c)
		g.Expect(err).To(MatchError(ContainSubstring("exists only in ready_for_rotation")), name)
	}
	_, err = CARotationReplaceWorkersCutoff(nil)
	g.Expect(err).To(HaveOccurred())
}

// TestCARotationRequestAllowed pins when CAPIBM sends a CA request: the control plane deployed and a cluster state in
// which a control plane update would be sent. The live captures at the two moments CAPIBM sends one (before the create,
// and at ready_for_rotation) are allowed; IBM's refresh of the control plane during a step and the states that hold
// control plane updates are not.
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
	for _, state := range []string{"warning", "pending", "unsupported", "normal"} {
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
		{name: "a cluster state that holds control plane updates", c: kubernetesservice.Cluster{State: "critical", ControlPlaneState: "deployed"}, want: "state critical"},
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
	allowed, _ := CARotationRequestAllowed(nil)
	NewWithT(t).Expect(allowed).To(BeFalse())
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
