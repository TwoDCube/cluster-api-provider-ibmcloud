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

package kubernetesservice

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	. "github.com/onsi/gomega"
)

// TestGetClusterCARotationFields decodes getCluster's caCertRotationStatus and the control plane's lifecycle at every
// step of the CA rotations observed on IBM Cloud on 2026-11-26 (testdata/{iks,roks}-getCluster-ca-<step>.json, the
// answers IBM sent, scrubbed like the other captures): the values and the dates are the ones the IKS API team confirmed
// (2026-11-23): actionTriggerDate is the create request for create_in_progress and ready_for_rotation and the rotate
// request for rotating and rotation_complete; actionCompletedDate is the end of the create or the rotate, unset while
// IBM works. Before any rotation IBM sends the object with three empty strings. The control plane fields show IBM's
// refresh during the two steps IBM works on (masterState "updating" with "Refresh in progress.", after a few seconds of
// "deployed" with "Refresh requested."), with the control plane URL and the cluster state unchanged.
func TestGetClusterCARotationFields(t *testing.T) {
	const (
		iksURL  = "https://c106.eu-de.containers.cloud.ibm.com:32757"
		roksURL = "https://c114-e.eu-de.containers.cloud.ibm.com:31728"
	)
	testCases := []struct {
		fixture, id, url                      string
		status, trigger, completed            string
		controlPlaneState, controlPlaneStatus string
	}{
		{fixture: "iks-getCluster-ca-none.json", id: testIKSClusterID, url: iksURL, controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
		{fixture: "iks-getCluster-ca-create_in_progress.json", id: testIKSClusterID, url: iksURL,
			status: "create_in_progress", trigger: "2026-11-26T00:18:14+0000", controlPlaneState: "deployed", controlPlaneStatus: "Refresh requested."},
		{fixture: "iks-getCluster-ca-create_in_progress-control_plane_updating.json", id: testIKSClusterID, url: iksURL,
			status: "create_in_progress", trigger: "2026-11-26T00:18:14+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "iks-getCluster-ca-create_in_progress-newCA.json", id: testIKSClusterID, url: iksURL,
			status: "create_in_progress", trigger: "2026-11-26T00:18:14+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "iks-getCluster-ca-ready_for_rotation.json", id: testIKSClusterID, url: iksURL, status: "ready_for_rotation",
			trigger: "2026-11-26T00:18:14+0000", completed: "2026-11-26T00:51:41+0000", controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
		{fixture: "iks-getCluster-ca-rotating.json", id: testIKSClusterID, url: iksURL,
			status: "rotating", trigger: "2026-11-26T01:07:02+0000", controlPlaneState: "deployed", controlPlaneStatus: "Refresh requested."},
		{fixture: "iks-getCluster-ca-rotating-control_plane_updating.json", id: testIKSClusterID, url: iksURL,
			status: "rotating", trigger: "2026-11-26T01:07:02+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "iks-getCluster-ca-rotation_complete.json", id: testIKSClusterID, url: iksURL, status: "rotation_complete",
			trigger: "2026-11-26T01:07:02+0000", completed: "2026-11-26T01:40:54+0000", controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
		// The second rotation of the same cluster: rotation_complete goes straight back to create_in_progress with a new
		// trigger date and an empty completed date.
		{fixture: "iks-getCluster-ca-second_create_in_progress.json", id: testIKSClusterID, url: iksURL,
			status: "create_in_progress", trigger: "2026-11-26T01:55:16+0000", controlPlaneState: "deployed", controlPlaneStatus: "Refresh requested."},
		{fixture: "iks-getCluster-ca-second_rotating.json", id: testIKSClusterID, url: iksURL,
			status: "rotating", trigger: "2026-11-26T02:43:36+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "roks-getCluster-ca-none.json", id: testROKSClusterID, url: roksURL, controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
		{fixture: "roks-getCluster-ca-create_in_progress.json", id: testROKSClusterID, url: roksURL,
			status: "create_in_progress", trigger: "2026-11-26T00:55:26+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "roks-getCluster-ca-ready_for_rotation.json", id: testROKSClusterID, url: roksURL, status: "ready_for_rotation",
			trigger: "2026-11-26T00:55:26+0000", completed: "2026-11-26T01:45:06+0000", controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
		{fixture: "roks-getCluster-ca-rotating.json", id: testROKSClusterID, url: roksURL,
			status: "rotating", trigger: "2026-11-26T02:04:33+0000", controlPlaneState: "deployed", controlPlaneStatus: "Refresh requested."},
		{fixture: "roks-getCluster-ca-rotating-control_plane_updating.json", id: testROKSClusterID, url: roksURL,
			status: "rotating", trigger: "2026-11-26T02:04:33+0000", controlPlaneState: "updating", controlPlaneStatus: "Refresh in progress."},
		{fixture: "roks-getCluster-ca-rotation_complete.json", id: testROKSClusterID, url: roksURL, status: "rotation_complete",
			trigger: "2026-11-26T02:04:33+0000", completed: "2026-11-26T02:46:21+0000", controlPlaneState: "deployed", controlPlaneStatus: "Ready"},
	}
	for _, tc := range testCases {
		t.Run(tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)

			cluster, err := service.GetCluster(context.Background(), tc.id, testResourceGroupID)

			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(cluster.ID).To(Equal(tc.id))
			g.Expect(cluster.CARotationStatus).To(Equal(tc.status))
			g.Expect(cluster.CARotationTriggerDate).To(Equal(tc.trigger))
			g.Expect(cluster.CARotationCompletedDate).To(Equal(tc.completed))
			g.Expect(cluster.ControlPlaneState).To(Equal(tc.controlPlaneState))
			g.Expect(cluster.ControlPlaneStatus).To(Equal(tc.controlPlaneStatus))
			g.Expect(cluster.ControlPlaneHealth).To(Equal("normal"), "IBM reported the control plane healthy in every step")
			g.Expect(cluster.State).To(Equal("normal"), "the cluster state does not change during a CA rotation")
			g.Expect(cluster.ControlPlaneURL).To(Equal(tc.url), "the control plane URL does not change during a CA rotation")
		})
	}

	// An answer without the object decodes to empty fields, like the three empty strings of a cluster that never rotated.
	t.Run("no caCertRotationStatus object", func(t *testing.T) {
		g := NewWithT(t)
		var answer map[string]any
		g.Expect(json.Unmarshal(fixture(t, "iks-getCluster-ca-none.json"), &answer)).To(Succeed())
		g.Expect(answer).To(HaveKey("caCertRotationStatus"), "the live capture carries the object")
		delete(answer, "caCertRotationStatus")
		body, err := json.Marshal(answer)
		g.Expect(err).ToNot(HaveOccurred())
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)

		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)

		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(cluster.CARotationStatus).To(BeEmpty())
		g.Expect(cluster.CARotationTriggerDate).To(BeEmpty())
		g.Expect(cluster.CARotationCompletedDate).To(BeEmpty())
		g.Expect(cluster.ID).To(Equal(testIKSClusterID), "the rest of the capture decodes as before")
	})
}
