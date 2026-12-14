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

// The tests of the COMPAT createCluster body (compat_createcluster.go): the keys VpcCreateClusterOptions cannot carry,
// and the parity of the whole request with the SDK's own. They live beside the compat code so that both go together
// once the SDK carries those keys.

// TestCreateClusterCompatKeys covers the keys the SDK's options cannot carry (the COMPAT body of CreateCluster):
// disableOutboundTrafficProtection is always sent, securityGroupIDs, networkPlugin and workerPool.operatingSystem only
// when set.
func TestCreateClusterCompatKeys(t *testing.T) {
	t.Run("the keys the SDK lacks: protection disabled, security groups, network plugin, worker OS", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testROKSClusterID+`"}`)))
		service, _ := newTestService(t, fake)
		req := iksCreateRequest()
		req.KubeVersion = "4.21_openshift"
		req.COSInstanceCRN = testCOSCRN
		req.OutboundTrafficProtectionDisabled = true
		req.SecurityGroupIDs = []string{"r010-00000000-0000-4000-8000-0000000000a1", "r010-00000000-0000-4000-8000-0000000000a2"}
		req.NetworkPlugin = NetworkPluginOVNKubernetes
		req.WorkerPool.OperatingSystem = "RHCOS"
		_, err := service.CreateCluster(context.Background(), req)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(string(fake.last(t).Body)).To(MatchJSON(`{
			"name": "managed-iks",
			"kubeVersion": "4.21_openshift",
			"provider": "vpc-gen2",
			"disablePublicServiceEndpoint": false,
			"cosInstanceCRN": "` + testCOSCRN + `",
			"disableOutboundTrafficProtection": true,
			"securityGroupIDs": ["r010-00000000-0000-4000-8000-0000000000a1", "r010-00000000-0000-4000-8000-0000000000a2"],
			"networkPlugin": "OVNKubernetes",
			"workerPool": {
				"name": "default",
				"flavor": "bx2.4x16",
				"vpcID": "` + testVPCID + `",
				"workerCount": 1,
				"zones": [{"id": "eu-de-1", "subnetID": "` + testSubnetID + `"}],
				"operatingSystem": "RHCOS"
			}
		}`))
	})

	// Which distribution accepts a network plugin, registry storage or an entitlement is IBM's offer: CreateCluster
	// checks only the form of each and sends it as it is, also on a Kubernetes version and with a plugin name IBM does not
	// document today, so that IBM's answer decides.
	t.Run("an IKS request carries a plugin IBM does not document, registry storage and an entitlement as they are", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testIKSClusterID+`"}`)))
		service, _ := newTestService(t, fake)
		req := iksCreateRequest()
		req.COSInstanceCRN = testCOSCRN
		req.DefaultWorkerPoolEntitlement = entitlementOCPEntitled
		req.NetworkPlugin = "Cilium"
		_, err := service.CreateCluster(context.Background(), req)
		g.Expect(err).ToNot(HaveOccurred())
		var body map[string]any
		g.Expect(json.Unmarshal(fake.last(t).Body, &body)).To(Succeed())
		g.Expect(body).To(HaveKeyWithValue("kubeVersion", req.KubeVersion))
		g.Expect(body).To(HaveKeyWithValue("networkPlugin", "Cilium"))
		g.Expect(body).To(HaveKeyWithValue("cosInstanceCRN", testCOSCRN))
		g.Expect(body).To(HaveKeyWithValue("defaultWorkerPoolEntitlement", entitlementOCPEntitled))
	})

	t.Run("protection enabled is sent as false, and unset optional keys are left out", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testIKSClusterID+`"}`)))
		service, _ := newTestService(t, fake)
		req := iksCreateRequest()
		req.SecurityGroupIDs = []string{}
		_, err := service.CreateCluster(context.Background(), req)
		g.Expect(err).ToNot(HaveOccurred())
		var body map[string]any
		g.Expect(json.Unmarshal(fake.last(t).Body, &body)).To(Succeed())
		g.Expect(body).To(HaveKeyWithValue("disableOutboundTrafficProtection", false),
			"the request always says whether IBM's outbound traffic protection is on")
		g.Expect(body).ToNot(HaveKey("securityGroupIDs"), "an empty list is not sent: IBM applies only its own group")
		g.Expect(body).ToNot(HaveKey("networkPlugin"), "no plugin is sent unless one is asked for: IBM picks Calico")
		g.Expect(body["workerPool"]).ToNot(HaveKey("operatingSystem"), "no OS is sent unless one is asked for")
	})
}

// compatOnlyCreateKeys are the top-level body keys CreateCluster sends that VpcCreateClusterOptions cannot carry.
var compatOnlyCreateKeys = []string{"disableOutboundTrafficProtection", "securityGroupIDs", "networkPlugin"}

// TestCreateClusterMatchesTheSDKRequest is the parity test of the COMPAT CreateCluster: for the same request, the SDK's
// own VpcCreateClusterWithContext (with createClusterOptions) and CreateCluster must send the same method, path, query
// and headers, and the same body once the keys the SDK cannot send are taken out. So the compat request differs from
// the SDK's only by those keys, and deleting the compat function for a regenerated SDK changes nothing else on the wire.
func TestCreateClusterMatchesTheSDKRequest(t *testing.T) {
	roks := iksCreateRequest()
	roks.Name = "managed-roks"
	roks.KubeVersion = "4.21_openshift"
	roks.DisablePublicServiceEndpoint = true
	roks.PodSubnet = "172.17.64.0/18"
	roks.ServiceSubnet = "172.21.0.0/16"
	roks.COSInstanceCRN = testCOSCRN
	roks.DefaultWorkerPoolEntitlement = "ocp_entitled"
	roks.WorkerPool.Name = ""
	roks.WorkerPool.Zones = append(roks.WorkerPool.Zones, ZoneSubnet{Zone: "eu-de-2", SubnetID: "02b7-00000000-0000-4000-8000-000000000003"})
	everything := roks
	everything.OutboundTrafficProtectionDisabled = true
	everything.SecurityGroupIDs = []string{"r010-00000000-0000-4000-8000-0000000000a1"}
	everything.NetworkPlugin = NetworkPluginCalico
	everything.WorkerPool.OperatingSystem = "RHCOS"

	for _, tc := range []struct {
		name string
		req  CreateClusterRequest
	}{
		{name: "IKS with IBM's defaults", req: iksCreateRequest()},
		{name: "ROKS with every SDK field", req: roks},
		{name: "ROKS with every SDK field and every compat-only key", req: everything},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testIKSClusterID+`"}`)))
			service, _ := newTestService(t, fake)

			_, _, err := service.sdk.VpcCreateClusterWithContext(context.Background(), createClusterOptions(tc.req))
			g.Expect(err).ToNot(HaveOccurred())
			_, err = service.CreateCluster(context.Background(), tc.req)
			g.Expect(err).ToNot(HaveOccurred())
			requests := fake.received()
			g.Expect(requests).To(HaveLen(2))
			sdkRequest, compatRequest := requests[0], requests[1]

			g.Expect(compatRequest.Method).To(Equal(sdkRequest.Method))
			g.Expect(compatRequest.Path).To(Equal(sdkRequest.Path))
			g.Expect(compatRequest.RawQuery).To(Equal(sdkRequest.RawQuery))
			// Content-Length follows the body, which carries the extra keys; every other header is the SDK's.
			sdkHeader, compatHeader := sdkRequest.Header.Clone(), compatRequest.Header.Clone()
			sdkHeader.Del("Content-Length")
			compatHeader.Del("Content-Length")
			g.Expect(compatHeader).To(Equal(sdkHeader))

			var sdkBody, compatBody map[string]any
			g.Expect(json.Unmarshal(sdkRequest.Body, &sdkBody)).To(Succeed())
			g.Expect(json.Unmarshal(compatRequest.Body, &compatBody)).To(Succeed())
			for _, key := range compatOnlyCreateKeys {
				g.Expect(sdkBody).ToNot(HaveKey(key), "the pinned SDK cannot send %s; once it can, delete the compat function", key)
				delete(compatBody, key)
			}
			g.Expect(sdkBody["workerPool"]).ToNot(HaveKey("operatingSystem"))
			delete(compatBody["workerPool"].(map[string]any), "operatingSystem")
			g.Expect(compatBody).To(Equal(sdkBody))
		})
	}
}
