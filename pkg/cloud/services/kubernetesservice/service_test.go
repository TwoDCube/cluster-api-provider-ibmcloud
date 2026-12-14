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
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"

	"github.com/IBM-Cloud/container-services-go-sdk/kubernetesserviceapiv1"
	"github.com/IBM/go-sdk-core/v5/core"
	"golang.org/x/time/rate"

	. "github.com/onsi/gomega"
)

// *rate.Limiter is what cmd/main.go injects; this assertion keeps RequestLimiter compatible with it.
var _ RequestLimiter = (*rate.Limiter)(nil)

func TestNewService(t *testing.T) {
	authenticator, err := core.NewBearerTokenAuthenticator(testToken)
	if err != nil {
		t.Fatal(err)
	}
	valid := ServiceOptions{
		URL:           "https://containers.cloud.ibm.com/global",
		Authenticator: authenticator,
		RateLimiter:   rate.NewLimiter(rate.Limit(10), 20),
		HTTPTimeout:   30 * time.Second,
		UserAgent:     testUserAgent,
	}
	testCases := []struct {
		name        string
		mutate      func(o *ServiceOptions)
		expectError []string
		// wantURL is the URL the SDK client ends up with; "" means the URL of the options.
		wantURL string
	}{
		{
			name:   "valid options",
			mutate: func(*ServiceOptions) {},
		},
		{
			name: "valid options with a private regional URL and no User-Agent",
			mutate: func(o *ServiceOptions) {
				o.URL = "https://private.eu-de.containers.cloud.ibm.com/global"
				o.UserAgent = ""
			},
		},
		{
			name:    "an empty URL selects the SDK's default",
			mutate:  func(o *ServiceOptions) { o.URL = "" },
			wantURL: kubernetesserviceapiv1.DefaultServiceURL,
		},
		{
			// No scheme or form rule of its own: the URL goes to the SDK as it is.
			name:   "a plain-http URL goes to the SDK as it is",
			mutate: func(o *ServiceOptions) { o.URL = "http://127.0.0.1:8080/global" },
		},
		{
			// go-sdk-core refuses a URL in braces or quotes; the error names the URL and keeps the SDK's reason.
			name:   "a URL the SDK refuses is reported with the SDK's reason",
			mutate: func(o *ServiceOptions) { o.URL = "{https://containers.cloud.ibm.com/global}" },
			expectError: []string{"building the IBM Cloud Kubernetes Service SDK client for {https://containers.cloud.ibm.com/global}",
				"The URL property is invalid"},
		},
		{
			name:        "nil authenticator",
			mutate:      func(o *ServiceOptions) { o.Authenticator = nil },
			expectError: []string{"ServiceOptions.Authenticator is nil", "never falls back to the environment"},
		},
		{
			name:        "nil limiter",
			mutate:      func(o *ServiceOptions) { o.RateLimiter = nil },
			expectError: []string{"ServiceOptions.RateLimiter is nil"},
		},
		{
			name:        "typed nil limiter",
			mutate:      func(o *ServiceOptions) { o.RateLimiter = (*rate.Limiter)(nil) },
			expectError: []string{"ServiceOptions.RateLimiter is nil"},
		},
		{
			name:        "zero timeout",
			mutate:      func(o *ServiceOptions) { o.HTTPTimeout = 0 },
			expectError: []string{"ServiceOptions.HTTPTimeout is 0s", "positive duration"},
		},
		{
			name:        "negative timeout",
			mutate:      func(o *ServiceOptions) { o.HTTPTimeout = -time.Second },
			expectError: []string{"ServiceOptions.HTTPTimeout is -1s"},
		},
		{
			name:        "User-Agent with a line break",
			mutate:      func(o *ServiceOptions) { o.UserAgent = "capibm\r\nX-Injected: 1" },
			expectError: []string{"ServiceOptions.UserAgent contains a line break"},
		},
		{
			name: "every invalid field is named",
			mutate: func(o *ServiceOptions) {
				*o = ServiceOptions{URL: o.URL}
			},
			expectError: []string{"ServiceOptions.Authenticator", "ServiceOptions.RateLimiter", "ServiceOptions.HTTPTimeout"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			opts := valid
			tc.mutate(&opts)
			service, err := NewService(opts)
			if len(tc.expectError) == 0 {
				g.Expect(err).ToNot(HaveOccurred())
				g.Expect(service).ToNot(BeNil())
				wantURL := tc.wantURL
				if wantURL == "" {
					wantURL = opts.URL
				}
				g.Expect(service.sdk.Service.GetServiceURL()).To(Equal(wantURL))
				return
			}
			g.Expect(err).To(HaveOccurred())
			g.Expect(service).To(BeNil())
			for _, fragment := range tc.expectError {
				g.Expect(err.Error()).To(ContainSubstring(fragment))
			}
		})
	}
}

// TestNewServiceIgnoresEnvironment proves that neither NewService nor a request reads go-sdk-core's external
// configuration: the variables below would select another URL and authenticator if anything consulted them.
func TestNewServiceIgnoresEnvironment(t *testing.T) {
	t.Run("kubernetesservice reads no environment", func(t *testing.T) {
		g := NewWithT(t)
		t.Setenv("IBM_CREDENTIALS_FILE", "/nonexistent")
		t.Setenv("IBMCLOUD_AUTH_TYPE", "bogus")
		t.Setenv("IBMCLOUD_APIKEY", "bogus")
		t.Setenv("KUBERNETES_SERVICE_API_AUTH_TYPE", "bogus")
		t.Setenv("KUBERNETES_SERVICE_API_URL", "https://environment.invalid/global")

		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")))
		opts := testOptions(t, fake, &countingLimiter{})

		withoutAuthenticator := opts
		withoutAuthenticator.Authenticator = nil
		_, err := newService(withoutAuthenticator, fake.server.Client().Transport)
		g.Expect(err).To(MatchError(ContainSubstring("ServiceOptions.Authenticator is nil")))

		service, err := newService(opts, fake.server.Client().Transport)
		g.Expect(err).ToNot(HaveOccurred())
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(cluster.ID).To(Equal(testIKSClusterID))
		request := fake.last(t)
		g.Expect(request.Path).To(Equal("/global/v2/vpc/getCluster"))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
	})
}

func TestGetCluster(t *testing.T) {
	iksDeployed := Cluster{
		ID:                        testIKSClusterID,
		Name:                      "example-test-cluster-probe-iks",
		CRN:                       "crn:v1:bluemix:public:containers-kubernetes:eu-de:a/a1b2c3d4e5f60718293a4b5c6d7e8f90:" + testIKSClusterID + "::",
		Type:                      "kubernetes",
		Provider:                  "vpc-gen2",
		ResourceGroupID:           testResourceGroupID,
		CreatedDate:               "2026-11-16T03:05:33+0000",
		State:                     "deployed",
		ControlPlaneState:         "deployed",
		ControlPlaneHealth:        "",
		ControlPlaneStatus:        "Ready",
		ControlPlaneKubeVersion:   "1.36.5_1537",
		TargetVersion:             "1.36.5_1537",
		VersionEOS:                "",
		ControlPlaneURL:           "https://c111.eu-de.containers.cloud.ibm.com:30101",
		PublicServiceEndpointURL:  "https://c111.eu-de.containers.cloud.ibm.com:30101",
		PrivateServiceEndpointURL: "https://c111.private.eu-de.containers.cloud.ibm.com:30101",
		VirtualPrivateEndpointURL: "https://iksclusterid00000001.vpe.private.eu-de.containers.cloud.ibm.com:30101",
		VPCIDs:                    []string{testVPCID},
		PodSubnet:                 "172.17.0.0/18",
		ServiceSubnet:             "172.21.0.0/16",
		OutboundTrafficProtection: OutboundTrafficProtectionEnabled,
		SecureByDefault:           "enabled",
		NetworkPlugin:             NetworkPluginCalico,
	}
	roksNormal := Cluster{
		ID:                        testROKSClusterID,
		Name:                      "example-test-cluster-probe-roks",
		CRN:                       "crn:v1:bluemix:public:containers-kubernetes:eu-de:a/a1b2c3d4e5f60718293a4b5c6d7e8f90:" + testROKSClusterID + "::",
		Type:                      "openshift",
		Provider:                  "vpc-gen2",
		ResourceGroupID:           testResourceGroupID,
		CreatedDate:               "2026-11-16T03:06:29+0000",
		State:                     "normal",
		ControlPlaneState:         "deployed",
		ControlPlaneHealth:        "normal",
		ControlPlaneStatus:        "Ready",
		ControlPlaneKubeVersion:   "4.21.35_1537_openshift",
		TargetVersion:             "4.21.35_1537_openshift",
		ControlPlaneURL:           "https://c113-e.eu-de.containers.cloud.ibm.com:30102",
		PublicServiceEndpointURL:  "https://c113-e.eu-de.containers.cloud.ibm.com:30102",
		PrivateServiceEndpointURL: "https://c113.private.eu-de.containers.cloud.ibm.com:30102",
		VirtualPrivateEndpointURL: "https://roksclusterid0000002.vpe.private.eu-de.containers.cloud.ibm.com:30102",
		VPCIDs:                    []string{testVPCID},
		PodSubnet:                 "172.17.64.0/18",
		ServiceSubnet:             "172.21.0.0/16",
		OutboundTrafficProtection: OutboundTrafficProtectionEnabled,
		SecureByDefault:           "enabled",
		NetworkPlugin:             NetworkPluginCalico,
	}
	// roksCaMonBefore and roksCaMonAfter are the ROKS cluster in ca-mon before and right after IBM moved its control
	// plane from a NodePort to port 443 on the update from 4.21 to 4.22: masterURL, both service endpoint URLs and the
	// VPE URL changed in one answer, the public one only in its port. In ca-mon the VPE URL equals the private service
	// endpoint URL; in eu-de (iksDeployed, roksNormal) it names a per-cluster .vpe. host next to the shared private
	// one.
	roksCaMonBefore := Cluster{
		ID:                        testROKSClusterID,
		Name:                      "example-test-cluster-nep-roks",
		CRN:                       "crn:v1:bluemix:public:containers-kubernetes:ca-mon:a/a1b2c3d4e5f60718293a4b5c6d7e8f90:" + testROKSClusterID + "::",
		Type:                      "openshift",
		Provider:                  "vpc-gen2",
		ResourceGroupID:           testResourceGroupID,
		CreatedDate:               "2026-11-25T23:49:11+0000",
		State:                     "normal",
		ControlPlaneState:         "deployed",
		ControlPlaneHealth:        "normal",
		ControlPlaneStatus:        "Ready",
		ControlPlaneKubeVersion:   "4.21.35_1537_openshift",
		TargetVersion:             "4.21.35_1537_openshift",
		ControlPlaneURL:           "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089",
		PublicServiceEndpointURL:  "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089",
		PrivateServiceEndpointURL: "https://roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089",
		VirtualPrivateEndpointURL: "https://roksclusterid0000002.private.ca-mon.containers.cloud.ibm.com:30089",
		VPCIDs:                    []string{testVPCID},
		PodSubnet:                 "172.17.0.0/18",
		ServiceSubnet:             "172.21.0.0/16",
		// The nep run created this cluster with disableOutboundTrafficProtection true.
		OutboundTrafficProtection: OutboundTrafficProtectionDisabled,
		SecureByDefault:           "enabled",
		NetworkPlugin:             NetworkPluginCalico,
	}
	roksCaMonAfter := roksCaMonBefore
	roksCaMonAfter.ControlPlaneKubeVersion, roksCaMonAfter.TargetVersion = "4.22.16_1526_openshift", "4.22.16_1526_openshift"
	roksCaMonAfter.ControlPlaneURL = "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"
	roksCaMonAfter.PublicServiceEndpointURL = "https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"
	roksCaMonAfter.PrivateServiceEndpointURL = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"
	roksCaMonAfter.VirtualPrivateEndpointURL = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"

	t.Run("full decode of the live deployed IKS and normal ROKS answers", func(t *testing.T) {
		for _, tc := range []struct {
			fixture   string
			clusterID string
			expected  Cluster
		}{
			{fixture: "iks-getCluster-deployed.json", clusterID: testIKSClusterID, expected: iksDeployed},
			{fixture: "roks-getCluster-normal.json", clusterID: testROKSClusterID, expected: roksNormal},
			{fixture: "roks-ca-mon-getCluster-4.21-normal.json", clusterID: testROKSClusterID, expected: roksCaMonBefore},
			{fixture: "roks-ca-mon-getCluster-4.22-switched.json", clusterID: testROKSClusterID, expected: roksCaMonAfter},
		} {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), tc.clusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(*cluster).To(Equal(tc.expected), tc.fixture)
		}
	})

	// virtualPrivateEndpointURL is outside the SDK model (the COMPAT decode in GetCluster): an answer without it, or with
	// null, gives "", and a value of the wrong type fails the decode like any SDK field of the wrong type would.
	t.Run("virtualPrivateEndpointURL absent or null decodes as empty", func(t *testing.T) {
		for _, body := range []string{
			`{"id":"` + testIKSClusterID + `","masterURL":"https://c111.eu-de.containers.cloud.ibm.com:30101"}`,
			`{"id":"` + testIKSClusterID + `","masterURL":"https://c111.eu-de.containers.cloud.ibm.com:30101","virtualPrivateEndpointURL":null}`,
		} {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(body)))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred(), body)
			g.Expect(cluster.ID).To(Equal(testIKSClusterID))
			g.Expect(cluster.ControlPlaneURL).To(Equal("https://c111.eu-de.containers.cloud.ibm.com:30101"))
			g.Expect(cluster.VirtualPrivateEndpointURL).To(BeEmpty(), body)
		}
	})

	t.Run("virtualPrivateEndpointURL of the wrong type is a decode error, not a cluster", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"id":"`+testIKSClusterID+`","virtualPrivateEndpointURL":7}`)))
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(cluster).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: GetCluster: decoding IBM's answer: ")))
		g.Expect(err.Error()).To(ContainSubstring("virtualPrivateEndpointURL"))
	})

	// outboundTrafficProtection, secureByDefault and networkPlugin are outside the SDK model too. The captures carry
	// "enabled" (clusters created with IBM's default) and "disabled" (clusters created with
	// disableOutboundTrafficProtection true); an answer without the field, or with null, is "" (IBM does not report it).
	outboundCases := []struct {
		name          string
		body          []byte
		outbound      string
		secure        string
		networkPlugin string
	}{
		{name: "enabled (live IKS capture)", body: fixture(t, "iks-getCluster-normal.json"),
			outbound: OutboundTrafficProtectionEnabled, secure: "enabled", networkPlugin: NetworkPluginCalico},
		{name: "enabled (live ROKS capture)", body: fixture(t, "roks-getCluster-deploying.json"),
			outbound: OutboundTrafficProtectionEnabled, secure: "enabled", networkPlugin: NetworkPluginCalico},
		{name: "disabled (live IKS capture of a cluster created with it disabled)", body: fixture(t, "iks-getCluster-ca-none.json"),
			outbound: OutboundTrafficProtectionDisabled, secure: "enabled", networkPlugin: NetworkPluginCalico},
		{name: "disabled (live ROKS capture of a cluster created with it disabled)", body: fixture(t, "roks-getCluster-ca-none.json"),
			outbound: OutboundTrafficProtectionDisabled, secure: "enabled", networkPlugin: NetworkPluginCalico},
		{name: "absent", body: []byte(`{"id":"` + testIKSClusterID + `"}`)},
		{name: "null", body: []byte(`{"id":"` + testIKSClusterID + `","outboundTrafficProtection":null,"secureByDefault":null,"networkPlugin":null}`)},
		{name: "a value CAPIBM does not know is kept as IBM sent it", body: []byte(`{"id":"` + testIKSClusterID +
			`","outboundTrafficProtection":"partial","secureByDefault":"disabled","networkPlugin":"OVNKubernetes"}`),
			outbound: "partial", secure: "disabled", networkPlugin: NetworkPluginOVNKubernetes},
	}
	for _, tc := range outboundCases {
		t.Run("outboundTrafficProtection, secureByDefault and networkPlugin: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, tc.body))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(cluster.OutboundTrafficProtection).To(Equal(tc.outbound))
			g.Expect(cluster.SecureByDefault).To(Equal(tc.secure))
			g.Expect(cluster.NetworkPlugin).To(Equal(tc.networkPlugin))
		})
	}

	for _, key := range []string{"outboundTrafficProtection", "secureByDefault", "networkPlugin"} {
		t.Run(key+" of the wrong type is a decode error, not a cluster", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"id":"`+testIKSClusterID+`","`+key+`":true}`)))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(cluster).To(BeNil())
			g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: GetCluster: decoding IBM's answer: ")))
			g.Expect(err.Error()).To(ContainSubstring(key))
		})
	}

	// vpcs is outside the SDK model and outside IBM's swagger too (the COMPAT decode in GetCluster). Every captured
	// getCluster answer carries it, also while the control plane deploys: the binding's row 6 relies on that.
	t.Run("vpcs of every captured answer decodes to the VPC of the create request", func(t *testing.T) {
		names, err := filepath.Glob(filepath.Join("testdata", "*getCluster*.json"))
		g := NewWithT(t)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(names).NotTo(BeEmpty())
		for _, name := range names {
			fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, filepath.Base(name))))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred(), name)
			g.Expect(cluster.VPCIDs).To(Equal([]string{testVPCID}), name)
		}
	})

	t.Run("vpcs absent, null or empty decodes as no VPC", func(t *testing.T) {
		for _, body := range []string{
			`{"id":"` + testIKSClusterID + `"}`,
			`{"id":"` + testIKSClusterID + `","vpcs":null}`,
			`{"id":"` + testIKSClusterID + `","vpcs":[]}`,
		} {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(body)))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred(), body)
			g.Expect(cluster.VPCIDs).To(BeEmpty(), body)
		}
	})

	t.Run("several vpcs keep IBM's order", func(t *testing.T) {
		g := NewWithT(t)
		body := `{"id":"` + testIKSClusterID + `","vpcs":["r010-a","` + testVPCID + `"]}`
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(body)))
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(cluster.VPCIDs).To(Equal([]string{"r010-a", testVPCID}))
	})

	// vpcs is documented nowhere, so a change of its shape must not fail every GetCluster (every Cluster would retry
	// forever without a usable condition): the cluster is returned without VPCs, which binding row 6 treats as no
	// match, and the first such answer per Service is logged with the JSON type IBM sent.
	t.Run("vpcs of another shape is read as no VPC and logged once", func(t *testing.T) {
		for _, tc := range []struct {
			body, jsonType string
		}{
			{body: `{"id":"` + testIKSClusterID + `","vpcs":"` + testVPCID + `"}`, jsonType: "string"},
			{body: `{"id":"` + testIKSClusterID + `","vpcs":[7]}`, jsonType: "array"},
			{body: `{"id":"` + testIKSClusterID + `","vpcs":[{"id":"` + testVPCID + `"}]}`, jsonType: "array"},
			{body: `{"id":"` + testIKSClusterID + `","vpcs":{"id":"` + testVPCID + `"}}`, jsonType: "object"},
			{body: `{"id":"` + testIKSClusterID + `","vpcs":true}`, jsonType: "boolean"},
		} {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(tc.body)))
			service, _ := newTestService(t, fake)
			var logged []string
			ctx := logr.NewContext(context.Background(), funcr.New(func(_, args string) {
				logged = append(logged, args)
			}, funcr.Options{}))
			for range 2 {
				cluster, err := service.GetCluster(ctx, testIKSClusterID, testResourceGroupID)
				g.Expect(err).ToNot(HaveOccurred(), tc.body)
				g.Expect(cluster.ID).To(Equal(testIKSClusterID), tc.body)
				g.Expect(cluster.VPCIDs).To(BeNil(), tc.body)
			}
			g.Expect(logged).To(HaveLen(1), "logged once per Service: %s", tc.body)
			g.Expect(logged[0]).To(ContainSubstring(`"msg"="IBM's getCluster answer carries vpcs in a shape CAPIBM cannot read`), tc.body)
			g.Expect(logged[0]).To(ContainSubstring(`"ibmCluster"="`+testIKSClusterID+`"`), tc.body)
			g.Expect(logged[0]).To(ContainSubstring(`"jsonType"="`+tc.jsonType+`"`), tc.body)
		}
	})

	t.Run("vpcs of another shape without a logger in the context", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"id":"`+testIKSClusterID+`","vpcs":7}`)))
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(cluster.VPCIDs).To(BeNil())
	})

	t.Run("the log line names the JSON type IBM sent", func(t *testing.T) {
		g := NewWithT(t)
		for raw, want := range map[string]string{
			``: "absent", ` `: "absent", `{"a":1}`: "object", ` [1]`: "array", `"r010-x"`: "string", `true`: "boolean",
			`false`: "boolean", `null`: "null", `7`: "number", `-1.5`: "number",
		} {
			g.Expect(jsonType(json.RawMessage(raw))).To(Equal(want), raw)
		}
	})

	t.Run("a model field of the wrong type is a decode error, as on the SDK path", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"id":7}`)))
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(cluster).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: GetCluster: decoding IBM's answer: ")))
	})

	// Every state of the create sequence observed on IBM Cloud: the lifecycle fields that IsControlPlaneReady and the
	// state classification read, and the control plane URL that appears only once the control plane is deployed.
	lifecycleCases := []struct {
		fixture            string
		state              string
		controlPlaneState  string
		controlPlaneHealth string
		controlPlaneStatus string
		controlPlaneURL    string
	}{
		{"iks-getCluster-deploying.json", "deploying", "deploying", "", "Deploy in progress.", ""},
		{"iks-getCluster-deployed.json", "deployed", "deployed", "", "Ready", "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{"iks-getCluster-pending.json", "pending", "deployed", "normal", "Ready", "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{"iks-getCluster-normal.json", "normal", "deployed", "normal", "Ready", "https://c111.eu-de.containers.cloud.ibm.com:30101"},
		{"roks-getCluster-deploying.json", "deploying", "deploying", "", "Deploy in progress.", ""},
		{"roks-getCluster-deployed.json", "deployed", "deployed", "", "Ready", "https://c113-e.eu-de.containers.cloud.ibm.com:30102"},
		{"roks-getCluster-pending.json", "pending", "deployed", "normal", "Ready", "https://c113-e.eu-de.containers.cloud.ibm.com:30102"},
		{"roks-getCluster-normal.json", "normal", "deployed", "normal", "Ready", "https://c113-e.eu-de.containers.cloud.ibm.com:30102"},
		// The control plane update from 4.21 to 4.22 in ca-mon: the control plane is not Ready while it runs, the
		// top-level state stays normal, and the control plane URL moves only in the answer that ends it.
		{"roks-ca-mon-getCluster-4.21-normal.json", "normal", "deployed", "normal", "Ready",
			"https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089"},
		{"roks-ca-mon-getCluster-update-requested.json", "normal", "deployed", "normal", "Version update requested.",
			"https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089"},
		{"roks-ca-mon-getCluster-updating.json", "normal", "updating", "normal", "Version update in progress.",
			"https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:30089"},
		{"roks-ca-mon-getCluster-4.22-switched.json", "normal", "deployed", "normal", "Ready",
			"https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"},
		{"roks-ca-mon-getCluster-4.22-warning.json", "warning", "deployed", "normal", "Ready",
			"https://roksclusterid0000002.api.ca-mon.containers.cloud.ibm.com:443"},
	}
	for _, tc := range lifecycleCases {
		t.Run("lifecycle of "+tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			cluster, err := service.GetCluster(context.Background(), "some-cluster", testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(cluster.State).To(Equal(tc.state))
			g.Expect(cluster.ControlPlaneState).To(Equal(tc.controlPlaneState))
			g.Expect(cluster.ControlPlaneHealth).To(Equal(tc.controlPlaneHealth))
			g.Expect(cluster.ControlPlaneStatus).To(Equal(tc.controlPlaneStatus))
			g.Expect(cluster.ControlPlaneURL).To(Equal(tc.controlPlaneURL))
		})
	}

	t.Run("request by ID carries the resource group", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")))
		service, _ := newTestService(t, fake)
		_, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v2/vpc/getCluster"))
		g.Expect(request.RawQuery).To(Equal("cluster=" + testIKSClusterID))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(request.Header.Get("Accept")).To(Equal("application/json"))
	})

	t.Run("an empty resource group is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")))
		service, limiter := newTestService(t, fake)
		for _, idOrName := range []string{testIKSClusterID, "example-test-cluster-probe-iks"} {
			_, err := service.GetCluster(context.Background(), idOrName, "")
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(HaveSuffix(string(OpGetCluster) + ": " + resourceGroupRefusal))
		}
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})

	t.Run("name lookup scoped by X-Auth-Resource-Group", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")))
		service, _ := newTestService(t, fake)
		_, err := service.GetCluster(context.Background(), "example-test-cluster-probe-iks", testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		request := fake.last(t)
		g.Expect(request.RawQuery).To(Equal("cluster=example-test-cluster-probe-iks"))
		g.Expect(request.Header.Get("X-Auth-Resource-Group")).To(Equal(testResourceGroupID))
	})

	t.Run("404 is NotFound with IBM's code and incident", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`{"incidentID":"00000000-0000-4000-8000-0000000000aa","code":"G0004","description":"The specified cluster could not be found.","type":"General"}`)
		fake := newFakeIKS(t, reply(http.StatusNotFound, body))
		service, _ := newTestService(t, fake)
		_, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpGetCluster, err)).To(Equal(ClassNotFound))
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(*apiErr).To(Equal(APIError{
			Operation:   OpGetCluster,
			StatusCode:  http.StatusNotFound,
			Code:        "G0004",
			Description: "The specified cluster could not be found.",
			IncidentID:  "00000000-0000-4000-8000-0000000000aa",
		}))
	})

	t.Run("a live cluster asked for in a resource group the credentials cannot see is NotFound, like a cluster IBM does not know (live G0004)", func(t *testing.T) {
		g := NewWithT(t)
		// Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): getCluster of a live cluster, by ID and by
		// name, with a well-formed resource group ID the credentials cannot see answered G0004 with the type and the
		// description of an unknown ID, so the class cannot tell "wrong group" from "gone" and never proves a cluster
		// gone on its own (the binding and the delete flows confirm).
		fake := newFakeIKS(t, reply(http.StatusNotFound, fixture(t, "error-G0004-cluster-in-resource-group-not-visible.json")))
		service, _ := newTestService(t, fake)
		_, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpGetCluster, err)).To(Equal(ClassNotFound))
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(apiErr.Code).To(Equal("G0004"))
		g.Expect(apiErr.Description).To(Equal("The specified cluster could not be found. If applicable, make sure that " +
			"you target the correct account and resource group."))
	})

	t.Run("an empty ID or name is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")))
		service, limiter := newTestService(t, fake)
		_, err := service.GetCluster(context.Background(), "", testResourceGroupID)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(ContainSubstring("GetCluster: the cluster ID or name is empty"))
		g.Expect(Classify(OpGetCluster, err)).To(Equal(ClassBadRequest))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})

	t.Run("a 200 without a body is an error, not an empty cluster", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(cluster).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: GetCluster: ")))
		g.Expect(Classify(OpGetCluster, err)).To(Equal(ClassTransient))
	})
}

const (
	// testVPCID and testSubnetID are synthetic VPC and subnet IDs.
	testVPCID    = "r010-00000000-0000-4000-8000-000000000011"
	testSubnetID = "02b7-00000000-0000-4000-8000-000000000002"
	// testCOSCRN is a synthetic Cloud Object Storage instance CRN.
	testCOSCRN = "crn:v1:bluemix:public:cloud-object-storage:global:a/00000000000000000000000000000000:00000000-0000-4000-8000-000000000020::"
	// synthesizedA0656 is an A0656 body. The code is the one observed on IBM Cloud; the description and incident are
	// synthesized, because no A0656 body was kept and Classify reads only the code.
	synthesizedA0656 = `{"incidentID":"00000000-0000-4000-8000-0000000000bb","code":"A0656","description":"synthesized: the infrastructure API key cannot be created","type":"Authentication"}`
)

// iksCreateRequest is a valid IKS CreateClusterRequest.
func iksCreateRequest() CreateClusterRequest {
	return CreateClusterRequest{
		Name:            "managed-iks",
		ResourceGroupID: testResourceGroupID,
		KubeVersion:     "1.36",
		WorkerPool: InitialWorkerPool{
			Name:               "default",
			Flavor:             "bx2.4x16",
			VPCID:              testVPCID,
			WorkerCountPerZone: 1,
			Zones:              []ZoneSubnet{{Zone: "eu-de-1", SubnetID: testSubnetID}},
		},
	}
}

func TestCreateCluster(t *testing.T) {
	created := fixture(t, "createCluster-201-non-critical-errors.json")

	t.Run("IKS body and headers", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testIKSClusterID+`"}`)))
		service, _ := newTestService(t, fake)
		result, err := service.CreateCluster(context.Background(), iksCreateRequest())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(*result).To(Equal(CreateClusterResult{ClusterID: testIKSClusterID}))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodPost))
		g.Expect(request.Path).To(Equal("/global/v2/vpc/createCluster"))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Get("X-Auth-Resource-Group")).To(Equal(testResourceGroupID))
		g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
		g.Expect(string(request.Body)).To(MatchJSON(`{
			"name": "managed-iks",
			"kubeVersion": "1.36",
			"provider": "vpc-gen2",
			"disablePublicServiceEndpoint": false,
			"disableOutboundTrafficProtection": false,
			"workerPool": {
				"name": "default",
				"flavor": "bx2.4x16",
				"vpcID": "` + testVPCID + `",
				"workerCount": 1,
				"zones": [{"id": "eu-de-1", "subnetID": "` + testSubnetID + `"}]
			}
		}`))
	})

	t.Run("ROKS body carries COS, entitlement and networks, and no pool name or OS", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":"`+testROKSClusterID+`"}`)))
		service, _ := newTestService(t, fake)
		req := iksCreateRequest()
		req.Name = "managed-roks"
		req.KubeVersion = "4.21_openshift"
		req.DisablePublicServiceEndpoint = true
		req.PodSubnet = "172.17.64.0/18"
		req.ServiceSubnet = "172.21.0.0/16"
		req.COSInstanceCRN = testCOSCRN
		req.DefaultWorkerPoolEntitlement = "ocp_entitled"
		req.WorkerPool.Name = ""
		req.WorkerPool.WorkerCountPerZone = 2
		req.WorkerPool.Zones = append(req.WorkerPool.Zones, ZoneSubnet{Zone: "eu-de-2", SubnetID: "02b7-00000000-0000-4000-8000-000000000003"})
		result, err := service.CreateCluster(context.Background(), req)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(result.ClusterID).To(Equal(testROKSClusterID))
		g.Expect(string(fake.last(t).Body)).To(MatchJSON(`{
			"name": "managed-roks",
			"kubeVersion": "4.21_openshift",
			"provider": "vpc-gen2",
			"disablePublicServiceEndpoint": true,
			"disableOutboundTrafficProtection": false,
			"podSubnet": "172.17.64.0/18",
			"serviceSubnet": "172.21.0.0/16",
			"cosInstanceCRN": "` + testCOSCRN + `",
			"defaultWorkerPoolEntitlement": "ocp_entitled",
			"workerPool": {
				"flavor": "bx2.4x16",
				"vpcID": "` + testVPCID + `",
				"workerCount": 2,
				"zones": [
					{"id": "eu-de-1", "subnetID": "` + testSubnetID + `"},
					{"id": "eu-de-2", "subnetID": "02b7-00000000-0000-4000-8000-000000000003"}
				]
			}
		}`))
	})

	t.Run("an answer CAPIBM cannot decode leaves the outcome unknown", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{"clusterID":7}`)))
		service, _ := newTestService(t, fake)
		result, err := service.CreateCluster(context.Background(), iksCreateRequest())
		g.Expect(result).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("with a body CAPIBM cannot decode")))
		g.Expect(err).To(MatchError(ContainSubstring("the outcome of this create attempt is unknown")))
		g.Expect(Classify(OpCreateCluster, err)).To(Equal(ClassTransient))
		g.Expect(fake.received()).To(HaveLen(1))
	})

	t.Run("createCluster 201 non-critical errors decoded", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, created))
		service, _ := newTestService(t, fake)
		result, err := service.CreateCluster(context.Background(), iksCreateRequest())
		g.Expect(err).ToNot(HaveOccurred(), "a 201 with non_critical_errors is a success: IBM created the cluster")
		g.Expect(result.ClusterID).To(Equal(testIKSClusterID))
		g.Expect(result.IncidentID).To(Equal("00000000-0000-4000-8000-0000000000e1"))
		g.Expect(result.NonCriticalErrors).To(HaveLen(1))
		message := result.NonCriticalErrors[0]
		g.Expect(message.Code).To(Equal("E49df"))
		g.Expect(message.Type).To(Equal("Provisioning"))
		g.Expect(message.Description).To(HavePrefix("Your cluster cannot pull images from the IBM Cloud Container Registry"))
		g.Expect(message.RecoveryCLI).ToNot(BeEmpty())
	})

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "createCluster A0656 with 400 is InfrastructureKeyNotCreatable", status: http.StatusBadRequest, body: []byte(synthesizedA0656), expected: ClassInfrastructureKeyNotCreatable},
		{name: "createCluster A0656 with 403 is InfrastructureKeyNotCreatable", status: http.StatusForbidden, body: []byte(synthesizedA0656), expected: ClassInfrastructureKeyNotCreatable},
		{name: "createCluster 403 is InfrastructureKeyDenied", status: http.StatusForbidden, body: []byte(`{"code":"","description":"The credentials set for the region and resource group have insufficient permissions."}`), expected: ClassInfrastructureKeyDenied},
		{name: "409 E0007 is ClusterNameExists", status: http.StatusConflict, body: []byte(`{"code":"E0007","description":"The cluster name is already in use."}`), expected: ClassClusterNameExists},
		{name: "live 400 P4102 subnet not found is BadRequest", status: http.StatusBadRequest, body: fixture(t, "error-P4102-subnet-not-found.json"), expected: ClassBadRequest},
		{name: "live 400 E7278 ROKS without COS is BadRequest", status: http.StatusBadRequest, body: fixture(t, "error-E7278-roks-no-cos.json"), expected: ClassBadRequest},
		{name: "401 is Unauthorized", status: http.StatusUnauthorized, body: []byte(`{"code":"G0001","description":"You must specify an IAM token as an Authorization header."}`), expected: ClassUnauthorized},
		{name: "429 is RateLimited", status: http.StatusTooManyRequests, body: nil, expected: ClassRateLimited},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			result, err := service.CreateCluster(context.Background(), iksCreateRequest())
			g.Expect(result).To(BeNil())
			g.Expect(Classify(OpCreateCluster, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1), "CreateCluster is sent exactly once")
		})
	}

	t.Run("a POST answered 500 is sent exactly once and is Transient", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusInternalServerError, []byte(`{"code":"E0004","description":"Internal error."}`)))
		service, limiter := newTestService(t, fake)
		_, err := service.CreateCluster(context.Background(), iksCreateRequest())
		g.Expect(Classify(OpCreateCluster, err)).To(Equal(ClassTransient))
		g.Expect(fake.received()).To(HaveLen(1))
		g.Expect(limiter.count()).To(Equal(1))
	})

	t.Run("a 201 without clusterID leaves the outcome unknown", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{}`)))
		service, _ := newTestService(t, fake)
		result, err := service.CreateCluster(context.Background(), iksCreateRequest())
		g.Expect(result).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("without a clusterID; the outcome of this create attempt is unknown")))
		g.Expect(Classify(OpCreateCluster, err)).To(Equal(ClassTransient))
	})

	validationCases := []struct {
		name     string
		mutate   func(r *CreateClusterRequest)
		messages []string
	}{
		{name: "empty name", mutate: func(r *CreateClusterRequest) { r.Name = "" }, messages: []string{"Name is empty"}},
		{name: "empty resource group", mutate: func(r *CreateClusterRequest) { r.ResourceGroupID = "" }, messages: []string{"ResourceGroupID is empty", "X-Auth-Resource-Group"}},
		{name: "empty version", mutate: func(r *CreateClusterRequest) { r.KubeVersion = "" }, messages: []string{`KubeVersion is empty; pass a minor such as "1.36"`}},
		{name: "unknown entitlement", mutate: func(r *CreateClusterRequest) { r.DefaultWorkerPoolEntitlement = "cloud_pak" }, messages: []string{`DefaultWorkerPoolEntitlement "cloud_pak" is not supported`}},
		// Only the form of the network plugin is checked: IBM decides which plugins it offers (a name IBM does not document
		// is sent, TestCreateClusterCompatKeys).
		{name: "network plugin with a separator", mutate: func(r *CreateClusterRequest) { r.NetworkPlugin = "OVN-Kubernetes" },
			messages: []string{`NetworkPlugin "OVN-Kubernetes" is not an IBM network plugin name; pass at most 32 letters and ` +
				`digits starting with a letter, for example "Calico" or "OVNKubernetes", or "" for IBM's default`}},
		{name: "network plugin starting with a digit", mutate: func(r *CreateClusterRequest) { r.NetworkPlugin = "1Calico" },
			messages: []string{`NetworkPlugin "1Calico" is not an IBM network plugin name`}},
		{name: "network plugin longer than the API allows", mutate: func(r *CreateClusterRequest) { r.NetworkPlugin = strings.Repeat("C", 33) },
			messages: []string{"is not an IBM network plugin name; pass at most 32 letters and digits"}},
		{
			name:     "five security groups",
			mutate:   func(r *CreateClusterRequest) { r.SecurityGroupIDs = []string{"sg-1", "sg-2", "sg-3", "sg-4", "sg-5"} },
			messages: []string{"SecurityGroupIDs lists 5 security groups; IBM applies at most 4 besides its own kube-<clusterID> group"},
		},
		{name: "empty security group ID", mutate: func(r *CreateClusterRequest) { r.SecurityGroupIDs = []string{"sg-1", ""} },
			messages: []string{"SecurityGroupIDs[1] is empty"}},
		{name: "security group listed twice", mutate: func(r *CreateClusterRequest) { r.SecurityGroupIDs = []string{"sg-1", "sg-1"} },
			messages: []string{`SecurityGroupIDs[1] "sg-1" appears twice`}},
		{name: "empty flavor", mutate: func(r *CreateClusterRequest) { r.WorkerPool.Flavor = "" }, messages: []string{"WorkerPool.Flavor is empty"}},
		{name: "lower-case operating system", mutate: func(r *CreateClusterRequest) { r.WorkerPool.OperatingSystem = "rhcos" },
			messages: []string{`WorkerPool.OperatingSystem "rhcos" is not an IBM operating system name`}},
		{name: "empty VPC", mutate: func(r *CreateClusterRequest) { r.WorkerPool.VPCID = "" }, messages: []string{"WorkerPool.VPCID is empty"}},
		{name: "zero workers per zone", mutate: func(r *CreateClusterRequest) { r.WorkerPool.WorkerCountPerZone = 0 }, messages: []string{"WorkerPool.WorkerCountPerZone is 0; pass at least 1"}},
		{name: "no zones", mutate: func(r *CreateClusterRequest) { r.WorkerPool.Zones = nil }, messages: []string{"WorkerPool.Zones is empty"}},
		{name: "zone without name and subnet", mutate: func(r *CreateClusterRequest) { r.WorkerPool.Zones = []ZoneSubnet{{}} }, messages: []string{"WorkerPool.Zones[0].Zone is empty", "WorkerPool.Zones[0].SubnetID is empty"}},
		{
			name: "zone listed twice",
			mutate: func(r *CreateClusterRequest) {
				r.WorkerPool.Zones = append(r.WorkerPool.Zones, ZoneSubnet{Zone: "eu-de-1", SubnetID: testSubnetID})
			},
			messages: []string{`WorkerPool.Zones[1].Zone "eu-de-1" appears twice`},
		},
		{
			name:     "every problem is reported at once",
			mutate:   func(r *CreateClusterRequest) { *r = CreateClusterRequest{} },
			messages: []string{"Name is empty", "ResourceGroupID is empty", "KubeVersion is empty", "WorkerPool.Flavor is empty", "WorkerPool.Zones is empty"},
		},
	}
	for _, tc := range validationCases {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusCreated, created))
			service, limiter := newTestService(t, fake)
			req := iksCreateRequest()
			tc.mutate(&req)
			_, err := service.CreateCluster(context.Background(), req)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			for _, message := range tc.messages {
				g.Expect(err.Error()).To(ContainSubstring(message))
			}
			g.Expect(Classify(OpCreateCluster, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

func TestListVersions(t *testing.T) {
	t.Run("decodes the live versions list", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "versions.json")))
		service, _ := newTestService(t, fake)
		versions, err := service.ListVersions(context.Background())
		g.Expect(err).ToNot(HaveOccurred())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v1/versions"))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(versions.Kubernetes).To(HaveLen(4))
		g.Expect(versions.OpenShift).To(HaveLen(5))
		g.Expect(versions.Kubernetes[0]).To(Equal(ReleaseVersion{Major: 1, Minor: 34, Patch: 12, EndOfService: "2027-01-20T23:59:59+0000"}))
		g.Expect(versions.OpenShift[0]).To(Equal(ReleaseVersion{Major: 4, Minor: 18, Patch: 56}))
		g.Expect(versions.Kubernetes).To(ContainElement(ReleaseVersion{Major: 1, Minor: 36, Patch: 5, Default: true}))
	})

	t.Run("missing lists decode as empty", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"kubernetes":[]}`)))
		service, _ := newTestService(t, fake)
		versions, err := service.ListVersions(context.Background())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(versions.Kubernetes).To(BeEmpty())
		g.Expect(versions.OpenShift).To(BeEmpty())
	})

	t.Run("5xx is Transient", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusServiceUnavailable, nil))
		service, _ := newTestService(t, fake)
		_, err := service.ListVersions(context.Background())
		g.Expect(Classify(OpListVersions, err)).To(Equal(ClassTransient))
	})
}

func TestDeleteCluster(t *testing.T) {
	// The persistent storage choice decides deleteResources, which is always sent: a request without it would leave
	// IBM's default in charge of the data. The registry bucket choice decides deleteOpenShiftRegistryCOSBucket: nothing
	// for NoRegistryBucket (an IKS cluster, and a ROKS cluster whose bucket the control plane keeps), false for
	// RetainRegistryBucket, true for DeleteRegistryBucket. url.Values encodes the query sorted by name.
	optionCases := []struct {
		name      string
		options   DeleteClusterOptions
		wantQuery string
	}{
		{name: "IKS, Retain asks IBM to keep the storage and names no registry bucket",
			options: DeleteClusterOptions{PersistentStorage: RetainPersistentStorage}, wantQuery: "deleteResources=false"},
		{name: "IKS, Delete asks IBM to delete the storage and names no registry bucket",
			options: DeleteClusterOptions{PersistentStorage: DeletePersistentStorage}, wantQuery: "deleteResources=true"},
		{name: "ROKS, the control plane's Retain for the registry bucket sends no bucket parameter",
			options:   DeleteClusterOptions{PersistentStorage: DeletePersistentStorage, RegistryBucket: NoRegistryBucket},
			wantQuery: "deleteResources=true"},
		{name: "ROKS, an explicit false for the registry bucket asks IBM to keep it",
			options:   DeleteClusterOptions{PersistentStorage: RetainPersistentStorage, RegistryBucket: RetainRegistryBucket},
			wantQuery: "deleteOpenShiftRegistryCOSBucket=false&deleteResources=false"},
		{name: "ROKS, Delete for both asks IBM to delete the storage and the registry bucket",
			options:   DeleteClusterOptions{PersistentStorage: DeletePersistentStorage, RegistryBucket: DeleteRegistryBucket},
			wantQuery: "deleteOpenShiftRegistryCOSBucket=true&deleteResources=true"},
		{name: "ROKS, the two choices are independent: keep the storage, delete the registry bucket",
			options:   DeleteClusterOptions{PersistentStorage: RetainPersistentStorage, RegistryBucket: DeleteRegistryBucket},
			wantQuery: "deleteOpenShiftRegistryCOSBucket=true&deleteResources=false"},
		{name: "ROKS, the two choices are independent: delete the storage, an explicit false for the registry bucket",
			options:   DeleteClusterOptions{PersistentStorage: DeletePersistentStorage, RegistryBucket: RetainRegistryBucket},
			wantQuery: "deleteOpenShiftRegistryCOSBucket=false&deleteResources=true"},
	}
	for _, tc := range optionCases {
		t.Run("DELETE by ID with the resource group: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
			service, limiter := newTestService(t, fake)
			g.Expect(service.DeleteCluster(context.Background(), testIKSClusterID, testResourceGroupID, tc.options)).To(Succeed())
			g.Expect(fake.received()).To(HaveLen(1), "DeleteCluster is sent exactly once")
			g.Expect(limiter.count()).To(Equal(1), "the request passes the limiter")
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodDelete))
			g.Expect(request.Path).To(Equal("/global/v1/clusters/" + testIKSClusterID))
			g.Expect(request.RawQuery).To(Equal(tc.wantQuery))
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
			g.Expect(request.Header.Get("X-Auth-Resource-Group")).To(Equal(testResourceGroupID))
			g.Expect(request.Body).To(BeEmpty())
		})
	}

	t.Run("an empty resource group is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		service, limiter := newTestService(t, fake)
		err := service.DeleteCluster(context.Background(), testROKSClusterID, "",
			DeleteClusterOptions{PersistentStorage: RetainPersistentStorage, RegistryBucket: RetainRegistryBucket})
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(HaveSuffix(string(OpDeleteCluster) + ": " + resourceGroupRefusal))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})

	// The delete flow maps these classes itself and never treats one as terminal.
	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "404 is NotFound", status: http.StatusNotFound, body: []byte(`{"code":"G0004","description":"The specified cluster could not be found."}`), expected: ClassNotFound},
		{name: "409 keeps its status for WaitingForIBMDeletion", status: http.StatusConflict, body: []byte(`{"code":"E0d02","description":"synthesized conflict"}`), expected: ClassUnknown},
		{name: "400 is BadRequest", status: http.StatusBadRequest, body: nil, expected: ClassBadRequest},
		{name: "403 is PermissionDenied", status: http.StatusForbidden, body: nil, expected: ClassPermissionDenied},
		{name: "500 is Transient", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.DeleteCluster(context.Background(), testIKSClusterID, testResourceGroupID,
				DeleteClusterOptions{PersistentStorage: RetainPersistentStorage, RegistryBucket: DeleteRegistryBucket})
			g.Expect(Classify(OpDeleteCluster, err)).To(Equal(tc.expected))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.StatusCode).To(Equal(tc.status))
			g.Expect(apiErr.Operation).To(Equal(OpDeleteCluster))
			g.Expect(fake.received()).To(HaveLen(1), "DeleteCluster is sent exactly once: the SDK's retries stay off")
		})
	}

	t.Run("an empty cluster ID is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		service, limiter := newTestService(t, fake)
		err := service.DeleteCluster(context.Background(), "", testResourceGroupID,
			DeleteClusterOptions{PersistentStorage: RetainPersistentStorage})
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(ContainSubstring("DeleteCluster: the cluster ID is empty"))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})

	// A choice that is neither Retain nor Delete, including the zero value of a forgotten argument and the API's
	// lower-case typo, is refused before anything is sent: the data's fate is never guessed.
	for _, storage := range []PersistentStorage{"", "delete", "true", "Keep"} {
		t.Run(`the persistent storage choice "`+string(storage)+`" is refused before sending`, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
			service, limiter := newTestService(t, fake)
			err := service.DeleteCluster(context.Background(), testIKSClusterID, testResourceGroupID,
				DeleteClusterOptions{PersistentStorage: storage})
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(`DeleteCluster: the persistent storage choice "` + string(storage) +
				`" is neither "Retain" nor "Delete"; pass the IBMCloudManagedControlPlane's spec.deletion.persistentStorage`))
			g.Expect(err.Error()).NotTo(ContainSubstring("registry bucket"), "a valid registry bucket choice is not reported")
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}

	// A registry bucket choice other than none, Retain or Delete is refused the same way: the registry's images are
	// never deleted on a guess, and a lower-case typo is not Delete.
	for _, bucket := range []RegistryBucket{"delete", "true", "false", "Keep"} {
		t.Run(`the registry bucket choice "`+string(bucket)+`" is refused before sending`, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
			service, limiter := newTestService(t, fake)
			err := service.DeleteCluster(context.Background(), testROKSClusterID, testResourceGroupID,
				DeleteClusterOptions{PersistentStorage: DeletePersistentStorage, RegistryBucket: bucket})
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(`DeleteCluster: the registry bucket choice "` + string(bucket) +
				`" is none of "" (sends no deleteOpenShiftRegistryCOSBucket: an IKS cluster, or a ROKS cluster whose bucket ` +
				`is to be kept), "Retain" (sends false) and "Delete" (sends true); derive it from the ` +
				`IBMCloudManagedControlPlane's spec.deletion.registryBucket`))
			g.Expect(Classify(OpDeleteCluster, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}

	t.Run("every invalid choice is reported at once", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		service, _ := newTestService(t, fake)
		err := service.DeleteCluster(context.Background(), testROKSClusterID, testResourceGroupID, DeleteClusterOptions{RegistryBucket: "yes"})
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(ContainSubstring(`the persistent storage choice "" is neither`))
		g.Expect(err.Error()).To(ContainSubstring(`; the registry bucket choice "yes" is none of`))
		g.Expect(fake.received()).To(BeEmpty())
	})
}

// TestDeleteClusterMatchesTheSDKRequest proves the COMPAT claim of Service.DeleteCluster: without a registry bucket
// choice (an IKS cluster, and a ROKS cluster whose bucket the control plane keeps) the compat request is the request of
// the SDK's own RemoveClusterWithContext, sent through the same client: the same method, path, query, body and every
// header, so that switching back to the SDK method once it carries deleteOpenShiftRegistryCOSBucket changes nothing on
// the wire for those deletions, and the default ROKS deletion is the SDK's own request today.
func TestDeleteClusterMatchesTheSDKRequest(t *testing.T) {
	testCases := []struct {
		name            string
		storage         PersistentStorage
		resourceGroupID string
	}{
		{name: "Retain with a resource group", storage: RetainPersistentStorage, resourceGroupID: testResourceGroupID},
		{name: "Delete with a resource group", storage: DeletePersistentStorage, resourceGroupID: testResourceGroupID},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
			service, _ := newTestService(t, fake)

			deleteResources, ok := tc.storage.deleteResources()
			g.Expect(ok).To(BeTrue())
			sdkOptions := &kubernetesserviceapiv1.RemoveClusterOptions{
				IdOrName:           core.StringPtr(testIKSClusterID),
				DeleteResources:    core.StringPtr(deleteResources),
				XAuthResourceGroup: core.StringPtr(tc.resourceGroupID),
			}
			_, err := service.sdk.RemoveClusterWithContext(context.Background(), sdkOptions)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(service.DeleteCluster(context.Background(), testIKSClusterID, tc.resourceGroupID,
				DeleteClusterOptions{PersistentStorage: tc.storage})).To(Succeed())

			requests := fake.received()
			g.Expect(requests).To(HaveLen(2))
			sdkRequest, compatRequest := requests[0], requests[1]
			g.Expect(compatRequest.Method).To(Equal(sdkRequest.Method))
			g.Expect(compatRequest.Path).To(Equal(sdkRequest.Path))
			g.Expect(compatRequest.RawQuery).To(Equal(sdkRequest.RawQuery))
			g.Expect(compatRequest.Body).To(Equal(sdkRequest.Body))
			g.Expect(compatRequest.Header).To(Equal(sdkRequest.Header), "every header, Authorization, "+
				"X-Auth-Resource-Group and the User-Agent included")
			// GetSdkHeaders sets the SDK's generic User-Agent on both; CAPIBM's default header replaces it on both.
			g.Expect(compatRequest.Header.Get("User-Agent")).To(Equal(testUserAgent))
		})
	}
}

// TestListClusters pins the account-wide listing: GET /v2/vpc/getClusters?provider=vpc-gen2 without
// X-Auth-Resource-Group, decoded to the ID, name, resource group and state of every listed cluster. The fixture's first
// entry is a scrubbed live listing (observed on IBM Cloud 2026-11-28, eu-de, IKS 1.37); the second is that entry moved to
// another resource group and to state deleting, and the third has no ID: both are synthetic, because no listing with two
// resource groups, or with an entry without an ID, has been observed.
func TestListClusters(t *testing.T) {
	t.Run("lists every cluster of the account without a resource group header", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "listClusters-two-groups.json")))
		service, limiter := newTestService(t, fake)
		clusters, err := service.ListClusters(context.Background())
		g.Expect(err).ToNot(HaveOccurred())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v2/vpc/getClusters"))
		g.Expect(request.RawQuery).To(Equal("provider=vpc-gen2"), "every location: no location filter")
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(BeEmpty(),
			"the request names no cluster, and without the header IBM lists the clusters of every resource group")
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(limiter.count()).To(Equal(1))
		g.Expect(clusters).To(Equal([]ListedCluster{
			{ID: testIKSClusterID, Name: "example-test-cluster-probe-iks", ResourceGroupID: testResourceGroupID, State: "normal"},
			{ID: testROKSClusterID, Name: "example-test-cluster-probe-roks", ResourceGroupID: "fedcba9876543210fedcba9876543210",
				State: "deleting"},
		}), "an entry without an ID is dropped: no caller can match it")
	})

	t.Run("an empty listing is an empty list", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`[]`)))
		service, _ := newTestService(t, fake)
		clusters, err := service.ListClusters(context.Background())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(clusters).To(BeEmpty())
	})

	t.Run("IBM's errors are APIErrors of ListClusters", func(t *testing.T) {
		testCases := []struct {
			status   int
			expected ErrorClass
		}{
			{status: http.StatusUnauthorized, expected: ClassUnauthorized},
			{status: http.StatusForbidden, expected: ClassPermissionDenied},
			{status: http.StatusServiceUnavailable, expected: ClassTransient},
		}
		for _, tc := range testCases {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, []byte(`{"code":"G0001","description":"test"}`)))
			service, _ := newTestService(t, fake)
			_, err := service.ListClusters(context.Background())
			g.Expect(Classify(OpListClusters, err)).To(Equal(tc.expected), "HTTP %d", tc.status)
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.Operation).To(Equal(OpListClusters))
			g.Expect(fake.received()).To(HaveLen(1), "a GET is sent once: the SDK's retries stay off")
		}
	})
}

// servePath returns a handler that answers status and body on path and 404 on any other path, so that a test also
// proves which path a method calls.
func servePath(path string, status int, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != path {
			reply(http.StatusNotFound, []byte(`{"code":"test","description":"unexpected path"}`))(w, r)
			return
		}
		reply(status, body)(w, r)
	}
}

// The getWorkerPools fixtures were captured on GET /v2/vpc/getWorkerPools, while ListWorkerPools calls the SDK's
// GET /v2/getWorkerPools, so the fake serves the /v2/vpc bodies on the SDK's path: both answer the same array of pools
// with the same zone schema (the swagger's GetCombinedWorkerPoolResponse), and the e2e lanes listed pools through the SDK
// path on IBM Cloud.
func TestListWorkerPools(t *testing.T) {
	iksPool := WorkerPool{
		ID:              testIKSClusterID + "-00000a1",
		Name:            "example-test-cluster-pool",
		Flavor:          "cx2.2x4",
		SizePerZone:     1,
		Zones:           []WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 1, AutobalanceEnabled: true}},
		IsBalanced:      true,
		OperatingSystem: "UBUNTU_24_64",
	}
	roksDeploying := WorkerPool{
		ID:              testROKSClusterID + "-00000b2",
		Name:            "default",
		Flavor:          "bx2.4x16",
		SizePerZone:     2,
		Zones:           []WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 0, AutobalanceEnabled: true}},
		IsBalanced:      true,
		OperatingSystem: "RHCOS",
	}
	decodeCases := []struct {
		fixture  string
		expected WorkerPool
	}{
		{fixture: "iks-getWorkerPools-normal.json", expected: iksPool},
		{fixture: "iks-getWorkerPools-deploying.json", expected: iksPool},
		{fixture: "iks-getWorkerPools-deployed.json", expected: iksPool},
		{fixture: "iks-getWorkerPools-pending.json", expected: iksPool},
		// Right after create the zone count lags the pool's per-zone size (observed on IBM Cloud).
		{fixture: "roks-getWorkerPools-deploying.json", expected: roksDeploying},
	}
	for _, tc := range decodeCases {
		t.Run("decodes "+tc.fixture+" as an array", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/getWorkerPools", http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			pools, err := service.ListWorkerPools(context.Background(), "some-cluster", testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(pools).To(Equal([]WorkerPool{tc.expected}))
		})
	}

	// The pools around a removal by name, a resize to 0 and a pool removal, as IBM listed them (observed on IBM Cloud
	// 2026-11-26, IKS 1.36, eu-de): removeWorker keeps the pool's size per zone and turns autobalanceEnabled off for the
	// worker's zone only; the pool is unbalanced once a zone holds fewer workers than the size; the resize to the size the
	// zones hold turns autobalance back on everywhere; a removed pool is listed as deleting until IBM frees its name; a
	// pool resized to 0 stays listed.
	zone := func(id string, count int64, autobalance bool) WorkerPoolZone {
		return WorkerPoolZone{ID: id, WorkerCount: count, AutobalanceEnabled: autobalance}
	}
	livePool := func(suffix, name string, size int64, balanced bool, zones ...WorkerPoolZone) WorkerPool {
		return WorkerPool{ID: testIKSClusterID + "-" + suffix, Name: name, Flavor: "cx2.2x4", SizePerZone: size, Zones: zones,
			IsBalanced: balanced, OperatingSystem: "UBUNTU_24_64"}
	}
	deleting := livePool("130af6a", "example-test-cluster-nwr-p1", 1, true, zone("eu-de-1", 1, true))
	deleting.ActualState = "deleting"
	liveCases := []struct {
		fixture  string
		expected []WorkerPool
	}{
		{fixture: "iks-getWorkerPools-removeWorker-autobalance-off.json", expected: []WorkerPool{
			livePool("e981877", "default", 2, true, zone("eu-de-1", 2, false), zone("eu-de-2", 2, true))}},
		{fixture: "iks-getWorkerPools-removeWorker-unbalanced.json", expected: []WorkerPool{
			livePool("e981877", "default", 2, false, zone("eu-de-1", 1, false), zone("eu-de-2", 2, true))}},
		{fixture: "iks-getWorkerPools-resize-after-remove-balanced.json", expected: []WorkerPool{
			livePool("e981877", "default", 1, true, zone("eu-de-1", 1, true), zone("eu-de-2", 1, true))}},
		{fixture: "iks-getWorkerPools-pool-deleting.json", expected: []WorkerPool{deleting,
			livePool("e981877", "default", 2, true, zone("eu-de-1", 2, true), zone("eu-de-2", 2, true))}},
		{fixture: "iks-getWorkerPools-default-size-zero.json", expected: []WorkerPool{
			livePool("02acb28", "example-test-cluster-nwr-p1", 1, true, zone("eu-de-1", 1, true)),
			livePool("e981877", "default", 0, true, zone("eu-de-1", 0, true), zone("eu-de-2", 0, true))}},
		{fixture: "iks-getWorkerPools-zone-empty-autobalance-off.json", expected: []WorkerPool{
			livePool("02acb28", "example-test-cluster-nwr-p1", 0, true, zone("eu-de-1", 0, true)),
			livePool("e981877", "default", 2, false, zone("eu-de-1", 2, true), zone("eu-de-2", 0, false))}},
	}
	for _, tc := range liveCases {
		t.Run("decodes the live "+tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/getWorkerPools", http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			pools, err := service.ListWorkerPools(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(pools).To(Equal(tc.expected))
		})
	}

	t.Run("request shape", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/getWorkerPools", http.StatusOK, fixture(t, "roks-getWorkerPools-normal.json")))
		service, _ := newTestService(t, fake)
		pools, err := service.ListWorkerPools(context.Background(), testROKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(pools).To(HaveLen(1))
		g.Expect(pools[0].Zones).To(Equal([]WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 2, AutobalanceEnabled: true}}))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.RawQuery).To(Equal("cluster=" + testROKSClusterID))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Values("X-Region")).To(BeEmpty())
	})

	t.Run("pool lifecycle and autoscale flags", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`[{"id":"p1","poolName":"gone","lifecycle":{"actualState":"deleting"},"autoscaleEnabled":true,"isBalanced":false,"workerCount":3}]`)
		fake := newFakeIKS(t, servePath("/global/v2/getWorkerPools", http.StatusOK, body))
		service, _ := newTestService(t, fake)
		pools, err := service.ListWorkerPools(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(pools).To(Equal([]WorkerPool{{ID: "p1", Name: "gone", ActualState: "deleting", SizePerZone: 3, AutoscaleEnabled: true}}))
	})

	t.Run("no pools", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/getWorkerPools", http.StatusOK, []byte(`[]`)))
		service, _ := newTestService(t, fake)
		pools, err := service.ListWorkerPools(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(pools).To(BeEmpty())
	})

	t.Run("404 is NotFound", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusNotFound, []byte(`{"code":"G0004","description":"The specified cluster could not be found."}`)))
		service, _ := newTestService(t, fake)
		_, err := service.ListWorkerPools(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpListWorkerPools, err)).To(Equal(ClassNotFound))
	})

	// IBM's answers to a wrong X-Auth-Resource-Group (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537 cx2.2x4;
	// getWorkers and getKubeconfig answered the same): a well-formed resource group ID the credentials cannot see is a
	// 404 A0022 that says nothing about the cluster or pool, so it is never NotFound, which the pool and delete paths
	// read as "gone"; a value that is no resource group ID is a 400 A0020.
	wrongGroup := []struct {
		name, fixture string
		status        int
		code          string
		expected      ErrorClass
	}{
		{name: "a resource group the credentials cannot see is PermissionDenied (live A0022), never NotFound",
			fixture: "error-A0022-getWorkerPools-resource-group-not-found.json", status: http.StatusNotFound, code: "A0022",
			expected: ClassPermissionDenied},
		{name: "a value that is no resource group ID is BadRequest (live A0020)",
			fixture: "error-A0020-getWorkerPools-not-a-resource-group.json", status: http.StatusBadRequest, code: "A0020",
			expected: ClassBadRequest},
	}
	for _, tc := range wrongGroup {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			_, err := service.ListWorkerPools(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(Classify(OpListWorkerPools, err)).To(Equal(tc.expected))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.StatusCode).To(Equal(tc.status))
			g.Expect(apiErr.Code).To(Equal(tc.code))
		})
	}

	t.Run("an empty cluster ID is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`[]`)))
		service, limiter := newTestService(t, fake)
		_, err := service.ListWorkerPools(context.Background(), "", testResourceGroupID)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})
}

func TestListWorkers(t *testing.T) {
	iksNormal := Worker{
		ID:                     "kube-" + testIKSClusterID + "-exampletest-example-0000015f",
		PoolID:                 testIKSClusterID + "-00000a1",
		Zone:                   "eu-de-1",
		ActualState:            "deployed",
		HealthState:            "normal",
		KubeVersionActual:      "1.36.5_1540",
		KubeVersionTarget:      "1.36.5_1540",
		KubeVersionDesired:     "1.36.5_1540",
		ActualOperatingSystem:  "UBUNTU_24_64",
		DesiredOperatingSystem: "UBUNTU_24_64",
	}
	roksPending := func(suffix string) Worker {
		return Worker{
			ID:                 "kube-" + testROKSClusterID + "-exampletest-default-" + suffix,
			PoolID:             testROKSClusterID + "-00000b2",
			Zone:               "eu-de-1",
			ActualState:        "provision_pending",
			KubeVersionTarget:  "4.21.40_1540_openshift",
			KubeVersionDesired: "4.21.40_1540_openshift",
			// IBM reported no actual operating system yet for these provision_pending workers (observed on IBM Cloud).
			DesiredOperatingSystem: "RHCOS",
		}
	}
	decodeCases := []struct {
		fixture  string
		expected []Worker
	}{
		{fixture: "iks-getWorkers-normal.json", expected: []Worker{iksNormal}},
		{fixture: "roks-getWorkers-deployed.json", expected: []Worker{roksPending("000001ec"), roksPending("0000029f")}},
		{fixture: "roks-getWorkers-deploying.json", expected: []Worker{}},
	}
	for _, tc := range decodeCases {
		t.Run("decodes "+tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			workers, err := service.ListWorkers(context.Background(), "some-cluster", testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(workers).To(Equal(tc.expected))
		})
	}

	stateCases := []struct {
		fixture string
		states  []string
	}{
		{fixture: "iks-getWorkers-deploying.json", states: []string{"provisioning"}},
		{fixture: "iks-getWorkers-deployed.json", states: []string{"provisioning"}},
		{fixture: "iks-getWorkers-pending.json", states: []string{"provisioning"}},
		{fixture: "roks-getWorkers-pending.json", states: []string{"provisioning", "provisioning"}},
		{fixture: "roks-getWorkers-normal.json", states: []string{"deployed", "deployed"}},
	}
	for _, tc := range stateCases {
		t.Run("states of "+tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			workers, err := service.ListWorkers(context.Background(), "some-cluster", testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			states := make([]string, 0, len(workers))
			for _, worker := range workers {
				states = append(states, worker.ActualState)
				g.Expect(worker.PendingOperation).To(BeEmpty(), "pendingOperation is empty on every probed worker")
			}
			g.Expect(states).To(Equal(tc.states))
		})
	}

	// A removal by name, a replace and a resize down as IBM listed them (observed on IBM Cloud 2026-11-26, IKS 1.36,
	// eu-de): pendingOperation is "delete" on a worker IBM accepted a removeWorker or a replaceWorker for, until it is
	// deleting, and empty on every other worker, the victims of a resize down included.
	liveCases := []struct {
		fixture string
		id      string
		state   string
		pending string
	}{
		{fixture: "iks-getWorkers-removeWorker-requested.json", id: "default-0000022b", state: "deployed", pending: "delete"},
		{fixture: "iks-getWorkers-removeWorker-deleting.json", id: "default-0000022b", state: "deleting"},
		{fixture: "iks-getWorkers-removeWorker-deleted.json", id: "default-0000022b", state: "deleted"},
		{fixture: "iks-getWorkers-replace-requested.json", id: "default-00000b2e", state: "deployed", pending: "delete"},
		{fixture: "iks-getWorkers-resize-victims.json", id: "default-0000068a", state: "deployed"},
	}
	for _, tc := range liveCases {
		t.Run("live removal "+tc.fixture, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			removed := "kube-" + testIKSClusterID + "-exampletest-" + tc.id
			g.Expect(workers).To(ContainElement(SatisfyAll(
				HaveField("ID", removed), HaveField("ActualState", tc.state), HaveField("PendingOperation", tc.pending))))
			for _, w := range workers {
				if w.ID != removed {
					g.Expect(w.PendingOperation).To(BeEmpty(), "worker %s", w.ID)
				}
			}
		})
	}

	t.Run("request asks for deleted workers", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK, fixture(t, "iks-getWorkers-normal.json")))
		service, _ := newTestService(t, fake)
		_, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v2/vpc/getWorkers"))
		g.Expect(request.RawQuery).To(Equal("cluster=" + testIKSClusterID + "&showDeleted=true"))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(request.Body).To(BeEmpty())
	})

	t.Run("a deleted record decodes with its state", func(t *testing.T) {
		g := NewWithT(t)
		var records []map[string]any
		g.Expect(json.Unmarshal(fixture(t, "iks-getWorkers-normal.json"), &records)).To(Succeed())
		records[0]["lifecycle"].(map[string]any)["actualState"] = "deleted"
		records[0]["lifecycle"].(map[string]any)["pendingOperation"] = "deleting"
		body, err := json.Marshal(records)
		g.Expect(err).ToNot(HaveOccurred())
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(workers).To(HaveLen(1))
		g.Expect(workers[0].ActualState).To(Equal("deleted"))
		g.Expect(workers[0].PendingOperation).To(Equal("deleting"))
	})

	// The COMPAT decode in ListWorkers must give exactly what the SDK's own VpcGetWorkersWithContext gives, plus the two
	// operating systems the SDK model lacks: every captured getWorkers answer is decoded both ways.
	t.Run("decodes every captured answer as the SDK does, plus the operating systems", func(t *testing.T) {
		fixtures, err := fs.Glob(os.DirFS("testdata"), "*-getWorkers-*.json")
		NewWithT(t).Expect(err).ToNot(HaveOccurred())
		NewWithT(t).Expect(fixtures).ToNot(BeEmpty())
		for _, name := range fixtures {
			t.Run(name, func(t *testing.T) {
				g := NewWithT(t)
				body := fixture(t, name)
				fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK, body))
				service, _ := newTestService(t, fake)
				workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
				g.Expect(err).ToNot(HaveOccurred())

				sdkResult, _, err := service.sdk.VpcGetWorkersWithContext(context.Background(), &kubernetesserviceapiv1.VpcGetWorkersOptions{
					Cluster: core.StringPtr(testIKSClusterID), ShowDeleted: core.StringPtr("true"), XAuthResourceGroup: core.StringPtr(testResourceGroupID)})
				g.Expect(err).ToNot(HaveOccurred())
				received := fake.received()
				g.Expect(received).To(HaveLen(2))
				g.Expect(received[0].Path).To(Equal(received[1].Path), "the same path as the SDK")
				g.Expect(received[0].RawQuery).To(Equal(received[1].RawQuery), "the same query as the SDK")
				for _, header := range []string{"Accept", "X-Ibmcloud-Sdk-Analytics", "Authorization", "User-Agent", "X-Auth-Resource-Group"} {
					g.Expect(received[0].Header.Values(header)).To(Equal(received[1].Header.Values(header)), "header %s", header)
				}

				withoutOS := make([]Worker, len(workers))
				for i, w := range workers {
					w.ActualOperatingSystem, w.DesiredOperatingSystem = "", ""
					withoutOS[i] = w
				}
				g.Expect(withoutOS).To(Equal(workersFromSDK(sdkResult)))

				var records []struct {
					Lifecycle struct {
						Actual  string `json:"actualOperatingSystem"`
						Desired string `json:"desiredOperatingSystem"`
					} `json:"lifecycle"`
				}
				g.Expect(json.Unmarshal(body, &records)).To(Succeed())
				g.Expect(workers).To(HaveLen(len(records)))
				for i, record := range records {
					g.Expect(workers[i].ActualOperatingSystem).To(Equal(record.Lifecycle.Actual), "worker %d", i)
					g.Expect(workers[i].DesiredOperatingSystem).To(Equal(record.Lifecycle.Desired), "worker %d", i)
				}
			})
		}
	})

	t.Run("a worker with another actual operating system than the desired one decodes both", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`[{"id":"w1","poolID":"p1","lifecycle":{"actualState":"deployed","actualOperatingSystem":"UBUNTU_20_64",` +
			`"desiredOperatingSystem":"UBUNTU_24_64"}},{"id":"w2","poolID":"p1"},` +
			`{"id":"w3","poolID":"p1","lifecycle":{"actualState":"provisioning","actualOperatingSystem":null}}]`)
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(workers).To(Equal([]Worker{
			{ID: "w1", PoolID: "p1", ActualState: "deployed", ActualOperatingSystem: "UBUNTU_20_64", DesiredOperatingSystem: "UBUNTU_24_64"},
			{ID: "w2", PoolID: "p1"},
			{ID: "w3", PoolID: "p1", ActualState: "provisioning"},
		}))
	})

	t.Run("lifecycle.message is decoded for the surge give-back reports", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`[{"id":"w1","poolID":"p1","lifecycle":{"actualState":"provision_failed",` +
			`"message":"Insufficient IP addresses in subnet"}},{"id":"w2","poolID":"p1","lifecycle":{"actualState":"deployed"}}]`)
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(workers).To(Equal([]Worker{
			{ID: "w1", PoolID: "p1", ActualState: "provision_failed", Message: "Insufficient IP addresses in subnet"},
			{ID: "w2", PoolID: "p1", ActualState: "deployed"},
		}))
	})

	t.Run("lifecycle.messageDetails is decoded: IBM's reason for a worker it keeps provision_pending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/vpc/getWorkers", http.StatusOK,
			fixture(t, "iks-getWorkers-provision-pending-no-subnet-addresses.json")))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(workers).To(ConsistOf(SatisfyAll(
			HaveField("ID", "kube-"+testIKSClusterID+"-exampletest-addrpro-00000f08"),
			HaveField("ActualState", "provision_pending"),
			HaveField("Message", "Attempting to provision worker (attempt 21)"),
			HaveField("MessageDetails", "The subnet '02b7-00000000-0000-4000-8000-000000000004' has no available IPv4 addresses."))))
	})

	t.Run("an operating system of the wrong type is a decode error, not a worker list", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`[{"id":"w1","poolID":"p1","lifecycle":{"actualState":"deployed","actualOperatingSystem":7}}]`)
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(workers).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: ListWorkers: decoding IBM's answer: worker w1: ")))
		g.Expect(err.Error()).To(ContainSubstring("actualOperatingSystem"))
	})

	t.Run("a model field of the wrong type is a decode error, as on the SDK path", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`[{"id":7}]`)))
		service, _ := newTestService(t, fake)
		workers, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(workers).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("kubernetesservice: ListWorkers: decoding IBM's answer: ")))
	})

	t.Run("5xx is Transient", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusBadGateway, nil))
		service, _ := newTestService(t, fake)
		_, err := service.ListWorkers(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpListWorkers, err)).To(Equal(ClassTransient))
	})

	t.Run("an empty cluster ID is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`[]`)))
		service, limiter := newTestService(t, fake)
		_, err := service.ListWorkers(context.Background(), "", testResourceGroupID)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})
}

func TestReplaceWorker(t *testing.T) {
	workerID := "kube-" + testIKSClusterID + "-exampletest-example-0000015f"
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	for _, update := range []bool{true, false} {
		t.Run(fmt.Sprintf("posts {cluster, update: %t, workerID} and accepts 204", update), func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, _ := newTestService(t, fake)
			g.Expect(service.ReplaceWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID, update)).To(Succeed())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodPost))
			g.Expect(request.Path).To(Equal("/global/v2/vpc/replaceWorker"))
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q, "update": %t, "workerID": %q}`, testIKSClusterID, update, workerID)))
		})
	}

	t.Run("404 is NotFound", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusNotFound, []byte(`{"code":"G0005","description":"synthesized: worker not found"}`)))
		service, _ := newTestService(t, fake)
		err := service.ReplaceWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID, true)
		g.Expect(Classify(OpReplaceWorker, err)).To(Equal(ClassNotFound))
	})

	t.Run("a POST answered 500 is sent exactly once", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusInternalServerError, nil))
		service, _ := newTestService(t, fake)
		err := service.ReplaceWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID, true)
		g.Expect(Classify(OpReplaceWorker, err)).To(Equal(ClassTransient))
		g.Expect(fake.received()).To(HaveLen(1))
	})

	refused := []struct {
		name      string
		clusterID string
		workerID  string
		message   string
	}{
		{name: "empty cluster ID", clusterID: "", workerID: workerID, message: "ReplaceWorker: the cluster ID is empty"},
		{name: "empty worker ID", clusterID: testIKSClusterID, workerID: "", message: "ReplaceWorker: the worker ID is empty"},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, limiter := newTestService(t, fake)
			err := service.ReplaceWorker(context.Background(), tc.clusterID, testResourceGroupID, tc.workerID, true)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

// TestRemoveWorker covers the removal of one chosen worker (the scale-down). Observed on IBM Cloud 2026-11-26 (IKS 1.36,
// eu-de): IBM answered 204 with an empty body, also when the call was repeated while the worker was being removed, 404
// E0117 for a worker it had already deleted and 404 E0011 for a worker ID it does not know, and it applied no cluster
// minimum (it removed a cluster's last worker, leaving the cluster in state warning, "No Workers"). The other error
// rows map the answers of the other pool-size changes (whose live fixtures, E1437 on a resize, they reuse) so that such
// an answer is never taken for an invalid request.
func TestRemoveWorker(t *testing.T) {
	workerID := "kube-" + testIKSClusterID + "-exampletest-example-0000015f"
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	t.Run("posts {cluster, workerID} to /v2/removeWorker and accepts 204", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/removeWorker", http.StatusNoContent, nil))
		service, _ := newTestService(t, fake)
		g.Expect(service.RemoveWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID)).To(Succeed())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodPost))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q, "workerID": %q}`, testIKSClusterID, workerID)))
	})

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "E1437 is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-iks-resize.json"), expected: ClassClusterMinimum},
		{name: "documented autoscaled 403 is Autoscaled", status: http.StatusForbidden, body: []byte(autoscaledForbiddenBody), expected: ClassAutoscaled},
		{name: "other 403 is PermissionDenied", status: http.StatusForbidden, body: []byte(`{"description":"synthesized: missing Operator role"}`), expected: ClassPermissionDenied},
		{name: "404 is NotFound", status: http.StatusNotFound, body: []byte(`{"code":"G0005","description":"synthesized: worker not found"}`), expected: ClassNotFound},
		{name: "live 404 E0117, a worker already deleted, is NotFound", status: http.StatusNotFound, body: fixture(t, "error-E0117-worker-already-deleted.json"), expected: ClassNotFound},
		{name: "live 404 E0011, an unknown worker ID, is NotFound", status: http.StatusNotFound, body: fixture(t, "error-E0011-worker-not-found.json"), expected: ClassNotFound},
		{name: "other 400 is BadRequest", status: http.StatusBadRequest, body: []byte(`{"code":"E9999","description":"synthesized"}`), expected: ClassBadRequest},
		{name: "500 is Transient", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name+", sent exactly once", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.RemoveWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID)
			g.Expect(Classify(OpRemoveWorker, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1), "a POST is never retried by the client")
			var apiErr *APIError
			if errors.As(err, &apiErr) {
				g.Expect(apiErr.Operation).To(Equal(OpRemoveWorker))
			}
		})
	}

	t.Run("live 404s keep IBM's code", func(t *testing.T) {
		g := NewWithT(t)
		for name, code := range map[string]string{"error-E0117-worker-already-deleted.json": "E0117", "error-E0011-worker-not-found.json": "E0011"} {
			fake := newFakeIKS(t, reply(http.StatusNotFound, fixture(t, name)))
			service, _ := newTestService(t, fake)
			err := service.RemoveWorker(context.Background(), testIKSClusterID, testResourceGroupID, workerID)
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue(), name)
			g.Expect(apiErr.Code).To(Equal(code), name)
			g.Expect(apiErr.StatusCode).To(Equal(http.StatusNotFound), name)
		}
	})

	// The cluster IBM left after removeWorker of its last worker: no minimum was applied (observed on IBM Cloud).
	t.Run("the live cluster without workers after the removal decodes as warning", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/vpc/getCluster", http.StatusOK, fixture(t, "iks-getCluster-warning-no-workers.json")))
		service, _ := newTestService(t, fake)
		cluster, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(cluster.ID).To(Equal(testIKSClusterID))
		g.Expect(cluster.State).To(Equal("warning"))
	})

	refused := []struct {
		name      string
		clusterID string
		workerID  string
		message   string
	}{
		{name: "empty cluster ID", clusterID: "", workerID: workerID, message: "RemoveWorker: the cluster ID is empty"},
		{name: "empty worker ID", clusterID: testIKSClusterID, workerID: "", message: "RemoveWorker: the worker ID is empty"},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, limiter := newTestService(t, fake)
			err := service.RemoveWorker(context.Background(), tc.clusterID, testResourceGroupID, tc.workerID)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

const (
	// testPoolID is the scrubbed IKS pool ID of the fixtures.
	testPoolID = testIKSClusterID + "-00000a1"
	// autoscaledForbiddenBody is the 403 IBM documents for autoscaled pools (for v1 operations; not yet verified
	// against IBM Cloud).
	autoscaledForbiddenBody = `{"code":"","description":"Forbidden. The request will not be permitted."}`
)

func TestRemoveWorkerPool(t *testing.T) {
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	t.Run("posts {cluster, workerpool}", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/removeWorkerPool", http.StatusNoContent, nil))
		service, _ := newTestService(t, fake)
		g.Expect(service.RemoveWorkerPool(context.Background(), testIKSClusterID, testResourceGroupID, testPoolID)).To(Succeed())
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodPost))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q, "workerpool": %q}`, testIKSClusterID, testPoolID)))
	})

	// Removing the only pool is refused with the same E1437 as a resize below the minimum, synchronously and
	// without side effects (observed on IBM Cloud); the live fixtures are the resize answers.
	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "live IKS E1437 is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-iks-resize.json"), expected: ClassClusterMinimum},
		{name: "live IKS E1437 for the last pool with workers, another pool at 0, is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-iks-resize-last-pool.json"), expected: ClassClusterMinimum},
		{name: "live ROKS E1437 is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-roks-resize.json"), expected: ClassClusterMinimum},
		{name: "documented autoscaled 403 is Autoscaled", status: http.StatusForbidden, body: []byte(autoscaledForbiddenBody), expected: ClassAutoscaled},
		{name: "other 403 is PermissionDenied", status: http.StatusForbidden, body: []byte(`{"description":"synthesized: missing Operator role"}`), expected: ClassPermissionDenied},
		{name: "404 is NotFound", status: http.StatusNotFound, body: []byte(`{"code":"G0004"}`), expected: ClassNotFound},
		{name: "500 is Transient", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.RemoveWorkerPool(context.Background(), testIKSClusterID, testResourceGroupID, testPoolID)
			g.Expect(Classify(OpRemoveWorkerPool, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1))
		})
	}

	t.Run("E1437 keeps IBM's incident", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusBadRequest, fixture(t, "error-E1437-roks-resize.json")))
		service, _ := newTestService(t, fake)
		err := service.RemoveWorkerPool(context.Background(), testROKSClusterID, testResourceGroupID, "p")
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(apiErr.Code).To(Equal("E1437"))
		g.Expect(apiErr.IncidentID).To(Equal("00000000-0000-4000-8000-0000000000e2"))
		g.Expect(apiErr.Description).To(ContainSubstring("minimum requirement of 2 workers"))
	})

	refused := []struct {
		name      string
		clusterID string
		poolID    string
		message   string
	}{
		{name: "empty cluster ID", clusterID: "", poolID: testPoolID, message: "RemoveWorkerPool: the cluster ID is empty"},
		{name: "empty pool ID", clusterID: testIKSClusterID, poolID: "", message: "RemoveWorkerPool: the pool ID is empty"},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, limiter := newTestService(t, fake)
			err := service.RemoveWorkerPool(context.Background(), tc.clusterID, testResourceGroupID, tc.poolID)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

func TestResizeWorkerPool(t *testing.T) {
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	for _, size := range []int64{0, 1, 3} {
		t.Run(fmt.Sprintf("posts {cluster, size: %d, workerpool} and never allowSingleOpenShiftWorker", size), func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/resizeWorkerPool", http.StatusNoContent, nil))
			service, _ := newTestService(t, fake)
			g.Expect(service.ResizeWorkerPool(context.Background(), testIKSClusterID, testResourceGroupID, testPoolID, size)).To(Succeed())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodPost))
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q, "size": %d, "workerpool": %q}`, testIKSClusterID, size, testPoolID)))
		})
	}

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "live IKS E1437 (size 0 on a 1-worker cluster) is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-iks-resize.json"), expected: ClassClusterMinimum},
		{name: "live ROKS E1437 (size 1 on a 2-worker cluster) is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-roks-resize.json"), expected: ClassClusterMinimum},
		{name: "live IKS E1437 (size 0 for the last pool with workers, the other pool at 0) is ClusterMinimum", status: http.StatusBadRequest, body: fixture(t, "error-E1437-iks-resize-last-pool.json"), expected: ClassClusterMinimum},
		{name: "documented autoscaled 403 is Autoscaled", status: http.StatusForbidden, body: []byte(autoscaledForbiddenBody), expected: ClassAutoscaled},
		{name: "other 403 is PermissionDenied", status: http.StatusForbidden, body: nil, expected: ClassPermissionDenied},
		{name: "other 400 is BadRequest", status: http.StatusBadRequest, body: []byte(`{"code":"E0001"}`), expected: ClassBadRequest},
		{name: "500 is Transient and sent once", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.ResizeWorkerPool(context.Background(), testIKSClusterID, testResourceGroupID, testPoolID, 0)
			g.Expect(Classify(OpResizeWorkerPool, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1))
		})
	}

	refused := []struct {
		name      string
		clusterID string
		poolID    string
		size      int64
		message   string
	}{
		{name: "empty cluster ID", clusterID: "", poolID: testPoolID, size: 1, message: "ResizeWorkerPool: the cluster ID is empty"},
		{name: "empty pool ID", clusterID: testIKSClusterID, poolID: "", size: 1, message: "ResizeWorkerPool: the pool ID is empty"},
		{name: "negative size", clusterID: testIKSClusterID, poolID: testPoolID, size: -1, message: "ResizeWorkerPool: the size per zone is -1; pass 0 or more"},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, limiter := newTestService(t, fake)
			err := service.ResizeWorkerPool(context.Background(), tc.clusterID, testResourceGroupID, tc.poolID, tc.size)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

func TestUpdateControlPlaneVersion(t *testing.T) {
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	for _, version := range []string{"1.37", "4.22_openshift"} {
		t.Run("posts {cluster, version} without force: "+version, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, servePath("/global/v2/updateMaster", http.StatusNoContent, nil))
			service, _ := newTestService(t, fake)
			g.Expect(service.UpdateControlPlaneVersion(context.Background(), testIKSClusterID, testResourceGroupID, version)).To(Succeed())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodPost))
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q, "version": %q}`, testIKSClusterID, version)))
		})
	}

	// The statuses the live swagger documents for updateMaster only.
	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "updateMaster 409 is VersionUpdateAlreadyRequested", status: http.StatusConflict, body: []byte(`{"description":"The specified value is already set on the cluster."}`), expected: ClassVersionUpdateAlreadyRequested},
		// IBM's answers during a CA rotation, observed on IBM Cloud 2026-11-26: IBM took nothing with either.
		{name: "live 409 E27fd during a CA rotation is CARotationInProgress", status: http.StatusConflict, body: fixture(t, "error-E27fd-updateMaster-ca-rotation.json"), expected: ClassCARotationInProgress},
		{name: "live 400 Ef9cc while the control plane refreshes is ControlPlaneNotDeployed", status: http.StatusBadRequest, body: fixture(t, "error-Ef9cc-updateMaster-control-plane-not-deployed.json"), expected: ClassControlPlaneNotDeployed},
		// IBM's answer to every updateMaster while an accepted update is pending, whatever the version (observed on IBM
		// Cloud 2026-11-29): the pending update goes on.
		{name: "live 409 E0118 while an update is pending is VersionUpdateAlreadyRequested", status: http.StatusConflict, body: fixture(t, "error-E0118-updateMaster-update-pending.json"), expected: ClassVersionUpdateAlreadyRequested},
		// Description text never makes a 403 VersionSkipNotAllowed; only a recorded version-skip code would.
		{name: "updateMaster 403 naming a version skip is PermissionDenied", status: http.StatusForbidden, body: []byte(`{"description":"The master is more than two versions behind the targeted version."}`), expected: ClassPermissionDenied},
		{name: "404 is NotFound", status: http.StatusNotFound, body: nil, expected: ClassNotFound},
		{name: "401 is Unauthorized", status: http.StatusUnauthorized, body: nil, expected: ClassUnauthorized},
		{name: "500 is Transient and sent once", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.UpdateControlPlaneVersion(context.Background(), testIKSClusterID, testResourceGroupID, "1.37")
			g.Expect(Classify(OpUpdateControlPlaneVersion, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1))
		})
	}

	refused := []struct {
		name      string
		clusterID string
		version   string
		message   string
	}{
		{name: "empty cluster ID", clusterID: "", version: "1.37", message: "UpdateControlPlaneVersion: the cluster ID is empty"},
		{name: "empty version", clusterID: testIKSClusterID, version: "", message: `UpdateControlPlaneVersion: the version is empty; pass a minor such as "1.37"`},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, noContent)
			service, limiter := newTestService(t, fake)
			err := service.UpdateControlPlaneVersion(context.Background(), tc.clusterID, testResourceGroupID, tc.version)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}
