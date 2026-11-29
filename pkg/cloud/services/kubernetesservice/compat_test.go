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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"

	. "github.com/onsi/gomega"
)

// testCredentials are a CA and an admin client certificate generated for one test, shaped like IBM's.
type testCredentials struct {
	caPEM   []byte
	certPEM []byte
	keyPEM  []byte
}

// newTestCredentials generates a CA and a client certificate with IBM's admin subject shape (O=ibm-admins). The CN
// uses the documents' placeholder, never a real IAM ID.
func newTestCredentials(t *testing.T) testCredentials {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "synthetic-kubernetes-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{Organization: []string{"ibm-admins"}, CommonName: "KubeCert#<caller-iam-id>"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caTemplate, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	return testCredentials{
		caPEM:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	}
}

// kubeconfigShape is the part of a *-kubeconfig-shape.json fixture that describes IBM's answer.
type kubeconfigShape struct {
	Server     string   `json:"server"`
	HasCAData  bool     `json:"hasCAData"`
	UserKeys   []string `json:"userKeys"`
	CACertKeys []string `json:"caCertKeys"`
}

// loadShape reads a *-kubeconfig-shape.json fixture.
func loadShape(t *testing.T, name string) kubeconfigShape {
	t.Helper()
	var shape kubeconfigShape
	if err := json.Unmarshal(fixture(t, name), &shape); err != nil {
		t.Fatalf("decoding %s: %v", name, err)
	}
	return shape
}

// kubeconfigOptions tweak a synthesized kubeconfig.
type kubeconfigOptions struct {
	// user changes the user entry after it is built from the shape.
	user func(user map[string]any)
	// cluster changes the cluster entry after it is built from the shape.
	cluster func(cluster map[string]any)
	// config changes the whole document last.
	config func(config map[string]any)
}

// synthesizeKubeconfig builds IBM's JSON admin kubeconfig as the shape fixture describes it (server, CA data or not,
// the user keys), with the in-test credentials, and applies opts.
func synthesizeKubeconfig(t *testing.T, shapeName string, credentials testCredentials, opts kubeconfigOptions) []byte {
	t.Helper()
	shape := loadShape(t, shapeName)
	user := map[string]any{}
	for _, key := range shape.UserKeys {
		switch key {
		case "client-certificate-data":
			user[key] = base64.StdEncoding.EncodeToString(credentials.certPEM)
		case "client-key-data":
			user[key] = base64.StdEncoding.EncodeToString(credentials.keyPEM)
		default:
			t.Fatalf("shape %s lists an unexpected user key %q", shapeName, key)
		}
	}
	cluster := map[string]any{"server": shape.Server}
	if shape.HasCAData {
		cluster["certificate-authority-data"] = base64.StdEncoding.EncodeToString(credentials.caPEM)
	}
	if opts.user != nil {
		opts.user(user)
	}
	if opts.cluster != nil {
		opts.cluster(cluster)
	}
	config := map[string]any{
		"apiVersion":      "v1",
		"kind":            "Config",
		"clusters":        []any{map[string]any{"name": "synthetic-cluster", "cluster": cluster}},
		"users":           []any{map[string]any{"name": "admin", "user": user}},
		"contexts":        []any{map[string]any{"name": "synthetic-cluster/admin", "context": map[string]any{"cluster": "synthetic-cluster", "user": "admin"}}},
		"current-context": "synthetic-cluster/admin",
	}
	if opts.config != nil {
		opts.config(config)
	}
	body, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestGetAdminKubeconfig(t *testing.T) {
	credentials := newTestCredentials(t)

	t.Run("IKS: server, cluster CA, certificate and key; request shape", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, kubeconfigOptions{})))
		service, limiter := newTestService(t, fake)
		admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(admin.Server).To(Equal("https://c111.eu-de.containers.cloud.ibm.com:30101"))
		g.Expect(admin.CertificateAuthorityPEM).To(Equal(credentials.caPEM))
		g.Expect(admin.CertificatePEM).To(Equal(credentials.certPEM))
		g.Expect(admin.KeyPEM).To(Equal(credentials.keyPEM))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v2/getKubeconfig"))
		g.Expect(request.RawQuery).To(Equal("admin=true&cluster=" + testIKSClusterID + "&format=json"))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Get("Accept")).To(Equal("application/json"))
		g.Expect(request.Header.Values("X-Auth-Refresh-Token")).To(BeEmpty())
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(limiter.count()).To(Equal(1))
	})

	t.Run("ROKS: no CA data", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, "roks-kubeconfig-shape.json", credentials, kubeconfigOptions{})))
		service, _ := newTestService(t, fake)
		admin, err := service.GetAdminKubeconfig(context.Background(), testROKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(admin.Server).To(Equal("https://c113-e.eu-de.containers.cloud.ibm.com:30102"))
		g.Expect(admin.CertificateAuthorityPEM).To(BeNil())
		g.Expect(admin.CertificatePEM).To(Equal(credentials.certPEM))
		g.Expect(admin.KeyPEM).To(Equal(credentials.keyPEM))
	})

	// endpointType is the swagger's query parameter of GET /v2/getKubeconfig (values default, private, vpe, link, vpc).
	// The default request sends none, so that it stays the request observed on IBM Cloud; private and vpe select the
	// endpoint spec.endpoints.management names. The answer is parsed the same way whatever endpoint it is for. Every request
	// carries X-Auth-Resource-Group, whatever its endpoint, Confirmed by the IKS API team (2026-11-28).
	for _, tc := range []struct {
		endpoint KubeconfigEndpoint
		rawQuery string
		server   string
	}{
		{endpoint: KubeconfigEndpointDefault, rawQuery: "admin=true&cluster=" + testIKSClusterID + "&format=json"},
		{endpoint: KubeconfigEndpointPrivate, rawQuery: "admin=true&cluster=" + testIKSClusterID + "&endpointType=private&format=json",
			server: "https://c111.private.eu-de.containers.cloud.ibm.com:30101"},
		{endpoint: KubeconfigEndpointVPE, rawQuery: "admin=true&cluster=" + testIKSClusterID + "&endpointType=vpe&format=json",
			server: "https://iksclusterid00000001.vpe.private.eu-de.containers.cloud.ibm.com:30101"},
	} {
		t.Run(fmt.Sprintf("endpoint type %q sends the query %s", tc.endpoint, tc.rawQuery), func(t *testing.T) {
			g := NewWithT(t)
			opts := kubeconfigOptions{}
			if tc.server != "" {
				opts.cluster = func(cluster map[string]any) { cluster["server"] = tc.server }
			}
			fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, opts)))
			service, limiter := newTestService(t, fake)
			admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, tc.endpoint)
			g.Expect(err).ToNot(HaveOccurred())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodGet))
			g.Expect(request.Path).To(Equal("/global/v2/getKubeconfig"))
			g.Expect(request.RawQuery).To(Equal(tc.rawQuery))
			g.Expect(request.Header.Values("X-Auth-Refresh-Token")).To(BeEmpty())
			g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}))
			g.Expect(limiter.count()).To(Equal(1))
			g.Expect(admin.CertificatePEM).To(Equal(credentials.certPEM))
			if tc.server != "" {
				g.Expect(admin.Server).To(Equal(tc.server), "the server of IBM's answer is returned as it is; the caller compares it")
			}
		})
	}

	// link (Satellite) and vpc are documented by the swagger but select nothing of a VPC Gen2 cluster CAPIBM manages;
	// "default" is IBM's spelling of the default, which CAPIBM expresses by sending nothing.
	for _, endpoint := range []KubeconfigEndpoint{"link", "vpc", "default", "VPE", "private "} {
		t.Run(fmt.Sprintf("endpoint type %q is refused before sending", endpoint), func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, nil))
			service, limiter := newTestService(t, fake)
			admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, endpoint)
			g.Expect(admin).To(BeNil())
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err).To(MatchError(ContainSubstring(fmt.Sprintf("the endpoint type %q is not supported", endpoint))))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}

	// ManagementServerURL relies on IBM's admin kubeconfig naming masterURL as its server. The ca-mon captures show it
	// before and after IBM moved the control plane from a NodePort to port 443 on the update from 4.21 to 4.22: the
	// server moved with masterURL, and nothing else in the kubeconfig's shape changed.
	for _, tc := range []struct{ shape, cluster string }{
		{shape: "roks-ca-mon-kubeconfig-shape-4.21.json", cluster: "roks-ca-mon-getCluster-4.21-normal.json"},
		{shape: "roks-ca-mon-kubeconfig-shape-4.22.json", cluster: "roks-ca-mon-getCluster-4.22-switched.json"},
	} {
		t.Run("ROKS in ca-mon: the server is masterURL of "+tc.cluster, func(t *testing.T) {
			g := NewWithT(t)
			var captured struct {
				ControlPlaneURL string `json:"masterURL"`
			}
			g.Expect(json.Unmarshal(fixture(t, tc.cluster), &captured)).To(Succeed())
			fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, tc.shape, credentials, kubeconfigOptions{})))
			service, _ := newTestService(t, fake)
			admin, err := service.GetAdminKubeconfig(context.Background(), testROKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(admin.Server).To(Equal(captured.ControlPlaneURL))
			g.Expect(admin.CertificateAuthorityPEM).To(BeNil(), "a publicly trusted certificate before and after the move")
			g.Expect(loadShape(t, tc.shape).UserKeys).To(Equal(loadShape(t, "roks-kubeconfig-shape.json").UserKeys))
		})
	}

	t.Run("a single context is used when current-context is empty", func(t *testing.T) {
		g := NewWithT(t)
		body := synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, kubeconfigOptions{
			config: func(config map[string]any) { delete(config, "current-context") },
		})
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, _ := newTestService(t, fake)
		admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(admin.KeyPEM).To(Equal(credentials.keyPEM))
	})

	rejected := []struct {
		name    string
		opts    kubeconfigOptions
		message string
	}{
		{
			name:    "a token user",
			opts:    kubeconfigOptions{user: func(user map[string]any) { user["token"] = "synthetic-token" }},
			message: "authenticates with a token, an exec plugin, an auth provider or a password",
		},
		{
			name: "an exec user",
			opts: kubeconfigOptions{user: func(user map[string]any) {
				user["exec"] = map[string]any{"apiVersion": "client.authentication.k8s.io/v1", "command": "synthetic-plugin"}
			}},
			message: "authenticates with a token, an exec plugin, an auth provider or a password",
		},
		{
			name:    "an auth-provider user",
			opts:    kubeconfigOptions{user: func(user map[string]any) { user["auth-provider"] = map[string]any{"name": "oidc"} }},
			message: "authenticates with a token, an exec plugin, an auth provider or a password",
		},
		{
			name: "a basic-auth user",
			opts: kubeconfigOptions{user: func(user map[string]any) {
				user["username"] = "admin"
				user["password"] = "synthetic"
			}},
			message: "authenticates with a token, an exec plugin, an auth provider or a password",
		},
		{
			name:    "no client key",
			opts:    kubeconfigOptions{user: func(user map[string]any) { delete(user, "client-key-data") }},
			message: "has no client-certificate-data and client-key-data",
		},
		{
			name:    "no server",
			opts:    kubeconfigOptions{cluster: func(cluster map[string]any) { delete(cluster, "server") }},
			message: "has no server",
		},
		{
			name:    "insecure TLS",
			opts:    kubeconfigOptions{cluster: func(cluster map[string]any) { cluster["insecure-skip-tls-verify"] = true }},
			message: "disables TLS verification",
		},
		{
			name:    "current-context names a missing context",
			opts:    kubeconfigOptions{config: func(config map[string]any) { config["current-context"] = "other" }},
			message: `has no usable current context (current-context "other", 1 contexts)`,
		},
		{
			name: "two contexts and no current-context",
			opts: kubeconfigOptions{config: func(config map[string]any) {
				delete(config, "current-context")
				config["contexts"] = append(config["contexts"].([]any), map[string]any{"name": "second", "context": map[string]any{"cluster": "synthetic-cluster", "user": "admin"}})
			}},
			message: "has no usable current context",
		},
		{
			name: "the context names a missing cluster",
			opts: kubeconfigOptions{config: func(config map[string]any) {
				config["contexts"] = []any{map[string]any{"name": "synthetic-cluster/admin", "context": map[string]any{"cluster": "gone", "user": "admin"}}}
			}},
			message: `names cluster "gone", which it does not contain`,
		},
		{
			name: "the context names a missing user",
			opts: kubeconfigOptions{config: func(config map[string]any) {
				config["contexts"] = []any{map[string]any{"name": "synthetic-cluster/admin", "context": map[string]any{"cluster": "synthetic-cluster", "user": "gone"}}}
			}},
			message: `names user "gone", which it does not contain`,
		},
	}
	for _, tc := range rejected {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, tc.opts)))
			service, _ := newTestService(t, fake)
			admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
			g.Expect(admin).To(BeNil())
			g.Expect(err).To(MatchError(ContainSubstring(tc.message)))
			g.Expect(err.Error()).ToNot(ContainSubstring(base64.StdEncoding.EncodeToString(credentials.keyPEM)))
		})
	}

	t.Run("a body that is not a kubeconfig is not quoted", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, []byte(`{"clusters": "synthetic-secret-material"}`)))
		service, _ := newTestService(t, fake)
		_, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).To(MatchError(ContainSubstring("is not a kubeconfig")))
		g.Expect(err.Error()).ToNot(ContainSubstring("synthetic-secret-material"))
	})

	t.Run("a body above 1 MiB is refused", func(t *testing.T) {
		g := NewWithT(t)
		large := synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, kubeconfigOptions{
			config: func(config map[string]any) {
				config["preferences"] = map[string]any{"padding": strings.Repeat("x", maxKubeconfigBytes)}
			},
		})
		fake := newFakeIKS(t, reply(http.StatusOK, large))
		service, _ := newTestService(t, fake)
		_, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).To(MatchError(ContainSubstring("exceeds 1048576 bytes")))
	})

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "404 is NotFound", status: http.StatusNotFound, body: []byte(`{"code":"G0004","description":"The specified cluster could not be found.","incidentID":"inc-404"}`), expected: ClassNotFound},
		{name: "403 is PermissionDenied", status: http.StatusForbidden, body: []byte(`{"code":"","description":"synthesized: admin=true needs the Administrator role"}`), expected: ClassPermissionDenied},
		{name: "500 without a JSON body is Transient", status: http.StatusInternalServerError, body: []byte(`internal error`), expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			_, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
			g.Expect(Classify(OpGetAdminKubeconfig, err)).To(Equal(tc.expected))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.Operation).To(Equal(OpGetAdminKubeconfig))
			g.Expect(apiErr.StatusCode).To(Equal(tc.status))
		})
	}

	t.Run("404 keeps IBM's code and incident", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusNotFound, []byte(`{"code":"G0004","description":"The specified cluster could not be found.","incidentID":"inc-404"}`)))
		service, _ := newTestService(t, fake)
		_, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(apiErr.Code).To(Equal("G0004"))
		g.Expect(apiErr.IncidentID).To(Equal("inc-404"))
	})

	t.Run("a connection error is Transient", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, nil))
		service, _ := newTestService(t, fake)
		fake.server.Close()
		_, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).To(HaveOccurred())
		g.Expect(Classify(OpGetAdminKubeconfig, err)).To(Equal(ClassTransient))
	})

	t.Run("an empty cluster ID is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, nil))
		service, limiter := newTestService(t, fake)
		_, err := service.GetAdminKubeconfig(context.Background(), "", testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})
}

// TestGetAdminKubeconfigAuthentication covers the authenticator failing on the compat path, which calls it itself.
func TestGetAdminKubeconfigAuthentication(t *testing.T) {
	testCases := []struct {
		name      string
		iamStatus int
		expected  ErrorClass
		rejected  bool
	}{
		{name: "IAM 400 is Unauthorized", iamStatus: http.StatusBadRequest, expected: ClassUnauthorized, rejected: true},
		{name: "IAM 503 is Transient", iamStatus: http.StatusServiceUnavailable, expected: ClassTransient, rejected: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			iam := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.iamStatus)
				_, _ = w.Write([]byte(`{"errorCode":"BXNIM0415E","errorMessage":"Provided API key could not be found."}`))
			}))
			t.Cleanup(iam.Close)
			authenticator, err := core.NewIamAuthenticatorBuilder().SetApiKey("synthetic-api-key").SetURL(iam.URL).SetClient(iam.Client()).Build()
			g.Expect(err).ToNot(HaveOccurred())
			fake := newFakeIKS(t, reply(http.StatusOK, nil))
			limiter := &countingLimiter{}
			opts := testOptions(t, fake, limiter)
			opts.Authenticator = authenticator
			service, err := newService(opts, fake.server.Client().Transport)
			g.Expect(err).ToNot(HaveOccurred())

			_, err = service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
			g.Expect(Classify(OpGetAdminKubeconfig, err)).To(Equal(tc.expected))
			g.Expect(errors.Is(err, ErrCredentialsRejected)).To(Equal(tc.rejected))
			var rejected *CredentialsRejectedError
			g.Expect(errors.As(err, &rejected)).To(Equal(tc.rejected))
			if tc.rejected {
				g.Expect(rejected.IAMStatus).To(Equal(tc.iamStatus), "IAM's status is kept for the condition message")
				g.Expect(rejected.Operation).To(Equal(OpGetAdminKubeconfig))
			}
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

func TestAdminKubeconfigRedactsTheKey(t *testing.T) {
	g := NewWithT(t)
	admin := &AdminKubeconfig{Server: "https://example.invalid:443", CertificatePEM: []byte("cert"), KeyPEM: []byte("synthetic-private-key")}
	for _, format := range []string{"%v", "%+v", "%s", "%#v"} {
		text := fmt.Sprintf(format, admin)
		g.Expect(text).ToNot(ContainSubstring("synthetic-private-key"), format)
		g.Expect(text).To(ContainSubstring("<redacted>"), format)
		g.Expect(fmt.Sprintf(format, *admin)).ToNot(ContainSubstring("synthetic-private-key"), format)
	}
}

func TestGetCACertificate(t *testing.T) {
	credentials := newTestCredentials(t)
	encodedCA := base64.StdEncoding.EncodeToString(credentials.caPEM)

	t.Run("decodes the live answer shape", func(t *testing.T) {
		g := NewWithT(t)
		// Build the body from the keys observed on IBM Cloud: caCert and rotatedAt.
		answer := map[string]any{}
		for _, key := range loadShape(t, "iks-kubeconfig-shape.json").CACertKeys {
			switch key {
			case "caCert":
				answer[key] = encodedCA
			case "rotatedAt":
				answer[key] = "2026-11-16T03:40:08+0000"
			default:
				t.Fatalf("unexpected getCACert key %q", key)
			}
		}
		body, err := json.Marshal(answer)
		g.Expect(err).ToNot(HaveOccurred())
		fake := newFakeIKS(t, reply(http.StatusOK, body))
		service, limiter := newTestService(t, fake)
		ca, err := service.GetCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(*ca).To(Equal(CACertificate{PEM: credentials.caPEM, RotatedAt: "2026-11-16T03:40:08+0000"}))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodGet))
		g.Expect(request.Path).To(Equal("/global/v2/getCACert"))
		g.Expect(request.RawQuery).To(Equal("cluster=" + testIKSClusterID))
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(limiter.count()).To(Equal(1))
	})

	rotatedAtCases := []struct {
		name     string
		body     string
		expected string
	}{
		{name: "rotatedAt null", body: `{"caCert":"` + encodedCA + `","rotatedAt":null}`, expected: ""},
		{name: "rotatedAt absent", body: `{"caCert":"` + encodedCA + `"}`, expected: ""},
		{name: "rotatedAt empty", body: `{"caCert":"` + encodedCA + `","rotatedAt":""}`, expected: ""},
		{name: "rotatedAt as a number is kept as text", body: `{"caCert":"` + encodedCA + `","rotatedAt":1763264408}`, expected: "1763264408"},
	}
	for _, tc := range rotatedAtCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(tc.body)))
			service, _ := newTestService(t, fake)
			ca, err := service.GetCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(ca.RotatedAt).To(Equal(tc.expected))
			g.Expect(ca.PEM).To(Equal(credentials.caPEM))
		})
	}

	invalidCases := []struct {
		name    string
		body    string
		message string
	}{
		{name: "no caCert", body: `{"rotatedAt":""}`, message: "IBM's answer has no caCert"},
		{name: "caCert not base64", body: `{"caCert":"%%%"}`, message: "IBM's caCert is not base64"},
		{name: "caCert not a PEM certificate", body: `{"caCert":"` + base64.StdEncoding.EncodeToString([]byte("not a certificate")) + `"}`, message: "does not hold a PEM certificate"},
		{name: "caCert holds a private key", body: `{"caCert":"` + base64.StdEncoding.EncodeToString(credentials.keyPEM) + `"}`, message: "does not hold a PEM certificate"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, []byte(tc.body)))
			service, _ := newTestService(t, fake)
			ca, err := service.GetCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(ca).To(BeNil())
			g.Expect(err).To(MatchError(ContainSubstring(tc.message)))
		})
	}

	t.Run("404 is NotFound", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusNotFound, []byte(`{"code":"G0004","description":"The specified cluster could not be found."}`)))
		service, _ := newTestService(t, fake)
		_, err := service.GetCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpGetCACertificate, err)).To(Equal(ClassNotFound))
	})

	t.Run("an empty cluster ID is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, nil))
		service, limiter := newTestService(t, fake)
		_, err := service.GetCACertificate(context.Background(), "", testResourceGroupID)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})
}

// TestCARotationRequests covers the two compat calls of a CA rotation, CreateCA and RotateCACertificate, against the
// answers observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de): POST /v2/createCA and POST
// /v2/rotateCACert with the body {"cluster": "<ID>"}, as IBM's CLI plugin sends them, and the X-Auth-Resource-Group
// header of the cluster's resource group; 201 and 204 with an empty body; 400 Effc1 to a rotate before every worker was
// replaced; 404 G0004 for a cluster IBM does not know. Both calls refuse an empty resource group before sending: on
// 2026-11-27 IBM answered a createCA without the header with 404 A0006 for an existing cluster of a resource group other
// than the account's default (the opt-in CA rotation e2e lane in eu-de). The error bodies are the scrubbed live answers
// (testdata/error-Effc1-*, testdata/error-G0004-*, and testdata/error-A0006-createCA-no-resource-group.json, IBM's
// answer to a raw createCA without the header at 2026-11-27T20:57:02Z, its incident ID replaced by a placeholder).
// rotateCACert was never sent without the header, so its A0006 subtest replays createCA's answer and says so.
func TestCARotationRequests(t *testing.T) {
	calls := []struct {
		name   string
		op     Operation
		path   string
		status int
		send   func(s *Service, clusterID, resourceGroupID string) error
		// a0006Source says where the A0006 answer of the subtest comes from: IBM's own answer to this operation, or
		// createCA's answer replayed for an operation whose answer without the header was never captured.
		a0006Source string
	}{
		{name: "CreateCA", op: OpCreateCA, path: "/global/v2/createCA", status: http.StatusCreated,
			send:        func(s *Service, id, rg string) error { return s.CreateCA(context.Background(), id, rg) },
			a0006Source: "live A0006"},
		{name: "RotateCACertificate", op: OpRotateCACertificate, path: "/global/v2/rotateCACert", status: http.StatusNoContent,
			send:        func(s *Service, id, rg string) error { return s.RotateCACertificate(context.Background(), id, rg) },
			a0006Source: "createCA's live A0006 replayed; rotateCACert's own answer was never captured"},
	}
	for _, call := range calls {
		t.Run(call.name+" posts the cluster ID and accepts IBM's empty answer", func(t *testing.T) {
			g := NewWithT(t)
			// IBM answers with no body and no Content-Type; nothing is decoded.
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(call.status) })
			service, limiter := newTestService(t, fake)
			g.Expect(call.send(service, testIKSClusterID, testResourceGroupID)).To(Succeed())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodPost))
			g.Expect(request.Path).To(Equal(call.path))
			g.Expect(request.RawQuery).To(BeEmpty())
			g.Expect(string(request.Body)).To(MatchJSON(fmt.Sprintf(`{"cluster": %q}`, testIKSClusterID)))
			g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
			g.Expect(request.Header.Get("Accept")).To(Equal("application/json"))
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
			g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
				"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28); "+
					"without it IBM answered createCA with 404 A0006 for an existing cluster (observed on IBM Cloud 2026-11-27)")
			g.Expect(fake.received()).To(HaveLen(1))
			g.Expect(limiter.count()).To(Equal(1))
		})

		t.Run(call.name+" refuses an empty resource group before sending", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(call.status, nil))
			service, limiter := newTestService(t, fake)
			err := call.send(service, testIKSClusterID, "")
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(HaveSuffix(string(call.op)+": "+resourceGroupRefusal),
				"the whole text, which must hold for every operation that reuses it")
			g.Expect(Classify(call.op, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})

		t.Run(call.name+" of a cluster IBM does not find in the resource group is NotFound with IBM's code ("+call.a0006Source+")", func(t *testing.T) {
			g := NewWithT(t)
			// IBM's answer to a createCA without the header for an existing cluster of a resource group other than the
			// account's default (observed on IBM Cloud 2026-11-27); for rotateCACert the same answer is assumed, not
			// observed. CAPIBM sends spec.resourceGroup.id, which the binding has compared with the cluster's, so an A0006
			// is classified like any 404 and keeps IBM's code for the operator.
			fake := newFakeIKS(t, reply(http.StatusNotFound, fixture(t, "error-A0006-createCA-no-resource-group.json")))
			service, _ := newTestService(t, fake)
			err := call.send(service, testIKSClusterID, testResourceGroupID)
			g.Expect(Classify(call.op, err)).To(Equal(ClassNotFound))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(*apiErr).To(Equal(APIError{Operation: call.op, StatusCode: http.StatusNotFound, Code: "A0006",
				Description: "The specified cluster could not be found. If applicable, make sure that you target the correct " +
					"resource group or region.", IncidentID: "00000000-0000-4000-8000-0000000000f8"}))
		})

		t.Run(call.name+" sends a POST answered 500 exactly once", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusInternalServerError, []byte(`{"code":"E0004","description":"synthesized"}`)))
			service, _ := newTestService(t, fake)
			err := call.send(service, testIKSClusterID, testResourceGroupID)
			g.Expect(Classify(call.op, err)).To(Equal(ClassTransient))
			g.Expect(fake.received()).To(HaveLen(1))
		})

		t.Run(call.name+" refuses an empty cluster ID before sending", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(call.status, nil))
			service, limiter := newTestService(t, fake)
			err := call.send(service, "", testResourceGroupID)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(string(call.op) + ": the cluster ID is empty"))
			g.Expect(Classify(call.op, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})

		t.Run(call.name+" of a cluster IBM does not know is NotFound (live G0004)", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusNotFound, fixture(t, "error-G0004-createCA-unknown-cluster.json")))
			service, _ := newTestService(t, fake)
			err := call.send(service, testIKSClusterID, testResourceGroupID)
			g.Expect(Classify(call.op, err)).To(Equal(ClassNotFound))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.Operation).To(Equal(call.op))
			g.Expect(apiErr.Code).To(Equal("G0004"))
		})

		t.Run(call.name+" refused with 403 is PermissionDenied", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusForbidden, []byte(`{"code":"E0033","description":"synthesized: not authorized"}`)))
			service, _ := newTestService(t, fake)
			g.Expect(Classify(call.op, call.send(service, testIKSClusterID, testResourceGroupID))).To(Equal(ClassPermissionDenied))
		})
	}

	t.Run("RotateCACertificate before every worker was replaced is WorkersNotReplaced (live Effc1)", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusBadRequest, fixture(t, "error-Effc1-rotateCACert-workers-not-replaced.json")))
		service, _ := newTestService(t, fake)
		err := service.RotateCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(Classify(OpRotateCACertificate, err)).To(Equal(ClassWorkersNotReplaced))
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(apiErr.StatusCode).To(Equal(http.StatusBadRequest))
		g.Expect(apiErr.Code).To(Equal("Effc1"))
		g.Expect(apiErr.Description).To(HavePrefix("Before you can start this operation"))
		g.Expect(apiErr.IncidentID).To(Equal("00000000-0000-4000-8000-0000000000f1"))
		g.Expect(fake.received()).To(HaveLen(1))
	})

	t.Run("Effc1 means WorkersNotReplaced only for the rotate", func(t *testing.T) {
		g := NewWithT(t)
		// The code was observed on rotateCACert only; on any other operation the 400 stays a BadRequest.
		fake := newFakeIKS(t, reply(http.StatusBadRequest, fixture(t, "error-Effc1-rotateCACert-workers-not-replaced.json")))
		service, _ := newTestService(t, fake)
		g.Expect(Classify(OpCreateCA, service.CreateCA(context.Background(), testIKSClusterID, testResourceGroupID))).To(Equal(ClassBadRequest))
	})

	// IBM's answers to a CA request that meets the rotation in another step (observed on IBM Cloud 2026-11-29, eu-de, IKS
	// cx2.2x4/1.36.5_1537; the scrubbed live bodies): each a 400 after which nothing had changed, so a wait, never a
	// refusal held for an hour.
	stepAnswers := []struct {
		name, fixture, code string
		op                  Operation
	}{
		{name: "CreateCA in create_in_progress (also after a lost 201)", fixture: "error-E4474-createCA-create-in-progress.json",
			code: "E4474", op: OpCreateCA},
		{name: "CreateCA in ready_for_rotation", fixture: "error-E1955-createCA-ready-for-rotation.json", code: "E1955", op: OpCreateCA},
		{name: "CreateCA in rotating", fixture: "error-E0413-createCA-rotating.json", code: "E0413", op: OpCreateCA},
		{name: "RotateCACertificate in create_in_progress", fixture: "error-E0ade-rotateCACert-create-in-progress.json",
			code: "E0ade", op: OpRotateCACertificate},
		{name: "RotateCACertificate in rotating (also after a lost 204)", fixture: "error-Ed6a3-rotateCACert-rotating.json",
			code: "Ed6a3", op: OpRotateCACertificate},
	}
	for _, tc := range stepAnswers {
		t.Run(tc.name+" is CARotationInProgress (live "+tc.code+")", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusBadRequest, fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			var err error
			if tc.op == OpCreateCA {
				err = service.CreateCA(context.Background(), testIKSClusterID, testResourceGroupID)
			} else {
				err = service.RotateCACertificate(context.Background(), testIKSClusterID, testResourceGroupID)
			}
			g.Expect(Classify(tc.op, err)).To(Equal(ClassCARotationInProgress))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.StatusCode).To(Equal(http.StatusBadRequest))
			g.Expect(apiErr.Code).To(Equal(tc.code))
			g.Expect(fake.received()).To(HaveLen(1))
		})
	}
}

// syncBuffer is a bytes.Buffer safe for the logger's writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p.
func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns everything written so far.
func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestAdminKubeconfigNeverLogged switches go-sdk-core to debug logging, as CAPIBM's VPC and PowerVS scopes do at -v=5,
// and proves that a GetAdminKubeconfig call logs neither the private key nor its base64 form. It changes the
// process-wide go-sdk-core logger, restores it in t.Cleanup, and therefore never runs in parallel.
func TestAdminKubeconfigNeverLogged(t *testing.T) {
	t.Run("admin kubeconfig key never in debug log", func(t *testing.T) {
		g := NewWithT(t)
		captured := &syncBuffer{}
		previous := core.GetLogger()
		t.Cleanup(func() { core.SetLogger(previous) })
		core.SetLogger(core.NewLogger(core.LevelError, log.New(captured, "", 0), log.New(captured, "", 0)))
		core.SetLoggingLevel(core.LevelDebug)

		credentials := newTestCredentials(t)
		kubeconfig := synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, kubeconfigOptions{})
		cluster := fixture(t, "iks-getCluster-deployed.json")
		fake := newFakeIKS(t, func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/v2/getKubeconfig") {
				reply(http.StatusOK, kubeconfig)(w, r)
				return
			}
			reply(http.StatusOK, cluster)(w, r)
		})
		service, _ := newTestService(t, fake)

		// Control: an SDK-path call is dumped at debug level, so the capture really sees go-sdk-core's debug output.
		_, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(captured.String()).To(ContainSubstring("Response:"))
		g.Expect(captured.String()).To(ContainSubstring(testIKSClusterID))

		admin, err := service.GetAdminKubeconfig(context.Background(), testIKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(admin.KeyPEM).To(Equal(credentials.keyPEM))

		logged := captured.String()
		block, _ := pem.Decode(credentials.keyPEM)
		g.Expect(block).ToNot(BeNil())
		g.Expect(logged).ToNot(ContainSubstring(string(credentials.keyPEM)), "the PEM key")
		g.Expect(logged).ToNot(ContainSubstring(base64.StdEncoding.EncodeToString(credentials.keyPEM)), "client-key-data as IBM sends it")
		g.Expect(logged).ToNot(ContainSubstring(base64.StdEncoding.EncodeToString(block.Bytes)[:32]), "the key's DER body")
		g.Expect(logged).ToNot(ContainSubstring("client-key-data"))
	})
}

// TestUserAgentOnTheCompatPath proves that GetAdminKubeconfig sends CAPIBM's User-Agent, which it sets itself because
// it bypasses Request().
func TestUserAgentOnTheCompatPath(t *testing.T) {
	t.Run("user agent on the admin kubeconfig path", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, synthesizeKubeconfig(t, "roks-kubeconfig-shape.json", newTestCredentials(t), kubeconfigOptions{})))
		service, _ := newTestService(t, fake)
		_, err := service.GetAdminKubeconfig(context.Background(), testROKSClusterID, testResourceGroupID, KubeconfigEndpointDefault)
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(fake.last(t).Header.Values("User-Agent")).To(Equal([]string{testUserAgent}))
	})
}

// iksCreateWorkerPoolRequest is the request whose wire body is testdata/golden/createWorkerPool.json.
func iksCreateWorkerPoolRequest() CreateWorkerPoolRequest {
	return CreateWorkerPoolRequest{
		ClusterID:          testIKSClusterID,
		ResourceGroupID:    testResourceGroupID,
		Name:               "example-test-cluster-pool",
		Flavor:             "bx2.4x16",
		VPCID:              testVPCID,
		WorkerCountPerZone: 2,
		Zones: []ZoneSubnet{
			{Zone: "eu-de-1", SubnetID: testSubnetID},
			{Zone: "eu-de-2", SubnetID: "02b7-00000000-0000-4000-8000-000000000003"},
		},
	}
}

func TestCreateWorkerPool(t *testing.T) {
	created := []byte(`{"workerPoolID":"` + testIKSClusterID + `-0000001"}`)

	t.Run("golden body with zones and subnets, no operatingSystem when none is set", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, servePath("/global/v2/vpc/createWorkerPool", http.StatusCreated, created))
		service, limiter := newTestService(t, fake)
		poolID, err := service.CreateWorkerPool(context.Background(), iksCreateWorkerPoolRequest())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(poolID).To(Equal(testIKSClusterID + "-0000001"))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodPost))
		g.Expect(request.Path).To(Equal("/global/v2/vpc/createWorkerPool"))
		g.Expect(request.RawQuery).To(BeEmpty())
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
		g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(string(request.Body)).To(MatchJSON(fixture(t, "golden/createWorkerPool.json")))
		g.Expect(limiter.count()).To(Equal(1))
	})

	t.Run("ROKS entitlement is sent", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, created))
		service, _ := newTestService(t, fake)
		req := iksCreateWorkerPoolRequest()
		req.Entitlement = "ocp_entitled"
		_, err := service.CreateWorkerPool(context.Background(), req)
		g.Expect(err).ToNot(HaveOccurred())
		var body map[string]any
		g.Expect(json.Unmarshal(fake.last(t).Body, &body)).To(Succeed())
		g.Expect(body).To(HaveKeyWithValue("entitlement", "ocp_entitled"))
		g.Expect(body).ToNot(HaveKey("operatingSystem"))
	})

	t.Run("operatingSystem is sent when set, and the rest of the body stays the golden one", func(t *testing.T) {
		for _, operatingSystem := range []string{"UBUNTU_24_64", "RHCOS", "RHEL_9_64"} {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusCreated, created))
			service, _ := newTestService(t, fake)
			req := iksCreateWorkerPoolRequest()
			req.OperatingSystem = operatingSystem
			_, err := service.CreateWorkerPool(context.Background(), req)
			g.Expect(err).ToNot(HaveOccurred())
			var body, golden map[string]any
			g.Expect(json.Unmarshal(fake.last(t).Body, &body)).To(Succeed())
			g.Expect(json.Unmarshal(fixture(t, "golden/createWorkerPool.json"), &golden)).To(Succeed())
			g.Expect(body).To(HaveKeyWithValue("operatingSystem", operatingSystem))
			delete(body, "operatingSystem")
			g.Expect(body).To(Equal(golden))
		}
	})

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "live 409 E0d39 is PoolNameExists", status: http.StatusConflict, body: fixture(t, "error-E0d39-pool-name-exists.json"), expected: ClassPoolNameExists},
		{name: "another 409 is OperationInProgress", status: http.StatusConflict, body: []byte(`{"description":"synthesized: worker pool create may already be in progress"}`), expected: ClassOperationInProgress},
		{name: "400 is BadRequest", status: http.StatusBadRequest, body: []byte(`{"code":"E0001","description":"synthesized"}`), expected: ClassBadRequest},
		{name: "500 is Transient", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			poolID, err := service.CreateWorkerPool(context.Background(), iksCreateWorkerPoolRequest())
			g.Expect(poolID).To(BeEmpty())
			g.Expect(Classify(OpCreateWorkerPool, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1), "CreateWorkerPool is sent exactly once")
		})
	}

	t.Run("a 201 without workerPoolID leaves the outcome unknown", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusCreated, []byte(`{}`)))
		service, _ := newTestService(t, fake)
		_, err := service.CreateWorkerPool(context.Background(), iksCreateWorkerPoolRequest())
		g.Expect(err).To(MatchError(ContainSubstring("without a workerPoolID; the outcome of this create attempt is unknown")))
		g.Expect(Classify(OpCreateWorkerPool, err)).To(Equal(ClassTransient))
	})

	validationCases := []struct {
		name     string
		mutate   func(r *CreateWorkerPoolRequest)
		messages []string
	}{
		{name: "empty cluster ID", mutate: func(r *CreateWorkerPoolRequest) { r.ClusterID = "" }, messages: []string{"ClusterID is empty"}},
		{name: "empty resource group", mutate: func(r *CreateWorkerPoolRequest) { r.ResourceGroupID = "" }, messages: []string{"ResourceGroupID is empty", "X-Auth-Resource-Group"}},
		{name: "empty name", mutate: func(r *CreateWorkerPoolRequest) { r.Name = "" }, messages: []string{"Name is empty"}},
		{name: "empty flavor", mutate: func(r *CreateWorkerPoolRequest) { r.Flavor = "" }, messages: []string{"Flavor is empty"}},
		{name: "empty VPC", mutate: func(r *CreateWorkerPoolRequest) { r.VPCID = "" }, messages: []string{"VPCID is empty"}},
		{name: "zero workers", mutate: func(r *CreateWorkerPoolRequest) { r.WorkerCountPerZone = 0 }, messages: []string{"WorkerCountPerZone is 0; pass at least 1"}},
		{name: "unknown entitlement", mutate: func(r *CreateWorkerPoolRequest) { r.Entitlement = "x" }, messages: []string{`Entitlement "x" is not supported`}},
		{name: "no zones", mutate: func(r *CreateWorkerPoolRequest) { r.Zones = nil }, messages: []string{"Zones is empty"}},
		{name: "zone without subnet", mutate: func(r *CreateWorkerPoolRequest) { r.Zones[1].SubnetID = "" }, messages: []string{`Zones[1].SubnetID is empty; pass the ID of a VPC subnet in zone "eu-de-2"`}},
		{name: "lower-case operating system", mutate: func(r *CreateWorkerPoolRequest) { r.OperatingSystem = "ubuntu_24_64" }, messages: []string{`OperatingSystem "ubuntu_24_64" is not an IBM operating system name`}},
		{name: "operating system longer than the API allows", mutate: func(r *CreateWorkerPoolRequest) { r.OperatingSystem = strings.Repeat("A", 33) }, messages: []string{"is not an IBM operating system name; pass at most 32 upper-case letters"}},
	}
	for _, tc := range validationCases {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusCreated, created))
			service, limiter := newTestService(t, fake)
			req := iksCreateWorkerPoolRequest()
			tc.mutate(&req)
			_, err := service.CreateWorkerPool(context.Background(), req)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			for _, message := range tc.messages {
				g.Expect(err.Error()).To(ContainSubstring(message))
			}
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

// TestSetOutboundTrafficProtection covers the COMPAT day-2 call of IBM's outbound traffic protection: the path under the
// service URL's /global, IBM's operation names, the body {cluster, operation}, the resource group header the observed
// requests carried, IBM's 202, the refusals without a request and the classification of IBM's error answers, busy
// answers included. The error bodies are synthesized in IBM's ErrorResponse shape (no
// error answer of this operation has been captured); Classify reads only their status and code.
func TestSetOutboundTrafficProtection(t *testing.T) {
	for _, tc := range []struct {
		protection    string
		wantOperation string
	}{
		{protection: OutboundTrafficProtectionDisabled, wantOperation: "disable-outbound-protection"},
		{protection: OutboundTrafficProtectionEnabled, wantOperation: "enable-outbound-protection"},
	} {
		t.Run("202 for "+tc.wantOperation, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
			service, limiter := newTestService(t, fake)
			g.Expect(service.SetOutboundTrafficProtection(context.Background(), testIKSClusterID, testResourceGroupID, tc.protection)).To(Succeed())
			request := fake.last(t)
			g.Expect(request.Method).To(Equal(http.MethodPost))
			g.Expect(request.Path).To(Equal("/global/network/v2/outbound-traffic-protection"))
			g.Expect(request.RawQuery).To(BeEmpty())
			g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
			g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
			g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
			g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
				"every request observed on IBM Cloud carried the cluster's resource group")
			g.Expect(string(request.Body)).To(MatchJSON(`{"cluster":"` + testIKSClusterID + `","operation":"` + tc.wantOperation + `"}`))
			g.Expect(fake.received()).To(HaveLen(1))
			g.Expect(limiter.count()).To(Equal(1), "the call waits on the process-wide limiter like every call")
		})
	}

	t.Run("an empty resource group is refused before sending", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusAccepted, nil))
		service, limiter := newTestService(t, fake)
		err := service.SetOutboundTrafficProtection(context.Background(), testIKSClusterID, "", OutboundTrafficProtectionDisabled)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(HaveSuffix(string(OpSetOutboundTrafficProtection) + ": " + resourceGroupRefusal))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})

	t.Run("a 2xx with a body is accepted too", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusAccepted, []byte(`{"message":"accepted"}`)))
		service, _ := newTestService(t, fake)
		g.Expect(service.SetOutboundTrafficProtection(context.Background(), testIKSClusterID, testResourceGroupID, OutboundTrafficProtectionDisabled)).To(Succeed())
	})

	errorCases := []struct {
		name   string
		status int
		body   string
		want   ErrorClass
	}{
		{name: "400 is BadRequest", status: http.StatusBadRequest, want: ClassBadRequest,
			body: `{"incidentID":"00000000-0000-4000-8000-0000000000c1","code":"E0000","description":"synthesized: refused","type":"General"}`},
		{name: "401 is Unauthorized", status: http.StatusUnauthorized, want: ClassUnauthorized,
			body: `{"code":"G0001","description":"You must specify an IAM token as an Authorization header."}`},
		{name: "403 is PermissionDenied", status: http.StatusForbidden, want: ClassPermissionDenied,
			body: `{"code":"E0000","description":"synthesized: missing role"}`},
		{name: "404 is NotFound", status: http.StatusNotFound, want: ClassNotFound,
			body: `{"code":"G0004","description":"The specified cluster could not be found."}`},
		{name: "409 is OperationInProgress: the cluster is busy", status: http.StatusConflict, want: ClassOperationInProgress,
			body: `{"code":"E0000","description":"synthesized: conflict"}`},
		{name: "409 E27fd is CARotationInProgress, as on updateMaster", status: http.StatusConflict, want: ClassCARotationInProgress,
			body: `{"code":"E27fd","description":"synthesized: a CA rotation is in progress"}`},
		{name: "400 Ef9cc is ControlPlaneNotDeployed, as on updateMaster", status: http.StatusBadRequest, want: ClassControlPlaneNotDeployed,
			body: `{"code":"Ef9cc","description":"The cluster could not be updated. ` +
				`The master must be in the deployed state to perform and update."}`},
		{name: "429 is RateLimited", status: http.StatusTooManyRequests, want: ClassRateLimited},
		{name: "500 is Transient", status: http.StatusInternalServerError, want: ClassTransient,
			body: `{"code":"E0004","description":"Internal error."}`},
	}
	for _, tc := range errorCases {
		t.Run(tc.name+", sent exactly once", func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, []byte(tc.body)))
			service, _ := newTestService(t, fake)
			err := service.SetOutboundTrafficProtection(context.Background(), testIKSClusterID, testResourceGroupID, OutboundTrafficProtectionEnabled)
			g.Expect(Classify(OpSetOutboundTrafficProtection, err)).To(Equal(tc.want))
			g.Expect(fake.received()).To(HaveLen(1), "a POST of this package is never retried by the client")
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue())
			g.Expect(apiErr.Operation).To(Equal(OpSetOutboundTrafficProtection))
			g.Expect(apiErr.StatusCode).To(Equal(tc.status))
		})
	}

	for _, tc := range []struct {
		name       string
		clusterID  string
		protection string
		want       string
	}{
		{name: "empty cluster ID", clusterID: "", protection: OutboundTrafficProtectionDisabled, want: "the cluster ID is empty"},
		{name: "the API's spelling", clusterID: testIKSClusterID, protection: "Disabled",
			want: `the protection "Disabled" is neither "enabled" nor "disabled"`},
		{name: "empty protection", clusterID: testIKSClusterID, protection: "", want: `the protection "" is neither`},
	} {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusAccepted, nil))
			service, limiter := newTestService(t, fake)
			err := service.SetOutboundTrafficProtection(context.Background(), tc.clusterID, testResourceGroupID, tc.protection)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.want))
			g.Expect(Classify(OpSetOutboundTrafficProtection, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

// TestSetWorkerPoolOperatingSystem covers the COMPAT call of IBM's setWorkerPoolOperatingSystem: the path, the body
// {cluster, workerPool, operatingSystem}, the X-Auth-Resource-Group header of the cluster's resource group (IBM needs it on
// every request that names a cluster, Confirmed by the IKS API team (2026-11-28)), IBM's 202,
// the refusals without a request and the classification of IBM's error answers. No answer of this operation has been
// captured; the error bodies are synthesized in IBM's ErrorResponse shape, Ef9cc's as captured on updateMaster.
func TestSetWorkerPoolOperatingSystem(t *testing.T) {
	accepted := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }

	t.Run("posts {cluster, workerPool, operatingSystem} once, through the SDK client's BaseService", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, accepted)
		service, limiter := newTestService(t, fake)
		g.Expect(service.SetWorkerPoolOperatingSystem(context.Background(), testIKSClusterID, testResourceGroupID, testIKSClusterID+"-00000a1", "UBUNTU_24_64")).To(Succeed())
		g.Expect(fake.received()).To(HaveLen(1))
		request := fake.last(t)
		g.Expect(request.Method).To(Equal(http.MethodPost))
		g.Expect(request.Path).To(Equal("/global/v2/setWorkerPoolOperatingSystem"))
		g.Expect(request.RawQuery).To(BeEmpty())
		g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
		g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
		g.Expect(request.Header.Get("Accept")).To(Equal("application/json"))
		g.Expect(request.Header.Values("User-Agent")).To(Equal([]string{testUserAgent}))
		g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
			"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
		g.Expect(string(request.Body)).To(MatchJSON(`{"cluster": "` + testIKSClusterID + `", "workerPool": "` + testIKSClusterID +
			`-00000a1", "operatingSystem": "UBUNTU_24_64"}`))
		g.Expect(limiter.count()).To(Equal(1))
	})

	t.Run("a 202 with a body is success too", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusAccepted, []byte(`{}`)))
		service, _ := newTestService(t, fake)
		g.Expect(service.SetWorkerPoolOperatingSystem(context.Background(), testROKSClusterID, testResourceGroupID, "p", "RHCOS")).To(Succeed())
	})

	errorCases := []struct {
		name     string
		status   int
		body     []byte
		expected ErrorClass
	}{
		{name: "400 is BadRequest", status: http.StatusBadRequest,
			body: []byte(`{"code":"E0001","description":"synthesized: the operating system is not supported"}`), expected: ClassBadRequest},
		// IBM's body of Ef9cc as captured on updateMaster
		// (testdata/error-Ef9cc-updateMaster-control-plane-not-deployed.json):
		// a control plane that is not deployed refuses the request whatever it asks for.
		{name: "400 Ef9cc (the control plane is not deployed) is ControlPlaneNotDeployed", status: http.StatusBadRequest,
			body: []byte(`{"incidentID":"00000000-0000-4000-8000-0000000000f3","code":"Ef9cc","description":"The cluster could ` +
				`not be updated. The master must be in the deployed state to perform and update.","type":"BadRequest"}`),
			expected: ClassControlPlaneNotDeployed},
		{name: "the documented 403 is OperatingSystemChangeRefused", status: http.StatusForbidden,
			body: []byte(`{"description":"The worker pool's operating system is not suitable for an upgrade this way."}`), expected: ClassOperatingSystemChangeRefused},
		{name: "any 403 is OperatingSystemChangeRefused", status: http.StatusForbidden, body: nil, expected: ClassOperatingSystemChangeRefused},
		{name: "401 is Unauthorized", status: http.StatusUnauthorized, body: nil, expected: ClassUnauthorized},
		{name: "404 is NotFound", status: http.StatusNotFound, body: []byte(`{"code":"G0004"}`), expected: ClassNotFound},
		{name: "429 is RateLimited", status: http.StatusTooManyRequests, body: nil, expected: ClassRateLimited},
		{name: "500 is Transient", status: http.StatusInternalServerError, body: nil, expected: ClassTransient},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(tc.status, tc.body))
			service, _ := newTestService(t, fake)
			err := service.SetWorkerPoolOperatingSystem(context.Background(), testIKSClusterID, testResourceGroupID, "p", "UBUNTU_24_64")
			g.Expect(Classify(OpSetWorkerPoolOperatingSystem, err)).To(Equal(tc.expected))
			g.Expect(fake.received()).To(HaveLen(1), "sent exactly once, never retried by the client")
		})
	}

	t.Run("a refusal keeps IBM's code, description and incident", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusBadRequest, []byte(`{"code":"E0001","description":"synthesized","incidentID":"i-1"}`)))
		service, _ := newTestService(t, fake)
		err := service.SetWorkerPoolOperatingSystem(context.Background(), testIKSClusterID, testResourceGroupID, "p", "UBUNTU_24_64")
		var apiErr *APIError
		g.Expect(errors.As(err, &apiErr)).To(BeTrue())
		g.Expect(*apiErr).To(Equal(APIError{Operation: OpSetWorkerPoolOperatingSystem, StatusCode: http.StatusBadRequest,
			Code: "E0001", Description: "synthesized", IncidentID: "i-1"}))
	})

	refused := []struct {
		name            string
		clusterID       string
		poolID          string
		operatingSystem string
		// noResourceGroup sends an empty resource group; every other case sends testResourceGroupID.
		noResourceGroup bool
		message         string
	}{
		{name: "empty cluster ID", poolID: "p", operatingSystem: "RHCOS", message: "the cluster ID is empty"},
		// The whole text: it must not claim that setWorkerPoolOperatingSystem needs the header, which is not yet verified.
		{name: "empty resource group", clusterID: "c", poolID: "p", operatingSystem: "RHCOS", noResourceGroup: true,
			message: "SetWorkerPoolOperatingSystem: " + resourceGroupRefusal},
		{name: "empty pool ID", clusterID: "c", operatingSystem: "RHCOS", message: "the pool ID is empty"},
		{name: "empty operating system", clusterID: "c", poolID: "p", message: "the operating system is empty"},
		{name: "lower-case operating system", clusterID: "c", poolID: "p", operatingSystem: "rhcos",
			message: `the operating system "rhcos" is not an IBM operating system name`},
		{name: "operating system with a space", clusterID: "c", poolID: "p", operatingSystem: "RH COS",
			message: `the operating system "RH COS" is not an IBM operating system name`},
	}
	for _, tc := range refused {
		t.Run("refused before sending: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, accepted)
			service, limiter := newTestService(t, fake)
			resourceGroupID := testResourceGroupID
			if tc.noResourceGroup {
				resourceGroupID = ""
			}
			err := service.SetWorkerPoolOperatingSystem(context.Background(), tc.clusterID, resourceGroupID, tc.poolID, tc.operatingSystem)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(ContainSubstring(tc.message))
			g.Expect(Classify(OpSetWorkerPoolOperatingSystem, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}
