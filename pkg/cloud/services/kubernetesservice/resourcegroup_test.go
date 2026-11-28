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

// This file pins X-Auth-Resource-Group on every request of KubernetesService in one table: IBM needs the cluster's
// resource group on every request that names a cluster, by ID or by name, in the path, the query or the body. Confirmed
// by the IKS API team (2026-11-28): "Send resource group header for requests which require the clusterID". The
// per-method tests pin each request's whole shape; this table makes sure that no method, including one added later,
// sends a cluster without its resource group or sends a request without one when it is empty.

import (
	"context"
	"encoding/base64"
	"net/http"
	"reflect"
	"sort"
	"testing"

	. "github.com/onsi/gomega"
)

// resourceGroupCall is one KubernetesService method as the resource group table calls it.
type resourceGroupCall struct {
	// op is the method's Operation; its name is the method's name.
	op Operation
	// answer is the fake IBM's successful answer to the method's request.
	answer http.HandlerFunc
	// call sends the method's request for testIKSClusterID with resourceGroupID as the cluster's resource group.
	call func(ctx context.Context, s *Service, resourceGroupID string) error
	// refusal is the text the error of a call with an empty resource group ends with: resourceGroupRefusal for the
	// methods that take the resource group as an argument, the request type's own validation text for those that carry
	// it in their request.
	refusal string
}

// resourceGroupCalls returns one call per KubernetesService method whose request names a cluster, or (CreateCluster)
// the resource group the cluster is created in.
func resourceGroupCalls(t *testing.T) []resourceGroupCall {
	t.Helper()
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	accepted := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }
	credentials := newTestCredentials(t)
	return []resourceGroupCall{
		{op: OpGetCluster, answer: reply(http.StatusOK, fixture(t, "iks-getCluster-normal.json")),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.GetCluster(ctx, testIKSClusterID, rg)
				return err
			}},
		{op: OpCreateCluster, answer: reply(http.StatusCreated, fixture(t, "createCluster-201-non-critical-errors.json")),
			call: func(ctx context.Context, s *Service, rg string) error {
				req := iksCreateRequest()
				req.ResourceGroupID = rg
				_, err := s.CreateCluster(ctx, req)
				return err
			},
			refusal: "ResourceGroupID is empty; pass the ID of the cluster's resource group (IBMCloudManagedCluster " +
				"spec.resourceGroup), which IBM requires as X-Auth-Resource-Group"},
		{op: OpDeleteCluster, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.DeleteCluster(ctx, testIKSClusterID, rg, DeleteClusterOptions{PersistentStorage: RetainPersistentStorage})
			}},
		{op: OpUpdateControlPlaneVersion, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.UpdateControlPlaneVersion(ctx, testIKSClusterID, rg, "1.37")
			}},
		{op: OpListControlPlaneUpgrades, answer: reply(http.StatusOK, fixture(t, "graphql-possibleUpgrades-none.json")),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.ListControlPlaneUpgrades(ctx, testIKSClusterID, rg)
				return err
			}},
		{op: OpGetAdminKubeconfig,
			answer: reply(http.StatusOK, synthesizeKubeconfig(t, "iks-kubeconfig-shape.json", credentials, kubeconfigOptions{})),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.GetAdminKubeconfig(ctx, testIKSClusterID, rg, KubeconfigEndpointVPE)
				return err
			}},
		{op: OpCreateCA, answer: reply(http.StatusCreated, nil),
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.CreateCA(ctx, testIKSClusterID, rg)
			}},
		{op: OpRotateCACertificate, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.RotateCACertificate(ctx, testIKSClusterID, rg)
			}},
		{op: OpGetCACertificate,
			answer: reply(http.StatusOK, []byte(`{"caCert":"`+base64.StdEncoding.EncodeToString(credentials.caPEM)+`","rotatedAt":""}`)),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.GetCACertificate(ctx, testIKSClusterID, rg)
				return err
			}},
		{op: OpSetOutboundTrafficProtection, answer: accepted,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.SetOutboundTrafficProtection(ctx, testIKSClusterID, rg, OutboundTrafficProtectionEnabled)
			}},
		{op: OpListWorkerPools, answer: reply(http.StatusOK, fixture(t, "iks-getWorkerPools-normal.json")),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.ListWorkerPools(ctx, testIKSClusterID, rg)
				return err
			}},
		{op: OpCreateWorkerPool, answer: reply(http.StatusCreated, []byte(`{"workerPoolID":"`+testPoolID+`"}`)),
			call: func(ctx context.Context, s *Service, rg string) error {
				req := iksCreateWorkerPoolRequest()
				req.ResourceGroupID = rg
				_, err := s.CreateWorkerPool(ctx, req)
				return err
			},
			refusal: "ResourceGroupID is empty; pass spec.resourceGroup.id of the IBMCloudManagedCluster, which CAPIBM sends " +
				"as X-Auth-Resource-Group with every request that names a cluster, as IBM requires"},
		{op: OpResizeWorkerPool, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.ResizeWorkerPool(ctx, testIKSClusterID, rg, testPoolID, 2)
			}},
		{op: OpRemoveWorkerPool, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.RemoveWorkerPool(ctx, testIKSClusterID, rg, testPoolID)
			}},
		{op: OpSetWorkerPoolOperatingSystem, answer: accepted,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.SetWorkerPoolOperatingSystem(ctx, testIKSClusterID, rg, testPoolID, "UBUNTU_24_64")
			}},
		{op: OpListWorkers, answer: reply(http.StatusOK, fixture(t, "iks-getWorkers-normal.json")),
			call: func(ctx context.Context, s *Service, rg string) error {
				_, err := s.ListWorkers(ctx, testIKSClusterID, rg)
				return err
			}},
		{op: OpReplaceWorker, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.ReplaceWorker(ctx, testIKSClusterID, rg, "w1", true)
			}},
		{op: OpRemoveWorker, answer: noContent,
			call: func(ctx context.Context, s *Service, rg string) error {
				return s.RemoveWorker(ctx, testIKSClusterID, rg, "w1")
			}},
	}
}

// methodsWithoutCluster are the KubernetesService methods whose request names no cluster and so carries no resource
// group: ListVersions lists the versions a new cluster can have, account-wide, and ListClusters lists the clusters of
// every resource group of the account, which it can only do without the header.
var methodsWithoutCluster = []string{"ListVersions", "ListClusters"}

// TestEveryClusterRequestCarriesTheResourceGroup sends every request that names a cluster and asserts that IBM receives
// exactly one request with the cluster's resource group as its only X-Auth-Resource-Group value.
func TestEveryClusterRequestCarriesTheResourceGroup(t *testing.T) {
	for _, tc := range resourceGroupCalls(t) {
		t.Run(string(tc.op), func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, tc.answer)
			service, limiter := newTestService(t, fake)
			g.Expect(tc.call(context.Background(), service, testResourceGroupID)).To(Succeed())
			g.Expect(fake.received()).To(HaveLen(1))
			g.Expect(fake.last(t).Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
				"IBM needs the resource group on every request that names a cluster, Confirmed by the IKS API team (2026-11-28)")
			g.Expect(limiter.count()).To(Equal(1))
		})
	}
}

// TestEveryClusterRequestRefusesAnEmptyResourceGroup asserts that a request that names a cluster is never sent
// without its resource group: an empty one is refused before the limiter, with a text that names the missing input,
// and classified ClassBadRequest, never ClassNotFound, so that no caller can read it as a missing cluster.
func TestEveryClusterRequestRefusesAnEmptyResourceGroup(t *testing.T) {
	for _, tc := range resourceGroupCalls(t) {
		t.Run(string(tc.op), func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, tc.answer)
			service, limiter := newTestService(t, fake)
			err := tc.call(context.Background(), service, "")
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			refusal := tc.refusal
			if refusal == "" {
				refusal = string(tc.op) + ": " + resourceGroupRefusal
			}
			g.Expect(err.Error()).To(HaveSuffix(refusal))
			g.Expect(Classify(tc.op, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}
}

// TestRequestsWithoutClusterCarryNoResourceGroup pins the requests that name no cluster (methodsWithoutCluster): they
// are account-wide, so they carry no X-Auth-Resource-Group; ListClusters would list only one resource group with it.
func TestRequestsWithoutClusterCarryNoResourceGroup(t *testing.T) {
	calls := map[string]struct {
		answer http.HandlerFunc
		call   func(ctx context.Context, s *Service) error
	}{
		"ListVersions": {answer: reply(http.StatusOK, fixture(t, "versions.json")),
			call: func(ctx context.Context, s *Service) error {
				_, err := s.ListVersions(ctx)
				return err
			}},
		"ListClusters": {answer: reply(http.StatusOK, fixture(t, "listClusters-two-groups.json")),
			call: func(ctx context.Context, s *Service) error {
				_, err := s.ListClusters(ctx)
				return err
			}},
	}
	for _, method := range methodsWithoutCluster {
		t.Run(method, func(t *testing.T) {
			g := NewWithT(t)
			tc, ok := calls[method]
			g.Expect(ok).To(BeTrue(), "methodsWithoutCluster names %s, so this test calls it", method)
			fake := newFakeIKS(t, tc.answer)
			service, limiter := newTestService(t, fake)
			g.Expect(tc.call(context.Background(), service)).To(Succeed())
			g.Expect(fake.received()).To(HaveLen(1))
			g.Expect(fake.last(t).Header.Values("X-Auth-Resource-Group")).To(BeEmpty())
			g.Expect(limiter.count()).To(Equal(1))
		})
	}
}

// TestTheResourceGroupTableCoversEveryMethod fails when KubernetesService gains a method that is neither in the
// resource group table nor in methodsWithoutCluster, so that a new request cannot skip the header unnoticed.
func TestTheResourceGroupTableCoversEveryMethod(t *testing.T) {
	g := NewWithT(t)
	calls := resourceGroupCalls(t)
	covered := make([]string, 0, len(calls)+len(methodsWithoutCluster))
	for _, tc := range calls {
		covered = append(covered, string(tc.op))
	}
	covered = append(covered, methodsWithoutCluster...)
	sort.Strings(covered)
	iface := reflect.TypeFor[KubernetesService]()
	methods := make([]string, 0, iface.NumMethod())
	for i := range iface.NumMethod() {
		methods = append(methods, iface.Method(i).Name)
	}
	sort.Strings(methods)
	g.Expect(covered).To(Equal(methods), "every KubernetesService method is in resourceGroupCalls or methodsWithoutCluster")
}
