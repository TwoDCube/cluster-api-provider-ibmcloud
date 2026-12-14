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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/resourcecontroller"

	. "github.com/onsi/gomega"
)

// The tests of this file cover the resolution of spec.imageRegistry.cos (controlplane_cos.go) against a fake
// Resource Controller: which calls each identifier makes, what the answer must hold for the reference to resolve, and
// the condition, outcome and status.cosInstance of every failure. The create flow around it is tested through the
// controller (internal/controllers/managed).

const (
	cosTestResourceGroupID = "0123456789abcdef0123456789abcdef"
	cosTestAccount         = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
	cosTestGUID            = "00000000-0000-4000-8000-000000000c05"
	cosTestName            = "team-a-registry"
	// cosTestKMSServiceID is the resource_id of an instance of another service; any ID but COSServiceID does.
	cosTestKMSServiceID = "eb8e5f5e-0000-4000-8000-00000000c0de"
)

// cosTestCRN returns the CRN of the instance with guid in the test account.
func cosTestCRN(guid string) string {
	return "crn:v1:bluemix:public:cloud-object-storage:global:a/" + cosTestAccount + ":" + guid + "::"
}

// cosTestInstance returns an active Cloud Object Storage instance of the test resource group, as the Resource
// Controller answers it.
func cosTestInstance(guid, name string) resourcecontrollerv2.ResourceInstance {
	return resourcecontrollerv2.ResourceInstance{
		ID:              core.StringPtr(cosTestCRN(guid)),
		GUID:            core.StringPtr(guid),
		CRN:             core.StringPtr(cosTestCRN(guid)),
		Name:            core.StringPtr(name),
		State:           core.StringPtr("active"),
		ResourceID:      core.StringPtr(COSServiceID),
		ResourceGroupID: core.StringPtr(cosTestResourceGroupID),
	}
}

// cosAnswer is one scripted answer of the fake Resource Controller.
type cosAnswer struct {
	instance *resourcecontrollerv2.ResourceInstance
	list     *resourcecontrollerv2.ResourceInstancesList
	status   int // 0 means no response (the request never reached the service)
	err      error
}

// fakeResourceController answers GetResourceInstance and ListResourceInstances from scripts and records every request.
// Any other method of the interface panics through the nil embedded interface, which fails the test: the lookup must
// only read.
type fakeResourceController struct {
	resourcecontroller.ResourceController

	// get answers GetResourceInstance by the requested ID; a missing ID is answered with 404.
	get map[string]cosAnswer
	// pages answers ListResourceInstances in order; a request past the last page fails the test.
	pages []cosAnswer
	// endless answers every listing with a page that has a next page.
	endless bool

	gets  []string
	lists []resourcecontrollerv2.ListResourceInstancesOptions
	t     *testing.T
}

// GetResourceInstance implements resourcecontroller.ResourceController.
func (f *fakeResourceController) GetResourceInstance(options *resourcecontrollerv2.GetResourceInstanceOptions) (
	*resourcecontrollerv2.ResourceInstance, *core.DetailedResponse, error) {
	id := ptr.Deref(options.ID, "")
	f.gets = append(f.gets, id)
	answer, ok := f.get[id]
	if !ok {
		answer = cosAnswer{status: http.StatusNotFound, err: errors.New("Instance not found")}
	}
	return answer.instance, cosResponse(answer.status), answer.err
}

// ListResourceInstances implements resourcecontroller.ResourceController.
func (f *fakeResourceController) ListResourceInstances(options *resourcecontrollerv2.ListResourceInstancesOptions) (
	*resourcecontrollerv2.ResourceInstancesList, *core.DetailedResponse, error) {
	f.lists = append(f.lists, *options)
	if f.endless {
		return &resourcecontrollerv2.ResourceInstancesList{NextURL: core.StringPtr("/v2/resource_instances?start=again")},
			cosResponse(http.StatusOK), nil
	}
	if len(f.lists) > len(f.pages) {
		f.t.Errorf("ListResourceInstances called %d times, but the script has %d pages", len(f.lists), len(f.pages))
		return nil, nil, errors.New("fakeResourceController: no more pages")
	}
	answer := f.pages[len(f.lists)-1]
	return answer.list, cosResponse(answer.status), answer.err
}

// cosResponse returns a DetailedResponse with status, or nil for 0.
func cosResponse(status int) *core.DetailedResponse {
	if status == 0 {
		return nil
	}
	return &core.DetailedResponse{StatusCode: status}
}

// cosPage returns a listing page with instances and, when next is set, a next page starting there.
func cosPage(next string, instances ...resourcecontrollerv2.ResourceInstance) cosAnswer {
	list := &resourcecontrollerv2.ResourceInstancesList{Resources: instances, RowsCount: ptr.To(int64(len(instances)))}
	if next != "" {
		list.NextURL = core.StringPtr("/v2/resource_instances?start=" + next)
	}
	return cosAnswer{list: list, status: http.StatusOK}
}

// newCOSTestScope returns a scope of an OpenShift control plane in the test resource group whose registry instance is
// referenced by reference, with builder as its ClientBuilder.
func newCOSTestScope(t *testing.T, builder ClientBuilder, reference controlplanev1.COSInstanceIdentifier) *ControlPlaneScope {
	t.Helper()
	cp := &controlplanev1.IBMCloudManagedControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev"},
		Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionOpenShift,
			Version:      "4.21",
			ImageRegistry: controlplanev1.ImageRegistrySpec{COS: controlplanev1.COSInstanceSource{
				Type: controlplanev1.SourceTypeReference, Reference: reference}},
		},
	}
	scope, err := NewControlPlaneScope(newCPScopeParams(builder), &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}, cp, cpNoPersist)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	scope.InfraCluster = &infrav1.IBMCloudManagedCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev"},
		Spec: infrav1.IBMCloudManagedClusterSpec{Region: "eu-de", ResourceGroup: infrav1.ResourceGroupReference{ID: cosTestResourceGroupID}}}
	return scope
}

// cosTestClients returns the clients of a reconcile of the controller identity; the lookup needs only the identity.
func cosTestClients() *controlPlaneClients {
	return &controlPlaneClients{identity: credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}}
}

// TestControlPlaneResolveCOSInstance is the table of the resolution: every identifier, every answer that resolves and
// every one that does not, with the condition, the outcome, the calls and status.cosInstance it leaves.
func TestControlPlaneResolveCOSInstance(t *testing.T) {
	const (
		notFound  = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason
		ambiguous = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNameAmbiguousReason
		wrong     = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason
		inactive  = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason
		denied    = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason
		apiError  = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason
		invalid   = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason
	)
	other := "00000000-0000-4000-8000-0000000000aa"
	withState := func(state string) *resourcecontrollerv2.ResourceInstance {
		instance := cosTestInstance(cosTestGUID, cosTestName)
		instance.State = core.StringPtr(state)
		return &instance
	}
	kms := cosTestInstance(cosTestGUID, cosTestName)
	kms.ResourceID = core.StringPtr(cosTestKMSServiceID)
	kms.CRN = core.StringPtr(strings.Replace(cosTestCRN(cosTestGUID), "cloud-object-storage", "kms", 1))
	withoutCRN := cosTestInstance(cosTestGUID, cosTestName)
	withoutCRN.CRN = nil
	found := cosTestInstance(cosTestGUID, cosTestName)
	resolved := controlplanev1.ResolvedCOSInstance{CRN: cosTestCRN(cosTestGUID), ID: cosTestGUID, Name: cosTestName}
	previous := controlplanev1.ResolvedCOSInstance{CRN: cosTestCRN(other), ID: other, Name: "earlier"}
	// otherNamed, otherService and otherGroup are entries an answer that ignored a filter would hold.
	otherNamed := cosTestInstance(other, "another-registry")
	otherService := cosTestInstance(other, cosTestName)
	otherService.ResourceID = core.StringPtr(cosTestKMSServiceID)
	otherGroup := cosTestInstance(other, cosTestName)
	otherGroup.ResourceGroupID = core.StringPtr("fedcba9876543210fedcba9876543210")

	testCases := []struct {
		name      string
		reference controlplanev1.COSInstanceIdentifier
		// mutate changes the control plane before the lookup, for the shapes the CRD refuses.
		mutate       func(cp *controlplanev1.IBMCloudManagedControlPlane)
		get          map[string]cosAnswer
		pages        []cosAnswer
		endless      bool
		noRC         bool
		wantCRN      string
		wantStatus   controlplanev1.ResolvedCOSInstance
		wantReason   string
		wantKind     OutcomeKind
		wantInterval Interval
		wantMessage  []string
		wantGets     []string
		wantLists    int
		// wantInvalidated is true when the failure rebuilds the identity's authenticator.
		wantInvalidated bool
	}{
		{name: "crn resolves by its GUID", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			get:     map[string]cosAnswer{cosTestGUID: {instance: &found, status: http.StatusOK}},
			wantCRN: cosTestCRN(cosTestGUID), wantStatus: resolved, wantGets: []string{cosTestGUID}},
		{name: "id resolves", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:     map[string]cosAnswer{cosTestGUID: {instance: &found, status: http.StatusOK}},
			wantCRN: cosTestCRN(cosTestGUID), wantStatus: resolved, wantGets: []string{cosTestGUID}},
		{name: "name resolves in the cluster's resource group", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:   []cosAnswer{cosPage("", found)},
			wantCRN: cosTestCRN(cosTestGUID), wantStatus: resolved, wantLists: 1},
		{name: "name resolves on the second page", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:   []cosAnswer{cosPage("page-2"), cosPage("", found)},
			wantCRN: cosTestCRN(cosTestGUID), wantStatus: resolved, wantLists: 2},
		{name: "an answer that ignored the filters still resolves to the only match",
			reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:     []cosAnswer{cosPage("", otherNamed, otherService, otherGroup, found)},
			wantCRN:   cosTestCRN(cosTestGUID), wantStatus: resolved, wantLists: 1},
		{name: "a name no instance has is not found", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages: []cosAnswer{cosPage("")}, wantReason: notFound, wantKind: OutcomeTerminal, wantLists: 1,
			wantMessage: []string{"no active or provisioning Cloud Object Storage instance named team-a-registry exists in resource " +
				"group " + cosTestResourceGroupID + ", the resource group of the IBM cluster, or the CAPIBM controller identity cannot see one " +
				"(spec.imageRegistry.cos.reference.name of IBMCloudManagedControlPlane/dev)",
				"reference an instance of another resource group by crn or id in a new control plane (imageRegistry is immutable)"}},
		{name: "a name two instances have is ambiguous", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{cosPage("", found, cosTestInstance(other, cosTestName))},
			wantReason: ambiguous, wantKind: OutcomeTerminal, wantLists: 1,
			wantMessage: []string{"2 Cloud Object Storage instances of resource group " + cosTestResourceGroupID + " are named team-a-registry " +
				"(spec.imageRegistry.cos.reference.name of IBMCloudManagedControlPlane/dev): " + cosTestCRN(other) + ", " +
				cosTestCRN(cosTestGUID) + "; IBM does not keep instance names unique, so CAPIBM picks none"}},
		{name: "an ambiguous name lists three CRNs and counts the rest", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages: []cosAnswer{cosPage("", cosTestInstance("00000000-0000-4000-8000-000000000001", cosTestName),
				cosTestInstance("00000000-0000-4000-8000-000000000002", cosTestName), cosTestInstance("00000000-0000-4000-8000-000000000003", cosTestName),
				cosTestInstance("00000000-0000-4000-8000-000000000004", cosTestName), cosTestInstance("00000000-0000-4000-8000-000000000005", cosTestName))},
			wantReason: ambiguous, wantKind: OutcomeTerminal, wantLists: 1,
			wantMessage: []string{"5 Cloud Object Storage instances", cosTestCRN("00000000-0000-4000-8000-000000000003") + " and 2 more;"}},
		{name: "an unknown GUID is not found", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			wantReason: notFound, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"no Cloud Object Storage instance with the GUID " + cosTestGUID + " exists, or the CAPIBM controller " +
				"identity cannot see it (spec.imageRegistry.cos.reference.id of IBMCloudManagedControlPlane/dev)"}},
		{name: "an unknown CRN is not found", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			wantReason: notFound, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"(spec.imageRegistry.cos.reference.crn of IBMCloudManagedControlPlane/dev)"}},
		{name: "a CRN whose GUID belongs to an instance with another CRN is not found",
			reference:  controlplanev1.COSInstanceIdentifier{CRN: strings.Replace(cosTestCRN(cosTestGUID), cosTestAccount, "ffffffffffffffffffffffffffffffff", 1)},
			get:        map[string]cosAnswer{cosTestGUID: {instance: &found, status: http.StatusOK}},
			wantReason: notFound, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"the instance with its GUID " + cosTestGUID + " has the CRN " + cosTestCRN(cosTestGUID)}},
		{name: "an instance of another service is refused", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: &kms, status: http.StatusOK}},
			wantReason: wrong, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"Cloud Object Storage instance " + cosTestGUID + " (spec.imageRegistry.cos.reference.id) of " +
				"IBMCloudManagedControlPlane/dev is an instance of service kms, not of Cloud Object Storage"}},
		{name: "a provisioning instance is waited for", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState("provisioning"), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeNotDone, wantInterval: IntervalClusterProvisioning, wantGets: []string{cosTestGUID},
			wantMessage: []string{"is provisioning; CAPIBM creates the cluster once it is active, and checks every minute"}},
		{name: "a pre-provisioning instance is waited for", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState("pre_provisioning"), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeNotDone, wantInterval: IntervalClusterProvisioning, wantGets: []string{cosTestGUID}},
		{name: "an inactive instance needs a human", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState("inactive"), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"is inactive, not active; IBM stores the registry only in an active instance"}},
		{name: "a deleted instance pending reclamation needs a human", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState("pending_reclamation"), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"is pending_reclamation, not active", "it was deleted and IBM has not reclaimed it yet, so " +
				"restore it with ibmcloud resource reclamation-restore, or reference another one in a new control plane"}},
		// IBM answers a reclaimed instance with HTTP 200 and state removed, never 404 (observed on IBM Cloud 2026-11-29):
		// nothing restores it, so the message asks for another instance only.
		{name: "a reclaimed instance needs another instance", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState("removed"), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"is removed, not active; IBM stores the registry only in an active instance: it was deleted " +
				"and IBM has reclaimed it, so it cannot be restored; reference another one in a new control plane " +
				"(imageRegistry is immutable)"}},
		{name: "an instance without a state needs a human", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: withState(""), status: http.StatusOK}},
			wantReason: inactive, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"is (none), not active"}},
		{name: "an answer without a CRN is retried", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {instance: &withoutCRN, status: http.StatusOK}},
			wantReason: apiError, wantKind: OutcomeTransient, wantGets: []string{cosTestGUID},
			wantMessage: []string{"without its CRN, which the create request needs; CAPIBM retries"}},
		// The crn path compares IBM's CRN with the reference; an answer without one is incomplete, not another instance,
		// so it is retried like on the id and name paths instead of being reported as a wrong CRN.
		{name: "an answer without a CRN is retried on the crn path", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			get:        map[string]cosAnswer{cosTestGUID: {instance: &withoutCRN, status: http.StatusOK}},
			wantReason: apiError, wantKind: OutcomeTransient, wantGets: []string{cosTestGUID},
			wantMessage: []string{"IBM Cloud reported Cloud Object Storage instance " + cosTestCRN(cosTestGUID) +
				" (spec.imageRegistry.cos.reference.crn) without its CRN, which the create request needs; CAPIBM retries"}},
		{name: "an answer without a CRN is retried on the name path", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{cosPage("", withoutCRN)},
			wantReason: apiError, wantKind: OutcomeTransient, wantLists: 1,
			wantMessage: []string{"IBM Cloud reported Cloud Object Storage instance (none) named team-a-registry " +
				"(spec.imageRegistry.cos.reference.name) without its CRN, which the create request needs; CAPIBM retries"}},
		{name: "a read answered without a result is retried", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {status: http.StatusOK}},
			wantReason: apiError, wantKind: OutcomeTransient, wantGets: []string{cosTestGUID},
			wantMessage: []string{"IBM Cloud answered HTTP 200 while getting Cloud Object Storage instance " + cosTestGUID}},
		{name: "a listing answered without a result is retried", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{{status: http.StatusOK}},
			wantReason: apiError, wantKind: OutcomeTransient, wantLists: 1,
			wantMessage: []string{"IBM Cloud answered HTTP 200 while listing the Cloud Object Storage instances named team-a-registry"}},
		// IBM answered, so the message must not say that CAPIBM could not reach it.
		{name: "a next page link that cannot be read is retried", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages: []cosAnswer{{list: &resourcecontrollerv2.ResourceInstancesList{NextURL: core.StringPtr("%zz"),
				Resources: []resourcecontrollerv2.ResourceInstance{found}}, status: http.StatusOK}},
			wantReason: apiError, wantKind: OutcomeTransient, wantLists: 1,
			wantMessage: []string{"IBM Cloud answered with a link to the next page (next_url) that CAPIBM cannot read while listing the " +
				"Cloud Object Storage instances named team-a-registry in resource group " + cosTestResourceGroupID + "; CAPIBM retries"}},
		// A listing that matches nothing answers 200 with no resources; a 404 says nothing about the name, so it is
		// retried and status.cosInstance is kept.
		{name: "a 404 of the listing is retried, not reported as not found", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{{status: http.StatusNotFound, err: errors.New("Not Found")}},
			wantReason: apiError, wantKind: OutcomeTransient, wantLists: 1,
			wantMessage: []string{"IBM Cloud answered HTTP 404 while listing the Cloud Object Storage instances named team-a-registry"}},
		{name: "a 403 is PermissionDenied and names the role", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {status: http.StatusForbidden, err: errors.New("Forbidden")}},
			wantReason: denied, wantKind: OutcomeTerminal, wantGets: []string{cosTestGUID},
			wantMessage: []string{"IBM Cloud refused getting Cloud Object Storage instance " + cosTestGUID + " (spec.imageRegistry.cos.reference.id) " +
				"with HTTP 403: the credentials of the CAPIBM controller identity need the Viewer platform role (or higher) on the Cloud " +
				"Object Storage instance, which the Administrator platform role that IBM documents for its registry includes"}},
		{name: "a 401 rebuilds the authenticator", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {status: http.StatusUnauthorized, err: errors.New("Unauthorized")}},
			wantReason: denied, wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState, wantGets: []string{cosTestGUID},
			wantInvalidated: true,
			wantMessage: []string{"IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while getting " +
				"Cloud Object Storage instance"}},
		{name: "an IAM refusal rebuilds the authenticator", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{{err: fmt.Errorf("%w: IAM answered HTTP 400", errIAMRejectedCredentials)}},
			wantReason: denied, wantKind: OutcomeNotDone, wantInterval: IntervalSteadyState, wantLists: 1, wantInvalidated: true,
			wantMessage: []string{"The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity while " +
				"listing the Cloud Object Storage instances named team-a-registry in resource group " + cosTestResourceGroupID +
				", so the request was not sent"}},
		{name: "a 429 is rate limited", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			pages:      []cosAnswer{{status: http.StatusTooManyRequests, err: errors.New("Too Many Requests")}},
			wantReason: apiError, wantKind: OutcomeRateLimited, wantLists: 1,
			wantMessage: []string{"IBM Cloud rate limited CAPIBM (HTTP 429) while listing"}},
		{name: "a 500 is retried", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {status: http.StatusInternalServerError, err: errors.New("Internal Server Error")}},
			wantReason: apiError, wantKind: OutcomeTransient, wantGets: []string{cosTestGUID},
			wantMessage: []string{"IBM Cloud answered HTTP 500 while getting"}},
		{name: "a network error is retried", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			get:        map[string]cosAnswer{cosTestGUID: {err: errors.New("dial tcp: connection refused")}},
			wantReason: apiError, wantKind: OutcomeTransient, wantGets: []string{cosTestGUID},
			wantMessage: []string{"CAPIBM could not reach IBM Cloud while getting"}},
		{name: "a listing that never ends is retried", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			endless: true, wantReason: apiError, wantKind: OutcomeTransient, wantLists: cosMaxListPages,
			wantMessage: []string{"IBM Cloud returned more than 50 pages while listing"}},
		{name: "a Resource Controller client that cannot be built is retried", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			noRC: true, wantReason: apiError, wantKind: OutcomeTransient,
			wantMessage: []string{"CAPIBM cannot build the Resource Controller client of the CAPIBM controller identity"}},
		{name: "two identifiers are refused before any call",
			reference:  controlplanev1.COSInstanceIdentifier{ID: cosTestGUID, Name: cosTestName},
			wantReason: invalid, wantKind: OutcomeTerminal,
			wantMessage: []string{"spec.imageRegistry.cos.reference of IBMCloudManagedControlPlane/dev sets 2 of crn, id and " +
				"name; set exactly one of them"}},
		{name: "no identifier is refused before any call", reference: controlplanev1.COSInstanceIdentifier{},
			wantReason: invalid, wantKind: OutcomeTerminal, wantMessage: []string{"sets 0 of crn, id and name"}},
		{name: "a type other than Reference is refused before any call", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			mutate: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry.COS.Type = "Provision"
			},
			wantReason: invalid, wantKind: OutcomeTerminal,
			wantMessage: []string{`spec.imageRegistry.cos.type of IBMCloudManagedControlPlane/dev is "Provision"`}},
		{name: "a bucket CRN is refused before any call",
			reference:  controlplanev1.COSInstanceIdentifier{CRN: strings.TrimSuffix(cosTestCRN(cosTestGUID), "::") + ":bucket:registry"},
			wantReason: invalid, wantKind: OutcomeTerminal, wantMessage: []string{"is not the CRN of a Cloud Object Storage instance"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			rc := &fakeResourceController{get: tc.get, pages: tc.pages, endless: tc.endless, t: t}
			builder := &cpScopeBuilder{resourceController: rc}
			if tc.noRC {
				builder.resourceController = nil
			}
			scope := newCOSTestScope(t, builder, tc.reference)
			if tc.mutate != nil {
				tc.mutate(scope.ControlPlane)
			}
			scope.ControlPlane.Status.COSInstance = previous

			crn, outcome, ok := scope.resolveCOSInstance(context.Background(), cosTestClients())

			g.Expect(rc.gets).To(Equal(tc.wantGets), "GetResourceInstance requests")
			g.Expect(rc.lists).To(HaveLen(tc.wantLists), "ListResourceInstances requests")
			for i, list := range rc.lists {
				g.Expect(list.Name).To(HaveValue(Equal(cosTestName)))
				g.Expect(list.ResourceGroupID).To(HaveValue(Equal(cosTestResourceGroupID)), "the name is looked up in the cluster's resource group")
				g.Expect(list.ResourceID).To(HaveValue(Equal(COSServiceID)), "the name is looked up among COS instances")
				g.Expect(list.Limit).To(HaveValue(Equal(cosListPageLimit)))
				if i > 0 && !tc.endless {
					g.Expect(list.Start).To(HaveValue(Equal("page-2")), "the next page starts where the previous one ended")
				}
			}
			if tc.wantInvalidated {
				g.Expect(builder.invalidated).To(ConsistOf(credentials.ControllerKey()))
			} else {
				g.Expect(builder.invalidated).To(BeEmpty())
			}

			if tc.wantReason == "" {
				g.Expect(ok).To(BeTrue())
				g.Expect(outcome).To(Equal(Outcome{}))
				g.Expect(crn).To(Equal(tc.wantCRN))
				g.Expect(scope.ControlPlane.Status.COSInstance).To(Equal(tc.wantStatus))
				g.Expect(conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition)).
					To(BeNil(), "a resolved reference writes no condition; the create step does")
				return
			}
			g.Expect(ok).To(BeFalse())
			g.Expect(crn).To(BeEmpty())
			g.Expect(outcome.Kind).To(Equal(tc.wantKind))
			if tc.wantInterval != "" {
				g.Expect(outcome.Interval).To(Equal(tc.wantInterval))
			}
			condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition)
			g.Expect(condition).NotTo(BeNil())
			g.Expect(condition.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(condition.Reason).To(Equal(tc.wantReason))
			for _, want := range tc.wantMessage {
				g.Expect(condition.Message).To(ContainSubstring(want))
			}
			// A value IBM left out is named "(none)" (cosLabel), so no message reads "instance  named".
			g.Expect(condition.Message).NotTo(ContainSubstring("  "), "an empty value left a gap in the message")
			available := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition)
			g.Expect(available).NotTo(BeNil())
			g.Expect(available.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason))
			if cosReferenceUnresolved(tc.wantReason) {
				g.Expect(scope.ControlPlane.Status.COSInstance).To(BeZero(), "a reference that does not resolve leaves no instance in status")
			} else {
				g.Expect(scope.ControlPlane.Status.COSInstance).To(Equal(previous), "a call CAPIBM could not make keeps the last instance")
			}
		})
	}
}

// TestControlPlaneResolveCOSInstanceWithoutImageRegistry proves that a control plane without spec.imageRegistry
// resolves nothing and builds no Resource Controller client, whatever its distribution: whether a cluster needs a
// registry instance is IBM's to decide, and the create request then simply carries none.
func TestControlPlaneResolveCOSInstanceWithoutImageRegistry(t *testing.T) {
	for _, distribution := range []controlplanev1.Distribution{controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift} {
		t.Run(string(distribution), func(t *testing.T) {
			g := NewWithT(t)
			scope := newCOSTestScope(t, &cpScopeBuilder{}, controlplanev1.COSInstanceIdentifier{})
			scope.ControlPlane.Spec.Distribution = distribution
			scope.ControlPlane.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}

			crn, outcome, ok := scope.resolveCOSInstance(context.Background(), cosTestClients())

			g.Expect(ok).To(BeTrue())
			g.Expect(crn).To(BeEmpty())
			g.Expect(outcome).To(Equal(Outcome{}))
			g.Expect(scope.ControlPlane.Status.COSInstance).To(BeZero())
			g.Expect(scope.ControlPlane.Status.Conditions).To(BeEmpty())
		})
	}
}

// TestControlPlaneResolveCOSInstanceKubernetes proves that a Kubernetes (IKS) control plane with spec.imageRegistry
// resolves its reference like an OpenShift one: CAPIBM does not decide which distribution accepts registry storage, so
// it resolves the instance and the create request carries its CRN, and IBM's answer decides.
func TestControlPlaneResolveCOSInstanceKubernetes(t *testing.T) {
	g := NewWithT(t)
	found := cosTestInstance(cosTestGUID, cosTestName)
	rc := &fakeResourceController{t: t, get: map[string]cosAnswer{cosTestGUID: {instance: &found, status: http.StatusOK}}}
	scope := newCOSTestScope(t, &cpScopeBuilder{resourceController: rc}, controlplanev1.COSInstanceIdentifier{ID: cosTestGUID})
	scope.ControlPlane.Spec.Distribution = controlplanev1.DistributionKubernetes
	scope.ControlPlane.Spec.Version = "1.36"

	crn, outcome, ok := scope.resolveCOSInstance(context.Background(), cosTestClients())

	g.Expect(ok).To(BeTrue())
	g.Expect(crn).To(Equal(cosTestCRN(cosTestGUID)))
	g.Expect(outcome).To(Equal(Outcome{}))
	g.Expect(rc.gets).To(Equal([]string{cosTestGUID}))
	g.Expect(scope.ControlPlane.Status.COSInstance).To(Equal(controlplanev1.ResolvedCOSInstance{
		CRN: cosTestCRN(cosTestGUID), ID: cosTestGUID, Name: cosTestName}))
}

// TestControlPlaneResolveCOSInstanceMessagesAreStable proves that a failure that repeats writes the same condition: the
// message carries no IBM free text, so IBM's description of the failure (which may carry a request ID) never reaches it.
func TestControlPlaneResolveCOSInstanceMessagesAreStable(t *testing.T) {
	g := NewWithT(t)
	descriptions := []string{"Forbidden (trace 1a)", "Forbidden (trace 2b)"}
	messages := make([]string, 0, len(descriptions))
	for _, description := range descriptions {
		rc := &fakeResourceController{t: t, get: map[string]cosAnswer{cosTestGUID: {status: http.StatusForbidden, err: errors.New(description)}}}
		scope := newCOSTestScope(t, &cpScopeBuilder{resourceController: rc}, controlplanev1.COSInstanceIdentifier{ID: cosTestGUID})
		_, _, ok := scope.resolveCOSInstance(context.Background(), cosTestClients())
		g.Expect(ok).To(BeFalse())
		condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Message).NotTo(ContainSubstring("trace"))
		messages = append(messages, condition.Message)
	}
	g.Expect(messages[0]).To(Equal(messages[1]))
}

// cosWireNextStart is the start token of the second listing page that cosWireController hands out.
const cosWireNextStart = "wire-page-2"

// cosWireRequest is what one request to cosWireController carried.
type cosWireRequest struct {
	method        string
	path          string
	query         url.Values
	authorization string
}

// cosWireController is an httptest Resource Controller for TestControlPlaneResolveCOSInstanceOnTheWire. It records every
// request and answers the two reads of the resolver: GET /v2/resource_instances/<cosTestGUID> with the test instance,
// and GET /v2/resource_instances in two pages, the first without a match and with a next_url as IBM writes it (the path
// with limit and start), the second with the test instance. Anything else is a 404, which no case expects.
type cosWireController struct {
	mu       sync.Mutex
	requests []cosWireRequest
}

// ServeHTTP implements http.Handler.
func (c *cosWireController) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.requests = append(c.requests, cosWireRequest{method: r.Method, path: r.URL.Path, query: r.URL.Query(),
		authorization: r.Header.Get("Authorization")})
	c.mu.Unlock()
	// The fields of the instances the lanes' COS instances were answered with (live-test/night-nlr/cos.json).
	instance := map[string]any{"id": cosTestCRN(cosTestGUID), "guid": cosTestGUID, "crn": cosTestCRN(cosTestGUID),
		"name": cosTestName, "state": "active", "type": "service_instance", "resource_id": COSServiceID,
		"resource_group_id": cosTestResourceGroupID}
	var body any
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v2/resource_instances/"+cosTestGUID:
		body = instance
	case r.Method == http.MethodGet && r.URL.Path == "/v2/resource_instances" && r.URL.Query().Get("start") == "":
		body = map[string]any{"rows_count": 0, "next_url": "/v2/resource_instances?limit=100&start=" + cosWireNextStart,
			"resources": []any{}}
	case r.Method == http.MethodGet && r.URL.Path == "/v2/resource_instances":
		body = map[string]any{"rows_count": 1, "next_url": nil, "resources": []any{instance}}
	default:
		http.NotFound(w, r)
		return
	}
	data, err := json.Marshal(body)
	if err != nil {
		// A 500 fails the case that expected this answer: the resolver retries it and resolves nothing.
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

// Requests returns the requests received so far, in order.
func (c *cosWireController) Requests() []cosWireRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]cosWireRequest(nil), c.requests...)
}

// TestControlPlaneResolveCOSInstanceOnTheWire sends the resolver's reads through the real SDK client of the managed path
// (resourcecontroller.NewServiceWithAuthenticatorAndTimeout) to an httptest Resource Controller, and checks what reaches
// the wire: the path of each read, every query parameter of both pages of a name lookup (exactly name,
// resource_group_id, resource_id and limit, plus start on the next page: no type, no state, no plan), and the
// Authorization header of every request. The table above checks the options a fake receives; this test checks the
// request IBM receives, which is what a live check compares with: a fake that sees only a call's arguments cannot
// notice a header missing from the request, and tests built that way once passed a CA rotation request that IBM
// refused for lack of X-Auth-Resource-Group.
func TestControlPlaneResolveCOSInstanceOnTheWire(t *testing.T) {
	const token = "wire-token"
	bearer := "Bearer " + token
	read := cosWireRequest{method: http.MethodGet, path: "/v2/resource_instances/" + cosTestGUID, query: url.Values{}, authorization: bearer}
	firstPage := url.Values{"name": {cosTestName}, "resource_group_id": {cosTestResourceGroupID}, "resource_id": {COSServiceID},
		"limit": {"100"}}
	nextPage := url.Values{"start": {cosWireNextStart}}
	for key, values := range firstPage {
		nextPage[key] = values
	}

	testCases := []struct {
		name      string
		reference controlplanev1.COSInstanceIdentifier
		want      []cosWireRequest
	}{
		{name: "crn reads the instance by the GUID of the CRN", reference: controlplanev1.COSInstanceIdentifier{CRN: cosTestCRN(cosTestGUID)},
			want: []cosWireRequest{read}},
		{name: "id reads the instance by its GUID", reference: controlplanev1.COSInstanceIdentifier{ID: cosTestGUID},
			want: []cosWireRequest{read}},
		{name: "name lists the cluster's resource group page by page", reference: controlplanev1.COSInstanceIdentifier{Name: cosTestName},
			want: []cosWireRequest{
				{method: http.MethodGet, path: "/v2/resource_instances", query: firstPage, authorization: bearer},
				{method: http.MethodGet, path: "/v2/resource_instances", query: nextPage, authorization: bearer},
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			controller := &cosWireController{}
			server := httptest.NewServer(controller)
			t.Cleanup(server.Close)
			rc, err := resourcecontroller.NewServiceWithAuthenticatorAndTimeout(server.URL, &core.BearerTokenAuthenticator{BearerToken: token}, time.Minute)
			g.Expect(err).NotTo(HaveOccurred())
			scope := newCOSTestScope(t, &cpScopeBuilder{resourceController: rc}, tc.reference)

			crn, outcome, ok := scope.resolveCOSInstance(context.Background(), cosTestClients())

			g.Expect(ok).To(BeTrue(), "condition: %v", scope.ControlPlane.Status.Conditions)
			g.Expect(outcome).To(Equal(Outcome{}))
			g.Expect(crn).To(Equal(cosTestCRN(cosTestGUID)))
			g.Expect(scope.ControlPlane.Status.COSInstance).To(Equal(controlplanev1.ResolvedCOSInstance{
				CRN: cosTestCRN(cosTestGUID), ID: cosTestGUID, Name: cosTestName}))
			g.Expect(controller.Requests()).To(Equal(tc.want))
		})
	}
}

func TestCOSInstanceGUIDFromCRN(t *testing.T) {
	testCases := []struct {
		name    string
		crn     string
		want    string
		wantErr bool
	}{
		{name: "an instance CRN", crn: cosTestCRN(cosTestGUID), want: cosTestGUID},
		{name: "a staging instance CRN", crn: strings.Replace(cosTestCRN(cosTestGUID), "bluemix", "staging", 1), want: cosTestGUID},
		{name: "a bucket CRN", crn: strings.TrimSuffix(cosTestCRN(cosTestGUID), "::") + ":bucket:registry", wantErr: true},
		{name: "a CRN of another service", crn: strings.Replace(cosTestCRN(cosTestGUID), "cloud-object-storage", "kms", 1), wantErr: true},
		{name: "no instance", crn: "crn:v1:bluemix:public:cloud-object-storage:global:a/" + cosTestAccount + ":::", wantErr: true},
		{name: "too few segments", crn: "crn:v1:bluemix:public:cloud-object-storage:global:a/" + cosTestAccount + ":" + cosTestGUID, wantErr: true},
		{name: "not a CRN", crn: "urn:v1:bluemix:public:cloud-object-storage:global:a/" + cosTestAccount + ":" + cosTestGUID + "::", wantErr: true},
		{name: "empty", crn: "", wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := cosInstanceGUIDFromCRN(tc.crn)
			if tc.wantErr {
				g.Expect(err).To(MatchError(ContainSubstring("is not the CRN of a Cloud Object Storage instance")))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestCOSServiceOf(t *testing.T) {
	g := NewWithT(t)
	kms := cosTestInstance(cosTestGUID, cosTestName)
	kms.CRN = core.StringPtr(strings.Replace(cosTestCRN(cosTestGUID), "cloud-object-storage", "kms", 1))
	g.Expect(cosServiceOf(&kms)).To(Equal("service kms"))
	kms.CRN = nil
	kms.ResourceID = core.StringPtr(cosTestKMSServiceID)
	g.Expect(cosServiceOf(&kms)).To(Equal("the service with resource ID " + cosTestKMSServiceID))
	kms.ResourceID = nil
	g.Expect(cosServiceOf(&kms)).To(Equal("the service with resource ID (none)"))
}

// TestCOSInstanceAssumptions keeps the Cloud Object Storage assumptions of assumptions.go equal to the values of the
// SDK and of the resourcecontroller package they name, and pins the states CAPIBM waits for and the role it names: a
// change of any of them is a change of the assumption, not a side effect.
func TestCOSInstanceAssumptions(t *testing.T) {
	g := NewWithT(t)
	g.Expect(COSServiceID).To(Equal(resourcecontroller.CosResourceID))
	g.Expect(cosInstanceActiveState).To(Equal(resourcecontrollerv2.ResourceInstanceStateActiveConst))
	g.Expect(COSInstanceTransitionalStates()).To(ConsistOf(resourcecontrollerv2.ResourceInstanceStateProvisioningConst,
		resourcecontrollerv2.ResourceInstanceStatePreProvisioningConst))
	g.Expect(COSInstanceTransitionalStates()).NotTo(ContainElement(cosInstanceActiveState))
	// The states of a deleted instance (observed on IBM Cloud 2026-11-29) are the SDK's and are never waited for.
	g.Expect(cosInstancePendingReclamationState).To(Equal(resourcecontrollerv2.ResourceInstanceStatePendingReclamationConst))
	g.Expect(cosInstanceRemovedState).To(Equal(resourcecontrollerv2.ResourceInstanceStateRemovedConst))
	g.Expect(COSInstanceTransitionalStates()).NotTo(ContainElement(cosInstancePendingReclamationState))
	g.Expect(COSInstanceTransitionalStates()).NotTo(ContainElement(cosInstanceRemovedState))
	// The role IBM documents for the registry (IBM's IAM roles page) is the one the 403 messages name, next to the
	// Viewer role the lookup itself needs, so a change of the assumption reaches every message.
	g.Expect(registryCOSRole).To(Equal("the Administrator platform role"))
	g.Expect(cosInstanceRole).To(HavePrefix("the Viewer platform role (or higher) on the Cloud Object Storage instance"))
	g.Expect(cosInstanceRole).To(ContainSubstring(registryCOSRole + " that IBM documents for its registry"))
}
