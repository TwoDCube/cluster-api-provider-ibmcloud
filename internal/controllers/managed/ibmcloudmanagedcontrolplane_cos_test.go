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
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"
	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	rcmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/resourcecontroller/mock"

	. "github.com/onsi/gomega"
)

// The tests of this file cover the registry instance of a create through the control plane controller: the
// reference of spec.imageRegistry.cos resolves through the Resource Controller before the create request is
// built, status.cosInstance is on record before the POST, and the request carries the resolved CRN; a reference that
// does not resolve sends no create and asks IBM nothing else. The resolver's own table is in the scope package
// (controlplane_cos_test.go).

const (
	// cpTestCOSGUID is the GUID of cpTestCOSCRN.
	cpTestCOSGUID = "00000000-0000-0000-0000-000000000c05"
	// cpTestCOSName is the name of the instance cpTestCOSCRN.
	cpTestCOSName = "dev-registry"
)

// withRegistry makes the test control plane a ROKS 4.21 one whose registry instance is referenced by reference.
//
// Parameters:
//   - objs are the test objects.
//   - reference is spec.imageRegistry.cos.reference.
func withRegistry(objs *cpObjects, reference controlplanev1.COSInstanceIdentifier) {
	objs.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
	objs.cp.Spec.Version = "4.21"
	objs.cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{
		COS: controlplanev1.COSInstanceSource{Type: controlplanev1.SourceTypeReference, Reference: reference}}
}

// cpTestCOSInstance returns the registry instance cpTestCOSCRN of the test resource group as the Resource Controller
// answers it, in state.
func cpTestCOSInstance(state string) *resourcecontrollerv2.ResourceInstance {
	return &resourcecontrollerv2.ResourceInstance{
		ID: core.StringPtr(cpTestCOSCRN), CRN: core.StringPtr(cpTestCOSCRN), GUID: core.StringPtr(cpTestCOSGUID),
		Name: core.StringPtr(cpTestCOSName), State: core.StringPtr(state), ResourceID: core.StringPtr(managedscope.COSServiceID),
		ResourceGroupID: core.StringPtr(testResourceGroupID),
	}
}

// withResourceController gives the fixture's stub ClientBuilder a gomock Resource Controller client and returns it.
func (f *cpFixture) withResourceController() *rcmock.MockResourceController {
	rc := rcmock.NewMockResourceController(gomock.NewController(f.t))
	f.builder.resourceController = rc
	return rc
}

// cpListingResourceController returns a gomock Resource Controller client that lists the registry instance cpTestCOSName
// of the test resource group by name, as often as it is asked, counting each listing in listings; it fails the test
// when it is asked for another name or resource group. It is safe for the concurrent use of a manager.
//
// Parameters:
//   - t is the test.
//   - listings counts the listings.
func cpListingResourceController(t *testing.T, listings *atomic.Int64) *rcmock.MockResourceController {
	t.Helper()
	rc := rcmock.NewMockResourceController(gomock.NewController(t))
	rc.EXPECT().ListResourceInstances(gomock.Any()).DoAndReturn(
		func(options *resourcecontrollerv2.ListResourceInstancesOptions) (*resourcecontrollerv2.ResourceInstancesList, *core.DetailedResponse, error) {
			listings.Add(1)
			if ptr.Deref(options.Name, "") != cpTestCOSName || ptr.Deref(options.ResourceGroupID, "") != testResourceGroupID {
				t.Errorf("the registry instance was looked up as %q in resource group %q", ptr.Deref(options.Name, ""),
					ptr.Deref(options.ResourceGroupID, ""))
			}
			return &resourcecontrollerv2.ResourceInstancesList{Resources: []resourcecontrollerv2.ResourceInstance{*cpTestCOSInstance("active")}},
				&core.DetailedResponse{StatusCode: http.StatusOK}, nil
		}).AnyTimes()
	return rc
}

// cpTestCOSResolved is status.cosInstance of the resolved registry instance.
var cpTestCOSResolved = controlplanev1.ResolvedCOSInstance{CRN: cpTestCOSCRN, ID: cpTestCOSGUID, Name: cpTestCOSName}

func TestControlPlaneCreateResolvesTheRegistryInstance(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reference controlplanev1.COSInstanceIdentifier
		// expect scripts the Resource Controller.
		expect func(rc *rcmock.MockResourceController)
	}{
		{
			name:      "by name, in the IBM cluster's resource group",
			reference: controlplanev1.COSInstanceIdentifier{Name: cpTestCOSName},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().ListResourceInstances(gomock.Any()).DoAndReturn(
					func(options *resourcecontrollerv2.ListResourceInstancesOptions) (*resourcecontrollerv2.ResourceInstancesList, *core.DetailedResponse, error) {
						if ptr.Deref(options.Name, "") != cpTestCOSName || ptr.Deref(options.ResourceGroupID, "") != testResourceGroupID ||
							ptr.Deref(options.ResourceID, "") != managedscope.COSServiceID {
							t.Errorf("listed %q in %q of service %q", ptr.Deref(options.Name, ""), ptr.Deref(options.ResourceGroupID, ""),
								ptr.Deref(options.ResourceID, ""))
						}
						return &resourcecontrollerv2.ResourceInstancesList{Resources: []resourcecontrollerv2.ResourceInstance{*cpTestCOSInstance("active")}},
							&core.DetailedResponse{StatusCode: http.StatusOK}, nil
					})
			},
		},
		{
			name:      "by crn, read by its GUID",
			reference: controlplanev1.COSInstanceIdentifier{CRN: cpTestCOSCRN},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().GetResourceInstance(&resourcecontrollerv2.GetResourceInstanceOptions{ID: core.StringPtr(cpTestCOSGUID)}).
					Return(cpTestCOSInstance("active"), &core.DetailedResponse{StatusCode: http.StatusOK}, nil)
			},
		},
		{
			name:      "by id",
			reference: controlplanev1.COSInstanceIdentifier{ID: cpTestCOSGUID},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().GetResourceInstance(&resourcecontrollerv2.GetResourceInstanceOptions{ID: core.StringPtr(cpTestCOSGUID)}).
					Return(cpTestCOSInstance("active"), &core.DetailedResponse{StatusCode: http.StatusOK}, nil)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newCPObjects()
			withInitialPool(objs)
			withRegistry(objs, tc.reference)
			f := newCPFixture(t, objs)
			tc.expect(f.withResourceController())
			var sent kubernetesservice.CreateClusterRequest
			gomock.InOrder(
				f.expectLookupByName(nil),
				f.kube.EXPECT().ListVersions(gomock.Any()).Return(cpOfferedVersions(), nil),
				f.expectCreate(&kubernetesservice.CreateClusterResult{ClusterID: cpIKSClusterID}, nil).Do(
					func(_ context.Context, req kubernetesservice.CreateClusterRequest) {
						sent = req
						if got := f.controlPlane().Status.COSInstance; got != cpTestCOSResolved {
							t.Errorf("status.cosInstance was %+v when CreateCluster was sent; it must be on record first", got)
						}
					}),
			)

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, time.Minute)
			g.Expect(sent.COSInstanceCRN).To(Equal(cpTestCOSCRN), "the request carries the resolved CRN, whatever the reference names")
			g.Expect(sent.KubeVersion).To(Equal("4.21_openshift"))
			cp := f.controlPlane()
			g.Expect(cp.Status.COSInstance).To(Equal(cpTestCOSResolved))
			g.Expect(cp.Status.ClusterID).To(Equal(cpIKSClusterID))
			expectHolderIsInfraCluster(g, f)
			for _, body := range f.patches() {
				g.Expect(emptyStatusStrings(t, body)).To(BeEmpty(), "no status patch writes an empty string: %s", body)
			}

			// Once the cluster exists the reference is never looked up again: IBM attached the instance at create (the
			// gomock client fails the test on a second call).
			observed := cpCluster("deploying")
			observed.Type = "openshift"
			observed.ControlPlaneKubeVersion, observed.TargetVersion = "4.21.35_1537_openshift", "4.21.35_1537_openshift"
			f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(observed, nil)
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane().Status.COSInstance).To(Equal(cpTestCOSResolved), "the record of what the create carried stays")
		})
	}
}

func TestControlPlaneCreateStopsOnAnUnresolvedRegistryInstance(t *testing.T) {
	const (
		notFound = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason
		wrong    = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason
		inactive = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason
		denied   = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason
		apiError = controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason
	)
	ok := &core.DetailedResponse{StatusCode: http.StatusOK}
	kms := cpTestCOSInstance("active")
	kms.ResourceID = core.StringPtr("eb8e5f5e-0000-4000-8000-00000000c0de")
	kms.CRN = core.StringPtr("crn:v1:bluemix:public:kms:us-south:a/a1b2c3d4e5f60718293a4b5c6d7e8f90:" + cpTestCOSGUID + "::")
	for _, tc := range []struct {
		name      string
		reference controlplanev1.COSInstanceIdentifier
		expect    func(rc *rcmock.MockResourceController)
		// wantRequeue is the requeue of the outcome; 0 when the reconcile returns an error (a retry with backoff).
		wantRequeue time.Duration
		wantReason  string
		wantMessage string
		// wantKept is true when status.cosInstance keeps the previous record (CAPIBM could not ask).
		wantKept bool
	}{
		{name: "a name no instance has",
			reference: controlplanev1.COSInstanceIdentifier{Name: cpTestCOSName},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().ListResourceInstances(gomock.Any()).Return(&resourcecontrollerv2.ResourceInstancesList{}, ok, nil)
			},
			wantRequeue: 15 * time.Minute, wantReason: notFound,
			wantMessage: "no active or provisioning Cloud Object Storage instance named dev-registry exists in resource group " + testResourceGroupID},
		{name: "a GUID of another service's instance",
			reference: controlplanev1.COSInstanceIdentifier{ID: cpTestCOSGUID},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().GetResourceInstance(gomock.Any()).Return(kms, ok, nil)
			},
			wantRequeue: 15 * time.Minute, wantReason: wrong, wantMessage: "is an instance of service kms, not of Cloud Object Storage"},
		{name: "an instance that is still provisioning",
			reference: controlplanev1.COSInstanceIdentifier{CRN: cpTestCOSCRN},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().GetResourceInstance(gomock.Any()).Return(cpTestCOSInstance("provisioning"), ok, nil)
			},
			wantRequeue: time.Minute, wantReason: inactive, wantMessage: "is provisioning; CAPIBM creates the cluster once it is active"},
		{name: "a 403",
			reference: controlplanev1.COSInstanceIdentifier{ID: cpTestCOSGUID},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().GetResourceInstance(gomock.Any()).Return(nil, &core.DetailedResponse{StatusCode: http.StatusForbidden}, errors.New("Forbidden"))
			},
			wantRequeue: 15 * time.Minute, wantReason: denied, wantKept: true,
			wantMessage: "need the Viewer platform role (or higher) on the Cloud Object Storage instance"},
		{name: "a 503 is retried with backoff",
			reference: controlplanev1.COSInstanceIdentifier{Name: cpTestCOSName},
			expect: func(rc *rcmock.MockResourceController) {
				rc.EXPECT().ListResourceInstances(gomock.Any()).Return(nil, &core.DetailedResponse{StatusCode: http.StatusServiceUnavailable},
					errors.New("Service Unavailable"))
			},
			wantReason: apiError, wantKept: true, wantMessage: "IBM Cloud answered HTTP 503 while listing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newCPObjects()
			withInitialPool(objs)
			withRegistry(objs, tc.reference)
			// An earlier resolution is on record, to see whether this one clears or keeps it.
			earlier := controlplanev1.ResolvedCOSInstance{CRN: "crn:v1:bluemix:public:cloud-object-storage:global:a/" +
				"a1b2c3d4e5f60718293a4b5c6d7e8f90:00000000-0000-0000-0000-0000000000aa::", ID: "00000000-0000-0000-0000-0000000000aa"}
			objs.cp.Status.COSInstance = earlier
			f := newCPFixture(t, objs)
			tc.expect(f.withResourceController())
			// The binding lookup runs; ListVersions and CreateCluster must not (the gomock client fails the test).
			f.expectLookupByName(nil)

			result, err := f.reconcile()

			if tc.wantRequeue == 0 {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				expectRequeue(g, result, tc.wantRequeue)
			}
			cp := f.controlPlane()
			condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition,
				metav1.ConditionFalse, tc.wantReason)
			g.Expect(condition.Message).To(ContainSubstring(tc.wantMessage))
			expectNoIdentityDetails(g, condition.Message)
			g.Expect(cp.Status.CreateIntent).To(BeZero(), "no create was attempted, so none is on record")
			if tc.wantKept {
				g.Expect(cp.Status.COSInstance).To(Equal(earlier))
			} else {
				g.Expect(cp.Status.COSInstance).To(BeZero())
			}
			expectHolderIsInfraCluster(g, f)
		})
	}
}

// TestControlPlaneCreateRefusedForTheRegistryInstance checks the message of IBM's E7278 for an instance CAPIBM resolved
// and sent: it names the instance from status.cosInstance, since IBM refused an active Cloud Object Storage instance.
func TestControlPlaneCreateRefusedForTheRegistryInstance(t *testing.T) {
	g := NewWithT(t)
	objs := newCPObjects()
	withInitialPool(objs)
	withRegistry(objs, controlplanev1.COSInstanceIdentifier{ID: cpTestCOSGUID})
	f := newCPFixture(t, objs)
	f.withResourceController().EXPECT().GetResourceInstance(gomock.Any()).
		Return(cpTestCOSInstance("active"), &core.DetailedResponse{StatusCode: http.StatusOK}, nil)
	gomock.InOrder(
		f.expectLookupByName(nil),
		f.kube.EXPECT().ListVersions(gomock.Any()).Return(cpOfferedVersions(), nil),
		f.expectCreate(nil, ibmError(kubernetesservice.OpCreateCluster, http.StatusBadRequest, "E7278")),
	)

	_, err := f.reconcile()

	g.Expect(err).NotTo(HaveOccurred())
	cp := f.controlPlane()
	condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason)
	g.Expect(condition.Message).To(Equal("IBM Cloud refused to create cluster dev because IBM requires a standard Cloud Object " +
		"Storage instance for the cluster's registry, as it does for an OpenShift cluster on VPC (IBM code E7278); CAPIBM sent " +
		"the instance " + cpTestCOSCRN + " (status.cosInstance, resolved from spec.imageRegistry.cos): check that it is a " +
		"standard-plan instance that IBM can use, or reference another one in a new control plane (imageRegistry is immutable)"))
	g.Expect(cp.Status.COSInstance).To(Equal(cpTestCOSResolved))
}

// TestControlPlaneCreateRefusedWithoutARegistryInstance drives an OpenShift control plane without spec.imageRegistry
// through the create. CAPIBM does not tie registry storage to a distribution, so it asks the Resource Controller
// nothing, sends the create without a Cloud Object Storage CRN and leaves the requirement to IBM. IBM's E7278 then gets
// a message that asks for a new Cluster, because spec.imageRegistry cannot be added to this control plane (the CRD's
// presence rule), and status.cosInstance stays empty.
func TestControlPlaneCreateRefusedWithoutARegistryInstance(t *testing.T) {
	g := NewWithT(t)
	objs := newCPObjects()
	withInitialPool(objs)
	objs.cp.Spec.Distribution, objs.cp.Spec.Version = controlplanev1.DistributionOpenShift, "4.21"
	f := newCPFixture(t, objs)
	f.withResourceController() // no expectation: gomock fails the test on any Resource Controller call
	var sent kubernetesservice.CreateClusterRequest
	gomock.InOrder(
		f.expectLookupByName(nil),
		f.kube.EXPECT().ListVersions(gomock.Any()).Return(cpOfferedVersions(), nil),
		f.expectCreate(nil, ibmError(kubernetesservice.OpCreateCluster, http.StatusBadRequest, "E7278")).Do(
			func(_ context.Context, req kubernetesservice.CreateClusterRequest) { sent = req }),
	)

	_, err := f.reconcile()

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sent.KubeVersion).To(Equal("4.21_openshift"))
	g.Expect(sent.COSInstanceCRN).To(BeEmpty(), "no spec.imageRegistry, no instance in the request")
	cp := f.controlPlane()
	condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason)
	g.Expect(condition.Message).To(Equal("IBM Cloud refused to create cluster dev because IBM requires a standard Cloud Object " +
		"Storage instance for the cluster's registry, as it does for an OpenShift cluster on VPC (IBM code E7278); " +
		"spec.imageRegistry cannot be added after creation, so delete this Cluster and create it again with " +
		"spec.imageRegistry.cos set on its control plane (IBM created nothing for the refused request)"))
	g.Expect(condition.Message).NotTo(ContainSubstring("; set spec.imageRegistry"), "the API refuses adding the field")
	g.Expect(cp.Status.COSInstance).To(BeZero())
	g.Expect(cp.Status.CreateIntent).To(BeZero(), "IBM's 400 proves that the refused create created nothing")
}
