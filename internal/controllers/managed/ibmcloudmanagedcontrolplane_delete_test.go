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
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// The delete tests run the control plane's delete flow through Reconcile with the fake-client fixture of
// ibmcloudmanagedcontrolplane_controller_test.go: gomock fails a test on every IBM call it does not expect, so "zero
// IBM calls" and "DeleteCluster never called" are checked by the absence of an expectation. An envtest test at the
// end runs one deletion against the real API server.

// newDeletingCPObjects returns the objects of a deleting control plane bound to cpIKSClusterID.
func newDeletingCPObjects() *cpObjects {
	objs := newCPObjects()
	objs.cp.Status.ClusterID = cpIKSClusterID
	objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-time.Minute)))
	return objs
}

// expectGetByID expects one GetCluster by cpIKSClusterID; c nil answers 404.
func (f *cpFixture) expectGetByID(c *kubernetesservice.Cluster) *gomock.Call {
	call := f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID)
	if c == nil {
		return call.Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, ""))
	}
	return call.Return(c, nil)
}

// expectListed expects one ListClusters, the account-wide listing that the delete flow sends after IBM answered the
// lookup by ID with 404 (binding row 4), and answers it with listed. No argument lists no cluster, which lets the
// deletion go on as if the listing had not been sent.
func (f *cpFixture) expectListed(listed ...kubernetesservice.ListedCluster) *gomock.Call {
	return f.kube.EXPECT().ListClusters(gomock.Any()).Return(listed, nil)
}

// expectDelete expects one DeleteCluster of cpIKSClusterID in the test resource group that keeps the persistent storage
// and names no registry bucket, as every DELETE of an IKS control plane without spec.deletion must (newCPObjects sets
// none); see expectDeleteWith.
func (f *cpFixture) expectDelete(err error) *gomock.Call {
	return f.expectDeleteWith(kubernetesservice.RetainPersistentStorage, err)
}

// expectDeleteWith expects one DeleteCluster of the IKS control plane's cluster with the persistent storage choice
// storage and no registry bucket choice, because the fixture's control plane names no registry bucket (neither
// spec.imageRegistry nor spec.deletion.registryBucket); see expectDeleteOptions.
func (f *cpFixture) expectDeleteWith(storage kubernetesservice.PersistentStorage, err error) *gomock.Call {
	return f.expectDeleteOptions(kubernetesservice.DeleteClusterOptions{PersistentStorage: storage}, err)
}

// expectDeleteOptions expects one DeleteCluster of cpIKSClusterID in the test resource group with exactly the deletion
// choices options; before it answers err, it checks that status.deletionRequestTime is already on record and that
// status.deletionRequest records the choices of this very DELETE (both are persisted before the DELETE).
func (f *cpFixture) expectDeleteOptions(options kubernetesservice.DeleteClusterOptions, err error) *gomock.Call {
	return f.kube.EXPECT().DeleteCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID, options).DoAndReturn(
		func(context.Context, string, string, kubernetesservice.DeleteClusterOptions) error {
			cp := f.controlPlane()
			if cp == nil || cp.Status.DeletionRequestTime.IsZero() {
				f.t.Errorf("DeleteCluster was called before status.deletionRequestTime was persisted")
				return err
			}
			recorded := cp.Status.DeletionRequest
			if string(recorded.PersistentStorage) != string(options.PersistentStorage) ||
				(recorded.RegistryBucket == controlplanev1.RegistryBucketDelete) != (options.RegistryBucket == kubernetesservice.DeleteRegistryBucket) {
				f.t.Errorf("DeleteCluster was called with %+v while status.deletionRequest records %+v", options, recorded)
			}
			return err
		})
}

// expectDeleting checks the persisted control plane: still there (the finalizer kept), Deleting True with reason, and
// Available False with Deleting.
func expectDeleting(g Gomega, f *cpFixture, reason string) *controlplanev1.IBMCloudManagedControlPlane {
	cp := f.controlPlane()
	g.ExpectWithOffset(1, cp).NotTo(BeNil(), "the finalizer is kept")
	g.ExpectWithOffset(1, cp.Finalizers).To(ContainElement(controlplanev1.IBMCloudManagedControlPlaneFinalizer))
	expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue, reason)
	expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneAvailableDeletingReason)
	return cp
}

func TestControlPlaneDeleteKnownCluster(t *testing.T) {
	t.Run("the holder on delete is the IBMCloudManagedCluster", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectHolderIsInfraCluster(g, f)
	})

	t.Run("a deleting Cluster calls DeleteCluster once, then waits for 404", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cluster.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-2 * time.Minute)))
		objs.cluster.Finalizers = []string{clusterv1.ClusterFinalizer}
		f := newCPFixture(t, objs)
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(nil).Times(1))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Status.DeletionRequestTime.Time).To(BeTemporally("==", cpTestStart))
		expectHolderIsInfraCluster(g, f)

		// IBM deletes: no second DELETE.
		f.clock.SetTime(cpTestStart.Add(2 * time.Minute))
		f.expectGetByID(cpCluster("deleting"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)

		// 404 about five minutes after the DELETE, as observed on IBM Cloud: the leftovers are named once and the finalizer
		// goes.
		f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
		f.expectGetByID(nil)
		f.expectListed()
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		events := f.events()
		g.Expect(events).To(HaveLen(1))
		g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted. CAPIBM deletes nothing in VPC r006-test-vpc"))
	})

	// spec.deletion.persistentStorage decides what IBM's DELETE asks for, and the LeftoverResources event names what the
	// DELETE asked for, never the other choice.
	storageCases := []struct {
		name        string
		policy      controlplanev1.PersistentStoragePolicy
		wantStorage kubernetesservice.PersistentStorage
		wantEvent   string
		wantNot     string
	}{
		{name: "an omitted persistentStorage asks IBM to keep the storage", wantStorage: kubernetesservice.RetainPersistentStorage,
			wantEvent: "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage (spec.deletion.persistentStorage " +
				"Retain, also when omitted; deleteResources=false)", wantNot: "asked IBM to delete"},
		{name: "persistentStorage Retain asks IBM to keep the storage", policy: controlplanev1.PersistentStorageRetain,
			wantStorage: kubernetesservice.RetainPersistentStorage,
			wantEvent: "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage (spec.deletion.persistentStorage " +
				"Retain, also when omitted; deleteResources=false)", wantNot: "asked IBM to delete"},
		{name: "persistentStorage Delete asks IBM to delete the storage", policy: controlplanev1.PersistentStorageDelete,
			wantStorage: kubernetesservice.DeletePersistentStorage,
			wantEvent: "CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage (spec.deletion.persistentStorage " +
				"Delete, deleteResources=true). Such a DELETE was observed to remove only", wantNot: "asked IBM to keep"},
	}
	for _, tc := range storageCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingCPObjects()
			objs.cp.Spec.Deletion.PersistentStorage = tc.policy
			f := newCPFixture(t, objs)
			gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteWith(tc.wantStorage, nil).Times(1))

			_, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
			f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
			g.Expect(events[0]).To(ContainSubstring(tc.wantEvent))
			g.Expect(events[0]).NotTo(ContainSubstring(tc.wantNot))
		})
	}

	// status.deletionRequestTime is recorded before every DELETE and kept when IBM refuses it or the call fails, so it
	// proves only that CAPIBM sent a DELETE. When IBM refused that DELETE and the cluster then disappears, someone else
	// deleted it: the event names what CAPIBM's DELETE asked for, says that whoever deleted the cluster decided if that
	// DELETE failed, and claims no outcome for either choice.
	refusedCases := []struct {
		name        string
		policy      controlplanev1.PersistentStoragePolicy
		wantStorage kubernetesservice.PersistentStorage
		answer      error
		wantErr     bool
		wantEvent   string
	}{
		{name: "Delete refused with 403", policy: controlplanev1.PersistentStorageDelete,
			wantStorage: kubernetesservice.DeletePersistentStorage,
			answer:      ibmError(kubernetesservice.OpDeleteCluster, http.StatusForbidden, ""),
			wantEvent:   "CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage"},
		{name: "Retain refused with 403", policy: controlplanev1.PersistentStorageRetain,
			wantStorage: kubernetesservice.RetainPersistentStorage,
			answer:      ibmError(kubernetesservice.OpDeleteCluster, http.StatusForbidden, ""),
			wantEvent:   "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage"},
		{name: "Delete answered 409 while a deletion elsewhere runs", policy: controlplanev1.PersistentStorageDelete,
			wantStorage: kubernetesservice.DeletePersistentStorage,
			answer:      ibmError(kubernetesservice.OpDeleteCluster, http.StatusConflict, ""),
			wantEvent:   "CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage"},
		{name: "omitted, the DELETE failing with 500", wantStorage: kubernetesservice.RetainPersistentStorage,
			answer:    ibmError(kubernetesservice.OpDeleteCluster, http.StatusInternalServerError, ""),
			wantErr:   true,
			wantEvent: "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage"},
	}
	for _, tc := range refusedCases {
		t.Run("a failed DELETE: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingCPObjects()
			objs.cp.Spec.Deletion.PersistentStorage = tc.policy
			f := newCPFixture(t, objs)
			gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteWith(tc.wantStorage, tc.answer).Times(1))

			_, err := f.reconcile()

			if tc.wantErr {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
			}
			g.Expect(f.controlPlane().Status.DeletionRequestTime.IsZero()).To(BeFalse(), "the request time stays after a failed DELETE")

			// The cluster is deleted elsewhere, for example in the IBM Cloud console, before CAPIBM sends the DELETE again.
			f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
			g.Expect(events[0]).To(ContainSubstring(tc.wantEvent))
			g.Expect(events[0]).To(HaveSuffix(". If that DELETE failed, or the cluster was deleted elsewhere, whoever deleted " +
				"it decided what happened to the storage of its persistent volumes, such as VPC Block volumes, VPC File shares " +
				"and VPC Block snapshots"))
			for _, claim := range []string{"Deleted by IBM", "Kept by design", "deleted by IBM", "kept by design"} {
				g.Expect(events[0]).NotTo(ContainSubstring(claim), "a failed DELETE proves no outcome")
			}
		})
	}

	t.Run("a reissued DELETE carries persistentStorage as it is when it is sent", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteWith(kubernetesservice.RetainPersistentStorage, nil))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())

		// The user asks for Delete while IBM still reports the cluster normal; CAPIBM reads the field again when it sends
		// the DELETE again after DeleteReissueAfter.
		cp := f.controlPlane()
		cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
		g.Expect(f.client.Update(context.Background(), cp)).To(Succeed())
		f.clock.SetTime(cpTestStart.Add(11 * time.Minute))
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteWith(kubernetesservice.DeletePersistentStorage, nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
	})

	t.Run("reissue only after the delay, and 409 is never terminal", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		deletes := 0
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(nil).Do(func(context.Context, string, string, kubernetesservice.DeleteClusterOptions) { deletes++ }))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)

		// Five minutes later IBM still reports normal: no DELETE within DeleteReissueAfter.
		f.clock.SetTime(cpTestStart.Add(5 * time.Minute))
		f.expectGetByID(cpCluster("normal"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)

		// After the delay the DELETE is sent again; IBM answers 409, which is a wait, never terminal.
		f.clock.SetTime(cpTestStart.Add(11 * time.Minute))
		gomock.InOrder(f.expectGetByID(cpCluster("normal")),
			f.expectDelete(ibmError(kubernetesservice.OpDeleteCluster, http.StatusConflict, "")).Do(func(context.Context, string, string, kubernetesservice.DeleteClusterOptions) { deletes++ }))
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		g.Expect(cp.Status.DeletionRequestTime.Time).To(BeTemporally("==", cpTestStart.Add(11*time.Minute)))

		// The reason changed, but the delay is keyed on status.deletionRequestTime: no DELETE four minutes later.
		f.clock.SetTime(cpTestStart.Add(15 * time.Minute))
		f.expectGetByID(cpCluster("normal"))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(deletes).To(Equal(2))
	})

	deleteAnswers := []struct {
		name        string
		err         error
		wantReason  string
		wantErr     bool
		wantRequeue time.Duration
		wantMessage string
	}{
		{name: "a 400 is waiting for IBM", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusBadRequest, "E1234"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason, wantRequeue: time.Minute,
			wantMessage: "IBM answered the deletion of IBM cluster dev (ID iksclusterid00000001) with HTTP 400 (IBM code E1234), " +
				"most likely because it already deletes the cluster or runs another operation on it; CAPIBM checks again"},
		{name: "a 404 lets the next check decide", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusNotFound, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason, wantRequeue: time.Minute},
		{name: "a 403 is permission denied and rechecked", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusForbidden, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason, wantRequeue: 15 * time.Minute,
			wantMessage: "IBM Cloud refused deleting IBM cluster dev (ID iksclusterid00000001) with HTTP 403: " +
				"the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service " +
				"role of Kubernetes Service on resource group 0123456789abcdef0123456789abcdef; the IAM page of the managed " +
				"Kubernetes book lists every role"},
		// IBM's 404 A0022 (the resource group of the request, observed on IBM Cloud 2026-11-29) is a refusal with its own
		// status that names the resource group; never read as a cluster that is gone.
		{name: "a 404 A0022 is permission denied naming the resource group", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusNotFound, "A0022"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason, wantRequeue: 15 * time.Minute,
			wantMessage: "IBM Cloud refused deleting IBM cluster dev (ID iksclusterid00000001) with HTTP 404 (IBM code A0022): " +
				"IBM does not find resource group 0123456789abcdef0123456789abcdef, or the credentials of the CAPIBM controller " +
				"identity cannot see it; check spec.resourceGroup.id of the IBMCloudManagedCluster and that the credentials have " +
				"the Administrator platform role and the Manager service role of Kubernetes Service on that resource group; the " +
				"IAM page of the managed Kubernetes book lists every role"},
		{name: "a 500 is retried with backoff", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusInternalServerError, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason, wantErr: true},
		{name: "a 429 backs off", err: ibmError(kubernetesservice.OpDeleteCluster, http.StatusTooManyRequests, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason, wantRequeue: 31 * time.Second},
	}
	for _, tc := range deleteAnswers {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newCPFixture(t, newDeletingCPObjects())
			gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(tc.err).Times(1))

			result, err := f.reconcile()

			if tc.wantErr {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				expectRequeue(g, result, tc.wantRequeue)
			}
			cp := expectDeleting(g, f, tc.wantReason)
			g.Expect(cp.Status.DeletionRequestTime.IsZero()).To(BeFalse(), "the request time stays, so the reissue waits for the delay")
			if tc.wantMessage != "" {
				condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue, tc.wantReason)
				g.Expect(condition.Message).To(Equal(tc.wantMessage))
				expectNoIdentityDetails(g, condition.Message)
			}
		})
	}

	t.Run("delete_failed is never deleted again", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		f.expectGetByID(cpCluster("delete_failed"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeleteFailedReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingDeleteFailedReason)
		g.Expect(condition.Message).To(ContainSubstring("open an IBM support case"))
	})

	t.Run("no DELETE without the request time and choices on record", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		f.failStatusPatch = func(body string) bool { return strings.Contains(body, `"deletionRequestTime"`) }
		f.expectGetByID(cpCluster("normal")) // no DeleteCluster expectation: gomock fails the test if it is called

		_, err := f.reconcile()

		g.Expect(err).To(MatchError(ContainSubstring("recording the deletion request time")))
		g.Expect(f.controlPlane().Status.DeletionRequestTime.IsZero()).To(BeTrue())
		g.Expect(f.controlPlane().Status.DeletionRequest).To(BeZero(), "no record of a DELETE that was never sent")
	})

	t.Run("row 6 in delete mode deletes our own cluster whose create response was lost", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName, InFlightAttemptTime: metav1.NewTime(cpTestStart.Add(-time.Second))}
		f := newCPFixture(t, objs)
		gomock.InOrder(f.expectLookupByName(cpCluster("deploying")), f.expectDelete(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Status.ClusterID).To(Equal(cpIKSClusterID))
	})
}

// newDeletingROKSObjects returns the objects of a deleting ROKS 4.21 control plane bound to cpIKSClusterID, with its
// registry in the COS instance cpTestCOSCRN.
func newDeletingROKSObjects() *cpObjects {
	objs := newDeletingCPObjects()
	objs.cp.Spec.Distribution = controlplanev1.DistributionOpenShift
	objs.cp.Spec.Version = "4.21"
	objs.cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{
		COS: controlplanev1.COSInstanceSource{Type: controlplanev1.SourceTypeReference,
			Reference: controlplanev1.COSInstanceIdentifier{CRN: cpTestCOSCRN}},
	}
	return objs
}

// deletingROKSCluster returns the bound IBM cluster as the ROKS 4.21 cluster of newDeletingROKSObjects, so that the
// binding checks of the delete flow pass; state is IBM's cluster state.
func deletingROKSCluster(state string) *kubernetesservice.Cluster {
	c := cpCluster(state)
	c.Type = "openshift"
	c.ControlPlaneKubeVersion, c.TargetVersion = "4.21.35_1537_openshift", "4.21.35_1537_openshift"
	return c
}

// TestControlPlaneDeleteROKSRegistryBucket checks that the DELETE of a ROKS cluster carries spec.deletion.registryBucket
// (omitted = Retain, sent as no deleteOpenShiftRegistryCOSBucket) next to the persistent storage choice, each read on
// its own, that status.deletionRequest records both before the DELETE, that a reissued DELETE reads them again, and
// that the LeftoverResources event names the bucket and what the DELETE asked IBM to do with it, never what IBM did,
// also when spec.deletion changed after the DELETE.
func TestControlPlaneDeleteROKSRegistryBucket(t *testing.T) {
	const keepBucket = "It did not ask IBM to delete the registry bucket roks-iksclusterid00000001-* " +
		"(spec.deletion.registryBucket Retain, also when omitted, sends no deleteOpenShiftRegistryCOSBucket): a bucket IBM " +
		"keeps stays in the Cloud Object Storage instance with the registry's images until you delete it"
	const deleteBucket = "It asked IBM to delete the registry bucket roks-iksclusterid00000001-* in the Cloud Object " +
		"Storage instance, with the images in it, and the bucket's service key (spec.deletion.registryBucket Delete, " +
		"deleteOpenShiftRegistryCOSBucket=true)"
	const keepStorage = "asked IBM to keep the cluster's persistent storage"
	const deleteStorage = "asked IBM to delete the cluster's persistent storage"
	retainBoth := kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
		RegistryBucket: kubernetesservice.NoRegistryBucket}
	deleteBoth := kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.DeletePersistentStorage,
		RegistryBucket: kubernetesservice.DeleteRegistryBucket}
	deleteBothSpec := controlplanev1.DeletionSpec{PersistentStorage: controlplanev1.PersistentStorageDelete,
		RegistryBucket: controlplanev1.RegistryBucketDelete}
	retainBothSpec := controlplanev1.DeletionSpec{PersistentStorage: controlplanev1.PersistentStorageRetain,
		RegistryBucket: controlplanev1.RegistryBucketRetain}
	testCases := []struct {
		name        string
		deletion    controlplanev1.DeletionSpec
		wantOptions kubernetesservice.DeleteClusterOptions
		wantRequest controlplanev1.DeletionRequest
		wantEvent   []string
		wantNot     []string
	}{
		{
			name:        "an omitted registryBucket sends no bucket parameter and asks IBM to delete nothing",
			wantOptions: retainBoth,
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain,
				RegistryBucket: controlplanev1.RegistryBucketRetain},
			wantEvent: []string{keepStorage, keepBucket},
			wantNot:   []string{"asked IBM to delete", "deleteOpenShiftRegistryCOSBucket=", "remains in the Cloud Object Storage"},
		},
		{
			name:     "registryBucket Delete asks IBM to delete the bucket and keeps the storage choice apart",
			deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete},
			wantOptions: kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
				RegistryBucket: kubernetesservice.DeleteRegistryBucket},
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain,
				RegistryBucket: controlplanev1.RegistryBucketDelete},
			wantEvent: []string{keepStorage, deleteBucket},
			wantNot:   []string{"did not ask IBM to delete the registry bucket"},
		},
		{
			name:        "Delete for both, as the e2e sets them",
			deletion:    deleteBothSpec,
			wantOptions: deleteBoth,
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageDelete,
				RegistryBucket: controlplanev1.RegistryBucketDelete},
			wantEvent: []string{deleteStorage, deleteBucket},
			wantNot:   []string{"asked IBM to keep", "did not ask IBM"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingROKSObjects()
			objs.cp.Spec.Deletion = tc.deletion
			f := newCPFixture(t, objs)
			gomock.InOrder(f.expectGetByID(deletingROKSCluster("normal")), f.expectDeleteOptions(tc.wantOptions, nil).Times(1))

			_, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
			g.Expect(cp.Status.DeletionRequest).To(Equal(tc.wantRequest), "status.deletionRequest records the DELETE's choices")
			f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
			for _, want := range tc.wantEvent {
				g.Expect(events[0]).To(ContainSubstring(want))
			}
			for _, notWanted := range tc.wantNot {
				g.Expect(events[0]).NotTo(ContainSubstring(notWanted))
			}
			g.Expect(events[0]).To(HaveSuffix(", and to the registry bucket roks-iksclusterid00000001-* in the Cloud "+
				"Object Storage instance"), "whoever deleted the cluster decided, if CAPIBM's DELETE failed")
		})
	}

	t.Run("a reissued DELETE carries registryBucket as it is when it is sent", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingROKSObjects())
		gomock.InOrder(f.expectGetByID(deletingROKSCluster("normal")), f.expectDeleteOptions(retainBoth, nil))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())

		// The user asks for the bucket's deletion while IBM still reports the cluster normal; CAPIBM reads the field
		// again when it sends the DELETE again after DeleteReissueAfter, and records what that DELETE carries.
		cp := f.controlPlane()
		cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
		g.Expect(f.client.Update(context.Background(), cp)).To(Succeed())
		f.clock.SetTime(cpTestStart.Add(11 * time.Minute))
		deleteBucketOnly := kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
			RegistryBucket: kubernetesservice.DeleteRegistryBucket}
		gomock.InOrder(f.expectGetByID(deletingROKSCluster("normal")), f.expectDeleteOptions(deleteBucketOnly, nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		cp = expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Status.DeletionRequest).To(Equal(controlplanev1.DeletionRequest{
			PersistentStorage: controlplanev1.PersistentStorageRetain, RegistryBucket: controlplanev1.RegistryBucketDelete}))
	})

	// A change of spec.deletion after the DELETE, while IBM deletes the cluster, never reaches IBM: CAPIBM sends the
	// DELETE again only when IBM does not show the cluster as deleting. The event names what the DELETE carried
	// (status.deletionRequest), not the changed fields, in both directions and for both choices.
	lateChanges := []struct {
		name      string
		sentSpec  controlplanev1.DeletionSpec
		sent      kubernetesservice.DeleteClusterOptions
		laterSpec controlplanev1.DeletionSpec
		wantEvent []string
		wantNot   []string
	}{
		{name: "Delete for both, then Retain for both", sentSpec: deleteBothSpec, sent: deleteBoth, laterSpec: retainBothSpec,
			wantEvent: []string{deleteStorage, deleteBucket}, wantNot: []string{keepStorage, "did not ask IBM to delete"}},
		{name: "Retain for both, then Delete for both", sentSpec: retainBothSpec, sent: retainBoth, laterSpec: deleteBothSpec,
			wantEvent: []string{keepStorage, keepBucket}, wantNot: []string{deleteStorage, "It asked IBM to delete the registry"}},
	}
	for _, tc := range lateChanges {
		t.Run("a change after the DELETE: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingROKSObjects()
			objs.cp.Spec.Deletion = tc.sentSpec
			f := newCPFixture(t, objs)
			gomock.InOrder(f.expectGetByID(deletingROKSCluster("normal")), f.expectDeleteOptions(tc.sent, nil).Times(1))
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			recorded := f.controlPlane().Status.DeletionRequest

			cp := f.controlPlane()
			cp.Spec.Deletion = tc.laterSpec
			g.Expect(f.client.Update(context.Background(), cp)).To(Succeed())
			// IBM is deleting the cluster, so no DELETE follows (gomock fails the test if one does), also after
			// DeleteReissueAfter, and the record keeps what the DELETE carried.
			f.clock.SetTime(cpTestStart.Add(11 * time.Minute))
			f.expectGetByID(deletingROKSCluster("deleting"))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane().Status.DeletionRequest).To(Equal(recorded))

			f.clock.SetTime(cpTestStart.Add(16 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			for _, want := range tc.wantEvent {
				g.Expect(events[0]).To(ContainSubstring(want), "the event names what the DELETE carried")
			}
			for _, notWanted := range tc.wantNot {
				g.Expect(events[0]).NotTo(ContainSubstring(notWanted), "the event never names the later change")
			}
		})
	}

	t.Run("a ROKS cluster deleted outside CAPIBM names the bucket but no DELETE", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingROKSObjects())
		// Without a DELETE of CAPIBM's on record, the flow also looks for a same-named cluster; IBM lists none.
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		events := f.events()
		g.Expect(events).To(HaveLen(1))
		g.Expect(events[0]).To(HaveSuffix("CAPIBM sent no DELETE for this cluster, so whoever deleted it decided what " +
			"happened to the storage of its persistent volumes, such as VPC Block volumes, VPC File shares and VPC Block " +
			"snapshots, and to the registry bucket roks-iksclusterid00000001-* in the Cloud Object Storage instance"))
		g.Expect(events[0]).NotTo(ContainSubstring("deleteOpenShiftRegistryCOSBucket"))
	})
}

// TestControlPlaneDeleteKubernetesRegistryBucket checks that the distribution never decides whether the DELETE carries
// the registry bucket choice: an IKS control plane with spec.deletion.registryBucket Delete sends
// deleteOpenShiftRegistryCOSBucket=true like a ROKS one (IBM creates no registry bucket for an IKS cluster today, and
// what it answers to the choice there is IBM's to decide), records the choice in status.deletionRequest, and the
// LeftoverResources event names the bucket choice it sent without claiming a bucket or a Cloud Object Storage instance
// (the control plane names none); an IKS control plane that names no registry bucket sends no parameter and the event
// names no bucket.
func TestControlPlaneDeleteKubernetesRegistryBucket(t *testing.T) {
	testCases := []struct {
		name        string
		deletion    controlplanev1.DeletionSpec
		wantOptions kubernetesservice.DeleteClusterOptions
		wantRequest controlplanev1.DeletionRequest
		wantEvent   []string
		wantNot     []string
	}{
		{
			name:     "registryBucket Delete on IKS is sent",
			deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete},
			wantOptions: kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
				RegistryBucket: kubernetesservice.DeleteRegistryBucket},
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain,
				RegistryBucket: controlplanev1.RegistryBucketDelete},
			wantEvent: []string{"It asked IBM to delete the cluster's registry bucket, if IBM created one",
				"deleteOpenShiftRegistryCOSBucket=true", "CAPIBM does not know whether IBM created a registry bucket"},
			wantNot: []string{"registry bucket roks-iksclusterid00000001-* in the Cloud Object Storage instance"},
		},
		{
			name:     "registryBucket Retain on IKS is recorded and sent as IBM's default, no parameter",
			deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketRetain},
			wantOptions: kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
				RegistryBucket: kubernetesservice.NoRegistryBucket},
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain,
				RegistryBucket: controlplanev1.RegistryBucketRetain},
			wantEvent: []string{"It did not ask IBM to delete a registry bucket of the cluster",
				"CAPIBM does not know whether IBM created a registry bucket"},
			wantNot: []string{"deleteOpenShiftRegistryCOSBucket=", "a bucket IBM keeps stays in the Cloud Object Storage instance"},
		},
		{
			name: "an IKS control plane naming no registry bucket sends and names none",
			wantOptions: kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
				RegistryBucket: kubernetesservice.NoRegistryBucket},
			wantRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain},
			wantNot:     []string{"registry bucket", "deleteOpenShiftRegistryCOSBucket"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingCPObjects()
			objs.cp.Spec.Deletion = tc.deletion
			f := newCPFixture(t, objs)
			gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteOptions(tc.wantOptions, nil).Times(1))

			_, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
			g.Expect(cp.Status.DeletionRequest).To(Equal(tc.wantRequest), "status.deletionRequest records the DELETE's choices")
			f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			for _, want := range tc.wantEvent {
				g.Expect(events[0]).To(ContainSubstring(want))
			}
			for _, notWanted := range tc.wantNot {
				g.Expect(events[0]).NotTo(ContainSubstring(notWanted))
			}
		})
	}

	// What IBM answers to deleteOpenShiftRegistryCOSBucket=true for a cluster without a registry bucket is not verified.
	// Should IBM refuse such a DELETE, the Deleting message names the setting that lets the next DELETE through, and
	// the next DELETE, once spec.deletion.registryBucket is Retain, carries no registry bucket choice.
	t.Run("a refused DELETE that asked to delete the registry bucket names the setting that drops the choice", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Spec.Deletion = controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete}
		f := newCPFixture(t, objs)
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteOptions(kubernetesservice.DeleteClusterOptions{
			PersistentStorage: kubernetesservice.RetainPersistentStorage, RegistryBucket: kubernetesservice.DeleteRegistryBucket,
		}, ibmError(kubernetesservice.OpDeleteCluster, http.StatusBadRequest, "E1234")).Times(1))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		g.Expect(condition.Message).To(Equal("IBM answered the deletion of IBM cluster dev (ID iksclusterid00000001) with HTTP " +
			"400 (IBM code E1234), most likely because it already deletes the cluster or runs another operation on it; CAPIBM " +
			"checks again; the DELETE also asked IBM to delete the cluster's registry bucket (spec.deletion.registryBucket " +
			"Delete, deleteOpenShiftRegistryCOSBucket=true): if IBM refuses that for this cluster, for example because it has " +
			"no registry bucket, set spec.deletion.registryBucket to Retain or remove it, and the next DELETE asks for nothing " +
			"about the bucket"))

		// The user sets Retain; the DELETE sent after the reissue delay carries no registry bucket choice.
		patched := f.controlPlane()
		patched.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketRetain
		g.Expect(f.client.Update(context.Background(), patched)).To(Succeed())
		f.clock.SetTime(cpTestStart.Add(managedscope.DeleteReissueAfter + time.Minute))
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDeleteOptions(kubernetesservice.DeleteClusterOptions{
			PersistentStorage: kubernetesservice.RetainPersistentStorage, RegistryBucket: kubernetesservice.NoRegistryBucket,
		}, nil).Times(1))

		_, err = f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp = expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Status.DeletionRequest.RegistryBucket).To(Equal(controlplanev1.RegistryBucketRetain))
		condition = expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(condition.Message).NotTo(ContainSubstring("registry bucket"))
	})
}

func TestControlPlaneDeleteGuards(t *testing.T) {
	t.Run("a MachinePool of the Cluster blocks the delete", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		withInitialPool(objs)
		f := newCPFixture(t, objs) // no IBM expectation: zero IBM calls

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason)
		g.Expect(condition.Message).To(Equal("Waiting for MachinePool/dev-default of Cluster dev to be deleted: deleting the IBM " +
			"cluster deletes every worker pool, so it is deleted only after them; delete Cluster dev to delete everything in order"))
		g.Expect(f.resolver.Holders()).To(BeEmpty())
	})

	t.Run("an owned pool with the finalizer blocks the delete", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		withInitialPool(objs)
		objs.extra = objs.extra[1:] // the MachinePool is gone, the pool still holds its finalizer
		objs.extra[0].SetFinalizers([]string{infrav1.IBMCloudManagedMachinePoolFinalizer})
		f := newCPFixture(t, objs)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason)
		g.Expect(condition.Message).To(HavePrefix("Waiting for IBMCloudManagedMachinePool/dev-default of Cluster dev"))
	})

	t.Run("an unowned pool without the finalizer does not block", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		withInitialPool(objs)
		objs.extra = objs.extra[1:]
		objs.extra[0].SetOwnerReferences(nil)
		f := newCPFixture(t, objs)
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
	})

	t.Run("many pools are named up to a bound", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		for _, name := range []string{"a", "b", "c", "d", "e", "f", "g"} {
			objs.extra = append(objs.extra, &clusterv1.MachinePool{ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: name,
				Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}}})
		}
		f := newCPFixture(t, objs)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason)
		g.Expect(condition.Message).To(HavePrefix("Waiting for MachinePool/a, MachinePool/b, MachinePool/c, MachinePool/d, MachinePool/e and 2 more of Cluster dev"))
	})

	t.Run("a missing IBMCloudManagedCluster keeps the finalizer while an IBM cluster may exist", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cluster.Spec.InfrastructureRef.Name = "gone"
		f := newCPFixture(t, objs)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason)
		g.Expect(condition.Message).To(Equal("IBMCloudManagedCluster/gone is gone; CAPIBM needs its resource group to prove which IBM " +
			"cluster to delete; re-apply it from its manifest with the same spec.resourceGroup.id, the IBM cluster's resource " +
			"group, which CAPIBM sends with every lookup, or remove the finalizer " +
			"ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io by hand to orphan the IBM cluster"))
		g.Expect(f.resolver.Holders()).To(BeEmpty(), "zero IBM calls")
	})

	t.Run("a missing IBMCloudManagedCluster with no possible IBM cluster removes the finalizer", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cluster.Spec.InfrastructureRef.Name = "gone"
		f := newCPFixture(t, objs)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.resolver.Holders()).To(BeEmpty(), "zero IBM calls")
	})
}

func TestControlPlaneDeleteBinding(t *testing.T) {
	t.Run("a foreign same-named cluster is named and left alone", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		f := newCPFixture(t, objs)
		f.expectLookupByName(cpCluster("normal")) // no DeleteCluster expectation

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		g.Expect(f.events()).To(Equal([]string{"Warning IBMClusterNotDeleted IBM cluster dev (ID iksclusterid00000001, created " +
			"2026-11-16T03:05:33+0000) was not deleted: CAPIBM cannot prove it created it for this Cluster"}))
	})

	t.Run("a control plane that never reached IBM goes even when IBM does not answer", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		f := newCPFixture(t, objs)
		f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, testResourceGroupID).
			Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusServiceUnavailable, ""))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.events()).To(BeEmpty())
	})

	// Row 7b: the same-named cluster in the IBMCloudManagedCluster's resource group passes the candidate checks while
	// spec.controlPlaneEndpoint is set (an IBM cluster existed for this control plane), but its masterURL is not the
	// recorded one, which IBM changes when it moves the cluster's API server: it may still be this control plane's
	// cluster, so no DELETE is sent and the finalizer stays, as for a cluster of that name in another resource group
	// (row 8).
	t.Run("row 7b with a stale endpoint and no intent keeps the finalizer", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c999.us-south.containers.cloud.ibm.com", Port: 31000}
		f := newCPFixture(t, objs)
		f.expectLookupByName(cpCluster("normal")) // no DeleteCluster expectation

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp).NotTo(BeNil(), "the finalizer stays")
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason)
		g.Expect(condition.Message).To(ContainSubstring("IBM cluster dev (ID iksclusterid00000001, created " +
			"2026-11-16T03:05:33+0000) (spec.controlPlaneEndpoint c999.us-south.containers.cloud.ibm.com:31000 does not match " +
			"its control plane URL https://c111.us-south.containers.cloud.ibm.com:30101;"))
		g.Expect(condition.Message).To(ContainSubstring("CAPIBM does not delete it and keeps the finalizer " +
			controlplanev1.IBMCloudManagedControlPlaneFinalizer + ". If it belongs to this Cluster, delete it in IBM Cloud"))
		g.Expect(condition.Message).NotTo(ContainSubstring("fresh admin kubeconfig"), "the proof cannot bind a stale endpoint")
		g.Expect(f.events()).To(BeEmpty(), "no IBMClusterNotDeleted: the cluster may be this control plane's")
	})

	// Row 4 through the kubeconfig Secret's cluster-id (status.clusterID lost, for example after a move): that ID is
	// untrusted, so its 404 proves no cluster and CAPIBM claims no deletion; the delete flow's row-4 handling names a
	// same-named IBM cluster instead.
	row4BySecret := func() *cpObjects {
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c111.us-south.containers.cloud.ibm.com", Port: 30101}
		objs.extra = append(objs.extra, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Namespace: cpTestNamespace, Name: cpTestName + "-kubeconfig",
			Annotations: map[string]string{controlplanev1.KubeconfigClusterIDAnnotation: cpIKSClusterID},
		}})
		return objs
	}
	t.Run("row 4 by the Secret's cluster-id names no leftovers", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, row4BySecret())
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil)) // no DeleteCluster expectation

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed (the stored-kubeconfig probe comes before this)")
		g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster CAPIBM has no record of")
	})

	t.Run("row 4 by the Secret's cluster-id names a same-named cluster as not deleted", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, row4BySecret())
		other := cpCluster("normal")
		other.ID = "iksclusterid00000002"
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(other))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.events()).To(Equal([]string{"Warning IBMClusterNotDeleted IBM cluster dev (ID iksclusterid00000002, created " +
			"2026-11-16T03:05:33+0000) was not deleted: CAPIBM cannot prove it created it for this Cluster"}))
	})

	t.Run("row 4 by status.clusterID before any DELETE names the leftovers and a same-named cluster", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		// Delete is set, but CAPIBM sent no DELETE, so the event must not claim that CAPIBM asked IBM to delete the storage.
		objs.cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
		f := newCPFixture(t, objs)
		other := cpCluster("normal")
		other.ID = "iksclusterid00000002"
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(other))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		events := f.events()
		g.Expect(events).To(HaveLen(2))
		g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
		g.Expect(events[0]).To(ContainSubstring("CAPIBM sent no DELETE for this cluster, so whoever deleted it decided what " +
			"happened to the storage of its persistent volumes"))
		g.Expect(events[0]).NotTo(ContainSubstring("asked IBM"))
		g.Expect(events[1]).To(HavePrefix("Warning IBMClusterNotDeleted IBM cluster dev (ID iksclusterid00000002"))
	})

	// Cluster.spec.infrastructureRef points at an IBMCloudManagedCluster of another resource group than the bound
	// cluster's (Cluster API's webhook allows that), so the lookup by ID sends that group, and IBM may answer it with 404
	// A0006 (not yet verified against IBM Cloud). No CAPIBM kubeconfig Secret exists. Without the account-wide listing the
	// finalizer went without a DELETE and left the live cluster running unmanaged; the listing, which carries no resource
	// group, still shows the cluster, so the finalizer stays and nothing else is called (no DELETE, no lookup by name).
	t.Run("row 4 for a cluster IBM lists in another resource group keeps the finalizer and sends no DELETE", func(t *testing.T) {
		g := NewWithT(t)
		const otherGroup = "fedcba9876543210fedcba9876543210"
		objs := newDeletingCPObjects()
		objs.infra.Spec.ResourceGroup.ID = otherGroup
		f := newCPFixture(t, objs)
		gomock.InOrder(
			f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, otherGroup).
				Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, "A0006")),
			f.expectListed(
				kubernetesservice.ListedCluster{ID: "iksclusterid00000009", Name: "someone-else", ResourceGroupID: otherGroup, State: "normal"},
				kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID, State: "normal"}),
		)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		condition := expectCondition(g, expectDeleting(g, f, reason), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, reason)
		g.Expect(condition.Message).To(Equal("IBM Cloud answers 404 for IBM cluster iksclusterid00000001 in resource group " +
			"fedcba9876543210fedcba9876543210, spec.resourceGroup.id of IBMCloudManagedCluster/dev, but lists it in resource " +
			"group 0123456789abcdef0123456789abcdef (state normal), so the cluster is not gone; CAPIBM never deletes a cluster " +
			"outside the resource group of the IBMCloudManagedCluster that Cluster.spec.infrastructureRef names, and keeps the " +
			"finalizer ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io. If that reference was pointed at another " +
			"IBMCloudManagedCluster, point it back at the one with spec.resourceGroup.id 0123456789abcdef0123456789abcdef, and " +
			"CAPIBM deletes the cluster; or delete the cluster in IBM Cloud, and CAPIBM removes the finalizer once IBM no longer " +
			"lists it alive; or remove the finalizer by hand, which leaves the IBM cluster alone"))
		g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster that IBM lists alive")
	})

	// IBM's listing shows the cluster in the resource group the lookup sent, although getCluster answered 404 there (a read
	// lag between the two, most likely): the cluster is not gone, and the check is repeated at the delete cadence.
	for _, state := range []string{"normal", "delete_failed"} {
		t.Run("row 4 for a cluster IBM still lists "+state+" in its resource group keeps the finalizer", func(t *testing.T) {
			g := NewWithT(t)
			f := newCPFixture(t, newDeletingCPObjects())
			gomock.InOrder(f.expectGetByID(nil),
				f.expectListed(kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID,
					State: state}))

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, time.Minute)
			reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
			condition := expectCondition(g, expectDeleting(g, f, reason), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
				metav1.ConditionTrue, reason)
			g.Expect(condition.Message).To(Equal("IBM Cloud answers 404 for IBM cluster iksclusterid00000001 in resource group " +
				"0123456789abcdef0123456789abcdef, but its listing of the account still shows the cluster (resource group " +
				"\"0123456789abcdef0123456789abcdef\", state " + state + "); CAPIBM counts a cluster as gone only once IBM no " +
				"longer lists it alive, so it keeps the finalizer ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io, " +
				"sends no DELETE and checks again"))
			g.Expect(f.events()).To(BeEmpty())
		})
	}

	// A cluster IBM lists as being deleted, or as deleted, is going away: the deletion goes on as before the listing.
	for _, state := range []string{"deleting", "deleted", "aborted"} {
		t.Run("row 4 for a cluster IBM lists as "+state+" names the leftovers and removes the finalizer", func(t *testing.T) {
			g := NewWithT(t)
			f := newCPFixture(t, newDeletingCPObjects())
			gomock.InOrder(f.expectGetByID(nil),
				f.expectListed(kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID,
					State: state}),
				f.expectLookupByName(nil))

			_, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			events := f.events()
			g.Expect(events).To(HaveLen(1))
			g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
		})
	}

	// The listing is an IBM call like any other of the delete flow: a failure keeps the finalizer, and a 403 names the
	// call, the missing roles and the resource group, and is checked again every 15 minutes.
	listingFailures := []struct {
		name       string
		err        error
		wantReason string
		wantErr    bool
		// wantRequeue is the requeue of a reconcile that returns no error.
		wantRequeue time.Duration
		// wantMessage is the exact Deleting message; "" leaves it unchecked (a transient failure keeps the one before).
		wantMessage string
	}{
		{name: "a 503", err: ibmError(kubernetesservice.OpListClusters, http.StatusServiceUnavailable, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason, wantErr: true},
		{name: "a 403", err: ibmError(kubernetesservice.OpListClusters, http.StatusForbidden, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason, wantRequeue: 15 * time.Minute,
			wantMessage: "IBM Cloud refused listing the IBM clusters of the account to check whether IBM cluster " +
				"iksclusterid00000001 is gone with HTTP 403: the credentials of the CAPIBM controller identity need the " +
				"Administrator platform role and the Manager service role of Kubernetes Service on resource group " +
				"0123456789abcdef0123456789abcdef; the IAM page of the managed Kubernetes book lists every role"},
	}
	for _, tc := range listingFailures {
		t.Run("row 4 with "+tc.name+" to the account-wide listing keeps the finalizer", func(t *testing.T) {
			g := NewWithT(t)
			f := newCPFixture(t, newDeletingCPObjects())
			gomock.InOrder(f.expectGetByID(nil), f.kube.EXPECT().ListClusters(gomock.Any()).Return(nil, tc.err))

			result, err := f.reconcile()

			if tc.wantErr {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				expectRequeue(g, result, tc.wantRequeue)
			}
			cp := expectDeleting(g, f, tc.wantReason)
			if tc.wantMessage != "" {
				condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
					tc.wantReason)
				g.Expect(condition.Message).To(Equal(tc.wantMessage))
			}
			g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster CAPIBM could not check")
		})
	}

	// Row 8 (no cluster ID, spec.controlPlaneEndpoint set, so a cluster existed; the lookup by name answered 404): the
	// lookup sent the IBMCloudManagedCluster's resource group, which IBM answers with 404 alike for a cluster that is gone
	// and a live one of another group (observed on IBM Cloud 2026-11-29), so the account-wide listing decides.
	row8 := func(t *testing.T, group string) *cpFixture {
		t.Helper()
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c999.us-south.containers.cloud.ibm.com", Port: 31000}
		objs.infra.Spec.ResourceGroup.ID = group
		return newCPFixture(t, objs)
	}
	lookupByNameIn := func(f *cpFixture, group string) *gomock.Call {
		return f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, group).
			Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, "G0004"))
	}

	t.Run("row 8 endpoint set and nothing listed removes the finalizer with a warning", func(t *testing.T) {
		g := NewWithT(t)
		f := row8(t, testResourceGroupID)
		gomock.InOrder(lookupByNameIn(f, testResourceGroupID),
			f.expectListed(kubernetesservice.ListedCluster{ID: "iksclusterid00000009", Name: "someone-else", ResourceGroupID: testResourceGroupID, State: "normal"},
				kubernetesservice.ListedCluster{ID: "iksclusterid00000008", Name: cpTestName, ResourceGroupID: testResourceGroupID, State: "deleted"}))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.events()).To(Equal([]string{"Warning IBMClusterNotDeleted spec.controlPlaneEndpoint " +
			"(c999.us-south.containers.cloud.ibm.com:31000) says an IBM cluster existed for this Cluster, but IBM Cloud lists " +
			"no cluster named dev alive in any resource group these credentials can see, so CAPIBM deleted none; if the cluster " +
			"still exists where these credentials cannot see it, delete it in IBM Cloud"}))
	})

	// Cluster.spec.infrastructureRef points at an IBMCloudManagedCluster of another resource group: the live cluster is
	// listed in its own group, so the finalizer stays, with no DELETE, until a person acts.
	t.Run("row 8 for a cluster of that name IBM lists in another resource group keeps the finalizer", func(t *testing.T) {
		g := NewWithT(t)
		const otherGroup = "fedcba9876543210fedcba9876543210"
		f := row8(t, otherGroup)
		gomock.InOrder(lookupByNameIn(f, otherGroup),
			f.expectListed(kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID, State: "normal"}))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		condition := expectCondition(g, expectDeleting(g, f, reason), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, reason)
		g.Expect(condition.Message).To(Equal("spec.controlPlaneEndpoint is set, so an IBM cluster existed for this Cluster, " +
			"and IBM Cloud reports no cluster named dev in resource group fedcba9876543210fedcba9876543210, spec.resourceGroup.id " +
			"of IBMCloudManagedCluster/dev, but lists a cluster of that name elsewhere (ID iksclusterid00000001 in resource " +
			"group \"0123456789abcdef0123456789abcdef\", state normal), so it may not be gone; CAPIBM never deletes a cluster " +
			"outside the resource group of the IBMCloudManagedCluster that Cluster.spec.infrastructureRef names, and keeps the " +
			"finalizer ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io. If that reference was pointed at another " +
			"IBMCloudManagedCluster, point it back at the one of the cluster's resource group, and CAPIBM proves the cluster by " +
			"its endpoint and deletes it; or delete the cluster in IBM Cloud, and CAPIBM removes the finalizer once IBM no " +
			"longer lists it alive; or, if that cluster is not this Cluster's, remove the finalizer by hand, which leaves it alone"))
		g.Expect(f.events()).To(BeEmpty())
	})

	t.Run("row 8 for a cluster of that name IBM still lists in its resource group keeps the finalizer and checks again", func(t *testing.T) {
		g := NewWithT(t)
		f := row8(t, testResourceGroupID)
		gomock.InOrder(lookupByNameIn(f, testResourceGroupID),
			f.expectListed(kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID, State: "warning"}))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason
		condition := expectCondition(g, expectDeleting(g, f, reason), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, reason)
		g.Expect(condition.Message).To(HavePrefix("IBM Cloud reports no cluster named dev in resource group " +
			"0123456789abcdef0123456789abcdef, but its listing of the account shows one (ID iksclusterid00000001 in resource " +
			"group \"0123456789abcdef0123456789abcdef\", state warning)"))
	})

	t.Run("row 8 with a failed account-wide listing keeps the finalizer", func(t *testing.T) {
		g := NewWithT(t)
		f := row8(t, testResourceGroupID)
		gomock.InOrder(lookupByNameIn(f, testResourceGroupID),
			f.kube.EXPECT().ListClusters(gomock.Any()).Return(nil, ibmError(kubernetesservice.OpListClusters, http.StatusForbidden, "")))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		reason := controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason
		condition := expectCondition(g, expectDeleting(g, f, reason), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, reason)
		g.Expect(condition.Message).To(HavePrefix("IBM Cloud refused listing the IBM clusters of the account to check whether " +
			"IBM cluster dev is gone with HTTP 403"))
		g.Expect(f.events()).To(BeEmpty())
	})

	t.Run("an unknown attempt keeps the finalizer for the delete lookup grace", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName,
			FirstUnknownOutcomeTime: metav1.NewTime(cpTestStart), LastUnknownOutcomeTime: metav1.NewTime(cpTestStart)}
		f := newCPFixture(t, objs)

		// Ten minutes of 404: the attempt may still show up, so the finalizer stays.
		f.clock.SetTime(cpTestStart.Add(10 * time.Minute))
		f.expectLookupByName(nil)
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)

		// After DeleteLookupGracePeriod (30 m) there is nothing to delete.
		f.clock.SetTime(cpTestStart.Add(31 * time.Minute))
		f.expectLookupByName(nil)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		// IBM documents no maximum delay and an incident can queue a create (confirmed by the IKS API team), so the
		// deletion says what may still appear.
		g.Expect(f.events()).To(Equal([]string{"Warning IBMClusterNotDeleted IBM Cloud lists no cluster named dev in resource " +
			"group 0123456789abcdef0123456789abcdef, so CAPIBM deleted none, but a create request CAPIBM sent at " +
			cpTestStart.UTC().Format(time.RFC3339) + " has an unknown outcome and IBM documents no maximum delay before it lists a " +
			"new cluster; if a cluster named dev appears in that resource group later, it was created for this Cluster: delete " +
			"it in IBM Cloud"}))
	})

	// IBM accepted the create (201 with the ID in status.clusterID) but never listed the cluster: a create can stay queued
	// during an IBM incident (confirmed by the IKS API team), so the deletion names the ID to look for, and claims no
	// leftovers of a cluster that may never have existed.
	t.Run("an accepted create IBM never lists keeps the finalizer for the delete lookup grace, then names the ID", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName, InFlightAttemptTime: metav1.NewTime(cpTestStart)}
		f := newCPFixture(t, objs)

		f.clock.SetTime(cpTestStart.Add(10 * time.Minute))
		f.expectGetByID(nil)
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)

		f.clock.SetTime(cpTestStart.Add(31 * time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.events()).To(Equal([]string{"Warning IBMClusterNotDeleted IBM accepted the create request CAPIBM sent at " +
			cpTestStart.UTC().Format(time.RFC3339) + " for cluster dev (ID iksclusterid00000001) in resource group " +
			"0123456789abcdef0123456789abcdef, but never listed the cluster, and IBM Cloud reports no cluster iksclusterid00000001 " +
			"now, so CAPIBM deleted none; IBM documents no maximum delay before it lists a new cluster, and during an IBM " +
			"incident a create can stay queued. If cluster iksclusterid00000001 appears in that resource group later, it was " +
			"created for this Cluster: delete it in IBM Cloud"}))
	})

	// Once IBM lists the cluster by its ID, it is observed: a deletion by someone else then ends with the leftovers, not
	// with a create that may still be queued.
	t.Run("a cluster IBM listed and someone else deleted names the leftovers although the create was never observed before", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName, InFlightAttemptTime: metav1.NewTime(cpTestStart)}
		f := newCPFixture(t, objs)

		f.clock.SetTime(cpTestStart.Add(time.Minute))
		f.expectGetByID(cpCluster("deleting"))
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		g.Expect(cp.Status.CreateIntent).To(BeZero(), "row 1 observed the cluster")

		f.clock.SetTime(cpTestStart.Add(6 * time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		events := f.events()
		g.Expect(events).To(HaveLen(1))
		g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
	})

	for _, createdDate := range []string{"2026-11-16T03:45:00+0000", "not-a-date"} {
		t.Run("a possible own cluster keeps the finalizer, createdDate "+createdDate, func(t *testing.T) {
			g := NewWithT(t)
			objs := newDeletingCPObjects()
			objs.cp.Status.ClusterID = ""
			objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName,
				FirstUnknownOutcomeTime: metav1.NewTime(cpTestStart), LastUnknownOutcomeTime: metav1.NewTime(cpTestStart)}
			f := newCPFixture(t, objs)
			found := cpCluster("normal")
			found.CreatedDate = createdDate
			f.expectLookupByName(found) // no DeleteCluster expectation

			result, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, 15*time.Minute)
			expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingPossibleOwnClusterFoundReason)
		})
	}

	t.Run("ownership not proven keeps the finalizer and never deletes", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.ClusterID = ""
		objs.cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c111.us-south.containers.cloud.ibm.com", Port: 30101}
		objs.extra = append(objs.extra, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Namespace: cpTestNamespace, Name: cpTestName + "-kubeconfig",
			Annotations: map[string]string{controlplanev1.KubeconfigClusterIDAnnotation: cpIKSClusterID},
		}})
		f := newCPFixture(t, objs)
		f.expectGetByID(cpCluster("normal"))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason)
		// The Secret's cluster-id decided, so a fresh admin kubeconfig can still prove ownership: the message offers it.
		g.Expect(condition.Message).To(ContainSubstring("put a fresh admin kubeconfig (ibmcloud ks cluster config --admin) into the kubeconfig Secret"))
		g.Expect(condition.Message).To(HaveSuffix("or remove the finalizer ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io by hand to orphan the IBM cluster"))
	})

	t.Run("a binding mismatch keeps the finalizer, never deletes and names only the ways out that work", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		other := cpCluster("normal")
		other.Type = "openshift"
		f.expectGetByID(other)

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason)
		// status.clusterID decides this case, not the kubeconfig Secret, so a new Secret is never offered as the fix.
		g.Expect(condition.Message).To(Equal("IBM cluster iksclusterid00000001, named by status.clusterID, does not match this " +
			"control plane: its type is openshift, not kubernetes (spec.distribution Kubernetes); CAPIBM changes nothing on it " +
			"and writes no kubeconfig Secret; CAPIBM never deletes it. Check it in IBM Cloud: if it belongs to this Cluster, " +
			"delete it there, and CAPIBM removes the finalizer once it finds the cluster gone; otherwise remove the finalizer " +
			"ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io by hand, which leaves the IBM cluster alone"))
		g.Expect(condition.Message).NotTo(ContainSubstring("admin kubeconfig"))
	})

	t.Run("after a binding mismatch, deleting the IBM cluster removes the finalizer", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.Conditions = append(objs.cp.Status.Conditions, metav1.Condition{
			Type: controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, Status: metav1.ConditionTrue,
			Reason: controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason, LastTransitionTime: metav1.NewTime(cpTestStart),
		})
		f := newCPFixture(t, objs)
		// The operator deleted the mismatched cluster in IBM Cloud: its ID answers 404 and no same-named cluster exists.
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the way out the message names works")
	})

	// IBM accepted the create with 201 (status.clusterID recorded, the attempt still in flight) and the Cluster is
	// deleted at once. While IBM does not list the new ID yet, the finalizer is all that stops the cluster from being
	// orphaned, so the delete flow waits as long as for a lookup by name, not just CreateGracePeriod.
	t.Run("a cluster IBM accepted but does not list yet keeps the finalizer for the delete lookup grace", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		attempt := cpTestStart.Add(-6 * time.Minute)
		objs.cp.Status.CreateIntent = controlplanev1.CreateIntent{ClusterName: cpTestName, InFlightAttemptTime: metav1.NewTime(attempt)}
		f := newCPFixture(t, objs)
		f.expectGetByID(nil) // no DeleteCluster expectation, and no lookup by name: row 3 waits

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		g.Expect(condition.Message).To(Equal("IBM Cloud does not list cluster iksclusterid00000001 yet; CAPIBM sent its create " +
			"request at 2026-11-16T02:59:30Z and waits until 2026-11-16T03:29:30Z for IBM to list it before it counts the cluster as gone"))
		g.Expect(f.events()).To(BeEmpty(), "no deletion is claimed while IBM may still list the cluster")

		// One second before the grace ends it still waits; at its end IBM's 404 counts, and the finalizer goes.
		f.clock.SetTime(attempt.Add(managedscope.DeleteLookupGracePeriod - time.Second))
		f.expectGetByID(nil)
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)

		f.clock.SetTime(attempt.Add(managedscope.DeleteLookupGracePeriod))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
	})

	t.Run("a 401 on delete rebuilds only that identity", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusUnauthorized, ""))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 5*time.Minute)
		g.Expect(f.builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason)
		expectNoIdentityDetails(g, condition.Message)
	})

	t.Run("a transient lookup failure keeps an earlier Deleting reason", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Status.Conditions = append(objs.cp.Status.Conditions, metav1.Condition{
			Type: controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, Status: metav1.ConditionTrue,
			Reason: controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason, Message: "earlier",
			LastTransitionTime: metav1.NewTime(cpTestStart),
		})
		f := newCPFixture(t, objs)
		f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusBadGateway, ""))

		_, err := f.reconcile()

		g.Expect(err).To(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(condition.Message).To(Equal("earlier"))
	})

	t.Run("a resolution error on delete is persisted", func(t *testing.T) {
		g := NewWithT(t)
		f := newCPFixture(t, newDeletingCPObjects())
		f.resolver.err = context.Canceled

		_, err := f.reconcile()

		g.Expect(err).To(HaveOccurred())
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
		g.Expect(condition.Message).To(ContainSubstring("cannot resolve the IBM Cloud credentials"))
		g.Expect(f.builder.Identities()).To(BeEmpty())
	})
}

func TestControlPlaneEnvtestDelete(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "cp-delete")
	cluster := createTestCluster(t, namespace, "dev", managedControlPlaneRef("dev"))
	infra := createTestInfra(t, namespace, "dev", cluster)
	infra.Status = newCPObjects().infra.Status
	g.Expect(testEnv.Status().Update(ctx, infra)).To(Succeed())
	cp := createEnvtestControlPlane(t, namespace, "dev", cluster)
	key := client.ObjectKeyFromObject(cp)
	cp.Finalizers = []string{controlplanev1.IBMCloudManagedControlPlaneFinalizer}
	// Set through the real API server and its webhooks, persistentStorage Delete must reach IBM's DELETE.
	cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
	g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
	cp.Status.ClusterID = cpIKSClusterID
	cp.Status.Conditions = []metav1.Condition{{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse,
		Reason: clusterv1.NotPausedReason, LastTransitionTime: metav1.NewTime(cpTestStart)}}
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())

	// The webhook rejects deleting a bound control plane while its Cluster lives; the Cluster deletion, held by a test
	// finalizer, allows it, as in a real Cluster deletion.
	g.Expect(testEnv.Delete(ctx, getEnvtestControlPlane(t, key))).NotTo(Succeed())
	const holdCluster = "test.cluster.x-k8s.io/hold"
	cluster.Finalizers = []string{holdCluster}
	g.Expect(testEnv.Update(ctx, cluster)).To(Succeed())
	g.Expect(testEnv.Delete(ctx, cluster)).To(Succeed())
	g.Eventually(func() error { return testEnv.Delete(ctx, getEnvtestControlPlane(t, key)) }, 10*time.Second, 100*time.Millisecond).Should(Succeed())
	t.Cleanup(func() {
		held := &clusterv1.Cluster{}
		if err := testEnv.GetAPIReader().Get(ctx, client.ObjectKeyFromObject(cluster), held); err == nil {
			held.Finalizers = nil
			_ = testEnv.Update(ctx, held)
		}
	})

	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	r := newEnvtestControlPlaneReconciler(t)
	resolver := &recordingResolver{}
	r.Resolver, r.ClientBuilder = resolver, &stubClientBuilder{kubernetes: kube}
	gomock.InOrder(
		kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(cpCluster("normal"), nil),
		kube.EXPECT().DeleteCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID,
			kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.DeletePersistentStorage}).Return(nil),
	)

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})

	g.Expect(err).NotTo(HaveOccurred())
	persisted := getEnvtestControlPlane(t, key)
	g.Expect(persisted.Status.DeletionRequestTime.IsZero()).To(BeFalse(), "the request time passes the CRD validation")
	g.Expect(persisted.Status.DeletionRequest).To(Equal(controlplanev1.DeletionRequest{
		PersistentStorage: controlplanev1.PersistentStorageDelete}), "the record of the DELETE's choices passes the CRD validation")
	expectCondition(g, persisted, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
		controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
	g.Expect(resolver.Holders()).To(HaveLen(1))
	g.Expect(resolver.Holders()[0].GetName()).To(Equal(infra.Name), "the holder on delete is the IBMCloudManagedCluster")

	// IBM reports the cluster gone, and its account-wide listing no longer shows it: the finalizer goes and the object
	// with it.
	kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, ""))
	kube.EXPECT().ListClusters(gomock.Any()).Return(nil, nil)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(func() *controlplanev1.IBMCloudManagedControlPlane { return getEnvtestControlPlane(t, key) },
		10*time.Second, 100*time.Millisecond).Should(BeNil())
}
