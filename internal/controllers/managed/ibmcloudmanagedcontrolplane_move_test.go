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
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/kubeconfig"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"

	. "github.com/onsi/gomega"
)

// The move tests cover what changes on the target of clusterctl move: the control plane's status is empty, and its
// binding comes back through the kubeconfig Secret's cluster-id annotation and the proof of possession with the moved
// credential (DecideBinding row 2). The proof does not depend on the identity CAPIBM acts as (the moved admin
// certificate names the source's identity), and it needs an inline client certificate (a bearer token is never
// proven). They also cover the delete flow's stored-kubeconfig probe, which keeps the finalizer when IBM answers 404
// for a cluster the moved credential still reaches, and the credential messages, which name the identity only by its
// description. gomock has no GetAdminKubeconfig expectation in any case that is not proven: no credential is fetched
// for an unproven candidate. An envtest test at the end runs the move against the real API server.

// movedSecret returns the CAPIBM-owned kubeconfig Secret that clusterctl move carries to the target: the source's
// kubeconfig of creds (IKS, cluster CA) with its annotations, owned by the control plane.
//
// Parameters:
//   - t is the test.
//   - creds are the credentials of the source.
func movedSecret(t *testing.T, creds kubeconfigCredentials) *corev1.Secret {
	t.Helper()
	value := buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, creds)
	return ownedKubeconfigSecret(t, value, cpTestStart.Add(-time.Hour), nil)
}

// withMovedStatus makes objs the target of clusterctl move: the endpoint is in the moved spec, status is empty, and
// moved is the Secret clusterctl carried along.
//
// Parameters:
//   - objs are the test objects.
//   - moved is the kubeconfig Secret.
func withMovedStatus(objs *cpObjects, moved *corev1.Secret) {
	objs.cp.Status.ClusterID = ""
	objs.cp.Spec.ControlPlaneEndpoint = cpTestEndpoint
	objs.extra = append(objs.extra, moved)
}

// expectCAForProof expects the getCACert call of the proof (IKS: cluster CA trust), answered with ca.
func (f *cpFixture) expectCAForProof(ca *testClusterCA) *gomock.Call {
	return f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: ca.pem}, nil)
}

func TestControlPlaneMoveBinding(t *testing.T) {
	t.Run("moved_secret_that_passes_the_access_review_binds_without_a_create_or_a_secret_write", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, movedSecret(t, creds)) })
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		// One lookup by the Secret's cluster-id, the CA of the proof; no create, no credential fetch. (The upgrade path read
		// of the control plane version step, once the control plane is initialized, is the fixture's.)
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectCAForProof(creds.ca))
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(Equal(cpIKSClusterID), "row 2: Known through the proof")
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(Equal(ptr.To(true)), "initialization is set again")
		g.Expect(f.kubeconfigSecret()).To(Equal(before), "a valid moved Secret is not rewritten")
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedReason)
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneAvailableReason)
		probes := prober.calls()
		g.Expect(probes).To(HaveLen(2), "the proof, then the stored kubeconfig")
		g.Expect(probes[0].server).To(Equal(cpTestServer), "the proof uses the candidate's control plane URL")
	})

	t.Run("moved_secret_with_an_expired_credential_is_ownership_not_proven_with_zero_mutations", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, movedSecret(t, creds)) })
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnauthorized, "SelfSubjectReview")
		})
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectCAForProof(creds.ca))
		before := f.kubeconfigSecret()

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(BeEmpty())
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(BeNil())
		g.Expect(f.kubeconfigSecret()).To(Equal(before), "no Secret write")
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason)
		g.Expect(condition.Message).To(ContainSubstring("(SelfSubjectReview failed (Unauthorized))"))
		g.Expect(condition.Message).To(ContainSubstring("ibmcloud ks cluster config --admin"))
	})

	t.Run("moved_secret_whose_admin_certificate_names_another_identity_is_adopted", func(t *testing.T) {
		g := NewWithT(t)
		ca := newTestClusterCA(t, cpTestStart.AddDate(9, 0, 0))
		const sourceCN = "KubeCert#<synthetic-iam-id-of-the-source-management-cluster>"
		creds := kubeconfigCredentials{ca: ca, admin: ca.issueAdmin(t, sourceCN, cpTestStart.Add(-time.Hour), cpTestStart.AddDate(2, 0, 0))}
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, movedSecret(t, creds)) })
		// The API server names the source's identity; CAPIBM acts as another one. Only the access review counts.
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			result := passing("v1.36.5+IKS")
			result.Username = sourceCN
			return result, nil
		})
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectCAForProof(ca))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(Equal(cpIKSClusterID))
		for _, condition := range cp.Status.Conditions {
			g.Expect(condition.Message).NotTo(ContainSubstring("KubeCert"), condition.Type)
		}
	})

	t.Run("moved_user_provided_secret_with_a_bearer_token_is_ownership_not_proven", func(t *testing.T) {
		g := NewWithT(t)
		userProvided := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: "dev-kubeconfig",
				Labels:      map[string]string{clusterv1.ClusterNameLabel: cpTestName},
				Annotations: map[string]string{controlplanev1.KubeconfigClusterIDAnnotation: cpIKSClusterID}},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"value": tokenKubeconfigValue(t)},
		}
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, userProvided) })
		// The lookup only: no getCACert, no admin kubeconfig, no probe.
		f.expectObserve(cpCluster("normal"))
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(BeEmpty())
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason)
		g.Expect(condition.Message).To(ContainSubstring("the proof needs a client-certificate kubeconfig (ibmcloud ks cluster config --admin)"))
		g.Expect(condition.Message).NotTo(ContainSubstring("synthetic-token"))
		g.Expect(prober.calls()).To(BeEmpty())
		g.Expect(f.kubeconfigSecret()).To(Equal(before))
	})

	// Binding row 5b in normal mode: a user-provided Secret, which CAPIBM never annotates, carries no cluster-id, so the
	// lookup goes by name and finds the cluster whose masterURL is the recorded endpoint; the proof fails on the bearer
	// token. The way out is the Secret's credential (OwnershipNotProven), never a new cluster name (ClusterNameConflict).
	t.Run("moved_user_provided_secret_without_a_cluster_id_that_fails_the_proof_is_ownership_not_proven", func(t *testing.T) {
		g := NewWithT(t)
		userProvided := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: cpTestNamespace, Name: "dev-kubeconfig",
				Labels: map[string]string{clusterv1.ClusterNameLabel: cpTestName}},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"value": tokenKubeconfigValue(t)},
		}
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, userProvided) })
		// The lookup by name only: no getCACert, no admin kubeconfig, no probe.
		f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, testResourceGroupID).Return(cpCluster("normal"), nil)
		before := f.kubeconfigSecret()

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(BeEmpty())
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason)
		g.Expect(condition.Message).To(ContainSubstring("whose masterURL matches spec.controlPlaneEndpoint, passes the candidate checks"))
		g.Expect(condition.Message).To(ContainSubstring("the proof needs a client-certificate kubeconfig (ibmcloud ks cluster config --admin)"))
		g.Expect(condition.Message).To(HaveSuffix("CAPIBM does not bind it and changes nothing in IBM Cloud. Put a fresh admin " +
			"kubeconfig of that cluster (ibmcloud ks cluster config --admin) into the kubeconfig Secret, and CAPIBM binds this " +
			"control plane to the cluster once the proof passes"))
		g.Expect(condition.Message).NotTo(ContainSubstring("synthetic-token"))
		g.Expect(prober.calls()).To(BeEmpty())
		g.Expect(f.kubeconfigSecret()).To(Equal(before))
	})

	// Binding row 7 in normal mode, the other side of row 5b: the manifests were copied instead of moved, so no kubeconfig
	// Secret exists, and the same-named cluster serves the recorded endpoint. Without a Secret the proof has nothing to
	// run on (OwnershipProofFailed, "there is no Secret"), and only BindingInput.SecretPresent tells this case from row 5b:
	// there is no credential to fix, so the answer stays ClusterNameConflict, as the clusterctl move page says, and never
	// OwnershipNotProven, whose advice would be to put a fresh admin kubeconfig into a Secret that does not exist.
	t.Run("copied_manifests_without_a_kubeconfig_secret_whose_cluster_serves_the_endpoint_stay_cluster_name_conflict", func(t *testing.T) {
		g := NewWithT(t)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			objs.cp.Status.ClusterID = ""
			objs.cp.Spec.ControlPlaneEndpoint = cpTestEndpoint
		})
		g.Expect(f.kubeconfigSecret()).To(BeNil(), "no Secret was copied")
		// The lookup by name only: no getCACert, no admin kubeconfig, no probe.
		f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, testResourceGroupID).Return(cpCluster("normal"), nil)

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(BeEmpty())
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedClusterNameConflictReason)
		g.Expect(condition.Message).To(HaveSuffix("matches spec.controlPlaneEndpoint, but the Secret's credential did not pass " +
			"the cluster-admin access review on it (there is no Secret dev-kubeconfig))"))
		g.Expect(prober.calls()).To(BeEmpty())
		g.Expect(f.kubeconfigSecret()).To(BeNil(), "no Secret is written for a cluster CAPIBM cannot prove")
	})

	t.Run("a_moved_control_plane_that_is_deleted_deletes_its_cluster_once_proven", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withMovedStatus(objs, movedSecret(t, creds))
			objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-time.Minute)))
		})
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.expectCAForProof(creds.ca), f.expectDelete(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Status.ClusterID).To(Equal(cpIKSClusterID))
	})

	// The proof of possession goes only to the URL spec.endpoints.management selects. While IBM does not report it (the
	// VPE URL is "" until the control plane is deployed and may come after masterURL, observed on IBM Cloud), the proof
	// cannot run: that is a wait (binding row 2w), not a failed review, and a new Secret is not asked for.
	waitingMessage := "the cluster-id annotation of the kubeconfig Secret names IBM cluster " + cpIKSClusterID + ", which passes " +
		"the candidate checks; CAPIBM proves that this control plane owns it with the kubeconfig Secret's credential through the " +
		"URL spec.endpoints.management selects, but IBM does not report the cluster's virtualPrivateEndpointURL yet (IBM sets it " +
		"once the control plane is deployed), so the proof has not run. CAPIBM changes nothing on the cluster and writes no kubeconfig " +
		"Secret; it runs the proof once IBM reports the URL"
	// movedVPESecret is the Secret clusterctl carries for a VirtualPrivateEndpoint control plane: its server is the VPE URL.
	movedVPESecret := func(t *testing.T, creds kubeconfigCredentials) *corev1.Secret {
		t.Helper()
		return ownedKubeconfigSecret(t, buildTestKubeconfig(t, mepVPEServer, managedkubeconfig.ClusterCA, creds), cpTestStart.Add(-time.Hour), nil)
	}
	withMovedVPE := func(objs *cpObjects, moved *corev1.Secret) {
		withMovedStatus(objs, moved)
		objs.cp.Spec.ControlPlaneEndpoint = mepVPEEndpoint
		objs.cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
	}

	t.Run("a_moved_vpe_control_plane_waits_for_the_vpe_url_before_the_proof", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedVPE(objs, movedVPESecret(t, creds)) })
		// The lookup only: no getCACert, no admin kubeconfig, no probe while the VPE URL is not reported.
		f.expectObserve(mepCluster("", mepPrivateServer))
		before := f.kubeconfigSecret()

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		cp := f.controlPlane()
		g.Expect(cp.Status.ClusterID).To(BeEmpty(), "not bound before the proof")
		condition := expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason)
		g.Expect(condition.Message).To(Equal(waitingMessage + " and binds this control plane to the cluster once it passes"))
		g.Expect(condition.Message).NotTo(ContainSubstring("ibmcloud ks cluster config"), "a new Secret would not help")
		expectCondition(g, cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition, metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason)
		g.Expect(prober.calls()).To(BeEmpty(), "the credential is never sent to masterURL instead")
		g.Expect(f.kubeconfigSecret()).To(Equal(before))

		// IBM reports the VPE URL: the proof runs against it (IKS: the cluster CA) and binds.
		f.clock.SetTime(cpTestStart.Add(time.Minute))
		prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
		gomock.InOrder(f.expectObserve(mepCluster(mepVPEServer, mepPrivateServer)), f.expectCAForProof(creds.ca))
		_, err = f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane().Status.ClusterID).To(Equal(cpIKSClusterID), "row 2: Known through the proof")
		g.Expect(mepServers(prober)[0]).To(Equal(mepVPEServer), "the proof uses the selected URL")
	})

	t.Run("a_moved_vpe_control_plane_that_is_deleted_keeps_the_finalizer_while_the_proof_waits", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withMovedVPE(objs, movedVPESecret(t, creds))
			objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-time.Minute)))
		})
		f.expectObserve(mepCluster("", mepPrivateServer)) // no DeleteCluster: gomock fails the test on one

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason)
		g.Expect(condition.Message).To(Equal(waitingMessage + ", deletes the cluster only once it passes, and keeps the finalizer " +
			"until then"))
		g.Expect(prober.calls()).To(BeEmpty())
	})

	// Binding row 5b: a moved control plane whose Secret carries no cluster-id annotation (a user-provided Secret,
	// which CAPIBM never annotates) finds the same-named cluster in its resource group with the recorded endpoint as
	// its masterURL, and the proof of possession fails: the API server does not answer (a network blip, a rule on the
	// cluster's API that still allows only the old management cluster), or it rejects the credential (401). The cluster
	// is most likely this control plane's, so no DELETE is sent and the finalizer stays; the next recheck runs the
	// proof again, and once it passes, the cluster is deleted.
	for name, reason := range map[string]workloadprobe.FailureReason{
		"unreachable":  workloadprobe.FailureUnreachable,
		"unauthorized": workloadprobe.FailureUnauthorized,
	} {
		t.Run("a_moved_control_plane_whose_endpoint_proof_fails_keeps_the_finalizer_"+name, func(t *testing.T) {
			g := NewWithT(t)
			creds := newKubeconfigCredentials(t, time.Hour)
			secret := movedSecret(t, creds)
			delete(secret.Annotations, controlplanev1.KubeconfigClusterIDAnnotation)
			f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
				withMovedStatus(objs, secret)
				objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-time.Minute)))
			})
			prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
				return workloadprobe.Result{}, probeFailure(reason, "SelfSubjectReview")
			})
			byName := f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, testResourceGroupID).Return(cpCluster("normal"), nil)
			gomock.InOrder(byName, f.expectCAForProof(creds.ca)) // no DeleteCluster: gomock fails the test on one

			_, err := f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason),
				controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
				controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason)
			g.Expect(condition.Message).To(HavePrefix("IBM cluster dev (ID " + cpIKSClusterID + ", created 2026-11-16T03:05:33+0000), " +
				"whose masterURL matches spec.controlPlaneEndpoint, passes the candidate checks, but CAPIBM cannot prove that this " +
				"control plane owns it: the Secret's credential did not pass the cluster-admin access review on it"))
			g.Expect(condition.Message).To(ContainSubstring("CAPIBM does not delete it and keeps the finalizer " +
				controlplanev1.IBMCloudManagedControlPlaneFinalizer + ". Put a fresh admin kubeconfig of that cluster"))
			g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Warning IBMClusterNotDeleted")))
			g.Expect(prober.calls()).To(HaveLen(1))

			// The next recheck proves the cluster with an answering API server, and deletes it.
			f.clock.SetTime(cpTestStart.Add(time.Hour))
			prober.setAnswer(alwaysPassing("v1.36.5+IKS"))
			byName = f.kube.EXPECT().GetCluster(gomock.Any(), cpTestName, testResourceGroupID).Return(cpCluster("normal"), nil)
			gomock.InOrder(byName, f.expectCAForProof(creds.ca), f.expectDelete(nil))
			_, err = f.reconcile()

			g.Expect(err).NotTo(HaveOccurred())
			expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		})
	}
}

// tokenKubeconfigValue is a kubeconfig whose user holds a bearer token, as a user-provided Secret may. The ownership
// proof accepts only an inline client certificate, so such a Secret never proves ownership.
// t is the test.
func tokenKubeconfigValue(t *testing.T) []byte {
	t.Helper()
	value, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"dev": {Server: cpTestServer}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"dev-admin": {Token: "synthetic-token"}},
		Contexts:       map[string]*clientcmdapi.Context{"dev": {Cluster: "dev", AuthInfo: "dev-admin"}},
		CurrentContext: "dev",
	})
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return value
}

func TestControlPlaneDeleteStoredKubeconfigProbe(t *testing.T) {
	// notVisible is the IBMClusterNotVisible message of the test cluster; it names the credentials only by the
	// description of the identity CAPIBM acts as.
	notVisible := "The credentials of the CAPIBM controller identity cannot see IBM cluster iksclusterid00000001 in resource " +
		"group " + testResourceGroupID + " of account " + cpTestAccount + ", but its kubeconfig Secret still authenticates " +
		"against it; check that the cluster is in that resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), " +
		"and the account and IAM scope of those credentials. CAPIBM keeps the finalizer " +
		"ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io and never deletes a cluster it cannot see; remove the " +
		"finalizer by hand to orphan the IBM cluster"

	for _, tc := range []struct {
		name  string
		setup func(objs *cpObjects, moved *corev1.Secret)
	}{
		{name: "trusted_ID_from_status", setup: func(objs *cpObjects, moved *corev1.Secret) {
			objs.extra = append(objs.extra, moved)
		}},
		{name: "ID_from_the_secret_with_empty_status", setup: func(objs *cpObjects, moved *corev1.Secret) {
			withMovedStatus(objs, moved)
		}},
	} {
		// The lookup by ID carries the resource group, and IBM answers 404 G0004 or A0006 alike for a cluster that is gone
		// and for one it does not find in that group: either code goes through the stored-kubeconfig check.
		for _, code := range []string{"G0004", "A0006"} {
			t.Run(tc.name+"_404_"+code+"_while_the_stored_kubeconfig_authenticates_keeps_the_finalizer", func(t *testing.T) {
				g := NewWithT(t)
				creds := newKubeconfigCredentials(t, time.Hour)
				objs := newDeletingCPObjects()
				tc.setup(objs, movedSecret(t, creds))
				f := newCPFixture(t, objs)
				prober := &kubeconfigProber{t: t, answer: alwaysPassing("v1.36.5+IKS")}
				f.r.Prober = prober
				// 404; no DeleteCluster, no lookup by name.
				f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).
					Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusNotFound, code))
				f.expectListed()

				result, err := f.reconcile()

				g.Expect(err).NotTo(HaveOccurred())
				expectRequeue(g, result, 15*time.Minute)
				condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason),
					controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
					controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason)
				g.Expect(condition.Message).To(Equal(notVisible))
				expectNoIdentityDetails(g, condition.Message) // no IAM ID, e-mail or key fingerprint
				g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster that may still exist")
				g.Expect(prober.calls()).To(HaveLen(1))
				g.Expect(prober.calls()[0].server).To(Equal(cpTestServer), "the stored kubeconfig against its stored server")
			})
		}
	}

	t.Run("a_kubeconfig_that_no_longer_authenticates_removes_the_finalizer_with_the_warning", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		f.r.Prober = &kubeconfigProber{t: t, answer: func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnauthorized, "SelfSubjectReview")
		}}
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		events := f.events()
		g.Expect(events).To(HaveLen(1))
		g.Expect(events[0]).To(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted."))
	})

	t.Run("later_poll_404_after_the_DELETE_rechecks_at_the_delete_cadence", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		objs.cp.Status.DeletionRequestTime = metav1.NewTime(cpTestStart.Add(-6 * time.Minute))
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		prober := &kubeconfigProber{t: t, answer: alwaysPassing("v1.36.5+IKS")}
		f.r.Prober = prober
		f.expectGetByID(nil)
		f.expectListed()

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason),
			controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason)
		g.Expect(condition.Message).To(HaveSuffix(". CAPIBM requested its deletion at 2026-11-16T02:59:30Z; this clears once IBM has removed its control plane"))
		// After CAPIBM's own DELETE the 404 is expected, so the deletion records no run of 404 answers.
		g.Expect(f.controlPlane().Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation))
		g.Expect(f.controlPlane().Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation))

		// The control plane is gone a minute later: the finalizer goes with the leftovers named (no same-named lookup
		// after CAPIBM's own DELETE).
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
		})
		f.clock.SetTime(cpTestStart.Add(time.Minute))
		f.expectGetByID(nil)
		f.expectListed()
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
		g.Expect(f.events()).To(HaveLen(1))
	})

	// unreachable answers every probe as an API server the management cluster cannot reach.
	unreachable := func(probedKubeconfig) (workloadprobe.Result, error) {
		return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnreachable, "SelfSubjectReview")
	}

	t.Run("an_unreachable_stored_kubeconfig_without_a_DELETE_is_checked_again_for_the_grace_period", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects() // deleting since 03:04:30, no DELETE sent
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		f.r.Prober = &kubeconfigProber{t: t, answer: unreachable}
		f.expectGetByID(nil) // no DeleteCluster, no lookup by name
		f.expectListed()

		result, err := f.reconcile()

		// A single network blip must not orphan a live cluster that the credentials cannot see.
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		condition := expectCondition(g, expectDeleting(g, f, waiting), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, waiting)
		// The grace period runs from this first check of the run (03:05:30), not from the deletionTimestamp (03:04:30).
		g.Expect(condition.Message).To(Equal("IBM answers 404 for cluster iksclusterid00000001, and its kubeconfig Secret could not be " +
			"checked against it (SelfSubjectReview failed (Unreachable)), so CAPIBM cannot yet tell a cluster that the credentials of " +
			"the CAPIBM controller identity cannot see from one that is gone; it checks again every minute until " +
			"2026-11-16T03:35:30Z and then counts the cluster as gone"))
		g.Expect(f.controlPlane().Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
			"2026-11-16T03:05:30Z"))
		g.Expect(f.controlPlane().Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation))
		g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster that may still exist")

		// The grace period has passed and the control plane never answered: a cluster deleted out of band, whose
		// finalizer goes as for row 4 proper. No reconcile ran in between, as when the controller was stopped: time
		// without a reconcile ends no series and counts, the residual risk the book's trust model names.
		f.clock.SetTime(cpTestStart.Add(30 * time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		g.Expect(f.events()).To(HaveLen(1))
	})

	t.Run("a_kubeconfig_seen_authenticating_keeps_the_finalizer_while_it_cannot_be_checked", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		prober := &kubeconfigProber{t: t, answer: alwaysPassing("v1.36.5+IKS")}
		f.r.Prober = prober
		notVisible := controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason
		f.expectGetByID(nil)
		f.expectListed()
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		annotations := expectDeleting(g, f, notVisible).Annotations
		g.Expect(annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation, "2026-11-16T03:05:30Z"))
		g.Expect(annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation,
			"2026-11-16T03:05:30Z"))

		// Long after the grace period, the API server does not answer: the cluster may still run, so the finalizer stays.
		prober.setAnswer(unreachable)
		f.clock.SetTime(cpTestStart.Add(2 * time.Hour))
		f.expectGetByID(nil)
		f.expectListed()
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, notVisible), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, notVisible)
		g.Expect(condition.Message).To(Equal(managedscope.IBMClusterNotCheckedMessage("the CAPIBM controller identity",
			cpIKSClusterID, testResourceGroupID, cpTestAccount, "SelfSubjectReview failed (Unreachable)")))
		expectNoIdentityDetails(g, condition.Message) // no IAM ID, e-mail or key fingerprint
		g.Expect(f.events()).To(BeEmpty())

		// The kubeconfig is rejected (401): it no longer authenticates, so the cluster counts as gone and the
		// finalizer goes.
		prober.setAnswer(func(probedKubeconfig) (workloadprobe.Result, error) {
			return workloadprobe.Result{}, probeFailure(workloadprobe.FailureUnauthorized, "SelfSubjectReview")
		})
		f.clock.SetTime(cpTestStart.Add(2*time.Hour + 15*time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
	})

	// The record of the run of 404 answers (ControlPlaneIBMClusterNotFoundSinceAnnotation and
	// ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation) is the deletion's memory, not the Deleting reason, which the
	// other reports of the deletion replace.
	t.Run("a_PermissionDenied_between_two_404s_does_not_erase_that_the_kubeconfig_authenticated", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		prober := &kubeconfigProber{t: t, answer: alwaysPassing("v1.36.5+IKS")}
		f.r.Prober = prober
		notVisible := controlplanev1.IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason
		f.expectGetByID(nil)
		f.expectListed()
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectDeleting(g, f, notVisible)

		// IBM refuses the account-wide listing (403): PermissionDenied replaces IBMClusterNotVisible, not the record.
		f.clock.SetTime(cpTestStart.Add(40 * time.Minute))
		f.expectGetByID(nil)
		f.kube.EXPECT().ListClusters(gomock.Any()).Return(nil, ibmError(kubernetesservice.OpListClusters, http.StatusForbidden, ""))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason)
		g.Expect(cp.Annotations).To(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation))
		g.Expect(cp.Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation),
			"a reconcile without a check ends the series of checks")

		// Past the grace period the listing works again and the API server does not answer once: the kubeconfig
		// authenticated in this run, so the finalizer stays and no LeftoverResources claims a deletion.
		prober.setAnswer(unreachable)
		f.clock.SetTime(cpTestStart.Add(45 * time.Minute))
		f.expectGetByID(nil)
		f.expectListed()
		result, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		condition := expectCondition(g, expectDeleting(g, f, notVisible), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, notVisible)
		g.Expect(condition.Message).To(Equal(managedscope.IBMClusterNotCheckedMessage("the CAPIBM controller identity",
			cpIKSClusterID, testResourceGroupID, cpTestAccount, "SelfSubjectReview failed (Unreachable)")))
		g.Expect(f.controlPlane().Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
			"2026-11-16T03:50:30Z"), "the check starts a new series")
		g.Expect(f.events()).To(BeEmpty())
	})

	// Every way a reconcile of the deletion can end without a check of the stored kubeconfig while IBM answers 404: each
	// ends the series of checks, so that DeleteLookupGracePeriod is made of consecutive checks only. Each case runs
	// one inconclusive probe, 30 minutes and more of something else, and one more inconclusive probe; counted as one
	// series, the second probe would remove the finalizer and claim the live cluster deleted.
	for _, tc := range []struct {
		name string
		// arrange expects the IBM calls of one reconcile without a check; the func it returns undoes what it changed.
		arrange func(t *testing.T, f *cpFixture) (undo func())
		// reported is the Deleting reason of that reconcile; a transient failure keeps the one before.
		reported string
		// transient is true when the reconcile returns the failure for controller-runtime's backoff.
		transient bool
	}{
		{name: "a_GetCluster_403", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason,
			arrange: func(_ *testing.T, f *cpFixture) func() {
				f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).
					Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusForbidden, ""))
				return func() {}
			}},
		{name: "a_GetCluster_401", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason,
			arrange: func(_ *testing.T, f *cpFixture) func() {
				f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).
					Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusUnauthorized, ""))
				return func() {}
			}},
		{name: "a_ListClusters_403", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason,
			arrange: func(_ *testing.T, f *cpFixture) func() {
				f.expectGetByID(nil)
				f.kube.EXPECT().ListClusters(gomock.Any()).Return(nil, ibmError(kubernetesservice.OpListClusters, http.StatusForbidden, ""))
				return func() {}
			}},
		{name: "a_listing_that_still_shows_the_cluster", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason,
			arrange: func(_ *testing.T, f *cpFixture) func() {
				f.expectGetByID(nil)
				f.expectListed(kubernetesservice.ListedCluster{ID: cpIKSClusterID, Name: cpTestName, ResourceGroupID: testResourceGroupID,
					State: "normal"})
				return func() {}
			}},
		{name: "a_missing_IBMCloudManagedCluster", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason,
			arrange: func(t *testing.T, f *cpFixture) func() {
				t.Helper()
				g := NewWithT(t)
				// The fixture's IBMCloudManagedCluster, read back from the fake API server.
				infra := newCPObjects().infra
				g.Expect(f.client.Get(context.Background(), client.ObjectKeyFromObject(infra), infra)).To(Succeed())
				g.Expect(f.client.Delete(context.Background(), infra.DeepCopy())).To(Succeed())
				return func() {
					infra.ResourceVersion = ""
					g.Expect(f.client.Create(context.Background(), infra)).To(Succeed())
				}
			}},
		{name: "a_transient_GetCluster_500", reported: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason,
			transient: true, arrange: func(_ *testing.T, f *cpFixture) func() {
				f.kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).
					Return(nil, ibmError(kubernetesservice.OpGetCluster, http.StatusInternalServerError, ""))
				return func() {}
			}},
	} {
		t.Run(tc.name+"_between_two_inconclusive_probes_starts_the_grace_period_again", func(t *testing.T) {
			g := NewWithT(t)
			creds := newKubeconfigCredentials(t, time.Hour)
			objs := newDeletingCPObjects()
			objs.extra = append(objs.extra, movedSecret(t, creds))
			f := newCPFixture(t, objs)
			prober := &kubeconfigProber{t: t, answer: unreachable}
			f.r.Prober = prober
			waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
			f.expectGetByID(nil)
			f.expectListed()
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(expectDeleting(g, f, waiting).Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:05:30Z"))

			for _, minute := range []time.Duration{1, 31} {
				f.clock.SetTime(cpTestStart.Add(minute * time.Minute))
				undo := tc.arrange(t, f)
				_, err = f.reconcile()
				undo()
				if tc.transient {
					g.Expect(err).To(HaveOccurred(), "a transient failure goes to controller-runtime's backoff")
				} else {
					g.Expect(err).NotTo(HaveOccurred())
				}
				cp := expectDeleting(g, f, tc.reported)
				g.Expect(cp.Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation),
					"no check ran at minute %d, so the series of checks ended", minute)
			}

			// 45 minutes after the first check, one more inconclusive probe: only the first check of a new series.
			f.clock.SetTime(cpTestStart.Add(45 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			result, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, time.Minute)
			condition := expectCondition(g, expectDeleting(g, f, waiting), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
				metav1.ConditionTrue, waiting)
			g.Expect(condition.Message).To(HaveSuffix("it checks again every minute until 2026-11-16T04:20:30Z and then counts " +
				"the cluster as gone"))
			g.Expect(f.controlPlane().Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:50:30Z"))
			g.Expect(prober.calls()).To(HaveLen(2))
			g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster that may still exist")

			// The new series reaches 30 minutes of checks: the cluster counts as deleted out of band.
			f.clock.SetTime(cpTestStart.Add(75 * time.Minute))
			gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			g.Expect(f.events()).To(ConsistOf(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted.")))
		})
	}

	// A pause between two inconclusive probes, through the Cluster or the control plane's own annotation. A paused
	// control plane returns from Reconcile at Cluster API's EnsurePausedCondition, before the delete flow, so no
	// reconcile of the pause can end the series of checks; the first check after the unpause starts a new one. Counted as
	// one series, the first check after an unpause at +35 would be the second probe in total and remove the finalizer
	// with LeftoverResources, as if 35 minutes of checks had passed.
	for _, tc := range []struct {
		name string
		// pause pauses (true) or unpauses (false) the test control plane.
		pause func(t *testing.T, f *cpFixture, paused bool)
	}{
		{name: "a_paused_Cluster", pause: func(t *testing.T, f *cpFixture, paused bool) {
			t.Helper()
			g := NewWithT(t)
			cluster := newCPObjects().cluster
			g.Expect(f.client.Get(context.Background(), client.ObjectKeyFromObject(cluster), cluster)).To(Succeed())
			cluster.Spec.Paused = ptr.To(paused)
			g.Expect(f.client.Update(context.Background(), cluster)).To(Succeed())
		}},
		{name: "the_paused_annotation_on_the_control_plane", pause: func(t *testing.T, f *cpFixture, paused bool) {
			t.Helper()
			g := NewWithT(t)
			cp := f.controlPlane()
			if paused {
				metav1.SetMetaDataAnnotation(&cp.ObjectMeta, clusterv1.PausedAnnotation, "")
			} else {
				delete(cp.Annotations, clusterv1.PausedAnnotation)
			}
			g.Expect(f.client.Update(context.Background(), cp)).To(Succeed())
		}},
	} {
		t.Run(tc.name+"_between_two_inconclusive_probes_starts_the_grace_period_again", func(t *testing.T) {
			g := NewWithT(t)
			creds := newKubeconfigCredentials(t, time.Hour)
			objs := newDeletingCPObjects()
			objs.extra = append(objs.extra, movedSecret(t, creds))
			f := newCPFixture(t, objs)
			prober := &kubeconfigProber{t: t, answer: unreachable}
			f.r.Prober = prober
			waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
			f.expectGetByID(nil)
			f.expectListed()
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(expectDeleting(g, f, waiting).Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:05:30Z"))

			// Paused from +1 to +35: no reconcile reaches the delete flow (gomock fails on any IBM call, the prober counts).
			tc.pause(t, f, true)
			for _, minute := range []time.Duration{1, 2, 16, 31} {
				f.clock.SetTime(cpTestStart.Add(minute * time.Minute))
				_, err = f.reconcile()
				g.Expect(err).NotTo(HaveOccurred())
			}
			cp := f.controlPlane()
			g.Expect(conditions.IsTrue(cp, clusterv1.PausedCondition)).To(BeTrue())
			g.Expect(cp.Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:05:30Z"), "a pause writes nothing but Cluster API's own condition")
			g.Expect(prober.calls()).To(HaveLen(1))

			// The unpause: one reconcile flips Paused to False and requeues, still without the delete flow.
			tc.pause(t, f, false)
			f.clock.SetTime(cpTestStart.Add(35 * time.Minute))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			f.alignPausedTransition(t, f.clock.Now())

			// The first check after the unpause is the first of a new series: 30 more minutes before the cluster counts as gone.
			f.expectGetByID(nil)
			f.expectListed()
			result, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, time.Minute)
			condition := expectCondition(g, expectDeleting(g, f, waiting), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
				metav1.ConditionTrue, waiting)
			g.Expect(condition.Message).To(HaveSuffix("it checks again every minute until 2026-11-16T04:10:30Z and then counts " +
				"the cluster as gone"))
			g.Expect(f.controlPlane().Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:40:30Z"))
			g.Expect(prober.calls()).To(HaveLen(2))
			g.Expect(f.events()).To(BeEmpty(), "no LeftoverResources for a cluster that may still exist")

			// The next check keeps the new series: the unpause lies in it.
			f.clock.SetTime(cpTestStart.Add(50 * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(expectDeleting(g, f, waiting).Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:40:30Z"))
			g.Expect(f.events()).To(BeEmpty())

			// The new series reaches 30 minutes of checks: the cluster counts as deleted out of band.
			f.clock.SetTime(cpTestStart.Add(65 * time.Minute))
			gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
			_, err = f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
			g.Expect(f.events()).To(ConsistOf(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted.")))
		})
	}

	// A Paused lastTransitionTime after the controller's clock: a leader whose clock ran ahead of this one stamped the
	// unpause, or someone edited the status. Counted at once, it lay after every new start, so every check wrote a new
	// start, each write triggered the next reconcile (the controller has no generation predicate on its own object), and
	// a cluster that is gone never lost its finalizer. Such a time is not counted until the clock passes it
	// (pausedAfter), so the checks write nothing and the series reaches 30 minutes.
	t.Run("a_Paused_time_ahead_of_the_clock_writes_nothing_and_the_grace_period_still_ends", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		prober := &kubeconfigProber{t: t, answer: unreachable}
		f.r.Prober = prober
		waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		f.expectGetByID(nil)
		f.expectListed()
		_, err := f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(expectDeleting(g, f, waiting).Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
			"2026-11-16T03:05:30Z"))
		f.alignPausedTransition(t, cpTestStart.Add(6*time.Hour))
		version := f.controlPlane().ResourceVersion

		for minute := time.Duration(1); minute < 30; minute++ {
			f.clock.SetTime(cpTestStart.Add(minute * time.Minute))
			f.expectGetByID(nil)
			f.expectListed()
			result, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			expectRequeue(g, result, time.Minute)
			cp := expectDeleting(g, f, waiting)
			g.Expect(cp.ResourceVersion).To(Equal(version), "the check at minute %d writes nothing", minute)
		}
		g.Expect(prober.calls()).To(HaveLen(30))
		g.Expect(f.events()).To(BeEmpty())

		// 30 minutes of checks after the first: the cluster counts as deleted out of band.
		f.clock.SetTime(cpTestStart.Add(30 * time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer is removed")
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Warning LeftoverResources IBM cluster iksclusterid00000001 is deleted.")))
	})

	t.Run("a_first_404_long_after_the_deletion_began_is_checked_again_for_the_grace_period_from_that_404", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		objs := newDeletingCPObjects()
		// The deletion began two hours ago (it waited for its worker pools, or in PermissionDenied) and meets its first
		// 404 now, with an API server that does not answer once.
		objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-2 * time.Hour)))
		objs.extra = append(objs.extra, movedSecret(t, creds))
		f := newCPFixture(t, objs)
		f.r.Prober = &kubeconfigProber{t: t, answer: unreachable}
		f.expectGetByID(nil)
		f.expectListed()

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, time.Minute)
		waiting := controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason
		condition := expectCondition(g, expectDeleting(g, f, waiting), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, waiting)
		g.Expect(condition.Message).To(HaveSuffix("it checks again every minute until 2026-11-16T03:35:30Z and then counts the " +
			"cluster as gone"))
		g.Expect(f.events()).To(BeEmpty())

		f.clock.SetTime(cpTestStart.Add(30 * time.Minute))
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))
		_, err = f.reconcile()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil(), "the finalizer goes once the grace period from the first 404 is over")
	})

	t.Run("a_recorded_start_this_deletion_did_not_write_is_replaced_by_the_time_of_the_check", func(t *testing.T) {
		for _, value := range []string{"yesterday", "2026-11-16T05:00:00Z", "2026-11-16T01:00:00Z"} {
			g := NewWithT(t)
			creds := newKubeconfigCredentials(t, time.Hour)
			objs := newDeletingCPObjects() // deleting since 03:04:30
			objs.cp.Annotations = map[string]string{managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation: value}
			objs.extra = append(objs.extra, movedSecret(t, creds))
			f := newCPFixture(t, objs)
			f.r.Prober = &kubeconfigProber{t: t, answer: unreachable}
			f.expectGetByID(nil)
			f.expectListed()
			_, err := f.reconcile()
			g.Expect(err).NotTo(HaveOccurred())
			cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason)
			g.Expect(cp.Annotations).To(HaveKeyWithValue(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation,
				"2026-11-16T03:05:30Z"), "value %q", value)
		}
	})

	t.Run("a_lookup_that_finds_the_cluster_ends_the_run", func(t *testing.T) {
		g := NewWithT(t)
		objs := newDeletingCPObjects()
		objs.cp.Annotations = map[string]string{
			managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation:         "2026-11-16T03:05:00Z",
			managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation: "2026-11-16T03:05:00Z",
		}
		f := newCPFixture(t, objs) // failIfCalledProber
		gomock.InOrder(f.expectGetByID(cpCluster("normal")), f.expectDelete(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		cp := expectDeleting(g, f, controlplanev1.IBMCloudManagedControlPlaneDeletingDeletionRequestedReason)
		g.Expect(cp.Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundSinceAnnotation))
		g.Expect(cp.Annotations).NotTo(HaveKey(managedscope.ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation))
	})

	t.Run("a user-provided Secret is not probed and the finalizer goes", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		userProvided := movedSecret(t, creds)
		userProvided.Type = corev1.SecretTypeOpaque
		userProvided.OwnerReferences = nil
		objs := newDeletingCPObjects()
		objs.extra = append(objs.extra, userProvided)
		f := newCPFixture(t, objs) // failIfCalledProber
		gomock.InOrder(f.expectGetByID(nil), f.expectListed(), f.expectLookupByName(nil))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(f.controlPlane()).To(BeNil())
	})

	t.Run("a_GetCACertificate_403_during_the_proof_names_the_roles_and_the_identity", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, _ := newKubeconfigFixture(t, func(objs *cpObjects) { withMovedStatus(objs, movedSecret(t, creds)) })
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).
			Return(nil, ibmError(kubernetesservice.OpGetCACertificate, http.StatusForbidden, "")))

		_, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		condition := expectCondition(g, f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition,
			metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason)
		g.Expect(condition.Message).To(ContainSubstring("the credentials of the CAPIBM controller identity need"))
		expectNoIdentityDetails(g, condition.Message)
	})

	// A deletion runs the same proof before it deletes a cluster that only the moved Secret names, so IBM can refuse
	// the CA fetch of the proof as well as the lookup or the DELETE. Such a 403 is a refused call of the deletion like
	// the others: Deleting=True PermissionDenied whose message names the call, the 15-minute recheck, and no DELETE.
	t.Run("a_GetCACertificate_403_during_the_proof_of_a_deletion_is_PermissionDenied_without_a_DELETE", func(t *testing.T) {
		g := NewWithT(t)
		creds := newKubeconfigCredentials(t, time.Hour)
		f, prober := newKubeconfigFixture(t, func(objs *cpObjects) {
			withMovedStatus(objs, movedSecret(t, creds))
			objs.cp.DeletionTimestamp = ptr.To(metav1.NewTime(cpTestStart.Add(-time.Minute)))
		})
		// No DeleteCluster expectation: gomock fails the test if the DELETE is sent.
		gomock.InOrder(f.expectObserve(cpCluster("normal")), f.kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).
			Return(nil, ibmError(kubernetesservice.OpGetCACertificate, http.StatusForbidden, "")))

		result, err := f.reconcile()

		g.Expect(err).NotTo(HaveOccurred())
		expectRequeue(g, result, 15*time.Minute)
		permissionDenied := controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason
		condition := expectCondition(g, expectDeleting(g, f, permissionDenied), controlplanev1.IBMCloudManagedControlPlaneDeletingCondition,
			metav1.ConditionTrue, permissionDenied)
		g.Expect(condition.Message).To(ContainSubstring("IBM Cloud refused fetching the CA of IBM cluster iksclusterid00000001 " +
			"for the ownership proof with HTTP 403"))
		expectNoIdentityDetails(g, condition.Message)
		g.Expect(prober.calls()).To(BeEmpty(), "nothing is probed without the CA")
	})
}

// alignPausedTransition sets the lastTransitionTime of the persisted control plane's Paused condition to at. Cluster
// API's EnsurePausedCondition stamps a flip with the wall clock (conditions.Set uses metav1.Now), while the reconciler
// of these tests runs on a fake clock that lies before it, and pausedAfter does not count a flip after the scope
// clock's now: without this, a flip in a test would not count at all. In production the flip and the checks after it
// read a controller's wall clock, which this restores for the flip that just happened. A time after the fake clock
// stands for a stamp from a clock ahead of the controller's, or an edited status.
//
// Parameters:
//   - t is the running test.
//   - at is the time of the flip on the fake clock.
func (f *cpFixture) alignPausedTransition(t *testing.T, at time.Time) {
	t.Helper()
	g := NewWithT(t)
	cp := f.controlPlane()
	aligned := false
	// conditions.Set keeps the lastTransitionTime of a condition whose status does not change, so the slice element is
	// written directly.
	for i := range cp.Status.Conditions {
		if cp.Status.Conditions[i].Type == clusterv1.PausedCondition {
			cp.Status.Conditions[i].LastTransitionTime = metav1.NewTime(at)
			aligned = true
		}
	}
	g.Expect(aligned).To(BeTrue(), "EnsurePausedCondition set the Paused condition")
	g.Expect(f.client.Status().Update(context.Background(), cp)).To(Succeed())
}

// TestControlPlaneEnvtestMove runs the target side of clusterctl move against the real API server: the control plane
// arrives with its spec (the endpoint) and without status, the kubeconfig Secret arrives with its annotations and an
// owner reference to the new control plane. One reconcile binds through the proof, sends no create, leaves the valid
// Secret as it is and initializes again. No manager runs; the Cluster is paused at cleanup so that a later envtest
// manager watching every namespace leaves the bound control plane alone.
func TestControlPlaneEnvtestMove(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "cp-move")
	cluster := createTestCluster(t, namespace, "dev", managedControlPlaneRef("dev"))
	cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
	g.Expect(testEnv.Status().Update(ctx, cluster)).To(Succeed())
	t.Cleanup(func() { pauseTestCluster(t, cluster) })
	infra := createTestInfra(t, namespace, "dev", cluster)
	infra.Status = newCPObjects().infra.Status
	g.Expect(testEnv.Status().Update(ctx, infra)).To(Succeed())
	cp := createEnvtestControlPlane(t, namespace, "dev", cluster)
	key := client.ObjectKeyFromObject(cp)
	cp.Finalizers = []string{controlplanev1.IBMCloudManagedControlPlaneFinalizer}
	cp.Spec.ControlPlaneEndpoint = cpTestEndpoint
	g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
	cp.Status.Conditions = []metav1.Condition{{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse,
		Reason: clusterv1.NotPausedReason, LastTransitionTime: metav1.NewTime(cpTestStart)}}
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())

	// clusterctl move creates the Secret with its annotations and an owner reference to the new control plane's UID.
	creds := newKubeconfigCredentials(t, time.Hour)
	value := buildTestKubeconfig(t, cpTestServer, managedkubeconfig.ClusterCA, creds)
	annotations, err := managedscope.KubeconfigSecretAnnotations(managedscope.KubeconfigAnnotationInput{ClusterID: cpIKSClusterID,
		AccountID: cpTestAccount, Info: mustInspect(t, value), FetchedAt: cpTestStart.Add(-time.Hour), CAFetchedAt: cpTestStart.Add(-time.Hour)})
	g.Expect(err).NotTo(HaveOccurred())
	moved := kubeconfig.GenerateSecretWithOwner(client.ObjectKey{Namespace: namespace, Name: "dev"}, value,
		*metav1.NewControllerRef(cp, controlplanev1.GroupVersion.WithKind("IBMCloudManagedControlPlane")))
	moved.Annotations = annotations
	g.Expect(testEnv.Create(ctx, moved)).To(Succeed())
	secretKey := client.ObjectKeyFromObject(moved)
	movedVersion := moved.ResourceVersion

	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	r := newEnvtestControlPlaneReconciler(t)
	r.Resolver, r.ClientBuilder = &recordingResolver{}, &stubClientBuilder{kubernetes: kube}
	r.Prober = &kubeconfigProber{t: t, answer: alwaysPassing("v1.36.5+IKS")}
	c := cpCluster("normal")
	gomock.InOrder(
		kube.EXPECT().GetCluster(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(c, nil),
		kube.EXPECT().GetCACertificate(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: creds.ca.pem}, nil),
		// The control plane version step of the now initialized control plane reads IBM's upgrade path (nothing to move
		// to).
		kube.EXPECT().ListControlPlaneUpgrades(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(cpNoUpgrades(), nil),
	)

	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})

	g.Expect(err).NotTo(HaveOccurred())
	persisted := getEnvtestControlPlane(t, key)
	g.Expect(persisted.Status.ClusterID).To(Equal(cpIKSClusterID), "Known through row 2, no create")
	g.Expect(persisted.Status.Initialization.ControlPlaneInitialized).To(Equal(ptr.To(true)))
	g.Expect(persisted.Status.Version).To(Equal("v1.36.5+IKS"))
	g.Expect(conditions.IsTrue(persisted, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition)).To(BeTrue())
	after := &corev1.Secret{}
	g.Expect(testEnv.GetAPIReader().Get(ctx, secretKey, after)).To(Succeed())
	g.Expect(after.ResourceVersion).To(Equal(movedVersion), "the valid moved Secret is not rewritten")
}

// TestControlPlaneEnvtestMovePool runs the pool side of the clusterctl move target against the real API server: the
// pool arrives without status, its control plane is bound again (as TestControlPlaneEnvtestMove leaves it), and the
// first observation of the existing IBM pool sets lastDisruptionTime to now, so that no disruptive call starts within
// DisruptionSettleDelay of the move (clusterctl move has no minimum pause). No manager runs; the Cluster is paused at
// cleanup so that a later envtest manager watching every namespace leaves it alone.
func TestControlPlaneEnvtestMovePool(t *testing.T) {
	t.Run("a_moved_pool_with_empty_status_sets_lastDisruptionTime_to_now", testMovedPoolStartsTheSettleDelay)
}

// testMovedPoolStartsTheSettleDelay is the case of TestControlPlaneEnvtestMovePool. t is the test.
func testMovedPoolStartsTheSettleDelay(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "cp-move-pool")
	cluster, _ := createEnvtestCreateInputs(t, namespace)
	t.Cleanup(func() { pauseTestCluster(t, cluster) })
	cp := createEnvtestControlPlane(t, namespace, "dev", cluster)
	cp.Finalizers = []string{controlplanev1.IBMCloudManagedControlPlaneFinalizer}
	cp.Spec.ControlPlaneEndpoint = cpTestEndpoint
	g.Expect(testEnv.Update(ctx, cp)).To(Succeed())
	cp.Status = controlplanev1.IBMCloudManagedControlPlaneStatus{ClusterID: cpIKSClusterID, ClusterCRN: cpTestCRN, State: "normal",
		ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
			Current: "1.36.5_1537",
		}, ExternalManagedControlPlane: ptr.To(true),
		Initialization: controlplanev1.IBMCloudManagedControlPlaneInitializationStatus{ControlPlaneInitialized: ptr.To(true)}}
	g.Expect(testEnv.Status().Update(ctx, cp)).To(Succeed())

	// The moved pool: spec and finalizer, no status but the Paused condition of its first reconcile on the target.
	poolKey := client.ObjectKey{Namespace: namespace, Name: cpTestPoolName}
	pool := &infrav1.IBMCloudManagedMachinePool{}
	g.Expect(testEnv.GetAPIReader().Get(ctx, poolKey, pool)).To(Succeed())
	pool.Finalizers = []string{infrav1.IBMCloudManagedMachinePoolFinalizer}
	g.Expect(testEnv.Update(ctx, pool)).To(Succeed())
	pool.Status.Conditions = []metav1.Condition{{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse,
		Reason: clusterv1.NotPausedReason, LastTransitionTime: metav1.NewTime(cpTestStart)}}
	g.Expect(testEnv.Status().Update(ctx, pool)).To(Succeed())
	g.Expect(pool.Status.LastDisruptionTime.IsZero()).To(BeTrue(), "clusterctl move does not carry status")

	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	ibmPool := kubernetesservice.WorkerPool{ID: cpIKSClusterID + "-pool1", Name: "default", Flavor: "bx2.4x16", SizePerZone: 1,
		Zones: []kubernetesservice.WorkerPoolZone{{ID: "us-south-1", WorkerCount: 1}, {ID: "us-south-2", WorkerCount: 1}}}
	workers := []kubernetesservice.Worker{
		{ID: "w1", PoolID: ibmPool.ID, Zone: "us-south-1", ActualState: "deployed", HealthState: "normal",
			KubeVersionActual: "1.36.5_1540", KubeVersionTarget: "1.36.5_1540"},
		{ID: "w2", PoolID: ibmPool.ID, Zone: "us-south-2", ActualState: "deployed", HealthState: "normal",
			KubeVersionActual: "1.36.5_1540", KubeVersionTarget: "1.36.5_1540"},
	}
	kube.EXPECT().ListWorkerPools(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return([]kubernetesservice.WorkerPool{ibmPool}, nil)
	kube.EXPECT().ListWorkers(gomock.Any(), cpIKSClusterID, testResourceGroupID).Return(workers, nil)
	c := uncachedClient(t)
	r := &IBMCloudManagedMachinePoolReconciler{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(100),
		Resolver: &recordingResolver{}, ClientBuilder: &stubClientBuilder{kubernetes: kube},
		ClusterCache: clustercache.NewFakeEmptyClusterCache(), Clock: clocktesting.NewFakeClock(cpTestStart)}

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: poolKey})

	g.Expect(err).NotTo(HaveOccurred())
	moved := &infrav1.IBMCloudManagedMachinePool{}
	g.Expect(testEnv.GetAPIReader().Get(ctx, poolKey, moved)).To(Succeed())
	g.Expect(moved.Status.LastDisruptionTime.Time).To(BeTemporally("==", cpTestStart), "the settle delay starts at the move")
	g.Expect(moved.Status.PoolID).To(Equal(ibmPool.ID), "the pool is found again by its name")
	g.Expect(moved.Status.Ready).To(Equal(ptr.To(true)))
}
