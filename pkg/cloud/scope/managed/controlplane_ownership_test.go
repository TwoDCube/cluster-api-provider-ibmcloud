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
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"

	. "github.com/onsi/gomega"
)

// The ownership tests cover the proof of possession of DecideBinding rows 2 and 5 (proveOwnership) and the delete
// flow's IBMClusterNotVisible message directly; the bindings and the delete flow that use them run through the
// controller tests (ibmcloudmanagedcontrolplane_move_test.go, ibmcloudmanagedcontrolplane_delete_test.go). The gomock
// client has no GetAdminKubeconfig expectation in any case: the proof never fetches a credential.

// ownershipCandidateURL is the candidate's control plane URL; the Secret's kubeconfig names another server on purpose.
const ownershipCandidateURL = "https://c111.us-south.containers.cloud.ibm.com:30101"

// ownershipFixture is a control plane scope whose kubeconfig Secret holds value, with a gomock IKS client and a
// scripted prober.
type ownershipFixture struct {
	scope   *ControlPlaneScope
	clients *controlPlaneClients
	kube    *ksmock.MockKubernetesService
	prober  *cpTestProber
}

// newOwnershipFixture returns the fixture of a control plane of distribution whose Secret has type secretType and
// value.
//
// Parameters:
//   - t is the test.
//   - distribution is spec.distribution.
//   - value is the Secret's value key; nil stores no Secret.
func newOwnershipFixture(t *testing.T, distribution controlplanev1.Distribution, value []byte) *ownershipFixture {
	t.Helper()
	g := NewWithT(t)
	kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
	prober := &cpTestProber{}
	params := newCPScopeParams(&cpScopeBuilder{kubernetes: kube})
	builder := fake.NewClientBuilder().WithScheme(cpScopeScheme(t))
	if value != nil {
		builder = builder.WithObjects(&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "dev-kubeconfig",
				Annotations: map[string]string{controlplanev1.KubeconfigClusterIDAnnotation: "iksclusterid00000001"}},
			Type: clusterv1.ClusterSecretType,
			Data: map[string][]byte{"value": value},
		})
	}
	params.Client = builder.Build()
	params.APIReader = params.Client
	params.Prober = prober
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "dev"}}
	cp := &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "dev"},
		Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: distribution}}
	scope, err := NewControlPlaneScope(params, cluster, cp, cpNoPersist)
	g.Expect(err).NotTo(HaveOccurred())
	// The proof runs after decideBinding loaded the IBMCloudManagedCluster, whose resource group goes with getCACert.
	scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{
		ResourceGroup: infrav1.ResourceGroupReference{ID: testResourceGroupID}}}
	identity := credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}
	return &ownershipFixture{scope: scope, clients: &controlPlaneClients{identity: identity, kubernetes: kube}, kube: kube, prober: prober}
}

// ownershipCandidate is the candidate cluster of the proof.
func ownershipCandidate() *kubernetesservice.Cluster {
	return &kubernetesservice.Cluster{ID: "iksclusterid00000001", ControlPlaneURL: ownershipCandidateURL}
}

// movedKubeconfig is a kubeconfig of cert whose server is not the candidate's control plane URL: the proof must ignore
// it.
// t is the test; cert is the credential and its CA.
func movedKubeconfig(t *testing.T, cert cpTestCertificate) []byte {
	t.Helper()
	value, err := managedkubeconfig.Build(managedkubeconfig.Input{ClusterName: "dev", Server: "https://forged.example.com:6443",
		Trust: managedkubeconfig.ClusterCA, CertificateAuthorityPEM: cert.caPEM, Credential: cert.credential})
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return value
}

// tokenKubeconfig is a kubeconfig whose user holds a bearer token, as a user-provided Secret may.
func tokenKubeconfig(t *testing.T) []byte {
	t.Helper()
	cfg := clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"dev": {Server: ownershipCandidateURL}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"dev-admin": {Token: "synthetic-token"}},
		Contexts:       map[string]*clientcmdapi.Context{"dev": {Cluster: "dev", AuthInfo: "dev-admin"}},
		CurrentContext: "dev",
	}
	value, err := clientcmd.Write(cfg)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return value
}

func TestProveOwnership(t *testing.T) {
	notBefore := time.Date(2026, 11, 16, 3, 40, 8, 0, time.UTC)
	cert := newCPTestCertificate(t, "KubeCert#<synthetic-iam-id-of-another-caller>", notBefore, notBefore.AddDate(2, 0, 0))
	caAnswer := &kubernetesservice.CACertificate{PEM: cert.caPEM}
	admin := workloadprobe.Result{Username: "KubeCert#<synthetic-iam-id-of-another-caller>", Groups: []string{"ibm-admins"},
		GitVersion: "v1.36.5+IKS", ClusterAdmin: true}
	tlsFailure := &workloadprobe.ProbeError{Reason: workloadprobe.FailureTLS, Step: "SelfSubjectReview", Err: errors.New("x509")}

	testCases := []struct {
		name         string
		distribution controlplanev1.Distribution
		value        []byte
		expect       func(f *ownershipFixture)
		answer       func(kubeconfig []byte) (workloadprobe.Result, error)
		wantProof    OwnershipProof
		wantFailure  string
		wantProbes   int
		wantErr      string
	}{
		{
			name: "an admin certificate of another identity proves ownership by the access review", distribution: controlplanev1.DistributionKubernetes,
			value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(caAnswer, nil)
			},
			answer: func(kubeconfig []byte) (workloadprobe.Result, error) {
				// The kubeconfig is rebuilt with the candidate's control plane URL and the getCACert CA, never the
				// Secret's server.
				info, err := managedkubeconfig.Inspect(kubeconfig)
				if err != nil || info.Server != ownershipCandidateURL || info.Trust != managedkubeconfig.ClusterCA {
					return workloadprobe.Result{}, errors.New("the proof must use the candidate's control plane URL with the cluster CA")
				}
				return admin, nil
			},
			wantProof: OwnershipProofProven, wantProbes: 1,
		},
		{
			name: "access review denied is not proof", distribution: controlplanev1.DistributionKubernetes, value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(caAnswer, nil)
			},
			answer: func([]byte) (workloadprobe.Result, error) {
				denied := admin
				denied.ClusterAdmin = false
				return denied, nil
			},
			wantProof: OwnershipProofFailed, wantFailure: "the SelfSubjectAccessReview for verb * on resource * in group * was not allowed",
			wantProbes: 1,
		},
		{
			name: "an expired credential is not proof", distribution: controlplanev1.DistributionKubernetes, value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(caAnswer, nil)
			},
			answer: func([]byte) (workloadprobe.Result, error) {
				return workloadprobe.Result{}, &workloadprobe.ProbeError{Reason: workloadprobe.FailureUnauthorized, Step: "SelfSubjectReview",
					Err: errors.New("401")}
			},
			wantProof: OwnershipProofFailed, wantFailure: "SelfSubjectReview failed (Unauthorized)", wantProbes: 1,
		},
		{
			name: "IKS cluster CA fails TLS, the system roots pass", distribution: controlplanev1.DistributionKubernetes, value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(caAnswer, nil)
			},
			answer: func(kubeconfig []byte) (workloadprobe.Result, error) {
				if info, err := managedkubeconfig.Inspect(kubeconfig); err == nil && info.Trust == managedkubeconfig.ClusterCA {
					return workloadprobe.Result{}, tlsFailure
				}
				return admin, nil
			},
			wantProof: OwnershipProofProven, wantProbes: 2,
		},
		{
			name: "ROKS proves with the system roots and fetches no CA", distribution: controlplanev1.DistributionOpenShift,
			value: movedKubeconfig(t, cert), answer: func([]byte) (workloadprobe.Result, error) { return admin, nil },
			wantProof: OwnershipProofProven, wantProbes: 1,
		},
		{
			name: "no trust mode verifies", distribution: controlplanev1.DistributionOpenShift, value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(caAnswer, nil)
			},
			answer:    func([]byte) (workloadprobe.Result, error) { return workloadprobe.Result{}, tlsFailure },
			wantProof: OwnershipProofFailed, wantProbes: 2,
			wantFailure: "the server certificate of " + ownershipCandidateURL + " did not verify with the cluster CA or the system roots",
		},
		{
			name: "a bearer token cannot be proven and nothing is called", distribution: controlplanev1.DistributionKubernetes,
			value: tokenKubeconfig(t), wantProof: OwnershipProofFailed,
			wantFailure: "the Secret's kubeconfig user holds no inline client certificate and key; a bearer token, an exec plugin or an " +
				"auth-provider cannot be rebuilt for the cluster's control plane URL, so the proof needs a client-certificate kubeconfig " +
				"(ibmcloud ks cluster config --admin)",
		},
		{
			name: "a value that is not a kubeconfig", distribution: controlplanev1.DistributionKubernetes, value: []byte("{"),
			wantProof: OwnershipProofFailed, wantFailure: "the Secret's value is not a kubeconfig whose current context names a user",
		},
		{
			name: "no Secret", distribution: controlplanev1.DistributionKubernetes, wantProof: OwnershipProofFailed,
			wantFailure: "there is no Secret dev-kubeconfig",
		},
		{
			name: "getCACert fails", distribution: controlplanev1.DistributionKubernetes, value: movedKubeconfig(t, cert),
			expect: func(f *ownershipFixture) {
				f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).
					Return(nil, &kubernetesservice.APIError{Operation: kubernetesservice.OpGetCACertificate, StatusCode: http.StatusBadGateway})
			},
			wantErr: "fetching the CA of IBM cluster iksclusterid00000001 for the ownership proof",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newOwnershipFixture(t, tc.distribution, tc.value)
			if tc.expect != nil {
				tc.expect(f)
			}
			f.prober.answer = tc.answer

			proof, failure, err := f.scope.proveOwnership(context.Background(), f.clients, ownershipCandidate())

			if tc.wantErr != "" {
				var callErr *controlPlaneCallError
				g.Expect(errors.As(err, &callErr)).To(BeTrue())
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(proof).To(Equal(tc.wantProof))
			g.Expect(failure).To(Equal(tc.wantFailure))
			g.Expect(f.prober.probed).To(HaveLen(tc.wantProbes))
			g.Expect(failure).NotTo(ContainSubstring("KubeCert"), "the user name never reaches a message")
		})
	}
}

func TestIBMClusterNotVisibleMessage(t *testing.T) {
	testCases := []struct {
		name    string
		account string
		want    string
	}{
		{name: "names the identity by its description, the resource group and the recorded account",
			account: "a1b2c3d4e5f60718293a4b5c6d7e8f90",
			want: "The credentials of the CAPIBM controller identity cannot see IBM cluster iksclusterid00000001 in resource group " +
				testResourceGroupID + " of account a1b2c3d4e5f60718293a4b5c6d7e8f90, but its kubeconfig Secret still authenticates " +
				"against it; check that the cluster is in that resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), " +
				"and the account and IAM scope of those credentials. CAPIBM keeps the finalizer " +
				"ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io and never deletes a cluster it cannot see; remove the " +
				"finalizer by hand to orphan the IBM cluster"},
		{name: "without a recorded account", want: "The credentials of the CAPIBM controller identity cannot see IBM cluster " +
			"iksclusterid00000001 in resource group " + testResourceGroupID + " of its IBM Cloud account, but its kubeconfig " +
			"Secret still authenticates against it; check that the cluster is in that resource group (spec.resourceGroup.id of " +
			"the IBMCloudManagedCluster), and the account and IAM scope of those credentials. CAPIBM keeps the finalizer " +
			"ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io and never deletes a cluster it cannot see; remove the " +
			"finalizer by hand to orphan the IBM cluster"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := IBMClusterNotVisibleMessage(credentials.ControllerDescription, "iksclusterid00000001", testResourceGroupID, tc.account)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got).NotTo(MatchRegexp(`(?i)ibmid-|iam-serviceid-|@|KubeCert`), "no IAM ID, e-mail or certificate subject")
		})
	}
}

func TestIBMClusterNotCheckedMessage(t *testing.T) {
	g := NewWithT(t)
	got := IBMClusterNotCheckedMessage(credentials.ControllerDescription, "iksclusterid00000001", testResourceGroupID,
		"a1b2c3d4e5f60718293a4b5c6d7e8f90", "SelfSubjectReview failed (Unreachable)")
	g.Expect(got).To(Equal("The credentials of the CAPIBM controller identity cannot see IBM cluster iksclusterid00000001 in resource " +
		"group " + testResourceGroupID + " of account a1b2c3d4e5f60718293a4b5c6d7e8f90; its kubeconfig Secret authenticated " +
		"against it before but cannot be checked now (SelfSubjectReview failed (Unreachable)); check that the cluster is in " +
		"that resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), and the account and IAM scope of those " +
		"credentials. CAPIBM keeps the finalizer ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io and never deletes a " +
		"cluster it cannot see; remove the finalizer by hand to orphan the IBM cluster"))
	g.Expect(got).NotTo(MatchRegexp(`(?i)ibmid-|iam-serviceid-|@|KubeCert`), "a credential message names no IAM ID, e-mail address or certificate subject")
	g.Expect(IBMClusterNotCheckedMessage(credentials.ControllerDescription, "c1", "rg", "", "x")).To(ContainSubstring(" in resource group rg of its IBM Cloud account;"))
}

func TestDecideNotFoundProbe(t *testing.T) {
	testCases := []struct {
		name            string
		failure         workloadprobe.FailureReason
		deleteRequested bool
		seen            bool
		withinGrace     bool
		want            NotFoundProbeVerdict
	}{
		{name: "a 401 means the kubeconfig no longer authenticates", failure: workloadprobe.FailureUnauthorized, seen: true,
			withinGrace: true, want: NotFoundProbeGone},
		{name: "a server certificate that no longer verifies", failure: workloadprobe.FailureTLS, withinGrace: true, want: NotFoundProbeGone},
		{name: "a value that is not a kubeconfig", failure: workloadprobe.FailureInvalidKubeconfig, withinGrace: true, want: NotFoundProbeGone},
		{name: "unreachable within the grace period is checked again", failure: workloadprobe.FailureUnreachable, withinGrace: true,
			want: NotFoundProbeRecheck},
		{name: "a 5xx or 429 of the API server within the grace period is checked again", failure: workloadprobe.FailureOther,
			withinGrace: true, want: NotFoundProbeRecheck},
		{name: "unreachable after the grace period without an earlier authentication", failure: workloadprobe.FailureUnreachable,
			want: NotFoundProbeGone},
		{name: "unreachable after the kubeconfig authenticated in the run keeps the finalizer past the grace period",
			failure: workloadprobe.FailureUnreachable, seen: true, want: NotFoundProbeStillNotVisible},
		{name: "a 5xx or 429 after the kubeconfig authenticated in the run keeps the finalizer past the grace period",
			failure: workloadprobe.FailureOther, seen: true, want: NotFoundProbeStillNotVisible},
		{name: "unreachable after CAPIBM's own DELETE is the expected sign of a removed control plane", failure: workloadprobe.FailureUnreachable,
			deleteRequested: true, seen: true, withinGrace: true, want: NotFoundProbeGone},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(DecideNotFoundProbe(tc.failure, tc.deleteRequested, tc.seen, tc.withinGrace)).To(Equal(tc.want))
		})
	}
}

// TestControlPlaneNotFoundAnnotations pins the keys of the delete flow's record of a run of 404 answers: they persist on
// IBMCloudManagedControlPlanes across controller versions, and the book names them.
func TestControlPlaneNotFoundAnnotations(t *testing.T) {
	g := NewWithT(t)
	g.Expect(ControlPlaneIBMClusterNotFoundSinceAnnotation).To(Equal(
		"ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-since"))
	g.Expect(ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation).To(Equal(
		"ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-kubeconfig-authenticated-at"))
}

// TestEndNotFoundSeriesUnlessChecked pins what a deletion reconcile leaves of the record of a run of 404 answers: a
// reconcile that checked the stored kubeconfig keeps the start of its series of checks, and any other one removes it
// and only it, so that the next check starts the grace period again while the authenticated record and every other
// annotation stay.
func TestEndNotFoundSeriesUnlessChecked(t *testing.T) {
	record := func() map[string]string {
		return map[string]string{
			ControlPlaneIBMClusterNotFoundSinceAnnotation:         "2026-11-16T03:05:30Z",
			ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation: "2026-11-16T03:05:30Z",
			"example.com/other": "kept",
		}
	}
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		checked     bool
		want        map[string]string
	}{
		{name: "a reconcile that checked keeps the series", annotations: record(), checked: true, want: record()},
		{name: "a reconcile without a check ends the series", annotations: record(), want: map[string]string{
			ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation: "2026-11-16T03:05:30Z",
			"example.com/other": "kept",
		}},
		{name: "no annotations at all", annotations: nil, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations}}
			s := &ControlPlaneScope{ControlPlane: cp, notFoundChecked: tc.checked}
			s.endNotFoundSeriesUnlessChecked()
			NewWithT(t).Expect(cp.Annotations).To(Equal(tc.want))
		})
	}
}

// TestPausedAfter pins how a pause is told from the Paused condition alone: only a change of that condition after the
// start of the series and not after the scope clock's now counts. A change in the same second as the start does not
// count, and one in the same second as now does (both times are kept to the second). A change after now (a stamp from
// a clock ahead of this one, or an edited status) does not count yet, so that it cannot start the series again at
// every check.
func TestPausedAfter(t *testing.T) {
	start := time.Date(2026, 11, 16, 3, 5, 30, 0, time.UTC)
	// The check runs 40 minutes after the start, half a second into that second; the condition's time is truncated.
	now := start.Add(40*time.Minute + 500*time.Millisecond)
	paused := func(status metav1.ConditionStatus, at time.Time) *controlplanev1.IBMCloudManagedControlPlane {
		return &controlplanev1.IBMCloudManagedControlPlane{Status: controlplanev1.IBMCloudManagedControlPlaneStatus{
			Conditions: []metav1.Condition{{Type: clusterv1.PausedCondition, Status: status, Reason: clusterv1.NotPausedReason,
				LastTransitionTime: metav1.NewTime(at)}}}}
	}
	for _, tc := range []struct {
		name string
		cp   *controlplanev1.IBMCloudManagedControlPlane
		want bool
	}{
		{name: "no Paused condition (a scope test object) is not a pause", cp: &controlplanev1.IBMCloudManagedControlPlane{}},
		{name: "not paused since before the series", cp: paused(metav1.ConditionFalse, start.Add(-time.Hour))},
		{name: "the condition changed in the second the series began", cp: paused(metav1.ConditionFalse, start)},
		{name: "unpaused one second after the series began", cp: paused(metav1.ConditionFalse, start.Add(time.Second)), want: true},
		{name: "unpaused 34 minutes after the series began", cp: paused(metav1.ConditionFalse, start.Add(34*time.Minute)), want: true},
		{name: "unpaused in the second of the check", cp: paused(metav1.ConditionFalse, now.Truncate(time.Second)), want: true},
		{name: "a flip stamped one second after the check (a clock ahead of this one) does not count yet",
			cp: paused(metav1.ConditionFalse, now.Truncate(time.Second).Add(time.Second))},
		{name: "a time hours after the check (an edited status) does not count yet", cp: paused(metav1.ConditionFalse, now.Add(6*time.Hour))},
		{name: "another condition's change is not a pause", cp: &controlplanev1.IBMCloudManagedControlPlane{
			Status: controlplanev1.IBMCloudManagedControlPlaneStatus{Conditions: []metav1.Condition{{
				Type: controlplanev1.IBMCloudManagedControlPlaneDeletingCondition, Status: metav1.ConditionTrue,
				Reason:             controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason,
				LastTransitionTime: metav1.NewTime(start.Add(time.Hour)),
			}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(pausedAfter(tc.cp, start, now)).To(Equal(tc.want))
		})
	}
}

// TestCPNotFoundSinceStartsAgainAfterAPause pins that the first check after a pause starts a new series of checks, so
// that the time of the pause, in which no reconcile ran CAPIBM code, never counts towards DeleteLookupGracePeriod, that
// the authenticated record survives the pause, and that the next check keeps the new start.
func TestCPNotFoundSinceStartsAgainAfterAPause(t *testing.T) {
	g := NewWithT(t)
	deleted := time.Date(2026, 11, 16, 3, 4, 30, 0, time.UTC)
	unpaused := time.Date(2026, 11, 16, 3, 40, 30, 0, time.UTC)
	cp := &controlplanev1.IBMCloudManagedControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			DeletionTimestamp: &metav1.Time{Time: deleted},
			Annotations: map[string]string{
				ControlPlaneIBMClusterNotFoundSinceAnnotation:         "2026-11-16T03:05:30Z",
				ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation: "2026-11-16T03:05:31Z",
			},
		},
		Status: controlplanev1.IBMCloudManagedControlPlaneStatus{Conditions: []metav1.Condition{{
			Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse, Reason: clusterv1.NotPausedReason,
			LastTransitionTime: metav1.NewTime(unpaused),
		}}},
	}
	s := &ControlPlaneScope{ControlPlane: cp}

	g.Expect(s.cpNotFoundSince(unpaused)).To(Equal(unpaused), "the first check after the unpause starts a new series")
	g.Expect(cp.Annotations).To(HaveKeyWithValue(ControlPlaneIBMClusterNotFoundSinceAnnotation, "2026-11-16T03:40:30Z"))
	g.Expect(cp.Annotations).To(HaveKeyWithValue(ControlPlaneIBMClusterNotFoundAuthenticatedAnnotation, "2026-11-16T03:05:31Z"),
		"a pause never erases that the kubeconfig authenticated")

	next := unpaused.Add(time.Minute)
	g.Expect(s.cpNotFoundSince(next)).To(Equal(unpaused), "the next check keeps the new series")
	g.Expect(cp.Annotations).To(HaveKeyWithValue(ControlPlaneIBMClusterNotFoundSinceAnnotation, "2026-11-16T03:40:30Z"))
}

// TestCPNotFoundSinceCountsAPauseOnceTheClockPassesIt pins that a Paused lastTransitionTime after the scope clock's
// now (a leader whose clock ran ahead of this one, or an edited status) starts the series again at most once. Counted
// at once, such a time lay after every new start, so every check wrote a new start, each write triggered the next
// reconcile, and the series never aged. Now it is not counted until the clock passes it: the series keeps its start
// until then, starts again once when the clock passes the time, and keeps that start afterwards. The checks run once a
// minute, as IntervalDelete schedules them.
func TestCPNotFoundSinceCountsAPauseOnceTheClockPassesIt(t *testing.T) {
	deleted := time.Date(2026, 11, 16, 3, 4, 30, 0, time.UTC)
	start := time.Date(2026, 11, 16, 3, 5, 30, 0, time.UTC)
	for _, tc := range []struct {
		name string
		// changed is the Paused condition's lastTransitionTime.
		changed time.Time
		// minutes is the number of checks, one a minute after start.
		minutes    int
		wantWrites int
		wantStart  string
	}{
		{name: "an unpause stamped 10 seconds ahead of this clock (a leader change)",
			changed: start.Add(35*time.Minute + 10*time.Second), minutes: 60, wantWrites: 1, wantStart: "2026-11-16T03:41:30Z"},
		{name: "a time two hours ahead (an edited status) that the clock passes",
			changed: start.Add(2 * time.Hour), minutes: 150, wantWrites: 1, wantStart: "2026-11-16T05:05:30Z"},
		{name: "a time six hours ahead that the deletion never reaches",
			changed: start.Add(6 * time.Hour), minutes: 60, wantStart: "2026-11-16T03:05:30Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := &controlplanev1.IBMCloudManagedControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					DeletionTimestamp: &metav1.Time{Time: deleted},
					Annotations:       map[string]string{ControlPlaneIBMClusterNotFoundSinceAnnotation: bindingTime(start)},
				},
				Status: controlplanev1.IBMCloudManagedControlPlaneStatus{Conditions: []metav1.Condition{{
					Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse, Reason: clusterv1.NotPausedReason,
					LastTransitionTime: metav1.NewTime(tc.changed),
				}}},
			}
			s := &ControlPlaneScope{ControlPlane: cp}
			writes := 0
			for minute := 1; minute <= tc.minutes; minute++ {
				before := cp.Annotations[ControlPlaneIBMClusterNotFoundSinceAnnotation]
				s.cpNotFoundSince(start.Add(time.Duration(minute) * time.Minute))
				if cp.Annotations[ControlPlaneIBMClusterNotFoundSinceAnnotation] != before {
					writes++
				}
			}
			g.Expect(writes).To(Equal(tc.wantWrites), "writes of the start in %d checks", tc.minutes)
			g.Expect(cp.Annotations).To(HaveKeyWithValue(ControlPlaneIBMClusterNotFoundSinceAnnotation, tc.wantStart))
		})
	}
}

func TestRecordedAccount(t *testing.T) {
	for _, tc := range []struct {
		name, value, want string
	}{
		{name: "an account ID", value: "a1b2c3d4e5f60718293a4b5c6d7e8f90", want: "a1b2c3d4e5f60718293a4b5c6d7e8f90"},
		{name: "absent"},
		{name: "a forged value with separators is not quoted", value: "x; delete everything"},
		{name: "the longest value quoted", value: strings.Repeat("a", maxRecordedAccountLength), want: strings.Repeat("a", maxRecordedAccountLength)},
		// A long alphanumeric value would push the Deleting message past the CRD's 32768-character limit on a condition
		// message, and every status patch of the deleting control plane would fail.
		{name: "a forged value longer than any account ID is not quoted", value: strings.Repeat("a", 40000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{KubeconfigAccountIDAnnotation: tc.value}}}
			NewWithT(t).Expect(recordedAccount(s)).To(Equal(tc.want))
		})
	}
}

func TestStoredKubeconfigFor(t *testing.T) {
	cp := &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}
	owned := func(clusterID string, value []byte, secretType corev1.SecretType) *corev1.Secret {
		return &corev1.Secret{Type: secretType, Data: map[string][]byte{"value": value},
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{controlplanev1.KubeconfigClusterIDAnnotation: clusterID}}}
	}
	for _, tc := range []struct {
		name      string
		secret    *corev1.Secret
		clusterID string
		want      bool
	}{
		{name: "CAPIBM owned for the known ID", secret: owned("c1", []byte("x"), clusterv1.ClusterSecretType), clusterID: "c1", want: true},
		{name: "recorded for another cluster", secret: owned("c2", []byte("x"), clusterv1.ClusterSecretType), clusterID: "c1"},
		{name: "user-provided", secret: owned("c1", []byte("x"), corev1.SecretTypeOpaque), clusterID: "c1"},
		{name: "no value", secret: owned("c1", nil, clusterv1.ClusterSecretType), clusterID: "c1"},
		{name: "no known ID", secret: owned("", []byte("x"), clusterv1.ClusterSecretType)},
		{name: "no Secret", clusterID: "c1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(storedKubeconfigFor(tc.secret, cp, tc.clusterID)).To(Equal(tc.want))
		})
	}
}

func TestProveOwnershipNeedsAUsableControlPlaneURL(t *testing.T) {
	g := NewWithT(t)
	notBefore := time.Date(2026, 11, 16, 3, 40, 8, 0, time.UTC)
	f := newOwnershipFixture(t, controlplanev1.DistributionKubernetes,
		movedKubeconfig(t, newCPTestCertificate(t, "KubeCert#<synthetic-iam-id>", notBefore, notBefore.AddDate(2, 0, 0))))
	candidate := ownershipCandidate()
	candidate.ControlPlaneURL = "http://c111.us-south.containers.cloud.ibm.com:30101"

	proof, failure, err := f.scope.proveOwnership(context.Background(), f.clients, candidate)

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(proof).To(Equal(OwnershipProofFailed))
	g.Expect(failure).To(Equal("IBM reports no control plane URL of the cluster that CAPIBM can use"))
	g.Expect(f.prober.probed).To(BeEmpty(), "the credential is never sent to a URL that is not IBM's https control plane")
	g.Expect(controlPlaneURLProblemText(nil)).To(BeEmpty())
}

// TestProveOwnershipThroughTheManagementEndpoint proves possession through the endpoint spec.endpoints.management
// selects, with that endpoint's trust first: the credential is sent only to that URL of the candidate, never to its
// masterURL, which the management cluster may not reach.
func TestProveOwnershipThroughTheManagementEndpoint(t *testing.T) {
	notBefore := time.Date(2026, 11, 16, 3, 40, 8, 0, time.UTC)
	cert := newCPTestCertificate(t, "KubeCert#<synthetic-iam-id>", notBefore, notBefore.AddDate(2, 0, 0))
	admin := workloadprobe.Result{Username: "KubeCert#<synthetic-iam-id>", Groups: []string{"ibm-admins"}, GitVersion: "v1.34.9", ClusterAdmin: true}
	const (
		privateURL = "https://c111.private.us-south.containers.cloud.ibm.com:30101"
		vpeURL     = "https://iksclusterid00000001.vpe.private.us-south.containers.cloud.ibm.com:30101"
	)
	candidate := func() *kubernetesservice.Cluster {
		c := ownershipCandidate()
		c.PrivateServiceEndpointURL, c.VirtualPrivateEndpointURL = privateURL, vpeURL
		return c
	}

	t.Run("ROKS Private: the private service endpoint with the cluster CA first", func(t *testing.T) {
		g := NewWithT(t)
		f := newOwnershipFixture(t, controlplanev1.DistributionOpenShift, movedKubeconfig(t, cert))
		f.scope.ControlPlane.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
		f.kube.EXPECT().GetCACertificate(gomock.Any(), "iksclusterid00000001", testResourceGroupID).Return(&kubernetesservice.CACertificate{PEM: cert.caPEM}, nil)
		f.prober.answer = func(kubeconfig []byte) (workloadprobe.Result, error) {
			info, err := managedkubeconfig.Inspect(kubeconfig)
			if err != nil || info.Server != privateURL || info.Trust != managedkubeconfig.ClusterCA {
				return workloadprobe.Result{}, errors.New("the proof must use the private service endpoint with the cluster CA")
			}
			return admin, nil
		}

		proof, failure, err := f.scope.proveOwnership(context.Background(), f.clients, candidate())

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(proof).To(Equal(OwnershipProofProven), failure)
		g.Expect(f.prober.probed).To(HaveLen(1))
	})

	t.Run("ROKS VPE: the VPE URL with the system roots, no CA fetched", func(t *testing.T) {
		g := NewWithT(t)
		f := newOwnershipFixture(t, controlplanev1.DistributionOpenShift, movedKubeconfig(t, cert))
		f.scope.ControlPlane.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
		f.prober.answer = func(kubeconfig []byte) (workloadprobe.Result, error) {
			info, err := managedkubeconfig.Inspect(kubeconfig)
			if err != nil || info.Server != vpeURL || info.Trust != managedkubeconfig.SystemRoots {
				return workloadprobe.Result{}, errors.New("the proof must use the VPE URL with the system roots")
			}
			return admin, nil
		}

		proof, _, err := f.scope.proveOwnership(context.Background(), f.clients, candidate())

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(proof).To(Equal(OwnershipProofProven))
		g.Expect(f.prober.probed).To(HaveLen(1))
	})

	// In ca-mon IBM names one per-cluster host for the private service endpoint and the VPE, so the proof tries the trust
	// of that host first whichever endpoint selected it: the system roots, without a getCACert call that a ClusterCA
	// first try would depend on (observed URLs of 2026-11-26; the certificate of that host is not yet verified).
	t.Run("ROKS Private on a per-cluster private host: the system roots, no CA fetched", func(t *testing.T) {
		g := NewWithT(t)
		const caMonPrivate = "https://roksclusterid0000002.api.private.ca-mon.containers.cloud.ibm.com:443"
		f := newOwnershipFixture(t, controlplanev1.DistributionOpenShift, movedKubeconfig(t, cert))
		f.scope.ControlPlane.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
		f.prober.answer = func(kubeconfig []byte) (workloadprobe.Result, error) {
			info, err := managedkubeconfig.Inspect(kubeconfig)
			if err != nil || info.Server != caMonPrivate || info.Trust != managedkubeconfig.SystemRoots {
				return workloadprobe.Result{}, errors.New("the proof must use the per-cluster private host with the system roots")
			}
			return admin, nil
		}
		c := candidate()
		c.PrivateServiceEndpointURL, c.VirtualPrivateEndpointURL = caMonPrivate, caMonPrivate

		proof, failure, err := f.scope.proveOwnership(context.Background(), f.clients, c)

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(proof).To(Equal(OwnershipProofProven), failure)
		g.Expect(f.prober.probed).To(HaveLen(1))
	})

	// A Private or VPE URL that IBM has not reported yet is a wait, not a failed proof: no review ran, and a new Secret
	// would not help (the binding's rows 2w and 5w).
	for _, tc := range []struct {
		name       string
		management controlplanev1.ManagementEndpoint
		clear      func(c *kubernetesservice.Cluster)
		want       string
	}{
		{name: "a VPE URL IBM has not reported yet is waited for, and nothing is probed",
			management: controlplanev1.ManagementEndpointVirtualPrivateEndpoint,
			clear:      func(c *kubernetesservice.Cluster) { c.VirtualPrivateEndpointURL = "" },
			want:       "IBM does not report the cluster's virtualPrivateEndpointURL yet (IBM sets it once the control plane is deployed)"},
		{name: "a private service endpoint URL IBM has not reported yet is waited for, and nothing is probed",
			management: controlplanev1.ManagementEndpointPrivate,
			clear:      func(c *kubernetesservice.Cluster) { c.PrivateServiceEndpointURL = "" },
			want:       "IBM does not report the cluster's privateServiceEndpointURL yet (IBM sets it once the control plane is deployed)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newOwnershipFixture(t, controlplanev1.DistributionKubernetes, movedKubeconfig(t, cert))
			f.scope.ControlPlane.Spec.Endpoints.Management = tc.management
			c := candidate()
			tc.clear(c)

			proof, waitsFor, err := f.scope.proveOwnership(context.Background(), f.clients, c)

			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(proof).To(Equal(OwnershipProofWaiting))
			g.Expect(waitsFor).To(Equal(tc.want))
			g.Expect(f.prober.probed).To(BeEmpty(), "the credential is never sent to another URL instead")
		})
	}

	// Default keeps the failed proof for an empty masterURL, as before the management endpoint existed: a Secret to
	// prove exists only for a cluster whose control plane was deployed.
	t.Run("an empty masterURL with Default is still a failed proof", func(t *testing.T) {
		g := NewWithT(t)
		f := newOwnershipFixture(t, controlplanev1.DistributionKubernetes, movedKubeconfig(t, cert))
		c := candidate()
		c.ControlPlaneURL = ""

		proof, failure, err := f.scope.proveOwnership(context.Background(), f.clients, c)

		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(proof).To(Equal(OwnershipProofFailed))
		g.Expect(failure).To(Equal("IBM reports no control plane URL of the cluster that CAPIBM can use"))
		g.Expect(f.prober.probed).To(BeEmpty())
	})
}

// TestProofURLWait pins which ManagementServerURL errors make the proof wait: only a Private or VPE URL IBM has not
// reported yet.
func TestProofURLWait(t *testing.T) {
	g := NewWithT(t)
	g.Expect(proofURLWait(nil)).To(BeEmpty())
	g.Expect(proofURLWait(errors.New("IBM masterURL uses scheme http"))).To(BeEmpty())
	g.Expect(proofURLWait(&ManagementURLNotReportedError{ClusterID: "c1", Field: "masterURL"})).To(BeEmpty())
	g.Expect(proofURLWait(fmt.Errorf("wrapped: %w", &ManagementURLNotReportedError{ClusterID: "c1", Field: "virtualPrivateEndpointURL"}))).
		To(Equal("IBM does not report the cluster's virtualPrivateEndpointURL yet (IBM sets it once the control plane is deployed)"))
}
