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
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// The delete-flow unit tests lock the texts an operator acts on (the LeftoverResources event, the pool list of
// WaitingForWorkersDeletion) and the rule that no IBM error is ever Terminal in the delete flow. The flow itself is
// tested through the controller (internal/controllers/managed).

func TestLeftoverResourcesMessage(t *testing.T) {
	retain, deleteStorage := kubernetesservice.RetainPersistentStorage, kubernetesservice.DeletePersistentStorage
	iks := func(storage kubernetesservice.PersistentStorage) kubernetesservice.DeleteClusterOptions {
		return kubernetesservice.DeleteClusterOptions{PersistentStorage: storage}
	}
	roks := func(storage kubernetesservice.PersistentStorage, bucket kubernetesservice.RegistryBucket) kubernetesservice.DeleteClusterOptions {
		return kubernetesservice.DeleteClusterOptions{PersistentStorage: storage, RegistryBucket: bucket}
	}
	// failedIKS and failedROKS end every message about a DELETE that CAPIBM sent: status.deletionRequestTime is also
	// kept when IBM refused that DELETE, so the message names only what CAPIBM asked for. For a control plane that names
	// a registry bucket (the ROKS cases) it names the bucket by the pattern IBM was observed to use, so the user finds it.
	const storageKinds = "such as VPC Block volumes, VPC File shares and VPC Block snapshots"
	const failedIKS = ". If that DELETE failed, or the cluster was deleted elsewhere, whoever deleted it decided what " +
		"happened to the storage of its persistent volumes, " + storageKinds
	const roksBucketDecided = ", and to the registry bucket roks-iksclusterid00000001-* in the Cloud Object Storage instance"
	const failedROKS = failedIKS + roksBucketDecided
	// choiceBucketDecided, choiceDeleteBucket, choiceRetainBucket, choiceExplicitFalseBucket and choiceUnknown are the
	// registry bucket sentences of a control plane that names only a registry bucket choice and no Cloud Object Storage
	// instance: CAPIBM does not know whether IBM created a bucket for the cluster, so they name the choice the DELETE
	// carried and claim neither a bucket nor an instance; choiceUnknown says what IBM does today.
	const choiceBucketDecided = ", and to any registry bucket IBM created for the cluster"
	const failedChoice = failedIKS + choiceBucketDecided
	const choiceDeleteBucket = ". It asked IBM to delete the cluster's registry bucket, if IBM created one, with the images " +
		"in it and the bucket's service key (spec.deletion.registryBucket Delete, deleteOpenShiftRegistryCOSBucket=true)"
	const choiceRetainBucket = ". It did not ask IBM to delete a registry bucket of the cluster (spec.deletion.registryBucket " +
		"Retain, also when omitted, sends no deleteOpenShiftRegistryCOSBucket)"
	const choiceExplicitFalseBucket = ". It asked IBM to keep any registry bucket of the cluster (spec.deletion.registryBucket " +
		"Retain, also when omitted; deleteOpenShiftRegistryCOSBucket=false)"
	const choiceUnknown = "; the control plane names no Cloud Object Storage instance (spec.imageRegistry), so CAPIBM does " +
		"not know whether IBM created a registry bucket for the cluster: IBM creates none for an IKS cluster today, and " +
		"names the bucket of a ROKS cluster roks-iksclusterid00000001-* in the instance the cluster was created with"
	// retainBucket, explicitFalseBucket and deleteBucket are the registry bucket sentences of a ROKS DELETE. Each says
	// only what CAPIBM asked for: when IBM deletes the bucket is not verified and IBM may have refused the DELETE, so a
	// kept bucket is named on the condition that IBM keeps it. retainBucket is Retain as CAPIBM sends it, without the
	// parameter (IBM's default); explicitFalseBucket is the explicit false, the IBM Cloud CLI's form of that default,
	// which RegistryBucketOnDelete does not send.
	const keptBucket = "a bucket IBM keeps stays in the Cloud Object Storage instance with the registry's images until you " +
		"delete it"
	const retainBucket = ". It did not ask IBM to delete the registry bucket roks-iksclusterid00000001-* " +
		"(spec.deletion.registryBucket Retain, also when omitted, sends no deleteOpenShiftRegistryCOSBucket): " + keptBucket
	const explicitFalseBucket = ". It asked IBM to keep the registry bucket roks-iksclusterid00000001-* " +
		"(spec.deletion.registryBucket Retain, also when omitted; deleteOpenShiftRegistryCOSBucket=false): " + keptBucket
	const deleteBucket = ". It asked IBM to delete the registry bucket roks-iksclusterid00000001-* in the Cloud Object " +
		"Storage instance, with the images in it, and the bucket's service key (spec.deletion.registryBucket Delete, " +
		"deleteOpenShiftRegistryCOSBucket=true)"
	const retainStorage = "CAPIBM's last DELETE asked IBM to keep the cluster's persistent storage " +
		"(spec.deletion.persistentStorage Retain, also when omitted; deleteResources=false), such as the VPC Block volumes, " +
		"VPC File shares and VPC Block snapshots of its persistent volumes, which are billed until you delete them"
	const deleteStorageText = "CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage " +
		"(spec.deletion.persistentStorage Delete, deleteResources=true). Such a DELETE was observed to remove only the VPC " +
		"Block volumes and VPC File shares that a storage class with reclaimPolicy Delete provisioned, and to keep those " +
		"of a storage class with reclaimPolicy Retain and the VPC Block snapshots; statically provisioned storage is not " +
		"the cluster's and remains too. Check the account for the cluster's volumes and file shares, which IBM's storage " +
		"drivers name after its PersistentVolumes (pvc-<uid>) and were seen to tag clusterid:iksclusterid00000001, and " +
		"for the snapshots of its VolumeSnapshots, which carry no tags, and delete those that remain: they are billed"
	// fileShareNote follows the per-cluster resources in every message: a VPC File share that remains keeps its mount
	// target, and with it the cluster's security groups and the subnet, in use (observed on IBM Cloud, ROKS 4.22),
	// whatever CAPIBM asked for. It names the mount target, not the share, as what must go: a user who keeps the share
	// for its data deletes only the mount target.
	const fileShareNote = "IKS removes the security groups only once nothing uses them: a VPC File share of the cluster " +
		"that remains keeps its mount target (a network interface in kube-iksclusterid00000001 and in the subnet), and " +
		"with it all three groups and the subnet, until that mount target is deleted: delete the mount target to keep " +
		"the share and its data, or the share itself. "
	// outcomes are claims about what IBM did with this cluster's storage or registry bucket, which CAPIBM cannot know
	// because it cannot tell whether IBM accepted its DELETE: the message may say what such a DELETE was observed to
	// remove, and what a bucket that IBM keeps means for the user, never what happened.
	outcomes := []string{"Deleted by IBM", "deleted by IBM", "Kept by design", "kept by design", "IBM deleted it", "IBM kept it",
		"deleted with the cluster", "kept with the cluster", "bucket is gone", "bucket was deleted", "IBM deleted the registry",
		"remains in the Cloud Object Storage", "bucket remains", "so the bucket"}
	// stale is the wording the observations on IBM Cloud and the registry bucket option replaced: IBM's two conflicting
	// pages no longer decide what the message says that Delete removes, the observed matrix is not stated as a rule for
	// every cluster ("removes only"), the share's mount target, not the share, is what holds the security groups, and
	// CAPIBM can now ask IBM to delete the registry bucket.
	stale := []string{"documentation conflicts", "VPC Block volumes may remain", "Such a DELETE removes only",
		"until you delete that share", "CAPIBM never asks IBM to delete the registry bucket"}
	deny := func(extra ...string) []string { return append(append(extra, outcomes...), stale...) }
	testCases := []struct {
		name  string
		vpcID string
		// registryBucket is what the control plane names about the registry bucket (leftoverRegistryBucketOf):
		// LeftoverRegistryBucketInInstance for the ROKS cases, which set spec.imageRegistry, LeftoverRegistryBucketNone
		// for the IKS ones, which name none, and LeftoverRegistryBucketChoiceOnly for the ones that set only
		// spec.deletion.registryBucket.
		registryBucket LeftoverRegistryBucket
		sent           kubernetesservice.DeleteClusterOptions
		want           string
		// wantSuffix is how the message must end; "" skips the check.
		wantSuffix string
		// wantNot must not appear: a message must never claim what IBM did with the storage or the bucket, nor claim
		// that CAPIBM asked for the other choice.
		wantNot []string
	}{
		{
			name: "IKS with Retain", vpcID: "r006-vpc", registryBucket: LeftoverRegistryBucketNone, sent: iks(retain),
			want: "IBM cluster iksclusterid00000001 is deleted. CAPIBM deletes nothing in VPC r006-vpc, so these resources remain " +
				"there. Permanently, because IBM never deletes them, even when the last cluster leaves the VPC (delete them only " +
				"when no cluster or other resource in the VPC uses them): the VPE gateways iks-api-r006-vpc, iks-cos-r006-vpc, " +
				"iks-cos-config-r006-vpc, iks-riaas-r006-vpc and iks-registry-r006-vpc and the security group " +
				"kube-vpegw-r006-vpc. Possibly also the VPE gateway for IAM that IKS adds to every VPC with a cluster since " +
				"November 2026 (IBM documents neither its name nor whether it is ever deleted). Removed by IKS within about " +
				"10 minutes, and until then blocking the deletion of the subnets or the VPC: the load balancers kube-iksclusterid00000001-*, the security groups kube-iksclusterid00000001, " +
				"kube-lbaas-iksclusterid00000001 and kube-vpegw-iksclusterid00000001 and the VPE gateway iks-iksclusterid00000001. " +
				fileShareNote + retainStorage + failedIKS,
			wantSuffix: failedIKS,
			wantNot:    deny("asked IBM to delete", "registry bucket", "deleteOpenShiftRegistryCOSBucket"),
		},
		{
			// Retain as RegistryBucketOnDelete sends it: no parameter, IBM's default, which keeps the bucket.
			// The message says only that CAPIBM did not ask for the deletion, and what a kept bucket means.
			name: "ROKS with Retain for both names the registry bucket CAPIBM did not ask IBM to delete", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance, sent: roks(retain, kubernetesservice.NoRegistryBucket),
			want:       "and the VPE gateway iks-iksclusterid00000001. " + fileShareNote + retainStorage + retainBucket + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("asked IBM to delete", "deleteOpenShiftRegistryCOSBucket=", "asked IBM to keep the registry"),
		},
		{
			// An explicit false, the CLI's form of IBM's default, which RegistryBucketOnDelete does not send (it sends no
			// parameter), still gets a sentence that names only the request.
			name:  "ROKS with an explicit false asks IBM to keep the registry bucket and claims nothing about it",
			vpcID: "r006-vpc", registryBucket: LeftoverRegistryBucketInInstance,
			sent:       roks(retain, kubernetesservice.RetainRegistryBucket),
			want:       retainStorage + explicitFalseBucket + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("asked IBM to delete", "deleteOpenShiftRegistryCOSBucket=true", "did not ask IBM"),
		},
		{
			// What such a DELETE removes and leaves is the observed matrix (IKS 1.36, ROKS 4.22), said as an
			// observation, not IBM's two conflicting pages; the user finds the leftovers by name or by the clusterid: tag
			// that IBM's storage drivers were seen to set, which outlives the cluster's PersistentVolumes.
			name: "IKS with Delete names what such a DELETE leaves", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketNone, sent: iks(deleteStorage),
			want:       "and the VPE gateway iks-iksclusterid00000001. " + fileShareNote + deleteStorageText + failedIKS,
			wantSuffix: failedIKS,
			wantNot:    deny("asked IBM to keep", "registry bucket", "deleteOpenShiftRegistryCOSBucket"),
		},
		{
			name: "ROKS with Delete for both asks IBM to delete the registry bucket and claims nothing about it", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance, sent: roks(deleteStorage, kubernetesservice.DeleteRegistryBucket),
			want:       deleteStorageText + deleteBucket + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("asked IBM to keep", "Retain, also when omitted", "did not ask IBM", keptBucket),
		},
		{
			// The two choices are independent: the storage sentence follows persistentStorage, the bucket sentence
			// registryBucket.
			name: "ROKS keeping the storage and deleting the registry bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance, sent: roks(retain, kubernetesservice.DeleteRegistryBucket),
			want:       retainStorage + deleteBucket + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("asked IBM to delete the cluster's", "deleteOpenShiftRegistryCOSBucket=false", "did not ask IBM"),
		},
		{
			name: "ROKS deleting the storage and keeping the registry bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance, sent: roks(deleteStorage, kubernetesservice.NoRegistryBucket),
			want:       deleteStorageText + retainBucket + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("asked IBM to keep the cluster's", "deleteOpenShiftRegistryCOSBucket=", "It asked IBM to delete the registry"),
		},
		{
			name: "IKS deleted outside CAPIBM claims nothing about the storage", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketNone,
			want: "and the VPE gateway iks-iksclusterid00000001. " + fileShareNote + "CAPIBM sent no DELETE for this " +
				"cluster, so whoever deleted it decided what happened to the storage of its persistent volumes, " + storageKinds,
			wantSuffix: storageKinds,
			wantNot:    deny("asked IBM", "ask IBM", "If that DELETE failed", "registry bucket", "Such a DELETE"),
		},
		{
			name: "ROKS deleted outside CAPIBM claims nothing about the registry bucket either", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance,
			want:           storageKinds + roksBucketDecided,
			wantSuffix:     storageKinds + roksBucketDecided,
			wantNot:        deny("asked IBM", "ask IBM", "If that DELETE failed", "Such a DELETE", keptBucket),
		},
		{
			// DeleteCluster refuses a registry bucket choice that is none of the three before it sends anything; if one
			// reached the message, it claims nothing about the bucket beyond who decided.
			name: "ROKS with an unknown registry bucket choice claims nothing about the bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketInInstance, sent: roks(retain, "yes"),
			want:       retainStorage + failedROKS,
			wantSuffix: failedROKS,
			wantNot:    deny("deleteOpenShiftRegistryCOSBucket", "It asked IBM", "It did not ask IBM"),
		},
		// A control plane that names only a registry bucket choice (spec.deletion.registryBucket, for example on IKS) names
		// no Cloud Object Storage instance: the message names the choice the DELETE carried, claims neither a bucket nor
		// an instance, and says what IBM does today so that the user knows where to look.
		{
			name: "a choice without an instance, Delete, names the choice and claims no bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketChoiceOnly, sent: roks(retain, kubernetesservice.DeleteRegistryBucket),
			want:       retainStorage + choiceDeleteBucket + choiceUnknown + failedChoice,
			wantSuffix: failedChoice,
			wantNot: deny("It asked IBM to delete the registry bucket roks-", "registry bucket roks-iksclusterid00000001-* in",
				"in the Cloud Object Storage instance", keptBucket),
		},
		{
			name: "a choice without an instance, Retain, says CAPIBM did not ask and claims no bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketChoiceOnly, sent: roks(deleteStorage, kubernetesservice.NoRegistryBucket),
			want:       deleteStorageText + choiceRetainBucket + choiceUnknown + failedChoice,
			wantSuffix: failedChoice,
			wantNot:    deny("deleteOpenShiftRegistryCOSBucket=", "in the Cloud Object Storage instance", keptBucket),
		},
		{
			name: "a choice without an instance, explicit false, asks IBM to keep any bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketChoiceOnly, sent: roks(retain, kubernetesservice.RetainRegistryBucket),
			want:       retainStorage + choiceExplicitFalseBucket + choiceUnknown + failedChoice,
			wantSuffix: failedChoice,
			wantNot:    deny("deleteOpenShiftRegistryCOSBucket=true", "in the Cloud Object Storage instance", keptBucket),
		},
		{
			name: "a choice without an instance, deleted outside CAPIBM, claims no bucket", vpcID: "r006-vpc",
			registryBucket: LeftoverRegistryBucketChoiceOnly,
			want:           storageKinds + choiceBucketDecided,
			wantSuffix:     storageKinds + choiceBucketDecided,
			wantNot:        deny("asked IBM", "ask IBM", "If that DELETE failed", "roks-", "Cloud Object Storage"),
		},
		{
			name: "an unknown VPC is named by placeholder", registryBucket: LeftoverRegistryBucketNone, sent: iks(retain),
			want: "the security group kube-vpegw-<vpc-id>.",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			message := LeftoverResourcesMessage("iksclusterid00000001", tc.vpcID, tc.registryBucket, tc.sent)
			g.Expect(message).To(ContainSubstring(tc.want))
			if tc.wantSuffix != "" {
				g.Expect(message).To(HaveSuffix(tc.wantSuffix))
			}
			for _, notWanted := range tc.wantNot {
				g.Expect(message).NotTo(ContainSubstring(notWanted))
			}
			g.Expect(strings.Count(message, "iks-")).To(Equal(6), "five shared VPE gateways and the per-cluster one")
		})
	}
}

// TestStorageOnDelete locks the mapping from spec.deletion.persistentStorage to IBM's DELETE: only an explicit Delete
// asks IBM to delete the storage; omitted, Retain and a value the schema would refuse all ask IBM to keep it.
func TestStorageOnDelete(t *testing.T) {
	testCases := []struct {
		name   string
		policy controlplanev1.PersistentStoragePolicy
		want   kubernetesservice.PersistentStorage
	}{
		{name: "omitted", policy: "", want: kubernetesservice.RetainPersistentStorage},
		{name: "Retain", policy: controlplanev1.PersistentStorageRetain, want: kubernetesservice.RetainPersistentStorage},
		{name: "Delete", policy: controlplanev1.PersistentStorageDelete, want: kubernetesservice.DeletePersistentStorage},
		{name: "a value the schema refuses", policy: "delete", want: kubernetesservice.RetainPersistentStorage},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(storageOnDelete(tc.policy)).To(Equal(tc.want))
		})
	}
}

// TestRegistryBucketOnDelete locks the mapping from spec.deletion.registryBucket to IBM's DELETE, which never looks at
// the distribution (which clusters have a registry bucket is IBM's business): only an explicit Delete asks IBM to
// delete the bucket (deleteOpenShiftRegistryCOSBucket=true), and omitted, Retain and a value the schema would refuse
// all send no parameter, IBM's default, which keeps the bucket (the IBM Cloud CLI's default too, see
// RegistryBucketOnDelete). None of them sends the explicit false (RetainRegistryBucket) that the CLI sends for the same
// default: the control plane keeps the observed form, and a switch to the CLI's form must change this test on purpose.
func TestRegistryBucketOnDelete(t *testing.T) {
	testCases := []struct {
		name   string
		policy controlplanev1.RegistryBucketPolicy
		want   kubernetesservice.RegistryBucket
	}{
		{name: "omitted", want: kubernetesservice.NoRegistryBucket},
		{name: "Retain", policy: controlplanev1.RegistryBucketRetain, want: kubernetesservice.NoRegistryBucket},
		{name: "Delete", policy: controlplanev1.RegistryBucketDelete, want: kubernetesservice.DeleteRegistryBucket},
		{name: "a value the schema refuses", policy: "delete", want: kubernetesservice.NoRegistryBucket},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := RegistryBucketOnDelete(tc.policy)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got).NotTo(Equal(kubernetesservice.RetainRegistryBucket),
				"Retain is IBM's default, sent as no parameter, the observed form, not as the CLI's explicit false")
		})
	}
}

// TestDeletionRequestOf locks what status.deletionRequest records for a DELETE sent now: every value other than an
// explicit Delete is recorded as Retain, which is what the DELETE asks for, and a registry bucket choice whenever the
// spec names a registry bucket (spec.imageRegistry or spec.deletion.registryBucket), whatever the distribution: IBM
// decides which clusters have a registry bucket and what a choice means for one without.
func TestDeletionRequestOf(t *testing.T) {
	retain, deleteStorage := controlplanev1.PersistentStorageRetain, controlplanev1.PersistentStorageDelete
	registry := controlplanev1.ImageRegistrySpec{COS: controlplanev1.COSInstanceSource{Type: controlplanev1.SourceTypeReference,
		Reference: controlplanev1.COSInstanceIdentifier{Name: "team-a-registry"}}}
	testCases := []struct {
		name          string
		distribution  controlplanev1.Distribution
		imageRegistry controlplanev1.ImageRegistrySpec
		deletion      controlplanev1.DeletionSpec
		want          controlplanev1.DeletionRequest
	}{
		{name: "IKS, omitted", distribution: controlplanev1.DistributionKubernetes,
			want: controlplanev1.DeletionRequest{PersistentStorage: retain}},
		{name: "IKS, Delete", distribution: controlplanev1.DistributionKubernetes,
			deletion: controlplanev1.DeletionSpec{PersistentStorage: deleteStorage},
			want:     controlplanev1.DeletionRequest{PersistentStorage: deleteStorage}},
		{name: "IKS, a registry bucket Delete is recorded, so that it is sent", distribution: controlplanev1.DistributionKubernetes,
			deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete},
			want:     controlplanev1.DeletionRequest{PersistentStorage: retain, RegistryBucket: controlplanev1.RegistryBucketDelete}},
		{name: "IKS, a registry bucket Retain is recorded", distribution: controlplanev1.DistributionKubernetes,
			deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketRetain},
			want:     controlplanev1.DeletionRequest{PersistentStorage: retain, RegistryBucket: controlplanev1.RegistryBucketRetain}},
		{name: "IKS with spec.imageRegistry, omitted, records Retain", distribution: controlplanev1.DistributionKubernetes,
			imageRegistry: registry,
			want:          controlplanev1.DeletionRequest{PersistentStorage: retain, RegistryBucket: controlplanev1.RegistryBucketRetain}},
		{name: "OpenShift, omitted", distribution: controlplanev1.DistributionOpenShift, imageRegistry: registry,
			want: controlplanev1.DeletionRequest{PersistentStorage: retain, RegistryBucket: controlplanev1.RegistryBucketRetain}},
		{name: "OpenShift, Delete for both", distribution: controlplanev1.DistributionOpenShift, imageRegistry: registry,
			deletion: controlplanev1.DeletionSpec{PersistentStorage: deleteStorage, RegistryBucket: controlplanev1.RegistryBucketDelete},
			want:     controlplanev1.DeletionRequest{PersistentStorage: deleteStorage, RegistryBucket: controlplanev1.RegistryBucketDelete}},
		{name: "OpenShift, values the schema refuses are recorded as Retain", distribution: controlplanev1.DistributionOpenShift,
			imageRegistry: registry, deletion: controlplanev1.DeletionSpec{PersistentStorage: "delete", RegistryBucket: "delete"},
			want: controlplanev1.DeletionRequest{PersistentStorage: retain, RegistryBucket: controlplanev1.RegistryBucketRetain}},
		{name: "OpenShift without spec.imageRegistry and without a choice records no registry bucket",
			distribution: controlplanev1.DistributionOpenShift,
			want:         controlplanev1.DeletionRequest{PersistentStorage: retain}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
				Distribution: tc.distribution, ImageRegistry: tc.imageRegistry, Deletion: tc.deletion}}
			NewWithT(t).Expect(deletionRequestOf(cp)).To(Equal(tc.want))
		})
	}
}

// TestLeftoverRegistryBucketOf locks what the LeftoverResources event says about a registry bucket, whatever the
// distribution: the bucket in the named instance whenever spec.imageRegistry is set; only the choice when the spec
// names a choice (spec.deletion.registryBucket) or the last DELETE recorded one, but no instance; nothing for a control
// plane that names none.
func TestLeftoverRegistryBucketOf(t *testing.T) {
	registry := controlplanev1.ImageRegistrySpec{COS: controlplanev1.COSInstanceSource{Type: controlplanev1.SourceTypeReference,
		Reference: controlplanev1.COSInstanceIdentifier{Name: "team-a-registry"}}}
	recordedDelete := controlplanev1.IBMCloudManagedControlPlaneStatus{DeletionRequest: controlplanev1.DeletionRequest{
		PersistentStorage: controlplanev1.PersistentStorageRetain, RegistryBucket: controlplanev1.RegistryBucketDelete}}
	testCases := []struct {
		name   string
		spec   controlplanev1.IBMCloudManagedControlPlaneSpec
		status controlplanev1.IBMCloudManagedControlPlaneStatus
		want   LeftoverRegistryBucket
	}{
		{name: "IKS naming none", want: LeftoverRegistryBucketNone,
			spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionKubernetes}},
		{name: "OpenShift naming none", want: LeftoverRegistryBucketNone,
			spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionOpenShift}},
		{name: "spec.imageRegistry", want: LeftoverRegistryBucketInInstance, spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionOpenShift, ImageRegistry: registry}},
		{name: "IKS with spec.imageRegistry", want: LeftoverRegistryBucketInInstance, spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionKubernetes, ImageRegistry: registry}},
		{name: "spec.imageRegistry with a choice", want: LeftoverRegistryBucketInInstance, spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionOpenShift, ImageRegistry: registry,
			Deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete}}},
		{name: "IKS with only spec.deletion.registryBucket", want: LeftoverRegistryBucketChoiceOnly,
			spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionKubernetes,
				Deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketDelete}}},
		{name: "OpenShift with only spec.deletion.registryBucket", want: LeftoverRegistryBucketChoiceOnly,
			spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionOpenShift,
				Deletion: controlplanev1.DeletionSpec{RegistryBucket: controlplanev1.RegistryBucketRetain}}},
		{name: "a recorded choice after spec.deletion.registryBucket was removed", want: LeftoverRegistryBucketChoiceOnly,
			spec:   controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionKubernetes},
			status: recordedDelete},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &controlplanev1.IBMCloudManagedControlPlane{Spec: tc.spec, Status: tc.status}
			NewWithT(t).Expect(leftoverRegistryBucketOf(cp)).To(Equal(tc.want))
		})
	}
}

// TestDeleteOptions checks that a deletion request maps to both choices of IBM's DELETE, each on its own, and that the
// DELETE built from what deletionRequestOf records carries exactly spec.deletion's choices.
func TestDeleteOptions(t *testing.T) {
	g := NewWithT(t)
	g.Expect(deleteOptions(controlplanev1.DeletionRequest{
		PersistentStorage: controlplanev1.PersistentStorageRetain, RegistryBucket: controlplanev1.RegistryBucketDelete,
	})).To(Equal(kubernetesservice.DeleteClusterOptions{
		PersistentStorage: kubernetesservice.RetainPersistentStorage,
		RegistryBucket:    kubernetesservice.DeleteRegistryBucket,
	}))
	g.Expect(deleteOptions(controlplanev1.DeletionRequest{
		PersistentStorage: controlplanev1.PersistentStorageDelete, RegistryBucket: controlplanev1.RegistryBucketRetain,
	})).To(Equal(kubernetesservice.DeleteClusterOptions{
		PersistentStorage: kubernetesservice.DeletePersistentStorage,
		RegistryBucket:    kubernetesservice.NoRegistryBucket,
	}), "Retain sends no deleteOpenShiftRegistryCOSBucket")
	g.Expect(deleteOptions(controlplanev1.DeletionRequest{
		PersistentStorage: controlplanev1.PersistentStorageDelete,
	})).To(Equal(kubernetesservice.DeleteClusterOptions{
		PersistentStorage: kubernetesservice.DeletePersistentStorage,
	}))
}

// TestLastDeleteOptions checks that the LeftoverResources event names what CAPIBM's last DELETE carried: nothing when
// CAPIBM sent none, status.deletionRequest when it did, also after spec.deletion changed the other way (IBM never
// received that change unless CAPIBM sent the DELETE again, which rewrites the record), and spec.deletion only for a
// status that holds the time without the record, which CAPIBM never writes.
func TestLastDeleteOptions(t *testing.T) {
	sentAt := metav1.NewTime(time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC))
	deleteBoth := controlplanev1.DeletionSpec{PersistentStorage: controlplanev1.PersistentStorageDelete,
		RegistryBucket: controlplanev1.RegistryBucketDelete}
	deleteBothSent := kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.DeletePersistentStorage,
		RegistryBucket: kubernetesservice.DeleteRegistryBucket}
	retainBothSent := kubernetesservice.DeleteClusterOptions{PersistentStorage: kubernetesservice.RetainPersistentStorage,
		RegistryBucket: kubernetesservice.NoRegistryBucket}
	testCases := []struct {
		name   string
		spec   controlplanev1.DeletionSpec
		status controlplanev1.IBMCloudManagedControlPlaneStatus
		want   kubernetesservice.DeleteClusterOptions
	}{
		{name: "no DELETE sent", spec: deleteBoth, want: kubernetesservice.DeleteClusterOptions{}},
		{name: "a DELETE with Delete for both, then both changed to Retain", status: controlplanev1.IBMCloudManagedControlPlaneStatus{
			DeletionRequestTime: sentAt, DeletionRequest: controlplanev1.DeletionRequest{
				PersistentStorage: controlplanev1.PersistentStorageDelete, RegistryBucket: controlplanev1.RegistryBucketDelete}},
			want: deleteBothSent},
		{name: "a DELETE with Retain for both, then both changed to Delete", spec: deleteBoth,
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{DeletionRequestTime: sentAt, DeletionRequest: controlplanev1.DeletionRequest{
				PersistentStorage: controlplanev1.PersistentStorageRetain, RegistryBucket: controlplanev1.RegistryBucketRetain}},
			want: retainBothSent},
		{name: "a time without a record falls back to spec.deletion", spec: deleteBoth,
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{DeletionRequestTime: sentAt}, want: deleteBothSent},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &controlplanev1.IBMCloudManagedControlPlane{
				Spec:   controlplanev1.IBMCloudManagedControlPlaneSpec{Deletion: tc.spec},
				Status: tc.status,
			}
			NewWithT(t).Expect(lastDeleteOptions(cp)).To(Equal(tc.want))
		})
	}
}

// TestRegistryBucketNamePattern locks the bucket name the LeftoverResources event gives, in the form IBM was observed
// to create (roks-<clusterID>-<suffix>).
func TestRegistryBucketNamePattern(t *testing.T) {
	NewWithT(t).Expect(RegistryBucketNamePattern("dc3n7nkf024gfd3v55f0")).To(Equal("roks-dc3n7nkf024gfd3v55f0-*"))
}

func TestCPWorkersMessage(t *testing.T) {
	g := NewWithT(t)
	g.Expect(cpWorkersMessage([]string{"MachinePool/a"}, "dev")).To(Equal("Waiting for MachinePool/a of Cluster dev to be " +
		"deleted: deleting the IBM cluster deletes every worker pool, so it is deleted only after them; delete Cluster dev to " +
		"delete everything in order"))
	many := []string{"a", "b", "c", "d", "e", "f"}
	g.Expect(cpWorkersMessage(many, "dev")).To(HavePrefix("Waiting for a, b, c, d, e and 1 more of Cluster dev"))
}

func TestControlPlaneDeleteCallProblemIsNeverTerminal(t *testing.T) {
	identity := credentials.Identity{Key: credentials.ControllerKey(), Description: credentials.ControllerDescription}
	failedCall := func(err error) error {
		return &controlPlaneCallError{identity: identity, op: kubernetesservice.OpGetCluster, action: "getting IBM cluster x", err: err}
	}
	callErr := func(status int) error {
		return failedCall(&kubernetesservice.APIError{Operation: kubernetesservice.OpGetCluster, StatusCode: status, IncidentID: "inc-9"})
	}
	testCases := []struct {
		name           string
		err            error
		wantKind       OutcomeKind
		wantReason     string
		wantInvalidate bool
		// wantMessage is the Deleting message; "" when the case does not check it.
		wantMessage string
	}{
		{name: "401", err: callErr(http.StatusUnauthorized), wantKind: OutcomeNotDone,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason, wantInvalidate: true,
			wantMessage: "IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while getting IBM " +
				"cluster x; CAPIBM rebuilds its authenticator and retries in about 5 minutes; check that the API key of the " +
				"CAPIBM controller identity is valid and not deleted"},
		{name: "IAM refused the API key", err: failedCall(iamRejected(kubernetesservice.OpGetCluster)), wantKind: OutcomeNotDone,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason, wantInvalidate: true,
			wantMessage: "The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP " +
				"400 while getting IBM cluster x, so the request was not sent; CAPIBM rebuilds its authenticator and retries " +
				"in about 5 minutes; check that the API key of the CAPIBM controller identity is valid and not deleted"},
		{name: "403", err: callErr(http.StatusForbidden), wantKind: OutcomeNotDone,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingPermissionDeniedReason},
		{name: "429", err: callErr(http.StatusTooManyRequests), wantKind: OutcomeRateLimited,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason},
		{name: "400", err: callErr(http.StatusBadRequest), wantKind: OutcomeTransient,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason},
		{name: "500", err: callErr(http.StatusInternalServerError), wantKind: OutcomeTransient,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason},
		{name: "not an IBM call", err: errors.New("the Secret could not be read"), wantKind: OutcomeTransient,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			builder := &cpScopeBuilder{}
			scope := &ControlPlaneScope{
				params:       newCPScopeParams(builder),
				ControlPlane: &controlplanev1.IBMCloudManagedControlPlane{},
				InfraCluster: &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{
					ResourceGroup: infrav1.ResourceGroupReference{ID: "0123456789abcdef0123456789abcdef"}}},
			}
			outcome := scope.deleteCallProblem(context.Background(), tc.err)
			g.Expect(outcome.Kind).To(Equal(tc.wantKind))
			g.Expect(outcome.Kind).NotTo(Equal(OutcomeTerminal), "nothing is Terminal in the delete flow")
			deleting := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneDeletingCondition)
			g.Expect(deleting).NotTo(BeNil())
			g.Expect(deleting.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(deleting.Reason).To(Equal(tc.wantReason))
			g.Expect(deleting.Message).NotTo(ContainSubstring("inc-9"), "IBM's per-answer incident ID never reaches status")
			if tc.wantMessage != "" {
				g.Expect(deleting.Message).To(Equal(tc.wantMessage))
			}
			g.Expect(builder.invalidated).To(HaveLen(map[bool]int{true: 1, false: 0}[tc.wantInvalidate]))
		})
	}
}
