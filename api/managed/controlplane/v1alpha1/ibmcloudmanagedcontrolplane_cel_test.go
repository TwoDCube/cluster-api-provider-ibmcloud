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

package v1alpha1_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
)

// testCOSInstanceCRN is a synthetic Cloud Object Storage instance CRN; tests never carry real account data.
const testCOSInstanceCRN = "crn:v1:bluemix:public:cloud-object-storage:global:a/00000000000000000000000000000000:" +
	"00000000-0000-0000-0000-000000000000::"

// Messages of the CEL rules under test, kept in one place so a reworded rule fails loudly in every case.
const (
	distributionRuleMessage    = "distribution Kubernetes needs a 1.x version; distribution OpenShift needs an OpenShift version"
	versionMessage             = "version must be MAJOR.MINOR"
	clusterNamePresenceMessage = "ibmCloudClusterName cannot be added or removed after creation"
	clusterNameRuleMessage     = "ibmCloudClusterName must start with a letter (a-z or A-Z) and contain only letters, digits, '-', '_' and '.'"
	publicEndpointMessage      = "endpoints.publicServiceEndpoint is immutable: CAPIBM does not switch it after creation"
	managementEndpointMessage  = "endpoints.management is immutable"
	endpointRemovalMessage     = "controlPlaneEndpoint cannot be removed once set"
	endpointHostPortMessage    = "controlPlaneEndpoint needs both host and port"
	networkPluginMessage       = "networkPlugin is immutable and cannot be added or removed after creation"
	imageRegistryMessage       = "imageRegistry is immutable"
	imageRegistryPresence      = "imageRegistry cannot be added or removed after creation"
	cosCRNMessage              = "crn must be the CRN of a Cloud Object Storage instance"
	cosIDMessage               = "id must be the GUID of a Cloud Object Storage instance"
	cosExactlyOneMessage       = "exactly one of crn, id or name must be specified"
	cosReferenceMessage        = "reference is required when type is Reference, and forbidden otherwise"
)

// roksWithNetworkPlugin returns a constructor of a valid ROKS control plane in namespace at version with
// spec.networkPlugin plugin, for the rows of the network plugin rules.
func roksWithNetworkPlugin(namespace, version string, plugin controlplanev1.NetworkPlugin) func() *controlplanev1.IBMCloudManagedControlPlane {
	return func() *controlplanev1.IBMCloudManagedControlPlane {
		cp := newROKSControlPlane(namespace)
		cp.Spec.Version = version
		cp.Spec.NetworkPlugin = plugin
		return cp
	}
}

// iksWithNetworkPlugin returns a constructor of a valid IKS control plane in namespace with spec.networkPlugin plugin,
// for the rows that prove no rule ties a network plugin to a distribution.
func iksWithNetworkPlugin(namespace string, plugin controlplanev1.NetworkPlugin) func() *controlplanev1.IBMCloudManagedControlPlane {
	return func() *controlplanev1.IBMCloudManagedControlPlane {
		cp := newIKSControlPlane(namespace)
		cp.Spec.NetworkPlugin = plugin
		return cp
	}
}

// newIKSControlPlane returns a valid IKS IBMCloudManagedControlPlane (distribution Kubernetes 1.36) in namespace.
func newIKSControlPlane(namespace string) *controlplanev1.IBMCloudManagedControlPlane {
	return &controlplanev1.IBMCloudManagedControlPlane{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "ibmcmcp-", Namespace: namespace},
		Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionKubernetes,
			Version:      "1.36",
		},
	}
}

// newROKSControlPlane returns a valid ROKS IBMCloudManagedControlPlane (distribution OpenShift 4.21 with the registry
// COS instance IBM requires for ROKS on VPC today) in namespace.
func newROKSControlPlane(namespace string) *controlplanev1.IBMCloudManagedControlPlane {
	cp := newIKSControlPlane(namespace)
	cp.Spec.Distribution = controlplanev1.DistributionOpenShift
	cp.Spec.Version = "4.21"
	cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
	return cp
}

// withIBMCloudClusterName returns a constructor of a valid IKS control plane in namespace whose spec.ibmCloudClusterName
// is name, for the table rows of the IBM name rule.
func withIBMCloudClusterName(namespace, name string) func() *controlplanev1.IBMCloudManagedControlPlane {
	return func() *controlplanev1.IBMCloudManagedControlPlane {
		cp := newIKSControlPlane(namespace)
		cp.Spec.IBMCloudClusterName = name
		return cp
	}
}

// imageRegistryWithCOS returns spec.imageRegistry with the registry stored in the COS instance referenced by crn.
func imageRegistryWithCOS(crn string) controlplanev1.ImageRegistrySpec {
	return imageRegistryWithCOSReference(controlplanev1.COSInstanceIdentifier{CRN: crn})
}

// imageRegistryWithCOSReference returns spec.imageRegistry with the registry stored in the COS instance that reference
// identifies (type Reference).
func imageRegistryWithCOSReference(reference controlplanev1.COSInstanceIdentifier) controlplanev1.ImageRegistrySpec {
	return controlplanev1.ImageRegistrySpec{
		COS: controlplanev1.COSInstanceSource{Type: controlplanev1.SourceTypeReference, Reference: reference},
	}
}

// TestIBMCloudManagedControlPlaneCreateValidation covers the create-time CEL and OpenAPI rules: the distribution and
// version pairing, the MAJOR.MINOR grammar, the IBM name rules, the controlPlaneEndpoint shape (allowed at create for
// move), the enums of endpoints.management, deletion.persistentStorage and deletion.registryBucket, the enum of
// outboundTrafficProtection and the form of networkPlugin. It also proves that no rule ties networkPlugin,
// imageRegistry or deletion.registryBucket to a distribution or a version: which of them IBM offers where is IBM's to
// decide, and CAPIBM does not check it.
func TestIBMCloudManagedControlPlaneCreateValidation(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-create")

	testCases := []struct {
		name    string
		object  func() *controlplanev1.IBMCloudManagedControlPlane
		wantErr string
	}{
		{
			name:   "iks_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
		},
		{
			name:   "roks_valid_with_cos",
			object: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
		},
		{
			name: "iks_with_all_optional_fields_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.IBMCloudClusterName = "ns-1.my-cluster"
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
				return cp
			},
		},
		{
			// A template may carry rotateAfter: a cluster IBM creates after it is not rotated (CertificateAuthorityUpToDate).
			name: "certificate_authority_rotate_after_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
				return cp
			},
		},
		{
			name: "persistent_storage_retain_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageRetain
				return cp
			},
		},
		{
			name: "persistent_storage_delete_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
				return cp
			},
		},
		{
			// IBM's own word for the parameter is a boolean; only the two enum values are accepted.
			name: "persistent_storage_not_in_enum_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = "true"
				return cp
			},
			wantErr: "Unsupported value: \"true\"",
		},
		{
			// Enum values are case-sensitive: a lower-case value is a typo, not Delete.
			name: "persistent_storage_lower_case_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = "delete"
				return cp
			},
			wantErr: "spec.deletion.persistentStorage",
		},
		{
			name: "roks_registry_bucket_retain_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketRetain
				return cp
			},
		},
		{
			// registryBucket alone satisfies deletion's MinProperties, like persistentStorage alone.
			name: "roks_registry_bucket_delete_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
				return cp
			},
		},
		{
			name: "roks_with_both_deletion_options_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion = controlplanev1.DeletionSpec{
					PersistentStorage: controlplanev1.PersistentStorageDelete,
					RegistryBucket:    controlplanev1.RegistryBucketDelete,
				}
				return cp
			},
		},
		{
			// Which clusters have a registry bucket is IBM's business: IBM creates none for an IKS cluster today, but the
			// schema does not tie the field to a distribution, and CAPIBM sends the choice whenever it is set.
			name: "iks_registry_bucket_delete_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
				return cp
			},
		},
		{
			name: "iks_registry_bucket_retain_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Deletion = controlplanev1.DeletionSpec{
					PersistentStorage: controlplanev1.PersistentStorageDelete,
					RegistryBucket:    controlplanev1.RegistryBucketRetain,
				}
				return cp
			},
		},
		{
			// IBM's own word for the parameter is a boolean; only the two enum values are accepted.
			name: "registry_bucket_not_in_enum_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = "true"
				return cp
			},
			wantErr: "Unsupported value: \"true\"",
		},
		{
			name: "registry_bucket_lower_case_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = "delete"
				return cp
			},
			wantErr: "spec.deletion.registryBucket",
		},
		{
			name: "kubernetes_with_openshift_major_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Version = "4.21"
				return cp
			},
			wantErr: distributionRuleMessage,
		},
		{
			// Which distribution accepts registry storage is IBM's offer: the schema does not tie it to OpenShift.
			name: "kubernetes_with_image_registry_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
				return cp
			},
		},
		{
			name: "kubernetes_major_ten_is_not_major_one_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Version = "10.1"
				return cp
			},
			wantErr: distributionRuleMessage,
		},
		{
			name: "openshift_with_kubernetes_major_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Version = "1.36"
				return cp
			},
			wantErr: distributionRuleMessage,
		},
		{
			// IBM's versions fork after OpenShift 4.22 into 4.23 and 5.0: the schema names no OpenShift major, IBM's
			// upgrade path of the cluster (and its offered versions at create) decides.
			name: "openshift_major_five_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Version = "5.0"
				return cp
			},
		},
		{
			name: "openshift_minor_after_the_fork_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Version = "4.23"
				return cp
			},
		},
		{
			// "10.1" does not start with "1.": a major of two digits is never taken for Kubernetes.
			name: "openshift_major_ten_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Version = "10.1"
				return cp
			},
		},
		{
			// No rule ties a network plugin to a version: OVN-Kubernetes is accepted on every OpenShift major.
			name: "openshift_major_five_with_ovn_kubernetes_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Version = "5.0"
				cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
				return cp
			},
		},
		{
			// IBM refuses a ROKS create on VPC without a COS instance today (HTTP 400, E7278), but which distribution
			// needs registry storage is IBM's to decide: the schema accepts it, and IBM's refusal is reported on
			// IBMClusterProvisioned.
			name: "openshift_without_image_registry_accepted",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
				return cp
			},
		},
		{
			name: "cos_crn_of_another_service_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOS(strings.Replace(testCOSInstanceCRN, "cloud-object-storage", "kms", 1))
				return cp
			},
			wantErr: cosCRNMessage,
		},
		{
			name: "cos_crn_without_crn_prefix_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOS("my-cos-instance:cloud-object-storage:")
				return cp
			},
			wantErr: cosCRNMessage,
		},
		{
			name: "distribution_not_in_enum_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Distribution = "EKS"
				return cp
			},
			wantErr: "Unsupported value: \"EKS\"",
		},
		{
			name: "version_missing_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Version = ""
				return cp
			},
			wantErr: "spec.version: Required value",
		},
		{
			name: "ibm_cloud_cluster_name_starting_with_digit_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.IBMCloudClusterName = "1cluster"
				return cp
			},
			wantErr: clusterNameRuleMessage,
		},
		// IBM's rule as its API states it when it refuses a name: at most 32 characters, a letter first, then letters,
		// digits, '-', '_' and '.'. The schema must accept every name IBM accepts and refuse the others.
		{
			name:   "ibm_cloud_cluster_name_of_31_characters_allowed",
			object: withIBMCloudClusterName(namespace, "a"+strings.Repeat("b", 30)),
		},
		{
			name:   "ibm_cloud_cluster_name_of_32_characters_allowed",
			object: withIBMCloudClusterName(namespace, "a"+strings.Repeat("b", 31)),
		},
		{
			// The live refusal: IBM answered createCluster for a 33-character name with HTTP 400, code E0125.
			name:    "ibm_cloud_cluster_name_of_33_characters_rejected",
			object:  withIBMCloudClusterName(namespace, "a"+strings.Repeat("b", 32)),
			wantErr: "spec.ibmCloudClusterName: Too long: may not be more than 32",
		},
		{
			name:   "ibm_cloud_cluster_name_with_underscore_and_dot_allowed",
			object: withIBMCloudClusterName(namespace, "team_a.dev-1"),
		},
		{
			name:   "ibm_cloud_cluster_name_with_upper_case_allowed",
			object: withIBMCloudClusterName(namespace, "Team-A"),
		},
		{
			name:    "ibm_cloud_cluster_name_with_space_rejected",
			object:  withIBMCloudClusterName(namespace, "my cluster"),
			wantErr: clusterNameRuleMessage,
		},
		{
			name:    "ibm_cloud_cluster_name_with_unicode_letter_rejected",
			object:  withIBMCloudClusterName(namespace, "clüster"),
			wantErr: clusterNameRuleMessage,
		},
		{
			name:    "ibm_cloud_cluster_name_starting_with_hyphen_rejected",
			object:  withIBMCloudClusterName(namespace, "-cluster"),
			wantErr: clusterNameRuleMessage,
		},
		{
			name: "public_service_endpoint_not_in_enum_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = "Private"
				return cp
			},
			wantErr: "Unsupported value: \"Private\"",
		},
		{
			name: "management_endpoint_default_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointDefault
				return cp
			},
		},
		{
			// Private is offered on a public and private cluster too: the management cluster may reach IBM's private
			// service network (IBM Cloud, Transit Gateway, VPN, Direct Link) while the cluster keeps its public endpoint.
			name: "management_endpoint_private_on_public_cluster_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
				return cp
			},
		},
		{
			name: "management_endpoint_vpe_on_private_only_cluster_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
				return cp
			},
		},
		{
			// IBM's getKubeconfig also documents "link" (Satellite) and "vpc"; CAPIBM manages VPC Gen2 clusters only and
			// offers neither.
			name: "management_endpoint_link_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = "Link"
				return cp
			},
			wantErr: "Unsupported value: \"Link\"",
		},
		{
			name: "management_endpoint_ibm_spelling_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = "vpe"
				return cp
			},
			wantErr: "Unsupported value: \"vpe\"",
		},
		{
			// The endpoint rule is a transition rule, so clusterctl move and restores can create with an endpoint.
			name: "control_plane_endpoint_at_create_allowed",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c111.us-south.containers.cloud.ibm.com", Port: 30101}
				return cp
			},
		},
		{
			name: "control_plane_endpoint_without_port_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "c111.us-south.containers.cloud.ibm.com"}
				return cp
			},
			wantErr: endpointHostPortMessage,
		},
		{
			name: "control_plane_endpoint_without_host_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Port: 443}
				return cp
			},
			wantErr: endpointHostPortMessage,
		},
		{
			name: "control_plane_endpoint_port_out_of_range_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "example.com", Port: 65536}
				return cp
			},
			wantErr: "spec.controlPlaneEndpoint.port",
		},
		{
			name: "outbound_traffic_protection_disabled_valid",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
				return cp
			},
		},
		{
			name: "outbound_traffic_protection_enabled_valid_on_roks",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionEnabled
				return cp
			},
		},
		{
			name: "outbound_traffic_protection_unknown_value_rejected",
			object: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.OutboundTrafficProtection = "Off"
				return cp
			},
			wantErr: "spec.outboundTrafficProtection: Unsupported value",
		},
		// spec.networkPlugin is IBM's name, passed through: only its form is checked (a letter, then letters and
		// digits, at most 32 characters). Which plugin IBM offers for which distribution, version and workers is IBM's
		// to decide, so no row below is refused for its distribution, its version or a value IBM does not document.
		{
			name:   "network_plugin_calico_valid_before_4_20",
			object: roksWithNetworkPlugin(namespace, "4.19", controlplanev1.NetworkPluginCalico),
		},
		{
			name:   "network_plugin_ovn_valid_at_4_20",
			object: roksWithNetworkPlugin(namespace, "4.20", controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			name:   "network_plugin_ovn_valid_at_4_22",
			object: roksWithNetworkPlugin(namespace, "4.22", controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			name:   "network_plugin_ovn_valid_at_4_100",
			object: roksWithNetworkPlugin(namespace, "4.100", controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			// IBM documents OVN-Kubernetes from OpenShift 4.20 on today; what IBM does with it before is IBM's to decide
			// (whether IBM refuses or ignores it is not verified), not the schema's.
			name:   "network_plugin_ovn_before_4_20_accepted",
			object: roksWithNetworkPlugin(namespace, "4.19", controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			name:   "network_plugin_ovn_at_4_2_accepted",
			object: roksWithNetworkPlugin(namespace, "4.2", controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			name:   "network_plugin_calico_on_kubernetes_accepted",
			object: iksWithNetworkPlugin(namespace, controlplanev1.NetworkPluginCalico),
		},
		{
			name:   "network_plugin_ovn_on_kubernetes_accepted",
			object: iksWithNetworkPlugin(namespace, controlplanev1.NetworkPluginOVNKubernetes),
		},
		{
			// A name IBM does not document today is IBM's to accept or refuse, on either distribution.
			name:   "network_plugin_undocumented_name_accepted",
			object: iksWithNetworkPlugin(namespace, "Cilium"),
		},
		{
			name:   "network_plugin_short_name_accepted",
			object: roksWithNetworkPlugin(namespace, "4.21", "OVN"),
		},
		{
			// The form admits a spelling of IBM's name in another case. Whether IBM accepts it is IBM's to decide;
			// CAPIBM's subnet checks treat it as OVN-Kubernetes all the same (isOVNKubernetes in the scope package).
			name:   "network_plugin_ovn_in_lower_case_accepted",
			object: iksWithNetworkPlugin(namespace, "ovnkubernetes"),
		},
		{
			name:   "network_plugin_of_32_characters_accepted",
			object: iksWithNetworkPlugin(namespace, controlplanev1.NetworkPlugin("C"+strings.Repeat("a", 31))),
		},
		{
			// IBM's names carry no separators: the product name OVN-Kubernetes, with a dash, is not IBM's API name
			// (OVNKubernetes).
			name:    "network_plugin_with_a_dash_rejected",
			object:  roksWithNetworkPlugin(namespace, "4.21", "OVN-Kubernetes"),
			wantErr: "spec.networkPlugin: Invalid value",
		},
		{
			name:    "network_plugin_with_a_space_rejected",
			object:  iksWithNetworkPlugin(namespace, "OVN Kubernetes"),
			wantErr: "spec.networkPlugin: Invalid value",
		},
		{
			name:    "network_plugin_starting_with_a_digit_rejected",
			object:  iksWithNetworkPlugin(namespace, "1Calico"),
			wantErr: "spec.networkPlugin: Invalid value",
		},
		{
			// Longer than MaxLength, so the OpenAPI length check may answer before the pattern: match the field path.
			name:    "network_plugin_of_33_characters_rejected",
			object:  iksWithNetworkPlugin(namespace, controlplanev1.NetworkPlugin("C"+strings.Repeat("a", 32))),
			wantErr: "spec.networkPlugin",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			expectAPIResult(g, testEnv.Create(ctx, tc.object()), tc.wantErr)
		})
	}
}

// TestIBMCloudManagedControlPlaneEmptyDeletionRejected checks that spec.deletion is either omitted or names an option:
// "deletion: {}" says nothing and is refused, like an empty endpoints. A Go client never sends it (omitzero), so the
// object is sent unstructured, as kubectl apply of a manifest would send it.
func TestIBMCloudManagedControlPlaneEmptyDeletionRejected(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "ibmcmcp-deletion")
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(newIKSControlPlane(namespace))
	g.Expect(err).NotTo(HaveOccurred())
	cp := &unstructured.Unstructured{Object: content}
	cp.SetAPIVersion(controlplanev1.GroupVersion.String())
	cp.SetKind("IBMCloudManagedControlPlane")
	g.Expect(unstructured.SetNestedMap(cp.Object, map[string]any{}, "spec", "deletion")).To(Succeed())

	expectAPIResult(g, testEnv.Create(ctx, cp), "spec.deletion: Invalid value")
}

// TestIBMCloudManagedControlPlaneEmptyCertificateAuthorityRejected checks that spec.certificateAuthority is either
// omitted or names an option: "certificateAuthority: {}" asks for nothing and is refused, like an empty deletion. A Go
// client never sends it (omitzero), so the object is sent unstructured, as kubectl apply of a manifest would send it.
func TestIBMCloudManagedControlPlaneEmptyCertificateAuthorityRejected(t *testing.T) {
	g := NewWithT(t)
	namespace := newTestNamespace(t, "ibmcmcp-ca")
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(newIKSControlPlane(namespace))
	g.Expect(err).NotTo(HaveOccurred())
	cp := &unstructured.Unstructured{Object: content}
	cp.SetAPIVersion(controlplanev1.GroupVersion.String())
	cp.SetKind("IBMCloudManagedControlPlane")
	g.Expect(unstructured.SetNestedMap(cp.Object, map[string]any{}, "spec", "certificateAuthority")).To(Succeed())

	expectAPIResult(g, testEnv.Create(ctx, cp), "spec.certificateAuthority: Invalid value")

	// rotateAfter is an RFC 3339 time; anything else is refused by the schema before CAPIBM sees it.
	g.Expect(unstructured.SetNestedMap(cp.Object, map[string]any{"rotateAfter": "tomorrow"}, "spec", "certificateAuthority")).To(Succeed())
	expectAPIResult(g, testEnv.Create(ctx, cp), "spec.certificateAuthority.rotateAfter")
}

// testCOSInstanceGUID is the GUID of testCOSInstanceCRN, the form spec.imageRegistry.cos.reference.id takes.
const testCOSInstanceGUID = "00000000-0000-0000-0000-000000000000"

// TestIBMCloudManagedControlPlaneCOSInstanceSource covers the rules of the source union of
// spec.imageRegistry.cos: type Reference only (the tripwire for a later Provision), a reference that names
// exactly one of crn, id or name, the CRN form of an instance (never a bucket or another service), the GUID form of id
// (never a CRN, never upper case), and the length bounds of name. Each object is sent unstructured, as kubectl apply of
// a manifest would send it, so that the empty and the misspelled shapes a Go client cannot send are covered too.
func TestIBMCloudManagedControlPlaneCOSInstanceSource(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-cos")
	reference := func(fields map[string]any) map[string]any {
		return map[string]any{"type": "Reference", "reference": fields}
	}
	testCases := []struct {
		name string
		// cos is spec.imageRegistry.cos as the manifest carries it.
		cos     map[string]any
		wantErr string
	}{
		{name: "crn_accepted", cos: reference(map[string]any{"crn": testCOSInstanceCRN})},
		{name: "id_accepted", cos: reference(map[string]any{"id": testCOSInstanceGUID})},
		{name: "name_accepted", cos: reference(map[string]any{"name": "registry-cos"})},
		{name: "name_with_spaces_and_unicode_accepted", cos: reference(map[string]any{"name": "Cloud Object Storage-öä 1"})},
		{name: "name_of_256_characters_accepted", cos: reference(map[string]any{"name": strings.Repeat("n", 256)})},
		{name: "crn_of_staging_accepted", cos: reference(map[string]any{
			"crn": strings.Replace(testCOSInstanceCRN, ":bluemix:", ":staging:", 1)})},
		{name: "type_missing_rejected", cos: map[string]any{"reference": map[string]any{"name": "registry-cos"}},
			wantErr: "spec.imageRegistry.cos.type: Required value"},
		{name: "type_provision_rejected", cos: map[string]any{"type": "Provision"},
			wantErr: `spec.imageRegistry.cos.type: Unsupported value: "Provision"`},
		{name: "reference_missing_rejected", cos: map[string]any{"type": "Reference"}, wantErr: cosReferenceMessage},
		{name: "reference_empty_rejected", cos: reference(map[string]any{}),
			wantErr: "spec.imageRegistry.cos.reference: Invalid value"},
		{name: "crn_and_name_rejected", cos: reference(map[string]any{"crn": testCOSInstanceCRN, "name": "registry-cos"}),
			wantErr: cosExactlyOneMessage},
		{name: "id_and_name_rejected", cos: reference(map[string]any{"id": testCOSInstanceGUID, "name": "registry-cos"}),
			wantErr: cosExactlyOneMessage},
		{name: "all_three_rejected", cos: reference(map[string]any{"crn": testCOSInstanceCRN, "id": testCOSInstanceGUID,
			"name": "registry-cos"}), wantErr: cosExactlyOneMessage},
		{name: "crn_of_a_bucket_rejected", cos: reference(map[string]any{
			"crn": strings.TrimSuffix(testCOSInstanceCRN, "::") + ":bucket:roks-registry"}), wantErr: cosCRNMessage},
		{name: "crn_of_another_service_rejected", cos: reference(map[string]any{
			"crn": strings.Replace(testCOSInstanceCRN, "cloud-object-storage", "kms", 1)}), wantErr: cosCRNMessage},
		{name: "crn_without_an_account_scope_rejected", cos: reference(map[string]any{
			"crn": strings.Replace(testCOSInstanceCRN, ":a/00000000000000000000000000000000:", "::", 1)}), wantErr: cosCRNMessage},
		{name: "crn_without_an_instance_rejected", cos: reference(map[string]any{
			"crn": "crn:v1:bluemix:public:cloud-object-storage:global:a/00000000000000000000000000000000:::"}), wantErr: cosCRNMessage},
		{name: "crn_empty_rejected", cos: reference(map[string]any{"crn": ""}),
			wantErr: "spec.imageRegistry.cos.reference.crn: Invalid value"},
		{name: "id_upper_case_rejected", cos: reference(map[string]any{"id": strings.ToUpper("abcdef00-0000-0000-0000-000000000000")}),
			wantErr: cosIDMessage},
		{name: "id_without_dashes_rejected", cos: reference(map[string]any{"id": "000000000000000000000000000000000000"}),
			wantErr: cosIDMessage},
		{name: "id_holding_a_crn_rejected", cos: reference(map[string]any{"id": testCOSInstanceCRN}),
			wantErr: "spec.imageRegistry.cos.reference.id: Too long"},
		{name: "name_empty_rejected", cos: reference(map[string]any{"name": ""}),
			wantErr: "spec.imageRegistry.cos.reference.name: Invalid value"},
		{name: "name_of_257_characters_rejected", cos: reference(map[string]any{"name": strings.Repeat("n", 257)}),
			wantErr: "spec.imageRegistry.cos.reference.name: Too long"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := newROKSControlPlane(namespace)
			cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
			content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(cp)
			g.Expect(err).NotTo(HaveOccurred())
			object := &unstructured.Unstructured{Object: content}
			object.SetAPIVersion(controlplanev1.GroupVersion.String())
			object.SetKind("IBMCloudManagedControlPlane")
			g.Expect(unstructured.SetNestedMap(object.Object, tc.cos, "spec", "imageRegistry", "cos")).To(Succeed())

			expectAPIResult(g, testEnv.Create(ctx, object), tc.wantErr)
		})
	}
}

// TestIBMCloudManagedControlPlaneEmptySettingsRejected checks the shapes of spec.networkPlugin and spec.imageRegistry
// that a Go client never sends (omitempty, omitzero) but a manifest can: an empty network plugin names none and is
// refused rather than taken for IBM's default, and "imageRegistry: {}" names no instance (cos is required). Each object
// is sent unstructured, as kubectl apply of a manifest would send it, on an IKS control plane, so that a refusal can
// only come from the shape, never from the distribution.
func TestIBMCloudManagedControlPlaneEmptySettingsRejected(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-empty")
	for _, tc := range []struct {
		name    string
		field   string
		value   any
		wantErr string
	}{
		{name: "network_plugin_empty_rejected", field: "networkPlugin", value: "", wantErr: "spec.networkPlugin"},
		{name: "image_registry_empty_rejected", field: "imageRegistry", value: map[string]any{}, wantErr: "spec.imageRegistry.cos: Required value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(newIKSControlPlane(namespace))
			g.Expect(err).NotTo(HaveOccurred())
			object := &unstructured.Unstructured{Object: content}
			object.SetAPIVersion(controlplanev1.GroupVersion.String())
			object.SetKind("IBMCloudManagedControlPlane")
			g.Expect(unstructured.SetNestedField(object.Object, tc.value, "spec", tc.field)).To(Succeed())

			expectAPIResult(g, testEnv.Create(ctx, object), tc.wantErr)
		})
	}
}

// TestIBMCloudManagedControlPlaneVersionGrammar checks the MAJOR.MINOR rule of spec.version: only
// an IBM product minor is accepted; patch versions, a v prefix, the IBM _openshift suffix and leading zeros are not.
func TestIBMCloudManagedControlPlaneVersionGrammar(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-version")

	testCases := []struct {
		name    string
		version string
		wantErr string
	}{
		{name: "minor_accepted", version: "1.36"},
		{name: "minor_zero_accepted", version: "1.0"},
		{name: "patch_version_rejected", version: "1.36.5", wantErr: versionMessage},
		{name: "v_prefix_rejected", version: "v1.36", wantErr: versionMessage},
		// Shorter than MinLength, so the OpenAPI length check may answer before the CEL rule: match the field path.
		{name: "major_only_rejected", version: "1.", wantErr: "spec.version"},
		{name: "leading_zero_minor_rejected", version: "1.036", wantErr: versionMessage},
		{name: "leading_zero_major_rejected", version: "01.36", wantErr: versionMessage},
		{name: "build_suffix_rejected", version: "1.36_1537", wantErr: "spec.version"},
		// Longer than MaxLength, so the OpenAPI length check may answer before the CEL rule: match the field path.
		{name: "openshift_suffix_rejected", version: "4.21_openshift", wantErr: "spec.version"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := newIKSControlPlane(namespace)
			cp.Spec.Version = tc.version
			expectAPIResult(g, testEnv.Create(ctx, cp), tc.wantErr)
		})
	}
}

// TestIBMCloudManagedControlPlaneUpdateValidation covers the transition rules: immutability of distribution,
// ibmCloudClusterName and imageRegistry; presence symmetry of ibmCloudClusterName; effective-value immutability of
// endpoints.publicServiceEndpoint and endpoints.management; that controlPlaneEndpoint cannot be removed once set but
// can change (IBM can change a control plane URL and the controller follows it); that deletion.persistentStorage and
// deletion.registryBucket stay mutable within their enums, on either distribution. The minor step rule (+1 only, never
// down) needs the old and new values together with the gate and is the validating webhook's job, so here a raise and a
// lowering both pass CEL. outboundTrafficProtection is mutable in every direction; networkPlugin can be neither
// changed, added nor removed, and imageRegistry neither changed, added nor removed, whatever the distribution.
func TestIBMCloudManagedControlPlaneUpdateValidation(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-update")
	endpoint := controlplanev1.APIEndpoint{Host: "c111.us-south.containers.cloud.ibm.com", Port: 30101}

	testCases := []struct {
		name    string
		initial func() *controlplanev1.IBMCloudManagedControlPlane
		update  func(cp *controlplanev1.IBMCloudManagedControlPlane)
		wantErr string
	}{
		{
			name:    "distribution_immutable",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Distribution = controlplanev1.DistributionOpenShift
				cp.Spec.Version = "4.21"
			},
			wantErr: "distribution is immutable",
		},
		{
			name:    "version_raise_passes_cel",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "1.37" },
		},
		{
			// certificateAuthority.rotateAfter is mutable and removable: setting it requests a rotation, a later time asks
			// for another one, and removing it stops CAPIBM at the next step boundary.
			name:    "certificate_authority_rotate_after_set_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
			},
		},
		{
			name: "certificate_authority_rotate_after_changed_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(time.Date(2027, 5, 27, 9, 0, 0, 0, time.UTC))
			},
		},
		{
			name: "certificate_authority_rotate_after_removed_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.CertificateAuthority = controlplanev1.CertificateAuthoritySpec{}
			},
		},
		{
			// deletion.persistentStorage is mutable: CAPIBM reads it only when it sends IBM's DELETE, so it can be set
			// or changed at any time before the Cluster is deleted.
			name:    "persistent_storage_omitted_to_delete_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
			},
		},
		{
			name: "persistent_storage_delete_to_retain_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageRetain
			},
		},
		{
			name: "persistent_storage_delete_to_omitted_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Deletion = controlplanev1.DeletionSpec{} },
		},
		{
			name:    "persistent_storage_not_in_enum_on_update_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Deletion.PersistentStorage = "Keep" },
			wantErr: "Unsupported value: \"Keep\"",
		},
		{
			// deletion.registryBucket is mutable like persistentStorage: CAPIBM reads it only when it sends IBM's DELETE.
			name:    "registry_bucket_omitted_to_delete_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
			},
		},
		{
			name: "registry_bucket_delete_to_retain_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketRetain
			},
		},
		{
			name: "registry_bucket_delete_to_omitted_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Deletion = controlplanev1.DeletionSpec{} },
		},
		{
			// No rule ties the field to a distribution on update either: IBM decides what the choice means for a
			// cluster without a registry bucket, and CAPIBM sends it whenever it is set.
			name:    "registry_bucket_added_to_iks_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.RegistryBucket = controlplanev1.RegistryBucketDelete
			},
		},
		{
			name:    "registry_bucket_not_in_enum_on_update_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Deletion.RegistryBucket = "Keep" },
			wantErr: "Unsupported value: \"Keep\"",
		},
		{
			name:    "version_to_patch_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "1.37.1" },
			wantErr: versionMessage,
		},
		{
			name:    "version_to_other_major_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "4.22" },
			wantErr: distributionRuleMessage,
		},
		{
			name: "ibm_cloud_cluster_name_immutable",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.IBMCloudClusterName = "first-name"
				return cp
			},
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.IBMCloudClusterName = "second-name" },
			wantErr: "ibmCloudClusterName is immutable",
		},
		{
			name:    "ibm_cloud_cluster_name_added_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.IBMCloudClusterName = "late-name" },
			wantErr: clusterNamePresenceMessage,
		},
		{
			name: "ibm_cloud_cluster_name_removed_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.IBMCloudClusterName = "first-name"
				return cp
			},
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.IBMCloudClusterName = "" },
			wantErr: clusterNamePresenceMessage,
		},
		{
			name:    "image_registry_immutable",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = imageRegistryWithCOS(strings.Replace(testCOSInstanceCRN, "::", ":other::", 1))
			},
			wantErr: imageRegistryMessage,
		},
		{
			// The same instance by another identifier is still a change: IBM attached the instance at create, and CAPIBM
			// would not look the new reference up again.
			name:    "image_registry_reference_switched_from_crn_to_id_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = imageRegistryWithCOSReference(controlplanev1.COSInstanceIdentifier{ID: testCOSInstanceGUID})
			},
			wantErr: imageRegistryMessage,
		},
		{
			name: "image_registry_name_changed_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOSReference(controlplanev1.COSInstanceIdentifier{Name: "registry-cos"})
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = imageRegistryWithCOSReference(controlplanev1.COSInstanceIdentifier{Name: "other-cos"})
			},
			wantErr: imageRegistryMessage,
		},
		{
			name: "image_registry_unchanged_name_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOSReference(controlplanev1.COSInstanceIdentifier{Name: "registry-cos"})
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "4.22" },
		},
		// spec.imageRegistry is create-only at IBM: IBM attaches registry storage only when it creates the cluster, so
		// the field can be neither added nor removed later, whatever the distribution (the field-level rule above covers
		// a change; a transition rule does not run when the field is added or removed, so a spec-level rule does).
		{
			name:    "image_registry_removed_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
			},
			wantErr: imageRegistryPresence,
		},
		{
			name: "image_registry_added_to_openshift_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
			},
			wantErr: imageRegistryPresence,
		},
		{
			name:    "image_registry_added_to_kubernetes_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
			},
			wantErr: imageRegistryPresence,
		},
		{
			name: "image_registry_removed_from_kubernetes_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
			},
			wantErr: imageRegistryPresence,
		},
		{
			name: "image_registry_unchanged_on_kubernetes_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ImageRegistry = imageRegistryWithCOS(testCOSInstanceCRN)
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "1.37" },
		},
		{
			// Omitted means Enabled, so writing the effective value explicitly is not a change.
			name:    "public_endpoint_omitted_to_enabled_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointEnabled
			},
		},
		{
			name: "public_endpoint_enabled_to_omitted_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointEnabled
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints = controlplanev1.EndpointsSpec{}
			},
		},
		{
			name:    "public_endpoint_omitted_to_disabled_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
			},
			wantErr: publicEndpointMessage,
		},
		{
			name: "public_endpoint_disabled_to_omitted_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints = controlplanev1.EndpointsSpec{}
			},
			wantErr: publicEndpointMessage,
		},
		{
			name: "public_endpoint_disabled_to_enabled_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointEnabled
			},
			wantErr: publicEndpointMessage,
		},
		{
			// Omitted means Default, so writing the effective value explicitly is not a change.
			name:    "management_endpoint_omitted_to_default_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointDefault
			},
		},
		{
			name: "management_endpoint_default_to_omitted_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointDefault
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints = controlplanev1.EndpointsSpec{}
			},
		},
		{
			name:    "management_endpoint_omitted_to_vpe_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
			},
			wantErr: managementEndpointMessage,
		},
		{
			name: "management_endpoint_private_to_vpe_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
			},
			wantErr: managementEndpointMessage,
		},
		{
			// Removing the whole endpoints struct removes the field: the effective value goes back to Default.
			name: "management_endpoint_vpe_to_omitted_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointVirtualPrivateEndpoint
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Endpoints = controlplanev1.EndpointsSpec{}
			},
			wantErr: managementEndpointMessage,
		},
		{
			// The rule compares only the management endpoint: another change of the spec passes it.
			name: "management_endpoint_kept_while_spec_changes_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.Endpoints.PublicServiceEndpoint = controlplanev1.PublicServiceEndpointDisabled
				cp.Spec.Endpoints.Management = controlplanev1.ManagementEndpointPrivate
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.Deletion.PersistentStorage = controlplanev1.PersistentStorageDelete
			},
		},
		{
			name:    "control_plane_endpoint_set_once_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.ControlPlaneEndpoint = endpoint },
		},
		{
			name: "control_plane_endpoint_rewritten_unchanged_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = endpoint
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.ControlPlaneEndpoint = endpoint },
		},
		{
			// IBM can move a control plane, for example from a NodePort to port 443 on an OpenShift 4.21 to 4.22 update
			// in some regions (confirmed by the IKS API team, 2026-11-23); the controller follows it. The host is
			// illustrative.
			name: "control_plane_endpoint_changed_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = endpoint
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{Host: "iksclusterid00000001.api.us-south.containers.cloud.ibm.com", Port: 443}
			},
		},
		{
			name: "control_plane_endpoint_removed_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.ControlPlaneEndpoint = endpoint
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.ControlPlaneEndpoint = controlplanev1.APIEndpoint{}
			},
			wantErr: endpointRemovalMessage,
		},
		// spec.outboundTrafficProtection is mutable in every direction: CAPIBM changes the IBM cluster to it.
		{
			name:    "outbound_traffic_protection_set_to_disabled_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
			},
		},
		{
			name: "outbound_traffic_protection_disabled_to_enabled_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newROKSControlPlane(namespace)
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionEnabled
			},
		},
		{
			name: "outbound_traffic_protection_removed_allowed",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane {
				cp := newIKSControlPlane(namespace)
				cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
				return cp
			},
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.OutboundTrafficProtection = "" },
		},
		// spec.networkPlugin is create-only at IBM: no change, no addition, no removal, whatever the distribution.
		{
			name:    "network_plugin_unchanged_allowed",
			initial: roksWithNetworkPlugin(namespace, "4.21", controlplanev1.NetworkPluginOVNKubernetes),
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "4.22" },
		},
		{
			name:    "network_plugin_changed_rejected",
			initial: roksWithNetworkPlugin(namespace, "4.21", controlplanev1.NetworkPluginCalico),
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
			},
			wantErr: networkPluginMessage,
		},
		{
			// Omitted means IBM's choice, which is not the same as asking for Calico: IBM may change its default.
			name:    "network_plugin_added_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newROKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginCalico
			},
			wantErr: networkPluginMessage,
		},
		{
			name:    "network_plugin_removed_rejected",
			initial: roksWithNetworkPlugin(namespace, "4.21", controlplanev1.NetworkPluginCalico),
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.NetworkPlugin = "" },
			wantErr: networkPluginMessage,
		},
		{
			name:    "network_plugin_added_to_kubernetes_rejected",
			initial: func() *controlplanev1.IBMCloudManagedControlPlane { return newIKSControlPlane(namespace) },
			update: func(cp *controlplanev1.IBMCloudManagedControlPlane) {
				cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginCalico
			},
			wantErr: networkPluginMessage,
		},
		{
			name:    "network_plugin_changed_on_kubernetes_rejected",
			initial: iksWithNetworkPlugin(namespace, controlplanev1.NetworkPluginCalico),
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.NetworkPlugin = "Cilium" },
			wantErr: networkPluginMessage,
		},
		{
			name:    "network_plugin_unchanged_on_kubernetes_allowed",
			initial: iksWithNetworkPlugin(namespace, controlplanev1.NetworkPluginCalico),
			update:  func(cp *controlplanev1.IBMCloudManagedControlPlane) { cp.Spec.Version = "1.37" },
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := tc.initial()
			g.Expect(testEnv.Create(ctx, cp)).To(Succeed())
			tc.update(cp)
			expectAPIResult(g, testEnv.Update(ctx, cp), tc.wantErr)
		})
	}
}

// listedWorkerIDs returns n distinct worker IDs in IBM's form, sorted, for a listing of the cluster's workers. n is the
// number of IDs.
func listedWorkerIDs(n int) []string {
	ids := make([]string, 0, n)
	for i := range n {
		ids = append(ids, fmt.Sprintf("kube-d0000000000000000000-mycluster-default-%08d", i))
	}
	return ids
}

// TestIBMCloudManagedControlPlaneStatusValidation proves that the status schema accepts every field the CAPI control plane
// contract and the controller write, and enforces the bounds the controller relies on.
func TestIBMCloudManagedControlPlaneStatusValidation(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmcp-status")
	now := metav1.Now()

	testCases := []struct {
		name    string
		status  controlplanev1.IBMCloudManagedControlPlaneStatus
		wantErr string
	}{
		{
			name: "contract_and_cache_fields_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				Conditions: []metav1.Condition{{
					Type:               controlplanev1.IBMCloudManagedControlPlaneAvailableCondition,
					Status:             metav1.ConditionTrue,
					Reason:             controlplanev1.IBMCloudManagedControlPlaneAvailableReason,
					LastTransitionTime: now,
				}},
				Initialization:              controlplanev1.IBMCloudManagedControlPlaneInitializationStatus{ControlPlaneInitialized: ptr.To(true)},
				ExternalManagedControlPlane: ptr.To(true),
				Versions:                    []controlplanev1.StatusVersion{{Version: "v1.36.5+IKS"}},
				Version:                     "v1.36.5+IKS",
				ClusterID:                   "d0000000000000000000",
				ClusterCRN:                  "crn:v1:bluemix:public:containers-kubernetes:us-south:a/00000000000000000000000000000000:d0000000000000000000::",
				CreateIntent: controlplanev1.CreateIntent{
					ClusterName:         "my-cluster",
					InFlightAttemptTime: now,
				},
				NonCriticalCreateErrorCodes: []string{"E49df"},
				DeletionRequestTime:         now,
				DeletionRequest:             controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageDelete},
				VersionUpdateRequest: controlplanev1.VersionUpdateRequest{
					Version:         "1.37",
					LastRequestTime: now,
					Attempts:        1,
				},
				State:              "normal",
				ControlPlaneState:  "deployed",
				ControlPlaneHealth: "normal",
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					Current:        "1.36.5_1537",
					Target:         "1.36.5_1537",
					EndOfSupport:   "2027-06-30",
					Available:      []string{"1.37", "1.38"},
					AvailablePatch: "1.36.6_1550",
				},
				OutboundTrafficProtection: controlplanev1.OutboundTrafficProtectionEnabled,
				OutboundTrafficProtectionChange: controlplanev1.OutboundTrafficProtectionChange{
					Value:           controlplanev1.OutboundTrafficProtectionDisabled,
					LastRequestTime: now,
					Attempts:        1,
					AcceptedTime:    now,
				},
				NetworkPlugin: "Calico",
				COSInstance:   controlplanev1.ResolvedCOSInstance{CRN: testCOSInstanceCRN, ID: testCOSInstanceGUID, Name: "registry-cos"},
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter:              now,
					StartTime:                   now,
					CreateRequestTime:           now,
					CreateAttempts:              1,
					ReplaceWorkersCreatedBefore: now,
					Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now, Step: "create_in_progress",
						IDs: []string{"kube-d0000000000000000000-mycluster-default-0000015f"}},
					RotateRequestTime: now,
					CompletionTime:    now,
					Step:              "rotation_complete",
				}},
			},
		},
		{
			// The CRN is what CAPIBM sends to IBM; a record without it records nothing usable.
			name: "cos_instance_without_crn_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				COSInstance: controlplanev1.ResolvedCOSInstance{ID: testCOSInstanceGUID, Name: "registry-cos"},
			},
			wantErr: "status.cosInstance.crn: Required value",
		},
		{
			// A record always names the rotateAfter it serves.
			name: "ca_rotation_without_requested_after_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					StartTime: now, Step: "create_in_progress"}},
			},
			wantErr: "status.certificateAuthority.rotation.requestedAfter: Required value",
		},
		{
			name: "ca_rotation_negative_create_attempts_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, CreateAttempts: -1}},
			},
			wantErr: "status.certificateAuthority.rotation.createAttempts: Invalid value",
		},
		{
			// IBM's status values are short codes; a longer value is not one CAPIBM records.
			name: "ca_rotation_step_longer_than_an_ibm_code_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Step: "CA certificate rotation complete."}},
			},
			wantErr: "status.certificateAuthority.rotation.step: Too long",
		},
		{
			// IBM's listing of the workers at the rotation's start names the step it was taken in: only the two steps
			// in which CAPIBM lists them, because the pools read the listing differently in each.
			name: "ca_rotation_workers_of_another_step_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now, Step: "rotating"}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.step: Unsupported value",
		},
		{
			name: "ca_rotation_workers_without_list_time_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{Step: "create_in_progress"}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.listTime: Required value",
		},
		{
			name: "ca_rotation_workers_with_a_duplicate_id_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now,
						Step: "ready_for_rotation", IDs: []string{"w1", "w1"}}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.ids[1]: Duplicate value",
		},
		{
			// The record holds up to CARotationMaxListedWorkers IDs (twice the 500 workers IBM documents per cluster); the
			// controller records a longer listing without IDs, so the API refuses more.
			name: "ca_rotation_workers_with_1000_ids_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now,
						Step: "create_in_progress", IDs: listedWorkerIDs(1000)}}},
			},
		},
		{
			name: "ca_rotation_workers_with_1001_ids_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now,
						Step: "create_in_progress", IDs: listedWorkerIDs(1001)}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.ids: Too many",
		},
		{
			name: "ca_rotation_workers_with_an_empty_id_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now,
						Step: "create_in_progress", IDs: []string{""}}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.ids[0]: Invalid value",
		},
		{
			name: "ca_rotation_workers_with_an_id_longer_than_128_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CertificateAuthority: controlplanev1.CertificateAuthorityStatus{Rotation: controlplanev1.CertificateAuthorityRotation{
					RequestedAfter: now, Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: now,
						Step: "create_in_progress", IDs: []string{strings.Repeat("w", 129)}}}},
			},
			wantErr: "status.certificateAuthority.rotation.workers.ids[0]: Too long",
		},
		{
			name: "outbound_traffic_protection_change_without_attempts_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				OutboundTrafficProtectionChange: controlplanev1.OutboundTrafficProtectionChange{
					Value: controlplanev1.OutboundTrafficProtectionDisabled, LastRequestTime: now,
				},
			},
			wantErr: "status.outboundTrafficProtectionChange.attempts: Required value",
		},
		{
			name: "outbound_traffic_protection_change_without_value_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				OutboundTrafficProtectionChange: controlplanev1.OutboundTrafficProtectionChange{LastRequestTime: now, Attempts: 1},
			},
			wantErr: "status.outboundTrafficProtectionChange.value: Required value",
		},
		{
			// The controller maps IBM's lower-case value and omits one it does not know.
			name: "outbound_traffic_protection_raw_ibm_value_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				OutboundTrafficProtection: "enabled",
			},
			wantErr: "status.outboundTrafficProtection: Unsupported value",
		},
		{
			// IBM Cloud was observed to report masterHealth "" right after the control plane reports Ready; the empty
			// value is simply omitted.
			name: "control_plane_state_without_health_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneState: "deployed",
			},
		},
		{
			name: "two_versions_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				Versions: []controlplanev1.StatusVersion{{Version: "v1.36.5+IKS"}, {Version: "v1.36.6+IKS"}},
			},
			wantErr: "status.versions: Too many",
		},
		{
			name: "control_plane_update_without_attempts_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				VersionUpdateRequest: controlplanev1.VersionUpdateRequest{Version: "1.37", LastRequestTime: now},
			},
			wantErr: "status.versionUpdateRequest.attempts: Required value",
		},
		{
			// The record of an OpenShift cluster names both choices of its DELETE.
			name: "deletion_request_with_both_choices_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				DeletionRequestTime: now,
				DeletionRequest: controlplanev1.DeletionRequest{PersistentStorage: controlplanev1.PersistentStorageRetain,
					RegistryBucket: controlplanev1.RegistryBucketDelete},
			},
		},
		{
			// Every DELETE carries a persistent storage choice, so a record without one is not a record of a DELETE.
			name: "deletion_request_without_persistent_storage_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				DeletionRequest: controlplanev1.DeletionRequest{RegistryBucket: controlplanev1.RegistryBucketDelete},
			},
			wantErr: "status.deletionRequest.persistentStorage: Required value",
		},
		{
			// The record holds what the DELETE asked for, which is always Retain or Delete.
			name: "deletion_request_with_an_unknown_choice_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				DeletionRequest: controlplanev1.DeletionRequest{PersistentStorage: "delete"},
			},
			wantErr: "status.deletionRequest.persistentStorage: Unsupported value",
		},
		{
			name: "create_intent_without_cluster_name_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CreateIntent: controlplanev1.CreateIntent{InFlightAttemptTime: now},
			},
			wantErr: "status.createIntent.clusterName: Required value",
		},
		{
			// The intent records a name sent to IBM, and IBM refuses names longer than 32 characters.
			name: "create_intent_cluster_name_longer_than_ibm_allows_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				CreateIntent: controlplanev1.CreateIntent{ClusterName: "a" + strings.Repeat("b", 32), InFlightAttemptTime: now},
			},
			wantErr: "status.createIntent.clusterName: Too long",
		},
		{
			// The controller writes each offered minor once (the list is a set).
			name: "available_versions_with_a_duplicate_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					Available: []string{"1.37", "1.37"},
				},
			},
			wantErr: "status.controlPlaneVersion.available[1]: Duplicate value",
		},
		{
			name: "available_versions_beyond_the_bound_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					Available: []string{"1.37", "1.38", "1.39", "1.40", "1.41", "1.42", "1.43", "1.44", "1.45",
						"1.46", "1.47", "1.48", "1.49", "1.50", "1.51", "1.52", "1.53"},
				},
			},
			wantErr: "status.controlPlaneVersion.available: Too many",
		},
		{
			// MAJOR.MINOR only, as spec.version: a fix pack is never listed.
			name: "available_version_longer_than_a_minor_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					Available: []string{"1.37.1_1517"},
				},
			},
			wantErr: "status.controlPlaneVersion.available[0]: Too long",
		},
		{
			// The OpenShift fork after 4.22 lists a minor of a new major.
			name: "available_versions_of_the_openshift_fork_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					Available: []string{"4.23", "5.0"},
				},
			},
		},
		{
			name: "available_patch_of_an_openshift_control_plane_accepted",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					AvailablePatch: "4.22.17_1545_openshift",
				},
			},
		},
		{
			name: "available_patch_beyond_the_bound_rejected",
			status: controlplanev1.IBMCloudManagedControlPlaneStatus{
				ControlPlaneVersion: controlplanev1.ControlPlaneVersionStatus{
					AvailablePatch: strings.Repeat("1", 65),
				},
			},
			wantErr: "status.controlPlaneVersion.availablePatch: Too long",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := newIKSControlPlane(namespace)
			g.Expect(testEnv.Create(ctx, cp)).To(Succeed())
			cp.Status = tc.status
			expectAPIResult(g, testEnv.Status().Update(ctx, cp), tc.wantErr)
		})
	}
}
