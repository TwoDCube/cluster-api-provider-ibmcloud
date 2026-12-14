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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// This file is the control plane of a managed cluster. Rules that need other objects (the initial pool's size, a
// spec.version IBM offers) are controller guards, not schema rules, because CEL sees only this object. Nothing in the
// spec is specific to one distribution: which distribution, version or worker operating system accepts a setting of
// the control plane (a network plugin, registry storage) is IBM's current offer, and IBM, not CAPIBM, decides what
// happens to a setting it does not offer for the cluster, so the API validates only the form of such a setting and an
// IBM offer that changes needs no API change. The entitlement of an IBMCloudManagedMachinePool is handled the same way,
// except that its API lists the one entitlement CAPIBM knows.

func init() {
	objectTypes = append(objectTypes, &IBMCloudManagedControlPlane{}, &IBMCloudManagedControlPlaneList{})
}

const (
	// IBMCloudManagedControlPlaneFinalizer lets the controller delete the IBM cluster before the object goes away.
	IBMCloudManagedControlPlaneFinalizer = "ibmcloudmanagedcontrolplane.controlplane.cluster.x-k8s.io"

	// KubeconfigAnnotationPrefix prefixes the controller-owned metadata annotations on <cluster>-kubeconfig.
	KubeconfigAnnotationPrefix = "ibmcloudmanaged.controlplane.cluster.x-k8s.io/"

	// KubeconfigClusterIDAnnotation records the IBM cluster that issued the credential in the Secret. clusterctl move
	// carries the Secret with the control plane, so this is the durable copy of status.clusterID.
	KubeconfigClusterIDAnnotation = KubeconfigAnnotationPrefix + "cluster-id"

	// CreateHoldAnnotation is written by the IBMCloudManagedControlPlane controller, on the control plane, after IBM
	// definitively refused a create request (400, 401, 403, 422, A0656, or E0007 with no cluster found). Its value is a
	// time in RFC 3339 (UTC) before which the controller sends no new create request: the refusal changes status, and
	// without the hold the reconcile that change triggers would send the same request at once. The controller removes it
	// with its next create request and once the control plane is bound to an IBM cluster. It is an annotation, like the
	// kubeconfig annotations (KubeconfigAnnotationPrefix), because no status field is spent on it. Its effect is bounded:
	// the controller ignores a value more than 12 minutes ahead (its create refusal hold) and ends the hold on any spec
	// change, so an edit shifts the next create request by at most 12 minutes and can never stop creates.
	CreateHoldAnnotation = "ibmcloudmanaged.controlplane.cluster.x-k8s.io/create-hold-until"
)

// Distribution selects the IBM Cloud offering.
// +kubebuilder:validation:Enum=Kubernetes;OpenShift
type Distribution string

const (
	// DistributionKubernetes is IBM Cloud Kubernetes Service (IKS).
	DistributionKubernetes Distribution = "Kubernetes"
	// DistributionOpenShift is Red Hat OpenShift on IBM Cloud (ROKS).
	DistributionOpenShift Distribution = "OpenShift"
)

// PublicServiceEndpointPolicy enables or disables the public control plane endpoint at creation.
// +kubebuilder:validation:Enum=Enabled;Disabled
type PublicServiceEndpointPolicy string

const (
	// PublicServiceEndpointEnabled gives the control plane a public service endpoint; it is also the meaning of an
	// omitted endpoints.publicServiceEndpoint.
	PublicServiceEndpointEnabled PublicServiceEndpointPolicy = "Enabled"
	// PublicServiceEndpointDisabled makes the cluster private-only. Verified against IBM Cloud for IKS, managed from a
	// management cluster inside the cluster's VPC. For OpenShift, the private control plane was observed to serve IBM's
	// control plane URL with a publicly trusted certificate and to accept IBM's admin certificate from inside the
	// cluster's VPC, but CAPIBM managing a private-only OpenShift cluster end to end is not yet verified.
	PublicServiceEndpointDisabled PublicServiceEndpointPolicy = "Disabled"
)

// ManagementEndpoint selects the IBM control plane endpoint through which CAPIBM manages the cluster: the server of the
// kubeconfig Secret, spec.controlPlaneEndpoint and the address CAPIBM probes. The management cluster must be able to
// reach the selected endpoint; CAPIBM never falls back to another one.
// +kubebuilder:validation:Enum=Default;Private;VirtualPrivateEndpoint
type ManagementEndpoint string

const (
	// ManagementEndpointDefault uses IBM's control plane URL (getCluster's masterURL, the server of IBM's default admin
	// kubeconfig): the public service endpoint of a cluster with one, the private control plane URL of a private-only
	// cluster.
	// It is also the meaning of an omitted endpoints.management.
	ManagementEndpointDefault ManagementEndpoint = "Default"
	// ManagementEndpointPrivate uses IBM's private service endpoint URL (getCluster's
	// serviceEndpoints.privateServiceEndpointURL; IBM's admin kubeconfig with endpointType=private). The management
	// cluster must reach IBM's private service network: it runs in IBM Cloud, or connects through a Transit Gateway, a
	// VPN or Direct Link.
	ManagementEndpointPrivate ManagementEndpoint = "Private"
	// ManagementEndpointVirtualPrivateEndpoint uses the URL of the cluster's virtual private endpoint (VPE) gateway in
	// its VPC (getCluster's virtualPrivateEndpointURL; IBM's admin kubeconfig with endpointType=vpe). The management
	// cluster must run in the cluster's VPC or in a network connected to it, and the VPE gateway's security group must
	// admit it.
	ManagementEndpointVirtualPrivateEndpoint ManagementEndpoint = "VirtualPrivateEndpoint"
)

// PersistentStoragePolicy selects what CAPIBM asks IBM to do with the persistent storage of the cluster when CAPIBM
// deletes the IBM cluster. It sets the deleteResources parameter of IBM's cluster DELETE, the API form of
// "ibmcloud ks cluster rm --delete-storage".
// +kubebuilder:validation:Enum=Retain;Delete
type PersistentStoragePolicy string

const (
	// PersistentStorageRetain asks IBM to keep the persistent storage (deleteResources=false); it is also the meaning of
	// an omitted deletion.persistentStorage.
	PersistentStorageRetain PersistentStoragePolicy = "Retain"
	// PersistentStorageDelete asks IBM to delete the persistent storage with the cluster (deleteResources=true). Deleted
	// data cannot be recovered. IBM deletes nothing that the cluster does not own (confirmed by the IKS API team), so
	// statically provisioned storage remains; on IBM Cloud, storage of storage classes with reclaimPolicy Retain and
	// VPC Block snapshots were also observed to remain (see DeletionSpec.PersistentStorage).
	PersistentStorageDelete PersistentStoragePolicy = "Delete"
)

// OutboundTrafficProtectionPolicy turns IBM's outbound traffic protection of the cluster's workers on or off. It sets
// disableOutboundTrafficProtection of IBM's cluster create, and IBM's outbound traffic protection operation (the API form
// of "ibmcloud ks vpc outbound-traffic-protection enable|disable") afterwards.
// +kubebuilder:validation:Enum=Enabled;Disabled
type OutboundTrafficProtectionPolicy string

const (
	// OutboundTrafficProtectionEnabled lets IBM block the public outbound traffic of the workers: they reach IBM's own
	// services (such as IBM Cloud Container Registry and Cloud Object Storage) through private endpoints, and nothing on
	// the public internet, whatever public gateway their subnets have. It is IBM's default for VPC clusters created at IKS
	// 1.30 and later and ROKS 4.15 and later, and what a cluster created with an omitted spec.outboundTrafficProtection
	// gets.
	OutboundTrafficProtectionEnabled OutboundTrafficProtectionPolicy = "Enabled"
	// OutboundTrafficProtectionDisabled lets the workers reach public destinations, through a public gateway of their
	// subnets, for example to pull images from public registries.
	OutboundTrafficProtectionDisabled OutboundTrafficProtectionPolicy = "Disabled"
)

// NetworkPlugin is the container network plugin (CNI) of a cluster in IBM's own name for it, which IBM's cluster create
// takes verbatim (createCluster's networkPlugin; the values IBM's CLI documents for --cni). It is not an enum: the
// values are IBM's, and which plugin IBM offers for which distribution, version and worker operating system is IBM's
// current offer: IBM, not CAPIBM, decides what happens to a plugin it does not offer for the cluster. The constants are
// the values IBM documents today.
type NetworkPlugin string

const (
	// NetworkPluginCalico is Calico, IBM's default today.
	NetworkPluginCalico NetworkPlugin = "Calico"
	// NetworkPluginOVNKubernetes is OVN-Kubernetes. IBM documents it today for OpenShift 4.20 and later with RHCOS
	// workers (IBM docs openshift cni.md, last updated 2026-11-10); IBM decides where it offers it, and CAPIBM does not
	// check that. CAPIBM knows the value because OVN-Kubernetes uses address ranges that no zone subnet may overlap,
	// which CAPIBM checks before it creates the cluster or a pool (spec.networkPlugin), also for a spelling of the value
	// that differs only in case.
	NetworkPluginOVNKubernetes NetworkPlugin = "OVNKubernetes"
)

// RegistryBucketPolicy selects what CAPIBM asks IBM to do with the bucket of the cluster's internal image registry,
// which IBM created in the Cloud Object Storage instance of spec.imageRegistry.cos, when CAPIBM deletes the IBM cluster.
// It decides the deleteOpenShiftRegistryCOSBucket parameter of IBM's cluster DELETE (IBM's own name for it).
// +kubebuilder:validation:Enum=Retain;Delete
type RegistryBucketPolicy string

const (
	// RegistryBucketRetain asks IBM to keep the registry bucket: IBM's DELETE carries no
	// deleteOpenShiftRegistryCOSBucket, and IBM's default without it keeps the bucket and its service key, the outcome
	// of the IBM Cloud CLI's `cluster rm -f` without --delete-openshift-registry-cos-bucket. It is also the meaning of
	// an omitted deletion.registryBucket.
	RegistryBucketRetain RegistryBucketPolicy = "Retain"
	// RegistryBucketDelete asks IBM to delete the registry bucket, with the images in it, and the service key IBM
	// created for it (deleteOpenShiftRegistryCOSBucket=true, what the IBM Cloud CLI's `cluster rm
	// --delete-openshift-registry-cos-bucket` asks for). Deleted images cannot be recovered.
	RegistryBucketDelete RegistryBucketPolicy = "Delete"
)

// IBMCloudManagedControlPlaneSpec is one IKS or ROKS cluster on VPC Gen2. Its version is the CAPI contract's
// spec.version, filled with the IBM product minor rather than a Kubernetes semantic version: IBM selects the patch, so
// the only version a user controls is the minor ("1.36", "4.21"), and for OpenShift that minor is an OpenShift one.
//
// The distribution rule is spec-level because it compares two fields. It tells the two products apart by version only
// (Kubernetes is 1.x, OpenShift any other major): it does not name OpenShift's majors, because IBM's versions fork
// after OpenShift 4.22 into 4.23 and 5.0, and IBM's upgrade path of each cluster, not the API, says which version comes
// next (Confirmed by the IKS API team, 2026-11-23); which versions a new cluster can be created with is IBM's list of
// offered versions, which the controller checks before it creates. It ties no other field to the distribution: which
// distribution accepts networkPlugin, imageRegistry or deletion.registryBucket is IBM's offer, not a rule of this API.
//
// The other rules below are spec-level on purpose: a field-level transition rule does not run when the field is added
// or removed after creation, which is exactly what the presence and effective-value rules must catch. The
// controlPlaneEndpoint rule is a transition rule and does not run on create, so a user CAN set controlPlaneEndpoint at
// create (clusterctl move and restores must). Its presence is only a never-recreate marker: it never proves ownership.
// The rule forbids removing it but allows changing it, because IBM can change a cluster's control plane URL (confirmed
// by the IKS API team, 2026-11-23: for example from a NodePort to port 443 when an OpenShift control plane goes from
// 4.21 to 4.22 in some regions), and the controller keeps the field equal to it. The networkPlugin rule compares
// effective values, and the imageRegistry rule presence (its field-level rule catches a change), because IBM applies
// both only when it creates the cluster.
// +kubebuilder:validation:XValidation:rule="self.distribution == 'Kubernetes' ? self.version.startsWith('1.') : !self.version.startsWith('1.')",message="distribution Kubernetes needs a 1.x version; distribution OpenShift needs an OpenShift version (not a 1.x Kubernetes version)"
// +kubebuilder:validation:XValidation:rule="has(self.ibmCloudClusterName) == has(oldSelf.ibmCloudClusterName)",message="ibmCloudClusterName cannot be added or removed after creation"
// +kubebuilder:validation:XValidation:rule="(has(self.endpoints) && has(self.endpoints.publicServiceEndpoint) ? self.endpoints.publicServiceEndpoint : 'Enabled') == (has(oldSelf.endpoints) && has(oldSelf.endpoints.publicServiceEndpoint) ? oldSelf.endpoints.publicServiceEndpoint : 'Enabled')",message="endpoints.publicServiceEndpoint is immutable: CAPIBM does not switch it after creation; IBM switches it only with a refresh of the control plane that moves IBM's masterURL, which Cluster API copied into the Cluster once"
// +kubebuilder:validation:XValidation:rule="(has(self.endpoints) && has(self.endpoints.management) ? self.endpoints.management : 'Default') == (has(oldSelf.endpoints) && has(oldSelf.endpoints.management) ? oldSelf.endpoints.management : 'Default')",message="endpoints.management is immutable: Cluster API copies spec.controlPlaneEndpoint into the Cluster only once, so the endpoint CAPIBM manages the cluster through is chosen at creation"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.controlPlaneEndpoint) || has(self.controlPlaneEndpoint)",message="controlPlaneEndpoint cannot be removed once set: it marks the IBM cluster as existing"
// +kubebuilder:validation:XValidation:rule="has(self.networkPlugin) == has(oldSelf.networkPlugin) && (!has(self.networkPlugin) || self.networkPlugin == oldSelf.networkPlugin)",message="networkPlugin is immutable and cannot be added or removed after creation: IBM sets the network plugin only when it creates the cluster"
// +kubebuilder:validation:XValidation:rule="has(self.imageRegistry) == has(oldSelf.imageRegistry)",message="imageRegistry cannot be added or removed after creation: IBM attaches registry storage only when it creates the cluster"
type IBMCloudManagedControlPlaneSpec struct {
	// distribution selects IKS (Kubernetes) or ROKS (OpenShift). Immutable.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="distribution is immutable"
	Distribution Distribution `json:"distribution,omitempty"`

	// version is the IBM product minor, MAJOR.MINOR without a "v" prefix: "1.36" for Kubernetes, "4.21" for
	// OpenShift. IBM deploys the newest patch of that minor and applies later control plane patches itself; a patch
	// cannot be chosen, and CAPIBM never requests or tracks control plane patches (it reports them in status). To
	// upgrade the control plane, raise it to a minor that IBM's upgrade path lists for this cluster, which
	// status.controlPlaneVersion.available shows (for example 1.37 for a 1.36 control plane, or 4.23 or 5.0 for an
	// OpenShift 4.22 control plane); CAPIBM requests no other. While a control plane update to a newer minor is in
	// progress (status.controlPlaneVersion.target names that minor, or CAPIBM's request waits with VersionUpToDate
	// UpgradePending), it can only be set to that update's minor or back to the control plane's: an update in progress
	// cannot be redirected, and CAPIBM runs no unattended upgrade chains, so the next minor is chosen once
	// status.controlPlaneVersion.current reports the new one. It can never go down. The controller never writes this
	// field.
	//
	// This is the CAPI contract's spec.version, deliberately not in the contract's Kubernetes "vX.Y.Z" form: the value
	// is what IBM accepts and lists, minor-only as CAPA's AWSManagedControlPlane accepts "1.29", and for OpenShift an
	// OpenShift version as CAPA's ROSAControlPlane holds. Cluster API reads spec.version only for ClusterClass
	// topologies, which this kind does not support; status.versions and status.version carry the Kubernetes version
	// the API server reports, and status.controlPlaneVersion.current the full IBM version.
	// +required
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=8
	// +kubebuilder:validation:XValidation:rule="self.matches('^[1-9][0-9]*[.](0|[1-9][0-9]*)$')",message="version must be MAJOR.MINOR without a v prefix, for example 1.36 or 4.21: IBM always applies the newest patch, so patch versions, a v prefix, _openshift and build suffixes are not accepted"
	Version string `json:"version,omitempty"`

	// networkPlugin is the container network plugin (CNI) that CAPIBM asks IBM for when it creates the cluster, in IBM's
	// own name for it, for example Calico or OVNKubernetes (the values IBM's CLI documents for --cni). The values are
	// IBM's and are not listed here, because IBM's list changes with its releases: the API checks only the form, and IBM
	// validates the value. The form is IBM's way of writing its plugin names, a letter and then letters and digits, so
	// that a value with a space or a separator (for example "OVN-Kubernetes") is refused before it reaches IBM; should
	// IBM ever name a plugin otherwise, relaxing the pattern is a compatible change. At most 32 characters, the bound of
	// status.networkPlugin. Which plugin IBM offers for which distribution, version and worker operating system is IBM's
	// offer, and CAPIBM does not check it: CAPIBM sends the value whenever it is set, for either distribution, and IBM
	// decides. Today IBM documents OVNKubernetes for OpenShift 4.20 and later with RHCOS workers (IBM's default
	// operating system on ROKS). Whether IBM refuses or ignores a plugin it does not offer for the cluster is not
	// verified: a refusal of the create is reported on IBMClusterProvisioned (InvalidConfiguration, with the
	// IBMCreateRefused event carrying IBM's description), and status.networkPlugin reports the plugin IBM runs, so it
	// shows a value IBM ignored. Omitted means IBM's default (Calico today): CAPIBM sends no value, so IBM chooses. With
	// OVNKubernetes, no subnet of the VPC may overlap the ranges OVN-Kubernetes uses on IBM Cloud (100.64.0.0/16,
	// 100.88.0.0/16 and 169.254.64.0/18), or pod networking fails, and IBM does not refuse such a create: CAPIBM checks
	// the zone subnets of the IBMCloudManagedCluster before it creates the cluster, and those of a pool before it creates
	// the pool, whatever the distribution. Immutable, and it cannot be added or removed after creation: IBM sets the
	// plugin only when it creates the cluster, so another plugin needs a new Cluster.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Za-z][A-Za-z0-9]*$`
	NetworkPlugin NetworkPlugin `json:"networkPlugin,omitempty"`

	// imageRegistry configures the storage of the cluster's internal image registry: the Cloud Object Storage instance
	// that CAPIBM names to IBM when it creates the cluster, and in which IBM creates the registry bucket. Whether a
	// distribution needs, accepts or ignores registry storage is IBM's offer, and CAPIBM does not check it: CAPIBM
	// resolves the reference and sends the instance's CRN whenever this field is set, for either distribution, and
	// IBM's answer decides. Today IBM requires such an instance for an OpenShift (ROKS) cluster on VPC and refuses the
	// create without it (HTTP 400, E7278), which IBMClusterProvisioned reports as InvalidConfiguration, so set it on
	// every OpenShift control plane whose IBM cluster CAPIBM is to create (the ROKS templates do). Immutable, and it
	// cannot be added or removed after creation: IBM attaches the instance only when it creates the cluster, so after
	// such a refusal, which creates nothing, the fix is a new Cluster whose control plane sets it.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="imageRegistry is immutable: IBM attaches registry storage only at creation"
	ImageRegistry ImageRegistrySpec `json:"imageRegistry,omitempty,omitzero"`

	// ibmCloudClusterName is the IBM Cloud cluster name. Omitted means the owning CAPI Cluster's metadata.name; that
	// derivation never changes in this API version. IBM's rule, which its API enforces when the cluster is created:
	// 1 to 32 characters, starting with a letter (a-z or A-Z), then letters, digits, '-', '_' and '.'; unique in the
	// account across regions. Keep the first 24 characters unique: re-creating the same prefix five times in seven
	// days hits the Let's Encrypt limit for the Ingress subdomain. Immutable.
	// When this field is omitted, the Cluster's name must follow IBM's rule too, and a Cluster name may be longer than
	// 32 characters or start with a digit: the admission webhook then rejects the control plane, or, when it cannot
	// tell the Cluster yet, the controller stops with InvalidConfiguration before any IBM call. A valid omitted name
	// gets an admission warning instead, because CAPI Cluster names are unique only per namespace; management clusters
	// with several namespaces should use a convention such as <namespace>-<name>.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="self.matches('^[a-zA-Z][a-zA-Z0-9._-]*$')",message="ibmCloudClusterName must start with a letter (a-z or A-Z) and contain only letters, digits, '-', '_' and '.' (IBM's cluster name rule; at most 32 characters)"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="ibmCloudClusterName is immutable"
	IBMCloudClusterName string `json:"ibmCloudClusterName,omitempty"`

	// endpoints configures the control plane service endpoints at creation and the one CAPIBM manages the cluster
	// through.
	// +optional
	Endpoints EndpointsSpec `json:"endpoints,omitempty,omitzero"`

	// outboundTrafficProtection is Enabled or Disabled: whether IBM blocks the public outbound traffic of the cluster's
	// workers. Enabled is IBM's default for VPC clusters (IKS 1.30 and later, ROKS 4.15 and later): the workers reach
	// IBM's own services through private endpoints, but no public registry or other public destination, whatever public
	// gateway their subnets have. Disabled lets them reach public destinations through the public gateways of their
	// subnets; without a public gateway they still reach none. When set, CAPIBM keeps the cluster at this value: it sends
	// it with the create, and changes the cluster to it with IBM's outbound traffic protection operation whenever IBM
	// reports the other value (a new spec value, a change made outside CAPIBM such as "ibmcloud ks vpc
	// outbound-traffic-protection", or an existing cluster this control plane binds), once IBM reports the cluster normal
	// (or warning) with its control plane deployed, no control plane update pending and no step of a CA rotation
	// running. When omitted, CAPIBM creates the cluster with IBM's default (Enabled) and afterwards never changes the
	// protection, it only reports it: a control plane without the field never cuts or opens the egress of a running
	// cluster, whether it binds an existing cluster or was written before the field existed.
	// status.outboundTrafficProtection and the OutboundTrafficProtectionUpToDate condition report what IBM applied.
	// Enabling it blocks the public traffic of running workloads at once (for example image pulls from public
	// registries and, on OpenShift, OperatorHub).
	// +optional
	OutboundTrafficProtection OutboundTrafficProtectionPolicy `json:"outboundTrafficProtection,omitempty"`

	// deletion configures what CAPIBM asks IBM to delete together with the IBM cluster when CAPIBM deletes it. Mutable:
	// CAPIBM reads it each time it sends IBM's cluster DELETE.
	// +optional
	Deletion DeletionSpec `json:"deletion,omitempty,omitzero"`

	// certificateAuthority configures the rotation of the cluster's certificate authority (CA), which CAPIBM carries out
	// with IBM's two steps (create a new CA, then rotate to it) and a drained replacement of every worker in between.
	// Mutable.
	// +optional
	CertificateAuthority CertificateAuthoritySpec `json:"certificateAuthority,omitempty,omitzero"`

	// controlPlaneEndpoint is the CAPI contract field: the host and port of the IBM control plane URL that
	// endpoints.management selects (IBM's control plane URL when it is omitted). The controller sets it when that URL
	// is first usable and keeps it equal to it, and IBM can change it during the cluster's life (for example to port
	// 443 when an OpenShift control plane goes from 4.21 to 4.22 in some regions); any other value is overwritten, so
	// do not set it. Once set it cannot be removed, and CAPIBM treats the IBM cluster as existing and never creates
	// one. Cluster API copies it into the Cluster only once, so after IBM changes the URL the Cluster's
	// spec.controlPlaneEndpoint keeps the first value (the KubeconfigReady condition says so).
	// +optional
	ControlPlaneEndpoint APIEndpoint `json:"controlPlaneEndpoint,omitempty,omitzero"`
}

// ImageRegistrySpec configures the storage of the cluster's internal image registry. A struct (not a bare instance) so
// that later registry options are additive. Deleting the bucket with the cluster is the deletion option
// spec.deletion.registryBucket, which stays mutable, while imageRegistry is immutable.
type ImageRegistrySpec struct {
	// cos is the existing standard Cloud Object Storage instance in which IBM creates the registry bucket, referenced by
	// exactly one of its CRN, its GUID or its name. CAPIBM looks the reference up when it creates the cluster, checks
	// that it names one active Cloud Object Storage instance, records it in status.cosInstance and sends its CRN to IBM.
	// When the cluster is deleted, IBM keeps or deletes the bucket as spec.deletion.registryBucket says (kept when
	// omitted).
	// +required
	COS COSInstanceSource `json:"cos,omitempty,omitzero"`
}

// SourceType selects how an IBM Cloud resource that the control plane uses is sourced. v1alpha1 supports Reference only,
// as the IBMCloudManagedCluster's spec.vpc does. Provision (CAPIBM creating the resource) can be added later: adding an
// enum value relaxes validation, so existing objects stay valid. It is declared in this API group rather than imported
// from the infrastructure group, so that the two groups stay independent and each source can gain Provision on its own.
// +kubebuilder:validation:Enum=Reference
type SourceType string

const (
	// SourceTypeReference uses an existing resource.
	SourceTypeReference SourceType = "Reference"
)

// COSInstanceSource sources the Cloud Object Storage instance of the internal registry, in the shape of the
// IBMCloudManagedCluster's spec.vpc. The rule ties reference to type Reference, so that a later type Provision has to
// bring its own field and rule instead of being satisfied by a reference.
// +kubebuilder:validation:XValidation:rule="self.type == 'Reference' ? has(self.reference) : !has(self.reference)",message="reference is required when type is Reference, and forbidden otherwise"
type COSInstanceSource struct {
	// type is Reference: an existing standard Cloud Object Storage instance, which CAPIBM never creates, changes or
	// deletes.
	// +required
	Type SourceType `json:"type,omitempty"`

	// reference identifies the existing instance by exactly one of crn, id or name.
	// +optional
	Reference COSInstanceIdentifier `json:"reference,omitempty,omitzero"`
}

// COSInstanceIdentifier identifies an existing Cloud Object Storage instance by exactly one of crn, id or name. A crn or
// an id names one instance; a name is looked up among the active and provisioning Cloud Object Storage instances of the
// IBM cluster's resource group (IBMCloudManagedCluster spec.resourceGroup), and CAPIBM refuses a name that several of
// them have, because IBM keeps instance names unique neither in an account nor in a resource group. An instance of
// another resource group is referenced by crn or id. Whichever is used, the credentials of the Cluster need at least the
// Viewer platform role on the instance to find it; IBM documents the Administrator platform role on it for the
// registry anyway.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="(has(self.crn) ? 1 : 0) + (has(self.id) ? 1 : 0) + (has(self.name) ? 1 : 0) == 1",message="exactly one of crn, id or name must be specified"
type COSInstanceIdentifier struct {
	// crn is the CRN of the instance, for example
	// crn:v1:bluemix:public:cloud-object-storage:global:a/<account ID>:<instance GUID>:: (ibmcloud resource
	// service-instance <name> shows it as ID). A bucket CRN, which ends in :bucket:<bucket name>, is refused.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('^crn:v1:[^:]+:[^:]+:cloud-object-storage:[^:]+:a/[^:]+:[^:]+::$')",message="crn must be the CRN of a Cloud Object Storage instance, crn:v1:<cname>:<ctype>:cloud-object-storage:<location>:a/<account ID>:<instance GUID>:: (a bucket CRN or the CRN of another service is refused)"
	CRN string `json:"crn,omitempty"`

	// id is the GUID of the instance, 36 lower-case characters, for example 1a2b3c4d-0000-4000-8000-0123456789ab
	// (ibmcloud resource service-instance <name> shows it as GUID; what it shows as ID is the CRN, which goes in crn).
	// +optional
	// +kubebuilder:validation:MinLength=36
	// +kubebuilder:validation:MaxLength=36
	// +kubebuilder:validation:XValidation:rule="self.matches('^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')",message="id must be the GUID of a Cloud Object Storage instance, 36 lower-case characters such as 1a2b3c4d-0000-4000-8000-0123456789ab; a CRN goes in crn"
	ID string `json:"id,omitempty"`

	// name is the name of the instance in the IBM cluster's resource group. 256 characters at most, a bound of this API,
	// not IBM's rule.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name,omitempty"`
}

// EndpointsSpec configures control plane service endpoints.
// +kubebuilder:validation:MinProperties=1
type EndpointsSpec struct {
	// publicServiceEndpoint enables (when omitted) or disables the public control plane endpoint. With Disabled the
	// cluster is private-only and the management cluster must reach the private control plane URL (VPN, Direct Link,
	// Transit Gateway or running in IBM Cloud). Verified against IBM Cloud for IKS with the management cluster inside
	// the cluster's VPC. For OpenShift, the private control plane URL was observed to serve a publicly trusted
	// certificate and to accept IBM's admin certificate from inside the cluster's VPC, but CAPIBM managing a
	// private-only OpenShift cluster end to end, and the other ways to reach the private URL, are not yet verified.
	// Immutable (spec-level rule compares effective values): IBM can switch the public service endpoint of a VPC
	// cluster off and on after creation, but the switch takes effect only with a refresh of the control plane of about
	// 20 minutes, after which IBM's masterURL names the other endpoint (observed on IBM Cloud for IKS), and with the
	// Default management endpoint that URL is the endpoint Cluster API copied into the Cluster once; CAPIBM does not
	// make that switch.
	// +optional
	PublicServiceEndpoint PublicServiceEndpointPolicy `json:"publicServiceEndpoint,omitempty"`

	// management selects the IBM control plane endpoint through which CAPIBM manages the cluster: the server of the
	// <cluster>-kubeconfig Secret, spec.controlPlaneEndpoint and the address CAPIBM probes. The management cluster must
	// reach it; CAPIBM never falls back to another endpoint, and KubeconfigReady says what it cannot reach.
	// Default (also when omitted) uses IBM's control plane URL: the public service endpoint, or on a private-only
	// cluster the private control plane URL.
	// Private uses IBM's private service endpoint URL. The management cluster must reach IBM's private service network:
	// it runs in IBM Cloud, or connects through a Transit Gateway, a VPN or Direct Link. Offered on public and private
	// and on private-only clusters. On a private-only Kubernetes cluster IBM's control plane URL is the private service
	// endpoint URL, so Private and Default are the same address; on a private-only OpenShift cluster they are two hosts
	// that serve different certificates (CAPIBM trusts each with what verifies it).
	// VirtualPrivateEndpoint uses the URL of the cluster's virtual private endpoint (VPE) gateway in its VPC. The
	// management cluster must run in the cluster's VPC or in a network connected to it, and the VPE gateway's security
	// group (kube-vpegw-<clusterID>, which IBM manages) must admit it. IBM reports this URL only once the control plane
	// is deployed; CAPIBM waits for it.
	// Not yet verified end to end against IBM Cloud: CAPIBM managing a cluster through Private or
	// VirtualPrivateEndpoint (the URLs and certificates were observed from inside a cluster's VPC; the kubeconfig and
	// probe flow through them was not run yet).
	// Immutable (spec-level rule compares effective values): Cluster API copies spec.controlPlaneEndpoint into the
	// Cluster only once.
	// +optional
	Management ManagementEndpoint `json:"management,omitempty"`
}

// DeletionSpec configures the deletion of the IBM cluster: what CAPIBM asks IBM to delete with it, its persistent
// storage and the bucket of its internal image registry. Each option is a field of its own, so that later options are
// additive, and the struct is mutable, unlike imageRegistry, so that each choice can be changed until CAPIBM sends
// IBM's DELETE.
// +kubebuilder:validation:MinProperties=1
type DeletionSpec struct {
	// persistentStorage is Retain (also when omitted) or Delete: what CAPIBM asks IBM to do with the cluster's
	// persistent storage when it deletes the IBM cluster.
	// Retain sends IBM's DELETE with deleteResources=false: IBM keeps the storage of the cluster's persistent volumes,
	// such as their VPC Block volumes, VPC File shares and VPC Block snapshots, and it stays in the account, and is
	// billed, until you delete it.
	// Delete sends deleteResources=true, the API form of "ibmcloud ks cluster rm --delete-storage": CAPIBM asks IBM to
	// delete the cluster's persistent storage, and what IBM deletes cannot be recovered. IBM deletes nothing that the
	// cluster does not own, so statically provisioned storage remains. Observed on IBM Cloud on VPC (ROKS 4.22, and IKS
	// 1.36 alike for volumes of IBM's default storage class ibmc-vpc-block-10iops-tier): with Delete, IBM deleted the
	// VPC Block volumes and VPC File shares that a storage class with reclaimPolicy Delete provisioned, and kept those
	// of a storage class with reclaimPolicy Retain and every VPC Block snapshot, also one of a VolumeSnapshotClass with
	// deletionPolicy Delete; with Retain it kept them all. IBM's documentation adds that the storage of a cluster
	// deleted in an unhealthy state may remain. So after a deletion with Delete, check for remaining volumes, file
	// shares and snapshots, and delete those you no longer need: they are billed. On VPC, Delete asks for nothing else:
	// IBM deletes subnets with a cluster only on classic infrastructure, and CAPIBM never deletes VPC resources.
	// Neither value deletes the registry bucket in the Cloud Object Storage instance: registryBucket decides about that.
	// CAPIBM reads this field each time it sends IBM's DELETE, so set it before the Cluster is deleted: a change made
	// after CAPIBM sent its DELETE takes effect only if CAPIBM sends the DELETE again, which it does when IBM does not
	// show the cluster as deleting 10 minutes later. status.deletionRequest records what the last DELETE carried.
	// +optional
	PersistentStorage PersistentStoragePolicy `json:"persistentStorage,omitempty"`

	// registryBucket is Retain (also when omitted) or Delete: what CAPIBM asks IBM to do with the bucket of the
	// cluster's internal image registry when it deletes the IBM cluster. IBM creates that bucket, together with a
	// service key for it, in the Cloud Object Storage instance of spec.imageRegistry.cos (for an OpenShift cluster IBM
	// was observed to name it roks-<cluster ID>-<suffix>). Which clusters have a registry bucket is IBM's business, and
	// CAPIBM does not check it: it sends the choice whenever this field is set, for either distribution, and for a
	// control plane with spec.imageRegistry also when it is omitted (as Retain). Today IBM creates a registry bucket for
	// an OpenShift cluster, which needs the instance, and none for an IKS cluster. Not yet verified against IBM Cloud:
	// what IBM answers to Delete for a cluster without a registry bucket; should IBM refuse that DELETE, the Deleting
	// condition names IBM's HTTP status and code while CAPIBM sends the DELETE again every 10 minutes, and setting this
	// field to Retain, or removing it, lets the next DELETE through without the parameter.
	// Retain asks IBM to keep the bucket: CAPIBM sends IBM's DELETE without deleteOpenShiftRegistryCOSBucket, which is
	// IBM's default: without it IBM keeps the bucket and its service key. IBM's API has the same default as the IBM
	// Cloud CLI (confirmed by the IKS API team, 2026-11-28), whose `cluster rm -f` (without prompts) keeps them unless
	// --delete-openshift-registry-cos-bucket is also given, and IBM was observed to keep the bucket without the
	// parameter (ROKS 4.22, 2026-11-26, with either persistentStorage value). The bucket, the images in it and its
	// service key then stay in the instance, and the bucket is billed, until you delete them.
	// Delete sends deleteOpenShiftRegistryCOSBucket=true, as the CLI's --delete-openshift-registry-cos-bucket does:
	// CAPIBM asks IBM to delete the bucket, with every image in it, and its service key, and deleted images cannot be
	// recovered. Observed on IBM Cloud (ROKS 4.22, 2026-11-26):
	// after such a DELETE the instance listed no bucket at the first check, 8 and 15 minutes after IBM stopped listing
	// the cluster; when IBM deletes it within that time was not measured.
	// CAPIBM reads this field each time it sends IBM's DELETE, as persistentStorage, so set it before the Cluster is
	// deleted: a change made after CAPIBM sent its DELETE takes effect only if CAPIBM sends the DELETE again, which it
	// does when IBM does not show the cluster as deleting 10 minutes later. status.deletionRequest records what the
	// last DELETE carried.
	// +optional
	RegistryBucket RegistryBucketPolicy `json:"registryBucket,omitempty"`
}

// CertificateAuthoritySpec configures the cluster's certificate authority. A struct, so that later CA options are
// additive.
// +kubebuilder:validation:MinProperties=1
type CertificateAuthoritySpec struct {
	// rotateAfter asks CAPIBM to rotate the cluster's CA. Once this time has passed, CAPIBM makes sure that the
	// cluster's current CA was created at or after it and that the old CA has been removed; a cluster IBM created at
	// or after it already has a newer CA and is not rotated, so a template may carry the field. Otherwise CAPIBM
	// rotates: it asks IBM for a new CA (IBM's "ca create", 30 to 50 minutes); then every worker of the Cluster's
	// IBMCloudManagedMachinePools created before the new CA must be replaced, so that each comes back with
	// certificates of the new CA. CAPIBM replaces those of a pool whose spec.workerUpdates.policy is Automatic itself,
	// drained, as each pool's rollout replaces workers. It replaces no worker of a Manual pool (the default) on its own:
	// such a pool reports its workers (WorkersUpToDate CARotationWaitingForRollout, status.caRotation),
	// CertificateAuthorityUpToDate names it (WaitingForWorkerRollout while nothing else moves), and setting the pool's
	// spec.rollout.after to a time after the one the messages name (the cutoff,
	// status.certificateAuthority.rotation.replaceWorkersCreatedBefore, or the later time of CAPIBM's listing of the
	// workers, status.certificateAuthority.rotation.workers.listTime, for a pool with a worker that only this listing
	// counts) replaces them the same way. With the pool's default spec.rollout.strategy a replacement adds a worker to the
	// zone before it removes the old one, so a 1-worker cluster keeps a worker throughout; replaced in place (maxSurge 0),
	// a worker is deleted before IBM creates the new one, so a 1-worker cluster has no worker meanwhile. Once every pool
	// reports its workers replaced, CAPIBM asks IBM to rotate to the new CA (IBM's "ca rotate", 30 to 45 minutes), which
	// removes the old CA and invalidates every certificate it issued. A whole rotation takes two to three hours plus the
	// worker replacements. CAPIBM refreshes the kubeconfig
	// Secret at every step. Control plane updates wait while IBM rotates, and a rotation waits for a control plane
	// update in flight.
	// A CA rotation IBM already runs (for example one started with the CLI) that began while this request was not yet
	// satisfied is finished first; when it began before this time, CAPIBM starts another one once it has completed
	// (CertificateAuthorityUpToDate says so). A rotation that begins after the request was satisfied (by the cluster's
	// creation or by an earlier rotation) is not CAPIBM's: it replaces no worker and sends nothing for it, and
	// CertificateAuthorityUpToDate names the time to set this field to so that CAPIBM finishes it. A future time
	// schedules the rotation. Removing the field stops CAPIBM at the next step boundary: it sends nothing more, and
	// IBM finishes the step it runs. Workers of IBM pools no IBMCloudManagedMachinePool manages are not replaced, and
	// IBM refuses the rotate until they are.
	// RFC 3339, for example "2026-11-27T09:00:00Z".
	// +optional
	RotateAfter metav1.Time `json:"rotateAfter,omitempty,omitzero"`
}

// APIEndpoint mirrors the CAPI APIEndpoint JSON shape. Both fields are required when it is set, because CAPI copies only
// a valid endpoint (host and non-zero port, cluster_types.go:1664-1666) and a set endpoint cannot be removed (it is the
// never-recreate marker), so a partial one could only be replaced, never cleared.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="has(self.host) && has(self.port)",message="controlPlaneEndpoint needs both host and port"
type APIEndpoint struct {
	// host is the API server host name.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Host string `json:"host,omitempty"`

	// port is the API server port.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
}

// IBMCloudManagedControlPlaneStatus holds the CAPI contract fields first; every other field is a re-derivable cache.
// +kubebuilder:validation:MinProperties=1
type IBMCloudManagedControlPlaneStatus struct {
	// conditions are Ready, Available, IBMClusterProvisioned, KubeconfigReady, VersionUpToDate,
	// CertificateAuthorityUpToDate, RollingOut, OutboundTrafficProtectionUpToDate, Deleting and Paused.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=32
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// initialization holds controlPlaneInitialized, the CAPI contract flag; sticky.
	// +optional
	Initialization IBMCloudManagedControlPlaneInitializationStatus `json:"initialization,omitempty,omitzero"`

	// externalManagedControlPlane is always true (CAPI contract for managed control planes). It is a *bool because
	// the CAPI control plane contract defines it so (a KAL exclusion in .golangci-kal.yml).
	// +optional
	ExternalManagedControlPlane *bool `json:"externalManagedControlPlane,omitempty"`

	// versions is the CAPI contract field: exactly one entry, the Kubernetes gitVersion the API server reports on
	// /version (IKS "v1.36.5+IKS", ROKS 4.21 "v1.34.9", as observed on IBM Cloud). Never an IBM or OpenShift version.
	// Empty until the API server answered once. While IBM rolls the control plane it keeps the lowest version seen (the
	// contract's minimum), so alternating answers from old and new API server replicas never flip it.
	// +optional
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MaxItems=1
	Versions []StatusVersion `json:"versions,omitempty"`

	// version mirrors versions[0].version. It is the contract's deprecated fallback (control-plane.md:433-447),
	// kept so that tooling reading only status.version sees the same truthful Kubernetes version.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Version string `json:"version,omitempty"`

	// clusterID is the IBM cluster ID (cache; durable copy on the kubeconfig Secret).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	ClusterID string `json:"clusterID,omitempty"`

	// clusterCRN is the IBM cluster CRN; its account segment builds worker providerIDs.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	ClusterCRN string `json:"clusterCRN,omitempty"`

	// createIntent is written immediately BEFORE createCluster is sent and cleared once the cluster is observed by
	// ID, or once every attempt was answered definitively. It lets a lost response be told apart from a foreign
	// same-named cluster.
	// +optional
	CreateIntent CreateIntent `json:"createIntent,omitempty,omitzero"`

	// nonCriticalCreateErrorCodes are the IBM codes of the non_critical_errors a successful (201) createCluster
	// returned, for example E49df. The descriptions go to a Warning event; status keeps only stable codes.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MaxLength=16
	NonCriticalCreateErrorCodes []string `json:"nonCriticalCreateErrorCodes,omitempty"`

	// deletionRequestTime is when the controller last sent DELETE for the IBM cluster. DeleteReissueAfter is measured
	// from it, never from a condition: lastTransitionTime does not move when only the reason changes (util/conditions
	// setter.go:64).
	// +optional
	DeletionRequestTime metav1.Time `json:"deletionRequestTime,omitempty,omitzero"`

	// deletionRequest records what the controller's last DELETE of the IBM cluster asked IBM to delete with it. It is
	// written together with deletionRequestTime, before the DELETE is sent, and replaced by every later DELETE, so that
	// the LeftoverResources event names what that DELETE carried, also when spec.deletion was changed after it.
	// +optional
	DeletionRequest DeletionRequest `json:"deletionRequest,omitempty,omitzero"`

	// versionUpdateRequest records the latest control plane minor update CAPIBM requested. It is written BEFORE
	// updateMaster is sent, so that a request whose answer was lost is sent again only after VersionUpdatePendingGrace,
	// never on every poll; a request IBM refused with HTTP 403 or canceled is sent again an hour later, and an update
	// IBM took (acceptedTime) and that then failed is never requested again.
	// +optional
	VersionUpdateRequest VersionUpdateRequest `json:"versionUpdateRequest,omitempty,omitzero"`

	// certificateAuthority reports the CA rotation CAPIBM drives for spec.certificateAuthority.rotateAfter.
	// +optional
	CertificateAuthority CertificateAuthorityStatus `json:"certificateAuthority,omitempty,omitzero"`

	// state is IBM's cluster state token (deploying, deployed, pending, normal, warning, updating, ...).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	State string `json:"state,omitempty"`

	// controlPlaneState is lifecycle.masterState (deploying, deployed, updating, ...). Free-text masterStatus is never
	// stored.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	ControlPlaneState string `json:"controlPlaneState,omitempty"`

	// controlPlaneHealth is lifecycle.masterHealth (IBM documents error, normal, unavailable, unsupported; IBM Cloud
	// was observed to report "" for the first minutes after the control plane reports Ready, and such a value is
	// omitted here).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	ControlPlaneHealth string `json:"controlPlaneHealth,omitempty"`

	// controlPlaneVersion holds the control plane's versions as IBM reports them: the version it runs and the
	// versions IBM names around it. They are IBM's version strings, never the Kubernetes version, which
	// status.version and status.versions report.
	// +optional
	ControlPlaneVersion ControlPlaneVersionStatus `json:"controlPlaneVersion,omitempty,omitzero"`

	// outboundTrafficProtection is the outbound traffic protection IBM last reported for the cluster: Enabled or
	// Disabled. It is omitted while IBM reports none (the OutboundTrafficProtectionUpToDate condition is Unknown then).
	// +optional
	OutboundTrafficProtection OutboundTrafficProtectionPolicy `json:"outboundTrafficProtection,omitempty"`

	// outboundTrafficProtectionChange records the latest change of the outbound traffic protection that CAPIBM asked IBM
	// for. It is written BEFORE the request is sent, so that a request whose answer was lost is never sent again blindly:
	// CAPIBM first watches IBM's value, and asks again only after a wait that grows with every unanswered request. It is
	// cleared once IBM reports the value spec.outboundTrafficProtection asks for, and when that field is omitted.
	// +optional
	OutboundTrafficProtectionChange OutboundTrafficProtectionChange `json:"outboundTrafficProtectionChange,omitempty,omitzero"`

	// networkPlugin is the container network plugin of the cluster as IBM reports it, for example Calico or
	// OVNKubernetes (informational; spec.networkPlugin asks IBM for one at creation).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	NetworkPlugin string `json:"networkPlugin,omitempty"`

	// cosInstance is the Cloud Object Storage instance that spec.imageRegistry.cos resolved to the last time CAPIBM
	// prepared to create the IBM cluster; CAPIBM sends its CRN to IBM with the create request, and writes it before that
	// request. It is cleared when the reference no longer resolves (IBMClusterProvisioned says why) and kept when CAPIBM
	// could not ask. CAPIBM resolves the reference only to create a cluster, because IBM attaches the instance only then:
	// the field stays empty for a control plane without spec.imageRegistry, for a control plane that bound an IBM
	// cluster that already existed, and after clusterctl move, whose status starts empty.
	// +optional
	COSInstance ResolvedCOSInstance `json:"cosInstance,omitempty,omitzero"`
}

// ResolvedCOSInstance is the Cloud Object Storage instance that spec.imageRegistry.cos names, as the IBM Cloud Resource
// Controller reports it.
type ResolvedCOSInstance struct {
	// crn is the CRN of the instance, which CAPIBM sends as createCluster's cosInstanceCRN.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	CRN string `json:"crn,omitempty"`

	// id is the GUID of the instance.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	ID string `json:"id,omitempty"`

	// name is the name of the instance.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name,omitempty"`
}

// OutboundTrafficProtectionChange is the latest change of the outbound traffic protection CAPIBM sent to IBM.
// +kubebuilder:validation:MinProperties=1
type OutboundTrafficProtectionChange struct {
	// value is the protection CAPIBM asked IBM for.
	// +required
	Value OutboundTrafficProtectionPolicy `json:"value,omitempty"`

	// lastRequestTime is when the latest request for value was sent.
	// +required
	LastRequestTime metav1.Time `json:"lastRequestTime,omitempty,omitzero"`

	// attempts counts the requests sent for value. A request IBM accepted is sent again when IBM still reports the old
	// value 15 minutes later; one whose answer was lost, or that IBM answered as busy, after a wait of 1, 2, 4, 8 and then
	// 15 minutes; one IBM refused an hour after it was sent.
	// +required
	// +kubebuilder:validation:Minimum=1
	Attempts int32 `json:"attempts,omitempty"`

	// acceptedTime is when IBM accepted the latest request for value (HTTP 202). Empty while CAPIBM does not know that
	// IBM took it.
	// +optional
	AcceptedTime metav1.Time `json:"acceptedTime,omitempty,omitzero"`
}

// IBMCloudManagedControlPlaneInitializationStatus is the CAPI v1beta2 contract block.
// +kubebuilder:validation:MinProperties=1
type IBMCloudManagedControlPlaneInitializationStatus struct {
	// controlPlaneInitialized is true once spec.controlPlaneEndpoint is persisted and a verified kubeconfig Secret
	// carrying the cluster-id annotation exists. It never goes back to false. It is a *bool because the CAPI control
	// plane contract defines it so (a KAL exclusion in .golangci-kal.yml).
	// +optional
	ControlPlaneInitialized *bool `json:"controlPlaneInitialized,omitempty"`
}

// StatusVersion has the JSON shape of clusterv1.StatusVersion; replicas is never set for this control plane.
type StatusVersion struct {
	// version is a Kubernetes semantic version with the "v" prefix, as the API server reports it.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Version string `json:"version,omitempty"`
}

// CreateIntent records createCluster attempts whose outcome is not known. An attempt that IBM answered definitively
// (201, 409 E0007, ClearIntentStatusCodes, ClearIntentErrorCodes) never enters the adoption window; only attempts that
// may have created a cluster (timeout, 429, 5xx, a crash after the POST) bound it.
// +kubebuilder:validation:MinProperties=1
type CreateIntent struct {
	// clusterName is the IBM name the requests used.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	ClusterName string `json:"clusterName,omitempty"`

	// inFlightAttemptTime is written immediately BEFORE a POST. A definitive refusal clears it; a timeout, 429 or 5xx
	// moves it into the unknown-outcome bounds; a 201 leaves it (with status.clusterID) until the cluster is observed
	// by ID, as the reference for the read-after-create grace. If it is still set when no status.clusterID exists (a
	// crash or a lost status patch after the POST), that attempt's outcome is unknown and it counts in the window.
	// +optional
	InFlightAttemptTime metav1.Time `json:"inFlightAttemptTime,omitempty,omitzero"`

	// firstUnknownOutcomeTime is when the first attempt with an unknown outcome was sent.
	// +optional
	FirstUnknownOutcomeTime metav1.Time `json:"firstUnknownOutcomeTime,omitempty,omitzero"`

	// lastUnknownOutcomeTime is when the latest attempt with an unknown outcome was sent.
	// +optional
	LastUnknownOutcomeTime metav1.Time `json:"lastUnknownOutcomeTime,omitempty,omitzero"`
}

// DeletionRequest is what one DELETE of the IBM cluster asked IBM to delete with the cluster: spec.deletion as that
// DELETE carried it, with an omitted value, or any value other than Delete, recorded as Retain, because that is what
// the DELETE asked for.
// +kubebuilder:validation:MinProperties=1
type DeletionRequest struct {
	// persistentStorage is what the DELETE asked IBM to do with the cluster's persistent storage: Retain
	// (deleteResources=false) or Delete (deleteResources=true), as spec.deletion.persistentStorage describes.
	// +required
	PersistentStorage PersistentStoragePolicy `json:"persistentStorage,omitempty"`

	// registryBucket is what the DELETE asked IBM to do with the cluster's registry bucket: Retain or Delete, as
	// spec.deletion.registryBucket describes. Omitted when the control plane set neither spec.imageRegistry nor
	// spec.deletion.registryBucket: such a DELETE carried no choice about a registry bucket.
	// +optional
	RegistryBucket RegistryBucketPolicy `json:"registryBucket,omitempty"`
}

// VersionUpdateRequest is the latest control plane minor update CAPIBM sent.
// +kubebuilder:validation:MinProperties=1
type VersionUpdateRequest struct {
	// version is the IBM version string sent, for example "1.37" or "4.22_openshift".
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Version string `json:"version,omitempty"`

	// lastRequestTime is when the latest request for this version was sent.
	// +required
	LastRequestTime metav1.Time `json:"lastRequestTime,omitempty,omitzero"`

	// attempts counts the requests sent for this version. A request IBM did not take (a call that failed in transit) is
	// sent again once the pending grace has passed; one IBM refused with HTTP 403 or canceled (update_canceled) an hour
	// after it was sent; one IBM took and whose update then failed never again.
	// +required
	// +kubebuilder:validation:Minimum=1
	Attempts int32 `json:"attempts,omitempty"`

	// acceptedTime is when CAPIBM first saw IBM take the latest request for this version: IBM answered it with 204 or
	// 409, or showed the update pending. A control plane that is back on the old minor after that, with no update in
	// progress, had its update fail at IBM, which only IBM can repair, so CAPIBM never requests this version again
	// (VersionUpToDate UpgradeFailed). Empty while CAPIBM does not know that IBM took the request.
	// +optional
	AcceptedTime metav1.Time `json:"acceptedTime,omitempty,omitzero"`
}

// CertificateAuthorityStatus reports the cluster's certificate authority.
// +kubebuilder:validation:MinProperties=1
type CertificateAuthorityStatus struct {
	// rotation records the CA rotation CAPIBM drives, or last drove, for spec.certificateAuthority.rotateAfter. It is
	// written before each IBM request, so that a request whose answer was lost is not sent again at once. After
	// clusterctl move it starts empty and is derived again from IBM's state, except the start of a rotation that IBM
	// already shows completed (CertificateAuthorityUpToDate says which date it used then).
	// +optional
	Rotation CertificateAuthorityRotation `json:"rotation,omitempty,omitzero"`
}

// CertificateAuthorityRotation is one CA rotation as CAPIBM drives it. IBM's dates are recorded at second precision.
// +kubebuilder:validation:MinProperties=1
type CertificateAuthorityRotation struct {
	// requestedAfter is the spec.certificateAuthority.rotateAfter this record serves. A different rotateAfter starts a
	// new record.
	// +required
	RequestedAfter metav1.Time `json:"requestedAfter,omitempty,omitzero"`

	// startTime is when IBM's create step of the rotation began: IBM's actionTriggerDate while IBM reports
	// create_in_progress or ready_for_rotation. The rotation satisfies the request when it began at or after
	// requestedAfter. A new request for a CA (createRequestTime) leaves the start of the last rotation on record until
	// IBM shows the new create step, so that a request IBM refused or did not act on is never taken for satisfied.
	// +optional
	StartTime metav1.Time `json:"startTime,omitempty,omitzero"`

	// createRequestTime is when CAPIBM last asked IBM for a new CA. CAPIBM asks again only when IBM still shows no new
	// CA ten minutes later, or an hour after IBM refused the request.
	// +optional
	CreateRequestTime metav1.Time `json:"createRequestTime,omitempty,omitzero"`

	// createAttempts counts the requests for a new CA CAPIBM sent for requestedAfter.
	// +optional
	// +kubebuilder:validation:Minimum=1
	CreateAttempts int32 `json:"createAttempts,omitempty"`

	// replaceWorkersCreatedBefore is the cutoff of the worker replacement: every worker of the Cluster's
	// IBMCloudManagedMachinePools that IBM created before it is replaced, whether or not it ever joined the cluster as
	// a Node. It is the end of IBM's create step (IBM's actionCompletedDate while IBM reports ready_for_rotation): IBM's
	// rotate also counts a worker IBM created during the create step (observed on IBM Cloud), so such a worker is
	// replaced too. Which workers IBM created before it is told by their Nodes and by workers (IBM's listing of the
	// cluster's workers at the start of the rotation); the cutoff is recorded together with that listing. A worker IBM
	// creates during the create step after that listing is replaced when its Node joined before the step ended.
	// +optional
	ReplaceWorkersCreatedBefore metav1.Time `json:"replaceWorkersCreatedBefore,omitempty,omitzero"`

	// workers is IBM's listing of the cluster's workers that CAPIBM took for this rotation. IBM reports no creation
	// date for a worker, and its rotate waits for every worker it lists that it created before
	// replaceWorkersCreatedBefore, also one that never joined the cluster as a Node: the listing tells the pools which
	// workers IBM had created by then. Absent until CAPIBM has listed them.
	// +optional
	Workers CertificateAuthorityRotationWorkers `json:"workers,omitempty,omitzero"`

	// rotateRequestTime is when CAPIBM last asked IBM to rotate to the new CA. IBM refuses the rotate until every worker
	// of the cluster has been replaced; CAPIBM asks again five minutes after the last request.
	// +optional
	RotateRequestTime metav1.Time `json:"rotateRequestTime,omitempty,omitzero"`

	// completionTime is when IBM completed the rotation (IBM's actionCompletedDate at rotation_complete).
	// +optional
	CompletionTime metav1.Time `json:"completionTime,omitempty,omitzero"`

	// step is the CA rotation status IBM last reported for the cluster while this record was current:
	// create_in_progress, ready_for_rotation, rotating or rotation_complete.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Step string `json:"step,omitempty"`
}

// CertificateAuthorityRotationWorkers is IBM's listing of a cluster's workers that CAPIBM took for a CA rotation.
// +kubebuilder:validation:MinProperties=1
type CertificateAuthorityRotationWorkers struct {
	// listTime is when CAPIBM listed the workers: IBM created every listed worker before it. A Manual pool's
	// spec.rollout.after replaces the listed workers that only the listing places before the cutoff when it lies at or
	// after the later of listTime and the cutoff.
	// +required
	ListTime metav1.Time `json:"listTime,omitempty,omitzero"`

	// step is IBM's CA rotation status when CAPIBM listed the workers. create_in_progress: CAPIBM listed them while IBM
	// created the new CA, at its first look at that step (seconds after the cutoff when CAPIBM asked for the new CA,
	// later when it saw the step later), so every listed worker counts as created before the cutoff (one IBM created in
	// between is replaced once more than needed in an Automatic pool). ready_for_rotation: CAPIBM did not see the create
	// step (it was not running, or the status was lost in a clusterctl move), so a listed worker counts as created before
	// the cutoff only when it never joined the cluster as a Node and IBM no longer creates it; every other worker counts
	// by its Node.
	// +required
	// +kubebuilder:validation:Enum=create_in_progress;ready_for_rotation
	Step string `json:"step,omitempty"`

	// ids are the IDs of the workers IBM listed and did not report deleted, sorted; empty when IBM listed none. A
	// listing of more workers than this field holds is recorded without IDs, and the pools then tell the workers IBM
	// created before the cutoff by their Nodes alone.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=1000
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=128
	IDs []string `json:"ids,omitempty"`
}

// ControlPlaneVersionStatus holds the control plane's versions as IBM reports them (status.controlPlaneVersion).
// +kubebuilder:validation:MinProperties=1
type ControlPlaneVersionStatus struct {
	// current is IBM's control plane version without the "(pending)" marker, for example
	// "1.36.5_1537" or "4.21.35_1537_openshift". It moves when IBM applies a control plane patch on its own; CAPIBM
	// never requests control plane patches.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Current string `json:"current,omitempty"`

	// target is IBM's targetVersion for the control plane (equal to controlPlaneVersion.current
	// when no update is pending, as observed on IBM Cloud).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Target string `json:"target,omitempty"`

	// endOfSupport is IBM's versionEOS for the control plane minor as IBM reports it (empty when
	// IBM reports none, as IBM Cloud was observed to do for 1.36 and 4.21).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	EndOfSupport string `json:"endOfSupport,omitempty"`

	// available lists the minors above the control plane's that IBM's upgrade path lists for this
	// cluster, the minors spec.version can be raised to, MAJOR.MINOR in ascending order, for example ["1.37"], or
	// ["4.23", "5.0"] for an OpenShift 4.22 control plane. It never makes the control plane outdated: the control plane
	// stays up to date (VersionUpToDate True) while it runs spec.version, whatever this list holds, and nothing is
	// updated until spec.version is raised to one of them. It gates that raise: the admission webhook admits a
	// spec.version above the control plane's minor only when this list holds it, so while the list is empty no raise is
	// admitted. The controller reads IBM's upgrade path at most once an hour per cluster, and again whenever the
	// control plane's version changes, so a minor IBM starts to list shows up here within about an hour. It is empty
	// (omitted) when IBM lists nothing newer or the controller has not read IBM's upgrade path yet; when IBM cannot be
	// asked, the previous list is kept, and the True VersionUpToDate message says that CAPIBM cannot read the path and
	// why.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=3
	// +kubebuilder:validation:items:MaxLength=8
	Available []string `json:"available,omitempty"`

	// availablePatch is the newest control plane patch of the control plane's minor that IBM's
	// upgrade path lists for this cluster above controlPlaneVersion.current, in IBM's form, for example "1.37.2_1530"
	// or "4.22.17_1540_openshift". It is informational only: IBM applies control plane patches itself, CAPIBM never
	// requests one, and the control plane stays up to date (VersionUpToDate True) while it runs spec.version. It is
	// read with controlPlaneVersion.available, is empty (omitted) when IBM lists no newer patch or the controller has
	// not read IBM's upgrade path yet, and when IBM cannot be asked the previous value is kept until the control plane
	// runs it.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	AvailablePatch string `json:"availablePatch,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:path=ibmcloudmanagedcontrolplanes,scope=Namespaced,categories=cluster-api,shortName=ibmcmcp
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".metadata.labels.cluster\\.x-k8s\\.io/cluster-name",description="Cluster to which this IBMCloudManagedControlPlane belongs"
// +kubebuilder:printcolumn:name="Distribution",type="string",JSONPath=".spec.distribution",description="Kubernetes (IKS) or OpenShift (ROKS)"
// +kubebuilder:printcolumn:name="Version",type="string",JSONPath=".status.controlPlaneVersion.current",description="IBM control plane version"
// +kubebuilder:printcolumn:name="Kubernetes",type="string",JSONPath=".status.version",description="Kubernetes version the API server reports"
// +kubebuilder:printcolumn:name="State",type="string",JSONPath=".status.state",description="IBM cluster state"
// +kubebuilder:printcolumn:name="Available",type="string",JSONPath=".status.conditions[?(@.type=='Available')].status",description="Control plane available"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Time duration since creation of IBMCloudManagedControlPlane"
// +kubebuilder:printcolumn:name="ID",type="string",priority=1,JSONPath=".status.clusterID",description="IBM cluster ID"
// +kubebuilder:printcolumn:name="Endpoint",type="string",priority=1,JSONPath=".spec.controlPlaneEndpoint.host",description="Control plane endpoint host"
// +kubebuilder:printcolumn:name="Upgrades",type="string",priority=1,JSONPath=".status.controlPlaneVersion.available",description="Minors IBM's upgrade path lists for the control plane, the only ones spec.version can be raised to"
// +kubebuilder:printcolumn:name="Outbound",type="string",priority=1,JSONPath=".status.outboundTrafficProtection",description="Outbound traffic protection IBM reports (Enabled blocks public egress of the workers)"

// IBMCloudManagedControlPlane is an IBM Cloud Kubernetes Service or Red Hat OpenShift on IBM Cloud cluster (VPC Gen2).
type IBMCloudManagedControlPlane struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec is the desired IBM cluster.
	// +required
	Spec IBMCloudManagedControlPlaneSpec `json:"spec,omitempty,omitzero"`

	// status is the observed state.
	// +optional
	Status IBMCloudManagedControlPlaneStatus `json:"status,omitempty,omitzero"`
}

// +kubebuilder:object:root=true

// IBMCloudManagedControlPlaneList contains a list of IBMCloudManagedControlPlane.
type IBMCloudManagedControlPlaneList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []IBMCloudManagedControlPlane `json:"items"`
}

// GetConditions returns the v1beta2 conditions of the IBMCloudManagedControlPlane. It implements the CAPI
// conditions.Getter interface, so util/conditions and the patch helper can read the conditions.
func (r *IBMCloudManagedControlPlane) GetConditions() []metav1.Condition {
	return r.Status.Conditions
}

// SetConditions replaces the v1beta2 conditions of the IBMCloudManagedControlPlane with conditions. It implements the CAPI
// conditions.Setter interface; callers normally use util/conditions.Set instead of calling it directly.
func (r *IBMCloudManagedControlPlane) SetConditions(conditions []metav1.Condition) {
	r.Status.Conditions = conditions
}
