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
	"fmt"
	"regexp"
	"strings"
)

// The domain types below are CAPIBM's view of the IBM Cloud Kubernetes Service API. Every field was checked against
// the SDK structs at commit 61af133 and against the live fixtures in testdata/. They carry no IBM free text that a
// controller would store in status: ControlPlaneStatus feeds readiness checks and messages only, and IBMMessage feeds
// events only.

// Cluster is one IKS or ROKS cluster on VPC Gen2 as GetCluster reports it.
type Cluster struct {
	// ID is IBM's cluster ID, for example "c0abcdefghijklmnopqr" (20 characters).
	ID string
	// Name is the cluster name, unique per account and region.
	Name string
	// CRN is the cluster CRN; its account segment yields the account ID of the Nodes' provider IDs.
	CRN string
	// Type is "kubernetes" (IKS) or "openshift" (ROKS).
	Type string
	// Provider is "vpc-gen2" for every cluster CAPIBM manages.
	Provider string
	// ResourceGroupID is the ID of the cluster's resource group.
	ResourceGroupID string
	// CreatedDate is IBM's raw creation time, for example "2026-11-16T03:05:33+0000" (observed on IBM Cloud). It is
	// kept raw because the binding rules parse it with the layouts of assumptions.CreatedDateLayouts.
	CreatedDate string
	// State is the cluster state, for example "deploying", "deployed", "pending", "normal", "deleting".
	State string
	// ControlPlaneState is lifecycle.masterState, for example "deploying" or "deployed".
	ControlPlaneState string
	// ControlPlaneHealth is lifecycle.masterHealth; it was observed to stay "" for minutes after the control plane is
	// ready.
	ControlPlaneHealth string
	// ControlPlaneStatus is lifecycle.masterStatus with surrounding white space removed, for example "Ready" or "Deploy
	// in progress.". It feeds IsControlPlaneReady and messages only, never status fields.
	ControlPlaneStatus string
	// ControlPlaneKubeVersion is the control plane version, for example "1.36.5_1537" or "4.21.35_1537_openshift".
	ControlPlaneKubeVersion string
	// TargetVersion is the version IBM is updating the control plane to; it equals ControlPlaneKubeVersion when no
	// update runs.
	TargetVersion string
	// VersionEOS is the end-of-service date of the control plane version; "" when IBM reports none.
	VersionEOS string
	// ControlPlaneURL is the URL CAPIBM talks to; "" until the control plane is deployed.
	ControlPlaneURL string
	// PublicServiceEndpointURL is the public service endpoint URL; "" until deployed or when disabled.
	PublicServiceEndpointURL string
	// PrivateServiceEndpointURL is the private service endpoint URL; "" until deployed.
	PrivateServiceEndpointURL string
	// VirtualPrivateEndpointURL is the URL of the cluster's virtual private endpoint (VPE) gateway in its VPC; "" until
	// deployed. Outside regions with per-cluster hosts it names another host than both service endpoint URLs (observed
	// on IBM Cloud: https://<cluster>.vpe.private.eu-de.containers.cloud.ibm.com:<port> next to the shared
	// c<N>.private.eu-de host), and a kubeconfig for the VPE gateway names it. The pinned SDK does not model it;
	// GetCluster decodes it from the raw answer.
	VirtualPrivateEndpointURL string
	// VPCIDs are getCluster's vpcs: the IDs of the VPCs the cluster's workers attach to. Observed on IBM Cloud in every
	// captured answer of a VPC cluster, IKS and ROKS, from the first answer while the control plane deploys: one ID,
	// the VPC of the create request. The binding (row 6) checks it before it adopts a same-named cluster. nil when IBM
	// sends none. The pinned SDK does not model it; GetCluster decodes it from the raw answer.
	VPCIDs []string
	// CARotationStatus is caCertRotationStatus.status, the step of the cluster's CA rotation: create_in_progress,
	// ready_for_rotation, rotating or rotation_complete (the values and their meaning are in
	// pkg/cloud/scope/managed/assumptions.go); "" when no CA rotation was ever started, and on IBM's error path.
	CARotationStatus string
	// CARotationTriggerDate is caCertRotationStatus.actionTriggerDate, raw: when the current step was requested (the
	// CA create for create_in_progress and ready_for_rotation, the rotate for rotating and rotation_complete); "" when
	// no CA rotation was ever started.
	CARotationTriggerDate string
	// CARotationCompletedDate is caCertRotationStatus.actionCompletedDate, raw: when the CA create
	// (ready_for_rotation) or the rotate (rotation_complete) ended; "" while IBM works on a step and when no CA
	// rotation was ever started.
	CARotationCompletedDate string
	// PodSubnet is the pod CIDR, for example "172.17.0.0/18".
	PodSubnet string
	// ServiceSubnet is the service CIDR, for example "172.21.0.0/16".
	ServiceSubnet string
	// OutboundTrafficProtection is IBM's outboundTrafficProtection: OutboundTrafficProtectionEnabled or
	// OutboundTrafficProtectionDisabled as IBM reports it, or "" when IBM's answer does not carry the field (a cluster
	// without IBM's secure-by-default networking). Observed on IBM Cloud in every captured answer since 2026-11-16, IKS
	// and ROKS, in every state from deploying on. The pinned SDK does not model it; GetCluster decodes it from the raw
	// answer.
	OutboundTrafficProtection string
	// SecureByDefault is IBM's secureByDefault, "enabled" in every captured answer (observed on IBM Cloud, IKS 1.36 and
	// ROKS 4.21 and 4.22); "" when IBM's answer does not carry it. Informational: outbound traffic protection exists only
	// on a secure-by-default cluster. Decoded from the raw answer like OutboundTrafficProtection.
	SecureByDefault string
	// NetworkPlugin is IBM's networkPlugin, the cluster's container network plugin as IBM names it: "Calico" in every
	// captured answer (observed on IBM Cloud, IKS and ROKS), NetworkPluginOVNKubernetes for a ROKS cluster created with
	// it; "" when IBM's answer does not carry it. Decoded from the raw answer like OutboundTrafficProtection.
	NetworkPlugin string
}

// IBM's values of getCluster's outboundTrafficProtection, observed on IBM Cloud: "enabled" on every cluster created
// without disableOutboundTrafficProtection (IKS 1.36, ROKS 4.21 and 4.22, 2026-11-16 to 2026-11-18), "disabled" on every
// cluster created with disableOutboundTrafficProtection true (2026-11-25 and 2026-11-26) and within about 25 seconds of
// an accepted POST /network/v2/outbound-traffic-protection disable-outbound-protection (13 harness runs, 2026-11-17 to
// 2026-11-26).
const (
	// OutboundTrafficProtectionEnabled is the value of a cluster whose workers reach only IBM's own endpoints and the
	// cluster's VPC: IBM blocks their public outbound traffic.
	OutboundTrafficProtectionEnabled = "enabled"
	// OutboundTrafficProtectionDisabled is the value of a cluster whose workers reach public destinations (through a
	// public gateway of their subnet).
	OutboundTrafficProtectionDisabled = "disabled"
)

// The container network plugins IBM documents for createCluster's networkPlugin today: IBM's CLI documents "Accepted
// values: Calico, OVNKubernetes" for the same choice (`ibmcloud ks cluster create vpc-gen2 --cni`, cli-ks-plugin-v2.md,
// docs of 2026-11-10), and IBM offers OVN-Kubernetes on OpenShift 4.20 and later with RHCOS workers (IBM docs openshift
// cni.md, last updated 2026-11-10). IBM's getCluster answers networkPlugin "Calico" for clusters created without the
// field (observed on IBM Cloud). CreateCluster sends any value of the right form (networkPluginForm): which plugin IBM
// offers where is IBM's to decide, and the constants only name the values CAPIBM compares against.
const (
	// NetworkPluginCalico is Calico, IBM's default today.
	NetworkPluginCalico = "Calico"
	// NetworkPluginOVNKubernetes is OVN-Kubernetes (offered today on OpenShift 4.20 and later with RHCOS workers).
	NetworkPluginOVNKubernetes = "OVNKubernetes"
)

// networkPluginForm is the form of IBM's network plugin names, for example Calico or OVNKubernetes: a letter, then
// letters and digits. IBMCloudManagedControlPlane spec.networkPlugin has the same pattern, so a value the API server
// admitted always passes. IBM validates the name itself.
var networkPluginForm = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)

// maxNetworkPluginLength is the MaxLength of IBMCloudManagedControlPlane spec.networkPlugin.
const maxNetworkPluginLength = 32

// MaxClusterSecurityGroups is how many security groups createCluster's securityGroupIDs may name: IBM applies at most
// five security groups to a worker, its own kube-<clusterID> group included ("A total of five security groups can be
// applied to your cluster", IBM docs vpc-security-group-manage.md, last updated 2026-07-27), and CAPIBM creates no pool
// with security groups of its own.
const MaxClusterSecurityGroups = 4

// CreateClusterRequest is the input of CreateCluster. CreateCluster validates it before sending anything.
type CreateClusterRequest struct {
	// Name is the IBM cluster name. Required.
	Name string
	// ResourceGroupID is the resource group the cluster is created in, sent as X-Auth-Resource-Group. Required: the
	// SDK marks the header as required and CAPIBM always knows the group (IBMCloudManagedCluster spec.resourceGroup).
	ResourceGroupID string
	// KubeVersion is the minor to create, for example "1.36" or "4.21_openshift"; IBM picks the newest patch (observed
	// on IBM Cloud). Required.
	KubeVersion string
	// DisablePublicServiceEndpoint creates a cluster with only the private service endpoint. Always sent.
	DisablePublicServiceEndpoint bool
	// PodSubnet is the pod CIDR; "" lets IBM choose its default.
	PodSubnet string
	// ServiceSubnet is the service CIDR; "" lets IBM choose its default.
	ServiceSubnet string
	// COSInstanceCRN is the Cloud Object Storage instance that backs the cluster's internal registry; "" sends none.
	// IBM requires it for a ROKS cluster on VPC today (it refuses the create with E7278 without it); which
	// distribution accepts it is IBM's to decide, so CreateCluster sends it whenever it is set.
	COSInstanceCRN string
	// DefaultWorkerPoolEntitlement is "" or "ocp_entitled" (an initial pool covered by an existing OpenShift licence;
	// IBM offers it for OpenShift pools today).
	DefaultWorkerPoolEntitlement string
	// OutboundTrafficProtectionDisabled creates the cluster without IBM's outbound traffic protection, so that its workers
	// reach public destinations through the public gateways of their subnets. Always sent, as
	// disableOutboundTrafficProtection true or false, so that the request says what happens, as DeleteCluster always
	// sends deleteResources; false keeps IBM's default (protection on, IKS 1.30 and later, ROKS 4.15 and later).
	OutboundTrafficProtectionDisabled bool
	// SecurityGroupIDs are up to MaxClusterSecurityGroups IDs of VPC security groups that IBM applies to every worker of
	// the cluster, next to its own kube-<clusterID> group. Sent only when set; IBM cannot change them after the create.
	SecurityGroupIDs []string
	// NetworkPlugin is the container network plugin of the cluster in IBM's name for it, for example
	// NetworkPluginCalico or NetworkPluginOVNKubernetes; "" lets IBM choose its default (Calico today). Sent only when
	// set, whatever the distribution; only its form is checked (networkPluginForm), and IBM decides about the value.
	NetworkPlugin string
	// WorkerPool is the cluster's initial worker pool. Required.
	WorkerPool InitialWorkerPool
}

// CreateClusterResult is what a successful CreateCluster returns.
type CreateClusterResult struct {
	// ClusterID is the ID of the new cluster; never "" (CreateCluster reports a 201 without an ID as an error).
	ClusterID string
	// IncidentID is the incident ID IBM attached to NonCriticalErrors; "" when there are none.
	IncidentID string
	// NonCriticalErrors are the items of IBM's non_critical_errors: the cluster was created, but IBM could not
	// complete something, for example the registry access policy (code E49df). They feed events and condition
	// messages; they are never a failure.
	NonCriticalErrors []IBMMessage
}

// IBMMessage is one item of an IBM message list. Description and RecoveryCLI are IBM free text: they go into events
// only and are never stored in status.
type IBMMessage struct {
	// Code is IBM's message code, for example "E49df".
	Code string
	// Type is IBM's message type, for example "Provisioning".
	Type string
	// Description is IBM's explanation.
	Description string
	// RecoveryCLI is IBM's suggested remedy.
	RecoveryCLI string
}

// InitialWorkerPool is the worker pool CreateCluster creates together with the cluster.
type InitialWorkerPool struct {
	// Name is the pool name; "" lets IBM name it "default".
	Name string
	// Flavor is the worker flavor, for example "bx2.4x16". Required.
	Flavor string
	// VPCID is the VPC the workers attach to. Required.
	VPCID string
	// WorkerCountPerZone is the number of workers in each zone. Required, at least 1.
	WorkerCountPerZone int64
	// Zones lists the zones and the subnet of each. Required, at least one, no zone twice.
	Zones []ZoneSubnet
	// OperatingSystem is the worker operating system as IBM names it, for example "UBUNTU_24_64" or "RHCOS"; "" lets
	// IBM choose its default (observed on IBM Cloud: UBUNTU_24_64 on IKS 1.36, RHCOS on ROKS 4.21). Sent as
	// workerPool.operatingSystem only when set.
	OperatingSystem string
}

// ZoneSubnet pairs a zone with the VPC subnet the workers of that zone use.
type ZoneSubnet struct {
	// Zone is the VPC zone, for example "eu-de-1".
	Zone string
	// SubnetID is the ID of a VPC subnet in Zone.
	SubnetID string
}

// Versions are the versions IBM offers for new clusters and control plane updates.
type Versions struct {
	// Kubernetes are the IKS versions.
	Kubernetes []ReleaseVersion
	// OpenShift are the ROKS versions; Major and Minor are OpenShift's, for example 4.21.
	OpenShift []ReleaseVersion
}

// ReleaseVersion is one offered version.
type ReleaseVersion struct {
	// Major is the major version.
	Major int
	// Minor is the minor version.
	Minor int
	// Patch is the newest patch IBM offers for this minor.
	Patch int
	// Default is true for the version IBM uses when none is requested.
	Default bool
	// EndOfService is IBM's end-of-service date, for example "2027-01-20T23:59:59+0000"; "" when none is announced.
	EndOfService string
}

// AdminKubeconfig holds the parts of IBM's admin kubeconfig that CAPIBM uses. KeyPEM is a cluster-admin private key:
// never log it; String and GoString redact it.
type AdminKubeconfig struct {
	// Server is the kubeconfig's server, which equals the cluster's masterURL (observed on IBM Cloud).
	Server string
	// CertificateAuthorityPEM is the cluster CA from certificate-authority-data. IKS: the cluster CA; ROKS: nil,
	// because the ROKS control plane serves a publicly trusted certificate (observed on IBM Cloud).
	CertificateAuthorityPEM []byte
	// CertificatePEM is client-certificate-data: IBM's admin client certificate (O=ibm-admins, valid two years).
	CertificatePEM []byte
	// KeyPEM is client-key-data: the private key of CertificatePEM.
	KeyPEM []byte
}

// String describes k without its private key, so that a stray log line cannot leak it.
func (k AdminKubeconfig) String() string {
	return fmt.Sprintf("AdminKubeconfig{Server: %q, CertificateAuthorityPEM: %d bytes, CertificatePEM: %d bytes, KeyPEM: <redacted>}",
		k.Server, len(k.CertificateAuthorityPEM), len(k.CertificatePEM))
}

// GoString redacts the private key in %#v output as well.
func (k AdminKubeconfig) GoString() string {
	return k.String()
}

// CACertificate is the cluster CA as getCACert returns it.
type CACertificate struct {
	// PEM is the CA certificate bundle, decoded from IBM's base64 caCert field.
	PEM []byte
	// RotatedAt is IBM's rotatedAt value as text; "" when IBM sends none.
	RotatedAt string
}

// KubeconfigEndpoint selects the server of IBM's admin kubeconfig: getKubeconfig's endpointType query parameter as a
// named choice. IBM's swagger (2026-11-17) documents the values default, private, vpe, link and vpc, default being the
// default. CAPIBM manages VPC Gen2 clusters only, so it offers the three that select an endpoint of such a cluster and
// never sends link (Satellite) or vpc (undocumented meaning).
type KubeconfigEndpoint string

const (
	// KubeconfigEndpointDefault sends no endpointType: IBM's default, whose server is the cluster's masterURL
	// (observed on IBM Cloud on both flavors).
	KubeconfigEndpointDefault KubeconfigEndpoint = ""
	// KubeconfigEndpointPrivate sends endpointType=private: a kubeconfig for the private service endpoint.
	KubeconfigEndpointPrivate KubeconfigEndpoint = "private"
	// KubeconfigEndpointVPE sends endpointType=vpe: a kubeconfig for the cluster's virtual private endpoint gateway.
	KubeconfigEndpointVPE KubeconfigEndpoint = "vpe"
)

// valid reports whether e is one of the values CAPIBM sends.
func (e KubeconfigEndpoint) valid() bool {
	switch e {
	case KubeconfigEndpointDefault, KubeconfigEndpointPrivate, KubeconfigEndpointVPE:
		return true
	default:
		return false
	}
}

// PersistentStorage is what DeleteCluster asks IBM to do with the persistent storage of the cluster it deletes. It is
// IBM's deleteResources query parameter as a named choice, so that a call site says which one it makes: the zero value
// is neither and DeleteCluster refuses it, because a deletion of data must never be the result of a forgotten argument.
// Either way IBM deletes nothing that the cluster does not own (confirmed by the IKS API team, 2026-11-23), and the
// choice is about storage only: IBM removed the VPC load balancers of the cluster's LoadBalancer Services with either
// value (observed on IBM Cloud 2026-11-26, ROKS 4.22 in eu-de, within 5 minutes of the cluster's 404).
type PersistentStorage string

const (
	// RetainPersistentStorage sends deleteResources=false: IBM keeps the storage of the cluster's persistent volumes.
	// Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de): every VPC Block volume, VPC File share (with its mount
	// target) and VPC Block snapshot that the cluster had created stayed, whatever the reclaimPolicy of its storage
	// class or the deletionPolicy of its VolumeSnapshotClass.
	RetainPersistentStorage PersistentStorage = "Retain"
	// DeletePersistentStorage sends deleteResources=true, the API form of "ibmcloud ks cluster rm --delete-storage":
	// it asks IBM to delete the cluster's persistent storage (on VPC nothing else: IBM removes subnets with a cluster
	// only on classic infrastructure), and deleted data cannot be recovered. IBM deletes only what the cluster owns
	// (confirmed by the IKS API team, 2026-11-23). Observed on IBM Cloud (IKS 1.36 on 2026-11-18 for a volume of
	// ibmc-vpc-block-10iops-tier; ROKS 4.22 in eu-de on 2026-11-26 for the rest): by the time IBM reported the cluster
	// deleted, it had deleted the VPC Block volumes and VPC File shares that storage classes with reclaimPolicy Delete
	// provisioned, and it kept those of storage classes with reclaimPolicy Retain and every VPC Block snapshot, also
	// one of a VolumeSnapshotClass with deletionPolicy Delete. Statically provisioned storage is not the cluster's, and
	// IBM's documentation says that the storage of a cluster deleted in an unhealthy state may remain, so callers must
	// not report the storage as deleted.
	DeletePersistentStorage PersistentStorage = "Delete"
)

// deleteResources returns IBM's deleteResources query value for p, and false when p is neither choice.
func (p PersistentStorage) deleteResources() (string, bool) {
	switch p {
	case RetainPersistentStorage:
		return "false", true
	case DeletePersistentStorage:
		return "true", true
	default:
		return "", false
	}
}

// RegistryBucket is what DeleteCluster asks IBM to do with the bucket of a cluster's internal image registry, which
// IBM created in the Cloud Object Storage instance named at create, together with a service key for it (today for a
// ROKS cluster; IBM creates none for an IKS cluster). It is IBM's deleteOpenShiftRegistryCOSBucket query parameter as a
// named choice of three: no parameter, false and true. Unlike PersistentStorage its zero value is valid:
// NoRegistryBucket sends no parameter, as the SDK's own RemoveCluster request does, which is the choice for a cluster
// whose control plane names no registry bucket and the form in which the control plane asks IBM to keep the bucket
// (managed.RegistryBucketOnDelete), because keeping the bucket is IBM's default without the parameter, as it is the IBM
// Cloud CLI's `cluster rm -f` without --delete-openshift-registry-cos-bucket (which sends false). DeleteCluster sends
// whichever choice it is given, whatever the distribution: which clusters have a registry bucket is IBM's business.
type RegistryBucket string

const (
	// NoRegistryBucket sends no deleteOpenShiftRegistryCOSBucket: the choice for a cluster whose control plane names no
	// registry bucket, and for a cluster whose bucket is to be kept, since IBM's default without the parameter keeps the
	// bucket and its service key (the IKS API team's answer of 2026-11-28 and IBM's CLI reference, cited at
	// managed.RegistryBucketOnDelete). Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de): without the parameter IBM
	// kept the registry bucket, with deleteResources=false and true alike.
	NoRegistryBucket RegistryBucket = ""
	// RetainRegistryBucket sends deleteOpenShiftRegistryCOSBucket=false: it asks IBM to keep the registry bucket, the
	// images in it and its service key. It is the IBM Cloud CLI's own form of that default: its plugin (container-service
	// 1.0.905) sends false for `cluster rm -f` without --delete-openshift-registry-cos-bucket, for which IBM's CLI
	// reference documents that the bucket and its service key are not deleted (managed.RegistryBucketOnDelete). The
	// control plane sends NoRegistryBucket for the same choice, the form observed on IBM Cloud.
	RetainRegistryBucket RegistryBucket = "Retain"
	// DeleteRegistryBucket sends deleteOpenShiftRegistryCOSBucket=true: it asks IBM to delete the registry bucket, with
	// every image in it, and its service key (IBM's API description of the parameter: "To delete the COS bucket and the
	// associated service key that holds OpenShift registry backups, pass true"). Deleted images cannot be recovered.
	DeleteRegistryBucket RegistryBucket = "Delete"
)

// deleteOpenShiftRegistryCOSBucket returns IBM's deleteOpenShiftRegistryCOSBucket query value for b and whether to send
// it at all: nothing for NoRegistryBucket, "false" for Retain, "true" for Delete. ok is false when b is none of them.
func (b RegistryBucket) deleteOpenShiftRegistryCOSBucket() (value string, send, ok bool) {
	switch b {
	case NoRegistryBucket:
		return "", false, true
	case RetainRegistryBucket:
		return "false", true, true
	case DeleteRegistryBucket:
		return "true", true, true
	default:
		return "", false, false
	}
}

// DeleteClusterOptions is what DeleteCluster asks IBM to delete together with the cluster. DeleteCluster validates it
// before it sends anything.
type DeleteClusterOptions struct {
	// PersistentStorage is the choice for the cluster's persistent storage, sent as deleteResources. Required: Retain or
	// Delete, never the zero value.
	PersistentStorage PersistentStorage
	// RegistryBucket is the choice for the registry bucket, sent as deleteOpenShiftRegistryCOSBucket: NoRegistryBucket
	// (the zero value, no parameter, IBM's default) for a cluster whose control plane names no registry bucket and for
	// a bucket to keep, DeleteRegistryBucket for a bucket to delete; RetainRegistryBucket sends an explicit false.
	RegistryBucket RegistryBucket
}

// validate checks o before DeleteCluster sends it. The error names every invalid choice and what to pass instead, and
// wraps ErrInvalidRequest.
func (o DeleteClusterOptions) validate() error {
	var problems []string
	if _, ok := o.PersistentStorage.deleteResources(); !ok {
		problems = append(problems, fmt.Sprintf("the persistent storage choice %q is neither %q nor %q; pass the "+
			"IBMCloudManagedControlPlane's spec.deletion.persistentStorage, with Retain for an omitted value",
			o.PersistentStorage, RetainPersistentStorage, DeletePersistentStorage))
	}
	if _, _, ok := o.RegistryBucket.deleteOpenShiftRegistryCOSBucket(); !ok {
		problems = append(problems, fmt.Sprintf("the registry bucket choice %q is none of %q (sends no "+
			"deleteOpenShiftRegistryCOSBucket: no registry bucket named, or a bucket to keep), %q (sends "+
			"false) and %q (sends true); derive it from the IBMCloudManagedControlPlane's spec.deletion.registryBucket",
			o.RegistryBucket, NoRegistryBucket, RetainRegistryBucket, DeleteRegistryBucket))
	}
	if len(problems) == 0 {
		return nil
	}
	return invalidRequest(OpDeleteCluster, strings.Join(problems, "; "))
}

// ListedCluster is one cluster of ListClusters: the fields of IBM's account-wide listing that a caller needs to find a
// cluster by its ID and to say where IBM lists it. It is not a Cluster: the listing carries fewer fields than
// getCluster, and a caller that needs more reads the cluster with GetCluster.
type ListedCluster struct {
	// ID is the IBM cluster ID.
	ID string
	// Name is the IBM cluster name.
	Name string
	// ResourceGroupID is the ID of the resource group IBM lists the cluster in (resourceGroup).
	ResourceGroupID string
	// State is IBM's cluster state token, as GetCluster's Cluster.State (normal, deleting, delete_failed, ...).
	State string
}

// CreateWorkerPoolRequest is the input of CreateWorkerPool. CreateWorkerPool validates it before sending anything.
type CreateWorkerPoolRequest struct {
	// ClusterID is the IBM cluster ID. Required.
	ClusterID string
	// ResourceGroupID is the cluster's resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), sent as
	// X-Auth-Resource-Group, which IBM needs on every request that names a cluster, Confirmed by the IKS API team
	// (2026-11-28). Required.
	ResourceGroupID string
	// Name is the pool name (IBMCloudManagedMachinePool spec.poolName). Required.
	Name string
	// Flavor is the worker flavor, for example "bx2.4x16". Required.
	Flavor string
	// VPCID is the VPC the workers attach to. Required.
	VPCID string
	// WorkerCountPerZone is the number of workers in each zone. Required, at least 1.
	WorkerCountPerZone int64
	// Zones lists the zones and the subnet of each; they are created with the pool in the same call. Required, at least
	// one, no zone twice.
	Zones []ZoneSubnet
	// Entitlement is "" or "ocp_entitled" (a pool covered by an existing OpenShift licence; IBM offers it for OpenShift
	// pools today, and IBM decides).
	Entitlement string
	// OperatingSystem is IBM's operating system for the pool's workers, for example "UBUNTU_24_64" or "RHCOS"
	// (IBMCloudManagedMachinePool spec.operatingSystem). "" sends none, and IBM applies its default for the cluster
	// version. IBM validates the value; CreateWorkerPool only checks its form (operatingSystemProblem).
	OperatingSystem string
}

// WorkerPool is one worker pool as ListWorkerPools reports it.
type WorkerPool struct {
	// ID is IBM's pool ID, "<clusterID>-<7 hex characters>" (observed on IBM Cloud).
	ID string
	// Name is the pool name.
	Name string
	// Flavor is the worker flavor.
	Flavor string
	// ActualState is lifecycle.actualState; "" on a steady pool, "deleting" or "deleted" while it goes.
	ActualState string
	// SizePerZone is the pool's workerCount: the desired workers per zone.
	SizePerZone int64
	// Zones are the pool's zones.
	Zones []WorkerPoolZone
	// AutoscaleEnabled is true when IBM's cluster autoscaler owns the pool size; CAPIBM then never resizes it.
	AutoscaleEnabled bool
	// IsBalanced is IBM's balance flag.
	IsBalanced bool
	// OperatingSystem is the operating system IBM records for the pool, for example "UBUNTU_24_64" or "RHCOS": the one
	// IBM gives the pool's new and replaced workers (a replace with update=true moves a worker to it). It changes only
	// when it is set (createWorkerPool, setWorkerPoolOperatingSystem), never with a cluster upgrade.
	OperatingSystem string
}

// WorkerPoolZone is one zone of a worker pool.
type WorkerPoolZone struct {
	// ID is the zone, for example "eu-de-1".
	ID string
	// WorkerCount is IBM's current worker count in the zone; it was observed to lag the pool's SizePerZone after create.
	WorkerCount int64
	// AutobalanceEnabled gates worker replacement; SDK WorkerPoolZoneResponse.AutobalanceEnabled.
	AutobalanceEnabled bool
}

// Worker is one worker as ListWorkers reports it.
type Worker struct {
	// ID is IBM's worker ID; the Node's provider ID ends with it.
	ID string
	// PoolID is the ID of the worker's pool.
	PoolID string
	// Zone is the worker's zone (IBM's location).
	Zone string
	// ActualState is lifecycle.actualState, for example "provisioning", "deployed", "deleting", "deleted".
	ActualState string
	// PendingOperation is lifecycle.pendingOperation. Observed on IBM Cloud 2026-11-26 (IKS 1.36): "delete" from the
	// moment IBM accepts a removeWorker or replaceWorker until the worker is deleting, "" on every other worker.
	PendingOperation string
	// HealthState is health.state, for example "normal".
	HealthState string
	// KubeVersionActual is the version the worker runs, for example "1.36.5_1540"; "" while provisioning.
	KubeVersionActual string
	// KubeVersionTarget is the version IBM would move the worker to.
	KubeVersionTarget string
	// KubeVersionDesired is the version IBM provisions the worker with.
	KubeVersionDesired string
	// ActualOperatingSystem is lifecycle.actualOperatingSystem, the operating system the worker runs, for example
	// "UBUNTU_24_64" or "RHCOS"; "" while IBM reports none (observed on IBM Cloud on ROKS workers that were still
	// provision_pending). The pinned SDK does not model it; ListWorkers decodes it from the raw answer.
	ActualOperatingSystem string
	// DesiredOperatingSystem is lifecycle.desiredOperatingSystem, the operating system IBM provisions the worker with.
	// The pinned SDK does not model it; ListWorkers decodes it from the raw answer.
	DesiredOperatingSystem string
	// Message is lifecycle.message, IBM's free-text note on the worker's state, for example "Infrastructure instance
	// status is 'starting'" or "Attempting to provision worker (attempt 21)" (observed on IBM Cloud). CAPIBM shows it
	// only where a condition must explain why IBM's new worker of a surge failed or is stuck (trimmed to one line), never
	// in a message that is rewritten on every reconcile.
	Message string
	// MessageDetails is lifecycle.messageDetails, IBM's free-text reason behind Message. It carries what Message leaves
	// out: observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1540) a worker whose subnet had no free address stayed
	// provision_pending for 30 minutes with Message "Attempting to provision worker (attempt N)" and MessageDetails
	// "The subnet '<id>' has no available IPv4 addresses.", which once flipped to "The back-end service is temporarily
	// unavailable." for one attempt. CAPIBM shows it next to Message, under the same rules.
	MessageDetails string
}

// entitlementOCPEntitled is the one worker-pool entitlement besides none: the customer brings its own OpenShift
// license (IBM offers it for OpenShift pools today; which clusters accept it is IBM's to decide).
const entitlementOCPEntitled = "ocp_entitled"

// validate checks r before CreateCluster sends it. The error names every missing or malformed field and the accepted
// form, and wraps ErrInvalidRequest.
func (r CreateClusterRequest) validate() error {
	var problems []string
	if r.Name == "" {
		problems = append(problems, "Name is empty; pass the IBM cluster name")
	}
	if r.ResourceGroupID == "" {
		problems = append(problems, "ResourceGroupID is empty; pass the ID of the cluster's resource group (IBMCloudManagedCluster spec.resourceGroup), which IBM requires as X-Auth-Resource-Group")
	}
	if r.KubeVersion == "" {
		problems = append(problems, `KubeVersion is empty; pass a minor such as "1.36" or "4.21_openshift"`)
	}
	if r.DefaultWorkerPoolEntitlement != "" && r.DefaultWorkerPoolEntitlement != entitlementOCPEntitled {
		problems = append(problems, fmt.Sprintf("DefaultWorkerPoolEntitlement %q is not supported; pass \"\" or %q", r.DefaultWorkerPoolEntitlement, entitlementOCPEntitled))
	}
	if problem := networkPluginProblem(r.NetworkPlugin); problem != "" {
		problems = append(problems, problem)
	}
	problems = append(problems, securityGroupProblems(r.SecurityGroupIDs)...)
	problems = append(problems, r.WorkerPool.problems()...)
	if len(problems) == 0 {
		return nil
	}
	return invalidRequest(OpCreateCluster, strings.Join(problems, "; "))
}

// validate checks r before CreateWorkerPool sends it. The error names every missing or malformed field and the
// accepted form, and wraps ErrInvalidRequest.
func (r CreateWorkerPoolRequest) validate() error {
	var problems []string
	if r.ClusterID == "" {
		problems = append(problems, "ClusterID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	if r.ResourceGroupID == "" {
		problems = append(problems, "ResourceGroupID is empty; pass spec.resourceGroup.id of the IBMCloudManagedCluster, which "+
			"CAPIBM sends as X-Auth-Resource-Group with every request that names a cluster, as IBM requires")
	}
	if r.Name == "" {
		problems = append(problems, "Name is empty; pass the pool name (IBMCloudManagedMachinePool spec.poolName)")
	}
	if r.Flavor == "" {
		problems = append(problems, "Flavor is empty; pass a VPC worker flavor such as bx2.4x16")
	}
	if r.VPCID == "" {
		problems = append(problems, "VPCID is empty; pass the ID of the VPC the workers attach to")
	}
	if r.WorkerCountPerZone < 1 {
		problems = append(problems, fmt.Sprintf("WorkerCountPerZone is %d; pass at least 1", r.WorkerCountPerZone))
	}
	if r.Entitlement != "" && r.Entitlement != entitlementOCPEntitled {
		problems = append(problems, fmt.Sprintf("Entitlement %q is not supported; pass \"\" or %q", r.Entitlement, entitlementOCPEntitled))
	}
	if problem := operatingSystemProblem("OperatingSystem", r.OperatingSystem, true); problem != "" {
		problems = append(problems, problem)
	}
	problems = append(problems, zoneProblems("Zones", r.Zones)...)
	if len(problems) == 0 {
		return nil
	}
	return invalidRequest(OpCreateWorkerPool, strings.Join(problems, "; "))
}

// problems lists what is missing or malformed in p, each with the accepted form.
func (p InitialWorkerPool) problems() []string {
	var problems []string
	if p.Flavor == "" {
		problems = append(problems, "WorkerPool.Flavor is empty; pass a VPC worker flavor such as bx2.4x16")
	}
	if p.VPCID == "" {
		problems = append(problems, "WorkerPool.VPCID is empty; pass the ID of the VPC the workers attach to")
	}
	if p.WorkerCountPerZone < 1 {
		problems = append(problems, fmt.Sprintf("WorkerPool.WorkerCountPerZone is %d; pass at least 1", p.WorkerCountPerZone))
	}
	if problem := operatingSystemProblem("WorkerPool.OperatingSystem", p.OperatingSystem, true); problem != "" {
		problems = append(problems, problem)
	}
	return append(problems, zoneProblems("WorkerPool.Zones", p.Zones)...)
}

// zoneProblems lists what is missing or malformed in a zone list: it must name at least one zone, each zone once,
// each with a subnet.
//
// Parameters:
//   - field is the name of the list in messages, for example "WorkerPool.Zones".
//   - zones is the list.
func zoneProblems(field string, zones []ZoneSubnet) []string {
	if len(zones) == 0 {
		return []string{field + " is empty; pass at least one zone with the ID of its subnet"}
	}
	var problems []string
	seen := make(map[string]bool, len(zones))
	for i, zone := range zones {
		if zone.Zone == "" {
			problems = append(problems, fmt.Sprintf("%s[%d].Zone is empty; pass a VPC zone such as eu-de-1", field, i))
		} else if seen[zone.Zone] {
			problems = append(problems, fmt.Sprintf("%s[%d].Zone %q appears twice; list each zone once", field, i, zone.Zone))
		}
		seen[zone.Zone] = true
		if zone.SubnetID == "" {
			problems = append(problems, fmt.Sprintf("%s[%d].SubnetID is empty; pass the ID of a VPC subnet in zone %q", field, i, zone.Zone))
		}
	}
	return problems
}

// operatingSystemForm is the form of IBM's operating system names, for example UBUNTU_24_64, RHCOS or RHEL_9_64: an
// upper-case letter, then upper-case letters, digits and underscores. IBMCloudManagedMachinePool spec.operatingSystem
// has the same pattern, so a value the API server admitted always passes. IBM validates the name itself.
var operatingSystemForm = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)

// maxOperatingSystemLength is the MaxLength of IBMCloudManagedMachinePool spec.operatingSystem.
const maxOperatingSystemLength = 32

// networkPluginProblem returns what is wrong with the network plugin name of a create request, with the accepted form,
// or "" when it is fine. "" is fine: it sends none, and IBM picks its default. Only the form is checked: which plugins
// IBM offers, and for which distribution, version and workers, changes with IBM's releases, and IBM decides what happens
// to a plugin it does not offer (whether it refuses or ignores one is not verified).
//
// Parameters:
//   - value is the name.
func networkPluginProblem(value string) string {
	if value == "" || (len(value) <= maxNetworkPluginLength && networkPluginForm.MatchString(value)) {
		return ""
	}
	return fmt.Sprintf(`NetworkPlugin %q is not an IBM network plugin name; pass at most %d letters and digits starting `+
		`with a letter, for example %q or %q, or "" for IBM's default`, value, maxNetworkPluginLength, NetworkPluginCalico,
		NetworkPluginOVNKubernetes)
}

// operatingSystemProblem returns what is wrong with an operating system name, with the accepted form, or "" when it is
// fine. Only the form is checked: IBM's list of operating systems changes with its releases, and IBM refuses a name it
// does not offer.
//
// Parameters:
//   - field names the request field in the message, for example "OperatingSystem".
//   - value is the name.
//   - optional is true when "" means "send none" and is fine.
func operatingSystemProblem(field, value string, optional bool) string {
	switch {
	case value == "" && optional:
		return ""
	case value == "":
		return field + ` is empty; pass IBM's operating system name, for example "UBUNTU_24_64"`
	case len(value) > maxOperatingSystemLength || !operatingSystemForm.MatchString(value):
		return fmt.Sprintf(`%s %q is not an IBM operating system name; pass at most %d upper-case letters, digits and `+
			`underscores starting with a letter, for example "UBUNTU_24_64" or "RHCOS"`, field, value, maxOperatingSystemLength)
	}
	return ""
}
