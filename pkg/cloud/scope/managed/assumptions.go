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
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/version"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"
)

// This file holds every fact about IBM's API that only a live probe can settle, in one place, so that a reviewer sees
// which IBM behaviour CAPIBM relies on and what changes when IBM behaves differently, together with the Cluster API
// parity values of the drain. Each declaration says where its value comes from, in one of four forms that
// TestAssumptionsCiteTheirSource checks:
//
//   - "Observed on IBM Cloud": confirmed by the live probes of 2026-11-16 against IKS 1.36 and ROKS 4.21 clusters on
//     VPC, and of 2026-11-17 against a private-only IKS 1.36 cluster managed from inside its VPC, or by a later live
//     run that the comment names with its date and setup (for example "2026-11-26 (ca-mon, ROKS 4.21->4.22)", a ROKS
//     4.21 control plane updated to 4.22 in Montreal, or "2026-11-26 (eu-de, IKS 1.36 and ROKS 4.22)", three CA
//     rotations); the comment states what was observed;
//   - "Confirmed by the IKS API team": IBM's IKS/ROKS API team confirmed the behaviour (answers of 2026-11-23, and of
//     2026-11-27 or 2026-11-28 where the comment names that date); the comment states what was confirmed, and a value
//     the live probes also observed cites both;
//   - "Not yet verified against IBM Cloud": still open; the comment names the default and the fallback, and switching
//     to the fallback is a one-line change here plus its test;
//   - "CAPI parity": the value Cluster API v1.14.0 uses for the same step; the comment cites the line.
//
// The sections follow the flows that first use them. Lists are functions that return a fresh copy, so that no caller
// can change a fact for the whole process.

// Drain cadence: Cluster API parity, not live checks.

// DrainRetryInterval is how long a drain waits before it evicts again or looks again at the pods that are still
// terminating. CAPI parity: Cluster API v1.14.0 drains a Machine's Node at the same cadence
// (core/reconcilers/machine/machine_controller.go:73, drainRetryInterval).
const DrainRetryInterval = 20 * time.Second

// EvictionBudgetPerReconcile bounds the time one reconcile spends sending evictions (drain.Helper.EvictionBudget); the
// next reconcile continues where it stopped. CAPI parity: Cluster API v1.14.0 sends evictions for at most 10 seconds
// per drain call (core/reconcilers/machine/drain/drain.go:316, evictionTimeout).
const EvictionBudgetPerReconcile = 10 * time.Second

// DrainBlockedEventInterval is the shortest time between two DrainBlocked Warning events of one drain; the Draining
// condition names the blocking pods all the time. CAPI parity: Cluster API v1.14.0 emits no event while a
// PodDisruptionBudget blocks a drain, it only updates the Machine's conditions every drainRetryInterval
// (core/reconcilers/machine/machine_controller.go:930-948). CAPIBM adds the Warning so that a drain blocked for hours
// shows up in events, and bounds it to one per interval so that it does not flood them.
const DrainBlockedEventInterval = 30 * time.Minute

// Binding: which IBM cluster a control plane stands for (DecideBinding).
//
// Every lookup, by ID or by name, carries the IBMCloudManagedCluster's resource group as X-Auth-Resource-Group, as
// every request that names a cluster does. Confirmed by the IKS API team (2026-11-28): "Send resource group header for
// requests which require the clusterID". IBM's 404 does not tell a cluster that is gone from one IBM does not find in
// that resource group. Observed on IBM Cloud 2026-11-16 and 2026-11-17 (IKS 1.36 in eu-de, clusters that had been
// deleted, every request with the clusters' resource group): getCluster answered 404 G0004 ("The specified cluster
// could not be found. If applicable, make sure that you target the correct account and resource group."),
// getWorkerPools and DELETE /v1/clusters 404 A0006 ("... make sure that you target the correct resource group or
// region."), the code IBM also answered for a live cluster when a request lacked the header (createCA, observed on IBM
// Cloud 2026-11-27). IBM never moves a cluster to another resource group (IBM's documentation, "Creating VPC clusters":
// "after the cluster is created, you can't change its resource group"), and spec.resourceGroup.id is immutable, but the
// group a lookup sends can still differ from the bound cluster's: Cluster.spec.infrastructureRef can be pointed at
// another IBMCloudManagedCluster (CAPI parity: Cluster API v1.14.4's Cluster webhook forbids only removing it,
// core/webhooks/admission/cluster.go:173), and an IBMCloudManagedCluster can be re-created with another value where its
// admission webhook does not stop the deletion.
//
// What a lookup by ID answers whose header names another resource group than the cluster's: observed on IBM Cloud
// 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4), for a well-formed resource group ID the credentials cannot see,
// getCluster of a live cluster, by ID and by name, answered 404 G0004 with the same type and description as for an ID
// IBM does not know (the answer cannot tell "wrong group" from "gone"); getWorkers, getWorkerPools, getKubeconfig and
// getClusters answered 404 A0022 "The specified resource group cannot be found." (kubernetesservice classifies it
// PermissionDenied, never NotFound); a value that is no resource group ID answered 400 A0020 on every call; and without
// the header every read answered exactly as with the cluster's own group, so a wrong header is worse than none for
// reads. Not yet verified against IBM Cloud: a resource group the credentials CAN see that does not hold the cluster
// (the credentials of the probe saw one group); default: 404 G0004 as well, the same lookup scoped to a group without
// the cluster. So an answer with the cluster decides row 1b or 2b by the candidate check of its resource group, and a
// 404 decides row 3 or 4; none of them changes anything in IBM Cloud. In delete mode, though, a 404 that ends at row 4
// removes the finalizer without a DELETE, so when no CAPIBM kubeconfig of that ID still authenticates it would leave a
// live cluster running unmanaged and billed: the observation shows that case is real. The delete flow therefore lists
// the account's clusters first (GET /v2/vpc/getClusters without X-Auth-Resource-Group, a request that names no cluster)
// and keeps the finalizer while IBM lists the cluster alive in any resource group. A pool deletion whose lookup IBM
// answers with 404 sends the same listing before it counts the pool as gone with its cluster, once the workload
// cluster has given no answer for the grace period (machinepool_delete.go keepWhileListedAlive): without it, the IBM
// pool and its billed workers would keep running unmanaged. A deleting control plane that knows no cluster ID but has
// spec.controlPlaneEndpoint set (binding row 8, for example after clusterctl move with a user-provided kubeconfig
// Secret) sends the same listing when IBM answers its lookup by name with 404, and keeps the finalizer while a cluster
// of that name is listed alive (controlplane_delete.go keepWhileNameListedAlive). Observed on IBM Cloud 2026-11-29
// (eu-de, IKS 1.36.5_1537 cx2.2x4): with credentials IAM scopes to one resource group that listing answered HTTP 200
// with every cluster they see, each with its resourceGroup. Not yet verified against IBM Cloud: that it shows the
// clusters of every resource group; IBM's API description of the call says "If you don't include this header, all the
// clusters in the account that you have access to are listed", but no listing could hold two groups yet. Fallback, if
// the listing shows one resource group only: record the bound cluster's resource group from IBM's answer in the
// control plane's status and send that group on the lookup by status.clusterID, so that row 1b decides with the
// candidate check, as it did while that lookup sent no header; a pool deletion's lookup of the same ID would send it
// too. Row 8 knows no cluster ID and no status to record the group in, so it would instead keep the finalizer with
// OwnershipNotProven on its 404 and name the ways out (a person who confirms in IBM Cloud that the cluster is gone
// removes the finalizer by hand), as it does today while the listing shows the cluster alive.

// createdDateLayout is the layout of IBM's createdDate. Observed on IBM Cloud: "2026-11-16T03:05:33+0000", a numeric
// zone without a colon, which time.RFC3339 does not accept.
const createdDateLayout = "2006-01-02T15:04:05-0700"

// CreatedDateLayouts returns the layouts that parse IBM's cluster createdDate, in the order ParseCreatedDate tries
// them: RFC 3339 first, then the layout IBM returned in the probes. Observed on IBM Cloud (see createdDateLayout), and
// Confirmed by the IKS API team (2026-11-23): a response shape observed on an API outside /unsafe does not change, so
// the observed layout stays. RFC 3339 is not kept as a fallback for createdDate: ParseCreatedDate also reads the
// cluster's versionEOS (ControlPlaneVersionInput.supportNote), whose layout has not been observed, because IBM returned
// it empty.
func CreatedDateLayouts() []string {
	return []string{time.RFC3339, createdDateLayout}
}

// ParseCreatedDate parses IBM's createdDate with CreatedDateLayouts. Observed on IBM Cloud (see createdDateLayout).
// The binding rules treat a cluster whose createdDate does not parse as one CAPIBM did not create (a name conflict),
// so the error names the value and the accepted forms.
//
// Parameters:
//   - createdDate: kubernetesservice.Cluster.CreatedDate as IBM returned it.
func ParseCreatedDate(createdDate string) (time.Time, error) {
	for _, layout := range CreatedDateLayouts() {
		if parsed, err := time.Parse(layout, createdDate); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("IBM createdDate %q has an unknown layout; known layouts are RFC 3339 "+
		"(2026-11-16T03:05:33Z) and %q (2026-11-16T03:05:33+0000)", createdDate, createdDateLayout)
}

// CreatedDateSkew is how much earlier than CAPIBM's first create attempt of unknown outcome IBM's createdDate may be
// for the cluster to still count as that attempt's (CAPIBM's own create whose response was lost): IBM's clock and the
// controller's may differ. Confirmed by the IKS API team (2026-11-23): IBM stamps createdDate when it writes the create
// request to its database, so createdDate marks the request, not the end of the provisioning, and stays close to the
// attempt even when IBM lists the cluster late or acts on the request much later. Not yet verified against IBM Cloud:
// the clock skew itself; default 2 minutes; fallback: a wider window once the skew is measured.
const CreatedDateSkew = 2 * time.Minute

// CreatedDateSlack is how much later than CAPIBM's last create attempt of unknown outcome IBM's createdDate may be
// (the same window as CreatedDateSkew): IBM writes the request to its database while it handles the POST, which may
// still run after CAPIBM's request timed out. Confirmed by the IKS API team (2026-11-23): createdDate is stamped when
// IBM writes the create request to its database (see CreatedDateSkew). Not yet verified against IBM Cloud: how long
// a POST may run at IBM after CAPIBM gave up on it; default 10 minutes; fallback: adjust once it is measured.
const CreatedDateSlack = 10 * time.Minute

// CreateGracePeriod is how long after a create attempt of unknown outcome a 404 still means "IBM does not list it yet"
// rather than "it does not exist", for a lookup by ID and by name alike; after it, a lookup by name that still finds
// nothing sends the create again.
// Confirmed by the IKS API team (2026-11-23): IBM documents no maximum read-after-create lag, and during an IBM
// incident a create IBM accepted can stay queued indefinitely, but IBM refuses a second create of the same name even
// while the first one is in flight (E0007). So this period does not have to outlast the lag: a create sent after it
// cannot make a second cluster. While CAPIBM's earlier create holds the name, IBM answers E0007,
// and CAPIBM then keeps that earlier attempt on record and waits for IBM to list its cluster (ControlPlaneScope
// createFailed and afterNameExists) instead of forgetting it. The 5 minutes are CAPIBM's choice: a create IBM never
// received is sent again soon.
const CreateGracePeriod = 5 * time.Minute

// DeleteLookupGracePeriod replaces CreateGracePeriod while a control plane with a create intent is deleted and the
// lookup finds nothing, by name or by the ID of a create IBM accepted: the finalizer stays this long, so that a cluster
// IBM lists late is still found and deleted. Confirmed by the IKS API team (2026-11-23): IBM documents no maximum
// read-after-create lag, and during an IBM incident a create IBM accepted can stay queued indefinitely, so no finite
// wait is sure to see such a cluster. The finalizer is not kept forever for it, because every deletion would then hang
// for as long as an IBM incident lasts; instead, when the wait ends while a create of unknown outcome is on record,
// CAPIBM emits an IBMClusterNotDeleted Warning event that names the cluster name, the resource group and the times of
// those create requests, so that a cluster IBM creates later can be found and deleted by hand. The 30 minutes are
// CAPIBM's choice.
const DeleteLookupGracePeriod = 30 * time.Minute

// AdoptByEndpointMatch lets DecideBinding adopt a same-named cluster whose control plane URL matches
// spec.controlPlaneEndpoint (row 5), still only after the ownership proof. Confirmed by the IKS API team (2026-11-23):
// a control plane URL is never reused by another cluster, so a match names the cluster that recorded it; but a
// cluster's control plane URL can change (for example from a NodePort to port 443 when an OpenShift control plane goes
// from 4.21 to 4.22 in some regions). Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): one getCluster answer
// changed masterURL, both service endpoint URLs and the VPE URL together (the public one only in its port, 30089 to
// 443), so an endpoint recorded before the move matches none of them. A change can only make row 5 miss, never bind
// another cluster: CAPIBM keeps spec.controlPlaneEndpoint on IBM's current URL while it reconciles (followEndpoint),
// and an endpoint recorded before a change (a restore from an older backup) falls to row 7, whose message says that the
// URL may have changed.
const AdoptByEndpointMatch = true

// Create and observe (BuildCreateClusterRequest, IsControlPlaneReady). The pool sent in createCluster is the one with
// spec.creation WithCluster, under its own spec.poolName (IBM was observed to honour a custom workerPool.name), so no
// pool name is assumed here.

// OmittedWorkerOperatingSystem is the operatingSystem CAPIBM sends for an IBMCloudManagedMachinePool whose
// spec.operatingSystem is omitted, in createCluster for the initial pool and in createWorkerPool: "" means the field is
// not sent and IBM picks its default for the cluster version. Observed on IBM Cloud: IBM picked UBUNTU_24_64 for IKS 1.36
// and RHCOS for ROKS 4.21. An omitted spec.operatingSystem never changes an existing pool, so a later change of IBM's
// default replaces no worker. A set spec.operatingSystem is sent as it is; that IBM honours an explicit value at create
// is not yet verified against IBM Cloud: default, the field as IBM's swagger documents it (VPCCreateClusterWorkerPool,
// v2VPCCreateWorkerPoolRequest); fallback, IBM refuses the create with a 400, which CAPIBM reports as any refusal of
// that create: for the initial pool on the control plane's IBMClusterProvisioned (InvalidConfiguration, naming the
// pool's spec.operatingSystem among the settings IBM checks at create; IBM's description in the IBMCreateRefused event),
// for a pool added later on its WorkerPoolReady (IBMAPIError, naming spec.operatingSystem among the fields to check;
// IBM's description in the controller log). Either way the user corrects or removes the field.
const OmittedWorkerOperatingSystem = ""

// openShiftVersionSuffix marks a ROKS version in IBM requests ("4.21_openshift"). Observed on IBM Cloud: createCluster
// accepted "4.21_openshift".
const openShiftVersionSuffix = "_openshift"

// ibmMinorVersion returns the minor-only version string IBM accepts for a distribution: "1.36" for Kubernetes and
// "4.21_openshift" for OpenShift, or "" for an unknown distribution. Observed on IBM Cloud: createCluster accepted
// both forms.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - minor: the minor to name.
func ibmMinorVersion(d controlplanev1.Distribution, minor ibmversion.Minor) string {
	switch d {
	case controlplanev1.DistributionKubernetes:
		return minor.String()
	case controlplanev1.DistributionOpenShift:
		return minor.String() + openShiftVersionSuffix
	default:
		return ""
	}
}

// CreateVersion returns the kubeVersion CAPIBM sends to createCluster: "1.36" for Kubernetes (IKS) and
// "4.21_openshift" for OpenShift (ROKS). Observed on IBM Cloud: IBM accepted both minor-only forms and created the
// newest patch of the minor, 1.36.5_1537 and 4.21.35_1537_openshift. An unknown distribution returns "", which
// kubernetesservice.CreateCluster rejects before sending anything.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - minor: spec.version, parsed with ibmversion.ParseMinor.
func CreateVersion(d controlplanev1.Distribution, minor ibmversion.Minor) string {
	return ibmMinorVersion(d, minor)
}

// Create-only cluster settings: outbound traffic protection at create, cluster security groups, the ROKS network
// plugin. createCluster carries all three in keys that the pinned SDK lacks (kubernetesservice.CreateCluster, a compat
// request).

// DisableOutboundTrafficProtectionAtCreate reports whether CAPIBM's create request asks IBM for a cluster without
// outbound traffic protection (disableOutboundTrafficProtection true): only for spec.outboundTrafficProtection Disabled;
// an omitted value and Enabled send false, IBM's default. Observed on IBM Cloud 2026-11-25 and 2026-11-26 (eu-de: IKS
// 1.36 and ROKS 4.22 of the CA rotation runs, two IKS 1.36 clusters of the worker removal runs, two ROKS 4.22 clusters;
// ca-mon: ROKS 4.21): createCluster accepted disableOutboundTrafficProtection true with 201, and getCluster reported
// outboundTrafficProtection "disabled" from its first answer on; clusters created without the key reported "enabled"
// (IKS 1.35 and 1.36, ROKS 4.21 and 4.22, 2026-11-16 to 2026-11-18). Not yet verified against IBM Cloud: an explicit
// false, which CAPIBM sends for Enabled so that the request says what happens; default: send it (a boolean of IBM's
// published spec, false being IBM's own default); fallback: leave the key out for Enabled.
//
// Parameters:
//   - policy: spec.outboundTrafficProtection of the IBMCloudManagedControlPlane.
func DisableOutboundTrafficProtectionAtCreate(policy controlplanev1.OutboundTrafficProtectionPolicy) bool {
	return policy == controlplanev1.OutboundTrafficProtectionDisabled
}

// ClusterSecurityGroupLimit is the most security groups CAPIBM asks IBM to apply to the workers of a new cluster
// (createCluster's securityGroupIDs, from IBMCloudManagedCluster spec.securityGroups): IBM applies at most five to a
// worker, its own kube-<clusterID> group included (IBM docs vpc-security-group-manage.md, last updated 2026-07-27), and
// CAPIBM creates no pool with security groups of its own. Not yet verified against IBM Cloud: that createCluster accepts
// securityGroupIDs (the key of IBM's published spec, which IBM's Go client bluemix-go and terraform-provider-ibm send
// too) and applies the groups to every worker next to kube-<clusterID>; default: send the resolved IDs as the spec says;
// fallback: IBM's refusal (HTTP 400) is InvalidConfiguration with IBM's code and a note naming the groups, and IBM's
// description goes to the IBMCreateRefused event.
const ClusterSecurityGroupLimit = kubernetesservice.MaxClusterSecurityGroups

// OVNKubernetesMinimumMinor returns the first OpenShift minor for which IBM offers the OVN-Kubernetes network plugin:
// 4.20 (IBM docs openshift cni.md, last updated 2026-11-10: from 4.20 on, "VPC clusters that use RHCOS worker nodes
// have the option of selecting Open Virtual Network (OVN)"; terraform-provider-ibm: "Requires OpenShift >= 4.20").
// Not yet verified against IBM Cloud: that createCluster accepts networkPlugin "OVNKubernetes" and "Calico" (the values
// of IBM's CLI option --cni; the published spec lists the key without values, and bluemix-go passes the value through)
// and refuses OVNKubernetes before 4.20 and with RHEL workers; default: send the CLI's value; fallback: IBM's refusal
// (HTTP 400) is InvalidConfiguration with IBM's code and a note naming the plugin, and IBM's description goes to the
// IBMCreateRefused event.
func OVNKubernetesMinimumMinor() ibmversion.Minor {
	return ibmversion.Minor{Major: 4, Minor: 20}
}

// MinWorkersPerZoneAtCreate returns the smallest number of workers per zone CAPIBM accepts for the initial worker pool
// of createCluster: 1 for either distribution, because IBM's workerCount is per zone (observed on IBM Cloud) and every
// zone of the pool gets at least one worker. Confirmed by the IKS API team (2026-11-23): the OpenShift minimum of 2
// workers counts in total, not per zone (MinWorkersAtCreate), so a ROKS pool with 1 worker in each of 2 or 3 zones is
// enough; IKS needs 1 worker per zone. The distribution is a parameter so that a per-distribution value stays a
// one-line change.
//
// Parameters:
//   - d: the control plane's spec.distribution.
func MinWorkersPerZoneAtCreate(d controlplanev1.Distribution) int64 {
	_ = d // every distribution has the same per-zone minimum today
	return 1
}

// COSServiceID is the Resource Controller resource_id (the global catalog ID) of the Cloud Object Storage service, which
// every Cloud Object Storage instance carries. CAPIBM looks a spec.openShift.imageRegistry.cos.reference.name up among
// the instances of this service only, and refuses a crn or id whose instance carries another one
// (COSInstanceWrongService). Observed on IBM Cloud 2026-11-25 (night-nlr, eu-de, ROKS 4.22; instance created 23:47 UTC)
// and 2026-11-27 (day-race, eu-de; instance created 19:17 UTC): the Resource Controller answered resource_id
// dff97f5c-bc5e-4455-b470-411c3edbe49c for the standard Cloud Object Storage instances of the ROKS lanes, in which IBM
// then created the registry buckets of their clusters. It equals resourcecontroller.CosResourceID, with which the PowerVS
// code of this repository creates its instances (TestCOSInstanceAssumptions keeps the two equal).
const COSServiceID = "dff97f5c-bc5e-4455-b470-411c3edbe49c"

// cosInstanceActiveState is the Resource Controller state of an instance in which IBM can store a registry.
// Observed on IBM Cloud 2026-11-25 and 2026-11-27 (see COSServiceID): the instances of the ROKS lanes reported state
// active as soon as the Resource Controller had created them, and IBM created the registry buckets of the lanes'
// clusters in them. Any other state stops the create (COSInstanceNotActive). It is the SDK's
// ResourceInstanceStateActiveConst (TestCOSInstanceAssumptions).
const cosInstanceActiveState = "active"

// cosInstancePendingReclamationState is the Resource Controller state of a deleted instance that IBM has not reclaimed
// yet, which can be restored until then. Observed on IBM Cloud 2026-11-29 (eu-de, Cloud Object Storage standard plan):
// right after DELETE /v2/resource_instances/<GUID> answered 204, GET by GUID answered HTTP 200 with this state (never
// 404), and IBM's Cloud Object Storage API refused every request to the instance's bucket at once (403).
// checkCOSInstance names the restore (cosInactiveRemedy).
const cosInstancePendingReclamationState = "pending_reclamation"

// cosInstanceRemovedState is the Resource Controller state of an instance IBM has reclaimed, which nothing restores.
// Observed on IBM Cloud 2026-11-29 (eu-de, Cloud Object Storage standard and Lite plans): GET by GUID answered HTTP 200
// with this state, never 404, about 15 seconds after the reclamation of a deleted instance was forced, and for an
// instance whose create the service refused. checkCOSInstance asks for another instance (cosInactiveRemedy).
const cosInstanceRemovedState = "removed"

// COSInstanceTransitionalStates returns the Resource Controller states of an instance that is still being created,
// for which CAPIBM waits, checking every minute, instead of asking a human: provisioning and pre_provisioning (the
// states the Resource Controller API documents before active). Observed on IBM Cloud 2026-11-29 (eu-de, Cloud Object
// Storage standard plan, instance location global): a new instance was listed by name in state pre_provisioning for
// about 6 seconds while its create call was in flight, and was active from the create's answer (HTTP 201) on, in every
// later read; provisioning was never seen (the instances of the ROKS lanes were active at once too). So a reader that
// finds an instance someone else is creating can see pre_provisioning, and waiting at the provisioning poll is right.
// Not yet verified against IBM Cloud: that an instance ever stays in provisioning (IBM's documentation names it);
// default: wait for it as for pre_provisioning; fallback: treat it like every other inactive state (Terminal, checked
// again every 15 minutes), by not returning it here.
func COSInstanceTransitionalStates() []string {
	return []string{"provisioning", "pre_provisioning"}
}

// registryCOSRole is the IAM role on the Cloud Object Storage instance of spec.openShift.imageRegistry.cos that IBM
// documents for the internal registry of a ROKS cluster, as CAPIBM's messages name it (cosInstanceRole) and the IAM page
// of the book asks for it: the Administrator platform role. IBM's documentation names no other role for the registry:
//   - IBM's IAM roles page (https://cloud.ibm.com/docs/openshift?topic=openshift-iam-platform-access-roles#cluster-create-permissions,
//     last updated 2026-07-07) requires it on "an individual instance or all instances" to create a cluster;
//   - IBM's troubleshooting page for the bucket (https://cloud.ibm.com/docs/openshift?topic=openshift-ts_cos_bucket_cluster_create,
//     last updated 2026-08-25) names a creator without it, and an API key of the region and resource group without
//     permissions to the instance, as reasons why IBM could not create the bucket and its IAM service key.
//
// Not yet verified against IBM Cloud: that the same role is all IBM needs to delete the bucket and its service key
// (spec.deletion.registryBucket Delete, deleteOpenShiftRegistryCOSBucket=true). IBM documents no role for that
// deletion: neither its CLI reference of cluster rm and --delete-openshift-registry-cos-bucket
// (https://cloud.ibm.com/docs/openshift?topic=openshift-kubernetes-service-cli#cluster-rm-cli) nor its Removing clusters
// page (https://cloud.ibm.com/docs/openshift?topic=openshift-remove) names one, and Cloud Object Storage's IAM page
// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-iam#iam-roles) lists removing a bucket
// under the Writer service access role without saying which credentials IBM's own deletion uses. The deletions observed
// on IBM Cloud 2026-11-26 (eu-de and ca-mon, ROKS 4.22) ran with a test key scoped to one resource group, whose Cloud
// Object Storage roles were not recorded, so they do not narrow it. Default: the Administrator platform role, the only
// role IBM documents for the registry bucket and its service key. Fallback: the role that IBM's refusal, or a bucket
// the ROKS e2e lane still lists after its deletion, shows to be missing, named here (one line) and on the IAM page of
// the book.
const registryCOSRole = "the Administrator platform role"

// MinWorkersAtCreate returns the smallest total number of workers CAPIBM accepts for the initial worker pool of
// createCluster, across all its zones: 1 for Kubernetes and 2 for OpenShift. An unknown distribution gets the stricter
// 2. Confirmed by the IKS API team (2026-11-23): "2 total", which is an OpenShift requirement (OpenShift needs at least
// 2 workers), not a ROKS-specific one. Observed on IBM Cloud 2026-11-16 (raw API probe, IKS and ROKS in eu-de): resizeWorkerPool and
// removeWorkerPool below 2 workers on ROKS and below 1 on IKS were refused with E1437, the same totals; a createCluster
// below the minimum was not tried.
//
// Parameters:
//   - d: the control plane's spec.distribution.
func MinWorkersAtCreate(d controlplanev1.Distribution) int64 {
	if d == controlplanev1.DistributionKubernetes {
		return 1
	}
	return 2
}

// IsControlPlaneReady reports whether the IBM control plane can be used: masterURL set, and either masterState
// "deployed" with masterStatus starting with "Ready", or a control plane IBM refreshes for a step of a CA rotation
// (IsControlPlaneRefreshingForCA).
// masterHealth is not part of it. Observed on IBM Cloud: the control plane was usable from state deployed, 16-25
// minutes after the create; masterHealth stayed "" for 3-4 minutes after "Ready" on both flavors before it became
// normal. nil is not ready.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsControlPlaneReady(c *kubernetesservice.Cluster) bool {
	if c == nil || c.ControlPlaneURL == "" {
		return false
	}
	return (c.ControlPlaneState == controlPlaneStateDeployed && strings.HasPrefix(strings.TrimSpace(c.ControlPlaneStatus), "Ready")) ||
		IsControlPlaneRefreshingForCA(c)
}

// UnhealthyControlPlaneHealth returns the masterHealth values that the True Available condition names in its message.
// They neither make the control plane unavailable nor block control plane updates. Confirmed by the IKS API team
// (2026-11-23): a masterHealth other than normal never means that the control plane is unusable; the control plane may
// be usable for its users and for Cluster API while IBM's health monitoring cannot reach it. So CAPIBM's own probe of
// the API server decides Available, and masterHealth is only reported (here and in status.controlPlaneHealth). IBM
// documents masterHealth as error, normal, unavailable or unsupported; "" right after the control plane became Ready
// (observed on IBM Cloud) and unsupported (end of support, which VersionUpToDate reports) are not named.
func UnhealthyControlPlaneHealth() []string {
	return []string{"error", "unavailable"}
}

// IsControlPlaneUnhealthy reports whether a cluster's masterHealth is in UnhealthyControlPlaneHealth, for the message
// of the True Available condition only; nil is not unhealthy: the caller has no cluster to judge.
// Confirmed by the IKS API team (see UnhealthyControlPlaneHealth).
func IsControlPlaneUnhealthy(c *kubernetesservice.Cluster) bool {
	return c != nil && slices.Contains(UnhealthyControlPlaneHealth(), c.ControlPlaneHealth)
}

// ClearIntentErrorCodes returns the IBM error codes that prove a createCluster attempt created nothing, whatever the
// HTTP status: A0656 (IBM could not create the infrastructure API key). Such an answer clears the attempt from
// status.createIntent. Observed on IBM Cloud: IBM checks A0656 before it validates the request, and a refused create
// left nothing behind; Confirmed by the IKS API team (2026-11-23): during normal operations a create IBM refuses
// leaves nothing behind.
//
// E0007 (a cluster with the name exists) is deliberately not in it. Confirmed by the IKS API team (2026-11-23): IBM
// refuses a second create of a name while the first create of that name is still in flight, so CAPIBM's own earlier
// create, whose answer was lost or which IBM has not listed yet, also makes IBM answer E0007. The E0007 attempt itself
// created nothing, but it must not make CAPIBM forget the earlier attempts that may hold the name: createFailed keeps
// it with them as an attempt of unknown outcome when the intent records any (cpNameExistsIntent), and the binding then
// resolves the name like a lost create (look up by name, match createdDate against the attempt window, bind it or
// report a name conflict).
func ClearIntentErrorCodes() []string {
	return []string{"A0656"}
}

// ClearIntentStatusCodes returns the HTTP statuses of a createCluster answer that prove nothing was created, so the
// attempt leaves status.createIntent. Confirmed by the IKS API team (2026-11-23): during normal operations a create IBM
// refuses leaves nothing behind; observed on IBM Cloud for a 400 with P4102 (unknown subnet) and one with E7278 (ROKS
// without a COS instance). A 409 E0007 is decided by its code first (ClearIntentErrorCodes), whatever its status.
func ClearIntentStatusCodes() []int {
	return []int{400, 401, 403, 422}
}

// Delete: the deletion of the IBM cluster.

// DeleteReissueAfter is how long after status.deletionRequestTime CAPIBM sends DELETE again while IBM still reports
// the cluster in a state other than deleting. Confirmed by the IKS API team (2026-11-23): a repeated DELETE does no
// harm, because the endpoint is quasi idempotent: it sets the cluster's desired state to deleted and IBM reconciles
// the rest asynchronously. Observed on IBM Cloud: a DELETE got 204, then state deleting, then 404 after about 5
// minutes on both flavors. The 10 minutes are CAPIBM's choice: long enough that a DELETE IBM took shows deleting
// first, short enough that a lost one is sent again soon.
const DeleteReissueAfter = 10 * time.Minute

// RegistryBucketNamePattern returns the name pattern of the registry bucket of a ROKS cluster, roks-<clusterID>-*, as
// the LeftoverResources event names it, so that a user can find the bucket in the Cloud Object Storage instance.
// Observed on IBM Cloud 2026-11-26 (night-nlr, eu-de, ROKS 4.22): IBM created the buckets roks-dc3n7nkf024gfd3v55f0-c451
// and roks-dc3n7o0f0nil4atfug70-c46c for the clusters dc3n7nkf024gfd3v55f0 and dc3n7o0f0nil4atfug70, before
// createCluster answered, in the instance named at create. IBM documents the form only for a registry bucket created
// by hand (https://cloud.ibm.com/docs/openshift?topic=openshift-registry#cos-registry-steps).
//
// Parameters:
//   - clusterID is the ID of the ROKS cluster.
func RegistryBucketNamePattern(clusterID string) string {
	return "roks-" + clusterID + "-*"
}

// RegistryBucketOnDelete maps spec.deletion.registryBucket to the registry bucket choice of IBM's DELETE: for an
// OpenShift cluster an explicit Delete asks IBM to delete the bucket (deleteOpenShiftRegistryCOSBucket=true), and an
// omitted value, Retain and a value the schema would refuse send no such parameter, which is IBM's default: IBM then
// keeps the bucket and its service key, so that deleted images, which cannot be recovered, are never deleted on a
// guess. A Kubernetes (IKS) cluster has no registry bucket, so its DELETE carries no such parameter either. Without the
// parameter the request is the SDK's own RemoveCluster request (kubernetesservice.Service.DeleteCluster).
//
// What each choice does:
//   - Confirmed by the IKS API team (2026-11-28): the API's default for deleteOpenShiftRegistryCOSBucket is the IBM
//     Cloud CLI's ("Check what the cli does for registryCOSBucket, it's the same default in the API"), and the CLI's
//     default keeps the bucket and its service key. IBM's CLI reference
//     (https://cloud.ibm.com/docs/openshift?topic=openshift-kubernetes-service-cli#cluster-rm-cli, last updated
//     2026-11-11; the option since CLI 1.0.706 of 2025-06-10) says so for `ibmcloud oc cluster rm -f`, which runs
//     "without user prompts": "The COS bucket and it's associated service key is not deleted unless the
//     delete-openshift-registry-cos-bucket option is also provided"; without -f the CLI asks whether to delete them.
//     IBM's CLI plugin (container-service plugin 1.0.905, cmdcluster.clusterRm and
//     resources.(*ArmadaEndpoint).RemoveCluster) always sends the parameter: true with
//     --delete-openshift-registry-cos-bucket, false with -f alone, and the answer to its prompt otherwise. So the
//     CLI's default request carries an explicit false, and by the confirmation an absent parameter asks for the same
//     default: Retain and an omitted spec.deletion.registryBucket ask for exactly IBM's default.
//   - Observed on IBM Cloud 2026-11-26 (eu-de, ROKS 4.22): the night-nca teardown sent DELETE
//     /v1/clusters/<id>?deleteResources=true&deleteOpenShiftRegistryCOSBucket=true, and the cluster's Cloud Object
//     Storage instance held no bucket after the cluster's 404 (first check 15 minutes after it). The night-nep teardown
//     in ca-mon (ROKS 4.22) did the same: no bucket at the first check, 8 minutes after the 404.
//   - Observed on IBM Cloud 2026-11-26 (night-nlr, eu-de, ROKS 4.22): without the parameter the registry bucket stays,
//     with deleteResources=false and with deleteResources=true alike (both buckets were still listed 95 and 69 minutes
//     after their clusters' 404, when the run deleted them), as the default above says.
//   - Retain sends no parameter, the form observed above and the SDK's own request, rather than the CLI's explicit
//     false (kubernetesservice.RetainRegistryBucket), which asks for the same default. Sending the CLI's form instead
//     is one line here, plus the Retain cases of the tests that pin this mapping.
//   - Observed on IBM Cloud 2026-11-29 (eu-de, ROKS 4.21 bx2.4x16): after DELETE
//     /v1/clusters/<id>?deleteResources=true&deleteOpenShiftRegistryCOSBucket=true the cluster answered 404 292
//     seconds later, and its Cloud Object Storage instance listed no bucket 12 seconds after that first 404, at the
//     first check.
//   - Not yet verified against IBM Cloud: when IBM deletes the bucket, before it answers 404 for the cluster or after.
//     Default: by the time IBM answers 404 or shortly after, as the three teardowns found it gone at their first check.
//     Fallback: the ROKS e2e lane waits for it, bounded, within its existing window after the 404 and fails naming
//     the bucket if it remains, so a slower IBM shows there; the LeftoverResources event therefore names only what
//     CAPIBM asked for, never that the bucket is gone.
//
// Parameters:
//   - d is spec.distribution.
//   - policy is spec.deletion.registryBucket, or the registryBucket of status.deletionRequest.
func RegistryBucketOnDelete(d controlplanev1.Distribution, policy controlplanev1.RegistryBucketPolicy) kubernetesservice.RegistryBucket {
	if d != controlplanev1.DistributionOpenShift {
		return kubernetesservice.NoRegistryBucket
	}
	if policy == controlplanev1.RegistryBucketDelete {
		return kubernetesservice.DeleteRegistryBucket
	}
	// Retain, omitted or a value the schema refuses: no parameter, IBM's default, which keeps the bucket.
	return kubernetesservice.NoRegistryBucket
}

// Kubeconfig, endpoint and versions.

// AdminKubeconfigFormat is the format CAPIBM requests IBM's admin kubeconfig in (kubernetesservice's
// GetAdminKubeconfig, getKubeconfig?admin=true&format=json). Observed on IBM Cloud: on both flavors the JSON's user
// holds client-certificate-data and client-key-data and no token, exec or auth-provider; on IKS it also carries the
// cluster CA. kubernetesservice sends this value; the constant records the decision with the other live facts.
const AdminKubeconfigFormat = "json"

// CATrustFor returns how the API server certificate of a distribution's control plane is first verified at the URL that
// the management endpoint selects (ManagementServerURL). IBM's front end picks the certificate by the host name the
// client asks for (SNI), so the trust depends on the host as well as on the distribution: for OpenShift's Private and
// VirtualPrivateEndpoint it is read from the selected URL's host (sharedPrivateFrontEndHost), not from the endpoint's
// name, because IBM names the same per-cluster host for both in some regions (in ca-mon the VPE URL equals the private
// service endpoint URL), and one host serves one certificate. The callers try the other mode after a TLS failure and
// record the winner, so a default that turns out wrong costs one failed handshake, never a connection without
// verification; that, and a URL that can change (confirmed by the IKS API team, 2026-11-23), is why the fallback stays.
//
// Default (masterURL). Observed on IBM Cloud: IKS serves a certificate of the cluster CA, so the system roots fail and
// ClusterCA is used, on the public control plane and on the private service endpoint of a private-only cluster alike;
// ROKS's "-e" public control plane serves a publicly trusted certificate that getCACert's CA does not validate, so
// SystemRoots is used. Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): the per-cluster
// <cluster>.api.<region-domain> control plane serves a publicly trusted certificate too, the same one on its NodePort
// before and on port 443 after IBM moved the control plane, and IBM's admin kubeconfig carries no CA data before or
// after, so a move needs no other trust. Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de, private-only): masterURL
// is the private "-e" host (c<NNN>-e.private.<region>.containers.cloud.ibm.com), which serves a publicly trusted
// certificate for *.private.<region>.containers.cloud.ibm.com; from inside the cluster's VPC it verified with the
// system roots and not with getCACert's CA, so SystemRoots holds for a private-only ROKS control plane too. Default
// keeps these values whatever the host.
//
// Private (privateServiceEndpointURL) and VirtualPrivateEndpoint (virtualPrivateEndpointURL) on Kubernetes: ClusterCA.
// Observed on IBM Cloud 2026-11-17 (private-only IKS 1.36, managed by CAPIBM from inside its VPC): masterURL is the
// private service endpoint URL and serves a certificate of the cluster CA. Not yet verified against IBM Cloud: the
// private service endpoint of an IKS cluster that also has a public one, the VPE of an IKS control plane, and CAPIBM's
// kubeconfig flow through either; default ClusterCA, whose certificate IKS served on every endpoint observed, fallback
// SystemRoots.
//
// Private and VirtualPrivateEndpoint on OpenShift: ClusterCA on IBM's shared private front end host c<NNN>.private.
// <region-domain>, SystemRoots on every other host. Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de, private-only,
// TLS checks from a pod in the cluster's VPC): the private service endpoint URL c<NNN>.private... (not masterURL's "-e"
// host, same addresses) served the cluster's own certificate (CN=kubernetes, issued by the CA getCACert returns), which
// only getCACert's CA verified and the system roots did not; the VPE URL <cluster>.vpe.private.<region-domain> served the
// publicly trusted *.private.<region> certificate, whose names also cover *.vpe.private.<region>,
// *.api.private.<region> and *.oauth.private.<region>, and verified with the system roots and not with getCACert's
// CA. Not yet verified against IBM Cloud: the certificate of the per-cluster private hosts of the regions where IBM moved
// OpenShift control planes to port 443 (in ca-mon both URLs were <cluster>.private.<region-domain> on the NodePort
// before and <cluster>.api.private.<region-domain>:443 after the move, observed on IBM Cloud 2026-11-26), the private
// service endpoint of an OpenShift cluster that also has a public one, and CAPIBM's kubeconfig flow through either;
// default SystemRoots for a per-cluster host, the trust of the publicly trusted certificate whose names cover those
// hosts, and ClusterCA for a c<NNN>.private host, fallback the other mode. A ClusterCA first try needs getCACert, so a
// host that is not observed to need the cluster CA is not given it first.
//
// An unknown distribution or management endpoint gets ClusterCA, the narrower trust.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - m: the control plane's spec.endpoints.management; "" means Default.
//   - server: ManagementServerURL's answer for d and m, the URL the trust is for.
func CATrustFor(d controlplanev1.Distribution, m controlplanev1.ManagementEndpoint, server string) managedkubeconfig.CATrust {
	if d != controlplanev1.DistributionOpenShift {
		// Kubernetes on every endpoint, and an unknown distribution.
		return managedkubeconfig.ClusterCA
	}
	switch effectiveManagementEndpoint(m) {
	case controlplanev1.ManagementEndpointDefault:
		return managedkubeconfig.SystemRoots
	case controlplanev1.ManagementEndpointPrivate, controlplanev1.ManagementEndpointVirtualPrivateEndpoint:
		if sharedPrivateFrontEndHost(server) {
			return managedkubeconfig.ClusterCA
		}
		return managedkubeconfig.SystemRoots
	default:
		return managedkubeconfig.ClusterCA
	}
}

// sharedPrivateFrontEndHost reports whether server's host is one of IBM's shared private front end hosts,
// c<NNN>.private.<region-domain> (the first label "c" and digits, the second "private"; case is ignored), which serve
// each cluster's own certificate by SNI on the cluster's port. Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de,
// private-only, from a pod in the cluster's VPC): c100.private.eu-de.containers.cloud.ibm.com:32352 served the cluster's
// certificate issued by getCACert's CA, while c100-e.private (masterURL) and the per-cluster .vpe. host, on the same
// addresses or in the same VPC, served the publicly trusted *.private.eu-de certificate. Every privateServiceEndpointURL
// of the eu-de captures has this form (c106, c111, c113, c114), the ca-mon captures name per-cluster hosts instead
// (<cluster>.private. and <cluster>.api.private.), and no VPE URL captured has it. A server that is not a URL with a
// host returns true, so CATrustFor gives it the narrower trust (ManagementServerURL never returns one).
//
// Parameters:
//   - server: an https URL as ManagementServerURL returns it.
func sharedPrivateFrontEndHost(server string) bool {
	u, err := url.Parse(server)
	if err != nil || u.Hostname() == "" {
		return true
	}
	labels := strings.Split(strings.ToLower(u.Hostname()), ".")
	if len(labels) < 3 || labels[1] != "private" || len(labels[0]) < 2 || labels[0][0] != 'c' {
		return false
	}
	_, err = strconv.ParseUint(labels[0][1:], 10, 32)
	return err == nil
}

// KubeconfigPolicy returns the refresh timings of the admin kubeconfig (managedkubeconfig.Decide).
// Observed on IBM Cloud (2026-11-16, IKS 1.36 and ROKS 4.21): IBM's admin certificate is valid two years from its
// first fetch, and IBM serves the same certificate (the same serial) on later fetches. Confirmed by the IKS API team
// (2026-11-23): IBM issues a new admin certificate only once 15% of the certificate's lifetime is left, about 110
// days of a two-year certificate. So:
//   - the credential is fetched again from that point on (RefreshFraction 0.85, about 110 days before the notAfter of a
//     two-year certificate); an earlier fetch only gets the stored certificate back, and there is no fixed-age
//     refresh;
//   - a refresh that still got the stored certificate back is retried a day later (SameCertificateRetry): the first
//     attempt can come a moment before IBM's clock reaches the point, and a daily retry costs one fetch a day against
//     a runway of months;
//   - the expiry warning comes once 10% of the lifetime is left (ExpiryWarningFraction 0.9, about 73 days of a two-year
//     certificate): about 36 daily attempts have then got the stored certificate back, which a clock difference or a
//     single IBM incident does not explain, and two months remain to get IBM support or to rotate the CA, which
//     re-issues the certificate. Fractions instead of fixed days keep this order for a certificate with a shorter
//     lifetime, which IBM's documentation says a CA rotation can issue
//     (https://cloud.ibm.com/docs/containers?topic=containers-cert-rotate). Observed on IBM Cloud 2026-11-26 (IKS
//     1.36 and ROKS 4.22 in eu-de): every admin certificate IBM issued for the two clusters (eight in all: the first of
//     each cluster and six during three CA rotations) was valid exactly two years from its issue, and during a
//     rotation IBM issued one only when the new CA was published (about 20 minutes into create_in_progress) and at the
//     rotate request; every other fetch returned the stored one.
//
// The other values bound requeues and backoffs: a CA re-check every 12 hours, a 1 minute poll while IBM works on a
// step of a CA rotation (IsCARotationInProgress; observed on IBM Cloud 2026-11-26: each such step took 33 to 50
// minutes, so 35 to 50 polls a step, and IBM reported the next status about 3 minutes after the completed date it
// shows), a 401 backoff from 1 to 10 minutes, and requeues between 1 minute and 12 hours.
func KubeconfigPolicy() managedkubeconfig.Policy {
	return managedkubeconfig.Policy{
		RefreshFraction:       0.85,
		SameCertificateRetry:  24 * time.Hour,
		ExpiryWarningFraction: 0.9,
		CARecheckInterval:     12 * time.Hour,
		RotationPollInterval:  time.Minute,
		AuthFailureBackoffMin: time.Minute,
		AuthFailureBackoffMax: 10 * time.Minute,
		MinRequeue:            time.Minute,
		MaxRequeue:            12 * time.Hour,
	}
}

// MovedControlPlaneSettleTime is how long after CAPIBM first saw IBM move a control plane (IBM's control plane URL
// differs from the server of the stored kubeconfig) a kubeconfig for the new address that fails the probe counts as IBM
// still making that address reachable, not as a network change the management cluster needs
// (MovedControlPlaneSettling). Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): the new public URL did not
// answer for about 3 minutes after getCluster first reported it, until IBM pointed the host's DNS (TTL 60 seconds) at
// the front end that serves port 443, and the new private URL did not answer for about 7 minutes, until IBM added port
// 443 to the cluster's VPE gateway security group.
// 15 minutes is twice the slower one; after it, KubeconfigReady asks for the network change.
const MovedControlPlaneSettleTime = 15 * time.Minute

// MovedControlPlaneRetryInterval is how soon CAPIBM tries a kubeconfig for a moved control plane again after it failed
// the probe within MovedControlPlaneSettleTime. Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): the old
// public URL stopped answering by name about 3 minutes after the move, at the same DNS change that made the new one
// answer (the new front end does not serve the NodePort), so there is no time in which both work and the stored Secret
// breaks when its replacement first becomes possible; 30 seconds keeps the gap short. Cluster API's ClusterCache, which
// reads the Secret only when it connects, then reconnects through the new one once its health checks of the old
// connection fail.
const MovedControlPlaneRetryInterval = 30 * time.Second

// defaultControlPlanePort is the port of a control plane URL that names none. Observed on IBM Cloud: masterURL is https
// with an explicit port, on a new ROKS 4.22 cluster in eu-de too (2026-11-17), and also after IBM moved a control plane
// to port 443.
// Confirmed by the IKS API team (2026-11-23): in some regions the control plane URL changes from a NodePort to 443 when
// an OpenShift control plane goes from 4.21 to 4.22 (IBM's 4.22 page,
// https://cloud.ibm.com/docs/openshift?topic=openshift-cs_versions_422, names Montreal, Chennai and Mumbai). Observed on
// IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): masterURL went from
// https://<cluster>.api.ca-mon.containers.cloud.ibm.com:30089 to the same host with an explicit :443. A masterURL
// without a port has still not been seen; IBM's notice
// (https://cloud.ibm.com/docs/openshift?topic=openshift-notice-cp-port-443) shows the port-443 hostnames without one,
// and 443 is what https implies, so both spellings are the same address (ManagementServerURL always writes the port, and
// a switch between the two spellings is no change).
const defaultControlPlanePort = "443"

// ManagementServerURL returns the API server URL CAPIBM uses for a cluster: the URL of the IBM control plane endpoint
// that spec.endpoints.management selects, normalised to https://<host>:<port> with the port always present. Default
// (and an omitted value) selects IBM's masterURL, which is also the server of IBM's default admin kubeconfig; Private
// selects serviceEndpoints.privateServiceEndpointURL; VirtualPrivateEndpoint selects virtualPrivateEndpointURL. The
// port is 443 when IBM gives none, because Go's url.Port returns "" then and Cluster API copies only an endpoint with a
// non-zero port. CAPIBM never falls back from the selected URL to another one: the user chose the network path, and
// another URL may not be reachable from the management cluster or may be reachable only over a network the user did
// not choose.
// Observed on IBM Cloud: masterURL equals the kubeconfig server on both flavors, with ports such as 30101 and 30102,
// and on a private-only IKS cluster masterURL is the private service endpoint URL with its port. Confirmed by the IKS
// API team (2026-11-23): masterURL is never reused by another cluster but can change during the cluster's life (for
// example from a NodePort to 443 when an OpenShift control plane goes from 4.21 to 4.22 in some regions). Observed on
// IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): masterURL, both service endpoint URLs and the server of getKubeconfig
// changed in the getCluster answer that ended the control plane update (masterKubeVersion lost "(pending)", masterState
// went back to deployed and masterStatus to Ready), with nothing in getCluster announcing it earlier; the public URL
// kept its host and moved from NodePort 30089 to 443, the private one moved host and port
// (<cluster>.private.<region-domain>:30089 to <cluster>.api.private.<region-domain>:443), and the admin certificate
// stayed the same. So the caller reads it on every reconcile and keeps spec.controlPlaneEndpoint and the kubeconfig
// Secret on it.
// Observed on IBM Cloud 2026-11-26 (ROKS 4.22, eu-de, private-only): masterURL is set once the control plane is
// deployed and equals the admin kubeconfig's server, but it is not the private service endpoint URL: it is a third
// host, the private "-e" front end with the same port (https://c100-e.private.eu-de.containers.cloud.ibm.com:32352 next
// to the private service endpoint https://c100.private.eu-de.containers.cloud.ibm.com:32352), and it serves the
// certificate that CATrustFor expects for OpenShift, while the private service endpoint serves one that the system
// roots do not verify. So Default uses masterURL on both distributions, public or private-only, and never falls back to
// getCluster's privateServiceEndpointURL field, which on private-only ROKS names a host that serves the cluster's own
// certificate; Private selects that field on purpose, and CATrustFor gives it the trust that verifies that certificate.
// Observed on IBM Cloud in every captured getCluster answer (IKS and ROKS, eu-de and ca-mon, public and private-only):
// privateServiceEndpointURL and virtualPrivateEndpointURL are "" while the control plane deploys and set once it is
// deployed, like masterURL; the VPE URL names a per-cluster host (<cluster>.vpe.private.<region-domain>) in eu-de and
// equals the private service endpoint URL in ca-mon. A selected URL that IBM has not reported yet is a
// *ManagementURLNotReportedError, on which the caller waits; it never takes another URL instead.
// Confirmed by the IKS API team (2026-11-23): a URL of a cluster can change during its life, and observed on IBM Cloud
// 2026-11-26 (ca-mon) the private service endpoint URL changed host and port with masterURL, so the caller follows the
// selected URL on every reconcile whichever endpoint it is.
//
// Parameters:
//   - d: the control plane's spec.distribution; every endpoint has a URL on both distributions, so it only rejects an
//     unknown one.
//   - m: the control plane's spec.endpoints.management; "" means Default.
//   - c: the cluster as GetCluster returned it.
//
// It returns a *ManagementURLNotReportedError when IBM reports the selected URL as "" (the caller waits), and another
// error naming the URL and what is wrong when the distribution or the management endpoint is unknown, c is nil, or
// the URL does not parse, is not https, carries user information, a path, a query or a fragment, or has a port outside
// 1-65535; the caller treats such an error as terminal for the endpoint and writes nothing.
func ManagementServerURL(d controlplanev1.Distribution, m controlplanev1.ManagementEndpoint, c *kubernetesservice.Cluster) (string, error) {
	switch {
	case d != controlplanev1.DistributionKubernetes && d != controlplanev1.DistributionOpenShift:
		return "", fmt.Errorf("unknown distribution %q; want %q or %q", d, controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift)
	case c == nil:
		return "", errors.New("no IBM cluster to take the control plane URL from")
	}
	var field, raw string
	switch effectiveManagementEndpoint(m) {
	case controlplanev1.ManagementEndpointDefault:
		field, raw = "masterURL", c.ControlPlaneURL
	case controlplanev1.ManagementEndpointPrivate:
		field, raw = "privateServiceEndpointURL", c.PrivateServiceEndpointURL
	case controlplanev1.ManagementEndpointVirtualPrivateEndpoint:
		field, raw = "virtualPrivateEndpointURL", c.VirtualPrivateEndpointURL
	default:
		return "", fmt.Errorf("unknown spec.endpoints.management %q; want %q, %q or %q", m, controlplanev1.ManagementEndpointDefault,
			controlplanev1.ManagementEndpointPrivate, controlplanev1.ManagementEndpointVirtualPrivateEndpoint)
	}
	if raw == "" {
		return "", &ManagementURLNotReportedError{ClusterID: c.ID, Field: field}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("IBM %s %q of cluster %s is not a URL: %w", field, raw, c.ID, err)
	}
	if problem := controlPlaneURLProblem(u); problem != "" {
		return "", fmt.Errorf("IBM %s %q of cluster %s %s", field, raw, c.ID, problem)
	}
	port := u.Port()
	if port == "" {
		port = defaultControlPlanePort
	}
	return "https://" + net.JoinHostPort(u.Hostname(), port), nil
}

// controlPlaneURLProblem returns why a parsed control plane URL cannot be the API server URL, or "" when it can.
// Observed on IBM Cloud: IBM's masterURL is a plain https://<host>:<port>.
//
// Parameters:
//   - u: the parsed masterURL.
func controlPlaneURLProblem(u *url.URL) string {
	switch {
	case u.Scheme != "https":
		return fmt.Sprintf("uses scheme %q; CAPIBM connects to IBM control planes only over https", u.Scheme)
	case u.User != nil:
		return "carries user information; a control plane URL names only a host and a port"
	case u.Hostname() == "":
		return "names no host"
	case u.Opaque != "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "":
		return "carries a path, a query or a fragment; a control plane URL names only a host and a port"
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
			return fmt.Sprintf("has port %q; want a port between 1 and 65535", port)
		}
	}
	return ""
}

// AdminKubeconfigEndpoint returns the endpointType CAPIBM asks IBM's admin kubeconfig for, so that IBM's kubeconfig
// names the endpoint that spec.endpoints.management selects: none for Default (IBM's default, whose server is masterURL,
// observed on IBM Cloud on both flavors), private for Private and vpe for VirtualPrivateEndpoint, the values IBM's
// swagger (2026-11-17) documents for getKubeconfig's endpointType. Not yet verified against IBM Cloud: that IBM's
// kubeconfig for private and vpe names privateServiceEndpointURL and virtualPrivateEndpointURL as its server, and that
// its credential is the same admin client certificate as the default one. Default: send endpointType as documented.
// Fallback: none needed in the code, because CAPIBM builds the kubeconfig for ManagementServerURL's URL from the
// admin kubeconfig's credential and CA only and verifies it with the probe; a server that names another address is
// reported (EventReasonAdminKubeconfigServerDiffers), and if IBM refused endpointType, the one-line change is to
// return KubeconfigEndpointDefault here.
//
// Parameters:
//   - m: the control plane's spec.endpoints.management; "" means Default, and an unknown value gets the default, which
//     ManagementServerURL has already refused before any kubeconfig is fetched.
func AdminKubeconfigEndpoint(m controlplanev1.ManagementEndpoint) kubernetesservice.KubeconfigEndpoint {
	switch effectiveManagementEndpoint(m) {
	case controlplanev1.ManagementEndpointPrivate:
		return kubernetesservice.KubeconfigEndpointPrivate
	case controlplanev1.ManagementEndpointVirtualPrivateEndpoint:
		return kubernetesservice.KubeconfigEndpointVPE
	default:
		return kubernetesservice.KubeconfigEndpointDefault
	}
}

// CA rotation: IBM's caCertRotationStatus, which holds control plane updates and moves the kubeconfig refresh, and the
// two requests with which CAPIBM drives a rotation.
//
// A CA rotation is two IBM requests, createCA and, after every worker of the cluster was replaced, rotateCACert (the
// CLI's `ibmcloud ks cluster ca create` and `ibmcloud ks cluster ca rotate`, `ibmcloud oc` on ROKS;
// https://cloud.ibm.com/docs/containers?topic=containers-cert-rotate and
// https://cloud.ibm.com/docs/openshift?topic=openshift-cert-rotate). CAPIBM sends both while the control plane's
// spec.certificateAuthority.rotateAfter asks for a rotation (DecideCARotation), and replaces the workers in between
// (the pool rollout's CA cutoff); without the field it only reads getCluster's caCertRotationStatus {status,
// actionTriggerDate, actionCompletedDate}. IBM's documentation describes the steps with the CLI's sentences ("CA
// certificate rotation complete." and so on); the API's status is one of the four exact values below. Observed on IBM
// Cloud 2026-11-26 (IKS 1.36 twice and ROKS 4.22 once, in eu-de; the getCluster captures of every step are
// kubernetesservice's testdata/{iks,roks}-getCluster-ca-*.json): exactly these four values in this order, never a
// sentence; before the first createCA the object holds three empty strings; the dates are in IBM's createdDate layout
// ("2026-11-26T00:18:14+0000", caRotationDateLayout); createCA answered 201 and rotateCACert 204, both with an empty
// body, and both showed the next status two seconds later; a createCA or rotateCACert for a cluster ID IBM does not know
// answered 404 G0004; rotateCACert answered 400 Effc1 until every worker of the cluster had been replaced after the
// create (refused with none and with one of two replaced). Neither masterURL nor the cluster state changed during any
// step.
//
// Both requests carry the X-Auth-Resource-Group header of the cluster's resource group (spec.resourceGroup.id of the
// IBMCloudManagedCluster), and kubernetesservice refuses to send either without it. Observed on IBM Cloud 2026-11-27
// (IKS 1.36 in eu-de, a cluster of a resource group other than the account's default): without the header IBM answers
// 404 A0006 ("The specified cluster could not be found. If applicable, make sure that you target the correct resource
// group or region.") for an existing cluster, to CAPIBM's createCA twice and to the same request sent by hand, and
// caCertRotationStatus stays unchanged; the requests of 2026-11-26 above, which IBM accepted, all carried the header.
// The same cluster answered CAPIBM's getCluster by ID, getKubeconfig, getCACert and createWorkerPool without the header,
// but that does not make the header optional for them: Confirmed by the IKS API team (2026-11-28), IBM needs it on every
// request that names a cluster, and CAPIBM sends it on all of them (kubernetesservice.KubernetesService).

// CARotationStatusCreateInProgress is caCertRotationStatus.status while IBM runs `ca create`: it creates the new CA,
// issues the control plane's certificates with it and refreshes the API server.
// Confirmed by the IKS API team (2026-11-23): this exact value; actionTriggerDate is the create request,
// actionCompletedDate is not set. Observed on IBM Cloud 2026-11-26: the value and the dates as confirmed; the step took
// 33 minutes on IKS and 50 on ROKS, with masterState "updating" ("Refresh in progress.") for nearly all of it. About 20
// minutes in, without any change of the status, getCACert and the admin kubeconfig switched to the new CA, cross-signed
// by the old one, and IBM issued a new admin certificate of the new CA; the old certificate kept working.
const CARotationStatusCreateInProgress = "create_in_progress"

// CARotationStatusReadyForRotation is caCertRotationStatus.status once `ca create` has ended: the control plane serves
// the new CA, and IBM waits for every worker to be replaced and for the rotate request: CAPIBM's while
// spec.certificateAuthority.rotateAfter asks for the rotation (it replaces the workers first, which takes as long as the
// drained replacements do), else the owner's, which can take days.
// Confirmed by the IKS API team (2026-11-23): this exact value; actionTriggerDate is the create request,
// actionCompletedDate the end of the create. Observed on IBM Cloud 2026-11-26: the value and the dates as confirmed;
// masterState back to "deployed" and "Ready"; getCACert and the admin kubeconfig carry one CA, the new one cross-signed
// by the old one (never a bundle of both), and getKubeconfig returns the admin certificate of the new CA, which keeps
// working through the rotation; `ca rotate` answers 400 Effc1 until every worker of the cluster has been replaced.
const CARotationStatusReadyForRotation = "ready_for_rotation"

// CARotationStatusRotating is caCertRotationStatus.status while IBM runs `ca rotate`: it removes the old CA, which
// invalidates the certificates the old CA issued (IBM's documentation).
// Confirmed by the IKS API team (2026-11-23): this exact value; actionTriggerDate is the rotate request,
// actionCompletedDate is not set. Observed on IBM Cloud 2026-11-26: the value and the dates as confirmed; the step took
// 33 minutes on IKS and 42 on ROKS, with masterState "updating" for nearly all of it; IBM issued another admin
// certificate of the new CA at the rotate request; the API server rejected the old CA's admin certificates about 22
// minutes (IKS) and 4.5 minutes (ROKS) into the step, while those of the new CA kept working. A kubeconfig that still
// trusts only the old CA failed TLS verification on IKS before it got that far.
const CARotationStatusRotating = "rotating"

// CARotationStatusComplete is caCertRotationStatus.status once `ca rotate` has ended.
// Confirmed by the IKS API team (2026-11-23): this exact value, and it stays after the rotation (it never returns to
// empty) until the next `ca create` sets create_in_progress; actionTriggerDate is the rotate request,
// actionCompletedDate the end of the rotate. Observed on IBM Cloud 2026-11-26: the value and the dates as confirmed; it
// stayed unchanged until a second `ca create`, which set create_in_progress with a new trigger date and an empty
// completed date; getCACert serves the new CA self-signed.
const CARotationStatusComplete = "rotation_complete"

// caRotationDateLayout is the layout of caCertRotationStatus.actionTriggerDate and actionCompletedDate.
// Observed on IBM Cloud 2026-11-26 (eu-de, IKS 1.36 and ROKS 4.22): every date of three rotations had the form
// "2026-11-26T00:18:14+0000", the layout of createdDate (a numeric zone without a colon, which time.RFC3339 does not
// accept), in UTC.
const caRotationDateLayout = "2006-01-02T15:04:05-0700"

// ParseCARotationDate parses actionTriggerDate or actionCompletedDate of caCertRotationStatus with
// caRotationDateLayout, as observed on IBM Cloud 2026-11-26 (see caRotationDateLayout). DecideCARotation reads the
// dates only to compare them with spec.certificateAuthority.rotateAfter and to set the worker cutoff; a date that does
// not parse stops it from sending anything (fail safe), so the error names the value and the accepted form.
//
// Parameters:
//   - field: the name of the field, for the error, for example "actionTriggerDate".
//   - value: the field's value as IBM returned it.
func ParseCARotationDate(field, value string) (time.Time, error) {
	parsed, err := time.Parse(caRotationDateLayout, strings.TrimSpace(value))
	if err != nil {
		return time.Time{}, fmt.Errorf("IBM's caCertRotationStatus.%s %q does not have the observed layout %q (for example "+
			"2026-11-26T00:18:14+0000)", field, value, caRotationDateLayout)
	}
	return parsed.UTC(), nil
}

// CARotationReplaceWorkersCutoff returns the cutoff of the worker replacement of a CA rotation, from the cluster IBM
// reports in ready_for_rotation: the end of IBM's create step, actionCompletedDate. Every worker of the cluster that
// IBM created before it is to be replaced before IBM takes the rotate.
// Confirmed by the IKS API team (2026-11-28): IBM's Effc1 check compares the workers with "the create trigger", and
// it counts every worker IBM lists, also one that never joined the cluster as a Node.
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537): the moment IBM's check compares with is NOT
// caCertRotationStatus.actionTriggerDate. A worker IBM created by a resize 3 minutes after actionTriggerDate, during
// the create step (trigger 12:01:21Z, worker created 12:04:22Z, step completed 12:35:20Z), was counted: with only
// that worker and one created at ready_for_rotation left, rotateCACert answered 400 Effc1 twice (the second 5 minutes
// after the last pre-trigger worker was gone), and once that worker was removed it answered 204 at once, nothing else
// having changed. A cutoff at actionTriggerDate would leave such a worker unreplaced, and the rotation would wait on
// Effc1 for good; any pool growth during the 30 to 50 minutes of the step makes one (a scale-up, an autoscaler, a
// replacement for another reason). The answer fits the end of the step and equally the moment IBM published the new
// CA (about 20 minutes into the step, observed on IBM Cloud 2026-11-26); the probe created no worker between the two,
// so it cannot tell them apart. CAPIBM therefore uses the end of the step, the later of the two and the date IBM
// reports: it replaces every worker IBM's check can count, at the cost of replacing a worker created after IBM
// published the new CA once more than IBM may need.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 in eu-de): IBM refused the rotate with 400 Effc1 until every worker that
// existed when the create step began had been replaced (0 of 2 and 1 of 2 were refused, 2 of 2 accepted). IBM reports
// no creation date for a worker (CARotationMaxListedWorkers says how CAPIBM tells which workers IBM created before the
// cutoff). The completed date can be read again from IBM after clusterctl move, and every replacement CAPIBM makes for
// the rotation is requested after it.
// Not yet verified against IBM Cloud: which moment "the create trigger" names. Default: actionCompletedDate.
// Fallback: should IBM name an earlier moment that it reports, the cutoff moves to it here (one line), and the pools
// replace fewer workers. A worker IBM creates during the step after CAPIBM's listing and whose Node joins only after
// the step ended, or never, is not counted (neither its Node nor the listing places it before the cutoff); should IBM
// count it, IBM answers Effc1 and the condition quotes it (the book's CA rotation troubleshooting says how to replace
// such a worker).
//
// Parameters:
//   - c: the cluster as GetCluster returned it; its status must be ready_for_rotation.
//
// It returns an error naming the value when the status is another one or the date does not parse.
func CARotationReplaceWorkersCutoff(c *kubernetesservice.Cluster) (time.Time, error) {
	if c == nil || strings.TrimSpace(c.CARotationStatus) != CARotationStatusReadyForRotation {
		status := ""
		if c != nil {
			status = c.CARotationStatus
		}
		return time.Time{}, fmt.Errorf("the worker cutoff of a CA rotation exists only in %s, not in %q",
			CARotationStatusReadyForRotation, status)
	}
	return ParseCARotationDate("actionCompletedDate", c.CARotationCompletedDate)
}

// CARotationMaxListedWorkers is how many worker IDs status.certificateAuthority.rotation.workers holds (the API's
// MaxItems). IBM reports no creation date for a worker. Observed on IBM Cloud 2026-11-16 to 2026-11-26 (eu-de, IKS 1.36
// and ROKS 4.21; every getWorkers answer captured then, kubernetesservice's testdata/*-getWorkers-*.json): a worker
// carries its ID, lifecycle (states, operating systems, messages and their dates), health, kubeVersion, flavor,
// location, pool and network interfaces, and IBM's published API specification (GetVPCWorkerResponse, captured
// 2026-11-17) has no other field. So the control plane lists the cluster's workers once at the start of a CA rotation
// it drives, while IBM runs the create step, and the pools count a worker in that listing as created before the cutoff
// (CARotationCutoff): it tells the workers IBM's rotate waits for that have no Node, or whose Node joined after the
// cutoff (a worker IBM was creating when the rotation began), from the ones IBM created after the listing. IBM
// documents at most 500 worker nodes per cluster (https://cloud.ibm.com/docs/containers?topic=containers-limitations,
// last updated 2026-11-11), so 1000 leaves room should IBM raise that limit. Not yet verified against IBM Cloud: a
// cluster with more workers; default: a longer listing is recorded without IDs, and the pools then tell the workers by
// their Nodes alone (the rule before the listing); fallback: a larger MaxItems.
const CARotationMaxListedWorkers = 1000

// CARotationStartSkew is how much earlier than spec.certificateAuthority.rotateAfter IBM's actionTriggerDate of a
// create may be for the rotation to still count as one that began at or after it: IBM's clock and the controller's may
// differ, and a rotateAfter of "now" is followed by CAPIBM's createCA within seconds.
// Not yet verified against IBM Cloud: the clock skew itself; default 2 minutes (as CreatedDateSkew); fallback: a wider window once the skew is
// measured. A rotation started outside CAPIBM within this window before rotateAfter also counts, which costs nothing:
// it began as good as at rotateAfter.
const CARotationStartSkew = 2 * time.Minute

// CARotationRequestAllowed reports whether CAPIBM sends a CA rotation request (createCA or rotateCACert) for the cluster
// as IBM reports it: the control plane deployed (masterState "deployed", controlPlaneStateDeployed), or updating for a
// patch IBM applies on its own (IsControlPlanePatchUpdate), and a cluster state in which CAPIBM would also send a
// control plane update (not in VersionUpdateBlockedStates), the state "updating" of such a patch included. Otherwise it
// returns false and the state that holds the request.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de): IBM took both requests with state normal and
// masterState deployed, and refreshes the control plane in both steps.
// Confirmed by the IKS API team (2026-11-28): the cluster states warning and critical do not prohibit state transitions,
// so a cluster in either takes createCA and rotateCACert (warning, which IBM reports for clusters with few workers per
// zone, and critical are therefore allowed); and IBM applies control plane patches while a CA rotation is in progress,
// so a patch does not hold a CA request. Not yet verified against IBM Cloud: whether IBM takes a CA request while it
// applies a patch, and in scaled_down (VersionUpdateBlockedStates allows it, as before: a request IBM refuses there is
// classified by its answer); default: send it; fallback: IBM's busy answer (409, or 400 Ef9cc while it updates the
// control plane) is WaitingForIBM and the request is sent again when its hold ends (CARotationCallOutcome), never
// terminal, and a refusal a retry does not fix is RotationRefused for an hour, so the default fails safe.
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537 and 1.37.1_1517): IBM took a rotateCACert while
// it refreshed the control plane (204, queued behind the refresh: 52.8 minutes from the request to
// rotation_complete), and a createCA while a minor update it had accepted was pending (201, both run as one
// operation). CAPIBM still sends a CA request only once the control plane is deployed (or updating for a patch),
// which costs at most the rest of a refresh and keeps one request per IBM operation.
//
// Parameters:
//   - c: the cluster as GetCluster returned it; nil is not allowed.
func CARotationRequestAllowed(c *kubernetesservice.Cluster) (bool, string) {
	if c == nil {
		return false, "no IBM cluster"
	}
	patch := IsControlPlanePatchUpdate(c)
	switch {
	case c.ControlPlaneState != controlPlaneStateDeployed && (c.ControlPlaneState != controlPlaneStateRefreshing || !patch):
		return false, "masterState " + cpToken(c.ControlPlaneState)
	case slices.Contains(VersionUpdateBlockedStates(), c.State) && (c.State != clusterStateUpdating || !patch):
		return false, "state " + c.State
	default:
		return true, ""
	}
}

// IsControlPlanePatchUpdate reports whether the control plane update IBM shows for the cluster is a patch: IBM names a
// target version (the <desired> of masterKubeVersion's "<actual> --> <desired> (pending)", else targetVersion) that is
// newer than the version the control plane runs and on its minor. CAPIBM requests only minors, so such an update is
// one IBM applies on its own.
// Confirmed by the IKS API team (2026-11-28): IBM applies control plane patches while a CA rotation is in progress and
// denies minor updates then. So a patch holds no step of a CA rotation: not its start (CARotationRequestAllowed and
// DecideCARotation's WaitingForVersionUpdate), not its requests, and not the worker replacements it waits for
// (VersionUpdateHoldsWorkers). Not yet verified against IBM Cloud: how IBM shows a patch of its own (see
// IsVersionUpdatePending); default: a newer targetVersion on the same minor, or the arrow form; fallback: an update
// that names no target, or one that does not parse, is not a patch, so it holds as a minor update would (fail safe).
// nil is no patch.
//
// Parameters:
//   - c: the cluster as GetCluster returned it, or as the control plane's status recorded it.
func IsControlPlanePatchUpdate(c *kubernetesservice.Cluster) bool {
	current, target, named := controlPlaneUpdateTarget(c)
	if !named || target.MinorVersion() != current.MinorVersion() {
		return false
	}
	newer, err := target.CompareFixPack(current)
	return err == nil && newer > 0
}

// IsControlPlaneMinorUpdate reports whether the control plane update IBM shows for the cluster is a minor update: IBM
// names a target version (as for IsControlPlanePatchUpdate) on another minor than the one the control plane runs.
// Confirmed by the IKS API team (2026-11-28): IBM denies control plane minor updates while a CA rotation is in progress,
// so such an update holds the start of a CA rotation with IBM's refusal as the reason (DecideCARotation's
// WaitingForVersionUpdate). Not yet verified against IBM Cloud: how IBM shows an update of its own (see
// IsVersionUpdatePending); default: the target of the arrow form, else targetVersion; fallback: an update that names no
// target, or one that does not parse, is neither a minor nor a patch, holds the start all the same (fail safe), and the
// message says that CAPIBM cannot tell which it is. nil is no minor update.
//
// Parameters:
//   - c: the cluster as GetCluster returned it, or as the control plane's status recorded it.
func IsControlPlaneMinorUpdate(c *kubernetesservice.Cluster) bool {
	current, target, named := controlPlaneUpdateTarget(c)
	return named && target.MinorVersion() != current.MinorVersion()
}

// controlPlaneUpdateTarget returns the version the control plane runs and the target IBM names for an update of it, both
// without the " (pending)" marker, and true when IBM names a target CAPIBM can read: the <desired> of masterKubeVersion's
// "<actual> --> <desired> (pending)", else targetVersion. It returns false for nil, for a masterKubeVersion that does
// not parse, and for an update without a readable target. Not yet verified against IBM Cloud: how IBM shows an update
// of its own (see IsVersionUpdatePending); default: those two forms, in that order; fallback: no target, which the
// callers treat as an update they cannot classify (fail safe).
//
// Parameters:
//   - c: the cluster as GetCluster returned it, or as the control plane's status recorded it.
func controlPlaneUpdateTarget(c *kubernetesservice.Cluster) (ibmversion.Version, ibmversion.Version, bool) {
	if c == nil {
		return ibmversion.Version{}, ibmversion.Version{}, false
	}
	current, err := ibmversion.Parse(c.ControlPlaneKubeVersion)
	if err != nil {
		return ibmversion.Version{}, ibmversion.Version{}, false
	}
	target, named := current.PendingTarget()
	if !named {
		if c.TargetVersion == "" {
			return ibmversion.Version{}, ibmversion.Version{}, false
		}
		if target, err = ibmversion.Parse(c.TargetVersion); err != nil {
			return ibmversion.Version{}, ibmversion.Version{}, false
		}
	}
	return current.WithoutPending(), target.WithoutPending(), true
}

// IsVersionUpdateRunning reports whether IBM is applying a control plane update or refresh right now: the cluster state
// or masterState is "updating" (clusterStateUpdating), as opposed to an update IBM only shows queued (a " (pending)"
// marker or a newer targetVersion with the control plane deployed, which IsVersionUpdatePending also counts). It is
// read only while a CA rotation waits in ready_for_rotation for the workers, where neither a queued update nor a patch
// may hold the workers: IBM refuses control plane minor updates during a CA rotation (CARotationBlocksVersionUpdate)
// and applies patches meanwhile, and the rotation waits for those very workers, so a queued update would wait for
// the workers and the workers for the update (VersionUpdateHoldsWorkers). A patch IBM applies
// (IsControlPlanePatchUpdate) keeps the workers on their minor, so the replacements go on during it.
// Confirmed by the IKS API team (2026-11-28): IBM applies control plane patches while a CA rotation is in progress and
// denies minor updates. Observed on IBM Cloud 2026-11-26: updateMaster answered 409 E27fd in all three steps of a CA
// rotation, and the live rotations showed targetVersion equal to the control plane's version in every step. So an
// update that runs during ready_for_rotation and is not a patch is one IBM shows without a target (a refresh); the
// replacements wait until it has finished. nil is not running.
//
// Parameters:
//   - c: the cluster as GetCluster returned it, or as the control plane's status recorded it.
func IsVersionUpdateRunning(c *kubernetesservice.Cluster) bool {
	return c != nil && (c.State == clusterStateUpdating || c.ControlPlaneState == clusterStateUpdating)
}

// controlPlaneStateDeployed is the masterState of a control plane IBM has deployed and is not changing.
// Observed on IBM Cloud: the control plane was usable from masterState deployed on, and IBM returned to it after every
// step of a CA rotation (2026-11-26).
const controlPlaneStateDeployed = "deployed"

// controlPlaneStateRefreshing is the masterState IBM reports while it refreshes the control plane for a step of a CA
// rotation.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de): masterState "updating" with masterStatus
// "Refresh in progress." for nearly all of create_in_progress and rotating (after a few seconds of "deployed" with
// "Refresh requested."), while the cluster state, masterHealth ("normal") and masterURL did not change.
const controlPlaneStateRefreshing = "updating"

// IsControlPlaneRefreshingForCA reports whether IBM refreshes a usable control plane for a step of a CA rotation:
// masterURL set, the CA rotation status one IBM works on (IsCARotationInProgress), and masterState "deployed" or
// "updating".
// IsControlPlaneReady accepts such a control plane, so the control plane stays available and the kubeconfig step runs
// during the step. Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de): in every 30-second round of
// those steps in which IBM reported masterState "updating" (263 on IKS, 177 on ROKS), the admin certificate
// getKubeconfig had returned at the start of the step authenticated, masterHealth was "normal" and masterURL unchanged;
// without this rule IsControlPlaneReady would report the control plane not ready for 33 to 50 minutes per step.
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537): at the end of a rotate, for about 3.5 minutes
// while the status was still rotating, getCluster reported masterState "updating" with masterStatus "Ready", a pair
// this rule accepts by masterState, and IBM's getCluster showed each step's end 2.5 to 6 minutes after IBM's own dates.
// Any other masterState, for example a failed refresh, is not accepted. A refresh that is not part of a CA rotation is
// not accepted here (IsControlPlaneReady stays false); for a control plane CAPIBM has initialized,
// IsControlPlaneUpdatingInService covers it (see its not-yet-verified default and fallback). nil is not refreshing.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsControlPlaneRefreshingForCA(c *kubernetesservice.Cluster) bool {
	return c != nil && c.ControlPlaneURL != "" && IsCARotationInProgress(c.CARotationStatus) &&
		(c.ControlPlaneState == controlPlaneStateDeployed || c.ControlPlaneState == controlPlaneStateRefreshing)
}

// controlPlaneStatusVersionUpdate starts the masterStatus IBM reports for the whole of a control plane version update:
// "Version update requested." while masterState is still deployed, then "Version update in progress." with masterState
// updating.
// Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21 -> 4.22): "Version update requested." from one second after
// updateMaster answered 204 for about 40 seconds, then "Version update in progress." for 37 minutes, until the answer that
// reported the control plane deployed and Ready again; IBM documents "Version update in progress." on IKS as well, and
// the IKS e2e lane reported masterState updating with it (2026-11-17 and 2026-11-18).
const controlPlaneStatusVersionUpdate = "Version update"

// controlPlaneStatusRefresh starts the masterStatus IBM reports for a refresh of the control plane: "Refresh
// requested." while masterState is still deployed, then "Refresh in progress." with masterState updating.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de, the refreshes of the CA rotation steps): "Refresh
// requested." with masterState deployed for 25 to 40 seconds, then "Refresh in progress." with masterState updating
// until the step's refresh ended.
const controlPlaneStatusRefresh = "Refresh"

// IsControlPlaneUpdatingInService reports whether IBM is updating a control plane that keeps serving its API: masterURL
// set, the control plane not ready by IsControlPlaneReady (which already accepts the refresh of a CA rotation step),
// masterState "deployed" or "updating", no failed or canceled update in the cluster state or masterState
// (IsVersionUpdateFailed, IsVersionUpdateCanceled: IBM may keep its pending markers after either, and
// DecideControlPlaneAction reports them as UpgradeFailed or UpgradeCanceled, so the control plane is not ready then),
// and IBM shows an update: IsVersionUpdatePending (its " (pending)" marker or a newer targetVersion), a masterStatus
// starting with "Version update" (controlPlaneStatusVersionUpdate) or "Refresh" (controlPlaneStatusRefresh), or
// masterState "updating". Not keyed on masterState alone, because the first phase of an update or a refresh ("Version
// update requested.", "Refresh requested.") still shows deployed.
//
// For a control plane CAPIBM has initialized, reconcileAccess treats such a control plane as usable: it keeps probing
// the stored kubeconfig, whose result decides Available, and starts no kubeconfig refresh and no endpoint change while
// the probe passes (IBM changes the control plane URL, if at all, in the answer that ends the update). A control plane
// that never became available, and a control plane in any other state (deploying, a failed or canceled update), stay
// not ready.
//
// Observed on IBM Cloud: during the IKS e2e lane's control plane update 1.35 -> 1.36 (2026-11-17 and 2026-11-18,
// masterState updating for about 18 minutes) the workload API answered throughout, with /version alternating between
// the old and the new Kubernetes version (2026-11-17, from 18:05Z to 18:08Z every probe passed while /version answered
// v1.35.9 and v1.36.5 in turn); during the ROKS 4.21 -> 4.22 update in
// ca-mon (2026-11-26, 38 minutes) the old control plane URL answered 200 to every 30-second probe until IBM reported
// the control plane Ready again, and the kubeconfig server and the admin certificate did not change during the update.
// Confirmed by the IKS API team (2026-11-23) only that a masterHealth other than normal never means that the control
// plane is unusable; how the API server behaves during an update was not known to the team, so the in-service behaviour
// rests on the observations above. Not yet verified against IBM Cloud: a refresh outside a CA rotation (masterStatus
// "Refresh requested." with masterState deployed, or masterState updating with a masterStatus other than a version
// update); default: it counts as an update in service for an initialized control plane (the probe decides Available)
// and never as IsControlPlaneReady; fallback: require controlPlaneStatusVersionUpdate. nil is not updating.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsControlPlaneUpdatingInService(c *kubernetesservice.Cluster) bool {
	if c == nil || c.ControlPlaneURL == "" || IsControlPlaneReady(c) {
		return false
	}
	if _, failed := IsVersionUpdateFailed(c); failed {
		return false
	}
	if _, canceled := IsVersionUpdateCanceled(c); canceled {
		return false
	}
	if c.ControlPlaneState != controlPlaneStateDeployed && c.ControlPlaneState != controlPlaneStateRefreshing {
		return false
	}
	status := strings.TrimSpace(c.ControlPlaneStatus)
	return IsVersionUpdatePending(c) || strings.HasPrefix(status, controlPlaneStatusVersionUpdate) ||
		strings.HasPrefix(status, controlPlaneStatusRefresh) || c.ControlPlaneState == controlPlaneStateRefreshing
}

// IsCARotationInProgress reports whether IBM works on a step of a CA rotation: create_in_progress or rotating. IBM
// changes the CA and the certificates under CAPIBM then, so the kubeconfig step polls every minute
// (RotationPollInterval), refreshes the kubeconfig as soon as the step ends, notes the step in KubeconfigReady, and
// reports KubeconfigReady Unknown instead of False when a probe or a refresh fails during the step.
// Confirmed by the IKS API team (2026-11-23) for the values. Observed on IBM Cloud 2026-11-26: each of these steps took
// 33 to 50 minutes, IBM refreshed the control plane meanwhile (IsControlPlaneRefreshingForCA), and for about a minute
// of the create's refresh some API server replicas rejected the new admin certificate. It is false for:
//   - ready_for_rotation: IBM has finished and waits for the workers to be replaced and for the rotate request, which
//     takes as long as the drained replacements when CAPIBM replaces the workers (pools whose policy is Automatic), and
//     days if need be otherwise (Manual pools wait for their owner's spec.rollout.after, and a rotation CAPIBM does
//     not drive for its owner); a one-minute poll would last as long, so the steady poll notices the next step
//     (CARotationBlocksVersionUpdate still holds control plane updates);
//   - rotation_complete and "": nothing runs; a cluster that rotated once stays at rotation_complete for good;
//   - an unknown value: CAPIBM cannot tell whether IBM works on it, and a one-minute poll could last for good; it
//     holds control plane updates (CARotationBlocksVersionUpdate), and the 401 and TLS rules of the kubeconfig step
//     recover a credential that stops working, as they do without a rotation.
//
// Surrounding white space is ignored, as kubernetesservice does for lifecycle.masterStatus, so that padding can never
// turn a known value into an unknown one that holds control plane updates; the comparison is otherwise exact.
//
// Parameters:
//   - status: caCertRotationStatus.status of the cluster (kubernetesservice.Cluster.CARotationStatus).
func IsCARotationInProgress(status string) bool {
	switch strings.TrimSpace(status) {
	case CARotationStatusCreateInProgress, CARotationStatusRotating:
		return true
	default:
		return false
	}
}

// CARotationBlocksVersionUpdate reports whether a CA rotation holds control plane updates: in every step before
// rotation_complete, as IBM documents ("Updates to the cluster master are blocked if a CA certificate rotation is in
// progress"; the status table marks "Cluster upgrade blocked" for the creation, awaiting-rotation and rotation steps,
// https://cloud.ibm.com/docs/containers?topic=containers-cert-rotate, last updated 2026-08-03), with the exact values
// Confirmed by the IKS API team (2026-11-23). So create_in_progress, ready_for_rotation and rotating hold; so does a
// non-empty value that is none of the four (fail-safe: an update held back is visible in VersionUpToDate and
// resumes once IBM reports a known value, while an update sent into a CA step IBM does not document cannot be taken
// back). rotation_complete does not hold. "" does not hold (fail-open): it is what every cluster that never started a
// CA rotation reports, and IBM's error path (a date that does not parse, or dates that fit no step) answers the same
// empty struct, so holding on "" would hold every cluster, and nothing tells the two apart.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS 4.22 in eu-de): updateMaster answered 409 E27fd ("The cluster
// master cannot be updated while a CA rotation is in progress.") in all three steps (400 Ef9cc while the control plane
// refreshed), and its answer before the first rotation again after rotation_complete.
// Confirmed by the IKS API team (2026-11-28): IBM denies control plane minor updates while a CA rotation is in progress
// and applies its own patches then. CAPIBM requests only minors, so what this holds is exactly what IBM refuses, and
// the hold names that refusal (BlockedByCARotation); nothing of CAPIBM's waits for a patch (IsControlPlanePatchUpdate).
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537): updateMaster to the next minor, which IBM offered
// (1.37), answered 409 E27fd in create_in_progress, ready_for_rotation and rotating (400 Ef9cc while the control plane
// refreshed), and IBM's upgrade path still listed that minor during the rotation; so this hold, not the path, keeps a
// minor from being requested then.
//
// Parameters:
//   - status: caCertRotationStatus.status of the cluster (kubernetesservice.Cluster.CARotationStatus).
func CARotationBlocksVersionUpdate(status string) bool {
	switch strings.TrimSpace(status) {
	case "", CARotationStatusComplete:
		return false
	default:
		return true
	}
}

// IsKnownCARotationStatus reports whether status is "" or one of the four values IBM's caCertRotationStatus.status
// takes. Confirmed by the IKS API team (2026-11-23): once a CA rotation has started, the status is one of
// create_in_progress, ready_for_rotation, rotating and rotation_complete; "" means none ever started (or IBM's error
// path). Observed on IBM Cloud 2026-11-26: "" before the first `ca create`, then only the four values. Any other value
// is reported to the user, because CAPIBM then holds control plane updates on a value it does not know.
//
// Parameters:
//   - status: caCertRotationStatus.status of the cluster (kubernetesservice.Cluster.CARotationStatus).
func IsKnownCARotationStatus(status string) bool {
	switch strings.TrimSpace(status) {
	case "", CARotationStatusCreateInProgress, CARotationStatusReadyForRotation, CARotationStatusRotating, CARotationStatusComplete:
		return true
	default:
		return false
	}
}

// CARotationMarkerOf returns the CA rotation marker the kubeconfig step compares with the ca-rotation-marker annotation
// and records in it: managedkubeconfig.CARotationMarker of the cluster's status, actionTriggerDate and
// actionCompletedDate, which changes at every step of a CA rotation, or recorded when IBM answers the empty struct.
// Confirmed by the IKS API team (2026-11-23): once a CA rotation has started, the status never returns to empty, and
// IBM answers the empty struct when a date of the rotation does not parse or the dates fit no step, an error it only
// logs. An empty answer after a recorded marker is therefore that error path and says nothing about the CA: neither a
// refresh nor a rewrite of the annotation follows from it, so an error path that comes and goes does not refresh the
// kubeconfig at every turn. A credential that stops working meanwhile is still refreshed by the 401 rule.
// Observed on IBM Cloud 2026-11-26: the triple was distinct at every step of three rotations, two of them on one
// cluster, and a refresh at each change gets what the step needs: the stored certificate at create_in_progress, the new
// CA's certificate at ready_for_rotation (it survives the rotation), and certificates of the new CA after that.
//
// Parameters:
//   - c: the cluster as GetCluster returned it; nil gives recorded.
//   - recorded: the ca-rotation-marker annotation of a Secret that describes this cluster; "" when there is none.
func CARotationMarkerOf(c *kubernetesservice.Cluster, recorded string) string {
	if c == nil {
		return recorded
	}
	if marker := managedkubeconfig.CARotationMarker(c.CARotationStatus, c.CARotationTriggerDate, c.CARotationCompletedDate); marker != "" {
		return marker
	}
	return recorded
}

// clusterStateUpdating is the state while IBM updates the control plane, as IBM documents it. Observed on IBM Cloud
// 2026-11-17 and 2026-11-18 (IKS e2e lane, control plane 1.35 -> 1.36) and 2026-11-26 (ca-mon, ROKS 4.21 -> 4.22): IBM
// reported it as lifecycle.masterState ("Version update in progress.") while the cluster state stayed normal for the
// whole update, so the cluster state alone does not tell an update; IsVersionUpdatePending reads both fields.
const clusterStateUpdating = "updating"

// IsVersionUpdatePending reports whether IBM is updating the control plane or has an update queued: masterKubeVersion
// carries " (pending)" ("<actual> --> <desired> (pending)" for a requested update), the cluster state or masterState is
// "updating", or targetVersion names a newer version than masterKubeVersion (an IBM-driven patch included). Confirmed
// by the IKS API team (2026-11-23): updateMaster sets targetVersion and "<actual> --> <desired> (pending)" before it
// returns, and the state becomes updating shortly after. Observed on IBM Cloud 2026-11-17 and 2026-11-18 (IKS e2e lane,
// control plane 1.35 -> 1.36): masterKubeVersion "1.35.9_1548 --> 1.36.5_1537 (pending)" and targetVersion 1.36.5_1537
// from the request until the update finished, and masterState updating while the cluster state stayed normal. Observed
// on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21 -> 4.22): targetVersion and "4.21.35_1537_openshift -->
// 4.22.16_1526_openshift (pending)" appeared one second after updateMaster answered 204 and stayed until the answer
// that ended the update, 38 minutes later. Observed on IBM Cloud 2026-11-26 (eu-de, IKS 1.36 and ROKS 4.22): IBM also
// reports masterState updating ("Refresh in progress.") for the 33 to 50 minutes of each CA rotation step it works on,
// with no version change; such a control plane (IsControlPlaneRefreshingForCA) is not pending, so that row 4 of
// DecideControlPlaneAction, not row 1, holds a control plane update then. VersionUpdateHoldsWorkers, which reads only
// the control plane's status (no CA rotation status, no masterURL), still holds worker rollouts during such a step;
// that is the safe side, because IBM wants the workers replaced only at ready_for_rotation, where it reports the
// control plane deployed. Not yet verified against IBM Cloud: what IBM shows while it applies a control plane patch of
// its own; default: the marker without an arrow, "<actual> (pending)", or a newer targetVersion, both of which count;
// fallback: a parser tweak of ibmversion's pendingMarker. It is fail-safe: a masterKubeVersion or targetVersion that
// does not parse counts as pending, because "pending" only delays worker removals and control plane update requests and
// keeps the reported Kubernetes version at the minimum. nil is not pending.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsVersionUpdatePending(c *kubernetesservice.Cluster) bool {
	if c == nil {
		return false
	}
	// A real version update still shows " (pending)" and targetVersion for its whole length (both observations above),
	// so the CA exception loses no update.
	if c.State == clusterStateUpdating || (c.ControlPlaneState == clusterStateUpdating && !IsControlPlaneRefreshingForCA(c)) {
		return true
	}
	controlPlane, err := ibmversion.Parse(c.ControlPlaneKubeVersion)
	if err != nil || controlPlane.Pending {
		return true
	}
	if c.TargetVersion == "" {
		return false
	}
	target, err := ibmversion.Parse(c.TargetVersion)
	if err != nil {
		return true
	}
	return isNewerIBMVersion(target, controlPlane)
}

// isNewerIBMVersion reports whether target is newer than current: a newer minor, or a newer fix pack of the same minor.
// When the fix packs cannot be compared (one is minor-only, or only one is an OpenShift version) it returns true, the
// fail-safe answer of IsVersionUpdatePending. Observed on IBM Cloud: targetVersion equals masterKubeVersion when
// nothing is pending, and names the new version from the updateMaster request on (IKS e2e lane, 2026-11-17 and
// 2026-11-18), which the IKS API team confirmed (2026-11-23).
//
// Parameters:
//   - target: IBM's targetVersion.
//   - current: IBM's masterKubeVersion.
func isNewerIBMVersion(target, current ibmversion.Version) bool {
	if byMinor := target.MinorVersion().Compare(current.MinorVersion()); byMinor != 0 {
		return byMinor > 0
	}
	byFixPack, err := target.WithoutPending().CompareFixPack(current.WithoutPending())
	return err != nil || byFixPack > 0
}

// ReportedKubernetesVersion returns the Kubernetes version CAPIBM publishes in status.versions and status.version: the
// API server's gitVersion, except while the control plane is updated, when it is the lower of the published and the
// probed version. IBM updates its API server replicas one at a time, so one /version call can reach an old or a new
// replica, and the contract field is the minimum (control-plane.md:438-439). Observed on IBM Cloud 2026-11-17 and
// 2026-11-18 (IKS e2e lane, control plane 1.35 -> 1.36): /version alternated between v1.35.9+IKS and v1.36.5+IKS for
// about 2 to 3 minutes during the update (2026-11-17T18:05:54Z to 18:08:09Z, and 2026-11-18T07:14:18Z to 07:17:06Z), so
// publishing the lowest version seen while the update is pending is required. The IKS API team did not know how
// /version behaves during an update (answer of 2026-11-23); the observation settles it.
//
// Parameters:
//   - current: the published version (status.versions[0].version); "" when none is published yet.
//   - probe: the gitVersion of this reconcile's successful probe, for example "v1.36.5+IKS" (IKS 1.36) or "v1.34.9"
//     (ROKS 4.21), as observed on IBM Cloud.
//   - rolling: IsVersionUpdatePending(c) or the IBM state "updating".
//
// An empty probe keeps current: a status field is never cleared by a failed read. While rolling, a version that does
// not parse keeps current, so status never flips between two strings it cannot order. Outside a rollout the probe
// wins even when it is lower, for example after IBM returned the control plane to the old patch.
func ReportedKubernetesVersion(current, probe string, rolling bool) string {
	if probe == "" {
		return current
	}
	if current == "" || !rolling {
		return probe
	}
	published, err := version.ParseSemantic(current)
	if err != nil {
		return current
	}
	probed, err := version.ParseSemantic(probe)
	if err != nil {
		return current
	}
	if probed.LessThan(published) {
		return probe
	}
	return current
}

// Ownership proof (DecideBinding).

// ProvesOwnership reports whether a probe result proves cluster-admin possession of a cluster, which DecideBinding
// requires before it binds a cluster that only the kubeconfig Secret or a matching endpoint names: the credential's
// SelfSubjectAccessReview for verb "*" on resource "*" in group "*" was allowed. The proof is
// credential-identity-agnostic: it never compares the certificate's subject or the SelfSubjectReview username with
// whoever CAPIBM currently acts as, because such a comparison would fail after a key rotation, on a clusterctl move
// target that runs with other credentials, and after any later change of identity.
// Confirmed by the IKS API team (2026-11-23): IBM's admin certificate is cluster-admin by design. Observed on IBM Cloud
// 2026-11-18, IKS 1.36 in eu-de: on the clusterctl move target of the e2e lane, the access review of the moved admin
// certificate was allowed and the target re-adopted the cluster without an IBM write. Observed on IBM Cloud 2026-11-26
// (ROKS 4.22, eu-de, public and private-only): this access review with IBM's admin certificate was allowed on the
// public control plane from outside IBM Cloud and on the private-only control plane from inside its VPC, through IBM's
// generated ClusterRoleBinding ibm-admin, which binds cluster-admin to User subjects of the IAM identity that fetched
// the certificate (KubeCert#<IAM ID> and IAM#<IAM ID>); no binding named the group ibm-admins. The certificate's groups
// are ibm-admins and system:authenticated on both distributions (observed on IBM Cloud 2026-11-16), but the proof does
// not require ibm-admins: the access review answers exactly the question the proof asks, and on ROKS 4.22 the group
// did not even grant the answer, so requiring it as well would add no proof and would refuse a cluster-admin client
// certificate without that group that a user put into the Secret.
//
// Parameters:
//   - r: the result of workloadprobe.Prober.Probe for the candidate's kubeconfig, built from the Secret's user entry
//     with the candidate's masterURL and the flavor's trust, never with the Secret's server or CA.
func ProvesOwnership(r workloadprobe.Result) bool {
	return r.ClusterAdmin
}

// Disruption guards and the drain (CheckDisruption, DecideDisruptionStep).

// ClusterMinimumWorkers returns IBM's minimum number of workers of a cluster: 1 for Kubernetes and 2 for OpenShift.
// CheckDisruption keeps the ready workers at or above it for a removal that lowers the worker count (a scale-down or a
// pool deletion; a replace is not held by it, ClusterMinimumHoldsReplace). An unknown distribution gets the higher
// value, 2. Observed on IBM Cloud: IBM refused a resize or a pool removal below these counts with E1437 on IKS and on
// ROKS; on 2026-11-26 (IKS 1.36 in eu-de) it did not refuse removeWorker of the cluster's last worker, so for a
// removal by name CheckDisruption's capacity rule is the only guard.
//
// Parameters:
//   - d: the control plane's spec.distribution.
func ClusterMinimumWorkers(d controlplanev1.Distribution) int {
	if d == controlplanev1.DistributionKubernetes {
		return 1
	}
	return 2
}

// ClusterMinimumHoldsReplace says whether IBM's cluster minimum (ClusterMinimumWorkers) must hold while a worker is
// replaced: it need not. A replace deletes a worker and then creates its replacement in the same pool, and never
// changes the pool's size, so the cluster may run below the minimum until the replacement is up: a 1-worker IKS
// cluster has no worker for that time, a 2-worker ROKS cluster one. CheckDisruption therefore applies its capacity
// rule only to the removals that lower the worker count for good, a scale-down and a pool deletion, which IBM refuses
// below the minimum (ClusterMinimumErrorCode), and a replace needs no temporary extra worker.
// Confirmed by the IKS API team (2026-11-28): "Technically, nothing prevents a 2-worker cluster from temporarily being
// just 1 workers, so I don't see why it's so strictly necessary. If we replace a single worker, like many users do
// today, that's gonna be a delete and a gap between the delete and the new worker coming up". The other guards of a
// replace stay: rules 1 and 2, and the drain, which honours every PodDisruptionBudget (a budget that allows no
// eviction keeps the drain in DrainBlocked, as for any replace). Should IBM ever refuse a replace with
// ClusterMinimumErrorCode anyway, DisruptionCallOutcome holds it as WaitingForClusterMinimum with the drained Node
// cordoned and asks again at most once per DisruptionSettleDelay. Setting it to true would make rule 3 hold, before
// its first cordon, every replace that would leave fewer ready workers than the minimum (WaitingForClusterMinimum).
const ClusterMinimumHoldsReplace = false

// ClusterMinimumErrorCode is the IBM error code of a resize or pool removal below ClusterMinimumWorkers;
// kubernetesservice.Classify maps it to ClassClusterMinimum, and DisruptionCallOutcome matches it on every removal call,
// ReplaceWorker included. Observed on IBM Cloud: HTTP 400, synchronous and side-effect free, also for removing the
// only pool.
const ClusterMinimumErrorCode = "E1437"

// WorkerStateDeployed is the lifecycle.actualState of a running worker. Observed on IBM Cloud.
const WorkerStateDeployed = "deployed"

// WorkerStateDeleting is the lifecycle.actualState of a worker IBM is removing. Observed on IBM Cloud: the replaced
// worker was deleting while IBM deleted its Node, before the replacement provisioned.
const WorkerStateDeleting = "deleting"

// WorkerStateDeleted is the lifecycle.actualState of a worker IBM has removed; ListWorkers returns such records because
// it sends showDeleted=true. Confirmed by the IKS API team (2026-11-23): IBM lists a deleted worker's record for
// roughly 30 days, and not shorter than until the next billing cycle, so the listings that follow a removal always see
// the worker as deleted first; BuildProviderIDList drops such a worker at once. Its rule for a worker that a listing
// omits altogether (status.missingWorkers, DropAfter) stays as a safety net for a record IBM has since dropped, for
// example after the controller was stopped for longer than that.
const WorkerStateDeleted = "deleted"

// ReadyWorkerHealthStates returns the health.state values of a ready worker. Confirmed by the IKS API team
// (2026-11-23): a worker's health does not prove that it can run workloads, because its Node must also become Ready in
// Kubernetes, but deployed and normal is a good enough estimate of ready capacity. Observed on IBM Cloud: every deployed
// worker of the live probes was "normal".
func ReadyWorkerHealthStates() []string {
	return []string{"normal"}
}

// TransitionalWorkerStates returns the lifecycle.actualState values of a worker IBM is still changing; such a worker
// keeps the cluster unsettled (CheckDisruption rule 1). The failed states provision_failed and deploy_failed are not
// in it, so a broken worker cannot block every disruption. Confirmed by the IKS API team (2026-11-23): the list is good
// enough. Observed on IBM Cloud: the live probes saw provisioning, deploying and deleting; the others come from IBM's
// documentation (https://cloud.ibm.com/docs/containers?topic=containers-worker-node-state-reference).
func TransitionalWorkerStates() []string {
	return []string{"provision_pending", "provisioning", "provisioned", "deploying", WorkerStateDeleting,
		"reload_pending", "reloading"}
}

// PendingOperationBlocks makes a worker with a non-empty lifecycle.pendingOperation count as transitional.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36, eu-de; every worker of one cluster listed every 15 to 30 seconds for 1.75
// hours, about 270 listings): the only value IBM set was "delete", together with desiredState "deleted", from the
// moment it accepted a removeWorker or a replaceWorker until the worker was deleting (9 seconds to about 100 seconds,
// longer while IBM's own drain of the Node had nowhere to put its pods); for a worker removed while it was still
// provisioning it stayed until the worker was deleted (2 minutes). It was never set on a steady worker, on a worker IBM
// was creating, or on the workers a resize down removed. So the flag only ever marks a worker IBM is already removing,
// and it cannot keep a steady worker transitional, which matters because a transitional worker blocks every worker
// removal of the Cluster for as long as it stays so (WorkerStuckAfter only reports). Default true; fallback: false,
// should IBM ever keep it set on a steady worker.
const PendingOperationBlocks = true

// IsWorkerReady reports whether a worker counts as ready capacity: deployed, with a health in ReadyWorkerHealthStates.
// Confirmed by the IKS API team (2026-11-23): deployed and normal is a good enough estimate (see
// ReadyWorkerHealthStates); observed on IBM Cloud: the live probes saw deployed and normal.
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
func IsWorkerReady(w kubernetesservice.Worker) bool {
	return w.ActualState == WorkerStateDeployed && slices.Contains(ReadyWorkerHealthStates(), w.HealthState)
}

// IsWorkerTransitional reports whether IBM is still changing a worker: its actualState is in TransitionalWorkerStates,
// or, while PendingOperationBlocks is true, it has a pending operation. A deleted worker is never transitional.
// Confirmed by the IKS API team (2026-11-23) for the states (see TransitionalWorkerStates). Observed on IBM Cloud
// 2026-11-26 for the pending-operation rule (see PendingOperationBlocks for what was seen, its default and its
// fallback).
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
func IsWorkerTransitional(w kubernetesservice.Worker) bool {
	if w.ActualState == WorkerStateDeleted {
		return false
	}
	return slices.Contains(TransitionalWorkerStates(), w.ActualState) || (PendingOperationBlocks && w.PendingOperation != "")
}

// DisruptionSettleDelay is how long after the newest lastDisruptionTime of the Cluster's pools no pool starts another
// worker removal (CheckDisruption rule 2): IBM's worker list shows a replacement or a resize only after a lag.
// Observed on IBM Cloud 2026-11-26 (IKS 1.36, eu-de, a quiet account): IBM listed the new workers of a resize up in the
// same second as its 202, a worker removed by name with pendingOperation "delete" at once, and a replace's
// replacement in the same listing as the deleted worker it replaced, about 1.5 minutes after the call; every worker
// operation finished within 6 minutes. Not yet verified against IBM Cloud: timings at scale and during an IBM
// disruption, which can take hours (confirmed by the IKS API team, 2026-11-23); default 3 minutes; fallback: longer.
const DisruptionSettleDelay = 3 * time.Minute

// WorkerStuckAfter is how long IBM may change a worker, or leave a removal call without effect, before CAPIBM reports
// it as WorkerOperationStuck: in CheckDisruption's WaitingForSettledCluster message for a worker that is still
// transitional, and on the flow's condition for a removal IBM has not finished. It is a report only and never changes
// what CAPIBM does: a transitional worker keeps blocking worker removals, and a removal keeps waiting for IBM.
// Confirmed by the IKS API team (2026-11-23): during a large IBM disruption a worker operation can take several hours,
// but a worker that is not in a definitive failed state recovers on its own, because IBM retries pending workers
// without end; only a definitive failed state (provision_failed, deploy_failed, which TransitionalWorkerStates leaves
// out) is terminal. Observed on IBM Cloud 2026-11-16, IKS 1.36 in eu-de: one replace took about 5.7 minutes from
// the call to a deployed replacement, and on 2026-11-26, IKS 1.36 in eu-de, about 5.9 minutes to a Ready one, so 60
// minutes is well past a normal operation.
const WorkerStuckAfter = 60 * time.Minute

// ReplacementNotCreatedAfter is how long after the IBM call a replaced worker's zone may stay below its size before
// DecideDisruptionStep reports ReplacementNotCreated (auto-rebalance off, or no capacity in the zone). It is a report
// only: the replace keeps waiting for its replacement. Confirmed by the IKS API team (2026-11-23): IBM retries a worker
// that is not in a definitive failed state until it recovers, which during a large disruption can take hours (see
// WorkerStuckAfter). Observed on IBM Cloud 2026-11-16, IKS 1.36 in eu-de: IBM listed the replacement about 1.7
// minutes after the call, for a Node IBM drained itself; on 2026-11-26, IKS 1.36 in eu-de, about 1.5 minutes after it.
const ReplacementNotCreatedAfter = 30 * time.Minute

// ExcludeFromLoadBalancersDuringDrain makes the drain add node.kubernetes.io/exclude-from-external-load-balancers to
// every Node it cordons (drain.CordonOptions.ExcludeFromLoadBalancers), because a cordon alone does not take a Node out
// of cloud load balancer pools. The label is set with the cordon, before the first eviction, so the load balancers
// drain the Node while its pods are evicted. Observed on IBM Cloud 2026-11-26, IKS 1.36 in eu-de: the VPC load
// balancers of a LoadBalancer Service and of IBM's ingress dropped a Node labelled
// node.kubernetes.io/exclude-from-external-load-balancers within about 1.5 minutes and added it back within about 2
// minutes of removing the label; a cordon alone left the Node in both until the Node object was deleted.
const ExcludeFromLoadBalancersDuringDrain = true

// Pool and worker states.

// ProviderID returns the Node spec.providerID of an IBM worker: ibm://<account>///<clusterID>/<workerID>.
// Observed on IBM Cloud: on IKS and on ROKS the derivation from getWorkers, with the account from the cluster CRN,
// equals Node.spec.providerID exactly. The account comes from the cluster CRN, never from process-wide credentials,
// so that per-cluster credentials would need no change here.
//
// Parameters:
//   - accountID: the account segment of the cluster CRN.
//   - clusterID: the IBM cluster ID.
//   - workerID: the worker ID from ListWorkers.
func ProviderID(accountID, clusterID, workerID string) string {
	return "ibm://" + accountID + "///" + clusterID + "/" + workerID
}

// AllowZeroReplicaPools allows MachinePool replicas 0, a pool without workers. Observed on IBM Cloud 2026-11-26 (IKS
// 1.36, eu-de): IBM resized the default pool of a cluster to 0 while another pool kept a worker (it removed the
// workers one after the other and kept listing the pool, with size 0 and autobalanceEnabled on), and refused the same
// for the last pool with workers with E1437, as it refused removing that pool: the cluster minimum is counted over the
// whole cluster. removeWorker applied no minimum and removed the cluster's last worker, which CheckDisruption's
// capacity rule prevents. Not yet verified against IBM Cloud: whether createWorkerPool accepts 0 workers per zone,
// which replicas 0 on a new pool would ask for; a MachinePool that could shrink to 0 but not be created with 0 would
// behave differently for the same spec, so the setting waits for that check. Default false (ZeroReplicasNotSupported);
// fallback: true behind the cluster minimum guard once the create is verified.
const AllowZeroReplicaPools = false

// PoolNameReleasedStates returns the pool lifecycle.actualState values of a pool IBM is removing or has removed: a pool
// listed in such a state is no live pool, and its name is not free while IBM lists it (409 E0d39, reason
// PoolNameBeingReleased). Observed on IBM Cloud 2026-11-26, IKS 1.36 in eu-de: after removeWorkerPool IBM listed the
// pool with desiredState deleted and actualState deleting and refused its name with 409 E0d39 for about 35 seconds
// (its only worker was still provisioning; with deployed workers expect at least their deletion, about 50 seconds);
// once the pool reached deleted, getWorkerPools no longer listed it and a create of the same name succeeded at once
// (getWorkerPool by ID still answers the deleted record).
func PoolNameReleasedStates() []string {
	return []string{"deleting", "deleted"}
}

// WorkerHasNewerFixPack reports whether IBM offers a worker another fix pack of its minor: kubeVersion.target is set
// and differs from kubeVersion.actual within the same minor, so a replace with update=true would install it
// (PatchAvailable). A worker without an actual version (still provisioning), with a version that does not parse, or
// with a target on another minor has none here: a minor behind the control plane is decided from the control plane's
// minor (MinorBehind). Observed on IBM Cloud 2026-11-27 (eu-de, IKS 1.36 workers under a 1.37 control plane): on a
// worker below the control plane's minor, target names the control plane's minor with IBM's newest worker fix pack
// (1.37.1_1521 on workers of 1.36.5_1540, not the control plane's own 1.37.1_1517 and not a fix pack of the worker's
// minor), while desired and actual keep the worker's version, and target moved only in the listing that showed the
// control plane update deployed, not while it was requested or ran; such a worker is MinorBehind, never PatchAvailable.
// Not yet verified against IBM Cloud: the live probes showed kubeVersion{desired, actual, target} with target equal to
// actual on steady workers, and worker fix packs independent of the control plane's; how target moves when IBM
// publishes a fix pack is open; fallback: compare actual with the newest fix pack of getVersions.
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
func WorkerHasNewerFixPack(w kubernetesservice.Worker) bool {
	if w.KubeVersionActual == "" || w.KubeVersionTarget == "" {
		return false
	}
	actual, err := ibmversion.Parse(w.KubeVersionActual)
	if err != nil {
		return false
	}
	target, err := ibmversion.Parse(w.KubeVersionTarget)
	if err != nil || target.MinorVersion() != actual.MinorVersion() {
		return false
	}
	order, err := target.CompareFixPack(actual)
	return err == nil && order != 0
}

// PoolOperation is a change to an IBM worker pool that the cluster state may forbid (PoolMutationAllowed).
// Confirmed by the IKS API team (2026-11-23, see PoolMutationAllowed).
type PoolOperation string

const (
	// PoolOperationCreate creates a pool. Confirmed by the IKS API team (see PoolMutationAllowed).
	PoolOperationCreate PoolOperation = "Create"
	// PoolOperationGrow resizes a pool up. Confirmed by the IKS API team (see PoolMutationAllowed).
	PoolOperationGrow PoolOperation = "Grow"
	// PoolOperationShrink resizes a pool down. Confirmed by the IKS API team (see PoolMutationAllowed).
	PoolOperationShrink PoolOperation = "Shrink"
	// PoolOperationReplace replaces a worker. Confirmed by the IKS API team (see PoolMutationAllowed).
	PoolOperationReplace PoolOperation = "Replace"
	// PoolOperationRemove removes a pool. Confirmed by the IKS API team (see PoolMutationAllowed).
	PoolOperationRemove PoolOperation = "Remove"
	// PoolOperationSetOperatingSystem sets the operating system of a pool (setWorkerPoolOperatingSystem). It is a worker
	// operation like the others: IBM applies it to the pool's new and replaced workers. Confirmed by the IKS API team (see
	// PoolMutationAllowed).
	PoolOperationSetOperatingSystem PoolOperation = "SetOperatingSystem"
)

// The cluster states that limit pool mutations and control plane updates. IBM documents them
// (https://cloud.ibm.com/docs/containers?topic=containers-cluster-states-reference); none was observed in the live
// probes.
const (
	// clusterStateUnavailable blocks control plane updates (VersionUpdateBlockedStates) but no pool mutation.
	// Confirmed by the IKS API team (2026-11-23): worker operations are safe in it, although IBM's documentation
	// says that "actions like resizing a worker pool are temporarily unavailable" then.
	clusterStateUnavailable = "unavailable"
	// clusterStateScaledDown blocks every pool mutation. Confirmed by the IKS API team (2026-11-23): worker operations
	// are not safe while the cluster is scaled down. IBM's documentation (containers-cluster-states-reference): the
	// control plane is scaled to zero while etcd is restored from a backup.
	clusterStateScaledDown = "scaled_down"
	// clusterStateUnsupported blocks every pool mutation. Confirmed by the IKS API team (2026-11-23): worker operations
	// are not safe on an unsupported version; IBM's documentation adds that it neither adds nor reloads workers then.
	clusterStateUnsupported = "unsupported"
)

// PoolMutationAllowed reports whether CAPIBM may send a pool operation in a cluster state: no operation in unsupported
// or scaled_down, every operation in every other state, the update and failure states and unavailable included. An
// unknown operation is never allowed. Confirmed by the IKS API team (2026-11-23): "everything is highly available",
// and worker operations are safe unless the cluster is unsupported or scaled down. In unsupported CAPIBM sends no
// worker operation at all, shrink and pool removal included: the answer names the state as not safe without
// distinguishing operations, IBM's documentation already forbids adding and reloading workers there, and the way out
// (upgrading the control plane) is the same for all of them; deleting the whole Cluster is not affected, because the
// pool deletions of a deleted Cluster leave the IBM pools to the cluster deletion. Without this gate IBM's refusal
// would be classified as an invalid configuration.
//
// Parameters:
//   - state: the IBM cluster state (IBMCloudManagedControlPlane status.state).
//   - op: the operation.
func PoolMutationAllowed(state string, op PoolOperation) bool {
	switch op {
	case PoolOperationCreate, PoolOperationGrow, PoolOperationShrink, PoolOperationReplace, PoolOperationRemove,
		PoolOperationSetOperatingSystem:
	default:
		return false
	}
	return state != clusterStateUnsupported && state != clusterStateScaledDown
}

// Scale-down.

// ScaleDownSettleResize makes a scale-down resize the pool to the size its zones hold once IBM removed the chosen
// workers by name, before it releases the disruption token (ChosenRemovalStep.Resize, scaleDown.completeChosen). IBM
// keeps the pool's size per zone on a removal by name and turns its auto-rebalance off in the victim's zone until the
// next resize or rebalance; without the resize the pool would stay unbalanced with auto-rebalance off, and a later
// replaceWorker in that zone would remove its worker without creating the replacement (ReasonAutoRebalanceDisabled
// holds the replace back meanwhile). The resize goes to a size that no zone holds more workers than, so it removes
// none: CAPIBM never relies on the order in which IBM's resize picks workers. Confirmed by the IKS API team
// (2026-11-23) for the direction: "We should not rely on magic, target removing an individual worker" (F1, F3), so
// CAPIBM removes the chosen workers by name through the per-worker delete endpoint instead of relying on the order of
// resizeWorkerPool; the behaviour this constant depends on is observed, not confirmed. Observed on IBM Cloud
// 2026-11-26 (IKS 1.36, eu-de): five removals by name each removed exactly the named worker, kept the pool's size per
// zone, turned autobalanceEnabled off for that zone only and created no replacement; the following resize to the
// size the zones held removed and added no worker in 3 of 3 runs and turned autobalanceEnabled back on in every zone;
// a replaceWorker in a zone left with autobalanceEnabled off deleted its worker and created no replacement in the 7
// minutes watched. Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1540, cx2.2x4): 7 of 7 removals by name turned
// their zone's autobalanceEnabled off by the first listing after the 204 and kept the pool's size, IBM created no
// replacement until the next resize, and 5 of 5 resizes turned autobalanceEnabled on in every zone; a resize to the
// unchanged size refilled the zones a removal had left short and removed none. Observed on IBM Cloud 2026-11-29
// (eu-de, ROKS 4.21.35_1537_openshift, bx2.4x16): the same on OpenShift, a removal by name kept the size, turned the
// zone's auto-rebalance off and got no replacement in the 10 minutes watched, and the resize to the size the zone then
// held removed none and turned it back on. One OpenShift difference: removeWorker took a 2-worker ROKS cluster below
// its minimum, while a resize to that smaller size was refused synchronously with 400 E1437 and changed nothing (a
// resize to the pool's own size refilled the zone instead). CAPIBM's capacity rule (CheckDisruption rule 3) keeps
// every removal of its own at the minimum, so this resize never goes below it; should a removal outside CAPIBM take the
// pool below it during a scale-down, IBM's E1437 holds the resize (settleRefusalMessage), and the scale-down sends it
// again at most once every DisruptionSettleDelay. false would end the scale-down once the victims are deleted and leave
// the size to the resize without victims of a later reconcile, should IBM ever lower the pool's size per zone on a
// removal by name itself.
const ScaleDownSettleResize = true

// Control plane minor update.

// UpdateRequestVersion returns the version CAPIBM sends to updateMaster for a minor IBM's upgrade path lists for the
// cluster: "1.37" for Kubernetes and "4.22_openshift" for OpenShift. Confirmed by the IKS API team (2026-11-23): the
// minor-only form is the intended one for both flavors (a full version is accepted too, but changes with every version
// IBM publishes). Observed on IBM Cloud 2026-11-17 and 2026-11-18 (IKS e2e lane): updateMaster with "1.36" updated a
// 1.35 control plane to 1.36.5_1537. A new major takes the same form: "5.0_openshift" moves an OpenShift 4.22 control
// plane to 5.0. Confirmed by the IKS API team (2026-11-28): "you can just upgrade to 5.0 with an upgrade request to
// 5.0_openshift". IBM's refusal of any request is still reported with its code (VersionUpdateCallOutcome). An unknown
// distribution returns "", which kubernetesservice.UpdateControlPlaneVersion rejects before sending anything.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - minor: the minor to update to, one that IBM's upgrade path lists for the cluster (DecideControlPlaneAction rows 7
//     and 8).
func UpdateRequestVersion(d controlplanev1.Distribution, minor ibmversion.Minor) string {
	return ibmMinorVersion(d, minor)
}

// openShiftFiveZeroPlace is the place of OpenShift 5.0 in IBM's order of OpenShift minors, counted in OpenShift 4
// minors: 23, the place of 4.23, one minor above 4.22. Confirmed by the IKS API team (2026-11-28): "5.0 is basically
// equivalent to 4.23" and "5.0 is 1 version away from 4.22, just like 4.23 is". IBM placed 5.0 against 4.22; how IBM
// counts between 5.0 and 4.23, or a later OpenShift 4 minor, is CAPIBM's default (MinorsApart).
const openShiftFiveZeroPlace = 23

// MinorsApart returns how many minors IBM counts from the minor from up to the minor to of distribution d, negative
// when to is below from. It is the count of IBM's worker skew rule (controlPlaneMaxWorkerSkew: workers may run at most
// 2 minors below the control plane on IKS and 1 on ROKS), so it decides which workers block a control plane update.
//
// Within one major it is the difference of the minors. Across OpenShift's major, 5.0 takes the place of 4.23
// (openShiftFiveZeroPlace), one minor above 4.22, and 5.y stands y minors above 5.0, as within any major; the count is
// the difference of the two places (openShiftMinorPlace). Confirmed by the IKS API team (2026-11-28): "5.0 is 1 version
// away from 4.22, just like 4.23 is" and "yes 4.22 workers work with 5.0". So 4.22 -> 5.0 is 1 minor, and workers on
// 4.22 may stay under a 5.0 control plane (ROKS allows 1); 4.22 -> 5.1 is 2, so they block an update from 5.0 to 5.1;
// and an older OpenShift 4 minor counts on from 4.22 (4.21 -> 5.0 is 2).
//
// Not yet verified against IBM Cloud: the count between an OpenShift 4 minor from 4.23 on and an OpenShift 5 minor
// (IBM placed 5.0 against 4.22 only, and no OpenShift 5 is generally available as of 2026-11-28). Default: the same
// places, so 4.23 and 5.0 stand at the same place (4.23 -> 5.0 is 0, 4.23 -> 5.1 is 1), and a 4.24 would stand where
// 5.1 does. Fallback: IBM refuses an update this count lets through, VersionUpdateCallOutcome reports IBM's code, and
// CAPIBM never forces it; an update this count holds that IBM would take waits only until the workers run the control
// plane's minor, which the BlockedByWorkerSkew message names. The first ROKS lane on OpenShift 5 can observe it.
//
// ok is false for two minors of different majors when IBM has not said where one of the majors stands: every
// Kubernetes major but 1 (IKS has only 1.x), every OpenShift major but 4 and 5. CAPIBM does not guess a count across
// such a major; a caller falls back to a rule that needs no count (workerMinorSkewed, belowInIBMOrder). It is pure.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - from: the lower minor, for example a worker's.
//   - to: the higher minor, for example the minor a control plane update moves to.
func MinorsApart(d controlplanev1.Distribution, from, to ibmversion.Minor) (int, bool) {
	if from.Major == to.Major {
		return to.Minor - from.Minor, true
	}
	fromPlace, fromOK := openShiftMinorPlace(d, from)
	toPlace, toOK := openShiftMinorPlace(d, to)
	if !fromOK || !toOK {
		return 0, false
	}
	return toPlace - fromPlace, true
}

// openShiftMinorPlace returns the place of an OpenShift minor in IBM's order of OpenShift minors, counted in OpenShift
// 4 minors: 4.y stands at y, 5.y at openShiftFiveZeroPlace + y. Confirmed by the IKS API team (2026-11-28) for a count
// between an OpenShift 4 minor up to 4.22 and an OpenShift 5 minor (see MinorsApart).
// Not yet verified against IBM Cloud for a count between 4.23, or a later OpenShift 4 minor, and an OpenShift 5 minor;
// default and fallback as MinorsApart names them. ok is false for another distribution and for any other major, whose
// place IBM has not given.
//
// Parameters:
//   - d: the control plane's spec.distribution.
//   - minor: the minor to place.
func openShiftMinorPlace(d controlplanev1.Distribution, minor ibmversion.Minor) (int, bool) {
	if d != controlplanev1.DistributionOpenShift {
		return 0, false
	}
	switch minor.Major {
	case 4:
		return minor.Minor, true
	case 5:
		return openShiftFiveZeroPlace + minor.Minor, true
	default:
		return 0, false
	}
}

// VersionUpdatePendingGrace is how long after an updateMaster request, or after IBM took it, CAPIBM trusts no answer
// that shows the update neither pending nor done: it sends no second request, and it does not judge a request IBM took
// as failed (UpgradePending). Confirmed by the IKS API team (2026-11-23): updateMaster sets targetVersion and
// "<actual> --> <desired> (pending)" before it returns, so an accepted request is visible at once and the grace guards
// a case that should not happen. It is kept as a safety net that costs nothing on the normal path: a read that IBM
// serves from a lagging replica, or a POST that timed out on CAPIBM's side but is still being handled at IBM, must
// neither make CAPIBM send the update twice nor make it report a failed update that only IBM support could clear.
// Observed on IBM Cloud (IKS e2e lane, 2026-11-17): IBM showed the pending update within seconds of the request. The
// 5 minutes are CAPIBM's choice.
const VersionUpdatePendingGrace = 5 * time.Minute

// versionUpdateFailedState is the state token of a failed control plane update. Not yet verified against IBM Cloud: IBM
// documents the cluster state "Update failed" ("IBM is notified; if it persists beyond one day, open a support case"),
// and the IKS API team could not say which state a failed update is reported as (answer of 2026-11-23); default
// "update_failed" in the cluster state or in masterState (IsVersionUpdateFailed); fallback: add the token once one is
// seen. A failed update cannot be produced on purpose: observed on IBM Cloud 2026-11-29 (eu-de, IKS
// cx2.2x4/1.36.5_1537), once IBM had accepted an update to the next minor (targetVersion moved to its patch at once),
// updateMaster to the running minor and to the same minor again were each answered 409 E0118 and changed nothing,
// refreshMaster was accepted and left the update in place, and a createCA was accepted and run together with the
// update as one control plane operation of 41.5 minutes, which ended on the new minor; IBM's published API and CLI have
// no cancel, abort or rollback of a control plane update. targetVersion moved only with the accepted update, and no
// refusal changed it.
const versionUpdateFailedState = "update_failed"

// IsVersionUpdateFailed reports whether IBM reports a failed control plane update, and names the field and value that
// say so for the message. Confirmed by the IKS API team (2026-11-23): a failed control plane update cannot be fixed
// without IBM, and CAPIBM must not request it again. Not yet verified against IBM Cloud: which state IBM reports it as;
// the detection is therefore broad: the cluster state or masterState is update_failed (versionUpdateFailedState, case
// and spelling as IBM documents it), or masterState is deploy_failed, IBM's state for a control plane that cannot be
// deployed. IBM's documentation also says that a failed update may return the control plane to deployed on the previous
// version; that case shows no state, and DecideControlPlaneAction detects it from a request IBM took
// (status.versionUpdateRequest.acceptedTime) and a control plane that is back on the old minor.
// DecideControlPlaneAction reports a failure IBM shows as UpgradeFailed only while the control plane is not on
// spec.version; on spec.version (a failed patch IBM applied, for example) VersionUpToDate stays True and its message
// names the failure, since no update of CAPIBM's can be affected. While it is true, DecideControlPlaneAction does not
// take IBM's pending markers (IsVersionUpdatePending) for an update in progress: IBM may keep them after a failure, and
// CAPIBM would wait for an update that does not run. nil is not failed.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsVersionUpdateFailed(c *kubernetesservice.Cluster) (string, bool) {
	switch {
	case c == nil:
		return "", false
	case strings.EqualFold(c.State, versionUpdateFailedState):
		return "cluster state " + c.State, true
	case strings.EqualFold(c.ControlPlaneState, versionUpdateFailedState), strings.EqualFold(c.ControlPlaneState, "deploy_failed"):
		return "masterState " + c.ControlPlaneState, true
	default:
		return "", false
	}
}

// versionUpdateCanceledStates are the spellings of the state of a control plane update that IBM canceled.
// Confirmed by the IKS API team (2026-11-23): it means that the user must intervene first, because of badly behaving
// admission webhooks or, on OpenShift, ClusterOperators with Upgradeable=False; the answer spells it "Update_cancelled".
// Not yet verified against IBM Cloud: the token itself; IBM's documentation names the state "Update canceled", so both
// the American and the British spelling are matched, in the cluster state and in masterState (IsVersionUpdateCanceled),
// without regard to case. A customer cannot cancel an update to produce it: IBM's published API and CLI have no
// cancel, and IBM answered every further updateMaster with 409 E0118 while one it had accepted was pending (observed
// on IBM Cloud 2026-11-29, eu-de, IKS cx2.2x4/1.36.5_1537), so only IBM cancels an update.
var versionUpdateCanceledStates = []string{"update_canceled", "update_cancelled"}

// IsVersionUpdateCanceled reports whether IBM reports a canceled control plane update (versionUpdateCanceledStates) in
// the cluster state or in masterState, and names the field and value for the message. Confirmed by the IKS API team
// (see versionUpdateCanceledStates). While it is true, DecideControlPlaneAction does not take IBM's pending markers
// (IsVersionUpdatePending) for an update in progress: IBM may keep them after a cancellation (they show while its
// desired version differs from the running one), and CAPIBM would otherwise never send the canceled update again.
// nil is not canceled.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func IsVersionUpdateCanceled(c *kubernetesservice.Cluster) (string, bool) {
	if c == nil {
		return "", false
	}
	for _, canceled := range versionUpdateCanceledStates {
		switch {
		case strings.EqualFold(c.State, canceled):
			return "cluster state " + c.State, true
		case strings.EqualFold(c.ControlPlaneState, canceled):
			return "masterState " + c.ControlPlaneState, true
		}
	}
	return "", false
}

// VersionUpdateResendAfter is how long after an updateMaster request that IBM refused with HTTP 403 (a missing role) or
// canceled (IsVersionUpdateCanceled) CAPIBM sends it again, so that a role granted or a webhook fixed later takes
// effect without a spec change, while IBM is asked at most once an hour. Confirmed by the IKS API team (2026-11-23): a
// canceled update needs the user's intervention first, so a resend in a tight loop would only be canceled again. A
// request IBM took and whose update failed is never sent again (IsVersionUpdateFailed). The hour is CAPIBM's choice; it
// replaces the earlier backoff of 1 to 24 hours, which retried failed updates too.
const VersionUpdateResendAfter = time.Hour

// ControlPlaneAcceptsUpdate reports whether IBM takes an updateMaster request in the control plane's lifecycle state:
// not while IBM refreshes the control plane (masterState "updating", controlPlaneStateRefreshing) or still deploys it
// ("deploying"). In practice row 5 of DecideControlPlaneAction (BlockedByClusterState) sees only "deploying": a refresh
// is decided earlier, by row 4 (BlockedByCARotation) during a CA rotation step and by row 1 (UpgradePending) otherwise,
// since IsVersionUpdatePending counts masterState "updating" outside a CA step; CAPIBM requests the update once IBM
// reports another state. Observed on IBM Cloud 2026-11-26 (IKS 1.36 in eu-de): while IBM refreshed the control plane
// (masterState "updating", "Refresh in progress."), updateMaster answered 400 Ef9cc "The cluster could not be updated.
// The master must be in the deployed state to perform and update.", while the cluster state stayed normal. "deploying"
// is the control plane IBM is creating, which no update can target. Every other masterState accepts, and so does one
// IBM does not report ("", never seen on IBM Cloud): IBM's Ef9cc for a state it refuses, which CAPIBM classifies as a
// Held answer, still holds the request then.
// A canceled update (update_canceled) needs the cluster's owner to fix its cause, badly behaving webhooks or
// ClusterOperators with Upgradeable=False on ROKS (Confirmed by the IKS API team, 2026-11-23), and the update is then
// requested again, so holding it here would hold it for good. nil does not accept.
//
// Parameters:
//   - c: the cluster as GetCluster returned it.
func ControlPlaneAcceptsUpdate(c *kubernetesservice.Cluster) bool {
	return c != nil && c.ControlPlaneState != controlPlaneStateRefreshing && c.ControlPlaneState != controlPlaneStateDeploying
}

// controlPlaneStateDeploying is the masterState of a control plane IBM is still creating. Observed on IBM Cloud: the
// masterState of the IKS and ROKS clusters the probes created, until the control plane was deployed (testdata
// *-getCluster-deploying.json).
const controlPlaneStateDeploying = "deploying"

// Outbound traffic protection, day 2: the change CAPIBM sends when spec.outboundTrafficProtection and IBM's value
// differ (POST /network/v2/outbound-traffic-protection, kubernetesservice.SetOutboundTrafficProtection), and how it
// confirms it. The live evidence is the egress step of the local live harness, which disabled the protection of its
// own test clusters with this call: 13 disable-outbound-protection requests from 2026-11-17 to 2026-11-26 in eu-de (IKS
// 1.35 and 1.36 e2e clusters, the IKS management clusters of the in-VPC lane, two smoke clusters), each sent with the
// X-Auth-Resource-Group header of the cluster's resource group, as CAPIBM sends it, and each confirmed by polling
// getCluster every 20 seconds. No enable-outbound-protection request has been observed yet.

// OutboundTrafficProtectionConfirmPoll is how often CAPIBM reads the cluster while it waits for IBM to apply a change it
// asked for. Observed on IBM Cloud (the harness requests above): IBM answered the first request with 202 every time and
// reported "disabled" at the first read, 21 to 24 seconds after the request, so a one-minute poll confirms a change at
// its first read.
const OutboundTrafficProtectionConfirmPoll = time.Minute

// OutboundTrafficProtectionConfirmWindow is how long after IBM accepted a change CAPIBM waits for IBM to report it
// before it asks again. Observed on IBM Cloud: 21 to 24 seconds (see OutboundTrafficProtectionConfirmPoll). Not yet
// verified against IBM Cloud: how long an enable takes, and how long IBM takes under load; default 15 minutes, the limit
// the harness also allowed; fallback: a longer window.
const OutboundTrafficProtectionConfirmWindow = 15 * time.Minute

// OutboundTrafficProtectionRefusalHold is how long after a request IBM refused (HTTP 4xx other than 409 and 429, and
// other than the busy codes of OutboundTrafficProtectionLostAnswerBackoff) CAPIBM waits before it asks again, so that a
// role granted later, or a cluster IBM accepts the change for later, takes effect without a spec change, and a refusal
// is never repeated in a tight loop. Not yet verified against IBM Cloud: which answers IBM refuses a change with (its
// spec documents 400, 401 and 404; the harness saw none); default one hour, as for a control plane update IBM refused
// with 403; fallback: a different hold.
const OutboundTrafficProtectionRefusalHold = time.Hour

// OutboundTrafficProtectionLostAnswerBackoff returns how long after a request whose answer was lost (no answer, 429 or
// 5xx) CAPIBM waits, reading the cluster at every poll meanwhile, before it asks again: 1 minute after the first such
// request, doubling with every further one, at most OutboundTrafficProtectionConfirmWindow. IBM may have taken a request
// whose answer was lost (observed on IBM Cloud 2026-11-17 for another IBM API: a Cloud Object Storage DELETE answered
// 504 was carried out), and IBM showed an accepted change within about 25 seconds (see
// OutboundTrafficProtectionConfirmPoll), so the first read after a minute usually settles whether the request arrived,
// and a request is never sent twice in a row without a look at the cluster between. Not yet verified against IBM Cloud:
// a lost answer of this operation; default as described; fallback: a longer first wait.
// The same wait paces a request IBM answered as busy (HTTP 409, or the codes E27fd and Ef9cc, which IBM gave updateMaster
// during a CA rotation step and while it refreshed the control plane, observed on IBM Cloud 2026-11-26): IBM took
// nothing then.
// Not yet verified against IBM Cloud: whether IBM answers this operation so while the cluster is busy (its spec
// documents 202, 400, 401, 404 and 500); default: such an answer is WaitingForCluster and the request is sent again after
// this wait; fallback: if IBM refuses the change with another code while busy, that refusal is held for
// OutboundTrafficProtectionRefusalHold like any other.
//
// Parameters:
//   - attempts: status.outboundTrafficProtectionChange.attempts of the request whose answer was lost (1 or more).
func OutboundTrafficProtectionLostAnswerBackoff(attempts int32) time.Duration {
	backoff := time.Minute
	for i := int32(1); i < attempts && backoff < OutboundTrafficProtectionConfirmWindow; i++ {
		backoff *= 2
	}
	return min(backoff, OutboundTrafficProtectionConfirmWindow)
}

// OutboundTrafficProtectionChangeBlocker returns why CAPIBM sends no outbound traffic protection change for the cluster
// now, as the end of a sentence ("CAPIBM changes the protection once ..."), or "" when it may: IBM reports the control
// plane deployed (lifecycle.masterState "deployed"), the cluster state normal, warning or critical, no control plane
// update pending or running (IsVersionUpdatePending) and no step of a CA rotation running (IsCARotationInProgress).
// Observed on IBM Cloud (the harness requests above): IBM accepted the change with masterState deployed in the cluster
// states deployed (7 requests) and normal (6 requests). Confirmed by the IKS API team (2026-11-28): the cluster states
// warning and critical do not prohibit state transitions, so a cluster in either (IBM documents them as the
// availability of the workers or the control plane) can still change its protection.
// Not yet verified against IBM Cloud: a change during a control plane update or a step of a CA rotation (default: held,
// because IBM refreshes the control plane then and a held change only waits; fallback: allow it). The create states
// deployed and pending are held too: the create request carries the value, so a change is needed only when the spec
// changed during the create, and it waits for normal.
//
// Parameters:
//   - c: the cluster as GetCluster returned it; nil gives a reason.
func OutboundTrafficProtectionChangeBlocker(c *kubernetesservice.Cluster) string {
	switch {
	case c == nil:
		return "CAPIBM has read the IBM cluster"
	case c.ControlPlaneState != controlPlaneStateDeployed:
		return fmt.Sprintf("IBM reports the control plane deployed (masterState is %s)", cpToken(c.ControlPlaneState))
	case c.State != ibmStateNormal && c.State != ibmStateWarning && c.State != ibmStateCritical:
		return fmt.Sprintf("IBM reports the cluster normal, warning or critical (state is %s)", cpToken(c.State))
	case IsCARotationInProgress(c.CARotationStatus):
		return fmt.Sprintf("IBM has finished the step of the CA rotation it works on (%s)", strings.TrimSpace(c.CARotationStatus))
	case IsVersionUpdatePending(c):
		return "IBM has finished the control plane update that is pending or running"
	default:
		return ""
	}
}

// VersionUpdateBlockedStates returns the cluster states in which CAPIBM sends no updateMaster (BlockedByClusterState).
// unsupported and update_canceled are not in it: in both IBM says the control plane must be updated (update_canceled is
// reported first, see IsVersionUpdateCanceled), and the failure states of IsVersionUpdateFailed are decided before it.
// Confirmed by the IKS API team (2026-11-23): updateMaster may also be sent in scaled_down, which is therefore not in
// it. Confirmed by the IKS API team (2026-11-28): the cluster states warning and critical do not prohibit state
// transitions, so neither is in it (critical was, after IBM's documentation, until then); warning and critical tell
// the health of the workers and the control plane, not a step of IBM's. Not yet verified against IBM Cloud: the other
// states, taken from IBM's documentation (https://cloud.ibm.com/docs/containers?topic=containers-cluster-states-reference);
// fallback: adjust the list.
func VersionUpdateBlockedStates() []string {
	return []string{"requested", "deploying", clusterStateUpdating, clusterStateUnavailable, "deleting", "deleted",
		"aborted", "delete_failed", "deploy_failed", "create_failed"}
}

// Worker rollouts.

// IBMReplaceDrainForcesAfter is how long IBM's own drain on replaceWorker honours PodDisruptionBudgets before it stops
// the remaining pods. Observed on IBM Cloud: on IKS 1.36 IBM evicted what the budgets allowed, then killed the
// protected pods about 62 seconds after the call. Confirmed by the IKS API team (2026-11-23): do not rely on IBM's
// drain, drain first. Informational only, for messages and documentation: CAPIBM drains before every replace and never
// relies on IBM's drain.
const IBMReplaceDrainForcesAfter = 60 * time.Second

// ReplaceWithUpdateLandsOnControlPlaneMinor records what IBM installs on a worker that replaceWorker replaces with
// update=true: a version of the control plane's minor, whatever minor the worker ran. CAPIBM sends every replace with
// update=true (a worker due under the Automatic policy, for its minor, a fix pack, a change of the pool's operating
// system or a CA rotation, and a worker due for spec.rollout.after, the only trigger under the Manual policy), so every
// replace brings a worker below the control plane's minor onto it, and a rollout of a lagging pool converges after one
// replace per worker (WorkerUpdateDecision.MovesToControlPlaneMinor). No replace of CAPIBM's keeps a worker's version:
// under Manual, CAPIBM replaces no worker on its own, so nothing needs to.
// Confirmed by the IKS API team (2026-11-27): "Update=true ALWAYS lands on the same minor as the control-plane".
// Not yet verified against IBM Cloud: which fix pack of that minor it installs; default: the newest worker fix pack of
// the control plane's minor (IBM's CLI reference of `ibmcloud ks worker replace --update`: the same major and minor
// version as the control plane and the latest patch), which is the kubeVersion.target IBM shows on a worker below the
// control plane's minor (WorkerHasNewerFixPack); fallback: none needed, CAPIBM reads the installed version from the
// next listing and reports a fix pack IBM still offers as PatchAvailable.
const ReplaceWithUpdateLandsOnControlPlaneMinor = true

// ResizeAddsWorkersOnControlPlaneMinor records which version IBM gives a worker that resizeWorkerPool adds while the
// pool's workers run a minor below the control plane's: the control plane's minor. A pool that the Manual policy keeps
// on its minor therefore becomes mixed when it grows (a larger MachinePool): the Manual policy holds the workers the
// pool has, not the ones IBM adds. The surge path of a rolling update asks for a growth (SurgeSupported), which lands
// where a replace with update=true does; a growth of the MachinePool does too. CAPIBM
// reports such a pool (WorkersUpToDate MinorUpdateAvailable says that it runs several minors, and why) and never
// "fixes" it: it neither replaces the new workers back nor holds the growth. It is also why a surge (SurgeSupported)
// lands where a replace with update=true does, on the control plane's minor. Observed on IBM Cloud 2026-11-27 (eu-de,
// IKS 1.36 workers under a 1.37 control plane): resizeWorkerPool from 2 to 3 workers created the new worker with
// kubeVersion desired = target = 1.37.1_1521 in its first listing, 2 seconds after IBM's 202, and it deployed with
// actual 1.37.1_1521 and a v1.37.1 kubelet, while the two older workers kept 1.36.5_1540; IBM's pool has no version
// field.
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4, a pool of 1.36.5_1540 workers under a 1.37.1_1517 control plane
// during a CA rotation): the same, the resize's worker had desired = target = 1.37.1_1521 from its first listing and was
// deployed and its v1.37.1 Node Ready 4.2 minutes after the 202.
// Not yet verified against IBM Cloud: the same on OpenShift and for a pool two minors behind; default: true; fallback:
// false only drops the explanation from the message (no decision reads it).
const ResizeAddsWorkersOnControlPlaneMinor = true

// SurgeSupported switches the surge path of a pool's rolling update (spec.rollout.strategy with maxSurge above 0) on:
// a surge cycle grows IBM's pool by maxSurge workers per zone (resizeWorkerPool), waits until the new workers are
// available, drains and removes the due workers by name (removeWorker), never by IBM's resize order, and resizes the
// pool back to the size its zones hold, which removes no worker and turns IBM's auto-rebalance back on
// (ScaleDownSettleResize). Confirmed by the IKS API team (2026-11-23) for the direction: "We should not rely on
// magic, target removing an individual worker" (F1, F3), so every removal names its worker. Observed on IBM Cloud
// 2026-11-26 (eu-de, IKS 1.36, cx2.2x4): the sequence run by hand (grow by one per zone, about 4.3 minutes until the new
// workers were deployed, normal and their Nodes Ready; drain and remove the two old workers by name, 42 to 51 seconds
// each; resize back) left exactly the two new workers and changed nothing afterwards; 3 of 3 resizes to the size the
// zones held removed nothing and turned autobalanceEnabled on in every zone; a resize to 1 per zone with
// autobalanceEnabled off in an empty zone turned it on and IBM added a worker to that zone at once (the refill a cycle
// with maxUnavailable extras relies on). Observed on IBM Cloud 2026-11-27 (eu-de, IKS 1.36 workers under a 1.37 control
// plane): a growth creates its workers on the control plane's minor (ResizeAddsWorkersOnControlPlaneMinor), as a
// replacement with update=true does. Confirmed by the IKS API team (2026-11-28) for G5: a replacement may take the
// cluster below its minimum, which only the in-place path does; a surge never takes the pool's available workers below
// the desired workers minus maxUnavailable, less the workers that never joined the cluster as a Node and that a CA
// rotation replaces (surgeAvailabilityFloor: they never held capacity).
//
// The live probes of round 3 settled the rest. Observed on IBM Cloud 2026-11-29 (eu-de, cx2.2x4/IKS 1.36.5_1540, a
// pool of 1 worker per zone in three zones):
//   - a resize from 1 to 2 per zone answered 202 and IBM listed one new worker in every zone within 1.1 seconds; the
//     three were deployed after 3 min 39 s to 3 min 56 s and their Nodes Ready after at most 4 min 12 s;
//   - a resize while removals by name had left zones short with auto-rebalance off, also to the unchanged size, turned
//     auto-rebalance on in every zone and added exactly one worker to each short zone, nothing to a full one, and
//     removed none;
//   - the resize back of a cycle with maxUnavailable extras (to 1 per zone while the zones held 1, 0 and 1, every zone
//     with auto-rebalance off) added one worker to the empty zone only and removed none in the 49 minutes watched;
//   - a removal by name of a worker a minute after IBM first listed it deployed answered 204 and the worker was deleted
//     28.6 seconds later;
//   - a resize beyond the free addresses of a zone's subnet answered 202; IBM listed the new worker in that zone and kept
//     it provision_pending, retried it about every 92 seconds and never failed it (lifecycle.messageDetails "The subnet
//     ... has no available IPv4 addresses."), and the cluster stayed normal: such a cycle is never SurgeRefused nor
//     SurgeWorkerFailed, it is given back as SurgeWorkerStuck at SurgeReadyDeadline with IBM's message and its details
//     (Worker.MessageDetails), and the Surging message names such a worker from DisruptionSettleDelay after the resize on;
//     IBM took an address freed meanwhile at its next attempt by itself.
//
// Observed on IBM Cloud 2026-11-29 (eu-de, ROKS 4.21.35_1537_openshift, bx2.4x16): the same sequence on OpenShift (a
// resize from 2 to 3, the old worker drained and removed by name, the resize back to 2) removed none afterwards and
// turned auto-rebalance back on; removeWorker kept the size per zone, turned the zone's auto-rebalance off and got no
// replacement in 10 minutes. Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537 and, after its update,
// 1.37.1_1517): resizes and removals by name were taken during every step of a CA rotation (SurgeDuringCARotation).
// Not yet verified against IBM Cloud, each with its default and fallback:
//   - that a growth gets IBM's newest worker fix pack of the control plane's minor when the pool's workers run an older
//     one: every probed pool already ran IBM's newest (the surge workers got it: 1.36.5_1540 on IKS, 4.21.40_1540 on
//     ROKS, and 1.37.1_1521 under a control plane a minor ahead), so a pool one fix pack behind could not be produced;
//     default yes; fallback: a surge worker that comes on an older one than the newest when the cycle began, or on
//     another operating system, is given back and the surge path holds (SurgeNotApplied, SurgeWorkerNotApplied), naming
//     the in-place setting;
//   - that IBM never leaves a zone of a growth without its new worker (every probe listed one in every zone at once);
//     default yes; fallback: a zone without its new worker SurgeReadyDeadline after the resize gives the cycle's workers
//     back (SurgeWorkerStuck, naming the zone).
//
// At run time a cycle never resizes above its base for workers IBM added after the removal (they are above the
// watermark, the cycle's own, and are removed by name in one more round, status.disruption.surge.extraRemovalRounds);
// should IBM add workers again after that round, the cycle holds before its resize back (WaitingForPoolSize, the
// disruption token released) until every zone holds the base again. No probe saw IBM add such a worker.
//
// false makes every pool whose maxSurge resolves above 0 hold with WorkersUpToDate SurgeNotSupported, which names the
// in-place setting; it never switches to the in-place path on its own.
const SurgeSupported = true

// WorkerIDOrderIsAge says that IBM's worker IDs grow with the worker's age, so that every worker of a pool with a higher
// ID than the pool's newest worker when a surge cycle began is the cycle's own (status.disruption.surge
// .newestWorkerBefore, compareWorkerIDs). IBM documents it for the order of a resize down ("IDs for workers on classic
// and VPC clusters correlate with age", worker-pool-scaledown.md:35-42). Observed on IBM Cloud 2026-11-26 (eu-de, IKS
// 1.36): the workers of a resize got IDs ...5e3 and ...68a after ...493, and a replacement ...e39 after ...b2e, each a
// fixed-width hexadecimal counter after the pool's common prefix. Observed on IBM Cloud 2026-11-29 (eu-de, IKS
// 1.36.5_1540): the IDs of 16 of 16 workers created by a create, resizes, replacements and a second pool rose with
// their creation time; the counter is shared by the cluster's pools, and workers created together are not ordered by
// zone. Read by the surge cycle's watermark. Fallback false:
// no worker counts as the cycle's own, so a zone gives back nothing of its own and a zone without a due worker keeps its
// surge worker; the cycle then holds before its resize back (WaitingForPoolSize: it never resizes the pool above its
// base, where the normal scale-down would remove a worker in its own order, nor removes a worker it cannot tell its
// own) until a person removes the workers above the base.
const WorkerIDOrderIsAge = true

// SurgeDuringCARotation says whether a surge cycle may run while the control plane's CA rotation waits for the workers
// (IBM's caCertRotationStatus ready_for_rotation): its resize and its removals by name are the worker replacements the
// rotation asks for. Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537): IBM took resizeWorkerPool
// (202) in create_in_progress, ready_for_rotation and rotating, also while it refreshed the control plane, and
// removeWorker (204) at ready_for_rotation; the new workers were deployed and normal after about 4.2 minutes, the
// removal turned the zone's auto-rebalance off, and the resize back to the size the zone held removed none and turned it
// on again. The same during a second rotation under a 1.37.1_1517 control plane. A rotate request IBM had refused with
// Effc1 was accepted once the cycle's removal of the old worker was taken, so the cycle's removals are the replacements
// the rotation counts. false would make a surge cycle wait while a rotation waits for the workers (the in-place setting,
// maxSurge 0, then replaces them); an IBM refusal of the growth is SurgeRefused, and of a removal the removal runner's
// refusal, either way.
const SurgeDuringCARotation = true

// RemoveWorkerTakesFailedWorkers says whether removeWorker removes a worker in a definitive failed state
// (provision_failed, deploy_failed), which a surge cycle's give-back sends for its own failed workers. Observed on IBM
// Cloud 2026-11-26 (eu-de, IKS 1.36) for a provisioning worker (204, deleted 2 minutes later) and for deployed workers.
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1540) for the worker a SurgeWorkerStuck give-back removes: a
// worker IBM had kept provision_pending for 30 minutes (no free subnet address) answered 204 and was deleted 46 seconds
// later. Not yet verified against IBM Cloud for a failed one: no probe could produce provision_failed or deploy_failed
// (IBM kept even the worker without an address pending). Default true: the give-back removes failed surge
// workers by name, and IBM's refusal is reported by the removal runner with IBM's code and retried as for any removal.
// Fallback false: the give-back leaves failed workers out and removes the cycle's other workers; the failed worker then
// keeps its zone above the base, so the cycle holds before its resize back with WorkersUpToDate SurgeWorkerFailed naming
// the worker and the `ibmcloud ks worker rm` command (the disruption token released, the record and the surge-cycle
// annotation kept) until a person removes it; once IBM lists it deleted the cycle resizes the pool back and ends. The
// surge flow reads it through removeWorkerTakesFailedWorkers, which its tests set to false to run the fallback.
const RemoveWorkerTakesFailedWorkers = true

// ConcurrentReplacesAllowed says whether the in-place path of a rolling update (maxSurge 0) may have several replaceWorker
// calls of one pool in flight at once: up to maxUnavailable due workers, spread across the zones, form one batch
// (PickReplacementBatch). Observed on IBM Cloud 2026-11-29 (eu-de, cx2.2x4/IKS 1.36.5_1540, a pool of 2 workers per
// zone): two replaceWorker calls with update=true sent in the same millisecond were both answered 204, without an error
// code, for two workers of one zone and for two workers of different zones (2 of 2 pairs); each was replaced in its own
// zone, no other worker was touched, and replaceWorker never turned a zone's auto-rebalance off. IBM began the second
// deletion only around when the first worker was deleted, so a batch of two took about 5 minutes against about 4 for one
// replacement, and in one zone both workers were cordoned at once and the zone had no Ready Node for 3 min 21 s: the
// batch takes one worker of each zone before a second of any, the zones with the most due workers left first, so that
// a batch takes two workers of one zone only when maxUnavailable asks for more workers than the zones that still have
// due workers.
//
// Not yet verified against IBM Cloud: more than two replaceWorker calls of one pool at once, which a batch sends with
// maxUnavailable above 2 (up to 500, or 100% of the pool), and any concurrent replaceWorker on ROKS: the probe sent two,
// on IKS only. Default true for them as well. Fallback, at run time: replaceCall stops at IBM's first answer that is
// neither a success nor a 404, which the removal runner reports with IBM's code, and every victim IBM did not take is
// sent again once the call is DisruptionSettleDelay old and no worker of the cluster is changing any more
// (retakeUntaken, CheckDisruption rule 1), so a limit of IBM's makes a batch slower and never replaces a worker twice.
// Should IBM refuse concurrent calls for good, false makes every batch one worker, whatever maxUnavailable says
// (WorkersUpToDate then says so).
const ConcurrentReplacesAllowed = true

// Operating system changes.

// WorkerRunsOtherOperatingSystem reports whether a worker runs another operating system than IBM records for its pool:
// its lifecycle.actualOperatingSystem is set and differs from the pool's operatingSystem (letter case aside), so a
// replace with update=true would move it to the pool's (WorkerUpdateOperatingSystemChanged). A worker IBM lists as
// deleted, a worker that reports no operating system yet, and any worker of a pool for which IBM reports none, does not:
// a decision that removes a worker must never rest on a value IBM did not give. Observed on IBM Cloud (every captured
// getWorkers and getWorkerPools answer in the testdata of kubernetesservice, IKS 1.36 and ROKS 4.21, 2026-11-16 to
// 2026-11-26): steady workers report the pool's operatingSystem as both actualOperatingSystem and
// desiredOperatingSystem (UBUNTU_24_64, RHCOS), and ROKS workers that were still provision_pending reported an empty
// actualOperatingSystem. Not yet verified against IBM Cloud: that setWorkerPoolOperatingSystem (202, swagger) changes
// the pool's operatingSystem and no running worker, and that a replace with update=true brings the worker back on it;
// default: IBM's documented procedure (cloud.ibm.com/docs/containers?topic=containers-ubuntu-migrate, 2026-11-05: set
// the pool's operating system, then `ibmcloud ks worker replace --update` each worker; the CLI reference of
// `worker replace --update`: "Also updates the operating system if the worker pool operating system has been
// updated"); fallback: should IBM move running workers itself, none differs and none is replaced; should a replacement
// not come back on the pool's operating system (update=true does not move it, or IBM names the pool's and the worker's
// operating system differently; only UBUNTU_24_64 and RHCOS were captured, on pools and on workers alike), that
// replacement joined after IBM's pool showed the operating system, so it is never replaced for it again, and it stops
// the replacements of the pool's other workers for their operating system (PlanOperatingSystemRollout,
// OperatingSystemNotApplied on WorkersUpToDate): CAPIBM replaces each worker at most once for one operating system.
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
//   - poolOperatingSystem: the operating system IBM records for the worker's pool (ListWorkerPools).
func WorkerRunsOtherOperatingSystem(w kubernetesservice.Worker, poolOperatingSystem string) bool {
	if w.ActualState == WorkerStateDeleted || w.ActualOperatingSystem == "" || poolOperatingSystem == "" {
		return false
	}
	return !strings.EqualFold(w.ActualOperatingSystem, poolOperatingSystem)
}

// OperatingSystemUpdatePendingGrace is how long after a setWorkerPoolOperatingSystem request CAPIBM waits for IBM's
// pool listing to show the new operating system before it sends the request again: a request whose answer was lost, or
// a listing that lags, must not make CAPIBM send it on every reconcile, and sending it again is harmless (it sets the
// same value). Not yet verified against IBM Cloud: how long after its 202 getWorkerPools reports the new
// operatingSystem; default 15 minutes, CAPIBM's choice (the controllers' recheck interval for a condition that needs a
// human); fallback: longer, should IBM take longer.
const OperatingSystemUpdatePendingGrace = 15 * time.Minute

// OperatingSystemUpdateResendAfter is how long after a setWorkerPoolOperatingSystem request that IBM refused (HTTP 400 or
// 403) CAPIBM sends it again, unless spec.operatingSystem changes first: a role granted later takes effect without a
// spec change, and a 400 that was not about the value (IBM answers 400 for more than an operating system it does not
// offer, for example Ef9cc while the control plane is not deployed, observed on IBM Cloud 2026-11-26 for updateMaster)
// never freezes the pool for good, while IBM is asked at most once an hour, as for updateMaster's 403
// (VersionUpdateResendAfter). Not yet verified against IBM Cloud: IBM's 400 and 403 on setWorkerPoolOperatingSystem,
// whose swagger documents the 403 as "The worker pool's operating system is not suitable for an upgrade this way", and
// whether an IBM code tells that refusal apart from a missing Operator role; default: an hour, CAPIBM's choice;
// fallback: hold until the spec changes, should a code identify a refusal that a resend cannot change.
const OperatingSystemUpdateResendAfter = time.Hour
