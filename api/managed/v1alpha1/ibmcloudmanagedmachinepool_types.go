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
	"k8s.io/apimachinery/pkg/util/intstr"
)

// This file is the InfraMachinePool of a managed cluster: one IBM worker pool. The distribution comes from the control
// plane, the zone subnets from the IBMCloudManagedCluster.
//
// NEVER add the v1beta1 failure reason or failure message status fields: CAPI v1.14 crashes on them
// (machinepool_controller_phases.go:153-173).

func init() {
	objectTypes = append(objectTypes, &IBMCloudManagedMachinePool{}, &IBMCloudManagedMachinePoolList{})
}

const (
	// IBMCloudManagedMachinePoolFinalizer lets the controller remove the IBM pool on a standalone deletion.
	IBMCloudManagedMachinePoolFinalizer = "ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io"

	// NodeAnnotationPrefix prefixes the drain markers CAPIBM writes on workload-cluster Nodes: drain-start-time,
	// drain-owner, cordoned, excluded-from-lb. The marker names live with the drain library, which takes this prefix from
	// its caller so that it imports no CAPIBM API.
	NodeAnnotationPrefix = "ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/"

	// SurgeCycleAnnotation is written by the pool controller on the IBMCloudManagedMachinePool while a surge cycle of a
	// rolling update is in flight (status.disruption.surge): in the same persist as the record and before the resize
	// that grows the pool, rewritten whenever the record's base or request time changes, and removed in the persist
	// that ends the cycle, whatever size IBM's pool has then. Its value is the JSON object
	// {"baseSizePerZone":N,"sizePerZoneBefore":B,"surgePerZone":S,"newestWorkerBefore":"<worker ID>",
	// "resizeRequestTime":"<RFC 3339>"}. clusterctl move does not move status, so this is the durable copy of the facts
	// IBM's state cannot give back: the size the pool returns to and the size it had when the cycle began, by how much
	// the cycle grew it, which workers are the cycle's own (IBM's worker IDs grow with age), and when the latest resize
	// was sent. On a pool whose status.disruption is empty the controller resumes the
	// cycle from it; while status.disruption is present the status wins and the annotation is rewritten from it. A value
	// that does not parse, or that IBM's pool contradicts, holds the pool's rollout and size changes (WorkersUpToDate
	// InvalidConfiguration) until a person removes it, because a guess could remove a worker that is not due. Never set
	// it yourself; GitOps tools should ignore it, as they ignore status.
	SurgeCycleAnnotation = "ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/surge-cycle"
)

// Entitlement marks a pool as covered by an existing OpenShift licence (Cloud Pak). Its value is CAPIBM's name for IBM's
// entitlement (OCPEntitled for IBM's ocp_entitled). Which clusters accept it is IBM's offer, which CAPIBM does not check
// (spec.entitlement).
// +kubebuilder:validation:Enum=OCPEntitled
type Entitlement string

const (
	// EntitlementOCPEntitled means an existing Cloud Pak licence covers the OpenShift fee of the pool's workers.
	EntitlementOCPEntitled Entitlement = "OCPEntitled"
)

// PoolCreation selects whether IBM creates the pool together with the IBM cluster (the cluster's initial worker pool)
// or after it. It is an enum, not a bool, because the API linter forbids bools (nobools) and a later way of creating
// a pool can then be added as a value. The schema has no default marker (KAL), so "omitted means AfterCluster" is
// implemented in code.
// +kubebuilder:validation:Enum=WithCluster;AfterCluster
type PoolCreation string

const (
	// PoolCreationWithCluster marks the cluster's initial worker pool: CAPIBM sends it in IBM's createCluster request,
	// so IBM creates it together with the cluster. Exactly one pool of a Cluster has it when the IBM cluster is created.
	PoolCreationWithCluster PoolCreation = "WithCluster"
	// PoolCreationAfterCluster creates the pool with its own IBM request once the control plane is initialized;
	// it is also the meaning of an omitted spec.creation.
	PoolCreationAfterCluster PoolCreation = "AfterCluster"
)

// WorkerUpdatePolicy selects whether CAPIBM replaces workers on its own: for an update IBM offers them (a worker that
// runs a minor below the control plane's, a worker for which IBM offers another fix pack of its minor), and for the
// other reasons to replace a worker (another operating system that spec.operatingSystem asks for, a CA rotation of the
// control plane).
// +kubebuilder:validation:Enum=Manual;Automatic
type WorkerUpdatePolicy string

const (
	// WorkerUpdatePolicyManual replaces no worker on its own, for any reason: workers a minor behind the control plane,
	// workers with a newer fix pack, workers on another operating system than spec.operatingSystem asks for and workers
	// a CA rotation waits for are only reported, until spec.rollout.after has passed, which replaces them with IBM's
	// update.
	WorkerUpdatePolicyManual WorkerUpdatePolicy = "Manual"
	// WorkerUpdatePolicyAutomatic replaces a worker, drained, as spec.rollout.strategy says (one pool of the Cluster at a
	// time), once it runs a minor below the control plane's or IBM reports a newer fix pack for it, once
	// spec.operatingSystem asks for another operating system, and once a CA rotation of the control plane waits for it,
	// as soon as every disruption check allows. Every replacement lands on the control plane's minor and IBM's newest
	// fix pack of it (for a surge growth the fix pack is not yet verified against IBM Cloud).
	WorkerUpdatePolicyAutomatic WorkerUpdatePolicy = "Automatic"
)

// IBMCloudManagedMachinePoolSpec is one IKS or ROKS worker pool; the distribution comes from the control plane.
// MachinePool.spec.replicas is the total and must be divisible by len(zones) (IBM sizes pools per zone).
// MachinePool.spec.template.spec.deletion.{nodeDrainTimeoutSeconds,nodeVolumeDetachTimeoutSeconds} and
// MachinePool.spec.template.spec.minReadySeconds drive the drain;
// MachinePool.spec.template.spec.version is ignored (IBM chooses the worker version: spec.workerUpdates and
// spec.rollout.after decide when workers move to the control plane minor and to newer fix packs).
//
// The entitlement rule is spec-level because a field-level transition rule does not run when the field is added or
// removed after creation.
// +kubebuilder:validation:XValidation:rule="has(self.entitlement) == has(oldSelf.entitlement)",message="entitlement cannot be added or removed after creation"
type IBMCloudManagedMachinePoolSpec struct {
	// poolName is the IBM worker pool name, unique within the Cluster. CAPIBM finds, sizes and removes the IBM pool by
	// this name only, whatever spec.creation says. Any valid name works, also for the pool created together with the
	// IBM cluster. Immutable. IBM honours custom names (observed on IBM Cloud); MaxLength stays conservative.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolName is immutable"
	PoolName string `json:"poolName,omitempty"`

	// creation selects the cluster's initial worker pool. WithCluster: IBM creates this pool together with the IBM
	// cluster (the worker pool of createCluster, named spec.poolName); exactly one IBMCloudManagedMachinePool of the
	// Cluster must say so before the IBM cluster is created, otherwise the control plane waits
	// (WaitingForInitialWorkerPool, none) or stops (InvalidConfiguration, several). AfterCluster, also when omitted:
	// the pool is created once the control plane is initialized. The control plane reads it only until the IBM cluster
	// exists. Until the control plane is initialized, a WithCluster pool waits for IBM to list it, and finding it is no
	// adoption (no WorkerPoolAdopted event); afterwards a WithCluster pool is handled like an AfterCluster pool. It never
	// changes which IBM pool this object manages: that is always the pool named spec.poolName. Mutable.
	// +optional
	Creation PoolCreation `json:"creation,omitempty"`

	// flavor is the VPC worker flavor, for example bx2.4x16 (ROKS needs at least 4 vCPU and 16 GB). Immutable:
	// to change it, add a new pool and delete this one.
	// +required
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-z0-9]+(\.[a-z0-9]+)+$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="flavor is immutable; create a new pool"
	Flavor string `json:"flavor,omitempty"`

	// zones lists the pool's zones; each must be a zone of the IBMCloudManagedCluster. Immutable in v1alpha1.
	// For ROKS, give the WithCluster pool (spec.creation) every zone the cluster will ever use: IBM does not extend the
	// router load balancer to zones added later.
	// +required
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	// +kubebuilder:validation:XValidation:rule="self.size() == oldSelf.size() && self.all(z, oldSelf.exists(o, o.name == z.name))",message="zones are immutable in v1alpha1"
	Zones []WorkerPoolZone `json:"zones,omitempty"`

	// entitlement is OCPEntitled, CAPIBM's name for IBM's entitlement ocp_entitled, for a pool whose workers an existing
	// OpenShift licence (Cloud Pak) covers; omitted means none. Which clusters accept it is IBM's offer (today IBM offers
	// it for OpenShift pools), and CAPIBM does not check it: CAPIBM sends it to IBM whenever it is set, for either
	// distribution, and IBM's refusal is reported as any refusal of the pool's create: on WorkerPoolReady (IBMAPIError,
	// naming spec.entitlement among the fields to check) for a pool CAPIBM adds to the cluster, on the control plane's
	// IBMClusterProvisioned (InvalidConfiguration, naming spec.entitlement among the settings IBM checks only at create,
	// with the IBMCreateRefused event) for the spec.creation WithCluster pool. Immutable: IBM sets it only when it
	// creates the pool.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="entitlement is immutable"
	Entitlement Entitlement `json:"entitlement,omitempty"`

	// operatingSystem is IBM's operating system for the pool's workers, for example UBUNTU_24_64 (IKS) or RHCOS
	// (OpenShift). The values are IBM's and are not listed here, because IBM's list changes with its releases: the API
	// checks only the form, and IBM validates the value. Omitted means no opinion: IBM applies its default for the
	// cluster version when it creates the pool (UBUNTU_24_64 on IKS 1.36, RHCOS on OpenShift 4.21, as observed on IBM
	// Cloud), and CAPIBM neither changes the operating system of an existing pool nor replaces a worker for its operating
	// system, so a later change of IBM's default, or a change of the pool's operating system made outside CAPIBM,
	// replaces no worker (workers that run another operating system than the pool's are only reported: WorkersUpToDate,
	// OperatingSystemUpdateAvailable). At create the value goes into IBM's create request, and IBM's refusal is reported
	// as any refusal of that create: on WorkerPoolReady (IBMAPIError, naming spec.operatingSystem among the fields to
	// check) for a pool CAPIBM adds to the cluster, on the control plane's IBMClusterProvisioned (InvalidConfiguration,
	// with the IBMCreateRefused event) for the spec.creation WithCluster pool. Mutable: a new value makes CAPIBM set the
	// pool's operating system at IBM; IBM's refusal of the change is reported on WorkerPoolReady (InvalidConfiguration
	// or OperatingSystemChangeRefused) with IBM's explanation. IBM changes no running worker, and moves a worker to the
	// new operating system only on a replace with update=true, which also brings a worker a minor behind onto the
	// control plane's minor. Who replaces the workers whose Node is older than the change and that run another
	// operating system is spec.workerUpdates.policy's: under Automatic CAPIBM replaces them, drained, as
	// spec.rollout.strategy says;
	// under Manual CAPIBM replaces none on its own and reports them (WorkersUpToDate, OperatingSystemUpdateAvailable)
	// until spec.rollout.after replaces them. A worker whose Node joined after the change and that still runs another
	// operating system stops the replacements for the operating system (WorkersUpToDate, OperatingSystemNotApplied), so
	// CAPIBM never replaces workers for an operating system IBM's replacements do not give. OpenShift: IBM deprecated RHEL
	// workers (RHEL_9_64) on VPC, OpenShift 4.22 is the last version that supports them, and IBM's way from RHEL to RHCOS
	// is a new pool, not a change of this field.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Z][A-Z0-9_]*$`
	OperatingSystem string `json:"operatingSystem,omitempty"`

	// workerUpdates configures when the pool's workers take the updates IBM offers them: the control plane's minor, for
	// a worker that runs an older one, and a newer IBM fix pack (patch update) of the worker's minor. Both follow
	// spec.workerUpdates.policy (Manual when omitted). The policy holds the workers the pool has: a worker IBM adds to
	// the pool (a larger MachinePool) runs the control plane's minor whatever the policy (observed on IBM Cloud), so a
	// Manual pool whose workers lag the control plane runs several minors once it grows; WorkersUpToDate reports such a
	// pool, and CAPIBM leaves it so.
	// +optional
	WorkerUpdates WorkerUpdatesSpec `json:"workerUpdates,omitempty,omitzero"`

	// rollout triggers worker replacements (CAPI MachineDeployment/KubeadmControlPlane idiom).
	// +optional
	Rollout PoolRolloutSpec `json:"rollout,omitempty,omitzero"`

	// providerIDList is the CAPI contract field, maintained by the controller: ibm://<account>///<clusterID>/<workerID>
	// for every IBM worker of the pool that is not deleted. A worker leaves the list only when IBM lists it as deleted,
	// or when two listings at least poolTransitionPoll apart omit it (status.missingWorkers). Never set it yourself.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=500
	// +kubebuilder:validation:items:MaxLength=256
	ProviderIDList []string `json:"providerIDList,omitempty"`
}

// WorkerPoolZone is one zone of a pool. A per-pool subnet override can be added later (additive optional field).
type WorkerPoolZone struct {
	// name is the VPC zone, for example us-south-1.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[a-z]{2}-[a-z]+-[0-9]+$`
	Name string `json:"name,omitempty"`
}

// WorkerUpdatesSpec configures the minor and fix-pack (patch) updates of the pool's workers.
// +kubebuilder:validation:MinProperties=1
type WorkerUpdatesSpec struct {
	// policy is Manual (also when omitted) or Automatic.
	// Manual: CAPIBM replaces no worker on its own, for any reason. Workers that run a minor below the control plane's
	// are only reported (WorkersUpToDate=False, reason MinorUpdateAvailable), and so are workers with a newer fix pack
	// (PatchUpdateAvailable), workers on another operating system than spec.operatingSystem asks for
	// (OperatingSystemUpdateAvailable) and workers a CA rotation of the control plane waits for
	// (CARotationWaitingForRollout), until spec.rollout.after is set to a time that has passed, which replaces them onto
	// the control plane's minor and IBM's newest fix pack of it (in place with update=true, or through a surge growth,
	// whose fix pack is not yet verified against IBM Cloud). IBM lets workers lag the control plane by at
	// most 2 minors on IKS and 1 on OpenShift, and CAPIBM never forces a control plane update past that (the control
	// plane's VersionUpToDate, BlockedByWorkerSkew, names the pools to roll), so a Manual OpenShift pool needs a
	// rollout before every second control plane minor upgrade and a Manual IKS pool before every third.
	// Automatic: CAPIBM replaces such workers itself, drained, as spec.rollout.strategy says and one pool of the Cluster
	// at a time, once the control plane update has finished and every disruption check allows it, and so it does the workers of
	// a change of spec.operatingSystem and of a CA rotation; every replacement lands on the control plane's minor and
	// IBM's newest fix pack of it.
	// How IBM moves a worker's kubeVersion.target when it publishes a fix pack is not yet verified against IBM Cloud:
	// CAPIBM counts as a newer fix pack any target of the worker's minor other than the version it runs.
	// A CA rotation the control plane drives needs every worker IBM created before its cutoff replaced, also one that
	// never joined the cluster as a Node, and IBM rotates to the new CA only then: under Automatic CAPIBM replaces them;
	// under Manual the pool reports them
	// (CARotationWaitingForRollout, status.caRotation), the control plane names the pool, and setting spec.rollout.after
	// to a time after the one the messages name (the cutoff, or the later time of the control plane's listing of the
	// workers) replaces them, so that the rotation goes on.
	// +optional
	Policy WorkerUpdatePolicy `json:"policy,omitempty"`
}

// PoolRolloutSpec controls worker rollouts: when workers are replaced without another reason (after), and how every
// replacement runs (strategy). It follows Cluster API's MachineDeploymentRolloutSpec.
// +kubebuilder:validation:MinProperties=1
type PoolRolloutSpec struct {
	// after is a trigger time: once it has passed, every worker whose Node was created before it is replaced, drained,
	// as spec.rollout.strategy says, whatever spec.workerUpdates.policy says, onto the control plane's minor and IBM's
	// newest fix pack of it: an in-place replacement (replaceWorker with update=true) lands there (the minor confirmed by
	// IBM's IKS API team, the fix pack per IBM's CLI reference), and so does a surge growth (the minor observed on IBM
	// Cloud; the fix pack not yet verified against IBM Cloud, which is why CAPIBM gives back a surge whose workers come
	// on an older one, WorkersUpToDate SurgeNotApplied).
	// It is the only way a Manual pool's workers are replaced: to take a newer minor or fix pack, to move them to a new
	// spec.operatingSystem, and for a CA rotation of the control plane (set it to a time after the rotation's cutoff,
	// status.caRotation.workersCreatedBefore). This is the MachineDeployment semantics (rollout even
	// without changes), so it also recycles workers that are up to date. The time is compared with the creationTimestamp
	// of each worker's Node in the workload cluster, so the comparison waits for a connected workload cluster, a worker
	// without a Node is not replaced, and a Node that registers again gets a new timestamp and escapes the rollout. The
	// one exception is a CA rotation of the control plane that waits for the workers, with this time at or after the
	// time its messages name (the cutoff, or the later time at which the control plane listed the cluster's workers for
	// it, status.certificateAuthority.rotation.workers.listTime): a worker that IBM's listing places before the cutoff
	// (status.caRotation counts it) was created before that listing, so before this time too, and is replaced also when
	// it never joined the cluster as a Node, so that the rotation does not wait on it for good (a worker IBM keeps
	// changing, such as one IBM keeps provision_pending while its subnet has no free address, still holds every worker
	// removal of the cluster until IBM settles it, its own replacement included).
	// Workers created after it are never replaced because of it; to roll again, set a later time (CAPIBM never clears
	// or rewrites the field). RFC 3339, for example "2026-11-20T09:00:00Z".
	// CAPI never reads this field (MachinePool has no rollout field, and the only rollout.after accessor is the control
	// plane's, used by topology); `clusterctl alpha rollout restart` supports only MachineDeployment and
	// KubeadmControlPlane, so users set it with kubectl patch (the book gives the command). A CA rotation of an
	// Automatic pool needs no rollout.after: CAPIBM replaces its workers through the same drained path.
	// +optional
	After metav1.Time `json:"after,omitempty,omitzero"`

	// strategy says how CAPIBM replaces the pool's due workers, whatever made them due: a minor behind the control
	// plane or a newer IBM fix pack (Automatic policy), spec.rollout.after (either policy), a change of
	// spec.operatingSystem and a CA rotation of the control plane (Automatic; a Manual pool through spec.rollout.after).
	// It is Cluster API's MachineDeployment rollout strategy, with one difference IBM's pools impose: maxSurge counts
	// per zone. Omitted means type RollingUpdate with maxSurge 1 and maxUnavailable 0, MachineDeployment's defaults.
	// Which workers are due is never the strategy's: spec.workerUpdates.policy and spec.rollout.after decide it.
	// Mutable. A change applies from the next decision CAPIBM has not taken yet: a surge cycle keeps the number of
	// workers it added, takes maxUnavailable as it is when it chooses the workers to remove, and is given back (its new
	// workers removed, no due worker touched) when maxSurge becomes 0 while it still waits for its new workers; an
	// in-place replacement in flight runs to its end.
	// +optional
	Strategy PoolRolloutStrategy `json:"strategy,omitempty,omitzero"`
}

// PoolRolloutStrategyType is the kind of rollout strategy. RollingUpdate is the only value; the enum leaves room for
// later ones. Deployment's Recreate is maxUnavailable 100% with maxSurge 0, and MachineDeployment's OnDelete is
// spec.workerUpdates.policy Manual, so neither is a value here.
// +kubebuilder:validation:Enum=RollingUpdate
type PoolRolloutStrategyType string

const (
	// PoolRolloutStrategyTypeRollingUpdate replaces due workers in cycles bounded by maxSurge and maxUnavailable.
	PoolRolloutStrategyTypeRollingUpdate PoolRolloutStrategyType = "RollingUpdate"
)

// PoolRolloutStrategy describes how due workers are replaced (Cluster API's MachineDeploymentRolloutStrategy).
// +kubebuilder:validation:MinProperties=1
type PoolRolloutStrategy struct {
	// type is RollingUpdate, also when omitted (MachineDeployment's default; the API sets no default, CAPIBM applies it).
	// +optional
	Type PoolRolloutStrategyType `json:"type,omitempty"`

	// rollingUpdate bounds a RollingUpdate. Omitted means maxSurge 1 and maxUnavailable 0.
	// +optional
	RollingUpdate PoolRolloutStrategyRollingUpdate `json:"rollingUpdate,omitempty,omitzero"`
}

// PoolRolloutStrategyRollingUpdate bounds a rolling update (Cluster API's MachineDeploymentRolloutStrategyRollingUpdate).
// With maxSurge above 0, CAPIBM grows IBM's pool by maxSurge workers in every zone (resizeWorkerPool), waits until the
// new workers are deployed, healthy and their Nodes Ready for MachinePool spec.template.spec.minReadySeconds, then drains
// and removes due workers by name (removeWorker), at most the workers each zone gained plus up to maxUnavailable more
// across the pool, and never so many that fewer than the desired workers minus maxUnavailable stay available (a worker
// that never joined the cluster as a Node and that a CA rotation replaces counts as none of the desired workers: it
// never held capacity), and resizes the pool back, which removes no worker. With maxSurge 0 it replaces due workers in
// place (replaceWorker with update=true).
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="!(has(self.maxSurge) && (type(self.maxSurge) == int ? self.maxSurge == 0 : self.maxSurge.matches('^0+%$')) && (!has(self.maxUnavailable) || (type(self.maxUnavailable) == int ? self.maxUnavailable == 0 : self.maxUnavailable.matches('^0+%$'))))",message="maxSurge and maxUnavailable cannot both be 0 (an omitted maxUnavailable is 0, an omitted maxSurge is 1); set maxUnavailable to at least 1 to replace workers in place"
type PoolRolloutStrategyRollingUpdate struct {
	// maxUnavailable is the most workers of the pool, across all its zones, that may be unavailable during the
	// rollout: an absolute number (for example 1) or a percentage of the desired workers (MachinePool spec.replicas,
	// for example 34%), rounded down; a surge cycle in flight takes the percentage of the workers it returns the pool
	// to (status.disruption.surge.baseSizePerZone times the zones), whatever spec.replicas says meanwhile. Defaults to
	// 0. It cannot be 0 while maxSurge is 0; should both resolve to 0 (a small percentage of a small pool), CAPIBM uses
	// 1, as Deployment does. With maxSurge above 0 it lets a cycle remove that many due workers more than it added,
	// which IBM's resize back re-creates in the zones they left short, removing none (observed on IBM Cloud; CAPIBM still
	// waits at most an hour for it, then reports the zone and ends the cycle); the cycle's new workers stay, so the pool
	// never runs out of workers. With maxSurge 0 it is how many due workers CAPIBM replaces in place at once, one
	// replaceWorker each, taken one zone at a time so that a zone gives a second worker only once every zone with a due
	// worker gave one, the zones with the most due workers left first so that the last batches of the rollout still take
	// workers of different zones (IBM took two replacements of one pool at once, observed on IBM Cloud); each is deleted
	// before its replacement exists (IBM deletes, then creates), so the pool runs short meanwhile, a zone whose workers
	// are all in the batch has none for minutes (on IKS its drain then waits on the disruption budget of IBM's Ingress ALB
	// unless MachinePool spec.template.spec.deletion.nodeDrainTimeoutSeconds is set), also below IBM's cluster minimum
	// (1 worker on IKS, 2 on OpenShift), which IBM does not apply to a replacement, and down to no worker at all when it
	// covers every worker of the cluster (a 1-worker IKS cluster); IBM reports a cluster without workers as warning, "No
	// Workers" (observed on IBM Cloud). 100% with maxSurge 0 is Deployment's Recreate. At most 500 or 100%.
	// +optional
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 0 && self <= 500 : (self.matches('^[0-9]{1,3}%$') && int(self.substring(0, self.size() - 1)) <= 100)",message="maxUnavailable must be an integer from 0 to 500 or a percentage from 0% to 100%"
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`

	// maxSurge is the most workers CAPIBM adds to EVERY zone of the pool for a cycle of the rollout: an absolute number
	// (for example 1) or a percentage of the pool's desired workers per zone (MachinePool spec.replicas divided by the
	// zones), rounded up; a cycle in flight takes the percentage of the workers per zone it returns the pool to
	// (status.disruption.surge.baseSizePerZone), whatever spec.replicas says meanwhile, so a percentage never becomes 0
	// while spec.replicas is not valid. Defaults to 1. It counts per zone because IBM sizes a pool per zone: a resize
	// adds the same number of workers to every zone, also to a zone without a due worker, whose new worker CAPIBM
	// drains and removes again at the end of the cycle, so a worker that is not due is never replaced. A cycle adds no
	// more workers per zone than the zone with the most due workers needs, and never so many that the pool would hold
	// more than 500 workers (the most spec.providerIDList lists); a pool too large for even one more worker per zone
	// waits and says so. The added workers come on the control plane's minor (observed on IBM Cloud) and, CAPIBM
	// expects, on IBM's newest worker fix pack of it, as a replacement with update=true does (not yet verified
	// against IBM Cloud: should IBM give them an older fix pack or another operating system, CAPIBM removes them
	// again and stops surging, WorkersUpToDate SurgeNotApplied). They need IBM quota and free subnet addresses
	// for that many workers per zone (status.rollout.maxSurgePerZone); IBM accepts a growth beyond a subnet's free
	// addresses and keeps the new worker pending (observed on IBM Cloud). When IBM refuses or fails the growth, or the
	// new workers are not available within an hour, CAPIBM removes them again, reports IBM's answer and asks again
	// later, and never replaces in place on its own: set maxSurge 0 with maxUnavailable at least 1 for that. 0
	// replaces in place. At most 500 or 999%.
	// +optional
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 0 && self <= 500 : self.matches('^[0-9]{1,3}%$')",message="maxSurge must be an integer from 0 to 500 or a percentage from 0% to 999%"
	MaxSurge *intstr.IntOrString `json:"maxSurge,omitempty"`
}

// IBMCloudManagedMachinePoolStatus lists the fields CAPI v1.14 reads first.
// +kubebuilder:validation:MinProperties=1
type IBMCloudManagedMachinePoolStatus struct {
	// conditions are Ready (the summary of WorkerPoolReady), WorkerPoolReady, WorkersUpToDate, Draining, Deleting and
	// Paused.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=32
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// initialization holds provisioned, the v1beta2 contract flag (read by CAPI >= v1.15); sticky.
	// +optional
	Initialization IBMCloudManagedMachinePoolInitializationStatus `json:"initialization,omitempty,omitzero"`

	// No Go "Deprecated:" paragraph on ready: the pool controller must write it for as long as CAPIBM supports CAPI
	// v1.14 (core/reconcilers/machinepool/machinepool_controller_phases.go reads it through external.IsReady), and
	// staticcheck SA1019 would flag every such write. The field is removed once CAPIBM requires a CAPI release that reads
	// initialization.provisioned.

	// ready duplicates initialization.provisioned because CAPI v1.14 reads only status.ready for InfraMachinePools and
	// re-evaluates it every reconcile. True once the IBM pool exists; never set back to false. It is a *bool because
	// the CAPI InfraMachinePool contract defines it so (a KAL exclusion in .golangci-kal.yml). It is kept only for CAPI
	// v1.14; remove it when CAPIBM requires a CAPI release that reads initialization.provisioned.
	// +optional
	Ready *bool `json:"ready,omitempty"`

	// replicas is the most recently observed number of IBM workers in the pool that are not deleted, which equals
	// len(spec.providerIDList) (InfraMachinePool contract, infra-machinepool.md:401; CAPG does the same). CAPI v1.14
	// also copies it into MachinePool readyReplicas and availableReplicas for pools without MachinePool Machines, so
	// those count provisioning workers too; worker readiness is reported by the WorkerPoolReady condition. Always
	// published, including 0.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Replicas *int32 `json:"replicas,omitempty"`

	// missingWorkers lists workers that are still in spec.providerIDList although the latest listing omitted them
	// without a deleted record. An ID is dropped only when a listing at least poolTransitionPoll after firstMissingTime
	// still omits it, because dropping a live worker's ID makes Cluster API delete its Node. Lost on move, which only
	// delays a drop.
	// +optional
	// +listType=map
	// +listMapKey=workerID
	// +kubebuilder:validation:MaxItems=500
	MissingWorkers []MissingWorker `json:"missingWorkers,omitempty"`

	// poolID is the IBM worker pool ID, "<clusterID>-<7 hex>" as observed on IBM Cloud (cache; rediscovered by poolName).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	PoolID string `json:"poolID,omitempty"`

	// sizePerZone is IBM's pool workerCount, which is per zone (observed on IBM Cloud).
	// +optional
	// +kubebuilder:validation:Minimum=0
	SizePerZone *int32 `json:"sizePerZone,omitempty"`

	// zones are the observed zones of the IBM pool.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=3
	Zones []ObservedPoolZone `json:"zones,omitempty"`

	// workerVersions counts the pool's workers (deleted ones excluded) per IBM version (kubeVersion.actual), for
	// example {version: "1.36.5_1540", count: 3}. Sorted by version.
	// +optional
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MaxItems=16
	WorkerVersions []WorkerVersionCount `json:"workerVersions,omitempty"`

	// targetWorkerVersion is the highest kubeVersion.target among the pool's workers: the version IBM would give a
	// worker it replaces with update=true. It equals the running version while IBM offers nothing newer; for a worker a
	// minor behind it names the control plane's minor with IBM's newest worker fix pack (observed on IBM Cloud).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	TargetWorkerVersion string `json:"targetWorkerVersion,omitempty"`

	// workersWithUpdateAvailable counts the workers that run a minor below the control plane's, or whose
	// kubeVersion.target names another fix pack of their minor than kubeVersion.actual (a newer fix pack), due or not.
	// Always published, including 0, whatever the policy.
	// +optional
	// +kubebuilder:validation:Minimum=0
	WorkersWithUpdateAvailable *int32 `json:"workersWithUpdateAvailable,omitempty"`

	// operatingSystem is the operating system IBM records for the pool (getWorkerPools operatingSystem): the one IBM
	// gives the pool's new and replaced workers, for example UBUNTU_24_64 or RHCOS.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	OperatingSystem string `json:"operatingSystem,omitempty"`

	// operatingSystemObservedTime is when CAPIBM first observed IBM's pool with status.operatingSystem: IBM gives a
	// worker it creates from then on that operating system. Only a worker whose Node is older is replaced for its
	// operating system, and a worker whose Node joined since then and that runs another operating system stops those
	// replacements (WorkersUpToDate, OperatingSystemNotApplied), so a replacement that IBM did not give the pool's
	// operating system is never replaced again for it. Absent while IBM reports no operating system for the pool. Lost on
	// move, which only makes the workers that exist then count as older.
	// +optional
	OperatingSystemObservedTime metav1.Time `json:"operatingSystemObservedTime,omitempty,omitzero"`

	// workerOperatingSystems counts the pool's workers per operating system they run (IBM's
	// lifecycle.actualOperatingSystem), for example {operatingSystem: UBUNTU_24_64, count: 3}, sorted by operating
	// system. Deleted workers and workers that report no operating system yet (still provisioning) are not counted.
	// +optional
	// +listType=map
	// +listMapKey=operatingSystem
	// +kubebuilder:validation:MaxItems=8
	WorkerOperatingSystems []WorkerOperatingSystemCount `json:"workerOperatingSystems,omitempty"`

	// operatingSystemUpdate records the latest change of the pool's operating system that CAPIBM requested from IBM
	// (setWorkerPoolOperatingSystem) for spec.operatingSystem. It is written before the request is sent, so that a
	// request whose answer was lost is sent again only after a grace period, never on every reconcile; IBM's pool
	// listing (status.operatingSystem) confirms the change. Lost on move, which only sends the request once more.
	// +optional
	OperatingSystemUpdate OperatingSystemUpdateRequest `json:"operatingSystemUpdate,omitempty,omitzero"`

	// disruption describes the worker removal in flight for this pool; absent when idle. It is an observation cache:
	// the controller rebuilds it from the Node annotations and IBM worker states after a restart or a clusterctl move.
	// +optional
	Disruption WorkerDisruptionStatus `json:"disruption,omitempty,omitzero"`

	// lastDisruptionTime is when this controller last asked IBM to remove capacity from this pool (resize down,
	// replace, remove). Every pool of the Cluster waits DisruptionSettleDelay after the newest one. When status is empty
	// (a new object, or after clusterctl move or a restore), the first observation sets it to now, so no disruptive call
	// can start inside IBM's reflection lag of a disruption the old status recorded.
	// +optional
	LastDisruptionTime metav1.Time `json:"lastDisruptionTime,omitempty,omitzero"`

	// caRotation reports, while the Cluster's IBMCloudManagedControlPlane rotates the cluster's CA and IBM waits for
	// the workers to be replaced, how many of this pool's workers IBM created before the rotation began, whatever the
	// policy: under Manual it counts the workers that wait for spec.rollout.after too. The control plane reads it from
	// every pool of the Cluster and asks IBM to rotate once every pool reports none for its cutoff.
	// Absent while no rotation waits for the workers.
	// +optional
	CARotation PoolCARotationStatus `json:"caRotation,omitempty,omitzero"`

	// rollout reports the pool's rolling update: the strategy resolved for the pool's size (published whenever the
	// pool's size is valid, also while nothing is due, because the resolved maxSurgePerZone is the extra IBM quota and
	// subnet addresses per zone a rollout needs), the progress counts, and what holds the surge path. Absent until the
	// first reconcile that finds the pool's size valid; while the size is not valid (MachinePool spec.replicas not
	// divisible by the zones and the like) it keeps what the last such reconcile published, because nothing can be
	// resolved then. Lost on move, which restarts the counts and retries a held surge once.
	// +optional
	Rollout PoolRolloutStatus `json:"rollout,omitempty,omitzero"`
}

// PoolCARotationStatus is a pool's part of a CA rotation.
// +kubebuilder:validation:MinProperties=1
type PoolCARotationStatus struct {
	// workersCreatedBefore is the cutoff this count is for: the control plane's
	// status.certificateAuthority.rotation.replaceWorkersCreatedBefore when the pool counted.
	// +required
	WorkersCreatedBefore metav1.Time `json:"workersCreatedBefore,omitempty,omitzero"`

	// workersToReplace counts the pool's workers that IBM created before workersCreatedBefore, plus every worker the
	// replacement in flight in this pool (an in-place replacement or a surge cycle) removes that IBM does not list as
	// deleted yet; 0 means the pool is done. IBM reports no creation date for a worker, so CAPIBM tells them by their
	// Node's creationTimestamp and by IBM's listing of the cluster's workers at the start of the rotation (the control
	// plane's status.certificateAuthority.rotation.workers): a worker that never joined the cluster as a Node is
	// counted too, because IBM's rotate counts every worker it lists.
	// +required
	// +kubebuilder:validation:Minimum=0
	WorkersToReplace *int32 `json:"workersToReplace,omitempty"`

	// workersByListing counts the workers of workersToReplace that only the control plane's listing of the cluster's
	// workers places before workersCreatedBefore: their Node was not created before it, or they never joined the cluster
	// as a Node. A spec.rollout.after replaces such a worker only when it lies at or after the listing's time
	// (status.certificateAuthority.rotation.workers.listTime of the control plane), and every other counted worker when it
	// lies at or after workersCreatedBefore, so the control plane asks the owner of a Manual pool for a time after the
	// listing only while this count is above 0: after a clusterctl move the listing is taken late, and asking every pool
	// for that later time would replace again the workers the pool replaced for this rotation before the move. Absent
	// when the pool counted without it; the control plane then names the later of the two times.
	// +optional
	// +kubebuilder:validation:Minimum=0
	WorkersByListing *int32 `json:"workersByListing,omitempty"`
}

// PoolRolloutStatus reports a pool's rolling update.
// +kubebuilder:validation:MinProperties=1
type PoolRolloutStatus struct {
	// maxSurgePerZone is spec.rollout.strategy.rollingUpdate.maxSurge resolved for the pool's desired workers per zone
	// (1 when omitted; a percentage rounded up): the extra workers per zone, and so the IBM quota and free subnet
	// addresses per zone, that a rollout needs. A cycle adds fewer when no zone has that many due workers, or when the
	// pool would list more than 500 workers. 0 selects the in-place path.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxSurgePerZone *int32 `json:"maxSurgePerZone,omitempty"`

	// maxUnavailable is spec.rollout.strategy.rollingUpdate.maxUnavailable resolved for the pool's desired workers
	// (0 when omitted; a percentage rounded down; 1 when it and maxSurge both resolve to 0).
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxUnavailable *int32 `json:"maxUnavailable,omitempty"`

	// dueWorkers counts the pool's workers that are due for replacement (spec.workerUpdates.policy,
	// spec.rollout.after, the operating system and a CA rotation decide) and that IBM is not removing. While the
	// workload cluster is not connected and one of those needs the Nodes' creation times, the workers cannot be counted
	// and the last count stays; absent until CAPIBM could count them once.
	// +optional
	// +kubebuilder:validation:Minimum=0
	DueWorkers *int32 `json:"dueWorkers,omitempty"`

	// surgeWorkers counts the workers IBM added for the surge cycle in flight; 0 between cycles and on the in-place
	// path.
	// +optional
	// +kubebuilder:validation:Minimum=0
	SurgeWorkers *int32 `json:"surgeWorkers,omitempty"`

	// removedWorkers counts the due workers the surge cycles of the latest rollout removed. It restarts at 0 when a
	// rollout begins (due workers after a count of 0, while no surge cycle or in-place replacement is in flight; a
	// scale-down in flight does not hold it back) and keeps its value once the rollout has ended, until the next one
	// begins. The cycles' own surge workers that a zone without a due worker gives back are not counted.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RemovedWorkers *int32 `json:"removedWorkers,omitempty"`

	// completedCycles counts the surge cycles of the latest rollout that removed due workers; it restarts and stays like
	// removedWorkers. A cycle that gave only its own new workers back, or that IBM never grew, does not count: the next
	// one carries its number again. WorkersUpToDate's messages and the events name the cycle in flight by its number
	// (status.disruption.surge.cycle), one above this count when it began.
	// +optional
	// +kubebuilder:validation:Minimum=0
	CompletedCycles *int32 `json:"completedCycles,omitempty"`

	// surgeHold says why CAPIBM starts no surge cycle now; absent while nothing holds the surge path.
	// +optional
	SurgeHold PoolSurgeHold `json:"surgeHold,omitempty,omitzero"`
}

// PoolSurgeHoldReason is why the surge path waits.
// +kubebuilder:validation:Enum=SurgeRefused;SurgeWorkerFailed;SurgeWorkerStuck;SurgeNotApplied
type PoolSurgeHoldReason string

const (
	// PoolSurgeHoldSurgeRefused means that IBM refused the resize that grows the pool (quota, subnet addresses, any code),
	// or that IBM's pool did not show it after 4 requests, whether IBM's answers to them were lost or IBM accepted them.
	PoolSurgeHoldSurgeRefused PoolSurgeHoldReason = "SurgeRefused"
	// PoolSurgeHoldSurgeWorkerFailed means that a worker IBM added for the surge reached a definitive failed state.
	PoolSurgeHoldSurgeWorkerFailed PoolSurgeHoldReason = "SurgeWorkerFailed"
	// PoolSurgeHoldSurgeWorkerStuck means that a worker IBM added for the surge was not available an hour after the resize,
	// IBM still working on it.
	PoolSurgeHoldSurgeWorkerStuck PoolSurgeHoldReason = "SurgeWorkerStuck"
	// PoolSurgeHoldSurgeNotApplied means that IBM created the surge workers on another version or operating system than a
	// replacement with update=true gives.
	PoolSurgeHoldSurgeNotApplied PoolSurgeHoldReason = "SurgeNotApplied"
)

// PoolSurgeHold is what holds the surge path, and until when.
// +kubebuilder:validation:MinProperties=1
type PoolSurgeHold struct {
	// reason is SurgeRefused (IBM refused the resize that grows the pool, or its pool did not show it after 4 requests,
	// whether IBM's answers were lost or IBM accepted them), SurgeWorkerFailed (a surge worker reached a
	// definitive failed state), SurgeWorkerStuck (a surge worker was not available an hour after the resize, IBM still
	// working on it) or SurgeNotApplied (IBM created surge workers on another version or operating system than a
	// replacement with update=true gives).
	// +required
	Reason PoolSurgeHoldReason `json:"reason,omitempty"`

	// attempts counts the consecutive surges that ended so. A cycle that completes clears the hold, and a change of the
	// owner's rollout inputs (inputsHash) starts the count again; CAPIBM's own writes to the pool
	// (spec.providerIDList, which every surge and its give-back change) do not.
	// +required
	// +kubebuilder:validation:Minimum=1
	Attempts int32 `json:"attempts,omitempty"`

	// lastAttemptTime is when the latest of them ended.
	// +required
	LastAttemptTime metav1.Time `json:"lastAttemptTime,omitempty,omitzero"`

	// retryTime is when CAPIBM tries the surge again (3, 6, 12, 24, 48, then every 60 minutes); absent for
	// SurgeNotApplied, which waits for a change of the owner's rollout inputs or of the version IBM offers (version).
	// +optional
	RetryTime metav1.Time `json:"retryTime,omitempty,omitzero"`

	// inputsHash identifies the owner's rollout inputs when the hold began: the SHA-256, in lower-case hex, of
	// spec.rollout (after and strategy), spec.workerUpdates.policy and spec.operatingSystem. A different hash ends the
	// hold at once. It is not metadata.generation, because CAPIBM changes the generation itself whenever it rewrites
	// spec.providerIDList, which every surge and every give-back does.
	// +required
	// +kubebuilder:validation:MinLength=64
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	InputsHash string `json:"inputsHash,omitempty"`

	// version is, for SurgeNotApplied, the newest worker version IBM listed for the pool (status.targetWorkerVersion)
	// when the hold began: the hold ends once IBM lists another one.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Version string `json:"version,omitempty"`

	// message is the cause of the hold on one line, which WorkersUpToDate repeats for as long as the hold lasts: for
	// SurgeRefused IBM's answer to the resize (HTTP status, IBM's code and description), or, after 4 requests IBM's pool
	// did not show, that and IBM's answer to the latest (or that IBM accepted it); for SurgeWorkerFailed and
	// SurgeWorkerStuck the surge workers with IBM's state and lifecycle message, or the zones that got no new worker;
	// for SurgeNotApplied the surge workers with the version and operating system IBM gave them. It never carries IBM's
	// incident ID, which changes with every call (the Warning event has it).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Message string `json:"message,omitempty"`
}

// SurgeCycleStatus is the growth of one surge cycle of a rolling update.
// +kubebuilder:validation:MinProperties=1
type SurgeCycleStatus struct {
	// baseSizePerZone is the size per zone the pool returns to at the end of the cycle: the MachinePool's when the
	// cycle began, raised when the MachinePool asks for more workers during the cycle, in the write that precedes the
	// resize to the larger size (or once IBM's pool shows it), so that the record and the surge-cycle annotation never
	// name a base below the size IBM was last asked for, nor one IBM was never asked for. sizePerZoneBefore keeps the
	// size the cycle began with.
	// +required
	// +kubebuilder:validation:Minimum=1
	BaseSizePerZone int32 `json:"baseSizePerZone,omitempty"`

	// sizePerZoneBefore is the pool's size per zone when the cycle began, which every zone of the pool then held:
	// baseSizePerZone before a growth of the MachinePool raised it, never changed during the cycle. While every zone
	// still holds that many live workers that are not the cycle's own, the pool has lost no worker it had before the
	// cycle, and a removal that only gives back the cycle's new workers goes even while another worker of the pool is
	// not available; once a zone holds fewer, every removal of the cycle keeps at least the desired workers minus
	// maxUnavailable available. Absent in a cycle recorded without it, which reads baseSizePerZone in its place.
	// +optional
	// +kubebuilder:validation:Minimum=1
	SizePerZoneBefore int32 `json:"sizePerZoneBefore,omitempty"`

	// surgePerZone is the number of workers per zone the cycle adds: maxSurge resolved, at most the most due workers of
	// any zone. IBM is asked for baseSizePerZone + surgePerZone workers per zone, an absolute size, so a request sent
	// again never grows the pool twice.
	// +required
	// +kubebuilder:validation:Minimum=1
	SurgePerZone int32 `json:"surgePerZone,omitempty"`

	// newestWorkerBefore is the ID of the pool's newest worker when the cycle began. IBM's worker IDs grow with age, so
	// every worker of the pool with a higher ID was created by IBM after it: the cycle's own.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	NewestWorkerBefore string `json:"newestWorkerBefore,omitempty"`

	// resizeRequestTime is when CAPIBM last sent the resize that grows the pool; written before it is sent. A resize
	// IBM's pool does not show 3 minutes later is sent again, with the same size, at most 3 times (resizeRequests).
	// +optional
	ResizeRequestTime metav1.Time `json:"resizeRequestTime,omitempty,omitzero"`

	// resizeRequests counts how many times this cycle sent its latest growth size again because IBM's pool did not show
	// it 3 minutes after the request before (and not before a rate limit's Retry-After, rateLimitRetryTime), whether
	// IBM's answer to that request was lost (a timeout or another failure without an answer, a server error, a rate
	// limit, or a status CAPIBM has no rule for) or IBM accepted it. A growth of the MachinePool folded into the cycle
	// starts the count again. Once it reaches 3 the cycle sends that size no more: when IBM's pool still shows no sign
	// of the growth 3 minutes after the last request, the cycle ends, releasing the Cluster's disruption token, and
	// status.rollout.surgeHold holds the surge path as SurgeRefused with IBM's latest answer, retried with its backoff.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ResizeRequests int32 `json:"resizeRequests,omitempty"`

	// resizeBackRequests counts the requests this cycle sent to resize the pool back to baseSizePerZone once its workers
	// were removed. A request IBM's pool does not show is sent again 3, 6, 12, 24 and 48 minutes after the one before,
	// then every 60 minutes, and not before a rate limit's Retry-After (rateLimitRetryTime). A base raised for a
	// MachinePool that asks for more workers starts the count again. Once the cycle has sent 4 without IBM's pool
	// showing the base, it releases the Cluster's disruption token (the resize removes no worker, so another pool may
	// remove workers meanwhile) and keeps its record until IBM's pool does.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ResizeBackRequests int32 `json:"resizeBackRequests,omitempty"`

	// lastResizeError is IBM's answer to the cycle's latest resize request (the growth or the resize back) when it did
	// not say whether IBM took the request: a timeout or another failure without an answer, a server error, a rate limit,
	// or a status CAPIBM has no rule for. It is on one line, with the HTTP status, IBM's code and IBM's description, and
	// never IBM's incident ID. WorkersUpToDate repeats it while IBM's pool does not show the size asked for. A request
	// IBM answers clears it, and so does the end of the growth or a raised base.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	LastResizeError string `json:"lastResizeError,omitempty"`

	// rateLimitRetryTime is the earliest time CAPIBM sends the cycle's next resize request (the growth sent again or the
	// resize back) after IBM answered the latest with HTTP 429: the time of that answer plus IBM's Retry-After, at least
	// 30 seconds. Absent while the latest answer was not a 429. Not in the surge-cycle annotation, so a cycle rebuilt
	// after clusterctl move may send one request before it.
	// +optional
	RateLimitRetryTime metav1.Time `json:"rateLimitRetryTime,omitempty,omitzero"`

	// targetWorkerVersion is status.targetWorkerVersion when the cycle began: the newest worker version IBM listed for
	// the pool, which the cycle's new workers are expected to get. The cycle judges its new workers against it, so that
	// a fix pack IBM publishes while the cycle runs is not held against workers IBM created before it existed; the next
	// cycle replaces them if they are due. Absent when IBM listed none, and in a cycle rebuilt from the surge-cycle
	// annotation, which does not carry it (then status.targetWorkerVersion is read instead).
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	TargetWorkerVersion string `json:"targetWorkerVersion,omitempty"`

	// extraRemovalRounds counts the removal rounds this cycle ran for the zones that held more than baseSizePerZone once
	// every chosen worker was deleted: zones IBM added workers to after the cycle's removal, and zones whose worker IBM
	// did not take the removal of and that the cycle left out, which then kept the cycle's new worker as well. CAPIBM
	// never resizes the pool above its base for them (the normal scale-down would then remove a worker that is not due)
	// and removes the cycle's own workers there by name, by their IDs, in at most one round: should a zone still hold more
	// than the base after it (IBM added workers again, or IBM did not take the round's removal of a worker that too few
	// available workers then kept from being sent again), the cycle holds (WorkersUpToDate WaitingForPoolSize, the
	// Cluster's disruption token released) until the zone is back at the base. Not in the surge-cycle annotation, so a
	// cycle rebuilt after clusterctl move may run one more round.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ExtraRemovalRounds int32 `json:"extraRemovalRounds,omitempty"`

	// cycle is the number of this cycle in its rollout: status.rollout.completedCycles + 1 when the cycle began, written
	// with the record before the growth is sent and never changed afterwards. WorkersUpToDate's messages ("cycle 2") and
	// the SurgeRequested, SurgeCompleted and SurgeRefillIncomplete events name it. Not in the surge-cycle annotation: a
	// cycle rebuilt after clusterctl move, whose status.rollout counts restart, takes status.rollout.completedCycles + 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Cycle int32 `json:"cycle,omitempty"`
}

// WorkerVersionCount is the number of workers on one IBM version.
type WorkerVersionCount struct {
	// version is IBM's worker version, for example "1.36.5_1540" or "4.21.40_1540_openshift".
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Version string `json:"version,omitempty"`

	// count is the number of workers on that version.
	// +required
	// +kubebuilder:validation:Minimum=1
	Count int32 `json:"count,omitempty"`
}

// WorkerOperatingSystemCount is the number of workers that run one operating system.
type WorkerOperatingSystemCount struct {
	// operatingSystem is IBM's operating system of the workers, for example UBUNTU_24_64 or RHCOS.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	OperatingSystem string `json:"operatingSystem,omitempty"`

	// count is the number of workers that run it.
	// +required
	// +kubebuilder:validation:Minimum=1
	Count int32 `json:"count,omitempty"`
}

// OperatingSystemUpdateRequest is the latest change of a pool's operating system that CAPIBM sent to IBM.
// +kubebuilder:validation:MinProperties=1
type OperatingSystemUpdateRequest struct {
	// operatingSystem is the operating system the request asked for (spec.operatingSystem when it was sent).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	OperatingSystem string `json:"operatingSystem,omitempty"`

	// lastRequestTime is when the latest request for this operating system was sent.
	// +required
	LastRequestTime metav1.Time `json:"lastRequestTime,omitempty,omitzero"`

	// attempts counts the requests sent for this operating system. A request is sent again when IBM's pool still
	// reports another operating system a grace period after it, or an hour after IBM refused it (HTTP 400 or 403); a new
	// spec.operatingSystem is sent at once and counts from 1.
	// +required
	// +kubebuilder:validation:Minimum=1
	Attempts int32 `json:"attempts,omitempty"`
}

// WorkerDisruptionOperation is what removes the workers.
// +kubebuilder:validation:Enum=Replace;ScaleDown;DeletePool;Surge
type WorkerDisruptionOperation string

const (
	// WorkerDisruptionOperationReplace replaces a due worker in place (rollout with maxSurge 0): replaceWorker with
	// update=true.
	WorkerDisruptionOperationReplace WorkerDisruptionOperation = "Replace"
	// WorkerDisruptionOperationScaleDown shrinks the pool: CAPIBM removes the workers it chose by name, then resizes the
	// pool to the size its zones hold, which removes no worker.
	WorkerDisruptionOperationScaleDown WorkerDisruptionOperation = "ScaleDown"
	// WorkerDisruptionOperationDeletePool removes the whole pool.
	WorkerDisruptionOperationDeletePool WorkerDisruptionOperation = "DeletePool"
	// WorkerDisruptionOperationSurge replaces due workers through a surge cycle (rollout with maxSurge above 0): CAPIBM
	// grows the pool by maxSurge workers per zone, then drains and removes the due workers by name, and resizes the pool
	// back, which removes no worker.
	WorkerDisruptionOperationSurge WorkerDisruptionOperation = "Surge"
)

// WorkerDisruptionPhase is the current step of a disruption.
// +kubebuilder:validation:Enum=Surging;Draining;WaitingForVolumeDetach;WaitingForIBM;WaitingForRemoval;WaitingForReplacement
type WorkerDisruptionPhase string

const (
	// WorkerDisruptionPhaseSurging is the first phase of a Surge: CAPIBM asked IBM to grow the pool and waits until the
	// new workers are deployed, healthy and their Nodes Ready for minReadySeconds, for at most an hour after the resize,
	// and without a limit while the workload cluster is not connected (no Node can be read Ready then, which is no sign
	// that IBM is stuck); once they are, it also waits here, without a limit, while removing the due workers would leave
	// fewer available workers than the desired minus maxUnavailable (a worker that is not due is broken) or another pool
	// holds the Cluster's disruption token.
	WorkerDisruptionPhaseSurging WorkerDisruptionPhase = "Surging"
	// WorkerDisruptionPhaseDraining cordons the Nodes and evicts their pods.
	WorkerDisruptionPhaseDraining WorkerDisruptionPhase = "Draining"
	// WorkerDisruptionPhaseWaitingForVolumeDetach waits until the drained Nodes have no attached volumes.
	WorkerDisruptionPhaseWaitingForVolumeDetach WorkerDisruptionPhase = "WaitingForVolumeDetach"
	// WorkerDisruptionPhaseWaitingForIBM is the IBM call (replaceWorker, resizeWorkerPool, removeWorker or removeWorkerPool).
	WorkerDisruptionPhaseWaitingForIBM WorkerDisruptionPhase = "WaitingForIBM"
	// WorkerDisruptionPhaseWaitingForRemoval waits until IBM lists the workers as deleted.
	WorkerDisruptionPhaseWaitingForRemoval WorkerDisruptionPhase = "WaitingForRemoval"
	// WorkerDisruptionPhaseWaitingForReplacement waits until the replacement Node is Ready for minReadySeconds; for a
	// Surge, until IBM's resize back has re-created the workers maxUnavailable let the cycle remove and the workers the
	// cycle created are available (never for a worker it did not create), for at most 60 minutes.
	WorkerDisruptionPhaseWaitingForReplacement WorkerDisruptionPhase = "WaitingForReplacement"
)

// WorkerDisruptionStatus is one worker-removing operation and its progress.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="has(self.workerIDs) || self.operation == 'Surge'",message="workerIDs is required for every operation but Surge"
type WorkerDisruptionStatus struct {
	// operation is Replace (in-place rollout), Surge (surge rollout), ScaleDown or DeletePool.
	// +required
	Operation WorkerDisruptionOperation `json:"operation,omitempty"`

	// phase is the current step. It is a bounded enum of the steps of one in-flight operation, not an object lifecycle
	// phase (the Draining, WorkersUpToDate and Deleting conditions carry the state), so .golangci-kal.yml excludes it
	// from the nophase rule.
	// +required
	Phase WorkerDisruptionPhase `json:"phase,omitempty"`

	// workerIDs are the IBM workers being removed: for Replace, the in-place batch (one worker, or up to the rollout's
	// maxUnavailable; a worker that is no longer due and whose replace IBM did not take is left out); the workers
	// CAPIBM chose for ScaleDown; all for DeletePool; for Surge, the due workers the cycle plans to remove while
	// Surging, then the workers it drains and removes (due workers and its own surge workers). Required for every
	// operation but Surge, whose cycle can reach its resize back with no worker left to remove.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=500
	// +kubebuilder:validation:items:MaxLength=128
	WorkerIDs []string `json:"workerIDs,omitempty"`

	// drainStartTime is when the first Node of this operation was cordoned (also kept on the Node, in its
	// drain-start-time marker).
	// +optional
	DrainStartTime metav1.Time `json:"drainStartTime,omitempty,omitzero"`

	// volumeDetachStartTime is when CAPIBM began to wait for the volumes of the drained Nodes to detach: the first time
	// it recorded phase WaitingForVolumeDetach for this operation. MachinePool
	// spec.template.spec.deletion.nodeVolumeDetachTimeoutSeconds counts from it, as Cluster API counts it from a
	// Machine's status.deletion.waitForNodeVolumeDetachStartTime, so a long drain never uses up the detach wait. A pod
	// that comes back sends the operation to Draining again and keeps this time, as Cluster API keeps its own.
	// +optional
	VolumeDetachStartTime metav1.Time `json:"volumeDetachStartTime,omitempty,omitzero"`

	// ibmRequestTime is when CAPIBM sent the IBM call (replaceWorker, resizeWorkerPool, removeWorker or removeWorkerPool).
	// +optional
	IBMRequestTime metav1.Time `json:"ibmRequestTime,omitempty,omitzero"`

	// surge is the growth of a Surge operation, written before CAPIBM sends the resize that grows the pool; absent for
	// every other operation. A pool deletion that takes the operation over drops it.
	// +optional
	Surge SurgeCycleStatus `json:"surge,omitempty,omitzero"`
}

// MissingWorker is a worker the latest listing omitted without a deleted record.
type MissingWorker struct {
	// workerID is the IBM worker ID.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	WorkerID string `json:"workerID,omitempty"`

	// firstMissingTime is the time of the first listing that omitted it.
	// +required
	FirstMissingTime metav1.Time `json:"firstMissingTime,omitempty,omitzero"`
}

// ObservedPoolZone is one observed zone.
type ObservedPoolZone struct {
	// name is the zone.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=40
	Name string `json:"name,omitempty"`

	// workerCount is IBM's worker count for the zone (it lags pool.workerCount while workers provision, as observed on
	// IBM Cloud).
	// +optional
	// +kubebuilder:validation:Minimum=0
	WorkerCount *int32 `json:"workerCount,omitempty"`
}

// IBMCloudManagedMachinePoolInitializationStatus is the CAPI v1beta2 contract block.
// +kubebuilder:validation:MinProperties=1
type IBMCloudManagedMachinePoolInitializationStatus struct {
	// provisioned is true once the IBM pool exists; sticky. It is a *bool because the CAPI InfraMachinePool contract
	// defines it so (a KAL exclusion in .golangci-kal.yml).
	// +optional
	Provisioned *bool `json:"provisioned,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:path=ibmcloudmanagedmachinepools,scope=Namespaced,categories=cluster-api,shortName=ibmcmmp
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".metadata.labels.cluster\\.x-k8s\\.io/cluster-name",description="Cluster to which this IBMCloudManagedMachinePool belongs"
// +kubebuilder:printcolumn:name="Pool",type="string",JSONPath=".spec.poolName",description="IBM worker pool name"
// +kubebuilder:printcolumn:name="Flavor",type="string",JSONPath=".spec.flavor",description="VPC worker flavor"
// +kubebuilder:printcolumn:name="Replicas",type="integer",JSONPath=".status.replicas",description="IBM workers in the pool that are not deleted"
// +kubebuilder:printcolumn:name="Ready",type="boolean",JSONPath=".status.ready",description="The IBM pool exists"
// +kubebuilder:printcolumn:name="Updates",type="integer",JSONPath=".status.workersWithUpdateAvailable",description="Workers with a newer minor or fix pack available"
// +kubebuilder:printcolumn:name="Policy",type="string",priority=1,JSONPath=".spec.workerUpdates.policy",description="Update policy for worker minors and fix packs (omitted means Manual)"
// +kubebuilder:printcolumn:name="OS",type="string",priority=1,JSONPath=".status.operatingSystem",description="IBM's operating system of the pool"
// +kubebuilder:printcolumn:name="Due",type="integer",priority=1,JSONPath=".status.rollout.dueWorkers",description="Workers due for replacement"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Time duration since creation of IBMCloudManagedMachinePool"

// IBMCloudManagedMachinePool is the InfraMachinePool of an IBM Cloud managed (IKS or ROKS) cluster: one IBM worker pool.
type IBMCloudManagedMachinePool struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec is the desired worker pool.
	// +required
	Spec IBMCloudManagedMachinePoolSpec `json:"spec,omitempty,omitzero"`

	// status is the observed state.
	// +optional
	Status IBMCloudManagedMachinePoolStatus `json:"status,omitempty,omitzero"`
}

// +kubebuilder:object:root=true

// IBMCloudManagedMachinePoolList contains a list of IBMCloudManagedMachinePool.
type IBMCloudManagedMachinePoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []IBMCloudManagedMachinePool `json:"items"`
}

// GetConditions returns the v1beta2 conditions of the IBMCloudManagedMachinePool. It implements the CAPI
// conditions.Getter interface, so util/conditions and the patch helper can read the conditions.
func (r *IBMCloudManagedMachinePool) GetConditions() []metav1.Condition {
	return r.Status.Conditions
}

// SetConditions replaces the v1beta2 conditions of the IBMCloudManagedMachinePool with conditions. It implements the CAPI
// conditions.Setter interface; callers normally use util/conditions.Set instead of calling it directly.
func (r *IBMCloudManagedMachinePool) SetConditions(conditions []metav1.Condition) {
	r.Status.Conditions = conditions
}
