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
)

// Entitlement marks an OpenShift pool as covered by an existing OpenShift licence (Cloud Pak).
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
	// WorkerUpdatePolicyAutomatic replaces a worker, drained and one at a time per Cluster, once it runs a minor below the
	// control plane's or IBM reports a newer fix pack for it, once spec.operatingSystem asks for another operating
	// system, and once a CA rotation of the control plane waits for it, as soon as every disruption check allows. Every
	// replacement takes IBM's update.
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

	// entitlement is OCPEntitled for OpenShift pools covered by a Cloud Pak licence; omitted means none.
	// OpenShift only (controller guard). Immutable.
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
	// operating system is spec.workerUpdates.policy's: under Automatic CAPIBM replaces them, one at a time and drained;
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
	// (CARotationWaitingForRollout), until spec.rollout.after is set to a time that has passed, which replaces them with
	// update=true onto the control plane's minor and IBM's newest fix pack of it. IBM lets workers lag the control
	// plane by at most 2 minors on IKS and 1 on OpenShift, and CAPIBM never forces a control plane update past that
	// (the control plane's VersionUpToDate, BlockedByWorkerSkew, names the pools to roll), so a Manual OpenShift pool
	// needs a rollout before every second control plane minor upgrade and a Manual IKS pool before every third.
	// Automatic: CAPIBM replaces such workers itself, one at a time per Cluster and drained, once the control plane
	// update has finished and every disruption check allows it, and so it does the workers of a change of
	// spec.operatingSystem and of a CA rotation; every replacement takes IBM's update (update=true).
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

// PoolRolloutSpec controls worker rollouts. A surge setting (maxSurgePerZone) can be added later; maxUnavailable is
// fixed at one worker per Cluster and the name is reserved.
// +kubebuilder:validation:MinProperties=1
type PoolRolloutSpec struct {
	// after is a trigger time: once it has passed, every worker whose Node was created before it is replaced, one at
	// a time and drained, with update=true, whatever spec.workerUpdates.policy says: IBM gives the replacement the
	// control plane minor (confirmed by IBM's IKS API team) and, per IBM's CLI reference, the newest IBM fix pack of it.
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
	// it never joined the cluster as a Node, so that the rotation does not wait on it for good.
	// Workers created after it are never replaced because of it; to roll again, set a later time (CAPIBM never clears
	// or rewrites the field). RFC 3339, for example "2026-11-20T09:00:00Z".
	// CAPI never reads this field (MachinePool has no rollout field, and the only rollout.after accessor is the control
	// plane's, used by topology); `clusterctl alpha rollout restart` supports only MachineDeployment and
	// KubeadmControlPlane, so users set it with kubectl patch (the book gives the command). A CA rotation of an
	// Automatic pool needs no rollout.after: CAPIBM replaces its workers through the same drained path.
	// +optional
	After metav1.Time `json:"after,omitempty,omitzero"`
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
}

// PoolCARotationStatus is a pool's part of a CA rotation.
// +kubebuilder:validation:MinProperties=1
type PoolCARotationStatus struct {
	// workersCreatedBefore is the cutoff this count is for: the control plane's
	// status.certificateAuthority.rotation.replaceWorkersCreatedBefore when the pool counted.
	// +required
	WorkersCreatedBefore metav1.Time `json:"workersCreatedBefore,omitempty,omitzero"`

	// workersToReplace counts the pool's workers that IBM created before workersCreatedBefore, plus a replace of this
	// pool in flight; 0 means the pool is done. IBM reports no creation date for a worker, so CAPIBM tells them by their
	// Node's creationTimestamp and by IBM's listing of the cluster's workers at the start of the rotation (the control
	// plane's status.certificateAuthority.rotation.workers): a worker that never joined the cluster as a Node is
	// counted too, because IBM's rotate counts every worker it lists.
	// +required
	// +kubebuilder:validation:Minimum=0
	WorkersToReplace *int32 `json:"workersToReplace,omitempty"`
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
// +kubebuilder:validation:Enum=Replace;ScaleDown;DeletePool
type WorkerDisruptionOperation string

const (
	// WorkerDisruptionOperationReplace replaces one worker (rollout).
	WorkerDisruptionOperationReplace WorkerDisruptionOperation = "Replace"
	// WorkerDisruptionOperationScaleDown shrinks the pool: CAPIBM removes the workers it chose by name, then resizes the
	// pool to the size its zones hold, which removes no worker.
	WorkerDisruptionOperationScaleDown WorkerDisruptionOperation = "ScaleDown"
	// WorkerDisruptionOperationDeletePool removes the whole pool.
	WorkerDisruptionOperationDeletePool WorkerDisruptionOperation = "DeletePool"
)

// WorkerDisruptionPhase is the current step of a disruption.
// +kubebuilder:validation:Enum=Draining;WaitingForVolumeDetach;WaitingForIBM;WaitingForRemoval;WaitingForReplacement
type WorkerDisruptionPhase string

const (
	// WorkerDisruptionPhaseDraining cordons the Nodes and evicts their pods.
	WorkerDisruptionPhaseDraining WorkerDisruptionPhase = "Draining"
	// WorkerDisruptionPhaseWaitingForVolumeDetach waits until the drained Nodes have no attached volumes.
	WorkerDisruptionPhaseWaitingForVolumeDetach WorkerDisruptionPhase = "WaitingForVolumeDetach"
	// WorkerDisruptionPhaseWaitingForIBM is the IBM call (replaceWorker, resizeWorkerPool, removeWorker or removeWorkerPool).
	WorkerDisruptionPhaseWaitingForIBM WorkerDisruptionPhase = "WaitingForIBM"
	// WorkerDisruptionPhaseWaitingForRemoval waits until IBM lists the workers as deleted.
	WorkerDisruptionPhaseWaitingForRemoval WorkerDisruptionPhase = "WaitingForRemoval"
	// WorkerDisruptionPhaseWaitingForReplacement waits until the replacement Node is Ready for minReadySeconds.
	WorkerDisruptionPhaseWaitingForReplacement WorkerDisruptionPhase = "WaitingForReplacement"
)

// WorkerDisruptionStatus is one worker-removing operation and its progress.
// +kubebuilder:validation:MinProperties=1
type WorkerDisruptionStatus struct {
	// operation is Replace (rollout), ScaleDown or DeletePool.
	// +required
	Operation WorkerDisruptionOperation `json:"operation,omitempty"`

	// phase is the current step. It is a bounded enum of the steps of one in-flight operation, not an object lifecycle
	// phase (the Draining, WorkersUpToDate and Deleting conditions carry the state), so .golangci-kal.yml excludes it
	// from the nophase rule.
	// +required
	Phase WorkerDisruptionPhase `json:"phase,omitempty"`

	// workerIDs are the IBM workers being removed (one for Replace; the workers CAPIBM chose for ScaleDown; all for
	// DeletePool).
	// +required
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
