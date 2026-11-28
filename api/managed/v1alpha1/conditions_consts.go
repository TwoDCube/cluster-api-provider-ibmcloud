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
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// This file is the condition catalogue of the kinds in this package. Only condition types and reasons live here; IBM
// text goes into the condition message, never into a reason, so reasons stay stable CamelCase tokens that tooling can
// match.
//
// Naming follows the CAPI v1beta2 constants (for example ClusterInfrastructureReadyReason,
// ClusterDeletingWaitingForWorkersDeletionReason, KubeadmControlPlaneNotRollingOutReason):
//   - a condition type is <Kind><Condition>Condition;
//   - a reason is <Kind><Condition><Reason>Reason;
//   - where the reason starts with the condition's last word, that word is written once (Ready on NetworkReady is
//     IBMCloudManagedClusterNetworkReadyReason, DrainingNode on Draining is IBMCloudManagedMachinePoolDrainingNodeReason);
//   - a reason Not<Condition> is <Kind>Not<Condition>Reason.
//
// The binding reasons of the control plane are about which IBM cluster an object stands for, never about IAM
// credentials. No condition of this API names a credential identity, so that per-cluster credentials can be added
// later without renaming any of them.

// IBMCloudManagedCluster conditions and reasons.
const (
	// IBMCloudManagedClusterReadyCondition is the summary of IBMCloudManagedClusterNetworkReadyCondition, computed with
	// util/conditions.SetSummaryCondition.
	IBMCloudManagedClusterReadyCondition = clusterv1.ReadyCondition

	// IBMCloudManagedClusterNetworkReadyCondition is True once the resource group, the VPC, the subnet of every zone and
	// the security groups of spec.securityGroups resolved and match each other. Informational messages (no public
	// gateway, fewer than 16 free addresses, a security group that no longer resolves after it resolved once) do not make
	// it False.
	IBMCloudManagedClusterNetworkReadyCondition = "NetworkReady"

	// IBMCloudManagedClusterNetworkReadyReason surfaces when every network reference resolved and validated.
	IBMCloudManagedClusterNetworkReadyReason = clusterv1.ReadyReason

	// IBMCloudManagedClusterNetworkReadyResourceGroupNotFoundReason surfaces when spec.resourceGroup.id names no resource
	// group the controller can see.
	IBMCloudManagedClusterNetworkReadyResourceGroupNotFoundReason = "ResourceGroupNotFound"

	// IBMCloudManagedClusterNetworkReadyVPCNotFoundReason surfaces when spec.vpc names no VPC in the region.
	IBMCloudManagedClusterNetworkReadyVPCNotFoundReason = "VPCNotFound"

	// IBMCloudManagedClusterNetworkReadySubnetNotFoundReason surfaces when a zone's subnet does not exist.
	IBMCloudManagedClusterNetworkReadySubnetNotFoundReason = "SubnetNotFound"

	// IBMCloudManagedClusterNetworkReadySubnetNotInVPCReason surfaces when a zone's subnet belongs to another VPC.
	IBMCloudManagedClusterNetworkReadySubnetNotInVPCReason = "SubnetNotInVPC"

	// IBMCloudManagedClusterNetworkReadySubnetZoneMismatchReason surfaces when a zone's subnet lives in another zone.
	IBMCloudManagedClusterNetworkReadySubnetZoneMismatchReason = "SubnetZoneMismatch"

	// IBMCloudManagedClusterNetworkReadySubnetNameAmbiguousReason surfaces when a subnet given by name matches more than
	// one subnet, so the user has to give its id.
	IBMCloudManagedClusterNetworkReadySubnetNameAmbiguousReason = "SubnetNameAmbiguous"

	// IBMCloudManagedClusterNetworkReadySecurityGroupNotFoundReason surfaces when a security group of
	// spec.securityGroups does not exist (by id) or no group of the VPC has its name.
	IBMCloudManagedClusterNetworkReadySecurityGroupNotFoundReason = "SecurityGroupNotFound"

	// IBMCloudManagedClusterNetworkReadySecurityGroupNotInVPCReason surfaces when a security group of spec.securityGroups
	// belongs to another VPC: IBM applies only groups of the cluster's VPC to its workers.
	IBMCloudManagedClusterNetworkReadySecurityGroupNotInVPCReason = "SecurityGroupNotInVPC"

	// IBMCloudManagedClusterNetworkReadySecurityGroupNameAmbiguousReason surfaces when a security group given by name
	// matches more than one group of the VPC, so the user has to give its id.
	IBMCloudManagedClusterNetworkReadySecurityGroupNameAmbiguousReason = "SecurityGroupNameAmbiguous"

	// IBMCloudManagedClusterNetworkReadySecurityGroupListedTwiceReason surfaces when two entries of spec.securityGroups,
	// one by id and one by name, name the same security group.
	IBMCloudManagedClusterNetworkReadySecurityGroupListedTwiceReason = "SecurityGroupListedTwice"

	// IBMCloudManagedClusterNetworkReadyIBMAPIErrorReason surfaces any other classified IBM Cloud API error; the message
	// names the call and its HTTP status, never IBM's free text or trace ID, which change with every answer.
	IBMCloudManagedClusterNetworkReadyIBMAPIErrorReason = "IBMAPIError"

	// IBMCloudManagedClusterPausedCondition reports whether reconciliation is paused (util/paused).
	IBMCloudManagedClusterPausedCondition = clusterv1.PausedCondition
)

// IBMCloudManagedMachinePool conditions and reasons: Ready and Paused.
const (
	// IBMCloudManagedMachinePoolReadyCondition is the summary of IBMCloudManagedMachinePoolWorkerPoolReadyCondition only: a
	// minor or fix pack waiting under the Manual policy must not make a healthy pool look broken.
	IBMCloudManagedMachinePoolReadyCondition = clusterv1.ReadyCondition

	// IBMCloudManagedMachinePoolPausedCondition reports whether reconciliation is paused (util/paused).
	IBMCloudManagedMachinePoolPausedCondition = clusterv1.PausedCondition
)

// WorkerPoolReady reports whether the IBM pool exists with the desired size and ready workers.
const (
	// IBMCloudManagedMachinePoolWorkerPoolReadyCondition is True when the size per zone matches, every worker of the pool
	// is ready and the count equals the desired replicas.
	IBMCloudManagedMachinePoolWorkerPoolReadyCondition = "WorkerPoolReady"

	// IBMCloudManagedMachinePoolWorkerPoolReadyReason surfaces when the pool has the desired size and every worker is ready.
	IBMCloudManagedMachinePoolWorkerPoolReadyReason = clusterv1.ReadyReason

	// IBMCloudManagedMachinePoolWorkerPoolReadyExternallyAutoscaledReason surfaces (True) when IBM reports the pool as
	// autoscaled; CAPIBM then does not resize it.
	IBMCloudManagedMachinePoolWorkerPoolReadyExternallyAutoscaledReason = "ExternallyAutoscaled"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForControlPlaneReason surfaces while the control plane has no IBM
	// cluster ID yet, or is not initialized and IBM does not list the pool yet: IBM creates a WithCluster pool
	// (spec.creation) together with the cluster, and CAPIBM creates any other pool once the control plane is
	// initialized.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForControlPlaneReason = "WaitingForControlPlane"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForInfrastructureReason surfaces while a zone of the pool is not yet
	// in IBMCloudManagedCluster status.zones.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForInfrastructureReason = "WaitingForInfrastructure"

	// IBMCloudManagedMachinePoolWorkerPoolReadyUnknownZoneReason surfaces when a zone of the pool is not a zone of the
	// IBMCloudManagedCluster.
	IBMCloudManagedMachinePoolWorkerPoolReadyUnknownZoneReason = "UnknownZone"

	// IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason surfaces when MachinePool replicas is not a
	// multiple of the number of zones; no IBM call is made.
	IBMCloudManagedMachinePoolWorkerPoolReadyReplicasNotDivisibleByZonesReason = "ReplicasNotDivisibleByZones"

	// IBMCloudManagedMachinePoolWorkerPoolReadyZeroReplicasNotSupportedReason surfaces for replicas 0 while zero-replica
	// pools are not allowed.
	IBMCloudManagedMachinePoolWorkerPoolReadyZeroReplicasNotSupportedReason = "ZeroReplicasNotSupported"

	// IBMCloudManagedMachinePoolWorkerPoolReadyInvalidForDistributionReason surfaces for a setting the cluster's
	// distribution does not support, such as entitlement on a Kubernetes cluster.
	IBMCloudManagedMachinePoolWorkerPoolReadyInvalidForDistributionReason = "InvalidForDistribution"

	// IBMCloudManagedMachinePoolWorkerPoolReadySubnetOverlapsNetworkPluginReason surfaces when the pool would put workers on
	// a zone subnet that overlaps a range the cluster's network plugin uses (OVN-Kubernetes on IBM Cloud: 100.64.0.0/16,
	// 100.88.0.0/16 and 169.254.64.0/18), where pod networking to and from those workers fails; CAPIBM does not create
	// the pool. The zones of the pool and their subnets are immutable, so the fix is a pool in other zones.
	IBMCloudManagedMachinePoolWorkerPoolReadySubnetOverlapsNetworkPluginReason = "SubnetOverlapsNetworkPlugin"

	// IBMCloudManagedMachinePoolWorkerPoolReadyPoolNameConflictReason surfaces on every IBMCloudManagedMachinePool of the
	// Cluster that claims the same poolName; none publishes or mutates.
	IBMCloudManagedMachinePoolWorkerPoolReadyPoolNameConflictReason = "PoolNameConflict"

	// IBMCloudManagedMachinePoolWorkerPoolReadyPoolConflictReason surfaces when the IBM pool with that name has another
	// flavor; it is not ours, so nothing is published, mutated or removed.
	IBMCloudManagedMachinePoolWorkerPoolReadyPoolConflictReason = "PoolConflict"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForClusterStateReason surfaces while the IBM cluster state does not
	// allow the pool mutation.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForClusterStateReason = "WaitingForClusterState"

	// IBMCloudManagedMachinePoolWorkerPoolReadyPoolNameBeingReleasedReason surfaces while IBM still lists a deleting or
	// deleted pool with that name (E0d39 lag).
	IBMCloudManagedMachinePoolWorkerPoolReadyPoolNameBeingReleasedReason = "PoolNameBeingReleased"

	// IBMCloudManagedMachinePoolWorkerPoolReadyCreatingReason surfaces while the pool is being created.
	IBMCloudManagedMachinePoolWorkerPoolReadyCreatingReason = "Creating"

	// IBMCloudManagedMachinePoolWorkerPoolReadyProvisioningReason surfaces while workers of the pool provision.
	IBMCloudManagedMachinePoolWorkerPoolReadyProvisioningReason = "Provisioning"

	// IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason surfaces while IBM resizes the pool.
	IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason = "Resizing"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWorkersNotReadyReason surfaces while some workers of the pool are not ready.
	IBMCloudManagedMachinePoolWorkerPoolReadyWorkersNotReadyReason = "WorkersNotReady"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForSettledClusterReason surfaces while another disruption of the
	// Cluster has not settled.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForSettledClusterReason = "WaitingForSettledCluster"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForClusterMinimumReason surfaces while IBM's minimum worker count
	// (E1437) blocks the resize.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForClusterMinimumReason = "WaitingForClusterMinimum"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForDisruptionTokenReason surfaces while another pool of the Cluster
	// holds the disruption token.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForDisruptionTokenReason = "WaitingForDisruptionToken"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason surfaces while the workload cluster is not
	// connected, before any cordon.
	IBMCloudManagedMachinePoolWorkerPoolReadyWaitingForWorkloadClusterReason = "WaitingForWorkloadCluster"

	// IBMCloudManagedMachinePoolWorkerPoolReadyDrainingNodeReason surfaces while a scale-down drains the workers it removes.
	IBMCloudManagedMachinePoolWorkerPoolReadyDrainingNodeReason = "DrainingNode"

	// IBMCloudManagedMachinePoolWorkerPoolReadyWorkerOperationStuckReason surfaces while a scale-down waits for IBM to
	// remove the workers it asked IBM to remove more than an hour ago. It is a report only: CAPIBM keeps waiting, with
	// the Nodes cordoned and the Cluster's disruption token held, because IBM retries an accepted worker operation until
	// it is done.
	IBMCloudManagedMachinePoolWorkerPoolReadyWorkerOperationStuckReason = "WorkerOperationStuck"

	// IBMCloudManagedMachinePoolWorkerPoolReadyAutoRebalanceDisabledReason surfaces while a zone of the IBM pool holds
	// fewer workers than the pool's size per zone, IBM changes none of them, and IBM's auto-rebalance is off in that
	// zone, so IBM does not add the missing workers (a worker removed by name, for example with `ibmcloud ks worker rm`,
	// turns it off). `ibmcloud ks worker-pool rebalance` adds them and turns auto-rebalance back on.
	IBMCloudManagedMachinePoolWorkerPoolReadyAutoRebalanceDisabledReason = "AutoRebalanceDisabled"

	// IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason surfaces when IBM refused a change of
	// spec.operatingSystem with HTTP 400 (setWorkerPoolOperatingSystem): the message carries IBM's explanation, for
	// example an operating system IBM does not offer for the cluster's version. CAPIBM makes no new IBM mutation of the
	// pool (no growth, scale-down or worker replacement; one in flight runs to its end) and sends the change again an
	// hour after the refused request, or at once when spec.operatingSystem changes: correct it, or remove it to keep the
	// pool's current operating system. IBM's refusal of a value at create is reported as any refusal of the create
	// (IBMAPIError here, or the control plane's IBMClusterProvisioned for the spec.creation WithCluster pool).
	IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason = "InvalidConfiguration"

	// IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason surfaces when IBM refused a change of
	// spec.operatingSystem with HTTP 403 (setWorkerPoolOperatingSystem). IBM documents that answer for a pool whose
	// operating system it does not change this way (for example RHEL to RHCOS on OpenShift, for which IBM's procedure is
	// a new pool); the same status also means a missing Operator role on Kubernetes Service. The message carries IBM's
	// explanation. CAPIBM makes no new IBM mutation of the pool and sends the change again an hour after the refused
	// request, or at once when spec.operatingSystem changes.
	IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason = "OperatingSystemChangeRefused"
)

// WorkersUpToDate reports whether the pool's workers run the control plane minor, the newest fix pack IBM offers them
// and the pool's operating system. It is not part of the Ready summary.
const (
	// IBMCloudManagedMachinePoolWorkersUpToDateCondition is True when no worker is due for replacement, none has an
	// update available, every worker runs the operating system IBM records for the pool, and no CA rotation of the
	// control plane waits for a worker of the pool (CARotationWaitingForRollout). It is also False (reason
	// RollingOut) while a change of the pool's operating system that CAPIBM requested is not yet in IBM's pool listing,
	// was not taken by IBM yet, or waits for a cluster state that allows it: the replacements follow once IBM's pool
	// shows the new operating system.
	IBMCloudManagedMachinePoolWorkersUpToDateCondition = "WorkersUpToDate"

	// IBMCloudManagedMachinePoolWorkersUpToDateReason surfaces when every worker is up to date.
	IBMCloudManagedMachinePoolWorkersUpToDateReason = clusterv1.UpToDateReason

	// IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason surfaces under the Manual policy while workers
	// can move to a newer fix pack of their minor, none runs a minor below the control plane's, and no due
	// spec.rollout.after asks for it.
	IBMCloudManagedMachinePoolWorkersUpToDatePatchUpdateAvailableReason = "PatchUpdateAvailable"

	// IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason surfaces under the Manual policy while workers
	// run a minor below the control plane's and no due spec.rollout.after asks for their replacement: the Manual policy
	// holds minors like fix packs. The message counts them and names their minors, names a newer fix pack of other
	// workers too, says how spec.rollout.after or the Automatic policy rolls them, that the pool runs several minors when
	// some workers run the control plane's minor already (IBM creates the workers it adds on the control plane's minor),
	// and that the next control plane minor upgrade waits for them when they would block it (BlockedByWorkerSkew).
	IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason = "MinorUpdateAvailable"

	// IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason surfaces while workers of the pool
	// run another operating system than IBM records for the pool and CAPIBM does not replace them for it: either
	// spec.operatingSystem does not name the pool's (it is omitted, which is no opinion, or IBM's pool does not show the
	// requested one), since CAPIBM replaces workers for their operating system only for the one spec.operatingSystem
	// names, or the pool keeps the Manual policy, under which CAPIBM replaces no worker on its own and the owner's
	// spec.rollout.after replaces them. The message names the operating systems and the fix.
	IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemUpdateAvailableReason = "OperatingSystemUpdateAvailable"

	// IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason surfaces under the Manual policy while
	// the control plane rotates the cluster's CA and workers of the pool that IBM created before the rotation's cutoff
	// (status.caRotation.workersCreatedBefore), those that never joined the cluster as a Node included, are not
	// replaced yet: CAPIBM replaces no worker of a Manual pool on its own, for a CA rotation neither, and IBM rotates to
	// the new CA only once every such worker is replaced. The
	// message counts them, names the cutoff, and says to set spec.rollout.after to a time after it (which replaces them,
	// drained, as spec.rollout.strategy says, onto the control plane's minor) or spec.workerUpdates.policy to Automatic;
	// with a spec.rollout.after ahead it names when that replaces them. status.caRotation.workersToReplace counts them
	// for the control plane.
	IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason = "CARotationWaitingForRollout"

	// IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemNotAppliedReason surfaces while a worker whose Node joined
	// after IBM's pool showed its operating system (status.operatingSystemObservedTime) runs another one: IBM did not give
	// the pool's operating system to a worker it created since, so a replacement would not change the operating system of
	// the others either. CAPIBM replaces no worker for its operating system while such a worker remains; replacements for
	// other reasons go on. The message names the workers and what to check.
	IBMCloudManagedMachinePoolWorkersUpToDateOperatingSystemNotAppliedReason = "OperatingSystemNotApplied"

	// IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason surfaces while a rollout is in progress between workers,
	// and while a change of the pool's operating system that CAPIBM requested is not yet in IBM's pool listing, was not
	// taken by IBM yet, or waits for a cluster state that allows it, also when no worker is due yet. Its message names
	// the progress, or the requested change and when CAPIBM asks IBM again.
	IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason = clusterv1.RollingOutReason

	// IBMCloudManagedMachinePoolWorkersUpToDateDrainingNodeReason surfaces while the worker to replace is drained.
	IBMCloudManagedMachinePoolWorkersUpToDateDrainingNodeReason = "DrainingNode"

	// IBMCloudManagedMachinePoolWorkersUpToDateReplacingWorkerReason surfaces while IBM replaces a worker.
	IBMCloudManagedMachinePoolWorkersUpToDateReplacingWorkerReason = "ReplacingWorker"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForReplacementReason surfaces while the replacement Node is not yet
	// Ready for minReadySeconds.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForReplacementReason = "WaitingForReplacement"

	// IBMCloudManagedMachinePoolWorkersUpToDateWorkersNotReadyReason surfaces while a replacement waits to start because
	// another worker of the pool is not deployed, healthy and Ready for minReadySeconds: a replacement completes only once
	// every worker of the pool is, so it starts only then, and a worker that stays broken holds the rollout of its own
	// pool instead of the disruption token of the whole Cluster. The message names the workers. A surge cycle that would take
	// the pool's available workers below the desired workers minus maxUnavailable reports it too, keeping its surge
	// workers up and the Cluster's disruption token released until the worker recovers. It is the token
	// WorkerPoolReady uses for workers of the pool that are not ready.
	IBMCloudManagedMachinePoolWorkersUpToDateWorkersNotReadyReason = "WorkersNotReady"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForControlPlaneUpgradeReason surfaces while the control plane is
	// pending or updating (a requested minor or an IBM patch), the control plane reports RollingOut, or the control
	// plane version is not known yet, before a replacement starts: a replacement already draining is not held by it.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForControlPlaneUpgradeReason = "WaitingForControlPlaneUpgrade"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterMinimumReason surfaces when IBM answered the replace with
	// E1437; the Node stays cordoned. CAPIBM itself never holds a replacement for IBM's cluster minimum: a replace deletes
	// a worker and creates its replacement in the same pool, so the cluster may run below the minimum (a 1-worker cluster
	// without a worker) until the replacement is up. This reason is the fallback should IBM ever refuse a replace for it.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterMinimumReason = "WaitingForClusterMinimum"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForSettledClusterReason surfaces while another disruption of the
	// Cluster has not settled.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForSettledClusterReason = "WaitingForSettledCluster"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterStateReason surfaces while the IBM cluster state does not
	// allow a replacement.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForClusterStateReason = "WaitingForClusterState"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForDisruptionTokenReason surfaces while another pool of the Cluster
	// holds the disruption token.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForDisruptionTokenReason = "WaitingForDisruptionToken"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason surfaces while the workload cluster is not
	// connected.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForWorkloadClusterReason = "WaitingForWorkloadCluster"

	// IBMCloudManagedMachinePoolWorkersUpToDateAutoRebalanceDisabledReason surfaces when the victim's zone has IBM
	// auto-rebalance disabled, when a zone of IBM's pool has it off before a surge cycle starts (a resize would add no
	// worker there), or while a surge cycle waits for a new worker in such a zone; the message gives the CLI fix.
	IBMCloudManagedMachinePoolWorkersUpToDateAutoRebalanceDisabledReason = "AutoRebalanceDisabled"

	// IBMCloudManagedMachinePoolWorkersUpToDateReplacementNotCreatedReason surfaces when IBM created no new worker within
	// ReplacementNotCreatedAfter of deleting the old one.
	IBMCloudManagedMachinePoolWorkersUpToDateReplacementNotCreatedReason = "ReplacementNotCreated"

	// IBMCloudManagedMachinePoolWorkersUpToDateWorkerOperationStuckReason surfaces when a worker stays transitional for
	// longer than an hour.
	IBMCloudManagedMachinePoolWorkersUpToDateWorkerOperationStuckReason = "WorkerOperationStuck"

	// IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason surfaces while IBM's cluster autoscaler owns the
	// pool: CAPIBM starts no worker replacement in it. It is the token WorkerPoolReady and Deleting use for the same
	// cause.
	IBMCloudManagedMachinePoolWorkersUpToDateExternallyAutoscaledReason = "ExternallyAutoscaled"

	// IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason surfaces when IBM answered the replacement of a worker
	// with an error that the pool's common error handling reports: a 401 (CAPIBM rebuilds the credentials), a 403 for a
	// missing Kubernetes Service role, or a 400. The message names the call and, for a 403 or a 400, the HTTP status and
	// IBM's error code; the replacement is requested again at most once every 3 minutes. It is the token WorkerPoolReady
	// and Deleting use for a failed IBM call.
	IBMCloudManagedMachinePoolWorkersUpToDateIBMAPIErrorReason = "IBMAPIError"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgingReason surfaces while a surge cycle waits for the workers IBM adds
	// to the pool: deployed, healthy and their Nodes Ready for minReadySeconds. The message names the cycle, the sizes and
	// the workers it waits for.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgingReason = "Surging"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeRefusedReason surfaces when IBM refused the resize that grows the pool
	// for a surge cycle (quota, subnet addresses, any code), or when IBM's pool did not show it after 4 requests, whether
	// IBM's answers to them were lost (a timeout, a server error, a rate limit or a status CAPIBM has no rule for) or IBM
	// accepted them (the cycle ends and releases the Cluster's disruption token). The message carries IBM's HTTP status, code and
	// description (one line, at most 256 characters, kept in status.rollout.surgeHold.message for as long as the hold
	// lasts), when CAPIBM asks again (status.rollout.surgeHold.retryTime) and how to replace in place instead (maxSurge
	// 0, maxUnavailable 1); CAPIBM never switches to the in-place path on its own.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeRefusedReason = "SurgeRefused"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerFailedReason surfaces when a worker IBM added for a surge
	// reached a definitive failed state (provision_failed, deploy_failed): the cycle gives its workers back and CAPIBM
	// asks again later. The message carries the worker's state and IBM's message (status.rollout.surgeHold.message) for
	// as long as the hold lasts; while the cycle removes its workers, the removal's reasons carry it too.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerFailedReason = "SurgeWorkerFailed"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerStuckReason surfaces when a worker IBM added for a surge was not
	// available an hour after the resize while IBM still worked on it, or a zone got no new worker by then: the cycle
	// gives its workers back and CAPIBM asks again later. The message carries the worker's state and IBM's message, or the
	// zone (status.rollout.surgeHold.message), for as long as the hold lasts.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerStuckReason = "SurgeWorkerStuck"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotAppliedReason surfaces when IBM created surge workers on another
	// version or operating system than a replacement with update=true gives: the cycle gave them back, and no surge
	// starts until IBM lists another newest worker version or the owner changes spec.rollout, spec.workerUpdates.policy
	// or spec.operatingSystem.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotAppliedReason = "SurgeNotApplied"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotSupportedReason surfaces when the surge path is switched off in
	// CAPIBM (SurgeSupported) and maxSurge resolves above 0: the message names the in-place setting.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotSupportedReason = "SurgeNotSupported"

	// IBMCloudManagedMachinePoolWorkersUpToDateSurgeExceedsPoolLimitReason surfaces when not even one more worker per zone
	// fits the 500 workers spec.providerIDList can list: no surge cycle starts.
	IBMCloudManagedMachinePoolWorkersUpToDateSurgeExceedsPoolLimitReason = "SurgeExceedsPoolLimit"

	// IBMCloudManagedMachinePoolWorkersUpToDateWaitingForPoolSizeReason surfaces while a surge cycle cannot start or go
	// on because IBM's pool is not at the size the cycle expects: before a cycle, IBM's size or a zone's worker count is
	// not the MachinePool's; during one, IBM's pool asks for more than the cycle's grown size (another actor resized it),
	// a zone holds more than the base after the cycle's removal with workers the cycle did not create, or IBM added
	// workers to a zone again after the cycle removed the ones it added before (status.disruption.surge.extraRemovalRounds);
	// and while a cycle rebuilt from its annotation waits for a resize IBM may still show. A zone with IBM's
	// auto-rebalance off is AutoRebalanceDisabled.
	IBMCloudManagedMachinePoolWorkersUpToDateWaitingForPoolSizeReason = "WaitingForPoolSize"

	// IBMCloudManagedMachinePoolWorkersUpToDateSettlingPoolSizeReason surfaces while a surge cycle, its workers removed,
	// resizes the pool back to its base, which removes no worker and turns IBM's auto-rebalance back on. A resize back
	// IBM's pool does not show is sent again after a doubling delay, and the message carries IBM's answer to the latest
	// when it did not say whether IBM took it (status.disruption.surge.lastResizeError); after 4 such requests the cycle
	// releases the Cluster's disruption token and keeps its record.
	IBMCloudManagedMachinePoolWorkersUpToDateSettlingPoolSizeReason = "SettlingPoolSize"

	// IBMCloudManagedMachinePoolWorkersUpToDateInvalidConfigurationReason surfaces when the rollout cannot be planned from
	// the object: the surge-cycle annotation does not parse or IBM's pool contradicts it, or spec.rollout.strategy holds a
	// value CEL would reject. The message names the field or annotation and the fix.
	IBMCloudManagedMachinePoolWorkersUpToDateInvalidConfigurationReason = "InvalidConfiguration"
)

// Draining is an activity condition (v1beta2 style): True while CAPIBM drains Nodes of the pool.
const (
	// IBMCloudManagedMachinePoolDrainingCondition reports the drain of the pool's Nodes.
	IBMCloudManagedMachinePoolDrainingCondition = "Draining"

	// IBMCloudManagedMachinePoolDrainingNodeReason surfaces while Nodes are cordoned and their pods evicted.
	IBMCloudManagedMachinePoolDrainingNodeReason = "DrainingNode"

	// IBMCloudManagedMachinePoolDrainingDrainBlockedReason surfaces while a PodDisruptionBudget refuses an eviction; the
	// message uses CAPI's format.
	IBMCloudManagedMachinePoolDrainingDrainBlockedReason = "DrainBlocked"

	// IBMCloudManagedMachinePoolDrainingWaitingForVolumeDetachReason surfaces while drained Nodes still have attached
	// volumes.
	IBMCloudManagedMachinePoolDrainingWaitingForVolumeDetachReason = "WaitingForVolumeDetach"

	// IBMCloudManagedMachinePoolDrainingWaitingForWorkloadClusterReason surfaces while the workload cluster is not
	// connected during a drain.
	IBMCloudManagedMachinePoolDrainingWaitingForWorkloadClusterReason = "WaitingForWorkloadCluster"

	// IBMCloudManagedMachinePoolNotDrainingReason surfaces while no drain is in progress.
	IBMCloudManagedMachinePoolNotDrainingReason = "NotDraining"
)

// Deleting follows the CAPI v1beta2 polarity: False/NotDeleting without a deletionTimestamp, True with the specific
// reason while deleting.
const (
	// IBMCloudManagedMachinePoolDeletingCondition reports the progress of the deletion.
	IBMCloudManagedMachinePoolDeletingCondition = clusterv1.DeletingCondition

	// IBMCloudManagedMachinePoolNotDeletingReason surfaces while the object has no deletionTimestamp.
	IBMCloudManagedMachinePoolNotDeletingReason = clusterv1.NotDeletingReason

	// IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason surfaces when the IBM cluster exists but the
	// Cluster's IBMCloudManagedCluster is gone; the finalizer is kept, because the credentials CAPIBM acts with are
	// resolved only from the IBMCloudManagedCluster.
	IBMCloudManagedMachinePoolDeletingWaitingForInfrastructureReason = "WaitingForInfrastructure"

	// IBMCloudManagedMachinePoolDeletingWaitingForClusterStateReason surfaces while the IBM cluster state does not allow
	// removing the pool.
	IBMCloudManagedMachinePoolDeletingWaitingForClusterStateReason = "WaitingForClusterState"

	// IBMCloudManagedMachinePoolDeletingWaitingForClusterMinimumReason surfaces while IBM's minimum worker count (E1437)
	// blocks removing the pool.
	IBMCloudManagedMachinePoolDeletingWaitingForClusterMinimumReason = "WaitingForClusterMinimum"

	// IBMCloudManagedMachinePoolDeletingWaitingForSettledClusterReason surfaces while another disruption of the Cluster
	// has not settled.
	IBMCloudManagedMachinePoolDeletingWaitingForSettledClusterReason = "WaitingForSettledCluster"

	// IBMCloudManagedMachinePoolDeletingWaitingForDisruptionTokenReason surfaces while another pool of the Cluster holds
	// the disruption token.
	IBMCloudManagedMachinePoolDeletingWaitingForDisruptionTokenReason = "WaitingForDisruptionToken"

	// IBMCloudManagedMachinePoolDeletingDrainingNodesReason surfaces while every Node of the pool is drained before the
	// pool is removed.
	IBMCloudManagedMachinePoolDeletingDrainingNodesReason = "DrainingNodes"

	// IBMCloudManagedMachinePoolDeletingRemovingWorkerPoolReason surfaces after removeWorkerPool was sent, until IBM no
	// longer lists the pool.
	IBMCloudManagedMachinePoolDeletingRemovingWorkerPoolReason = "RemovingWorkerPool"

	// IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason surfaces while a deletion that leaves the IBM pool
	// alone (another object still claims it, or it has another flavor) waits for IBM to remove the workers that this
	// pool's unfinished scale-down or replacement already asked IBM to remove: their Nodes stay cordoned until IBM has
	// removed them, however long that takes, then the finalizer goes. After an hour the message adds
	// WorkerOperationStuck and names the way out for a call IBM never took: remove CAPIBM's drain-owner annotation from
	// those Nodes, and CAPIBM reverts its cordons and load-balancer exclusions and removes the finalizer.
	IBMCloudManagedMachinePoolDeletingWaitingForWorkerRemovalReason = "WaitingForWorkerRemoval"
)
