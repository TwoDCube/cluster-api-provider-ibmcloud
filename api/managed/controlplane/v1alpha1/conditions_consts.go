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

// This file is the condition catalogue of IBMCloudManagedControlPlane. Only condition types and reasons live here;
// what IBM answered goes into the condition message (its HTTP status and error code, never its incident ID, which
// changes with every answer), never into a reason, so reasons stay stable CamelCase tokens that tooling can match.
//
// Naming follows the CAPI v1beta2 constants and api/managed/v1alpha1:
//   - a condition type is IBMCloudManagedControlPlane<Condition>Condition;
//   - a reason is IBMCloudManagedControlPlane<Condition><Reason>Reason;
//   - where the reason repeats the condition's last word, that word is written once (Ready on KubeconfigReady is
//     IBMCloudManagedControlPlaneKubeconfigReadyReason);
//   - a reason Not<Condition> is IBMCloudManagedControlPlaneNot<Condition>Reason.
//
// The binding reasons (BindingMismatch, OwnershipNotProven) are about which IBM cluster this object stands for, never
// about IAM credentials. No condition or reason here names a credential identity, so that per-cluster credentials can
// be added later without renaming any of them.

// Ready and Paused.
const (
	// IBMCloudManagedControlPlaneReadyCondition is the summary of IBMClusterProvisioned, KubeconfigReady and Available,
	// computed with util/conditions.SetSummaryCondition.
	IBMCloudManagedControlPlaneReadyCondition = clusterv1.ReadyCondition

	// IBMCloudManagedControlPlanePausedCondition reports whether reconciliation is paused (util/paused).
	IBMCloudManagedControlPlanePausedCondition = clusterv1.PausedCondition
)

// Available is the CAPI control plane contract condition; CAPI mirrors it to the Cluster's ControlPlaneAvailable.
const (
	// IBMCloudManagedControlPlaneAvailableCondition is True when the control plane is initialized, the last workload probe
	// passed and the IBM cluster exists. IBM's control plane health is never consulted, because a health other than
	// normal does not mean that the control plane is unusable (IBM's health monitoring may only fail to reach it); a
	// health of error or unavailable is named in the message of the True condition. Ingress health is never consulted
	// either: IBM Cloud was observed to report it as warning or critical on healthy clusters with fewer than two
	// workers per zone or without a public gateway. It is Unknown while CAPIBM cannot read the IBM cluster of an
	// initialized control plane, or cannot use the control plane URL that IBM reports for it, because neither says
	// whether that control plane is up.
	IBMCloudManagedControlPlaneAvailableCondition = clusterv1.AvailableCondition

	// IBMCloudManagedControlPlaneAvailableReason surfaces when the control plane is available.
	IBMCloudManagedControlPlaneAvailableReason = clusterv1.AvailableReason

	// IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason surfaces while no IBM cluster exists yet or it is
	// still provisioning. While the control plane is not initialized on this management cluster it also covers an IBM
	// cluster that CAPIBM cannot read or whose control plane URL it cannot use, since such a control plane is not
	// available by definition. That includes a control plane right after clusterctl move, whose status starts empty,
	// until it is bound and initialized again, even when its IBM cluster runs. On any control plane it covers an IBM
	// cluster that IBM reports failed, deleted or not found. IBMClusterProvisioned says which.
	IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason = "WaitingForIBMCluster"

	// IBMCloudManagedControlPlaneAvailableIBMAPIErrorReason surfaces, with status Unknown, while CAPIBM cannot read the
	// IBM cluster of a control plane it has initialized: IBM Cloud or its IAM token service refused or failed the call
	// (for example HTTP 401, 403 or 400), or CAPIBM could not make it (for example because the credentials do not
	// resolve). It also surfaces while IBM reports a control plane URL for that cluster that CAPIBM cannot use (for
	// example one that is not https). The control plane may still be up, so Available is Unknown rather than False. The
	// message names what failed and what to fix, and the condition is True or False again once CAPIBM can check the
	// cluster.
	IBMCloudManagedControlPlaneAvailableIBMAPIErrorReason = "IBMAPIError"

	// IBMCloudManagedControlPlaneAvailableControlPlaneNotReadyReason surfaces when IBM does not report the control
	// plane ready, except while IBM updates an initialized control plane (the probe of the stored kubeconfig decides
	// Available then). IBM's control plane health never sets it: a health other than normal does not mean that the
	// control plane is unusable.
	IBMCloudManagedControlPlaneAvailableControlPlaneNotReadyReason = "ControlPlaneNotReady"

	// IBMCloudManagedControlPlaneAvailableWorkloadAPIUnreachableReason surfaces when the probe with the stored kubeconfig
	// fails (network, TLS, or a 401 while the credential is refreshed).
	IBMCloudManagedControlPlaneAvailableWorkloadAPIUnreachableReason = "WorkloadAPIUnreachable"

	// IBMCloudManagedControlPlaneAvailableDeletingReason surfaces while the control plane is being deleted.
	IBMCloudManagedControlPlaneAvailableDeletingReason = clusterv1.DeletingReason
)

// IBMClusterProvisioned reports whether the IBM cluster exists and is the one this object stands for.
const (
	// IBMCloudManagedControlPlaneIBMClusterProvisionedCondition is True once the IBM cluster exists and is bound to this
	// object.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCondition = "IBMClusterProvisioned"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedReason surfaces when the IBM cluster exists and is ours; the message
	// lists the codes of the non-critical errors IBM returned with a successful create, if any.
	IBMCloudManagedControlPlaneIBMClusterProvisionedReason = "Provisioned"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedWaitingForInfrastructureReason surfaces while the Cluster's
	// IBMCloudManagedCluster has not resolved the VPC and subnets.
	IBMCloudManagedControlPlaneIBMClusterProvisionedWaitingForInfrastructureReason = "WaitingForInfrastructure"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedWaitingForInitialWorkerPoolReason surfaces while no
	// IBMCloudManagedMachinePool of the Cluster has spec.creation WithCluster (IBM creates that pool together with the
	// cluster), or while CAPI has not yet linked that pool to its MachinePool.
	IBMCloudManagedControlPlaneIBMClusterProvisionedWaitingForInitialWorkerPoolReason = "WaitingForInitialWorkerPool"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason surfaces for an invalid name, CIDR or
	// initial pool (including more than one pool with spec.creation WithCluster), and for IBM 400 answers such as P4102
	// and E7278.
	IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason = "InvalidConfiguration"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason surfaces when
	// spec.openShift.imageRegistry.cos.reference names no Cloud Object Storage instance that the Cluster's credentials
	// can see: no instance has the crn or id, or no active or provisioning instance of the IBM cluster's resource group
	// has the name. No create is sent; imageRegistry is immutable, so the fix is in IBM Cloud (create or rename the
	// instance, grant the credentials the Viewer role on it) or a new control plane, and CAPIBM checks again every
	// 15 minutes.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason = "COSInstanceNotFound"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNameAmbiguousReason surfaces when several Cloud Object
	// Storage instances of the IBM cluster's resource group have the name of spec.openShift.imageRegistry.cos.reference
	// (IBM does not keep instance names unique); CAPIBM picks none and sends no create. The message lists their CRNs.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNameAmbiguousReason = "COSInstanceNameAmbiguous"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason surfaces when the crn or id of
	// spec.openShift.imageRegistry.cos.reference names an instance of another IBM Cloud service; the message names that
	// service. No create is sent.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason = "COSInstanceWrongService"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason surfaces when the Cloud Object Storage
	// instance of spec.openShift.imageRegistry.cos is not active; the message names its state. CAPIBM waits for an
	// instance that is provisioning (checked every minute) and checks any other state again every 15 minutes; no create
	// is sent meanwhile.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason = "COSInstanceNotActive"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedVersionNotAvailableReason surfaces when IBM does not offer
	// spec.version.
	IBMCloudManagedControlPlaneIBMClusterProvisionedVersionNotAvailableReason = "VersionNotAvailable"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedClusterNameConflictReason surfaces when an IBM cluster with the name
	// exists and CAPIBM cannot prove it created it for this Cluster.
	IBMCloudManagedControlPlaneIBMClusterProvisionedClusterNameConflictReason = "ClusterNameConflict"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedBindingMismatchReason surfaces when status.clusterID names an IBM
	// cluster whose name, resource group, type or provider differ from this object; nothing is mutated.
	IBMCloudManagedControlPlaneIBMClusterProvisionedBindingMismatchReason = "BindingMismatch"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason surfaces when the kubeconfig Secret names a
	// cluster but its credential does not pass the cluster-admin access review there.
	IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason = "OwnershipNotProven"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCreatingReason surfaces while IBM reports requested or deploying, or
	// during the read-after-create wait.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCreatingReason = "Creating"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedCreateFailedReason surfaces when IBM reports create_failed or
	// deploy_failed; CAPIBM never deletes the cluster on its own.
	IBMCloudManagedControlPlaneIBMClusterProvisionedCreateFailedReason = "CreateFailed"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason surfaces when a known cluster ID or endpoint
	// returns 404; the cluster is never recreated.
	IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason = "IBMClusterNotFound"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedDeletedOutOfBandReason surfaces when IBM reports the cluster deleting
	// or deleted while CAPI is not deleting it.
	IBMCloudManagedControlPlaneIBMClusterProvisionedDeletedOutOfBandReason = "DeletedOutOfBand"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason surfaces for IBM 403 answers and A0656; the
	// message names the missing role. It also surfaces for IBM's 404 A0022 ("The specified resource group cannot be
	// found."), which says that IBM does not find the request's resource group or the credentials cannot see it: the
	// message then names IBM's status and spec.resourceGroup.id before the role, never a cluster that is gone.
	IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason = "PermissionDenied"

	// IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason surfaces any other classified IBM Cloud API error.
	IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason = "IBMAPIError"
)

// KubeconfigReady reports the <cluster>-kubeconfig Secret.
const (
	// IBMCloudManagedControlPlaneKubeconfigReadyCondition is True while a verified kubeconfig Secret exists or a
	// user-provided Secret is respected.
	IBMCloudManagedControlPlaneKubeconfigReadyCondition = "KubeconfigReady"

	// IBMCloudManagedControlPlaneKubeconfigReadyReason surfaces when the controller-written Secret is verified.
	IBMCloudManagedControlPlaneKubeconfigReadyReason = clusterv1.ReadyReason

	// IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretReason surfaces when a user-provided Secret is respected
	// and never modified.
	IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretReason = "UserProvidedSecret"

	// IBMCloudManagedControlPlaneKubeconfigReadyWaitingForControlPlaneReason surfaces while the control plane is not
	// ready.
	IBMCloudManagedControlPlaneKubeconfigReadyWaitingForControlPlaneReason = "WaitingForControlPlane"

	// IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason surfaces when IBM's admin kubeconfig or CA could
	// not be fetched, or the credential is not a client certificate.
	IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason = "CredentialFetchFailed" //nolint:gosec // G101: a condition reason token, not a credential.

	// IBMCloudManagedControlPlaneKubeconfigReadyVerificationFailedReason surfaces when a new credential failed the
	// SelfSubjectReview with every trust mode; the old Secret is kept.
	IBMCloudManagedControlPlaneKubeconfigReadyVerificationFailedReason = "VerificationFailed"

	// IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason surfaces when the management cluster cannot
	// connect to the control plane URL (private-only clusters need private connectivity).
	IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason = "EndpointUnreachable"

	// IBMCloudManagedControlPlaneKubeconfigReadyCARotationInProgressReason surfaces (with status Unknown) when the kubeconfig
	// fails the probe or a refresh fails while IBM works on a step of a CA rotation: creating the new CA
	// (create_in_progress) or rotating to it (rotating), during which IBM refreshes the control plane. A kubeconfig
	// that passes is True with a note of the same name; while IBM waits in ready_for_rotation (CAPIBM replaces the
	// workers, or a rotation started outside CAPIBM waits for its owner), KubeconfigReady follows the probe and notes
	// the wait.
	IBMCloudManagedControlPlaneKubeconfigReadyCARotationInProgressReason = "CARotationInProgress"

	// IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretInvalidReason surfaces when a user-provided Secret lacks
	// the cluster-name label or a non-empty value key; the Secret is never modified.
	IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretInvalidReason = "UserProvidedSecretInvalid"
)

// VersionUpToDate reports whether the control plane runs spec.version.
const (
	// IBMCloudManagedControlPlaneVersionUpToDateCondition is True when the observed control plane minor equals
	// spec.version, whatever patch IBM runs.
	IBMCloudManagedControlPlaneVersionUpToDateCondition = "VersionUpToDate"

	// IBMCloudManagedControlPlaneVersionUpToDateReason surfaces when the control plane runs the requested minor. The
	// message also names the newer minors and the control plane patch IBM's upgrade path lists for the cluster, or says
	// that CAPIBM cannot read that path and why (status.controlPlaneVersion.available then keeps its last value).
	IBMCloudManagedControlPlaneVersionUpToDateReason = clusterv1.UpToDateReason

	// IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason surfaces while a requested minor update is in
	// flight at IBM.
	IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason = "UpgradePending"

	// IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason surfaces while the control plane is below
	// spec.version and IBM reports a failed control plane update or deployment (cluster state or masterState
	// update_failed, or masterState deploy_failed), or IBM took the update CAPIBM requested and the control plane is
	// back on the old minor with no update in progress. Only IBM can repair a failed control plane update, so CAPIBM
	// never requests it again and the message asks for an IBM support case. A failure IBM reports while the control
	// plane runs spec.version leaves the condition True and is named in its message.
	IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason = "UpgradeFailed"

	// IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason surfaces when IBM canceled the control plane
	// update (cluster state update_canceled) because the cluster was not healthy enough for it: badly behaving
	// admission webhooks, or on OpenShift ClusterOperators with Upgradeable=False. The user must fix that first; CAPIBM
	// sends the update again at the time the message names, never in a tight loop.
	IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason = "UpgradeCanceled"

	// IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason surfaces when IBM's upgrade path for
	// the cluster does not list spec.version but lists a minor between the control plane's and spec.version, which the
	// message names to set first, and when IBM refused updateMaster as a version skip.
	IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason = "VersionSkipNotAllowed"

	// IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason surfaces when spec.version is
	// below the control plane minor.
	IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason = "DowngradeNotAllowed"

	// IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason surfaces when IBM's upgrade path for
	// the cluster does not list spec.version and nothing on the way to it (often nothing at all, for a control plane on
	// the newest version); the message names what IBM lists.
	IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason = "VersionNotAvailable"

	// IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason surfaces when, after a raise of
	// spec.version, CAPIBM cannot read IBM's upgrade path for the cluster, whatever IBM answered (an error, no answer,
	// or an answer CAPIBM cannot read, such as versions numbered for the other distribution), because CAPIBM never
	// requests a version that path did not list; or when IBM
	// refused listing the workers, which the update needs before it can be requested, with an answer that a retry with
	// backoff does not fix, such as HTTP 400 or 404 (HTTP 403 is PermissionDenied). The message names the call and IBM's
	// HTTP status or error code; the call is made again at the next poll of the control plane, or with backoff.
	IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason = "IBMAPIError"

	// IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason surfaces, with status Unknown, when
	// IBM reports a control plane version that CAPIBM cannot parse: whether the control plane runs spec.version is not
	// known, and no control plane update is requested until IBM reports a version CAPIBM can parse.
	IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason = "UnparsableVersion"

	// IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason surfaces while a CA rotation blocks the
	// update: in every step before rotation_complete, because IBM refuses control plane minor updates during a CA
	// rotation (it applies patches meanwhile), and for a CA rotation status CAPIBM does not know. The message
	// names the step, IBM's refusal and what comes next: CAPIBM drives the rotation to its end while
	// spec.certificateAuthority.rotateAfter asks for it (CertificateAuthorityUpToDate reports its progress).
	IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason = "BlockedByCARotation"

	// IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason surfaces while workers lag the control plane
	// further than the update allows.
	IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason = "BlockedByWorkerSkew"

	// IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason surfaces while the IBM cluster state
	// blocks control plane updates. IBM's control plane health never blocks them: it does not mean that the control
	// plane is unusable.
	IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason = "BlockedByClusterState"

	// IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason surfaces when IBM refused updateMaster with
	// HTTP 403: the credentials lack the Kubernetes Service role (CAPIBM requests only a version IBM's upgrade path lists
	// for the cluster, so a 403 is not a version-skip refusal); the update is requested again an hour after the refused
	// request. It also surfaces when, after a raise of spec.version, IBM refused for lack of permission a call that the
	// update needs before it can be requested (reading the upgrade path or listing the workers); that call is made again
	// at the next poll of the control plane. IBM's 404 A0022 (it does not find the request's resource group, or the
	// credentials cannot see it) reads the same way, with its own status and spec.resourceGroup.id named first.
	IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason = "PermissionDenied"
)

// CertificateAuthorityUpToDate reports the CA rotation that spec.certificateAuthority.rotateAfter asks for. Like
// VersionUpToDate it is not part of Ready: a rotation in progress is progress, not a failure.
const (
	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition is True when no CA rotation is requested, when the
	// requested one is scheduled for later, or when the cluster's CA was created at or after
	// spec.certificateAuthority.rotateAfter and the old CA has been removed. It is False while CAPIBM rotates, and
	// Unknown while IBM reports a CA rotation status CAPIBM does not know (CAPIBM then sends nothing).
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition = "CertificateAuthorityUpToDate"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateNoRotationRequestedReason surfaces (True) while
	// spec.certificateAuthority.rotateAfter is not set. When IBM shows a CA rotation started outside CAPIBM, the message
	// names its start and says to set rotateAfter to that time to let CAPIBM finish it.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateNoRotationRequestedReason = "NoRotationRequested"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationScheduledReason surfaces (True) while
	// spec.certificateAuthority.rotateAfter lies in the future; CAPIBM starts the rotation then.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationScheduledReason = "RotationScheduled"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason surfaces (True) when the request is
	// satisfied: IBM completed a rotation whose new CA was created at or after spec.certificateAuthority.rotateAfter, or
	// IBM created the cluster at or after it and never rotated its CA. A CA rotation IBM runs that began after the
	// request was satisfied (for example one started with the CLI) does not change that: CAPIBM does not drive it, and
	// the message names it and the time to set rotateAfter to so that CAPIBM does.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason = "RotationComplete"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForVersionUpdateReason surfaces while a control
	// plane minor update is in flight and the rotation has not started: a requested minor update goes first, because
	// IBM refuses minor updates during a CA rotation. A patch IBM applies on its own holds nothing: IBM applies patches
	// during a CA rotation too.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForVersionUpdateReason = "WaitingForVersionUpdate"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason surfaces from CAPIBM's
	// request for a new CA until IBM has created it (create_in_progress, 30 to 50 minutes).
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason = "CreatingCertificateAuthority"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason surfaces while IBM waits for the
	// workers to be replaced (ready_for_rotation) and the Cluster's IBMCloudManagedMachinePools still replace workers
	// IBM created before the rotation began, those that never joined the cluster as a Node included; the message counts
	// the workers left per pool, names the Manual pools among them that wait for their owner's spec.rollout.after
	// (WaitingForWorkerRollout) and names a control plane update other than a patch that IBM shows meanwhile (the pools
	// wait only for one IBM applies now: IBM holds a queued one until the rotation completes, and a patch, which IBM
	// applies during a rotation, holds nothing).
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason = "ReplacingWorkers"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason surfaces while IBM waits for
	// the workers to be replaced (ready_for_rotation) and every IBMCloudManagedMachinePool that still has workers older
	// than the new CA keeps the Manual policy with a spec.rollout.after that does not ask for them: CAPIBM replaces no
	// worker of a Manual pool on its own, so nothing moves until the owner sets the pool's spec.rollout.after to a time
	// after the one the message names: the cutoff, or the later time at which CAPIBM listed the cluster's workers for the
	// rotation (or the owner sets its spec.workerUpdates.policy to Automatic). The message names the pools, their workers
	// left and that time. While another pool still replaces workers the reason is ReplacingWorkers, whose message names the
	// waiting pools the same way.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason = "WaitingForWorkerRollout"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForUnmanagedWorkersReason surfaces when every
	// IBMCloudManagedMachinePool has replaced its workers but the cluster has IBM pools that no IBMCloudManagedMachinePool
	// manages: IBM refuses the rotate until their workers are replaced too. The message names each such pool and its
	// worker count; replace those workers, or adopt the pools.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForUnmanagedWorkersReason = "WaitingForUnmanagedWorkers"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason surfaces while IBM does not take the next
	// step yet: it refused the rotate although every managed worker was replaced (HTTP 400 Effc1, whose description the
	// message quotes); it refused a CA request in a way that CAPIBM retries on its own, so IBM took nothing and CAPIBM
	// asks again 10 minutes after a createCA or 5 minutes after a rotateCACert (a busy answer: HTTP 409, or IBM's codes
	// for a CA rotation step or a control plane that is not deployed; HTTP 404 although GetCluster found the cluster a
	// moment before; HTTP 401 or a refusal of the credentials by the IAM token service, after which CAPIBM rebuilds its
	// authenticator; HTTP 429; or another 4xx that CAPIBM has no rule for, while a 400, 403 or 422 without one of the
	// codes above is RotationRefused), and the message names IBM's HTTP status, code and description until then; or the
	// cluster or control plane is in a state in which CAPIBM sends no CA request.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason = "WaitingForIBM"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason surfaces from CAPIBM's
	// rotate request until IBM has completed the rotation (rotating, 30 to 45 minutes).
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason = "RotatingCertificateAuthority"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason surfaces when IBM refused a CA request
	// with an answer a retry does not fix (HTTP 403, a missing Kubernetes Service role, or a 400 or 422 without one of
	// the codes WaitingForIBM names), or CAPIBM did not send it because an input was missing; the message names IBM's
	// HTTP status, code and description (or what was missing), and CAPIBM asks again an hour after the refused request,
	// or at once after a change of the spec.
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason = "RotationRefused"

	// IBMCloudManagedControlPlaneCertificateAuthorityUpToDateUnknownRotationStatusReason surfaces (Unknown) while IBM
	// reports a CA rotation status CAPIBM does not know, no status after it reported one (its answer when it cannot read
	// its own dates), or dates CAPIBM cannot read; CAPIBM sends no CA request then (fail safe).
	IBMCloudManagedControlPlaneCertificateAuthorityUpToDateUnknownRotationStatusReason = "UnknownRotationStatus"
)

// OutboundTrafficProtectionUpToDate reports whether IBM applies the outbound traffic protection that
// spec.outboundTrafficProtection asks for. It is set from the first reconcile that finds the IBM cluster existing and
// not provisioning any more.
const (
	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition is True when IBM reports the outbound traffic
	// protection that spec.outboundTrafficProtection asks for, or when that field is omitted (CAPIBM then only reports
	// IBM's value), False while CAPIBM changes it or cannot, and Unknown while IBM does not report it for the cluster.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition = "OutboundTrafficProtectionUpToDate"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason surfaces when IBM reports the requested value.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason = clusterv1.UpToDateReason

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason surfaces, with status True, while
	// spec.outboundTrafficProtection is omitted: CAPIBM created the cluster with IBM's default (or bound an existing one)
	// and changes nothing on day 2; the message names the value IBM reports. Set the field to have CAPIBM keep the
	// cluster at a value.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason = "NotManaged"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason surfaces while CAPIBM has asked IBM for
	// the requested value and IBM does not report it yet, including while the answer to that request was lost; the
	// message says when CAPIBM asked and when it asks again.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason = "Changing"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason surfaces while the value differs
	// and IBM's cluster is not in a state in which CAPIBM changes it: CAPIBM sends the change only when IBM reports the
	// cluster normal or warning, its control plane deployed, no control plane update pending and no step of a CA
	// rotation running or asked for by CAPIBM (CertificateAuthorityUpToDate CreatingCertificateAuthority or
	// RotatingCertificateAuthority). It also surfaces when IBM answered a request as busy (HTTP 409, or IBM's codes for
	// a CA rotation step or a control plane that is not deployed): IBM took nothing, and CAPIBM asks again after a wait
	// of 1, 2, 4, 8 and then 15 minutes. The message names what it waits for, and IBM's status and code for a busy
	// answer.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason = "WaitingForCluster"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason surfaces when IBM refused the change
	// with an HTTP 4xx answer other than 401, 403, 409 and 429 and other than IBM's busy codes; the message names IBM's
	// status and code (a Warning event carries IBM's description), and CAPIBM asks again an hour after the refused
	// request.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason = "ChangeRefused"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason surfaces when IBM refused the
	// change with HTTP 401 or 403, with 404 A0022 (IBM does not find the request's resource group, or the credentials
	// cannot see it), or the IAM token service refused the credentials: the message names the credentials and what to
	// fix, and CAPIBM asks again an hour after the refused request.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason = "PermissionDenied"

	// IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason surfaces, with status Unknown, while
	// IBM does not report the cluster's outbound traffic protection (or reports a value CAPIBM does not know): CAPIBM can
	// neither confirm nor change it then, and sends no request.
	IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason = "NotReported"
)

// RollingOut is the CAPI contract condition that CAPI aggregates into the Cluster's RollingOut.
const (
	// IBMCloudManagedControlPlaneRollingOutCondition is True while IBM updates the control plane, for a requested minor
	// or for a patch IBM applies on its own.
	IBMCloudManagedControlPlaneRollingOutCondition = clusterv1.RollingOutCondition

	// IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason surfaces while a control plane update is
	// pending or in progress at IBM.
	IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason = "VersionUpdateInProgress"

	// IBMCloudManagedControlPlaneNotRollingOutReason surfaces when no control plane update is in progress.
	IBMCloudManagedControlPlaneNotRollingOutReason = clusterv1.NotRollingOutReason
)

// Deleting follows the CAPI v1beta2 polarity: False/NotDeleting without a deletionTimestamp, True with the specific
// reason while deleting.
const (
	// IBMCloudManagedControlPlaneDeletingCondition reports the progress of the deletion.
	IBMCloudManagedControlPlaneDeletingCondition = clusterv1.DeletingCondition

	// IBMCloudManagedControlPlaneNotDeletingReason surfaces while the object has no deletionTimestamp.
	IBMCloudManagedControlPlaneNotDeletingReason = clusterv1.NotDeletingReason

	// IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason surfaces while a MachinePool of the Cluster still
	// exists, so the IBM cluster is not deleted yet.
	IBMCloudManagedControlPlaneDeletingWaitingForWorkersDeletionReason = "WaitingForWorkersDeletion"

	// IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason surfaces when the Cluster's IBMCloudManagedCluster is
	// gone while an IBM cluster may exist; the finalizer is kept, because the credentials and the resource group CAPIBM
	// needs to find and delete the IBM cluster come only from the IBMCloudManagedCluster.
	IBMCloudManagedControlPlaneDeletingWaitingForInfrastructureReason = "WaitingForInfrastructure"

	// IBMCloudManagedControlPlaneDeletingDeletionRequestedReason surfaces after DELETE was sent.
	IBMCloudManagedControlPlaneDeletingDeletionRequestedReason = "DeletionRequested"

	// IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason surfaces while IBM deletes the cluster, including
	// when IBM answered a DELETE with 409 or 400.
	IBMCloudManagedControlPlaneDeletingWaitingForIBMDeletionReason = "WaitingForIBMDeletion"

	// IBMCloudManagedControlPlaneDeletingDeleteFailedReason surfaces when IBM reports delete_failed.
	IBMCloudManagedControlPlaneDeletingDeleteFailedReason = "DeleteFailed"

	// IBMCloudManagedControlPlaneDeletingPossibleOwnClusterFoundReason surfaces when a same-named IBM cluster may have been
	// created by an attempt with an unknown outcome; the finalizer is kept and DELETE is never sent for it.
	IBMCloudManagedControlPlaneDeletingPossibleOwnClusterFoundReason = "PossibleOwnClusterFound"

	// IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason surfaces when the cluster to delete cannot be proven to be
	// ours, and while IBM answers the lookup of the cluster with 404 in the resource group of spec.resourceGroup.id but
	// its account-wide listing still shows the cluster (or, with no cluster ID known, a cluster of its name) alive.
	IBMCloudManagedControlPlaneDeletingOwnershipNotProvenReason = "OwnershipNotProven"

	// IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason surfaces when a known cluster ID returns 404 while the
	// stored kubeconfig still authenticates, so the credentials cannot see the cluster.
	IBMCloudManagedControlPlaneDeletingIBMClusterNotVisibleReason = "IBMClusterNotVisible"

	// IBMCloudManagedControlPlaneDeletingPermissionDeniedReason surfaces for an IBM 403 during deletion, and for IBM's
	// 404 A0022 (IBM does not find the request's resource group, or the credentials cannot see it), which never counts
	// as a cluster that is gone.
	IBMCloudManagedControlPlaneDeletingPermissionDeniedReason = "PermissionDenied"
)
