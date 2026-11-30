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
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file is the control plane version step of the control plane flow: the control plane minor update. The decision
// is the pure DecideControlPlaneAction (controlplane_version_decision.go); the scope only gathers its inputs, makes the
// IBM calls it names and writes its answer into status.versionUpdateRequest and the VersionUpToDate and RollingOut
// conditions:
//
//   - The inputs that cost a call are fetched only when the decision asks for them: IBM's upgrade path of the cluster
//     through the VersionsCache, keyed by identity, region, cluster and control plane version (NeedsUpgradePath), and
//     the workers through one ListWorkers (NeedsWorkers, together with the Cluster's IBMCloudManagedMachinePools from
//     the cache, which the BlockedByWorkerSkew message names), each followed by a fresh decision.
//   - After the decision, the newer minors IBM's upgrade path lists go to status.controlPlaneVersion.available, the
//     control plane patch it lists to status.controlPlaneVersion.availablePatch, and both into the True VersionUpToDate
//     message (reconcileAvailableVersions), or, when the path cannot be read, a note that says why. They never make the
//     control plane outdated, but the list gates a raise of spec.version in the admission webhook. They need the
//     upgrade path on every run, which the VersionsCache answers: IBM is asked at most once an hour per cluster and
//     again when the control plane's version moves, and a failed read at most once per VersionsFailureHold, or after a
//     429 once IBM's Retry-After is over. A reconcile that requests nothing therefore makes GetCluster and, about once
//     an hour, one upgrade path read.
//   - A request first writes status.versionUpdateRequest with VersionUpToDate=False/UpgradePending and RollingOut=True
//     in a direct status patch (PersistFunc). Only when that write succeeded is UpdateControlPlaneVersion sent, so that
//     every request IBM may have received is on record and the grace row holds the next one. When IBM takes it (204 or
//     409), or later shows it pending, status.versionUpdateRequest.acceptedTime records that, so that a control plane
//     that falls back to the old minor counts as a failed update, which CAPIBM never requests again
//     (Confirmed by the IKS API team, 2026-11-23).
//   - IBM's answer (VersionUpdateCallOutcome) is folded back into the inputs and decided once more: a Terminal refusal
//     becomes the condition the refusal row keeps, an accepted request the UpgradePending of row 10. The conditions
//     this reconcile writes are therefore the ones the next reconcile computes from the same state, so the controller's
//     own status patch starts no second one, and a repeated refusal writes nothing, because the messages carry IBM's
//     error code only, never the incident ID that changes with every answer. A Held answer (IBM took nothing: a CA
//     rotation in progress, or a control plane that is not deployed) keeps the record with its own condition, which
//     holds the next request for controlPlaneHeldRetry however soon the next reconcile starts
//     (heldControlPlaneRequest); it never gets an acceptedTime.
//   - The decision's RecheckAt (the end of the pending grace, the resend time a message names, or the end of a Held
//     answer's hold) goes to the controller through ControlPlaneVersionRequeueAfter, which requeues no later than it: a
//     request IBM refused with 403, canceled or held is sent again at that time without a spec change or a manual
//     trigger; a failed update is never sent again.
//   - After a raise of spec.version, a failed read of IBM's upgrade path, whatever IBM answered, sets
//     VersionUpToDate=False with PermissionDenied or IBMAPIError (controlPlaneUpgradePathFailure): the update waits,
//     because CAPIBM never requests a version the path did not list, and the condition says why. A ListWorkers that
//     IBM answers definitively (a 403, 400 or 404) does the same (controlPlaneInputFailure). Either way the condition
//     no longer says the control plane runs the minor the spec asks for, and the call is made again at the next poll or
//     with backoff.
//
// The step runs only for an initialized control plane: until then IBM is still creating the control plane at
// spec.version. It does not run in a reconcile in which IBM answered a call of the access steps with 429
// either: IBM's Retry-After holds its calls too.

// controlPlaneVersionStep is what the control plane version step of one reconcile left for the controller's requeue.
type controlPlaneVersionStep struct {
	// outcome is the step's outcome; the zero Outcome when the step did not run in this reconcile.
	outcome Outcome
	// recheckAt is ControlPlaneAction.RecheckAt of the last decision: when the decision may change without a watched
	// change; the zero time when no such time exists.
	recheckAt time.Time
}

// ControlPlaneVersionOutcome returns the outcome of the control plane version step (reconcileControlPlaneVersion) in
// this reconcile: the zero Outcome (Kind "") when the step did not run, because the IBM cluster is not bound, does not
// exist yet, or the control plane is not initialized. The controller merges it with the outcome of ReconcileNormal: an
// error wins, and otherwise the earlier requeue.
func (s *ControlPlaneScope) ControlPlaneVersionOutcome() Outcome {
	return s.controlPlaneStep.outcome
}

// ControlPlaneVersionRequeueAfter returns how long from now the control plane version decision may change without any
// watched change (ControlPlaneAction.RecheckAt: the end of VersionUpdatePendingGrace, or the resend time of an update
// that IBM refused with 403 or canceled), or 0 when there is no such time. The controller requeues no later than this,
// so that a held request is sent again at the resend time its message names (DecideControlPlaneAction rows C and 10 and
// the refusal row). A time already reached gives one second, the shortest wait that still lets the clock pass it.
func (s *ControlPlaneScope) ControlPlaneVersionRequeueAfter() time.Duration {
	recheck := s.controlPlaneStep.recheckAt
	if recheck.IsZero() {
		return 0
	}
	return max(recheck.Sub(s.params.Clock.Now()), time.Second)
}

// reconcileControlPlaneVersion runs the control plane version step for a bound IBM cluster that exists, once the
// control plane is initialized, and keeps its outcome and recheck time for the controller (ControlPlaneVersionOutcome,
// ControlPlaneVersionRequeueAfter). It leaves status untouched, makes no IBM call and reports no outcome:
//
//   - before initialization;
//   - when IBM answered a call of the access steps of this reconcile with 429 (flow is RateLimited, for example a
//     kubeconfig refresh, fetchFailed). IBM's Retry-After is a lower bound for the next call, and the process-wide
//     request limiter is a token bucket that does not know it, so the step's upgrade path read, ListWorkers or
//     UpdateControlPlaneVersion would go out inside IBM's wait. An UpdateControlPlaneVersion that IBM then refused with
//     429 would still be on record in status.versionUpdateRequest, and the grace row would hold the next request for a
//     request IBM never took. The controller keeps the flow's Retry-After requeue (resultWithControlPlaneVersion), and
//     the next reconcile runs the step from the persisted status and IBM's state, so nothing is lost by waiting.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
//   - flow is the outcome of the access steps of this reconcile (reconcileAccess).
func (s *ControlPlaneScope) reconcileControlPlaneVersion(ctx context.Context, c *kubernetesservice.Cluster, flow Outcome) {
	if !ptr.Deref(s.ControlPlane.Status.Initialization.ControlPlaneInitialized, false) || flow.Kind == OutcomeRateLimited {
		return
	}
	s.controlPlaneStep = s.controlPlaneVersion(ctx, c)
}

// controlPlaneVersion decides the control plane update, reports the newer versions IBM's upgrade path lists
// (reconcileAvailableVersions), writes the decision, and makes the request when it says so.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) controlPlaneVersion(ctx context.Context, c *kubernetesservice.Cluster) controlPlaneVersionStep {
	in := s.controlPlaneInput(c)
	action, failed, ok := s.decideControlPlane(ctx, &in)
	if !ok {
		return failed
	}
	if s.reconcileAvailableVersions(ctx, &in) && action.UpToDate.Status == metav1.ConditionTrue {
		// The True message names the newer minors and the control plane patch (ControlPlaneVersionInput.Available and
		// AvailablePatch), which have just changed, and a failed read of the path (UpgradePathProblem). The input is the
		// one decided a moment ago, so the decision does not fail, and a True needs no input that costs a call.
		if decided, err := DecideControlPlaneAction(in); err == nil {
			action = decided
		}
	}
	if action.RequestUpdate {
		return s.requestVersionUpdate(ctx, in, action)
	}
	s.applyControlPlaneAction(action)
	return controlPlaneVersionStep{outcome: controlPlaneWaitOutcome(action, in.Cluster.CARotationStatus), recheckAt: action.RecheckAt}
}

// controlPlaneInput returns the ControlPlaneVersionInput of this reconcile without the inputs that cost a call: the
// current VersionUpToDate condition, the only record of IBM's terminal answer to an earlier UpdateControlPlaneVersion,
// and the generation it must have been written for. Now is the clock at the precision of the API
// (ControlPlaneScope.now), so that the lastRequestTime a request records equals the one the next reconcile reads back.
//
// Parameters:
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) controlPlaneInput(c *kubernetesservice.Cluster) ControlPlaneVersionInput {
	cp := s.ControlPlane
	return ControlPlaneVersionInput{
		Distribution:         cp.Spec.Distribution,
		DesiredVersion:       cp.Spec.Version,
		Cluster:              c,
		VersionUpdateRequest: cp.Status.VersionUpdateRequest,
		CurrentUpToDate:      controlPlaneConditionCopy(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition),
		Generation:           cp.Generation,
		Available:            cp.Status.ControlPlaneVersion.Available,
		AvailablePatch:       cp.Status.ControlPlaneVersion.AvailablePatch,
		CARotateAfter:        cp.Spec.CertificateAuthority.RotateAfter.Time,
		CARotation:           cp.Status.CertificateAuthority.Rotation,
		Now:                  s.now().Time,
	}
}

// reconcileAvailableVersions reports what IBM's upgrade path lists for the cluster:
// status.controlPlaneVersion.available gets the minors above the control plane's (upgradeMinors) and
// status.controlPlaneVersion.availablePatch the newest patch of the control plane's minor above the version it runs
// (upgradePatch). It sets in.Available and in.AvailablePatch to the same values for the True VersionUpToDate message,
// and reports whether either changed; status is written only on a change. It runs after the decision and uses the path
// the decision read (in.UpgradePath), or else reads it through the VersionsCache (listControlPlaneUpgrades), so that a
// step reads it at most once.
//
// Neither value ever changes VersionUpToDate's status, and CAPIBM requests none of them: the minors wait for the
// user to raise spec.version, and IBM applies the patch itself. A read that fails here, or a path CAPIBM cannot map to
// the control plane's product (upgradePathNumbering), changes nothing else: both keep their last value, without what
// the control plane has reached since (keptNewerMinors, keptPatch), the failure is logged and set as
// in.UpgradePathProblem for the True message (upgradePathNote), and the VersionsCache holds the failure for
// VersionsFailureHold (a 429 for IBM's Retry-After), so that an IBM outage is not called on every reconcile. The
// message is the only place the failure shows while spec.version is not raised: the admission webhook admits a raise
// only to a minor the list holds, so a path that can never be read (a configured service URL whose host the management
// cluster cannot reach, or a proxy that does not pass IBM's GraphQL path, for example) would
// otherwise block every upgrade without a reason in the object. A failed read that the decision itself needs, after a
// raise of spec.version, ends the step before this runs and is reported in the condition (controlPlaneInputFailed);
// both keep their value then too. Nothing is done when IBM's control plane version does not parse: the decision reports
// that as Unknown, and what lies above an unknown version is unknown.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the decided input; Available, AvailablePatch, UpgradePathProblem and UpgradePath (when read here) are set
//     on it.
//
// It reports whether the True message must be decided again: status changed, or the read failed (the first decision
// had no UpgradePathProblem).
func (s *ControlPlaneScope) reconcileAvailableVersions(ctx context.Context, in *ControlPlaneVersionInput) bool {
	v, err := in.parse()
	if err != nil || !v.controlPlaneParsed {
		return false
	}
	status := &s.ControlPlane.Status
	if in.UpgradePath == nil {
		upgrades, callErr, err := s.listControlPlaneUpgrades(ctx, in.Cluster, v.controlPlane)
		switch {
		case err != nil:
			ctrl.LoggerFrom(ctx).Info("CAPIBM cannot read IBM's upgrade path for the cluster, so "+
				"status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values",
				"problem", err.Error())
			in.UpgradePathProblem = fmt.Sprintf("CAPIBM cannot read IBM's upgrade path for IBM cluster %s: the IBM Cloud "+
				"clients could not be built (the controller log names the cause)", in.Cluster.ID)
		case callErr != nil:
			ctrl.LoggerFrom(ctx).Info("IBM did not answer the upgrade path of the cluster, so "+
				"status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values",
				"call", callErr.action, "error", callErr.err.Error())
			in.UpgradePathProblem = upgradePathUnreadable(in.Cluster.ID, callErr.err)
		}
		in.UpgradePath = upgrades
	}
	readable := in.UpgradePath != nil
	if problem := upgradePathNumbering(in.Distribution, in.UpgradePath); problem != "" {
		ctrl.LoggerFrom(ctx).Info("IBM's upgrade path for the cluster lists versions of the other product, so "+
			"status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values", "problem", problem)
		in.UpgradePathProblem = fmt.Sprintf("CAPIBM cannot read IBM's upgrade path for IBM cluster %s: it %s",
			in.Cluster.ID, problem)
		readable = false
	}
	var available []string
	var patch string
	if readable {
		available = upgradeMinors(in.Distribution, v.observed, in.UpgradePath)
		patch = upgradePatch(in.Distribution, v.controlPlane, in.UpgradePath)
	} else {
		available = keptNewerMinors(status.ControlPlaneVersion.Available, v.observed)
		patch = keptPatch(status.ControlPlaneVersion.AvailablePatch, v.controlPlane)
	}
	in.Available, in.AvailablePatch = available, patch
	if slices.Equal(status.ControlPlaneVersion.Available, available) && status.ControlPlaneVersion.AvailablePatch == patch {
		return in.UpgradePathProblem != ""
	}
	status.ControlPlaneVersion.Available, status.ControlPlaneVersion.AvailablePatch = available, patch
	return true
}

// decideControlPlane runs DecideControlPlaneAction and fetches the inputs it asks for, each followed by a fresh
// decision: IBM's upgrade path through the VersionsCache, then the workers through one ListWorkers. It writes the
// answers into in, so that a decision after the request sees them. ok is false when the step ends without a decision:
//
//   - An input call failed; failed says how to go on, and the condition reports the failure (controlPlaneInputFailed).
//   - DecideControlPlaneAction rejected its input: one of CAPIBM's own (spec.version,
//     status.versionUpdateRequest.version) does not parse, which the webhooks and this step's own writes prevent. It is
//     logged and nothing is written; the step waits for the next steady poll. A masterKubeVersion of IBM's that does
//     not parse is no error: the decision reports it as VersionUpToDate=Unknown.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the input; the fetched inputs are set on it.
func (s *ControlPlaneScope) decideControlPlane(ctx context.Context, in *ControlPlaneVersionInput) (ControlPlaneAction, controlPlaneVersionStep, bool) {
	for {
		action, err := DecideControlPlaneAction(*in)
		if err != nil {
			ctrl.LoggerFrom(ctx).Info("CAPIBM cannot decide the control plane version, so it requests no control plane update", "problem", err.Error())
			return ControlPlaneAction{}, controlPlaneVersionStep{outcome: Done()}, false
		}
		switch {
		case action.NeedsUpgradePath && in.UpgradePath == nil:
			upgrades, failed, ok := s.controlPlaneUpgradePath(ctx, *in)
			if !ok {
				return ControlPlaneAction{}, failed, false
			}
			in.UpgradePath = upgrades
		case action.NeedsWorkers && !in.WorkersListed:
			workers, pools, failed, ok := s.controlPlaneWorkers(ctx, *in)
			if !ok {
				return ControlPlaneAction{}, failed, false
			}
			in.Workers, in.Pools, in.WorkersListed = workers, pools, true
		case action.NeedsUpgradePath || action.NeedsWorkers:
			// DecideControlPlaneAction asks for each input only while it is missing; asking again would loop.
			return ControlPlaneAction{}, controlPlaneVersionStep{outcome: Transient(fmt.Errorf("managed: DecideControlPlaneAction asked for an "+
				"input that is already set (upgrade path %t, workers listed %t; programming error)", in.UpgradePath != nil,
				in.WorkersListed))}, false
		default:
			return action, controlPlaneVersionStep{}, true
		}
	}
}

// controlPlaneUpgradePath returns IBM's upgrade path of the cluster through the VersionsCache
// (listControlPlaneUpgrades), so that IBM is asked at most once per cache lifetime and control plane version, however
// often the control plane is reconciled. ok is false when the read failed; failed then says how to go on
// (controlPlaneInputFailed), and no update is requested.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the input of the decision that asked for the path; its control plane version parses
//     (DecideControlPlaneAction asks for the path only then).
func (s *ControlPlaneScope) controlPlaneUpgradePath(ctx context.Context, in ControlPlaneVersionInput) (*kubernetesservice.ControlPlaneUpgrades, controlPlaneVersionStep, bool) {
	v, err := in.parse()
	if err != nil || !v.controlPlaneParsed {
		return nil, controlPlaneVersionStep{outcome: Transient(fmt.Errorf("managed: the upgrade path was asked for a control plane "+
			"version that does not parse (%q; programming error)", in.Cluster.ControlPlaneKubeVersion))}, false
	}
	upgrades, callErr, err := s.listControlPlaneUpgrades(ctx, in.Cluster, v.controlPlane)
	switch {
	case err != nil:
		return nil, controlPlaneVersionStep{outcome: Transient(err)}, false
	case callErr != nil:
		return nil, controlPlaneVersionStep{outcome: s.controlPlaneInputFailed(ctx, in, callErr)}, false
	default:
		return upgrades, controlPlaneVersionStep{}, true
	}
}

// listControlPlaneUpgrades reads IBM's upgrade path of the cluster through the VersionsCache, keyed by identity,
// region, cluster and the version the control plane runs, so that a control plane whose version moved is asked again at
// once. The request carries the cluster's resource group (spec.resourceGroup.id of the IBMCloudManagedCluster) as
// X-Auth-Resource-Group, as IBM needs on every request that names a cluster, Confirmed by the IKS API team
// (2026-11-28). It returns the path, or the failed read (callErr), or err when the IBM clients cannot be built.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer; c.ID is the IBM cluster ID.
//   - controlPlane is the version the control plane runs, without IBM's " (pending)" marker.
func (s *ControlPlaneScope) listControlPlaneUpgrades(ctx context.Context, c *kubernetesservice.Cluster, controlPlane ibmversion.Version) (*kubernetesservice.ControlPlaneUpgrades, *controlPlaneCallError, error) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return nil, nil, err
	}
	clusterID, resourceGroupID := c.ID, s.InfraCluster.Spec.ResourceGroup.ID
	read := func(ctx context.Context) (*kubernetesservice.ControlPlaneUpgrades, error) {
		return clients.kubernetes.ListControlPlaneUpgrades(ctx, clusterID, resourceGroupID)
	}
	upgrades, err := s.params.VersionsCache.ControlPlaneUpgrades(ctx, clients.identity.Key, s.InfraCluster.Spec.Region, clusterID,
		controlPlane.WithoutPending().String(), read)
	if err != nil {
		return nil, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpListControlPlaneUpgrades,
			action: "reading IBM's upgrade path for IBM cluster " + clusterID, err: err}, nil
	}
	return upgrades, nil, nil
}

// controlPlaneWorkers lists every worker of the cluster with one ListWorkers call, for the worker skew guard of
// DecideControlPlaneAction row 9, and the Cluster's IBMCloudManagedMachinePools from the cache (no IBM call), whose
// names and update policies the guard's BlockedByWorkerSkew message names (ControlPlaneVersionInput.Pools). ok is false
// when a list failed; failed then says how to go on (controlPlaneInputFailed for IBM's answer, Transient for the
// cache).
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the input of the decision that asked for the workers; in.Cluster.ID is the IBM cluster ID.
func (s *ControlPlaneScope) controlPlaneWorkers(ctx context.Context, in ControlPlaneVersionInput) ([]kubernetesservice.Worker, []ControlPlaneSkewPool,
	controlPlaneVersionStep, bool) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return nil, nil, controlPlaneVersionStep{outcome: Transient(err)}, false
	}
	clusterID := in.Cluster.ID
	workers, err := clients.kubernetes.ListWorkers(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return nil, nil, controlPlaneVersionStep{outcome: s.controlPlaneInputFailed(ctx, in, &controlPlaneCallError{identity: clients.identity,
			op: kubernetesservice.OpListWorkers, action: "listing the workers of IBM cluster " + clusterID, err: err})}, false
	}
	listed := &infrav1.IBMCloudManagedMachinePoolList{}
	if err := s.params.Client.List(ctx, listed, client.InNamespace(s.Cluster.Namespace),
		client.MatchingLabels{clusterv1.ClusterNameLabel: s.Cluster.Name}); err != nil {
		return nil, nil, controlPlaneVersionStep{outcome: Transient(fmt.Errorf("listing the IBMCloudManagedMachinePools of Cluster %s "+
			"for the worker skew guard: %w", s.Cluster.Name, err))}, false
	}
	pools := make([]ControlPlaneSkewPool, 0, len(listed.Items))
	for i := range listed.Items {
		pool := &listed.Items[i]
		pools = append(pools, ControlPlaneSkewPool{Name: pool.Name, PoolID: pool.Status.PoolID, Policy: pool.Spec.WorkerUpdates.Policy})
	}
	return workers, pools, controlPlaneVersionStep{}, true
}

// controlPlaneInputFailed reports a failed call for an input of DecideControlPlaneAction (the upgrade path,
// ListWorkers) and returns how to go on. A failed read of the upgrade path after a raise of spec.version always sets
// VersionUpToDate (controlPlaneUpgradePathFailure), because without the path no update may be requested; a ListWorkers
// sets it only for a definitive answer (controlPlaneInputFailure). controlPlaneCallFailed then logs IBM's whole answer
// and gives the outcome, whose reason is that condition's. The condition's message is the same for the same failure,
// whatever IBM's incident ID, so a repeated failure writes no status. Every other answer leaves the condition as it is.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - in is the input of the decision that asked for the call.
//   - callErr is the failed call.
func (s *ControlPlaneScope) controlPlaneInputFailed(ctx context.Context, in ControlPlaneVersionInput, callErr *controlPlaneCallError) Outcome {
	class := kubernetesservice.Classify(callErr.op, callErr.err)
	condition, ok := controlPlaneInputFailure(in, class, callErr.action, callErr.err, callErr.identity.Description)
	if callErr.op == kubernetesservice.OpListControlPlaneUpgrades {
		condition, ok = controlPlaneUpgradePathFailure(in, class, callErr.err, callErr.identity.Description)
	}
	if ok {
		conditions.Set(s.ControlPlane, condition)
	}
	return s.controlPlaneCallFailed(ctx, callErr)
}

// requestVersionUpdate is DecideControlPlaneAction row 12: it records the request (status.versionUpdateRequest,
// VersionUpToDate UpgradePending, RollingOut True) with a direct status write, then sends UpdateControlPlaneVersion,
// never with force, and decides again with IBM's answer on record.
//
// When the write fails, nothing is sent, and status.versionUpdateRequest is put back in memory, so that the deferred
// patch does not record a request that was never made; the error brings the next attempt through controller-runtime's
// backoff.
// The conditions stay as decided: they say that CAPIBM requests the update, which the next attempt does. The patch
// helper writes the conditions and the rest of status in separate requests, so a failed write may have stored either
// part. A stored record without a call only delays the request by the grace row; it never sends a second one, and it
// carries no acceptedTime, so it is never taken for a failed update: the failure stays on the safe side.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the decision's input, with IBM's upgrade path and the workers.
//   - action is the RequestUpdate decision.
func (s *ControlPlaneScope) requestVersionUpdate(ctx context.Context, in ControlPlaneVersionInput, action ControlPlaneAction) controlPlaneVersionStep {
	cp := s.ControlPlane
	clients, err := s.ibm(ctx)
	if err != nil {
		return controlPlaneVersionStep{outcome: Transient(err)}
	}
	s.applyControlPlaneAction(action)
	previous := cp.Status.VersionUpdateRequest
	cp.Status.VersionUpdateRequest = action.VersionUpdateRequest
	if err := s.persist(ctx); err != nil {
		cp.Status.VersionUpdateRequest = previous
		return controlPlaneVersionStep{outcome: Transient(fmt.Errorf("recording the control plane update of IBM cluster %s to %s before the "+
			"request: %w", in.Cluster.ID, action.UpdateVersion, err))}
	}
	ctrl.LoggerFrom(ctx).Info("Requesting the control plane minor update", "version", action.UpdateVersion,
		"attempt", action.VersionUpdateRequest.Attempts)
	callErr := clients.kubernetes.UpdateControlPlaneVersion(ctx, in.Cluster.ID, s.InfraCluster.Spec.ResourceGroup.ID, action.UpdateVersion)
	result, err := VersionUpdateCallOutcome(callErr, action.VersionUpdateRequest, clients.identity.Description)
	if err != nil {
		return controlPlaneVersionStep{outcome: Transient(err)}
	}
	failure := &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpUpdateControlPlaneVersion,
		action: fmt.Sprintf("requesting the control plane update of IBM cluster %s to %s", in.Cluster.ID, action.UpdateVersion), err: callErr}
	if callErr != nil && result.Handled {
		// The condition carries IBM's code only, because the incident ID changes with every answer; the incident ID and
		// IBM's description are for IBM support.
		logIBMRefusal(ctx, failure)
	}
	if result.Held {
		return s.heldControlPlaneRequest(action.VersionUpdateRequest, result)
	}
	if result.Terminal {
		conditions.Set(cp, controlPlaneCondition(result.Reason, result.Message))
	}
	return s.afterControlPlaneRequest(ctx, in, action, result, failure)
}

// heldControlPlaneRequest handles IBM's refusal of an UpdateControlPlaneVersion request for a state that passes on its
// own, which took nothing (VersionUpdateCallResult.Held: a CA rotation in progress, 409 E27fd, or a control plane that
// is not deployed, 400 Ef9cc; both observed on IBM Cloud 2026-11-26). The GetCluster of this reconcile did not show
// that state (rows 4 and 5 would have held the request otherwise), either because IBM's answer is newer or because
// IBM's two answers disagree (for example IBM's empty caCertRotationStatus of its error path during a rotation).
//
// It keeps status.versionUpdateRequest as requestVersionUpdate wrote it (this version, the time of the refused request,
// its attempts) and sets VersionUpToDate=False with the hold's reason and message, which is the record of IBM's answer
// (heldRefusal), and RollingOut=False. The record is what holds the next request: the status writes of this reconcile
// enqueue the control plane again at once, and DecideControlPlaneAction sends nothing for controlPlaneHeldRetry after
// the refused request while the Held condition is current, whatever starts the reconcile, then requests again as the
// same attempt.
// Once IBM's state shows the hold (rows 4 and 5), or another row decides, DecideControlPlaneAction drops the record, so
// that the grace and failure rows never hold a request IBM never took. The step asks to be looked at again at the end
// of the hold. Should the deferred patch store only part of this, the stored record either still carries UpgradePending
// (the grace row then holds the request, the safe side, as in requestVersionUpdate) or the Held condition.
//
// Parameters:
//   - request is the status.versionUpdateRequest requestVersionUpdate wrote before the call
//     (ControlPlaneAction.VersionUpdateRequest).
//   - result is VersionUpdateCallOutcome's Held answer.
func (s *ControlPlaneScope) heldControlPlaneRequest(request controlplanev1.VersionUpdateRequest, result VersionUpdateCallResult) controlPlaneVersionStep {
	cp := s.ControlPlane
	conditions.Set(cp, controlPlaneCondition(result.Reason, result.Message))
	conditions.Set(cp, controlPlaneRollingOut(false, ""))
	return controlPlaneVersionStep{outcome: NotDone(IntervalCARotation, result.Reason),
		recheckAt: request.LastRequestTime.Add(controlPlaneHeldRetry)}
}

// afterControlPlaneRequest decides again with the request and IBM's answer on record, so that this reconcile writes
// what the next one computes: the refusal row keeps a Terminal answer, row 10 an accepted or failed request. An
// accepted request (204) gets status.versionUpdateRequest.acceptedTime, the record that IBM took it. IBM's answer that
// an update is already pending (409, VersionUpdateCallResult.UpdatePending) gets none: it does not say that the pending
// update is this one, so row 1 records the acceptance once IBM shows its target on the requested minor. It returns the
// outcome of the answer:
// Terminal for a refusal (the controller logs it; the control plane's own poll and the resend time bring the next
// look), the update poll for an accepted request and for a pending one, and controlPlaneCallFailed's handling for any
// other answer, whose next request follows the grace row because status.versionUpdateRequest records the attempt.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the decision's input of the request.
//   - action is the RequestUpdate decision.
//   - result is VersionUpdateCallOutcome's answer.
//   - failure is the failed call, used when result is not Handled.
func (s *ControlPlaneScope) afterControlPlaneRequest(ctx context.Context, in ControlPlaneVersionInput, action ControlPlaneAction,
	result VersionUpdateCallResult, failure *controlPlaneCallError) controlPlaneVersionStep {
	if result.Accepted {
		action.VersionUpdateRequest.AcceptedTime = s.now()
		s.ControlPlane.Status.VersionUpdateRequest.AcceptedTime = action.VersionUpdateRequest.AcceptedTime
	}
	in.VersionUpdateRequest = action.VersionUpdateRequest
	in.CurrentUpToDate = controlPlaneConditionCopy(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	after, err := DecideControlPlaneAction(in)
	if err != nil {
		// The same input was decided a moment ago; only a programming error gets here.
		return controlPlaneVersionStep{outcome: Transient(fmt.Errorf("deciding the control plane version after the request: %w", err))}
	}
	s.applyControlPlaneAction(after)
	step := controlPlaneVersionStep{recheckAt: after.RecheckAt}
	switch {
	case result.Terminal:
		step.outcome = Terminal(result.Reason, result.Message)
	case result.Accepted, result.UpdatePending:
		step.outcome = NotDone(IntervalVersionUpdate, after.UpToDate.Reason)
	default:
		step.outcome = s.controlPlaneCallFailed(ctx, failure)
	}
	return step
}

// applyControlPlaneAction writes a decision into the control plane: VersionUpToDate and RollingOut (util/conditions
// keeps their transition times), the removal of status.versionUpdateRequest once the control plane reached its minor or
// the spec went back to the control plane's minor (DecideControlPlaneAction row 2), and
// status.versionUpdateRequest.acceptedTime once IBM shows the requested update (row 1). The record of a new request is
// written by requestVersionUpdate.
//
// Parameters:
//   - action is DecideControlPlaneAction's answer.
func (s *ControlPlaneScope) applyControlPlaneAction(action ControlPlaneAction) {
	cp := s.ControlPlane
	if action.ClearVersionUpdate {
		cp.Status.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{}
	}
	if !action.AcceptedTime.IsZero() && cp.Status.VersionUpdateRequest.Version != "" {
		cp.Status.VersionUpdateRequest.AcceptedTime = action.AcceptedTime
	}
	if action.UpToDate.Type != "" {
		conditions.Set(cp, action.UpToDate)
	}
	if action.RollingOut.Type != "" {
		conditions.Set(cp, action.RollingOut)
	}
}

// controlPlaneWaitOutcome returns the outcome of a decision that requests nothing, for the controller's requeue (the
// named intervals of outcome.go): versionUpdatePoll while IBM shows an update or a request awaits it (row 1, row 10);
// Done for an up-to-date control plane; Terminal for what only a human fixes (a spec IBM cannot reach, rows 6-8, a kept
// refusal, and a failed update, rows F and 11, which only IBM support repairs); the CA rotation poll while a step of a
// CA rotation that IBM works on blocks the update (row 4, IsCARotationInProgress); the steady interval for the other
// holds (row 4 while IBM waits for the workers and the rotate, which takes as long as the drained replacements or, for
// a rotation CAPIBM does not drive, days, or reports an unknown status, and rows C, 5 and 9) and for a control plane
// version that does not parse (Unknown), which change on IBM's or the owner's schedule. RecheckAt, which the controller
// applies as well, brings a resend time or the end of a Held answer's hold forward.
//
// Parameters:
//   - action is DecideControlPlaneAction's answer; RequestUpdate is false.
//   - caRotationStatus is the caCertRotationStatus.status DecideControlPlaneAction decided on.
func controlPlaneWaitOutcome(action ControlPlaneAction, caRotationStatus string) Outcome {
	reason := action.UpToDate.Reason
	switch {
	case action.UpdatePending:
		return NotDone(IntervalVersionUpdate, action.RollingOut.Reason)
	case action.UpToDate.Status == metav1.ConditionTrue:
		return Done()
	}
	switch reason {
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason:
		return Terminal(reason, action.UpToDate.Message)
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason:
		return NotDone(IntervalVersionUpdate, reason)
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason:
		if IsCARotationInProgress(caRotationStatus) {
			return NotDone(IntervalCARotation, reason)
		}
		return NotDone(IntervalSteadyState, reason)
	default:
		return NotDone(IntervalSteadyState, reason)
	}
}

// controlPlaneCallFailed returns how to go on after a failed IBM call of the control plane version step (the upgrade
// path read, ListWorkers, or an UpdateControlPlaneVersion answer VersionUpdateCallOutcome leaves to the caller), by the
// class that kubernetesservice.Classify gives it. It writes no condition itself: controlPlaneInputFailed sets
// VersionUpToDate for a failed input call before it calls this, the grace row reports a failed
// UpdateControlPlaneVersion, and IBMClusterProvisioned, which reports the calls of the binding, was set True by the
// GetCluster of this reconcile, so flipping it here would move its transition time on every reconcile. The outcome's
// reason is VersionUpToDate's. The classes:
//
//   - 401: only this identity's authenticator is rebuilt; the next attempt follows at the steady interval, about 5
//     minutes later.
//   - 429: the rate-limit backoff.
//   - 5xx, timeouts, connection errors and anything unknown: the error is returned, for controller-runtime's backoff.
//   - Every definitive answer (controlPlaneCallDefinitive: 403, 400, 404) is logged with IBM's whole answer, incident
//     ID included, and the step asks for terminalRecheck. The controller merges that with the flow's requeue
//     (resultWithControlPlaneVersion), so the step in fact runs again at the next poll of the control plane, usually
//     the 5 m steady poll, and no later than RecheckAt when the decision named one: a failed upgrade path read or
//     ListWorkers is then made again. An UpdateControlPlaneVersion answer of this kind is not sent again then; the
//     grace row holds it, because status.versionUpdateRequest records the attempt.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - callErr is the failed call.
func (s *ControlPlaneScope) controlPlaneCallFailed(ctx context.Context, callErr *controlPlaneCallError) Outcome {
	reason := conditions.GetReason(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	switch class := kubernetesservice.Classify(callErr.op, callErr.err); {
	case class == kubernetesservice.ClassUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(callErr.identity.Key)
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalSteadyState, reason)
	case class == kubernetesservice.ClassRateLimited:
		return RateLimited(kubernetesservice.RateLimitBackoff(callErr.err))
	case controlPlaneCallDefinitive(class):
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalTerminalRecheck, reason)
	default:
		return Transient(callErr)
	}
}

// controlPlaneConditionCopy returns a copy of cp's condition of conditionType, or nil when it has none. util/conditions
// Get returns a pointer into the condition list, which a later Set changes in place; a decision input must keep the
// condition as it was read.
//
// Parameters:
//   - cp is the control plane.
//   - conditionType is the condition's type.
func controlPlaneConditionCopy(cp *controlplanev1.IBMCloudManagedControlPlane, conditionType string) *metav1.Condition {
	if condition := conditions.Get(cp, conditionType); condition != nil {
		return condition.DeepCopy()
	}
	return nil
}
