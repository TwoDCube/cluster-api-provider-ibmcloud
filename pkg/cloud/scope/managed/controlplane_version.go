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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the control plane version step of the control plane flow: the control plane minor update. The decision
// is the pure DecideControlPlaneAction (controlplane_version_decision.go); the scope only gathers its inputs, makes the
// IBM calls it names and writes its answer into status.versionUpdateRequest and the VersionUpToDate and RollingOut
// conditions:
//
//   - The inputs that cost a call are fetched only when the decision asks for them: IBM's offered versions through the
//     VersionsCache, keyed by identity and region (NeedsOfferedVersions), and the workers through one ListWorkers
//     (NeedsWorkers), each followed by a fresh decision. A reconcile that requests nothing therefore makes no call
//     beyond the control plane's GetCluster.
//   - A request first writes status.versionUpdateRequest with VersionUpToDate=False/UpgradePending and RollingOut=True
//     in a direct status patch (PersistFunc). Only when that write succeeded is UpdateControlPlaneVersion sent, so that
//     every request IBM may have received is on record and the grace and backoff rows hold the next one.
//   - IBM's answer (VersionUpdateCallOutcome) is folded back into the inputs and decided once more: a Terminal refusal
//     becomes the condition the refusal row keeps, an accepted request the UpgradePending of row 10. The conditions
//     this reconcile writes are therefore the ones the next reconcile computes from the same state, so the controller's
//     own status patch starts no second one, and a repeated refusal writes nothing, because the messages carry IBM's
//     error code only, never the incident ID that changes with every answer.
//   - The decision's RecheckAt (the end of the pending grace, or the retry time a message names) goes to the controller
//     through ControlPlaneVersionRequeueAfter, which requeues no later than it: a refused or failed request is sent
//     again at that time without a spec change or a manual trigger.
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
// watched change (ControlPlaneAction.RecheckAt: the end of VersionUpdatePendingGrace, or the retry time of an update
// that has not taken effect or that IBM refused), or 0 when there is no such time. The controller requeues no later
// than this, so that a held request is sent again at the retry time its message names (DecideControlPlaneAction rows 10
// and 11 and the refusal row). A time already reached gives one second, the shortest wait that still lets the clock
// pass it.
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
//     request limiter is a token bucket that does not know it, so the step's ListVersions, ListWorkers or
//     UpdateControlPlaneVersion would go out inside IBM's wait. An UpdateControlPlaneVersion that IBM then refused with
//     429 would still be on record in status.versionUpdateRequest, so the grace and backoff rows would hold the next
//     request for an hour and report UpgradeFailed for a request IBM never took. The controller keeps the flow's
//     Retry-After requeue (resultWithControlPlaneVersion), and the next reconcile runs the step from the persisted
//     status and IBM's state, so nothing is lost by waiting.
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

// controlPlaneVersion decides the control plane update, writes the decision, and makes the request when it says so.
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
	if action.RequestUpdate {
		return s.requestVersionUpdate(ctx, in, action)
	}
	s.applyControlPlaneAction(action)
	return controlPlaneVersionStep{outcome: controlPlaneWaitOutcome(action), recheckAt: action.RecheckAt}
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
		Now:                  s.now().Time,
	}
}

// decideControlPlane runs DecideControlPlaneAction and fetches the inputs it asks for, each followed by a fresh
// decision: the offered versions through the VersionsCache, then the workers through one ListWorkers. It writes the
// answers into in, so that a decision after the request sees them. ok is false when the step ends without a decision:
// an input call failed (failed says how to go on), or DecideControlPlaneAction rejected its input (logged; the step
// then waits for the next steady poll, because IBM's masterKubeVersion is what does not parse, and only a parser change
// helps: the forms IBM reports during a control plane update are not yet verified against IBM Cloud). Neither writes a
// condition, so the VersionUpToDate of an earlier reconcile stays in place; controlPlaneCallFailed names the known
// limitation that follows.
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
		case action.NeedsOfferedVersions && in.Offered == nil:
			versions, failed, ok := s.controlPlaneOfferedVersions(ctx)
			if !ok {
				return ControlPlaneAction{}, failed, false
			}
			in.Offered = versions
		case action.NeedsWorkers && !in.WorkersListed:
			workers, failed, ok := s.controlPlaneWorkers(ctx, in.Cluster.ID)
			if !ok {
				return ControlPlaneAction{}, failed, false
			}
			in.Workers, in.WorkersListed = workers, true
		case action.NeedsOfferedVersions || action.NeedsWorkers:
			// DecideControlPlaneAction asks for each input only while it is missing; asking again would loop.
			return ControlPlaneAction{}, controlPlaneVersionStep{outcome: Transient(fmt.Errorf("managed: DecideControlPlaneAction asked for an "+
				"input that is already set (offered %t, workers listed %t; programming error)", in.Offered != nil,
				in.WorkersListed))}, false
		default:
			return action, controlPlaneVersionStep{}, true
		}
	}
}

// controlPlaneOfferedVersions returns IBM's offered versions through the VersionsCache of the identity and region, so
// that IBM is asked at most once per cache lifetime whatever the number of control planes. ok is false when the list
// failed; failed then says how to go on (controlPlaneCallFailed).
//
// Parameters:
//   - ctx is the reconcile context.
func (s *ControlPlaneScope) controlPlaneOfferedVersions(ctx context.Context) (*kubernetesservice.Versions, controlPlaneVersionStep, bool) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return nil, controlPlaneVersionStep{outcome: Transient(err)}, false
	}
	region := s.InfraCluster.Spec.Region
	versions, err := s.params.VersionsCache.Get(ctx, clients.identity.Key, region, clients.kubernetes.ListVersions)
	if err != nil {
		return nil, controlPlaneVersionStep{outcome: s.controlPlaneCallFailed(ctx, &controlPlaneCallError{identity: clients.identity,
			op: kubernetesservice.OpListVersions, action: "listing the versions IBM Cloud offers in region " + region, err: err})}, false
	}
	return versions, controlPlaneVersionStep{}, true
}

// controlPlaneWorkers lists every worker of the cluster with one ListWorkers call, for the worker skew guard of
// DecideControlPlaneAction row 9. ok is false when the list failed; failed then says how to go on
// (controlPlaneCallFailed).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clusterID is the IBM cluster ID.
func (s *ControlPlaneScope) controlPlaneWorkers(ctx context.Context, clusterID string) ([]kubernetesservice.Worker, controlPlaneVersionStep, bool) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return nil, controlPlaneVersionStep{outcome: Transient(err)}, false
	}
	workers, err := clients.kubernetes.ListWorkers(ctx, clusterID)
	if err != nil {
		return nil, controlPlaneVersionStep{outcome: s.controlPlaneCallFailed(ctx, &controlPlaneCallError{identity: clients.identity,
			op: kubernetesservice.OpListWorkers, action: "listing the workers of IBM cluster " + clusterID, err: err})}, false
	}
	return workers, controlPlaneVersionStep{}, true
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
// part. A stored record without a call only delays the request by the grace and backoff rows; it never sends a second
// one, so the failure stays on the safe side.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the decision's input, with the offered versions and the workers.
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
	callErr := clients.kubernetes.UpdateControlPlaneVersion(ctx, in.Cluster.ID, action.UpdateVersion)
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
	if result.Terminal {
		conditions.Set(cp, controlPlaneCondition(result.Reason, result.Message))
	}
	return s.afterControlPlaneRequest(ctx, in, action, result, failure)
}

// afterControlPlaneRequest decides again with the request and IBM's answer on record, so that this reconcile writes
// what the next one computes: the refusal row keeps a Terminal answer, row 10 an accepted or failed request. It returns
// the outcome of the answer: Terminal for a refusal (the controller logs it; the control plane's own poll and the retry
// time bring the next look), the control plane update poll for an accepted request, and controlPlaneCallFailed's
// handling for any other answer, whose retry follows the grace and backoff rows because status.versionUpdateRequest
// records the attempt.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in is the decision's input of the request.
//   - action is the RequestUpdate decision.
//   - result is VersionUpdateCallOutcome's answer.
//   - failure is the failed call, used when result is not Handled.
func (s *ControlPlaneScope) afterControlPlaneRequest(ctx context.Context, in ControlPlaneVersionInput, action ControlPlaneAction,
	result VersionUpdateCallResult, failure *controlPlaneCallError) controlPlaneVersionStep {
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
	case result.Accepted:
		step.outcome = NotDone(IntervalVersionUpdate, after.UpToDate.Reason)
	default:
		step.outcome = s.controlPlaneCallFailed(ctx, failure)
	}
	return step
}

// applyControlPlaneAction writes a decision into the control plane: VersionUpToDate and RollingOut (util/conditions
// keeps their transition times), and the removal of status.versionUpdateRequest once the control plane reached its
// minor (DecideControlPlaneAction row 2). The record of a new request is written by requestVersionUpdate.
//
// Parameters:
//   - action is DecideControlPlaneAction's answer.
func (s *ControlPlaneScope) applyControlPlaneAction(action ControlPlaneAction) {
	cp := s.ControlPlane
	if action.ClearVersionUpdate {
		cp.Status.VersionUpdateRequest = controlplanev1.VersionUpdateRequest{}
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
// Done for an up-to-date control plane; Terminal for what only a human fixes (a spec IBM cannot reach, rows 6-8, and a
// kept refusal); the CA rotation poll while a rotation blocks the update (row 4); the steady interval for the other
// holds (rows 5, 9 and 11), which change on IBM's schedule. RecheckAt, which the controller applies as well, brings a
// retry time forward.
//
// Parameters:
//   - action is DecideControlPlaneAction's answer; RequestUpdate is false.
func controlPlaneWaitOutcome(action ControlPlaneAction) Outcome {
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
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDatePermissionDeniedReason:
		return Terminal(reason, action.UpToDate.Message)
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason:
		return NotDone(IntervalVersionUpdate, reason)
	case controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason:
		return NotDone(IntervalCARotation, reason)
	default:
		return NotDone(IntervalSteadyState, reason)
	}
}

// controlPlaneCallFailed reports a failed IBM call of the control plane version step (ListVersions, ListWorkers, or an
// UpdateControlPlaneVersion answer VersionUpdateCallOutcome leaves to the caller) and returns how to go on, by the
// class that kubernetesservice.Classify gives it. It writes no condition: the step's conditions report the update, not
// the call, and IBMClusterProvisioned, which reports the calls of the binding, was set True by the GetCluster of this
// reconcile, so flipping it here would move its transition time on every reconcile. The reasons:
//
//   - 401: only this identity's authenticator is rebuilt; the next attempt follows at the steady interval, about 5
//     minutes later.
//   - 429: the rate-limit backoff.
//   - 5xx, timeouts, connection errors and anything unknown: the error is returned, for controller-runtime's backoff.
//   - Every other answer (403, 400, 404) is definitive for now: it is logged with IBM's whole answer, incident ID
//     included, and the step asks for terminalRecheck. The controller merges that with the flow's requeue
//     (resultWithControlPlaneVersion), so the step in fact runs again at the next poll of the control plane, usually
//     the 5 m steady poll, and no later than RecheckAt when the decision named one: a failed ListVersions or
//     ListWorkers is then made again. An UpdateControlPlaneVersion answer of this kind is not sent again then; the
//     grace and backoff rows hold it, because status.versionUpdateRequest records the attempt.
//
// Known limitation: because a failed ListVersions or ListWorkers writes nothing, the VersionUpToDate of an
// earlier reconcile stays as it is until the call succeeds, at every poll. After a raise of spec.version
// that is a True/UpToDate whose message still says the control plane runs the minor the spec asks for; only its
// observedGeneration, older than metadata.generation, and the controller log show that it is stale. A
// VersionUpToDate reason for a failed input call would need a new API constant and its documentation.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - callErr is the failed call.
func (s *ControlPlaneScope) controlPlaneCallFailed(ctx context.Context, callErr *controlPlaneCallError) Outcome {
	reason := conditions.GetReason(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	switch kubernetesservice.Classify(callErr.op, callErr.err) {
	case kubernetesservice.ClassUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(callErr.identity.Key)
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalSteadyState, reason)
	case kubernetesservice.ClassRateLimited:
		return RateLimited(kubernetesservice.RateLimitBackoff(callErr.err))
	case kubernetesservice.ClassTransient, kubernetesservice.ClassUnknown:
		return Transient(callErr)
	default:
		logIBMRefusal(ctx, callErr)
		return NotDone(IntervalTerminalRecheck, reason)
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
