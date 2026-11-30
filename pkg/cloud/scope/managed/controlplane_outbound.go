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
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the outbound traffic protection step of the control plane flow. An explicit
// spec.outboundTrafficProtection is the truth: the create request carries it (DisableOutboundTrafficProtectionAtCreate),
// and afterwards this step changes the IBM cluster to it with IBM's outbound traffic protection operation whenever IBM
// reports another value, whether the spec changed, someone changed the cluster outside CAPIBM (for example with
// "ibmcloud ks vpc outbound-traffic-protection"), or the control plane bound an existing cluster. An omitted value is
// never enforced: the create gets IBM's default, and afterwards the step only reports IBM's value (NotManaged), so that a
// control plane written without the field (before it existed, for a cluster handed over through "Recovering ownership",
// or restored from a backup) never cuts or opens the egress of a running cluster. The decision is the pure
// DecideOutboundTrafficProtection; the scope gathers its inputs, writes its answer into
// status.outboundTrafficProtectionChange and the OutboundTrafficProtectionUpToDate condition, and makes the one call it
// names:
//
//   - A request first writes status.outboundTrafficProtectionChange (value, lastRequestTime, attempts) with
//     OutboundTrafficProtectionUpToDate=False/Changing in a direct status patch (PersistFunc). Only when that write
//     succeeded is the request sent, so that every request IBM may have received is on record and no request is ever
//     sent twice in a row without a look at the cluster between.
//   - IBM's answer is folded back: 202 records acceptedTime, and CAPIBM reads the cluster every minute
//     (OutboundTrafficProtectionConfirmPoll) and asks again only when IBM still reports the old value
//     OutboundTrafficProtectionConfirmWindow after the request. A lost answer (no answer, 429, 5xx) leaves acceptedTime
//     empty, and CAPIBM asks again only after OutboundTrafficProtectionLostAnswerBackoff, reading the cluster at every poll
//     meanwhile. A busy answer (HTTP 409, or IBM's codes for a CA rotation step or a control plane that is not
//     deployed) is recorded as WaitingForCluster with IBM's status and code, and asked again after the same backoff. A
//     refusal (any other 4xx) is recorded in the condition, ChangeRefused or, for 401 and 403, PermissionDenied, with
//     IBM's code; IBM's description goes to a Warning event; CAPIBM asks again OutboundTrafficProtectionRefusalHold
//     after the refused request.
//   - The step sends nothing while OutboundTrafficProtectionChangeBlocker names a reason (the control plane not
//     deployed, the cluster not normal or warning, a control plane update pending, a CA rotation step running), nor
//     within VersionUpdatePendingGrace after CAPIBM's own updateMaster request, which IBM may not show yet.
//   - The decision's RecheckAt (the next poll of a change in progress, the end of a hold) goes to the controller through
//     OutboundTrafficProtectionRequeueAfter, which requeues no later than it.
//
// The step runs for every bound IBM cluster that exists and is no longer being created, after the control plane version
// step, except in a reconcile in which IBM answered a call of the access steps or of the control plane version step
// with 429: IBM's Retry-After holds its call too. It does not wait for the control plane's initialization: the
// protection does not depend on the kubeconfig.

// outboundStep is what the outbound traffic protection step of one reconcile left for the controller's requeue.
type outboundStep struct {
	// outcome is the step's outcome; the zero Outcome when the step did not run in this reconcile.
	outcome Outcome
	// recheckAt is OutboundTrafficProtectionAction.RecheckAt of the last decision; the zero time when there is none.
	recheckAt time.Time
}

// OutboundTrafficProtectionOutcome returns the outcome of the outbound traffic protection step
// (reconcileOutboundTrafficProtection) in this reconcile: the zero Outcome (Kind "") when the step did not run, because
// the IBM cluster is not bound, does not exist yet or is being created, or IBM rate limited an earlier call of this
// reconcile. The controller merges it with the outcome of ReconcileNormal and of the control plane version step.
func (s *ControlPlaneScope) OutboundTrafficProtectionOutcome() Outcome {
	return s.outboundStep.outcome
}

// OutboundTrafficProtectionRequeueAfter returns how long from now the outbound traffic protection decision may change
// without any watched change (OutboundTrafficProtectionAction.RecheckAt: the next look at a change in progress, or the
// end of a hold), or 0 when there is no such time. A time already reached gives one second, the shortest wait that
// still lets the clock pass it.
func (s *ControlPlaneScope) OutboundTrafficProtectionRequeueAfter() time.Duration {
	recheck := s.outboundStep.recheckAt
	if recheck.IsZero() {
		return 0
	}
	return max(recheck.Sub(s.params.Clock.Now()), time.Second)
}

// OutboundTrafficProtectionInput is what DecideOutboundTrafficProtection decides on.
type OutboundTrafficProtectionInput struct {
	// Desired is spec.outboundTrafficProtection; "" when it is omitted, which CAPIBM never enforces (row 0).
	Desired controlplanev1.OutboundTrafficProtectionPolicy
	// Cluster is this reconcile's GetCluster answer; its OutboundTrafficProtection is IBM's value.
	Cluster *kubernetesservice.Cluster
	// Change is status.outboundTrafficProtectionChange: the latest request CAPIBM sent.
	Change controlplanev1.OutboundTrafficProtectionChange
	// Refused is true when the OutboundTrafficProtectionUpToDate condition records IBM's refusal of Change's request
	// (ChangeRefused or PermissionDenied): the condition is the only record of that answer, as for a control plane
	// update.
	Refused bool
	// Busy is true when the OutboundTrafficProtectionUpToDate condition records that IBM answered Change's request as busy
	// (WaitingForCluster while the request is not accepted): the condition is the only record of IBM's status and code.
	Busy bool
	// VersionUpdateRequested is status.versionUpdateRequest.lastRequestTime: CAPIBM's latest updateMaster request; zero
	// when none.
	VersionUpdateRequested time.Time
	// CARotationRequested is the reason of the CertificateAuthorityUpToDate condition as the CA rotation step of this
	// reconcile left it, when that reason says that a CA step CAPIBM asked for is in flight: CreatingCertificateAuthority
	// or RotatingCertificateAuthority (CAPIBM sent createCA or rotateCACert, in this reconcile or earlier, and IBM works on
	// the step or does not show it yet); "" otherwise. IBM's getCluster answer of this reconcile predates a request the
	// CA step has just sent, so without it the change would go out right after a createCA or rotateCACert, into a
	// control plane IBM is about to refresh (IBM refuses a control plane update in every CA step: 409 E27fd, observed
	// on IBM Cloud 2026-11-26). An answer IBM refused, held as busy or answered with Effc1 is no step in flight.
	CARotationRequested string
	// Now is the time of the decision, at the precision of the API.
	Now time.Time
}

// OutboundTrafficProtectionAction is DecideOutboundTrafficProtection's answer.
type OutboundTrafficProtectionAction struct {
	// Condition is the OutboundTrafficProtectionUpToDate condition to write, unless KeepCondition. With Send it is the
	// condition of the request about to be sent; the step replaces it with the one IBM's answer gives.
	Condition metav1.Condition
	// KeepCondition is true when the current condition stays as it is: it records IBM's refusal or busy answer, whose
	// message carries IBM's status and code, which the decision does not know.
	KeepCondition bool
	// Change is status.outboundTrafficProtectionChange to write; the zero value clears it.
	Change controlplanev1.OutboundTrafficProtectionChange
	// Send is true when CAPIBM sends the change to Desired now.
	Send bool
	// RecheckAt is when the decision may change without a watched change: the next look at a change in progress, or
	// the end of a hold. The zero time means the controller's own cadence.
	RecheckAt time.Time
}

// DecideOutboundTrafficProtection decides the outbound traffic protection step from IBM's value, the spec and the
// latest request on record. It is pure. Its rows, in order:
//
//	row  spec / IBM reports          latest request                    -> condition              request  recheck
//	0    spec omitted                any (cleared)                     True/NotManaged           no       none
//	1    no value, or one unknown    any (kept)                        Unknown/NotReported       no       none
//	2    the desired value           any (cleared)                     True/UpToDate             no       none
//	3    another value               for it, refused or busy, within   kept (ChangeRefused,      no       hold end
//	                                 its hold                          PermissionDenied or
//	                                                                   WaitingForCluster)
//	4    another value               for it, accepted, within window   False/Changing            no       next poll
//	5    another value               for it, answer lost, in backoff   False/Changing            no       next poll
//	6    another value               none, or over; change blocked     False/WaitingForCluster   no       grace end
//	7    another value               none, or over; change allowed     False/Changing            yes      next poll
//
// A cluster CAPIBM has not read (nil) gives row 1 whatever the spec. Row 0 is why an omitted
// spec.outboundTrafficProtection never changes a running cluster: the field is unset on every control plane written
// before it existed, on one that binds an existing cluster through "Recovering ownership", and on one restored from such
// a backup, and enforcing IBM's default there would cut the public egress of running workloads that nobody asked to
// cut. "For it" means a request for the desired value; a request for the other value (the spec changed back) counts as
// none. Rows 4 and 5 wait for IBM to show a request that may have arrived, so that no request is sent twice in a row
// blindly; row 3 waits out a refusal (an hour) or a busy answer (the backoff of a lost answer). Row 6 waits while IBM's
// cluster is not ready for the change (OutboundTrafficProtectionChangeBlocker), while IBM may not show a control plane
// update CAPIBM requested yet (VersionUpdatePendingGrace), and while a CA step CAPIBM asked for is in flight
// (CARotationRequested), so that the change never goes out into a control plane IBM is about to refresh for another
// request.
//
// Parameters:
//   - in: the decision's inputs; in.Cluster may be nil, which row 1 reports.
func DecideOutboundTrafficProtection(in OutboundTrafficProtectionInput) OutboundTrafficProtectionAction {
	if in.Cluster == nil {
		// Row 1: nothing read, nothing decided.
		return OutboundTrafficProtectionAction{Change: in.Change, Condition: outboundCondition(metav1.ConditionUnknown,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason,
			"CAPIBM has not read the IBM cluster")}
	}
	label := fmt.Sprintf("IBM cluster %s", in.Cluster.ID)
	observed, known := ObserveOutboundTrafficProtection(in.Cluster.OutboundTrafficProtection)
	reported := "does not report the outbound traffic protection of " + label
	switch {
	case known:
		reported = fmt.Sprintf("reports outbound traffic protection %s for %s", observed, label)
	case in.Cluster.OutboundTrafficProtection != "":
		reported = fmt.Sprintf("reports outbound traffic protection %q for %s, a value CAPIBM does not know", in.Cluster.OutboundTrafficProtection, label)
	}
	desired := in.Desired
	switch {
	case desired == "":
		// Row 0.
		return OutboundTrafficProtectionAction{Condition: outboundCondition(metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason,
			fmt.Sprintf("spec.outboundTrafficProtection is not set, so CAPIBM does not change the outbound traffic protection; "+
				"IBM %s; set the field to Enabled or Disabled to have CAPIBM keep the cluster at that value", reported))}
	case !known:
		// Row 1.
		return OutboundTrafficProtectionAction{Change: in.Change, Condition: outboundCondition(metav1.ConditionUnknown,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason,
			fmt.Sprintf("IBM %s, so CAPIBM can neither confirm nor change it; spec.outboundTrafficProtection asks for %s", reported, desired))}
	case observed == desired:
		// Row 2.
		return OutboundTrafficProtectionAction{Condition: outboundCondition(metav1.ConditionTrue,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason, "IBM "+reported)}
	}

	change := in.Change
	if change.Value == desired && !change.LastRequestTime.IsZero() {
		end := outboundWindowEnd(change, in.Refused)
		if in.Now.Before(end) {
			if in.Refused || in.Busy {
				// Row 3.
				return OutboundTrafficProtectionAction{Change: change, KeepCondition: true, RecheckAt: end}
			}
			// Rows 4 and 5.
			return OutboundTrafficProtectionAction{Change: change, RecheckAt: earlier(in.Now.Add(OutboundTrafficProtectionConfirmPoll), end),
				Condition: outboundChangingCondition(label, observed, change, end)}
		}
	} else {
		change = controlplanev1.OutboundTrafficProtectionChange{}
	}

	blocker := OutboundTrafficProtectionChangeBlocker(in.Cluster)
	var blockedUntil time.Time
	if graceEnd := in.VersionUpdateRequested.Add(VersionUpdatePendingGrace); blocker == "" && !in.VersionUpdateRequested.IsZero() &&
		in.Now.Before(graceEnd) {
		blocker = fmt.Sprintf("IBM shows the control plane update CAPIBM requested at %s, or %s after it", bindingTime(in.VersionUpdateRequested),
			VersionUpdatePendingGrace)
		blockedUntil = graceEnd
	}
	if blocker == "" && in.CARotationRequested != "" {
		// No recheck time: the CA step looks at IBM every minute while its request is in flight (IntervalCARotation).
		blocker = fmt.Sprintf("IBM has finished the step of the CA rotation that CAPIBM asked for (CertificateAuthorityUpToDate "+
			"is %s)", in.CARotationRequested)
	}
	if blocker != "" {
		// Row 6: an expired request for the desired value stays on record, so the next request counts on from it.
		return OutboundTrafficProtectionAction{Change: in.Change, RecheckAt: blockedUntil, Condition: outboundCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason,
			fmt.Sprintf("IBM reports outbound traffic protection %s for %s, and spec.outboundTrafficProtection asks for %s; CAPIBM "+
				"changes it once %s", observed, label, desired, blocker))}
	}

	// Row 7.
	next := controlplanev1.OutboundTrafficProtectionChange{Value: desired, LastRequestTime: metav1.NewTime(in.Now),
		Attempts: nextAttempt(change.Attempts)}
	return OutboundTrafficProtectionAction{Change: next, Send: true, RecheckAt: in.Now.Add(OutboundTrafficProtectionConfirmPoll),
		Condition: outboundCondition(metav1.ConditionFalse,
			controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason,
			fmt.Sprintf("CAPIBM asks IBM to %s outbound traffic protection of %s (request %d at %s); IBM reports %s", outboundVerb(desired),
				label, next.Attempts, bindingTime(in.Now), observed))}
}

// outboundWindowEnd returns when CAPIBM may ask again after the request change records: OutboundTrafficProtectionRefusalHold
// after a refused request, OutboundTrafficProtectionConfirmWindow after an accepted one, and
// OutboundTrafficProtectionLostAnswerBackoff after one whose answer was lost or that IBM answered as busy.
//
// Parameters:
//   - change: the request on record; its LastRequestTime is set.
//   - refused: whether IBM refused it.
func outboundWindowEnd(change controlplanev1.OutboundTrafficProtectionChange, refused bool) time.Time {
	switch {
	case refused:
		return change.LastRequestTime.Add(OutboundTrafficProtectionRefusalHold)
	case !change.AcceptedTime.IsZero():
		return change.LastRequestTime.Add(OutboundTrafficProtectionConfirmWindow)
	default:
		return change.LastRequestTime.Add(OutboundTrafficProtectionLostAnswerBackoff(change.Attempts))
	}
}

// outboundChangingCondition is the Changing condition of a request on record that IBM has not applied yet (rows 4 and
// 5). The message names the request's time and number, IBM's answer and when CAPIBM asks again, never the current
// time, so it is the same at every poll and writes nothing new.
//
// Parameters:
//   - label names the IBM cluster.
//   - observed is IBM's value.
//   - change is the request on record.
//   - end is when CAPIBM asks again (outboundWindowEnd).
func outboundChangingCondition(label string, observed controlplanev1.OutboundTrafficProtectionPolicy,
	change controlplanev1.OutboundTrafficProtectionChange, end time.Time) metav1.Condition {
	answer := "and IBM accepted it"
	if change.AcceptedTime.IsZero() {
		answer = "and IBM did not confirm it (no answer, a rate limit or a server error)"
	}
	return outboundCondition(metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason,
		fmt.Sprintf("CAPIBM asked IBM to %s outbound traffic protection of %s at %s (request %d), %s; IBM still reports %s; "+
			"CAPIBM reads the cluster every %s and asks again at %s if IBM still reports %s then", outboundVerb(change.Value), label,
			bindingTime(change.LastRequestTime.Time), change.Attempts, answer, observed, OutboundTrafficProtectionConfirmPoll,
			bindingTime(end), observed))
}

// outboundCondition returns an OutboundTrafficProtectionUpToDate condition.
//
// Parameters:
//   - status, reason and message are the condition's.
func outboundCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition,
		Status: status, Reason: reason, Message: message}
}

// outboundVerb returns "enable" for Enabled and "disable" for Disabled. value is the protection asked for.
func outboundVerb(value controlplanev1.OutboundTrafficProtectionPolicy) string {
	if value == controlplanev1.OutboundTrafficProtectionDisabled {
		return "disable"
	}
	return "enable"
}

// outboundWireValue returns kubernetesservice's value for an API value. value is Enabled or Disabled.
func outboundWireValue(value controlplanev1.OutboundTrafficProtectionPolicy) string {
	if value == controlplanev1.OutboundTrafficProtectionDisabled {
		return kubernetesservice.OutboundTrafficProtectionDisabled
	}
	return kubernetesservice.OutboundTrafficProtectionEnabled
}

// nextAttempt returns attempts + 1, saturating at the largest int32. attempts is the count on record.
func nextAttempt(attempts int32) int32 {
	if attempts == math.MaxInt32 {
		return math.MaxInt32
	}
	return attempts + 1
}

// earlier returns the earlier of a and b.
func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// reconcileOutboundTrafficProtection runs the outbound traffic protection step for a bound IBM cluster that exists,
// and keeps its outcome and recheck time for the controller (OutboundTrafficProtectionOutcome,
// OutboundTrafficProtectionRequeueAfter). It does nothing when IBM answered a call of this reconcile with 429 (flow, the
// control plane version step or the CA rotation step): IBM's Retry-After holds this step's call too, and the next
// reconcile decides from the persisted status and IBM's state.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
//   - flow is the outcome of the access steps of this reconcile (reconcileAccess).
func (s *ControlPlaneScope) reconcileOutboundTrafficProtection(ctx context.Context, c *kubernetesservice.Cluster, flow Outcome) {
	if flow.Kind == OutcomeRateLimited || s.controlPlaneStep.outcome.Kind == OutcomeRateLimited || s.caStep.outcome.Kind == OutcomeRateLimited {
		return
	}
	s.outboundStep = s.outboundTrafficProtection(ctx, c)
}

// outboundTrafficProtection decides the step, writes the decision and sends the request when it says so.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is this reconcile's GetCluster answer.
func (s *ControlPlaneScope) outboundTrafficProtection(ctx context.Context, c *kubernetesservice.Cluster) outboundStep {
	cp := s.ControlPlane
	// The condition is the only record of IBM's answer to a request it did not accept; an accepted one has acceptedTime.
	answer := ""
	if current := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition); current != nil &&
		cp.Status.OutboundTrafficProtectionChange.AcceptedTime.IsZero() {
		answer = current.Reason
	}
	in := OutboundTrafficProtectionInput{
		Desired: cp.Spec.OutboundTrafficProtection,
		Cluster: c,
		Change:  cp.Status.OutboundTrafficProtectionChange,
		Refused: answer == controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason ||
			answer == controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason,
		Busy:                   answer == controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason,
		VersionUpdateRequested: cp.Status.VersionUpdateRequest.LastRequestTime.Time,
		CARotationRequested:    caStepInFlight(cp),
		Now:                    s.now().Time,
	}
	action := DecideOutboundTrafficProtection(in)
	if action.Send {
		return s.requestOutboundChange(ctx, in, action)
	}
	s.applyOutboundAction(action)
	return outboundStep{outcome: outboundOutcome(action), recheckAt: action.RecheckAt}
}

// caStepInFlight returns the reason of the control plane's CertificateAuthorityUpToDate condition when it says that a CA
// step CAPIBM asked IBM for is in flight (CreatingCertificateAuthority or RotatingCertificateAuthority, both False), ""
// otherwise (OutboundTrafficProtectionInput.CARotationRequested). The CA rotation step runs before the outbound traffic
// protection step in the same reconcile, so the condition already holds its decision and IBM's answer to a request it
// has just sent. cp is the control plane.
func caStepInFlight(cp *controlplanev1.IBMCloudManagedControlPlane) string {
	current := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
	if current == nil || current.Status != metav1.ConditionFalse {
		return ""
	}
	switch current.Reason {
	case controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason:
		return current.Reason
	default:
		return ""
	}
}

// applyOutboundAction writes a decision into status: the request record and, unless the decision keeps it, the
// condition. action is DecideOutboundTrafficProtection's answer.
func (s *ControlPlaneScope) applyOutboundAction(action OutboundTrafficProtectionAction) {
	s.ControlPlane.Status.OutboundTrafficProtectionChange = action.Change
	if !action.KeepCondition {
		conditions.Set(s.ControlPlane, action.Condition)
	}
}

// outboundOutcome returns the step's outcome for a decision that sends nothing: Done when nothing waits (rows 1 and 2),
// NotDone at the steady interval otherwise, whose RecheckAt brings the next look. action is the decision.
func outboundOutcome(action OutboundTrafficProtectionAction) Outcome {
	if action.KeepCondition || action.Condition.Status == metav1.ConditionFalse {
		return NotDone(IntervalSteadyState, action.Condition.Reason)
	}
	return Done()
}

// requestOutboundChange records the request, sends it and folds IBM's answer back. The record (and the Changing
// condition) is written to the API server first; when that write fails, nothing is sent and the record is taken back,
// so that the deferred patch does not record a request that was never sent.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the decision's inputs.
//   - action is the decision, with Send set.
func (s *ControlPlaneScope) requestOutboundChange(ctx context.Context, in OutboundTrafficProtectionInput, action OutboundTrafficProtectionAction) outboundStep {
	cp := s.ControlPlane
	previous := cp.Status.OutboundTrafficProtectionChange
	previousCondition := controlPlaneConditionCopy(cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
	s.applyOutboundAction(action)
	if err := s.persist(ctx); err != nil {
		cp.Status.OutboundTrafficProtectionChange = previous
		if previousCondition != nil {
			conditions.Set(cp, *previousCondition)
		} else {
			conditions.Delete(cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
		}
		return outboundStep{outcome: Transient(fmt.Errorf("recording the outbound traffic protection change of IBM cluster %s "+
			"before the request: %w", in.Cluster.ID, err))}
	}
	clients, err := s.ibm(ctx)
	if err != nil {
		// The clients of this reconcile exist already (GetCluster used them); this keeps the step safe on its own. The
		// recorded request was not sent; its backoff holds the next one, which follows at the next poll.
		return outboundStep{outcome: Transient(err), recheckAt: action.RecheckAt}
	}
	err = clients.kubernetes.SetOutboundTrafficProtection(ctx, in.Cluster.ID, s.InfraCluster.Spec.ResourceGroup.ID,
		outboundWireValue(action.Change.Value))
	return s.afterOutboundRequest(ctx, clients, in, action, err)
}

// afterOutboundRequest folds IBM's answer to a request into status and returns the step's outcome:
//
//   - accepted (2xx): acceptedTime is recorded and a Normal event names the change; the decision, taken again with the
//     answer, gives the Changing condition and the next poll;
//   - 401 (or the IAM token service refused the credentials) and 403: PermissionDenied, with the identity and what to
//     fix; a 401 also rebuilds the identity's authenticator; asked again after OutboundTrafficProtectionRefusalHold;
//   - 429: a lost answer, decided again (Changing), and IBM's Retry-After as the outcome;
//   - 5xx, no answer, or an answer CAPIBM cannot read: a lost answer, decided again (Changing);
//   - a busy answer (ClassOperationInProgress: any 409; ClassCARotationInProgress: E27fd; ClassControlPlaneNotDeployed:
//     Ef9cc): IBM took nothing; WaitingForCluster with IBM's status and code, no event, and the request is asked again
//     after OutboundTrafficProtectionLostAnswerBackoff, as after a lost answer;
//   - any other answer (an HTTP 4xx, or CAPIBM's own refusal to send): ChangeRefused with IBM's status and code, and a
//     Warning event with IBM's description; asked again after OutboundTrafficProtectionRefusalHold.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - clients are this reconcile's IBM clients.
//   - in are the decision's inputs.
//   - action is the decision that sent the request.
//   - err is SetOutboundTrafficProtection's answer.
func (s *ControlPlaneScope) afterOutboundRequest(ctx context.Context, clients *controlPlaneClients, in OutboundTrafficProtectionInput,
	action OutboundTrafficProtectionAction, err error) outboundStep {
	cp := s.ControlPlane
	change := action.Change
	label := fmt.Sprintf("IBM cluster %s", in.Cluster.ID)
	verbing := map[string]string{"enable": "enabling", "disable": "disabling"}[outboundVerb(change.Value)]
	callAction := fmt.Sprintf("%s outbound traffic protection of %s", verbing, label)
	retryAt := change.LastRequestTime.Add(OutboundTrafficProtectionRefusalHold)
	decideAgain := func(answer controlplanev1.OutboundTrafficProtectionChange) OutboundTrafficProtectionAction {
		again := in
		again.Change = answer
		again.Refused = false
		decided := DecideOutboundTrafficProtection(again)
		s.applyOutboundAction(decided)
		return decided
	}
	refusal := func(reason, message string) outboundStep {
		cp.Status.OutboundTrafficProtectionChange = change
		conditions.Set(cp, outboundCondition(metav1.ConditionFalse, reason, message))
		return outboundStep{outcome: NotDone(IntervalSteadyState, reason), recheckAt: retryAt}
	}

	class := kubernetesservice.Classify(kubernetesservice.OpSetOutboundTrafficProtection, err)
	status := cpIBMStatus(err)
	switch {
	case err == nil:
		change.AcceptedTime = change.LastRequestTime
		s.params.Recorder.Eventf(cp, corev1.EventTypeNormal, EventReasonOutboundTrafficProtectionChanged,
			"IBM accepted CAPIBM's request to %s outbound traffic protection of %s (IBM reported %s; spec.outboundTrafficProtection "+
				"is %s)", outboundVerb(change.Value), label, in.Cluster.OutboundTrafficProtection, change.Value)
		decided := decideAgain(change)
		return outboundStep{outcome: outboundOutcome(decided), recheckAt: decided.RecheckAt}
	case class == kubernetesservice.ClassUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(clients.identity.Key)
		logIBMRefusal(ctx, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpSetOutboundTrafficProtection,
			action: callAction, err: err})
		return refusal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason,
			fmt.Sprintf("%s; CAPIBM rebuilds its authenticator and asks again at %s; check that the API key of %s is valid and not deleted",
				credentialsRejection(clients.identity.Description, callAction, err), bindingTime(retryAt), clients.identity.Description))
	case class == kubernetesservice.ClassPermissionDenied:
		logIBMRefusal(ctx, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpSetOutboundTrafficProtection,
			action: callAction, err: err})
		return refusal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason,
			fmt.Sprintf("%s; CAPIBM asks again at %s", cpPermissionDeniedMessage(clients.identity.Description, callAction, cpIBMStatus(err),
				cpIBMCode(err), s.InfraCluster.Spec.ResourceGroup.ID), bindingTime(retryAt)))
	case class == kubernetesservice.ClassRateLimited:
		decideAgain(change)
		return outboundStep{outcome: RateLimited(kubernetesservice.RateLimitBackoff(err))}
	case class == kubernetesservice.ClassOperationInProgress, class == kubernetesservice.ClassCARotationInProgress,
		class == kubernetesservice.ClassControlPlaneNotDeployed:
		// Before the 4xx row: IBM took nothing because the cluster is busy, which is no refusal of the change.
		busyUntil := change.LastRequestTime.Add(OutboundTrafficProtectionLostAnswerBackoff(change.Attempts))
		ctrl.LoggerFrom(ctx).Info("IBM answered CAPIBM's outbound traffic protection request as busy; CAPIBM asks again later",
			"ibmCluster", in.Cluster.ID, "retryAt", bindingTime(busyUntil), "error", err.Error())
		cp.Status.OutboundTrafficProtectionChange = change
		reason := controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason
		conditions.Set(cp, outboundCondition(metav1.ConditionFalse, reason, outboundBusyMessage(label, change.Value, class, err, busyUntil)))
		return outboundStep{outcome: NotDone(IntervalSteadyState, reason), recheckAt: busyUntil}
	case errors.Is(err, kubernetesservice.ErrInvalidRequest),
		status >= http.StatusBadRequest && status < http.StatusInternalServerError:
		logIBMRefusal(ctx, &controlPlaneCallError{identity: clients.identity, op: kubernetesservice.OpSetOutboundTrafficProtection,
			action: callAction, err: err})
		s.outboundRefusedEvent(label, change.Value, err)
		return refusal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason,
			outboundRefusedMessage(label, change.Value, err, retryAt))
	default:
		ctrl.LoggerFrom(ctx).Info("The answer to CAPIBM's outbound traffic protection request was lost; CAPIBM reads the cluster "+
			"before it asks again", "ibmCluster", in.Cluster.ID, "error", err.Error())
		decided := decideAgain(change)
		return outboundStep{outcome: outboundOutcome(decided), recheckAt: decided.RecheckAt}
	}
}

// outboundBusyMessage is the WaitingForCluster message of a request IBM answered as busy: IBM's status and code and
// what they mean, never IBM's description, so that a repeated busy answer writes nothing new.
//
// Parameters:
//   - label names the IBM cluster.
//   - value is the protection asked for.
//   - class is the busy class of IBM's answer.
//   - err is SetOutboundTrafficProtection's answer.
//   - retryAt is when CAPIBM asks again.
func outboundBusyMessage(label string, value controlplanev1.OutboundTrafficProtectionPolicy, class kubernetesservice.ErrorClass,
	err error, retryAt time.Time) string {
	return fmt.Sprintf("IBM Cloud answered CAPIBM's request to %s outbound traffic protection of %s with HTTP %d%s: %s, so IBM "+
		"took nothing; CAPIBM asks again at %s, once IBM reports the cluster ready for the change", outboundVerb(value), label,
		cpIBMStatus(err), cpIBMCode(err), busyAnswerMeaning(class), bindingTime(retryAt))
}

// busyAnswerMeaning says what one of IBM's busy answers means, for the messages of the day-2 requests that IBM answers
// as busy (the outbound traffic protection change and the CA requests): ClassCARotationInProgress (E27fd),
// ClassControlPlaneNotDeployed (Ef9cc), and any other class, which callers pass only for ClassOperationInProgress (a
// 409).
// class is the busy class of IBM's answer.
func busyAnswerMeaning(class kubernetesservice.ErrorClass) string {
	switch class {
	case kubernetesservice.ClassCARotationInProgress:
		return "a step of a CA rotation of the cluster is in progress"
	case kubernetesservice.ClassControlPlaneNotDeployed:
		return "the control plane is not in the deployed state, for example while IBM refreshes it"
	default:
		return "another operation on the cluster is in progress"
	}
}

// EventReasonOutboundTrafficProtectionChanged is the Normal event of an outbound traffic protection change IBM accepted.
const EventReasonOutboundTrafficProtectionChanged = "OutboundTrafficProtectionChanged"

// EventReasonOutboundTrafficProtectionChangeRefused is the Warning event of an outbound traffic protection change IBM
// refused. It carries IBM's code and description, which never go into status.
const EventReasonOutboundTrafficProtectionChangeRefused = "OutboundTrafficProtectionChangeRefused"

// outboundRefusedMessage is the ChangeRefused message: IBM's status and code (or CAPIBM's own refusal), never IBM's
// description or incident, so that a repeated refusal writes nothing new.
//
// Parameters:
//   - label names the IBM cluster.
//   - value is the protection asked for.
//   - err is SetOutboundTrafficProtection's answer.
//   - retryAt is when CAPIBM asks again.
func outboundRefusedMessage(label string, value controlplanev1.OutboundTrafficProtectionPolicy, err error, retryAt time.Time) string {
	if errors.Is(err, kubernetesservice.ErrInvalidRequest) {
		return fmt.Sprintf("CAPIBM did not send the request to %s outbound traffic protection of %s: %v", outboundVerb(value), label, err)
	}
	return fmt.Sprintf("IBM Cloud refused to %s outbound traffic protection of %s with HTTP %d%s; the %s event has IBM's "+
		"description; CAPIBM asks again at %s", outboundVerb(value), label, cpIBMStatus(err), cpIBMCode(err),
		EventReasonOutboundTrafficProtectionChangeRefused, bindingTime(retryAt))
}

// outboundRefusedEvent records IBM's refusal of a change in a Warning event with IBM's code and description. A refusal
// CAPIBM made itself records nothing: the condition carries its text. Refused changes are held for
// OutboundTrafficProtectionRefusalHold, so the event repeats at most about once an hour.
//
// Parameters:
//   - label names the IBM cluster.
//   - value is the protection asked for.
//   - err is SetOutboundTrafficProtection's answer.
func (s *ControlPlaneScope) outboundRefusedEvent(label string, value controlplanev1.OutboundTrafficProtectionPolicy, err error) {
	var apiErr *kubernetesservice.APIError
	if !errors.As(err, &apiErr) {
		return
	}
	description := apiErr.Description
	if description == "" {
		description = "IBM sent no description"
	}
	s.params.Recorder.Eventf(s.ControlPlane, corev1.EventTypeWarning, EventReasonOutboundTrafficProtectionChangeRefused,
		"IBM Cloud refused to %s outbound traffic protection of %s with HTTP %d%s: %s", outboundVerb(value), label,
		apiErr.StatusCode, cpIBMCode(err), description)
}
