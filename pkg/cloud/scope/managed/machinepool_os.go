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
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/cluster-api/util/conditions"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file changes the operating system of an IBMCloudManagedMachinePool's IBM pool. IBM keeps the operating system
// as a property of the pool that it gives the pool's new and replaced workers; a running worker keeps its own until it
// is replaced with update=true (IBM's documented procedure: set the pool's operating system, then replace every
// worker). So a change of spec.operatingSystem is two steps: here, CAPIBM sends setWorkerPoolOperatingSystem once and
// waits until IBM's pool listing shows the new value; then the worker rollout (machinepool_rollout.go) finds the
// workers that run another operating system than the pool's and whose Node joined before IBM's pool showed it
// (WorkerUpdateOperatingSystemChanged, PlanOperatingSystemRollout). Under the Automatic policy they are due, and
// CAPIBM replaces them, drained, as spec.rollout.strategy says (machinepool_surge.go, or in place through
// DecideDisruptionStep). Under Manual CAPIBM replaces none on its
// own (Manual stays manual): the change sets the pool's operating system, the pool reports the workers
// (WorkersUpToDate OperatingSystemUpdateAvailable), and the owner's spec.rollout.after replaces them the same way. A
// worker IBM created since that still runs another operating system stops the replacements for the operating system.
// An omitted spec.operatingSystem means no opinion: CAPIBM sends nothing and replaces no worker for its operating
// system, so a later change of IBM's default, or a change made outside CAPIBM, replaces no worker.
// DecideOperatingSystemUpdate is the pure decision; the scope method only gathers its inputs, makes the one IBM call
// it allows and reports the result.

const (
	// EventOperatingSystemChangeRequested is the Normal event emitted when IBM accepted a change of a pool's operating
	// system.
	EventOperatingSystemChangeRequested = "OperatingSystemChangeRequested"

	// EventOperatingSystemChangeRefused is the Warning event emitted when IBM refused a change of a pool's operating
	// system (HTTP 400 or 403); it carries IBM's explanation, as the WorkerPoolReady message does.
	EventOperatingSystemChangeRefused = "OperatingSystemChangeRefused"

	// maxIBMExplanationLength bounds IBM's explanation in a condition message, so that an unexpectedly long answer
	// cannot bloat status.
	maxIBMExplanationLength = 400
)

// OperatingSystemUpdateStep is what DecideOperatingSystemUpdate tells the pool to do about its operating system.
type OperatingSystemUpdateStep string

const (
	// OperatingSystemUpdateNone needs nothing: spec.operatingSystem is omitted (no opinion), IBM's pool already has it, or
	// IBM reports no operating system for the pool, which CAPIBM cannot compare and so never changes.
	OperatingSystemUpdateNone OperatingSystemUpdateStep = "None"

	// OperatingSystemUpdatePending waits: CAPIBM requested the change less than OperatingSystemUpdatePendingGrace ago and
	// IBM's pool listing does not show it yet. The pool's other work goes on.
	OperatingSystemUpdatePending OperatingSystemUpdateStep = "Pending"

	// OperatingSystemUpdateHold keeps IBM's refusal of the requested change (WorkerPoolReady InvalidConfiguration or
	// OperatingSystemChangeRefused) until OperatingSystemUpdateResendAfter after the refused request: no request, and no
	// other new mutation of the pool.
	OperatingSystemUpdateHold OperatingSystemUpdateStep = "Hold"

	// OperatingSystemUpdateSend sends setWorkerPoolOperatingSystem.
	OperatingSystemUpdateSend OperatingSystemUpdateStep = "Send"
)

// OperatingSystemUpdateInput is what DecideOperatingSystemUpdate reads.
type OperatingSystemUpdateInput struct {
	// Desired is spec.operatingSystem; "" means no opinion.
	Desired string

	// PoolOperatingSystem is the operating system IBM records for the pool (ListWorkerPools); "" when IBM reports none.
	PoolOperatingSystem string

	// Request is status.operatingSystemUpdate: the latest change CAPIBM requested.
	Request infrav1.OperatingSystemUpdateRequest

	// WorkerPoolReady is the pool's WorkerPoolReady condition as the previous reconcile left it, the record of IBM's
	// refusal of the request (status has no field for IBM's answer, as with the control plane's refusals); nil when
	// unset. A refusal belongs to the request Request records, whatever the condition's observedGeneration: CAPIBM
	// bumps the generation itself whenever it rewrites spec.providerIDList, so the generation says nothing about the
	// request.
	WorkerPoolReady *metav1.Condition

	// Now is the controller's clock reading. Required.
	Now time.Time
}

// OperatingSystemUpdateDecision is DecideOperatingSystemUpdate's answer.
type OperatingSystemUpdateDecision struct {
	// Step is what to do.
	Step OperatingSystemUpdateStep

	// Attempts is the attempts count to record with a Send: one more than the recorded request's for the same operating
	// system, else 1.
	Attempts int32

	// Refusal is the kept WorkerPoolReady condition of a Hold.
	Refusal metav1.Condition

	// Until is when the decision changes without a watched change: the end of the grace of a Pending request, and the
	// resend time of a Hold; zero otherwise.
	Until time.Time
}

// DecideOperatingSystemUpdate decides what the pool does about spec.operatingSystem. It is pure; the rows apply in
// order:
//
//  1. spec.operatingSystem omitted: None. No opinion; CAPIBM never changes an existing pool's operating system for it.
//  2. IBM reports no operating system for the pool: None. CAPIBM cannot tell whether a change is needed, and a request
//     sent blindly could not be confirmed.
//  3. IBM's pool has it (letter case aside): None. The change is done, or was never needed.
//  4. The recorded request is for this operating system and WorkerPoolReady records IBM's refusal of it, a 400
//     (InvalidConfiguration) or a 403 (OperatingSystemChangeRefused): Hold until OperatingSystemUpdateResendAfter after
//     the request, then Send. The refusal is the request's, so it holds whatever else of the spec changed, and a new
//     spec.operatingSystem is no longer this request (row 6). A 400 is sent again too, because IBM answers 400 for more
//     than a value it does not offer; a pool must never stay frozen for good on an answer CAPIBM cannot tell apart.
//  5. The recorded request is for this operating system and less than OperatingSystemUpdatePendingGrace old: Pending.
//  6. Otherwise Send: a new operating system (Attempts 1), or the same one again after its grace or resend time.
//
// Parameters:
//   - in: the spec, IBM's pool, the record and the clock; see OperatingSystemUpdateInput.
//
// It returns an error when in.Now is not set.
func DecideOperatingSystemUpdate(in OperatingSystemUpdateInput) (OperatingSystemUpdateDecision, error) {
	if in.Now.IsZero() {
		return OperatingSystemUpdateDecision{}, errors.New("the operating system decision needs the controller clock's " +
			"current time; OperatingSystemUpdateInput.Now is not set")
	}
	if in.Desired == "" || in.PoolOperatingSystem == "" || strings.EqualFold(in.Desired, in.PoolOperatingSystem) {
		return OperatingSystemUpdateDecision{Step: OperatingSystemUpdateNone}, nil
	}
	request := in.Request
	if !strings.EqualFold(request.OperatingSystem, in.Desired) || request.LastRequestTime.IsZero() {
		return OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: 1}, nil
	}
	sent := request.LastRequestTime.Time
	next := OperatingSystemUpdateDecision{Step: OperatingSystemUpdateSend, Attempts: request.Attempts + 1}
	if refusal, refused := operatingSystemRefusal(in.WorkerPoolReady); refused {
		if resendAt := sent.Add(OperatingSystemUpdateResendAfter); in.Now.Before(resendAt) {
			return OperatingSystemUpdateDecision{Step: OperatingSystemUpdateHold, Refusal: refusal, Until: resendAt}, nil
		}
		return next, nil
	}
	if graceEnds := sent.Add(OperatingSystemUpdatePendingGrace); in.Now.Before(graceEnds) {
		return OperatingSystemUpdateDecision{Step: OperatingSystemUpdatePending, Until: graceEnds}, nil
	}
	return next, nil
}

// operatingSystemRefusal returns WorkerPoolReady and true when it records IBM's refusal of a change of the pool's
// operating system (False, reason InvalidConfiguration or OperatingSystemChangeRefused). No other step of the pool
// writes those reasons.
//
// Parameters:
//   - workerPoolReady is the condition; nil when unset.
func operatingSystemRefusal(workerPoolReady *metav1.Condition) (metav1.Condition, bool) {
	if workerPoolReady == nil || workerPoolReady.Status != metav1.ConditionFalse {
		return metav1.Condition{}, false
	}
	switch workerPoolReady.Reason {
	case infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason,
		infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason:
		return *workerPoolReady, true
	}
	return metav1.Condition{}, false
}

// reconcileOperatingSystem runs the operating system step of the pool once, while no worker removal of the pool is in
// flight (reconcileSize): it sends setWorkerPoolOperatingSystem when DecideOperatingSystemUpdate says so, keeps IBM's
// refusal, or tells the worker rollout that a change is pending. It returns the outcome and true when the step ends the
// reconcile: after the request (the reconcile's one IBM mutation) and while a refusal holds (no other new mutation of
// the pool, as for a failing guard; WorkerPoolReady carries the refusal). Otherwise the pool's other work goes on in the
// same reconcile. In a cluster state that allows no worker operation (PoolMutationAllowed) nothing is sent and the pool
// goes on, whose other steps meet the same gate.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the observations of reconcileSize (newScaleDownInput).
//   - rollout is this reconcile's worker rollout, which reports WorkersUpToDate.
func (s *MachinePoolScope) reconcileOperatingSystem(ctx context.Context, in scaleDownInput, rollout *workerRollout) (Outcome, bool) {
	pool, desired := in.pool, s.Pool.Spec.OperatingSystem
	decision, err := DecideOperatingSystemUpdate(OperatingSystemUpdateInput{
		Desired:             desired,
		PoolOperatingSystem: pool.OperatingSystem,
		Request:             s.Pool.Status.OperatingSystemUpdate,
		WorkerPoolReady:     conditions.Get(s.Pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition),
		Now:                 s.params.Clock.Now(),
	})
	if err != nil {
		return Transient(err), true
	}
	switch decision.Step {
	case OperatingSystemUpdatePending:
		requested := s.Pool.Status.OperatingSystemUpdate.LastRequestTime.Time
		rollout.operatingSystemPending = fmt.Sprintf("CAPIBM asked IBM at %s to change the operating system of pool %s "+
			"from %s to %s; IBM's pool does not show it yet (CAPIBM asks again at %s if it still does not then), and %s "+
			"once it does", rfc3339(requested), pool.Name, pool.OperatingSystem, desired, rfc3339(decision.Until),
			operatingSystemReplacements(s.Pool.Spec.WorkerUpdates.Policy))
		s.recheckAt(decision.Until)
		return Outcome{}, false
	case OperatingSystemUpdateHold:
		if err := s.releaseIdleToken(ctx, in.workload, in.marked); err != nil {
			return Transient(err), true
		}
		refusal := decision.Refusal
		// Set again as it was written: the same values keep its lastTransitionTime, and status does not churn.
		conditions.Set(s.Pool, metav1.Condition{Type: refusal.Type, Status: refusal.Status, Reason: refusal.Reason,
			Message: refusal.Message})
		rollout.reportHeldByOperatingSystemRefusal()
		s.recheckAt(decision.Until)
		return Terminal(refusal.Reason, refusal.Message), true
	case OperatingSystemUpdateSend:
		if state := s.ControlPlane.Status.State; !PoolMutationAllowed(state, PoolOperationSetOperatingSystem) {
			rollout.operatingSystemPending = fmt.Sprintf("%s; the operating system of pool %s changes from %s to %s once "+
				"the cluster state allows it", clusterStateMessage(s.ControlPlane.Status.ClusterID, state), pool.Name,
				pool.OperatingSystem, desired)
			return Outcome{}, false
		}
		return s.setPoolOperatingSystem(ctx, in, rollout, decision.Attempts), true
	default:
		return Outcome{}, false
	}
}

// setPoolOperatingSystem records the request in status.operatingSystemUpdate and persists it, then sends
// setWorkerPoolOperatingSystem, so that a restart or a lost answer never sends it again within
// OperatingSystemUpdatePendingGrace. IBM's answer is reported:
//   - accepted: WorkersUpToDate RollingOut (the replacements follow once IBM's pool shows the new operating system),
//     WorkerPoolReady from the pool's readiness;
//   - a busy control plane (Ef9cc, the control plane is not deployed; E27fd, a CA rotation is in progress): no refusal,
//     since IBM said nothing about the request; WorkersUpToDate RollingOut names IBM's answer and when CAPIBM asks
//     again (the grace), WorkerPoolReady the pool's readiness, and the pool's other work goes on meanwhile;
//   - a 400 as WorkerPoolReady InvalidConfiguration and a 403 as OperatingSystemChangeRefused, both with IBM's
//     explanation and a Warning event, kept for OperatingSystemUpdateResendAfter (DecideOperatingSystemUpdate row 4);
//   - any other failure through the pool's common error handling (ibmProblem). A refusal of an earlier request that
//     ibmProblem leaves on WorkerPoolReady (a 5xx, a timeout or a 429 report nothing) is replaced by the pool's
//     readiness: IBM did not refuse this request, so it waits out its grace like a request whose answer was lost,
//     instead of holding the pool for another OperatingSystemUpdateResendAfter on a refusal IBM never repeated.
//
// Parameters:
//   - ctx is the reconcile context.
//   - in are the observations of reconcileSize.
//   - rollout is this reconcile's worker rollout.
//   - attempts is DecideOperatingSystemUpdate's attempts count for the record.
func (s *MachinePoolScope) setPoolOperatingSystem(ctx context.Context, in scaleDownInput, rollout *workerRollout, attempts int32) Outcome {
	pool, desired, clusterID := in.pool, s.Pool.Spec.OperatingSystem, s.ControlPlane.Status.ClusterID
	if err := s.releaseIdleToken(ctx, in.workload, in.marked); err != nil {
		return Transient(err)
	}
	now := s.params.Clock.Now()
	s.Pool.Status.OperatingSystemUpdate = infrav1.OperatingSystemUpdateRequest{
		OperatingSystem: desired, LastRequestTime: metav1.NewTime(now), Attempts: attempts}
	if err := s.persist(ctx); err != nil {
		return Transient(fmt.Errorf("recording the operating system change of pool %s before the IBM call: %w", pool.Name, err))
	}
	// The cluster's resource group goes out as X-Auth-Resource-Group, which kubernetesservice requires for this call (IBM
	// answers createCA without it with 404 A0006 for a cluster outside the account's default resource group). s.ibm,
	// which built in.clients, has checked that the InfraCluster is loaded.
	err := in.clients.kubernetes.SetWorkerPoolOperatingSystem(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID, pool.ID, desired)
	rollingOut := infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason
	switch kubernetesservice.Classify(kubernetesservice.OpSetWorkerPoolOperatingSystem, err) {
	case kubernetesservice.ClassNone:
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventOperatingSystemChangeRequested,
			"asked IBM to change the operating system of pool %s from %s to %s", pool.Name, pool.OperatingSystem, desired)
		rollout.setUpToDate(metav1.ConditionFalse, rollingOut, fmt.Sprintf("asked IBM to change the operating system of pool %s "+
			"from %s to %s; %s once IBM's pool shows it", pool.Name, pool.OperatingSystem, desired,
			operatingSystemReplacements(s.Pool.Spec.WorkerUpdates.Policy)))
		s.reportPoolReadiness(in)
		return NotDone(IntervalPoolTransition, rollingOut)
	case kubernetesservice.ClassControlPlaneNotDeployed, kubernetesservice.ClassCARotationInProgress:
		resendAt := now.Add(OperatingSystemUpdatePendingGrace)
		rollout.setUpToDate(metav1.ConditionFalse, rollingOut, fmt.Sprintf("IBM did not take the change of the operating "+
			"system of pool %s from %s to %s (%s): %s; IBM takes no change of a pool while the control plane is not deployed (for "+
			"example while IBM updates it or rotates its CA), so CAPIBM asks again at %s", pool.Name, pool.OperatingSystem,
			desired, ibmAnswer(err), ibmExplanation(err), rfc3339(resendAt)))
		s.reportPoolReadiness(in)
		s.recheckAt(resendAt)
		return NotDone(IntervalPoolTransition, rollingOut)
	case kubernetesservice.ClassBadRequest:
		reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyInvalidConfigurationReason
		refuser := "IBM"
		if errors.Is(err, kubernetesservice.ErrInvalidRequest) {
			// Unreachable while the API's pattern equals kubernetesservice's check; said plainly should they ever differ.
			refuser = "CAPIBM"
		}
		return s.operatingSystemRefused(rollout, reason, fmt.Sprintf("%s refused operating system %s for pool %s (%s): %s; "+
			"CAPIBM makes no other change to the pool (no growth, scale-down or worker replacement) and asks IBM again at %s, "+
			"or at once when spec.operatingSystem changes: correct it, or remove it to keep the pool's operating system %s",
			refuser, desired, pool.Name, ibmAnswer(err), ibmExplanation(err), rfc3339(now.Add(OperatingSystemUpdateResendAfter)),
			pool.OperatingSystem))
	case kubernetesservice.ClassOperatingSystemChangeRefused:
		reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyOperatingSystemChangeRefusedReason
		return s.operatingSystemRefused(rollout, reason, fmt.Sprintf("IBM refused to change the operating system of pool %s "+
			"from %s to %s (%s): %s; IBM gives this answer for an operating system it does not change this way (on OpenShift, "+
			"IBM's way from RHEL to RHCOS is a new pool: add one with spec.operatingSystem %s and delete this one) and for a "+
			"missing Operator role on Kubernetes Service of %s; CAPIBM makes no other change to the pool and asks IBM again "+
			"at %s, or at once when spec.operatingSystem changes", pool.Name, pool.OperatingSystem, desired, ibmAnswer(err),
			ibmExplanation(err), desired, in.clients.identity.Description, rfc3339(now.Add(OperatingSystemUpdateResendAfter))))
	default:
		outcome := s.ibmProblem(in.clients, kubernetesservice.OpSetWorkerPoolOperatingSystem,
			fmt.Sprintf("changing the operating system of worker pool %s of IBM cluster %s to %s", pool.Name, clusterID, desired), err)
		if _, refused := operatingSystemRefusal(conditions.Get(s.Pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)); refused {
			s.reportPoolReadiness(in)
		}
		return outcome
	}
}

// reportPoolReadiness sets WorkerPoolReady from the pool's readiness as reconcileSize reports it, for a reconcile that
// the operating system step ends: ExternallyAutoscaled for a pool IBM's autoscaler owns, else reportReadiness.
//
// Parameters:
//   - in are the observations of reconcileSize.
func (s *MachinePoolScope) reportPoolReadiness(in scaleDownInput) {
	if in.pool.AutoscaleEnabled {
		// As reconcileSize reports it: IBM's autoscaler owns the size, so the MachinePool's size is no measure.
		s.setWorkerPoolReady(metav1.ConditionTrue, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyExternallyAutoscaledReason,
			fmt.Sprintf("IBM's cluster autoscaler owns the size of pool %s; CAPIBM does not apply MachinePool %s spec.replicas",
				in.pool.Name, s.MachinePool.Name))
		return
	}
	s.reportReadiness(in.pool, in.workers, in.desired)
}

// operatingSystemRefused reports IBM's refusal of a change of the pool's operating system on WorkerPoolReady, which
// keeps it as the refusal's record (DecideOperatingSystemUpdate row 4), emits it as a Warning event and reports the
// rollout as held. It returns the Terminal outcome of the refusal.
//
// Parameters:
//   - rollout is this reconcile's worker rollout.
//   - reason is InvalidConfiguration (400) or OperatingSystemChangeRefused (403).
//   - message is the refusal with IBM's explanation and the fix.
func (s *MachinePoolScope) operatingSystemRefused(rollout *workerRollout, reason, message string) Outcome {
	s.report(reason, message)
	s.params.Recorder.Event(s.Pool, corev1.EventTypeWarning, EventOperatingSystemChangeRefused, message)
	rollout.reportHeldByOperatingSystemRefusal()
	return Terminal(reason, message)
}

// recheckAt records on the scope a time at which the pool's decision changes without a watched change, keeping the
// earlier of it and the time recorded already (RolloutRecheckAt): the controller requeues no later than that.
//
// Parameters:
//   - at is the time; zero is ignored.
func (s *MachinePoolScope) recheckAt(at time.Time) {
	if !at.IsZero() && (s.rolloutRecheckAt.IsZero() || at.Before(s.rolloutRecheckAt)) {
		s.rolloutRecheckAt = at
	}
}

// ibmAnswer names IBM's answer in a message: "HTTP 400, code E1234", or only the status when IBM sent no code. The
// incident ID is left out: it changes with every answer, and the message is a condition's. An error without IBM's
// answer is a request kubernetesservice refused to send (the only such error the callers pass).
//
// Parameters:
//   - err is the call's error.
func ibmAnswer(err error) string {
	var apiErr *kubernetesservice.APIError
	if !errors.As(err, &apiErr) {
		return "not sent: CAPIBM's own check refused it"
	}
	if apiErr.Code == "" {
		return fmt.Sprintf("HTTP %d", apiErr.StatusCode)
	}
	return fmt.Sprintf("HTTP %d, code %s", apiErr.StatusCode, apiErr.Code)
}

// ibmExplanation returns IBM's description of a refusal for a condition message: its white space folded and at most
// maxIBMExplanationLength characters long; for a request this package refused to send, its own explanation. IBM's
// description of a refusal is the same for the same request, so the message does not churn.
//
// Parameters:
//   - err is the call's error.
func ibmExplanation(err error) string {
	explanation := err.Error()
	var apiErr *kubernetesservice.APIError
	if errors.As(err, &apiErr) {
		explanation = apiErr.Description
	}
	explanation = strings.Join(strings.Fields(explanation), " ")
	if explanation == "" {
		return "IBM gave no explanation"
	}
	if utf8.RuneCountInString(explanation) > maxIBMExplanationLength {
		explanation = string([]rune(explanation)[:maxIBMExplanationLength]) + "..."
	}
	return explanation
}

// operatingSystemReplacements says, in the messages of a change of the pool's operating system, what happens to the
// workers that run another one once IBM's pool shows it: under the Automatic policy CAPIBM replaces them; under Manual
// (also when the policy is omitted) it replaces none on its own, and the owner's spec.rollout.after does (Manual stays
// manual, WorkerUpdateOperatingSystemChanged).
//
// Parameters:
//   - policy is the pool's spec.workerUpdates.policy.
func operatingSystemReplacements(policy infrav1.WorkerUpdatePolicy) string {
	if policy == infrav1.WorkerUpdatePolicyAutomatic {
		return "every worker that runs another operating system is replaced, drained, as spec.rollout.strategy says,"
	}
	return "under the Manual policy CAPIBM replaces no worker for it on its own: spec.rollout.after replaces the workers " +
		"that run another operating system, drained, as spec.rollout.strategy says,"
}
