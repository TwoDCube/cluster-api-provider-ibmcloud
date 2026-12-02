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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cluster-api/util/conditions"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the surge path of a pool's rolling update (spec.rollout.strategy with maxSurge above 0): one surge cycle
// at a time per pool, recorded in status.disruption (operation Surge) and, for clusterctl move, in the surge-cycle
// annotation (infrav1.SurgeCycleAnnotation). A cycle
//
//  1. passes its gates (the cluster state allows a growth and a shrink, no control plane update holds the workers, no
//     surge hold, PlanSurgeCycle, CheckDisruption, every worker that is not due is available, the workload cluster is
//     connected, no other pool drains), takes the Cluster's disruption token, records itself (phase Surging, the base,
//     the surge per zone, the newest worker ID and the request time) and only then asks IBM to grow the pool to an
//     absolute size;
//  2. follows the growth (FollowSurgeCycle): a resize IBM's pool does not show DisruptionSettleDelay after it was sent is
//     sent again with the same size, so a pool never grows twice; a failed, stuck or wrong-version surge worker, a zone
//     still without its new worker SurgeReadyDeadline after the resize, or a trigger that went away, gives the cycle's
//     own workers back, but only once IBM lists the new workers of every zone or the deadline passed; a growth of the
//     MachinePool is folded in;
//  3. once its new workers are available, chooses its victims (SelectSurgeVictims: per zone the excess over the base,
//     due workers first, then its own new workers; up to maxUnavailable more due workers; one availability bound) and
//     removes them by name through the removal state machine (DecideDisruptionStep with operation Surge, the shared
//     removal runner): drain, volume detach, pre-call gate, removeWorker, wait for IBM;
//  4. once IBM lists every worker it removes deleted, resizes the pool back to its base, which removes no worker and turns
//     IBM's auto-rebalance back on (a zone that holds more than the base then gets one more removal round of the cycle's
//     own workers, never a resize above the base), waits for the workers maxUnavailable let it remove to be re-created
//     and for its own workers to be available (never for a worker it did not create), at most SurgeReadyDeadline, and
//     ends.
//
// The availability bound holds for every removal of the cycle once a worker the pool had before the cycle is gone
// (poolWorkerGone): a victim IBM did not take is left out, its Node uncordoned, rather than sent again while the bound
// fails (narrowAfterCall), also when it is one of the cycle's own new workers, and a removal of the cycle's own workers
// alone waits for it as well, with the Cluster's disruption token released (ownRemovalAllowed). Only a removal that
// gives back what the cycle added, while the pool still holds every worker it had, goes without it.
//
// Every IBM call is preceded by a persist of its intent (status and annotation): a restart resumes from IBM's state and
// never resizes twice or removes a worker it did not choose. IBM's refusal of a growth is reported with IBM's answer and
// retried with backoff (status.rollout.surgeHold); CAPIBM never falls back to the in-place path on its own.

const (
	// EventSurgeRequested is the Normal event emitted when IBM accepted the growth of a surge cycle, or when IBM's pool
	// shows a growth whose answer did not say whether IBM took it (status.disruption.surge.lastResizeError), so that every
	// growth IBM applied has one, with the cycle's number.
	EventSurgeRequested = "SurgeRequested"
	// EventSurgeRefused is the Warning event emitted when IBM refused the growth of a surge cycle; it carries IBM's code,
	// description and incident ID.
	EventSurgeRefused = "SurgeRefused"
	// EventWorkerRemoveRequested is the Normal event emitted for each worker a surge cycle asked IBM to remove by name.
	EventWorkerRemoveRequested = "WorkerRemoveRequested"
	// EventSurgeCompleted is the Normal event emitted when a surge cycle ended with the pool back at its base.
	EventSurgeCompleted = "SurgeCompleted"
	// EventSurgeRefillIncomplete is the Warning event emitted when a surge cycle ended SurgeReadyDeadline after its latest
	// change of IBM's pool with a zone IBM has not refilled to the base or a worker of the cycle not available; it names
	// them.
	EventSurgeRefillIncomplete = "SurgeRefillIncomplete"

	// maxRefusalText bounds IBM's text in a condition message: one line of at most this many characters.
	maxRefusalText = 256

	// maxResizeError bounds status.disruption.surge.lastResizeError (its MaxLength).
	maxResizeError = 512
)

// removeWorkerTakesFailedWorkers is RemoveWorkerTakesFailedWorkers as the surge flow reads it. It is a variable only so
// that the flow tests can run the fallback the constant documents (false: failed surge workers are left to a person, and
// the cycle holds with SurgeWorkerFailed until IBM lists them deleted); nothing else writes it.
var removeWorkerTakesFailedWorkers = RemoveWorkerTakesFailedWorkers

// surgeCycleRecord is the value of the surge-cycle annotation: the facts of a cycle IBM's state cannot give back.
// SizePerZoneBefore is a pointer so that an explicit 0 is told apart from a value written without it (a cycle recorded
// before the field existed), which is read with baseSizePerZone in its place (surgeCycle.sizeBefore).
type surgeCycleRecord struct {
	BaseSizePerZone    int32  `json:"baseSizePerZone"`
	SizePerZoneBefore  *int32 `json:"sizePerZoneBefore,omitempty"`
	SurgePerZone       int32  `json:"surgePerZone"`
	NewestWorkerBefore string `json:"newestWorkerBefore"`
	ResizeRequestTime  string `json:"resizeRequestTime,omitempty"`
}

// encodeSurgeAnnotation returns the annotation value of rec, or json.Marshal's error.
func encodeSurgeAnnotation(rec infrav1.SurgeCycleStatus) (string, error) {
	value := surgeCycleRecord{BaseSizePerZone: rec.BaseSizePerZone, SurgePerZone: rec.SurgePerZone,
		NewestWorkerBefore: rec.NewestWorkerBefore}
	if rec.SizePerZoneBefore != 0 {
		value.SizePerZoneBefore = ptr.To(rec.SizePerZoneBefore)
	}
	if !rec.ResizeRequestTime.IsZero() {
		value.ResizeRequestTime = rfc3339(rec.ResizeRequestTime.Time)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encoding annotation %s: %w", infrav1.SurgeCycleAnnotation, err)
	}
	return string(encoded), nil
}

// ParseSurgeAnnotation reads the surge-cycle annotation. A value without resizeRequestTime is read with now, the safe
// side: the cycle is then kept for one more DisruptionSettleDelay before it counts as over. A value without
// sizePerZoneBefore (written before the field existed) leaves it 0, and the cycle then reads baseSizePerZone in its
// place, the safe side as well: a growth of the MachinePool folded into the cycle then reads as a worker the pool lost,
// so every removal of the cycle keeps the availability bound. It is pure.
//
// Parameters:
//   - value: the annotation's value.
//   - now: the controller's clock reading.
//
// It returns an error naming what is wrong when the value does not parse, names a base or surge below 1 or no worker,
// or names a sizePerZoneBefore below 1 or above the base (a cycle only ever raises its base).
func ParseSurgeAnnotation(value string, now time.Time) (infrav1.SurgeCycleStatus, error) {
	var rec surgeCycleRecord
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&rec); err != nil {
		return infrav1.SurgeCycleStatus{}, fmt.Errorf("annotation %s does not parse: %w", infrav1.SurgeCycleAnnotation, err)
	}
	if rec.BaseSizePerZone < 1 || rec.SurgePerZone < 1 || rec.NewestWorkerBefore == "" {
		return infrav1.SurgeCycleStatus{}, fmt.Errorf("annotation %s names base %d, surge %d and worker %q; want a base and "+
			"a surge of at least 1 and a worker ID", infrav1.SurgeCycleAnnotation, rec.BaseSizePerZone, rec.SurgePerZone,
			rec.NewestWorkerBefore)
	}
	if before := rec.SizePerZoneBefore; before != nil && (*before < 1 || *before > rec.BaseSizePerZone) {
		return infrav1.SurgeCycleStatus{}, fmt.Errorf("annotation %s names sizePerZoneBefore %d with base %d; want a size "+
			"of at least 1 and at most the base", infrav1.SurgeCycleAnnotation, *before, rec.BaseSizePerZone)
	}
	out := infrav1.SurgeCycleStatus{BaseSizePerZone: rec.BaseSizePerZone, SizePerZoneBefore: ptr.Deref(rec.SizePerZoneBefore, 0),
		SurgePerZone: rec.SurgePerZone, NewestWorkerBefore: rec.NewestWorkerBefore}
	out.ResizeRequestTime.Time = now
	if rec.ResizeRequestTime != "" {
		sent, err := time.Parse(time.RFC3339, rec.ResizeRequestTime)
		if err != nil {
			return infrav1.SurgeCycleStatus{}, fmt.Errorf("annotation %s has resizeRequestTime %q: %w",
				infrav1.SurgeCycleAnnotation, rec.ResizeRequestTime, err)
		}
		out.ResizeRequestTime.Time = sent
	}
	return out, nil
}

// syncSurgeAnnotation writes the surge-cycle annotation from status.disruption.surge while a Surge is recorded, and
// removes it otherwise, so that every persist carries both halves of the cycle's intent. It returns the encoding's
// error, and then the caller sends no IBM call.
func (s *MachinePoolScope) syncSurgeAnnotation() error {
	disruption := s.Pool.Status.Disruption
	if disruption.Operation != infrav1.WorkerDisruptionOperationSurge || disruption.Surge.BaseSizePerZone == 0 {
		delete(s.Pool.Annotations, infrav1.SurgeCycleAnnotation)
		return nil
	}
	value, err := encodeSurgeAnnotation(disruption.Surge)
	if err != nil {
		return err
	}
	if s.Pool.Annotations == nil {
		s.Pool.Annotations = map[string]string{}
	}
	s.Pool.Annotations[infrav1.SurgeCycleAnnotation] = value
	return nil
}

// persistSurge writes the surge-cycle annotation from the record and persists the pool (status and annotation). Every
// IBM call of a cycle is sent only after it returned no error.
func (s *MachinePoolScope) persistSurge(ctx context.Context) error {
	if err := s.syncSurgeAnnotation(); err != nil {
		return err
	}
	if err := s.persist(ctx); err != nil {
		return fmt.Errorf("persisting the rolling update of pool %s before the IBM call: %w", s.Pool.Spec.PoolName, err)
	}
	return nil
}

// resumeSurgeFromAnnotation rebuilds a surge cycle whose status a clusterctl move (or a status write that never landed)
// lost, from the surge-cycle annotation, before reconcileSize routes the pool. It returns handled true with the outcome
// when the pool must wait: the annotation is invalid or IBM's pool contradicts it (InvalidConfiguration: a guess could
// remove a worker that is not due), or IBM's pool is still at the cycle's base within DisruptionSettleDelay of the
// resize the annotation names (IBM may still show it). Otherwise it either drops an annotation whose cycle is over (IBM's
// pool at the base after the delay) or records the cycle as Surging (IBM's pool above the base), and returns false.
//
// Parameters:
//   - pool is IBM's pool.
//   - workers are every worker of the cluster from this reconcile's listing.
func (s *MachinePoolScope) resumeSurgeFromAnnotation(pool *kubernetesservice.WorkerPool, workers []kubernetesservice.Worker) (Outcome, bool) {
	value, found := s.Pool.Annotations[infrav1.SurgeCycleAnnotation]
	if !found || s.Pool.Status.Disruption.Operation != "" {
		return Outcome{}, false
	}
	now := s.params.Clock.Now()
	invalid := func(problem string) (Outcome, bool) {
		reason := string(ReasonRolloutInvalidConfiguration)
		s.setUpToDate(metav1.ConditionFalse, reason, fmt.Sprintf("%s; CAPIBM neither resizes pool %s nor replaces its workers "+
			"until a person checks IBM's pool and removes the annotation", problem, pool.Name))
		return NotDone(IntervalGuarded, reason), true
	}
	rec, err := ParseSurgeAnnotation(value, now)
	if err != nil {
		return invalid(err.Error())
	}
	grown := int64(rec.BaseSizePerZone + rec.SurgePerZone)
	if pool.SizePerZone > grown {
		return invalid(fmt.Sprintf("IBM's pool %s asks for %d workers per zone, more than the %d of the rolling update cycle "+
			"annotation %s names", pool.Name, pool.SizePerZone, grown, infrav1.SurgeCycleAnnotation))
	}
	aboveBase := false
	for _, n := range poolLiveByZone(workers, pool.ID, scaleDownZones(pool, s.Pool)) {
		aboveBase = aboveBase || n > int64(rec.BaseSizePerZone)
	}
	if pool.SizePerZone <= int64(rec.BaseSizePerZone) && !aboveBase {
		if waitUntil := rec.ResizeRequestTime.Add(DisruptionSettleDelay); now.Before(waitUntil) {
			reason := string(ReasonWaitingForPoolSize)
			s.setUpToDate(metav1.ConditionFalse, reason, fmt.Sprintf("a rolling update cycle's resize of pool %s sent before "+
				"its status was lost may still show at IBM; CAPIBM looks again at %s", pool.Name, rfc3339(waitUntil)))
			s.rolloutRecheckAt = waitUntil
			return NotDone(IntervalPoolTransition, reason), true
		}
		delete(s.Pool.Annotations, infrav1.SurgeCycleAnnotation)
		return Outcome{}, false
	}
	s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
		Phase: infrav1.WorkerDisruptionPhaseSurging, Surge: rec}
	return Outcome{}, false
}

// setUpToDate sets WorkersUpToDate with the VersionIgnored note, as the rollout does.
func (s *MachinePoolScope) setUpToDate(status metav1.ConditionStatus, reason, message string) {
	if note := versionMessage(s.MachinePool); note != "" {
		message += "; " + note
	}
	conditions.Set(s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition,
		Status: status, Reason: reason, Message: message})
}

// surgeCycle is one reconcile of a surge cycle: what was observed, and the handles that carry out its step.
type surgeCycle struct {
	s  *MachinePoolScope
	ro *workerRollout
	// strategy is spec.rollout.strategy as it reads this reconcile, resolved against the cycle's base for a cycle in
	// flight (ResolveCycleStrategy), or against the MachinePool's desired workers per zone, which become the base, for
	// a new one.
	strategy ResolvedStrategy
	// desired is the MachinePool's desired workers per zone; guardBlocked is true while a pool guard fails, and then
	// desired is not valid.
	desired      int64
	guardBlocked bool
	// zones are the pool's zones (scaleDownZones).
	zones []string
	// readySince and minReady judge "available"; nodeCreated dates the Nodes (for SurgeWorkerNotApplied).
	readySince  map[string]time.Time
	nodeCreated map[string]time.Time
	minReady    int32
	// due are the pool's due workers in replacement order; triggerActive is true while one of them is not the cycle's own,
	// or while dueUnknown holds for a cycle in flight. dueUnknown is true while the workload cluster is not connected and
	// a due reason needs the Nodes' creation times (workerRollout.countsKnown false): due is then empty because nothing
	// can be dated, which says nothing about whether the workers are still due.
	due           []ReplacementPick
	triggerActive bool
	dueUnknown    bool
	// token is the Cluster's disruption token.
	token *DisruptionToken
	// now is this reconcile's clock reading.
	now time.Time
}

// reconcileSurge runs one step of the pool's surge path: a new cycle when nothing is in flight, or the cycle recorded in
// status.disruption. ctx is the reconcile context.
//
// Parameters:
//   - ctx is the reconcile context.
//   - ro is this reconcile's worker rollout (the due workers, the Nodes, the reports).
//   - strategy is spec.rollout.strategy resolved against the cycle's base for a cycle in flight (ResolveCycleStrategy),
//     or against desired for a new one.
//   - desired is the MachinePool's desired workers per zone (ignored while guardBlocked).
//   - guardBlocked is true while a pool guard fails: a cycle that IBM took completes at its recorded base, nothing new
//     starts.
func (s *MachinePoolScope) reconcileSurge(ctx context.Context, ro *workerRollout, strategy ResolvedStrategy, desired int64,
	guardBlocked bool) Outcome {
	c, err := s.newSurgeCycle(ro, strategy, desired, guardBlocked)
	if err != nil {
		return Transient(err)
	}
	disruption := s.Pool.Status.Disruption
	switch disruption.Phase {
	case "":
		return c.start(ctx)
	case infrav1.WorkerDisruptionPhaseSurging:
		return c.follow(ctx)
	case infrav1.WorkerDisruptionPhaseWaitingForReplacement:
		return c.waitForRefill(ctx)
	default:
		if len(disruption.WorkerIDs) == 0 {
			return c.resizeBack(ctx)
		}
		return c.remove(ctx)
	}
}

// newSurgeCycle gathers what a surge cycle reads besides IBM's listing: the Nodes' Ready and creation times, the due
// workers and the token.
//
// A cycle in flight whose due workers cannot be read (dueUnknown: the workload cluster is not connected and
// spec.rollout.after, a CA rotation's cutoff or the operating system rollout needs the Nodes' creation times) keeps its
// trigger: an empty due list then is no sign that the rollout is over, and taking it for one gave the growth back on a
// single reconcile with the workload cluster unreachable (a give-back that cannot be undone, since its victims are the
// cycle's own workers, which victimsStillWanted always accepts), so that the due workers were replaced only by the next
// cycle's growth. The cycle then waits in Surging: its new workers cannot be read available without their Nodes, and
// the removal of due workers makes no IBM call while the workload cluster is not connected (remove).
func (s *MachinePoolScope) newSurgeCycle(ro *workerRollout, strategy ResolvedStrategy, desired int64, guardBlocked bool) (*surgeCycle, error) {
	token, err := s.disruptionToken()
	if err != nil {
		return nil, err
	}
	c := &surgeCycle{s: s, ro: ro, strategy: strategy, desired: desired, guardBlocked: guardBlocked,
		zones: scaleDownZones(ro.pool, s.Pool), minReady: ptr.Deref(s.MachinePool.Spec.Template.Spec.MinReadySeconds, 0),
		due: ro.summary.DueWorkers, dueUnknown: !ro.countsKnown, token: token, now: s.params.Clock.Now(),
		readySince: map[string]time.Time{}, nodeCreated: map[string]time.Time{}}
	if ro.workload.client != nil {
		for id, node := range ro.listedPoolNodes() {
			c.nodeCreated[id] = node.CreationTimestamp.Time
			if since, ready := nodeReadySince(node); ready {
				c.readySince[id] = since
			}
		}
	}
	watermark := s.Pool.Status.Disruption.Surge.NewestWorkerBefore
	for _, pick := range c.due {
		if watermark == "" || !surgeWorkerOfCycle(pick.Worker.ID, watermark) {
			c.triggerActive = true
			break
		}
	}
	if s.Pool.Status.Disruption.Operation == infrav1.WorkerDisruptionOperationSurge {
		if c.dueUnknown {
			c.triggerActive = true
		}
		// A cycle rebuilt from the surge-cycle annotation (which does not carry its number) takes the number it would have
		// recorded with the counts it reads now, and keeps it from the next write on, so that the count its removal adds
		// (toResizeBack) does not renumber it.
		rec := &s.Pool.Status.Disruption.Surge
		rec.Cycle = SurgeCycleNumber(*rec, s.Pool.Status.Rollout.CompletedCycles)
	}
	return c, nil
}

// record is status.disruption.surge.
func (c *surgeCycle) record() *infrav1.SurgeCycleStatus {
	return &c.s.Pool.Status.Disruption.Surge
}

// dueWorkersText names the cycle's due workers for a message: their count, or, while the due list cannot be read
// (dueUnknown), that counting them needs the workload cluster, so that a message never says "0 due workers" of a
// rollout whose workers only cannot be dated.
func (c *surgeCycle) dueWorkersText() string {
	if c.dueUnknown {
		return "the due workers (counting them needs the workload cluster)"
	}
	return fmt.Sprintf("%d due workers", len(c.due))
}

// dueNames names the cycle's due workers for an event: their IDs (listWorkers), or "the due workers" while the due list
// cannot be read (dueUnknown: a request sent again while the workload cluster is not connected) or is empty, so that an
// event never ends its sentence with an empty list.
func (c *surgeCycle) dueNames() string {
	if c.dueUnknown || len(c.due) == 0 {
		return "the due workers"
	}
	return listWorkers(dueIDs(c.due))
}

// report sets WorkersUpToDate=False with the reason and the cycle's message, followed, while the cycle gives its new
// workers back because of a hold it recorded (giveBackHold), by the hold's cause in IBM's words: the removal's steps
// report their own reasons (DrainingNode and the like), and IBM's state and message of the failed or stuck worker would
// otherwise reach the condition only once the cycle has ended.
func (c *surgeCycle) report(reason DisruptionReason, message string) {
	if hold, held := c.giveBackHold(); held {
		message += "; the cycle gives its new workers back because " + giveBackBecause(hold)
	}
	c.s.setUpToDate(metav1.ConditionFalse, upToDateReason(surgeReason(reason)), fmt.Sprintf("rolling update of pool %s%s: %s",
		c.s.Pool.Spec.PoolName, c.progressText(), message))
}

// progressText is the part of a cycle's message between the pool and the colon that says where the rollout stands:
// for a cycle in flight its number and the replaced workers against the desired ones (", cycle 2 (replaced 3 of 6)":
// SurgeCycleNumber, SurgeCycleProgress), so that neither the surge workers IBM added nor a zone the resize back still
// refills reads as progress; otherwise, before a cycle starts or once it ended, the pool's own count (", replaced 3 of
// 6": RolloutSummary.Replaced), and, between two cycles of a rollout, the cycles so far and the next cycle's number
// (", replaced 2 of 6; 1 rolling update cycle so far; cycle 2 waits"), so that every wait before the next cycle (the
// settle delay, the token, a hold) keeps what the reconcile that ended the last cycle reported (reportAfterCycle). While
// the due workers cannot be counted (the workload cluster is not connected and a due reason needs the Nodes' creation
// times) it leaves out the replaced workers.
func (c *surgeCycle) progressText() string {
	disruption := c.s.Pool.Status.Disruption
	if disruption.Operation != infrav1.WorkerDisruptionOperationSurge || disruption.Surge.BaseSizePerZone < 1 {
		text := ""
		if !c.dueUnknown {
			text = fmt.Sprintf(", replaced %d of %d", c.ro.summary.Replaced(), c.ro.summary.Workers)
		}
		// status.rollout.completedCycles counts the cycles of this rollout: publishRollout restarted it when the rollout
		// began, before this reconcile's step.
		if completed := ptr.Deref(c.s.Pool.Status.Rollout.CompletedCycles, 0); completed > 0 {
			text += fmt.Sprintf("; %s so far; cycle %d waits", cyclesText(completed), completed+1)
		}
		return text
	}
	number := SurgeCycleNumber(disruption.Surge, c.s.Pool.Status.Rollout.CompletedCycles)
	if c.dueUnknown {
		return fmt.Sprintf(", cycle %d", number)
	}
	replaced, desired := SurgeCycleProgress(disruption.Surge, len(c.zones), c.due)
	return fmt.Sprintf(", cycle %d (replaced %d of %d)", number, replaced, desired)
}

// cyclesText counts completed rolling update cycles for a message ("1 rolling update cycle", "2 rolling update cycles").
//
// Parameters:
//   - completed is status.rollout.completedCycles.
func cyclesText(completed int32) string {
	return fmt.Sprintf("%d rolling update %s", completed, verbFor(int(completed), "cycle", "cycles"))
}

// number is the cycle's number in its rollout (SurgeCycleNumber) for the events.
func (c *surgeCycle) number() int32 {
	return SurgeCycleNumber(*c.record(), c.s.Pool.Status.Rollout.CompletedCycles)
}

// giveBackHold returns status.rollout.surgeHold, and true, when the cycle recorded it for a give-back (SurgeWorkerFailed,
// SurgeWorkerStuck or SurgeNotApplied, recorded no earlier than the cycle's latest growth request) with a cause to name.
// A cycle records its give-back's hold once (giveBack): the same reason recorded during the cycle is not recorded again.
func (c *surgeCycle) giveBackHold() (infrav1.PoolSurgeHold, bool) {
	hold := c.s.Pool.Status.Rollout.SurgeHold
	rec := c.record()
	if c.s.Pool.Status.Disruption.Operation != infrav1.WorkerDisruptionOperationSurge || hold.Message == "" ||
		hold.Reason == "" || hold.Reason == infrav1.PoolSurgeHoldSurgeRefused || hold.LastAttemptTime.Before(&rec.ResizeRequestTime) {
		return infrav1.PoolSurgeHold{}, false
	}
	return hold, true
}

// surgeReason maps a reason of the shared removal machinery to WorkersUpToDate's: the removal of chosen workers by name
// reports Resizing, which is WorkerPoolReady's, while a surge cycle's removal replaces due workers.
func surgeReason(reason DisruptionReason) DisruptionReason {
	if reason == ReasonResizing {
		return ReasonReplacingWorker
	}
	return reason
}

// wait reports and returns NotDone after interval.
func (c *surgeCycle) wait(reason DisruptionReason, message string, interval Interval) Outcome {
	c.report(reason, message)
	return NotDone(interval, string(surgeReason(reason)))
}

// start runs the gates of a new cycle and, when every one passes and the token is held, records the cycle and asks IBM
// to grow the pool. ctx is the reconcile context.
func (c *surgeCycle) start(ctx context.Context) Outcome {
	s, ro := c.s, c.ro
	if err := s.releaseIdleToken(ctx, ro.workload, ro.marked); err != nil {
		return Transient(err)
	}
	if len(c.due) == 0 || c.guardBlocked {
		ro.reportIdle()
		return Done()
	}
	if reason, message := c.gate(); reason != "" {
		return c.wait(reason, message, IntervalGuarded)
	}
	plan, err := PlanSurgeCycle(SurgeCycleInput{Workers: ro.workers, Pool: ro.pool, Zones: c.zones, Desired: c.desired,
		Due: c.due, Strategy: c.strategy})
	if err != nil {
		return Transient(fmt.Errorf("planning the rolling update of pool %s: %w", s.Pool.Spec.PoolName, err))
	}
	if !plan.Start {
		return c.wait(plan.Reason, plan.Message, IntervalGuarded)
	}
	if reason, message, err := c.disruptionGate(ctx, plan); err != nil || reason != "" {
		if err != nil {
			return Transient(err)
		}
		return c.wait(reason, message, IntervalGuarded)
	}
	status, err := c.token.Acquire(ctx)
	if err != nil {
		return Transient(err)
	}
	if status.State != TokenHeld {
		return c.wait(ReasonWaitingForDisruptionToken, "another pool of the Cluster holds the disruption token; one pool of "+
			"the Cluster removes workers at a time", IntervalGuarded)
	}
	s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
		Phase: infrav1.WorkerDisruptionPhaseSurging, WorkerIDs: plan.PlannedVictims,
		// PlanSurgeCycle started the cycle only with every zone at c.desired live workers: the size before the cycle.
		Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: clampInt32(c.desired), SizePerZoneBefore: clampInt32(c.desired),
			SurgePerZone: clampInt32(plan.SurgePerZone), NewestWorkerBefore: plan.NewestWorkerBefore,
			ResizeRequestTime:   metav1.NewTime(c.now),
			TargetWorkerVersion: s.Pool.Status.TargetWorkerVersion,
			Cycle:               SurgeCycleNumber(infrav1.SurgeCycleStatus{}, s.Pool.Status.Rollout.CompletedCycles)}}
	c.report(ReasonSurging, fmt.Sprintf("asking IBM to grow the pool from %d to %d workers per zone for %d of %d due "+
		"workers (maxSurge %d per zone, maxUnavailable %d)", c.desired, plan.GrownSizePerZone, len(plan.PlannedVictims),
		len(c.due), c.strategy.MaxSurgePerZone, c.strategy.MaxUnavailable))
	return c.sendGrowth(ctx, plan.GrownSizePerZone, true)
}

// gate returns the reason and message of the first gate before the plan that holds a new cycle, or "".
func (c *surgeCycle) gate() (DisruptionReason, string) {
	s, ro := c.s, c.ro
	hold := s.Pool.Status.Rollout.SurgeHold
	switch {
	case !SurgeSupported:
		return ReasonSurgeNotSupported, "the surge path is switched off in this CAPIBM (SurgeSupported); set " +
			"spec.rollout.strategy.rollingUpdate.maxSurge: 0 and maxUnavailable: 1 to replace the due workers in place"
	case SurgeHeld(hold, SurgeInputsHash(s.Pool.Spec), s.Pool.Status.TargetWorkerVersion, len(c.due), c.now):
		if !hold.RetryTime.IsZero() {
			s.rolloutRecheckAt = hold.RetryTime.Time
		}
		return surgeHoldReason(hold.Reason), surgeHoldMessage(hold)
	}
	if holds, message := VersionUpdateHoldsWorkers(s.ControlPlane, c.now); holds {
		return ReasonWaitingForControlPlaneUpgrade, message
	}
	if !SurgeDuringCARotation && !ro.caCutoff.IsZero() {
		return ReasonWaitingForSettledCluster, "the control plane's CA rotation waits for the workers, and CAPIBM does not " +
			"surge during one (SurgeDuringCARotation); set maxSurge: 0 and maxUnavailable: 1 to replace them in place"
	}
	state := s.ControlPlane.Status.State
	if !PoolMutationAllowed(state, PoolOperationGrow) || !PoolMutationAllowed(state, PoolOperationShrink) {
		return ReasonWaitingForClusterState, clusterStateMessage(s.ControlPlane.Status.ClusterID, state)
	}
	if ro.workload.client == nil {
		return ReasonWaitingForWorkloadCluster, "the workload cluster is not connected; no rolling update cycle starts until it is"
	}
	return "", ""
}

// disruptionGate returns the reason and message of the disruption gates that hold a planned cycle: CheckDisruption
// (its rules 1 and 2), every worker of the pool that is not due available (a cycle waits for all of them, as a replace
// does), and no drain of another pool.
func (c *surgeCycle) disruptionGate(ctx context.Context, plan SurgeCyclePlan) (DisruptionReason, string, error) {
	s, ro := c.s, c.ro
	ready := 0
	for _, id := range plan.PlannedVictims {
		if w, listed := workerByID(ro.workers, id); listed && IsWorkerReady(w) {
			ready++
		}
	}
	pools := slices.Clone(s.clusterPools)
	for i := range pools {
		if pools[i].Name == s.Pool.Name {
			pools[i].Status.LastDisruptionTime = s.Pool.Status.LastDisruptionTime
		}
	}
	check, err := CheckDisruption(DisruptionCheck{Operation: infrav1.WorkerDisruptionOperationSurge,
		Distribution: s.ControlPlane.Spec.Distribution, Now: c.now, Workers: ro.workers, TransitionalSince: s.firstSeen,
		Pools: pools, RemovedReady: max(ready, 1)})
	if err != nil {
		return "", "", err
	}
	if !check.Allowed {
		return check.Reason, check.Message, nil
	}
	var unavailable []string
	for _, w := range ro.workers {
		if w.PoolID != ro.pool.ID || !liveWorker(w) || slices.ContainsFunc(c.due, func(p ReplacementPick) bool { return p.Worker.ID == w.ID }) {
			continue
		}
		if !workerAvailable(w, c.readySince, c.minReady, c.now) {
			unavailable = append(unavailable, w.ID)
		}
	}
	if len(unavailable) > 0 {
		slices.Sort(unavailable)
		return ReasonWorkersNotReady, fmt.Sprintf("a rolling update cycle starts only once every worker of the pool that is "+
			"not due is deployed, healthy and Ready for spec.template.spec.minReadySeconds; waiting for %s; repair or replace "+
			"a worker that stays broken", listWorkers(unavailable)), nil
	}
	owners, err := c.token.DrainingPools(ctx, ro.workload.nodes)
	if err != nil {
		return "", "", err
	}
	if len(owners) > 0 {
		return ReasonWaitingForDisruptionToken, fmt.Sprintf("Nodes are still drained by IBMCloudManagedMachinePool %s; one "+
			"pool of the Cluster removes workers at a time", strings.Join(owners, ", ")), nil
	}
	return "", "", nil
}

// sendGrowth persists the cycle and asks IBM to grow the pool to size workers per zone. first is true for the cycle's
// first request: IBM's refusal of it ends the cycle at once (nothing changed at IBM), while a refusal of a request sent
// again keeps the cycle, because the earlier request whose answer was lost may still be applied.
//
// An answer that does not say whether IBM took the request (resizeRetried) keeps the cycle: IBM's answer is recorded in
// status.disruption.surge.lastResizeError, which WorkersUpToDate repeats while IBM's pool does not show the size
// (UnansweredGrowthNote), and FollowSurgeCycle sends the same absolute size again once IBM's pool does not show it
// DisruptionSettleDelay after this request (and not before a 429's Retry-After, which is recorded in
// status.disruption.surge.rateLimitRetryTime: GrowthResendTime), at most SurgeResizeResends times; after the last it ends
// the cycle and holds the surge path as SurgeRefused with that answer. An answered request clears it.
func (c *surgeCycle) sendGrowth(ctx context.Context, size int64, first bool) Outcome {
	s, ro := c.s, c.ro
	if err := s.persistSurge(ctx); err != nil {
		return Transient(err)
	}
	clusterID := s.ControlPlane.Status.ClusterID
	rec := c.record()
	err := ro.clients.kubernetes.ResizeWorkerPool(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID, ro.pool.ID, size)
	// A 429's Retry-After holds the next request (GrowthResendTime); any other answer lifts it.
	rec.RateLimitRetryTime = rateLimitRetryTime(err, c.now)
	if err == nil {
		rec.LastResizeError = ""
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventSurgeRequested,
			"asked IBM to grow pool %s to %d workers per zone for the rolling update of %s (cycle %d)", s.Pool.Spec.PoolName,
			size, c.dueNames(), c.number())
		return NotDone(IntervalPoolTransition, string(ReasonSurging))
	}
	class := kubernetesservice.Classify(kubernetesservice.OpResizeWorkerPool, err)
	if !resizeRetried(class) {
		rec.LastResizeError = ""
		return c.refused(ctx, err, size, first)
	}
	rec.LastResizeError = unansweredText(err)
	outcome := s.ibmProblemOn(func(reason, message string) { c.report(DisruptionReason(reason), message) }, ro.clients,
		kubernetesservice.OpResizeWorkerPool, fmt.Sprintf("growing worker pool %s of IBM cluster %s to %d workers per zone",
			ro.pool.Name, clusterID, size), err)
	if class != kubernetesservice.ClassUnauthorized {
		// ibmProblemOn reports a rejected API key itself, with what to check; every other answer here reaches the
		// condition only through this report (it returns a Transient or RateLimited outcome without one).
		c.report(ReasonSurging, fmt.Sprintf("asked IBM to grow the pool from %d to %d workers per zone for %s; %s",
			rec.BaseSizePerZone, size, c.dueWorkersText(), UnansweredGrowthNote(*rec)))
	}
	return outcome
}

// resizeRetried reports whether a resize request whose answer has class is followed by the same request again, instead
// of being taken as IBM's refusal: no answer or a server error (ClassTransient; IBM may have taken it), a status no
// classifier row names (ClassUnknown, for example a 409 to resizeWorkerPool; IBM's meaning is not known), IBM busy
// (ClassOperationInProgress), a rate limit (ClassRateLimited) and a rejected or expired IAM token (ClassUnauthorized;
// CAPIBM rebuilds its authenticator). IBM's pool tells afterwards whether the request was applied, and an absolute size
// sent again changes nothing a request IBM did apply would not have. SurgeResizeResends bounds the requests.
//
// Parameters:
//   - class is kubernetesservice.Classify's class of the answer.
func resizeRetried(class kubernetesservice.ErrorClass) bool {
	switch class {
	case kubernetesservice.ClassTransient, kubernetesservice.ClassRateLimited, kubernetesservice.ClassUnknown,
		kubernetesservice.ClassOperationInProgress, kubernetesservice.ClassUnauthorized:
		return true
	default:
		return false
	}
}

// unansweredText is IBM's answer to a resize request that resizeRetried retries, for status.disruption.surge
// .lastResizeError and the condition messages: for an IBM answer its HTTP status, IBM's code and IBM's description
// (surgeRefusalAnswer, never the incident ID); for a request without an IKS answer (a timeout, a connection error, the
// IAM token service unavailable or refusing the API key) the error on one line. It is at most maxResizeError characters,
// the field's MaxLength, so the status write that carries it never fails on it.
//
// Parameters:
//   - err is the call's error; not nil.
func unansweredText(err error) string {
	var apiErr *kubernetesservice.APIError
	if errors.As(err, &apiErr) {
		return oneLine(surgeRefusalAnswer(err), maxResizeError)
	}
	return oneLine("no answer from IBM Cloud Kubernetes Service: "+oneLine(err.Error(), maxRefusalText), maxResizeError)
}

// refused handles IBM's refusal of a growth: the hold with backoff (SurgeRefused), the Warning event with IBM's code,
// description and incident ID, and, for the cycle's first request, the end of the cycle (nothing changed at IBM, so the
// record, the annotation and the token go). A refusal of a request sent again keeps the cycle one more
// DisruptionSettleDelay, until IBM's pool shows whether the earlier request was applied (FollowSurgeCycle drops it then).
func (c *surgeCycle) refused(ctx context.Context, err error, size int64, first bool) Outcome {
	s := c.s
	answer := fmt.Sprintf("IBM refused to grow the pool to %d workers per zone (%s)", size, surgeRefusalAnswer(err))
	s.Pool.Status.Rollout.SurgeHold = NextSurgeHold(s.Pool.Status.Rollout.SurgeHold, infrav1.PoolSurgeHoldSurgeRefused,
		SurgeInputsHash(s.Pool.Spec), s.Pool.Status.TargetWorkerVersion, answer, c.now)
	s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, EventSurgeRefused, "IBM refused to grow pool %s to %d workers "+
		"per zone: %s", s.Pool.Spec.PoolName, size, err.Error())
	if first {
		if endErr := c.end(ctx); endErr != nil {
			return Transient(endErr)
		}
	}
	hold := s.Pool.Status.Rollout.SurgeHold
	s.rolloutRecheckAt = hold.RetryTime.Time
	// The same text as the later reconciles of the hold write (gate, surgeHoldMessage), so the condition keeps IBM's
	// answer and does not churn.
	return c.wait(ReasonSurgeRefused, surgeHoldMessage(hold), IntervalGuarded)
}

// surgeRefusalAnswer is IBM's answer to a refused growth for a condition message: the HTTP status and IBM's code
// (ibmAnswer), then IBM's description on one line of at most maxRefusalText characters, never the incident ID (it
// changes with every call; the Warning event has it). IBM's description of a refusal is the same for the same request,
// and the message is written once per refusal and then held as written, so it does not churn.
//
// Parameters:
//   - err is the call's error.
func surgeRefusalAnswer(err error) string {
	return ibmAnswer(err) + ": " + oneLine(ibmExplanation(err), maxRefusalText)
}

// oneLine returns text on one line, trimmed to at most limit characters.
//
// Parameters:
//   - text is IBM's text.
//   - limit is the most characters kept; at least 4.
func oneLine(text string, limit int) string {
	line := []rune(strings.Join(strings.Fields(text), " "))
	if len(line) <= limit {
		return string(line)
	}
	return string(line[:limit-3]) + "..."
}

// surgeHoldReason is the WorkersUpToDate reason of a surge hold.
func surgeHoldReason(reason infrav1.PoolSurgeHoldReason) DisruptionReason {
	switch reason {
	case infrav1.PoolSurgeHoldSurgeWorkerFailed:
		return ReasonSurgeWorkerFailed
	case infrav1.PoolSurgeHoldSurgeWorkerStuck:
		return ReasonSurgeWorkerStuck
	case infrav1.PoolSurgeHoldSurgeNotApplied:
		return ReasonSurgeNotApplied
	default:
		return ReasonSurgeRefused
	}
}

// surgeHoldMessage says why a surge hold holds (status.rollout.surgeHold.message: IBM's answer, or the workers and
// zones in IBM's words), what it waits for, and how to choose the in-place path instead. It is deterministic, and the
// same on every reconcile of the hold, so the condition keeps IBM's answer for as long as the hold lasts and does not
// churn.
//
// Parameters:
//   - hold is status.rollout.surgeHold; its reason is set.
func surgeHoldMessage(hold infrav1.PoolSurgeHold) string {
	inPlace := "it does not replace workers in place on its own: set spec.rollout.strategy.rollingUpdate.maxSurge: 0 and " +
		"maxUnavailable: 1 for that"
	cause := surgeHoldCause(hold)
	if cause != "" {
		cause += "; "
	}
	if hold.Reason == infrav1.PoolSurgeHoldSurgeNotApplied {
		return fmt.Sprintf("%sCAPIBM starts no surge until IBM lists another newest worker version than %s or spec.rollout, "+
			"spec.workerUpdates.policy or spec.operatingSystem changes; %s", cause, hold.Version, inPlace)
	}
	return fmt.Sprintf("%sCAPIBM asks again at %s (attempt %d) or at once after a change of spec.rollout, "+
		"spec.workerUpdates.policy or spec.operatingSystem; %s", cause, rfc3339(hold.RetryTime.Time), hold.Attempts+1, inPlace)
}

// surgeHoldCause is the cause of a surge hold in words, from status.rollout.surgeHold.message: IBM's refusal as it was
// recorded, or why the last cycle gave its new workers back; "" for a hold recorded without one.
//
// Parameters:
//   - hold is status.rollout.surgeHold.
func surgeHoldCause(hold infrav1.PoolSurgeHold) string {
	switch {
	case hold.Message == "":
		return ""
	case hold.Reason == infrav1.PoolSurgeHoldSurgeRefused:
		return hold.Message
	default:
		return "the last rolling update cycle gave its new workers back because " + giveBackBecause(hold)
	}
}

// giveBackBecause says why a cycle gives its new workers back, from a give-back's hold: IBM created them on another
// version or operating system (SurgeNotApplied), or the failed or stuck workers and the short zones in IBM's words.
//
// Parameters:
//   - hold is the give-back's status.rollout.surgeHold, with a message.
func giveBackBecause(hold infrav1.PoolSurgeHold) string {
	if hold.Reason == infrav1.PoolSurgeHoldSurgeNotApplied {
		return "IBM created them on another version or operating system than a replacement with update=true gives: " +
			hold.Message
	}
	return "of " + hold.Message
}

// dueIDs returns the IDs of picks, sorted.
func dueIDs(picks []ReplacementPick) []string {
	ids := make([]string, 0, len(picks))
	for _, p := range picks {
		ids = append(ids, p.Worker.ID)
	}
	slices.Sort(ids)
	return ids
}

// follow follows a cycle in phase Surging (FollowSurgeCycle) and carries out its step. ctx is the reconcile context.
func (c *surgeCycle) follow(ctx context.Context) Outcome {
	s, ro := c.s, c.ro
	rec := c.record()
	lastRefused := s.Pool.Status.Rollout.SurgeHold.Reason == infrav1.PoolSurgeHoldSurgeRefused &&
		!s.Pool.Status.Rollout.SurgeHold.LastAttemptTime.Before(&rec.ResizeRequestTime)
	refusedAnswer := ""
	if lastRefused {
		refusedAnswer = s.Pool.Status.Rollout.SurgeHold.Message
	}
	step, err := FollowSurgeCycle(SurgeCycleObservation{Workers: ro.workers, Pool: ro.pool, Zones: c.zones, Record: *rec,
		Desired: c.desired, GuardBlocked: c.guardBlocked, TriggerActive: c.triggerActive, LastResizeRefused: lastRefused,
		RefusedAnswer: refusedAnswer, Surges: c.strategy.Surges(), ReadySince: c.readySince, MinReadySeconds: c.minReady,
		Now: c.now, NotApplied: c.notApplied})
	if err != nil {
		return Transient(fmt.Errorf("following the rolling update of pool %s: %w", s.Pool.Spec.PoolName, err))
	}
	// After FollowSurgeCycle, which read the lost answer for its messages (UnansweredGrowthNote) from its own copy.
	c.growthShown()
	s.Pool.Status.Rollout.SurgeWorkers = ptr.To(clampInt32(int64(len(step.SurgeWorkers))))
	if ro.workload.client == nil && len(step.Stuck) > 0 {
		// Without the workload cluster no Node can be read Ready, so every new worker looks unavailable: that is no proof
		// that IBM is stuck, and the give-back could not drain anyway.
		step = SurgeCycleStep{SurgeWorkers: step.SurgeWorkers}
	}
	switch {
	case step.Hold:
		if outcome, stopped := c.releaseTokenUncordoned(ctx); stopped {
			return outcome
		}
		return c.wait(step.Reason, step.Message, IntervalGuarded)
	case step.Drop:
		if step.Unanswered {
			// Before end, which clears the record the cause is read from.
			c.holdUnanswered()
		}
		if err := c.end(ctx); err != nil {
			return Transient(err)
		}
		if step.Unanswered {
			hold := s.Pool.Status.Rollout.SurgeHold
			s.rolloutRecheckAt = hold.RetryTime.Time
			// The same text as the later reconciles of the hold write (gate, surgeHoldMessage), so it does not churn.
			return c.wait(ReasonSurgeRefused, surgeHoldMessage(hold), IntervalGuarded)
		}
		if lastRefused {
			hold := s.Pool.Status.Rollout.SurgeHold
			return c.wait(ReasonSurgeRefused, "IBM refused the resize of the rolling update and its pool did not grow; "+
				surgeHoldMessage(hold), IntervalGuarded)
		}
		ro.reportHeld("the rolling update cycle ended before IBM grew the pool")
		return NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)
	case step.NewBase > 0:
		rec.BaseSizePerZone, rec.SurgePerZone = clampInt32(step.NewBase), clampInt32(step.NewSurge)
		rec.ResizeRequestTime = metav1.NewTime(c.now)
		// A new size: SurgeResizeResends bounds the requests for it from here.
		rec.ResizeRequests = 0
		c.report(ReasonSurging, fmt.Sprintf("the MachinePool asks for %d workers per zone; asking IBM for %d, the new size "+
			"plus the cycle's %d", step.NewBase, step.SendResize, rec.SurgePerZone))
		return c.sendGrowth(ctx, step.SendResize, false)
	case step.SendResize > 0:
		rec.ResizeRequests++
		rec.ResizeRequestTime = metav1.NewTime(c.now)
		c.report(ReasonSurging, fmt.Sprintf("IBM's pool does not show the resize to %d workers per zone %d minutes after it "+
			"was sent; sending the same size again (%d of at most %d times)", step.SendResize,
			int(DisruptionSettleDelay.Minutes()), rec.ResizeRequests, SurgeResizeResends))
		return c.sendGrowth(ctx, step.SendResize, false)
	case step.Settle:
		return c.toResizeBack(ctx, false)
	case step.GiveBack:
		return c.giveBack(ctx, step)
	case !step.Ready:
		return c.waitForSurge(step)
	}
	return c.chooseVictims(ctx, nil)
}

// growthShown emits SurgeRequested when IBM's pool shows the cycle's grown size while IBM's answer to the latest growth
// request did not say whether IBM took it (status.disruption.surge.lastResizeError), and clears that answer. sendGrowth
// emits the event only for a request IBM answered, so a growth IBM applied although its answer was lost (a timeout, a
// server error, a status no classifier row names) would otherwise have none, and the event stream would show the
// cycle's removals and its SurgeCompleted without its growth; the event names the cycle's number like sendGrowth's, and
// IBM's lost answer. Clearing the answer makes the event a single one (a status write that fails repeats it) and costs no
// message: IBM's pool has settled the question the answer left open, and the messages repeat it only while the pool does
// not show the size (UnansweredGrowthNote). A growth whose answer was lost and whose resend IBM refused before its pool
// showed it (the refusal clears the lost answer) still gets none; SurgeCompleted names every cycle.
func (c *surgeCycle) growthShown() {
	s, rec := c.s, c.record()
	grown := int64(rec.BaseSizePerZone) + int64(rec.SurgePerZone)
	if rec.LastResizeError == "" || c.ro.pool.SizePerZone != grown {
		return
	}
	s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventSurgeRequested,
		"asked IBM to grow pool %s to %d workers per zone for the rolling update of %s (cycle %d); IBM's pool shows the "+
			"size, although IBM's answer did not say whether it took the request (%s)", s.Pool.Spec.PoolName, grown,
		c.dueNames(), c.number(), rec.LastResizeError)
	rec.LastResizeError = ""
}

// holdUnanswered records the SurgeRefused hold of a cycle that ends because IBM's pool never showed its growth after
// SurgeResizeResends requests sent again (FollowSurgeCycle's Unanswered drop), and the Warning event SurgeRefused. The
// hold's message is UnansweredGrowthCause: IBM's latest answer, which WorkersUpToDate repeats for as long as the hold
// lasts, and its backoff is a refusal's, so the next cycle asks IBM again 3, 6, 12, 24, 48, then every 60 minutes, or
// at once after a change of the owner's rollout inputs, but never before a 429's Retry-After to the latest request
// (status.disruption.surge.rateLimitRetryTime). Called before end, which clears the record.
func (c *surgeCycle) holdUnanswered() {
	s := c.s
	rec := c.record()
	cause := UnansweredGrowthCause(*rec)
	hold := NextSurgeHold(s.Pool.Status.Rollout.SurgeHold, infrav1.PoolSurgeHoldSurgeRefused,
		SurgeInputsHash(s.Pool.Spec), s.Pool.Status.TargetWorkerVersion, cause, c.now)
	if hold.RetryTime.Before(&rec.RateLimitRetryTime) {
		hold.RetryTime = rec.RateLimitRetryTime
	}
	s.Pool.Status.Rollout.SurgeHold = hold
	s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, EventSurgeRefused, "%s; the rolling update cycle of pool %s "+
		"ends, releases the Cluster's disruption token and asks IBM again later", cause, s.Pool.Spec.PoolName)
}

// notApplied is SurgeCycleObservation.NotApplied for this reconcile (SurgeWorkerNotApplied).
func (c *surgeCycle) notApplied(w kubernetesservice.Worker) bool {
	return SurgeWorkerNotApplied(w, SurgeNotAppliedInput{ControlPlaneMinor: c.s.controlPlaneMinor(),
		OperatingSystem: c.ro.summary.OperatingSystem, PoolOperatingSystem: c.ro.pool.OperatingSystem,
		TargetWorkerVersion: c.targetWorkerVersion(), NodeCreated: c.nodeCreated[w.ID], Now: c.now})
}

// targetWorkerVersion is the worker version the cycle's new workers are judged against, and that a SurgeNotApplied hold
// records: status.disruption.surge.targetWorkerVersion (the newest one IBM listed when the cycle began), or
// status.targetWorkerVersion for a cycle that recorded none (rebuilt from the annotation, or IBM listed none then).
func (c *surgeCycle) targetWorkerVersion() string {
	if v := c.record().TargetWorkerVersion; v != "" {
		return v
	}
	return c.s.Pool.Status.TargetWorkerVersion
}

// waitForSurge reports the wait for the cycle's new workers (with the step's reason, Surging when it names none) and
// rechecks at the end of their soak.
func (c *surgeCycle) waitForSurge(step SurgeCycleStep) Outcome {
	rec := c.record()
	if !step.ReadyAt.IsZero() {
		c.s.rolloutRecheckAt = step.ReadyAt
	}
	reason := ReasonSurging
	if step.Reason != "" {
		reason = step.Reason
	}
	message := fmt.Sprintf("IBM grows the pool from %d to %d workers per zone for %s (maxSurge %d per zone)",
		rec.BaseSizePerZone, rec.BaseSizePerZone+rec.SurgePerZone, c.dueWorkersText(), c.strategy.MaxSurgePerZone)
	switch {
	case step.Message != "":
		message = step.Message
	case c.ro.workload.client == nil:
		message += "; the workload cluster is not connected, so CAPIBM cannot read whether the new Nodes are Ready"
	case len(step.Waiting) > 0:
		message += fmt.Sprintf("; waiting for %s to be deployed, healthy and Ready for spec.template.spec.minReadySeconds",
			listWorkers(step.Waiting)) + c.pendingNote(step.Waiting)
	default:
		message += "; waiting for IBM to list the new workers"
	}
	return c.wait(reason, message, IntervalPoolTransition)
}

// pendingNote is the part of the Surging message that names the cycle's new workers IBM still lists provision_pending
// DisruptionSettleDelay or more after the cycle's latest growth request, with where IBM says why and when the cycle gives
// them back; "" when there are none. A worker IBM can start leaves provision_pending within seconds (observed on IBM
// Cloud 2026-11-29, eu-de: after 17 seconds on IKS 1.36.5_1540 cx2.2x4, after 35 seconds on ROKS 4.21 bx2.4x16). A
// worker whose subnet has no free address stays provision_pending: IBM retries it about every 92 seconds without end,
// never fails it, and names the subnet only in lifecycle.messageDetails (observed on IBM Cloud 2026-11-29, eu-de, IKS
// 1.36.5_1540: 21 attempts in 30 minutes; IBM took a freed address at its next attempt without CAPIBM's help). The
// note carries no IBM text, so it changes only when the set of such workers does and status does not churn; the hold
// that gives them back carries IBM's text (giveBackCause).
//
// Parameters:
//   - waiting are the cycle's own workers that are not available yet (SurgeCycleStep.Waiting).
func (c *surgeCycle) pendingNote(waiting []string) string {
	sent := c.record().ResizeRequestTime.Time
	if sent.IsZero() || c.now.Before(sent.Add(DisruptionSettleDelay)) {
		return ""
	}
	var pending []string
	for _, id := range waiting {
		if w, listed := workerByID(c.ro.workers, id); listed && w.ActualState == workerStateProvisionPending {
			pending = append(pending, id)
		}
	}
	if len(pending) == 0 {
		return ""
	}
	return fmt.Sprintf("; IBM still lists %s provision_pending %d minutes after the resize, as it does for a worker whose "+
		"subnet has no free address or whose quota is used up (it retries without end; `ibmcloud ks worker get` shows its "+
		"reason in lifecycle messageDetails, and freeing addresses lets IBM go on by itself); the cycle gives its new "+
		"workers back at %s if they are not available by then", listWorkers(pending), int(DisruptionSettleDelay.Minutes()),
		rfc3339(sent.Add(SurgeReadyDeadline)))
}

// giveBack ends a cycle that removes only its own workers: a failed, stuck or wrong-version surge worker (recorded as a
// hold with backoff), or a trigger that went away or a maxSurge set to 0 after IBM took the growth. The give-back is the
// same removal with the cycle's own workers as the only victims; an empty one goes straight to the resize back.
//
// The hold is recorded, and its Warning event emitted, once per cycle: a give-back whose removal goes back to Surging
// before its IBM call (backToSurging) and is decided again does not count as one more attempt, so the backoff and the
// event stream stay those of one failed growth.
func (c *surgeCycle) giveBack(ctx context.Context, step SurgeCycleStep) Outcome {
	s := c.s
	if step.GiveBackHold != "" && !c.holdRecordedThisCycle(step.GiveBackHold) {
		cause := c.giveBackCause(step)
		s.Pool.Status.Rollout.SurgeHold = NextSurgeHold(s.Pool.Status.Rollout.SurgeHold, step.GiveBackHold,
			SurgeInputsHash(s.Pool.Spec), c.targetWorkerVersion(), cause, c.now)
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, string(surgeHoldReason(step.GiveBackHold)),
			"rolling update of pool %s gives its new workers back because of %s", s.Pool.Spec.PoolName, cause)
	}
	return c.chooseVictims(ctx, &step)
}

// holdRecordedThisCycle reports whether status.rollout.surgeHold already records reason for this cycle: recorded no
// earlier than the cycle's latest growth request.
//
// Parameters:
//   - reason is the hold reason of the give-back.
func (c *surgeCycle) holdRecordedThisCycle(reason infrav1.PoolSurgeHoldReason) bool {
	hold := c.s.Pool.Status.Rollout.SurgeHold
	return hold.Reason == reason && !hold.LastAttemptTime.Before(&c.record().ResizeRequestTime)
}

// giveBackCause names why a give-back with a hold gives the cycle's workers back, in IBM's words: the failed, stuck or
// wrong-version workers with IBM's state and message (or version and operating system), and the zones IBM gave no new
// worker. It is the hold's message (status.rollout.surgeHold.message) and the Warning event's text.
//
// Parameters:
//   - step is FollowSurgeCycle's give-back.
func (c *surgeCycle) giveBackCause(step SurgeCycleStep) string {
	causes := make([]string, 0, 3)
	if named := append(slices.Clone(step.Failed), step.Stuck...); len(named) > 0 {
		causes = append(causes, fmt.Sprintf("%s: %s", listWorkers(named), c.workerNotes(named)))
	}
	if len(step.NotApplied) > 0 {
		causes = append(causes, fmt.Sprintf("%s: %s", listWorkers(step.NotApplied), c.versionNotes(step.NotApplied)))
	}
	if len(step.ShortZones) > 0 {
		causes = append(causes, fmt.Sprintf("%s still without its new worker %d minutes after the resize (check "+
			"the free addresses of its subnet and its auto-rebalance)", listZones(step.ShortZones),
			int(SurgeReadyDeadline.Minutes())))
	}
	return strings.Join(causes, "; and ")
}

// workerNotes names each worker with IBM's state and IBM's message, followed by IBM's details of it
// (lifecycle.messageDetails), which carry the reason the message leaves out: for a worker whose subnet has no free
// address IBM's message only counts the attempts and the details name the subnet (observed on IBM Cloud 2026-11-29,
// Worker.MessageDetails). The two together are trimmed to one line of maxRefusalText.
func (c *surgeCycle) workerNotes(ids []string) string {
	notes := make([]string, 0, len(ids))
	for _, id := range ids {
		w, _ := workerByID(c.ro.workers, id)
		note := fmt.Sprintf("%s %s", id, w.ActualState)
		texts := make([]string, 0, 2)
		for _, text := range []string{w.Message, w.MessageDetails} {
			if line := oneLine(text, maxRefusalText); line != "" {
				texts = append(texts, line)
			}
		}
		if len(texts) > 0 {
			note += " (" + oneLine(strings.Join(texts, ": "), maxRefusalText) + ")"
		}
		notes = append(notes, note)
	}
	return strings.Join(notes, "; ")
}

// versionNotes names each worker with the version and the operating system IBM gave it.
func (c *surgeCycle) versionNotes(ids []string) string {
	notes := make([]string, 0, len(ids))
	for _, id := range ids {
		w, _ := workerByID(c.ro.workers, id)
		note := fmt.Sprintf("%s on %s", id, w.KubeVersionActual)
		if w.ActualOperatingSystem != "" {
			note += " (" + w.ActualOperatingSystem + ")"
		}
		notes = append(notes, note)
	}
	text := strings.Join(notes, "; ")
	if target := c.targetWorkerVersion(); target != "" {
		text += ", expected " + target
	}
	return text
}

// chooseVictims chooses the cycle's victims (SelectSurgeVictims) and starts their removal: the due workers and own
// workers of every zone's excess and the maxUnavailable extras, or, for a give-back (giveBack set), only the cycle's own
// workers, its failed and unavailable ones first (a zone that keeps some of them after a growth of the MachinePool was
// folded in keeps its working ones). A choice the availability bound blocks waits in Surging with the token released
// and the cordons of a removal whose status was lost reverted first (releaseTokenUncordoned); an empty choice goes to
// the resize back. Marked workers that are not chosen are uncordoned, except those IBM is still removing, whose Nodes
// keep CAPIBM's cordon until IBM deletes them (uncordon). A give-back is chosen without the bound
// (ownOnlyInput) and goes only while ownRemovalAllowed: once a worker the pool had before the cycle is gone (a cycle
// rebuilt after clusterctl move whose removal IBM had taken in part), it waits in Surging as a blocked choice does; a
// fold alone is no such loss (poolWorkerGone).
func (c *surgeCycle) chooseVictims(ctx context.Context, giveBack *SurgeCycleStep) Outcome {
	s := c.s
	rec := c.record()
	in := c.victimsInput()
	if giveBack != nil {
		in = c.ownOnlyInput()
	}
	victims, err := SelectSurgeVictims(in)
	if err != nil {
		return Transient(fmt.Errorf("choosing the workers of the rolling update of pool %s: %w", s.Pool.Spec.PoolName, err))
	}
	if giveBack != nil && !c.ownRemovalAllowed(victims.Victims) {
		if outcome, stopped := c.releaseTokenUncordoned(ctx); stopped {
			return outcome
		}
		return c.wait(ReasonWorkersNotReady, c.boundWaitMessage("the rolling update cycle gives its new workers back, but "+
			"a worker the pool had before the cycle is gone", victims.Victims, "keeps its new workers up and gives them back"),
			IntervalGuarded)
	}
	if victims.Blocked {
		if outcome, stopped := c.releaseTokenUncordoned(ctx); stopped {
			return outcome
		}
		return c.wait(ReasonWorkersNotReady, fmt.Sprintf("the rolling update cycle waits for %s: removing a due worker now "+
			"would leave fewer available workers than the %d desired minus maxUnavailable %d; the cycle's new workers stay up; "+
			"repair or replace a worker that stays broken, or raise maxUnavailable", listWorkers(orNone(victims.Unavailable)),
			int64(rec.BaseSizePerZone)*int64(len(c.zones)), c.strategy.MaxUnavailable), IntervalGuarded)
	}
	return c.startRemoval(ctx, victims, false)
}

// victimsInput is SelectSurgeVictims' input for the cycle's removal of its due workers: every zone's excess, due
// workers first, and the maxUnavailable extras, within the availability bound.
func (c *surgeCycle) victimsInput() SurgeVictimsInput {
	ro, rec := c.ro, c.record()
	return SurgeVictimsInput{Workers: ro.workers, PoolID: ro.pool.ID, Zones: c.zones, BaseSizePerZone: int64(rec.BaseSizePerZone),
		NewestWorkerBefore: rec.NewestWorkerBefore, Due: c.due, MaxUnavailable: c.strategy.MaxUnavailable,
		ReadySince: c.readySince, MinReadySeconds: c.minReady, Now: c.now, Marked: ro.marked,
		ReplacedWithoutNode: ro.summary.ReplacedWithoutNode}
}

// ownOnlyInput is SelectSurgeVictims' input for a removal of the cycle's own workers only (a give-back, or the round
// for workers IBM added after the cycle's removal): no due worker, no extras, and no availability bound, which must not
// keep the cycle from removing workers that took no capacity the pool had before it. The callers apply the bound
// themselves once a worker the pool had before the cycle is gone (ownRemovalAllowed), and the same rule is checked again
// before the IBM call (victimsStillWanted). A failed worker is left out while removeWorker is not known to take one
// (removeWorkerTakesFailedWorkers).
func (c *surgeCycle) ownOnlyInput() SurgeVictimsInput {
	in := c.victimsInput()
	in.Due = nil
	in.MaxUnavailable = int64(c.record().BaseSizePerZone) * int64(len(c.zones))
	if !removeWorkerTakesFailedWorkers {
		in.Workers = slices.DeleteFunc(slices.Clone(c.ro.workers), workerFailed)
	}
	return in
}

// startRemoval takes the Cluster's disruption token, uncordons the marked workers the cycle does not remove (except
// those IBM is still removing, uncordon), and starts the removal of the victims (phase Draining); with no victim it goes
// to the resize back.
//
// The removal starts in phase Draining, not through DecideDisruptionStep's gated first step (the cycle has passed its
// own gates). Its first drain check (removalRunner.checkDrain, DrainStep.Check) cordons every victim Node and excludes it
// from load balancers before it reads the Node, so a victim with no pod to evict (a new worker of the cycle given back,
// with only DaemonSet pods) reaches the IBM call cordoned too, as every removed worker does.
//
// A removal it starts is a new one, with its own drain and volume detach waits: status.disruption's drainStartTime,
// volumeDetachStartTime and ibmRequestTime are cleared with the new victims. The extra round of settleZonesAboveBase
// starts after the cycle's removal, whose times the record still carries (toResizeBack keeps them, and the resize back
// reads ibmRequestTime); kept, they would have let the round's drain and volume detach time limits run out before its
// own drain began, so that a set nodeVolumeDetachTimeoutSeconds ended the round's detach wait at once, and IBM was
// asked to remove a worker whose volumes were still attached. Those limits count from the round's own drain and its own
// detach wait, as Cluster API counts them per Machine.
//
// Parameters:
//   - ctx is the reconcile context.
//   - victims is SelectSurgeVictims' answer, not Blocked.
//   - extraRound is true for the one extra removal round of settleZonesAboveBase, which is recorded
//     (status.disruption.surge.extraRemovalRounds) in the same write that records its victims, and only then: a round
//     the token or the uncordon holds has not run, and recorded earlier it would read as done on the next reconcile.
func (c *surgeCycle) startRemoval(ctx context.Context, victims SurgeVictims, extraRound bool) Outcome {
	if status, err := c.token.Acquire(ctx); err != nil || status.State != TokenHeld {
		if err != nil {
			return Transient(err)
		}
		return c.wait(ReasonWaitingForDisruptionToken, "another pool of the Cluster took the disruption token while this "+
			"pool's rolling update cycle waited; its new workers stay up until the token is free", IntervalGuarded)
	}
	if outcome, held := c.uncordon(ctx, victims.Unchosen, "that the rolling update cycle does not remove"); held {
		return outcome
	}
	if len(victims.Victims) == 0 {
		return c.toResizeBack(ctx, false)
	}
	if extraRound {
		c.record().ExtraRemovalRounds = 1
	}
	disruption := &c.s.Pool.Status.Disruption
	disruption.Phase, disruption.WorkerIDs = infrav1.WorkerDisruptionPhaseDraining, victims.Victims
	disruption.DrainStartTime, disruption.VolumeDetachStartTime, disruption.IBMRequestTime = metav1.Time{}, metav1.Time{}, metav1.Time{}
	return c.remove(ctx)
}

// orNone returns ids, or a placeholder naming none when it is empty, for listWorkers.
func orNone(ids []string) []string {
	if len(ids) == 0 {
		return []string{"none known"}
	}
	return ids
}

// uncordon reverts CAPIBM's cordon of the Nodes of marked workers that the cycle does not remove now: the unchosen ones
// of startRemoval (SurgeVictims.Unchosen), and the leftovers of a lost removal that releaseTokenUncordoned reverts
// before a wait without the token. A worker IBM is removing (splitBeingRemoved: deleting, or with the pending operation
// IBM sets only on a worker it removes, PendingOperationBlocks) is left out and keeps CAPIBM's cordon, its drain-owner
// marker and its load-balancer exclusion until IBM deletes it: its removal went out before the cycle's status was lost
// (a clusterctl move, or a status write that never landed), or IBM took it over without a CAPIBM call while the cycle
// drained it (backToSurging), and IBM takes minutes to delete it. Uncordoned meanwhile, its Node would take pods, which
// IBM's delete then stops without eviction or PodDisruptionBudgets, and load-balancer traffic, until IBM deletes the
// machine; the Node goes away with the worker, cordon and marker included. Keeping it holds no removal longer than
// IBM's change of the worker does anyway: CheckDisruption rule 1 holds every worker removal of the Cluster until IBM
// has deleted it. backToSurging keeps the cordons of the victims IBM removes in the same way; DecideDisruptionStep keeps
// every cordon of the cycle's removal only while IBM removes every victim (decideRemovedOutOfBand), and sends a removal
// IBM takes over in part back to Surging. It returns a hold, and true, while the workload cluster is not connected.
//
// Parameters:
//   - ctx is the reconcile context.
//   - workers are the marked workers to uncordon, sorted.
//   - what closes the NodeUncordoned event: which Nodes these are, and what the cycle does with them next.
func (c *surgeCycle) uncordon(ctx context.Context, workers []string, what string) (Outcome, bool) {
	workers, _ = splitBeingRemoved(workers, c.ro.workers)
	if len(workers) == 0 {
		return Outcome{}, false
	}
	runner, err := c.newRunner(workers)
	if err != nil {
		return Transient(err), true
	}
	reverted, outcome, held := runner.uncordon(ctx, c.ro.account, workers, "", false)
	if held {
		return outcome, true
	}
	if reverted > 0 {
		c.s.params.Recorder.Eventf(c.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s %s", reverted, c.s.Pool.Spec.PoolName, what)
	}
	return Outcome{}, false
}

// releaseTokenUncordoned reverts CAPIBM's cordon of every marked worker IBM is not removing (the Nodes that carry this
// pool's drain-owner marker, c.ro.marked, less those uncordon keeps), then releases the Cluster's disruption token: the
// release of every wait in phase Surging that goes on without the token (a choice the availability bound blocks, a
// give-back that waits for it, and IBM's pool asking for more than the grown size). In phase Surging the cycle drains
// nothing and follows no removal call (backToSurging uncordoned a removal it sent back to Surging, except a victim IBM
// removes without a CAPIBM call, which keeps its cordon until IBM deletes it), so any other marked worker is left over
// from a removal whose status was lost: a cycle rebuilt from its annotation after a clusterctl move, or after a status
// write that never landed. IBM may still be carrying that removal out: a worker IBM is removing keeps
// its cordon until IBM deletes it (uncordon), and its marker and CheckDisruption rule 1 hold every other pool's removal
// until then. Kept cordoned while the cycle waits, any other such Node would stay unschedulable and out of the load
// balancers' pools while the availability bound counts it as available, and its drain-owner marker would hold every
// other pool's removal (DisruptionToken.DrainingPools), which defeats the release; the book promises that nothing else
// of the pool stays cordoned while the cycle waits without the token. The removal the cycle starts later cordons its
// victims again before it reads them (DrainStep.Check). While the workload cluster is not connected no marker is read
// (markedWorkers), so nothing is uncordoned and the token is released as before. It returns an outcome, and true, when
// the uncordon or the release fails. ctx is the reconcile context.
func (c *surgeCycle) releaseTokenUncordoned(ctx context.Context) (Outcome, bool) {
	if outcome, held := c.uncordon(ctx, c.ro.marked, "that a removal whose status was lost left cordoned; the rolling "+
		"update cycle waits without the Cluster's disruption token and cordons each Node again before it removes its worker"); held {
		return outcome, true
	}
	if err := c.token.Release(ctx); err != nil {
		return Transient(err), true
	}
	return Outcome{}, false
}

// toResizeBack records that the cycle has nothing (more) to remove and goes to the resize back. When removed is true
// (the removal of the victims completed, StepComplete), the due workers among them are counted
// (status.rollout.removedWorkers) in the same write that drops them from status.disruption.workerIDs, so a restart
// neither counts them twice nor loses them, and a cycle that removed a due worker completed, which ends a surge hold and
// counts the cycle (status.rollout.completedCycles becomes at least the cycle's number, so a write that is repeated after
// a restart does not count it twice; an extra round of the cycle's own workers removes no due worker and counts nothing).
// From phase Surging (Settle, or a choice without victims) workerIDs holds only the planned victims, which IBM was never
// asked to remove: nothing is counted and a surge hold stays (a give-back without victims has just recorded one).
//
// Parameters:
//   - ctx is the reconcile context.
//   - removed is true when the victims in status.disruption.workerIDs were removed by this cycle.
func (c *surgeCycle) toResizeBack(ctx context.Context, removed bool) Outcome {
	s := c.s
	disruption := &s.Pool.Status.Disruption
	removedDue := int32(0)
	for _, id := range disruption.WorkerIDs {
		if removed && !surgeWorkerOfCycle(id, disruption.Surge.NewestWorkerBefore) {
			removedDue++
		}
	}
	if removedDue > 0 {
		s.Pool.Status.Rollout.RemovedWorkers = ptr.To(ptr.Deref(s.Pool.Status.Rollout.RemovedWorkers, 0) + removedDue)
		s.Pool.Status.Rollout.SurgeHold = infrav1.PoolSurgeHold{}
		s.Pool.Status.Rollout.CompletedCycles = ptr.To(max(ptr.Deref(s.Pool.Status.Rollout.CompletedCycles, 0), c.number()))
	}
	disruption.Phase, disruption.WorkerIDs = infrav1.WorkerDisruptionPhaseWaitingForRemoval, nil
	// The growth is over (IBM took it, or the cycle settled), so a growth request's lost answer no longer says anything;
	// from here the field holds the resize back's.
	disruption.Surge.LastResizeError = ""
	return c.resizeBack(ctx)
}

// newRunner builds the cycle's removal runner (removal_runner.go) for victims: the removal of the victims by name, its
// refusal recorded on WorkersUpToDate, reports in the cycle's words.
func (c *surgeCycle) newRunner(victims []string) (*removalRunner, error) {
	s, ro := c.s, c.ro
	clusterID := s.ControlPlane.Status.ClusterID
	return newRemovalRunner(removalRunnerInput{
		scope: s, clients: ro.clients, pool: ro.pool,
		operation: infrav1.WorkerDisruptionOperationSurge, victims: victims, clusterState: s.ControlPlane.Status.State,
		call: c.removeCall(victims),
		refusal: refusalRecord{condition: infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, status: metav1.ConditionFalse,
			message: surgeRemovalRefusalMessage},
		report: func(d DisruptionDecision) {
			if d.Reason != "" {
				c.report(d.Reason, d.Message)
			}
		},
		reportCallError: func(reason, message string) { c.report(DisruptionReason(reason), message) },
		workload:        ro.workload.client,
		victimNodes:     VictimNodes(ro.workload.nodes, ro.account, clusterID, victims),
	})
}

// surgeRemovalRefusalMessage is the WorkersUpToDate message while IBM's synchronous refusal of a cycle's removal by name
// holds (the removal runner's refusal record). It is fixed per reason and carries no IBM text.
func surgeRemovalRefusalMessage(reason DisruptionReason) string {
	return fmt.Sprintf("IBM refused to remove the rolling update cycle's workers by name (%s); the drained Nodes stay "+
		"cordoned, and the removal is sent again at most once every %d minutes", reason, int(DisruptionSettleDelay.Minutes()))
}

// removeCall is the cycle's IBM call of StepCallIBM: one removeWorker per victim IBM is not removing yet, in ID order;
// a 404 does not stop the call (the victim is checked against IBM's listing again, as for a scale-down). Each removal
// IBM accepts is recorded as a WorkerRemoveRequested event that names why the worker goes: the reason it is due
// (WorkerUpdateDecision.DueBecause, as WorkerReplaceRequested names it on the in-place path), or that it is one of the
// cycle's own new workers that its zone gives back.
func (c *surgeCycle) removeCall(victims []string) removalCall {
	s, ro := c.s, c.ro
	clusterID, resourceGroupID, kubernetes := s.ControlPlane.Status.ClusterID, s.InfraCluster.Spec.ResourceGroup.ID, ro.clients.kubernetes
	why := map[string]string{}
	for _, pick := range c.due {
		why[pick.Worker.ID] = string(pick.Decision.DueBecause)
	}
	return removalCall{
		op:     kubernetesservice.OpRemoveWorker,
		action: fmt.Sprintf("removing %s of worker pool %s of IBM cluster %s for the rolling update", listWorkers(victims), ro.pool.Name, clusterID),
		send: func(ctx context.Context) error {
			for _, w := range ro.workers {
				if !slices.Contains(victims, w.ID) || WorkerBeingRemoved(w) {
					continue
				}
				err := kubernetes.RemoveWorker(ctx, clusterID, resourceGroupID, w.ID)
				if err != nil && kubernetesservice.Classify(kubernetesservice.OpRemoveWorker, err) != kubernetesservice.ClassNotFound {
					return err
				}
				reason, due := why[w.ID]
				if !due {
					reason = "the cycle's own new worker, given back"
				}
				s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventWorkerRemoveRequested,
					"asked IBM to remove worker %s of pool %s by name for the rolling update (%s)", w.ID, s.Pool.Spec.PoolName, reason)
			}
			return nil
		},
	}
}

// remove runs one step of the cycle's removal of its victims (phases Draining to WaitingForRemoval) through
// DecideDisruptionStep with operation Surge. Before the IBM call a victim that is neither due nor the cycle's own any
// more, or a listing in which the victims would take the pool's available workers below the desired workers minus
// maxUnavailable, sends the cycle back to where the victims were chosen (uncordon, choose again). After the call the
// victims IBM took run to their end (a removal by name cannot be undone, and IBM retries an accepted one until it is
// done); a victim IBM did not take is sent again only under the same two rules, and is otherwise left out of the
// removal, its Node uncordoned, unless it is a new worker of the cycle that is not available, whose removal costs the
// pool nothing (narrowAfterCall). A removal of the cycle's own workers only keeps the bound once a worker the pool had
// before the cycle is gone (ownRemovalAllowed). While the workload cluster is not connected no call that either rule
// applies to is decided, the first or a repeated one: neither can be read without it. ctx is the reconcile context.
func (c *surgeCycle) remove(ctx context.Context) Outcome {
	s, ro := c.s, c.ro
	disruption := s.Pool.Status.Disruption
	victims := disruption.WorkerIDs
	runner, err := c.newRunner(victims)
	if err != nil {
		return Transient(err)
	}
	published := []string{}
	for _, id := range victims {
		if slices.Contains(s.Pool.Spec.ProviderIDList, ProviderID(ro.account, s.ControlPlane.Status.ClusterID, id)) {
			published = append(published, id)
		}
	}
	chosen, err := PlanChosenRemoval(ChosenRemovalInput{Workers: ro.workers, PoolID: ro.pool.ID, Zones: c.zones,
		Victims: victims, StillPublished: published, PoolSizePerZone: ro.pool.SizePerZone,
		IBMRequestTime: disruption.IBMRequestTime.Time, TransitionalSince: s.firstSeen})
	if err != nil {
		return Transient(fmt.Errorf("following the removal of the rolling update of pool %s: %w", s.Pool.Spec.PoolName, err))
	}
	// The victims a call of this reconcile would remove: every victim before the first call; after it, once IBM's listing
	// shows what IBM took (DisruptionSettleDelay), the ones IBM did not take, which only a repeated call removes.
	sent := disruption.IBMRequestTime.Time
	toSend := victims
	if !sent.IsZero() {
		toSend = nil
		if !c.now.Before(sent.Add(DisruptionSettleDelay)) {
			toSend = chosen.Remove
		}
	}
	if ro.workload.client == nil && len(toSend) > 0 && (!c.ownOnly(toSend) || !c.boundExempt(victims)) {
		// Before a call that removes due workers, the first or one repeated for victims IBM did not take, they are checked
		// against the due list and the availability bound (victimsStillWanted, narrowAfterCall), and neither can be read
		// without the workload cluster: the due list needs the Nodes' creation times, the bound their Ready conditions.
		// Read as "not wanted", the removal went back to Surging or left the victims out, neither of which can uncordon
		// without the workload cluster; read as wanted, a drain that timed out let the call go out unchecked. So the cycle
		// keeps its choice, its cordons and the token, and makes no IBM call until the workload cluster is connected, as
		// the in-place path does (holdForNodeDate, holdForNarrowing). The workload cluster's Nodes being unreachable, no
		// other pool of the Cluster can drain meanwhile either. A call of the cycle's own workers alone needs the bound
		// unless the removal only gives back what the cycle added (boundExempt), so it waits the same way; without the
		// Nodes every worker would read as unavailable, and its removal as one that costs nothing.
		unread := fmt.Sprintf("can read neither whether %s %s still due nor whether removing %s keeps", listWorkers(toSend),
			verbFor(len(toSend), "is", "are"), verbFor(len(toSend), "it", "them"))
		if c.ownOnly(toSend) {
			unread = fmt.Sprintf("cannot read whether removing %s, the cycle's own, keeps", listWorkers(toSend))
		}
		return c.wait(ReasonWaitingForWorkloadCluster, fmt.Sprintf("the workload cluster is not connected, so CAPIBM "+
			"%s the available workers at or above the %d desired minus maxUnavailable %d; the cycle keeps its choice and "+
			"makes no IBM call until it is connected", unread, int64(c.record().BaseSizePerZone)*int64(len(c.zones)),
			c.strategy.MaxUnavailable), IntervalGuarded)
	}
	if outcome, narrowed := c.narrowAfterCall(ctx, runner, toSend); narrowed {
		return outcome
	}
	o, err := c.observation(ctx, runner, chosen)
	if err != nil {
		return Transient(err)
	}
	for range maxRolloutDecisions {
		d, err := DecideDisruptionStep(o)
		if err != nil {
			return Transient(err)
		}
		if d.Step != StepAcquireToken {
			return c.applyRemoval(ctx, runner, d)
		}
		status, err := c.token.Acquire(ctx)
		if err != nil {
			return Transient(err)
		}
		o.Token = status.State
		if o.Drain, err = runner.checkDrain(ctx, o); err != nil {
			return Transient(err)
		}
	}
	return Transient(errors.New("managed: the rolling update did not settle on a step (programming error)"))
}

// observation is what DecideDisruptionStep reads for the cycle's removal.
func (c *surgeCycle) observation(ctx context.Context, runner *removalRunner, chosen ChosenRemovalStep) (DisruptionObservation, error) {
	s, ro := c.s, c.ro
	disruption := s.Pool.Status.Disruption
	tokenStatus, err := c.token.Status(ctx)
	if err != nil {
		return DisruptionObservation{}, err
	}
	owners, err := runner.drainingPools(ctx, c.token, ro.workload.nodes)
	if err != nil {
		return DisruptionObservation{}, err
	}
	readyVictims := 0
	for _, id := range disruption.WorkerIDs {
		if w, listed := workerByID(ro.workers, id); listed && IsWorkerReady(w) {
			readyVictims++
		}
	}
	settledWorkers := c.settledCheckWorkers(disruption.WorkerIDs)
	check := func(skipSettleDelay bool) (DisruptionCheckResult, error) {
		pools := slices.Clone(s.clusterPools)
		for i := range pools {
			if pools[i].Name == s.Pool.Name {
				pools[i].Status.LastDisruptionTime = s.Pool.Status.LastDisruptionTime
			}
		}
		return CheckDisruption(DisruptionCheck{Operation: infrav1.WorkerDisruptionOperationSurge,
			Distribution: s.ControlPlane.Spec.Distribution, Now: c.now, Workers: settledWorkers, TransitionalSince: s.firstSeen,
			Pools: pools, RemovedReady: readyVictims, SkipSettleDelay: skipSettleDelay})
	}
	preCall, err := runner.preCallGate(check)
	if err != nil {
		return DisruptionObservation{}, err
	}
	sent := disruption.IBMRequestTime.Time
	settled := !sent.IsZero() && !c.now.Before(sent.Add(DisruptionSettleDelay))
	phase := disruption.Phase
	if phase == infrav1.WorkerDisruptionPhaseWaitingForRemoval && settled && len(chosen.Remove) > 0 {
		// IBM never took the call for some victims: back to the call for them (the scale-down's retakeUntaken).
		phase = infrav1.WorkerDisruptionPhaseWaitingForIBM
	}
	// The trigger: before the call, and once IBM's listing shows that IBM took none of the victims, they are wanted as
	// before a call (victimsStillWanted; with CallNotTaken a removal nobody wants is given up). Until the listing can show
	// what IBM took (DisruptionSettleDelay), and once it shows that IBM took some, the removal runs to its end: a victim
	// IBM did not take that is no longer wanted was left out before (narrowAfterCall), so the ones a repeated call sends
	// are wanted.
	triggerActive := true
	if sent.IsZero() || settled && len(chosen.Remove) == len(disruption.WorkerIDs) {
		triggerActive = c.victimsStillWanted()
	}
	o := DisruptionObservation{
		Operation:      infrav1.WorkerDisruptionOperationSurge,
		Phase:          phase,
		Now:            c.now,
		IBMRequestTime: sent,
		// A refusal is recorded only with its fixed message (refusalRecord), which nothing else writes.
		LastCallRefused:          !sent.IsZero() && runner.recordedRefusal() != "" && len(chosen.Remove) == len(disruption.WorkerIDs),
		CallNotTaken:             settled && len(chosen.Remove) == len(disruption.WorkerIDs),
		TriggerActive:            triggerActive,
		Token:                    tokenStatus.State,
		WorkloadClusterConnected: runner.drain != nil,
		Gates: DisruptionGates{ClusterStateAllows: runner.clusterStateCheck().Allowed, Disruption: DisruptionCheckResult{Allowed: true},
			OtherDrainOwners: owners},
		PreCallGate: preCall,
		IBM:         chosen.Progress,
	}
	o.Drain, err = runner.checkDrain(ctx, o)
	return o, err
}

// victimsStillWanted is the trigger of the cycle's removal before its IBM call: every victim is still due or the cycle's
// own, and removing them keeps the pool's available workers at or above the desired workers minus maxUnavailable, less
// the workers that never joined and that the CA rotation replaces anyway (SelectSurgeVictims' bound,
// surgeAvailabilityFloor, read from this listing). False sends the cycle back to where the victims were chosen
// (applyRemoval, StepAbort): to Surging, or, for the extra round of settleZonesAboveBase, to the resize back.
//
// The bound applies as the victims were chosen with it. A removal of the cycle's own workers only (a give-back, or the
// round for workers IBM added after the cycle's removal) was chosen under ownRemovalAllowed, and is checked with it
// here: without the bound while no worker the pool had before the cycle is gone, because such a removal only gives back
// what the cycle added. Checking the bound then would send a give-back back to Surging whenever a worker it does not
// remove is unavailable with maxUnavailable 0, where FollowSurgeCycle decides the same give-back again: a loop that
// keeps the Cluster's disruption token and the surge workers up until the broken worker recovers. Once a worker the
// pool had is gone (poolWorkerGone), the removal keeps the bound, or removes no available worker.
func (c *surgeCycle) victimsStillWanted() bool {
	victims := c.s.Pool.Status.Disruption.WorkerIDs
	for _, id := range victims {
		if !c.dueOrOwn(id) {
			return false
		}
	}
	if c.ownOnly(victims) {
		return c.ownRemovalAllowed(victims)
	}
	return c.boundHolds(victims)
}

// dueOrOwn reports whether worker id is due in this reconcile (the cycle's due list) or one of the cycle's own new
// workers: the only workers a cycle removes, so that a worker that is not due is never replaced.
//
// Parameters:
//   - id: the worker ID.
func (c *surgeCycle) dueOrOwn(id string) bool {
	return slices.ContainsFunc(c.due, func(p ReplacementPick) bool { return p.Worker.ID == id }) ||
		surgeWorkerOfCycle(id, c.record().NewestWorkerBefore)
}

// boundHolds reports whether removing victims keeps the pool's available workers at or above the desired workers
// minus maxUnavailable, less the workers that never joined and that the CA rotation replaces anyway
// (surgeAvailabilityFloor, SelectSurgeVictims' bound), read from this reconcile's listing: every live worker of the pool
// that is not a victim and is available counts. A victim IBM is already removing counts as gone, as it is.
//
// Parameters:
//   - victims: the removal's workers (status.disruption.workerIDs).
func (c *surgeCycle) boundHolds(victims []string) bool {
	ro, rec := c.ro, c.record()
	available := func(w kubernetesservice.Worker) bool { return workerAvailable(w, c.readySince, c.minReady, c.now) }
	stay := int64(0)
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && liveWorker(w) && !slices.Contains(victims, w.ID) && available(w) {
			stay++
		}
	}
	return stay >= surgeAvailabilityFloor(int64(rec.BaseSizePerZone), c.zones, c.strategy.MaxUnavailable, ro.workers, ro.pool.ID,
		ro.summary.ReplacedWithoutNode, available)
}

// poolWorkerGone reports whether a worker the pool had before the cycle is gone: a zone of the cycle holds fewer live
// workers that are not the cycle's own than the pool held in every zone when the cycle began (sizeBefore). That is the
// case once IBM took the removal of a due worker of the cycle (its zone then counts on the cycle's new worker in its
// place), and also after another actor removed or replaced a worker of the pool.
//
// Until then a removal of the cycle's own workers only gives back what the cycle added: the pool keeps every worker it
// had before the cycle, so the removal never leaves it with fewer available workers than it would hold without the
// cycle, and the availability bound does not apply to it (a give-back must not wait for a broken worker it does not
// remove; ownOnlyInput). Once a worker the pool had is gone, a new worker of the cycle stands in for it, and removing an
// available new worker anywhere in the pool takes the pool below the desired workers as surely as removing a due worker
// would, for example when the new worker in the zone of the removed one turned unavailable since. From then on every
// removal of the cycle keeps the bound (ownRemovalAllowed).
//
// It compares against the size the cycle began with, never against the base: a growth of the MachinePool folded into
// the cycle (FollowSurgeCycle's NewBase, or the resize back's raiseBase) raises the base above the workers the pool
// had, and compared against it every zone would read as one that lost a worker. A give-back after a fold would then keep
// the bound of the larger size and wait without end for a broken worker it does not remove, or for the failed new
// worker it gives back for. Without the cycle the MachinePool's growth would have added new workers to the same old
// ones, so the give-back after a fold, which keeps every old worker and the zone's best new ones (SelectSurgeVictims
// gives back the failed and unavailable ones first), leaves the pool no worse off than that growth would.
//
// It reads IBM's listing and the record only, so a cycle rebuilt from the surge-cycle annotation after clusterctl move,
// which carries the size before the cycle but neither its victims nor what IBM took, decides as the cycle before the
// move would.
func (c *surgeCycle) poolWorkerGone() bool {
	ro, rec := c.ro, c.record()
	before := make(map[string]int64, len(c.zones))
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && liveWorker(w) && slices.Contains(c.zones, w.Zone) &&
			!surgeWorkerOfCycle(w.ID, rec.NewestWorkerBefore) {
			before[w.Zone]++
		}
	}
	size := c.sizeBefore()
	for _, z := range c.zones {
		if before[z] < size {
			return true
		}
	}
	return false
}

// sizeBefore is the pool's size per zone when the cycle began (status.disruption.surge.sizePerZoneBefore), which every
// zone then held (PlanSurgeCycle starts a cycle only from a pool exactly at the MachinePool's size), or, for a cycle
// recorded without it, the base (baseSizePerZone): the safe side, since a base a fold raised only makes poolWorkerGone
// report true sooner, and every removal of the cycle then keeps the availability bound.
func (c *surgeCycle) sizeBefore() int64 {
	rec := c.record()
	if rec.SizePerZoneBefore > 0 {
		return int64(rec.SizePerZoneBefore)
	}
	return int64(rec.BaseSizePerZone)
}

// ownRemovalAllowed reports whether a removal of the cycle's own workers only (a give-back, the extra round of
// settleZonesAboveBase) may go now: always while no worker the pool had before the cycle is gone (poolWorkerGone), and
// otherwise only while it keeps the availability bound (boundHolds) or takes away no available worker, which costs the
// pool nothing (a stuck or failed new worker, or one IBM is still provisioning).
//
// Parameters:
//   - victims: the removal's workers, each the cycle's own.
func (c *surgeCycle) ownRemovalAllowed(victims []string) bool {
	return !c.poolWorkerGone() || c.boundHolds(victims) || !c.anyAvailable(victims)
}

// boundExempt reports whether a removal is exempt from the availability bound: it removes only the cycle's own workers,
// and no worker the pool had before the cycle is gone (poolWorkerGone), so it only gives back what the cycle added.
//
// Parameters:
//   - victims: the removal's workers (status.disruption.workerIDs).
func (c *surgeCycle) boundExempt(victims []string) bool {
	return c.ownOnly(victims) && !c.poolWorkerGone()
}

// anyAvailable reports whether one of ids is a live, available worker of the pool (workerAvailable): one whose removal
// lowers the pool's available workers.
//
// Parameters:
//   - ids: worker IDs.
func (c *surgeCycle) anyAvailable(ids []string) bool {
	for _, id := range ids {
		if w, listed := workerByID(c.ro.workers, id); listed && w.PoolID == c.ro.pool.ID && liveWorker(w) &&
			workerAvailable(w, c.readySince, c.minReady, c.now) {
			return true
		}
	}
	return false
}

// unavailableKept returns the pool's live workers in the cycle's zones that are not available and that a removal of
// victims keeps, sorted, except those of RolloutSummary.ReplacedWithoutNode, which the bound does not wait for: the
// workers a removal that the availability bound holds waits for, as SelectSurgeVictims names them when it blocks.
//
// Parameters:
//   - victims: the removal's workers.
func (c *surgeCycle) unavailableKept(victims []string) []string {
	ro := c.ro
	var ids []string
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && liveWorker(w) && slices.Contains(c.zones, w.Zone) && !slices.Contains(victims, w.ID) &&
			!slices.Contains(ro.summary.ReplacedWithoutNode, w.ID) && !workerAvailable(w, c.readySince, c.minReady, c.now) {
			ids = append(ids, w.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

// boundWaitMessage is the WorkersUpToDate message of a removal of the cycle's own workers that the availability bound
// holds once a worker the pool had before the cycle is gone (ownRemovalAllowed): what the removal would take, the
// bound, the workers it waits for, and the ways out. It is deterministic, so the reconciles of the wait write the same
// message.
//
// Parameters:
//   - what: the removal in words, for example "the rolling update cycle gives its new workers back, but a worker the
//     pool had before the cycle is gone".
//   - victims: the removal's workers.
//   - meanwhile: what the cycle does until the bound holds, for example "removes it by name".
func (c *surgeCycle) boundWaitMessage(what string, victims []string, meanwhile string) string {
	waiting := "too few workers of the pool are available"
	if ids := c.unavailableKept(victims); len(ids) > 0 {
		waiting = listWorkers(ids) + " " + verbFor(len(ids), "is", "are") + " not available"
	}
	return fmt.Sprintf("%s, and removing %s now would leave fewer available workers than the %d desired minus "+
		"maxUnavailable %d while %s; the cycle %s once enough workers are available; repair or replace a worker that stays "+
		"broken, or raise maxUnavailable", what, listWorkers(victims),
		int64(c.record().BaseSizePerZone)*int64(len(c.zones)), c.strategy.MaxUnavailable, waiting, meanwhile)
}

// narrowAfterCall leaves out of the cycle's removal the victims a repeated removeWorker would send that are no longer
// wanted, once IBM took the call for some victims but not for these (a 5xx, a 429 or a timeout on a later call of the
// send loop, or a restart between two calls; IBM's listing shows every removal it took DisruptionSettleDelay after the
// call, observed on IBM Cloud 2026-11-26). A removal by name cannot be undone, so the victims IBM took run to their end,
// but a victim IBM did not take is still in the pool as it was, and sending it again is a new decision that the rules
// of the first call apply to:
//   - it is the cycle's own new worker, or due in this reconcile; a worker that stopped being due since
//     (spec.rollout.after cleared or moved ahead on a Manual pool, the policy set back to Manual, rotateAfter removed) is
//     never replaced, as the in-place batch drops it (NarrowReplaceBatch);
//   - and the removal keeps the pool's available workers at or above the desired workers minus maxUnavailable
//     (boundHolds over every victim), unless it is exempt from the bound (boundExempt: a give-back that removes only
//     what the cycle added): a new worker of the cycle that turned unavailable since the first call (a Node NotReady,
//     health critical) must not let the repeated call take the pool below desired.
//
// An untaken victim that fails either rule is left out (leaveOut): every one that is not due any more, and, while the
// bound fails, every one that is not the cycle's own and every available one that is. Its Node is uncordoned (only
// CAPIBM's own changes; NodeUncordoned is emitted when a Node was uncordoned, a victim that never joined has none),
// status.disruption.workerIDs records the removal without it, and the reconcile requeues to decide the narrowed removal
// on a fresh listing. A new worker of the cycle that is not available stays in the removal and is sent again although
// the bound fails: its removal takes away no available worker, so it costs the pool nothing (as ownRemovalAllowed lets
// such a removal go), and the cycle would only have to give it back later.
//
// Leaving a victim out is safe: its zone then holds more than the base (the left-out worker and the cycle's new one, or,
// for one of the cycle's own, that worker itself), and once the removal ends the extra round of settleZonesAboveBase
// gives the cycle's own surplus there back by name, never a left-out worker that is not the cycle's own, and only within
// the bound, which the cycle keeps for every later removal once a worker the pool had is gone (poolWorkerGone),
// waiting meanwhile with WorkersNotReady and the Cluster's disruption token released; a left-out worker that is still
// due goes in a later cycle. An available new worker of the cycle is left out rather than kept cordoned until the bound
// holds: the bound counts it as available capacity, so its Node kept unschedulable by CAPIBM would leave the pool with
// fewer schedulable workers than the bound claims (with maxUnavailable 0, fewer than desired), and the Cluster's
// disruption token held, so that no other pool of the Cluster could remove a worker, for as long as another worker stays
// broken, also once IBM finished the removal it took. Uncordoned it serves the workload again, at the cost of a second
// drain when the extra round gives it back. The cycle runs one extra round only: a victim left out of that round itself
// keeps its zone above the base, and the cycle then holds for a person (settleZonesAboveBase, WaitingForPoolSize, the
// token released) rather than run another round, which could otherwise follow IBM's re-added workers without end.
//
// When IBM took none of the victims, nothing is narrowed here: the removal is then wanted or given up as a whole, as
// before the call (the observation's trigger, DecideDisruptionStep's CallNotTaken). It returns handled false when nothing
// was left out; the caller has held a call that needs the workload cluster while it is not connected (remove), so the
// Nodes can be uncordoned here.
//
// Parameters:
//   - ctx is the reconcile context.
//   - runner is the removal's runner, for the uncordon.
//   - untaken are the victims a call of this reconcile would send: after the call and DisruptionSettleDelay, the ones
//     IBM lists without a removal (PlanChosenRemoval's Remove); none before.
func (c *surgeCycle) narrowAfterCall(ctx context.Context, runner *removalRunner, untaken []string) (Outcome, bool) {
	disruption := &c.s.Pool.Status.Disruption
	victims := disruption.WorkerIDs
	if disruption.IBMRequestTime.IsZero() || len(untaken) == 0 || len(untaken) == len(victims) {
		return Outcome{}, false
	}
	bound := c.boundExempt(victims) || c.boundHolds(victims)
	var drop, notDue []string
	for _, id := range untaken {
		switch {
		case surgeWorkerOfCycle(id, c.record().NewestWorkerBefore):
			if !bound && c.anyAvailable([]string{id}) {
				drop = append(drop, id)
			}
		case !c.dueOrOwn(id):
			drop, notDue = append(drop, id), append(notDue, id)
		case !bound:
			drop = append(drop, id)
		}
	}
	if len(drop) == 0 {
		return Outcome{}, false
	}
	return c.leaveOut(ctx, runner, drop, notDue, bound), true
}

// leaveOut leaves the victims in drop out of the cycle's removal after a call IBM took only in part (narrowAfterCall):
// it uncordons their Nodes, records the removal without them, emits NodeUncordoned when a Node was uncordoned, and
// requeues with a WorkersUpToDate message that says why and what becomes of them: in the cycle's removal, a zone left
// above the base gives the cycle's own new worker back once the availability bound allows (settleZonesAboveBase's extra
// round); in that extra round itself (status.disruption.surge.extraRemovalRounds set), the cycle runs no further round,
// and the zone left above the base holds it for a person.
//
// Parameters:
//   - ctx is the reconcile context.
//   - runner is the removal's runner, for the uncordon.
//   - drop are the untaken victims to leave out: due workers, workers no longer due, and available new workers of the
//     cycle (only while the bound fails).
//   - notDue are those of drop that are no longer due; none is the cycle's own.
//   - bound is false when the availability bound fails, which leaves out every untaken victim that is not the cycle's
//     own and every available one that is.
func (c *surgeCycle) leaveOut(ctx context.Context, runner *removalRunner, drop, notDue []string, bound bool) Outcome {
	disruption := &c.s.Pool.Status.Disruption
	slices.Sort(drop)
	why := fmt.Sprintf("%s no longer due", listWorkers(notDue)+" "+verbFor(len(notDue), "is", "are"))
	if !bound {
		why = fmt.Sprintf("removing %s would leave fewer available workers than the %d desired minus maxUnavailable %d",
			verbFor(len(drop), "it", "them"), int64(c.record().BaseSizePerZone)*int64(len(c.zones)), c.strategy.MaxUnavailable)
		if len(notDue) > 0 {
			why = fmt.Sprintf("%s no longer due, and %s", listWorkers(notDue)+" "+verbFor(len(notDue), "is", "are"), why)
		}
	}
	reverted, outcome, held := runner.uncordon(ctx, c.ro.account, drop, disruption.Phase, false)
	if held {
		return outcome
	}
	kept := slices.DeleteFunc(slices.Clone(disruption.WorkerIDs), func(id string) bool { return slices.Contains(drop, id) })
	disruption.WorkerIDs = kept
	untaken := c.leftOutText(drop)
	if reverted > 0 {
		c.s.params.Recorder.Eventf(c.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: IBM did not take the removal of %s, and %s; the rolling update "+
				"cycle leaves %s out and goes on with %s", reverted, c.s.Pool.Spec.PoolName, untaken, why,
			verbFor(len(drop), "it", "them"), listWorkers(kept))
	}
	uncordoned := ""
	if reverted > 0 {
		uncordoned = ", with CAPIBM's cordon reverted,"
	}
	then := "a zone left above the base gives the cycle's own new worker back once the availability bound allows"
	if c.record().ExtraRemovalRounds > 0 {
		then = "this is the cycle's one removal round above the base, so a zone it leaves above the base holds the cycle " +
			"until the workers above the base are removed by name"
	}
	return c.wait(ReasonReplacingWorker, fmt.Sprintf("IBM did not take the removal of %s, and %s: the rolling update cycle "+
		"leaves %s out%s and goes on with %s; %s", untaken, why, verbFor(len(drop), "it", "them"), uncordoned,
		listWorkers(kept), then), IntervalDrainRetry)
}

// leftOutText names the victims a removal leaves out (leaveOut) for a message: their IDs (listWorkers), and which of
// them are the cycle's own new workers, so that a message never reads as if a worker the pool had were left out when
// only the cycle's own new worker was ("worker w5, the cycle's own new worker"; "workers w1, w8, of which worker w8 is
// the cycle's own"). It is deterministic.
//
// Parameters:
//   - drop: the sorted IDs of the left-out victims; at least one.
func (c *surgeCycle) leftOutText(drop []string) string {
	var own []string
	for _, id := range drop {
		if surgeWorkerOfCycle(id, c.record().NewestWorkerBefore) {
			own = append(own, id)
		}
	}
	text := listWorkers(drop)
	switch {
	case len(own) == 0:
		return text
	case len(own) == len(drop):
		return text + ", the cycle's own new " + verbFor(len(own), "worker", "workers")
	default:
		return fmt.Sprintf("%s, of which %s %s the cycle's own", text, listWorkers(own), verbFor(len(own), "is", "are"))
	}
}

// ownOnly reports whether every one of victims is the cycle's own worker (a give-back, or the extra round of
// settleZonesAboveBase): such a removal is chosen from IBM's listing alone, without the due list and without the
// availability bound (ownOnlyInput), which it keeps only once a worker the pool had before the cycle is gone
// (ownRemovalAllowed).
//
// Parameters:
//   - victims: the removal's workers (status.disruption.workerIDs).
func (c *surgeCycle) ownOnly(victims []string) bool {
	watermark := c.record().NewestWorkerBefore
	for _, id := range victims {
		if !surgeWorkerOfCycle(id, watermark) {
			return false
		}
	}
	return true
}

// settledCheckWorkers returns the workers whose changes hold the cycle's removal before its IBM call (CheckDisruption
// rule 1, the settled cluster): every worker of this listing, except the victims themselves for a removal of the
// cycle's own workers only (ownOnly: a give-back, or the extra round) once SurgeReadyDeadline has passed since the
// cycle's latest growth request. Such a removal takes away only workers the cycle added, so no capacity the cluster had
// waits for them, and IBM may keep one of them changing without end: it kept a worker whose subnet had no free address
// provision_pending for good, retrying about every 1.5 minutes, and never failed it, while it answered removeWorker of
// that worker with 204 and deleted it 46 seconds later (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1540); it
// took removeWorker of a provisioning worker too (observed on IBM Cloud 2026-11-26, eu-de, IKS 1.36). Waiting for such a
// victim would keep the give-back that the deadline started (SurgeWorkerStuck) from ever sending its removeWorker, with
// the Cluster's disruption token held and IBM's pool left grown, whenever another of its victims is Ready, which makes
// rule 1 apply (a give-back of a pool where only some zones' subnets are full). Before the deadline the victims are
// waited for as any worker: a worker IBM provisions normally finishes within minutes. Every other worker of the cluster
// still holds the removal while it changes.
//
// Parameters:
//   - victims: the removal's workers (status.disruption.workerIDs).
func (c *surgeCycle) settledCheckWorkers(victims []string) []kubernetesservice.Worker {
	if !c.ownOnly(victims) || c.now.Before(c.record().ResizeRequestTime.Add(SurgeReadyDeadline)) {
		return c.ro.workers
	}
	return slices.DeleteFunc(slices.Clone(c.ro.workers), func(w kubernetesservice.Worker) bool {
		return slices.Contains(victims, w.ID)
	})
}

// applyRemoval carries out the decision of the cycle's removal, with the outcome's reason in WorkersUpToDate's words
// (surgeReason): the shared machinery names a removal by name Resizing, which is WorkerPoolReady's.
func (c *surgeCycle) applyRemoval(ctx context.Context, runner *removalRunner, d DisruptionDecision) Outcome {
	outcome := c.applyRemovalStep(ctx, runner, d)
	if outcome.Kind == OutcomeNotDone {
		outcome.Reason = string(surgeReason(DisruptionReason(outcome.Reason)))
	}
	return outcome
}

// applyRemovalStep carries out one step of the cycle's removal (applyRemoval).
func (c *surgeCycle) applyRemovalStep(ctx context.Context, runner *removalRunner, d DisruptionDecision) Outcome {
	switch d.Step {
	case StepDrain:
		return runner.drainVictims(ctx, d)
	case StepWaitForVolumeDetach:
		if err := runner.announceTimeout(ctx); err != nil {
			return Transient(err)
		}
		runner.record(d.Phase)
		return runner.wait(d, IntervalDrainRetry)
	case StepHold:
		runner.record(d.Phase)
		return runner.wait(d, IntervalGuarded)
	case StepCallIBM:
		// The runner persists ibmRequestTime and lastDisruptionTime before the removals; the annotation goes with them.
		if err := c.s.syncSurgeAnnotation(); err != nil {
			return Transient(err)
		}
		return runner.callIBM(ctx, d)
	case StepWaitForIBM:
		runner.record(d.Phase)
		if hold, held := runner.refusalHold(d); held {
			return runner.wait(hold, IntervalGuarded)
		}
		return runner.wait(d, IntervalPoolTransition)
	case StepWaitForRemoval:
		runner.record(d.Phase)
		return runner.wait(d, IntervalPoolTransition)
	case StepComplete:
		return c.toResizeBack(ctx, true)
	case StepAbort:
		return c.backToSurging(ctx, runner, d)
	default:
		// StepHandOver and StepStop belong to a pool or Cluster deletion, which never reach the normal flow; the Gated
		// steps never apply (the phase is never empty).
		return Transient(fmt.Errorf("managed: step %s is not a step of a rolling update (programming error)", d.Step))
	}
}

// backToSurging carries out StepAbort of the cycle's removal before its IBM call: the victims are no longer all wanted
// (one is neither due nor the cycle's own, or the availability bound no longer holds), or IBM removed them out of band.
// It uncordons the victims IBM is not removing (below), keeps the token and goes back to where they were chosen: to
// Surging, or, for the extra round of settleZonesAboveBase (status.disruption.surge.extraRemovalRounds set by the
// round's start), to the resize back, which chooses the round again (settleZonesAboveBase) and records it only once it
// starts again. Surging would not do for the extra round: its zones were left short by the cycle's removal, which
// Surging takes for a growth IBM has not finished.
//
// A victim IBM is removing (splitBeingRemoved) is not uncordoned: its Node keeps CAPIBM's cordon, its drain-owner
// marker and its load-balancer exclusion until IBM deletes it, and the NodeUncordoned event names it. Before the
// cycle's IBM call IBM removes it without a CAPIBM call (a person's `ibmcloud ks worker rm` or `ibmcloud ks worker
// replace` of a victim the cycle drains, or IBM's autorecovery). DecideDisruptionStep holds the removal with every
// cordon only while IBM removes every victim (decideRemovedOutOfBand); when IBM removes only some, the removed one is
// no longer due (SummarizeRollout skips a worker IBM removes), so the removal's reason goes away and it comes here
// with the others. Uncordoned, that Node would take pods, which IBM's delete stops without eviction or
// PodDisruptionBudgets, and load-balancer traffic, until IBM deletes the machine. The cycle then chooses again in
// Surging from IBM's listing, which no longer counts that worker in its zone (the zone waits for IBM to fill it, or,
// with IBM's auto-rebalance off there, as after a removal by name, is read as having lost a worker and gives the
// cycle's new workers back); CheckDisruption rule 1 holds whatever it removes next until IBM has deleted the worker.
// The in-place path keeps such a victim in its batch for the same reason (NarrowReplaceBatch).
func (c *surgeCycle) backToSurging(ctx context.Context, runner *removalRunner, d DisruptionDecision) Outcome {
	s := c.s
	release, removing := splitBeingRemoved(runner.victims, c.ro.workers)
	reverted, outcome, held := runner.uncordon(ctx, c.ro.account, release, s.Pool.Status.Disruption.Phase, false)
	if held {
		return outcome
	}
	if reverted > 0 {
		s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: %s%s; the rolling update cycle chooses its workers again", reverted,
			s.Pool.Spec.PoolName, d.Message, beingRemovedNote(removing))
	}
	disruption := &s.Pool.Status.Disruption
	extraRound := disruption.Surge.ExtraRemovalRounds > 0
	disruption.Phase, disruption.WorkerIDs = infrav1.WorkerDisruptionPhaseSurging, nil
	disruption.DrainStartTime, disruption.VolumeDetachStartTime, disruption.IBMRequestTime = metav1.Time{}, metav1.Time{}, metav1.Time{}
	conditions.Set(s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDrainingCondition,
		Status: metav1.ConditionFalse, Reason: infrav1.IBMCloudManagedMachinePoolNotDrainingReason})
	if extraRound {
		disruption.Phase, disruption.Surge.ExtraRemovalRounds = infrav1.WorkerDisruptionPhaseWaitingForRemoval, 0
		return c.wait(ReasonSettlingPoolSize, "the cycle's own workers chosen above the base changed before IBM was asked "+
			"to remove them; choosing again", IntervalGuarded)
	}
	return c.wait(ReasonSurging, "the workers chosen for removal changed before IBM was asked to remove them; choosing again",
		IntervalGuarded)
}

// resizeBack is the cycle's final resize: once its victims are removed (or it had none left), the pool is resized to its
// base, which removes no worker (no zone holds more), refills zones the maxUnavailable extras left short, and turns IBM's
// auto-rebalance back on. A MachinePool that asks for more than the recorded base makes the resize go to its size
// instead (resizeBackTarget); the record's base is raised to it only in the reconcile that sends that resize, in the
// persist before the call, or once IBM's pool shows the size, never in a reconcile that waits: a base raised while the
// cycle waits would read on the next reconcile as a resize already sent, and waitForRefill would then wait for a size
// IBM was never asked for. A new size starts the count of requests again, so that it does not inherit the backoff of a
// size IBM's pool did not show. The resize waits DisruptionSettleDelay after the cycle's latest growth request and after
// the removal call (IBM's listing lags both: a resize below a size whose new workers IBM does not list yet would leave
// IBM to choose which worker goes). A request IBM's pool does not show is sent again with a doubling delay, 3, 6, 12, 24,
// 48, then every 60 minutes after the one before (SurgeRetryTime of status.disruption.surge.resizeBackRequests, counted
// from lastDisruptionTime, both persisted before the request), never before a 429's Retry-After
// (status.disruption.surge.rateLimitRetryTime), and IBM's answer to the latest, when it did not say whether IBM took it,
// stays on WorkersUpToDate (lastResizeError). After 1 + SurgeResizeResends such requests the cycle releases the
// Cluster's disruption token: the resize removes no worker, and holding the token while IBM fails kept every other
// pool's removals waiting without end. Once IBM's pool shows the size, the cycle waits for the re-created workers
// (WaitingForReplacement) or ends.
//
// Two states hold the resize back, so that it never removes a worker CAPIBM did not choose, whatever brought the cycle
// here (a completed removal, a Settle, or a cycle rebuilt from its annotation after clusterctl move, which knows neither
// its victims nor when it asked IBM to remove them):
//   - IBM still removes a worker of the pool (deleting, or a delete pending) without listing it deleted: whether IBM
//     counts such a worker in a resize is not known, so the resize waits until IBM lists it deleted, and then
//     DisruptionSettleDelay more (lastDisruptionTime moves with every reconcile that sees a removal in progress);
//   - a zone holds more than the base (settleZonesAboveBase): the resize never goes above the base for it, since the
//     normal scale-down would then remove a worker in its own order, one that is not due included.
//
// ctx is the reconcile context.
func (c *surgeCycle) resizeBack(ctx context.Context) Outcome {
	s, ro := c.s, c.ro
	rec := c.record()
	target := c.resizeBackTarget()
	// The requests sent for target so far: a new size starts the count again.
	sent := *rec
	if target != int64(rec.BaseSizePerZone) {
		sent.ResizeBackRequests, sent.LastResizeError = 0, ""
	}
	if removing := c.removingWorkers(); len(removing) > 0 {
		s.Pool.Status.LastDisruptionTime = metav1.NewTime(c.now)
		return c.wait(ReasonSettlingPoolSize, fmt.Sprintf("IBM is still removing %s of the pool; the cycle resizes the pool "+
			"back to %d workers per zone %d minutes after IBM lists them deleted, so that the resize never leaves IBM to "+
			"choose which worker goes", listWorkers(removing), target, int(DisruptionSettleDelay.Minutes())),
			IntervalPoolTransition)
	}
	if outcome, handled := c.settleZonesAboveBase(ctx, target); handled {
		return outcome
	}
	if ro.pool.SizePerZone == target {
		// IBM's pool shows the size: raising the base to it needs no call, and the annotation follows, so that neither
		// names a base below the size IBM's pool asks for.
		if err := c.raiseBase(target); err != nil {
			return Transient(err)
		}
		disruption := &s.Pool.Status.Disruption
		disruption.Phase = infrav1.WorkerDisruptionPhaseWaitingForReplacement
		return c.waitForRefill(ctx)
	}
	if ro.pool.AutoscaleEnabled {
		return c.finish(ctx)
	}
	state := s.ControlPlane.Status.State
	if !PoolMutationAllowed(state, PoolOperationShrink) || !PoolMutationAllowed(state, PoolOperationGrow) {
		return c.wait(ReasonWaitingForClusterState, clusterStateMessage(s.ControlPlane.Status.ClusterID, state)+
			"; the rolling update cycle resizes the pool back once it allows", IntervalGuarded)
	}
	interval := IntervalPoolTransition
	if sent.ResizeBackRequests > SurgeResizeResends {
		// IBM's pool has not shown the base after 1 + SurgeResizeResends requests. The resize removes no worker (no zone
		// holds more than the base, and IBM removes no worker of the pool), so the cycle keeps the Cluster's disruption
		// token no longer: another pool may remove workers while IBM fails here. The record and the annotation stay, and
		// the resize back goes on with its backoff.
		if err := c.token.Release(ctx); err != nil {
			return Transient(err)
		}
		interval = IntervalGuarded
	}
	called := s.Pool.Status.Disruption.IBMRequestTime.Time
	last := s.Pool.Status.LastDisruptionTime.Time
	notBefore := maxTime(SurgeRetryTime(sent.ResizeBackRequests, maxTime(maxTime(called, last), rec.ResizeRequestTime.Time)),
		rec.RateLimitRetryTime.Time)
	if c.now.Before(notBefore) {
		s.rolloutRecheckAt = notBefore
		return c.wait(ReasonSettlingPoolSize, ResizeBackWait(sent, target, notBefore), interval)
	}
	// The base is raised in the persist that precedes the resize to it, with a count of its own: a base raised in a
	// reconcile that only waits would read as a resize already sent.
	if err := c.raiseBase(target); err != nil {
		return Transient(err)
	}
	s.Pool.Status.LastDisruptionTime = metav1.NewTime(c.now)
	rec.ResizeBackRequests++
	c.report(ReasonSettlingPoolSize, fmt.Sprintf("the cycle's workers are removed; asking IBM for %d workers per zone, "+
		"its base, which no zone holds more than, so the resize removes no worker and turns auto-rebalance back on", target))
	if err := s.persistSurge(ctx); err != nil {
		return Transient(err)
	}
	clusterID := s.ControlPlane.Status.ClusterID
	err := ro.clients.kubernetes.ResizeWorkerPool(ctx, clusterID, s.InfraCluster.Spec.ResourceGroup.ID, ro.pool.ID, target)
	rec.RateLimitRetryTime = rateLimitRetryTime(err, c.now)
	if err == nil {
		rec.LastResizeError = ""
		return NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))
	}
	class := kubernetesservice.Classify(kubernetesservice.OpResizeWorkerPool, err)
	rec.LastResizeError = ""
	if resizeRetried(class) {
		rec.LastResizeError = unansweredText(err)
	}
	outcome := s.ibmProblemOn(func(reason, message string) { c.report(DisruptionReason(reason), message) }, ro.clients,
		kubernetesservice.OpResizeWorkerPool, fmt.Sprintf("resizing worker pool %s of IBM cluster %s back to %d workers per "+
			"zone", ro.pool.Name, clusterID, target), err)
	if resizeRetried(class) && class != kubernetesservice.ClassUnauthorized {
		// The same text as the reconciles until the next request write (the wait above), so IBM's answer stays on the
		// condition without churn; ibmProblemOn reports a rejected API key itself.
		c.report(ReasonSettlingPoolSize, ResizeBackWait(*rec, target, maxTime(SurgeRetryTime(rec.ResizeBackRequests, c.now),
			rec.RateLimitRetryTime.Time)))
	}
	return outcome
}

// resizeBackTarget is the size per zone the resize back asks for: the recorded base, or the MachinePool's desired
// workers per zone when they are more and no pool guard fails (a growth of the MachinePool during the removal or the
// refill, which the cycle applies in its own resize instead of leaving it to the normal growth after the cycle).
func (c *surgeCycle) resizeBackTarget() int64 {
	base := int64(c.record().BaseSizePerZone)
	if !c.guardBlocked && c.desired > base {
		return c.desired
	}
	return base
}

// raiseBase raises status.disruption.surge.baseSizePerZone to target when it is more, with the count of resize back
// requests and their lost answer started again (they were for the smaller size), and writes the surge-cycle annotation
// with it; the caller persists both (the reconcile's patch, or persistSurge before an IBM call). It returns the
// annotation's encoding error.
//
// Parameters:
//   - target: the size per zone IBM's pool shows or is about to be asked for.
func (c *surgeCycle) raiseBase(target int64) error {
	rec := c.record()
	if target <= int64(rec.BaseSizePerZone) {
		return nil
	}
	rec.BaseSizePerZone, rec.ResizeBackRequests, rec.LastResizeError = clampInt32(target), 0, ""
	return c.s.syncSurgeAnnotation()
}

// rateLimitRetryTime is status.disruption.surge.rateLimitRetryTime after a resize request answered with err at now: the
// time IBM's 429 lets the cycle send its next resize request (RateLimitBackoff: IBM's Retry-After, at least
// MinRateLimitBackoff), or the zero time for any other answer. The cycle's waits requeue sooner than a 429's backoff (the
// status write of the reconcile that got it triggers the next one), so the time is recorded, and both the growth sent
// again (FollowSurgeCycle) and the resize back wait for it.
//
// Parameters:
//   - err: the resize's error; nil for an answered request.
//   - now: when the answer came.
func rateLimitRetryTime(err error, now time.Time) metav1.Time {
	if err == nil || kubernetesservice.Classify(kubernetesservice.OpResizeWorkerPool, err) != kubernetesservice.ClassRateLimited {
		return metav1.Time{}
	}
	return metav1.NewTime(now.Add(kubernetesservice.RateLimitBackoff(err)))
}

// ResizeBackWait is WorkersUpToDate's message while a cycle waits to send its resize back to target workers per zone at
// at: before the first request, that the cycle's workers are removed and the resize removes no worker; after a request
// IBM's pool does not show, how many were sent, IBM's answer to the latest when it did not say whether IBM took it
// (status.disruption.surge.lastResizeError), when CAPIBM sends the next, and, after 1 + SurgeResizeResends requests,
// that the Cluster's disruption token is released. It is pure and deterministic, so the reconciles until the next
// request write the same message.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle (resizeBackRequests, lastResizeError).
//   - target: the size per zone the resize back asks for, the cycle's base.
//   - at: when CAPIBM sends the next request.
func ResizeBackWait(rec infrav1.SurgeCycleStatus, target int64, at time.Time) string {
	if rec.ResizeBackRequests == 0 {
		return fmt.Sprintf("the cycle's workers are removed; asking IBM for %d workers per zone, which removes no worker and "+
			"turns auto-rebalance back on, from %s", target, rfc3339(at))
	}
	message := fmt.Sprintf("IBM's pool does not show the resize back to %d workers per zone after %d %s", target,
		rec.ResizeBackRequests, verbFor(int(rec.ResizeBackRequests), "request", "requests"))
	if rec.LastResizeError != "" {
		message += fmt.Sprintf(", and IBM did not say whether it took the latest (%s)", rec.LastResizeError)
	}
	message += fmt.Sprintf("; CAPIBM sends it again at %s, which removes no worker", rfc3339(at))
	if rec.ResizeBackRequests > SurgeResizeResends {
		message += ", and has released the Cluster's disruption token meanwhile, so other pools may remove workers"
	}
	return message
}

// removingWorkers returns the pool's workers in the cycle's zones that IBM is removing (deleting, or a delete pending)
// and does not list as deleted yet, sorted.
func (c *surgeCycle) removingWorkers() []string {
	var removing []string
	for _, w := range c.ro.workers {
		if w.PoolID == c.ro.pool.ID && slices.Contains(c.zones, w.Zone) && WorkerBeingRemoved(w) &&
			w.ActualState != WorkerStateDeleted {
			removing = append(removing, w.ID)
		}
	}
	slices.Sort(removing)
	return removing
}

// settleZonesAboveBase handles zones that hold more live workers than the cycle's base once every victim is gone:
// workers IBM added after the cycle's removal (should removeWorker on OpenShift leave IBM's auto-rebalance on,
// SurgeSupported), a failed surge worker the give-back left to a person (removeWorkerTakesFailedWorkers false), or a
// worker another actor added. The resize back never goes above the base for them: the cycle would end with IBM's pool
// above the MachinePool's size, and the normal scale-down would then remove a worker in its own order, one that is not
// due included. Instead the cycle's own workers above the base are removed by name, in one round
// (status.disruption.surge.extraRemovalRounds), broken ones first, then newest first (SelectSurgeVictims); a zone whose
// excess that round cannot cover, that IBM fills again after it, or that the round leaves above the base because it left
// out a worker IBM did not take (narrowAfterCall), holds the cycle with the Cluster's disruption token released and the
// record and annotation kept: SurgeWorkerFailed while the excess is a failed surge worker removeWorker does not take,
// WaitingForPoolSize otherwise. The cycle goes on once every zone holds the base again. The round is
// recorded only once it has started (startRemoval: the token held and the victims recorded in phase Draining), so that
// a round the token or the uncordon of unchosen workers holds is not taken for one that ran. It returns handled false
// when no zone holds more than the base.
//
// A zone also holds more than the base when the cycle left out a victim IBM did not take (narrowAfterCall): the zone
// then keeps that worker and the cycle's new one, or, for a new worker of the cycle left out while the bound failed,
// that worker itself, uncordoned. The round gives the cycle's new one back, never a left-out worker that is not the
// cycle's own, and, since a worker the pool had before the cycle is gone by then, only within the availability bound
// (ownRemovalAllowed): while removing it would leave fewer available workers than the desired workers minus
// maxUnavailable, for example because the cycle's new worker in another zone turned unavailable, the round waits with
// WorkersNotReady, the token released and the worker serving the workload, and starts once the bound holds, draining
// it again. A worker the round itself leaves out keeps its zone above the base after the round, which then holds as
// WaitingForPoolSize like a zone IBM filled again: the one round is what keeps the cycle from following IBM's re-added
// workers without end, and the two cannot be told apart from IBM's listing.
//
// Parameters:
//   - ctx is the reconcile context.
//   - base is the size per zone the resize back asks for (resizeBackTarget): the recorded base, or a larger MachinePool
//     size the cycle resizes to, so that workers IBM added up to that size are not removed.
func (c *surgeCycle) settleZonesAboveBase(ctx context.Context, base int64) (Outcome, bool) {
	s, ro, rec := c.s, c.ro, c.record()
	live := poolLiveByZone(ro.workers, ro.pool.ID, c.zones)
	var above []string
	excess := int64(0)
	for _, z := range c.zones {
		if live[z] > base {
			above = append(above, fmt.Sprintf("%s (%d workers)", z, live[z]))
			excess += live[z] - base
		}
	}
	if len(above) == 0 {
		return Outcome{}, false
	}
	holds := verbFor(len(above), "holds", "hold")
	in := c.ownOnlyInput()
	in.BaseSizePerZone, in.MaxUnavailable = base, base*int64(len(c.zones))
	victims, err := SelectSurgeVictims(in)
	if err != nil {
		return Transient(fmt.Errorf("choosing the workers above the base of the rolling update of pool %s: %w",
			s.Pool.Spec.PoolName, err)), true
	}
	if rec.ExtraRemovalRounds == 0 && int64(len(victims.Victims)) == excess {
		if !c.ownRemovalAllowed(victims.Victims) {
			if err := c.token.Release(ctx); err != nil {
				return Transient(err), true
			}
			return c.wait(ReasonWorkersNotReady, c.boundWaitMessage(fmt.Sprintf("%s %s more than the base of %d workers "+
				"after the cycle's removal, and a worker the pool had before the cycle is gone", listZones(above), holds, base),
				victims.Victims, "removes "+verbFor(len(victims.Victims), "it", "them")+" by name"), IntervalGuarded), true
		}
		c.report(ReasonSettlingPoolSize, fmt.Sprintf("%s %s more than the base of %d workers after the cycle's removal; "+
			"removing the cycle's %s by name instead of resizing the pool above its base", listZones(above), holds, base,
			listWorkers(victims.Victims)))
		return c.startRemoval(ctx, victims, true), true
	}
	if err := c.token.Release(ctx); err != nil {
		return Transient(err), true
	}
	clusterID := s.ControlPlane.Status.ClusterID
	if failed := c.unremovableFailed(); len(failed) > 0 && rec.ExtraRemovalRounds == 0 {
		return c.wait(ReasonSurgeWorkerFailed, fmt.Sprintf("the cycle's failed %s %s %s above the base; CAPIBM does not remove "+
			"a failed worker by name (removeWorker is not known to take one) and never resizes the pool above its base: remove "+
			"it with `ibmcloud ks worker rm --cluster %s --worker <worker ID>` (%s); the cycle resizes the pool back once IBM "+
			"lists it deleted", listWorkers(failed), verbFor(len(failed), "keeps", "keep"), listZones(above), clusterID,
			c.workerNotes(failed)), IntervalGuarded), true
	}
	if rec.ExtraRemovalRounds > 0 {
		return c.wait(ReasonWaitingForPoolSize, fmt.Sprintf("%s still %s more than the base of %d workers after the cycle's "+
			"one removal round above the base: IBM added workers there again, or did not take the round's removal of a "+
			"worker that the round then left out because too few workers were available to send it again; CAPIBM neither "+
			"resizes pool %s above its base nor runs another round: check IBM's pool (its auto-rebalance), drain the Nodes "+
			"of the workers above the base and remove those workers by name; the cycle resizes the pool back once every zone "+
			"holds %d workers", listZones(above), holds, base, ro.pool.Name, base), IntervalGuarded), true
	}
	return c.wait(ReasonWaitingForPoolSize, fmt.Sprintf("%s %s more than the base after the cycle's removal, not only with the cycle's "+
		"own workers; CAPIBM neither resizes pool %s above its base nor removes a worker it did not create: remove "+
		"the workers above the base by name; the cycle resizes the pool back once every zone holds %d workers",
		listZones(above), holds, ro.pool.Name, base), IntervalGuarded), true
}

// unremovableFailed returns the cycle's own live workers in a definitive failed state that the cycle leaves to a person
// while removeWorker is not known to take them (removeWorkerTakesFailedWorkers false), sorted; none otherwise.
func (c *surgeCycle) unremovableFailed() []string {
	if removeWorkerTakesFailedWorkers {
		return nil
	}
	var failed []string
	for _, w := range c.ro.workers {
		if w.PoolID == c.ro.pool.ID && liveWorker(w) && workerFailed(w) && surgeWorkerOfCycle(w.ID, c.record().NewestWorkerBefore) {
			failed = append(failed, w.ID)
		}
	}
	slices.Sort(failed)
	return failed
}

// maxTime returns the later of a and b.
func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// waitForRefill waits, once IBM's pool shows the resize back, until every zone holds the cycle's base of live workers
// again and every worker the cycle created is available, then ends the cycle. The cycle's workers are those newer than
// status.disruption.surge.newestWorkerBefore: its new workers and the ones IBM re-creates after the resize back for the
// workers the maxUnavailable extras removed. A worker of the pool the cycle did not create is not waited for: the cycle's
// work does not depend on it, the next cycle starts only once every worker that is not due is available (disruptionGate),
// and a due worker that broke is replaced by the next cycle, which waiting for it here would keep from ever starting.
//
// The wait is bounded, so that the cycle does not keep the Cluster's disruption token, and with it every other pool's
// removals and this pool's shrink, for as long as IBM leaves a zone short or a worker pending (IBM retries a worker that
// is not in a definitive failed state without end): ReplacementNotCreatedAfter after the cycle's latest IBM change
// (refillSince) a short zone is reported (ReplacementNotCreated), and SurgeReadyDeadline after it the cycle ends with
// the Warning event SurgeRefillIncomplete naming the zones and workers. The pool's next cycle then waits for them with
// its own gates (WaitingForPoolSize names a short zone, WorkersNotReady a worker that is not available).
//
// The refill is waited for only while IBM's pool asks for the base and the MachinePool asks for no more: a MachinePool
// that grew (the cycle then resizes to the new size at once), or IBM's pool at another size than the base (a resize to a
// raised base that IBM's pool does not show yet, or another actor's resize), goes back to resizeBack, which sends the
// size again with its backoff, so that the wait never reports the pool at a size IBM was not asked for. ctx is the
// reconcile context.
func (c *surgeCycle) waitForRefill(ctx context.Context) Outcome {
	ro := c.ro
	rec := c.record()
	if c.resizeBackTarget() != int64(rec.BaseSizePerZone) || ro.pool.SizePerZone != int64(rec.BaseSizePerZone) {
		return c.resizeBack(ctx)
	}
	base := int64(rec.BaseSizePerZone)
	live := poolLiveByZone(ro.workers, ro.pool.ID, c.zones)
	var short []string
	for _, z := range c.zones {
		if live[z] < base {
			short = append(short, fmt.Sprintf("%s (%d of %d workers)", z, live[z], base))
		}
	}
	var waiting []string
	for _, w := range ro.workers {
		if w.PoolID == ro.pool.ID && liveWorker(w) && surgeWorkerOfCycle(w.ID, rec.NewestWorkerBefore) &&
			!workerAvailable(w, c.readySince, c.minReady, c.now) {
			waiting = append(waiting, w.ID)
		}
	}
	if len(short) == 0 && len(waiting) == 0 {
		return c.finish(ctx)
	}
	slices.Sort(waiting)
	since := c.refillSince()
	if !c.now.Before(since.Add(SurgeReadyDeadline)) {
		return c.endRefillIncomplete(ctx, short, waiting)
	}
	c.s.rolloutRecheckAt = since.Add(SurgeReadyDeadline)
	if len(short) > 0 && !c.now.Before(since.Add(ReplacementNotCreatedAfter)) {
		return c.wait(ReasonReplacementNotCreated, fmt.Sprintf("IBM did not re-create the workers the cycle removed beyond "+
			"its new ones within %d minutes of the resize back to %d workers per zone (%s); check the zones' auto-rebalance "+
			"and capacity, and run `ibmcloud ks worker-pool rebalance` for this pool; the cycle ends at %s and releases the "+
			"Cluster's disruption token", int(ReplacementNotCreatedAfter.Minutes()), base, listZones(short),
			rfc3339(since.Add(SurgeReadyDeadline))), IntervalGuarded)
	}
	message := fmt.Sprintf("the pool is back at %d workers per zone; waiting for the cycle's %s to be deployed, healthy and "+
		"Ready for spec.template.spec.minReadySeconds", base, listWorkers(waiting))
	if len(waiting) == 0 {
		message = fmt.Sprintf("the pool is back at %d workers per zone; waiting for IBM to re-create the workers the cycle "+
			"removed beyond its new ones in %s", base, listZones(short))
	} else if ro.workload.client == nil {
		message += "; the workload cluster is not connected, so CAPIBM cannot read whether their Nodes are Ready"
	}
	return c.wait(ReasonWaitingForReplacement, message, IntervalPoolTransition)
}

// refillSince is when the cycle last changed IBM's pool: the later of its latest growth request
// (status.disruption.surge.resizeRequestTime) and lastDisruptionTime (its removal call or its resize back, persisted
// before either is sent). The bounds of the refill wait count from it. lastDisruptionTime alone would not do: when IBM's
// pool already showed the size, no resize back was sent, and lastDisruptionTime may still be a previous cycle's.
func (c *surgeCycle) refillSince() time.Time {
	return maxTime(c.record().ResizeRequestTime.Time, c.s.Pool.Status.LastDisruptionTime.Time)
}

// endRefillIncomplete ends a cycle whose refill IBM has not finished SurgeReadyDeadline after the cycle's latest IBM
// change: it clears the cycle and releases the Cluster's disruption token (end), and the Warning event
// SurgeRefillIncomplete, instead of SurgeCompleted, names what is missing. The cycle's work is done (its victims are
// removed and the pool is resized back); what is left is IBM's, and the pool's next cycle waits for it with its own
// gates.
//
// Parameters:
//   - ctx is the reconcile context.
//   - short describes the zones that hold fewer than the base ("zone (n of base workers)").
//   - waiting are the cycle's workers that are not available, sorted.
func (c *surgeCycle) endRefillIncomplete(ctx context.Context, short, waiting []string) Outcome {
	s := c.s
	var missing []string
	if len(short) > 0 {
		missing = append(missing, listZones(short)+" not refilled")
	}
	if len(waiting) > 0 {
		missing = append(missing, listWorkers(waiting)+" not deployed, healthy and Ready")
	}
	number := c.number()
	if err := c.end(ctx); err != nil {
		return Transient(err)
	}
	s.params.Recorder.Eventf(s.Pool, corev1.EventTypeWarning, EventSurgeRefillIncomplete, "rolling update cycle %d of pool %s "+
		"ends %d minutes after its last change of IBM's pool with %s; its workers are removed, the Cluster's disruption "+
		"token is released, and the next cycle starts only once IBM has refilled the zones and the workers are available",
		number, s.Pool.Spec.PoolName, int(SurgeReadyDeadline.Minutes()), strings.Join(missing, " and "))
	return c.reportAfterCycle()
}

// finish ends a cycle whose pool is back at its base: it clears status.disruption and the annotation, sets Draining
// False, emits SurgeCompleted, releases the token and reports what is left (the due workers it removed were counted
// when it left its removal, toResizeBack). ctx is the reconcile context.
func (c *surgeCycle) finish(ctx context.Context) Outcome {
	s, ro := c.s, c.ro
	base, number := c.record().BaseSizePerZone, c.number()
	if err := c.end(ctx); err != nil {
		return Transient(err)
	}
	s.params.Recorder.Eventf(s.Pool, corev1.EventTypeNormal, EventSurgeCompleted, "rolling update cycle %d of pool %s is "+
		"back at %d workers per zone; %d due workers left", number, s.Pool.Spec.PoolName, base, ro.summary.Due)
	return c.reportAfterCycle()
}

// reportAfterCycle reports WorkersUpToDate once a cycle ended: idle when nothing is due, else the progress, the cycles
// that removed due workers so far with the strategy they ran with, and that the next cycle, by its number, starts once
// the cluster has settled (RollingOut: "replaced 3 of 6; 1 rolling update cycle so far (maxSurge 1 per zone,
// maxUnavailable 0); cycle 2 starts once the cluster has settled").
func (c *surgeCycle) reportAfterCycle() Outcome {
	ro := c.ro
	if ro.summary.Due == 0 {
		ro.reportIdle()
		return Done()
	}
	completed := ptr.Deref(c.s.Pool.Status.Rollout.CompletedCycles, 0)
	ro.setUpToDate(metav1.ConditionFalse, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason,
		fmt.Sprintf("%s; %s so far (maxSurge %d per zone, maxUnavailable %d); cycle %d starts once the cluster has "+
			"settled", ro.progress(ro.summary.Replaced()), cyclesText(completed), c.strategy.MaxSurgePerZone,
			c.strategy.MaxUnavailable, completed+1))
	return NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)
}

// end clears the cycle: status.disruption and the surge-cycle annotation go, Draining is False, the token is released.
func (c *surgeCycle) end(ctx context.Context) error {
	s := c.s
	s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
	s.Pool.Status.Rollout.SurgeWorkers = ptr.To[int32](0)
	delete(s.Pool.Annotations, infrav1.SurgeCycleAnnotation)
	conditions.Set(s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDrainingCondition,
		Status: metav1.ConditionFalse, Reason: infrav1.IBMCloudManagedMachinePoolNotDrainingReason})
	return c.token.Release(ctx)
}

// settleSurge runs a surge cycle in flight on while a pool guard fails (reconcileGuardBlocked): the MachinePool has no
// valid size, so nothing new starts, but a cycle IBM took completes at its recorded base (it does not need the
// MachinePool's size), and one IBM has not taken is dropped (FollowSurgeCycle). Freezing it instead would keep the pool
// above its size, the Nodes of its victims cordoned and the Cluster's disruption token held until a human fixed the
// spec. WorkerPoolReady reports the guard all along; the cycle's outcome is returned while it runs, the guard's once it
// ended.
//
// The cycle runs with spec.rollout.strategy resolved against its recorded base (ResolveCycleStrategy), as it does while
// the guards pass: resolved against the 0 workers per zone a failing guard leaves, a percentage maxSurge would become 0,
// which gives a cycle in Surging its new workers back, and with both 0 maxUnavailable would become 1, which lets the
// removal take the pool below the desired workers although the owner set maxUnavailable 0.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - pool is the IBM pool.
//   - workers are every worker of the cluster from this reconcile's listing.
//   - guards is PoolGuards' answer; it is blocked.
func (s *MachinePoolScope) settleSurge(ctx context.Context, clients *poolClients, pool *kubernetesservice.WorkerPool,
	workers []kubernetesservice.Worker, guards PoolGuardResult) Outcome {
	input, err := s.newScaleDownInput(ctx, clients, pool, workers, max(guards.DesiredSizePerZone, 0))
	if err != nil {
		return Transient(err)
	}
	rollout, err := s.newWorkerRollout(ctx, input, true, 1)
	if err != nil {
		return Transient(err)
	}
	// The strategy as the spec says it, against the cycle's base. A value stored past CEL falls back to the defaults
	// (maxSurge 1, maxUnavailable 0): the cycle completes at its base and keeps the tightest availability bound, where the
	// normal path, which may start cycles, holds with RolloutInvalidConfiguration instead. A base below 1 falls back too
	// and fails FollowSurgeCycle's and SelectSurgeVictims' validation, which names it.
	strategy, err := ResolveCycleStrategy(s.Pool.Spec.Rollout.Strategy, s.Pool.Status.Disruption.Surge,
		len(scaleDownZones(pool, s.Pool)))
	if err != nil {
		strategy = ResolvedStrategy{MaxSurgePerZone: 1}
	}
	outcome := s.reconcileSurge(ctx, rollout, strategy, 0, true)
	guarded := s.guardOutcome(guards)
	if outcome.Kind == OutcomeTransient || s.Pool.Status.Disruption.Operation != "" {
		return outcome
	}
	return guarded
}

// surges reports whether this reconcile's rollout takes the surge path: the strategy surges and a worker is due.
//
// Parameters:
//   - strategy is spec.rollout.strategy resolved for the pool's size.
func (ro *workerRollout) surges(strategy ResolvedStrategy) bool {
	return strategy.Surges() && ro.summary.Due > 0
}
