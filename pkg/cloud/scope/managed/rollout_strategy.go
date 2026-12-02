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
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file is the planner of a pool's rolling update strategy (spec.rollout.strategy, Cluster API's MachineDeployment
// rollout strategy with maxSurge counted per zone): pure functions of IBM's listing, the Nodes' Ready times, the
// recorded cycle and the clock. The surge flow (machinepool_surge.go) gathers their inputs and carries out the one IBM
// call they name, as the scale-down does with PlanChosenRemoval. Which workers are due is never the strategy's: the
// classifier (ClassifyWorkerUpdate, SummarizeRollout's DueWorkers) decides it, and the strategy only decides how they
// are replaced.
//
// A surge cycle grows IBM's pool by s' workers in every zone (IBM sizes pools per zone, so a growth is uniform), waits
// until the new workers are available, then removes, per zone, as many workers as the zone holds above the cycle's base:
// due workers first, then the cycle's own new workers (broken ones first, then newest first), so that a zone without a
// due worker gives back its own new worker and a worker that is not due is never replaced (Manual stays manual). Up to
// maxUnavailable more due workers may go across the pool. One availability bound covers every removal, as Deployment's
// does: the available workers that stay never fall below the desired workers minus maxUnavailable.

const (
	// MaxPoolWorkers is the most workers spec.providerIDList can list (its MaxItems). It lists every worker IBM does not
	// list as deleted, a surge cycle's new workers too, so a cycle never grows the pool past it, neither when it starts
	// (PlanSurgeCycle) nor when it folds a growth of the MachinePool in (foldSurge): a longer list would fail every patch
	// of the pool, the persists before each IBM call included, and wedge the cycle with the pool grown.
	MaxPoolWorkers = 500

	// SurgeReadyDeadline bounds how long a surge cycle waits for the workers IBM adds: a cycle whose new worker is not
	// available, or one of whose zones has not got its new worker at all, that long after the resize was sent, while
	// none of them failed, gives its workers back and backs off (SurgeWorkerStuck). It bounds the wait after the resize
	// back as well: a cycle whose zones IBM has not refilled, or whose re-created workers are not available, that long
	// after its last change of IBM's pool ends (SurgeRefillIncomplete). CAPIBM's choice, not an IBM fact: IBM retries a
	// worker that is not in a definitive failed state without end (confirmed by the IKS API team, 2026-11-23), so CAPIBM
	// bounds its own wait, which otherwise kept the Cluster's disruption token, and with it every other pool's removals,
	// for as long as IBM kept the worker pending. A growth took about 4.3 minutes when observed; observed on
	// IBM Cloud 2026-11-29 (eu-de): IBM listed the new workers of a resize within 1.1 seconds of its 202, in every zone
	// at once, and they were deployed after 3 min 39 s to 3 min 56 s and Ready after at most 4 min 12 s (IKS
	// 1.36.5_1540, cx2.2x4, three zones), Ready after 6 min 36 s on ROKS (4.21, bx2.4x16), and 4.2 minutes during a CA
	// rotation. The deadline is what ends a growth IBM cannot fulfil: a resize beyond the free addresses of a zone's
	// subnet is accepted (202), and IBM keeps the new worker provision_pending and retries it about every 92 seconds
	// without ever failing it (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1540: 21 attempts in 30 minutes), so
	// such a cycle ends here with SurgeWorkerStuck, never with SurgeRefused or SurgeWorkerFailed. 60 minutes equals
	// WorkerStuckAfter and is about 14 times the observed growth. The deadline counts from the latest growth request, and
	// SurgeResizeResends bounds those requests, so a growth IBM never shows ends the cycle instead of moving the deadline
	// with every request.
	SurgeReadyDeadline = 60 * time.Minute

	// SurgeResizeResends bounds how often a surge cycle sends a resize again. A growth IBM's pool does not show
	// DisruptionSettleDelay after the request, whether IBM's answer was lost (a timeout, a server error, a rate limit or
	// a status no classifier row names, for example a 409) or IBM accepted it, is sent again with the same absolute size
	// at most this many times (status.disruption.surge.resizeRequests), never before a 429's Retry-After
	// (status.disruption.surge.rateLimitRetryTime). When IBM's pool still shows no sign of the growth
	// DisruptionSettleDelay after the last, the cycle ends with the SurgeRefused hold, whose message carries IBM's latest
	// answer (status.disruption.surge.lastResizeError) and whose backoff (3, 6, 12, 24, 48, then every 60 minutes) spaces
	// the next cycles, as for any growth IBM refuses, whatever its code. Without the bound, a growth IBM never took kept
	// the Cluster's disruption token, and with it every other pool's removals, for as long as IBM kept failing, and each
	// request moved the time SurgeReadyDeadline counts from. The resize back, which cannot be dropped (IBM's pool is
	// grown), keeps its record instead: once it has sent 1 + SurgeResizeResends requests IBM's pool does not show, it
	// releases the token (it removes no worker) and goes on sending with the same backoff
	// (status.disruption.surge.resizeBackRequests). CAPIBM's choice, not an IBM fact: four requests over about 12
	// minutes ride out a short IBM incident, and an absolute size sent again changes nothing at IBM that the first
	// request would not have.
	SurgeResizeResends = 3

	// surgeRetryMax caps the backoff of a held surge (SurgeRetryTime): a refused or failed growth costs at most one IBM
	// call an hour once it persists, as VersionUpdateResendAfter does for a refused control plane update.
	surgeRetryMax = time.Hour

	// maxHoldMessage bounds status.rollout.surgeHold.message (its MaxLength).
	maxHoldMessage = 512
)

// Reasons of a surge cycle, on WorkersUpToDate.
const (
	// ReasonSurging surfaces while a surge cycle waits for the workers IBM adds.
	ReasonSurging DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgingReason
	// ReasonSurgeRefused surfaces while IBM's refusal of the growth holds the surge path.
	ReasonSurgeRefused DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeRefusedReason
	// ReasonSurgeWorkerFailed surfaces while a failed surge worker holds the surge path.
	ReasonSurgeWorkerFailed DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerFailedReason
	// ReasonSurgeWorkerStuck surfaces while a surge worker IBM did not finish holds the surge path.
	ReasonSurgeWorkerStuck DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeWorkerStuckReason
	// ReasonSurgeNotApplied surfaces while surge workers on another version or operating system hold the surge path.
	ReasonSurgeNotApplied DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotAppliedReason
	// ReasonSurgeNotSupported surfaces while SurgeSupported is false and maxSurge resolves above 0.
	ReasonSurgeNotSupported DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeNotSupportedReason
	// ReasonSurgeExceedsPoolLimit surfaces while not even one surge worker per zone fits MaxPoolWorkers.
	ReasonSurgeExceedsPoolLimit DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgeExceedsPoolLimitReason
	// ReasonWaitingForPoolSize surfaces while IBM's pool is not at the size a surge cycle expects.
	ReasonWaitingForPoolSize DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForPoolSizeReason
	// ReasonSettlingPoolSize surfaces while a surge cycle resizes the pool back to its base.
	ReasonSettlingPoolSize DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSettlingPoolSizeReason
	// ReasonRolloutInvalidConfiguration surfaces while the rollout cannot be planned from the object.
	ReasonRolloutInvalidConfiguration DisruptionReason = infrav1.IBMCloudManagedMachinePoolWorkersUpToDateInvalidConfigurationReason
)

// percentPattern is the percentage form CEL accepts for maxSurge and maxUnavailable: Deployment's IsValidPercent bounded
// to three digits.
var percentPattern = regexp.MustCompile(`^[0-9]{1,3}%$`)

// ResolvedStrategy is spec.rollout.strategy resolved for the pool's desired size.
type ResolvedStrategy struct {
	// MaxSurgePerZone is s: maxSurge resolved against the desired workers per zone, rounded up; 0 selects the in-place
	// path.
	MaxSurgePerZone int64

	// MaxUnavailable is u: maxUnavailable resolved against the desired workers of the pool, rounded down, raised to 1
	// when it and MaxSurgePerZone are both 0.
	MaxUnavailable int64

	// UnavailableRaised is true when Deployment's rule raised MaxUnavailable from 0 to 1.
	UnavailableRaised bool
}

// Surges reports whether the strategy takes the surge path.
func (r ResolvedStrategy) Surges() bool {
	return r.MaxSurgePerZone > 0
}

// ResolveRolloutStrategy applies MachineDeployment's defaults (type RollingUpdate, maxSurge 1, maxUnavailable 0) and
// Deployment's rounding and both-zero rule. maxSurge rounds up against the desired workers per zone, maxUnavailable down
// against the desired workers of the pool, with intstr.GetScaledValueFromIntOrPercent, the function Deployment and
// MachineDeployment resolve their fenceposts with. When both resolve to 0, maxUnavailable becomes 1 ("on the theory
// that surge might not work due to quota", Kubernetes' own comment in ResolveFenceposts). It is pure.
//
// Parameters:
//   - strategy: spec.rollout.strategy; the zero value is the defaults.
//   - sizePerZone: the MachinePool's desired workers per zone (DesiredSizePerZone); not negative. A surge cycle in
//     flight resolves against its base instead (ResolveCycleStrategy).
//   - zones: the pool's zones (scaleDownZones); at least 1.
//
// It returns an error naming the field when type is neither "" nor RollingUpdate, a value is neither a non-negative
// integer up to 500 nor a percentage, maxUnavailable is above 100%, sizePerZone is negative or zones below 1. CEL already
// rejects every such value; the checks defend against an object stored past CEL (a CRD downgrade) and keep the function
// total.
func ResolveRolloutStrategy(strategy infrav1.PoolRolloutStrategy, sizePerZone int64, zones int) (ResolvedStrategy, error) {
	switch {
	case strategy.Type != "" && strategy.Type != infrav1.PoolRolloutStrategyTypeRollingUpdate:
		return ResolvedStrategy{}, fmt.Errorf("spec.rollout.strategy.type is %q; want %q (also when omitted)", strategy.Type,
			infrav1.PoolRolloutStrategyTypeRollingUpdate)
	case sizePerZone < 0:
		return ResolvedStrategy{}, fmt.Errorf("the desired workers per zone are %d; want 0 or more", sizePerZone)
	case zones < 1:
		return ResolvedStrategy{}, fmt.Errorf("the pool has %d zones; want at least 1", zones)
	}
	maxSurge, maxUnavailable := intstr.FromInt32(1), intstr.FromInt32(0)
	if v := strategy.RollingUpdate.MaxSurge; v != nil {
		maxSurge = *v
	}
	if v := strategy.RollingUpdate.MaxUnavailable; v != nil {
		maxUnavailable = *v
	}
	s, err := scaledStrategyValue("maxSurge", maxSurge, sizePerZone, true, 999)
	if err != nil {
		return ResolvedStrategy{}, err
	}
	u, err := scaledStrategyValue("maxUnavailable", maxUnavailable, sizePerZone*int64(zones), false, 100)
	if err != nil {
		return ResolvedStrategy{}, err
	}
	resolved := ResolvedStrategy{MaxSurgePerZone: s, MaxUnavailable: u}
	if s == 0 && u == 0 {
		resolved.MaxUnavailable, resolved.UnavailableRaised = 1, true
	}
	return resolved, nil
}

// ResolveCycleStrategy resolves spec.rollout.strategy for a surge cycle in flight: against the workers per zone the
// cycle returns the pool to (status.disruption.surge.baseSizePerZone), never against the MachinePool's size now. A
// cycle's arithmetic is Deployment's at the size it holds: it adds maxSurge workers per zone to its base, and its
// availability bound is the base's desired workers minus maxUnavailable, so a percentage must mean for the whole cycle
// what it means for that base. Resolved against the MachinePool's size instead, a pool guard that fails mid-cycle (no
// valid size, so 0 workers per zone) would turn a percentage maxSurge into 0, which gives the cycle's new workers back
// instead of letting it complete at its base, and, with maxUnavailable resolved to 0 too, raise maxUnavailable to 1
// (Deployment's both-zero rule), which lets the removal take the pool below the desired workers although the owner set
// maxUnavailable 0; a MachinePool that grows during the removal would loosen the bound beyond the owner's percentage of
// the workers the pool holds. A growth folded into the cycle raises the base, and the percentages follow it. The owner's
// values themselves are read on every reconcile (spec.rollout.strategy is mutable); only what a percentage is of
// belongs to the cycle. It is pure.
//
// Parameters:
//   - strategy: spec.rollout.strategy; the zero value is the defaults.
//   - record: status.disruption.surge of the cycle in flight; its base is at least 1.
//   - zones: the pool's zones (scaleDownZones); at least 1.
//
// It returns ResolveRolloutStrategy's errors, and one naming status.disruption.surge.baseSizePerZone when the base is
// below 1, which neither the API (Minimum=1) nor ParseSurgeAnnotation accepts, so such a record was not written by a
// cycle.
func ResolveCycleStrategy(strategy infrav1.PoolRolloutStrategy, record infrav1.SurgeCycleStatus, zones int) (ResolvedStrategy, error) {
	if record.BaseSizePerZone < 1 {
		return ResolvedStrategy{}, fmt.Errorf("status.disruption.surge.baseSizePerZone is %d; a surge cycle records a base "+
			"of at least 1", record.BaseSizePerZone)
	}
	return ResolveRolloutStrategy(strategy, int64(record.BaseSizePerZone), zones)
}

// scaledStrategyValue validates one int-or-string of the strategy and scales it against total.
//
// Parameters:
//   - field: the field's name for the error, maxSurge or maxUnavailable.
//   - value: the value.
//   - total: what a percentage is of.
//   - roundUp: whether a percentage rounds up (maxSurge) or down (maxUnavailable).
//   - maxPercent: the largest percentage accepted.
func scaledStrategyValue(field string, value intstr.IntOrString, total int64, roundUp bool, maxPercent int) (int64, error) {
	rule := fmt.Sprintf("an integer from 0 to %d or a percentage from 0%% to %d%%", MaxPoolWorkers, maxPercent)
	if value.Type == intstr.Int {
		if value.IntVal < 0 || value.IntVal > MaxPoolWorkers {
			return 0, fmt.Errorf("spec.rollout.strategy.rollingUpdate.%s is %d; want %s", field, value.IntVal, rule)
		}
		return int64(value.IntVal), nil
	}
	if !percentPattern.MatchString(value.StrVal) {
		return 0, fmt.Errorf("spec.rollout.strategy.rollingUpdate.%s is %q; want %s", field, value.StrVal, rule)
	}
	if percent, _ := strconv.Atoi(strings.TrimSuffix(value.StrVal, "%")); percent > maxPercent {
		return 0, fmt.Errorf("spec.rollout.strategy.rollingUpdate.%s is %q; want %s", field, value.StrVal, rule)
	}
	scaled, err := intstr.GetScaledValueFromIntOrPercent(&value, int(total), roundUp)
	if err != nil {
		return 0, fmt.Errorf("spec.rollout.strategy.rollingUpdate.%s: %w", field, err)
	}
	return int64(scaled), nil
}

// surgeInputs is what SurgeInputsHash hashes: the owner's rollout inputs with the defaults resolved, so that an omitted
// field and its default hash alike. Its field order is the encoding's (surgeInputs.encode), so it must only ever grow
// at the end.
type surgeInputs struct {
	After           string
	Type            string
	MaxSurge        string
	MaxUnavailable  string
	Policy          string
	OperatingSystem string
}

// encode returns the inputs as one string: the fields in order, each preceded by its name and followed by a NUL, which
// no field holds (RFC 3339 times, enum values, int-or-string values and IBM's operating system names), so two different
// sets of inputs never encode alike.
func (in surgeInputs) encode() []byte {
	var b strings.Builder
	for _, field := range [][2]string{{"after", in.After}, {"type", in.Type}, {"maxSurge", in.MaxSurge},
		{"maxUnavailable", in.MaxUnavailable}, {"policy", in.Policy}, {"operatingSystem", in.OperatingSystem}} {
		b.WriteString(field[0] + "=" + field[1] + "\x00")
	}
	return []byte(b.String())
}

// SurgeInputsHash returns the lower-case hex SHA-256 of the owner's rollout inputs: spec.rollout (after and strategy),
// spec.workerUpdates.policy and spec.operatingSystem, with the defaults resolved. A surge hold keyed on it ends at once
// when the owner changes one of them, and never because of CAPIBM's own writes: metadata.generation would not do,
// because CAPIBM bumps it whenever it rewrites spec.providerIDList, which every surge and every give-back does, so a hold
// keyed on it would end at once and let the pool grow, give back and grow again without backoff. MachinePool
// spec.replicas is left out on purpose: an autoscaler changes it at its own pace, and a refused growth (quota, subnet
// addresses) is rarely cured by another pool size. It is pure.
//
// Parameters:
//   - spec: the pool's spec.
func SurgeInputsHash(spec infrav1.IBMCloudManagedMachinePoolSpec) string {
	in := surgeInputs{Type: string(infrav1.PoolRolloutStrategyTypeRollingUpdate), MaxSurge: "1", MaxUnavailable: "0",
		Policy: string(infrav1.WorkerUpdatePolicyManual), OperatingSystem: spec.OperatingSystem}
	if !spec.Rollout.After.IsZero() {
		in.After = spec.Rollout.After.UTC().Format(time.RFC3339)
	}
	if t := spec.Rollout.Strategy.Type; t != "" {
		in.Type = string(t)
	}
	if v := spec.Rollout.Strategy.RollingUpdate.MaxSurge; v != nil {
		in.MaxSurge = v.String()
	}
	if v := spec.Rollout.Strategy.RollingUpdate.MaxUnavailable; v != nil {
		in.MaxUnavailable = v.String()
	}
	if p := spec.WorkerUpdates.Policy; p != "" {
		in.Policy = string(p)
	}
	sum := sha256.Sum256(in.encode())
	return hex.EncodeToString(sum[:])
}

// SurgeRetryTime returns when a held surge is tried again: lastAttempt + min(DisruptionSettleDelay x 2^(attempts-1),
// one hour), so 3, 6, 12, 24, 48, 60, 60 ... minutes. It is pure.
//
// Parameters:
//   - attempts: the consecutive surges that ended without completing; below 1 counts as 1.
//   - lastAttempt: when the latest of them ended.
func SurgeRetryTime(attempts int32, lastAttempt time.Time) time.Time {
	wait := DisruptionSettleDelay
	for i := int32(1); i < attempts && wait < surgeRetryMax; i++ {
		wait *= 2
	}
	return lastAttempt.Add(min(wait, surgeRetryMax))
}

// SurgeHeld reports whether status.rollout.surgeHold holds the surge path now. A hold ends when inputsHash differs from
// the hold's (the owner changed a rollout input), when nothing is due, when its retryTime has passed (SurgeRefused,
// SurgeWorkerFailed, SurgeWorkerStuck), or, for SurgeNotApplied, when IBM lists another newest worker version
// (targetWorkerVersion differs from the hold's version). It never reads metadata.generation (SurgeInputsHash). It is
// pure.
//
// Parameters:
//   - hold: status.rollout.surgeHold; the zero value holds nothing.
//   - inputsHash: SurgeInputsHash of the pool's spec now.
//   - targetWorkerVersion: status.targetWorkerVersion now ("" when IBM lists none).
//   - due: how many of the pool's workers are due now.
//   - now: the controller's clock reading.
func SurgeHeld(hold infrav1.PoolSurgeHold, inputsHash, targetWorkerVersion string, due int, now time.Time) bool {
	switch {
	case hold.Reason == "", hold.InputsHash != inputsHash, due == 0:
		return false
	case hold.Reason == infrav1.PoolSurgeHoldSurgeNotApplied:
		return hold.Version == targetWorkerVersion
	default:
		return now.Before(hold.RetryTime.Time)
	}
}

// NextSurgeHold returns the hold to record when a surge ends without completing: attempts is the hold's + 1 when the
// same inputs failed again (inputsHash equal), else 1; retryTime is SurgeRetryTime(attempts, now) except for
// SurgeNotApplied, which waits for another version or other inputs instead; message is the cause on one line of at most
// maxHoldMessage characters, which WorkersUpToDate repeats for as long as the hold lasts (IBM's answer is otherwise only
// in a Warning event, which expires after an hour, while a hold lasts up to an hour per attempt). It is pure.
//
// Parameters:
//   - hold: status.rollout.surgeHold as it is.
//   - reason: why the surge ended.
//   - inputsHash: SurgeInputsHash of the pool's spec now.
//   - version: status.targetWorkerVersion now (recorded for SurgeNotApplied).
//   - message: the cause in IBM's words (surgeRefusalAnswer, the workers' notes or the short zones); "" for none. It must
//     not carry IBM's incident ID, which changes with every call.
//   - now: the controller's clock reading.
func NextSurgeHold(hold infrav1.PoolSurgeHold, reason infrav1.PoolSurgeHoldReason, inputsHash, version, message string,
	now time.Time) infrav1.PoolSurgeHold {
	attempts := int32(1)
	if hold.Reason != "" && hold.InputsHash == inputsHash {
		attempts = hold.Attempts + 1
	}
	next := infrav1.PoolSurgeHold{Reason: reason, Attempts: attempts, InputsHash: inputsHash,
		Message: oneLine(message, maxHoldMessage)}
	next.LastAttemptTime.Time = now
	if reason == infrav1.PoolSurgeHoldSurgeNotApplied {
		next.Version = version
		return next
	}
	next.RetryTime.Time = SurgeRetryTime(attempts, now)
	return next
}

// SurgeCycleNumber returns the number of a surge cycle in flight within its rollout, which WorkersUpToDate's messages and
// the cycle's events name: status.disruption.surge.cycle, written when the cycle began, or, for a record without one (a
// cycle rebuilt from the surge-cycle annotation, which does not carry it), status.rollout.completedCycles + 1, which is
// what the cycle would have recorded with the counts it now reads. It is pure.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle in flight.
//   - completedCycles: status.rollout.completedCycles; nil counts 0.
func SurgeCycleNumber(rec infrav1.SurgeCycleStatus, completedCycles *int32) int32 {
	if rec.Cycle > 0 {
		return rec.Cycle
	}
	if completedCycles == nil || *completedCycles < 0 {
		return 1
	}
	return *completedCycles + 1
}

// RolloutBegins reports whether this reconcile begins a rollout of the pool, which restarts the counts of the latest
// rollout (status.rollout.removedWorkers and completedCycles): the reconcile finds due workers after the last count
// CAPIBM published was none (status.rollout.dueWorkers 0 or absent), and no operation of a rollout (a surge cycle or
// an in-place replacement, rolloutOperation) is in flight. A due count that stays above 0, or that rises while a cycle
// or a replacement is in flight, is the same rollout: a cycle in flight carries the number it recorded when it began,
// and a restart under it would leave that number above the restarted count.
//
// A scale-down or a pool deletion in flight does not hold the start back. Neither belongs to a rollout or counts
// anything in status.rollout, and publishRollout writes the due count during them as on any other reconcile: due
// workers that first appear while a scale-down drains (a fix pack under the Automatic policy, a CA rotation's cutoff, a
// new spec.rollout.after while a PodDisruptionBudget holds the drain) would otherwise publish a count above 0 that no
// later reconcile sees rise from 0, and the new rollout would inherit the counts of the one before and number its first
// cycle one above them.
//
// An empty due list never begins or ends a rollout: while the workload cluster is not connected and a due reason needs
// the Nodes' creation times the summary cannot date the workers and lists none, which says nothing about the rollout,
// and publishRollout keeps the last count then, so a rollout whose cycles a reconcile without the workload cluster
// interrupts goes on with its counts and its cycle numbers. Due workers such a summary does list (for a reason that
// needs no Node: a version under the Automatic policy) are due whatever the Nodes say, so they begin a rollout as a
// full count does. It is pure.
//
// Parameters:
//   - lastDue: status.rollout.dueWorkers as this reconcile found it, the last count CAPIBM published; nil when there
//     is none.
//   - due: this reconcile's due workers (RolloutSummary.Due); a lower bound while the counts are not known.
//   - inFlight: status.disruption.operation; "" while nothing is in flight.
func RolloutBegins(lastDue *int32, due int, inFlight infrav1.WorkerDisruptionOperation) bool {
	return due > 0 && !rolloutOperation(inFlight) && (lastDue == nil || *lastDue == 0)
}

// rolloutOperation reports whether a disruption operation belongs to a rollout of the pool's workers: a surge cycle or
// an in-place replacement. A scale-down and a pool deletion remove workers for the MachinePool's size or the pool's
// end, whether or not they are due. It is pure.
//
// Parameters:
//   - op: status.disruption.operation; "" while nothing is in flight.
func rolloutOperation(op infrav1.WorkerDisruptionOperation) bool {
	return op == infrav1.WorkerDisruptionOperationSurge || op == infrav1.WorkerDisruptionOperationReplace
}

// SurgeCycleProgress returns the "replaced k of n" of a rollout while a surge cycle is in flight, against the desired
// workers, not the grown pool: n is the cycle's base times its zones (status.disruption.surge.baseSizePerZone x zones),
// and k is n less the due workers that are not the cycle's own new workers. due is the rollout's due list
// (RolloutSummary.DueWorkers), which leaves out every worker IBM is removing, so a victim counts as replaced from IBM's
// first sign of its removal, as ReplaceProgress counts the in-place path's victim (RemovalProgress.Removing); the surge
// workers IBM adds never count as replaced ones, which the pool's listed workers (RolloutSummary.Replaced) would count
// during a cycle, and a zone the resize back still has to refill does not lower the count. k stays within 0 and n: a
// pool that lists more due workers than its base (a zone IBM grew beyond the record) reports 0. It is pure.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle in flight; its baseSizePerZone and newestWorkerBefore are read.
//   - zones: the number of the pool's zones (scaleDownZones); below 1 counts as 1.
//   - due: the rollout's due workers.
func SurgeCycleProgress(rec infrav1.SurgeCycleStatus, zones int, due []ReplacementPick) (replaced, desired int64) {
	desired = int64(max(rec.BaseSizePerZone, 0)) * int64(max(zones, 1))
	old := int64(0)
	for _, pick := range due {
		if rec.NewestWorkerBefore == "" || !surgeWorkerOfCycle(pick.Worker.ID, rec.NewestWorkerBefore) {
			old++
		}
	}
	return min(max(desired-old, 0), desired), desired
}

// compareWorkerIDs orders IBM worker IDs by age, oldest first. IBM documents that the IDs of VPC workers correlate with
// age (worker-pool-scaledown.md:35-42), and a pool's worker IDs share one prefix and end in a fixed-width hexadecimal
// counter ("kube-<cluster>-<prefix>-<pool>-0000015f", observed on IBM Cloud): two IDs with the same prefix compare by
// the counter's value, any others by their text (WorkerIDOrderIsAge). It is pure.
//
// Parameters:
//   - a, b: the worker IDs.
func compareWorkerIDs(a, b string) int {
	ia, ib := strings.LastIndex(a, "-"), strings.LastIndex(b, "-")
	if ia >= 0 && ib >= 0 && a[:ia] == b[:ib] {
		na, errA := strconv.ParseUint(a[ia+1:], 16, 64)
		nb, errB := strconv.ParseUint(b[ib+1:], 16, 64)
		if errA == nil && errB == nil {
			return cmp.Or(cmp.Compare(na, nb), strings.Compare(a, b))
		}
	}
	return strings.Compare(a, b)
}

// surgeWorkerOfCycle reports whether IBM created worker id after the cycle's watermark (the pool's newest worker when the
// cycle began), so that it is the cycle's own (WorkerIDOrderIsAge).
//
// Parameters:
//   - id: the worker ID.
//   - watermark: status.disruption.surge.newestWorkerBefore.
func surgeWorkerOfCycle(id, watermark string) bool {
	return WorkerIDOrderIsAge && compareWorkerIDs(id, watermark) > 0
}

// liveWorker reports whether w counts in a zone's size for a surge cycle: IBM does not list it as deleted and is not
// removing it.
//
// Parameters:
//   - w: the worker.
func liveWorker(w kubernetesservice.Worker) bool {
	return w.ActualState != WorkerStateDeleted && !WorkerBeingRemoved(w)
}

// workerAvailable reports whether a worker is available for a rolling update, Deployment's notion: IBM lists it
// deployed and healthy (IsWorkerReady), and its Node has been Ready for minReadySeconds.
//
// Parameters:
//   - w: the worker.
//   - readySince: when each worker's Node became Ready (nodeReadySince); a worker without an entry has no Ready Node.
//   - minReadySeconds: MachinePool spec.template.spec.minReadySeconds.
//   - now: the controller's clock reading.
func workerAvailable(w kubernetesservice.Worker, readySince map[string]time.Time, minReadySeconds int32, now time.Time) bool {
	since, ready := readySince[w.ID]
	return IsWorkerReady(w) && ready && !now.Before(since.Add(time.Duration(minReadySeconds)*time.Second))
}

// workerFailed reports whether IBM lists w in a definitive failed state, which IBM does not retry (TransitionalWorkerStates
// leaves them out). A health state is never a failure: a just-deployed ROKS worker was listed deployed with health
// critical for one poll (about 30 seconds) before normal (observed on IBM Cloud 2026-11-29, eu-de, ROKS 4.21,
// bx2.4x16), which workerAvailable waits out like any other worker that is not available yet.
func workerFailed(w kubernetesservice.Worker) bool {
	return w.ActualState == "provision_failed" || w.ActualState == ibmStateDeployFailed
}

// poolLiveByZone counts, per zone of zones, the pool's live workers (liveWorker).
//
// Parameters:
//   - workers: the listing.
//   - poolID: the pool.
//   - zones: the zones to count (scaleDownZones).
func poolLiveByZone(workers []kubernetesservice.Worker, poolID string, zones []string) map[string]int64 {
	counts := make(map[string]int64, len(zones))
	for _, z := range zones {
		counts[z] = 0
	}
	for _, w := range workers {
		if w.PoolID == poolID && liveWorker(w) {
			if _, known := counts[w.Zone]; known {
				counts[w.Zone]++
			}
		}
	}
	return counts
}

// validateSurgeZones returns an error when zones is empty or names a zone twice.
func validateSurgeZones(field string, zones []string) error {
	if len(zones) == 0 {
		return fmt.Errorf("%s is empty; pass the zones of IBM's pool and of spec.zones", field)
	}
	for i, z := range zones {
		if slices.Contains(zones[:i], z) {
			return fmt.Errorf("%s names zone %s twice; pass each zone once", field, z)
		}
	}
	return nil
}

// SurgeCycleInput is what PlanSurgeCycle reads.
type SurgeCycleInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker
	// Pool is IBM's pool: its size per zone and its zones with autobalanceEnabled. Required.
	Pool *kubernetesservice.WorkerPool
	// Zones are the pool's zones (scaleDownZones). Required, each once.
	Zones []string
	// Desired is the MachinePool's desired workers per zone (N). At least 1.
	Desired int64
	// Due are the pool's due workers in replacement order (RolloutSummary.DueWorkers).
	Due []ReplacementPick
	// Strategy is the resolved strategy; it must surge.
	Strategy ResolvedStrategy
}

// SurgeCyclePlan is PlanSurgeCycle's answer.
type SurgeCyclePlan struct {
	// Start is true when a cycle may start now; the flow's own gates (cluster state, disruption checks, token) still
	// apply.
	Start bool
	// Reason and Message say why not: WaitingForPoolSize (IBM's size, or a zone's worker count, differs from Desired),
	// AutoRebalanceDisabled (a zone of IBM's pool has it off) or SurgeExceedsPoolLimit; "" when Start or when nothing is
	// due.
	Reason  DisruptionReason
	Message string
	// SurgePerZone is s' = min(s, the most due workers of a zone, MaxPoolWorkers / zones - Desired); GrownSizePerZone is
	// Desired + SurgePerZone.
	SurgePerZone, GrownSizePerZone int64
	// PlannedVictims are the due workers the cycle would remove if nothing changes (per zone, the first s' due workers),
	// sorted: status.disruption.workerIDs while the cycle grows.
	PlannedVictims []string
	// NewestWorkerBefore is the pool's newest worker ID (compareWorkerIDs), deleted records included: every worker IBM
	// creates for the cycle has a higher one.
	NewestWorkerBefore string
}

// PlanSurgeCycle decides whether a surge cycle may start for the pool's due workers, and how big it is. A cycle starts
// only from a pool that is exactly at the MachinePool's size: IBM's size per zone equals Desired, every zone holds
// Desired live workers, and auto-rebalance is on in every zone of IBM's pool, so that the growth adds exactly
// SurgePerZone workers per zone and the zones' excess later says exactly which workers to give back. No zone needs more
// new workers than it has due workers, and IBM's growth is uniform, so the zone with the most due workers bounds the
// surge; so does MaxPoolWorkers. It is pure.
//
// Parameters:
//   - in: the observation; see SurgeCycleInput.
//
// It returns an error naming the field to fix when in is invalid.
func PlanSurgeCycle(in SurgeCycleInput) (SurgeCyclePlan, error) {
	switch {
	case in.Pool == nil || in.Pool.ID == "":
		return SurgeCyclePlan{}, errors.New("SurgeCycleInput.Pool is missing or has no ID; pass IBM's pool from this reconcile's listing")
	case in.Desired < 1:
		return SurgeCyclePlan{}, fmt.Errorf("SurgeCycleInput.Desired is %d; a pool with workers has at least 1 per zone", in.Desired)
	case !in.Strategy.Surges():
		return SurgeCyclePlan{}, errors.New("SurgeCycleInput.Strategy does not surge; the in-place path replaces its workers")
	}
	if err := validateSurgeZones("SurgeCycleInput.Zones", in.Zones); err != nil {
		return SurgeCyclePlan{}, err
	}
	if len(in.Due) == 0 {
		return SurgeCyclePlan{}, nil
	}
	plan := SurgeCyclePlan{NewestWorkerBefore: newestPoolWorker(in.Workers, in.Pool.ID)}
	if in.Pool.SizePerZone != in.Desired {
		plan.Reason, plan.Message = ReasonWaitingForPoolSize, fmt.Sprintf("a surge cycle starts once IBM's pool %s asks for "+
			"%d workers per zone, the MachinePool's size; it asks for %d", in.Pool.Name, in.Desired, in.Pool.SizePerZone)
		return plan, nil
	}
	live := poolLiveByZone(in.Workers, in.Pool.ID, in.Zones)
	for _, z := range in.Zones {
		if live[z] != in.Desired {
			plan.Reason, plan.Message = ReasonWaitingForPoolSize, fmt.Sprintf("a surge cycle starts once IBM's pool %s "+
				"holds %d workers in each zone; zone %s holds %d", in.Pool.Name, in.Desired, z, live[z])
			return plan, nil
		}
	}
	for _, z := range in.Pool.Zones {
		if !z.AutobalanceEnabled {
			plan.Reason, plan.Message = ReasonAutoRebalanceDisabled, fmt.Sprintf("IBM's auto-rebalance is off in zone %s of "+
				"pool %s, so a resize would not add a worker there; run `ibmcloud ks worker-pool rebalance` for the pool", z.ID,
				in.Pool.Name)
			return plan, nil
		}
	}
	dueByZone := map[string][]string{}
	mostDue := int64(0)
	for _, pick := range in.Due {
		dueByZone[pick.Worker.Zone] = append(dueByZone[pick.Worker.Zone], pick.Worker.ID)
		mostDue = max(mostDue, int64(len(dueByZone[pick.Worker.Zone])))
	}
	limit := MaxPoolWorkers/int64(len(in.Zones)) - in.Desired
	plan.SurgePerZone = min(in.Strategy.MaxSurgePerZone, mostDue, limit)
	if plan.SurgePerZone < 1 {
		plan.SurgePerZone = 0
		plan.Reason, plan.Message = ReasonSurgeExceedsPoolLimit, fmt.Sprintf("a surge cycle would make pool %s hold %d "+
			"workers, more than the %d spec.providerIDList can list; set spec.rollout.strategy.rollingUpdate.maxSurge: 0 "+
			"and maxUnavailable: 1 to replace in place, or make the pool smaller", in.Pool.Name,
			(in.Desired+1)*int64(len(in.Zones)), MaxPoolWorkers)
		return plan, nil
	}
	plan.Start, plan.GrownSizePerZone = true, in.Desired+plan.SurgePerZone
	for _, ids := range dueByZone {
		plan.PlannedVictims = append(plan.PlannedVictims, ids[:min(int64(len(ids)), plan.SurgePerZone)]...)
	}
	slices.Sort(plan.PlannedVictims)
	return plan, nil
}

// newestPoolWorker returns the newest ID (compareWorkerIDs) among the pool's listed workers, deleted ones included.
func newestPoolWorker(workers []kubernetesservice.Worker, poolID string) string {
	newest := ""
	for _, w := range workers {
		if w.PoolID == poolID && (newest == "" || compareWorkerIDs(w.ID, newest) > 0) {
			newest = w.ID
		}
	}
	return newest
}

// SurgeVictimsInput is what SelectSurgeVictims reads.
type SurgeVictimsInput struct {
	// Workers are every worker of the cluster from one ListWorkers call.
	Workers []kubernetesservice.Worker
	// PoolID is the IBM pool ID. Required.
	PoolID string
	// Zones are the pool's zones (scaleDownZones). Required, each once.
	Zones []string
	// BaseSizePerZone is status.disruption.surge.baseSizePerZone. At least 1.
	BaseSizePerZone int64
	// NewestWorkerBefore is status.disruption.surge.newestWorkerBefore. Required.
	NewestWorkerBefore string
	// Due are the pool's due workers now, in replacement order; nil for a give-back, which removes only the cycle's own
	// workers.
	Due []ReplacementPick
	// MaxUnavailable is u as the strategy resolves now: the victims are not chosen yet.
	MaxUnavailable int64
	// ReadySince, MinReadySeconds and Now judge "available" (workerAvailable) for the availability bound.
	ReadySince      map[string]time.Time
	MinReadySeconds int32
	Now             time.Time
	// Marked are the pool's workers whose Node carries this pool's drain-owner marker: a cycle rebuilt after a
	// clusterctl move, or one sent back to Surging after a drain. A marked worker that is due is preferred in its zone
	// (it is already drained), and so is a marked worker of the cycle's own, after the zone's failed and unavailable own
	// workers, whose removal costs the pool nothing; every other marked worker goes to Unchosen.
	Marked []string
	// ReplacedWithoutNode are the pool's due workers that never joined the cluster as a Node and that the control
	// plane's CA rotation counts and replaces anyway (RolloutSummary.ReplacedWithoutNode). They never held capacity,
	// so the availability bound does not count them among the workers the pool must keep available
	// (surgeAvailabilityFloor). Optional.
	ReplacedWithoutNode []string
}

// SurgeVictims is SelectSurgeVictims' answer.
type SurgeVictims struct {
	// Victims are every worker the cycle drains and removes, sorted; empty when nothing is left to remove (the cycle
	// then resizes back) or when Blocked.
	Victims []string
	// DueVictims are the due workers among them (each zone's excess and the extras), sorted.
	DueVictims []string
	// OwnSurplus are the cycle's own surge workers a zone gives back, sorted.
	OwnSurplus []string
	// Extras are the due workers removed beyond their zone's excess (maxUnavailable), sorted.
	Extras []string
	// Unchosen are marked workers that are not victims, sorted, a worker IBM is removing included (a removal whose status
	// was lost): the flow uncordons them, except such a worker, whose Node keeps its cordon until IBM deletes it
	// (surgeCycle.uncordon).
	Unchosen []string
	// Blocked is true when removing every zone's excess would take the pool's available workers below the desired
	// workers minus maxUnavailable (surgeAvailabilityFloor); Unavailable then names the workers that are not available,
	// sorted, except those of ReplacedWithoutNode, which the bound does not wait for.
	Blocked     bool
	Unavailable []string
}

// SelectSurgeVictims chooses the workers a surge cycle drains and removes once its new workers are available. Per zone
// the excess is the zone's live workers minus the base, and the zone gives up that many: its due workers first (marked
// ones, then unavailable ones, then in replacement order), then the cycle's own new workers (IDs above the watermark):
// failed ones first, then the other unavailable ones, then marked ones, then newest first. Then up to MaxUnavailable
// more due workers across the pool (Extras), unavailable ones first, then one zone at a time in turn. One availability
// bound covers the whole set, as Deployment's does (scaleDownOldReplicaSetsForRollingUpdate): the pool's available
// workers that are not victims must stay at or above BaseSizePerZone x zones - MaxUnavailable, less the workers of
// ReplacedWithoutNode that the pool holds, which never held capacity (surgeAvailabilityFloor). Extras are taken only
// while it holds; when every zone's excess alone breaks it (a worker that is not due became unavailable while the cycle
// waited), no victim is chosen (Blocked). An unavailable victim costs the bound nothing, which is why unavailable due
// workers go first, and why a zone that keeps some of the cycle's own workers (a growth of the MachinePool folded into
// the cycle, or the extra round for workers IBM added) gives back the broken ones: a give-back for a failed or stuck new
// worker then removes that worker instead of a healthy one, and never waits for it. A worker that is neither due nor
// the cycle's own is never a victim. It is pure.
//
// Parameters:
//   - in: the observation; see SurgeVictimsInput.
//
// It returns an error naming the field to fix when in is invalid.
func SelectSurgeVictims(in SurgeVictimsInput) (SurgeVictims, error) {
	if err := in.validate(); err != nil {
		return SurgeVictims{}, err
	}
	sel := newSurgeSelector(in)
	result := sel.takeExcess()
	floor := surgeAvailabilityFloor(in.BaseSizePerZone, in.Zones, in.MaxUnavailable, in.Workers, in.PoolID,
		in.ReplacedWithoutNode, sel.available)
	stay := sel.availableStaying()
	if stay < floor {
		return sel.blocked(), nil
	}
	for _, id := range surgeExtras(in, sel.chosen, sel.available) {
		w, _ := workerByID(in.Workers, id)
		if sel.available(w) {
			if stay-1 < floor {
				continue
			}
			stay--
		}
		sel.chosen[id] = true
		result.Extras = append(result.Extras, id)
		result.DueVictims = append(result.DueVictims, id)
	}
	for id := range sel.chosen {
		result.Victims = append(result.Victims, id)
	}
	for _, id := range in.Marked {
		if !sel.chosen[id] {
			result.Unchosen = append(result.Unchosen, id)
		}
	}
	for _, ids := range [][]string{result.Victims, result.DueVictims, result.OwnSurplus, result.Extras, result.Unchosen} {
		slices.Sort(ids)
	}
	return result, nil
}

// validate returns an error naming the first invalid field of in.
func (in SurgeVictimsInput) validate() error {
	switch {
	case in.PoolID == "":
		return errors.New("SurgeVictimsInput.PoolID is empty; pass status.poolID")
	case in.BaseSizePerZone < 1:
		return fmt.Errorf("SurgeVictimsInput.BaseSizePerZone is %d; pass the cycle's base", in.BaseSizePerZone)
	case in.NewestWorkerBefore == "":
		return errors.New("SurgeVictimsInput.NewestWorkerBefore is empty; pass the cycle's watermark")
	case in.MaxUnavailable < 0 || in.MinReadySeconds < 0:
		return fmt.Errorf("SurgeVictimsInput has MaxUnavailable %d and MinReadySeconds %d; neither may be negative",
			in.MaxUnavailable, in.MinReadySeconds)
	case in.Now.IsZero():
		return errors.New("SurgeVictimsInput.Now is not set; pass the controller clock's current time")
	}
	return validateSurgeZones("SurgeVictimsInput.Zones", in.Zones)
}

// surgeCandidate is a worker a zone may give up: a due worker or one of the cycle's own.
type surgeCandidate struct {
	w   kubernetesservice.Worker
	due bool
}

// surgeSelector holds what SelectSurgeVictims derives from its input.
type surgeSelector struct {
	in SurgeVictimsInput
	// dueRank is each due worker's place in the replacement order.
	dueRank map[string]int
	// live are the pool's live workers in the zones; byZone the candidates per zone.
	live   []kubernetesservice.Worker
	byZone map[string][]surgeCandidate
	// chosen are the victims so far.
	chosen map[string]bool
}

// newSurgeSelector derives the due ranks, the live workers and the candidates per zone.
func newSurgeSelector(in SurgeVictimsInput) *surgeSelector {
	sel := &surgeSelector{in: in, dueRank: map[string]int{}, byZone: map[string][]surgeCandidate{}, chosen: map[string]bool{}}
	for i, pick := range in.Due {
		sel.dueRank[pick.Worker.ID] = i
	}
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || !liveWorker(w) || !slices.Contains(in.Zones, w.Zone) {
			continue
		}
		sel.live = append(sel.live, w)
		_, due := sel.dueRank[w.ID]
		if due || surgeWorkerOfCycle(w.ID, in.NewestWorkerBefore) {
			sel.byZone[w.Zone] = append(sel.byZone[w.Zone], surgeCandidate{w: w, due: due})
		}
	}
	return sel
}

// available is workerAvailable for the selector's input.
func (sel *surgeSelector) available(w kubernetesservice.Worker) bool {
	return workerAvailable(w, sel.in.ReadySince, sel.in.MinReadySeconds, sel.in.Now)
}

// marked reports whether a worker's Node carries this pool's drain-owner marker.
func (sel *surgeSelector) marked(id string) bool {
	return slices.Contains(sel.in.Marked, id)
}

// order sorts a zone's candidates: due workers first (marked, then unavailable, then the replacement order), then the
// cycle's own (failed, then otherwise unavailable, then marked, then newest first). An own worker that is failed or not
// available goes before a marked one: its removal costs the pool nothing and needs no drain worth keeping, while the
// zone would otherwise keep a broken new worker in place of a working one (a failed worker stays failed; IBM does not
// recover it), and a marked worker the zone keeps is only uncordoned (Unchosen).
func (sel *surgeSelector) order(a, b surgeCandidate) int {
	if a.due != b.due {
		return compareBool(!a.due, !b.due)
	}
	if a.due {
		return cmp.Or(compareBool(!sel.marked(a.w.ID), !sel.marked(b.w.ID)), compareBool(sel.available(a.w), sel.available(b.w)),
			cmp.Compare(sel.dueRank[a.w.ID], sel.dueRank[b.w.ID]))
	}
	return cmp.Or(compareBool(!workerFailed(a.w), !workerFailed(b.w)), compareBool(sel.available(a.w), sel.available(b.w)),
		compareBool(!sel.marked(a.w.ID), !sel.marked(b.w.ID)), -compareWorkerIDs(a.w.ID, b.w.ID))
}

// takeExcess chooses, per zone, as many candidates as the zone holds live workers above the base.
func (sel *surgeSelector) takeExcess() SurgeVictims {
	result := SurgeVictims{}
	liveByZone := poolLiveByZone(sel.in.Workers, sel.in.PoolID, sel.in.Zones)
	for _, z := range sel.in.Zones {
		candidates := sel.byZone[z]
		slices.SortFunc(candidates, sel.order)
		excess := max(liveByZone[z]-sel.in.BaseSizePerZone, 0)
		for _, c := range candidates[:min(int64(len(candidates)), excess)] {
			sel.chosen[c.w.ID] = true
			if c.due {
				result.DueVictims = append(result.DueVictims, c.w.ID)
			} else {
				result.OwnSurplus = append(result.OwnSurplus, c.w.ID)
			}
		}
	}
	return result
}

// availableStaying counts the live, available workers that are not victims.
func (sel *surgeSelector) availableStaying() int64 {
	stay := int64(0)
	for _, w := range sel.live {
		if !sel.chosen[w.ID] && sel.available(w) {
			stay++
		}
	}
	return stay
}

// blocked is the answer when every zone's excess alone breaks the availability bound: no victim, the unavailable
// workers named (not those of ReplacedWithoutNode, which the bound does not wait for and the rollout replaces), every
// marked worker unchosen.
func (sel *surgeSelector) blocked() SurgeVictims {
	result := SurgeVictims{Blocked: true, Unchosen: sortedCopy(sel.in.Marked)}
	for _, w := range sel.live {
		if !sel.available(w) && !sel.chosen[w.ID] && !slices.Contains(sel.in.ReplacedWithoutNode, w.ID) {
			result.Unavailable = append(result.Unavailable, w.ID)
		}
	}
	slices.Sort(result.Unavailable)
	return result
}

// surgeAvailabilityFloor is the availability bound of a surge cycle's removal, which SelectSurgeVictims applies when it
// chooses the victims and victimsStillWanted again before the IBM call: the pool's available workers that are not
// victims must stay at or above the desired workers (base x zones) minus maxUnavailable, less every live worker of the
// pool in its zones that is in replacedWithoutNode and not available. Such a worker never joined the cluster as a Node,
// and the control plane's CA rotation counts it and has the rollout replace it (RolloutSummary.ReplacedWithoutNode,
// because IBM's rotate counts every worker IBM lists, Confirmed by the IKS API team (2026-11-28)): it never held
// capacity, so the bound keeps the capacity the pool had before the cycle, as Deployment's bound does (an unhealthy old
// Pod does not count toward minAvailable). Counted among the desired workers, it would block every cycle for good,
// because it never becomes available: two such workers in one zone with maxSurge 1, or one more than maxUnavailable
// across the pool, would hold the rollout, and with it IBM's rotate, which waits for them; the in-place path waits for
// none of them either (ReplaceProgressInput.ReplacedWithoutNode). It is pure.
//
// Parameters:
//   - base: the cycle's base workers per zone (status.disruption.surge.baseSizePerZone).
//   - zones: the pool's zones.
//   - maxUnavailable: the strategy's resolved maxUnavailable.
//   - workers: every worker of the cluster from one ListWorkers call.
//   - poolID: the IBM pool ID.
//   - replacedWithoutNode: RolloutSummary.ReplacedWithoutNode.
//   - available: the availability predicate (workerAvailable with the cycle's Node readiness).
func surgeAvailabilityFloor(base int64, zones []string, maxUnavailable int64, workers []kubernetesservice.Worker, poolID string,
	replacedWithoutNode []string, available func(kubernetesservice.Worker) bool) int64 {
	floor := base*int64(len(zones)) - maxUnavailable
	for _, w := range workers {
		if w.PoolID == poolID && liveWorker(w) && slices.Contains(zones, w.Zone) && slices.Contains(replacedWithoutNode, w.ID) &&
			!available(w) {
			floor--
		}
	}
	return floor
}

// surgeExtras returns, in the order SelectSurgeVictims takes them, the due workers that are not victims yet and that
// maxUnavailable may add: unavailable ones first, then one zone at a time in turn, zones ordered by their first
// remaining due worker, at most MaxUnavailable of them.
//
// Parameters:
//   - in: the validated input.
//   - chosen: the victims so far.
//   - available: the availability predicate.
func surgeExtras(in SurgeVictimsInput, chosen map[string]bool, available func(kubernetesservice.Worker) bool) []string {
	if in.MaxUnavailable == 0 {
		return nil
	}
	var rest []ReplacementPick
	for _, pick := range in.Due {
		w, listed := workerByID(in.Workers, pick.Worker.ID)
		if listed && liveWorker(w) && !chosen[w.ID] && slices.Contains(in.Zones, w.Zone) {
			rest = append(rest, ReplacementPick{Worker: w, Decision: pick.Decision})
		}
	}
	// Unavailable first (they cost the bound nothing), each group in replacement order, spread over the zones.
	var unavailable, others []ReplacementPick
	for _, pick := range rest {
		if available(pick.Worker) {
			others = append(others, pick)
		} else {
			unavailable = append(unavailable, pick)
		}
	}
	extras := make([]string, 0, in.MaxUnavailable)
	for _, group := range [][]ReplacementPick{unavailable, others} {
		for _, id := range spreadOverZones(group) {
			if int64(len(extras)) == in.MaxUnavailable {
				return extras
			}
			extras = append(extras, id)
		}
	}
	return extras
}

// spreadOverZones returns the picks' worker IDs one zone at a time in turn: the first pick of every zone (zones ordered
// by their first pick), then the second, and so on. picks are in replacement order. It orders the maxUnavailable extras
// of one surge cycle (surgeExtras), which come on top of the workers every zone gained; the in-place batch balances
// over the whole rollout instead (PickReplacementBatch).
func spreadOverZones(picks []ReplacementPick) []string {
	var zones []string
	byZone := map[string][]string{}
	for _, pick := range picks {
		if _, seen := byZone[pick.Worker.Zone]; !seen {
			zones = append(zones, pick.Worker.Zone)
		}
		byZone[pick.Worker.Zone] = append(byZone[pick.Worker.Zone], pick.Worker.ID)
	}
	var spread []string
	for round := 0; len(spread) < len(picks); round++ {
		for _, z := range zones {
			if round < len(byZone[z]) {
				spread = append(spread, byZone[z][round])
			}
		}
	}
	return spread
}

// PickReplacementBatch returns the due workers one in-place batch replaces at once (the in-place path: maxSurge 0): at
// most limit of them, one worker of each zone before a second worker of any zone, and balanced over the whole rollout,
// not only within this batch. It is pure.
//
// The first worker is due[0] (RolloutSummary.Next), so limit 1 returns exactly PickReplacement's pick and every batch
// starts with the worker the replacement order puts first. Every further worker is the next due worker, in replacement
// order, of the zone that ranks first among the zones that have due workers left and have not given one in this round
// (a round ends once every such zone gave one):
//
//  1. a zone whose next due worker is not ready (IsWorkerReady false): replacing it takes no capacity away, and a due
//     worker that is not ready and stays out of the batch would keep the batch from starting
//     (DisruptionGates.OthersAvailable);
//  2. then the zone with the most due workers left, so that the zones run out of due workers together;
//  3. then the zone whose next due worker comes first in due.
//
// Rule 2 is what keeps the rollout's last batch from taking every worker of one zone. Replacing two workers of one zone
// at once leaves that zone without a schedulable worker for minutes when it has no third (observed on IBM Cloud
// 2026-11-29, eu-de, IKS 1.36.5_1540: both cordoned at once, no Ready Node for 3 min 21 s); on IKS such a zone's drain
// also stays DrainBlocked, because IBM's Ingress ALB runs one replica on each of two workers of the zone behind a
// PodDisruptionBudget that keeps one of them available, and the evicted replica has nowhere to go. Taking the zones
// only in the order of their first due worker would take the first zones' workers first: a pool of 3 zones x 2 workers
// with limit 2 would get the batches [z1, z2], [z1, z2], [z3, z3]. With rule 2 it gets [z1, z2], [z1, z3], [z2, z3].
// A batch therefore takes two workers of one zone only when limit is larger than the number of zones that still have
// due workers, and the rollout's batches do so only when the due workers cannot be spread otherwise (for example on a
// single-zone pool, or when one zone holds most of them).
//
// Parameters:
//   - due: the pool's due workers in replacement order (RolloutSummary.DueWorkers).
//   - limit: the most workers of the batch: the strategy's resolved maxUnavailable while ConcurrentReplacesAllowed, else
//     1. At least 1.
//
// It returns the batch in the order it was taken, and an error when limit is below 1.
func PickReplacementBatch(due []ReplacementPick, limit int64) ([]ReplacementPick, error) {
	if limit < 1 {
		return nil, fmt.Errorf("the in-place batch limit is %d; want at least 1 (the strategy's resolved maxUnavailable, "+
			"which is at least 1 whenever maxSurge resolves to 0)", limit)
	}
	batch := make([]ReplacementPick, 0, min(int64(len(due)), limit))
	if len(due) == 0 {
		return batch, nil
	}
	// Each zone's due workers as positions in due (so in replacement order), and the zones in the order of their first.
	var zones []string
	left := map[string][]int{}
	for i, pick := range due {
		if _, seen := left[pick.Worker.Zone]; !seen {
			zones = append(zones, pick.Worker.Zone)
		}
		left[pick.Worker.Zone] = append(left[pick.Worker.Zone], i)
	}
	take := func(zone string) {
		batch = append(batch, due[left[zone][0]])
		left[zone] = left[zone][1:]
	}
	gave := map[string]bool{due[0].Worker.Zone: true}
	take(due[0].Worker.Zone)
	for int64(len(batch)) < limit {
		zone := ""
		for _, z := range zones {
			if len(left[z]) > 0 && !gave[z] && (zone == "" || zoneGivesFirst(due, left[z], left[zone]) < 0) {
				zone = z
			}
		}
		if zone == "" {
			if !slices.ContainsFunc(zones, func(z string) bool { return len(left[z]) > 0 }) {
				break
			}
			// Every zone with due workers left gave one in this round: the next round.
			clear(gave)
			continue
		}
		gave[zone] = true
		take(zone)
	}
	return batch, nil
}

// zoneGivesFirst orders two zones for PickReplacementBatch by the rules 1 to 3 of its doc: negative when the zone whose
// due workers left are a gives the next worker of the batch before the zone of b.
//
// Parameters:
//   - due: the due workers in replacement order.
//   - a, b: the positions in due of each zone's due workers left, in order; neither is empty.
func zoneGivesFirst(due []ReplacementPick, a, b []int) int {
	return cmp.Or(
		compareBool(IsWorkerReady(due[a[0]].Worker), IsWorkerReady(due[b[0]].Worker)),
		cmp.Compare(len(b), len(a)),
		cmp.Compare(a[0], b[0]),
	)
}

// ReplaceBatchInput is what NarrowReplaceBatch reads about an in-place batch in flight.
type ReplaceBatchInput struct {
	// Victims are the workers of the batch, status.disruption.workerIDs.
	Victims []string
	// Workers are every worker of the cluster from one ListWorkers call (showDeleted=true).
	Workers []kubernetesservice.Worker
	// Due are the victims still due (ClassifyWorkerUpdate, as classifyVictims reads them).
	Due map[string]bool
	// Sent is status.disruption.ibmRequestTime, the latest ReplaceWorker attempt; zero before the first.
	Sent time.Time
	// Now is the controller's clock reading.
	Now time.Time
}

// NarrowReplaceBatch splits an in-place batch in flight into the victims it keeps and the ones it drops. A victim is
// dropped when it is no longer due and IBM did not take its replace: IBM still lists it, it shows no removal
// (WorkerBeingRemoved), and either no ReplaceWorker was sent yet or the latest was sent DisruptionSettleDelay or more
// ago, by when IBM's listing shows every replace IBM took (IBM marks an accepted replace with pendingOperation "delete"
// within seconds, observed on IBM Cloud 2026-11-26 and 2026-11-29). A replace IBM did not take leaves the pool as it
// was, unlike a removal by name, so one victim can be given up alone while the others go on: the caller uncordons it.
// A victim IBM took, or no longer lists, or that is still due, is kept: IBM retries an accepted replace until it is
// done, so it is followed to its end. A victim whose call is younger than DisruptionSettleDelay is kept too, because
// IBM's listing may not show yet that IBM took it. It is pure; both lists are sorted.
//
// When every victim would be dropped, nothing is: the whole batch is no longer wanted, which DecideDisruptionStep
// handles as for one victim (TriggerActive false: given up before the call, or after one IBM refused or never took).
//
// Parameters:
//   - in: the batch and IBM's listing; see ReplaceBatchInput.
func NarrowReplaceBatch(in ReplaceBatchInput) (keep, drop []string) {
	callSettled := in.Sent.IsZero() || !in.Now.Before(in.Sent.Add(DisruptionSettleDelay))
	for _, id := range in.Victims {
		w, listed := workerByID(in.Workers, id)
		if listed && !WorkerBeingRemoved(w) && !in.Due[id] && callSettled {
			drop = append(drop, id)
			continue
		}
		keep = append(keep, id)
	}
	if len(keep) == 0 {
		return sortedCopy(drop), nil
	}
	return sortedCopy(keep), sortedCopy(drop)
}

// sortedCopy returns a sorted copy of ids; nil for none.
func sortedCopy(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	return slices.Sorted(slices.Values(ids))
}

// SurgeCycleObservation is what FollowSurgeCycle reads for a surge cycle in phase Surging.
type SurgeCycleObservation struct {
	// Workers are every worker of the cluster from one ListWorkers call.
	Workers []kubernetesservice.Worker
	// Pool is IBM's pool. Required.
	Pool *kubernetesservice.WorkerPool
	// Zones are the pool's zones (scaleDownZones). Required, each once.
	Zones []string
	// Record is status.disruption.surge. Its base, surge and watermark are required.
	Record infrav1.SurgeCycleStatus
	// Desired is the MachinePool's desired workers per zone now; ignored while GuardBlocked.
	Desired int64
	// GuardBlocked is true while a pool guard fails (no valid Desired).
	GuardBlocked bool
	// TriggerActive is true while at least one worker that is not the cycle's own is due.
	TriggerActive bool
	// Surges is ResolveCycleStrategy(spec now, Record).Surges(): false once the owner set maxSurge to 0 (a percentage
	// resolves against the cycle's base, so it stays above 0 whatever the MachinePool asks for, also while a pool guard
	// fails).
	Surges bool
	// LastResizeRefused is true when IBM refused the latest resize, a request sent again after the answer to an earlier
	// one was lost: no further request is sent, and once IBM's pool shows DisruptionSettleDelay after it that the earlier
	// one was not applied either, the cycle is dropped. RefusedAnswer is IBM's answer to it as the SurgeRefused hold
	// recorded it (status.rollout.surgeHold.message), which the wait before the drop names; "" for none.
	LastResizeRefused bool
	RefusedAnswer     string
	// ReadySince, MinReadySeconds and Now judge "available" (workerAvailable).
	ReadySince      map[string]time.Time
	MinReadySeconds int32
	Now             time.Time
	// NotApplied reports whether a deployed surge worker came on another version or operating system than a
	// replacement with update=true gives (the flow's surgeNotApplied); nil reports none.
	NotApplied func(w kubernetesservice.Worker) bool
}

// SurgeCycleStep is FollowSurgeCycle's answer: at most one IBM call, a wait, or the hand-over to the removal.
type SurgeCycleStep struct {
	// SendResize is the absolute size per zone to ask IBM for now; 0 for none.
	SendResize int64
	// NewBase is set when the MachinePool grew while the cycle grows: the cycle's base becomes it, and its surge per zone
	// NewSurge, before SendResize (NewBase + NewSurge). NewSurge is the recorded surge, lowered so that the pool never
	// lists more than MaxPoolWorkers workers; it is never below 1 (a growth that leaves no room for one surge worker per
	// zone is not folded: the cycle gives its workers back, GiveBack with ReasonSurgeExceedsPoolLimit).
	NewBase  int64
	NewSurge int64
	// SurgeWorkers are the cycle's own live workers, sorted.
	SurgeWorkers []string
	// Ready is true when every zone holds at least base + surge live workers and every surge worker is available; the
	// flow then chooses the victims. Waiting names the surge workers that are not available yet, ReadyAt the end of the
	// latest minReadySeconds soak still ahead (zero for none).
	Ready   bool
	Waiting []string
	ReadyAt time.Time
	// Settle is true when no zone holds more than the base, IBM lists a worker of the cycle (live or deleted) in every
	// zone, and DisruptionSettleDelay has passed since the latest resize: nothing is left to remove, so the cycle goes
	// straight to its resize back. The own worker of every zone and the delay tell it apart from a growth IBM has not
	// listed yet in some zone (IBM lists the zones' new workers at different times): a resize back before IBM lists a
	// zone's new worker would leave IBM to choose which worker of that zone goes. SurgeReadyDeadline after the latest
	// resize the cycle settles with an own worker listed in some zone only (IBM gave the others none).
	Settle bool
	// GiveBack is set when the cycle removes only its own workers and resizes back: why (a hold reason, or "" for a
	// trigger gone or maxSurge 0). Failed or Stuck name the workers, ShortZones the zones that hold fewer than base +
	// surge live workers (no new worker there SurgeReadyDeadline after the resize).
	GiveBack     bool
	GiveBackHold infrav1.PoolSurgeHoldReason
	Failed       []string
	Stuck        []string
	NotApplied   []string
	ShortZones   []string
	// Drop is true when the cycle ends without any IBM change: IBM's pool never showed the growth (its size at the base,
	// no worker of the cycle listed, DisruptionSettleDelay after the resize) and the cycle is no longer wanted, IBM
	// refused the request sent again, or the cycle sent the growth SurgeResizeResends times more. Unanswered is true
	// with Drop for the last: the cycle is still wanted and IBM never showed its growth, so the flow holds the surge path
	// as SurgeRefused with UnansweredGrowthCause (a refused request recorded its hold already).
	Drop       bool
	Unanswered bool
	// Hold is true when IBM's pool asks for more than the cycle's grown size, which no record explains (another actor
	// resized it): no IBM call, the message says what.
	Hold bool
	// Reason and Message explain a Hold or a wait.
	Reason  DisruptionReason
	Message string
}

// FollowSurgeCycle follows a surge cycle in phase Surging from IBM's listing. The rules apply in this order: Hold (IBM's
// pool asks for more than the grown size), Drop (the growth never showed and the cycle is no longer wanted: its trigger
// went away, maxSurge became 0, a pool guard fails, or the MachinePool asks for fewer workers; or IBM refused the
// request sent again; or the cycle sent it SurgeResizeResends times more, Unanswered), the growth of the
// MachinePool (folded into the cycle: a new base, resized at once, or once a 429's Retry-After to the latest request has
// passed, with the surge lowered so that the pool stays within MaxPoolWorkers; a growth that leaves no room for one
// surge worker per zone is not folded, and the cycle is no longer wanted), the resend of a resize IBM's pool does not
// show at GrowthResendTime (DisruptionSettleDelay after it was sent, or the end of a 429's Retry-After; the same
// absolute size, at most SurgeResizeResends times), Settle (or, until SurgeReadyDeadline after the resize, the wait
// for a zone in which IBM lists no worker of the cycle yet), the wait for a zone that holds fewer than base + surge live
// workers (until SurgeReadyDeadline after the resize), a failed surge worker, a surge worker still not available or a
// zone still short SurgeReadyDeadline after the resize, a surge worker IBM did not give a replacement's version or
// operating system, the give-back when the trigger went away, maxSurge became 0 or a growth of the MachinePool left no
// room under MaxPoolWorkers after IBM took the growth, Ready, and otherwise a wait. A shrink of the MachinePool or a
// failing guard after IBM took the growth does not end the cycle: it completes at its recorded base, and the normal
// flow follows the spec afterwards. A trigger that cannot be read (the workload cluster not connected while a due
// reason needs the Nodes' creation times) is no trigger gone: the flow passes TriggerActive true for it. It is pure.
//
// Parameters:
//   - o: the observation; see SurgeCycleObservation.
//
// It returns an error naming the field to fix when o is invalid.
func FollowSurgeCycle(o SurgeCycleObservation) (SurgeCycleStep, error) {
	if err := o.validate(); err != nil {
		return SurgeCycleStep{}, err
	}
	v := o.view()
	if step, decided := o.beforeGrowth(v); decided {
		return step, nil
	}
	return o.afterGrowth(v), nil
}

// validate returns an error naming the first invalid field of o.
func (o SurgeCycleObservation) validate() error {
	rec := o.Record
	switch {
	case o.Pool == nil || o.Pool.ID == "":
		return errors.New("SurgeCycleObservation.Pool is missing or has no ID; pass IBM's pool")
	case rec.BaseSizePerZone < 1 || rec.SurgePerZone < 1 || rec.NewestWorkerBefore == "":
		return fmt.Errorf("SurgeCycleObservation.Record has base %d, surge %d and watermark %q; a cycle "+
			"records a base and a surge of at least 1 and its watermark", rec.BaseSizePerZone, rec.SurgePerZone, rec.NewestWorkerBefore)
	case o.Now.IsZero():
		return errors.New("SurgeCycleObservation.Now is not set; pass the controller clock's current time")
	}
	return validateSurgeZones("SurgeCycleObservation.Zones", o.Zones)
}

// surgeView is what FollowSurgeCycle derives from the listing once.
type surgeView struct {
	base, surge, grown int64
	// live are the live workers per zone; aboveBase is true when a zone holds more than the base.
	live      map[string]int64
	aboveBase bool
	// own are the cycle's live workers, sorted; ownListed is true when IBM lists any worker of the cycle, deleted too, and
	// ownZones has each zone in which it lists one; ownLive counts the cycle's live workers per zone, and ownGone the
	// cycle's workers IBM lists per zone that are not live (deleted, or being removed): IBM gave the zone its new worker
	// and it went again; failed are the own workers in a definitive failed state.
	own       []string
	ownListed bool
	ownZones  map[string]bool
	ownLive   map[string]int64
	ownGone   map[string]int64
	failed    []string
	// settled is true once DisruptionSettleDelay has passed since the latest resize; unwanted while the cycle's trigger
	// went away, maxSurge became 0, a guard fails, the MachinePool asks for fewer workers than the base, or it asks for
	// so many more that not even one surge worker per zone fits MaxPoolWorkers (overLimit).
	settled, unwanted, overLimit bool
	// noSign is true while IBM shows no sign of the growth: its pool asks for no more than the base, no zone holds more
	// live workers than the base, and IBM lists no worker of the cycle. exhausted is true once the cycle sent its latest
	// growth size SurgeResizeResends times more (resizeRequests): it sends that size no more.
	noSign, exhausted bool
	// resendDue is true once a growth IBM's pool does not show may be sent again (GrowthResendTime): DisruptionSettleDelay
	// after the latest request, and not before IBM's rate limit is over.
	resendDue bool
}

// view derives the surgeView of o.
func (o SurgeCycleObservation) view() surgeView {
	rec := o.Record
	v := surgeView{base: int64(rec.BaseSizePerZone), surge: int64(rec.SurgePerZone),
		live:    poolLiveByZone(o.Workers, o.Pool.ID, o.Zones),
		settled: !o.Now.Before(rec.ResizeRequestTime.Add(DisruptionSettleDelay))}
	v.grown = v.base + v.surge
	v.overLimit = !o.GuardBlocked && o.Desired > v.base && foldSurge(o.Desired, v.surge, len(o.Zones)) < 1
	v.unwanted = !o.TriggerActive || !o.Surges || o.GuardBlocked || o.Desired < v.base || v.overLimit
	v.ownZones, v.ownLive, v.ownGone = map[string]bool{}, map[string]int64{}, map[string]int64{}
	for _, w := range o.Workers {
		if w.PoolID != o.Pool.ID || !surgeWorkerOfCycle(w.ID, rec.NewestWorkerBefore) {
			continue
		}
		v.ownListed = true
		v.ownZones[w.Zone] = true
		if !liveWorker(w) {
			v.ownGone[w.Zone]++
			continue
		}
		v.own = append(v.own, w.ID)
		v.ownLive[w.Zone]++
		if workerFailed(w) {
			v.failed = append(v.failed, w.ID)
		}
	}
	slices.Sort(v.own)
	for _, n := range v.live {
		v.aboveBase = v.aboveBase || n > v.base
	}
	v.noSign = o.Pool.SizePerZone <= v.base && !v.ownListed && !v.aboveBase
	v.exhausted = rec.ResizeRequests >= SurgeResizeResends
	v.resendDue = !o.Now.Before(GrowthResendTime(rec))
	return v
}

// beforeGrowth applies the rules that come before IBM's growth is followed: Hold, Drop (or the wait before it), the fold
// of a larger MachinePool, and the resend. It returns decided false when the growth is followed (afterGrowth).
func (o SurgeCycleObservation) beforeGrowth(v surgeView) (SurgeCycleStep, bool) {
	step := SurgeCycleStep{SurgeWorkers: v.own}
	if o.Pool.SizePerZone > v.grown {
		step.Hold, step.Reason = true, ReasonWaitingForPoolSize
		step.Message = fmt.Sprintf("IBM's pool %s asks for %d workers per zone, which neither the cycle's base %d nor its "+
			"grown size %d is; CAPIBM makes no IBM call for the pool until it is one of them (another actor resized it)",
			o.Pool.Name, o.Pool.SizePerZone, v.base, v.grown)
		return step, true
	}
	if (v.unwanted || o.LastResizeRefused || v.exhausted) && v.noSign {
		// IBM shows no sign of the growth. Only once DisruptionSettleDelay has passed is that proof that it never took
		// it; before, IBM may still apply it, and resizing back now could come before the growth shows.
		step.Drop = v.settled
		step.Unanswered = v.settled && v.exhausted && !v.unwanted && !o.LastResizeRefused
		if !v.settled {
			step.Reason, step.Message = o.dropWait(v)
		}
		return step, true
	}
	if !v.unwanted && o.Desired > v.base {
		if limited := o.Record.RateLimitRetryTime.Time; o.Now.Before(limited) {
			// IBM answered the cycle's latest resize with a 429: the fold's resize waits for its Retry-After too.
			step.Reason, step.Message = ReasonSurging, fmt.Sprintf("the MachinePool asks for %d workers per zone; CAPIBM "+
				"folds them into the rolling update cycle of pool %s at %s, when IBM's rate limit (HTTP 429) on the cycle's "+
				"latest resize request ends", o.Desired, o.Pool.Name, rfc3339(limited))
			return step, true
		}
		// The surge shrinks when the larger pool leaves less room under MaxPoolWorkers; the size asked for still never
		// falls below the grown size IBM may already show, because the cycle's base + surge fitted when it began.
		step.NewBase, step.NewSurge = o.Desired, foldSurge(o.Desired, v.surge, len(o.Zones))
		step.SendResize = step.NewBase + step.NewSurge
		return step, true
	}
	if o.Pool.SizePerZone != v.grown && v.resendDue && !v.unwanted && !o.LastResizeRefused && !v.exhausted {
		step.SendResize = v.grown
		return step, true
	}
	return step, false
}

// dropWait returns the reason and message of the wait before a cycle whose growth IBM shows no sign of is dropped,
// until DisruptionSettleDelay after its latest request: the cycle is no longer wanted; IBM refused the request sent
// again (its answer, RefusedAnswer); or the cycle sent the growth SurgeResizeResends times more (IBM's latest answer).
// Each says until when CAPIBM waits for the growth to show. It is deterministic, so the reconciles of the wait write
// the same message.
func (o SurgeCycleObservation) dropWait(v surgeView) (DisruptionReason, string) {
	until := rfc3339(o.Record.ResizeRequestTime.Add(DisruptionSettleDelay))
	switch {
	case v.unwanted:
		return ReasonSurging, fmt.Sprintf("the rolling update cycle is no longer wanted; CAPIBM waits until %s to see "+
			"whether IBM took the resize of pool %s to %d workers per zone", until, o.Pool.Name, v.grown)
	case o.LastResizeRefused:
		answer := o.RefusedAnswer
		if answer == "" {
			answer = fmt.Sprintf("IBM refused to grow the pool to %d workers per zone", v.grown)
		}
		return ReasonSurgeRefused, fmt.Sprintf("%s, a request sent again because the answer to the one before was lost; "+
			"CAPIBM sends no more and waits until %s to see whether IBM took that one, and if not, ends the cycle and holds "+
			"the surge path (SurgeRefused)", answer, until)
	default:
		return ReasonSurging, fmt.Sprintf("%s; CAPIBM sends it no more and waits until %s to see whether IBM took one, and "+
			"if not, ends the cycle and holds the surge path (SurgeRefused)", UnansweredGrowthCause(o.Record), until)
	}
}

// UnansweredGrowthCause says why a cycle ends with SurgeRefused after SurgeResizeResends requests sent again: IBM's pool
// did not show the growth, and IBM's answer to the latest request (status.disruption.surge.lastResizeError), or that
// IBM accepted it. It is the hold's message (status.rollout.surgeHold.message), which WorkersUpToDate repeats for as
// long as the hold lasts. It is pure.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle; its base and surge give the size the requests asked for.
func UnansweredGrowthCause(rec infrav1.SurgeCycleStatus) string {
	latest := "IBM accepted the latest"
	if rec.LastResizeError != "" {
		latest = "the latest answer: " + rec.LastResizeError
	}
	requests := 1 + int(rec.ResizeRequests)
	return fmt.Sprintf("IBM's pool did not show the resize to %d workers per zone after %d %s (%s)",
		int64(rec.BaseSizePerZone)+int64(rec.SurgePerZone), requests, verbFor(requests, "request", "requests"), latest)
}

// UnansweredGrowthNote says, for a WorkersUpToDate message, that IBM's answer to the cycle's latest growth request did
// not say whether IBM took it (status.disruption.surge.lastResizeError), and what CAPIBM does next: it sends the same
// size again at GrowthResendTime (DisruptionSettleDelay after the request, or the end of a 429's Retry-After when that
// is later) unless IBM's pool shows it, at most SurgeResizeResends times, and then holds the surge path; or, once it
// has, that it sends that size no more. It returns "" while the latest request
// was answered. It is pure and deterministic, so the reconciles between two requests write the same message.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle; its base and surge give the size the latest request asked for.
func UnansweredGrowthNote(rec infrav1.SurgeCycleStatus) string {
	if rec.LastResizeError == "" {
		return ""
	}
	note := fmt.Sprintf("IBM did not say whether it took the resize to %d workers per zone (%s)",
		int64(rec.BaseSizePerZone)+int64(rec.SurgePerZone), rec.LastResizeError)
	left := SurgeResizeResends - int(rec.ResizeRequests)
	if left <= 0 {
		return fmt.Sprintf("%s; CAPIBM sent that size %d times and sends it no more", note, 1+int64(rec.ResizeRequests))
	}
	return fmt.Sprintf("%s; CAPIBM sends the same size again at %s unless IBM's pool shows it by then, at most %d more %s, "+
		"and then holds the surge path (SurgeRefused)", note, rfc3339(GrowthResendTime(rec)), left,
		verbFor(left, "time", "times"))
}

// GrowthResendTime is the earliest time a surge cycle sends its growth again while IBM's pool does not show it:
// DisruptionSettleDelay after the latest request (status.disruption.surge.resizeRequestTime), or the end of IBM's rate
// limit (status.disruption.surge.rateLimitRetryTime, a 429's Retry-After) when that is later. The cycle's waits requeue
// every 30 seconds and the status write of the reconcile that got the 429 triggers the next one, so without the recorded
// time the growth was sent again before IBM's Retry-After. It is pure.
//
// Parameters:
//   - rec: status.disruption.surge of the cycle.
func GrowthResendTime(rec infrav1.SurgeCycleStatus) time.Time {
	return maxTime(rec.ResizeRequestTime.Add(DisruptionSettleDelay), rec.RateLimitRetryTime.Time)
}

// afterGrowth follows a growth IBM took: Settle, the wait for short zones, a failed, stuck or wrong-version surge worker
// (give-back with a hold), the give-back of a cycle no longer wanted, then Ready or a wait.
//
// No give-back starts while a zone holds fewer than base + surge live workers before SurgeReadyDeadline: IBM may still
// create a worker there that it does not list yet, and the give-back ends with the resize back, which would then leave
// IBM to choose which worker of that zone goes (never IBM's choice). The deadline bounds that wait as it bounds
// the wait for a new worker that is not available: a zone IBM does not give its new worker by then (a subnet without
// free addresses, auto-rebalance turned off in the zone during the cycle, a worker IBM dropped) gives the cycle's
// workers back as SurgeWorkerStuck, naming the zone, so the cycle does not keep the Cluster's disruption token without
// end.
//
// A zone that lost a worker it had before the cycle, or one of the cycle's own new workers, to a removal by name after
// IBM gave it its new workers, with IBM's auto-rebalance off there, is no growth IBM still owes (a cycle rebuilt from its
// annotation after a clusterctl move during its own removal, its give-back or its extra round sees one): the cycle gives
// its new workers back at once, without a hold (growthIncomplete).
func (o SurgeCycleObservation) afterGrowth(v surgeView) SurgeCycleStep {
	step := SurgeCycleStep{SurgeWorkers: v.own}
	expired := !o.Now.Before(o.Record.ResizeRequestTime.Add(SurgeReadyDeadline))
	if !v.aboveBase && v.ownListed && v.settled {
		if unlisted := o.zonesWithoutOwn(v); len(unlisted) > 0 && !expired {
			step.Reason, step.Message = ReasonSurging, fmt.Sprintf("no zone of pool %s holds more than its base of %d "+
				"workers, but IBM lists no new worker of the cycle in %s yet; CAPIBM resizes the pool back once it does, or "+
				"at %s, so that the resize never removes a worker IBM has not listed", o.Pool.Name, v.base,
				listZones(unlisted), rfc3339(o.Record.ResizeRequestTime.Add(SurgeReadyDeadline)))
			return step
		}
		step.Settle = true
		return step
	}
	notAvailable := o.surgeWaiting(&step)
	if decided, done := o.growthIncomplete(v, step, notAvailable, expired); done {
		return decided
	}
	if step.NotApplied = o.notAppliedWorkers(step.SurgeWorkers); len(step.NotApplied) > 0 {
		step.GiveBack, step.GiveBackHold = true, infrav1.PoolSurgeHoldSurgeNotApplied
		return step
	}
	if !o.TriggerActive || !o.Surges || v.overLimit {
		step.GiveBack = true
		if v.overLimit {
			step.Reason, step.Message = ReasonSurgeExceedsPoolLimit, fmt.Sprintf("the MachinePool asks for %d workers per "+
				"zone, which leaves no room for a surge worker per zone under the %d workers spec.providerIDList can list; "+
				"the cycle gives its new workers back and resizes the pool to the new size", o.Desired, MaxPoolWorkers)
		}
		return step
	}
	full := o.Pool.SizePerZone == v.grown
	for _, z := range o.Zones {
		full = full && v.live[z] >= v.grown
	}
	step.Ready = full && len(notAvailable) == 0
	return step
}

// growthIncomplete decides a cycle whose growth is not complete or whose new workers failed: the wait for zones IBM has
// not given their new workers before SurgeReadyDeadline (shortZonesWait), the give-back for a failed new worker
// (SurgeWorkerFailed), the give-back at the deadline for a new worker that is not available or a zone still without its
// new worker (SurgeWorkerStuck), and the give-back without a hold for a zone that lost a worker it had before the cycle,
// or one of the cycle's own new workers, to a removal by name after IBM gave it its new workers (shortZones' depleted
// zones), which no wait ends: IBM adds no worker there while the zone's auto-rebalance is off. The give-back keeps the
// availability bound once a worker the pool had before the cycle is gone (poolWorkerGone). done is false when none
// applies.
//
// Parameters:
//   - v: the observation's view.
//   - step: the step so far (SurgeWorkers, and Waiting from surgeWaiting).
//   - notAvailable: the cycle's own workers that are not available yet (surgeWaiting).
//   - expired: whether SurgeReadyDeadline has passed since the cycle's latest growth request.
func (o SurgeCycleObservation) growthIncomplete(v surgeView, step SurgeCycleStep, notAvailable []string,
	expired bool) (SurgeCycleStep, bool) {
	short, depleted := o.shortZones(v)
	switch {
	case len(short) > 0 && !expired:
		step.Reason, step.Message = o.shortZonesWait(v, short)
	case len(v.failed) > 0:
		step.GiveBack, step.GiveBackHold, step.Failed, step.ShortZones = true, infrav1.PoolSurgeHoldSurgeWorkerFailed, v.failed, short
	case expired && (len(notAvailable) > 0 || len(short) > 0):
		step.GiveBack, step.GiveBackHold, step.Stuck, step.ShortZones = true, infrav1.PoolSurgeHoldSurgeWorkerStuck, notAvailable, short
	case len(depleted) > 0:
		step.GiveBack = true
	default:
		return step, false
	}
	return step, true
}

// foldSurge returns the surge per zone a cycle keeps when the MachinePool's growth to desired workers per zone is folded
// into it: the recorded surge, lowered so that desired + surge per zone stays within MaxPoolWorkers (spec.providerIDList
// lists every worker IBM does not list as deleted, and a longer list would fail every persist of the pool, those before
// each IBM call included). Below 1 when not even one surge worker per zone fits. It is pure.
//
// Parameters:
//   - desired: the MachinePool's desired workers per zone.
//   - surge: the cycle's recorded surge per zone.
//   - zones: the pool's zones; at least 1.
func foldSurge(desired, surge int64, zones int) int64 {
	return min(surge, MaxPoolWorkers/int64(max(zones, 1))-desired)
}

// zonesWithoutOwn returns the zones of o.Zones, in their order, in which IBM lists no worker of the cycle, live or
// deleted.
func (o SurgeCycleObservation) zonesWithoutOwn(v surgeView) []string {
	var zones []string
	for _, z := range o.Zones {
		if !v.ownZones[z] {
			zones = append(zones, z)
		}
	}
	return zones
}

// shortZones returns the zones of o.Zones, in their order, that hold fewer than base + surge live workers: short, the
// zones IBM has not given their new workers yet (fewer than surge live workers of the cycle, and none of the cycle's
// workers gone there), and depleted, the zones that lost a worker to a removal by name after IBM gave them their new
// workers: a worker they had before the cycle (the zone still holds its new workers), or one of the cycle's own new
// workers (IBM lists it deleted or being removed, ownGone). After a removal by name IBM turns the zone's auto-rebalance
// off and adds no worker there until the next resize (observed on IBM Cloud, see assumptions.go), so a zone counts as
// depleted only with auto-rebalance off: the cycle's own removal (of its due workers, or of its new workers in a
// give-back or in its extra round), as a cycle rebuilt from its annotation after a clusterctl move sees it, or a removal
// outside CAPIBM. No wait for IBM's growth ends such a zone, and asking a person to rebalance the pool would make IBM add
// a worker that the cycle then gives back. A zone with auto-rebalance on stays short, because IBM may still add a worker
// there. The watermark counts deleted workers too (newestPoolWorker reads the whole listing), so a worker of an earlier
// cycle is never the cycle's own and never counts as gone here.
func (o SurgeCycleObservation) shortZones(v surgeView) (short, depleted []string) {
	for _, z := range o.Zones {
		switch {
		case v.live[z] >= v.grown:
		case (v.ownLive[z] < v.surge && v.ownGone[z] == 0) || o.autobalanceOn(z):
			short = append(short, z)
		default:
			depleted = append(depleted, z)
		}
	}
	return short, depleted
}

// shortZonesWait returns the reason and message of the wait for zones that do not hold base + surge live workers yet:
// AutoRebalanceDisabled when IBM's pool has auto-rebalance off in one of them (IBM adds no worker there until it is on
// again), Surging otherwise. Both name the zones, what each holds and when the cycle gives its workers back, and, while
// IBM's pool does not show the size asked for and the latest request's answer was lost, IBM's answer and the next
// request (UnansweredGrowthNote). It is deterministic, so a repeated reconcile writes no status.
//
// Parameters:
//   - v: the observation's view.
//   - short: the zones that hold fewer live workers (shortZones); not empty.
func (o SurgeCycleObservation) shortZonesWait(v surgeView, short []string) (DisruptionReason, string) {
	held := make([]string, 0, len(short))
	var rebalanceOff []string
	for _, z := range short {
		held = append(held, fmt.Sprintf("%s (%d of %d workers)", z, v.live[z], v.grown))
		for _, pz := range o.Pool.Zones {
			if pz.ID == z && !pz.AutobalanceEnabled {
				rebalanceOff = append(rebalanceOff, z)
			}
		}
	}
	message := fmt.Sprintf("IBM grows pool %s from %d to %d workers per zone; waiting for IBM to list the new workers in "+
		"%s; the cycle gives its new workers back at %s if a zone is still short then", o.Pool.Name, v.base, v.grown,
		listZones(held), rfc3339(o.Record.ResizeRequestTime.Add(SurgeReadyDeadline)))
	if note := UnansweredGrowthNote(o.Record); note != "" && o.Pool.SizePerZone != v.grown {
		// IBM's pool does not show the size asked for, and the latest request's answer was lost: IBM's answer stays on
		// the condition on every reconcile until the next request, not only on the reconcile that got it.
		message += "; " + note
	}
	if len(rebalanceOff) > 0 {
		return ReasonAutoRebalanceDisabled, fmt.Sprintf("IBM's auto-rebalance is off in %s of pool %s, so IBM adds no new "+
			"worker there; run `ibmcloud ks worker-pool rebalance` for the pool; %s", listZones(rebalanceOff), o.Pool.Name, message)
	}
	return ReasonSurging, message
}

// notAppliedWorkers returns the deployed surge workers o.NotApplied reports, sorted; none without the function.
func (o SurgeCycleObservation) notAppliedWorkers(own []string) []string {
	if o.NotApplied == nil {
		return nil
	}
	var notApplied []string
	for _, id := range own {
		if w, _ := workerByID(o.Workers, id); IsWorkerReady(w) && o.NotApplied(w) {
			notApplied = append(notApplied, id)
		}
	}
	return notApplied
}

// surgeWaiting fills step.Waiting and step.ReadyAt with the cycle's own workers that are not available yet and returns
// them, sorted.
func (o SurgeCycleObservation) surgeWaiting(step *SurgeCycleStep) []string {
	for _, id := range step.SurgeWorkers {
		w, _ := workerByID(o.Workers, id)
		if workerAvailable(w, o.ReadySince, o.MinReadySeconds, o.Now) {
			continue
		}
		step.Waiting = append(step.Waiting, id)
		if since, ready := o.ReadySince[id]; ready && IsWorkerReady(w) {
			if at := since.Add(time.Duration(o.MinReadySeconds) * time.Second); at.After(step.ReadyAt) {
				step.ReadyAt = at
			}
		}
	}
	return step.Waiting
}

// SurgeNotAppliedInput is what SurgeWorkerNotApplied reads.
type SurgeNotAppliedInput struct {
	// ControlPlaneMinor is the control plane's minor.
	ControlPlaneMinor ibmversion.Minor
	// OperatingSystem is the pool's OperatingSystemRollout.
	OperatingSystem OperatingSystemRollout
	// PoolOperatingSystem is the operating system IBM records for the pool ("" when IBM reports none).
	PoolOperatingSystem string
	// TargetWorkerVersion is the newest kubeVersion.target IBM listed for the pool's workers when the cycle began
	// (status.disruption.surge.targetWorkerVersion), or status.targetWorkerVersion for a cycle that recorded none.
	TargetWorkerVersion string
	// NodeCreated is the creation time of the worker's Node, zero for none.
	NodeCreated time.Time
	// Now is the controller's clock reading.
	Now time.Time
}

// SurgeWorkerNotApplied reports whether a deployed surge worker came on another version or operating system than a
// replacement with update=true gives: IBM offers it another minor, a newer fix pack or another operating system
// (ClassifyWorkerUpdate's class, computed without the policy and the time triggers, which ignore neither), or its
// version is older than the newest one IBM listed for the pool's workers on the control plane's minor when the cycle
// began (in.TargetWorkerVersion). It judges
// versions, never "due": under Manual a worker is due only through spec.rollout.after, which a fresh surge worker's
// Node is never older than, and a rollout.after or a CA cutoff that passes during the cycle legitimately makes surge
// workers due, which is no failure of IBM's. A surge worker newer than the target is the update, not a failure of it
// (IBM may publish a fix pack during the cycle); so is one at the target that IBM offers a newer fix pack: IBM published
// it after it grew the pool, the growth gave what it was asked for, and holding the surge until IBM lists yet another
// version would stop a rollout for a fix pack the next growth gets anyway. It is pure.
//
// Parameters:
//   - w: the surge worker, deployed.
//   - in: the rest of the observation; see SurgeNotAppliedInput.
func SurgeWorkerNotApplied(w kubernetesservice.Worker, in SurgeNotAppliedInput) bool {
	decision, err := ClassifyWorkerUpdate(w, in.ControlPlaneMinor, in.OperatingSystem, infrav1.WorkerUpdatePolicyManual,
		time.Time{}, time.Time{}, in.NodeCreated, in.Now)
	if err != nil {
		return false
	}
	target, errTarget := ibmversion.Parse(in.TargetWorkerVersion)
	actual, errActual := ibmversion.Parse(w.KubeVersionActual)
	onTargetMinor := errTarget == nil && errActual == nil && target.MinorVersion() == in.ControlPlaneMinor
	switch decision.Class {
	case WorkerUpdateMinorBehind, WorkerUpdateOperatingSystemChanged:
		return true
	case WorkerUpdatePatchAvailable:
		if !onTargetMinor || compareIBMVersions(actual, target) < 0 {
			return true
		}
	}
	if w.ActualOperatingSystem != "" && in.PoolOperatingSystem != "" && WorkerRunsOtherOperatingSystem(w, in.PoolOperatingSystem) {
		// IBM gives a worker it creates the pool's operating system; a surge worker on another one is no replacement the
		// pool asked for (PlanOperatingSystemRollout's NotApplied rule, for the surge path).
		return true
	}
	return onTargetMinor && compareIBMVersions(actual, target) < 0
}

// autobalanceOn reports whether IBM's pool has auto-rebalance on in zone z; a zone IBM's pool does not name counts as on.
func (o SurgeCycleObservation) autobalanceOn(z string) bool {
	for _, pz := range o.Pool.Zones {
		if pz.ID == z {
			return pz.AutobalanceEnabled
		}
	}
	return true
}
