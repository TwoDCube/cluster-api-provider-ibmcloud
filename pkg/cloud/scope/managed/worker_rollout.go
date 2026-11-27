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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file decides which worker a rollout replaces next, and whether its replace takes IBM's update. Five triggers
// make a worker due: its minor is behind the control plane's (only under the Automatic policy), it runs another
// operating system than the one IBM records for its pool and spec.operatingSystem names, and its Node joined before
// IBM's pool showed that one (whatever the policy, while IBM's replacements are seen to give it:
// OperatingSystemRollout), IBM offers it a newer fix pack (only under the Automatic policy), the control plane rotates
// the cluster's CA and its Node is older than the rotation's cutoff (whatever the policy: IBM refuses the rotate until
// every worker is replaced), or spec.rollout.after has passed and its Node is older (whatever the policy: CAPI
// MachineDeployment semantics). The policy decides both kinds of update alike: under Manual, the default, a newer minor
// and a newer fix pack are only reported, and spec.rollout.after is the owner's way to take them; under Automatic
// CAPIBM takes both. Every replace sends update=true, which lands on the control plane's minor
// (ReplaceWithUpdateLandsOnControlPlaneMinor), except the one replace that must not change the worker's version: a
// worker of a pool that is not Automatic, due only for a CA rotation, is replaced with update=false, which keeps its
// minor (ReplaceWithoutUpdateKeepsMinor), so that a CA rotation never upgrades a Manual pool. The functions are pure;
// the pool controller runs the replace through DecideDisruptionStep, one worker at a time.

// WorkerUpdateRolloutRequested is a worker whose Node was created before spec.rollout.after, once that time has
// passed. Such a worker is always replaced, whatever the policy and whether or not it has an update: rollout.after
// recycles workers that are up to date too, as a MachineDeployment's rolloutAfter does.
const WorkerUpdateRolloutRequested WorkerUpdateClass = "RolloutRequested"

// WorkerUpdateCARotationRequested is a worker whose Node was created before the cutoff of a CA rotation the control
// plane drives (status.certificateAuthority.rotation.replaceWorkersCreatedBefore, while IBM waits for the workers in
// ready_for_rotation): its certificates may come from the old CA, and IBM refuses the rotate to the new CA until every
// such worker is replaced (observed on IBM Cloud 2026-11-26, 400 Effc1). Such a worker is always replaced, whatever the
// policy, like a RolloutRequested one; a worker without a Node never is. The rotation asks for new certificates, not for
// a new version: when nothing else makes the worker due and its pool is not Automatic, the replace sends update=false
// (WorkerUpdateDecision.WithoutUpdate), so a Manual pool keeps its minor through the rotation.
const WorkerUpdateCARotationRequested WorkerUpdateClass = "CARotationRequested"

// WorkerUpdateOperatingSystemChanged is a worker that runs another operating system than IBM records for its pool
// (WorkerRunsOtherOperatingSystem): the pool's operating system was changed, and IBM moves a running worker to it only
// when it is replaced with update=true. Such a worker is due, whatever the policy, when OperatingSystemRollout.Replace
// holds and its Node joined before OperatingSystemRollout.Since: spec.operatingSystem names the pool's operating system
// (the change is the request; an omitted field is no opinion, and such a worker is only reported), and no worker IBM
// created since runs another one. A worker that reports no operating system yet (still provisioning) is never in this
// class. Because only update=true moves the operating system, and update=true lands on the control plane's minor
// (ReplaceWithUpdateLandsOnControlPlaneMinor), a worker of a Manual pool that is also a minor behind takes the control
// plane's minor with its new operating system: the change of spec.operatingSystem is the owner's request to replace the
// workers.
const WorkerUpdateOperatingSystemChanged WorkerUpdateClass = "OperatingSystemChanged"

// OperatingSystemRollout is what decides, for one pool, whether a worker is replaced for its operating system
// (WorkerUpdateOperatingSystemChanged). PlanOperatingSystemRollout builds it once per reconcile, so that every worker of
// the pool is classified against the same values.
type OperatingSystemRollout struct {
	// Pool is the operating system IBM records for the pool (ListWorkerPools); "" when IBM reports none, and then no
	// worker runs another one.
	Pool string

	// Replace is true when CAPIBM replaces the workers of the pool that run another operating system than Pool and whose
	// Node joined before Since: spec.operatingSystem names Pool (letter case aside), and NotApplied is empty.
	Replace bool

	// Since is when CAPIBM first observed IBM's pool on Pool (status.operatingSystemObservedTime). A Node that joined
	// before it belongs to a worker IBM created under another operating system of the pool; one that joined at or after
	// it belongs to a worker IBM created while the pool had Pool already, which a replacement would not change.
	Since time.Time

	// NotApplied are the IDs, sorted, of the workers of the pool that IBM is not removing, whose Node joined at or after
	// Since and that still run another operating system than Pool, while spec.operatingSystem names Pool: IBM did not
	// give a worker it created since the change the pool's operating system, so a replacement would not give it to the
	// others either. While there is one, Replace is false.
	NotApplied []string
}

// OperatingSystemRolloutInput is what PlanOperatingSystemRollout reads.
type OperatingSystemRolloutInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID; only its workers count.
	PoolID string

	// Desired is spec.operatingSystem; "" means no opinion.
	Desired string

	// Pool is the operating system IBM records for the pool (ListWorkerPools); "" when IBM reports none.
	Pool string

	// Since is status.operatingSystemObservedTime; the zero time when it is not recorded, and then no worker is replaced
	// for its operating system (no Node is known to have joined before the change).
	Since time.Time

	// NodeCreated maps a worker ID to the creationTimestamp of its Node. A worker without an entry has no Node (it has not
	// joined, or the workload cluster is not connected) and is neither replaced for its operating system nor counted in
	// NotApplied.
	NodeCreated map[string]time.Time
}

// PlanOperatingSystemRollout decides whether the workers of one pool are replaced for their operating system. It is
// pure. CAPIBM replaces workers for their operating system only for the one spec.operatingSystem names, and only once
// IBM's pool shows it (Desired equals Pool, letter case aside): an omitted spec.operatingSystem is no opinion, so a pool
// whose operating system was changed outside CAPIBM is only reported. And it replaces only a worker whose Node joined
// before IBM's pool showed that operating system (Since): a worker IBM created since then had the pool's operating
// system to get, so should one run another (IBM's replace with update=true did not move it, or IBM names the pool's and
// the worker's operating system differently), a replacement would not help either. Such a worker is NotApplied, and while
// there is one no worker of the pool is replaced for its operating system at all. That way CAPIBM replaces every worker
// at most once for one operating system, and stops after the first replacement IBM does not bring onto it: it never
// drains and replaces workers over and over for an operating system IBM's replacements do not give.
//
// Parameters:
//   - in: the workers, the pool's operating systems and the Nodes' creation times; see OperatingSystemRolloutInput.
func PlanOperatingSystemRollout(in OperatingSystemRolloutInput) OperatingSystemRollout {
	plan := OperatingSystemRollout{Pool: in.Pool, Since: in.Since}
	if in.Pool == "" || in.Desired == "" || !strings.EqualFold(in.Desired, in.Pool) || in.Since.IsZero() {
		return plan
	}
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || WorkerBeingRemoved(w) || !WorkerRunsOtherOperatingSystem(w, in.Pool) {
			continue
		}
		if created, joined := in.NodeCreated[w.ID]; joined && !created.IsZero() && !created.Before(in.Since) {
			plan.NotApplied = append(plan.NotApplied, w.ID)
		}
	}
	slices.Sort(plan.NotApplied)
	plan.Replace = len(plan.NotApplied) == 0
	return plan
}

// WorkerUpdateDecision is ClassifyWorkerUpdate's answer for one worker.
type WorkerUpdateDecision struct {
	// Class is the class the worker reports in messages and status: the first that matches in the order MinorBehind,
	// OperatingSystemChanged, PatchAvailable, CARotationRequested, RolloutRequested, else UpToDate.
	Class WorkerUpdateClass

	// Due is true when any class of the worker makes it due: MinorBehind and PatchAvailable under the Automatic policy,
	// OperatingSystemChanged while OperatingSystemRollout replaces it, CARotationRequested or RolloutRequested.
	Due bool

	// DueBecause is the first class, in the same order, that makes the worker due: the reason its replace reports.
	// "" when the worker is not due. It differs from Class for a worker a minor behind or with a newer fix pack under the
	// Manual policy that another trigger makes due (Class MinorBehind or PatchAvailable, DueBecause for example
	// RolloutRequested or CARotationRequested), and for a worker on another operating system that OperatingSystemRollout
	// does not replace but another class makes due.
	DueBecause WorkerUpdateClass

	// WithoutUpdate is true when the worker's replace sends update=false: the worker is due only because of a CA rotation
	// (no other trigger makes it due) and its pool's policy is not Automatic, and IBM keeps a worker's minor on such a
	// replace (ReplaceWithoutUpdateKeepsMinor). Every other replace sends update=true, which lands on the control
	// plane's minor (ReplaceWithUpdateLandsOnControlPlaneMinor): under Automatic the pool takes IBM's updates anyway,
	// and spec.rollout.after, a change of spec.operatingSystem and the update triggers themselves ask for them. Always
	// false when the worker is not due.
	WithoutUpdate bool
}

// MovesToControlPlaneMinor reports whether the worker's replace brings it onto the control plane's minor: it is due, a
// minor behind the control plane (Class MinorBehind), and its replace takes IBM's update (not WithoutUpdate), which
// lands on the control plane's minor (ReplaceWithUpdateLandsOnControlPlaneMinor).
func (d WorkerUpdateDecision) MovesToControlPlaneMinor() bool {
	return ReplaceWithUpdateLandsOnControlPlaneMinor && d.Due && d.Class == WorkerUpdateMinorBehind && !d.WithoutUpdate
}

// ClassifyWorkerUpdate classifies one worker for a rollout. It is pure.
//
// The worker is MinorBehind or PatchAvailable as UpdateAvailability says, OperatingSystemChanged when it runs another
// operating system than its pool (WorkerRunsOtherOperatingSystem), CARotationRequested when caCutoff is set and the
// worker's Node was created before it, and RolloutRequested when rolloutAfter is set and not after now and the worker's
// Node was created before rolloutAfter. With both time triggers, a worker is due when its Node is older than either,
// that is older than the later of the two. The reported class is the first match in the order MinorBehind,
// OperatingSystemChanged, PatchAvailable, CARotationRequested, RolloutRequested; the worker is due when any class makes
// it due: MinorBehind and PatchAvailable only under Automatic, OperatingSystemChanged when operatingSystem.Replace holds
// and its Node was created before operatingSystem.Since (whatever the policy), CARotationRequested and RolloutRequested
// always. So under Manual a worker a minor behind or with a newer fix pack is only reported, and with a passed
// rollout.after on an older Node it is due, with DueBecause RolloutRequested, as CAPI MachineDeployment semantics
// require. The replace of a worker that only the CA rotation makes due under a policy other than Automatic sends
// update=false (WithoutUpdate). A worker IBM lists as deleted is UpToDate and never due.
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
//   - controlPlaneMinor: the control plane's minor, as for UpdateAvailability.
//   - operatingSystem: the pool's OperatingSystemRollout (PlanOperatingSystemRollout); its Pool "" means IBM reports no
//     operating system for the pool, and then no worker is OperatingSystemChanged.
//   - policy: the pool's spec.workerUpdates.policy; "" means Manual, the API's documented default.
//   - rolloutAfter: the pool's spec.rollout.after; the zero time means unset.
//   - caCutoff: the cutoff of a CA rotation the control plane drives while IBM waits for the workers
//     (CARotationCutoff); the zero time means none.
//   - nodeCreated: the creationTimestamp of the worker's Node, found through ClusterCache by its provider ID; the zero
//     time means that the worker has no Node, and such a worker is never RolloutRequested or CARotationRequested (there
//     is nothing older to recycle, and a worker still joining must not be replaced) nor due for its operating system.
//   - now: the controller's clock reading.
//
// It returns an error naming the argument to fix when policy is not "", Manual or Automatic, or now is zero.
func ClassifyWorkerUpdate(w kubernetesservice.Worker, controlPlaneMinor ibmversion.Minor, operatingSystem OperatingSystemRollout,
	policy infrav1.WorkerUpdatePolicy, rolloutAfter, caCutoff, nodeCreated, now time.Time) (WorkerUpdateDecision, error) {
	if err := validateRolloutSettings(policy, now); err != nil {
		return WorkerUpdateDecision{}, err
	}
	listed := w.ActualState != WorkerStateDeleted && !nodeCreated.IsZero()
	t := workerTriggers{
		availability:         UpdateAvailability(w, controlPlaneMinor),
		otherOperatingSystem: WorkerRunsOtherOperatingSystem(w, operatingSystem.Pool),
		automatic:            policy == infrav1.WorkerUpdatePolicyAutomatic,
		caRotationRequested:  listed && !caCutoff.IsZero() && nodeCreated.Before(caCutoff),
		rolloutRequested:     listed && !rolloutAfter.IsZero() && !rolloutAfter.After(now) && nodeCreated.Before(rolloutAfter),
	}
	t.operatingSystemDue = t.otherOperatingSystem && operatingSystem.Replace && !nodeCreated.IsZero() &&
		nodeCreated.Before(operatingSystem.Since)
	decision := WorkerUpdateDecision{Class: t.class(), DueBecause: t.dueBecause()}
	decision.Due = decision.DueBecause != ""
	decision.WithoutUpdate = decision.Due && t.keepsVersion()
	return decision, nil
}

// workerTriggers are the triggers ClassifyWorkerUpdate found for one worker. They are kept apart from the two orders
// that read them (class and dueBecause), so that each order is one plain list.
type workerTriggers struct {
	// availability is UpdateAvailability's answer.
	availability WorkerUpdateClass
	// otherOperatingSystem is true when the worker runs another operating system than its pool.
	otherOperatingSystem bool
	// operatingSystemDue is true when the pool's OperatingSystemRollout replaces the worker for its operating system.
	operatingSystemDue bool
	// automatic is true under the Automatic policy, which makes MinorBehind and PatchAvailable due.
	automatic bool
	// caRotationRequested is true when the worker's Node is older than the CA rotation's cutoff.
	caRotationRequested bool
	// rolloutRequested is true when spec.rollout.after has passed and the worker's Node is older.
	rolloutRequested bool
}

// class returns the class the worker reports: the first match in the order MinorBehind, OperatingSystemChanged,
// PatchAvailable, CARotationRequested, RolloutRequested, else UpToDate.
func (t workerTriggers) class() WorkerUpdateClass {
	switch {
	case t.availability == WorkerUpdateMinorBehind:
		return t.availability
	case t.otherOperatingSystem:
		return WorkerUpdateOperatingSystemChanged
	case t.availability != WorkerUpdateUpToDate:
		return t.availability
	case t.caRotationRequested:
		return WorkerUpdateCARotationRequested
	case t.rolloutRequested:
		return WorkerUpdateRolloutRequested
	default:
		return WorkerUpdateUpToDate
	}
}

// keepsVersion reports whether the worker's replace must keep its version (update=false): the CA rotation is the only
// trigger that makes it due, and the policy is not Automatic. Under Automatic the pool takes IBM's updates anyway, so
// the rotation's replace takes them too (one disruption instead of a second one for the update); every other trigger
// asks for the update itself (under any other policy a newer minor or fix pack is no trigger). Should IBM's replace
// without update not keep the minor (ReplaceWithoutUpdateKeepsMinor false), update=false would gain nothing, and every
// replace takes the update. It is meaningful only for a due worker.
func (t workerTriggers) keepsVersion() bool {
	return ReplaceWithoutUpdateKeepsMinor && t.caRotationRequested && !t.automatic && !t.operatingSystemDue &&
		!t.rolloutRequested
}

// dueBecause returns the first class, in the same order, that makes the worker due, "" when none does.
func (t workerTriggers) dueBecause() WorkerUpdateClass {
	switch {
	case t.availability == WorkerUpdateMinorBehind && t.automatic:
		return WorkerUpdateMinorBehind
	case t.operatingSystemDue:
		return WorkerUpdateOperatingSystemChanged
	case t.availability == WorkerUpdatePatchAvailable && t.automatic:
		return WorkerUpdatePatchAvailable
	case t.caRotationRequested:
		return WorkerUpdateCARotationRequested
	case t.rolloutRequested:
		return WorkerUpdateRolloutRequested
	default:
		return ""
	}
}

// validateRolloutSettings returns an error naming the first invalid rollout input.
//
// Parameters:
//   - policy: spec.workerUpdates.policy.
//   - now: the controller's clock reading.
func validateRolloutSettings(policy infrav1.WorkerUpdatePolicy, now time.Time) error {
	switch policy {
	case "", infrav1.WorkerUpdatePolicyManual, infrav1.WorkerUpdatePolicyAutomatic:
	default:
		return fmt.Errorf("spec.workerUpdates.policy is %q; want %q (also when omitted) or %q", policy,
			infrav1.WorkerUpdatePolicyManual, infrav1.WorkerUpdatePolicyAutomatic)
	}
	if now.IsZero() {
		return errors.New("the rollout decision needs the controller clock's current time; now is not set")
	}
	return nil
}

// ReplacementCandidates is what PickReplacement reads.
type ReplacementCandidates struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID; only its workers are candidates. Required.
	PoolID string

	// ControlPlaneMinor is the control plane's minor, as for UpdateAvailability.
	ControlPlaneMinor ibmversion.Minor

	// OperatingSystem is the pool's OperatingSystemRollout (PlanOperatingSystemRollout); the zero value replaces no
	// worker for its operating system.
	OperatingSystem OperatingSystemRollout

	// Policy is the pool's spec.workerUpdates.policy; "" means Manual.
	Policy infrav1.WorkerUpdatePolicy

	// RolloutAfter is the pool's spec.rollout.after; the zero time means unset.
	RolloutAfter time.Time

	// CARotationCutoff is the cutoff of a CA rotation the control plane drives while IBM waits for the workers
	// (CARotationCutoff); the zero time means none.
	CARotationCutoff time.Time

	// NodeCreated maps a worker ID to the creationTimestamp of its Node, found through ClusterCache by provider ID. A
	// worker without an entry has no Node.
	NodeCreated map[string]time.Time

	// Now is the controller's clock reading. Required.
	Now time.Time
}

// ReplacementPick is the worker PickReplacement chose and why.
type ReplacementPick struct {
	// Worker is the worker to replace.
	Worker kubernetesservice.Worker

	// Decision is its ClassifyWorkerUpdate decision; Decision.DueBecause is the reason of the replace.
	Decision WorkerUpdateDecision
}

// PickReplacement returns the next due worker of the pool. It is pure. A candidate is a worker of the pool that
// ClassifyWorkerUpdate finds due and that IBM is not already removing or changing (WorkerBeingRemoved: deleting,
// deleted or a pending operation); among the candidates it picks in CAPIBM's own order, modelled on the one IBM
// documents for the workers a pool resize removes (unhealthy first, older versions first) but not the same (IBM ranks
// states, then health; the class rule and the zone tie-break are CAPIBM's):
//
//  1. an unhealthy worker (not IsWorkerReady) first: replacing it restores capacity instead of taking it away;
//  2. a worker whose replace moves it onto the control plane's minor (WorkerUpdateDecision.MovesToControlPlaneMinor: a
//     minor behind, replaced with update=true, for whichever reason) before every other, because the control plane
//     minor moves on and a worker more than the allowed skew behind blocks the next control plane upgrade
//     (BlockedByWorkerSkew); then one due for OperatingSystemChanged, because the change of the pool's operating system
//     was asked for, and its replacement takes IBM's newest fix pack too;
//  3. the oldest kubeVersion.actual, a version that does not parse first;
//  4. the zone, then the worker ID, ascending, so that the choice is deterministic.
//
// Parameters:
//   - in: the workers and the pool's rollout settings; see ReplacementCandidates.
//
// It returns the pick and true, or false when no worker is due, and an error naming the field to fix when in is
// invalid.
func PickReplacement(in ReplacementCandidates) (ReplacementPick, bool, error) {
	if in.PoolID == "" {
		return ReplacementPick{}, false, errors.New("ReplacementCandidates.PoolID is empty; pass the " +
			"IBMCloudManagedMachinePool's status.poolID")
	}
	if err := validateRolloutSettings(in.Policy, in.Now); err != nil {
		return ReplacementPick{}, false, err
	}
	var candidates []ReplacementPick
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || WorkerBeingRemoved(w) {
			continue
		}
		decision, err := ClassifyWorkerUpdate(w, in.ControlPlaneMinor, in.OperatingSystem, in.Policy, in.RolloutAfter,
			in.CARotationCutoff, in.NodeCreated[w.ID], in.Now)
		if err != nil {
			return ReplacementPick{}, false, err
		}
		if decision.Due {
			candidates = append(candidates, ReplacementPick{Worker: w, Decision: decision})
		}
	}
	if len(candidates) == 0 {
		return ReplacementPick{}, false, nil
	}
	return slices.MinFunc(candidates, compareReplacementOrder), true, nil
}

// compareReplacementOrder orders two due workers so that the one PickReplacement replaces first sorts first.
//
// Parameters:
//   - a, b: the candidates to compare.
func compareReplacementOrder(a, b ReplacementPick) int {
	// compareBool orders false before true: an unhealthy worker (ready false) sorts first; then the class rank puts a
	// worker that moves onto the control plane's minor first and an OperatingSystemChanged worker second.
	return cmp.Or(
		compareBool(IsWorkerReady(a.Worker), IsWorkerReady(b.Worker)),
		cmp.Compare(replacementClassRank(a.Decision), replacementClassRank(b.Decision)),
		compareWorkerVersions(a.Worker, b.Worker),
		strings.Compare(a.Worker.Zone, b.Worker.Zone),
		strings.Compare(a.Worker.ID, b.Worker.ID),
	)
}

// replacementClassRank orders due workers for PickReplacement: a worker whose replace moves it onto the control plane's
// minor (MovesToControlPlaneMinor: under Automatic one due for MinorBehind, under Manual a worker a minor behind that
// spec.rollout.after or a change of the operating system replaces) first (0), then one due for OperatingSystemChanged
// (1), then every other (2: PatchAvailable, CARotationRequested, RolloutRequested, and a worker a minor behind that the
// CA rotation replaces with update=false, which keeps its minor), among which the worker version decides; a CA rotation
// needs every worker older than its cutoff replaced, so the order among those does not delay it. A worker that runs
// another operating system but is due for another reason (its operating system is not replaced, see
// OperatingSystemRollout) ranks by that reason.
//
// Parameters:
//   - d is the worker's WorkerUpdateDecision.
func replacementClassRank(d WorkerUpdateDecision) int {
	switch {
	case d.MovesToControlPlaneMinor():
		return 0
	case d.DueBecause == WorkerUpdateOperatingSystemChanged:
		return 1
	default:
		return 2
	}
}
