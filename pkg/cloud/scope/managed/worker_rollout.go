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

// This file decides which worker a rollout replaces next. Five triggers make a worker due: its minor is behind the
// control plane's, it runs another operating system than the one IBM records for its pool and spec.operatingSystem
// names, and its Node joined before IBM's pool showed that one (while IBM's replacements are seen to give it:
// OperatingSystemRollout), IBM offers it a newer fix pack, the control plane rotates the cluster's CA and IBM created it
// before the rotation's cutoff (IBM refuses the rotate until every such worker is replaced, also one that never joined
// the cluster as a Node: CreatedBeforeCARotationCutoff), each of these four only under the Automatic policy, or
// spec.rollout.after has passed and its Node is older, or, during such a CA rotation, IBM's listing of the workers places
// it before the cutoff and was taken no later than rollout.after (whatever the policy: CAPI MachineDeployment
// semantics). Manual stays manual:
// under Manual, the default, CAPIBM replaces no worker on its own, for whatever reason; a newer minor, a newer fix pack,
// another operating system and a CA rotation's cutoff are only reported, and spec.rollout.after is the owner's one way
// to replace the workers. Every replace sends update=true, which lands on the control plane's minor
// (ReplaceWithUpdateLandsOnControlPlaneMinor): under Automatic the pool takes IBM's updates anyway, and under Manual
// the replace is the owner's own request. The functions are pure; the pool controller runs the replace through
// DecideDisruptionStep, one worker at a time.

// WorkerUpdateRolloutRequested is a worker whose Node was created before spec.rollout.after, once that time has
// passed, or, while a CA rotation of the control plane waits for the workers, a worker IBM's listing of the workers
// places before the cutoff, with or without a Node, when that listing was taken no later than rollout.after
// (classifyWorker): IBM created it before the listing, so before rollout.after. Such a worker is always
// replaced, whatever the policy and whether or not it has an update: rollout.after recycles workers that are up to date
// too, as a MachineDeployment's rolloutAfter does.
const WorkerUpdateRolloutRequested WorkerUpdateClass = "RolloutRequested"

// WorkerUpdateCARotationRequested is a worker IBM created before the cutoff of a CA rotation the control plane drives
// (status.certificateAuthority.rotation.replaceWorkersCreatedBefore, the start of IBM's create step, while IBM waits
// for the workers in ready_for_rotation), by its Node or by IBM's listing of the cluster's workers at the rotation's
// start (CreatedBeforeCARotationCutoff): its certificates may come from the old CA, and IBM refuses the rotate to the
// new CA until every such worker is replaced, also one that never joined the cluster as a Node (observed on IBM Cloud
// 2026-11-26, 400 Effc1; Confirmed by the IKS API team, 2026-11-28). Under the Automatic policy such a worker is due,
// and CAPIBM replaces it with update=true like any other, a worker without a Node too. Under Manual CAPIBM
// replaces none on its own: the pool reports them (WorkersUpToDate CARotationWaitingForRollout, status.caRotation still
// counts them), the control plane names the pool on CertificateAuthorityUpToDate, and the owner's spec.rollout.after,
// set to a time at or after the rotation's rollout time (the cutoff, or the later time of the listing,
// caRotationRolloutFrom), replaces them (RolloutRequested, update=true). IBM's rotate waits until every
// pool reports none left.
const WorkerUpdateCARotationRequested WorkerUpdateClass = "CARotationRequested"

// WorkerUpdateOperatingSystemChanged is a worker that runs another operating system than IBM records for its pool
// (WorkerRunsOtherOperatingSystem): the pool's operating system was changed, and IBM moves a running worker to it only
// when it is replaced with update=true. Such a worker is due under the Automatic policy when
// OperatingSystemRollout.Replace holds and its Node joined before OperatingSystemRollout.Since: spec.operatingSystem
// names the pool's operating system (the change is the request; an omitted field is no opinion, and such a worker is
// only reported), and no worker IBM created since runs another one. A worker that reports no operating system yet
// (still provisioning) is never in this class. Under Manual the change sets the pool's operating system and nothing
// more: CAPIBM replaces no worker for it on its own, the pool reports the workers (WorkersUpToDate
// OperatingSystemUpdateAvailable), and the owner's spec.rollout.after replaces them (RolloutRequested, update=true,
// which also brings a worker a minor behind onto the control plane's minor, ReplaceWithUpdateLandsOnControlPlaneMinor).
const WorkerUpdateOperatingSystemChanged WorkerUpdateClass = "OperatingSystemChanged"

// OperatingSystemRollout is what decides, for one pool, whether a worker is replaced for its operating system
// (WorkerUpdateOperatingSystemChanged). PlanOperatingSystemRollout builds it once per reconcile, so that every worker of
// the pool is classified against the same values.
type OperatingSystemRollout struct {
	// Pool is the operating system IBM records for the pool (ListWorkerPools); "" when IBM reports none, and then no
	// worker runs another one.
	Pool string

	// Replace is true when the workers of the pool that run another operating system than Pool and whose Node joined
	// before Since are to be replaced for it: spec.operatingSystem names Pool (letter case aside), and NotApplied is
	// empty. Who replaces them is the policy's: CAPIBM under Automatic (OperatingSystemChanged is due), the owner's
	// spec.rollout.after under Manual (the workers are only reported until then).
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

// PlanOperatingSystemRollout decides whether the workers of one pool are to be replaced for their operating system (by
// CAPIBM under the Automatic policy, by the owner's spec.rollout.after under Manual: ClassifyWorkerUpdate applies the
// policy). It is pure. Workers are replaced for their operating system only for the one spec.operatingSystem names,
// and only once IBM's pool shows it (Desired equals Pool, letter case aside): an omitted spec.operatingSystem is no
// opinion, so a pool whose operating system was changed outside CAPIBM is only reported. And it replaces only a worker
// whose Node joined before IBM's pool showed that operating system (Since): a worker IBM created since then had the
// pool's operating system to get, so should one run another (IBM's replace with update=true did not move it, or IBM
// names the pool's and the worker's operating system differently), a replacement would not help either. Such a worker
// is NotApplied, and while there is one no worker of the pool is replaced for its operating system at all. That way
// CAPIBM replaces every worker at most once for one operating system, and stops after the first replacement IBM does
// not bring onto it: it never drains and replaces workers over and over for an operating system IBM's replacements do
// not give.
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

// WorkerUpdateDecision is ClassifyWorkerUpdate's answer for one worker. Its replace always sends update=true: no
// replace of CAPIBM's keeps a worker's version.
type WorkerUpdateDecision struct {
	// Class is the class the worker reports in messages and status: the first that matches in the order MinorBehind,
	// OperatingSystemChanged, PatchAvailable, CARotationRequested, RolloutRequested, else UpToDate.
	Class WorkerUpdateClass

	// Due is true when any class of the worker makes it due: MinorBehind, PatchAvailable, CARotationRequested and
	// OperatingSystemChanged (while OperatingSystemRollout replaces it) under the Automatic policy, and RolloutRequested
	// whatever the policy.
	Due bool

	// DueBecause is the first class, in the same order, that makes the worker due: the reason its replace reports.
	// "" when the worker is not due. It differs from Class for a worker that the Manual policy only reports for its
	// minor, fix pack, operating system or CA rotation and that a passed spec.rollout.after makes due (DueBecause
	// RolloutRequested), and for a worker on another operating system that OperatingSystemRollout does not replace but
	// another class makes due.
	DueBecause WorkerUpdateClass

	// WithoutNode is true when the Nodes of the pool's workers were read and this worker has none: it never joined the
	// cluster, or its Node is gone. Such a worker adds no capacity, and while it is not replaced it holds the replace of
	// every other worker of the pool (DisruptionGates.OthersAvailable; one the CA rotation counts and replaces holds none,
	// RolloutSummary.ReplacedWithoutNode), so PickReplacement takes it, when it is due, with the unhealthy ones first. It
	// is false while the Nodes are not read.
	WithoutNode bool
}

// MovesToControlPlaneMinor reports whether the worker's replace brings it onto the control plane's minor: it is due and
// a minor behind the control plane (Class MinorBehind), and its replace, like every replace of CAPIBM's, takes IBM's
// update, which lands on the control plane's minor (ReplaceWithUpdateLandsOnControlPlaneMinor).
func (d WorkerUpdateDecision) MovesToControlPlaneMinor() bool {
	return ReplaceWithUpdateLandsOnControlPlaneMinor && d.Due && d.Class == WorkerUpdateMinorBehind
}

// ClassifyWorkerUpdate classifies one worker for a rollout by its Node alone. It is pure. It is classifyWorker without
// IBM's listing of the cluster's workers at the start of a CA rotation (CARotationListing), so a worker without a Node
// is never CARotationRequested or RolloutRequested here; PickReplacement and SummarizeRollout, which decide the pool's
// rollout, add the listing.
//
// The worker is MinorBehind or PatchAvailable as UpdateAvailability says, OperatingSystemChanged when it runs another
// operating system than its pool (WorkerRunsOtherOperatingSystem), CARotationRequested when caCutoff is set and the
// worker's Node was created before it, and RolloutRequested when rolloutAfter is set and not after now and the worker's
// Node was created before rolloutAfter. With both time triggers, a worker is due when its Node is older than either,
// that is older than the later of the two. The reported class is the first match in the order MinorBehind,
// OperatingSystemChanged, PatchAvailable, CARotationRequested, RolloutRequested; the worker is due when any class makes
// it due: MinorBehind, PatchAvailable and CARotationRequested only under Automatic, OperatingSystemChanged only under
// Automatic and when operatingSystem.Replace holds and its Node was created before operatingSystem.Since, and
// RolloutRequested always. So under Manual nothing but a passed rollout.after on an older Node makes a worker due
// (DueBecause RolloutRequested, as CAPI MachineDeployment semantics require): a worker a minor behind, with a newer fix
// pack, on another operating system or older than a CA rotation's cutoff is only reported. A worker IBM lists as
// deleted is UpToDate and never due.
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
//     time means that the worker has no Node, and such a worker is never RolloutRequested or CARotationRequested here
//     (there is nothing older to recycle, and a worker still joining must not be replaced) nor due for its operating
//     system.
//   - now: the controller's clock reading.
//
// It returns an error naming the argument to fix when policy is not "", Manual or Automatic, or now is zero.
func ClassifyWorkerUpdate(w kubernetesservice.Worker, controlPlaneMinor ibmversion.Minor, operatingSystem OperatingSystemRollout,
	policy infrav1.WorkerUpdatePolicy, rolloutAfter, caCutoff, nodeCreated, now time.Time) (WorkerUpdateDecision, error) {
	return classifyWorker(workerClassification{worker: w, controlPlaneMinor: controlPlaneMinor, operatingSystem: operatingSystem,
		policy: policy, rolloutAfter: rolloutAfter, caCutoff: caCutoff, nodeCreated: nodeCreated, now: now})
}

// workerClassification is what classifyWorker reads of one worker: ClassifyWorkerUpdate's arguments, and IBM's listing
// of the cluster's workers at the start of a CA rotation with whether the Nodes were read.
type workerClassification struct {
	// worker is the worker as ListWorkers returned it.
	worker kubernetesservice.Worker
	// controlPlaneMinor is the control plane's minor, as for UpdateAvailability.
	controlPlaneMinor ibmversion.Minor
	// operatingSystem is the pool's OperatingSystemRollout (PlanOperatingSystemRollout).
	operatingSystem OperatingSystemRollout
	// policy is the pool's spec.workerUpdates.policy; "" means Manual.
	policy infrav1.WorkerUpdatePolicy
	// rolloutAfter is the pool's spec.rollout.after; the zero time means unset.
	rolloutAfter time.Time
	// caCutoff is the cutoff of the CA rotation the control plane drives while IBM waits for the workers
	// (CARotationCutoff); the zero time means none.
	caCutoff time.Time
	// caListing is IBM's listing of the cluster's workers at the start of the CA rotation (CARotationListing); the zero
	// value when the control plane recorded none, and then only the Node tells.
	caListing CARotationListing
	// nodeCreated is the creationTimestamp of the worker's Node; the zero time means none, or not read.
	nodeCreated time.Time
	// nodesListed is true when the Nodes of the pool's workers were read, so that a zero nodeCreated means that the
	// worker has no Node (CreatedBeforeCARotationCutoff).
	nodesListed bool
	// now is the controller's clock reading.
	now time.Time
}

// classifyWorker classifies one worker for a rollout as ClassifyWorkerUpdate does, with IBM's listing of the cluster's
// workers at the start of a CA rotation added. It is pure. A worker is CARotationRequested when IBM created it before
// the cutoff by the best evidence CAPIBM has (CreatedBeforeCARotationCutoff: its Node, or the listing, which also
// covers a worker that never joined the cluster as a Node, because IBM's rotate counts every worker it lists). And it is
// RolloutRequested when spec.rollout.after has passed and the worker was created before it: its Node was, or the CA
// rotation counts it by the listing and the listing was taken no later than rollout.after (IBM created every worker of
// the listing before the listing's time, CARotationListing.CreatedBefore). That second case is how a Manual pool's
// spec.rollout.after, set at or after the time the pool's message names (caRotationRolloutFrom: the cutoff, or the
// listing's time when it is later), replaces also the workers that never joined, so that the rotation does not wait on
// them for good (a worker IBM keeps changing, such as one IBM keeps provision_pending while its subnet has no free
// address, still holds every removal of the cluster until IBM settles it, its own replacement included: CheckDisruption
// rule 1). The listing's time, not the cutoff, bounds it: a late listing (taken once IBM waits for the workers, when
// CAPIBM did not see the create step, for example after a clusterctl move) lies after the cutoff and also holds the
// workers IBM created in between, so a rollout.after between the two would otherwise replace a worker IBM created after
// it, which the field never does; a listing taken during the create step lies before the cutoff, which the pool's
// message then names. Without a CA rotation a worker without a Node is never RolloutRequested (no date says that it is
// older than rollout.after, and a worker still joining must not be replaced).
//
// Parameters:
//   - in: the worker and its pool's settings; see workerClassification.
//
// It returns an error naming the argument to fix when the policy is not "", Manual or Automatic, or now is zero.
func classifyWorker(in workerClassification) (WorkerUpdateDecision, error) {
	if err := validateRolloutSettings(in.policy, in.now); err != nil {
		return WorkerUpdateDecision{}, err
	}
	w, nodeCreated := in.worker, in.nodeCreated
	listed := w.ActualState != WorkerStateDeleted && !nodeCreated.IsZero()
	caCreatedBefore := CreatedBeforeCARotationCutoff(w, in.caCutoff, in.caListing, nodeCreated, in.nodesListed)
	rolloutPassed := !in.rolloutAfter.IsZero() && !in.rolloutAfter.After(in.now)
	t := workerTriggers{
		availability:         UpdateAvailability(w, in.controlPlaneMinor),
		otherOperatingSystem: WorkerRunsOtherOperatingSystem(w, in.operatingSystem.Pool),
		automatic:            in.policy == infrav1.WorkerUpdatePolicyAutomatic,
		caRotationRequested:  caCreatedBefore,
		rolloutRequested: rolloutPassed && ((listed && nodeCreated.Before(in.rolloutAfter)) ||
			(caCreatedBefore && in.caListing.CreatedBefore(w.ID, in.rolloutAfter))),
	}
	t.operatingSystemDue = t.otherOperatingSystem && in.operatingSystem.Replace && !nodeCreated.IsZero() &&
		nodeCreated.Before(in.operatingSystem.Since)
	decision := WorkerUpdateDecision{Class: t.class(), DueBecause: t.dueBecause(),
		WithoutNode: in.nodesListed && nodeCreated.IsZero() && w.ActualState != WorkerStateDeleted}
	decision.Due = decision.DueBecause != ""
	return decision, nil
}

// CARotationListing is IBM's listing of the cluster's workers that the control plane recorded for the CA rotation it
// drives (status.certificateAuthority.rotation.workers), as a pool reads it (CARotationListingOf). IBM reports no
// creation date for a worker (CARotationMaxListedWorkers), and IBM's rotate waits for every worker it lists that it
// created before the cutoff, also one that never joined the cluster as a Node (Confirmed by the IKS API team,
// 2026-11-28); the listing is CAPIBM's record of which workers IBM had created when the rotation began.
type CARotationListing struct {
	// DuringCreate is true when the control plane listed the workers while IBM ran the rotation's create step, before the
	// cutoff (the end of the create step, CARotationReplaceWorkersCutoff): every worker in the listing then counts as
	// created before the cutoff, so that a worker IBM was creating when the rotation began, whose Node joined after the
	// cutoff or never, is replaced too. The control plane lists at its first look at the create step: seconds after IBM's
	// trigger when it sent the createCA itself, later when it first sees the step later (the controller was down, the
	// first listings failed, or the rotation was started outside CAPIBM, which it drives once it sees it). A Manual pool's
	// spec.rollout.after replaces a listed worker only when it lies at or after ListTime (CreatedBefore).
	DuringCreate bool

	// ListTime is when the control plane listed the workers (status.certificateAuthority.rotation.workers.listTime):
	// IBM created every worker of the listing before it. The zero time when the control plane has recorded no listing.
	ListTime time.Time

	// WorkerIDs are the IDs IBM listed and did not report deleted, sorted; empty when IBM listed none, when the listing
	// was too long to record (CARotationMaxListedWorkers), or when the control plane has recorded none (yet).
	WorkerIDs []string
}

// has reports whether the listing holds worker id. id is the worker ID.
func (l CARotationListing) has(id string) bool {
	_, found := slices.BinarySearch(l.WorkerIDs, id)
	return found
}

// CreatedBefore reports whether the listing proves that IBM created worker id before t: the listing holds the worker
// and was taken no later than t. A listing without a time (none recorded) proves nothing. It is pure.
//
// Parameters:
//   - id: the worker ID.
//   - t: the time, for example spec.rollout.after.
func (l CARotationListing) CreatedBefore(id string, t time.Time) bool {
	return !l.ListTime.IsZero() && !l.ListTime.After(t) && l.has(id)
}

// CreatedBeforeCARotationCutoff reports whether IBM created worker w before the cutoff of the CA rotation the control
// plane drives, by the best evidence CAPIBM has, because IBM reports no creation date for a worker. It is pure. In this
// order:
//
//  1. no cutoff, or a worker IBM lists as deleted: no;
//  2. its Node was created before the cutoff: yes (a Node joins after IBM created its worker);
//  3. the listing does not hold the worker: no (IBM created it after the listing; when the listing was taken during the
//     create step and IBM created the worker before the step ended, its Node, if it joined by then, decided above,
//     and one that joins later or never is not counted, CARotationReplaceWorkersCutoff);
//  4. the listing was taken during the create step (DuringCreate), before the cutoff (the end of the step): yes,
//     whatever its Node (IBM created every listed worker before the cutoff, also one it was creating when the rotation
//     began, whose Node joined after the cutoff or never, which would otherwise stall the rotation on IBM's Effc1);
//  5. otherwise (a listing taken once IBM waited for the workers, because CAPIBM did not see the create step): yes only
//     for a worker that never joined, that is one without a Node (nodesListed) that IBM is no longer creating
//     (IsWorkerTransitional false: deployed without ever joining, or failed for good). Such a worker may also have been
//     created after the cutoff; it is broken either way, and replacing it once costs less than a rotation that waits on
//     it for good. A worker with a Node is judged by the Node alone (as in 2), so that the workers another management
//     cluster replaced before a clusterctl move are not replaced again; one that IBM was creating when the rotation
//     began and whose Node joined after the cutoff is then missed, IBM refuses the rotate (400 Effc1), and the control
//     plane's condition quotes IBM's answer.
//
// Parameters:
//   - w: the worker as ListWorkers returned it.
//   - cutoff: the CA rotation's cutoff (CARotationCutoff); the zero time means none.
//   - listing: IBM's listing of the cluster's workers at the rotation's start; the zero value means none.
//   - nodeCreated: the creationTimestamp of the worker's Node; the zero time means none or not read.
//   - nodesListed: true when the Nodes of the pool's workers were read, so that a zero nodeCreated means no Node.
func CreatedBeforeCARotationCutoff(w kubernetesservice.Worker, cutoff time.Time, listing CARotationListing, nodeCreated time.Time,
	nodesListed bool) bool {
	switch {
	case cutoff.IsZero() || w.ActualState == WorkerStateDeleted:
		return false
	case !nodeCreated.IsZero() && nodeCreated.Before(cutoff):
		return true
	case !listing.has(w.ID):
		return false
	case listing.DuringCreate:
		return true
	default:
		return nodesListed && nodeCreated.IsZero() && !IsWorkerTransitional(w)
	}
}

// workerTriggers are the triggers ClassifyWorkerUpdate found for one worker. They are kept apart from the two orders
// that read them (class and dueBecause), so that each order is one plain list.
type workerTriggers struct {
	// availability is UpdateAvailability's answer.
	availability WorkerUpdateClass
	// otherOperatingSystem is true when the worker runs another operating system than its pool.
	otherOperatingSystem bool
	// operatingSystemDue is true when the pool's OperatingSystemRollout replaces the worker for its operating system, so
	// that it is due under the Automatic policy.
	operatingSystemDue bool
	// automatic is true under the Automatic policy, the only one under which CAPIBM replaces workers on its own: it makes
	// MinorBehind, OperatingSystemChanged, PatchAvailable and CARotationRequested due.
	automatic bool
	// caRotationRequested is true when IBM created the worker before the CA rotation's cutoff
	// (CreatedBeforeCARotationCutoff).
	caRotationRequested bool
	// rolloutRequested is true when spec.rollout.after has passed and the worker was created before it: its Node, or the
	// CA rotation counts it by IBM's listing and the listing was taken no later than rollout.after.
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

// dueBecause returns the first class, in the same order, that makes the worker due, "" when none does. Manual stays
// manual: under any policy but Automatic only a passed spec.rollout.after makes a worker due, also one that the CA
// rotation or the pool's operating system waits for (that worker is reported until the owner sets it).
func (t workerTriggers) dueBecause() WorkerUpdateClass {
	switch {
	case t.availability == WorkerUpdateMinorBehind && t.automatic:
		return WorkerUpdateMinorBehind
	case t.operatingSystemDue && t.automatic:
		return WorkerUpdateOperatingSystemChanged
	case t.availability == WorkerUpdatePatchAvailable && t.automatic:
		return WorkerUpdatePatchAvailable
	case t.caRotationRequested && t.automatic:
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

	// CARotationListing is IBM's listing of the cluster's workers at the start of that CA rotation
	// (CARotationListingOf), which tells the workers IBM created before the cutoff besides their Nodes; the zero value
	// when the control plane recorded none.
	CARotationListing CARotationListing

	// NodeCreated maps a worker ID to the creationTimestamp of its Node, found through ClusterCache by provider ID. A
	// worker without an entry has no Node.
	NodeCreated map[string]time.Time

	// NodesListed is true when NodeCreated holds the Node of every worker of the pool that has one (the workload cluster
	// was read); false while it is not connected, and then a worker without an entry is not taken for one without a
	// Node by the CA rotation's listing (CreatedBeforeCARotationCutoff).
	NodesListed bool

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
//  1. an unhealthy worker (not IsWorkerReady) or one without a Node (WorkerUpdateDecision.WithoutNode, a worker that
//     never joined) first: replacing it restores capacity instead of taking it away, and while it is left every other
//     replace of the pool waits for it (DisruptionGates.OthersAvailable), unless the CA rotation counts and replaces it
//     (RolloutSummary.ReplacedWithoutNode);
//  2. a worker whose replace moves it onto the control plane's minor (WorkerUpdateDecision.MovesToControlPlaneMinor: a
//     minor behind, due for whichever reason, and replaced with update=true like every worker) before every other,
//     because the control plane minor moves on and a worker more than the allowed skew behind blocks the next control
//     plane upgrade (BlockedByWorkerSkew); then one due for OperatingSystemChanged (under Automatic), because the
//     change of the pool's operating system was asked for, and its replacement takes IBM's newest fix pack too;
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
		decision, err := classifyWorker(in.classification(w))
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
	// compareBool orders false before true: an unhealthy worker or one without a Node (available false) sorts first;
	// then the class rank puts a worker that moves onto the control plane's minor first and an OperatingSystemChanged
	// worker second.
	available := func(p ReplacementPick) bool { return IsWorkerReady(p.Worker) && !p.Decision.WithoutNode }
	return cmp.Or(
		compareBool(available(a), available(b)),
		cmp.Compare(replacementClassRank(a.Decision), replacementClassRank(b.Decision)),
		compareWorkerVersions(a.Worker, b.Worker),
		strings.Compare(a.Worker.Zone, b.Worker.Zone),
		strings.Compare(a.Worker.ID, b.Worker.ID),
	)
}

// replacementClassRank orders due workers for PickReplacement: a worker whose replace moves it onto the control plane's
// minor (MovesToControlPlaneMinor: under Automatic one due for MinorBehind, under Manual a worker a minor behind that
// spec.rollout.after replaces) first (0), then one due for OperatingSystemChanged (1, only under Automatic), then
// every other (2: PatchAvailable, CARotationRequested, RolloutRequested), among which the worker version decides; a CA
// rotation needs every worker older than its cutoff replaced, so the order among those does not delay it. A worker
// that runs another operating system but is due for another reason (CAPIBM does not replace it for its operating
// system: under Manual, or see OperatingSystemRollout) ranks by that reason.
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

// classification returns what classifyWorker reads of worker w of the pool in.
//
// Parameters:
//   - w: a worker of the pool.
func (in ReplacementCandidates) classification(w kubernetesservice.Worker) workerClassification {
	return workerClassification{worker: w, controlPlaneMinor: in.ControlPlaneMinor, operatingSystem: in.OperatingSystem, policy: in.Policy,
		rolloutAfter: in.RolloutAfter, caCutoff: in.CARotationCutoff, caListing: in.CARotationListing,
		nodeCreated: in.NodeCreated[w.ID], nodesListed: in.NodesListed, now: in.Now}
}
