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
	"testing"
	"time"

	. "github.com/onsi/gomega"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// rolloutNow is the fixed clock reading of the rollout tests.
func rolloutNow() time.Time {
	return time.Date(2026, 11, 20, 9, 0, 0, 0, time.UTC)
}

func TestClassifyWorkerUpdate(t *testing.T) {
	now := rolloutNow()
	upToDate := loadWorkers(t, "iks-getWorkers-normal.json")[0] // 1.36.5_1540, target equal (as captured on IBM Cloud)
	minorBehind := versioned(upToDate, "1.35.9_1530", "1.35.9_1530")
	patch := versioned(upToDate, "1.36.5_1540", "1.36.5_1545")
	controlPlane := mustMinor(t, "1.36")
	olderNode, newerNode := now.Add(-48*time.Hour), now.Add(-time.Hour)
	passed, future := now.Add(-2*time.Hour), now.Add(time.Hour)
	manual, automatic := infrav1.WorkerUpdatePolicyManual, infrav1.WorkerUpdatePolicyAutomatic
	// The captured worker runs UBUNTU_24_64, its pool's operating system; otherOS runs the one before.
	poolOS := "UBUNTU_24_64"
	withOS := func(w kubernetesservice.Worker, operatingSystem string) kubernetesservice.Worker {
		w.ActualOperatingSystem = operatingSystem
		return w
	}
	otherOS := withOS(upToDate, "UBUNTU_20_64")
	// IBM's pool was first seen on poolOS a day ago: olderNode joined before, newerNode after.
	osSince := now.Add(-24 * time.Hour)

	testCases := []struct {
		name   string
		worker kubernetesservice.Worker
		// noPoolOS makes IBM report no operating system for the pool; otherwise the pool runs poolOS.
		noPoolOS bool
		// osNotReplaced is an OperatingSystemRollout that does not replace (spec.operatingSystem omitted, or a worker
		// IBM created since the change runs another operating system); otherwise it replaces workers older than osSince.
		osNotReplaced bool
		policy        infrav1.WorkerUpdatePolicy
		rolloutAfter  time.Time
		caCutoff      time.Time
		nodeCreated   time.Time
		want          WorkerUpdateDecision
	}{
		{
			// The Manual policy holds minors as it holds fix packs: reported, never due on their own.
			name:   "worker minor below the control plane's is MinorBehind and only reported under Manual",
			worker: minorBehind, policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			name:   "worker minor below the control plane's is only reported when the policy is omitted",
			worker: minorBehind, policy: "", nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			name:   "a minor behind under Manual without a Node is only reported",
			worker: minorBehind, policy: manual, rolloutAfter: passed,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			name:   "a minor behind under Manual whose Node is newer than a passed rollout.after is only reported",
			worker: minorBehind, policy: manual, rolloutAfter: passed, nodeCreated: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			name:   "worker minor below the control plane's is due under Automatic",
			worker: minorBehind, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind},
		},
		{
			name:   "same minor with a newer fix pack under Manual is PatchAvailable, not due",
			worker: patch, policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable},
		},
		{
			name:   "same minor with a newer fix pack under Automatic is due",
			worker: patch, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable, Due: true, DueBecause: WorkerUpdatePatchAvailable},
		},
		{
			name:   "omitted policy is Manual",
			worker: patch, policy: "", nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable},
		},
		{
			name:   "rollout.after in the future is not due",
			worker: upToDate, policy: manual, rolloutAfter: future, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "rollout.after passed with an older Node is RolloutRequested and due",
			worker: upToDate, policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateRolloutRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "rollout.after passed with an older Node is due under Automatic too",
			worker: upToDate, policy: automatic, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateRolloutRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "rollout.after passed with a newer Node is not due",
			worker: upToDate, policy: manual, rolloutAfter: passed, nodeCreated: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "worker without a Node is never RolloutRequested",
			worker: upToDate, policy: manual, rolloutAfter: passed, nodeCreated: time.Time{},
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "worker without a Node with a fix pack under Manual is not due",
			worker: patch, policy: manual, rolloutAfter: passed, nodeCreated: time.Time{},
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable},
		},
		{
			// The reported class is the first match, but any class makes the worker due: a passed rollout.after recycles an
			// older Node under Manual too (CAPI MachineDeployment semantics).
			name:   "Manual patch with a passed rollout.after is due",
			worker: patch, policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "a minor behind under Manual is due through a passed rollout.after, with the update",
			worker: minorBehind, policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "worker in two classes reports and is due for the first",
			worker: minorBehind, policy: automatic, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind},
		},
		{
			name:   "automatic patch with a passed rollout.after is due for the patch",
			worker: patch, policy: automatic, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable, Due: true, DueBecause: WorkerUpdatePatchAvailable},
		},
		{
			name:   "rollout.after exactly now has passed",
			worker: upToDate, policy: manual, rolloutAfter: now, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateRolloutRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "a Node created exactly at rollout.after is not older",
			worker: upToDate, policy: manual, rolloutAfter: passed, nodeCreated: passed,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name: "a deleted worker is never due",
			worker: func() kubernetesservice.Worker {
				w := minorBehind
				w.ActualState = WorkerStateDeleted
				return w
			}(),
			policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			// Manual stays manual: the change of spec.operatingSystem sets the pool's operating system, and the owner's
			// spec.rollout.after replaces the workers.
			name:   "a worker on another operating system than its pool is OperatingSystemChanged and only reported under Manual",
			worker: otherOS, policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker on another operating system is only reported when the policy is omitted",
			worker: otherOS, policy: "", nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker on another operating system than its pool is due under Automatic",
			worker: otherOS, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a minor behind goes before another operating system under Automatic",
			worker: withOS(minorBehind, "UBUNTU_20_64"), policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind},
		},
		{
			name:   "a minor behind on another operating system is only reported under Manual",
			worker: withOS(minorBehind, "UBUNTU_20_64"), policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			// The owner's rollout.after replaces it with update=true, which brings both the pool's operating system and
			// the control plane's minor.
			name:   "a minor behind on another operating system under Manual is due through a passed rollout.after",
			worker: withOS(minorBehind, "UBUNTU_20_64"), policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "another operating system goes before a newer fix pack, also under Automatic",
			worker: withOS(patch, "UBUNTU_20_64"), policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "another operating system makes no Manual patch worker due",
			worker: withOS(patch, "UBUNTU_20_64"), policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "under Manual a passed rollout.after replaces a worker on another operating system",
			worker: otherOS, policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "under Automatic another operating system goes before a passed rollout.after",
			worker: otherOS, policy: automatic, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "another operating system in another letter case is the same",
			worker: withOS(upToDate, "ubuntu_24_64"), policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "a worker that reports no operating system yet is not due for it",
			worker: withOS(upToDate, ""), policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "a pool for which IBM reports no operating system makes no worker due for it",
			worker: otherOS, noPoolOS: true, policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "a worker on another operating system that the rollout does not replace is reported, never due for it",
			worker: otherOS, osNotReplaced: true, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker whose Node joined after IBM's pool showed its operating system is never due for it",
			worker: otherOS, policy: automatic, nodeCreated: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker whose Node joined just when IBM's pool showed its operating system is never due for it",
			worker: otherOS, policy: automatic, nodeCreated: now.Add(-24 * time.Hour),
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker without a Node is never due for its operating system",
			worker: otherOS, policy: automatic,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker the rollout does not replace for its operating system is due for a newer fix pack under Automatic",
			worker: withOS(patch, "UBUNTU_20_64"), osNotReplaced: true, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdatePatchAvailable},
		},
		{
			name:   "a worker the rollout does not replace for its operating system is due for a passed rollout.after",
			worker: otherOS, osNotReplaced: true, policy: manual, rolloutAfter: passed, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name: "a deleted worker on another operating system is never due",
			worker: func() kubernetesservice.Worker {
				w := otherOS
				w.ActualState = WorkerStateDeleted
				return w
			}(),
			policy: manual, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "an up-to-date worker without rollout.after is not due",
			worker: upToDate, policy: automatic, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		// The cutoff of a CA rotation the control plane drives: under Automatic every older Node is replaced; under Manual
		// CAPIBM replaces none on its own, and only a passed rollout.after the Node is older than makes it due. A Node
		// created at or after the cutoff, or no Node, is never CARotationRequested.
		{
			name:   "a Node older than the CA rotation cutoff is CARotationRequested and only reported under Manual",
			worker: upToDate, policy: manual, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested},
		},
		{
			name:   "a Node older than the CA rotation cutoff is only reported when the policy is omitted",
			worker: upToDate, policy: "", caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested},
		},
		{
			name:   "a Node older than the CA rotation cutoff is due under Automatic",
			worker: upToDate, policy: automatic, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateCARotationRequested},
		},
		{
			name:   "a Node created at the CA rotation cutoff is not older",
			worker: upToDate, policy: manual, caCutoff: newerNode, nodeCreated: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "a worker without a Node is never CARotationRequested",
			worker: upToDate, policy: manual, caCutoff: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		{
			name:   "a Manual patch older than the CA rotation cutoff is only reported",
			worker: patch, policy: manual, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable},
		},
		{
			// A CA rotation never replaces a worker of a Manual pool on its own, and so never upgrades one.
			name:   "a Manual worker a minor behind and older than the cutoff is only reported",
			worker: minorBehind, policy: manual, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind},
		},
		{
			name:   "an Automatic patch older than the CA rotation cutoff is due for the patch first",
			worker: patch, policy: automatic, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable, Due: true, DueBecause: WorkerUpdatePatchAvailable},
		},
		{
			name:   "an Automatic worker a minor behind and older than the cutoff is due for its minor first",
			worker: minorBehind, policy: automatic, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind},
		},
		{
			// The owner's rollout.after is how a Manual pool's workers are replaced for a CA rotation.
			name:   "under Manual a passed rollout.after replaces a Node older than the CA cutoff",
			worker: upToDate, policy: manual, rolloutAfter: passed, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "under Automatic the CA rotation goes before a passed rollout.after",
			worker: upToDate, policy: automatic, rolloutAfter: passed, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateCARotationRequested},
		},
		{
			name:   "a Manual worker a minor behind, older than the cutoff and a passed rollout.after, is due for the rollout",
			worker: minorBehind, policy: manual, rolloutAfter: passed, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			name:   "a Node between the cutoff and a later passed rollout.after is due for the rollout",
			worker: upToDate, policy: manual, rolloutAfter: passed, caCutoff: now.Add(-72 * time.Hour), nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateRolloutRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested},
		},
		{
			// rollout.after lies before the cutoff, and the Node is not older than it: under Manual nothing replaces it.
			name:   "under Manual a Node between a passed rollout.after and a later cutoff is only reported",
			worker: upToDate, policy: manual, rolloutAfter: now.Add(-72 * time.Hour), caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested},
		},
		{
			name:   "under Automatic a Node between a passed rollout.after and a later cutoff is due for the rotation",
			worker: upToDate, policy: automatic, rolloutAfter: now.Add(-72 * time.Hour), caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateCARotationRequested},
		},
		{
			name: "a deleted worker is never due for the rotation",
			worker: func() kubernetesservice.Worker {
				w := upToDate
				w.ActualState = WorkerStateDeleted
				return w
			}(),
			policy: manual, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate},
		},
		// A CA rotation and a change of the pool's operating system at once: under Automatic the operating system goes
		// first, and one replacement serves both; a worker whose operating system is not replaced still goes for the CA.
		// Under Manual neither makes the worker due.
		{
			name:   "under Automatic a worker on another operating system and older than the CA cutoff is due for its operating system",
			worker: otherOS, policy: automatic, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "under Manual a worker on another operating system and older than the CA cutoff is only reported",
			worker: otherOS, policy: manual, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged},
		},
		{
			name:   "a worker on another operating system that is not replaced for it is due for the CA rotation under Automatic",
			worker: otherOS, osNotReplaced: true, policy: automatic, caCutoff: newerNode, nodeCreated: olderNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateCARotationRequested},
		},
		{
			name:   "a worker on another operating system that joined after the change is due for the CA rotation under Automatic",
			worker: otherOS, policy: automatic, caCutoff: now.Add(-time.Minute), nodeCreated: newerNode,
			want: WorkerUpdateDecision{Class: WorkerUpdateOperatingSystemChanged, Due: true, DueBecause: WorkerUpdateCARotationRequested},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			plan := OperatingSystemRollout{Pool: poolOS, Replace: !tc.osNotReplaced, Since: osSince}
			if tc.noPoolOS {
				plan.Pool = ""
			}
			got, err := ClassifyWorkerUpdate(tc.worker, controlPlane, plan, tc.policy, tc.rolloutAfter, tc.caCutoff, tc.nodeCreated, now)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestPlanOperatingSystemRollout(t *testing.T) {
	now := rolloutNow()
	since := now.Add(-24 * time.Hour)
	before, after := since.Add(-time.Hour), since.Add(time.Hour)
	worker := func(id, operatingSystem string) kubernetesservice.Worker {
		w := rolloutWorker(id, "z1", "1.36.5_1540")
		w.ActualOperatingSystem = operatingSystem
		return w
	}
	removing := worker("w3", "UBUNTU_20_64")
	removing.PendingOperation = "delete"
	otherPool := worker("o1", "UBUNTU_20_64")
	otherPool.PoolID = "p2"
	workers := []kubernetesservice.Worker{worker("w1", "UBUNTU_20_64"), worker("w2", "UBUNTU_24_64"), removing, otherPool,
		worker("w4", "UBUNTU_20_64")}
	for _, tc := range []struct {
		name    string
		desired string
		pool    string
		since   time.Time
		created map[string]time.Time
		want    OperatingSystemRollout
	}{
		{name: "spec.operatingSystem names the pool's and every worker on another one joined before: replaced",
			desired: "UBUNTU_24_64", pool: "UBUNTU_24_64", since: since,
			created: map[string]time.Time{"w1": before, "w2": after, "w3": after, "o1": after},
			want:    OperatingSystemRollout{Pool: "UBUNTU_24_64", Replace: true, Since: since}},
		{name: "letter case aside", desired: "ubuntu_24_64", pool: "UBUNTU_24_64", since: since,
			created: map[string]time.Time{"w1": before},
			want:    OperatingSystemRollout{Pool: "UBUNTU_24_64", Replace: true, Since: since}},
		{name: "a worker on another operating system that joined after the change: NotApplied, nothing replaced",
			desired: "UBUNTU_24_64", pool: "UBUNTU_24_64", since: since,
			created: map[string]time.Time{"w1": before, "w4": after},
			want:    OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: since, NotApplied: []string{"w4"}}},
		{name: "one that joined just at the change counts as after it", desired: "UBUNTU_24_64", pool: "UBUNTU_24_64", since: since,
			created: map[string]time.Time{"w1": since, "w4": since},
			want:    OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: since, NotApplied: []string{"w1", "w4"}}},
		{name: "workers IBM removes and workers of other pools are no evidence", desired: "UBUNTU_24_64", pool: "UBUNTU_24_64",
			since: since, created: map[string]time.Time{"w3": after, "o1": after},
			want: OperatingSystemRollout{Pool: "UBUNTU_24_64", Replace: true, Since: since}},
		{name: "omitted spec.operatingSystem: no opinion, nothing replaced and no evidence collected", pool: "UBUNTU_24_64",
			since: since, created: map[string]time.Time{"w4": after},
			want: OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: since}},
		{name: "IBM's pool does not show spec.operatingSystem yet: nothing replaced", desired: "UBUNTU_26_64", pool: "UBUNTU_24_64",
			since: since, created: map[string]time.Time{"w1": before},
			want: OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: since}},
		{name: "no time of the change recorded: nothing replaced", desired: "UBUNTU_24_64", pool: "UBUNTU_24_64",
			created: map[string]time.Time{"w1": before},
			want:    OperatingSystemRollout{Pool: "UBUNTU_24_64"}},
		{name: "IBM reports no operating system for the pool: nothing", desired: "UBUNTU_24_64", since: since,
			want: OperatingSystemRollout{Since: since}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(PlanOperatingSystemRollout(OperatingSystemRolloutInput{Workers: workers, PoolID: "p1",
				Desired: tc.desired, Pool: tc.pool, Since: tc.since, NodeCreated: tc.created})).To(Equal(tc.want))
		})
	}
}

func TestClassifyWorkerUpdateRejects(t *testing.T) {
	g := NewWithT(t)
	w := loadWorkers(t, "iks-getWorkers-normal.json")[0]
	_, err := ClassifyWorkerUpdate(w, mustMinor(t, "1.36"), OperatingSystemRollout{Pool: "UBUNTU_24_64"}, "Sometimes", time.Time{},
		time.Time{}, time.Time{}, rolloutNow())
	g.Expect(err).To(MatchError(ContainSubstring(`spec.workerUpdates.policy is "Sometimes"; want "Manual" (also when omitted) or "Automatic"`)))
	_, err = ClassifyWorkerUpdate(w, mustMinor(t, "1.36"), OperatingSystemRollout{Pool: "UBUNTU_24_64"}, infrav1.WorkerUpdatePolicyManual,
		time.Time{}, time.Time{}, time.Time{}, time.Time{})
	g.Expect(err).To(MatchError(ContainSubstring("now is not set")))
}

// rolloutWorker returns a deployed, normal worker of pool "p1" with actual version actual in zone.
func rolloutWorker(id, zone, actual string) kubernetesservice.Worker {
	return kubernetesservice.Worker{ID: id, PoolID: "p1", Zone: zone, ActualState: WorkerStateDeployed, HealthState: "normal",
		KubeVersionActual: actual, KubeVersionTarget: actual}
}

func TestPickReplacement(t *testing.T) {
	now := rolloutNow()
	controlPlane := mustMinor(t, "1.36")
	unhealthy := func(w kubernetesservice.Worker) kubernetesservice.Worker { w.HealthState = "critical"; return w }
	withState := func(w kubernetesservice.Worker, state, pending string) kubernetesservice.Worker {
		w.ActualState, w.PendingOperation = state, pending
		return w
	}
	onOS := func(w kubernetesservice.Worker, operatingSystem string) kubernetesservice.Worker {
		w.ActualOperatingSystem = operatingSystem
		return w
	}
	// replacing is the OperatingSystemRollout of a pool whose spec.operatingSystem names pool, first seen on it a day ago;
	// unless a row sets NodeCreated, every Node joined two days ago.
	replacing := func(pool string) OperatingSystemRollout {
		return OperatingSystemRollout{Pool: pool, Replace: true, Since: now.Add(-24 * time.Hour)}
	}
	testCases := []struct {
		name       string
		modify     func(in *ReplacementCandidates)
		wantFound  bool
		wantID     string
		wantReason WorkerUpdateClass
	}{
		{
			name: "nothing is due",
			modify: func(in *ReplacementCandidates) {
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "1.36.5_1540")}
			},
		},
		{
			name: "under Manual a fix pack alone makes no worker due",
			modify: func(in *ReplacementCandidates) {
				in.Workers = []kubernetesservice.Worker{versioned(rolloutWorker("w1", "z1", ""), "1.36.5_1540", "1.36.5_1545")}
			},
		},
		{
			name: "an unhealthy worker goes first, before a MinorBehind one",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					rolloutWorker("w1", "z1", "1.35.9_1530"),
					unhealthy(versioned(rolloutWorker("w2", "z2", ""), "1.36.5_1540", "1.36.5_1545")),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdatePatchAvailable,
		},
		{
			// For parseable versions MinorBehind already implies the older version (its minor is below the control
			// plane's, every other due worker's is not, and compareIBMVersions compares the minor first), so the
			// oldest-version rule would pick w2 here too. The two cases below are the ones only the MinorBehind rule
			// decides.
			name: "MinorBehind goes before a worker with a fix pack",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					versioned(rolloutWorker("w1", "z1", ""), "1.36.1_1500", "1.36.5_1545"),
					rolloutWorker("w2", "z2", "1.35.9_1530"),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateMinorBehind,
		},
		{
			// MinorBehind goes before the other classes: w1 has no kubeVersion.actual, so compareWorkerVersions sorts it as the
			// oldest, and it comes first by zone and ID too; only the MinorBehind rule picks w2.
			name: "MinorBehind goes before a RolloutRequested worker without a version",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", ""), rolloutWorker("w2", "z2", "1.35.9_1530")}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-48 * time.Hour)}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateMinorBehind,
		},
		{
			// As above, with a kubeVersion.actual that does not parse, which compareWorkerVersions also sorts first.
			name: "MinorBehind goes before a RolloutRequested worker whose version does not parse",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "unknown"), rolloutWorker("w2", "z2", "1.35.9_1530")}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-48 * time.Hour)}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateMinorBehind,
		},
		{
			// Under Manual a worker a minor behind is not due on its own; rollout.after makes it due with the update, and as
			// it then moves onto the control plane's minor it goes first, before a worker without a version.
			name: "under Manual rollout.after takes a minor-behind worker first",
			modify: func(in *ReplacementCandidates) {
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", ""), rolloutWorker("w2", "z2", "1.35.9_1530")}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateRolloutRequested,
		},
		{
			name: "under Manual a minor behind alone makes no worker due",
			modify: func(in *ReplacementCandidates) {
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "1.35.9_1530"), rolloutWorker("w2", "z2", "1.34.12_1520")}
			},
		},
		{
			// Manual stays manual: a CA rotation waits for the owner's rollout.after instead (CARotationWaitingForRollout).
			name: "under Manual a CA rotation alone makes no worker due",
			modify: func(in *ReplacementCandidates) {
				in.CARotationCutoff = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w2", "z1", "1.35.9_1530"), rolloutWorker("w1", "z2", "1.36.5_1540")}
			},
		},
		{
			// rollout.after set after the cutoff replaces every worker the rotation waits for; the one a minor behind moves
			// onto the control plane's minor and goes first.
			name: "under Manual a rollout.after during a CA rotation takes a minor-behind worker first",
			modify: func(in *ReplacementCandidates) {
				in.CARotationCutoff, in.RolloutAfter = now.Add(-2*time.Hour), now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "1.36.5_1540"), rolloutWorker("w2", "z2", "1.35.9_1530")}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateRolloutRequested,
		},
		{
			// Under Automatic the rotation makes the up-to-date workers due; the older version goes first.
			name: "under Automatic a CA rotation picks the older version first",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.CARotationCutoff = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "1.36.5_1540"), rolloutWorker("w2", "z2", "1.36.5_1537")}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateCARotationRequested,
		},
		{
			name: "then the oldest version",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					versioned(rolloutWorker("w1", "z1", ""), "1.36.5_1540", "1.36.5_1545"),
					versioned(rolloutWorker("w2", "z2", ""), "1.36.5_1537", "1.36.5_1545"),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdatePatchAvailable,
		},
		{
			name: "then the zone",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z2", "1.35.9_1530"), rolloutWorker("w2", "z1", "1.35.9_1530")}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateMinorBehind,
		},
		{
			name: "then the ID",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w2", "z1", "1.35.9_1530"), rolloutWorker("w1", "z1", "1.35.9_1530")}
			},
			wantFound: true, wantID: "w1", wantReason: WorkerUpdateMinorBehind,
		},
		{
			name: "rollout.after recycles the worker whose Node is older, up to date or not",
			modify: func(in *ReplacementCandidates) {
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{rolloutWorker("w1", "z1", "1.36.5_1540"), rolloutWorker("w2", "z1", "1.36.5_1540")}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-time.Minute), "w2": now.Add(-48 * time.Hour)}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateRolloutRequested,
		},
		{
			name: "Manual patch with a passed rollout.after is due and picked",
			modify: func(in *ReplacementCandidates) {
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{versioned(rolloutWorker("w1", "z1", ""), "1.36.5_1540", "1.36.5_1545")}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-48 * time.Hour)}
			},
			wantFound: true, wantID: "w1", wantReason: WorkerUpdateRolloutRequested,
		},
		{
			name: "MinorBehind goes before a worker on another operating system",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_20_64"),
					onOS(rolloutWorker("w2", "z2", "1.35.9_1530"), "UBUNTU_24_64"),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateMinorBehind,
		},
		{
			// w1 runs the older fix pack, which the version rule alone would pick first; the operating system change goes
			// before it.
			name: "a worker on another operating system goes before an older fix pack",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					onOS(versioned(rolloutWorker("w1", "z1", ""), "1.36.5_1537", "1.36.5_1545"), "UBUNTU_24_64"),
					onOS(rolloutWorker("w2", "z2", "1.36.5_1545"), "UBUNTU_20_64"),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateOperatingSystemChanged,
		},
		{
			name: "under Automatic a worker on another operating system goes before a RolloutRequested worker",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.RolloutAfter = now.Add(-time.Hour)
				in.Workers = []kubernetesservice.Worker{
					onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_24_64"),
					onOS(rolloutWorker("w2", "z2", "1.36.5_1540"), "UBUNTU_20_64"),
				}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-48 * time.Hour), "w2": now.Add(-48 * time.Hour)}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdateOperatingSystemChanged,
		},
		{
			name: "an unhealthy worker still goes before a worker on another operating system",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_20_64"),
					unhealthy(onOS(versioned(rolloutWorker("w2", "z2", ""), "1.36.5_1540", "1.36.5_1545"), "UBUNTU_24_64")),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdatePatchAvailable,
		},
		{
			name: "under Automatic workers on another operating system are replaced one by one, by zone and ID",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					onOS(rolloutWorker("w2", "z2", "1.36.5_1540"), "UBUNTU_20_64"),
					onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_24_64"),
					onOS(rolloutWorker("w3", "z1", "1.36.5_1540"), "UBUNTU_20_64"),
				}
			},
			wantFound: true, wantID: "w3", wantReason: WorkerUpdateOperatingSystemChanged,
		},
		{
			// Manual stays manual: the change of spec.operatingSystem replaces no worker on its own.
			name: "under Manual a worker on another operating system is not picked for it",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Workers = []kubernetesservice.Worker{
					onOS(rolloutWorker("w2", "z2", "1.36.5_1540"), "UBUNTU_20_64"),
					onOS(rolloutWorker("w3", "z1", "1.35.9_1530"), "UBUNTU_20_64"),
				}
			},
		},
		{
			name: "a worker that reports no operating system yet is not picked for it",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("RHCOS")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{onOS(rolloutWorker("w1", "z1", "4.21.40_1540_openshift"), "")}
				in.ControlPlaneMinor = ibmversion.Minor{Major: 4, Minor: 21}
			},
		},
		{
			name: "a worker on another operating system is not picked for it while the rollout does not replace it",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: now.Add(-24 * time.Hour)}
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_20_64")}
			},
		},
		{
			name: "a worker on another operating system whose Node joined after the change is not picked for it",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = replacing("UBUNTU_24_64")
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{onOS(rolloutWorker("w1", "z1", "1.36.5_1540"), "UBUNTU_20_64")}
				in.NodeCreated = map[string]time.Time{"w1": now.Add(-time.Hour)}
			},
		},
		{
			// w1 runs another operating system, which the rollout does not replace, and is due for its fix pack like w2;
			// it ranks by that reason, so w2's older version goes first.
			name: "a worker due for another reason than its operating system ranks by that reason",
			modify: func(in *ReplacementCandidates) {
				in.OperatingSystem = OperatingSystemRollout{Pool: "UBUNTU_24_64", Since: now.Add(-24 * time.Hour)}
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				in.Workers = []kubernetesservice.Worker{
					onOS(versioned(rolloutWorker("w1", "z1", ""), "1.36.5_1540", "1.36.5_1545"), "UBUNTU_20_64"),
					onOS(versioned(rolloutWorker("w2", "z2", ""), "1.36.5_1537", "1.36.5_1545"), "UBUNTU_24_64"),
				}
			},
			wantFound: true, wantID: "w2", wantReason: WorkerUpdatePatchAvailable,
		},
		{
			name: "workers IBM is removing or changing, deleted workers and other pools are never picked",
			modify: func(in *ReplacementCandidates) {
				in.Policy = infrav1.WorkerUpdatePolicyAutomatic
				other := rolloutWorker("w0", "z1", "1.35.9_1530")
				other.PoolID = "p2"
				in.Workers = []kubernetesservice.Worker{
					other,
					withState(rolloutWorker("w1", "z1", "1.35.9_1530"), WorkerStateDeleting, ""),
					withState(rolloutWorker("w2", "z1", "1.35.9_1530"), WorkerStateDeleted, ""),
					withState(rolloutWorker("w3", "z1", "1.35.9_1530"), WorkerStateDeployed, "reload"),
					rolloutWorker("w4", "z1", "1.35.9_1530"),
				}
			},
			wantFound: true, wantID: "w4", wantReason: WorkerUpdateMinorBehind,
		},
		{
			name:   "no workers",
			modify: func(*ReplacementCandidates) {},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := ReplacementCandidates{PoolID: "p1", ControlPlaneMinor: controlPlane, Policy: infrav1.WorkerUpdatePolicyManual, Now: now}
			tc.modify(&in)
			if in.NodeCreated == nil {
				in.NodeCreated = map[string]time.Time{}
				for _, w := range in.Workers {
					in.NodeCreated[w.ID] = now.Add(-48 * time.Hour)
				}
			}
			pick, found, err := PickReplacement(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(found).To(Equal(tc.wantFound))
			if !tc.wantFound {
				g.Expect(pick).To(Equal(ReplacementPick{}))
				return
			}
			g.Expect(pick.Worker.ID).To(Equal(tc.wantID))
			g.Expect(pick.Decision.Due).To(BeTrue())
			g.Expect(pick.Decision.DueBecause).To(Equal(tc.wantReason))
		})
	}
}

// TestWorkerUpdateDecisionMovesToControlPlaneMinor pins when a replace brings a worker onto the control plane's minor:
// due and a minor behind, whatever made it due, because every replace takes IBM's update.
func TestWorkerUpdateDecisionMovesToControlPlaneMinor(t *testing.T) {
	g := NewWithT(t)
	g.Expect(WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind}.MovesToControlPlaneMinor()).To(BeTrue())
	g.Expect(WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateRolloutRequested}.MovesToControlPlaneMinor()).To(BeTrue())
	g.Expect(WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateCARotationRequested}.MovesToControlPlaneMinor()).
		To(BeTrue(), "every replace takes IBM's update")
	g.Expect(WorkerUpdateDecision{Class: WorkerUpdateMinorBehind}.MovesToControlPlaneMinor()).To(BeFalse(), "not due")
	g.Expect(WorkerUpdateDecision{Class: WorkerUpdatePatchAvailable, Due: true, DueBecause: WorkerUpdatePatchAvailable}.MovesToControlPlaneMinor()).
		To(BeFalse(), "already on the control plane's minor")
}

// TestPickReplacementLiveCapture picks from the scrubbed ROKS capture (recorded on IBM Cloud) after the control plane
// moved to the next minor: both workers are MinorBehind, healthy and on one version in one zone, so under Automatic the
// older ID goes first, and under Manual (the default) neither is due.
func TestPickReplacementLiveCapture(t *testing.T) {
	g := NewWithT(t)
	workers := loadWorkers(t, "roks-getWorkers-normal.json")
	_, found, err := PickReplacement(ReplacementCandidates{Workers: workers, PoolID: workers[0].PoolID,
		ControlPlaneMinor: ibmversion.Minor{Major: 4, Minor: 22}, Now: rolloutNow()})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeFalse(), "the Manual policy holds the minor")
	pick, found, err := PickReplacement(ReplacementCandidates{Workers: workers, PoolID: workers[0].PoolID,
		ControlPlaneMinor: ibmversion.Minor{Major: 4, Minor: 22}, Policy: infrav1.WorkerUpdatePolicyAutomatic, Now: rolloutNow()})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(pick.Worker.ID).To(Equal("kube-roksclusterid0000002-exampletest-default-000001ec"))
	g.Expect(pick.Decision).To(Equal(WorkerUpdateDecision{Class: WorkerUpdateMinorBehind, Due: true, DueBecause: WorkerUpdateMinorBehind}))
}

func TestPickReplacementRejects(t *testing.T) {
	testCases := []struct {
		name    string
		in      ReplacementCandidates
		wantErr string
	}{
		{name: "no pool ID", in: ReplacementCandidates{Now: rolloutNow()}, wantErr: "ReplacementCandidates.PoolID is empty"},
		{name: "unknown policy", in: ReplacementCandidates{PoolID: "p1", Policy: "Never", Now: rolloutNow()}, wantErr: `policy is "Never"`},
		{name: "no clock reading", in: ReplacementCandidates{PoolID: "p1"}, wantErr: "now is not set"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			pick, found, err := PickReplacement(tc.in)
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
			g.Expect(found).To(BeFalse())
			g.Expect(pick).To(Equal(ReplacementPick{}))
		})
	}
}

// TestCreatedBeforeCARotationCutoff pins how CAPIBM tells that IBM created a worker before a CA rotation's cutoff (H10):
// IBM reports no creation date for a worker, so the Node tells for a worker whose Node is older, and the control
// plane's listing at the rotation's start for every other: a listing taken during the create step holds every worker
// IBM had created then (also one whose Node joined after the cutoff, or that never joined); a listing taken later,
// because CAPIBM did not see the create step, only a worker that never joined (no Node while the Nodes were read, and IBM
// no longer creates it). A worker IBM created after the listing is never counted.
func TestCreatedBeforeCARotationCutoff(t *testing.T) {
	cutoff := rolloutNow().Add(-2 * time.Hour)
	deployed := rolloutWorker("w1", "z1", "1.36.5_1540")
	provisioning := deployed
	provisioning.ActualState = workerStateProvisioning
	failed := deployed
	failed.ActualState = "deploy_failed"
	deleted := deployed
	deleted.ActualState = WorkerStateDeleted
	duringCreate := CARotationListing{DuringCreate: true, WorkerIDs: []string{"w1"}}
	late := CARotationListing{WorkerIDs: []string{"w1"}}
	testCases := []struct {
		name        string
		worker      kubernetesservice.Worker
		cutoff      time.Time
		listing     CARotationListing
		nodeCreated time.Time
		nodesListed bool
		want        bool
	}{
		{name: "no CA rotation", worker: deployed, nodeCreated: cutoff.Add(-time.Hour), nodesListed: true},
		{name: "a worker IBM lists deleted", worker: deleted, cutoff: cutoff, listing: duringCreate, nodeCreated: cutoff.Add(-time.Hour),
			nodesListed: true},
		{name: "a Node older than the cutoff, without a listing", worker: deployed, cutoff: cutoff, nodeCreated: cutoff.Add(-time.Second),
			nodesListed: true, want: true},
		{name: "a Node of the cutoff itself is not older", worker: deployed, cutoff: cutoff, nodeCreated: cutoff, nodesListed: true},
		{name: "a newer Node without a listing", worker: deployed, cutoff: cutoff, nodeCreated: cutoff.Add(time.Minute), nodesListed: true},
		{name: "a worker that never joined, without a listing", worker: deployed, cutoff: cutoff, nodesListed: true},
		{name: "the create step's listing counts a Node that joined after the cutoff", worker: deployed, cutoff: cutoff,
			listing: duringCreate, nodeCreated: cutoff.Add(5 * time.Minute), nodesListed: true, want: true},
		{name: "the create step's listing counts a worker that never joined", worker: deployed, cutoff: cutoff, listing: duringCreate,
			nodesListed: true, want: true},
		{name: "the create step's listing counts a worker IBM still creates", worker: provisioning, cutoff: cutoff, listing: duringCreate,
			nodesListed: true, want: true},
		{name: "the create step's listing needs no Nodes", worker: deployed, cutoff: cutoff, listing: duringCreate, want: true},
		{name: "a worker IBM created after the listing", worker: rolloutWorker("w9", "z1", "1.36.5_1540"), cutoff: cutoff,
			listing: duringCreate, nodesListed: true},
		{name: "a later listing counts a deployed worker that never joined", worker: deployed, cutoff: cutoff, listing: late,
			nodesListed: true, want: true},
		{name: "a later listing counts a worker IBM failed for good", worker: failed, cutoff: cutoff, listing: late, nodesListed: true,
			want: true},
		{name: "a later listing does not count a worker IBM still creates", worker: provisioning, cutoff: cutoff, listing: late,
			nodesListed: true},
		{name: "a later listing does not count a newer Node: another management cluster may have replaced it", worker: deployed,
			cutoff: cutoff, listing: late, nodeCreated: cutoff.Add(30 * time.Minute), nodesListed: true},
		{name: "a later listing does not count a worker whose Nodes were not read", worker: deployed, cutoff: cutoff, listing: late},
		{name: "a later listing still counts an older Node", worker: deployed, cutoff: cutoff, listing: late,
			nodeCreated: cutoff.Add(-time.Hour), nodesListed: true, want: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(CreatedBeforeCARotationCutoff(tc.worker, tc.cutoff, tc.listing, tc.nodeCreated, tc.nodesListed)).To(Equal(tc.want))
		})
	}
}

// TestClassifyWorkerWithCARotationListing pins the CA rotation's classes of a worker IBM's listing at the rotation's
// start places before the cutoff, with or without a Node (H10): due for the rotation under Automatic; under Manual only
// reported, and due for spec.rollout.after once it has passed and lies at or after the listing's time (IBM created every
// listed worker before it, so before such a rollout.after), never for one before it, and never without a CA rotation. A
// listing taken after the cutoff (CAPIBM first saw the create step later) also holds workers IBM created between the
// two: a rollout.after at the cutoff, before the listing's time, replaces none of them by the listing, so that
// spec.rollout.after never replaces a worker IBM created after it; under Automatic they are replaced for the rotation,
// once more than IBM needs (CARotationListing.DuringCreate).
func TestClassifyWorkerWithCARotationListing(t *testing.T) {
	now := rolloutNow()
	cutoff := now.Add(-2 * time.Hour)
	w := rolloutWorker("w1", "z1", "1.36.5_1540")
	listing := CARotationListing{DuringCreate: true, ListTime: cutoff, WorkerIDs: []string{"w1"}}
	// late is the listing CAPIBM took 45 minutes into the create step, after an outage: it holds w1, which IBM created
	// 20 minutes after the cutoff for a scale-up.
	late := CARotationListing{DuringCreate: true, ListTime: cutoff.Add(45 * time.Minute), WorkerIDs: []string{"w1"}}
	minor := mustMinor(t, "1.36")
	testCases := []struct {
		name         string
		policy       infrav1.WorkerUpdatePolicy
		rolloutAfter time.Time
		caCutoff     time.Time
		listing      *CARotationListing
		nodeCreated  time.Time
		want         WorkerUpdateDecision
	}{
		{name: "Automatic replaces a worker that never joined for the rotation", policy: infrav1.WorkerUpdatePolicyAutomatic,
			caCutoff: cutoff, want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true,
				DueBecause: WorkerUpdateCARotationRequested, WithoutNode: true}},
		{name: "Automatic replaces a worker whose Node joined after the cutoff", policy: infrav1.WorkerUpdatePolicyAutomatic,
			caCutoff: cutoff, nodeCreated: cutoff.Add(5 * time.Minute), want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested,
				Due: true, DueBecause: WorkerUpdateCARotationRequested}},
		{name: "Manual only reports a worker that never joined", caCutoff: cutoff,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, WithoutNode: true}},
		{name: "Manual with rollout.after after the cutoff replaces a worker that never joined", caCutoff: cutoff,
			rolloutAfter: now.Add(-time.Minute), want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true,
				DueBecause: WorkerUpdateRolloutRequested, WithoutNode: true}},
		{name: "Manual with rollout.after at the cutoff and the listing replaces it", caCutoff: cutoff, rolloutAfter: cutoff,
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested,
				WithoutNode: true}},
		{name: "Manual with rollout.after before the cutoff does not", caCutoff: cutoff, rolloutAfter: cutoff.Add(-time.Second),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, WithoutNode: true}},
		{name: "Manual with rollout.after ahead does not yet", caCutoff: cutoff, rolloutAfter: now.Add(time.Hour),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, WithoutNode: true}},
		{name: "without a CA rotation rollout.after never replaces a worker without a Node", rolloutAfter: now.Add(-time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateUpToDate, WithoutNode: true}},
		{name: "a late listing: Automatic replaces a worker IBM created after the cutoff for the rotation, once more than needed",
			policy: infrav1.WorkerUpdatePolicyAutomatic, caCutoff: cutoff, listing: &late, nodeCreated: cutoff.Add(25 * time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateCARotationRequested}},
		{name: "a late listing: Manual rollout.after at the cutoff does not replace a worker whose Node is newer than it",
			caCutoff: cutoff, listing: &late, rolloutAfter: cutoff, nodeCreated: cutoff.Add(20 * time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested}},
		{name: "a late listing: Manual rollout.after between the cutoff and the listing replaces no worker that never joined",
			caCutoff: cutoff, listing: &late, rolloutAfter: cutoff.Add(time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, WithoutNode: true}},
		{name: "a late listing: Manual rollout.after at the listing's time replaces every listed worker",
			caCutoff: cutoff, listing: &late, rolloutAfter: late.ListTime, nodeCreated: cutoff.Add(20 * time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested}},
		{name: "a late listing: a Node older than rollout.after still replaces the worker, as for every rollout",
			caCutoff: cutoff, listing: &late, rolloutAfter: cutoff.Add(time.Minute), nodeCreated: cutoff.Add(-time.Hour),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, Due: true, DueBecause: WorkerUpdateRolloutRequested}},
		{name: "a listing without a time proves no creation before rollout.after", caCutoff: cutoff,
			listing: &CARotationListing{DuringCreate: true, WorkerIDs: []string{"w1"}}, rolloutAfter: now.Add(-time.Minute),
			want: WorkerUpdateDecision{Class: WorkerUpdateCARotationRequested, WithoutNode: true}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			caListing := listing
			if tc.listing != nil {
				caListing = *tc.listing
			}
			got, err := classifyWorker(workerClassification{worker: w, controlPlaneMinor: minor, policy: tc.policy,
				rolloutAfter: tc.rolloutAfter, caCutoff: tc.caCutoff, caListing: caListing, nodeCreated: tc.nodeCreated,
				nodesListed: true, now: now})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
	// ClassifyWorkerUpdate decides by the Node alone: no listing, so a worker without a Node is no CA worker there.
	got, err := ClassifyWorkerUpdate(w, minor, OperatingSystemRollout{}, infrav1.WorkerUpdatePolicyAutomatic, time.Time{}, cutoff,
		time.Time{}, now)
	g := NewWithT(t)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got).To(Equal(WorkerUpdateDecision{Class: WorkerUpdateUpToDate}))
}

// TestPickReplacementTakesAWorkerWithoutANodeFirst pins that a due worker without a Node goes first, with the unhealthy
// ones, although IBM lists it healthy: it adds no capacity, and while it is left every other replace of the pool waits
// for it (DisruptionGates.OthersAvailable), so a CA rotation would stall on it otherwise (H10).
func TestPickReplacementTakesAWorkerWithoutANodeFirst(t *testing.T) {
	g := NewWithT(t)
	now := rolloutNow()
	cutoff := now.Add(-2 * time.Hour)
	joined, neverJoined := rolloutWorker("w1", "z1", "1.36.5_1540"), rolloutWorker("w2", "z1", "1.36.5_1540")
	joined.PoolID, neverJoined.PoolID = "pool", "pool"
	in := ReplacementCandidates{Workers: []kubernetesservice.Worker{joined, neverJoined}, PoolID: "pool",
		ControlPlaneMinor: mustMinor(t, "1.36"), Policy: infrav1.WorkerUpdatePolicyAutomatic, CARotationCutoff: cutoff,
		CARotationListing: CARotationListing{DuringCreate: true, WorkerIDs: []string{"w1", "w2"}},
		NodeCreated:       map[string]time.Time{"w1": cutoff.Add(-time.Hour)}, NodesListed: true, Now: now}
	pick, found, err := PickReplacement(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(found).To(BeTrue())
	g.Expect(pick.Worker.ID).To(Equal("w2"), "the worker without a Node first, although w1 sorts first by its ID")
	g.Expect(pick.Decision.WithoutNode).To(BeTrue())

	// While the Nodes are not read, no worker counts as one without a Node, and the order is the ID's.
	in.NodesListed = false
	pick, _, err = PickReplacement(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(pick.Worker.ID).To(Equal("w1"))
}
