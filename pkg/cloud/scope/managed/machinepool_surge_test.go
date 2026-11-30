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
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// TestResizeRetried pins which answers to a resize the surge path sends again (bounded by SurgeResizeResends) and which
// it takes as IBM's refusal: every class Classify can return for resizeWorkerPool, and the busy classes of other
// operations, each once.
func TestResizeRetried(t *testing.T) {
	for class, want := range map[kubernetesservice.ErrorClass]bool{
		kubernetesservice.ClassTransient:            true,
		kubernetesservice.ClassRateLimited:          true,
		kubernetesservice.ClassUnknown:              true,
		kubernetesservice.ClassOperationInProgress:  true,
		kubernetesservice.ClassUnauthorized:         true,
		kubernetesservice.ClassBadRequest:           false,
		kubernetesservice.ClassPermissionDenied:     false,
		kubernetesservice.ClassAutoscaled:           false,
		kubernetesservice.ClassNotFound:             false,
		kubernetesservice.ClassClusterMinimum:       false,
		kubernetesservice.ClassCARotationInProgress: false,
	} {
		NewWithT(t).Expect(resizeRetried(class)).To(Equal(want), "class %s", class)
	}
	// The 409 of the finding: no classifier row names it for resizeWorkerPool, so it is sent again, then held.
	conflict := &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusConflict,
		Code: "E4c2a", Description: "The worker pool has a pending operation."}
	NewWithT(t).Expect(resizeRetried(kubernetesservice.Classify(kubernetesservice.OpResizeWorkerPool, conflict))).To(BeTrue())
}

// TestUnansweredText checks status.disruption.surge.lastResizeError: IBM's status, code and description without the
// incident ID; the error of a request without an IKS answer; and never more than the field's 512 characters.
func TestUnansweredText(t *testing.T) {
	g := NewWithT(t)
	g.Expect(unansweredText(&kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool,
		StatusCode: http.StatusInternalServerError, Code: "E0000", Description: "Internal\n  error", IncidentID: "inc-1"})).
		To(Equal("HTTP 500, code E0000: Internal error"))
	g.Expect(unansweredText(fmt.Errorf("kubernetesservice: ResizeWorkerPool: %w", context.DeadlineExceeded))).
		To(Equal("no answer from IBM Cloud Kubernetes Service: kubernetesservice: ResizeWorkerPool: context deadline exceeded"))
	long := unansweredText(&kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusConflict,
		Code: strings.Repeat("C", 400), Description: strings.Repeat("d", 600)})
	g.Expect(utf8.RuneCountInString(long)).To(BeNumerically("<=", maxResizeError))
	g.Expect(utf8.RuneCountInString(unansweredText(errors.New(strings.Repeat("x ", 900))))).To(BeNumerically("<=", maxResizeError))
}

// TestResizeBackWait checks WorkersUpToDate's message while the resize back waits: before the first request, after
// requests IBM's pool does not show (with and without IBM's lost answer), and once the token is released.
func TestResizeBackWait(t *testing.T) {
	at := poolTestNow.Add(6 * time.Minute)
	rec := func(requests int32, answer string) infrav1.SurgeCycleStatus {
		return infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w",
			ResizeBackRequests: requests, LastResizeError: answer}
	}
	testCases := []struct {
		name string
		rec  infrav1.SurgeCycleStatus
		want string
	}{
		{name: "before the first request", rec: rec(0, ""), want: "the cycle's workers are removed; asking IBM for 2 workers per " +
			"zone, which removes no worker and turns auto-rebalance back on, from 2026-11-16T12:06:00Z"},
		{name: "one request IBM accepted that its pool does not show", rec: rec(1, ""), want: "IBM's pool does not show the " +
			"resize back to 2 workers per zone after 1 request; CAPIBM sends it again at 2026-11-16T12:06:00Z, which removes no worker"},
		{name: "a lost answer", rec: rec(2, "HTTP 500, code E0000: Internal error"), want: "IBM's pool does not show the resize " +
			"back to 2 workers per zone after 2 requests, and IBM did not say whether it took the latest (HTTP 500, code E0000: " +
			"Internal error); CAPIBM sends it again at 2026-11-16T12:06:00Z, which removes no worker"},
		{name: "the requests spent: the token is released", rec: rec(SurgeResizeResends+1, "HTTP 500, code E0000: Internal error"),
			want: "IBM's pool does not show the resize back to 2 workers per zone after 4 requests, and IBM did not say whether it " +
				"took the latest (HTTP 500, code E0000: Internal error); CAPIBM sends it again at 2026-11-16T12:06:00Z, which " +
				"removes no worker, and has released the Cluster's disruption token meanwhile, so other pools may remove workers"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(ResizeBackWait(tc.rec, 2, at)).To(Equal(tc.want))
		})
	}
}

// TestSurgeLeftOutText is the decision table of how a message names the victims a cycle leaves out of its removal
// after IBM took the call in part (leaveOut): the workers, and which of them are the cycle's own new workers (newer than
// status.disruption.surge.newestWorkerBefore, w3 here), so that a message never reads as if a worker the pool had were
// left out when only the cycle's new worker was. Long lists stay bounded by listWorkers.
func TestSurgeLeftOutText(t *testing.T) {
	c := &surgeCycle{s: &MachinePoolScope{Pool: &infrav1.IBMCloudManagedMachinePool{Status: infrav1.IBMCloudManagedMachinePoolStatus{
		Disruption: infrav1.WorkerDisruptionStatus{Surge: infrav1.SurgeCycleStatus{NewestWorkerBefore: "w3"}}}}}}
	for _, tc := range []struct {
		name string
		drop []string
		want string
	}{
		{name: "a worker the pool had", drop: []string{"w1"}, want: "worker w1"},
		{name: "workers the pool had", drop: []string{"w0", "w1"}, want: "workers w0, w1"},
		{name: "one new worker of the cycle", drop: []string{"w5"}, want: "worker w5, the cycle's own new worker"},
		{name: "new workers of the cycle", drop: []string{"w5", "w6"}, want: "workers w5, w6, the cycle's own new workers"},
		{name: "a worker the pool had and a new one", drop: []string{"w1", "w5"},
			want: "workers w1, w5, of which worker w5 is the cycle's own"},
		{name: "a long mixed list stays bounded", drop: []string{"w0", "w1", "w2", "w5", "w6", "w7", "w8"},
			want: "workers w0, w1, w2 and 4 more, of which workers w5, w6, w7 and 1 more are the cycle's own"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(c.leftOutText(tc.drop)).To(Equal(tc.want))
		})
	}
}

// newSurgeFixture is the rollout fixture with the default strategy (maxSurge 1, maxUnavailable 0) on the Manual pool of
// two zones with two workers each, and spec.rollout.after passed a minute ago, which makes every worker due (their
// Nodes are a day old).
func newSurgeFixture(t *testing.T) *rolloutFixture {
	t.Helper()
	f := newRolloutFixture(t, nil)
	f.pool.Spec.Rollout.Strategy = infrav1.PoolRolloutStrategy{}
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(-time.Minute))
	return f
}

// addSurgeWorkers lists the cycle's new workers w4 (us-south-1) and w5 (us-south-2) in state and, once deployed, creates
// their Nodes, Ready since readySince.
func (f *rolloutFixture) addSurgeWorkers(state string, readySince time.Time) {
	f.t.Helper()
	f.workers = append(withState(f.workers, state), poolWorker("w4", "us-south-1", state, "normal"),
		poolWorker("w5", "us-south-2", state, "normal"))
	if state != WorkerStateDeployed {
		return
	}
	for i, id := range []string{"w4", "w5"} {
		node := victimNode("10.0.9."+string(rune('1'+i)), id)
		node.CreationTimestamp = metav1.NewTime(readySince)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readySince)
		NewWithT(f.t).Expect(f.workload.Create(context.Background(), node)).To(Succeed())
	}
}

// TestPublishRollout is the decision table of status.rollout's counts (publishRollout): dueWorkers only from a count
// CAPIBM could make, the last count kept while the Nodes cannot be dated, and removedWorkers and completedCycles kept
// after a rollout ended until the next one begins (RolloutBegins, also during a scale-down), when they restart at 0.
// surgeWorkers is 0 unless a surge cycle is in flight. Every row starts from a stored status and publishes the default
// strategy (maxSurge 1, maxUnavailable 0).
func TestPublishRollout(t *testing.T) {
	counts := func(due, surge, removed, cycles *int32) infrav1.PoolRolloutStatus {
		return infrav1.PoolRolloutStatus{MaxSurgePerZone: ptr.To[int32](1), MaxUnavailable: ptr.To[int32](0), DueWorkers: due,
			SurgeWorkers: surge, RemovedWorkers: removed, CompletedCycles: cycles}
	}
	n := ptr.To[int32]
	for _, tc := range []struct {
		name     string
		stored   infrav1.PoolRolloutStatus
		inFlight infrav1.WorkerDisruptionOperation
		due      int
		known    bool
		want     infrav1.PoolRolloutStatus
	}{
		{name: "the first publish of an idle pool writes every count", known: true,
			want: counts(n(0), n(0), n(0), n(0))},
		{name: "the first publish without dated Nodes leaves dueWorkers absent",
			want: counts(nil, n(0), n(0), n(0))},
		{name: "a rollout begins: the last rollout's counts restart", stored: counts(n(0), n(0), n(6), n(2)), due: 6, known: true,
			want: counts(n(6), n(0), n(0), n(0))},
		{name: "a rollout begins with due workers a summary without Nodes lists: the counts restart, dueWorkers stays",
			stored: counts(n(0), n(0), n(6), n(2)), due: 2, want: counts(n(0), n(0), n(0), n(0))},
		{name: "between two cycles the counts go on", stored: counts(n(4), n(0), n(2), n(1)), due: 4, known: true,
			want: counts(n(4), n(0), n(2), n(1))},
		{name: "a rollout that ended keeps its counts", stored: counts(n(0), n(0), n(6), n(2)), known: true,
			want: counts(n(0), n(0), n(6), n(2))},
		{name: "Nodes that cannot be dated between two cycles change no count", stored: counts(n(2), n(0), n(2), n(1)),
			want: counts(n(2), n(0), n(2), n(1))},
		{name: "a cycle in flight keeps its surge workers and counts", stored: counts(n(0), n(2), n(2), n(1)), known: true,
			inFlight: infrav1.WorkerDisruptionOperationSurge, want: counts(n(0), n(2), n(2), n(1))},
		{name: "due workers that appear during a cycle join its rollout", stored: counts(n(0), n(2), n(2), n(1)), due: 3,
			known: true, inFlight: infrav1.WorkerDisruptionOperationSurge, want: counts(n(3), n(2), n(2), n(1))},
		{name: "an in-place replacement has no surge workers", stored: counts(n(3), n(2), n(2), n(1)), due: 2, known: true,
			inFlight: infrav1.WorkerDisruptionOperationReplace, want: counts(n(2), n(0), n(2), n(1))},
		// The due count published during the scale-down would otherwise hide the start of the
		// rollout from every later reconcile, which then inherits the last rollout's counts and cycle numbers.
		{name: "a rollout that begins during a scale-down restarts the counts", stored: counts(n(0), n(0), n(2), n(1)),
			due: 4, known: true, inFlight: infrav1.WorkerDisruptionOperationScaleDown, want: counts(n(4), n(0), n(0), n(0))},
		{name: "a rollout a scale-down interrupts keeps its counts", stored: counts(n(2), n(0), n(2), n(1)), due: 2,
			known: true, inFlight: infrav1.WorkerDisruptionOperationScaleDown, want: counts(n(2), n(0), n(2), n(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &MachinePoolScope{Pool: &infrav1.IBMCloudManagedMachinePool{Status: infrav1.IBMCloudManagedMachinePoolStatus{
				Rollout: tc.stored, Disruption: infrav1.WorkerDisruptionStatus{Operation: tc.inFlight}}}}
			s.publishRollout(ResolvedStrategy{MaxSurgePerZone: 1}, RolloutSummary{Due: tc.due}, tc.known)
			NewWithT(t).Expect(s.Pool.Status.Rollout).To(Equal(tc.want))
		})
	}
}

// TestMachinePoolScopeSurge runs the surge path's flow tests.
func TestMachinePoolScopeSurge(t *testing.T) {
	t.Run("a default rollout grows every zone by one, removes the due workers by name and resizes back", testSurgeCycle)
	t.Run("IBM's refusal of the growth holds the surge with backoff and never replaces in place", testSurgeRefused)
	t.Run("no IBM call follows a persist that failed", testSurgePersistFails)
	t.Run("a cycle whose status a move lost resumes from its annotation", testSurgeResumesFromAnnotation)
	t.Run("an invalid annotation holds the pool", testSurgeInvalidAnnotation)
	t.Run("the resolved strategy is published on an idle pool", testSurgeStatusIdle)
	t.Run("a cycle IBM never took is dropped when the trigger goes", testSurgeDropped)
	t.Run("a failed surge worker is given back and the surge held", testSurgeGiveBack)
	t.Run("the refill waits only for the cycle's own workers, never for one it did not touch", testSurgeRefillIgnoresUnrelatedWorker)
	t.Run("the refill waits for the zone IBM refills and the worker it re-creates", testSurgeRefillWaitsForOwnWorkers)
	t.Run("a refill IBM does not finish ends the cycle at the deadline", testSurgeRefillDeadline)
	t.Run("a zone without its new worker at the deadline gives the cycle's workers back", testSurgeShortZoneGivesBack)
	t.Run("a new worker IBM keeps provision_pending for want of subnet addresses is named, then given back with IBM.s reason",
		testSurgeAddressStarvedWorker)
	t.Run("no give-back while IBM lists the new workers of a zone not yet", testSurgeGiveBackWaitsForListing)
	t.Run("a cycle that settles counts no planned victim as removed", testSurgeSettleCountsNothing)
	t.Run("a refused resize to a new base keeps its hold", testSurgeRefusedNewBaseKeepsHold)
	t.Run("a fix pack IBM publishes during a cycle is not held against its new workers", testSurgeFixPackPublishedDuringCycle)
}

// testSurgeCycle follows one surge cycle reconcile by reconcile: the gates, the persisted record and annotation before
// the growth, the wait for the new workers, the victims per zone, the drain, the removal by name, the resize back after
// the settle delay, and the end with the token released, the annotation gone and two due workers left; then the start of
// cycle 2 for them. gomock.InOrder proves the IBM calls: ResizeWorkerPool(3), RemoveWorker(w0), RemoveWorker(w1),
// ResizeWorkerPool(2), ResizeWorkerPool(3), and no ReplaceWorker ever. Every message names the cycle and counts the
// replaced workers against the 4 desired ones, never the surge workers IBM lists (SurgeCycleNumber, SurgeCycleProgress).
func testSurgeCycle(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	grow := f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).DoAndReturn(
		func(context.Context, string, string, string, int64) error {
			g.Expect(f.persisted).NotTo(BeEmpty(), "the cycle is persisted before the growth")
			last := f.persisted[len(f.persisted)-1]
			g.Expect(last.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge))
			g.Expect(last.Phase).To(Equal(infrav1.WorkerDisruptionPhaseSurging))
			g.Expect(last.Surge.BaseSizePerZone).To(Equal(int32(2)))
			g.Expect(last.Surge.SurgePerZone).To(Equal(int32(1)))
			g.Expect(last.Surge.NewestWorkerBefore).To(Equal("w3"))
			g.Expect(last.Surge.TargetWorkerVersion).To(Equal("1.36.5_1540"), "the version the new workers are judged against")
			g.Expect(last.Surge.Cycle).To(Equal(int32(1)), "the cycle's number is recorded before the growth")
			g.Expect(f.pool.Annotations).To(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation goes with the record")
			return nil
		})
	gomock.InOrder(append(f.expect(), grow)...)

	// 1. Every gate passes: the token is taken, the cycle recorded, IBM asked for 3 workers per zone.
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.lease().Spec.HolderIdentity).To(Equal(ptr.To(DisruptionTokenHolder(f.pool))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the planned victims")
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateSurgingReason))
	g.Expect(f.events()).To(ContainElement("Normal SurgeRequested asked IBM to grow pool workers to 3 workers per zone for " +
		"the rolling update of workers w0, w1, w2 and 1 more (cycle 1)"))
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 4): asking IBM to " +
		"grow the pool from 2 to 3 workers per zone"))
	g.Expect(f.pool.Status.Rollout.MaxSurgePerZone).To(HaveValue(Equal(int32(1))))
	g.Expect(f.pool.Status.Rollout.DueWorkers).To(HaveValue(Equal(int32(4))))
	g.Expect(f.cordoned()).To(BeEmpty(), "nothing is cordoned while the pool grows")

	// 2. IBM grows the pool; the new workers provision: wait for them, no second resize.
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers("provisioning", time.Time{})
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for workers w4, w5"))
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 4): "),
		"the new workers IBM lists are not counted as replaced ones, and the count is of the desired workers")
	g.Expect(condition(f.pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition).Status).To(Equal(metav1.ConditionTrue),
		"a cycle is judged against its base")

	// 3. The new workers are available: the victims are chosen per zone (w0, w1) and drained.
	f.workers = f.workers[:len(f.workers)-2]
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.expect()
	f.clock.Step(4 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}))
	g.Expect(f.cordoned()).To(ConsistOf(sdNodeName("w0"), sdNodeName("w1")), "only the victims are cordoned")

	// 4. Drained: the volume detach wait.
	f.expect()
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))

	// 5. The victims are removed by name, after a persist.
	callAt := f.clock.Now().Add(20 * time.Second)
	remove0 := f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w0").DoAndReturn(func(context.Context, string, string, string) error {
		last := f.persisted[len(f.persisted)-1]
		g.Expect(last.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForIBM))
		g.Expect(last.IBMRequestTime.Time).To(Equal(callAt))
		return nil
	})
	remove1 := f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w1").Return(nil)
	gomock.InOrder(append(f.expect(), remove0, remove1)...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForRemoval))
	g.Expect(f.events()).To(ContainElements("Normal WorkerRemoveRequested asked IBM to remove worker w0 of pool workers by name "+
		"for the rolling update (RolloutRequested)", "Normal WorkerRemoveRequested asked IBM to remove worker w1 of pool workers by "+
		"name for the rolling update (RolloutRequested)"))

	// 6. IBM deleted the victims: the resize back waits out the settle delay after the removal call.
	f.workers = withState(f.workers, WorkerStateDeleted, "w0", "w1")
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(BeEmpty())
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(Equal(int32(2))))
	g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(Equal(int32(1))), "counted with the removed workers")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 2 of 4): "),
		"the cycle keeps its number after it counted itself, and the removed victims count as replaced")

	// 7. The settle delay passed: the pool is resized back to 2, which removes no worker.
	resizeBack := f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(2)).Return(nil)
	gomock.InOrder(append(f.expect(), resizeBack)...)
	f.clock.Step(2 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))

	// 8. IBM shows 2 per zone and every worker is available: the cycle ends; w2 and w3 are still due.
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation), "the annotation ends with the cycle")
	g.Expect(f.lease()).To(BeNil(), "the token is released")
	g.Expect(f.events()).To(ContainElement("Normal SurgeCompleted rolling update cycle 1 of pool workers is back at 2 workers " +
		"per zone; 2 due workers left"))
	g.Expect(f.upToDate().Message).To(HavePrefix("replaced 2 of 4; 1 rolling update cycle so far (maxSurge 1 per zone, " +
		"maxUnavailable 0); cycle 2 starts once the cluster has settled"))

	// 9. Once the cluster has settled, cycle 2 takes the two workers still due, numbered from the count of the first.
	grow2 := f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).DoAndReturn(
		func(context.Context, string, string, string, int64) error {
			last := f.persisted[len(f.persisted)-1]
			g.Expect(last.Surge.Cycle).To(Equal(int32(2)), "the next cycle's number")
			g.Expect(last.Surge.NewestWorkerBefore).To(Equal("w5"))
			return nil
		})
	gomock.InOrder(append(f.expect(), grow2)...)
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w2", "w3"}))
	g.Expect(f.events()).To(ContainElement("Normal SurgeRequested asked IBM to grow pool workers to 3 workers per zone for " +
		"the rolling update of workers w2, w3 (cycle 2)"))
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 2 (replaced 2 of 4): "))
}

// testSurgeRefused: IBM refuses the growth (a quota): the cycle ends at once (nothing changed at IBM), the hold records
// the backoff, WorkersUpToDate carries IBM's answer and the in-place setting, the token is released, and the next
// reconcile within the backoff sends nothing (gomock fails on any ResizeWorkerPool or ReplaceWorker).
func testSurgeRefused(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	quota := &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusBadRequest,
		Code: "E3d61", Description: "The worker quota of the account is reached.", IncidentID: "abc"}
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(quota))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(f.lease()).To(BeNil())
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))
	g.Expect(hold.Attempts).To(Equal(int32(1)))
	g.Expect(hold.RetryTime.Time).To(Equal(poolTestNow.Add(3 * time.Minute)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("HTTP 400, code E3d61: The worker quota of the account is reached."))
	g.Expect(f.upToDate().Message).To(ContainSubstring("maxSurge: 0 and maxUnavailable: 1"))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("abc"), "the incident ID goes into the event only")
	g.Expect(f.events()).To(ContainElement(ContainSubstring("Warning SurgeRefused IBM refused to grow pool workers")))

	// Within the backoff nothing is sent, also not in place.
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))

	// A change of the owner's rollout inputs ends the hold at once; maxSurge 2 grows each zone by its 2 due workers.
	f.pool.Spec.Rollout.Strategy = strategyOf("2", "")
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(4)).Return(nil))...)
	f.clock.Step(time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
}

// testSurgePersistFails: a persist that fails sends no growth.
func testSurgePersistFails(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.persistErr = errors.New("the API server is down")
	f.expect()
	outcome := f.reconcile()
	g.Expect(outcome.Kind).To(Equal(OutcomeTransient))
	g.Expect(outcome.Err).To(MatchError(ContainSubstring("persisting the rolling update of pool workers before the IBM call")))
}

// testSurgeResumesFromAnnotation: status is empty (a clusterctl move), the annotation names a cycle, IBM's pool is
// grown: the cycle is rebuilt in Surging and followed, never a scale-down of the grown pool.
func testSurgeResumesFromAnnotation(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	rec := surgeRecord(poolTestNow.Add(-10 * time.Minute))
	rec.NewestWorkerBefore = "w3"
	encoded, err := encodeSurgeAnnotation(rec)
	g.Expect(err).NotTo(HaveOccurred())
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: encoded}
	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers("provisioning", time.Time{})
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.pool.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge))
	g.Expect(f.pool.Status.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)))
	g.Expect(f.cordoned()).To(BeEmpty(), "no scale-down of the grown pool")
	g.Expect(f.pool.Status.Disruption.Surge.Cycle).To(Equal(int32(1)),
		"the annotation carries no number: the rebuilt cycle takes the restarted count + 1")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 4): "))
}

// testSurgeInvalidAnnotation: an annotation that does not parse holds the pool with InvalidConfiguration and no IBM call.
func testSurgeInvalidAnnotation(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Annotations = map[string]string{infrav1.SurgeCycleAnnotation: "{"}
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonRolloutInvalidConfiguration))))
	g.Expect(f.upToDate().Message).To(ContainSubstring(infrav1.SurgeCycleAnnotation))
}

// testSurgeStatusIdle: an idle Manual pool with nothing due publishes the resolved strategy (the owner reads the extra
// quota per zone before setting spec.rollout.after) and makes no IBM call.
func testSurgeStatusIdle(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.pool.Spec.Rollout.After = metav1.Time{}
	f.expect()
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeDone))
	g.Expect(f.pool.Status.Rollout).To(Equal(infrav1.PoolRolloutStatus{MaxSurgePerZone: ptr.To[int32](1),
		MaxUnavailable: ptr.To[int32](0), DueWorkers: ptr.To[int32](0), SurgeWorkers: ptr.To[int32](0),
		RemovedWorkers: ptr.To[int32](0), CompletedCycles: ptr.To[int32](0)}))
	g.Expect(f.upToDate().Status).To(Equal(metav1.ConditionTrue))
}

// testSurgeDropped: the owner moves spec.rollout.after ahead again before IBM showed the growth; after the settle delay,
// with IBM's pool still at its base, the cycle is dropped without an IBM call and the token released.
func testSurgeDropped(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(time.Hour))
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))), "IBM may still take the growth")
	f.expect()
	f.clock.Step(3 * time.Minute)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(f.lease()).To(BeNil())
}

// testSurgeGiveBack: a new worker IBM fails to provision: the cycle gives its own workers back (removes them by name,
// never a due worker), holds the surge with SurgeWorkerFailed and IBM's message in the event.
func testSurgeGiveBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.workers[len(f.workers)-1].ActualState = "provision_failed"
	f.workers[len(f.workers)-1].Message = "Insufficient IP addresses in subnet"
	f.expect()
	f.clock.Step(5 * time.Minute)
	outcome := f.reconcile()
	g.Expect(outcome.Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(ConsistOf("w4", "w5"), "only the cycle's own workers are given back")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerFailed))
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Warning SurgeWorkerFailed"),
		ContainSubstring("w5 provision_failed (Insufficient IP addresses in subnet)"))))
	g.Expect(f.cordoned()).NotTo(ContainElement(sdNodeName("w0")), "no due worker is touched")
	g.Expect(f.pool.Status.Rollout.CompletedCycles).To(HaveValue(BeZero()), "a give-back removes no due worker and is not counted")
	g.Expect(f.upToDate().Message).To(HavePrefix("rolling update of pool workers, cycle 1 (replaced 0 of 4): "),
		"the surge workers given back are never counted as replaced ones")
	_ = corev1.EventTypeWarning
}

// addWorker lists a worker of the pool in zone, deployed and normal, with a Node created and Ready since readySince.
func (f *rolloutFixture) addWorker(id, zone string, readySince time.Time) {
	f.t.Helper()
	f.workers = append(f.workers, poolWorker(id, zone, WorkerStateDeployed, "normal"))
	node := victimNode("node-"+id, id)
	node.CreationTimestamp = metav1.NewTime(readySince)
	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readySince)
	NewWithT(f.t).Expect(f.workload.Create(context.Background(), node)).To(Succeed())
}

// refillCycle puts the fixture's cycle past its removal and resize back: w0 and w1 (and the extras) IBM lists deleted,
// the new workers w4 and w5 deployed and Ready for an hour, IBM's pool back at 2 per zone, the resize back sent
// resizedBack ago, the token held and status.disruption in WaitingForReplacement.
//
// Parameters:
//   - resizedBack is how long before the clock's start the resize back was sent (lastDisruptionTime).
//   - extras are the further due workers the maxUnavailable extras removed.
func (f *rolloutFixture) refillCycle(resizedBack time.Duration, extras ...string) {
	f.t.Helper()
	f.others = append(f.others, heldLease(DisruptionTokenHolder(f.pool)))
	f.workers = withState(f.workers, WorkerStateDeleted, append([]string{"w0", "w1"}, extras...)...)
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow.Add(-time.Hour))
	f.pool.Status.LastDisruptionTime = metav1.NewTime(poolTestNow.Add(-resizedBack))
	f.pool.Status.Disruption = infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
		Phase: infrav1.WorkerDisruptionPhaseWaitingForReplacement,
		Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "w3",
			ResizeRequestTime: metav1.NewTime(poolTestNow.Add(-30 * time.Minute))}}
}

// testSurgeRefillIgnoresUnrelatedWorker: a cycle past its resize back ends although w3, a worker it never touched, is
// critical: it waits only for the zones and for its own workers. The token is released, and w3, which is due, is
// replaced by the next cycle, which waiting for it would have kept from ever starting.
func testSurgeRefillIgnoresUnrelatedWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.refillCycle(10 * time.Minute)
	for i := range f.workers {
		if f.workers[i].ID == "w3" {
			f.workers[i].HealthState = "critical"
		}
	}
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil(), "the token is released")
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted")))

	// The next cycle takes the due workers w2 and w3, the broken w3 among them.
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	f.clock.Step(time.Hour)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w2", "w3"}))
}

// testSurgeRefillWaitsForOwnWorkers: with a maxUnavailable extra (w2) removed, the cycle waits after its resize back for
// the zone IBM refills, then for the worker IBM re-creates there (w6, newer than the watermark, so the cycle's own) to be
// available, and then ends.
func testSurgeRefillWaitsForOwnWorkers(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.refillCycle(2*time.Minute, "w2")
	f.expect()
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for IBM to re-create the workers the cycle removed beyond its " +
		"new ones in zone us-south-1 (1 of 2 workers)"))
	g.Expect(f.lease()).NotTo(BeNil(), "the token stays while the cycle's own work is not done")

	f.workers = append(f.workers, poolWorker("w6", "us-south-1", "provisioning", "normal"))
	f.expect()
	f.clock.Step(5 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonWaitingForReplacement))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for the cycle's worker w6 to be deployed"))

	f.workers = f.workers[:len(f.workers)-1]
	f.addWorker("w6", "us-south-1", f.clock.Now())
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason)))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil())
	g.Expect(f.events()).To(ContainElement(HavePrefix("Normal SurgeCompleted")))
}

// testSurgeRefillDeadline: a zone IBM does not refill is reported ReplacementNotCreated ReplacementNotCreatedAfter
// after the resize back, and SurgeReadyDeadline after it the cycle ends with the Warning event SurgeRefillIncomplete
// naming the zone, so it does not keep the Cluster's disruption token without end.
func testSurgeRefillDeadline(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	f.refillCycle(2*time.Minute, "w2")
	f.expect()
	f.clock.Step(ReplacementNotCreatedAfter)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonReplacementNotCreated)))
	g.Expect(f.upToDate().Message).To(ContainSubstring("zone us-south-1 (1 of 2 workers)"))
	g.Expect(f.upToDate().Message).To(ContainSubstring("the cycle ends at 2026-11-16T12:58:00Z"))
	g.Expect(f.lease()).NotTo(BeNil())

	f.expect()
	f.clock.Step(SurgeReadyDeadline - ReplacementNotCreatedAfter - 2*time.Minute - time.Second)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.upToDate().Reason).To(Equal(string(ReasonReplacementNotCreated)), "one second before the end")
	g.Expect(f.lease()).NotTo(BeNil())

	f.expect()
	f.clock.Step(time.Second)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.upToDate().Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateRollingOutReason))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.pool.Annotations).NotTo(HaveKey(infrav1.SurgeCycleAnnotation))
	g.Expect(f.lease()).To(BeNil(), "the token is released")
	events := f.events()
	g.Expect(events).To(ContainElement(And(HavePrefix("Warning SurgeRefillIncomplete"),
		ContainSubstring("zone us-south-1 (1 of 2 workers) not refilled"))))
	g.Expect(events).NotTo(ContainElement(HavePrefix("Normal SurgeCompleted")))
}

// testSurgeShortZoneGivesBack: IBM shows the grown pool, but zone us-south-2 never gets its new worker. The cycle waits
// naming the zone (AutoRebalanceDisabled once IBM's auto-rebalance is off there), and SurgeReadyDeadline after the
// resize it gives its new worker w4 back by name, holds the surge with SurgeWorkerStuck, resizes the pool back and
// releases the token: it never waits without end, and no due worker is touched.
func testSurgeShortZoneGivesBack(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow)
	f.expect()
	f.clock.Step(5 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for IBM to list the new workers in zone us-south-2 (2 of 3 " +
		"workers); the cycle gives its new workers back at 2026-11-16T13:00:00Z"))

	f.ibmPool.Zones[1].AutobalanceEnabled = false
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonAutoRebalanceDisabled))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("IBM's auto-rebalance is off in zone us-south-2 of pool workers"))
	g.Expect(f.events()).NotTo(ContainElement(HavePrefix("Warning")))

	// The deadline: the cycle gives w4 back, never a due worker.
	f.expect()
	f.clock.Step(SurgeReadyDeadline - 6*time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4"}))
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck))
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Warning SurgeWorkerStuck"),
		ContainSubstring("zone us-south-2 still without its new worker 60 minutes after the resize"))))
	g.Expect(f.cordoned()).NotTo(ContainElements(sdNodeName("w0"), sdNodeName("w1")), "no due worker is drained")

	// w4's Node runs no pod: the drain only cordons it (and excludes it from load balancers), then the volume detach
	// wait, then the removal by name.
	g.Expect(f.cordoned()).To(ContainElement("node-w4"), "the victim's Node is cordoned although it holds no pod")
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseDraining))
	f.expect()
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.Disruption.Phase).To(Equal(infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach))
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().RemoveWorker(gomock.Any(), poolTestClusterID, testResourceGroupID, "w4").Return(nil))...)
	f.clock.Step(20 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonReplacingWorker))))

	// IBM deleted w4: the resize back to 2 after the settle delay, then the end with the token released.
	f.workers = withState(f.workers, WorkerStateDeleted, "w4")
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "a give-back removes no due worker")
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(2)).Return(nil))...)
	f.clock.Step(2 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))
	f.ibmPool = ibmPool("workers", 2, "us-south-1", "us-south-2")
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.pool.Status.Disruption).To(Equal(infrav1.WorkerDisruptionStatus{}))
	g.Expect(f.lease()).To(BeNil(), "the token is released")
	g.Expect(f.pool.Status.Rollout.SurgeHold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck), "the hold stays")
}

// testSurgeGiveBackWaitsForListing: IBM shows the grown pool but lists none of its new workers yet when the owner moves
// spec.rollout.after ahead: no give-back and no resize back starts (gomock fails on any IBM call) while a zone is short
// before SurgeReadyDeadline, because a resize below IBM's size would leave IBM to choose which worker goes. Once IBM
// lists them, they are given back by name.
func testSurgeGiveBackWaitsForListing(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.pool.Spec.Rollout.After = metav1.NewTime(poolTestNow.Add(time.Hour))
	f.expect()
	f.clock.Step(30 * time.Second)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for IBM to list the new workers in zones us-south-1"))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()))

	f.addSurgeWorkers("provisioning", time.Time{})
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w4", "w5"}), "the listed new workers are given back by name")
}

// testSurgeSettleCountsNothing: the cycle's new workers vanish (removed out of band) before it removed anything; it
// settles and resizes back, but its planned victims w0 and w1, which IBM was never asked to remove, are not counted as
// removed, and the hold of an earlier refused growth stays.
func testSurgeSettleCountsNothing(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	hold := infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeRefused, Attempts: 4, InputsHash: SurgeInputsHash(f.pool.Spec),
		LastAttemptTime: metav1.NewTime(poolTestNow.Add(-2 * time.Hour)), RetryTime: metav1.NewTime(poolTestNow.Add(-time.Hour))}
	f.pool.Status.Rollout.SurgeHold = hold
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the planned victims")

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.workers = append(f.workers, poolWorker("w4", "us-south-1", WorkerStateDeleted, "normal"),
		poolWorker("w5", "us-south-2", WorkerStateDeleted, "normal"))
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(2)).Return(nil))...)
	f.clock.Step(5 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSettlingPoolSize))))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "w0 and w1 are still listed and due")
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(hold), "nothing completed")
}

// testSurgeRefusedNewBaseKeepsHold: the MachinePool grows during a cycle and IBM refuses the resize to the new base
// plus the surge; the cycle then settles with the surge workers as part of the new base, but its planned victims are
// not counted as removed and the refusal's hold stays.
func testSurgeRefusedNewBaseKeepsHold(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	f.machinePool.Spec.Replicas = ptr.To[int32](6)
	quota := &kubernetesservice.APIError{Operation: kubernetesservice.OpResizeWorkerPool, StatusCode: http.StatusBadRequest,
		Code: "E3d61", Description: "The worker quota of the account is reached."}
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(4)).Return(quota))...)
	f.clock.Step(5 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalGuarded, string(ReasonSurgeRefused))))
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeRefused))

	f.expect()
	f.clock.Step(4 * time.Minute)
	g.Expect(f.reconcile().Kind).To(Equal(OutcomeNotDone))
	g.Expect(f.pool.Status.Rollout.RemovedWorkers).To(HaveValue(BeZero()), "no due worker was removed")
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(hold), "the refusal's hold stays")
}

// testSurgeFixPackPublishedDuringCycle: IBM publishes fix pack _1541 while the cycle waits for its new workers, which
// IBM created on _1540, the newest when the cycle began (recorded in status.disruption.surge.targetWorkerVersion). They
// are judged against the cycle's version, so the cycle goes on to remove the due workers instead of giving its workers
// back and holding the surge until IBM lists yet another version.
func testSurgeFixPackPublishedDuringCycle(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.pool.Status.Disruption.Surge.TargetWorkerVersion).To(Equal("1.36.5_1540"), "the newest version when the cycle began")

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addSurgeWorkers(WorkerStateDeployed, poolTestNow)
	for i := range f.workers {
		f.workers[i].KubeVersionTarget = "1.36.5_1541"
	}
	f.expect()
	f.clock.Step(5 * time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalDrainRetry, string(ReasonDrainingNode))))
	g.Expect(f.pool.Status.TargetWorkerVersion).To(Equal("1.36.5_1541"), "IBM lists the new fix pack")
	g.Expect(f.pool.Status.Disruption.WorkerIDs).To(Equal([]string{"w0", "w1"}), "the due workers are removed")
	g.Expect(f.pool.Status.Rollout.SurgeHold).To(Equal(infrav1.PoolSurgeHold{}))
}

// testSurgeAddressStarvedWorker: the growth's worker w5 in us-south-2 stays provision_pending because its subnet has no
// free address, which IBM accepts (202) and retries without end, naming the subnet only in lifecycle.messageDetails
// (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1540). Before DisruptionSettleDelay the Surging message only
// waits for it; from then on it names w5 as provision_pending and where IBM's reason is, without IBM's text; at
// SurgeReadyDeadline the cycle gives its new workers back with SurgeWorkerStuck, never SurgeRefused or
// SurgeWorkerFailed, and the hold carries IBM's message and its details.
func testSurgeAddressStarvedWorker(t *testing.T) {
	g := NewWithT(t)
	f := newSurgeFixture(t)
	gomock.InOrder(append(f.expect(), f.ibm.EXPECT().ResizeWorkerPool(gomock.Any(), poolTestClusterID, testResourceGroupID, poolTestPoolID, int64(3)).Return(nil))...)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))

	f.ibmPool = ibmPool("workers", 3, "us-south-1", "us-south-2")
	f.addWorker("w4", "us-south-1", poolTestNow.Add(30*time.Second))
	starved := poolWorker("w5", "us-south-2", workerStateProvisionPending, "")
	starved.KubeVersionActual = ""
	starved.Message, starved.MessageDetails = "Attempting to provision worker (attempt 2)", "The subnet 'sn-2' has no available IPv4 addresses."
	f.workers = append(f.workers, starved)
	f.expect()
	f.clock.Step(time.Minute)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	g.Expect(f.upToDate().Message).To(ContainSubstring("waiting for worker w5 to be deployed, healthy and Ready"))
	g.Expect(f.upToDate().Message).NotTo(ContainSubstring("provision_pending"), "a worker IBM may still start is not named yet")

	f.expect()
	f.clock.Step(DisruptionSettleDelay)
	g.Expect(f.reconcile()).To(Equal(NotDone(IntervalPoolTransition, string(ReasonSurging))))
	message := f.upToDate().Message
	g.Expect(message).To(ContainSubstring("IBM still lists worker w5 provision_pending 3 minutes after the resize, as it does for " +
		"a worker whose subnet has no free address or whose quota is used up"))
	g.Expect(message).To(ContainSubstring("lifecycle messageDetails"))
	g.Expect(message).To(ContainSubstring("the cycle gives its new workers back at 2026-11-16T13:00:00Z"))
	g.Expect(message).NotTo(ContainSubstring("Attempting to provision"), "no IBM text on a message rewritten every reconcile")

	// IBM's attempt counter moves on; the condition does not churn.
	f.workers[len(f.workers)-1].Message = "Attempting to provision worker (attempt 21)"
	f.expect()
	f.clock.Step(time.Minute)
	f.reconcile()
	g.Expect(f.upToDate().Message).To(Equal(message))

	f.expect()
	f.clock.Step(SurgeReadyDeadline - DisruptionSettleDelay - 2*time.Minute)
	f.reconcile()
	hold := f.pool.Status.Rollout.SurgeHold
	g.Expect(hold.Reason).To(Equal(infrav1.PoolSurgeHoldSurgeWorkerStuck), "never SurgeRefused nor SurgeWorkerFailed")
	g.Expect(hold.Message).To(ContainSubstring("w5 provision_pending (Attempting to provision worker (attempt 21): The subnet " +
		"'sn-2' has no available IPv4 addresses.)"))
	g.Expect(f.events()).To(ContainElement(And(HavePrefix("Warning SurgeWorkerStuck"), ContainSubstring("no available IPv4 addresses"))))
}
