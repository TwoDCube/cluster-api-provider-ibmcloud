//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/test/e2e/managedtools"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The opt-in CA rotation lane: one IKS cluster in one zone whose CA the lane asks CAPIBM to rotate with
// spec.certificateAuthority.rotateAfter. It is its own Describe, "Managed CA rotation", with the label ca-rotation, so
// that the default focus of the managed jobs, "Managed Kubernetes" (hack/scripts/ci/ci-e2e.sh), never runs it: a
// rotation is two IBM steps of 30 to 50 minutes plus a drained replacement of every worker. Run it with
// E2E_FLAVOR=managed-iks-single-zone, for which ci-e2e.sh focuses on "Managed CA rotation" (or set
// GINKGO_FOCUS="Managed CA rotation" yourself). The lane runs within the same 4 h hard timeout as the ROKS lane:
// set-up 1, create about 23, pool add 5, the rotation (create step about 33, three replacements of 8 to 10 each, the
// Manual pool's hold of manualHold (7), rotate step about 34, plus up to two steady polls of 5 between the steps that
// wait on the pools) about 120, deletion 18.

const (
	// iksSingleZoneFlavor is the CA rotation lane's flavor: 1 zone x 2 cx2.2x4 workers (not HA), to cap the cost of a
	// lane whose disruption replaces every worker.
	iksSingleZoneFlavor = "managed-iks-single-zone"
	// caInitialWorkers is the initial pool's size, 2 workers in the one zone.
	caInitialWorkers int64 = 2
	// caExtraPoolReplicas is the size of the pool the lane adds in the same zone: with it the zone holds 3 workers, so
	// that each of the rotation's drains keeps the 2 workers that IBM's ALB PodDisruptionBudgets need
	// (drainWorkersPerZone), and the rotation replaces workers of two pools, which it must do one at a time. It is no
	// temporary worker for IBM's cluster minimum: the minimum holds no replacement
	// (managed.ClusterMinimumHoldsReplace), so the flavor itself rolls its 2 workers without one.
	caExtraPoolReplicas int32 = 1
	// caLaneTimeout is the CA rotation lane's hard timeout; it must not exceed managedtools.JanitorMinimumAge.
	caLaneTimeout = 4 * time.Hour
	// caRotationStartSkew is the margin the lane allows between rotateAfter and IBM's create trigger date, as CAPIBM
	// does (managed.CARotationStartSkew).
	caRotationStartSkew = managed.CARotationStartSkew
)

// caRollingPools are the CA rotation lane's pools during the rotation: the initial pool of 2, which the rotation step
// sets to the Automatic policy so that CAPIBM replaces its workers itself, and the added pool of 1, which keeps the
// Manual policy (the default) and so waits for the lane's spec.rollout.after, all in the one zone.
var caRollingPools = []rollingPool{
	{name: initialPoolName, replicas: int32(caInitialWorkers)},
	{name: extraPoolName, replicas: caExtraPoolReplicas},
}

var _ = Describe("Managed CA rotation", Label("managed", "ca-rotation"), func() {
	Context("IKS CA rotation lane on the managed-iks-single-zone flavor", Ordered, Label("iks"), func() {
		lane := &managedLane{input: managedLaneInput{
			SpecName:           "managed-iks-ca",
			Lane:               managedtools.LaneIKS,
			Flavor:             iksSingleZoneFlavor,
			WorkerMachineCount: caInitialWorkers,
			Timeout:            caLaneTimeout,
			Identity:           ControllerIdentityFixture{},
			RequiredVariables: []string{varRegion, varResourceGroupID, varVPCName, "IBMCLOUD_ZONE_1", "IBMCLOUD_SUBNET_NAME_1",
				varIKSVersion, varIKSUpgradeTo, varProbeImage},
		}}
		BeforeAll(lane.setUp)
		It("creates an IKS cluster with 1 zone x 2 workers from the managed-iks-single-zone flavor", lane.create)
		It("adds a worker pool of 1 worker in the same zone", func(specCtx SpecContext) {
			lane.addExtraPool(lane.stepContext(specCtx), caExtraPoolReplicas)
		})
		It("rotates the cluster CA on spec.certificateAuthority.rotateAfter: one new CA, the Automatic pool's workers replaced "+
			"by CAPIBM, the Manual pool's worker held until its spec.rollout.after, every worker drained through the Eviction "+
			"API, the rotate, a working new kubeconfig, and a control plane update held meanwhile", lane.rotateCA)
		It("deletes the cluster: IBM answers 404 and the LeftoverResources event is recorded", lane.delete)
	})
})

// rotateCA asks CAPIBM for a CA rotation and checks all of it:
//
//   - CertificateAuthorityUpToDate reaches True RotationComplete, and IBM reports rotation_complete for a rotation whose
//     create step began at or after rotateAfter (the record's startTime, within CARotationStartSkew);
//   - the worker cutoff is the end of IBM's create step (IBM's actionCompletedDate, after the record's startTime), and
//     the record holds the listing of the cluster's workers CAPIBM took during the create step, with every worker of
//     the rolling pools: IBM reports no creation date for a worker, and IBM's rotate counts every worker it lists
//     (confirmed by IBM's IKS API team), also one created during the create step (observed on IBM Cloud 2026-11-29);
//   - Manual stays manual: the initial pool, set to the Automatic policy just before the request, has its workers
//     replaced by CAPIBM, while the added pool, which keeps the Manual policy, waits: for manualHold its worker is not
//     replaced, the pool reports CARotationWaitingForRollout and counts it in status.caRotation, and the control plane
//     reports WaitingForWorkerRollout naming the pool and sends no rotate; then the lane, as the owner, sets the added
//     pool's spec.rollout.after to now, which replaces the worker (RolloutRequested) and lets the rotation go on;
//   - every worker that existed before the rotation was replaced (none of their provider IDs is left in either pool),
//     each drained through the Eviction API: a probe pod pinned to every worker must have been evicted, without a
//     PodDisruptionBudget violation (pinProbePods, stopAndExpectDrained), and each went through a surge cycle of the
//     default strategy: every WorkerRemoveRequested event recorded for them says so, the added pool's says
//     RolloutRequested (the events are recorded on every poll of the waits, so that none expires before it is read:
//     managedtools ReplaceRequests), and every Node of both pools runs the control plane's minor afterwards;
//   - the single-zone surge kept its capacity guarantee and ran in the cycles the default strategy gives: the pool size
//     samples of the Automatic initial pool (2 -> 3 -> 2, twice) and of the Manual added pool (1 -> 2 -> 1, once) never
//     show another size or fewer Ready and schedulable Nodes than the pool's workers (managedtools.CheckPoolSizeSamples),
//     and their SurgeCompleted events number exactly 2 and 1 cycles (managedtools.SurgeCycles), judged once both pools'
//     cycles have ended after the rotate request;
//   - the kubeconfig Secret works afterwards and holds another admin certificate than before, while the certificate of
//     the old CA no longer reaches the API server;
//   - a spec.version raise while IBM waits for the workers is held (VersionUpToDate BlockedByCARotation), and
//     spec.version goes back before the rotation ends, so that the lane runs no control plane update;
//   - the Normal events CARotationCreateRequested, CARotationRotateRequested and CARotationCompleted were recorded, each
//     checked right after its step, because the kind management cluster keeps events for one hour only.
//
// The drain proof uses a workload client built from the Secret before the rotation, whose certificate (of the old CA)
// IBM keeps accepting until well into its rotate step (about 22 minutes on IKS, observed on IBM Cloud 2026-11-26), so
// the probe is stopped as soon as CAPIBM has asked IBM to rotate. The pool size samplers read the Nodes with that client
// too; the pools' last cycles end minutes after the rotate request (their resize back), well within that time, and the
// samplers stop then. The initial pool goes back to the Manual policy once
// the rotation has completed, so that a fix pack IBM publishes meanwhile replaces nothing during the lane's last steps.
func (l *managedLane) rotateCA(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	before := []string{}
	workersOf := map[string][]string{}
	for _, pool := range caRollingPools {
		waitForPoolNodes(ctx, workload, pool.name, int(pool.replicas), l.intervals("wait-contract")...)
		current, err := getPool(ctx, c, l.poolKey(pool.name))
		Expect(err).NotTo(HaveOccurred())
		before = append(before, current.Spec.ProviderIDList...)
		for _, providerID := range current.Spec.ProviderIDList {
			worker, err := managedtools.WorkerIDOfProviderID(providerID)
			Expect(err).NotTo(HaveOccurred())
			workersOf[pool.name] = append(workersOf[pool.name], worker)
		}
	}
	Expect(before).To(HaveLen(int(caInitialWorkers) + int(caExtraPoolReplicas)))
	replaced := append(slices.Clone(workersOf[initialPoolName]), workersOf[extraPoolName]...)
	requests := managedtools.ReplaceRequests{}
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	l.deployProbe(ctx, workloadProxy, workload)
	pins := l.pinProbePods(ctx, workloadProxy, workload, caRollingPools...)
	oldKubeconfig := l.kubeconfigValue(ctx, c)
	surges := l.startCASurgeChecks(ctx, c, workload)

	probe := startDisruptionProbe(ctx, workload)
	l.setPoolPolicy(ctx, c, initialPoolName, infrav1.WorkerUpdatePolicyAutomatic)
	rotateAfter := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	Byf("Setting spec.certificateAuthority.rotateAfter of %s to %s", cp.Name, rotateAfter.Format(time.RFC3339))
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.CertificateAuthority.RotateAfter = rotateAfter
	Expect(c.Patch(ctx, cp, patch)).To(Succeed())

	// Each event is checked right after its step: the management cluster (the kind bootstrap cluster) keeps events for
	// kube-apiserver's default --event-ttl of one hour, and the create request lies about two hours before the end.
	eventually(ctx, func(g Gomega) {
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(current.Status.CertificateAuthority.Rotation.CreateRequestTime.IsZero()).To(BeFalse(),
			"CertificateAuthorityUpToDate: %s", caConditionText(current))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())
	l.expectControlPlaneEvent(ctx, c, managed.EventCARotationCreateRequested)

	// IBM has created the new CA and waits for the workers: a control plane update requested now must wait for the
	// rotation.
	eventually(ctx, func(g Gomega) {
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(current.Status.CertificateAuthority.Rotation.Step).To(Equal(managed.CARotationStatusReadyForRotation),
			"CertificateAuthorityUpToDate: %s", caConditionText(current))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())
	// The cutoff is the end of IBM's create step (IBM's rotate counted a worker created during the step, observed on IBM
	// Cloud 2026-11-29), and CAPIBM listed the cluster's workers while IBM ran the create step, every worker of the
	// rolling pools included: IBM reports no creation date for a worker, and its rotate counts every worker it lists
	// (confirmed by IBM's IKS API team).
	ready, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	readyRecord := ready.Status.CertificateAuthority.Rotation
	Expect(readyRecord.ReplaceWorkersCreatedBefore.Time).To(BeTemporally(">", readyRecord.StartTime.Time),
		"the cutoff is the end of IBM's create step, after its start")
	ibmReady, err := l.ibm.service.GetCluster(ctx, ready.Status.ClusterID, l.ibm.resourceGroupID)
	Expect(err).NotTo(HaveOccurred())
	if ibmReady.CARotationStatus == managed.CARotationStatusReadyForRotation {
		// IBM still waits for the workers (the Manual pool holds the rotate), so its dates are the ones CAPIBM read.
		createEnd, err := managed.ParseCARotationDate("actionCompletedDate", ibmReady.CARotationCompletedDate)
		Expect(err).NotTo(HaveOccurred())
		Expect(readyRecord.ReplaceWorkersCreatedBefore.Time).To(BeTemporally("==", createEnd),
			"the cutoff is IBM's actionCompletedDate of the create step")
	}
	Expect(readyRecord.Workers.Step).To(Equal(managed.CARotationStatusCreateInProgress), "listed during the create step")
	Expect(readyRecord.Workers.IDs).To(ContainElements(replaced), "every worker of the rolling pools is in the listing")
	l.expectVersionUpdateHeld(ctx, c)

	// CAPIBM replaces the Automatic pool's workers itself, and the rotation then waits for the owner of the Manual pool.
	// Every poll records the removal and surge events first: the replacements can take longer than the hour the
	// management cluster keeps an event.
	eventually(ctx, func(g Gomega) {
		l.recordRolloutEvents(ctx, g, c, requests, replaced, surges.records()...)
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(conditions.GetReason(current, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)).To(
			Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason),
			"CertificateAuthorityUpToDate: %s", caConditionText(current))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())
	l.expectManualPoolWaits(ctx, c, requests, workersOf)

	// The owner's rollout.after, after the cutoff, replaces the Manual pool's worker; CAPIBM asks IBM to rotate only once
	// every worker was replaced. Stop the drain proof right then, while the old certificate of the probe's client still
	// works.
	manualPool, err := getPool(ctx, c, l.poolKey(extraPoolName))
	Expect(err).NotTo(HaveOccurred())
	after := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	Byf("Setting spec.rollout.after of pool %s to %s, as the owner of a Manual pool does for a CA rotation", extraPoolName,
		after.Format(time.RFC3339))
	poolPatch := client.MergeFrom(manualPool.DeepCopy())
	manualPool.Spec.Rollout.After = after
	Expect(c.Patch(ctx, manualPool, poolPatch)).To(Succeed())
	eventually(ctx, func(g Gomega) {
		l.recordRolloutEvents(ctx, g, c, requests, replaced, surges.records()...)
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(current.Status.CertificateAuthority.Rotation.RotateRequestTime.IsZero()).To(BeFalse(),
			"CertificateAuthorityUpToDate: %s", caConditionText(current))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())
	for _, pool := range caRollingPools {
		current, err := getPool(ctx, c, l.poolKey(pool.name))
		Expect(err).NotTo(HaveOccurred())
		for _, id := range before {
			Expect(current.Spec.ProviderIDList).NotTo(ContainElement(id), "worker %s was not replaced before the rotate", id)
		}
	}
	probe.stopAndExpectDrained(ctx, workload, "CA rotation", pins, len(before))
	l.expectReplacedWithUpdate(ctx, c, workload, requests, workersOf)
	l.expectControlPlaneEvent(ctx, c, managed.EventCARotationRotateRequested)
	l.expectCASurges(ctx, c, requests, replaced, surges)

	eventually(ctx, func(g Gomega) {
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		condition := conditions.Get(current, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue), "%s: %s", condition.Reason, condition.Message)
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())
	l.setPoolPolicy(ctx, c, initialPoolName, infrav1.WorkerUpdatePolicyManual)

	cp, err = getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	record := cp.Status.CertificateAuthority.Rotation
	Expect(record.Step).To(Equal(managed.CARotationStatusComplete))
	Expect(record.StartTime.Time).To(BeTemporally(">=", rotateAfter.Add(-caRotationStartSkew)),
		"the rotation's create step began at or after rotateAfter")
	Expect(record.CompletionTime.IsZero()).To(BeFalse())
	ibmCluster, err := l.ibm.service.GetCluster(ctx, cp.Status.ClusterID, l.ibm.resourceGroupID)
	Expect(err).NotTo(HaveOccurred())
	Expect(ibmCluster.CARotationStatus).To(Equal(managed.CARotationStatusComplete), "IBM's caCertRotationStatus")
	rotated, err := managed.ParseCARotationDate("actionTriggerDate", ibmCluster.CARotationTriggerDate)
	Expect(err).NotTo(HaveOccurred())
	Expect(rotated).To(BeTemporally(">=", record.StartTime.Time), "IBM's rotate request follows the create")

	// The kubeconfig Secret holds an admin certificate of the new CA and works; the old one is refused.
	newKubeconfig := l.kubeconfigValue(ctx, c)
	Expect(clientCertificate(newKubeconfig)).NotTo(Equal(clientCertificate(oldKubeconfig)), "the Secret's admin certificate after the rotation")
	fresh := workloadClient(newKubeconfig)
	eventually(ctx, func(g Gomega) {
		g.Expect(fresh.List(ctx, &corev1.NodeList{})).To(Succeed())
	}, l.intervals("wait-contract")).Should(Succeed())
	Expect(workload.List(ctx, &corev1.NodeList{})).NotTo(Succeed(), "the old CA's certificate still reaches the API server")

	l.expectControlPlaneEvent(ctx, c, managed.EventCARotationCompleted)
	deletePinnedPods(ctx, fresh, l.intervals("wait-probe")...)
}

// caSurgeChecks are the checks of the CA rotation lane's single-zone surges, by IBM pool name: the pool size sampler of
// each rolling pool with what its samples must keep, and the record of its surge cycles.
type caSurgeChecks struct {
	samplers     map[string]*poolSizeSampler
	expectations map[string]managedtools.PoolSizeExpectation
	cycles       map[string]*managedtools.SurgeCycles
}

// startCASurgeChecks starts, before the rotation is requested, the surge checks of the lane's rolling pools: each pool's
// expectation (one zone, its size, and the default strategy status.rollout publishes: one surge worker, maxUnavailable
// 0), its pool size sampler and an empty record of its surge cycles.
//
// Parameters:
//   - ctx bounds the requests and the samplers (the step's context).
//   - c is a management cluster client with managedScheme.
//   - workload is the workload cluster's client (of the old CA; see rotateCA).
func (l *managedLane) startCASurgeChecks(ctx context.Context, c client.Client, workload client.Client) *caSurgeChecks {
	checks := &caSurgeChecks{samplers: map[string]*poolSizeSampler{}, expectations: map[string]managedtools.PoolSizeExpectation{},
		cycles: map[string]*managedtools.SurgeCycles{}}
	clusterID := l.clusterID(ctx, c)
	for _, pool := range caRollingPools {
		want := l.rolloutExpectation(ctx, c, pool.name, pool.replicas)
		Expect(want.Surge).To(Equal(int64(1)), "pool %s surges one worker in its zone with the default strategy "+
			"(status.rollout.maxSurgePerZone)", pool.name)
		Expect(want.MaxUnavailable).To(BeZero(), "pool %s keeps every worker available (status.rollout.maxUnavailable)", pool.name)
		checks.expectations[pool.name] = want
		checks.samplers[pool.name] = startPoolSizeSampler(ctx, l.ibm.service, workload, clusterID, l.ibm.resourceGroupID, pool.name)
		checks.cycles[pool.name] = managedtools.NewSurgeCycles(pool.name)
	}
	return checks
}

// records returns the records of the pools' surge cycles, for recordRolloutEvents.
func (s *caSurgeChecks) records() []*managedtools.SurgeCycles {
	records := make([]*managedtools.SurgeCycles, 0, len(caRollingPools))
	for _, pool := range caRollingPools {
		records = append(records, s.cycles[pool.name])
	}
	return records
}

// expectCASurges waits, after the rotate request, until no rolling pool has a surge cycle in flight (their last cycles
// resize back minutes after their old workers are gone, which is what lets CAPIBM request the rotate), recording the
// events on every poll, and then judges the surges: each pool's samples keep its capacity guarantee
// (poolSizeSampler.stopAndExpect), and each pool ran exactly as many surge cycles as it has workers, one per worker of
// its one zone with maxSurge 1, the last leaving no due worker (managedtools.SurgeCycles).
//
// Parameters:
//   - ctx bounds the requests and the wait.
//   - c is a management cluster client with managedScheme.
//   - requests is the record of the removals the step keeps; the wait reads the events into it.
//   - replaced are the IBM worker IDs the rotation replaces.
//   - surges are the checks startCASurgeChecks started.
func (l *managedLane) expectCASurges(ctx context.Context, c client.Client, requests managedtools.ReplaceRequests,
	replaced []string, surges *caSurgeChecks) {
	Byf("Waiting until the surge cycles of pools %s and %s have ended", initialPoolName, extraPoolName)
	eventually(ctx, func(g Gomega) {
		l.recordRolloutEvents(ctx, g, c, requests, replaced, surges.records()...)
		for _, pool := range caRollingPools {
			current, err := getPool(ctx, c, l.poolKey(pool.name))
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(current.Status.Disruption.Operation).To(BeEmpty(), "pool %s: status.disruption.operation", pool.name)
		}
	}, l.intervals("wait-pool-change")).Should(Succeed())
	l.recordRolloutEvents(ctx, Default, c, requests, replaced, surges.records()...)
	for _, pool := range caRollingPools {
		surges.samplers[pool.name].stopAndExpect(fmt.Sprintf("CA rotation's surge of pool %s", pool.name),
			surges.expectations[pool.name])
		Expect(surges.cycles[pool.name].Check(int(pool.replicas))).To(Succeed(), "the surge cycles of pool %s", pool.name)
	}
}

// expectManualPoolWaits checks, for manualHold once the rotation waits for the owner, that CAPIBM replaces no worker of
// the added pool, whose spec.workerUpdates.policy is Manual: its providerIDList keeps its workers from before the
// rotation, no worker disruption starts and no WorkerReplaceRequested event names its worker; WorkersUpToDate is False
// with reason CARotationWaitingForRollout and names the time to set spec.rollout.after after: the cutoff, because the
// pool's worker joined before the rotation and its Node dates it (status.caRotation.workersByListing 0), even when the
// control plane listed the cluster's workers for the rotation later; status.caRotation counts the worker for that
// cutoff; and the control plane keeps WaitingForWorkerRollout, names the pool, and sends no rotate.
//
// Parameters:
//   - ctx bounds the requests.
//   - c is a management cluster client with managedScheme.
//   - requests is the record of the replace requests the step keeps; the check reads the events into it.
//   - workersOf are the IBM worker IDs of each of the lane's pools from before the rotation, by pool name.
func (l *managedLane) expectManualPoolWaits(ctx context.Context, c client.Client, requests managedtools.ReplaceRequests,
	workersOf map[string][]string) {
	manualWorkers := workersOf[extraPoolName]
	waits := func(g Gomega) {
		l.recordReplaceRequests(ctx, g, c, requests, manualWorkers)
		for _, worker := range manualWorkers {
			g.Expect(requests[worker]).To(BeEmpty(), "CAPIBM asked IBM to replace worker %s of the Manual pool on its own", worker)
		}
		cp, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		cutoff := cp.Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore
		g.Expect(cutoff.IsZero()).To(BeFalse(), "the rotation's cutoff")
		g.Expect(cp.Status.CertificateAuthority.Rotation.RotateRequestTime.IsZero()).To(BeTrue(),
			"no rotate while the Manual pool's worker waits: %s", caConditionText(cp))
		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason),
			"CertificateAuthorityUpToDate: %s", condition.Message)
		g.Expect(condition.Message).To(ContainSubstring(l.poolKey(extraPoolName).Name + ": 1 worker, waiting for its " +
			"spec.rollout.after (Manual policy)"))
		pool, err := getPool(ctx, c, l.poolKey(extraPoolName))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pool.Spec.WorkerUpdates.Policy).To(BeElementOf(infrav1.WorkerUpdatePolicy(""), infrav1.WorkerUpdatePolicyManual))
		g.Expect(pool.Status.Disruption.Operation).To(BeEmpty(), "pool %s (Manual) status.disruption", pool.Name)
		g.Expect(pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To(caExtraPoolReplicas)), "pool %s status.caRotation", pool.Name)
		g.Expect(pool.Status.CARotation.WorkersCreatedBefore.Time).To(BeTemporally("==", cutoff.Time))
		upToDate := currentCondition(pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
		g.Expect(upToDate).NotTo(BeNil(), "pool %s condition %s for generation %d", pool.Name,
			infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, pool.Generation)
		g.Expect(upToDate.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason),
			"pool %s: %s", pool.Name, upToDate.Message)
		// A Manual pool's spec.rollout.after replaces a worker that only IBM's listing places before the cutoff (it has no
		// Node older than the cutoff) only at or after the listing's time, which CAPIBM may take after IBM's trigger (when it
		// first sees the rotation at ready_for_rotation, for example after a manager restart). The message names the later
		// of the two only for a pool with such a worker; this pool's worker joined before the rotation, so its Node dates it
		// and the message names the cutoff whenever the listing was taken.
		g.Expect(pool.Status.CARotation.WorkersByListing).To(Equal(ptr.To[int32](0)),
			"pool %s status.caRotation.workersByListing: its worker joined before the rotation", pool.Name)
		from := cutoff
		if byListing := pool.Status.CARotation.WorkersByListing; byListing == nil || *byListing > 0 {
			if listed := cp.Status.CertificateAuthority.Rotation.Workers.ListTime; listed.After(cutoff.Time) {
				from = listed
			}
		}
		g.Expect(upToDate.Message).To(ContainSubstring("set spec.rollout.after to a time after " +
			from.UTC().Format(time.RFC3339)))
		for _, worker := range manualWorkers {
			g.Expect(slices.ContainsFunc(pool.Spec.ProviderIDList, func(providerID string) bool {
				id, err := managedtools.WorkerIDOfProviderID(providerID)
				return err == nil && id == worker
			})).To(BeTrue(), "worker %s of the Manual pool %s is still there", worker, pool.Name)
		}
	}
	Byf("Checking for %s that the CA rotation waits for the owner of the Manual pool %s", manualHold, extraPoolName)
	eventually(ctx, waits, l.intervals("wait-contract")).Should(Succeed())
	Consistently(ctx, waits, manualHold, 20*time.Second).Should(Succeed())
}

// expectVersionUpdateHeld raises spec.version to IKS_VERSION_UPGRADE_TO while IBM waits for the workers of the CA
// rotation, expects VersionUpToDate BlockedByCARotation, and sets spec.version back to IKS_VERSION, so that no
// control plane update follows the rotation. The control plane's webhook admits both changes: a raise to a minor IBM's
// upgrade path lists for the cluster (the lane waits for status.controlPlaneVersion.available to list it first,
// expectUpgradeListed), and the control plane's own minor.
//
// Parameters:
//   - ctx bounds the requests and the wait.
//   - c is a management cluster client.
func (l *managedLane) expectVersionUpdateHeld(ctx context.Context, c client.Client) {
	setVersion := func(version string) {
		cp, err := getControlPlane(ctx, c, l.cluster())
		Expect(err).NotTo(HaveOccurred())
		Byf("Setting spec.version of %s to %s", cp.Name, version)
		patch := client.MergeFrom(cp.DeepCopy())
		cp.Spec.Version = version
		Expect(c.Patch(ctx, cp, patch)).To(Succeed())
	}
	l.expectUpgradeListed(ctx, c, e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo))
	setVersion(e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo))
	eventually(ctx, func(g Gomega) {
		cp, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason),
			"VersionUpToDate: %s", condition.Message)
		g.Expect(conditions.IsTrue(cp, controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)).To(BeFalse())
	}, l.intervals("wait-contract")).Should(Succeed())
	setVersion(e2eConfig.GetVariableOrEmpty(varIKSVersion))
}

// kubeconfigValue returns the value of the cluster's kubeconfig Secret (<cluster>-kubeconfig).
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client.
func (l *managedLane) kubeconfigValue(ctx context.Context, c client.Client) []byte {
	secret := &corev1.Secret{}
	Expect(c.Get(ctx, client.ObjectKey{Namespace: l.namespace.Name, Name: l.clusterName + "-kubeconfig"}, secret)).To(Succeed())
	Expect(secret.Data["value"]).NotTo(BeEmpty(), "the kubeconfig Secret's value")
	return secret.Data["value"]
}

// clientCertificate returns the client certificate of a kubeconfig's current context. It never logs the kubeconfig,
// which holds the cluster-admin key. kubeconfig is the Secret's value.
func clientCertificate(kubeconfig []byte) []byte {
	config, err := clientcmd.Load(kubeconfig)
	Expect(err).NotTo(HaveOccurred(), "the kubeconfig Secret does not parse")
	kubeContext := config.Contexts[config.CurrentContext]
	Expect(kubeContext).NotTo(BeNil(), "the kubeconfig has no current context")
	user := config.AuthInfos[kubeContext.AuthInfo]
	Expect(user).NotTo(BeNil(), "the kubeconfig's current context names no user")
	Expect(user.ClientCertificateData).NotTo(BeEmpty(), "the kubeconfig's user has no client certificate")
	return bytes.Clone(user.ClientCertificateData)
}

// workloadClient returns an uncached client of the workload cluster for a kubeconfig, with managedScheme.
// kubeconfig is the Secret's value.
func workloadClient(kubeconfig []byte) client.Client {
	restConfig, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	Expect(err).NotTo(HaveOccurred(), "building a REST config from the kubeconfig Secret")
	restConfig.Timeout = 30 * time.Second
	c, err := client.New(restConfig, client.Options{Scheme: managedScheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// caConditionText returns the CertificateAuthorityUpToDate condition of cp for a message.
func caConditionText(cp *controlplanev1.IBMCloudManagedControlPlane) string {
	condition := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
	if condition == nil {
		return "not set"
	}
	return fmt.Sprintf("%s %s: %s", condition.Status, condition.Reason, condition.Message)
}

// recordReplaceRequests reads the namespace's WorkerReplaceRequested events once and records each message that names
// one of the workers in requests (managedtools ReplaceRequests.Record). The CA rotation calls it on every poll of its
// wait for the rotate: the kind management cluster keeps events for one hour only, and the replacements of the lane's
// workers can take longer, so a reading at the end could miss the first ones.
//
// Parameters:
//   - ctx bounds the request.
//   - g is the Gomega of the enclosing Eventually.
//   - c is a management cluster client.
//   - requests is the record the step keeps.
//   - workers are the IBM worker IDs the rotation replaces.
func (l *managedLane) recordReplaceRequests(ctx context.Context, g Gomega, c client.Client, requests managedtools.ReplaceRequests,
	workers []string) {
	events := &corev1.EventList{}
	g.Expect(c.List(ctx, events, client.InNamespace(l.namespace.Name))).To(Succeed())
	var messages []string
	for _, event := range events.Items {
		if event.Reason == managed.EventWorkerReplaceRequested || event.Reason == managed.EventWorkerRemoveRequested {
			messages = append(messages, event.Message)
		}
	}
	requests.Record(messages, workers)
}

// expectReplacedWithUpdate checks how every worker of the rotation was replaced. The lane's pools keep the default
// strategy, so each worker went through a surge cycle: removed by name once the cycle's new worker was up, one
// WorkerRemoveRequested message per worker ("by name for the rolling update (<reason>)"). The Automatic initial pool's
// workers were removed by CAPIBM on its own, for the rotation or for another reason the Automatic policy acts on (a fix
// pack IBM published meanwhile); the worker of the Manual added pool by the owner's spec.rollout.after
// (RolloutRequested). A surge worker takes IBM's update when IBM creates it, which the message cannot show, so the step
// also checks that every Node of both pools runs the control plane's minor (the kubelet check below). It reads
// the events once more first, for a request that the last poll of the wait did not see yet.
//
// Parameters:
//   - ctx bounds the requests.
//   - c is a management cluster client.
//   - workload is the workload cluster's client.
//   - requests is the record of the waits (recordReplaceRequests).
//   - workersOf are the IBM worker IDs of each of the lane's pools from before the rotation, by pool name.
func (l *managedLane) expectReplacedWithUpdate(ctx context.Context, c, workload client.Client, requests managedtools.ReplaceRequests,
	workersOf map[string][]string) {
	all := append(slices.Clone(workersOf[initialPoolName]), workersOf[extraPoolName]...)
	minor := l.controlPlaneMinorNow(ctx, c)
	eventually(ctx, func(g Gomega) {
		l.recordReplaceRequests(ctx, g, c, requests, all)
		g.Expect(requests.Check(workersOf[initialPoolName], "by name for the rolling update (")).To(Succeed(),
			"CAPIBM replaced the Automatic pool's workers through surge cycles, one WorkerRemoveRequested event per replaced worker")
		g.Expect(requests.Check(workersOf[extraPoolName], "by name for the rolling update (RolloutRequested)")).To(Succeed(),
			"the owner's spec.rollout.after replaced the Manual pool's worker through a surge cycle")
		for _, pool := range caRollingPools {
			nodes, err := poolNodes(ctx, workload, pool.name)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(nodes).To(HaveLen(int(pool.replicas)), "Nodes of IBM pool %s", pool.name)
			for i := range nodes {
				nodeMinor, err := managedtools.KubeletMinor(nodes[i].Status.NodeInfo.KubeletVersion)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(nodeMinor).To(Equal(minor), "kubelet of Node %s of IBM pool %s: the surge worker comes on the control "+
					"plane's minor", nodes[i].Name, pool.name)
			}
		}
	}, l.intervals("wait-contract")).Should(Succeed())
}

// expectControlPlaneEvent waits until the control plane of the lane has an Event with the reason. The CA rotation lane
// calls it right after the step that emits the event, because the kind management cluster keeps events for
// kube-apiserver's default --event-ttl of one hour and a rotation takes about two hours, so an event looked for at the
// end of the rotation may be gone already.
//
// Parameters:
//   - ctx bounds the requests and the wait.
//   - c is a management cluster client.
//   - reason is the event reason, for example managed.EventCARotationCreateRequested.
func (l *managedLane) expectControlPlaneEvent(ctx context.Context, c client.Client, reason string) {
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	eventually(ctx, func(g Gomega) {
		_, err := findEvent(ctx, c, l.namespace.Name, cp.Name, reason)
		g.Expect(err).NotTo(HaveOccurred())
	}, l.intervals("wait-contract")).Should(Succeed())
}
