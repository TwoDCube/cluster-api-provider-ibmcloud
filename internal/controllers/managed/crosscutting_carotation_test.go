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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// TestCARotationFlow drives a CA rotation that the owner asks for with spec.certificateAuthority.rotateAfter through the
// three managed controllers (the harness of flow_helpers_test.go), on a Cluster with two pools of two workers each: the
// initial pool keeps the Automatic policy, the spare pool the Manual one (the default). CAPIBM asks IBM for a new CA
// once and waits through IBM's create step; then it replaces the two workers of the Automatic pool, one at a time and
// drained (one disruption per Cluster, the drain-safety invariant checked after every single reconcile), and none of the
// Manual pool: Manual stays manual. The Manual pool reports its workers (CARotationWaitingForRollout, status.caRotation
// counts them), the control plane names the pool and the cutoff (WaitingForWorkerRollout) and sends no rotate, however
// long it waits. The owner then sets the Manual pool's spec.rollout.after to now, which replaces its two workers the same
// way; the control plane asks IBM to rotate once every pool reports its workers replaced (IBM's simulated Effc1 would
// refuse an earlier request), and CAPIBM reports the rotation complete. Every replace takes IBM's update: none is sent
// with update=false. The kubeconfig Secret is refreshed at every step of the rotation (its ca-rotation-marker follows
// IBM), and the pools' share of the rotation (status.caRotation) is cleared once IBM rotates.
func TestCARotationFlow(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-rotation", replicas: 2, sparePool: true})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("both pools are ready", 20, f.clusterReady)
	automaticBefore, manualBefore := f.ibm.liveWorkerIDsOf(flowClusterID+"-default"), f.ibm.liveWorkerIDsOf(flowClusterID+"-spare")
	g.Expect(automaticBefore).To(HaveLen(2))
	g.Expect(manualBefore).To(HaveLen(2))
	kubeconfigFetches := len(f.ibm.callsOf("GetAdminKubeconfig"))

	// The owner asks for a rotation now (a GitOps change of the control plane manifest).
	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()

	markers := []string{}
	f.afterReconcile = func() {
		f.expectOnlyTokenHolderCordons()
		if secret := (&corev1.Secret{}); f.get(flowClusterName+"-kubeconfig", secret) {
			marker := secret.Annotations[managedscope.KubeconfigCARotationMarkerAnnotation]
			if marker != "" && (len(markers) == 0 || markers[len(markers)-1] != marker) {
				markers = append(markers, marker)
			}
		}
	}
	f.drive("IBM waits for the workers", 20, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
	})
	cutoff := f.controlPlane().Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore
	// The control plane listed the workers at its first look at the create step, a round after its createCA, before the
	// cutoff, the end of the step: a Manual pool's spec.rollout.after must lie after the cutoff, and the messages name it
	// alone.
	listed := f.controlPlane().Status.CertificateAuthority.Rotation.Workers.ListTime
	g.Expect(listed.Time).To(BeTemporally("<", cutoff.Time))
	g.Expect(cutoff.Time).To(BeTemporally(">", f.controlPlane().Status.CertificateAuthority.Rotation.StartTime.Time),
		"the cutoff is the end of the create step, not its trigger")

	// CAPIBM replaces the Automatic pool's workers and waits for the owner of the Manual pool.
	waitingForTheOwner := func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason
	}
	f.drive("the Automatic pool's workers are replaced and the Manual pool waits for its owner", 80, waitingForTheOwner)
	for range 5 {
		f.round()
	}
	g.Expect(waitingForTheOwner()).To(BeTrue(), "nothing moves until the owner sets spec.rollout.after")
	replaced := f.ibm.callsOf("ReplaceWorker")
	g.Expect(replaced).To(ConsistOf("ReplaceWorker "+automaticBefore[0], "ReplaceWorker "+automaticBefore[1]),
		"only the Automatic pool's workers, once each")
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(BeEmpty(), "no rotate while a Manual pool's workers wait")
	manual := f.pool(flowSparePool)
	g.Expect(conditions.GetReason(manual, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)).To(
		Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason))
	g.Expect(conditions.GetMessage(manual, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)).To(
		ContainSubstring("set spec.rollout.after to a time after " + cutoff.UTC().Format(time.RFC3339) + " to replace them"))
	g.Expect(manual.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](2)), "the Manual pool counts its waiting workers")
	g.Expect(conditions.GetMessage(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)).To(
		ContainSubstring("left: " + flowSparePool + ": 2 workers, waiting for its spec.rollout.after (Manual policy)"))
	g.Expect(f.ibm.liveWorkerIDsOf(flowClusterID+"-spare")).To(Equal(manualBefore), "the Manual pool keeps its workers")

	// The owner sets the Manual pool's spec.rollout.after to now, after the cutoff.
	rollout := f.poolManifest(flowSparePool, "spare", "", "")
	rollout.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.apply(rollout)
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.IsTrue(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) &&
			conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
				controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.drive("the pools are up to date", 10, f.poolsUpToDate)
	f.afterReconcile = nil

	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1), "exactly one createCA")
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1), "exactly one rotateCACert, after every worker was replaced")
	replaced = f.ibm.callsOf("ReplaceWorker")
	g.Expect(replaced).To(HaveLen(4), "every worker of both pools once")
	g.Expect(slices.Compact(slices.Sorted(slices.Values(replaced)))).To(ConsistOf("ReplaceWorker "+automaticBefore[0],
		"ReplaceWorker "+automaticBefore[1], "ReplaceWorker "+manualBefore[0], "ReplaceWorker "+manualBefore[1]),
		"only workers from before the rotation are replaced")
	g.Expect(f.ibm.callsOf("ReplaceWorkerWithoutUpdate")).To(BeEmpty(), "no replace keeps a worker's version")
	g.Expect(f.events).NotTo(ContainElement(ContainSubstring("with update=false")))
	g.Expect(f.events).To(ContainElement(ContainSubstring("of pool default with update=true (CARotationRequested)")),
		"CAPIBM replaced the Automatic pool's workers for the rotation")
	g.Expect(f.events).To(ContainElement(ContainSubstring("of pool spare with update=true (RolloutRequested)")),
		"the owner's rollout.after replaced the Manual pool's workers")
	g.Expect(f.events).NotTo(ContainElement(ContainSubstring("of pool spare with update=true (CARotationRequested)")),
		"CAPIBM replaced no worker of the Manual pool for the rotation on its own")
	g.Expect(f.workload.cordoned(t)).To(BeEmpty())
	g.Expect(f.ibm.callsOf("UpdateControlPlaneVersion")).To(BeEmpty())

	record := f.controlPlane().Status.CertificateAuthority.Rotation
	g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(BeTemporally("==", cutoff.Time))
	g.Expect(record.CompletionTime.IsZero()).To(BeFalse())
	g.Expect(record.Step).To(Equal(managedscope.CARotationStatusComplete))
	for _, name := range f.poolNames() {
		g.Expect(f.pool(name).Status.CARotation.WorkersToReplace).To(BeNil(), "pool %s's share is cleared after the rotation", name)
	}
	g.Expect(f.events).To(ContainElements(
		ContainSubstring("Normal CARotationCreateRequested"),
		ContainSubstring("Normal CARotationRotateRequested"),
		ContainSubstring("Normal CARotationCompleted"),
	))

	// The kubeconfig follows IBM at every step: one refresh per marker change.
	g.Expect(markers).To(HaveLen(4), "create_in_progress, ready_for_rotation, rotating, rotation_complete: %v", markers)
	for i, step := range []string{"create_in_progress|", "ready_for_rotation|", "rotating|", "rotation_complete|"} {
		g.Expect(markers[i]).To(HavePrefix(step))
	}
	g.Expect(len(f.ibm.callsOf("GetAdminKubeconfig")) - kubeconfigFetches).To(BeNumerically(">=", 4))

	// Nothing more happens: the request is satisfied.
	calls := f.ibm.callCount()
	for range 3 {
		f.round()
	}
	for _, call := range f.ibm.callsSince(calls) {
		g.Expect(call).NotTo(Or(HavePrefix("CreateCA"), HavePrefix("RotateCACertificate"), HavePrefix("ReplaceWorker")))
	}
}

// TestCARotationFlowOnAOneWorkerCluster drives a CA rotation of an IKS cluster with one worker, IBM's minimum, whose
// pool keeps the Manual policy, through the three managed controllers. CAPIBM replaces nothing on its own; the owner's
// spec.rollout.after then replaces the only worker. IBM's minimum does not hold a replace, which deletes a worker and
// creates its replacement in the same pool (confirmed by the IKS API team, 2026-11-28), so CAPIBM replaces it without
// a temporary second one (no resize), and the cluster has no ready worker until the replacement is up. The replace takes
// IBM's update, and the rotation completes with one createCA and one rotateCACert.
func TestCARotationFlowOnAOneWorkerCluster(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-one-worker"})
	f.reapply()
	f.drive("the cluster and its pool are ready", 20, f.clusterReady)
	before := f.ibm.liveWorkerIDs()
	g.Expect(before).To(HaveLen(1))

	// A cluster IBM created within CARotationStartSkew of rotateAfter counts as created after it, with a CA newer than
	// requested; one worker is ready that soon, so the request comes later.
	f.clock.Step(managedscope.CARotationStartSkew + time.Minute)
	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.drive("the Manual pool waits for its owner", 40, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason
	})
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(BeEmpty(), "CAPIBM replaces no worker of a Manual pool on its own")

	// fewestReady is the fewest ready workers IBM listed after any single reconcile of the rollout.
	fewestReady := len(before)
	f.afterReconcile = func() {
		f.ibm.mu.Lock()
		defer f.ibm.mu.Unlock()
		ready := 0
		for _, w := range f.ibm.workers {
			if managedscope.IsWorkerReady(w) {
				ready++
			}
		}
		fewestReady = min(fewestReady, ready)
	}
	rollout := f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, "")
	rollout.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.apply(rollout)
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.drive("the pool is up to date", 10, f.poolsUpToDate)
	f.afterReconcile = nil

	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(Equal([]string{"ReplaceWorker " + before[0]}), "the only worker, once")
	g.Expect(f.ibm.callsOf("ReplaceWorkerWithoutUpdate")).To(BeEmpty(), "the replace takes IBM's update")
	g.Expect(f.events).To(ContainElement(ContainSubstring("with update=true (RolloutRequested)")))
	g.Expect(fewestReady).To(BeZero(), "the cluster ran without a ready worker while IBM replaced its only one")
	g.Expect(f.ibm.callsOf("ResizeWorkerPool")).To(BeEmpty(), "no temporary worker")
	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1))
	g.Expect(f.ibm.liveWorkerIDs()).To(HaveLen(1))
	g.Expect(f.ibm.liveWorkerIDs()).NotTo(ContainElement(before[0]))
}

// TestCARotationFlowWithAControlPlanePatch drives a CA rotation during which IBM applies a control plane patch of its
// own once it waits for the workers (ready_for_rotation): IBM shows the patch as a newer targetVersion and masterState
// updating, and applies it during the rotation (Confirmed by the IKS API team, 2026-11-28: IBM applies patches while a
// CA rotation is in progress and refuses only minor updates). The control plane reports the patch (RollingOut), but
// nothing of the rotation waits for it: the pools go on replacing their workers while IBM applies it, and the rotate
// goes out when they are done. The rotation completes with one createCA and one rotateCACert, both workers of the
// Automatic pool replaced once, and the patch applied before the rotation has completed.
func TestCARotationFlowWithAControlPlanePatch(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-patch", replicas: 2})
	// The pool keeps the Automatic policy, so that CAPIBM replaces its workers for the rotation itself.
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	before := map[string]bool{}
	for _, id := range f.ibm.liveWorkerIDs() {
		before[id] = true
	}
	g.Expect(before).To(HaveLen(2))
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}

	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	f.drive("IBM waits for the workers", 20, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
	})
	const patch = "1.36.6_1541"
	f.ibm.queueControlPlanePatch(patch)
	f.drive("the control plane sees the patch IBM applies", 3, func() bool {
		return f.controlPlane().Status.ControlPlaneVersion.Target == patch
	})
	g.Expect(conditions.IsTrue(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)).To(BeTrue(),
		"the control plane reports IBM's patch")
	replacesBefore := len(f.ibm.callsOf("ReplaceWorker"))
	// While IBM applies the patch, the pool never waits for it, and the control plane asks IBM to rotate as soon as the
	// workers are replaced, while the patch still runs.
	rotatedDuringThePatch := false
	f.afterReconcile = func() {
		f.expectOnlyTokenHolderCordons()
		g.Expect(conditions.GetReason(f.pool(flowDefaultPool), infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)).NotTo(
			Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForControlPlaneUpgradeReason), "a patch holds no CA replacement")
		f.ibm.mu.Lock()
		patching := f.ibm.patchRounds > 0
		f.ibm.mu.Unlock()
		if patching && len(f.ibm.callsOf("RotateCACertificate")) > 0 {
			rotatedDuringThePatch = true
		}
	}
	f.drive("IBM applies its patch during the rotation", 2*flowPatchRounds, func() bool { return f.ibm.controlPlaneVersion() == patch })
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	g.Expect(rotatedDuringThePatch).To(BeTrue(), "CAPIBM asked IBM to rotate while IBM applied its patch")
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	g.Expect(len(f.ibm.callsOf("ReplaceWorker"))).To(BeNumerically(">", replacesBefore), "the pool went on replacing workers")
	f.afterReconcile = nil

	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1))
	replaced := f.ibm.callsOf("ReplaceWorker")
	g.Expect(replaced).To(HaveLen(2), "both workers once")
	for _, call := range replaced {
		g.Expect(before).To(HaveKey(strings.TrimPrefix(call, "ReplaceWorker ")))
	}
	g.Expect(f.ibm.callsOf("ReplaceWorkerWithoutUpdate")).To(BeEmpty(), "every replace takes IBM's update")
	g.Expect(f.ibm.callsOf("UpdateControlPlaneVersion")).To(BeEmpty(), "the patch is IBM's own")
	g.Expect(f.events).NotTo(ContainElement(ContainSubstring("WaitingForControlPlaneUpgrade")))
}

// TestCARotationFlowAfterRefusedRequests drives a CA rotation in which IBM refuses CAPIBM's first createCA with the live
// 404 A0006 of 2026-11-27 and its first rotateCACert with a 404 G0004, through the three managed controllers, while
// GetCluster finds the cluster all along. Each refusal reaches CertificateAuthorityUpToDate with IBM's status, code and
// description at once and stays there, word for word, until the request goes out again when its hold ends (ten minutes
// for createCA, five for rotateCACert); the condition never claims that IBM may show the step yet. The second requests
// are taken, the workers are replaced once, and the rotation completes: two createCA, two rotateCACert, one event each.
// The pool follows the Automatic policy, so that CAPIBM replacing its workers for the rotation does not depend on how
// the Manual policy treats a CA rotation: IBM's refusals, not the policy, are what this flow checks.
func TestCARotationFlowAfterRefusedRequests(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-refused", replicas: 2})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	g.Expect(f.pool(flowDefaultPool).Spec.WorkerUpdates.Policy).To(Equal(infrav1.WorkerUpdatePolicyAutomatic))
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}
	f.ibm.refuseNextCA(kubernetesservice.OpCreateCA, caTestA0006(kubernetesservice.OpCreateCA))
	f.ibm.refuseNextCA(kubernetesservice.OpRotateCACertificate, ibmError(kubernetesservice.OpRotateCACertificate, http.StatusNotFound, "G0004"))

	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()

	// requestTimes holds when each CA request went out, by operation; refusals the condition each refusal left.
	requestTimes := map[string][]time.Time{}
	refusals := map[string]string{}
	caCondition := func() *metav1.Condition {
		return conditions.Get(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
	}
	f.afterReconcile = func() {
		f.expectOnlyTokenHolderCordons()
		for _, op := range []string{"CreateCA", "RotateCACertificate"} {
			if sent := len(f.ibm.callsOf(op)); sent > len(requestTimes[op]) {
				requestTimes[op] = append(requestTimes[op], f.clock.Now())
				if sent == 1 {
					refusals[op] = caCondition().Message
				}
			}
			if len(requestTimes[op]) == 1 {
				// Between the refused request and the next one, the condition is IBM's refusal, word for word.
				current := caCondition()
				g.Expect(current.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason),
					"%s refused at %s, now %s", op, requestTimes[op][0], f.clock.Now())
				g.Expect(current.Message).To(Equal(refusals[op]))
				g.Expect(conditions.IsTrue(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition)).To(
					BeTrue(), "GetCluster finds the cluster")
			}
		}
	}
	f.drive("the CA rotation is complete after the refusals", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.afterReconcile = nil

	g.Expect(refusals["CreateCA"]).To(HavePrefix("IBM Cloud answered CAPIBM's request asking for a new CA of IBM cluster " +
		flowClusterID + " with HTTP 404 (IBM code A0006, \"The specified cluster could not be found. If applicable, make sure that " +
		"you target the correct resource group or region.\"), although GetCluster found the cluster in resource group"))
	g.Expect(refusals["RotateCACertificate"]).To(HavePrefix("IBM Cloud answered CAPIBM's request asking to rotate IBM cluster " +
		flowClusterID + " to its new CA with HTTP 404 (IBM code G0004), although GetCluster found the cluster"))
	for op, message := range refusals {
		g.Expect(message).NotTo(ContainSubstring("does not show"), op)
		g.Expect(message).NotTo(ContainSubstring("incident"), op)
	}

	// Each request went out twice: again when its hold ended, in the first round after it (the rounds are a minute).
	g.Expect(requestTimes["CreateCA"]).To(HaveLen(2))
	g.Expect(requestTimes["CreateCA"][1].Sub(requestTimes["CreateCA"][0])).To(And(
		BeNumerically(">=", 10*time.Minute), BeNumerically("<", 10*time.Minute+flowRoundStep)), "caCreateGrace")
	g.Expect(requestTimes["RotateCACertificate"]).To(HaveLen(2))
	g.Expect(requestTimes["RotateCACertificate"][1].Sub(requestTimes["RotateCACertificate"][0])).To(And(
		BeNumerically(">=", caRotateRetryForTest), BeNumerically("<", caRotateRetryForTest+flowRoundStep)), "caRotateRetry")
	g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(2)))
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(HaveLen(2), "both workers once")

	count := func(reason string) int {
		n := 0
		for _, event := range f.events {
			if strings.Contains(event, " "+reason+" ") {
				n++
			}
		}
		return n
	}
	g.Expect(count("CARotationCreateRequested")).To(Equal(1), "IBM took one createCA")
	g.Expect(count("CARotationRotateRequested")).To(Equal(1), "IBM took one rotateCACert")
	g.Expect(count("CARotationCompleted")).To(Equal(1))
}

// TestCARotationFlowWithWorkersThatNeverJoined drives a CA rotation on a Cluster whose two pools each have a worker
// that IBM lists deployed but that never joined the workload cluster as a Node (H10, Confirmed by the IKS API team,
// 2026-11-28: IBM's Effc1 check counts every worker IBM lists, also one without a Node, and compares it with the
// create's trigger). IBM reports no creation date for a worker, so the control plane lists the cluster's workers at
// its first look at the create step, and the pools count the workers in that listing as created before the cutoff:
// the Automatic pool replaces both of its workers, the one without a Node first (it holds every other replace of the
// pool while it is left), and the Manual pool counts both until the owner's spec.rollout.after, set after the cutoff,
// replaces them, the one without a Node too. IBM's simulated Effc1 would refuse a rotate while either is left, so the
// single rotateCACert shows that the rotation does not stall on a worker that never joined.
func TestCARotationFlowWithWorkersThatNeverJoined(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-never-joined", replicas: 2, sparePool: true})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("both pools are ready", 20, f.clusterReady)
	automaticBefore, manualBefore := f.ibm.liveWorkerIDsOf(flowClusterID+"-default"), f.ibm.liveWorkerIDsOf(flowClusterID+"-spare")
	g.Expect(automaticBefore).To(HaveLen(2))
	g.Expect(manualBefore).To(HaveLen(2))
	// One worker of each pool never joined: IBM lists it deployed and healthy, the workload cluster has no Node for it.
	neverJoined := []string{automaticBefore[1], manualBefore[1]}
	for _, id := range neverJoined {
		g.Expect(f.workload.removeNode(id)).To(Succeed())
	}
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}

	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	f.drive("IBM waits for the workers", 20, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
	})
	record := f.controlPlane().Status.CertificateAuthority.Rotation
	g.Expect(record.Workers.Step).To(Equal(managedscope.CARotationStatusCreateInProgress), "listed at the first look at the create step")
	g.Expect(record.Workers.IDs).To(ConsistOf(append(slices.Clone(automaticBefore), manualBefore...)))
	g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(BeTemporally(">", record.Workers.ListTime.Time),
		"the cutoff is the end of the create step, after the listing")

	f.drive("the Automatic pool's workers are replaced and the Manual pool waits for its owner", 80, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason
	})
	replaced := f.ibm.callsOf("ReplaceWorker")
	g.Expect(replaced).To(Equal([]string{"ReplaceWorker " + automaticBefore[1], "ReplaceWorker " + automaticBefore[0]}),
		"both workers of the Automatic pool, the one that never joined first")
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(BeEmpty(), "IBM's check counts the Manual pool's workers")
	manual := f.pool(flowSparePool)
	g.Expect(manual.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](2)),
		"the Manual pool counts its worker without a Node too")
	g.Expect(conditions.GetReason(manual, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)).To(
		Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCARotationWaitingForRolloutReason))

	// The owner's spec.rollout.after, after the cutoff, replaces both workers of the Manual pool, also the one without a Node.
	rollout := f.poolManifest(flowSparePool, "spare", "", "")
	rollout.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
	f.apply(rollout)
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.afterReconcile = nil

	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1), "one rotate, after every worker IBM counts was replaced")
	replaced = f.ibm.callsOf("ReplaceWorker")
	g.Expect(replaced).To(HaveLen(4), "every worker of both pools once")
	g.Expect(replaced[2:]).To(Equal([]string{"ReplaceWorker " + manualBefore[1], "ReplaceWorker " + manualBefore[0]}),
		"the Manual pool's worker that never joined first")
	g.Expect(f.events).To(ContainElement(ContainSubstring("asked IBM to replace worker "+manualBefore[1]+
		" of pool spare with update=true (RolloutRequested)")), "spec.rollout.after replaced the worker without a Node")
	for _, name := range f.poolNames() {
		g.Expect(f.pool(name).Status.CARotation.WorkersToReplace).To(BeNil(), "pool %s's share is cleared after the rotation", name)
	}
}

// TestCARotationFlowWithTwoWorkersThatNeverJoinedInOnePool drives a CA rotation on a pool of three workers two of which
// IBM lists deployed but never joined the workload cluster as a Node (H10), under both policies. IBM's rotate counts both,
// so both are replaced; their replaces wait for no worker the rotation replaces anyway (ReplaceProgressInput's
// ReplacedWithoutNode), so they do not hold each other for good, while the replacement of each is waited for as for
// every replace. Under Automatic CAPIBM replaces the three workers, the two without a Node first; under Manual the
// owner's spec.rollout.after, set after the listing, replaces them the same way. One rotate, after every worker IBM
// counts was replaced.
func TestCARotationFlowWithTwoWorkersThatNeverJoinedInOnePool(t *testing.T) {
	for _, tc := range []struct {
		name      string
		namespace string
		policy    infrav1.WorkerUpdatePolicy
	}{
		{name: "Automatic", namespace: "ca-two-never-joined-auto", policy: infrav1.WorkerUpdatePolicyAutomatic},
		{name: "Manual with spec.rollout.after", namespace: "ca-two-never-joined-manual"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newManagedFlow(t, flowOptions{namespace: tc.namespace, replicas: 3})
			f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, tc.policy))
			f.reapply()
			f.drive("the pool is ready", 20, f.clusterReady)
			before := f.ibm.liveWorkerIDsOf(flowClusterID + "-default")
			g.Expect(before).To(HaveLen(3))
			for _, id := range before[1:] {
				g.Expect(f.workload.removeNode(id)).To(Succeed())
			}
			for range 5 {
				f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
			}
			cp := f.controlPlaneManifest("1.36")
			cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
			f.declare(cp)
			f.reapply()
			f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
			f.drive("IBM waits for the workers", 20, func() bool {
				return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
			})
			if tc.policy != infrav1.WorkerUpdatePolicyAutomatic {
				f.round()
				g.Expect(f.pool(flowDefaultPool).Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](3)),
					"the Manual pool counts its two workers without a Node too")
				rollout := f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, "")
				rollout.Spec.Rollout.After = metav1.NewTime(f.clock.Now())
				f.apply(rollout)
			}
			f.drive("the CA rotation is complete", 200, func() bool {
				return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
					controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
			})
			f.afterReconcile = nil

			replaced := f.ibm.callsOf("ReplaceWorker")
			g.Expect(replaced).To(HaveLen(3), "every worker once")
			g.Expect(replaced[:2]).To(ConsistOf("ReplaceWorker "+before[1], "ReplaceWorker "+before[2]),
				"the two workers without a Node first")
			g.Expect(replaced[2]).To(Equal("ReplaceWorker " + before[0]))
			g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1), "one rotate, after every worker IBM counts was replaced")
		})
	}
}

// TestCARotationFlowWithAReplacementThatNeverJoins drives a CA rotation in which the replacement of the first worker IBM
// replaces never joins the workload cluster as a Node (for example a zone whose new workers cannot bootstrap). CAPIBM does
// not replace that replacement on its own: IBM created it after the cutoff, so IBM's rotate does not count it, and a
// zone that keeps failing would loop. As a MachineDeployment rollout waits for a new Machine that never gets a Node,
// the replace waits in WaitingForReplacement naming the worker, holds the pool's other replaces and with them the rotate,
// and the control plane names the workers left (D-r3ca-3). Once the owner has repaired the worker and its Node joins,
// the replace completes and the rotation goes on to its end.
func TestCARotationFlowWithAReplacementThatNeverJoins(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-replacement-never-joins", replicas: 2})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	before := f.ibm.liveWorkerIDsOf(flowClusterID + "-default")
	g.Expect(before).To(HaveLen(2))
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}
	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	f.drive("IBM waits for the workers", 20, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
	})
	f.ibm.withholdNodes(1)
	// successor is the replacement IBM created for the first worker, "" while there is none.
	successor := func() string {
		for _, id := range f.ibm.liveWorkerIDsOf(flowClusterID + "-default") {
			if !slices.Contains(before, id) {
				return id
			}
		}
		return ""
	}
	f.drive("IBM creates the first replacement, which never joins", 60, func() bool { return successor() != "" })
	replacement := successor()
	for range 40 {
		f.round()
	}
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(Equal([]string{"ReplaceWorker " + before[0]}),
		"the other worker waits, and the replacement that never joined is not replaced by CAPIBM")
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(BeEmpty(), "IBM's rotate still counts the other old worker")
	pool := f.pool(flowDefaultPool)
	upToDate := conditions.Get(pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	g.Expect(upToDate).NotTo(BeNil())
	g.Expect(upToDate.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateWaitingForReplacementReason))
	g.Expect(upToDate.Message).To(ContainSubstring("worker "+replacement+" not yet deployed, normal and Ready"),
		"the message names the replacement that has no Node")
	g.Expect(pool.Status.CARotation.WorkersToReplace).To(Equal(ptr.To[int32](2)), "the old worker and the replace in flight")
	g.Expect(conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)).To(
		Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason))

	// The owner repairs the worker: its Node joins, the replace completes, and the rotation goes on.
	g.Expect(f.workload.addNode(replacement)).To(Succeed())
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.afterReconcile = nil
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(Equal([]string{"ReplaceWorker " + before[0], "ReplaceWorker " + before[1]}))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1))
}

// TestCARotationFlowWhoseCreateStepCAPIBMDidNotSee drives a CA rotation that CAPIBM sees only once IBM waits for the
// workers: the owner set spec.certificateAuthority.rotateAfter and started IBM's create step with the CLI while the
// controllers were down, and they come back after the create step has ended (the same holds after a clusterctl move
// that lost the record). The control plane drives the rotation, because it began while rotateAfter was not satisfied;
// it lists the cluster's workers first (workers.step ready_for_rotation) and records the cutoff with that listing, so
// that the pools count the worker that never joined, which IBM's rotate counts (D-r3ca-2 row 6). Every worker of the
// Automatic pool is replaced once, the one without a Node first, and the rotate goes out once.
func TestCARotationFlowWhoseCreateStepCAPIBMDidNotSee(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-create-not-seen", replicas: 2})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	before := f.ibm.liveWorkerIDsOf(flowClusterID + "-default")
	g.Expect(before).To(HaveLen(2))
	g.Expect(f.workload.removeNode(before[1])).To(Succeed())
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}

	// The controllers are down: the owner sets rotateAfter and runs IBM's create step; IBM moves on to ready_for_rotation.
	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.clock.Step(time.Minute)
	f.ibm.mu.Lock()
	resourceGroup := f.ibm.cluster.ResourceGroupID
	f.ibm.mu.Unlock()
	g.Expect(f.ibm.createCA(ctx, flowClusterID, resourceGroup)).To(Succeed())
	for range flowCASteps + 1 {
		f.clock.Step(flowRoundStep)
		f.ibm.progress()
	}
	g.Expect(f.ibm.caStatus()).To(Equal(managedscope.CARotationStatusReadyForRotation))
	g.Expect(f.controlPlane().Status.CertificateAuthority.Rotation.StartTime.IsZero()).To(BeTrue(), "CAPIBM saw no step")

	// The controllers come back.
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	f.drive("the control plane records the listing with the cutoff", 3, func() bool {
		return !f.controlPlane().Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore.IsZero()
	})
	record := f.controlPlane().Status.CertificateAuthority.Rotation
	g.Expect(record.Workers.Step).To(Equal(managedscope.CARotationStatusReadyForRotation), "listed once IBM waited for the workers")
	g.Expect(record.Workers.IDs).To(ConsistOf(before))
	g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(BeTemporally(">", record.StartTime.Time), "the end of the create step")
	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.afterReconcile = nil
	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1), "the owner's; CAPIBM asked for no second CA")
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(Equal([]string{"ReplaceWorker " + before[1], "ReplaceWorker " + before[0]}),
		"both workers once, the one that never joined first")
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1))
}

// TestCARotationFlowWithAWorkerCreatedDuringTheCreateStep drives a CA rotation during whose create step the Automatic
// pool grows: IBM creates the new worker after the trigger and after CAPIBM's listing of the workers, and its Node joins
// before the step ends. IBM's Effc1 check counted such a worker (observed on IBM Cloud 2026-11-29, eu-de, IKS
// cx2.2x4/1.36.5_1537: a worker created by a resize 3 minutes after actionTriggerDate kept the rotate refused until it
// was removed), and the simulated IBM counts every worker it created before the create step ended. CAPIBM's cutoff is
// that end (managed.CARotationReplaceWorkersCutoff), so the pool replaces the new worker as well and one rotateCACert
// completes the rotation; with the trigger as the cutoff the new worker would be left and the rotate would wait on Effc1
// for good (mutation check: returning actionTriggerDate makes this flow time out).
func TestCARotationFlowWithAWorkerCreatedDuringTheCreateStep(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-grown-in-create", replicas: 1})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	before := f.ibm.liveWorkerIDsOf(flowClusterID + "-default")
	g.Expect(before).To(HaveLen(1))
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}

	cp := f.controlPlaneManifest("1.36")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.afterReconcile = func() { f.expectOnlyTokenHolderCordons() }
	f.drive("CAPIBM lists the cluster's workers during IBM's create step", 10, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusCreateInProgress &&
			!f.controlPlane().Status.CertificateAuthority.Rotation.Workers.ListTime.IsZero()
	})

	// IBM's create step takes 30 to 50 minutes; the owner grows the MachinePool meanwhile, so IBM creates a worker in it.
	f.ibm.extendCAStep(10)
	f.declare(f.machinePoolManifest(flowDefaultPool, 2))
	f.reapply()
	var grown []string
	f.drive("IBM creates a worker during the create step and its Node joins", 9, func() bool {
		grown = slices.DeleteFunc(f.ibm.liveWorkerIDsOf(flowClusterID+"-default"), func(id string) bool {
			return slices.Contains(before, id)
		})
		return len(grown) == 1 && f.workload.raw.Get(ctx, client.ObjectKey{Name: flowNodeName(grown[0])}, &corev1.Node{}) == nil
	})
	g.Expect(f.ibm.caStatus()).To(Equal(managedscope.CARotationStatusCreateInProgress), "the worker came during the create step")

	f.drive("IBM waits for the workers", 20, func() bool {
		return f.ibm.caStatus() == managedscope.CARotationStatusReadyForRotation
	})
	record := f.controlPlane().Status.CertificateAuthority.Rotation
	g.Expect(record.Workers.Step).To(Equal(managedscope.CARotationStatusCreateInProgress))
	g.Expect(record.Workers.IDs).To(ConsistOf(before), "the listing predates the new worker")
	g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(BeTemporally(">", record.Workers.ListTime.Time),
		"the cutoff is the end of the create step")

	f.drive("the CA rotation is complete", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.afterReconcile = nil
	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1), "one rotate, once every worker IBM counts was replaced")
	g.Expect(f.ibm.callsOf("ReplaceWorker")).To(ConsistOf("ReplaceWorker "+before[0], "ReplaceWorker "+grown[0]),
		"the worker IBM created during the create step is replaced too, once")
}

// TestCARotationFlowStartsBeforeAMinorThatWaitsForAPatch pins the order of two requests the owner makes together while
// IBM shows a control plane patch of its own (D-r3ca-6): spec.version raised to the next minor and
// spec.certificateAuthority.rotateAfter set. The version step does not request the minor while IBM shows the patch
// (UpgradePending), and IBM applies patches during a CA rotation (Confirmed by the IKS API team, 2026-11-28), so no
// minor is in flight and the rotation starts; IBM refuses minor updates during the rotation, so CAPIBM requests the
// minor once the rotation has completed (BlockedByCARotation meanwhile). A minor CAPIBM has already requested would go
// first instead (WaitingForVersionUpdate).
func TestCARotationFlowStartsBeforeAMinorThatWaitsForAPatch(t *testing.T) {
	g := NewWithT(t)
	f := newManagedFlow(t, flowOptions{namespace: "ca-minor-after-patch", replicas: 2})
	f.declare(f.poolManifest(flowDefaultPool, "default", infrav1.PoolCreationWithCluster, infrav1.WorkerUpdatePolicyAutomatic))
	f.reapply()
	f.drive("the pool is ready", 20, f.clusterReady)
	for range 5 {
		f.round() // the request must come later than the cluster's creation plus the clock skew (CARotationStartSkew)
	}
	f.ibm.queueControlPlanePatch("1.36.6_1541")
	cp := f.controlPlaneManifest("1.37")
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(f.clock.Now())
	f.declare(cp)
	f.reapply()
	f.drive("CAPIBM asks IBM for a new CA", 3, func() bool { return len(f.ibm.callsOf("CreateCA")) == 1 })
	g.Expect(f.ibm.callsOf("UpdateControlPlaneVersion")).To(BeEmpty(), "the minor waits for IBM's patch, and then for the rotation")
	held := false
	f.afterReconcile = func() {
		if !managedscope.IsCARotationInProgress(f.ibm.caStatus()) && f.ibm.caStatus() != managedscope.CARotationStatusReadyForRotation {
			return
		}
		g.Expect(f.ibm.callsOf("UpdateControlPlaneVersion")).To(BeEmpty(), "no minor while the rotation runs")
		if f.ibm.controlPlaneVersion() == "1.36.6_1541" && conditions.GetReason(f.controlPlane(),
			controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason {
			held = true
		}
	}
	f.drive("the CA rotation is complete and CAPIBM requests the minor", 200, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason &&
			slices.Equal(f.ibm.callsOf("UpdateControlPlaneVersion"), []string{"UpdateControlPlaneVersion 1.37"})
	})
	f.afterReconcile = nil
	g.Expect(held).To(BeTrue(), "once IBM applied its patch, CAPIBM held the minor for the rotation (BlockedByCARotation)")
	g.Expect(f.ibm.callsOf("CreateCA")).To(HaveLen(1))
	g.Expect(f.ibm.callsOf("RotateCACertificate")).To(HaveLen(1))
}
