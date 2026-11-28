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
		ContainSubstring("set spec.rollout.after to a time after " + cutoff.UTC().Format(time.RFC3339)))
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

// TestCARotationFlowWithAQueuedControlPlanePatch drives a CA rotation during which IBM queues a control plane patch of
// its own once it waits for the workers (ready_for_rotation): IBM shows the patch as a newer targetVersion, and holds
// it until the rotation has completed, as it holds every control plane update during a CA rotation. The control plane
// reports the patch (RollingOut), but the pools must not wait for it, because the rotation waits for their workers:
// otherwise the patch waits for the rotation, the rotation for the workers and the workers for the patch, for good. The
// rotation completes with one createCA and one rotateCACert, both workers of the Automatic pool replaced once, and IBM
// applies the patch afterwards.
func TestCARotationFlowWithAQueuedControlPlanePatch(t *testing.T) {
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
	f.drive("the control plane sees the queued patch", 3, func() bool {
		return f.controlPlane().Status.ControlPlaneVersion.Target == patch
	})
	g.Expect(conditions.IsTrue(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition)).To(BeTrue(),
		"the control plane reports IBM's patch")
	f.drive("the CA rotation is complete despite the queued patch", 150, func() bool {
		return conditions.GetReason(f.controlPlane(), controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition) ==
			controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason
	})
	f.drive("IBM applies its patch after the rotation", 5, func() bool { return f.ibm.controlPlaneVersion() == patch })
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
