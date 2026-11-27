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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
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
// GINKGO_FOCUS="Managed CA rotation" yourself). The lane runs within the same 4 h hard timeout as the other lanes:
// set-up 1, create about 23, pool add 5, the rotation (create step about 33, three replacements of 8 to 10 each, rotate
// step about 34, plus up to two steady polls of 5 between the steps that wait on the pools) about 110, deletion 18.

const (
	// iksSingleZoneFlavor is the CA rotation lane's flavor: 1 zone x 2 cx2.2x4 workers (not HA), to cap the cost of a
	// lane whose disruption replaces every worker.
	iksSingleZoneFlavor = "managed-iks-single-zone"
	// caInitialWorkers is the initial pool's size, 2 workers in the one zone.
	caInitialWorkers int64 = 2
	// caExtraPoolReplicas is the size of the pool the lane adds in the same zone: with it the zone holds 3 workers, so
	// that each of the rotation's drains keeps the 2 workers that IBM's ALB PodDisruptionBudgets need
	// (drainWorkersPerZone), and the rotation replaces workers of two pools, which it must do one at a time.
	caExtraPoolReplicas int32 = 1
	// caLaneTimeout is the CA rotation lane's hard timeout; it must not exceed managedtools.JanitorMinimumAge.
	caLaneTimeout = 4 * time.Hour
	// caRotationStartSkew is the margin the lane allows between rotateAfter and IBM's create trigger date, as CAPIBM
	// does (managed.CARotationStartSkew).
	caRotationStartSkew = managed.CARotationStartSkew
)

// caRollingPools are the CA rotation lane's pools during the rotation: the initial pool of 2 and the added pool of 1,
// all in the one zone.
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
		It("rotates the cluster CA on spec.certificateAuthority.rotateAfter: one new CA, every worker replaced and drained "+
			"through the Eviction API, the rotate, a working new kubeconfig, and a control plane update held meanwhile", lane.rotateCA)
		It("deletes the cluster: IBM answers 404 and the LeftoverResources event is recorded", lane.delete)
	})
})

// rotateCA asks CAPIBM for a CA rotation and checks all of it:
//
//   - CertificateAuthorityUpToDate reaches True RotationComplete, and IBM reports rotation_complete for a rotation whose
//     create step began at or after rotateAfter (the record's startTime, within CARotationStartSkew);
//   - every worker that existed before the rotation was replaced (none of their provider IDs is left in either pool),
//     each drained through the Eviction API: a probe pod pinned to every worker must have been evicted, without a
//     PodDisruptionBudget violation (pinProbePods, stopAndExpectDrained), and, both pools keeping the Manual policy,
//     each was replaced with update=false, which keeps the worker's minor (the pools' WorkerReplaceRequested events,
//     recorded on every poll of the wait for the rotate, so that none expires before it is read: managedtools
//     ReplaceRequests);
//   - the kubeconfig Secret works afterwards and holds another admin certificate than before, while the certificate of
//     the old CA no longer reaches the API server;
//   - a spec.version raise while IBM waits for the workers is held (VersionUpToDate BlockedByCARotation), and
//     spec.version goes back before the rotation ends, so that the lane runs no control plane update;
//   - the Normal events CARotationCreateRequested, CARotationRotateRequested and CARotationCompleted were recorded, each
//     checked right after its step, because the kind management cluster keeps events for one hour only.
//
// The drain proof uses a workload client built from the Secret before the rotation, whose certificate (of the old CA)
// IBM keeps accepting until well into its rotate step (about 22 minutes on IKS, observed on IBM Cloud 2026-11-26), so
// the probe is stopped as soon as CAPIBM has asked IBM to rotate.
func (l *managedLane) rotateCA(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	before := []string{}
	for _, pool := range caRollingPools {
		waitForPoolNodes(ctx, workload, pool.name, int(pool.replicas), l.intervals("wait-contract")...)
		current, err := getPool(ctx, c, l.poolKey(pool.name))
		Expect(err).NotTo(HaveOccurred())
		before = append(before, current.Spec.ProviderIDList...)
	}
	Expect(before).To(HaveLen(int(caInitialWorkers) + int(caExtraPoolReplicas)))
	replaced := make([]string, 0, len(before))
	for _, providerID := range before {
		worker, err := managedtools.WorkerIDOfProviderID(providerID)
		Expect(err).NotTo(HaveOccurred())
		replaced = append(replaced, worker)
	}
	requests := managedtools.ReplaceRequests{}
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	l.deployProbe(ctx, workloadProxy, workload)
	pins := l.pinProbePods(ctx, workloadProxy, workload, caRollingPools...)
	oldKubeconfig := l.kubeconfigValue(ctx, c)

	probe := startDisruptionProbe(ctx, workload)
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
	l.expectVersionUpdateHeld(ctx, c)

	// CAPIBM asks IBM to rotate only once every worker was replaced; stop the drain proof right then, while the old
	// certificate of the probe's client still works. Every poll records the WorkerReplaceRequested events first: the
	// replacements can take longer than the hour the management cluster keeps an event.
	eventually(ctx, func(g Gomega) {
		l.recordReplaceRequests(ctx, g, c, requests, replaced)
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
	l.expectReplacedWithoutUpdate(ctx, c, requests, replaced)
	l.expectControlPlaneEvent(ctx, c, managed.EventCARotationRotateRequested)

	eventually(ctx, func(g Gomega) {
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		condition := conditions.Get(current, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Status).To(Equal(metav1.ConditionTrue), "%s: %s", condition.Reason, condition.Message)
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason))
	}, l.intervals("wait-ca-rotation")).Should(Succeed())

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

// expectVersionUpdateHeld raises spec.version by one minor (IKS_VERSION_UPGRADE_TO) while IBM waits for the workers of
// the CA rotation, expects VersionUpToDate BlockedByCARotation, and sets spec.version back to IKS_VERSION, so that
// no control plane update follows the rotation. The control plane's webhook admits both changes: a raise of one minor,
// and the control plane's own minor.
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
		if event.Reason == managed.EventWorkerReplaceRequested {
			messages = append(messages, event.Message)
		}
	}
	requests.Record(messages, workers)
}

// expectReplacedWithoutUpdate checks that the CA rotation replaced the workers of the lane's pools, which keep the
// Manual policy, with update=false: every WorkerReplaceRequested message recorded for them names update=false and the
// reason CARotationRequested, and each replaced worker has one. It reads the events once more first, for a request that
// the last poll of the wait did not see yet.
//
// Parameters:
//   - ctx bounds the requests.
//   - c is a management cluster client.
//   - requests is the record of the wait for the rotate (recordReplaceRequests).
//   - workers are the IBM worker IDs of the workers the rotation replaced.
func (l *managedLane) expectReplacedWithoutUpdate(ctx context.Context, c client.Client, requests managedtools.ReplaceRequests,
	workers []string) {
	for _, pool := range caRollingPools {
		current, err := getPool(ctx, c, l.poolKey(pool.name))
		Expect(err).NotTo(HaveOccurred())
		Expect(current.Spec.WorkerUpdates.Policy).To(Equal(infrav1.WorkerUpdatePolicyManual), "pool %s keeps the Manual policy", current.Name)
	}
	eventually(ctx, func(g Gomega) {
		l.recordReplaceRequests(ctx, g, c, requests, workers)
		g.Expect(requests.Check(workers, "with update=false (CARotationRequested)")).To(Succeed(),
			"a CA rotation keeps the minor of a Manual pool's workers, one WorkerReplaceRequested event per replaced worker")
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
