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

// Package e2e holds the CAPIBM end-to-end suites: the VPC and PowerVS workload cluster specs (e2e_test.go,
// suite_test.go) and the managed Kubernetes (IKS and ROKS) lanes (managed_test.go with these waiters and the identity
// fixture of managed_identity.go). They run with the e2e build tag against a real IBM Cloud account.
package e2e

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/test/framework"
	"sigs.k8s.io/cluster-api/test/framework/clusterctl"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/test/e2e/managedtools"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	// probeNamespace is the workload-cluster namespace of the PodDisruptionBudget probe workloads
	// (test/e2e/data/managed).
	probeNamespace = "capibm-e2e-probe"
	// probeLabel marks every probe pod; the disruption probe lists pods by it.
	probeLabel = "capibm-e2e/probe"
	// probeNameLabel is the label each probe manifest selects its pods by; its value names the probe workload: the
	// Deployment and PodDisruptionBudget "spread" or "blocker", or pinnedProbeName for every pinned probe Pod.
	probeNameLabel = "app.kubernetes.io/name"
	// pinnedProbeName is the probeNameLabel value of the pinned probe Pods (test/e2e/data/managed/pinned-probe.yaml)
	// and the prefix of their names, pinned-1, pinned-2 and so on.
	pinnedProbeName = "pinned"
	// drainWorkersPerZone is the fewest Ready workers that every zone holding workers needs while an IKS lane step
	// drains workers. IBM runs each zone's Ingress ALB with 2 replicas, at most one per worker, and a
	// PodDisruptionBudget that keeps one of them available: in a zone with 1 worker only one replica runs, its eviction
	// is refused, and CAPIBM keeps the drain in DrainBlocked for as long as the MachinePool sets no
	// nodeDrainTimeoutSeconds (the lane sets none: it tests that a drain never forces).
	drainWorkersPerZone = 2
	// varProbeImage is the e2e config variable with the probe pods' image (test/e2e/config/ibmcloud-e2e-managed.yaml).
	// It is declared here, not with the other variables in managed_test.go, because waitForProbeHealthy names it in
	// its failure message and this non-test file must not depend on a _test.go file.
	varProbeImage = "MANAGED_E2E_PROBE_IMAGE"
	// probePollInterval is how often the disruption probe lists the probe pods and budgets. The probe pods stay
	// terminating for about 20 seconds after an eviction (their SIGTERM handler), ten times this interval.
	probePollInterval = 2 * time.Second
	// workerPoolNameLabel is the Node label that names a worker's IBM pool (IBM sets it on IKS and ROKS Nodes).
	workerPoolNameLabel = "ibm-cloud.kubernetes.io/worker-pool-name"
	// managedDataDir holds the probe manifests. Ginkgo runs the suite with the package directory as the working
	// directory, so the path is relative to test/e2e.
	managedDataDir = "data/managed"
)

// managedScheme returns a scheme with the Kubernetes, CAPI and CAPIBM managed kinds. The bootstrap proxy's scheme
// (suite_test.go initScheme) lacks the managed kinds and the policy group, and the managed specs keep that suite file
// unchanged, so they build their own clients with this scheme.
func managedScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	framework.TryAddDefaultSchemes(scheme)
	Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
	Expect(infrav1.AddToScheme(scheme)).To(Succeed())
	Expect(controlplanev1.AddToScheme(scheme)).To(Succeed())
	return scheme
}

// managedClient returns an uncached client for proxy's cluster with managedScheme.
//
// Parameters:
//   - proxy is a management or workload cluster proxy.
func managedClient(proxy framework.ClusterProxy) client.Client {
	c, err := client.New(proxy.GetRESTConfig(), client.Options{Scheme: managedScheme()})
	Expect(err).NotTo(HaveOccurred(), "building a client for cluster %s", proxy.GetName())
	return c
}

// managedControlPlaneWaiters replaces the framework's KubeadmControlPlane waiters (clusterctl_helpers.go setDefaults)
// for the managed flavors, as CAPZ's AKS and CAPA's EKS suites do: the control plane is initialized when the
// Cluster's ControlPlaneInitialized condition and the IBMCloudManagedControlPlane's Available condition are True, and
// there are no control plane Machines to wait for, because IBM runs the control planes. The hook for those Machines,
// the last one the framework calls before its own MachinePool wait, waits for the MachinePools instead: the framework
// takes the interval of its MachinePool wait when the step starts and polls without the step's context, so only a wait
// that takes its interval where it begins can end by the lane's hard timeout. The framework's MachinePool wait then
// finds the pools ready at its first poll.
//
// Parameters:
//   - controlPlaneIntervals returns the timeout and polling interval of the control plane wait; it is called where
//     that wait begins.
//   - machinePoolIntervals returns those of the MachinePool wait; it is called where that wait begins.
func managedControlPlaneWaiters(controlPlaneIntervals, machinePoolIntervals func() []interface{}) clusterctl.ControlPlaneWaiters {
	return clusterctl.ControlPlaneWaiters{
		WaitForControlPlaneInitialized: func(ctx context.Context, input clusterctl.ApplyCustomClusterTemplateAndWaitInput,
			result *clusterctl.ApplyCustomClusterTemplateAndWaitResult) {
			waitForControlPlaneAvailable(ctx, managedClient(input.ClusterProxy), result.Cluster, controlPlaneIntervals()...)
		},
		WaitForControlPlaneMachinesReady: func(ctx context.Context, input clusterctl.ApplyCustomClusterTemplateAndWaitInput,
			result *clusterctl.ApplyCustomClusterTemplateAndWaitResult) {
			framework.DiscoveryAndWaitForMachinePools(ctx, framework.DiscoveryAndWaitForMachinePoolsInput{
				Getter:  input.ClusterProxy.GetClient(),
				Lister:  input.ClusterProxy.GetClient(),
				Cluster: result.Cluster,
			}, machinePoolIntervals()...)
		},
	}
}

// getControlPlane returns the cluster's IBMCloudManagedControlPlane.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
//   - cluster is the CAPI Cluster; its controlPlaneRef names the control plane.
func getControlPlane(ctx context.Context, c client.Client, cluster *clusterv1.Cluster) (*controlplanev1.IBMCloudManagedControlPlane, error) {
	cp := &controlplanev1.IBMCloudManagedControlPlane{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Spec.ControlPlaneRef.Name}
	if key.Name == "" {
		key.Name = cluster.Name + "-control-plane"
	}
	return cp, c.Get(ctx, key, cp)
}

// waitForControlPlaneAvailable waits until the Cluster reports ControlPlaneInitialized and the control plane
// reports Available.
//
// Parameters:
//   - ctx bounds the wait.
//   - c is a management cluster client with managedScheme.
//   - cluster is the CAPI Cluster (only its namespace and name are used).
//   - intervals are the Eventually timeout and polling interval.
func waitForControlPlaneAvailable(ctx context.Context, c client.Client, cluster *clusterv1.Cluster, intervals ...interface{}) {
	// By(fmt.Sprintf(...)), not Byf: Byf lives in e2e_test.go, which a build of this non-test file does not include.
	By(fmt.Sprintf("Waiting for the IBM cluster of %s to be created and available", cluster.Name))
	eventually(ctx, func(g Gomega) {
		current := &clusterv1.Cluster{}
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(cluster), current)).To(Succeed())
		g.Expect(conditions.IsTrue(current, clusterv1.ClusterControlPlaneInitializedCondition)).To(BeTrue(),
			"Cluster condition %s", clusterv1.ClusterControlPlaneInitializedCondition)
		cp, err := getControlPlane(ctx, c, current)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(conditions.IsTrue(cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition)).To(BeTrue(),
			"control plane condition %s: %v", controlplanev1.IBMCloudManagedControlPlaneAvailableCondition,
			conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneAvailableCondition))
	}, intervals).Should(Succeed())
}

// currentCondition returns the condition of conditionType when the controller has evaluated the object's current
// generation, so that a condition left from before a spec change is not mistaken for its outcome; otherwise nil.
//
// Parameters:
//   - obj is the object with conditions.
//   - conditionType is the condition type.
func currentCondition(obj interface {
	conditions.Getter
	GetGeneration() int64
}, conditionType string) *metav1.Condition {
	condition := conditions.Get(obj, conditionType)
	if condition == nil || condition.ObservedGeneration < obj.GetGeneration() {
		return nil
	}
	return condition
}

// expectConditionTrue fails g unless the object's condition of conditionType is True for its current generation.
//
// Parameters:
//   - g is the Gomega of the enclosing Eventually.
//   - obj is the object with conditions.
//   - conditionType is the condition type.
func expectConditionTrue(g Gomega, obj interface {
	conditions.Getter
	GetGeneration() int64
}, conditionType string) {
	condition := currentCondition(obj, conditionType)
	g.Expect(condition).NotTo(BeNil(), "condition %s for generation %d", conditionType, obj.GetGeneration())
	g.Expect(condition.Status).To(Equal(metav1.ConditionTrue), "condition %s: %s %s", conditionType, condition.Reason, condition.Message)
}

// getPool returns an IBMCloudManagedMachinePool.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
//   - key names the pool.
func getPool(ctx context.Context, c client.Client, key client.ObjectKey) (*infrav1.IBMCloudManagedMachinePool, error) {
	pool := &infrav1.IBMCloudManagedMachinePool{}
	return pool, c.Get(ctx, key, pool)
}

// waitForPoolSettled waits until a pool has replicas workers in its providerIDList, reports WorkerPoolReady for its
// current generation and has no worker disruption in flight, and returns it.
//
// Parameters:
//   - ctx bounds the wait.
//   - c is a management cluster client with managedScheme.
//   - key names the IBMCloudManagedMachinePool.
//   - replicas is the expected number of workers.
//   - intervals are the Eventually timeout and polling interval.
func waitForPoolSettled(ctx context.Context, c client.Client, key client.ObjectKey, replicas int, intervals ...interface{}) *infrav1.IBMCloudManagedMachinePool {
	By(fmt.Sprintf("Waiting for pool %s to settle at %d workers", key.Name, replicas))
	var pool *infrav1.IBMCloudManagedMachinePool
	eventually(ctx, func(g Gomega) {
		var err error
		pool, err = getPool(ctx, c, key)
		g.Expect(err).NotTo(HaveOccurred())
		expectConditionTrue(g, pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition)
		g.Expect(pool.Spec.ProviderIDList).To(HaveLen(replicas), "spec.providerIDList")
		g.Expect(pool.Status.Disruption.Operation).To(BeEmpty(), "status.disruption.operation")
	}, intervals).Should(Succeed())
	return pool
}

// waitForPoolGone waits until a MachinePool and its IBMCloudManagedMachinePool no longer exist.
//
// Parameters:
//   - ctx bounds the wait.
//   - c is a management cluster client with managedScheme.
//   - key names both objects (the managed flavors give them the same name).
//   - intervals are the Eventually timeout and polling interval.
func waitForPoolGone(ctx context.Context, c client.Client, key client.ObjectKey, intervals ...interface{}) {
	By(fmt.Sprintf("Waiting for pool %s to be removed", key.Name))
	eventually(ctx, func(g Gomega) {
		g.Expect(isNotFound(c.Get(ctx, key, &clusterv1.MachinePool{}))).To(BeTrue(), "MachinePool %s", key.Name)
		g.Expect(isNotFound(c.Get(ctx, key, &infrav1.IBMCloudManagedMachinePool{}))).To(BeTrue(), "IBMCloudManagedMachinePool %s", key.Name)
	}, intervals).Should(Succeed())
}

// waitForDrainableZones waits until every zone of the workload cluster that holds workers has at least
// drainWorkersPerZone Ready workers, so that a step drains workers only while IBM's ALB PodDisruptionBudgets allow it.
// A step that started its drain without them would wait in DrainBlocked until its own long timeout; this check fails
// within the given interval instead and names the zone.
//
// Parameters:
//   - ctx bounds the wait.
//   - workload is a workload cluster client.
//   - intervals are the Eventually timeout and polling interval.
func waitForDrainableZones(ctx context.Context, workload client.Client, intervals ...interface{}) {
	By(fmt.Sprintf("Checking that every zone with workers has at least %d Ready workers, as a drain through IBM's ALB "+
		"PodDisruptionBudgets needs", drainWorkersPerZone))
	eventually(ctx, func(g Gomega) {
		nodes := &corev1.NodeList{}
		g.Expect(workload.List(ctx, nodes)).To(Succeed())
		g.Expect(nodes.Items).NotTo(BeEmpty(), "Nodes of the workload cluster")
		short, err := managedtools.ZonesWithTooFewReadyNodes(nodes.Items, drainWorkersPerZone)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(short).To(BeEmpty(), "zones whose workers no drain could empty, because IBM's ALB "+
			"PodDisruptionBudget there allows no eviction")
	}, intervals).Should(Succeed())
}

// isNotFound reports whether err is a Kubernetes NotFound error.
func isNotFound(err error) bool {
	return client.IgnoreNotFound(err) == nil && err != nil
}

// poolNodes returns the workload cluster's Nodes of one IBM worker pool.
//
// Parameters:
//   - ctx bounds the request.
//   - workload is a workload cluster client.
//   - poolName is the IBM pool name (spec.poolName).
func poolNodes(ctx context.Context, workload client.Client, poolName string) ([]corev1.Node, error) {
	nodes := &corev1.NodeList{}
	if err := workload.List(ctx, nodes, client.MatchingLabels{workerPoolNameLabel: poolName}); err != nil {
		return nil, err
	}
	return nodes.Items, nil
}

// applyProbeManifest applies one probe manifest of test/e2e/data/managed to the workload cluster after filling its
// placeholders from vars (managedtools.ExpandPlaceholders; no environment variable is read).
//
// Parameters:
//   - ctx bounds the requests.
//   - workload is the workload cluster proxy.
//   - file is the manifest's file name in test/e2e/data/managed, for example "pdb-probe.yaml"; os.DirFS keeps it
//     inside that directory.
//   - vars are the placeholder values; a placeholder without a value fails the step.
func applyProbeManifest(ctx context.Context, workload framework.ClusterProxy, file string, vars map[string]string) {
	raw, err := fs.ReadFile(os.DirFS(managedDataDir), file)
	Expect(err).NotTo(HaveOccurred(), "reading probe manifest %s", file)
	manifest, err := managedtools.ExpandPlaceholders(string(raw), vars)
	Expect(err).NotTo(HaveOccurred(), "probe manifest %s", file)
	Expect(workload.CreateOrUpdate(ctx, []byte(manifest))).To(Succeed(), "applying probe manifest %s", file)
}

// waitForProbeHealthy waits until the probe Deployment named name has replicas available pods and its
// PodDisruptionBudget (same name) counts all of them as healthy, so that a probe started afterwards sees no start-up
// gap as a violation.
//
// Parameters:
//   - ctx bounds the wait.
//   - workload is a workload cluster client with managedScheme.
//   - name names the Deployment and its PodDisruptionBudget.
//   - replicas is the Deployment's replica count.
//   - intervals are the Eventually timeout and polling interval.
func waitForProbeHealthy(ctx context.Context, workload client.Client, name string, replicas int32, intervals ...interface{}) {
	By(fmt.Sprintf("Waiting for probe workload %s to be healthy", name))
	key := client.ObjectKey{Namespace: probeNamespace, Name: name}
	eventually(ctx, func(g Gomega) {
		budget := &policyv1.PodDisruptionBudget{}
		g.Expect(workload.Get(ctx, key, budget)).To(Succeed())
		g.Expect(budget.Status.ObservedGeneration).To(BeNumerically(">=", budget.Generation))
		g.Expect(budget.Status.CurrentHealthy).To(Equal(replicas), "PodDisruptionBudget %s healthy pods (if the "+
			"probe pods cannot pull their image, the workers have no public egress: check the public gateways of their "+
			"subnets and status.outboundTrafficProtection of the control plane, which OUTBOUND_TRAFFIC_PROTECTION "+
			"makes Disabled, or set %s to a copy the workers reach over private endpoints)", name, varProbeImage)
		g.Expect(budget.Status.ExpectedPods).To(Equal(replicas), "PodDisruptionBudget %s expected pods", name)
	}, intervals).Should(Succeed())
}

// waitForPinnedPods waits until every pinned probe Pod is Ready on the Node it is pinned to and records each Pod's UID
// in its pin, by which the disruption probe's recorder knows the Pod. Ready, not only scheduled: a pod whose container
// has started keeps terminating for about 20 seconds after the eviction (its SIGTERM handler), long enough for the
// disruption probe to see it, while a pod that never started could be gone between two polls and be reported as
// vanished.
//
// Parameters:
//   - ctx bounds the wait.
//   - workload is a workload cluster client with managedScheme.
//   - pins are the pinned Pods, each with its name in probeNamespace and its Node; their UIDs are set here.
//   - intervals are the Eventually timeout and polling interval.
func waitForPinnedPods(ctx context.Context, workload client.Client, pins []managedtools.PinnedPod, intervals ...interface{}) {
	By(fmt.Sprintf("Waiting for the %d pinned probe pods to run on their workers", len(pins)))
	eventually(ctx, func(g Gomega) {
		for i := range pins {
			pod := &corev1.Pod{}
			g.Expect(workload.Get(ctx, client.ObjectKey{Namespace: probeNamespace, Name: pins[i].Name}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).To(Equal(pins[i].Node), "Node of pinned probe pod %s (conditions %v)",
				pins[i].Name, pod.Status.Conditions)
			g.Expect(pod.DeletionTimestamp).To(BeNil(), "pinned probe pod %s is terminating before the step", pins[i].Name)
			g.Expect(pod.Status.Conditions).To(ContainElement(And(HaveField("Type", corev1.PodReady),
				HaveField("Status", corev1.ConditionTrue))), "pinned probe pod %s on Node %s is not Ready (if it "+
				"cannot pull its image, the workers have no public egress: check the public gateways of their subnets and "+
				"status.outboundTrafficProtection of the control plane, which OUTBOUND_TRAFFIC_PROTECTION makes Disabled, "+
				"or set %s to a copy the workers reach over private endpoints)", pins[i].Name, pins[i].Node, varProbeImage)
			pins[i].UID = pod.UID
		}
	}, intervals).Should(Succeed())
}

// deletePinnedPods deletes the pinned probe Pods that a step left (those on the workers it kept) and waits until no
// pinned Pod is left. A step calls it after its disruption probe has stopped: the deletion bypasses the Eviction API,
// so a probe that still ran would report it, and the next step pins its own pods under the same names.
//
// Parameters:
//   - ctx bounds the request and the wait.
//   - workload is a workload cluster client with managedScheme.
//   - intervals are the Eventually timeout and polling interval of the wait for the pods.
func deletePinnedPods(ctx context.Context, workload client.Client, intervals ...interface{}) {
	Expect(workload.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(probeNamespace),
		client.MatchingLabels{probeNameLabel: pinnedProbeName})).To(Succeed(), "deleting the pinned probe pods")
	waitForProbePodsGone(ctx, workload, pinnedProbeName, intervals...)
}

// waitForProbePodsGone waits until no pod of the probe workload name is left, terminating ones included.
//
// Parameters:
//   - ctx bounds the wait.
//   - workload is a workload cluster client with managedScheme.
//   - name is the probeNameLabel value of the workload's pods, for example "blocker" or pinnedProbeName.
//   - intervals are the Eventually timeout and polling interval.
func waitForProbePodsGone(ctx context.Context, workload client.Client, name string, intervals ...interface{}) {
	By(fmt.Sprintf("Waiting for the %s probe pods to be gone", name))
	eventually(ctx, func(g Gomega) {
		pods := &corev1.PodList{}
		g.Expect(workload.List(ctx, pods, client.InNamespace(probeNamespace),
			client.MatchingLabels{probeNameLabel: name})).To(Succeed())
		g.Expect(pods.Items).To(BeEmpty(), "%s probe pods left after their deletion", name)
	}, intervals).Should(Succeed())
}

// disruptionProbe polls the probe pods and budgets of a workload cluster in the background while a step drains
// workers, and feeds a managedtools.DisruptionRecorder. Start it with startDisruptionProbe and end it with
// stopAndExpectDrained.
type disruptionProbe struct {
	cancel     context.CancelFunc
	done       chan struct{}
	recorder   *managedtools.DisruptionRecorder
	listErrors int
}

// startDisruptionProbe starts polling. The goroutine is the e2e's only background work; it ends when ctx ends or the
// probe is stopped.
//
// Parameters:
//   - ctx bounds the probe.
//   - workload is a workload cluster client with managedScheme.
func startDisruptionProbe(ctx context.Context, workload client.Client) *disruptionProbe {
	ctx, cancel := context.WithCancel(ctx)
	probe := &disruptionProbe{cancel: cancel, done: make(chan struct{}), recorder: managedtools.NewDisruptionRecorder()}
	go func() {
		defer GinkgoRecover()
		defer close(probe.done)
		ticker := time.NewTicker(probePollInterval)
		defer ticker.Stop()
		for {
			probe.poll(ctx, workload)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return probe
}

// poll records one listing of the probe pods and budgets. A failed listing is counted and skipped: the recorder must
// never see a partial or empty listing (see managedtools.DisruptionRecorder.ObservePods).
func (p *disruptionProbe) poll(ctx context.Context, workload client.Client) {
	pods := &corev1.PodList{}
	if err := workload.List(ctx, pods, client.InNamespace(probeNamespace), client.HasLabels{probeLabel}); err != nil {
		p.listErrors++
		return
	}
	budgets := &policyv1.PodDisruptionBudgetList{}
	if err := workload.List(ctx, budgets, client.InNamespace(probeNamespace)); err != nil {
		p.listErrors++
		return
	}
	p.recorder.ObservePods(pods.Items)
	p.recorder.ObserveBudgets(budgets.Items, time.Now())
}

// stopAndExpectDrained stops the probe once the step has settled and fails the step unless its drain is proven and
// kept every budget: no probe budget was violated and every probe pod that left went through the Eviction API
// (managedtools.DisruptionRecorder.Result), and the pinned probe pods prove the drain worker by worker
// (managedtools.EvaluatePins): the pod of each of the wantRemoved pinned workers that the step removed or replaced was
// evicted through the Eviction API, and the pods of the pinned workers it kept still run untouched. The proof does not
// depend on where the scheduler put the spread probe's pods, whose spread is only a preference, so the step needs no
// spread pod on a removed worker.
//
// Parameters:
//   - ctx bounds the Node listing.
//   - workload is a workload cluster client with managedScheme.
//   - step names the step in the messages.
//   - pins are the step's pinned probe pods (managedLane.pinProbePods), one per worker the step may remove.
//   - wantRemoved is the number of pinned workers the step removes or replaces.
func (p *disruptionProbe) stopAndExpectDrained(ctx context.Context, workload client.Client, step string,
	pins []managedtools.PinnedPod, wantRemoved int) {
	p.cancel()
	<-p.done
	result := p.recorder.Result()
	// The Nodes are listed after the step has settled (its own waits saw the removed Nodes go), so a pinned worker
	// whose provider ID is missing here was removed or replaced by the step.
	nodes := &corev1.NodeList{}
	Expect(workload.List(ctx, nodes)).To(Succeed(), "listing the Nodes after %q", step)
	pinned, err := managedtools.EvaluatePins(pins, p.recorder.Fate, nodes.Items, wantRemoved)
	Expect(err).NotTo(HaveOccurred(), "the pinned probe pods of %q", step)
	By(fmt.Sprintf("Drain probe for %q: %d listings, %d failed listings, %d probe pods evicted; of %d pinned probe "+
		"pods, %d evicted from removed workers and %d untouched on kept workers", step, result.Polls, p.listErrors,
		result.Evicted, len(pins), pinned.Evicted, pinned.Kept))
	problems := slices.Concat(result.Problems, pinned.Problems)
	Expect(problems).To(BeEmpty(), "the drain during %q is not proven, or it broke a PodDisruptionBudget:\n%s", step,
		strings.Join(problems, "\n"))
}

// expectNoEventWithReason fails unless no Event in the namespace has the reason.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client.
//   - namespace is the namespace of the events.
//   - reason is the event reason, for example SuccessfulCreateIBMCluster.
func expectNoEventWithReason(ctx context.Context, c client.Client, namespace, reason string) {
	events := &corev1.EventList{}
	Expect(c.List(ctx, events, client.InNamespace(namespace))).To(Succeed())
	for _, event := range events.Items {
		Expect(event.Reason).NotTo(Equal(reason), "event %s on %s/%s: %s", reason, event.InvolvedObject.Kind,
			event.InvolvedObject.Name, event.Message)
	}
}

// findEvent returns the first Event in the namespace with the reason about the named object, or an error.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client.
//   - namespace is the namespace of the events.
//   - objectName is the involved object's name.
//   - reason is the event reason.
func findEvent(ctx context.Context, c client.Client, namespace, objectName, reason string) (*corev1.Event, error) {
	events := &corev1.EventList{}
	if err := c.List(ctx, events, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	for i := range events.Items {
		if events.Items[i].Reason == reason && events.Items[i].InvolvedObject.Name == objectName {
			return &events.Items[i], nil
		}
	}
	return nil, fmt.Errorf("no %s event about %s in namespace %s", reason, objectName, namespace)
}

// relaxBlocker lowers the blocker PodDisruptionBudget's minAvailable so that the drain may evict one blocker pod.
//
// Parameters:
//   - ctx bounds the request.
//   - workload is a workload cluster client with managedScheme.
//   - minAvailable is the new minimum, one less than the blocker's replicas.
func relaxBlocker(ctx context.Context, workload client.Client, minAvailable int32) {
	budget := &policyv1.PodDisruptionBudget{}
	Expect(workload.Get(ctx, client.ObjectKey{Namespace: probeNamespace, Name: "blocker"}, budget)).To(Succeed())
	patch := client.MergeFrom(budget.DeepCopy())
	budget.Spec.MinAvailable = ptr.To(intstr.FromInt32(minAvailable))
	Expect(workload.Patch(ctx, budget, patch)).To(Succeed())
}

// deleteBlocker deletes the blocker Deployment and its PodDisruptionBudget and waits until no blocker pod is left. The
// garbage collector deletes those pods without the Eviction API, and they carry the probe label, so a disruption probe
// that a later step starts while one is still terminating would report it as removed without an eviction.
//
// Parameters:
//   - ctx bounds the requests and the wait.
//   - workload is a workload cluster client with managedScheme.
//   - intervals are the Eventually timeout and polling interval of the wait for the pods.
func deleteBlocker(ctx context.Context, workload client.Client, intervals ...interface{}) {
	meta := metav1.ObjectMeta{Namespace: probeNamespace, Name: "blocker"}
	Expect(client.IgnoreNotFound(workload.Delete(ctx, &appsv1.Deployment{ObjectMeta: meta}))).To(Succeed())
	Expect(client.IgnoreNotFound(workload.Delete(ctx, &policyv1.PodDisruptionBudget{ObjectMeta: meta}))).To(Succeed())
	waitForProbePodsGone(ctx, workload, meta.Name, intervals...)
}

// workerLister lists the workers of an IBM cluster, deleted ones included; CAPIBM's
// kubernetesservice.KubernetesService is one. resourceGroupID is the cluster's resource group, which IBM needs on every
// request that names a cluster, Confirmed by the IKS API team (2026-11-28).
type workerLister interface {
	ListWorkers(ctx context.Context, clusterID, resourceGroupID string) ([]kubernetesservice.Worker, error)
}

// collectOwnershipFacts reads the facts that a clusterctl move must not change (managedtools.CollectOwnershipFacts)
// from the management cluster and from IBM. Every ID must be set, so that two fact sets read before CAPIBM has
// (re)discovered the IBM objects can never compare equal. An error of IBM's worker listing is marked
// (managedtools.IBMWorkerListingError), so that a check can wait out an IBM answer that may pass
// (managedtools.OwnershipFactsMayPass): the listing is one request, which CAPIBM's client never retries.
//
// Parameters:
//   - ctx bounds the requests.
//   - c is a management cluster client with managedScheme.
//   - ibm lists the IBM cluster's workers; the lanes pass CAPIBM's own client, built with the lane's credentials.
//   - cluster is the CAPI Cluster; its namespace holds only this cluster's objects.
func collectOwnershipFacts(ctx context.Context, c client.Client, ibm workerLister, cluster *clusterv1.Cluster) (managedtools.OwnershipFacts, error) {
	cp, err := getControlPlane(ctx, c, cluster)
	if err != nil {
		return managedtools.OwnershipFacts{}, err
	}
	pools := &infrav1.IBMCloudManagedMachinePoolList{}
	if err := c.List(ctx, pools, client.InNamespace(cluster.Namespace)); err != nil {
		return managedtools.OwnershipFacts{}, err
	}
	var workers []kubernetesservice.Worker
	// Without a cluster ID there is nothing to ask IBM; CollectOwnershipFacts reports the missing ID.
	if cp.Status.ClusterID != "" {
		// The listing carries the resource group CAPIBM sends, spec.resourceGroup.id of the IBMCloudManagedCluster.
		infra := &infrav1.IBMCloudManagedCluster{}
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Spec.InfrastructureRef.Name}
		if err := c.Get(ctx, key, infra); err != nil {
			return managedtools.OwnershipFacts{}, fmt.Errorf("reading IBMCloudManagedCluster %s for the resource group of IBM's "+
				"worker listing: %w", key, err)
		}
		if workers, err = ibm.ListWorkers(ctx, cp.Status.ClusterID, infra.Spec.ResourceGroup.ID); err != nil {
			return managedtools.OwnershipFacts{}, managedtools.IBMWorkerListingError(cp.Status.ClusterID, err)
		}
	}
	return managedtools.CollectOwnershipFacts(cp, pools.Items, workers)
}

// readOwnershipFacts reads the ownership facts (collectOwnershipFacts) until the read succeeds and returns them. The
// read asks IBM once, and CAPIBM's client never retries, so a single read would fail the step on any 5xx; this waits
// out every error, as the lanes' other waits do, and fails only when no read succeeds within intervals.
//
// Parameters:
//   - ctx bounds the reads and the wait (the lane's hard timeout).
//   - c is a management cluster client with managedScheme.
//   - ibm lists the IBM cluster's workers; the lanes pass CAPIBM's own client, built with the lane's credentials.
//   - cluster is the CAPI Cluster; its namespace holds only this cluster's objects.
//   - what names the reading in the failure message, for example "IBM facts before the move".
//   - intervals are the Eventually timeout and polling interval of the wait.
func readOwnershipFacts(ctx context.Context, c client.Client, ibm workerLister, cluster *clusterv1.Cluster, what string,
	intervals []interface{}) managedtools.OwnershipFacts {
	var facts managedtools.OwnershipFacts
	eventually(ctx, func(g Gomega) {
		read, err := collectOwnershipFacts(ctx, c, ibm, cluster)
		g.Expect(err).NotTo(HaveOccurred(), what)
		facts = read
	}, intervals).Should(Succeed(), what)
	return facts
}

// expectNoWorkerDisruption fails g unless no pool of the namespace has a worker disruption in flight or reports its
// Draining condition True: CAPIBM drains a worker before it asks IBM to remove or replace it, so a removal shows here
// first.
//
// Parameters:
//   - ctx bounds the request.
//   - g is the Gomega of the enclosing Consistently.
//   - c is a management cluster client with managedScheme.
//   - namespace is the namespace of the cluster's pools.
func expectNoWorkerDisruption(ctx context.Context, g Gomega, c client.Client, namespace string) {
	pools := &infrav1.IBMCloudManagedMachinePoolList{}
	g.Expect(c.List(ctx, pools, client.InNamespace(namespace))).To(Succeed())
	for i := range pools.Items {
		pool := &pools.Items[i]
		g.Expect(pool.Status.Disruption.Operation).To(BeEmpty(), "pool %s status.disruption.operation", pool.Name)
		g.Expect(conditions.IsTrue(pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition)).To(BeFalse(),
			"pool %s condition %s: %v", pool.Name, infrav1.IBMCloudManagedMachinePoolDrainingCondition,
			conditions.Get(pool, infrav1.IBMCloudManagedMachinePoolDrainingCondition))
	}
}

// eventually is Eventually(ctx, f) with the timeout and polling interval of an e2e config interval. Go does not allow
// Eventually(ctx, f, intervals...), so the arguments are assembled here.
//
// Parameters:
//   - ctx ends the polling early (the lane's hard timeout).
//   - f is the polled function, typically func(g Gomega).
//   - intervals are the timeout and polling interval from E2EConfig.GetIntervals.
func eventually(ctx context.Context, f interface{}, intervals []interface{}) AsyncAssertion {
	return Eventually(ctx, append([]interface{}{f}, intervals...)...)
}

// waitForPoolOperatingSystem waits until IBM reports operatingSystem for a pool (status.operatingSystem) and every one
// of its replicas workers runs it (status.workerOperatingSystems), so the pool's spec.operatingSystem reached IBM's
// createWorkerPool request and the operating system status is published.
//
// Parameters:
//   - ctx bounds the wait.
//   - c is a management cluster client with managedScheme.
//   - key names the IBMCloudManagedMachinePool.
//   - operatingSystem is IBM's name of the operating system the pool asks for, for example UBUNTU_24_64.
//   - replicas is the number of workers of the pool.
//   - intervals are the Eventually timeout and polling interval.
func waitForPoolOperatingSystem(ctx context.Context, c client.Client, key client.ObjectKey, operatingSystem string, replicas int32,
	intervals ...interface{}) {
	By(fmt.Sprintf("Waiting for pool %s and its %d workers to report operating system %s", key.Name, replicas, operatingSystem))
	eventually(ctx, func(g Gomega) {
		pool, err := getPool(ctx, c, key)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pool.Status.OperatingSystem).To(Equal(operatingSystem), "status.operatingSystem")
		g.Expect(pool.Status.WorkerOperatingSystems).To(Equal([]infrav1.WorkerOperatingSystemCount{
			{OperatingSystem: operatingSystem, Count: replicas}}), "status.workerOperatingSystems")
		g.Expect(pool.Status.OperatingSystemUpdate).To(Equal(infrav1.OperatingSystemUpdateRequest{}),
			"no change requested: the pool was created on its operating system")
	}, intervals).Should(Succeed())
}
