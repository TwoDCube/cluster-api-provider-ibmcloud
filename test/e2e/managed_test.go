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
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/test/framework"
	"sigs.k8s.io/cluster-api/test/framework/bootstrap"
	"sigs.k8s.io/cluster-api/test/framework/clusterctl"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/test/e2e/managedtools"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The managed Kubernetes lanes. Each lane is an Ordered container: one cluster per lane, created in the first spec,
// exercised by the following ones and deleted in the last one; the cleanups that BeforeAll registers delete it in
// every other outcome. A lane runs only when -e2e.flavor (E2E_FLAVOR) names its flavor, so one CI job runs one lane.
// By default a lane assumes that the e2e account holds one managed run at a time (the Boskos lease of ci-e2e.sh): its
// janitor deletes stale e2e clusters of any run, and its leftover check covers the whole resource group.
// E2E_MANAGED_JANITOR=false and E2E_MANAGED_LEFTOVER_SCOPE=lane let a lane share the account with other runs that
// each use a VPC of their own, and E2E_MANAGED_LEFTOVER_SCOPE=cluster with runs that share its VPC
// (managedtools.InventoryScope). The suite never creates or deletes network: every lane puts its cluster into the
// existing VPC and subnets that IBMCLOUD_VPC_NAME and IBMCLOUD_SUBNET_NAME_<n> name.
// For a fast local feedback loop, E2E_MANAGED_LANE_PART replaces the IKS lane by one of its independent parts, each
// with a cluster of its own, so that several suite processes can run the parts side by side (managed_parts_test.go,
// managedtools.IKSLaneParts). Without it the lanes run as described here; CI never sets it.
const (
	// iksFlavor is the IKS lane's flavor: IBM's HA topology, 3 zones x 2 cx2.2x4 workers, the flavor's default, so
	// that the lane tests what users get.
	iksFlavor = "managed-iks"
	// roksFlavor is the ROKS lane's flavor: 1 zone x 2 bx2.4x16 workers with a COS instance, to cap cost (not HA).
	roksFlavor = "managed-roks-single-zone"

	// iksWorkerMachineCount and roksWorkerMachineCount are passed explicitly: clusterctl sets WORKER_MACHINE_COUNT
	// to 0 when neither the flag nor the variable is given, so the flavors' defaults never apply.
	iksWorkerMachineCount  int64 = 6
	roksWorkerMachineCount int64 = 2
	// iksZones is the number of zones of the managed-iks flavor (IBMCLOUD_ZONE_1 to IBMCLOUD_ZONE_3).
	iksZones = 3

	// iksLaneTimeout and roksLaneTimeout are the hard timeouts of the lanes' steps, counted from the lane's
	// BeforeAll. No step waits past them: every step's context ends there, and l.intervals lowers every Eventually
	// timeout to the time left, including those of the CAPI framework helpers that poll without a context. The
	// cleanups that BeforeAll registers run after the steps, each within its own NodeTimeout (CAPI deletion 90 m, IBM
	// backstop 10 m, registry bucket check 45 m, which only the ROKS lane uses, inventory diff 45 m), so a lane can
	// run for up to its hard timeout plus 145 m (IKS) or 190 m (ROKS). Ginkgo's --timeout (ci-e2e.sh) does not cut that
	// short where it matters: Ginkgo v2 gives a cleanup node that starts after the suite timeout its full NodeTimeout,
	// so the IBM backstop, the registry bucket check and the inventory diff still run.
	// The IKS lane's steps take about 274 m at the upper end of the step table, managedtools.laneStepRules, which gives
	// each estimate with its source: set-up and create 24 (create measured at 20 to 23), the HA topology and contract
	// checks 1 each, the rolling update steps on the initial pool of 2 workers per zone 126 (two surge cycles of 15 with
	// the default strategy, six in-place replacements of 10 one at a time, three in-place batches of 2 of 11 each with
	// maxUnavailable 2, and 1 per drain step for the pinned probe pods), scale-down 7, pool add 5,
	// the control plane upgrade with the Automatic pool's surge cycle 37, the Manual pool's hold of manualHold 7, the
	// rollout.after recycle with a blocked drain 22, pool deletion 4, move 22 with its hold of moveHold and the move
	// target's kind cluster and providers, and cluster deletion 18 (measured on ROKS). 5 h 10 m leaves about 36 minutes
	// for a slower IBM (TestIKSLaneStepsAreTodaysLane checks the estimate against this timeout); the rolling update steps
	// raised it from 4 h, the in-place batch step from 4 h 45 m. It must not exceed managedtools.JanitorMinimumAge, which assumes that no lane's steps last
	// longer. The parts of the IKS lane (E2E_MANAGED_LANE_PART) have hard timeouts of their own, from the same step
	// estimates (managedtools.IKSLaneParts); TestIKSLanePartsSplitTheLane repeats iksLaneTimeout, so change both
	// together, and change a step's estimate there with its numbers here.
	iksLaneTimeout  = 5*time.Hour + 10*time.Minute
	roksLaneTimeout = 4 * time.Hour

	// initialPoolName is the IBM pool name of the flavors' initial pool (poolName: default); the flavors also name its
	// MachinePool and IBMCloudManagedMachinePool "<cluster>-default".
	initialPoolName = "default"
	// extraPoolName is the IBM pool the IKS lane adds. With 1 worker per zone it gives every zone the second worker
	// that the drains of the upgrade and of the rollout.after recycle need (iksRollingPools), and it keeps the cluster
	// above IKS's minimum of 1 worker (IBM refuses to go below it with E1437) when the initial pool is deleted.
	extraPoolName = "extra"
	// extraPoolReplicas is the extra pool's size: 1 worker in each of the 3 zones.
	extraPoolReplicas int32 = 3
	// extraPoolOperatingSystem is the extra pool's spec.operatingSystem: IBM's default for IKS 1.36, set explicitly, so
	// that the lane covers the operatingSystem of CAPIBM's createWorkerPool request and the operating system status
	// (status.operatingSystem, status.workerOperatingSystems) at no extra time. A live change of a pool's operating
	// system is not part of the lanes: IKS 1.36 offers one operating system, and on ROKS a change costs over an hour; it
	// is covered by the unit and controller tests and documented as not yet verified against IBM Cloud.
	extraPoolOperatingSystem = "UBUNTU_24_64"
	// scaledDownReplicas is the initial pool's size after the scale-down: 1 worker in each of the 3 zones.
	// TestIKSWorkerRolloutWaitCoversEveryReplacement (managedtools/config_test.go) counts on the rollouts of the lane
	// replacing scaledDownReplicas (the Automatic pool's follow of the upgrade), extraPoolReplicas (the Manual pool's
	// rollout.after) or iksWorkerMachineCount (the rollout steps on the initial pool) workers; change it with them.
	scaledDownReplicas int32 = 3
	// probeReplicas is the size of the spread probe Deployment, as many pods as the 6 workers it starts on. Its
	// topologySpreadConstraint is only a preference (whenUnsatisfiable: ScheduleAnyway), and the scheduler does place
	// the pods unevenly: a scale-down of 3 of the 6 workers has evicted a single pod in one run and none in another. So
	// no step counts on the spread pods for the proof that it drained: the spread probe guards the PodDisruptionBudget
	// (at most 1 of its pods away at a time), and each drain step proves its drain with a pinned probe pod on every
	// worker it may remove (pinProbePods, stopAndExpectDrained).
	probeReplicas int32 = 6
	// blockedDrainHold is how long the IKS lane checks that no worker is replaced while a PodDisruptionBudget blocks
	// the drain: longer than CAPIBM's DisruptionSettleDelay (3 m), so that a replace sent despite the block shows.
	blockedDrainHold = 4 * time.Minute
	// manualHold is how long the IKS lane checks, after the control plane minor upgrade, that the pool under the Manual
	// policy keeps its workers: the settle delay, after which a pool would start its next removal, plus two pool polls
	// (2 m each while a pool is gated), so that a replacement CAPIBM decided on after the upgrade shows.
	manualHold = managed.DisruptionSettleDelay + 4*time.Minute
	// moveHold is how long the move step keeps checking, once the target has re-adopted the cluster, that CAPIBM there
	// starts no worker disruption and that IBM's facts stay as they were. clusterctl move drops status, so the target
	// sets lastDisruptionTime to the time of its first reconcile and starts no worker removal within
	// DisruptionSettleDelay of it; a replacement it decided on after the re-adoption would start only after that delay
	// and the next requeue. Twice the delay plus a minute covers both, so a write that a single check right after the
	// re-adoption would miss shows.
	moveHold = 2*managed.DisruptionSettleDelay + time.Minute
	// moveHoldPoll is the polling interval of that check. Each poll lists the IBM cluster's workers once.
	moveHoldPoll = 20 * time.Second
	// leasePoll is how often a step checks whether the run has lost its Boskos lease (managedtools.WatchLease).
	leasePoll = 30 * time.Second
	// eventWatchSyncTimeout is how long a step's watch of the namespace's events may take for its first listing
	// (managedLane.watchEvents): the kind management cluster answers within seconds, so two minutes cover a slow API
	// server and still fail a step whose management cluster does not answer long before its own waits would.
	eventWatchSyncTimeout = 2 * time.Minute
	// eventRecordSettle is how long a step reads its event record again after its wait ended, until the step's checks of
	// the events pass (expectRecordedEvents). CAPIBM sends a rollout's last SurgeCompleted in the reconcile whose status
	// patch ends the wait (that reconcile clears status.disruption and status.rollout.surgeWorkers), but the event
	// recorder writes the event from a goroutine of its own, so the API server can have the status first. Each sink
	// goroutine of the broadcaster cmd/main.go passes writes the events of all CAPIBM controllers one at a time (with
	// --leader-elect, as deployed, there are two: controller-runtime v0.24's cluster and manager recorder providers each
	// start a sink on that broadcaster, and whichever write lands first is recorded); a sink tries a write at most 12
	// times (11 retries), sleeping up to 10 seconds before the first retry and 10 seconds before each later one
	// (k8s.io/client-go v0.36 tools/record, recordToSink with maxTriesPerEvent and defaultSleepDuration). Those sleeps add
	// up to at most 110 seconds, so two minutes cover the retries of a write that fails fast. A write whose tries hang
	// (each until the API server's request timeout), or an event queued behind another event's retries, can take longer,
	// and the step's check then fails.
	eventRecordSettle = 2 * time.Minute
	// eventRecordSettlePoll is the polling interval of that reading; a poll reads only the record in memory.
	eventRecordSettlePoll = 2 * time.Second
	// machinePoolRecheck is the timeout of the CAPI framework's own MachinePool wait at the end of the create step. The
	// lanes wait for the MachinePools themselves just before it (managedControlPlaneWaiters), with an interval taken
	// where that wait begins and ending machinePoolRecheck before the hard timeout, because the framework takes its
	// interval when the step starts and polls without a context. Its own wait then only re-reads what the lane has
	// just seen, so a minute is plenty, and the step still ends by the hard timeout.
	machinePoolRecheck = time.Minute
	// machinePoolRecheckPolling is the polling interval of that recheck.
	machinePoolRecheckPolling = 10 * time.Second

	// registryBucketCheckTimeout is the NodeTimeout of the registry bucket check: the wait for IBM's 404 for the run's
	// clusters (registryClusterGoneInterval, 30 m in the e2e config) and then registryBucketGoneTimeout for IBM to
	// remove their registry buckets. validateVariables refuses an interval that leaves less.
	registryBucketCheckTimeout = 45 * time.Minute
	// registryBucketGoneTimeout is the part of registryBucketCheckTimeout kept for the wait after the 404: how long the
	// check lists the COS instance's buckets, registryBucketGonePoll apart, until IBM no longer lists a registry bucket
	// of the run's clusters, which their DELETE asked IBM to delete (deleteOpenShiftRegistryCOSBucket=true). When IBM
	// deletes the bucket is not yet verified against IBM Cloud (managed.RegistryBucketOnDelete): three teardowns found
	// it gone at their first check, 8 and 15 minutes (2026-11-26) and 12 seconds (2026-11-29) after the cluster's 404.
	// This bound covers that window; a bucket still listed after it fails the lane, naming the bucket.
	registryBucketGoneTimeout = 15 * time.Minute
	// registryBucketGonePoll is the pause between two bucket listings of that wait.
	registryBucketGonePoll = 30 * time.Second
	// registryClusterGoneInterval is the e2e config interval of the check's wait for IBM's 404. It is not the delete
	// step's wait-ibm-404: in the case the IBM backstop exists for, the backstop sends the DELETE just before this
	// wait, which must then cover a whole ROKS deletion (18 m when measured).
	registryClusterGoneInterval = "wait-registry-cluster-gone"

	// ibmRequestTimeout bounds every IBM request of the lanes' own clients.
	ibmRequestTimeout = 2 * time.Minute
	// defaultContainersURL is the global IBM Cloud Kubernetes Service endpoint.
	defaultContainersURL = "https://containers.cloud.ibm.com/global"
)

// Variables of the managed e2e configuration (test/e2e/config/ibmcloud-e2e-managed.yaml); each may also come from the
// environment, which wins (E2EConfig.GetVariableOrEmpty). The probe image variable, varProbeImage, is declared with
// the probe constants in managed_waiters.go, whose messages name it.
const (
	varNamePrefix      = "E2E_NAME_PREFIX"
	varRunID           = "E2E_RUN_ID"
	varRegion          = "IBMCLOUD_REGION"
	varResourceGroupID = "IBMCLOUD_RESOURCE_GROUP_ID"
	varVPCName         = "IBMCLOUD_VPC_NAME"
	varIKSVersion      = "IKS_VERSION"
	varIKSUpgradeTo    = "IKS_VERSION_UPGRADE_TO"
	varContainersURL   = "IBMCLOUD_CONTAINERS_URL"
	varVPCURL          = "IBMCLOUD_VPC_URL"
)

// rollingPool is one of the IKS lane's worker pools with its size at one point of the lane: the pools while the lane
// has two (iksRollingPools), and the pools whose workers a drain step pins probe pods to (pinProbePods).
type rollingPool struct {
	// name is the pool's IBM name (spec.poolName) and the suffix of its MachinePool and IBMCloudManagedMachinePool.
	name string
	// replicas is the pool's size.
	replicas int32
}

// iksRollingPools are the IKS lane's pools from addPool until deleteInitialPool, 1 worker per zone each: together they
// give every zone the 2 workers that a drain through IBM's ALB PodDisruptionBudgets needs (drainWorkersPerZone), so the
// upgrade and the rollout.after recycle run while both exist.
var iksRollingPools = []rollingPool{
	{name: initialPoolName, replicas: scaledDownReplicas},
	{name: extraPoolName, replicas: extraPoolReplicas},
}

var _ = Describe("Managed Kubernetes (IKS and ROKS)", Label("managed"), func() {
	Context("IKS lane on the managed-iks flavor", Ordered, Label("iks"), func() {
		input := iksLaneInput("managed-iks", iksWorkerMachineCount, iksLaneTimeout)
		input.HasParts = true
		lane := &managedLane{input: input}
		BeforeAll(lane.setUp)
		// Every drain of the lane runs while every zone that holds workers has at least 2 of them (each drain step
		// checks it first, waitForDrainableZones): the scale-down leaves the initial pool 1 worker per zone, the added
		// pool gives every zone its second worker, and the initial pool is deleted only after the upgrade and the
		// rollout.after recycle, as the last drain. A zone with 1 worker could never drain it through IBM's ALB budget.
		// Each drain step proves its drain worker by worker: it pins a probe pod to every worker it may remove, and
		// once the step has settled, the pod of each worker that went must have been evicted through the Eviction API
		// and the pod of each worker that stayed must have been left alone (pinProbePods, stopAndExpectDrained).
		// The specs are those of managedtools.IKSLaneSteps, in its order, from iksLaneSpecs: the same table from which
		// the opt-in parts of the lane (managed_parts_test.go) take theirs, so that each step is defined once.
		registerIKSLaneSpecs(lane, managedtools.IKSLaneSteps(), int32(iksWorkerMachineCount/iksZones))
	})

	Context("ROKS lane on the managed-roks-single-zone flavor", Ordered, Label("roks", "weekly"), func() {
		lane := &managedLane{input: managedLaneInput{
			SpecName:           "managed-roks",
			Lane:               managedtools.LaneROKS,
			Flavor:             roksFlavor,
			WorkerMachineCount: roksWorkerMachineCount,
			Timeout:            roksLaneTimeout,
			Identity:           ControllerIdentityFixture{},
			RegistryBuckets:    true,
			RequiredVariables: []string{varRegion, varResourceGroupID, varVPCName, "IBMCLOUD_ZONE_1",
				"IBMCLOUD_SUBNET_NAME_1", "ROKS_VERSION", managedtools.COSInstanceCRNVariable},
		}}
		BeforeAll(lane.setUp)
		It("creates a ROKS cluster with 1 zone x 2 workers from the managed-roks-single-zone flavor", lane.create)
		It("fulfils the CAPI control plane and MachinePool contracts", lane.expectContract)
		It("changes the outbound traffic protection of the cluster to Enabled through CAPIBM's day-2 change", lane.enableOutboundTrafficProtection)
		It("deletes the cluster: IBM answers 404 and the LeftoverResources event is recorded", lane.delete)
	})
})

// managedLaneInput describes one lane.
type managedLaneInput struct {
	// SpecName prefixes the namespace and selects the lane's intervals in the e2e config ("<SpecName>/<key>"), unless
	// Intervals is set.
	SpecName string
	// Intervals, when set, selects the lane's intervals in the e2e config ("<Intervals>/<key>") instead of SpecName: a
	// part of the IKS lane has a namespace of its own ("managed-iks-<part>-...") and the IKS lane's intervals.
	Intervals string
	// Lane is the last segment of the cluster name.
	Lane managedtools.Lane
	// Flavor is the clusterctl flavor; the lane runs only when -e2e.flavor equals it.
	Flavor string
	// WorkerMachineCount is passed to clusterctl as --worker-machine-count.
	WorkerMachineCount int64
	// Timeout is the lane's hard timeout.
	Timeout time.Duration
	// Identity provides the credentials the cluster is created with, on the first management cluster.
	Identity IdentityFixture
	// MoveTargetIdentity provides the credentials on the clusterctl move target; nil for lanes without a move.
	MoveTargetIdentity IdentityFixture
	// RegistryBuckets is true for a lane whose clusters store their image registry in a bucket that IBM creates in the
	// COS instance COS_INSTANCE_CRN (ROKS). Such a lane deletes its cluster with spec.deletion.registryBucket Delete
	// (DELETION_REGISTRY_BUCKET), lists the instance's buckets before it creates anything and, once IBM answers 404 for
	// its cluster, checks that IBM removed that cluster's registry bucket (registryBucketCheck).
	RegistryBuckets bool
	// RequiredVariables must be set (non-empty) in the e2e config or the environment.
	RequiredVariables []string
	// HasParts is true for the whole IKS lane, which E2E_MANAGED_LANE_PART can replace by one of its parts
	// (managedtools.IKSLaneParts); the whole lane then fails rather than run next to the part (selectPart).
	HasParts bool
	// Part is the part of the IKS lane this container runs, for a container of managed_parts_test.go; nil for a whole
	// lane. The part names the cluster (managedtools.LanePartClusterName) and requires the sharing switches
	// (managedtools.ValidateLanePartSharing).
	Part *managedtools.LanePart
}

// managedLane is the state one lane shares between its specs.
type managedLane struct {
	input managedLaneInput

	// deadline is the end of the lane's hard timeout.
	deadline time.Time
	// runStart is taken before the lane creates anything; the IBM backstop deletes only clusters created after it.
	runStart time.Time
	// namePrefix and clusterName follow the name contract (managedtools.ClusterName).
	namePrefix  string
	clusterName string

	namespace           *corev1.Namespace
	cancelWatches       context.CancelFunc
	clusterctlLogFolder string
	clusterctlVariables map[string]string

	// mgmt is the management cluster that owns the cluster now; it changes at the move.
	mgmt framework.ClusterProxy
	// moved is true once the cluster lives on the move target.
	moved bool
	// manualPoolBefore is the spec.providerIDList of the added pool (Manual policy) when the upgrade step began; the
	// upgrade and expectManualPoolHeld check that the control plane minor upgrade replaced none of these workers.
	manualPoolBefore []string
	// controlPlaneUpgraded is true once the upgrade step has seen the control plane run IKS_VERSION_UPGRADE_TO; the
	// steps after it expect the control plane on that minor (controlPlaneMinorNow), and on IKS_VERSION while it is
	// false (a part without the upgrade step).
	controlPlaneUpgraded bool
	// moveTargetProvider is the kind cluster of the move target, disposed at the end of the lane.
	moveTargetProvider bootstrap.ClusterProvider
	moveTargetProxy    framework.ClusterProxy
	// cancelMoveTargetWatches stops the move target's controller log streams, metrics and namespace event watch, which
	// run from the move step until disposeMoveTarget, so that the target's CAPIBM logs cover the deletion and the
	// cleanups too; nil until the move step creates the target.
	cancelMoveTargetWatches context.CancelFunc

	result         *clusterctl.ApplyClusterTemplateAndWaitResult
	clusterDeleted bool

	ibm           laneIBMClients
	baseline      managedtools.Snapshot
	baselineTaken bool

	// bucketBaseline is the bucket listing of the COS instance taken before the lane created anything; only a lane
	// with RegistryBuckets takes it (bucketBaselineTaken).
	bucketBaseline      []managedtools.Bucket
	bucketBaselineTaken bool
	// runClusterIDs are the IBM IDs of the run's clusters, as the lane learnt them from the control plane's
	// status.clusterID or from the IBM backstop; the registry bucket check attributes to the run only buckets named
	// after them.
	runClusterIDs []string

	// janitor is E2E_MANAGED_JANITOR: whether setUp runs the janitor.
	janitor bool
	// leftoverScope is E2E_MANAGED_LEFTOVER_SCOPE; scope is built from it once the IBM clients exist.
	leftoverScope managedtools.LeftoverScope
	// scope is what the inventory baseline and the final leftover check cover.
	scope managedtools.InventoryScope
	// leaseLostFile is E2E_MANAGED_LEASE_LOST_FILE: where the CI heartbeat reports that Boskos refused to renew the
	// run's lease (managedtools.CheckLease); empty for a run without a lease.
	leaseLostFile string
	// cosReference is how the control plane of a lane with RegistryBuckets references the COS instance COS_INSTANCE_CRN
	// (E2E_MANAGED_COS_REFERENCE: by CRN, GUID or name); the zero value for a lane without RegistryBuckets.
	cosReference managedtools.COSReference
}

// laneIBMClients are the lane's IBM clients, built with the identity fixture's authenticator.
type laneIBMClients struct {
	// clusters lists and deletes clusters for the janitor, the backstop and the inventory.
	clusters *managedtools.ClusterService
	// vpc lists the VPC resources for the inventory; in the lane scope it also gives each load balancer its VPC
	// (buildInventoryScope).
	vpc *managedtools.VPCService
	// service is CAPIBM's own IBM Cloud Kubernetes Service client, for the 404 assertion and the move step's worker
	// listings. It sends one request per call and never retries.
	service kubernetesservice.KubernetesService
	// buckets lists the buckets of the COS instance COS_INSTANCE_CRN for the registry bucket check; nil for a lane
	// without RegistryBuckets.
	buckets *managedtools.BucketService
	// resourceGroupID scopes every IBM call.
	resourceGroupID string
}

var (
	// managedRunID is the run ID shared by the lanes of one suite run.
	managedRunID     string
	managedRunIDErr  error
	managedRunIDOnce sync.Once
)

// runID returns E2E_RUN_ID, or a random ID generated once per suite run.
func runID() (string, error) {
	managedRunIDOnce.Do(func() {
		managedRunID = e2eConfig.GetVariableOrEmpty(varRunID)
		if managedRunID == "" {
			managedRunID, managedRunIDErr = managedtools.NewRunID(managedtools.DefaultRunIDLength, nil)
		}
	})
	return managedRunID, managedRunIDErr
}

// stepContext returns a context that ends at the lane's hard timeout, with the spec, or once the run has lost its
// Boskos lease, whichever comes first. A step does not start at all once the lease is lost: another managed run may
// already use the account, so the lane goes straight to its cleanups, which delete its own cluster.
//
// Parameters:
//   - specCtx is the spec's context.
func (l *managedLane) stepContext(specCtx context.Context) context.Context {
	Expect(managedtools.CheckLease(l.leaseLostFile)).To(Succeed(), "the %s lane starts no step without its Boskos lease",
		l.input.Lane)
	ctx, cancel := context.WithDeadline(specCtx, l.deadline)
	DeferCleanup(cancel)
	ctx, stopWatch, err := managedtools.WatchLease(ctx, l.leaseLostFile, leasePoll)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(stopWatch)
	return ctx
}

// intervals returns the lane's Eventually intervals for key, with the timeout lowered to the time left until the
// lane's hard timeout. The step contexts end at the deadline too, but the CAPI framework helpers the steps call
// (DiscoveryAndWaitForCluster, WaitForMachinePoolNodesToExist, WaitForClusterDeleted) poll without a context: after
// the deadline their requests fail at once, yet Eventually would keep polling for its whole configured timeout (up to
// 90 m). A step asks for each interval right where it waits, so that the cap uses the time actually left; once the
// deadline has passed, the step fails here. The cleanups use configuredIntervals instead.
//
// Parameters:
//   - key is the interval name, for example "wait-control-plane".
func (l *managedLane) intervals(key string) []interface{} {
	intervals, err := managedtools.LimitTimeout(l.configuredIntervals(key), time.Until(l.deadline))
	Expect(err).NotTo(HaveOccurred(), "the %s lane's %s wait", l.input.Lane, key)
	return intervals
}

// intervalsEndingBefore returns intervals(key) with the timeout lowered further, so that the wait ends at least
// reserve before the lane's hard timeout. A step uses it for a wait that a later wait of the same step follows, when
// that later wait cannot be capped where it begins (a CAPI framework wait whose interval the framework takes when the
// step starts): the reserve is that later wait's timeout, so the step still ends by the hard timeout.
//
// Parameters:
//   - key is the interval name, for example "wait-worker-nodes".
//   - reserve is the time to leave before the hard timeout; it must be smaller than the time left.
func (l *managedLane) intervalsEndingBefore(key string, reserve time.Duration) []interface{} {
	remaining := time.Until(l.deadline)
	Expect(remaining).To(BeNumerically(">", reserve), "the %s lane's %s wait must end %s before the lane's hard "+
		"timeout, which is only %s away", l.input.Lane, key, reserve, remaining.Round(time.Second))
	intervals, err := managedtools.LimitTimeout(l.configuredIntervals(key), remaining-reserve)
	Expect(err).NotTo(HaveOccurred(), "the %s lane's %s wait", l.input.Lane, key)
	return intervals
}

// configuredIntervals returns the lane's Eventually intervals for key as the e2e config sets them. Only the cleanups
// use them directly: they run after the hard timeout, each bounded by its own NodeTimeout.
//
// Parameters:
//   - key is the interval name, for example "wait-inventory-clean".
func (l *managedLane) configuredIntervals(key string) []interface{} {
	intervals := e2eConfig.GetIntervals(l.intervalsName(), key)
	Expect(intervals).NotTo(BeEmpty(), "the e2e config has no %s/%s or default/%s interval", l.intervalsName(), key, key)
	return intervals
}

// intervalsName returns the name that selects the lane's intervals in the e2e config: Intervals for a part of the IKS
// lane, SpecName otherwise.
func (l *managedLane) intervalsName() string {
	if l.input.Intervals != "" {
		return l.input.Intervals
	}
	return l.input.SpecName
}

// variable returns an e2e config variable, or fallback when it is empty.
//
// Parameters:
//   - name is the variable name.
//   - fallback is the value for an empty or unset variable.
func variable(name, fallback string) string {
	if value := e2eConfig.GetVariableOrEmpty(name); value != "" {
		return value
	}
	return fallback
}

// setUp applies -e2e.flavor and E2E_MANAGED_LANE_PART to the container (selectPart), validates the lane's
// configuration, runs the janitor (unless E2E_MANAGED_JANITOR=false), sets the leftover scope, takes the inventory
// baseline, creates the namespace, prepares the identity fixture and registers the cleanups.
// Every input problem fails here, before IBM is asked to create anything.
func (l *managedLane) setUp(specCtx SpecContext) {
	Expect(e2eConfig).NotTo(BeNil(), "e2eConfig is required for the %s lane", l.input.Lane)
	Expect(clusterctlConfigPath).To(BeAnExistingFile(), "clusterctlConfigPath must be an existing file")
	Expect(bootstrapClusterProxy).NotTo(BeNil(), "bootstrapClusterProxy is required for the %s lane", l.input.Lane)
	// A managed flavor that no lane runs (for example managed-roks) would skip both lanes and pass having tested
	// nothing, so it fails here instead (ci-e2e.sh refuses it before leasing anything).
	if strings.HasPrefix(flavor, "managed") && flavor != iksFlavor && flavor != roksFlavor && flavor != iksSingleZoneFlavor {
		Fail(fmt.Sprintf("-e2e.flavor (E2E_FLAVOR) %q runs no managed lane; use %s (IKS lane), %s (ROKS lane) or %s "+
			"(the opt-in CA rotation lane)", flavor, iksFlavor, roksFlavor, iksSingleZoneFlavor))
	}
	// A whole lane of another flavor skips here, as it always has. A part of the IKS lane does not: it may skip on
	// another flavor only while E2E_MANAGED_LANE_PART is unset, and fails when the variable asks for a part on a
	// flavor that cannot run one, which selectPart decides (managedtools.DecideLanePart), so that such a run cannot
	// pass with every spec skipped.
	if flavor != l.input.Flavor && l.input.Part == nil {
		Skip(fmt.Sprintf("the %s lane runs only with -e2e.flavor=%s (E2E_FLAVOR); this run uses %q",
			l.input.Lane, l.input.Flavor, flavor))
	}
	// Before anything else: a container that the run did not ask for skips, and a selection that would run nothing,
	// or the whole lane next to one of its parts, fails (managed_parts_test.go).
	l.selectPart()
	l.deadline = time.Now().Add(l.input.Timeout)
	ctx, cancel := context.WithDeadline(specCtx, l.deadline)
	defer cancel()

	// The cleanups are registered before anything is created, and each checks what exists, so that a set-up that
	// fails half-way is cleaned up too. DeferCleanup runs them in reverse order: the CAPI deletion first, then the
	// IBM backstop, then the registry bucket check (a lane with RegistryBuckets only), then the inventory diff. Each
	// is its own node with its own timeout, so an interrupted CAPI deletion still leaves time for the backstop, and a
	// failed bucket check does not keep the inventory diff from running.
	DeferCleanup(l.finalCleanup, NodeTimeout(45*time.Minute))
	DeferCleanup(l.registryBucketCheck, NodeTimeout(registryBucketCheckTimeout))
	DeferCleanup(l.ibmBackstop, NodeTimeout(10*time.Minute))
	DeferCleanup(l.capiCleanup, NodeTimeout(90*time.Minute))

	l.validateVariables()
	l.buildNames()
	l.buildIBMClients()
	// The janitor deletes stale e2e clusters of any run, which is safe only while the run holds the account alone.
	Expect(managedtools.CheckLease(l.leaseLostFile)).To(Succeed(), "the %s lane runs no janitor without its Boskos lease",
		l.input.Lane)
	l.runJanitor(ctx)
	l.buildInventoryScope(ctx)
	l.takeBaseline(ctx)

	l.runStart = time.Now()
	l.mgmt = bootstrapClusterProxy
	// The namespace watches must outlive this node, so they do not use its context; cancelWatches stops them.
	l.namespace, l.cancelWatches = setupSpecNamespace(context.Background(), l.input.SpecName, l.mgmt, artifactFolder)
	// Keep clusterctl's logs, which contain the rendered template, out of the artifacts (suite convention).
	l.clusterctlLogFolder = filepath.Join(os.TempDir(), "clusters", l.mgmt.GetName())
	vars, err := l.input.Identity.Setup(ctx, l.mgmt, l.namespace.Name)
	Expect(err).NotTo(HaveOccurred(), "setting up the identity fixture %T", l.input.Identity)
	if l.input.RegistryBuckets {
		// The ROKS flavors read the registry instance from COS_INSTANCE and COS_INSTANCE_REFERENCE; the lane sets both, so
		// that E2E_MANAGED_COS_REFERENCE alone chooses the path CAPIBM resolves on IBM Cloud.
		if vars == nil {
			vars = map[string]string{}
		}
		maps.Copy(vars, l.cosReference.ClusterctlVariables())
		Byf("The %s lane's control plane references the COS instance %s by %s", l.input.Lane,
			e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable), l.cosReference)
	}
	l.clusterctlVariables = vars
}

// validateVariables fails unless every required variable is set, the janitor switch and the leftover scope are valid
// (for a part of the IKS lane: the janitor off and the cluster scope), the templates will ask IBM to delete the
// cluster's persistent storage with the cluster, for a lane with RegistryBuckets the templates will ask IBM to delete
// the cluster's registry bucket with the cluster, COS_INSTANCE_CRN is a COS instance CRN, E2E_MANAGED_COS_REFERENCE
// names a field of the reference (with COS_INSTANCE_NAME for name) and the 404 wait of the registry bucket check leaves
// it registryBucketGoneTimeout, and, for the IKS lane, IKS_VERSION_UPGRADE_TO is a minor above IKS_VERSION (whether
// IBM's upgrade path lists it, only the cluster can say: the upgrade step waits for that, expectUpgradeListed). It also
// reads the path through which the CI heartbeat reports a lost Boskos lease.
func (l *managedLane) validateVariables() {
	var missing []string
	for _, name := range l.input.RequiredVariables {
		if e2eConfig.GetVariableOrEmpty(name) == "" {
			missing = append(missing, name)
		}
	}
	Expect(missing).To(BeEmpty(), "the %s lane needs these variables in the e2e config or the environment "+
		"(test/e2e/config/ibmcloud-e2e-managed.yaml lists them): %v", l.input.Lane, missing)
	var err error
	l.janitor, err = managedtools.ParseJanitorSwitch(e2eConfig.GetVariableOrEmpty(managedtools.JanitorVariable))
	Expect(err).NotTo(HaveOccurred())
	l.leftoverScope, err = managedtools.ParseLeftoverScope(e2eConfig.GetVariableOrEmpty(managedtools.LeftoverScopeVariable))
	Expect(err).NotTo(HaveOccurred())
	if l.input.Part != nil {
		// The parts are built to run next to each other: no janitor, and a leftover check of the part's own cluster.
		Expect(managedtools.ValidateLanePartSharing(*l.input.Part, l.janitor, l.leftoverScope)).To(Succeed())
	}
	Expect(managedtools.ValidateLanePersistentStorage(
		e2eConfig.GetVariableOrEmpty(managedtools.PersistentStorageVariable))).To(Succeed())
	Expect(managedtools.ValidateLaneOutboundTrafficProtection(
		e2eConfig.GetVariableOrEmpty(managedtools.OutboundTrafficProtectionVariable))).To(Succeed())
	l.leaseLostFile = e2eConfig.GetVariableOrEmpty(managedtools.LeaseLostFileVariable)
	if l.input.RegistryBuckets {
		Expect(managedtools.ValidateLaneRegistryBucket(
			e2eConfig.GetVariableOrEmpty(managedtools.RegistryBucketVariable))).To(Succeed())
		Expect(managedtools.ValidateCOSInstanceCRN(e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable))).
			To(Succeed())
		l.cosReference, err = managedtools.ParseCOSReference(e2eConfig.GetVariableOrEmpty(managedtools.COSReferenceVariable),
			e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable), e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceNameVariable))
		Expect(err).NotTo(HaveOccurred())
		// The check waits with the interval's full timeout and must still have time to wait for the buckets after it.
		Expect(managedtools.ValidateWaitWithinNodeTimeout(registryClusterGoneInterval,
			l.configuredIntervals(registryClusterGoneInterval), registryBucketGoneTimeout,
			registryBucketCheckTimeout)).To(Succeed(), "the %s lane's registry bucket check", l.input.Lane)
	}
	if l.input.Lane == managedtools.LaneIKS {
		Expect(managedtools.ValidateUpgradeStep(e2eConfig.GetVariableOrEmpty(varIKSVersion),
			e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo))).To(Succeed())
	}
}

// buildNames applies the name contract: <E2E_NAME_PREFIX>-<E2E_RUN_ID>-<lane>, or, for a part of the IKS lane,
// <E2E_NAME_PREFIX>-<E2E_RUN_ID>-iks-<code> (managedtools.LanePartClusterName), whose code keeps the parts' names
// apart.
func (l *managedLane) buildNames() {
	l.namePrefix = variable(varNamePrefix, managedtools.DefaultNamePrefix)
	id, err := runID()
	Expect(err).NotTo(HaveOccurred())
	if l.input.Part != nil {
		l.clusterName, err = managedtools.LanePartClusterName(l.namePrefix, id, *l.input.Part)
		Expect(err).NotTo(HaveOccurred(), "the e2e cluster name <%s>-<%s>-iks-%s of the IKS lane part %s breaks the "+
			"name contract", varNamePrefix, varRunID, l.input.Part.ClusterNameCode, l.input.Part.Name)
		Byf("The IKS lane part %s's cluster is %s", l.input.Part.Name, l.clusterName)
		return
	}
	l.clusterName, err = managedtools.ClusterName(l.namePrefix, id, l.input.Lane)
	Expect(err).NotTo(HaveOccurred(), "the e2e cluster name <%s>-<%s>-<lane> breaks the name contract", varNamePrefix, varRunID)
	Byf("The %s lane's cluster is %s", l.input.Lane, l.clusterName)
}

// buildIBMClients builds the lane's IBM clients with the identity fixture's authenticator: the same credentials
// that create the run's clusters.
func (l *managedLane) buildIBMClients() {
	auth, err := l.input.Identity.Authenticator()
	Expect(err).NotTo(HaveOccurred())
	region := e2eConfig.GetVariableOrEmpty(varRegion)
	containersURL := variable(varContainersURL, defaultContainersURL)
	options := managedtools.ClientOptions{
		URL:             containersURL,
		Authenticator:   auth,
		HTTPClient:      &http.Client{Timeout: ibmRequestTimeout},
		ResourceGroupID: e2eConfig.GetVariableOrEmpty(varResourceGroupID),
	}
	l.ibm.resourceGroupID = options.ResourceGroupID
	l.ibm.clusters, err = managedtools.NewClusterService(options)
	Expect(err).NotTo(HaveOccurred())
	options.URL = variable(varVPCURL, fmt.Sprintf("https://%s.iaas.cloud.ibm.com/v1", region))
	l.ibm.vpc, err = managedtools.NewVPCService(options)
	Expect(err).NotTo(HaveOccurred())
	l.ibm.service, err = kubernetesservice.NewService(kubernetesservice.ServiceOptions{
		URL:           containersURL,
		Authenticator: auth,
		RateLimiter:   rate.NewLimiter(rate.Limit(1), 5),
		HTTPTimeout:   ibmRequestTimeout,
		UserAgent:     managedtools.DefaultUserAgent,
	})
	Expect(err).NotTo(HaveOccurred())
	if l.input.RegistryBuckets {
		// The bucket listing answers on the endpoint of any location; the lanes' region is one that has an endpoint.
		l.ibm.buckets, err = managedtools.NewBucketService(managedtools.BucketServiceOptions{
			InstanceCRN:   e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable),
			ListLocation:  region,
			Authenticator: auth,
			HTTPClient:    options.HTTPClient,
		})
		Expect(err).NotTo(HaveOccurred())
	}
}

// runJanitor deletes, by ID, the clusters of earlier runs that are older than managedtools.JanitorMinimumAge. A
// failure stops the lane: a stale cluster nobody can delete costs money until an operator looks at it. With
// E2E_MANAGED_JANITOR=false it deletes nothing: in an account shared with other runs, an old cluster with the e2e
// prefix may belong to a run that is still going, and whoever shares the account cleans up the crashed runs instead.
func (l *managedLane) runJanitor(ctx context.Context) {
	if !l.janitor {
		Byf("Skipping the janitor (%s=false): the account is shared with other runs, whose clusters it must not delete",
			managedtools.JanitorVariable)
		return
	}
	report, err := managedtools.RunJanitor(ctx, l.ibm.clusters, managedtools.JanitorOptions{
		NamePrefix: l.namePrefix,
		MinAge:     managedtools.JanitorMinimumAge,
		Now:        time.Now(),
	})
	Byf("Janitor for clusters named %s-* older than %s:\n%s", l.namePrefix, managedtools.JanitorMinimumAge, report)
	Expect(err).NotTo(HaveOccurred(), "the janitor could not delete every stale e2e cluster")
}

// buildInventoryScope sets what the inventory baseline and the final leftover check cover: the whole resource group
// (E2E_MANAGED_LEFTOVER_SCOPE=account), only the run's own clusters and the VPC resources of the lane's VPC (lane), for
// which it resolves IBMCLOUD_VPC_NAME to the VPC's ID and switches the VPC client to attributing load balancers to
// their VPC, or only the lane's own cluster and the VPC resources named after its IBM cluster ID (cluster), which needs
// no VPC lookup: the IDs come in later, as the lane learns them (snapshot).
//
// Parameters:
//   - ctx bounds the VPC lookup.
func (l *managedLane) buildInventoryScope(ctx context.Context) {
	l.scope = managedtools.AccountScope()
	if l.leftoverScope == managedtools.LeftoverScopeLane {
		vpcID, err := l.ibm.vpc.ResolveVPCID(ctx, e2eConfig.GetVariableOrEmpty(varVPCName))
		Expect(err).NotTo(HaveOccurred(), "%s=lane needs the ID of the lane's VPC", managedtools.LeftoverScopeVariable)
		id, err := runID()
		Expect(err).NotTo(HaveOccurred())
		l.scope, err = managedtools.NewLaneScope(l.namePrefix, id, vpcID)
		Expect(err).NotTo(HaveOccurred())
	}
	if l.leftoverScope == managedtools.LeftoverScopeCluster {
		var err error
		l.scope, err = managedtools.NewClusterScope(l.clusterName)
		Expect(err).NotTo(HaveOccurred())
	}
	// Set before the baseline, so that the baseline and every later snapshot see load balancers the same way. Only
	// the lane scope pays for listing the region's subnets: the account scope keeps every load balancer anyway.
	if l.scope.NeedsLoadBalancerVPCs() {
		l.ibm.vpc = l.ibm.vpc.WithLoadBalancerVPCs()
	}
	Byf("Leftover check of the %s lane: %s", l.input.Lane, l.scope)
}

// takeBaseline takes the inventory snapshot that the final diff compares with and, for a lane with RegistryBuckets,
// the bucket listing of the COS instance that the registry bucket check compares with. A listing that fails stops the
// lane here, before it creates a cluster whose registry bucket it could not check.
func (l *managedLane) takeBaseline(ctx context.Context) {
	var err error
	l.baseline, err = l.snapshot(ctx)
	Expect(err).NotTo(HaveOccurred())
	l.baselineTaken = true
	if l.ibm.buckets == nil {
		return
	}
	l.bucketBaseline, err = l.ibm.buckets.ListBuckets(ctx)
	Expect(err).NotTo(HaveOccurred(), "listing the buckets of the COS instance %s (%s); the API key needs at least the "+
		"Reader role on it", e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable), managedtools.COSInstanceCRNVariable)
	l.bucketBaselineTaken = true
	Byf("The COS instance holds %d buckets before the %s lane", len(l.bucketBaseline), l.input.Lane)
}

// snapshot takes an inventory snapshot and keeps only the resources of the lane's leftover scope. The baseline and the
// final diff both come from here, so they always cover the same resources. The cluster scope also gets the IBM cluster
// IDs the lane has learnt so far (none at the baseline, which is taken before the cluster exists, so that nothing named
// after it can be in the baseline either); the other scopes ignore them.
//
// Parameters:
//   - ctx bounds the requests.
func (l *managedLane) snapshot(ctx context.Context) (managedtools.Snapshot, error) {
	snapshot, err := managedtools.TakeSnapshot(ctx, l.ibm.clusters, l.ibm.vpc, time.Now())
	if err != nil {
		return managedtools.Snapshot{}, err
	}
	return l.scope.WithClusterIDs(l.runClusterIDs).Apply(snapshot), nil
}

// create applies the lane's flavor and waits for the control plane and the initial MachinePool. It then checks that
// the control plane carries spec.deletion.persistentStorage Delete, so that a template that drops or misspells
// DELETION_PERSISTENT_STORAGE fails the lane before its long steps, not only after the deletion: validateVariables
// checks the variable, this checks what the rendered template made of it. Likewise it checks
// spec.outboundTrafficProtection Disabled (OUTBOUND_TRAFFIC_PROTECTION), and that IBM reports the cluster created that
// way: status.outboundTrafficProtection Disabled and OutboundTrafficProtectionUpToDate True, which the create request
// alone achieves (no day-2 change and no change outside CAPIBM). For a lane with RegistryBuckets it checks the registry
// instance: the control plane references it as E2E_MANAGED_COS_REFERENCE chose, and status.cosInstance names
// COS_INSTANCE_CRN, which proves that CAPIBM resolved a name or a GUID to the instance whose buckets the lane checks.
func (l *managedLane) create(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	l.result = new(clusterctl.ApplyClusterTemplateAndWaitResult)
	clusterctl.ApplyClusterTemplateAndWait(ctx, clusterctl.ApplyClusterTemplateAndWaitInput{
		ClusterProxy: l.mgmt,
		ConfigCluster: clusterctl.ConfigClusterInput{
			LogFolder:              l.clusterctlLogFolder,
			ClusterctlConfigPath:   clusterctlConfigPath,
			KubeconfigPath:         l.mgmt.GetKubeconfigPath(),
			InfrastructureProvider: clusterctl.DefaultInfrastructureProvider,
			Flavor:                 l.input.Flavor,
			Namespace:              l.namespace.Name,
			ClusterName:            l.clusterName,
			// The managed flavors never read CONTROL_PLANE_MACHINE_COUNT, but the framework dereferences it and
			// clusterctl rejects 0.
			ControlPlaneMachineCount: ptr.To[int64](1),
			WorkerMachineCount:       ptr.To(l.input.WorkerMachineCount),
			ClusterctlVariables:      l.clusterctlVariables,
		},
		// The framework takes these intervals when the step starts, so a wait late in the step would be capped at the
		// time left then, not at its own start: the ROKS lane's 120 + 120 + 90 m exceed its 4 h, and the framework's
		// MachinePool wait polls without this step's context, so it could run up to 90 m past the hard timeout. Only
		// the cluster wait, the first one, takes its interval from here. managedControlPlaneWaiters takes the control
		// plane's and the MachinePools' intervals where those waits begin, and the MachinePool wait it runs ends
		// machinePoolRecheck before the hard timeout, so the framework's own MachinePool wait that follows, which only
		// re-reads what the lane has just seen, ends by it too.
		WaitForClusterIntervals: l.intervals("wait-cluster"),
		WaitForMachinePools:     []interface{}{machinePoolRecheck, machinePoolRecheckPolling},
		ControlPlaneWaiters: managedControlPlaneWaiters(
			func() []interface{} { return l.intervals("wait-control-plane") },
			func() []interface{} { return l.intervalsEndingBefore("wait-worker-nodes", machinePoolRecheck) },
		),
	}, l.result)
	Expect(l.result.MachinePools).To(HaveLen(1), "the managed flavors have exactly one MachinePool")
	cp, err := getControlPlane(ctx, managedClient(l.mgmt), l.cluster())
	Expect(err).NotTo(HaveOccurred())
	Expect(cp.Spec.Deletion.PersistentStorage).To(Equal(controlplanev1.PersistentStorageDelete),
		"spec.deletion.persistentStorage of the control plane: the lane's cluster must be deleted with Delete (%s)",
		managedtools.PersistentStorageVariable)
	Expect(cp.Spec.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled),
		"spec.outboundTrafficProtection of the control plane: the lane's cluster must be created Disabled (%s)",
		managedtools.OutboundTrafficProtectionVariable)
	l.expectOutboundTrafficProtection(ctx, controlplanev1.OutboundTrafficProtectionDisabled, l.intervals("wait-contract"))
	if l.input.RegistryBuckets {
		Expect(cp.Spec.Deletion.RegistryBucket).To(Equal(controlplanev1.RegistryBucketDelete),
			"spec.deletion.registryBucket of the control plane: the lane's cluster must be deleted with Delete (%s)",
			managedtools.RegistryBucketVariable)
		Expect(cp.Spec.OpenShift.ImageRegistry.COS).To(Equal(controlplanev1.COSInstanceSource{
			Type: controlplanev1.SourceTypeReference, Reference: l.cosReference.Identifier()}),
			"spec.openShift.imageRegistry.cos of the control plane: the flavor must render the reference %s chose (%s)",
			managedtools.COSReferenceVariable, l.cosReference)
		// The create carried the CRN of status.cosInstance; it must be the instance whose buckets the registry bucket
		// check lists, whichever identifier the reference uses.
		Expect(cp.Status.COSInstance.CRN).To(Equal(e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable)),
			"status.cosInstance.crn of the control plane: CAPIBM must resolve the reference %s to %s", l.cosReference,
			managedtools.COSInstanceCRNVariable)
	}
}

// cluster returns the lane's CAPI Cluster as the create step left it (name and namespace).
func (l *managedLane) cluster() *clusterv1.Cluster {
	Expect(l.result).NotTo(BeNil(), "the create step has not run")
	Expect(l.result.Cluster).NotTo(BeNil(), "the create step has not run")
	return l.result.Cluster
}

// poolKey returns the key of the MachinePool and IBMCloudManagedMachinePool with the name suffix (the flavors and
// the lane name both objects "<cluster>-<suffix>").
//
// Parameters:
//   - suffix is initialPoolName or extraPoolName.
func (l *managedLane) poolKey(suffix string) client.ObjectKey {
	return client.ObjectKey{Namespace: l.namespace.Name, Name: l.clusterName + "-" + suffix}
}

// workload returns a client of the workload cluster built from the CAPIBM-written kubeconfig Secret, and its proxy.
//
// Parameters:
//   - ctx bounds the requests.
func (l *managedLane) workload(ctx context.Context) (framework.ClusterProxy, client.Client) {
	proxy := l.mgmt.GetWorkloadCluster(ctx, l.namespace.Name, l.clusterName)
	DeferCleanup(proxy.Dispose)
	return proxy, managedClient(proxy)
}

// expectHATopology checks IBM's HA topology of the managed-iks flavor: three zones in the pool status with two
// workers each, sizePerZone 2 and six provider IDs.
func (l *managedLane) expectHATopology(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	eventually(ctx, func(g Gomega) {
		pool, err := getPool(ctx, c, l.poolKey(initialPoolName))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pool.Status.Zones).To(HaveLen(3), "status.zones")
		for _, zone := range pool.Status.Zones {
			g.Expect(zone.WorkerCount).To(HaveValue(Equal(int32(2))), "workers in zone %s", zone.Name)
		}
		g.Expect(pool.Status.SizePerZone).To(HaveValue(Equal(int32(2))), "status.sizePerZone")
		g.Expect(pool.Spec.ProviderIDList).To(HaveLen(int(iksWorkerMachineCount)), "spec.providerIDList")
	}, l.intervals("wait-contract")).Should(Succeed())
}

// expectContract checks the CAPI contract fields against the workload cluster itself: the control plane is
// initialized and externally managed, the endpoint reached the Cluster, the kubeconfig Secret exists,
// status.versions[0] is the API server's /version, and for every MachinePool the providerIDList, the NodeRefs, the
// versions and the replica counts match the pool's Nodes and both pool objects report their infrastructure as
// provisioned (IBM ships worker fix packs independently of the control plane's, so the two are compared separately).
func (l *managedLane) expectContract(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	eventually(ctx, func(g Gomega) {
		cluster := &clusterv1.Cluster{}
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(l.cluster()), cluster)).To(Succeed())
		cp, err := getControlPlane(ctx, c, cluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cp.Status.Initialization.ControlPlaneInitialized).To(HaveValue(BeTrue()), "status.initialization.controlPlaneInitialized")
		g.Expect(cp.Status.ExternalManagedControlPlane).To(HaveValue(BeTrue()), "status.externalManagedControlPlane")
		g.Expect(cp.Spec.ControlPlaneEndpoint.Host).NotTo(BeEmpty(), "spec.controlPlaneEndpoint.host")
		g.Expect(cluster.Spec.ControlPlaneEndpoint.IsValid()).To(BeTrue(), "the endpoint reached the Cluster")
		// Cluster API copies the endpoint into the Cluster only once. IBM can move a control plane afterwards (for
		// example to port 443 when an OpenShift control plane goes from 4.21 to 4.22 in some regions); the control
		// plane's endpoint follows it and KubeconfigReady says EndpointChanged, so the two are compared only while that
		// note is absent.
		if kubeconfigReady := conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition); kubeconfigReady == nil ||
			!strings.Contains(kubeconfigReady.Message, string(managed.NoteEndpointChanged)+":") {
			g.Expect(cluster.Spec.ControlPlaneEndpoint.Host).To(Equal(cp.Spec.ControlPlaneEndpoint.Host))
			g.Expect(cluster.Spec.ControlPlaneEndpoint.Port).To(Equal(cp.Spec.ControlPlaneEndpoint.Port))
		}
		g.Expect(c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-kubeconfig"}, &corev1.Secret{})).To(Succeed())
		serverVersion, err := workloadProxy.GetClientSet().Discovery().ServerVersion()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cp.Status.Versions).NotTo(BeEmpty(), "status.versions")
		g.Expect(cp.Status.Versions[0].Version).To(Equal(serverVersion.GitVersion), "status.versions[0] against /version")

		machinePools := &clusterv1.MachinePoolList{}
		g.Expect(c.List(ctx, machinePools, client.InNamespace(cluster.Namespace),
			client.MatchingLabels{clusterv1.ClusterNameLabel: cluster.Name})).To(Succeed())
		g.Expect(machinePools.Items).NotTo(BeEmpty())
		for i := range machinePools.Items {
			expectMachinePoolContract(ctx, g, c, workload, &machinePools.Items[i])
		}
	}, l.intervals("wait-contract")).Should(Succeed())
}

// expectOutboundTrafficProtection waits until the control plane reports the outbound traffic protection value from
// IBM (status.outboundTrafficProtection) and OutboundTrafficProtectionUpToDate is True, with no change pending
// (status.outboundTrafficProtectionChange empty).
//
// Parameters:
//   - ctx bounds the wait.
//   - value is the protection the lane expects IBM to report.
//   - intervals are the Eventually timeout and polling interval.
func (l *managedLane) expectOutboundTrafficProtection(ctx context.Context, value controlplanev1.OutboundTrafficProtectionPolicy,
	intervals []interface{}) {
	Byf("Waiting for IBM to report outbound traffic protection %s", value)
	c := managedClient(l.mgmt)
	eventually(ctx, func(g Gomega) {
		cp, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cp.Status.OutboundTrafficProtection).To(Equal(value), "status.outboundTrafficProtection")
		expectConditionTrue(g, cp, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
		g.Expect(cp.Status.OutboundTrafficProtectionChange).To(BeZero(), "status.outboundTrafficProtectionChange")
	}, intervals).Should(Succeed())
}

// enableOutboundTrafficProtection changes the lane's cluster, created Disabled, to spec.outboundTrafficProtection
// Enabled and waits until IBM reports it: CAPIBM's day-2 change (POST /network/v2/outbound-traffic-protection) on
// IBM Cloud, confirmed through getCluster. The ROKS lane runs it after its contract checks, when nothing of the lane
// needs public egress any more.
func (l *managedLane) enableOutboundTrafficProtection(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	Expect(cp.Status.OutboundTrafficProtection).To(Equal(controlplanev1.OutboundTrafficProtectionDisabled),
		"the lane's cluster was created Disabled")
	Byf("Changing spec.outboundTrafficProtection of %s to %s", cp.Name, controlplanev1.OutboundTrafficProtectionEnabled)
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionEnabled
	Expect(c.Patch(ctx, cp, patch)).To(Succeed())
	l.expectOutboundTrafficProtection(ctx, controlplanev1.OutboundTrafficProtectionEnabled, l.intervals("wait-outbound-traffic-protection"))
}

// expectMachinePoolContract checks one MachinePool and its IBMCloudManagedMachinePool against the Nodes of their IBM
// pool: the provider IDs, the NodeRefs, the versions, the replica counts and the provisioned flags.
//
// Parameters:
//   - ctx bounds the requests.
//   - g is the Gomega of the enclosing Eventually.
//   - c is a management cluster client with managedScheme.
//   - workload is a workload cluster client.
//   - mp is the MachinePool.
func expectMachinePoolContract(ctx context.Context, g Gomega, c, workload client.Client, mp *clusterv1.MachinePool) {
	pool, err := getPool(ctx, c, client.ObjectKey{Namespace: mp.Namespace, Name: mp.Spec.Template.Spec.InfrastructureRef.Name})
	g.Expect(err).NotTo(HaveOccurred())
	nodes, err := poolNodes(ctx, workload, pool.Spec.PoolName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(nodes).NotTo(BeEmpty(), "Nodes of IBM pool %s", pool.Spec.PoolName)
	providerIDs := make([]string, 0, len(nodes))
	names := make([]string, 0, len(nodes))
	kubelets := make([]string, 0, len(nodes))
	for i := range nodes {
		providerIDs = append(providerIDs, nodes[i].Spec.ProviderID)
		names = append(names, nodes[i].Name)
		kubelets = append(kubelets, nodes[i].Status.NodeInfo.KubeletVersion)
	}
	g.Expect(pool.Spec.ProviderIDList).To(ConsistOf(providerIDs), "IBMCloudManagedMachinePool %s spec.providerIDList", pool.Name)
	g.Expect(mp.Spec.ProviderIDList).To(ConsistOf(providerIDs), "MachinePool %s spec.providerIDList", mp.Name)
	// The InfraMachinePool contract's provisioned flag and replica count. CAPI v1.14 reads status.ready (later releases
	// initialization.provisioned) and copies status.replicas into the MachinePool's replicas, readyReplicas and
	// availableReplicas, because these pools have no MachinePool Machines; the framework's own MachinePool waits read
	// only the deprecated readyReplicas, which CAPI counts from the NodeRefs, so a wrong count would pass them.
	g.Expect(pool.Status.Initialization.Provisioned).To(HaveValue(BeTrue()), "IBMCloudManagedMachinePool %s status.initialization.provisioned", pool.Name)
	g.Expect(pool.Status.Ready).To(HaveValue(BeTrue()), "IBMCloudManagedMachinePool %s status.ready", pool.Name)
	g.Expect(pool.Status.Replicas).To(HaveValue(BeEquivalentTo(len(nodes))), "IBMCloudManagedMachinePool %s status.replicas", pool.Name)
	g.Expect(mp.Status.Initialization.InfrastructureProvisioned).To(HaveValue(BeTrue()), "MachinePool %s status.initialization.infrastructureProvisioned", mp.Name)
	g.Expect(mp.Status.Replicas).To(HaveValue(BeEquivalentTo(len(nodes))), "MachinePool %s status.replicas", mp.Name)
	g.Expect(mp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(len(nodes))), "MachinePool %s status.readyReplicas", mp.Name)
	g.Expect(mp.Status.AvailableReplicas).To(HaveValue(BeEquivalentTo(len(nodes))), "MachinePool %s status.availableReplicas", mp.Name)
	nodeRefs := make([]string, 0, len(mp.Status.NodeRefs))
	for _, ref := range mp.Status.NodeRefs {
		nodeRefs = append(nodeRefs, ref.Name)
	}
	g.Expect(nodeRefs).To(ConsistOf(names), "MachinePool %s status.nodeRefs", mp.Name)
	versions := map[string]int32{}
	for _, v := range mp.Status.Versions {
		versions[v.Version] = v.Replicas
	}
	g.Expect(versions).To(Equal(managedtools.VersionCounts(kubelets)), "MachinePool %s status.versions against the kubelets", mp.Name)
}

// deployProbe applies the spread probe (Deployment and PodDisruptionBudget, maxUnavailable 1) once and waits until it
// is healthy, so that a step starts its disruption probe from a settled budget.
//
// Parameters:
//   - ctx bounds the wait.
//   - workloadProxy and workload are the workload cluster's proxy and client.
func (l *managedLane) deployProbe(ctx context.Context, workloadProxy framework.ClusterProxy, workload client.Client) {
	applyProbeManifest(ctx, workloadProxy, "pdb-probe.yaml", map[string]string{
		"PROBE_NAMESPACE": probeNamespace,
		"PROBE_LABEL":     probeLabel,
		"PROBE_IMAGE":     e2eConfig.GetVariableOrEmpty(varProbeImage),
		"PROBE_REPLICAS":  fmt.Sprint(probeReplicas),
	})
	waitForProbeHealthy(ctx, workload, "spread", probeReplicas, l.intervals("wait-probe")...)
}

// pinProbePods pins one probe Pod to every worker of pools (pinned-probe.yaml: no controller, no PodDisruptionBudget,
// a node affinity on the Node's name) and waits until each runs Ready there. A drain step calls it before it starts
// its disruption probe, for every worker it may remove, and hands the pins to stopAndExpectDrained, which then requires
// that the pod of every removed worker was evicted through the Eviction API and that the pods of the kept workers were
// left alone, wherever the scheduler has put the spread probe's pods. Nothing recreates an evicted pinned Pod;
// deletePinnedPods removes the rest after the step. The pins cannot hold up the drain or the step's preconditions:
// no PodDisruptionBudget selects them, so their evictions are never refused, and neither waitForDrainableZones (Nodes)
// nor waitForProbeHealthy (the budgets' pods) counts them.
//
// Parameters:
//   - ctx bounds the requests and the waits.
//   - workloadProxy and workload are the workload cluster's proxy and client.
//   - pools are the pools whose workers get a pinned Pod, each with its size before the step; pinProbePods first
//     waits until each has exactly that many Nodes, so that no worker that is still coming or going is left without a
//     pin.
//
// It returns the pins sorted by Node name, each with its Pod's UID and its Node's provider ID.
func (l *managedLane) pinProbePods(ctx context.Context, workloadProxy framework.ClusterProxy, workload client.Client,
	pools ...rollingPool) []managedtools.PinnedPod {
	size := 0
	for _, pool := range pools {
		size += int(pool.replicas)
	}
	nodes := make([]corev1.Node, 0, size)
	names := make([]string, 0, len(pools))
	for _, pool := range pools {
		nodes = append(nodes, waitForPoolNodes(ctx, workload, pool.name, int(pool.replicas), l.intervals("wait-contract")...)...)
		names = append(names, pool.name)
	}
	slices.SortFunc(nodes, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	pins := make([]managedtools.PinnedPod, 0, len(nodes))
	for i := range nodes {
		pin := managedtools.PinnedPod{Name: fmt.Sprintf("%s-%d", pinnedProbeName, i+1), Node: nodes[i].Name,
			ProviderID: nodes[i].Spec.ProviderID}
		// Checked here as well as in EvaluatePins, so that a Node without its worker identity fails the step before
		// the drain instead of after it.
		Expect(pin.ProviderID).NotTo(BeEmpty(), "Node %s has no spec.providerID, by which the step tells a removed "+
			"worker from a kept one", pin.Node)
		applyProbeManifest(ctx, workloadProxy, "pinned-probe.yaml", map[string]string{
			"PROBE_NAMESPACE": probeNamespace,
			"PROBE_LABEL":     probeLabel,
			"PROBE_IMAGE":     e2eConfig.GetVariableOrEmpty(varProbeImage),
			"PINNED_NAME":     pin.Name,
			"NODE_NAME":       pin.Node,
		})
		pins = append(pins, pin)
	}
	Byf("Pinned a probe pod to each of the %d workers of IBM pool(s) %s", len(pins), strings.Join(names, " and "))
	waitForPinnedPods(ctx, workload, pins, l.intervals("wait-probe")...)
	return pins
}

// scaleMachinePool sets a MachinePool's replicas.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client.
//   - key names the MachinePool.
//   - replicas is the new replica count.
func scaleMachinePool(ctx context.Context, c client.Client, key client.ObjectKey, replicas int32) {
	Byf("Scaling MachinePool %s to %d", key.Name, replicas)
	mp := &clusterv1.MachinePool{}
	Expect(c.Get(ctx, key, mp)).To(Succeed())
	patch := client.MergeFrom(mp.DeepCopy())
	mp.Spec.Replicas = ptr.To(replicas)
	Expect(c.Patch(ctx, mp, patch)).To(Succeed())
}

// waitForPoolNodes waits until the IBM pool has exactly count Nodes in the workload cluster and returns them.
//
// Parameters:
//   - ctx bounds the wait.
//   - workload is a workload cluster client.
//   - poolName is the IBM pool name.
//   - count is the expected number of Nodes.
//   - intervals are the Eventually timeout and polling interval.
func waitForPoolNodes(ctx context.Context, workload client.Client, poolName string, count int, intervals ...interface{}) []corev1.Node {
	var nodes []corev1.Node
	eventually(ctx, func(g Gomega) {
		var err error
		nodes, err = poolNodes(ctx, workload, poolName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(nodes).To(HaveLen(count), "Nodes of IBM pool %s", poolName)
	}, intervals).Should(Succeed())
	return nodes
}

// scaleDownInitialPool scales the initial pool from 6 to 3 workers while the spread probe runs: every removed worker
// is drained first, through the Eviction API and within the probe's PodDisruptionBudget. Each zone keeps its other
// worker while its victim drains. Which 3 workers go is CAPIBM's choice (the oldest worker of each zone, when all run
// one version and are healthy), which it removes by name, so the step pins a probe pod to all 6 workers: the pods of
// the 3 removed workers must have been evicted through the Eviction API, and the pods of the 3 kept workers left alone,
// which also shows that CAPIBM drained the workers IBM removed and no others.
func (l *managedLane) scaleDownInitialPool(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	l.deployProbe(ctx, workloadProxy, workload)
	pins := l.pinProbePods(ctx, workloadProxy, workload,
		rollingPool{name: initialPoolName, replicas: int32(iksWorkerMachineCount)})

	probe := startDisruptionProbe(ctx, workload)
	scaleMachinePool(ctx, c, l.poolKey(initialPoolName), scaledDownReplicas)
	pool := waitForPoolSettled(ctx, c, l.poolKey(initialPoolName), int(scaledDownReplicas), l.intervals("wait-pool-change")...)
	Expect(pool.Status.SizePerZone).To(HaveValue(Equal(int32(1))), "status.sizePerZone after the scale-down")
	waitForPoolNodes(ctx, workload, pool.Spec.PoolName, int(scaledDownReplicas), l.intervals("wait-pool-change")...)
	probe.stopAndExpectDrained(ctx, workload, "scale-down of the initial pool", pins,
		int(iksWorkerMachineCount)-int(scaledDownReplicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)
}

// addPool adds a pool of 1 worker per zone with the initial pool's flavor and zones and an explicit
// spec.operatingSystem, and checks that IBM reports that operating system for the pool and its workers.
func (l *managedLane) addPool(specCtx SpecContext) {
	l.addExtraPool(l.stepContext(specCtx), extraPoolReplicas)
}

// addExtraPool adds the pool extraPoolName of replicas workers with the initial pool's flavor and zones and
// spec.operatingSystem extraPoolOperatingSystem, and waits until it is settled, IBM reports that operating system for
// the pool and its workers, and its Nodes and its MachinePool's Nodes exist.
//
// Parameters:
//   - ctx is the step's context.
//   - replicas is the new pool's size, a multiple of the initial pool's zones.
func (l *managedLane) addExtraPool(ctx context.Context, replicas int32) {
	c := managedClient(l.mgmt)
	_, workload := l.workload(ctx)
	initial, err := getPool(ctx, c, l.poolKey(initialPoolName))
	Expect(err).NotTo(HaveOccurred())

	machinePool, infraPool := extraPoolObjects(l.cluster(), initial, replicas)
	Byf("Creating worker pool %s (%d workers)", infraPool.Spec.PoolName, replicas)
	Expect(c.Create(ctx, infraPool)).To(Succeed())
	Expect(c.Create(ctx, machinePool)).To(Succeed())

	waitForPoolSettled(ctx, c, l.poolKey(extraPoolName), int(replicas), l.intervals("wait-pool-change")...)
	waitForPoolNodes(ctx, workload, extraPoolName, int(replicas), l.intervals("wait-pool-change")...)
	waitForPoolOperatingSystem(ctx, c, l.poolKey(extraPoolName), extraPoolOperatingSystem, replicas,
		l.intervals("wait-pool-change")...)
	framework.WaitForMachinePoolNodesToExist(ctx, framework.WaitForMachinePoolNodesToExistInput{
		Getter: c, MachinePool: machinePool,
	}, l.intervals("wait-worker-nodes")...)
}

// extraPoolObjects returns the MachinePool and IBMCloudManagedMachinePool of the added pool: the template pool's
// flavor and zones, created after the cluster (it carries no initial-pool marker), on extraPoolOperatingSystem, fix
// packs only on request.
//
// Parameters:
//   - cluster is the CAPI Cluster.
//   - template is the initial pool, whose flavor and zones the new pool copies.
//   - replicas is the new pool's size, a multiple of its zone count.
func extraPoolObjects(cluster *clusterv1.Cluster, template *infrav1.IBMCloudManagedMachinePool, replicas int32) (*clusterv1.MachinePool, *infrav1.IBMCloudManagedMachinePool) {
	name := cluster.Name + "-" + extraPoolName
	// The cluster-name label, which CAPI would add later, is set at creation, so that the label selection of
	// expectContract finds the new pool at once.
	labels := map[string]string{clusterv1.ClusterNameLabel: cluster.Name}
	infraPool := &infrav1.IBMCloudManagedMachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, Labels: labels},
		Spec: infrav1.IBMCloudManagedMachinePoolSpec{
			PoolName:        extraPoolName,
			Creation:        infrav1.PoolCreationAfterCluster,
			Flavor:          template.Spec.Flavor,
			Zones:           slices.Clone(template.Spec.Zones),
			OperatingSystem: extraPoolOperatingSystem,
			WorkerUpdates:   infrav1.WorkerUpdatesSpec{Policy: infrav1.WorkerUpdatePolicyManual},
		},
	}
	machinePool := &clusterv1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, Labels: maps.Clone(labels)},
		Spec: clusterv1.MachinePoolSpec{
			ClusterName: cluster.Name,
			Replicas:    ptr.To(replicas),
			Template: clusterv1.MachineTemplateSpec{Spec: clusterv1.MachineSpec{
				ClusterName: cluster.Name,
				// IBM bootstraps the workers; the empty Secret name tells CAPI that no bootstrap provider is involved.
				Bootstrap: clusterv1.Bootstrap{DataSecretName: ptr.To("")},
				InfrastructureRef: clusterv1.ContractVersionedObjectReference{
					APIGroup: infrav1.GroupVersion.Group,
					Kind:     "IBMCloudManagedMachinePool",
					Name:     name,
				},
			}},
		},
	}
	return machinePool, infraPool
}

// deleteInitialPool deletes the initial pool's MachinePool while the spread probe runs: CAPIBM drains every worker
// of the pool, then removes the IBM pool; the added pool keeps the cluster above IKS's minimum of 1 worker. It is the
// lane's last drain: while it drains, every zone still holds the added pool's worker next to the initial pool's, and
// the 1 worker per zone it leaves could not be drained through IBM's ALB budgets. Whether spread pods sit on the
// initial pool's workers by now depends on where the scheduler put the pods that the upgrade and the rollout.after
// evicted, and their spread is only a preference, so the step first pins a probe pod to each of the initial pool's 3
// workers: the drain has to evict all 3, and stopAndExpectDrained requires each eviction to go through the Eviction
// API instead of hoping for a spread pod there. It pins one to each of the added pool's 3 workers too, which the step
// must leave alone: a drain or a replacement that reached the wrong pool would go unnoticed otherwise, because the
// Eviction API keeps such a drain within every budget and the pool sizes come out right afterwards.
func (l *managedLane) deleteInitialPool(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	waitForProbeHealthy(ctx, workload, "spread", probeReplicas, l.intervals("wait-probe")...)
	pins := l.pinProbePods(ctx, workloadProxy, workload, iksRollingPools...)

	probe := startDisruptionProbe(ctx, workload)
	Byf("Deleting the initial MachinePool %s", l.poolKey(initialPoolName).Name)
	Expect(c.Delete(ctx, &clusterv1.MachinePool{ObjectMeta: metav1.ObjectMeta{
		Namespace: l.namespace.Name, Name: l.poolKey(initialPoolName).Name,
	}})).To(Succeed())
	waitForPoolGone(ctx, c, l.poolKey(initialPoolName), l.intervals("wait-pool-change")...)
	waitForPoolNodes(ctx, workload, initialPoolName, 0, l.intervals("wait-pool-change")...)
	probe.stopAndExpectDrained(ctx, workload, "deletion of the initial pool", pins, int(scaledDownReplicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)
	waitForPoolSettled(ctx, c, l.poolKey(extraPoolName), int(extraPoolReplicas), l.intervals("wait-contract")...)
}

// upgrade sets the initial pool's spec.workerUpdates.policy to Automatic, leaves the added pool on Manual, raises
// spec.version to IKS_VERSION_UPGRADE_TO once IBM's upgrade path lists it for the cluster (expectUpgradeListed) and
// waits for the control plane, then for the workers of the Automatic pool, which follow the control plane's minor on
// their own, while the spread probe runs. The pool keeps the default strategy, so the follow is one surge cycle: IBM
// grows every zone of the initial pool by one worker, CAPIBM waits until the new workers are Ready, then drains the 3
// old workers at once and removes them by name, and resizes the pool back. The pool size samples prove the capacity
// guarantee (IBM's size per zone 1, then 2, then 1, and never fewer Ready and schedulable Nodes than the pool's 3), and
// the added pool's worker in each zone keeps the zone's ALB replica running meanwhile. Each of the 6 workers holds a
// pinned probe pod, so every replacement must show its drain as an eviction through the Eviction API, and the 3 workers
// of the Manual pool must keep theirs: the Manual policy holds the control plane's minor (expectManualPoolHeld checks
// that it keeps holding it).
// Once the follow is proven, the step sets the initial pool back to Manual (setPoolPolicy): every later step counts on
// the initial pool replacing nothing on its own, and under Automatic a worker fix pack IBM publishes during the lane
// would replace its workers in the middle of the rollout.after and pool deletion steps, which pin and count them.
func (l *managedLane) upgrade(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	target := e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo)
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	waitForProbeHealthy(ctx, workload, "spread", probeReplicas, l.intervals("wait-probe")...)
	pins := l.pinProbePods(ctx, workloadProxy, workload, iksRollingPools...)

	l.expectUpgradeListed(ctx, c, target)
	l.setPoolPolicy(ctx, c, initialPoolName, infrav1.WorkerUpdatePolicyAutomatic)
	held, err := getPool(ctx, c, l.poolKey(extraPoolName))
	Expect(err).NotTo(HaveOccurred())
	Expect(held.Spec.WorkerUpdates.Policy).To(Equal(infrav1.WorkerUpdatePolicyManual), "pool %s keeps the Manual policy", extraPoolName)
	l.manualPoolBefore = slices.Clone(held.Spec.ProviderIDList)
	Expect(l.manualPoolBefore).To(HaveLen(int(extraPoolReplicas)))

	probe := startDisruptionProbe(ctx, workload)
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	// The Automatic pool follows with the default strategy: one surge cycle for its 3 workers, 1 per zone.
	follow := l.rolloutExpectation(ctx, c, initialPoolName, scaledDownReplicas)
	sizes := startPoolSizeSampler(ctx, l.ibm.service, workload, cp.Status.ClusterID, l.ibm.resourceGroupID, initialPoolName)
	Byf("Upgrading the control plane from %s to %s", cp.Spec.Version, target)
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.Version = target
	Expect(c.Patch(ctx, cp, patch)).To(Succeed())

	eventually(ctx, func(g Gomega) {
		current, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		expectConditionTrue(g, current, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
		minor, err := managedtools.IBMVersionMinor(current.Status.ControlPlaneVersion.Current)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(minor).To(Equal(target), "status.controlPlaneVersion.current %s", current.Status.ControlPlaneVersion.Current)
	}, l.intervals("wait-control-plane-upgrade")).Should(Succeed())
	l.controlPlaneUpgraded = true

	Byf("Waiting for the workers of the Automatic pool %s to follow the control plane to %s", initialPoolName, target)
	eventually(ctx, func(g Gomega) {
		expectWorkersOnMinor(ctx, g, c, workload, l.poolKey(initialPoolName), int(scaledDownReplicas), target)
		expectManualPoolHolds(ctx, g, c, l.poolKey(extraPoolName), l.manualPoolBefore)
	}, l.intervals("wait-worker-rollout")).Should(Succeed())
	sizes.stopAndExpect("worker follow of the Automatic pool", follow)
	// The follow replaces every worker of the Automatic pool and none of the Manual pool, so exactly the initial pool's
	// pinned workers go.
	probe.stopAndExpectDrained(ctx, workload, "control plane upgrade and worker follow of the Automatic pool", pins, int(scaledDownReplicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)
	l.setPoolPolicy(ctx, c, initialPoolName, infrav1.WorkerUpdatePolicyManual)
	l.expectContract(specCtx)
}

// setPoolPolicy sets spec.workerUpdates.policy of one of the lane's pools with a merge patch of that field only.
//
// Parameters:
//   - ctx bounds the requests.
//   - c is a management cluster client with managedScheme.
//   - poolName is the pool's IBM name (spec.poolName), for example initialPoolName.
//   - policy is the policy to set.
func (l *managedLane) setPoolPolicy(ctx context.Context, c client.Client, poolName string, policy infrav1.WorkerUpdatePolicy) {
	pool, err := getPool(ctx, c, l.poolKey(poolName))
	Expect(err).NotTo(HaveOccurred())
	Byf("Setting spec.workerUpdates.policy of pool %s to %s", poolName, policy)
	patch := client.MergeFrom(pool.DeepCopy())
	pool.Spec.WorkerUpdates.Policy = policy
	Expect(c.Patch(ctx, pool, patch)).To(Succeed())
}

// expectManualPoolHeld checks, for manualHold after the control plane minor upgrade, that CAPIBM replaces no worker of
// the added pool, whose spec.workerUpdates.policy is Manual: its providerIDList stays the one the upgrade step started
// with, no worker disruption starts, no Node is cordoned, WorkersUpToDate is False with reason MinorUpdateAvailable, all
// its workers count as having an update, and its Nodes keep the previous minor's kubelet. The pool's Ready stays True.
// The hold is longer than DisruptionSettleDelay plus a requeue, so that a replacement CAPIBM decided on after the
// control plane update shows.
func (l *managedLane) expectManualPoolHeld(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	_, workload := l.workload(ctx)
	Expect(l.manualPoolBefore).To(HaveLen(int(extraPoolReplicas)), "the upgrade step recorded the Manual pool's workers")
	target := e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo)
	held := func(g Gomega) {
		expectManualPoolHolds(ctx, g, c, l.poolKey(extraPoolName), l.manualPoolBefore)
		pool, err := getPool(ctx, c, l.poolKey(extraPoolName))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(conditions.IsTrue(pool, infrav1.IBMCloudManagedMachinePoolReadyCondition)).To(BeTrue(),
			"a held minor does not make pool %s look broken", pool.Name)
		g.Expect(pool.Status.WorkersWithUpdateAvailable).To(Equal(ptr.To(extraPoolReplicas)), "pool %s status.workersWithUpdateAvailable", pool.Name)
		nodes, err := poolNodes(ctx, workload, extraPoolName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(nodes).To(HaveLen(int(extraPoolReplicas)))
		for i := range nodes {
			g.Expect(nodes[i].Spec.Unschedulable).To(BeFalse(), "Node %s of the Manual pool is cordoned", nodes[i].Name)
			minor, err := managedtools.KubeletMinor(nodes[i].Status.NodeInfo.KubeletVersion)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(minor).NotTo(Equal(target), "kubelet of Node %s of the Manual pool", nodes[i].Name)
		}
	}
	Byf("Checking for %s that the Manual pool %s keeps its workers on their minor", manualHold, extraPoolName)
	eventually(ctx, held, l.intervals("wait-contract")).Should(Succeed())
	Consistently(ctx, held, manualHold, 20*time.Second).Should(Succeed())
}

// expectManualPoolHolds checks that the Manual pool still has exactly the workers it had before the control plane minor
// upgrade, starts no worker disruption and reports them as MinorUpdateAvailable.
//
// Parameters:
//   - ctx bounds the requests.
//   - g is the Gomega of the enclosing Eventually or Consistently.
//   - c is a management cluster client with managedScheme.
//   - key names the IBMCloudManagedMachinePool.
//   - before is its spec.providerIDList before the upgrade.
func expectManualPoolHolds(ctx context.Context, g Gomega, c client.Client, key client.ObjectKey, before []string) {
	pool, err := getPool(ctx, c, key)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(pool.Spec.ProviderIDList).To(ConsistOf(before), "pool %s (Manual) replaced a worker after the control plane minor upgrade", pool.Name)
	g.Expect(pool.Status.Disruption.Operation).To(BeEmpty(), "pool %s (Manual) status.disruption", pool.Name)
	upToDate := currentCondition(pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	g.Expect(upToDate).NotTo(BeNil(), "pool %s condition %s for generation %d", pool.Name,
		infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, pool.Generation)
	g.Expect(upToDate.Status).To(Equal(metav1.ConditionFalse), "pool %s %s: %s", pool.Name, upToDate.Reason, upToDate.Message)
	g.Expect(upToDate.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolWorkersUpToDateMinorUpdateAvailableReason),
		"pool %s: %s", pool.Name, upToDate.Message)
}

// expectUpgradeListed waits until the control plane's status.controlPlaneVersion.available lists target: the minors
// IBM's upgrade path lists for the cluster, read by CAPIBM from IBM. Only such a minor is admitted by the control plane's
// webhook and requested by the controller, so a lane whose IKS_VERSION_UPGRADE_TO IBM does not list fails here, naming
// the listed minors, instead of in the webhook. The wait also shows that CAPIBM reads IBM's upgrade path live.
//
// Parameters:
//   - ctx bounds the requests and the wait.
//   - c is a management cluster client with managedScheme.
//   - target is the minor spec.version is raised to, for example "1.36".
func (l *managedLane) expectUpgradeListed(ctx context.Context, c client.Client, target string) {
	Byf("Waiting for IBM's upgrade path of the cluster to list %s (status.controlPlaneVersion.available)", target)
	eventually(ctx, func(g Gomega) {
		cp, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cp.Status.ControlPlaneVersion.Available).To(ContainElement(target),
			"status.controlPlaneVersion.available of %s (the minors IBM's upgrade path lists for a %s control plane; "+
				"VersionUpToDate: %v)", cp.Name, cp.Status.ControlPlaneVersion.Current,
			conditions.Get(cp, controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition))
	}, l.intervals("wait-contract")).Should(Succeed())
}

// expectWorkersOnMinor checks that one pool has followed the control plane: WorkersUpToDate is True for the pool's
// current generation, no worker disruption is in flight, and each of its replicas Nodes runs a kubelet of the target
// minor.
// The messages name the pool, because the upgrade checks both pools in one wait.
//
// Parameters:
//   - ctx bounds the requests.
//   - g is the Gomega of the enclosing Eventually.
//   - c is a management cluster client with managedScheme.
//   - workload is a workload cluster client.
//   - key names the IBMCloudManagedMachinePool.
//   - replicas is the pool's size.
//   - target is the control plane's minor, for example "1.36".
func expectWorkersOnMinor(ctx context.Context, g Gomega, c, workload client.Client, key client.ObjectKey, replicas int,
	target string) {
	pool, err := getPool(ctx, c, key)
	g.Expect(err).NotTo(HaveOccurred())
	upToDate := currentCondition(pool, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	g.Expect(upToDate).NotTo(BeNil(), "pool %s condition %s for generation %d", pool.Name,
		infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, pool.Generation)
	g.Expect(upToDate.Status).To(Equal(metav1.ConditionTrue), "pool %s condition %s: %s %s", pool.Name,
		infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition, upToDate.Reason, upToDate.Message)
	g.Expect(pool.Status.Disruption.Operation).To(BeEmpty(), "pool %s status.disruption.operation", pool.Name)
	nodes, err := poolNodes(ctx, workload, pool.Spec.PoolName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(nodes).To(HaveLen(replicas), "Nodes of IBM pool %s", pool.Spec.PoolName)
	for i := range nodes {
		minor, err := managedtools.KubeletMinor(nodes[i].Status.NodeInfo.KubeletVersion)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(minor).To(Equal(target), "kubelet of Node %s of IBM pool %s", nodes[i].Name, pool.Spec.PoolName)
	}
}

// rolloutAfterWithBlockedDrain sets spec.rollout.after on the added pool, which the Manual policy has kept a minor behind
// the control plane since the upgrade (in the whole lane; the pools part of the split mode runs no upgrade, so there
// its workers already run the control plane's minor), while a PodDisruptionBudget allows no disruption on any worker:
// CAPIBM must report DrainBlocked and replace nothing; once the budget is relaxed, every worker of the added pool whose
// Node is older than rollout.after is replaced, drained, onto the control plane's minor through the default strategy's
// surge cycle (IBM grows every zone by one worker, the step checks the grown providerIDList and
// status.disruption.operation Surge during the blocked drain, then the old workers go by name and the pool is resized
// back): the Manual policy's way to take a minor. The step reads the minor the control plane reports
// (controlPlaneMinorNow) and checks it against the lane's: IKS_VERSION_UPGRADE_TO once the upgrade step has run,
// IKS_VERSION otherwise. The initial pool's worker in each zone keeps the zone's ALB replica running meanwhile. Each of
// the added pool's 3 workers holds a pinned probe pod, so every replacement must show its drain as an eviction through
// the Eviction API. The pinned pod of the first worker goes while the blocker still holds that drain: a drain evicts
// every pod no budget protects at once and waits only for the refused ones, and the step's blocked-drain check is about
// the worker's replacement, not about its pods. Each of the initial pool's 3 workers holds a pinned probe pod as well,
// which must stay untouched:
// rollout.after on one pool must neither drain nor replace a worker of the other.
func (l *managedLane) rolloutAfterWithBlockedDrain(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	// One blocker pod per worker of the cluster (its required anti-affinity places one on each), so that each of the
	// added pool's workers holds one: both pools have settled at their sizes, and they hold every worker of the cluster.
	var blockers int32
	for _, pool := range iksRollingPools {
		waitForPoolNodes(ctx, workload, pool.name, int(pool.replicas), l.intervals("wait-contract")...)
		blockers += pool.replicas
	}
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	applyProbeManifest(ctx, workloadProxy, "pdb-blocker.yaml", map[string]string{
		"PROBE_NAMESPACE":  probeNamespace,
		"PROBE_LABEL":      probeLabel,
		"PROBE_IMAGE":      e2eConfig.GetVariableOrEmpty(varProbeImage),
		"BLOCKER_REPLICAS": fmt.Sprint(blockers),
	})
	waitForProbeHealthy(ctx, workload, "blocker", blockers, l.intervals("wait-probe")...)
	waitForProbeHealthy(ctx, workload, "spread", probeReplicas, l.intervals("wait-probe")...)
	pins := l.pinProbePods(ctx, workloadProxy, workload, iksRollingPools...)

	controlPlaneMinor := l.controlPlaneMinorNow(ctx, c)
	pool, err := getPool(ctx, c, l.poolKey(extraPoolName))
	Expect(err).NotTo(HaveOccurred())
	before := slices.Clone(pool.Spec.ProviderIDList)
	// The pool keeps the default strategy (maxSurge 1 per zone, maxUnavailable 0), which status.rollout publishes before
	// anything is due, so that the owner can read the extra quota a rollout needs.
	Expect(pool.Status.Rollout.MaxSurgePerZone).To(HaveValue(Equal(int32(1))), "status.rollout.maxSurgePerZone")
	Expect(pool.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(0))), "status.rollout.maxUnavailable")
	recycle := l.rolloutExpectation(ctx, c, extraPoolName, extraPoolReplicas)
	sizes := startPoolSizeSampler(ctx, l.ibm.service, workload, l.clusterID(ctx, c), l.ibm.resourceGroupID, extraPoolName)
	probe := startDisruptionProbe(ctx, workload)
	after := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	Byf("Setting rollout.after of pool %s to %s", extraPoolName, after.Format(time.RFC3339))
	patch := client.MergeFrom(pool.DeepCopy())
	pool.Spec.Rollout.After = after
	Expect(c.Patch(ctx, pool, patch)).To(Succeed())

	drainBlocked := func(g Gomega) {
		current, err := getPool(ctx, c, l.poolKey(extraPoolName))
		g.Expect(err).NotTo(HaveOccurred())
		draining := conditions.Get(current, infrav1.IBMCloudManagedMachinePoolDrainingCondition)
		g.Expect(draining).NotTo(BeNil(), "condition %s", infrav1.IBMCloudManagedMachinePoolDrainingCondition)
		g.Expect(draining.Reason).To(Equal(infrav1.IBMCloudManagedMachinePoolDrainingDrainBlockedReason), "Draining: %s", draining.Message)
		// A surge cycle: IBM grew every zone by one worker before the drain, and no old worker went while it is blocked.
		g.Expect(current.Status.Disruption.Operation).To(Equal(infrav1.WorkerDisruptionOperationSurge), "status.disruption.operation")
		g.Expect(current.Spec.ProviderIDList).To(ContainElements(before), "a worker was removed while its drain was blocked")
		g.Expect(current.Spec.ProviderIDList).To(HaveLen(len(before)+iksZones), "one surge worker per zone during the cycle")
	}
	eventually(ctx, drainBlocked, l.intervals("wait-drain-blocked")).Should(Succeed())
	Consistently(ctx, drainBlocked, blockedDrainHold, 20*time.Second).Should(Succeed())

	Byf("Relaxing PodDisruptionBudget blocker to allow one disruption")
	relaxBlocker(ctx, workload, blockers-1)
	eventually(ctx, func(g Gomega) {
		current, err := getPool(ctx, c, l.poolKey(extraPoolName))
		g.Expect(err).NotTo(HaveOccurred())
		expectConditionTrue(g, current, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
		g.Expect(current.Status.Disruption.Operation).To(BeEmpty())
		g.Expect(current.Spec.ProviderIDList).To(HaveLen(len(before)))
		for _, id := range before {
			g.Expect(current.Spec.ProviderIDList).NotTo(ContainElement(id), "worker %s was not replaced", id)
		}
		replaced, err := poolNodes(ctx, workload, extraPoolName)
		g.Expect(err).NotTo(HaveOccurred())
		for i := range replaced {
			g.Expect(replaced[i].CreationTimestamp.Before(&after)).To(BeFalse(), "Node %s predates rollout.after", replaced[i].Name)
			minor, err := managedtools.KubeletMinor(replaced[i].Status.NodeInfo.KubeletVersion)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(minor).To(Equal(controlPlaneMinor),
				"kubelet of Node %s: rollout.after brings the Manual pool onto the control plane's minor", replaced[i].Name)
		}
	}, l.intervals("wait-worker-rollout")).Should(Succeed())
	sizes.stopAndExpect("rollout.after recycle", recycle)
	probe.stopAndExpectDrained(ctx, workload, "rollout.after recycle with a blocking PodDisruptionBudget", pins,
		int(extraPoolReplicas))
	deleteBlocker(ctx, workload, l.intervals("wait-probe")...)
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)
}

// rolloutPool is the pool the rollout steps recycle: the initial pool while it still has its 6 workers, 2 per zone, and
// is the cluster's only pool (managedtools.StepRolloutSurge and the steps after it). Each zone keeps a second worker for
// IBM's Ingress ALB replica while one is drained, and the 6 workers make a rollout of two surge cycles.
var rolloutPool = rollingPool{name: initialPoolName, replicas: int32(iksWorkerMachineCount)}

// prepareRollout gets the rollout pool ready for a recycle: its 6 Nodes and every zone drainable, the spread probe
// healthy (deployProbe applies it again unchanged where an earlier step started it), and a probe pod pinned to each of
// its workers, which the recycle must evict through the Eviction API. It returns the pins and the pool's workers.
//
// Parameters:
//   - ctx bounds the requests and the waits.
//   - c is a management cluster client with managedScheme.
//   - workloadProxy and workload are the workload cluster's proxy and client.
func (l *managedLane) prepareRollout(ctx context.Context, c client.Client, workloadProxy framework.ClusterProxy,
	workload client.Client) ([]managedtools.PinnedPod, *infrav1.IBMCloudManagedMachinePool, []string) {
	waitForPoolNodes(ctx, workload, rolloutPool.name, int(rolloutPool.replicas), l.intervals("wait-contract")...)
	waitForDrainableZones(ctx, workload, l.intervals("wait-contract")...)
	l.deployProbe(ctx, workloadProxy, workload)
	pins := l.pinProbePods(ctx, workloadProxy, workload, rolloutPool)
	pool, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
	Expect(err).NotTo(HaveOccurred())
	workers := make([]string, 0, len(pool.Spec.ProviderIDList))
	for _, providerID := range pool.Spec.ProviderIDList {
		id, err := managedtools.WorkerIDOfProviderID(providerID)
		Expect(err).NotTo(HaveOccurred())
		workers = append(workers, id)
	}
	Expect(workers).To(HaveLen(int(rolloutPool.replicas)), "spec.providerIDList of pool %s", rolloutPool.name)
	return pins, pool, workers
}

// expectRecycled checks, in an Eventually, that a recycle of the rollout pool after rollout.after is over: WorkersUpToDate
// True, nothing in flight, the pool at its size with none of the workers it had before, and every Node newer than
// rollout.after and on the control plane's minor (update=true and a surge worker both land there).
//
// Parameters:
//   - ctx bounds the requests.
//   - g is the Gomega of the enclosing Eventually.
//   - c is a management cluster client with managedScheme.
//   - workload is the workload cluster's client.
//   - before is the pool's spec.providerIDList before the recycle.
//   - after is the pool's spec.rollout.after.
//   - minor is the control plane's minor (controlPlaneMinorNow).
func (l *managedLane) expectRecycled(ctx context.Context, g Gomega, c, workload client.Client, before []string, after metav1.Time,
	minor string) {
	current, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
	g.Expect(err).NotTo(HaveOccurred())
	expectConditionTrue(g, current, infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition)
	g.Expect(current.Status.Disruption.Operation).To(BeEmpty(), "status.disruption.operation")
	g.Expect(current.Spec.ProviderIDList).To(HaveLen(len(before)))
	for _, id := range before {
		g.Expect(current.Spec.ProviderIDList).NotTo(ContainElement(id), "worker %s was not replaced", id)
	}
	replaced, err := poolNodes(ctx, workload, rolloutPool.name)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(replaced).To(HaveLen(len(before)), "Nodes of pool %s", rolloutPool.name)
	for i := range replaced {
		g.Expect(replaced[i].CreationTimestamp.Before(&after)).To(BeFalse(), "Node %s predates rollout.after", replaced[i].Name)
		nodeMinor, err := managedtools.KubeletMinor(replaced[i].Status.NodeInfo.KubeletVersion)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(nodeMinor).To(Equal(minor), "kubelet of Node %s: the new workers run the control plane's minor", replaced[i].Name)
	}
}

// expectRolloutCounts checks, in an Eventually, status.rollout's counts of the rollout pool once a rollout of it has
// ended: no due worker and no surge worker, and the due workers the rollout's surge cycles removed and the cycles that
// removed them, which CAPIBM keeps from the end of a rollout until the next one begins (status.rollout.removedWorkers
// and completedCycles). They are read against IBM's real timing here, which the controller tests only fake.
//
// Parameters:
//   - ctx bounds the request.
//   - g is the Gomega of the enclosing Eventually.
//   - c is a management cluster client with managedScheme.
//   - removed is the due workers the rollout's surge cycles removed; cycles the cycles that removed them.
func (l *managedLane) expectRolloutCounts(ctx context.Context, g Gomega, c client.Client, removed, cycles int32) {
	current, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
	g.Expect(err).NotTo(HaveOccurred())
	counts := current.Status.Rollout
	g.Expect(counts.DueWorkers).To(HaveValue(BeZero()), "status.rollout.dueWorkers of pool %s", rolloutPool.name)
	g.Expect(counts.SurgeWorkers).To(HaveValue(BeZero()), "status.rollout.surgeWorkers of pool %s", rolloutPool.name)
	g.Expect(counts.RemovedWorkers).To(HaveValue(Equal(removed)), "status.rollout.removedWorkers of pool %s", rolloutPool.name)
	g.Expect(counts.CompletedCycles).To(HaveValue(Equal(cycles)), "status.rollout.completedCycles of pool %s", rolloutPool.name)
}

// setRollout sets the rollout pool's spec.rollout: the strategy (the zero value is the default, maxSurge 1 per zone and
// maxUnavailable 0) and rollout.after, with a merge patch of the pool.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
//   - strategy is spec.rollout.strategy.
//   - after is spec.rollout.after; the zero time leaves it as it is.
func (l *managedLane) setRollout(ctx context.Context, c client.Client, strategy infrav1.PoolRolloutStrategy, after metav1.Time) {
	pool, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
	Expect(err).NotTo(HaveOccurred())
	patch := client.MergeFrom(pool.DeepCopy())
	pool.Spec.Rollout.Strategy = strategy
	if !after.IsZero() {
		pool.Spec.Rollout.After = after
	}
	Expect(c.Patch(ctx, pool, patch)).To(Succeed())
}

// rolloutSurge recycles the rollout pool (the initial pool, 2 workers per zone) after spec.rollout.after with the default
// strategy, maxSurge 1 per zone and maxUnavailable 0, which status.rollout publishes on the idle pool before anything is
// due. Every worker is due, 2 per zone, so the rollout takes two surge cycles: in each, IBM grows every zone from 2 to 3
// workers, CAPIBM waits until the new workers are Ready, drains one old worker per zone through the Eviction API and
// removes it by name, and resizes the pool back to 2. The step proves what the surge path promises over a whole
// rollout: the pool size samples (IBM's size per zone only 2 or 3, ending at 2, no zone below 2 live workers, and never
// fewer Ready and schedulable Nodes than the 6 desired: managedtools.CheckPoolSizeSamples), exactly two cycles, each
// numbered in its SurgeCompleted event and the last leaving no due worker (managedtools.SurgeCycles), status.rollout's
// counts of the rollout once it has ended (no due worker, 6 removed in 2 cycles: expectRolloutCounts), a
// WorkerRemoveRequested event by name for every old worker (RolloutRequested) and no in-place replace, every old worker
// replaced by a Node newer than rollout.after on the control plane's minor, and the pinned probe pod of every old worker
// evicted through the Eviction API.
func (l *managedLane) rolloutSurge(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	pins, pool, workers := l.prepareRollout(ctx, c, workloadProxy, workload)
	Expect(pool.Status.Rollout.MaxSurgePerZone).To(HaveValue(Equal(int32(1))), "status.rollout.maxSurgePerZone of the idle pool")
	Expect(pool.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(0))), "status.rollout.maxUnavailable of the idle pool")
	minor := l.controlPlaneMinorNow(ctx, c)
	before := slices.Clone(pool.Spec.ProviderIDList)
	surge := l.rolloutExpectation(ctx, c, rolloutPool.name, rolloutPool.replicas)
	sizes := startPoolSizeSampler(ctx, l.ibm.service, workload, l.clusterID(ctx, c), l.ibm.resourceGroupID, rolloutPool.name)
	probe := startDisruptionProbe(ctx, workload)
	events := l.watchEvents(ctx)
	after := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	Byf("Setting rollout.after of pool %s to %s with the default strategy", rolloutPool.name, after.Format(time.RFC3339))
	l.setRollout(ctx, c, infrav1.PoolRolloutStrategy{}, after)

	eventually(ctx, func(g Gomega) {
		l.expectRecycled(ctx, g, c, workload, before, after, minor)
		l.expectRolloutCounts(ctx, g, c, rolloutPool.replicas, 2)
	}, l.intervals("wait-worker-rollout")).Should(Succeed())
	requests := managedtools.ReplaceRequests{}
	cycles := managedtools.NewSurgeCycles(rolloutPool.name)
	// The wait ended on the status of the reconcile that also sends the last cycle's SurgeCompleted.
	expectRecordedEvents(ctx, events, func(g Gomega) {
		recordRolloutEvents(events, requests, workers, cycles)
		g.Expect(requests.Check(workers, "by name for the rolling update (RolloutRequested)")).To(Succeed(),
			"CAPIBM removed every old worker of pool %s by name, never in place", rolloutPool.name)
		g.Expect(cycles.Check(2)).To(Succeed(), "the surge cycles of pool %s", rolloutPool.name)
	})
	sizes.stopAndExpect("surge recycle of the initial pool", surge)
	probe.stopAndExpectDrained(ctx, workload, "surge recycle of the initial pool", pins, int(rolloutPool.replicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)
}

// rolloutInPlace recycles the rollout pool once more, now with the in-place strategy (maxSurge 0, maxUnavailable 1), the
// alternative to the default surge that every SurgeRefused message names and the only one for a pool without quota for
// a surge: spec.rollout.after set to now makes every worker of the pool due, and CAPIBM replaces them one at a time
// with replaceWorker and update=true. The step proves what only the in-place path does: a WorkerReplaceRequested event
// with update=true for each of the pool's 6 workers (RolloutRequested), IBM's pool never above its size and never more
// than one worker short, so never fewer than 5 Ready and schedulable Nodes (the pool size samples,
// managedtools.CheckPoolSizeSamples with surge 0 and maxUnavailable 1), every old worker replaced, drained through the
// Eviction API (the pinned probe pods), and every replacement on the control plane's minor (update=true always lands
// there). The other worker of each zone keeps the zone's Ingress ALB replica meanwhile. The step sets the strategy back
// to the default at its end, so that the steps after it run the lane's default.
func (l *managedLane) rolloutInPlace(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	pins, pool, workers := l.prepareRollout(ctx, c, workloadProxy, workload)
	minor := l.controlPlaneMinorNow(ctx, c)
	before := slices.Clone(pool.Spec.ProviderIDList)
	inPlace := l.rolloutExpectation(ctx, c, rolloutPool.name, rolloutPool.replicas)
	inPlace.Surge, inPlace.MaxUnavailable = 0, 1
	sizes := startPoolSizeSampler(ctx, l.ibm.service, workload, l.clusterID(ctx, c), l.ibm.resourceGroupID, rolloutPool.name)
	probe := startDisruptionProbe(ctx, workload)
	events := l.watchEvents(ctx)
	after := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	Byf("Setting the in-place strategy (maxSurge 0, maxUnavailable 1) and rollout.after %s on pool %s",
		after.Format(time.RFC3339), rolloutPool.name)
	zero, one := intstr.FromInt32(0), intstr.FromInt32(1)
	l.setRollout(ctx, c, infrav1.PoolRolloutStrategy{RollingUpdate: infrav1.PoolRolloutStrategyRollingUpdate{
		MaxSurge: &zero, MaxUnavailable: &one}}, after)

	eventually(ctx, func(g Gomega) {
		current, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
		g.Expect(err).NotTo(HaveOccurred())
		// That the pool never grew is the samples' to prove (an Eventually poll that fails only retries).
		g.Expect(current.Status.Rollout.MaxSurgePerZone).To(HaveValue(BeZero()), "status.rollout.maxSurgePerZone")
		l.expectRecycled(ctx, g, c, workload, before, after, minor)
		// The in-place rollout began after the surge rollout had ended, so it restarted the counts, and it counts no surge
		// cycle.
		l.expectRolloutCounts(ctx, g, c, 0, 0)
	}, l.intervals("wait-worker-rollout")).Should(Succeed())
	requests := managedtools.ReplaceRequests{}
	recordReplaceRequests(events, requests, workers)
	Expect(requests.Check(workers, "with update=true (RolloutRequested)")).To(Succeed(),
		"CAPIBM replaced every worker of pool %s in place with IBM's update, one WorkerReplaceRequested event each (%s)",
		rolloutPool.name, events.WatchErrorsText())
	sizes.stopAndExpect("in-place recycle of the initial pool", inPlace)
	probe.stopAndExpectDrained(ctx, workload, "in-place recycle of the initial pool", pins, int(rolloutPool.replicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)

	Byf("Setting pool %s back to the default strategy", rolloutPool.name)
	l.setRollout(ctx, c, infrav1.PoolRolloutStrategy{}, metav1.Time{})
}

// rolloutInPlaceTwo recycles the rollout pool once more in place, now with maxUnavailable 2 (maxSurge 0): spec.rollout.after
// set to now makes every worker of the pool due, and CAPIBM replaces them in batches of two (PickReplacementBatch), one
// worker of each of two zones at once, with one replaceWorker and update=true each; IBM takes two concurrent
// replaceWorker calls on one pool (observed on IBM Cloud 2026-11-29, ConcurrentReplacesAllowed). The step proves what
// only the batch does: every batch status.disruption names (Replace, its workers' zones from IBM's listing) takes
// workers of different zones, and at least one takes two workers; a WorkerReplaceRequested event with update=true for
// each of the pool's 6 workers (RolloutRequested); IBM's pool never above its size and never more than two workers
// short, so never fewer than 4 Ready and schedulable Nodes (the pool size samples with surge 0 and maxUnavailable 2);
// every old worker replaced on the control plane's minor and drained through the Eviction API (the pinned probe pods).
// The pool is the cluster's only pool here, and each zone's Ingress ALB runs one replica on each of its 2 workers behind
// a PodDisruptionBudget that keeps one available (drainWorkersPerZone), so a batch of both workers of one zone would stay
// DrainBlocked: the lane sets no nodeDrainTimeoutSeconds. With 3 zones and maxUnavailable 2 no batch needs two workers of
// one zone (the batches take zones 1 and 2, then 1 and 3, then 2 and 3). The step sets the strategy back to the default
// at its end.
func (l *managedLane) rolloutInPlaceTwo(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	workloadProxy, workload := l.workload(ctx)
	pins, pool, workers := l.prepareRollout(ctx, c, workloadProxy, workload)
	minor := l.controlPlaneMinorNow(ctx, c)
	before := slices.Clone(pool.Spec.ProviderIDList)
	clusterID := l.clusterID(ctx, c)
	inPlace := l.rolloutExpectation(ctx, c, rolloutPool.name, rolloutPool.replicas)
	inPlace.Surge, inPlace.MaxUnavailable = 0, 2
	sizes := startPoolSizeSampler(ctx, l.ibm.service, workload, clusterID, l.ibm.resourceGroupID, rolloutPool.name)
	probe := startDisruptionProbe(ctx, workload)
	// The in-place step just before this one replaced the pool's 6 workers minutes earlier, so this step's replaces are
	// the 7th to 12th WorkerReplaceRequested messages about the pool, each less than 10 minutes after the one before:
	// the event recorder writes the 10th to 12th into a combined event, each overwriting the one before, a batch's two
	// replaces less than a second apart. A listing missed the 11th in the lane's runs on IBM Cloud of 2026-12-04; the
	// watch records each (managedtools.EventRecord).
	events := l.watchEvents(ctx)
	after := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	Byf("Setting the in-place strategy (maxSurge 0, maxUnavailable 2) and rollout.after %s on pool %s",
		after.Format(time.RFC3339), rolloutPool.name)
	zero, two := intstr.FromInt32(0), intstr.FromInt32(2)
	l.setRollout(ctx, c, infrav1.PoolRolloutStrategy{RollingUpdate: infrav1.PoolRolloutStrategyRollingUpdate{
		MaxSurge: &zero, MaxUnavailable: &two}}, after)

	// batches are the zones of every in-place batch seen, by its workers (sorted, comma-separated).
	batches := map[string][]string{}
	eventually(ctx, func(g Gomega) {
		current, err := getPool(ctx, c, l.poolKey(rolloutPool.name))
		g.Expect(err).NotTo(HaveOccurred())
		if disruption := current.Status.Disruption; disruption.Operation == infrav1.WorkerDisruptionOperationReplace &&
			len(disruption.WorkerIDs) > 0 {
			// A batch in flight: its workers' zones, from IBM's listing (deleted workers included), once per batch.
			ids := slices.Sorted(slices.Values(disruption.WorkerIDs))
			if key := strings.Join(ids, ","); batches[key] == nil {
				batches[key] = l.workerZones(ctx, g, clusterID, ids)
				if zones := batches[key]; len(slices.Compact(slices.Sorted(slices.Values(zones)))) < len(zones) {
					// Fail at once: the drain of such a batch would stay DrainBlocked until the step's timeout.
					StopTrying(fmt.Sprintf("the batch of workers %s of pool %s takes two workers of one zone (%v), whose drain "+
						"IBM's Ingress ALB budget blocks; with 3 zones and maxUnavailable 2 no batch needs that", key, rolloutPool.name,
						zones)).Now()
				}
			}
		}
		g.Expect(current.Status.Rollout.MaxSurgePerZone).To(HaveValue(BeZero()), "status.rollout.maxSurgePerZone")
		g.Expect(current.Status.Rollout.MaxUnavailable).To(HaveValue(Equal(int32(2))), "status.rollout.maxUnavailable")
		l.expectRecycled(ctx, g, c, workload, before, after, minor)
		// The rollout began after the previous one had ended, so it restarted the counts, and it counts no surge cycle.
		l.expectRolloutCounts(ctx, g, c, 0, 0)
	}, l.intervals("wait-worker-rollout")).Should(Succeed())
	requests := managedtools.ReplaceRequests{}
	recordReplaceRequests(events, requests, workers)
	Byf("In-place batches of pool %s by their workers' zones: %v", rolloutPool.name, batches)
	twoWorkers := 0
	for ids, zones := range batches {
		if len(zones) == 2 {
			twoWorkers++
		}
		Expect(slices.Compact(slices.Sorted(slices.Values(zones)))).To(HaveLen(len(zones)), "the batch of workers %s of pool "+
			"%s takes workers of different zones (%v): with 3 zones and maxUnavailable 2 no batch needs two workers of one zone, "+
			"whose drain IBM's Ingress ALB budget would block", ids, rolloutPool.name, zones)
	}
	Expect(twoWorkers).To(BeNumerically(">=", 1), "status.disruption of pool %s named a batch of two workers at least once",
		rolloutPool.name)
	Expect(requests.Check(workers, "with update=true (RolloutRequested)")).To(Succeed(),
		"CAPIBM replaced every worker of pool %s in place with IBM's update, one WorkerReplaceRequested event each (%s)",
		rolloutPool.name, events.WatchErrorsText())
	sizes.stopAndExpect("in-place recycle of the initial pool, two at a time", inPlace)
	probe.stopAndExpectDrained(ctx, workload, "in-place recycle of the initial pool, two at a time", pins, int(rolloutPool.replicas))
	deletePinnedPods(ctx, workload, l.intervals("wait-probe")...)

	Byf("Setting pool %s back to the default strategy", rolloutPool.name)
	l.setRollout(ctx, c, infrav1.PoolRolloutStrategy{}, metav1.Time{})
}

// workerZones returns the zones of the workers ids as IBM lists them (showDeleted, so a worker IBM already deleted is
// found too), in the order of ids. It fails g when IBM does not list one of them.
//
// Parameters:
//   - ctx bounds the request.
//   - g is the Gomega of the enclosing Eventually.
//   - clusterID is the IBM cluster.
//   - ids are the worker IDs.
func (l *managedLane) workerZones(ctx context.Context, g Gomega, clusterID string, ids []string) []string {
	listed, err := l.ibm.service.ListWorkers(ctx, clusterID, l.ibm.resourceGroupID)
	g.Expect(err).NotTo(HaveOccurred())
	zones := make([]string, 0, len(ids))
	for _, id := range ids {
		i := slices.IndexFunc(listed, func(w kubernetesservice.Worker) bool { return w.ID == id })
		g.Expect(i).NotTo(BeNumerically("<", 0), "IBM lists worker %s", id)
		zones = append(zones, listed[i].Zone)
	}
	return zones
}

// watchEvents starts recording the events of the lane's namespace on the management cluster that owns the cluster now
// (managedtools.WatchEvents) and returns the record. A step starts it before the action whose events it checks: the
// record then holds every message an event held from that point on, also one that the event recorder overwrote in a
// combined event a moment later and one older than the hour the management cluster keeps an event, which listings of
// the events miss. The watch ends with ctx, the step's context.
//
// Parameters:
//   - ctx bounds the watch (the step's context).
func (l *managedLane) watchEvents(ctx context.Context) *managedtools.EventRecord {
	events := managedtools.NewEventRecord()
	stop, err := managedtools.WatchEvents(ctx, l.mgmt.GetClientSet(), l.namespace.Name, events, eventWatchSyncTimeout)
	Expect(err).NotTo(HaveOccurred(), "watching the events of namespace %s", l.namespace.Name)
	DeferCleanup(stop)
	return events
}

// expectRecordedEvents runs check, a step's checks of its event record, until they pass, for at most eventRecordSettle
// (and never past the step's context), and fails the step with the record's watch errors otherwise. A step whose wait
// ends on a status that CAPIBM writes in the same reconcile as an event it checks (a rollout's last SurgeCompleted)
// reads the record this way, because the event can reach the API server, and so the watch, a moment after the status;
// reading the record once right after the wait would fail a correct rollout then. check may record the messages again
// on every call: the records it fills take each message once (ReplaceRequests.Record, SurgeCycles.Record).
//
// Parameters:
//   - ctx bounds the reading (the step's context).
//   - events is the step's event record (managedLane.watchEvents).
//   - check records the messages it needs from events and checks them with g.
func expectRecordedEvents(ctx context.Context, events *managedtools.EventRecord, check func(g Gomega)) {
	Eventually(ctx, check).WithTimeout(eventRecordSettle).WithPolling(eventRecordSettlePoll).Should(Succeed(),
		func() string { return "the step's checks of its events (" + events.WatchErrorsText() + ")" })
}

// recordRolloutEvents records, from the step's event record, the removals and replaces of workers (ReplaceRequests)
// and the surge cycles of each pool given (SurgeCycles, each keeping only its own pool's events). Recording the same
// messages again adds nothing, so a step may call it on every poll (expectRecordedEvents).
//
// Parameters:
//   - events is the step's event record (managedLane.watchEvents).
//   - requests is the record of the removals and replaces the step checks.
//   - workers are the IBM worker IDs the step expects to be replaced.
//   - cycles are the records of the surge cycles the step checks, one per pool.
func recordRolloutEvents(events *managedtools.EventRecord, requests managedtools.ReplaceRequests, workers []string,
	cycles ...*managedtools.SurgeCycles) {
	recordReplaceRequests(events, requests, workers)
	for _, entry := range events.Entries() {
		if entry.Reason == managed.EventSurgeRequested || entry.Reason == managed.EventSurgeCompleted {
			for _, pool := range cycles {
				pool.Record(entry.Reason, entry.Message)
			}
		}
	}
}

// recordReplaceRequests records, from the step's event record, each WorkerReplaceRequested and WorkerRemoveRequested
// message that names one of workers (managedtools ReplaceRequests.Record).
//
// Parameters:
//   - events is the step's event record (managedLane.watchEvents).
//   - requests is the record the step keeps.
//   - workers are the IBM worker IDs the step expects to be replaced.
func recordReplaceRequests(events *managedtools.EventRecord, requests managedtools.ReplaceRequests, workers []string) {
	requests.Record(events.Messages(managed.EventWorkerReplaceRequested, managed.EventWorkerRemoveRequested), workers)
}

// rolloutExpectation returns what a rollout of the lane's pool poolName must keep (managedtools.CheckPoolSizeSamples):
// the pool's zones, its size per zone (replicas over the zones), and the strategy status.rollout resolves for it before
// the rollout starts. Every worker of the lane's pools is due in their rollouts, so a cycle adds maxSurgePerZone
// workers per zone, at most the zone's due workers (its size).
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
//   - poolName is the pool's IBM name (spec.poolName).
//   - replicas is the pool's MachinePool replicas.
func (l *managedLane) rolloutExpectation(ctx context.Context, c client.Client, poolName string, replicas int32) managedtools.PoolSizeExpectation {
	pool, err := getPool(ctx, c, l.poolKey(poolName))
	Expect(err).NotTo(HaveOccurred())
	zones := make([]string, 0, len(pool.Spec.Zones))
	for _, z := range pool.Spec.Zones {
		zones = append(zones, z.Name)
	}
	Expect(zones).NotTo(BeEmpty(), "spec.zones of pool %s", poolName)
	base := int64(replicas) / int64(len(zones))
	return managedtools.PoolSizeExpectation{Zones: zones, Base: base,
		Surge:          min(int64(ptr.Deref(pool.Status.Rollout.MaxSurgePerZone, 0)), base),
		MaxUnavailable: int64(ptr.Deref(pool.Status.Rollout.MaxUnavailable, 0))}
}

// clusterID returns the IBM cluster ID the control plane reports.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
func (l *managedLane) clusterID(ctx context.Context, c client.Client) string {
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	Expect(cp.Status.ClusterID).NotTo(BeEmpty(), "status.clusterID of control plane %s", cp.Name)
	return cp.Status.ClusterID
}

// controlPlaneMinorNow returns the minor that the control plane reports (status.controlPlaneVersion.current) and checks
// it against the lane's: IKS_VERSION_UPGRADE_TO once the upgrade step has run (controlPlaneUpgraded), IKS_VERSION
// otherwise, as in the pools part of the split mode, which runs no upgrade. A step that checks the minor a replacement
// lands on (update=true lands on the control plane's minor) takes it from here, so that it holds in the whole lane and
// in every part.
//
// Parameters:
//   - ctx bounds the request.
//   - c is a management cluster client with managedScheme.
func (l *managedLane) controlPlaneMinorNow(ctx context.Context, c client.Client) string {
	want := e2eConfig.GetVariableOrEmpty(varIKSVersion)
	if l.controlPlaneUpgraded {
		want = e2eConfig.GetVariableOrEmpty(varIKSUpgradeTo)
	}
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	minor, err := managedtools.IBMVersionMinor(cp.Status.ControlPlaneVersion.Current)
	Expect(err).NotTo(HaveOccurred(), "status.controlPlaneVersion.current %q of %s", cp.Status.ControlPlaneVersion.Current, cp.Name)
	Expect(minor).To(Equal(want), "the control plane's minor (status.controlPlaneVersion.current %s; the upgrade step ran: %t)",
		cp.Status.ControlPlaneVersion.Current, l.controlPlaneUpgraded)
	return minor
}

// move moves the cluster to a second kind management cluster with clusterctl and checks that CAPIBM there re-adopts
// it without any IBM write: the same IBM cluster ID and control plane minor, the same IBM pools, the same workers both
// in CAPIBM's providerIDList and in IBM's own worker list, no create event, and still exactly one IBM cluster with the
// name (the target binds through the ownership proof with the moved kubeconfig). A single match right after the
// re-adoption would prove little: the move drops status, so the target holds every worker removal for
// DisruptionSettleDelay after its first reconcile, and a replacement it decided on would start only after the match.
// The step therefore keeps checking for moveHold that the facts stay, that no pool starts a worker disruption and
// that none reports Draining, and reads the facts once more when the hold is over. Each reading of the facts lists the
// IBM cluster's workers with one request, which CAPIBM's client never retries: the readings before and after the hold
// wait until IBM answers, and the hold polls again on an IBM answer that may pass instead of failing on it.
func (l *managedLane) move(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	Expect(l.input.MoveTargetIdentity).NotTo(BeNil(), "the %s lane has no move target identity", l.input.Lane)
	before := readOwnershipFacts(ctx, managedClient(l.mgmt), l.ibm.service, l.cluster(), "IBM facts before the move",
		l.intervals("wait-contract"))

	l.createMoveTarget(ctx)
	// A move renders no template, so the target fixture's variables have no use here; it only prepares credentials.
	_, err := l.input.MoveTargetIdentity.Setup(ctx, l.moveTargetProxy, l.namespace.Name)
	Expect(err).NotTo(HaveOccurred(), "setting up the target identity fixture %T", l.input.MoveTargetIdentity)
	source := l.mgmt
	clusterctl.Move(ctx, clusterctl.MoveInput{
		LogFolder:            filepath.Join(artifactFolder, "clusters", l.moveTargetProxy.GetName()),
		ClusterctlConfigPath: clusterctlConfigPath,
		FromKubeconfigPath:   source.GetKubeconfigPath(),
		ToKubeconfigPath:     l.moveTargetProxy.GetKubeconfigPath(),
		Namespace:            l.namespace.Name,
	})
	// The CAPI objects live on the target from here on. Switch before anything else can fail, so that the cleanups
	// delete the Cluster through CAPI where it is and tear down the target's fixture, even when the source fixture's
	// Teardown below fails (a fixture other than ControllerIdentityFixture may).
	l.mgmt, l.moved = l.moveTargetProxy, true
	Expect(l.input.Identity.Teardown(ctx, source)).To(Succeed(), "tearing down the source identity fixture")

	c := managedClient(l.mgmt)
	waitForControlPlaneAvailable(ctx, c, l.cluster(), l.intervals("wait-move")...)
	eventually(ctx, func(g Gomega) {
		cp, err := getControlPlane(ctx, c, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		expectConditionTrue(g, cp, controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCondition)
		after, err := collectOwnershipFacts(ctx, c, l.ibm.service, l.cluster())
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(after).To(Equal(before), "IBM facts after the move")
	}, l.intervals("wait-move")).Should(Succeed())
	Byf("Checking for %s that CAPIBM on the move target starts no worker disruption and the IBM facts stay", moveHold)
	// Consistently fails on the first poll that fails, so a poll whose worker listing IBM did not answer (a 5xx, a 429,
	// a timeout: what CAPIBM's controllers requeue on) passes on the pools' state alone and leaves the facts to the
	// next poll; IBM's final answers still fail it. Gomega's TryAgainAfter would not do here: a Consistently whose
	// timeout comes while it waits to retry fails, so an IBM error on the last poll would still fail the hold, and
	// Gomega v1.42.1 panics while it renders that failure after polls that passed. The reading after the hold makes
	// sure that IBM's worker list has the last word.
	Consistently(ctx, func(g Gomega) {
		expectNoWorkerDisruption(ctx, g, c, l.namespace.Name)
		after, err := collectOwnershipFacts(ctx, c, l.ibm.service, l.cluster())
		if managedtools.OwnershipFactsMayPass(err) {
			fmt.Fprintf(GinkgoWriter, "the move hold's worker listing got an IBM answer that may pass, polling again: %v\n", err)
			return
		}
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(after).To(Equal(before), "IBM facts while CAPIBM runs on the move target")
	}, moveHold, moveHoldPoll).Should(Succeed())
	Expect(readOwnershipFacts(ctx, c, l.ibm.service, l.cluster(), "IBM facts after the move hold",
		l.intervals("wait-contract"))).To(Equal(before), "IBM facts after CAPIBM ran on the move target for %s", moveHold)
	expectNoEventWithReason(ctx, c, l.namespace.Name, managed.EventReasonSuccessfulCreateIBMCluster)

	// The cluster listing is one IBM request too. Only the request is retried, not the comparison: a second cluster
	// with the name would not go away.
	var clusters []managedtools.Cluster
	eventually(ctx, func() error {
		listed, err := l.ibm.clusters.ListClusters(ctx)
		clusters = listed
		return err
	}, l.intervals("wait-contract")).Should(Succeed(), "listing the IBM clusters after the move")
	var ids []string
	for _, cluster := range clusters {
		if cluster.Name == l.clusterName {
			ids = append(ids, cluster.ID)
		}
	}
	Expect(ids).To(Equal([]string{before.ClusterID}), "IBM clusters named %s after the move", l.clusterName)
}

// createMoveTarget creates the second kind management cluster and installs the providers, as the suite does for the
// first one (suite_test.go setupBootstrapCluster, initBootstrapCluster). It also starts the target's controller log
// streams, metrics and the event watch of the lane's namespace, which the move creates there, and keeps them running
// past the move step until disposeMoveTarget: the cluster's deletion and the cleanups run on the target, and its
// CAPIBM logs and events are what explains a failure there. The suite does the same for the first management cluster,
// whose watches outlive every spec.
//
// Parameters:
//   - ctx is the move step's context; the cluster creation and the providers' installation end with it.
func (l *managedLane) createMoveTarget(ctx context.Context) {
	name := e2eConfig.ManagementClusterName + "-move"
	input := bootstrap.CreateKindBootstrapClusterAndLoadImagesInput{
		Name:      name,
		Images:    e2eConfig.Images,
		LogFolder: filepath.Join(artifactFolder, "kind", name),
	}
	if image := e2eConfig.GetVariableOrEmpty(CustomKindNodeImage); image != "" {
		input.CustomNodeImage = image
	}
	l.moveTargetProvider = bootstrap.CreateKindBootstrapClusterAndLoadImages(ctx, input)
	Expect(l.moveTargetProvider).NotTo(BeNil(), "creating the move target %s", name)
	l.moveTargetProxy = framework.NewClusterProxy(name, l.moveTargetProvider.GetKubeconfigPath(), initScheme())
	// The framework starts the watches with the context it waits with, so they get one that ends with the step only
	// until the providers run.
	watchCtx, detach, cancel := managedtools.DetachableContext(ctx)
	l.cancelMoveTargetWatches = cancel
	logFolder := filepath.Join(artifactFolder, "clusters", name)
	clusterctl.InitManagementClusterAndWatchControllerLogs(watchCtx, clusterctl.InitManagementClusterAndWatchControllerLogsInput{
		ClusterProxy:            l.moveTargetProxy,
		ClusterctlConfigPath:    clusterctlConfigPath,
		InfrastructureProviders: e2eConfig.InfrastructureProviders(),
		LogFolder:               logFolder,
	}, l.intervals("wait-controllers")...)
	detach()
	// The namespace does not exist on the target yet; the watch lists nothing until the move creates it.
	go func() {
		defer GinkgoRecover()
		framework.WatchNamespaceEvents(watchCtx, framework.WatchNamespaceEventsInput{
			ClientSet: l.moveTargetProxy.GetClientSet(),
			Name:      l.namespace.Name,
			LogFolder: logFolder,
		})
	}()
}

// delete deletes the Cluster and checks that IBM reports the cluster as gone (404 from CAPIBM's own client) and that
// CAPIBM recorded the LeftoverResources warning naming what IKS leaves in the VPC (the shared VPE gateways and
// security group, which IKS never deletes). The control plane must ask IBM to delete the persistent storage too
// (DELETION_PERSISTENT_STORAGE=Delete in the flavor template; create checks the rendered control plane), and, on a lane
// with RegistryBuckets, the registry bucket (DELETION_REGISTRY_BUCKET=Delete); the warning must say that CAPIBM's
// DELETE asked for that, never that IBM deleted it: CAPIBM cannot know. Whether IBM removed the registry bucket is the
// registry bucket check's to prove (registryBucketCheck).
func (l *managedLane) delete(specCtx SpecContext) {
	ctx := l.stepContext(specCtx)
	c := managedClient(l.mgmt)
	cp, err := getControlPlane(ctx, c, l.cluster())
	Expect(err).NotTo(HaveOccurred())
	clusterID := cp.Status.ClusterID
	Expect(clusterID).NotTo(BeEmpty(), "status.clusterID before the deletion")
	l.recordClusterID(clusterID)

	framework.DeleteCluster(ctx, framework.DeleteClusterInput{Deleter: c, Cluster: l.cluster()})
	framework.WaitForClusterDeleted(ctx, framework.WaitForClusterDeletedInput{
		ClusterProxy:         l.mgmt,
		ClusterctlConfigPath: clusterctlConfigPath,
		Cluster:              l.cluster(),
		ArtifactFolder:       artifactFolder,
	}, l.intervals("wait-delete-cluster")...)
	l.clusterDeleted = true

	Byf("Checking that IBM answers 404 for cluster %s", clusterID)
	eventually(ctx, func(g Gomega) {
		_, err := l.ibm.service.GetCluster(ctx, clusterID, l.ibm.resourceGroupID)
		g.Expect(kubernetesservice.Classify(kubernetesservice.OpGetCluster, err)).To(Equal(kubernetesservice.ClassNotFound),
			"GetCluster %s: %v", clusterID, err)
	}, l.intervals("wait-ibm-404")).Should(Succeed())

	event, err := findEvent(ctx, c, l.namespace.Name, cp.Name, managed.EventReasonLeftoverResources)
	Expect(err).NotTo(HaveOccurred())
	Expect(event.Message).To(ContainSubstring(clusterID), "the LeftoverResources event names the deleted cluster")
	Expect(event.Message).To(ContainSubstring("CAPIBM's last DELETE asked IBM to delete the cluster's persistent storage "+
		"(spec.deletion.persistentStorage Delete, deleteResources=true). Such a DELETE was observed to remove only"),
		"the LeftoverResources event says that the DELETE asked IBM to delete the persistent storage")
	if l.input.RegistryBuckets {
		Expect(event.Message).To(ContainSubstring("It asked IBM to delete the registry bucket "+
			managedtools.RegistryBucketNamePrefix(clusterID)+"* in the Cloud Object Storage instance, with the images "+
			"in it, and the bucket's service key (spec.deletion.registryBucket Delete, "+
			"deleteOpenShiftRegistryCOSBucket=true)"),
			"the LeftoverResources event says that the DELETE asked IBM to delete the registry bucket")
	}
}

// capiCleanup dumps the namespace's resources and, unless -e2e.skip-resource-cleanup is set, deletes every Cluster
// of the namespace through CAPI and then the namespace, whatever the outcome of the lane's specs.
func (l *managedLane) capiCleanup(ctx SpecContext) {
	if l.namespace == nil {
		return
	}
	var cluster *clusterv1.Cluster
	if l.result != nil {
		cluster = l.result.Cluster
	}
	if l.input.RegistryBuckets || l.scope.NeedsClusterIDs() {
		l.recordControlPlaneClusterIDs(ctx)
	}
	dumpSpecResourcesAndCleanup(ctx, cleanupInput{
		SpecName:          l.input.SpecName,
		Cluster:           cluster,
		ClusterProxy:      l.mgmt,
		ClusterConfigPath: clusterctlConfigPath,
		ArtifactFolder:    artifactFolder,
		Namespace:         l.namespace,
		CancelWatches:     l.cancelWatches,
		// The lane's intervals, also for a part of the IKS lane, whose SpecName names only its namespace.
		IntervalsGetter: func(_, key string) []interface{} { return e2eConfig.GetIntervals(l.intervalsName(), key) },
		SkipCleanup:     skipCleanup,
	})
}

// ibmBackstop deletes, by ID and asking IBM to delete its persistent storage and, for ROKS, its registry bucket too
// (managedtools.ExecutePlan), the run's own IBM cluster if it still exists after the CAPI deletion: an interrupted or
// failed lane must not leave a billable cluster and its billable volumes until the janitor's next run, which may be
// far off, or never come with E2E_MANAGED_JANITOR=false. It fails the lane when the CAPI deletion had reported
// success, because then CAPIBM let the Cluster go while IBM still had the cluster.
func (l *managedLane) ibmBackstop(ctx SpecContext) {
	if l.runStart.IsZero() {
		return
	}
	if skipCleanup {
		if l.janitor {
			Byf("Skipping the IBM backstop (-e2e.skip-resource-cleanup); the janitor deletes %s after %s",
				l.clusterName, managedtools.JanitorMinimumAge)
		} else {
			Byf("Skipping the IBM backstop (-e2e.skip-resource-cleanup); the janitor is off (%s=false), so %s stays "+
				"until whoever shares the account deletes it", managedtools.JanitorVariable, l.clusterName)
		}
		return
	}
	report, err := managedtools.DeleteRunClusters(ctx, l.ibm.clusters, []string{l.clusterName}, l.runStart, false)
	Byf("IBM backstop for %s:\n%s", l.clusterName, report)
	// The backstop's clusters carry the run's cluster name and were created after the run started, so they are the
	// run's, even when CAPIBM never wrote their ID into a control plane; the registry bucket check needs their IDs.
	// A cluster the backstop skipped is not recorded: one that IBM is already deleting may be an earlier run's with
	// the same E2E_RUN_ID, since the backstop checks the creation time only of the clusters it deletes.
	for _, cluster := range slices.Concat(report.Deleted, report.AlreadyGone) {
		l.recordClusterID(cluster.ID)
	}
	for _, failed := range report.Failed {
		l.recordClusterID(failed.Cluster.ID)
	}
	Expect(err).NotTo(HaveOccurred(), "the IBM backstop could not delete the run's cluster")
	if l.clusterDeleted {
		Expect(report.Deleted).To(BeEmpty(), "the IBM cluster outlived the deletion of its CAPI Cluster")
	}
}

// recordClusterID adds id to the run's cluster IDs, once. "" (a control plane without an IBM cluster yet) is skipped,
// and so is a value that is not an IBM cluster ID, with a note in the log: the registry bucket check would never
// attribute a bucket to it.
//
// Parameters:
//   - id is the IBM ID of a cluster of the run.
func (l *managedLane) recordClusterID(id string) {
	if id == "" || slices.Contains(l.runClusterIDs, id) {
		return
	}
	if err := managedtools.ValidateClusterID(id); err != nil {
		Byf("Not recording the run's cluster ID: %v", err)
		return
	}
	l.runClusterIDs = append(l.runClusterIDs, id)
}

// recordControlPlaneClusterIDs records the status.clusterID of every IBMCloudManagedControlPlane in the lane's
// namespace, on the management cluster that owns them now, before the CAPI deletion removes them: a step that failed
// before the delete step leaves the cluster's ID only there. A failed read is logged and not fatal, because the CAPI
// deletion must run anyway; the registry bucket check then cannot attribute that cluster's registry bucket to the run,
// should IBM leave it, and reports it as a leftover in the account scope and as not attributed to the run in the lane
// scope. The cluster scope needs the IDs too (InventoryScope.NeedsClusterIDs): without them the final leftover check
// sees the cluster itself but none of the load balancers and security groups IBM named after it.
//
// Parameters:
//   - ctx bounds the read.
func (l *managedLane) recordControlPlaneClusterIDs(ctx context.Context) {
	controlPlanes := &controlplanev1.IBMCloudManagedControlPlaneList{}
	if err := managedClient(l.mgmt).List(ctx, controlPlanes, client.InNamespace(l.namespace.Name)); err != nil {
		Byf("Could not read the IBM cluster IDs of namespace %s before its deletion: %v", l.namespace.Name, err)
		return
	}
	for i := range controlPlanes.Items {
		l.recordClusterID(controlPlanes.Items[i].Status.ClusterID)
	}
}

// registryBucketCheck checks, for a lane with RegistryBuckets, that IBM removed the registry buckets it created in the
// COS instance COS_INSTANCE_CRN for the run's ROKS clusters, and fails the lane on every other new bucket of its
// leftover scope (managedtools.CheckRegistryBuckets); the lane and cluster scopes only log those. IBM keeps a ROKS
// cluster's registry bucket when the cluster is deleted, unless the DELETE carries
// deleteOpenShiftRegistryCOSBucket=true, as CAPIBM's DELETE of the lane's cluster does (spec.deletion.registryBucket
// Delete) and the IBM backstop's and the janitor's do. So this check proves live that the option works end to end. It
// deletes nothing: a bucket that IBM left fails the lane naming it, so that the finding is reported rather than
// cleaned up silently.
//
// It first waits until IBM answers 404 for every cluster of the run (registryClusterGoneInterval): IBM deletes the
// bucket with the cluster. When CAPIBM did not delete the cluster, the IBM backstop sends the DELETE just before, so the
// wait covers a whole ROKS deletion. Then it lists the buckets every registryBucketGonePoll until IBM no longer lists a
// registry bucket of the run, for at most registryBucketGoneTimeout, because when IBM deletes the bucket, before or
// after the 404, is not yet verified (managed.RegistryBucketOnDelete).
func (l *managedLane) registryBucketCheck(ctx SpecContext) {
	if !l.bucketBaselineTaken {
		return
	}
	instance := e2eConfig.GetVariableOrEmpty(managedtools.COSInstanceCRNVariable)
	ids := slices.Clone(l.runClusterIDs)
	if skipCleanup {
		// The flag skips the cleanup nodes only, not the lane's delete step, which may have deleted the clusters.
		Byf("%s", managedtools.SkippedRegistryBucketCheckMessage(instance, ids, l.clusterDeleted))
		return
	}
	prefixes := make([]string, 0, len(ids))
	for _, id := range ids {
		prefixes = append(prefixes, managedtools.RegistryBucketNamePrefix(id)+"...")
	}
	if len(ids) > 0 {
		Byf("Waiting for IBM to answer 404 for the run's clusters %v before checking their registry buckets", ids)
		// One wait for all clusters, not one per cluster, so that registryBucketCheckTimeout holds however many
		// clusters the run had: they are deleted side by side, not one after the other.
		eventually(ctx, func(g Gomega) {
			for _, id := range ids {
				_, err := l.ibm.service.GetCluster(ctx, id, l.ibm.resourceGroupID)
				g.Expect(kubernetesservice.Classify(kubernetesservice.OpGetCluster, err)).To(
					Equal(kubernetesservice.ClassNotFound), "IBM has not answered 404 for cluster %s (GetCluster: %v), "+
						"so IBM has not deleted its registry bucket yet: once IBM does, check COS instance %s for "+
						"buckets named %s", id, err, instance, managedtools.RegistryBucketNamePrefix(id)+"...")
			}
		}, l.configuredIntervals(registryClusterGoneInterval)).Should(Succeed())
	}
	check := managedtools.RegistryBucketCheck{Baseline: l.bucketBaseline, RunClusterIDs: ids, Scope: l.scope}
	var report managedtools.BucketCheckReport
	Byf("Waiting for IBM to remove the registry buckets %v of the run's clusters from COS instance %s", prefixes, instance)
	eventually(ctx, func(g Gomega) {
		var err error
		report, err = managedtools.CheckRegistryBuckets(ctx, l.ibm.buckets, check)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(report.RemainingError()).NotTo(HaveOccurred())
	}, []interface{}{registryBucketGoneTimeout, registryBucketGonePoll}).Should(Succeed(),
		"IBM did not remove the registry buckets of the %s lane's clusters within %s of their 404", l.input.Lane,
		registryBucketGoneTimeout)
	Byf("Registry bucket check in COS instance %s for the run's clusters %v (%s scope):\n%s", instance, ids,
		l.scope.Scope(), report)
	Expect(report.Err()).NotTo(HaveOccurred(), "the registry bucket check of the %s lane", l.input.Lane)
}

// finalCleanup compares the inventory with the baseline, within the lane's leftover scope, until the run left nothing
// behind, then tears down the identity fixture and the move target.
func (l *managedLane) finalCleanup(ctx SpecContext) {
	defer l.disposeMoveTarget(ctx)
	defer l.teardownIdentity(ctx)
	if !l.baselineTaken || skipCleanup {
		return
	}
	Byf("Comparing the IBM inventory with the baseline of %s", l.baseline.TakenAt.Format(time.RFC3339))
	if l.scope.NeedsClusterIDs() {
		// The scope was logged at set-up, before the cluster had an ID; log what it covers now.
		Byf("Leftover check of the %s lane: %s", l.input.Lane, l.scope.WithClusterIDs(l.runClusterIDs))
	}
	eventually(ctx, func(g Gomega) {
		after, err := l.snapshot(ctx)
		g.Expect(err).NotTo(HaveOccurred())
		diff := managedtools.Diff(l.baseline, after)
		g.Expect(diff.Clean()).To(BeTrue(), "resources the run left behind (IKS removes per-cluster ones within "+
			"about 10 minutes):\n%s", diff)
	}, l.configuredIntervals("wait-inventory-clean")).Should(Succeed())
}

// teardownIdentity tears down the identity fixture of the management cluster that owns the lane's namespace now.
func (l *managedLane) teardownIdentity(ctx context.Context) {
	if l.namespace == nil {
		return
	}
	identity := l.input.Identity
	if l.moved {
		identity = l.input.MoveTargetIdentity
	}
	Expect(identity.Teardown(ctx, l.mgmt)).To(Succeed(), "tearing down the identity fixture %T", identity)
}

// disposeMoveTarget stops the move target's watches and deletes its kind cluster, unless -e2e.skip-resource-cleanup
// keeps the cluster for debugging.
func (l *managedLane) disposeMoveTarget(ctx context.Context) {
	if l.cancelMoveTargetWatches != nil {
		l.cancelMoveTargetWatches()
	}
	if l.moveTargetProxy == nil || skipCleanup {
		return
	}
	l.moveTargetProxy.Dispose(ctx)
	l.moveTargetProvider.Dispose(ctx)
}
