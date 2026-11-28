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
	"slices"
	"strings"

	"github.com/IBM/go-sdk-core/v5/core"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/finalizers"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/paused"
	"sigs.k8s.io/cluster-api/util/predicates"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	managedscope "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

const (
	// ibmCloudManagedMachinePoolKind is the kind name a MachinePool's spec.template.spec.infrastructureRef uses for this
	// controller's objects.
	ibmCloudManagedMachinePoolKind = "IBMCloudManagedMachinePool"

	// machinePoolControllerName names the controller, also for the ClusterCache source of connection events.
	machinePoolControllerName = "ibmcloudmanagedmachinepool"
)

// machinePoolOwnedConditions are the conditions this controller writes; the patch helper resolves conflicts on them
// in its favour (patch.WithOwnedConditions).
var machinePoolOwnedConditions = []string{
	infrav1.IBMCloudManagedMachinePoolReadyCondition,
	infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition,
	infrav1.IBMCloudManagedMachinePoolWorkersUpToDateCondition,
	infrav1.IBMCloudManagedMachinePoolDrainingCondition,
	infrav1.IBMCloudManagedMachinePoolDeletingCondition,
	clusterv1.PausedCondition,
}

// IBMCloudManagedMachinePoolReconciler reconciles IBMCloudManagedMachinePool objects, the InfraMachinePool of a managed
// (IKS or ROKS) cluster: one IBM worker pool. It adopts or creates the pool, publishes its workers as
// spec.providerIDList and grows it, shrinks it by removing the workers it chooses by name after draining them, replaces
// its workers, drained, as spec.rollout.strategy says, to take the control plane minor and IBM fix packs as
// spec.workerUpdates.policy says
// (Automatic: on its own; Manual: only reported), to honour spec.rollout.after and spec.operatingSystem and for a CA
// rotation the control plane drives, and on a stand-alone deletion drains every Node of the pool before it removes the
// IBM pool; every IBM call goes through the scope, with the credentials resolved from the Cluster's
// IBMCloudManagedCluster.
type IBMCloudManagedMachinePoolReconciler struct {
	// Client is the manager's client.
	Client client.Client
	// APIReader reads uncached from the API server (the disruption token and its holder).
	APIReader client.Reader
	// Recorder emits the pool events.
	Recorder record.EventRecorder
	// Resolver resolves the IBM Cloud identity of a Cluster, always with its IBMCloudManagedCluster as the holder;
	// credentials.ControllerOnly in this feature.
	Resolver credentials.Resolver
	// ClientBuilder builds the IBM Cloud Kubernetes Service client for the resolved identity.
	ClientBuilder managedscope.ClientBuilder
	// ClusterCache gives the workload-cluster client for the drain and its connection events.
	ClusterCache clustercache.ClusterCache
	// Clock is the time source of every time-based decision.
	Clock clock.PassiveClock
	// WatchFilterValue is the --watch-filter label value; objects without it are ignored.
	WatchFilterValue string

	// transitional is the first-seen map behind MachinePoolScopeInput.TransitionalSince: IBM reports no time for a
	// worker's transition, so CheckDisruption measures how long a worker has been transitional from the first time a
	// reconcile listed it so, for its WorkerOperationStuck report. In memory, shared by the reconciles of every pool,
	// empty after a restart (the report then starts again). Its zero value is ready, so cmd/main.go and the tests need
	// not set it.
	transitional transitionalWorkers
}

// The controller writes the pool's spec.providerIDList and status, reads its owners and lists the pools of a Cluster.
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=ibmcloudmanagedmachinepools,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=ibmcloudmanagedmachinepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=ibmcloudmanagedmachinepools/finalizers,verbs=update
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=ibmcloudmanagedclusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=controlplane.cluster.x-k8s.io,resources=ibmcloudmanagedcontrolplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machinepools;clusters,verbs=get;list;watch
// The disruption token, which lets one pool of a Cluster remove workers at a time, is a Lease per Cluster; the drain
// itself runs in the workload cluster with its admin credential, which needs no management-cluster RBAC.
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;create;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile reconciles one IBMCloudManagedMachinePool in Cluster API's KubeadmControlPlane order: object, owning
// MachinePool, Cluster, finalizer, pause, patch helper, scope, then deletion or the normal flow. No IBM call happens
// before the owner is known or while paused.
func (r *IBMCloudManagedMachinePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, reterr error) {
	log := ctrl.LoggerFrom(ctx)

	pool := &infrav1.IBMCloudManagedMachinePool{}
	if err := r.Client.Get(ctx, req.NamespacedName, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("getting IBMCloudManagedMachinePool %s: %w", req.NamespacedName, err)
	}

	machinePool, cluster, err := r.owners(ctx, pool)
	if err != nil || cluster == nil {
		// Without an owner the object never gets a finalizer and causes no IBM call, so a pool no MachinePool references can
		// always be deleted; the MachinePool watch brings it back once a MachinePool references it.
		return ctrl.Result{}, err
	}
	log = log.WithValues("MachinePool", klog.KObj(machinePool), "Cluster", klog.KObj(cluster))
	ctx = ctrl.LoggerInto(ctx, log)

	// The finalizer comes only after the owner: a pool no MachinePool references never gets one and can always be
	// deleted. The update event of the added finalizer brings the object back.
	if added, err := finalizers.EnsureFinalizer(ctx, r.Client, pool, infrav1.IBMCloudManagedMachinePoolFinalizer); err != nil || added {
		return ctrl.Result{}, err
	}

	// Pause is checked before deletion handling, so that a paused object causes no IBM and no workload-cluster call
	// on any path: clusterctl move pauses the Cluster, and a paused object must not act while it moves.
	if isPaused, requeue, err := paused.EnsurePausedCondition(ctx, r.Client, cluster, pool); err != nil || isPaused || requeue {
		return ctrl.Result{}, err
	}

	if !pool.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(pool, infrav1.IBMCloudManagedMachinePoolFinalizer) {
		// Another finalizer holds an object this controller never finalized: nothing of it is removed in IBM Cloud.
		return ctrl.Result{}, nil
	}

	patcher, err := newMachinePoolPatcher(r.Client, pool)
	if err != nil {
		return ctrl.Result{}, err
	}
	// The deferred patch persists every condition a step sets, including a credential resolution failure, which
	// happens only inside a step: the scope resolves the credentials lazily, after the patch helper exists.
	defer func() {
		if err := patcher.Patch(ctx); err != nil {
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()

	dropAfter, err := requeueInterval(managedscope.IntervalPoolTransition)
	if err != nil {
		return ctrl.Result{}, err
	}
	scope, err := managedscope.NewMachinePoolScope(r.scopeParams(), managedscope.MachinePoolScopeInput{
		Cluster:             cluster,
		MachinePool:         machinePool,
		Pool:                pool,
		TransitionalSince:   r.transitional.snapshot(cluster.UID, r.Clock.Now()),
		ProviderIDDropAfter: dropAfter,
		Persist:             patcher.Patch,
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("creating the scope of IBMCloudManagedMachinePool %s: %w", req.NamespacedName, err)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, scope)
	}
	return r.reconcileNormal(ctx, scope)
}

// owners returns the MachinePool that owns pool and the MachinePool's Cluster (util.GetOwnerMachinePool, then
// util.GetClusterFromMetadata). It returns nil owners, and no error, while either is missing: the owner reference is
// set by CAPI's MachinePool controller, whose update event brings the pool back.
//
// Parameters:
//   - ctx is the reconcile context.
//   - pool is the IBMCloudManagedMachinePool.
func (r *IBMCloudManagedMachinePoolReconciler) owners(ctx context.Context, pool *infrav1.IBMCloudManagedMachinePool) (*clusterv1.MachinePool, *clusterv1.Cluster, error) {
	log := ctrl.LoggerFrom(ctx)
	machinePool, err := util.GetOwnerMachinePool(ctx, r.Client, pool.ObjectMeta)
	switch {
	case apierrors.IsNotFound(err):
		log.V(4).Info("Waiting for the owning MachinePool to exist")
		return nil, nil, nil
	case err != nil:
		return nil, nil, fmt.Errorf("getting the owner MachinePool of IBMCloudManagedMachinePool %s: %w", klog.KObj(pool), err)
	case machinePool == nil:
		log.V(4).Info("Waiting for the MachinePool controller to set the owner reference")
		return nil, nil, nil
	}
	cluster, err := util.GetClusterFromMetadata(ctx, r.Client, machinePool.ObjectMeta)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, util.ErrNoCluster):
		log.V(4).Info("Waiting for the Cluster of the MachinePool", "MachinePool", klog.KObj(machinePool))
		return nil, nil, nil
	case err != nil:
		return nil, nil, fmt.Errorf("getting the Cluster of MachinePool %s: %w", klog.KObj(machinePool), err)
	}
	return machinePool, cluster, nil
}

// scopeParams are the dependencies the pool scope receives.
func (r *IBMCloudManagedMachinePoolReconciler) scopeParams() *managedscope.ScopeParams {
	return &managedscope.ScopeParams{
		Client:        r.Client,
		APIReader:     r.APIReader,
		Recorder:      r.Recorder,
		Resolver:      r.Resolver,
		ClientBuilder: r.ClientBuilder,
		Clock:         r.Clock,
		ClusterCache:  r.ClusterCache,
	}
}

// reconcileNormal runs the pool flow (adopt or create, observe, publish, resize, roll out) and requeues at
// steadyStatePoll once the pool is ready, so that IBM's own changes (autorecovery, fix packs, health) show up in
// status, and no later than the time the worker rollout waits for (spec.rollout.after, a replacement's
// minReadySeconds; requeueForRollout). scope is this reconcile's scope.
func (r *IBMCloudManagedMachinePoolReconciler) reconcileNormal(ctx context.Context, scope *managedscope.MachinePoolScope) (ctrl.Result, error) {
	outcome := scope.ReconcileNormal(ctx)
	r.recordWorkers(scope)
	logMachinePoolTerminal(ctx, "The IBMCloudManagedMachinePool needs attention", outcome)
	result, err := resultFor(outcome, managedscope.IntervalSteadyState)
	return requeueForRollout(result, err, outcome.Kind, scope.RolloutRecheckAt(), r.Clock.Now()), err
}

// recordWorkers updates the first-seen map from this reconcile's worker listing, whatever the outcome: every listing
// any pool of the Cluster makes refreshes the Cluster's entries, so CheckDisruption knows how long another pool's
// worker has been transitional. A Cluster being deleted loses its entries instead, because IBM removes every worker
// with the cluster and no pool of it lists the workers again (pools make no IBM call while their Cluster is deleted).
// scope is this reconcile's scope, after its step ran.
func (r *IBMCloudManagedMachinePoolReconciler) recordWorkers(scope *managedscope.MachinePoolScope) {
	cluster := scope.Cluster
	if !cluster.DeletionTimestamp.IsZero() {
		r.transitional.forget(cluster.UID)
		return
	}
	if workers, listed := scope.ListedWorkers(); listed {
		r.transitional.observe(cluster.UID, workers, r.Clock.Now())
	}
}

// logMachinePoolTerminal logs a Terminal outcome next to the reconcile: a human must act, and the condition says what.
//
// Parameters:
//   - ctx carries the logger.
//   - msg is the log message.
//   - outcome is the step's outcome.
func logMachinePoolTerminal(ctx context.Context, msg string, outcome managedscope.Outcome) {
	if outcome.Kind == managedscope.OutcomeTerminal {
		ctrl.LoggerFrom(ctx).Info(msg, "reason", outcome.Reason, "message", outcome.Message)
	}
}

// machinePoolPatcher patches an IBMCloudManagedMachinePool with the Ready summary and the owned conditions. A step
// that must persist status before an IBM call patches through it, and the deferred patch then sends only what
// changed after that.
type machinePoolPatcher struct {
	client client.Client
	pool   *infrav1.IBMCloudManagedMachinePool
	helper *patch.Helper
}

// newMachinePoolPatcher returns a patcher whose patch helper starts from pool as read.
//
// Parameters:
//   - c is the manager's client.
//   - pool is the object as read.
func newMachinePoolPatcher(c client.Client, pool *infrav1.IBMCloudManagedMachinePool) (*machinePoolPatcher, error) {
	helper, err := patch.NewHelper(pool, c)
	if err != nil {
		return nil, fmt.Errorf("creating the patch helper of IBMCloudManagedMachinePool %s: %w", klog.KObj(pool), err)
	}
	return &machinePoolPatcher{client: c, pool: pool, helper: helper}, nil
}

// Patch computes the Ready summary from WorkerPoolReady only (a fix pack waiting under the Manual policy, reported in
// WorkersUpToDate, must not make a healthy pool look broken), patches the object and restarts the patch helper from
// the patched object. ctx is the reconcile context.
func (p *machinePoolPatcher) Patch(ctx context.Context) error {
	if err := conditions.SetSummaryCondition(p.pool, p.pool, infrav1.IBMCloudManagedMachinePoolReadyCondition,
		conditions.ForConditionTypes{infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition},
	); err != nil {
		return fmt.Errorf("computing the %s condition: %w", infrav1.IBMCloudManagedMachinePoolReadyCondition, err)
	}
	if err := p.helper.Patch(ctx, p.pool, patch.WithOwnedConditions{Conditions: machinePoolOwnedConditions}); err != nil {
		return fmt.Errorf("patching IBMCloudManagedMachinePool %s: %w", klog.KObj(p.pool), err)
	}
	helper, err := patch.NewHelper(p.pool, p.client)
	if err != nil {
		return fmt.Errorf("restarting the patch helper of IBMCloudManagedMachinePool %s: %w", klog.KObj(p.pool), err)
	}
	p.helper = helper
	return nil
}

// SetupWithManager registers the controller with mgr and its watches: MachinePool (replicas, drain limits, exclusion
// annotations), Cluster (pause transitions), IBMCloudManagedControlPlane (cluster ID, control plane minor),
// IBMCloudManagedCluster (its zones and VPC), the other pools of the Cluster that claim the same spec.poolName, and the
// ClusterCache's connection events, so a pool waiting for the workload cluster resumes as soon as it connects. A guard
// whose fix is an edit of another object (UnknownZone and WaitingForInfrastructure: the IBMCloudManagedCluster's
// zones; PoolNameConflict: the deletion of the other claimants) is re-triggered by that object's watch, so the pool
// resumes within seconds instead of at the terminal recheck (about 15 minutes). It fails when a dependency or the
// MachinePool CRD is missing, so that cmd/main.go stops at start-up.
//
// Parameters:
//   - ctx is the setup context; its logger is used by the predicates and the map functions.
//   - mgr is the controller manager.
func (r *IBMCloudManagedMachinePoolReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := r.validate(); err != nil {
		return err
	}
	if err := requireMachinePoolCRD(mgr.GetRESTMapper()); err != nil {
		return err
	}
	predicateLog := ctrl.LoggerFrom(ctx).WithValues("controller", machinePoolControllerName)
	err := ctrl.NewControllerManagedBy(mgr).
		Named(machinePoolControllerName).
		// No generation predicate on For: status-only changes made by others must still be reconciled; this
		// controller writes status only when it changes, so its own patches do not keep re-triggering it.
		For(&infrav1.IBMCloudManagedMachinePool{}).
		WithEventFilter(predicates.ResourceHasFilterLabel(mgr.GetScheme(), predicateLog, r.WatchFilterValue)).
		WithEventFilter(predicates.ResourceIsNotExternallyManaged(mgr.GetScheme(), predicateLog)).
		Watches(
			&clusterv1.MachinePool{},
			handler.EnqueueRequestsFromMapFunc(util.MachinePoolToInfrastructureMapFunc(ctx,
				infrav1.GroupVersion.WithKind(ibmCloudManagedMachinePoolKind))),
		).
		Watches(
			&clusterv1.Cluster{},
			handler.EnqueueRequestsFromMapFunc(r.clusterToIBMCloudManagedMachinePools),
			builder.WithPredicates(predicates.ClusterPausedTransitions(mgr.GetScheme(), predicateLog)),
		).
		Watches(
			&controlplanev1.IBMCloudManagedControlPlane{},
			handler.EnqueueRequestsFromMapFunc(r.controlPlaneToIBMCloudManagedMachinePools),
		).
		Watches(
			&infrav1.IBMCloudManagedCluster{},
			handler.EnqueueRequestsFromMapFunc(r.infraClusterToIBMCloudManagedMachinePools),
			builder.WithPredicates(infraClusterPoolInputsChanged()),
		).
		// A second watch of this controller's own kind, with another map function: For enqueues the pool whose event
		// it is, this one the other claimants of its spec.poolName.
		Watches(
			&infrav1.IBMCloudManagedMachinePool{},
			handler.EnqueueRequestsFromMapFunc(r.poolNameClaimants),
			builder.WithPredicates(poolNameClaimsChanged()),
		).
		// Workload-cluster objects are not watched; only the connection events are, as the clustercache package asks
		// controllers to do instead of requeueing on ErrClusterNotConnected. The drain polls at drainRetryInterval, like
		// Cluster API's Machine drain.
		WatchesRawSource(r.ClusterCache.GetClusterSource(machinePoolControllerName, r.clusterToIBMCloudManagedMachinePools)).
		Complete(r)
	if err != nil {
		return fmt.Errorf("setting up the IBMCloudManagedMachinePool controller: %w", err)
	}
	return nil
}

// requireMachinePoolCRD returns an error when the API server does not serve Cluster API's MachinePool, which owns every
// IBMCloudManagedMachinePool; without it the controller would wait for owners that can never exist. mapper is the
// manager's REST mapper.
func requireMachinePoolCRD(mapper meta.RESTMapper) error {
	kind := schema.GroupKind{Group: clusterv1.GroupVersion.Group, Kind: "MachinePool"}
	if _, err := mapper.RESTMapping(kind, clusterv1.GroupVersion.Version); err != nil {
		return fmt.Errorf("the IBMCloudManagedMachinePool controller needs the Cluster API %s CRD (version %s), which the "+
			"API server does not serve; install the Cluster API core provider with its MachinePool CRD: %w",
			kind, clusterv1.GroupVersion.Version, err)
	}
	return nil
}

// infraClusterPoolInputsChanged passes the events of an IBMCloudManagedCluster that can change what the pools of its
// Cluster decide or send: its creation (a pool may wait for it to exist), a change of the fields that infraPoolInputs
// keeps (the zone guards UnknownZone and WaitingForInfrastructure of PoolGuards, and the CreateWorkerPool request, read
// them), and a change of its cluster-name label, through which infraClusterToIBMCloudManagedMachinePools finds the
// pools and which the Cluster controller may set only after the object exists. Every other update is dropped: a
// condition, and the periodic revalidation of the network, which rewrites status.zones from a fresh subnet read and so
// changes a subnet's free address count whenever a worker comes or goes. Passing those would reconcile every pool of
// the Cluster, and repeat their IBM observation calls, for nothing. A deletion passes nothing either: a pool whose
// IBMCloudManagedCluster is gone waits and polls (MachinePoolScope.ownersMissing).
func infraClusterPoolInputsChanged() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldInfra, oldOK := e.ObjectOld.(*infrav1.IBMCloudManagedCluster)
			newInfra, newOK := e.ObjectNew.(*infrav1.IBMCloudManagedCluster)
			if !oldOK || !newOK {
				// Not reachable through the typed watch; letting the event through costs one reconcile per pool, dropping it
				// could leave a pool blocked until its terminal recheck.
				return true
			}
			return oldInfra.Labels[clusterv1.ClusterNameLabel] != newInfra.Labels[clusterv1.ClusterNameLabel] ||
				!poolInputsOf(oldInfra).equal(poolInputsOf(newInfra))
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// infraPoolInputs is the part of an IBMCloudManagedCluster that the pools of its Cluster read: the zone names of
// spec.zones (UnknownZone), the zone names of status.zones (WaitingForInfrastructure), and the VPC ID and the subnet ID
// of each resolved zone, which the CreateWorkerPool request sends. The other fields of a resolved zone (its free address
// count, public gateway, CIDR block and subnet name) are left out on purpose: no pool reads them, and the
// IBMCloudManagedCluster controller rewrites them on every revalidation. A field that a pool starts to read belongs
// here, or an edit of it would not re-trigger the pools.
type infraPoolInputs struct {
	// declaredZones are the names of spec.zones, in spec order (the UnknownZone message lists them in that order).
	declaredZones []string
	// vpcID is status.vpc.id.
	vpcID string
	// resolvedZones are the name and subnet ID of each entry of status.zones, in status order.
	resolvedZones []resolvedZoneKey
}

// resolvedZoneKey is the name and subnet ID of one entry of status.zones.
type resolvedZoneKey struct {
	name     string
	subnetID string
}

// poolInputsOf returns the infraPoolInputs of infra, the IBMCloudManagedCluster of one side of an update event.
func poolInputsOf(infra *infrav1.IBMCloudManagedCluster) infraPoolInputs {
	inputs := infraPoolInputs{
		declaredZones: make([]string, 0, len(infra.Spec.Zones)),
		vpcID:         infra.Status.VPC.ID,
		resolvedZones: make([]resolvedZoneKey, 0, len(infra.Status.Zones)),
	}
	for _, zone := range infra.Spec.Zones {
		inputs.declaredZones = append(inputs.declaredZones, zone.Name)
	}
	for _, zone := range infra.Status.Zones {
		inputs.resolvedZones = append(inputs.resolvedZones, resolvedZoneKey{name: zone.Name, subnetID: zone.Subnet.ID})
	}
	return inputs
}

// equal reports whether in and other hold the same inputs; a nil and an empty list are equal, as both mean no zone.
// other is the infraPoolInputs of the other side of the update.
func (in infraPoolInputs) equal(other infraPoolInputs) bool {
	return in.vpcID == other.vpcID && slices.Equal(in.declaredZones, other.declaredZones) &&
		slices.Equal(in.resolvedZones, other.resolvedZones)
}

// poolNameClaimsChanged passes the events of an IBMCloudManagedMachinePool that change the set of pools of its Cluster
// that claim its spec.poolName, from which PoolGuards decides PoolNameConflict: its creation, its deletion (the event
// comes once the object is gone, so the remaining claimants no longer list it; while it is only being deleted it still
// owns the IBM pool's workers and still counts), and a change of its cluster-name label, which makes it a pool of a
// Cluster (Cluster API's MachinePool controller may set the label after the object exists). spec.poolName is
// immutable, so no other update changes the set.
func poolNameClaimsChanged() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetLabels()[clusterv1.ClusterNameLabel] != e.ObjectNew.GetLabels()[clusterv1.ClusterNameLabel]
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// clusterToIBMCloudManagedMachinePools maps a Cluster to the IBMCloudManagedMachinePools of that Cluster. It serves the
// Cluster watch and the ClusterCache's connection events.
//
// Parameters:
//   - ctx is the watch context.
//   - o is the Cluster.
func (r *IBMCloudManagedMachinePoolReconciler) clusterToIBMCloudManagedMachinePools(ctx context.Context, o client.Object) []ctrl.Request {
	return r.machinePoolsOfCluster(ctx, o.GetNamespace(), o.GetName())
}

// controlPlaneToIBMCloudManagedMachinePools maps an IBMCloudManagedControlPlane to the IBMCloudManagedMachinePools with
// the same cluster-name label: a new cluster ID or control plane minor changes what the pools do.
//
// Parameters:
//   - ctx is the watch context.
//   - o is the control plane.
func (r *IBMCloudManagedMachinePoolReconciler) controlPlaneToIBMCloudManagedMachinePools(ctx context.Context, o client.Object) []ctrl.Request {
	return r.machinePoolsOfLabelledCluster(ctx, o)
}

// infraClusterToIBMCloudManagedMachinePools maps an IBMCloudManagedCluster to the IBMCloudManagedMachinePools with the
// same cluster-name label, which the Cluster controller sets on its infrastructure object: its spec.zones and
// status.zones decide the zone guards of every pool of the Cluster.
//
// Parameters:
//   - ctx is the watch context.
//   - o is the IBMCloudManagedCluster.
func (r *IBMCloudManagedMachinePoolReconciler) infraClusterToIBMCloudManagedMachinePools(ctx context.Context, o client.Object) []ctrl.Request {
	return r.machinePoolsOfLabelledCluster(ctx, o)
}

// poolNameClaimants maps an IBMCloudManagedMachinePool to the other IBMCloudManagedMachinePools of its Cluster (by the
// cluster-name label) that set the same spec.poolName: the claimants whose PoolNameConflict guard its creation,
// deletion or relabelling decides. The pool itself is left out; its own events reach it through For. A pool without
// the label belongs to no Cluster yet and maps to nothing.
//
// Parameters:
//   - ctx is the watch context.
//   - o is the IBMCloudManagedMachinePool.
func (r *IBMCloudManagedMachinePoolReconciler) poolNameClaimants(ctx context.Context, o client.Object) []ctrl.Request {
	pool, ok := o.(*infrav1.IBMCloudManagedMachinePool)
	if !ok {
		return nil
	}
	clusterName := pool.Labels[clusterv1.ClusterNameLabel]
	if clusterName == "" {
		return nil
	}
	return r.poolsOfCluster(ctx, pool.Namespace, clusterName, func(other *infrav1.IBMCloudManagedMachinePool) bool {
		return other.Name != pool.Name && other.Spec.PoolName == pool.Spec.PoolName
	})
}

// machinePoolsOfLabelledCluster returns a request for every IBMCloudManagedMachinePool of the Cluster that o's
// cluster-name label names, in name order; none when o has no such label.
//
// Parameters:
//   - ctx is the watch context.
//   - o is an object of the Cluster in its namespace, such as its control plane or its IBMCloudManagedCluster.
func (r *IBMCloudManagedMachinePoolReconciler) machinePoolsOfLabelledCluster(ctx context.Context, o client.Object) []ctrl.Request {
	clusterName := o.GetLabels()[clusterv1.ClusterNameLabel]
	if clusterName == "" {
		return nil
	}
	return r.machinePoolsOfCluster(ctx, o.GetNamespace(), clusterName)
}

// machinePoolsOfCluster returns a request for every IBMCloudManagedMachinePool labelled with the Cluster's name, in
// name order.
//
// Parameters:
//   - ctx is the watch context.
//   - namespace is the Cluster's namespace.
//   - clusterName is the Cluster's name.
func (r *IBMCloudManagedMachinePoolReconciler) machinePoolsOfCluster(ctx context.Context, namespace, clusterName string) []ctrl.Request {
	return r.poolsOfCluster(ctx, namespace, clusterName, func(*infrav1.IBMCloudManagedMachinePool) bool { return true })
}

// poolsOfCluster returns a request for every IBMCloudManagedMachinePool labelled with the Cluster's name that keep
// accepts, in name order. A failed listing is logged and maps to nothing, as a map function cannot return an error.
//
// Parameters:
//   - ctx is the watch context.
//   - namespace is the Cluster's namespace.
//   - clusterName is the Cluster's name.
//   - keep selects the pools to enqueue.
func (r *IBMCloudManagedMachinePoolReconciler) poolsOfCluster(ctx context.Context, namespace, clusterName string,
	keep func(*infrav1.IBMCloudManagedMachinePool) bool) []ctrl.Request {
	pools := &infrav1.IBMCloudManagedMachinePoolList{}
	if err := r.Client.List(ctx, pools, client.InNamespace(namespace), client.MatchingLabels{clusterv1.ClusterNameLabel: clusterName}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Listing the IBMCloudManagedMachinePools of a Cluster failed", "Cluster", klog.KRef(namespace, clusterName))
		return nil
	}
	requests := make([]ctrl.Request, 0, len(pools.Items))
	for i := range pools.Items {
		if keep(&pools.Items[i]) {
			requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&pools.Items[i])})
		}
	}
	slices.SortFunc(requests, func(a, b ctrl.Request) int { return strings.Compare(a.Name, b.Name) })
	return requests
}

// validate names every missing dependency of the reconciler.
func (r *IBMCloudManagedMachinePoolReconciler) validate() error {
	var errs []error
	missing := func(unset bool, field, fix string) {
		if unset {
			errs = append(errs, fmt.Errorf("IBMCloudManagedMachinePoolReconciler.%s is nil; pass %s", field, fix))
		}
	}
	missing(core.IsNil(r.Client), "Client", "mgr.GetClient()")
	missing(core.IsNil(r.APIReader), "APIReader", "mgr.GetAPIReader()")
	missing(core.IsNil(r.Recorder), "Recorder", `mgr.GetEventRecorderFor("ibmcloudmanagedmachinepool-controller")`)
	missing(core.IsNil(r.Resolver), "Resolver", "credentials.ControllerOnly{}")
	missing(core.IsNil(r.ClientBuilder), "ClientBuilder", "the client builder from managedscope.NewProdClientBuilder")
	missing(core.IsNil(r.ClusterCache), "ClusterCache", "the ClusterCache from SetupClusterCache")
	missing(core.IsNil(r.Clock), "Clock", "clock.RealClock{}")
	return errors.Join(errs...)
}
