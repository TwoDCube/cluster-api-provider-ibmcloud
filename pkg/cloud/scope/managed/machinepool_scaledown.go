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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/conditions"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the scale-down of an IBMCloudManagedMachinePool. The removal is the ScaleDown operation of the state
// machine that DecideDisruptionStep drives one step per reconcile, behind the disruption guards and the Cluster's
// disruption token, with the shared drain step; PlanScaleDown and PlanChosenRemoval (scaledown_chosen.go) compute its
// inputs, purely.
//
// CAPIBM chooses the victims itself (SelectScaleDownVictims), drains them, removes each of them by name with
// removeWorker, and once IBM lists them deleted resizes the pool to the size its zones then hold, which removes no
// worker and turns IBM's auto-rebalance back on. It never relies on the order in which IBM's resizeWorkerPool would
// pick workers, as the IKS API team asked (2026-11-23): a resize is only ever sent to a size that no zone holds more
// workers than, so it removes none. That sequence was observed on IBM Cloud 2026-11-26 (IKS 1.36, eu-de); see
// PlanChosenRemoval. CAPIBM never sends allowSingleOpenShiftWorker (kubernetesservice.ResizeWorkerPool leaves it unset).

const (
	// EventUnexpectedScaleDownVictim is the Warning event emitted once when IBM creates or removes workers of the pool on
	// its own while a scale-down removes its chosen workers (ChosenRemovalStep.ReAdded, Unexpected). It names the
	// victims and those workers. IBM did neither when observed on IBM Cloud 2026-11-26 (IKS 1.36, eu-de: five removals by
	// name, each followed for at least five minutes).
	EventUnexpectedScaleDownVictim = "UnexpectedScaleDownVictim"

	// EventNodeUncordoned is the Normal event emitted when a removal is given up before its IBM call and CAPIBM reverts
	// its cordons.
	EventNodeUncordoned = "NodeUncordoned"
)

// maxScaleDownDecisions bounds the decisions of one scale-down reconcile: acquiring the token asks for one more
// decision, and it cannot repeat.
const maxScaleDownDecisions = 2

// ScaleDownPlanInput is the input of PlanScaleDown: what the pool controller observed for the scale-down of one pool.
type ScaleDownPlanInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID. Required.
	PoolID string

	// Zones are the zones of IBM's pool, plus spec.zones (scaleDownZones). Required; each zone once. The final resize
	// sets the size of every zone of IBM's pool, which for a hand-made pool the object took over by name can be more
	// zones than spec.zones lists (zonesNote); a plan over spec.zones alone would leave the workers of the other zones
	// above the size, and that resize would then let IBM remove them undrained. CAPIBM never asks IBM to remove a worker
	// whose Node still runs evictable pods.
	Zones []string

	// SizePerZone is IBM's workerCount of the pool in this reconcile's pool listing. Must not be negative.
	SizePerZone int64

	// Desired is the size per zone the MachinePool asks for (spec.replicas / zones). Must not be negative.
	Desired int64

	// Victims are the victims of a scale-down in flight: status.disruption.workerIDs, or, when a lost status is rebuilt
	// (after a clusterctl move or a status patch that never landed), the pool's workers whose Nodes carry this pool's
	// drain-owner marker. Empty plans a new scale-down.
	Victims []string
}

// ScaleDownPlan is PlanScaleDown's answer.
type ScaleDownPlan struct {
	// Victims are the workers the scale-down drains and removes by name, sorted: Victims of the input, or the workers
	// SelectScaleDownVictims chooses for a new plan.
	Victims []string

	// Target is the size per zone the pool keeps once the victims are gone: the largest workers - victims of a zone.
	// It equals Desired for a new plan; it is larger when the MachinePool asked for even fewer workers after the drain
	// started, which a later scale-down removes.
	Target int64

	// TriggerActive is DisruptionObservation.TriggerActive: the MachinePool still asks for fewer workers than IBM's pool
	// has, at most Target per zone, and the victims are complete (in every zone, exactly the workers it holds above
	// Target). It is false once spec.replicas went back up (before the IBM call the removal is then aborted: its Nodes
	// are uncordoned and the token released), and for a victim set that would leave the zones unbalanced, such as one
	// rebuilt from Node markers that another operation left; that removal is aborted and planned anew.
	TriggerActive bool

	// RemovedReady is DisruptionCheck.RemovedReady: the ready capacity the scale-down takes away, exactly the ready
	// workers among the victims (IsWorkerReady), because CAPIBM removes them by name. Zero skips rules 1 and 2 of
	// CheckDisruption: a pool without ready workers can always be scaled back down, which is how a user stops paying for
	// a stalled scale-up.
	RemovedReady int
}

// PlanScaleDown plans the scale-down of one pool. It is pure.
//
// A scale-down removes, in every zone, the workers the zone holds above the target size, counting the workers IBM does
// not list as deleted: a zone that is already short (for example after an out-of-band `ibmcloud ks worker rm`) loses
// fewer workers than sizePerZone - desired, or none. A new plan (no Victims) targets Desired and chooses that many
// victims per zone with SelectScaleDownVictims; it plans nothing (no victims, TriggerActive false) when Desired is not
// below SizePerZone, and finds no victims when no zone holds more than Desired workers. A plan in flight keeps its
// victims and derives the target from them, so that a restart, a clusterctl move or a later replicas change never
// makes CAPIBM remove other workers than it drained (ScaleDownPlan.Target, TriggerActive).
//
// Parameters:
//   - in: the observation; see ScaleDownPlanInput.
//
// It returns an error naming the field to fix when in is invalid.
func PlanScaleDown(in ScaleDownPlanInput) (ScaleDownPlan, error) {
	if err := in.validate(); err != nil {
		return ScaleDownPlan{}, err
	}
	perZone := scaleDownZoneCounts(in)
	if len(in.Victims) == 0 {
		return planNewScaleDown(in, perZone)
	}
	target, anyVictim := int64(0), false
	for _, counts := range perZone {
		target = max(target, int64(counts.workers-counts.victims))
		anyVictim = anyVictim || counts.victims > 0
	}
	return ScaleDownPlan{
		Victims:       slices.Sorted(slices.Values(in.Victims)),
		Target:        target,
		TriggerActive: anyVictim && in.Desired < in.SizePerZone && in.Desired <= target && victimsComplete(perZone, target),
		RemovedReady:  readyVictims(in),
	}, nil
}

// readyVictims counts the victims of in that are ready workers of the pool (IsWorkerReady): the ready capacity a
// removal of exactly these workers takes away. in is the validated input.
func readyVictims(in ScaleDownPlanInput) int {
	ready := 0
	for _, w := range in.Workers {
		if w.PoolID == in.PoolID && slices.Contains(in.Victims, w.ID) && IsWorkerReady(w) {
			ready++
		}
	}
	return ready
}

// validate returns an error naming the first invalid field of in.
func (in ScaleDownPlanInput) validate() error {
	switch {
	case in.PoolID == "":
		return errors.New("ScaleDownPlanInput.PoolID is empty; pass the IBMCloudManagedMachinePool's status.poolID")
	case len(in.Zones) == 0:
		return errors.New("ScaleDownPlanInput.Zones is empty; pass the zones of IBM's pool and of spec.zones")
	case in.SizePerZone < 0 || in.Desired < 0:
		return fmt.Errorf("ScaleDownPlanInput has SizePerZone %d and Desired %d; want IBM's workerCount and replicas per "+
			"zone, neither negative", in.SizePerZone, in.Desired)
	}
	for i, zone := range in.Zones {
		if slices.Contains(in.Zones[:i], zone) {
			return fmt.Errorf("ScaleDownPlanInput.Zones names zone %s twice; pass each zone once", zone)
		}
	}
	return nil
}

// planNewScaleDown chooses the victims of a new scale-down to Desired. It is PlanScaleDown's case without victims.
//
// Parameters:
//   - in: the validated input.
//   - perZone: the counts of scaleDownZoneCounts.
func planNewScaleDown(in ScaleDownPlanInput, perZone map[string]scaleDownZone) (ScaleDownPlan, error) {
	if in.Desired >= in.SizePerZone {
		return ScaleDownPlan{Target: in.SizePerZone}, nil
	}
	victims := []string{}
	for _, zone := range in.Zones {
		// CAPIBM's order applies within a zone, so a choice per zone gives each zone its own number of victims.
		zoneVictims, err := SelectScaleDownVictims(in.Workers, in.PoolID, []string{zone}, perZone[zone].removals(in.Desired))
		if err != nil {
			return ScaleDownPlan{}, err
		}
		victims = append(victims, zoneVictims...)
	}
	slices.Sort(victims)
	in.Victims = victims
	return ScaleDownPlan{
		Victims:       victims,
		Target:        in.Desired,
		TriggerActive: len(victims) > 0,
		RemovedReady:  readyVictims(in),
	}, nil
}

// scaleDownZone counts one zone of the pool: the workers IBM does not list as deleted, and the victims among them.
type scaleDownZone struct {
	workers, victims int
}

// removals returns how many workers the zone holds above target: the workers a scale-down to target removes there.
// target is the size per zone the pool keeps.
func (z scaleDownZone) removals(target int64) int {
	return int(max(int64(z.workers)-target, 0))
}

// scaleDownZoneCounts counts the pool's workers and victims in every zone of in.Zones. A worker of another pool or
// zone, or one IBM lists as deleted, is not counted. in is the validated input.
func scaleDownZoneCounts(in ScaleDownPlanInput) map[string]scaleDownZone {
	perZone := make(map[string]scaleDownZone, len(in.Zones))
	for _, zone := range in.Zones {
		perZone[zone] = scaleDownZone{}
	}
	for _, w := range in.Workers {
		counts, inPool := perZone[w.Zone]
		if !inPool || w.PoolID != in.PoolID || w.ActualState == WorkerStateDeleted {
			continue
		}
		counts.workers++
		if slices.Contains(in.Victims, w.ID) {
			counts.victims++
		}
		perZone[w.Zone] = counts
	}
	return perZone
}

// victimsComplete reports whether every zone has exactly as many victims as it holds workers above target: fewer would
// leave the zone above the size the final resize asks for, so that IBM's resize would pick an undrained worker there;
// more would take the zone below the size of the others.
//
// Parameters:
//   - perZone: the counts of scaleDownZoneCounts.
//   - target: the size per zone the pool keeps.
func victimsComplete(perZone map[string]scaleDownZone, target int64) bool {
	for _, counts := range perZone {
		if counts.victims != counts.removals(target) {
			return false
		}
	}
	return true
}

// scaleDownZones returns the zones of the IBM pool a scale-down covers, sorted, each once: every zone IBM lists for the
// pool, plus spec.zones. IBM's resize, which the scale-down sends last, sets the size of every zone of its pool, which
// for a hand-made pool the object took over by name can be more zones than spec.zones lists (zonesNote only reports
// the difference); spec.zones is added so that a pool listing that leaves out a zone never hides that zone's workers
// from the choice. A zone too many costs nothing: a zone without workers of the pool gets no victim.
//
// Parameters:
//   - pool: the IBM pool.
//   - object: the IBMCloudManagedMachinePool.
func scaleDownZones(pool *kubernetesservice.WorkerPool, object *infrav1.IBMCloudManagedMachinePool) []string {
	zones := poolZoneNames(object)
	for _, z := range pool.Zones {
		if z.ID != "" {
			zones = append(zones, z.ID)
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones)
}

// workloadNodes is the workload cluster as one pool reconcile sees it.
type workloadNodes struct {
	// client is the workload cluster's client from ClusterCache; nil while ClusterCache is not connected.
	client client.Client
	// nodes are every Node of the workload cluster; nil while not connected.
	nodes []corev1.Node
}

// readWorkloadNodes reads every Node of the workload cluster through ClusterCache (Nodes are cached there). A workload
// cluster that is not connected is no error: the result then has no client, and every step that needs one waits
// (WaitingForWorkloadCluster). ctx is the reconcile context.
func (s *MachinePoolScope) readWorkloadNodes(ctx context.Context) (workloadNodes, error) {
	workload, err := s.params.ClusterCache.GetClient(ctx, client.ObjectKeyFromObject(s.Cluster))
	if errors.Is(err, clustercache.ErrClusterNotConnected) {
		return workloadNodes{}, nil
	}
	if err != nil {
		return workloadNodes{}, fmt.Errorf("getting the workload cluster client of Cluster %s: %w", s.Cluster.Name, err)
	}
	nodes := &corev1.NodeList{}
	if err := workload.List(ctx, nodes); err != nil {
		return workloadNodes{}, fmt.Errorf("listing the Nodes of Cluster %s: %w", s.Cluster.Name, err)
	}
	return workloadNodes{client: workload, nodes: nodes.Items}, nil
}

// markedWorkers returns the sorted IDs of the pool's workers whose Node carries this pool's drain-owner marker. With
// status.disruption empty they are the victims of a removal whose status was lost (a clusterctl move, a status patch
// that never landed), which DecideDisruptionStep resumes from the Node markers instead of starting over or leaving the
// Nodes cordoned (ResumeFromNodeMarkers).
//
// Parameters:
//   - view: the workload cluster's Nodes; none while not connected.
//   - poolID: the IBM pool ID.
//   - workers: every worker of the cluster from this reconcile's listing.
func (s *MachinePoolScope) markedWorkers(view workloadNodes, poolID string, workers []kubernetesservice.Worker) ([]string, error) {
	if len(view.nodes) == 0 {
		return nil, nil
	}
	account, err := AccountIDFromCRN(s.ControlPlane.Status.ClusterCRN)
	if err != nil {
		return nil, fmt.Errorf("finding the Nodes of pool %s: %w", s.Pool.Spec.PoolName, err)
	}
	byProviderID := map[string]string{}
	for _, w := range workers {
		if w.PoolID == poolID && w.ActualState != WorkerStateDeleted {
			byProviderID[ProviderID(account, s.ControlPlane.Status.ClusterID, w.ID)] = w.ID
		}
	}
	var marked []string
	for i := range view.nodes {
		node := &view.nodes[i]
		if id, found := byProviderID[node.Spec.ProviderID]; found && hasDrainOwner(node, s.Pool) {
			marked = append(marked, id)
		}
	}
	slices.Sort(marked)
	return slices.Compact(marked), nil
}

// scaleDown is one reconcile of the ScaleDown removal: what was observed, the plan, and the handles that carry out the
// step DecideDisruptionStep chooses. The steps every removal shares (recording status.disruption, the drain, the IBM
// call and the hold after a refusal) are its runner's (removal_runner.go), which the pool deletion uses too.
type scaleDown struct {
	s       *MachinePoolScope
	clients *poolClients
	pool    *kubernetesservice.WorkerPool
	workers []kubernetesservice.Worker
	desired int64

	// chosen is PlanChosenRemoval's answer for this reconcile while the plan has victims: which victims still need their
	// removeWorker, whether they are removed, and whether the pool is then resized.
	chosen ChosenRemovalStep
	// account is the IBM account of the cluster, for provider IDs.
	account string
	// workload is the workload cluster's Nodes; no client while not connected.
	workload workloadNodes
	// plan is PlanScaleDown's answer of this reconcile.
	plan ScaleDownPlan
	// token is the Cluster's disruption token; nil while the plan has no victims.
	token *DisruptionToken
	// runner carries out the shared removal steps with the plan's victims; newScaleDown builds it.
	runner *removalRunner
}

// scaleDownInput are the observations reconcileSize hands to the scale-down.
type scaleDownInput struct {
	// clients are this reconcile's IBM clients.
	clients *poolClients
	// pool is the IBM pool.
	pool *kubernetesservice.WorkerPool
	// workers are every worker of the cluster from this reconcile's listing.
	workers []kubernetesservice.Worker
	// desired is the size per zone the MachinePool asks for.
	desired int64
	// workload is the workload cluster's Nodes.
	workload workloadNodes
	// marked are the pool's workers that carry this pool's drain-owner marker (markedWorkers).
	marked []string
	// triggerGone treats the scale-down as no longer wanted (TriggerActive false), whatever desired says: a failing
	// pool guard leaves the MachinePool without a valid size (reconcileGuardBlocked).
	triggerGone bool
}

// reconcileScaleDown runs one step of the scale-down: a new one when the MachinePool asks for fewer workers per zone
// than IBM's pool has, or the one in flight (status.disruption, or this pool's Node markers when the status was lost).
// Every IBM call goes through the clients of the scope's ibm, which resolves the identity lazily from the Cluster's
// IBMCloudManagedCluster. ctx is the reconcile context; in are the observations of reconcileSize.
func (s *MachinePoolScope) reconcileScaleDown(ctx context.Context, in scaleDownInput) Outcome {
	sd, err := s.newScaleDown(in)
	if err != nil {
		return Transient(err)
	}
	if len(sd.plan.Victims) > 0 {
		return sd.run(ctx)
	}
	// No victim: no removal of this pool is in flight, and the resize without victims takes no token.
	if err := s.releaseIdleToken(ctx, in.workload, in.marked); err != nil {
		return Transient(err)
	}
	if in.triggerGone {
		// A failing guard blocks every IBM mutation (PoolGuardResult), and the resize without victims is one.
		return s.reportReadiness(in.pool, in.workers, in.desired)
	}
	return sd.resizeWithoutVictims(ctx)
}

// releaseIdleToken gives the Cluster's disruption token back when this pool holds it while no worker removal of the pool
// is in flight: status.disruption is empty and no Node carries this pool's drain-owner marker. A removal takes the token
// right before its first cordon and records itself only with that cordon; when the cordon fails, or the controller
// stops, or the status patch is lost in between, nothing records the removal, and once its reason goes away (the
// MachinePool's replicas restored, the worker no longer due) no removal step runs again to release the token. Every other
// pool of the Cluster would then wait for it in WaitingForDisruptionToken until a human deleted the Lease. Release is a
// no-op when another pool or no pool holds the token, so the idle paths call this on every reconcile, at the cost of one
// read of the Lease. While the workload cluster is not connected the markers cannot be read, so a removal whose status
// was lost cannot be ruled out and the token is kept, which fails closed.
//
// Parameters:
//   - ctx is the reconcile context.
//   - workload is the workload cluster as this reconcile read it (readWorkloadNodes); no client while not connected.
//   - marked are the pool's workers whose Nodes carry this pool's drain-owner marker (markedWorkers).
func (s *MachinePoolScope) releaseIdleToken(ctx context.Context, workload workloadNodes, marked []string) error {
	if workload.client == nil || s.Pool.Status.Disruption.Operation != "" || len(marked) > 0 {
		return nil
	}
	return s.releaseToken(ctx)
}

// newScaleDownInput gathers what the scale-down reads besides IBM's listings: the workload cluster's Nodes and the
// pool's workers whose Nodes carry this pool's drain-owner marker, which reveal a scale-down whose status was lost.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - pool is the IBM pool.
//   - workers are every worker of the cluster from this reconcile's listing.
//   - desired is the size per zone the MachinePool asks for.
func (s *MachinePoolScope) newScaleDownInput(ctx context.Context, clients *poolClients, pool *kubernetesservice.WorkerPool,
	workers []kubernetesservice.Worker, desired int64) (scaleDownInput, error) {
	view, err := s.readWorkloadNodes(ctx)
	if err != nil {
		return scaleDownInput{}, err
	}
	marked, err := s.markedWorkers(view, pool.ID, workers)
	if err != nil {
		return scaleDownInput{}, err
	}
	return scaleDownInput{clients: clients, pool: pool, workers: workers, desired: desired, workload: view, marked: marked}, nil
}

// reconcileGuardBlocked reports a failing pool guard (PoolGuards) once no scale-down of this pool is in flight. A
// scale-down in flight (status.disruption, or this pool's drain-owner markers when the status was lost) first runs on
// with its trigger treated as gone: the MachinePool asks for no valid size, so the scale-down is no longer wanted.
// Before the IBM call it is aborted (uncordon, NodeUncordoned, token released); after the call it follows IBM to its
// end. With TriggerActive false DecideDisruptionStep never decides StepCallIBM, so no removal starts for the invalid
// spec. A removal IBM has taken still ends as it must: the removeWorker calls of drained victims that IBM has not taken
// yet when it took others (partlyTaken: the zones it took a worker from stay short until the removal ends), then the
// resize to the size the pool's zones then hold (completeChosen). The resize neither adds nor removes a worker and does
// not follow the MachinePool's size, and without it the pool would keep its old size with auto-rebalance off, so that
// IBM would never refill the zones if the spec went back to that size. Returning the guard's Terminal outcome right
// away instead would freeze the scale-down with its Nodes cordoned and excluded from load balancers and the Cluster's
// disruption token held, blocking every other
// pool, until a human fixes the spec. While the scale-down runs, the guard's message is added to its WorkerPoolReady
// messages; once it ended, the guard is reported alone. A worker replace in flight is settled the same way by its own
// flow (settleReplace).
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - pool is the IBM pool.
//   - workers are every worker of the cluster from this reconcile's listing.
//   - guards is PoolGuards' answer; it is blocked.
func (s *MachinePoolScope) reconcileGuardBlocked(ctx context.Context, clients *poolClients, pool *kubernetesservice.WorkerPool,
	workers []kubernetesservice.Worker, guards PoolGuardResult) Outcome {
	inFlight := s.Pool.Status.Disruption.Operation
	if inFlight == "" {
		// A surge cycle whose status was lost is rebuilt first, as in reconcileSize.
		if outcome, held := s.resumeSurgeFromAnnotation(pool, workers); held {
			return outcome
		}
		inFlight = s.Pool.Status.Disruption.Operation
	}
	if inFlight == infrav1.WorkerDisruptionOperationSurge {
		return s.settleSurge(ctx, clients, pool, workers, guards)
	}
	if inFlight != "" && inFlight != infrav1.WorkerDisruptionOperationScaleDown && inFlight != infrav1.WorkerDisruptionOperationReplace {
		return s.guardOutcome(guards)
	}
	input, err := s.newScaleDownInput(ctx, clients, pool, workers, guards.DesiredSizePerZone)
	if err != nil {
		return Transient(err)
	}
	if inFlight == infrav1.WorkerDisruptionOperationReplace {
		return s.settleReplace(ctx, input, guards)
	}
	if inFlight == "" && len(input.marked) == 0 {
		if err := s.releaseIdleToken(ctx, input.workload, input.marked); err != nil {
			return Transient(err)
		}
		return s.guardOutcome(guards)
	}
	input.triggerGone = true
	notes := s.notes
	s.addNote(guards.Message)
	outcome := s.reconcileScaleDown(ctx, input)
	if outcome.Kind == OutcomeTransient || s.Pool.Status.Disruption.Operation != "" {
		return outcome
	}
	// The scale-down ended: the guard is reported once, not also as a note of its own message.
	s.notes = notes
	return s.guardOutcome(guards)
}

// removalHeldNote returns a WorkerPoolReady note when a guard that stops every IBM call (PoolNameConflict) meets a
// worker removal of this pool in flight, else "". Without IBM's listing the removal can neither be followed nor safely
// given up (IBM may be removing its victims), so it waits as it is; the note tells the operator that resolving the
// conflict also releases the Nodes and the Cluster's disruption token.
//
// Parameters:
//   - guards is PoolGuards' answer.
func (s *MachinePoolScope) removalHeldNote(guards PoolGuardResult) string {
	operation := s.Pool.Status.Disruption.Operation
	if !guards.StopsPublication || operation == "" {
		return ""
	}
	return fmt.Sprintf("the %s removal of this pool is in flight; while the conflict lasts CAPIBM makes no IBM call, so its "+
		"Nodes stay cordoned and the Cluster's disruption token stays held", operation)
}

// newScaleDown observes the scale-down: the victims (recorded, rebuilt from the Node markers, or chosen), the plan, the
// runner with, while the workload cluster is connected, its drain step, and, when the plan has victims, IBM's progress
// (PlanChosenRemoval) and the token. in are the observations of reconcileSize.
func (s *MachinePoolScope) newScaleDown(in scaleDownInput) (*scaleDown, error) {
	sd := &scaleDown{s: s, clients: in.clients, pool: in.pool, workers: in.workers, desired: in.desired, workload: in.workload}
	victims, resumed := s.Pool.Status.Disruption.WorkerIDs, false
	if s.Pool.Status.Disruption.Operation == "" {
		victims, resumed = in.marked, len(in.marked) > 0
	}
	plan, err := PlanScaleDown(ScaleDownPlanInput{Workers: in.workers, PoolID: in.pool.ID, Zones: scaleDownZones(in.pool, s.Pool),
		SizePerZone: in.pool.SizePerZone, Desired: in.desired, Victims: victims})
	if err != nil {
		return nil, fmt.Errorf("planning the scale-down of pool %s: %w", s.Pool.Spec.PoolName, err)
	}
	sd.plan = plan
	if in.triggerGone {
		sd.plan.TriggerActive = false
	}
	if sd.account, err = AccountIDFromCRN(s.ControlPlane.Status.ClusterCRN); err != nil {
		return nil, fmt.Errorf("finding the Nodes of pool %s: %w", s.Pool.Spec.PoolName, err)
	}
	if len(plan.Victims) > 0 {
		// Before the runner: its call depends on how far IBM is (newRunner).
		if err := sd.followChosen(); err != nil {
			return nil, err
		}
	}
	if sd.runner, err = sd.newRunner(); err != nil {
		return nil, err
	}
	// The victims come from this pool's Node markers because status.disruption was lost.
	sd.runner.resumed = resumed
	if len(plan.Victims) == 0 {
		return sd, nil
	}
	if sd.token, err = s.disruptionToken(); err != nil {
		return nil, err
	}
	return sd, nil
}

// newRunner builds the scale-down's runner (removal_runner.go): the plan's victims and their Nodes; the IBM call the
// scale-down sends next, which is the removal of the victims by name (removeChosenCall), the final resize to the size
// the zones hold once IBM lists every victim removed (completeChosen), or, for a plan without victims, the resize
// without victims (resizeWithoutVictims); reports on WorkerPoolReady in the scale-down's words (reportReady), IBM's
// refusal recorded there with the fixed message of that call (refusalMessage, or settleRefusalMessage for the final
// resize), which only a refusal writes (lastCallRefused tells it apart from the pre-call gate's capacity hold that
// way); and the cluster state the control plane observed, for the cluster-state gate. The runner's call must be the call
// the scale-down sends in this phase: its refusal hold and recordedCallError find IBM's earlier answer by that call's
// action and refusal message, so with another call there a refusal would be reported over on the next reconcile. It
// reads sd.chosen, so followChosen runs first when the plan has victims.
func (sd *scaleDown) newRunner() (*removalRunner, error) {
	clusterID := sd.s.ControlPlane.Status.ClusterID
	call, message := sd.removeChosenCall(), refusalMessage
	switch {
	case len(sd.plan.Victims) == 0:
		call = sd.resizeCall(sd.desired)
	case sd.chosen.Progress.Removed && sd.chosen.Progress.Removing:
		call, message = sd.resizeCall(sd.chosen.SettleSize), settleRefusalMessage
	}
	return newRemovalRunner(removalRunnerInput{
		scope: sd.s, clients: sd.clients, pool: sd.pool,
		operation: infrav1.WorkerDisruptionOperationScaleDown, victims: sd.plan.Victims, clusterState: sd.s.ControlPlane.Status.State,
		call: call,
		refusal: refusalRecord{condition: infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition, status: metav1.ConditionFalse,
			message: message},
		report: sd.reportReady, workload: sd.workload.client,
		victimNodes: VictimNodes(sd.workload.nodes, sd.account, clusterID, sd.plan.Victims),
	})
}

// resizeCall is a resize of the pool to target workers per zone. The scale-down sends it only to a size that no zone of
// the pool holds more listed workers than, so that IBM's resize removes no worker: the final resize after the removal
// by name (completeChosen, ChosenRemovalStep.SettleSize) and the resize without victims (resizeWithoutVictims). It
// never sends allowSingleOpenShiftWorker (kubernetesservice.ResizeWorkerPool leaves it unset).
//
// Parameters:
//   - target is the size per zone the resize asks IBM for.
func (sd *scaleDown) resizeCall(target int64) removalCall {
	clusterID, poolID, kubernetes := sd.s.ControlPlane.Status.ClusterID, sd.pool.ID, sd.clients.kubernetes
	resourceGroupID := sd.s.InfraCluster.Spec.ResourceGroup.ID
	return removalCall{
		op:     kubernetesservice.OpResizeWorkerPool,
		action: fmt.Sprintf("shrinking worker pool %s of IBM cluster %s to %d workers per zone", sd.pool.Name, clusterID, target),
		send: func(ctx context.Context) error {
			return kubernetes.ResizeWorkerPool(ctx, clusterID, resourceGroupID, poolID, target)
		},
	}
}

// removeChosenCall is the scale-down's IBM call of StepCallIBM: one RemoveWorker per victim that IBM is not removing yet
// in this reconcile's listing (ChosenRemovalStep.Remove), in ID order, so that a call repeated after a partial failure
// sends only what is missing. A 404 does not stop the call, so the next victim is still sent: IBM answers 404 E0117 for
// a worker it already deleted and 404 E0011 for a worker ID it does not know (observed on IBM Cloud 2026-11-26, IKS
// 1.36 in eu-de). A 404 is never taken as the removal, though: every later reconcile reads the victims from IBM's
// listing again (PlanChosenRemoval), and a victim IBM still lists with no removal DisruptionSettleDelay after the call
// was not taken, so the scale-down goes back to this call for it (retakeUntaken). A repeated removeWorker of a worker
// IBM is already removing was answered 204 and changed nothing (same observation).
// Any other answer stops the call there and is returned, and DisruptionCallOutcome maps it (a refusal holds with the
// Nodes cordoned). IBM applies no cluster minimum to removeWorker (it removed a cluster's last worker, same
// observation), so the call relies on the pre-call gate (CheckDisruption's capacity rule, evaluated in the same
// reconcile with this listing and the exact ready capacity of the victims). The workers are drained before, as for
// every removal: IBM's own drain on removeWorker is never relied on (confirmed by the IKS API team, 2026-11-23, for
// IBM's drain on a replace). Every removeWorker is preceded by the persisted ibmRequestTime of the runner's sendCall,
// so a restart never sends one twice within DisruptionSettleDelay.
func (sd *scaleDown) removeChosenCall() removalCall {
	clusterID, kubernetes := sd.s.ControlPlane.Status.ClusterID, sd.clients.kubernetes
	resourceGroupID := sd.s.InfraCluster.Spec.ResourceGroup.ID
	return removalCall{
		op: kubernetesservice.OpRemoveWorker,
		action: fmt.Sprintf("removing the chosen %s of worker pool %s of IBM cluster %s", listWorkers(sd.plan.Victims),
			sd.pool.Name, clusterID),
		send: func(ctx context.Context) error {
			for _, id := range sd.chosen.Remove {
				err := kubernetes.RemoveWorker(ctx, clusterID, resourceGroupID, id)
				if err != nil && kubernetesservice.Classify(kubernetesservice.OpRemoveWorker, err) != kubernetesservice.ClassNotFound {
					return err
				}
			}
			return nil
		},
	}
}

// publishedVictims returns the victims whose provider ID is still in spec.providerIDList after this reconcile's
// BuildProviderIDList, sorted as the plan's victims are.
func (sd *scaleDown) publishedVictims() []string {
	var published []string
	for _, id := range sd.plan.Victims {
		if slices.Contains(sd.s.Pool.Spec.ProviderIDList, ProviderID(sd.account, sd.s.ControlPlane.Status.ClusterID, id)) {
			published = append(published, id)
		}
	}
	return published
}

// followChosen reads IBM's listing for the scale-down (PlanChosenRemoval): which victims still need their removeWorker,
// whether they are removed, and whether the pool is then resized.
func (sd *scaleDown) followChosen() error {
	step, err := PlanChosenRemoval(ChosenRemovalInput{Workers: sd.workers, PoolID: sd.pool.ID, Zones: scaleDownZones(sd.pool, sd.s.Pool),
		Victims: sd.plan.Victims, StillPublished: sd.publishedVictims(), PoolSizePerZone: sd.pool.SizePerZone,
		IBMRequestTime: sd.s.Pool.Status.Disruption.IBMRequestTime.Time, TransitionalSince: sd.s.firstSeen})
	if err != nil {
		return fmt.Errorf("following the removal of the chosen workers of pool %s: %w", sd.s.Pool.Spec.PoolName, err)
	}
	sd.chosen = step
	return nil
}

// callNotTaken is DisruptionObservation.CallNotTaken for the scale-down: IBM's listing shows, DisruptionSettleDelay or
// more after the call, that IBM never took it. IBM's pool keeps its size on a removal by name, so the evidence is the
// victims themselves: none of them is being removed (lifecycle.pendingOperation, deleting, deleted) or gone. Observed on
// IBM Cloud 2026-11-26 (IKS 1.36, eu-de): IBM set the removed worker's pendingOperation to "delete" (and desiredState to
// "deleted") before the listing right after removeWorker's 204, for a deployed and for a still provisioning worker, so a
// removal IBM accepted shows at once, ahead of the work IBM may queue for hours during a large disruption (it retries an accepted call until it is done). When
// IBM took some victims but not all, the call is neither "not taken" nor finished: partlyTaken completes it.
func (sd *scaleDown) callNotTaken() bool {
	return sd.settledAfterCall() && len(sd.chosen.Remove) == len(sd.plan.Victims)
}

// settledAfterCall reports whether the removal call was sent and at least DisruptionSettleDelay has passed since, so
// that IBM's listing shows every removal IBM took (callNotTaken).
func (sd *scaleDown) settledAfterCall() bool {
	sent := sd.s.Pool.Status.Disruption.IBMRequestTime.Time
	return !sent.IsZero() && !sd.s.params.Clock.Now().Before(sent.Add(DisruptionSettleDelay))
}

// partlyTaken reports whether the removal call was sent and IBM's listing shows that IBM is removing, or has removed,
// some victims but not every one: a victim IBM still lists with no removal (ChosenRemovalStep.Remove) next to one that
// is being removed or gone. That happens when the call stopped after a first removeWorker (a server error, a 429, a
// timeout or a restart between two of its removeWorker calls), when IBM answered 404 for a victim it still lists, or
// when a victim was removed out of band. Such a scale-down is committed: it can no longer be undone, because IBM keeps
// the pool's size per zone on a removal by name and turns auto-rebalance off in the victim's zone (observed on IBM
// Cloud 2026-11-26, IKS 1.36 in eu-de), so the zone it took a worker from stays one worker short for good. Only the
// rest of the removal and the final resize to the size the zones then hold bring the pool back to balanced zones with
// auto-rebalance on; the normal flow then grows it again if the MachinePool asks for more. So a partly taken scale-down
// counts as wanted (triggerActive) whatever spec.replicas or a failing pool guard say: the missing removeWorker calls
// of victims that are already drained are sent (no earlier than DisruptionSettleDelay after the last attempt, behind the
// pre-call gate), and the scale-down then runs to its end. Giving up instead would leave the drained victims cordoned
// and the Cluster's disruption token held for ever, waiting for IBM to remove workers it was never asked to remove.
func (sd *scaleDown) partlyTaken() bool {
	return !sd.s.Pool.Status.Disruption.IBMRequestTime.IsZero() && len(sd.chosen.Remove) > 0 &&
		len(sd.chosen.Remove) < len(sd.plan.Victims)
}

// triggerActive is DisruptionObservation.TriggerActive for the scale-down: the plan's trigger (ScaleDownPlan.
// TriggerActive, false under a failing pool guard), or a removal IBM has partly taken, which is completed
// (partlyTaken).
func (sd *scaleDown) triggerActive() bool {
	return sd.plan.TriggerActive || sd.partlyTaken()
}

// retakeUntaken reports whether a scale-down recorded in phase WaitingForRemoval goes back to its call for victims IBM
// never took: the call is DisruptionSettleDelay or more old and IBM still lists a victim with no removal
// (ChosenRemovalStep.Remove). A removal IBM accepts shows at once (callNotTaken), so such a victim was not removed by
// the call: for example IBM answered 404 E0011 ("unknown worker") for a worker its listing still shows, which
// removeChosenCall does not stop on. Waiting in WaitingForRemoval, which only reads whether the victims are removed,
// would then wait for ever with the Nodes cordoned and the token held. Back in WaitingForIBM, DecideDisruptionStep
// sends the removal again for those victims only (behind the drain re-check and the pre-call gate), or, when IBM took
// no victim at all and the scale-down is no longer wanted, gives it up (CallNotTaken).
func (sd *scaleDown) retakeUntaken() bool {
	return sd.s.Pool.Status.Disruption.Phase == infrav1.WorkerDisruptionPhaseWaitingForRemoval && sd.settledAfterCall() &&
		len(sd.chosen.Remove) > 0
}

// completeChosen carries out StepComplete of a scale-down that removed chosen workers: every victim is removed, and
// before the token is released the pool is resized to the size its zones hold (ChosenRemovalStep.SettleSize). The
// resize removes no worker, because no zone holds more, keeps IBM's size equal to what the pool holds (IBM keeps the
// size per zone on a removal by name), and turns the pool's auto-rebalance back on, which the removals turned off. The
// resize is sent no earlier than DisruptionSettleDelay after the removal call and at most once per DisruptionSettleDelay
// (lastDisruptionTime, persisted before each call) until IBM's pool shows it; then the scale-down finishes. The wait
// after the removal call keeps the resize behind any lag of IBM's worker listing: a worker IBM created meanwhile and
// did not list yet would not be counted in SettleSize, and the resize could then remove it. Observed on IBM Cloud
// 2026-11-26 (IKS 1.36, eu-de): the victims were deleted 42 to 51 seconds after removeWorker, and a resize to the size
// the zones held, sent between about 1 and 55 seconds after the removal calls, removed no worker in 3 of 3 runs.
// Workers IBM created or removed on its own meanwhile are reported once (reportChosenSurprises).
//
// IBM's answer to the resize keeps its report until the resize is sent again: a refusal (E1437, settleRefusalMessage)
// or an answer the common error handling reported (IBMAPIError, for example a 403 for a missing role) is held through
// the rest of DisruptionSettleDelay as the removal call's answer is (refusalHold, which finds it because the runner's
// call is this resize, newRunner), so that WorkerPoolReady does not flip to Resizing on the reconcile that the status
// patch of the answer triggers. An autoscaled pool gets no resize: IBM's cluster autoscaler owns its size (the pool flow
// then reports ExternallyAutoscaled), and IBM would refuse the resize with the autoscaled 403 on every attempt, holding
// the token for ever. ctx is the reconcile context; d is the decision.
func (sd *scaleDown) completeChosen(ctx context.Context, d DisruptionDecision) Outcome {
	step := sd.chosen
	if step.Done {
		return sd.finish(ctx, "")
	}
	if sd.pool.AutoscaleEnabled {
		return sd.finish(ctx, "")
	}
	reason := ReasonResizing
	now, last := sd.s.params.Clock.Now(), sd.s.Pool.Status.LastDisruptionTime.Time
	if state := sd.runner.clusterStateCheck(); !state.Allowed {
		d.Reason, d.Message = state.Reason, state.Message+"; the chosen workers are removed and the pool is resized once it allows"
		return sd.runner.wait(d, IntervalGuarded)
	}
	if !last.IsZero() && now.Before(last.Add(DisruptionSettleDelay)) {
		if hold, held := sd.runner.refusalHold(d); held {
			return sd.runner.wait(hold, IntervalGuarded)
		}
		d.Reason, d.Message = reason, fmt.Sprintf("the chosen workers are removed; IBM's pool is resized to %d workers per zone, "+
			"which removes no worker, from %s", step.SettleSize, last.Add(DisruptionSettleDelay).UTC().Format(time.RFC3339))
		return sd.runner.wait(d, IntervalPoolTransition)
	}
	sd.s.Pool.Status.LastDisruptionTime = metav1.NewTime(now)
	d.Reason, d.Message = reason, fmt.Sprintf("the chosen workers are removed; asking IBM for %d workers per zone, which the "+
		"zones hold, so the resize removes no worker and turns the pool's auto-rebalance back on", step.SettleSize)
	sd.runner.report(d)
	result, outcome, done := sd.runner.sendCall(ctx, sd.resizeCall(step.SettleSize))
	switch {
	case done:
		return outcome
	case result.Decision.Step == StepHold:
		d.Reason, d.Message = result.Decision.Reason, settleRefusalMessage(result.Decision.Reason)
		return sd.runner.wait(d, IntervalGuarded)
	}
	return NotDone(IntervalPoolTransition, string(reason))
}

// reportChosenSurprises emits the Warning event UnexpectedScaleDownVictim once when IBM's listing shows workers of the
// pool that IBM created or removed on its own after the removal of the chosen workers began
// (ChosenRemovalStep.ReAdded, Unexpected). Nothing is done about them: a worker IBM created is counted by the final
// resize, which therefore still removes no worker, and the next scale-down removes it; a worker IBM removed was not
// CAPIBM's to drain. The WorkerPoolReady message names them for as long as they show (chosenSurprises), which is also
// the record that keeps the event from repeating. ctx is the reconcile context.
func (sd *scaleDown) reportChosenSurprises(ctx context.Context) {
	note := sd.chosenSurprises()
	if note == "" {
		return
	}
	if ready := conditions.Get(sd.s.Pool, infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyCondition); ready != nil &&
		strings.Contains(ready.Message, note) {
		return
	}
	sd.s.params.Recorder.Event(sd.s.Pool, corev1.EventTypeWarning, EventUnexpectedScaleDownVictim,
		fmt.Sprintf("scale-down of pool %s removing %s: %s", sd.s.Pool.Spec.PoolName, listWorkers(sd.plan.Victims), note))
	ctrl.LoggerFrom(ctx).Info("IBM changed workers of the pool outside the scale-down of chosen workers", "victims",
		sd.plan.Victims, "created", sd.chosen.ReAdded, "removed", sd.chosen.Unexpected)
}

// chosenSurprises returns the note on workers of the pool that IBM created or removed on its own during a removal of
// chosen workers (ChosenRemovalStep.ReAdded, Unexpected), or "" when there are none. It is deterministic.
func (sd *scaleDown) chosenSurprises() string {
	var parts []string
	if len(sd.chosen.ReAdded) > 0 {
		parts = append(parts, fmt.Sprintf("IBM created %s after the removal began, although a removal by name turns the "+
			"pool's auto-rebalance off; the final resize keeps it, and the next scale-down removes it", listWorkers(sd.chosen.ReAdded)))
	}
	if len(sd.chosen.Unexpected) > 0 {
		parts = append(parts, fmt.Sprintf("IBM also removes %s, which CAPIBM did not choose and did not drain",
			listWorkers(sd.chosen.Unexpected)))
	}
	return strings.Join(parts, "; ")
}

// run observes, decides and carries out one step of the scale-down. ctx is the reconcile context.
func (sd *scaleDown) run(ctx context.Context) Outcome {
	o, err := sd.observation(ctx)
	if err != nil {
		return Transient(err)
	}
	for range maxScaleDownDecisions {
		decision, err := DecideDisruptionStep(o)
		if err != nil {
			return Transient(err)
		}
		if decision.Step != StepAcquireToken {
			return sd.apply(ctx, decision)
		}
		status, err := sd.token.Acquire(ctx)
		if err != nil {
			return Transient(err)
		}
		o.Token = status.State
		if o.Drain, err = sd.runner.checkDrain(ctx, o); err != nil {
			return Transient(err)
		}
	}
	return Transient(errors.New("managed: the scale-down did not settle on a step (programming error)"))
}

// observation is what DecideDisruptionStep reads for the scale-down. ctx is the reconcile context.
func (sd *scaleDown) observation(ctx context.Context) (DisruptionObservation, error) {
	tokenStatus, err := sd.token.Status(ctx)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The drain-owner markers of a pool that no longer exists hold no drain: they are left out of the gate, and the drain
	// step takes them over on a victim Node.
	owners, err := sd.runner.drainingPools(ctx, sd.token, sd.workload.nodes)
	if err != nil {
		return DisruptionObservation{}, err
	}
	gate, err := sd.check(false)
	if err != nil {
		return DisruptionObservation{}, err
	}
	// The pre-call gate reads the IBM cluster state again before CheckDisruption without the settle delay: the Gated step
	// reads it only before the first cordon, and a long drain can outlive it. A cluster that turned scaled_down or
	// unsupported meanwhile gets no resize, because IBM's refusal would otherwise be classified as an invalid
	// configuration (PoolMutationAllowed).
	preCall, err := sd.runner.preCallGate(sd.check)
	if err != nil {
		return DisruptionObservation{}, err
	}
	disruption := sd.s.Pool.Status.Disruption
	phase := disruption.Phase
	if sd.retakeUntaken() {
		// IBM never took the call for some victims: the removal is before its call again for them.
		phase = infrav1.WorkerDisruptionPhaseWaitingForIBM
	}
	o := DisruptionObservation{
		Operation:             infrav1.WorkerDisruptionOperationScaleDown,
		Phase:                 phase,
		ResumeFromNodeMarkers: sd.runner.resumed,
		Now:                   sd.s.params.Clock.Now(),
		IBMRequestTime:        disruption.IBMRequestTime.Time,
		LastCallRefused:       sd.lastCallRefused(),
		CallNotTaken:          sd.callNotTaken(),
		TriggerActive:         sd.triggerActive(),
		Token:                 tokenStatus.State,
		// As for the pool deletion, a scale-down that needs nothing from the workload cluster (both exclusion annotations)
		// counts it as reachable, so that an unreachable workload cluster does not hold it.
		WorkloadClusterConnected: sd.runner.drain != nil || sd.needsNoWorkloadCluster(),
		Gates: DisruptionGates{
			ClusterStateAllows: sd.runner.clusterStateCheck().Allowed,
			Disruption:         gate,
			Autoscaled:         sd.pool.AutoscaleEnabled,
			OtherDrainOwners:   owners,
		},
		PreCallGate: preCall,
		IBM:         sd.chosen.Progress,
	}
	o.Drain, err = sd.runner.checkDrain(ctx, o)
	return o, err
}

// needsNoWorkloadCluster reports whether the scale-down can run without the workload cluster: with both exclusion
// annotations nothing is cordoned, evicted or waited for, which makes the two annotations the way to scale down a pool
// whose workload cluster cannot be reached.
func (sd *scaleDown) needsNoWorkloadCluster() bool {
	return sd.runner.knobs.ExcludeDraining && sd.runner.knobs.ExcludeVolumeDetachWait
}

// check is CheckDisruption for the scale-down's RemovedReady. skipSettleDelay selects the pre-call gate. Both get the
// controller's first-seen times (MachinePoolScopeInput.TransitionalSince), so that a worker IBM has left transitional
// for longer than WorkerStuckAfter, in any pool, is reported as WorkerOperationStuck while it still holds the
// scale-down (rule 1 of CheckDisruption). The settle
// delay reads this object's lastDisruptionTime as this reconcile set it: the first observation of a pool (after a
// clusterctl move or a restore) sets it to now, and the listed copy of the pool does not show that yet.
func (sd *scaleDown) check(skipSettleDelay bool) (DisruptionCheckResult, error) {
	pools := slices.Clone(sd.s.clusterPools)
	for i := range pools {
		if pools[i].Name == sd.s.Pool.Name {
			pools[i].Status.LastDisruptionTime = sd.s.Pool.Status.LastDisruptionTime
		}
	}
	return CheckDisruption(DisruptionCheck{
		Operation:         infrav1.WorkerDisruptionOperationScaleDown,
		Distribution:      sd.s.ControlPlane.Spec.Distribution,
		Now:               sd.s.params.Clock.Now(),
		Workers:           sd.workers,
		TransitionalSince: sd.s.firstSeen,
		Pools:             pools,
		RemovedReady:      sd.plan.RemovedReady,
		SkipSettleDelay:   skipSettleDelay,
	})
}

// lastCallRefused is DisruptionObservation.LastCallRefused for the scale-down: the removal was sent, WorkerPoolReady
// still records IBM's synchronous refusal of it (the runner's recordedRefusal, whose record needs refusalMessage), and
// no victim is being removed or gone (ChosenRemovalStep.Remove still holds every victim), so nothing carried it out.
// The scale-down sends one removeWorker per victim, and IBM may have taken the first ones before it refused a later
// one; a removal IBM has begun is completed (partlyTaken). The condition is the record because status has no field for the
// answer (no API change): the runner's callIBM reports the answer to every call, and every later step that reports
// something else replaces it. The message must carry refusalMessage, which only a refusal writes: the capacity rule of
// the pre-call gate reports WaitingForClusterMinimum too, with CheckDisruption's message, after a call IBM may have
// accepted. Without the record (a later hold or drain reported over it, or the status patch of the refusal was lost)
// this is false, and a removal whose trigger went away waits for IBM as for a call IBM may still carry out (unless
// callNotTaken shows that IBM never took it), which fails closed.
func (sd *scaleDown) lastCallRefused() bool {
	if sd.s.Pool.Status.Disruption.IBMRequestTime.IsZero() || sd.runner.recordedRefusal() == "" {
		return false
	}
	return len(sd.chosen.Remove) == len(sd.plan.Victims)
}

// apply carries out the decision of this reconcile: one step of the removal state machine DecideDisruptionStep drives.
//
// Parameters:
//   - ctx is the reconcile context.
//   - d is the decision.
func (sd *scaleDown) apply(ctx context.Context, d DisruptionDecision) Outcome {
	runner := sd.runner
	sd.reportChosenSurprises(ctx)
	switch d.Step {
	case StepNone, StepWait:
		if d.ReleaseToken {
			if err := sd.token.Release(ctx); err != nil {
				return Transient(err)
			}
		}
		return runner.wait(d, IntervalGuarded)
	case StepDrain:
		return runner.drainVictims(ctx, d)
	case StepWaitForVolumeDetach:
		if err := runner.announceTimeout(ctx); err != nil {
			return Transient(err)
		}
		runner.record(d.Phase)
		return runner.wait(d, IntervalDrainRetry)
	case StepHold:
		runner.record(d.Phase)
		return runner.wait(d, IntervalGuarded)
	case StepCallIBM:
		// The removal of the victims by name (removeChosenCall). A refusal holds with the Nodes cordoned and is sent again
		// at most once per DisruptionSettleDelay, never an error storm.
		return runner.callIBM(ctx, d)
	case StepWaitForIBM:
		runner.record(d.Phase)
		// With the trigger gone, decideTriggerGone's message says what happens (no second call); the refusal's message
		// would promise a call that is never sent.
		if hold, held := runner.refusalHold(d); held && sd.triggerActive() {
			return runner.wait(hold, IntervalGuarded)
		}
		return runner.wait(d, IntervalPoolTransition)
	case StepWaitForRemoval:
		runner.record(d.Phase)
		return runner.wait(d, IntervalPoolTransition)
	case StepComplete:
		return sd.completeChosen(ctx, d)
	case StepAbort:
		return sd.abort(ctx, d)
	default:
		// StepHandOver and StepStop belong to a pool or Cluster deletion, which never reach the normal flow;
		// StepWaitForReplacement belongs to a replace.
		return Transient(fmt.Errorf("managed: step %s is not a step of a scale-down (programming error)", d.Step))
	}
}

// refusalMessage is the WorkerPoolReady message while IBM's refusal of a call that shrinks the pool holds (the removal
// by name, or a resize without victims), and the scale-down's refusal record (refusalRecord.message). The final resize
// has its own (settleRefusalMessage). It is fixed per reason, so that the hold writes the same condition on every
// reconcile, and it carries no IBM text.
//
// Parameters:
//   - reason is the refusal's reason: WaitingForClusterMinimum or ExternallyAutoscaled.
func refusalMessage(reason DisruptionReason) string {
	if reason == ReasonExternallyAutoscaled {
		return "IBM refused to shrink the pool because its cluster autoscaler owns this pool; the victim Nodes stay as they " +
			"are; disable the autoscaler of the pool, or set the MachinePool's spec.replicas back"
	}
	return fmt.Sprintf("IBM refused to shrink the pool because the cluster would fall below its minimum workers (%s); the "+
		"victim Nodes stay as they are, and the call is sent again at most once every %d minutes while CAPIBM's own guards "+
		"allow it", ClusterMinimumErrorCode, int(DisruptionSettleDelay.Minutes()))
}

// settleRefusalMessage is the WorkerPoolReady message while IBM's refusal of the final resize of a scale-down holds
// (completeChosen), and the scale-down's refusal record once every victim is removed (newRunner). The victims are gone
// by then, so unlike refusalMessage it names no victim Node and no spec.replicas to set back. It is fixed per reason, so
// that the hold writes the same condition on every reconcile, and it carries no IBM text.
//
// Parameters:
//   - reason is the refusal's reason: WaitingForClusterMinimum or ExternallyAutoscaled.
func settleRefusalMessage(reason DisruptionReason) string {
	const resize = "IBM refused the final resize of the scale-down, to the size the pool's zones hold, which removes no worker"
	if reason == ReasonExternallyAutoscaled {
		return resize + ", because its cluster autoscaler owns this pool; the chosen workers are removed, and the scale-down " +
			"ends once IBM reports the pool autoscaled"
	}
	return fmt.Sprintf("%s, because the cluster would fall below its minimum workers (%s); the chosen workers are removed, "+
		"and the resize is sent again at most once every %d minutes", resize, ClusterMinimumErrorCode,
		int(DisruptionSettleDelay.Minutes()))
}

// abort carries out StepAbort: the reason for the scale-down went away before its IBM call (spec.replicas went back
// up), or the victims came from Node markers that do not cover the zones evenly. It uncordons what CAPIBM cordoned,
// emits NodeUncordoned and releases the token. A victim IBM is removing without a CAPIBM call (splitBeingRemoved: a
// person removed one of the victims while the scale-down drained them, and spec.replicas then went back up) keeps
// CAPIBM's cordon, its drain-owner marker and its load-balancer exclusion until IBM deletes it, and the event names it.
// ctx is the reconcile context; d is the decision.
func (sd *scaleDown) abort(ctx context.Context, d DisruptionDecision) Outcome {
	release, removing := splitBeingRemoved(sd.runner.victims, sd.workers)
	reverted, outcome, held := sd.runner.uncordon(ctx, sd.account, release, sd.s.Pool.Status.Disruption.Phase,
		sd.needsNoWorkloadCluster())
	if held {
		return outcome
	}
	if reverted > 0 {
		sd.s.params.Recorder.Eventf(sd.s.Pool, corev1.EventTypeNormal, EventNodeUncordoned,
			"reverted CAPIBM's cordon of %d Nodes of pool %s: %s%s", reverted, sd.s.Pool.Spec.PoolName, d.Message,
			beingRemovedNote(removing))
	}
	return sd.finish(ctx, d.Message)
}

// finish ends the scale-down: it releases the token, clears status.disruption, sets Draining False and reports the
// pool's readiness.
//
// Parameters:
//   - ctx is the reconcile context.
//   - givenUp says why the scale-down was given up, for the log; "" when it completed.
func (sd *scaleDown) finish(ctx context.Context, givenUp string) Outcome {
	if err := sd.token.Release(ctx); err != nil {
		return Transient(err)
	}
	sd.s.Pool.Status.Disruption = infrav1.WorkerDisruptionStatus{}
	conditions.Set(sd.s.Pool, metav1.Condition{Type: infrav1.IBMCloudManagedMachinePoolDrainingCondition,
		Status: metav1.ConditionFalse, Reason: infrav1.IBMCloudManagedMachinePoolNotDrainingReason})
	if givenUp != "" {
		ctrl.LoggerFrom(ctx).Info("The scale-down ends without removing its victims", "victims", sd.runner.victims, "reason", givenUp)
	}
	return sd.s.reportReadiness(sd.pool, sd.workers, sd.desired)
}

// reportReady reports a decision on WorkerPoolReady=False with the decision's reason and the scale-down's message
// (message); a decision without a reason leaves WorkerPoolReady as it is. It is the runner's report of the scale-down,
// which adds the Draining condition. d is the decision.
func (sd *scaleDown) reportReady(d DisruptionDecision) {
	if d.Reason != "" {
		sd.s.report(string(d.Reason), sd.message(d))
	}
}

// message is the WorkerPoolReady message of a scale-down step: it names the victims, then the step, then the workers
// IBM created or removed on its own meanwhile, if any. d is the decision.
func (sd *scaleDown) message(d DisruptionDecision) string {
	message := fmt.Sprintf("scale-down of pool %s removing %s: %s", sd.s.Pool.Spec.PoolName, listWorkers(sd.runner.victims), d.Message)
	if note := sd.chosenSurprises(); note != "" {
		// Named for as long as IBM's listing shows them; the note is also reportChosenSurprises' record of its event.
		message += "; " + note
	}
	return message
}

// resizeWithoutVictims shrinks a pool in which no zone holds more workers that IBM lists than the MachinePool asks for
// (IBM has not listed the workers of a growth yet, every worker is gone, or the zones are already short): the resize
// removes no listed worker, so there is nothing to drain and no disruption token is taken. The cluster state, IBM's
// minimum (CheckDisruption with RemovedReady 0) and DisruptionSettleDelay after this pool's last resize still gate the
// call, and lastDisruptionTime is persisted before it, as for every removal call (the runner's sendCall). ctx is the
// reconcile context.
func (sd *scaleDown) resizeWithoutVictims(ctx context.Context) Outcome {
	if sd.desired >= sd.pool.SizePerZone {
		// Not reached from reconcileSize, which enters a scale-down without victims only for a smaller MachinePool.
		return sd.s.reportReadiness(sd.pool, sd.workers, sd.desired)
	}
	if d, blocked, err := sd.emptyGate(); err != nil || blocked {
		if err != nil {
			return Transient(err)
		}
		// WorkerPoolReady already names IBM's answer to the last resize while the gate keeps it (keepsCallError); the
		// prefix would wrap it once more on every reconcile.
		if !keepsCallError(d) {
			sd.s.report(string(d.Reason), fmt.Sprintf("pool %s: %s", sd.pool.Name, d.Message))
		}
		return NotDone(IntervalGuarded, string(d.Reason))
	}
	sd.s.Pool.Status.LastDisruptionTime = metav1.NewTime(sd.s.params.Clock.Now())
	reason := infrav1.IBMCloudManagedMachinePoolWorkerPoolReadyResizingReason
	sd.s.report(reason, fmt.Sprintf("no zone of pool %s holds more than %d workers that IBM lists, so the resize removes "+
		"none of them; asking IBM for %d workers per zone", sd.pool.Name, sd.desired, sd.desired))
	result, outcome, done := sd.runner.sendCall(ctx, sd.resizeCall(sd.desired))
	switch {
	case done:
		return outcome
	case result.Decision.Step == StepHold:
		sd.s.report(string(result.Decision.Reason), fmt.Sprintf("pool %s: %s", sd.pool.Name, refusalMessage(result.Decision.Reason)))
		return NotDone(IntervalGuarded, string(result.Decision.Reason))
	}
	return NotDone(IntervalPoolTransition, reason)
}

// emptyGate returns the wait of a resize without victims, and true, while the last resize of this pool is less than
// DisruptionSettleDelay old, while the cluster state forbids a shrink, or while IBM's minimum would be broken
// (CheckDisruption rule 3; rules 1 and 2 are skipped for a resize that takes no ready worker away).
func (sd *scaleDown) emptyGate() (DisruptionDecision, bool, error) {
	now, last := sd.s.params.Clock.Now(), sd.s.Pool.Status.LastDisruptionTime
	if !last.IsZero() && now.Before(last.Add(DisruptionSettleDelay)) {
		wait, _ := sd.runner.refusalHold(DisruptionDecision{Reason: ReasonResizing, Message: fmt.Sprintf("the resize removes none "+
			"of the workers IBM lists; the pool is resized from %s, %d minutes after its last resize",
			last.Add(DisruptionSettleDelay).UTC().Format(time.RFC3339), int(DisruptionSettleDelay.Minutes()))})
		return wait, true, nil
	}
	if state := sd.runner.clusterStateCheck(); !state.Allowed {
		return DisruptionDecision{Reason: state.Reason, Message: state.Message}, true, nil
	}
	gate, err := sd.check(false)
	if err != nil || gate.Allowed {
		return DisruptionDecision{}, false, err
	}
	return DisruptionDecision{Reason: gate.Reason, Message: gate.Message}, true, nil
}
