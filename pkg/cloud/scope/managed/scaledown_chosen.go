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
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// This file is the pure part of the scale-down: which workers go, and, from IBM's latest listing, which IBM call the
// scale-down sends next. resizeWorkerPool cannot name the workers it removes, and the IKS API team asked CAPIBM not to
// rely on the order in which it picks them (2026-11-23); IBM's removeWorker removes exactly the worker it names, so
// CAPIBM chooses its victims itself, drains them, removes each of them by name and then resizes the pool to the size its
// zones hold, which removes no worker.
//
// Cluster API's own order for Machines is: Machines already being deleted, then the ones a user marked with
// cluster.x-k8s.io/delete-machine, then the ones being updated, then the unhealthy ones, then the oldest
// (core/reconcilers/machineset/machineset_deletion_order.go, Cluster API v1.14.4). CAPIBM's MachinePool has no Machine
// objects, so there is no Machine to mark; its order is that of Cluster API without the marker, told by IBM's worker
// facts, and it is the order IBM's own resize documents (worker-pool-scaledown.md:35-42, scaledown_victims.go), so
// that users see the same workers go as with a plain `ibmcloud ks worker-pool resize`:
//
//  0. workers IBM is already removing (WorkerBeingRemoved), which go anyway;
//  1. failed and changing workers (lifecycle.actualState: provision_failed, deploy_failed, deleting,
//     provision_pending, provisioning, deploying, provisioned, reloading_failed, reloading; then deployed);
//  2. unhealthy workers (health.state critical, warning, pending, unsupported; then normal);
//  3. outdated workers: the oldest kubeVersion.actual first, a version that does not parse first of all;
//  4. the oldest worker: the lowest worker ID (VPC worker IDs end in a sequence number, so ID order is age order).
//
// IBM pools are sized per zone and a pool must stay balanced, so the order applies within each zone: a zone loses
// exactly the workers it holds above the target size, never a worker of another zone.

// SelectScaleDownVictims chooses the workers a scale-down takes out of the pool by name: k per zone, in CAPIBM's order
// (see the top of this file). It is pure.
//
// Parameters:
//   - workers: every worker of the cluster from one ListWorkers call (all pools); only the pool's workers that IBM
//     does not list as deleted are candidates.
//   - poolID: the IBM pool ID, status.poolID.
//   - zones: the pool's zones; a worker of the pool in another zone is never chosen.
//   - k: the workers to remove per zone; a zone with fewer workers gives all of them, 0 chooses none.
//
// It returns the chosen worker IDs, sorted, as status.disruption.workerIDs records them, or an error naming the argument
// to fix when poolID is empty, zones is empty or names a zone twice, or k is negative.
func SelectScaleDownVictims(workers []kubernetesservice.Worker, poolID string, zones []string, k int) ([]string, error) {
	switch {
	case poolID == "":
		return nil, errors.New("SelectScaleDownVictims needs the pool ID; pass the IBMCloudManagedMachinePool's status.poolID")
	case len(zones) == 0:
		return nil, errors.New("SelectScaleDownVictims needs the pool's zones; pass spec.zones of the IBMCloudManagedMachinePool")
	case k < 0:
		return nil, fmt.Errorf("SelectScaleDownVictims got k=%d; pass the workers to remove per zone, at least 0", k)
	}
	byZone := make(map[string][]kubernetesservice.Worker, len(zones))
	for _, zone := range zones {
		if _, dup := byZone[zone]; dup {
			return nil, fmt.Errorf("SelectScaleDownVictims got zone %s twice; pass each zone of spec.zones once", zone)
		}
		byZone[zone] = nil
	}
	for _, w := range workers {
		if _, inPool := byZone[w.Zone]; inPool && w.PoolID == poolID && w.ActualState != WorkerStateDeleted {
			byZone[w.Zone] = append(byZone[w.Zone], w)
		}
	}
	victims := []string{}
	for _, candidates := range byZone {
		slices.SortFunc(candidates, compareChosenOrder)
		for _, w := range candidates[:min(k, len(candidates))] {
			victims = append(victims, w.ID)
		}
	}
	slices.Sort(victims)
	return victims, nil
}

// compareChosenOrder orders two workers of one zone in CAPIBM's order: the worker removed first sorts first. A worker
// IBM is already removing comes before every other (Cluster API's "deleting Machines go first": choosing another
// worker would leave the zone one worker short once IBM finishes); the rest is IBM's documented order
// (compareScaleDownOrder).
//
// Parameters:
//   - a, b: the workers to compare.
func compareChosenOrder(a, b kubernetesservice.Worker) int {
	rank := func(w kubernetesservice.Worker) int {
		if WorkerBeingRemoved(w) {
			return 0
		}
		return 1
	}
	return cmp.Or(cmp.Compare(rank(a), rank(b)), compareScaleDownOrder(a, b))
}

// ChosenRemovalInput is the input of PlanChosenRemoval: IBM's latest listing and the scale-down of chosen workers in
// flight.
type ChosenRemovalInput struct {
	// Workers are every worker of the cluster from one ListWorkers call (all pools, showDeleted=true).
	Workers []kubernetesservice.Worker

	// PoolID is the IBM pool ID, status.poolID. Required.
	PoolID string

	// Zones are the zones of the pool (scaleDownZones), each once. Required.
	Zones []string

	// Victims are the chosen workers, status.disruption.workerIDs. Required.
	Victims []string

	// StillPublished are the victims whose provider ID is still in spec.providerIDList after this reconcile's
	// BuildProviderIDList: a victim leaves the list only once IBM lists it deleted, or it was absent from two listings
	// poolTransitionPoll apart, which is when its removal counts as complete.
	StillPublished []string

	// PoolSizePerZone is IBM's workerCount of the pool in this reconcile's pool listing. Must not be negative.
	PoolSizePerZone int64

	// IBMRequestTime is status.disruption.ibmRequestTime: when the first removeWorker call of this scale-down was sent;
	// zero before it.
	IBMRequestTime time.Time

	// TransitionalSince maps a worker ID to the time the pool controller first saw it transitional
	// (MachinePoolScopeInput.TransitionalSince). A worker of the pool that is not a victim and that the controller first
	// saw transitional before IBMRequestTime was already changing before CAPIBM's call; any other one that is
	// provisioning, or that IBM removes, changed after it. Optional: a missing entry counts as "after the call", which
	// fails closed (a restart forgets the times).
	TransitionalSince map[string]time.Time
}

// ChosenRemovalStep is PlanChosenRemoval's answer: how far the scale-down is, and the one IBM call it sends next.
type ChosenRemovalStep struct {
	// Progress is DisruptionObservation.IBM for the scale-down. Removing holds when every victim is being removed or
	// no longer listed, so DecideDisruptionStep skips the call; Removed when no victim is published any more.
	Progress RemovalProgress

	// Remove are the victims IBM is not removing yet, sorted: the removeWorker calls of the next IBM call. Empty when
	// Progress.Removing holds.
	Remove []string

	// SettleSize is the size per zone the pool is resized to once every victim is removed: the most workers of the pool
	// that are not victims and that IBM does not list as deleted, in any zone, so that the resize can never remove a
	// worker (IBM's resize removes only the workers a zone holds above the size). With a balanced pool and nothing
	// unexpected it is the target of the scale-down.
	SettleSize int64

	// Resize is true when every victim is removed and IBM's pool still asks for more workers per zone than SettleSize
	// (and ScaleDownSettleResize): the scale-down resizes the pool to SettleSize, which removes no worker, keeps IBM's
	// size equal to what the pool holds, and turns the pool's auto-rebalance back on.
	Resize bool

	// Done is true when every victim is removed and Resize is false: the scale-down is complete.
	Done bool

	// ReAdded are the workers of the pool, sorted, that are not victims, are still being created (workerCreationStates),
	// and were first seen changing at or after IBMRequestTime: IBM created them after CAPIBM removed the chosen workers.
	// IBM's documentation says that a removal turns the pool's auto-rebalance off, so this should not happen. They are
	// reported, never acted on: SettleSize counts them, so the resize still removes no worker, and the pool then holds
	// more workers than the MachinePool asks for, which the next scale-down removes.
	ReAdded []string

	// Unexpected are the workers of the pool, sorted, that are not victims and that IBM removes or removed after
	// IBMRequestTime (deleting or deleted, first seen changing at or after the call): IBM took them although CAPIBM named
	// only its victims. They are reported, never acted on.
	Unexpected []string
}

// PlanChosenRemoval is the removal sequence of a scale-down that removes workers by name, in one place: from IBM's latest
// listing it derives which victims still need their removeWorker call, whether every victim is removed, and whether the
// pool is then resized to the size its zones hold. It is pure.
//
// The sequence is IBM's documented one (ts-worker-autorebalance.md:37-50, cluster-scaling-classic-vpc.md:94,
// app-resiliency.md:89-123): (1) removeWorker for every victim IBM is not removing yet, after the drain; IBM keeps the
// pool's size per zone and turns auto-rebalance off for the victim's zone, so it does not create replacements; (2) wait
// until every victim is removed; (3) resize the pool to SettleSize, which removes nothing because no zone holds more
// workers, makes the pool balanced and turns auto-rebalance back on; (4) done once IBM's pool asks for SettleSize. A
// different IBM behaviour changes this function only.
//
// Observed on IBM Cloud 2026-11-26 (IKS 1.36 in eu-de, one pool over two zones, five removals in three runs):
// removeWorker answered 204 and IBM listed the worker with desiredState deleted and pendingOperation "delete" at once,
// deleting after 9 to 17 seconds and deleted 42 to 51 seconds after the call, its Node gone at the same moment; the
// pool's size per zone stayed as it was, autobalanceEnabled went off for the victim's zone only, and IBM created no
// replacement in the 9.5 minutes watched. A resize to the size the zones then held removed and added no worker in 3 of
// 3 runs, also when the chosen worker was the newest of its zone, which IBM's own resize order would have kept, and it
// turned autobalanceEnabled back on in every zone and made the pool balanced. Growing the pool by one worker per zone,
// then draining and removing the old workers by name and resizing back (the surge of a later rollout, SurgeSupported)
// left exactly the new workers.
//
// Parameters:
//   - in: the observation; see ChosenRemovalInput.
//
// It returns an error naming the field to fix when in is invalid.
func PlanChosenRemoval(in ChosenRemovalInput) (ChosenRemovalStep, error) {
	if err := in.validate(); err != nil {
		return ChosenRemovalStep{}, err
	}
	step := ChosenRemovalStep{Progress: RemovalProgress{Removing: true, Removed: len(in.StillPublished) == 0}}
	live := make(map[string]int64, len(in.Zones))
	for _, w := range in.Workers {
		if w.PoolID != in.PoolID || !slices.Contains(in.Zones, w.Zone) {
			continue
		}
		victim := slices.Contains(in.Victims, w.ID)
		switch {
		case victim && !WorkerBeingRemoved(w):
			step.Progress.Removing = false
			step.Remove = append(step.Remove, w.ID)
		case !victim && in.changedAfterCall(w) && (w.ActualState == WorkerStateDeleting || w.ActualState == WorkerStateDeleted):
			step.Unexpected = append(step.Unexpected, w.ID)
		case !victim && in.changedAfterCall(w) && slices.Contains(workerCreationStates(), w.ActualState):
			step.ReAdded = append(step.ReAdded, w.ID)
		}
		if w.ActualState != WorkerStateDeleted && !victim {
			live[w.Zone]++
		}
	}
	for _, n := range live {
		step.SettleSize = max(step.SettleSize, n)
	}
	slices.Sort(step.Remove)
	slices.Sort(step.ReAdded)
	slices.Sort(step.Unexpected)
	if !step.Progress.Removed {
		return step, nil
	}
	// A pool whose zones hold no worker any more is not resized to 0 here (AllowZeroReplicaPools): the scale-down ends, and
	// the normal flow sizes the pool to the MachinePool (resizeWithoutVictims), behind its own gates. So it does with
	// ScaleDownSettleResize false.
	step.Resize = ScaleDownSettleResize && in.PoolSizePerZone > step.SettleSize && step.SettleSize > 0
	step.Done = !step.Resize
	return step, nil
}

// validate returns an error naming the first invalid field of in.
func (in ChosenRemovalInput) validate() error {
	switch {
	case in.PoolID == "":
		return errors.New("ChosenRemovalInput.PoolID is empty; pass the IBMCloudManagedMachinePool's status.poolID")
	case len(in.Zones) == 0:
		return errors.New("ChosenRemovalInput.Zones is empty; pass the zones of IBM's pool and of spec.zones")
	case len(in.Victims) == 0:
		return errors.New("ChosenRemovalInput.Victims is empty; pass status.disruption.workerIDs")
	case in.PoolSizePerZone < 0:
		return fmt.Errorf("ChosenRemovalInput.PoolSizePerZone is %d; pass IBM's workerCount of the pool", in.PoolSizePerZone)
	}
	for i, zone := range in.Zones {
		if slices.Contains(in.Zones[:i], zone) {
			return fmt.Errorf("ChosenRemovalInput.Zones names zone %s twice; pass each zone once", zone)
		}
	}
	return nil
}

// workerCreationStates returns the lifecycle.actualState values of a worker IBM is still creating, before it is deployed
// (a subset of TransitionalWorkerStates: a reload or a deletion is no creation).
func workerCreationStates() []string {
	return []string{workerStateProvisionPending, workerStateProvisioning, workerStateProvisioned, workerStateDeploying}
}

// changedAfterCall reports whether a worker that is not a victim began to change after the first removeWorker call:
// the call was sent and the controller did not see the worker transitional before it. w is the worker. A worker deleted
// before the call (a record the listing keeps) is no change of this scale-down.
func (in ChosenRemovalInput) changedAfterCall(w kubernetesservice.Worker) bool {
	if in.IBMRequestTime.IsZero() {
		return false
	}
	since, seen := in.TransitionalSince[w.ID]
	if seen {
		return !since.Before(in.IBMRequestTime)
	}
	// Never seen changing: a worker IBM lists as deleted without having been seen deleting was removed before the
	// controller (re)started watching, which is no pick of this scale-down; any other is taken as new (fails closed).
	return w.ActualState != WorkerStateDeleted
}
