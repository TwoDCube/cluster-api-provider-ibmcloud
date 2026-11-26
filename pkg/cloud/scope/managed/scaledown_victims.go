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
	"slices"
	"strings"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file is IBM's documented order in which a resize of a worker pool removes workers (worker-pool-scaledown.md:35-42,
// IKS and ROKS, lastupdated 2026-11-05). CAPIBM never relies on that order: it removes the workers it chooses by name
// (scaledown_chosen.go), as the IKS API team asked (2026-11-23). Its own order (compareChosenOrder) follows IBM's
// documented one after the workers IBM is already removing, so that a scale-down takes out the workers a user of
// `ibmcloud ks worker-pool resize` would expect. The order is IBM's documentation, which is why it lives here.

// The lifecycle.actualState values of a worker IBM is creating, in IBM's order (observed on IBM Cloud: provisioning,
// then deploying, then deployed; provision_pending and provisioned come from IBM's documentation,
// https://cloud.ibm.com/docs/containers?topic=containers-worker-node-state-reference).
const (
	workerStateProvisionPending = "provision_pending"
	workerStateProvisioning     = "provisioning"
	workerStateProvisioned      = "provisioned"
	workerStateDeploying        = "deploying"
)

// scaleDownStateOrder returns the worker states that IBM removes before a deployed worker, in IBM's order (priority 1
// of worker-pool-scaledown.md:37-41, IKS and ROKS, lastupdated 2026-11-05). deployed comes after all of them.
func scaleDownStateOrder() []string {
	return []string{"provision_failed", "deploy_failed", WorkerStateDeleting, workerStateProvisionPending, workerStateProvisioning,
		workerStateDeploying, workerStateProvisioned, "reloading_failed", "reloading"}
}

// scaleDownHealthOrder returns the worker health states that IBM removes before a normal worker, in IBM's order
// (priority 2 of worker-pool-scaledown.md:37-41). normal comes after all of them.
func scaleDownHealthOrder() []string {
	return []string{"critical", "warning", "pending", "unsupported"}
}

// scaleDownRank returns the position of value in IBM's order: its index in before, len(before)+1 for last (deployed or
// normal), and len(before) for any other value. A state or health IBM does not document is thus taken as less
// healthy than a running worker but after every documented one: IBM removes broken and changing workers first, and the
// verification step of the scale-down reports a wrong guess.
//
// Parameters:
//   - before: IBM's documented values that are removed first, in order.
//   - last: the value of a healthy, running worker, which IBM removes last.
//   - value: the worker's value.
func scaleDownRank(before []string, last, value string) int {
	if value == last {
		return len(before) + 1
	}
	if i := slices.Index(before, value); i >= 0 {
		return i
	}
	return len(before)
}

// compareScaleDownOrder orders two workers of one zone in IBM's documented scale-down order
// (worker-pool-scaledown.md:37-41): the worker IBM's resize would remove first sorts first.
//
//  1. state: provision_failed, deploy_failed, deleting, provision_pending, provisioning, deploying, provisioned,
//     reloading_failed, reloading, then deployed;
//  2. health: critical, warning, pending, unsupported, then normal;
//  3. version: the oldest kubeVersion.actual first, a version that does not parse (or none yet) before every other;
//  4. worker ID ascending: VPC worker IDs end in a zero-padded hexadecimal sequence, so ID order is age order and the
//     oldest worker goes first (observed on IBM Cloud: a replacement worker got a higher sequence number than the
//     worker it replaced, and on 2026-11-26, IKS 1.36 in eu-de, a resize down removed the alphabetically first worker of
//     its zone; IBM's priority 5).
//
// IBM's priority 4, the dedicated-host flag, is ignored: CAPIBM creates no dedicated-host pools.
//
// Parameters:
//   - a, b: the workers to compare.
func compareScaleDownOrder(a, b kubernetesservice.Worker) int {
	states, health := scaleDownStateOrder(), scaleDownHealthOrder()
	return cmp.Or(
		cmp.Compare(scaleDownRank(states, WorkerStateDeployed, a.ActualState), scaleDownRank(states, WorkerStateDeployed, b.ActualState)),
		cmp.Compare(scaleDownRank(health, "normal", a.HealthState), scaleDownRank(health, "normal", b.HealthState)),
		compareWorkerVersions(a, b),
		strings.Compare(a.ID, b.ID),
	)
}

// compareWorkerVersions orders two workers by kubeVersion.actual from the oldest to the newest, with an actual version
// that does not parse (or is empty, while the worker provisions) before every parsed one: an unknown version is taken
// as the oldest, IBM's first pick among workers of one state and health (worker-pool-scaledown.md:37-41).
//
// Parameters:
//   - a, b: the workers to compare; it returns -1 when a sorts first, 0 when they tie, +1 when b sorts first.
func compareWorkerVersions(a, b kubernetesservice.Worker) int {
	va, errA := ibmversion.Parse(a.KubeVersionActual)
	vb, errB := ibmversion.Parse(b.KubeVersionActual)
	switch {
	case errA != nil && errB != nil:
		return 0
	case errA != nil:
		return -1
	case errB != nil:
		return 1
	default:
		return compareIBMVersions(va, vb)
	}
}
