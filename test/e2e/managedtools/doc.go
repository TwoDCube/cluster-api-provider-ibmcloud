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

// Package managedtools holds the cost controls and the pure checks of the managed Kubernetes (IKS and ROKS) e2e lanes
// (test/e2e/managed_test.go). It has no build tag, so `go test ./...` runs its unit tests offline against httptest
// servers, while the lanes themselves need the e2e tag and an IBM Cloud account.
//
// What it contains, and why each part is here rather than in the lanes:
//
//   - The name contract (names.go): every e2e cluster is named <prefix>-<run-id>-<lane>, and the janitor relies on
//     that shape, so both sides share one validated builder.
//   - The janitor (janitor.go): it deletes, by IBM cluster ID only, the clusters a crashed run left behind (name
//     starts with "<prefix>-", older than JanitorMinimumAge, the longest lane's hard timeout) and, as the backstop of a
//     lane's cleanup, the run's own clusters.
//     Both ask IBM to delete the persistent storage of the clusters they delete too, because storage kept for a test
//     cluster stays billed; for a stale cluster no later leftover check would even report it.
//     A wrong deletion in a shared account is the most expensive mistake an e2e tool can make, so the selection rules
//     are pure functions with table tests and the HTTP calls are tested against httptest servers.
//   - The inventory diff (inventory.go): a snapshot of clusters, VPC load balancers, VPE gateways, security groups
//     and volumes before and after a run; the diff tolerates the shared iks-<service>-<vpcID> gateways and the
//     kube-vpegw-<vpcID> security group that IBM keeps in a VPC for good (IBM documents this; observed on IBM Cloud).
//   - The sharing switches (scope.go): E2E_MANAGED_JANITOR and E2E_MANAGED_LEFTOVER_SCOPE. By default the janitor and
//     the inventory diff cover every e2e cluster and VPC resource of the resource group, which is right for an account
//     that holds one managed run at a time. With the janitor off and the lane scope, a lane answers only for its run's
//     clusters and the VPC resources of its own VPC, so it can run next to other runs that use VPCs of their own; with
//     the cluster scope, only for its own cluster and the VPC resources IBM names after that cluster's ID, so it can
//     share its VPC with other runs too.
//   - The lane parts (laneparts.go): E2E_MANAGED_LANE_PART replaces the IKS lane by one of its independent parts, each
//     with a cluster of its own, so that a local run can run the parts side by side. The whole lane and its parts come
//     from one table of steps, and the rules that make a part able to run on its own (what each step needs from the
//     earlier ones, the initial pool's size per zone, no step lost or run twice, a timeout that covers the estimate)
//     are pure functions with table tests, so that a step added to the lane cannot silently fall out of the parts.
//     The selection rules fail every selection that would pass having tested nothing.
//   - The registry bucket check (buckets.go, cos.go): IBM creates a bucket in the COS instance of a ROKS cluster for
//     its image registry and keeps it when the cluster is deleted unless the cluster's DELETE asks for its deletion,
//     as the lane's does (spec.deletion.registryBucket Delete). The ROKS lane lists the instance's buckets before it
//     starts and, once its cluster is gone, checks that IBM no longer lists a new bucket named after that cluster,
//     roks-<cluster ID>-<suffix> (observed on IBM Cloud), and fails naming one that remains; the tooling deletes no
//     bucket. The lane never touches any other new bucket: the account scope fails the lane naming it, the lane and
//     cluster scopes only name it in the log. Should IBM name the registry bucket otherwise, the account scope
//     therefore fails every ROKS run on the run's own registry bucket, and the lane and cluster scopes only log it.
//     The ownership rule and the diff are pure functions with table tests, and the COS client is tested against
//     httptest servers that stand in for IBM's endpoints of several locations.
//   - The disruption recorder (disruption.go) and the version helpers (versions.go): the pure parts of the
//     PodDisruptionBudget probe and of the upgrade checks, so that the lanes only orchestrate.
//   - The pinned check (pins.go): the worker-by-worker proof of a drain. A drain step pins a probe pod to every worker
//     it may remove; the pod of each removed worker must have been evicted through the Eviction API and the pod of
//     each kept worker left alone, wherever the scheduler put the spread probe's pods.
//   - The event record (events.go): every message the Events of the lane's namespace held, from a watch started before
//     a step's action. A listing misses messages: the event recorder writes the 10th and every later distinct message of
//     one reason about one object (within 10 minutes of the one before) into one combined event, each overwriting the
//     one before, and the management cluster deletes an event after an hour. The checks below read their messages from
//     the record, without the prefix of a combined event. The watch's one gap, a listing again when it cannot resume
//     where it broke off (also after an error inside its stream, such as kube-apiserver's 410 Expired, which client-go's
//     watch error handler never sees), is kept in the record with the errors that reach that handler (client-go
//     retries some failed requests itself and hands them to no handler), and every check that misses a message names
//     them. The record is tested against client-go's own recorder and fake clientsets, one of them streaming its
//     listings as kube-apiserver does.
//   - The replace requests (replacements.go): the record of CAPIBM's WorkerReplaceRequested and WorkerRemoveRequested
//     messages by worker, the check that no worker of the CA rotation lane's Manual pool was replaced before the
//     owner's spec.rollout.after, and the check that each replacement took the path and the update the step expects
//     (update=true in place, a removal by name in a surge cycle), the Manual pool's for RolloutRequested.
//   - The timeout limit (timeouts.go): it lowers every wait's timeout to the time left until the lane's hard timeout,
//     because the CAPI framework helpers the lanes call poll without a context.
//   - The lease check (lease.go): in CI only the Boskos lease keeps a second managed run out of the account, so the
//     lanes stop their steps once the CI heartbeat reports that Boskos refused to renew it.
//   - The detachable context (contexts.go): work that a step starts but that must outlive it, such as the move
//     target's controller log streams, stays within the step's deadline while it starts and runs on afterwards.
//   - The ownership facts (ownership.go): what a clusterctl move must not change, taken from CAPIBM's objects and from
//     IBM's own worker list, so that a copied spec field cannot make the move look clean. The same file tells an IBM
//     answer that may pass from IBM's final answer, so that the move step's hold over the facts waits out a single 5xx
//     instead of failing on it.
//   - The zone check (zones.go): the Ready workers per zone that a drain through IBM's Ingress ALB budgets needs, so
//     that a step whose topology cannot drain fails with the zone's name instead of timing out in DrainBlocked.
//   - The rollout checks (poolsize.go, surgecycles.go): the capacity guarantee of a rolling update, judged from
//     samples of IBM's pool and the pool's Ready Nodes taken every 15 seconds while it runs, and the surge cycles it
//     took, read from the numbered SurgeRequested and SurgeCompleted events in the event record, so
//     that a recycle that removed a worker before its zone's new one was Ready, or that ran a cycle too many or too few,
//     fails although every worker was replaced in the end.
//
// Convention: credentials and configuration are explicit arguments. The IBM clients of this package take the service
// URL, the core.Authenticator and the *http.Client from their caller (the lanes build the authenticator from the
// identity fixture's credentials, the same credentials that created the run's clusters) and never read the
// environment, a credentials file or a global authenticator. They are built on the IBM SDK packages that CAPIBM's own
// clients wrap (kubernetesserviceapiv1 and vpcv1): the CAPIBM interfaces have no cluster list, VPE gateway list or
// volume list, and their HTTP transport cannot be replaced from another package, which the httptest tests need. The
// COS client is built on the IBM COS SDK that CAPIBM's COS client wraps (pkg/cloud/services/cos), without its session,
// which would read AWS_* variables and the ~/.aws files, and its requests carry the caller's authenticator's token
// instead of an API key that the SDK would exchange itself.
package managedtools
