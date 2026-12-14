# Worker pools and drain

Each IBM worker pool is one Cluster API `MachinePool` plus one `IBMCloudManagedMachinePool`. The `MachinePool` owns the
size (`spec.replicas`, the **total** across the pool's zones) and the drain settings; the `IBMCloudManagedMachinePool`
owns the IBM settings. CAPIBM finds the IBM pool by `spec.poolName` only and never touches an IBM pool that no
`IBMCloudManagedMachinePool` names.

## Adding a pool

```yaml
apiVersion: cluster.x-k8s.io/v1beta2
kind: MachinePool
metadata:
  name: my-iks-compute
  namespace: default
spec:
  clusterName: my-iks
  replicas: 3                          # total; a multiple of the zone count (here 1 per zone)
  template:
    spec:
      clusterName: my-iks
      bootstrap:
        dataSecretName: ""             # managed workers need no bootstrap data
      infrastructureRef:
        apiGroup: infrastructure.cluster.x-k8s.io
        kind: IBMCloudManagedMachinePool
        name: my-iks-compute
---
apiVersion: infrastructure.cluster.x-k8s.io/v1alpha1
kind: IBMCloudManagedMachinePool
metadata:
  name: my-iks-compute
  namespace: default
spec:
  poolName: compute                    # IBM pool name: unique in the Cluster, lowercase, at most 32 characters, immutable
  flavor: bx2.4x16                     # immutable
  zones:                               # zones of the IBMCloudManagedCluster; immutable
  - name: us-south-1
  - name: us-south-2
  - name: us-south-3
  operatingSystem: UBUNTU_24_64        # optional; omitted means IBM's default, see below
  workerUpdates:
    policy: Manual                     # CAPIBM replaces no worker on its own; see Upgrades
```

CAPIBM creates the IBM pool (with one subnet per zone, taken from the `IBMCloudManagedCluster`) once the control plane
is initialized, then publishes the workers in `spec.providerIDList` and the count in `status.replicas`.
`status.ready` (the `Ready` column) becomes `true` once the IBM pool exists and stays `true`; the `WorkerPoolReady`
condition reports whether the size is reached and every worker is ready.

Rules checked before any IBM call (each a `WorkerPoolReady=False` reason, see the [reference](./reference.md)):

* `replicas` must be a multiple of the zone count (`ReplicasNotDivisibleByZones`: "replicas=4 is not a multiple of 3
  zones; use 3 or 6 (IBM sizes worker pools per zone)"). `replicas: 0` is not supported (`ZeroReplicasNotSupported`):
  IBM lets an existing pool shrink to 0 while another pool keeps a worker, but whether it creates a pool with 0 workers
  is not verified yet, and the same spec must mean the same on create and on update.
* Every zone must be a zone of the `IBMCloudManagedCluster` (`UnknownZone`, or `WaitingForInfrastructure` while it is
  being resolved).
* On a cluster with OVN-Kubernetes, whatever the distribution, no subnet of the pool's zones may overlap
  100.64.0.0/16, 100.88.0.0/16 or 169.254.64.0/18 (`SubnetOverlapsNetworkPlugin`; unlike the rules above, checked only
  when CAPIBM is about to create the pool, after it listed the IBM pools, so an existing pool is not affected):
  OVN-Kubernetes uses these ranges on IBM Cloud, and pod networking to and from workers there would fail. The control
  plane checked the zones the `IBMCloudManagedCluster` had at create; this check covers a zone added later
  ([Container network plugin](./creating-a-cluster.md#container-network-plugin)).
* No other `IBMCloudManagedMachinePool` of the Cluster may use the same `poolName` (`PoolNameConflict` on **every**
  object that claims it; none of them creates, sizes or publishes the IBM pool while more than one claims it).
  `poolName` is immutable, so a claimant cannot be renamed: delete all but one of them
  ([Troubleshooting](./troubleshooting.md#workers-do-not-roll-or-scale)). A claimant's deletion leaves the IBM pool
  alone only while another claimant that is not being deleted itself remains, so deleting all of them removes it.
* Two Cluster API fields are ignored, and a note says so; neither is a reason, and neither blocks anything:
  `MachinePool.spec.failureDomains` (`spec.zones` is used; a note on the `WorkerPoolReady` message), and
  `MachinePool.spec.template.spec.version` (IBM chooses the worker version, and `spec.workerUpdates` and
  `spec.rollout.after` decide when workers take the control plane minor and newer fix packs; the `WorkersUpToDate`
  message ends with the note `VersionIgnored`).
* IBM's cluster state can block worker operations: `scaled_down` and `unsupported` block every one of them (create,
  grow, shrink, replace, a change of the operating system and pool removal; on `unsupported`: "upgrade the control plane
  first"), every other state allows them, `unavailable` and IBM's update states included, as the IKS API team
  confirmed; the reason is `WaitingForClusterState`. Deleting the whole Cluster is not affected.

No rule checks `entitlement` against the cluster's distribution: which clusters accept it is IBM's offer (OpenShift
pools today). CAPIBM sends it whenever it is set, and IBM's refusal of the pool's create is reported like any other:
`WorkerPoolReady` with `IBMAPIError`, whose message names `spec.entitlement` among the fields to check, or, for the
initial pool, `IBMClusterProvisioned` of the control plane with `InvalidConfiguration`, whose message names it among
the settings IBM checks only at create.

The flavor and the zones cannot change. To change them, add a new pool and then remove the old one (in GitOps, in two
commits; see [GitOps](./gitops.md#changing-a-pool-flavor)). The operating system can change in place
([below](#changing-the-operating-system-of-a-pool)).

## The worker operating system

IBM keeps the operating system as a property of the pool: the one it gives the pool's new and replaced workers.
`spec.operatingSystem` sets it, with IBM's own name for it, for example `UBUNTU_24_64` on IKS or `RHCOS` on OpenShift.

* **Omitted** means no opinion. When CAPIBM creates the pool, IBM applies its default for the cluster version (observed
  on IBM Cloud: `UBUNTU_24_64` on IKS 1.36, `RHCOS` on OpenShift 4.21). CAPIBM never changes the operating system of an
  existing pool for an omitted field and never replaces a worker for its operating system, so when IBM changes its
  default later, or someone changes the pool's operating system outside CAPIBM, no worker is replaced. Removing the
  field from a pool changes nothing at IBM either.
* **Set at create**, the value goes into IBM's create request of the pool (`createWorkerPool`; for the
  [initial pool](./creating-a-cluster.md#the-initial-worker-pool-creation-withcluster), the cluster's create request).
  IBM's refusal of it is reported like any refused create, see [refusals](#when-ibm-refuses-the-operating-system) below.
* The values are IBM's and the API does not list them, because IBM's list changes with its releases. The API checks
  only the form (upper-case letters, digits and `_`, at most 32 characters); IBM checks the value.
* OpenShift: IBM deprecated RHEL workers on VPC clusters; OpenShift 4.22 is the last version that supports them, and
  RHCOS has been IBM's default since 4.18. Setting a `RHEL...` value is admitted with a warning. IBM's way from RHEL to
  RHCOS is a new pool ([below](#from-rhel-to-rhcos-on-openshift)).

`status.operatingSystem` is the operating system IBM records for the pool, `status.operatingSystemObservedTime` when
CAPIBM first saw the pool with it, `status.workerOperatingSystems` counts the workers per operating system they actually
run (a worker that is still provisioning and reports none is not counted), and `kubectl get ibmcmmp -o wide` shows the
pool's in the `OS` column.

### Changing the operating system of a pool

Edit `spec.operatingSystem` of the `IBMCloudManagedMachinePool`:

```console
kubectl patch ibmcloudmanagedmachinepool my-iks-compute -n default --type merge -p '{"spec":{"operatingSystem":"UBUNTU_24_64"}}'
```

CAPIBM then does what IBM documents for a migration of the operating system
([IBM: Migrating to a new Ubuntu version](https://cloud.ibm.com/docs/containers?topic=containers-ubuntu-migrate)), drained:

1. It asks IBM once to change the pool's operating system (`setWorkerPoolOperatingSystem`), after recording the request
   in `status.operatingSystemUpdate` (`operatingSystem`, `lastRequestTime`, `attempts`), so that a restart never sends
   it twice. `WorkersUpToDate=False`, reason `RollingOut`, and the Normal event `OperatingSystemChangeRequested` say so.
   IBM changes no running worker: a worker keeps its operating system until it is replaced.
2. It waits until IBM's pool shows the new operating system (`status.operatingSystem`). Should IBM still show the old one
   15 minutes after the request, CAPIBM asks again (`attempts` counts); the `RollingOut` message names that time. While
   the control plane is busy IBM takes no change of a pool (IBM answered `Ef9cc`, "The master must be in the deployed
   state", while it updated the control plane during a CA rotation step): that answer is no refusal, `WorkersUpToDate`
   says when CAPIBM asks again (15 minutes later), and the pool's other work goes on meanwhile.
3. The workers that run another operating system than the pool's and whose Node joined before IBM's pool showed it
   (`status.operatingSystemObservedTime`) are replaced, drained, as `spec.rollout.strategy` says, with IBM's update
   (`update=true`, which per IBM's CLI reference for `worker replace --update` "also updates the operating system", and
   brings a worker a minor behind onto the control plane's minor and IBM's newest fix pack of it). Who replaces them is
   `spec.workerUpdates.policy`'s ([update classes](./upgrades.md#worker-updates-and-the-update-policy):
   `OperatingSystemChanged`):
   * Under `Automatic` CAPIBM replaces them itself. The progress names the workers left: "replaced 1 of 4 (3 workers
     still run another operating system than the pool's UBUNTU_24_64); ...".
   * Under `Manual` (also when the policy is omitted) CAPIBM replaces none of them on its own: Manual stays manual. The
     pool reports them, `WorkersUpToDate=False`, reason `OperatingSystemUpdateAvailable`, "4 of 4 workers run another
     operating system than IBM's pool workers (UBUNTU_24_64), which spec.operatingSystem names; under the Manual policy
     CAPIBM replaces none of them on its own: set spec.rollout.after to a time after 2026-11-16T12:00:00Z to replace
     them, drained, as spec.rollout.strategy says, with IBM's update (which also brings them onto the control plane's minor and IBM's newest
     fix pack of it), or set spec.workerUpdates.policy: Automatic". Set
     [`spec.rollout.after`](./upgrades.md#rolling-workers-on-request-specrolloutafter) as it says when you want the
     workers moved; every worker whose Node is older is replaced then.

   Every [disruption check](#one-disruption-at-a-time) applies except the cluster minimum, which holds no replacement
   (with the default surge a 1-worker IKS cluster keeps a worker throughout; replaced in place, `maxSurge: 0`, it has
   no worker while its only one is replaced), and replacements wait while the control plane updates.

While no worker removal of the pool is in flight, the request goes before the pool's other work in the same reconcile,
so a growth the `MachinePool` asks for at the same time already comes on the new operating system. Plan the time of a
pool of N workers as for any rollout: roughly N × (drain time + 6 minutes), longer on OpenShift, whose workers take
longer to provision. A change in a cluster state that allows no worker operation (`scaled_down`, `unsupported`) waits
for another state. Under `Automatic`, workers on another operating system read their Nodes' creation times through the
workload cluster: while it is not connected, `WorkersUpToDate` says so (`WaitingForWorkloadCluster`) and none is
replaced; under `Manual` the report needs no Node.

CAPIBM replaces workers for their operating system only for the one `spec.operatingSystem` names. When the pool's
operating system was changed outside CAPIBM (`ibmcloud ks worker-pool operating-system set`) and the field is omitted,
the workers that run another operating system are only reported: `WorkersUpToDate=False`, reason
`OperatingSystemUpdateAvailable`, "3 of 4 workers run another operating system than IBM's pool workers (UBUNTU_24_64),
and spec.operatingSystem is omitted (no opinion), so CAPIBM does not replace them for it; set spec.operatingSystem:
UBUNTU_24_64 to have CAPIBM replace them, drained, as spec.rollout.strategy says". Setting the field to the pool's value finishes such
a migration with CAPIBM's drained replacements instead of IBM's own, undrained ones; it sends no request, because IBM's
pool has it already.

### When a replacement does not get the operating system

A worker that IBM created after its pool showed the new operating system should run it. When one does not (IBM's
replacement did not move it, or IBM names the pool's and the worker's operating system differently), a replacement of
the same kind would not give the other workers the pool's operating system either. So CAPIBM never replaces a worker for
its operating system when its Node joined after IBM's pool showed it, and as long as such a worker runs another
operating system it replaces no worker of the pool for its operating system at all: `WorkersUpToDate=False`, reason
`OperatingSystemNotApplied`, "worker w4 joined after IBM's pool workers showed UBUNTU_24_64 (2026-11-16T12:00:00Z) and
still runs another operating system: IBM did not give a worker it created since then the pool's operating system, so
CAPIBM replaces no worker of the pool for its operating system while such a worker remains (4 workers run another
operating system than UBUNTU_24_64); check the pool and the workers at IBM (`ibmcloud ks worker-pool get`,
`ibmcloud ks worker get`), then replace them, for example with spec.rollout.after". That way each worker is replaced
at most once for one operating system, and never over and over. Replacements for other reasons (a minor behind or a fix
pack under `Automatic`, `spec.rollout.after`, a CA rotation under `Automatic`) go on as usual; a `spec.rollout.after`
you set replaces the workers whose Node is older whatever they run.

Check the pool and the workers with IBM's CLI. A worker that IBM was already creating when the pool changed, whose Node
joined after CAPIBM saw the change, can also show this; replacing it (for example with `spec.rollout.after`, which
replaces every worker whose Node is older, drained) brings it onto the pool's operating system, and the report ends once
no such worker is left. Should IBM's replacements keep coming back on another operating system, open an IBM support case
with the pool and worker IDs. Whether IBM's replace with `update` always moves a worker to the pool's operating system
is not yet verified against IBM Cloud.

### When IBM refuses the operating system

| When | IBM's answer | Reported on | What CAPIBM does |
|---|---|---|---|
| a pool CAPIBM adds to the cluster (`createWorkerPool`) | HTTP 400 | `WorkerPoolReady=False`, reason `IBMAPIError`: "IBM Cloud refused the request (HTTP 400, code \<code\>) while creating worker pool \<pool\> in IBM cluster \<id\>; check spec.flavor, spec.zones and spec.operatingSystem of IBMCloudManagedMachinePool/\<name\>; the controller log has IBM's description" | creates the pool again about every 15 minutes; correct or remove `spec.operatingSystem` |
| the initial pool, in the cluster's create request (`createCluster`) | HTTP 400 | the control plane's `IBMClusterProvisioned=False`, reason `InvalidConfiguration`, which names the pool's `spec.operatingSystem` among the settings IBM checks only at create; the `IBMCreateRefused` event carries IBM's description | as for any refused create ([Creating a cluster](./creating-a-cluster.md#the-initial-worker-pool-creation-withcluster)) |
| a change of `spec.operatingSystem` (`setWorkerPoolOperatingSystem`) | HTTP 400 (for example an operating system IBM does not offer for the cluster's version) | `WorkerPoolReady=False`, reason `InvalidConfiguration`, with IBM's explanation | asks again an hour after the refused request, or at once when `spec.operatingSystem` changes |
| a change of `spec.operatingSystem` | HTTP 403 (IBM's swagger: "The worker pool's operating system is not suitable for an upgrade this way"; the same status also means a missing Operator role) | `WorkerPoolReady=False`, reason `OperatingSystemChangeRefused`, with IBM's explanation | asks again an hour after the refused request, or at once when `spec.operatingSystem` changes |
| a change of `spec.operatingSystem` | `Ef9cc` (the control plane is not deployed) or `E27fd` (a CA rotation is in progress) | `WorkersUpToDate=False`, reason `RollingOut`, with IBM's explanation | no refusal: asks again 15 minutes later, and the pool's other work goes on |

A refused change also emits the Warning event `OperatingSystemChangeRefused` with the same text. While it stands, CAPIBM
makes **no other change to the pool**: no growth, no scale-down and no worker replacement start, as for any other
invalid pool configuration; a removal already in flight runs to its end. The refusal belongs to the request: other edits
of the pool, and CAPIBM's own updates of `spec.providerIDList`, do not end it; a new `spec.operatingSystem` does, and so
does the hourly request, because IBM answers HTTP 400 for more than a value it does not offer. Should a request get no
answer (a 5xx or a timeout), the earlier refusal ends, and the request waits 15 minutes like any unanswered one. Correct
`spec.operatingSystem`, or remove it to keep the pool's current operating system. Whether IBM answers a refused
operating system exactly this way is not yet verified against IBM Cloud.

### From RHEL to RHCOS on OpenShift

IBM's documented migration from RHEL to RHCOS is a new pool, not a change of the pool's operating system
([IBM: Migrating to RHCOS](https://cloud.ibm.com/docs/openshift?topic=openshift-rhel_migrate)): add a pool
with `operatingSystem: RHCOS` and the same zones and size, let the workloads move (CAPIBM drains), then delete the RHEL
pool ([GitOps](./gitops.md#changing-a-pool-flavor) shows the two steps). A change of `spec.operatingSystem` from
`RHEL_9_64` to `RHCOS` on the existing pool is sent to IBM like any other, and IBM may refuse it
(`OperatingSystemChangeRefused`).

## Rolling update strategy

`spec.rollout.strategy` says how CAPIBM replaces a pool's **due** workers, whatever made them due (a minor behind the
control plane or a newer IBM fix pack under the `Automatic` policy, `spec.rollout.after` under either policy, a change
of `spec.operatingSystem`, a CA rotation). It is Cluster API's MachineDeployment rollout strategy, with one difference
IBM's pools impose: **`maxSurge` counts per zone**, because IBM sizes a pool per zone and a resize adds the same number
of workers to every zone. `maxUnavailable` counts across the pool. Which workers are due is never the strategy's.

```yaml
spec:
  rollout:
    after: "2026-11-28T09:00:00Z"   # optional trigger, unchanged
    strategy:                       # optional; these are the defaults (MachineDeployment's)
      type: RollingUpdate
      rollingUpdate:
        maxSurge: 1                 # per zone: an integer, or a percentage of the workers per zone, rounded up
        maxUnavailable: 0           # across the pool: an integer, or a percentage of the desired workers, rounded down
```

* **Surge** (`maxSurge` above 0, the default): a rolling update runs in **cycles**. A cycle asks IBM to grow the pool
  by `maxSurge` workers in every zone (`resizeWorkerPool`; at most as many as the zone with the most due workers needs,
  and never past the 500 workers a pool can list), waits until the new workers are deployed, healthy and their Nodes
  `Ready` for `minReadySeconds`, then drains and removes, per zone, as many workers as the zone holds above its size:
  due workers first, then the cycle's own new workers, so that a zone without a due worker gives back its own new
  worker and **a worker that is not due is never replaced** (`Manual` stays manual). Up to `maxUnavailable` more due
  workers may go across the pool. CAPIBM removes them by name (`removeWorker`), never by IBM's resize order, then
  resizes the pool back to its size, which removes no worker, re-creates the workers the `maxUnavailable` extras took
  from a zone and turns IBM's auto-rebalance back on (observed on IBM Cloud on IKS and on ROKS, 2026-11-26 and
  2026-11-29). The available
  workers never fall below the desired workers minus `maxUnavailable`, so with the defaults never below the desired
  workers; a worker that never joined the cluster as a Node and that a [CA rotation](./kubeconfig-and-security.md#ca-rotation)
  replaces counts as none of them, because it never held capacity, so it does not hold a cycle back. Once a cycle
  has removed a worker the pool had, every later removal of the cycle keeps that bound as well, also one of its own new
  workers (`WorkersNotReady`, naming the workers it waits for); only a cycle that gives its new workers back while the
  pool still holds every worker it had does so whatever the other workers' state. A larger `replicas` folded into the
  cycle is no such loss: the cycle compares with the size the pool had when it began
  (`status.disruption.surge.sizePerZoneBefore`), not with the raised size. A zone that keeps some of the cycle's new
  workers gives back its failed and unavailable ones first, so a give-back for a failed or stuck new worker removes that
  worker rather than a working one. When IBM took a cycle's removal only
  in part (a timeout, a 5xx or a 429 to one of its `removeWorker` calls), CAPIBM asks IBM again for a worker IBM did
  not take only while that worker is still due, or the cycle's own, and the bound holds: a due worker that fails either
  rule is left out of the cycle, its Node uncordoned (event `NodeUncordoned`), and replaced in a later cycle, while its
  zone gives back the cycle's own new worker instead once the bound allows. A new worker of the cycle that the bound
  holds back is left out the same way: uncordoned, it serves the workload while the cycle waits with the Cluster's
  disruption token released, and its zone gives it back by name, drained again, once the bound allows (one that is not
  available is asked for again at once, since its removal costs the pool nothing). The cycle runs one such removal round
  above the pool's size; a worker that round itself leaves out keeps its zone above the size, and the cycle then holds
  for a person (`WaitingForPoolSize`). A worker someone else removes while the cycle drains it, before CAPIBM's call
  (`ibmcloud ks worker rm` or `ibmcloud ks worker replace`, or IBM's autorecovery), sends the cycle back to choose its
  workers again: CAPIBM uncordons the other workers it drained (event `NodeUncordoned`, which names that worker), but
  that worker's Node keeps CAPIBM's cordon, its `drain-owner` marker and its load-balancer exclusion until IBM deletes
  the worker, and the cycle removes nothing before then (check 1 of
  [One disruption at a time](#one-disruption-at-a-time)). A 1-worker IKS pool goes 1 → 2 → 1, a 2-worker ROKS pool 2 → 3 → 2 per due worker, an HA pool (3 zones × 2)
  2 → 3 → 2 per zone, replacing three workers per cycle.
* **In place** (`maxSurge: 0` with `maxUnavailable` at least 1): each due worker is replaced with `replaceWorker`
  (`update=true`): IBM deletes it, then creates its replacement, so the pool runs short meanwhile
  ([Capacity](./upgrades.md#capacity-during-a-rollout)), also below IBM's cluster minimum, and a 1-worker cluster has no
  worker for that time. CAPIBM replaces up to `maxUnavailable` due workers at once (a **batch**): it drains them
  together, sends one `replaceWorker` per worker in the same reconcile and starts the next batch once every replacement
  is deployed and `Ready` for `minReadySeconds`. A batch takes one worker of each zone before it takes a second worker
  of any zone, and takes the zones with the most due workers left first, so that the zones run out of due workers
  together: `maxUnavailable: 2` on a pool of three zones with 2 workers each replaces workers of two different zones in
  every batch (zones 1 and 2, then 1 and 3, then 2 and 3). A zone gives two workers to one batch only when
  `maxUnavailable` is larger than the number of zones that still have due workers (for example on a single-zone pool),
  and that zone then has no schedulable worker until its replacements are up (minutes; IBM deletes the two one after
  the other and creates both replacements once the first is gone). On IKS such a batch also needs
  `nodeDrainTimeoutSeconds` when it takes every worker the cluster has in that zone: IBM's Ingress ALB there runs one
  replica on each of two workers behind a budget that keeps one available, and the evicted replica has nowhere to go
  ([Capacity](./upgrades.md#capacity-during-a-rollout)). IBM took two `replaceWorker` calls on one pool at once, in one
  zone and in two (observed on IBM Cloud 2026-11-29 on IKS; more than two at once, and ROKS, are not verified yet: a
  call IBM does not take is sent again after 3 minutes). A worker that stops being due while its batch drains is
  uncordoned and left out, the others go on. A worker someone else removes before CAPIBM's call
  (`ibmcloud ks worker rm`) ends the whole batch: CAPIBM waits until IBM has removed it, uncordons the others and
  replaces nothing, because the removal turned IBM's auto-rebalance off in its zone. `maxUnavailable: 100%` with
  `maxSurge: 0` is Deployment's `Recreate`; MachineDeployment's `OnDelete` is `spec.workerUpdates.policy: Manual`, so
  neither is a `type`.
* Both 0 is rejected; values that only resolve to 0 (a small percentage of a small pool) make `maxUnavailable` 1, as
  Deployment does.
* **Quota and addresses**: a surge needs IBM quota and a free address in each zone's subnet for
  `status.rollout.maxSurgePerZone` more workers per zone. `status.rollout` publishes the resolved numbers whenever the
  pool's size is valid, also while nothing is due, so read them before you set `spec.rollout.after` on a `Manual` pool.
  IBM does not refuse a growth beyond a subnet's free addresses: it accepts the resize, lists the new worker
  `provision_pending` and retries it about every 1.5 minutes without end, the reason only in the worker's
  `lifecycle.messageDetails` (`ibmcloud ks worker get`), and it takes an address you free meanwhile by itself (observed
  on IBM Cloud 2026-11-29). From 3 minutes after the resize `WorkersUpToDate` names such a worker. When IBM refuses the
  growth, a new worker fails, or an hour after the growth a new worker is not available or a zone has not got its new
  worker, CAPIBM gives the cycle's new workers back, reports IBM's answer (`SurgeRefused`, `SurgeWorkerFailed`,
  `SurgeWorkerStuck`, the last with IBM's message and its details) and asks again later; it never replaces in place on
  its own: set `maxSurge: 0` and `maxUnavailable: 1` for that. IBM's worker quota (`GET /v2/getQuota`; 500 VPC workers
  per region when read on 2026-11-29) is not read before a surge: a growth beyond it could not be produced, and IBM's
  answer or the hour above reports it either way. An answer that does not say whether IBM took the growth (a timeout,
  a server error, a rate limit, a status CAPIBM has no rule for) is reported on `Surging` with the next request. A
  growth IBM's pool does not show 3 minutes after the request, whether IBM's answer was lost or IBM accepted it, is
  sent again with the same size at most 3 times (never before the `Retry-After` of IBM's 429, which
  `status.disruption.surge.rateLimitRetryTime` records), and if IBM's pool still does not show it, CAPIBM ends the
  cycle as `SurgeRefused` with IBM's latest answer. Setting `maxSurge: 0` while a cycle still waits for its new workers
  gives them back, once IBM lists them in every zone.
* **Versions**: the new workers come on the control plane's minor (observed on IBM Cloud) and, CAPIBM expects, on IBM's
  newest fix pack of it, as a replacement with `update=true` does. Should IBM give them an older fix pack than the
  newest when the cycle began, or another operating system, CAPIBM gives them back and starts no surge
  (`SurgeNotApplied`) until IBM lists another version or you change `spec.rollout`, `spec.workerUpdates.policy` or
  `spec.operatingSystem`. A fix pack IBM publishes while a cycle runs is not held against its new workers; the next
  cycle replaces them if they are due.
* **Mutable**: a change applies from the next decision CAPIBM has not taken yet. A cycle keeps the number of workers it
  added and reads `maxUnavailable` when it chooses the workers to remove; an in-place replacement in flight runs to its
  end.
* **While a cycle runs**, the `MachinePool` shows the grown worker count. With `maxUnavailable: 0`, `WorkerPoolReady`
  stays `True` (the pool is judged against its size, which the cycle's new workers keep available); with
  `maxUnavailable` above 0 the due workers the cycle removes beyond its new ones take the ready workers below the
  pool's size, so `WorkerPoolReady` may report `False` (`Provisioning`) until IBM has re-created them after the resize
  back. A larger `replicas` is folded into the cycle while it grows; after the cycle's removal it goes into the
  cycle's resize back, which is sent as soon as a resize may be (3 minutes after the cycle's last change of IBM's
  pool, and not before the `Retry-After` of an IBM 429), whether or not IBM has refilled the zones yet: a growth waits
  for the cycle's removal by name, never for its refill. A smaller `replicas` waits until the cycle has returned the
  pool to its size, then the scale-down applies it. A `replicas` that breaks one of the [rules above](#adding-a-pool)
  (for example not a multiple of the zones) starts no cycle, and a cycle in flight then
  completes at its size once IBM has grown the pool (it ends without an IBM call when IBM has not). A cycle takes the
  `maxSurge` and `maxUnavailable` percentages of the size it returns the pool to, whatever `replicas` says meanwhile,
  so neither a change of `replicas` nor a broken rule changes how many workers it may remove; `status.rollout` shows
  them for `replicas`, which the next cycle uses. A pool that IBM's autoscaler owns is not rolled out
  (`ExternallyAutoscaled`), whatever the strategy.

## Taking over a hand-made IBM pool

An `IBMCloudManagedMachinePool` whose `poolName` matches an IBM pool that already exists in the cluster (for example
one created with the IBM Cloud CLI) takes it over:

* **Same flavor**: CAPIBM adopts it and emits the Normal event `WorkerPoolAdopted` ("CAPIBM now sizes IBM worker pool
  \<name\> (\<pool-id\>) and removes it when this object is deleted"). From then on CAPIBM sizes it to
  `MachinePool.spec.replicas` (a smaller value drains and removes workers), rolls its workers and **removes the IBM pool
  when the object is deleted**. Set `replicas` to the pool's current size and list the same zones before you apply.
* **Another flavor**: `WorkerPoolReady=False`, reason `PoolConflict`. CAPIBM treats the pool as not its own: it
  publishes nothing, changes nothing, and deleting the object never removes the IBM pool.

The initial pool (`creation: WithCluster`) is found the same way, without the `WorkerPoolAdopted` event.

## Scaling

Change the total on the `MachinePool`:

```console
kubectl scale machinepool my-iks-compute -n default --replicas=6
```

* **Growing** is immediate: one `resizeWorkerPool` call (`WorkerPoolReady=False`, reason `Resizing`, then
  `Provisioning`). IBM creates the new workers on the control plane's minor, whatever the update policy (observed on IBM
  Cloud), so a `Manual` pool whose workers lag the control plane runs several minors after it grew; `WorkersUpToDate`
  reports that, and CAPIBM leaves it so ([Upgrades](./upgrades.md#what-manual-holds-and-what-it-does-not)).
* **Shrinking** removes workers, so it is a disruption (below). CAPIBM chooses the workers to remove, per zone so that
  the pool stays balanced: workers IBM is already removing first, then failed and provisioning workers, then unhealthy
  ones, then the ones on the oldest version, then the oldest (the order IBM's own resize documents). It drains them,
  removes each of them by name (`removeWorker`), waits until IBM lists them deleted and then resizes the pool to the
  size its zones now hold, which removes no worker and turns IBM's auto-rebalance back on (a removal by name turns it
  off for the worker's zone, so that IBM creates no replacement). CAPIBM never relies on the order in which IBM's own
  resize would pick workers. This is IBM's documented sequence, observed on IKS 1.36: IBM removes a named worker in about
  a minute, and the final resize follows no earlier than 3 minutes after the removal call, while CAPIBM still holds the
  [disruption token](#one-disruption-at-a-time). If IBM removes or creates another worker of the pool meanwhile, CAPIBM
  reports it once with the Warning event `UnexpectedScaleDownVictim` and does nothing about it: a worker IBM created is
  kept by the final resize and removed by the next scale-down. Raising `replicas` again before the removal call cancels
  the scale-down and uncordons what CAPIBM cordoned, except the Node of a worker someone else removes meanwhile
  (`ibmcloud ks worker rm`), which keeps CAPIBM's cordon, its `drain-owner` marker and its load-balancer exclusion until
  IBM deletes the worker (the event `NodeUncordoned` names it); so does raising it after a call that IBM's worker list shows it
  never took. Once IBM has taken the call, the scale-down runs to its end, the final resize included, even if the pool
  object fails one of the rules above meanwhile, except IBM's cluster state: while IBM reports `scaled_down` or
  `unsupported`, the missing removals and the final resize wait (`WaitingForClusterState`), with the disruption token
  held, until IBM reports another state. That includes a call IBM took for some of the workers only (for
  example a server error between two removals, or a 404 for a worker IBM still lists): IBM keeps the pool's size and
  leaves those zones short with auto-rebalance off, so CAPIBM sends the missing removals of the already drained
  workers, no earlier than 3 minutes after the last attempt, and then the final resize; the pool then grows again if
  `replicas` asks for more. If IBM refuses the final resize, `WorkerPoolReady` keeps IBM's answer until the next
  attempt 3 minutes later. A pool that IBM reports as autoscaled by then gets no final resize: IBM's autoscaler owns
  its size.
* The cluster minimum is **1 worker on IKS and 2 on ROKS**. CAPIBM checks it before every scale-down and pool removal
  and reports `WaitingForClusterMinimum`; a worker replacement is not held by it
  ([Capacity](./upgrades.md#capacity-during-a-rollout)). IBM refuses a resize or a pool removal below it (`E1437`; CAPIBM then keeps the Nodes
  cordoned and retries at most once every 3 minutes), but not a removal by name: IBM removes even a cluster's last
  worker that way, so CAPIBM's own check is what protects the cluster.
* If IBM reports the pool as autoscaled (the IBM cluster autoscaler add-on), CAPIBM does not resize it
  (`WorkerPoolReady=True`, reason `ExternallyAutoscaled`). Cluster API's autoscaler integration is not supported.

## Removing a pool

Delete the `MachinePool` (Cluster API deletes the `IBMCloudManagedMachinePool` with it):

```console
kubectl delete machinepool my-iks-compute -n default
```

CAPIBM drains every Node of the pool, then calls `removeWorkerPool` and waits until IBM no longer lists the pool
(`Deleting=True` with reasons `DrainingNodes`, then `RemovingWorkerPool`). Pods move to the other pools; if those have
no room, the pods stay `Pending`, their PodDisruptionBudgets stop allowing evictions and the drain reports
`DrainBlocked`, which asks for capacity instead of breaking the workload. No webhook ever rejects a pool deletion.

* The **last** pool cannot be removed: the remaining workers would be below the cluster minimum. The deletion stops in
  `WaitingForClusterMinimum` **before any drain or IBM call**, and the objects stay `Terminating`. The only ways out are
  adding another pool that holds the minimum, or deleting the Cluster. In GitOps this matters; see
  [GitOps](./gitops.md#protect-pool-objects-from-pruning).
* The initial pool can be removed like any other once other pools hold the minimum.
* A pool deletion takes over a replacement or scale-down of the same pool that is still in flight, keeping its cordons.
* When the whole Cluster is deleted, pools make no IBM call and drain nothing: deleting the IBM cluster removes every
  worker ([Deleting a cluster](./deleting.md)).

## One disruption at a time

Scale-down, pool removal and worker replacement (in place or by a surge cycle) remove workers. Before each, CAPIBM
checks, for the whole Cluster:

1. **Settled cluster**: no worker of any pool is provisioning, deploying, reloading or deleting, or has a pending IBM
   operation (`WaitingForSettledCluster`). A worker in such a state for more than 60 minutes is named in the message
   (`WorkerOperationStuck`) and still blocks: IBM retries a worker that is not in a definitive failed state until it
   recovers, which during a large IBM disruption can take hours. A worker in a failed state (`provision_failed`,
   `deploy_failed`) does not block. The 60 minutes are counted in the controller's memory, so after a controller
   restart the report starts again.
2. **Settle delay**: at least 3 minutes since the last disruptive IBM call of any pool of the Cluster, so that IBM's
   lists catch up. A pool that has no status yet (new, or after `clusterctl move`) starts this delay on its first
   observation.
3. **Capacity**, for a scale-down and a pool removal: the ready workers that remain must hold the cluster minimum (1 on
   IKS, 2 on ROKS). A surge cycle skips it, as it returns the pool to its size and keeps at least the desired workers
   minus `maxUnavailable` available. An in-place replacement skips it too: IBM deletes the worker and then creates its replacement in the same pool, so
   the cluster runs one worker short until the replacement is up, and IBM does not apply its minimum to a replace
   (confirmed by IBM's IKS API team). A 1-worker IKS cluster therefore has no worker for that time, a 2-worker ROKS
   cluster one ([Capacity](./upgrades.md#capacity-during-a-rollout)); PodDisruptionBudgets still hold the
   drain.

and it must hold the Cluster's **disruption token**: a `coordination.k8s.io` Lease named
`<cluster>-ibm-worker-disruption` in the Cluster's namespace, so that two pools never disrupt at the same time
(`WaitingForDisruptionToken`). A pool gives the token back when its operation ends, and also when it is idle with
the token still held and the workload cluster shows none of its Nodes still drained (for example when its first cordon
failed and the operation was then no longer wanted). An operation that removes no ready worker (for example stopping a
stalled scale-up by scaling back down) skips checks 1 and 2. A surge cycle holds the token from its growth to its end
(one pool of the Cluster at a time). It releases the token earlier, while nothing of the pool is cordoned or being
removed by it (apart from a worker IBM is still removing, for a removal whose status was lost or for one someone else
started, below), in these cases:

* while it waits because removing a due worker, or a new worker of its own in a zone it holds above the pool's size
  once a worker the pool had is gone, would break its availability bound (`WorkersNotReady`); a new worker it had
  drained for a removal IBM did not take is uncordoned first, and so is every Node a removal whose status was lost
  left cordoned (a cycle resumed after `clusterctl move` during its drain, or after its removal IBM took in part), so
  nothing of the pool stays cordoned while it waits, except the Node of a worker IBM is still removing: that Node keeps
  CAPIBM's cordon, its `drain-owner` marker and its load-balancer exclusion until IBM deletes the worker (minutes), so
  that it takes no pods, which IBM's delete would stop without eviction or PodDisruptionBudgets, and no load-balancer
  traffic; IBM's change of that worker holds every worker removal of the Cluster until then anyway (check 1);
* while IBM's pool asks for more workers than the cycle's grown size, which no record explains (`WaitingForPoolSize`);
  here too it first uncordons the Nodes such a lost removal left cordoned, except that of a worker IBM is still
  removing;
* before its resize back, while it holds for a person: a zone holds more than the pool's size with workers the cycle
  did not create, or still after the cycle's one removal round of its own extra workers there (IBM added workers
  again, or the round left out a worker whose removal IBM did not take) (`WaitingForPoolSize`), or a failed new worker
  that `removeWorker` is not known to take keeps a zone above it (`SurgeWorkerFailed`);
* once its resize back has been sent 4 times without IBM's pool showing it (`SettlingPoolSize`; the resize removes no
  worker).

After a release the cycle goes on without the token: it takes it again only to remove workers, and the refill after its
resize back waits without it, so with `maxUnavailable` above 0 another pool may remove workers while this one is still
below its size.

## How CAPIBM drains

Cluster API drains Nodes only when it deletes Machines, and these MachinePools have none. IBM's own drain on a worker
replacement is a best effort of about 60 seconds that then stops the worker regardless of PodDisruptionBudgets
(measured on IKS 1.36). CAPIBM therefore drains each worker itself, with Cluster API's Machine drain semantics, before
every IBM call that removes it:

1. **Cordon every Node to remove first**, then evict, so evicted pods never land on another Node that is going away.
   CAPIBM also sets the label `node.kubernetes.io/exclude-from-external-load-balancers=true`, because a cordon alone does
   not take a Node out of cloud load balancer pools; the label asks the VPC load balancer to stop sending traffic to the
   Node. IBM's VPC load balancers (of `LoadBalancer` Services and of IBM's ingress) honour it: the Node leaves their
   pools within about 1.5 minutes (observed on IKS 1.36), while a cordon alone leaves it there until the Node is
   deleted. A Node with no pod to evict is cordoned and labelled all the same. Every later check before the IBM call first
   cordons and labels a Node that is not cordoned for the removal, and only then reads it as drained or not: one that
   joined after the drain began, one registered again (a Node object deleted and created again loses the cordon), one a
   person uncordoned. A Node cordoned only then starts its own drain time limit.
2. **Evict** pods through the Eviction API, honouring PodDisruptionBudgets and each pod's grace period, every
   20 seconds until done. DaemonSet pods, mirror pods and pods labelled `cluster.x-k8s.io/drain: skip` are left alone;
   pods labelled `cluster.x-k8s.io/drain: wait-completed` are waited for; `emptyDir` and controller-less pods are evicted
   (Cluster API parity). A pod is never force-deleted.
3. **Wait for volumes to detach** from the Node.
4. Only then does CAPIBM call IBM. A worker without a Node counts as drained.

A PodDisruptionBudget that refuses an eviction holds the operation, with the Node cordoned: `Draining=True`, reason
`DrainBlocked`, listing the pods and budgets (a Warning event `DrainBlocked` on entry and every 30 minutes). Without a
time limit this waits as long as the budget requires, as for a MachineDeployment.

### Drain settings

All settings are Cluster API fields and annotations; CAPIBM adds nothing to its own API for them. They are read on every
reconcile, so an edit takes effect during a drain.

| Setting | Where | Default | Effect |
|---|---|---|---|
| Drain time limit | `MachinePool.spec.template.spec.deletion.nodeDrainTimeoutSeconds` | no limit | after it, CAPIBM stops evicting, emits the Warning `DrainTimeoutExceeded` listing the remaining pods, and continues |
| Volume detach time limit | `MachinePool.spec.template.spec.deletion.nodeVolumeDetachTimeoutSeconds` | no limit | counted from the end of the drain, as in Cluster API, so a long drain never shortens it; after it, CAPIBM stops waiting for the volumes and continues |
| Replacement soak | `MachinePool.spec.template.spec.minReadySeconds` | 0 | a replacement Node must be `Ready` this long before the next worker is touched |
| Skip drain | annotation `machine.cluster.x-k8s.io/exclude-node-draining` | absent | no cordon, no load balancer label, no eviction |
| Skip volume detach wait | annotation `machine.cluster.x-k8s.io/exclude-wait-for-node-volume-detach` | absent | no wait for volume detach |
| Per pod | Pod label `cluster.x-k8s.io/drain: skip` or `wait-completed` | absent | never evicted, or waited for until completed |

Both time limits count per removal, as Cluster API counts them per Machine: a later removal of the same rolling update
cycle (its round for the workers a zone holds above the pool's size) starts them again with its own drain and its own
volume detach wait.

An exclusion annotation counts when present, whatever its value. Put it on the `MachinePool`'s
`spec.template.metadata.annotations` as a steady setting, or on the `IBMCloudManagedMachinePool` as an emergency
override (it can be written even while the `MachinePool` is being deleted). With **both** annotations, a **pool
removal** or a **scale-down** needs no access to the workload cluster at all; that is the escape hatch for a workload
cluster CAPIBM cannot reach
([Troubleshooting](./troubleshooting.md#a-pool-removal-or-scale-down-waits-in-waitingforworkloadcluster)). A worker
replacement still needs the workload cluster, annotations or not: it waits in `WaitingForWorkloadCluster` before its
IBM call, because it has to see the new Node become `Ready`.

### What survives restarts and moves

CAPIBM records the drain on each Node with annotations (prefix
`ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/`): `drain-start-time` (the drain time limit never
restarts), `drain-owner` (`<namespace>/<pool>`; a second pool waits for it while that pool object exists), and
`cordoned` and `excluded-from-lb`, which record what CAPIBM changed. After a controller restart or `clusterctl move`,
the drain resumes from these markers and IBM's worker states. The volume detach wait is timed from
`status.disruption.volumeDetachStartTime` of the `IBMCloudManagedMachinePool`; if that status is lost, the wait starts
again, which can only make it longer. A surge cycle is recorded in `status.disruption` (operation `Surge`, with
`status.disruption.surge`: its base size, the size the pool had when it began, the workers it adds per zone, the newest
worker before it and the time of its resize) and, because `clusterctl move` does not move status, in the annotation
`ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/surge-cycle` on the `IBMCloudManagedMachinePool`, which
CAPIBM writes before every resize and removes when the cycle ends. After a move CAPIBM resumes the cycle from it and
IBM's listing: the workers above the recorded newest worker are the cycle's own, so it never removes a worker that is
not due. The annotation does not record which workers the cycle had asked IBM to remove, so the resumed cycle resizes
the pool back only once IBM lists every worker it is removing deleted, and 3 minutes later. Until IBM deletes such a
worker, its Node keeps CAPIBM's cordon, also when the resumed cycle uncordons the other Nodes it no longer removes. A
zone that the cycle's removal had already left short (IBM turns its auto-rebalance off after a removal by name) holds
fewer workers than the grown size although IBM gave it its new worker: the zone lost a worker it had before the cycle,
or the new worker itself, which the cycle's give-back or its extra removal round removed before the move. The resumed
cycle reads that as a worker the zone lost, not as a growth IBM still owes, and gives its remaining new workers back
at once, within the availability bound once a worker the pool had before the cycle is gone. Never set or edit the
annotation; an annotation CAPIBM cannot read, or that IBM's pool contradicts, holds the
pool's rollout and size changes (`WorkersUpToDate=False`, reason `InvalidConfiguration`) until a person removes it. An aborted operation reverts only CAPIBM's own changes: a Node a person cordoned
stays cordoned. A `drain-owner` that names a pool object that no longer exists (for example after its finalizer was
removed by hand mid-drain) holds no other pool: a pool whose operation drains that Node reverts what the markers record
and cordons the Node as its own, so its drain time limit counts from then. On a Node that no operation drains, the
markers stay, with the cordon and the load-balancer exclusion they record, until you remove the annotations and revert
what they record: uncordon the Node if `cordoned` is `true`, and remove the label
`node.kubernetes.io/exclude-from-external-load-balancers` if `excluded-from-lb` is `true`. A paused Cluster stops
evictions, uncordons and IBM calls.

Events: `DrainStarted`, `DrainCompleted`, `NodeUncordoned`, `WorkerReplaceRequested`, `OperatingSystemChangeRequested`,
`SurgeRequested`, `WorkerRemoveRequested`, `SurgeCompleted` (Normal); `DrainBlocked`, `DrainTimeoutExceeded`,
`UnexpectedScaleDownVictim`, `OperatingSystemChangeRefused`, `SurgeRefused`, `SurgeWorkerFailed`, `SurgeWorkerStuck`,
`SurgeNotApplied`, `SurgeRefillIncomplete` (Warning). From the 10th distinct message of one of these reasons about a
pool on, counted across rollouts as long as each comes less than 10 minutes after the one before (so a rollout that
directly follows another is hit from an earlier worker), a listing of the events shows only the latest message of that
reason, because Kubernetes' event recorder combines similar events;
[Conditions, events and annotations](./reference.md#ibmcloudmanagedmachinepool) says how to follow every worker.

## Things to know

* Labels and taints set on individual Nodes are lost when IBM replaces the worker; pool-level labels and taints are not
  supported yet.
* A replacement worker gets a new worker ID, Node name, IP address and provider ID.
* OpenShift Data Foundation: IBM requires scaling its mon and osd components down before a worker update. CAPIBM's
  drain never forces, so ODF's PodDisruptionBudgets block it safely (`DrainBlocked`). Keep `workerUpdates.policy:
  Manual` (the default) on ODF pools: CAPIBM then replaces no ODF worker on its own, neither for the control plane's
  minor or a new fix pack nor for a change of `spec.operatingSystem` or a CA rotation; follow IBM's procedure, then roll
  the pool with `spec.rollout.after`, also when a CA rotation of the control plane waits for its workers.
  Portworx volumes must be reattached by hand after a replacement.
* ROKS platform components (router, registry, monitoring) bring their own PodDisruptionBudgets, which may allow no
  disruption on very small clusters, where an in-place replacement (`maxSurge: 0`) leaves the cluster one worker short;
  the default surge adds the new workers before it drains, so the cluster keeps its size. A refused eviction holds the
  drain in `DrainBlocked` either way. Use the HA topology for clusters whose rollouts must not wait for that.
* A CA rotation of the control plane (`spec.certificateAuthority.rotateAfter`,
  [CA rotation](./kubeconfig-and-security.md#ca-rotation)) needs every worker of every pool that IBM created before its
  create step ended replaced, also one that never joined the cluster as a Node: IBM's own check counts every worker IBM
  lists, also one IBM created during the create step (observed on IBM Cloud 2026-11-29). IBM reports no creation date for a worker, so CAPIBM tells them by their Node and by the control plane's
  listing of the cluster's workers at the start of the rotation (`status.certificateAuthority.rotation.workers`). Under
  `Automatic` CAPIBM replaces them, through the same checks and the same disruption token as above (one pool of the
  Cluster at a time), as the pool's `spec.rollout.strategy` says: by default through surge cycles, whose
  `WorkerRemoveRequested` events name the reason `CARotationRequested`; with `maxSurge: 0` in place, `maxUnavailable`
  workers at a time with `update=true`, whose `WorkerReplaceRequested` events name it. IBM takes the surge's resizes
  and removals during every step of a rotation (observed on IBM Cloud 2026-11-29). Under `Manual` CAPIBM replaces none
  of them on its own: `WorkersUpToDate=False`, reason `CARotationWaitingForRollout`, counts them, names the cutoff and
  says to set `spec.rollout.after` to a time after it (or after the later time of the control plane's listing, which
  it then names, while the pool has a worker that only that listing counts: `status.caRotation.workersByListing`),
  which then replaces them the same way (reason `RolloutRequested`). Either way `status.caRotation`
  tells the control plane how many of the pool's workers are left (`workersToReplace` for the cutoff
  `workersCreatedBefore`), and the control plane rotates only once every pool reports none. A worker in that listing
  without a Node is counted and replaced too (first of its pool, since it adds no capacity; no replace of the pool
  waits for it, so several of them do not hold each other); under `Manual` your `spec.rollout.after` at or after the
  listing's time replaces it, because IBM created it before the listing. A worker IBM created after the listing is counted by
  its Node: one whose Node joined before the create step ended (a scale-up during the step) is replaced too, one created
  later (a replacement, a scale-up after the step) is not the rotation's. A replacement that never joins holds the pool's rollout, and with it the
  rotation: an in-place replace waits until its Node is Ready, and a surge cycle gives its new workers back an hour
  after the growth (`SurgeWorkerStuck`) and grows the pool again with backoff
  ([Troubleshooting](./troubleshooting.md#the-ca-rotation-does-not-finish)). IBM pools that no
  IBMCloudManagedMachinePool manages are not replaced at all: replace their workers yourself, or manage the pools.
