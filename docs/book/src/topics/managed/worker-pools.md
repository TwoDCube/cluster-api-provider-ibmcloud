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
* `entitlement` is OpenShift only (`InvalidForDistribution`).
* On an OpenShift cluster with OVN-Kubernetes, no subnet of the pool's zones may overlap 100.64.0.0/16, 100.88.0.0/16
  or 169.254.64.0/18 (`SubnetOverlapsNetworkPlugin`; unlike the rules above, checked only when CAPIBM is about to
  create the pool, after it listed the IBM pools, so an existing pool is not affected): OVN-Kubernetes uses these
  ranges on IBM Cloud, and pod networking to and from workers there would fail. The control plane checked the zones the
  `IBMCloudManagedCluster` had at create; this check covers a zone added later
  ([Container network plugin](./creating-a-cluster.md#container-network-plugin-openshift)).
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
   (`status.operatingSystemObservedTime`) are replaced, one at a time per Cluster and drained, with IBM's update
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
     them, one at a time and drained, with IBM's update (which also brings them onto the control plane's minor and IBM's
     newest fix pack of it), or set spec.workerUpdates.policy: Automatic". Set
     [`spec.rollout.after`](./upgrades.md#rolling-workers-on-request-specrolloutafter) as it says when you want the
     workers moved; every worker whose Node is older is replaced then.

   Every [disruption check](#one-disruption-at-a-time) applies except the cluster minimum, which holds no replacement
   (a 1-worker IKS cluster has no worker while its only one is replaced), and replacements wait while the control plane
   updates.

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
UBUNTU_24_64 to have CAPIBM replace them, one at a time and drained". Setting the field to the pool's value finishes such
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
  the scale-down and uncordons what CAPIBM cordoned; so does raising it after a call that IBM's worker list shows it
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
  ([Capacity](./upgrades.md#capacity-a-replacement-leaves-a-gap)). IBM refuses a resize or a pool removal below it (`E1437`; CAPIBM then keeps the Nodes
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

Scale-down, pool removal and worker replacement remove workers. Before each, CAPIBM checks, for the whole Cluster:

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
   IKS, 2 on ROKS). A replacement skips it: IBM deletes the worker and then creates its replacement in the same pool, so
   the cluster runs one worker short until the replacement is up, and IBM does not apply its minimum to a replace
   (confirmed by IBM's IKS API team). A 1-worker IKS cluster therefore has no worker for that time, a 2-worker ROKS
   cluster one ([Capacity](./upgrades.md#capacity-a-replacement-leaves-a-gap)); PodDisruptionBudgets still hold the
   drain.

and it must hold the Cluster's **disruption token**: a `coordination.k8s.io` Lease named
`<cluster>-ibm-worker-disruption` in the Cluster's namespace, so that two pools never disrupt at the same time
(`WaitingForDisruptionToken`). A pool gives the token back when its operation ends, and also when it is idle with
the token still held and the workload cluster shows none of its Nodes still drained (for example when its first cordon
failed and the operation was then no longer wanted). An operation that removes no ready worker (for example stopping a
stalled scale-up by scaling back down) skips checks 1 and 2.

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
   deleted.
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
again, which can only make it longer. An aborted operation reverts only CAPIBM's own changes: a Node a person cordoned
stays cordoned. A `drain-owner` that names a pool object that no longer exists (for example after its finalizer was
removed by hand mid-drain) holds no other pool: a pool whose operation drains that Node reverts what the markers record
and cordons the Node as its own, so its drain time limit counts from then. On a Node that no operation drains, the
markers stay, with the cordon and the load-balancer exclusion they record, until you remove the annotations and revert
what they record: uncordon the Node if `cordoned` is `true`, and remove the label
`node.kubernetes.io/exclude-from-external-load-balancers` if `excluded-from-lb` is `true`. A paused Cluster stops
evictions, uncordons and IBM calls.

Events: `DrainStarted`, `DrainCompleted`, `NodeUncordoned`, `WorkerReplaceRequested`, `OperatingSystemChangeRequested`
(Normal); `DrainBlocked`, `DrainTimeoutExceeded`, `UnexpectedScaleDownVictim`, `OperatingSystemChangeRefused` (Warning).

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
  disruption on very small clusters, where a replacement leaves the cluster one worker short; a refused eviction holds
  the drain in `DrainBlocked`. Use the HA topology for clusters whose rollouts must not wait for that.
* A CA rotation of the control plane (`spec.certificateAuthority.rotateAfter`, [CA
  rotation](./kubeconfig-and-security.md#ca-rotation)) needs every worker of every pool that IBM created before its
  create step began replaced, also one that never joined the cluster as a Node: IBM's own check counts every worker IBM
  lists. IBM reports no creation date for a worker, so CAPIBM tells them by their Node and by the control plane's
  listing of the cluster's workers at the start of the rotation (`status.certificateAuthority.rotation.workers`). Under
  `Automatic` CAPIBM replaces them, through the same checks and the same disruption token as above, one worker at a time
  per Cluster, with `update=true`; `WorkersUpToDate` and the `WorkerReplaceRequested` event name the reason
  `CARotationRequested`. Under `Manual` CAPIBM replaces none of them on its own: `WorkersUpToDate=False`, reason
  `CARotationWaitingForRollout`, counts them, names the cutoff and says to set `spec.rollout.after` to a time after it
  (or after the later time of the control plane's listing, which it then names), which then replaces them the same way (reason `RolloutRequested`). Either way `status.caRotation` tells the control
  plane how many of the pool's workers are left (`workersToReplace` for the cutoff `workersCreatedBefore`), and the
  control plane rotates only once every pool reports none. A worker in that listing without a Node is counted and
  replaced too (first of its pool, since it adds no capacity; no replace of the pool waits for it, so several of them do
  not hold each other); under `Manual` your `spec.rollout.after` at or after the listing's time replaces it, because IBM
  created it before the listing. A worker IBM created after the listing (a replacement, a scale-up) is not the
  rotation's; one it created between the cutoff and the listing is replaced once more than IBM needs under `Automatic`.
  A replacement that never joins holds its replace, and with it the pool's other replacements and the rotation, until
  its Node is Ready ([Troubleshooting](./troubleshooting.md#the-ca-rotation-does-not-finish)). IBM pools that no IBMCloudManagedMachinePool
  manages are not replaced at all: replace their workers yourself, or manage the pools.
