# Deleting a cluster

## Delete the Cluster, nothing else

```console
kubectl delete cluster my-iks -n default
```

Cluster API deletes the `MachinePool`s first, then the control plane, then the `IBMCloudManagedCluster`:

1. **Pools**: because the whole Cluster is going away, the pools make **no IBM call and drain nothing**; deleting the IBM
   cluster removes every worker. Their finalizers go at once.
2. **Control plane** (`Deleting=True` with these reasons): CAPIBM checks once more that the IBM cluster is the one this
   control plane created or proved (the same binding checks as always), records the time and sends **one** `DELETE`
   (`DeletionRequested`), which asks IBM to keep or delete the cluster's persistent storage as
   [`spec.deletion.persistentStorage`](#persistent-storage) says, then waits while IBM deletes it
   (`WaitingForIBMDeletion`). IBM answers `204` at once and stops listing the cluster about 5 minutes later on both
   distributions. If IBM still does not show the cluster as deleting 10 minutes after the request, CAPIBM sends the
   `DELETE` again. When the cluster is gone, CAPIBM emits the Warning event `LeftoverResources` (below) and removes the
   finalizer. The kubeconfig Secret is garbage-collected with the control plane.
3. **`IBMCloudManagedCluster`**: nothing to do in IBM Cloud; it never created anything.

Do **not** delete the `IBMCloudManagedControlPlane` or the `IBMCloudManagedCluster` on their own. The validating webhooks
reject that while their `Cluster` exists and is not being deleted, whether the `ManagedKubernetes` feature gate is on or
off, because a deletion cannot be taken back: a control plane keeps its finalizer and CAPIBM carries out its deletion
once the gate is on again, while the `IBMCloudManagedCluster`, which has no finalizer, goes at once and leaves the
control plane unable to manage or delete its IBM cluster. The rejections read:

* control plane: "delete Cluster \<name\> instead; deleting the control plane alone would delete the IBM cluster";
* `IBMCloudManagedCluster`: "delete Cluster \<name\> instead; IBMCloudManagedControlPlane/\<cp\> still needs this
  IBMCloudManagedCluster to manage and delete its IBM cluster".

The control plane's deletion is allowed when the `Cluster` is being deleted or is gone, during `clusterctl move`, and
while no IBM cluster can exist yet. The `IBMCloudManagedCluster`'s deletion is allowed during `clusterctl move`, when the
`Cluster` is gone or no longer references it, and when its control plane is gone or cannot have an IBM cluster yet.

While the `Cluster` is being deleted, the `IBMCloudManagedCluster` stays until its control plane is gone, because the
control plane needs its resource group to prove which IBM cluster to delete; Cluster API itself deletes it only after
the control plane. A tool that deletes every object at once, such as `kubectl delete -f` on the cluster's manifest or a
GitOps prune, gets "leave this deletion to Cluster API: Cluster \<name\> is being deleted, and
IBMCloudManagedControlPlane/\<cp\> still needs this IBMCloudManagedCluster to delete IBM cluster \<id\>; ..." for that
one object. Nothing needs to be done: the rest of the deletion goes on, and the `IBMCloudManagedCluster` goes last.

If a control plane is deleted without its `Cluster` anyway, CAPIBM waits until all `MachinePool`s of its Cluster are
gone (`WaitingForWorkersDeletion`) and deletes nothing before that.

Pool deletions are never rejected; see [Worker pools](./worker-pools.md#removing-a-pool).

## Persistent storage

`spec.deletion.persistentStorage` of the `IBMCloudManagedControlPlane` says what CAPIBM asks IBM to do with the
cluster's persistent storage, such as the VPC Block volumes of its persistent volumes, when CAPIBM deletes the IBM
cluster:

| Value | IBM's `DELETE` | What CAPIBM asks for |
|---|---|---|
| `Retain` (also when omitted) | `deleteResources=false` | Keep the storage: it stays in your account, and is billed, until you delete it. |
| `Delete` | `deleteResources=true`, as `ibmcloud ks cluster rm --delete-storage` | Delete the cluster's persistent storage. **Deleted data cannot be recovered.** VPC Block volumes may remain all the same (below), so check for them after the deletion. |

IBM's documentation conflicts on what `Delete` removes:

* [IBM: Removing Block Storage for VPC](https://cloud.ibm.com/docs/containers?topic=containers-storage-block-vpc-remove)
  (last updated 2026-05-14) says that a cluster deleted with its persistent storage takes along the storage that a
  storage class with `reclaimPolicy: Delete` provisioned.
* [IBM: Removing clusters](https://cloud.ibm.com/docs/containers?topic=containers-remove) (last updated 2026-08-03), the
  newer page, says in its removal steps: "VPC Block Storage is not removed automatically, even if you used a `Delete`
  storage class."

Both pages say that statically provisioned storage and storage of a storage class with `reclaimPolicy: Retain` remain,
and are billed (IBM deletes only their PersistentVolume and PersistentVolumeClaim); the first adds that the storage of a
cluster deleted in an unhealthy state may remain as well. Observed on IBM Cloud (IKS 1.36 on VPC, a volume of IBM's
default storage class `ibmc-vpc-block-10iops-tier` with `reclaimPolicy: Delete`): with `Delete` the volume was gone
when IBM reported the cluster deleted; with `Retain` it remained, unattached. That covers one storage class on a healthy
cluster, so treat `Delete` as a request, not a guarantee: before you delete the Cluster, list its persistent
volumes on the workload cluster, and after the deletion delete the VPC Block volumes that remain. The IBM VPC Block CSI
driver names each volume after its PersistentVolume (`pvc-<uid>`), and the PersistentVolume's volume handle is the
volume's ID:

```console
kubectl get pv -o custom-columns=NAME:.metadata.name,VOLUME_ID:.spec.csi.volumeHandle
```

On VPC, `Delete` asks for nothing else: IBM removes subnets with a cluster only on classic infrastructure
([IBM: Removing clusters](https://cloud.ibm.com/docs/containers?topic=containers-remove)), and CAPIBM never deletes VPC
resources. The ROKS registry bucket stays with either value ([below](#what-stays-behind)).

The field is mutable; the templates set it from `DELETION_PERSISTENT_STORAGE` (default `Retain`). CAPIBM reads it each
time it sends the `DELETE`, so set it **before** you delete the Cluster:

```console
kubectl patch ibmcmcp my-iks-control-plane -n default --type merge \
  -p '{"spec":{"deletion":{"persistentStorage":"Delete"}}}'
kubectl delete cluster my-iks -n default
```

A change made after CAPIBM sent its `DELETE` takes effect only if CAPIBM sends the `DELETE` again, which it does only
when IBM does not show the cluster as deleting 10 minutes later. The `LeftoverResources` event reads the field when the
cluster is gone, so after such a late change it names the new value, not the one the `DELETE` carried.

## What stays behind

CAPIBM only **references** your VPC, so some resources remain after the IBM cluster is deleted. The
`LeftoverResources` event lists them by name and says what CAPIBM's `DELETE` asked IBM to do with the cluster's
storage.

**Kept on purpose:**

* With `spec.deletion.persistentStorage: Retain` (the default), the storage of the cluster's persistent volumes, such
  as their VPC Block volumes. With `Delete`, the storage that IBM does not delete, which may include VPC Block volumes
  ([above](#persistent-storage)).
* For ROKS, the internal registry bucket in your Cloud Object Storage instance, with either value: IBM's `DELETE` can
  delete it (`deleteOpenShiftRegistryCOSBucket`), but the IBM Cloud Kubernetes Service SDK that CAPIBM uses cannot send
  that parameter yet. Delete the bucket yourself when you no longer need the registry's images.

The event names only what CAPIBM asked for, never what IBM did with the storage. CAPIBM records the time of its
`DELETE` before it sends it and keeps the time when the `DELETE` fails, so it cannot tell a `DELETE` that IBM accepted
from one that IBM refused (for example with `403`) before the cluster was deleted elsewhere. So when CAPIBM sent a
`DELETE`, the event adds that whoever deleted the cluster decided what happened to its storage if that `DELETE` failed
or the cluster was deleted elsewhere. If the IBM cluster was deleted outside CAPIBM before CAPIBM sent any `DELETE`, for
example in the IBM Cloud console, the event says that whoever deleted the cluster decided what happened to its storage.

**Removed by IKS within about 10 minutes** of the cluster's disappearance (measured: all were gone at the first sample
10 minutes after the 404, while nothing else in the VPC changed for 3 hours):

* the VPC load balancers `kube-<clusterID>-*`;
* the security groups `kube-<clusterID>`, `kube-lbaas-<clusterID>` and `kube-vpegw-<clusterID>`;
* the cluster's VPE gateway `iks-<clusterID>`.

Until IKS has removed them, deleting the cluster's subnets or the VPC fails with `409`. Wait and retry.

**Never removed by IBM** (shared by every cluster in the VPC):

* the VPE gateways `iks-api-<vpcID>`, `iks-cos-<vpcID>`, `iks-cos-config-<vpcID>`, `iks-riaas-<vpcID>` and
  `iks-registry-<vpcID>`;
* the security group `kube-vpegw-<vpcID>`;
* possibly a VPE gateway for IAM: since November 2026 IKS adds one to every VPC that contains a cluster
  ([IBM](https://cloud.ibm.com/docs/containers?topic=containers-vpc-iam-vpe-gateway)). IBM documents neither its name
  nor whether it is ever deleted, so look for it among the VPC's VPE gateways.

IBM: "These shared VPE Gateways are not deleted, even if all the clusters in a VPC are deleted, in case other resources
are using them. If you no longer have any VPC clusters in the VPC, and if no other resources are using these shared VPE
Gateways, then you can delete these from the VPC portal." Delete them only when no cluster or other resource in the VPC
uses them.

## When CAPIBM does not delete

CAPIBM never sends `DELETE` for a cluster it cannot prove it owns, and it never removes its finalizer while it may still
own a cluster it cannot see. These states need a person:

| `Deleting` reason | Meaning | What to do |
|---|---|---|
| `OwnershipNotProven` | the IBM cluster that the kubeconfig Secret's `cluster-id` names differs in name, resource group, distribution or provider, or the Secret's credential does not pass the cluster-admin access review there | put a fresh `ibmcloud ks cluster config --admin` kubeconfig into the Secret ([clusterctl move](./clusterctl-move.md#recovering-from-ownershipnotproven)), or remove the finalizer by hand to leave the IBM cluster alone |
| `OwnershipNotProven` (message "... named by status.clusterID, does not match this control plane: ...") | the IBM cluster that `status.clusterID` names differs in name, resource group, distribution or provider; `status.clusterID` decides this, not the kubeconfig Secret, so a new Secret changes nothing | check that cluster in IBM Cloud: if it belongs to this Cluster, delete it there, and CAPIBM removes the finalizer once it finds the cluster gone; otherwise remove the finalizer by hand to leave the IBM cluster alone |
| `PossibleOwnClusterFound` | a create attempt's outcome was unknown, and a same-named IBM cluster appeared whose creation time does not prove it is ours | check in IBM Cloud: if it is this Cluster's, delete it there; otherwise remove the finalizer by hand |
| `IBMClusterNotVisible` | IBM says the cluster does not exist, but the stored kubeconfig still works against it: "The credentials of the CAPIBM controller identity cannot see IBM cluster \<id\> in account \<account-id\>, but its kubeconfig Secret still authenticates against it; check the account and IAM scope of those credentials. ..."; once reported, it stays while the kubeconfig cannot be checked ("... authenticated against it before but cannot be checked now (...); ...") | give CAPIBM's credentials access to that account and resource group (for example after a move to a management cluster with other credentials), or remove the finalizer by hand to leave the IBM cluster alone |
| `WaitingForInfrastructure` | the `IBMCloudManagedCluster` is gone while an IBM cluster may exist; CAPIBM needs its resource group to prove which cluster to delete | re-apply it from its manifest, or remove the finalizer by hand to leave the IBM cluster alone |
| `DeleteFailed` | IBM reports `delete_failed` | open an IBM support case; CAPIBM never sends `DELETE` again for it |
| `PermissionDenied` | IBM refused a call of the deletion with 403: the lookup of the cluster, the CA fetch of the ownership proof, or the `DELETE`; the message names the call | grant the Kubernetes Service role ([Prerequisites](./prerequisites.md#iam-permissions)); CAPIBM checks again every 15 minutes |
| `PermissionDenied` | IBM answered a call of the deletion with 401 ("IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while \<action\>; ..."), or the IAM token service refused the API key before the call was sent ("The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP \<status\> while \<action\>, so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key) | no role is missing: IBM does not accept the API key the manager was installed with (`IBMCLOUD_API_KEY`), for example because it was deleted; check the key, or replace it; CAPIBM checks again after about 5 minutes |

When IBM answers 404 for a known cluster before CAPIBM sent its `DELETE` and the stored kubeconfig cannot be checked
(the API server does not answer, or answers with a 5xx), CAPIBM cannot tell a cluster its credentials cannot see from
one that is gone. It reports `WaitingForIBMDeletion` ("IBM answers 404 for cluster \<id\>, and its kubeconfig Secret
could not be checked against it (...); ...") and checks again every minute until 30 minutes after the deletion started;
then it counts the cluster as deleted out of band and removes the finalizer. A kubeconfig that is rejected (401, a
certificate that no longer verifies) removes the finalizer at once.

A Cluster deleted right after its create request may name an IBM cluster that IBM does not list yet: one IBM accepted
("IBM Cloud does not list cluster \<id\> yet; CAPIBM sent its create request at \<time\> and waits until \<time\> for
IBM to list it before it counts the cluster as gone"), or one whose create answer was lost ("IBM Cloud lists no cluster
named \<name\> yet; a create request sent at \<time\> may still have created it, ..."). Either way CAPIBM reports
`WaitingForIBMDeletion` and keeps the finalizer until 30 minutes after that create request, so that a cluster IBM lists
late is still found and deleted instead of left running.

Removing a finalizer by hand (`kubectl patch ibmcmcp <name> -n <namespace> --type json -p
'[{"op":"remove","path":"/metadata/finalizers"}]'`) deletes the object without touching IBM Cloud: the IBM cluster, if
any, keeps running and billing until you delete it in IBM Cloud.

If an IBM cluster with the Cluster's name exists that CAPIBM did not create (for example after `ClusterNameConflict`),
deleting the Cluster removes the finalizer with a Warning event `IBMClusterNotDeleted` naming that cluster ("IBM cluster
\<name\> (ID \<id\>, created \<date\>) was not deleted: CAPIBM cannot prove it created it for this Cluster"). Delete it
in IBM Cloud yourself if it is yours.

If a create request of CAPIBM's had an unknown outcome (a timeout, a 5xx or a 429 during the create) and IBM still lists
no cluster of that name 30 minutes after it, the deletion removes the finalizer as well, with a Warning event
`IBMClusterNotDeleted` ("IBM Cloud lists no cluster named \<name\> in resource group \<id\>, so CAPIBM deleted none,
but a create request CAPIBM sent at \<time\> has an unknown outcome ..."). IBM documents no maximum delay before it lists
a new cluster, and during an IBM incident a create can stay queued, so a cluster of that name can still appear later; if
it does, it was created for this Cluster: delete it in IBM Cloud.

The same holds for a create IBM accepted (it returned the cluster ID) but never listed: 30 minutes after the create
request the deletion removes the finalizer with a Warning event `IBMClusterNotDeleted` ("IBM accepted the create
request CAPIBM sent at \<time\> for cluster \<name\> (ID \<id\>) in resource group \<group\>, but never listed the
cluster, and IBM Cloud reports no cluster \<id\> now, so CAPIBM deleted none; ..."), and no `LeftoverResources` event,
since that cluster may never have existed. If a cluster with that ID appears later, delete it in IBM Cloud.

Likewise, deleting a pool object leaves the IBM pool alone, with the Warning event `WorkerPoolNotRemoved`, when another
`IBMCloudManagedMachinePool` of the Cluster that is not being deleted itself still claims the same `poolName` (so
deleting every claimant removes the IBM pool), or when the IBM pool has another flavor and so is not this object's pool
(`PoolConflict`). A scale-down or replacement this object left unfinished ends with it: CAPIBM reverts its cordons on
the Nodes (the event says how many) and releases the disruption token before the finalizer goes. When that operation
already asked IBM to remove workers, the deletion first waits in `WaitingForWorkerRemoval` (`Deleting`) until IBM has
removed them, however long that takes: IBM retries a worker operation it accepted until it is done, which during a
large IBM disruption can take hours. After 60 minutes the message says so (`WorkerOperationStuck`) and names the way
out for a call IBM never took: remove the annotation
`ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/drain-owner` from those Nodes, and CAPIBM reverts its
cordons and load-balancer exclusions (and its other drain annotations) on them and removes the finalizer. While the
workload cluster is not connected the deletion waits in `WaitingForWorkloadCluster`, unless both
[exclusion annotations](./worker-pools.md#drain-settings) are set.

## Keep the gate on until the deletion is done

With the `ManagedKubernetes` gate off, nothing removes the control plane finalizer: the deletion hangs while IBM keeps
billing ([the clusterctl upgrade trap](./prerequisites.md#enable-the-feature-gate)).
