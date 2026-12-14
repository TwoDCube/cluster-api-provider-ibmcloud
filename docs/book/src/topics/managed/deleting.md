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
   [`spec.deletion.persistentStorage`](#persistent-storage) says and, when the control plane names one, its registry
   bucket as [`spec.deletion.registryBucket`](#registry-bucket) says, then waits while IBM deletes it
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
cluster's persistent storage, such as the VPC Block volumes, VPC File shares and VPC Block snapshots of its persistent
volumes, when CAPIBM deletes the IBM cluster:

| Value | IBM's `DELETE` | What CAPIBM asks for |
|---|---|---|
| `Retain` (also when omitted) | `deleteResources=false` | Keep the storage: it stays in your account, and is billed, until you delete it. |
| `Delete` | `deleteResources=true`, as `ibmcloud ks cluster rm --delete-storage` | Delete the storage that the cluster owns. **Deleted data cannot be recovered.** Storage of storage classes with `reclaimPolicy: Retain` and VPC Block snapshots were observed to remain ([below](#what-ibm-deletes)), so check for them after the deletion. |

### What IBM deletes

IBM never deletes anything that the cluster does not own, with either value: volumes, file shares and snapshots that
you or another cluster created stay, and so does statically provisioned storage. For what the cluster itself created,
this is what IBM did when healthy clusters on VPC were deleted in `eu-de`, with the storage classes named in the table,
which IBM installs, and with VPC Block snapshots taken through `VolumeSnapshotClass`es of the test's own, one per
`deletionPolicy` (observed on IBM Cloud with ROKS 4.22 on 2026-11-26, and for the first row also with IKS 1.36 on
2026-11-18):

| Created by the cluster | `Retain` | `Delete` |
|---|---|---|
| VPC Block volume of a storage class with `reclaimPolicy: Delete` (`ibmc-vpc-block-10iops-tier`) | stays, unattached | deleted by the time IBM stops listing the cluster |
| VPC Block volume of a storage class with `reclaimPolicy: Retain` (`ibmc-vpc-block-retain-10iops-tier`) | stays, unattached | stays, unattached |
| VPC File share of a storage class with `reclaimPolicy: Delete` (`ibmc-vpc-file-500-iops`) | stays, with its mount target | deleted by the time IBM stops listing the cluster |
| VPC File share of a storage class with `reclaimPolicy: Retain` (`ibmc-vpc-file-retain-500-iops`) | stays, with its mount target | stays, with its mount target |
| VPC Block snapshot of a `VolumeSnapshot`, `deletionPolicy: Delete` or `Retain` | stays | stays, also with `deletionPolicy: Delete` and after its source volume is deleted |
| VPC load balancer of a `Service` of type `LoadBalancer` | removed within minutes ([below](#what-stays-behind)) | removed within minutes ([below](#what-stays-behind)) |

So, with the classes in the table, `Delete` removed exactly the volumes and file shares that IBM's storage drivers
created for a storage class with `reclaimPolicy: Delete`. Everything else in the storage rows remained and is billed
until you delete it. The load balancers are not storage: IBM removes them with either value. IKS uses the same IBM
storage drivers on VPC, but only the first row was observed there. IBM's documentation adds that the storage of a
cluster deleted in an unhealthy state may remain as well; on the first row it contradicts itself
([Removing Block Storage for VPC](https://cloud.ibm.com/docs/containers?topic=containers-storage-block-vpc-remove) and
[Removing clusters](https://cloud.ibm.com/docs/containers?topic=containers-remove)), and the table shows what IBM did.

The table follows the reclaim policy of the storage class that the volume or file share was provisioned with: IBM's
storage drivers recorded it on the VPC resource as the tag `reclaimpolicy:<value>` (observed on ROKS 4.22). Not
observed, so check after the deletion:

* storage classes not in the table (your own classes, other tiers);
* a PersistentVolume whose reclaim policy was changed after it was provisioned: to keep a volume or file share of a
  `reclaimPolicy: Delete` storage class, delete the cluster with `Retain`, or copy or snapshot its data first;
* VPC File snapshots, and snapshots taken through IBM's own `VolumeSnapshotClass`es.

Before you delete the Cluster, list its storage on the workload cluster, so that you can find what remains
afterwards. IBM's storage drivers name each volume and file share after its PersistentVolume (`pvc-<uid>`). A
PersistentVolume's volume handle is the VPC Block volume's ID, or for a file share `<share ID>#<mount target ID>`; a
VolumeSnapshotContent's snapshot handle is the VPC snapshot's CRN, which ends with `snapshot:<snapshot ID>`. Read the
reclaim policy that the table goes by from the storage class, not from the PersistentVolume:

```console
kubectl get pv -o custom-columns=NAME:.metadata.name,CLASS:.spec.storageClassName,HANDLE:.spec.csi.volumeHandle
kubectl get storageclass -o custom-columns=NAME:.metadata.name,RECLAIM:.reclaimPolicy
kubectl get volumesnapshotcontent -o custom-columns=NAME:.metadata.name,POLICY:.spec.deletionPolicy,HANDLE:.status.snapshotHandle
```

After the deletion, when the workload cluster can no longer be asked, the volumes and file shares can still be found
by a tag: IBM's storage drivers also tagged each of them `clusterid:<clusterID>` (observed on IBM Cloud on ROKS 4.22 and,
for a VPC Block volume, on IKS 1.36). The VPC Block snapshots carried no tags, so only the listing made before the deletion names them.

A VPC File share that remains keeps its mount target, a network interface in the cluster's security group
`kube-<clusterID>` and in the subnet, so IBM cannot remove the cluster's security groups
([below](#what-stays-behind)), and the subnet cannot be deleted, until that mount target is deleted (observed on ROKS
4.22). To keep the share and its data, delete only its mount target: VPC File Storage deletes a mount target on its own
and leaves the share ([IBM: Managing file shares](https://cloud.ibm.com/docs/vpc?topic=vpc-file-storage-managing)).

On VPC, `Delete` asks for nothing else: IBM removes subnets with a cluster only on classic infrastructure
([IBM: Removing clusters](https://cloud.ibm.com/docs/containers?topic=containers-remove)), and CAPIBM never deletes VPC
resources. Neither value decides about the registry bucket:
[`spec.deletion.registryBucket`](#registry-bucket) does.

The field is mutable; the templates set it from `DELETION_PERSISTENT_STORAGE` (default `Retain`). CAPIBM reads it each
time it sends the `DELETE`, so set it **before** you delete the Cluster:

```console
kubectl patch ibmcmcp my-iks-control-plane -n default --type merge \
  -p '{"spec":{"deletion":{"persistentStorage":"Delete"}}}'
kubectl delete cluster my-iks -n default
```

A change made after CAPIBM sent its `DELETE` takes effect only if CAPIBM sends the `DELETE` again, which it does only
when IBM does not show the cluster as deleting 10 minutes later. CAPIBM records what each `DELETE` carried in
`status.deletionRequest` before it sends it, and the `LeftoverResources` event names that record, so after such a late
change the event still names what the `DELETE` asked for, not the new value.

## Registry bucket

For ROKS, IBM creates a bucket for the cluster's internal image registry in the Cloud Object Storage instance of
`spec.imageRegistry.cos`, together with a service key that gives the cluster access to it. IBM names the
bucket `roks-<clusterID>-<suffix>` (observed on IBM Cloud, for example `roks-dc3n7nkf024gfd3v55f0-c451`).
`spec.deletion.registryBucket` of the `IBMCloudManagedControlPlane` says what CAPIBM asks IBM to do with them when
CAPIBM deletes the IBM cluster:

| Value | IBM's `DELETE` | What CAPIBM asks for |
|---|---|---|
| `Retain` (also when omitted) | no `deleteOpenShiftRegistryCOSBucket`: IBM's default | Keep the bucket, the images in it and its service key: the outcome of `ibmcloud ks cluster rm -f` without `--delete-openshift-registry-cos-bucket`, or of answering no to the CLI's bucket prompt. A kept bucket stays in the instance, billed, until you delete it. |
| `Delete` | `deleteOpenShiftRegistryCOSBucket=true` | Delete the bucket, with every image in it, and its service key, as `ibmcloud ks cluster rm --delete-openshift-registry-cos-bucket` does. **Deleted images cannot be recovered.** |

`Retain` is IBM's own default. IBM's API keeps the bucket and its service key when the `DELETE` does not name them,
the same default as the IBM Cloud CLI (confirmed by the IKS API team). IBM's CLI reference says so for
`cluster rm -f`, which runs without prompts: "The COS bucket and it's associated service key is not deleted unless
the `delete-openshift-registry-cos-bucket` option is also provided"; without `-f` the CLI asks whether to delete them
([IBM: CLI reference, `cluster rm`](https://cloud.ibm.com/docs/openshift?topic=openshift-kubernetes-service-cli#cluster-rm-cli)).
IBM's registry documentation, which does not mention that option, says that the bucket's data "remains even if you
delete the cluster"
([IBM: Backing up your internal image registry](https://cloud.ibm.com/docs/openshift?topic=openshift-registry#cos_image_registry)).
CAPIBM sends `Retain` as no parameter, the form observed to keep the bucket (below); the CLI asks for the same default
with an explicit `deleteOpenShiftRegistryCOSBucket=false`.

Which clusters have a registry bucket is IBM's business, and CAPIBM does not tie the field to a distribution: it
sends the choice whenever the field is set, for either distribution. IBM creates no registry bucket for an IKS cluster
today, so the IKS templates do not set the field. What IBM answers to `Delete` for a cluster without a registry bucket
is **not verified** yet: should IBM refuse that `DELETE`, the `Deleting` condition names IBM's HTTP status and code
while CAPIBM sends the `DELETE` again every 10 minutes, and says that the `DELETE` asked IBM to delete the registry
bucket; setting the field to `Retain`, or removing it, lets the next `DELETE` through. The field is independent of `persistentStorage`, so either one can be `Retain` while the other
is `Delete`. IBM deletes the bucket and the service key itself; CAPIBM never calls Cloud Object Storage.
IBM documents one Cloud Object Storage role for the registry, the **Administrator** platform role on the instance,
which the [IAM permissions](./prerequisites.md#iam-permissions) ask for; it documents no role of its own for deleting
the bucket and the service key.

What IBM did, observed on IBM Cloud with ROKS 4.22 on 2026-11-26: after a `DELETE` with
`deleteOpenShiftRegistryCOSBucket=true`, the instance listed no bucket at the first check, 8 minutes and 15 minutes
after IBM stopped listing the cluster; without the parameter the bucket stayed, whatever `deleteResources` said. With
ROKS 4.21 on 2026-11-29 the instance listed no bucket 12 seconds after IBM first answered 404 for the cluster. Not
yet verified:

* when IBM deletes the bucket, before or after it stops listing the cluster. If the bucket is still listed shortly
  after the `LeftoverResources` event, check again some minutes later before you delete it yourself;
* that the Administrator platform role on the instance is all IBM needs to delete the bucket and its service key: IBM
  documents that role for creating them and none for deleting them, and the deletions above ran with a test key
  scoped to one resource group whose Cloud Object Storage roles were not recorded. If a bucket that a `Delete` asked
  IBM to delete is still listed long after the cluster is gone,
  check that role for the CAPIBM service ID and for the owner of the
  [infrastructure key](./prerequisites.md#the-infrastructure-key-of-a-region-and-resource-group) of the cluster's
  region and resource group.

Delete the Cloud Object Storage instance only after the cluster is gone. IBM does not stop you earlier: observed on IBM
Cloud 2026-11-29, IBM accepted the deletion of an instance that still held a bucket with objects (HTTP 204), the
bucket was unreachable at once (HTTP 403), and once IBM reclaimed the instance the bucket's name stayed taken for at
least 44 minutes. A running ROKS cluster whose instance is deleted loses its registry storage at once. A bucket you
kept with `Retain` goes with its instance when IBM reclaims the instance; delete the bucket yourself first if you
want its name back soon.

The field is mutable; the templates of the ROKS flavors set it from `DELETION_REGISTRY_BUCKET` (default `Retain`).
CAPIBM reads it each time it sends the `DELETE`, as it reads `persistentStorage`, so set it **before** you delete the
Cluster. A change made after CAPIBM sent its `DELETE` takes effect only if CAPIBM sends the `DELETE` again, as for
[`persistentStorage`](#persistent-storage), and the `LeftoverResources` event names what the `DELETE` carried
(`status.deletionRequest`), not the changed value:

```console
kubectl patch ibmcmcp my-roks-control-plane -n default --type merge \
  -p '{"spec":{"deletion":{"registryBucket":"Delete"}}}'
kubectl delete cluster my-roks -n default
```

## What stays behind

CAPIBM only **references** your VPC, so some resources remain after the IBM cluster is deleted. The
`LeftoverResources` event lists them by name and says what CAPIBM's `DELETE` asked IBM to do with the cluster's
storage and, when the control plane names a registry bucket (`spec.imageRegistry` or
`spec.deletion.registryBucket`, whatever the distribution), with that bucket.

**Kept on purpose:**

* With `spec.deletion.persistentStorage: Retain` (the default), the storage of the cluster's persistent volumes: its
  VPC Block volumes, VPC File shares and VPC Block snapshots. With `Delete`, the storage that IBM does not delete:
  statically provisioned storage and, as observed, that of storage classes with `reclaimPolicy: Retain` and VPC Block
  snapshots ([above](#what-ibm-deletes)).
* For a control plane whose `spec.imageRegistry` names the Cloud Object Storage instance (the ROKS templates set it),
  with `spec.deletion.registryBucket: Retain` (the default), the internal registry bucket `roks-<clusterID>-*` in that
  instance, with its images and its service key: CAPIBM's `DELETE` does not ask IBM to delete them, and keeping them
  is IBM's default. Delete them yourself when you no longer need the registry's images, or set `Delete` before you
  delete the Cluster ([above](#registry-bucket)). A control plane that sets only `spec.deletion.registryBucket` names
  no instance, so the event names only the choice the `DELETE` carried and claims no bucket: IBM creates none for an
  IKS cluster today; for a ROKS cluster, look for `roks-<clusterID>-*` in the instance the cluster was created with.

The event names only what CAPIBM asked for, never what IBM did with the storage or the registry bucket; it names what
the last `DELETE` carried as `status.deletionRequest` recorded it, also when `spec.deletion` was changed afterwards.
CAPIBM records the time of its `DELETE` before it sends it and keeps the time when the `DELETE` fails, so it cannot
tell a `DELETE` that IBM accepted from one that IBM refused (for example with `403`) before the cluster was deleted
elsewhere. So when CAPIBM sent a `DELETE`, the event adds that whoever deleted the cluster decided what happened to its
storage (and registry bucket) if that `DELETE` failed or the cluster was deleted elsewhere. If the IBM cluster was
deleted outside CAPIBM before CAPIBM sent any `DELETE`, for example in the IBM Cloud console, the event says that
whoever deleted the cluster decided what happened to its storage and, when the control plane names one, to its registry
bucket, which it names by its pattern when `spec.imageRegistry` names the instance.

**Removed by IKS within about 10 minutes** of the cluster's disappearance (measured on IKS: all were gone at the first
sample 10 minutes after the 404, while nothing else in the VPC changed for 3 hours; on ROKS 4.22 the load balancers
within 5 and the VPE gateway within 10 minutes):

* the VPC load balancers `kube-<clusterID>-*`, including those of `Service`s of type `LoadBalancer`;
* the security groups `kube-<clusterID>`, `kube-lbaas-<clusterID>` and `kube-vpegw-<clusterID>`;
* the cluster's VPE gateway `iks-<clusterID>`.

IKS removes the security groups only once nothing uses them any more. A VPC File share of the cluster that remains
(every share with `Retain`, a share of a `reclaimPolicy: Retain` storage class with `Delete`) keeps its mount target in
`kube-<clusterID>`, and with it all three groups: on ROKS 4.22 they stayed until the share's mount target was deleted
(37 minutes after the cluster was gone, in that test), and IKS removed them within about 7 minutes after that.

Until IKS has removed them, deleting the cluster's subnets or the VPC fails with `409`. Wait and retry, after you have
deleted the mount targets of the file shares you keep and the shares you no longer need.

**Never removed by IBM** (shared by every cluster in the VPC; observed to stay 3 hours after the VPC's last IKS cluster
and 30 minutes after its last ROKS cluster was deleted):

* the VPE gateways `iks-api-<vpcID>`, `iks-cos-<vpcID>`, `iks-cos-config-<vpcID>`, `iks-riaas-<vpcID>` and
  `iks-registry-<vpcID>`;
* the security group `kube-vpegw-<vpcID>`;
* possibly a VPE gateway for IAM: since November 2026 IKS adds one to every VPC that contains a cluster
  ([IBM](https://cloud.ibm.com/docs/containers?topic=containers-vpc-iam-vpe-gateway)). IBM documents neither its name
  nor whether it is ever deleted, and none had appeared in `eu-de` by 2026-11-26, neither with IKS 1.36 nor with ROKS
  4.22 clusters, so look for it among the VPC's VPE gateways.

IBM: "These shared VPE Gateways are not deleted, even if all the clusters in a VPC are deleted, in case other resources
are using them. If you no longer have any VPC clusters in the VPC, and if no other resources are using these shared VPE
Gateways, then you can delete these from the VPC portal." Delete them only when no cluster or other resource in the VPC
uses them.

## When CAPIBM does not delete

CAPIBM never sends `DELETE` for a cluster it cannot prove it owns, and it never removes its finalizer while it may still
own a cluster it cannot see. These states need a person, except the wait of the proof for a URL IBM has not reported
yet, which ends by itself:

| `Deleting` reason | Meaning | What to do |
|---|---|---|
| `OwnershipNotProven` | the IBM cluster that the kubeconfig Secret's `cluster-id` names differs in name, resource group, distribution or provider, or the Secret's credential does not pass the cluster-admin access review there | put a fresh `ibmcloud ks cluster config --admin` kubeconfig into the Secret ([clusterctl move](./clusterctl-move.md#recovering-from-ownershipnotproven)), or remove the finalizer by hand to leave the IBM cluster alone |
| `OwnershipNotProven` (message "... but IBM does not report the cluster's \<field\> yet (IBM sets it once the control plane is deployed), so the proof has not run ...") | with [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) `Private` or `VirtualPrivateEndpoint`, the proof of possession goes only to the URL that value selects, and IBM does not report it yet; nothing is deleted and the finalizer stays until the proof has run | nothing: CAPIBM checks every minute, and deletes the cluster once the proof passes |
| `OwnershipNotProven` (message "... named by status.clusterID, does not match this control plane: ...") | the IBM cluster that `status.clusterID` names differs in name, resource group, distribution or provider; `status.clusterID` decides this, not the kubeconfig Secret, so a new Secret changes nothing | check that cluster in IBM Cloud: if it belongs to this Cluster, delete it there, and CAPIBM removes the finalizer once it finds the cluster gone; otherwise remove the finalizer by hand to leave the IBM cluster alone |
| `OwnershipNotProven` (message "IBM Cloud answers 404 for IBM cluster \<id\> in resource group \<group\>, ... but lists it in resource group \<other\> ...") | IBM does not find the cluster in the resource group CAPIBM sends (`spec.resourceGroup.id` of the `IBMCloudManagedCluster` that `Cluster.spec.infrastructureRef` names), but its account-wide cluster listing, which carries no resource group, shows it alive in another one; CAPIBM never deletes a cluster outside the resource group of that `IBMCloudManagedCluster`, and checks every 15 minutes | if `infrastructureRef` was pointed at another `IBMCloudManagedCluster`, point it back at the one with the cluster's resource group, and CAPIBM deletes the cluster; otherwise delete the cluster in IBM Cloud, or remove the finalizer by hand to leave the IBM cluster alone |
| `OwnershipNotProven` (message "... but its listing of the account still shows the cluster ...") | IBM answers 404 for the cluster in the resource group CAPIBM sends but still lists it there: IBM's two answers disagree | nothing: CAPIBM checks every minute, and goes on once IBM no longer lists the cluster alive |
| `OwnershipNotProven` (message "IBM cluster \<name\> (ID \<id\>, created \<date\>), whose masterURL matches spec.controlPlaneEndpoint, passes the candidate checks, but CAPIBM cannot prove that this control plane owns it: ...") | no cluster ID is known (no `status.clusterID`, no `cluster-id` in the kubeconfig Secret, for example after `clusterctl move` with a user-provided Secret), and a cluster with the Cluster's name in the resource group CAPIBM sends serves the recorded `spec.controlPlaneEndpoint`, but the Secret's credential does not pass the cluster-admin access review there (it is rejected, or the API server did not answer); CAPIBM decides again every 15 minutes, so an API server that did not answer is asked again | put a fresh `ibmcloud ks cluster config --admin` kubeconfig into the Secret, and CAPIBM deletes the cluster once the proof passes; or, if it belongs to this Cluster, delete it in IBM Cloud, and CAPIBM removes the finalizer once IBM no longer lists it alive; otherwise remove the finalizer by hand to leave the IBM cluster alone |
| `OwnershipNotProven` (message "IBM cluster \<name\> (...) (spec.controlPlaneEndpoint \<host:port\> does not match its control plane URL \<url\>; ...) passes the candidate checks, but CAPIBM cannot prove that this control plane owns it ...") | no cluster ID is known, and a cluster with the Cluster's name in the resource group CAPIBM sends passes the candidate checks, but none of its URLs is the recorded `spec.controlPlaneEndpoint`; IBM never gives a cluster's masterURL to another cluster but changes it when it moves the cluster's API server (for example to port 443 when OpenShift goes from 4.21 to 4.22), so it may still be this Cluster's cluster | check it in IBM Cloud: if it belongs to this Cluster, delete it there, and CAPIBM removes the finalizer once IBM no longer lists it alive; otherwise remove the finalizer by hand to leave the IBM cluster alone; a new kubeconfig does not help |
| `PossibleOwnClusterFound` | a create attempt's outcome was unknown, and a same-named IBM cluster appeared whose creation time does not prove it is ours, or which IBM created in that time but in another VPC than the `IBMCloudManagedCluster`'s, or for which CAPIBM could not compare the VPCs (the message ends "(IBM reports the cluster in VPC \<vpc\>, not in VPC \<vpc\> ... CAPIBM does not remove the finalizer on IBM's VPC report alone: check the cluster in IBM Cloud before the finalizer is removed by hand)" or names what it could not compare) | check in IBM Cloud, including the cluster's VPC: if it is this Cluster's, delete it there; otherwise remove the finalizer by hand |
| `IBMClusterNotVisible` | IBM says the cluster does not exist, but the stored kubeconfig still works against it: "The credentials of the CAPIBM controller identity cannot see IBM cluster \<id\> in resource group \<group\> of account \<account-id\>, but its kubeconfig Secret still authenticates against it; check that the cluster is in that resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), and the account and IAM scope of those credentials. ...". Once the kubeconfig has authenticated after IBM's 404, CAPIBM records that on the control plane (annotation `ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-kubeconfig-authenticated-at`), and the finalizer stays while the kubeconfig cannot be checked ("... authenticated against it before but cannot be checked now (...); ..."), whatever the deletion reports in between (for example `PermissionDenied`) and also after a controller restart, until the kubeconfig is rejected or a lookup finds the cluster again; after CAPIBM has sent its `DELETE`, also one IBM refused, nothing is recorded, and the first check in which the kubeconfig does not authenticate (also one the API server does not answer) removes the finalizer (see below) | check that `spec.resourceGroup.id` of the `IBMCloudManagedCluster` names the cluster's resource group (IBM may answer 404 also for a cluster outside the resource group CAPIBM sends), give CAPIBM's credentials access to that account and resource group (for example after a move to a management cluster with other credentials), or remove the finalizer by hand to leave the IBM cluster alone |
| `WaitingForInfrastructure` | the `IBMCloudManagedCluster` is gone while an IBM cluster may exist; CAPIBM needs its resource group to prove which cluster to delete | re-apply it from its manifest with the same `spec.resourceGroup.id` (the IBM cluster's resource group, which CAPIBM sends with every lookup), or remove the finalizer by hand to leave the IBM cluster alone |
| `DeleteFailed` | IBM reports `delete_failed` | open an IBM support case; CAPIBM never sends `DELETE` again for it |
| `PermissionDenied` | IBM refused a call of the deletion with 403, or answered it with 404 and IBM's code `A0022` ("... with HTTP 404 (IBM code A0022): IBM does not find resource group \<id\> ..."): the lookup of the cluster, the account-wide cluster listing (`getClusters`, sent before a 404 for a known cluster counts as gone, and before a 404 to the lookup by name of a control plane that knows no cluster ID but has `spec.controlPlaneEndpoint` set), the CA fetch of the ownership proof, or the `DELETE`; the message names the call and IBM's status | for 403, grant the Kubernetes Service role ([Prerequisites](./prerequisites.md#iam-permissions)); for `A0022`, check `spec.resourceGroup.id` of the `IBMCloudManagedCluster` that `Cluster.spec.infrastructureRef` names and that the credentials can see that resource group (IBM answers `A0022` for a resource group it does not find, never for a cluster that is gone); CAPIBM checks again every 15 minutes |
| `PermissionDenied` | IBM answered a call of the deletion with 401 ("IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while \<action\>; ..."), or the IAM token service refused the API key before the call was sent ("The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP \<status\> while \<action\>, so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key) | no role is missing: IBM does not accept the API key the manager was installed with (`IBMCLOUD_API_KEY`), for example because it was deleted; check the key, or replace it; CAPIBM checks again after about 5 minutes |

When IBM answers 404 for a known cluster before CAPIBM sent its `DELETE` and the stored kubeconfig cannot be checked
(the API server does not answer, or answers with a 5xx), CAPIBM cannot tell a cluster its credentials cannot see from
one that is gone. It reports `WaitingForIBMDeletion` ("IBM answers 404 for cluster \<id\>, and its kubeconfig Secret
could not be checked against it (...); ...") and checks again every minute until 30 minutes after the first check of
the current series of checks, which it records on the control plane (annotation
`ibmcloudmanaged.controlplane.cluster.x-k8s.io/ibm-cluster-not-found-since`): a deletion that waited long before its
first 404 still gets the whole 30 minutes, and a controller restart does not start them again. A reconcile in between
that does not check the kubeconfig ends the series, and the next check starts the 30 minutes again: one that reports
something else (`PermissionDenied`, `OwnershipNotProven`, `WaitingForInfrastructure`), and one whose IBM call failed
and is retried. A pause of the Cluster (`spec.paused`) or of the control plane (annotation `cluster.x-k8s.io/paused`)
ends it as well: the first check after the unpause starts the 30 minutes again. Once the series is 30 minutes old, the
next check that cannot reach the API server counts the cluster as deleted out of band, and the finalizer goes. Time in
which the controller does not reconcile the control plane at all (stopped, crash-looping, or without the leader lease)
ends nothing and counts towards the 30 minutes, so after such a stop of 30 minutes or more the first check that cannot
reach the API server ends the deletion. Before you stop the controller for longer than a few minutes, pause the
Clusters whose control plane carries the `ibm-cluster-not-found-since` annotation, and unpause them once the controller
runs again and the control plane's `Paused` condition is `True` ([Trust model](./trust-model.md)). A kubeconfig that
is rejected (401, a certificate that no longer verifies, a value that is not a kubeconfig), and a kubeconfig Secret
that is gone or no longer holds a CAPIBM kubeconfig of that cluster, remove the finalizer at once, also after the
kubeconfig authenticated earlier in the deletion. For the cluster that `status.clusterID` names, the
`LeftoverResources` event then says that the cluster is deleted; check it in IBM Cloud if its credential may only have
expired or been revoked ([Trust model](./trust-model.md)). After CAPIBM has sent its `DELETE`, also one that IBM
refused (CAPIBM records its time before the call and keeps it when the call fails), CAPIBM records no authentication
and starts no 30 minutes: while the kubeconfig authenticates it reports `IBMClusterNotVisible` ("... CAPIBM requested
its deletion at \<time\>; ...") and checks every minute, and the first check in which the kubeconfig does not
authenticate, also one the API server does not answer, counts the cluster as deleted and removes the finalizer. A lookup that finds the cluster again ends the record, and a later
404 starts a new 30 minutes.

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
in IBM Cloud yourself if it is yours. A control plane that recorded `spec.controlPlaneEndpoint` keeps its finalizer
instead when such a cluster is in the resource group CAPIBM sends and passes the candidate checks (name, resource group,
distribution, provider): it is most likely this Cluster's cluster, so CAPIBM reports `OwnershipNotProven` (see the
table above) and sends no `DELETE` until its proof of possession passes.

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

A control plane that knows no cluster ID (no `status.clusterID`, no `cluster-id` in its kubeconfig Secret) but has
`spec.controlPlaneEndpoint` set had an IBM cluster. When IBM answers the lookup by the cluster's name with 404 in the
resource group of `spec.resourceGroup.id`, CAPIBM first lists the account's clusters (without a resource group, as for
a known cluster above): while the listing shows a cluster of that name alive, the finalizer stays and no `DELETE` is
sent (`OwnershipNotProven`, naming the resource group IBM lists it in; point `Cluster.spec.infrastructureRef` back at
the `IBMCloudManagedCluster` of that group, and CAPIBM proves the cluster by its endpoint and deletes it). Otherwise the
finalizer goes with a Warning event `IBMClusterNotDeleted` ("spec.controlPlaneEndpoint (\<host:port\>) says an IBM
cluster existed for this Cluster, but IBM Cloud lists no cluster named \<name\> alive in any resource group these
credentials can see, so CAPIBM deleted none; ..."): if the cluster still exists where the credentials cannot see it,
delete it in IBM Cloud.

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

When IBM answers 404 for the IBM cluster while a pool object is deleted on its own (the Cluster and the control plane
are not being deleted), CAPIBM does not take the 404 alone for a cluster that is gone: every request names the
resource group of the `IBMCloudManagedCluster`, and IBM's 404 does not tell a cluster that is gone from one it does not
find in that resource group. CAPIBM records such a 404 and whether the workload cluster answered after it on the pool
object (annotations `ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/ibm-cluster-not-found-since` and
`.../ibm-cluster-not-found-workload-answered-at`). Every reconcile of the deletion records an answer of the workload
cluster, also one that then reports something else (an `IBMAPIError` after a 401 or 403, a missing
`IBMCloudManagedCluster`, an IBM call that failed and is retried); the record survives a controller restart and every
such report, and goes once IBM finds the cluster again. While the workload cluster still answers with its kubeconfig,
the deletion waits in `IBMClusterNotVisible` (`Deleting`), makes no IBM call and checks again every 15 minutes, and once
the workload cluster has answered after the 404, it keeps waiting while the workload cluster is not connected (for
example after a controller restart); check `spec.resourceGroup.id` of the `IBMCloudManagedCluster` and the account and
IAM scope of the credentials, or remove the finalizer by hand to leave the IBM pool alone. When the workload cluster has
not answered since the 404, the deletion waits in `WaitingForWorkloadCluster` until 30 minutes after the first 404 of
the current series of 404 checks, and after that until the controller's own attempt to connect to the workload cluster
has failed (right after a restart it has not tried yet). A reconcile in between that reports another reason (for
example `IBMAPIError` or `WaitingForInfrastructure`) ends that series, and so does a pause of the Cluster or of the pool
(annotation `cluster.x-k8s.io/paused`); the next 404 starts the 30 minutes again. An IBM call that failed and is retried
does not end it, because Cluster API keeps trying to connect to the workload cluster in the meantime, and CAPIBM records
what it sees. Time in which the controller does not reconcile the pool at all (stopped, crash-looping, or without the
leader lease) ends nothing and counts towards the 30 minutes; after such a stop the restarted controller's first failed
connection attempt is enough. Pause the Cluster before such a stop, as for the control plane above.

Even then the workload cluster's silence does not prove that the cluster is gone: with `Cluster.spec.infrastructureRef`
pointed at an `IBMCloudManagedCluster` of another resource group, IBM may answer 404 for a live cluster, and a
management cluster that cannot reach the workload cluster's API server (a network outage, a private-only endpoint)
sees no answer. So CAPIBM lists the clusters of the account (`getClusters`, which names no cluster and so carries no
resource group) as the last step, and only when IBM does not list the cluster alive does the pool count as gone with
its cluster (IBM deletes a cluster's pools with it) and its finalizer go. A cluster IBM lists as `deleting`, `deleted`,
`aborted` or `delete_failed` is not alive, as when the lookup reports that state. When IBM lists it alive in another
resource group, the deletion waits in `IBMClusterNotVisible` ("IBM Cloud answered HTTP 404 ... but lists the cluster in
resource group \<other\> (state \<state\>), so neither the cluster nor IBM worker pool \<pool\> is gone; ..."), removes
nothing and lists again every 15 minutes: point `infrastructureRef` back at the `IBMCloudManagedCluster` of the
cluster's resource group, and CAPIBM removes the IBM pool; or delete the cluster in IBM Cloud, and the finalizer goes
once IBM no longer lists it alive; or remove the finalizer by hand to leave the IBM pool alone. When IBM lists it alive
in the resource group CAPIBM sends ("... but its listing of the account still shows the cluster ..."), IBM's two answers
disagree, and CAPIBM checks again every minute. A listing that fails keeps the finalizer as well: a 401, 403, 400 or
404 is reported as `IBMAPIError` and starts the 30 minutes again, and a 5xx or a timeout is retried. The listing shows
only the clusters the credentials can see ([Trust model](./trust-model.md)).

## Keep the gate on until the deletion is done

With the `ManagedKubernetes` gate off, nothing removes the control plane finalizer: the deletion hangs while IBM keeps
billing ([the clusterctl upgrade trap](./prerequisites.md#enable-the-feature-gate)).
