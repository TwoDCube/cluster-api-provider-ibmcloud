# Trust model

In this book, **identity** always means the IBM Cloud IAM credentials CAPIBM authenticates as. Which IBM cluster an
`IBMCloudManagedControlPlane` stands for is its **binding**.

## One trust domain per management cluster

CAPIBM uses one IBM Cloud API key per installation, normally a service ID's. Anyone who can create or change
`IBMCloudManagedControlPlane`, `IBMCloudManagedCluster` or `IBMCloudManagedMachinePool` objects, or Secrets, in a
namespace that CAPIBM watches can make CAPIBM create, scale, upgrade and delete IBM clusters in every resource group
that service ID can reach. This is the same as for CAPIBM's VPC and PowerVS providers today.

Restrict it with:

* the **IAM scope** of the service ID (its roles, limited to the resource groups it should use; see
  [Prerequisites](./prerequisites.md#iam-permissions));
* Kubernetes RBAC on the managed kinds and on Secrets in the watched namespaces;
* the manager flags `--watch-filter` (only Cluster API objects with the matching `cluster.x-k8s.io/watch-filter` label)
  and `--namespace` (one namespace only).

## No reach into clusters the namespace does not own

Unlike the VPC and PowerVS providers, this provider hands out credentials (the admin kubeconfig). It therefore never
acts on an existing IBM cluster because of something a namespace user can write:

* **Trusted**: object status, written only by controllers, and IBM's own answers. Do not grant users `update` on the
  `status` subresource of these kinds.
* **Not trusted**: Secret annotations and contents, spec values at create time, and
  `spec.controlPlaneEndpoint` at any time: a user with `update` on the control plane can set it at create and change it
  later (only its removal is rejected). Once the cluster is bound and its control plane is ready, CAPIBM overwrites any
  other value with IBM's control plane URL (or the URL `spec.endpoints.management` selects); before that the field only
  marks the IBM cluster as existing (CAPIBM never creates one then) and is a hint for binding a same-named cluster. Such
  a cluster whose control plane URL matches `spec.controlPlaneEndpoint` is bound only with the proof of possession
  below: IBM never gives a control plane URL to another cluster, but a match alone proves nothing.
* CAPIBM binds a control plane to an IBM cluster only if it created that cluster itself (the ID from its own create
  answer, or a lost answer matched against its own recorded create attempts within a bounded time window and in the
  VPC of the `IBMCloudManagedCluster`, which every create request names), or if the namespace's kubeconfig Secret
  **proves possession** of a cluster-admin credential for that cluster: the Secret's credential must pass a
  cluster-admin access review against that cluster's IBM control plane URL (or the endpoint
  [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) selects), with TLS verified. Every
  cluster found by ID or by name must also have the expected name, resource group, distribution and provider.
* Every request CAPIBM sends to IBM that names a cluster, by ID or by name, carries the resource group of the
  `IBMCloudManagedCluster` (`spec.resourceGroup.id`) as `X-Auth-Resource-Group`, as IBM requires (confirmed by IBM's
  IKS API team); only the version listing for new clusters and the account-wide cluster listing name none. IBM's 404
  does not tell a cluster that is gone from one IBM does not find in that resource group, so a 404 alone never makes
  CAPIBM recreate or change anything: the control plane keeps its binding and recreates nothing (`IBMClusterNotFound`).
  A deletion that gets a 404 for a known cluster keeps its finalizer while IBM's account-wide cluster listing, which
  carries no resource group, still shows the cluster alive (control plane, `OwnershipNotProven`; pool,
  `IBMClusterNotVisible`), while a CAPIBM kubeconfig of the cluster still authenticates (control plane,
  `IBMClusterNotVisible`), and while the workload cluster is connected (pool, `IBMClusterNotVisible`). It also keeps
  it, while the API server does not answer the kubeconfig or the workload cluster is not connected, once the kubeconfig
  authenticated or the workload cluster answered after the 404 (for a pool, also at a reconcile that reported something
  else): CAPIBM records that, and the start of its checks, on the object (the `ibm-cluster-not-found-*` annotations), so
  neither a controller restart nor a later report of the deletion (for example a 403) erases it. A stored kubeconfig
  that no longer works ends the control plane's deletion at once, though, also after it authenticated earlier in the
  deletion: when the API server answers it with 401, when its server certificate no longer verifies, or when the
  kubeconfig Secret is gone or no longer holds a CAPIBM kubeconfig of that cluster. The finalizer then goes without a
  `DELETE`, and for the cluster that `status.clusterID` names the `LeftoverResources` event says that the IBM cluster
  is deleted (see the residual risk below). After CAPIBM has sent its `DELETE`, also one that IBM refused (CAPIBM
  records its time before the call and keeps it when the call fails), the control plane records neither the
  authentication nor the start of its checks, and the first check in which its kubeconfig does not authenticate, also
  one the API server does not answer, ends the deletion without the 30 minutes: an API server that stops answering
  after CAPIBM's own `DELETE` is the expected sign that IBM removed the cluster. Without such evidence the deletion
  ends: at once for a control plane without a CAPIBM kubeconfig of the cluster, and otherwise once 30 minutes have
  passed since the first check of the current series of checks of the 404 and the kubeconfig (control plane) or the
  controller's own connection attempt to the workload cluster (pool) has failed after that (a pool sends the
  account-wide listing only then). A reconcile in between that reports something else (control plane: also one whose
  IBM call failed and is retried) ends the series, and so does a pause of the Cluster or of the object; the next check
  starts the 30 minutes again. Time in which CAPIBM does not reconcile the object at all ends nothing and counts (see
  the residual risk below).
* A same-named IBM cluster that CAPIBM cannot prove it created ends in `ClusterNameConflict`, or in
  `OwnershipNotProven` when it serves the recorded `spec.controlPlaneEndpoint` and a kubeconfig Secret exists whose
  credential fails the proof (a moved or restored user-provided Secret without `cluster-id`); it is never adopted,
  changed or deleted.
* Residual risk: someone who already holds cluster-admin on a workload cluster, without IBM rights, could make CAPIBM
  adopt that cluster into a namespace they control. The proof may later be tightened to IBM's admin group
  `ibm-admins`; it never depends on which IAM identity fetched the credential.
* Residual risk: Cluster API lets `Cluster.spec.infrastructureRef` be pointed at another `IBMCloudManagedCluster`. If
  that one names another resource group than the IBM cluster's, IBM answers CAPIBM's lookups with 404, as for a cluster
  that is gone (observed on IBM Cloud for a group the credentials cannot see). A deletion then relies on IBM's
  account-wide cluster listing, which IBM's API description says covers every resource group the credentials can see
  (observed to work with credentials scoped to one resource group; not yet verified across resource groups), and on the
  cluster itself: a CAPIBM kubeconfig of the cluster (control plane) or the workload cluster's answers (pool). When the
  listing does not show the cluster and no such kubeconfig authenticates, the control plane's finalizer goes without a
  `DELETE`, and the IBM cluster keeps running; when the listing does not show the cluster and the workload cluster has
  not answered for 30 minutes of checks (for example because the management cluster cannot reach its API server), a
  pool's finalizer goes without removing the IBM pool, whose workers keep running and billing. The listing shows only
  the clusters the credentials can see, so credentials that IAM limits to the `IBMCloudManagedCluster`'s resource
  group never see a cluster in another one. Keep `infrastructureRef` on the `IBMCloudManagedCluster` of the cluster's
  resource group.
* Residual risk: the control plane counts a cluster that IBM answers with 404 as gone as soon as its stored
  kubeconfig no longer works. A credential that expired or was revoked, or a cluster CA that was rotated outside
  CAPIBM, stops the kubeconfig from working while the cluster lives, so if IBM answers 404 only because CAPIBM cannot
  see the cluster (another resource group, as above, or credentials of another account or IAM scope, for example after
  a move to a management cluster with other credentials) and the listing does not show it either, the finalizer goes
  without a `DELETE`, and the IBM cluster keeps running. After CAPIBM sent a `DELETE` that IBM refused (for example
  with 409 while it runs another operation on the cluster), any check in which the kubeconfig does not authenticate,
  also one the API server does not answer, has the same effect. After such a deletion, look for the cluster that the
  `LeftoverResources` event names in IBM Cloud.
* Residual risk: time in which the CAPIBM controller does not run (stopped, crash-looping, or without the leader
  lease) counts towards those 30 minutes, because nothing runs then that could end the series. After such a stop of 30
  minutes or more, the first check that cannot reach the cluster (control plane: an API server that does not answer;
  pool: the restarted controller's first failed connection attempt) ends a deletion that saw no other evidence and
  whose cluster IBM's account-wide listing does not show alive: the control plane's finalizer goes without a `DELETE`
  (its `LeftoverResources` event then says the cluster is deleted), a pool's finalizer goes without removing the IBM
  pool, and an IBM cluster that CAPIBM only could not see keeps running. Before you stop the controller for longer than
  a few minutes, look for control planes and pools that carry the `ibm-cluster-not-found-since` annotation and pause
  their Clusters (`spec.paused: true`); unpause them once the controller runs again and the objects' `Paused`
  condition is `True`, and the 30 minutes start again.

## No multi-tenancy in this release

Different teams with different IBM credentials on one management cluster are **not** a supported setup. There is no
per-cluster credential reference, no list of allowed namespaces and no resource-group restriction flag. Teams that need
separation run one management cluster per trust domain, or one namespace-scoped CAPIBM installation (`--namespace`,
`--watch-filter`) with its own credentials per trust domain; Cluster API documents several provider instances as its
best-effort alternative to multi-tenancy.

## What later releases keep compatible

The code is prepared so that per-cluster credentials can be added later without breaking anything that works today:

* A future `identityRef` will be **optional** and sit on the InfraCluster (`IBMCloudManagedCluster`; later the same rule
  for `IBMVPCCluster` and `IBMPowerVSCluster`); the control plane and the pools inherit it. **Omitted means the
  controller's credentials, forever**: a resolution rule, never a value written into your spec, so GitOps manifests
  without it stay valid.
* The tenancy target is your choice: tenants may share a resource group, use different resource groups or different
  accounts. CAPIBM makes no assumption about which account or resource group a set of credentials reaches; IAM decides.
  Each tenant would supply either an API key or a trusted profile.
* IAM objects (policies, service IDs, API keys, trusted profiles, cross-account or service-to-service trust) are created
  and changed only by you, never by CAPIBM. This book documents the permissions CAPIBM needs.
* These names are reserved for that work and are not used by anything in this release: `spec.identityRef` and the type
  `IBMCloudIdentityReference` on the InfraCluster kinds, the cluster-scoped kind `IBMCloudClusterIdentity` (short name
  `ibmci`) and its finalizer, the condition `IdentityReady`, the manager flag `--controller-identity`, the Secret
  annotation `ibmcloudmanaged.controlplane.cluster.x-k8s.io/credential-identity-key`, and
  `spec.clusterComponentsIdentity` on `IBMCloudManagedControlPlane`.

## The IKS infrastructure key

IKS binds one infrastructure "cluster API key" per (region, resource group) to the identity that created the first
cluster there, or that last ran `ibmcloud ks api-key reset`, and orders the workers, load balancers and volumes of
every cluster there with it. Consider this when you plan resource groups:

* Clusters that share a region and resource group share that key's rights, whoever created them.
* `ibmcloud ks api-key info --cluster <cluster-name-or-id>` shows whose key is in use.
* `ibmcloud ks api-key reset --region <region>` (with the resource group targeted) re-binds every cluster of that region
  and resource group to the caller's credentials.
* CAPIBM never calls `api-key reset` and does not check who owns the key. If the stored key lacks permissions, IBM
  refuses a create with 403 and the `PermissionDenied` message names both commands.

See [Prerequisites](./prerequisites.md#the-infrastructure-key-of-a-region-and-resource-group) for the options.

## Revocation

CA rotation is the only way to revoke the admin certificates CAPIBM stored, also after the credentials that fetched
them were removed or rotated ([Kubeconfig and security](./kubeconfig-and-security.md#mitigations)). Who can edit the
control plane can ask for one (`spec.certificateAuthority.rotateAfter`), which needs every worker replaced once (CAPIBM
replaces those of `Automatic` pools, the pool's `spec.rollout.after` those of `Manual` pools); it is a disruption like a
rollout, not an escalation.
