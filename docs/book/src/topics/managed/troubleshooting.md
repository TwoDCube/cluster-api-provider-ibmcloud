# Troubleshooting

Start with the conditions and events of the object that is stuck; every reason is listed in the
[reference](./reference.md):

```console
kubectl get cluster,ibmcmc,ibmcmcp,machinepool,ibmcmmp -n <namespace>
kubectl describe ibmcmcp <name> -n <namespace>
kubectl get events -n <namespace> --field-selector involvedObject.name=<name>
kubectl logs -n capi-ibmcloud-system deployment/capi-ibmcloud-controller-manager
```

Condition messages name IBM errors by their **code** (for example "IBM code P4102"); IBM's description and incident ID
are in the controller log. Quote both when you open an IBM support case.

## Installation

### Creating a managed object is rejected

"... objects cannot be created while the ManagedKubernetes feature gate is off ...": install or upgrade the provider
with `EXP_MANAGED_KUBERNETES=true` ([Prerequisites](./prerequisites.md#enable-the-feature-gate)).

### ManagedKubernetesDisabled events, nothing is reconciled, deletions hang

The gate was turned off, most often by a `clusterctl upgrade` run without `EXP_MANAGED_KUBERNETES=true`. Run the
upgrade again with the variable set.

## The network check fails (IBMCloudManagedCluster)

Before the IBM cluster exists, `NetworkReady=False` stops everything, and nothing is billed. Later, a reference that
disappears sets `NetworkReady` to `False` but does not affect the running cluster.

| Reason | Fix |
|---|---|
| `ResourceGroupNotFound` | `spec.resourceGroup.id` names no resource group the CAPIBM credentials can see; check the ID and the Viewer role |
| `VPCNotFound` | no VPC with that name or ID in `spec.region` |
| `SubnetNotFound` | a zone's subnet does not exist in the VPC |
| `SubnetNotInVPC` | the subnet belongs to another VPC |
| `SubnetZoneMismatch` | the subnet lies in another zone than the one it is listed for, for example "subnet dev-sn-2 (\<subnet-id\>) is in zone us-south-1, but IBMCloudManagedCluster/dev lists it for us-south-2" |
| `SubnetNameAmbiguous` | several subnets in the VPC have that name; give the subnet `id` instead |
| `SecurityGroupNotFound`, `SecurityGroupNotInVPC`, `SecurityGroupNameAmbiguous`, `SecurityGroupListedTwice` | a security group of `spec.securityGroups` does not exist, belongs to another VPC, has a name several groups of the VPC share (give its `id`), or is listed twice (once by ID, once by name); the list cannot be changed, so delete the `Cluster` and create it again with a corrected list ([Cluster security groups](./creating-a-cluster.md#cluster-security-groups)) |
| `IBMAPIError` | another IBM error; see the HTTP status in the message and the controller log; a refusal of the credentials by IAM has neither an HTTP status nor an IBM code (below) |

`IBMAPIError` with "The IAM token service of IBM Cloud rejected the credentials of \<identity\> while \<call\>, so the
request was not sent; ..." means that IAM refused the API key before any VPC or Resource Manager request was made: the
key was deleted, disabled or mistyped, so no role or network fix helps. The message has no HTTP status and no IBM code,
because no request reached those services. Put a valid API key into the `IBMCLOUD_APIKEY` line of `ibm-credentials.env`
in the Secret `capi-ibmcloud-manager-bootstrap-credentials`, in the namespace of the provider (`capi-ibmcloud-system`
by default), and leave the other lines of that file as they are. The manager mounts this Secret as a file, so the
kubelet updates the file after a short delay, and no restart is needed: after a refusal CAPIBM rebuilds its
authenticator at every check, about every 5 minutes, and the rebuild reads the file again. Use the same key as
`IBMCLOUD_API_KEY` for later `clusterctl upgrade` runs, which write the Secret from that variable again
([Enable the feature gate](./prerequisites.md#enable-the-feature-gate)).

Region, resource group, VPC and security groups cannot change after creation; zones can only be added.

## The IBM cluster is not created

### The control plane is rejected because of its IBM cluster name

"spec.ibmCloudClusterName: Required value: without it the IBM cluster would be named after Cluster "\<name\>", and IBM
would refuse that name: it has 33 characters, more than 32; ...", or "spec.ibmCloudClusterName: Invalid value: ...":
the name breaks IBM's cluster name rule, **1 to 32 characters, a letter (`a-z`, `A-Z`) first, then letters, digits,
`-`, `_` and `.`** ([Naming the IBM cluster](./creating-a-cluster.md#naming-the-ibm-cluster)). IBM would refuse the
create with HTTP 400 and IBM code `E0125`, so CAPIBM refuses the control plane first; nothing was created at IBM. Set
`spec.ibmCloudClusterName` in the control plane to a name that follows the rule and apply it again, or use a `Cluster`
name that follows it.

### WaitingForInfrastructure

The control plane waits until the `IBMCloudManagedCluster` has resolved the network (see above).

### WaitingForInitialWorkerPool or InvalidConfiguration about spec.creation

Exactly one `IBMCloudManagedMachinePool` of the Cluster must have `spec.creation: WithCluster` before the IBM cluster is
created:

* `WaitingForInitialWorkerPool`, "No IBMCloudManagedMachinePool of Cluster \<name\> has spec.creation: WithCluster ...":
  set the marker on the pool IBM should create with the cluster. The control plane continues at once.
* `WaitingForInitialWorkerPool`, "IBMCloudManagedMachinePool \<p\> is not linked to its MachinePool yet ...": the pool's
  `MachinePool` is missing, or Cluster API has not set the owner reference yet. Check that a `MachinePool` references
  the pool in `spec.template.spec.infrastructureRef`.
* `InvalidConfiguration`, "IBMCloudManagedMachinePools \<a\>, \<b\> of Cluster \<name\> all have spec.creation:
  WithCluster ...": keep the marker on one pool.

None of these makes an IBM call. Once the IBM cluster exists the marker is ignored. See
[Creating a cluster](./creating-a-cluster.md#the-initial-worker-pool-creation-withcluster).

### InvalidConfiguration for other reasons

The message names the field and the fix: an invalid cluster name, pod or service ranges outside IBM's rules, an initial
pool whose replicas are not a multiple of its zones or below the create minimum (at least 1 worker per zone, and 2
workers in total on ROKS), a zone that is not in the `IBMCloudManagedCluster`, or an IBM 400 or 422 answer such as
`P4102` (subnet not found) or `E7278` (IBM requires a Cloud Object Storage instance for the cluster's registry, as it
does for an OpenShift cluster on VPC today: `spec.imageRegistry` cannot be added after creation, so delete the
`Cluster` and create it again with `spec.imageRegistry.cos` set on its control plane, as the ROKS templates do; IBM's
refusal created nothing. Or IBM cannot use the instance CAPIBM sent, which the message names from
`status.cosInstance`; check that it is a standard-plan instance). For any other
IBM 400 or 422 answer the message names IBM's code and the `IBMCreateRefused` event carries IBM's description, and it
names the settings IBM checks only at create that the request carried: the initial pool's `spec.operatingSystem` (an
operating system IBM does not offer for the version is refused this way) and `spec.entitlement`, and
`spec.networkPlugin`. CAPIBM does not check these against IBM's offer for the distribution or the version; IBM's
answer decides. IBM documents `spec.networkPlugin: OVNKubernetes` today only for OpenShift 4.20 and later with RHCOS
workers; whether IBM refuses it elsewhere or ignores it is not verified (a value IBM ignored shows in
`status.networkPlugin`). On ROKS with that plugin, omit the initial pool's `spec.operatingSystem` or set it to
`RHCOS`; a different plugin needs a new `Cluster`, because `spec.networkPlugin` cannot change. With that plugin CAPIBM itself refuses a
zone subnet in 100.64.0.0/16, 100.88.0.0/16 or 169.254.64.0/18, which OVN-Kubernetes uses on IBM Cloud, whatever the
distribution; neither that subnet nor the plugin can change, so the fix is a new `Cluster`
([Container network plugin](./creating-a-cluster.md#container-network-plugin)). Security groups IBM cannot
apply are refused the same way; the message then names the groups of the `IBMCloudManagedCluster`.
CAPIBM checks again every 15 minutes, and at once when you change the `IBMCloudManagedControlPlane`, an
`IBMCloudManagedMachinePool` of the Cluster or the spec of one of its `MachinePool`s (for example `spec.replicas` of the
initial pool). A change to the `Cluster` (its pod and service ranges) or to the `IBMCloudManagedCluster` is picked up at
the next check. After an IBM 400 or 422 answer, only a change to the spec of the `IBMCloudManagedControlPlane` ends the
[create hold](#the-create-hold-after-a-refusal) before that check.

An invalid cluster name ("the IBM cluster name "\<name\>", taken from the Cluster's metadata.name
(spec.ibmCloudClusterName is omitted), has 33 characters, more than 32; ...") breaks IBM's rule of 1 to 32 characters,
a letter first, then letters, digits, `-`, `_` and `.`. It reaches the controller when the admission webhook could not
tell the `Cluster` whose name is the default, for example because the control plane was created before its `Cluster`.
CAPIBM sends nothing to IBM with that name. Neither name can change (`spec.ibmCloudClusterName` cannot be added after
creation), so delete the `Cluster` and create it again with `spec.ibmCloudClusterName` set to a valid name, or with a
`Cluster` name that follows the rule.

### COSInstanceNotFound, COSInstanceNameAmbiguous, COSInstanceWrongService or COSInstanceNotActive

When `spec.imageRegistry` is set, whatever the distribution, the control plane looks up `spec.imageRegistry.cos`
through the Resource Controller before it sends the create, and sends none while the reference does not name one
active Cloud Object Storage instance
([The registry instance](./creating-a-cluster.md#the-registry-instance)). Compare the reference with what IBM
lists:

```console
ibmcloud resource service-instances --service-name cloud-object-storage --long   # names, GUIDs, CRNs, resource groups
ibmcloud resource service-instance <name-or-GUID>                                  # state and resource group of one
```

* `COSInstanceNotFound` by name: a name is looked up only in the IBM cluster's resource group (`spec.resourceGroup` of
  the `IBMCloudManagedCluster`), only among active and provisioning instances, and only among instances the credentials
  can see (Viewer platform role or higher on the instance). An instance of another resource group needs `crn` or `id`.
* `COSInstanceNotFound` by CRN: the CRN must be the instance's own, with its account; a GUID taken from another CRN does
  not match.
* `COSInstanceNameAmbiguous`: rename or delete all but one of the instances the message lists, or reference one by
  `crn` or `id`.
* `COSInstanceWrongService`: the GUID or CRN belongs to another service; reference the Cloud Object Storage instance.
* `COSInstanceNotActive`: an instance `pending_reclamation` was deleted and can be restored during IBM's reclamation
  period (`ibmcloud resource reclamations`, then `ibmcloud resource reclamation-restore <reclamation ID>`); a `removed`
  instance was deleted and reclaimed and cannot be restored: reference another one in a new control plane;
  `provisioning` and `pre_provisioning` end on their own.

`imageRegistry` is immutable: when the reference itself is wrong, delete the control plane with its Cluster (no IBM
cluster exists yet) and create them with the right one. CAPIBM checks again every 15 minutes, every minute while the
instance provisions; `kubectl annotate` or any other change of the control plane brings the check forward.

### PermissionDenied on create

* **`A0656`**: "IBM cannot create the infrastructure API key for region \<r\> and resource group \<rg\> with the
  credentials of the CAPIBM controller identity (IBM code A0656); ...". The service ID lacks the IAM Identity Service
  roles, or an account administrator has to pre-set the key with `ibmcloud ks api-key reset`
  ([Prerequisites](./prerequisites.md#the-infrastructure-key-of-a-region-and-resource-group)).
* **403**: a missing role ([IAM permissions](./prerequisites.md#iam-permissions)), or the stored infrastructure key of
  the region and resource group belongs to an identity with insufficient permissions. Check whose key it is with
  `ibmcloud ks api-key info --cluster <any-cluster-in-that-region-and-resource-group>`; `ibmcloud ks api-key reset
  --region <region>` re-binds it to the caller.
* **401**: "IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while \<action\>; CAPIBM
  rebuilds its authenticator and retries in about 5 minutes; ...", or, when the IAM token service refused the API key
  before the request was sent, "The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller
  identity with HTTP \<status\> while \<action\>, so the request was not sent; ...", where the status is IAM's answer
  (400 for a deleted or unknown API key), not one of IBM Cloud Kubernetes Service. No role is missing: IBM does not
  accept the API key the manager was installed with (`IBMCLOUD_API_KEY`), for example because it was deleted. Check
  the key, or replace it.

After a 403 or `A0656` CAPIBM holds further creates ([below](#the-create-hold-after-a-refusal)) and checks again every
15 minutes, so a granted role takes effect within about 15 minutes. After a 401 it checks again after about 5 minutes.

### Check permissions without creating anything

IBM checks whether it can create the infrastructure key for the caller **before** it validates the request. A create
request that names a subnet that does not exist therefore costs nothing and tells you whether the permissions are in
place: `A0656` means the IAM Identity Service roles (or a pre-set key) are missing; `P4102` ("subnet not found") means
that permission is fine. Run it with the **CAPIBM** credentials, in a separate CLI home so your own login is untouched.
The CLI keeps its plug-ins in that home too, so install the Kubernetes Service plug-in (`ks`) into it first:

```console
export IBMCLOUD_HOME=$(mktemp -d)
ibmcloud plugin install container-service -f
ibmcloud login --apikey @<file-with-the-capibm-api-key> -r <region> -g <resource-group>
ibmcloud ks cluster create vpc-gen2 --name permission-check --zone <zone> --vpc-id <existing-vpc-id> \
  --subnet-id <id-that-does-not-exist> --flavor cx2.2x4 --workers 1
rm -rf "$IBMCLOUD_HOME"
```

The command must fail. Read the error code: `A0656` or a 403 means a missing permission, `P4102` means the create
permission is in place. The API behaviour behind the check (a create naming a missing subnet ends with `P4102` and
creates nothing) was observed live; this CLI form of the check, and the `A0656` answer to it, are **not verified** yet.

### The create hold after a refusal

After a definitive create refusal (`A0656`, 400, 403, 422, or `E0007` "name exists" when no such cluster can be found,
see [below](#ibm-refuses-the-name-but-lists-no-cluster))
the control plane carries the controller-owned annotation
`ibmcloudmanaged.controlplane.cluster.x-k8s.io/create-hold-until` with an RFC 3339 time. Before that time CAPIBM sends no
new create request for that control plane, and `IBMClusterProvisioned` keeps IBM's refusal. It makes no IBM call
either, unless an earlier create request of unknown outcome (a timeout, a 5xx or a 429) is still on record: then each
check looks the cluster name up once, so that a cluster that earlier request created is still found and bound. While
the hold lasts, a lookup that fails (for example with a timeout, a 5xx or a 429) or credentials that cannot be resolved
do not replace the refusal in the condition: the controller log has the failure ("A create refusal holds the next
create request; ..."), CAPIBM retries it, and the condition reports it only if it still fails after the hold.

* the hold is **12 minutes** after a refusal and **4 minutes** after a 401, so the next check (about 15 minutes after a
  refusal, 5 minutes after a 401) sends exactly one new request;
* a **change to the control plane's spec ends the hold at once**; a granted role or a fixed subnet or pool waits for the
  next check;
* the hold exists only while no IBM cluster is bound; the next create attempt and any binding remove it, and it never
  appears on an initialized or moved control plane;
* do **not** edit it: CAPIBM ignores a value more than 12 minutes ahead, an unparseable value, and any value once the
  refusal's condition is gone, so an edit shifts the next create by at most 12 minutes.

The hold exists because IBM's API limit is shared by every cluster of the manager: without it, a refusal would be
repeated within milliseconds.

### ClusterNameConflict

"IBM Cloud cluster \<name\> (ID \<id\>, created \<date\>) already exists and CAPIBM cannot prove it created it for this
Cluster ...". IBM names are unique per account, so another namespace or management cluster (or a person) uses the name.
CAPIBM created nothing and never touches that cluster.

* If it **does not** belong to this Cluster: delete this Cluster and create it again with another
  `spec.ibmCloudClusterName` (the field cannot be changed in place). Do not delete the other cluster.
* If it **does** belong to this Cluster (for example objects re-applied from Git after the old management cluster was
  lost, or restored from a backup), follow
  [Recovering ownership](./clusterctl-move.md#recovering-ownership) on the `clusterctl move` page, as the condition
  message says.
* If the message ends with "(spec.controlPlaneEndpoint \<old\> does not match its control plane URL \<url\>; IBM never
  gives a control plane URL to another cluster, but it can move a cluster's control plane, ...)", the objects were
  recorded before IBM moved the control plane (for example a backup taken before an OpenShift 4.22 update). A matching
  control plane URL with a cluster-admin credential in the kubeconfig Secret would have bound the cluster; this one does
  not match, so follow Recovering ownership as above.
* If the message ends with "(IBM reports the cluster in VPC \<vpc\>, not in VPC \<vpc\> of the IBMCloudManagedCluster,
  which every create request of this Cluster names; if IBM's report is right, ...)", a create request of this Cluster
  had an unknown outcome and IBM created the same-named cluster in that time, but IBM reports it in another VPC than
  the one every create request named. If IBM's report is right, it is not this Cluster's; check the cluster's VPC in IBM
  Cloud, then decide as above. CAPIBM acts on IBM's VPC report only by not adopting the cluster. "(IBM's answer names no
  VPC of the cluster that CAPIBM can read, ...)" and "(... the IBMCloudManagedCluster reports no status.vpc.id ...)"
  mean that CAPIBM could not compare the VPCs: check the cluster in IBM Cloud the same way.

### IBM refuses the name but lists no cluster

IBM refuses a second create of a cluster name while the first create of that name is still in flight. So when a create
request of CAPIBM's had an unknown outcome (a timeout, a 5xx, a 429 or a controller crash), and IBM answers the next
one with `E0007` ("name exists") although it lists no cluster of that name in the resource group, the name is most
likely held by CAPIBM's own earlier request, which IBM accepted but does not list yet. IBM documents no maximum delay
for this, and during an IBM incident a create can stay queued. `IBMClusterProvisioned` is then `False` with reason
`Creating` (not `ClusterNameConflict`): "IBM Cloud refused a new create request for cluster \<name\> because a cluster
with that name exists (E0007), but lists no cluster of that name in resource group \<id\>. ... CAPIBM keeps that request
on record, binds the cluster as soon as IBM lists it, and asks IBM again about every 15 minutes ...".

* Usually IBM lists the cluster within minutes and CAPIBM binds it; nothing to do.
* If no cluster appears, check the IBM Cloud status page and open an IBM support case with the cluster name and the
  time the message names.
* If a cluster of **another** resource group of the account holds the name, delete this Cluster and create it again
  with a different `spec.ibmCloudClusterName`.
* Without an earlier request of unknown outcome, nothing of CAPIBM's can hold the name, and the answer is
  `ClusterNameConflict` as below.

### The binding is refused

| Reason | Meaning | Fix |
|---|---|---|
| `BindingMismatch` | `status.clusterID` names an IBM cluster whose name, resource group, distribution or provider differ from this control plane | nothing is changed; check whether the spec or the IBM cluster was edited |
| `OwnershipNotProven` | the Secret's `cluster-id` names a cluster, or the Secret carries no `cluster-id` (a moved or restored user-provided Secret) and a cluster with the Cluster's name serves `spec.controlPlaneEndpoint` ("IBM cluster \<name\> (...), whose masterURL matches spec.controlPlaneEndpoint, passes the candidate checks, but CAPIBM cannot prove ..."), but the Secret's credential does not pass the cluster-admin check there; without any Secret such a cluster is `ClusterNameConflict` | [Recovering from OwnershipNotProven](./clusterctl-move.md#recovering-from-ownershipnotproven) |
| `OwnershipNotProven` (message "... but IBM does not report the cluster's \<field\> yet (IBM sets it once the control plane is deployed), so the proof has not run ...") | with [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) `Private` or `VirtualPrivateEndpoint`, the proof goes only to the URL that value selects, and IBM does not report it yet | nothing: it is a wait, not a failed proof, and CAPIBM checks every minute; a new Secret does not help |
| `IBMClusterNotFound` | a known cluster ID or the endpoint exists, but IBM returns 404 in the resource group CAPIBM sends | CAPIBM never re-creates a cluster that existed and changes nothing in IBM Cloud; if the cluster was deleted, delete the Cluster. IBM answers the same 404 (`G0004`) for a live cluster outside the resource group of `spec.resourceGroup.id` of the `IBMCloudManagedCluster` (observed on IBM Cloud for a group the credentials cannot see), so if the cluster still exists, check that field; the pools then report `IBMAPIError` with `HTTP 404, code A0022` ("The specified resource group cannot be found."; the message names `spec.resourceGroup.id`), never a missing pool. IBM never moves a cluster to another resource group, and the field cannot change, but the `IBMCloudManagedCluster` CAPIBM reads can name another group: `Cluster.spec.infrastructureRef` was pointed at another `IBMCloudManagedCluster`, the `IBMCloudManagedCluster` was re-created with another value, or (when the ID comes from the kubeconfig Secret's `cluster-id`, for example for a newly created `IBMCloudManagedCluster` that adopts a cluster) it never named the cluster's group. The credentials' account and IAM scope can also hide a live cluster. If the message says that IBM accepted the create request, IBM has not listed the new cluster yet (no documented maximum delay; an IBM incident can queue a create): CAPIBM checks every 15 minutes and goes on once IBM lists it; open an IBM support case if it does not appear |
| `DeletedOutOfBand` | IBM shows the cluster as deleting or deleted while the Cluster is not being deleted | delete the Cluster |
| `CreateFailed` | IBM reports `create_failed` or `deploy_failed` | delete this Cluster and create it again; CAPIBM never deletes the failed cluster on its own |

### VersionNotAvailable or IBMAPIError

At creation, `VersionNotAvailable` lists the minors IBM offers for new clusters ("IBM Cloud does not offer Kubernetes
1.33 (offered: ...)"); pick one. For a control plane update (`VersionUpToDate`) it names what IBM's upgrade path for the
cluster lists ("IBM's upgrade path for IBM cluster \<id\> does not list Kubernetes 1.38 for its control plane ... (IBM
lists:
none)"); pick a minor from `status.controlPlaneVersion.available`, or wait until IBM lists one.
`IBMAPIError` names the operation, the HTTP status and IBM's code; the controller log has IBM's description.

## The control plane is not available

| Condition and reason | Meaning |
|---|---|
| `KubeconfigReady=False` `WaitingForControlPlane` | normal for 16 to 25 minutes after the create. With [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) `Private` or `VirtualPrivateEndpoint` also while IBM does not report the URL that value selects ("spec.endpoints.management VirtualPrivateEndpoint selects IBM's virtualPrivateEndpointURL, which IBM does not report for cluster \<id\> yet (IBM sets it once the control plane is deployed); ..."): IBM sets it once the control plane is deployed, and CAPIBM checks every minute and never uses another URL instead |
| `KubeconfigReady=False` `EndpointUnreachable` | "The management cluster cannot reach \<url\> (...); private-only clusters need private connectivity": check firewalls, CBR rules on the cluster API, and private connectivity for private-only clusters. With [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) `Private`, the sentence after the semicolon names IBM's private service network instead: run the management cluster in IBM Cloud or connect it through a Transit Gateway, a VPN or Direct Link. With `VirtualPrivateEndpoint`, it names the cluster's VPC and the security group `kube-vpegw-<clusterID>` of the cluster's VPE gateway: run the management cluster in that VPC or a network connected to it, and check that the security group admits it (IBM manages that group and adds the API server's port to it; right after IBM moved a control plane to port 443 it took about 7 minutes). After a control plane update that moved the control plane ("IBM moved the API server of cluster \<id\> from \<old\> to \<new\> ..."): in the first 15 minutes this is expected, because IBM makes the new address answer only some minutes after reporting it, and CAPIBM tries every 30 seconds; after that, allow the TCP port the message names to the new host. The Secret keeps the old address until a kubeconfig for the new one passes, and `Available` stays `True` only while IBM still answers on the old one, which for the public address lasted only minutes on IBM Cloud ([Upgrades](./upgrades.md#when-the-update-moves-the-control-plane-to-port-443-openshift-422)) |
| `KubeconfigReady=False` `CredentialFetchFailed` | IBM's admin kubeconfig or CA could not be fetched (often the Administrator role is missing; the message carries IBM's code only, and CAPIBM tries again after 5 minutes for a 401 or a refused API key and 15 minutes for a 403, a 400 or a 404 `A0022`), or it held no client certificate. After "... with HTTP 404 (IBM code A0022): IBM does not find resource group \<id\>, or the credentials of the CAPIBM controller identity cannot see it; check spec.resourceGroup.id ...", check that `spec.resourceGroup.id` of the `IBMCloudManagedCluster` names the cluster's resource group and that the credentials can see it. After "IBM Cloud rejected the credentials ... with HTTP 401", or "The IAM token service of IBM Cloud rejected the credentials ... with HTTP \<status\> ..., so the request was not sent" (IAM's answer, 400 for a deleted or unknown API key), no role is missing: check or replace the API key the manager was installed with (`IBMCLOUD_API_KEY`) |
| `KubeconfigReady=False` `VerificationFailed` | a new credential failed the check against the control plane (the previous Secret is kept), the stored credential is rejected with 401 (CAPIBM fetches IBM's admin credential again with a backoff of 1 to 10 minutes), or the control plane's certificate no longer verifies with the stored trust (both trust modes are tried again at most once every 10 minutes) |
| `KubeconfigReady=False` `UserProvidedSecretInvalid` | your Secret lacks the `cluster.x-k8s.io/cluster-name` label or a non-empty `value` key |
| `KubeconfigReady=Unknown` `CARotationInProgress` | the kubeconfig failed while IBM works on a step of a CA rotation (`create_in_progress` or `rotating`, 30 to 50 minutes each); IBM's refresh of the control plane may cause it (for about a minute IBM's new certificate was rejected by some API server replicas); CAPIBM checks every minute and fetches the new CA and credential when the step ends. A failure that stays after the step is reported as `False`. A failed probe also makes `Available` `False` (`WorkloadAPIUnreachable`), and with it `Ready`, during the step as well |
| `KubeconfigReady=True` with `CARotationWaiting` | IBM created a new CA and waits for every worker to be replaced and for the rotate. While `spec.certificateAuthority.rotateAfter` asks for the rotation, CAPIBM replaces the workers of `Automatic` pools, the `spec.rollout.after` you set replaces those of `Manual` pools, and CAPIBM then rotates (`CertificateAuthorityUpToDate` shows how far); if someone ran `ibmcloud ks cluster ca create` by hand and `rotateAfter` does not ask for that rotation, set `rotateAfter` to the time the note names, and CAPIBM finishes it. Control plane updates are held until the rotation completes ([CA rotation](./kubeconfig-and-security.md#ca-rotation)) |
| `Available=False` `WaitingForIBMCluster` | "The IBM cluster of this control plane is not provisioned or CAPIBM cannot read it; IBMClusterProvisioned says why": `IBMClusterProvisioned` is False, and its reason says why. That may be a wait (there is no IBM cluster yet, or IBM is still creating it). It also appears when CAPIBM cannot read the IBM cluster, or cannot use the control plane URL that IBM reports for it, while the control plane is not initialized on this management cluster (for example `PermissionDenied` after IBM rejected the API key, or `IBMAPIError`). That includes a control plane right after `clusterctl move`, whose status starts empty, until it is bound and initialized again on the target, although its IBM cluster keeps running ([The binding on the target](./clusterctl-move.md#the-binding-on-the-target)). And it appears when IBM reports the cluster failed, deleted or not found, also on a control plane that was available (for example `CreateFailed`, `DeletedOutOfBand` or `IBMClusterNotFound`). In these cases waiting does not help; fix what that reason names ([The IBM cluster is not created](#the-ibm-cluster-is-not-created)). "The control plane of IBM cluster \<id\> is ready; the control plane becomes available once CAPIBM has verified its kubeconfig and initialized it": the control plane is ready, but no kubeconfig has passed the check against it yet; the `KubeconfigReady` reason above says why, for example `EndpointUnreachable` when the management cluster cannot reach a private-only control plane. "The control plane of IBM cluster \<id\> is ready, but spec.endpoints.management \<value\> selects IBM's \<field\>, which IBM does not report for cluster \<id\> yet ...; CAPIBM manages the cluster only through that endpoint and waits for it": IBM has not reported the URL that [`spec.endpoints.management`](./kubeconfig-and-security.md#the-management-endpoint) selects; CAPIBM checks every minute, and a verified Secret keeps `KubeconfigReady` as it was meanwhile |
| `Available=Unknown` `IBMAPIError` | "CAPIBM cannot tell whether the control plane of IBM cluster \<id\> is available: ...": CAPIBM initialized this control plane on this management cluster but now cannot read its IBM cluster, or cannot use the control plane URL that IBM reports for it, so the Cluster's `ControlPlaneAvailable` is Unknown as well; the workload cluster may be running normally. The rest of the message is that of `IBMClusterProvisioned` and says what to fix: after "IBM Cloud rejected the credentials ... with HTTP 401", or "The IAM token service of IBM Cloud rejected the credentials ... with HTTP \<status\>" (IAM's answer, 400 for a deleted or unknown API key), check or replace the API key the manager was installed with (`IBMCLOUD_API_KEY`); after "IBM Cloud refused \<action\> with HTTP 403", grant the role it names ([IAM permissions](./prerequisites.md#iam-permissions)); after "IBM Cloud refused \<action\> with HTTP 400", the controller log has IBM's description; after "CAPIBM cannot use the control plane URL that IBM reports", the message names the URL and what CAPIBM does not accept in it (for example a scheme other than https). CAPIBM checks the cluster again after about 5 minutes (a 401 or an IAM refusal) or 15 minutes (a 403, a 400 or an unusable control plane URL), and `Available` is True or False again once that succeeds |
| `Available=False` `ControlPlaneNotReady` | IBM does not report the control plane ready (state `deployed`, status Ready, a control plane URL); a control plane IBM refreshes for a CA rotation (`updating`, "Refresh in progress.") counts as ready; a control plane IBM updates (status "Version update ...", or a refresh outside a CA rotation: status "Refresh requested." or state `updating`) counts as usable for a control plane that was initialized, and the probe decides `Available`, unless IBM reports the update failed or canceled; IBM's control plane health never sets it, and a health of `error` or `unavailable` is only named in the message of `Available=True` |
| `Available=False` `WorkloadAPIUnreachable` | the stored kubeconfig's probe fails (network, TLS, or a 401 while the credential is refreshed) |

While the control plane provisions, Cluster API's MachinePool controller logs ClusterCache connection errors. That is
expected for the first 16 to 25 minutes.

**IBM shows the ingress as `warning` or `critical`.** Expected without a public gateway and with fewer than 2 workers
per zone ([Topology](./topology.md#smaller-topologies-are-not-ha)). CAPIBM ignores the ingress status.

## Workloads cannot pull public images or reach public services

Pods stay in `ImagePullBackOff` with "dial tcp ...: connect: connection timed out" for images from `registry.k8s.io`,
Docker Hub or `quay.io`, or calls to public services time out, although the subnets have a public gateway: IBM's
outbound traffic protection blocks the public egress of the workers (on by default for IKS 1.30 and ROKS 4.15 and
later). `status.outboundTrafficProtection` (the `Outbound` column of `kubectl get ibmcmcp -o wide`) shows `Enabled`.
Set `spec.outboundTrafficProtection: Disabled` on the `IBMCloudManagedControlPlane` and CAPIBM changes the cluster
([Outbound traffic protection](./creating-a-cluster.md#outbound-traffic-protection)); kubelet retries a failed pull
with a growing backoff of up to 5 minutes, so a pod can take that long to start after the change. Without a public
gateway on the subnets, `Disabled` reaches nothing public either (`NetworkReady` names the subnets without one).
Alternatively, mirror the images to IBM Cloud Container Registry, or allow chosen destinations with
[cluster security groups](./creating-a-cluster.md#cluster-security-groups) at create time. While
`spec.outboundTrafficProtection` is set, do not change the protection with the `ibmcloud` CLI: CAPIBM changes it back.
When the field is omitted (`OutboundTrafficProtectionUpToDate` is `True` with `NotManaged`), CAPIBM leaves the
protection as IBM reports it, and setting the field is what makes CAPIBM change it.

### OutboundTrafficProtectionUpToDate is not True

| Reason | What to do |
|---|---|
| `Changing` | CAPIBM asked IBM and waits for IBM to report the value; IBM applied changes within about 25 seconds on IBM Cloud, and CAPIBM reads the cluster every minute. The message says when CAPIBM asks again if IBM does not show it |
| `WaitingForCluster` | IBM's state holds the change: the control plane is not deployed, the cluster is neither `normal` nor `warning`, a control plane update is pending or running, or IBM works on a step of a CA rotation; the message names which. CAPIBM sends the change once it has passed; nothing to do. The same reason with "IBM Cloud answered CAPIBM's request ... with HTTP \<status\> (IBM code \<c\>)" means IBM answered the request as busy (HTTP 409, or `E27fd` during a CA rotation step, or `Ef9cc` while the control plane is not deployed) and took nothing: CAPIBM asks again after 1, 2, 4, 8 and then 15 minutes, no refusal event is emitted, and there is nothing to do |
| `ChangeRefused` | IBM refused the change; the message names IBM's status and code, and the `OutboundTrafficProtectionChangeRefused` event (`kubectl describe ibmcmcp`) IBM's description. CAPIBM asks again an hour after the refused request. Changing `spec.outboundTrafficProtection` back to the value IBM reports ends the refusal (the condition turns `True` and nothing is sent), and a later change to the refused value is sent at once; removing the field ends it too (`NotManaged`) |
| `PermissionDenied` | the credentials lack the Kubernetes Service roles on the cluster's resource group (HTTP 403), or IBM or its IAM token service rejected the API key (HTTP 401, or "the IAM token service ... rejected"): grant the roles the message names ([IAM permissions](./prerequisites.md#iam-permissions)) or replace the API key; CAPIBM asks again an hour after the refused request |
| `NotReported` (Unknown) | IBM does not report the protection for this cluster, as for a cluster created before IBM introduced it (IKS 1.29 or ROKS 4.14 and earlier) and not changed to IBM's secure-by-default networking since; CAPIBM neither confirms nor changes it |

## The control plane upgrade does not happen

* **The webhook rejects the raise of `spec.version` because `status.controlPlaneVersion.available` "lists none"**:
  either IBM's upgrade path lists nothing newer for the cluster (a control plane on the newest version), or CAPIBM
  cannot read that path. The `True` `VersionUpToDate` message tells which: while CAPIBM cannot read the path it ends
  with "CAPIBM cannot read IBM's upgrade path for IBM cluster \<id\>[ at \<URL\>]: \<IBM's answer\>, so
  status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values". Fix what
  it names, then the list fills in within minutes once the read works. The URL is the host of the Kubernetes Service URL
  CAPIBM is configured with, at `/unsafe/graphql` ([Upgrades](./upgrades.md#seeing-that-a-newer-minor-is-available)):
  * "IBM answered HTTP 403": the roles of [IAM permissions](./prerequisites.md#iam-permissions).
  * "IBM answered HTTP \<status\>" with another status, such as 404 or a 5xx: CAPIBM cannot tell IBM's answer from
    that of a proxy in between, so before suspecting IBM check that a proxy or a path-filtering egress allowlist passes
    `/unsafe/graphql` on that host ([Network](./prerequisites.md#network)), and that the `containers` entry of
    `SERVICE_ENDPOINT` names the host you mean.
  * "IBM gave no usable answer" after a timeout or a connection error: the management cluster cannot reach that host,
    so check the egress to it, a proxy in between, and `SERVICE_ENDPOINT` (a private service endpoint is reachable
    only from IBM Cloud or over a private connection).
  * "IBM gave no usable answer" for an answer CAPIBM cannot read: the host answered, but not with IBM's upgrade path.
    The controller log's "IBM did not answer the upgrade path of the cluster" entry records the error CAPIBM got; an
    answer that is not IBM's, such as a proxy's page, points to the proxy again.
* **The webhook rejects the raise because "a control plane update to \<minor\> is in progress"**: an
  update in progress cannot be redirected, and CAPIBM chains no second update to it. Wait until
  `status.controlPlaneVersion.current` reports that minor, then raise `spec.version` to a minor the list holds then.
* **`PermissionDenied`** after the upgrade request: IBM refused `updateMaster` with 403; the message names the missing
  Kubernetes Service role and when CAPIBM asks again. **Accepted limitation**: a role granted meanwhile takes effect
  only at that time, one hour after the refused request; there is no manual trigger ([Upgrades](./upgrades.md#when-ibm-does-not-take-the-update)).
* **`PermissionDenied`** or **`IBMAPIError`** naming IBM's upgrade path or a listing ("CAPIBM cannot read IBM's upgrade
  path for IBM cluster ..." or "refused listing the workers of IBM cluster ..."): a call CAPIBM makes before the upgrade
  request failed, so no request was sent; CAPIBM never requests a version without IBM's upgrade path. For a 403, grant
  the roles the message names; for a 400 or 404, or IBM's answer that it returned no cluster for the ID and resource
  group, check IBM's code and the description in the controller log (and that `spec.resourceGroup.id` of the
  IBMCloudManagedCluster names the cluster's resource group); a 5xx or no answer is IBM's side and passes on its own.
  CAPIBM tries the call again at every poll or with backoff, so a fix takes effect within minutes
  ([Upgrades](./upgrades.md#when-ibm-does-not-take-the-update)).
* **`UpgradeFailed`**: the control plane update failed at IBM (IBM reports `update_failed` or `deploy_failed` while the
  control plane is below `spec.version`, or the control plane fell back to the old minor after IBM took the update).
  Only IBM can repair it: open an IBM support case with the cluster ID the message names. CAPIBM never requests that
  update again by itself; once IBM has repaired the control plane, set `spec.version` back to the control plane's minor
  and then raise it again ([Upgrades](./upgrades.md#when-ibm-does-not-take-the-update)). A failure IBM reports while the
  control plane runs `spec.version` keeps `VersionUpToDate=True` and is named in its message, with the same advice.
* **`UpgradeCanceled`**: IBM canceled the update because the cluster was not healthy enough: fix admission webhooks
  that fail or time out, and on ROKS the ClusterOperators with `Upgradeable=False` (`oc get clusteroperators`). CAPIBM
  sends the update again at the time in the message (one hour after the canceled request), even while IBM still shows
  the canceled version as pending.
* **`UnparsableVersion`** (`VersionUpToDate=Unknown`): IBM reports a control plane version CAPIBM cannot parse,
  and the message quotes it; no control plane update is requested until IBM reports a version CAPIBM can parse. If it
  stays, see [Upgrades](./upgrades.md#when-ibm-does-not-take-the-update).
* **`BlockedByWorkerSkew`**: some workers are too many minors behind, and CAPIBM never forces the update. The message
  names, pool by pool, what brings them onto the control plane's minor: on a `Manual` pool (the default) nothing does
  until you set its `spec.rollout.after` (or switch it to `Automatic`); an `Automatic` pool replaces them itself, unless
  a check holds it (see [Workers do not roll or scale](#workers-do-not-roll-or-scale)); workers of an IBM pool that no
  `IBMCloudManagedMachinePool` manages are yours to replace (`ibmcloud ks worker replace --update`). A `Manual` ROKS
  pool needs a rollout before every second control plane minor upgrade, a `Manual` IKS pool before every third
  ([worker skew](./upgrades.md#worker-skew-and-the-manual-policy)).
* **`BlockedByCARotation`**: IBM refuses control plane minor updates until a CA rotation reaches `rotation_complete` (it
  applies patches meanwhile), so CAPIBM holds the update, and the message names that refusal. While IBM
  creates the new CA or rotates to it, wait (30 to 50 minutes each). While IBM waits for the workers
  (`ready_for_rotation`), the workers are replaced (by CAPIBM in `Automatic` pools, by their `spec.rollout.after` in
  `Manual` pools) and CAPIBM rotates when `spec.certificateAuthority.rotateAfter` asks for it; for a rotation started by
  hand, set `rotateAfter` as the message says. The update follows within minutes of `rotation_complete`. A status CAPIBM
  does not know is quoted in the message and holds the update until IBM reports a known one.
* **`BlockedByClusterState`**: wait for IBM's cluster state, or for IBM to finish deploying the control plane; the
  message names the state. IBM's control plane health never blocks the update. If IBM refused a request (for example
  `Ef9cc` while it refreshed the control plane), CAPIBM sends nothing for a minute and then requests again as the same
  attempt.
* **`VersionSkipNotAllowed`**, **`DowngradeNotAllowed`**: set `spec.version` to a minor that
  `status.controlPlaneVersion.available` lists (for `VersionSkipNotAllowed` the message names it), or back to the
  control plane's minor.

## The CA rotation does not finish

`CertificateAuthorityUpToDate` on the control plane says where a rotation that `spec.certificateAuthority.rotateAfter`
asks for stands ([CA rotation](./kubeconfig-and-security.md#ca-rotation)). A whole rotation takes two to three hours plus
the worker replacements; these are the cases that need you:

* **`WaitingForWorkerRollout`**: every pool left keeps the Manual policy, and CAPIBM replaces no worker of a Manual
  pool on its own, for a CA rotation neither. The message names each pool ("\<pool\>: 2 workers, waiting for its
  spec.rollout.after (Manual policy)") and the time to set it after: the cutoff, or, when CAPIBM listed the cluster's
  workers for the rotation later (`status.certificateAuthority.rotation.workers.listTime`, for example after a
  `clusterctl move`), that time for a pool with a worker that only the listing counts (one that never joined the
  cluster as a Node); a pool whose workers all have a Node older than the cutoff is asked for the cutoff, so that the
  workers it replaced since then are not replaced again. Each such pool reports `WorkersUpToDate=False`, reason
  `CARotationWaitingForRollout`, with the same time. Set each pool's
  `spec.rollout.after` to a time after it
  ([Rolling workers on request](./upgrades.md#rolling-workers-on-request-specrolloutafter)), or set its
  `spec.workerUpdates.policy: Automatic`; the replacements then follow as for any rollout, and the rotation goes on once
  every pool reports none left. While another pool still replaces workers the reason is `ReplacingWorkers`, and its
  message names the waiting pools the same way.
* **`ReplacingWorkers` for long**: the message counts the workers left per pool. Look at each pool's `WorkersUpToDate`:
  the replacements are ordinary drained replacements, run as the pool's `spec.rollout.strategy` says, and wait for the
  same things (`DrainBlocked` for a PodDisruptionBudget that allows no eviction, `WaitingForWorkloadCluster`, an
  autoscaled pool, a surge that IBM refuses or does not fulfil, see [Workers do not roll or scale](#workers-do-not-roll-or-scale)
  and [A rolling update does not surge](#a-rolling-update-does-not-surge)). A pool "not counted yet" has not reconciled
  since IBM created the new CA, or cannot read its Nodes. Workers that never joined the cluster as a Node and that IBM
  created before the cutoff are replaced too, first in their pool, and no replace waits for them: neither an in-place
  replace nor a surge cycle, whose availability bound does not count them, because they never held capacity. The
  exception is such a worker that IBM is still changing: one IBM keeps `provision_pending`, for example because its
  zone's subnet has no free address (IBM retries it about every 92 seconds and never fails it, observed on IBM Cloud),
  holds every worker removal of the cluster as any worker IBM is changing does, its own replacement for the rotation
  included, and with them the rotate: the pool's `WorkersUpToDate` is `WaitingForSettledCluster` and names it, after
  an hour with `WorkerOperationStuck`. CAPIBM does not replace it around that wait, under either strategy: IBM retries
  such a worker until it recovers, and its replacement, or a surge cycle's new worker in that zone, would wait for an
  address as well and hold the removals in turn. Free addresses in that zone's subnet; IBM gives the worker one at
  its next attempt by itself, it deploys, and the rotation goes on. With
  `maxSurge: 0`, a *replacement* that never joins (the pool's `WorkersUpToDate` is `WaitingForReplacement` and names
  it "not yet deployed, normal and Ready") holds its replace, and with it the pool's other replacements and the
  rotate, until its Node is Ready, as a MachineDeployment rollout waits for a new Machine that never gets a Node.
  CAPIBM does not replace it again on its own: IBM created it after the cutoff, so IBM's rotate does not count it, and
  a zone whose new workers cannot join would loop. Check the worker
  (`ibmcloud ks worker get --cluster <id> --worker <worker>`) and the zone, repair what keeps its Node from joining, or
  replace it yourself (`ibmcloud ks worker replace --cluster <id> --worker <worker>`); the replace completes once its
  replacement's Node is Ready, and the rotation goes on. Under the default surge strategy the new workers of a cycle
  are the ones that must join: a new worker that is not available an hour after the growth makes the cycle give its
  new workers back (`SurgeWorkerStuck`, which names the worker with IBM's state and message), and CAPIBM grows the
  pool again with backoff while the rotate waits; check the zone the same way.
* **`WaitingForUnmanagedWorkers`**: IBM refused the rotate with `Effc1` because the cluster has IBM pools no
  IBMCloudManagedMachinePool manages, which the message names with their worker counts (the Warning event
  `CARotationUnmanagedWorkers` says the same once). CAPIBM does not replace workers it does not manage: replace them
  (`ibmcloud ks worker replace --cluster <id> --worker <worker>`), or adopt the pools with IBMCloudManagedMachinePools.
  CAPIBM asks IBM to rotate every five minutes.
* **`WaitingForIBM` with `Effc1`**: every worker CAPIBM counts was replaced, but IBM still refuses the rotate. IBM
  counts every worker it lists that it created before the cutoff, also one that never joined the cluster as a Node;
  CAPIBM counts those by the listing of the cluster's workers it took when it first saw the rotation's create step
  (`status.certificateAuthority.rotation.workers`), so a worker that never joined is replaced too. When CAPIBM did not
  see the create step (the listing's `step` is `ready_for_rotation`, for example after a `clusterctl move` during the
  rotation), a worker IBM was creating when the rotation began and whose Node joined after the cutoff is counted by its
  Node only and missed: find it with `ibmcloud ks worker ls --cluster <id>` (one of the oldest worker IDs whose Node, in
  `kubectl get nodes`, is newer than the cutoff) and set its pool's `spec.rollout.after` to a time just after that
  Node's `creationTimestamp`. The same holds for a worker IBM created during the create step after CAPIBM's listing
  whose Node joined only after the step ended: IBM's rotate counted a worker created during the create step (observed
  on IBM Cloud 2026-11-29), and the cutoff, the end of the step, catches such a worker by its Node only when the Node
  joined in time. A worker that never joins is replaced with `ibmcloud ks worker replace --cluster <id> --worker
  <worker>`. CAPIBM asks again every five minutes.
* **`WaitingForIBM` with `E4474`, `E0413`, `E1955`, `E0ade` or `Ed6a3`**: IBM's answer that the rotation is in another
  step than CAPIBM's request needs, for example to a request sent again after its answer was lost (observed on IBM
  Cloud 2026-11-29). IBM took nothing; CAPIBM follows IBM's step and sends the request again only if that step still calls for
  it, ten minutes after a `createCA` or five after a `rotateCACert`. Nothing to do.
* **`WaitingForIBM` naming a state**: CAPIBM sends no CA request while the control plane is not `deployed` (or updating
  for a patch of IBM's own, which holds nothing) or the cluster is in a state that holds control plane updates (IBM's
  steps: creating, deleting, `unavailable`, `updating` for an update that is not a patch); `warning` and `critical` do
  not hold it, because IBM takes CA requests in both. It continues on its own once IBM's state allows it.
* **`WaitingForIBM` with HTTP 404**: IBM answered a CA request with "not found" although CAPIBM's `GetCluster` found the
  cluster in the same reconcile, and the message quotes IBM's code and description. IBM took nothing. The request
  targeted the resource group the message names, the IBMCloudManagedCluster's `spec.resourceGroup.id`, and the binding
  checks in every reconcile that the cluster is in that group, so there is nothing to compare on your side. With code
  `A0006` ("make sure that you target the correct resource group or region") the answer is IBM's to explain: open an IBM
  support case with the cluster ID, the code, the time of the request (`createRequestTime` or `rotateRequestTime` in
  `status.certificateAuthority.rotation`) and IBM's incident ID, which the controller log has ("IBM Cloud did not
  complete a call"; the error ends with `[incident <id>]`). CAPIBM asks again ten minutes after a `createCA` and five
  after a `rotateCACert`, and shows IBM's answer until then. If the cluster was deleted meanwhile,
  `IBMClusterProvisioned` reports it at the next look.
* **`WaitingForIBM` with HTTP 401, 429 or another 4xx CAPIBM has no rule for** (a 400, 403 or 422 is `RotationRefused`,
  below, unless IBM's code is `Effc1`, `Ef9cc` or `E27fd`): IBM refused the request and took nothing; the message
  quotes IBM's answer. After a 401 (or a refusal of the API key by the IAM token service) CAPIBM rebuilds its
  authenticator; check that the API key is valid if it repeats. After a 429 CAPIBM waits for IBM's `Retry-After`.
  Either way CAPIBM asks again ten minutes after a `createCA` and five after a `rotateCACert`.
* **`ReplacingWorkers` that says CAPIBM cannot count the workers left**: IBM refused the listing of the cluster's worker
  pools (for a 403, grant the role the message names). The pools go on replacing their workers meanwhile; CAPIBM asks
  IBM to rotate once it can count them again.
* **`ReplacingWorkers` or `CreatingCertificateAuthority` that says CAPIBM cannot list the cluster's workers for the
  rotation**: IBM refused `ListWorkers`, which CAPIBM calls once per rotation for its record of the workers IBM had
  created when the rotation began (for a 403, grant the role the message names on the resource group it names; a 5xx
  or a lost answer goes to the controller's backoff). CAPIBM lists again at the next poll. While IBM creates the new CA
  nothing waits for the listing; once IBM waits for the workers (`ready_for_rotation`) without one on record, the
  record carries no cutoff, the pools replace no worker for the rotation, and CAPIBM asks IBM to rotate only after the
  listing is on record and the pools have counted with it.
* **`ReplacingWorkers` naming a control plane update**: IBM shows a control plane update during the rotation that is not
  a patch (a patch is never named: IBM applies patches during a rotation, and nothing of the rotation waits for one).
  The pools wait only while IBM applies such an update (one without a target, for example a refresh); a minor update IBM
  only shows queued is one IBM refuses until `rotation_complete`, so it does not stop the replacements.
* **`RotationRefused`**: IBM refused a request with 403 (grant the role the message names), or with a 400 or 422 (the
  message quotes IBM's code and description); CAPIBM asks again an hour after the refused request, or at once after you
  change the spec.
* **`WaitingForVersionUpdate`**: a control plane update in flight that is not a patch goes first; the rotation starts
  once it has finished. The message says why: a minor update (CAPIBM's own request, or a target on another minor) because
  IBM refuses minor updates during a CA rotation, and an update CAPIBM cannot classify (IBM shows no target) because it
  might be one. A patch IBM applies holds nothing. A minor that `spec.version` asks for but that CAPIBM has not
  requested yet, because IBM applies a patch first (`UpgradePending`), does not hold the rotation either: the rotation
  starts, and CAPIBM requests the minor right after `rotation_complete` (`BlockedByCARotation` meanwhile).
* **`CreatingCertificateAuthority` that says the rotation began before `rotateAfter`**: someone started a rotation by
  hand before the time you asked for. CAPIBM finishes it and then starts another one, which needs every worker replaced
  again; to accept the running one instead, set `rotateAfter` to its start (the message names it) or earlier.
* **`RotationComplete` while IBM shows another rotation**: someone started a rotation by hand after `rotateAfter` was
  satisfied (for example on a cluster created after it, from a template). CAPIBM does not drive it and replaces no
  worker for it; IBM waits for its owner, and control plane updates stay held. To let CAPIBM finish it, set
  `rotateAfter` to the start the message names (not earlier: a time the cluster's creation or the previous rotation
  satisfies asks for nothing).
* **`UnknownRotationStatus`**: IBM reports a status or a date CAPIBM does not know, or no status after it reported a step
  (IBM's answer when it cannot read its own dates), and CAPIBM sends nothing until it reports a known one. Open an IBM
  support case if it stays.

To stop a rotation, remove `spec.certificateAuthority.rotateAfter`: CAPIBM sends nothing more and replaces no further
worker; IBM finishes the step it runs. A rotation IBM waits on (`ready_for_rotation`) stays there, and control plane
updates stay held, until `rotateAfter` is set again.

## Workers do not roll or scale

* **`MinorUpdateAvailable`**, **`PatchUpdateAvailable`**: not an error; the `Manual` policy holds the control plane's
  minor and new fix packs alike until `spec.rollout.after` (or `Automatic`). When the message says that
  `spec.rollout.after` has passed, the waiting workers joined after it: set a later time. A pool that "runs several
  minors" grew after a control plane minor upgrade (IBM adds workers on the control plane's minor); CAPIBM leaves it so
  until you roll it.
* **`OperatingSystemUpdateAvailable`** under `Manual` after a change of `spec.operatingSystem`, and
  **`CARotationWaitingForRollout`** while the control plane rotates the cluster's CA: not an error either; Manual stays
  manual, so CAPIBM replaces these workers only once you set `spec.rollout.after` to a time after the one the message
  names (or set `spec.workerUpdates.policy: Automatic`). A CA rotation waits for them (`CertificateAuthorityUpToDate`
  `WaitingForWorkerRollout`, [above](#the-ca-rotation-does-not-finish)).
* **`IBMAPIError` with `HTTP 404, code A0022`** ("The specified resource group cannot be found."): IBM does not find
  the resource group CAPIBM sends with every request (`spec.resourceGroup.id` of the `IBMCloudManagedCluster`), or the
  credentials cannot see it; IBM answered so for the worker, pool and kubeconfig requests and the cluster listing
  (observed on IBM Cloud 2026-11-29). The control plane reports the same answer, with `HTTP 404 (IBM code A0022)` and
  the resource group, on the condition of the call: `PermissionDenied` on `IBMClusterProvisioned`, `Deleting`,
  `VersionUpToDate` or `OutboundTrafficProtectionUpToDate`, `CredentialFetchFailed` on `KubeconfigReady` (the
  admin kubeconfig fetch), and `RotationRefused` on `CertificateAuthorityUpToDate` (the CA requests). The message says so ("IBM does not find resource group \<id\>, or these credentials cannot see it; check
  spec.resourceGroup.id ..."). Check that the field names the cluster's resource group and that the credentials have
  access to that group. CAPIBM never reads this answer as a missing cluster, pool or worker.
* **`DrainBlocked`** (`Draining` condition): a PodDisruptionBudget refuses an eviction; the message lists the pods and
  budgets. Add capacity, fix the budget, or set `nodeDrainTimeoutSeconds` on the `MachinePool`. CAPIBM never forces.
* **`WaitingForVolumeDetach`** (`Draining` condition): the drained Nodes still have volumes attached; the message lists
  the claims and volumes. Set `nodeVolumeDetachTimeoutSeconds` on the `MachinePool` to bound the wait; it counts from
  the end of the drain. If the controller reports that a VolumeAttachment attached to the Node names no
  PersistentVolume, CAPIBM cannot tell which claim the volume serves and waits until the volume is detached, the time
  limit runs out, or `machine.cluster.x-k8s.io/exclude-wait-for-node-volume-detach` is set in the `MachinePool`'s
  `spec.template.metadata.annotations` or on the `IBMCloudManagedMachinePool` (on the Node it has no effect).
* **`WaitingForSettledCluster`**: another worker of the Cluster is changing. A worker changing for more than 60 minutes
  is named with `WorkerOperationStuck`, and it still blocks: IBM retries a worker that is not in a definitive failed
  state (such as `provision_failed`) until it recovers, which during a large IBM disruption can take hours. Check it in
  IBM Cloud; a worker in a failed state does not block.
* **`WaitingForDisruptionToken`**: another pool of the Cluster is disrupting; it continues when that one is done.
* **`WorkersNotReady`** (`WorkersUpToDate`): a worker replacement waits to start because another worker of the pool
  is not deployed, healthy and `Ready` for `minReadySeconds`; the message names it. A Node that only soaks for
  `minReadySeconds` passes by itself; a worker IBM failed to provision needs
  `ibmcloud ks worker replace --cluster <cluster> --worker <worker>`.
* **`WaitingForClusterState`**: IBM's cluster state blocks worker operations (`scaled_down`, or `unsupported`: upgrade
  the control plane first).
* **`WaitingForClusterMinimum`**: a scale-down or a pool removal would go below IBM's minimum (1 worker on IKS, 2 on
  ROKS); add workers or another pool first. A worker replacement never waits for the minimum: it leaves the cluster
  one worker short until IBM's new worker is up ([Capacity](./upgrades.md#capacity-during-a-rollout)), so on
  `WorkersUpToDate` this reason means that IBM itself refused the replace with `E1437`, which IBM is not expected to
  do; CAPIBM asks again at most every 3 minutes, and should it stay, add ready workers or open an IBM support case.
* **`AutoRebalanceDisabled`**: IBM's auto-rebalance is off in a zone of the pool. On `WorkersUpToDate`, a replace in
  the worker's zone would create no replacement, so it waits. On `WorkerPoolReady`, the zone holds fewer workers than
  the pool's size and IBM adds none (the message names the zones). A worker removed by hand (`ibmcloud ks worker rm`)
  turns it off for its zone; CAPIBM's own scale-down turns it back on with its final resize. Run
  `ibmcloud ks worker-pool rebalance --cluster <cluster> --worker-pool <pool>`. A replace checks it again right before
  its `replaceWorker` call and holds there with the drained Nodes cordoned when a worker was removed by hand during the
  drain; a worker of the batch itself removed by hand before that call ends the whole batch instead (its other Nodes
  uncordoned, nothing replaced), and the next batch waits here until you rebalance.
* **`ReplacementNotCreated`**: IBM created no new worker 30 minutes after deleting the old one; check auto-rebalance and
  the zone's capacity and quota. CAPIBM keeps waiting for the replacement.
* **`WorkerOperationStuck`** (`WorkerPoolReady` for a scale-down, `WorkersUpToDate` for a replace): IBM has not
  finished a worker removal 60 minutes after the call. CAPIBM keeps waiting, with the Nodes cordoned and the disruption
  token held, because IBM retries an accepted call until it is done.
* **`PoolNameConflict`**: two or more pool objects of the Cluster use the same `poolName`, so none of them creates,
  sizes or publishes that IBM pool. `poolName` is immutable, so editing it is rejected. Delete the `MachinePool` of
  every claimant but one (Cluster API deletes its `IBMCloudManagedMachinePool` with it); keep the one whose
  `status.poolID` is set, if any, because it already manages the IBM pool. A claimant's deletion makes no IBM call and
  leaves the IBM pool alone (Warning event `WorkerPoolNotRemoved`) only while another claimant that is not being
  deleted itself remains. Deleting every claimant, at the same time or one after another, drains and removes the IBM
  pool and its workers like any other pool deletion, so keep one instead of deleting all and applying one again. The
  one left stays in `PoolNameConflict` until the deletions of the others have finished; then it manages the IBM pool
  by name as usual and sizes it to its own `MachinePool`'s `replicas`. To have a deleted pool as a separate IBM pool,
  create it again with another `poolName`.
* **`PoolConflict`**: an IBM pool with that name has another flavor; it is not CAPIBM's and is never touched.
  `poolName` is immutable: delete the pool object, which leaves that IBM pool alone (Warning event
  `WorkerPoolNotRemoved`), and create it again with another `poolName`.
* **`PoolNameBeingReleased`**: IBM still lists a deleted pool with that name; it clears by itself once IBM has removed
  the old pool and its workers (about a minute on IKS 1.36; IBM refuses the name with `E0d39` until then).
* **`ExternallyAutoscaled`**: IBM's autoscaler add-on manages the pool; CAPIBM does not resize it.
* **Warning event `UnexpectedScaleDownVictim`**: while a scale-down removed its chosen workers by name, IBM created or
  removed another worker of the pool on its own (the event names it). Nothing is needed: CAPIBM never acts on it, its
  final resize keeps a worker IBM created, and the next scale-down removes it. If it repeats, check the pool in IBM
  Cloud for an autoscaler or someone resizing the pool by hand.

### A rolling update does not surge

The default `spec.rollout.strategy` grows the pool by one worker per zone before it removes any due worker
([Rolling update strategy](./worker-pools.md#rolling-update-strategy)). `WorkersUpToDate` and
`status.rollout.surgeHold` say what holds it:

* **`SurgeRefused`**: IBM refused the resize, for example for the account's worker quota (`GET /v2/getQuota` shows it,
  with the resource group header for credentials scoped to one group) or a VPC quota; the message carries IBM's HTTP status, code and description, the
  Warning event `SurgeRefused` also IBM's incident ID. `SurgeRefused` also ends a cycle whose growth IBM's pool did not
  show after 4 requests, whether IBM's answers to them were lost (a timeout, a server error, a rate limit or a status
  CAPIBM has no rule for, such as a 409) or IBM accepted them: "IBM's pool did not show the resize to \<n\> workers per
  zone after 4 requests (the latest answer: HTTP 500, code E0000: ...)", or "(IBM accepted the latest)", which points at
  IBM's side: open a case with IBM support with the cluster and pool IDs. Until then `Surging` carries IBM's latest
  answer and when CAPIBM sends the same size again (3 minutes apart, or at the `Retry-After` of an IBM 429 when that is
  later); the cycle ends with the Cluster's disruption token released, so a
  failing IBM never keeps the other pools waiting. Fix the cause and change any of `spec.rollout`,
  `spec.workerUpdates.policy` or `spec.operatingSystem` to make CAPIBM ask at once, or wait for the next attempt (3, 6,
  12, 24, 48, then every 60 minutes).
* **`SurgeWorkerFailed`**, **`SurgeWorkerStuck`**: IBM took the growth, but a new worker failed, was still not available
  an hour later (IBM retries a pending worker without end), or a zone had still not got its new worker then. The cycle
  removed its new workers again by name, the one IBM still keeps pending too (from that hour on the removal no longer
  waits for its own workers to stop changing), and resized the pool back; no due worker was touched. The Warning event
  and the condition (for as long as the hold lasts, from `status.rollout.surgeHold.message`) name the worker, its state
  and IBM's message with its details, or the zone: check the quotas, the free addresses of the pool's subnets and the
  zone's auto-rebalance (`ibmcloud ks worker-pool get`; `ibmcloud ks worker-pool rebalance` turns it back on). A subnet
  without a free address shows only this way: IBM accepts the resize and keeps the new worker `provision_pending`
  ("Attempting to provision worker (attempt N)"), retrying about every 1.5 minutes without end, and names the subnet
  only in `lifecycle.messageDetails` ("The subnet '\<id\>' has no available IPv4 addresses.", observed on IBM Cloud
  2026-11-29); `WorkersUpToDate` names such a worker from 3 minutes after the resize. Free addresses in the subnet
  before the hour is over and IBM takes one at its next attempt by itself; the surge then goes on.
* **`SurgeNotApplied`**: IBM created the new workers on an older fix pack than the newest when the cycle began, or on
  another operating system than a replacement with `update=true` gives, so a surge would not apply the update; CAPIBM
  gave them back and starts no surge until IBM lists another newest worker version for the pool or you change the
  rollout inputs.
* **`SurgeExceedsPoolLimit`**: the pool is so large that one more worker per zone would exceed the 500 workers it can
  list.
* **`WaitingForPoolSize`**: a cycle starts only from a pool exactly at the `MachinePool`'s size in every zone, with
  IBM's auto-rebalance on (`AutoRebalanceDisabled` otherwise: `ibmcloud ks worker-pool rebalance`); during a cycle IBM's
  pool asks for a size no record explains (someone resized it): CAPIBM makes no IBM call until it does. Before its
  resize back a cycle also holds so, with the disruption token released, when a zone holds more workers than the base
  after its removal and they are not all the cycle's own, or when a zone still does after the cycle's one removal round
  of its own extra workers there (`status.disruption.surge.extraRemovalRounds`): IBM added workers there again, or the
  round left out a worker whose removal IBM did not take (a timeout, a 5xx or a 429) while too few workers were
  available to ask again. CAPIBM never resizes above the base, which would leave the normal scale-down to remove a
  worker in its own order, and runs no second round, which could otherwise follow IBM's re-added workers without end.
  Check the zone's auto-rebalance, drain the Nodes of the workers above the base and remove those workers by name
  (`ibmcloud ks worker rm`); the cycle then resizes the pool back and ends.
* **`SettlingPoolSize`** naming requests IBM's pool does not show: the resize back to the base was sent and IBM's pool
  still asks for the grown size; the message carries IBM's answer to the latest request when it did not say whether
  IBM took it (`status.disruption.surge.lastResizeError`). CAPIBM sends it again 3, 6, 12, 24, 48, then every 60
  minutes after the one before (`resizeBackRequests`), and after 4 it releases the Cluster's disruption token, since the
  resize removes no worker; the cycle ends once IBM's pool shows the base. Check IBM's status for the region and the
  pool (`ibmcloud ks worker-pool get`).
* **`SurgeWorkerFailed`** before the resize back: the cycle left a failed new worker to a person because removeWorker
  is not known to take one (the fallback of `RemoveWorkerTakesFailedWorkers`); remove it with the command the message
  names, and the cycle resizes the pool back once IBM lists it deleted.
* **`WorkersNotReady`** during a cycle: removing a due worker now would leave fewer available workers than the desired
  workers minus `maxUnavailable`, because a worker that is not due became unavailable. The cycle's new workers stay up
  and the Cluster's disruption token is released; repair or replace that worker, or raise `maxUnavailable`. A worker
  that never joined the cluster as a Node and that the control plane's CA rotation replaces is neither waited for nor
  named: it never held capacity, and the cycle replaces it.
  Once a cycle has removed a worker the pool had, it waits the same way before it removes one of its own new workers
  that is still available: one a zone holds above the pool's size after the cycle's removal (for example because the
  cycle left out a due worker IBM did not take, or that new worker itself, whose removal IBM did not take: the cycle
  uncordons it, so that it serves the workload meanwhile, and drains it again before it gives it back), or, after
  `clusterctl move`, one the rebuilt cycle gives back; the message names the workers it waits for. Nothing of the pool
  stays cordoned while it waits, and the disruption token is released.
* **`SurgeRefillIncomplete`** (Warning event): a cycle removed its workers and resized the pool back, but an hour later
  IBM had still not refilled a zone to the pool's size (`ReplacementNotCreated` reported it after 30 minutes) or a
  worker IBM re-created was not available. The cycle ended so as not to keep the Cluster's disruption token; the next
  cycle starts only once every zone holds its size and every worker that is not due is available. Check the zone's
  auto-rebalance and capacity (`ibmcloud ks worker-pool rebalance`) and the worker the event names.
* **`InvalidConfiguration`** naming the `surge-cycle` annotation: the annotation cannot be read, or IBM's pool asks for
  more workers than it names. Check IBM's pool (`ibmcloud ks worker-pool get`), remove the workers no one wants by name
  if needed, then remove the annotation; CAPIBM then plans afresh.

To end a cycle that still waits for its new workers, set `spec.rollout.strategy.rollingUpdate.maxSurge: 0` (with
`maxUnavailable: 1`): the cycle gives its new workers back, and the in-place path then replaces the due workers one at
a time, each with a gap ([Capacity](./upgrades.md#capacity-during-a-rollout)). CAPIBM never makes that switch on its own.

### A pool removal or scale-down waits in WaitingForWorkloadCluster

CAPIBM drains Nodes through the workload cluster's API. If it cannot reach the workload cluster:

* when the cluster was reachable when the drain started (Nodes cordoned), the time limits still run out and then let
  the removal continue: `nodeDrainTimeoutSeconds` ends the drain, and `nodeVolumeDetachTimeoutSeconds`, which counts
  from the end of the drain as in Cluster API, ends the wait for the volumes;
* when CAPIBM **never reached** it for this removal, the removal holds before anything is cordoned (reason
  `WaitingForWorkloadCluster`: `Deleting=True` for a pool removal, `WorkerPoolReady=False` for a scale-down) and **a
  time limit alone does not end the wait**, because no drain has started. This fails safe on purpose.

The escape hatch is to set **both** exclusion annotations on the `IBMCloudManagedMachinePool`:

```console
kubectl annotate ibmcloudmanagedmachinepool <name> -n <namespace> \
  machine.cluster.x-k8s.io/exclude-node-draining="" \
  machine.cluster.x-k8s.io/exclude-wait-for-node-volume-detach=""
```

With both, a pool removal and a scale-down need no workload cluster access: CAPIBM cordons nothing, evicts nothing and
does not wait for volumes to detach, and calls IBM. The pods on those workers are not drained by CAPIBM; they stop with
the workers (IBM's own drain gives them about 60 seconds). A whole-Cluster deletion needs neither: it never drains.

The escape hatch does **not** cover a **worker replacement**. A replacement waits in `WaitingForWorkloadCluster`
(`WorkersUpToDate=False`) before its IBM call while CAPIBM cannot reach the workload cluster, with or without the
annotations, because it has to see its new Node become `Ready` before the next worker. If the workload cluster went
away after the drain had started, the drain and detach time limits still run out as above and let the replacement
call IBM; the replacement then waits in `WaitingForReplacement` until the workload cluster is reachable again. A
replacement that only the pool's `spec.rollout.after` asks for (under `Manual` that is every replacement) makes no IBM
call even then, because only the worker's Node says whether it is older than `spec.rollout.after`: it waits in
`WaitingForWorkloadCluster` (the message names `spec.rollout.after`) and goes on, or is given up, once CAPIBM reaches
the workload cluster again. A surge cycle (the default strategy) waits the same way: in `Surging` its new workers
cannot be read available, so it waits for them, also past the hour it otherwise gives them, and gives nothing back,
because an empty list of due workers then only means that no Node can be dated; its removal of due workers makes no
IBM call before the workload cluster is back (`WaitingForWorkloadCluster`: "... can read neither whether workers
\<ids\> are still due nor whether removing them keeps the available workers at or above ..."). Once a worker
the pool had is gone, its removal of its own new workers waits the same way (a worker it left out because IBM did not
take its removal, a zone it holds above the pool's size, or a give-back after `clusterctl move`): "... CAPIBM cannot
read whether removing worker \<id\>, the cycle's own, keeps the available workers at or above ...", because without
the Nodes every worker reads as unavailable and the removal as one that costs nothing. The cycle keeps the Cluster's
disruption token meanwhile, which holds no other pool back: none of them can drain without the workload cluster
either. After its resize back, the cycle's wait for the workers IBM re-creates ends after the hour as any
refill does (`SurgeRefillIncomplete`). Restore access to the
workload cluster (network, CBR rules, a valid kubeconfig Secret), or, if the pool can go, remove the whole pool with
the annotations above.

## A deletion is rejected

* "delete Cluster \<name\> instead; ...": the control plane or the `IBMCloudManagedCluster` was deleted on its own while
  its `Cluster` lives. Delete the `Cluster` instead ([Deleting a cluster](./deleting.md)).
* "leave this deletion to Cluster API: ...": the `Cluster` is being deleted, and its control plane still needs the
  `IBMCloudManagedCluster` to delete the IBM cluster. Nothing needs to be done: Cluster API deletes the
  `IBMCloudManagedCluster` once the control plane is gone. `kubectl delete -f` and GitOps prunes, which delete every
  object at once, report this for that one object.

## Pool objects stuck in Terminating

* The last pool: `WaitingForClusterMinimum`; add another pool or delete the Cluster
  ([GitOps](./gitops.md#protect-pool-objects-from-pruning)).
* `WaitingForInfrastructure`: the `IBMCloudManagedCluster` is gone while the IBM cluster exists; re-apply it with the
  same `spec.resourceGroup.id` (the IBM cluster's resource group, which CAPIBM sends with every lookup).
* `WaitingForControlPlane`: after a move, the control plane has not re-bound its IBM cluster yet; see the control
  plane's conditions.
* `DrainingNodes` for a long time: see `DrainBlocked` and the `Draining` condition.
* `IBMClusterNotVisible`: IBM answers 404 for the IBM cluster in the resource group CAPIBM sends, but the workload
  cluster answers (or answered after IBM's first 404, also while the deletion reported something else, and is not
  connected now, for example after a controller restart; the pool's `ibm-cluster-not-found-workload-answered-at`
  annotation records that), so CAPIBM does not count the pool as gone; it checks every 15 minutes. Check
  `spec.resourceGroup.id` of the `IBMCloudManagedCluster` that `Cluster.spec.infrastructureRef` names, and the account
  and IAM scope of the credentials; if the IBM cluster is gone, or to leave the IBM pool alone, remove the finalizer by
  hand.
* `IBMClusterNotVisible` with "... but lists the cluster in resource group \<other\> ...": the workload cluster has not
  answered for the whole grace period, but IBM's account-wide cluster listing shows the cluster alive in another
  resource group, so `Cluster.spec.infrastructureRef` most likely names an `IBMCloudManagedCluster` of another resource
  group than the cluster's. Point it back at the `IBMCloudManagedCluster` whose `spec.resourceGroup.id` is \<other\>,
  and CAPIBM removes the IBM pool; delete the cluster in IBM Cloud, and the finalizer goes once IBM no longer lists it
  alive; or remove the finalizer by hand to leave the IBM pool and its workers running. With "... but its listing of
  the account still shows the cluster ...", IBM's two answers disagree; CAPIBM checks again every minute.
* `WaitingForWorkloadCluster` with "IBM Cloud answered HTTP 404 ... since \<time\>": IBM does not find the IBM cluster,
  and the workload cluster is not connected yet; CAPIBM waits for the connection until 30 minutes after \<time\>, the
  first 404 since the deletion last reported another reason (the pool's `ibm-cluster-not-found-since` annotation; an
  `IBMAPIError` or `WaitingForInfrastructure` in between, and a pause of the Cluster or the pool, start the 30 minutes
  again, while time in which the controller was stopped counts), and then until the controller's
  own connection attempt has failed ("... this controller has not tried to connect to it since then ..." right after a
  restart), then counts the pool as gone with its cluster unless IBM's account-wide cluster listing shows the cluster
  alive (the item above).
