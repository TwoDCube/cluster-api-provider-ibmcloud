# Creating a cluster

This page assumes the [prerequisites](./prerequisites.md) are in place and the `ManagedKubernetes` gate is on.

## 1. Render and apply a flavor

Pick a flavor ([Topology and flavors](./topology.md)) and set its variables. All values below are placeholders:

```console
export IBMCLOUD_REGION=us-south
export IBMCLOUD_RESOURCE_GROUP_ID=<resource-group-id>
export IBMCLOUD_VPC_NAME=<vpc-name>
export IBMCLOUD_ZONE_1=us-south-1 IBMCLOUD_SUBNET_NAME_1=<subnet-in-us-south-1>
export IBMCLOUD_ZONE_2=us-south-2 IBMCLOUD_SUBNET_NAME_2=<subnet-in-us-south-2>
export IBMCLOUD_ZONE_3=us-south-3 IBMCLOUD_SUBNET_NAME_3=<subnet-in-us-south-3>
export IKS_VERSION=1.36

clusterctl generate cluster my-iks --flavor managed-iks --worker-machine-count 6 \
  --target-namespace default > my-iks.yaml
kubectl apply -f my-iks.yaml
```

Always pass `--worker-machine-count` (6 for the HA flavors, 2 for the single-zone flavors, or another multiple of
the zone count): without the flag or a `WORKER_MACHINE_COUNT` variable, `clusterctl generate cluster` sets
`WORKER_MACHINE_COUNT` to 0, so the template default does not apply and the control plane stops in
`InvalidConfiguration` ("MachinePool \<name\> spec.replicas=0 is not a positive multiple of the 3 zone(s) ...") before
any IBM call.

For ROKS use `--flavor managed-roks`, `ROKS_VERSION` (for example `4.21`) and `COS_INSTANCE=<name-of-your-cos-instance>`
in the resource group, or `COS_INSTANCE_REFERENCE=crn` with its CRN, or `COS_INSTANCE_REFERENCE=id` with its GUID
([The registry instance](#the-registry-instance)).

> **Working from the main branch?** Replace `--flavor managed-iks` with
> `--from ./templates/cluster-template-managed-iks.yaml` (see [Troubleshooting](../../user/troubleshooting.md)).

The API server returns an admission warning for the control plane, because the templates do not set
`spec.ibmCloudClusterName`:

```text
Warning: spec.ibmCloudClusterName is omitted: the IBM cluster will be named my-iks; IBM names are unique per account,
so other namespaces or management clusters using the same name will conflict; set spec.ibmCloudClusterName
(immutable) to choose a name
```

The cluster name you pass to `clusterctl generate cluster` then becomes the IBM cluster name, so it must follow
IBM's name rule: **at most 32 characters, starting with a letter** ([Naming the IBM cluster](#naming-the-ibm-cluster)).
A longer name, or one starting with a digit, is valid for Kubernetes but not for IBM: the API server rejects the
control plane ("spec.ibmCloudClusterName: Required value: without it the IBM cluster would be named after Cluster
...") and nothing is created at IBM. Either set `spec.ibmCloudClusterName` in the control plane of `my-iks.yaml` and
apply the file again, or delete the applied objects (`kubectl delete -f my-iks.yaml`) and generate the cluster again
with a shorter name.

## 2. What happens

1. The `IBMCloudManagedCluster` checks the resource group, the VPC, the subnet of every zone (it exists, is in the
   VPC and lies in that zone) and the security groups of `spec.securityGroups`, if any, before anything is billed, and
   sets `NetworkReady=True`. Nothing is created in your VPC.
2. The control plane finds the cluster's initial worker pool (the one pool with `spec.creation: WithCluster`, below),
   looks up the registry instance of `spec.imageRegistry.cos`, when it is set, and records it in
   `status.cosInstance` ([The registry instance](#the-registry-instance)), checks that IBM offers
   `spec.version`, records the create attempt in its status and sends one `createCluster` request, which carries the
   initial pool and the create-only settings: outbound traffic protection, security groups and, when they are set, the
   registry instance's CRN and the network plugin (below). Event `SuccessfulCreateIBMCluster`.
3. IBM provisions the control plane. The endpoint and the kubeconfig become available 16 to 25 minutes after the
   request; the control plane then sets `spec.controlPlaneEndpoint`, writes the `<cluster>-kubeconfig` Secret after
   verifying it, and sets `status.initialization.controlPlaneInitialized`. Cluster API copies the endpoint into the
   `Cluster`.
4. IBM provisions the initial workers. The IBM cluster state goes `deploying`, `deployed`, `pending`, `normal`; it
   reaches `normal` after about 25 minutes (IKS) or 33 minutes (ROKS).
5. The initial pool's `IBMCloudManagedMachinePool` finds its IBM pool by name, publishes the workers in
   `spec.providerIDList` and becomes ready. Every other pool of the Cluster is created once the control plane is
   initialized.

A `201` answer can carry IBM "non-critical errors" (for example `E49df`: images cannot be pulled from `icr.io`, usually a
missing Container Registry role). The cluster is still created: CAPIBM emits one Warning event `IBMCreateWarnings` per
item and lists the codes in `status.nonCriticalCreateErrorCodes` and in the `IBMClusterProvisioned` message.

Follow the progress with:

```console
kubectl get cluster,ibmcmc,ibmcmcp,machinepool,ibmcmmp -n default
kubectl describe ibmcmcp my-iks-control-plane -n default      # conditions and events
```

While the control plane provisions, Cluster API's MachinePool controller logs ClusterCache connection errors for the
cluster.
That is expected until the control plane is ready.

## 3. Use the cluster

```console
clusterctl get kubeconfig my-iks -n default > my-iks.kubeconfig
kubectl --kubeconfig my-iks.kubeconfig get nodes
```

The kubeconfig holds IBM's **admin client certificate**: it is cluster-admin and valid for two years. Read
[Kubeconfig and security](./kubeconfig-and-security.md) before you share it.

## The initial worker pool: `creation: WithCluster`

IBM creates every cluster together with exactly one worker pool. CAPIBM takes that pool from the one
`IBMCloudManagedMachinePool` of the Cluster that says so:

```yaml
apiVersion: infrastructure.cluster.x-k8s.io/v1alpha1
kind: IBMCloudManagedMachinePool
metadata:
  name: my-iks-default
spec:
  poolName: default          # becomes the IBM pool name; any valid name works
  creation: WithCluster      # the initial pool: IBM creates it together with the cluster
  flavor: cx2.2x4
  zones:
  - name: us-south-1
  - name: us-south-2
  - name: us-south-3
```

* **Exactly one** pool of the Cluster must carry `creation: WithCluster` before the IBM cluster is created. Other pools
  omit the field or say `AfterCluster` (the same thing); they are created once the control plane is initialized.
* Its `poolName` becomes the IBM pool name (IBM honours custom names), and its `MachinePool.spec.replicas` divided by
  its zone count becomes IBM's per-zone worker count.
* Its `operatingSystem`, when set, goes into IBM's create request too, so the cluster's first workers already run it;
  omitted, IBM picks its default for the version ([Worker pools](./worker-pools.md#the-worker-operating-system)). When
  IBM refuses the create, the `IBMClusterProvisioned` message names the pool's `spec.operatingSystem` among the settings
  IBM checks only at create.
* **None marked**: `IBMClusterProvisioned=False`, reason `WaitingForInitialWorkerPool`, message "No
  IBMCloudManagedMachinePool of Cluster \<name\> has spec.creation: WithCluster; mark exactly one pool, it is created
  together with the IBM cluster". Fix: set `creation: WithCluster` on one pool; the control plane reacts at once.
* **Not yet linked**: the same reason while Cluster API has not yet set the pool's owner reference to its `MachinePool`;
  it clears by itself.
* **Several marked**: `IBMClusterProvisioned=False`, reason `InvalidConfiguration`, message
  "IBMCloudManagedMachinePools \<a\>, \<b\> of Cluster \<name\> all have spec.creation: WithCluster; IBM creates the
  cluster with one initial pool, so keep exactly one of them WithCluster and set spec.creation: AfterCluster on the
  others (or omit it)". Fix: remove the marker from all but one.
* In all three cases CAPIBM makes no IBM call.
* The marker is read **only until the IBM cluster exists**. Adding, moving or removing it later changes nothing (a
  second marked pool after the create is not an error), and it never decides which IBM pool an object manages: every
  pool, the initial one included, is found by `spec.poolName` only. The field is mutable.
* The initial pool must satisfy the create rules: replicas a multiple of its zone count, at least 1 worker per zone,
  **2 workers in total on ROKS** (an OpenShift minimum, not 2 per zone), and its zones must be zones of the
  `IBMCloudManagedCluster`. For ROKS, give it every
  zone the cluster will ever use ([Topology](./topology.md#zones-are-chosen-at-create-time)).
* After the create it is an ordinary pool. It can be deleted once other pools hold the cluster minimum.

## Naming the IBM cluster

`spec.ibmCloudClusterName` is the IBM cluster name; omitted, it is the `Cluster`'s `metadata.name`. IBM cluster names
are unique per **account**, across regions, while Cluster API names are unique per namespace, hence the admission
warning. On management clusters with several namespaces, use a convention such as `<namespace>-<name>`. Keep the first
24 characters unique: re-creating the same prefix five times in seven days hits the Let's Encrypt limit for the Ingress
subdomain. The field is immutable and cannot be added or removed after creation.

IBM's name rule, which IBM's API enforces when it creates the cluster:

* 1 to **32** characters;
* the first character is a letter (`a-z`, `A-Z`);
* the others are letters, digits, `-`, `_` and `.`.

IBM refuses any other name (HTTP 400, IBM code `E0125`), and older IBM documentation that allows 35 characters is out
of date. CAPIBM checks the rule before it calls IBM, at three points:

* The CRD rejects a `spec.ibmCloudClusterName` that breaks the rule.
* When `spec.ibmCloudClusterName` is omitted, the admission webhook checks the `Cluster`'s name and rejects the control
  plane if it breaks the rule. Kubernetes allows `Cluster` names of up to 63 characters that may start with a digit,
  so a name such as `team-a-production-iks-eu-de-cluster-01` (38 characters) or `1st-cluster` is rejected.
* If the webhook cannot tell the `Cluster` yet (a control plane created before its `Cluster`, with neither a cluster
  label nor an owner reference), the control plane stops with `InvalidConfiguration` before any IBM call
  ([Troubleshooting](./troubleshooting.md#invalidconfiguration-for-other-reasons)).

If an IBM cluster with the name already exists and CAPIBM cannot prove it created it for this Cluster, the control
plane stops with `ClusterNameConflict` and creates nothing ([Troubleshooting](./troubleshooting.md#clusternameconflict)).

## Versions

`spec.version` is the IBM product **minor**, `MAJOR.MINOR` only: `"1.36"` for IKS, `"4.21"` for ROKS. IBM
deploys the newest patch of that minor (for example `1.36.5_1537` or `4.21.35_1537_openshift`) and applies later control
plane patches by itself. A patch version, a `v` prefix or an `_openshift` suffix is rejected. If IBM does not offer the
minor, the condition says so (`VersionNotAvailable`, listing the offered minors). It is Cluster API's `spec.version`,
deliberately not a Kubernetes `vX.Y.Z` ([why](./upgrades.md#why-specversion-holds-ibms-minor)); see
[Upgrades](./upgrades.md).

## Pod and service networks

The templates omit `Cluster.spec.clusterNetwork`, and IBM then picks free ranges. To choose them, set the first CIDR
block of `clusterNetwork.pods` and `clusterNetwork.services` (one block each, IPv4) before the cluster is created; they
cannot change later. CAPIBM checks IBM's documented rules before it sends anything:

* pods at least `/23`, services at least `/24`;
* both inside `172.17.0.0/16`, `172.21.0.0` to `172.31.255.255`, `198.18.0.0/15`, or the 192.168 range of the
  distribution (IKS `192.168.0.0/16`, OpenShift `192.168.0.0` to `192.168.254.255`);
* no overlap with each other, and the pod range no overlap with the cluster's subnets;
* pods may use the size-only form `0.0.0.0/X` (13 ≤ X ≤ 23), which IBM fills with a free range.

Custom ranges cannot be shared between clusters, so a fixed range in a template makes the second cluster from it fail.

## Outbound traffic protection

IBM blocks the public outbound traffic of the workers of new VPC clusters (IKS 1.30 and later, ROKS 4.15 and later):
with this **outbound traffic protection** the workers reach IBM's own services (IBM Cloud Container Registry, Cloud
Object Storage, IAM and the Kubernetes Service API) through private endpoints, but no public registry and no other
public destination, whatever public gateway their subnets have. `spec.outboundTrafficProtection` of the
`IBMCloudManagedControlPlane` chooses it:

```yaml
spec:
  outboundTrafficProtection: Disabled   # Enabled or Disabled; omitted: IBM's default, never changed by CAPIBM
```

* `Enabled` is IBM's default. Workloads that pull images from `registry.k8s.io`,
  Docker Hub or `quay.io`, or that call public services, need the images mirrored to IBM Cloud Container Registry, or
  security groups that allow the traffic ([Cluster security groups](#cluster-security-groups)), or `Disabled`. On ROKS,
  OperatorHub needs public egress too.
* `Disabled` lets the workers reach public destinations through the public gateways of their subnets; without a public
  gateway they still reach none ([Prerequisites](./prerequisites.md#vpc-and-other-ibm-resources)).
* Omitted: CAPIBM creates the cluster with IBM's default (`Enabled`) and afterwards **never changes** the protection;
  it only reports what IBM applies (`NotManaged`). A control plane without the field never cuts or opens the egress of a
  running cluster, whether it was written before CAPIBM managed the protection, binds an existing cluster
  ([Recovering ownership](./clusterctl-move.md#recovering-ownership)) or comes back from a backup.

The templates set it from `OUTBOUND_TRAFFIC_PROTECTION` (default `Enabled`). CAPIBM sends the value with the create
request, so a cluster created `Disabled` never blocks its workers. The field is **mutable**, and a set value is
enforced: whenever IBM reports the other value (the field changed, someone changed the cluster outside CAPIBM, or the
control plane bound an existing cluster), CAPIBM changes the IBM cluster with IBM's outbound traffic protection
operation, the API form of `ibmcloud ks vpc outbound-traffic-protection enable|disable`, once IBM reports the cluster
`normal` (or `warning`) with its control plane deployed, no control plane update pending and no step of a CA rotation
running. IBM applied a change within about 25 seconds on IBM Cloud. Enabling it cuts the public traffic of running
workloads at once; the admission webhook returns a warning when an update makes CAPIBM change the cluster (it compares
with the value IBM reports when the field was omitted before). While the field is set, a change made with the `ibmcloud`
CLI is changed back, so do not use the CLI for it; remove the field first if the CLI must decide.

`status.outboundTrafficProtection` shows what IBM reports (`Enabled` or `Disabled`; also the `Outbound` column of
`kubectl get ibmcmcp -o wide`), and the `OutboundTrafficProtectionUpToDate` condition says whether it matches the spec:
`True` with `UpToDate`, or with `NotManaged` while the field is omitted; `False` with `Changing` while CAPIBM waits for
IBM to apply a request, `WaitingForCluster` while IBM's state holds the change or IBM answered a request as busy (HTTP
409, or its codes for a CA rotation step or a control plane that is not deployed; CAPIBM asks again after 1, 2, 4, 8 and
then 15 minutes), `ChangeRefused` or `PermissionDenied` when IBM refused it (CAPIBM asks again an hour later); `Unknown`
with `NotReported` when IBM does not report the protection for the cluster, as for a cluster created before IBM
introduced it, which CAPIBM then neither confirms nor changes. CAPIBM never sends a request twice in a row without
reading the cluster between: after a request whose answer was lost it reads the cluster every minute and asks again
only after 1, 2, 4, 8 and then 15 minutes, and after an accepted one only when IBM still reports the old value 15
minutes later ([Troubleshooting](./troubleshooting.md#outboundtrafficprotectionuptodate-is-not-true)).

## Cluster security groups

IBM applies its own security group `kube-<clusterID>` to every worker. Up to four more security groups of the cluster's
VPC can be applied next to it, for example to allow the workers outbound traffic to chosen destinations while outbound
traffic protection stays on. List them in `spec.securityGroups` of the `IBMCloudManagedCluster`, each by `id` or by
`name` (names are looked up inside the VPC; a name that matches more than one group is rejected, so give the ID):

```yaml
apiVersion: infrastructure.cluster.x-k8s.io/v1alpha1
kind: IBMCloudManagedCluster
spec:
  securityGroups:
  - name: allow-registry
  - id: r006-00000000-0000-0000-0000-000000000000
```

IBM applies cluster security groups only when it creates the cluster and cannot change them afterwards, so the list
is immutable, and it cannot be added or removed after the `IBMCloudManagedCluster` is created (the rules inside the
groups can change at any time). IBM applies at most five security groups to a worker, `kube-<clusterID>` included,
hence four. The `IBMCloudManagedCluster` resolves the groups into `status.securityGroups` and checks that they exist in
its VPC (`NetworkReady` names a missing, ambiguous or foreign group), and the control plane sends their IDs with the
create request; it waits while they are not resolved. Once every group resolved, `status.securityGroups` stays: a group
renamed, deleted or moved later only adds a note to the `NetworkReady` message, which stays `True`, because the
cluster keeps the groups IBM applied at create and the list cannot change. CAPIBM never creates, changes or deletes a
security group.
Security groups for single pools are not supported.

## Container network plugin

`spec.networkPlugin` asks IBM for a container network plugin by IBM's name for it. Which plugins IBM offers, and for
which distribution, version and workers, is IBM's to decide, and CAPIBM does not check it: it sends the value whenever
it is set, for either distribution, and IBM's answer to the create decides. Today IBM runs Calico by default, and
documents OVN-Kubernetes (`OVNKubernetes`) for Red Hat OpenShift on IBM Cloud clusters on VPC from OpenShift 4.20 on,
with RHCOS workers (IBM's default operating system on ROKS):

```yaml
spec:
  networkPlugin: OVNKubernetes   # IBM's name: Calico or OVNKubernetes today; omitted means IBM's default (Calico today)
```

The API server checks only the form of the value, the form of IBM's names: a letter, then letters and digits, at
most 32 characters (so `OVN-Kubernetes`, the spelling with a dash, is refused). A plugin IBM adds later needs no change
of CAPIBM. IBM sets the plugin only when it creates the cluster, so the field is immutable, and it cannot be added or
removed after creation; omitted is not the same as `Calico`, because IBM chooses then.

What IBM does with a plugin it does not document for the cluster, for example OVN-Kubernetes on an IKS cluster,
before OpenShift 4.20 or with workers that are not RHCOS, is **not verified**: IBM may refuse the create or ignore the
value. A refusal shows on `IBMClusterProvisioned`, `False` with `InvalidConfiguration` and IBM's code; its message
names `spec.networkPlugin` among the settings IBM checks only at create (for `OVNKubernetes` with what IBM documents
for it and the initial pool's `spec.operatingSystem` as the field that chooses the workers' operating system), and the
`IBMCreateRefused` event carries IBM's description. A value IBM ignored shows in `status.networkPlugin`, which reports
the plugin IBM runs; CAPIBM does not compare it with `spec.networkPlugin`, so check it after the create. On ROKS with
OVN-Kubernetes, omit `spec.operatingSystem` of the initial pool (IBM's default on ROKS is RHCOS) or set it to
`RHCOS`. The plugin cannot change after the create, so a cluster that needs another one is a new Cluster.

With OVN-Kubernetes, whatever the distribution, no subnet of the VPC may overlap 100.64.0.0/16, 100.88.0.0/16 or
169.254.64.0/18, which OVN-Kubernetes uses on IBM Cloud, or pod networking fails. This is the one check CAPIBM makes,
because it is about your subnets, not about IBM's offer: CAPIBM refuses to create the cluster when a zone subnet of the
`IBMCloudManagedCluster` overlaps them (`InvalidConfiguration`; neither the subnet of a zone nor `spec.networkPlugin`
can change, so the fix is a new Cluster with other subnets or another plugin), and it refuses to create a worker pool
in a zone added later whose subnet overlaps them (`WorkerPoolReady` `False` with `SubnetOverlapsNetworkPlugin`), so
choose the subnet of every zone you add with that in mind. The check takes `OVNKubernetes` in any case (for example
`ovnkubernetes`), because the API server admits such a spelling and whether IBM accepts it is not verified. `status.networkPlugin` shows the plugin IBM reports. See IBM's
[Selecting a container network interface](https://cloud.ibm.com/docs/openshift?topic=openshift-cni).

## The registry instance

`spec.imageRegistry.cos` names a standard Cloud Object Storage instance for the cluster's internal image registry,
in which IBM creates the registry's bucket. Which distribution needs, accepts or ignores it is IBM's to decide, and
CAPIBM does not check it: it resolves the reference and sends the instance's CRN whenever the field is set, for either
distribution. Today IBM keeps the internal image registry of an OpenShift cluster on VPC in such a bucket, and refuses
a ROKS create without an instance (`IBMClusterProvisioned` `False` with `InvalidConfiguration`, IBM code `E7278`), so
the ROKS templates always set it; the IKS templates do not. `spec.imageRegistry` cannot be added after the control
plane is created, so after that refusal, which creates nothing, the message asks for a new Cluster whose control plane
sets `spec.imageRegistry.cos`.
CAPIBM never creates, changes or deletes the instance. Like the VPC of the `IBMCloudManagedCluster`, the reference has
a `type`, today only `Reference`, and names the instance by exactly one of:

* `name`: the instance's name in the IBM cluster's resource group (`spec.resourceGroup` of the
  `IBMCloudManagedCluster`). IBM keeps instance names unique neither in an account nor in a resource group, so a name
  that several Cloud Object Storage instances of the resource group have is refused (`COSInstanceNameAmbiguous`, whose
  message lists their CRNs); use `crn` or `id` then. Only active and provisioning instances are found by name.
* `crn`: the instance CRN, `crn:v1:bluemix:public:cloud-object-storage:global:a/<account ID>:<GUID>::`, which
  `ibmcloud resource service-instance <name>` shows as `ID`. A bucket CRN or the CRN of another service is refused when
  the control plane is created.
* `id`: the instance GUID, which `ibmcloud resource service-instance <name>` shows as `GUID`.

An instance of another resource group is referenced by `crn` or `id`. The templates set the reference from
`COS_INSTANCE` and `COS_INSTANCE_REFERENCE` (`name` when omitted):

```yaml
spec:
  imageRegistry:
    cos:
      type: Reference
      reference:
        name: team-registry          # or crn: ..., or id: ...
```

CAPIBM looks the reference up through the IBM Cloud Resource Controller when it is about to create the cluster, before
it builds the create request: it checks that the reference names one Cloud Object Storage instance that is `active`,
records it in `status.cosInstance` (CRN, GUID and name) and sends its CRN to IBM. The lookup only reads, and needs the
Viewer platform role on the instance, which the Administrator platform role that IBM documents for its registry
includes ([IAM permissions](./prerequisites.md#iam-permissions)). When the reference does not resolve, `IBMClusterProvisioned`
is `False`, `status.cosInstance` is cleared, and nothing is created:

| Reason | When | CAPIBM checks again |
|---|---|---|
| `COSInstanceNotFound` | no instance has the CRN or GUID, or no active or provisioning instance of the resource group has the name, or the credentials cannot see it | every 15 minutes |
| `COSInstanceNameAmbiguous` | several instances of the resource group have the name | every 15 minutes |
| `COSInstanceWrongService` | the CRN or GUID names an instance of another service | every 15 minutes |
| `COSInstanceNotActive` | the instance is `provisioning` or `pre_provisioning` (waited for; IBM lists a new instance as `pre_provisioning` for seconds, observed on IBM Cloud), or in another state than `active`, for example `inactive`, `pending_reclamation` (a deleted instance, which `ibmcloud resource reclamation-restore` restores during IBM's reclamation period) or `removed` (a deleted instance IBM reclaimed, which nothing restores: reference another one) | every minute while it provisions, else every 15 minutes |
| `PermissionDenied` | IBM answered 403: the credentials need the Viewer role on the instance (`status.cosInstance` is kept) | every 15 minutes |

`imageRegistry` is immutable, and it cannot be added or removed after creation, because IBM attaches the instance only
when it creates the cluster: fix the instance in
IBM Cloud (create, rename or restore it, or grant the role), or delete the control plane and its Cluster, which is safe
while no create was sent, and create them with another reference. Once the cluster exists CAPIBM never looks the
reference up again, so renaming the instance later changes nothing in CAPIBM; IBM's registry needs the instance for the
life of the cluster. `status.cosInstance` stays empty for a control plane that bound an existing cluster and after
`clusterctl move`.

## Private-only clusters

`spec.endpoints.publicServiceEndpoint: Disabled` creates a cluster without a public control plane endpoint. The
management cluster must then reach the private control plane URL (VPN, Direct Link, Transit Gateway, or running inside
IBM Cloud; [Prerequisites](./prerequisites.md#network)). The setting is immutable. IBM can switch the public service
endpoint of a VPC cluster off and on after creation, but only together with a refresh of the control plane: observed on
IBM Cloud 2026-11-29 (IKS), IBM took each switch at once as a flag only, and the endpoint changed with the next refresh,
about 17 to 20 minutes, after which IBM's `masterURL` named the other endpoint (the public one stopped answering after
the disable); the workers needed no update. With the `Default` management endpoint that URL is the endpoint Cluster API
copied into the Cluster once, so CAPIBM does not make that switch.

Verified on IBM Cloud: a private-only IKS cluster created, managed and deleted by CAPIBM running on an IKS management
cluster in another zone and subnet of the same VPC. IBM's `masterURL` named the private service endpoint with its port,
and the management cluster reached it without any security group rule added for it.

Observed on IBM Cloud for a private-only ROKS 4.22 cluster, from a pod of another cluster in the same VPC: IBM's
`masterURL` is a private host of its own (`c<NNN>-e.private.<region>.containers.cloud.ibm.com`, with the port of the
private service endpoint), not the private service endpoint, and it serves a publicly trusted certificate, as the
public ROKS control plane does; IBM's admin certificate passed CAPIBM's cluster-admin access review there. With the
default management endpoint CAPIBM uses that URL and that trust for every ROKS cluster, so a private-only ROKS cluster
needs no setting beyond `publicServiceEndpoint: Disabled`, and CAPIBM's trust defaults apply unchanged. CAPIBM managing
a private-only OpenShift cluster end to end, and management clusters that reach the private URL from outside the VPC,
are **not verified** yet.

By default CAPIBM manages the cluster through IBM's control plane URL. To manage it through the private service endpoint
or the cluster's virtual private endpoint (VPE) instead, for example from a management cluster in the same VPC that
should not depend on the private control plane URL, set `spec.endpoints.management` to `Private` or
`VirtualPrivateEndpoint` at creation; it is immutable. Both can be set on clusters with and without a public endpoint,
but CAPIBM managing a cluster through them is **not verified** yet. See
[The management endpoint](./kubeconfig-and-security.md#the-management-endpoint) for what each needs from the
management cluster's network, which certificate it serves, and what is verified.

## ROKS specifics

* `spec.imageRegistry.cos` is immutable, and IBM refuses a ROKS cluster on VPC without it today (`E7278`): a reference
  by name, CRN or GUID ([The registry instance](#the-registry-instance)). The CAPIBM service ID needs the Cloud
  Object Storage Administrator platform role on the instance, the role IBM documents for the registry
  ([IAM permissions](./prerequisites.md#iam-permissions)).
* Worker flavors need at least 4 vCPU and 16 GB memory (for example `bx2.4x16`; some regions offer only newer flavor
  families, Montreal for example `bxf.4x16`).
* `entitlement: OCPEntitled` on a pool marks it as covered by an existing OpenShift entitlement (Cloud Pak); it is
  immutable. IBM offers it for OpenShift pools today; CAPIBM sends it whenever it is set and leaves the decision to IBM.
* OperatorHub and public registries need public egress: a public gateway on the subnets and
  `spec.outboundTrafficProtection: Disabled` ([Outbound traffic protection](#outbound-traffic-protection)). Without a
  public gateway, IBM reports the ingress as `critical`, which CAPIBM ignores.
* The container network plugin is Calico unless `spec.networkPlugin` asks IBM for another one, such as OVN-Kubernetes,
  which IBM offers today from OpenShift 4.20 on ([Container network plugin](#container-network-plugin)).
* A pool without `spec.operatingSystem` gets IBM's default worker operating system (RHCOS on ROKS 4.21, Ubuntu 24 on IKS
  1.36); [Worker pools](./worker-pools.md#the-worker-operating-system) explains how to choose or change it, and why RHEL
  is not the way forward on OpenShift.
* OpenShift 4.22 serves the control plane on port 443 through `<cluster>.api.<region-domain>` and related host names. A
  new 4.22 cluster in eu-de still had a NodePort `masterURL` (November 2026), but in the regions IBM names for the
  change (Montreal, Chennai and Mumbai in November 2026) the control plane URL moves to 443 when a 4.21 control plane is
  updated. CAPIBM follows the control plane URL
  ([Upgrades](./upgrades.md#when-the-update-moves-the-control-plane-to-port-443-openshift-422)); the management cluster
  must be allowed to reach port 443 of the new host names.
* In Montreal (November 2026) the control plane URL of a new 4.21 cluster already named the cluster's own host
  (`<cluster>.api.<region-domain>`, on a NodePort), and IBM made that name resolvable only about 6 minutes after it
  reported the control plane ready, so a new cluster's `KubeconfigReady` can be `False` with `EndpointUnreachable` for
  its first minutes; CAPIBM tries again every 5 minutes. Chennai and Mumbai were not tested.
