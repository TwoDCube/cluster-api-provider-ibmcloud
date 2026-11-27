# Upgrades and update policy

IBM manages versions differently from self-managed Kubernetes:

* You choose the **minor** of the control plane (`spec.version`). IBM always deploys the newest patch of it and
  applies later **control plane patches** on its own schedule; CAPIBM never requests them and only reports them.
* **Workers** are linked to the control plane only by the minor. Both kinds of worker update, the **control plane's
  minor** for a worker that runs an older one and newer **fix packs** (IBM worker patch levels, independent of control
  plane patches), follow the pool's update policy: `Manual` (the default) only reports them until you ask with
  `spec.rollout.after`, `Automatic` rolls them. Workers that IBM adds to a pool (a scale-up) always come on the control
  plane's minor.
* Every worker update is an IBM **replace**: the worker is deleted and a new one is provisioned. CAPIBM drains each
  worker first and replaces one worker at a time per Cluster.

## Upgrading the control plane minor

Raise `spec.version` by exactly **one** minor:

```console
kubectl patch ibmcmcp my-iks-control-plane -n default --type merge -p '{"spec":{"version":"1.37"}}'
```

For ROKS, for example `"4.22"`. The admission webhook rejects a value below the
running minor or more than one minor above it, when the field changes; the controller checks again, because the control
plane can move after admission. A minor can never go down: IBM cannot roll a control plane back.

CAPIBM then:

1. checks that the cluster is in a state that allows the update: no CA rotation before `rotation_complete`
   (`BlockedByCARotation`, [CA rotation](./kubeconfig-and-security.md#ca-rotation)), a cluster state and control plane
   state that allow it (`BlockedByClusterState`; IBM's `unsupported`, `scaled_down` and `update_canceled` states do
   allow it, IBM takes no update while it deploys the control plane; while it refreshes the control plane the request
   waits as `UpgradePending`, or as `BlockedByCARotation` during a CA rotation, until CAPIBM has driven the rotation to
   its end; and IBM's control plane health never blocks it, because a health other than `normal` does not mean that the
   control plane is unusable), IBM offers the minor (`VersionNotAvailable`), and no worker is too far behind
   (`BlockedByWorkerSkew`: workers may lag the target by at most 2 minors on IKS and 1 on ROKS; CAPIBM never forces; the
   message names each pool that holds such workers and what brings them onto the control plane's minor,
   [below](#worker-skew-and-the-manual-policy));
2. records the request in `status.versionUpdateRequest` and sets `VersionUpToDate=False` (`UpgradePending`) and
   `RollingOut=True` (`VersionUpdateInProgress`) **before** it calls IBM, so a request whose answer is lost is sent
   again only after a 5-minute grace, never on every poll; once IBM takes the request (it answers, or shows the update
   pending), `status.versionUpdateRequest.acceptedTime` records that; a request IBM refuses because a CA rotation has
   started or IBM refreshes the control plane (`E27fd`, `Ef9cc`) took nothing: CAPIBM reports it (`BlockedByCARotation`,
   `BlockedByClusterState`), sends nothing for a minute, and then requests again as the same attempt, unless IBM's state
   shows the hold by then; once it does, CAPIBM drops its record and requests the update as a first attempt when the
   state has passed;
3. sends one `updateMaster` request and waits while IBM updates the control plane (30 to 60 minutes). IBM keeps the
   control plane serving meanwhile (observed for every update CAPIBM ran: the API server answered throughout), so CAPIBM
   keeps probing the kubeconfig Secret and `Available` follows the probe, with a message that names IBM's masterState
   and masterStatus; CAPIBM fetches no new kubeconfig and does not move the endpoint during the update unless the stored
   kubeconfig fails, and does both, if IBM changed anything, in the first reconcile after the update;
4. sets `VersionUpToDate=True` (`UpToDate`) once the control plane runs the new minor. The workers of `Automatic` pools
   then follow; `Manual` pools report `MinorUpdateAvailable` until you set `spec.rollout.after`
   ([below](#workers-and-the-control-plane-minor)).

`VersionUpToDate` is `True` whenever the control plane runs the requested minor, whatever patch IBM chose. When IBM's
end of support for the minor is less than 45 days away, the message mentions it; once IBM marks the version
`unsupported` the message says "IBM no longer supports \<minor\>: upgrade one minor at a time, starting with
spec.version \<next-minor\>". Minors reach their end
of service on IBM's schedule (in November 2026 IBM listed 2027-01-20 for IKS 1.34), so plan regular upgrades; on an
`unsupported` cluster CAPIBM sends no worker operation at all until the control plane is upgraded (worker operations are
not safe on an unsupported version, and IBM adds and replaces no workers on it).

### Seeing that a newer minor is available

`status.controlPlaneVersion.available` lists the minors newer than the control plane's that IBM offers for the cluster's
distribution, in ascending order, for example `["1.37", "1.38"]` for an IKS control plane on 1.36 or `["4.22"]` for a
ROKS control plane on 4.21. `kubectl get ibmcmcp -o wide` shows it in the `Upgrades` column. While the list is not
empty, the `True` message of `VersionUpToDate` ends with a note, for example:

```text
the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself; update available: IBM offers 1.37, 1.38; raise spec.version to update
```

This is information only. The control plane stays up to date (`VersionUpToDate=True`), because it runs the minor you
asked for, and CAPIBM updates nothing until you raise `spec.version`, one minor at a time as above.

* CAPIBM reads IBM's list of offered versions at most once an hour per set of credentials and region, so a minor that
  IBM starts to offer shows up within about an hour.
* If IBM cannot be asked, the list keeps its last value (without a minor the control plane has reached since), and
  CAPIBM asks again a few minutes later, after a 429 not before IBM's `Retry-After`.
* Control plane patches are not listed: IBM applies them itself, and `RollingOut=True` (`VersionUpdateInProgress`, "IBM
  is applying control plane patch \<version\>") shows one in progress. A control plane patch that IBM offers but has not
  applied yet is not reported.

### When IBM does not take the update

* **A failed update is never requested again.** Only IBM can repair a control plane whose update failed, so while the
  control plane is below `spec.version` CAPIBM reports `UpgradeFailed` (terminal) and sends no further `updateMaster`
  for that version:
  * when IBM reports the failure (cluster state or control plane state `update_failed`, or control plane state
    `deploy_failed`): "IBM reports that the control plane update to \<new\> of IBM cluster \<id\> failed (cluster state
    update_failed); the control plane runs \<old\>. Only IBM can repair it: IBM is notified, and if it persists for more
    than a day, open an IBM support case for cluster \<id\>. ...". Without a request of CAPIBM's on record the message
    names "a control plane update" (or "a deployment of the control plane" for `deploy_failed`) instead;
  * when IBM took the update and the control plane is back on the old minor with no update in progress, which is how IBM
    documents a failed update: "IBM took the control plane update to \<new\> of IBM cluster \<id\> at \<time\>, but the
    control plane still runs \<old\> and IBM shows no update in progress: the update failed at IBM, ... open an IBM
    support case for cluster \<id\>. CAPIBM does not request this update again; to request it once IBM has repaired the
    control plane, set spec.version to \<old\> and, once VersionUpToDate is True, back to \<new\>". IBM took the update
    when it answered the request, or showed it pending with a target on the requested minor; an update IBM runs for
    another reason (a patch of the old minor) is never taken for it.

  Open the support case with the cluster ID; once IBM has repaired the control plane, either the control plane is on the
  new minor (the condition turns `True` by itself) or you request the update again by setting `spec.version` back to the
  control plane's minor and then raising it. When IBM reports such a failure while the control plane already runs
  `spec.version` (a failed patch IBM applied, for example), `VersionUpToDate` stays `True`, because the control plane
  runs the minor you asked for, and its message adds "IBM reports a failed control plane update or deployment (\<field\>
  \<state\>), which only IBM can repair: ...", with the same advice.
* **A canceled update needs your fix first.** IBM cancels a control plane update when the cluster is not healthy enough
  for it (state `update_canceled`): badly behaving admission webhooks, and on ROKS also ClusterOperators with
  `Upgradeable=False`. The reason is `UpgradeCanceled`: "IBM canceled the control plane update to \<new\> of IBM cluster
  \<id\> (cluster state update_canceled), because the cluster was not healthy enough for it; ... Fix what blocks the
  update first: admission webhooks of the cluster that fail or time out, or ClusterOperators with Upgradeable=False (oc
  get clusteroperators). CAPIBM requests the update again at \<time\>". CAPIBM sends the update again one hour after
  the canceled request, and every hour after that while IBM cancels it, never in a tight loop, also while IBM still
  shows the canceled version as pending; fix the webhooks or the ClusterOperators and the next attempt goes through
  without a spec change.
* A request IBM never took (the call failed in transit, or its answer was lost and IBM shows no update) is sent again
  after a 5-minute grace: IBM shows an update it took at once.
* If IBM refuses the request with HTTP 403, the reason is `PermissionDenied`. The message names the missing Kubernetes
  Service role, the credentials ("the CAPIBM controller identity") and the time of the next attempt, one hour after the
  refused request.
* Before the request, CAPIBM lists the versions IBM offers in the region and the workers of the cluster. If IBM refuses
  one of these listings, CAPIBM sends no request, and `VersionUpToDate=False` names the listing:
  * HTTP 403, reason `PermissionDenied`: "IBM Cloud Kubernetes Service refused listing the workers of IBM cluster \<id\>
    with HTTP 403 (IBM code \<c\>), so the control plane update to \<minor\> waits: the credentials of the CAPIBM
    controller identity need ...". Grant those credentials the Administrator platform role and the Manager service role
    of Kubernetes Service on the cluster's resource group ([IAM permissions](./prerequisites.md#iam-permissions)).
  * HTTP 400 or 404, reason `IBMAPIError`, with IBM's code. Look the code up together with IBM's description and
    incident ID in the controller log; if it points to no fix on your side, open an IBM support case with them.

  Unlike a refused `updateMaster`, a refused listing is tried again at every poll of the control plane (about every
  5 minutes), so a granted role takes effect within minutes. After a 401, a 429 or a 5xx answer CAPIBM rebuilds the
  credentials, waits for IBM's `Retry-After`, or retries with a backoff. Once the listings succeed, the
  update continues. A refused `updateMaster` that the condition showed before the listing failed is not shown again,
  and the update may be requested once before its resend time; IBM refuses it again while the role is still missing.
* If IBM reports a control plane version that CAPIBM cannot parse, `VersionUpToDate` is `Unknown` with the reason
  `UnparsableVersion`, and the message quotes the value: "IBM reports control plane version "\<value\>" for IBM cluster
  \<id\>, which CAPIBM cannot parse, ...". CAPIBM cannot tell which minor the control plane runs, so it requests no
  control plane update and leaves `RollingOut` as it is; the cluster itself is not affected. CAPIBM looks again at every
  poll and continues as soon as IBM reports a version it can parse. If the condition stays, IBM uses a version format
  that CAPIBM does not know yet, and until a CAPIBM release parses it, the control plane minor of this cluster cannot be
  updated through CAPIBM.

<aside class="note warning">

<h1>Accepted limitation: a granted role takes effect at the next attempt</h1>

After an `updateMaster` 403 (`VersionUpToDate=False`, reason `PermissionDenied`), CAPIBM sends no new request
until the time named in the condition message, one hour after the refused request. A role granted in the meantime
therefore takes effect at that time, without a spec change. There is **no manual trigger** to retry earlier.

</aside>

### When the update moves the control plane to port 443 (OpenShift 4.22)

IBM never gives a control plane URL to another cluster, but it can change a cluster's own. From OpenShift 4.22, in the
regions IBM names for it (in November 2026: Montreal `ca-mon`, Chennai `in-che` and Mumbai `in-mum`), the control plane
is served on port 443 through `<cluster>.api.<region-domain>` and related hostnames instead of a NodePort (30000 to
32767), so the control plane URL changes when a ROKS control plane goes from 4.21 to 4.22. See IBM's
[OpenShift 4.22 version information](https://cloud.ibm.com/docs/openshift?topic=openshift-cs_versions_422) and its
[notice on port-443 hostnames](https://cloud.ibm.com/docs/openshift?topic=openshift-notice-cp-port-443).

What such an update looked like on IBM Cloud (Montreal, November 2026, OpenShift 4.21 to 4.22):

* The control plane URL already used the cluster's own `<cluster>.api.<region-domain>` host on 4.21, on a NodePort. The
  update kept the host and changed the port to `:443`. The private service endpoint URL changed host and port
  (`<cluster>.private.<region-domain>` to `<cluster>.api.private.<region-domain>:443`). The admin certificate and the
  server certificate (publicly trusted) did not change.
* IBM reported the new URL in the same answer that ended the control plane update, about 40 minutes after the request;
  nothing announced it earlier.
* The new public address answered only about 3 minutes later, when IBM pointed the host name at a front end that serves
  port 443 only. From that moment the old address stopped answering: there was no time in which both worked. The new
  private address answered after about 7 minutes; the old private one kept answering.

**Before you raise `spec.version` to `"4.22"`** in such a region, allow outbound TCP 443 from the management cluster to
the cluster's new hostnames (firewalls, egress allowlists, proxies; IBM's page explains that the public endpoint's DNS
names now resolve to Akamai addresses, which matters for IP-based allowlists: the host name moved to other addresses at
the switch). A management cluster that cannot reach the new address loses the cluster within minutes of the update,
because the old public address stops answering. The workers' own traffic to the control plane moves to 443 as well;
CAPIBM creates nothing in your VPC, so check its security groups and network ACLs yourself.

What CAPIBM does when IBM reports the new control plane URL:

* `IBMCloudManagedControlPlane.spec.controlPlaneEndpoint` follows it in the same reconcile (a URL without a port means
  443), and the Normal event `ControlPlaneEndpointChanged` names the old and the new address.
* The `<cluster>-kubeconfig` Secret follows once a kubeconfig for the new address passes the check (verify before
  write). Cluster API's ClusterCache reconnects through the new Secret once its connection on the old address fails.
  Until then the Secret keeps the old address, and CAPIBM records when it first saw the move (the
  `server-change-seen-at` annotation on the Secret).
* For the first 15 minutes after it saw the move, CAPIBM tries the new address every 30 seconds, because IBM makes it
  answer only some minutes after reporting it. While the old address still answers, `KubeconfigReady` stays `True`
  with the note "EndpointMoving: IBM moved the API server of cluster \<id\> from \<old\> to \<new\>; Secret \<name\> keeps
  the old address, which still passes the probe, ...". Once neither answers, it is `False` (`EndpointUnreachable`) and
  says that CAPIBM tries again soon.
* If the new address still fails after 15 minutes, `KubeconfigReady` is `False` and asks for the network change; when
  the management cluster cannot reach the new address the reason is `EndpointUnreachable` and the message reads "IBM
  moved the API server of cluster \<id\> from \<old\> to \<new\>, and a kubeconfig for the new address did not pass the
  probe: ...; allow TCP port 443 from the management cluster to \<host\> ...". CAPIBM then tries again every 5 minutes.
  `Available` follows the Secret in place, so it stays `True` only while IBM still answers on the old address.
* A user-provided kubeconfig Secret is never modified; `KubeconfigReady` then says "ServerNotControlPlaneURL: the server
  of Secret \<name\> is \<old\>, none of the addresses IBM reports for the cluster (its control plane URL is \<new\>);
  ..." until you update its server. Update it right after the control plane update: the old public address stops
  answering within minutes.
* The `Cluster`'s `spec.controlPlaneEndpoint` keeps the old address, because Cluster API copies the endpoint only once;
  `KubeconfigReady` says so with the note `EndpointChanged`
  ([below](#the-clusters-endpoint-after-a-control-plane-move)).

#### The Cluster's endpoint after a control plane move

Cluster API reaches the workload cluster only through the kubeconfig Secret (its ClusterCache, MachinePool and Node
references, MachineHealthChecks, and CAPIBM's drain), so the old value in `Cluster.spec.controlPlaneEndpoint` affects
only tools that read that field. CAPIBM never writes the `Cluster`. To have the `Cluster` show the current address,
remove the field; Cluster API copies the control plane's current endpoint again in its next reconcile:

```console
kubectl -n <namespace> patch cluster <name> --type json -p '[{"op":"remove","path":"/spec/controlPlaneEndpoint"}]'
```

If a GitOps tool applies the `Cluster` with an endpoint, change it in Git instead.

## Workers and the control plane minor

Workers are linked to the control plane only by its minor. When the control plane minor moves, the workers that run the
old minor are a minor behind (`MinorBehind`), and the pool's `spec.workerUpdates.policy` decides what happens to them,
as it does for fix packs ([below](#worker-updates-and-the-update-policy)):

* Under `Automatic` CAPIBM replaces them, one at a time per Cluster and drained, onto the control plane's minor.
* Under `Manual` (also when the policy is omitted) CAPIBM replaces none of them on its own. The pool reports
  `WorkersUpToDate=False`, reason `MinorUpdateAvailable`, for example "4 of 4 workers run 1.36, below the control
  plane's minor 1.37; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic", and its `Ready`
  stays `True`. [`spec.rollout.after`](#rolling-workers-on-request-specrolloutafter) replaces them onto the control
  plane's minor when you choose.

A worker becomes `MinorBehind` only once IBM has finished the control plane update: `status.controlPlaneVersion.current`
carries no pending marker, so it names the new minor only then. `MachinePool.spec.template.spec.version` is ignored (the
`WorkersUpToDate` message ends with the note `VersionIgnored`); IBM chooses the worker version.

Replacements wait while IBM updates the control plane, while IBM applies a control plane patch, while the control plane
reports `RollingOut`, and while the control plane version is not known yet (`WaitingForControlPlaneUpgrade`). That gate
holds a replacement only before its first cordon: a replacement that is already draining when a control plane update
starts goes on and sends its `replaceWorker` during the update. Such a worker lands on the control plane's minor of that
moment, and if it is the old one, the worker is a minor behind afterwards like the others (under `Manual` it is
reported, under `Automatic` replaced again). During a CA rotation that waits for the workers, a control plane patch IBM
only shows queued does not hold them: IBM holds it until the rotation has completed ([CA
rotation](./kubeconfig-and-security.md#ca-rotation)).

### What `Manual` holds, and what it does not

`Manual` holds the workers a pool **has**. It does not decide the version of workers IBM **adds**:

* A scale-up (a larger `MachinePool.spec.replicas`, or the temporary worker that `WaitingForCapacity` asks for) gets
  workers on the control plane's minor, whatever the policy. IBM's pool has no version of its own (observed on IBM Cloud
  on 2026-11-27: with the control plane on 1.37 and the workers on 1.36, a resize from 2 to 3 workers created the new
  one on 1.37.1_1521). After a control plane minor upgrade a `Manual` pool that grows therefore runs several minors.
  CAPIBM reports that ("...; the pool runs several minors (IBM creates the workers it adds, a scale-up's too, on the
  control plane's minor; the Manual policy holds only the workers the pool has, and CAPIBM leaves the pool so)") and
  never "repairs" it: it neither replaces the new workers back nor holds the growth. `status.workerVersions` lists both
  minors.
* A change of [`spec.operatingSystem`](./worker-pools.md#changing-the-operating-system-of-a-pool) replaces the workers
  with `update=true`, the only replace that moves a worker to a new operating system, and `update=true` always lands on
  the control plane's minor (confirmed by IBM's IKS API team). Under `Manual` a worker a minor behind therefore takes
  the control plane's minor with its new operating system: the change of the field is your request to replace the
  workers.
* A [CA rotation](./kubeconfig-and-security.md#ca-rotation) replaces every worker, but on a pool that is not
  `Automatic` it sends `update=false`, which keeps the worker's minor (observed on IBM Cloud on 2026-11-27: a 1.36
  worker under a 1.37 control plane came back on 1.36): a CA rotation never upgrades a `Manual` pool. When a passed
  `spec.rollout.after` asks for the same worker, the one replace takes the update; while the workload cluster is not
  connected CAPIBM cannot date the worker's Node and keeps the minor, which a later `spec.rollout.after` still takes.
  Which fix pack of its minor IBM gives such a replacement once IBM offers a newer one is not verified yet; IBM
  documents the replace without `--update` as a patch refresh.
* There is no surge: CAPIBM replaces workers in place, one at a time (a surge would add workers, which land on the
  control plane's minor).

### Worker skew and the Manual policy

IBM refuses a control plane update while a worker runs more than 2 minors below the target on IKS, or more than 1 on
ROKS, and CAPIBM never forces it. Under `Manual` the workers stay where they are until you roll them, so:

* a `Manual` **ROKS** pool needs a worker rollout before every **second** control plane minor upgrade (with the workers
  on 4.21 the control plane goes to 4.22, but not to 4.23);
* a `Manual` **IKS** pool needs one before every **third** (with the workers on 1.35 the control plane goes to 1.36 and
  1.37, but not to 1.38).

The pool says so ahead of time: its `MinorUpdateAvailable` message ends with "the next control plane minor upgrade waits
until they are replaced (BlockedByWorkerSkew)" once its oldest workers would block the next one. When you raise
`spec.version` too far anyway, `VersionUpToDate=False` with reason `BlockedByWorkerSkew` names the workers and,
pool by pool, what brings them onto the control plane's minor, for example "IBM refuses a control plane update to 4.23
while a worker runs more than 1 minor(s) below it: workers a, b; CAPIBM never forces it, so the update waits until they
run the control plane's minor: IBMCloudManagedMachinePool my-roks-default (spec.workerUpdates.policy Manual) keeps its
workers on their minor: set its spec.rollout.after to replace them onto the control plane's minor, or set its
spec.workerUpdates.policy:
Automatic". A pool under `Automatic` "replaces its workers onto the control plane's minor, one at a time once the
disruption checks allow it"; the workers of an IBM pool that no `IBMCloudManagedMachinePool` manages are yours to
replace (`ibmcloud ks worker replace --update`). While an `IBMCloudManagedMachinePool` of the Cluster has no
`status.poolID` yet (a new pool, or every pool right after `clusterctl move` until it adopts its IBM pool again), CAPIBM
cannot tell which IBM pool it stands for, so the message calls no IBM pool unmanaged: it names the pools without a
`status.poolID` and gives the remedy once they have recorded their IBM pools. Do not replace such workers with IBM's
CLI meanwhile: that bypasses CAPIBM's drain and the pool's policy. The control plane looks at the workers again before
every request, so the update goes out once they run a minor close enough.

## Worker updates and the update policy

IBM publishes worker fix packs independently of control plane patches (workers ran `1.36.5_1540` while the control plane
ran `1.36.5_1537`). `IBMCloudManagedMachinePool.spec.workerUpdates.policy` decides what happens when a worker is a minor
behind the control plane or IBM offers it another fix pack of its minor:

| Policy | Behaviour |
|---|---|
| `Manual` (also when omitted) | Workers are only reported: `WorkersUpToDate=False`, reason `MinorUpdateAvailable` while a worker is a minor behind (other workers' fix packs are named in the same message), otherwise `PatchUpdateAvailable`, for example "3 of 6 workers can move to IBM fix pack 1.36.5_1545; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic". The pool's `Ready` stays `True`. |
| `Automatic` | CAPIBM replaces such workers once every [disruption check](./worker-pools.md#one-disruption-at-a-time) passes, the 3-minute settle delay after the last removal of the Cluster has passed and the pool holds the Cluster's disruption token: one at a time per Cluster, drained. |

Whether a worker has another fix pack is read from IBM's `kubeVersion.target`: a target of the worker's own minor that
differs from the version it runs counts, an older one included. How IBM moves `target` when it publishes a fix pack is
not verified against IBM Cloud yet (a long-lived observation cluster watches for IBM's next fix pack). On a worker a minor
behind, IBM's target names the control plane's minor with IBM's newest worker fix pack (observed on IBM Cloud on
2026-11-27), which makes it `MinorBehind`, not `PatchAvailable`.

For each worker CAPIBM decides one class; a worker in several classes is reported with the first that applies, but it
is replaced when any of them makes it due:

| Class | When | Replaced |
|---|---|---|
| `MinorBehind` | the worker's minor is below the control plane minor | under `Automatic` (under `Manual` only reported: `MinorUpdateAvailable`) |
| `OperatingSystemChanged` | the worker runs another operating system than IBM records for its pool, after a [change of the pool's operating system](./worker-pools.md#changing-the-operating-system-of-a-pool) | when `spec.operatingSystem` names the pool's operating system and the worker's Node joined before IBM's pool showed it, whatever the policy; never while a worker created since runs another one ([`OperatingSystemNotApplied`](./worker-pools.md#when-a-replacement-does-not-get-the-operating-system)) |
| `PatchAvailable` | same minor, and IBM offers another fix pack for it | under `Automatic` (under `Manual` only reported: `PatchUpdateAvailable`) |
| `CARotationRequested` | the control plane rotates the cluster's CA ([`spec.certificateAuthority.rotateAfter`](./kubeconfig-and-security.md#ca-rotation)) and the worker's Node was created before the end of IBM's create step | always; with `update=false` when nothing else makes the worker due and the policy is not `Automatic` |
| `RolloutRequested` | `spec.rollout.after` has passed and the worker's Node was created before it | always |
| `UpToDate` | none of the above | never |

Every replace sends `update=true`, which brings the worker onto the control plane's minor and, per IBM's CLI reference,
the newest worker fix pack of it, except the CA rotation's replace of a worker of a pool that is not `Automatic` and
that nothing else makes due, which sends `update=false`. The `WorkerReplaceRequested` event names the flag it sent.

When several workers are due, CAPIBM picks the next one in its own order, modelled on the order IBM documents for the
workers a pool resize removes but not the same: unhealthy workers first, then a worker whose replace brings it onto the
control plane's minor, then one due for `OperatingSystemChanged`, then the oldest version, then by zone and worker ID. A
worker that reports no operating system yet (still provisioning) is never due for one. With `spec.operatingSystem`
omitted, workers on another operating system than the pool's are only reported (`OperatingSystemUpdateAvailable`).

Whatever the policy, `status.workersWithUpdateAvailable` (the `Updates` column) counts the workers that are a minor
behind or have another fix pack, `status.workerVersions` counts the workers per IBM version, and
`status.targetWorkerVersion` is the highest `kubeVersion.target` among the pool's workers (it equals the running version
while IBM offers nothing newer); `status.workerOperatingSystems` counts the workers per operating system they run, next
to the pool's `status.operatingSystem`. Cluster API's `MachinePool.status` shows only kubelet versions, never IBM fix
packs. The `Policy` column (`kubectl get ibmcmmp -o wide`) is blank when the policy is omitted, which means `Manual`.

## Rolling workers on request: `spec.rollout.after`

`spec.rollout.after` has the Cluster API MachineDeployment semantics: once the time has passed, **every** worker whose
Node was created before it is replaced, one at a time and drained, with `update=true`, under both policies and also
when it is up to date. The replacement comes on the control plane's minor (confirmed by IBM's IKS API team) and, per
IBM's CLI reference, on IBM's newest worker fix pack of it. It is how a `Manual` pool takes a newer minor or fix pack.
Workers created after that time are never replaced because of it. A CA rotation needs no `rollout.after`: the control
plane's `spec.certificateAuthority.rotateAfter` replaces every worker through the same drained path
([CA rotation](./kubeconfig-and-security.md#ca-rotation)). With both, a worker whose Node is older than either time is
replaced once, with `update=true` when `rollout.after` asks for it.

Things to know about the comparison:

* It uses the `creationTimestamp` of the worker's **Node** in the workload cluster (IBM's worker record has no creation
  time), so it needs the connected workload cluster; while it is not connected, `WorkersUpToDate` says
  `WaitingForWorkloadCluster` and nothing is replaced.
* A worker without a Node (still joining, or its Node object deleted) is not replaced, and a Node that registers again
  gets a new timestamp and escapes the rollout.
* The time of the management cluster's controller decides "has passed", the workload API server's stamp decides
  "older"; both have one-second precision, and a Node created in the same second is not older.
* CAPIBM never clears or rewrites the field. Once the rollout is done it does nothing more; to roll again, set a
  **later** time. Removing it, or moving it into the future, stops the replacements that have not called IBM yet.

`clusterctl alpha rollout restart` supports only MachineDeployments and KubeadmControlPlanes, so set the field with
`kubectl patch` (or in Git, see [GitOps](./gitops.md)):

```console
kubectl patch ibmcloudmanagedmachinepool <name> --type merge -p '{"spec":{"rollout":{"after":"<RFC 3339 now>"}}}'
```

for example, with the current time filled in by the shell:

```console
kubectl patch ibmcloudmanagedmachinepool my-iks-default -n default --type merge \
  -p '{"spec":{"rollout":{"after":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'"}}}'
```

The value is an RFC 3339 time, for example `"2026-11-20T09:00:00Z"`; a time in the future schedules the rollout, and
the `MinorUpdateAvailable` or `PatchUpdateAvailable` message then says "spec.rollout.after rolls them at \<time\>". When
the time has passed but the workers with an update joined after it, the message says "spec.rollout.after \<time\> has
passed and rolls only workers whose Node is older: set a later time to roll them, ...".

## Capacity: the +1 worker a rollout needs

A replacement first removes the worker (IBM deletes, then creates; there is no surge yet), so the ready workers that remain
during the replacement must still hold IBM's cluster minimum (1 on IKS, 2 on ROKS):

* An **IKS** cluster needs at least **2** workers to roll a worker; a **ROKS** cluster at least **3**.
* Below that, replacements wait with `WorkersUpToDate=False`, reason `WaitingForCapacity`, and the message names the fix:
  "...; scale MachinePool \<name\> to \<n\> to allow a rolling replacement". `<n>` adds whole workers per zone of the
  pool (IBM sizes pools per zone), so a single-zone pool grows by one. Scale to it, let the rollout finish, then scale
  back down.
* A 1-worker IKS cluster can never roll a worker, and after two control plane minors its next control plane upgrade is
  `BlockedByWorkerSkew`. A 2-worker ROKS cluster (for example `managed-roks-single-zone`) needs the temporary third
  worker for every rollout.
* The temporary worker of a scale-up comes on the control plane's minor (IBM gives every worker it adds the control
  plane's minor), so on a `Manual` pool a minor behind it is the one worker that does not lag. Scaling back down removes
  the workers with the oldest version first, so the pool keeps the new worker and runs several minors
  ([What `Manual` holds](#what-manual-holds-and-what-it-does-not)).

The HA flavors (3 zones × 2 workers) need no extra worker. Expect a pool of N workers to roll in roughly N × (drain
time + 6 minutes); the next worker starts only after the replacement is deployed, healthy and its Node has been `Ready`
for `minReadySeconds`.

On IKS, a worker also drains only while its zone holds at least **2 workers** of any pool. Each zone's Ingress ALB
runs 2 replicas, at most one per worker ([Topology](./topology.md#ibms-ha-topology-3-zones--2-workers-per-zone)), and
IBM's PodDisruptionBudget for it keeps one available: in a zone with 1 worker only one replica runs, its eviction is
refused, and the drain stays `DrainBlocked` ("... the disruption budget public-cr\<cluster ID\>-alb1 needs 1 healthy
pods and has 1 currently") until you set `nodeDrainTimeoutSeconds` in the `MachinePool`'s `spec.template.spec.deletion`
([drain settings](./worker-pools.md#drain-settings)). After that time CAPIBM continues without the eviction, and the
zone has no running ALB replica until the replacement is up. To roll a pool of 1 worker per zone without that, first
add a second pool with a worker in each of its zones.

## Progress and blockers

While a rollout runs, `WorkersUpToDate` carries the step (`DrainingNode`, `ReplacingWorker`, `WaitingForReplacement`)
or `RollingOut` between workers, with a message such as "replaced 2 of 6; ...". During a change of the pool's
operating system the message also counts the workers left: "replaced 2 of 6 (4 workers still run another operating
system than the pool's UBUNTU_24_64); ...". It waits with the reasons of the
[disruption checks](./worker-pools.md#one-disruption-at-a-time) (`WaitingForSettledCluster`,
`WaitingForDisruptionToken`, `WaitingForClusterState`, `WaitingForWorkloadCluster`), and reports `AutoRebalanceDisabled`
(IBM auto-rebalance is off in the worker's zone, so IBM would create no replacement; fix: `ibmcloud ks worker-pool
rebalance`), `ReplacementNotCreated` (IBM has created no replacement 30 minutes after CAPIBM's `replaceWorker` call)
and `WorkerOperationStuck` (60 minutes after the call IBM still has not removed the old worker, or a worker of the
Cluster stays in a changing state; a replacement that IBM created but is still provisioning shows
`WaitingForReplacement`, naming it). Both only report: the replacement keeps waiting, because IBM retries a worker that
is not in a definitive failed state until it recovers. A
replacement also waits to start, with `WorkersNotReady` naming the worker, while another
worker of the pool is not deployed, healthy and `Ready` for `minReadySeconds`, for example one IBM failed to provision:
a replacement completes only once every worker of the pool is, so it never starts next to a worker it would wait for
indefinitely, and such a worker holds this pool's rollout without holding the disruption token of the other pools.
Repair or replace that worker (`ibmcloud ks worker replace`). If a rollout is no longer wanted before CAPIBM's IBM call
(the policy set back to `Manual` for a worker that is due only for its minor or fix pack, or `spec.rollout.after`
removed or moved into the future, for example), CAPIBM uncordons what it cordoned and stops; so it does after a call that IBM refused,
or that IBM's worker list still does not show 3 minutes later (IBM marks a worker it is asked to replace at once), for
example a server error whose request never reached IBM. A replacement IBM has taken runs to its end. A replacement
already in progress runs on while the pool grows, also when IBM refuses the growth or the cluster state forbids it; a
growth IBM refuses is asked again 15 minutes later, at the time `WorkerPoolReady` names, not with every step of the
replacement.

## Versions at a glance

| | IKS (`Kubernetes`) | ROKS (`OpenShift`) |
|---|---|---|
| `spec.version` | `"1.36"` | `"4.21"` |
| Sent to IBM on create | `1.36` (IBM deploys `1.36.5_1537`) | `4.21_openshift` (IBM deploys `4.21.35_1537_openshift`) |
| Control plane minor upgrade | raise to `"1.37"` | raise to `"4.22"` |
| Control plane patches | applied by IBM, reported by CAPIBM | same |
| `status.controlPlaneVersion.current` (`Version` column) | `1.36.5_1537` | `4.21.35_1537_openshift` |
| `status.controlPlaneVersion.target` | IBM's target version (equal to the above when nothing is pending) | same |
| `status.controlPlaneVersion.endOfSupport` | IBM's end of service for the minor, when IBM reports one | same |
| `status.versions[0]`, `status.version` (`Kubernetes` column) | `v1.36.5+IKS`, read from the API server | `v1.34.9`, read from the API server; never an OpenShift version |
| Worker versions (pool status) | `1.36.5_1540` | `4.21.40_1540_openshift` |
| `MachinePool.status` versions (Cluster API, from kubelets) | `v1.36.5+IKS` | `v1.34.9` |

While IBM updates the control plane, `status.versions` keeps the lowest version the API server reported, so it never
flips between old and new API server replicas.

## Why `spec.version` holds IBM's minor

The control plane's `spec.version` is the Cluster API contract field, filled with the version IBM lets you choose: the
product minor as IBM writes it, without a `v` (`1.36` for IKS, `4.21` for ROKS). The contract describes the field as a
Kubernetes semantic version with a `v` prefix; CAPIBM departs from that on purpose:

* IBM lets you choose only the minor and picks and changes the patch itself, so a full `vX.Y.Z` would be a promise
  CAPIBM cannot keep.
* For ROKS the version you choose is an OpenShift version, and the Kubernetes version follows from it (OpenShift
  4.21.35 runs Kubernetes 1.34.9).

Cluster API reads a control plane's `spec.version` only for ClusterClass topologies and for `clusterctl describe`. The
status side of the contract stays Kubernetes: `status.versions` and `status.version` carry the version the API server
actually serves, and `status.controlPlaneVersion.current` carries IBM's full version string.

The consequence is that **ClusterClass is not supported**. A topology version must be a full Kubernetes semantic
version, which Cluster API writes into `spec.version` and compares with the version every worker Node reports. An IBM
minor is neither, and IBM's own patching would make worker pools look as if they never finished upgrading.

How other providers handle managed and OpenShift control planes:

| Provider | `spec.version` | `status.version(s)` | ClusterClass |
|---|---|---|---|
| CAPA EKS (not OpenShift) | Kubernetes, `MAJOR.MINOR` allowed, `v` optional | the EKS minor, with the spec's patch when one is set | yes |
| CAPA ROSA | OpenShift version without `v`, for example `4.14.5` | the OpenShift version | no |
| OpenShift Assisted control plane provider (self-managed OpenShift) | none; the OpenShift version is in `spec.distributionVersion` | `status.version` = the Kubernetes version of the target release image; `status.distributionVersion` = the OpenShift version | no |
| CAPZ ARO HCP (proposed, not in CAPZ main) | none; the version is in the embedded Azure resource | the OpenShift version | no |
| CAPIBM managed | IBM minor without `v`, `1.36` or `4.21` | `status.versions[0]` and `status.version` = the Kubernetes version the API server reports; `status.controlPlaneVersion.current` = IBM's string | no |

CAPIBM's `spec.version` takes what EKS (a minor only) and ROSA (an OpenShift version) take, and its status follows the
OpenShift Assisted provider: ROSA and ARO also report OpenShift versions in status fields that Cluster API reads as
Kubernetes versions, while CAPIBM keeps those fields truthful and reports the version the API server serves rather than
the target's.

`clusterctl describe cluster` prints the control plane's `spec.version` (for example `1.36`), which is the minor you
asked for, not the version the control plane runs; use `kubectl get ibmcmcp` (`Version` and `Kubernetes` columns) for
that.
