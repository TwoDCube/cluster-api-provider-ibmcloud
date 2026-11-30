# Upgrades and update policy

IBM manages versions differently from self-managed Kubernetes:

* You choose the **minor** of the control plane (`spec.version`). IBM always deploys the newest patch of it and
  applies later **control plane patches** on its own schedule; CAPIBM never requests them and only reports them.
* **Workers** are linked to the control plane only by the minor. Both kinds of worker update, the **control plane's
  minor** for a worker that runs an older one and newer **fix packs** (IBM worker patch levels, independent of control
  plane patches), follow the pool's update policy: `Manual` (the default) only reports them until you ask with
  `spec.rollout.after`, `Automatic` rolls them. **Manual stays manual**: CAPIBM replaces no worker of a `Manual` pool on
  its own, for any reason; a change of the pool's operating system and a CA rotation wait for your `spec.rollout.after`
  too. Workers that IBM adds to a pool (a scale-up) always come on the control plane's minor.
* Every worker update replaces the worker: CAPIBM drains each worker first, and one pool of the Cluster replaces workers
  at a time. How a pool replaces them is its `spec.rollout.strategy` ([below](#deployment-knobs-in-capibm-and-at-ibm)): by
  default a **surge** cycle grows IBM's pool by one worker per zone, waits until the new workers are Ready, then
  removes the old ones by name, so the pool never runs short; with `maxSurge: 0` an **in-place** replace
  (`replaceWorker` with `update=true`) deletes the worker and provisions a new one, `maxUnavailable` workers at a
  time, leaving a gap meanwhile. Either way the new worker comes on the control plane's minor.

## Upgrading the control plane minor

Raise `spec.version` to a minor that **IBM's upgrade path for the cluster lists**. CAPIBM reads that path from IBM and
shows it in `status.controlPlaneVersion.available` ([below](#seeing-that-a-newer-minor-is-available)):

```console
kubectl get ibmcmcp my-iks-control-plane -n default -o jsonpath='{.status.controlPlaneVersion.available}'
kubectl patch ibmcmcp my-iks-control-plane -n default --type merge -p '{"spec":{"version":"1.37"}}'
```

For ROKS, for example `"4.22"`. IBM's versions do not form a line: from OpenShift 4.22 a control plane can move to 4.23
or to 5.0, and only IBM knows which versions a given cluster can reach, so CAPIBM never computes "the next minor"
itself. The admission webhook rejects a value below the running minor, or above it but not in
`status.controlPlaneVersion.available`, when the field changes; the controller checks again against IBM's answer
before it sends anything, because the control plane and IBM's path can move after admission. A minor can never go down:
IBM cannot roll a control plane back.

Choose one minor at a time. While a control plane update to a newer minor is in progress
(`status.controlPlaneVersion.target` names that minor, or CAPIBM's request waits with `VersionUpToDate`
`UpgradePending`), the webhook admits only that update's minor, or the control plane's running minor (CAPIBM then
requests nothing more; IBM finishes an update it has taken). It rejects any other minor, even one the list holds:
`status.controlPlaneVersion.current` and the list still describe the old minor until IBM is done, so switching from a
4.23 in progress to 5.0 would make CAPIBM request 5.0 on its own once 4.23 is done, two control plane updates (and, with
`Automatic` pools, two worker rollouts) chained from one choice. Raise `spec.version` again once
`status.controlPlaneVersion.current` reports the new minor, to a minor the list holds then.

CAPIBM then:

1. checks that the cluster is in a state that allows the update: no CA rotation before `rotation_complete`
   (`BlockedByCARotation`: IBM refuses control plane minor updates during a CA rotation and applies patches
   meanwhile, [CA rotation](./kubeconfig-and-security.md#ca-rotation)), a cluster state and control plane state that
   allow it (`BlockedByClusterState`; IBM's `unsupported`, `scaled_down` and `update_canceled` states do allow it, and
   so do `warning` and `critical`, which do not prohibit state transitions (confirmed by IBM's IKS API team),
   IBM takes no update while it deploys the control plane; while it refreshes the control plane the request waits as
   `UpgradePending`, or as `BlockedByCARotation` during a CA rotation, until CAPIBM has driven the rotation to its end;
   and IBM's control plane health never blocks it, because a health other than `normal` does not mean that the control
   plane is unusable), IBM's upgrade path for the cluster lists the minor (`VersionSkipNotAllowed` when it lists another
   minor to take first, one below it in IBM's count, so that 4.23 is no step from 4.22 to 5.0; `VersionNotAvailable`
   otherwise; no update is ever sent for a version the path does not list, and while CAPIBM cannot read the path the
   update waits with `IBMAPIError` or `PermissionDenied`, naming IBM's answer), and no worker is too far
   behind (`BlockedByWorkerSkew`: workers may lag the target by at most 2 minors on IKS and 1 on ROKS, and IBM counts
   OpenShift 5.0 as one minor above 4.22, as it counts 4.23, so 4.22 workers may stay under a 5.0 control plane but
   block the update from 5.0 to 5.1; CAPIBM never forces; the message names each pool that holds such workers and what
   brings them onto the control plane's minor, [below](#worker-skew-and-the-manual-policy));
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
`unsupported` the message says "IBM no longer supports \<minor\>: raise spec.version to \<minor\>, which IBM's upgrade
path for this cluster lists", or, while the path lists no newer minor, "IBM no longer supports \<minor\>: raise
spec.version once IBM's upgrade path for this cluster lists a newer version (status.controlPlaneVersion.available)".
The end-of-support note names the listed minors the same way ("so plan the update to \<minor\>"), or "a version IBM's
upgrade path for this cluster lists" while it lists none. Minors reach their end
of service on IBM's schedule (in November 2026 IBM listed 2027-01-20 for IKS 1.34), so plan regular upgrades; on an
`unsupported` cluster CAPIBM sends no worker operation at all until the control plane is upgraded (worker operations are
not safe on an unsupported version, and IBM adds and replaces no workers on it).

### Seeing that a newer minor is available

`status.controlPlaneVersion.available` lists the minors above the control plane's that IBM's upgrade path lists for this
cluster, in ascending order, for example `["1.37"]` for an IKS control plane on 1.36, `["4.22"]` for a ROKS control
plane on 4.21, or `["4.23", "5.0"]` for a ROKS control plane on 4.22. It is empty for a control plane with nothing to
move to (IBM's answer for a control plane on the newest version). `kubectl get ibmcmcp -o wide` shows it in the
`Upgrades` column. While the list is not empty, the `True` message of `VersionUpToDate` ends with a note, for example:

```text
the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update
```

The list never makes the control plane outdated: it stays up to date (`VersionUpToDate=True`), because it runs the
minor you asked for, and CAPIBM updates nothing until you raise `spec.version` to one of the listed minors. The list
does gate that raise: the admission webhook admits a `spec.version` above the running minor only when the list holds
it, so while the list is empty no raise is admitted.

* CAPIBM reads IBM's upgrade path at most once an hour per cluster, and again as soon as the control plane's version
  changes, so a minor that IBM starts to list shows up within about an hour.
* If IBM cannot be asked, the list keeps its last value (without a minor the control plane has reached since), CAPIBM
  asks again a few minutes later, after a 429 not before IBM's `Retry-After`, and the `True` message says why it could
  not read the path, with the URL it asked when it has one, for example:

  ```text
  the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself; CAPIBM cannot read IBM's upgrade path for IBM cluster <id> at https://containers.cloud.ibm.com/unsafe/graphql: IBM gave no usable answer (a timeout, a connection error, or an answer CAPIBM cannot read), so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values
  ```

  An empty list therefore means "IBM lists nothing newer" only when the message has no such note. When the webhook
  rejects a raise because the list is empty, look at this message first: a note there is what blocks the upgrade.
* IBM's upgrade path lists the newer patches of the control plane's own minor too (confirmed by IBM's IKS API team).
  The newest one above the version the control plane runs goes to `status.controlPlaneVersion.availablePatch` (for
  example `1.36.6_1550`) and into the same message ("IBM lists control plane patch \<version\> for this cluster, which
  IBM applies itself"). It is information only too: IBM applies control plane patches itself, and `RollingOut=True`
  (`VersionUpdateInProgress`, "IBM is applying control plane patch \<version\>") shows one in progress.
* IBM's upgrade path is served by IBM's GraphQL API (the request behind `ibmcloud ks experimental cluster master
  update-versions`), today under the path `/unsafe/graphql`, which only means that IBM's API review of it is not done
  yet; it is the endpoint IBM supports, and CAPIBM moves to the reviewed path once IBM publishes it. CAPIBM asks it on
  the host of the Kubernetes Service URL it is configured with: `https://containers.cloud.ibm.com` by default, and a
  private service endpoint only when you configure one
  ([Private service endpoints](./prerequisites.md#private-service-endpoints)). IBM serves the GraphQL API on its private
  service endpoint as well (confirmed by IBM's IKS API team), but CAPIBM never assumes that the management cluster runs
  in IBM Cloud, so it never picks the private host on its own. The GraphQL API is on the same host as the configured
  Kubernetes Service URL, so egress that allows that host reaches it; a proxy or an egress allowlist that filters by
  path must pass `/unsafe/graphql` on it too, next to `/global` ([Network](./prerequisites.md#network)). The note above
  names the URL CAPIBM asked when the read fails
  ([Troubleshooting](./troubleshooting.md#the-control-plane-upgrade-does-not-happen) says what each answer points to).
* An OpenShift (ROKS) cluster is answered by the same request as an IKS cluster: in IBM's API an OpenShift cluster is
  a Kubernetes cluster too (confirmed by IBM's IKS API team, and observed on IBM Cloud).
* What IBM's upgrade path lists (observed on IBM Cloud 2026-11-29): for a control plane one minor below the newest, one
  entry, the next minor at IBM's newest patch of it (an IKS control plane on 1.36.5_1537 listed 1.37.1_1517, a ROKS one
  on 4.21.35_1537_openshift listed 4.22.16_1526 in OpenShift's own numbers); for a control plane on IBM's newest
  version, nothing. It lists control plane versions only, never the version the control plane runs or the versions its
  workers run. Should IBM ever list a ROKS version in Kubernetes numbers, CAPIBM does not read that as "nothing newer":
  the note says "it lists \<version\>, and CAPIBM reads the path of a Red Hat OpenShift control plane only as OpenShift
  versions (not 1.x)", and a raise waits with `IBMAPIError` saying the same.
* IBM's upgrade path still lists the next minor during a CA rotation, although IBM refuses minor updates until the
  rotation completes (observed on IBM Cloud 2026-11-29); CAPIBM holds such an update itself (`BlockedByCARotation`).
* The upgrade path does not depend on the resource group: IBM's GraphQL API does not read the resource group CAPIBM
  sends (observed on IBM Cloud 2026-11-29), so a wrong `spec.resourceGroup.id` of the `IBMCloudManagedCluster` never
  shows here (the control plane shows it as `IBMClusterNotFound`). IBM's GraphQL API answers a token it does not
  accept with HTTP 200 and IBM's code `E1f3f` instead of HTTP 401; CAPIBM treats it as a 401 and rebuilds its
  credentials.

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
* Before the request, CAPIBM reads IBM's upgrade path for the cluster and lists the workers of the cluster. CAPIBM
  never requests a version the upgrade path does not list, so while it cannot read the path, whatever IBM answers (an
  error, no answer, or an answer CAPIBM cannot read), it sends no request, and `VersionUpToDate=False` says so:
  "CAPIBM cannot read IBM's upgrade path for IBM cluster \<id\>: IBM answered HTTP \<status\> ..., so the control plane
  update to \<minor\> waits (CAPIBM requests only a version that path lists)". If IBM refuses the worker listing, CAPIBM
  sends no request either, and the condition names the listing:
  * HTTP 403, reason `PermissionDenied`: "IBM Cloud Kubernetes Service refused listing the workers of IBM cluster \<id\>
    with HTTP 403 (IBM code \<c\>), so the control plane update to \<minor\> waits: the credentials of the CAPIBM
    controller identity need ...". Grant those credentials the Administrator platform role and the Manager service role
    of Kubernetes Service on the cluster's resource group ([IAM permissions](./prerequisites.md#iam-permissions)). A 403
    to the upgrade path read is `PermissionDenied` with the same advice.
  * HTTP 400 or 404, reason `IBMAPIError`, with IBM's code. Look the code up together with IBM's description and
    incident ID in the controller log; if it points to no fix on your side, open an IBM support case with them. The
    upgrade path read is `IBMAPIError` for every other failure too (5xx, 429, no answer), with the time CAPIBM asks again.

  Unlike a refused `updateMaster`, a refused read or listing is tried again at every poll of the control plane (about
  every 5 minutes), so a granted role takes effect within minutes. After a 401, a 429 or a 5xx answer CAPIBM rebuilds
  the credentials, waits for IBM's `Retry-After`, or retries with a backoff. Once the calls succeed, the update
  continues. While a refused `updateMaster` waits for its resend time, CAPIBM makes neither call; they follow only
  once that time has passed, when the update is due again anyway, and a failure then replaces the refusal in the
  condition with the call that fails now.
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

* Under `Automatic` CAPIBM replaces them, drained, as `spec.rollout.strategy` says (one pool of the Cluster at a time), onto the control plane's minor.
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

`Manual` holds the workers a pool **has**: CAPIBM replaces none of them on its own, whatever asks for it, and your
`spec.rollout.after` is the one way to replace them ([below](#rolling-workers-on-request-specrolloutafter)). That
replace always takes IBM's update (`update=true`), which brings a worker a minor behind onto the control plane's minor
(confirmed by IBM's IKS API team) and, per IBM's CLI reference, onto IBM's newest worker fix pack of it. Whatever
asks for a replacement waits for it:

* A newer minor or fix pack is reported (`MinorUpdateAvailable`, `PatchUpdateAvailable`), as above.
* A change of [`spec.operatingSystem`](./worker-pools.md#changing-the-operating-system-of-a-pool) sets the pool's
  operating system at IBM, and IBM gives it to the workers it creates from then on, but CAPIBM replaces none of the
  pool's workers for it: the pool reports them (`WorkersUpToDate=False`, reason `OperatingSystemUpdateAvailable`,
  "4 of 4 workers run another operating system than IBM's pool default (UBUNTU_24_64), which spec.operatingSystem
  names; under the Manual policy CAPIBM replaces none of them on its own: set spec.rollout.after to a time after
  \<time\> to replace them ..."). The `spec.rollout.after` you set then moves them to the new operating system together
  with the control plane's minor and IBM's newest fix pack.
* A [CA rotation](./kubeconfig-and-security.md#ca-rotation) of the control plane needs every worker IBM created before
  the rotation began replaced, also one that never joined the cluster as a Node, and IBM rotates to the new CA only
  then. CAPIBM replaces none of a `Manual` pool's workers for it: the pool reports them (`WorkersUpToDate=False`, reason
  `CARotationWaitingForRollout`, with the cutoff and the count; `status.caRotation` counts them too), and the control
  plane's `CertificateAuthorityUpToDate` names the pool (`WaitingForWorkerRollout` while nothing else moves). Set the
  pool's `spec.rollout.after` to a time after the one both messages name (the cutoff,
  `status.certificateAuthority.rotation.replaceWorkersCreatedBefore`, or the later time at which the control plane listed
  the cluster's workers for the rotation, `status.certificateAuthority.rotation.workers.listTime`, for a pool with a
  worker that only that listing counts) to replace them; the rotation goes on once every pool reports none left.

Under `Automatic` CAPIBM replaces the workers for each of these itself, with the same `update=true`. Neither policy
decides the version of workers IBM **adds**:

* A scale-up (a larger `MachinePool.spec.replicas`) gets workers on the control plane's minor, whatever the policy.
  IBM's pool has no version of its own (observed on IBM Cloud on 2026-11-27: with the control plane on 1.37 and the
  workers on 1.36, a resize from 2 to 3 workers created the new one on 1.37.1_1521). After a control plane minor upgrade
  a `Manual` pool that grows therefore runs several minors. CAPIBM reports that ("...; the pool runs several minors (IBM
  creates the workers it adds, a scale-up's too, on the control plane's minor; the Manual policy holds only the workers
  the pool has, and CAPIBM leaves the pool so)") and never "repairs" it: it neither replaces the new workers back nor
  holds the growth.
  `status.workerVersions` lists both minors.
* A rollout's surge workers (the default strategy) land on the control plane's minor too, which is what a replacement
  with `update=true` gives, and, CAPIBM expects, on IBM's newest fix pack of it (not yet verified against IBM Cloud:
  should IBM give them an older one, CAPIBM gives them back and stops surging, `SurgeNotApplied`). Under `Manual` a
  surge happens only through the owner's `spec.rollout.after` ([Capacity](#capacity-during-a-rollout)).

### Worker skew and the Manual policy

IBM refuses a control plane update while a worker runs more than 2 minors below the target on IKS, or more than 1 on
ROKS, and CAPIBM never forces it. Under `Manual` the workers stay where they are until you roll them, so:

* a `Manual` **ROKS** pool needs a worker rollout before every **second** control plane minor upgrade (with the workers
  on 4.21 the control plane goes to 4.22, but not to 4.23);
* a `Manual` **IKS** pool needs one before every **third** (with the workers on 1.35 the control plane goes to 1.36 and
  1.37, but not to 1.38).

IBM counts minors across OpenShift's new major as within one: OpenShift 5.0 takes the place of 4.23, one minor above
4.22 (confirmed by IBM's IKS API team). The ROKS rule therefore reads the same across the major:

| Workers | Control plane update | Minors behind the target | Allowed |
|---|---|---|---|
| 4.22 | 4.22 to 4.23, or 4.22 to 5.0 | 1 | yes |
| 4.21 | 4.22 to 5.0 | 2 | no |
| 4.22 | 5.0 to 5.1 | 2 | no |
| 4.23 | 5.0 to 5.1 | 1 (CAPIBM's reading, not yet verified) | yes |
| 5.0 | 5.0 to 5.1 | 1 | yes |

So 4.22 workers may stay under a 5.0 control plane, and a `Manual` ROKS pool on 4.22 needs its rollout before the
update after 5.0, as before any second minor upgrade. IBM has said how 5.0 stands to 4.22, not how it stands to 4.23
or a later OpenShift 4 minor: for those CAPIBM counts 4.23 at 5.0's place (4.23 workers are one minor below 5.1). If
IBM counts them otherwise, IBM refuses the update, `VersionUpToDate` names IBM's code, and CAPIBM never forces
it. When the message names workers of the older major, it adds "(IBM counts OpenShift 5.0 as one minor above 4.22, as
it counts 4.23)". For a major whose place in its order IBM has not given yet (none as of November 2026), CAPIBM cannot
count minors across it; it then requests the update only once every worker runs at least the control plane's current
minor, and the message says so ("CAPIBM cannot count how many minors IBM puts between a worker of another major and
\<minor\> ...").

The pool says so ahead of time: its `MinorUpdateAvailable` message ends with "the next control plane minor upgrade waits
until they are replaced (BlockedByWorkerSkew)" once any of its workers a minor behind would block the next one: the
nearest minor IBM's upgrade path lists for the cluster (the control plane's `status.controlPlaneVersion.available`) that
IBM counts as a minor step. For a 4.23 control plane whose path lists 5.0 and 5.1 that is 5.1, since 5.0 stands at
4.23's place in CAPIBM's reading. While the list names none, no control plane minor upgrade can be requested and the
pool names none. When you raise
`spec.version` too far anyway, `VersionUpToDate=False` with reason `BlockedByWorkerSkew` names the workers and,
pool by pool, what brings them onto the control plane's minor, for example "IBM refuses a control plane update to 4.23
while a worker runs more than 1 minor(s) below it: workers a, b; CAPIBM never forces it, so the update waits until they
run the control plane's minor: IBMCloudManagedMachinePool my-roks-default (spec.workerUpdates.policy Manual) keeps its
workers on their minor: set its spec.rollout.after to replace them onto the control plane's minor, or set its
spec.workerUpdates.policy:
Automatic". A pool under `Automatic` "replaces its workers onto the control plane's minor, as spec.rollout.strategy says once the disruption
checks allow it"; the workers of an IBM pool that no `IBMCloudManagedMachinePool` manages are yours to replace
(`ibmcloud ks worker replace --update`). While an `IBMCloudManagedMachinePool` of the Cluster has no `status.poolID`
yet (a new pool, or every pool right after `clusterctl move` until it adopts its IBM pool again), CAPIBM cannot tell
which IBM pool it stands for, so the message calls no IBM pool unmanaged: it names the pools without a
`status.poolID` and gives the remedy once they have recorded their IBM pools. Do not replace such workers with IBM's
CLI meanwhile: that bypasses CAPIBM's drain and the pool's policy. The control plane looks at the workers again before
every request, so the update goes out once they run a minor close enough.

## Worker updates and the update policy

IBM publishes worker fix packs independently of control plane patches (workers ran `1.36.5_1540` while the control plane
ran `1.36.5_1537`). `IBMCloudManagedMachinePool.spec.workerUpdates.policy` decides what happens when a worker is a minor
behind the control plane or IBM offers it another fix pack of its minor:

| Policy | Behaviour |
|---|---|
| `Manual` (also when omitted) | CAPIBM replaces no worker on its own. Workers are only reported: `WorkersUpToDate=False`, reason `MinorUpdateAvailable` while a worker is a minor behind (other workers' fix packs are named in the same message), otherwise `PatchUpdateAvailable`, for example "3 of 6 workers can move to IBM fix pack 1.36.5_1545; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic". Workers on another operating system than `spec.operatingSystem` sets (`OperatingSystemUpdateAvailable`) and workers a CA rotation waits for (`CARotationWaitingForRollout`) are only reported as well. `spec.rollout.after` replaces them. The pool's `Ready` stays `True`. |
| `Automatic` | CAPIBM replaces such workers, and those of a change of `spec.operatingSystem` and of a CA rotation, once every [disruption check](./worker-pools.md#one-disruption-at-a-time) passes, the 3-minute settle delay after the last removal of the Cluster has passed and the pool holds the Cluster's disruption token: one pool of the Cluster at a time, drained, as `spec.rollout.strategy` says. |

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
| `OperatingSystemChanged` | the worker runs another operating system than IBM records for its pool, after a [change of the pool's operating system](./worker-pools.md#changing-the-operating-system-of-a-pool) | under `Automatic`, when `spec.operatingSystem` names the pool's operating system and the worker's Node joined before IBM's pool showed it; never while a worker created since runs another one ([`OperatingSystemNotApplied`](./worker-pools.md#when-a-replacement-does-not-get-the-operating-system)); under `Manual` only reported (`OperatingSystemUpdateAvailable`) |
| `PatchAvailable` | same minor, and IBM offers another fix pack for it | under `Automatic` (under `Manual` only reported: `PatchUpdateAvailable`) |
| `CARotationRequested` | the control plane rotates the cluster's CA ([`spec.certificateAuthority.rotateAfter`](./kubeconfig-and-security.md#ca-rotation)) and IBM created the worker before its create step ended (by the worker's Node, or by the control plane's listing of the cluster's workers at the rotation's start, which also holds workers without a Node) | under `Automatic` (under `Manual` only reported: `CARotationWaitingForRollout`, until a `spec.rollout.after` after the cutoff) |
| `RolloutRequested` | `spec.rollout.after` has passed and the worker's Node was created before it, or a CA rotation waits for the worker (it was created before the rotation's cutoff) and `rollout.after` is at or after that cutoff | always: under `Manual` the only class that replaces a worker |
| `UpToDate` | none of the above | never |

Every replace sends `update=true`, which brings the worker onto the control plane's minor and, per IBM's CLI reference,
the newest worker fix pack of it: under `Automatic` the pool takes IBM's updates anyway, and under `Manual` CAPIBM
replaces only the workers your `spec.rollout.after` asks for. No replace keeps a worker's version. The
`WorkerReplaceRequested` event names the flag and the class it replaced the worker for.

When several workers are due, CAPIBM picks the next one in its own order, modelled on the order IBM documents for the
workers a pool resize removes but not the same: unhealthy workers first, then a worker whose replace brings it onto the
control plane's minor (a worker a minor behind), then one due for `OperatingSystemChanged`, then the oldest version,
then by zone and worker ID. A worker
that reports no operating system yet (still provisioning) is never due for one. With `spec.operatingSystem` omitted,
workers on another operating system than the pool's are only reported (`OperatingSystemUpdateAvailable`).

Whatever the policy, `status.workersWithUpdateAvailable` (the `Updates` column) counts the workers that are a minor
behind or have another fix pack, `status.workerVersions` counts the workers per IBM version, and
`status.targetWorkerVersion` is the highest `kubeVersion.target` among the pool's workers (it equals the running version
while IBM offers nothing newer); `status.workerOperatingSystems` counts the workers per operating system they run, next
to the pool's `status.operatingSystem`. Cluster API's `MachinePool.status` shows only kubelet versions, never IBM fix
packs. The `Policy` column (`kubectl get ibmcmmp -o wide`) is blank when the policy is omitted, which means `Manual`.

## Rolling workers on request: `spec.rollout.after`

`spec.rollout.after` has the Cluster API MachineDeployment semantics: once the time has passed, **every** worker whose
Node was created before it is replaced, drained, as the pool's `spec.rollout.strategy` says
([Capacity](#capacity-during-a-rollout)), under both policies and also when it is up to date. The replacement comes on
the control plane's minor (confirmed by IBM's IKS API team for `replaceWorker` with `update=true`, observed on IBM Cloud
for the workers a surge adds) and on IBM's newest worker fix pack of it (per IBM's CLI reference for `replaceWorker`
with `update=true`; not yet verified against IBM Cloud for the workers a surge adds, which CAPIBM gives back when they
come on an older one, `SurgeNotApplied`). It is the only way the workers of a `Manual` pool are replaced: to take a newer minor or fix pack, to move them to a new `spec.operatingSystem`, and for a
[CA rotation](./kubeconfig-and-security.md#ca-rotation) of the control plane, for which you set it to a time after the
rotation's cutoff (the pool's `CARotationWaitingForRollout` message names it). Workers created after that time are
never replaced because of it. An `Automatic` pool needs no `rollout.after` for any of these: CAPIBM replaces its
workers through the same drained path. With a CA rotation or a change of the operating system and `rollout.after` at
once, a worker is replaced once.

Things to know about the comparison:

* It uses the `creationTimestamp` of the worker's **Node** in the workload cluster (IBM's worker record has no creation
  time), so it needs the connected workload cluster; while it is not connected, `WorkersUpToDate` says
  `WaitingForWorkloadCluster` and nothing is replaced. That holds for a replacement whose drain had already started,
  too, once its drain time limits have run out: when only `rollout.after` asks for the worker (under `Manual` that is
  every replacement), its IBM call waits until the workload cluster is back and shows the Node older than
  `rollout.after`; otherwise CAPIBM gives the replacement up there. Since CAPIBM never clears the field, a `rollout.after`
  left from an earlier rollout never replaces a worker without that check.
* A worker without a Node (still joining, or its Node object deleted) is not replaced, and a Node that registers again
  gets a new timestamp and escapes the rollout. The one exception is a CA rotation that waits for the workers, with
  `rollout.after` at or after its cutoff: a worker the control plane's listing at the rotation's start holds was created
  before the cutoff, so before `rollout.after`, and is replaced also without a Node (IBM's rotate counts it).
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
the `MinorUpdateAvailable` or `PatchUpdateAvailable` message then says "spec.rollout.after rolls them at \<time\>"
(`CARotationWaitingForRollout`: "spec.rollout.after replaces them at \<time\>"). When the time has passed but the
workers with an update joined after it, the message says "spec.rollout.after \<time\> has passed and rolls only workers
whose Node is older: set a later time to roll them, ..." (`CARotationWaitingForRollout`: "spec.rollout.after \<time\>
lies before the cutoff: set spec.rollout.after to a time after \<cutoff\> ...").

## Capacity during a rollout

How CAPIBM replaces the due workers is the pool's `spec.rollout.strategy`, Cluster API's MachineDeployment rollout
strategy ([Rolling update strategy](./worker-pools.md#rolling-update-strategy)). By default (`maxSurge: 1`,
`maxUnavailable: 0`, MachineDeployment's defaults) a rollout **surges**: CAPIBM first grows IBM's pool by one worker in
every zone, waits until the new workers are deployed, healthy and their Nodes `Ready` for `minReadySeconds`, and only
then drains and removes the due workers by name, so the pool never runs below its size and no rollout leaves a gap.
The growth needs IBM quota and a free subnet address for `status.rollout.maxSurgePerZone` more workers per zone
(`cx2.2x4` on IKS, `bx2.4x16` on ROKS in the examples). On IKS a 1-worker zone is expected to keep an Ingress ALB
replica on the new worker during the drain, so that the drain needs no `nodeDrainTimeoutSeconds` (not yet verified
against IBM Cloud: no e2e lane drains a 1-worker zone under the surge yet).

With `maxSurge: 0` and `maxUnavailable` at least 1 a rollout replaces **in place** (`replaceWorker` with
`update=true`). A replacement then removes the worker before the new one exists (IBM deletes, then creates), so for
that time the pool, and the cluster, has one worker less for each worker replaced at once. CAPIBM replaces up to
`maxUnavailable` due workers at once, one worker of each zone before a second worker of any zone and the zones with
the most due workers left first, with one `replaceWorker` each in the same reconcile, and starts the next batch once
every replacement is deployed and `Ready` for `minReadySeconds`. IBM took two `replaceWorker` calls on one pool at
once, in one zone and in two (observed on IBM Cloud 2026-11-29 on IKS: two calls in the same millisecond were both
accepted and both workers replaced in their zones; IBM deleted the second worker around when the first was gone, so a
batch of two took about 5 minutes against about 4 for one). More than two calls at once, and concurrent calls on ROKS,
are not verified against IBM Cloud yet; a call IBM does not take is reported with IBM's code and sent again once 3
minutes have passed and no worker of the cluster is changing, so an IBM limit would only make a batch slower. CAPIBM
does **not** hold a replacement for IBM's cluster minimum (1 worker on IKS,
2 on ROKS): a replace keeps the pool's size, and IBM does not apply its minimum to it (confirmed by IBM's IKS API team).
What the in-place gap means for small clusters:

* A **1-worker IKS** cluster has **no worker** while IBM replaces its only one: every pod, the Ingress ALB and the
  cluster DNS included, is down until the new worker is `Ready`; IBM reports a cluster without workers as `warning`,
  "No Workers" (observed on IBM Cloud). Its drain also needs `nodeDrainTimeoutSeconds` (below): IBM's ALB budget refuses
  the eviction of the one ALB replica that runs, so without a time limit the drain stays `DrainBlocked`.
* A **2-worker ROKS** cluster (for example `managed-roks-single-zone`) runs on **1 worker** while IBM replaces the
  other. The OpenShift router and the other platform components that spread their replicas over the workers run with
  one replica less meanwhile, and their PodDisruptionBudgets may refuse an eviction on so small a cluster (not verified
  yet); a refused eviction holds the drain in `DrainBlocked`, as on any cluster.
* The minimum still holds every **removal**: a scale-down and a pool deletion wait in `WaitingForClusterMinimum` while
  the ready workers left would be below it (IBM refuses those with `E1437`). Should IBM ever refuse a replacement with
  `E1437`, it holds the same way, with the drained Node cordoned (`WorkersUpToDate=False`, reason
  `WaitingForClusterMinimum`: "IBM refused the replace because the cluster would fall below its minimum workers (E1437),
  which IBM does not apply to a replace ..."), and CAPIBM asks again at most every 3 minutes.

Expect a surge cycle to take about 4.5 minutes for IBM's growth, plus `minReadySeconds`, the drain, about a minute for
IBM's removal, and two 3-minute settle waits; a cycle replaces up to `maxSurgePerZone` due workers per zone (plus
`maxUnavailable` more across the pool). IBM listed a growth's workers within a second of its answer and had them
deployed and their Nodes `Ready` after about 4 minutes on IKS and 6.5 minutes on ROKS (observed on IBM Cloud
2026-11-29). An in-place rollout of N workers takes roughly N / `maxUnavailable` × (drain time + 6 minutes).

On IKS, a worker drains only while its zone holds at least **2 workers** of any pool. Each zone's Ingress ALB runs 2
replicas, at most one per worker ([Topology](./topology.md#ibms-ha-topology-3-zones--2-workers-per-zone)), and IBM's
PodDisruptionBudget for it keeps one available: in a zone with 1 worker only one replica runs, its eviction is refused,
and the drain stays `DrainBlocked` ("... the disruption budget public-cr\<cluster ID\>-alb1 needs 1 healthy pods and has
1 currently") until you set `nodeDrainTimeoutSeconds` in the `MachinePool`'s `spec.template.spec.deletion`
([drain settings](./worker-pools.md#drain-settings)). The default surge adds a second worker to such a zone before the
drain, which is expected to avoid this (not yet verified against IBM Cloud); on the in-place path set the time limit, or
first add a second pool with a worker in each of its zones. The same holds for an in-place batch that takes every worker
the cluster has in a zone, for example `maxUnavailable: 2` on a single-zone pool of 2 workers: both ALB replicas are
evicted from cordoned Nodes, the first one finds no Node of its zone to run on, and the second eviction is refused.
CAPIBM spreads every batch over the zones so that this happens only when `maxUnavailable` is larger than the number of
zones that still have due workers: on a pool of three zones with 2 workers each, `maxUnavailable: 2` replaces workers of
two different zones in every batch.

### Deployment knobs in CAPIBM and at IBM

| Deployment / MachineDeployment | CAPIBM | IBM calls |
|---|---|---|
| `strategy.type: RollingUpdate` | `spec.rollout.strategy.type` (the only value; omitted means it) | - |
| `strategy.type: Recreate` | `maxSurge: 0`, `maxUnavailable: 100%` | `replaceWorker` for every due worker, all at once (one batch) |
| `strategy.type: OnDelete` (MachineDeployment) | `spec.workerUpdates.policy: Manual` | none until `spec.rollout.after` |
| `maxSurge` | per **zone**, rounded up against the workers per zone; default 1 | `resizeWorkerPool` up, `removeWorker` per victim, `resizeWorkerPool` back |
| `maxUnavailable` | across the pool, rounded down; default 0 | extra `removeWorker` calls in a surge cycle, or that many `replaceWorker` calls at once in place |
| both 0 | rejected by the API; values that only resolve to 0 make `maxUnavailable` 1 | - |
| `minReadySeconds` | `MachinePool` `spec.template.spec.minReadySeconds` | - |
| `progressDeadlineSeconds` | none: `WorkerOperationStuck` reports, IBM retries; a surge worker not available, or a zone without one, after 60 minutes is given back (`SurgeWorkerStuck`); a refill not done 60 minutes after the resize back ends the cycle (`SurgeRefillIncomplete`) | - |
| `rolloutAfter` | `spec.rollout.after` | - |
| revision history, rollback | none | - |

## Progress and blockers

A surge cycle reports its own steps on `WorkersUpToDate`: `Surging` while IBM grows the pool and the new workers come
up (the message names the sizes, the workers it waits for, from 3 minutes after the resize a new worker IBM still lists
`provision_pending` (as IBM does for a subnet without free addresses), and a zone that has not got its new worker yet;
`AutoRebalanceDisabled` when IBM's auto-rebalance is off in such a zone, which keeps IBM from adding a worker there),
then the drain and removal steps (`DrainingNode`, `ReplacingWorker`), `SettlingPoolSize` while it resizes the pool back
to its base, and `WaitingForReplacement` while IBM re-creates the workers `maxUnavailable` let it remove and the workers
the cycle created become available. A cycle never waits for a worker it did not create: one that breaks during the
cycle holds the next cycle (`WorkersNotReady`), or is replaced by it when it is due. A refill IBM has not finished 30
minutes after the resize back is reported (`ReplacementNotCreated`), and after 60 minutes the cycle ends with the
Warning event `SurgeRefillIncomplete` naming the zones and workers, and releases the Cluster's disruption token; the
next cycle starts once the zones hold their size again. `status.rollout` counts the progress: `dueWorkers` (kept at
its last count while the workload cluster is not connected and the due workers need the Nodes' creation times),
`surgeWorkers` (the cycle's new workers), `removedWorkers` (the due workers the cycles of the latest rollout removed)
and `completedCycles` (the cycles of the latest rollout that removed due workers), next to the resolved
`maxSurgePerZone` and `maxUnavailable`; the last two restart at 0 when a rollout begins and keep their values once it
has ended, so after a rollout of 2 workers per zone in three zones they read 6 and 2. A rollout begins when workers
become due after none were, also while a scale-down of the pool is in flight; workers that become due during a surge
cycle or an in-place replacement join the rollout that runs it. The messages name the cycle in
flight by its number and count the replaced workers against the desired ones ("rolling update of pool workers, cycle
2 (replaced 3 of 6): ..."), never the new workers IBM added for the cycle, and between two cycles they name the cycles
so far and the next one ("rolling update of pool workers, replaced 3 of 6; 1 rolling update cycle so far; cycle 2
waits: ..."). The `SurgeCompleted` event of every cycle carries the same number, so a rollout of 2 workers per zone
with the default strategy shows cycles 1 and 2; the `SurgeRequested` event of a cycle's growth carries it too, emitted
when IBM accepts the growth or, when IBM's answer did not say whether it took the request, once IBM's pool shows the
size (a growth whose request sent again IBM refused before its pool showed the first has none). What holds the surge
path is in
`status.rollout.surgeHold` and on `WorkersUpToDate`: `SurgeRefused` (IBM refused the growth, with IBM's HTTP status,
code and description, or its pool did not show the growth after 4 requests, whether IBM's answers to them were lost
or IBM accepted them, with IBM's latest answer; the cycle ends and releases the Cluster's disruption token), `SurgeWorkerFailed` and `SurgeWorkerStuck`
(a new worker failed, or an hour after the growth a new worker was not available or a zone had none; the cycle gave its
new workers back; a subnet without free addresses ends here, because IBM keeps such a worker `provision_pending` and
never fails it, and the message then carries IBM's `lifecycle.message` and `messageDetails`), `SurgeNotApplied` (IBM created
the new workers on an older fix pack than the newest when the cycle began, or on another operating system than a
replacement gives), `SurgeExceedsPoolLimit` (not even one more worker per zone fits the 500 workers a pool can list),
`WaitingForPoolSize` (IBM's pool is not at the size the cycle expects) and
`SurgeNotSupported`. CAPIBM asks again 3, 6, 12, 24, 48, then every 60 minutes, or at once after a change of
`spec.rollout`, `spec.workerUpdates.policy` or `spec.operatingSystem`, and never switches to the in-place path on its
own ([Troubleshooting](./troubleshooting.md#a-rolling-update-does-not-surge)). A cycle waits with `WorkersNotReady`
when removing a due worker would leave fewer available workers than the desired workers minus `maxUnavailable` (a
worker that is not due became unavailable); its new workers stay up and the Cluster's disruption token is released
meanwhile. A worker that never joined the cluster as a Node and that a CA rotation replaces does not count among the
desired workers there: it never held capacity. Once a cycle has removed a worker the pool had, the bound holds for its later removals of its
own new workers too, so a new worker that turns unavailable after the cycle removed the worker it replaces keeps
another new worker in place until it is available again.

While a rollout runs, `WorkersUpToDate` carries the step (`DrainingNode`, `ReplacingWorker`, `WaitingForReplacement`)
or `RollingOut` between workers, with a message such as "replaced 2 of 6; ...". During a change of the pool's
operating system the message also counts the workers left: "replaced 2 of 6 (4 workers still run another operating
system than the pool's UBUNTU_24_64); ...". It waits with the reasons of the
[disruption checks](./worker-pools.md#one-disruption-at-a-time) (`WaitingForSettledCluster`,
`WaitingForDisruptionToken`, `WaitingForClusterState`, `WaitingForWorkloadCluster`), and reports `AutoRebalanceDisabled`
(IBM auto-rebalance is off in the worker's zone, so IBM would create no replacement; fix: `ibmcloud ks worker-pool
rebalance`; checked before the drain and again right before the call, which then holds with the drained Nodes
cordoned), `ReplacementNotCreated` (IBM has created no replacement 30 minutes after CAPIBM's `replaceWorker` call)
and `WorkerOperationStuck` (60 minutes after the call IBM still has not removed the old worker, or a worker of the
Cluster stays in a changing state; a replacement that IBM created but is still provisioning shows
`WaitingForReplacement`, naming it). Both only report: the replacement keeps waiting, because IBM retries a worker that
is not in a definitive failed state until it recovers. A
replacement also waits to start, with `WorkersNotReady` naming the worker, while another
worker of the pool is not deployed, healthy and `Ready` for `minReadySeconds`, for example one IBM failed to provision:
a replacement completes only once every worker of the pool is, so it never starts next to a worker it would wait for
indefinitely, and such a worker holds this pool's rollout without holding the disruption token of the other pools.
Repair or replace that worker (`ibmcloud ks worker replace`). If a rollout is no longer wanted before CAPIBM's IBM call
(the policy set back to `Manual` for a worker that CAPIBM replaces for its minor, fix pack, operating system or a CA
rotation and that no `spec.rollout.after` asks for, or `spec.rollout.after` removed or moved into the future, for
example), CAPIBM uncordons what it cordoned and stops, as soon as it can reach the workload cluster (a replacement of a
`Manual` pool makes no IBM call before that); so it does after a call that IBM refused,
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
