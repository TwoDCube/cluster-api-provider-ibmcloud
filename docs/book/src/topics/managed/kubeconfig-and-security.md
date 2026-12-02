# Kubeconfig and security

## The kubeconfig Secret

The control plane writes the Cluster API kubeconfig Secret:

* name `<cluster>-kubeconfig` in the Cluster's namespace, type `cluster.x-k8s.io/secret`, label
  `cluster.x-k8s.io/cluster-name`, key `value`;
* a controller owner reference to the `IBMCloudManagedControlPlane`, so it is garbage-collected with the control plane
  and `clusterctl move` carries it along;
* contents: one cluster, one user, one context. The server is IBM's control plane URL, or the URL that
  [`spec.endpoints.management`](#the-management-endpoint) selects. The user holds IBM's **admin client
  certificate** and key inline (`client-certificate-data`, `client-key-data`), on IKS **and** ROKS. IKS kubeconfigs
  embed the cluster CA; ROKS kubeconfigs embed none, because the ROKS control plane serves a publicly trusted
  certificate (except through IBM's shared private host `c<NNN>.private...`, see [below](#the-management-endpoint)). No
  token, `exec` plugin, file path or `insecure-skip-tls-verify` is ever written.

CAPIBM fetches the credential from IBM's admin kubeconfig API and **verifies** every new kubeconfig (a
SelfSubjectReview and `/version` against the control plane) before it writes it; a credential that fails never replaces
a working one (`KubeconfigReady=False`, reason `VerificationFailed`). The control plane is initialized only after a
verified Secret exists, so Cluster API, `clusterctl get kubeconfig` and `clusterctl move` always see a working one.

ROKS clusters use the same IBM admin client certificate as IKS clusters; there is no other credential type.

### What the admin certificate is

* Subject `O=ibm-admins, CN=KubeCert#<caller-iam-id>`; the Kubernetes groups are `ibm-admins` and
  `system:authenticated`. It is **cluster-admin**.
* It is valid for **two years** from its first fetch, and IBM returns the **same** certificate on every later fetch
  until 15% of its lifetime is left (about 110 days for a two-year certificate); from then on IBM issues a new one
  (confirmed by the IKS API team), or a CA rotation (see [below](#ca-rotation)).
* It keeps working after the IAM credentials that fetched it are removed or rotated.

### Refresh

CAPIBM refreshes the credential only when there is a reason, never per reconcile:

* when the Secret is missing or IBM's control plane URL changed;
* at every step of a CA rotation of the cluster ([below](#ca-rotation));
* after the stored credential is answered with 401 (with a backoff from 1 to 10 minutes);
* once 15% of the certificate's lifetime is left (about 110 days before a two-year certificate expires), the point
  from which IBM issues a new one. An earlier fetch would only return the stored certificate.

When IBM returns the certificate already stored, nothing is written except the `refresh-checked-at` annotation, and the
next attempt is a day later. Once 10% of the lifetime is left (about 73 days before a two-year certificate expires)
and IBM still serves the same certificate after about 36 daily attempts, CAPIBM keeps `KubeconfigReady=True`, warns in
the message and emits the Warning event `AdminCertificateExpiring`: contact IBM support, or rotate the cluster CA, which
re-issues the certificate. Both points are shares of the certificate's lifetime, so they also hold for a certificate
with a shorter lifetime. The CA is re-read every 12 hours and before it expires. Every steady reconcile also probes the
stored Secret; a probe failure makes `Available` `False` (`WorkloadAPIUnreachable`).

### CA rotation

Rotating the cluster CA is how you revoke every credential the old CA issued, the admin certificates included. You ask
for it declaratively, and CAPIBM carries out IBM's steps; you never run `ibmcloud ks cluster ca create` or
`ibmcloud ks cluster ca rotate`. CAPIBM replaces the workers of pools whose `spec.workerUpdates.policy` is `Automatic`
itself; the workers of a `Manual` pool (the default) are replaced when you set that pool's `spec.rollout.after`, because
Manual stays manual (step 2 below):

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1alpha1
kind: IBMCloudManagedControlPlane
spec:
  certificateAuthority:
    rotateAfter: "2026-11-27T09:00:00Z"
```

or, for a running cluster, `kubectl patch ibmcloudmanagedcontrolplane <name> --type merge -p
'{"spec":{"certificateAuthority":{"rotateAfter":"'$(date -u +%Y-%m-%dT%H:%M:%SZ)'"}}}'`.

**What the field means.** Once `rotateAfter` has passed, CAPIBM makes sure that the cluster's current CA was created at
or after it and that the old CA has been removed. A cluster IBM created at or after `rotateAfter` already has a newer CA
and is not rotated, so a template may carry the field (a CA rotation someone else starts on such a cluster later is not
CAPIBM's, see below). A later time asks for another rotation; a time in the future
schedules one (`CertificateAuthorityUpToDate` is `True`, `RotationScheduled`, until then). Removing the field stops CAPIBM
at the next step boundary: it sends nothing more, and IBM finishes the step it runs on its own.

**What CAPIBM does**, with IBM's two steps and a drained replacement of every worker in between:

1. It asks IBM for a new CA (`createCA`; IBM's `ca create`). IBM creates it and refreshes the control plane, which takes
   30 to 50 minutes; IBM reports the control plane as `updating` meanwhile, but it stays usable. At its first look at
   that step (seconds after its own request) CAPIBM lists the cluster's workers once and records the listing
   (`status.certificateAuthority.rotation.workers`): IBM reports no creation date for a worker, and the listing tells
   which workers IBM had created when the rotation began.
2. Once IBM reports the new CA ready (`ready_for_rotation`), every worker of the Cluster's IBMCloudManagedMachinePools
   that IBM created before its create step ended (the cutoff, `replaceWorkersCreatedBefore`, IBM's `actionCompletedDate`)
   must be replaced, so that it carries certificates of the new CA. IBM's own check counts every worker IBM lists, also
   one that never joined the cluster as a Node (confirmed by IBM's IKS API team), and also one IBM created during the
   create step: a worker a resize created 3 minutes after the step began kept IBM's rotate refused until it was removed
   (observed on IBM Cloud 2026-11-29). So CAPIBM replaces the workers IBM created before the step ended, which covers
   a worker that a scale-up, an autoscaler or another rollout created during the 30 to 50 minutes of the step. CAPIBM
   counts a worker as created before the cutoff when its Node is older or when the listing holds it; a worker IBM
   created later (a replacement, a scale-up after the step) is not replaced for the rotation. A worker IBM created during
   the step after CAPIBM's listing and whose Node joined only after the step ended, or never, is not counted; should IBM
   count it, IBM refuses the rotate with `Effc1`, which the condition quotes (see
   [Troubleshooting](./troubleshooting.md#the-ca-rotation-does-not-finish)). A worker that never joined is replaced too, first of
   its pool, because it adds no capacity, and no replace of the pool waits for such a worker, so several of them in one
   pool do not hold each other, unless IBM is still changing it: one IBM keeps `provision_pending` (no free address in
   its subnet, for example) holds every worker removal of the cluster, and so the rotate, until IBM settles it
   ([Troubleshooting](./troubleshooting.md#the-ca-rotation-does-not-finish)). A *replacement* that never joins is different: an in-place replace (`maxSurge: 0`)
   waits until its Node is Ready, which holds the pool's other replacements and the rotate, and CAPIBM does not replace
   it again on its own; a surge cycle gives its new workers back an hour after the growth (`SurgeWorkerStuck`) and
   grows the pool again with backoff, so the rotate waits as well (see
   [Troubleshooting](./troubleshooting.md#the-ca-rotation-does-not-finish)). Each replacement runs as its pool's
   [`spec.rollout.strategy`](./worker-pools.md#rolling-update-strategy) says, drained like a
   [`spec.rollout.after`](./upgrades.md#rolling-workers-on-request-specrolloutafter) rollout (the Eviction API with
   PodDisruptionBudgets, `minReadySeconds`), one pool of the Cluster at a time (the disruption token). By default a
   surge cycle adds a worker to every zone of the pool, waits until it is Ready, then drains and removes the old workers
   by name: the pool never runs short of its workers, and a 1-worker IKS cluster keeps a worker throughout. The new
   workers come on the control plane's minor (observed on IBM Cloud) and, CAPIBM expects, on IBM's newest fix pack of
   it (not yet verified against IBM Cloud). IBM takes the surge's resizes and removals by name during every step of a
   rotation (observed on IBM Cloud 2026-11-29). With `maxSurge: 0` the in-place path replaces the workers
   `maxUnavailable` at a time with IBM's update (`update=true`, onto the control plane's minor and IBM's newest fix pack of it); IBM's cluster minimum
   holds no such replacement, so a 1-worker IKS cluster then has no worker while its only one is replaced (see
   [Capacity](./upgrades.md#capacity-during-a-rollout)). Who starts the replacements is each pool's
   `spec.workerUpdates.policy`'s:
   * **`Automatic`**: CAPIBM replaces the pool's workers on its own. The workers' events and `WorkersUpToDate` name the
     reason, `CARotationRequested`.
   * **`Manual`** (also when the policy is omitted): CAPIBM replaces none of the pool's workers on its own, for the
     rotation neither. The pool reports them, `WorkersUpToDate=False`, reason `CARotationWaitingForRollout`: "2 of 3
     workers of pool default (workers w1, w2) were created before 2026-11-27T09:40:00Z, the cutoff of the control
     plane's CA rotation, which IBM finishes only once they are replaced; under the Manual policy CAPIBM replaces none
     of them on its own: set spec.rollout.after to a time after 2026-11-27T09:40:00Z to replace them, drained, as
     spec.rollout.strategy says, with IBM's update (onto the control plane's minor and IBM's newest fix pack of it), or
     set spec.workerUpdates.policy: Automatic". The time to set it after is the cutoff, or the time of CAPIBM's listing
     when that is later (only when CAPIBM first saw the rotation after IBM's create step, for example after
     `clusterctl move`; the message then names both): the listing places a worker only before its own time, and
     `spec.rollout.after` never replaces a worker IBM created after it. `status.caRotation` counts
     them, and the control plane's
     `CertificateAuthorityUpToDate` names the pool ("\<pool\>: 2 workers, waiting for its spec.rollout.after (Manual
     policy)"), with reason `WaitingForWorkerRollout` while no other pool replaces workers. Set the pool's
     `spec.rollout.after` to a time after the one the messages name, for example now:

     ```console
     kubectl patch ibmcloudmanagedmachinepool my-iks-default -n default --type merge \
       -p '{"spec":{"rollout":{"after":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'"}}}'
     ```

     That rollout replaces every worker whose Node is older (reason `RolloutRequested`), and also every worker the
     rotation counts that never joined the cluster as a Node (IBM's listing places it before the listing's time, so
     before yours), and the rotation goes on once every pool reports none left. Because the replace takes IBM's update,
     a `Manual` pool that lags the control plane moves onto the control plane's minor with it: plan the rotation like
     any rollout of the pool. A `spec.rollout.after` that lies ahead replaces the workers at its time; one before the
     named time does not replace every worker the rotation waits for.
3. Once every pool reports its workers replaced, CAPIBM asks IBM to rotate to the new CA (`rotateCACert`; IBM's
   `ca rotate`). IBM removes the old CA in 30 to 45 minutes, which invalidates every certificate the old CA issued.
4. IBM reports `rotation_complete`; `CertificateAuthorityUpToDate` turns `True` (`RotationComplete`).

A whole rotation takes two to three hours plus the worker replacements (about 6 to 10 minutes per worker, plus the
settle time between disruptions). It disrupts each worker once, like a rollout. CAPIBM refreshes the kubeconfig Secret
at every step, so the Secret keeps working throughout. Events mark the steps: `CARotationCreateRequested`,
`CARotationRotateRequested` and `CARotationCompleted` (Normal), and `CARotationUnmanagedWorkers` (Warning, below).

**Control plane updates.** IBM refuses control plane minor updates while a CA rotation is in progress (it answers
`E27fd`, observed on IBM Cloud) and applies control plane patches during one (confirmed by IBM's IKS API team). So a
minor update that is already in flight (CAPIBM's own request, or one IBM shows with a target on another minor) goes
first: the rotation starts once it has finished (`WaitingForVersionUpdate`, whose message names IBM's refusal). An
update IBM shows without a target, or with one CAPIBM cannot read, holds the start too, because it might be a minor; its
message says that CAPIBM cannot tell. Once the rotation has started, CAPIBM holds a raised `spec.version`
(`VersionUpToDate` `BlockedByCARotation`, whose message names IBM's refusal) and requests it right after the
rotation. A patch IBM applies on its own (a newer target version on the control plane's minor) holds nothing: CAPIBM
asks for a new CA and for the rotate while IBM applies it, and the pools go on replacing workers meanwhile. Whether IBM
takes a CA request while it applies a patch is not yet verified against IBM Cloud: should IBM answer busy (`409`, or
`400` `Ef9cc`), the request took nothing, `CertificateAuthorityUpToDate` is `WaitingForIBM`, and CAPIBM asks again ten
minutes after a `createCA` or five after a `rotateCACert`. Only an update IBM applies that is not a patch (one IBM
shows without a target, for example a refresh) holds the replacements until it has finished. If you raise
`spec.version` together with `rotateAfter` while IBM applies a patch, CAPIBM does not request the minor yet (it waits
for the patch, `UpgradePending`), so no minor is in flight and the rotation starts first; the minor follows right after
`rotation_complete`. Raise `spec.version` first and set `rotateAfter` once `VersionUpToDate` is `True` if you
want the minor before the rotation.

**Cluster states.** The cluster states `warning` and `critical` hold no step of a rotation: IBM takes `createCA` and
`rotateCACert` in both (confirmed by IBM's IKS API team; they tell the health of the workers and the control plane, not a step of IBM's). CAPIBM sends no
CA request while IBM still creates or deletes the cluster or reports `unavailable` or `updating` for an update that is
not a patch (`WaitingForIBM` names the state). In `scaled_down` CAPIBM sends the requests (what IBM answers there is not
known yet) but replaces no worker, as for every worker operation there.

**Other changes of the cluster.** A change of `spec.outboundTrafficProtection` waits while IBM works on a CA step
(`create_in_progress`, `rotating`) and while a CA request CAPIBM has just sent is not shown by IBM yet
(`OutboundTrafficProtectionUpToDate` `WaitingForCluster`); while the pools replace workers (`ready_for_rotation`) it goes
out. When IBM answers a CA request as busy (`E27fd`, `Ef9cc` or another 409, for example while it refreshes the control
plane for another change), or says that the rotation is in another step than the request needs, it took nothing. IBM
answers the latter with a 400 and one of these codes (observed on IBM Cloud 2026-11-29): `E4474` ("Still in phase 1")
and `E0413` ("Still in phase 3") to a `createCA` while IBM creates the new CA or rotates to it, `E1955` to a `createCA`
while IBM waits for the workers, `E0ade` to a `rotateCACert` while IBM still creates the new CA, and `Ed6a3` to a second
`rotateCACert` while IBM rotates; a request sent again after its answer was lost meets them. In both cases `CertificateAuthorityUpToDate` is `WaitingForIBM` with IBM's status, code and
description, and CAPIBM asks again ten minutes after a `createCA` or five after a `rotateCACert`, not an hour later as
after a refusal. The same holds for a 404 although CAPIBM's `GetCluster` found the cluster in the same reconcile (for
example `A0006`, which IBM answered for a `createCA` without the cluster's resource group), a 401, a 429 and another 4xx
CAPIBM has no rule for (a 400, 403 or 422 without one of the codes above or `Effc1` is `RotationRefused`, below):
IBM took nothing, the condition quotes IBM's answer until the next request, and such an answer does not hold the change
of `spec.outboundTrafficProtection` (after a 429, the change waits for IBM's `Retry-After`). A 5xx or a lost answer may
have reached IBM: the condition stays `CreatingCertificateAuthority` or `RotatingCertificateAuthority`, and the change
waits. A change of a
pool's `spec.operatingSystem` and the rotation share the replacements: a worker on another operating system that is older
than the rotation's cutoff is replaced once and comes back on the new CA as well (under `Automatic` by CAPIBM, under
`Manual` by your `spec.rollout.after`).

**IBM pools that no IBMCloudManagedMachinePool manages.** IBM refuses the rotate (`Effc1`) until every worker of the
cluster has been replaced, also workers CAPIBM does not manage. CAPIBM starts and drives the rotation anyway, because a CA
rotation can be urgent: it names each such pool and its worker count in every `CertificateAuthorityUpToDate` message of
the step (IBM's refusals of the rotate included), emits the Warning event `CARotationUnmanagedWorkers` once per
rotation, and asks IBM to rotate every five minutes once its own pools are done (`WaitingForUnmanagedWorkers`). Replace
those workers (`ibmcloud ks worker replace --cluster <id> --worker <worker>`), or manage the pools with
IBMCloudManagedMachinePools.

**A rotation started outside CAPIBM.** If someone ran `ibmcloud ks cluster ca create` (or `ibmcloud oc`), IBM shows the
rotation, and what CAPIBM does depends on whether `rotateAfter` asks for it:

* Without `rotateAfter`, CAPIBM drives nothing and tells you how to let it finish the rotation: set `rotateAfter` to the
  start of that rotation, which the message names. The workers are then replaced as in step 2, and CAPIBM rotates.
* With a `rotateAfter` that the cluster's CA had not satisfied when the rotation began, CAPIBM finishes the running
  rotation (IBM takes no new one while it runs). When the rotation began before `rotateAfter`, CAPIBM then starts
  another, which needs every worker replaced again; the message says so, and setting `rotateAfter` to the running
  rotation's start accepts it instead.
* With a `rotateAfter` that was already satisfied when the rotation began (by the cluster's creation, for example from a
  template that carries the field, or by an earlier rotation), the rotation is not CAPIBM's: CAPIBM replaces no worker
  and sends nothing for it, so that nobody's credentials of the old CA stop working without a request.
  `CertificateAuthorityUpToDate` stays `True` (`RotationComplete`) and names the start to set `rotateAfter` to, which
  makes CAPIBM finish it.

A time earlier than the named start is not the same: a `rotateAfter` the cluster's creation or the previous rotation
already satisfies does not ask for this rotation.

How the steps show:

| IBM status | What happens | CertificateAuthorityUpToDate | KubeconfigReady | Control plane updates | Poll |
|---|---|---|---|---|---|
| empty | no CA rotation was ever started | `True` (`NoRotationRequested`, `RotationScheduled`, `RotationComplete` for a newer cluster) or `False` `CreatingCertificateAuthority` once CAPIBM asks (or `WaitingForVersionUpdate`, `WaitingForIBM`, `RotationRefused`); `Unknown` `UnknownRotationStatus` when IBM reported a step before (IBM's error path) | from the probe | allowed | steady |
| `create_in_progress` | IBM creates the new CA and refreshes the control plane (30 to 50 minutes); CAPIBM lists the cluster's workers once; worker replacements wait (`WaitingForControlPlaneUpgrade`) | `False` `CreatingCertificateAuthority` | from the probe, note `CARotationInProgress`; a failure is `Unknown`, `CARotationInProgress` | held (`BlockedByCARotation`) | every minute |
| `ready_for_rotation` | the new CA is in use; the workers are replaced (by CAPIBM in `Automatic` pools, by `spec.rollout.after` in `Manual` ones), then CAPIBM asks IBM to rotate | `False` `ReplacingWorkers` (also while a listing of the pools fails: the pools go on replacing; and while CAPIBM still lists the cluster's workers for a rotation whose create step it did not see, or that listing fails: the pools replace no worker for the rotation until it is on record), `WaitingForWorkerRollout` while only `Manual` pools that wait for their `spec.rollout.after` are left, then `RotatingCertificateAuthority`; `WaitingForUnmanagedWorkers` or `WaitingForIBM` while IBM answers `Effc1` or its state holds the rotate | from the probe, note `CARotationWaiting`; a failure is `False` | held | steady |
| `rotating` | IBM removes the old CA (30 to 45 minutes, about 50 when IBM first finishes a refresh of the control plane it was running when CAPIBM asked, observed on IBM Cloud 2026-11-29); certificates it issued stop working; worker replacements wait | `False` `RotatingCertificateAuthority` | from the probe, note `CARotationInProgress`; a failure is `Unknown`, `CARotationInProgress` | held | every minute |
| `rotation_complete` | done; IBM keeps this status until the next rotation | `True` `RotationComplete` when the request is satisfied; otherwise (a `rotateAfter` later than the last rotation's start) `False` `CreatingCertificateAuthority` once CAPIBM asks for the next rotation, or `WaitingForVersionUpdate`, `WaitingForIBM` or `RotationRefused` while something holds that request | from the probe | allowed | steady |
| any other value | a status CAPIBM does not know; CAPIBM sends nothing | `Unknown` `UnknownRotationStatus` | from the probe, note `CARotationStatusUnknown` | held | steady |

The rows show a rotation CAPIBM drives. For one it does not drive (no `rotateAfter`, or one that began after the request
was satisfied, see above), `CertificateAuthorityUpToDate` stays `True` (`NoRotationRequested` or `RotationComplete`) in
every step and, until IBM rotates, names the start to set `rotateAfter` to; control plane updates are held all the same.

While IBM creates the new CA or rotates to it, IBM reports the control plane as `updating` ("Refresh in progress."), but
the control plane stays usable: `Available` stays `True`, and CAPIBM keeps probing and refreshing the kubeconfig. CAPIBM
fetches the CA and the credential again at every step change (the `ca-rotation-marker` annotation records the step and
IBM's two dates). At `ready_for_rotation` that is an admin certificate of the new CA, which keeps working through the
rotate and after it; after the rotation the Secret carries the new CA on its own. If IBM answers an empty status after a
step was recorded (an error IBM only logs), CAPIBM keeps the recorded step and refreshes nothing, and sends no CA
request (`CertificateAuthorityUpToDate` `Unknown`) until IBM reports the status again; a credential that stops
working is still refreshed after a 401.

CAPIBM records the rotation in `status.certificateAuthority.rotation`: the `rotateAfter` it serves, when IBM's create
step began (`startTime`), CAPIBM's requests (`createRequestTime`, `createAttempts`, `rotateRequestTime`), the worker
cutoff (`replaceWorkersCreatedBefore`, the end of IBM's create step, recorded only together with the listing), IBM's
listing of the cluster's workers (`workers`: when and in which step CAPIBM listed them, and their IDs), the completion (`completionTime`) and IBM's last step. A
request is written before it is sent, so a request whose answer was lost is not sent again for ten minutes (the create)
or five (the rotate), and neither is a request IBM refused in a way CAPIBM retries on its own (`WaitingForIBM`, above);
a request IBM refused with HTTP 403, 400 or 422 (`RotationRefused`, which names IBM's code and description) is sent
again an hour later, or at once after a change of the spec, also within those ten or five minutes, because a refused
request is not in flight. While such a hold lasts, the condition reports IBM's answer to that request, also when IBM's
state changes in between. Until IBM shows the create step of a new rotation, the record keeps the start of the last one,
so a request IBM refused, lost or does not show yet never counts as satisfied by the rotation before it. After
`clusterctl move` the record starts empty and CAPIBM derives it again from IBM; for a rotation IBM already shows
completed, IBM's rotate request date stands in for the create's start. A rotation whose create step CAPIBM did not see
(after such a move, or while it was not running) is listed once IBM waits for the workers (`workers.step`
`ready_for_rotation`), before the pools get the cutoff; that listing counts only the workers that never joined, and every other worker counts by its
Node, so that workers replaced before the move are not replaced again. A worker IBM was creating when that rotation
began and whose Node joined after the cutoff is then missed: IBM refuses the rotate with `Effc1`, which the condition
quotes. Replace that worker: set its pool's `spec.rollout.after` to a time just after its Node's `creationTimestamp`,
which replaces only workers whose Node is older. Move a Cluster between management clusters before or after a rotation,
not during one.

The steps, timings and IBM's answers to the requests were observed on IBM Cloud on IKS 1.36 and ROKS 4.22 (2026-11-26).
Which date IBM's check compares the workers with, that it counts the workers that never joined, that `warning` and
`critical` hold no request, and that IBM applies patches and refuses minor updates during a rotation were confirmed by
IBM's IKS API team. A kubeconfig
copied out of the Secret before the rotation (more precisely, before CAPIBM's refresh at `ready_for_rotation`) holds a
certificate of the old CA and stops working during `rotating`: on IKS it fails TLS verification ("certificate signed by
unknown authority"), on ROKS it is rejected with 401. A copy taken at or after `ready_for_rotation` keeps working. Fetch
it again from the Secret.

`KubeconfigReady` is `Unknown` during a step only for a failure, so that a failure IBM's refresh of the control plane
may cause does not report the kubeconfig as broken. `Available` still reports the probe: when the stored kubeconfig
fails the probe, `Available` is `False` (`WorkloadAPIUnreachable`) and the control plane's `Ready` is `False` too; when
only a refresh fails and the stored kubeconfig still passes, `Available` stays `True` and `Ready` is `Unknown`.
`CertificateAuthorityUpToDate` is not part of `Ready`: a rotation in progress is progress, not a failure.

### When IBM moves the control plane

IBM never gives a control plane URL to another cluster, but it can change a cluster's own: in some regions a ROKS
control plane moves from a NodePort to port 443 when it goes from 4.21 to 4.22
([Upgrades](./upgrades.md#when-the-update-moves-the-control-plane-to-port-443-openshift-422)). CAPIBM reads the control
plane URL on every reconcile and then:

* moves `IBMCloudManagedControlPlane.spec.controlPlaneEndpoint` to the new address at once and emits the Normal event
  `ControlPlaneEndpointChanged` (the field always follows IBM's control plane URL, so a value written by anyone else is
  set back too; the event says that IBM moved the control plane only when CAPIBM's own Secret still names the old
  address);
* fetches IBM's admin kubeconfig again (and the cluster CA when the cluster-CA trust mode is tried), builds a kubeconfig
  for the new address, and writes it only once it passed the check, with the flavor's trust mode or the other one (the
  certificate of the new hostname decides; on IBM Cloud the certificate and the admin credential stayed the same, only
  the server changed, and the publicly trusted server certificate lets ROKS's system-roots trust pass without a CA
  fetch). Until then the Secret keeps the old address. IBM makes a moved address answer only some minutes after
  reporting it, so for the first 15 minutes CAPIBM tries again every 30 seconds, and `KubeconfigReady` stays `True`
  with the note `EndpointMoving` while the old address still answers (`False` with "CAPIBM tries again" once neither
  does). After that, `KubeconfigReady` is `False` with a message that starts "IBM moved the API server of cluster
  \<id\> from \<old\> to \<new\>" and, when the management cluster cannot reach the new address, says which TCP port to
  allow to which host;
* never modifies a user-provided Secret, and adds the note `ServerNotControlPlaneURL` to `KubeconfigReady` while its
  server is none of the addresses IBM reports for the cluster (its control plane URL, its service endpoint URLs and its
  virtual private endpoint URL);
* leaves the `Cluster` alone. Cluster API copied the endpoint into the `Cluster` once and never updates it, so a `True`
  `KubeconfigReady` carries the note `EndpointChanged`: "IBM serves the API server at \<new\> and
  spec.controlPlaneEndpoint follows it, but Cluster \<name\> keeps spec.controlPlaneEndpoint \<old\>, because Cluster API
  copies the endpoint only once; ...". Cluster API reaches the workload cluster only through the Secret, so the old
  value matters only to tools that read the `Cluster`'s field; removing the field from the `Cluster` makes Cluster API
  copy the current one ([how](./upgrades.md#the-clusters-endpoint-after-a-control-plane-move)).

Two spellings of one address are the same address: `https://<host>` and `https://<host>:443` change nothing.

### Annotations on the Secret

CAPIBM keeps its bookkeeping in annotations with the prefix `ibmcloudmanaged.controlplane.cluster.x-k8s.io/`; none of
them holds secret material:

| Annotation | Meaning |
|---|---|
| `cluster-id` | the IBM cluster the credential belongs to; the durable record of the binding that `clusterctl move` carries |
| `account-id` | the IBM account of the cluster, taken from the cluster CRN; named in `IBMClusterNotVisible` messages |
| `server` | the URL the kubeconfig uses: IBM's control plane URL, or the one `spec.endpoints.management` selects |
| `credential-type`, `credential-not-before`, `credential-not-after`, `credential-fingerprint` | the stored certificate |
| `fetched-at`, `refresh-checked-at` | when the credential was fetched, and when a refresh last returned the same one |
| `ca-mode`, `ca-fingerprint`, `ca-not-after`, `ca-fetched-at` | how the control plane's certificate is trusted (cluster CA on IKS, system roots on ROKS, cluster CA on ROKS's shared private host `c<NNN>.private...`) and the stored CA |
| `ca-rotation-marker` | the step of IBM's CA rotation the Secret was built for: `<status>\|<actionTriggerDate>\|<actionCompletedDate>` of IBM's `caCertRotationStatus`; absent while no CA rotation was ever started |
| `kubeconfig-unauthorized-since` | start of a run of 401 answers (RFC 3339); removed on the next successful probe |
| `server-change-seen-at` | when CAPIBM first saw IBM's control plane URL differ from `server` (RFC 3339); the 15 minutes in which a failure of the new address counts as IBM still moving the control plane run from it; removed once the Secret follows |

Do not edit them. A forged value cannot hand out a credential: CAPIBM still checks every candidate cluster and proves
possession before it trusts a `cluster-id` ([Trust model](./trust-model.md)).

## The management endpoint

An IBM control plane has up to three endpoints: its **control plane URL** (the public service endpoint, or on a
private-only cluster a private control plane URL), its **private service endpoint** on IBM's private service network,
and its **virtual private endpoint** (VPE), a gateway IBM puts into the cluster's VPC.
`IBMCloudManagedControlPlane.spec.endpoints.management` selects the one CAPIBM manages the cluster through: the server
of the `<cluster>-kubeconfig` Secret, `spec.controlPlaneEndpoint` (which Cluster API copies into the `Cluster`), and the
address CAPIBM probes. Cluster API and every tool that uses the Secret reach the cluster the same way.

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1alpha1
kind: IBMCloudManagedControlPlane
spec:
  endpoints:
    management: VirtualPrivateEndpoint   # Default (also when omitted), Private or VirtualPrivateEndpoint
```

| Value | URL (IBM's `getCluster` field) | IBM's admin kubeconfig | Trust CAPIBM tries first | The management cluster must |
|---|---|---|---|---|
| `Default` (also omitted) | `masterURL` | default | IKS: the cluster CA; ROKS: the system roots | reach the control plane URL: the internet for a public control plane, private connectivity for a private-only one |
| `Private` | `serviceEndpoints.privateServiceEndpointURL` | `endpointType=private` | IKS: the cluster CA; ROKS: by host, the cluster CA on IBM's shared private host `c<NNN>.private.<region>...`, the system roots on a per-cluster host | reach IBM's private service network: run in IBM Cloud, or connect through a Transit Gateway, a VPN or Direct Link |
| `VirtualPrivateEndpoint` | `virtualPrivateEndpointURL` | `endpointType=vpe` | IKS: the cluster CA; ROKS: by host, as for `Private` (every VPE URL seen is a per-cluster host: the system roots) | run in the cluster's VPC, or in a network connected to it, and be admitted by the security group `kube-vpegw-<clusterID>` that IBM manages for the cluster's VPE gateway |

What CAPIBM does with the choice:

* It reads the selected URL from IBM on every reconcile. It **never falls back** to another endpoint: you chose the
  network path, and another one may not be reachable, or reachable only over a network you did not choose. While IBM
  reports the selected URL as empty (IBM sets the private service endpoint and VPE URLs once the control plane is
  deployed), `KubeconfigReady` is `False` with reason `WaitingForControlPlane` and the message
  "spec.endpoints.management VirtualPrivateEndpoint selects IBM's virtualPrivateEndpointURL, which IBM does not report
  for cluster \<id\> yet ...", `Available` is `False` (`WaitingForIBMCluster`), and CAPIBM checks again every minute; it
  writes no endpoint and no kubeconfig until then.
* It asks IBM for the admin kubeconfig of that endpoint (`endpointType`, as IBM's API documents it), takes the admin
  certificate and key from it, and builds the Secret for the URL `getCluster` reports. If IBM's kubeconfig names another
  server, CAPIBM emits the Warning event `AdminKubeconfigServerDiffers` with both addresses and still writes the Secret
  only once the kubeconfig for the selected URL passed the probe.
* IBM's front end picks the server certificate by host name, so on ROKS the trust depends on the host the selected URL
  names, not only on the endpoint: on a private-only ROKS cluster in eu-de the control plane URL (a private `-e` host)
  and the VPE URL (`<clusterID>.vpe.private...`) serve a publicly trusted certificate, while the private service
  endpoint on IBM's shared host `c<NNN>.private...` serves the cluster's own certificate, which only the cluster CA
  verifies. In regions where IBM moved OpenShift control planes to port 443 (ca-mon, for example) the private service
  endpoint and the VPE are one per-cluster host (`<clusterID>.private...`, after the move `<clusterID>.api.private...`),
  which gets the system roots first whichever value selects it: one host serves one certificate. CAPIBM tries the trust
  of the table first and the other one after a TLS failure, and records the one that passed in the `ca-mode` annotation;
  it never connects without verification.
* When the management cluster cannot reach the selected URL, `KubeconfigReady` is `False` (`EndpointUnreachable`) and
  the message names what that endpoint needs (the table's last column).
* The proof of possession after `clusterctl move` ([Trust model](./trust-model.md)) also goes only to the selected URL.
  While IBM does not report it, the proof cannot run: `IBMClusterProvisioned` is `False` with reason
  `OwnershipNotProven` and the message "... but IBM does not report the cluster's virtualPrivateEndpointURL yet (IBM
  sets it once the control plane is deployed), so the proof has not run. ..." (in deletion, `Deleting` has the same
  reason and keeps the finalizer), and CAPIBM checks again every minute. This is a wait: no new Secret is needed.
* IBM can move an endpoint as it moves the control plane URL (in ca-mon the private service endpoint changed host and
  port on the update from OpenShift 4.21 to 4.22); CAPIBM follows the selected URL the same way
  ([When IBM moves the control plane](#when-ibm-moves-the-control-plane)).

The field is **immutable**: Cluster API copies `spec.controlPlaneEndpoint` into the `Cluster` only once, so the endpoint
is chosen when the cluster is created. Choose it together with
[`spec.endpoints.publicServiceEndpoint`](./creating-a-cluster.md#private-only-clusters): `Private` and
`VirtualPrivateEndpoint` can be set on clusters with and without a public endpoint, but CAPIBM managing a cluster
through them is **not verified** yet (see below). On a private-only IKS cluster `Default` and `Private` are the same
address (IBM's control plane URL is the private service endpoint there). On a private-only ROKS cluster they are two
hosts with different certificates, and both answered from inside the cluster's VPC (raw TLS checks, not CAPIBM). The
values `link` (Satellite) and `vpc` that IBM's API also documents are not offered: CAPIBM manages VPC clusters only.

What was checked on IBM Cloud, and what was not:

* `Default` on public IKS and ROKS control planes and on private-only IKS clusters, managed by CAPIBM: verified.
* The URLs of all three endpoints, for IKS and ROKS: observed in IBM's answers (the VPE URL is a per-cluster host,
  `<clusterID>.vpe.private.<region>.containers.cloud.ibm.com`, in eu-de, and equals the private service endpoint URL in
  ca-mon).
* The certificates of the control plane URL, the private service endpoint and the VPE of a private-only ROKS 4.22
  cluster in eu-de, from inside its VPC: observed as in the table (raw TLS checks, not CAPIBM).
* CAPIBM managing a cluster end to end through `Private` or `VirtualPrivateEndpoint`, IBM's admin kubeconfig for
  `endpointType=private` and `vpe`, the certificate of an IKS VPE, the private service endpoint of a cluster that also
  has a public one, and the certificate of the per-cluster private host in ca-mon: **not verified** yet. The fallback
  to the other trust mode covers a certificate that differs from the table.

## A kubeconfig Secret you provide

A Secret named `<cluster>-kubeconfig` that exists before CAPIBM writes one and whose type is **not**
`cluster.x-k8s.io/secret` is treated as user-provided and never modified. It must carry the
`cluster.x-k8s.io/cluster-name` label and a non-empty `value` key, because Cluster API's ClusterCache reads only labelled
kubeconfig Secrets; otherwise `KubeconfigReady=False`, reason `UserProvidedSecretInvalid`, names what is missing. When
valid, `KubeconfigReady=True`, reason `UserProvidedSecret`, and the control plane is initialized after the Secret's
credential passes the probe.

**Use an inline client certificate.** After `clusterctl move` or a restore, CAPIBM proves which IBM cluster the Secret
belongs to with the Secret's own credential ([clusterctl move](./clusterctl-move.md)). It can do that only with an
inline client certificate and key (`client-certificate-data`, `client-key-data`), as IBM's admin kubeconfig has. A
Secret whose user holds a bearer token (or an `exec` plugin, an auth provider or file paths) cannot be proven: the
control plane stops in `OwnershipNotProven` with a message that a client-certificate kubeconfig (`ibmcloud ks cluster
config --admin`) is needed. To produce one:

```console
ibmcloud ks cluster config --cluster <cluster-name-or-id> --admin
kubectl config view --minify --flatten --context <context-of-that-cluster> > admin.kubeconfig
# check: the user entry has client-certificate-data and client-key-data, and no token
```

`--flatten` inlines certificate files, so the result carries the `*-data` fields.

## Documented deviation from the Cluster API contract

The Cluster API control plane contract says (`control-plane.md`, Cluster API v1.14.0):

> "Important! If a control plane provider uses client certificates for authentication in these Kubeconfigs, the client
> certificate MUST be kept with a reasonably short expiration period and periodically regenerated to keep a valid set
> of credentials available. As an example, the Kubeadm Control Plane provider uses a year of validity and refreshes
> the certificate after 6 months."

IBM's admin certificate is valid for two years from its first fetch, and IBM returns the same certificate on repeated
fetches until 15% of its lifetime is left. CAPIBM can neither shorten IBM's lifetime nor make IBM issue a new
certificate earlier (only a CA rotation does, which you ask CAPIBM for with `spec.certificateAuthority.rotateAfter`), so fetching more often would not
shorten the exposure. It is the one static credential IBM issues for both IKS and ROKS, it works through the public
control plane, and it needs only the role that creating clusters already requires. CAPIBM therefore renews the
certificate as soon as IBM issues a new one (85% of the lifetime, about 620 days of a two-year certificate, instead of
Kubeadm's half lifetime), at every step of a CA rotation and after a 401, verifies every new credential before writing
it, and documents the deviation with these mitigations.

### Mitigations

* **Restrict the cluster API with context-based restrictions.** A CBR rule on the cluster API type (`api-type:cluster`)
  that allows only the management cluster's egress addresses (and the networks your administrators use) makes a leaked
  certificate useless elsewhere
  ([IBM docs](https://cloud.ibm.com/docs/containers?topic=containers-cbr)).
* **Keep RBAC on the Secret tight.** Only the CAPI and CAPIBM controllers and the few people who need cluster-admin
  should be able to read `<cluster>-kubeconfig`; the contract also says the Secret must not be shared. Remember that
  anyone who can create pods or read Secrets in the namespace can read it, and that every fetch that returns a new
  certificate leaves one more valid credential in etcd history, snapshots and backups. Treat backups of the management
  cluster as cluster-admin credentials.
* **CA rotation is the only revocation.** Rotating the cluster CA invalidates every admin certificate the old CA
  issued, that is every one issued before IBM published the new CA during `ca create`, whoever fetched it, also after
  the IAM credentials that fetched it were removed. Set `spec.certificateAuthority.rotateAfter` to now, and CAPIBM runs
  IBM's whole procedure: the new CA, a drained replacement of every worker (CAPIBM's own for `Automatic` pools, your
  `spec.rollout.after` for `Manual` ones), the rotate, and a new credential at each step ([CA rotation](#ca-rotation));
  control plane upgrades wait until IBM reports `rotation_complete` (`BlockedByCARotation`).
* **Never copy the Secret to move a cluster.** Copying it hands over cluster-admin. Use
  [clusterctl move](./clusterctl-move.md).

## No credentials in logs

CAPIBM never logs the kubeconfig or its key. Condition messages carry IBM error **codes** only (for example "IBM code
P4102"); IBM's error descriptions and incident IDs go to the controller log and, for the non-critical errors of a
create, to the `IBMCreateWarnings` events. No message, event or annotation carries an IAM ID, e-mail address or key
fingerprint: messages name the credentials CAPIBM acts as "the CAPIBM controller identity".
