# Kubeconfig and security

## The kubeconfig Secret

The control plane writes the Cluster API kubeconfig Secret:

* name `<cluster>-kubeconfig` in the Cluster's namespace, type `cluster.x-k8s.io/secret`, label
  `cluster.x-k8s.io/cluster-name`, key `value`;
* a controller owner reference to the `IBMCloudManagedControlPlane`, so it is garbage-collected with the control plane
  and `clusterctl move` carries it along;
* contents: one cluster, one user, one context. The server is IBM's control plane URL. The user holds IBM's **admin
  client certificate** and key inline (`client-certificate-data`, `client-key-data`), on IKS **and** ROKS. IKS
  kubeconfigs embed the cluster CA; ROKS kubeconfigs embed none, because the ROKS control plane serves a publicly
  trusted certificate. No token, `exec` plugin, file path or `insecure-skip-tls-verify` is ever written.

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

A CA rotation is started by the cluster's owner, never by CAPIBM: `ibmcloud ks cluster ca create`, then, after every
worker of the cluster was replaced, `ibmcloud ks cluster ca rotate` (`ibmcloud oc` on ROKS is the same command;
[IBM docs](https://cloud.ibm.com/docs/containers?topic=containers-cert-rotate)). IBM refuses the rotate until all
workers are replaced. CAPIBM follows IBM's `caCertRotationStatus` on both IKS and ROKS:

| IBM status | What happens | KubeconfigReady | Control plane updates | Poll |
|---|---|---|---|---|
| empty | no CA rotation was ever started | from the probe | allowed | steady |
| `create_in_progress` | IBM creates the new CA and refreshes the control plane (30 to 50 minutes); worker replacements wait while it does (`WaitingForControlPlaneUpgrade`) | from the probe, note `CARotationInProgress`; a failure is `Unknown`, `CARotationInProgress` | held (`BlockedByCARotation`) | every minute |
| `ready_for_rotation` | the new CA is in use; IBM waits for you to replace every worker and run `ca rotate` | from the probe, note `CARotationWaiting`; a failure is `False` | held, the message says what to run | steady |
| `rotating` | IBM removes the old CA (30 to 45 minutes); certificates it issued stop working; worker replacements wait while IBM refreshes the control plane (`WaitingForControlPlaneUpgrade`) | from the probe, note `CARotationInProgress`; a failure is `Unknown`, `CARotationInProgress` | held | every minute |
| `rotation_complete` | done; IBM keeps this status until the next `ca create` | from the probe | allowed | steady |
| any other value | a status CAPIBM does not know | from the probe, note `CARotationStatusUnknown` | held | steady |

While IBM creates the new CA or rotates to it, IBM reports the control plane as `updating` ("Refresh in progress."), but
the control plane stays usable: `Available` stays `True`, and CAPIBM keeps probing and refreshing the kubeconfig. CAPIBM
fetches the CA and the credential again at every step change (the `ca-rotation-marker` annotation records the step and
IBM's two dates). At `ready_for_rotation` that is an admin certificate of the new CA, which keeps working through your
`ca rotate` and after it, before the rotate stops the old CA's certificates; after the rotation the Secret carries the
new CA on its own. IBM holds control plane updates during a CA rotation (it refuses them with `E27fd`); CAPIBM holds
them too and requests the update once IBM reports `rotation_complete`. If IBM answers an empty status after a step was
recorded (an error IBM only logs), CAPIBM keeps the recorded step and refreshes nothing; a credential that stops working
is still refreshed after a 401.

These steps, timings and answers were observed on IBM Cloud on IKS 1.36 and ROKS 4.22 (2026-11-26). A kubeconfig
copied out of the Secret before `ca create` (more precisely, before CAPIBM's refresh at `ready_for_rotation`) holds a
certificate of the old CA and stops working during `rotating`: on IKS it fails TLS verification ("certificate signed by
unknown authority"), on ROKS it is rejected with 401. A copy taken at or after `ready_for_rotation` keeps working. Fetch
it again from the Secret.

`KubeconfigReady` is `Unknown` during a step only for a failure, so that a failure IBM's refresh of the control plane
may cause does not report the kubeconfig as broken. `Available` still reports the probe: when the stored kubeconfig
fails the probe, `Available` is `False` (`WorkloadAPIUnreachable`) and the control plane's `Ready` is `False` too; when
only a refresh fails and the stored kubeconfig still passes, `Available` stays `True` and `Ready` is `Unknown`.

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
| `server` | the control plane URL the kubeconfig uses |
| `credential-type`, `credential-not-before`, `credential-not-after`, `credential-fingerprint` | the stored certificate |
| `fetched-at`, `refresh-checked-at` | when the credential was fetched, and when a refresh last returned the same one |
| `ca-mode`, `ca-fingerprint`, `ca-not-after`, `ca-fetched-at` | how the control plane's certificate is trusted (cluster CA on IKS, system roots on ROKS) and the stored CA |
| `ca-rotation-marker` | the step of IBM's CA rotation the Secret was built for: `<status>\|<actionTriggerDate>\|<actionCompletedDate>` of IBM's `caCertRotationStatus`; absent while no CA rotation was ever started |
| `kubeconfig-unauthorized-since` | start of a run of 401 answers (RFC 3339); removed on the next successful probe |
| `server-change-seen-at` | when CAPIBM first saw IBM's control plane URL differ from `server` (RFC 3339); the 15 minutes in which a failure of the new address counts as IBM still moving the control plane run from it; removed once the Secret follows |

Do not edit them. A forged value cannot hand out a credential: CAPIBM still checks every candidate cluster and proves
possession before it trusts a `cluster-id` ([Trust model](./trust-model.md)).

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
certificate earlier (only a CA rotation, which the cluster's owner starts, does), so fetching more often would not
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
  the IAM credentials that fetched it were removed. Follow IBM's CA rotation procedure
  (`ibmcloud ks cluster ca create`, then `ibmcloud ks cluster ca rotate`; `ibmcloud oc` on ROKS). IBM's procedure
  replaces every VPC worker between the two commands (IBM refuses the rotate before); with CAPIBM, set
  [`spec.rollout.after`](./upgrades.md#rolling-workers-on-request-specrolloutafter) on each pool to replace them
  drained, once `KubeconfigReady` notes `CARotationWaiting`. CAPIBM follows every step
  ([CA rotation](#ca-rotation)), holds control plane upgrades until IBM reports `rotation_complete`
  (`BlockedByCARotation`) and fetches the new credential at each step.
* **Never copy the Secret to move a cluster.** Copying it hands over cluster-admin. Use
  [clusterctl move](./clusterctl-move.md).

## No credentials in logs

CAPIBM never logs the kubeconfig or its key. Condition messages carry IBM error **codes** only (for example "IBM code
P4102"); IBM's error descriptions and incident IDs go to the controller log and, for the non-critical errors of a
create, to the `IBMCreateWarnings` events. No message, event or annotation carries an IAM ID, e-mail address or key
fingerprint: messages name the credentials CAPIBM acts as "the CAPIBM controller identity".
