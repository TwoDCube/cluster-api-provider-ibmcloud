# Conditions, events and annotations

Condition types and reasons are fixed CamelCase tokens that tooling can match. IBM's own text appears only in
messages, normalised, and an IBM error appears there as its code ("IBM code P4102"), never with IBM's incident ID, which
changes with every answer (it is in the controller log). Messages name the object, the numbers and the fix.

`Deleting` follows the Cluster API v1beta2 polarity: `False` with reason `NotDeleting` while the object has no
deletion timestamp, `True` with the specific reason while it is being deleted. `Paused` is set by Cluster API's
`util/paused` for a paused Cluster (`Cluster.spec.paused` or the `cluster.x-k8s.io/paused` annotation); while paused,
CAPIBM makes no IBM call and writes nothing to the workload cluster.

## IBMCloudManagedControlPlane

| Condition | Status | Reason | Meaning |
|---|---|---|---|
| `Ready` | summary | | of `IBMClusterProvisioned`, `KubeconfigReady` and `Available` |
| `Available` (contract; Cluster API mirrors it to the Cluster's `ControlPlaneAvailable`) | True | `Available` | initialized, the last probe of the stored kubeconfig passed and the IBM cluster exists; IBM's master health is never consulted, because a health other than `normal` does not mean that the master is unusable (IBM's health monitoring may only fail to reach it): a health of `error` or `unavailable` is named in the message ("IBM reports the master health of cluster \<id\> as error; the last probe of its API server passed, ... so the control plane stays available") and in `status.master.health`; IBM's ingress status is never consulted |
| | False | `WaitingForIBMCluster` | `IBMClusterProvisioned` is False, and its reason says why ("The IBM cluster of this control plane is not provisioned or CAPIBM cannot read it; IBMClusterProvisioned says why"): no IBM cluster yet, or it is still provisioning; but also CAPIBM cannot read the IBM cluster, or cannot use the master URL that IBM reports for it, while the control plane is not initialized on this management cluster (for example `PermissionDenied` or `IBMAPIError`; that includes a control plane right after `clusterctl move`, whose status starts empty, until it is bound and initialized again, although its IBM cluster keeps running); or IBM reports the cluster failed, deleted or not found, also on a control plane that was available (for example `CreateFailed`, `DeletedOutOfBand` or `IBMClusterNotFound`). An error CAPIBM retries (a 5xx, a timeout or a 429) changes neither condition once `IBMClusterProvisioned` is True. Or the master is ready but CAPIBM has not yet verified a kubeconfig against it and initialized the control plane ("The master of IBM cluster \<id\> is ready; the control plane becomes available once CAPIBM has verified its kubeconfig and initialized it"): `KubeconfigReady` says why, for example `EndpointUnreachable` |
| | Unknown | `IBMAPIError` | CAPIBM cannot read the IBM cluster of a control plane it has initialized on this management cluster, or cannot use the master URL that IBM reports for it, so whether that control plane is up is not known, and Cluster API shows the Cluster's `ControlPlaneAvailable` as Unknown, not False: "CAPIBM cannot tell whether the control plane of IBM cluster \<id\> is available: \<the message of `IBMClusterProvisioned`\>". That message names what failed and what to fix: IBM's 401 ("IBM Cloud rejected the credentials ... with HTTP 401") or the IAM token service's refusal with IAM's status ("The IAM token service of IBM Cloud rejected the credentials ... with HTTP 400", for a deleted or unknown API key): check or replace the API key; "with HTTP 403" (the missing role); "with HTTP 400" and IBM's code from IBM Cloud Kubernetes Service (the controller log has IBM's description); credentials that cannot be resolved; or a master URL CAPIBM cannot use (the message names the URL and what is wrong with it). An error CAPIBM retries changes neither condition while `IBMClusterProvisioned` is True. `Available` is True or False again once CAPIBM can check the cluster again |
| | False | `MasterNotReady` | IBM does not report the master ready (state `deployed`, status "Ready", a master URL; during the two steps of a CA rotation IBM works on, also state `updating`, because the master stays usable then); IBM's master health never sets it. While IBM updates the master of an initialized control plane (status "Version update requested." or "Version update in progress.", the update pending, or a refresh outside a CA rotation: status "Refresh requested." or state `updating`; a failed or canceled update does not count) the master stays usable and the probe decides instead: `True`, or `False` `WorkloadAPIUnreachable`, with "IBM is updating the master of cluster \<id\> (masterState \<state\>, update \<requested or in progress\>); IBM keeps the master serving during an update, so the probe of its API server decides Available" |
| | False | `WorkloadAPIUnreachable` | the probe with the stored kubeconfig fails (network, TLS, or a 401 while the credential is refreshed) |
| | False | `Deleting` | the control plane is being deleted |
| `IBMClusterProvisioned` | True | `Provisioned` | the IBM cluster exists and is bound to this object; lists non-critical create error codes, if any ("IBM created the cluster with non-critical errors E49df (see the IBMCreateWarnings events)") |
| | False | `WaitingForInfrastructure` | the `IBMCloudManagedCluster` has not resolved the VPC, the subnets and the security groups yet |
| | False | `WaitingForInitialWorkerPool` | no pool of the Cluster has `spec.creation: WithCluster`, or the marked pool is not linked to its `MachinePool` yet; no IBM call |
| | False | `InvalidConfiguration` | a name that breaks IBM's cluster name rule (1 to 32 characters, a letter first, then letters, digits, `-`, `_` and `.`; checked before any IBM call), invalid pod or service ranges, or initial pool (including several pools with `spec.creation: WithCluster`); IBM 400 and 422 answers by code (`P4102`, `E7278`), and any other IBM 400 or 422 answer with IBM's code, whose description the `IBMCreateRefused` event carries (the message names the create-only settings the request carried, OVN-Kubernetes and the security groups); with `spec.openShift.networkPlugin: OVNKubernetes`, a zone subnet that overlaps 100.64.0.0/16, 100.88.0.0/16 or 169.254.64.0/18 |
| | False | `VersionNotAvailable` | IBM does not offer `spec.version`; the message lists the offered minors |
| | False | `ClusterNameConflict` | an IBM cluster with the name exists and CAPIBM cannot prove it created it for this Cluster; nothing is created, changed or deleted |
| | False | `BindingMismatch` | `status.clusterID` names an IBM cluster whose name, resource group, distribution or provider differ; nothing is changed |
| | False | `OwnershipNotProven` | the kubeconfig Secret's `cluster-id` names a cluster, but its credential does not pass the cluster-admin access review there (the message names the failing check), or the Secret holds no inline client certificate |
| | False | `Creating` | IBM reports `requested` or `deploying`, or CAPIBM waits for IBM to list a cluster it just created; also when IBM refuses a new create with `E0007` ("name exists") but lists no such cluster while a create request of CAPIBM's with an unknown outcome is on record: IBM refuses a second create of a name while the first is in flight, so that earlier request most likely holds the name; CAPIBM binds the cluster once IBM lists it and asks again about every 15 minutes ([details](./troubleshooting.md#ibm-refuses-the-name-but-lists-no-cluster)) |
| | False | `CreateFailed` | IBM reports `create_failed` or `deploy_failed`: delete this Cluster and create it again (never deleted automatically) |
| | False | `IBMClusterNotFound` | a known cluster ID or the endpoint exists, but IBM returns 404; never re-created |
| | False | `DeletedOutOfBand` | IBM reports `deleting`, `deleted`, `aborted` or `delete_failed` while the Cluster is not being deleted |
| | False | `PermissionDenied` | IBM 403 or `A0656`; the message names the missing role and, for creates, `ibmcloud ks api-key info` and `api-key reset`; checked again every 15 minutes |
| | False | `PermissionDenied` | IBM 401: IBM does not accept the credentials ("IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while \<action\>; CAPIBM rebuilds its authenticator and retries in about 5 minutes; check that the API key of the CAPIBM controller identity is valid and not deleted"), or the IAM token service refused the API key before the call was sent ("The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP \<status\> while \<action\>, so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key); no role is missing: check or replace the API key; checked again after about 5 minutes |
| | False | `IBMAPIError` | any other classified IBM error: the operation, the HTTP status and IBM's code; or a master URL that IBM reports and CAPIBM cannot use, for example one that is not https ("CAPIBM cannot use the master URL that IBM reports: ...; it writes no endpoint and no kubeconfig"), which CAPIBM checks again every 15 minutes |
| `KubeconfigReady` | True | `Ready` | the verified `<cluster>-kubeconfig` Secret exists; once 10% of the admin certificate's lifetime is left (about 73 days of two years) and IBM still serves it, the message warns (`AdminCertificateExpiring`) |
| | True | `UserProvidedSecret` | a user-provided Secret is valid and respected, never modified |
| | True | message `EndpointChanged` | IBM moved the master after Cluster API copied the endpoint into the `Cluster`: "EndpointChanged: IBM serves the API server at \<new\> and spec.controlPlaneEndpoint follows it, but Cluster \<name\> keeps spec.controlPlaneEndpoint \<old\>, because Cluster API copies the endpoint only once; ...". The control plane's endpoint and the kubeconfig follow IBM; Cluster API uses the Secret, so the `Cluster`'s old value matters only to tools that read it ([Upgrades](./upgrades.md#the-clusters-endpoint-after-a-master-move)) |
| | True | message `EndpointMoving` | IBM moved the master less than 15 minutes ago and the new address does not answer yet, while the old one still does: "EndpointMoving: IBM moved the API server of cluster \<id\> from \<old\> to \<new\>; Secret \<name\> keeps the old address, which still passes the probe, until a kubeconfig for the new one passes, ...". CAPIBM tries the new address every 30 seconds ([Upgrades](./upgrades.md#when-the-update-moves-the-master-to-port-443-openshift-422)) |
| | True or False | message `ServerNotMasterURL` | a user-provided Secret's server is none of the addresses IBM reports for the cluster (its master URL, its public and private service endpoint URLs and its virtual private endpoint URL): "ServerNotMasterURL: the server of Secret \<name\> is \<host:port\>, none of the addresses IBM reports for the cluster (its master URL is \<url\>); ...". CAPIBM never modifies it; update its server (after a master move, the old public address stops answering within minutes), unless that address reaches the cluster on purpose (a proxy, for example) |
| | True | message `CARotationInProgress` | IBM works on a step of a CA rotation (`create_in_progress` or `rotating`, 30 to 50 minutes each) and the stored kubeconfig passes the probe; checked every minute, and the kubeconfig is fetched again when the step ends |
| | True | message `CARotationWaiting` | IBM created a new CA (`ready_for_rotation`) and waits for every worker to be replaced and for the rotate: CAPIBM does both while `spec.certificateAuthority.rotateAfter` asks for this rotation (or once it has passed); without the field, or for a rotation that began after the request was satisfied, the note names the start of the rotation to set it to; master updates are held until the rotation completes |
| | True | message `CARotationStatusUnknown` | IBM reports a CA rotation status CAPIBM does not know; master updates are held until IBM reports a known one |
| | False | `WaitingForMaster` | the master is not ready yet |
| | False | `CredentialFetchFailed` | IBM's admin kubeconfig or CA could not be fetched, or its user has no client certificate (or has a token, `exec` or auth provider). A refused API key reads as on `IBMClusterProvisioned`: IBM's 401 ("IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while fetching the admin kubeconfig of IBM cluster \<id\>; CAPIBM rebuilds its authenticator; check that the API key of the CAPIBM controller identity is valid and not deleted; ...") or the IAM token service's refusal before the call was sent ("The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP \<status\> while fetching ..., so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key); no role is missing: check or replace the API key |
| | False | `VerificationFailed` | a new credential failed the check against the master with every trust mode (the old Secret is kept), the stored credential is rejected with 401 (fetched again with a backoff of 1 to 10 minutes), or the master's certificate no longer verifies with the stored trust (both trust modes are tried again at most once every 10 minutes) |
| | False | `EndpointUnreachable` | "The management cluster cannot reach \<url\> (...); private-only clusters need private connectivity"; or, after IBM moved the master, "IBM moved the API server of cluster \<id\> from \<old\> to \<new\>, and a kubeconfig for the new address did not pass the probe: ...", while the Secret keeps the old address. In the first 15 minutes after the move the message says that CAPIBM tries again every 30 seconds (and, for an address it cannot reach, that it asks for a network change only if that lasts); after them it ends "allow TCP port \<port\> from the management cluster to \<host\> ..." and CAPIBM tries again every 5 minutes |
| | Unknown | `CARotationInProgress` | the stored kubeconfig failed the probe, or a refresh failed, while IBM works on a step of a CA rotation: it creates the new CA (`create_in_progress`) or rotates to it (`rotating`), and its refresh of the master may cause the failure; the message names the step and the failure; checked every minute, and the kubeconfig is fetched again when the step ends. A failed probe also makes `Available` `False` (`WorkloadAPIUnreachable`) |
| | False | `UserProvidedSecretInvalid` | a user-provided Secret lacks the `cluster.x-k8s.io/cluster-name` label or a non-empty `value` key |
| `MasterVersionUpToDate` | True | `UpToDate` | the master runs the minor of `spec.version`, whatever patch; an end of support within 45 days is mentioned; a failure IBM reports while the master runs `spec.version` (`update_failed`, `deploy_failed`, of a patch IBM applied for example) is named with the advice to open an IBM support case if it persists for more than a day; while IBM offers newer minors (`status.availableDistributionVersions`) the message ends with "update available: IBM offers \<minors\>; raise spec.version to update", which never makes the condition `False` |
| | False | `UpgradePending` | a requested minor update is in flight at IBM, or IBM updates or refreshes the master (a patch of its own, masterState `updating` outside a CA rotation) and the update waits for it |
| | False | `UpgradeFailed` | the master update failed at IBM, while the master is below `spec.version`: IBM reports `update_failed` (cluster state or master state) or master state `deploy_failed`, or IBM took the requested update and the master is back on the old minor with no update in progress; only IBM can repair it, so the message asks for an IBM support case and CAPIBM never requests that update again (to request it after IBM repaired the master, set `spec.version` back to the master's minor, then raise it) |
| | False | `UpgradeCanceled` | IBM canceled the update (`update_canceled`) because the cluster was not healthy enough: the message names what to fix (admission webhooks that fail or time out; on ROKS also ClusterOperators with `Upgradeable=False`) and the time CAPIBM requests the update again, one hour after the canceled request |
| | False | `VersionSkipNotAllowed` | `spec.version` is more than one minor above the master |
| | False | `DowngradeNotAllowed` | `spec.version` is below the master minor |
| | False | `VersionNotAvailable` | IBM does not offer the requested minor |
| | False | `BlockedByCARotation` | IBM holds master updates during a CA rotation: in every step before `rotation_complete` (`create_in_progress`, `ready_for_rotation`, `rotating`; IBM refuses them with `E27fd`), and CAPIBM also holds on a CA rotation status it does not know; the message names the step, and for `ready_for_rotation` what finishes the rotation (CAPIBM, while `spec.certificateAuthority.rotateAfter` asks for it); the update is requested right after `rotation_complete` |
| | False | `BlockedByWorkerSkew` | workers lag the target minor by more than IBM allows (2 minors on IKS, 1 on ROKS) |
| | False | `BlockedByClusterState` | IBM's cluster state blocks the update (`requested`, `deploying`, `updating`, `unavailable`, `critical`, the deletion states and the failed create states), or IBM still deploys the master (masterState `deploying`), or IBM refused a request with `Ef9cc` because it refreshed the master (CAPIBM sends nothing for a minute, then requests again as the same attempt); IBM's master health never does |
| | False | `PermissionDenied` | IBM refused `UpdateMaster` with 403; the message names the Kubernetes Service role and the time of the next request, one hour after the refused one (no manual trigger) |
| | False | `PermissionDenied` | after a raise of `spec.version`, IBM refused with 403 a call the update needs first, the listing of the versions IBM offers or of the cluster's workers: "IBM Cloud Kubernetes Service refused listing the workers of IBM cluster \<id\> with HTTP 403 (IBM code \<c\>), so the master update to \<minor\> waits: the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource group; CAPIBM tries again at the next poll of the control plane" (for the version listing: "listing the versions IBM Cloud offers in region \<region\>"); no `UpdateMaster` is sent |
| | False | `IBMAPIError` | after a raise of `spec.version`, IBM answered one of those listings with 400 or 404: "IBM Cloud Kubernetes Service refused listing the versions IBM Cloud offers in region \<region\> with HTTP 400 (IBM code \<c\>), so the master update to \<minor\> waits; CAPIBM tries again at the next poll of the control plane, and the controller log has IBM's description"; a listing CAPIBM could not send at all reads "CAPIBM could not complete \<call\>, so the master update to \<minor\> waits; CAPIBM tries again at the next poll of the control plane, and the controller log names the cause"; no `UpdateMaster` is sent |
| | Unknown | `UnparsableMasterVersion` | IBM reports a master version CAPIBM cannot parse: "IBM reports master version "\<value\>" for IBM cluster \<id\>, which CAPIBM cannot parse, so it cannot tell whether the master runs spec.version \<minor\>; CAPIBM requests no master update until IBM reports a version it can parse"; `RollingOut` is left as it is |
| `CertificateAuthorityUpToDate` (not part of `Ready`) | True | `NoRotationRequested` | `spec.certificateAuthority.rotateAfter` is not set; for a CA rotation IBM shows that CAPIBM does not drive (`create_in_progress`, `ready_for_rotation`), the message says "set spec.certificateAuthority.rotateAfter to \<start\>, when its create step began, to let CAPIBM replace every worker and rotate to the new CA" |
| | True | `RotationScheduled` | `rotateAfter` lies in the future; CAPIBM starts the rotation then |
| | True | `RotationComplete` | the cluster's CA was created at or after `rotateAfter` and the old CA has been removed: IBM completed a rotation whose create step began then or later, or IBM created the cluster then or later and never rotated its CA. The message names the dates (after `clusterctl move`, IBM's rotate request date stands in for a create start CAPIBM no longer has). Also while IBM runs a rotation that began after the request was already satisfied (for example one started with the CLI on a cluster created after `rotateAfter`): CAPIBM does not drive it, replaces no worker for it, and the message names the start to set `rotateAfter` to so that CAPIBM finishes it |
| | False | `WaitingForMasterUpdate` | a master update is in flight (IBM shows it, or CAPIBM requested it and IBM does not show it yet); the rotation starts once it has finished |
| | False | `CreatingCertificateAuthority` | CAPIBM asked IBM for a new CA ("attempt \<n\>") and IBM creates it (`create_in_progress`, 30 to 50 minutes, checked every minute); a request IBM does not show yet is sent again only ten minutes later. When the rotation began before `rotateAfter`, the message says that CAPIBM finishes it and then starts another one, and that setting `rotateAfter` to its start accepts it |
| | False | `ReplacingWorkers` | IBM created the new CA (`ready_for_rotation`); the pools replace every worker whose Node was created before the end of IBM's create step: "left: \<pool\>: \<n\> workers, \<pool\>: not counted yet". A master update IBM shows meanwhile is named: the pools wait for one IBM applies now, not for one it only shows queued, which IBM holds until the rotation has completed. When the pools cannot be listed, the message says so (for a 403, with the role) and the pools go on replacing |
| | False | `WaitingForUnmanagedWorkers` | every IBMCloudManagedMachinePool is done, but IBM refused the rotate with `Effc1` (quoted) and the cluster has IBM pools no IBMCloudManagedMachinePool manages: the message names each with its worker count; replace their workers (`ibmcloud ks worker replace`) or manage the pools; CAPIBM asks again every five minutes |
| | False | `WaitingForIBM` | IBM refused the rotate with `Effc1` (quoted) although every worker CAPIBM knows was replaced, or the cluster or master is in a state in which CAPIBM sends no CA request (the message names it: masterState other than `deployed`, or a cluster state that holds master updates; other states, `warning` included, allow the request); CAPIBM asks again every five minutes, or once IBM reports the master deployed and a cluster state that allows master updates |
| | False | `RotatingCertificateAuthority` | CAPIBM asked IBM to rotate to the new CA and IBM rotates (`rotating`, 30 to 45 minutes, checked every minute); the rotation invalidates every certificate of the old CA |
| | False | `RotationRefused` | IBM refused a CA request with an answer a retry does not fix: 403 (the message names the Kubernetes Service role) or 400; the message names IBM's code and the time CAPIBM asks again, an hour after the refused request, or at once after a change of the spec |
| | Unknown | `UnknownRotationStatus` | IBM reports a CA rotation status CAPIBM does not know, an empty status after it reported a step (its answer when it cannot read its own dates), or a date CAPIBM cannot read; CAPIBM sends no CA request (fail safe) |
| `RollingOut` (contract; aggregated into the Cluster's `RollingOut`) | True | `MasterUpdateInProgress` | IBM updates the master, for a requested minor or for a patch IBM applies on its own ("IBM is applying master patch \<target\>") |
| | False | `NotRollingOut` | no master update in progress |
| `OutboundTrafficProtectionUpToDate` | True | `UpToDate` | IBM reports the outbound traffic protection `spec.outboundTrafficProtection` asks for: "IBM reports outbound traffic protection \<value\> for IBM cluster \<id\>" ([Outbound traffic protection](./creating-a-cluster.md#outbound-traffic-protection)) |
| | True | `NotManaged` | `spec.outboundTrafficProtection` is omitted, so CAPIBM changes nothing on day 2 (the create got IBM's default): "spec.outboundTrafficProtection is not set, so CAPIBM does not change the outbound traffic protection; IBM reports outbound traffic protection \<value\> for IBM cluster \<id\>; set the field to Enabled or Disabled to have CAPIBM keep the cluster at that value" |
| | False | `Changing` | CAPIBM asked IBM for the value and IBM does not report it yet: "CAPIBM asked IBM to \<enable or disable\> outbound traffic protection of IBM cluster \<id\> at \<time\> (request \<n\>), and IBM accepted it; IBM still reports \<value\>; CAPIBM reads the cluster every 1m0s and asks again at \<time\> if IBM still reports \<value\> then" (15 minutes after an accepted request; after a request IBM did not confirm, "and IBM did not confirm it (no answer, a rate limit or a server error)", 1, 2, 4, 8 and then 15 minutes after it) |
| | False | `WaitingForCluster` | the value differs, and IBM's cluster is not in a state in which CAPIBM changes it: "... CAPIBM changes it once IBM reports the master deployed (masterState is updating)" (or the cluster normal or warning, a CA rotation step finished, a pending master update finished, or the master update CAPIBM has just requested shown by IBM); or IBM answered a request as busy and took nothing: "IBM Cloud answered CAPIBM's request to \<enable or disable\> outbound traffic protection of IBM cluster \<id\> with HTTP \<status\> (IBM code \<c\>): \<a step of a CA rotation of the cluster is in progress, the master is not in the deployed state, or another operation on the cluster is in progress\>, so IBM took nothing; CAPIBM asks again at \<time\>, once IBM reports the cluster ready for the change" (HTTP 409, `E27fd` or `Ef9cc`; 1, 2, 4, 8 and then 15 minutes after the request, no event) |
| | False | `ChangeRefused` | IBM refused the change with an HTTP 4xx other than 401, 403, 409 and 429 and other than IBM's busy codes: "IBM Cloud refused to \<enable or disable\> outbound traffic protection of IBM cluster \<id\> with HTTP \<status\> (IBM code \<c\>); the OutboundTrafficProtectionChangeRefused event has IBM's description; CAPIBM asks again at \<time\>" (an hour after the refused request) |
| | False | `PermissionDenied` | IBM refused the change with 403 (the message names the Kubernetes Service roles) or 401, or the IAM token service refused the API key; CAPIBM asks again an hour after the refused request |
| | Unknown | `NotReported` | IBM does not report the cluster's outbound traffic protection, or reports a value CAPIBM does not know: CAPIBM can neither confirm nor change it and sends nothing |
| `Deleting` | False | `NotDeleting` | not being deleted |
| | True | `WaitingForWorkersDeletion` | `MachinePool`s of the Cluster still exist; nothing is deleted yet |
| | True | `WaitingForInfrastructure` | the `IBMCloudManagedCluster` is gone while an IBM cluster may exist; the finalizer is kept |
| | True | `DeletionRequested` | `DELETE` was sent |
| | True | `WaitingForIBMDeletion` | IBM deletes the cluster (also after IBM answered a `DELETE` with 400 or 409); or IBM answers 404 for a known cluster before CAPIBM sent its `DELETE` and the stored kubeconfig could not be checked against it (a timeout or a 5xx): "IBM answers 404 for cluster \<id\>, and its kubeconfig Secret could not be checked against it (...), so CAPIBM cannot yet tell a cluster that the credentials of the CAPIBM controller identity cannot see from one that is gone; it checks again every minute until \<time\> and then counts the cluster as gone" (30 minutes after the deletion started); or IBM does not list yet a cluster that a create request of CAPIBM may have created, whose ID IBM returned ("IBM Cloud does not list cluster \<id\> yet; CAPIBM sent its create request at \<time\> and waits until \<time\> for IBM to list it before it counts the cluster as gone") or whose answer was lost; the finalizer stays until 30 minutes after that create request |
| | True | `DeleteFailed` | IBM reports `delete_failed`; open an IBM support case |
| | True | `PossibleOwnClusterFound` | a same-named cluster may come from a create attempt with an unknown outcome; the finalizer is kept and `DELETE` is never sent for it |
| | True | `OwnershipNotProven` | the cluster to delete cannot be proven to be this control plane's: the Secret's `cluster-id` names it and a check or the proof fails, or `status.clusterID` names it and it does not match (then a new Secret does not help; [What to do](./deleting.md#when-capibm-does-not-delete)); never deleted |
| | True | `IBMClusterNotVisible` | IBM returns 404 for a known cluster while the stored kubeconfig still works: "The credentials of the CAPIBM controller identity cannot see IBM cluster \<id\> in account \<account-id\>, but its kubeconfig Secret still authenticates against it; check the account and IAM scope of those credentials. CAPIBM keeps the finalizer ... and never deletes a cluster it cannot see; remove the finalizer by hand to orphan the IBM cluster"; once reported, it stays (checked every 15 minutes) also while the kubeconfig cannot be checked ("... its kubeconfig Secret authenticated against it before but cannot be checked now (...); ...") until the kubeconfig is rejected or the finalizer is removed by hand |
| | True | `PermissionDenied` | IBM refused a call of the deletion with 403 (the lookup of the cluster, the CA fetch of the ownership proof, or the `DELETE`): the message names the call and the missing Kubernetes Service role; checked again every 15 minutes |
| | True | `PermissionDenied` | IBM answered a call of the deletion with 401, or the IAM token service refused the API key before the call was sent: IBM does not accept the credentials ("IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while \<action\>; ..." or "The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP \<status\> while \<action\>, so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key); no role is missing: check or replace the API key; checked again after about 5 minutes |
| `Paused` | | | `util/paused` |

Events: `SuccessfulCreateIBMCluster` (Normal); `IBMCreateRefused` (Warning, IBM refused a create request as invalid,
HTTP 400 or 422: IBM's status, code and description, which the `InvalidConfiguration` message leaves out);
`OutboundTrafficProtectionChanged` (Normal, IBM accepted CAPIBM's request to enable or disable the outbound traffic
protection, with the value IBM reported before); `OutboundTrafficProtectionChangeRefused` (Warning, IBM refused that
request, with IBM's code and description); `ControlPlaneEndpointChanged` (Normal, `spec.controlPlaneEndpoint` held
another address than IBM's master URL and CAPIBM set it to that URL: "IBM moved the API server of cluster \<id\> from
\<old\> to \<new\>; ..." when CAPIBM's own kubeconfig Secret still names the old address, "spec.controlPlaneEndpoint was
\<old\>, which is not the master URL IBM reports for cluster \<id\>; that URL is still \<new\>, ... so CAPIBM set the
field back to it ..." when the Secret already names IBM's URL (someone else wrote the field), and "... (IBM moved the
master, or someone else wrote the field) ..." when no CAPIBM-owned Secret tells); `IBMCreateWarnings` (Warning, one per
non-critical create error, with
IBM's code, description, recovery hint and incident ID), `LeftoverResources` (Warning, once the IBM cluster is gone: the
VPC resources IKS leaves behind, including that the mount target of a remaining VPC File share keeps the cluster's
security groups and its subnet, and what CAPIBM's last `DELETE` asked IBM to do with the cluster's storage, never what
IBM did with it: with `spec.deletion.persistentStorage: Delete` it adds what such a `DELETE` was observed to leave,
which must be checked (storage of `reclaimPolicy: Retain` storage classes, statically provisioned storage and VPC Block
snapshots), and the `clusterid:<clusterID>` tag that IBM's storage drivers were seen to put on the volumes and file
shares; for ROKS also what it asked IBM to do with the registry bucket `roks-<clusterID>-*`
(`spec.deletion.registryBucket`: with `Delete` that IBM was asked to delete the bucket and its service key, with
`Retain` that CAPIBM did not ask IBM to delete it, and that a bucket IBM keeps stays in the Cloud Object Storage
instance until you delete it); the choices are those the `DELETE` carried (`status.deletionRequest`), also when
`spec.deletion` changed afterwards; with either value, that whoever deleted the cluster decided if that `DELETE`
failed; when CAPIBM sent no `DELETE`, only that whoever deleted the cluster decided;
see [Deleting a cluster](./deleting.md#what-stays-behind)), `IBMClusterNotDeleted` (Warning, a same-named IBM cluster the
deletion leaves alone, or a create request of unknown outcome, or one IBM accepted but never listed, whose cluster IBM may still list after the deletion), `AdminCertificateExpiring` (Warning, once 10% of the admin certificate's lifetime is left while IBM still serves it, although IBM issues a new one from 15% left),
`CARotationCreateRequested` and `CARotationRotateRequested` (Normal, IBM took CAPIBM's request for a new CA or to rotate to it), `CARotationCompleted` (Normal, once
per rotation CAPIBM drove), `CARotationUnmanagedWorkers` (Warning, once per rotation: the cluster has IBM pools no
IBMCloudManagedMachinePool manages, whose workers IBM wants replaced before the rotate),
`ManagedKubernetesDisabled` (Warning, the feature gate is off).

## IBMCloudManagedCluster

| Condition | Status | Reason | Meaning |
|---|---|---|---|
| `Ready` | summary | | of `NetworkReady` (informational messages: no public gateway, fewer than 16 free addresses in a subnet, a security group that no longer resolves after it resolved once) |
| `NetworkReady` | True | `Ready` | the resource group, the VPC, every zone's subnet and the security groups of `spec.securityGroups` resolved and match |
| | False | `ResourceGroupNotFound` | no resource group with `spec.resourceGroup.id` is visible |
| | False | `VPCNotFound` | no such VPC in the region |
| | False | `SubnetNotFound` | a zone's subnet does not exist |
| | False | `SubnetNotInVPC` | a zone's subnet belongs to another VPC |
| | False | `SubnetZoneMismatch` | a zone's subnet lies in another zone |
| | False | `SubnetNameAmbiguous` | a subnet name matches several subnets; give its ID |
| | False | `SecurityGroupNotFound` | a security group of `spec.securityGroups` does not exist (by ID), or no group of the VPC has its name |
| | False | `SecurityGroupNotInVPC` | a security group of `spec.securityGroups` belongs to another VPC; IBM applies only groups of the cluster's VPC |
| | False | `SecurityGroupNameAmbiguous` | a security group name matches several groups of the VPC; give its ID |
| | False | `SecurityGroupListedTwice` | two entries of `spec.securityGroups`, one by ID and one by name, name the same group |
| | False | `IBMAPIError` | any other classified IBM error, or credentials CAPIBM cannot resolve; the message names the call and, when IBM answered it, the HTTP status. When the IAM token service rejected the credentials before the call was sent, the message says so and has neither an HTTP status nor an IBM code ([what to do](./troubleshooting.md#the-network-check-fails-ibmcloudmanagedcluster)) |
| `Paused` | | | `util/paused` |

`IBMCloudManagedCluster.status.securityGroups` lists the security groups of `spec.securityGroups`, resolved (`id` and
`name`, in spec order); the control plane sends their IDs when it creates the IBM cluster. Once every group resolved,
the list stays: a later lookup that fails (a group renamed, deleted or moved) keeps `NetworkReady` `True` with a note,
because IBM applies the groups only at create; a later lookup that succeeds updates the list.

The `IBMCloudManagedCluster` has no finalizer and no events; a stand-alone delete is guarded by its webhook.

## IBMCloudManagedMachinePool

| Condition | Status | Reason | Meaning |
|---|---|---|---|
| `Ready` | summary | | of `WorkerPoolReady` only: a fix pack waiting under the `Manual` policy does not make a healthy pool look broken |
| `WorkerPoolReady` | True | `Ready` | the size per zone matches, every worker is ready, the count equals the desired replicas |
| | True | `ExternallyAutoscaled` | IBM reports the pool as autoscaled; CAPIBM does not resize it |
| | False | `WaitingForControlPlane` | no IBM cluster ID yet; or the control plane is not initialized (a `creation: WithCluster` pool waits for IBM to list it: "IBM creates pool \<name\> together with cluster \<id\> (spec.creation: WithCluster); waiting for it to be listed") |
| | False | `WaitingForInfrastructure` | a zone of the pool is not yet resolved by the `IBMCloudManagedCluster` |
| | False | `UnknownZone` | a zone of the pool is not a zone of the `IBMCloudManagedCluster` |
| | False | `ReplicasNotDivisibleByZones` | "replicas=4 is not a multiple of 3 zones; use 3 or 6 (IBM sizes worker pools per zone)" |
| | False | `ZeroReplicasNotSupported` | `replicas: 0` (whether IBM creates a pool with 0 workers is not verified yet) |
| | False | `InvalidForDistribution` | a setting the distribution does not support, such as `entitlement` on IKS |
| | False | `SubnetOverlapsNetworkPlugin` | the cluster uses OVN-Kubernetes and the subnet of a zone of the pool overlaps 100.64.0.0/16, 100.88.0.0/16 or 169.254.64.0/18, which OVN-Kubernetes uses on IBM Cloud; CAPIBM does not create the pool (pod networking would fail), and since zones and subnets cannot change, the fix is a pool in other zones |
| | False | `PoolNameConflict` | another pool object of the Cluster uses the same `poolName`; set on every claimant, none creates, sizes or publishes the IBM pool; a claimant's deletion leaves it alone only while another claimant that is not being deleted itself remains |
| | False | `PoolConflict` | the IBM pool with that name has another flavor; not CAPIBM's: nothing published, changed or removed |
| | False | `WaitingForClusterState` | IBM's cluster state does not allow worker operations: `scaled_down` or `unsupported` (every other state does, `unavailable` included) |
| | False | `PoolNameBeingReleased` | IBM still lists a deleting or deleted pool with that name |
| | False | `Creating` | the IBM pool is being created |
| | False | `Provisioning` | workers of the pool provision |
| | False | `Resizing` | IBM resizes the pool, or removes by name the workers a scale-down chose, then resizes the pool to the size its zones hold |
| | False | `WorkersNotReady` | some workers of the pool are not ready |
| | False | `WaitingForSettledCluster` | another worker of the Cluster is changing, or the 3-minute settle delay runs |
| | False | `WaitingForClusterMinimum` | a scale-down would go below IBM's minimum (1 on IKS, 2 on ROKS), or IBM refused it with `E1437` |
| | False | `WaitingForDisruptionToken` | another pool of the Cluster holds the disruption token |
| | False | `WaitingForWorkloadCluster` | the workload cluster is not connected; checked before anything is cordoned |
| | False | `DrainingNode` | a scale-down drains the workers it removes |
| | False | `WorkerOperationStuck` | IBM has not finished removing the scale-down's workers 60 minutes after the call; CAPIBM keeps waiting with the Nodes cordoned and the disruption token held, because IBM retries an accepted worker operation until it is done |
| | False | `AutoRebalanceDisabled` | a zone of the IBM pool holds fewer workers than its size per zone, IBM changes none of them, and IBM's auto-rebalance is off there, so IBM adds no worker (a worker removed by name, for example with `ibmcloud ks worker rm`, turns it off); the message names the zones and the fix: `ibmcloud ks worker-pool rebalance --cluster \<id\> --worker-pool \<pool\>` |
| | False | `InvalidConfiguration` | IBM refused a change of `spec.operatingSystem` with HTTP 400 (for example an operating system it does not offer for the cluster's version): "IBM refused operating system \<os\> for pool \<pool\> (HTTP 400, code \<code\>): \<IBM's explanation\>; CAPIBM makes no other change to the pool (no growth, scale-down or worker replacement) and asks IBM again at \<time\>, or at once when spec.operatingSystem changes: correct it, or remove it to keep the pool's operating system \<current\>"; the time is an hour after the refused request, and a removal in flight runs to its end. A value IBM refuses when it creates the pool is reported as any refused create, as `IBMAPIError` below, or on the control plane for the initial pool ([operating system](./worker-pools.md#when-ibm-refuses-the-operating-system)) |
| | False | `OperatingSystemChangeRefused` | IBM refused to change the pool's operating system with HTTP 403, which IBM documents for an operating system it does not change this way (on OpenShift, RHEL to RHCOS is a new pool) and which also means a missing Operator role; the message carries IBM's explanation and the time CAPIBM asks again (an hour after the refused request, or at once when `spec.operatingSystem` changes); no other change to the pool meanwhile |
| | False | `IBMAPIError` | IBM answered a call for the pool with a 401, a 403 for a missing role, a 400 or a 404, the IAM token service refused the API key before the call was sent, or CAPIBM cannot resolve its IBM credentials; the message names the call and IBM's code only. A refused API key reads as on the control plane: "IBM Cloud rejected the credentials of \<identity\> with HTTP 401 while \<call\>; CAPIBM rebuilds its authenticator and retries; check that the API key of \<identity\> is valid and not deleted", or "The IAM token service of IBM Cloud rejected the credentials of \<identity\> with HTTP \<status\> while \<call\>, so the request was not sent; ...", where the status is IAM's answer, 400 for a deleted or unknown API key; no role is missing: check or replace the API key. For a scale-down's removal or resize call the report stays, with the Nodes cordoned and the disruption token held, and the call is repeated at most once every 3 minutes; that holds for the final resize after the removal by name too. A growth IBM refuses with a 400 or a 403 while a worker replacement runs is asked again 15 minutes later, at the time the message ends with ("...; while a worker of the pool is replaced, CAPIBM asks IBM again for 3 workers per zone at \<time\>"), or at once when the MachinePool's `replicas` or the pool object's spec changes |
| `WorkersUpToDate` | True | `UpToDate` | no worker is due for replacement, none has an update available, and every worker runs the pool's operating system |
| | False | `PatchUpdateAvailable` | policy `Manual` and no due `spec.rollout.after`: "3 of 6 workers can move to IBM fix pack 1.36.5_1545; set spec.rollout.after to roll them, or set spec.workerUpdates.policy: Automatic" |
| | False | `OperatingSystemUpdateAvailable` | workers run another operating system than IBM's pool, and `spec.operatingSystem` does not name the pool's, so CAPIBM does not replace them for it: "3 of 6 workers run another operating system than IBM's pool workers (UBUNTU_24_64), and spec.operatingSystem is omitted (no opinion), so CAPIBM does not replace them for it; set spec.operatingSystem: UBUNTU_24_64 to have CAPIBM replace them, one at a time and drained" (a pool changed outside CAPIBM), or "..., which is not spec.operatingSystem \<os\>; CAPIBM replaces workers for their operating system once IBM's pool shows \<os\>" |
| | False | `OperatingSystemNotApplied` | a worker whose Node joined after IBM's pool showed its operating system (`status.operatingSystemObservedTime`) runs another one, so CAPIBM replaces no worker of the pool for its operating system: "worker \<id\> joined after IBM's pool \<pool\> showed \<os\> (\<time\>) and still runs another operating system: IBM did not give a worker it created since then the pool's operating system, so CAPIBM replaces no worker of the pool for its operating system while such a worker remains (\<n\> workers run another operating system than \<os\>); check the pool and the workers at IBM (`ibmcloud ks worker-pool get`, `ibmcloud ks worker get`), then replace them, for example with spec.rollout.after"; replacements for other reasons go on ([operating system](./worker-pools.md#when-a-replacement-does-not-get-the-operating-system)) |
| | False | `RollingOut` | a rollout is in progress between workers ("replaced 2 of 6; ..."); during a change of the pool's operating system the progress counts the workers left ("replaced 2 of 6 (4 workers still run another operating system than the pool's UBUNTU_24_64); ..."). It is also the reason, with no worker due, while IBM's pool does not show a requested operating system yet ("CAPIBM asked IBM at \<time\> to change the operating system of pool \<pool\> from \<old\> to \<new\>; IBM's pool does not show it yet (CAPIBM asks again at \<time\> if it still does not then), ..."), while IBM did not take the request because the master is busy ("IBM did not take the change of the operating system of pool \<pool\> from \<old\> to \<new\> (HTTP 400, code Ef9cc): \<IBM's explanation\>; IBM takes no change of a pool while the master is not deployed (for example while IBM updates it or rotates its CA), so CAPIBM asks again at \<time\>"), while the cluster state holds the request, and while the only workers on another operating system have not joined the cluster yet. While IBM's refusal of `spec.operatingSystem` holds the pool and workers are due: "replaced 2 of 6; the next replacement waits until IBM's refusal of spec.operatingSystem is resolved (WorkerPoolReady)" |
| | False | `DrainingNode` | the worker to replace is drained |
| | False | `ReplacingWorker` | IBM replaces the worker |
| | False | `WaitingForReplacement` | the replacement is not yet deployed, healthy and `Ready` for `minReadySeconds` |
| | False | `WorkersNotReady` | a replacement waits to start because another worker of the pool is not deployed, healthy and `Ready` for `minReadySeconds`; the message names it. A replacement completes only once every worker of the pool is, so a worker that stays broken holds only this pool's rollout, never the disruption token. Repair or replace it (`ibmcloud ks worker replace`) |
| | False | `WaitingForControlPlaneUpgrade` | the master is updating (a requested minor or an IBM patch), or IBM refreshes it during a step of a CA rotation (`create_in_progress`, `rotating`). While a CA rotation waits for the workers (`ready_for_rotation`), only an update IBM applies now holds them: IBM holds a queued one until the rotation has completed, which waits for these workers |
| | False | `WaitingForCapacity` | "...; scale MachinePool \<name\> to \<n\> to allow a rolling replacement" (`<n>` adds whole workers per zone until the cluster minimum holds during the replacement) |
| | False | `WaitingForClusterMinimum` | IBM refused the replacement with `E1437`; the Node stays cordoned |
| | False | `WaitingForSettledCluster`, `WaitingForClusterState`, `WaitingForDisruptionToken`, `WaitingForWorkloadCluster` | the [disruption checks](./worker-pools.md#one-disruption-at-a-time); a replacement waits in `WaitingForWorkloadCluster` in every step before its IBM call, also with both exclusion annotations |
| | False | `ExternallyAutoscaled` | IBM reports the pool as autoscaled, so CAPIBM replaces none of its workers; also after IBM refused the replacement with its autoscaled-pool 403 |
| | False | `IBMAPIError` | IBM answered the replacement call with a 401, a 403 for a missing role or a 400 other than `E1437`, or the IAM token service refused the API key before the call was sent; the message names the call and IBM's code only, and a refused API key reads as in `WorkerPoolReady` `IBMAPIError` above, with IAM's status for an IAM refusal; the Node stays cordoned and the call is repeated at most once every 3 minutes |
| | False | `AutoRebalanceDisabled` | IBM auto-rebalance is off in the worker's zone; fix: `ibmcloud ks worker-pool rebalance` |
| | False | `ReplacementNotCreated` | no new worker 30 minutes after the old one was deleted; CAPIBM keeps waiting |
| | False | `WorkerOperationStuck` | IBM has not finished the worker removal 60 minutes after the call; CAPIBM keeps waiting |
| | any | message `VersionIgnored` | `MachinePool.spec.template.spec.version` is set; the message ends with "...; VersionIgnored: MachinePool spec.template.spec.version is ignored: workers follow the control plane minor; fix packs follow spec.workerUpdates" |
| `Draining` (activity) | True | `DrainingNode` | Nodes are cordoned and their pods evicted |
| | True | `DrainBlocked` | a PodDisruptionBudget refuses an eviction; the message lists pods and budgets (at most 3 pods per category plus "and N more", for the first 3 Nodes plus "and N more Nodes are not drained yet") |
| | True | `WaitingForVolumeDetach` | drained Nodes still have attached volumes |
| | True | `WaitingForWorkloadCluster` | the workload cluster became unreachable during a drain |
| | False | `NotDraining` | no drain in progress |
| `Deleting` | False | `NotDeleting` | not being deleted |
| | True | `WaitingForInfrastructure` | the IBM cluster exists but the `IBMCloudManagedCluster` is gone; the finalizer is kept |
| | True | `WaitingForControlPlane` | the control plane has not yet re-bound the IBM cluster (for example right after a move) |
| | True | `WaitingForClusterState` | IBM's cluster state does not allow removing the pool |
| | True | `WaitingForClusterMinimum` | removing the pool would go below IBM's minimum, or IBM refused it with `E1437`; retried at most every 3 minutes |
| | True | `ExternallyAutoscaled` | IBM refused removing an autoscaled pool; retried at most every 3 minutes |
| | True | `WaitingForSettledCluster` | another worker of the Cluster is changing |
| | True | `WaitingForDisruptionToken` | another pool holds the disruption token |
| | True | `WaitingForWorkloadCluster` | the workload cluster was never reached for this removal ([escape hatch](./troubleshooting.md#a-pool-removal-or-scale-down-waits-in-waitingforworkloadcluster)); or the deletion leaves the IBM pool alone (another object that is not being deleted itself claims it, or it has another flavor) and must first revert the cordons of this pool's unfinished scale-down or replacement, which it does once the workload cluster is connected (both exclusion annotations let the finalizer go without it) |
| | True | `DrainingNodes` | every Node of the pool is drained |
| | True | `RemovingWorkerPool` | `removeWorkerPool` was sent; waiting until IBM no longer lists the pool |
| | True | `WaitingForWorkerRemoval` | the deletion leaves the IBM pool alone (another object that is not being deleted itself claims it, or it has another flavor), and this pool's unfinished scale-down or replacement already asked IBM to remove workers: their Nodes stay cordoned until IBM has removed them, however long that takes; after 60 minutes the message adds `WorkerOperationStuck` and says that removing the `drain-owner` annotation from those Nodes lets CAPIBM revert its cordons and load-balancer exclusions on them and remove the finalizer |
| | True | `IBMAPIError` | IBM answered a call of the removal with a 401, a 403 for a missing role, a 400 or a 404, or the IAM token service refused the API key before the call was sent; the message names the call and IBM's code only, and a refused API key reads as in `WorkerPoolReady` `IBMAPIError` above, with IAM's status for an IAM refusal; for `removeWorkerPool` the Nodes stay cordoned and the call is repeated at most once every 3 minutes |
| `Paused` | | | `util/paused` |

Events: `WorkerPoolAdopted`, `DrainStarted`, `DrainCompleted`, `NodeUncordoned`, `WorkerReplaceRequested`,
`OperatingSystemChangeRequested` (Normal); `DrainBlocked` (on entry and every 30 minutes), `DrainTimeoutExceeded`,
`UnexpectedScaleDownVictim`, `WorkerPoolNotRemoved` (a deletion that leaves the IBM pool alone because it is not this
object's), `OperatingSystemChangeRefused` (IBM refused `spec.operatingSystem`; the text of `WorkerPoolReady`) (Warning).

## Status fields worth knowing

`IBMCloudManagedControlPlane.status`:

| Field | Meaning |
|---|---|
| `clusterID`, `clusterCRN` | the bound IBM cluster |
| `state`, `master.state`, `master.health` | IBM's cluster state and master tokens (IBM's free text is never stored) |
| `distributionVersion`, `targetDistributionVersion`, `distributionVersionEndOfSupport` | IBM's master version, target version and end of service |
| `availableDistributionVersions` | the minors newer than the master's that IBM offers for the distribution, ascending, for example `["1.37", "1.38"]` (the `Upgrades` column of `kubectl get ibmcmcp -o wide`); information only, CAPIBM requests none of them; read from IBM at most once an hour per set of credentials and region, and kept when IBM cannot be asked |
| `versions[0].version`, `version` | the Kubernetes version the API server reports (contract fields) |
| `initialization.controlPlaneInitialized`, `externalManagedControlPlane` | contract fields |
| `createIntent` | create attempts whose outcome is not known yet; lets a lost create answer be told apart from a foreign cluster |
| `nonCriticalCreateErrorCodes` | IBM's non-critical error codes of the create answer |
| `masterUpdate` | the last master minor update CAPIBM requested: `version`, `lastRequestTime`, `attempts`, and `acceptedTime`, when CAPIBM first saw IBM take it (a master back on the old minor after that is a failed update, never requested again) |
| `deletionRequestTime` | when CAPIBM last sent `DELETE` |
| `deletionRequest` | what CAPIBM's last `DELETE` asked IBM to delete with the cluster: `persistentStorage` and, for ROKS, `registryBucket` (`Retain` or `Delete`), recorded with `deletionRequestTime` before the `DELETE` is sent; the `LeftoverResources` event names these |
| `certificateAuthority.rotation` | the CA rotation CAPIBM drives or last drove: `requestedAfter` (the `spec.certificateAuthority.rotateAfter` it serves), `startTime` (when IBM's create step began), `createRequestTime` and `createAttempts`, `replaceWorkersCreatedBefore` (the worker cutoff, the end of IBM's create step), `rotateRequestTime`, `completionTime` and `step` (IBM's last status) |
| `outboundTrafficProtection` | the outbound traffic protection IBM reports, `Enabled` or `Disabled` (the `Outbound` column of `kubectl get ibmcmcp -o wide`); omitted while IBM reports none |
| `outboundTrafficProtectionChange` | the latest change of the outbound traffic protection CAPIBM requested, written before the request is sent: `value`, `lastRequestTime`, `attempts`, and `acceptedTime` when IBM answered 202; cleared once IBM reports the value |
| `networkPlugin` | the container network plugin IBM reports, for example `Calico` |

`IBMCloudManagedMachinePool.status`:

| Field | Meaning |
|---|---|
| `ready`, `initialization.provisioned` | the IBM pool exists (sticky; Cluster API v1.14 reads `ready`) |
| `replicas` | IBM workers of the pool that are not deleted; equals the length of `spec.providerIDList` |
| `poolID`, `sizePerZone`, `zones` | the IBM pool, IBM's per-zone worker count, and the observed zones |
| `workerVersions`, `targetWorkerVersion`, `workersWithUpdateAvailable` | workers per IBM version, the newest fix pack offered, and how many workers have an update |
| `operatingSystem`, `workerOperatingSystems` | the operating system IBM records for the pool (the one it gives new and replaced workers; the `OS` column of `-o wide`), and the workers per operating system they run (workers that report none yet are not counted) |
| `operatingSystemObservedTime` | when CAPIBM first saw IBM's pool with `operatingSystem`; only a worker whose Node is older is replaced for its operating system, and one whose Node joined since and runs another operating system stops those replacements (`OperatingSystemNotApplied`) |
| `operatingSystemUpdate` | the last change of the pool's operating system CAPIBM requested for `spec.operatingSystem`: `operatingSystem`, `lastRequestTime`, `attempts`; written before the request, sent again only 15 minutes later while IBM's pool does not show it (also after IBM's busy-master answer, a 5xx or a timeout), an hour later after a 400 or a 403, and at once for a new `spec.operatingSystem` |
| `missingWorkers` | workers that one listing omitted; a worker leaves `providerIDList` only when IBM lists it as deleted or two listings at least 30 seconds apart omit it, so a glitch in IBM's answer never makes Cluster API delete a live Node |
| `disruption` | the worker removal in flight, absent when idle: `operation` (`Replace`, `ScaleDown`, `DeletePool`), `phase` (`Draining`, `WaitingForVolumeDetach`, `WaitingForIBM`, `WaitingForRemoval`, `WaitingForReplacement`), `workerIDs`, `drainStartTime`, `volumeDetachStartTime` (when the wait for the drained Nodes' volumes to detach began; `nodeVolumeDetachTimeoutSeconds` counts from it), `ibmRequestTime` |
| `lastDisruptionTime` | when this pool last asked IBM to remove capacity; every pool of the Cluster waits 3 minutes after the newest one |
| `caRotation` | while the control plane's CA rotation waits for the workers: `workersCreatedBefore` (the cutoff) and `workersToReplace` (the pool's workers whose Node is older, plus a replacement in flight); the control plane rotates once every pool reports 0 for the cutoff; absent otherwise |

In phase `WaitingForIBM`, CAPIBM has finished the drain and is about to call IBM, or IBM refused the call: with `E1437`
the pool reports `WaitingForClusterMinimum`, and with a 409 (`OperationInProgress`, IBM is busy with the cluster)
CAPIBM waits without a second call. The Nodes stay cordoned in both cases, and the call is repeated at most once every
3 minutes, after the workers were listed again.

## IBM cluster states

CAPIBM reads IBM's cluster `state` (the `State` column) and acts on it as follows. Unknown states are treated as an
existing cluster, with the state named in messages.

| IBM state | CAPIBM treats the cluster as | Effect |
|---|---|---|
| `requested`, `deploying` | Provisioning | `Creating`, checked every minute |
| `deployed`, `pending`, `normal` | Exists | normal operation; the master is usable from `deployed` |
| `warning`, `critical`, `error`, `unavailable`, `scaled_down` | Exists | reported; `Available` is `False` only when the probe fails (IBM's master health is only reported); `scaled_down` blocks worker operations, `unavailable` and `critical` block a master update |
| `updating` | Exists | `RollingOut` while updating (IBM was observed to report it as the master state while the cluster state stays `normal`); blocks a new master update request |
| `update_failed` | Exists | `MasterVersionUpToDate=False` `UpgradeFailed` while the master is below `spec.version` (named in the `True` message on `spec.version`): only IBM can repair it; no master update is requested while IBM reports it |
| `update_canceled` | Exists | `MasterVersionUpToDate=False` `UpgradeCanceled` while the master is below `spec.version`; the update is requested again an hour after the canceled request, also while IBM still shows it pending |
| `unsupported` | Exists | `MasterVersionUpToDate` stays `True` while the master runs the requested minor, and its message adds "IBM no longer supports \<minor\>: upgrade one minor at a time, starting with spec.version \<next-minor\>"; a master update is allowed; every worker operation is blocked (create, grow, shrink, replace, pool removal) |
| `create_failed`, `deploy_failed` | Failed | `CreateFailed` |
| `deleting`, `deleted`, `aborted`, `delete_failed` | GoneOutOfBand (outside a deletion) | `DeletedOutOfBand` |

## Annotations and labels

Written by CAPIBM (do not edit):

| Name | On | Meaning |
|---|---|---|
| `ibmcloudmanaged.controlplane.cluster.x-k8s.io/create-hold-until` | `IBMCloudManagedControlPlane` | RFC 3339 time before which no new create request is sent after a definitive refusal ([details](./troubleshooting.md#the-create-hold-after-a-refusal)) |
| `ibmcloudmanaged.controlplane.cluster.x-k8s.io/cluster-id`, `account-id`, `server`, `credential-*`, `fetched-at`, `refresh-checked-at`, `ca-*`, `kubeconfig-unauthorized-since`, `server-change-seen-at` | `<cluster>-kubeconfig` Secret | binding record and credential bookkeeping ([details](./kubeconfig-and-security.md#annotations-on-the-secret)) |
| `ibmcloudmanagedmachinepool.infrastructure.cluster.x-k8s.io/drain-start-time`, `drain-owner`, `cordoned`, `excluded-from-lb` | workload cluster Nodes | drain bookkeeping ([details](./worker-pools.md#what-survives-restarts-and-moves)) |
| label `node.kubernetes.io/exclude-from-external-load-balancers=true` | workload cluster Nodes being drained | asks the VPC load balancer to stop sending traffic to the Node (IBM honours it within about 1.5 minutes, observed on IKS 1.36); removed again if CAPIBM added it and the operation is aborted |

Read by CAPIBM (set them yourself):

| Name | On | Effect |
|---|---|---|
| `machine.cluster.x-k8s.io/exclude-node-draining` | `MachinePool` template metadata or `IBMCloudManagedMachinePool` | no cordon, no eviction before a worker removal |
| `machine.cluster.x-k8s.io/exclude-wait-for-node-volume-detach` | the same | no wait for volume detach |
| label `cluster.x-k8s.io/drain: skip` or `wait-completed` | Pods | never evicted, or waited for until completed |
| `cluster.x-k8s.io/paused` | Cluster API objects | pauses reconciliation (Cluster API) |
| `argocd.argoproj.io/sync-options: Prune=false`, `kustomize.toolkit.fluxcd.io/prune: disabled` | pool objects | prune protection for GitOps tools ([GitOps](./gitops.md#protect-pool-objects-from-pruning)); CAPIBM ignores them |

Other objects CAPIBM writes: the Lease `<cluster>-ibm-worker-disruption` (the disruption token, owned by the Cluster)
and the `<cluster>-kubeconfig` Secret.
