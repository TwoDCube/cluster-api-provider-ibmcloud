/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package managed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/kubeconfig"
	"sigs.k8s.io/cluster-api/util/secret"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/managedkubeconfig"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/workloadprobe"
)

// This file is the access part of the control plane's reconcile: once the IBM cluster exists and its control plane is
// ready, the control plane records spec.controlPlaneEndpoint and keeps it on IBM's control plane URL, keeps the
// <cluster>-kubeconfig Secret verified and on that URL, initializes, publishes the Kubernetes version the API server
// serves, and reports Available. The refresh decisions are pure (managedkubeconfig.Decide) and the kubeconfig is built
// from parts (managedkubeconfig.Build); this file gathers their inputs, makes the IBM calls and the probes they ask
// for, and writes the results.
//
// Management endpoint: "IBM's control plane URL" below means the URL of the control plane endpoint that
// spec.endpoints.management selects (ManagementServerURL): masterURL by default, or the private service endpoint or the
// virtual private endpoint.
// The endpoint, the kubeconfig's server, the trust tried first (CATrustFor), the endpoint type of IBM's admin kubeconfig
// (AdminKubeconfigEndpoint) and the probe all follow that one URL, and CAPIBM never falls back to another endpoint: the
// user chose the network path. A selected URL IBM has not reported yet is waited for (waitForManagementURL).
//
// Endpoint changes: IBM never gives a control plane URL to another cluster but can change a cluster's own (confirmed by
// the IKS API team, 2026-11-23: for example from a NodePort to port 443 when an OpenShift control plane goes from 4.21
// to 4.22 in some regions). CAPIBM then moves spec.controlPlaneEndpoint to the new URL at once (followEndpoint), and
// the Secret once a kubeconfig for it passed the probe (managedkubeconfig.Decide's ServerChanged rule).
// Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22), IBM reports the new URL minutes before it answers there,
// and the old public URL stops answering at the moment the new one starts to, so for MovedControlPlaneSettleTime after
// CAPIBM first saw the move a failed probe of the new address is retried every MovedControlPlaneRetryInterval and
// reported as IBM still moving the control plane (MovedControlPlaneSettling, the server-change-seen-at annotation);
// only after that does KubeconfigReady ask for a network change. Cluster API copies the endpoint into the Cluster only
// while the Cluster has none, so the Cluster keeps the first value; Cluster API reaches the workload cluster only
// through the Secret, and KubeconfigReady explains the stale Cluster field (ClusterEndpointNote). CAPIBM never writes
// the Cluster.
//
// Trust: everything in the Secret, annotations included, can be written by anyone in the namespace. CAPIBM writes a
// credential only for a bound cluster (DecideBinding Known), only into a Secret it owns, and only after the new
// kubeconfig passed a probe (verify before write); a forged annotation only shifts a timer within the bounds of
// KubeconfigPolicy. A user-provided Secret is never modified.
//
// Secrets: condition messages, events and annotations carry no secret material and no API-server text. They name a
// failed probe by its step and class only (probeFailureText), never by workloadprobe.Result.Username, which names the
// IAM identity behind IBM's admin certificate; the identity CAPIBM acts as is named only by its
// credentials.Identity.Description.

// The annotations CAPIBM writes on a <cluster>-kubeconfig Secret it owns. They hold no secret material;
// controlplanev1.KubeconfigClusterIDAnnotation is the first of them. None of them records which IAM identity fetched
// the credential: the refresh does not depend on it, and a later release that lets Clusters use different credentials
// can add such a record without a migration.
const (
	// KubeconfigAccountIDAnnotation is the IBM Cloud account of the cluster, read from the cluster CRN, never from the
	// credentials CAPIBM runs with; the IBMClusterNotVisible message names it.
	KubeconfigAccountIDAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "account-id"
	// KubeconfigServerAnnotation is the API server URL of the stored kubeconfig; it follows IBM's control plane URL, or
	// the URL spec.endpoints.management selects (ManagementServerURL).
	KubeconfigServerAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "server"
	// KubeconfigCredentialTypeAnnotation names the credential type; always KubeconfigCredentialTypeClientCertificate.
	KubeconfigCredentialTypeAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "credential-type"
	// KubeconfigCredentialNotBeforeAnnotation is the client certificate's notBefore (RFC 3339).
	KubeconfigCredentialNotBeforeAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "credential-not-before"
	// KubeconfigCredentialNotAfterAnnotation is the client certificate's notAfter (RFC 3339).
	KubeconfigCredentialNotAfterAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "credential-not-after"
	// KubeconfigCredentialFingerprintAnnotation is the client certificate's SHA-256 fingerprint ("sha256:<hex>"), which
	// matches the Kubernetes audit credential ID.
	KubeconfigCredentialFingerprintAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "credential-fingerprint"
	// KubeconfigFetchedAtAnnotation is when CAPIBM fetched the stored credential from IBM (RFC 3339).
	KubeconfigFetchedAtAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "fetched-at"
	// KubeconfigRefreshCheckedAtAnnotation is when the latest refresh attempt left the stored credential in place: IBM
	// returned the same certificate (it returns the admin certificate it minted on every fetch, observed on IBM Cloud), or
	// the new one failed verification. managedkubeconfig.Decide's backoff waits from it.
	KubeconfigRefreshCheckedAtAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "refresh-checked-at"
	// KubeconfigCAModeAnnotation is the trust mode that verified the stored kubeconfig (managedkubeconfig.CATrust).
	KubeconfigCAModeAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "ca-mode"
	// KubeconfigCAFingerprintAnnotation is the embedded CA bundle's fingerprint; only with ClusterCA trust.
	KubeconfigCAFingerprintAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "ca-fingerprint"
	// KubeconfigCANotAfterAnnotation is the embedded CA bundle's earliest notAfter (RFC 3339); only with ClusterCA trust.
	KubeconfigCANotAfterAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "ca-not-after"
	// KubeconfigCAFetchedAtAnnotation is when the embedded CA was last fetched or confirmed (RFC 3339); only with
	// ClusterCA trust.
	KubeconfigCAFetchedAtAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "ca-fetched-at"
	// KubeconfigCARotationMarkerAnnotation is the CA rotation marker the stored kubeconfig was refreshed for
	// ("<status>|<actionTriggerDate>|<actionCompletedDate>" of IBM's caCertRotationStatus, CARotationMarkerOf); absent
	// while IBM reports no CA rotation ever started. It changes at every step of a CA rotation.
	KubeconfigCARotationMarkerAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "ca-rotation-marker"
	// KubeconfigUnauthorizedSinceAnnotation is the start of the current run of 401 answers to the stored credential
	// (RFC 3339): set on the first 401 of a run and removed on the next successful probe, so that the refresh backoff
	// survives a controller restart without an API field. It is never derived from the KubeconfigReady lastTransitionTime,
	// which other False reasons also move. A forged or unparseable value only shifts the backoff within
	// [MinRequeue, AuthFailureBackoffMax] of KubeconfigPolicy. Only on CAPIBM-owned Secrets.
	KubeconfigUnauthorizedSinceAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "kubeconfig-unauthorized-since"
	// KubeconfigServerChangeSeenAtAnnotation is when CAPIBM first saw IBM's control plane URL differ from the stored
	// kubeconfig's server (RFC 3339): written by the first refresh attempt for the new address that failed, kept while
	// the attempts fail, and removed once a kubeconfig for the new address is written or the two agree again.
	// MovedControlPlaneSettleTime runs from it (MovedControlPlaneSettling). A forged value only moves the retry cadence
	// and the wording of KubeconfigReady:
	// one in the future is replaced by the time of the attempt, so the settling time stays bounded.
	KubeconfigServerChangeSeenAtAnnotation = controlplanev1.KubeconfigAnnotationPrefix + "server-change-seen-at"
)

// KubeconfigCredentialTypeClientCertificate is the value of KubeconfigCredentialTypeAnnotation: IBM's admin client
// certificate, the only credential CAPIBM writes. It is the one static credential IBM issues for both IKS and ROKS;
// CAPIBM never uses an OpenShift OAuth token instead.
const KubeconfigCredentialTypeClientCertificate = "ClientCertificate"

// kubeconfigOwnedAnnotations are every annotation CAPIBM manages on a Secret it owns. A write replaces exactly these
// keys and leaves every other annotation as it is.
func kubeconfigOwnedAnnotations() []string {
	return []string{
		controlplanev1.KubeconfigClusterIDAnnotation, KubeconfigAccountIDAnnotation, KubeconfigServerAnnotation,
		KubeconfigCredentialTypeAnnotation, KubeconfigCredentialNotBeforeAnnotation, KubeconfigCredentialNotAfterAnnotation,
		KubeconfigCredentialFingerprintAnnotation, KubeconfigFetchedAtAnnotation, KubeconfigRefreshCheckedAtAnnotation,
		KubeconfigCAModeAnnotation, KubeconfigCAFingerprintAnnotation, KubeconfigCANotAfterAnnotation,
		KubeconfigCAFetchedAtAnnotation, KubeconfigCARotationMarkerAnnotation, KubeconfigUnauthorizedSinceAnnotation,
		KubeconfigServerChangeSeenAtAnnotation,
	}
}

// EventReasonAdminCertificateExpiring is the Warning event of an admin certificate that has passed the
// ExpiryWarningFraction of its lifetime (10% left, KubeconfigPolicy) while IBM still serves it, although IBM issues a
// new one once 15% is left (KubeconfigPolicy cites the IKS API team); a CA rotation re-issues it too.
const EventReasonAdminCertificateExpiring = "AdminCertificateExpiring"

// EventReasonControlPlaneEndpointChanged is the Normal event of the reconcile in which CAPIBM sets
// spec.controlPlaneEndpoint to IBM's control plane URL after it held another address (followEndpoint): IBM moved the
// control plane, or someone else wrote the field, and the text says which when CAPIBM can tell (endpointChangeMessage).
// It names the old and the new address, so that the change stays visible after the KubeconfigReady message has moved
// on; events expire, the KubeconfigReady note does not.
const EventReasonControlPlaneEndpointChanged = "ControlPlaneEndpointChanged"

// EventReasonAdminKubeconfigServerDiffers is the Warning event of a fetch of IBM's admin kubeconfig for a Private or
// VirtualPrivateEndpoint management endpoint whose server names another address than the URL getCluster reports for
// that endpoint (AdminKubeconfigServerNote). CAPIBM builds its kubeconfig for getCluster's URL, the address
// spec.controlPlaneEndpoint records, and writes it only once it passed the probe, so the event reports a disagreement
// of IBM's two answers rather than a failure. It is an event, not a KubeconfigReady note, because the admin kubeconfig
// is fetched only on a refresh and a note recomputed from it on every reconcile would come and go. Default keeps the
// behaviour it had before the management endpoint choice: IBM's default kubeconfig names masterURL (observed on IBM
// Cloud) and its server is not compared.
const EventReasonAdminKubeconfigServerDiffers = "AdminKubeconfigServerDiffers"

// controlPlaneKind is the kind of the control plane, for the kubeconfig Secret's controller owner reference.
const controlPlaneKind = "IBMCloudManagedControlPlane"

// effectiveManagementEndpoint returns spec.endpoints.management with an omitted value read as Default, the value the
// spec-level CEL rule compares as well. m is the field's value.
func effectiveManagementEndpoint(m controlplanev1.ManagementEndpoint) controlplanev1.ManagementEndpoint {
	if m == "" {
		return controlplanev1.ManagementEndpointDefault
	}
	return m
}

// ManagementURLNotReportedError is ManagementServerURL's error when IBM reports the URL that spec.endpoints.management
// selects as "" (IBM sets it once the control plane is deployed). The caller waits for it and never uses another URL
// instead.
type ManagementURLNotReportedError struct {
	// ClusterID is the IBM cluster.
	ClusterID string
	// Field is the name of getCluster's field that is empty: masterURL, privateServiceEndpointURL or
	// virtualPrivateEndpointURL.
	Field string
}

// Error says which URL IBM has not reported for which cluster.
func (e *ManagementURLNotReportedError) Error() string {
	return fmt.Sprintf("IBM reports no %s for cluster %s yet; it is set once the control plane is deployed", e.Field, e.ClusterID)
}

// EndpointFromServerURL returns spec.controlPlaneEndpoint for an API server URL that ManagementServerURL selected: its
// host and its port. Cluster API copies only an endpoint with a host and a non-zero port, so a URL without one of them
// is an error.
//
// Parameters:
//   - server: an https URL with a host and an explicit port, as ManagementServerURL returns it.
//
// It returns an error naming the URL when it does not parse or lacks the host or a port between 1 and 65535.
func EndpointFromServerURL(server string) (controlplanev1.APIEndpoint, error) {
	u, err := url.Parse(server)
	if err != nil {
		return controlplanev1.APIEndpoint{}, fmt.Errorf("API server URL %q does not parse: %w", server, err)
	}
	port, err := strconv.ParseInt(u.Port(), 10, 32)
	if u.Hostname() == "" || err != nil || port < 1 || port > 65535 {
		return controlplanev1.APIEndpoint{}, fmt.Errorf("API server URL %q needs a host and a port between 1 and 65535", server)
	}
	return controlplanev1.APIEndpoint{Host: u.Hostname(), Port: int32(port)}, nil
}

// KubeconfigReadyNote is a note in a KubeconfigReady message: of a True condition, and for NoteServerNotControlPlaneURL
// also of a False one (a user-provided Secret that fails the probe). Its values start the message parts, so that an
// operator (and the tests) can tell them apart.
type KubeconfigReadyNote string

const (
	// NoteEndpointChanged says that IBM serves the API server at another address than the Cluster's
	// spec.controlPlaneEndpoint, which Cluster API copied once and never updates (ClusterEndpointNote); the control
	// plane's endpoint and the kubeconfig follow IBM.
	NoteEndpointChanged KubeconfigReadyNote = "EndpointChanged"
	// NoteServerNotControlPlaneURL says that a user-provided Secret's server is none of the addresses IBM reports for
	// the cluster (UserServerNote): CAPIBM never modifies such a Secret, and IBM can move a control plane. It ends the
	// message of a True condition, and of a False one when the Secret fails the probe.
	NoteServerNotControlPlaneURL KubeconfigReadyNote = "ServerNotControlPlaneURL"
	// NoteEndpointMoving says that IBM moved the control plane and the Secret keeps the old address, which still passes
	// the probe, until a kubeconfig for the new address passes; within MovedControlPlaneSettleTime of the move
	// (MovedControlPlaneNote).
	NoteEndpointMoving KubeconfigReadyNote = "EndpointMoving"
	// NoteAdminCertificateExpiring says that the admin certificate has passed the ExpiryWarningFraction of its
	// lifetime while IBM still serves it.
	NoteAdminCertificateExpiring KubeconfigReadyNote = "AdminCertificateExpiring"
	// NoteCARotationInProgress says that IBM works on a step of a CA rotation (create_in_progress or rotating) while the
	// stored kubeconfig passes the probe: CAPIBM polls every minute and refreshes the kubeconfig when the step ends. It
	// has the name of the reason KubeconfigReady Unknown takes when the probe or a refresh fails during such a step.
	NoteCARotationInProgress KubeconfigReadyNote = "CARotationInProgress"
	// NoteCARotationWaiting says that IBM created a new CA for the cluster (ready_for_rotation) and waits for every
	// worker to be replaced and for the rotate, which CAPIBM does while spec.certificateAuthority.rotateAfter asks for
	// the rotation (caRotationNextStep); control plane updates wait until the rotation completes.
	NoteCARotationWaiting KubeconfigReadyNote = "CARotationWaiting"
	// NoteCARotationStatusUnknown says that IBM reports a CA rotation status CAPIBM does not know; control plane
	// updates wait until IBM reports a known one (CARotationBlocksVersionUpdate).
	NoteCARotationStatusUnknown KubeconfigReadyNote = "CARotationStatusUnknown"
)

// controlPlaneAccess is what the kubeconfig step learned in one reconcile; the initialization, version and Available
// steps read it.
type controlPlaneAccess struct {
	// verified is true when the Secret in place passed a probe in this reconcile, as it was stored or as CAPIBM has just
	// written it.
	verified bool
	// probe is that passing probe's result; its GitVersion feeds status.versions.
	probe workloadprobe.Result
	// failure is the last probe failure when verified is false; nil when no probe ran.
	failure error
	// clusterIDRecorded is true when the Secret in place may initialize the control plane: a CAPIBM-owned Secret carrying
	// cluster-id == status.clusterID, or a user-provided Secret.
	clusterIDRecorded bool
	// retry is the outcome of a refresh attempt that failed in this reconcile (afterFailedRefresh); the zero value when
	// none failed, or when Decide's backoff after the recorded attempt spaces the next one. It replaces the step's Done,
	// so that the failure's error class (kubernetesservice.Classify), not Decide's MinRequeue, brings the next reconcile.
	retry Outcome
}

// reconcileAccess runs the access steps for a bound IBM cluster that exists (class Exists): the endpoint, the
// kubeconfig Secret, initialization, the reported Kubernetes version and Available.
//
// They run while IBM reports the control plane ready (IsControlPlaneReady), and also while IBM updates a control plane
// CAPIBM has initialized (controlPlaneUpdatingInService): IBM keeps such a control plane serving (observed on IBM Cloud
// for every control plane update of the IKS e2e lane and the ROKS 4.21 -> 4.22 update in ca-mon), so the probe of the
// stored kubeconfig keeps deciding Available instead of a ControlPlaneNotReady for the 18 to 40 minutes of the update.
// During such an update no kubeconfig refresh starts and the control plane's endpoint does not move while the stored
// kubeconfig passes the probe:
// IBM changes neither the control plane URL nor the admin certificate during an update (it changed the URL in the
// answer that ended the 4.21 -> 4.22 update, observed on IBM Cloud 2026-11-26), and both happen in the first reconcile
// after it.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the cluster GetCluster returned.
func (s *ControlPlaneScope) reconcileAccess(ctx context.Context, c *kubernetesservice.Cluster) Outcome {
	updating := s.controlPlaneUpdatingInService(c)
	if !IsControlPlaneReady(c) && !updating {
		s.waitForControlPlaneKubeconfig(c)
		return s.reportControlPlane(c)
	}
	server, err := ManagementServerURL(s.ControlPlane.Spec.Distribution, s.ControlPlane.Spec.Endpoints.Management, c)
	var notReported *ManagementURLNotReportedError
	if errors.As(err, &notReported) {
		return s.waitForManagementURL(c, notReported)
	}
	if err != nil {
		// A control plane URL CAPIBM cannot use (for example one that is not https) writes neither the endpoint nor a
		// kubeconfig, and the probe of the stored kubeconfig does not run. It goes through report, not notProvisioned:
		// IBM reports the control plane ready, so the URL says nothing about whether an initialized control plane is
		// up, and Available is Unknown then (setAvailableForFailure), as when CAPIBM cannot read the cluster.
		reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason
		message := fmt.Sprintf("CAPIBM cannot use the control plane URL that IBM reports: %v; it writes no endpoint and no kubeconfig", err)
		return s.report(ctx, cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)})
	}
	if s.endpointAsRead == (controlplanev1.APIEndpoint{}) {
		return s.recordEndpoint(c, server)
	}
	if !updating {
		s.followEndpoint(ctx, c, server)
	}
	access, outcome, ok := s.reconcileKubeconfig(ctx, c, server, updating)
	if !ok {
		return outcome
	}
	if updating && !access.verified {
		// The stored kubeconfig fails during the update: IBM may have moved the control plane after all, so the
		// endpoint follows IBM's URL now rather than after the update.
		s.followEndpoint(ctx, c, server)
	}
	s.initialize(access)
	s.reportVersions(c, access)
	available := s.reportAvailable(c, access)
	if access.retry.Kind != "" {
		// A refresh attempt failed: its error class sets the next reconcile. The steps above still ran, because the stored
		// Secret may be verified and the cluster available while a refresh fails.
		return access.retry
	}
	return available
}

// controlPlaneUpdatingInService reports whether the access steps treat the control plane as usable although IBM does
// not report it ready, because IBM updates it in service (IsControlPlaneUpdatingInService): only for a control plane
// CAPIBM has initialized with a recorded endpoint, so that a cluster that never became available still waits for IBM's
// Ready (reportControlPlane). c is the cluster GetCluster returned.
func (s *ControlPlaneScope) controlPlaneUpdatingInService(c *kubernetesservice.Cluster) bool {
	return ptr.Deref(s.ControlPlane.Status.Initialization.ControlPlaneInitialized, false) &&
		s.endpointAsRead != (controlplanev1.APIEndpoint{}) && IsControlPlaneUpdatingInService(c)
}

// recordEndpoint writes spec.controlPlaneEndpoint from the selected server URL in the reconcile that first sees the
// control plane ready, and returns: the deferred patch persists it, and the update event of that spec change brings the
// next reconcile at once. Returning here keeps initialization out of this reconcile, so controlPlaneInitialized is
// never persisted before the endpoint (initialize reads the endpoint as read).
//
// Parameters:
//   - c is the cluster.
//   - server is ManagementServerURL's answer.
func (s *ControlPlaneScope) recordEndpoint(c *kubernetesservice.Cluster, server string) Outcome {
	endpoint, err := EndpointFromServerURL(server)
	if err != nil {
		return s.notProvisioned(controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason,
			fmt.Sprintf("CAPIBM cannot use the control plane URL that IBM reports for cluster %s: %v", c.ID, err))
	}
	s.ControlPlane.Spec.ControlPlaneEndpoint = endpoint
	return s.reportControlPlane(c)
}

// followEndpoint keeps a recorded spec.controlPlaneEndpoint on IBM's control plane URL. IBM can change a cluster's
// control plane URL (confirmed by the IKS API team, 2026-11-23), and the contract says the control plane's endpoint
// names where the API server is, so the field moves in the reconcile that first sees the new URL with the control plane
// ready, before the kubeconfig Secret has been verified against it: the first recording is not gated on the probe
// either, and KubeconfigReady says whether the management cluster can reach the new address. The deferred patch
// persists the field (the CEL rule forbids only its removal); a value anyone else wrote is overwritten the same way.
// The change is logged and recorded as the Normal event ControlPlaneEndpointChanged, worded by what replaced the old
// value (endpointChangeCause): a move by IBM only when CAPIBM's own kubeconfig Secret still names the old address, so
// that an edit by a user or a GitOps tool is never blamed on IBM. Hosts compare without case, so a spelling change of
// the same host writes nothing; ManagementServerURL already turned a URL without a port into port 443.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - c is the bound cluster, control plane ready.
//   - server is ManagementServerURL's answer.
func (s *ControlPlaneScope) followEndpoint(ctx context.Context, c *kubernetesservice.Cluster, server string) {
	endpoint, err := EndpointFromServerURL(server)
	current := s.ControlPlane.Spec.ControlPlaneEndpoint
	if err != nil || SameEndpoint(current, endpoint) {
		// ManagementServerURL always returns a host and a port, so err is a programming error; writing nothing is safe.
		return
	}
	s.ControlPlane.Spec.ControlPlaneEndpoint = endpoint
	cause := s.endpointChangeCause(ctx, current, endpoint)
	logMessage, message := endpointChangeMessage(cause, c.ID, bindingEndpoint(current), bindingEndpoint(endpoint))
	if clusterEndpoint := s.Cluster.Spec.ControlPlaneEndpoint; clusterEndpoint.IsValid() && !sameClusterEndpoint(clusterEndpoint, endpoint) {
		message += fmt.Sprintf("; Cluster %s keeps spec.controlPlaneEndpoint %s, because Cluster API copies the endpoint only "+
			"once (KubeconfigReady explains)", s.Cluster.Name, clusterEndpoint.String())
	}
	ctrl.LoggerFrom(ctx).Info(logMessage, "ibmCluster", c.ID, "from", bindingEndpoint(current),
		"to", bindingEndpoint(endpoint))
	s.params.Recorder.Event(s.ControlPlane, corev1.EventTypeNormal, EventReasonControlPlaneEndpointChanged, message)
}

// endpointChange is what replaced spec.controlPlaneEndpoint with IBM's control plane URL, as far as CAPIBM can tell
// (endpointChangeCause).
type endpointChange int

const (
	// endpointChangeUnknown: no CAPIBM-owned kubeconfig Secret tells (none yet, a user-provided one, or one whose server
	// names neither address), so IBM may have moved the control plane or someone else may have written the field.
	endpointChangeUnknown endpointChange = iota
	// endpointMovedByIBM: CAPIBM's own Secret names the old address, which CAPIBM wrote from IBM's control plane URL,
	// so the old value was IBM's URL and IBM moved the control plane.
	endpointMovedByIBM
	// endpointWrittenElsewhere: CAPIBM's own Secret already names IBM's current URL, so IBM's URL did not change and
	// the old value was written by someone else (a user, a GitOps tool, a restore); CAPIBM set it back.
	endpointWrittenElsewhere
)

// endpointChangeCause tells a move by IBM from an edit of spec.controlPlaneEndpoint by the kubeconfig Secret CAPIBM
// owns: CAPIBM writes it only from IBM's control plane URL and only after it passed the probe, so its server is the
// last IBM URL CAPIBM saw working. The Secret is read through loadKubeconfigSecret, whose single read per reconcile the
// kubeconfig step reuses; a failed read is reported by that step and leaves the cause unknown here.
//
// Parameters:
//   - ctx is the reconcile context.
//   - from is spec.controlPlaneEndpoint before the change.
//   - to is the endpoint of IBM's control plane URL.
func (s *ControlPlaneScope) endpointChangeCause(ctx context.Context, from, to controlplanev1.APIEndpoint) endpointChange {
	stored, err := s.loadKubeconfigSecret(ctx)
	if err != nil || stored == nil || !kubeconfigSecretOwned(stored, s.ControlPlane) {
		return endpointChangeUnknown
	}
	server, err := managedkubeconfig.Server(stored.Data[secret.KubeconfigDataName])
	if err != nil {
		return endpointChangeUnknown
	}
	address, ok := bindingURLHostPort(server)
	switch {
	case !ok:
		return endpointChangeUnknown
	case address == strings.ToLower(bindingEndpoint(from)):
		return endpointMovedByIBM
	case address == strings.ToLower(bindingEndpoint(to)):
		return endpointWrittenElsewhere
	}
	return endpointChangeUnknown
}

// endpointChangeMessage returns the log message and the ControlPlaneEndpointChanged event text of a change of
// spec.controlPlaneEndpoint to IBM's control plane URL. Only a move CAPIBM can attribute to IBM says that IBM moved the
// control plane; a value written by someone else is reported as set back, and an unknown cause names both
// possibilities.
//
// Parameters:
//   - cause is endpointChangeCause's answer.
//   - clusterID is the IBM cluster ID.
//   - from is the old value as host:port.
//   - to is IBM's control plane URL as host:port.
func endpointChangeMessage(cause endpointChange, clusterID, from, to string) (string, string) {
	switch cause {
	case endpointMovedByIBM:
		return "IBM moved the control plane of the cluster; following it",
			fmt.Sprintf("IBM moved the API server of cluster %s from %s to %s; CAPIBM updated spec.controlPlaneEndpoint, "+
				"and the kubeconfig Secret follows once a kubeconfig for the new address passes the probe", clusterID, from, to)
	case endpointWrittenElsewhere:
		return "spec.controlPlaneEndpoint was not IBM's control plane URL; setting it back",
			fmt.Sprintf("spec.controlPlaneEndpoint was %s, which is not the control plane URL IBM reports for cluster %s; that URL is "+
				"still %s, the address the kubeconfig Secret names, so CAPIBM set the field back to it (the field follows "+
				"IBM's control plane URL, and a value written by anyone else is replaced)", from, clusterID, to)
	default:
		return "spec.controlPlaneEndpoint is not IBM's control plane URL; following IBM",
			fmt.Sprintf("spec.controlPlaneEndpoint was %s, but IBM serves the API server of cluster %s at %s (IBM moved the "+
				"control plane, or someone else wrote the field); CAPIBM set it to %s, and the kubeconfig Secret follows once a "+
				"kubeconfig for the new address passes the probe (a user-provided Secret is never modified)", from, clusterID, to, to)
	}
}

// SameEndpoint reports whether two control plane endpoints name the same address: equal ports and hosts that are equal
// without case (DNS names are case-insensitive).
//
// Parameters:
//   - a and b are the endpoints.
func SameEndpoint(a, b controlplanev1.APIEndpoint) bool {
	return a.Port == b.Port && strings.EqualFold(a.Host, b.Host)
}

// sameClusterEndpoint is SameEndpoint for the Cluster's endpoint, which has Cluster API's type.
//
// Parameters:
//   - a is the Cluster's spec.controlPlaneEndpoint.
//   - b is the control plane's endpoint.
func sameClusterEndpoint(a clusterv1.APIEndpoint, b controlplanev1.APIEndpoint) bool {
	return SameEndpoint(controlplanev1.APIEndpoint{Host: a.Host, Port: a.Port}, b)
}

// waitForControlPlaneKubeconfig reports that the kubeconfig waits for the control plane (WaitingForControlPlane),
// unless a verified Secret is already reported: a control plane that is briefly not ready does not invalidate a working
// Secret. c is the cluster.
func (s *ControlPlaneScope) waitForControlPlaneKubeconfig(c *kubernetesservice.Cluster) {
	if conditions.IsTrue(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition) {
		return
	}
	s.setKubeconfigReady(metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyWaitingForControlPlaneReason,
		fmt.Sprintf("The control plane of IBM cluster %s is not ready yet; CAPIBM writes the kubeconfig Secret once it is", c.ID))
}

// waitForManagementURL reports a control plane that IBM reports ready while the URL that spec.endpoints.management
// selects is still "": IBM sets the private service endpoint and VPE URLs once the control plane is deployed (observed
// on IBM Cloud; see ManagementServerURL), so the access steps wait for it rather than take another URL, which the
// management cluster may not reach or may reach only over a network the user did not choose. KubeconfigReady is
// WaitingForControlPlane unless a verified Secret is already reported (as waitForControlPlaneKubeconfig), Available is
// WaitingForIBMCluster, and the next reconcile comes at the provisioning cadence. Neither the endpoint nor a kubeconfig
// is written.
//
// Parameters:
//   - c is the cluster, control plane ready or updated in service.
//   - notReported is ManagementServerURL's error, naming the empty field.
func (s *ControlPlaneScope) waitForManagementURL(c *kubernetesservice.Cluster, notReported *ManagementURLNotReportedError) Outcome {
	selected := fmt.Sprintf("spec.endpoints.management %s selects IBM's %s, which IBM does not report for cluster %s yet "+
		"(IBM sets it once the control plane is deployed)", effectiveManagementEndpoint(s.ControlPlane.Spec.Endpoints.Management),
		notReported.Field, notReported.ClusterID)
	if !conditions.IsTrue(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition) {
		s.setKubeconfigReady(metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyWaitingForControlPlaneReason,
			fmt.Sprintf("%s; CAPIBM writes spec.controlPlaneEndpoint and the kubeconfig Secret once IBM reports it", selected))
	}
	reason := controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason
	s.setAvailable(reason, fmt.Sprintf("The control plane of IBM cluster %s is ready, but %s; CAPIBM manages the cluster only through "+
		"that endpoint and waits for it", c.ID, selected))
	return NotDone(IntervalClusterProvisioning, reason)
}

// reconcileKubeconfig reads the Cluster's <cluster>-kubeconfig Secret and reconciles it as a CAPIBM-owned or a
// user-provided Secret. ok is false when outcome ends the reconcile (a failed read or write).
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the bound cluster, control plane ready or updated in service.
//   - server is ManagementServerURL's answer.
//   - updating is true while IBM updates the control plane in service (controlPlaneUpdatingInService): no refresh
//     starts while the stored kubeconfig passes the probe.
func (s *ControlPlaneScope) reconcileKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, server string,
	updating bool) (controlPlaneAccess, Outcome, bool) {
	stored, err := s.loadKubeconfigSecret(ctx)
	if err != nil {
		return controlPlaneAccess{}, s.kubeconfigTransient(err), false
	}
	if stored != nil && !kubeconfigSecretOwned(stored, s.ControlPlane) {
		return s.reconcileUserProvidedKubeconfig(ctx, c, stored, server), Outcome{}, true
	}
	return s.reconcileOwnedKubeconfig(ctx, c, server, stored, updating)
}

// kubeconfigTransient reports a failed read or write of the kubeconfig Secret, which a retry may fix; the condition
// keeps CAPIBM's text and the controller log gets the error with the outcome. err is the failure.
func (s *ControlPlaneScope) kubeconfigTransient(err error) Outcome {
	if !conditions.IsTrue(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition) {
		s.setKubeconfigReady(metav1.ConditionFalse, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason,
			fmt.Sprintf("CAPIBM could not read or write Secret %s; it retries, and the controller log names the cause", s.kubeconfigSecretName()))
	}
	return Transient(err)
}

// reconcileUserProvidedKubeconfig respects a Secret CAPIBM does not own: it never modifies it, accepts it only with the
// cluster-name label and a non-empty value key (CAPI's ClusterCache reads kubeconfigs only through a cache restricted
// to that label), and probes it; initialization needs a passing probe. Because IBM can move a control plane, both
// reports add the ServerNotControlPlaneURL note when the Secret's server is none of IBM's addresses for the cluster
// (UserServerNote), and a passing one adds the EndpointChanged note of the Cluster (ClusterEndpointNote) as the owned
// Secret's report does.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the bound cluster, control plane ready.
//   - stored is the Secret.
//   - server is ManagementServerURL's answer.
func (s *ControlPlaneScope) reconcileUserProvidedKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, stored *corev1.Secret,
	server string) controlPlaneAccess {
	invalid := controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretInvalidReason
	if problem := UserProvidedSecretProblem(stored); problem != "" {
		s.setKubeconfigReady(metav1.ConditionFalse, invalid, problem)
		return controlPlaneAccess{}
	}
	value := stored.Data[secret.KubeconfigDataName]
	serverNote := UserServerNote(stored.Name, value, server, c)
	result, err := s.params.Prober.Probe(ctx, value)
	if err != nil {
		logProbeFailure(ctx, "user-provided kubeconfig", err)
		reason := kubeconfigProbeReason(err)
		if workloadprobe.ReasonOf(err) == workloadprobe.FailureInvalidKubeconfig {
			reason = invalid
		}
		s.setKubeconfigReady(metav1.ConditionFalse, reason, joinNotes(fmt.Sprintf("The user-provided Secret %s did not pass the "+
			"probe: %s; CAPIBM never modifies it, so put a working kubeconfig of the cluster into it", stored.Name,
			probeFailureText(err)), serverNote))
		return controlPlaneAccess{failure: err, clusterIDRecorded: true}
	}
	s.setKubeconfigReady(metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyUserProvidedSecretReason,
		joinNotes(fmt.Sprintf("Secret %s is provided by the user; CAPIBM probes it but never modifies it", stored.Name), serverNote,
			s.endpointNote(server)))
	return controlPlaneAccess{verified: true, probe: result, clusterIDRecorded: true}
}

// joinNotes joins the non-empty parts of a condition message with "; ", the separator hasNote splits on.
//
// Parameters:
//   - parts are the sentence and the notes; empty ones are left out.
func joinNotes(parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(part string) bool { return part == "" }), "; ")
}

// UserProvidedSecretProblem returns why a user-provided kubeconfig Secret cannot be used, or "" when it can (the
// UserProvidedSecretInvalid message): CAPI's ClusterCache reads kubeconfig Secrets only through a cache restricted to
// the cluster.x-k8s.io/cluster-name label (core/setup/setup.go:51-70), so without the label it would never connect
// while CAPIBM's own probe succeeds, and the kubeconfig lives in the value key.
//
// Parameters:
//   - s: the Secret; nil is reported as missing.
func UserProvidedSecretProblem(s *corev1.Secret) string {
	if s == nil {
		return "The kubeconfig Secret does not exist"
	}
	var missing []string
	if _, ok := s.Labels[clusterv1.ClusterNameLabel]; !ok {
		missing = append(missing, fmt.Sprintf("the label %s (CAPI's ClusterCache reads only labelled kubeconfig Secrets)",
			clusterv1.ClusterNameLabel))
	}
	if len(s.Data[secret.KubeconfigDataName]) == 0 {
		missing = append(missing, fmt.Sprintf("a non-empty %q key holding the kubeconfig", secret.KubeconfigDataName))
	}
	if len(missing) == 0 {
		return ""
	}
	return fmt.Sprintf("The user-provided Secret %s lacks %s; CAPIBM never modifies a user-provided Secret, so add it to the "+
		"Secret", s.Name, strings.Join(missing, " and "))
}

// kubeconfigSecretOwned reports whether CAPIBM manages the kubeconfig Secret: a Secret of type cluster.x-k8s.io/secret
// is CAPIBM's (the KubeadmControlPlane rule), unless another object is its controller, in which case CAPIBM leaves it
// alone like any user-provided Secret.
//
// Parameters:
//   - s is the Secret.
//   - cp is the control plane.
func kubeconfigSecretOwned(s *corev1.Secret, cp *controlplanev1.IBMCloudManagedControlPlane) bool {
	if s.Type != clusterv1.ClusterSecretType {
		return false
	}
	owner := metav1.GetControllerOf(s)
	if owner == nil {
		return true
	}
	if owner.UID != "" && cp.UID != "" {
		return owner.UID == cp.UID
	}
	return owner.Kind == controlPlaneKind && owner.Name == cp.Name
}

// loadKubeconfigSecret returns the Cluster's <cluster>-kubeconfig Secret, or nil when it does not exist, read once per
// reconcile with the API reader (no cluster-wide Secret informer). The binding and the kubeconfig step share the read.
// ctx is the reconcile context.
func (s *ControlPlaneScope) loadKubeconfigSecret(ctx context.Context) (*corev1.Secret, error) {
	if s.kubeconfigSecretLoaded {
		return s.kubeconfigSecret, nil
	}
	key := client.ObjectKey{Namespace: s.Cluster.Namespace, Name: s.kubeconfigSecretName()}
	stored := &corev1.Secret{}
	if err := s.params.APIReader.Get(ctx, key, stored); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("reading the kubeconfig Secret %s: %w", key, err)
		}
		stored = nil
	}
	s.kubeconfigSecret, s.kubeconfigSecretLoaded = stored, true
	return stored, nil
}

// kubeconfigSecretName is the name of the Cluster's kubeconfig Secret, <cluster>-kubeconfig (CAPI contract).
func (s *ControlPlaneScope) kubeconfigSecretName() string {
	return secret.Name(s.Cluster.Name, secret.Kubeconfig)
}

// initialize sets status.initialization.controlPlaneInitialized: only when the object as read from the API server
// already has spec.controlPlaneEndpoint, so that it is never persisted before the endpoint (the patch helper writes
// spec and status in separate requests), and the Secret in place is verified and (when CAPIBM owns it) carries
// cluster-id == status.clusterID. Sticky: it is never set back to false. access is the kubeconfig step's result.
func (s *ControlPlaneScope) initialize(access controlPlaneAccess) {
	if s.endpointAsRead == (controlplanev1.APIEndpoint{}) || !access.verified || !access.clusterIDRecorded {
		return
	}
	s.ControlPlane.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
}

// reportVersions publishes the API server's Kubernetes version in status.versions and status.version from a successful
// probe, through ReportedKubernetesVersion: while IBM rolls the control plane it keeps the lower of the published and
// the probed version, so alternating answers from old and new API server replicas never change status. A value is
// written only when it changes.
//
// Parameters:
//   - c is the cluster; it says whether the control plane is rolling.
//   - access is the kubeconfig step's result.
func (s *ControlPlaneScope) reportVersions(c *kubernetesservice.Cluster, access controlPlaneAccess) {
	if !access.verified || access.probe.GitVersion == "" {
		return
	}
	status := &s.ControlPlane.Status
	current := ""
	if len(status.Versions) > 0 {
		current = status.Versions[0].Version
	}
	rolling := IsVersionUpdatePending(c) || c.State == clusterStateUpdating
	reported := ReportedKubernetesVersion(current, access.probe.GitVersion, rolling)
	if reported == "" || (reported == current && status.Version == reported && len(status.Versions) == 1) {
		return
	}
	status.Versions = []controlplanev1.StatusVersion{{Version: reported}}
	status.Version = reported
}

// reportAvailable sets Available: True once the control plane is initialized, the last probe passed and the cluster
// exists. IBM's control plane health never makes it False: a health other than normal does not mean that the control
// plane is unusable, and the control plane may be usable for its users and for Cluster API while IBM's health
// monitoring cannot reach it (Confirmed by the IKS API team, 2026-11-23); CAPIBM's own probe decides, and a health in
// UnhealthyControlPlaneHealth is only named in the message of the True condition (and reported in
// status.controlPlaneHealth). The cluster's ingress status is never consulted: it stays warning or critical on a
// cluster without a public gateway, observed on IBM Cloud. While IBM updates the control plane in service
// (IsControlPlaneUpdatingInService) the probe decides as well, and both messages name IBM's masterState and the phase
// of the update (versionUpdateNote). It returns Done: the controller's requeue also honours the kubeconfig deadline
// (KubeconfigRequeueAfter).
//
// Parameters:
//   - c is the cluster.
//   - access is the kubeconfig step's result.
func (s *ControlPlaneScope) reportAvailable(c *kubernetesservice.Cluster, access controlPlaneAccess) Outcome {
	initialized := ptr.Deref(s.ControlPlane.Status.Initialization.ControlPlaneInitialized, false)
	switch {
	case !initialized:
		s.setAvailable(controlplanev1.IBMCloudManagedControlPlaneAvailableWaitingForIBMClusterReason,
			fmt.Sprintf("The control plane of IBM cluster %s is ready; the control plane becomes available once CAPIBM has verified its "+
				"kubeconfig and initialized it", c.ID))
	case !access.verified:
		s.setAvailable(controlplanev1.IBMCloudManagedControlPlaneAvailableWorkloadAPIUnreachableReason,
			joinNotes(fmt.Sprintf("The last probe of the API server of IBM cluster %s did not pass: %s", c.ID, accessFailureText(access)),
				versionUpdateNote(c)))
	default:
		conditions.Set(s.ControlPlane, metav1.Condition{
			Type:    controlplanev1.IBMCloudManagedControlPlaneAvailableCondition,
			Status:  metav1.ConditionTrue,
			Reason:  controlplanev1.IBMCloudManagedControlPlaneAvailableReason,
			Message: joinNotes(versionUpdateNote(c), availableHealthNote(c)),
		})
	}
	return Done()
}

// versionUpdateNote says, for the Available message, that IBM updates the control plane in service
// (IsControlPlaneUpdatingInService), with IBM's masterState and the phase in CAPIBM's words ("requested" while
// masterState is deployed, "in progress" while it is updating), and that the probe of the API server decides Available
// meanwhile; "" when IBM is not updating the control plane that way. IBM's masterStatus is free text and never goes
// into a condition message, so a poll during the update writes the same condition as long as masterState stays.
//
// Parameters:
//   - c is the cluster GetCluster returned.
func versionUpdateNote(c *kubernetesservice.Cluster) string {
	if !IsControlPlaneUpdatingInService(c) {
		return ""
	}
	phase := "requested"
	if c.ControlPlaneState == controlPlaneStateRefreshing {
		phase = "in progress"
	}
	return fmt.Sprintf("IBM is updating the control plane of cluster %s (masterState %s, update %s); IBM keeps the control plane "+
		"serving during an update, so the probe of its API server decides Available", c.ID, cpToken(c.ControlPlaneState), phase)
}

// accessFailureText says why no probe passed: the probe failure, or that no verified kubeconfig exists. access is the
// kubeconfig step's result.
func accessFailureText(access controlPlaneAccess) string {
	if access.failure == nil {
		return "no verified kubeconfig Secret exists yet (see KubeconfigReady)"
	}
	return probeFailureText(access.failure)
}

// setKubeconfigReady sets KubeconfigReady.
//
// Parameters:
//   - status is the condition status.
//   - reason and message are the condition's; message may be empty.
func (s *ControlPlaneScope) setKubeconfigReady(status metav1.ConditionStatus, reason, message string) {
	conditions.Set(s.ControlPlane, metav1.Condition{
		Type:    controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

// KubeconfigRequeueAfter returns when the kubeconfig must be looked at again, as managedkubeconfig.Decide answered in
// this reconcile (a 401 backoff, a CA rotation poll, a certificate or CA deadline); 0 when Decide did not run. The
// controller requeues at the earlier of this and the step's interval, unless IBM rate limited a call of this
// reconcile: IBM's Retry-After is a lower bound for every call of the identity, and Decide does not know of it.
func (s *ControlPlaneScope) KubeconfigRequeueAfter() time.Duration {
	return s.kubeconfigRequeue
}

// probeFailureText describes a failed probe for a condition message by its step and class only, for example
// "SelfSubjectReview failed (Unauthorized)". Those are stable, so a repeated failure writes the same message and status
// is not patched again, and they carry no API-server text and no user name. The controller log gets the whole error
// (logProbeFailure).
//
// Parameters:
//   - err is the error of workloadprobe.Prober.Probe.
func probeFailureText(err error) string {
	var probeErr *workloadprobe.ProbeError
	if errors.As(err, &probeErr) {
		return fmt.Sprintf("%s failed (%s)", probeErr.Step, probeErr.Reason)
	}
	return "the probe failed"
}

// kubeconfigProbeReason maps a failed probe to the KubeconfigReady reason: an API server the management cluster cannot
// reach is EndpointUnreachable (private-only clusters need private connectivity), anything else means the credential or
// the trust did not verify. err is the error of workloadprobe.Prober.Probe.
func kubeconfigProbeReason(err error) string {
	if workloadprobe.ReasonOf(err) == workloadprobe.FailureUnreachable {
		return controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyEndpointUnreachableReason
	}
	return controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyVerificationFailedReason
}

// logProbeFailure logs a failed probe with its whole error, which carries no API-server message and no user name.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - what names the probed kubeconfig.
//   - err is the error of workloadprobe.Prober.Probe.
func logProbeFailure(ctx context.Context, what string, err error) {
	ctrl.LoggerFrom(ctx).Info("A kubeconfig did not pass the probe", "kubeconfig", what, "error", err.Error())
}

// endpointNote returns the EndpointChanged note of this control plane's Cluster (ClusterEndpointNote); "" when the
// Cluster's endpoint is IBM's address or not set yet. server is ManagementServerURL's answer.
func (s *ControlPlaneScope) endpointNote(server string) string {
	return ClusterEndpointNote(s.Cluster.Name, s.Cluster.Spec.ControlPlaneEndpoint, server)
}

// ClusterEndpointNote returns the EndpointChanged note of a True KubeconfigReady when the Cluster's
// spec.controlPlaneEndpoint is set and names another address than IBM's control plane URL, or "" otherwise (not set
// yet, the same address, or a server URL without host and port). Cluster API copies the endpoint into the Cluster only
// while the Cluster has none (cluster_controller_phases.go:331 of Cluster API v1.14), so after IBM moved the control
// plane the Cluster keeps the first value, while CAPIBM keeps the control plane's endpoint and its kubeconfig Secret on
// IBM's URL. The note says what that means and how to refresh it: Cluster API and CAPIBM reach the workload cluster
// only through the kubeconfig Secret, so only tools that read the Cluster's field see the old address, and once the
// field is removed from the Cluster, Cluster API copies the control plane's current one. CAPIBM never writes the
// Cluster.
//
// Parameters:
//   - clusterName: the Cluster's metadata.name, which the note names.
//   - clusterEndpoint: the Cluster's spec.controlPlaneEndpoint.
//   - server: ManagementServerURL's answer, IBM's current control plane URL.
func ClusterEndpointNote(clusterName string, clusterEndpoint clusterv1.APIEndpoint, server string) string {
	endpoint, err := EndpointFromServerURL(server)
	if err != nil || !clusterEndpoint.IsValid() || sameClusterEndpoint(clusterEndpoint, endpoint) {
		return ""
	}
	return fmt.Sprintf("%s: IBM serves the API server at %s and spec.controlPlaneEndpoint follows it, but Cluster %s keeps "+
		"spec.controlPlaneEndpoint %s, because Cluster API copies the endpoint only once; Cluster API and CAPIBM reach the "+
		"cluster through the kubeconfig Secret, so only tools that read the Cluster's field see the old address, and "+
		"removing that field from the Cluster makes Cluster API copy the current one", NoteEndpointChanged, server,
		clusterName, clusterEndpoint.String())
}

// UserServerNote returns the ServerNotControlPlaneURL note of a user-provided kubeconfig Secret whose server names none
// of the addresses IBM reports for the cluster (its control plane URL, its public and private service endpoint URLs and
// its virtual private endpoint (VPE) URL, which a management cluster inside the cluster's VPC may use; hosts without
// case, 443 for a URL without a port), or "" when it names one of them or the Secret's server cannot be read (the probe
// then reports the Secret). CAPIBM never modifies a user-provided Secret, and IBM can move a control plane (confirmed
// by the IKS API team, 2026-11-23), so a Secret written before the move keeps an address that works only as long as IBM
// serves it; an address that reaches the cluster on purpose, through a proxy for example, is left to the user. The
// Secret's server is named by host and port only, never as written, so that nothing else from the user's URL reaches
// the condition.
//
// Parameters:
//   - secretName: the Secret's name.
//   - kubeconfig: the Secret's value key.
//   - server: ManagementServerURL's answer, IBM's current control plane URL.
//   - c: the cluster as GetCluster returned it, for its service endpoint and VPE URLs; nil compares with server only.
func UserServerNote(secretName string, kubeconfig []byte, server string, c *kubernetesservice.Cluster) string {
	secretServer, err := managedkubeconfig.Server(kubeconfig)
	if err != nil {
		return ""
	}
	secretAddress, ok := bindingURLHostPort(secretServer)
	if !ok {
		return ""
	}
	ibmURLs := []string{server}
	if c != nil {
		ibmURLs = append(ibmURLs, c.ControlPlaneURL, c.PublicServiceEndpointURL, c.PrivateServiceEndpointURL,
			c.VirtualPrivateEndpointURL)
	}
	for _, ibmURL := range ibmURLs {
		if address, ok := bindingURLHostPort(ibmURL); ok && address == secretAddress {
			return ""
		}
	}
	return fmt.Sprintf("%s: the server of Secret %s is %s, none of the addresses IBM reports for the cluster (its control plane URL "+
		"is %s); IBM can move a control plane (for example to port 443 when an OpenShift control plane goes from 4.21 to 4.22) and CAPIBM "+
		"never modifies a user-provided Secret, so update its server unless that address reaches the cluster on purpose, "+
		"through a proxy for example", NoteServerNotControlPlaneURL, secretName, secretAddress, server)
}

// annotationTime parses an RFC 3339 annotation value; ok is false for an absent or unparseable value. v is the value.
func annotationTime(v string) (time.Time, bool) {
	if v == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, v)
	return t, err == nil
}

// formatAnnotationTime formats t for an annotation: RFC 3339 in UTC, seconds precision. t is the time.
func formatAnnotationTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// hasNote reports whether the current KubeconfigReady message already carries note, so that its event is emitted once
// per transition rather than on every reconcile. note is the note.
func (s *ControlPlaneScope) hasNote(note KubeconfigReadyNote) bool {
	condition := conditions.Get(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition)
	return condition != nil && slices.ContainsFunc(strings.Split(condition.Message, "; "), func(part string) bool {
		return strings.HasPrefix(part, string(note)+":")
	})
}

// The CAPIBM-owned Secret: reading it, probing it, deciding its refresh and recording it in annotations.

// storedKubeconfig is what CAPIBM reads from a kubeconfig Secret it owns.
type storedKubeconfig struct {
	// secret is the Secret; nil when it does not exist.
	secret *corev1.Secret
	// value is the Secret's value key.
	value []byte
	// info describes value; nil when there is no Secret, Inspect rejects value, or the cluster-id annotation names
	// another IBM cluster than the bound one. managedkubeconfig.Decide refreshes a nil kubeconfig at once.
	info *managedkubeconfig.Info
	// marker, refreshCheckedAt, caFetchedAt and fetchedAt are the annotations of the same names; zero when absent or
	// unparseable. marker is also "" when the cluster-id annotation names another IBM cluster: that cluster's CA
	// rotation says nothing about the bound one, and CARotationMarkerOf keeps marker in place of IBM's empty answer.
	marker           string
	refreshCheckedAt time.Time
	caFetchedAt      time.Time
	fetchedAt        time.Time
	// unauthorizedSince is the raw kubeconfig-unauthorized-since annotation.
	unauthorizedSince string
	// serverChangeSeenAt is the server-change-seen-at annotation; zero when absent or unparseable.
	serverChangeSeenAt time.Time
}

// readStoredKubeconfig reads a Secret CAPIBM owns. A Secret whose cluster-id annotation names another cluster than the
// bound one does not describe this cluster's credential and is treated as missing, so it is refreshed and rewritten.
//
// Parameters:
//   - stored is the Secret; nil when it does not exist.
//   - clusterID is the bound IBM cluster ID.
func readStoredKubeconfig(stored *corev1.Secret, clusterID string) storedKubeconfig {
	if stored == nil {
		return storedKubeconfig{}
	}
	out := storedKubeconfig{secret: stored, value: stored.Data[secret.KubeconfigDataName]}
	annotations := stored.Annotations
	out.refreshCheckedAt, _ = annotationTime(annotations[KubeconfigRefreshCheckedAtAnnotation])
	out.caFetchedAt, _ = annotationTime(annotations[KubeconfigCAFetchedAtAnnotation])
	out.fetchedAt, _ = annotationTime(annotations[KubeconfigFetchedAtAnnotation])
	out.unauthorizedSince = annotations[KubeconfigUnauthorizedSinceAnnotation]
	out.serverChangeSeenAt, _ = annotationTime(annotations[KubeconfigServerChangeSeenAtAnnotation])
	if annotations[controlplanev1.KubeconfigClusterIDAnnotation] != clusterID {
		return out
	}
	out.marker = annotations[KubeconfigCARotationMarkerAnnotation]
	if info, err := managedkubeconfig.Inspect(out.value); err == nil {
		out.info = &info
	}
	return out
}

// probeOutcome is the result of probing one kubeconfig.
type probeOutcome struct {
	// ran is false when nothing was probed.
	ran bool
	// result is the probe's result when err is nil.
	result workloadprobe.Result
	// err is the probe's error.
	err error
}

// passed reports whether the probe ran and passed.
func (p probeOutcome) passed() bool {
	return p.ran && p.err == nil
}

// unauthorized reports whether the probe ran and the API server answered 401.
func (p probeOutcome) unauthorized() bool {
	return p.ran && workloadprobe.ReasonOf(p.err) == workloadprobe.FailureUnauthorized
}

// failedTLS reports whether the probe ran and the server certificate did not verify with the kubeconfig's trust.
func (p probeOutcome) failedTLS() bool {
	return p.ran && workloadprobe.ReasonOf(p.err) == workloadprobe.FailureTLS
}

// StoredTLSRecheck decides the trust re-check of a stored kubeconfig whose probe failed TLS: CAPIBM then rebuilds it
// from the stored credential with IBM's cluster CA (GetCACertificate, IBM's getCACert) and with the system roots, and
// writes the mode that passes. managedkubeconfig.Decide has no such rule (its probe input is the 401 signal only, and
// its CA rule skips a kubeconfig without CA data, the SystemRoots mode of ROKS and of the IKS fallback), so the scope
// adds it; IBM's front end picks the certificate by host name and masterURL can change (see CATrustFor), so a stored
// mode that verified once may need the other one. The re-check waits backoff after the latest attempt that left the
// stored credential in place (the refresh-checked-at annotation), so a kubeconfig that keeps failing TLS costs one
// getCACert per backoff, not one per reconcile. A missing time, or one after now (a forged value: no real attempt lies
// in the future), makes the re-check due at once, like managedkubeconfig.Decide treats such a refresh-checked-at.
//
// Parameters:
//   - refreshCheckedAt is the refresh-checked-at annotation; zero when absent or unparseable.
//   - now is the clock's time.
//   - backoff is the shortest time between two attempts; CAPIBM passes KubeconfigPolicy().AuthFailureBackoffMax.
//
// It returns whether the re-check is due now and, when it is not, how long until it is.
func StoredTLSRecheck(refreshCheckedAt, now time.Time, backoff time.Duration) (bool, time.Duration) {
	if refreshCheckedAt.IsZero() || refreshCheckedAt.After(now) {
		return true, 0
	}
	next := refreshCheckedAt.Add(backoff)
	if !now.Before(next) {
		return true, 0
	}
	return false, next.Sub(now)
}

// UnauthorizedSinceValue returns the kubeconfig-unauthorized-since annotation after a probe of the stored credential:
// "" (removed) after a passing probe, which ends the run of 401 answers; the stored value while the 401s go on, when it
// parses, so that a controller restart keeps the backoff; now on the first 401 of a run, and also when the stored value
// does not parse; and the stored value unchanged after any other outcome (another failure, or no probe), because only a
// successful probe ends the run. A forged value that parses is kept: managedkubeconfig.Decide bounds its effect to
// [MinRequeue, AuthFailureBackoffMax].
//
// Parameters:
//   - stored is the annotation's current value; "" when absent.
//   - passed reports whether the probe passed.
//   - unauthorized reports whether the API server answered the probe with 401.
//   - now is the clock's time.
func UnauthorizedSinceValue(stored string, passed, unauthorized bool, now time.Time) string {
	switch {
	case passed:
		return ""
	case !unauthorized:
		return stored
	}
	if _, ok := annotationTime(stored); ok {
		return stored
	}
	return formatAnnotationTime(now)
}

// KubeconfigAnnotationInput holds what the annotations of a freshly written kubeconfig record.
type KubeconfigAnnotationInput struct {
	// ClusterID is the bound IBM cluster ID. Required.
	ClusterID string
	// AccountID is the account from the cluster CRN (AccountIDFromCRN), never from CAPIBM's own credentials; "" leaves
	// account-id out.
	AccountID string
	// Info describes the written kubeconfig (managedkubeconfig.Inspect). Required.
	Info managedkubeconfig.Info
	// FetchedAt is when the credential was fetched from IBM. Required.
	FetchedAt time.Time
	// CAFetchedAt is when the embedded CA was fetched or confirmed; read only with ClusterCA trust, where it is required.
	CAFetchedAt time.Time
	// RefreshCheckedAt is set when a refresh returned the stored certificate again (IBM keeps returning the admin
	// certificate it minted), so that the next attempt waits SameCertificateRetry; zero leaves refresh-checked-at out.
	RefreshCheckedAt time.Time
	// CARotationMarker is IBM's CA rotation marker the kubeconfig was refreshed for; "" leaves ca-rotation-marker out.
	CARotationMarker string
}

// KubeconfigSecretAnnotations returns the annotations CAPIBM writes with a new kubeconfig: cluster-id, account-id,
// server, credential-*, fetched-at, ca-mode and, with ClusterCA trust, ca-fingerprint, ca-not-after and ca-fetched-at;
// refresh-checked-at and ca-rotation-marker when set. They hold no secret material, and none records which IAM identity
// fetched the credential. The start of a 401 run is not among them: a new kubeconfig is written only after it passed a
// probe, which ends the run. Times are RFC 3339 in UTC.
//
// Parameters:
//   - in: what the annotations record.
//
// It returns an error naming the field when ClusterID is empty, Info has no server or trust mode, FetchedAt is zero, or
// ClusterCA trust comes without its CA description or CAFetchedAt.
func KubeconfigSecretAnnotations(in KubeconfigAnnotationInput) (map[string]string, error) {
	switch {
	case in.ClusterID == "":
		return nil, errors.New("KubeconfigAnnotationInput.ClusterID is empty; pass status.clusterID")
	case in.Info.Server == "" || in.Info.Trust.Validate() != nil:
		return nil, errors.New("KubeconfigAnnotationInput.Info has no server or trust mode; pass managedkubeconfig.Inspect's answer")
	case in.FetchedAt.IsZero():
		return nil, errors.New("KubeconfigAnnotationInput.FetchedAt is zero; pass when the credential was fetched")
	case in.Info.Trust == managedkubeconfig.ClusterCA && (in.Info.CA == nil || in.CAFetchedAt.IsZero()):
		return nil, errors.New("KubeconfigAnnotationInput needs Info.CA and CAFetchedAt with ClusterCA trust")
	}
	cert := in.Info.Certificate
	annotations := map[string]string{
		controlplanev1.KubeconfigClusterIDAnnotation: in.ClusterID,
		KubeconfigServerAnnotation:                   in.Info.Server,
		KubeconfigCredentialTypeAnnotation:           KubeconfigCredentialTypeClientCertificate,
		KubeconfigCredentialNotBeforeAnnotation:      formatAnnotationTime(cert.NotBefore),
		KubeconfigCredentialNotAfterAnnotation:       formatAnnotationTime(cert.NotAfter),
		KubeconfigCredentialFingerprintAnnotation:    cert.Fingerprint,
		KubeconfigFetchedAtAnnotation:                formatAnnotationTime(in.FetchedAt),
		KubeconfigCAModeAnnotation:                   string(in.Info.Trust),
	}
	if in.Info.Trust == managedkubeconfig.ClusterCA {
		annotations[KubeconfigCAFingerprintAnnotation] = in.Info.CA.Fingerprint
		annotations[KubeconfigCANotAfterAnnotation] = formatAnnotationTime(in.Info.CA.NotAfter)
		annotations[KubeconfigCAFetchedAtAnnotation] = formatAnnotationTime(in.CAFetchedAt)
	}
	if in.AccountID != "" {
		annotations[KubeconfigAccountIDAnnotation] = in.AccountID
	}
	if !in.RefreshCheckedAt.IsZero() {
		annotations[KubeconfigRefreshCheckedAtAnnotation] = formatAnnotationTime(in.RefreshCheckedAt)
	}
	if in.CARotationMarker != "" {
		annotations[KubeconfigCARotationMarkerAnnotation] = in.CARotationMarker
	}
	return annotations, nil
}

// reconcileOwnedKubeconfig keeps a Secret CAPIBM owns verified and current: it probes the stored kubeconfig, asks
// managedkubeconfig.Decide what is due, refreshes when something is, and otherwise only records the start or end of a
// 401 run and the account. ok is false when outcome ends the reconcile.
//
// After a refresh attempt that failed, Decide's RequeueAfter of this reconcile is replaced (afterFailedRefresh): Decide
// returns MinRequeue whenever something is due, to look at the outcome of the attempt soon, which would repeat a
// failing attempt every minute.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the bound cluster, control plane ready or updated in service.
//   - server is ManagementServerURL's answer.
//   - existing is the Secret; nil when it does not exist.
//   - updating is true while IBM updates the control plane in service (controlPlaneUpdatingInService): a refresh Decide
//     asks for is not started while the stored kubeconfig passes the probe, and the step looks again at the steady
//     interval.
func (s *ControlPlaneScope) reconcileOwnedKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, server string,
	existing *corev1.Secret, updating bool) (controlPlaneAccess, Outcome, bool) {
	now := s.params.Clock.Now()
	stored := readStoredKubeconfig(existing, c.ID)
	probe := s.probeStoredKubeconfig(ctx, stored)
	since := UnauthorizedSinceValue(stored.unauthorizedSince, probe.passed(), probe.unauthorized(), now)
	plan, err := s.decideKubeconfig(c, server, stored, probe, since, now)
	if err != nil {
		return controlPlaneAccess{}, Transient(fmt.Errorf("deciding the kubeconfig refresh of %s: %w", s.objectName(), err)), false
	}
	if updating && probe.passed() && (plan.Refresh || plan.RefreshCA) {
		// IBM is mid-update and the stored kubeconfig works: a refresh now would fetch from a control plane IBM is
		// replacing and gains nothing, so it waits for the first reconcile after the update (Decide asks again then).
		// Its MinRequeue would poll every minute for the whole update, so the step's own interval brings the next look
		// instead.
		plan.Refresh, plan.RefreshCA, plan.RequeueAfter = false, false, 0
	}
	s.kubeconfigRequeue = plan.RequeueAfter
	access := controlPlaneAccess{verified: probe.passed(), probe: probe.result, failure: probe.err, clusterIDRecorded: stored.info != nil}
	report := kubeconfigReport{}
	if plan.Refresh || plan.RefreshCA {
		refreshed, failure, err := s.refreshOwnedKubeconfig(ctx, c, server, stored, probe, since, plan.Decision)
		if err != nil {
			return controlPlaneAccess{}, s.kubeconfigTransient(err), false
		}
		if failure != nil {
			report = *failure
			access.retry, s.kubeconfigRequeue = s.afterFailedRefresh(c, server, stored, probe, since, now, *failure)
		} else {
			access = refreshed
		}
	} else if err := s.updateKubeconfigAnnotations(ctx, stored, s.steadyKubeconfigAnnotations(stored, since)); err != nil {
		return controlPlaneAccess{}, s.kubeconfigTransient(err), false
	}
	s.reportOwnedKubeconfig(ctx, c, server, access, report, plan)
	return access, Outcome{}, true
}

// probeStoredKubeconfig probes the stored kubeconfig, every reconcile: a 401 starts a refresh with backoff, a passing
// probe gives the version. A Secret Decide treats as missing is not probed. stored is the Secret.
//
// Parameters:
//   - ctx is the reconcile context.
//   - stored is what the Secret holds.
func (s *ControlPlaneScope) probeStoredKubeconfig(ctx context.Context, stored storedKubeconfig) probeOutcome {
	if stored.info == nil {
		return probeOutcome{}
	}
	result, err := s.params.Prober.Probe(ctx, stored.value)
	if err != nil {
		logProbeFailure(ctx, "stored kubeconfig", err)
	}
	return probeOutcome{ran: true, result: result, err: err}
}

// kubeconfigPlan is what the kubeconfig step does in one reconcile: managedkubeconfig.Decide's answer, completed with
// the trust re-check of a stored kubeconfig that fails TLS (StoredTLSRecheck).
type kubeconfigPlan struct {
	managedkubeconfig.Decision
	// held is true when no refresh runs in this reconcile only because a rule waits for its backoff after the latest
	// attempt that left the stored credential in place (refresh-checked-at). The report of that attempt then stays
	// until the next one (reportOwnedKubeconfig).
	held bool
}

// decideKubeconfig plans the kubeconfig step: it gathers the inputs of managedkubeconfig.Decide (which has no
// credential-identity input: which IAM identity fetched the stored certificate never triggers or blocks a refresh),
// adds the trust re-check of a stored kubeconfig that fails TLS (planTLSRecheck), and finds out whether a refresh is
// held by its backoff (refreshHeld).
//
// Parameters:
//   - c is the cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret holds.
//   - probe is the stored kubeconfig's probe.
//   - since is the kubeconfig-unauthorized-since value after that probe (UnauthorizedSinceValue).
//   - now is the clock's time.
func (s *ControlPlaneScope) decideKubeconfig(c *kubernetesservice.Cluster, server string, stored storedKubeconfig, probe probeOutcome,
	since string, now time.Time) (kubeconfigPlan, error) {
	policy := KubeconfigPolicy()
	desired := managedkubeconfig.Desired{
		Server:               server,
		CARotationMarker:     CARotationMarkerOf(c, stored.marker),
		CARotationInProgress: IsCARotationInProgress(c.CARotationStatus),
	}
	current := currentKubeconfig(stored, probe, since, now)
	decision, err := managedkubeconfig.Decide(now, desired, current, policy)
	if err != nil {
		return kubeconfigPlan{}, err
	}
	plan := kubeconfigPlan{Decision: decision}
	tlsHeld := probe.failedTLS() && planTLSRecheck(&plan, stored.refreshCheckedAt, now, policy)
	if plan.Refresh || plan.RefreshCA {
		return plan, nil
	}
	if tlsHeld {
		plan.held = true
		return plan, nil
	}
	plan.held, err = refreshHeld(now, desired, current, policy)
	return plan, err
}

// currentKubeconfig is the Current input of managedkubeconfig.Decide: the stored kubeconfig, its annotations and the
// 401 run of its probe (kubeconfig-unauthorized-since).
//
// Parameters:
//   - stored is what the Secret holds.
//   - probe is the stored kubeconfig's probe.
//   - since is the kubeconfig-unauthorized-since value after that probe (UnauthorizedSinceValue).
//   - now is the clock's time.
func currentKubeconfig(stored storedKubeconfig, probe probeOutcome, since string, now time.Time) managedkubeconfig.Current {
	current := managedkubeconfig.Current{
		Kubeconfig:       stored.info,
		CARotationMarker: stored.marker,
		RefreshCheckedAt: stored.refreshCheckedAt,
		CAFetchedAt:      stored.caFetchedAt,
	}
	if probe.unauthorized() {
		// UnauthorizedSinceValue returns a parseable time for a 401; now is only the fallback of a programming error.
		current.LastProbe = managedkubeconfig.ProbeStatus{Unauthorized: true, UnauthorizedSince: now}
		if t, ok := annotationTime(since); ok {
			current.LastProbe.UnauthorizedSince = t
		}
	}
	return current
}

// planTLSRecheck adds the trust re-check of a stored kubeconfig that fails TLS to plan (StoredTLSRecheck): when it is
// due, a CA re-check (RefreshCA, which tries both trust modes with the stored credential unless a credential refresh
// runs as well) and Decide's MinRequeue to look at its outcome; otherwise the requeue no later than when it is due. A
// refresh of everything (rule 2 of managedkubeconfig.Decide) already fetches the CA and needs no re-check. It returns
// whether the re-check waits for its backoff.
//
// Parameters:
//   - plan is the plan so far; planTLSRecheck changes it.
//   - refreshCheckedAt is the refresh-checked-at annotation.
//   - now is the clock's time.
//   - policy is KubeconfigPolicy.
func planTLSRecheck(plan *kubeconfigPlan, refreshCheckedAt, now time.Time, policy managedkubeconfig.Policy) bool {
	if plan.Refresh && plan.RefreshCA {
		return false
	}
	// The backoff is the longest one of a 401 run: a stored kubeconfig that fails TLS is as unusable as one answered
	// 401, and without a record of when the TLS failures began, no growing backoff can be measured.
	due, wait := StoredTLSRecheck(refreshCheckedAt, now, policy.AuthFailureBackoffMax)
	if !due {
		plan.RequeueAfter = min(plan.RequeueAfter, max(wait, policy.MinRequeue))
		return true
	}
	plan.RefreshCA = true
	plan.Reasons = append(plan.Reasons, managedkubeconfig.ReasonCARecheck)
	plan.RequeueAfter = policy.MinRequeue
	return false
}

// refreshHeld reports whether Decide holds back a credential refresh only because of the attempt recorded in
// refresh-checked-at (its rules 3 and 4: the 401 backoff and SameCertificateRetry): the same evaluation without that
// record asks for one. It reuses Decide rather than repeating its rules.
//
// Parameters:
//   - now is the clock's time.
//   - desired and current are Decide's inputs of this reconcile.
//   - policy is KubeconfigPolicy.
func refreshHeld(now time.Time, desired managedkubeconfig.Desired, current managedkubeconfig.Current, policy managedkubeconfig.Policy) (bool, error) {
	if current.RefreshCheckedAt.IsZero() {
		return false, nil
	}
	unrecorded := current
	unrecorded.RefreshCheckedAt = time.Time{}
	decision, err := managedkubeconfig.Decide(now, desired, unrecorded, policy)
	return decision.Refresh, err
}

// afterFailedRefresh returns the step's outcome and the kubeconfig deadline of a reconcile whose refresh attempt
// failed, in place of Decide's MinRequeue:
//   - A failed IBM call has its error class's outcome (kubeconfigReport.outcome), and no deadline applies to this
//     reconcile, so that a 403 is not asked again within its terminalRecheck.
//   - A kubeconfig for a moved control plane that failed the probe within MovedControlPlaneSettleTime
//     (kubeconfigReport.settling) is tried again after MovedControlPlaneRetryInterval: IBM was observed to make the new
//     address answer minutes after it reported it, at the moment the old public address stopped answering, so the
//     steady poll would leave the cluster unreachable for up to its whole interval.
//   - A new kubeconfig that failed the probe has no IBM error class. When the attempt is recorded in refresh-checked-at
//     and the rule that asked for it waits for that record (the 401 run, SameCertificateRetry, the TLS re-check),
//     Decide's next deadline with the attempt recorded applies, which keeps the 401 run's backoff of 1 to 10 minutes.
//     Otherwise (no Secret to record it in, or a rule that refreshes whatever was attempted: a missing kubeconfig, a
//     changed server or CA rotation marker, a CA re-check), the steady poll spaces the attempts.
//
// Parameters:
//   - c is the cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret held before the attempt.
//   - probe is the stored kubeconfig's probe.
//   - since is the kubeconfig-unauthorized-since value after that probe.
//   - now is the clock's time, which refresh-checked-at records.
//   - failure is the failed attempt.
func (s *ControlPlaneScope) afterFailedRefresh(c *kubernetesservice.Cluster, server string, stored storedKubeconfig, probe probeOutcome,
	since string, now time.Time, failure kubeconfigReport) (Outcome, time.Duration) {
	if failure.outcome.Kind != "" {
		return failure.outcome, 0
	}
	if failure.settling {
		return Outcome{}, MovedControlPlaneRetryInterval
	}
	if stored.secret != nil {
		recorded := stored
		// The annotation keeps whole seconds (formatAnnotationTime).
		recorded.refreshCheckedAt = now.Truncate(time.Second)
		if plan, err := s.decideKubeconfig(c, server, recorded, probe, since, now); err == nil && !plan.Refresh && !plan.RefreshCA {
			return Outcome{}, plan.RequeueAfter
		}
	}
	return NotDone(IntervalSteadyState, failure.reason), 0
}

// steadyKubeconfigAnnotations are the annotation changes of a reconcile that refreshes nothing: the start or end of a
// 401 run, the account from the cluster CRN, and the end of a control plane move (server-change-seen-at is removed; a
// failed refresh for a moved control plane sets it again, refreshOwnedKubeconfig). A nil value removes the key.
//
// Parameters:
//   - stored is what the Secret holds.
//   - since is the kubeconfig-unauthorized-since value after the probe.
func (s *ControlPlaneScope) steadyKubeconfigAnnotations(stored storedKubeconfig, since string) map[string]*string {
	changes := map[string]*string{KubeconfigUnauthorizedSinceAnnotation: optional(since), KubeconfigServerChangeSeenAtAnnotation: nil}
	if stored.info != nil {
		if account := s.accountID(); account != "" {
			changes[KubeconfigAccountIDAnnotation] = &account
		}
	}
	return changes
}

// optional returns nil for "" and a pointer to v otherwise; a nil annotation change removes the key. v is the value.
func optional(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

// accountID returns the account of the bound cluster from status.clusterCRN, never from CAPIBM's own credentials, or ""
// when the CRN does not name one; the annotation is then left out rather than guessed.
func (s *ControlPlaneScope) accountID() string {
	account, err := AccountIDFromCRN(s.ControlPlane.Status.ClusterCRN)
	if err != nil {
		return ""
	}
	return account
}

// updateKubeconfigAnnotations applies annotation changes to a Secret CAPIBM owns, with a patch only when something
// changes. A nil value removes the key. Nothing is written when the Secret does not exist.
//
// Parameters:
//   - ctx is the reconcile context.
//   - stored is what the Secret holds.
//   - changes maps annotation keys to their new values.
func (s *ControlPlaneScope) updateKubeconfigAnnotations(ctx context.Context, stored storedKubeconfig, changes map[string]*string) error {
	if stored.secret == nil {
		return nil
	}
	updated := stored.secret.DeepCopy()
	for key, value := range changes {
		if value == nil {
			delete(updated.Annotations, key)
			continue
		}
		metav1.SetMetaDataAnnotation(&updated.ObjectMeta, key, *value)
	}
	if equalAnnotations(updated.Annotations, stored.secret.Annotations) {
		return nil
	}
	return s.patchKubeconfigSecret(ctx, stored.secret, updated)
}

// equalAnnotations reports whether two annotation maps hold the same keys and values; nil equals empty.
//
// Parameters:
//   - a and b are the maps.
func equalAnnotations(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if other, ok := b[key]; !ok || other != value {
			return false
		}
	}
	return true
}

// patchKubeconfigSecret writes updated over original with a merge patch that carries original's resourceVersion, so
// that a concurrent change fails the patch instead of being overwritten; the next reconcile reads the Secret again.
//
// Parameters:
//   - ctx is the reconcile context.
//   - original is the Secret as read.
//   - updated is the Secret to write.
func (s *ControlPlaneScope) patchKubeconfigSecret(ctx context.Context, original, updated *corev1.Secret) error {
	if err := s.params.Client.Patch(ctx, updated, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("patching the kubeconfig Secret %s: %w", client.ObjectKeyFromObject(original), err)
	}
	s.kubeconfigSecret = updated
	return nil
}

// kubeconfigReport is a refresh attempt that failed: its KubeconfigReady condition and the outcome of the step. The
// zero value means none.
type kubeconfigReport struct {
	// reason and message are the condition's; refreshOwnedKubeconfig ends the message with refreshFailureNote.
	reason  string
	message string
	// outcome brings the next reconcile after a failed IBM call or an unusable answer: RateLimited for a 429, NotDone at
	// the steady interval for a 401, at terminalRecheck for a 403, a 400 and an answer that does not build a kubeconfig,
	// and Transient (controller-runtime's backoff) for a 5xx or a network failure. It is the zero value for a new
	// kubeconfig that failed the probe, which has no IBM error class (afterFailedRefresh).
	outcome Outcome
	// transient marks a failure that says nothing about the cluster or the credential (a 429, a 5xx, a network
	// failure): it leaves the condition to a stored kubeconfig that passed the probe, so that an IBM blip during a
	// refresh that is not urgent does not turn the control plane's Ready False (the cpProblem rule of the binding step).
	transient bool
	// settling marks a kubeconfig for a moved control plane that failed the probe within MovedControlPlaneSettleTime of
	// the move (MovedControlPlaneSettling): IBM was observed to make a moved address reachable only minutes after it
	// reported it. Such a failure is also transient, and afterFailedRefresh tries again after
	// MovedControlPlaneRetryInterval.
	settling bool
	// movingNote is the EndpointMoving note of a settling failure (MovedControlPlaneNote), which a True KubeconfigReady
	// carries while the stored Secret still passes the probe; "" otherwise.
	movingNote string
}

// reportOwnedKubeconfig sets KubeconfigReady for a Secret CAPIBM owns, in this order: False with the reason of a
// refresh that failed in this reconcile (failure), unless it was transient and the Secret in place passed the probe;
// the report of the latest failed attempt as read, while the next attempt waits for its backoff (the reconcile that
// the failed attempt's own status patch starts must not report the stored Secret as Ready in between); False with the
// probe's reason when the Secret in place did not pass; otherwise True with the EndpointMoving (a settling failure of
// a moved control plane, which is transient), EndpointChanged, AdminCertificateExpiring, CARotationInProgress,
// CARotationWaiting and CARotationStatusUnknown notes. The AdminCertificateExpiring Warning event is emitted when that
// note appears.
//
// While IBM works on a step of a CA rotation (IsCARotationInProgress: creating the new CA or rotating to it), each
// False of that list is Unknown CARotationInProgress instead, with the step and what failed: IBM refreshes the control
// plane and swaps the CA and the admin certificates during the step, so a failure then may be the step's own, and the
// kubeconfig is refreshed again when the step ends. A Secret that passes the probe is True with the
// CARotationInProgress note. Observed on IBM Cloud 2026-11-26: each such step took 33 to 50 minutes, the stored
// kubeconfig kept working through it when it was refreshed at the step's start, and for about a minute of the create's
// refresh some API server replicas rejected IBM's new admin certificate; an Unknown for the whole step, whatever the
// probe said, would have made the control plane's Ready Unknown for over an hour per rotation. Available still follows
// the probe (reportAvailable): a probe that fails during a step makes it False (WorkloadAPIUnreachable), and with it
// the control plane's Ready, whatever KubeconfigReady says; only a refresh that fails while the stored kubeconfig
// passes leaves Available True and Ready Unknown.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - c is the cluster.
//   - server is ManagementServerURL's answer.
//   - access is the kubeconfig step's result.
//   - failure is a failed refresh; the zero value when none.
//   - plan is the step's plan (decideKubeconfig).
func (s *ControlPlaneScope) reportOwnedKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, server string, access controlPlaneAccess,
	failure kubeconfigReport, plan kubeconfigPlan) {
	switch {
	case failure.reason != "" && (!failure.transient || !access.verified):
		s.setKubeconfigNotReady(c, failure.reason, failure.message)
	case plan.held && s.reportsFailedRefresh():
		// Kept as read: nothing was attempted since that report, and a passing probe of the stored Secret does not
		// answer what the attempt asked. The next attempt replaces it.
	case !access.verified:
		s.setKubeconfigNotReady(c, kubeconfigProbeReason(access.failure), s.storedProbeMessage(server, access))
	default:
		s.setKubeconfigReady(metav1.ConditionTrue, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyReason,
			s.readyNotes(ctx, c, server, plan.Decision, failure.movingNote))
	}
}

// setKubeconfigNotReady reports a kubeconfig that failed: False with reason and message, or, while IBM works on a step
// of a CA rotation (IsCARotationInProgress), Unknown CARotationInProgress with the step's message followed by message,
// so that KubeconfigReady does not report as broken what the step may cause. That keeps the control plane's Ready from
// turning False only for a refresh that fails while the stored kubeconfig passes the probe: a failed probe makes
// Available False (WorkloadAPIUnreachable), and with it Ready, which is the ground truth of the contract
// (reportOwnedKubeconfig). The message keeps its end, so that reportsFailedRefresh still recognizes a kept Secret.
//
// Parameters:
//   - c is the cluster.
//   - reason is the False reason of the failure.
//   - message says what failed; a sentence.
func (s *ControlPlaneScope) setKubeconfigNotReady(c *kubernetesservice.Cluster, reason, message string) {
	if IsCARotationInProgress(c.CARotationStatus) {
		s.setKubeconfigReady(metav1.ConditionUnknown, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCARotationInProgressReason,
			caRotationInProgressMessage(c)+". "+message)
		return
	}
	s.setKubeconfigReady(metav1.ConditionFalse, reason, message)
}

// caRotationInProgressMessage says which step of the CA rotation IBM works on, and that CAPIBM refreshes the
// kubeconfig when it ends (the marker changes then): the CARotationInProgress note of a True KubeconfigReady, and the
// start of the message of an Unknown one. c is the cluster; IsCARotationInProgress is true for its status.
func caRotationInProgressMessage(c *kubernetesservice.Cluster) string {
	status := strings.TrimSpace(c.CARotationStatus)
	if status == CARotationStatusCreateInProgress {
		return fmt.Sprintf("IBM is creating a new CA for cluster %s (CA rotation status %s); CAPIBM polls every minute and "+
			"refreshes the kubeconfig when the create ends", c.ID, status)
	}
	return fmt.Sprintf("IBM is rotating cluster %s to its new CA (CA rotation status %s); CAPIBM polls every minute and "+
		"refreshes the kubeconfig when the rotation completes", c.ID, status)
}

// refreshFailureNote ends the KubeconfigReady message of every refresh attempt that failed (refreshOwnedKubeconfig).
// With a Secret in place it is keptSecretNote, by which reportsFailedRefresh recognizes the report while the next
// attempt waits; without one, nothing is kept, because every reconcile attempts again. The note carries no time, so
// that a repeated failure writes the same message and status is not patched again.
//
// Parameters:
//   - stored is what the Secret holds.
func (s *ControlPlaneScope) refreshFailureNote(stored storedKubeconfig) string {
	if stored.secret != nil {
		return s.keptSecretNote()
	}
	return fmt.Sprintf("CAPIBM writes Secret %s only once a new kubeconfig passes the probe, and tries again after a backoff",
		s.kubeconfigSecretName())
}

// keptSecretNote is the end of the message of a failed refresh attempt that left the Secret in place.
func (s *ControlPlaneScope) keptSecretNote() string {
	return fmt.Sprintf("CAPIBM keeps Secret %s as it is and tries the refresh again after a backoff", s.kubeconfigSecretName())
}

// reportsFailedRefresh reports whether KubeconfigReady, as read at the start of this reconcile, is the report of a
// refresh attempt that failed and left the Secret in place (it ends with keptSecretNote): False, or Unknown when the
// attempt failed during a step of a CA rotation (setKubeconfigNotReady). The control plane is read uncached (with the
// API reader), so this is the report of the latest attempt. A forged condition can only keep KubeconfigReady False or
// Unknown until the next attempt, which refresh-checked-at bounds.
func (s *ControlPlaneScope) reportsFailedRefresh() bool {
	condition := conditions.Get(s.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCondition)
	return condition != nil && condition.Status != metav1.ConditionTrue && strings.HasSuffix(condition.Message, s.keptSecretNote())
}

// storedProbeMessage says why the Secret in place is not verified. access is the kubeconfig step's result; server is
// the API server URL.
//
// Parameters:
//   - server is ManagementServerURL's answer.
//   - access is the kubeconfig step's result.
func (s *ControlPlaneScope) storedProbeMessage(server string, access controlPlaneAccess) string {
	switch {
	case access.failure == nil:
		return fmt.Sprintf("No verified kubeconfig of %s is stored in Secret %s yet; CAPIBM fetches IBM's admin credential and "+
			"writes it once it passed the probe", server, s.kubeconfigSecretName())
	case workloadprobe.ReasonOf(access.failure) == workloadprobe.FailureUnreachable:
		return fmt.Sprintf("The management cluster cannot reach %s (%s); %s", server, probeFailureText(access.failure),
			ReachabilityHint(s.ControlPlane.Spec.Endpoints.Management, s.ControlPlane.Status.ClusterID))
	case workloadprobe.ReasonOf(access.failure) == workloadprobe.FailureUnauthorized:
		return fmt.Sprintf("The API server at %s rejects the credential stored in Secret %s (%s); CAPIBM fetches IBM's admin "+
			"credential again, with a backoff of 1 to 10 minutes", server, s.kubeconfigSecretName(), probeFailureText(access.failure))
	case workloadprobe.ReasonOf(access.failure) == workloadprobe.FailureTLS:
		// Whatever the stored ca-mode, both trust modes are tried again (planTLSRecheck), so the message names both. The
		// ten minutes are KubeconfigPolicy's AuthFailureBackoffMax, the backoff planTLSRecheck applies.
		return fmt.Sprintf("The server certificate of %s does not verify with the trust of the kubeconfig stored in Secret %s (%s); "+
			"CAPIBM keeps it and tries IBM's cluster CA and the system roots again, at most once every 10 minutes", server,
			s.kubeconfigSecretName(), probeFailureText(access.failure))
	default:
		// The API server answered, but not with success (FailureOther, for example a 403 or a 5xx): neither a new
		// credential nor another trust mode is the remedy (workloadprobe), so CAPIBM only probes again.
		return fmt.Sprintf("The kubeconfig stored in Secret %s did not pass the probe against %s: %s; CAPIBM keeps it and "+
			"probes it again at the next poll", s.kubeconfigSecretName(), server, probeFailureText(access.failure))
	}
}

// ReachabilityHint says what network path the management endpoint needs, for the message of a probe that could not
// reach the API server (EndpointUnreachable): Default keeps its sentence about private-only clusters, Private names
// IBM's private service network and the ways to reach it, and VirtualPrivateEndpoint names the cluster's VPC and the
// security group IBM manages for the cluster's VPE gateway. CAPIBM never falls back to another endpoint, so the hint
// is the remedy.
//
// Parameters:
//   - management: spec.endpoints.management; "" means Default.
//   - clusterID: the IBM cluster ID, for the VPE gateway's security group name; "" names it generically.
func ReachabilityHint(management controlplanev1.ManagementEndpoint, clusterID string) string {
	switch effectiveManagementEndpoint(management) {
	case controlplanev1.ManagementEndpointPrivate:
		return "spec.endpoints.management Private needs a management cluster that reaches IBM's private service network: " +
			"one that runs in IBM Cloud, or connects through a Transit Gateway, a VPN or Direct Link"
	case controlplanev1.ManagementEndpointVirtualPrivateEndpoint:
		if clusterID == "" {
			clusterID = "<clusterID>"
		}
		return fmt.Sprintf("spec.endpoints.management VirtualPrivateEndpoint needs a management cluster in the cluster's VPC "+
			"or in a network connected to it, admitted by the security group kube-vpegw-%s of the cluster's VPE gateway", clusterID)
	default:
		return "private-only clusters need private connectivity"
	}
}

// readyNotes returns the message of a True KubeconfigReady: the EndpointMoving, EndpointChanged,
// AdminCertificateExpiring, CARotationInProgress, CARotationWaiting and CARotationStatusUnknown notes, "" when none
// applies. It emits the AdminCertificateExpiring Warning when that note is new. The CA rotation notes come without an
// event: CertificateAuthorityUpToDate reports a rotation CAPIBM drives, with its own events, and VersionUpToDate
// names the same step while it holds a control plane update.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - c is the cluster.
//   - server is ManagementServerURL's answer.
//   - decision is managedkubeconfig.Decide's answer.
//   - moving is the EndpointMoving note of a refresh for a moved control plane that failed within
//     MovedControlPlaneSettleTime while the stored Secret still passed (MovedControlPlaneNote); "" otherwise.
func (s *ControlPlaneScope) readyNotes(ctx context.Context, c *kubernetesservice.Cluster, server string, decision managedkubeconfig.Decision,
	moving string) string {
	var notes []string
	if moving != "" {
		notes = append(notes, moving)
	}
	if note := s.endpointNote(server); note != "" {
		notes = append(notes, note)
	}
	if slices.Contains(decision.Warnings, managedkubeconfig.WarningCertificateExpiring) {
		note := s.expiryNote()
		if !s.hasNote(NoteAdminCertificateExpiring) {
			ctrl.LoggerFrom(ctx).Info("IBM's admin certificate expires soon", "secret", s.kubeconfigSecretName())
			s.params.Recorder.Event(s.ControlPlane, corev1.EventTypeWarning, EventReasonAdminCertificateExpiring, note)
		}
		notes = append(notes, note)
	}
	if note := caRotationNote(c, s.ControlPlane.Spec.CertificateAuthority.RotateAfter.Time, s.ControlPlane.Status.CertificateAuthority.Rotation,
		s.params.Clock.Now()); note != "" {
		notes = append(notes, note)
	}
	return strings.Join(notes, "; ")
}

// caRotationNote returns the CA rotation note of a True KubeconfigReady: CARotationInProgress while IBM works on a step
// (IsCARotationInProgress), CARotationWaiting while IBM waits for the workers to be replaced and the rotate
// (ready_for_rotation), with what finishes the rotation (caRotationNextStep: CAPIBM while
// spec.certificateAuthority.rotateAfter asks for this rotation, else setting that field), CARotationStatusUnknown for a
// status CAPIBM does not know, "" otherwise. Each changes only with the step (and rotateAfter), so a poll during a step
// writes the same condition.
//
// Parameters:
//   - c is the cluster.
//   - rotateAfter is spec.certificateAuthority.rotateAfter; the zero time means unset.
//   - record is status.certificateAuthority.rotation, which tells whether CAPIBM drives the rotation.
//   - now is the controller's clock reading.
func caRotationNote(c *kubernetesservice.Cluster, rotateAfter time.Time, record controlplanev1.CertificateAuthorityRotation,
	now time.Time) string {
	status := strings.TrimSpace(c.CARotationStatus)
	switch {
	case IsCARotationInProgress(status):
		return fmt.Sprintf("%s: %s", NoteCARotationInProgress, caRotationInProgressMessage(c))
	case status == CARotationStatusReadyForRotation:
		return fmt.Sprintf("%s: IBM created a new CA for cluster %s and waits for its rotation (CA rotation status %s): %s; "+
			"control plane updates wait until the rotation completes", NoteCARotationWaiting, c.ID, status,
			caRotationNextStep(c, rotateAfter, record, now))
	case !IsKnownCARotationStatus(status):
		return fmt.Sprintf("%s: IBM reports CA rotation status %q for cluster %s, which CAPIBM does not know; control plane updates "+
			"wait until IBM reports a known status", NoteCARotationStatusUnknown, status, c.ID)
	default:
		return ""
	}
}

// expiryNote is the AdminCertificateExpiring note: the stored certificate's notAfter, from the Secret in place, and
// what renews it: IBM issues a new admin certificate once 15% of its lifetime is left (KubeconfigPolicy), and a CA
// rotation re-issues it.
func (s *ControlPlaneScope) expiryNote() string {
	notAfter := "its notAfter"
	if s.kubeconfigSecret != nil {
		if info, err := managedkubeconfig.Inspect(s.kubeconfigSecret.Data[secret.KubeconfigDataName]); err == nil {
			notAfter = formatAnnotationTime(info.Certificate.NotAfter)
		}
	}
	return fmt.Sprintf("%s: IBM's admin certificate in Secret %s expires at %s and IBM still serves the same certificate, "+
		"although IBM issues a new one once 15%% of its lifetime is left and CAPIBM asks for it daily; contact IBM support, "+
		"or rotate the cluster CA, which re-issues it", NoteAdminCertificateExpiring, s.kubeconfigSecretName(), notAfter)
}

// The refresh: fetch, verify with the flavor's trust mode then the other one, write only what passed.

// kubeconfigParts are the pieces a new kubeconfig is built from.
type kubeconfigParts struct {
	// credential is IBM's admin client certificate and key: fetched (GetAdminKubeconfig) or, for a CA-only refresh, the
	// stored one.
	credential managedkubeconfig.ClientCredential
	// credentialFetched is true when credential came from IBM in this reconcile.
	credentialFetched bool
	// kubeconfigCA is the CA of IBM's admin kubeconfig (IKS); nil when it carries none (ROKS) or was not fetched.
	kubeconfigCA []byte
	// fetchCA asks for getCACert's CA (GetCACertificate) before any other: Decide's CA re-check, which also cross-checks
	// the CA of IKS's admin kubeconfig.
	fetchCA bool
	// ca is the CA in use once known, and caFetched is true when it came from IBM in this reconcile.
	ca        []byte
	caFetched bool
}

// kubeconfigCandidate is a new kubeconfig that passed the probe.
type kubeconfigCandidate struct {
	// value is the kubeconfig.
	value []byte
	// info describes it.
	info managedkubeconfig.Info
	// probe is the passing probe's result.
	probe workloadprobe.Result
	// caFetched is true when its embedded CA came from IBM in this reconcile.
	caFetched bool
}

// refreshOwnedKubeconfig carries out what Decide asked for: it fetches the parts, verifies the new kubeconfig with the
// flavor's trust mode and then the other one, and writes it only when it passed. When IBM returns what is stored (the
// same certificate, which IBM keeps returning once minted), only the annotations change. The returned report is non-nil
// when the refresh failed, and err is non-nil when a write failed.
//
// A failed attempt (a fetch that failed, an answer that does not build a kubeconfig, a new kubeconfig that failed the
// probe) never replaces the stored Secret, and is recorded in refresh-checked-at whenever a Secret exists: Decide's
// backoff (the 401 run, SameCertificateRetry) and the TLS re-check wait from it, so a failing refresh is not repeated
// by every reconcile that something else starts. Without a Secret nothing can be recorded; the report's outcome then
// alone spaces the attempts.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the bound cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret holds.
//   - probe is the stored kubeconfig's probe.
//   - since is the kubeconfig-unauthorized-since value after that probe.
//   - decision is Decide's answer; Refresh or RefreshCA is set.
func (s *ControlPlaneScope) refreshOwnedKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, server string, stored storedKubeconfig,
	probe probeOutcome, since string, decision managedkubeconfig.Decision) (controlPlaneAccess, *kubeconfigReport, error) {
	clients, err := s.ibm(ctx)
	if err != nil {
		return controlPlaneAccess{}, nil, err
	}
	parts, candidate, report := s.attemptRefresh(ctx, clients, c, server, stored, probe, decision)
	if report == nil {
		if err := s.storeKubeconfig(ctx, c, stored, candidate, parts, decision); err != nil {
			return controlPlaneAccess{}, nil, err
		}
		return controlPlaneAccess{verified: true, probe: candidate.probe, clusterIDRecorded: true}, nil, nil
	}
	report.message += "; " + s.refreshFailureNote(stored)
	now := s.params.Clock.Now()
	changes := s.steadyKubeconfigAnnotations(stored, since)
	changes[KubeconfigRefreshCheckedAtAnnotation] = ptr.To(formatAnnotationTime(now))
	if slices.Contains(decision.Reasons, managedkubeconfig.ReasonServerChanged) {
		// Whatever failed (an IBM call or the probe), the move started no later than this attempt: the settling time of a
		// later probe failure runs from the first attempt that saw it.
		changes[KubeconfigServerChangeSeenAtAnnotation] = ptr.To(ServerChangeSeenAtValue(stored.serverChangeSeenAt, now))
	}
	return controlPlaneAccess{}, report, s.updateKubeconfigAnnotations(ctx, stored, changes)
}

// attemptRefresh fetches the parts decision asks for and verifies the kubeconfig they build (fetchKubeconfigParts,
// verifyKubeconfig). The returned report is non-nil when a fetch failed or no kubeconfig passed; parts and the
// candidate are set otherwise.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the bound cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret holds.
//   - probe is the stored kubeconfig's probe.
//   - decision is Decide's answer.
func (s *ControlPlaneScope) attemptRefresh(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster, server string,
	stored storedKubeconfig, probe probeOutcome, decision managedkubeconfig.Decision) (*kubeconfigParts, kubeconfigCandidate, *kubeconfigReport) {
	parts, report := s.fetchKubeconfigParts(ctx, clients, c, server, stored, decision)
	if report != nil {
		return nil, kubeconfigCandidate{}, report
	}
	candidate, report := s.verifyKubeconfig(ctx, clients, c, server, stored, probe, parts)
	return parts, candidate, report
}

// fetchKubeconfigParts fetches what decision asks for: IBM's admin kubeconfig (GetAdminKubeconfig) for a credential
// refresh, otherwise the stored credential with a new CA. The CA itself is fetched by caFor, only for a trust mode that
// embeds one. The returned report is non-nil when a fetch failed.
//
// The admin kubeconfig is asked for the endpoint spec.endpoints.management selects (AdminKubeconfigEndpoint), so that
// IBM's kubeconfig and the URL CAPIBM builds for describe the same endpoint. CAPIBM takes only the credential and the
// CA from it and builds the kubeconfig for server; for Private and VirtualPrivateEndpoint, a server of IBM's answer
// that names another address is reported with the Warning event AdminKubeconfigServerDiffers and logged
// (AdminKubeconfigServerNote), and the probe decides whether the kubeconfig for server works.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the bound cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret holds.
//   - decision is Decide's answer.
func (s *ControlPlaneScope) fetchKubeconfigParts(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster,
	server string, stored storedKubeconfig, decision managedkubeconfig.Decision) (*kubeconfigParts, *kubeconfigReport) {
	parts := &kubeconfigParts{fetchCA: decision.RefreshCA}
	if !decision.Refresh {
		credential, err := managedkubeconfig.ExtractClientCredential(stored.value)
		if err != nil {
			// Decide asks for a CA-only refresh only for a kubeconfig Inspect accepted, which holds a valid credential. No
			// IBM call failed: afterFailedRefresh spaces the next attempt.
			return nil, &kubeconfigReport{reason: controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason,
				message: fmt.Sprintf("The credential stored in Secret %s cannot be read again", s.kubeconfigSecretName())}
		}
		parts.credential = credential
		return parts, nil
	}
	management := s.ControlPlane.Spec.Endpoints.Management
	admin, err := clients.kubernetes.GetAdminKubeconfig(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID, AdminKubeconfigEndpoint(management))
	if err != nil {
		return nil, s.fetchFailed(ctx, clients, kubernetesservice.OpGetAdminKubeconfig, "fetching the admin kubeconfig of IBM cluster "+c.ID, err)
	}
	if note := AdminKubeconfigServerNote(c.ID, management, admin.Server, server); note != "" {
		ctrl.LoggerFrom(ctx).Info("IBM's admin kubeconfig names another server than the selected management endpoint",
			"ibmCluster", c.ID, "kubeconfigServer", admin.Server, "server", server)
		s.params.Recorder.Event(s.ControlPlane, corev1.EventTypeWarning, EventReasonAdminKubeconfigServerDiffers, note)
	}
	parts.credential = managedkubeconfig.ClientCredential{CertificatePEM: admin.CertificatePEM, KeyPEM: admin.KeyPEM}
	parts.credentialFetched = true
	parts.kubeconfigCA = admin.CertificateAuthorityPEM
	return parts, nil
}

// AdminKubeconfigServerNote returns the text of the AdminKubeconfigServerDiffers event when IBM's admin kubeconfig,
// fetched for a Private or VirtualPrivateEndpoint management endpoint, names a server that is not the address of the URL
// getCluster reports for that endpoint (hosts without case, 443 for a URL without a port), and "" otherwise: for
// Default, whose kubeconfig server is not compared (IBM names masterURL there, observed on IBM Cloud), for the same
// address, and for a server that is not an https URL with a host (the kubeconfig is built for server anyway). The text
// carries no credential: only the two addresses as host:port.
//
// Parameters:
//   - clusterID: the IBM cluster.
//   - management: spec.endpoints.management; "" means Default.
//   - kubeconfigServer: the server of IBM's admin kubeconfig.
//   - server: ManagementServerURL's answer, the URL CAPIBM builds the kubeconfig for.
func AdminKubeconfigServerNote(clusterID string, management controlplanev1.ManagementEndpoint, kubeconfigServer, server string) string {
	effective := effectiveManagementEndpoint(management)
	if effective == controlplanev1.ManagementEndpointDefault {
		return ""
	}
	ibmAddress, ok := bindingURLHostPort(kubeconfigServer)
	if !ok {
		return ""
	}
	address, ok := bindingURLHostPort(server)
	if !ok || address == ibmAddress {
		return ""
	}
	return fmt.Sprintf("IBM's admin kubeconfig for endpointType %s of cluster %s names server %s, but the URL IBM reports for "+
		"spec.endpoints.management %s is %s; CAPIBM builds the kubeconfig for %s, the address spec.controlPlaneEndpoint "+
		"records, and writes it only once it passes the probe", AdminKubeconfigEndpoint(effective), clusterID, ibmAddress,
		effective, address, address)
}

// caFor returns the CA data of a trust mode: none for SystemRoots, whose CA data would replace the system roots; for
// ClusterCA the CA IBM returned in this reconcile: getCACert's (GetCACertificate) when Decide asked for a CA re-check,
// else the CA of IBM's admin kubeconfig, else getCACert's, fetched here. A getCACert CA that differs from the admin
// kubeconfig's is logged and used; the probe decides whether it verifies. The returned report is non-nil when the fetch
// failed.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the bound cluster.
//   - trust is the trust mode being tried.
//   - parts are the pieces; caFor records the CA in them.
func (s *ControlPlaneScope) caFor(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster, trust managedkubeconfig.CATrust,
	parts *kubeconfigParts) ([]byte, *kubeconfigReport) {
	switch {
	case trust != managedkubeconfig.ClusterCA:
		return nil, nil
	case len(parts.ca) > 0:
		return parts.ca, nil
	case !parts.fetchCA && len(parts.kubeconfigCA) > 0:
		parts.ca, parts.caFetched = parts.kubeconfigCA, true
		return parts.ca, nil
	}
	ca, err := clients.kubernetes.GetCACertificate(ctx, c.ID, s.InfraCluster.Spec.ResourceGroup.ID)
	if err != nil {
		return nil, s.fetchFailed(ctx, clients, kubernetesservice.OpGetCACertificate, "fetching the CA of IBM cluster "+c.ID, err)
	}
	if len(parts.kubeconfigCA) > 0 && !samePEM(parts.kubeconfigCA, ca.PEM) {
		ctrl.LoggerFrom(ctx).Info("IBM's admin kubeconfig and getCACert carry different cluster CAs; CAPIBM verifies with getCACert's",
			"ibmCluster", c.ID)
	}
	parts.ca, parts.caFetched = ca.PEM, true
	return parts.ca, nil
}

// samePEM reports whether two PEM texts describe the same certificates (managedkubeconfig.InspectPEM fingerprints).
//
// Parameters:
//   - a and b are the PEM texts.
func samePEM(a, b []byte) bool {
	infoA, errA := managedkubeconfig.InspectPEM(a)
	infoB, errB := managedkubeconfig.InspectPEM(b)
	return errA == nil && errB == nil && infoA.Fingerprint == infoB.Fingerprint
}

// verifyKubeconfig builds the new kubeconfig with the trust mode of the flavor, the management endpoint and the host of
// server (CATrustFor) and, after a TLS failure, with the other one (a changed URL may need it; see CATrustFor), and
// returns the first one that passes the probe (verify before write). A kubeconfig equal to the stored one is not probed
// again: the stored probe of this reconcile is its answer. The returned report is non-nil when none passed or a part
// could not be used.
//
// Parameters:
//   - ctx is the reconcile context.
//   - clients are this reconcile's IBM clients.
//   - c is the bound cluster.
//   - server is ManagementServerURL's answer.
//   - stored is what the Secret holds.
//   - storedProbe is the stored kubeconfig's probe.
//   - parts are the pieces.
func (s *ControlPlaneScope) verifyKubeconfig(ctx context.Context, clients *controlPlaneClients, c *kubernetesservice.Cluster, server string,
	stored storedKubeconfig, storedProbe probeOutcome, parts *kubeconfigParts) (kubeconfigCandidate, *kubeconfigReport) {
	primary := CATrustFor(s.ControlPlane.Spec.Distribution, s.ControlPlane.Spec.Endpoints.Management, server)
	var failure error
	for _, trust := range []managedkubeconfig.CATrust{primary, primary.Other()} {
		ca, report := s.caFor(ctx, clients, c, trust, parts)
		if report != nil {
			return kubeconfigCandidate{}, report
		}
		value, err := managedkubeconfig.Build(managedkubeconfig.Input{ClusterName: s.Cluster.Name, Server: server, Trust: trust,
			CertificateAuthorityPEM: ca, Credential: parts.credential})
		if err != nil {
			return kubeconfigCandidate{}, s.unusablePartsReport(ctx, c, err)
		}
		probe := storedProbe
		if !probe.ran || !bytes.Equal(value, stored.value) {
			result, err := s.params.Prober.Probe(ctx, value)
			probe = probeOutcome{ran: true, result: result, err: err}
		}
		if probe.passed() {
			info, err := managedkubeconfig.Inspect(value)
			if err != nil {
				return kubeconfigCandidate{}, s.unusablePartsReport(ctx, c, err)
			}
			return kubeconfigCandidate{value: value, info: info, probe: probe.result, caFetched: trust == managedkubeconfig.ClusterCA && parts.caFetched}, nil
		}
		failure = probe.err
		logProbeFailure(ctx, "new kubeconfig with trust "+string(trust), probe.err)
		if workloadprobe.ReasonOf(probe.err) != workloadprobe.FailureTLS {
			break
		}
	}
	// No IBM call failed, so the report has no error-class outcome; afterFailedRefresh spaces the next attempt.
	if stored.info != nil {
		settling := MovedControlPlaneSettling(stored.serverChangeSeenAt, s.params.Clock.Now())
		if text := MovedControlPlaneProbeText(c.ID, stored.info.Server, server, failure, settling); text != "" {
			report := &kubeconfigReport{reason: kubeconfigProbeReason(failure), message: text}
			if settling {
				report.transient, report.settling = true, true
				report.movingNote = MovedControlPlaneNote(c.ID, stored.info.Server, server, s.kubeconfigSecretName())
			}
			return kubeconfigCandidate{}, report
		}
	}
	return kubeconfigCandidate{}, &kubeconfigReport{reason: kubeconfigProbeReason(failure),
		message: fmt.Sprintf("A new kubeconfig of IBM cluster %s did not pass the probe against %s: %s", c.ID, server,
			probeFailureText(failure))}
}

// MovedControlPlaneProbeText describes a kubeconfig for a moved control plane that did not pass the probe, or returns
// "" when the stored kubeconfig's server and IBM's control plane URL name the same address (hosts without case, 443 for
// a URL without a port). IBM can move a control plane (confirmed by the IKS API team, 2026-11-23: for example from a
// NodePort to port 443 when an OpenShift control plane goes from 4.21 to 4.22 in some regions). Observed on IBM Cloud
// 2026-11-26 (ca-mon, ROKS 4.21->4.22): the new address answered only minutes after IBM reported it (about 3 for the
// public, 7 for the private URL), and the old public address stopped answering by name at the moment the new one
// started to. So within MovedControlPlaneSettleTime of the move the text says that CAPIBM tries again soon, and only
// for an unreachable address that it asks for a network change if the failure lasts; after it, when the management
// cluster cannot reach the new address, it says what to allow, and any other failure is reported as it is. The caller
// appends that the Secret is kept (refreshFailureNote). The text carries no time, so a repeated failure writes the same
// message.
//
// Parameters:
//   - clusterID: the IBM cluster ID.
//   - storedServer: the server of the kubeconfig the Secret holds.
//   - server: ManagementServerURL's answer, IBM's current control plane URL.
//   - failure: the probe error of the new kubeconfig.
//   - settling: MovedControlPlaneSettling's answer for the move.
func MovedControlPlaneProbeText(clusterID, storedServer, server string, failure error, settling bool) string {
	oldAddress, oldOK := bindingURLHostPort(storedServer)
	newAddress, newOK := bindingURLHostPort(server)
	if !oldOK || !newOK || oldAddress == newAddress {
		return ""
	}
	text := fmt.Sprintf("IBM moved the API server of cluster %s from %s to %s, and a kubeconfig for the new address did not "+
		"pass the probe: %s", clusterID, oldAddress, newAddress, probeFailureText(failure))
	unreachable := workloadprobe.ReasonOf(failure) == workloadprobe.FailureUnreachable
	switch {
	case settling && unreachable:
		text += fmt.Sprintf("; IBM makes a moved address reachable some minutes after it reports it, so CAPIBM tries again "+
			"every %s and asks for a network change only if it still fails %s after the move",
			durationWords(MovedControlPlaneRetryInterval), durationWords(MovedControlPlaneSettleTime))
	case settling:
		// Only an unreachable address gets the network hint after the settling time, so no other failure promises it.
		text += fmt.Sprintf("; IBM makes a moved address reachable some minutes after it reports it, so CAPIBM tries again "+
			"every %s until %s after the move", durationWords(MovedControlPlaneRetryInterval), durationWords(MovedControlPlaneSettleTime))
	case unreachable:
		host, port, _ := net.SplitHostPort(newAddress)
		text += fmt.Sprintf("; allow TCP port %s from the management cluster to %s (IBM's notice on OpenShift 4.22 port-443 "+
			"hostnames lists what to open)", port, host)
	}
	return text
}

// MovedControlPlaneNote returns the EndpointMoving note of a True KubeconfigReady while IBM moves a control plane: the
// stored Secret still passes the probe on the old address and a kubeconfig for the new one did not pass yet, within
// MovedControlPlaneSettleTime of the move. It returns "" when the two servers name the same address.
// Observed on IBM Cloud 2026-11-26 (ca-mon, ROKS 4.21->4.22): the old public address stopped answering about 3 minutes
// after IBM reported the new one, and the old private address still answered half an hour later, while the new private
// one answered after about 7 minutes; the note says what the Secret holds meanwhile. It carries no time, so a repeated
// reconcile writes the same message.
//
// Parameters:
//   - clusterID: the IBM cluster ID.
//   - storedServer: the server of the kubeconfig the Secret holds.
//   - server: ManagementServerURL's answer, IBM's current control plane URL.
//   - secretName: the kubeconfig Secret's name.
func MovedControlPlaneNote(clusterID, storedServer, server, secretName string) string {
	oldAddress, oldOK := bindingURLHostPort(storedServer)
	newAddress, newOK := bindingURLHostPort(server)
	if !oldOK || !newOK || oldAddress == newAddress {
		return ""
	}
	return fmt.Sprintf("%s: IBM moved the API server of cluster %s from %s to %s; Secret %s keeps the old address, which still "+
		"passes the probe, until a kubeconfig for the new one passes, which IBM makes reachable some minutes after it reports "+
		"it (CAPIBM tries again every %s)", NoteEndpointMoving, clusterID, oldAddress, newAddress, secretName,
		durationWords(MovedControlPlaneRetryInterval))
}

// MovedControlPlaneSettling reports whether a kubeconfig for a moved control plane that failed the probe is still
// within MovedControlPlaneSettleTime of the move: true when the move was not recorded yet (this attempt is the first to
// see it), when the record lies in the future (a forged or skewed server-change-seen-at, which the attempt replaces
// with its own time), and while less than MovedControlPlaneSettleTime has passed since the record.
//
// Parameters:
//   - seenAt: the server-change-seen-at annotation; zero when absent or unparseable.
//   - now: the clock's time.
func MovedControlPlaneSettling(seenAt, now time.Time) bool {
	return seenAt.IsZero() || seenAt.After(now) || now.Sub(seenAt) < MovedControlPlaneSettleTime
}

// ServerChangeSeenAtValue returns the server-change-seen-at value a failed refresh for a moved control plane records:
// the stored one, so that the settling time runs from the first attempt that saw the move, or now when there is none or
// it lies in the future (MovedControlPlaneSettling).
//
// Parameters:
//   - stored: the server-change-seen-at annotation as read; zero when absent or unparseable.
//   - now: the clock's time.
func ServerChangeSeenAtValue(stored, now time.Time) string {
	if stored.IsZero() || stored.After(now) {
		return formatAnnotationTime(now)
	}
	return formatAnnotationTime(stored)
}

// durationWords writes d for a condition message: whole minutes when d is a multiple of a minute, else whole seconds,
// for example "30 seconds", "1 minute" or "15 minutes". d is the duration.
func durationWords(d time.Duration) string {
	n, unit := int64(d/time.Second), "second"
	if d >= time.Minute && d%time.Minute == 0 {
		n, unit = int64(d/time.Minute), "minute"
	}
	if n != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%d %s", n, unit)
}

// unusablePartsReport reports parts of IBM's admin kubeconfig that do not build a kubeconfig (CredentialFetchFailed: no
// client certificate, a key that does not match it, a CA that does not parse). The error names the field; it goes to
// the controller log only. IBM's answer itself is unusable, which asking again soon does not change, so the next
// attempt waits for terminalRecheck.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - c is the bound cluster.
//   - err is the error of managedkubeconfig.Build or Inspect.
func (s *ControlPlaneScope) unusablePartsReport(ctx context.Context, c *kubernetesservice.Cluster, err error) *kubeconfigReport {
	ctrl.LoggerFrom(ctx).Info("IBM's admin kubeconfig cannot be used", "ibmCluster", c.ID, "error", err.Error())
	reason := controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason
	return &kubeconfigReport{reason: reason, outcome: NotDone(IntervalTerminalRecheck, reason),
		message: fmt.Sprintf("IBM's admin kubeconfig of cluster %s holds no usable client certificate, key or CA (the controller "+
			"log names the cause)", c.ID)}
}

// fetchFailed reports a failed GetAdminKubeconfig or GetCACertificate call as CredentialFetchFailed, with IBM's error
// code only (IBM's incident ID changes with every answer, so it goes to the controller log) and the identity by its
// Description, and maps its error class to the outcome: a 401, or the IAM token service's refusal of the API key
// before the request was sent, rebuilds only this identity's authenticator and is retried at the steady interval
// (5 m), a 403 or a 400 at terminalRecheck (15 m), a 429 after max(Retry-After, 30 s), and a 5xx or a network failure
// returns the error for controller-runtime's backoff. A refused API key is reported like on IBMClusterProvisioned
// (credentialsRejection), with IAM's status, so that it is not read as an answer of IBM Cloud Kubernetes Service; the
// message names no retry time, because the refresh ends it with its own note on when it tries again
// (refreshFailureNote). The stored Secret stays as it is.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - clients are this reconcile's IBM clients.
//   - op is the operation.
//   - action says what the call did.
//   - err is the call's error.
func (s *ControlPlaneScope) fetchFailed(ctx context.Context, clients *controlPlaneClients, op kubernetesservice.Operation, action string,
	err error) *kubeconfigReport {
	callErr := &controlPlaneCallError{identity: clients.identity, op: op, action: action, err: err}
	logIBMRefusal(ctx, callErr)
	identity := clients.identity.Description
	reason := controlplanev1.IBMCloudManagedControlPlaneKubeconfigReadyCredentialFetchFailedReason
	switch kubernetesservice.Classify(op, err) {
	case kubernetesservice.ClassUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(clients.identity.Key)
		return &kubeconfigReport{reason: reason, outcome: NotDone(IntervalSteadyState, reason),
			message: fmt.Sprintf("%s; CAPIBM rebuilds its authenticator; check that the API key of %s is valid and not deleted",
				credentialsRejection(identity, action, err), identity)}
	case kubernetesservice.ClassPermissionDenied:
		return &kubeconfigReport{reason: reason, outcome: NotDone(IntervalTerminalRecheck, reason),
			message: cpPermissionDeniedMessage(identity, action, cpIBMStatus(err), cpIBMCode(err),
				s.InfraCluster.Spec.ResourceGroup.ID)}
	case kubernetesservice.ClassBadRequest:
		return &kubeconfigReport{reason: reason, outcome: NotDone(IntervalTerminalRecheck, reason),
			message: fmt.Sprintf("IBM Cloud refused %s with HTTP %d%s; the controller log has IBM's description", action,
				cpIBMStatus(err), cpIBMCode(err))}
	case kubernetesservice.ClassRateLimited:
		return &kubeconfigReport{reason: reason, outcome: RateLimited(kubernetesservice.RateLimitBackoff(err)), transient: true,
			message: fmt.Sprintf("IBM Cloud rate limited CAPIBM (HTTP 429) while %s", action)}
	default:
		return &kubeconfigReport{reason: reason, outcome: Transient(callErr), transient: true,
			message: fmt.Sprintf("CAPIBM could not complete %s%s, and the controller log names the cause", action, cpIBMCode(err))}
	}
}

// storeKubeconfig writes a verified kubeconfig. When it equals the stored one, IBM returned what is stored (IBM keeps
// returning the admin certificate it minted): only the annotations change (refresh-checked-at after a credential
// refresh, ca-fetched-at after a CA fetch, the CA rotation marker, the end of a 401 run, the account). Otherwise the
// value and every CAPIBM annotation are written.
//
// Parameters:
//   - ctx is the reconcile context.
//   - c is the bound cluster.
//   - stored is what the Secret holds.
//   - candidate is the verified kubeconfig.
//   - parts are its pieces.
//   - decision is Decide's answer.
func (s *ControlPlaneScope) storeKubeconfig(ctx context.Context, c *kubernetesservice.Cluster, stored storedKubeconfig,
	candidate kubeconfigCandidate, parts *kubeconfigParts, decision managedkubeconfig.Decision) error {
	now := formatAnnotationTime(s.params.Clock.Now())
	// The marker Decide compared: IBM's, or the recorded one while IBM answers the empty struct of its error path.
	marker := CARotationMarkerOf(c, stored.marker)
	if stored.info != nil && bytes.Equal(candidate.value, stored.value) {
		changes := s.steadyKubeconfigAnnotations(stored, "")
		changes[KubeconfigCARotationMarkerAnnotation] = optional(marker)
		if decision.Refresh {
			changes[KubeconfigRefreshCheckedAtAnnotation] = &now
		}
		if candidate.caFetched {
			changes[KubeconfigCAFetchedAtAnnotation] = &now
		}
		return s.updateKubeconfigAnnotations(ctx, stored, changes)
	}
	annotations, err := KubeconfigSecretAnnotations(s.annotationInput(c, stored, candidate, parts, decision, marker))
	if err != nil {
		return fmt.Errorf("building the annotations of the kubeconfig Secret %s: %w", s.kubeconfigSecretName(), err)
	}
	return s.writeKubeconfigSecret(ctx, stored.secret, candidate.value, annotations)
}

// annotationInput gathers what the annotations of a new kubeconfig record: the fetch times carry over from the stored
// annotations when this reconcile did not fetch the part, and refresh-checked-at is set when a credential refresh got
// the stored certificate back, so that Decide's SameCertificateRetry applies: IBM keeps returning the admin certificate
// it minted.
//
// Parameters:
//   - c is the bound cluster.
//   - stored is what the Secret holds.
//   - candidate is the verified kubeconfig.
//   - parts are its pieces.
//   - decision is Decide's answer.
//   - marker is the CA rotation marker Decide compared (CARotationMarkerOf).
func (s *ControlPlaneScope) annotationInput(c *kubernetesservice.Cluster, stored storedKubeconfig, candidate kubeconfigCandidate,
	parts *kubeconfigParts, decision managedkubeconfig.Decision, marker string) KubeconfigAnnotationInput {
	now := s.params.Clock.Now()
	in := KubeconfigAnnotationInput{ClusterID: c.ID, AccountID: s.accountID(), Info: candidate.info, FetchedAt: stored.fetchedAt,
		CAFetchedAt: stored.caFetchedAt, CARotationMarker: marker}
	if parts.credentialFetched || in.FetchedAt.IsZero() {
		in.FetchedAt = now
	}
	if candidate.caFetched || in.CAFetchedAt.IsZero() {
		in.CAFetchedAt = now
	}
	if decision.Refresh && stored.info != nil && stored.info.Certificate.Fingerprint == candidate.info.Certificate.Fingerprint {
		in.RefreshCheckedAt = now
	}
	return in
}

// writeKubeconfigSecret creates the Secret of the CAPI contract (<cluster>-kubeconfig, type cluster.x-k8s.io/secret,
// the cluster-name label, key value, a controller owner reference to the control plane for clusterctl move and garbage
// collection; kubeconfig.GenerateSecretWithOwner) or patches the one CAPIBM owns: the value, the label, the owner
// reference when the Secret has no controller, and exactly the CAPIBM annotations.
//
// Parameters:
//   - ctx is the reconcile context.
//   - existing is the Secret as read; nil creates it.
//   - value is the verified kubeconfig.
//   - annotations are KubeconfigSecretAnnotations' answer.
func (s *ControlPlaneScope) writeKubeconfigSecret(ctx context.Context, existing *corev1.Secret, value []byte, annotations map[string]string) error {
	owner := *metav1.NewControllerRef(s.ControlPlane, controlplanev1.GroupVersion.WithKind(controlPlaneKind))
	if existing == nil {
		created := kubeconfig.GenerateSecretWithOwner(client.ObjectKey{Namespace: s.Cluster.Namespace, Name: s.Cluster.Name}, value, owner)
		created.Annotations = annotations
		if err := s.params.Client.Create(ctx, created); err != nil {
			return fmt.Errorf("creating the kubeconfig Secret %s: %w", client.ObjectKeyFromObject(created), err)
		}
		s.kubeconfigSecret = created
		return nil
	}
	updated := existing.DeepCopy()
	if updated.Data == nil {
		updated.Data = map[string][]byte{}
	}
	updated.Data[secret.KubeconfigDataName] = value
	metav1.SetMetaDataLabel(&updated.ObjectMeta, clusterv1.ClusterNameLabel, s.Cluster.Name)
	if metav1.GetControllerOf(updated) == nil {
		updated.OwnerReferences = append(updated.OwnerReferences, owner)
	}
	for _, key := range kubeconfigOwnedAnnotations() {
		delete(updated.Annotations, key)
	}
	for key, v := range annotations {
		metav1.SetMetaDataAnnotation(&updated.ObjectMeta, key, v)
	}
	return s.patchKubeconfigSecret(ctx, existing, updated)
}

// availableHealthNote is the message of the True Available condition: "" while IBM reports the control plane health as
// normal (or not yet), and otherwise a note that names the health IBM reports and says that it does not make the
// control plane unavailable, because IBM's control plane health does not mean that the control plane is unusable
// (Confirmed by the IKS API team, 2026-11-23; see UnhealthyControlPlaneHealth). The message holds IBM's health token
// only, so it changes only when the health does.
//
// Parameters:
//   - c is the cluster GetCluster returned.
func availableHealthNote(c *kubernetesservice.Cluster) string {
	if !IsControlPlaneUnhealthy(c) {
		return ""
	}
	return fmt.Sprintf("IBM reports the control plane health of cluster %s as %s; the last probe of its API server passed, and "+
		"IBM's control plane health does not mean that the control plane is unusable (IBM's health monitoring may only fail to reach "+
		"it), so the control plane stays available", c.ID, c.ControlPlaneHealth)
}
