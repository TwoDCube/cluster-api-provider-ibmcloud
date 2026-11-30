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

package kubernetesservice

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
)

// Operation names one KubernetesService method in APIError and Classify. Classify needs it because IBM gives the same
// status code different meanings per operation (the live swagger of 2026-11-16).
type Operation string

const (
	// OpGetCluster is KubernetesService.GetCluster.
	OpGetCluster Operation = "GetCluster"
	// OpCreateCluster is KubernetesService.CreateCluster.
	OpCreateCluster Operation = "CreateCluster"
	// OpListVersions is KubernetesService.ListVersions.
	OpListVersions Operation = "ListVersions"
	// OpDeleteCluster is KubernetesService.DeleteCluster. It has no operation-specific rows: the delete flow never
	// treats an answer as terminal and maps the generic classes itself.
	OpDeleteCluster Operation = "DeleteCluster"
	// OpListClusters is KubernetesService.ListClusters. It has no operation-specific rows: its callers, the delete flows
	// of the control plane and of a pool, map the generic classes themselves and keep the finalizer on every error.
	OpListClusters Operation = "ListClusters"
	// OpCreateCA is KubernetesService.CreateCA.
	OpCreateCA Operation = "CreateCA"
	// OpRotateCACertificate is KubernetesService.RotateCACertificate.
	OpRotateCACertificate Operation = "RotateCACertificate"
	// OpGetAdminKubeconfig is KubernetesService.GetAdminKubeconfig.
	OpGetAdminKubeconfig Operation = "GetAdminKubeconfig"
	// OpGetCACertificate is KubernetesService.GetCACertificate.
	OpGetCACertificate Operation = "GetCACertificate"
	// OpListWorkerPools is KubernetesService.ListWorkerPools.
	OpListWorkerPools Operation = "ListWorkerPools"
	// OpCreateWorkerPool is KubernetesService.CreateWorkerPool.
	OpCreateWorkerPool Operation = "CreateWorkerPool"
	// OpListWorkers is KubernetesService.ListWorkers.
	OpListWorkers Operation = "ListWorkers"
	// OpRemoveWorker is KubernetesService.RemoveWorker.
	OpRemoveWorker Operation = "RemoveWorker"
	// OpReplaceWorker is KubernetesService.ReplaceWorker.
	OpReplaceWorker Operation = "ReplaceWorker"
	// OpRemoveWorkerPool is KubernetesService.RemoveWorkerPool.
	OpRemoveWorkerPool Operation = "RemoveWorkerPool"
	// OpResizeWorkerPool is KubernetesService.ResizeWorkerPool.
	OpResizeWorkerPool Operation = "ResizeWorkerPool"
	// OpSetWorkerPoolOperatingSystem is KubernetesService.SetWorkerPoolOperatingSystem.
	OpSetWorkerPoolOperatingSystem Operation = "SetWorkerPoolOperatingSystem"
	// OpUpdateControlPlaneVersion is KubernetesService.UpdateControlPlaneVersion.
	OpUpdateControlPlaneVersion Operation = "UpdateControlPlaneVersion"
	// OpSetOutboundTrafficProtection is KubernetesService.SetOutboundTrafficProtection.
	OpSetOutboundTrafficProtection Operation = "SetOutboundTrafficProtection"
	// OpListControlPlaneUpgrades is KubernetesService.ListControlPlaneUpgrades. Its answers come from IBM's GraphQL
	// API, which answers a query it cannot complete with HTTP 200 and GraphQL errors (*GraphQLError, classified by
	// classifyGraphQL) and a cluster it does not know with a null node (ErrUpgradePathClusterNotFound, ClassNotFound).
	OpListControlPlaneUpgrades Operation = "ListControlPlaneUpgrades"
)

// ErrorClass is what an error from KubernetesService means for a controller. Each controller decides what to do for
// a class; this package only classifies.
type ErrorClass string

const (
	// ClassNone is the class of a nil error.
	ClassNone ErrorClass = ""
	// ClassNotFound is a 404: the cluster (or pool) does not exist or is not visible; IBM was observed to answer 404 for
	// a deleted cluster about 5 minutes after the DELETE. IBM's code does not tell a cluster that is gone from one it does
	// not find in the resource group of X-Auth-Resource-Group: observed on IBM Cloud 2026-11-17 (IKS 1.36 in eu-de), for
	// a deleted cluster and with its resource group, getCluster answered G0004 and getWorkerPools A0006, the code IBM also
	// answered createCA without the header with for a live cluster (2026-11-27); and observed on IBM Cloud 2026-11-29
	// (eu-de, IKS 1.36.5_1537 cx2.2x4), getCluster of a live cluster, by ID and by name, with a header naming a resource
	// group the credentials cannot see answered G0004 with the same type and description as for an unknown ID. So the
	// class alone never proves a cluster gone; the callers confirm that (DecideBinding, the delete flows). A 404 A0022
	// (IBM does not find the resource group itself) is ClassPermissionDenied instead.
	ClassNotFound ErrorClass = "NotFound"
	// ClassClusterNameExists is code E0007 on CreateCluster: a cluster with that name exists, and this attempt
	// created nothing.
	ClassClusterNameExists ErrorClass = "ClusterNameExists"
	// ClassInfrastructureKeyNotCreatable is code A0656 on CreateCluster (any status): IBM could not create the
	// per-region and resource-group infrastructure API key with the caller's credentials. IBM checks this before it
	// validates the body, so nothing was created (observed on IBM Cloud).
	ClassInfrastructureKeyNotCreatable ErrorClass = "InfrastructureKeyNotCreatable"
	// ClassInfrastructureKeyDenied is a 403 on CreateCluster: the stored per-region and resource-group
	// infrastructure key lacks permissions. That key may belong to another identity: IBM stores the key of whoever
	// created the first cluster in the region and resource group, or last ran "ibmcloud ks api-key reset" there.
	ClassInfrastructureKeyDenied ErrorClass = "InfrastructureKeyDenied"
	// ClassBadRequest is a 400 or 422 without a more specific row (for example P4102 subnet not found, E7278 ROKS
	// without COS, or A0020 for an X-Auth-Resource-Group value that is no resource group ID, all observed on IBM Cloud),
	// and every request this package refused to send (ErrInvalidRequest).
	ClassBadRequest ErrorClass = "BadRequest"
	// ClassUnauthorized is a 401 from IBM Cloud Kubernetes Service, or IAM rejecting the credentials before the
	// request was sent (ErrCredentialsRejected). The caller invalidates that identity's authenticator.
	ClassUnauthorized ErrorClass = "Unauthorized"
	// ClassPermissionDenied is a 403 without a more specific row. That includes every 403 on UpdateControlPlaneVersion
	// whose IBM code is not a recorded version-skip code (see ClassVersionSkipNotAllowed). It is also IBM's 404 A0022
	// on any operation (codeResourceGroupNotFound): the resource group of X-Auth-Resource-Group does not exist or the
	// credentials cannot see it, a problem of spec.resourceGroup.id or of the credentials' access, never a cluster or
	// pool that is gone.
	ClassPermissionDenied ErrorClass = "PermissionDenied"
	// ClassRateLimited is a 429; wait RateLimitBackoff before the next request.
	ClassRateLimited ErrorClass = "RateLimited"
	// ClassTransient is a 5xx (including code E0004), a timeout, a connection error, a limiter wait that ended with
	// the context, or IAM being unavailable. A create attempt with this outcome may or may not have created
	// something.
	ClassTransient ErrorClass = "Transient"
	// ClassWorkersNotReplaced is code Effc1 on RotateCACertificate (400, "Before you can start this operation, ...
	// replace the VPC cluster worker nodes."): IBM refuses the rotate to the new CA until every worker of the cluster has
	// been replaced after the new CA was created (observed on IBM Cloud 2026-11-26, IKS 1.36 in eu-de: refused with none
	// and with one of two workers replaced, accepted once both were). IBM took nothing and changed nothing. It is never
	// terminal: the caller replaces the workers, or waits for workers it does not manage, and asks again later.
	ClassWorkersNotReplaced ErrorClass = "WorkersNotReplaced"
	// ClassUnknown is any other error; callers treat it like ClassTransient.
	ClassUnknown ErrorClass = "Unknown"
	// ClassPoolNameExists is code E0d39 on CreateWorkerPool: a pool with that name exists, also right after a pool
	// delete while IBM still releases the name. Observed on IBM Cloud 2026-11-26 (IKS 1.36, eu-de): IBM answered 409 E0d39
	// for as long as getWorkerPools listed the removed pool as deleting (about 35 seconds for a pool whose only worker was
	// still provisioning), and accepted the name once the pool was no longer listed. The caller adopts by name or waits.
	ClassPoolNameExists ErrorClass = "PoolNameExists"
	// ClassOperationInProgress is any other 409 on CreateWorkerPool ("worker pool create may already be in
	// progress"; its code is not yet verified against IBM Cloud). The caller retries after a minute and adopts by name.
	// On SetOutboundTrafficProtection, CreateCA and RotateCACertificate it is any 409 without a more specific code:
	// IBM's spec documents no 409 there, and a conflict means the cluster is busy, not that the request is refused; the
	// caller asks again after a wait.
	ClassOperationInProgress ErrorClass = "OperationInProgress"
	// ClassClusterMinimum is code E1437 on a pool removal or resize: the change would take the cluster below IBM's
	// minimum (IKS 1, ROKS 2 workers). Synchronous and side-effect free (observed on IBM Cloud); the caller waits, never
	// fails.
	ClassClusterMinimum ErrorClass = "ClusterMinimum"
	// ClassAutoscaled is a 403 "Forbidden. The request will not be permitted." on a pool removal or resize, which IBM
	// documents for autoscaled pools (for v1 operations only; not yet verified against IBM Cloud for v2). The caller
	// reports ExternallyAutoscaled when the pool shows autoscaleEnabled, else PermissionDenied.
	ClassAutoscaled ErrorClass = "Autoscaled"
	// ClassVersionUpdateAlreadyRequested is a 409 on UpdateControlPlaneVersion without a more specific code ("The
	// specified value is already set on the cluster"), for example a re-POST before IBM shows the update as pending.
	// Never an error; the caller keeps polling. A 409 E27fd is ClassCARotationInProgress instead: IBM took nothing
	// then. IBM's code for an update that is already pending is E0118 (codeControlPlaneUpdatePending): observed on IBM
	// Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537), IBM answered 409 E0118 "The master could not be updated. Wait
	// a few minutes and try again." to every updateMaster after it had accepted one, whatever version was asked (the
	// running minor too), and the pending update went on unchanged; so it is this class too, whatever its status. The
	// class says that some update is pending, not that it is the one requested: IBM took nothing new, and the caller
	// learns which update runs from IBM's cluster record, never from this answer.
	ClassVersionUpdateAlreadyRequested ErrorClass = "VersionUpdateAlreadyRequested"
	// ClassVersionSkipNotAllowed is a 403 on UpdateControlPlaneVersion whose IBM error code specifically identifies
	// IBM's refusal to skip versions ("The master is more than two versions behind the targeted version"). No retry
	// until the spec changes. Such a code is listed in versionSkipRefusalCodes; none has been observed on IBM Cloud
	// yet, so Classify does not return this class today. Every other UpdateControlPlaneVersion 403, including one whose
	// description text names a version skip, is ClassPermissionDenied: the control plane controller only ever requests
	// a version that IBM's upgrade path lists for the cluster (ListControlPlaneUpgrades), so a 403 is almost certainly
	// a missing Kubernetes Service IAM role, and VersionSkipNotAllowed would send the operator after the wrong cause.
	ClassVersionSkipNotAllowed ErrorClass = "VersionSkipNotAllowed"
	// ClassCARotationInProgress is code E27fd on UpdateControlPlaneVersion (409, "The cluster master cannot be updated
	// while a CA rotation is in progress."): IBM refuses a control plane update in every step of a CA rotation before
	// rotation_complete (observed on IBM Cloud 2026-11-26, IKS 1.36 and ROKS 4.22; observed on IBM Cloud 2026-11-29,
	// eu-de, IKS cx2.2x4/1.36.5_1537, for an update to the next minor, which IBM offered, in create_in_progress,
	// ready_for_rotation and rotating; on CreateCA and RotateCACertificate this class also takes IBM's answers that the
	// rotation is in another step than the request needs, caRotationStepCodes). IBM took nothing, so it is never
	// ClassVersionUpdateAlreadyRequested; the caller holds the update until the rotation completes. The same code on
	// SetOutboundTrafficProtection, SetWorkerPoolOperatingSystem, CreateCA and RotateCACertificate is classified alike
	// (not yet verified against IBM Cloud: whether IBM answers those operations with it); the caller asks again after a
	// wait.
	ClassCARotationInProgress ErrorClass = "CARotationInProgress"
	// ClassControlPlaneNotDeployed is code Ef9cc on UpdateControlPlaneVersion (400, "The master must be in the deployed
	// state to perform and update."): IBM refuses a control plane update while the control plane is not deployed, for
	// example while IBM refreshes it (observed on IBM Cloud 2026-11-26: masterState updating during a CA rotation step;
	// and 2026-11-29, eu-de, IKS cx2.2x4/1.36.5_1537, for the next minor as for the own one, IBM checking the control
	// plane's state before the CA rotation's). IBM took nothing; the caller
	// requests the update again once IBM reports the control plane deployed. The same code on
	// SetOutboundTrafficProtection, SetWorkerPoolOperatingSystem, CreateCA and RotateCACertificate is classified alike
	// (not yet verified against IBM Cloud); the caller asks again after a wait.
	ClassControlPlaneNotDeployed ErrorClass = "ControlPlaneNotDeployed"
	// ClassOperatingSystemChangeRefused is a 403 on SetWorkerPoolOperatingSystem. IBM's swagger documents that answer
	// as "The worker pool's operating system is not suitable for an upgrade this way" (for example RHEL to RHCOS on
	// OpenShift, for which IBM's procedure is a new pool), and the same status also means a missing Operator role on
	// Kubernetes Service; no IBM code that tells the two apart is known (not yet verified against IBM Cloud). The caller
	// reports IBM's description, which names the cause, and asks again an hour later or after the spec changed.
	ClassOperatingSystemChangeRefused ErrorClass = "OperatingSystemChangeRefused"
)

// IBM error codes Classify matches. The error bodies of most operations are not yet verified against IBM Cloud; the
// table grows as more codes are observed.
const (
	// codeClusterNameExists is IBM's "cluster name already exists" code on createCluster (409).
	codeClusterNameExists = "E0007"
	// codeInfrastructureKeyNotCreatable is IBM's "cannot create the infrastructure API key" code (observed on IBM Cloud).
	codeInfrastructureKeyNotCreatable = "A0656"
	// codeSubnetNotFound is IBM's "subnet cannot be found" code on createCluster (400, observed on IBM Cloud).
	codeSubnetNotFound = "P4102"
	// codeCOSInstanceRequired is IBM's "ROKS on VPC needs a COS instance CRN" code (400, observed on IBM Cloud).
	codeCOSInstanceRequired = "E7278"
	// codeWorkersNotReplaced is IBM's "replace the VPC cluster worker nodes first" code on rotateCACert (400, observed on
	// IBM Cloud 2026-11-26 until every worker of the cluster had been replaced after the new CA was created).
	codeWorkersNotReplaced = "Effc1"
	// codeInternalError is IBM's generic internal-error code; it comes with a 5xx.
	codeInternalError = "E0004"
	// codeResourceGroupNotFound is IBM's "The specified resource group cannot be found." code (404, type
	// Authentication). Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): getWorkers, getWorkerPools,
	// getKubeconfig and getClusters answered it for an X-Auth-Resource-Group that names a well-formed resource group ID
	// the credentials cannot see (getCluster answered G0004 instead, see ClassNotFound).
	codeResourceGroupNotFound = "A0022"
	// codeResourceGroupInvalid is IBM's "Unable to validate the request with resource group manager." code (400, type
	// Authentication). Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): getCluster, getWorkers,
	// getWorkerPools and getKubeconfig answered it for an X-Auth-Resource-Group value that is no resource group ID. The
	// API's pattern of spec.resourceGroup.id keeps such a value out of every request CAPIBM sends.
	codeResourceGroupInvalid = "A0020"
	// codePoolNameExists is IBM's "worker pool name already exists" code on createWorkerPool (409).
	codePoolNameExists = "E0d39"
	// codeClusterMinimum is IBM's "below the cluster's minimum workers" code (400, observed on IBM Cloud).
	codeClusterMinimum = "E1437"
	// codeCARotationInProgress is IBM's "The cluster master cannot be updated while a CA rotation is in progress." code
	// on updateMaster (409, observed on IBM Cloud 2026-11-26).
	codeCARotationInProgress = "E27fd"
	// codeControlPlaneNotDeployed is IBM's "the master must be in the deployed state" code on updateMaster (400,
	// observed on IBM Cloud 2026-11-26 while IBM refreshed the control plane).
	codeControlPlaneNotDeployed = "Ef9cc"
	// codeControlPlaneUpdatePending is IBM's "The master could not be updated. Wait a few minutes and try again." code on
	// updateMaster while an update IBM accepted is pending (409, observed on IBM Cloud 2026-11-29).
	codeControlPlaneUpdatePending = "E0118"
)

// versionSkipRefusalCodes are the IBM error codes that specifically identify UpdateControlPlaneVersion's refusal to
// skip versions (ClassVersionSkipNotAllowed). It is the one place to add such a code, as a named constant in the block
// above, once one is observed on IBM Cloud. Until then it is empty and every UpdateControlPlaneVersion 403 is
// ClassPermissionDenied. IBM's description text is never a substitute for a code here. Read only: nothing assigns to it
// at run time.
var versionSkipRefusalCodes []string

// caRotationStepCodes are IBM's codes for a CA request that meets the rotation in another step than the request
// needs. Observed on IBM Cloud 2026-11-29 (eu-de, IKS cx2.2x4/1.36.5_1537), each a 400 after which nothing had changed:
//   - E4474 "Still in phase 1. Please wait for current CA Cert to complete before creating a new one.": createCA in
//     create_in_progress (also createCA sent again after a 201 that was lost);
//   - E0413 "Still in phase 3. ...": createCA in rotating;
//   - E1955 "You must reload/update/replace all workers and download new certificates locally in order to revoke old CA
//     Cert.": createCA in ready_for_rotation;
//   - E0ade "The new CA certificate for this cluster is still processing. Wait a few minutes and try again.":
//     rotateCACert in create_in_progress;
//   - Ed6a3 "A CA certificate rotation is already in progress.": rotateCACert in rotating (also rotateCACert sent again
//     after a 204 that was lost).
//
// None refuses the request's substance; each says to wait and read caCertRotationStatus again, so they are
// ClassCARotationInProgress, never the terminal ClassBadRequest their status would give. Read only.
var caRotationStepCodes = []string{"E4474", "E0413", "E1955", "E0ade", "Ed6a3"}

// autoscaledPoolForbidden is the description IBM documents for a 403 on a resize or removal of an autoscaled pool. It
// is the one row of Classify that matches description text, because a 403 on these operations has no code that tells
// it apart from a missing permission. IBM documents it for v1 operations only; not yet verified against IBM Cloud for
// the v2 operations CAPIBM calls.
const autoscaledPoolForbidden = "The request will not be permitted"

// ErrInvalidRequest marks a request that KubernetesService refused to send because an argument is missing or
// malformed. Nothing reached IBM; Classify maps it to ClassBadRequest. The wrapping error names the operation, the
// argument and the accepted form.
var ErrInvalidRequest = errors.New("kubernetesservice: invalid request, nothing was sent to IBM Cloud")

// ErrCredentialsRejected marks a request that was never sent because the IAM token service refused the
// authenticator's credentials (HTTP 400, 401 or 403 from IAM, for example for a deleted API key). Classify maps it to
// ClassUnauthorized, so the caller rebuilds that identity's authenticator.
var ErrCredentialsRejected = errors.New("kubernetesservice: the IAM token service rejected the credentials, nothing was sent to IBM Cloud Kubernetes Service")

// CredentialsRejectedError is an ErrCredentialsRejected that keeps the status the IAM token service answered, so that
// a caller can name IAM's answer in a condition message without parsing the error text. The status tells an operator
// which refusal it was (IAM answers 400 for a deleted or unknown API key), and it is not an answer of IBM Cloud
// Kubernetes Service, so it is never an APIError. errors.Is matches both ErrCredentialsRejected and Err.
type CredentialsRejectedError struct {
	// Operation is the KubernetesService method whose request was not sent.
	Operation Operation
	// IAMStatus is the HTTP status of the IAM token service's answer: 400, 401 or 403.
	IAMStatus int
	// Err is the authenticator's error; nil when there is none.
	Err error
}

// Error implements error. The message names the operation, IAM's status and the authenticator's error.
func (e *CredentialsRejectedError) Error() string {
	message := fmt.Sprintf("%v: %s: the IAM token service answered HTTP %d", ErrCredentialsRejected, e.Operation, e.IAMStatus)
	if e.Err != nil {
		message += ": " + e.Err.Error()
	}
	return message
}

// Unwrap returns ErrCredentialsRejected and the authenticator's error, so that errors.Is and errors.As see both: Classify
// matches the first, and a caller can still reach go-sdk-core's *core.AuthenticationError through the second.
func (e *CredentialsRejectedError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrCredentialsRejected}
	}
	return []error{ErrCredentialsRejected, e.Err}
}

// MinRateLimitBackoff is the shortest wait after a 429. IBM's 429 body and Retry-After are not yet verified against
// IBM Cloud (a 429 is never provoked on purpose); 30 s keeps a rate-limited controller well below IBM's 200 requests
// per 10 s per source IP. Fallback: change this value.
const MinRateLimitBackoff = 30 * time.Second

// maxRetryAfter caps the Retry-After CAPIBM honours, so that a malformed header cannot park a cluster for days.
const maxRetryAfter = time.Hour

// APIError is an IBM Cloud Kubernetes Service answer outside 2xx. It is built from go-sdk-core's DetailedResponse,
// because errors.As on core.HTTPProblem does not work with this SDK generation.
type APIError struct {
	// Operation is the KubernetesService method that received the answer.
	Operation Operation
	// StatusCode is the HTTP status code.
	StatusCode int
	// Code is IBM's error code from the JSON body, for example "E0007"; "" when the body has none.
	Code string
	// Description is IBM's error description; IBM free text for messages and events, never matched alone.
	Description string
	// IncidentID is IBM's incident ID from the body, else the X-Request-Id response header; quote it to IBM support.
	IncidentID string
	// RetryAfter is the Retry-After response header as a duration (0 when absent or unparseable, at most one hour).
	RetryAfter time.Duration
}

// Error implements error. The message names the operation, the status, IBM's code and description, and the incident.
func (e *APIError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "IBM Cloud Kubernetes Service %s failed with HTTP %d", e.Operation, e.StatusCode)
	if e.Code != "" {
		fmt.Fprintf(&b, " (code %s)", e.Code)
	}
	if e.Description != "" {
		fmt.Fprintf(&b, ": %s", e.Description)
	}
	if e.IncidentID != "" {
		fmt.Fprintf(&b, " [incident %s]", e.IncidentID)
	}
	return b.String()
}

// Classify returns what err, returned by the KubernetesService method op, means for a controller.
// IBM error codes are matched first, then the status code; IBM's description text is never matched on its own.
//
// Parameters:
//   - op is the operation that returned err; the same status means different things per operation.
//   - err is the error the operation returned; nil gives ClassNone.
func Classify(op Operation, err error) ErrorClass {
	if err == nil {
		return ClassNone
	}
	if errors.Is(err, ErrInvalidRequest) {
		return ClassBadRequest
	}
	if errors.Is(err, ErrCredentialsRejected) {
		return ClassUnauthorized
	}
	if errors.Is(err, ErrUpgradePathClusterNotFound) {
		return ClassNotFound
	}
	var graphQLErr *GraphQLError
	if errors.As(err, &graphQLErr) {
		return classifyGraphQL(graphQLErr)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		// No answer from IBM Cloud Kubernetes Service: a timeout, a connection error, a limiter wait that ended with
		// the context, the IAM token service being unavailable, or an answer this package could not decode.
		return ClassTransient
	}
	if class := classifyOperation(op, apiErr); class != ClassUnknown {
		return class
	}
	return classifyStatus(apiErr)
}

// classifyOperation applies the rows that only hold for one operation. It returns ClassUnknown when no such row
// matches. op is the operation, apiErr its answer.
func classifyOperation(op Operation, apiErr *APIError) ErrorClass {
	switch op {
	case OpCreateCA, OpRotateCACertificate:
		// A 404 is ClassNotFound like every 404 but A0022, whatever its code: G0004 for a cluster IBM does not know
		// (observed on IBM Cloud 2026-11-26), and A0006 for an existing cluster outside the account's default resource
		// group when the request lacked X-Auth-Resource-Group (observed on IBM Cloud 2026-11-27). The class does not tell
		// the two apart, so a caller does not read a 404 to a CA request as a missing cluster: its own GetCluster says
		// whether the cluster exists. CAPIBM sends createCA only for a cluster without a rotation or after
		// rotation_complete, but a createCA sent again after a lost 201, or a rotateCACert after a lost 204, meets the
		// rotation's next step: IBM's answers then (caRotationStepCodes, observed on IBM Cloud 2026-11-29) are rows of
		// classifyCARequest.
		return classifyCARequest(op, apiErr)
	case OpCreateCluster:
		return classifyCreateCluster(apiErr)
	case OpRemoveWorker:
		// The removal of one worker takes capacity away like a pool removal or a resize.
		return classifyPoolSizeChange(apiErr)
	case OpCreateWorkerPool:
		return classifyCreateWorkerPool(apiErr)
	case OpRemoveWorkerPool, OpResizeWorkerPool:
		return classifyPoolSizeChange(apiErr)
	case OpUpdateControlPlaneVersion:
		return classifyUpdateControlPlaneVersion(apiErr, versionSkipRefusalCodes)
	case OpSetOutboundTrafficProtection:
		return classifySetOutboundTrafficProtection(apiErr)
	case OpSetWorkerPoolOperatingSystem:
		return classifySetWorkerPoolOperatingSystem(apiErr)
	default:
		return ClassUnknown
	}
}

// classifyUpdateControlPlaneVersion applies the UpdateControlPlaneVersion rows to apiErr. The live swagger documents a
// 409 and a 403 for updateMaster only. The codes observed on IBM Cloud come first, whatever the status: E27fd (409, a
// CA rotation is in progress) and Ef9cc (400, the control plane is not deployed), 2026-11-26 and 2026-11-29, with which
// IBM took nothing, and E0118 (409, an update IBM accepted is pending), 2026-11-29. Any other 409 is matched by
// operation and status; the 403 only together with a version-skip code.
//
// Parameters:
//   - apiErr is UpdateControlPlaneVersion's answer.
//   - skipCodes are the IBM codes that identify a version-skip refusal. Classify passes versionSkipRefusalCodes; it is
//     a parameter so that the tests can show where such a code will map once one is observed, before any is known.
func classifyUpdateControlPlaneVersion(apiErr *APIError, skipCodes []string) ErrorClass {
	switch {
	case apiErr.Code == codeCARotationInProgress:
		// Before the 409 row: IBM answers E27fd with 409, and it does not mean "already requested".
		return ClassCARotationInProgress
	case apiErr.Code == codeControlPlaneNotDeployed:
		return ClassControlPlaneNotDeployed
	case apiErr.Code == codeControlPlaneUpdatePending, apiErr.StatusCode == http.StatusConflict:
		// E0118 is listed by its code so that the table states what was observed; IBM sent it with 409.
		return ClassVersionUpdateAlreadyRequested
	case apiErr.StatusCode == http.StatusForbidden && apiErr.Code != "" && slices.Contains(skipCodes, apiErr.Code):
		// Only a code tells IBM's skip refusal apart from a missing role. The empty-code guard keeps a 403
		// without a code out of this row even if "" were ever listed.
		return ClassVersionSkipNotAllowed
	default:
		// Every other 403 is left to classifyStatus, which makes it ClassPermissionDenied like a 403 on any other
		// operation. CAPIBM requests only a version that IBM's upgrade path lists for the cluster
		// (ListControlPlaneUpgrades), so IBM's documented skip refusal cannot be the cause, and a 403 is almost
		// certainly a missing Kubernetes Service IAM role.
		return ClassUnknown
	}
}

// classifySetOutboundTrafficProtection applies the SetOutboundTrafficProtection rows to apiErr: the answers that mean
// the cluster is busy, so that IBM took nothing and the change must wait, not be reported as refused. IBM's codes for
// a CA rotation step (E27fd) and for a control plane that is not deployed (Ef9cc) come first, whatever the status, as
// on UpdateControlPlaneVersion, where they were observed on IBM Cloud; any other 409 means a conflicting operation.
// Whether IBM answers this operation with any of them is not yet verified against IBM Cloud (its spec documents 202,
// 400, 401, 404 and 500); the rows keep such an answer from becoming a refusal held for an hour.
func classifySetOutboundTrafficProtection(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codeCARotationInProgress:
		return ClassCARotationInProgress
	case apiErr.Code == codeControlPlaneNotDeployed:
		return ClassControlPlaneNotDeployed
	case apiErr.StatusCode == http.StatusConflict:
		return ClassOperationInProgress
	default:
		return ClassUnknown
	}
}

// classifyPoolSizeChange applies the rows for operations that take workers away from a pool (removal and resize) to
// apiErr.
//
// The removal of one worker (OpRemoveWorker) shares them, so that such an answer is never taken for an invalid request,
// although IBM was observed on IBM Cloud to apply no cluster minimum to removeWorker at all (it removed a cluster's last
// worker); whether it refuses a removal from an autoscaled pool is not yet verified against IBM Cloud.
func classifyPoolSizeChange(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codeClusterMinimum:
		return ClassClusterMinimum
	case apiErr.StatusCode == http.StatusForbidden && strings.Contains(apiErr.Description, autoscaledPoolForbidden):
		return ClassAutoscaled
	default:
		return ClassUnknown
	}
}

// classifyCreateWorkerPool applies the CreateWorkerPool rows to apiErr. IBM's 409 "zone already exists in the worker
// pool" (a zone add that is already done) is not here: this package sends no zone add, because CreateWorkerPool
// creates every zone in one call. The row arrives with AddWorkerPoolZone in the interface and in the controller, with
// the support for adding and removing zones.
func classifyCreateWorkerPool(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codePoolNameExists:
		return ClassPoolNameExists
	case apiErr.StatusCode == http.StatusConflict:
		// Matched by operation and status, because the code of "create may already be in progress" was never observed.
		return ClassOperationInProgress
	default:
		return ClassUnknown
	}
}

// classifySetWorkerPoolOperatingSystem applies the SetWorkerPoolOperatingSystem rows to apiErr. The two codes IBM was
// observed on IBM Cloud 2026-11-26 to answer while the control plane is busy come first, whatever the status, because
// they say nothing about the request: Ef9cc (400, the control plane is not deployed, for example while IBM refreshes it
// in a CA rotation step) is ClassControlPlaneNotDeployed and E27fd (409, a CA rotation is in progress)
// ClassCARotationInProgress, so that such a 400 is never taken for a refusal of the operating system. Both were
// observed on updateMaster; that IBM answers them for setWorkerPoolOperatingSystem too is not yet verified against IBM
// Cloud (default: matched by code here as well, since an IBM code names one condition across its operations; fallback:
// should IBM answer another code, it is a 400, which the caller asks again an hour later). Then IBM's swagger documents
// the 403 as a pool whose operating system IBM does not change this way, matched by operation and status because no
// code of that refusal is known. Every other answer is left to classifyStatus: another 400 (for example an operating
// system IBM does not offer) is ClassBadRequest, a 404 (the pool is gone) ClassNotFound.
func classifySetWorkerPoolOperatingSystem(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codeControlPlaneNotDeployed:
		return ClassControlPlaneNotDeployed
	case apiErr.Code == codeCARotationInProgress:
		return ClassCARotationInProgress
	case apiErr.StatusCode == http.StatusForbidden:
		return ClassOperatingSystemChangeRefused
	default:
		return ClassUnknown
	}
}

// classifyCreateCluster applies the rows that only hold for CreateCluster to apiErr.
func classifyCreateCluster(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codeInfrastructureKeyNotCreatable:
		// Any status: IBM checks the infrastructure key before it validates the request (observed on IBM Cloud).
		return ClassInfrastructureKeyNotCreatable
	case apiErr.Code == codeClusterNameExists:
		return ClassClusterNameExists
	case apiErr.Code == codeSubnetNotFound, apiErr.Code == codeCOSInstanceRequired:
		// Both are 400s that created nothing (observed on IBM Cloud); listed by code so the table states what was observed.
		return ClassBadRequest
	case apiErr.StatusCode == http.StatusForbidden:
		// The live swagger documents createCluster's 403 as the stored infrastructure key lacking permissions.
		return ClassInfrastructureKeyDenied
	default:
		return ClassUnknown
	}
}

// classifyCARequest applies the CreateCA and RotateCACertificate rows to apiErr. On the rotate, code Effc1, whatever
// the status (IBM answered 400), is ClassWorkersNotReplaced, never the terminal ClassBadRequest a 400 would otherwise be.
// Then, on both, IBM's answers that the rotation is in another step than the request needs (caRotationStepCodes,
// observed on IBM Cloud 2026-11-29, each a 400 that changed nothing) are ClassCARotationInProgress, whatever the status:
// a request sent again after a lost answer meets them (createCA after its 201 gets E4474, rotateCACert after its 204
// gets Ed6a3), and they mean "wait and read caCertRotationStatus again", never a refusal for an hour.
// Then, on both, the answers that mean the cluster is busy, so that IBM took nothing and the request must wait rather
// than be reported as refused for an hour: IBM's codes for a control plane that is not deployed (Ef9cc, a 400) and for
// a CA rotation step in progress (E27fd, a 409) come first, whatever the status, as on UpdateControlPlaneVersion, where
// they were observed on IBM Cloud 2026-11-26, and on SetOutboundTrafficProtection and SetWorkerPoolOperatingSystem; any
// other 409 means a conflicting operation. They matter because CAPIBM now sends three kinds of day-2 requests to the
// same control plane (a control plane update, an outbound traffic protection change and a CA request), and IBM
// refreshes the control plane for some of them (masterState updating), during which a CA request can meet one of these
// answers although the cluster looked ready a moment before. Not yet verified against IBM Cloud: that IBM answers a CA
// request with these codes (default:
// matched by code, since an IBM code names one condition across its operations; fallback: any other answer goes to the
// status rows, where a 400 is a refusal that CAPIBM asks again an hour later). Every other answer is left to the status
// rows.
//
// Parameters:
//   - op is OpCreateCA or OpRotateCACertificate.
//   - apiErr is the operation's answer.
func classifyCARequest(op Operation, apiErr *APIError) ErrorClass {
	switch {
	case op == OpRotateCACertificate && apiErr.Code == codeWorkersNotReplaced:
		return ClassWorkersNotReplaced
	case apiErr.Code != "" && slices.Contains(caRotationStepCodes, apiErr.Code):
		return ClassCARotationInProgress
	case apiErr.Code == codeControlPlaneNotDeployed:
		return ClassControlPlaneNotDeployed
	case apiErr.Code == codeCARotationInProgress:
		return ClassCARotationInProgress
	case apiErr.StatusCode == http.StatusConflict:
		return ClassOperationInProgress
	default:
		return ClassUnknown
	}
}

// classifyStatus applies the rows that hold for every operation to apiErr: two codes of IBM's that mean the same on
// every operation, then the status codes.
//
// A0022 (codeResourceGroupNotFound, a 404) is ClassPermissionDenied, never ClassNotFound: IBM does not find the
// resource group of X-Auth-Resource-Group, or the credentials cannot see it, so the answer says nothing about the
// cluster or pool the request names, and no caller may count it toward "gone" (the pool, kubeconfig and delete paths
// read ClassNotFound so). Its cause is spec.resourceGroup.id or the credentials' access to that group, the two things
// a PermissionDenied message names. A0020 (codeResourceGroupInvalid, a 400) is ClassBadRequest, as its status gives;
// it is listed so that the table states what was observed. Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537
// cx2.2x4; codeResourceGroupNotFound and codeResourceGroupInvalid say which calls).
func classifyStatus(apiErr *APIError) ErrorClass {
	switch {
	case apiErr.Code == codeInternalError, apiErr.StatusCode >= http.StatusInternalServerError:
		return ClassTransient
	case apiErr.Code == codeResourceGroupNotFound:
		return ClassPermissionDenied
	case apiErr.Code == codeResourceGroupInvalid:
		return ClassBadRequest
	case apiErr.StatusCode == http.StatusNotFound:
		return ClassNotFound
	case apiErr.StatusCode == http.StatusBadRequest, apiErr.StatusCode == http.StatusUnprocessableEntity:
		return ClassBadRequest
	case apiErr.StatusCode == http.StatusUnauthorized:
		return ClassUnauthorized
	case apiErr.StatusCode == http.StatusForbidden:
		return ClassPermissionDenied
	case apiErr.StatusCode == http.StatusTooManyRequests:
		return ClassRateLimited
	default:
		return ClassUnknown
	}
}

// RateLimitBackoff returns how long to wait after err before the next request: the larger of the answer's
// Retry-After and MinRateLimitBackoff for an *APIError, MinRateLimitBackoff for any other error. err is the error a
// KubernetesService method returned.
func RateLimitBackoff(err error) time.Duration {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.RetryAfter > MinRateLimitBackoff {
		return apiErr.RetryAfter
	}
	return MinRateLimitBackoff
}

// invalidRequest returns the error of a request this package refuses to send.
//
// Parameters:
//   - op is the operation that refused.
//   - problem says what is wrong and what is accepted.
func invalidRequest(op Operation, problem string) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalidRequest, op, problem)
}

// requireResourceGroup refuses, before any request and before the limiter, a request that names a cluster when
// resourceGroupID is empty. IBM needs the cluster's resource group as X-Auth-Resource-Group on every request that names
// a cluster, by ID or by name, in the path, the query or the body. Confirmed by the IKS API team (2026-11-28): "Send
// resource group header for requests which require the clusterID". Without the header IBM answered createCA for an
// existing cluster outside the account's default resource group with 404 A0006 (observed on IBM Cloud 2026-11-27, IKS
// 1.36 in eu-de), an answer that reads like a deleted cluster; the refusal names the missing input instead. CAPIBM
// always knows the cluster's resource group (spec.resourceGroup.id, which the IBMCloudManagedCluster requires and which
// IBM never changes for a cluster), so an empty value is a caller's bug, never a choice: there is no fallback to the
// account's default resource group.
//
// Parameters:
//   - op is the operation, for the error.
//   - resourceGroupID is the value the caller passes for X-Auth-Resource-Group.
func requireResourceGroup(op Operation, resourceGroupID string) error {
	if resourceGroupID == "" {
		return invalidRequest(op, "the resource group ID is empty; pass spec.resourceGroup.id of the IBMCloudManagedCluster, "+
			"which CAPIBM sends as X-Auth-Resource-Group with every request that names a cluster, as IBM requires")
	}
	return nil
}

// callError turns the response and error of a failed SDK or compat call into the error the caller sees.
//
// Parameters:
//   - op is the operation.
//   - tracker tells whether the request passed the limiter and was sent.
//   - response is go-sdk-core's DetailedResponse (may be nil).
//   - err is the error go-sdk-core or net/http returned; not nil.
func callError(op Operation, tracker *callTracker, response *core.DetailedResponse, err error) error {
	if !tracker.sent.Load() {
		// Nothing reached IBM Cloud Kubernetes Service. A response here is the IAM token service's answer
		// (go-sdk-core v5.25.3 base_service.go:390-395), so its status says nothing about IKS.
		if response != nil && credentialsRejected(response.StatusCode) {
			return rejectedCredentialsError(op, response.StatusCode, err)
		}
		return fmt.Errorf("kubernetesservice: %s: the request was not sent: %w", op, err)
	}
	if response != nil && (response.StatusCode < 200 || response.StatusCode > 299) {
		return newAPIError(op, response)
	}
	return fmt.Errorf("kubernetesservice: %s: %w", op, err)
}

// rejectedCredentialsError is the error of a request the IAM token service refused to authorize. It is a
// *CredentialsRejectedError, so that a caller can name IAM's status without parsing the error text.
//
// Parameters:
//   - op is the operation.
//   - iamStatus is the IAM answer's status.
//   - err is the authenticator's error.
func rejectedCredentialsError(op Operation, iamStatus int, err error) error {
	return &CredentialsRejectedError{Operation: op, IAMStatus: iamStatus, Err: err}
}

// authenticationError is the error of a request whose authenticator failed before it was sent, for the compat path
// that calls the authenticator itself.
//
// Parameters:
//   - op is the operation.
//   - err is the authenticator's error; go-sdk-core's authenticators return *core.AuthenticationError with the IAM
//     answer when the token service answered.
func authenticationError(op Operation, err error) error {
	var authErr *core.AuthenticationError
	if errors.As(err, &authErr) && authErr.HTTPProblem != nil && authErr.Response != nil && credentialsRejected(authErr.Response.StatusCode) {
		return rejectedCredentialsError(op, authErr.Response.StatusCode, err)
	}
	return fmt.Errorf("kubernetesservice: %s: the request was not sent: authenticating: %w", op, err)
}

// credentialsRejected reports whether a status of the IAM token service means that it refused the credentials
// themselves, as opposed to being unavailable or rate limiting. statusCode is the IAM answer's status.
func credentialsRejected(statusCode int) bool {
	return statusCode == http.StatusBadRequest || statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden
}

// newAPIError builds the APIError of an IKS answer outside 2xx.
//
// Parameters:
//   - op is the operation that received the answer.
//   - response is the answer; go-sdk-core puts a JSON error body into Result as a map.
func newAPIError(op Operation, response *core.DetailedResponse) *APIError {
	apiErr := &APIError{Operation: op, StatusCode: response.StatusCode}
	if body, ok := response.GetResultAsMap(); ok {
		apiErr.Code = stringField(body, "code")
		apiErr.Description = stringField(body, "description")
		apiErr.IncidentID = stringField(body, "incidentID")
	}
	if apiErr.IncidentID == "" {
		// IBM sets X-Request-Id to the incident ID; it is the only reference when the body is empty or not JSON.
		apiErr.IncidentID = response.Headers.Get("X-Request-Id")
	}
	apiErr.RetryAfter = parseRetryAfter(response.Headers)
	return apiErr
}

// stringField returns body[key] without surrounding white space when it is a string, else "". body is a decoded
// JSON object.
func stringField(body map[string]any, key string) string {
	if value, ok := body[key].(string); ok {
		return strings.TrimSpace(value)
	}
	return ""
}

// parseRetryAfter returns the Retry-After of headers as a duration, or 0 when it is absent or unparseable. Both RFC
// 9110 forms are accepted: delay-seconds, and an HTTP date, which is measured against the response's own Date
// header so that no local clock is read. The result is capped at maxRetryAfter. headers are the response headers
// (may be nil).
func parseRetryAfter(headers http.Header) time.Duration {
	value := strings.TrimSpace(headers.Get("Retry-After"))
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		return time.Duration(seconds) * time.Second
	}
	retryAt, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	sentAt, err := http.ParseTime(headers.Get("Date"))
	if err != nil || !retryAt.After(sentAt) {
		return 0
	}
	return min(retryAt.Sub(sentAt), maxRetryAfter)
}
