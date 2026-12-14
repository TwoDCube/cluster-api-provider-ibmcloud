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
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"

	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/resourcecontroller"
)

// This file resolves spec.imageRegistry.cos, the Cloud Object Storage instance in which IBM keeps the cluster's internal
// image registry, to the CRN that createCluster carries (IBM refuses a ROKS create on VPC without one today, E7278). The
// reference names the instance by exactly one of its CRN, its GUID or its name; CAPIBM looks it up through the IBM Cloud
// Resource Controller with the Cluster's identity, checks that it is one active instance of the Cloud Object Storage
// service, and records it in status.cosInstance. It reads only: GetResourceInstance by GUID and ListResourceInstances by
// name. It runs only when CAPIBM is about to create the IBM cluster, because IBM attaches the instance only then, and
// whenever spec.imageRegistry is set, whatever the distribution: which distribution needs, accepts or ignores registry
// storage is IBM's offer, which CAPIBM does not check. A cluster that exists is never looked up again.

const (
	// cosListPageLimit is the page size of the name lookup.
	cosListPageLimit int64 = 100
	// cosMaxListPages stops a listing whose pages never end, instead of looping inside a reconcile. 50 pages are 5000
	// instances of one name in one resource group, far more than any account holds.
	cosMaxListPages = 50
	// cosShownMatches is how many CRNs the message of an ambiguous name lists; the count names the rest.
	cosShownMatches = 3

	// cosInstanceRole is what a 403 message asks for: the Resource Controller shows an instance to credentials with a
	// platform role on it, and registryCOSRole, the role that IBM documents for its registry on the instance (the IAM
	// page of the book), includes Viewer.
	cosInstanceRole = "the Viewer platform role (or higher) on the Cloud Object Storage instance, which " + registryCOSRole +
		" that IBM documents for its registry includes"

	// cosCRNSegments and the indexes below describe the CRN of an instance:
	// crn:v1:<cname>:<ctype>:<service-name>:<location>:<scope>:<service-instance>:<resource-type>:<resource>, with an
	// empty resource type and resource for the instance itself (observed on IBM Cloud: the Resource Controller answered
	// crn:v1:bluemix:public:cloud-object-storage:global:a/<account>:<guid>:: for the lanes' instances, the CRN equal to
	// the answer's id).
	cosCRNSegments         = 10
	cosCRNServiceSegment   = 4
	cosCRNInstanceSegment  = 7
	cosCRNServiceName      = "cloud-object-storage"
	cosCRNResourceTypeSlot = 8
)

// The fields of spec.imageRegistry.cos.reference, as the messages name them.
const (
	cosFieldCRN  = "spec.imageRegistry.cos.reference.crn"
	cosFieldID   = "spec.imageRegistry.cos.reference.id"
	cosFieldName = "spec.imageRegistry.cos.reference.name"
)

// resolveCOSInstance resolves spec.imageRegistry.cos for a create of the IBM cluster. Without spec.imageRegistry it
// returns "" and ok without any call: the control plane asks for no registry storage, and the request carries none
// (IBM refuses that for a ROKS cluster on VPC today, E7278, which createRefusedMessage explains). With it, for either
// distribution, it builds the Resource Controller client of the Cluster's identity, looks the reference up
// (lookUpCOSInstance) and returns the CRN of the instance found, after writing the instance into status.cosInstance;
// the caller persists it with the create intent. When the lookup fails, ok is false and the outcome says what happens
// next: the failure is in IBMClusterProvisioned (report), status.cosInstance is cleared when the reference does not
// resolve and kept when CAPIBM could not ask, and no create is sent.
//
// Parameters:
//   - ctx is the reconcile context; it carries the logger.
//   - clients are this reconcile's IBM clients; their identity is the one the lookup acts as.
func (s *ControlPlaneScope) resolveCOSInstance(ctx context.Context, clients *controlPlaneClients) (string, Outcome, bool) {
	cp := s.ControlPlane
	if !hasImageRegistry(cp) {
		return "", Outcome{}, true
	}
	rc, err := s.params.ClientBuilder.ResourceController(ctx, clients.identity)
	if err != nil {
		// The message never carries the error, so the condition stays the same while the failure repeats; the outcome
		// hands it to the controller log.
		return "", s.report(ctx, cpProblem{
			reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason,
			message: fmt.Sprintf("CAPIBM cannot build the Resource Controller client of %s, with which it looks up the Cloud "+
				"Object Storage instance of spec.imageRegistry.cos; the controller log names the cause", clients.identity.Description),
			outcome: Transient(fmt.Errorf("building the Resource Controller client of %s: %w", clients.identity.Description, err)),
		}), false
	}
	instance, problem := s.lookUpCOSInstance(ctx, rc, clients.identity)
	if problem != nil {
		if cosReferenceUnresolved(problem.reason) {
			cp.Status.COSInstance = controlplanev1.ResolvedCOSInstance{}
		}
		return "", s.report(ctx, *problem), false
	}
	cp.Status.COSInstance = instance
	return instance.CRN, Outcome{}, true
}

// cosReferenceUnresolved reports whether a lookup that failed with reason found that the reference does not name a
// usable instance (status.cosInstance is cleared then), as opposed to a call CAPIBM could not make or that IBM did not
// answer (status.cosInstance is kept). reason is the IBMClusterProvisioned reason of the failure.
func cosReferenceUnresolved(reason string) bool {
	return slices.Contains([]string{
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNameAmbiguousReason,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason,
		controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason,
	}, reason)
}

// lookUpCOSInstance finds the instance that spec.imageRegistry.cos names and checks that IBM can store the
// registry in it (checkCOSInstance). It returns the instance as status.cosInstance records it, or the problem to report.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - rc is the Resource Controller client of identity.
//   - identity is the Cluster's identity; messages name it by its Description.
func (s *ControlPlaneScope) lookUpCOSInstance(ctx context.Context, rc resourcecontroller.ResourceController,
	identity credentials.Identity) (controlplanev1.ResolvedCOSInstance, *cpProblem) {
	source := s.ControlPlane.Spec.ImageRegistry.COS
	reference := source.Reference
	// The CRD admits only type Reference with exactly one identifier (CEL), so the two checks below are reached only by
	// an object the API server did not validate, for example in a unit test.
	if source.Type != controlplanev1.SourceTypeReference {
		return controlplanev1.ResolvedCOSInstance{}, s.cosConfigProblem(fmt.Sprintf("spec.imageRegistry.cos.type of %s "+
			"is %q; the only type is %s (an existing Cloud Object Storage instance)", s.objectName(), source.Type,
			controlplanev1.SourceTypeReference))
	}
	set := 0
	for _, value := range []string{reference.CRN, reference.ID, reference.Name} {
		if value != "" {
			set++
		}
	}
	if set != 1 {
		return controlplanev1.ResolvedCOSInstance{}, s.cosConfigProblem(fmt.Sprintf("spec.imageRegistry.cos.reference of %s "+
			"sets %d of crn, id and name; set exactly one of them (IBM needs a standard Cloud Object Storage instance for the "+
			"registry, E7278)", s.objectName(), set))
	}

	var found *resourcecontrollerv2.ResourceInstance
	var problem *cpProblem
	var label string
	switch {
	case reference.CRN != "":
		label = fmt.Sprintf("Cloud Object Storage instance %s (%s)", reference.CRN, cosFieldCRN)
		found, problem = s.cosInstanceByCRN(ctx, rc, identity, reference.CRN, label)
	case reference.ID != "":
		label = fmt.Sprintf("Cloud Object Storage instance %s (%s)", reference.ID, cosFieldID)
		found, problem = s.cosInstanceByGUID(ctx, rc, identity, reference.ID, label, cosFieldID)
	default:
		found, problem = s.cosInstanceByName(ctx, rc, identity, reference.Name)
		if found != nil {
			// cosLabel: checkCOSInstance reports an answer without a CRN with this label, which must not read "instance  named".
			label = fmt.Sprintf("Cloud Object Storage instance %s named %s (%s)", cosLabel(ptr.Deref(found.CRN, "")), reference.Name, cosFieldName)
		}
	}
	if problem != nil {
		return controlplanev1.ResolvedCOSInstance{}, problem
	}
	if problem := s.checkCOSInstance(found, label); problem != nil {
		return controlplanev1.ResolvedCOSInstance{}, problem
	}
	return controlplanev1.ResolvedCOSInstance{
		CRN:  ptr.Deref(found.CRN, ""),
		ID:   ptr.Deref(found.GUID, ""),
		Name: ptr.Deref(found.Name, ""),
	}, nil
}

// cosInstanceByCRN reads the instance of a crn reference by the GUID in the CRN, the read the live harness ran against
// IBM Cloud, and then requires the CRN of IBM's answer to be the CRN of the reference, so that a CRN with a wrong
// account or service segment never resolves to the instance that happens to have its GUID. An answer without a CRN
// cannot be compared: it is the incomplete answer that the id and name paths retry (cosAnswerWithoutCRN), not a sign
// that the reference names another instance, so it is retried here too instead of being reported as not found.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - rc is the Resource Controller client.
//   - identity is the Cluster's identity.
//   - crn is spec.imageRegistry.cos.reference.crn.
//   - label names the reference in messages.
func (s *ControlPlaneScope) cosInstanceByCRN(ctx context.Context, rc resourcecontroller.ResourceController, identity credentials.Identity,
	crn, label string) (*resourcecontrollerv2.ResourceInstance, *cpProblem) {
	guid, err := cosInstanceGUIDFromCRN(crn)
	if err != nil {
		return nil, s.cosConfigProblem(fmt.Sprintf("%s of %s: %v", cosFieldCRN, s.objectName(), err))
	}
	found, problem := s.cosInstanceByGUID(ctx, rc, identity, guid, label, cosFieldCRN)
	if problem != nil {
		return nil, problem
	}
	got := ptr.Deref(found.CRN, "")
	if got == "" {
		return nil, cosAnswerWithoutCRN(label)
	}
	if got != crn {
		return nil, s.cosNotFound(fmt.Sprintf("no Cloud Object Storage instance has the CRN %s (%s of %s): the instance with "+
			"its GUID %s has the CRN %s; correct the CRN in a new control plane (imageRegistry is immutable)", crn, cosFieldCRN,
			s.objectName(), guid, got))
	}
	return found, nil
}

// cosInstanceByGUID reads one instance by its GUID. A 404 is COSInstanceNotFound; any other failure is reported by
// cosCallProblem. Observed on IBM Cloud 2026-11-29 (eu-de, Cloud Object Storage, Resource Controller v2): an unknown
// well-formed GUID, an unknown instance CRN and a value that is no GUID at all were each answered 404 with error_code
// RC-DatabaseErrorResponse, never 400 or 403; a deleted instance is no 404: IBM answers 200 with state
// pending_reclamation, and with state removed once IBM reclaimed it, which checkCOSInstance reports.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - rc is the Resource Controller client.
//   - identity is the Cluster's identity.
//   - guid is the instance GUID.
//   - label names the reference in messages.
//   - field is the reference field that gave the GUID, for the not-found message.
func (s *ControlPlaneScope) cosInstanceByGUID(ctx context.Context, rc resourcecontroller.ResourceController, identity credentials.Identity,
	guid, label, field string) (*resourcecontrollerv2.ResourceInstance, *cpProblem) {
	action := fmt.Sprintf("getting %s", label)
	found, response, err := rc.GetResourceInstance(&resourcecontrollerv2.GetResourceInstanceOptions{ID: core.StringPtr(guid)})
	if err != nil || found == nil {
		return nil, s.cosCallProblem(ctx, identity, action, response, err, s.cosNotFound(fmt.Sprintf("no Cloud Object Storage "+
			"instance with the GUID %s exists, or %s cannot see it (%s of %s); check the instance (ibmcloud resource "+
			"service-instances --service-name %s), grant the credentials %s, or create a new control plane with the right "+
			"reference (imageRegistry is immutable)", guid, identity.Description, field, s.objectName(), cosCRNServiceName, cosInstanceRole)))
	}
	return found, nil
}

// cosInstanceByName lists the Cloud Object Storage instances named name in the IBM cluster's resource group, every
// page, and returns the only one. Without a state filter the Resource Controller lists active and provisioning
// instances only (its API documentation for ListResourceInstances), so a name that only inactive or removed instances
// have reads as not found, which the message says. Observed on IBM Cloud 2026-11-29 (eu-de, Cloud Object Storage
// standard plan): such a listing also returned an instance in state pre_provisioning, for the seconds its create call
// was in flight, and never one pending_reclamation or removed; a pre_provisioning match is waited for
// (checkCOSInstance). The filters are applied again to IBM's answer, so that an answer
// that ignored one cannot resolve the name to an instance of another service or resource group. IBM keeps instance
// names unique neither in an account nor in a resource group, so more than one match is COSInstanceNameAmbiguous.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - rc is the Resource Controller client.
//   - identity is the Cluster's identity.
//   - name is spec.imageRegistry.cos.reference.name.
func (s *ControlPlaneScope) cosInstanceByName(ctx context.Context, rc resourcecontroller.ResourceController, identity credentials.Identity,
	name string) (*resourcecontrollerv2.ResourceInstance, *cpProblem) {
	resourceGroupID := s.InfraCluster.Spec.ResourceGroup.ID
	action := fmt.Sprintf("listing the Cloud Object Storage instances named %s in resource group %s", name, resourceGroupID)
	options := &resourcecontrollerv2.ListResourceInstancesOptions{
		Name:            core.StringPtr(name),
		ResourceGroupID: core.StringPtr(resourceGroupID),
		ResourceID:      core.StringPtr(COSServiceID),
		Limit:           ptr.To(cosListPageLimit),
	}
	var matches []resourcecontrollerv2.ResourceInstance
	for page := 0; ; page++ {
		if page == cosMaxListPages {
			return nil, &cpProblem{
				reason:    controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason,
				message:   fmt.Sprintf("IBM Cloud returned more than %d pages while %s; CAPIBM retries", cosMaxListPages, action),
				outcome:   Transient(fmt.Errorf("%s: no last page after %d pages", action, cosMaxListPages)),
				transient: true,
			}
		}
		list, response, err := rc.ListResourceInstances(options)
		if err != nil || list == nil {
			return nil, s.cosCallProblem(ctx, identity, action, response, err, nil)
		}
		for _, candidate := range list.Resources {
			if ptr.Deref(candidate.Name, "") == name && ptr.Deref(candidate.ResourceID, "") == COSServiceID &&
				ptr.Deref(candidate.ResourceGroupID, "") == resourceGroupID {
				matches = append(matches, candidate)
			}
		}
		next, err := list.GetNextStart()
		if err != nil {
			// IBM answered, so cosCallProblem's "could not reach IBM Cloud" would mislead; the outcome's error, which the
			// controller logs, carries the SDK's parse error with the next_url.
			return nil, &cpProblem{
				reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason,
				message: fmt.Sprintf("IBM Cloud answered with a link to the next page (next_url) that CAPIBM cannot read while %s; "+
					"CAPIBM retries", action),
				outcome:   Transient(fmt.Errorf("%s: reading the next page link of IBM's answer: %w", action, err)),
				transient: true,
			}
		}
		if next == nil {
			break
		}
		options.Start = next
	}
	switch len(matches) {
	case 0:
		return nil, s.cosNotFound(fmt.Sprintf("no active or provisioning Cloud Object Storage instance named %s exists in resource "+
			"group %s, the resource group of the IBM cluster, or %s cannot see one (%s of %s); create or rename the instance, "+
			"grant the credentials %s, or reference an instance of another resource group by crn or id in a new control plane "+
			"(imageRegistry is immutable)", name, resourceGroupID, identity.Description, cosFieldName, s.objectName(), cosInstanceRole))
	case 1:
		return &matches[0], nil
	default:
		crns := make([]string, 0, len(matches))
		for _, match := range matches {
			crns = append(crns, cosLabel(ptr.Deref(match.CRN, "")))
		}
		slices.Sort(crns)
		shown := crns[:min(len(crns), cosShownMatches)]
		more := ""
		if len(crns) > cosShownMatches {
			more = fmt.Sprintf(" and %d more", len(crns)-cosShownMatches)
		}
		reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNameAmbiguousReason
		message := fmt.Sprintf("%d Cloud Object Storage instances of resource group %s are named %s (%s of %s): %s%s; IBM does not "+
			"keep instance names unique, so CAPIBM picks none: rename or delete all but one, or reference one by crn or id in a "+
			"new control plane (imageRegistry is immutable)", len(matches), resourceGroupID, name, cosFieldName, s.objectName(),
			strings.Join(shown, ", "), more)
		return nil, &cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)}
	}
}

// checkCOSInstance checks that IBM can store the registry in the instance found: it is an instance of the Cloud Object
// Storage service (COSServiceID), IBM reports its CRN, and it is active. An instance that is still being provisioned
// (COSInstanceTransitionalStates) is waited for at the provisioning poll; any other state needs a human, and the
// message says what the human can do with it (cosInactiveRemedy).
//
// Parameters:
//   - found is the instance the reference resolved to.
//   - label names it in messages.
func (s *ControlPlaneScope) checkCOSInstance(found *resourcecontrollerv2.ResourceInstance, label string) *cpProblem {
	if service := ptr.Deref(found.ResourceID, ""); service != COSServiceID {
		reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceWrongServiceReason
		message := fmt.Sprintf("%s of %s is an instance of %s, not of Cloud Object Storage; IBM stores the registry only in a "+
			"standard Cloud Object Storage instance: reference one in a new control plane (imageRegistry is immutable)", label,
			s.objectName(), cosServiceOf(found))
		return &cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)}
	}
	if ptr.Deref(found.CRN, "") == "" {
		return cosAnswerWithoutCRN(label)
	}
	state := ptr.Deref(found.State, "")
	if state == cosInstanceActiveState {
		return nil
	}
	reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotActiveReason
	if slices.Contains(COSInstanceTransitionalStates(), state) {
		return &cpProblem{reason: reason,
			message: fmt.Sprintf("%s is %s; CAPIBM creates the cluster once it is active, and checks every minute", label, state),
			outcome: NotDone(IntervalClusterProvisioning, reason)}
	}
	message := fmt.Sprintf("%s is %s, not active; IBM stores the registry only in an active instance: %s", label, cosLabel(state),
		cosInactiveRemedy(state))
	return &cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)}
}

// cosInactiveRemedy says what the owner can do about an instance in an inactive state, to end checkCOSInstance's
// message. A deleted instance waits for IBM's reclamation in state pending_reclamation and can be restored until then;
// once IBM reclaimed it, it is removed and nothing restores it (cosInstanceRemovedState). Every other state may be
// restored or reactivated. It is pure.
//
// Parameters:
//   - state is the instance's Resource Controller state.
func cosInactiveRemedy(state string) string {
	const another = "reference another one in a new control plane (imageRegistry is immutable)"
	switch state {
	case cosInstancePendingReclamationState:
		return "it was deleted and IBM has not reclaimed it yet, so restore it with ibmcloud resource reclamation-restore, or " +
			another
	case cosInstanceRemovedState:
		return "it was deleted and IBM has reclaimed it, so it cannot be restored; " + another
	default:
		return "restore or reactivate it, or " + another
	}
}

// cosAnswerWithoutCRN is the problem of an instance that IBM reported without its CRN. Every instance has a CRN (the
// Resource Controller's id is the CRN); an answer without it is not one CAPIBM can send or compare with a crn
// reference, and a retry may get a complete one, so it is an IBMAPIError retried with backoff and status.cosInstance is
// kept. All three identifiers report it alike.
//
// Parameters:
//   - label names the reference, or for a name the instance found, in the message.
func cosAnswerWithoutCRN(label string) *cpProblem {
	return &cpProblem{
		reason:    controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason,
		message:   fmt.Sprintf("IBM Cloud reported %s without its CRN, which the create request needs; CAPIBM retries", label),
		outcome:   Transient(fmt.Errorf("the Resource Controller answered %s without a CRN", label)),
		transient: true,
	}
}

// cosNotFound is the COSInstanceNotFound problem with message: Terminal, so that CAPIBM checks again every 15 minutes
// (an instance created or renamed later is found then) without a hot loop.
func (s *ControlPlaneScope) cosNotFound(message string) *cpProblem {
	reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCOSInstanceNotFoundReason
	return &cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)}
}

// cosConfigProblem is the InvalidConfiguration problem of a reference that the CRD would have refused. message says
// what to fix.
func (s *ControlPlaneScope) cosConfigProblem(message string) *cpProblem {
	reason := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedInvalidConfigurationReason
	return &cpProblem{reason: reason, message: message, outcome: Terminal(reason, message)}
}

// cosCallProblem turns a failed Resource Controller call into the problem to report, as ClusterScope.callProblem does
// for the VPC and Resource Manager calls, with the reasons of the control plane: a call that the IAM token service
// refused to authorize (errIAMRejectedCredentials) or that IBM answered with 401 is PermissionDenied and invalidates
// only this identity's authenticator, retried at the steady interval; a 404 is notFound when the call has one; a 403 is
// PermissionDenied, checked again every 15 minutes; a 429 is rate limited; anything else is an IBMAPIError that is
// retried with backoff. Messages carry the HTTP status but no IBM free text and no request ID, so a repeated failure
// writes nothing new; a failure that is not retried with its error has IBM's whole answer logged instead.
//
// Parameters:
//   - ctx carries the reconcile's logger.
//   - identity is the identity of the call.
//   - action says what the call did, for example "getting Cloud Object Storage instance ...".
//   - response is the SDK's DetailedResponse (may be nil).
//   - err is the SDK's error (may be nil when the SDK returned no result).
//   - notFound is the problem of an HTTP 404; nil when a 404 has no specific meaning for the call.
func (s *ControlPlaneScope) cosCallProblem(ctx context.Context, identity credentials.Identity, action string,
	response *core.DetailedResponse, err error, notFound *cpProblem) *cpProblem {
	status := 0
	if response != nil {
		status = response.StatusCode
	}
	if err == nil {
		err = fmt.Errorf("IBM Cloud answered HTTP %d without a result", status)
	}
	apiError := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMAPIErrorReason
	denied := controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedPermissionDeniedReason
	var problem *cpProblem
	switch {
	case errors.Is(err, errIAMRejectedCredentials):
		s.params.ClientBuilder.InvalidateAuthenticator(identity.Key)
		problem = &cpProblem{reason: denied,
			message: fmt.Sprintf("The IAM token service of IBM Cloud rejected the credentials of %s while %s, so the request was "+
				"not sent; CAPIBM rebuilds its authenticator and retries in about 5 minutes; check that the API key of %s is "+
				"valid and not deleted", identity.Description, action, identity.Description),
			outcome: NotDone(IntervalSteadyState, denied)}
	case status == http.StatusNotFound && notFound != nil:
		problem = notFound
	case status == http.StatusUnauthorized:
		s.params.ClientBuilder.InvalidateAuthenticator(identity.Key)
		problem = &cpProblem{reason: denied,
			message: fmt.Sprintf("IBM Cloud rejected the credentials of %s with HTTP 401 while %s; CAPIBM rebuilds its "+
				"authenticator and retries in about 5 minutes; check that the API key of %s is valid and not deleted",
				identity.Description, action, identity.Description),
			outcome: NotDone(IntervalSteadyState, denied)}
	case status == http.StatusForbidden:
		message := fmt.Sprintf("IBM Cloud refused %s with HTTP 403: the credentials of %s need %s; %s", action,
			identity.Description, cosInstanceRole, cpIAMPageHint)
		problem = &cpProblem{reason: denied, message: message, outcome: Terminal(denied, message)}
	case status == http.StatusTooManyRequests:
		return &cpProblem{reason: apiError,
			message:   fmt.Sprintf("IBM Cloud rate limited CAPIBM (HTTP 429) while %s; CAPIBM retries", action),
			outcome:   RateLimited(0),
			transient: true}
	case status != 0:
		return &cpProblem{reason: apiError,
			message:   fmt.Sprintf("IBM Cloud answered HTTP %d while %s; CAPIBM retries", status, action),
			outcome:   Transient(fmt.Errorf("%s: HTTP %d: %w", action, status, err)),
			transient: true}
	default:
		return &cpProblem{reason: apiError,
			message:   fmt.Sprintf("CAPIBM could not reach IBM Cloud while %s; it retries, and the controller log names the cause", action),
			outcome:   Transient(fmt.Errorf("%s: %w", action, err)),
			transient: true}
	}
	ctrl.LoggerFrom(ctx).Info("IBM Cloud did not complete a call", "call", action, "error", err.Error())
	return problem
}

// cosInstanceGUIDFromCRN returns the GUID of the instance an instance CRN names: its service-instance segment. It
// refuses what the CRD's rule for spec.imageRegistry.cos.reference.crn refuses, so that an object the API
// server did not validate cannot send another resource's GUID: anything but ten segments starting with crn, a service
// other than cloud-object-storage, an empty instance, and a resource type or resource (a bucket CRN).
//
// Parameters:
//   - crn is the CRN of the reference.
func cosInstanceGUIDFromCRN(crn string) (string, error) {
	segments := strings.Split(crn, ":")
	if len(segments) != cosCRNSegments || segments[0] != "crn" || segments[cosCRNServiceSegment] != cosCRNServiceName ||
		segments[cosCRNInstanceSegment] == "" || segments[cosCRNResourceTypeSlot] != "" || segments[cosCRNSegments-1] != "" {
		return "", fmt.Errorf("%q is not the CRN of a Cloud Object Storage instance, which has the form "+
			"crn:v1:<cname>:<ctype>:%s:<location>:a/<account ID>:<instance GUID>:: with an empty resource type and resource",
			crn, cosCRNServiceName)
	}
	return segments[cosCRNInstanceSegment], nil
}

// cosServiceOf names the service of an instance for the wrong-service message: the service segment of its CRN, or its
// resource_id when IBM sent no usable CRN.
//
// Parameters:
//   - found is the instance.
func cosServiceOf(found *resourcecontrollerv2.ResourceInstance) string {
	segments := strings.Split(ptr.Deref(found.CRN, ""), ":")
	if len(segments) == cosCRNSegments && segments[cosCRNServiceSegment] != "" {
		return "service " + segments[cosCRNServiceSegment]
	}
	return "the service with resource ID " + cosLabel(ptr.Deref(found.ResourceID, ""))
}

// cosLabel returns value, or "(none)" when IBM sent no value, so that a message never reads "is ,".
//
// Parameters:
//   - value is the value IBM reported.
func cosLabel(value string) string {
	if value == "" {
		return "(none)"
	}
	return value
}
