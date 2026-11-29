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

// The upgrade path of a cluster's control plane: the versions IBM lets one cluster's control plane move to. It is the
// only source of "the next version" CAPIBM uses for a control plane update, for both distributions, because IBM's
// versions no longer form a line: from OpenShift 4.22 a control plane can move to 4.23 or to 5.0, and only IBM knows
// which versions a given cluster can reach. IBM's list of offered versions (ListVersions, /v1/versions) says what a NEW
// cluster can be created with, not where an existing control plane can go. Confirmed by the IKS API team (2026-11-23):
// "Everything should use that endpoint for determining the next version".
//
// IBM serves it through its GraphQL API only; the REST API has no such operation. This file builds the request IBM's
// own CLI sends and maps IBM's answer to ControlPlaneUpgrades.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/IBM/go-sdk-core/v5/core"
)

// UpgradePathGraphQLPath is the path of IBM's GraphQL API that answers the upgrade path, relative to the host of the
// service URL (IBM serves its GraphQL API on the host of the REST API, https://containers.cloud.ibm.com, but outside
// its /global base path).
//
// PATH(/unsafe/graphql -> /graphql): IBM serves the field CAPIBM asks for (KubernetesCluster.controlPlane.
// possibleUpgrades) under /unsafe until IBM's API review of it is done. Confirmed by the IKS API team (2026-11-28):
// "/unsafe" only means that the endpoint has not been through IBM's API review yet; it is the endpoint IBM supports,
// and the path drops /unsafe once the review is done ("Call unsafe for now. We will later change it to path without
// unsafe."), with the same query and answer (Confirmed by the IKS API team, 2026-11-23: "Assume it will be the same
// without the unsafe part"). Switch this constant to "/graphql" when IBM announces the reviewed path, and keep the
// query: callers and the answer's decoding do not change. IBM's published GraphQL reference documents the stable
// /graphql schema, which does not have controlPlane yet (https://cloud.ibm.com/docs/containers?topic=containers-cs-graphql-api,
// read 2026-11-28).
const UpgradePathGraphQLPath = "/unsafe/graphql"

// controlPlaneUpgradesQuery is the GraphQL query of the upgrade path, byte for byte the one IBM's CLI sends for
// `ibmcloud ks experimental cluster master update-versions` (container-service plugin 1.0.905,
// ArmadaGraphqlEndpoint.GetClusterMasterPossibleUpgrades, read from the plugin's strings; the plugin was never run).
// Sending IBM's own query keeps CAPIBM's request one that IBM already serves and reviews. Its $id is the cluster ID:
// observed on IBM Cloud 2026-11-28 (eu-de), IBM answered the query for an IKS cluster's ID, and the schema's
// KubernetesCluster.id is "The cluster's unique identifier". The one query serves both products: an OpenShift (ROKS)
// cluster is a KubernetesCluster in IBM's GraphQL schema too, so its node matches the fragment "... on
// KubernetesCluster" (Confirmed by the IKS API team, 2026-11-28: "In the API, openshift is a KubernetesCluster as
// well"), as IBM's CLI, which sends the same query for both products, assumes. Observed on IBM Cloud 2026-11-29 (eu-de,
// ROKS 4.21.35_1537_openshift, bx2.4x16): IBM answered the query for a ROKS cluster with its controlPlane, so the
// fragment matched. A node that the fragment does not match would still come back without controlPlane, which
// decodeControlPlaneUpgrades turns into an error rather than an empty list, so that no answer CAPIBM cannot read is
// ever taken for "nothing listed".
const controlPlaneUpgradesQuery = "query($id: ID!) {\n" +
	"\tnode(id: $id) {\n" +
	"\t\t... on KubernetesCluster {\n" +
	"\t\t\tcontrolPlane {\n" +
	"\t\t\t\tpossibleUpgrades {\n" +
	"\t\t\t\t\tmajor\n" +
	"\t\t\t\t\tminor\n" +
	"\t\t\t\t\tpatch\n" +
	"\t\t\t\t\tbuild\n" +
	"\t\t\t\t\tflavor\n" +
	"\t\t\t\t}\n" +
	"\t\t\t}\n" +
	"\t\t}\n" +
	"\t}\n" +
	"}\n"

// maxControlPlaneUpgradeNumber bounds every number of a listed version. It is ibmversion's bound (nine digits), so that
// every listed version can be compared and named as an IBM version without overflow.
const maxControlPlaneUpgradeNumber = 999_999_999

// ControlPlaneUpgrades is the upgrade path IBM lists for one cluster's control plane (ListControlPlaneUpgrades).
type ControlPlaneUpgrades struct {
	// Versions are the versions IBM lists for the control plane to be updated to, in IBM's order; empty when IBM lists
	// none, which is what IBM answers for a control plane on the newest minor with no newer patch (observed on IBM
	// Cloud 2026-11-28, eu-de: an IKS control plane on 1.37.1_1517 while IBM offered 1.37.1 as its newest version;
	// again on 2026-11-29).
	// Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4; ROKS 4.21.35_1537_openshift bx2.4x16): a control
	// plane one minor below the newest lists exactly one entry, the next minor at IBM's newest patch of it (1.37.1_1517;
	// 4.22.16_1526 with flavor "openshift"); IBM lists control plane versions only, never the version the control plane
	// runs or the versions its workers run (1.36.5_1540, 4.21.40_1540_openshift); and a CA rotation in progress does not
	// change the list (IBM still listed 1.37.1 during create_in_progress, although it refuses minor updates then), so
	// the control plane controller holds a minor during a rotation on its own. A newer patch of the own minor (Confirmed
	// by the IKS API team, 2026-11-28: "possibleUpgrades lists newer patch of own minor") was not observed: every
	// control plane CAPIBM can create runs IBM's newest patch of its minor.
	Versions []ControlPlaneUpgradeVersion
}

// ControlPlaneUpgradeVersion is one version of IBM's upgrade path (GraphQL type KubernetesControlPlaneVersion, "A
// specific version of a Kubernetes control plane", from IBM's schema, read through introspection on 2026-11-28). The
// numbers are passed on as IBM sends them; this package does not know the cluster's product. For an OpenShift (ROKS)
// control plane IBM sends OpenShift's own numbers, as in every other IBM answer about it (masterKubeVersion,
// targetVersion, /v2/getVersions): observed on IBM Cloud 2026-11-29 (eu-de, ROKS 4.21.35_1537_openshift, bx2.4x16), IBM
// listed {major 4, minor 22, patch 16, build 1526, flavor "openshift"}. The control plane controller still refuses a
// path whose numbers belong to the other product (a 1.x entry for an OpenShift control plane, or another major than 1
// for a Kubernetes one) as an answer it cannot read, which it reports, and requests nothing from it: a guard, never
// observed. Builds are not ordered across minors: in the same answer the listed 4.22 build (1526) was lower than the
// running 4.21 control plane's (1537), so nothing compares the builds of two minors.
type ControlPlaneUpgradeVersion struct {
	// Major is the major version ("The major version number", Int!).
	Major int
	// Minor is the minor version ("The minor version number", Int!).
	Minor int
	// Patch is the patch version ("The patch version number", Int!).
	Patch int
	// Build is IBM's build number, the part after the underscore of an IBM version such as 1.37.1_1517 ("The build
	// number", Int!).
	Build int
	// Flavor is IBM's "optional flavor string distinguishing variant builds" (String, nullable); "" when IBM sends
	// null or nothing. Observed on IBM Cloud 2026-11-29 (eu-de): null on every entry for IKS control planes (1.36.5_1537,
	// cx2.2x4), "openshift" for a ROKS one (4.21.35_1537_openshift, bx2.4x16), the suffix of IBM's OpenShift version
	// strings. CAPIBM decides nothing on it: the control plane's distribution, not the flavor, selects OpenShift.
	Flavor string
}

// String returns v in IBM's version form X.Y.Z_BUILD, for example "1.37.1_1517", plus " (<flavor>)" when IBM sent a
// flavor. It is for logs and errors; the controllers build the form they store from the numbers.
func (v ControlPlaneUpgradeVersion) String() string {
	text := fmt.Sprintf("%d.%d.%d_%d", v.Major, v.Minor, v.Patch, v.Build)
	if v.Flavor != "" {
		text += " (" + v.Flavor + ")"
	}
	return text
}

// ErrUpgradePathClusterNotFound marks an upgrade path answer without the cluster: IBM's GraphQL API answers HTTP 200
// with {"data": {"node": null}} for an ID it does not know (observed on IBM Cloud 2026-11-28, eu-de), where the REST
// API answers 404, with and without X-Auth-Resource-Group (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537
// cx2.2x4). The resource group is never the cause: IBM's GraphQL API does not read the header. Observed on IBM Cloud
// 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): with a well-formed ID of no resource group, with a value that is no
// resource group ID at all, and without the header, IBM answered an existing cluster's upgrade path exactly as with the
// cluster's own group. Not yet verified against IBM Cloud: whether IBM also answers a null node for a cluster the
// credentials cannot see (default: yes, so the error names that cause too). An answer without an Authorization header
// carries a null node next to its error (E4548), so decodeControlPlaneUpgrades reads the errors first and such an
// answer is a *GraphQLError, never this one. Classify maps it to ClassNotFound.
var ErrUpgradePathClusterNotFound = errors.New("kubernetesservice: IBM's GraphQL API returned no cluster for the ID")

// UpgradePathError is every error ListControlPlaneUpgrades returns for a request it sent, or tried to send, to IBM's
// GraphQL API: the error and the URL of the request. The URL is the service URL's host with UpgradePathGraphQLPath
// (graphQLURL), so it follows the configured service URL, public or private (graphQLURL says why), and a failure says
// where CAPIBM asked: an operator who configured a service URL, or a proxy in front of IBM's, sees which host refused
// or could not be reached, instead of a 404 or a timeout that reads like any other. Unwrap gives the error, so
// Classify, errors.Is and errors.As (APIError, GraphQLError,
// ErrUpgradePathClusterNotFound, ErrCredentialsRejected) see through it. A request refused before the URL is known (an
// empty cluster ID or resource group, or a service URL without a host) is an ErrInvalidRequest without it.
type UpgradePathError struct {
	// URL is the URL of the request, for example https://containers.cloud.ibm.com/unsafe/graphql.
	URL string
	// Err is the error of the request.
	Err error
}

// Error implements error: Err's text and the URL.
func (e *UpgradePathError) Error() string {
	return fmt.Sprintf("%v (IBM's GraphQL API at %s)", e.Err, e.URL)
}

// Unwrap returns Err.
func (e *UpgradePathError) Unwrap() error {
	return e.Err
}

// GraphQLError is an answer of IBM's GraphQL API that carries GraphQL errors in a successful HTTP answer (2xx): IBM
// executed the request but could not answer the query, for example because of a field it no longer has. An answer
// outside 2xx is an *APIError instead, whatever its body. Classify classifies it by Code.
type GraphQLError struct {
	// Operation is the KubernetesService method that received the answer.
	Operation Operation
	// StatusCode is the HTTP status of the answer.
	StatusCode int
	// Code is extensions.code of the first error that has one, for example "GRAPHQL_VALIDATION_FAILED"; "" when none
	// has. A GraphQL server's machine-readable error code: in a 2xx answer IBM sends codes of its own, for example
	// "E1f3f" for a token IBM does not accept (graphQLErrorClasses lists the ones observed on IBM Cloud).
	Code string
	// Message is the first error's message: IBM free text for logs and events, never matched.
	Message string
	// Count is the number of errors in the answer.
	Count int
	// IncidentID is the X-Request-Id header of the answer, the reference IBM support asks for (IBM's GraphQL API sent
	// it on every answer observed on IBM Cloud 2026-11-28).
	IncidentID string
}

// Error implements error. The message names the operation, the status, the code, the first message and the count.
func (e *GraphQLError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "IBM Cloud Kubernetes Service %s: IBM's GraphQL API answered HTTP %d with %d error(s)", e.Operation,
		e.StatusCode, e.Count)
	if e.Code != "" {
		fmt.Fprintf(&b, " (code %s)", e.Code)
	}
	if e.Message != "" {
		fmt.Fprintf(&b, ": %s", e.Message)
	}
	if e.IncidentID != "" {
		fmt.Fprintf(&b, " [incident %s]", e.IncidentID)
	}
	return b.String()
}

// graphQLRequest is the body of a GraphQL request.
type graphQLRequest struct {
	// Query is the GraphQL document.
	Query string `json:"query"`
	// Variables are the query's variables.
	Variables map[string]string `json:"variables"`
}

// graphQLErrorBody is one entry of a GraphQL answer's errors list (the GraphQL specification's response format).
type graphQLErrorBody struct {
	// Message is the error's text.
	Message string `json:"message"`
	// Extensions holds the server's additions; code is the one CAPIBM reads.
	Extensions struct {
		Code string `json:"code"`
	} `json:"extensions"`
}

// controlPlaneUpgradesData is the data member of the answer to controlPlaneUpgradesQuery. Every level is a pointer, so
// that a null or a missing member is told apart from an empty one: each means another IBM answer
// (decodeControlPlaneUpgrades).
type controlPlaneUpgradesData struct {
	Node *struct {
		ControlPlane *struct {
			PossibleUpgrades *[]*controlPlaneUpgradeVersionBody `json:"possibleUpgrades"`
		} `json:"controlPlane"`
	} `json:"node"`
}

// controlPlaneUpgradeVersionBody is one possibleUpgrades entry as IBM sends it. The numbers are pointers because the
// schema makes them non-null (Int!): a missing one is an answer CAPIBM does not understand, not a zero.
type controlPlaneUpgradeVersionBody struct {
	Major  *int    `json:"major"`
	Minor  *int    `json:"minor"`
	Patch  *int    `json:"patch"`
	Build  *int    `json:"build"`
	Flavor *string `json:"flavor"`
}

// ListControlPlaneUpgrades implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK (and IBM's published REST specification) has no operation that
// lists the versions a cluster's control plane can be updated to; IBM's CLI asks IBM's GraphQL API for them. Delete
// when the SDK adds the operation (IBM's SDK team delivers the operations CAPIBM needs); callers do not change. The
// path's own switch, from /unsafe/graphql to /graphql, is UpgradePathGraphQLPath's.
//
// POST <scheme>://<host of the service URL>/unsafe/graphql with {"query": controlPlaneUpgradesQuery, "variables":
// {"id":
// clusterID}} and X-Auth-Resource-Group. Observed on IBM Cloud 2026-11-28 (eu-de, an IKS cluster of a resource group
// other than the account's default, the header sent): HTTP 200 {"data": {"node": {"controlPlane": {"possibleUpgrades":
// []}}}} for a control plane on the newest version, and {"data": {"node": null}} for an ID IBM does not know. The host
// is the service URL's (graphQLURL): the public one by default, a private service endpoint only when the service URL is
// configured to one, because IBM serves the GraphQL API there as well but the management cluster need not run in IBM
// Cloud (Confirmed by the IKS API team, 2026-11-28). Every error of the request is an *UpgradePathError that names the
// URL, which the control plane reports while the update waits. The answer holds no credential, so the request goes
// through BaseService.Request like every SDK call, without retries (NewService disables them).
//
// The answer is mapped strictly: a version with a missing or out-of-range number, a null entry, a missing node or
// controlPlane, a null possibleUpgrades, or an errors member that is not a list is an error naming what is wrong,
// never an empty list, because an empty list means "IBM lists no update", and CAPIBM must never take an answer it does
// not understand for that (nor for a list it may request from).
func (s *Service) ListControlPlaneUpgrades(ctx context.Context, clusterID, resourceGroupID string) (*ControlPlaneUpgrades, error) {
	if clusterID == "" {
		return nil, invalidRequest(OpListControlPlaneUpgrades, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	// The query names the cluster, so it carries the cluster's resource group as every such request does, Confirmed by
	// the IKS API team (2026-11-28). IBM's GraphQL API does not read the header today (observed on IBM Cloud 2026-11-29,
	// ErrUpgradePathClusterNotFound), so a wrong spec.resourceGroup.id never shows on this call; the header is sent all
	// the same, as IBM asks.
	if err := requireResourceGroup(OpListControlPlaneUpgrades, resourceGroupID); err != nil {
		return nil, err
	}
	endpoint, err := graphQLURL(s.sdk.Service.GetServiceURL())
	if err != nil {
		return nil, invalidRequest(OpListControlPlaneUpgrades, err.Error())
	}
	upgrades, err := s.requestControlPlaneUpgrades(ctx, endpoint, clusterID, resourceGroupID)
	if err != nil {
		return nil, &UpgradePathError{URL: endpoint, Err: err}
	}
	return upgrades, nil
}

// requestControlPlaneUpgrades sends the upgrade path request of ListControlPlaneUpgrades and maps IBM's answer
// (decodeControlPlaneUpgrades, graphQLCallError). ListControlPlaneUpgrades has checked the arguments and wraps every
// error with the URL.
//
// Parameters:
//   - ctx is the call's context.
//   - endpoint is the URL of IBM's GraphQL API (graphQLURL).
//   - clusterID is the IBM cluster ID, the query's $id.
//   - resourceGroupID is sent as X-Auth-Resource-Group.
func (s *Service) requestControlPlaneUpgrades(ctx context.Context, endpoint, clusterID, resourceGroupID string) (*ControlPlaneUpgrades, error) {
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(endpoint, "", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpListControlPlaneUpgrades, err)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	body := graphQLRequest{Query: controlPlaneUpgradesQuery, Variables: map[string]string{"id": clusterID}}
	if _, err := builder.SetBodyContentJSON(body); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: encoding the body: %w", OpListControlPlaneUpgrades, err)
	}
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpListControlPlaneUpgrades, err)
	}
	var raw map[string]json.RawMessage
	response, err := s.sdk.Service.Request(request, &raw)
	if err != nil {
		return nil, graphQLCallError(callError(OpListControlPlaneUpgrades, tracker, response, err), response)
	}
	return decodeControlPlaneUpgrades(raw, response, clusterID, resourceGroupID)
}

// graphQLURL returns the URL of IBM's GraphQL API for a service URL: its scheme and host with UpgradePathGraphQLPath,
// for example https://containers.cloud.ibm.com/unsafe/graphql for https://containers.cloud.ibm.com/global, and
// https://private.us-south.containers.cloud.ibm.com/unsafe/graphql for that region's private service endpoint. The
// GraphQL API follows the configured service URL, and nothing else chooses its host: IBM serves the GraphQL API on its
// private service endpoint as well, but CAPIBM must not assume that the management cluster runs in IBM Cloud, so the
// private host is used only when the operator configured the private service URL, and the public one by default.
// Confirmed by the IKS API team (2026-11-28): "The graphql api should be available on private endpoint as well, but we
// must not assume the management cluster is in IBM Cloud. So that's a potential option, must not be always private".
// The error names the service URL when it has no http(s) scheme or no host.
//
// Parameters:
//   - serviceURL is the SDK client's service URL (ServiceOptions.URL, or the SDK's default).
func graphQLURL(serviceURL string) (string, error) {
	parsed, err := url.Parse(serviceURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return "", fmt.Errorf("the service URL %q has no http(s) scheme and host, so the URL of IBM's GraphQL API (the "+
			"host with %s) cannot be derived from it; pass the IBM Cloud Kubernetes Service URL, for example "+
			"https://containers.cloud.ibm.com/global", serviceURL, UpgradePathGraphQLPath)
	}
	return (&url.URL{Scheme: parsed.Scheme, Host: parsed.Host, Path: UpgradePathGraphQLPath}).String(), nil
}

// graphQLCallError adds the first GraphQL error of an answer outside 2xx to its *APIError when IBM's own error members
// (code, description) are absent: a GraphQL server answers a query it refuses with {"errors": [...]}, which newAPIError
// does not read. Any other error is returned as it is.
//
// Parameters:
//   - err is callError's result.
//   - response is the answer (may be nil).
func graphQLCallError(err error, response *core.DetailedResponse) error {
	var apiErr *APIError
	if !errors.As(err, &apiErr) || response == nil {
		return err
	}
	body, ok := response.GetResultAsMap()
	if !ok {
		return err
	}
	errorsMember := firstGraphQLError(body["errors"])
	if errorsMember.count == 0 {
		// No GraphQL errors, or an errors member of another shape: the APIError already says that IBM refused the
		// call, so there is nothing to add.
		return err
	}
	if apiErr.Code == "" {
		apiErr.Code = errorsMember.first.Extensions.Code
	}
	if apiErr.Description == "" {
		apiErr.Description = errorsMember.first.Message
	}
	return apiErr
}

// graphQLErrorsMember is what firstGraphQLError read from a GraphQL answer's errors member.
type graphQLErrorsMember struct {
	// first is the first entry's message and the code of the first entry that has one, both trimmed; "" for what the
	// entries do not carry as a JSON string.
	first graphQLErrorBody
	// count is the number of entries; 0 when the member is absent, null, an empty list or malformed.
	count int
	// malformed is true when the member is present and not null but not a JSON list (for example "errors": "server
	// overloaded"): an answer CAPIBM does not understand, which must never be taken for an answer without errors.
	malformed bool
}

// firstGraphQLError decodes a GraphQL errors member: the number of entries, the first entry's message and the code of
// the first entry that has one. Every entry of a list counts, whatever it holds: a message or extensions.code that is
// not a string, or an entry that is not an object, gives "" for that value, because an answer that carries errors is
// not one CAPIBM may decide on, whatever their shape. A member that is present but not a list is malformed. An absent
// member, null and the empty list mean no errors (the GraphQL specification makes the member optional; the empty list
// is read the same way, leniently).
//
// Parameters:
//   - member is the errors member of a decoded answer: a []any after go-sdk-core's map decoding, or raw JSON (an
//     empty json.RawMessage when the member is absent).
func firstGraphQLError(member any) graphQLErrorsMember {
	var raw []byte
	switch value := member.(type) {
	case nil:
		return graphQLErrorsMember{}
	case json.RawMessage:
		if len(value) == 0 {
			return graphQLErrorsMember{}
		}
		raw = value
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return graphQLErrorsMember{malformed: true}
		}
		raw = encoded
	}
	// JSON null decodes into a nil list without an error: no errors, like an absent member.
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		return graphQLErrorsMember{malformed: true}
	}
	result := graphQLErrorsMember{count: len(list)}
	for i, entry := range list {
		body := graphQLErrorEntry(entry)
		if i == 0 {
			result.first.Message = body.Message
		}
		if result.first.Extensions.Code == "" {
			result.first.Extensions.Code = body.Extensions.Code
		}
	}
	return result
}

// graphQLErrorEntry reads one entry of a GraphQL errors list leniently: its message and extensions.code when they are
// JSON strings (trimmed), "" otherwise, and both "" for an entry that is not an object.
//
// Parameters:
//   - entry is the entry's raw JSON.
func graphQLErrorEntry(entry json.RawMessage) graphQLErrorBody {
	var fields struct {
		Message    json.RawMessage `json:"message"`
		Extensions json.RawMessage `json:"extensions"`
	}
	var body graphQLErrorBody
	if json.Unmarshal(entry, &fields) != nil {
		return body
	}
	body.Message = jsonString(fields.Message)
	var extensions struct {
		Code json.RawMessage `json:"code"`
	}
	if len(fields.Extensions) > 0 && json.Unmarshal(fields.Extensions, &extensions) == nil {
		body.Extensions.Code = jsonString(extensions.Code)
	}
	return body
}

// jsonString returns raw's value, trimmed, when raw is a JSON string, and "" otherwise.
//
// Parameters:
//   - raw is the JSON value; empty when the member is absent.
func jsonString(raw json.RawMessage) string {
	var text string
	if len(raw) == 0 || json.Unmarshal(raw, &text) != nil {
		return ""
	}
	return strings.TrimSpace(text)
}

// decodeControlPlaneUpgrades maps IBM's 2xx answer to ControlPlaneUpgrades. GraphQL errors make a *GraphQLError, even
// when IBM also sent partial data, and whatever their entries hold: an answer IBM could not complete is not a list
// CAPIBM may decide on. An errors member that is not a list is an answer CAPIBM does not understand, never one without
// errors. A null node is ErrUpgradePathClusterNotFound. Every other deviation from the schema is an error that names
// it.
//
// Parameters:
//   - raw is the decoded answer; nil when IBM sent no body.
//   - response is the answer, for its status and X-Request-Id.
//   - clusterID and resourceGroupID are the request's, for the not-found error.
func decodeControlPlaneUpgrades(raw map[string]json.RawMessage, response *core.DetailedResponse, clusterID, resourceGroupID string) (*ControlPlaneUpgrades, error) {
	if raw == nil {
		return nil, emptyAnswer(OpListControlPlaneUpgrades, response)
	}
	unexpected := func(what string) error {
		return fmt.Errorf("kubernetesservice: %s: IBM's GraphQL answer (HTTP %d) %s, which the query's schema does not allow; "+
			"CAPIBM takes no upgrade path from it", OpListControlPlaneUpgrades, statusCode(response), what)
	}
	switch errorsMember := firstGraphQLError(raw["errors"]); {
	case errorsMember.malformed:
		return nil, unexpected("has an errors member that is not a list")
	case errorsMember.count > 0:
		graphQLErr := &GraphQLError{Operation: OpListControlPlaneUpgrades, StatusCode: statusCode(response),
			Code: errorsMember.first.Extensions.Code, Message: errorsMember.first.Message, Count: errorsMember.count}
		if response != nil {
			graphQLErr.IncidentID = response.Headers.Get("X-Request-Id")
		}
		return nil, graphQLErr
	}
	dataMember, ok := raw["data"]
	if !ok {
		return nil, unexpected("has no data")
	}
	// A pointer, so that a JSON null leaves it nil: IBM's "data": null is no answer either.
	var data *controlPlaneUpgradesData
	if err := json.Unmarshal(dataMember, &data); err != nil {
		return nil, unexpected("has data of another shape (" + err.Error() + ")")
	}
	switch {
	case data == nil:
		return nil, unexpected("has no data")
	case data.Node == nil:
		// The header is named because it was sent, not as a cause: IBM's GraphQL API does not read it
		// (ErrUpgradePathClusterNotFound).
		return nil, fmt.Errorf("%w %s (sent with X-Auth-Resource-Group %s, which IBM's GraphQL API does not read): IBM "+
			"does not know the cluster, or the credentials cannot see it", ErrUpgradePathClusterNotFound, clusterID,
			resourceGroupID)
	case data.Node.ControlPlane == nil:
		return nil, unexpected("names a node without controlPlane (not a Kubernetes cluster, or controlPlane is null)")
	case data.Node.ControlPlane.PossibleUpgrades == nil:
		return nil, unexpected("has controlPlane.possibleUpgrades null or missing")
	}
	entries := *data.Node.ControlPlane.PossibleUpgrades
	upgrades := &ControlPlaneUpgrades{Versions: make([]ControlPlaneUpgradeVersion, 0, len(entries))}
	for i, entry := range entries {
		version, problem := controlPlaneUpgradeVersionFrom(entry)
		if problem != "" {
			return nil, unexpected(fmt.Sprintf("has possibleUpgrades[%d] %s", i, problem))
		}
		upgrades.Versions = append(upgrades.Versions, version)
	}
	return upgrades, nil
}

// controlPlaneUpgradeVersionFrom maps one possibleUpgrades entry, or returns what is wrong with it ("" when nothing
// is).
//
// Parameters:
//   - entry is the entry as IBM sent it; nil for a null entry.
func controlPlaneUpgradeVersionFrom(entry *controlPlaneUpgradeVersionBody) (ControlPlaneUpgradeVersion, string) {
	if entry == nil {
		return ControlPlaneUpgradeVersion{}, "null"
	}
	numbers := []struct {
		name  string
		value *int
		min   int
	}{
		{name: "major", value: entry.Major, min: 1},
		{name: "minor", value: entry.Minor},
		{name: "patch", value: entry.Patch},
		{name: "build", value: entry.Build},
	}
	for _, number := range numbers {
		switch {
		case number.value == nil:
			return ControlPlaneUpgradeVersion{}, "without " + number.name
		case *number.value < number.min || *number.value > maxControlPlaneUpgradeNumber:
			return ControlPlaneUpgradeVersion{}, fmt.Sprintf("with %s %d (want %d to %d)", number.name, *number.value, number.min,
				maxControlPlaneUpgradeNumber)
		}
	}
	version := ControlPlaneUpgradeVersion{Major: *entry.Major, Minor: *entry.Minor, Patch: *entry.Patch, Build: *entry.Build}
	if entry.Flavor != nil {
		version.Flavor = strings.TrimSpace(*entry.Flavor)
	}
	return version, ""
}

// graphQLErrorClasses is the one table that classifies the GraphQL errors of a successful (2xx) answer of IBM's GraphQL
// API (*GraphQLError) by extensions.code: classifyGraphQL reads nothing else, so fitting the classification to the
// codes IBM sends is an edit of this table and of its test (TestGraphQLErrorClasses) alone. An answer outside 2xx is an
// *APIError instead, classified by its HTTP status like every other operation's answer, whatever GraphQL code it
// carries (graphQLCallError only copies the code into the error for logs and messages).
//
// Observed on IBM Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): IBM's GraphQL API answers a request it does not
// authenticate with HTTP 200 and an error that carries a code of IBM's own, never with HTTP 401 and never with an
// Apollo code: graphQLCodeTokenNotValid for a token that is no token, for one whose signature was changed, and for one
// 60 or 300 seconds past its expiry (IBM has no separate code for an expired token and gives no grace period), and
// graphQLCodeNoAuthorization for a request without an Authorization header. Both are ClassUnauthorized, as the REST
// API's HTTP 401 answers to the same requests are (G005a, Gfc9a for an expired token, G0001). CAPIBM's authenticator
// renews its token before it expires, so the first reaches CAPIBM only through clock skew, a renewal that keeps
// failing or a revoked token, and the second only through a bug. In the same probes a syntax error and an unknown
// field were answered HTTP 400 with GRAPHQL_VALIDATION_FAILED (never GRAPHQL_PARSE_FAILED): an *APIError, ClassBadRequest
// by its status, as a query IBM no longer serves should be. A missing variable was answered HTTP 200 with an error
// without extensions (ClassUnknown; CAPIBM never sends one: it refuses an empty cluster ID before sending). The IKS API
// team does not list IBM's codes (2026-11-28: "For graphql errors, just send a few requests, can't give out the entire
// list of error codes"), so the table grows with what IBM is observed to send.
//
// Not yet verified against IBM Cloud: the Apollo Server codes of the table (UNAUTHENTICATED to INTERNAL_SERVER_ERROR),
// which IBM sent in none of the probes. Default: they stay, meaning what they mean on other GraphQL servers, harmless
// for an answer that never carries them. Fallback: a code the table does not hold, and an error without a code, are
// ClassUnknown, which callers treat like ClassTransient and report.
var graphQLErrorClasses = map[string]ErrorClass{
	graphQLCodeTokenNotValid:    ClassUnauthorized,
	graphQLCodeNoAuthorization:  ClassUnauthorized,
	"UNAUTHENTICATED":           ClassUnauthorized,
	"FORBIDDEN":                 ClassPermissionDenied,
	"NOT_FOUND":                 ClassNotFound,
	"BAD_USER_INPUT":            ClassBadRequest,
	"GRAPHQL_VALIDATION_FAILED": ClassBadRequest,
	"GRAPHQL_PARSE_FAILED":      ClassBadRequest,
	"INTERNAL_SERVER_ERROR":     ClassTransient,
}

// IBM's own codes in the errors of a successful (2xx) answer of its GraphQL API, as graphQLErrorClasses matches them.
const (
	// graphQLCodeTokenNotValid is IBM's "The provided authorization token is not valid." (observed on IBM Cloud
	// 2026-11-29 for a malformed, a tampered and an expired IAM token; the answer has no data member).
	graphQLCodeTokenNotValid = "E1f3f"
	// graphQLCodeNoAuthorization is IBM's "The authorization header is not specified." (observed on IBM Cloud
	// 2026-11-29; the answer also carries {"node": null}).
	graphQLCodeNoAuthorization = "E4548"
)

// classifyGraphQL classifies a *GraphQLError by its code through graphQLErrorClasses: the table's class for a code it
// holds, ClassUnknown for any other code and for an error without one.
//
// Parameters:
//   - graphQLErr is the answer.
func classifyGraphQL(graphQLErr *GraphQLError) ErrorClass {
	if class, ok := graphQLErrorClasses[graphQLErr.Code]; ok && graphQLErr.Code != "" {
		return class
	}
	return ClassUnknown
}
