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

// Fixture provenance of the upgrade path tests. One read-only capture on 2026-11-28 (eu-de) against an IKS cluster
// whose control plane ran 1.37.1_1517 while IBM offered 1.37.1 as its newest Kubernetes version, of a resource group
// other than the account's default, with the X-Auth-Resource-Group header:
//
//   - graphql-possibleUpgrades-none.json: IBM's answer (HTTP 200) to controlPlaneUpgradesQuery for that cluster: an
//     empty possibleUpgrades, IBM's answer for a control plane with nothing to move to.
//   - graphql-node-null-unknown-cluster.json: IBM's answer (HTTP 200) to the same query for an ID IBM does not know.
//   - golden/listControlPlaneUpgrades-request.json: the request body IBM answered, with the cluster ID replaced by the
//     fixtures' placeholder iksclusterid00000001: the body ListControlPlaneUpgrades must send.
//
// The same capture read the field types through GraphQL introspection (KubernetesControlPlaneVersion: major, minor,
// patch and build Int!, flavor String).
//
// Read-only probes on 2026-11-29 (eu-de; IBM's CLI query byte for byte, with the cluster's resource group unless a
// fixture says otherwise), IBM's answers unchanged (they carry no identifier):
//
//   - graphql-possibleUpgrades-iks-next-minor.json: an IKS control plane on 1.36.5_1537, one minor below the newest
//     (HTTP 200): one entry, 1.37.1_1517, flavor null.
//   - graphql-possibleUpgrades-roks-next-minor.json: a ROKS control plane on 4.21.35_1537_openshift, one minor below
//     the newest (HTTP 200): one entry, 4.22.16_1526, flavor "openshift".
//   - graphql-error-E1f3f-invalid-token.json: a token that is no token (HTTP 200; the same for a tampered and an
//     expired token).
//   - graphql-error-E4548-no-authorization.json: no Authorization header (HTTP 200), a null node next to the error.
//   - graphql-error-400-syntax.json and graphql-error-400-unknown-field.json: the query cut off, and an extra field
//     (HTTP 400, GRAPHQL_VALIDATION_FAILED).
//   - graphql-error-missing-variable.json: no $id (HTTP 200, an error whose extensions is null).
//
// The answers that list several versions, or versions of minors IBM did not offer then, are built from the schema with
// chosen values; they are marked "synthetic".

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	. "github.com/onsi/gomega"
)

// upgradesAnswer returns a 200 answer of IBM's GraphQL API whose possibleUpgrades is entries (raw JSON).
//
// Parameters:
//   - entries is the JSON text of the possibleUpgrades list.
func upgradesAnswer(entries string) []byte {
	return []byte(`{"data": {"node": {"controlPlane": {"possibleUpgrades": ` + entries + `}}}}`)
}

func TestListControlPlaneUpgradesRequest(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "graphql-possibleUpgrades-none.json")))
	service, limiter := newTestService(t, fake)

	upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(upgrades).NotTo(BeNil())
	g.Expect(upgrades.Versions).To(BeEmpty())

	g.Expect(fake.received()).To(HaveLen(1), "one request, never retried")
	g.Expect(limiter.count()).To(Equal(1), "the request waits on the limiter like every other")
	request := fake.last(t)
	g.Expect(request.Method).To(Equal(http.MethodPost))
	// The service URL is <server>/global; IBM's GraphQL API is on the same host, outside /global.
	g.Expect(request.Path).To(Equal("/unsafe/graphql"))
	g.Expect(request.RawQuery).To(BeEmpty())
	g.Expect(request.Header.Get("Authorization")).To(Equal("Bearer " + testToken))
	g.Expect(request.Header.Get("User-Agent")).To(Equal(testUserAgent))
	g.Expect(request.Header.Get("Accept")).To(Equal("application/json"))
	g.Expect(request.Header.Get("Content-Type")).To(Equal("application/json"))
	g.Expect(request.Header.Values("X-Auth-Resource-Group")).To(Equal([]string{testResourceGroupID}),
		"the request that IBM answered on IBM Cloud carried the header")
	// The body IBM answered, byte for byte in its query: the query of IBM's own CLI.
	g.Expect(string(request.Body)).To(MatchJSON(fixture(t, "golden/listControlPlaneUpgrades-request.json")))
	var sent graphQLRequest
	g.Expect(json.Unmarshal(request.Body, &sent)).To(Succeed())
	g.Expect(sent.Query).To(Equal(controlPlaneUpgradesQuery))
	g.Expect(sent.Query).To(ContainSubstring("possibleUpgrades"))
}

func TestListControlPlaneUpgradesAnswers(t *testing.T) {
	testCases := []struct {
		name string
		// body is IBM's 200 answer.
		body []byte
		// want are the versions ListControlPlaneUpgrades returns; nil with wantErr.
		want []ControlPlaneUpgradeVersion
	}{
		{
			name: "live: a control plane with nothing to move to lists no version",
			body: fixture(t, "graphql-possibleUpgrades-none.json"),
			want: []ControlPlaneUpgradeVersion{},
		},
		{
			name: "live: an IKS control plane one minor below the newest lists the next minor at IBM's newest patch, flavor null",
			body: fixture(t, "graphql-possibleUpgrades-iks-next-minor.json"),
			want: []ControlPlaneUpgradeVersion{{Major: 1, Minor: 37, Patch: 1, Build: 1517}},
		},
		{
			name: "live: a ROKS control plane lists OpenShift's numbers with flavor openshift, a build lower than its own",
			body: fixture(t, "graphql-possibleUpgrades-roks-next-minor.json"),
			want: []ControlPlaneUpgradeVersion{{Major: 4, Minor: 22, Patch: 16, Build: 1526, Flavor: "openshift"}},
		},
		{
			name: "synthetic: an IKS control plane one minor and one patch behind",
			body: upgradesAnswer(`[{"major": 1, "minor": 36, "patch": 6, "build": 1550, "flavor": null},
				{"major": 1, "minor": 37, "patch": 1, "build": 1517}]`),
			want: []ControlPlaneUpgradeVersion{{Major: 1, Minor: 36, Patch: 6, Build: 1550}, {Major: 1, Minor: 37, Patch: 1, Build: 1517}},
		},
		{
			name: "synthetic: an OpenShift 4.22 control plane forks to 4.23 and 5.0, in IBM's order",
			body: upgradesAnswer(`[{"major": 5, "minor": 0, "patch": 2, "build": 1560, "flavor": "openshift"},
				{"major": 4, "minor": 23, "patch": 3, "build": 1560, "flavor": " openshift "}]`),
			want: []ControlPlaneUpgradeVersion{{Major: 5, Minor: 0, Patch: 2, Build: 1560, Flavor: "openshift"},
				{Major: 4, Minor: 23, Patch: 3, Build: 1560, Flavor: "openshift"}},
		},
		{
			name: "synthetic: an unknown member of an entry is ignored",
			body: upgradesAnswer(`[{"major": 1, "minor": 37, "patch": 1, "build": 1517, "releaseDate": "2026-11-01"}]`),
			want: []ControlPlaneUpgradeVersion{{Major: 1, Minor: 37, Patch: 1, Build: 1517}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, tc.body))
			service, _ := newTestService(t, fake)
			upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(upgrades.Versions).To(Equal(tc.want))
		})
	}
}

func TestListControlPlaneUpgradesUnknownCluster(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "graphql-node-null-unknown-cluster.json")))
	service, _ := newTestService(t, fake)

	upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
	g.Expect(upgrades).To(BeNil())
	g.Expect(err).To(MatchError(ErrUpgradePathClusterNotFound))
	g.Expect(err.Error()).To(ContainSubstring(testIKSClusterID))
	g.Expect(err.Error()).To(ContainSubstring("X-Auth-Resource-Group " + testResourceGroupID))
	// IBM's GraphQL API does not read the header (observed on IBM Cloud 2026-11-29), so the message never blames it.
	g.Expect(err.Error()).To(ContainSubstring("which IBM's GraphQL API does not read"))
	g.Expect(err.Error()).NotTo(ContainSubstring("another resource group"))
	g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(ClassNotFound), "a null node is IBM's not-found answer")
}

func TestListControlPlaneUpgradesGraphQLErrors(t *testing.T) {
	t.Run("errors in a 200 answer are a GraphQLError, even with partial data", func(t *testing.T) {
		g := NewWithT(t)
		body := []byte(`{"errors": [{"message": "Cannot query field \"possibleUpgrades\" on type \"KubernetesControlPlane\"."},
			{"message": "second", "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"}}],
			"data": {"node": {"controlPlane": {"possibleUpgrades": []}}}}`)
		fake := newFakeIKS(t, replyWithHeaders(http.StatusOK, map[string]string{"X-Request-Id": "req-1"}, body))
		service, _ := newTestService(t, fake)

		upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(upgrades).To(BeNil(), "an answer IBM could not complete is never a list to decide on")
		var graphQLErr *GraphQLError
		g.Expect(errors.As(err, &graphQLErr)).To(BeTrue())
		g.Expect(*graphQLErr).To(Equal(GraphQLError{Operation: OpListControlPlaneUpgrades, StatusCode: http.StatusOK,
			Code: "GRAPHQL_VALIDATION_FAILED", Message: `Cannot query field "possibleUpgrades" on type "KubernetesControlPlane".`,
			Count: 2, IncidentID: "req-1"}))
		g.Expect(err.Error()).To(Equal(`IBM Cloud Kubernetes Service ListControlPlaneUpgrades: IBM's GraphQL API answered HTTP 200 ` +
			`with 2 error(s) (code GRAPHQL_VALIDATION_FAILED): Cannot query field "possibleUpgrades" on type ` +
			`"KubernetesControlPlane". [incident req-1] (IBM's GraphQL API at ` + fake.server.URL + `/unsafe/graphql)`))
		g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(ClassBadRequest))
	})

	// IBM's live answers of 2026-11-29 in a 200: two of its own codes for a request it does not authenticate, and an
	// error without extensions for a missing variable.
	live := []struct {
		name, fixture string
		// wantCode and wantMessage are the GraphQLError's.
		wantCode, wantMessage string
		want                  ErrorClass
	}{
		{name: "a token IBM does not accept (also a tampered or an expired one) is Unauthorized",
			fixture: "graphql-error-E1f3f-invalid-token.json", wantCode: "E1f3f",
			wantMessage: "The provided authorization token is not valid.", want: ClassUnauthorized},
		{name: "no Authorization header is Unauthorized, never a missing cluster, although the node is null",
			fixture: "graphql-error-E4548-no-authorization.json", wantCode: "E4548",
			wantMessage: "The authorization header is not specified.", want: ClassUnauthorized},
		{name: "a missing variable has no code and stays Unknown", fixture: "graphql-error-missing-variable.json",
			wantMessage: "argument 'id' is required", want: ClassUnknown},
	}
	for _, tc := range live {
		t.Run("live: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, replyWithHeaders(http.StatusOK, map[string]string{"X-Request-Id": "req-live"},
				fixture(t, tc.fixture)))
			service, _ := newTestService(t, fake)
			upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(upgrades).To(BeNil())
			g.Expect(errors.Is(err, ErrUpgradePathClusterNotFound)).To(BeFalse(),
				"the errors are read before the data, so a credential problem never reads as a missing cluster")
			var graphQLErr *GraphQLError
			g.Expect(errors.As(err, &graphQLErr)).To(BeTrue(), "got %v", err)
			g.Expect(*graphQLErr).To(Equal(GraphQLError{Operation: OpListControlPlaneUpgrades, StatusCode: http.StatusOK,
				Code: tc.wantCode, Message: tc.wantMessage, Count: 1, IncidentID: "req-live"}))
			g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(tc.want))
		})
	}

	// The GraphQL specification makes an error an object with a string message; an answer that carries errors of
	// another shape is still not one CAPIBM may decide on, so the entries count whatever they hold.
	entries := []struct {
		name, errors string
		// wantMessage and wantCode are the GraphQLError's.
		wantMessage, wantCode string
		wantCount             int
	}{
		{name: "a message that is not a string", errors: `[{"message": 7}]`, wantCount: 1},
		{name: "a code that is not a string", errors: `[{"message": "x", "extensions": {"code": 5}}]`, wantMessage: "x",
			wantCount: 1},
		{name: "extensions that are not an object", errors: `[{"message": "x", "extensions": "FORBIDDEN"}]`,
			wantMessage: "x", wantCount: 1},
		{name: "an entry that is not an object, next to one with a code", errors: `["boom", {"extensions": {"code": "FORBIDDEN"}}]`,
			wantCode: "FORBIDDEN", wantCount: 2},
	}
	for _, tc := range entries {
		t.Run("errors whose entries have another shape: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			body := []byte(`{"errors": ` + tc.errors + `, "data": {"node": {"controlPlane": {"possibleUpgrades": []}}}}`)
			fake := newFakeIKS(t, reply(http.StatusOK, body))
			service, _ := newTestService(t, fake)
			upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(upgrades).To(BeNil(), "an answer with errors is never a list to decide on, whatever the errors hold")
			var graphQLErr *GraphQLError
			g.Expect(errors.As(err, &graphQLErr)).To(BeTrue(), "got %v", err)
			g.Expect(graphQLErr.Message).To(Equal(tc.wantMessage))
			g.Expect(graphQLErr.Code).To(Equal(tc.wantCode))
			g.Expect(graphQLErr.Count).To(Equal(tc.wantCount))
		})
	}

	codes := []struct {
		code string
		want ErrorClass
	}{
		{code: "E1f3f", want: ClassUnauthorized},
		{code: "E4548", want: ClassUnauthorized},
		{code: "UNAUTHENTICATED", want: ClassUnauthorized},
		{code: "FORBIDDEN", want: ClassPermissionDenied},
		{code: "NOT_FOUND", want: ClassNotFound},
		{code: "BAD_USER_INPUT", want: ClassBadRequest},
		{code: "GRAPHQL_VALIDATION_FAILED", want: ClassBadRequest},
		{code: "GRAPHQL_PARSE_FAILED", want: ClassBadRequest},
		{code: "INTERNAL_SERVER_ERROR", want: ClassTransient},
		{code: "SOMETHING_ELSE", want: ClassUnknown},
		{code: "", want: ClassUnknown},
	}
	for _, tc := range codes {
		t.Run("code "+tc.code+" is "+string(tc.want), func(t *testing.T) {
			g := NewWithT(t)
			body, err := json.Marshal(map[string]any{"errors": []any{map[string]any{"message": "m",
				"extensions": map[string]string{"code": tc.code}}}, "data": nil})
			g.Expect(err).NotTo(HaveOccurred())
			fake := newFakeIKS(t, reply(http.StatusOK, body))
			service, _ := newTestService(t, fake)
			_, err = service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(tc.want))
		})
	}
}

func TestListControlPlaneUpgradesHTTPErrors(t *testing.T) {
	testCases := []struct {
		name    string
		status  int
		headers map[string]string
		body    []byte
		want    ErrorClass
		// wantCode and wantDescription are the APIError's code and description.
		wantCode, wantDescription string
	}{
		{name: "a 400 with GraphQL errors keeps the first error as code and description", status: http.StatusBadRequest,
			body: []byte(`{"errors": [{"message": "Syntax Error", "extensions": {"code": "GRAPHQL_PARSE_FAILED"}}]}`),
			want: ClassBadRequest, wantCode: "GRAPHQL_PARSE_FAILED", wantDescription: "Syntax Error"},
		{name: "live: a syntax error is IBM's 400 GRAPHQL_VALIDATION_FAILED, a BadRequest", status: http.StatusBadRequest,
			body: fixture(t, "graphql-error-400-syntax.json"), want: ClassBadRequest, wantCode: "GRAPHQL_VALIDATION_FAILED",
			wantDescription: "input:7:1: Expected Name, found <EOF>"},
		{name: "live: an unknown field is IBM's 400 GRAPHQL_VALIDATION_FAILED, a BadRequest", status: http.StatusBadRequest,
			body: fixture(t, "graphql-error-400-unknown-field.json"), want: ClassBadRequest,
			wantCode:        "GRAPHQL_VALIDATION_FAILED",
			wantDescription: `input:11:6: Cannot query field "noSuchField" on type "KubernetesControlPlaneVersion".`},
		{name: "IBM's own error members win over GraphQL errors", status: http.StatusBadRequest,
			body: []byte(`{"code": "E0001", "description": "Bad request", "errors": [{"message": "other"}]}`),
			want: ClassBadRequest, wantCode: "E0001", wantDescription: "Bad request"},
		{name: "401 is Unauthorized", status: http.StatusUnauthorized, want: ClassUnauthorized},
		{name: "403 is PermissionDenied", status: http.StatusForbidden, body: []byte(`{"code": "E3c1a"}`),
			want: ClassPermissionDenied, wantCode: "E3c1a"},
		{name: "404 is NotFound", status: http.StatusNotFound, want: ClassNotFound},
		{name: "429 is RateLimited with IBM's Retry-After", status: http.StatusTooManyRequests,
			headers: map[string]string{"Retry-After": "120"}, want: ClassRateLimited},
		{name: "500 is Transient", status: http.StatusInternalServerError, want: ClassTransient},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, replyWithHeaders(tc.status, tc.headers, tc.body))
			service, _ := newTestService(t, fake)
			upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(upgrades).To(BeNil())
			g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(tc.want))
			var apiErr *APIError
			g.Expect(errors.As(err, &apiErr)).To(BeTrue(), "an answer outside 2xx is an APIError: %v", err)
			g.Expect(apiErr.Operation).To(Equal(OpListControlPlaneUpgrades))
			g.Expect(apiErr.StatusCode).To(Equal(tc.status))
			g.Expect(apiErr.Code).To(Equal(tc.wantCode))
			g.Expect(apiErr.Description).To(Equal(tc.wantDescription))
			g.Expect(fake.received()).To(HaveLen(1), "never retried by the client")
			if tc.status == http.StatusTooManyRequests {
				g.Expect(RateLimitBackoff(err).Seconds()).To(BeNumerically("==", 120))
			}
		})
	}
}

func TestListControlPlaneUpgradesUnexpectedAnswers(t *testing.T) {
	testCases := []struct {
		name string
		// contentType is the answer's Content-Type; "" means application/json.
		contentType string
		body        string
		// want is a substring of the error.
		want string
	}{
		{name: "no body", body: "", want: "IBM answered HTTP 200 without a body"},
		{name: "data null", body: `{"data": null}`, want: "has no data"},
		{name: "no data member", body: `{}`, want: "has no data"},
		{name: "data of another shape", body: `{"data": {"node": []}}`, want: "has data of another shape"},
		{name: "a node that is not a Kubernetes cluster", body: `{"data": {"node": {}}}`, want: "names a node without controlPlane"},
		{name: "controlPlane null", body: `{"data": {"node": {"controlPlane": null}}}`, want: "names a node without controlPlane"},
		{name: "possibleUpgrades null", body: `{"data": {"node": {"controlPlane": {"possibleUpgrades": null}}}}`,
			want: "has controlPlane.possibleUpgrades null or missing"},
		{name: "possibleUpgrades missing", body: `{"data": {"node": {"controlPlane": {}}}}`,
			want: "has controlPlane.possibleUpgrades null or missing"},
		{name: "a null entry", body: string(upgradesAnswer(`[{"major": 1, "minor": 37, "patch": 1, "build": 1517}, null]`)),
			want: "has possibleUpgrades[1] null"},
		{name: "an entry without build", body: string(upgradesAnswer(`[{"major": 1, "minor": 37, "patch": 1}]`)),
			want: "has possibleUpgrades[0] without build"},
		{name: "major 0", body: string(upgradesAnswer(`[{"major": 0, "minor": 37, "patch": 1, "build": 1517}]`)),
			want: "has possibleUpgrades[0] with major 0 (want 1 to 999999999)"},
		{name: "a negative minor", body: string(upgradesAnswer(`[{"major": 1, "minor": -1, "patch": 1, "build": 1517}]`)),
			want: "has possibleUpgrades[0] with minor -1 (want 0 to 999999999)"},
		{name: "a build beyond nine digits", body: string(upgradesAnswer(`[{"major": 1, "minor": 37, "patch": 1, "build": 1000000000}]`)),
			want: "has possibleUpgrades[0] with build 1000000000 (want 0 to 999999999)"},
		{name: "a number as a string", body: string(upgradesAnswer(`[{"major": "1", "minor": 37, "patch": 1, "build": 1517}]`)),
			want: "has data of another shape"},
		{name: "an errors member that is a string, next to data",
			body: `{"errors": "server overloaded", "data": {"node": {"controlPlane": {"possibleUpgrades": []}}}}`,
			want: "has an errors member that is not a list"},
		{name: "an errors member that is an object, next to data",
			body: `{"errors": {"message": "x"}, "data": {"node": {"controlPlane": {"possibleUpgrades": []}}}}`,
			want: "has an errors member that is not a list"},
		{name: "an HTML page with status 200", contentType: "text/html", body: "<html>maintenance</html>",
			want: "ListControlPlaneUpgrades"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			contentType := tc.contentType
			if contentType == "" {
				contentType = "application/json"
			}
			fake := newFakeIKS(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", contentType)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.body))
			})
			service, _ := newTestService(t, fake)
			upgrades, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			g.Expect(upgrades).To(BeNil(), "an answer CAPIBM does not understand is never an empty list")
			g.Expect(err).To(HaveOccurred())
			g.Expect(err.Error()).To(ContainSubstring(tc.want))
			g.Expect(errors.Is(err, ErrUpgradePathClusterNotFound)).To(BeFalse())
		})
	}
}

func TestListControlPlaneUpgradesRefusedBeforeSending(t *testing.T) {
	testCases := []struct {
		name, clusterID, resourceGroupID, message string
	}{
		{name: "empty cluster ID", resourceGroupID: testResourceGroupID,
			message: "ListControlPlaneUpgrades: the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane"},
		{name: "empty resource group", clusterID: testIKSClusterID,
			message: "ListControlPlaneUpgrades: " + resourceGroupRefusal},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "graphql-possibleUpgrades-none.json")))
			service, limiter := newTestService(t, fake)
			_, err := service.ListControlPlaneUpgrades(context.Background(), tc.clusterID, tc.resourceGroupID)
			g.Expect(err).To(MatchError(ErrInvalidRequest))
			g.Expect(err.Error()).To(HaveSuffix(tc.message))
			g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(ClassBadRequest))
			g.Expect(fake.received()).To(BeEmpty())
			g.Expect(limiter.count()).To(BeZero())
		})
	}

	t.Run("a service URL without a host", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, fixture(t, "graphql-possibleUpgrades-none.json")))
		service, limiter := newTestService(t, fake)
		g.Expect(service.sdk.Service.SetServiceURL("/global")).To(Succeed())
		_, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
		g.Expect(err).To(MatchError(ErrInvalidRequest))
		g.Expect(err.Error()).To(ContainSubstring(`the service URL "/global" has no http(s) scheme and host`))
		g.Expect(fake.received()).To(BeEmpty())
		g.Expect(limiter.count()).To(BeZero())
	})
}

// TestGraphQLURL checks that the GraphQL API's host follows the configured service URL and nothing else: the public
// host for the default service URL, a private service endpoint host only when the service URL names one (IBM serves
// the GraphQL API there as well, but the management cluster need not run in IBM Cloud; confirmed by the IKS API team,
// 2026-11-28).
func TestGraphQLURL(t *testing.T) {
	testCases := []struct {
		serviceURL, want, wantErr string
	}{
		{serviceURL: "https://containers.cloud.ibm.com/global", want: "https://containers.cloud.ibm.com/unsafe/graphql"},
		{serviceURL: "https://containers.cloud.ibm.com/global/", want: "https://containers.cloud.ibm.com/unsafe/graphql"},
		{serviceURL: "https://private.us-south.containers.cloud.ibm.com/global",
			want: "https://private.us-south.containers.cloud.ibm.com/unsafe/graphql"},
		{serviceURL: "https://127.0.0.1:8443/global?x=1", want: "https://127.0.0.1:8443/unsafe/graphql"},
		{serviceURL: "ftp://containers.cloud.ibm.com/global", wantErr: "has no http(s) scheme and host"},
		{serviceURL: "containers.cloud.ibm.com", wantErr: "has no http(s) scheme and host"},
		{serviceURL: "https://", wantErr: "has no http(s) scheme and host"},
		{serviceURL: "://bad", wantErr: "has no http(s) scheme and host"},
	}
	for _, tc := range testCases {
		t.Run(tc.serviceURL, func(t *testing.T) {
			g := NewWithT(t)
			got, err := graphQLURL(tc.serviceURL)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				g.Expect(err.Error()).To(ContainSubstring("https://containers.cloud.ibm.com/global"), "the error names the accepted form")
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestUpgradePathGraphQLPath(t *testing.T) {
	// The path IBM answered on IBM Cloud on 2026-11-28; the switch to /graphql follows IBM's API review.
	NewWithT(t).Expect(UpgradePathGraphQLPath).To(Equal("/unsafe/graphql"))
}

func TestControlPlaneUpgradeVersionString(t *testing.T) {
	g := NewWithT(t)
	g.Expect(ControlPlaneUpgradeVersion{Major: 1, Minor: 37, Patch: 1, Build: 1517}.String()).To(Equal("1.37.1_1517"))
	g.Expect(ControlPlaneUpgradeVersion{Major: 5, Minor: 0, Patch: 2, Build: 1560, Flavor: "openshift"}.String()).
		To(Equal("5.0.2_1560 (openshift)"))
}

// TestGraphQLErrorClasses pins the one table that classifies IBM's GraphQL error codes, and that classifyGraphQL reads
// nothing else: fitting the classification to the codes IBM's live answers carry changes graphQLErrorClasses and the
// want map below, and nothing more. A code outside the table, and an error without a code, stay ClassUnknown.
func TestGraphQLErrorClasses(t *testing.T) {
	g := NewWithT(t)
	want := map[string]ErrorClass{
		// IBM's own codes, observed on IBM Cloud 2026-11-29.
		"E1f3f": ClassUnauthorized,
		"E4548": ClassUnauthorized,
		// Apollo Server's codes, which IBM sent in none of the probes.
		"UNAUTHENTICATED":           ClassUnauthorized,
		"FORBIDDEN":                 ClassPermissionDenied,
		"NOT_FOUND":                 ClassNotFound,
		"BAD_USER_INPUT":            ClassBadRequest,
		"GRAPHQL_VALIDATION_FAILED": ClassBadRequest,
		"GRAPHQL_PARSE_FAILED":      ClassBadRequest,
		"INTERNAL_SERVER_ERROR":     ClassTransient,
	}
	g.Expect(graphQLErrorClasses).To(Equal(want))
	for code, class := range graphQLErrorClasses {
		g.Expect(code).NotTo(BeEmpty(), "an error without a code is never classified by the table")
		g.Expect(classifyGraphQL(&GraphQLError{Code: code})).To(Equal(class), "code %s", code)
	}
	g.Expect(classifyGraphQL(&GraphQLError{Code: "SOMETHING_ELSE"})).To(Equal(ClassUnknown))
	g.Expect(classifyGraphQL(&GraphQLError{})).To(Equal(ClassUnknown))
	g.Expect(classifyGraphQL(&GraphQLError{Code: "unauthenticated"})).To(Equal(ClassUnknown),
		"codes are matched exactly, as IBM sends them")
}

func TestFirstGraphQLError(t *testing.T) {
	// withCode is a graphQLErrorBody with message and code.
	withCode := func(message, code string) graphQLErrorBody {
		var body graphQLErrorBody
		body.Message, body.Extensions.Code = message, code
		return body
	}
	testCases := []struct {
		name   string
		member any
		want   graphQLErrorsMember
	}{
		{name: "no member", member: nil, want: graphQLErrorsMember{}},
		{name: "an absent member of a raw answer", member: json.RawMessage(nil), want: graphQLErrorsMember{}},
		{name: "null", member: json.RawMessage(` null `), want: graphQLErrorsMember{}},
		{name: "an empty list is no error", member: json.RawMessage(`[]`), want: graphQLErrorsMember{}},
		{name: "a string is malformed", member: json.RawMessage(`"not a list"`), want: graphQLErrorsMember{malformed: true}},
		{name: "an object is malformed", member: json.RawMessage(`{"message": "x"}`), want: graphQLErrorsMember{malformed: true}},
		{name: "a value that cannot be encoded is malformed", member: func() {}, want: graphQLErrorsMember{malformed: true}},
		{
			name: "the first message and the code of the first error that has one",
			member: []any{map[string]any{"message": " a "}, map[string]any{"message": "b",
				"extensions": map[string]any{"code": " FORBIDDEN "}}},
			want: graphQLErrorsMember{first: withCode("a", "FORBIDDEN"), count: 2},
		},
		{name: "entries of another shape still count", member: json.RawMessage(`[7, {"message": ["x"]}]`),
			want: graphQLErrorsMember{count: 2}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(firstGraphQLError(tc.member)).To(Equal(tc.want))
		})
	}
}

func TestUpgradePathErrorNamesTheURL(t *testing.T) {
	testCases := []struct {
		name    string
		handler http.HandlerFunc
		want    ErrorClass
	}{
		{name: "a 404 of a host that does not serve the GraphQL API", handler: reply(http.StatusNotFound, nil),
			want: ClassNotFound},
		{name: "IBM's answer that it does not know the cluster",
			handler: reply(http.StatusOK, []byte(`{"data": {"node": null}}`)), want: ClassNotFound},
		{name: "an answer CAPIBM cannot read", handler: reply(http.StatusOK, []byte(`{}`)), want: ClassTransient},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIKS(t, tc.handler)
			service, _ := newTestService(t, fake)
			_, err := service.ListControlPlaneUpgrades(context.Background(), testIKSClusterID, testResourceGroupID)
			var pathErr *UpgradePathError
			g.Expect(errors.As(err, &pathErr)).To(BeTrue(), "got %v", err)
			g.Expect(pathErr.URL).To(Equal(fake.server.URL + "/unsafe/graphql"))
			g.Expect(err.Error()).To(HaveSuffix(" (IBM's GraphQL API at " + fake.server.URL + "/unsafe/graphql)"))
			g.Expect(errors.Unwrap(err)).To(Equal(pathErr.Err))
			g.Expect(Classify(OpListControlPlaneUpgrades, err)).To(Equal(tc.want), "Classify sees through the wrapper")
		})
	}

	t.Run("a request refused before the URL is known names none", func(t *testing.T) {
		g := NewWithT(t)
		fake := newFakeIKS(t, reply(http.StatusOK, nil))
		service, _ := newTestService(t, fake)
		_, err := service.ListControlPlaneUpgrades(context.Background(), "", testResourceGroupID)
		var pathErr *UpgradePathError
		g.Expect(errors.As(err, &pathErr)).To(BeFalse())
		g.Expect(err).To(MatchError(ErrInvalidRequest))
	})
}
