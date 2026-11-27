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

// The compat layer. Each function works around one defect of the pinned SDK on the SDK client's own BaseService, so
// it inherits the URL, the authenticator, the User-Agent, the limited transport and the error model, and maps IBM's
// answer to a domain type. Each carries a COMPAT header naming the defect and when to delete it; deleting one changes
// no caller. The SDK gaps are recorded in the project's own documentation; nothing is filed upstream.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"

	"github.com/IBM/go-sdk-core/v5/core"

	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// maxKubeconfigBytes caps the admin kubeconfig answer at 1 MiB. IBM's answer was observed to be a few KiB; the cap
// bounds the memory a misbehaving endpoint can make CAPIBM allocate.
const maxKubeconfigBytes = 1 << 20

// GetAdminKubeconfig implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): GetKubeconfig discards the response body (Request(request, nil)),
// requires XAuthRefreshToken (validate:"required") and has no endpointType, although IBM's swagger documents the
// endpointType query parameter of GET /v2/getKubeconfig. Delete when GetKubeconfigWithContext returns the body without
// a refresh token and takes endpointType (IBM's SDK team delivers the operations CAPIBM needs), and the replacement
// still keeps the body out of go-sdk-core's debug log; callers do not change.
//
// The request is the one exception to "execute through BaseService.Request": at debug level Request dumps whole
// response bodies, and this body holds the cluster-admin private key. So the request is built with
// core.NewRequestBuilder on the BaseService URL, signed with the BaseService authenticator, given the User-Agent,
// and executed with the BaseService http.Client (the limited transport). The body is read through a 1 MiB cap,
// parsed with clientcmd.Load (JSON is YAML), and never logged or quoted in an error. endpoint is sent as
// endpointType only when it is not KubeconfigEndpointDefault, so that the default request stays the one observed on
// IBM Cloud; a value CAPIBM does not offer is refused without a request.
//
// No X-Auth-Resource-Group is sent. For the default request (no endpointType): observed on IBM Cloud on every e2e lane
// (2026-11-17 to 2026-11-27, clusters of a resource group other than the account's default), IBM finds the cluster by
// its ID without the header. For endpointType private and vpe, which CAPIBM has not sent live: not yet verified against
// IBM Cloud. Default, no header either: they are the same getKubeconfig operation with one more query parameter, and the
// need for the header was observed per operation (IBM refused createCA without it and answered getKubeconfig, getCACert
// and createWorkerPool without it, for the same cluster). Fallback, should IBM answer them with 404 A0006: GetAdminKubeconfig takes
// the cluster's resource group (spec.resourceGroup.id) and sends it as CreateCA does; until then the error keeps IBM's
// code, which the control plane's KubeconfigReady message shows.
func (s *Service) GetAdminKubeconfig(ctx context.Context, clusterID string, endpoint KubeconfigEndpoint) (*AdminKubeconfig, error) {
	if clusterID == "" {
		return nil, invalidRequest(OpGetAdminKubeconfig, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	if !endpoint.valid() {
		return nil, invalidRequest(OpGetAdminKubeconfig, fmt.Sprintf("the endpoint type %q is not supported; pass %q (IBM's default), %q or %q",
			endpoint, KubeconfigEndpointDefault, KubeconfigEndpointPrivate, KubeconfigEndpointVPE))
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.GET).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/getKubeconfig", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetAdminKubeconfig, err)
	}
	builder.AddQuery("cluster", clusterID)
	builder.AddQuery("admin", "true")
	// format=json returns the admin client certificate and key inline (observed on IBM Cloud;
	// assumptions.AdminKubeconfigFormat).
	builder.AddQuery("format", "json")
	if endpoint != KubeconfigEndpointDefault {
		builder.AddQuery("endpointType", string(endpoint))
	}
	builder.AddHeader("Accept", "application/json")
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetAdminKubeconfig, err)
	}
	request.Header.Set("User-Agent", s.userAgent)
	if err := s.sdk.Service.Options.Authenticator.Authenticate(request); err != nil {
		return nil, authenticationError(OpGetAdminKubeconfig, err)
	}
	response, err := s.sdk.Service.GetHTTPClient().Do(request)
	if err != nil {
		return nil, callError(OpGetAdminKubeconfig, tracker, nil, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxKubeconfigBytes+1))
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: reading IBM's answer: %w", OpGetAdminKubeconfig, err)
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nil, newAPIError(OpGetAdminKubeconfig, errorResponse(response, body))
	}
	if len(body) > maxKubeconfigBytes {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's answer exceeds %d bytes; refusing it", OpGetAdminKubeconfig, maxKubeconfigBytes)
	}
	return parseAdminKubeconfig(body)
}

// errorResponse wraps a non-2xx answer of the compat path that bypasses BaseService.Request into the
// DetailedResponse shape newAPIError reads: a JSON object body goes into Result, as go-sdk-core does.
//
// Parameters:
//   - response is the answer.
//   - body is its (capped) body.
func errorResponse(response *http.Response, body []byte) *core.DetailedResponse {
	detailed := &core.DetailedResponse{StatusCode: response.StatusCode, Headers: response.Header}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err == nil {
		detailed.Result = decoded
	}
	return detailed
}

// parseAdminKubeconfig extracts the server, CA, client certificate and key of the current context from IBM's admin
// kubeconfig. No error quotes body: it holds a private key. body is IBM's JSON kubeconfig.
func parseAdminKubeconfig(body []byte) (*AdminKubeconfig, error) {
	config, err := clientcmd.Load(body)
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's answer (%d bytes) is not a kubeconfig", OpGetAdminKubeconfig, len(body))
	}
	cluster, user, err := currentClusterAndUser(config)
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's admin kubeconfig %w", OpGetAdminKubeconfig, err)
	}
	if user.Token != "" || user.TokenFile != "" || user.Exec != nil || user.AuthProvider != nil || user.Username != "" || user.Password != "" {
		// The admin client certificate is the only credential CAPIBM ever stores; never a token, plugin or OAuth path.
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's admin kubeconfig authenticates with a token, an exec plugin, an auth provider or a password; CAPIBM accepts only the admin client certificate", OpGetAdminKubeconfig)
	}
	if len(user.ClientCertificateData) == 0 || len(user.ClientKeyData) == 0 {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's admin kubeconfig has no client-certificate-data and client-key-data; CAPIBM needs IBM's admin client certificate", OpGetAdminKubeconfig)
	}
	if cluster.Server == "" {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's admin kubeconfig has no server", OpGetAdminKubeconfig)
	}
	if cluster.InsecureSkipTLSVerify {
		return nil, fmt.Errorf("kubernetesservice: %s: IBM's admin kubeconfig disables TLS verification; CAPIBM never connects insecurely", OpGetAdminKubeconfig)
	}
	admin := &AdminKubeconfig{
		Server:         cluster.Server,
		CertificatePEM: user.ClientCertificateData,
		KeyPEM:         user.ClientKeyData,
	}
	if len(cluster.CertificateAuthorityData) > 0 {
		admin.CertificateAuthorityPEM = cluster.CertificateAuthorityData
	}
	return admin, nil
}

// currentClusterAndUser returns the cluster and user of config's current context. When current-context is empty and
// config has exactly one context, that context is used: IBM's answer was observed with one context but no
// current-context, and a single context is unambiguous. The error completes the sentence "IBM's admin kubeconfig ...".
func currentClusterAndUser(config *clientcmdapi.Config) (*clientcmdapi.Cluster, *clientcmdapi.AuthInfo, error) {
	contextName := config.CurrentContext
	if contextName == "" && len(config.Contexts) == 1 {
		for name := range config.Contexts {
			contextName = name
		}
	}
	kubeContext, ok := config.Contexts[contextName]
	if contextName == "" || !ok || kubeContext == nil {
		return nil, nil, fmt.Errorf("has no usable current context (current-context %q, %d contexts)", config.CurrentContext, len(config.Contexts))
	}
	cluster, ok := config.Clusters[kubeContext.Cluster]
	if !ok || cluster == nil {
		return nil, nil, fmt.Errorf("context %q names cluster %q, which it does not contain", contextName, kubeContext.Cluster)
	}
	user, ok := config.AuthInfos[kubeContext.AuthInfo]
	if !ok || user == nil {
		return nil, nil, fmt.Errorf("context %q names user %q, which it does not contain", contextName, kubeContext.AuthInfo)
	}
	return cluster, user, nil
}

// caCertificateResponse is the body of GET /v2/getCACert, as observed on IBM Cloud.
type caCertificateResponse struct {
	// CACert is the base64-encoded PEM CA bundle.
	CACert string `json:"caCert"`
	// RotatedAt is IBM's rotation marker; kept raw because only the key, not the type of its value, was observed.
	RotatedAt json.RawMessage `json:"rotatedAt"`
}

// GetCACertificate implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK has no getCACert operation. Delete when the SDK adds getCACert;
// callers do not change.
//
// The answer holds no credential, so it goes through BaseService.Request like every SDK call. No X-Auth-Resource-Group
// is sent: observed on IBM Cloud on every e2e lane (2026-11-17 to 2026-11-27, clusters of a resource group other than
// the account's default), IBM finds the cluster by its ID without the header.
func (s *Service) GetCACertificate(ctx context.Context, clusterID string) (*CACertificate, error) {
	if clusterID == "" {
		return nil, invalidRequest(OpGetCACertificate, "the cluster ID is empty; pass the IBM cluster ID")
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.GET).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/getCACert", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetCACertificate, err)
	}
	builder.AddQuery("cluster", clusterID)
	builder.AddHeader("Accept", "application/json")
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetCACertificate, err)
	}
	var answer caCertificateResponse
	response, err := s.sdk.Service.Request(request, &answer)
	if err != nil {
		return nil, callError(OpGetCACertificate, tracker, response, err)
	}
	certificatePEM, err := decodeCACert(answer.CACert)
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: %w", OpGetCACertificate, err)
	}
	return &CACertificate{PEM: certificatePEM, RotatedAt: rawText(answer.RotatedAt)}, nil
}

// caRotationBody is the body of POST /v2/createCA and POST /v2/rotateCACert: the cluster ID only, as IBM's CLI plugin
// sends it (container-service plugin 1.0.905, requests.CreateCACert and requests.RotateCACerts) and as IBM accepted it
// (observed on IBM Cloud 2026-11-26).
type caRotationBody struct {
	Cluster string `json:"cluster"`
}

// CreateCA implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK (and IBM's published API specification) has no createCA
// operation; IBM's CLI runs it for `ibmcloud ks cluster ca create`. Delete when the SDK adds it; callers do not change.
//
// POST /v2/createCA {"cluster": "<ID>"} with X-Auth-Resource-Group. Observed on IBM Cloud 2026-11-26 (IKS 1.36 and ROKS
// 4.22 in eu-de, requests with the header): 201 with an empty body, and getCluster's caCertRotationStatus showed
// create_in_progress two seconds later; 404 G0004 for a cluster ID IBM does not know. Observed on IBM Cloud 2026-11-27
// (IKS 1.36 in eu-de, a cluster of a resource group other than the account's default): without the header IBM answers
// 404 A0006 for that existing cluster, so resourceGroupID is required (requireResourceGroup). The answer holds no
// credential, so the request goes through BaseService.Request like every SDK call, without retries (NewService disables
// them): a resent create is what the control plane's request record controls itself.
func (s *Service) CreateCA(ctx context.Context, clusterID, resourceGroupID string) error {
	return s.postCARotation(ctx, OpCreateCA, "/v2/createCA", clusterID, resourceGroupID)
}

// RotateCACertificate implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK (and IBM's published API specification) has no rotateCACert
// operation; IBM's CLI runs it for `ibmcloud ks cluster ca rotate`. Delete when the SDK adds it; callers do not change.
//
// POST /v2/rotateCACert {"cluster": "<ID>"} with X-Auth-Resource-Group. Observed on IBM Cloud 2026-11-26 (IKS 1.36 and
// ROKS 4.22 in eu-de, requests with the header): 204 with an empty body once every worker of the cluster had been
// replaced after the new CA was created, and getCluster showed rotating two seconds later; before that 400 Effc1
// (ClassWorkersNotReplaced), which changed nothing. The header is required as for CreateCA: the rotate was never sent
// without it, and its sibling createCA does not find a cluster outside the account's default resource group without
// it. Sent through BaseService.Request without retries, as CreateCA.
func (s *Service) RotateCACertificate(ctx context.Context, clusterID, resourceGroupID string) error {
	return s.postCARotation(ctx, OpRotateCACertificate, "/v2/rotateCACert", clusterID, resourceGroupID)
}

// requireResourceGroup refuses, before any request, a call that IBM may resolve through the targeted resource group
// when resourceGroupID is empty. Observed on IBM Cloud 2026-11-27 (createCA for an existing IKS 1.36 cluster of a
// resource group other than the account's default, eu-de): without X-Auth-Resource-Group IBM answered 404 A0006 ("The
// specified cluster could not be found. If applicable, make sure that you target the correct resource group or
// region."), an answer that reads like a deleted cluster; the refusal names the missing input instead. A cluster of the
// default resource group may not need the header, but CAPIBM always knows the cluster's group (the
// IBMCloudManagedCluster requires it), so a missing value is a caller's bug, never a choice. The message is shared by
// every operation that calls this (createCA, rotateCACert, setWorkerPoolOperatingSystem), so it states only what was
// observed, IBM's A0006 to createCA, and never that the refused operation itself needs the header: for rotateCACert and
// setWorkerPoolOperatingSystem that is not yet verified (see their docs).
//
// Parameters:
//   - op is the operation, for the error.
//   - resourceGroupID is the value the caller passes for X-Auth-Resource-Group.
func requireResourceGroup(op Operation, resourceGroupID string) error {
	if resourceGroupID == "" {
		return invalidRequest(op, "the resource group ID is empty; pass spec.resourceGroup.id of the IBMCloudManagedCluster, "+
			"which CAPIBM sends as X-Auth-Resource-Group so that IBM finds the cluster (IBM answered createCA without the "+
			"header with 404 A0006 for a cluster outside the account's default resource group)")
	}
	return nil
}

// postCARotation sends one CA rotation request, a POST of {"cluster": clusterID} to path with X-Auth-Resource-Group,
// through the SDK client's BaseService.Request, and returns nil for any 2xx answer (IBM answers createCA with 201 and
// rotateCACert with 204, both with an empty body, which is not decoded).
//
// Parameters:
//   - ctx carries the deadline.
//   - op is the operation, for errors and Classify.
//   - path is the request path below the service URL.
//   - clusterID is the IBM cluster ID; an empty one is refused without a request.
//   - resourceGroupID is the cluster's resource group (spec.resourceGroup.id of the IBMCloudManagedCluster), sent as
//     X-Auth-Resource-Group; an empty one is refused without a request (requireResourceGroup).
func (s *Service) postCARotation(ctx context.Context, op Operation, path, clusterID, resourceGroupID string) error {
	if clusterID == "" {
		return invalidRequest(op, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	if err := requireResourceGroup(op, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), path, nil); err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", op, err)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	if _, err := builder.SetBodyContentJSON(caRotationBody{Cluster: clusterID}); err != nil {
		return fmt.Errorf("kubernetesservice: %s: encoding the body: %w", op, err)
	}
	request, err := builder.Build()
	if err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", op, err)
	}
	response, err := s.sdk.Service.Request(request, nil)
	if err != nil {
		return callError(op, tracker, response, err)
	}
	return nil
}

// decodeCACert decodes getCACert's caCert field: base64 of a PEM bundle whose first block is a certificate.
// encoded is the field's value.
func decodeCACert(encoded string) ([]byte, error) {
	if encoded == "" {
		return nil, fmt.Errorf("IBM's answer has no caCert")
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("IBM's caCert is not base64: %w", err)
	}
	block, _ := pem.Decode(decoded)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("IBM's caCert does not hold a PEM certificate")
	}
	return decoded, nil
}

// createWorkerPoolBody is the body of POST /v2/vpc/createWorkerPool as CAPIBM sends it. operatingSystem is sent only
// when IBMCloudManagedMachinePool spec.operatingSystem is set; without it IBM applies its default for the cluster
// version (observed on IBM Cloud: UBUNTU_24_64 on IKS 1.36, RHCOS on ROKS 4.21). IBM's swagger
// (v2VPCCreateWorkerPoolRequest) documents the field; the pinned SDK's VpcCreateWorkerPoolOptions has none, one more
// reason this body is the compat function's own. Not yet verified against IBM Cloud with an explicit value: default, the
// field as the swagger documents it (the IKS e2e lane sends UBUNTU_24_64); fallback, IBM's 400 is reported with
// spec.operatingSystem among the fields to check.
type createWorkerPoolBody struct {
	Cluster         string                 `json:"cluster"`
	Name            string                 `json:"name"`
	Flavor          string                 `json:"flavor"`
	VPCID           string                 `json:"vpcID"`
	WorkerCount     int64                  `json:"workerCount"`
	Zones           []createWorkerPoolZone `json:"zones"`
	Entitlement     string                 `json:"entitlement,omitempty"`
	OperatingSystem string                 `json:"operatingSystem,omitempty"`
}

// createWorkerPoolZone is one zone of createWorkerPoolBody, with the subnet the SDK's Zone model lacks.
type createWorkerPoolZone struct {
	ID       string `json:"id"`
	SubnetID string `json:"subnetID"`
}

// createWorkerPoolResponse is the 201 body of createWorkerPool (swagger CreateWorkerpoolResponse).
type createWorkerPoolResponse struct {
	WorkerPoolID string `json:"workerPoolID"`
}

// CreateWorkerPool implements KubernetesService. It validates req and sends nothing when req is invalid.
//
// COMPAT(container-services-go-sdk@61af133): the Zone of VpcCreateWorkerPool has no subnetID, so the SDK cannot
// create a pool with its zones and subnets in one call, and VpcCreateWorkerPoolOptions has no operatingSystem. Delete
// when VpcCreateWorkerPool zones carry subnetID and its options carry operatingSystem; callers do not change.
//
// The one call creates the pool in every zone and IBM provisions its workers there: observed on IBM Cloud 2026-11-17 and
// 2026-11-18 in the add-pool step of the IKS e2e lane, and a path under /v2 does not change (confirmed by the IKS API
// team, 2026-11-23). An earlier zone-less create plus one zone add per zone was kept as an inactive fallback until then
// and has been removed. No X-Auth-Resource-Group is sent: observed on IBM Cloud (the add-pool steps above and the
// CA lane's pool with operatingSystem UBUNTU_24_64 on 2026-11-27, all in a resource group other than the account's
// default), IBM finds the cluster by its ID without the header.
func (s *Service) CreateWorkerPool(ctx context.Context, req CreateWorkerPoolRequest) (string, error) {
	if err := req.validate(); err != nil {
		return "", err
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/vpc/createWorkerPool", nil); err != nil {
		return "", fmt.Errorf("kubernetesservice: %s: building the request: %w", OpCreateWorkerPool, err)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	if _, err := builder.SetBodyContentJSON(createWorkerPoolBodyFrom(req)); err != nil {
		return "", fmt.Errorf("kubernetesservice: %s: encoding the body: %w", OpCreateWorkerPool, err)
	}
	request, err := builder.Build()
	if err != nil {
		return "", fmt.Errorf("kubernetesservice: %s: building the request: %w", OpCreateWorkerPool, err)
	}
	var answer createWorkerPoolResponse
	response, err := s.sdk.Service.Request(request, &answer)
	if err != nil {
		return "", callError(OpCreateWorkerPool, tracker, response, err)
	}
	if answer.WorkerPoolID == "" {
		// Like CreateCluster: without an ID the attempt's outcome is unknown; the pool flow adopts by name.
		return "", fmt.Errorf("kubernetesservice: %s: IBM answered HTTP %d without a workerPoolID; the outcome of this create attempt is unknown", OpCreateWorkerPool, statusCode(response))
	}
	return answer.WorkerPoolID, nil
}

// createWorkerPoolBodyFrom maps a validated CreateWorkerPoolRequest to the wire body.
func createWorkerPoolBodyFrom(req CreateWorkerPoolRequest) createWorkerPoolBody {
	zones := make([]createWorkerPoolZone, 0, len(req.Zones))
	for _, zone := range req.Zones {
		zones = append(zones, createWorkerPoolZone{ID: zone.Zone, SubnetID: zone.SubnetID})
	}
	return createWorkerPoolBody{
		Cluster:         req.ClusterID,
		Name:            req.Name,
		Flavor:          req.Flavor,
		VPCID:           req.VPCID,
		WorkerCount:     req.WorkerCountPerZone,
		Zones:           zones,
		Entitlement:     req.Entitlement,
		OperatingSystem: req.OperatingSystem,
	}
}

// outboundTrafficProtectionPath is IBM's outbound traffic protection operation (OutboundTrafficProtectionOperation of
// IBM's published spec), relative to the service URL: the spec's basePath is /global, the base of the SDK's
// DefaultServiceURL https://containers.cloud.ibm.com/global, so the request goes to
// https://containers.cloud.ibm.com/global/network/v2/outbound-traffic-protection (observed on IBM Cloud: 13
// disable-outbound-protection requests to that URL, each with the X-Auth-Resource-Group header of the cluster's
// resource group, answered 202, 2026-11-17 to 2026-11-26).
const outboundTrafficProtectionPath = "/network/v2/outbound-traffic-protection"

// IBM's operations of outboundTrafficProtectionRequest (the published spec: "Available options are
// enable-outbound-protection and disable-outbound-protection").
const (
	operationEnableOutboundProtection  = "enable-outbound-protection"
	operationDisableOutboundProtection = "disable-outbound-protection"
)

// outboundTrafficProtectionRequest is the body of POST /network/v2/outbound-traffic-protection (the published spec's
// OutboundTrafficProtectionRequest).
type outboundTrafficProtectionRequest struct {
	// Cluster is the IBM cluster ID.
	Cluster string `json:"cluster"`
	// Operation is operationEnableOutboundProtection or operationDisableOutboundProtection.
	Operation string `json:"operation"`
}

// SetOutboundTrafficProtection implements KubernetesService. It validates its arguments and sends nothing when one is
// invalid.
//
// COMPAT(container-services-go-sdk@61af133): the SDK has no method for IBM's OutboundTrafficProtectionOperation (POST
// /network/v2/outbound-traffic-protection {cluster, operation}, 202), although IBM's published spec defines it. Delete
// when the SDK has that method; callers do not change.
//
// The request carries X-Auth-Resource-Group when resourceGroupID is set, as every request observed on IBM Cloud did
// (see outboundTrafficProtectionPath) and as IBM's own Go client bluemix-go sends its target resource group, although
// IBM's published spec lists no such header for this operation. The answer holds no credential, so the request goes
// through BaseService.Request like every SDK call. IBM answers 202 with no body CAPIBM needs; any 2xx counts as
// accepted.
func (s *Service) SetOutboundTrafficProtection(ctx context.Context, clusterID, resourceGroupID, protection string) error {
	var operation string
	switch protection {
	case OutboundTrafficProtectionEnabled:
		operation = operationEnableOutboundProtection
	case OutboundTrafficProtectionDisabled:
		operation = operationDisableOutboundProtection
	}
	switch {
	case clusterID == "":
		return invalidRequest(OpSetOutboundTrafficProtection, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case operation == "":
		return invalidRequest(OpSetOutboundTrafficProtection, fmt.Sprintf("the protection %q is neither %q nor %q; pass the "+
			"value the cluster must have", protection, OutboundTrafficProtectionEnabled, OutboundTrafficProtectionDisabled))
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	builder.EnableGzipCompression = s.sdk.GetEnableGzipCompression()
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), outboundTrafficProtectionPath, nil); err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpSetOutboundTrafficProtection, err)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	if resourceGroupID != "" {
		builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	}
	if _, err := builder.SetBodyContentJSON(outboundTrafficProtectionRequest{Cluster: clusterID, Operation: operation}); err != nil {
		return fmt.Errorf("kubernetesservice: %s: encoding the body: %w", OpSetOutboundTrafficProtection, err)
	}
	request, err := builder.Build()
	if err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpSetOutboundTrafficProtection, err)
	}
	response, err := s.sdk.Service.Request(request, nil)
	if err != nil {
		return callError(OpSetOutboundTrafficProtection, tracker, response, err)
	}
	return nil
}

// rawText returns a JSON value as text: a string without quotes, null or nothing as "", anything else as its JSON
// text. raw is the undecoded value.
func rawText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var text string
	if err := json.Unmarshal(trimmed, &text); err == nil {
		return text
	}
	return string(trimmed)
}

// setWorkerPoolOperatingSystemBody is the body of POST /v2/setWorkerPoolOperatingSystem (swagger
// SetWorkerPoolOperatingSystem).
type setWorkerPoolOperatingSystemBody struct {
	Cluster         string `json:"cluster"`
	WorkerPool      string `json:"workerPool"`
	OperatingSystem string `json:"operatingSystem"`
}

// SetWorkerPoolOperatingSystem implements KubernetesService. It validates its arguments and sends nothing when one is
// invalid.
//
// COMPAT(container-services-go-sdk@61af133): the SDK has no setWorkerPoolOperatingSystem operation, although IBM's
// swagger has it (v2SetWorkerPoolOperatingSystem) and IBM's CLI offers it (ibmcloud ks worker-pool operating-system
// set). Delete when the SDK adds the operation; callers do not change.
//
// IBM's answer has no body CAPIBM reads (swagger: 202 without a schema), so the request goes through
// BaseService.Request with no result, like the SDK's own POSTs without an answer body (V2ResizeWorkerPool). Not yet
// verified against IBM Cloud (no live change of a pool's operating system was made): default, the swagger's 202 and its
// documented 400, 403 and 404; fallback, Classify maps any 403 to ClassOperatingSystemChangeRefused and the caller
// reports IBM's text, so an answer of another shape still reaches the operator.
//
// The request carries X-Auth-Resource-Group, and an empty resourceGroupID is refused without a request
// (requireResourceGroup). Not yet verified against IBM Cloud whether this operation needs the header: default, sent,
// because createCA, the other cluster-scoped POST without an SDK method, answered 404 A0006 without it for an existing
// cluster outside the account's default resource group (observed on IBM Cloud 2026-11-27), and IBM's recovery text for
// A0006 tells CLI users to target the cluster's resource group; fallback, should IBM not need it, the header changes
// nothing: the raw API probes of 2026-11-16 to 2026-11-26 sent it on every request, including requests of operations
// that also work without it (createWorkerPool, replaceWorker, getKubeconfig), and IBM accepted them all.
func (s *Service) SetWorkerPoolOperatingSystem(ctx context.Context, clusterID, resourceGroupID, poolID, operatingSystem string) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpSetWorkerPoolOperatingSystem, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case poolID == "":
		return invalidRequest(OpSetWorkerPoolOperatingSystem, "the pool ID is empty; pass the ID of a pool that ListWorkerPools returned")
	}
	if err := requireResourceGroup(OpSetWorkerPoolOperatingSystem, resourceGroupID); err != nil {
		return err
	}
	if problem := operatingSystemProblem("the operating system", operatingSystem, false); problem != "" {
		return invalidRequest(OpSetWorkerPoolOperatingSystem, problem)
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/setWorkerPoolOperatingSystem", nil); err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpSetWorkerPoolOperatingSystem, err)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	body := setWorkerPoolOperatingSystemBody{Cluster: clusterID, WorkerPool: poolID, OperatingSystem: operatingSystem}
	if _, err := builder.SetBodyContentJSON(body); err != nil {
		return fmt.Errorf("kubernetesservice: %s: encoding the body: %w", OpSetWorkerPoolOperatingSystem, err)
	}
	request, err := builder.Build()
	if err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpSetWorkerPoolOperatingSystem, err)
	}
	response, err := s.sdk.Service.Request(request, nil)
	if err != nil {
		return callError(OpSetWorkerPoolOperatingSystem, tracker, response, err)
	}
	return nil
}
