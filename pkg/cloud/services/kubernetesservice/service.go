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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/IBM-Cloud/container-services-go-sdk/common"
	"github.com/IBM-Cloud/container-services-go-sdk/kubernetesserviceapiv1"
	"github.com/IBM/go-sdk-core/v5/core"
)

// DefaultUserAgent is the User-Agent sent when ServiceOptions.UserAgent is empty, so that IBM never sees the SDK's
// generic "go-sdk-template" product token from CAPIBM.
const DefaultUserAgent = "cluster-api-provider-ibmcloud"

// providerVPCGen2 is the only cluster provider CAPIBM creates: VPC Gen2, never classic infrastructure or Satellite.
const providerVPCGen2 = "vpc-gen2"

var _ KubernetesService = &Service{}

// ServiceOptions configures NewService. Every field is explicit; NewService never reads the environment or falls back
// to a global authenticator.
type ServiceOptions struct {
	// URL is the base URL of the IBM Cloud Kubernetes Service API, for example https://containers.cloud.ibm.com/global
	// or a private regional endpoint. It goes to the SDK as it is, as with CAPIBM's other IBM clients; empty selects the
	// SDK's default, kubernetesserviceapiv1.DefaultServiceURL.
	URL string
	// Authenticator signs every request. Required. The client builder passes its delegating identityAuthenticator.
	Authenticator core.Authenticator
	// RateLimiter is waited on before every request; the builder passes the one process-wide limiter. Required.
	RateLimiter RequestLimiter
	// HTTPTimeout bounds each request, including the limiter wait. Required, > 0.
	HTTPTimeout time.Duration
	// UserAgent is sent on every request, for example "cluster-api-provider-ibmcloud/<version>". Optional;
	// DefaultUserAgent when empty.
	UserAgent string
}

// Service implements KubernetesService on the IBM Cloud Kubernetes Service API. Create it with NewService.
type Service struct {
	// sdk is the generated SDK client; its BaseService carries the URL, the authenticator, the limited HTTP client
	// and the User-Agent default header, which the compat functions reuse.
	sdk *kubernetesserviceapiv1.KubernetesServiceApiV1
	// userAgent is the User-Agent of every request; the compat path that bypasses BaseService.Request sets it itself.
	userAgent string
	// vpcsShapeLogged makes decodeVPCIDs log a vpcs it cannot read once per Service.
	vpcsShapeLogged sync.Once
}

// NewService validates opts and builds the client. It makes no request.
//
// It builds the SDK client with kubernetesserviceapiv1.NewKubernetesServiceApiV1 (never the UsingExternalConfig
// variant, which reads the environment), installs an http.Client{Timeout} whose transport waits on RateLimiter, and
// leaves SDK retries disabled (go-sdk-core would also retry POSTs). UserAgent is installed with
// BaseService.SetDefaultHeaders: every generated SDK method hard-sets "User-Agent: go-sdk-template-0.0.1 (...)"
// (SDK common/headers.go:40-45), BaseService.UserAgent is added only when the header is absent, and Request()
// applies the default headers with Header.Set, which overrides the SDK value (go-sdk-core v5.25.3
// base_service.go:361-380). The compat path that bypasses Request() sets the same header itself.
//
// Parameters:
//   - opts are the URL, authenticator, limiter, timeout and User-Agent; see ServiceOptions.
func NewService(opts ServiceOptions) (*Service, error) {
	return newService(opts, newBaseTransport())
}

// newService is NewService with an injectable network transport, so that tests can talk to an httptest TLS server.
//
// Parameters:
//   - opts are validated as in NewService.
//   - base is the transport below the limiter.
func newService(opts ServiceOptions, base http.RoundTripper) (*Service, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	sdk, err := kubernetesserviceapiv1.NewKubernetesServiceApiV1(&kubernetesserviceapiv1.KubernetesServiceApiV1Options{
		URL:           opts.URL,
		Authenticator: opts.Authenticator,
	})
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: building the IBM Cloud Kubernetes Service SDK client for %s: %w", opts.URL, err)
	}
	userAgent := opts.UserAgent
	if userAgent == "" {
		userAgent = DefaultUserAgent
	}
	// Retries are off by default; disabling them explicitly documents the decision. go-sdk-core retries POSTs too, and
	// a resent createCluster or createWorkerPool is exactly what the create flow must control itself.
	sdk.Service.DisableRetries()
	sdk.Service.SetHTTPClient(newHTTPClient(opts.HTTPTimeout, opts.RateLimiter, base))
	sdk.Service.SetUserAgent(userAgent)
	sdk.Service.SetDefaultHeaders(http.Header{"User-Agent": []string{userAgent}})
	return &Service{sdk: sdk, userAgent: userAgent}, nil
}

// validate checks the authenticator, the limiter, the timeout and the User-Agent of o and returns one error that names
// each invalid field and the accepted form. The URL is not checked: it goes to the SDK as it is.
func (o ServiceOptions) validate() error {
	var errs []error
	if core.IsNil(o.Authenticator) {
		errs = append(errs, errors.New("kubernetesservice: ServiceOptions.Authenticator is nil; pass the authenticator of the resolved identity (NewService never falls back to the environment)"))
	}
	if core.IsNil(o.RateLimiter) {
		errs = append(errs, errors.New("kubernetesservice: ServiceOptions.RateLimiter is nil; pass the process-wide limiter (for example a *rate.Limiter from --containers-api-qps and --containers-api-burst)"))
	}
	if o.HTTPTimeout <= 0 {
		errs = append(errs, fmt.Errorf("kubernetesservice: ServiceOptions.HTTPTimeout is %s; pass a positive duration, for example 30s", o.HTTPTimeout))
	}
	if strings.ContainsAny(o.UserAgent, "\r\n") {
		errs = append(errs, errors.New("kubernetesservice: ServiceOptions.UserAgent contains a line break; pass a single-line product token such as cluster-api-provider-ibmcloud/<version>"))
	}
	return errors.Join(errs...)
}

// GetCluster implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK's GetClusterResponse has no virtualPrivateEndpointURL,
// outboundTrafficProtection, secureByDefault, networkPlugin or vpcs, although IBM's getCluster answer carries all five
// (observed on IBM Cloud in every captured answer, IKS and ROKS: virtualPrivateEndpointURL "" until the control plane
// is deployed, outboundTrafficProtection "enabled" or "disabled", secureByDefault "enabled", networkPlugin "Calico",
// vpcs a list of VPC IDs from the first answer on), and VpcGetClusterWithContext discards the raw answer. IBM's
// published spec lacks the last four on GetClusterResponse as well (only the unreferenced
// VirtualPrivateCloudSingleClusterCommon defines outboundTrafficProtection and secureByDefault; the swagger of
// 2026-11-17 documents neither virtualPrivateEndpointURL nor vpcs), so a regenerated SDK needs that spec fix first. So
// GetCluster sends the SDK's own request (GET /v2/vpc/getCluster with the SDK's headers, the cluster query and
// X-Auth-Resource-Group) through the SDK client's BaseService.Request into raw JSON, decodes it with the SDK's own
// UnmarshalGetClusterResponse, and reads the four string fields the way the SDK reads its other fields and vpcs (a list
// of strings, leniently: decodeVPCIDs) from the same answer. Delete when GetClusterResponse carries all five (IBM's SDK
// team delivers the fields CAPIBM needs):
// VpcGetClusterWithContext then gives everything again; callers do not change.
//
// Every lookup, by ID or by name, carries the cluster's resource group as X-Auth-Resource-Group, and an empty
// resourceGroupID is refused without a request (requireResourceGroup): IBM needs the header on every request that names
// a cluster, Confirmed by the IKS API team (2026-11-28), and a lookup by name is scoped by it. IBM answers 404 both for
// a cluster that is gone (observed on IBM Cloud 2026-11-17, IKS 1.36 in eu-de: G0004 for a deleted cluster, with the
// header) and for one it does not find in the resource group the request names (observed on IBM Cloud 2026-11-29, eu-de,
// IKS 1.36.5_1537 cx2.2x4: G0004 with the same type and description for a live cluster asked for with a resource group
// the credentials cannot see), so a ClassNotFound alone never proves that a cluster is gone;
// the callers decide that (DecideBinding and the delete flows' confirmations).
func (s *Service) GetCluster(ctx context.Context, idOrName, resourceGroupID string) (*Cluster, error) {
	if idOrName == "" {
		return nil, invalidRequest(OpGetCluster, "the cluster ID or name is empty; pass the IBM cluster ID, or its name for a lookup")
	}
	if err := requireResourceGroup(OpGetCluster, resourceGroupID); err != nil {
		return nil, err
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.GET).WithContext(ctx)
	builder.EnableGzipCompression = s.sdk.GetEnableGzipCompression()
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/vpc/getCluster", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetCluster, err)
	}
	for name, value := range common.GetSdkHeaders("kubernetes_service_api", "V1", "VpcGetCluster") {
		builder.AddHeader(name, value)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	builder.AddQuery("cluster", idOrName)
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpGetCluster, err)
	}
	var raw map[string]json.RawMessage
	response, err := s.sdk.Service.Request(request, &raw)
	if err != nil {
		return nil, callError(OpGetCluster, tracker, response, err)
	}
	if raw == nil {
		return nil, emptyAnswer(OpGetCluster, response)
	}
	var result *kubernetesserviceapiv1.GetClusterResponse
	if err := core.UnmarshalModel(raw, "", &result, kubernetesserviceapiv1.UnmarshalGetClusterResponse); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: decoding IBM's answer: %w", OpGetCluster, err)
	}
	if result == nil {
		return nil, emptyAnswer(OpGetCluster, response)
	}
	cluster := clusterFromSDK(result)
	// The fields the SDK model lacks, read the way the SDK reads its own: a string, or nothing.
	for key, target := range map[string]*string{
		"virtualPrivateEndpointURL": &cluster.VirtualPrivateEndpointURL,
		"outboundTrafficProtection": &cluster.OutboundTrafficProtection,
		"secureByDefault":           &cluster.SecureByDefault,
		"networkPlugin":             &cluster.NetworkPlugin,
	} {
		var value *string
		if err := core.UnmarshalPrimitive(raw, key, &value); err != nil {
			return nil, fmt.Errorf("kubernetesservice: %s: decoding IBM's answer: %w", OpGetCluster, err)
		}
		*target = core.StringNilMapper(value)
	}
	cluster.VPCIDs = s.decodeVPCIDs(ctx, raw, cluster.ID)
	return cluster, nil
}

// decodeVPCIDs reads getCluster's vpcs, the IDs of the cluster's VPCs, which neither the SDK model nor IBM's swagger
// documents (the COMPAT decode of GetCluster). Unlike the fields the SDK models, it decodes leniently: vpcs absent,
// null, or of another shape than a list of strings (a string, a list of objects or numbers) all return nil, never an
// error. Only binding row 6 reads the field, and nil fails safe there (row 6 does not bind, row 7 reports the cluster
// and changes nothing), while a decode error would fail every GetCluster of every Cluster, Default ones and clusters
// being deleted too, as a transient error retried forever without a usable condition. The first answer of another
// shape is logged once per Service (one per identity and region, as the client builder caches it) with the JSON type
// IBM sent, so that a change of IBM's shape is noticed without a log line at every reconcile.
//
// Parameters:
//   - ctx carries the reconcile's logger (logr.FromContextOrDiscard).
//   - raw is IBM's getCluster answer as decoded JSON fields.
//   - clusterID is the cluster's ID, for the log line.
func (s *Service) decodeVPCIDs(ctx context.Context, raw map[string]json.RawMessage, clusterID string) []string {
	var vpcIDs []string
	if err := core.UnmarshalPrimitive(raw, "vpcs", &vpcIDs); err != nil {
		s.vpcsShapeLogged.Do(func() {
			logr.FromContextOrDiscard(ctx).Info("IBM's getCluster answer carries vpcs in a shape CAPIBM cannot read; CAPIBM "+
				"treats the cluster as reporting no VPC, so binding row 6 does not adopt it", "ibmCluster", clusterID,
				"jsonType", jsonType(raw["vpcs"]), "error", err.Error())
		})
		return nil
	}
	return vpcIDs
}

// jsonType names the JSON type of a raw value for a log line: object, array, string, boolean, null or number, and
// "absent" for no value. raw is the value as IBM sent it.
func jsonType(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "absent"
	}
	switch trimmed[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	default:
		return "number"
	}
}

// CreateCluster implements KubernetesService. It validates req and sends nothing when req is invalid.
//
// COMPAT(container-services-go-sdk@61af133): VpcCreateClusterOptions lacks disableOutboundTrafficProtection,
// securityGroupIDs and networkPlugin, and its VPCCreateClusterWorkerPool lacks operatingSystem, although IBM's
// published spec defines all four on VPCCreateCluster (POST /v2/vpc/createCluster) and IBM's API accepts
// disableOutboundTrafficProtection (observed on IBM Cloud 2026-11-25 and 2026-11-26). Delete when
// VpcCreateClusterOptions carries all four: VpcCreateClusterWithContext with createClusterOptions plus the new options
// fields then sends the same request; callers do not change.
//
// So CreateCluster sends the SDK's own request: POST /v2/vpc/createCluster with the SDK's headers
// (GetSdkHeaders("kubernetes_service_api", "V1", "VpcCreateCluster"), Accept, Content-Type, X-Auth-Resource-Group), the
// SDK's gzip setting, and the body map that VpcCreateClusterWithContext builds from VpcCreateClusterOptions
// (createClusterOptions stays the source of every key the SDK knows), plus the keys the SDK cannot send
// (createClusterBody). The request goes through BaseService.Request into raw JSON and is decoded with the SDK's own
// UnmarshalCreateClusterResponse, so the answer, its non_critical_errors included, maps exactly as before.
// TestCreateClusterMatchesTheSDKRequest compares this request with the SDK's.
func (s *Service) CreateCluster(ctx context.Context, req CreateClusterRequest) (*CreateClusterResult, error) {
	if err := req.validate(); err != nil {
		return nil, err
	}
	ctx, tracker := trackCall(ctx)
	options := createClusterOptions(req)
	builder := core.NewRequestBuilder(core.POST).WithContext(ctx)
	builder.EnableGzipCompression = s.sdk.GetEnableGzipCompression()
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/vpc/createCluster", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpCreateCluster, err)
	}
	for name, value := range common.GetSdkHeaders("kubernetes_service_api", "V1", "VpcCreateCluster") {
		builder.AddHeader(name, value)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("Content-Type", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", core.StringNilMapper(options.XAuthResourceGroup))
	if _, err := builder.SetBodyContentJSON(createClusterBody(options, req)); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: encoding the body: %w", OpCreateCluster, err)
	}
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpCreateCluster, err)
	}
	var raw map[string]json.RawMessage
	response, err := s.sdk.Service.Request(request, &raw)
	if err != nil {
		return nil, callError(OpCreateCluster, tracker, response, err)
	}
	var result *kubernetesserviceapiv1.CreateClusterResponse
	if raw != nil {
		if err := core.UnmarshalModel(raw, "", &result, kubernetesserviceapiv1.UnmarshalCreateClusterResponse); err != nil {
			// The create may have succeeded: an answer CAPIBM cannot read leaves the attempt's outcome unknown, like a
			// 201 without an ID below.
			return nil, fmt.Errorf("kubernetesservice: %s: IBM answered HTTP %d with a body CAPIBM cannot decode (%v); the "+
				"outcome of this create attempt is unknown", OpCreateCluster, statusCode(response), err)
		}
	}
	if result == nil || core.StringNilMapper(result.ClusterID) == "" {
		// A success without an ID cannot be bound to this attempt; reporting it as an error that Classify treats as
		// transient keeps the attempt's outcome unknown, so the binding rules resolve it by name.
		return nil, fmt.Errorf("kubernetesservice: %s: IBM answered HTTP %d without a clusterID; the outcome of this create attempt is unknown", OpCreateCluster, statusCode(response))
	}
	return createClusterResult(result), nil
}

// DeleteCluster implements KubernetesService. It validates its arguments and sends nothing when one is invalid.
//
// COMPAT(container-services-go-sdk@61af133): RemoveClusterOptions has no deleteOpenShiftRegistryCOSBucket, although
// IBM's published API description has that query parameter on the same operation (RemoveCluster, DELETE
// /v1/clusters/{idOrName}). So DeleteCluster sends the SDK's own RemoveCluster request, rebuilt as
// RemoveClusterWithContext builds it (the idOrName path parameter, the SDK headers of RemoveCluster,
// X-Auth-Resource-Group, deleteResources), plus deleteOpenShiftRegistryCOSBucket when options carry a registry bucket
// choice, through the SDK client's BaseService.Request, which keeps the URL, the authenticator, the User-Agent, the
// limited transport, the SDK's retries (off) and the error model. Without a registry bucket choice (a control plane
// that names no registry bucket, or a bucket to keep, which is sent as IBM's default, no parameter) the request is the
// SDK's own, header for header (TestDeleteClusterMatchesTheSDKRequest). Delete when RemoveClusterOptions carries
// DeleteOpenShiftRegistryCOSBucket: RemoveClusterWithContext then sends it; callers do not change.
//
// The request carries the cluster's resource group as X-Auth-Resource-Group, and an empty resourceGroupID is refused
// without a request (requireResourceGroup): IBM needs the header on every request that names a cluster, Confirmed by
// the IKS API team (2026-11-28).
func (s *Service) DeleteCluster(ctx context.Context, clusterID, resourceGroupID string, options DeleteClusterOptions) error {
	if clusterID == "" {
		return invalidRequest(OpDeleteCluster, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane (CAPIBM never deletes by name)")
	}
	if err := requireResourceGroup(OpDeleteCluster, resourceGroupID); err != nil {
		return err
	}
	if err := options.validate(); err != nil {
		return err
	}
	// deleteResources is always sent, never left to IBM's default, so that the request says what happens to the data;
	// deleteOpenShiftRegistryCOSBucket only when the caller chose a value for it (NoRegistryBucket sends none: IBM's
	// default then keeps a ROKS registry bucket, the default that the IBM Cloud CLI asks for with false). validate has
	// checked both.
	deleteResources, _ := options.PersistentStorage.deleteResources()
	deleteBucket, sendBucket, _ := options.RegistryBucket.deleteOpenShiftRegistryCOSBucket()
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.DELETE).WithContext(ctx)
	builder.EnableGzipCompression = s.sdk.GetEnableGzipCompression()
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v1/clusters/{idOrName}",
		map[string]string{"idOrName": clusterID}); err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpDeleteCluster, err)
	}
	for name, value := range common.GetSdkHeaders("kubernetes_service_api", "V1", "RemoveCluster") {
		builder.AddHeader(name, value)
	}
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	builder.AddQuery("deleteResources", deleteResources)
	if sendBucket {
		builder.AddQuery("deleteOpenShiftRegistryCOSBucket", deleteBucket)
	}
	request, err := builder.Build()
	if err != nil {
		return fmt.Errorf("kubernetesservice: %s: building the request: %w", OpDeleteCluster, err)
	}
	response, err := s.sdk.Service.Request(request, nil)
	if err != nil {
		return callError(OpDeleteCluster, tracker, response, err)
	}
	return nil
}

// ListClusters implements KubernetesService with the SDK's VpcGetClusters (GET /v2/vpc/getClusters?provider=vpc-gen2).
// XAuthResourceGroup stays nil, so no X-Auth-Resource-Group is sent: the request names no cluster, and IBM's API
// description of the call says that without the header "all the clusters in the account that you have access to are
// listed", which is what the caller needs (a cluster of every resource group). Location stays nil, so IBM lists every
// location. A cluster IBM lists without an ID is dropped: no caller can match it.
func (s *Service) ListClusters(ctx context.Context) ([]ListedCluster, error) {
	ctx, tracker := trackCall(ctx)
	result, response, err := s.sdk.VpcGetClustersWithContext(ctx, &kubernetesserviceapiv1.VpcGetClustersOptions{
		Provider: core.StringPtr(providerVPCGen2),
	})
	if err != nil {
		return nil, callError(OpListClusters, tracker, response, err)
	}
	clusters := make([]ListedCluster, 0, len(result))
	for i := range result {
		listed := ListedCluster{
			ID:              core.StringNilMapper(result[i].ID),
			Name:            core.StringNilMapper(result[i].Name),
			ResourceGroupID: core.StringNilMapper(result[i].ResourceGroup),
			State:           core.StringNilMapper(result[i].State),
		}
		if listed.ID == "" {
			continue
		}
		clusters = append(clusters, listed)
	}
	return clusters, nil
}

// UpdateControlPlaneVersion implements KubernetesService. resourceGroupID goes to the SDK as XAuthResourceGroup, which
// sends it as X-Auth-Resource-Group; an empty one is refused without a request (requireResourceGroup).
func (s *Service) UpdateControlPlaneVersion(ctx context.Context, clusterID, resourceGroupID, version string) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpUpdateControlPlaneVersion, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case version == "":
		return invalidRequest(OpUpdateControlPlaneVersion, `the version is empty; pass a minor such as "1.37" or "4.22_openshift"`)
	}
	if err := requireResourceGroup(OpUpdateControlPlaneVersion, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	response, err := s.sdk.V2UpdateMasterWithContext(ctx, &kubernetesserviceapiv1.V2UpdateMasterOptions{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
		Version:            core.StringPtr(version),
		// Force stays nil: it would skip IBM's own update checks, which CAPIBM relies on.
	})
	if err != nil {
		return callError(OpUpdateControlPlaneVersion, tracker, response, err)
	}
	return nil
}

// ListVersions implements KubernetesService.
func (s *Service) ListVersions(ctx context.Context) (*Versions, error) {
	ctx, tracker := trackCall(ctx)
	result, response, err := s.sdk.GetVersionsWithContext(ctx, &kubernetesserviceapiv1.GetVersionsOptions{})
	if err != nil {
		return nil, callError(OpListVersions, tracker, response, err)
	}
	if result == nil {
		return nil, emptyAnswer(OpListVersions, response)
	}
	return &Versions{
		Kubernetes: releaseVersions(result["kubernetes"]),
		OpenShift:  releaseVersions(result["openshift"]),
	}, nil
}

// ListWorkerPools implements KubernetesService with the SDK's GetWorkerPools1 (GET /v2/getWorkerPools). Every path
// under /v2 is stable (confirmed by the IKS API team, 2026-11-23), and the pool controller of the IKS and ROKS e2e lanes
// listed the pools of VPC clusters through it (observed on IBM Cloud 2026-11-17 and 2026-11-18). An earlier compat
// decoder for GET /v2/vpc/getWorkerPools was kept as an inactive fallback until then and has been removed.
// resourceGroupID goes to the SDK as XAuthResourceGroup; an empty one is refused without a request
// (requireResourceGroup).
func (s *Service) ListWorkerPools(ctx context.Context, clusterID, resourceGroupID string) ([]WorkerPool, error) {
	if clusterID == "" {
		return nil, invalidRequest(OpListWorkerPools, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	if err := requireResourceGroup(OpListWorkerPools, resourceGroupID); err != nil {
		return nil, err
	}
	ctx, tracker := trackCall(ctx)
	result, response, err := s.sdk.GetWorkerPools1WithContext(ctx, &kubernetesserviceapiv1.GetWorkerPools1Options{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
	})
	if err != nil {
		return nil, callError(OpListWorkerPools, tracker, response, err)
	}
	return workerPoolsFromSDK(result), nil
}

// ResizeWorkerPool implements KubernetesService. sizePerZone may be 0 (IBM decides whether the cluster minimum
// allows it, and answers E1437 when it does not); it must not be negative. resourceGroupID goes to the SDK as
// XAuthResourceGroup; an empty one is refused without a request (requireResourceGroup).
func (s *Service) ResizeWorkerPool(ctx context.Context, clusterID, resourceGroupID, poolID string, sizePerZone int64) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpResizeWorkerPool, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case poolID == "":
		return invalidRequest(OpResizeWorkerPool, "the pool ID is empty; pass the ID of a pool that ListWorkerPools returned")
	case sizePerZone < 0:
		return invalidRequest(OpResizeWorkerPool, fmt.Sprintf("the size per zone is %d; pass 0 or more workers per zone", sizePerZone))
	}
	if err := requireResourceGroup(OpResizeWorkerPool, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	response, err := s.sdk.V2ResizeWorkerPoolWithContext(ctx, &kubernetesserviceapiv1.V2ResizeWorkerPoolOptions{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
		Workerpool:         core.StringPtr(poolID),
		Size:               core.Int64Ptr(sizePerZone),
		// AllowSingleOpenShiftWorker stays nil: CAPIBM never asks IBM to go below the ROKS minimum.
	})
	if err != nil {
		return callError(OpResizeWorkerPool, tracker, response, err)
	}
	return nil
}

// RemoveWorkerPool implements KubernetesService. resourceGroupID goes to the SDK as XAuthResourceGroup; an empty one is
// refused without a request (requireResourceGroup).
func (s *Service) RemoveWorkerPool(ctx context.Context, clusterID, resourceGroupID, poolID string) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpRemoveWorkerPool, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case poolID == "":
		return invalidRequest(OpRemoveWorkerPool, "the pool ID is empty; pass the ID of a pool that ListWorkerPools returned")
	}
	if err := requireResourceGroup(OpRemoveWorkerPool, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	response, err := s.sdk.RemoveWorkerPool1WithContext(ctx, &kubernetesserviceapiv1.RemoveWorkerPool1Options{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
		Workerpool:         core.StringPtr(poolID),
	})
	if err != nil {
		return callError(OpRemoveWorkerPool, tracker, response, err)
	}
	return nil
}

// ListWorkers implements KubernetesService.
//
// COMPAT(container-services-go-sdk@61af133): the SDK's GetWorkerResponseLifecycle has no actualOperatingSystem and no
// desiredOperatingSystem, although IBM's spec has both (swagger GetWorkerResponseLifecycle) and IBM's getWorkers answer
// carries them (observed on IBM Cloud in every captured answer, IKS and ROKS, for example
// testdata/iks-getWorkers-deployed.json), and VpcGetWorkersWithContext discards the raw answer. So ListWorkers sends
// the SDK's own request (GET /v2/vpc/getWorkers with the SDK's headers, X-Auth-Resource-Group as the SDK sends
// XAuthResourceGroup, and the cluster and showDeleted queries) through the SDK client's BaseService.Request into raw
// JSON, decodes it with the SDK's own UnmarshalGetWorkerResponse, and reads the two lifecycle fields from the same
// answer the way the SDK reads its other fields. Delete when GetWorkerResponseLifecycle carries both fields:
// VpcGetWorkersWithContext then gives everything again; callers do not change.
//
// An empty resourceGroupID is refused without a request (requireResourceGroup): IBM needs the header on every request
// that names a cluster, Confirmed by the IKS API team (2026-11-28).
func (s *Service) ListWorkers(ctx context.Context, clusterID, resourceGroupID string) ([]Worker, error) {
	if clusterID == "" {
		return nil, invalidRequest(OpListWorkers, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	}
	if err := requireResourceGroup(OpListWorkers, resourceGroupID); err != nil {
		return nil, err
	}
	ctx, tracker := trackCall(ctx)
	builder := core.NewRequestBuilder(core.GET).WithContext(ctx)
	builder.EnableGzipCompression = s.sdk.GetEnableGzipCompression()
	if _, err := builder.ResolveRequestURL(s.sdk.Service.GetServiceURL(), "/v2/vpc/getWorkers", nil); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpListWorkers, err)
	}
	for name, value := range common.GetSdkHeaders("kubernetes_service_api", "V1", "VpcGetWorkers") {
		builder.AddHeader(name, value)
	}
	builder.AddHeader("Accept", "application/json")
	builder.AddHeader("X-Auth-Resource-Group", resourceGroupID)
	builder.AddQuery("cluster", clusterID)
	// Deleted workers are listed so that a worker leaves providerIDList on IBM's "deleted" record (BuildProviderIDList).
	builder.AddQuery("showDeleted", "true")
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: building the request: %w", OpListWorkers, err)
	}
	var raw []json.RawMessage
	response, err := s.sdk.Service.Request(request, &raw)
	if err != nil {
		return nil, callError(OpListWorkers, tracker, response, err)
	}
	var result []kubernetesserviceapiv1.GetWorkerResponse
	if err := core.UnmarshalModel(raw, "", &result, kubernetesserviceapiv1.UnmarshalGetWorkerResponse); err != nil {
		return nil, fmt.Errorf("kubernetesservice: %s: decoding IBM's answer: %w", OpListWorkers, err)
	}
	workers := workersFromSDK(result)
	if len(workers) != len(raw) {
		// UnmarshalModel decodes one model per element; a difference would pair the wrong operating systems.
		return nil, fmt.Errorf("kubernetesservice: %s: decoding IBM's answer: %d workers from %d records", OpListWorkers, len(workers), len(raw))
	}
	for i, record := range raw {
		actual, desired, err := workerOperatingSystems(record)
		if err != nil {
			return nil, fmt.Errorf("kubernetesservice: %s: decoding IBM's answer: worker %s: %w", OpListWorkers, workers[i].ID, err)
		}
		workers[i].ActualOperatingSystem, workers[i].DesiredOperatingSystem = actual, desired
	}
	return workers, nil
}

// workerOperatingSystems reads lifecycle.actualOperatingSystem and lifecycle.desiredOperatingSystem of one getWorkers
// record with go-sdk-core's own decoder, as the SDK reads the lifecycle's other fields. A record without a lifecycle,
// or a lifecycle without the fields, gives "". record is one element of IBM's answer.
func workerOperatingSystems(record json.RawMessage) (actual, desired string, err error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(record, &fields); err != nil {
		return "", "", err
	}
	var lifecycle map[string]json.RawMessage
	if err := core.UnmarshalPrimitive(fields, "lifecycle", &lifecycle); err != nil || lifecycle == nil {
		return "", "", err
	}
	var actualOS, desiredOS *string
	if err := core.UnmarshalPrimitive(lifecycle, "actualOperatingSystem", &actualOS); err != nil {
		return "", "", err
	}
	if err := core.UnmarshalPrimitive(lifecycle, "desiredOperatingSystem", &desiredOS); err != nil {
		return "", "", err
	}
	return core.StringNilMapper(actualOS), core.StringNilMapper(desiredOS), nil
}

// ReplaceWorker implements KubernetesService. resourceGroupID goes to the SDK as XAuthResourceGroup; an empty one is
// refused without a request (requireResourceGroup).
func (s *Service) ReplaceWorker(ctx context.Context, clusterID, resourceGroupID, workerID string, update bool) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpReplaceWorker, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case workerID == "":
		return invalidRequest(OpReplaceWorker, "the worker ID is empty; pass the ID of a worker that ListWorkers returned")
	}
	if err := requireResourceGroup(OpReplaceWorker, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	response, err := s.sdk.VpcReplaceWorkerWithContext(ctx, &kubernetesserviceapiv1.VpcReplaceWorkerOptions{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
		WorkerID:           core.StringPtr(workerID),
		Update:             core.BoolPtr(update),
	})
	if err != nil {
		return callError(OpReplaceWorker, tracker, response, err)
	}
	return nil
}

// RemoveWorker implements KubernetesService. Like every POST of this package it is sent once and never retried by
// the client: the caller lists the workers again before it decides on another attempt. resourceGroupID goes to the SDK
// as XAuthResourceGroup; an empty one is refused without a request (requireResourceGroup).
func (s *Service) RemoveWorker(ctx context.Context, clusterID, resourceGroupID, workerID string) error {
	switch {
	case clusterID == "":
		return invalidRequest(OpRemoveWorker, "the cluster ID is empty; pass status.clusterID of the IBMCloudManagedControlPlane")
	case workerID == "":
		return invalidRequest(OpRemoveWorker, "the worker ID is empty; pass the ID of a worker that ListWorkers returned")
	}
	if err := requireResourceGroup(OpRemoveWorker, resourceGroupID); err != nil {
		return err
	}
	ctx, tracker := trackCall(ctx)
	response, err := s.sdk.V2RemoveWorkerWithContext(ctx, &kubernetesserviceapiv1.V2RemoveWorkerOptions{
		XAuthResourceGroup: core.StringPtr(resourceGroupID),
		Cluster:            core.StringPtr(clusterID),
		WorkerID:           core.StringPtr(workerID),
	})
	if err != nil {
		return callError(OpRemoveWorker, tracker, response, err)
	}
	return nil
}

// emptyAnswer is the error of a 2xx answer without the body the operation needs.
//
// Parameters:
//   - op is the operation.
//   - response is the answer (may be nil).
func emptyAnswer(op Operation, response *core.DetailedResponse) error {
	return fmt.Errorf("kubernetesservice: %s: IBM answered HTTP %d without a body", op, statusCode(response))
}

// statusCode returns the status of response, or 0 when there is none.
func statusCode(response *core.DetailedResponse) int {
	if response == nil {
		return 0
	}
	return response.StatusCode
}

// clusterFromSDK maps the SDK's getCluster model to Cluster. result is the decoded answer; nil nested objects map to
// empty fields.
func clusterFromSDK(result *kubernetesserviceapiv1.GetClusterResponse) *Cluster {
	cluster := &Cluster{
		ID:                      core.StringNilMapper(result.ID),
		Name:                    core.StringNilMapper(result.Name),
		CRN:                     core.StringNilMapper(result.Crn),
		Type:                    core.StringNilMapper(result.Type),
		Provider:                core.StringNilMapper(result.Provider),
		ResourceGroupID:         core.StringNilMapper(result.ResourceGroup),
		CreatedDate:             core.StringNilMapper(result.CreatedDate),
		State:                   core.StringNilMapper(result.State),
		ControlPlaneKubeVersion: core.StringNilMapper(result.MasterKubeVersion),
		TargetVersion:           core.StringNilMapper(result.TargetVersion),
		VersionEOS:              core.StringNilMapper(result.VersionEOS),
		ControlPlaneURL:         core.StringNilMapper(result.MasterURL),
		PodSubnet:               core.StringNilMapper(result.PodSubnet),
		ServiceSubnet:           core.StringNilMapper(result.ServiceSubnet),
	}
	if lifecycle := result.Lifecycle; lifecycle != nil {
		cluster.ControlPlaneState = core.StringNilMapper(lifecycle.MasterState)
		cluster.ControlPlaneHealth = core.StringNilMapper(lifecycle.MasterHealth)
		cluster.ControlPlaneStatus = strings.TrimSpace(core.StringNilMapper(lifecycle.MasterStatus))
	}
	if endpoints := result.ServiceEndpoints; endpoints != nil {
		cluster.PublicServiceEndpointURL = core.StringNilMapper(endpoints.PublicServiceEndpointURL)
		cluster.PrivateServiceEndpointURL = core.StringNilMapper(endpoints.PrivateServiceEndpointURL)
	}
	if rotation := result.CaCertRotationStatus; rotation != nil {
		cluster.CARotationStatus = core.StringNilMapper(rotation.Status)
		cluster.CARotationTriggerDate = core.StringNilMapper(rotation.ActionTriggerDate)
		cluster.CARotationCompletedDate = core.StringNilMapper(rotation.ActionCompletedDate)
	}
	return cluster
}

// createClusterOptions maps a validated CreateClusterRequest to the SDK's options. Optional fields are sent only when
// set, so that IBM applies its own defaults. The fields the options cannot carry (outbound traffic protection, security
// groups, network plugin, worker operating system) are added by createClusterBody.
func createClusterOptions(req CreateClusterRequest) *kubernetesserviceapiv1.VpcCreateClusterOptions {
	zones := make([]kubernetesserviceapiv1.VPCCreateClusterWorkerPoolZone, 0, len(req.WorkerPool.Zones))
	for _, zone := range req.WorkerPool.Zones {
		zones = append(zones, kubernetesserviceapiv1.VPCCreateClusterWorkerPoolZone{
			ID:       core.StringPtr(zone.Zone),
			SubnetID: core.StringPtr(zone.SubnetID),
		})
	}
	pool := &kubernetesserviceapiv1.VPCCreateClusterWorkerPool{
		Flavor:      core.StringPtr(req.WorkerPool.Flavor),
		VpcID:       core.StringPtr(req.WorkerPool.VPCID),
		WorkerCount: core.Int64Ptr(req.WorkerPool.WorkerCountPerZone),
		Zones:       zones,
	}
	if req.WorkerPool.Name != "" {
		pool.Name = core.StringPtr(req.WorkerPool.Name)
	}
	options := &kubernetesserviceapiv1.VpcCreateClusterOptions{
		XAuthResourceGroup:           core.StringPtr(req.ResourceGroupID),
		Name:                         core.StringPtr(req.Name),
		KubeVersion:                  core.StringPtr(req.KubeVersion),
		Provider:                     core.StringPtr(providerVPCGen2),
		DisablePublicServiceEndpoint: core.BoolPtr(req.DisablePublicServiceEndpoint),
		WorkerPool:                   pool,
	}
	if req.PodSubnet != "" {
		options.PodSubnet = core.StringPtr(req.PodSubnet)
	}
	if req.ServiceSubnet != "" {
		options.ServiceSubnet = core.StringPtr(req.ServiceSubnet)
	}
	if req.COSInstanceCRN != "" {
		options.CosInstanceCRN = core.StringPtr(req.COSInstanceCRN)
	}
	if req.DefaultWorkerPoolEntitlement != "" {
		options.DefaultWorkerPoolEntitlement = core.StringPtr(req.DefaultWorkerPoolEntitlement)
	}
	return options
}

// createClusterResult maps the SDK's createCluster answer, including non_critical_errors, which IBM may send with a
// 201. result has a non-empty ClusterID.
func createClusterResult(result *kubernetesserviceapiv1.CreateClusterResponse) *CreateClusterResult {
	created := &CreateClusterResult{ClusterID: core.StringNilMapper(result.ClusterID)}
	if result.NonCriticalErrors == nil {
		return created
	}
	created.IncidentID = core.StringNilMapper(result.NonCriticalErrors.IncidentID)
	for _, item := range result.NonCriticalErrors.Items {
		created.NonCriticalErrors = append(created.NonCriticalErrors, IBMMessage{
			Code:        core.StringNilMapper(item.Code),
			Type:        core.StringNilMapper(item.Type),
			Description: core.StringNilMapper(item.Description),
			RecoveryCLI: core.StringNilMapper(item.RecoveryCLI),
		})
	}
	return created
}

// releaseVersions maps one list of the versions answer. versions may be nil.
func releaseVersions(versions []kubernetesserviceapiv1.KubeVersion) []ReleaseVersion {
	mapped := make([]ReleaseVersion, 0, len(versions))
	for _, version := range versions {
		mapped = append(mapped, ReleaseVersion{
			Major:        int(int64Value(version.Major)),
			Minor:        int(int64Value(version.Minor)),
			Patch:        int(int64Value(version.Patch)),
			Default:      boolValue(version.Default),
			EndOfService: core.StringNilMapper(version.EndOfService),
		})
	}
	return mapped
}

// workerPoolsFromSDK maps the SDK's pool models; both list paths decode into them. pools may be empty.
func workerPoolsFromSDK(pools []kubernetesserviceapiv1.GetWorkerPoolResponse) []WorkerPool {
	mapped := make([]WorkerPool, 0, len(pools))
	for _, pool := range pools {
		workerPool := WorkerPool{
			ID:               core.StringNilMapper(pool.ID),
			Name:             core.StringNilMapper(pool.PoolName),
			Flavor:           core.StringNilMapper(pool.Flavor),
			SizePerZone:      int64Value(pool.WorkerCount),
			AutoscaleEnabled: boolValue(pool.AutoscaleEnabled),
			IsBalanced:       boolValue(pool.IsBalanced),
			OperatingSystem:  core.StringNilMapper(pool.OperatingSystem),
		}
		if pool.Lifecycle != nil {
			workerPool.ActualState = core.StringNilMapper(pool.Lifecycle.ActualState)
		}
		for _, zone := range pool.Zones {
			workerPool.Zones = append(workerPool.Zones, WorkerPoolZone{
				ID:                 core.StringNilMapper(zone.ID),
				WorkerCount:        int64Value(zone.WorkerCount),
				AutobalanceEnabled: boolValue(zone.AutobalanceEnabled),
			})
		}
		mapped = append(mapped, workerPool)
	}
	return mapped
}

// workersFromSDK maps the SDK's worker models. workers may be empty.
func workersFromSDK(workers []kubernetesserviceapiv1.GetWorkerResponse) []Worker {
	mapped := make([]Worker, 0, len(workers))
	for _, worker := range workers {
		w := Worker{
			ID:     core.StringNilMapper(worker.ID),
			PoolID: core.StringNilMapper(worker.PoolID),
			Zone:   core.StringNilMapper(worker.Location),
		}
		if worker.Lifecycle != nil {
			w.ActualState = core.StringNilMapper(worker.Lifecycle.ActualState)
			w.PendingOperation = core.StringNilMapper(worker.Lifecycle.PendingOperation)
			w.Message = core.StringNilMapper(worker.Lifecycle.Message)
			w.MessageDetails = core.StringNilMapper(worker.Lifecycle.MessageDetails)
		}
		if worker.Health != nil {
			w.HealthState = core.StringNilMapper(worker.Health.State)
		}
		if worker.KubeVersion != nil {
			w.KubeVersionActual = core.StringNilMapper(worker.KubeVersion.Actual)
			w.KubeVersionTarget = core.StringNilMapper(worker.KubeVersion.Target)
			w.KubeVersionDesired = core.StringNilMapper(worker.KubeVersion.Desired)
		}
		mapped = append(mapped, w)
	}
	return mapped
}

// int64Value returns *v, or 0 when v is nil.
func int64Value(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

// boolValue returns *v, or false when v is nil.
func boolValue(v *bool) bool {
	if v == nil {
		return false
	}
	return *v
}
