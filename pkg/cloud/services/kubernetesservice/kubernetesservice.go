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
	"context"
)

//go:generate ../../../../hack/tools/bin/mockgen -source=./kubernetesservice.go -destination=./mock/kubernetesservice_generated.go -package=mock
//go:generate /usr/bin/env bash -c "cat ../../../../hack/scripts/verify/boilerplate/boilerplate.generatego.txt ./mock/kubernetesservice_generated.go > ./mock/_kubernetesservice_generated.go && mv ./mock/_kubernetesservice_generated.go ./mock/kubernetesservice_generated.go"

// KubernetesService is the subset of the IBM Cloud Kubernetes Service API (IKS and ROKS on VPC Gen2) that CAPIBM
// uses. It speaks CAPIBM domain types, so a compat function can be replaced by a regenerated SDK method without
// touching callers. Every method honours ctx and returns *APIError for HTTP failures (classify them with Classify).
// No method reads the environment or global state.
//
// Every method whose request names a cluster, by ID or by name, in the path, the query or the body, takes the
// cluster's resource group (spec.resourceGroup.id of the IBMCloudManagedCluster) right after the cluster, or in its
// request type, and sends it as X-Auth-Resource-Group; an empty one is refused without a request. IBM needs the header
// on every such request: Confirmed by the IKS API team (2026-11-28), "Send resource group header for requests which
// require the clusterID". CreateCluster sends the resource group it creates the cluster in. A method whose request
// names no cluster sends none, and its doc says so.
type KubernetesService interface {
	// GetCluster returns a cluster by ID or name. resourceGroupID is required and sent as X-Auth-Resource-Group; it also
	// scopes a name lookup. IBM's 404 codes do not tell a cluster that is gone from one IBM does not find in that
	// resource group (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537 cx2.2x4: a live cluster asked for with a
	// resource group the credentials cannot see answered 404 G0004, the answer for an unknown ID; for a group they can
	// see, not yet verified against IBM Cloud, the same is assumed), so ClassNotFound never proves on its own that a
	// cluster is gone. Without the header IBM answered the same cluster exactly as with its own group, so a wrong header
	// is worse than none for this read; CAPIBM sends the right one. SDK VpcGetClusterWithContext (GET
	// /v2/vpc/getCluster).
	GetCluster(ctx context.Context, idOrName, resourceGroupID string) (*Cluster, error)
	// CreateCluster creates a VPC Gen2 cluster. Never retried by the client: a failed POST is reported once and the
	// caller decides. A 201 may carry non-critical errors (observed on IBM Cloud), returned in the result, never as an
	// error. The SDK request of VpcCreateClusterWithContext (POST /v2/vpc/createCluster) with the keys its options lack
	// (outbound traffic protection, security groups, network plugin, worker operating system), sent as a compat request
	// (CreateCluster in service.go).
	CreateCluster(ctx context.Context, req CreateClusterRequest) (*CreateClusterResult, error)
	// DeleteCluster deletes a cluster by ID. options are the caller's explicit choices: PersistentStorage for the
	// cluster's persistent storage, sent as deleteResources (RetainPersistentStorage false, DeletePersistentStorage
	// true), and RegistryBucket for the cluster's registry bucket, sent as deleteOpenShiftRegistryCOSBucket
	// (NoRegistryBucket sends nothing, IBM's default, when no bucket is named and for a bucket to keep;
	// DeleteRegistryBucket true; RetainRegistryBucket false, the IBM Cloud CLI's form of keeping the bucket); any other
	// value is refused without a request. On VPC, deleteResources=true asks IBM to delete only the persistent storage
	// (which of it IBM deletes, see DeletePersistentStorage): IBM removes subnets with a cluster only on classic
	// infrastructure, so the user's VPC resources stay either way. IBM answers 204 and was observed to report 404 about
	// 5 minutes later. resourceGroupID is required and sent as X-Auth-Resource-Group. DELETE /v1/clusters/{idOrName}:
	// the SDK's RemoveCluster request with deleteOpenShiftRegistryCOSBucket added, a compat request (see
	// Service.DeleteCluster).
	DeleteCluster(ctx context.Context, clusterID, resourceGroupID string, options DeleteClusterOptions) error
	// ListClusters returns every VPC Gen2 cluster of the account that the credentials can see, in every resource group
	// and location. Its request names no cluster, so it carries no X-Auth-Resource-Group (the header goes with requests
	// that name a cluster ID, Confirmed by the IKS API team (2026-11-28)); IBM's API description of the call says: "If you
	// don't include this header, all the clusters in the account that you have access to are listed". Observed on IBM
	// Cloud 2026-11-29 (eu-de, IKS 1.36.5_1537 cx2.2x4): with credentials IAM scopes to one resource group the listing
	// without the header answered HTTP 200 with every cluster those credentials see, each with its resourceGroup, exactly
	// as with their group's header. That a cluster of another resource group is listed is not yet verified against IBM
	// Cloud (no credentials with access to two groups, and no cluster elsewhere, were available). The delete flows of
	// the control plane and of a pool use it to check that a cluster which IBM answers with 404 in the
	// IBMCloudManagedCluster's resource group is not listed alive in another one. SDK VpcGetClustersWithContext (GET
	// /v2/vpc/getClusters?provider=vpc-gen2).
	ListClusters(ctx context.Context) ([]ListedCluster, error)
	// UpdateControlPlaneVersion requests a control plane minor update to version, in IBM's minor-only form ("1.37",
	// "4.22_openshift", "5.0_openshift"), and IBM picks the patch: confirmed by the IKS API team (2026-11-23, and
	// 2026-11-28 for "5.0_openshift") and observed on IBM Cloud 2026-11-17 (the citations are on
	// managed.UpdateRequestVersion, which builds the string). force is never set, so IBM's own checks stay in force.
	// IBM answers 409 when the version is already requested (ClassVersionUpdateAlreadyRequested), and, observed on IBM
	// Cloud 2026-11-26, 409 E27fd during a CA rotation (ClassCARotationInProgress) and 400 Ef9cc while the control
	// plane is not deployed (ClassControlPlaneNotDeployed), both without taking the request. Classify makes a 403
	// ClassPermissionDenied, most likely a missing Kubernetes Service IAM role, because CAPIBM requests only a version
	// that IBM's upgrade path lists for the cluster (ListControlPlaneUpgrades) and so never provokes IBM's version-skip
	// refusal; only an IBM code recorded as identifying that refusal (none observed yet) makes a 403
	// ClassVersionSkipNotAllowed. resourceGroupID is required and sent as X-Auth-Resource-Group. SDK
	// V2UpdateMasterWithContext (POST /v2/updateMaster).
	UpdateControlPlaneVersion(ctx context.Context, clusterID, resourceGroupID, version string) error
	// ListControlPlaneUpgrades returns the versions IBM lists for the cluster's control plane to be updated to, IBM's
	// upgrade path of that one cluster (possibleUpgrades of IBM's GraphQL API, the request behind `ibmcloud ks
	// experimental cluster master update-versions`): the versions of the next minors IBM allows, which after OpenShift
	// 4.22 are 4.23 and 5.0, and the newer patches of the control plane's own minor (Confirmed by the IKS API team,
	// 2026-11-28:
	// "possibleUpgrades lists newer patch of own minor"); empty when IBM lists none. It is the only source of the
	// version a control plane update may request (Confirmed by the IKS API team, 2026-11-23: "Everything should use
	// that endpoint for determining the next version"). resourceGroupID is required and sent as
	// X-Auth-Resource-Group. IBM answers a cluster it does not know with no node (ErrUpgradePathClusterNotFound,
	// ClassNotFound) and a query it cannot complete with GraphQL errors (*GraphQLError). Every error of a request it
	// sends is an *UpgradePathError, which names the URL it was sent to and unwraps to the error itself. A compat
	// function (POST /unsafe/graphql, compat_upgradepath.go).
	ListControlPlaneUpgrades(ctx context.Context, clusterID, resourceGroupID string) (*ControlPlaneUpgrades, error)
	// ListVersions returns the offered Kubernetes and OpenShift versions, which are the versions a NEW cluster can be
	// created with; where an existing control plane can go is ListControlPlaneUpgrades'. SDK GetVersionsWithContext
	// (GET /v1/versions; the SDK's V2GetVersions decodes the wrong shape). Its request names no cluster and carries no
	// X-Auth-Resource-Group.
	ListVersions(ctx context.Context) (*Versions, error)

	// GetAdminKubeconfig returns the parts of IBM's admin kubeconfig (getKubeconfig?admin=true&format=json): the
	// server, the CA (IKS only) and the admin client certificate and key. It rejects a user entry that uses a token, an
	// exec plugin, an auth provider or a password: the admin certificate is the only credential CAPIBM accepts, never a
	// token or the OpenShift OAuth server. endpoint selects the kubeconfig's server (endpointType):
	// KubeconfigEndpointDefault sends none, so IBM names the cluster's masterURL; private and vpe ask for the private
	// service endpoint or the virtual private endpoint; any other value is refused without a request. resourceGroupID is
	// required and sent as X-Auth-Resource-Group, whatever the endpoint. A compat function (compat.go).
	GetAdminKubeconfig(ctx context.Context, clusterID, resourceGroupID string, endpoint KubeconfigEndpoint) (*AdminKubeconfig, error)
	// CreateCA starts IBM's first step of a CA rotation, the creation of a new CA (`ibmcloud ks cluster ca create`):
	// getCluster's caCertRotationStatus goes to create_in_progress and, 30 to 50 minutes later, to ready_for_rotation.
	// resourceGroupID is the cluster's resource group, sent as X-Auth-Resource-Group and required: without it IBM answered
	// 404 A0006 for an existing cluster outside the account's default resource group (observed on IBM Cloud), and an
	// empty one is refused without a request. Never retried by the client. A compat function (POST /v2/createCA),
	// answered 201 with an empty body (observed on IBM Cloud).
	CreateCA(ctx context.Context, clusterID, resourceGroupID string) error
	// RotateCACertificate starts IBM's second step of a CA rotation, the rotation to the new CA (`ibmcloud ks cluster
	// ca rotate`): caCertRotationStatus goes to rotating and, 30 to 45 minutes later, to rotation_complete. IBM refuses
	// it with 400 Effc1 (ClassWorkersNotReplaced) until every worker of the cluster has been replaced after the create.
	// resourceGroupID is required and sent as X-Auth-Resource-Group, as for CreateCA. Never retried by the client. A
	// compat function (POST /v2/rotateCACert), answered 204 with an empty body (observed on IBM Cloud).
	RotateCACertificate(ctx context.Context, clusterID, resourceGroupID string) error
	// GetCACertificate returns the cluster CA (PEM) and IBM's rotatedAt value. It never returns a credential, so the
	// ownership proof and the CA re-check may call it. resourceGroupID is required and sent as X-Auth-Resource-Group. A
	// compat function (compat.go).
	GetCACertificate(ctx context.Context, clusterID, resourceGroupID string) (*CACertificate, error)
	// SetOutboundTrafficProtection asks IBM to turn the outbound traffic protection of a VPC cluster on (protection
	// OutboundTrafficProtectionEnabled, IBM's operation "enable-outbound-protection") or off
	// (OutboundTrafficProtectionDisabled, "disable-outbound-protection"); any other value is refused without a request.
	// resourceGroupID is required and sent as X-Auth-Resource-Group, as on every request observed on IBM Cloud. IBM answers
	// 202 and applies the change asynchronously: GetCluster's OutboundTrafficProtection confirms it (observed on IBM
	// Cloud within about 25 seconds). Never retried by the client: the caller reads the cluster again before it decides on
	// another request. A compat function (POST /network/v2/outbound-traffic-protection, compat.go).
	SetOutboundTrafficProtection(ctx context.Context, clusterID, resourceGroupID, protection string) error

	// ListWorkerPools returns every pool of the cluster. The SDK method calls GET /v2/getWorkerPools
	// (GetCombinedWorkerPoolResponse; the same zone schema as the VPC answer), which is stable (confirmed by the IKS API
	// team) and served the pool controller of the e2e lanes (observed on IBM Cloud). resourceGroupID is required and sent as
	// X-Auth-Resource-Group. SDK GetWorkerPools1WithContext.
	ListWorkerPools(ctx context.Context, clusterID, resourceGroupID string) ([]WorkerPool, error)
	// CreateWorkerPool creates a pool with its zones and subnets, and its operating system when the request names one,
	// in one call and returns the new pool's ID. Never retried by the client. A compat function
	// (POST /v2/vpc/createWorkerPool), observed on IBM Cloud to provision the workers in every zone of the pool.
	// req.ResourceGroupID is required and sent as X-Auth-Resource-Group.
	CreateWorkerPool(ctx context.Context, req CreateWorkerPoolRequest) (string, error)
	// ResizeWorkerPool sets the workers per zone of a pool; IBM picks the workers it removes when shrinking.
	// allowSingleOpenShiftWorker is never sent. IBM refuses a size below the cluster minimum with E1437 (observed on IBM
	// Cloud). resourceGroupID is required and sent as X-Auth-Resource-Group. SDK V2ResizeWorkerPoolWithContext (POST
	// /v2/resizeWorkerPool).
	ResizeWorkerPool(ctx context.Context, clusterID, resourceGroupID, poolID string, sizePerZone int64) error
	// RemoveWorkerPool removes a pool and its workers. IBM refuses to remove the only pool with E1437 (observed on IBM
	// Cloud). resourceGroupID is required and sent as X-Auth-Resource-Group. SDK RemoveWorkerPool1WithContext (POST
	// /v2/removeWorkerPool).
	RemoveWorkerPool(ctx context.Context, clusterID, resourceGroupID, poolID string) error
	// SetWorkerPoolOperatingSystem sets the operating system IBM gives the pool's new and replaced workers; IBM changes
	// no running worker, which keeps its operating system until it is replaced with update=true (IBM's CLI reference:
	// "After you set the operating system, you must update your workers"). Never retried by the client. IBM answers 202
	// (swagger); a 400 Ef9cc or an E27fd is a busy control plane (ClassControlPlaneNotDeployed,
	// ClassCARotationInProgress), another 400 for example an operating system IBM does not offer (ClassBadRequest), a
	// 403 one IBM does not change this way or a missing role (ClassOperatingSystemChangeRefused). resourceGroupID is
	// the cluster's resource group, required and sent as X-Auth-Resource-Group, as for CreateCA. A compat function
	// (POST /v2/setWorkerPoolOperatingSystem).
	SetWorkerPoolOperatingSystem(ctx context.Context, clusterID, resourceGroupID, poolID, operatingSystem string) error

	// ListWorkers returns every worker of the cluster, including deleted ones (showDeleted=true), so that a worker
	// leaves providerIDList on IBM's "deleted" record rather than on its absence from one listing: dropping a live
	// worker's ID would make Cluster API delete its Node. Each worker carries the operating system it runs and the one IBM
	// provisions it with (lifecycle.actualOperatingSystem, desiredOperatingSystem). The SDK's VpcGetWorkers request
	// (GET /v2/vpc/getWorkers), decoded from the raw answer because the SDK's model lacks the two operating systems
	// (compat, service.go). resourceGroupID is required and sent as X-Auth-Resource-Group.
	ListWorkers(ctx context.Context, clusterID, resourceGroupID string) ([]Worker, error)
	// ReplaceWorker replaces one worker; the caller chooses update. update=true installs IBM's newest worker fix pack of
	// the control plane's minor and the pool's operating system when it changed (IBM's CLI reference for worker replace
	// --update); update=false keeps the worker's minor (observed on IBM Cloud 2026-11-27: a 1.36 worker under a 1.37
	// control plane came back on 1.36; which fix pack of that minor it installs is not yet verified against IBM Cloud).
	// POST /v2/vpc/replaceWorker {cluster, update, workerID}; IBM answers 204 (observed on IBM Cloud). SDK
	// VpcReplaceWorkerWithContext. resourceGroupID is required and sent as X-Auth-Resource-Group.
	ReplaceWorker(ctx context.Context, clusterID, resourceGroupID, workerID string, update bool) error
	// RemoveWorker removes one chosen worker: IBM deletes it and creates no replacement, which is how a scale-down
	// names the workers it removes instead of letting resizeWorkerPool pick them. Such a removal leaves the pool's size
	// per zone as it is and turns auto-rebalance off in the worker's zone until the pool's next resize or rebalance
	// (IBM's ts-worker-autorebalance documentation, and observed on IBM Cloud 2026-11-26 for that zone only), so a caller
	// resizes the pool to its new size once the worker is deleted. IBM
	// cordons and drains the worker itself; CAPIBM drains it first and never relies on IBM's drain. The removal is
	// permanent. Unlike a resize, IBM applies no cluster minimum to it: observed on IBM Cloud (IKS 1.36, 2026-11-26), it
	// removed a cluster's last worker and left the cluster in state warning ("No Workers"), so the caller must keep the
	// minimum itself. POST /v2/removeWorker {cluster, workerID}; observed on IBM Cloud (2026-11-26): 204 with an empty
	// body, again 204 when repeated while IBM removes the worker, 404 E0117 for a worker IBM already deleted and 404
	// E0011 for a worker ID it does not know (both ClassNotFound). resourceGroupID is required and sent as
	// X-Auth-Resource-Group. SDK V2RemoveWorkerWithContext.
	RemoveWorker(ctx context.Context, clusterID, resourceGroupID, workerID string) error
}
