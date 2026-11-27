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
	"fmt"
	"slices"

	"github.com/IBM-Cloud/container-services-go-sdk/kubernetesserviceapiv1"
)

// This file holds the parts of the createCluster request that the pinned SDK cannot build (COMPAT
// container-services-go-sdk@61af133, see CreateCluster in service.go): the body with the keys VpcCreateClusterOptions
// lacks, and the validation of those keys. It is a file of its own so that it can be deleted, together with
// CreateCluster's compat request, once VpcCreateClusterOptions carries disableOutboundTrafficProtection,
// securityGroupIDs, networkPlugin and workerPool.operatingSystem.

// createClusterWorkerPool is the workerPool of the createCluster body: the SDK's VPCCreateClusterWorkerPool, whose
// fields encoding/json promotes from the embedded pointer, plus operatingSystem, which the SDK model lacks. With an
// empty OperatingSystem it encodes exactly as the SDK model does.
type createClusterWorkerPool struct {
	*kubernetesserviceapiv1.VPCCreateClusterWorkerPool
	// OperatingSystem is IBM's workerPool.operatingSystem; omitted when empty.
	OperatingSystem string `json:"operatingSystem,omitempty"`
}

// createClusterBody returns the createCluster body: the map VpcCreateClusterWithContext builds from options (the same
// keys, each only when the option is set), plus the keys VpcCreateClusterOptions cannot carry.
// disableOutboundTrafficProtection is always sent, true or false, so that the request says what happens, as
// deleteResources is on DeleteCluster; securityGroupIDs, networkPlugin and workerPool.operatingSystem only when set, so
// that IBM applies its defaults otherwise.
//
// Parameters:
//   - options are createClusterOptions(req).
//   - req is the validated request; it gives the keys the options lack.
func createClusterBody(options *kubernetesserviceapiv1.VpcCreateClusterOptions, req CreateClusterRequest) map[string]any {
	// The SDK's keys, in the order and form of VpcCreateClusterWithContext (kubernetes_service_api_v1.go, 61af133).
	body := make(map[string]any)
	if options.CosInstanceCRN != nil {
		body["cosInstanceCRN"] = options.CosInstanceCRN
	}
	if options.CseACLEnabled != nil {
		body["cseACLEnabled"] = options.CseACLEnabled
	}
	if options.DefaultWorkerPoolEntitlement != nil {
		body["defaultWorkerPoolEntitlement"] = options.DefaultWorkerPoolEntitlement
	}
	if options.DisablePublicServiceEndpoint != nil {
		body["disablePublicServiceEndpoint"] = options.DisablePublicServiceEndpoint
	}
	if options.KubeVersion != nil {
		body["kubeVersion"] = options.KubeVersion
	}
	if options.Name != nil {
		body["name"] = options.Name
	}
	if options.PodSubnet != nil {
		body["podSubnet"] = options.PodSubnet
	}
	if options.Provider != nil {
		body["provider"] = options.Provider
	}
	if options.ServiceSubnet != nil {
		body["serviceSubnet"] = options.ServiceSubnet
	}
	if options.WorkerPool != nil {
		body["workerPool"] = createClusterWorkerPool{VPCCreateClusterWorkerPool: options.WorkerPool,
			OperatingSystem: req.WorkerPool.OperatingSystem}
	}
	// The keys the SDK model lacks.
	body["disableOutboundTrafficProtection"] = req.OutboundTrafficProtectionDisabled
	if len(req.SecurityGroupIDs) > 0 {
		body["securityGroupIDs"] = slices.Clone(req.SecurityGroupIDs)
	}
	if req.NetworkPlugin != "" {
		body["networkPlugin"] = req.NetworkPlugin
	}
	return body
}

// securityGroupProblems lists what is wrong with the security group IDs of a create request: at most
// MaxClusterSecurityGroups, none empty, none twice. ids is CreateClusterRequest.SecurityGroupIDs.
func securityGroupProblems(ids []string) []string {
	var problems []string
	if len(ids) > MaxClusterSecurityGroups {
		problems = append(problems, fmt.Sprintf("SecurityGroupIDs lists %d security groups; IBM applies at most %d besides "+
			"its own kube-<clusterID> group", len(ids), MaxClusterSecurityGroups))
	}
	seen := make(map[string]bool, len(ids))
	for i, id := range ids {
		switch {
		case id == "":
			problems = append(problems, fmt.Sprintf("SecurityGroupIDs[%d] is empty; pass the ID of a VPC security group", i))
		case seen[id]:
			problems = append(problems, fmt.Sprintf("SecurityGroupIDs[%d] %q appears twice; list each security group once", i, id))
		}
		seen[id] = true
	}
	return problems
}
