/*
Copyright 2022 The Kubernetes Authors.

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

package resourcecontroller

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/authenticator"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/paging"
)

const (
	// PowerVSResourceID is Power VS power-iaas service id, can be retrieved using ibmcloud cli
	// ibmcloud catalog service power-iaas.
	PowerVSResourceID = "abd259f0-9990-11e8-acc8-b9f54a8f1661"

	// PowerVSResourcePlanID is Power VS power-iaas plan id, can be retrieved using ibmcloud cli
	// ibmcloud catalog service power-iaas.
	PowerVSResourcePlanID = "f165dd34-3a40-423b-9d95-e90a23f724dd"

	// CosResourceID is IBM COS service id, can be retrieved using ibmcloud cli
	// ibmcloud catalog service cloud-object-storage.
	CosResourceID = "dff97f5c-bc5e-4455-b470-411c3edbe49c"

	// CosResourcePlanID is IBM COS plan id, can be retrieved using ibmcloud cli
	// ibmcloud catalog service cloud-object-storage.
	CosResourcePlanID = "1e4e33e4-cfa6-4f12-9016-be594a6d5f87"
	// CosResourceLitePlanID is IBM COS Lite plan id (free, staging/non-paid accounts).
	// Can be retrieved using: ibmcloud catalog service cloud-object-storage.
	CosResourceLitePlanID = "2fdf0c08-2d32-4f46-84b5-32e0c92fffd8"
)

// GetCOSResourcePlanID returns the appropriate COS plan ID based on the IBMCLOUD_STAGING
// environment variable. Staging (non-paid) accounts require the Lite plan; production uses Standard.
func GetCOSResourcePlanID() string {
	if os.Getenv("IBMCLOUD_STAGING") != "" {
		return CosResourceLitePlanID
	}
	return CosResourcePlanID
}

// InstanceFilter defines the filters for searching resource instances.
type InstanceFilter struct {
	ID             string
	Name           string
	ResourceID     string
	ResourcePlanID string
	Zone           *string
}

// Service holds the IBM Cloud Resource Controller Service specific information.
type Service struct {
	client *resourcecontrollerv2.ResourceControllerV2
}

// ServiceOptions holds the IBM Cloud Resource Controller Service Options specific information.
type ServiceOptions struct {
	*resourcecontrollerv2.ResourceControllerV2Options
}

// SetServiceURL sets the service URL.
func (s *Service) SetServiceURL(url string) error {
	return s.client.SetServiceURL(url)
}

// GetServiceURL will get the service URL.
func (s *Service) GetServiceURL() string {
	return s.client.GetServiceURL()
}

// ListResourceInstances will list all the resource instances.
func (s *Service) ListResourceInstances(listResourceInstancesOptions *resourcecontrollerv2.ListResourceInstancesOptions) (result *resourcecontrollerv2.ResourceInstancesList, response *core.DetailedResponse, err error) {
	return s.client.ListResourceInstances(listResourceInstancesOptions)
}

// GetResourceInstance will get the resource instance.
func (s *Service) GetResourceInstance(getResourceInstanceOptions *resourcecontrollerv2.GetResourceInstanceOptions) (result *resourcecontrollerv2.ResourceInstance, response *core.DetailedResponse, err error) {
	return s.client.GetResourceInstance(getResourceInstanceOptions)
}

// CreateResourceInstance creates the resource instance.
func (s *Service) CreateResourceInstance(options *resourcecontrollerv2.CreateResourceInstanceOptions) (*resourcecontrollerv2.ResourceInstance, *core.DetailedResponse, error) {
	return s.client.CreateResourceInstance(options)
}

// DeleteResourceInstance deletes the resource instance.
func (s *Service) DeleteResourceInstance(options *resourcecontrollerv2.DeleteResourceInstanceOptions) (*core.DetailedResponse, error) {
	return s.client.DeleteResourceInstance(options)
}

// GetServiceInstance returns service instance with given name or id. If not found, returns nil.
// Deprecated. Will be removed in future versions. Use GetResourceInstanceByFilter method instead.
func (s *Service) GetServiceInstance(id, name string, zone *string) (*resourcecontrollerv2.ResourceInstance, error) {
	var serviceInstancesList []resourcecontrollerv2.ResourceInstance
	f := func(start string) (bool, string, error) {
		listServiceInstanceOptions := &resourcecontrollerv2.ListResourceInstancesOptions{
			ResourceID:     ptr.To(PowerVSResourceID),
			ResourcePlanID: ptr.To(PowerVSResourcePlanID),
		}
		if id != "" {
			listServiceInstanceOptions.GUID = &id
		}
		if name != "" {
			listServiceInstanceOptions.Name = &name
		}
		if start != "" {
			listServiceInstanceOptions.Start = &start
		}

		serviceInstances, _, err := s.client.ListResourceInstances(listServiceInstanceOptions)
		if err != nil {
			return false, "", err
		}
		if serviceInstances != nil {
			if zone != nil && *zone != "" {
				for _, resource := range serviceInstances.Resources {
					if *resource.RegionID == *zone {
						serviceInstancesList = append(serviceInstancesList, resource)
					}
				}
			} else {
				serviceInstancesList = append(serviceInstancesList, serviceInstances.Resources...)
			}

			nextURL, err := serviceInstances.GetNextStart()
			if err != nil {
				return false, "", err
			}
			if nextURL == nil {
				return true, "", nil
			}
			return false, *nextURL, nil
		}
		return true, "", nil
	}

	if err := paging.Helper(f); err != nil {
		return nil, fmt.Errorf("error listing service instances %v", err)
	}
	switch len(serviceInstancesList) {
	case 0:
		return nil, nil
	case 1:
		return &serviceInstancesList[0], nil
	default:
		errStr := fmt.Errorf("there exist more than one service instance ID with same name %s, Try setting serviceInstance.ID", name)
		return nil, errStr
	}
}

// GetInstanceByName returns instance with given name, planID and resourceID. If not found, returns nil.
// Deprecated. Will be removed in future versions. Use GetResourceInstanceByFilter method instead.
func (s *Service) GetInstanceByName(name, resourceID, planID string) (*resourcecontrollerv2.ResourceInstance, error) {
	var serviceInstancesList []resourcecontrollerv2.ResourceInstance
	f := func(start string) (bool, string, error) {
		listServiceInstanceOptions := &resourcecontrollerv2.ListResourceInstancesOptions{
			Name:           &name,
			ResourceID:     ptr.To(resourceID),
			ResourcePlanID: ptr.To(planID),
		}
		if start != "" {
			listServiceInstanceOptions.Start = &start
		}

		serviceInstances, _, err := s.client.ListResourceInstances(listServiceInstanceOptions)
		if err != nil {
			return false, "", err
		}
		if serviceInstances != nil {
			serviceInstancesList = append(serviceInstancesList, serviceInstances.Resources...)
			nextURL, err := serviceInstances.GetNextStart()
			if err != nil {
				return false, "", err
			}
			if nextURL == nil {
				return true, "", nil
			}
			return false, *nextURL, nil
		}
		return true, "", nil
	}

	if err := paging.Helper(f); err != nil {
		return nil, fmt.Errorf("error listing COS instances %v", err)
	}
	switch len(serviceInstancesList) {
	case 0:
		return nil, nil
	case 1:
		return &serviceInstancesList[0], nil
	default:
		errStr := fmt.Errorf("there exist more than one COS instance ID with same name %s, Try setting serviceInstance.ID", name)
		return nil, errStr
	}
}

// GetResourceInstanceByFilter returns instance with given name, id, planID and resourceID. If not found, returns nil.
func (s *Service) GetResourceInstanceByFilter(filter InstanceFilter) (*resourcecontrollerv2.ResourceInstance, error) {
	var serviceInstancesList []resourcecontrollerv2.ResourceInstance

	f := func(start string) (bool, string, error) {
		listServiceInstanceOptions := &resourcecontrollerv2.ListResourceInstancesOptions{}

		// Apply filters if provided.
		if filter.ResourceID != "" {
			listServiceInstanceOptions.ResourceID = ptr.To(filter.ResourceID)
		}
		if filter.ResourcePlanID != "" {
			listServiceInstanceOptions.ResourcePlanID = ptr.To(filter.ResourcePlanID)
		}
		if filter.ID != "" {
			listServiceInstanceOptions.GUID = ptr.To(filter.ID)
		}
		if filter.Name != "" {
			listServiceInstanceOptions.Name = ptr.To(filter.Name)
		}
		if start != "" {
			listServiceInstanceOptions.Start = &start
		}

		serviceInstances, _, err := s.client.ListResourceInstances(listServiceInstanceOptions)
		if err != nil {
			return false, "", err
		}

		// Apply optional zone (region) filter.
		if serviceInstances != nil {
			for _, resource := range serviceInstances.Resources {
				if filter.Zone != nil && *filter.Zone != "" {
					if resource.RegionID != nil && *resource.RegionID == *filter.Zone {
						serviceInstancesList = append(serviceInstancesList, resource)
					}
				} else {
					serviceInstancesList = append(serviceInstancesList, resource)
				}
			}

			nextURL, err := serviceInstances.GetNextStart()
			if err != nil {
				return false, "", err
			}
			if nextURL == nil {
				return true, "", nil
			}
			return false, *nextURL, nil
		}

		return true, "", nil
	}

	if err := paging.Helper(f); err != nil {
		return nil, fmt.Errorf("error listing resource instances: %v", err)
	}

	switch len(serviceInstancesList) {
	case 0:
		return nil, nil
	case 1:
		return &serviceInstancesList[0], nil
	default:
		return nil, fmt.Errorf(
			"found multiple resource instances matching filters (name=%s id=%s); specify a unique filter",
			filter.Name, filter.ID,
		)
	}
}

// CreateResourceKey creates a new resource key.
func (s *Service) CreateResourceKey(options *resourcecontrollerv2.CreateResourceKeyOptions) (*resourcecontrollerv2.ResourceKey, *core.DetailedResponse, error) {
	return s.client.CreateResourceKey(options)
}

// NewService returns a new service for the IBM Cloud Resource Controller api client. When options.Authenticator is nil
// it builds one from the environment (IBM_CREDENTIALS_FILE, IBMCLOUD_*), which the existing PowerVS callers rely on; the
// managed Kubernetes controllers use NewServiceWithAuthenticatorAndTimeout, which never does.
func NewService(options ServiceOptions) (ResourceController, error) {
	if options.ResourceControllerV2Options == nil {
		options.ResourceControllerV2Options = &resourcecontrollerv2.ResourceControllerV2Options{}
	}
	if options.Authenticator == nil {
		auth, err := authenticator.GetAuthenticator()
		if err != nil {
			return nil, err
		}
		options.Authenticator = auth
	}
	service, err := resourcecontrollerv2.NewResourceControllerV2(options.ResourceControllerV2Options)
	if err != nil {
		return nil, err
	}
	return &Service{
		client: service,
	}, nil
}

// NewServiceWithAuthenticatorAndTimeout returns a Resource Controller Service that sends every request to serviceURL,
// authenticated by auth, and aborts each request, from dialing to reading the whole response body, after timeout. The
// managed Kubernetes controllers use it to look up the Cloud Object Storage instance of an OpenShift cluster's
// registry.
//
// Unlike NewService it never reads credentials from the environment: NewService builds an authenticator from
// IBM_CREDENTIALS_FILE or IBMCLOUD_* variables when it gets none, so a caller that lost its credentials would silently
// act as whatever identity the environment holds. Here a nil authenticator is an error, because the managed Kubernetes
// controllers must act only as the identity they resolved for the Cluster.
//
// Why a timeout: go-sdk-core's default HTTP client (core.DefaultHTTPClient, go-sdk-core v5.25.3
// base_service.go:782-786) has neither an overall Client.Timeout nor a ResponseHeaderTimeout, and the methods of the
// ResourceController interface take no context. Without a timeout, one response that never arrives would block the
// reconcile that waits for it for good. The HTTP client is a fresh core.DefaultHTTPClient() with Timeout set, installed
// with BaseService.SetHTTPClient, so go-sdk-core's pooled transport and its minimum TLS version 1.2 stay as they are, and
// no other client shares the timeout. SDK retries stay off, as go-sdk-core leaves them, so timeout bounds the whole call.
//
// Parameters:
//   - serviceURL is the Resource Controller API URL, for example resourcecontrollerv2.DefaultServiceURL or the rc entry
//     of --service-endpoint. It goes to the SDK as it is; empty selects the SDK's default,
//     resourcecontrollerv2.DefaultServiceURL.
//   - auth authenticates every request. It must not be nil, including a typed nil such as
//     (*core.IamAuthenticator)(nil): there is deliberately no fallback to the environment.
//   - timeout bounds each request (http.Client.Timeout) and must be positive.
//
// It makes no network call; go-sdk-core validates auth (for example that an IAM authenticator has an API key) but
// fetches the first token only on the first request.
func NewServiceWithAuthenticatorAndTimeout(serviceURL string, auth core.Authenticator, timeout time.Duration) (ResourceController, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("resource controller client request timeout is %s: pass a positive duration, for example 30s, "+
			"so that a Resource Controller response that never arrives cannot block the caller", timeout)
	}
	// core.IsNil also catches a typed nil inside the interface, which a plain auth == nil check would let through.
	if core.IsNil(auth) {
		return nil, errors.New("resource controller client authenticator is nil: pass the authenticator of the IBM Cloud " +
			"credentials the client acts as (a Resource Controller client built with an explicit authenticator never reads " +
			"credentials from the environment)")
	}
	rcClient, err := resourcecontrollerv2.NewResourceControllerV2(&resourcecontrollerv2.ResourceControllerV2Options{
		Authenticator: auth,
		URL:           serviceURL,
	})
	if err != nil {
		return nil, fmt.Errorf("creating the Resource Controller client for %s: %w", serviceURL, err)
	}
	// A new client per service: setting Timeout on a shared client would change every other client that uses it.
	httpClient := core.DefaultHTTPClient()
	httpClient.Timeout = timeout
	rcClient.Service.SetHTTPClient(httpClient)
	return &Service{client: rcClient}, nil
}
