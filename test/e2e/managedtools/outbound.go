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

package managedtools

import (
	"fmt"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
)

// OutboundTrafficProtectionVariable is the e2e configuration variable that the managed flavor templates read into the
// control plane's spec.outboundTrafficProtection.
const OutboundTrafficProtectionVariable = "OUTBOUND_TRAFFIC_PROTECTION"

// ValidateLaneOutboundTrafficProtection returns an error unless value, the value of OutboundTrafficProtectionVariable,
// is "Disabled". The templates default to Enabled, IBM's default, which blocks the workers' public egress, and every
// lane runs workloads from a public registry (the PodDisruptionBudget probe of the IKS lane pulls
// registry.k8s.io/e2e-test-images/busybox), so the lanes create their clusters with the protection Disabled, through
// CAPIBM, without any change outside it.
//
// Parameters:
//   - value is the variable's value as the lane reads it from the e2e configuration or the environment.
func ValidateLaneOutboundTrafficProtection(value string) error {
	if value != string(controlplanev1.OutboundTrafficProtectionDisabled) {
		return fmt.Errorf("%s is %q; the managed lanes need %q (test/e2e/config/ibmcloud-e2e-managed.yaml sets it), so "+
			"that their workers pull the public images of the lanes through the public gateways of their subnets; unset "+
			"it in the environment", OutboundTrafficProtectionVariable, value, controlplanev1.OutboundTrafficProtectionDisabled)
	}
	return nil
}
