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
	"fmt"
	"strings"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
)

// Ensure IBMCloudManagedMachinePool implements the typed validator interface. There is no defaulter (package doc).
var _ admission.Validator[*infrav1.IBMCloudManagedMachinePool] = &IBMCloudManagedMachinePool{}

// The pool's webhook does not list delete: no webhook ever rejects a pool deletion.
//+kubebuilder:webhook:verbs=create;update,path=/validate-infrastructure-cluster-x-k8s-io-v1alpha1-ibmcloudmanagedmachinepool,mutating=false,failurePolicy=fail,groups=infrastructure.cluster.x-k8s.io,resources=ibmcloudmanagedmachinepools,versions=v1alpha1,name=vibmcloudmanagedmachinepool.kb.io,sideEffects=None,admissionReviewVersions=v1;v1beta1

// IBMCloudManagedMachinePool validates IBMCloudManagedMachinePool objects. Its only rule is the feature gate on create;
// every field rule is a CEL rule on the type, and pool deletions are never rejected. It warns, without rejecting, about
// a RHEL spec.operatingSystem (operatingSystemWarnings).
type IBMCloudManagedMachinePool struct {
	// ManagedKubernetesEnabled is the value of the ManagedKubernetes feature gate. When false, CREATE is rejected and
	// every other operation is allowed.
	ManagedKubernetesEnabled bool
}

// SetupWebhookWithManager registers the validator with mgr's webhook server.
//
// mgr is the manager whose webhook server serves the validator.
func (r *IBMCloudManagedMachinePool) SetupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &infrav1.IBMCloudManagedMachinePool{}).
		WithValidator(r).
		Complete()
}

// ValidateCreate rejects the create while the feature gate is off and otherwise allows it.
//
// ctx is unused; pool is the IBMCloudManagedMachinePool being created.
func (r *IBMCloudManagedMachinePool) ValidateCreate(_ context.Context, pool *infrav1.IBMCloudManagedMachinePool) (admission.Warnings, error) {
	if !r.ManagedKubernetesEnabled {
		return nil, gateOffCreateError(machinePoolResource, "IBMCloudManagedMachinePool", pool.Name)
	}
	return operatingSystemWarnings(pool.Spec.OperatingSystem, ""), nil
}

// ValidateUpdate allows every update: the field rules (immutable pool name, flavor and zones) are CEL rules on the
// type. It warns when spec.operatingSystem changes to a RHEL value (operatingSystemWarnings).
//
// ctx is unused; oldPool and newPool are the stored and the updated IBMCloudManagedMachinePool.
func (r *IBMCloudManagedMachinePool) ValidateUpdate(_ context.Context, oldPool, newPool *infrav1.IBMCloudManagedMachinePool) (admission.Warnings, error) {
	return operatingSystemWarnings(newPool.Spec.OperatingSystem, oldPool.Spec.OperatingSystem), nil
}

// ValidateDelete allows every deletion: the pool controller drains before it removes workers, and blocking pool
// deletions is a regret other providers documented. The marker does not register delete, so the API server never
// calls it; it exists because the validator interface requires it.
//
// ctx and pool are unused.
func (r *IBMCloudManagedMachinePool) ValidateDelete(_ context.Context, _ *infrav1.IBMCloudManagedMachinePool) (admission.Warnings, error) {
	return nil, nil
}

// rhelOperatingSystemPrefix starts IBM's names of RHEL worker operating systems, for example RHEL_9_64.
const rhelOperatingSystemPrefix = "RHEL"

// operatingSystemWarnings returns an admission warning when spec.operatingSystem becomes a RHEL operating system: IBM
// deprecated RHEL workers on Red Hat OpenShift on IBM Cloud VPC clusters (4.22 is the last version that supports them,
// and RHCOS is IBM's default since 4.18, per IBM's documentation of 2026-11-05), so a pool on RHEL has to move to RHCOS
// before its cluster can go past 4.22. It only warns: IBM still offers RHEL_9_64 up to 4.22, and IBM validates the
// value for the cluster's distribution and version. A value that did not change warns no more, so that an unrelated
// update stays quiet. The pool's distribution is not known here (it is the control plane's), so the warning names
// OpenShift, where IBM offers RHEL.
//
// Parameters:
//   - operatingSystem is the new spec.operatingSystem.
//   - previous is the stored one; "" on create.
func operatingSystemWarnings(operatingSystem, previous string) admission.Warnings {
	if !strings.HasPrefix(operatingSystem, rhelOperatingSystemPrefix) || operatingSystem == previous {
		return nil
	}
	return admission.Warnings{fmt.Sprintf("spec.operatingSystem %s: IBM deprecated RHEL worker nodes on Red Hat OpenShift "+
		"on IBM Cloud VPC clusters; OpenShift 4.22 is the last version that supports them, and RHCOS is IBM's default since "+
		"4.18. Omit spec.operatingSystem or set RHCOS for a new pool; IBM's way from RHEL to RHCOS is a new pool", operatingSystem)}
}
