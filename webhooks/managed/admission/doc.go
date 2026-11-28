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

// Package managed implements the validating admission webhooks of the IBM Cloud managed Kubernetes kinds
// (IBMCloudManagedCluster, IBMCloudManagedControlPlane, IBMCloudManagedMachinePool; IKS and ROKS on VPC Gen2).
//
// Why it exists: every rule that fits into a CRD schema is a CEL rule on the types (api/managed/...), where it is
// tested next to the fields it guards. Four rules do not fit there, so they live here:
//
//   - The feature gate. With the ManagedKubernetes gate off the controllers do not run, but the webhooks stay
//     registered and reject only CREATE for the gate, naming EXP_MANAGED_KUBERNETES. An unregistered webhook would give
//     an opaque "webhook not found" error and block updates and deletes of objects that already exist. The delete
//     guards (below) run with the gate off too: a deletionTimestamp cannot be taken back, so a deletion admitted while
//     the gate is off is carried out once the gate is on again, and an InfraCluster, which has no finalizer, goes at
//     once.
//   - The control plane minor step. spec.version may rise only to a minor that IBM's upgrade path lists for the cluster
//     (status.controlPlaneVersion.available, which the controller writes from IBM), never go below the control plane's
//     minor, and, while a control plane update to a newer minor is in progress (status.controlPlaneVersion.target, or
//     status.versionUpdateRequest with VersionUpToDate UpgradePending), not move to another minor above the control
//     plane's.
//     The observed minor is in status.controlPlaneVersion.current, written in IBM's version grammar
//     (pkg/util/ibmversion), and no status field can be seen by a CEL rule on spec.
//   - The IBM cluster name when spec.ibmCloudClusterName is omitted. The name is then the Cluster's metadata.name,
//     which a control plane created from a template does not know yet (only the Cluster's spec.controlPlaneRef
//     tells), so CEL cannot check it. IBM refuses createCluster for a name that breaks its rule (pkg/util/ibmclustername),
//     and a Cluster name may break it (more than 32 characters, or a digit first): the webhook rejects such a control
//     plane and asks for spec.ibmCloudClusterName. A valid name gets a warning, which CEL cannot give either: IBM names
//     are unique per account, Cluster names only per namespace. An explicit spec.ibmCloudClusterName is checked by the
//     CRD schema and again here with the same validator, so both layers and the controller apply one rule.
//   - The delete guards of IBMCloudManagedControlPlane and IBMCloudManagedCluster. Whether a deletion is safe
//     depends on other objects: the owning Cluster and, for the InfraCluster, whether the Cluster's
//     spec.infrastructureRef still names it and the Cluster's control plane. A control plane deleted on its own would
//     delete the IBM cluster while the CAPI objects remain; an InfraCluster deleted on its own (it has no finalizer)
//     would take away the resource group and the credentials holder that the control plane needs to find and delete
//     its IBM cluster. The InfraCluster stays guarded while its Cluster is being deleted, until the control plane is
//     gone: Cluster API deletes it only after the control plane, so an earlier deletion comes from a tool that deletes
//     every object at once (kubectl delete -f, a GitOps prune).
//
// Pool deletions are never rejected: blocking them is the regret CAPZ documented, and the pool controller drains
// before it removes workers.
//
// Conventions: CAPIBM's typed validators (controller-runtime admission.Validator[T]) registered with
// ctrl.NewWebhookManagedBy, one file per kind, and the CAPIBM marker style (path /validate-<group>-<version>-<kind>,
// failurePolicy=fail, sideEffects=None). There is no defaulter: the managed API has no defaults (no defaulted version
// either: spec.version names only a minor, and IBM picks the patch; KAL forbids +kubebuilder:default), and
// "omitted means X" is resolved by the controllers. Dependencies are explicit fields of the validator structs, never
// globals: the gate value (so tests set it per object, and cmd/main.go passes feature.Gates once) and, for the two
// delete guards and the Cluster lookup of the name check, a client.Reader. The reader must be the manager's API
// reader, because a cached read could miss a deletionTimestamp that was set a moment ago and because the webhook
// should not start informers of its own. The webhooks never call IBM Cloud, and when a read for a delete guard fails
// they reject the deletion (fail closed): the guards exist to prevent an unrecoverable IBM cluster deletion, so
// "allowed because the check could not run" would defeat them. The Cluster lookup of the name check is the opposite
// (fail open): a failed list only leaves the Cluster unknown, the warning becomes generic, and the control plane
// controller checks the name before it calls IBM, so nothing is lost by admitting the object.
package managed
