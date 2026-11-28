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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmclustername"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// Ensure IBMCloudManagedControlPlane implements the typed validator interface. There is no defaulter (package doc).
var _ admission.Validator[*controlplanev1.IBMCloudManagedControlPlane] = &IBMCloudManagedControlPlane{}

//+kubebuilder:webhook:verbs=create;update;delete,path=/validate-controlplane-cluster-x-k8s-io-v1alpha1-ibmcloudmanagedcontrolplane,mutating=false,failurePolicy=fail,groups=controlplane.cluster.x-k8s.io,resources=ibmcloudmanagedcontrolplanes,versions=v1alpha1,name=vibmcloudmanagedcontrolplane.kb.io,sideEffects=None,admissionReviewVersions=v1;v1beta1

// IBMCloudManagedControlPlane validates IBMCloudManagedControlPlane objects: on create the feature gate and the IBM
// cluster name (IBM's rule, and a warning when the name defaults to the Cluster's), on update the control plane minor
// step and a warning when spec.outboundTrafficProtection changes, and on delete the delete guard, whatever the feature
// gate value. It never calls IBM Cloud.
type IBMCloudManagedControlPlane struct {
	// ManagedKubernetesEnabled is the value of the ManagedKubernetes feature gate. When false, CREATE is rejected and
	// updates are allowed unchecked, because no controller reconciles the object and the controller repeats the
	// minor-step check once the gate is on again. DELETE still passes the delete guard: a deletionTimestamp cannot be
	// taken back, so a control plane deleted while the gate is off would only run its delete flow once the gate is on
	// again (no more kubeconfig refresh or control plane updates, and the IBM cluster deleted as soon as the Cluster's
	// pools are gone), while its Cluster stays.
	ManagedKubernetesEnabled bool

	// Reader reads the owning Cluster for the delete guard and, on create, lists the Clusters of the namespace to find
	// the Cluster whose name becomes the IBM cluster name when spec.ibmCloudClusterName is omitted. It must be the
	// manager's API reader (mgr.GetAPIReader()), see the package documentation; nil is a construction error.
	Reader client.Reader
}

// SetupWebhookWithManager registers the validator with mgr's webhook server. It fails when Reader is nil, so that a
// wiring mistake stops the manager at startup instead of failing admission requests.
//
// mgr is the manager whose webhook server serves the validator.
func (r *IBMCloudManagedControlPlane) SetupWebhookWithManager(mgr ctrl.Manager) error {
	if err := requireReader("IBMCloudManagedControlPlane", r.Reader); err != nil {
		return err
	}
	return ctrl.NewWebhookManagedBy(mgr, &controlplanev1.IBMCloudManagedControlPlane{}).
		WithValidator(r).
		Complete()
}

// ValidateCreate rejects the create while the feature gate is off. Otherwise it checks the IBM cluster name the
// control plane will use against IBM's rule (ibmclustername.Problem), because IBM refuses createCluster for any other
// name (HTTP 400, code E0125) and the name cannot be changed once the control plane exists:
//   - spec.ibmCloudClusterName, when set, must follow the rule. The CRD schema checks the same rule before any
//     validating webhook runs; this check uses the same validator and rule text as the controller
//     (ibmclustername.Problem and Rule), so the webhook's answer stays right on its own if the schema is older.
//   - When it is omitted, the IBM name is the Cluster's metadata.name. A Cluster name is a DNS name that IBM may refuse
//     (longer than 32 characters, or a digit first), so when the Cluster is known the create is rejected with the
//     advice to set spec.ibmCloudClusterName. A valid Cluster name is allowed with a warning, because it is unique
//     only per namespace while IBM names are unique per account. When the Cluster is not known yet, the warning is
//     generic and the controller checks the name before it calls IBM.
//
// ctx is the admission request's context, used only to find the Cluster that names the IBM cluster; cp is the
// control plane being created.
func (r *IBMCloudManagedControlPlane) ValidateCreate(ctx context.Context, cp *controlplanev1.IBMCloudManagedControlPlane) (admission.Warnings, error) {
	if !r.ManagedKubernetesEnabled {
		return nil, gateOffCreateError(controlPlaneResource, "IBMCloudManagedControlPlane", cp.Name)
	}
	if cp.Spec.IBMCloudClusterName != "" {
		if err := validateIBMCloudClusterName(cp.Spec.IBMCloudClusterName); err != nil {
			return nil, apierrors.NewInvalid(controlPlaneGroupKind, cp.Name, field.ErrorList{err})
		}
		return nil, nil
	}
	clusterName := r.owningClusterName(ctx, cp)
	if err := validateDefaultedClusterName(clusterName); err != nil {
		return nil, apierrors.NewInvalid(controlPlaneGroupKind, cp.Name, field.ErrorList{err})
	}
	return admission.Warnings{ibmCloudClusterNameWarning(clusterName)}, nil
}

// validateIBMCloudClusterName checks an explicit spec.ibmCloudClusterName against IBM's cluster name rule. It returns
// nil when the name follows the rule.
//
// name is the non-empty spec.ibmCloudClusterName of the control plane being created.
func validateIBMCloudClusterName(name string) *field.Error {
	problem := ibmclustername.Problem(name)
	if problem == "" {
		return nil
	}
	return field.Invalid(field.NewPath("spec", "ibmCloudClusterName"), name, fmt.Sprintf(
		"IBM would refuse to create a cluster with this name: it %s; %s", problem, ibmclustername.Rule))
}

// validateDefaultedClusterName checks the Cluster name that becomes the IBM cluster name when spec.ibmCloudClusterName
// is omitted. It returns nil when the name follows IBM's rule or is not known. The error is a Required error on
// spec.ibmCloudClusterName, because setting that field is the fix: the Cluster's name is immutable, and the field
// cannot be added after the control plane is created.
//
// clusterName is the Cluster's metadata.name (owningClusterName); "" when the Cluster is not known yet.
func validateDefaultedClusterName(clusterName string) *field.Error {
	if clusterName == "" {
		return nil
	}
	problem := ibmclustername.Problem(clusterName)
	if problem == "" {
		return nil
	}
	return field.Required(field.NewPath("spec", "ibmCloudClusterName"), fmt.Sprintf(
		"without it the IBM cluster would be named after Cluster %q, and IBM would refuse that name: it %s; %s; set "+
			"spec.ibmCloudClusterName to a name that follows this rule (it cannot be added after the control plane is "+
			"created)", clusterName, problem, ibmclustername.Rule))
}

// ValidateUpdate checks the control plane minor step, and only when spec.version changed: an unrelated
// update must never be blocked because status moved after the version was admitted, for example while IBM applied
// the previous update. An update of spec.outboundTrafficProtection after which CAPIBM changes the IBM cluster is allowed
// with a warning that says what it does to the running workers (outboundTrafficProtectionWarning). With the feature gate
// off every update is allowed without a warning.
//
// ctx is unused; oldCP is the stored object, whose status.controlPlaneVersion.current is the observed control plane
// version, whose status.controlPlaneVersion.available are the minors IBM's upgrade path lists for it, and whose
// status.controlPlaneVersion.target, status.versionUpdateRequest and VersionUpToDate condition tell a control plane
// update in progress (controlPlanesUpdatesInProgress); newCP is the object as the request would store it.
func (r *IBMCloudManagedControlPlane) ValidateUpdate(_ context.Context, oldCP, newCP *controlplanev1.IBMCloudManagedControlPlane) (admission.Warnings, error) {
	if !r.ManagedKubernetesEnabled {
		return nil, nil
	}
	var warnings admission.Warnings
	if warning := outboundTrafficProtectionWarning(oldCP, newCP); warning != "" {
		warnings = append(warnings, warning)
	}
	if oldCP.Spec.Version == newCP.Spec.Version {
		return warnings, nil
	}
	if err := validateMinorStep(oldCP.Status.ControlPlaneVersion.Current, newCP.Spec.Version,
		oldCP.Status.ControlPlaneVersion.Available, versionUpdatesInProgress(oldCP)); err != nil {
		return warnings, apierrors.NewInvalid(controlPlaneGroupKind, newCP.Name, field.ErrorList{err})
	}
	return warnings, nil
}

// versionUpdateInProgress is one sign in the stored status that the control plane is being moved to another version.
type versionUpdateInProgress struct {
	// version is the version it moves to, in IBM's grammar: IBM's target ("4.23.3_1560_openshift") or the version
	// CAPIBM requested ("4.23_openshift").
	version string
	// evidence names the status that shows it, for the rejection message.
	evidence string
}

// versionUpdatesInProgress returns the control plane updates the stored status shows in progress, from either side:
//
//   - IBM's: status.controlPlaneVersion.target, IBM's targetVersion, which IBM sets when it takes an update and keeps
//     for the update's whole length (Confirmed by the IKS API team, 2026-11-23, and observed on IBM Cloud for IKS 1.35
//     to 1.36 and ROKS 4.21 to 4.22). It is reported whatever spec.version and the condition say now, because the spec
//     may have been set back to the control plane's minor meanwhile, which turns the condition True while IBM still
//     runs the update; validateMinorStep counts it only when its minor is above the control plane's (a patch IBM
//     applies is no minor update).
//   - CAPIBM's: status.versionUpdateRequest.version while VersionUpToDate is False with the reason UpgradePending,
//     which the controller sets when it requests the update and keeps while it waits for IBM to show it (the pending
//     grace) and while IBM runs it; a refusal, a hold, a cancellation and a failed update each have their own reason,
//     and nothing of the request is in progress then.
//
// The webhook reads what the controller already writes from IBM's state on every poll; it keeps no record of its own.
//
// cp is the stored object.
func versionUpdatesInProgress(cp *controlplanev1.IBMCloudManagedControlPlane) []versionUpdateInProgress {
	var updates []versionUpdateInProgress
	if target := cp.Status.ControlPlaneVersion.Target; target != "" {
		updates = append(updates, versionUpdateInProgress{version: target,
			evidence: "status.controlPlaneVersion.target " + target})
	}
	condition := meta.FindStatusCondition(cp.Status.Conditions,
		controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition)
	if requested := cp.Status.VersionUpdateRequest.Version; requested != "" && condition != nil &&
		condition.Status == metav1.ConditionFalse &&
		condition.Reason == controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason {
		updates = append(updates, versionUpdateInProgress{version: requested,
			evidence: "status.versionUpdateRequest.version " + requested + ", VersionUpToDate UpgradePending"})
	}
	return updates
}

// outboundTrafficProtectionValueBefore returns the outbound traffic protection an update of spec.outboundTrafficProtection
// starts from: the stored spec value, or, when the stored spec omits it, the value IBM last reported
// (status.outboundTrafficProtection), because CAPIBM leaves an omitted value as IBM reports it; "" when neither is known.
//
// oldCP is the stored object.
func outboundTrafficProtectionValueBefore(oldCP *controlplanev1.IBMCloudManagedControlPlane) controlplanev1.OutboundTrafficProtectionPolicy {
	if oldCP.Spec.OutboundTrafficProtection != "" {
		return oldCP.Spec.OutboundTrafficProtection
	}
	return oldCP.Status.OutboundTrafficProtection
}

// outboundTrafficProtectionWarning returns the admission warning of an update after which CAPIBM changes the outbound
// traffic protection of the IBM cluster, or "" when it changes nothing: an update that removes the value (CAPIBM then
// stops managing it and changes nothing), and one that sets the value the cluster has already (the stored spec value,
// or IBM's reported value when the stored spec omits it). A value set while IBM has reported none yet warns, because
// CAPIBM changes the cluster if IBM reports the other value. The change is allowed: the field is mutable, and CAPIBM
// applies it to the IBM cluster. The warning says what the change does to the running workers, because enabling the
// protection cuts the public traffic of workloads at once.
//
// oldCP is the stored object; newCP is the object as the request would store it.
func outboundTrafficProtectionWarning(oldCP, newCP *controlplanev1.IBMCloudManagedControlPlane) string {
	after := newCP.Spec.OutboundTrafficProtection
	switch {
	case after == "", after == outboundTrafficProtectionValueBefore(oldCP):
		return ""
	case after == controlplanev1.OutboundTrafficProtectionEnabled:
		return "spec.outboundTrafficProtection changes to Enabled: CAPIBM asks IBM to block the public outbound traffic of " +
			"every worker of the cluster, so workloads that pull images from public registries or call public services " +
			"(on OpenShift also OperatorHub) stop reaching them; IBM's own services stay reachable"
	default:
		return "spec.outboundTrafficProtection changes to Disabled: CAPIBM asks IBM to let every worker of the cluster reach " +
			"public destinations through the public gateways of its subnets"
	}
}

// ValidateDelete is the delete guard of IBMCloudManagedControlPlane: deleting the control plane deletes the IBM
// cluster with every worker pool, so a control plane deleted on its own (kubectl, a GitOps prune or a forced replace)
// would destroy the cluster while the CAPI objects remain. The deletion is allowed when clusterctl move deletes the
// object (delete-for-move), when no IBM cluster can exist yet, and when the owning Cluster is gone or being deleted,
// because Cluster API deletes the control plane as part of the Cluster's deletion; otherwise it is rejected with
// "delete Cluster <name> instead". The guard runs whatever the feature gate value (see ManagedKubernetesEnabled). The
// checks that need no read run first, so most allowed deletions read nothing.
//
// ctx is the admission request's context, used for the Cluster read; cp is the control plane being deleted.
func (r *IBMCloudManagedControlPlane) ValidateDelete(ctx context.Context, cp *controlplanev1.IBMCloudManagedControlPlane) (admission.Warnings, error) {
	if isBeingMoved(cp) || noIBMClusterCanExist(cp) {
		return nil, nil
	}
	if err := requireReader("IBMCloudManagedControlPlane", r.Reader); err != nil {
		return nil, apierrors.NewInternalError(err)
	}
	cluster, err := ownerCluster(ctx, r.Reader, cp, "IBMCloudManagedControlPlane")
	if err != nil || cluster == nil || !cluster.DeletionTimestamp.IsZero() {
		return nil, err
	}
	return nil, apierrors.NewForbidden(controlPlaneResource, cp.Name, fmt.Errorf(
		"delete Cluster %s instead; deleting the control plane alone would delete the IBM cluster", cluster.Name))
}

// validateMinorStep checks a new spec.version against the control plane's observed minor and IBM's upgrade path for the
// cluster: it may not go below the observed minor, because IBM cannot downgrade a control plane, and may go above it
// only to a minor that IBM's upgrade path lists for the cluster (status.controlPlaneVersion.available), because IBM
// updates a control plane only to a version it lists and CAPIBM runs no unattended upgrade chains. The versions do not
// form a line (after OpenShift 4.22 both 4.23 and 5.0 follow), so the webhook names no next minor of its own. It never
// calls IBM:
// the controller writes the list from IBM's upgrade path at least once an hour and whenever the control plane's version
// changes, and checks spec.version against IBM's answer again before it requests anything. It returns nil when the
// step is allowed.
//
// While a control plane update to a minor above the observed one is in progress (inProgress), spec.version may also not
// move to another minor above the observed one, even one the list holds: status.controlPlaneVersion.current and the
// list stay those of the old minor until IBM has finished, so after OpenShift 4.22 a switch from a 4.23 in progress to
// 5.0 would be admitted, and once 4.23 is done the controller would request 5.0 on its own: two control plane updates,
// and with Automatic pools two worker rollouts, from one decision taken against a state that no longer holds. That is
// the unattended chain this check exists to prevent, so the user chooses the next minor once
// status.controlPlaneVersion.current reports the new one. The minor of the update itself and the observed minor (which
// stops CAPIBM from requesting more; IBM finishes an update it took) are still admitted.
//
// observed is the stored status.controlPlaneVersion.current in IBM's grammar ("1.36.5_1537", "4.21.35_1537_openshift");
// empty means no control plane was observed yet, so there is nothing to step from and every value passes. desired is
// the new spec.version (MAJOR.MINOR, already checked by CEL). available is the stored
// status.controlPlaneVersion.available; an entry that does not parse is ignored (only the controller writes it).
// inProgress are the control plane updates the stored status shows (versionUpdatesInProgress); one whose version does
// not parse, or whose minor is not above the observed one (a patch IBM applies), is ignored (only the controller writes
// them, and the controller requests nothing for a record it cannot parse). An observed value that does not parse is
// rejected rather than skipped: the controller writes only values that parse (IBM's version without the " (pending)"
// marker), so an unparsable one was written by hand, and letting a version change through unchecked could start a skip.
func validateMinorStep(observed, desired string, available []string, inProgress []versionUpdateInProgress) *field.Error {
	path := field.NewPath("spec", "version")
	if observed == "" {
		return nil
	}
	want, err := ibmversion.ParseMinor(desired)
	if err != nil {
		return field.Invalid(path, desired, err.Error())
	}
	current, err := ibmversion.Parse(observed)
	if err != nil {
		return field.Invalid(path, desired, fmt.Sprintf("cannot check the minor step against status.controlPlaneVersion.current "+
			"%q (%v); the controller rewrites status.controlPlaneVersion.current from IBM on its next poll, retry the change "+
			"after that", observed, err))
	}
	currentMinor := current.MinorVersion()
	switch cmp := want.Compare(currentMinor); {
	case cmp < 0:
		return field.Invalid(path, desired, fmt.Sprintf("a control plane cannot be downgraded: it runs %s "+
			"(status.controlPlaneVersion.current %s), so the lowest allowed value is %s", currentMinor, observed, currentMinor))
	case cmp == 0:
		return nil
	}
	for _, update := range inProgress {
		moving, err := ibmversion.Parse(update.version)
		if err != nil {
			continue
		}
		if minor := moving.MinorVersion(); minor.Compare(currentMinor) > 0 && minor != want {
			return field.Invalid(path, desired, fmt.Sprintf("a control plane update to %s is in progress (%s): an update in "+
				"progress cannot be redirected, and CAPIBM runs no unattended upgrade chains, so spec.version can only be "+
				"%s, or %s to request nothing more, until status.controlPlaneVersion.current reports %s; then raise it to a minor "+
				"status.controlPlaneVersion.available lists for %s", minor, update.evidence, minor, currentMinor, minor, minor))
		}
	}
	var listed []string
	for _, entry := range available {
		minor, err := ibmversion.ParseMinor(entry)
		if err != nil {
			continue
		}
		if minor == want {
			return nil
		}
		listed = append(listed, minor.String())
	}
	// An empty list is either IBM's answer (nothing newer) or a path the controller could not read yet; only the
	// controller knows which, and its VersionUpToDate message says so (it names a failed read).
	allowed := "none (IBM's upgrade path lists no newer minor for this cluster, or the controller has not read it " +
		"yet or cannot read it, which the VersionUpToDate message then says)"
	if len(listed) > 0 {
		allowed = strings.Join(listed, ", ")
	}
	return field.Invalid(path, desired, fmt.Sprintf("the control plane moves only to a minor IBM's upgrade path for this cluster "+
		"lists: it runs %s (status.controlPlaneVersion.current %s), and status.controlPlaneVersion.available lists %s; raise "+
		"spec.version to a minor listed there (the controller refreshes the list from IBM at least once an hour and "+
		"whenever the control plane's version changes)", currentMinor, observed, allowed))
}

// owningClusterName returns the name of the Cluster that cp belongs to, whose metadata.name becomes the IBM cluster
// name when spec.ibmCloudClusterName is omitted, or "" when it cannot be told. The cluster-name label or the Cluster
// owner reference answers without a read (clusterNameOf). A control plane created from a clusterctl template has
// neither yet (the template sets only a name, and CAPI adds the owner reference when its Cluster controller first
// reconciles), so the Clusters of the namespace are listed and the one whose spec.controlPlaneRef names cp is taken;
// kubectl apply of a template creates the Cluster first, because it is the first document. The lookup itself never
// fails the request: a list error, no match, or more than one match (the owner is then not known) gives "", which
// leaves the name check to the controller and makes the warning generic.
//
// ctx is the admission request's context, used for the list and its logger; cp is the control plane being created.
func (r *IBMCloudManagedControlPlane) owningClusterName(ctx context.Context, cp *controlplanev1.IBMCloudManagedControlPlane) string {
	if name := clusterNameOf(cp); name != "" {
		return name
	}
	// A nil Reader is a construction error that SetupWebhookWithManager reports; a request never reaches it in a
	// manager, so it only guards direct calls. A Cluster cannot reference a control plane without a name.
	if r.Reader == nil || cp.Name == "" {
		return ""
	}
	clusters := &clusterv1.ClusterList{}
	if err := r.Reader.List(ctx, clusters, client.InNamespace(cp.Namespace)); err != nil {
		ctrl.LoggerFrom(ctx).V(4).Info("Cannot list Clusters to find the Cluster that names the IBM cluster; the "+
			"controller checks the name, and the ibmCloudClusterName warning uses the generic text",
			"namespace", cp.Namespace, "error", err.Error())
		return ""
	}
	name := ""
	for i := range clusters.Items {
		if !refersTo(clusters.Items[i].Spec.ControlPlaneRef, controlPlaneGroupKind, cp.Name) {
			continue
		}
		if name != "" {
			return ""
		}
		name = clusters.Items[i].Name
	}
	return name
}

// ibmCloudClusterNameWarning is the admission warning for a control plane without spec.ibmCloudClusterName. Its
// middle part says what the omission means ("the IBM cluster will be named <Cluster name>; IBM names are unique per
// account, so other namespaces or management clusters using the same name will conflict"); the prefix names the
// omitted field and the suffix tells the user how to choose a name.
//
// clusterName is the name of the Cluster that the control plane belongs to (owningClusterName); when it is empty,
// the text says that the name comes from the Cluster instead of naming it.
func ibmCloudClusterNameWarning(clusterName string) string {
	target := clusterName
	if target == "" {
		target = "after its Cluster (the Cluster's metadata.name)"
	}
	return fmt.Sprintf("spec.ibmCloudClusterName is omitted: the IBM cluster will be named %s; IBM names are unique "+
		"per account, so other namespaces or management clusters using the same name will conflict; set "+
		"spec.ibmCloudClusterName (immutable) to choose a name", target)
}
