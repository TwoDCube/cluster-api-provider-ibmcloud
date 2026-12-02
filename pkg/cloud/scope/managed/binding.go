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
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmclustername"
)

// This file decides the binding of an IBMCloudManagedControlPlane: which IBM cluster ID it stands for (the rows that
// DecideBinding lists, and their delete mode). The binding is never about credentials; the IAM identity CAPIBM acts as
// is resolved separately, through the Cluster's IBMCloudManagedCluster, so DecideBinding has no credential input. It
// is pure: the control plane controller makes the one GetCluster call that BindingInput.Lookup names, runs the
// ownership proof when a decision asks for it, and carries out the decision.
//
// Trust: status is written only by controllers and IBM's answers are IBM's, so both are trusted; Secret annotations,
// Secret contents and spec.controlPlaneEndpoint can be written by anyone in the namespace, so a cluster they point at
// is never bound without the candidate checks and, for rows 2 and 5, the proof of possession.
//
// Resource group: every lookup, by ID or by name, sends the IBMCloudManagedCluster's resource group as
// X-Auth-Resource-Group, because IBM needs it on every request that names a cluster: Confirmed by the IKS API team
// (2026-11-28). IBM's 404 codes do not tell a cluster that is gone from one IBM does not find in that resource group
// (kubernetesservice.ClassNotFound), so a 404 to a lookup by ID never counts as "the cluster is gone" on its own. Rows 3
// and 4 change nothing in IBM Cloud: row 3 waits, and row 4 is terminal and never creates a replacement.
//
// The group a lookup sends can differ from the bound cluster's. IBM never changes a cluster's resource group ("after
// the cluster is created, you can't change its resource group", IBM's "Creating VPC clusters" documentation) and
// spec.resourceGroup.id is immutable, but Cluster.spec.infrastructureRef can be pointed at another
// IBMCloudManagedCluster (Cluster API's Cluster webhook forbids only removing it), and an IBMCloudManagedCluster can be
// re-created with another value where its admission webhook does not stop the deletion. A lookup by ID whose header
// names a group the credentials cannot see is answered 404 G0004, IBM's answer for a cluster it does not know
// (observed on IBM Cloud 2026-11-29, eu-de, IKS 1.36.5_1537 cx2.2x4; assumptions.go "Binding:"); for a group they can
// see that does not hold the cluster it is not yet verified against IBM Cloud (assumed the same). If IBM returns the
// cluster, the candidate check of its resource group (candidateProblems) decides row 1b or 2b, which change nothing. If
// IBM answers 404, the lookup decides row 3 or 4, which change nothing in the normal flow; in delete mode, though, the
// finalizer would go after row 4 without a DELETE and leave a live cluster running unmanaged, so the delete flow lets it
// go only with evidence that does not depend on the header: IBM's account-wide cluster listing (it names no cluster and
// so carries no resource group) must not show the cluster alive in any resource group, and no CAPIBM kubeconfig of that
// ID may still authenticate.

// The IBM cluster attributes the candidate checks expect. kubernetesservice keeps its own copy of the provider
// unexported, so the values are repeated here; IBM's getCluster returned exactly these tokens for IKS and ROKS clusters
// (observed on IBM Cloud).
const (
	// bindingTypeKubernetes is the getCluster type of an IKS cluster.
	bindingTypeKubernetes = "kubernetes"
	// bindingTypeOpenShift is the getCluster type of a ROKS cluster.
	bindingTypeOpenShift = "openshift"
	// bindingProviderVPCGen2 is the only provider CAPIBM manages: VPC Gen2 (no classic infrastructure, no Satellite).
	bindingProviderVPCGen2 = "vpc-gen2"
)

// bindingDefaultPort is the port of an https URL that names none. It equals assumptions.go's defaultControlPlanePort,
// which is added together with the kubeconfig step, so the binding keeps its own copy.
const bindingDefaultPort = "443"

// EffectiveClusterName returns the IBM cluster name of a control plane: spec.ibmCloudClusterName when set, otherwise
// the CAPI Cluster's metadata.name. The result is checked against IBM's cluster name rule (ibmclustername.Problem)
// before any IBM call uses it, because IBM refuses createCluster for any other name (HTTP 400, code E0125), and a
// name IBM refuses can never match an IBM cluster. The admission webhook checks the same rule, but it cannot always
// tell the Cluster whose name is the default, and a Cluster name is a DNS-1123 name that may break IBM's rule (longer
// than 32 characters, or a digit first); an explicit spec.ibmCloudClusterName reaches here unchecked only from an
// object stored before the rule was enforced.
//
// Parameters:
//   - ibmCloudClusterName: spec.ibmCloudClusterName of the IBMCloudManagedControlPlane; "" when omitted.
//   - clusterName: metadata.name of the owning CAPI Cluster.
//
// It returns an error that names the value, where it came from, what breaks IBM's rule, the rule and the fix when the
// name is not acceptable; the caller reports it as Terminal(InvalidConfiguration).
func EffectiveClusterName(ibmCloudClusterName, clusterName string) (string, error) {
	name, source := ibmCloudClusterName, "spec.ibmCloudClusterName"
	if name == "" {
		name, source = clusterName, "the Cluster's metadata.name (spec.ibmCloudClusterName is omitted)"
	}
	if problem := ibmclustername.Problem(name); problem != "" {
		// Both sources are fixed for the life of the object: the Cluster's name is immutable, and
		// spec.ibmCloudClusterName can be neither changed nor added after creation. The only fix is a new Cluster,
		// which is cheap because CAPIBM never sent this name to IBM.
		return "", fmt.Errorf("the IBM cluster name %q, taken from %s, %s; %s; CAPIBM sends no request to IBM "+
			"with this name, and spec.ibmCloudClusterName cannot be added or changed after creation, so delete this "+
			"Cluster and create it again with spec.ibmCloudClusterName set to a name that follows the rule",
			name, source, problem, ibmclustername.Rule)
	}
	return name, nil
}

// OwnershipProof is the outcome of the proof of possession for a candidate of rows 2 and 5 (ProvesOwnership): the
// kubeconfig Secret's credential passed, or failed, the cluster-admin access review against the candidate's own control
// plane URL. The proof does not depend on the identity CAPIBM acts as: comparing the certificate's subject with it
// would fail after a key rotation, or on a clusterctl move target that runs with other credentials.
type OwnershipProof string

const (
	// OwnershipProofNotAttempted means the caller did not run the proof; the zero value "" means the same. A caller that
	// does not run the proof passes it, and rows 2 and 5 then never bind; a decision with ProofNeeded tells the caller
	// that running the proof could change it.
	OwnershipProofNotAttempted OwnershipProof = "NotAttempted"
	// OwnershipProofProven means ProvesOwnership returned true for the candidate.
	OwnershipProofProven OwnershipProof = "Proven"
	// OwnershipProofFailed means the proof ran and did not pass (TLS, 401, access review denied, or a Secret without an
	// inline client certificate, such as one that holds a bearer token).
	OwnershipProofFailed OwnershipProof = "Failed"
	// OwnershipProofWaiting means the proof could not run yet because IBM does not report the candidate's URL that
	// spec.endpoints.management selects (IBM sets the private service endpoint and VPE URLs once the control plane is
	// deployed, and they may come after masterURL). The credential is sent to no other URL, so nothing failed: rows 2
	// and 5 wait (BindingWait) and the proof runs again on the next reconcile. ProofFailure says what it waits for.
	OwnershipProofWaiting OwnershipProof = "Waiting"
)

// BindingInput is everything DecideBinding decides on. Only status fields and IBM's answer are trusted (see the file
// comment).
type BindingInput struct {
	// StatusClusterID is status.clusterID; "" when no cluster is bound yet or after clusterctl move.
	StatusClusterID string

	// SecretClusterID is the cluster-id annotation of the <cluster>-kubeconfig Secret (CAPIBM-owned or
	// user-provided); "" when there is no Secret or no annotation. Untrusted: it only selects the candidate of row 2.
	SecretClusterID string

	// Endpoint is spec.controlPlaneEndpoint; the zero value when unset. Untrusted at create time: it only marks the
	// cluster as existing (rows 5 and 8), it never proves ownership.
	Endpoint controlplanev1.APIEndpoint

	// SecretServer is the server CAPIBM recorded in the annotations of its kubeconfig Secret, which follows IBM's
	// control plane URL when it changes; "" when unknown. EndpointMatches compares it as well.
	SecretServer string

	// SecretPresent is true when the <cluster>-kubeconfig Secret exists, CAPIBM-owned or user-provided. In normal mode a
	// failed proof of row 5 is OwnershipNotProven (row 5b) only with a Secret, whose credential a fresh admin kubeconfig
	// can replace; without one (manifests copied instead of moved) the cluster stays a same-named one CAPIBM cannot prove
	// (row 7).
	SecretPresent bool

	// Intent is status.createIntent: the create attempts whose outcome is not known.
	Intent controlplanev1.CreateIntent

	// Name is the effective IBM cluster name (EffectiveClusterName). Required.
	Name string

	// ResourceGroupID is spec.resourceGroup.id of the Cluster's IBMCloudManagedCluster. Required.
	ResourceGroupID string

	// VPCID is status.vpc.id of the Cluster's IBMCloudManagedCluster: the VPC every create request of this control
	// plane names (spec.vpc is immutable). Row 6 binds a same-named cluster only when IBM reports this VPC among its
	// vpcs. "" (the VPC is not resolved) never matches, so row 6 cannot bind then.
	VPCID string

	// Distribution is spec.distribution; it selects the IBM cluster type the candidate must have. Required.
	Distribution controlplanev1.Distribution

	// Found is the cluster the one GetCluster call named by Lookup returned; nil when IBM answered 404
	// (kubernetesservice.ClassNotFound). Any other error of that call is the caller's to handle (by its
	// kubernetesservice.Classify class, for example Transient) and never reaches DecideBinding.
	Found *kubernetesservice.Cluster

	// Proof is the outcome of the proof of possession for Found; read only for rows 2 and 5.
	Proof OwnershipProof

	// ProofFailure names the failing check when Proof is OwnershipProofFailed, for the condition message (for example
	// "the SelfSubjectAccessReview for */*/* was denied"), and what the proof waits for when Proof is
	// OwnershipProofWaiting. It must carry no API server text or user name; workloadprobe.ProbeError.Error() carries
	// neither. Optional.
	ProofFailure string

	// Now is the caller's clock reading. Required.
	Now time.Time

	// Deleting selects the delete mode, which the delete flow uses: rows 3 and 9 wait DeleteLookupGracePeriod, row 10
	// means there is nothing to delete, a same-named cluster that an attempt of unknown outcome may have created is
	// PossibleOwnClusterFound, and one that passes the candidate checks while spec.controlPlaneEndpoint is set but that
	// CAPIBM cannot prove is OwnershipNotProven (rows 5b and 7b; row 5b applies in normal mode too, with the Secret present
	// and the proof failed).
	Deleting bool
}

// BindingLookup is the one GetCluster call DecideBinding needs.
type BindingLookup struct {
	// IDOrName is GetCluster's first argument: a cluster ID for rows 1 to 4, the effective name for rows 5 to 10.
	IDOrName string

	// ResourceGroupID is GetCluster's second argument: the IBMCloudManagedCluster's resource group, for every lookup.
	// IBM needs it on every request that names a cluster, Confirmed by the IKS API team (2026-11-28), and scopes a lookup
	// by name by it. A 404 to a lookup by ID decides row 3 or 4, which change nothing in IBM Cloud; the delete flow
	// confirms row 4 before its finalizer goes (see the file comment).
	ResourceGroupID string

	// ByID is true for a lookup by ID.
	ByID bool
}

// Lookup returns the GetCluster call that DecideBinding needs for in: by status.clusterID when set (trusted), else by
// the Secret's cluster-id (a candidate after clusterctl move), else by name in the resource group.
func (in BindingInput) Lookup() BindingLookup {
	switch {
	case in.StatusClusterID != "":
		return BindingLookup{IDOrName: in.StatusClusterID, ResourceGroupID: in.ResourceGroupID, ByID: true}
	case in.SecretClusterID != "":
		return BindingLookup{IDOrName: in.SecretClusterID, ResourceGroupID: in.ResourceGroupID, ByID: true}
	default:
		return BindingLookup{IDOrName: in.Name, ResourceGroupID: in.ResourceGroupID}
	}
}

// BindingAction is what the caller does with a binding decision.
type BindingAction string

const (
	// BindingKnown binds the control plane to BindingDecision.ClusterID (rows 1, 2, 5, 6). The caller writes
	// status.clusterID and goes on to observe the cluster; in delete mode it deletes that cluster.
	BindingKnown BindingAction = "Known"
	// BindingWait waits for IBM to list a cluster CAPIBM may have created (rows 3 and 9), or for IBM to report the URL
	// the proof of possession needs (rows 2w and 5w); no mutation. The condition reason is Creating (rows 3 and 9) or
	// OwnershipNotProven (rows 2w and 5w); the delete flow maps them onto its own reasons.
	BindingWait BindingAction = "Wait"
	// BindingCreate creates the cluster (row 10, normal mode only).
	BindingCreate BindingAction = "Create"
	// BindingNothingToDelete means no IBM cluster of this control plane exists (row 10 in delete mode).
	BindingNothingToDelete BindingAction = "NothingToDelete"
	// BindingTerminal needs a human (rows 1b, 2b, 4, 5b, 7, 7b, 8): zero IBM mutations, no Secret write; the reason and
	// the message say why.
	BindingTerminal BindingAction = "Terminal"
)

// BindingDecision is DecideBinding's answer.
type BindingDecision struct {
	// Action is what the caller does.
	Action BindingAction

	// Row is the row of the DecideBinding table that decided, for example "1", "1b", "6" or "10"; for logs and tests.
	Row string

	// ClusterID is the bound IBM cluster ID; set only for BindingKnown.
	ClusterID string

	// Cluster is the IBM cluster the decision is about: the bound cluster (BindingKnown) or the candidate a terminal
	// decision or a wait for the proof refers to (rows 1b, 2b, 2w, 5b, 5w, 7, 7b). nil otherwise.
	Cluster *kubernetesservice.Cluster

	// Reason is the condition reason of a BindingTerminal or BindingWait decision: BindingMismatch,
	// OwnershipNotProven, IBMClusterNotFound, ClusterNameConflict, PossibleOwnClusterFound (delete mode) or Creating.
	// The tokens are those of api/managed/controlplane/v1alpha1; the delete flow maps them onto its Deleting reasons.
	// "" for the other actions.
	Reason string

	// Message explains the decision for the condition message. It is deterministic (times in RFC 3339, no elapsed
	// counters) and carries no IBM free text, so an unchanged decision writes nothing new.
	Message string

	// ProofNeeded is true when the candidate passed the candidate checks and only the proof of possession, which the
	// caller did not run (OwnershipProofNotAttempted), stops it from being bound. The caller may run the proof against
	// Cluster and decide again; a caller that does not run it keeps the terminal decision.
	ProofNeeded bool

	// WaitUntil is when the read-after-create window of a BindingWait of rows 3 and 9 ends; the caller requeues no later
	// than this. Zero for rows 2w and 5w: IBM documents no time by which it reports the URL the proof waits for.
	WaitUntil time.Time

	// NotFoundID is the cluster ID that IBM answered with 404 in rows 3 and 4: status.clusterID, or the cluster-id
	// annotation of the kubeconfig Secret. "" for every other row. The delete flow checks, after row 4, that IBM no longer
	// lists that cluster alive in any resource group before it lets the finalizer go (see the file comment).
	NotFoundID string
}

// DecideBinding decides which IBM cluster a control plane stands for. It evaluates these rows in order:
//
//   - 1: status.clusterID is set, GetCluster(id) finds the cluster and the candidate checks pass: Known.
//   - 1b: as row 1, but a candidate check fails: Terminal(BindingMismatch).
//   - 2: status is empty (for example after clusterctl move), the Secret's cluster-id is set, GetCluster(that id)
//     finds the cluster, and the candidate checks and the proof of possession pass: Known.
//   - 2w: as row 2, but the proof could not run yet because IBM does not report the candidate's URL that
//     spec.endpoints.management selects (OwnershipProofWaiting): Wait(OwnershipNotProven); nothing is bound or changed.
//   - 2b: as row 2, but a candidate check or the proof fails: Terminal(OwnershipNotProven).
//   - 3: row 1 or 2 got a 404 within CreateGracePeriod (DeleteLookupGracePeriod in delete mode) of the latest create
//     attempt: Wait (read-after-create lag).
//   - 4: row 1 or 2 got a 404 otherwise: Terminal(IBMClusterNotFound); a cluster that existed is never recreated. The
//     lookup named the resource group, and IBM may answer 404 also for a cluster outside it, so the message names the
//     group, and the delete flow confirms a cluster gone (IBM's account-wide listing, the stored kubeconfig) before it
//     removes the finalizer.
//   - 5: no ID; the same-named cluster passes the candidate checks, spec.controlPlaneEndpoint is set and matches it
//     (EndpointMatches, while AdoptByEndpointMatch is on), and the proof passes: Known.
//   - 5w: as row 5, but the proof waits for the URL as in row 2w: Wait(OwnershipNotProven).
//   - 5b: as row 5, but the proof fails or has not run (in normal mode: the proof ran and failed with the kubeconfig
//     Secret present): Terminal(OwnershipNotProven); nothing is bound, changed or deleted, and in delete mode the
//     finalizer stays (endpointCandidateNotProven).
//   - 6: no ID; the same-named cluster passes the candidate checks, the endpoint is not set, IBM created it within the
//     window of CAPIBM's create attempts of unknown outcome, and its vpcs contain the IBMCloudManagedCluster's VPC (the
//     VPC every create request of this control plane names): Known (CAPIBM's own create whose response was lost).
//   - 7: no ID; a same-named cluster in any other case: Terminal(ClusterNameConflict); in delete mode, with an attempt
//     of unknown outcome recorded, PossibleOwnClusterFound. When the endpoint is set but matches none of the cluster's
//     URLs, the message says that IBM can change a control plane URL, so the cluster may still be the recorded one;
//     when only the VPC kept row 6 from binding, the message names the cluster's VPCs and the expected one
//     (VPCMismatchNote).
//   - 7b: delete mode only: a same-named cluster that passes the candidate checks while the endpoint is set but matches
//     none of its URLs: Terminal(OwnershipNotProven), as row 5b, never the finalizer removal of row 7.
//   - 8: no ID; the lookup by name gets a 404, and the endpoint is set: Terminal(IBMClusterNotFound).
//   - 9: no ID; 404; a create attempt of unknown outcome within CreateGracePeriod (DeleteLookupGracePeriod in delete
//     mode): Wait.
//   - 10: no ID; 404 otherwise: Create (in delete mode: nothing to delete).
//
// It never binds a cluster without a trusted record (status.clusterID), a proof of possession (rows 2 and 5), or a
// matching record of CAPIBM's own create attempt (row 6), it never asks for a create while a create of unknown outcome
// may still show up (rows 3 and 9), and it never reports a proof that could not run as one that failed (rows 2w and
// 5w).
//
// Parameters:
//   - in: the observation; see BindingInput. in.Found must be the answer to the call in.Lookup() names.
//
// It returns an error naming the field to fix when in is invalid (a programming error of the caller).
func DecideBinding(in BindingInput) (BindingDecision, error) {
	if err := in.validate(); err != nil {
		return BindingDecision{}, err
	}
	switch {
	case in.StatusClusterID != "":
		return in.decideByID(in.StatusClusterID, true), nil
	case in.SecretClusterID != "":
		return in.decideByID(in.SecretClusterID, false), nil
	default:
		return in.decideByName(AdoptByEndpointMatch), nil
	}
}

// validate returns an error naming the first invalid field of in.
func (in BindingInput) validate() error {
	switch {
	case in.Name == "":
		return errors.New("BindingInput.Name is empty; pass the effective IBM cluster name (EffectiveClusterName)")
	case in.ResourceGroupID == "":
		return errors.New("BindingInput.ResourceGroupID is empty; pass spec.resourceGroup.id of the Cluster's IBMCloudManagedCluster")
	case bindingClusterType(in.Distribution) == "":
		return fmt.Errorf("BindingInput.Distribution is %q; want %q or %q", in.Distribution,
			controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift)
	case in.Now.IsZero():
		return errors.New("BindingInput.Now is not set; pass the controller clock's current time")
	}
	switch in.Proof {
	case "", OwnershipProofNotAttempted, OwnershipProofProven, OwnershipProofFailed, OwnershipProofWaiting:
		return nil
	default:
		return fmt.Errorf("BindingInput.Proof is %q; want %q, %q, %q or %q", in.Proof, OwnershipProofNotAttempted,
			OwnershipProofProven, OwnershipProofFailed, OwnershipProofWaiting)
	}
}

// decideByID applies rows 1 to 4: a cluster ID is known from status (trusted) or from the Secret (a candidate).
//
// Parameters:
//   - id: the cluster ID that was looked up.
//   - fromStatus: true when id is status.clusterID, false when it is the Secret's cluster-id annotation.
func (in BindingInput) decideByID(id string, fromStatus bool) BindingDecision {
	source := "status.clusterID"
	if !fromStatus {
		source = "the cluster-id annotation of the kubeconfig Secret"
	}
	if in.Found == nil {
		// Row 3: a 201 recorded the ID, but IBM does not list the cluster yet (read-after-create lag). In delete mode it
		// waits DeleteLookupGracePeriod, as row 9 does: once the wait ends, row 4 removes the finalizer without a DELETE,
		// so a cluster IBM accepted but lists late would keep running unseen.
		grace := in.lookupGrace()
		if latest, ok := in.latestAttempt(); ok && in.Now.Sub(latest) < grace {
			until := latest.Add(grace)
			next := ""
			if in.Deleting {
				next = " before it counts the cluster as gone"
			}
			return BindingDecision{Action: BindingWait, Row: "3", WaitUntil: until, NotFoundID: id,
				Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCreatingReason,
				Message: fmt.Sprintf("IBM Cloud does not list cluster %s yet; CAPIBM sent its create request at %s and "+
					"waits until %s for IBM to list it%s", id, bindingTime(latest), bindingTime(until), next)}
		}
		// Row 4: IBM does not find the cluster in the resource group the lookup named: it is gone, or outside that group
		// (after Cluster.spec.infrastructureRef was pointed at an IBMCloudManagedCluster of another resource group, see
		// the file comment). It is never recreated, and nothing in IBM Cloud changes; the delete flow confirms a cluster
		// gone before it removes the finalizer.
		if latest, ok := in.latestAttempt(); ok && fromStatus && !in.Deleting {
			// IBM accepted the create (it returned this ID) and still does not list the cluster after the grace. IBM
			// documents no maximum delay, and during an IBM incident a create can stay queued indefinitely (Confirmed by the
			// IKS API team, 2026-11-23), so the message says so; the decision is made again at every recheck, and row 1
			// binds the cluster once IBM lists it.
			return BindingDecision{Action: BindingTerminal, Row: "4", NotFoundID: id,
				Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason,
				Message: fmt.Sprintf("IBM Cloud reports no cluster %s in resource group %s, named by %s, although IBM "+
					"accepted its create request sent at %s; IBM documents no maximum delay before it lists a new cluster, and "+
					"during an IBM incident a create can stay queued. CAPIBM never creates a replacement; it checks again every "+
					"15 minutes and goes on once IBM lists the cluster. If it does not appear, open an IBM support case naming "+
					"cluster %s", id, in.ResourceGroupID, source, bindingTime(latest), id)}
		}
		return BindingDecision{Action: BindingTerminal, Row: "4", NotFoundID: id,
			Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason,
			Message: fmt.Sprintf("IBM Cloud reports no cluster %s in resource group %s, named by %s; CAPIBM never creates a "+
				"replacement for a cluster that existed. If it was deleted on purpose, delete this Cluster; IBM may answer the "+
				"same for a cluster outside that resource group, so if it still exists, check spec.resourceGroup.id of the "+
				"IBMCloudManagedCluster that Cluster.spec.infrastructureRef names", id, in.ResourceGroupID, source)}
	}
	problems := in.candidateProblems(in.Found, id)
	if fromStatus {
		if len(problems) == 0 {
			return BindingDecision{Action: BindingKnown, Row: "1", ClusterID: id, Cluster: in.Found}
		}
		// Row 1b: status names a cluster that is not this control plane's; touch nothing.
		return BindingDecision{Action: BindingTerminal, Row: "1b", Cluster: in.Found,
			Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedBindingMismatchReason,
			Message: fmt.Sprintf("IBM cluster %s, named by status.clusterID, does not match this control plane: %s; "+
				"CAPIBM changes nothing on it and writes no kubeconfig Secret", id, strings.Join(problems, "; "))}
	}
	if len(problems) == 0 && in.Proof == OwnershipProofProven {
		return BindingDecision{Action: BindingKnown, Row: "2", ClusterID: id, Cluster: in.Found}
	}
	if len(problems) == 0 && in.Proof == OwnershipProofWaiting {
		// Row 2w: the proof could not run yet. No review ran, so it is not reported as failed, and a new Secret is not
		// what it needs.
		return in.proofWait("2w", fmt.Sprintf("%s names IBM cluster %s, which passes the candidate checks", source, id))
	}
	// Row 2b: the Secret points at a cluster that fails a candidate check or the proof.
	decision := BindingDecision{Action: BindingTerminal, Row: "2b", Cluster: in.Found,
		Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason}
	failing := strings.Join(problems, "; ")
	if len(problems) == 0 {
		failing, decision.ProofNeeded = in.proofFailure()
	}
	decision.Message = fmt.Sprintf("%s names IBM cluster %s, but CAPIBM cannot prove that this control plane owns it: "+
		"%s. CAPIBM changes nothing on it and writes no kubeconfig Secret; to recover, put a fresh admin kubeconfig "+
		"of that cluster (ibmcloud ks cluster config --admin) into the Secret", source, id, failing)
	return decision
}

// proofFailure describes why the proof of possession did not bind a candidate that passed the candidate checks, and
// reports whether running the proof could still bind it.
func (in BindingInput) proofFailure() (string, bool) {
	if in.Proof == OwnershipProofFailed {
		if in.ProofFailure != "" {
			return "the Secret's credential did not pass the cluster-admin access review on it (" + in.ProofFailure + ")", false
		}
		return "the Secret's credential did not pass the cluster-admin access review on it", false
	}
	return "the cluster-admin access review with the Secret's credential has not run", true
}

// proofWait returns rows 2w and 5w: the candidate passed the candidate checks, but the proof of possession could not
// run because IBM does not report the candidate's URL that spec.endpoints.management selects (OwnershipProofWaiting;
// IBM sets the private service endpoint and VPE URLs once the control plane is deployed). No review ran and nothing
// failed, so the decision is a wait with the reason OwnershipNotProven (the cluster is not proven yet), and its message
// names what the proof waits for and asks nothing of the user: a new Secret would not help. The proof runs again on the
// next reconcile; in delete mode nothing is deleted and the finalizer stays until it passes.
//
// Parameters:
//   - row: "2w" or "5w".
//   - candidate: the message's first clause, which names the candidate, why it is one, and that it passed the
//     candidate checks.
func (in BindingInput) proofWait(row, candidate string) BindingDecision {
	waitsFor := in.ProofFailure
	if waitsFor == "" {
		waitsFor = "IBM does not report that URL of the cluster yet"
	}
	next := " and binds this control plane to the cluster once it passes"
	if in.Deleting {
		next = ", deletes the cluster only once it passes, and keeps the finalizer until then"
	}
	return BindingDecision{Action: BindingWait, Row: row, Cluster: in.Found,
		Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason,
		Message: fmt.Sprintf("%s; CAPIBM proves that this control plane owns it with the kubeconfig Secret's credential "+
			"through the URL spec.endpoints.management selects, but %s, so the proof has not run. CAPIBM changes nothing on "+
			"the cluster and writes no kubeconfig Secret; it runs the proof once IBM reports the URL%s", candidate, waitsFor,
			next)}
}

// decideByName applies rows 5 to 10: no cluster ID is known, so the cluster was looked up by name in the resource
// group.
//
// Parameters:
//   - adoptByEndpointMatch: enables row 5. DecideBinding passes AdoptByEndpointMatch (true since the IKS API team
//     confirmed that a control plane URL is never reused by another cluster); the tests pass false as well, to cover
//     the switch.
func (in BindingInput) decideByName(adoptByEndpointMatch bool) BindingDecision {
	first, last, unknown := in.unknownOutcomeWindow()
	endpointSet := in.Endpoint != controlplanev1.APIEndpoint{}
	if in.Found == nil {
		grace := in.lookupGrace()
		switch {
		case endpointSet:
			// Row 8: the endpoint is only set once the cluster existed.
			return BindingDecision{Action: BindingTerminal, Row: "8",
				Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedIBMClusterNotFoundReason,
				Message: fmt.Sprintf("spec.controlPlaneEndpoint is set (%s), so an IBM cluster existed, but IBM Cloud "+
					"reports no cluster named %s in resource group %s; CAPIBM never creates a replacement. If it was "+
					"deleted on purpose, delete this Cluster", bindingEndpoint(in.Endpoint), in.Name, in.ResourceGroupID)}
		case unknown && in.Now.Sub(last) < grace:
			// Row 9: an attempt of unknown outcome may still show up.
			until := last.Add(grace)
			next := "creates the cluster"
			if in.Deleting {
				next = "concludes that there is nothing to delete"
			}
			return BindingDecision{Action: BindingWait, Row: "9", WaitUntil: until,
				Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedCreatingReason,
				Message: fmt.Sprintf("IBM Cloud lists no cluster named %s yet; a create request sent at %s may still "+
					"have created it, so CAPIBM waits until %s before it %s", in.Name, bindingTime(last),
					bindingTime(until), next)}
		case in.Deleting:
			return BindingDecision{Action: BindingNothingToDelete, Row: "10"}
		default:
			return BindingDecision{Action: BindingCreate, Row: "10"}
		}
	}
	return in.decideFoundByName(adoptByEndpointMatch, endpointSet, unknown, first, last)
}

// decideFoundByName applies rows 5 to 7 to the same-named cluster the lookup by name found (in.Found is not nil).
//
// Parameters:
//   - adoptByEndpointMatch: enables row 5 (see decideByName), and with it row 5b (both modes) and the delete-mode row 7b.
//   - endpointSet: whether spec.controlPlaneEndpoint is set.
//   - unknown: whether the intent records an attempt of unknown outcome.
//   - first, last: the bounds of those attempts.
func (in BindingInput) decideFoundByName(adoptByEndpointMatch, endpointSet, unknown bool, first, last time.Time) BindingDecision {
	problems := in.candidateProblems(in.Found, "")
	if len(problems) == 0 && endpointSet && adoptByEndpointMatch && EndpointMatches(in.Found, in.Endpoint, in.SecretServer) {
		return in.decideEndpointMatch(unknown, first, last)
	}
	rowSixCandidate := len(problems) == 0 && !endpointSet && unknown && in.createdInWindow(first, last)
	if rowSixCandidate && in.inOwnVPC() {
		// Row 6: our own create whose response was lost.
		return BindingDecision{Action: BindingKnown, Row: "6", ClusterID: in.Found.ID, Cluster: in.Found}
	}
	if in.Deleting && len(problems) == 0 && endpointSet && adoptByEndpointMatch {
		// Row 7b: row 5 missed only because the recorded endpoint matches none of the cluster's URLs, which IBM can change
		// (StaleEndpointNote).
		return in.endpointCandidateNotProven("7b", " "+StaleEndpointNote(in.Endpoint, in.Found), "", false)
	}
	decision := in.nameConflict(unknown, first, last)
	if rowSixCandidate {
		// Row 6 missed only because of the VPC: every create request of this control plane names the
		// IBMCloudManagedCluster's VPC, and IBM does not report it for the cluster. It is reported like any same-named
		// cluster CAPIBM cannot prove it created (row 7), never adopted, deleted or changed; the note states IBM's report,
		// not a verdict, because CAPIBM does not act on IBM's vpcs alone.
		decision.Message += " " + VPCMismatchNote(in.VPCID, in.Found, in.Deleting)
	}
	if len(problems) == 0 && endpointSet && adoptByEndpointMatch {
		// Row 5 missed only because the recorded endpoint matches none of the cluster's URLs. IBM never gives a control
		// plane URL to another cluster but can change a cluster's own, so a stale endpoint (an object restored from
		// before an update that moved the control plane) does not rule the cluster out; the message says so, and the
		// remedy stays the one row 7 names.
		decision.Message += " " + StaleEndpointNote(in.Endpoint, in.Found)
	}
	return decision
}

// decideEndpointMatch applies rows 5, 5w and 5b, and row 7 in normal mode when no kubeconfig Secret exists or the proof
// has not run (a decision with ProofNeeded, after which the caller runs it), to a same-named cluster that passes the
// candidate checks and serves the recorded spec.controlPlaneEndpoint (EndpointMatches): a user-provided Secret without
// the cluster-id annotation, where the endpoint alone is never proof and the proof of possession decides.
//
// Parameters:
//   - unknown: whether the intent records an attempt of unknown outcome.
//   - first, last: the bounds of those attempts.
func (in BindingInput) decideEndpointMatch(unknown bool, first, last time.Time) BindingDecision {
	if in.Proof == OwnershipProofProven {
		return BindingDecision{Action: BindingKnown, Row: "5", ClusterID: in.Found.ID, Cluster: in.Found}
	}
	if in.Proof == OwnershipProofWaiting {
		// Row 5w: the proof could not run yet (see row 2w). In delete mode, row 7 without an attempt of unknown outcome
		// would remove the finalizer of a cluster the proof may still bind.
		return in.proofWait("5w", fmt.Sprintf("IBM cluster %s (ID %s), whose control plane URL matches spec.controlPlaneEndpoint, "+
			"passes the candidate checks", in.Found.Name, in.Found.ID))
	}
	failing, needed := in.proofFailure()
	if in.Deleting || (in.SecretPresent && in.Proof == OwnershipProofFailed) {
		return in.endpointCandidateNotProven("5b", ", whose masterURL matches spec.controlPlaneEndpoint,", failing, needed)
	}
	decision := in.nameConflict(unknown, first, last)
	decision.ProofNeeded = needed
	decision.Message += " (the control plane URL matches spec.controlPlaneEndpoint, but " + failing + ")"
	return decision
}

// endpointCandidateNotProven returns the delete-mode rows 5b and 7b, and row 5b in normal mode (decideEndpointMatch).
// The same-named cluster passes the candidate checks (name, resource group, cluster type, provider) while
// spec.controlPlaneEndpoint is set, so an IBM cluster existed for
// this control plane, but CAPIBM cannot prove that this is it: the endpoint matches the cluster and the proof of
// possession failed or has not run (5b), or the endpoint matches none of the cluster's URLs, which IBM changes when it
// moves the cluster's API server (7b). The same name, the same resource group and the recorded endpoint are the
// strongest evidence a lookup by name gives, so the cluster is kept as rows 2b and 5w keep theirs:
// Terminal(OwnershipNotProven), no DELETE, and the delete flow keeps the finalizer and decides again at every recheck,
// so a proof that failed on a network blip or an API server that did not answer runs again. Row 7 would remove the
// finalizer without a DELETE and leave a cluster that is most likely this control plane's running unmanaged and billed,
// the very cluster row 8 keeps the finalizer for when it is found in another resource group. The message names the ways
// out: for 5b a fresh admin kubeconfig in the Secret, with which the proof binds the cluster and CAPIBM deletes it (for
// 7b it would not help, row 5 needs the endpoint to match); deleting the cluster in IBM Cloud, after which the
// finalizer goes once IBM no longer lists it alive (row 8); or removing the finalizer by hand, which leaves the IBM
// cluster running. Rows without endpoint evidence keep row 7.
//
// Parameters:
//   - row: "5b" or "7b".
//   - how: how the cluster relates to the endpoint, which follows the cluster's name and ID in the message: ", whose
//     masterURL matches spec.controlPlaneEndpoint," (5b), or " " and StaleEndpointNote (7b).
//   - failing: why the proof did not bind the cluster (proofFailure); "" for 7b, where it does not run.
//   - proofNeeded: whether running the proof could still bind the cluster (proofFailure); the caller then runs it.
func (in BindingInput) endpointCandidateNotProven(row, how, failing string, proofNeeded bool) BindingDecision {
	c := in.Found
	finalizer := controlplanev1.IBMCloudManagedControlPlaneFinalizer
	message := fmt.Sprintf("IBM cluster %s (ID %s, created %s)%s passes the candidate checks, but CAPIBM cannot prove that "+
		"this control plane owns it", c.Name, c.ID, bindingCreatedDate(c), how)
	if failing != "" {
		message += ": " + failing
	}
	if !in.Deleting {
		// Normal mode (row 5b only): a moved or restored control plane whose kubeconfig Secret carries no cluster-id
		// annotation, as a user-provided Secret, which CAPIBM never annotates. Nothing was created for it, but the cluster
		// serves its recorded endpoint, so the way out is the Secret's credential, never a new cluster name.
		return BindingDecision{Action: BindingTerminal, Row: row, Cluster: c, ProofNeeded: proofNeeded,
			Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason,
			Message: message + ". CAPIBM does not bind it and changes nothing in IBM Cloud. Put a fresh admin kubeconfig " +
				"of that cluster (ibmcloud ks cluster config --admin) into the kubeconfig Secret, and CAPIBM binds this " +
				"control plane to the cluster once the proof passes"}
	}
	message += fmt.Sprintf(". CAPIBM does not delete it and keeps the finalizer %s. ", finalizer)
	if row == "5b" {
		message += "Put a fresh admin kubeconfig of that cluster (ibmcloud ks cluster config --admin) into the kubeconfig " +
			"Secret, and CAPIBM deletes the cluster once the proof passes; or, if it belongs to this Cluster, delete it"
	} else {
		message += "If it belongs to this Cluster, delete it"
	}
	message += " in IBM Cloud, and CAPIBM removes the finalizer once IBM no longer lists it alive; otherwise remove the " +
		"finalizer by hand, which leaves the IBM cluster running"
	return BindingDecision{Action: BindingTerminal, Row: row, Cluster: c, ProofNeeded: proofNeeded,
		Reason:  controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedOwnershipNotProvenReason,
		Message: message}
}

// StaleEndpointNote explains a recorded spec.controlPlaneEndpoint that matches none of a same-named cluster's URLs
// (row 7 after row 5 missed): IBM never gives a control plane URL to another cluster, but it can change a cluster's own
// (confirmed by the IKS API team, 2026-11-23), so the cluster may still be the one the endpoint was recorded for.
//
// Parameters:
//   - endpoint: spec.controlPlaneEndpoint; set.
//   - c: the same-named cluster IBM returned; its masterURL is named when IBM reports one.
func StaleEndpointNote(endpoint controlplanev1.APIEndpoint, c *kubernetesservice.Cluster) string {
	current := "the control plane URL IBM reports for it"
	if c != nil && c.ControlPlaneURL != "" {
		current = "its control plane URL " + c.ControlPlaneURL
	}
	return fmt.Sprintf("(spec.controlPlaneEndpoint %s does not match %s; IBM never gives a control plane URL to another "+
		"cluster, but it can move a cluster's control plane, for example to port 443 when an OpenShift control plane goes from 4.21 to "+
		"4.22, so it may still be the cluster this control plane recorded)", bindingEndpoint(endpoint), current)
}

// inOwnVPC reports whether IBM lists the IBMCloudManagedCluster's VPC among the found cluster's vpcs (row 6). Every
// create request of this control plane names that VPC, and IBM reported the VPC of the create request in vpcs from
// its first getCluster answer on (observed on IBM Cloud for every captured VPC cluster, IKS and ROKS), so a cluster
// whose vpcs lack it is not adopted as the answer to one of those requests. An empty VPCID or empty vpcs (also vpcs
// that kubernetesservice could not read) never match: without both CAPIBM cannot tell, and row 6 is the one row that
// binds without a trusted record or a proof, so it fails safe to row 7, which reports the cluster and changes nothing.
func (in BindingInput) inOwnVPC() bool {
	if in.Found == nil || in.VPCID == "" {
		return false
	}
	for _, id := range in.Found.VPCIDs {
		if id == in.VPCID {
			return true
		}
	}
	return false
}

// VPCMismatchNote explains why row 6 did not bind a same-named cluster that IBM created while a create request of
// this control plane had an unknown outcome: IBM does not report the IBMCloudManagedCluster's VPC among the cluster's
// vpcs. CAPIBM's create requests always name that VPC, so the cluster is most likely another owner's. The note states
// IBM's report as evidence, never as a verdict: vpcs is in neither IBM's SDK nor its swagger (the COMPAT decode of
// kubernetesservice.GetCluster), so CAPIBM acts on it only by not adopting the cluster, and the row 7 message the note
// is appended to stays the one to follow. In delete mode that message is PossibleOwnClusterFound, which keeps the
// finalizer: a note on another VPC then also says that CAPIBM does not remove the finalizer on IBM's VPC report alone
// and asks for a check in IBM Cloud before anyone does, because removing it on a wrong report would leave a billed
// cluster running with no owner. IBM reporting no VPC at all, or CAPIBM not knowing its own VPC yet, is named as such,
// because then CAPIBM cannot tell.
//
// Parameters:
//   - vpcID: status.vpc.id of the IBMCloudManagedCluster; "" when it is not resolved.
//   - c: the same-named cluster IBM returned.
//   - deleting: whether the binding runs in delete mode.
func VPCMismatchNote(vpcID string, c *kubernetesservice.Cluster, deleting bool) string {
	var note string
	switch {
	case vpcID == "":
		note = "(CAPIBM cannot compare the cluster's VPC with this Cluster's: the IBMCloudManagedCluster reports no " +
			"status.vpc.id, so CAPIBM does not adopt the cluster as the answer to its own create request"
	case c == nil || len(c.VPCIDs) == 0:
		note = fmt.Sprintf("(IBM's answer names no VPC of the cluster that CAPIBM can read, so CAPIBM cannot tell whether "+
			"it is in VPC %s, the VPC of every create request of this Cluster, and does not adopt it as the answer to its "+
			"own create request", vpcID)
	default:
		note = fmt.Sprintf("(IBM reports the cluster in VPC %s, not in VPC %s of the IBMCloudManagedCluster, which every "+
			"create request of this Cluster names; if IBM's report is right, the cluster is not the answer to CAPIBM's own "+
			"create request, so CAPIBM does not adopt it", strings.Join(c.VPCIDs, ", "), vpcID)
		if deleting {
			note += ". CAPIBM does not remove the finalizer on IBM's VPC report alone: check the cluster in IBM Cloud before " +
				"the finalizer is removed by hand"
		}
	}
	return note + ")"
}

// nameConflict returns row 7: a same-named cluster that CAPIBM cannot prove it created. In delete mode, while an
// attempt of unknown outcome is recorded, the cluster may be ours, so the finalizer stays (PossibleOwnClusterFound);
// otherwise it is ClusterNameConflict, whose message never suggests deleting the other cluster.
//
// Parameters:
//   - unknown: whether the intent records an attempt of unknown outcome.
//   - first, last: the bounds of those attempts.
func (in BindingInput) nameConflict(unknown bool, first, last time.Time) BindingDecision {
	c := in.Found
	if in.Deleting && unknown {
		return BindingDecision{Action: BindingTerminal, Row: "7", Cluster: c,
			Reason: controlplanev1.IBMCloudManagedControlPlaneDeletingPossibleOwnClusterFoundReason,
			Message: fmt.Sprintf("IBM Cloud cluster %s (ID %s, created %s) may have been created by this control "+
				"plane's create requests of unknown outcome sent between %s and %s, but CAPIBM cannot prove it; CAPIBM "+
				"does not delete it and keeps the finalizer. If the cluster belongs to this Cluster, delete it in IBM "+
				"Cloud; otherwise remove the finalizer %s by hand", c.Name, c.ID, bindingCreatedDate(c), bindingTime(first),
				bindingTime(last), controlplanev1.IBMCloudManagedControlPlaneFinalizer)}
	}
	return BindingDecision{Action: BindingTerminal, Row: "7", Cluster: c,
		Reason: controlplanev1.IBMCloudManagedControlPlaneIBMClusterProvisionedClusterNameConflictReason,
		Message: fmt.Sprintf("IBM Cloud cluster %s (ID %s, created %s) already exists and CAPIBM cannot prove it "+
			"created it for this Cluster. Check in IBM Cloud whether it belongs to this Cluster. If it does not, delete "+
			"this Cluster and create it again with a different spec.ibmCloudClusterName (the field cannot be changed in "+
			"place; nothing was created for this Cluster). If it does, follow \"Recovering ownership\" on the "+
			"clusterctl move page of the CAPIBM book", c.Name, c.ID, bindingCreatedDate(c))}
}

// candidateProblems runs the candidate checks on c (name, resource group, the cluster type of the distribution, and
// the provider vpc-gen2) and returns one sentence per failed check; none means c may be this control plane's cluster.
// They run before any mutation or credential fetch. The resource group is checked although the lookup sent it as
// X-Auth-Resource-Group: what IBM answers a lookup by ID whose header names another group than the cluster's is not yet
// verified against IBM Cloud, so the group of IBM's answer is checked as well.
//
// Parameters:
//   - c: the cluster IBM returned.
//   - wantID: the ID that was looked up; "" for a lookup by name.
func (in BindingInput) candidateProblems(c *kubernetesservice.Cluster, wantID string) []string {
	var problems []string
	if wantID != "" && c.ID != wantID {
		problems = append(problems, fmt.Sprintf("IBM returned cluster %s for the ID %s", c.ID, wantID))
	}
	if c.Name != in.Name {
		problems = append(problems, fmt.Sprintf("it is named %s, not %s", c.Name, in.Name))
	}
	if c.ResourceGroupID != in.ResourceGroupID {
		problems = append(problems, fmt.Sprintf("it is in resource group %s, not in %s (spec.resourceGroup.id of the "+
			"IBMCloudManagedCluster)", c.ResourceGroupID, in.ResourceGroupID))
	}
	if want := bindingClusterType(in.Distribution); c.Type != want {
		problems = append(problems, fmt.Sprintf("its type is %s, not %s (spec.distribution %s)", c.Type, want, in.Distribution))
	}
	if c.Provider != bindingProviderVPCGen2 {
		problems = append(problems, fmt.Sprintf("its provider is %s, not %s", c.Provider, bindingProviderVPCGen2))
	}
	return problems
}

// lookupGrace returns how long after a create attempt a lookup that finds nothing still waits for IBM to list the
// cluster (rows 3 and 9): CreateGracePeriod in the normal flow, where the wait only delays the next step, and the
// longer DeleteLookupGracePeriod in delete mode, where the end of the wait removes the finalizer without a DELETE and
// a cluster IBM lists late would be left running.
func (in BindingInput) lookupGrace() time.Duration {
	if in.Deleting {
		return DeleteLookupGracePeriod
	}
	return CreateGracePeriod
}

// relevantIntent reports whether status.createIntent records attempts for this control plane's name. An intent for
// another name cannot have created a cluster with this one.
func (in BindingInput) relevantIntent() bool {
	return in.Intent.ClusterName != "" && in.Intent.ClusterName == in.Name
}

// latestAttempt returns the latest create attempt of the intent (row 3): inFlightAttemptTime or
// lastUnknownOutcomeTime, whichever is later. ok is false when the intent records none.
func (in BindingInput) latestAttempt() (time.Time, bool) {
	if !in.relevantIntent() {
		return time.Time{}, false
	}
	latest := in.Intent.LastUnknownOutcomeTime.Time
	if inFlight := in.Intent.InFlightAttemptTime.Time; inFlight.After(latest) {
		latest = inFlight
	}
	return latest, !latest.IsZero()
}

// unknownOutcomeWindow returns the earliest and latest create attempt whose outcome is unknown (rows 6, 7 in delete
// mode, and 9). Without a cluster ID an inFlightAttemptTime counts as one: it is left only by a crash or a lost status
// patch after the POST. A missing bound takes the other's value. ok is false when there is no such attempt.
func (in BindingInput) unknownOutcomeWindow() (time.Time, time.Time, bool) {
	if !in.relevantIntent() {
		return time.Time{}, time.Time{}, false
	}
	var first, last time.Time
	for _, t := range []time.Time{in.Intent.FirstUnknownOutcomeTime.Time, in.Intent.LastUnknownOutcomeTime.Time,
		in.Intent.InFlightAttemptTime.Time} {
		if t.IsZero() {
			continue
		}
		if first.IsZero() || t.Before(first) {
			first = t
		}
		if last.IsZero() || t.After(last) {
			last = t
		}
	}
	return first, last, !first.IsZero()
}

// createdInWindow reports whether IBM's createdDate of the found cluster lies in the window of row 6:
// first - CreatedDateSkew <= createdDate <= last + CreatedDateSlack, both edges included. A createdDate that does not
// parse is outside (row 7).
//
// Parameters:
//   - first, last: the bounds of the attempts of unknown outcome.
func (in BindingInput) createdInWindow(first, last time.Time) bool {
	created, err := ParseCreatedDate(in.Found.CreatedDate)
	if err != nil {
		return false
	}
	return !created.Before(first.Add(-CreatedDateSkew)) && !created.After(last.Add(CreatedDateSlack))
}

// bindingClusterType returns the IBM cluster type of a distribution, or "" for an unknown one.
//
// Parameters:
//   - d: spec.distribution.
func bindingClusterType(d controlplanev1.Distribution) string {
	switch d {
	case controlplanev1.DistributionKubernetes:
		return bindingTypeKubernetes
	case controlplanev1.DistributionOpenShift:
		return bindingTypeOpenShift
	default:
		return ""
	}
}

// bindingTime formats a time for a binding message: RFC 3339 in UTC, so that a repeated reconcile writes the same text.
//
// Parameters:
//   - t: the time.
func bindingTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// bindingCreatedDate returns IBM's createdDate of c for a message, or "at an unknown time" when IBM gave none.
//
// Parameters:
//   - c: the cluster.
func bindingCreatedDate(c *kubernetesservice.Cluster) string {
	if c.CreatedDate == "" {
		return "at an unknown time"
	}
	return c.CreatedDate
}

// bindingEndpoint formats spec.controlPlaneEndpoint as host:port.
//
// Parameters:
//   - e: the endpoint.
func bindingEndpoint(e controlplanev1.APIEndpoint) string {
	return net.JoinHostPort(e.Host, strconv.Itoa(int(e.Port)))
}

// EndpointMatches reports whether an IBM cluster serves the API endpoint a control plane recorded (row 5 of
// DecideBinding): whether the host:port of its masterURL, its public or private service endpoint URL or its virtual
// private endpoint (VPE) URL equals the host:port of spec.controlPlaneEndpoint or of the server recorded on the
// kubeconfig Secret, which follows IBM's URL changes. The VPE URL counts because a user-provided Secret may name it (a
// management cluster inside the cluster's VPC), and its host names the cluster ID (observed on IBM Cloud,
// <cluster>.vpe.private.<region-domain> in eu-de), so it is as specific to the cluster as the control plane URL. Hosts
// compare without case; a URL without a port means 443. It is never proof on its own: row 5 also needs
// ProvesOwnership. A match names the cluster that recorded the endpoint, because IBM never gives a control plane URL to
// another cluster; a miss does not rule a cluster out, because IBM can change a cluster's control plane URL (both
// confirmed by the IKS API team, 2026-11-23; AdoptByEndpointMatch, StaleEndpointNote).
//
// Parameters:
//   - c: the IBM cluster; nil never matches.
//   - endpoint: spec.controlPlaneEndpoint; the zero value matches nothing.
//   - secretServer: the server recorded on the kubeconfig Secret, an https URL; "" matches nothing.
func EndpointMatches(c *kubernetesservice.Cluster, endpoint controlplanev1.APIEndpoint, secretServer string) bool {
	if c == nil {
		return false
	}
	recorded := map[string]bool{}
	if endpoint.Host != "" && endpoint.Port > 0 {
		recorded[strings.ToLower(bindingEndpoint(endpoint))] = true
	}
	if hostPort, ok := bindingURLHostPort(secretServer); ok {
		recorded[hostPort] = true
	}
	for _, ibmURL := range []string{c.ControlPlaneURL, c.PublicServiceEndpointURL, c.PrivateServiceEndpointURL, c.VirtualPrivateEndpointURL} {
		if hostPort, ok := bindingURLHostPort(ibmURL); ok && recorded[hostPort] {
			return true
		}
	}
	return false
}

// bindingURLHostPort returns the lower-case host:port of an https URL, with 443 when the URL names no port. ok is
// false for "", a URL that does not parse, another scheme, or a URL without a host.
//
// Parameters:
//   - raw: the URL.
func bindingURLHostPort(raw string) (string, bool) {
	if raw == "" {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return "", false
	}
	port := u.Port()
	if port == "" {
		port = bindingDefaultPort
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port), true
}
