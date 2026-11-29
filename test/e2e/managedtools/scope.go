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
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The two switches of the managed e2e configuration that let a lane share the e2e account with other runs.
//
// Their defaults keep the CI behaviour, where the Boskos lease of hack/scripts/ci/ci-e2e.sh guarantees one managed run
// per account at a time: the janitor deletes the clusters that crashed runs left behind, the inventory diff holds the
// lane responsible for every new cluster and VPC resource of the resource group, and the ROKS lane's bucket check
// (DiffBuckets) for every new bucket of the COS instance COS_INSTANCE_CRN. None of that holds next to other runs: the
// janitor cannot tell a crashed run's cluster from a running one's (both are old and carry the e2e prefix), and the
// checks would report the other runs' resources and buckets as the lane's leftovers. A run that shares the account
// therefore turns the janitor off and limits the checks to what can be attributed to the lane.
const (
	// JanitorVariable is the e2e configuration variable that switches the janitor on ("true", the default) or off
	// ("false").
	JanitorVariable = "E2E_MANAGED_JANITOR"
	// LeftoverScopeVariable is the e2e configuration variable that selects the LeftoverScope of the inventory diff and
	// of the ROKS lane's bucket check.
	LeftoverScopeVariable = "E2E_MANAGED_LEFTOVER_SCOPE"
)

// ParseJanitorSwitch returns whether a lane runs the janitor, from the value of JanitorVariable.
//
// Parameters:
//   - value is the variable's value: "true" or "false". "" (unset, or set to the empty string, which the configuration's
//     ${E2E_MANAGED_JANITOR:-true} form treats as unset too) means the default, "true".
func ParseJanitorSwitch(value string) (bool, error) {
	switch value {
	case "", "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("%s %q is not valid: use \"true\" (the default: before the lane, delete by ID the "+
			"clusters named <E2E_NAME_PREFIX>-* that are at least %s old, for an account that holds one managed run at "+
			"a time) or \"false\" (skip the janitor, for an account shared with other runs, whose clusters it must "+
			"never delete)", JanitorVariable, value, JanitorMinimumAge)
	}
}

// LeftoverScope selects which new resources a lane's leftover checks hold the lane responsible for: the inventory diff
// (clusters and VPC resources of the resource group, InventoryScope) and, in the ROKS lane, the bucket check of the
// COS instance COS_INSTANCE_CRN (DiffBuckets).
type LeftoverScope string

const (
	// LeftoverScopeAccount (the default) covers every cluster, load balancer, VPE gateway, security group and volume
	// of the resource group and, in the ROKS lane, every bucket of the COS instance COS_INSTANCE_CRN: anything new
	// after the lane is a leftover, whoever created it. The only new buckets that do not fail the lane are the run's
	// registry buckets, named roks-<ID of a cluster of the run>-..., which the lane deletes.
	LeftoverScopeAccount LeftoverScope = "account"
	// LeftoverScopeLane covers only the resources attributable to the lane: the clusters named
	// "<E2E_NAME_PREFIX>-<E2E_RUN_ID>-..." and the load balancers, VPE gateways and security groups of the lane's own
	// VPC. Volumes cannot be attributed and are left out (see InventoryScope.Includes). Of the new buckets of the COS
	// instance COS_INSTANCE_CRN, only the run's registry buckets, named roks-<ID of a cluster of the run>-..., count:
	// the ROKS lane checks that IBM deleted them and reports every other new bucket as not attributed to the run,
	// without failing on it and without touching it.
	LeftoverScopeLane LeftoverScope = "lane"
	// LeftoverScopeCluster covers only the lane's own cluster and what IBM names after it: the cluster named exactly
	// like the lane's cluster, or listed under one of the IBM cluster IDs the lane learnt, and the load balancers, VPE
	// gateways and security groups whose name carries one of those cluster IDs, as IBM names the ones it creates for a
	// cluster (kube-<clusterID>, kube-<clusterID>-<suffix>, kube-vpegw-<clusterID>, iks-<clusterID>; observed on IBM
	// Cloud for IKS clusters in eu-de on 2026-11-26 and 2026-11-27). It needs no VPC of the lane's own, so lanes, or the
	// parts of the IKS lane (LanePartVariable), can share one VPC, where the lane scope would count the other lanes'
	// load balancers and security groups as leftovers. Volumes are left out as in the lane scope, and the ROKS lane's
	// bucket check treats the other new buckets as the lane scope does. A resource that IBM creates for the cluster but
	// names otherwise is not seen; the lane scope, with a VPC of the lane's own, sees it.
	LeftoverScopeCluster LeftoverScope = "cluster"
)

// ParseLeftoverScope returns the leftover scope named by the value of LeftoverScopeVariable.
//
// Parameters:
//   - value is the variable's value: "account", "lane" or "cluster". "" (unset, or set to the empty string) means the
//     default, "account".
func ParseLeftoverScope(value string) (LeftoverScope, error) {
	switch LeftoverScope(value) {
	case "", LeftoverScopeAccount:
		return LeftoverScopeAccount, nil
	case LeftoverScopeLane:
		return LeftoverScopeLane, nil
	case LeftoverScopeCluster:
		return LeftoverScopeCluster, nil
	default:
		return "", fmt.Errorf("%s %q is not valid: use %q (the default: every new cluster and VPC resource of the "+
			"resource group and, in the ROKS lane, every new bucket of %s that is not the run's registry bucket is a "+
			"leftover, for an account that holds one managed run at a time), %q (only the lane's own clusters, the "+
			"VPC resources of the VPC IBMCLOUD_VPC_NAME and the registry buckets named %s<ID of a cluster of the "+
			"run>-..., for an account shared with other runs that each use a VPC of their own) or %q (only the lane's "+
			"own cluster and the load balancers, VPE gateways and security groups named after its cluster ID, for runs "+
			"that share a VPC, such as the parts of the IKS lane)", LeftoverScopeVariable, value, LeftoverScopeAccount,
			COSInstanceCRNVariable, LeftoverScopeLane, registryBucketPrefix, LeftoverScopeCluster)
	}
}

// minAttributingClusterIDLength is the shortest cluster ID that the cluster scope attributes resource names to. The IBM
// cluster IDs observed on IBM Cloud have 20 characters (IKS 1.36 in eu-de, 2026-11-26, for example
// dc3n6lef0m5hc85fug6g, and the IKS clusters of 2026-11-27 whose security groups were named kube-vpegw-<cluster ID>);
// a much shorter value, such as a word of IBM's own names, could match a part of names that are not the lane's.
const minAttributingClusterIDLength = 16

// InventoryScope decides which resources of an inventory snapshot belong to a lane's leftover check. The lane applies
// the same scope to its baseline and to every later snapshot, so that the diff compares like with like. The zero value
// is the account scope; build a lane scope with NewLaneScope and a cluster scope with NewClusterScope.
type InventoryScope struct {
	// scope is LeftoverScopeLane or LeftoverScopeCluster; "" is the account scope.
	scope LeftoverScope
	// runNamePrefix is "<prefix>-<run-id>-", the start of every cluster name of the lane's run (lane scope only).
	runNamePrefix string
	// vpcID is the ID of the lane's own VPC (lane scope only).
	vpcID string
	// clusterName is the lane's cluster name (cluster scope only).
	clusterName string
	// clusterIDs are the IBM IDs of the lane's clusters (cluster scope only, WithClusterIDs).
	clusterIDs []string
}

// AccountScope returns the account scope: every resource of a snapshot counts.
func AccountScope() InventoryScope {
	return InventoryScope{}
}

// NewLaneScope returns the lane scope of a run: its clusters are those named "<namePrefix>-<runID>-...", and its VPC
// resources those of the VPC vpcID. The VPC must be used by this run alone while the lane runs, because every load
// balancer, VPE gateway and security group in it is the lane's.
//
// Parameters:
//   - namePrefix is E2E_NAME_PREFIX (see ValidateNamePrefix).
//   - runID is E2E_RUN_ID, or the ID NewRunID generated; together with namePrefix it must pass RunNamePrefix.
//   - vpcID is the ID of the lane's VPC, IBMCLOUD_VPC_NAME resolved by VPCService.ResolveVPCID.
func NewLaneScope(namePrefix, runID, vpcID string) (InventoryScope, error) {
	runNamePrefix, err := RunNamePrefix(namePrefix, runID)
	if err != nil {
		return InventoryScope{}, fmt.Errorf("%s=%s: %w", LeftoverScopeVariable, LeftoverScopeLane, err)
	}
	if vpcID == "" || strings.ContainsAny(vpcID, " \t\n") {
		return InventoryScope{}, errors.New(LeftoverScopeVariable + "=" + string(LeftoverScopeLane) + ": the lane's VPC " +
			"ID is empty or contains white space; resolve IBMCLOUD_VPC_NAME to the ID of the existing e2e VPC first " +
			"(VPCService.ResolveVPCID)")
	}
	return InventoryScope{scope: LeftoverScopeLane, runNamePrefix: runNamePrefix, vpcID: vpcID}, nil
}

// NewClusterScope returns the cluster scope of a lane: the cluster named clusterName, and, once WithClusterIDs has
// given it the lane's IBM cluster IDs, the clusters listed under them and the load balancers, VPE gateways and
// security groups named after them. It resolves no VPC, so the lane may share its VPC with other runs.
//
// Parameters:
//   - clusterName is the lane's full cluster name (ClusterName or LanePartClusterName); it must be a valid IBM
//     cluster name, which those builders guarantee.
func NewClusterScope(clusterName string) (InventoryScope, error) {
	if err := validateIBMClusterName(clusterName); err != nil {
		return InventoryScope{}, fmt.Errorf("%s=%s: the lane's cluster name: %w", LeftoverScopeVariable,
			LeftoverScopeCluster, err)
	}
	return InventoryScope{scope: LeftoverScopeCluster, clusterName: clusterName}, nil
}

// WithClusterIDs returns a copy of s that, in the cluster scope, also includes the clusters listed under ids and the
// VPC resources named after them. The lane calls it on each snapshot with the IDs it has learnt so far: the baseline
// is taken before the cluster exists, so its IDs come later (the control plane's status.clusterID, the IBM backstop).
// The account and lane scopes ignore the IDs. A value that is not an IBM cluster ID (ValidateClusterID) or is shorter
// than minAttributingClusterIDLength is dropped: the words of IBM's own names (kube, iks, vpegw, ingress, public)
// have the form of an ID, and such a value would attribute every resource named with it to the lane. s itself is
// unchanged.
//
// Parameters:
//   - ids are the IBM IDs of the lane's clusters; nil or empty means none yet.
func (s InventoryScope) WithClusterIDs(ids []string) InventoryScope {
	if s.scope != LeftoverScopeCluster {
		return s
	}
	with := s
	with.clusterIDs = nil
	for _, id := range ids {
		if ValidateClusterID(id) == nil && len(id) >= minAttributingClusterIDLength && !slices.Contains(with.clusterIDs, id) {
			with.clusterIDs = append(with.clusterIDs, id)
		}
	}
	return with
}

// Scope returns LeftoverScopeLane for a lane scope, LeftoverScopeCluster for a cluster scope and LeftoverScopeAccount
// otherwise.
func (s InventoryScope) Scope() LeftoverScope {
	if s.scope == "" {
		return LeftoverScopeAccount
	}
	return s.scope
}

// NeedsLoadBalancerVPCs reports whether the scope selects load balancers by VPC, so that its snapshots must come from a
// VPCService built with WithLoadBalancerVPCs. Only the lane scope does; the account scope keeps every load balancer
// whatever its VPC (and Diff never reads a load balancer's VPC), and the cluster scope selects them by name, so both
// spare the listing of the region's subnets.
func (s InventoryScope) NeedsLoadBalancerVPCs() bool {
	return s.scope == LeftoverScopeLane
}

// NeedsClusterIDs reports whether the scope attributes resources by the lane's IBM cluster IDs (WithClusterIDs), so
// that the lane must learn them before its cluster is deleted, also when a step fails before the delete step. Only
// the cluster scope does.
func (s InventoryScope) NeedsClusterIDs() bool {
	return s.scope == LeftoverScopeCluster
}

// Includes reports whether r belongs to the scope. The account scope includes every resource. The lane scope includes:
//   - a cluster whose name starts with the run's "<prefix>-<run-id>-" (the name contract makes that prefix unique to
//     the run);
//   - a load balancer, VPE gateway or security group of the lane's VPC, including the shared VPE gateways and security
//     group that IBM keeps in the VPC, which Diff tolerates. A load balancer's VPC is the VPC of its subnets, which
//     only a VPCService built with WithLoadBalancerVPCs fills in (NeedsLoadBalancerVPCs); from any other lister every
//     load balancer would fall outside the lane scope.
//
// The cluster scope includes:
//   - the cluster named exactly like the lane's cluster, and a cluster listed under one of the lane's cluster IDs;
//   - a load balancer, VPE gateway or security group whose name, split at its hyphens, has one of the lane's cluster
//     IDs as a whole part (namedAfterCluster). The shared VPE gateways and security group that IBM keeps in a VPC are
//     named after the VPC, never after a cluster, so the cluster scope does not include them.
//
// Neither ever includes a volume, because the lanes create no PersistentVolumeClaim: IKS and ROKS create VPC block
// volumes only for such claims, so a volume in the account is never a lane's, and whoever shares the account checks
// volumes account-wide once every run has ended. The driver names a volume after its PersistentVolume (pvc-<uid>). The
// open-source driver tags it only with the user tags of the storage class and of the claim's secret
// (ibm-vpc-block-csi-driver, pkg/ibmcsidriver/controller_helper.go, getVolumeParameters and overrideParams), but the
// add-ons IBM installs were observed on IBM Cloud 2026-11-26 (ROKS 4.22 in eu-de, vpc-block-csi-driver 5.1 and
// vpc-file-csi-driver 2.0) to tag every volume and file share with clusterid:<clusterID>, besides pvc:, namespace: and
// reclaimpolicy:, while VPC Block snapshots carried no tags; and observed on IBM Cloud 2026-11-29 (eu-de, IKS
// 1.36.5_1540 cx2.2x4, vpc-block-csi-driver v5.1.65_iks) on IKS as well: clusterid:<clusterID>, namespace:,
// provisioner:, pv:, pvc:, reclaimpolicy: and storageclass:, and a Global Search for tags:"clusterid:<clusterID>" found
// exactly that volume. A lane that creates claims would select its volumes and file shares by that tag.
// Unknown kinds are left out for the same reason: nothing proves they are the lane's.
//
// Parameters:
//   - r is a resource of an inventory snapshot.
func (s InventoryScope) Includes(r Resource) bool {
	switch s.scope {
	case LeftoverScopeLane:
		switch r.Kind {
		case KindCluster:
			return strings.HasPrefix(r.Name, s.runNamePrefix)
		case KindLoadBalancer, KindEndpointGateway, KindSecurityGroup:
			return r.VPCID == s.vpcID
		default:
			return false
		}
	case LeftoverScopeCluster:
		switch r.Kind {
		case KindCluster:
			return r.Name == s.clusterName || slices.Contains(s.clusterIDs, r.ID)
		case KindLoadBalancer, KindEndpointGateway, KindSecurityGroup:
			return namedAfterCluster(r.Name, s.clusterIDs)
		default:
			return false
		}
	default:
		return true
	}
}

// namedAfterCluster reports whether name has one of ids as a whole hyphen-separated part, as IBM's names of the VPC
// resources it creates for a cluster do: kube-<clusterID> and kube-vpegw-<clusterID> (security groups),
// kube-<clusterID>-<suffix> (load balancers of Ingress and LoadBalancer Services, for example
// kube-<clusterID>-ingress-public) and iks-<clusterID> (the control plane's VPE gateway). An IBM cluster ID has no
// hyphen (ValidateClusterID), so a part never matches half an ID.
//
// Parameters:
//   - name is a resource name.
//   - ids are the lane's IBM cluster IDs.
func namedAfterCluster(name string, ids []string) bool {
	if len(ids) == 0 {
		return false
	}
	for _, part := range strings.Split(name, "-") {
		if slices.Contains(ids, part) {
			return true
		}
	}
	return false
}

// Apply returns snapshot with only the resources the scope includes, in their original order; the account scope
// returns it unchanged.
//
// Parameters:
//   - snapshot is a TakeSnapshot result.
func (s InventoryScope) Apply(snapshot Snapshot) Snapshot {
	if s.scope == "" {
		return snapshot
	}
	kept := make([]Resource, 0, len(snapshot.Resources))
	for _, r := range snapshot.Resources {
		if s.Includes(r) {
			kept = append(kept, r)
		}
	}
	return Snapshot{TakenAt: snapshot.TakenAt, Resources: kept}
}

// String describes the scope for the suite log.
func (s InventoryScope) String() string {
	switch s.scope {
	case LeftoverScopeLane:
		return fmt.Sprintf("%s: the clusters named %s* and the load balancers, VPE gateways and security groups of VPC %s; "+
			"volumes are not checked (nothing on a volume names its cluster)", LeftoverScopeLane, s.runNamePrefix, s.vpcID)
	case LeftoverScopeCluster:
		ids := "none yet"
		if len(s.clusterIDs) > 0 {
			ids = strings.Join(s.clusterIDs, ", ")
		}
		return fmt.Sprintf("%s: the cluster %s and the load balancers, VPE gateways and security groups named after its "+
			"IBM cluster ID (%s), in whatever VPC; volumes are not checked (nothing on a volume names its cluster)",
			LeftoverScopeCluster, s.clusterName, ids)
	default:
		return fmt.Sprintf("%s: every cluster, load balancer, VPE gateway, security group and volume of the resource group",
			LeftoverScopeAccount)
	}
}
