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
	"net/netip"
	"strings"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// This file maps the CAPI objects of a new cluster onto IBM's createCluster request. The mapping is pure and
// golden-tested, and its guards run before the create intent is recorded, so a configuration IBM would refuse costs no
// IBM call and leaves no intent behind.

// createRequestOCPEntitled is IBM's defaultWorkerPoolEntitlement value for an OpenShift pool covered by an existing
// licence. kubernetesservice keeps its own copy unexported, so the value is repeated here.
const createRequestOCPEntitled = "ocp_entitled"

// ConfigurationError lists every problem in the user's objects that stops CAPIBM from building an IBM request. The
// control plane controller reports it as Terminal(InvalidConfiguration), with Error() as the condition message, and
// makes no IBM mutation. Errors of any other type from the same functions are not the user's to fix (a missing input,
// an InfraCluster that has not resolved a zone yet); the caller retries them.
type ConfigurationError struct {
	// Problems are the operator messages, one per problem, each naming the object, the field, the value and the fix.
	Problems []string
}

// Error joins the problems into one condition message.
func (e *ConfigurationError) Error() string {
	return strings.Join(e.Problems, "; ")
}

// BuildCreateClusterRequest builds the createCluster request of a control plane: the effective name; provider vpc-gen2
// (kubernetesservice adds it); kubeVersion CreateVersion(distribution, version), which IBM resolves to the
// newest patch (observed on IBM Cloud); the InfraCluster's resource group; the public service endpoint switch; the pod
// and service subnets of Cluster.spec.clusterNetwork (ValidateClusterNetwork); the CRN of the Cloud Object Storage
// instance that spec.imageRegistry.cos resolved to (cosInstanceCRN), when spec.imageRegistry is set; ocp_entitled when
// the initial pool is entitled; and the initial worker pool, named by the pool's own spec.poolName (IBM honours a
// custom pool name, observed on IBM Cloud), with its flavor, the VPC, the workers per zone (replicas / zones: IBM's
// workerCount is per zone) and each zone's subnet from the InfraCluster status; disableOutboundTrafficProtection from
// spec.outboundTrafficProtection, always sent (true only for Disabled); the IDs of the security groups the
// InfraCluster resolved (status.securityGroups), only when spec.securityGroups names some; spec.networkPlugin, only
// when set; and the initial pool's spec.operatingSystem, only when set (omitted, IBM picks its default;
// OmittedWorkerOperatingSystem). Taints and labels are never sent.
//
// Which distribution, version or worker operating system accepts the network plugin, the registry storage or the
// entitlement is IBM's current offer, and no guard here checks it: each is sent whenever it is set, for either
// distribution, and IBM's refusal is reported like any other refused create (createRefusedMessage names the settings).
// Today IBM requires a Cloud Object Storage instance for a ROKS cluster on VPC (E7278 without one, observed on IBM
// Cloud), and documents OVNKubernetes for OpenShift 4.20 and later with RHCOS workers and the entitlement for OpenShift
// pools; whether IBM refuses or ignores the plugin where it does not offer it is not verified (createRequestNetworkPlugin).
//
// Guards: the pool has a name; the replicas must divide by the zones; each zone gets at least MinWorkersPerZoneAtCreate
// workers, and the pool at least MinWorkersAtCreate in total (2 on OpenShift, in total and not per zone, as the IKS API
// team confirmed); the pool's zones must be InfraCluster zones; an entitlement the API knows; a resolved COS CRN exactly
// when spec.imageRegistry is set (a programming-error guard, createRequestCOS); with network plugin OVNKubernetes, on
// either distribution, no zone subnet in the ranges OVN-Kubernetes uses, a check of the user's subnets and not of
// IBM's offer (createRequestNetworkPlugin). Which pool is the initial one is the caller's choice (withClusterPools: the
// pool marked spec.creation WithCluster); as a programming-error guard, a pool without spec.creation WithCluster is
// refused (createRequestInputs), so that no caller can send a pool the user did not mark as the cluster's initial pool.
//
// Parameters:
//   - cp: the IBMCloudManagedControlPlane.
//   - cluster: its owning CAPI Cluster.
//   - infra: the Cluster's IBMCloudManagedCluster, provisioned (status.vpc and status.zones resolved).
//   - pool: the IBMCloudManagedMachinePool of the Cluster that is created together with the IBM cluster (the one pool
//     with spec.creation WithCluster).
//   - mp: the MachinePool that owns pool; its spec.replicas is the pool's total size.
//   - cosInstanceCRN: the CRN that the control plane scope resolved spec.imageRegistry.cos to in this reconcile
//     (resolveCOSInstance); "" when spec.imageRegistry is not set. It is an argument, not read from status.cosInstance,
//     so that the request never carries a CRN of an earlier resolution.
//
// It returns a *ConfigurationError listing every problem the user must fix, or another error when an input is missing
// or the InfraCluster has not resolved the VPC, a zone of the pool or its security groups yet.
func BuildCreateClusterRequest(cp *controlplanev1.IBMCloudManagedControlPlane, cluster *clusterv1.Cluster,
	infra *infrav1.IBMCloudManagedCluster, pool *infrav1.IBMCloudManagedMachinePool, mp *clusterv1.MachinePool,
	cosInstanceCRN string,
) (kubernetesservice.CreateClusterRequest, error) {
	if err := createRequestInputs(cp, cluster, infra, pool, mp); err != nil {
		return kubernetesservice.CreateClusterRequest{}, err
	}
	zones, problems, err := createRequestZones(infra, pool)
	if err != nil {
		return kubernetesservice.CreateClusterRequest{}, err
	}
	name, err := EffectiveClusterName(cp.Spec.IBMCloudClusterName, cluster.Name)
	if err != nil {
		problems = append(problems, fmt.Sprintf("IBMCloudManagedControlPlane %s: %v", cp.Name, err))
	}
	d := cp.Spec.Distribution
	kubeVersion, versionProblems := createRequestKubeVersion(cp)
	problems = append(problems, versionProblems...)
	cos, err := createRequestCOS(cp, cosInstanceCRN)
	if err != nil {
		return kubernetesservice.CreateClusterRequest{}, err
	}
	entitlement, entitlementProblems := createRequestEntitlement(pool)
	problems = append(problems, entitlementProblems...)
	networkPlugin, pluginProblems := createRequestNetworkPlugin(cp, infra)
	problems = append(problems, pluginProblems...)
	securityGroupIDs, err := createRequestSecurityGroups(infra)
	if err != nil {
		return kubernetesservice.CreateClusterRequest{}, err
	}
	perZone, sizeProblems := createRequestWorkersPerZone(d, pool, mp)
	problems = append(problems, sizeProblems...)
	if pool.Spec.PoolName == "" {
		// The CRD requires the name; the guard keeps the mapping safe on its own. Without a name IBM would call the
		// pool "default" (observed on IBM Cloud), and the pool controller, which finds pools by spec.poolName, would
		// never find it.
		problems = append(problems, fmt.Sprintf("IBMCloudManagedMachinePool %s has no spec.poolName; set the IBM worker "+
			"pool name, for example default", pool.Name))
	}
	if pool.Spec.Flavor == "" {
		problems = append(problems, fmt.Sprintf("IBMCloudManagedMachinePool %s has no spec.flavor; set a VPC worker "+
			"flavor such as bx2.4x16", pool.Name))
	}
	if infra.Spec.ResourceGroup.ID == "" {
		problems = append(problems, fmt.Sprintf("IBMCloudManagedCluster %s has no spec.resourceGroup.id; set the ID of "+
			"the resource group the IBM cluster is created in", infra.Name))
	}
	// IBM's subnet ranges depend on the distribution (the 192.168 range of OpenShift is smaller), so the network is
	// checked only for a known one; an unknown distribution is already a problem of createRequestKubeVersion.
	var subnets ClusterSubnets
	if bindingClusterType(d) != "" {
		var networkErr *ConfigurationError
		subnets, err = ValidateClusterNetwork(d, cluster.Spec.ClusterNetwork, createRequestWorkerCIDRs(infra))
		switch {
		case errors.As(err, &networkErr):
			problems = append(problems, networkErr.Problems...)
		case err != nil:
			return kubernetesservice.CreateClusterRequest{}, err
		}
	}
	if len(problems) > 0 {
		return kubernetesservice.CreateClusterRequest{}, &ConfigurationError{Problems: problems}
	}
	return kubernetesservice.CreateClusterRequest{
		Name:                         name,
		ResourceGroupID:              infra.Spec.ResourceGroup.ID,
		KubeVersion:                  kubeVersion,
		DisablePublicServiceEndpoint: cp.Spec.Endpoints.PublicServiceEndpoint == controlplanev1.PublicServiceEndpointDisabled,
		PodSubnet:                    subnets.PodSubnet,
		ServiceSubnet:                subnets.ServiceSubnet,
		COSInstanceCRN:               cos,
		DefaultWorkerPoolEntitlement: entitlement,
		// Always sent, true or false (CreateClusterRequest.OutboundTrafficProtectionDisabled); omitted means Enabled.
		OutboundTrafficProtectionDisabled: DisableOutboundTrafficProtectionAtCreate(cp.Spec.OutboundTrafficProtection),
		SecurityGroupIDs:                  securityGroupIDs,
		NetworkPlugin:                     networkPlugin,
		WorkerPool: kubernetesservice.InitialWorkerPool{
			Name:               pool.Spec.PoolName,
			Flavor:             pool.Spec.Flavor,
			VPCID:              infra.Status.VPC.ID,
			WorkerCountPerZone: perZone,
			Zones:              zones,
			OperatingSystem:    pool.Spec.OperatingSystem,
		},
	}, nil
}

// createRequestInputs returns an error when an input of BuildCreateClusterRequest is missing, when the pool is not the
// one marked as the cluster's initial pool, or when the InfraCluster has not resolved its VPC: these are the caller's
// to fix or wait for, not the user's.
//
// Parameters: the inputs of BuildCreateClusterRequest.
func createRequestInputs(cp *controlplanev1.IBMCloudManagedControlPlane, cluster *clusterv1.Cluster,
	infra *infrav1.IBMCloudManagedCluster, pool *infrav1.IBMCloudManagedMachinePool, mp *clusterv1.MachinePool,
) error {
	switch {
	case cp == nil:
		return errors.New("BuildCreateClusterRequest needs the IBMCloudManagedControlPlane; got nil")
	case cluster == nil:
		return errors.New("BuildCreateClusterRequest needs the owning Cluster; got nil")
	case infra == nil:
		return errors.New("BuildCreateClusterRequest needs the Cluster's IBMCloudManagedCluster; got nil")
	case pool == nil:
		return errors.New("BuildCreateClusterRequest needs the initial IBMCloudManagedMachinePool; got nil")
	case pool.Spec.Creation != infrav1.PoolCreationWithCluster:
		// The spec.creation marker, not the pool name, selects the initial pool; the caller selects it with
		// withClusterPools, so an unmarked pool here is a caller bug. The pool name is not compared, because IBM
		// honours any valid name for the cluster's first pool.
		return fmt.Errorf("BuildCreateClusterRequest needs the IBMCloudManagedMachinePool marked spec.creation: %s; "+
			"%s has spec.creation %q", infrav1.PoolCreationWithCluster, pool.Name, pool.Spec.Creation)
	case mp == nil:
		return errors.New("BuildCreateClusterRequest needs the MachinePool that owns the initial pool; got nil")
	case infra.Status.VPC.ID == "":
		return fmt.Errorf("IBMCloudManagedCluster %s has not resolved its VPC (status.vpc.id); wait until "+
			"status.initialization.provisioned is true", infra.Name)
	}
	return nil
}

// withClusterPools returns the pools that ask to be created together with the IBM cluster: spec.creation WithCluster
// and not being deleted. An omitted spec.creation means AfterCluster. The caller creates the IBM cluster only when
// exactly one pool is returned; the pool's name plays no part in the choice, so any valid spec.poolName works for it
// (IBM honours a custom name for the cluster's first pool, observed on IBM Cloud). The result keeps the order of pools
// and points into it.
//
// Parameters:
//   - pools are the IBMCloudManagedMachinePools of one Cluster (its cluster-name label).
func withClusterPools(pools []infrav1.IBMCloudManagedMachinePool) []*infrav1.IBMCloudManagedMachinePool {
	var selected []*infrav1.IBMCloudManagedMachinePool
	for i := range pools {
		if pools[i].Spec.Creation == infrav1.PoolCreationWithCluster && pools[i].DeletionTimestamp.IsZero() {
			selected = append(selected, &pools[i])
		}
	}
	return selected
}

// createRequestZones maps the pool's zones to the subnets the InfraCluster resolved. It returns the zones, the problems
// the user must fix (no zone, or a zone the InfraCluster does not list), and an error when the InfraCluster lists a
// zone in its spec but has not resolved its subnet yet.
//
// Parameters:
//   - infra: the IBMCloudManagedCluster.
//   - pool: the initial pool.
func createRequestZones(infra *infrav1.IBMCloudManagedCluster, pool *infrav1.IBMCloudManagedMachinePool) ([]kubernetesservice.ZoneSubnet, []string, error) {
	if len(pool.Spec.Zones) == 0 {
		return nil, []string{fmt.Sprintf("IBMCloudManagedMachinePool %s lists no zones in spec.zones; list the zones of "+
			"IBMCloudManagedCluster %s it uses", pool.Name, infra.Name)}, nil
	}
	resolved := map[string]string{}
	for _, zone := range infra.Status.Zones {
		resolved[zone.Name] = zone.Subnet.ID
	}
	declared := map[string]bool{}
	for _, zone := range infra.Spec.Zones {
		declared[zone.Name] = true
	}
	zones := make([]kubernetesservice.ZoneSubnet, 0, len(pool.Spec.Zones))
	var problems, unresolved []string
	for _, zone := range pool.Spec.Zones {
		switch subnetID := resolved[zone.Name]; {
		case subnetID != "":
			zones = append(zones, kubernetesservice.ZoneSubnet{Zone: zone.Name, SubnetID: subnetID})
		case declared[zone.Name]:
			unresolved = append(unresolved, zone.Name)
		default:
			problems = append(problems, fmt.Sprintf("IBMCloudManagedMachinePool %s lists zone %s in spec.zones, which "+
				"IBMCloudManagedCluster %s does not list in spec.zones; add the zone and its subnet there, or remove it "+
				"from the pool", pool.Name, zone.Name, infra.Name))
		}
	}
	if len(problems) == 0 && len(unresolved) > 0 {
		return nil, nil, fmt.Errorf("IBMCloudManagedCluster %s has not resolved the subnet of zone(s) %s yet (status.zones)",
			infra.Name, strings.Join(unresolved, ", "))
	}
	return zones, problems, nil
}

// createRequestKubeVersion returns the kubeVersion of the request, CreateVersion(distribution, version),
// or the problems that prevent it.
//
// Parameters:
//   - cp: the control plane.
func createRequestKubeVersion(cp *controlplanev1.IBMCloudManagedControlPlane) (string, []string) {
	d := cp.Spec.Distribution
	if bindingClusterType(d) == "" {
		return "", []string{fmt.Sprintf("IBMCloudManagedControlPlane %s has spec.distribution %q; set %q or %q", cp.Name, d,
			controlplanev1.DistributionKubernetes, controlplanev1.DistributionOpenShift)}
	}
	minor, err := ibmversion.ParseMinor(cp.Spec.Version)
	if err != nil {
		return "", []string{fmt.Sprintf("IBMCloudManagedControlPlane %s spec.version: %v", cp.Name, err)}
	}
	return CreateVersion(d, minor), nil
}

// createRequestCOS returns the COS instance CRN of the request: the CRN the caller resolved spec.imageRegistry.cos to
// when the control plane sets spec.imageRegistry, and "" when it does not. Whether a distribution needs, accepts or
// ignores registry storage is IBM's offer, which CAPIBM does not check: IBM refuses a ROKS create on VPC without an
// instance today (HTTP 400 E7278, observed on IBM Cloud), and createRefusedMessage then names spec.imageRegistry. A
// resolved CRN that does not fit the spec (none with spec.imageRegistry, or one without it) is the caller's error,
// never the user's: resolveCOSInstance resolves exactly when spec.imageRegistry is set.
//
// Parameters:
//   - cp: the control plane.
//   - cosInstanceCRN: the CRN the caller resolved spec.imageRegistry.cos to; "" when spec.imageRegistry is not set.
func createRequestCOS(cp *controlplanev1.IBMCloudManagedControlPlane, cosInstanceCRN string) (string, error) {
	requested := hasImageRegistry(cp)
	switch {
	case requested && cosInstanceCRN == "":
		return "", fmt.Errorf("BuildCreateClusterRequest needs the CRN that spec.imageRegistry.cos of "+
			"IBMCloudManagedControlPlane %s resolved to; got none (programming error)", cp.Name)
	case !requested && cosInstanceCRN != "":
		return "", fmt.Errorf("BuildCreateClusterRequest got the COS instance CRN %s for IBMCloudManagedControlPlane %s, "+
			"which sets no spec.imageRegistry (programming error)", cosInstanceCRN, cp.Name)
	default:
		return cosInstanceCRN, nil
	}
}

// hasImageRegistry reports whether the control plane asks for registry storage: spec.imageRegistry names a Cloud
// Object Storage source. The CRD requires cos inside a set imageRegistry, so the source of a set imageRegistry is never
// empty. The whole source is compared, not only its reference, so that a source the API server did not validate (a
// type without a reference) still reaches the lookup, which reports it as InvalidConfiguration (lookUpCOSInstance),
// instead of being dropped from the request without a word.
//
// Parameters:
//   - cp: the control plane.
func hasImageRegistry(cp *controlplanev1.IBMCloudManagedControlPlane) bool {
	return cp.Spec.ImageRegistry.COS != (controlplanev1.COSInstanceSource{})
}

// createRequestEntitlement returns the defaultWorkerPoolEntitlement of the request: ocp_entitled for a pool with
// spec.entitlement OCPEntitled, "" for none. Which clusters accept an entitlement is IBM's offer (OpenShift pools
// today), which CAPIBM does not check: it is sent for either distribution, and IBM's refusal is reported like any
// other refused create. A value outside the CRD's enum can only come from an object the API server did not validate,
// and is the user's to fix (a problem) rather than something to send.
//
// Parameters:
//   - pool: the initial pool.
func createRequestEntitlement(pool *infrav1.IBMCloudManagedMachinePool) (string, []string) {
	switch pool.Spec.Entitlement {
	case "":
		return "", nil
	case infrav1.EntitlementOCPEntitled:
		return createRequestOCPEntitled, nil
	default:
		return "", []string{fmt.Sprintf("IBMCloudManagedMachinePool %s has spec.entitlement %q; the only entitlement is %s",
			pool.Name, pool.Spec.Entitlement, infrav1.EntitlementOCPEntitled)}
	}
}

// ovnReservedRanges returns the ranges OVN-Kubernetes uses on IBM Cloud, which no subnet of the cluster's VPC may
// overlap, or pod to pod networking fails: the join subnet 100.64.0.0/16, the transit subnet 100.88.0.0/16 and the
// masquerade subnet 169.254.64.0/18 (IBM docs openshift cni.md "Comparing Calico and OVN", last updated 2026-11-10;
// the masquerade subnet differs from OpenShift's default 169.254.0.0/17). It is a function so that no caller can change
// the list for the whole process.
func ovnReservedRanges() []netip.Prefix {
	return []netip.Prefix{
		netip.MustParsePrefix("100.64.0.0/16"),
		netip.MustParsePrefix("100.88.0.0/16"),
		netip.MustParsePrefix("169.254.64.0/18"),
	}
}

// createRequestNetworkPlugin returns the networkPlugin of the request: spec.networkPlugin as IBM names it, "" when it is
// omitted (IBM picks its default, Calico today). Which plugin IBM offers for which distribution, version and worker
// operating system is IBM's offer, which CAPIBM does not check: the value goes to IBM whenever it is set. IBM documents
// OVNKubernetes for OpenShift 4.20 and later with RHCOS workers (IBM docs openshift cni.md, last updated 2026-11-10;
// terraform-provider-ibm: "Requires OpenShift >= 4.20"). Not yet verified against IBM Cloud: that createCluster accepts
// networkPlugin in the form IBM's CLI documents for --cni ("Calico", "OVNKubernetes"; the published spec lists the key
// without values, and bluemix-go passes the value through), and what IBM does with a plugin it does not offer for the
// cluster (OVNKubernetes on IKS, before OpenShift 4.20 or with other workers than RHCOS): refuse the create or ignore
// the value. Default: send the value whenever it is set, for either distribution. Fallback: a refusal (HTTP 400 or 422)
// is InvalidConfiguration with IBM's code and a note naming the plugin (createRefusedMessage), and IBM's description
// goes to the IBMCreateRefused event; a value IBM ignored shows in status.networkPlugin, which reports the plugin IBM
// runs; CAPIBM does not compare the two, because IBM, not CAPIBM, decides what a cluster accepts.
//
// The one check is of the user's subnets, not of IBM's offer: with OVN-Kubernetes (isOVNKubernetes, whatever the case of
// the name), on either distribution, no zone subnet of the InfraCluster may overlap the ranges OVN-Kubernetes uses on
// IBM Cloud (ovnReservedRanges). IBM does not refuse such a create, but pod to pod networking then fails, which no
// later spec change can repair (the plugin is set only at creation). Neither the plugin nor the subnet of an existing
// zone can change, so the problem asks for a new Cluster.
//
// Parameters:
//   - cp: the control plane.
//   - infra: the IBMCloudManagedCluster, whose status.zones give the worker subnets.
func createRequestNetworkPlugin(cp *controlplanev1.IBMCloudManagedControlPlane, infra *infrav1.IBMCloudManagedCluster) (string, []string) {
	plugin := cp.Spec.NetworkPlugin
	if !isOVNKubernetes(string(plugin)) {
		return string(plugin), nil
	}
	var problems []string
	for _, zone := range infra.Status.Zones {
		for _, overlap := range ovnSubnetOverlaps(zone, infra.Name) {
			problems = append(problems, overlap+"; neither the subnet of a zone of the IBMCloudManagedCluster nor "+
				"spec.networkPlugin can change, so delete this Cluster and create it again with zone subnets outside "+
				"100.64.0.0/16, 100.88.0.0/16 and 169.254.64.0/18, or with another spec.networkPlugin, such as "+
				string(controlplanev1.NetworkPluginCalico))
		}
	}
	if len(problems) > 0 {
		return "", problems
	}
	return string(plugin), nil
}

// isOVNKubernetes reports whether a network plugin name, as spec.networkPlugin or IBM's networkPlugin carries it, names
// OVN-Kubernetes: IBM's name OVNKubernetes in any case. spec.networkPlugin is IBM's value passed through, checked only
// for its form, which admits other spellings such as "ovnkubernetes", and whether IBM takes plugin names regardless of
// their case is not verified. A spelling that IBM accepts must not skip the subnet checks (createRequestNetworkPlugin,
// MachinePoolScope.ovnSubnetProblem), which exist because IBM does not refuse a create whose subnets break OVN-Kubernetes;
// so the comparison ignores case. A spelling IBM refuses costs a check that was not needed, never a broken cluster.
//
// Parameters:
//   - name is the plugin name; "" is not OVN-Kubernetes.
func isOVNKubernetes(name string) bool {
	return strings.EqualFold(name, kubernetesservice.NetworkPluginOVNKubernetes)
}

// ovnSubnetOverlaps describes every range of ovnReservedRanges that the subnet of a resolved zone overlaps, one entry
// per range ("subnet 100.64.8.0/24 (zone eu-de-2 of IBMCloudManagedCluster dev) overlaps 100.64.0.0/16, which
// OVN-Kubernetes uses on IBM Cloud, so pod networking would fail"); nil when it overlaps none or its CIDR does not parse
// (the InfraCluster reports its own subnets). The create guard (createRequestNetworkPlugin) checks every zone with it,
// and the pool create path (MachinePoolScope.ovnSubnetProblem) every zone of a pool created later, because a zone
// added to the InfraCluster after the create was never checked.
//
// Parameters:
//   - zone: a zone of IBMCloudManagedCluster status.zones.
//   - infraName: the IBMCloudManagedCluster's name, for the text.
func ovnSubnetOverlaps(zone infrav1.ResolvedZone, infraName string) []string {
	subnet, err := netip.ParsePrefix(zone.IPv4CIDRBlock)
	if err != nil {
		return nil
	}
	var overlaps []string
	for _, reserved := range ovnReservedRanges() {
		if subnet.Overlaps(reserved) {
			overlaps = append(overlaps, fmt.Sprintf("subnet %s (zone %s of IBMCloudManagedCluster %s) overlaps %s, which "+
				"OVN-Kubernetes uses on IBM Cloud, so pod networking would fail", subnet, zone.Name, infraName, reserved))
		}
	}
	return overlaps
}

// usesOVNKubernetes reports whether the cluster of cp runs, or is created with, the OVN-Kubernetes network plugin:
// spec.networkPlugin OVNKubernetes, or IBM reporting it (status.networkPlugin), which also covers a cluster whose spec
// omits the plugin when IBM's default changes. It does not look at the distribution: the ranges OVN-Kubernetes uses are
// a property of the plugin, whichever distribution IBM offers it for. Both values are compared with isOVNKubernetes,
// whatever their case. cp is the control plane.
func usesOVNKubernetes(cp *controlplanev1.IBMCloudManagedControlPlane) bool {
	return isOVNKubernetes(string(cp.Spec.NetworkPlugin)) || isOVNKubernetes(cp.Status.NetworkPlugin)
}

// createRequestSecurityGroups returns the securityGroupIDs of the request: the IDs the InfraCluster resolved for
// spec.securityGroups (status.securityGroups, in spec order), nil when it names none. It returns an error, which the
// caller waits on, while the InfraCluster has not resolved them: a create without the groups the user asked for would
// get workers without them for good, because IBM applies cluster security groups only at creation.
//
// Parameters:
//   - infra: the IBMCloudManagedCluster.
func createRequestSecurityGroups(infra *infrav1.IBMCloudManagedCluster) ([]string, error) {
	if len(infra.Spec.SecurityGroups) == 0 {
		return nil, nil
	}
	if len(infra.Spec.SecurityGroups) > ClusterSecurityGroupLimit {
		// The CRD allows no more; the guard keeps the mapping safe on its own.
		return nil, &ConfigurationError{Problems: []string{fmt.Sprintf("IBMCloudManagedCluster %s lists %d security groups in "+
			"spec.securityGroups; IBM applies at most %d besides its own kube-<clusterID> group", infra.Name,
			len(infra.Spec.SecurityGroups), ClusterSecurityGroupLimit)}}
	}
	if len(infra.Status.SecurityGroups) != len(infra.Spec.SecurityGroups) {
		return nil, fmt.Errorf("IBMCloudManagedCluster %s has resolved %d of the %d security groups of spec.securityGroups "+
			"(status.securityGroups); its NetworkReady condition says why", infra.Name, len(infra.Status.SecurityGroups),
			len(infra.Spec.SecurityGroups))
	}
	ids := make([]string, 0, len(infra.Status.SecurityGroups))
	for i, group := range infra.Status.SecurityGroups {
		if group.ID == "" {
			return nil, fmt.Errorf("IBMCloudManagedCluster %s has no ID for status.securityGroups[%d] yet", infra.Name, i)
		}
		ids = append(ids, group.ID)
	}
	return ids, nil
}

// createRequestWorkersPerZone returns IBM's workerCount of the initial pool: the MachinePool's replicas divided by the
// pool's zones (IBM's workerCount is per zone, observed on IBM Cloud), or the problems that prevent it. Totals are
// never floored to a multiple of the zones: a total that does not divide is reported for the user to fix, so that the
// cluster never quietly gets fewer workers than MachinePool.spec.replicas asks for. The smallest total it accepts is
// the smallest multiple of the zones that gives every zone MinWorkersPerZoneAtCreate workers and the pool
// MinWorkersAtCreate in total: 2 for a single-zone ROKS pool, 2 for two zones and 3 for three.
//
// Parameters:
//   - d: the distribution; it selects MinWorkersPerZoneAtCreate and MinWorkersAtCreate.
//   - pool: the initial pool.
//   - mp: its MachinePool.
func createRequestWorkersPerZone(d controlplanev1.Distribution, pool *infrav1.IBMCloudManagedMachinePool, mp *clusterv1.MachinePool) (int64, []string) {
	zones := int64(len(pool.Spec.Zones))
	if mp.Spec.Replicas == nil {
		return 0, []string{fmt.Sprintf("MachinePool %s has no spec.replicas; set the total number of workers, a "+
			"multiple of the %d zone(s) of IBMCloudManagedMachinePool %s", mp.Name, zones, pool.Name)}
	}
	replicas := int64(*mp.Spec.Replicas)
	if zones == 0 {
		return 0, nil // createRequestZones reports the missing zones
	}
	// The smallest total that divides by the zones and holds both minimums.
	perZoneMinimum := max(MinWorkersPerZoneAtCreate(d), (MinWorkersAtCreate(d)+zones-1)/zones)
	minimumTotal := perZoneMinimum * zones
	if replicas%zones != 0 || replicas <= 0 {
		lower := max(replicas/zones, perZoneMinimum) * zones
		return 0, []string{fmt.Sprintf("MachinePool %s spec.replicas=%d is not a positive multiple of the %d zone(s) "+
			"of IBMCloudManagedMachinePool %s; use %d or %d", mp.Name, replicas, zones, pool.Name, lower, lower+zones)}
	}
	perZone := replicas / zones
	if replicas < minimumTotal {
		return 0, []string{fmt.Sprintf("MachinePool %s spec.replicas=%d gives %d worker(s) per zone in %d zone(s); a new "+
			"%s cluster needs at least %d worker(s) per zone and %d in total, so set spec.replicas to at least %d",
			mp.Name, replicas, perZone, zones, d, MinWorkersPerZoneAtCreate(d), MinWorkersAtCreate(d), minimumTotal)}
	}
	return perZone, nil
}

// createRequestWorkerCIDRs returns the CIDR blocks of the InfraCluster's resolved zone subnets, for the pod subnet
// overlap check.
//
// Parameters:
//   - infra: the IBMCloudManagedCluster.
func createRequestWorkerCIDRs(infra *infrav1.IBMCloudManagedCluster) []string {
	cidrs := make([]string, 0, len(infra.Status.Zones))
	for _, zone := range infra.Status.Zones {
		cidrs = append(cidrs, zone.IPv4CIDRBlock)
	}
	return cidrs
}
