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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// createRequestObjects are the inputs of BuildCreateClusterRequest.
type createRequestObjects struct {
	cp      *controlplanev1.IBMCloudManagedControlPlane
	cluster *clusterv1.Cluster
	infra   *infrav1.IBMCloudManagedCluster
	pool    *infrav1.IBMCloudManagedMachinePool
	mp      *clusterv1.MachinePool
	// cosInstanceCRN is the CRN the scope resolved spec.imageRegistry.cos to; "" when spec.imageRegistry is not set.
	cosInstanceCRN string
}

// build calls BuildCreateClusterRequest with the objects.
func (o createRequestObjects) build() (kubernetesservice.CreateClusterRequest, error) {
	return BuildCreateClusterRequest(o.cp, o.cluster, o.infra, o.pool, o.mp, o.cosInstanceCRN)
}

// createRequestIKS returns the objects of the HA IKS template (3 zones x 2 workers) without clusterNetwork, so that IBM
// picks the ranges; the initial pool is the template's (poolName default, spec.creation WithCluster). Every ID is a
// placeholder.
func createRequestIKS() createRequestObjects {
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: "default"} }
	zones := []string{"eu-de-1", "eu-de-2", "eu-de-3"}
	infra := &infrav1.IBMCloudManagedCluster{ObjectMeta: meta("dev-iks"), Spec: infrav1.IBMCloudManagedClusterSpec{
		Region:        "eu-de",
		ResourceGroup: infrav1.ResourceGroupReference{ID: "0123456789abcdef0123456789abcdef"},
		VPC:           infrav1.VPCSource{Type: infrav1.SourceTypeReference, Reference: infrav1.ResourceIdentifier{Name: "dev-vpc"}},
	}}
	infra.Status.VPC = infrav1.ResolvedResource{ID: "r010-00000000-0000-0000-0000-00000000000a", Name: "dev-vpc"}
	pool := &infrav1.IBMCloudManagedMachinePool{ObjectMeta: meta("dev-iks-default"), Spec: infrav1.IBMCloudManagedMachinePoolSpec{
		PoolName: "default", Creation: infrav1.PoolCreationWithCluster, Flavor: "bx2.4x16",
	}}
	for i, zone := range zones {
		subnetID := fmt.Sprintf("02b7-00000000-0000-0000-0000-%012d", i+1)
		infra.Spec.Zones = append(infra.Spec.Zones, infrav1.ZoneSubnet{Name: zone, Subnet: infrav1.ResourceIdentifier{ID: subnetID}})
		infra.Status.Zones = append(infra.Status.Zones, infrav1.ResolvedZone{Name: zone,
			Subnet: infrav1.ResolvedResource{ID: subnetID}, IPv4CIDRBlock: fmt.Sprintf("10.243.%d.0/24", i)})
		pool.Spec.Zones = append(pool.Spec.Zones, infrav1.WorkerPoolZone{Name: zone})
	}
	return createRequestObjects{
		cp: &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: meta("dev-iks"), Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{
			Distribution: controlplanev1.DistributionKubernetes, Version: "1.36",
		}},
		cluster: &clusterv1.Cluster{ObjectMeta: meta("dev-iks")},
		infra:   infra,
		pool:    pool,
		mp:      &clusterv1.MachinePool{ObjectMeta: meta("dev-iks-default"), Spec: clusterv1.MachinePoolSpec{Replicas: ptr.To[int32](6)}},
	}
}

// createRequestROKSCOSCRN is the CRN that createRequestROKS's registry reference resolves to.
const createRequestROKSCOSCRN = "crn:v1:bluemix:public:cloud-object-storage:global:a/a1b2c3d4e5f60718293a4b5c6d7e8f90:" +
	"00000000-0000-0000-0000-000000000c05::"

// createRequestROKS returns the objects of a private-only ROKS cluster with a chosen name and custom ranges, whose
// registry instance is referenced by name and resolved to createRequestROKSCOSCRN: the request carries the resolved
// CRN, whichever identifier the reference uses.
func createRequestROKS() createRequestObjects {
	o := createRequestIKS()
	o.cosInstanceCRN = createRequestROKSCOSCRN
	o.cp.Spec = controlplanev1.IBMCloudManagedControlPlaneSpec{
		Distribution:        controlplanev1.DistributionOpenShift,
		Version:             "4.21",
		IBMCloudClusterName: "team-a-dev-roks",
		ImageRegistry: controlplanev1.ImageRegistrySpec{COS: controlplanev1.COSInstanceSource{
			Type: controlplanev1.SourceTypeReference, Reference: controlplanev1.COSInstanceIdentifier{Name: "team-a-registry"},
		}},
		Endpoints: controlplanev1.EndpointsSpec{PublicServiceEndpoint: controlplanev1.PublicServiceEndpointDisabled},
	}
	o.cluster.Spec.ClusterNetwork = clusterv1.ClusterNetwork{
		Pods:     clusterv1.NetworkRanges{CIDRBlocks: []string{"172.17.64.0/18"}},
		Services: clusterv1.NetworkRanges{CIDRBlocks: []string{"172.21.0.0/16"}},
	}
	return o
}

// createRequestGoldenPath returns the path of a golden request file of this package's testdata.
func createRequestGoldenPath(name string) string {
	return filepath.Join("testdata", "create_request", name)
}

// createRequestGolden compares req, as indented JSON, with testdata/create_request/<name>. The domain request has no
// JSON tags, so the keys are the Go field names of kubernetesservice.CreateClusterRequest.
func createRequestGolden(t *testing.T, req kubernetesservice.CreateClusterRequest, name string) {
	t.Helper()
	g := NewWithT(t)
	got, err := json.MarshalIndent(req, "", "  ")
	g.Expect(err).NotTo(HaveOccurred())
	want, err := os.ReadFile(createRequestGoldenPath(name))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(got) + "\n").To(Equal(string(want)))
}

func TestBuildCreateClusterRequestGolden(t *testing.T) {
	t.Run("IKS default ranges, public and private endpoints", func(t *testing.T) {
		req, err := createRequestIKS().build()
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		createRequestGolden(t, req, "iks.json")
	})
	t.Run("ROKS private-only with COS and custom ranges", func(t *testing.T) {
		req, err := createRequestROKS().build()
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		createRequestGolden(t, req, "roks.json")
	})
	t.Run("ROKS entitled initial pool", func(t *testing.T) {
		o := createRequestROKS()
		o.pool.Spec.Entitlement = infrav1.EntitlementOCPEntitled
		req, err := o.build()
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		createRequestGolden(t, req, "roks-entitled.json")
	})
	t.Run("the initial pool keeps its own custom name", func(t *testing.T) {
		// IBM names the cluster's first pool after workerPool.name (a custom name is honoured, observed on IBM Cloud),
		// so the marked pool's spec.poolName is sent as it is.
		o := createRequestIKS()
		o.pool.Spec.PoolName = "workers-a"
		req, err := o.build()
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		createRequestGolden(t, req, "iks-custom-pool-name.json")
	})
	t.Run("ROKS with outbound traffic protection disabled, two security groups and OVN-Kubernetes", func(t *testing.T) {
		o := createRequestROKS()
		o.cp.Spec.OutboundTrafficProtection = controlplanev1.OutboundTrafficProtectionDisabled
		o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
		o.infra.Spec.SecurityGroups = []infrav1.ResourceIdentifier{{Name: "allow-registry"}, {ID: "r010-00000000-0000-0000-0000-0000000000a2"}}
		o.infra.Status.SecurityGroups = []infrav1.ResolvedResource{
			{ID: "r010-00000000-0000-0000-0000-0000000000a1", Name: "allow-registry"},
			{ID: "r010-00000000-0000-0000-0000-0000000000a2", Name: "allow-ntp"},
		}
		req, err := o.build()
		NewWithT(t).Expect(err).NotTo(HaveOccurred())
		createRequestGolden(t, req, "roks-outbound-security-groups-ovn.json")
	})
	t.Run("outbound traffic protection: omitted and Enabled send false, Disabled sends true", func(t *testing.T) {
		g := NewWithT(t)
		for policy, wantDisabled := range map[controlplanev1.OutboundTrafficProtectionPolicy]bool{
			"": false, controlplanev1.OutboundTrafficProtectionEnabled: false, controlplanev1.OutboundTrafficProtectionDisabled: true,
		} {
			o := createRequestIKS()
			o.cp.Spec.OutboundTrafficProtection = policy
			req, err := o.build()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(req.OutboundTrafficProtectionDisabled).To(Equal(wantDisabled), "spec.outboundTrafficProtection %q", policy)
		}
	})
	t.Run("Calico is sent when it is asked for, nothing when the plugin is omitted", func(t *testing.T) {
		g := NewWithT(t)
		o := createRequestROKS()
		req, err := o.build()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(req.NetworkPlugin).To(BeEmpty(), "an omitted plugin is IBM's choice")
		o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginCalico
		req, err = o.build()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(req.NetworkPlugin).To(Equal(kubernetesservice.NetworkPluginCalico))
	})
	t.Run("the initial pool's spec.operatingSystem is sent as it is", func(t *testing.T) {
		g := NewWithT(t)
		for _, tc := range []struct {
			objs            func() createRequestObjects
			operatingSystem string
		}{
			{objs: createRequestIKS, operatingSystem: "UBUNTU_24_64"},
			{objs: createRequestROKS, operatingSystem: "RHCOS"},
			{objs: createRequestROKS, operatingSystem: "RHEL_9_64"},
		} {
			o := tc.objs()
			o.pool.Spec.OperatingSystem = tc.operatingSystem
			req, err := o.build()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(req.WorkerPool.OperatingSystem).To(Equal(tc.operatingSystem))
		}
	})
	t.Run("the request passes the service's own validation fields", func(t *testing.T) {
		g := NewWithT(t)
		req, err := createRequestIKS().build()
		g.Expect(err).NotTo(HaveOccurred())
		// No taints or labels exist in the request type; an omitted spec.operatingSystem sends none, and IBM picks its
		// default OS (observed on IBM Cloud).
		g.Expect(req.WorkerPool.OperatingSystem).To(Equal(OmittedWorkerOperatingSystem))
		g.Expect(req.WorkerPool.Name).To(Equal("default"))
		g.Expect(req.WorkerPool.WorkerCountPerZone).To(BeEquivalentTo(2))
		g.Expect(req.KubeVersion).To(Equal("1.36"))
	})
}

func TestBuildCreateClusterRequestGuards(t *testing.T) {
	testCases := []struct {
		name   string
		objs   func() createRequestObjects
		mutate func(o createRequestObjects)
		// want are substrings of the error; count is the number of problems (one when 0).
		want  []string
		count int
	}{
		{name: "replicas not divisible by zones", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = ptr.To[int32](4) },
			want:   []string{"MachinePool dev-iks-default spec.replicas=4 is not a positive multiple of the 3 zone(s) of IBMCloudManagedMachinePool dev-iks-default; use 3 or 6"}},
		{name: "ROKS replicas not divisible suggest at least the minimum", objs: createRequestROKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = ptr.To[int32](4) },
			want:   []string{"spec.replicas=4 is not a positive multiple of the 3 zone(s)", "use 3 or 6"}},
		{name: "zero replicas", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = ptr.To[int32](0) },
			want:   []string{"spec.replicas=0 is not a positive multiple", "use 3 or 6"}},
		{name: "no replicas", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = nil },
			want:   []string{"MachinePool dev-iks-default has no spec.replicas"}},
		{name: "IKS one worker per zone is enough", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = ptr.To[int32](3) }},
		// OpenShift needs 2 workers in total at create, not 2 per zone (confirmed by the IKS API team).
		{name: "ROKS one worker per zone in three zones is enough", objs: createRequestROKS,
			mutate: func(o createRequestObjects) { o.mp.Spec.Replicas = ptr.To[int32](3) }},
		{name: "ROKS one worker per zone in two zones is enough", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.pool.Spec.Zones = o.pool.Spec.Zones[:2]
				o.mp.Spec.Replicas = ptr.To[int32](2)
			}},
		{name: "ROKS needs two workers in total in a single zone", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.pool.Spec.Zones = o.pool.Spec.Zones[:1]
				o.mp.Spec.Replicas = ptr.To[int32](1)
			},
			want: []string{"MachinePool dev-iks-default spec.replicas=1 gives 1 worker(s) per zone in 1 zone(s); a new " +
				"OpenShift cluster needs at least 1 worker(s) per zone and 2 in total, so set spec.replicas to at least 2"}},
		{name: "ROKS two workers in a single zone are enough", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.pool.Spec.Zones = o.pool.Spec.Zones[:1]
				o.mp.Spec.Replicas = ptr.To[int32](2)
			}},
		{name: "IKS one worker in a single zone is enough", objs: createRequestIKS,
			mutate: func(o createRequestObjects) {
				o.pool.Spec.Zones = o.pool.Spec.Zones[:1]
				o.mp.Spec.Replicas = ptr.To[int32](1)
			}},
		{name: "pool zone not in the InfraCluster", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.pool.Spec.Zones[2].Name = "eu-de-4" },
			want:   []string{"lists zone eu-de-4 in spec.zones, which IBMCloudManagedCluster dev-iks does not list"}},
		{name: "pool without zones", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.pool.Spec.Zones = nil },
			want:   []string{"IBMCloudManagedMachinePool dev-iks-default lists no zones"}},
		{name: "unknown entitlement", objs: createRequestROKS,
			mutate: func(o createRequestObjects) { o.pool.Spec.Entitlement = "Other" },
			want:   []string{`has spec.entitlement "Other"`}},
		{name: "invalid default name", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.cluster.Name = "1-dev" },
			want:   []string{`IBMCloudManagedControlPlane dev-iks: the IBM cluster name "1-dev"`}},
		{name: "unknown distribution", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.cp.Spec.Distribution = "Other" },
			want:   []string{`has spec.distribution "Other"`}},
		{name: "invalid version", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.cp.Spec.Version = "1.36.5" },
			want:   []string{"spec.version: invalid minor version"}},
		{name: "no flavor", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.pool.Spec.Flavor = "" },
			want:   []string{"has no spec.flavor"}},
		{name: "no pool name", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.pool.Spec.PoolName = "" },
			want:   []string{"IBMCloudManagedMachinePool dev-iks-default has no spec.poolName; set the IBM worker pool name"}},
		{name: "no resource group", objs: createRequestIKS,
			mutate: func(o createRequestObjects) { o.infra.Spec.ResourceGroup.ID = "" },
			want:   []string{"has no spec.resourceGroup.id"}},
		{name: "pod range overlaps a worker subnet", objs: createRequestIKS,
			mutate: func(o createRequestObjects) {
				o.infra.Status.Zones[0].IPv4CIDRBlock = "172.17.0.0/24"
				o.cluster.Spec.ClusterNetwork.Pods.CIDRBlocks = []string{"172.17.0.0/18"}
			},
			want: []string{"overlaps the worker subnet 172.17.0.0/24"}},
		{name: "ROKS service range in 192.168.255 is outside IBM's OpenShift ranges", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.cluster.Spec.ClusterNetwork.Services.CIDRBlocks = []string{"192.168.255.0/24"}
			},
			want: []string{`services.cidrBlocks[0] "192.168.255.0/24" is outside the ranges IBM allows`, "192.168.0.0-192.168.254.255"}},
		{name: "IKS service range in 192.168.255 is inside IBM's Kubernetes ranges", objs: createRequestIKS,
			mutate: func(o createRequestObjects) {
				o.cluster.Spec.ClusterNetwork.Services.CIDRBlocks = []string{"192.168.255.0/24"}
			}},
		{name: "OVN-Kubernetes with a worker subnet in its join range", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
				o.infra.Status.Zones[1].IPv4CIDRBlock = "100.64.8.0/24"
				o.infra.Status.Zones[2].IPv4CIDRBlock = "100.88.0.0/24"
			},
			want: []string{"subnet 100.64.8.0/24 (zone eu-de-2 of IBMCloudManagedCluster dev-iks) overlaps 100.64.0.0/16, which " +
				"OVN-Kubernetes uses on IBM Cloud, so pod networking would fail", "subnet 100.88.0.0/24 (zone eu-de-3",
				// Neither field can change in place, so the problem asks for a new Cluster.
				"; neither the subnet of a zone of the IBMCloudManagedCluster nor spec.networkPlugin can change, so delete " +
					"this Cluster and create it again with zone subnets outside 100.64.0.0/16, 100.88.0.0/16 and " +
					"169.254.64.0/18, or with another spec.networkPlugin, such as Calico"}, count: 2},
		// The form rule admits other spellings of IBM's name, and whether IBM takes plugin names regardless of case is
		// not verified: a spelling that differs only in case is checked like OVNKubernetes, on either distribution.
		{name: "OVN-Kubernetes spelled in lower case is checked too", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.cp.Spec.NetworkPlugin = "ovnkubernetes"
				o.infra.Status.Zones[1].IPv4CIDRBlock = "100.64.8.0/24"
			},
			want: []string{"subnet 100.64.8.0/24 (zone eu-de-2 of IBMCloudManagedCluster dev-iks) overlaps 100.64.0.0/16"}},
		{name: "OVN-Kubernetes in mixed case on Kubernetes is checked too", objs: createRequestIKS,
			mutate: func(o createRequestObjects) {
				o.cp.Spec.NetworkPlugin = "OvnKubernetes"
				o.infra.Status.Zones[0].IPv4CIDRBlock = "100.88.4.0/24"
			},
			want: []string{"subnet 100.88.4.0/24 (zone eu-de-1 of IBMCloudManagedCluster dev-iks) overlaps 100.88.0.0/16"}},
		// The subnet check is about the ranges OVN-Kubernetes uses, not about IBM's offer: it runs whatever the
		// distribution, so a Kubernetes cluster with OVNKubernetes is checked like an OpenShift one.
		{name: "OVN-Kubernetes on Kubernetes with a worker subnet in its masquerade range", objs: createRequestIKS,
			mutate: func(o createRequestObjects) {
				o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
				o.infra.Status.Zones[0].IPv4CIDRBlock = "169.254.64.0/24"
			},
			want: []string{"subnet 169.254.64.0/24 (zone eu-de-1 of IBMCloudManagedCluster dev-iks) overlaps 169.254.64.0/18"}},
		{name: "Calico with a worker subnet in the OVN join range is fine", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginCalico
				o.infra.Status.Zones[1].IPv4CIDRBlock = "100.64.8.0/24"
			}},
		{name: "every problem is listed", objs: createRequestROKS,
			mutate: func(o createRequestObjects) {
				o.mp.Spec.Replicas = ptr.To[int32](5)
				o.pool.Spec.Entitlement = "Other"
				o.cluster.Spec.ClusterNetwork.Services.CIDRBlocks = []string{"10.0.0.0/16"}
			},
			want: []string{"spec.replicas=5", `has spec.entitlement "Other"`, "services.cidrBlocks[0] \"10.0.0.0/16\" is outside the ranges"}, count: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			o := tc.objs()
			tc.mutate(o)
			req, err := o.build()
			if len(tc.want) == 0 {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(req.Name).NotTo(BeEmpty())
				return
			}
			var configErr *ConfigurationError
			g.Expect(errors.As(err, &configErr)).To(BeTrue(), "want a ConfigurationError, got %v", err)
			g.Expect(configErr.Problems).To(HaveLen(max(tc.count, 1)))
			for _, part := range tc.want {
				g.Expect(err.Error()).To(ContainSubstring(part))
			}
			g.Expect(req).To(Equal(kubernetesservice.CreateClusterRequest{}))
		})
	}
}

// TestBuildCreateClusterRequestSendsWhatIBMDecides proves that no guard checks the network plugin, the registry
// storage or the entitlement against the distribution or the version: which of them IBM offers where is IBM's to
// decide, so each is sent whenever it is set, for either distribution, and IBM's answer to the create is the first word
// on it (createRefusedMessage).
func TestBuildCreateClusterRequestSendsWhatIBMDecides(t *testing.T) {
	testCases := []struct {
		name   string
		objs   func() createRequestObjects
		mutate func(o *createRequestObjects)
		check  func(g Gomega, req kubernetesservice.CreateClusterRequest)
	}{
		{name: "an entitled initial pool on Kubernetes sends ocp_entitled", objs: createRequestIKS,
			mutate: func(o *createRequestObjects) { o.pool.Spec.Entitlement = infrav1.EntitlementOCPEntitled },
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.DefaultWorkerPoolEntitlement).To(Equal("ocp_entitled"))
			}},
		{name: "Calico on Kubernetes is sent", objs: createRequestIKS,
			mutate: func(o *createRequestObjects) { o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginCalico },
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.NetworkPlugin).To(Equal(kubernetesservice.NetworkPluginCalico))
			}},
		{name: "OVN-Kubernetes on Kubernetes with subnets outside its ranges is sent", objs: createRequestIKS,
			mutate: func(o *createRequestObjects) { o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes },
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.NetworkPlugin).To(Equal(kubernetesservice.NetworkPluginOVNKubernetes))
			}},
		{name: "OVN-Kubernetes on OpenShift 4.19 is sent", objs: createRequestROKS,
			mutate: func(o *createRequestObjects) {
				o.cp.Spec.Version = "4.19"
				o.cp.Spec.NetworkPlugin = controlplanev1.NetworkPluginOVNKubernetes
			},
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.KubeVersion).To(Equal("4.19_openshift"))
				g.Expect(req.NetworkPlugin).To(Equal(kubernetesservice.NetworkPluginOVNKubernetes))
			}},
		// The subnet check ignores the case of the name, the request does not: IBM gets the value as the user wrote it.
		{name: "OVN-Kubernetes in lower case with subnets outside its ranges is sent as it is", objs: createRequestROKS,
			mutate: func(o *createRequestObjects) { o.cp.Spec.NetworkPlugin = "ovnkubernetes" },
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.NetworkPlugin).To(Equal("ovnkubernetes"))
			}},
		{name: "a plugin IBM does not document today is sent as it is", objs: createRequestROKS,
			mutate: func(o *createRequestObjects) { o.cp.Spec.NetworkPlugin = "Flannel" },
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.NetworkPlugin).To(Equal("Flannel"))
			}},
		{name: "registry storage on Kubernetes sends the resolved CRN", objs: createRequestIKS,
			mutate: func(o *createRequestObjects) {
				o.cp.Spec.ImageRegistry = createRequestROKS().cp.Spec.ImageRegistry
				o.cosInstanceCRN = createRequestROKSCOSCRN
			},
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.COSInstanceCRN).To(Equal(createRequestROKSCOSCRN))
			}},
		{name: "OpenShift without registry storage sends no CRN and leaves the requirement to IBM", objs: createRequestROKS,
			mutate: func(o *createRequestObjects) {
				o.cp.Spec.ImageRegistry = controlplanev1.ImageRegistrySpec{}
				o.cosInstanceCRN = ""
			},
			check: func(g Gomega, req kubernetesservice.CreateClusterRequest) {
				g.Expect(req.COSInstanceCRN).To(BeEmpty())
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			o := tc.objs()
			tc.mutate(&o)
			req, err := o.build()
			g.Expect(err).NotTo(HaveOccurred())
			tc.check(g, req)
		})
	}
}

func TestBuildCreateClusterRequestInputs(t *testing.T) {
	testCases := []struct {
		name   string
		mutate func(o *createRequestObjects)
		want   string
	}{
		{name: "nil control plane", mutate: func(o *createRequestObjects) { o.cp = nil }, want: "needs the IBMCloudManagedControlPlane"},
		{name: "nil Cluster", mutate: func(o *createRequestObjects) { o.cluster = nil }, want: "needs the owning Cluster"},
		{name: "nil InfraCluster", mutate: func(o *createRequestObjects) { o.infra = nil }, want: "needs the Cluster's IBMCloudManagedCluster"},
		{name: "nil pool", mutate: func(o *createRequestObjects) { o.pool = nil }, want: "needs the initial IBMCloudManagedMachinePool"},
		{name: "nil MachinePool", mutate: func(o *createRequestObjects) { o.mp = nil }, want: "needs the MachinePool"},
		// The caller selects the pool marked spec.creation WithCluster (withClusterPools); an unmarked one is a caller
		// bug, whatever its name, so a pool named default without the marker is refused too.
		{name: "a pool without spec.creation is not the initial pool", mutate: func(o *createRequestObjects) { o.pool.Spec.Creation = "" },
			want: `needs the IBMCloudManagedMachinePool marked spec.creation: WithCluster; dev-iks-default has spec.creation ""`},
		{name: "an AfterCluster pool is not the initial pool",
			mutate: func(o *createRequestObjects) { o.pool.Spec.Creation = infrav1.PoolCreationAfterCluster },
			want:   `dev-iks-default has spec.creation "AfterCluster"`},
		{name: "VPC not resolved yet", mutate: func(o *createRequestObjects) { o.infra.Status.VPC = infrav1.ResolvedResource{} },
			want: "has not resolved its VPC"},
		{name: "zone declared but not resolved yet", mutate: func(o *createRequestObjects) { o.infra.Status.Zones = o.infra.Status.Zones[:1] },
			want: "has not resolved the subnet of zone(s) eu-de-2, eu-de-3 yet"},
		// IBM applies cluster security groups only at creation: a create without them would leave the workers without
		// them for good, so the create waits for the InfraCluster.
		{name: "security groups not resolved yet", mutate: func(o *createRequestObjects) {
			o.infra.Spec.SecurityGroups = []infrav1.ResourceIdentifier{{Name: "allow-registry"}, {Name: "allow-ntp"}}
			o.infra.Status.SecurityGroups = []infrav1.ResolvedResource{{ID: "r010-sg-1", Name: "allow-registry"}}
		}, want: "IBMCloudManagedCluster dev-iks has resolved 1 of the 2 security groups of spec.securityGroups (status.securityGroups)"},
		{name: "a resolved security group without an ID", mutate: func(o *createRequestObjects) {
			o.infra.Spec.SecurityGroups = []infrav1.ResourceIdentifier{{Name: "allow-registry"}}
			o.infra.Status.SecurityGroups = []infrav1.ResolvedResource{{Name: "allow-registry"}}
		}, want: "has no ID for status.securityGroups[0] yet"},
		// The scope resolves the registry instance before it builds the request (resolveCOSInstance) exactly when
		// spec.imageRegistry is set, whatever the distribution, and passes its CRN; a CRN that does not fit the spec is the
		// caller's bug, never sent.
		{name: "spec.imageRegistry without a resolved COS instance", mutate: func(o *createRequestObjects) {
			*o = createRequestROKS()
			o.cosInstanceCRN = ""
		}, want: "needs the CRN that spec.imageRegistry.cos of IBMCloudManagedControlPlane dev-iks resolved to; got none"},
		{name: "a resolved COS instance without spec.imageRegistry", mutate: func(o *createRequestObjects) { o.cosInstanceCRN = createRequestROKSCOSCRN },
			want: "got the COS instance CRN " + createRequestROKSCOSCRN + " for IBMCloudManagedControlPlane dev-iks, which sets no spec.imageRegistry"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			o := createRequestIKS()
			tc.mutate(&o)
			_, err := o.build()
			g.Expect(err).To(MatchError(ContainSubstring(tc.want)))
			var configErr *ConfigurationError
			g.Expect(errors.As(err, &configErr)).To(BeFalse(), "a missing input or a pending InfraCluster is not the user's to fix")
		})
	}
}

func TestWithClusterPools(t *testing.T) {
	pool := func(name string, creation infrav1.PoolCreation) infrav1.IBMCloudManagedMachinePool {
		return infrav1.IBMCloudManagedMachinePool{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       infrav1.IBMCloudManagedMachinePoolSpec{PoolName: name, Creation: creation},
		}
	}
	deleting := func(p infrav1.IBMCloudManagedMachinePool) infrav1.IBMCloudManagedMachinePool {
		p.DeletionTimestamp = ptr.To(metav1.Now())
		p.Finalizers = []string{infrav1.IBMCloudManagedMachinePoolFinalizer}
		return p
	}
	withCluster, afterCluster := infrav1.PoolCreationWithCluster, infrav1.PoolCreationAfterCluster
	testCases := []struct {
		name  string
		pools []infrav1.IBMCloudManagedMachinePool
		want  []string
	}{
		{name: "no pools", pools: nil},
		{name: "an omitted marker means AfterCluster", pools: []infrav1.IBMCloudManagedMachinePool{pool("default", "")}},
		{name: "AfterCluster pools are not selected", pools: []infrav1.IBMCloudManagedMachinePool{pool("a", afterCluster), pool("b", afterCluster)}},
		{name: "the one WithCluster pool, whatever its name",
			pools: []infrav1.IBMCloudManagedMachinePool{pool("default", afterCluster), pool("system", withCluster), pool("gpu", "")},
			want:  []string{"system"}},
		{name: "every WithCluster pool, in list order, so the caller can name them",
			pools: []infrav1.IBMCloudManagedMachinePool{pool("z", withCluster), pool("b", afterCluster), pool("a", withCluster)},
			want:  []string{"z", "a"}},
		{name: "a deleting WithCluster pool is not selected",
			pools: []infrav1.IBMCloudManagedMachinePool{deleting(pool("old", withCluster)), pool("new", withCluster)},
			want:  []string{"new"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			selected := withClusterPools(tc.pools)
			names := make([]string, 0, len(selected))
			for _, p := range selected {
				names = append(names, p.Name)
			}
			g.Expect(names).To(Equal(append([]string{}, tc.want...)))
		})
	}
	t.Run("the result points into the list", func(t *testing.T) {
		g := NewWithT(t)
		pools := []infrav1.IBMCloudManagedMachinePool{pool("system", withCluster)}
		g.Expect(withClusterPools(pools)[0]).To(BeIdenticalTo(&pools[0]))
	})
}

// TestIsOVNKubernetes locks how the subnet checks recognise OVN-Kubernetes: IBM's name in any case, because the form
// rule of spec.networkPlugin admits other spellings and a spelling IBM accepted must not skip the checks; nothing else.
func TestIsOVNKubernetes(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "OVNKubernetes", want: true},
		{name: "ovnkubernetes", want: true},
		{name: "OVNKUBERNETES", want: true},
		{name: "OvnKubernetes", want: true},
		{name: "Calico"},
		{name: ""},
		{name: "OVN-Kubernetes"},
		{name: "OVNKubernetes2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(isOVNKubernetes(tc.name)).To(Equal(tc.want))
		})
	}
}

func TestConfigurationError(t *testing.T) {
	g := NewWithT(t)
	err := &ConfigurationError{Problems: []string{"first", "second"}}
	g.Expect(err.Error()).To(Equal("first; second"))
	g.Expect(strings.Count(err.Error(), ";")).To(Equal(1))
}

// TestCreateOnlySettingsAssumptions pins the IBM facts the create request's new keys rest on: the protection is
// disabled at create only for Disabled, and four security groups fit next to IBM's own kube-<clusterID> group. Which
// distribution and version accept a network plugin is IBM's offer, so no minimum version is pinned for one.
func TestCreateOnlySettingsAssumptions(t *testing.T) {
	g := NewWithT(t)
	g.Expect(DisableOutboundTrafficProtectionAtCreate("")).To(BeFalse(), "omitted keeps IBM's default, protection on")
	g.Expect(DisableOutboundTrafficProtectionAtCreate(controlplanev1.OutboundTrafficProtectionEnabled)).To(BeFalse())
	g.Expect(DisableOutboundTrafficProtectionAtCreate(controlplanev1.OutboundTrafficProtectionDisabled)).To(BeTrue())
	g.Expect(ClusterSecurityGroupLimit).To(Equal(4))
	g.Expect(ClusterSecurityGroupLimit).To(Equal(kubernetesservice.MaxClusterSecurityGroups))
}

// TestBuildCreateClusterRequestSecurityGroupLimit checks the guard behind the CRD's limit: more security groups than IBM
// applies is the user's to fix (a ConfigurationError), not something to wait for.
func TestBuildCreateClusterRequestSecurityGroupLimit(t *testing.T) {
	g := NewWithT(t)
	o := createRequestIKS()
	for i := range ClusterSecurityGroupLimit + 1 {
		name := fmt.Sprintf("sg-%d", i)
		o.infra.Spec.SecurityGroups = append(o.infra.Spec.SecurityGroups, infrav1.ResourceIdentifier{Name: name})
		o.infra.Status.SecurityGroups = append(o.infra.Status.SecurityGroups, infrav1.ResolvedResource{ID: "r010-" + name, Name: name})
	}
	_, err := o.build()
	var configErr *ConfigurationError
	g.Expect(errors.As(err, &configErr)).To(BeTrue(), "want a ConfigurationError, got %v", err)
	g.Expect(err.Error()).To(ContainSubstring("IBMCloudManagedCluster dev-iks lists 5 security groups in spec.securityGroups; " +
		"IBM applies at most 4 besides its own kube-<clusterID> group"))
}
