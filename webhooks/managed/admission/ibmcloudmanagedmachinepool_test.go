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
	"testing"

	. "github.com/onsi/gomega"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
)

// TestIBMCloudManagedMachinePoolValidator covers the pool validator with the gate on: every operation is allowed (the
// gate-off create rejection is in TestGateOff).
func TestIBMCloudManagedMachinePoolValidator(t *testing.T) {
	g := NewWithT(t)
	validator := &IBMCloudManagedMachinePool{ManagedKubernetesEnabled: true}
	pool := newMachinePool(unitNamespace, "dev-pool", "dev")

	warnings, err := validator.ValidateCreate(context.Background(), pool)
	expectAllowed(g, warnings, err)
	warnings, err = validator.ValidateUpdate(context.Background(), pool, pool.DeepCopy())
	expectAllowed(g, warnings, err)
	warnings, err = validator.ValidateDelete(context.Background(), pool)
	expectAllowed(g, warnings, err)
}

// TestIBMCloudManagedMachinePoolWebhook checks through the API server that a pool is created with the gate on and that its
// deletion is never rejected, even while its Cluster lives and the control plane owns an IBM cluster.
func TestIBMCloudManagedMachinePoolWebhook(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-webhook")

	t.Run("pool delete never rejected", func(t *testing.T) {
		g := NewWithT(t)
		clusterName := "pool-owner"
		createCluster(t, namespace, clusterName, false)
		cp := newControlPlane(namespace, clusterName)
		withEndpoint(cp)
		createControlPlane(g, cp, nil)
		pool := newMachinePool(namespace, clusterName+"-default", clusterName)

		g.Expect(testEnv.Create(ctx, pool)).To(Succeed())
		g.Expect(testEnv.Delete(ctx, pool)).To(Succeed())
	})
}

// TestIBMCloudManagedMachinePoolWebhookUpdate re-tests the field rules of IBMCloudManagedMachinePool through the API server with
// the webhook registered (the CEL tests of api/managed/v1alpha1 test CEL without webhooks). ValidateUpdate allows
// every update, so each rejection must come from CEL, and the allowed row proves the webhook does not block what CEL
// accepts.
func TestIBMCloudManagedMachinePoolWebhookUpdate(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-webhook-update")

	testCases := []struct {
		name    string
		mutate  func(pool *infrav1.IBMCloudManagedMachinePool)
		wantErr string
	}{
		{
			name:   "label update allowed",
			mutate: func(pool *infrav1.IBMCloudManagedMachinePool) { pool.Labels["example.com/touched"] = "true" },
		},
		{
			name:    "CEL rejects a flavor change",
			mutate:  func(pool *infrav1.IBMCloudManagedMachinePool) { pool.Spec.Flavor = "bx2.8x32" },
			wantErr: "flavor is immutable; create a new pool",
		},
		{
			name:    "CEL rejects a poolName change",
			mutate:  func(pool *infrav1.IBMCloudManagedMachinePool) { pool.Spec.PoolName = "renamed" },
			wantErr: "poolName is immutable",
		},
		{
			name: "CEL rejects a zone change",
			mutate: func(pool *infrav1.IBMCloudManagedMachinePool) {
				pool.Spec.Zones = append(pool.Spec.Zones, infrav1.WorkerPoolZone{Name: "us-south-2"})
			},
			wantErr: "zones are immutable in v1alpha1",
		},
	}
	for i, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			pool := newMachinePool(namespace, fmt.Sprintf("update-%d", i), "pool-update")
			g.Expect(testEnv.Create(ctx, pool)).To(Succeed())

			tc.mutate(pool)
			err := testEnv.Update(ctx, pool)

			if tc.wantErr == "" {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			expectRejectedByCEL(g, err, tc.wantErr)
		})
	}
}

// rhelOperatingSystemWarning is the admission warning for spec.operatingSystem RHEL_9_64, written out so that a change
// of the webhook's text shows in the tests.
const rhelOperatingSystemWarning = "spec.operatingSystem RHEL_9_64: IBM deprecated RHEL worker nodes on Red Hat OpenShift " +
	"on IBM Cloud VPC clusters; OpenShift 4.22 is the last version that supports them, and RHCOS is IBM's default since " +
	"4.18. Omit spec.operatingSystem or set RHCOS for a new pool; IBM's way from RHEL to RHCOS is a new pool"

// TestIBMCloudManagedMachinePoolOperatingSystemWarnings checks the admission warning for a RHEL spec.operatingSystem: on
// create and on a change to it, never for another value or an unchanged one, and never a rejection.
func TestIBMCloudManagedMachinePoolOperatingSystemWarnings(t *testing.T) {
	validator := &IBMCloudManagedMachinePool{ManagedKubernetesEnabled: true}
	withOS := func(operatingSystem string) *infrav1.IBMCloudManagedMachinePool {
		pool := newMachinePool(unitNamespace, "os-pool", "dev")
		pool.Spec.OperatingSystem = operatingSystem
		return pool
	}
	rhelWarning := rhelOperatingSystemWarning

	t.Run("create", func(t *testing.T) {
		for _, tc := range []struct {
			operatingSystem string
			want            []string
		}{
			{operatingSystem: "", want: nil},
			{operatingSystem: "UBUNTU_24_64", want: nil},
			{operatingSystem: "RHCOS", want: nil},
			{operatingSystem: "RHEL_9_64", want: []string{rhelWarning}},
		} {
			g := NewWithT(t)
			warnings, err := validator.ValidateCreate(context.Background(), withOS(tc.operatingSystem))
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect([]string(warnings)).To(Equal(tc.want), "operatingSystem %q", tc.operatingSystem)
		}
	})
	t.Run("update", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			old, new string
			want     []string
		}{
			{name: "a change to RHEL warns", old: "RHCOS", new: "RHEL_9_64", want: []string{rhelWarning}},
			{name: "adding RHEL warns", old: "", new: "RHEL_9_64", want: []string{rhelWarning}},
			{name: "an unchanged RHEL stays quiet", old: "RHEL_9_64", new: "RHEL_9_64"},
			{name: "a change away from RHEL stays quiet", old: "RHEL_9_64", new: "RHCOS"},
			{name: "removing it stays quiet", old: "RHEL_9_64", new: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g := NewWithT(t)
				warnings, err := validator.ValidateUpdate(context.Background(), withOS(tc.old), withOS(tc.new))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect([]string(warnings)).To(Equal(tc.want))
			})
		}
	})
}

// TestIBMCloudManagedMachinePoolOperatingSystemWebhook checks through the API server that spec.operatingSystem is
// mutable, that a RHEL value is admitted and its warning reaches the client (so the webhook registration passes the
// validator's warnings on), that an unrelated update of a RHEL pool and the removal of the value warn no more, and that
// a value of another form is rejected by the schema.
func TestIBMCloudManagedMachinePoolOperatingSystemWebhook(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-webhook-os")
	g := NewWithT(t)
	c, recorder := newWarningClient(g)
	pool := newMachinePool(namespace, "os-pool", "pool-os")
	pool.Spec.OperatingSystem = "UBUNTU_24_64"
	g.Expect(c.Create(ctx, pool)).To(Succeed())
	g.Expect(recorder.warnings).To(BeEmpty(), "no warning for an Ubuntu value")

	pool.Spec.OperatingSystem = "RHEL_9_64"
	g.Expect(c.Update(ctx, pool)).To(Succeed(), "mutable; a RHEL value only warns")
	g.Expect(recorder.warnings).To(Equal([]string{rhelOperatingSystemWarning}), "the RHEL warning reaches the client")

	recorder.warnings = nil
	if pool.Labels == nil {
		pool.Labels = map[string]string{}
	}
	pool.Labels["example.com/unrelated"] = "update"
	g.Expect(c.Update(ctx, pool)).To(Succeed())
	g.Expect(recorder.warnings).To(BeEmpty(), "an unrelated update of a RHEL pool stays quiet")

	pool.Spec.OperatingSystem = ""
	g.Expect(c.Update(ctx, pool)).To(Succeed(), "removable")
	g.Expect(recorder.warnings).To(BeEmpty(), "removing the value stays quiet")
	pool.Spec.OperatingSystem = "ubuntu_24_64"
	err := c.Update(ctx, pool)
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("spec.operatingSystem"))
}
