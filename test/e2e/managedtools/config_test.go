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
	"os"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/yaml"

	. "github.com/onsi/gomega"
)

// managedE2EConfig is the part of test/e2e/config/ibmcloud-e2e-managed.yaml these tests read.
type managedE2EConfig struct {
	Variables map[string]string   `json:"variables"`
	Intervals map[string][]string `json:"intervals"`
	Providers []struct {
		Name     string `json:"name"`
		Type     string `json:"type"`
		Versions []struct {
			Name string `json:"name"`
		} `json:"versions"`
	} `json:"providers"`
}

// minimumClusterAPIVersion is the oldest Cluster API release the managed controllers support: v1.14.0 ignores the
// ClusterCache's cluster filter that keeps CAPIBM from connecting to clusters it does not manage (see
// internal/controllers/managed/clustercache.go and the book's versions page).
const minimumClusterAPIVersion = "v1.14.1"

// TestManagedE2EInstallsASupportedClusterAPI guards the Cluster API providers the managed lanes install: every
// cluster-api and kubeadm version must be a supported release, and all of them the same release, because clusterctl
// move refuses a target whose providers are older than the source's, so a mixed set breaks the move spec, and an
// unsupported core provider would test a combination the book tells users not to run.
func TestManagedE2EInstallsASupportedClusterAPI(t *testing.T) {
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	minimum := version.MustParseSemantic(minimumClusterAPIVersion)
	seen := map[string]bool{}
	for _, p := range cfg.Providers {
		if p.Name != "cluster-api" && p.Name != "kubeadm" {
			continue
		}
		g.Expect(p.Versions).NotTo(BeEmpty(), "provider %s (%s) lists no version", p.Name, p.Type)
		for _, v := range p.Versions {
			parsed, err := version.ParseSemantic(v.Name)
			g.Expect(err).NotTo(HaveOccurred(), "provider %s (%s) version %q", p.Name, p.Type, v.Name)
			g.Expect(parsed.AtLeast(minimum)).To(BeTrue(),
				"provider %s (%s) is %s; the managed controllers need Cluster API %s or newer", p.Name, p.Type, v.Name,
				minimumClusterAPIVersion)
			seen[v.Name] = true
		}
	}
	g.Expect(seen).To(HaveLen(1), "the cluster-api and kubeadm providers must use one release, got %v", seen)
}

// TestManagedE2EDeletesPersistentStorage guards the variable that the managed flavor templates read into the control
// plane's spec.deletion.persistentStorage: the lanes must delete their clusters with Delete, so that their DELETEs ask
// IBM to delete the persistent storage too. The configuration sets a fixed value, not a ${...:-default} form, because
// no run has a reason to keep the volumes; an environment variable of that name still wins in the lanes, which then
// stop before they create anything (ValidateLanePersistentStorage in validateVariables).
func TestManagedE2EDeletesPersistentStorage(t *testing.T) {
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	value, ok := cfg.Variables[PersistentStorageVariable]
	g.Expect(ok).To(BeTrue(), "the managed e2e config must set %s", PersistentStorageVariable)
	g.Expect(ValidateLanePersistentStorage(value)).To(Succeed())
}

// loadManagedE2EConfig reads the managed e2e configuration that the managed lanes run with.
func loadManagedE2EConfig(t *testing.T) managedE2EConfig {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "config", "ibmcloud-e2e-managed.yaml"))
	if err != nil {
		t.Fatalf("reading the managed e2e config: %v", err)
	}
	var cfg managedE2EConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("parsing the managed e2e config: %v", err)
	}
	return cfg
}

// timeout returns the timeout of the interval the e2e framework resolves for spec and key: "<spec>/<key>" when the
// configuration has it, otherwise "default/<key>" (the lookup of clusterctl.E2EConfig.GetIntervals).
func (c managedE2EConfig) timeout(t *testing.T, spec, key string) time.Duration {
	t.Helper()
	interval, ok := c.Intervals[spec+"/"+key]
	if !ok {
		interval, ok = c.Intervals["default/"+key]
	}
	if !ok || len(interval) == 0 {
		t.Fatalf("the managed e2e config has neither %s/%s nor default/%s", spec, key, key)
	}
	d, err := time.ParseDuration(interval[0])
	if err != nil {
		t.Fatalf("interval %s/%s has an invalid timeout %q: %v", spec, key, interval[0], err)
	}
	return d
}

// TestManagedClusterWaitCoversIBMProvisioning guards the interval that ApplyClusterTemplateAndWait uses to wait for the
// Cluster's Provisioned phase. A managed Cluster reaches that phase only after IBM has created the cluster, which takes
// about as long as the control plane wait allows, so falling back to the short default cluster wait fails every lane
// while IBM is still provisioning.
func TestManagedClusterWaitCoversIBMProvisioning(t *testing.T) {
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	for _, spec := range []string{"managed-iks", "managed-roks"} {
		cluster := cfg.timeout(t, spec, "wait-cluster")
		controlPlane := cfg.timeout(t, spec, "wait-control-plane")
		g.Expect(cluster).To(BeNumerically(">=", controlPlane),
			"%s/wait-cluster (%s) must be at least %s/wait-control-plane (%s): the Cluster is Provisioned only once IBM has created the cluster",
			spec, cluster, spec, controlPlane)
	}
}

// TestIKSWorkerRolloutWaitCoversEveryReplacement guards the interval that the IKS lane's worker rollouts wait with. Every
// zone keeps a second worker during each drain. The worker follow of the control plane upgrade (the initial pool, scaled
// down to 1 per zone, scaledDownReplicas in managed_test.go, under the Automatic policy) and the rollout.after recycle
// with a blocked drain (the added pool, extraPoolReplicas, which the Manual policy kept on the old minor) run the
// default strategy on 3 workers, 1 per zone: one surge cycle, about 4.5 minutes for IBM's growth, the drain, about 1
// minute for IBM's removal and two 3-minute settle waits, 15 minutes with room. The rollout steps recycle the initial
// pool of 2 workers per zone (iksWorkerMachineCount, 6 workers): with the default strategy in two surge cycles, and in
// place (maxSurge 0, maxUnavailable 1) one worker at a time, about 8 to 10 minutes each (the arithmetic is in the e2e
// config). Each cycle and each replacement gets twice its upper estimate; the longest rollout, the in-place recycle of
// the 6 workers, sets the wait, and a shorter wait would fail a rollout that is merely slow.
func TestIKSWorkerRolloutWaitCoversEveryReplacement(t *testing.T) {
	const (
		// inPlaceReplacements is the number of workers the in-place recycle replaces one at a time: 3 zones x 2 workers.
		inPlaceReplacements = 6
		// replacementBudget is the share of the wait each in-place replacement gets: twice the upper estimate of 10.
		replacementBudget = 20 * time.Minute
		// surgeCycles is the number of cycles of the longest surge rollout: two, with maxSurge 1 per zone and 2 due
		// workers per zone; cycleBudget is twice the upper estimate of a cycle, 15 minutes.
		surgeCycles = 2
		cycleBudget = 30 * time.Minute
	)
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	rollout := cfg.timeout(t, "managed-iks", "wait-worker-rollout")
	need := max(inPlaceReplacements*replacementBudget, surgeCycles*cycleBudget)
	g.Expect(rollout).To(BeNumerically(">=", need),
		"managed-iks/wait-worker-rollout (%s) must cover the longest worker rollout of the lane (%s): %d in-place "+
			"replacements of %s each, or %d surge cycles of %s each", rollout, need, inPlaceReplacements, replacementBudget,
		surgeCycles, cycleBudget)
}

// TestCARotationWaitCoversTheRotation guards the interval with which the opt-in CA rotation lane waits for each step
// of the rotation it asks CAPIBM for (managed_carotation_test.go). The lane waits for each step apart: IBM's create
// step, the replacement of the Automatic pool's workers, the owner's spec.rollout.after replacing the Manual pool's
// worker until CAPIBM asks IBM to rotate, and IBM's rotate step. IBM's steps took up to 50 and 45 minutes when observed
// (IKS 1.36 and ROKS 4.22, 2026-11-26), and CAPIBM looks at a rotation that waits for the pools every 5 minutes, at
// most twice in a row. The pools run the default strategy in the lane's one zone: the Automatic pool's 2 workers take
// two surge cycles (maxSurge 1 per zone), the Manual pool's one worker one cycle; each cycle gets twice its upper
// estimate of 15 minutes, as for wait-worker-rollout. So the interval must cover the longest of those waits with the
// polls; the sum of them (a whole rotation, about 3 hours at worst) would leave the lane's 4 h no time for the create
// and the deletion of its cluster, and no single wait spans it.
func TestCARotationWaitCoversTheRotation(t *testing.T) {
	const (
		// observedCreateStep and observedRotateStep are the longest IBM CA steps observed.
		observedCreateStep = 50 * time.Minute
		observedRotateStep = 45 * time.Minute
		// automaticCycles and manualCycles are the surge cycles of the lane's pools: the initial pool's 2 workers in one
		// zone, and the added pool's 1; cycleBudget is twice the upper estimate of a cycle.
		automaticCycles = 2
		manualCycles    = 1
		cycleBudget     = 30 * time.Minute
		// steadyPolls is the time the control plane may take to notice that the pools are done, and IBM's next step.
		steadyPolls = 2 * 5 * time.Minute
	)
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	wait := cfg.timeout(t, "managed-iks-ca", "wait-ca-rotation")
	need := max(observedCreateStep, automaticCycles*cycleBudget, manualCycles*cycleBudget, observedRotateStep) + steadyPolls
	g.Expect(wait).To(BeNumerically(">=", need), "managed-iks-ca/wait-ca-rotation (%s) must cover the longest wait of a "+
		"CA rotation (%s)", wait, need)
	g.Expect(wait).To(BeNumerically("<", 4*time.Hour-time.Hour), "the CA rotation lane's 4 h must still hold the create and "+
		"the deletion of its cluster")
}

// TestRegistryClusterGoneWaitCoversROKSDeletion guards the interval with which the ROKS lane's registry bucket check
// waits for IBM to answer 404 for the run's clusters. In the case the IBM backstop exists for, CAPIBM never deleted
// the cluster and the backstop sends the DELETE just before that wait, so the wait must cover a whole ROKS deletion
// (measured at 18 minutes) with room for a slower IBM; a shorter wait fails the check before it looks at the run's
// registry bucket, which IBM deletes only with the cluster. It is its own interval, not the delete step's
// wait-ibm-404, so that tuning one never changes the other.
func TestRegistryClusterGoneWaitCoversROKSDeletion(t *testing.T) {
	const (
		// measuredROKSDeletion is how long IBM took to delete a ROKS cluster when measured.
		measuredROKSDeletion = 18 * time.Minute
		// minimumWait is half again the measured deletion.
		minimumWait = measuredROKSDeletion + measuredROKSDeletion/2
	)
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	wait := cfg.timeout(t, "managed-roks", "wait-registry-cluster-gone")
	g.Expect(wait).To(BeNumerically(">=", minimumWait),
		"managed-roks/wait-registry-cluster-gone (%s) must be at least %s: the backstop's DELETE may start just before "+
			"it, and a ROKS deletion took %s when measured", wait, minimumWait, measuredROKSDeletion)
}

// TestManagedE2ECreatesWithoutOutboundTrafficProtection guards the variable that the managed flavor templates read into
// the control plane's spec.outboundTrafficProtection: the lanes create their clusters Disabled, so that their workers
// pull public images (the PodDisruptionBudget probe) through the public gateways of their subnets, through CAPIBM and
// without any change outside it. A fixed value, like DELETION_PERSISTENT_STORAGE; an environment variable of that name
// still wins in the lanes, which then stop before they create anything (ValidateLaneOutboundTrafficProtection in
// validateVariables).
func TestManagedE2ECreatesWithoutOutboundTrafficProtection(t *testing.T) {
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	value, ok := cfg.Variables[OutboundTrafficProtectionVariable]
	g.Expect(ok).To(BeTrue(), "the managed e2e config must set %s", OutboundTrafficProtectionVariable)
	g.Expect(ValidateLaneOutboundTrafficProtection(value)).To(Succeed())
	g.Expect(cfg.Intervals).To(HaveKey("managed-roks/wait-outbound-traffic-protection"),
		"the ROKS lane's change of the protection needs its own wait")
}

// TestManagedE2EDefaultsRunTheWholeLanes guards the defaults that CI runs with: no part of the IKS lane (the whole
// lanes run as one Ordered container each), the janitor on and the account-wide leftover check. Each switch must be an
// environment override with that default, "${NAME:-default}", so that a local run can opt in and CI, which sets none
// of them, keeps today's lanes.
func TestManagedE2EDefaultsRunTheWholeLanes(t *testing.T) {
	g := NewWithT(t)
	cfg := loadManagedE2EConfig(t)
	defaults := map[string]string{LanePartVariable: "", JanitorVariable: "true", LeftoverScopeVariable: "account"}
	for name, want := range defaults {
		value, ok := cfg.Variables[name]
		g.Expect(ok).To(BeTrue(), "the managed e2e config must define %s", name)
		g.Expect(value).To(Equal("${"+name+":-"+want+"}"), "%s must default to %q and come from the environment", name, want)
	}
	part, err := ParseLanePart(defaults[LanePartVariable])
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(part).To(BeNil(), "the default runs the whole lanes")
	janitor, err := ParseJanitorSwitch(defaults[JanitorVariable])
	g.Expect(err).NotTo(HaveOccurred())
	scope, err := ParseLeftoverScope(defaults[LeftoverScopeVariable])
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ValidateLanePartSharing(IKSLaneParts()[0], janitor, scope)).NotTo(Succeed(),
		"a part must not run with CI's defaults, which hold the account for one run")
}
