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
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// mustMinor parses a minor for a test and fails it when the minor does not parse.
func mustMinor(t *testing.T, s string) ibmversion.Minor {
	t.Helper()
	m, err := ibmversion.ParseMinor(s)
	if err != nil {
		t.Fatalf("parsing minor %q: %v", s, err)
	}
	return m
}

// versioned returns w with kubeVersion actual and target set.
func versioned(w kubernetesservice.Worker, actual, target string) kubernetesservice.Worker {
	w.KubeVersionActual, w.KubeVersionTarget = actual, target
	return w
}

func TestUpdateAvailability(t *testing.T) {
	iks := loadWorkers(t, "iks-getWorkers-normal.json")[0]
	roks := loadWorkers(t, "roks-getWorkers-normal.json")[0]
	provisioning := loadWorkers(t, "iks-getWorkers-deploying.json")[0]
	k8s136, ocp421 := mustMinor(t, "1.36"), mustMinor(t, "4.21")
	testCases := []struct {
		name         string
		worker       kubernetesservice.Worker
		controlPlane ibmversion.Minor
		want         WorkerUpdateClass
	}{
		{name: "IKS live capture on the control plane minor, target equals actual", worker: iks, controlPlane: k8s136, want: WorkerUpdateUpToDate},
		{name: "ROKS live capture ahead of the control plane fix pack, same minor", worker: roks, controlPlane: ocp421, want: WorkerUpdateUpToDate},
		{name: "minor behind the control plane", worker: versioned(iks, "1.35.9_1530", "1.35.9_1530"), controlPlane: k8s136, want: WorkerUpdateMinorBehind},
		{name: "two minors behind", worker: versioned(iks, "1.34.2_1520", "1.34.2_1520"), controlPlane: k8s136, want: WorkerUpdateMinorBehind},
		{name: "ROKS minor behind", worker: versioned(roks, "4.20.9_1530_openshift", "4.20.9_1530_openshift"), controlPlane: ocp421, want: WorkerUpdateMinorBehind},
		{
			name:   "minor behind wins over a newer fix pack of its own minor",
			worker: versioned(iks, "1.35.9_1530", "1.35.9_1535"), controlPlane: k8s136, want: WorkerUpdateMinorBehind,
		},
		{name: "newer fix pack of the control plane minor", worker: versioned(iks, "1.36.5_1540", "1.36.5_1545"), controlPlane: k8s136, want: WorkerUpdatePatchAvailable},
		{name: "ROKS newer fix pack", worker: versioned(roks, "4.21.40_1540_openshift", "4.21.41_1545_openshift"), controlPlane: ocp421, want: WorkerUpdatePatchAvailable},
		{name: "worker ahead of the control plane minor is not behind", worker: versioned(iks, "1.37.1_1550", "1.37.1_1550"), controlPlane: k8s136, want: WorkerUpdateUpToDate},
		{name: "unknown control plane minor: nothing is behind", worker: versioned(iks, "1.35.9_1530", "1.35.9_1530"), controlPlane: ibmversion.Minor{}, want: WorkerUpdateUpToDate},
		{name: "unknown control plane minor: a fix pack is still available", worker: versioned(iks, "1.36.5_1540", "1.36.5_1545"), controlPlane: ibmversion.Minor{}, want: WorkerUpdatePatchAvailable},
		{name: "provisioning live capture without an actual version", worker: provisioning, controlPlane: k8s136, want: WorkerUpdateUpToDate},
		{name: "unparseable actual version", worker: versioned(iks, "v1.35.9+IKS", "1.36.5_1540"), controlPlane: k8s136, want: WorkerUpdateUpToDate},
		{
			name: "deleted worker has nothing to update",
			worker: func() kubernetesservice.Worker {
				w := versioned(iks, "1.35.9_1530", "1.35.9_1530")
				w.ActualState = WorkerStateDeleted
				return w
			}(),
			controlPlane: k8s136, want: WorkerUpdateUpToDate,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(UpdateAvailability(tc.worker, tc.controlPlane)).To(Equal(tc.want))
		})
	}
}

// summaryWorker returns a deployed worker of pool with the given versions.
func summaryWorker(id, pool, actual, target string) kubernetesservice.Worker {
	return kubernetesservice.Worker{ID: id, PoolID: pool, Zone: "eu-de-1", ActualState: WorkerStateDeployed,
		HealthState: "normal", KubeVersionActual: actual, KubeVersionTarget: target}
}

func TestSummarizeWorkerVersions(t *testing.T) {
	k8s136 := mustMinor(t, "1.36")
	testCases := []struct {
		name         string
		workers      func() []kubernetesservice.Worker
		poolID       string
		controlPlane ibmversion.Minor
		want         WorkerVersionSummary
	}{
		{
			name:         "IKS live capture",
			workers:      func() []kubernetesservice.Worker { return loadWorkers(t, "iks-getWorkers-normal.json") },
			poolID:       "iksclusterid00000001-00000a1",
			controlPlane: k8s136,
			want: WorkerVersionSummary{
				WorkerVersions:      []infrav1.WorkerVersionCount{{Version: "1.36.5_1540", Count: 1}},
				TargetWorkerVersion: "1.36.5_1540",
			},
		},
		{
			name:         "ROKS live capture",
			workers:      func() []kubernetesservice.Worker { return loadWorkers(t, "roks-getWorkers-normal.json") },
			poolID:       "roksclusterid0000002-00000b2",
			controlPlane: mustMinor(t, "4.21"),
			want: WorkerVersionSummary{
				WorkerVersions:      []infrav1.WorkerVersionCount{{Version: "4.21.40_1540_openshift", Count: 2}},
				TargetWorkerVersion: "4.21.40_1540_openshift",
			},
		},
		{
			name: "mixed versions are counted per version, sorted, with the newest target",
			workers: func() []kubernetesservice.Worker {
				return []kubernetesservice.Worker{
					summaryWorker("w1", "p1", "1.36.5_1540", "1.36.5_1545"),
					summaryWorker("w2", "p1", "1.36.10_1530", "1.36.10_1530"),
					summaryWorker("w3", "p1", "1.35.9_1530", "1.35.9_1530"),
					summaryWorker("w4", "p1", "1.36.5_1540", "1.36.5_1545"),
					summaryWorker("w5", "p1", "1.36.5_1545", "1.36.5_1545"),
					summaryWorker("w6", "p2", "1.30.1_1000", "1.36.11_1600"),
				}
			},
			poolID:       "p1",
			controlPlane: k8s136,
			want: WorkerVersionSummary{
				WorkerVersions: []infrav1.WorkerVersionCount{
					{Version: "1.35.9_1530", Count: 1}, {Version: "1.36.5_1540", Count: 2}, {Version: "1.36.5_1545", Count: 1},
					{Version: "1.36.10_1530", Count: 1},
				},
				TargetWorkerVersion:        "1.36.10_1530",
				WorkersWithUpdateAvailable: 3,
			},
		},
		{
			name: "deleted workers, provisioning workers and unparseable versions are not counted",
			workers: func() []kubernetesservice.Worker {
				deleted := summaryWorker("w1", "p1", "1.35.9_1530", "1.35.9_1530")
				deleted.ActualState = WorkerStateDeleted
				provisioning := summaryWorker("w2", "p1", "", "")
				provisioning.ActualState = "provisioning"
				return []kubernetesservice.Worker{deleted, provisioning, summaryWorker("w3", "p1", "garbage", "also garbage")}
			},
			poolID:       "p1",
			controlPlane: k8s136,
			want:         WorkerVersionSummary{},
		},
		{
			name:         "no worker: zero, published as 0 by the caller",
			workers:      func() []kubernetesservice.Worker { return nil },
			poolID:       "p1",
			controlPlane: k8s136,
			want:         WorkerVersionSummary{},
		},
		{
			name: "more versions than status allows keeps the oldest",
			workers: func() []kubernetesservice.Worker {
				workers := make([]kubernetesservice.Worker, 0, 10)
				for build := 1500; build < 1500+maxWorkerVersions+2; build++ {
					v := "1.36.5_" + strconv.Itoa(build)
					workers = append(workers, summaryWorker("w"+strconv.Itoa(build), "p1", v, v))
				}
				return workers
			},
			poolID:       "p1",
			controlPlane: k8s136,
			want: func() WorkerVersionSummary {
				var counts []infrav1.WorkerVersionCount
				for build := 1500; build < 1500+maxWorkerVersions; build++ {
					counts = append(counts, infrav1.WorkerVersionCount{Version: "1.36.5_" + strconv.Itoa(build), Count: 1})
				}
				return WorkerVersionSummary{WorkerVersions: counts, TargetWorkerVersion: "1.36.5_" + strconv.Itoa(1500+maxWorkerVersions+1)}
			}(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := SummarizeWorkerVersions(tc.workers(), tc.poolID, tc.controlPlane)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
	t.Run("an empty pool ID is rejected", func(t *testing.T) {
		g := NewWithT(t)
		_, err := SummarizeWorkerVersions(nil, "", k8s136)
		g.Expect(err).To(MatchError(ContainSubstring("status.poolID")))
	})
}

func TestCompareIBMVersions(t *testing.T) {
	parse := func(s string) ibmversion.Version {
		v, err := ibmversion.Parse(s)
		if err != nil {
			t.Fatalf("parsing %q: %v", s, err)
		}
		return v
	}
	testCases := []struct {
		a, b string
		want int
	}{
		{a: "1.35.9_1530", b: "1.36.1_1500", want: -1},
		{a: "1.36.5_1540", b: "1.36.5_1537", want: 1},
		{a: "1.36.10_1530", b: "1.36.9_1600", want: 1},
		{a: "1.36", b: "1.36.0_1", want: -1},
		{a: "1.36.5_1540", b: "1.36.5_1540", want: 0},
		{a: "4.21.40_1540_openshift", b: "4.21.35_1537_openshift", want: 1},
		{a: "1.36.5_1540", b: "1.36.5_1540_openshift", want: -1},
		{a: "4.21.40_1540_openshift", b: "1.36.5_1540", want: 1},
	}
	for _, tc := range testCases {
		t.Run(tc.a+" vs "+tc.b, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(compareIBMVersions(parse(tc.a), parse(tc.b))).To(Equal(tc.want))
			g.Expect(compareIBMVersions(parse(tc.b), parse(tc.a))).To(Equal(-tc.want))
		})
	}
	g := NewWithT(t)
	g.Expect(compareBool(false, true)).To(Equal(-1))
	g.Expect(compareBool(true, false)).To(Equal(1))
	g.Expect(compareBool(true, true)).To(Equal(0))
}

func TestSummarizeWorkerOperatingSystems(t *testing.T) {
	osWorker := func(id, poolID, state, operatingSystem string) kubernetesservice.Worker {
		return kubernetesservice.Worker{ID: id, PoolID: poolID, ActualState: state, ActualOperatingSystem: operatingSystem}
	}
	testCases := []struct {
		name    string
		workers []kubernetesservice.Worker
		poolID  string
		want    []infrav1.WorkerOperatingSystemCount
	}{
		{
			name: "IKS live capture", poolID: "iksclusterid00000001-00000a1", workers: loadWorkers(t, "iks-getWorkers-normal.json"),
			want: []infrav1.WorkerOperatingSystemCount{{OperatingSystem: "UBUNTU_24_64", Count: 1}},
		},
		{
			name: "ROKS live capture", poolID: "roksclusterid0000002-00000b2", workers: loadWorkers(t, "roks-getWorkers-normal.json"),
			want: []infrav1.WorkerOperatingSystemCount{{OperatingSystem: "RHCOS", Count: 2}},
		},
		{
			// Observed on IBM Cloud: ROKS workers that were still provision_pending reported no actual operating system.
			name: "ROKS workers that report no operating system yet are not counted", poolID: "roksclusterid0000002-00000b2",
			workers: loadWorkers(t, "roks-getWorkers-deployed.json"),
		},
		{
			name:   "counted per operating system, sorted, deleted workers and other pools left out",
			poolID: "p1",
			workers: []kubernetesservice.Worker{
				osWorker("w1", "p1", WorkerStateDeployed, "UBUNTU_24_64"),
				osWorker("w2", "p1", WorkerStateDeployed, "UBUNTU_20_64"),
				osWorker("w3", "p1", WorkerStateDeployed, "UBUNTU_24_64"),
				osWorker("w4", "p1", WorkerStateDeleted, "UBUNTU_18_64"),
				osWorker("o1", "p2", WorkerStateDeployed, "RHCOS"),
			},
			want: []infrav1.WorkerOperatingSystemCount{{OperatingSystem: "UBUNTU_20_64", Count: 1}, {OperatingSystem: "UBUNTU_24_64", Count: 2}},
		},
		{
			name:   "a name longer than the status field allows is left out",
			poolID: "p1",
			workers: []kubernetesservice.Worker{
				osWorker("w1", "p1", WorkerStateDeployed, strings.Repeat("A", 65)),
				osWorker("w2", "p1", WorkerStateDeployed, strings.Repeat("B", 64)),
			},
			want: []infrav1.WorkerOperatingSystemCount{{OperatingSystem: strings.Repeat("B", 64), Count: 1}},
		},
		{
			name:   "more operating systems than the status list allows keeps the first ones by name",
			poolID: "p1",
			workers: func() []kubernetesservice.Worker {
				workers := make([]kubernetesservice.Worker, 0, 10)
				for i := range 10 {
					workers = append(workers, osWorker("w"+strconv.Itoa(i), "p1", WorkerStateDeployed, "OS_"+strconv.Itoa(i)))
				}
				return workers
			}(),
			want: func() []infrav1.WorkerOperatingSystemCount {
				want := make([]infrav1.WorkerOperatingSystemCount, 0, 8)
				for i := range 8 {
					want = append(want, infrav1.WorkerOperatingSystemCount{OperatingSystem: "OS_" + strconv.Itoa(i), Count: 1})
				}
				return want
			}(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := SummarizeWorkerOperatingSystems(tc.workers, tc.poolID)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
	t.Run("an empty pool ID is rejected", func(t *testing.T) {
		_, err := SummarizeWorkerOperatingSystems(nil, "")
		NewWithT(t).Expect(err).To(MatchError(ContainSubstring("pass the IBMCloudManagedMachinePool's status.poolID")))
	})
}

func TestPoolOperatingSystemStatus(t *testing.T) {
	g := NewWithT(t)
	g.Expect(poolOperatingSystemStatus("UBUNTU_24_64")).To(Equal("UBUNTU_24_64"))
	g.Expect(poolOperatingSystemStatus("")).To(BeEmpty())
	g.Expect(poolOperatingSystemStatus(strings.Repeat("A", 64))).To(Equal(strings.Repeat("A", 64)))
	g.Expect(poolOperatingSystemStatus(strings.Repeat("A", 65))).To(BeEmpty(), "longer than status.operatingSystem allows")
}

func TestOperatingSystemObservedTime(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	earlier := metav1.NewTime(now.Add(-48 * time.Hour))
	for _, tc := range []struct {
		name          string
		recorded      string
		recordedSince metav1.Time
		observed      string
		want          metav1.Time
	}{
		{name: "first observation: now", observed: "UBUNTU_24_64", want: metav1.NewTime(now)},
		{name: "the same operating system keeps the time", recorded: "UBUNTU_24_64", recordedSince: earlier,
			observed: "UBUNTU_24_64", want: earlier},
		{name: "letter case is no change", recorded: "UBUNTU_24_64", recordedSince: earlier, observed: "ubuntu_24_64", want: earlier},
		{name: "another operating system: now", recorded: "UBUNTU_20_64", recordedSince: earlier, observed: "UBUNTU_24_64",
			want: metav1.NewTime(now)},
		{name: "a recorded operating system without a time (a status written before the field existed): now",
			recorded: "UBUNTU_24_64", observed: "UBUNTU_24_64", want: metav1.NewTime(now)},
		{name: "IBM reports none: omitted", recorded: "UBUNTU_24_64", recordedSince: earlier},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(operatingSystemObservedTime(tc.recorded, tc.recordedSince, tc.observed, now)).To(Equal(tc.want))
		})
	}
}
