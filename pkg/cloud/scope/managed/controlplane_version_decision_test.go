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
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// The control plane version tests run the rows of DecideControlPlaneAction on scrubbed captures from IBM Cloud: an IKS
// control plane on 1.36.5_1537 and a ROKS control plane on 4.21.35_1537_openshift, with IBM's offered versions of
// 2026-11-16.

// controlPlaneNow is the clock of the control plane version tests.
var controlPlaneNow = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

// controlPlaneOffered decodes the live getVersions capture (kubernetesservice testdata) into the domain type.
func controlPlaneOffered(t *testing.T) *kubernetesservice.Versions {
	t.Helper()
	data, err := os.ReadFile(fixturePath("versions.json"))
	if err != nil {
		t.Fatalf("reading versions fixture: %v", err)
	}
	type release struct {
		Major        int    `json:"major"`
		Minor        int    `json:"minor"`
		Patch        int    `json:"patch"`
		Default      bool   `json:"default"`
		EndOfService string `json:"end_of_service"`
	}
	var f struct {
		Kubernetes []release `json:"kubernetes"`
		OpenShift  []release `json:"openshift"`
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decoding versions fixture: %v", err)
	}
	convert := func(in []release) []kubernetesservice.ReleaseVersion {
		out := make([]kubernetesservice.ReleaseVersion, 0, len(in))
		for _, r := range in {
			out = append(out, kubernetesservice.ReleaseVersion{Major: r.Major, Minor: r.Minor, Patch: r.Patch,
				Default: r.Default, EndOfService: r.EndOfService})
		}
		return out
	}
	return &kubernetesservice.Versions{Kubernetes: convert(f.Kubernetes), OpenShift: convert(f.OpenShift)}
}

// controlPlaneFixtures holds the live captures the control plane version tests start from, loaded once per test so that
// the table's input functions need no *testing.T.
type controlPlaneFixtures struct {
	iksCluster, roksCluster kubernetesservice.Cluster
	offered                 *kubernetesservice.Versions
	iksWorkers, roksWorkers []kubernetesservice.Worker
}

// loadControlPlaneFixtures loads the captures: the IKS control plane on 1.36.5_1537 with its worker on 1.36.5_1540, the
// ROKS control plane on 4.21.35_1537_openshift with two workers on 4.21.40_1540_openshift (worker fix packs run ahead
// of the control plane's, as captured on IBM Cloud), and IBM's offered versions.
func loadControlPlaneFixtures(t *testing.T) controlPlaneFixtures {
	t.Helper()
	return controlPlaneFixtures{
		iksCluster:  loadCluster(t, "iks-getCluster-normal.json"),
		roksCluster: loadCluster(t, "roks-getCluster-normal.json"),
		offered:     controlPlaneOffered(t),
		iksWorkers:  loadWorkers(t, "iks-getWorkers-normal.json"),
		roksWorkers: loadWorkers(t, "roks-getWorkers-normal.json"),
	}
}

// iks returns the input of an IKS control plane whose spec asks for desired, with fresh copies of the captures, so
// that a test case may change them.
func (f controlPlaneFixtures) iks(desired string) ControlPlaneVersionInput {
	return f.input(controlplanev1.DistributionKubernetes, desired, f.iksCluster, f.iksWorkers)
}

// roks is iks for the ROKS captures.
func (f controlPlaneFixtures) roks(desired string) ControlPlaneVersionInput {
	return f.input(controlplanev1.DistributionOpenShift, desired, f.roksCluster, f.roksWorkers)
}

// input builds an input from copies of a cluster, the offered versions and the workers.
func (f controlPlaneFixtures) input(d controlplanev1.Distribution, desired string, c kubernetesservice.Cluster,
	workers []kubernetesservice.Worker,
) ControlPlaneVersionInput {
	return ControlPlaneVersionInput{
		Distribution:   d,
		DesiredVersion: desired,
		Cluster:        &c,
		Offered: &kubernetesservice.Versions{Kubernetes: slices.Clone(f.offered.Kubernetes),
			OpenShift: slices.Clone(f.offered.OpenShift)},
		Workers:       slices.Clone(workers),
		WorkersListed: true,
		Now:           controlPlaneNow,
	}
}

// controlPlaneRequested returns a status.versionUpdateRequest for version, requested ago before controlPlaneNow,
// attempts times.
func controlPlaneRequested(version string, ago time.Duration, attempts int32) controlplanev1.VersionUpdateRequest {
	return controlplanev1.VersionUpdateRequest{Version: version, LastRequestTime: metav1.NewTime(controlPlaneNow.Add(-ago)),
		Attempts: attempts}
}

// controlPlaneWorker returns a deployed worker running actual.
func controlPlaneWorker(id, actual string) kubernetesservice.Worker {
	return kubernetesservice.Worker{ID: id, ActualState: WorkerStateDeployed, HealthState: "normal",
		KubeVersionActual: actual, KubeVersionTarget: actual}
}

// controlPlaneGeneration is the metadata.generation of the control plane in the refusal tests.
const controlPlaneGeneration = 3

// controlPlaneDenied is the message VersionUpdateCallOutcome writes for an UpdateControlPlaneVersion 403 on a request
// of 1.37 sent 15 minutes before controlPlaneNow (attempt 1, so the retry is 45 minutes after controlPlaneNow).
const controlPlaneDenied = "IBM Cloud Kubernetes Service refused the control plane update to 1.37 with HTTP 403: the credentials of " +
	"the CAPIBM controller identity need the Administrator platform role and the Manager service role of Kubernetes " +
	"Service on the cluster's resource group. CAPIBM requests one minor at a time, so this is not IBM's refusal to skip " +
	"versions; CAPIBM requests the update again at 2026-11-20T12:45:00Z"

// controlPlaneCurrent returns a VersionUpToDate=False condition with reason and message as util/conditions Set stores
// it for generation, the form ControlPlaneVersionInput.CurrentUpToDate takes.
func controlPlaneCurrent(reason, message string, generation int64) *metav1.Condition {
	return &metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(controlPlaneNow.Add(-time.Hour))}
}

func TestDecideControlPlaneAction(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	testCases := []struct {
		name   string
		in     func() ControlPlaneVersionInput
		reason string
		// status is the VersionUpToDate status; False when empty.
		status    metav1.ConditionStatus
		rolling   bool
		pending   bool
		request   bool
		clear     bool
		attempts  int32
		recheckAt time.Time
		message   []string
	}{
		// Row 3: the control plane is on the requested minor, whatever patch IBM runs.
		{name: "up to date on the live capture", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"the control plane runs 1.36.5_1537, minor 1.36"},
			in:      func() ControlPlaneVersionInput { return fx.iks("1.36") }},
		{name: "newer IBM patch on the same minor is up to date", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"the control plane runs 1.36.6_1540"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.6_1540", "1.36.6_1540"
				return in
			}},
		{name: "ROKS up to date", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"the control plane runs 4.21.35_1537_openshift, minor 4.21"},
			in:      func() ControlPlaneVersionInput { return fx.roks("4.21") }},
		{name: "up to date wins over a CA rotation and a blocked state", status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.CARotationStatus, in.Cluster.State = "CA certificate rotation in progress", "critical"
				return in
			}},
		{name: "unsupported minor is named", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM no longer supports 1.36: upgrade one minor at a time, starting with spec.version 1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State = "unsupported"
				return in
			}},
		{name: "end of support within 45 days is mentioned", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM ends support for 1.36 on 2027-01-03, so plan the update to 1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS = "2027-01-03T23:59:59+0000" // 44 days after controlPlaneNow
				return in
			}},
		{name: "end of support further away is not mentioned", status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS = "2027-01-20T23:59:59+0000"
				return in
			}},
		{name: "an end of support CAPIBM cannot parse is named", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM reports the end of support of 1.36 as Jan 2027"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS = "Jan 2027"
				return in
			}},

		// Row 1: IBM shows an update.
		{name: "pending marker on the requested minor", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM shows control plane version 1.37.1_1517 as pending"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		{name: "pending target version on the next minor", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane to 1.37.1_1517"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.TargetVersion = "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		{name: "pending state updating", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane from 1.36.5_1537 (cluster state updating)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "updating"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		{name: "IBM-driven patch is rolling out and up to date", rolling: true, pending: true, status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"the control plane runs 1.36.5_1537"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.TargetVersion = "1.36.6_1540"
				return in
			}},
		{name: "IBM patch delays a new request", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is applying control plane patch 1.36.6_1540; the update to 1.37 waits until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.TargetVersion = "1.36.6_1540"
				return in
			}},
		{name: "pending with a skip in the spec", rolling: true, pending: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.38")
				in.Cluster.State = "updating"
				return in
			}},
		{name: "pending minor reached with a stale request reports the patch", rolling: true, pending: true, status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.TargetVersion = "1.36.6_1540"
				in.VersionUpdateRequest = controlPlaneRequested("1.36", 3*time.Hour, 1)
				return in
			}},

		// Row 2: the requested minor was reached.
		{name: "request reached is cleared", status: metav1.ConditionTrue, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.VersionUpdateRequest = controlPlaneRequested("1.36", time.Hour, 1)
				return in
			}},
		{name: "ROKS request reached is cleared", status: metav1.ConditionTrue, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.21")
				in.VersionUpdateRequest = controlPlaneRequested("4.21_openshift", time.Hour, 2)
				return in
			}},

		// Rows 4 and 5: guards before an update.
		{name: "CA rotation blocks", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"CA certificate rotation that has not completed"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.CARotationStatus = "CA certificate rotation in progress"
				return in
			}},
		{name: "unknown CA rotation status blocks fail-safe", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.CARotationStatus = "Rotating root of trust (phase 2)"
				return in
			}},
		{name: "completed CA rotation does not block", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.CARotationStatus = "CA certificate rotation complete. Rotated at 2026-11-01"
				return in
			}},
		{name: "unhealthy control plane blocks", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM reports control plane health unavailable"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneHealth = "unavailable"
				return in
			}},
		{name: "unsupported state is allowed", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State, in.Cluster.ControlPlaneHealth = "unsupported", "unsupported"
				return in
			}},
		{name: "update_canceled state is allowed", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				return in
			}},

		// Rows 6 and 7: the spec asks for what IBM cannot do.
		{name: "downgrade", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason,
			message: []string{"spec.version 1.35 is below the control plane's minor 1.36 (IBM version 1.36.5_1537)", "set spec.version to 1.36"},
			in:      func() ControlPlaneVersionInput { return fx.iks("1.35") }},
		{name: "version skip", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"spec.version 1.38 is more than one minor above the control plane's minor 1.36", "set spec.version to 1.37 first"},
			in:      func() ControlPlaneVersionInput { return fx.iks("1.38") }},
		{name: "another major is a skip", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			in: func() ControlPlaneVersionInput { return fx.iks("2.0") }},

		// Row 8: not offered.
		{name: "minor not offered", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"IBM Cloud does not offer Kubernetes 1.37 (offered: 1.34, 1.35, 1.36)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Offered.Kubernetes = in.Offered.Kubernetes[:3]
				return in
			}},
		{name: "ROKS not offered names the OpenShift minors", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"IBM Cloud does not offer Red Hat OpenShift 4.22 (offered: none)"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.Offered.OpenShift = nil
				return in
			}},

		// Row 9: worker skew, IKS 2 and ROKS 1.
		{name: "IKS worker two minors behind the target is allowed", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Workers = append(in.Workers, controlPlaneWorker("w-135", "1.35.9_1530"))
				return in
			}},
		{name: "IKS worker three minors behind the target blocks", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			message: []string{"IBM refuses a control plane update to 1.37 while a worker runs more than 2 minor(s) below it: worker w-134;"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Workers = append(in.Workers, controlPlaneWorker("w-134", "1.34.12_1520"))
				return in
			}},
		{name: "ROKS worker one minor behind the target is allowed", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in:     func() ControlPlaneVersionInput { return fx.roks("4.22") }},
		{name: "ROKS worker two minors behind the target blocks", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			message: []string{"more than 1 minor(s) below it: workers w-a, w-b, w-c and 1 more;"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.Workers = append(in.Workers, controlPlaneWorker("w-d", "4.20.41_1530_openshift"), controlPlaneWorker("w-b", "4.20.41_1530_openshift"),
					controlPlaneWorker("w-a", "4.20.41_1530_openshift"), controlPlaneWorker("w-c", "garbage"))
				return in
			}},
		{name: "deleted and provisioning workers do not count", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				deleted := controlPlaneWorker("w-old", "1.33.1_1500")
				deleted.ActualState = WorkerStateDeleted
				provisioning := controlPlaneWorker("w-new", "")
				provisioning.ActualState = "provisioning"
				in.Workers = append(in.Workers, deleted, provisioning)
				return in
			}},

		// Rows 10 to 12: request, grace, backoff.
		{name: "request the next minor", request: true, rolling: true, attempts: 1,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requests the control plane update from 1.36.5_1537 to 1.37"},
			in:      func() ControlPlaneVersionInput { return fx.iks("1.37") }},
		{name: "no second call within the pending grace", rolling: true, recheckAt: controlPlaneNow.Add(time.Minute),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requested the control plane update to 1.37 at 2026-11-20T11:56:00Z; waiting for IBM to show it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 4*time.Minute, 1)
				return in
			}},
		{name: "failed update back on the old minor waits 1h", recheckAt: controlPlaneNow.Add(55 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"the control plane update to 1.37 that CAPIBM requested at 2026-11-20T11:55:00Z has not taken effect: " +
				"the control plane still runs 1.36.5_1537 and IBM shows no update in progress; CAPIBM requests it again at 2026-11-20T12:55:00Z"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", VersionUpdatePendingGrace, 1)
				return in
			}},
		{name: "retry after 1h", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
				return in
			}},
		{name: "second failure waits 2h", recheckAt: controlPlaneNow.Add(time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 2*time.Hour-time.Minute, 2)
				return in
			}},
		{name: "third failure waits 4h", recheckAt: controlPlaneNow.Add(time.Hour),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 3*time.Hour, 3)
				return in
			}},
		{name: "backoff capped at 24h", request: true, rolling: true, attempts: 11,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 24*time.Hour, 10)
				return in
			}},
		{name: "a request for another version restarts the count", request: true, rolling: true, attempts: 1, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.36", time.Minute, 4)
				return in
			}},
		{name: "ROKS requests the OpenShift form", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in:     func() ControlPlaneVersionInput { return fx.roks("4.22") }},

		// The refusal row: IBM refused the request status.versionUpdateRequest records, so IBM shows nothing pending,
		// and the condition written from that answer is the only record of it.
		{name: "UpdateControlPlaneVersion 403 is kept within the grace", recheckAt: controlPlaneNow.Add(58 * time.Minute),
			reason: controlPlanePermissionDeniedReason, message: []string{controlPlaneDenied},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 2*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 is kept at the terminal recheck until the retry", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason: controlPlanePermissionDeniedReason, message: []string{controlPlaneDenied},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 is kept through a longer backoff", recheckAt: controlPlaneNow.Add(time.Minute),
			reason: controlPlanePermissionDeniedReason, message: []string{controlPlaneDenied},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 4*time.Hour-time.Minute, 3)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 is retried at the backoff time", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 of an earlier generation is not kept", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"has not taken effect"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration-1), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 for another version is not kept", request: true, rolling: true, attempts: 1, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.36", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "version skip refusal is kept until the spec changes",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"IBM refused the control plane update to 1.37 as a version skip"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 48*time.Hour, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
					"IBM refused the control plane update to 1.37 as a version skip; set spec.version to the control plane's next minor",
					controlPlaneGeneration)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "row 7 skip of a changed spec is not a refusal", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"has not taken effect"},
			in: func() ControlPlaneVersionInput {
				// spec.version went 1.37 -> 1.38 (row 7 wrote VersionSkipNotAllowed for generation 2) -> 1.37.
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
					"spec.version 1.38 is more than one minor above the control plane's minor 1.36", controlPlaneGeneration-1)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "upgrade pending condition is not a refusal", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
					"CAPIBM requests the control plane update from 1.36.5_1537 to 1.37", controlPlaneGeneration)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "true condition is not a refusal", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration)
				in.CurrentUpToDate.Status, in.Generation = metav1.ConditionTrue, controlPlaneGeneration
				return in
			}},

		// Row 9 after the hold rows: it protects a request, so it is checked before every request but not while one is
		// held, which saves its ListWorkers call.
		{name: "skew is checked again before a retry", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
				in.Workers = append(in.Workers, controlPlaneWorker("w-134", "1.34.12_1520"))
				return in
			}},
		{name: "a held request reports the hold, not a later skew", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.Workers = append(in.Workers, controlPlaneWorker("w-134", "1.34.12_1520"))
				return in
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in()
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.NeedsOfferedVersions).To(BeFalse())
			g.Expect(got.NeedsWorkers).To(BeFalse())
			wantStatus := tc.status
			if wantStatus == "" {
				wantStatus = metav1.ConditionFalse
			}
			g.Expect(got.UpToDate.Type).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition))
			g.Expect(got.UpToDate.Status).To(Equal(wantStatus))
			g.Expect(got.UpToDate.Reason).To(Equal(tc.reason))
			g.Expect(got.UpToDate.Message).NotTo(BeEmpty())
			for _, part := range tc.message {
				g.Expect(got.UpToDate.Message).To(ContainSubstring(part))
			}
			g.Expect(got.RollingOut.Type).To(Equal(controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition))
			g.Expect(got.RollingOut.Status == metav1.ConditionTrue).To(Equal(tc.rolling))
			if tc.rolling {
				g.Expect(got.RollingOut.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneRollingOutVersionUpdateInProgressReason))
			} else {
				g.Expect(got.RollingOut.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneNotRollingOutReason))
			}
			g.Expect(got.UpdatePending).To(Equal(tc.pending))
			g.Expect(got.ClearVersionUpdate).To(Equal(tc.clear))
			g.Expect(got.RecheckAt).To(Equal(tc.recheckAt))
			g.Expect(got.RequestUpdate).To(Equal(tc.request))
			if tc.request {
				desired, err := ibmversion.ParseMinor(in.DesiredVersion)
				g.Expect(err).NotTo(HaveOccurred())
				wantVersion := UpdateRequestVersion(in.Distribution, desired)
				g.Expect(got.UpdateVersion).To(Equal(wantVersion))
				g.Expect(got.VersionUpdateRequest).To(Equal(controlplanev1.VersionUpdateRequest{Version: wantVersion,
					LastRequestTime: metav1.NewTime(controlPlaneNow), Attempts: tc.attempts}))
			} else {
				g.Expect(got.UpdateVersion).To(BeEmpty())
				g.Expect(got.VersionUpdateRequest).To(Equal(controlplanev1.VersionUpdateRequest{}))
			}
			// No condition ever carries IBM's pending marker.
			g.Expect(got.UpToDate.Message + got.RollingOut.Message).NotTo(ContainSubstring("pending)"))
		})
	}
}

// TestDecideControlPlaneActionAsksForInputs shows that the decision asks for the offered versions only at row 8 and for
// the worker listing only right before a request, so that a reconcile that requests nothing makes no IBM call beyond
// GetCluster.
func TestDecideControlPlaneActionAsksForInputs(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	noWorkers := func(in *ControlPlaneVersionInput) { in.Workers, in.WorkersListed = nil, false }
	testCases := []struct {
		name   string
		mutate func(in *ControlPlaneVersionInput)
		// want is the input asked for: "offered", "workers", or "" for none.
		want string
		// reason is the VersionUpToDate reason when nothing is asked for.
		reason string
	}{
		{name: "next minor without the offered versions asks for them, not for workers", want: "offered",
			mutate: func(in *ControlPlaneVersionInput) { in.Offered, in.Workers, in.WorkersListed = nil, nil, false }},
		{name: "next minor without the worker listing", mutate: noWorkers, want: "workers"},
		{name: "not offered never asks for workers",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.Offered.Kubernetes = in.Offered.Kubernetes[:3]
			}},
		{name: "pending grace never asks for workers",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Minute, 1)
			}},
		{name: "backoff never asks for workers",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Hour, 6)
			}},
		{name: "kept refusal never asks for workers", reason: controlPlanePermissionDeniedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
			}},
		{name: "a retry asks for workers", mutate: func(in *ControlPlaneVersionInput) {
			noWorkers(in)
			in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
		}, want: "workers"},
		{name: "an empty listing is a listing", mutate: func(in *ControlPlaneVersionInput) { in.Workers = nil },
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason},
		{name: "up to date needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			mutate: func(in *ControlPlaneVersionInput) {
				in.DesiredVersion, in.Offered, in.WorkersListed = "1.36", nil, false
			}},
		{name: "a skip needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				in.DesiredVersion, in.Offered, in.WorkersListed = "1.38", nil, false
			}},
		{name: "a blocked state needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			mutate: func(in *ControlPlaneVersionInput) {
				in.Cluster.State, in.Offered, in.WorkersListed = "update_failed", nil, false
			}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			tc.mutate(&in)
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			switch tc.want {
			case "offered":
				g.Expect(got).To(Equal(ControlPlaneAction{NeedsOfferedVersions: true}), "no other field is set")
			case "workers":
				g.Expect(got).To(Equal(ControlPlaneAction{NeedsWorkers: true}), "no other field is set")
			default:
				g.Expect(got.NeedsOfferedVersions).To(BeFalse())
				g.Expect(got.NeedsWorkers).To(BeFalse())
				g.Expect(got.UpToDate.Reason).To(Equal(tc.reason))
			}
		})
	}
}

func TestDecideControlPlaneActionBlockedStates(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	// Every state of the deny-list (VersionUpdateBlockedStates) blocks the update; the provisioning and updating states
	// are also pending or not reachable here, so the guard is checked on a control plane that IBM does not show as
	// updating.
	for _, state := range VersionUpdateBlockedStates() {
		t.Run("IBM state "+state, func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			in.Cluster.State = state
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			if state == "updating" {
				g.Expect(got.UpdatePending).To(BeTrue(), "updating is IBM's own update in progress (row 1)")
				return
			}
			g.Expect(got.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason))
			g.Expect(got.UpToDate.Message).To(ContainSubstring("IBM cluster state " + state + " does not allow a control plane update"))
			g.Expect(got.RequestUpdate).To(BeFalse())
		})
	}
	t.Run("control plane health error", func(t *testing.T) {
		g := NewWithT(t)
		in := fx.iks("1.37")
		in.Cluster.ControlPlaneHealth = "error"
		got, err := DecideControlPlaneAction(in)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason))
	})
	t.Run("empty health right after ready is not unhealthy", func(t *testing.T) {
		g := NewWithT(t)
		in := fx.iks("1.37")
		in.Cluster.ControlPlaneHealth = ""
		got, err := DecideControlPlaneAction(in)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.RequestUpdate).To(BeTrue())
	})
}

func TestDecideControlPlaneActionValidation(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	testCases := []struct {
		name   string
		mutate func(in *ControlPlaneVersionInput)
		want   string
	}{
		{name: "unknown distribution", mutate: func(in *ControlPlaneVersionInput) { in.Distribution = "" }, want: `ControlPlaneVersionInput.Distribution is ""`},
		{name: "no cluster", mutate: func(in *ControlPlaneVersionInput) { in.Cluster = nil }, want: "ControlPlaneVersionInput.Cluster is nil"},
		{name: "no clock", mutate: func(in *ControlPlaneVersionInput) { in.Now = time.Time{} }, want: "ControlPlaneVersionInput.Now is not set"},
		{name: "desired version with a patch", mutate: func(in *ControlPlaneVersionInput) { in.DesiredVersion = "1.37.1" },
			want: "ControlPlaneVersionInput.DesiredVersion (spec.version): invalid minor version"},
		{name: "unparseable masterKubeVersion", mutate: func(in *ControlPlaneVersionInput) { in.Cluster.ControlPlaneKubeVersion = "1.37.1_1517(pending)" },
			want: `IBM reports masterKubeVersion "1.37.1_1517(pending)" for cluster iksclusterid00000001, which CAPIBM cannot parse`},
		{name: "unparseable status.versionUpdateRequest", mutate: func(in *ControlPlaneVersionInput) {
			in.VersionUpdateRequest = controlPlaneRequested("v1.37", time.Hour, 1)
		},
			want: "ControlPlaneVersionInput.VersionUpdateRequest.Version (status.versionUpdateRequest.version)"},
		{name: "current condition of another type", mutate: func(in *ControlPlaneVersionInput) {
			in.CurrentUpToDate = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration)
			in.CurrentUpToDate.Type = controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition
		}, want: `ControlPlaneVersionInput.CurrentUpToDate is a "RollingOut" condition; pass the object's VersionUpToDate condition, or nil when it has none`},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			tc.mutate(&in)
			_, err := DecideControlPlaneAction(in)
			g.Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

func TestControlPlaneRetryDelay(t *testing.T) {
	testCases := []struct {
		attempts int32
		want     time.Duration
	}{
		{attempts: -1, want: time.Hour},
		{attempts: 0, want: time.Hour},
		{attempts: 1, want: time.Hour},
		{attempts: 2, want: 2 * time.Hour},
		{attempts: 3, want: 4 * time.Hour},
		{attempts: 5, want: 16 * time.Hour},
		{attempts: 6, want: 24 * time.Hour},
		{attempts: 100, want: 24 * time.Hour},
		{attempts: math.MaxInt32, want: 24 * time.Hour},
	}
	for _, tc := range testCases {
		NewWithT(t).Expect(controlPlaneRetryDelay(tc.attempts)).To(Equal(tc.want), "attempts %d", tc.attempts)
	}
}

func TestControlPlaneMaxWorkerSkew(t *testing.T) {
	g := NewWithT(t)
	g.Expect(controlPlaneMaxWorkerSkew(controlplanev1.DistributionKubernetes)).To(Equal(2))
	g.Expect(controlPlaneMaxWorkerSkew(controlplanev1.DistributionOpenShift)).To(Equal(1))
	g.Expect(controlPlaneMaxWorkerSkew("Other")).To(Equal(1), "an unknown distribution gets the stricter skew")
}

func TestVersionUpdateCallOutcome(t *testing.T) {
	const identity = "the CAPIBM controller identity"
	forbidden := &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden,
		Code: "E3c1a", Description: "The master is more than two versions behind the targeted version.", IncidentID: "inc-0001"}
	// The request of the call: sent at controlPlaneNow for the third time, so a refusal is retried 4 hours later.
	request := controlPlaneRequested("1.37", 0, 3)
	testCases := []struct {
		name     string
		err      error
		class    kubernetesservice.ErrorClass
		handled  bool
		accepted bool
		terminal bool
		reason   string
		message  []string
	}{
		{name: "accepted", err: nil, class: kubernetesservice.ClassNone, handled: true, accepted: true,
			message: []string{"IBM accepted the control plane update to 1.37"}},
		{name: "409 already requested is upgrade pending", class: kubernetesservice.ClassVersionUpdateAlreadyRequested,
			err:     &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusConflict},
			handled: true, accepted: true, message: []string{"IBM already has the control plane update to 1.37"}},
		{name: "403 is PermissionDenied even with skip text", err: forbidden, class: kubernetesservice.ClassPermissionDenied,
			handled: true, terminal: true, reason: controlPlanePermissionDeniedReason,
			message: []string{"refused the control plane update to 1.37 with HTTP 403 (IBM code E3c1a):",
				"the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service role of Kubernetes Service",
				"not IBM's refusal to skip versions; CAPIBM requests the update again at 2026-11-20T16:00:00Z"}},
		{name: "403 without code", class: kubernetesservice.ClassPermissionDenied, handled: true, terminal: true,
			reason:  controlPlanePermissionDeniedReason,
			err:     &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden},
			message: []string{"with HTTP 403: the credentials of"}},
		{name: "401 is the caller's: invalidate the authenticator", class: kubernetesservice.ClassUnauthorized,
			err: &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusUnauthorized}},
		{name: "5xx is transient", class: kubernetesservice.ClassTransient,
			err: &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusBadGateway}},
		{name: "429 is rate limited", class: kubernetesservice.ClassRateLimited,
			err: &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusTooManyRequests}},
		{name: "network error is transient", class: kubernetesservice.ClassTransient, err: errors.New("connection reset")},
	}
	// A message names the credentials only by Identity.Description: no IAM ID, e-mail, key fingerprint or certificate
	// subject. The character classes keep the patterns themselves from matching a search of the source tree for such
	// identifiers.
	identityDetail := regexp.MustCompile(`iam-Service[I]d-|IB[M]id-|KubeCert[#]|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+|([0-9a-f]{2}:){7,}`)
	t.Run("the identity pattern finds synthetic identity details", func(t *testing.T) {
		g := NewWithT(t)
		for _, sample := range []string{"iam-" + "ServiceId-0000", "IBM" + "id-0000", "KubeCert" + "#<caller-iam-id>",
			"someone" + "@example.com", "ab:cd:ef:01:23:45:67:89"} {
			g.Expect(identityDetail.MatchString(sample)).To(BeTrue(), sample)
		}
	})
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := VersionUpdateCallOutcome(tc.err, request, identity)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Class).To(Equal(tc.class))
			g.Expect(got.Handled).To(Equal(tc.handled))
			g.Expect(got.Accepted).To(Equal(tc.accepted))
			g.Expect(got.Terminal).To(Equal(tc.terminal))
			g.Expect(got.Reason).To(Equal(tc.reason))
			for _, part := range tc.message {
				g.Expect(got.Message).To(ContainSubstring(part))
			}
			if !tc.handled {
				g.Expect(got.Message).To(BeEmpty())
			}
			g.Expect(identityDetail.MatchString(got.Message)).To(BeFalse(), got.Message)
			g.Expect(got.Message).NotTo(ContainSubstring("more than two versions"), "IBM's description text never reaches the message")
		})
	}

	t.Run("a recorded version-skip code is VersionSkipNotAllowed", func(t *testing.T) {
		g := NewWithT(t)
		got := versionUpdateOutcome(kubernetesservice.ClassVersionSkipNotAllowed, forbidden, controlPlaneRequested("4.22_openshift", 0, 1), identity)
		g.Expect(got.Handled).To(BeTrue())
		g.Expect(got.Terminal).To(BeTrue())
		g.Expect(got.Accepted).To(BeFalse())
		g.Expect(got.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason))
		g.Expect(got.Message).To(Equal("IBM refused the control plane update to 4.22_openshift as a version skip (IBM code E3c1a); " +
			"set spec.version to the control plane's next minor; CAPIBM requests no update until the spec changes"))
	})

	t.Run("403 names the retry of the first attempt", func(t *testing.T) {
		g := NewWithT(t)
		got, err := VersionUpdateCallOutcome(forbidden, controlPlaneRequested("1.37", 15*time.Minute, 1), identity)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.Message).To(Equal("IBM Cloud Kubernetes Service refused the control plane update to 1.37 with HTTP 403 (IBM code " +
			"E3c1a): the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager " +
			"service role of Kubernetes Service on the cluster's resource group. CAPIBM requests one minor at a time, so this " +
			"is not IBM's refusal to skip versions; CAPIBM requests the update again at 2026-11-20T12:45:00Z"))
	})

	t.Run("a new incident ID gives the same message", func(t *testing.T) {
		// IBM sends a new incident ID with every answer. The message names IBM's code only, so the same refusal gives
		// the same condition and writes no status; the incident ID goes to the controller log.
		g := NewWithT(t)
		request := controlPlaneRequested("1.37", 0, 1)
		for _, class := range []kubernetesservice.ErrorClass{kubernetesservice.ClassPermissionDenied, kubernetesservice.ClassVersionSkipNotAllowed} {
			first := *forbidden
			second := *forbidden
			second.IncidentID = "inc-0002"
			a := versionUpdateOutcome(class, &first, request, identity)
			b := versionUpdateOutcome(class, &second, request, identity)
			g.Expect(b.Message).To(Equal(a.Message), "class %s", class)
			g.Expect(a.Message).To(ContainSubstring("(IBM code E3c1a)"))
			g.Expect(a.Message).NotTo(ContainSubstring("inc-000"))
			g.Expect(a.Message).NotTo(ContainSubstring("incident"))
		}
	})

	t.Run("the IBM reference is the code only", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(controlPlaneIBMReference(&kubernetesservice.APIError{StatusCode: http.StatusForbidden})).To(BeEmpty())
		g.Expect(controlPlaneIBMReference(errors.New("not an IBM answer"))).To(BeEmpty())
		g.Expect(controlPlaneIBMReference(&kubernetesservice.APIError{IncidentID: "inc-2"})).To(BeEmpty(), "never the incident ID")
		g.Expect(controlPlaneIBMReference(&kubernetesservice.APIError{Code: "E3c1a", IncidentID: "inc-2"})).To(Equal(" (IBM code E3c1a)"))
	})

	t.Run("validation", func(t *testing.T) {
		g := NewWithT(t)
		_, err := VersionUpdateCallOutcome(nil, controlplanev1.VersionUpdateRequest{LastRequestTime: metav1.NewTime(controlPlaneNow)}, identity)
		g.Expect(err).To(MatchError("VersionUpdateCallOutcome needs the status.versionUpdateRequest written before the call " +
			"(ControlPlaneAction.VersionUpdateRequest); its version is empty"))
		_, err = VersionUpdateCallOutcome(nil, controlplanev1.VersionUpdateRequest{Version: "1.37", Attempts: 1}, identity)
		g.Expect(err).To(MatchError(ContainSubstring("its lastRequestTime is not set")))
		_, err = VersionUpdateCallOutcome(nil, request, "")
		g.Expect(err).To(MatchError(ContainSubstring("needs the Description of the credentials.Identity")))
	})
}

// TestVersionUpdateRefusalIsKept follows an UpdateControlPlaneVersion 403 through the reconciles after it: the
// condition the caller writes from VersionUpdateCallOutcome is read back by DecideControlPlaneAction and kept, without
// a call or a worker listing, until the retry time its message names; then the update is requested again.
func TestVersionUpdateRefusalIsKept(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	g := NewWithT(t)
	forbidden := &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden}

	// The reconcile that requests the update and gets the 403.
	in := fx.iks("1.37")
	in.Generation = controlPlaneGeneration
	requested, err := DecideControlPlaneAction(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(requested.RequestUpdate).To(BeTrue())
	outcome, err := VersionUpdateCallOutcome(forbidden, requested.VersionUpdateRequest, "the CAPIBM controller identity")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(outcome.Terminal).To(BeTrue())
	written := controlPlaneCurrent(outcome.Reason, outcome.Message, controlPlaneGeneration)

	for _, later := range []time.Duration{time.Minute, VersionUpdatePendingGrace, 15 * time.Minute, time.Hour - time.Second} {
		t.Run("UpdateControlPlaneVersion_403_kept_"+later.String()+"_later", func(t *testing.T) {
			g := NewWithT(t)
			next := fx.iks("1.37")
			next.Now, next.Generation = controlPlaneNow.Add(later), controlPlaneGeneration
			next.VersionUpdateRequest, next.CurrentUpToDate = requested.VersionUpdateRequest, written
			next.Workers, next.WorkersListed = nil, false
			got, err := DecideControlPlaneAction(next)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.UpToDate).To(Equal(controlPlaneCondition(outcome.Reason, outcome.Message)))
			g.Expect(got.RollingOut.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(got.RequestUpdate).To(BeFalse())
			g.Expect(got.NeedsWorkers).To(BeFalse())
			g.Expect(got.RecheckAt).To(Equal(controlPlaneNow.Add(time.Hour)))
			g.Expect(outcome.Message).To(HaveSuffix("CAPIBM requests the update again at " + bindingTime(got.RecheckAt)))
		})
	}

	t.Run("UpdateControlPlaneVersion 403 retried at the named time", func(t *testing.T) {
		g := NewWithT(t)
		next := fx.iks("1.37")
		next.Now, next.Generation = controlPlaneNow.Add(time.Hour), controlPlaneGeneration
		next.VersionUpdateRequest, next.CurrentUpToDate = requested.VersionUpdateRequest, written
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.RequestUpdate).To(BeTrue())
		g.Expect(got.VersionUpdateRequest.Attempts).To(Equal(int32(2)))
	})
}

// TestControlPlaneMessagesNeverCarryThePendingMarker checks over every decision of a sweep of inputs that no condition
// of DecideControlPlaneAction carries IBM's " (pending)" marker, whatever IBM reports.
func TestControlPlaneMessagesNeverCarryThePendingMarker(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	g := NewWithT(t)
	for _, controlPlane := range []string{"1.36.5_1537", "1.36.5_1537 (pending)", "1.37.1_1517 (pending)", "1.35.9_1530 (pending)"} {
		for _, target := range []string{"", "1.36.5_1537", "1.36.6_1540 (pending)", "1.37.1_1517 (pending)", "garbage"} {
			for _, desired := range []string{"1.35", "1.36", "1.37", "1.38"} {
				for _, state := range []string{"normal", "updating", "unsupported", "critical"} {
					in := fx.iks(desired)
					in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion, in.Cluster.State = controlPlane, target, state
					in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
					got, err := DecideControlPlaneAction(in)
					g.Expect(err).NotTo(HaveOccurred())
					text := got.UpToDate.Message + got.RollingOut.Message
					g.Expect(text).NotTo(ContainSubstring("(pending)"), "control plane %s target %s desired %s state %s", controlPlane, target, desired, state)
					g.Expect(strings.TrimSpace(got.UpToDate.Message)).NotTo(BeEmpty())
				}
			}
		}
	}
}
