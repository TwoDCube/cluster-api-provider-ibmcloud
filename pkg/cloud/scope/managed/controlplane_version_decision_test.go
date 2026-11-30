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
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/util/ibmversion"
)

// The control plane version tests run the rows of DecideControlPlaneAction on scrubbed captures from IBM Cloud: an IKS
// control plane on 1.36.5_1537 and a ROKS control plane on 4.21.35_1537_openshift, with IBM's offered versions of
// 2026-11-16. IBM's upgrade path of each control plane (controlPlaneUpgrades) is built from the schema IBM's GraphQL
// API was read with on 2026-11-28, with the minor IBM offered next on 2026-11-16 (1.37.1, 4.22.16): no upgrade path
// that lists a version was observed yet, only the empty one of a control plane on the newest version (kubernetesservice
// testdata graphql-possibleUpgrades-none.json).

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
	iksPath, roksPath       *kubernetesservice.ControlPlaneUpgrades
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
		iksPath:     controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 37, Patch: 1, Build: 1517}),
		roksPath: controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 22, Patch: 16, Build: 1540,
			Flavor: "openshift"}),
		iksWorkers:  loadWorkers(t, "iks-getWorkers-normal.json"),
		roksWorkers: loadWorkers(t, "roks-getWorkers-normal.json"),
	}
}

// iks returns the input of an IKS control plane whose spec asks for desired, with fresh copies of the captures, so
// that a test case may change them.
func (f controlPlaneFixtures) iks(desired string) ControlPlaneVersionInput {
	return f.input(controlplanev1.DistributionKubernetes, desired, f.iksCluster, f.iksWorkers, f.iksPath)
}

// roks is iks for the ROKS captures.
func (f controlPlaneFixtures) roks(desired string) ControlPlaneVersionInput {
	return f.input(controlplanev1.DistributionOpenShift, desired, f.roksCluster, f.roksWorkers, f.roksPath)
}

// input builds an input from copies of a cluster, the offered versions, the workers and the upgrade path.
func (f controlPlaneFixtures) input(d controlplanev1.Distribution, desired string, c kubernetesservice.Cluster,
	workers []kubernetesservice.Worker, path *kubernetesservice.ControlPlaneUpgrades,
) ControlPlaneVersionInput {
	return ControlPlaneVersionInput{
		Distribution:   d,
		DesiredVersion: desired,
		Cluster:        &c,
		Offered: &kubernetesservice.Versions{Kubernetes: slices.Clone(f.offered.Kubernetes),
			OpenShift: slices.Clone(f.offered.OpenShift)},
		UpgradePath:   controlPlaneUpgrades(path.Versions...),
		Workers:       slices.Clone(workers),
		WorkersListed: true,
		Now:           controlPlaneNow,
	}
}

// roksOn422 returns the ROKS input moved to the fork after OpenShift 4.22: the control plane on 4.22.16_1540_openshift,
// its workers on that minor, and IBM's upgrade path listing both 5.0 and 4.23 (in that order, so that the decision is
// shown not to depend on IBM's order).
//
// Parameters:
//   - fx: the loaded fixtures.
//   - desired: spec.version.
func roksOn422(fx controlPlaneFixtures, desired string) ControlPlaneVersionInput {
	in := fx.roks(desired)
	in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "4.22.16_1540_openshift", "4.22.16_1540_openshift"
	for i := range in.Workers {
		in.Workers[i].KubeVersionActual, in.Workers[i].KubeVersionTarget = "4.22.17_1545_openshift", "4.22.17_1545_openshift"
	}
	in.UpgradePath = controlPlaneUpgrades(
		kubernetesservice.ControlPlaneUpgradeVersion{Major: 5, Minor: 0, Patch: 2, Build: 1560, Flavor: "openshift"},
		kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560, Flavor: "openshift"})
	return in
}

// roksOn50 returns the ROKS input moved to OpenShift 5.0, the new major after 4.22: the control plane on
// 5.0.2_1560_openshift, its workers on that minor, and IBM's upgrade path listing 5.1 (synthetic: no OpenShift 5 is
// generally available as of 2026-11-28).
//
// Parameters:
//   - fx: the loaded fixtures.
//   - desired: spec.version.
func roksOn50(fx controlPlaneFixtures, desired string) ControlPlaneVersionInput {
	in := fx.roks(desired)
	in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "5.0.2_1560_openshift", "5.0.2_1560_openshift"
	for i := range in.Workers {
		in.Workers[i].KubeVersionActual, in.Workers[i].KubeVersionTarget = "5.0.2_1560_openshift", "5.0.2_1560_openshift"
	}
	in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 5, Minor: 1, Patch: 1, Build: 1570,
		Flavor: "openshift"})
	return in
}

// controlPlaneUpgrades returns an upgrade path that lists versions, a fresh copy for each input, so that a test case
// may change it. No versions gives IBM's empty list (a control plane with nothing to move to), never nil.
func controlPlaneUpgrades(versions ...kubernetesservice.ControlPlaneUpgradeVersion) *kubernetesservice.ControlPlaneUpgrades {
	return &kubernetesservice.ControlPlaneUpgrades{Versions: append([]kubernetesservice.ControlPlaneUpgradeVersion{}, versions...)}
}

// withCARotation returns in with the cluster's caCertRotationStatus set to status and its two dates (raw IBM values).
func withCARotation(in ControlPlaneVersionInput, status, triggerDate, completedDate string) ControlPlaneVersionInput {
	in.Cluster.CARotationStatus, in.Cluster.CARotationTriggerDate, in.Cluster.CARotationCompletedDate = status, triggerDate, completedDate
	return in
}

// withLiveControlPlane returns in with the control plane's lifecycle and the CA rotation fields of a getCluster capture
// of a CA rotation observed on IBM Cloud on 2026-11-26 (kubernetesservice testdata); the versions stay those of in.
func withLiveControlPlane(t *testing.T, in ControlPlaneVersionInput, fixture string) ControlPlaneVersionInput {
	t.Helper()
	live := loadCluster(t, fixture)
	in.Cluster.ControlPlaneState, in.Cluster.ControlPlaneStatus, in.Cluster.ControlPlaneHealth = live.ControlPlaneState, live.ControlPlaneStatus, live.ControlPlaneHealth
	in.Cluster.CARotationStatus, in.Cluster.CARotationTriggerDate, in.Cluster.CARotationCompletedDate = live.CARotationStatus,
		live.CARotationTriggerDate, live.CARotationCompletedDate
	return in
}

// controlPlaneRequested returns a status.versionUpdateRequest for version, requested ago before controlPlaneNow,
// attempts times.
func controlPlaneRequested(version string, ago time.Duration, attempts int32) controlplanev1.VersionUpdateRequest {
	return controlplanev1.VersionUpdateRequest{Version: version, LastRequestTime: metav1.NewTime(controlPlaneNow.Add(-ago)),
		Attempts: attempts}
}

// controlPlaneAccepted is controlPlaneRequested for a request that IBM took acceptedAgo before controlPlaneNow
// (status.versionUpdateRequest.acceptedTime).
func controlPlaneAccepted(version string, ago, acceptedAgo time.Duration, attempts int32) controlplanev1.VersionUpdateRequest {
	request := controlPlaneRequested(version, ago, attempts)
	request.AcceptedTime = metav1.NewTime(controlPlaneNow.Add(-acceptedAgo))
	return request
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
	"Service on the cluster's resource group. CAPIBM requests only a version IBM's upgrade path lists for the cluster, so " +
	"this is not IBM's refusal to skip versions; CAPIBM requests the update again at 2026-11-20T12:45:00Z"

// controlPlaneWorkersDenied is the message controlPlaneInputFailure writes for a 403 with IBM code E3c1a to the
// ListWorkers call of an IKS control plane whose spec asks for 1.37.
const controlPlaneWorkersDenied = "IBM Cloud Kubernetes Service refused listing the workers of IBM cluster iksclusterid00000001 " +
	"with HTTP 403 (IBM code E3c1a), so the control plane update to 1.37 waits: the credentials of the CAPIBM controller identity " +
	"need the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource " +
	"group; CAPIBM tries again at the next poll of the control plane"

// controlPlaneCurrent returns a VersionUpToDate=False condition with reason and message as util/conditions Set stores
// it for generation, the form ControlPlaneVersionInput.CurrentUpToDate takes.
func controlPlaneCurrent(reason, message string, generation int64) *metav1.Condition {
	return &metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(controlPlaneNow.Add(-time.Hour))}
}

// controlPlaneHeld returns the VersionUpToDate condition of IBM's Held answer of class (ClassCARotationInProgress or
// ClassControlPlaneNotDeployed) to the request status.versionUpdateRequest of in records, as heldControlPlaneRequest
// writes it for generation: the record heldRefusal reads.
func controlPlaneHeld(in ControlPlaneVersionInput, class kubernetesservice.ErrorClass, generation int64) *metav1.Condition {
	held := versionUpdateOutcome(class, nil, in.VersionUpdateRequest, "the CAPIBM controller identity")
	return controlPlaneCurrent(held.Reason, held.Message, generation)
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
		// accepted is true when the decision records that IBM took the request (AcceptedTime is controlPlaneNow).
		accepted bool
		message  []string
		// absent are parts the VersionUpToDate message must not contain.
		absent []string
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
				in := withCARotation(fx.iks("1.36"), "rotating", "2026-11-20T10:00:00+0000", "")
				in.Cluster.State = "critical"
				return in
			}},
		{name: "unsupported minor is named with the minors IBM lists", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM no longer supports 1.36: raise spec.version to 1.37, which IBM's upgrade path for this cluster lists"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State, in.Available = "unsupported", []string{"1.37"}
				return in
			}},
		{name: "unsupported minor while IBM lists nothing yet", status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM no longer supports 1.36: raise spec.version once IBM's upgrade path for this cluster lists a newer " +
				"version (status.controlPlaneVersion.available)"},
			absent: []string{"1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State = "unsupported"
				return in
			}},
		{name: "unsupported OpenShift 4.22 names both minors of the fork", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM no longer supports 4.22: raise spec.version to one of 4.23, 5.0, which IBM's upgrade path"},
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "4.22")
				in.Cluster.State, in.Available = "unsupported", []string{"4.23", "5.0"}
				return in
			}},
		{name: "end of support within 45 days is mentioned", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM ends support for 1.36 on 2027-01-03, so plan the update to 1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS = "2027-01-03T23:59:59+0000" // 44 days after controlPlaneNow
				in.Available = []string{"1.37"}
				return in
			}},
		{name: "end of support while IBM lists nothing names no minor", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM ends support for 1.36 on 2027-01-03, so plan the update to a version IBM's upgrade path for this cluster lists"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS = "2027-01-03T23:59:59+0000"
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
		{name: "pending marker on the requested minor", rolling: true, pending: true, accepted: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM shows control plane version 1.37.1_1517 as pending"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		{name: "pending target version on the next minor", rolling: true, pending: true, accepted: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane to 1.37.1_1517"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.TargetVersion = "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		// A state that says updating, with no target on the requested minor, is not taken for CAPIBM's request: when that
		// update ended, row 11 would report the request as failed at IBM.
		{name: "pending state updating without a target on the requested minor records nothing", rolling: true, pending: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane from 1.36.5_1537 (cluster state updating); the update to 1.37 waits " +
				"until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "updating"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		{name: "masterState updating without a target on the requested minor records nothing", rolling: true, pending: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane from 1.36.5_1537 (masterState updating); the update to 1.37 waits " +
				"until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState = "updating"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Minute, 1)
				return in
			}},
		// An IBM patch of the old minor while a request of CAPIBM's is on record is not that request either, in the plain
		// form (targetVersion) and in the arrow form, and a refusal of the request is kept while IBM patches.
		{name: "an IBM patch while a refused request is on record keeps the refusal and records nothing", rolling: true, pending: true,
			reason: controlPlanePermissionDeniedReason, message: []string{controlPlaneDenied},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.TargetVersion = "1.36.6_1540"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "an IBM patch in the arrow form after a lost request records nothing", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is applying control plane patch 1.36.6_1540; the update to 1.37 waits until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.36.6_1540 (pending)", "1.36.6_1540"
				in.Cluster.ControlPlaneState = "updating"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				return in
			}},
		// Once that patch is done, the request IBM never took is sent again: it is never judged failed.
		{name: "after an IBM patch a request IBM never took is sent again", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.6_1540", "1.36.6_1540"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 45*time.Minute, 1)
				return in
			}},
		{name: "the arrow form names the target without a targetVersion", rolling: true, pending: true, accepted: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane to 1.37.1_1517"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", ""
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
		// Whether IBM lists spec.version is IBM's upgrade path's to say, which row 1 does not read: the update waits for
		// IBM's, and rows 7 and 8 decide once it is done.
		{name: "pending with a version IBM may not list in the spec waits for IBM first", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"; the update to 1.38 waits until IBM finishes it"},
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

		// Row 1 with the form IBM was observed to report for a requested update (IKS e2e lane, 2026-11-17): the control
		// plane still runs the old version, and IBM took the request, which the decision records.
		{name: "live arrow form on the requested minor records that IBM took it", rolling: true, pending: true, accepted: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane to 1.37.1_1517"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.Cluster.ControlPlaneState = "updating"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Minute, 1)
				return in
			}},
		{name: "an acceptance on record is not written again", rolling: true, pending: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 10*time.Minute, 10*time.Minute, 1)
				return in
			}},
		{name: "masterState updating with the cluster state normal is pending (live)", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane from 1.36.5_1537 (masterState updating)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState = "updating"
				return in
			}},

		// Row F: IBM reports a failed update; only IBM can repair it, so nothing is requested, ever.
		{name: "update_failed is terminal and names the support case",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM reports that the control plane update to 1.37 of IBM cluster " + fx.iksCluster.ID +
				" failed (cluster state update_failed); the control plane runs 1.36.5_1537", "open an IBM support case for cluster " +
				fx.iksCluster.ID, "CAPIBM requests no control plane update while IBM reports the failure"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_failed"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 3*time.Hour, 3*time.Hour, 1)
				return in
			}},
		{name: "a failed update wins over the pending marker IBM may keep",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"(masterState update_failed)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.Cluster.ControlPlaneState = "update_failed"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
				return in
			}},
		{name: "a failed update without a request of CAPIBM's names no version",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM reports that a control plane update of IBM cluster " + fx.iksCluster.ID + " failed (cluster state update_failed)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_failed"
				return in
			}},
		{name: "a failed deployment of the control plane below spec.version is terminal",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM reports that a deployment of the control plane of IBM cluster " + fx.iksCluster.ID +
				" failed (masterState deploy_failed)", "CAPIBM requests no control plane update while IBM reports the failure"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState = "deploy_failed"
				return in
			}},
		// On spec.version a failure IBM reports (of a patch IBM applied, for example) concerns no update of CAPIBM's: the
		// condition stays True, as its API contract says, names the failure, and nothing is pending or requested, even
		// when IBM keeps its pending markers.
		{name: "a failure IBM reports on spec.version keeps the condition True and names it", status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself; " +
				"IBM reports a failed control plane update or deployment (masterState update_failed), which only IBM can repair: IBM is " +
				"notified, and if it persists for more than a day, open an IBM support case for cluster " + fx.iksCluster.ID},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.ControlPlaneState = "update_failed"
				return in
			}},
		{name: "a failed patch with the pending markers IBM keeps is not rolling out", status: metav1.ConditionTrue,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			message: []string{"IBM reports a failed control plane update or deployment (masterState deploy_failed)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.36.6_1540 (pending)", "1.36.6_1540"
				in.Cluster.ControlPlaneState = "deploy_failed"
				return in
			}},
		{name: "a failure on spec.version clears a request the control plane reached", status: metav1.ConditionTrue, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State = "update_failed"
				in.VersionUpdateRequest = controlPlaneAccepted("1.36", 3*time.Hour, 3*time.Hour, 1)
				return in
			}},

		// Row C: IBM canceled the update; the user must fix what blocks it, and CAPIBM sends it again an hour later.
		{name: "a canceled update names what to fix and when it is sent again", recheckAt: controlPlaneNow.Add(50 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason,
			message: []string{"IBM canceled the control plane update to 1.37 of IBM cluster " + fx.iksCluster.ID +
				" (cluster state update_canceled), because the cluster was not healthy enough for it; the control plane still runs " +
				"1.36.5_1537. Fix what blocks the update first: admission webhooks of the cluster that fail or time out. " +
				"CAPIBM requests the update again at 2026-11-20T12:50:00Z"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 10*time.Minute, 10*time.Minute, 1)
				return in
			}},
		{name: "a canceled ROKS update also names the ClusterOperators", recheckAt: controlPlaneNow.Add(50 * time.Minute),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason,
			message: []string{"(masterState update_cancelled)", "or ClusterOperators with Upgradeable=False (oc get clusteroperators)"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.Cluster.ControlPlaneState = "update_cancelled"
				in.VersionUpdateRequest = controlPlaneRequested("4.22_openshift", 10*time.Minute, 1)
				return in
			}},
		{name: "a canceled update is sent again after an hour, not taken for a failure", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", time.Hour, 59*time.Minute, 1)
				return in
			}},
		{name: "a request just sent while IBM still shows the cancellation is pending", rolling: true,
			recheckAt: controlPlaneNow.Add(3 * time.Minute),
			reason:    controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 2*time.Minute, 2)
				return in
			}},
		// IBM may keep its pending markers after it canceled an update (they show while its desired version differs from
		// the running one): the cancellation wins over them, so the update is not taken for one in progress, and it is
		// sent again at the resend time.
		{name: "a canceled update with the pending markers IBM keeps names what to fix", recheckAt: controlPlaneNow.Add(30 * time.Minute),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason,
			message: []string{"IBM canceled the control plane update to 1.37", "CAPIBM requests the update again at 2026-11-20T12:30:00Z"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 30*time.Minute, 30*time.Minute, 1)
				return in
			}},
		{name: "a canceled update with the pending markers IBM keeps is sent again after an hour", request: true, rolling: true,
			attempts: 2, reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 61*time.Minute, 60*time.Minute, 1)
				return in
			}},
		{name: "a canceled update with the pending markers IBM keeps is sent again hours later too", request: true, rolling: true,
			attempts: 3, reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState = "update_cancelled"
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 5*time.Hour, 5*time.Hour, 2)
				return in
			}},
		{name: "a resend within the grace while IBM still shows the cancellation and its markers is held", rolling: true,
			recheckAt: controlPlaneNow.Add(3 * time.Minute),
			reason:    controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message:   []string{"CAPIBM requested the control plane update to 1.37 at 2026-11-20T11:58:00Z; waiting for IBM to show it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 2*time.Minute, 2)
				return in
			}},
		{name: "a canceled minor the spec already has is up to date", status: metav1.ConditionTrue,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State = "update_canceled"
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
		{name: "a record of a minor the spec no longer asks for is cleared", status: metav1.ConditionTrue, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			in: func() ControlPlaneVersionInput {
				// spec.version went back to the control plane's minor after a failed update.
				in := fx.iks("1.36")
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 5*time.Hour, 5*time.Hour, 1)
				return in
			}},

		// Rows 4 and 5: guards before an update. Row 4 holds the update in every step of a CA rotation before
		// rotation_complete (IBM's documentation) and for a status CAPIBM does not know (fail-safe), with IBM's exact
		// values and the dates IBM sets per step.
		{name: "CA rotation: IBM creates the new CA", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM is creating a new CA for cluster", "(CA rotation status create_in_progress)",
				"the update to 1.37 waits until the rotation completes"},
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.iks("1.37"), "create_in_progress", "2026-11-20T10:00:00+0000", "")
			}},
		{name: "CA rotation: a rotation CAPIBM drives waits for the workers", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM created a new CA for cluster", "(CA rotation status ready_for_rotation)",
				caWorkersReplacedBy + ", and then CAPIBM rotates to the new CA (spec.certificateAuthority.rotateAfter; " +
					"CertificateAuthorityUpToDate shows the progress)",
				"so the update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				in := withCARotation(fx.iks("1.37"), "ready_for_rotation", "2026-11-20T10:00:00+0000", "2026-11-20T10:06:00+0000")
				in.CARotateAfter = in.Now.Add(-time.Hour)
				return in
			}},
		{name: "CA rotation: ROKS rotation started outside CAPIBM names the field that lets CAPIBM finish it", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"(CA rotation status ready_for_rotation)",
				"set spec.certificateAuthority.rotateAfter to 2026-11-20T10:00:00Z, when its create step began, to let CAPIBM finish " +
					"it: " + caWorkersReplacedBy + ", and CAPIBM rotates to the new CA", "so the update to 4.22 waits"},
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.roks("4.22"), "ready_for_rotation", "2026-11-20T10:00:00+0000", "2026-11-20T10:06:00+0000")
			}},
		{name: "CA rotation: IBM rotates", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM is rotating cluster", "to its new CA (CA rotation status rotating)",
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes"},
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.iks("1.37"), "rotating", "2026-11-21T10:00:00+0000", "")
			}},
		{name: "CA rotation: an unknown status holds fail-safe", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{`IBM reports CA rotation status "rotation_paused"`, "which CAPIBM does not know",
				"waits until IBM reports rotation_complete or another known status"},
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.iks("1.37"), "rotation_paused", "2026-11-21T10:00:00+0000", "")
			}},
		{name: "CA rotation: the CLI's sentence is not an API value and holds fail-safe",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{`IBM reports CA rotation status "CA certificate rotation complete."`},
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.iks("1.37"), "CA certificate rotation complete.", "", "")
			}},
		// The bug the exact values fix: rotation_complete stays for good after a rotation and must not hold anything.
		{name: "CA rotation complete does not hold", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.iks("1.37"), "rotation_complete", "2026-11-01T10:00:00+0000", "2026-11-01T10:09:00+0000")
			}},
		{name: "ROKS CA rotation complete does not hold", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				return withCARotation(fx.roks("4.22"), "rotation_complete", "2026-11-01T10:00:00+0000", "2026-11-01T10:09:00+0000")
			}},
		// Confirmed by the IKS API team (2026-11-28): warning and critical do not prohibit state transitions, so neither
		// holds a requested control plane update.
		{name: "a critical cluster gets the update", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "critical"
				return in
			}},
		{name: "a cluster in warning gets the update", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "warning"
				return in
			}},
		{name: "an unavailable cluster holds the update", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM cluster state unavailable does not allow a control plane update; the update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "unavailable"
				return in
			}},
		// IBM refreshes the control plane during a CA step (live capture of 2026-11-26, masterState updating): row 4
		// names the CA rotation, ahead of row 5's control plane state.
		{name: "a control plane IBM refreshes for a CA rotation is held as a CA rotation", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM is rotating cluster", "(CA rotation status rotating)", "so the update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				return withLiveControlPlane(t, fx.iks("1.37"), "iks-getCluster-ca-rotating-control_plane_updating.json")
			}},
		// IBM takes no control plane update while it refreshes the control plane (400 Ef9cc, observed on IBM Cloud
		// 2026-11-26). Outside a CA step masterState updating counts as an update IBM runs (IsVersionUpdatePending,
		// fail-safe), so row 1 holds the request before row 5 can.
		{name: "a control plane IBM refreshes outside a CA rotation is held by row 1", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is updating the control plane from 1.36.5_1537 (masterState updating); the update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState, in.Cluster.ControlPlaneStatus = "updating", "Refresh in progress."
				return in
			}},
		// Row 5: a control plane IBM still deploys takes no update either.
		{name: "a control plane IBM still deploys is held by row 5", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM reports masterState deploying for cluster " + fx.iksCluster.ID,
				"IBM takes no control plane update while it refreshes or deploys the control plane, so the update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState, in.Cluster.ControlPlaneStatus = "deploying", "Deploy in progress."
				return in
			}},
		// A refresh after a completed CA rotation is not a CA step (IsControlPlaneRefreshingForCA is false), so
		// masterState updating counts as an update IBM runs (IsVersionUpdatePending, fail-safe) and row 1 holds the
		// request before row 5.
		{name: "a control plane IBM refreshes after a completed CA rotation is held by row 1", rolling: true, pending: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"(masterState updating); the update to 4.22 waits until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := withCARotation(fx.roks("4.22"), "rotation_complete", "2026-11-26T02:04:33+0000", "2026-11-26T02:46:21+0000")
				in.Cluster.ControlPlaneState = "updating"
				return in
			}},
		// Row 5 holds only what IBM refuses: after a canceled update (masterState update_canceled) the owner fixes the cause
		// and the update is requested again (confirmed by the IKS API team), so nothing on record still means a request.
		{name: "masterState update_canceled with nothing on record requests the update", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.Cluster.ControlPlaneState, in.Cluster.ControlPlaneStatus = "update_canceled", "Update canceled."
				return in
			}},
		// "" is every cluster that never rotated and IBM's error path: fail-open (the live captures carry it).
		{name: "IBM's empty CA rotation status does not hold", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in:     func() ControlPlaneVersionInput { return withCARotation(fx.iks("1.37"), "", "", "") }},
		// IBM's control plane health never blocks an update (confirmed by the IKS API team).
		{name: "unhealthy control plane does not block", request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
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

		// Row 6: the spec asks for what IBM cannot do.
		{name: "downgrade", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason,
			message: []string{"spec.version 1.35 is below the control plane's minor 1.36 (IBM version 1.36.5_1537)", "set spec.version to 1.36"},
			in:      func() ControlPlaneVersionInput { return fx.iks("1.35") }},

		// Row 7: IBM's upgrade path lists a minor on the way to spec.version, not spec.version.
		{name: "version skip", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"IBM's upgrade path for IBM cluster iksclusterid00000001 lists 1.37 above the control plane's minor 1.36, " +
				"not spec.version 1.38: IBM updates a control plane only to a version it lists, so set spec.version to 1.37 first and " +
				"raise it again once the control plane runs it"},
			in: func() ControlPlaneVersionInput { return fx.iks("1.38") }},
		{name: "another major IBM does not list is a skip", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"not spec.version 2.0", "set spec.version to 1.37 first"},
			in:      func() ControlPlaneVersionInput { return fx.iks("2.0") }},
		{name: "OpenShift 4.22 forks: a minor beyond both names both", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"lists 4.23, 5.0 above the control plane's minor 4.22, not spec.version 5.1", "set spec.version to one of 4.23, 5.0 first"},
			in:      func() ControlPlaneVersionInput { return roksOn422(fx, "5.1") }},
		// Which listed minor is on the way is IBM's order of minors (belowInIBMOrder), not ibmversion order: 4.23 is one
		// minor below 5.1 in CAPIBM's default count between 4.23 and OpenShift 5 (not yet verified against IBM Cloud;
		// MinorsApart), so a path that lists only 4.23 is a skip for 5.1. For 5.0 it is not (row 8 below).
		{name: "OpenShift 4.22 with only 4.23 listed: 4.23 is on the way to 5.1",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"lists 4.23 above the control plane's minor 4.22, not spec.version 5.1", "set spec.version to 4.23 first"},
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "5.1")
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560,
					Flavor: "openshift"})
				return in
			}},

		// Row 8: IBM's upgrade path lists nothing on the way to spec.version.
		{name: "a control plane on the newest version lists nothing (the live answer)",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"IBM's upgrade path for IBM cluster iksclusterid00000001 does not list Kubernetes 1.37 for its control plane, " +
				"which runs 1.36.5_1537 (IBM lists: none); CAPIBM requests only a version IBM lists, and " +
				"status.controlPlaneVersion.available shows them"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.UpgradePath = controlPlaneUpgrades()
				return in
			}},
		{name: "a control plane patch IBM lists is no minor update",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"(IBM lists: none)"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 36, Patch: 6, Build: 1550})
				return in
			}},
		{name: "ROKS: a listed minor above spec.version is not on the way to it",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"does not list Red Hat OpenShift 4.22 for its control plane, which runs 4.21.35_1537_openshift (IBM lists: 4.23)"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 1, Build: 1540})
				return in
			}},
		// OpenShift 4.22 forks into 4.23 and 5.0, which IBM counts as the same distance from 4.22 (confirmed by the IKS
		// API team, 2026-11-28), so 4.23 is not on the way to 5.0 although ibmversion orders it below: a path that lists
		// 4.23 alone does not offer 5.0, and CAPIBM does not send the control plane onto the 4.23 branch, from which IBM
		// need not list 5.0 at all.
		{name: "ROKS 4.22 with only 4.23 listed does not offer 5.0, and 4.23 is no step to it",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			message: []string{"IBM's upgrade path for IBM cluster roksclusterid0000002 does not list Red Hat OpenShift 5.0 for its " +
				"control plane, which runs 4.22.16_1540_openshift (IBM lists: 4.23)"},
			absent: []string{"first"},
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "5.0")
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560,
					Flavor: "openshift"})
				return in
			}},
		{name: "the offered versions of new clusters do not count", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			in: func() ControlPlaneVersionInput {
				// IBM offers 1.37 for new clusters (/versions), but its upgrade path for this control plane lists
				// nothing.
				in := fx.iks("1.37")
				in.UpgradePath = controlPlaneUpgrades()
				return in
			}},

		// The fork after OpenShift 4.22: both listed minors are requested, the new major in the same minor-only form.
		{name: "OpenShift 4.22 to the listed 4.23", request: true, rolling: true, attempts: 1,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requests the control plane update from 4.22.16_1540_openshift to 4.23"},
			in:      func() ControlPlaneVersionInput { return roksOn422(fx, "4.23") }},
		{name: "OpenShift 4.22 to the listed 5.0", request: true, rolling: true, attempts: 1,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requests the control plane update from 4.22.16_1540_openshift to 5.0"},
			in:      func() ControlPlaneVersionInput { return roksOn422(fx, "5.0") }},
		// IBM counts OpenShift 5.0 as one minor above 4.22, in 4.23's place (confirmed by the IKS API team, 2026-11-28),
		// so the one-minor ROKS rule counts across the major as within it: 4.22 workers stay under a 5.0 control plane
		// (the row above), 4.21 workers block 4.22 -> 5.0, and 4.22 workers block 5.0 -> 5.1.
		{name: "OpenShift 4.22 to 5.0 while a worker runs 4.21 blocks (two minors in IBM's count)",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			// IBM's rule, with the note on how IBM counts across the major, followed, as within a major, by what brings
			// the pool's workers onto the control plane's minor under its policy (skewRemedy).
			message: []string{"IBM refuses a control plane update to 5.0 while a worker runs more than 1 minor(s) below it (IBM " +
				"counts OpenShift 5.0 as one minor above 4.22, as it counts 4.23): worker w-421; CAPIBM never forces it, so " +
				"the update waits until they run the control plane's minor: IBMCloudManagedMachinePool roks-default " +
				"(spec.workerUpdates.policy Manual) keeps its workers on their minor: set its spec.rollout.after to replace " +
				"them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic"},
			absent: []string{"CAPIBM cannot count", "IBM documents no worker rule"},
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "5.0")
				lagging := controlPlaneWorker("w-421", "4.21.40_1540_openshift")
				lagging.PoolID = "p-roks"
				in.Workers = append(in.Workers, lagging)
				in.Pools = []ControlPlaneSkewPool{{Name: "roks-default", PoolID: "p-roks", Policy: infrav1.WorkerUpdatePolicyManual}}
				return in
			}},
		{name: "OpenShift 4.22 to 4.23 while a worker runs 4.22 is allowed (IBM's one-minor rule within a major)",
			request: true, rolling: true, attempts: 1,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "4.23")
				in.Workers = append(in.Workers, controlPlaneWorker("w-422", "4.22.17_1545_openshift"))
				return in
			}},
		{name: "OpenShift 5.0 to 5.1 while a worker runs 4.22 blocks (two minors in IBM's count)",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			message: []string{"IBM refuses a control plane update to 5.1 while a worker runs more than 1 minor(s) below it (IBM " +
				"counts OpenShift 5.0 as one minor above 4.22, as it counts 4.23): worker w-422; CAPIBM never forces it"},
			in: func() ControlPlaneVersionInput {
				in := roksOn50(fx, "5.1")
				in.Workers = append(in.Workers, controlPlaneWorker("w-422", "4.22.17_1545_openshift"))
				return in
			}},
		// 4.23 -> 5.1 is one minor in CAPIBM's default count between 4.23 and OpenShift 5 (MinorsApart; not yet verified
		// against IBM Cloud): should IBM count two, it refuses the request, VersionUpdateCallOutcome reports its code,
		// and CAPIBM never forces it.
		{name: "OpenShift 5.0 to 5.1 while a worker runs 4.23 is allowed (one minor in CAPIBM's default count)",
			request: true, rolling: true, attempts: 1,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requests the control plane update from 5.0.2_1560_openshift to 5.1"},
			in: func() ControlPlaneVersionInput {
				in := roksOn50(fx, "5.1")
				in.Workers = append(in.Workers, controlPlaneWorker("w-423", "4.23.3_1560_openshift"))
				return in
			}},
		{name: "OpenShift 5.0 to 5.1 with every worker on 5.0 is requested", request: true, rolling: true, attempts: 1,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"CAPIBM requests the control plane update from 5.0.2_1560_openshift to 5.1"},
			in:      func() ControlPlaneVersionInput { return roksOn50(fx, "5.1") }},
		// A major IBM has not placed in its order of minors (none exists as of 2026-11-28): CAPIBM's own default holds a
		// worker below the control plane's minor and says so, never as IBM's refusal.
		{name: "OpenShift 5.9 to a listed 6.0 while a worker runs 5.8 blocks by CAPIBM's default",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason,
			message: []string{"CAPIBM cannot count how many minors IBM puts between a worker of another major and 6.0, so it " +
				"requests the update to 6.0 only once every worker runs at least 5.9, the control plane's minor (CAPIBM " +
				"never forces an update), and an older minor runs on worker w-58; the update waits until they run the " +
				"control plane's minor: "},
			absent: []string{"IBM refuses"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("6.0")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "5.9.1_1600_openshift", "5.9.1_1600_openshift"
				for i := range in.Workers {
					in.Workers[i].KubeVersionActual, in.Workers[i].KubeVersionTarget = "5.9.1_1600_openshift", "5.9.1_1600_openshift"
				}
				in.Workers = append(in.Workers, controlPlaneWorker("w-58", "5.8.4_1600_openshift"))
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 6, Minor: 0, Patch: 1, Build: 1600})
				return in
			}},

		// The path numbering row, a guard: IBM sends OpenShift's numbers for an OpenShift control plane (observed on IBM
		// Cloud 2026-11-29), and a path numbered for the other product would be reported, never read as "nothing listed".
		{name: "an OpenShift control plane whose path lists Kubernetes numbers is not decided on",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			message: []string{"CAPIBM cannot read IBM's upgrade path for IBM cluster roksclusterid0000002: it lists " +
				"1.35.2_1520 (openshift), and CAPIBM reads the path of a Red Hat OpenShift control plane only as OpenShift " +
				"versions (not 1.x), so the control plane update to 4.23 waits (CAPIBM requests only a version that path lists); " +
				"CAPIBM reads the path again within the hour"},
			absent: []string{"VersionNotAvailable", "IBM lists: none"},
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "4.23")
				in.UpgradePath = controlPlaneUpgrades(
					kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 35, Patch: 2, Build: 1520, Flavor: "openshift"})
				return in
			}},
		{name: "a Kubernetes control plane whose path lists OpenShift numbers is not decided on",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			message: []string{"it lists 4.23.3_1560, and CAPIBM reads the path of a Kubernetes control plane only as Kubernetes " +
				"1.x versions, so the control plane update to 1.37 waits"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.UpgradePath = controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 37, Patch: 1, Build: 1517},
					kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560})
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

		// Rows 10 to 12: request, grace, failed update.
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
		// A request IBM never took (no acceptedTime: the call failed in transit, or its answer was lost and IBM shows
		// nothing) is sent again once the grace has passed; IBM shows an update it took at once (confirmed by the IKS
		// API team), so this is no failed update.
		{name: "a request IBM never took is sent again after the grace", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", VersionUpdatePendingGrace, 1)
				return in
			}},
		{name: "a request IBM never took is sent again whatever the count", request: true, rolling: true, attempts: 11,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 10)
				return in
			}},
		// Row 11: IBM took the update and the control plane is back on the old minor: failed, never requested again.
		{name: "an update IBM took that fell back to the old minor failed",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM took the control plane update to 1.37 of IBM cluster " + fx.iksCluster.ID + " at 2026-11-20T11:30:00Z, " +
				"but the control plane still runs 1.36.5_1537 and IBM shows no update in progress",
				"Only IBM can repair it: open an IBM support case for cluster " + fx.iksCluster.ID,
				"CAPIBM does not request this update again; to request it once IBM has repaired the control plane, set spec.version " +
					"to 1.36 and, once VersionUpToDate is True, back to 1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 31*time.Minute, 30*time.Minute, 1)
				return in
			}},
		{name: "a failed update stays failed days later",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 72*time.Hour, 72*time.Hour, 1)
				return in
			}},
		{name: "ROKS failed update", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM took the control plane update to 4.22", "set spec.version to 4.21 and, once VersionUpToDate is True, back to 4.22"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.VersionUpdateRequest = controlPlaneAccepted("4.22_openshift", 2*time.Hour, 2*time.Hour, 1)
				return in
			}},
		{name: "an update IBM took is not judged within the grace after IBM took it", rolling: true,
			recheckAt: controlPlaneNow.Add(3 * time.Minute),
			reason:    controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 10*time.Minute, 2*time.Minute, 1)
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
		{name: "UpdateControlPlaneVersion 403 is sent again an hour later whatever the count", request: true, rolling: true, attempts: 4,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 4*time.Hour-time.Minute, 3)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 is sent again at the resend time", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "UpdateControlPlaneVersion 403 of an earlier generation is not kept", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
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
		{name: "ROKS UpdateControlPlaneVersion 403 is kept by its OpenShift version", recheckAt: controlPlaneNow.Add(45 * time.Minute),
			reason:  controlPlanePermissionDeniedReason,
			message: []string{"refused the control plane update to 4.22_openshift with HTTP 403"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.VersionUpdateRequest = controlPlaneRequested("4.22_openshift", 15*time.Minute, 1)
				refused := versionUpdateOutcome(kubernetesservice.ClassPermissionDenied, &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion,
					StatusCode: http.StatusForbidden}, in.VersionUpdateRequest, "the CAPIBM controller identity")
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(refused.Reason, refused.Message, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		// A 403 to the ListWorkers call of this step has the reason PermissionDenied too, but it is no record of IBM's
		// refusal of UpdateControlPlaneVersion: once the listing works again, rows 10 and 11 report the request on
		// record.
		{name: "a ListWorkers 403 is not kept as a refusal after the grace", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneWorkersDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "a ListWorkers 403 is not kept as a refusal within the grace", rolling: true,
			recheckAt: controlPlaneNow.Add(4 * time.Minute),
			reason:    controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message:   []string{"CAPIBM requested the control plane update to 1.37 at 2026-11-20T11:59:00Z; waiting for IBM to show it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneWorkersDenied, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "version skip refusal is kept until the spec changes",
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
			message: []string{"IBM refused the control plane update to 1.37 as a version skip"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 48*time.Hour, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
					"IBM refused the control plane update to 1.37 as a version skip; set spec.version to a version "+
						"status.controlPlaneVersion.available lists",
					controlPlaneGeneration)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "row 7 skip of a changed spec is not a refusal", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				// spec.version went 1.37 -> 1.38 (row 7 wrote VersionSkipNotAllowed for generation 2) -> 1.37.
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
					"IBM's upgrade path for IBM cluster iksclusterid00000001 lists 1.37 above the control plane's minor 1.36, not "+
						"spec.version 1.38", controlPlaneGeneration-1)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "upgrade pending condition is not a refusal", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
					"CAPIBM requests the control plane update from 1.36.5_1537 to 1.37", controlPlaneGeneration)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "true condition is not a refusal", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration)
				in.CurrentUpToDate.Status, in.Generation = metav1.ConditionTrue, controlPlaneGeneration
				return in
			}},

		// The Held row: IBM refused the request on record for a state that passes on its own and took nothing (409 E27fd, 400
		// Ef9cc, observed on IBM Cloud 2026-11-26), while this GetCluster does not show that state. Nothing is sent for
		// controlPlaneHeldRetry after the request, whatever starts the reconcile (its status writes start the next one
		// at once); then the request goes out again as the same attempt.
		{name: "a Held CA rotation answer sends nothing for a minute", recheckAt: controlPlaneNow.Add(59 * time.Second),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM refused the control plane update to 1.37 because a CA rotation of the cluster is in progress"},
			in: func() ControlPlaneVersionInput {
				in := withCARotation(fx.iks("1.37"), "", "", "") // IBM's empty answer of its error path
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "a Held control-plane-not-deployed answer sends nothing for a minute", recheckAt: controlPlaneNow.Add(30 * time.Second),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM refused the control plane update to 4.22_openshift because the control plane is not in the deployed state"},
			in: func() ControlPlaneVersionInput {
				in := fx.roks("4.22")
				in.VersionUpdateRequest = controlPlaneRequested("4.22_openshift", 30*time.Second, 3)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassControlPlaneNotDeployed, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "a Held answer of an earlier generation still holds: IBM held it for its own state", recheckAt: controlPlaneNow.Add(50 * time.Second),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 10*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration+1
				return in
			}},
		{name: "a Held answer is requested again after a minute as the same attempt", request: true, rolling: true, attempts: 2, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Minute, 2)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		// Once IBM's state shows the hold, rows 4 and 5 hold without a call and drop the record, so the request after the
		// state has passed is a first attempt, without the grace and failure rows of a request IBM took.
		{name: "row 4 drops the record of a Held answer", clear: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM is rotating cluster", "IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so the update to 1.37 waits until the rotation completes"},
			in: func() ControlPlaneVersionInput {
				in := withLiveControlPlane(t, fx.iks("1.37"), "iks-getCluster-ca-rotating-control_plane_updating.json")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "row 5 drops the record of a Held answer", clear: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM reports masterState deploying for cluster " + fx.iksCluster.ID},
			in: func() ControlPlaneVersionInput {
				// deploying: outside a CA step masterState updating is row 1's, which drops the record as well.
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneState, in.Cluster.ControlPlaneStatus = "deploying", "Deploy in progress."
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassControlPlaneNotDeployed, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "row 1 drops the record of a Held answer while IBM applies a patch of its own", rolling: true, pending: true, clear: true,
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"IBM is applying control plane patch 1.36.6_1540", "the update to 1.37 waits until IBM finishes it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.TargetVersion = "1.36.6_1540"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassControlPlaneNotDeployed, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		// IBM shows an update to the requested minor, so IBM took that update (someone else requested it): row 1 records its
		// acceptance (requestInFlight requires IBM's target on the requested minor) and keeps the record for row 2.
		{name: "row 1 keeps the record of a Held answer while IBM shows the requested minor", rolling: true, pending: true, accepted: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion, in.Cluster.TargetVersion = "1.37.1_1517 (pending)", "1.37.1_1517"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		// Rows F and C drop a Held record as well: IBM took nothing, so neither a failure nor a cancellation IBM reports is
		// one of that request. Row F names no update of CAPIBM's and clears the record; row C leaves the record to the Held
		// row, which sends the request again as the same attempt once controlPlaneHeldRetry has passed.
		{name: "row F drops the record of a Held answer and names no update of CAPIBM's", clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			message: []string{"IBM reports that a control plane update of IBM cluster " + fx.iksCluster.ID +
				" failed (cluster state update_failed); the control plane runs 1.36.5_1537"},
			absent: []string{"the control plane update to 1.37"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_failed"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "row C leaves a Held record to the Held row, which requests it again as the same attempt",
			request: true, rolling: true, attempts: 1, clear: true,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.State = "update_canceled"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", VersionUpdatePendingGrace+time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		// Only IBM's Held answer to the request on record is one: row 4's own message, or a Held answer that names another
		// version, leaves the record to the grace and failure rows. A request IBM never took (no acceptedTime) is sent again
		// after the grace as the next attempt; a Held record would be sent again as the same attempt.
		{name: "row 4's BlockedByCARotation is no Held answer", request: true, rolling: true, attempts: 2,
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
					"IBM is rotating cluster "+fx.iksCluster.ID+" to its new CA (CA rotation status rotating); the control plane update "+
						"to 1.37 waits until the rotation completes", controlPlaneGeneration)
				in.Generation = controlPlaneGeneration
				return in
			}},
		{name: "a Held answer for another version is not kept", rolling: true, recheckAt: controlPlaneNow.Add(4*time.Minute + 30*time.Second),
			reason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			message: []string{"waiting for IBM to show it"},
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.36", 30*time.Second, 1)
				held := controlPlaneHeld(in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 30*time.Second, 1)
				in.CurrentUpToDate, in.Generation = held, controlPlaneGeneration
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
		{name: "a held request reports the hold, not a later skew", rolling: true, recheckAt: controlPlaneNow.Add(3 * time.Minute),
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 2*time.Minute, 1)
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
			g.Expect(got.NeedsUpgradePath).To(BeFalse())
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
			for _, part := range tc.absent {
				g.Expect(got.UpToDate.Message).NotTo(ContainSubstring(part))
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
			if tc.accepted {
				g.Expect(got.AcceptedTime).To(Equal(metav1.NewTime(controlPlaneNow)))
			} else {
				g.Expect(got.AcceptedTime.IsZero()).To(BeTrue())
			}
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

// TestDecideControlPlaneActionSkewNamesThePools checks the BlockedByWorkerSkew message pool by pool: a Manual pool
// (also with the policy omitted) keeps its workers on their minor until its owner sets spec.rollout.after or switches
// it to Automatic, an Automatic pool replaces them itself, and the workers of an IBM pool no IBMCloudManagedMachinePool
// manages are the owner's to replace. While an IBMCloudManagedMachinePool of the Cluster has no status.poolID yet (a new
// pool, or right after clusterctl move until it adopts its IBM pool again), an IBM pool none of the others records may be
// its, so no IBM pool is called unmanaged then. CAPIBM never forces the update. The pools are named sorted and bounded.
func TestDecideControlPlaneActionSkewNamesThePools(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	inPool := func(id, poolID string) kubernetesservice.Worker {
		w := controlPlaneWorker(id, "1.34.12_1520")
		w.PoolID = poolID
		return w
	}
	const head = "IBM refuses a control plane update to 1.37 while a worker runs more than 2 minor(s) below it: "
	testCases := []struct {
		name    string
		workers []kubernetesservice.Worker
		pools   []ControlPlaneSkewPool
		want    string
	}{
		{name: "a Manual pool names the rollout.after or the Automatic policy",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a"), inPool("w-b", "p-a")},
			pools:   []ControlPlaneSkewPool{{Name: "my-iks-default", PoolID: "p-a", Policy: infrav1.WorkerUpdatePolicyManual}},
			want: head + "workers w-a, w-b; CAPIBM never forces it, so the update waits until they run the control plane's minor: " +
				"IBMCloudManagedMachinePool my-iks-default (spec.workerUpdates.policy Manual) keeps its workers on their minor: set " +
				"its spec.rollout.after to replace them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic"},
		{name: "an omitted policy is Manual",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a")},
			pools:   []ControlPlaneSkewPool{{Name: "my-iks-default", PoolID: "p-a"}},
			want: head + "worker w-a; CAPIBM never forces it, so the update waits until they run the control plane's minor: " +
				"IBMCloudManagedMachinePool my-iks-default (spec.workerUpdates.policy Manual) keeps its workers on their minor: set " +
				"its spec.rollout.after to replace them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic"},
		{name: "Manual, Automatic and unmanaged pools each get their remedy",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a"), inPool("w-b", "p-b"), inPool("w-c", "p-c"),
				inPool("w-d", "p-d"), inPool("w-e", "p-x")},
			pools: []ControlPlaneSkewPool{{Name: "z-manual", PoolID: "p-a", Policy: infrav1.WorkerUpdatePolicyManual},
				{Name: "a-manual", PoolID: "p-b"}, {Name: "auto", PoolID: "p-c", Policy: infrav1.WorkerUpdatePolicyAutomatic},
				{Name: "fine", PoolID: "p-fine"}},
			want: head + "workers w-a, w-b, w-c and 2 more; CAPIBM never forces it, so the update waits until they run the control plane's " +
				"minor: IBMCloudManagedMachinePools a-manual, z-manual (spec.workerUpdates.policy Manual) keep their workers on " +
				"their minor: set their spec.rollout.after to replace them onto the control plane's minor, or set their " +
				"spec.workerUpdates.policy: Automatic; IBMCloudManagedMachinePool auto (spec.workerUpdates.policy Automatic) " +
				"replaces its workers onto the control plane's minor, as spec.rollout.strategy says once the disruption checks allow it; " +
				"IBM pools p-d, " +
				"p-x, which no IBMCloudManagedMachinePool manages: replace their workers yourself with `ibmcloud ks worker " +
				"replace --update`"},
		{name: "a pool without a poolID makes no IBM pool unmanaged",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a"), inPool("w-b", "p-x")},
			pools:   []ControlPlaneSkewPool{{Name: "held", PoolID: "p-a"}, {Name: "moved", Policy: infrav1.WorkerUpdatePolicyAutomatic}},
			want: head + "workers w-a, w-b; CAPIBM never forces it, so the update waits until they run the control plane's minor: " +
				"IBMCloudManagedMachinePool held (spec.workerUpdates.policy Manual) keeps its workers on their minor: set its " +
				"spec.rollout.after to replace them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic; IBM " +
				"pool p-x, which no IBMCloudManagedMachinePool has recorded as its own yet: IBMCloudManagedMachinePool moved has " +
				"no status.poolID yet (for example right after clusterctl move, until it adopts its IBM pool again), so CAPIBM " +
				"names how its workers reach the control plane's minor once every pool has recorded its IBM pool"},
		{name: "several pools without a poolID and several IBM pools none records",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-y"), inPool("w-b", "p-x")},
			pools:   []ControlPlaneSkewPool{{Name: "new-b"}, {Name: "new-a"}, {Name: "fine", PoolID: "p-fine"}},
			want: head + "workers w-a, w-b; CAPIBM never forces it, so the update waits until they run the control plane's minor: IBM " +
				"pools p-x, p-y, which no IBMCloudManagedMachinePool has recorded as its own yet: IBMCloudManagedMachinePools " +
				"new-a, new-b have no status.poolID yet (for example right after clusterctl move, until they adopt their IBM pools " +
				"again), so CAPIBM names how their workers reach the control plane's minor once every pool has recorded its IBM pool"},
		{name: "a pool without a poolID changes nothing while every skewed worker's pool is recorded",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a")},
			pools:   []ControlPlaneSkewPool{{Name: "held", PoolID: "p-a"}, {Name: "new"}},
			want: head + "worker w-a; CAPIBM never forces it, so the update waits until they run the control plane's minor: " +
				"IBMCloudManagedMachinePool held (spec.workerUpdates.policy Manual) keeps its workers on their minor: set its " +
				"spec.rollout.after to replace them onto the control plane's minor, or set its spec.workerUpdates.policy: Automatic"},
		{name: "many Manual pools are bounded",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a"), inPool("w-b", "p-b"), inPool("w-c", "p-c"), inPool("w-d", "p-d")},
			pools: []ControlPlaneSkewPool{{Name: "d", PoolID: "p-d"}, {Name: "c", PoolID: "p-c"}, {Name: "b", PoolID: "p-b"},
				{Name: "a", PoolID: "p-a"}},
			want: head + "workers w-a, w-b, w-c and 1 more; CAPIBM never forces it, so the update waits until they run the control plane's " +
				"minor: IBMCloudManagedMachinePools a, b, c and 1 more (spec.workerUpdates.policy Manual) keep their workers on " +
				"their minor: set their spec.rollout.after to replace them onto the control plane's minor, or set their " +
				"spec.workerUpdates.policy: Automatic"},
		{name: "without the pools every worker is the owner's",
			workers: []kubernetesservice.Worker{inPool("w-a", "p-a")},
			want: head + "worker w-a; CAPIBM never forces it, so the update waits until they run the control plane's minor: IBM pool " +
				"p-a, which no IBMCloudManagedMachinePool manages: replace its workers yourself with `ibmcloud ks worker replace " +
				"--update`"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			in.Workers = append(in.Workers, tc.workers...)
			in.Pools = tc.pools
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.RequestUpdate).To(BeFalse(), "CAPIBM never forces the update")
			g.Expect(got.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByWorkerSkewReason))
			g.Expect(got.UpToDate.Message).To(Equal(tc.want))
		})
	}
}

// TestDecideControlPlaneActionAsksForInputs shows that the decision asks for IBM's upgrade path only at rows 7 and 8,
// after the rows that hold a request on record, and for the worker listing only right before a request, so that a
// reconcile that requests nothing makes no IBM call beyond GetCluster (the status report reads the path through the
// cache).
func TestDecideControlPlaneActionAsksForInputs(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	noWorkers := func(in *ControlPlaneVersionInput) { in.Workers, in.WorkersListed = nil, false }
	noPath := func(in *ControlPlaneVersionInput) {
		noWorkers(in)
		in.UpgradePath = nil
	}
	testCases := []struct {
		name   string
		mutate func(in *ControlPlaneVersionInput)
		// want is the input asked for: "path", "workers", or "" for none.
		want string
		// reason is the VersionUpToDate reason when nothing is asked for.
		reason string
	}{
		{name: "a raise without the upgrade path asks for it, not for workers", want: "path", mutate: noPath},
		{name: "a raise to a minor IBM does not list asks for the path", want: "path",
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.DesiredVersion = "1.38"
			}},
		{name: "a raise without the worker listing", mutate: noWorkers, want: "workers"},
		{name: "a minor the path does not list never asks for workers",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.UpgradePath = controlPlaneUpgrades()
			}},
		{name: "pending grace asks for nothing",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Minute, 1)
			}},
		{name: "a failed update asks for nothing",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 20*time.Hour, 20*time.Hour, 6)
			}},
		{name: "a failed update is reported whatever the path lists now",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noWorkers(in)
				in.UpgradePath = controlPlaneUpgrades()
				in.VersionUpdateRequest = controlPlaneAccepted("1.37", 20*time.Hour, 20*time.Hour, 6)
			}},
		{name: "a canceled update held until its resend time asks for nothing",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeCanceledReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.Cluster.State = "update_canceled"
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 20*time.Minute, 1)
			}},
		{name: "kept refusal asks for nothing", reason: controlPlanePermissionDeniedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
			}},
		{name: "a kept Held answer asks for nothing", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 30*time.Second, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneHeld(*in, kubernetesservice.ClassCARotationInProgress, controlPlaneGeneration), controlPlaneGeneration
			}},
		{name: "a retry asks for the path again", mutate: func(in *ControlPlaneVersionInput) {
			noPath(in)
			in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
		}, want: "path"},
		{name: "a retry asks for workers", mutate: func(in *ControlPlaneVersionInput) {
			noWorkers(in)
			in.VersionUpdateRequest = controlPlaneRequested("1.37", time.Hour, 1)
		}, want: "workers"},
		{name: "an empty listing is a listing", mutate: func(in *ControlPlaneVersionInput) { in.Workers = nil },
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason},
		{name: "up to date needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.DesiredVersion = "1.36"
			}},
		{name: "a downgrade needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateDowngradeNotAllowedReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.DesiredVersion = "1.35"
			}},
		{name: "a blocked state needs neither", reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.Cluster.State = "unavailable"
			}},
		{name: "IBM's update in progress needs neither",
			reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradePendingReason,
			mutate: func(in *ControlPlaneVersionInput) {
				noPath(in)
				in.Cluster.TargetVersion = "1.36.6_1540"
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
			case "path":
				g.Expect(got).To(Equal(ControlPlaneAction{NeedsUpgradePath: true}), "no other field is set")
			case "workers":
				g.Expect(got).To(Equal(ControlPlaneAction{NeedsWorkers: true}), "no other field is set")
			default:
				g.Expect(got.NeedsUpgradePath).To(BeFalse())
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
	// IBM's control plane health never blocks an update: it does not mean that the control plane is unusable (confirmed
	// by the IKS API team).
	for _, health := range []string{"error", "unavailable", "unsupported"} {
		t.Run("control plane health "+health+" does not block", func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			in.Cluster.ControlPlaneHealth = health
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.RequestUpdate).To(BeTrue())
		})
	}
	// updateMaster may be sent in scaled_down (confirmed by the IKS API team).
	t.Run("scaled_down does not block", func(t *testing.T) {
		g := NewWithT(t)
		in := fx.iks("1.37")
		in.Cluster.State = "scaled_down"
		got, err := DecideControlPlaneAction(in)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.RequestUpdate).To(BeTrue())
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
		{name: "unparseable status.versionUpdateRequest", mutate: func(in *ControlPlaneVersionInput) {
			in.VersionUpdateRequest = controlPlaneRequested("v1.37", time.Hour, 1)
		},
			want: "ControlPlaneVersionInput.VersionUpdateRequest.Version (status.versionUpdateRequest.version)"},
		{name: "CAPIBM's own inputs are checked before IBM's masterKubeVersion", mutate: func(in *ControlPlaneVersionInput) {
			in.VersionUpdateRequest = controlPlaneRequested("v1.37", time.Hour, 1)
			in.Cluster.ControlPlaneKubeVersion = "garbage"
		}, want: "ControlPlaneVersionInput.VersionUpdateRequest.Version (status.versionUpdateRequest.version)"},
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

// TestDecideControlPlaneActionUnparsableControlPlane checks that a masterKubeVersion CAPIBM cannot parse (IBM's form
// during an update is not yet verified against IBM Cloud) makes VersionUpToDate Unknown with the reason
// UnparsableVersion, whatever IBM's state, status.versionUpdateRequest or the current condition say. Nothing is
// requested or asked for, and RollingOut is left to the caller as it is (no Type).
func TestDecideControlPlaneActionUnparsableControlPlane(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	testCases := []struct {
		name         string
		controlPlane string
		// quoted is controlPlane as the message quotes it.
		quoted string
		mutate func(in *ControlPlaneVersionInput)
	}{
		{name: "a pending marker without its space", controlPlane: "1.37.1_1517(pending)", quoted: `"1.37.1_1517(pending)"`},
		{name: "no version at all", controlPlane: "", quoted: `""`},
		{name: "IBM shows an update of a version CAPIBM cannot parse", controlPlane: "garbage", quoted: `"garbage"`,
			mutate: func(in *ControlPlaneVersionInput) {
				in.Cluster.State, in.Cluster.TargetVersion = "updating", "1.37.1_1517"
			}},
		{name: "a request and a refusal on record", controlPlane: "v1.36.5", quoted: `"v1.36.5"`,
			mutate: func(in *ControlPlaneVersionInput) {
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration), controlPlaneGeneration
			}},
		{name: "without the inputs that cost a call", controlPlane: "1.x", quoted: `"1.x"`,
			mutate: func(in *ControlPlaneVersionInput) { in.UpgradePath, in.Workers, in.WorkersListed = nil, nil, false }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := fx.iks("1.37")
			in.Cluster.ControlPlaneKubeVersion = tc.controlPlane
			if tc.mutate != nil {
				tc.mutate(&in)
			}
			got, err := DecideControlPlaneAction(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(ControlPlaneAction{UpToDate: metav1.Condition{
				Type:   controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateCondition,
				Status: metav1.ConditionUnknown,
				Reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUnparsableVersionReason,
				Message: "IBM reports control plane version " + tc.quoted + " for IBM cluster iksclusterid00000001, which CAPIBM " +
					"cannot parse, so it cannot tell whether the control plane runs spec.version 1.37; CAPIBM requests no " +
					"control plane update until IBM reports a version it can parse",
			}}), "no other field: no request, no input asked for, RollingOut left as it is")
		})
	}
}

// TestControlPlaneCallDefinitive pins which classes of a failed call of the control plane version step are reported and
// looked at again at the next poll, and which ones their own handling retries; controlPlaneCallFailed and
// controlPlaneInputFailure both follow it.
func TestControlPlaneCallDefinitive(t *testing.T) {
	g := NewWithT(t)
	for _, class := range []kubernetesservice.ErrorClass{kubernetesservice.ClassNotFound, kubernetesservice.ClassBadRequest,
		kubernetesservice.ClassPermissionDenied, kubernetesservice.ClassClusterNameExists,
		kubernetesservice.ClassInfrastructureKeyNotCreatable, kubernetesservice.ClassInfrastructureKeyDenied,
		kubernetesservice.ClassPoolNameExists, kubernetesservice.ClassOperationInProgress, kubernetesservice.ClassClusterMinimum,
		kubernetesservice.ClassAutoscaled, kubernetesservice.ClassVersionUpdateAlreadyRequested,
		kubernetesservice.ClassVersionSkipNotAllowed} {
		g.Expect(controlPlaneCallDefinitive(class)).To(BeTrue(), "class %q", class)
	}
	for _, class := range []kubernetesservice.ErrorClass{kubernetesservice.ClassNone, kubernetesservice.ClassUnauthorized,
		kubernetesservice.ClassRateLimited, kubernetesservice.ClassTransient, kubernetesservice.ClassUnknown} {
		g.Expect(controlPlaneCallDefinitive(class)).To(BeFalse(), "class %q", class)
	}
}

// TestControlPlaneInputFailure checks the pure part of the report of a failed input call: after a raise of
// spec.version, a definitive failure of the ListWorkers call of the control plane version step is
// VersionUpToDate=False with PermissionDenied (403: the call, the Kubernetes Service roles and the identity, like
// the UpdateControlPlaneVersion 403) or IBMAPIError (other definitive answers), with IBM's code only; every other
// answer, a spec on the control plane's minor, and IBM's version-skip refusal of the request on record (which the
// refusal row keeps until the spec changes) write nothing, while a kept PermissionDenied of UpdateControlPlaneVersion
// is replaced.
func TestControlPlaneInputFailure(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	const (
		identity    = "the CAPIBM controller identity"
		workersCall = "listing the workers of IBM cluster iksclusterid00000001"
		retry       = "CAPIBM tries again at the next poll of the control plane"
		roles       = "need the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource group"
		versionSkip = controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason
		// skipRefused is the message VersionUpdateCallOutcome writes for IBM's version-skip refusal of 1.37.
		skipRefused = "IBM refused the control plane update to 1.37 as a version skip; set spec.version to a version " +
			"status.controlPlaneVersion.available lists; CAPIBM requests no update until the spec changes"
	)
	answer := func(op kubernetesservice.Operation, status int, code string) error {
		return &kubernetesservice.APIError{Operation: op, StatusCode: status, Code: code, IncidentID: "inc-0001",
			Description: "IBM's own words, which stay in the controller log"}
	}
	iks := func() ControlPlaneVersionInput { return fx.iks("1.37") }
	// withRecord returns in at controlPlaneGeneration with status.versionUpdateRequest for version (requested 15
	// minutes before controlPlaneNow, attempt 1; none for "") and a VersionUpToDate=False with reason and message
	// written for generation.
	withRecord := func(in ControlPlaneVersionInput, version, reason, message string, generation int64) ControlPlaneVersionInput {
		if version != "" {
			in.VersionUpdateRequest = controlPlaneRequested(version, 15*time.Minute, 1)
		}
		in.CurrentUpToDate, in.Generation = controlPlaneCurrent(reason, message, generation), controlPlaneGeneration
		return in
	}
	testCases := []struct {
		name string
		in   func() ControlPlaneVersionInput
		op   kubernetesservice.Operation
		call string
		err  error
		// wantReason is the condition's reason; "" when no condition is written.
		wantReason  string
		wantMessage string
	}{
		{name: "403 with a code to ListWorkers is PermissionDenied", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"), wantReason: controlPlanePermissionDeniedReason,
			wantMessage: controlPlaneWorkersDenied},
		{name: "403 without a code to ListWorkers is PermissionDenied", in: iks, op: kubernetesservice.OpListWorkers,
			call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, ""), wantReason: controlPlanePermissionDeniedReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + workersCall + " with HTTP 403, so the control plane update to 1.37 waits: " +
				"the credentials of " + identity + " " + roles + "; " + retry},
		// IBM's 404 A0022 (the resource group of the request, observed on IBM Cloud 2026-11-29) keeps its status and names
		// the resource group before the roles.
		{name: "404 A0022 to ListWorkers is PermissionDenied naming the resource group", in: iks, op: kubernetesservice.OpListWorkers,
			call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusNotFound, "A0022"), wantReason: controlPlanePermissionDeniedReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + workersCall + " with HTTP 404 (IBM code A0022), so the control plane " +
				"update to 1.37 waits: IBM does not find the cluster's resource group, or the credentials of " + identity +
				" cannot see it; check spec.resourceGroup.id of the IBMCloudManagedCluster and that the credentials have the " +
				"Administrator platform role and the Manager service role of Kubernetes Service on that resource group; " + retry},
		{name: "ROKS names the OpenShift minor", in: func() ControlPlaneVersionInput { return fx.roks("4.22") },
			op: kubernetesservice.OpListWorkers, call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			wantReason: controlPlanePermissionDeniedReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + workersCall + " with HTTP 403 (IBM code E3c1a), so the control plane " +
				"update to 4.22 waits: the credentials of " + identity + " " + roles + "; " + retry},
		{name: "404 to ListWorkers is IBMAPIError", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err:        answer(kubernetesservice.OpListWorkers, http.StatusNotFound, "G0004"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + workersCall + " with HTTP 404 (IBM code G0004), so the control plane " +
				"update to 1.37 waits; " + retry + ", and the controller log has IBM's description"},
		{name: "400 to ListWorkers is IBMAPIError", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err:        answer(kubernetesservice.OpListWorkers, http.StatusBadRequest, "E0001"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "IBM Cloud Kubernetes Service refused " + workersCall + " with HTTP 400 (IBM code E0001), so the control plane " +
				"update to 1.37 waits; " + retry + ", and the controller log has IBM's description"},
		{name: "a request kubernetesservice refused to send is IBMAPIError", in: iks, op: kubernetesservice.OpListWorkers,
			call: workersCall, err: fmt.Errorf("%w: ListWorkers: the cluster ID is empty", kubernetesservice.ErrInvalidRequest),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "CAPIBM could not complete " + workersCall + ", so the control plane update to 1.37 waits; " + retry +
				", and the controller log names the cause"},
		{name: "a 401 is retried with a rebuilt authenticator", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusUnauthorized, "")},
		{name: "credentials IAM rejected are retried with a rebuilt authenticator", in: iks, op: kubernetesservice.OpListWorkers,
			call: workersCall, err: kubernetesservice.ErrCredentialsRejected},
		{name: "a 429 is retried after Retry-After", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusTooManyRequests, "")},
		{name: "a 5xx is retried with backoff", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusServiceUnavailable, "")},
		{name: "a network error is retried with backoff", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: errors.New("connection reset by peer")},
		{name: "an unclassified answer is retried with backoff", in: iks, op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusConflict, "")},
		{name: "a spec on the control plane's minor keeps its condition", in: func() ControlPlaneVersionInput { return fx.iks("1.36") },
			op: kubernetesservice.OpListWorkers, call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a")},
		{name: "a control plane version that does not parse is the decision's report", op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion = "garbage"
				return in
			}},
		{name: "an input the decision rejects", op: kubernetesservice.OpListWorkers, call: workersCall,
			err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in:  func() ControlPlaneVersionInput { return fx.iks("1.37.1") }},
		{name: "IBM's version-skip refusal of the request on record stays until the spec changes",
			op: kubernetesservice.OpListWorkers, call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in: func() ControlPlaneVersionInput {
				return withRecord(iks(), "1.37", versionSkip, skipRefused, controlPlaneGeneration)
			}},
		{name: "a ROKS version-skip refusal stays whatever the definitive answer", op: kubernetesservice.OpListWorkers,
			call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusNotFound, "G0004"),
			in: func() ControlPlaneVersionInput {
				return withRecord(fx.roks("4.22"), "4.22_openshift", versionSkip,
					"IBM refused the control plane update to 4.22_openshift as a version skip", controlPlaneGeneration)
			}},
		{name: "a version-skip refusal of an earlier generation is replaced", op: kubernetesservice.OpListWorkers,
			call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in: func() ControlPlaneVersionInput {
				return withRecord(iks(), "1.37", versionSkip, skipRefused, controlPlaneGeneration-1)
			},
			wantReason: controlPlanePermissionDeniedReason, wantMessage: controlPlaneWorkersDenied},
		{name: "row 7's own version skip without a request for the desired minor is replaced",
			op: kubernetesservice.OpListWorkers, call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in: func() ControlPlaneVersionInput {
				// The control plane moved from 1.35 to 1.36 outside CAPIBM within this generation; the request on
				// record is older.
				return withRecord(iks(), "1.36", versionSkip, "IBM's upgrade path for IBM cluster iksclusterid00000001 "+
					"lists 1.36 above the control plane's minor 1.35, not spec.version 1.37", controlPlaneGeneration)
			},
			wantReason: controlPlanePermissionDeniedReason, wantMessage: controlPlaneWorkersDenied},
		{name: "a kept PermissionDenied of UpdateControlPlaneVersion is replaced", op: kubernetesservice.OpListWorkers,
			call: workersCall, err: answer(kubernetesservice.OpListWorkers, http.StatusForbidden, "E3c1a"),
			in: func() ControlPlaneVersionInput {
				return withRecord(iks(), "1.37", controlPlanePermissionDeniedReason, controlPlaneDenied, controlPlaneGeneration)
			},
			wantReason: controlPlanePermissionDeniedReason, wantMessage: controlPlaneWorkersDenied},
	}
	identityDetail := regexp.MustCompile(`iam-Service[I]d-|IB[M]id-|KubeCert[#]|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+|([0-9a-f]{2}:){7,}`)
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, ok := controlPlaneInputFailure(tc.in(), kubernetesservice.Classify(tc.op, tc.err), tc.call, tc.err, identity)
			if tc.wantReason == "" {
				g.Expect(ok).To(BeFalse())
				g.Expect(got).To(Equal(metav1.Condition{}))
				return
			}
			g.Expect(ok).To(BeTrue())
			g.Expect(got).To(Equal(controlPlaneCondition(tc.wantReason, tc.wantMessage)))
			g.Expect(identityDetail.MatchString(got.Message)).To(BeFalse(), got.Message)
			g.Expect(got.Message).NotTo(ContainSubstring("inc-0001"), "the incident ID goes to the controller log only")
			g.Expect(got.Message).NotTo(ContainSubstring("IBM's own words"), "IBM's description goes to the controller log only")
		})
	}

	t.Run("a new incident ID gives the same condition", func(t *testing.T) {
		g := NewWithT(t)
		first := &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers, StatusCode: http.StatusForbidden, Code: "E3c1a",
			IncidentID: "inc-0001"}
		second := *first
		second.IncidentID = "inc-0002"
		a, _ := controlPlaneInputFailure(fx.iks("1.37"), kubernetesservice.ClassPermissionDenied, workersCall, first, identity)
		b, _ := controlPlaneInputFailure(fx.iks("1.37"), kubernetesservice.ClassPermissionDenied, workersCall, &second, identity)
		g.Expect(b).To(Equal(a))
	})
}

// TestControlPlaneUpgradePathFailure checks the report of a failed read of IBM's upgrade path after a raise of
// spec.version:
// every failure is reported, the ones the step retries with backoff included, because CAPIBM requests no version the
// path did not list; the message names IBM's status or code only and says when CAPIBM asks again.
func TestControlPlaneUpgradePathFailure(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	const (
		identity = "the CAPIBM controller identity"
		prefix   = "CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: "
		waits    = ", so the control plane update to 1.37 waits (CAPIBM requests only a version that path lists)"
		log      = ", and the controller log has IBM's answer"
		roles    = "need the Administrator platform role and the Manager service role of Kubernetes Service on the cluster's resource group"
	)
	apiErr := func(status int, code string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: status, Code: code,
			IncidentID: "inc-0001", Description: "IBM's own words, which stay in the controller log"}
	}
	graphQLErr := func(code string) error {
		return &kubernetesservice.GraphQLError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusOK,
			Code: code, Message: "IBM's own words, which stay in the controller log", Count: 1, IncidentID: "inc-0001"}
	}
	iks := func() ControlPlaneVersionInput { return fx.iks("1.37") }
	testCases := []struct {
		name string
		in   func() ControlPlaneVersionInput
		err  error
		// wantReason is the condition's reason; "" when no condition is written.
		wantReason  string
		wantMessage string
	}{
		{name: "403 is PermissionDenied", in: iks, err: apiErr(http.StatusForbidden, "E3c1a"), wantReason: controlPlanePermissionDeniedReason,
			wantMessage: prefix + "IBM answered HTTP 403 (IBM code E3c1a)" + waits + ": the credentials of " + identity + " " + roles +
				"; CAPIBM asks again at the next poll of the control plane"},
		{name: "GraphQL FORBIDDEN is PermissionDenied", in: iks, err: graphQLErr("FORBIDDEN"), wantReason: controlPlanePermissionDeniedReason,
			wantMessage: prefix + "IBM answered with GraphQL errors (code FORBIDDEN)" + waits + ": the credentials of " + identity +
				" " + roles + "; CAPIBM asks again at the next poll of the control plane"},
		{name: "a 5xx is reported and retried with backoff", in: iks, err: apiErr(http.StatusServiceUnavailable, ""),
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 503" + waits + "; CAPIBM asks again with backoff" + log},
		{name: "a 429 is reported and asked again after Retry-After", in: iks, err: apiErr(http.StatusTooManyRequests, ""),
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 429" + waits + "; CAPIBM asks again once IBM's Retry-After has passed" + log},
		// IBM's GraphQL API answers a token it does not accept with HTTP 200 and E1f3f (observed on IBM Cloud 2026-11-29):
		// handled as the REST API's 401.
		{name: "GraphQL E1f3f, IBM's answer to a token it does not accept, renews the credentials", in: iks, err: graphQLErr("E1f3f"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered with GraphQL errors (code E1f3f)" + waits + "; CAPIBM renews the credentials and " +
				"asks again at the next poll of the control plane" + log},
		{name: "a 401 is reported and asked again with renewed credentials", in: iks, err: apiErr(http.StatusUnauthorized, ""),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 401" + waits + "; CAPIBM renews the credentials and asks again at the next " +
				"poll of the control plane" + log},
		{name: "IAM's refusal of the credentials", in: iks, err: kubernetesservice.ErrCredentialsRejected,
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "the IAM token service rejected the credentials before the request was sent" + waits +
				"; CAPIBM renews the credentials and asks again at the next poll of the control plane" + log},
		{name: "a 400 is asked again at the next poll", in: iks, err: apiErr(http.StatusBadRequest, "E0001"),
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered HTTP 400 (IBM code E0001)" + waits + "; CAPIBM asks again at the next poll of the control plane" + log},
		{name: "a GraphQL validation error (a changed schema)", in: iks, err: graphQLErr("GRAPHQL_VALIDATION_FAILED"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered with GraphQL errors (code GRAPHQL_VALIDATION_FAILED)" + waits +
				"; CAPIBM asks again at the next poll of the control plane" + log},
		{name: "GraphQL errors without a code", in: iks, err: graphQLErr(""),
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM answered with GraphQL errors" + waits + "; CAPIBM asks again with backoff" + log},
		{name: "IBM's answer without the cluster", in: iks,
			err:        fmt.Errorf("%w iksclusterid00000001", kubernetesservice.ErrUpgradePathClusterNotFound),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM returned no cluster for its ID (IBM's GraphQL API does not read the resource group, " +
				"so spec.resourceGroup.id is not the cause)" + waits + "; CAPIBM asks again at the next poll of the control plane" + log},
		{name: "a request CAPIBM refused to send", in: iks,
			err:         fmt.Errorf("%w: ListControlPlaneUpgrades: the resource group ID is empty", kubernetesservice.ErrInvalidRequest),
			wantReason:  controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "CAPIBM could not build the request" + waits + "; CAPIBM asks again at the next poll of the control plane" + log},
		{name: "no usable answer (a network error or an answer CAPIBM cannot read)", in: iks, err: errors.New("connection reset by peer"),
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: prefix + "IBM gave no usable answer (a timeout, a connection error, or an answer CAPIBM cannot read)" +
				waits + "; CAPIBM asks again with backoff" + log},
		{name: "a spec on the control plane's minor keeps its condition", in: func() ControlPlaneVersionInput { return fx.iks("1.36") },
			err: apiErr(http.StatusServiceUnavailable, "")},
		{name: "a control plane version that does not parse is the decision's report", err: apiErr(http.StatusServiceUnavailable, ""),
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.Cluster.ControlPlaneKubeVersion = "garbage"
				return in
			}},
		{name: "IBM's version-skip refusal of the request on record stays", err: apiErr(http.StatusServiceUnavailable, ""),
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest = controlPlaneRequested("1.37", 15*time.Minute, 1)
				in.CurrentUpToDate, in.Generation = controlPlaneCurrent(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason,
					"IBM refused the control plane update to 1.37 as a version skip", controlPlaneGeneration), controlPlaneGeneration
				return in
			}},
		{name: "ROKS names the OpenShift minor and the new major", err: apiErr(http.StatusServiceUnavailable, ""),
			in:         func() ControlPlaneVersionInput { return roksOn422(fx, "5.0") },
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "CAPIBM cannot read IBM's upgrade path for IBM cluster roksclusterid0000002: IBM answered HTTP 503, so " +
				"the control plane update to 5.0 waits (CAPIBM requests only a version that path lists); CAPIBM asks again with " +
				"backoff" + log},
		{
			// The GraphQL API's host follows the configured service URL (public by default, a private service endpoint only
			// when configured; IBM serves the GraphQL API on both, confirmed by the IKS API team, 2026-11-28), so the
			// condition names where CAPIBM asked. Here a proxy in front of the default host that does not pass IBM's
			// GraphQL path answers 404: CAPIBM cannot tell that answer from IBM's own, so the message attributes it to
			// IBM, and the URL is what lets the operator check the proxy and the configured host.
			name: "the URL of the request is named", in: iks,
			err: &kubernetesservice.UpgradePathError{URL: "https://containers.cloud.ibm.com/unsafe/graphql",
				Err: apiErr(http.StatusNotFound, "")},
			wantReason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateIBMAPIErrorReason,
			wantMessage: "CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001 at " +
				"https://containers.cloud.ibm.com/unsafe/graphql: IBM answered HTTP 404" + waits +
				"; CAPIBM asks again at the next poll of the control plane" + log},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			class := kubernetesservice.Classify(kubernetesservice.OpListControlPlaneUpgrades, tc.err)
			got, ok := controlPlaneUpgradePathFailure(tc.in(), class, tc.err, identity)
			if tc.wantReason == "" {
				g.Expect(ok).To(BeFalse())
				g.Expect(got).To(Equal(metav1.Condition{}))
				return
			}
			g.Expect(ok).To(BeTrue())
			g.Expect(got).To(Equal(controlPlaneCondition(tc.wantReason, tc.wantMessage)))
			g.Expect(got.Message).NotTo(ContainSubstring("inc-0001"), "the incident ID goes to the controller log only")
			g.Expect(got.Message).NotTo(ContainSubstring("IBM's own words"), "IBM's text goes to the controller log only")
			g.Expect(got.Message).NotTo(HavePrefix(versionUpdateDeniedPrefix("1.37")), "never taken for IBM's refusal of UpdateControlPlaneVersion")
		})
	}

	t.Run("a new incident ID gives the same condition", func(t *testing.T) {
		g := NewWithT(t)
		first := apiErr(http.StatusServiceUnavailable, "")
		second := apiErr(http.StatusServiceUnavailable, "")
		second.(*kubernetesservice.APIError).IncidentID = "inc-0002"
		a, _ := controlPlaneUpgradePathFailure(iks(), kubernetesservice.ClassTransient, first, identity)
		b, _ := controlPlaneUpgradePathFailure(iks(), kubernetesservice.ClassTransient, second, identity)
		g.Expect(b).To(Equal(a))
	})
}

// TestVersionUpdateDeniedPrefix pins the record of an UpdateControlPlaneVersion 403 that the refusal row reads: the
// start of the message VersionUpdateCallOutcome writes, which the PermissionDenied of a failed input call never starts
// with.
func TestVersionUpdateDeniedPrefix(t *testing.T) {
	g := NewWithT(t)
	forbidden := &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden, Code: "E3c1a"}
	for _, version := range []string{"1.37", "4.22_openshift"} {
		outcome, err := VersionUpdateCallOutcome(forbidden, controlPlaneRequested(version, 0, 1), "the CAPIBM controller identity")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(outcome.Message).To(HavePrefix(versionUpdateDeniedPrefix(version)))
	}
	g.Expect(versionUpdateDeniedPrefix("1.37")).To(Equal("IBM Cloud Kubernetes Service refused the control plane update to 1.37 with HTTP "),
		"the prefix ends before the status, so a 403 and IBM's 404 A0022 are both records of the refusal")
	a0022 := &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusNotFound, Code: "A0022"}
	outcome, err := VersionUpdateCallOutcome(a0022, controlPlaneRequested("1.37", 0, 1), "the CAPIBM controller identity")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(outcome.Message).To(HavePrefix(versionUpdateDeniedPrefix("1.37") + "404"))
	g.Expect(controlPlaneWorkersDenied).NotTo(HavePrefix(versionUpdateDeniedPrefix("1.37")))
	g.Expect(controlPlaneDenied).NotTo(HavePrefix(versionUpdateDeniedPrefix("1.3")), "the version is followed by the status")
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
	// The request of the call: sent at controlPlaneNow for the third time; a refusal is sent again an hour later
	// whatever the count (VersionUpdateResendAfter, no backoff).
	request := controlPlaneRequested("1.37", 0, 3)
	testCases := []struct {
		name     string
		err      error
		class    kubernetesservice.ErrorClass
		handled  bool
		accepted bool
		pending  bool
		terminal bool
		held     bool
		reason   string
		message  []string
	}{
		{name: "accepted", err: nil, class: kubernetesservice.ClassNone, handled: true, accepted: true,
			message: []string{"IBM accepted the control plane update to 1.37"}},
		// A 409 says that some update is pending, not that it is this request: never recorded as IBM taking it.
		{name: "409 without a code is a pending update, not an acceptance", class: kubernetesservice.ClassVersionUpdateAlreadyRequested,
			err:     &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusConflict},
			handled: true, pending: true, message: []string{"IBM answered that an update of the control plane is already " +
				"pending; CAPIBM waits for IBM to show which one before it counts the update to 1.37 as taken"}},
		{name: "409 E0118 is a pending update, not an acceptance", class: kubernetesservice.ClassVersionUpdateAlreadyRequested,
			err:     liveAPIError(t, "error-E0118-updateMaster-update-pending.json", kubernetesservice.OpUpdateControlPlaneVersion, http.StatusConflict),
			handled: true, pending: true, message: []string{"already pending (IBM code E0118); CAPIBM waits"}},
		{name: "403 is PermissionDenied even with skip text", err: forbidden, class: kubernetesservice.ClassPermissionDenied,
			handled: true, terminal: true, reason: controlPlanePermissionDeniedReason,
			message: []string{"refused the control plane update to 1.37 with HTTP 403 (IBM code E3c1a):",
				"the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager service role of Kubernetes Service",
				"not IBM's refusal to skip versions; CAPIBM requests the update again at 2026-11-20T13:00:00Z"}},
		{name: "404 A0022 is PermissionDenied with its status and the resource group", class: kubernetesservice.ClassPermissionDenied,
			err:     &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusNotFound, Code: "A0022"},
			handled: true, terminal: true, reason: controlPlanePermissionDeniedReason,
			message: []string{"refused the control plane update to 1.37 with HTTP 404 (IBM code A0022): IBM does not find the cluster's " +
				"resource group, or the credentials of the CAPIBM controller identity cannot see it; check spec.resourceGroup.id",
				"CAPIBM requests the update again at 2026-11-20T13:00:00Z"}},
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
		// IBM's answers during a CA rotation (live fixtures, observed on IBM Cloud 2026-11-26): IBM took nothing, so the
		// request is held, never "already requested".
		{name: "409 E27fd during a CA rotation is held as BlockedByCARotation", class: kubernetesservice.ClassCARotationInProgress,
			err:     liveAPIError(t, "error-E27fd-updateMaster-ca-rotation.json", kubernetesservice.OpUpdateControlPlaneVersion, http.StatusConflict),
			handled: true, held: true, reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByCARotationReason,
			message: []string{"IBM refused the control plane update to 1.37 because a CA rotation of the cluster is in progress (IBM code E27fd)",
				"IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), and CAPIBM requests the update again once the rotation completes"}},
		{name: "400 Ef9cc while the control plane refreshes is held as BlockedByClusterState", class: kubernetesservice.ClassControlPlaneNotDeployed,
			err:     liveAPIError(t, "error-Ef9cc-updateMaster-control-plane-not-deployed.json", kubernetesservice.OpUpdateControlPlaneVersion, http.StatusBadRequest),
			handled: true, held: true, reason: controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateBlockedByClusterStateReason,
			message: []string{"IBM refused the control plane update to 1.37 because the control plane is not in the deployed state (IBM code Ef9cc)",
				"once IBM reports the control plane deployed"}},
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
			g.Expect(got.UpdatePending).To(Equal(tc.pending))
			g.Expect(got.Terminal).To(Equal(tc.terminal))
			g.Expect(got.Held).To(Equal(tc.held))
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
			"set spec.version to a version status.controlPlaneVersion.available lists; CAPIBM requests no update until the spec changes"))
	})

	t.Run("403 names the retry of the first attempt", func(t *testing.T) {
		g := NewWithT(t)
		got, err := VersionUpdateCallOutcome(forbidden, controlPlaneRequested("1.37", 15*time.Minute, 1), identity)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.Message).To(Equal("IBM Cloud Kubernetes Service refused the control plane update to 1.37 with HTTP 403 (IBM code " +
			"E3c1a): the credentials of the CAPIBM controller identity need the Administrator platform role and the Manager " +
			"service role of Kubernetes Service on the cluster's resource group. CAPIBM requests only a version IBM's upgrade " +
			"path lists for the cluster, so this is not IBM's refusal to skip versions; CAPIBM requests the update again at " +
			"2026-11-20T12:45:00Z"))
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

// TestControlPlaneUpdatePendingAnswerIsNotAcceptance follows IBM's answer that an update is already pending (409
// E0118) through the reconciles after it. IBM gives that answer to every updateMaster while any update it accepted is
// pending, whatever version is asked, and takes nothing new (observed on IBM Cloud 2026-11-29), so the request is not
// recorded as taken: when the pending update is a patch of the old minor, its end leads to a new request, never to row
// 11's terminal UpgradeFailed; when it is the request itself (sent again after a lost answer), row 1 records the
// acceptance once IBM shows the target.
func TestControlPlaneUpdatePendingAnswerIsNotAcceptance(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	g := NewWithT(t)
	e0118 := liveAPIError(t, "error-E0118-updateMaster-update-pending.json", kubernetesservice.OpUpdateControlPlaneVersion, http.StatusConflict)

	// The reconcile that requests the update: its getCluster did not show the patch IBM started meanwhile.
	requested, err := DecideControlPlaneAction(fx.iks("1.37"))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(requested.RequestUpdate).To(BeTrue())
	outcome, err := VersionUpdateCallOutcome(e0118, requested.VersionUpdateRequest, "the CAPIBM controller identity")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(outcome.UpdatePending).To(BeTrue())
	g.Expect(outcome.Accepted).To(BeFalse(), "the answer does not say which update is pending")
	record := requested.VersionUpdateRequest
	g.Expect(record.AcceptedTime.IsZero()).To(BeTrue())

	t.Run("an IBM patch of the old minor records nothing", func(t *testing.T) {
		g := NewWithT(t)
		next := fx.iks("1.37")
		next.Now = controlPlaneNow.Add(10 * time.Minute)
		next.Cluster.ControlPlaneKubeVersion, next.Cluster.TargetVersion = "1.36.5_1537 --> 1.36.6_1540 (pending)", "1.36.6_1540"
		next.Cluster.ControlPlaneState = "updating"
		next.VersionUpdateRequest = record
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.UpdatePending).To(BeTrue())
		g.Expect(got.RequestUpdate).To(BeFalse())
		g.Expect(got.AcceptedTime.IsZero()).To(BeTrue(), "the patch is not CAPIBM's request")
	})

	t.Run("after the patch the request is sent again, never judged failed", func(t *testing.T) {
		g := NewWithT(t)
		next := fx.iks("1.37")
		next.Now = controlPlaneNow.Add(40 * time.Minute)
		next.Cluster.ControlPlaneKubeVersion, next.Cluster.TargetVersion = "1.36.6_1540", "1.36.6_1540"
		next.VersionUpdateRequest = record
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.UpToDate.Reason).NotTo(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason))
		g.Expect(got.RequestUpdate).To(BeTrue())
		g.Expect(got.VersionUpdateRequest.Attempts).To(Equal(record.Attempts + 1))

		// The same reconcile with the answer recorded as an acceptance is the false terminal this guards against.
		next.VersionUpdateRequest.AcceptedTime = record.LastRequestTime
		wrong, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(wrong.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateUpgradeFailedReason))
	})

	t.Run("the request itself, once IBM shows it, is recorded as taken", func(t *testing.T) {
		g := NewWithT(t)
		next := fx.iks("1.37")
		next.Now = controlPlaneNow.Add(time.Minute)
		next.Cluster.ControlPlaneKubeVersion, next.Cluster.TargetVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)", "1.37.1_1517"
		next.VersionUpdateRequest = record
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.UpdatePending).To(BeTrue())
		g.Expect(got.AcceptedTime.Time).To(Equal(next.Now))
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

	// IBM's 404 A0022 refusal (the resource group, observed on IBM Cloud 2026-11-29) is the same record with another
	// status: the refusal row reads it back by the prefix, which ends before the status.
	t.Run("UpdateControlPlaneVersion 404 A0022 kept like a 403", func(t *testing.T) {
		g := NewWithT(t)
		a0022 := &kubernetesservice.APIError{Operation: kubernetesservice.OpUpdateControlPlaneVersion, StatusCode: http.StatusNotFound, Code: "A0022"}
		refused, err := VersionUpdateCallOutcome(a0022, requested.VersionUpdateRequest, "the CAPIBM controller identity")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(refused.Message).To(HavePrefix(versionUpdateDeniedPrefix("1.37") + "404 (IBM code A0022)"))
		next := fx.iks("1.37")
		next.Now, next.Generation = controlPlaneNow.Add(15*time.Minute), controlPlaneGeneration
		next.VersionUpdateRequest = requested.VersionUpdateRequest
		next.CurrentUpToDate = controlPlaneCurrent(refused.Reason, refused.Message, controlPlaneGeneration)
		next.Workers, next.WorkersListed = nil, false
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.UpToDate).To(Equal(controlPlaneCondition(refused.Reason, refused.Message)))
		g.Expect(got.RequestUpdate).To(BeFalse())
	})
}

// TestControlPlaneVersionSkipRowIsNotKeptAsIBMsRefusal follows row 7 written while a request for spec.version is on
// record:
// CAPIBM requested 1.38 for an IKS 1.36 control plane, IBM never took it, and the next read of IBM's upgrade path
// lists 1.37 only. Row 7's VersionSkipNotAllowed must not be read back as IBM's version-skip refusal (which the refusal
// row keeps until the spec changes): the path is read again on the next reconcile, and once IBM lists 1.38 again the
// update is requested. IBM's own refusal, by contrast, is kept. (The OpenShift 4.22 fork with 4.23 alone listed is no
// row 7 for spec.version 5.0: TestControlPlaneForkPathWithoutSpecVersionIsNotHeld.)
func TestControlPlaneVersionSkipRowIsNotKeptAsIBMsRefusal(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	// onRecord is the IKS 1.36 control plane with spec 1.38, a request for 1.38 sent 30 minutes ago that IBM never
	// took, and path.
	onRecord := func(path *kubernetesservice.ControlPlaneUpgrades) ControlPlaneVersionInput {
		in := fx.iks("1.38")
		in.Generation = controlPlaneGeneration
		in.VersionUpdateRequest = controlPlaneRequested("1.38", 30*time.Minute, 1)
		in.UpgradePath = path
		return in
	}
	only137 := controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 37, Patch: 2, Build: 1530})
	both := controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 38, Patch: 1, Build: 1540},
		kubernetesservice.ControlPlaneUpgradeVersion{Major: 1, Minor: 37, Patch: 2, Build: 1530})

	g := NewWithT(t)
	first, err := DecideControlPlaneAction(onRecord(only137))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(first.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionSkipNotAllowedReason))
	g.Expect(first.UpToDate.Message).To(ContainSubstring("set spec.version to 1.37 first"))
	g.Expect(first.RequestUpdate).To(BeFalse())

	t.Run("row 7's condition is not held: the path is asked for again", func(t *testing.T) {
		g := NewWithT(t)
		next := onRecord(nil)
		next.CurrentUpToDate = controlPlaneCurrent(first.UpToDate.Reason, first.UpToDate.Message, controlPlaneGeneration)
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.NeedsUpgradePath).To(BeTrue())
	})

	t.Run("once IBM lists spec.version again, the update is requested", func(t *testing.T) {
		g := NewWithT(t)
		next := onRecord(both)
		next.CurrentUpToDate = controlPlaneCurrent(first.UpToDate.Reason, first.UpToDate.Message, controlPlaneGeneration)
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.RequestUpdate).To(BeTrue())
		g.Expect(got.UpdateVersion).To(Equal("1.38"))
		g.Expect(got.VersionUpdateRequest.Attempts).To(Equal(int32(2)))
	})

	t.Run("IBM's own version-skip refusal is kept until the spec changes, without a read of the path", func(t *testing.T) {
		g := NewWithT(t)
		next := onRecord(nil)
		refused := versionUpdateOutcome(kubernetesservice.ClassVersionSkipNotAllowed, nil, next.VersionUpdateRequest,
			"the CAPIBM controller identity")
		g.Expect(refused.Message).To(HavePrefix(versionUpdateSkipPrefix("1.38")))
		next.CurrentUpToDate = controlPlaneCurrent(refused.Reason, refused.Message, controlPlaneGeneration)
		got, err := DecideControlPlaneAction(next)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.NeedsUpgradePath).To(BeFalse())
		g.Expect(got.RequestUpdate).To(BeFalse())
		g.Expect(got.UpToDate).To(Equal(controlPlaneCondition(refused.Reason, refused.Message)))
		g.Expect(next.keptVersionSkip(controlPlaneVersionsOf(g, next))).To(BeTrue())

		next.CurrentUpToDate = controlPlaneCurrent(first.UpToDate.Reason, first.UpToDate.Message, controlPlaneGeneration)
		g.Expect(next.keptVersionSkip(controlPlaneVersionsOf(g, next))).To(BeFalse(), "row 7's condition is no kept refusal")
	})
}

// TestControlPlaneForkPathWithoutSpecVersionIsNotHeld follows the OpenShift 4.22 fork while a request for 5.0 is on record:
// CAPIBM requested 5.0, IBM never took it, and the next read of IBM's upgrade path lists 4.23 only. IBM counts 4.23
// and 5.0 as the same distance from 4.22 (confirmed by the IKS API team, 2026-11-28), so 4.23 is no step on the way to
// 5.0 and the decision is row 8's VersionNotAvailable, never a skip that sends the control plane onto the 4.23 branch.
// That condition is not held either: the path is read again, and once IBM lists 5.0 again the update is requested.
func TestControlPlaneForkPathWithoutSpecVersionIsNotHeld(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	onRecord := func(path *kubernetesservice.ControlPlaneUpgrades) ControlPlaneVersionInput {
		in := roksOn422(fx, "5.0")
		in.Generation = controlPlaneGeneration
		in.VersionUpdateRequest = controlPlaneRequested("5.0_openshift", 30*time.Minute, 1)
		in.UpgradePath = path
		return in
	}
	only423 := controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560})
	both := controlPlaneUpgrades(kubernetesservice.ControlPlaneUpgradeVersion{Major: 5, Minor: 0, Patch: 2, Build: 1560},
		kubernetesservice.ControlPlaneUpgradeVersion{Major: 4, Minor: 23, Patch: 3, Build: 1560})

	g := NewWithT(t)
	first, err := DecideControlPlaneAction(onRecord(only423))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(first.UpToDate.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneVersionUpToDateVersionNotAvailableReason))
	g.Expect(first.UpToDate.Message).To(ContainSubstring("does not list Red Hat OpenShift 5.0"))
	g.Expect(first.UpToDate.Message).To(ContainSubstring("(IBM lists: 4.23)"))
	g.Expect(first.UpToDate.Message).NotTo(ContainSubstring("first"))
	g.Expect(first.RequestUpdate).To(BeFalse())

	next := onRecord(nil)
	next.CurrentUpToDate = controlPlaneCurrent(first.UpToDate.Reason, first.UpToDate.Message, controlPlaneGeneration)
	got, err := DecideControlPlaneAction(next)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got.NeedsUpgradePath).To(BeTrue(), "row 8's condition is not held: the path is asked for again")

	next = onRecord(both)
	next.CurrentUpToDate = controlPlaneCurrent(first.UpToDate.Reason, first.UpToDate.Message, controlPlaneGeneration)
	got, err = DecideControlPlaneAction(next)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got.RequestUpdate).To(BeTrue())
	g.Expect(got.UpdateVersion).To(Equal("5.0_openshift"))
	g.Expect(got.VersionUpdateRequest.Attempts).To(Equal(int32(2)))
}

// controlPlaneVersionsOf returns the parsed versions of in.
func controlPlaneVersionsOf(g Gomega, in ControlPlaneVersionInput) controlPlaneVersions {
	v, err := in.parse()
	g.Expect(err).NotTo(HaveOccurred())
	return v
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

// controlPlaneNewerNote is availableNote's text for 1.37.
const controlPlaneNewerNote = "; update available: IBM's upgrade path for this cluster lists 1.37; raise spec.version to update"

// controlPlanePatchNote is the note of a control plane patch IBM's upgrade path lists
// (ControlPlaneVersionInput.AvailablePatch).
const controlPlanePatchNote = "; IBM lists control plane patch 1.36.6_1550 for this cluster, which IBM applies itself"

// TestDecideControlPlaneActionAvailableNote checks that the newer minors and the control plane patch IBM's upgrade path
// lists (ControlPlaneVersionInput.Available and AvailablePatch) are named only in a True VersionUpToDate, after the
// end-of-support notes, and never turn it False or ask for a call.
func TestDecideControlPlaneActionAvailableNote(t *testing.T) {
	fx := loadControlPlaneFixtures(t)
	available := []string{"1.37"}
	testCases := []struct {
		name string
		in   func() ControlPlaneVersionInput
		// wantStatus is the VersionUpToDate status.
		wantStatus metav1.ConditionStatus
		// wantMessage is the whole message when set; wantNote is the note the message ends with, "" for none.
		wantMessage string
		wantNote    string
	}{
		{name: "the True message names the newer minors", wantStatus: metav1.ConditionTrue, wantNote: controlPlaneNewerNote,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself" + controlPlaneNewerNote,
			in: func() ControlPlaneVersionInput { in := fx.iks("1.36"); in.Available = available; return in }},
		{name: "the True message names the control plane patch before the minors", wantStatus: metav1.ConditionTrue,
			wantNote: controlPlanePatchNote + controlPlaneNewerNote,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself" + controlPlanePatchNote + controlPlaneNewerNote,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Available, in.AvailablePatch = available, "1.36.6_1550"
				return in
			}},
		{name: "a control plane patch alone", wantStatus: metav1.ConditionTrue, wantNote: controlPlanePatchNote,
			in: func() ControlPlaneVersionInput { in := fx.iks("1.36"); in.AvailablePatch = "1.36.6_1550"; return in }},
		{name: "a path CAPIBM cannot read is named after the kept minors", wantStatus: metav1.ConditionTrue,
			wantNote: ", so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values",
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself" + controlPlaneNewerNote + "; CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM " +
				"answered HTTP 404, so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values",
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Available = available
				in.UpgradePathProblem = "CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM answered HTTP 404"
				return in
			}},
		{name: "a path CAPIBM cannot read never turns the condition False", wantStatus: metav1.ConditionTrue,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself; CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM answered HTTP 404, " +
				"so status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values",
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.UpgradePathProblem = "CAPIBM cannot read IBM's upgrade path for IBM cluster iksclusterid00000001: IBM answered HTTP 404"
				return in
			}},
		{name: "without newer versions the True message has no note", wantStatus: metav1.ConditionTrue,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches itself",
			in:          func() ControlPlaneVersionInput { in := fx.iks("1.36"); in.Available = []string{}; return in }},
		{name: "the note follows the end-of-support note", wantStatus: metav1.ConditionTrue, wantNote: controlPlaneNewerNote,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself; IBM ends support for 1.36 on 2027-01-03, so plan the update to 1.37" + controlPlaneNewerNote,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.VersionEOS, in.Available = "2027-01-03T23:59:59+0000", available
				return in
			}},
		{name: "the note follows the unsupported note", wantStatus: metav1.ConditionTrue, wantNote: controlPlaneNewerNote,
			wantMessage: "the control plane runs 1.36.5_1537, minor 1.36 as spec.version asks; IBM applies control plane patches " +
				"itself; IBM no longer supports 1.36: raise spec.version to 1.37, which IBM's upgrade path for this " +
				"cluster lists" + controlPlaneNewerNote,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.State, in.Available = "unsupported", available
				return in
			}},
		{name: "an IBM patch in progress keeps the True with the note", wantStatus: metav1.ConditionTrue, wantNote: controlPlaneNewerNote,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.36")
				in.Cluster.TargetVersion, in.Available = "1.36.6_1540", available
				return in
			}},
		{name: "ROKS names the OpenShift minors", wantStatus: metav1.ConditionTrue,
			wantNote: "; update available: IBM's upgrade path for this cluster lists 4.22; raise spec.version to update",
			wantMessage: "the control plane runs 4.21.35_1537_openshift, minor 4.21 as spec.version asks; IBM applies control plane " +
				"patches itself; update available: IBM's upgrade path for this cluster lists 4.22; raise spec.version to update",
			in: func() ControlPlaneVersionInput { in := fx.roks("4.21"); in.Available = []string{"4.22"}; return in }},
		{name: "OpenShift 4.22 names both minors of the fork", wantStatus: metav1.ConditionTrue,
			wantNote: "; update available: IBM's upgrade path for this cluster lists 4.23, 5.0; raise spec.version to update",
			in: func() ControlPlaneVersionInput {
				in := roksOn422(fx, "4.22")
				in.Available = []string{"4.23", "5.0"}
				return in
			}},
		{name: "a raise is not up to date and names no note", wantStatus: metav1.ConditionFalse,
			in: func() ControlPlaneVersionInput {
				in := fx.iks("1.37")
				in.VersionUpdateRequest, in.Available, in.AvailablePatch = controlPlaneRequested("1.37", time.Minute, 1), available, "1.36.6_1550"
				return in
			}},
		{name: "a version skip names no note", wantStatus: metav1.ConditionFalse,
			in: func() ControlPlaneVersionInput { in := fx.iks("1.38"); in.Available = available; return in }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := DecideControlPlaneAction(tc.in())
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.NeedsUpgradePath || got.NeedsWorkers || got.RequestUpdate).To(BeFalse(), "the note asks for nothing")
			g.Expect(got.UpToDate.Status).To(Equal(tc.wantStatus), got.UpToDate.Message)
			if tc.wantMessage != "" {
				g.Expect(got.UpToDate.Message).To(Equal(tc.wantMessage))
			}
			if tc.wantNote != "" {
				g.Expect(got.UpToDate.Message).To(HaveSuffix(tc.wantNote))
			} else {
				g.Expect(got.UpToDate.Message).NotTo(ContainSubstring("update available"))
				g.Expect(got.UpToDate.Message).NotTo(ContainSubstring("lists control plane patch"))
			}
		})
	}
}

func TestUpgradeMinors(t *testing.T) {
	version := func(major, minor, patch, build int) kubernetesservice.ControlPlaneUpgradeVersion {
		return kubernetesservice.ControlPlaneUpgradeVersion{Major: major, Minor: minor, Patch: patch, Build: build}
	}
	var many []kubernetesservice.ControlPlaneUpgradeVersion
	var firstSixteen []string
	for minor := 56; minor >= 37; minor-- {
		many = append(many, version(1, minor, 0, 1500))
	}
	for minor := 37; minor < 37+maxAvailableVersions; minor++ {
		firstSixteen = append(firstSixteen, fmt.Sprintf("1.%d", minor))
	}
	testCases := []struct {
		name         string
		d            controlplanev1.Distribution
		controlPlane ibmversion.Minor
		path         *kubernetesservice.ControlPlaneUpgrades
		want         []string
	}{
		{name: "IKS lists the next minor", d: controlplanev1.DistributionKubernetes, controlPlane: ibmversion.Minor{Major: 1, Minor: 36},
			path: controlPlaneUpgrades(version(1, 37, 1, 1517)), want: []string{"1.37"}},
		{name: "the live answer of a control plane on the newest version lists nothing", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 37}, path: controlPlaneUpgrades()},
		{name: "OpenShift 4.22 forks into 4.23 and 5.0, sorted whatever IBM's order", d: controlplanev1.DistributionOpenShift,
			controlPlane: ibmversion.Minor{Major: 4, Minor: 22}, path: controlPlaneUpgrades(version(5, 0, 2, 1560), version(4, 23, 3, 1560)),
			want: []string{"4.23", "5.0"}},
		{name: "a patch of the control plane's minor is no minor", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, path: controlPlaneUpgrades(version(1, 36, 6, 1550), version(1, 37, 1, 1517)),
			want: []string{"1.37"}},
		{name: "a minor below the control plane's is left out", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, path: controlPlaneUpgrades(version(1, 35, 9, 1548))},
		{name: "several patches of a minor list it once", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, path: controlPlaneUpgrades(version(1, 37, 1, 1517), version(1, 37, 2, 1530)),
			want: []string{"1.37"}},
		{name: "no answer lists nothing", d: controlplanev1.DistributionKubernetes, controlPlane: ibmversion.Minor{Major: 1, Minor: 36}},
		{name: "the list stops at the API bound with the nearest minors", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, path: controlPlaneUpgrades(many...), want: firstSixteen},
		{name: "a minor longer than the API bound is left out", d: controlplanev1.DistributionKubernetes,
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, path: controlPlaneUpgrades(version(1, 123456789, 0, 1), version(1, 37, 1, 1517)),
			want: []string{"1.37"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := upgradeMinors(tc.d, tc.controlPlane, tc.path)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(len(got)).To(BeNumerically("<=", maxAvailableVersions))
			for _, name := range got {
				g.Expect(len(name)).To(BeNumerically("<=", maxAvailableVersionLength))
				_, err := ibmversion.ParseMinor(name)
				g.Expect(err).NotTo(HaveOccurred(), "every entry is MAJOR.MINOR like spec.version")
			}
		})
	}
}

func TestUpgradePatch(t *testing.T) {
	version := func(major, minor, patch, build int) kubernetesservice.ControlPlaneUpgradeVersion {
		return kubernetesservice.ControlPlaneUpgradeVersion{Major: major, Minor: minor, Patch: patch, Build: build}
	}
	parse := func(s string) ibmversion.Version {
		v, err := ibmversion.Parse(s)
		if err != nil {
			t.Fatalf("parsing %q: %v", s, err)
		}
		return v.WithoutPending()
	}
	testCases := []struct {
		name         string
		d            controlplanev1.Distribution
		controlPlane string
		path         *kubernetesservice.ControlPlaneUpgrades
		want         string
	}{
		{name: "a newer fix pack of the control plane's minor", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 36, 6, 1550), version(1, 37, 1, 1517)), want: "1.36.6_1550"},
		{name: "a newer build of the same patch", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 36, 5, 1540)), want: "1.36.5_1540"},
		{name: "the newest of several", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 36, 6, 1550), version(1, 36, 7, 1560), version(1, 36, 6, 1555)), want: "1.36.7_1560"},
		{name: "OpenShift carries the suffix", d: controlplanev1.DistributionOpenShift, controlPlane: "4.22.16_1540_openshift",
			path: controlPlaneUpgrades(version(4, 22, 17, 1545), version(5, 0, 2, 1560)), want: "4.22.17_1545_openshift"},
		{name: "the fix pack the control plane runs is no patch", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 36, 5, 1537))},
		{name: "an older fix pack is no patch", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 36, 4, 1530))},
		{name: "another minor is no patch", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537",
			path: controlPlaneUpgrades(version(1, 37, 1, 1517))},
		{name: "a minor-only control plane version names no fix pack", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36",
			path: controlPlaneUpgrades(version(1, 36, 6, 1550))},
		{name: "the live empty answer", d: controlplanev1.DistributionKubernetes, controlPlane: "1.37.1_1517", path: controlPlaneUpgrades()},
		{name: "no answer", d: controlplanev1.DistributionKubernetes, controlPlane: "1.36.5_1537"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := upgradePatch(tc.d, parse(tc.controlPlane), tc.path)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(len(got)).To(BeNumerically("<=", maxAvailablePatchLength))
		})
	}
}

func TestKeptNewerMinors(t *testing.T) {
	testCases := []struct {
		name         string
		kept         []string
		controlPlane ibmversion.Minor
		want         []string
	}{
		{name: "the control plane on the same minor keeps the list", kept: []string{"1.37", "1.38"},
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, want: []string{"1.37", "1.38"}},
		{name: "a minor the control plane reached is dropped", kept: []string{"1.37", "1.38"},
			controlPlane: ibmversion.Minor{Major: 1, Minor: 37}, want: []string{"1.38"}},
		{name: "a control plane past every entry keeps nothing", kept: []string{"1.37", "1.38"},
			controlPlane: ibmversion.Minor{Major: 1, Minor: 38}},
		{name: "entries that do not parse are dropped and the rest sorted", kept: []string{"1.38", "garbage", "1.37.1_1517", "1.37"},
			controlPlane: ibmversion.Minor{Major: 1, Minor: 36}, want: []string{"1.37", "1.38"}},
		{name: "nothing kept keeps nothing", controlPlane: ibmversion.Minor{Major: 1, Minor: 36}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(keptNewerMinors(tc.kept, tc.controlPlane)).To(Equal(tc.want))
		})
	}
}

func TestKeptPatch(t *testing.T) {
	controlPlane := func(s string) ibmversion.Version {
		v, err := ibmversion.Parse(s)
		if err != nil {
			t.Fatalf("parsing %q: %v", s, err)
		}
		return v.WithoutPending()
	}
	testCases := []struct {
		name, kept, controlPlane, want string
	}{
		{name: "a patch the control plane has not reached is kept", kept: "1.36.6_1550", controlPlane: "1.36.5_1537", want: "1.36.6_1550"},
		{name: "a patch IBM applied since is dropped", kept: "1.36.6_1550", controlPlane: "1.36.6_1550"},
		{name: "a control plane past the patch drops it", kept: "1.36.6_1550", controlPlane: "1.36.7_1560"},
		{name: "a control plane on another minor drops it", kept: "1.36.6_1550", controlPlane: "1.37.1_1517"},
		{name: "OpenShift is kept with its suffix", kept: "4.22.17_1545_openshift", controlPlane: "4.22.16_1540_openshift",
			want: "4.22.17_1545_openshift"},
		{name: "a value that does not parse is dropped", kept: "garbage", controlPlane: "1.36.5_1537"},
		{name: "a value with the pending marker is dropped", kept: "1.36.6_1550 (pending)", controlPlane: "1.36.5_1537"},
		{name: "nothing kept keeps nothing", controlPlane: "1.36.5_1537"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(keptPatch(tc.kept, controlPlane(tc.controlPlane))).To(Equal(tc.want))
		})
	}
}

func TestAvailableNote(t *testing.T) {
	testCases := []struct {
		name      string
		available []string
		want      string
	}{
		{name: "none", want: ""},
		{name: "empty", available: []string{}, want: ""},
		{name: "one", available: []string{"1.37"}, want: controlPlaneNewerNote},
		{name: "two", available: []string{"4.23", "5.0"},
			want: "; update available: IBM's upgrade path for this cluster lists 4.23, 5.0; raise spec.version to update"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(availableNote(tc.available)).To(Equal(tc.want))
		})
	}
}

func TestPatchNote(t *testing.T) {
	g := NewWithT(t)
	g.Expect(patchNote("")).To(BeEmpty())
	g.Expect(patchNote("1.36.6_1550")).To(Equal(controlPlanePatchNote))
}

func TestOneOf(t *testing.T) {
	g := NewWithT(t)
	g.Expect(oneOf([]string{"1.37"})).To(Equal("1.37"))
	g.Expect(oneOf([]string{"4.23", "5.0"})).To(Equal("one of 4.23, 5.0"))
	g.Expect(minorNames(nil)).To(Equal("none"))
	g.Expect(minorNames([]ibmversion.Minor{{Major: 4, Minor: 23}, {Major: 5, Minor: 0}})).To(Equal("4.23, 5.0"))
}

// TestWorkerMinorSkewed is the decision table of the worker skew rule shared by row 9 and the pools' report: IBM's
// count (MinorsApart; OpenShift 5.0 is one minor above 4.22) against IBM's limit (IKS 2, ROKS 1), and CAPIBM's own
// default only where IBM's count is unknown (a major IBM has not placed).
func TestWorkerMinorSkewed(t *testing.T) {
	minor := func(major, minor int) ibmversion.Minor { return ibmversion.Minor{Major: major, Minor: minor} }
	testCases := []struct {
		name                    string
		d                       controlplanev1.Distribution
		current, target, worker ibmversion.Minor
		wantSkewed, wantCounted bool
	}{
		{name: "IKS: two minors below the target are allowed", d: controlplanev1.DistributionKubernetes,
			current: minor(1, 36), target: minor(1, 37), worker: minor(1, 35), wantCounted: true},
		{name: "IKS: three minors below the target block", d: controlplanev1.DistributionKubernetes,
			current: minor(1, 36), target: minor(1, 37), worker: minor(1, 34), wantSkewed: true, wantCounted: true},
		{name: "ROKS: one minor below the target is allowed", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 22), target: minor(4, 23), worker: minor(4, 22), wantCounted: true},
		{name: "ROKS: two minors below the target block", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 22), target: minor(4, 23), worker: minor(4, 21), wantSkewed: true, wantCounted: true},
		{name: "ROKS 4.22 workers under 4.22 -> 5.0 are one minor behind and allowed", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 22), target: minor(5, 0), worker: minor(4, 22), wantCounted: true},
		{name: "ROKS 4.21 workers under 4.22 -> 5.0 are two minors behind and block", d: controlplanev1.DistributionOpenShift,
			current: minor(4, 22), target: minor(5, 0), worker: minor(4, 21), wantSkewed: true, wantCounted: true},
		{name: "ROKS 4.22 workers under 5.0 -> 5.1 are two minors behind and block", d: controlplanev1.DistributionOpenShift,
			current: minor(5, 0), target: minor(5, 1), worker: minor(4, 22), wantSkewed: true, wantCounted: true},
		// CAPIBM's default count between 4.23 and OpenShift 5, not yet verified against IBM Cloud (MinorsApart).
		{name: "ROKS 4.23 workers under 5.0 -> 5.1 are one minor behind by CAPIBM's default and allowed",
			d: controlplanev1.DistributionOpenShift, current: minor(5, 0), target: minor(5, 1), worker: minor(4, 23),
			wantCounted: true},
		{name: "ROKS 5.0 workers under 5.0 -> 5.1 are allowed", d: controlplanev1.DistributionOpenShift,
			current: minor(5, 0), target: minor(5, 1), worker: minor(5, 0), wantCounted: true},
		{name: "a major IBM has not placed: a worker on the control plane's minor is allowed",
			d: controlplanev1.DistributionOpenShift, current: minor(5, 9), target: minor(6, 0), worker: minor(5, 9)},
		{name: "a major IBM has not placed: a worker below the control plane's minor blocks",
			d: controlplanev1.DistributionOpenShift, current: minor(5, 9), target: minor(6, 0), worker: minor(5, 8),
			wantSkewed: true},
		{name: "within a major IBM has not placed, IBM's limit counts", d: controlplanev1.DistributionOpenShift,
			current: minor(6, 1), target: minor(6, 2), worker: minor(6, 0), wantSkewed: true, wantCounted: true},
		{name: "an unknown distribution gets the stricter one minor", current: minor(1, 36), target: minor(1, 37),
			worker: minor(1, 35), wantSkewed: true, wantCounted: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			skewed, counted := workerMinorSkewed(tc.d, tc.current, tc.target, tc.worker)
			g.Expect(skewed).To(Equal(tc.wantSkewed), "skewed")
			g.Expect(counted).To(Equal(tc.wantCounted), "counted by IBM's rule")
		})
	}
}

// TestBelowInIBMOrder pins the order row 7 and the pools' report use to tell which listed minor comes before another:
// IBM's count (MinorsApart), where OpenShift 4.23 and 5.0 stand at the same place, and ibmversion order only where
// IBM's count is unknown.
func TestBelowInIBMOrder(t *testing.T) {
	minor := func(major, minor int) ibmversion.Minor { return ibmversion.Minor{Major: major, Minor: minor} }
	testCases := []struct {
		name          string
		d             controlplanev1.Distribution
		lower, higher ibmversion.Minor
		want          bool
	}{
		{name: "IKS within its major", d: controlplanev1.DistributionKubernetes, lower: minor(1, 37), higher: minor(1, 38),
			want: true},
		{name: "a minor is not below itself", d: controlplanev1.DistributionKubernetes, lower: minor(1, 37),
			higher: minor(1, 37)},
		{name: "a higher minor is not below", d: controlplanev1.DistributionKubernetes, lower: minor(1, 38),
			higher: minor(1, 37)},
		{name: "4.22 is below 5.0", d: controlplanev1.DistributionOpenShift, lower: minor(4, 22), higher: minor(5, 0),
			want: true},
		// The pair ibmversion orders and IBM's count does not (CAPIBM's default count between 4.23 and OpenShift 5).
		{name: "4.23 is not below 5.0, they stand at the same place", d: controlplanev1.DistributionOpenShift,
			lower: minor(4, 23), higher: minor(5, 0)},
		{name: "5.0 is not below 4.23 either", d: controlplanev1.DistributionOpenShift, lower: minor(5, 0),
			higher: minor(4, 23)},
		{name: "4.23 is below 5.1", d: controlplanev1.DistributionOpenShift, lower: minor(4, 23), higher: minor(5, 1),
			want: true},
		{name: "a major IBM has not placed follows ibmversion order", d: controlplanev1.DistributionOpenShift,
			lower: minor(5, 9), higher: minor(6, 0), want: true},
		{name: "a Kubernetes major follows ibmversion order", d: controlplanev1.DistributionKubernetes, lower: minor(2, 0),
			higher: minor(1, 37)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(belowInIBMOrder(tc.d, tc.lower, tc.higher)).To(Equal(tc.want))
		})
	}
}

// TestSkewedWorkers checks which workers row 9 holds and which rule its message must name: the unparsable fail-safe,
// IBM's count across OpenShift's major (acrossMajor), and CAPIBM's default for a major IBM has not placed (uncounted).
func TestSkewedWorkers(t *testing.T) {
	versions := func(observed, desired ibmversion.Minor) controlPlaneVersions {
		return controlPlaneVersions{observed: observed, desired: desired, controlPlaneParsed: true}
	}
	testCases := []struct {
		name    string
		v       controlPlaneVersions
		workers []kubernetesservice.Worker
		want    workerSkew
	}{
		{name: "4.22 workers under 4.22 -> 5.0 hold nothing",
			v:       versions(ibmversion.Minor{Major: 4, Minor: 22}, ibmversion.Minor{Major: 5}),
			workers: []kubernetesservice.Worker{controlPlaneWorker("w-422", "4.22.17_1545_openshift")}},
		{name: "4.22 workers under 5.0 -> 5.1 are held by IBM's count across the major",
			v: versions(ibmversion.Minor{Major: 5}, ibmversion.Minor{Major: 5, Minor: 1}),
			workers: []kubernetesservice.Worker{controlPlaneWorker("w-b", "4.22.17_1545_openshift"),
				controlPlaneWorker("w-a", "4.22.17_1545_openshift"), controlPlaneWorker("w-50", "5.0.3_1550_openshift")},
			want: workerSkew{ids: []string{"w-a", "w-b"}, acrossMajor: true}},
		{name: "a worker whose version does not parse is held (fail safe), without naming a rule",
			v:       versions(ibmversion.Minor{Major: 4, Minor: 22}, ibmversion.Minor{Major: 4, Minor: 23}),
			workers: []kubernetesservice.Worker{controlPlaneWorker("w-x", "garbage")},
			want:    workerSkew{ids: []string{"w-x"}}},
		{name: "deleted and provisioning workers are left out",
			v: versions(ibmversion.Minor{Major: 4, Minor: 22}, ibmversion.Minor{Major: 4, Minor: 23}),
			workers: func() []kubernetesservice.Worker {
				deleted := controlPlaneWorker("w-del", "4.20.1_1500_openshift")
				deleted.ActualState = WorkerStateDeleted
				return []kubernetesservice.Worker{deleted, controlPlaneWorker("w-new", "")}
			}()},
		{name: "a major IBM has not placed: CAPIBM's default holds a worker below the control plane's minor",
			v:       versions(ibmversion.Minor{Major: 5, Minor: 9}, ibmversion.Minor{Major: 6}),
			workers: []kubernetesservice.Worker{controlPlaneWorker("w-58", "5.8.1_1500_openshift"), controlPlaneWorker("w-59", "5.9.1_1500_openshift")},
			want:    workerSkew{ids: []string{"w-58"}, uncounted: true}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			in := ControlPlaneVersionInput{Distribution: controlplanev1.DistributionOpenShift, Workers: tc.workers}
			NewWithT(t).Expect(in.skewedWorkers(tc.v)).To(Equal(tc.want))
		})
	}
}

func TestUpgradePathNumbering(t *testing.T) {
	version := func(major, minor int, flavor string) kubernetesservice.ControlPlaneUpgradeVersion {
		return kubernetesservice.ControlPlaneUpgradeVersion{Major: major, Minor: minor, Patch: 1, Build: 1500, Flavor: flavor}
	}
	testCases := []struct {
		name string
		d    controlplanev1.Distribution
		path *kubernetesservice.ControlPlaneUpgrades
		want string
	}{
		{name: "no path", d: controlplanev1.DistributionOpenShift, want: ""},
		{name: "IBM's empty list", d: controlplanev1.DistributionOpenShift, path: controlPlaneUpgrades(), want: ""},
		{name: "IKS 1.x", d: controlplanev1.DistributionKubernetes, path: controlPlaneUpgrades(version(1, 37, "")), want: ""},
		{name: "OpenShift 4.23 and 5.0", d: controlplanev1.DistributionOpenShift,
			path: controlPlaneUpgrades(version(5, 0, "openshift"), version(4, 23, "")), want: ""},
		{name: "OpenShift with a Kubernetes number", d: controlplanev1.DistributionOpenShift,
			path: controlPlaneUpgrades(version(4, 23, ""), version(1, 36, "openshift")),
			want: "lists 1.36.1_1500 (openshift), and CAPIBM reads the path of a Red Hat OpenShift control plane only as " +
				"OpenShift versions (not 1.x)"},
		{name: "Kubernetes with an OpenShift number", d: controlplanev1.DistributionKubernetes,
			path: controlPlaneUpgrades(version(4, 23, "")),
			want: "lists 4.23.1_1500, and CAPIBM reads the path of a Kubernetes control plane only as Kubernetes 1.x versions"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(upgradePathNumbering(tc.d, tc.path)).To(Equal(tc.want))
		})
	}
}

func TestUpgradePathUnreadable(t *testing.T) {
	notFound := &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusNotFound,
		IncidentID: "inc-1"}
	g := NewWithT(t)
	g.Expect(upgradePathUnreadable("c1", notFound)).To(Equal("CAPIBM cannot read IBM's upgrade path for IBM cluster c1: "+
		"IBM answered HTTP 404"), "no incident ID: the same failure gives the same text")
	g.Expect(upgradePathUnreadable("c1", &kubernetesservice.UpgradePathError{URL: "https://containers.cloud.ibm.com/unsafe/graphql",
		Err: notFound})).To(Equal("CAPIBM cannot read IBM's upgrade path for IBM cluster c1 at " +
		"https://containers.cloud.ibm.com/unsafe/graphql: IBM answered HTTP 404"))
}

func TestUpgradePathNote(t *testing.T) {
	g := NewWithT(t)
	g.Expect(upgradePathNote("")).To(BeEmpty())
	g.Expect(upgradePathNote("CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 404")).To(Equal(
		"; CAPIBM cannot read IBM's upgrade path for IBM cluster c1: IBM answered HTTP 404, so " +
			"status.controlPlaneVersion.available and status.controlPlaneVersion.availablePatch keep their last values"))
}
