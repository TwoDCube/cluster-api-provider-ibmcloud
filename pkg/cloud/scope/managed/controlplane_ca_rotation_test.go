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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"
)

// The CA rotation table tests decide on the getCluster captures of the live rotations of 2026-11-26 (IKS 1.36 and ROKS
// 4.22 in eu-de; kubernetesservice testdata): the IKS cluster was created at 2026-11-25T23:45:58Z, its create step began
// at 00:18:14Z and ended at 00:51:41Z, the rotate was requested at 01:07:02Z and completed at 01:40:54Z.

// The dates of the IKS captures, as CAPIBM parses them.
var (
	caIKSCreated = time.Date(2026, 11, 25, 23, 45, 58, 0, time.UTC)
	caIKSStart   = time.Date(2026, 11, 26, 0, 18, 14, 0, time.UTC)
	// caIKSCreateEnd is the end of the create step (actionCompletedDate at ready_for_rotation).
	caIKSCreateEnd = time.Date(2026, 11, 26, 0, 51, 41, 0, time.UTC)
	// caIKSCutoff is the cutoff of the worker replacement: the end of the create step, because IBM's Effc1 check counted
	// a worker created during the step (observed on IBM Cloud 2026-11-29; CARotationReplaceWorkersCutoff).
	caIKSCutoff    = caIKSCreateEnd
	caIKSRotate    = time.Date(2026, 11, 26, 1, 7, 2, 0, time.UTC)
	caIKSCompleted = time.Date(2026, 11, 26, 1, 40, 54, 0, time.UTC)
	// caNow is the decisions' clock: after the whole IKS rotation.
	caNow = time.Date(2026, 11, 26, 3, 0, 0, 0, time.UTC)
)

// caCapture returns the IKS getCluster capture of a CA rotation step: none, create_in_progress, ready_for_rotation,
// rotating or rotation_complete.
func caCapture(t *testing.T, step string) *kubernetesservice.Cluster {
	t.Helper()
	c := loadCluster(t, "iks-getCluster-ca-"+step+".json")
	return &c
}

// caWorkers returns a listing of the IKS capture's workers for CARotationInput.Workers: the worker of the live
// getWorkers capture, and one IBM lists deleted, which no listing records.
func caWorkers(t *testing.T) CARotationClusterWorkers {
	t.Helper()
	workers := loadWorkers(t, "iks-getWorkers-normal.json")
	workers = append(workers, kubernetesservice.Worker{ID: "kube-iksclusterid00000001-gone", ActualState: WorkerStateDeleted})
	return CARotationClusterWorkers{Listed: true, IBM: workers}
}

// caPools returns the listed pools of the IKS capture's cluster: IBM's pool "default" managed by the
// IBMCloudManagedMachinePool dev-default, which reports report and keeps the Automatic policy, so that CAPIBM replaces
// its workers itself (caManualPools has the Manual twin).
func caPools(report infrav1.PoolCARotationStatus) CARotationPools {
	return CARotationPools{Listed: true,
		IBM: []kubernetesservice.WorkerPool{{ID: "pool-default", Name: "default", SizePerZone: 2,
			Zones: []kubernetesservice.WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 2}}}},
		Managed: []CARotationPool{{Name: "dev-default", PoolID: "pool-default", Report: report,
			Policy: infrav1.WorkerUpdatePolicyAutomatic}},
	}
}

// caManualPools is caPools with dev-default on the Manual policy (omitted) and spec.rollout.after rolloutAfter (the
// zero time for none): CAPIBM replaces none of its workers on its own.
func caManualPools(report infrav1.PoolCARotationStatus, rolloutAfter time.Time) CARotationPools {
	pools := caPools(report)
	pools.Managed[0].Policy, pools.Managed[0].RolloutAfter = "", rolloutAfter
	return pools
}

// caLeft is the report of a pool with n workers left for the IKS capture's cutoff.
func caLeft(n int32) infrav1.PoolCARotationStatus {
	return infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To(n)}
}

// caDone is the report of a pool that has replaced every worker for the IKS capture's cutoff.
func caDone() infrav1.PoolCARotationStatus {
	return infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](0)}
}

// caListedAt returns the record of the IKS capture's rotation as CAPIBM leaves it after the create step it saw: its
// start, and IBM's listing of the cluster's workers taken during that step at listTime (the cutoff itself, or later when
// CAPIBM first saw the step later).
func caListedAt(listTime time.Time) controlplanev1.CertificateAuthorityRotation {
	return controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
		StartTime: metav1.NewTime(caIKSStart), Step: CARotationStatusCreateInProgress,
		Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(listTime),
			Step: CARotationStatusCreateInProgress, IDs: []string{"kube-iksclusterid00000001-exampletest-example-0000015f"}}}
}

// caHistoryStart is the start of a rotation the record shows completed before the IKS capture's rotation: five minutes
// after the cluster's creation, twenty minutes long.
var caHistoryStart = caIKSCreated.Add(5 * time.Minute)

// caHistory returns the record of the rotation that began at caHistoryStart, which CAPIBM drove to its end for the
// request requestedAfter: the history the record keeps once IBM reports it complete.
func caHistory(requestedAfter time.Time) controlplanev1.CertificateAuthorityRotation {
	return controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(requestedAfter),
		StartTime: metav1.NewTime(caHistoryStart), CreateRequestTime: metav1.NewTime(caHistoryStart), CreateAttempts: 1,
		ReplaceWorkersCreatedBefore: metav1.NewTime(caHistoryStart.Add(10 * time.Minute)),
		RotateRequestTime:           metav1.NewTime(caHistoryStart.Add(15 * time.Minute)),
		CompletionTime:              metav1.NewTime(caHistoryStart.Add(20 * time.Minute)), Step: CARotationStatusComplete}
}

// caRefused is a RotationRefused condition written for generation 1.
func caRefused() *metav1.Condition {
	return &metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition,
		Status: metav1.ConditionFalse, Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason,
		Message: "IBM Cloud refused asking for a new CA of IBM cluster x with HTTP 403", ObservedGeneration: 1}
}

// TestDecideCARotation covers every row of DecideCARotation on the live captures.
func TestDecideCARotation(t *testing.T) {
	const (
		trueStatus    = metav1.ConditionTrue
		falseStatus   = metav1.ConditionFalse
		unknownStatus = metav1.ConditionUnknown
	)
	reason := func(r string) string { return r }
	testCases := []struct {
		name string
		in   func() CARotationInput
		// want* describe the decision; an empty string or zero value is not checked unless noted.
		wantStatus    metav1.ConditionStatus
		wantReason    string
		wantMessage   []string
		wantNoMessage []string
		wantCreate    bool
		wantRotate    bool
		wantNeeds     bool
		wantPoll      Interval
		wantRecheck   time.Time
		wantRecord    func(g Gomega, r controlplanev1.CertificateAuthorityRotation)
		wantUnmanaged bool
		wantWarn      bool
		wantCompleted bool
		// unlisted leaves the cluster's workers unlisted in this reconcile (CARotationInput.Workers); every other row
		// gets the IKS listing (caWorkers), which rows 5 and 6 record when the record has none.
		unlisted bool
		// wantNeedsWorkers expects NeedsWorkers.
		wantNeedsWorkers bool
	}{
		// Unknown: fail safe, nothing is sent.
		{name: "a status CAPIBM does not know sends nothing", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.CARotationStatus = "rotation_paused"
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{`IBM reports CA rotation status "rotation_paused"`, "CAPIBM sends no CA request"}},
		{name: "a trigger date CAPIBM cannot read in ready_for_rotation sends nothing", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.CARotationTriggerDate = "yesterday"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{`actionTriggerDate "yesterday"`, "CAPIBM replaces no worker and sends no CA request"}},
		{name: "the cutoff is the end of the create step, so a completed date CAPIBM cannot read in ready_for_rotation sends nothing", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.CARotationCompletedDate = "yesterday"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caLeft(1)), Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{`actionCompletedDate "yesterday"`, "CAPIBM replaces no worker and sends no CA request"}},
		{name: "the cutoff is the end of the create step, not its trigger: IBM's Effc1 counted a worker created during the step", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caLeft(1)), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"), wantMessage: []string{"dev-default: 1 worker"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCreateEnd), "the end of the create step, not its trigger")
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart), "the start stays the trigger")
			}},
		{name: "a createdDate CAPIBM cannot read sends nothing", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.CreatedDate = ""
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus")},

		// Row 1: no request.
		{name: "row 1: no rotateAfter and no rotation", in: func() CARotationInput {
			return CARotationInput{Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested")},
		{name: "row 1: a rotation started outside CAPIBM names the field that lets CAPIBM finish it", in: func() CARotationInput {
			return CARotationInput{Cluster: caCapture(t, "create_in_progress"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"),
			wantMessage: []string{"IBM shows a CA rotation of cluster iksclusterid00000001 (CA rotation status create_in_progress) " +
				"that CAPIBM does not drive: set spec.certificateAuthority.rotateAfter to 2026-11-26T00:18:14Z, when its create step began"},
			wantNoMessage: []string{"ibmcloud"}},
		{name: "row 1: rotateAfter removed mid-rotation stops CAPIBM and keeps the record", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Hour)),
				StartTime: metav1.NewTime(caIKSStart), ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), Step: "ready_for_rotation"}
			return CARotationInput{Cluster: caCapture(t, "ready_for_rotation"), Record: record, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"),
			wantMessage: []string{"set spec.certificateAuthority.rotateAfter to 2026-11-26T00:18:14Z, when its create step began"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the record is history, not a request")
				g.Expect(r.RotateRequestTime.IsZero()).To(BeTrue(), "no rotate is sent")
			}},
		{name: "row 1: the kept record follows IBM's step and completion, so the pools get no stale cutoff", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Hour)),
				StartTime: metav1.NewTime(caIKSStart), ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), Step: "ready_for_rotation"}
			return CARotationInput{Cluster: caCapture(t, "rotation_complete"), Record: record, Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Step).To(Equal("rotation_complete"))
				g.Expect(r.CompletionTime.Time).To(Equal(caIKSCompleted))
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart), "the completed rotation's start stays as its history")
				g.Expect(r.RequestedAfter.Time).To(Equal(caIKSStart.Add(-time.Hour)), "row 1 serves no request")
				g.Expect(caRotationInFlight(r)).To(BeFalse())
			}},
		{name: "row 1: a newer completion than the record's drops the older rotation's start", in: func() CARotationInput {
			return CARotationInput{Cluster: caCapture(t, "rotation_complete"), Record: caHistory(caHistoryStart.Add(-time.Minute)), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CompletionTime.Time).To(Equal(caIKSCompleted))
				g.Expect(r.StartTime.IsZero()).To(BeTrue(), "the start on record was that of an older rotation")
			}},
		{name: "row 1: a cluster without a record keeps none", in: func() CARotationInput {
			return CARotationInput{Cluster: caCapture(t, "rotation_complete"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r).To(Equal(controlplanev1.CertificateAuthorityRotation{}), "a record names the request it serves")
			}},
		{name: "row 2: the kept record follows IBM's step as well", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Hour)),
				StartTime: metav1.NewTime(caIKSStart), ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), Step: "ready_for_rotation"}
			return CARotationInput{RotateAfter: caNow.Add(time.Hour), Cluster: caCapture(t, "rotating"), Record: record, Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationScheduled"), wantRecheck: caNow.Add(time.Hour),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Step).To(Equal("rotating"))
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff))
			}},
		{name: "row 1: IBM rotating needs nobody", in: func() CARotationInput {
			return CARotationInput{Cluster: caCapture(t, "rotating"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("NoRotationRequested"), wantMessage: []string{"IBM completes it on its own"}},

		// Row 2: scheduled.
		{name: "row 2: a future rotateAfter schedules the rotation", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caNow.Add(2 * time.Hour), Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationScheduled"), wantRecheck: caNow.Add(2 * time.Hour),
			wantMessage: []string{"once spec.certificateAuthority.rotateAfter (2026-11-26T05:00:00Z) has passed"}},

		// Row 3: satisfied.
		{name: "row 3: a cluster created after rotateAfter is not rotated", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSCreated.Add(-time.Hour), Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"),
			wantMessage: []string{"IBM created cluster iksclusterid00000001 at 2026-11-25T23:45:58Z, not before " +
				"spec.certificateAuthority.rotateAfter (2026-11-25T22:45:58Z), and never rotated its CA"}},
		{name: "row 3: a rotateAfter of the creation within the clock skew is satisfied", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSCreated.Add(CARotationStartSkew), Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete")},
		{name: "row 3: a completed rotation that began after rotateAfter satisfies it and is announced once", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), CreateRequestTime: metav1.NewTime(caIKSStart), CreateAttempts: 1,
				ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), RotateRequestTime: metav1.NewTime(caIKSRotate), Step: "rotating"}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "rotation_complete"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"), wantCompleted: true,
			wantMessage: []string{"IBM completed a CA rotation of cluster iksclusterid00000001 at 2026-11-26T01:40:54Z whose new CA " +
				"was created from 2026-11-26T00:18:14Z"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CompletionTime.Time).To(Equal(caIKSCompleted))
				g.Expect(r.Step).To(Equal("rotation_complete"))
				g.Expect(r.CreateAttempts).To(Equal(int32(1)))
			}},
		{name: "row 3: the completion is announced only once", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), CreateRequestTime: metav1.NewTime(caIKSStart), CreateAttempts: 1,
				RotateRequestTime: metav1.NewTime(caIKSRotate), CompletionTime: metav1.NewTime(caIKSCompleted), Step: "rotation_complete"}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "rotation_complete"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete")},
		{name: "row 3: after clusterctl move the rotate request stands in for the lost start", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "rotation_complete"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"),
			wantMessage: []string{"CAPIBM has no record of when its create step began, and IBM's rotate request at " +
				"2026-11-26T01:07:02Z is not before spec.certificateAuthority.rotateAfter"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RequestedAfter.Time).To(Equal(caIKSStart.Add(-time.Minute)))
			}},

		// Row 4: start.
		{name: "row 4: an old cluster without a rotation gets a new CA", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: caCapture(t, "none"), Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true, wantPoll: IntervalCARotation,
			wantMessage: []string{"The CA of cluster iksclusterid00000001 dates from its creation at 2026-11-25T23:45:58Z, before " +
				"spec.certificateAuthority.rotateAfter (2026-11-26T02:59:00Z); CAPIBM asks IBM for a new CA (attempt 1)"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RequestedAfter.Time).To(Equal(caNow.Add(-time.Minute)))
				g.Expect(r.CreateRequestTime.Time).To(Equal(caNow))
				g.Expect(r.CreateAttempts).To(Equal(int32(1)))
			}},
		{name: "row 4: a request IBM does not show yet is not sent again within the grace", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-4 * time.Minute)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantPoll: IntervalCARotation,
			wantRecheck: caNow.Add(6 * time.Minute),
			wantMessage: []string{"IBM does not show the create step yet, and CAPIBM asks again at 2026-11-26T03:06:00Z"}},
		{name: "row 4: IBM's busy answer to that request stays within the grace", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-4 * time.Minute)), CreateAttempts: 1}
			busy := metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition,
				Status: metav1.ConditionFalse, Reason: reason("WaitingForIBM"), Message: "IBM Cloud answered CAPIBM's request asking " +
					"for a new CA of IBM cluster iksclusterid00000001 with HTTP 400 (IBM code Ef9cc): the control plane is not in the " +
					"deployed state, for example while IBM refreshes it, so IBM took nothing; CAPIBM asks again at 2026-11-26T03:06:00Z"}
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: caCapture(t, "none"), Current: &busy,
				Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantPoll: IntervalSteadyState,
			wantRecheck: caNow.Add(6 * time.Minute), wantMessage: []string{"(IBM code Ef9cc)", "so IBM took nothing"}},
		{name: "row 4: after the grace the request is sent again as the next attempt", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-caCreateGrace)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true,
			wantMessage: []string{"(attempt 2)"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CreateAttempts).To(Equal(int32(2)))
				g.Expect(r.CreateRequestTime.Time).To(Equal(caNow))
			}},
		{name: "row 4: IBM's 404 to that request stays within the grace", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-4 * time.Minute)), CreateAttempts: 1}
			refused := metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition,
				Status: metav1.ConditionFalse, Reason: reason("WaitingForIBM"), Message: "IBM Cloud answered CAPIBM's request asking " +
					"for a new CA of IBM cluster iksclusterid00000001 with HTTP 404 (IBM code A0006, \"" + caA0006Description + "\"), " +
					"although GetCluster found the cluster in resource group rg-1 a moment before"}
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: caCapture(t, "none"), Current: &refused,
				Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantPoll: IntervalSteadyState,
			wantRecheck: caNow.Add(6 * time.Minute), wantMessage: []string{"HTTP 404 (IBM code A0006, \"The specified cluster"},
			wantNoMessage: []string{"does not show the create step yet"}},
		{name: "row 4: within the grace a control plane IBM refreshes keeps IBM's answer, not a state IBM may leave before the resend",
			in: func() CARotationInput {
				record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
					CreateRequestTime: metav1.NewTime(caNow.Add(-4 * time.Minute)), CreateAttempts: 1}
				refused := metav1.Condition{Status: metav1.ConditionFalse, Reason: reason("WaitingForIBM"), Message: "IBM answered 404"}
				c := caCapture(t, "none")
				c.ControlPlaneState = "updating"
				return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: c, Current: &refused, Now: caNow}
			}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantRecheck: caNow.Add(6 * time.Minute),
			wantMessage: []string{"IBM answered 404"}, wantNoMessage: []string{"masterState"}},
		{name: "row 4: within the grace a control plane IBM refreshes keeps a request whose answer was lost in flight",
			in: func() CARotationInput {
				record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
					CreateRequestTime: metav1.NewTime(caNow.Add(-4 * time.Minute)), CreateAttempts: 1}
				creating := metav1.Condition{Status: metav1.ConditionFalse, Reason: reason("CreatingCertificateAuthority"),
					Message: "CAPIBM asks IBM for a new CA (attempt 1)"}
				c := caCapture(t, "none")
				c.ControlPlaneState = "updating"
				return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: c, Current: &creating, Now: caNow}
			}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantPoll: IntervalCARotation,
			wantRecheck: caNow.Add(6 * time.Minute), wantMessage: []string{"IBM does not show the create step yet"}},
		{name: "row 4: after the grace a control plane IBM refreshes holds the next request", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-caCreateGrace)), CreateAttempts: 1}
			refused := metav1.Condition{Status: metav1.ConditionFalse, Reason: reason("WaitingForIBM"), Message: "IBM answered 404"}
			c := caCapture(t, "none")
			c.ControlPlaneState = "updating"
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: c, Current: &refused, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"IBM reports masterState updating"}, wantNoMessage: []string{"IBM answered 404"}},
		{name: "row 4: IBM's refusal is kept for its hour whatever IBM's state", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-30 * time.Minute)), CreateAttempts: 1}
			c := caCapture(t, "none")
			c.State = "critical"
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: c, Current: caRefused(),
				Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotationRefused"), wantRecheck: caNow.Add(30 * time.Minute)},
		{name: "row 4: a control plane update in flight goes first", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: caCapture(t, "none"), Now: caNow,
				VersionUpdateRequest: "IBM is updating the control plane of cluster iksclusterid00000001 to 1.37.1_1549", UpdateIsMinor: true}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForVersionUpdate"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"IBM is updating the control plane of cluster iksclusterid00000001 to 1.37.1_1549, and IBM refuses control " +
				"plane minor updates during a CA rotation (it applies patches meanwhile), so the update goes first and " +
				"CAPIBM starts the rotation once it has finished"}},
		{name: "row 4, H8: an update CAPIBM cannot classify holds the start, and the message does not claim IBM's refusal", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: caCapture(t, "none"), Now: caNow,
				VersionUpdateRequest: "IBM is updating the control plane of cluster iksclusterid00000001 (masterState updating)"}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForVersionUpdate"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"IBM is updating the control plane of cluster iksclusterid00000001 (masterState updating), and CAPIBM " +
				"cannot tell whether it is a patch, which IBM applies during a CA rotation, or a minor update, which IBM refuses " +
				"during one, so CAPIBM starts the rotation once it has finished"},
			wantNoMessage: []string{"IBM refuses control plane minor updates during a CA rotation"}},
		{name: "row 4, H8: a patch IBM applies on its own holds nothing (VersionUpdateRequest is empty for it), so CAPIBM asks for a new CA", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.ControlPlaneState, c.TargetVersion = "updating", "1.36.6_1541"
			c.ControlPlaneKubeVersion = "1.36.5_1537"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true, wantPoll: IntervalCARotation},
		{name: "row 4: a control plane IBM is refreshing takes no CA request", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.ControlPlaneState = "updating"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantMessage: []string{"IBM reports masterState updating"}},
		{name: "row 4: a cluster state that holds control plane updates holds the CA request", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.State = "unavailable"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantMessage: []string{"IBM reports state unavailable"}},
		{name: "row 4, H9: a critical cluster takes the CA request", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.State = "critical"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true, wantPoll: IntervalCARotation},
		{name: "row 4, H9: a cluster in warning takes the CA request", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.State = "warning"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true, wantPoll: IntervalCARotation},
		{name: "row 4: IBM's refusal is kept for an hour", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-30 * time.Minute)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: caCapture(t, "none"),
				Current: caRefused(), Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotationRefused"), wantRecheck: caNow.Add(30 * time.Minute)},
		{name: "row 4: a changed spec asks again at once after a refusal", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-30 * time.Minute)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-time.Hour), Record: record, Cluster: caCapture(t, "none"),
				Current: caRefused(), Generation: 2, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true,
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CreateAttempts).To(Equal(int32(1)), "the attempts count the requests for one rotateAfter")
			}},
		// A refused request is in nobody's hands, so the create grace, which protects a request IBM may have taken, does
		// not hold it once a change of the spec has ended the refusal's hour: the refusal's "or after a change of the
		// spec" means at once, not at the end of the grace, and the condition never says IBM may show the step yet.
		{name: "row 4: a changed spec asks again at once after a refusal, also within the create grace", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: caCapture(t, "none"),
				Current: caRefused(), Generation: 2, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true, wantPoll: IntervalCARotation,
			wantMessage: []string{"(attempt 2)"}, wantNoMessage: []string{"does not show"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CreateAttempts).To(Equal(int32(2)))
				g.Expect(r.CreateRequestTime.Time).To(Equal(caNow))
			}},
		{name: "row 4: within the create grace IBM's refusal of this generation is kept, not the grace text", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: caCapture(t, "none"),
				Current: caRefused(), Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotationRefused"), wantPoll: IntervalSteadyState,
			wantRecheck: caNow.Add(58 * time.Minute), wantNoMessage: []string{"does not show"}},
		{name: "row 4: a changed spec after a refusal still waits for a control plane IBM refreshes", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute)), CreateAttempts: 1}
			c := caCapture(t, "none")
			c.ControlPlaneState = "updating"
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: c, Current: caRefused(),
				Generation: 2, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"IBM reports masterState updating"}, wantNoMessage: []string{"does not show"}},
		{name: "row 4: after an hour the refused request is sent again", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caNow.Add(-2 * time.Hour)),
				CreateRequestTime: metav1.NewTime(caNow.Add(-caRefusalRetry)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caNow.Add(-2 * time.Hour), Record: record, Cluster: caCapture(t, "none"),
				Current: caRefused(), Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true},
		{name: "row 4: a rotation started outside CAPIBM before rotateAfter is followed by a second one", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(10 * time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), Step: "rotating"}
			return CARotationInput{RotateAfter: caIKSStart.Add(10 * time.Minute), Record: record, Cluster: caCapture(t, "rotation_complete"),
				Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true,
			wantMessage: []string{"The last CA rotation of cluster iksclusterid00000001, completed at 2026-11-26T01:40:54Z, created its " +
				"CA from 2026-11-26T00:18:14Z, before spec.certificateAuthority.rotateAfter (2026-11-26T00:28:14Z)"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart), "the last rotation's start stays until IBM shows the new create step")
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the record still describes the last rotation")
				g.Expect(r.CompletionTime.Time).To(Equal(caIKSCompleted))
				g.Expect(r.CreateRequestTime.Time).To(Equal(caNow))
				g.Expect(caRotationInFlight(r)).To(BeFalse(), "no rotation is in flight until IBM shows one")
			}},
		{name: "row 4: after clusterctl move a rotate request before rotateAfter starts a new rotation", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSCompleted, Cluster: caCapture(t, "rotation_complete"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true},
		{name: "row 4: a lost start with a rotate date CAPIBM cannot read sends nothing", in: func() CARotationInput {
			c := caCapture(t, "rotation_complete")
			c.CARotationTriggerDate = "soon"
			return CARotationInput{RotateAfter: caIKSCompleted, Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"), wantMessage: []string{`actionTriggerDate "soon"`}},
		{name: "row 4: a completed date CAPIBM cannot read at rotation_complete sends nothing", in: func() CARotationInput {
			c := caCapture(t, "rotation_complete")
			c.CARotationCompletedDate = "2026-11-26 01:40:54"
			return CARotationInput{RotateAfter: caIKSCompleted, Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{`actionCompletedDate "2026-11-26 01:40:54"`, "CAPIBM sends no CA request"}},
		{name: "row 4: an empty status after a recorded step is IBM's error path, not a cluster that never rotated", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), CompletionTime: metav1.NewTime(caIKSCompleted), Step: "rotation_complete"}
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Record: record, Cluster: caCapture(t, "none"), Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{"IBM reports no CA rotation status for cluster iksclusterid00000001 although it reported " +
				"rotation_complete before", "CAPIBM sends no CA request until IBM reports the status again"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.CreateRequestTime.IsZero()).To(BeTrue())
			}},
		{name: "row 4: a control plane IBM deploys names the rule that holds the CA request", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.ControlPlaneState = "deploying"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"),
			wantMessage: []string{"IBM reports masterState deploying, and CAPIBM asks IBM for a new CA once IBM reports the control plane " +
				"deployed and a cluster state that allows control plane updates"},
			wantNoMessage: []string{"normal"}},
		{name: "row 4: a cluster in state warning gets its new CA (D-dca-11)", in: func() CARotationInput {
			c := caCapture(t, "none")
			c.State = "warning"
			return CARotationInput{RotateAfter: caNow.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantCreate: true},

		// Row 5: IBM creates the new CA.
		{name: "row 5: IBM creates the CA CAPIBM asked for", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Second)),
				CreateRequestTime: metav1.NewTime(caIKSStart.Add(-time.Second)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Second), Record: record, Cluster: caCapture(t, "create_in_progress"),
				Now: caIKSStart.Add(time.Minute)}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantPoll: IntervalCARotation,
			wantMessage:   []string{"IBM is creating a new CA for cluster iksclusterid00000001 since 2026-11-26T00:18:14Z"},
			wantNoMessage: []string{"before spec.certificateAuthority.rotateAfter"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(r.Step).To(Equal("create_in_progress"))
			}},
		{name: "row 5: IBM's clock a minute behind the request still satisfies rotateAfter", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(time.Minute), Cluster: caCapture(t, "create_in_progress"),
				Now: caIKSStart.Add(2 * time.Minute)}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"),
			wantNoMessage: []string{"before spec.certificateAuthority.rotateAfter"}},
		{name: "row 5: a CLI rotation that began before rotateAfter is finished, and the message says what follows", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(time.Hour), Cluster: caCapture(t, "create_in_progress"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"),
			wantMessage: []string{"this rotation began at 2026-11-26T00:18:14Z, before spec.certificateAuthority.rotateAfter " +
				"(2026-11-26T01:18:14Z), so CAPIBM finishes it and then starts another one, which needs every worker replaced again; set " +
				"rotateAfter to 2026-11-26T00:18:14Z or earlier to accept this one"}},
		{name: "row 5: a trigger date CAPIBM cannot read sends nothing", in: func() CARotationInput {
			c := caCapture(t, "create_in_progress")
			c.CARotationTriggerDate = "now"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"), wantMessage: []string{`actionTriggerDate "now"`}},
		{name: "row 5: a trigger date CAPIBM cannot read stops a rotation it drives too", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), Step: "create_in_progress"}
			c := caCapture(t, "create_in_progress")
			c.CARotationTriggerDate = "now"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart), "the record is kept")
			}},

		// Rows 5 to 7 for a rotation the request does not ask for.
		{name: "row 5: a rotation started after the cluster's creation satisfied rotateAfter is not CAPIBM's", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSCreated.Add(-time.Hour), Cluster: caCapture(t, "create_in_progress"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"),
			wantMessage: []string{"IBM shows a CA rotation of cluster iksclusterid00000001 (CA rotation status create_in_progress) that " +
				"spec.certificateAuthority.rotateAfter does not ask for, so CAPIBM does not drive it: IBM created cluster " +
				"iksclusterid00000001 at 2026-11-25T23:45:58Z, not before spec.certificateAuthority.rotateAfter (2026-11-25T22:45:58Z), " +
				"so its CA satisfied the request before this rotation began; set spec.certificateAuthority.rotateAfter to " +
				"2026-11-26T00:18:14Z, when its create step began, to let CAPIBM finish it: the workers are replaced (by CAPIBM in " +
				"pools whose spec.workerUpdates.policy is Automatic, by the pool's spec.rollout.after in Manual pools), and CAPIBM " +
				"rotates to the new CA"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.IsZero()).To(BeTrue(), "CAPIBM does not take the rotation over")
				g.Expect(r.Step).To(Equal("create_in_progress"), "the record follows IBM's step")
			}},
		{name: "row 6: a rotation started after a completed rotation satisfied rotateAfter is not CAPIBM's and needs no pools", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caHistoryStart.Add(-time.Minute), Record: caHistory(caHistoryStart.Add(-time.Minute)),
				Cluster: caCapture(t, "ready_for_rotation"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"),
			wantMessage: []string{"(CA rotation status ready_for_rotation) that spec.certificateAuthority.rotateAfter does not ask for, " +
				"so CAPIBM does not drive it: the CA rotation of cluster iksclusterid00000001 that began at 2026-11-25T23:50:58Z and " +
				"completed at 2026-11-26T00:10:58Z satisfied spec.certificateAuthority.rotateAfter (2026-11-25T23:49:58Z) before this " +
				"rotation began; set spec.certificateAuthority.rotateAfter to 2026-11-26T00:18:14Z, when its create step began"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caHistoryStart), "the record keeps describing the completed rotation")
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caHistoryStart.Add(10*time.Minute)), "no new cutoff")
				g.Expect(r.Step).To(Equal("ready_for_rotation"))
				g.Expect(caRotationInFlight(r)).To(BeFalse(), "so the pools get no cutoff (CARotationCutoff)")
			}},
		{name: "row 7: IBM rotating in a rotation the request does not ask for completes on its own", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caHistoryStart.Add(-time.Minute), Record: caHistory(caHistoryStart.Add(-time.Minute)),
				Cluster: caCapture(t, "rotating"), Now: caNow}
		}, wantStatus: trueStatus, wantReason: reason("RotationComplete"),
			wantMessage: []string{"IBM is rotating cluster iksclusterid00000001 to a new CA (CA rotation status rotating) in a rotation " +
				"spec.certificateAuthority.rotateAfter does not ask for", "IBM completes it on its own"}},
		{name: "row 6: rotateAfter set to the start of a rotation that is not CAPIBM's makes CAPIBM drive it", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart, Record: caHistory(caHistoryStart.Add(-time.Minute)),
				Cluster: caCapture(t, "ready_for_rotation"), Now: caNow}
		}, wantNeeds: true},
		{name: "row 5: a rotation CAPIBM drives stays CAPIBM's when rotateAfter moves before the cluster's creation", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), CreateRequestTime: metav1.NewTime(caIKSStart), CreateAttempts: 1, Step: "create_in_progress"}
			return CARotationInput{RotateAfter: caIKSCreated.Add(-time.Hour), Record: record, Cluster: caCapture(t, "create_in_progress"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority")},
		{name: "row 5: a createdDate CAPIBM cannot read stops a rotation it does not drive yet", in: func() CARotationInput {
			c := caCapture(t, "create_in_progress")
			c.CreatedDate = "yesterday"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus")},

		// H10: IBM reports no creation date for a worker, so CAPIBM lists the cluster's workers once per rotation it drives,
		// as early as it sees the rotation, and the pools tell the workers IBM created before the cutoff by that listing.
		{name: "row 5, H10: the first look at the create step lists the cluster's workers first", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Second)),
				CreateRequestTime: metav1.NewTime(caIKSStart.Add(-time.Second)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Second), Record: record, Cluster: caCapture(t, "create_in_progress"),
				Now: caIKSStart.Add(time.Minute)}
		}, unlisted: true, wantNeedsWorkers: true, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"),
			wantPoll: IntervalCARotation, wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart), "the step is on record even should the listing fail")
				g.Expect(r.Workers.ListTime.IsZero()).To(BeTrue(), "nothing is listed yet")
			}},
		{name: "row 5, H10: the listing taken during the create step is recorded with its step, without deleted workers", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Second)),
				CreateRequestTime: metav1.NewTime(caIKSStart.Add(-time.Second)), CreateAttempts: 1}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Second), Record: record, Cluster: caCapture(t, "create_in_progress"),
				Now: caIKSStart.Add(time.Minute)}
		}, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"), wantPoll: IntervalCARotation,
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Workers.ListTime.Time).To(Equal(caIKSStart.Add(time.Minute)))
				g.Expect(r.Workers.Step).To(Equal(CARotationStatusCreateInProgress))
				g.Expect(r.Workers.IDs).To(Equal([]string{"kube-iksclusterid00000001-exampletest-example-0000015f"}))
			}},
		{name: "row 5, H10: a listing on record for this rotation is kept, and the workers are not listed again", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), Step: "create_in_progress",
				Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caIKSStart.Add(time.Second)),
					Step: "create_in_progress", IDs: []string{"w-old"}}}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "create_in_progress"),
				Now: caNow}
		}, unlisted: true, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Workers.IDs).To(Equal([]string{"w-old"}))
				g.Expect(r.Workers.ListTime.Time).To(Equal(caIKSStart.Add(time.Second)))
			}},
		{name: "row 5, H10: a new create step drops the listing of the rotation before it and lists again", in: func() CARotationInput {
			record := caHistory(caHistoryStart.Add(-time.Minute))
			record.Workers = controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caHistoryStart),
				Step: "create_in_progress", IDs: []string{"w-of-the-last-rotation"}}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "create_in_progress"),
				Now: caNow}
		}, unlisted: true, wantNeedsWorkers: true, wantStatus: falseStatus, wantReason: reason("CreatingCertificateAuthority"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(r.Workers.ListTime.IsZero()).To(BeTrue(), "the last rotation's listing says nothing about this one")
			}},
		{name: "row 6, H10: a rotation whose create step CAPIBM did not see is listed at ready_for_rotation before the pools, " +
			"and the cutoff waits for the listing", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Now: caNow}
		}, unlisted: true, wantNeedsWorkers: true, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantPoll: IntervalSteadyState,
			wantMessage: []string{"; CAPIBM did not see the rotation's create step, so it lists the cluster's workers for the " +
				"rotation first, and the pools replace workers for it once that listing is on record"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Step).To(Equal(CARotationStatusReadyForRotation), "the step is on record should the listing fail")
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(r.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue(),
					"no cutoff without the listing: a pool must not count for it without the workers that never joined")
				g.Expect(r.Workers.ListTime.IsZero()).To(BeTrue())
			}},
		{name: "row 6, H10: a cutoff on record without a listing is dropped until the listing is taken", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff),
				Step: CARotationStatusReadyForRotation}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Now: caNow}
		}, unlisted: true, wantNeedsWorkers: true, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue(), "a pool report for it was counted without the listing")
				g.Expect(r.RotateRequestTime.IsZero()).To(BeTrue())
			}},
		{name: "row 6, H10: a listing of an earlier rotation is dropped at ready_for_rotation, and the workers are listed again",
			in: func() CARotationInput {
				record := caHistory(caHistoryStart.Add(-time.Minute))
				record.Workers = controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caHistoryStart),
					Step: CARotationStatusCreateInProgress, IDs: []string{"w-of-the-last-rotation"}}
				return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
					Now: caNow}
			}, unlisted: true, wantNeedsWorkers: true, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(r.Workers).To(BeZero(), "the last rotation's listing says nothing about this one")
				g.Expect(r.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue())
			}},
		{name: "row 6, H10: a listing of an earlier rotation is replaced by this reconcile's, with step ready_for_rotation",
			in: func() CARotationInput {
				record := caHistory(caHistoryStart.Add(-time.Minute))
				record.Workers = controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caHistoryStart),
					Step: CARotationStatusCreateInProgress, IDs: []string{"w-of-the-last-rotation"}}
				return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
					Now: caNow}
			}, wantNeeds: true,
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Workers.Step).To(Equal(CARotationStatusReadyForRotation))
				g.Expect(r.Workers.ListTime.Time).To(Equal(caNow))
				g.Expect(r.Workers.IDs).To(Equal([]string{"kube-iksclusterid00000001-exampletest-example-0000015f"}))
			}},
		{name: "row 6, H10: the listing of a rotation whose create step CAPIBM did not see records ready_for_rotation", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caLeft(1)), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Workers.Step).To(Equal(CARotationStatusReadyForRotation))
				g.Expect(r.Workers.ListTime.Time).To(Equal(caNow))
				g.Expect(r.Workers.IDs).To(HaveLen(1))
			}},
		{name: "row 6, H10: the listing of the create step stays through ready_for_rotation", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), Step: "create_in_progress",
				Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caIKSStart.Add(time.Second)),
					Step: "create_in_progress", IDs: []string{"w-old"}}}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caLeft(1)), Now: caNow}
		}, unlisted: true, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Workers.Step).To(Equal(CARotationStatusCreateInProgress))
				g.Expect(r.Workers.IDs).To(Equal([]string{"w-old"}))
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the end of the create step")
			}},

		// Row 6: IBM waits for the workers and the rotate.
		{name: "row 6: the pools are listed first", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Now: caNow}
		}, wantNeeds: true},
		{name: "row 6: a trigger date CAPIBM cannot read replaces no worker", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.CARotationTriggerDate = "now"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"),
			wantMessage: []string{`actionTriggerDate "now"`, "CAPIBM replaces no worker and sends no CA request"}},
		{name: "row 6: every pool done but a control plane IBM refreshes holds the rotate", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), Step: "ready_for_rotation"}
			c := caCapture(t, "ready_for_rotation")
			c.ControlPlaneState = "updating"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"Every managed worker of cluster iksclusterid00000001 was replaced for its new CA; IBM reports " +
				"masterState updating, and CAPIBM asks IBM to rotate once IBM reports the control plane deployed and a cluster state that " +
				"allows control plane updates"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RotateRequestTime.IsZero()).To(BeTrue(), "no rotate is recorded")
			}},
		{name: "row 6: every pool done but a cluster state that holds control plane updates holds the rotate", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.State = "deploying"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantMessage: []string{"IBM reports state deploying"}},
		{name: "row 6, H9: every pool done in state critical sends the rotate", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.State = "critical"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true},
		{name: "row 6, H8: every pool done while IBM applies a patch of its own sends the rotate", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.ControlPlaneState, c.TargetVersion = "updating", "1.36.6_1541"
			c.ControlPlaneKubeVersion = "1.36.5_1537"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true},
		{name: "row 6: every pool done in state warning sends the rotate (D-dca-11)", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.State = "warning"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true},
		{name: "row 6: a minor update IBM only shows queued does not hold the pools, and the message names IBM's refusal", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.TargetVersion = "1.37.1_1549"
			pools := caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](1)})
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: pools, Now: caNow,
				VersionUpdateRequest: "IBM is updating the control plane of cluster iksclusterid00000001 to 1.37.1_1549", UpdateIsMinor: true}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage: []string{"left: dev-default: 1 worker; IBM is updating the control plane of cluster iksclusterid00000001 to " +
				"1.37.1_1549: IBM refuses control plane minor updates during a CA rotation (it applies patches meanwhile), so IBM " +
				"applies it only after the rotation, and the pools do not wait for it"}},
		{name: "row 6: a queued update CAPIBM cannot classify does not hold the pools, and the message claims no refusal", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.ControlPlaneKubeVersion += " (pending)"
			pools := caPools(caLeft(1))
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: pools, Now: caNow,
				VersionUpdateRequest: "IBM is updating the control plane of cluster iksclusterid00000001 (masterState deployed)"}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage: []string{"; IBM is updating the control plane of cluster iksclusterid00000001 (masterState deployed), which IBM " +
				"shows queued and does not apply yet, so the pools do not wait for it"},
			wantNoMessage: []string{"IBM refuses control plane minor updates"}},
		{name: "row 6: a control plane update IBM applies now holds the pools, and the message says so", in: func() CARotationInput {
			c := caCapture(t, "ready_for_rotation")
			c.State = "updating"
			pools := caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](1)})
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: c, Pools: pools, Now: caNow,
				VersionUpdateRequest: "IBM is updating the control plane of cluster iksclusterid00000001 (masterState deployed)"}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage: []string{"; IBM is updating the control plane of cluster iksclusterid00000001 (masterState deployed), and the pools " +
				"replace workers once IBM has finished it"}},
		{name: "row 6: managed pools still replace workers", in: func() CARotationInput {
			pools := caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](2)})
			pools.IBM = append(pools.IBM, kubernetesservice.WorkerPool{ID: "pool-spare", Name: "spare", SizePerZone: 1,
				Zones: []kubernetesservice.WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 1}}})
			pools.Managed = append(pools.Managed, CARotationPool{Name: "dev-spare", PoolID: "pool-spare"},
				CARotationPool{Name: "dev-new"})
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Pools: pools, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"IBM created a new CA for cluster iksclusterid00000001 (CA rotation status ready_for_rotation) and rotates to it once every worker IBM created before 2026-11-26T00:51:41Z, also one that never joined as a Node, is replaced: CAPIBM replaces those of pools whose spec.workerUpdates.policy is " +
				"Automatic, drained, as each pool's spec.rollout.strategy says, and those of Manual pools once the pool's " +
				"spec.rollout.after asks for them, then asks IBM to rotate; left: dev-default: 2 workers, dev-spare: not counted yet"},
			wantNoMessage: []string{"waiting for its spec.rollout.after"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the cutoff is the end of IBM's create step")
				g.Expect(r.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(r.Step).To(Equal("ready_for_rotation"))
			}},
		{name: "row 6: a count for another cutoff is no count", in: func() CARotationInput {
			// The start of the create step, the cutoff before IBM was observed to count a worker created during the step: a
			// count for it is no count for the end of the step.
			pools := caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSStart), WorkersToReplace: ptr.To[int32](0)})
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Pools: pools, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"), wantMessage: []string{"dev-default: not counted yet"}},
		// Manual stays manual: CAPIBM replaces no worker of a Manual pool for the rotation on its own; the pool's owner sets
		// its spec.rollout.after to a time after the cutoff (caRotationReplacementOf).
		{name: "row 6: a Manual pool waits for its owner's rollout.after, and nothing else moves", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caManualPools(caLeft(2), time.Time{}), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForWorkerRollout"), wantPoll: IntervalSteadyState,
			wantMessage: []string{"; left: dev-default: 2 workers, waiting for its spec.rollout.after (Manual policy); CAPIBM " +
				"replaces no worker of a Manual pool on its own: set spec.rollout.after of dev-default to a time after " +
				"2026-11-26T00:51:41Z, which replaces the workers, drained, as the pool's spec.rollout.strategy says (with IBM's " +
				"update, onto the control plane's minor), or set spec.workerUpdates.policy: Automatic"}},
		{name: "row 6: a Manual pool whose passed rollout.after lies before the cutoff still waits", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caManualPools(caLeft(1), caIKSCutoff.Add(-time.Second)), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForWorkerRollout"),
			wantMessage: []string{"left: dev-default: 1 worker, waiting for its spec.rollout.after (Manual policy); CAPIBM replaces " +
				"no worker of a Manual pool on its own: set spec.rollout.after of dev-default to a time after 2026-11-26T00:51:41Z"}},
		{name: "row 6: a Manual pool whose rollout.after lies ahead is named with its time", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caManualPools(caLeft(2), caNow.Add(time.Hour)), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage:   []string{"; left: dev-default: 2 workers, replaced from 2026-11-26T04:00:00Z (spec.rollout.after)"},
			wantNoMessage: []string{"waiting for its spec.rollout.after", "CAPIBM replaces no worker of a Manual pool"}},
		{name: "row 6: a Manual pool whose passed rollout.after at the cutoff asks for the workers replaces them", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caManualPools(caLeft(2), caIKSCutoff), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage:   []string{"; left: dev-default: 2 workers"},
			wantNoMessage: []string{"waiting for its spec.rollout.after", "CAPIBM replaces no worker of a Manual pool"}},
		{name: "row 6: an Automatic pool replacing next to a waiting Manual pool is ReplacingWorkers and names the Manual pool",
			in: func() CARotationInput {
				pools := caPools(caLeft(1))
				pools.IBM = append(pools.IBM, kubernetesservice.WorkerPool{ID: "pool-spare", Name: "spare", SizePerZone: 1,
					Zones: []kubernetesservice.WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 1}}})
				pools.Managed = append(pools.Managed, CARotationPool{Name: "dev-spare", PoolID: "pool-spare", Report: caLeft(1),
					Policy: infrav1.WorkerUpdatePolicyManual})
				return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff), Cluster: caCapture(t, "ready_for_rotation"),
					Pools: pools, Now: caNow}
			}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"),
			wantMessage: []string{"; left: dev-default: 1 worker, dev-spare: 1 worker, waiting for its spec.rollout.after (Manual " +
				"policy); CAPIBM replaces no worker of a Manual pool on its own: set spec.rollout.after of dev-spare to a time after " +
				"2026-11-26T00:51:41Z"}},
		// A listing taken after the cutoff (CAPIBM first saw the create step ten minutes late) also holds the workers IBM
		// created in between: a Manual pool's spec.rollout.after replaces the listed workers only at or after the listing's
		// time, and the message names that time, so that the field never replaces a worker IBM created after it.
		{name: "row 6: a Manual pool whose rollout.after lies at the cutoff but before a later listing still waits, named with the listing's time",
			in: func() CARotationInput {
				return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff.Add(10 * time.Minute)),
					Cluster: caCapture(t, "ready_for_rotation"), Pools: caManualPools(caLeft(1), caIKSCutoff), Now: caNow}
			}, wantStatus: falseStatus, wantReason: reason("WaitingForWorkerRollout"),
			wantMessage: []string{"set spec.rollout.after of dev-default to a time after 2026-11-26T01:01:41Z (when CAPIBM listed the " +
				"cluster's workers for the rotation; the cutoff is 2026-11-26T00:51:41Z)"}},
		{name: "row 6: a Manual pool whose passed rollout.after lies at a later listing's time replaces the workers", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caListedAt(caIKSCutoff.Add(10 * time.Minute)),
				Cluster: caCapture(t, "ready_for_rotation"), Pools: caManualPools(caLeft(1), caIKSCutoff.Add(10*time.Minute)), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("ReplacingWorkers"), wantMessage: []string{"; left: dev-default: 1 worker"},
			wantNoMessage: []string{"waiting for its spec.rollout.after", "CAPIBM replaces no worker of a Manual pool"}},
		{name: "row 6: a Manual pool that reports none left does not hold the rotate", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caManualPools(caDone(), time.Time{}), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true},
		{name: "row 6: every pool done sends the rotate", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true, wantPoll: IntervalCARotation,
			wantMessage: []string{"Every managed worker of cluster iksclusterid00000001 was replaced for its new CA; CAPIBM asks IBM " +
				"to rotate to it"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RotateRequestTime.Time).To(Equal(caNow))
			}},
		{name: "row 6: unmanaged pools do not stop the rotate, are named and warned about once", in: func() CARotationInput {
			pools := caPools(caDone())
			pools.IBM = append(pools.IBM, kubernetesservice.WorkerPool{ID: "pool-legacy", Name: "legacy", SizePerZone: 1,
				Zones: []kubernetesservice.WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 1}, {ID: "eu-de-2", WorkerCount: 1}}},
				kubernetesservice.WorkerPool{ID: "pool-empty", Name: "empty"})
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Pools: pools, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true, wantUnmanaged: true, wantWarn: true,
			wantMessage: []string{"IBM pools no IBMCloudManagedMachinePool manages: legacy (2 workers); IBM refuses the rotate until " +
				"their workers are replaced as well"},
			wantNoMessage: []string{"empty ("}},
		{name: "row 6: the unmanaged-pools warning is not repeated", in: func() CARotationInput {
			pools := caPools(caDone())
			pools.IBM = append(pools.IBM, kubernetesservice.WorkerPool{ID: "pool-legacy", Name: "legacy", SizePerZone: 1})
			current := &metav1.Condition{Reason: "ReplacingWorkers", Message: "...; " + caUnmanagedNote + ": legacy (1 worker)"}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Cluster: caCapture(t, "ready_for_rotation"), Pools: pools,
				Current: current, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true, wantUnmanaged: true},
		{name: "row 6: a rotate sent a moment ago is not sent again", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				RotateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute))}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRecheck: caNow.Add(3 * time.Minute),
			wantMessage: []string{"IBM does not show the rotation yet"}},
		{name: "row 6: IBM's Effc1 answer stays until the next attempt", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				RotateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute))}
			current := &metav1.Condition{Status: metav1.ConditionFalse, Reason: "WaitingForIBM", Message: "IBM refused the rotate (Effc1)"}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Current: current, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("WaitingForIBM"), wantMessage: []string{"IBM refused the rotate (Effc1)"},
			wantRecheck: caNow.Add(3 * time.Minute)},
		{name: "row 6: a refused rotate stays visible and is held for an hour", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				RotateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute))}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Current: caRefused(), Generation: 1, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotationRefused"), wantRecheck: caNow.Add(58 * time.Minute)},
		{name: "row 6: a changed spec asks again at once after a refused rotate, also within the rotate retry", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				RotateRequestTime: metav1.NewTime(caNow.Add(-2 * time.Minute))}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Current: caRefused(), Generation: 2, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true, wantPoll: IntervalCARotation,
			wantNoMessage: []string{"does not show"},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RotateRequestTime.Time).To(Equal(caNow))
			}},
		{name: "row 6: five minutes after Effc1 the rotate is sent again", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				RotateRequestTime: metav1.NewTime(caNow.Add(-caRotateRetry))}
			current := &metav1.Condition{Status: metav1.ConditionFalse, Reason: "WaitingForIBM", Message: "IBM refused the rotate (Effc1)"}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Current: current, Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRotate: true},
		{name: "row 6: a rotateAfter changed mid-rotation keeps what the record says about IBM's rotation", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Hour)),
				StartTime: metav1.NewTime(caIKSStart), CreateRequestTime: metav1.NewTime(caIKSStart), CreateAttempts: 2,
				RotateRequestTime: metav1.NewTime(caNow.Add(-time.Minute))}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "ready_for_rotation"),
				Pools: caPools(caDone()), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantRecheck: caNow.Add(4 * time.Minute),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.RequestedAfter.Time).To(Equal(caIKSStart.Add(-time.Minute)))
				g.Expect(r.CreateAttempts).To(BeZero())
				g.Expect(r.CreateRequestTime.Time).To(Equal(caIKSStart))
				g.Expect(r.RotateRequestTime.Time).To(Equal(caNow.Add(-time.Minute)), "the rotate in flight still holds the next one")
			}},

		// Row 7: IBM rotates.
		{name: "row 7: IBM rotates", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart)}
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: caCapture(t, "rotating"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantPoll: IntervalCARotation,
			wantMessage:   []string{"IBM is rotating cluster iksclusterid00000001 to its new CA since 2026-11-26T01:07:02Z"},
			wantNoMessage: []string{"starts another one"}},
		{name: "row 7: a rotate date CAPIBM cannot read sends nothing", in: func() CARotationInput {
			record := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
				StartTime: metav1.NewTime(caIKSStart), RotateRequestTime: metav1.NewTime(caIKSRotate), Step: "ready_for_rotation"}
			c := caCapture(t, "rotating")
			c.CARotationTriggerDate = "now"
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: record, Cluster: c, Now: caNow}
		}, wantStatus: unknownStatus, wantReason: reason("UnknownRotationStatus"), wantMessage: []string{`actionTriggerDate "now"`},
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.Step).To(Equal("ready_for_rotation"), "the record is kept")
			}},
		{name: "row 7: a rotation CAPIBM did not see the create of drops the completed rotation's start", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSStart.Add(-time.Minute), Record: caHistory(caIKSCreated.Add(-time.Hour)),
				Cluster: caCapture(t, "rotating"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"),
			wantRecord: func(g Gomega, r controlplanev1.CertificateAuthorityRotation) {
				g.Expect(r.StartTime.IsZero()).To(BeTrue(), "the start on record was that of the completed rotation")
				g.Expect(r.CompletionTime.IsZero()).To(BeTrue())
			}},
		{name: "row 7: a rotation whose create CAPIBM did not see and whose rotate came before rotateAfter announces a second one", in: func() CARotationInput {
			return CARotationInput{RotateAfter: caIKSRotate.Add(time.Hour), Cluster: caCapture(t, "rotating"), Now: caNow}
		}, wantStatus: falseStatus, wantReason: reason("RotatingCertificateAuthority"), wantMessage: []string{"starts another one"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in()
			if !tc.unlisted && !in.Workers.Listed {
				in.Workers = caWorkers(t)
			}
			action, err := DecideCARotation(in)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(action.NeedsPools).To(Equal(tc.wantNeeds), "NeedsPools")
			g.Expect(action.NeedsWorkers).To(Equal(tc.wantNeedsWorkers), "NeedsWorkers")
			if tc.wantNeeds {
				// Nothing is sent before the pools are listed, but the step, the start and the cutoff are known (the workers
				// are listed already), and a listing that fails writes them (caRotationListingFailed), so that the pools get the
				// cutoff.
				g.Expect(action.CreateCA || action.RotateCA).To(BeFalse(), "nothing is sent before the pools are listed")
				g.Expect(action.Record.Step).To(Equal(CARotationStatusReadyForRotation))
				g.Expect(action.Record.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff))
				g.Expect(action.Record.StartTime.Time).To(Equal(caIKSStart))
				g.Expect(action.Condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason))
				g.Expect(action.Condition.Message).To(HavePrefix("IBM created a new CA for cluster iksclusterid00000001 (CA rotation " +
					"status ready_for_rotation) and rotates to it once every worker IBM created before 2026-11-26T00:51:41Z, also one " +
					"that never joined as a Node, is replaced"))
				g.Expect(action.Poll).To(Equal(IntervalSteadyState))
				g.Expect(action.Unmanaged).To(BeEmpty())
				if tc.wantRecord != nil {
					tc.wantRecord(g, action.Record)
				}
				return
			}
			g.Expect(action.Condition.Type).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition))
			g.Expect(action.Condition.Status).To(Equal(tc.wantStatus))
			g.Expect(action.Condition.Reason).To(Equal(tc.wantReason))
			for _, part := range tc.wantMessage {
				g.Expect(action.Condition.Message).To(ContainSubstring(part))
			}
			for _, part := range tc.wantNoMessage {
				g.Expect(action.Condition.Message).NotTo(ContainSubstring(part))
			}
			g.Expect(action.CreateCA).To(Equal(tc.wantCreate), "CreateCA")
			g.Expect(action.RotateCA).To(Equal(tc.wantRotate), "RotateCA")
			g.Expect(action.CreateCA && action.RotateCA).To(BeFalse(), "at most one request per decision")
			if tc.wantPoll != "" {
				g.Expect(action.Poll).To(Equal(tc.wantPoll))
			}
			g.Expect(action.RecheckAt).To(Equal(tc.wantRecheck), "RecheckAt")
			g.Expect(len(action.Unmanaged) > 0).To(Equal(tc.wantUnmanaged), "Unmanaged")
			g.Expect(action.WarnUnmanaged).To(Equal(tc.wantWarn), "WarnUnmanaged")
			g.Expect(action.Completed).To(Equal(tc.wantCompleted), "Completed")
			if tc.wantRecord != nil {
				tc.wantRecord(g, action.Record)
			}
			g.Expect(action.Condition.Message).NotTo(ContainSubstring("ibmcloud ks cluster ca"),
				"the owner never runs a CLI step of a CA rotation")
		})
	}
}

// TestCARotationReplacementOf pins who replaces a pool's workers that a CA rotation waits for: CAPIBM under Automatic,
// and under Manual (also omitted) only the owner's spec.rollout.after, which replaces them when it lies at or after the
// cutoff (every Node created before the cutoff is older than it), now when it has passed and from then on when it lies
// ahead; a spec.rollout.after before the cutoff, or none, leaves them waiting for the owner.
func TestCARotationReplacementOf(t *testing.T) {
	cutoff := caIKSCutoff
	now := cutoff.Add(time.Hour)
	for _, tc := range []struct {
		name         string
		policy       infrav1.WorkerUpdatePolicy
		rolloutAfter time.Time
		want         caRotationReplacement
	}{
		{name: "Automatic, whatever rollout.after says", policy: infrav1.WorkerUpdatePolicyAutomatic, want: caReplacedByCAPIBM},
		{name: "Automatic with a rollout.after before the cutoff", policy: infrav1.WorkerUpdatePolicyAutomatic,
			rolloutAfter: cutoff.Add(-time.Hour), want: caReplacedByCAPIBM},
		{name: "Manual without rollout.after waits", policy: infrav1.WorkerUpdatePolicyManual, want: caWaitsForRollout},
		{name: "an omitted policy is Manual", want: caWaitsForRollout},
		{name: "a passed rollout.after before the cutoff waits", rolloutAfter: cutoff.Add(-time.Second), want: caWaitsForRollout},
		{name: "a rollout.after at the cutoff replaces them", rolloutAfter: cutoff, want: caReplacedByRollout},
		{name: "a passed rollout.after after the cutoff replaces them", rolloutAfter: now.Add(-time.Minute), want: caReplacedByRollout},
		{name: "a rollout.after just now has passed", rolloutAfter: now, want: caReplacedByRollout},
		{name: "a rollout.after ahead replaces them then", rolloutAfter: now.Add(time.Minute), want: caRolloutScheduled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(caRotationReplacementOf(tc.policy, tc.rolloutAfter, cutoff, now)).To(Equal(tc.want))
		})
	}
}

// TestCARotationRolloutFrom pins the rotation's rollout time, the earliest spec.rollout.after that replaces every worker
// of a Manual pool the rotation counts (H10): the cutoff, or the listing's time when CAPIBM listed the workers later,
// because the listing places a worker only before its own time; and the text the pool's and the control plane's
// messages give for it, which names the listing beside the cutoff only when the two differ.
func TestCARotationRolloutFrom(t *testing.T) {
	g := NewWithT(t)
	cutoff := caIKSCutoff
	g.Expect(caRotationRolloutFrom(cutoff, time.Time{})).To(Equal(cutoff), "no listing")
	g.Expect(caRotationRolloutFrom(cutoff, cutoff)).To(Equal(cutoff))
	g.Expect(caRotationRolloutFrom(cutoff, cutoff.Add(-5*time.Second))).To(Equal(cutoff), "a listing before the cutoff")
	g.Expect(caRotationRolloutFrom(cutoff, cutoff.Add(45*time.Minute))).To(Equal(cutoff.Add(45*time.Minute)), "a late listing")

	g.Expect(caRolloutFromText(cutoff, cutoff)).To(Equal("2026-11-26T00:51:41Z"))
	g.Expect(caRolloutFromText(cutoff, cutoff.Add(45*time.Minute))).To(Equal("2026-11-26T01:36:41Z (when CAPIBM listed the " +
		"cluster's workers for the rotation; the cutoff is 2026-11-26T00:51:41Z)"))

	// A rollout.after between the cutoff and a late listing does not replace the workers the listing counts.
	from := caRotationRolloutFrom(cutoff, cutoff.Add(45*time.Minute))
	now := cutoff.Add(2 * time.Hour)
	g.Expect(caRotationReplacementOf("", cutoff.Add(time.Minute), from, now)).To(Equal(caWaitsForRollout))
	g.Expect(caRotationReplacementOf("", from, from, now)).To(Equal(caReplacedByRollout))

	// A pool whose counted workers all have a Node older than the cutoff (workersByListing 0) is replaced by any
	// rollout.after at or after the cutoff, also after a late listing; a pool that did not report the count is asked for
	// the later time, which replaces every worker it may count.
	late := cutoff.Add(45 * time.Minute)
	g.Expect(caPoolRolloutFrom(cutoff, late, ptr.To[int32](0))).To(Equal(cutoff))
	g.Expect(caPoolRolloutFrom(cutoff, late, ptr.To[int32](1))).To(Equal(late))
	g.Expect(caPoolRolloutFrom(cutoff, late, nil)).To(Equal(late), "an older report without the count")
	g.Expect(caPoolRolloutFrom(cutoff, cutoff.Add(-5*time.Second), ptr.To[int32](2))).To(Equal(cutoff), "a listing before the cutoff")
}

// TestDecideCARotationRolloutTimePerPool: after a clusterctl move the control plane lists the cluster's workers only
// at ready_for_rotation, well after the cutoff. Each Manual pool is asked for the time its own counted workers need
// (caPoolRolloutFrom): the cutoff when the Nodes date them all, so that a spec.rollout.after set after the cutoff
// before the move, which already replaces them, counts as replacing (no WaitingForWorkerRollout, no request for a
// later time that would replace again the workers replaced since the cutoff); the listing's time only for a pool with
// a worker that the listing alone counts (one that never joined).
func TestDecideCARotationRolloutTimePerPool(t *testing.T) {
	load := func(step string) *kubernetesservice.Cluster {
		c := loadCluster(t, "roks-getCluster-ca-"+step+".json")
		return &c
	}
	rotateAfter := time.Date(2026, 11, 26, 0, 55, 0, 0, time.UTC)
	cutoff := time.Date(2026, 11, 26, 1, 45, 6, 0, time.UTC)
	now := time.Date(2026, 11, 26, 3, 0, 0, 0, time.UTC) // the listing's time: CAPIBM lists the workers at its first look
	beforeMove := cutoff.Add(15 * time.Minute)
	// decide returns the condition for the managed pools of IBM pools p1, p2 and p3, after the record without a start
	// (as after a move) took its listing.
	decide := func(t *testing.T, managed ...CARotationPool) metav1.Condition {
		t.Helper()
		g := NewWithT(t)
		listed, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Cluster: load("ready_for_rotation"), Now: now,
			Workers: CARotationClusterWorkers{Listed: true, IBM: loadWorkers(t, "roks-getWorkers-normal.json")}})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(listed.Record.Workers.ListTime.Time).To(Equal(now))
		g.Expect(listed.Record.ReplaceWorkersCreatedBefore.Time).To(Equal(cutoff))
		pools := CARotationPools{Listed: true, IBM: []kubernetesservice.WorkerPool{{ID: "p1", Name: "default", SizePerZone: 2},
			{ID: "p2", Name: "spare", SizePerZone: 1}, {ID: "p3", Name: "gpu", SizePerZone: 1}}, Managed: managed}
		action, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: listed.Record, Cluster: load("ready_for_rotation"),
			Pools: pools, Now: now})
		g.Expect(err).NotTo(HaveOccurred())
		return action.Condition
	}
	report := func(left int32, byListing *int32) infrav1.PoolCARotationStatus {
		return infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(cutoff), WorkersToReplace: ptr.To(left),
			WorkersByListing: byListing}
	}

	t.Run("a pool whose Nodes date every worker counts its rollout.after after the cutoff as replacing", func(t *testing.T) {
		g := NewWithT(t)
		c := decide(t, CARotationPool{Name: "dev-default", PoolID: "p1", RolloutAfter: beforeMove, Report: report(2, ptr.To[int32](0))})
		g.Expect(c.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason))
		g.Expect(c.Message).To(ContainSubstring("left: dev-default: 2 workers"))
		g.Expect(c.Message).NotTo(ContainSubstring("waiting for its spec.rollout.after"))
		g.Expect(c.Message).NotTo(ContainSubstring("set spec.rollout.after"))
	})

	t.Run("each waiting pool is asked for its own time", func(t *testing.T) {
		g := NewWithT(t)
		c := decide(t,
			CARotationPool{Name: "dev-default", PoolID: "p1", RolloutAfter: beforeMove, Report: report(2, ptr.To[int32](0))},
			CARotationPool{Name: "dev-spare", PoolID: "p2", RolloutAfter: beforeMove, Report: report(1, ptr.To[int32](1))},
			CARotationPool{Name: "dev-gpu", PoolID: "p3", Report: report(1, ptr.To[int32](0))})
		g.Expect(c.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason),
			"dev-default replaces its workers")
		g.Expect(c.Message).To(ContainSubstring("left: dev-default: 2 workers, dev-gpu: 1 worker, waiting for its spec.rollout.after " +
			"(Manual policy), dev-spare: 1 worker, waiting for its spec.rollout.after (Manual policy); CAPIBM replaces no worker of " +
			"a Manual pool on its own: set spec.rollout.after of dev-gpu to a time after 2026-11-26T01:45:06Z, and of dev-spare " +
			"to a time after 2026-11-26T03:00:00Z (when CAPIBM listed the cluster's workers for the rotation; the cutoff is " +
			"2026-11-26T01:45:06Z), which replaces the workers"))
	})

	t.Run("pools with the same time are named together", func(t *testing.T) {
		g := NewWithT(t)
		c := decide(t,
			CARotationPool{Name: "dev-default", PoolID: "p1", Report: report(2, ptr.To[int32](0))},
			CARotationPool{Name: "dev-gpu", PoolID: "p3", Report: report(1, ptr.To[int32](0))})
		g.Expect(c.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason))
		g.Expect(c.Message).To(ContainSubstring("set spec.rollout.after of dev-default, dev-gpu to a time after " +
			"2026-11-26T01:45:06Z, which replaces the workers"))
	})

	t.Run("a report without the count is asked for the listing's time, as before", func(t *testing.T) {
		g := NewWithT(t)
		c := decide(t, CARotationPool{Name: "dev-default", PoolID: "p1", RolloutAfter: beforeMove, Report: report(2, nil)})
		g.Expect(c.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForWorkerRolloutReason))
		g.Expect(c.Message).To(ContainSubstring("set spec.rollout.after of dev-default to a time after 2026-11-26T03:00:00Z " +
			"(when CAPIBM listed the cluster's workers for the rotation; the cutoff is 2026-11-26T01:45:06Z)"))
	})
}

// TestDecideCARotationROKS runs the decision over the ROKS 4.22 captures of the same night: the same rows, other dates.
func TestDecideCARotationROKS(t *testing.T) {
	g := NewWithT(t)
	load := func(step string) *kubernetesservice.Cluster {
		c := loadCluster(t, "roks-getCluster-ca-"+step+".json")
		return &c
	}
	rotateAfter := time.Date(2026, 11, 26, 0, 55, 0, 0, time.UTC)
	now := time.Date(2026, 11, 26, 3, 0, 0, 0, time.UTC)
	start, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Cluster: load("none"), Now: now})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(start.CreateCA).To(BeTrue(), "a ROKS cluster created before rotateAfter gets a new CA")

	ready, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: start.Record, Cluster: load("ready_for_rotation"), Now: now})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ready.NeedsWorkers).To(BeTrue(), "CAPIBM did not see the create step, so it lists the workers now")
	g.Expect(ready.NeedsPools).To(BeFalse(), "the workers are listed first")
	g.Expect(ready.Record.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue(), "no cutoff before the listing")
	workers := CARotationClusterWorkers{Listed: true, IBM: loadWorkers(t, "roks-getWorkers-normal.json")}

	pools := CARotationPools{Listed: true, IBM: []kubernetesservice.WorkerPool{{ID: "p1", Name: "default", SizePerZone: 2}},
		Managed: []CARotationPool{{Name: "dev-default", PoolID: "p1", Report: infrav1.PoolCARotationStatus{
			WorkersCreatedBefore: metav1.NewTime(time.Date(2026, 11, 26, 1, 45, 6, 0, time.UTC)), WorkersToReplace: ptr.To[int32](0)}}}}
	ready, err = DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: start.Record, Cluster: load("ready_for_rotation"),
		Pools: pools, Workers: workers, Now: now})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(ready.RotateCA).To(BeTrue(), "the cutoff is the end of ROKS's create step, 01:45:06Z")
	g.Expect(ready.Record.StartTime.Time).To(Equal(time.Date(2026, 11, 26, 0, 55, 26, 0, time.UTC)))
	g.Expect(ready.Record.Workers.Step).To(Equal(CARotationStatusReadyForRotation), "a listing CAPIBM took after the create step")
	g.Expect(ready.Record.Workers.IDs).NotTo(BeEmpty())

	done, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: ready.Record, Cluster: load("rotation_complete"), Now: now})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(done.Condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason))
	g.Expect(done.Completed).To(BeTrue())
}

// TestDecideCARotationOverTime walks one rotation through the IKS captures in order, feeding each decision's record into
// the next, as the controller does: exactly one createCA and one rotateCACert are sent, and the request is satisfied at
// the end.
func TestDecideCARotationOverTime(t *testing.T) {
	g := NewWithT(t)
	rotateAfter := caIKSStart.Add(-30 * time.Second)
	steps := []struct {
		capture string
		now     time.Time
		pools   CARotationPools
		reason  string
	}{
		{capture: "none", now: caIKSStart.Add(-time.Second), reason: "CreatingCertificateAuthority"},
		{capture: "none", now: caIKSStart, reason: "CreatingCertificateAuthority"},
		{capture: "create_in_progress", now: caIKSStart.Add(time.Minute), reason: "CreatingCertificateAuthority"},
		{capture: "create_in_progress-control_plane_updating", now: caIKSStart.Add(20 * time.Minute), reason: "CreatingCertificateAuthority"},
		{capture: "ready_for_rotation", now: caIKSCreateEnd.Add(3 * time.Minute), reason: "ReplacingWorkers",
			pools: caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](2)})},
		{capture: "ready_for_rotation", now: caIKSCreateEnd.Add(10 * time.Minute), reason: "ReplacingWorkers",
			pools: caPools(infrav1.PoolCARotationStatus{WorkersCreatedBefore: metav1.NewTime(caIKSCutoff), WorkersToReplace: ptr.To[int32](1)})},
		{capture: "ready_for_rotation", now: caIKSRotate.Add(-time.Second), reason: "RotatingCertificateAuthority", pools: caPools(caDone())},
		{capture: "ready_for_rotation", now: caIKSRotate, reason: "RotatingCertificateAuthority", pools: caPools(caDone())},
		{capture: "rotating", now: caIKSRotate.Add(time.Minute), reason: "RotatingCertificateAuthority"},
		{capture: "rotating-control_plane_updating", now: caIKSRotate.Add(20 * time.Minute), reason: "RotatingCertificateAuthority"},
		{capture: "rotation_complete", now: caIKSCompleted.Add(3 * time.Minute), reason: "RotationComplete"},
		{capture: "rotation_complete", now: caIKSCompleted.Add(time.Hour), reason: "RotationComplete"},
	}
	var record controlplanev1.CertificateAuthorityRotation
	var current *metav1.Condition
	creates, rotates, completions := 0, 0, 0
	for _, step := range steps {
		action, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: record, Cluster: caCapture(t, step.capture),
			Pools: step.pools, Workers: caWorkers(t), Current: current, Now: step.now})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(action.Condition.Reason).To(Equal(step.reason), "%s at %s", step.capture, step.now)
		if action.CreateCA {
			creates++
		}
		if action.RotateCA {
			rotates++
		}
		if action.Completed {
			completions++
		}
		record, current = action.Record, action.Condition.DeepCopy()
	}
	g.Expect(creates).To(Equal(1), "exactly one createCA")
	g.Expect(rotates).To(Equal(1), "exactly one rotateCACert")
	g.Expect(completions).To(Equal(1), "the completion is announced once")
	g.Expect(record.StartTime.Time).To(Equal(caIKSStart))
	g.Expect(record.CompletionTime.Time).To(Equal(caIKSCompleted))
	g.Expect(record.Workers.Step).To(Equal(CARotationStatusCreateInProgress), "the workers were listed at the first look at the create step")
	g.Expect(record.Workers.ListTime.Time).To(Equal(caIKSStart.Add(time.Minute)))
}

// TestDecideCARotationValidation checks that an invalid input sends nothing and names the field.
func TestDecideCARotationValidation(t *testing.T) {
	g := NewWithT(t)
	_, err := DecideCARotation(CARotationInput{Now: caNow})
	g.Expect(err).To(MatchError(ContainSubstring("CARotationInput.Cluster is nil")))
	_, err = DecideCARotation(CARotationInput{Cluster: caCapture(t, "none")})
	g.Expect(err).To(MatchError(ContainSubstring("CARotationInput.Now is not set")))
}

// The live answers the CA rotation tests replay: IBM's answer to the createCA of 2026-11-27T20:57:02Z, sent without
// X-Auth-Resource-Group for an existing cluster (kubernetesservice testdata/error-A0006-createCA-no-resource-group.json),
// and its answer to a createCA for a cluster IBM does not know (2026-11-26, testdata/error-G0004-createCA-unknown-cluster.json).
const (
	caA0006Description = "The specified cluster could not be found. If applicable, make sure that you target the correct " +
		"resource group or region."
	caG0004Description = "The specified cluster could not be found. If applicable, make sure that you target the correct " +
		"account and resource group."
)

// caA0006 returns IBM's live 404 A0006 answer to op, with the fixture's scrubbed incident ID.
func caA0006(op kubernetesservice.Operation) error {
	return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusNotFound, Code: "A0006", Description: caA0006Description,
		IncidentID: "00000000-0000-4000-8000-0000000000f8"}
}

// TestCARotationCallOutcome maps IBM's answers to the CA requests: success, the live Effc1 (with and without IBM pools no
// IBMCloudManagedMachinePool manages), 403 and 400 (RotationRefused, kept for an hour), IBM's busy answers and its 404
// (WaitingForIBM for the request's own hold), the refusals whose outcome the common handling picks (401, the IAM token
// service's refusal, 429, another 4xx: their answer reaches the condition all the same), and the answers that are no
// refusal (a 5xx, IBM's internal error, a lost answer: the decision's condition stays). Every refusal names IBM's
// status, code and description, never its incident ID, and never the decision's "does not show the step yet"; the
// condition is set exactly when caRequestRefused says the answer is a refusal; and every refusal of the rotate names the
// IBM pools no IBMCloudManagedMachinePool manages when the decision has any.
func TestCARotationCallOutcome(t *testing.T) {
	sent := caNow
	create := CARotationAction{Record: controlplanev1.CertificateAuthorityRotation{CreateRequestTime: metav1.NewTime(sent)}}
	rotate := CARotationAction{Record: controlplanev1.CertificateAuthorityRotation{RotateRequestTime: metav1.NewTime(sent)}}
	unmanaged := rotate
	unmanaged.Unmanaged = []string{"legacy (2 workers)"}
	effc1 := &kubernetesservice.APIError{Operation: kubernetesservice.OpRotateCACertificate, StatusCode: http.StatusBadRequest,
		Code: "Effc1", Description: "Before you can start this operation, update or reload the classic cluster's worker nodes, or " +
			"replace the VPC cluster worker nodes.", IncidentID: "incident-1"}
	apiErr := func(op kubernetesservice.Operation, status int, code string) error {
		return &kubernetesservice.APIError{Operation: op, StatusCode: status, Code: code, IncidentID: "incident-2"}
	}
	described := func(op kubernetesservice.Operation, status int, code, description string) error {
		return &kubernetesservice.APIError{Operation: op, StatusCode: status, Code: code, Description: description, IncidentID: "incident-3"}
	}
	const (
		createWhat = "IBM Cloud answered CAPIBM's request asking for a new CA of IBM cluster iksclusterid00000001 with "
		rotateWhat = "IBM Cloud answered CAPIBM's request asking to rotate IBM cluster iksclusterid00000001 to its new CA with "
		// The ends of the holds of a request sent at caNow.
		createAgain  = "2026-11-26T03:10:00Z"
		rotateAgain  = "2026-11-26T03:05:00Z"
		refusalAgain = "2026-11-26T04:00:00Z"
	)
	testCases := []struct {
		name          string
		op            kubernetesservice.Operation
		err           error
		action        CARotationAction
		wantAccepted  bool
		wantHandled   bool
		wantTerminal  bool
		wantReason    string
		wantMessage   []string
		wantNoMessage []string
		wantRecheck   time.Time
	}{
		{name: "createCA taken", op: kubernetesservice.OpCreateCA, action: create, wantAccepted: true, wantHandled: true},
		{name: "rotateCACert taken", op: kubernetesservice.OpRotateCACertificate, action: rotate, wantAccepted: true, wantHandled: true},
		{name: "Effc1 waits for IBM and quotes it", op: kubernetesservice.OpRotateCACertificate, err: effc1, action: rotate,
			wantHandled: true, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{"refused the rotate of cluster iksclusterid00000001 with HTTP 400 (IBM code Effc1): " +
				"\"Before you can start this operation", "CAPIBM asks again at " + rotateAgain}},
		{name: "Effc1 with unmanaged pools names them", op: kubernetesservice.OpRotateCACertificate, err: effc1, action: unmanaged,
			wantHandled: true, wantReason: "WaitingForUnmanagedWorkers", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{caUnmanagedNote + ": legacy (2 workers)"}},
		{name: "403 to createCA is RotationRefused for an hour", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusForbidden, "E0033"), action: create, wantHandled: true, wantTerminal: true,
			wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage: []string{"IBM Cloud refused asking for a new CA of IBM cluster iksclusterid00000001 with HTTP 403 (IBM code " +
				"E0033): the credentials of the CAPIBM controller identity need", "CAPIBM asks again at " + refusalAgain}},
		// IBM's 404 A0022 (the resource group of the request, observed on IBM Cloud 2026-11-29) names its own status and the
		// resource group, never a 403.
		{name: "404 A0022 to createCA is RotationRefused naming the resource group", op: kubernetesservice.OpCreateCA,
			err:    described(kubernetesservice.OpCreateCA, http.StatusNotFound, "A0022", "The specified resource group cannot be found."),
			action: create, wantHandled: true, wantTerminal: true, wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage: []string{"IBM Cloud refused asking for a new CA of IBM cluster iksclusterid00000001 with HTTP 404 (IBM code " +
				"A0022, \"The specified resource group cannot be found.\"): IBM does not find resource group rg-1, or the " +
				"credentials of the CAPIBM controller identity cannot see it; check spec.resourceGroup.id",
				"CAPIBM asks again at " + refusalAgain}},
		{name: "403 with a description quotes it after the code", op: kubernetesservice.OpCreateCA,
			err:    described(kubernetesservice.OpCreateCA, http.StatusForbidden, "E0033", "You are not authorized to complete this action."),
			action: create, wantHandled: true, wantTerminal: true, wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage: []string{"with HTTP 403 (IBM code E0033, \"You are not authorized to complete this action.\"): the " +
				"credentials of the CAPIBM controller identity need"}},
		{name: "400 to the rotate without Effc1 is RotationRefused", op: kubernetesservice.OpRotateCACertificate,
			err: apiErr(kubernetesservice.OpRotateCACertificate, http.StatusBadRequest, "E1234"), action: rotate, wantHandled: true,
			wantTerminal: true, wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage: []string{"IBM Cloud refused asking to rotate IBM cluster iksclusterid00000001 to its new CA with HTTP 400 " +
				"(IBM code E1234); CAPIBM asks again at " + refusalAgain + " or after a change of the spec"}},
		{name: "400 with a description quotes it instead of pointing at the log", op: kubernetesservice.OpCreateCA,
			err:    described(kubernetesservice.OpCreateCA, http.StatusBadRequest, "E1234", "The request body is not valid."),
			action: create, wantHandled: true, wantTerminal: true, wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage:   []string{"with HTTP 400 (IBM code E1234, \"The request body is not valid.\"); CAPIBM asks again at"},
			wantNoMessage: []string{"controller log"}},
		{name: "a request kubernetesservice refused to send names its reason, not an HTTP status", op: kubernetesservice.OpCreateCA,
			err:    fmt.Errorf("%w: %s: the resource group ID is empty", kubernetesservice.ErrInvalidRequest, kubernetesservice.OpCreateCA),
			action: create, wantHandled: true, wantTerminal: true, wantReason: "RotationRefused", wantRecheck: sent.Add(caRefusalRetry),
			wantMessage: []string{"CAPIBM did not send its request asking for a new CA of IBM cluster iksclusterid00000001: " +
				"kubernetesservice: invalid request, nothing was sent to IBM Cloud: CreateCA: the resource group ID is empty; CAPIBM " +
				"asks again at " + refusalAgain},
			wantNoMessage: []string{"HTTP"}},
		// IBM's busy answers (the codes observed on updateMaster, and any other 409): IBM took nothing, so they wait for
		// the request's own hold, never an hour.
		{name: "400 Ef9cc to createCA waits for the create grace", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusBadRequest, "Ef9cc"), action: create, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 400 (IBM code Ef9cc): the control plane is not in the deployed state, for example while " +
				"IBM refreshes it, so IBM took nothing; CAPIBM asks again at " + createAgain}},
		{name: "Ef9cc with IBM's live description quotes it", op: kubernetesservice.OpCreateCA,
			err: described(kubernetesservice.OpCreateCA, http.StatusBadRequest, "Ef9cc",
				"The cluster could not be updated. The master must be in the deployed state to perform and update."),
			action: create, wantHandled: true, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 400 (IBM code Ef9cc, \"The cluster could not be updated. The master must be in " +
				"the deployed state to perform and update.\"): the control plane is not in the deployed state"}},
		{name: "409 E27fd to createCA waits for the create grace", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusConflict, "E27fd"), action: create, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{"HTTP 409 (IBM code E27fd): a step of a CA rotation of the cluster is in progress"}},
		// IBM's answers that the rotation is in another step than the request needs (observed on IBM Cloud 2026-11-29, each
		// a 400 that changed nothing; a request sent again after a lost answer meets them): a wait, never RotationRefused.
		{name: "400 E4474 to a createCA sent again while IBM creates the CA waits for the create grace", op: kubernetesservice.OpCreateCA,
			err: described(kubernetesservice.OpCreateCA, http.StatusBadRequest, "E4474", "Still in phase 1. Please wait for current CA "+
				"Cert to complete before creating a new one."), action: create, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 400 (IBM code E4474, \"Still in phase 1. Please wait for current CA Cert to " +
				"complete before creating a new one.\"): a step of a CA rotation of the cluster is in progress, so IBM took " +
				"nothing; CAPIBM asks again at " + createAgain},
			wantNoMessage: []string{"refused"}},
		{name: "400 Ed6a3 to a rotateCACert sent again while IBM rotates waits for the rotate retry", op: kubernetesservice.OpRotateCACertificate,
			err: described(kubernetesservice.OpRotateCACertificate, http.StatusBadRequest, "Ed6a3", "A CA certificate rotation is "+
				"already in progress."), action: rotate, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{rotateWhat + "HTTP 400 (IBM code Ed6a3, \"A CA certificate rotation is already in progress.\"): " +
				"a step of a CA rotation of the cluster is in progress, so IBM took nothing; CAPIBM asks again at " + rotateAgain}},
		{name: "another 409 to the rotate waits for the rotate retry", op: kubernetesservice.OpRotateCACertificate,
			err: apiErr(kubernetesservice.OpRotateCACertificate, http.StatusConflict, ""), action: rotate, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{rotateWhat + "HTTP 409: another operation on the cluster is in progress, so IBM took nothing; CAPIBM " +
				"asks again at " + rotateAgain}},
		// IBM's 404 for a cluster this reconcile's GetCluster found: the live A0006 of 2026-11-27, and G0004.
		{name: "the live 404 A0006 to createCA reaches the condition and waits for the create grace", op: kubernetesservice.OpCreateCA,
			err: caA0006(kubernetesservice.OpCreateCA), action: create, wantHandled: true, wantReason: "WaitingForIBM",
			wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 404 (IBM code A0006, \"" + caA0006Description + "\"), although GetCluster found " +
				"the cluster in resource group rg-1 a moment before and the request targeted that resource group; IBM took nothing, " +
				"and CAPIBM asks again at " + createAgain + " (a cluster that is gone is reported by IBMClusterProvisioned)"}},
		{name: "a 404 G0004 to the rotate waits for the rotate retry", op: kubernetesservice.OpRotateCACertificate,
			err: described(kubernetesservice.OpRotateCACertificate, http.StatusNotFound, "G0004", caG0004Description), action: rotate,
			wantHandled: true, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{rotateWhat + "HTTP 404 (IBM code G0004, \"" + caG0004Description + "\"), although GetCluster",
				"CAPIBM asks again at " + rotateAgain}},
		{name: "a 404 without code or description still names the status", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusNotFound, ""), action: create, wantHandled: true,
			wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 404, although GetCluster found the cluster in resource group rg-1"}},
		// Refusals whose outcome the common handling picks (Handled false), but whose answer reaches the condition.
		{name: "a 401 reaches the condition and leaves the authenticator to the common handling", op: kubernetesservice.OpRotateCACertificate,
			err:    described(kubernetesservice.OpRotateCACertificate, http.StatusUnauthorized, "E0001", "The token is expired."),
			action: rotate, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{"IBM Cloud rejected the credentials of the CAPIBM controller identity with HTTP 401 while asking to " +
				"rotate IBM cluster iksclusterid00000001 to its new CA (IBM code E0001, \"The token is expired.\"); IBM took nothing; " +
				"CAPIBM rebuilds its authenticator and asks again at " + rotateAgain + "; check that the API key of the CAPIBM " +
				"controller identity is valid and not deleted"}},
		{name: "the IAM token service's refusal says the request was not sent", op: kubernetesservice.OpCreateCA,
			err:    &kubernetesservice.CredentialsRejectedError{Operation: kubernetesservice.OpCreateCA, IAMStatus: http.StatusBadRequest},
			action: create, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{"The IAM token service of IBM Cloud rejected the credentials of the CAPIBM controller identity with " +
				"HTTP 400 while asking for a new CA of IBM cluster iksclusterid00000001, so the request was not sent; CAPIBM rebuilds " +
				"its authenticator and asks again at " + createAgain},
			wantNoMessage: []string{"IBM took nothing"}},
		{name: "a 429 reaches the condition and leaves Retry-After to the common handling", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusTooManyRequests, ""), action: create, wantReason: "WaitingForIBM",
			wantRecheck: sent.Add(caCreateGrace),
			wantMessage: []string{createWhat + "HTTP 429: IBM limits the rate of requests, so IBM took nothing; CAPIBM asks again at " +
				createAgain + ", and not before IBM's Retry-After"}},
		{name: "another 4xx without a row reaches the condition", op: kubernetesservice.OpRotateCACertificate,
			err:    described(kubernetesservice.OpRotateCACertificate, http.StatusMethodNotAllowed, "", "Method Not Allowed"),
			action: rotate, wantReason: "WaitingForIBM", wantRecheck: sent.Add(caRotateRetry),
			wantMessage: []string{rotateWhat + "HTTP 405 (\"Method Not Allowed\"), an answer CAPIBM has no rule for; IBM took nothing, " +
				"and CAPIBM asks again at " + rotateAgain}},
		// No refusal: IBM may have taken the request, so the decision's condition (a request that may be in flight) stays.
		{name: "a 500 keeps the decision's condition", op: kubernetesservice.OpCreateCA,
			err: apiErr(kubernetesservice.OpCreateCA, http.StatusInternalServerError, ""), action: create},
		{name: "IBM's internal error E0004 keeps the decision's condition whatever its status", op: kubernetesservice.OpCreateCA,
			err: described(kubernetesservice.OpCreateCA, http.StatusBadRequest, "E0004", "An internal error occurred."), action: create},
		{name: "a lost answer keeps the decision's condition", op: kubernetesservice.OpCreateCA, err: errors.New("timeout"), action: create},
		{name: "an answer outside 4xx and 5xx keeps the decision's condition", op: kubernetesservice.OpRotateCACertificate,
			err: apiErr(kubernetesservice.OpRotateCACertificate, http.StatusPermanentRedirect, ""), action: rotate},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			result, err := CARotationCallOutcome(tc.op, tc.err, tc.action, "iksclusterid00000001", "the CAPIBM controller identity", "rg-1")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.Accepted).To(Equal(tc.wantAccepted), "Accepted")
			g.Expect(result.Handled).To(Equal(tc.wantHandled), "Handled")
			g.Expect(result.Terminal).To(Equal(tc.wantTerminal), "Terminal")
			g.Expect(result.Condition.Reason).To(Equal(tc.wantReason))
			g.Expect(result.RecheckAt).To(Equal(tc.wantRecheck))
			for _, part := range tc.wantMessage {
				g.Expect(result.Condition.Message).To(ContainSubstring(part))
			}
			for _, part := range tc.wantNoMessage {
				g.Expect(result.Condition.Message).NotTo(ContainSubstring(part))
			}
			g.Expect(result.Condition.Message).NotTo(ContainSubstring("incident"), "an incident ID changes with every answer")
			g.Expect(result.Condition.Message).NotTo(ContainSubstring("does not show"), "a refusal is no step IBM may show yet")
			// Exactly a refusal reaches the condition; an answer that is no refusal leaves the decision's in place.
			g.Expect(result.Condition.Type != "").To(Equal(caRequestRefused(tc.op, tc.err)), "the condition is set exactly for a refusal")
			if len(tc.action.Unmanaged) == 0 {
				g.Expect(result.Condition.Message).NotTo(ContainSubstring(caUnmanagedNote), "only a decision with unmanaged pools names them")
			}
			if result.Condition.Type != "" {
				g.Expect(result.Condition.Type).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition))
				g.Expect(result.Condition.Status).To(Equal(metav1.ConditionFalse))
			}
		})
	}

	// Every refusal of the rotate names the IBM pools no IBMCloudManagedMachinePool manages, once and at the end, as every
	// other message of row 6 does: the decision keeps the refusal until the next request and reads the note to tell that
	// the Warning was emitted (TestDecideCARotationWarnsOnceAboutUnmanagedPools). An answer that is no refusal sets no
	// condition, so the decision's, which names them, stays.
	t.Run("every refusal of the rotate names the unmanaged pools", func(t *testing.T) {
		op := kubernetesservice.OpRotateCACertificate
		note := unmanagedNote(unmanaged.Unmanaged)
		for _, answer := range []struct {
			name    string
			err     error
			refusal bool
		}{
			{name: "Effc1", err: effc1, refusal: true},
			{name: "409", err: apiErr(op, http.StatusConflict, ""), refusal: true},
			{name: "400 Ef9cc", err: apiErr(op, http.StatusBadRequest, "Ef9cc"), refusal: true},
			{name: "409 E27fd", err: apiErr(op, http.StatusConflict, "E27fd"), refusal: true},
			{name: "404 G0004", err: described(op, http.StatusNotFound, "G0004", caG0004Description), refusal: true},
			{name: "401", err: apiErr(op, http.StatusUnauthorized, ""), refusal: true},
			{name: "the IAM token service's refusal", err: &kubernetesservice.CredentialsRejectedError{Operation: op,
				IAMStatus: http.StatusBadRequest}, refusal: true},
			{name: "429", err: apiErr(op, http.StatusTooManyRequests, ""), refusal: true},
			{name: "405", err: apiErr(op, http.StatusMethodNotAllowed, ""), refusal: true},
			{name: "403", err: apiErr(op, http.StatusForbidden, "E0033"), refusal: true},
			{name: "400", err: described(op, http.StatusBadRequest, "E1234", "The request body is not valid."), refusal: true},
			{name: "a request kubernetesservice refused to send", err: fmt.Errorf("%w: %s: the resource group ID is empty",
				kubernetesservice.ErrInvalidRequest, op), refusal: true},
			{name: "500", err: apiErr(op, http.StatusInternalServerError, "")},
			{name: "400 E0004", err: apiErr(op, http.StatusBadRequest, "E0004")},
			{name: "a lost answer", err: context.DeadlineExceeded},
		} {
			t.Run(answer.name, func(t *testing.T) {
				g := NewWithT(t)
				result, err := CARotationCallOutcome(op, answer.err, unmanaged, "iksclusterid00000001", "the CAPIBM controller identity", "rg-1")
				g.Expect(err).NotTo(HaveOccurred())
				if !answer.refusal {
					g.Expect(result.Condition.Type).To(BeEmpty(), "the decision's condition, which names the pools, stays")
					return
				}
				g.Expect(result.Condition.Message).To(HaveSuffix(note))
				g.Expect(strings.Count(result.Condition.Message, caUnmanagedNote)).To(Equal(1))
			})
		}
	})

	t.Run("refuses an operation that is no CA request", func(t *testing.T) {
		g := NewWithT(t)
		_, err := CARotationCallOutcome(kubernetesservice.OpUpdateControlPlaneVersion, nil, rotate, "c", "id", "rg")
		g.Expect(err).To(MatchError(ContainSubstring("not UpdateControlPlaneVersion")))
	})
	t.Run("refuses a decision without the request time", func(t *testing.T) {
		g := NewWithT(t)
		_, err := CARotationCallOutcome(kubernetesservice.OpRotateCACertificate, nil, create, "c", "id", "rg")
		g.Expect(err).To(MatchError(ContainSubstring("needs the request time of RotateCACertificate")))
	})
}

// TestCAIBMReference pins how a CertificateAuthorityUpToDate message names IBM's code and description: both, either, or
// nothing; the description folded to one line, quoted (a quote in it escaped) and cut at caMaxIBMDescription characters
// (not bytes); never the incident ID.
func TestCAIBMReference(t *testing.T) {
	answer := func(code, description string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpCreateCA, StatusCode: http.StatusNotFound, Code: code,
			Description: description, IncidentID: "incident-4"}
	}
	long := strings.Repeat("é", caMaxIBMDescription+1)
	testCases := []struct {
		name string
		err  error
		want string
	}{
		{name: "code and description", err: caA0006(kubernetesservice.OpCreateCA),
			want: " (IBM code A0006, \"" + caA0006Description + "\")"},
		{name: "code only", err: answer("G0004", ""), want: " (IBM code G0004)"},
		{name: "description only", err: answer("", "Not Found"), want: " (\"Not Found\")"},
		{name: "neither", err: answer("", ""), want: ""},
		{name: "white space only is no description", err: answer("G0004", " \n\t "), want: " (IBM code G0004)"},
		{name: "the description is folded to one line", err: answer("E1234", "first line\n\tsecond   line "),
			want: " (IBM code E1234, \"first line second line\")"},
		{name: "a quote in the description is escaped", err: answer("E1234", `the "default" group`),
			want: ` (IBM code E1234, "the \"default\" group")`},
		{name: "a description at the limit is kept whole", err: answer("", long[:len(long)-len("é")]),
			want: " (\"" + strings.Repeat("é", caMaxIBMDescription) + "\")"},
		{name: "a longer description is cut at the limit in characters", err: answer("", long),
			want: " (\"" + strings.Repeat("é", caMaxIBMDescription) + "...\")"},
		{name: "an error that is no answer of IBM's", err: errors.New("timeout"), want: ""},
		{name: "a wrapped answer", err: fmt.Errorf("sending: %w", answer("G0004", "")), want: " (IBM code G0004)"},
		{name: "nil", want: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := caIBMReference(tc.err)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got).NotTo(ContainSubstring("incident"))
		})
	}
}

// TestCARequestRefused pins which answers to a CA request are refusals (IBM took nothing), by kubernetesservice's class
// as CARotationCallOutcome reads it: every class that names a refusal (whatever its status, for example IBM's busy
// codes), the two requests that were never sent, and any other 4xx of IBM's; not success, a 5xx, IBM's internal error
// E0004 whatever its status (Transient, so IBM may have taken the request), an answer outside 4xx without a row, or a
// lost answer.
func TestCARequestRefused(t *testing.T) {
	create, rotate := kubernetesservice.OpCreateCA, kubernetesservice.OpRotateCACertificate
	answer := func(op kubernetesservice.Operation, status int, code string) error {
		return &kubernetesservice.APIError{Operation: op, StatusCode: status, Code: code}
	}
	testCases := []struct {
		name string
		op   kubernetesservice.Operation
		err  error
		want bool
	}{
		{name: "success", op: create, want: false},
		{name: "400", op: create, err: answer(create, http.StatusBadRequest, ""), want: true},
		{name: "401", op: create, err: answer(create, http.StatusUnauthorized, ""), want: true},
		{name: "403", op: create, err: answer(create, http.StatusForbidden, "E0033"), want: true},
		{name: "404", op: create, err: answer(create, http.StatusNotFound, "A0006"), want: true},
		{name: "405, which no row classifies", op: create, err: answer(create, http.StatusMethodNotAllowed, ""), want: true},
		{name: "409", op: rotate, err: answer(rotate, http.StatusConflict, ""), want: true},
		{name: "422", op: create, err: answer(create, http.StatusUnprocessableEntity, ""), want: true},
		{name: "429", op: create, err: answer(create, http.StatusTooManyRequests, ""), want: true},
		{name: "499", op: create, err: answer(create, 499, ""), want: true},
		{name: "400 Effc1 to the rotate", op: rotate, err: answer(rotate, http.StatusBadRequest, "Effc1"), want: true},
		{name: "IBM's busy code Ef9cc whatever its status", op: create, err: answer(create, http.StatusServiceUnavailable, "Ef9cc"),
			want: true},
		{name: "a wrapped 404", op: create, err: fmt.Errorf("sending: %w", answer(create, http.StatusNotFound, "")), want: true},
		{name: "a request kubernetesservice refused to send", op: create,
			err: fmt.Errorf("%w: CreateCA: empty", kubernetesservice.ErrInvalidRequest), want: true},
		{name: "the IAM token service's refusal", op: create, err: &kubernetesservice.CredentialsRejectedError{Operation: create,
			IAMStatus: http.StatusBadRequest}, want: true},
		{name: "IBM's internal error E0004 with a 400", op: create, err: answer(create, http.StatusBadRequest, "E0004"), want: false},
		{name: "IBM's internal error E0004 with a 500", op: rotate, err: answer(rotate, http.StatusInternalServerError, "E0004"),
			want: false},
		{name: "500", op: create, err: answer(create, http.StatusInternalServerError, ""), want: false},
		{name: "503", op: create, err: answer(create, http.StatusServiceUnavailable, ""), want: false},
		{name: "308", op: create, err: answer(create, http.StatusPermanentRedirect, ""), want: false},
		{name: "a lost answer", op: create, err: context.DeadlineExceeded, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(caRequestRefused(tc.op, tc.err)).To(Equal(tc.want))
		})
	}
}

// TestDecideCARotationAfterARefusedRequest walks the reconciles after each refusal that is sent again at the end of the
// request's own hold, as the controller does: the decision sends the request (createCA in row 4, rotateCACert in row 6),
// CARotationCallOutcome makes IBM's refusal the condition, and every reconcile within the hold keeps that condition word
// for word and sends nothing, also while IBM reports a control plane it is refreshing in between (the state check comes
// after the holds), so the condition never falls back to "IBM does not show the step yet"; at the end of the hold the
// request goes out again as the next attempt. This is the case of the live 404 A0006 of 2026-11-27, whose condition
// kept the decision's text, retried every ten minutes.
func TestDecideCARotationAfterARefusedRequest(t *testing.T) {
	answers := []struct {
		name string
		err  func(op kubernetesservice.Operation) error
	}{
		{name: "the live 404 A0006", err: caA0006},
		{name: "a 409", err: func(op kubernetesservice.Operation) error {
			return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusConflict}
		}},
		{name: "a 401", err: func(op kubernetesservice.Operation) error {
			return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusUnauthorized, Description: "The token is expired."}
		}},
		{name: "a 429", err: func(op kubernetesservice.Operation) error {
			return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusTooManyRequests}
		}},
		{name: "a 405", err: func(op kubernetesservice.Operation) error {
			return &kubernetesservice.APIError{Operation: op, StatusCode: http.StatusMethodNotAllowed}
		}},
	}
	steps := []struct {
		name    string
		op      kubernetesservice.Operation
		hold    time.Duration
		capture string
		pools   CARotationPools
		// sent reports whether the decision sends the step's request.
		sent func(CARotationAction) bool
	}{
		{name: "createCA", op: kubernetesservice.OpCreateCA, hold: caCreateGrace, capture: "none",
			sent: func(a CARotationAction) bool { return a.CreateCA }},
		{name: "rotateCACert", op: kubernetesservice.OpRotateCACertificate, hold: caRotateRetry, capture: "ready_for_rotation",
			pools: caPools(caDone()), sent: func(a CARotationAction) bool { return a.RotateCA }},
	}
	for _, step := range steps {
		for _, answer := range answers {
			t.Run(step.name+" answered with "+answer.name, func(t *testing.T) {
				g := NewWithT(t)
				rotateAfter := caIKSStart.Add(-time.Minute)
				decide := func(record controlplanev1.CertificateAuthorityRotation, current *metav1.Condition, now time.Time,
					refreshing bool) CARotationAction {
					c := caCapture(t, step.capture)
					if refreshing {
						c.ControlPlaneState = "updating"
					}
					action, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: record, Cluster: c,
						Pools: step.pools, Workers: caWorkers(t), Current: current, Generation: 1, Now: now})
					g.Expect(err).NotTo(HaveOccurred())
					return action
				}
				first := decide(controlplanev1.CertificateAuthorityRotation{}, nil, caNow, false)
				g.Expect(step.sent(first)).To(BeTrue(), "the request goes out")
				result, err := CARotationCallOutcome(step.op, answer.err(step.op), first, "iksclusterid00000001",
					"the CAPIBM controller identity", "rg-1")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.Condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason))
				g.Expect(result.RecheckAt).To(Equal(caNow.Add(step.hold)))
				refusal := result.Condition
				refusal.ObservedGeneration = 1

				for _, after := range []time.Duration{time.Second, time.Minute, step.hold / 2, step.hold - time.Second} {
					for _, refreshing := range []bool{false, true} {
						held := decide(first.Record, &refusal, caNow.Add(after), refreshing)
						g.Expect(step.sent(held)).To(BeFalse(), "nothing is sent within the hold (%s, refreshing %t)", after, refreshing)
						g.Expect(held.Condition.Reason).To(Equal(refusal.Reason))
						g.Expect(held.Condition.Message).To(Equal(refusal.Message), "IBM's answer stays (%s, refreshing %t)", after, refreshing)
						g.Expect(held.RecheckAt).To(Equal(caNow.Add(step.hold)))
						g.Expect(held.Poll).To(Equal(IntervalSteadyState))
					}
				}

				again := decide(first.Record, &refusal, caNow.Add(step.hold), false)
				g.Expect(step.sent(again)).To(BeTrue(), "the request goes out again when its hold ends")
				g.Expect(again.Condition.Message).NotTo(Equal(refusal.Message))
				if step.op == kubernetesservice.OpCreateCA {
					g.Expect(again.Record.CreateAttempts).To(Equal(int32(2)))
					g.Expect(again.Condition.Message).To(ContainSubstring("(attempt 2)"))
				}
				g.Expect(again.Record.RequestedAfter.Time).To(Equal(rotateAfter))

				// At the end of the hold, a control plane IBM refreshes holds the next request, and the condition says
				// so.
				waiting := decide(first.Record, &refusal, caNow.Add(step.hold), true)
				g.Expect(step.sent(waiting)).To(BeFalse())
				g.Expect(waiting.Condition.Message).To(ContainSubstring("IBM reports masterState updating"))
			})
		}
	}
}

// TestDecideCARotationWarnsOnceAboutUnmanagedPools walks the reconciles after IBM's answer to a rotate on a cluster with
// an IBM pool no IBMCloudManagedMachinePool manages, as the controller does: the decision that sends the rotate warns
// (WarnUnmanaged), CARotationCallOutcome makes a refusal the condition, and no decision within the hold that follows
// warns again, because the condition the decision keeps names the pools, as every message of row 6 does ("the caller
// warns once"). Without the pools in a refusal's message, every reconcile of the hold (five minutes, or the hour of a
// RotationRefused) emitted the EventCARotationUnmanagedWorkers Warning again.
func TestDecideCARotationWarnsOnceAboutUnmanagedPools(t *testing.T) {
	op := kubernetesservice.OpRotateCACertificate
	pools := caPools(caDone())
	pools.IBM = append(pools.IBM, kubernetesservice.WorkerPool{ID: "pool-legacy", Name: "legacy", SizePerZone: 1,
		Zones: []kubernetesservice.WorkerPoolZone{{ID: "eu-de-1", WorkerCount: 1}}})
	answer := func(status int, code, description string) error {
		return &kubernetesservice.APIError{Operation: op, StatusCode: status, Code: code, Description: description, IncidentID: "incident-5"}
	}
	answers := []struct {
		name string
		err  error
		// hold is how long the decision keeps the condition the answer left.
		hold time.Duration
	}{
		{name: "Effc1", err: answer(http.StatusBadRequest, "Effc1", "Before you can start this operation, replace the VPC cluster "+
			"worker nodes."), hold: caRotateRetry},
		{name: "a 409", err: answer(http.StatusConflict, "", ""), hold: caRotateRetry},
		{name: "a 404 G0004", err: answer(http.StatusNotFound, "G0004", caG0004Description), hold: caRotateRetry},
		{name: "a 401", err: answer(http.StatusUnauthorized, "", "The token is expired."), hold: caRotateRetry},
		{name: "a 429", err: answer(http.StatusTooManyRequests, "", ""), hold: caRotateRetry},
		{name: "a 405", err: answer(http.StatusMethodNotAllowed, "", "Method Not Allowed"), hold: caRotateRetry},
		{name: "a 403", err: answer(http.StatusForbidden, "E0033", ""), hold: caRefusalRetry},
		{name: "a 400", err: answer(http.StatusBadRequest, "E1234", "The request body is not valid."), hold: caRefusalRetry},
		{name: "a 500, which is no refusal", err: answer(http.StatusInternalServerError, "", ""), hold: caRotateRetry},
	}
	for _, tc := range answers {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			rotateAfter := caIKSStart.Add(-time.Minute)
			decide := func(record controlplanev1.CertificateAuthorityRotation, current *metav1.Condition, now time.Time) CARotationAction {
				action, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: record,
					Cluster: caCapture(t, "ready_for_rotation"), Pools: pools, Workers: caWorkers(t), Current: current, Generation: 1,
					Now: now})
				g.Expect(err).NotTo(HaveOccurred())
				return action
			}
			first := decide(controlplanev1.CertificateAuthorityRotation{}, nil, caNow)
			g.Expect(first.RotateCA).To(BeTrue(), "unmanaged pools do not stop the rotate")
			g.Expect(first.WarnUnmanaged).To(BeTrue(), "the decision that first names the pools warns")
			result, err := CARotationCallOutcome(op, tc.err, first, "iksclusterid00000001", "the CAPIBM controller identity", "rg-1")
			g.Expect(err).NotTo(HaveOccurred())
			// The condition the reconcile leaves: IBM's refusal, or the decision's, which sendCARequest wrote before the call.
			current := result.Condition
			if current.Type == "" {
				current = first.Condition
			}
			current.ObservedGeneration = 1
			for _, after := range []time.Duration{time.Second, time.Minute, tc.hold / 2, tc.hold - time.Second} {
				held := decide(first.Record, &current, caNow.Add(after))
				g.Expect(held.RotateCA).To(BeFalse(), "nothing is sent within the hold (%s)", after)
				g.Expect(held.WarnUnmanaged).To(BeFalse(), "the Warning is not emitted again (%s)", after)
				g.Expect(held.Condition.Message).To(ContainSubstring(caUnmanagedNote+": legacy (1 worker)"), "%s", after)
				current = held.Condition
				current.ObservedGeneration = 1
			}
		})
	}
}

// TestCARotationNextStep pins what finishes a rotation IBM waits on in ready_for_rotation: CAPIBM while rotateAfter asks
// for this rotation, at rotateAfter when it lies ahead, and setting the field to the rotation's start otherwise (no
// field, or a request that was satisfied before the rotation began); never a CLI step.
func TestCARotationNextStep(t *testing.T) {
	g := NewWithT(t)
	c := caCapture(t, "ready_for_rotation")
	none := controlplanev1.CertificateAuthorityRotation{}
	hint := "set spec.certificateAuthority.rotateAfter to 2026-11-26T00:18:14Z, when its create step began, to let CAPIBM " +
		"finish it: " + caWorkersReplacedBy + ", and CAPIBM rotates to the new CA"
	g.Expect(caRotationNextStep(c, caNow.Add(-time.Hour), none, caNow)).To(HavePrefix(caWorkersReplacedBy + ", and then CAPIBM rotates"))
	g.Expect(caRotationNextStep(c, caNow.Add(time.Hour), none, caNow)).To(ContainSubstring("once spec.certificateAuthority.rotateAfter " +
		"(2026-11-26T04:00:00Z) has passed"))
	g.Expect(caRotationNextStep(c, time.Time{}, none, caNow)).To(Equal(hint))
	g.Expect(caRotationNextStep(c, caIKSCreated.Add(-time.Hour), none, caNow)).To(Equal(hint),
		"a request the cluster's creation satisfied does not ask for this rotation")
	g.Expect(caRotationNextStep(c, caHistoryStart.Add(-time.Minute), caHistory(caHistoryStart.Add(-time.Minute)), caNow)).To(Equal(hint),
		"a request the completed rotation on record satisfied does not ask for this rotation")
	inFlight := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart),
		StartTime: metav1.NewTime(caIKSStart), Step: CARotationStatusReadyForRotation}
	g.Expect(caRotationNextStep(c, caIKSCreated.Add(-time.Hour), inFlight, caNow)).To(HavePrefix(caWorkersReplacedBy),
		"a rotation CAPIBM drives stays CAPIBM's")
	c.CARotationTriggerDate = "not a date"
	g.Expect(caRotationNextStep(c, time.Time{}, none, caNow)).To(HavePrefix("set spec.certificateAuthority.rotateAfter to not a "+
		"date, when its create step began"), "a date CAPIBM cannot read is quoted as IBM sent it")
	for _, at := range []time.Time{{}, caNow.Add(-time.Hour), caNow.Add(time.Hour)} {
		g.Expect(strings.Contains(caRotationNextStep(c, at, none, caNow), "ibmcloud")).To(BeFalse())
	}
}

// TestDecideCARotationAfterItsOwnCreateCA walks the reconciles that follow CAPIBM's createCA for a second rotation while
// IBM still reports rotation_complete of the first one (a stale read, a refusal, a lost answer). The request lies
// between the first rotation's create and rotate, the case a rotation started outside CAPIBM before rotateAfter leads
// to: IBM's rotate date of the first rotation is after the request, but its create began before. The record keeps the
// first rotation's start until IBM shows the new create step, so the request is never taken for satisfied: a refusal
// stays visible for an hour, a lost answer is sent again after caCreateGrace, and nothing reports RotationComplete.
func TestDecideCARotationAfterItsOwnCreateCA(t *testing.T) {
	g := NewWithT(t)
	rotateAfter := caIKSStart.Add(10 * time.Minute)
	complete := caCapture(t, "rotation_complete")
	last := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(rotateAfter), StartTime: metav1.NewTime(caIKSStart),
		ReplaceWorkersCreatedBefore: metav1.NewTime(caIKSCutoff), RotateRequestTime: metav1.NewTime(caIKSRotate),
		CompletionTime: metav1.NewTime(caIKSCompleted), Step: CARotationStatusComplete}
	first, err := DecideCARotation(CARotationInput{RotateAfter: rotateAfter, Record: last, Cluster: complete, Generation: 1, Now: caNow})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(first.CreateCA).To(BeTrue())
	g.Expect(first.Record.StartTime.Time).To(Equal(caIKSStart), "the first rotation's start stays on record")
	sent, creating := first.Record, first.Condition

	testCases := []struct {
		name         string
		rotateAfter  time.Time
		now          time.Time
		current      *metav1.Condition
		wantReason   string
		wantCreate   bool
		wantRecheck  time.Time
		wantAttempts int32
	}{
		{name: "a stale rotation_complete right after the request waits for the create step", rotateAfter: rotateAfter,
			now: caNow.Add(time.Second), current: &creating, wantReason: "CreatingCertificateAuthority",
			wantRecheck: caNow.Add(caCreateGrace), wantAttempts: 1},
		{name: "IBM's refusal of the request stays visible for an hour", rotateAfter: rotateAfter, now: caNow.Add(10 * time.Minute),
			current: caRefused(), wantReason: "RotationRefused", wantRecheck: caNow.Add(caRefusalRetry), wantAttempts: 1},
		{name: "a lost answer IBM never acted on is sent again after the grace", rotateAfter: rotateAfter,
			now: caNow.Add(caCreateGrace + time.Minute), current: &creating, wantReason: "CreatingCertificateAuthority", wantCreate: true,
			wantAttempts: 2},
		{name: "a refused request is sent again after an hour", rotateAfter: rotateAfter, now: caNow.Add(caRefusalRetry),
			current: caRefused(), wantReason: "CreatingCertificateAuthority", wantCreate: true, wantAttempts: 2},
		{name: "a rotateAfter lowered below the first rotation's start is satisfied by it", rotateAfter: caIKSStart.Add(-time.Minute),
			now: caNow.Add(time.Minute), current: &creating, wantReason: "RotationComplete"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			action, err := DecideCARotation(CARotationInput{RotateAfter: tc.rotateAfter, Record: sent, Cluster: complete,
				Current: tc.current, Generation: 1, Now: tc.now})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(action.Condition.Reason).To(Equal(tc.wantReason), action.Condition.Message)
			g.Expect(action.CreateCA).To(Equal(tc.wantCreate))
			g.Expect(action.RecheckAt).To(Equal(tc.wantRecheck))
			g.Expect(action.Completed).To(BeFalse(), "IBM completed nothing new")
			if tc.wantAttempts > 0 {
				g.Expect(action.Record.CreateAttempts).To(Equal(tc.wantAttempts))
			}
			g.Expect(action.Condition.Message).NotTo(ContainSubstring("has no record of when its create step began"))
		})
	}
}

// caScope returns a control plane scope for the CA step's scope tests: a bound, initialized control plane whose
// rotateAfter has passed with record and the condition current, the IBM client kube, and the clock at caNow. The
// management client is a fake one; listFails, when set, fails every List.
//
// Parameters:
//   - t is the test.
//   - kube is the IBM client.
//   - record is status.certificateAuthority.rotation.
//   - current is the CertificateAuthorityUpToDate condition; nil for none.
//   - listFails, when set, is the error every List of the management client returns.
func caScope(t *testing.T, kube kubernetesservice.KubernetesService, record controlplanev1.CertificateAuthorityRotation,
	current *metav1.Condition, listFails error) (*ControlPlaneScope, *cpScopeBuilder) {
	t.Helper()
	builder := &cpScopeBuilder{kubernetes: kube}
	params := newCPScopeParams(builder)
	params.Clock = clocktesting.NewFakePassiveClock(caNow)
	// The management client knows the IBMCloudManagedMachinePools (tokenScheme), which the step lists.
	funcs := interceptor.Funcs{}
	if listFails != nil {
		funcs.List = func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return listFails
		}
	}
	params.Client = fake.NewClientBuilder().WithScheme(tokenScheme(t)).WithInterceptorFuncs(funcs).Build()
	cp := &controlplanev1.IBMCloudManagedControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "ns", Generation: 1}}
	cp.Spec.CertificateAuthority.RotateAfter = metav1.NewTime(caIKSStart.Add(-time.Minute))
	cp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)
	cp.Status.CertificateAuthority.Rotation = record
	if current != nil {
		cp.Status.Conditions = []metav1.Condition{*current}
	}
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "ns"}}
	scope, err := NewControlPlaneScope(params, cluster, cp, cpNoPersist)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	scope.InfraCluster = &infrav1.IBMCloudManagedCluster{Spec: infrav1.IBMCloudManagedClusterSpec{Region: "eu-de",
		ResourceGroup: infrav1.ResourceGroupReference{ID: "rg-1"}}}
	return scope, builder
}

// TestReconcileCARotationAfterTheOtherSteps checks when the CA step runs in a reconcile: not after a 429 of the access
// steps or of the control plane version step (IBM's Retry-After holds every call of the identity), and not after a
// control plane version step that ended in an error (it fails only while it fetches what a control plane update request
// needs, and a requested control plane update goes first, D-dca-9); otherwise it runs, here up to its createCA. A step
// that does not run makes no call (gomock fails the test on one), writes no condition and reports no outcome.
func TestReconcileCARotationAfterTheOtherSteps(t *testing.T) {
	testCases := []struct {
		name         string
		flow         Outcome
		controlPlane Outcome
		wantRun      bool
	}{
		{name: "a 429 of the access steps holds every call", flow: RateLimited(time.Minute), controlPlane: Done()},
		{name: "a 429 of the control plane version step holds every call", flow: Done(), controlPlane: RateLimited(3 * time.Minute)},
		{name: "a control plane version step that failed before it could request the update holds the rotation", flow: Done(),
			controlPlane: Transient(errors.New("ListWorkers: 500"))},
		{name: "a control plane version step that did not run lets the CA step run", flow: Done(), controlPlane: Outcome{}, wantRun: true},
		{name: "a steady control plane version step lets the CA step run", flow: Done(), controlPlane: Done(), wantRun: true},
		{name: "a refused control plane update holds nothing", flow: Done(), controlPlane: Terminal("PermissionDenied", "refused"), wantRun: true},
		{name: "a control plane version step at its terminal recheck lets the CA step run", flow: Done(),
			controlPlane: NotDone(IntervalTerminalRecheck, "PermissionDenied"), wantRun: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			if tc.wantRun {
				kube.EXPECT().CreateCA(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil)
			}
			scope, _ := caScope(t, kube, controlplanev1.CertificateAuthorityRotation{}, nil, nil)
			scope.controlPlaneStep = controlPlaneVersionStep{outcome: tc.controlPlane}

			scope.reconcileCARotation(context.Background(), caCapture(t, "none"), tc.flow)

			if !tc.wantRun {
				g.Expect(scope.CARotationOutcome()).To(Equal(Outcome{}))
				g.Expect(scope.ControlPlane.Status.Conditions).To(BeEmpty())
				g.Expect(scope.ControlPlane.Status.CertificateAuthority.Rotation).To(Equal(controlplanev1.CertificateAuthorityRotation{}))
				return
			}
			g.Expect(scope.CARotationOutcome().Kind).To(Equal(OutcomeNotDone))
			g.Expect(scope.ControlPlane.Status.CertificateAuthority.Rotation.CreateAttempts).To(Equal(int32(1)))
		})
	}
}

// TestCARotationPoolsFailures covers a failed listing of the pools while IBM waits in ready_for_rotation: the record
// (with the cutoff the pools read and the step) is written whatever failed; ReplacingWorkers replaces a condition of the
// create step, and names a definitive answer of IBM's (403 with the roles, 404); a passing failure keeps a condition of
// the same ready_for_rotation step; the outcome follows the failure's class; nothing is sent to IBM (gomock fails the
// test on a rotate).
func TestCARotationPoolsFailures(t *testing.T) {
	creating := caCondition(metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason,
		"IBM is creating a new CA for cluster iksclusterid00000001 since 2026-11-26T00:18:14Z")
	waiting := caCondition(metav1.ConditionFalse,
		controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForUnmanagedWorkersReason, "IBM refused the rotate (Effc1)")
	// The workers were listed during the create step, so only the pools are listed here.
	inCreate := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
		StartTime: metav1.NewTime(caIKSStart), Step: CARotationStatusCreateInProgress,
		Workers: controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caIKSStart.Add(time.Second)),
			Step: CARotationStatusCreateInProgress, IDs: []string{"w1"}}}
	inReady := inCreate
	inReady.Step, inReady.ReplaceWorkersCreatedBefore = CARotationStatusReadyForRotation, metav1.NewTime(caIKSCutoff)
	apiErr := func(status int, code string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkerPools, StatusCode: status, Code: code,
			IncidentID: "incident-9"}
	}
	testCases := []struct {
		name           string
		record         controlplanev1.CertificateAuthorityRotation
		current        metav1.Condition
		listFails      error
		noInfra        bool
		ibmErr         error
		wantKind       OutcomeKind
		wantRetry      time.Duration
		wantReason     string
		wantMessage    []string
		wantInvalidate bool
	}{
		{name: "a 403 names the roles the identity needs", record: inCreate, current: creating, ibmErr: apiErr(http.StatusForbidden, "E0033"),
			wantKind: OutcomeNotDone, wantReason: "ReplacingWorkers",
			wantMessage: []string{"rotates to it once every worker IBM created before 2026-11-26T00:51:41Z, also one that never joined as a Node, is replaced", "; CAPIBM cannot " +
				"count the workers left: IBM Cloud refused listing the worker pools of IBM cluster iksclusterid00000001 for the CA " +
				"rotation with HTTP 403 (IBM code E0033): the credentials of the CAPIBM controller identity need", "on resource group rg-1"}},
		{name: "a 404 names IBM's code", record: inReady, current: waiting, ibmErr: apiErr(http.StatusNotFound, "G0004"),
			wantKind: OutcomeNotDone, wantReason: "ReplacingWorkers",
			wantMessage: []string{"with HTTP 404 (IBM code G0004); the controller log has IBM's description"}},
		{name: "a 500 replaces a condition of the create step and goes to the backoff", record: inCreate, current: creating,
			ibmErr: apiErr(http.StatusInternalServerError, ""), wantKind: OutcomeTransient, wantReason: "ReplacingWorkers"},
		{name: "a 500 keeps a condition of the same step", record: inReady, current: waiting,
			ibmErr: apiErr(http.StatusInternalServerError, ""), wantKind: OutcomeTransient, wantReason: "WaitingForUnmanagedWorkers"},
		{name: "a 401 rebuilds the identity's authenticator", record: inCreate, current: creating,
			ibmErr: apiErr(http.StatusUnauthorized, ""), wantKind: OutcomeNotDone, wantReason: "ReplacingWorkers", wantInvalidate: true},
		{name: "a 429 waits for IBM's Retry-After", record: inReady, current: waiting,
			ibmErr: &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkerPools, StatusCode: http.StatusTooManyRequests,
				RetryAfter: 3 * time.Minute}, wantKind: OutcomeRateLimited, wantRetry: 3 * time.Minute, wantReason: "WaitingForUnmanagedWorkers"},
		{name: "a failed IBMCloudManagedMachinePool list goes to the backoff", record: inCreate, current: creating,
			listFails: errors.New("cache not synced"), wantKind: OutcomeTransient, wantReason: "ReplacingWorkers"},
		{name: "an IBM client that cannot be built goes to the backoff", record: inCreate, current: creating, noInfra: true,
			wantKind: OutcomeTransient, wantReason: "ReplacingWorkers"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			if tc.ibmErr != nil {
				kube.EXPECT().ListWorkerPools(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil, tc.ibmErr)
			}
			current := tc.current
			scope, builder := caScope(t, kube, tc.record, &current, tc.listFails)
			if tc.noInfra {
				scope.InfraCluster = nil
			}

			scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())

			outcome := scope.CARotationOutcome()
			g.Expect(outcome.Kind).To(Equal(tc.wantKind), "%+v", outcome)
			if tc.wantKind == OutcomeNotDone {
				g.Expect(outcome.Interval).To(Equal(IntervalSteadyState))
			}
			if tc.wantRetry > 0 {
				g.Expect(outcome.RetryAfter).To(Equal(tc.wantRetry))
			}
			record := scope.ControlPlane.Status.CertificateAuthority.Rotation
			g.Expect(record.Step).To(Equal(CARotationStatusReadyForRotation), "the pools read the step")
			g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the pools read the cutoff")
			g.Expect(record.RotateRequestTime.IsZero()).To(BeTrue(), "no rotate")
			condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
			g.Expect(condition).NotTo(BeNil())
			g.Expect(condition.Reason).To(Equal(tc.wantReason))
			for _, part := range tc.wantMessage {
				g.Expect(condition.Message).To(ContainSubstring(part))
			}
			g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
			if tc.wantInvalidate {
				g.Expect(builder.invalidated).To(Equal([]credentials.IdentityKey{credentials.ControllerKey()}))
			} else {
				g.Expect(builder.invalidated).To(BeEmpty())
			}
		})
	}
}

// TestCARotationWorkersListing walks the scope through the listing of the cluster's workers that a rotation CAPIBM
// drives records once (H10): IBM reports no creation date for a worker, so the listing at the first look at the create
// step tells the pools which workers IBM had created by the cutoff. The listing is recorded with its step and without
// the workers IBM lists deleted, and not taken again; a failed listing writes the step and the start without it
// (CreatingCertificateAuthority), names a definitive answer of IBM, and is taken again at the next poll.
func TestCARotationWorkersListing(t *testing.T) {
	inCreate := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute)),
		CreateRequestTime: metav1.NewTime(caIKSStart), CreateAttempts: 1}
	listingErr := func(status int, code string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers, StatusCode: status, Code: code,
			IncidentID: "incident-9"}
	}
	t.Run("the first look at the create step records the listing", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(caWorkers(t).IBM, nil)
		scope, _ := caScope(t, kube, inCreate, nil, nil)

		scope.reconcileCARotation(context.Background(), caCapture(t, "create_in_progress"), Done())

		g.Expect(scope.CARotationOutcome().Kind).To(Equal(OutcomeNotDone))
		record := scope.ControlPlane.Status.CertificateAuthority.Rotation
		g.Expect(record.StartTime.Time).To(Equal(caIKSStart))
		g.Expect(record.Workers.Step).To(Equal(CARotationStatusCreateInProgress))
		g.Expect(record.Workers.ListTime.Time).To(Equal(caNow))
		g.Expect(record.Workers.IDs).To(Equal([]string{"kube-iksclusterid00000001-exampletest-example-0000015f"}),
			"the worker IBM lists deleted is not recorded")

		// The next reconcile keeps the listing and makes no call (gomock fails the test on one).
		scope.reconcileCARotation(context.Background(), caCapture(t, "create_in_progress"), Done())
		g.Expect(scope.ControlPlane.Status.CertificateAuthority.Rotation.Workers).To(Equal(record.Workers))
	})
	testCases := []struct {
		name        string
		err         error
		wantKind    OutcomeKind
		wantMessage string
		// wantRoles expects the message to name the resource group the roles are needed on.
		wantRoles bool
	}{
		{name: "a 403 names the roles the identity needs", err: listingErr(http.StatusForbidden, "E0033"), wantKind: OutcomeNotDone,
			wantMessage: "; CAPIBM cannot list the cluster's workers for the rotation: IBM Cloud refused listing the workers of IBM " +
				"cluster iksclusterid00000001 for the CA rotation with HTTP 403 (IBM code E0033): the credentials of the CAPIBM " +
				"controller identity need", wantRoles: true},
		{name: "a 500 goes to the backoff", err: listingErr(http.StatusInternalServerError, ""), wantKind: OutcomeTransient},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil, tc.err)
			scope, _ := caScope(t, kube, inCreate, nil, nil)

			scope.reconcileCARotation(context.Background(), caCapture(t, "create_in_progress"), Done())

			g.Expect(scope.CARotationOutcome().Kind).To(Equal(tc.wantKind))
			record := scope.ControlPlane.Status.CertificateAuthority.Rotation
			g.Expect(record.StartTime.Time).To(Equal(caIKSStart), "the step is on record without the listing")
			g.Expect(record.Step).To(Equal(CARotationStatusCreateInProgress))
			g.Expect(record.Workers.ListTime.IsZero()).To(BeTrue(), "nothing is listed, so the next poll lists again")
			condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
			g.Expect(condition).NotTo(BeNil())
			g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason))
			g.Expect(condition.Message).To(ContainSubstring(tc.wantMessage))
			if tc.wantRoles {
				g.Expect(condition.Message).To(ContainSubstring("on resource group rg-1"))
			}
			g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
		})
	}
}

// caManagedPool creates, in the scope's management client, the IBMCloudManagedMachinePool dev-default of the Cluster:
// it manages IBM's pool "pool-default" (caPools), keeps the Automatic policy, and reports report for the CA rotation
// (status.caRotation; the zero value while it has not counted for any cutoff).
//
// Parameters:
//   - t is the test.
//   - scope is the control plane scope (caScope).
//   - report is the pool's status.caRotation.
func caManagedPool(t *testing.T, scope *ControlPlaneScope, report infrav1.PoolCARotationStatus) *infrav1.IBMCloudManagedMachinePool {
	t.Helper()
	pool := &infrav1.IBMCloudManagedMachinePool{ObjectMeta: metav1.ObjectMeta{Name: "dev-default", Namespace: "ns",
		Labels: map[string]string{clusterv1.ClusterNameLabel: "dev"}}}
	pool.Spec.WorkerUpdates.Policy = infrav1.WorkerUpdatePolicyAutomatic
	pool.Status.PoolID, pool.Status.CARotation = "pool-default", report
	NewWithT(t).Expect(scope.params.Client.Create(context.Background(), pool)).To(Succeed())
	return pool
}

// TestCARotationLateWorkersListing walks the scope through a rotation whose create step CAPIBM did not see (it was not
// running, or the status was lost in a clusterctl move), so that the record holds no listing when IBM already waits for
// the workers (H10, D-r3ca-2 row 6). The reconcile lists the cluster's workers first and records the listing with step
// ready_for_rotation together with the cutoff, then lists the pools; a pool that has not counted for that cutoff yet
// holds the rotate, and once it reports none left, the next reconcile sends the rotate. A listing that fails lists no
// pool, writes the step and the start without the cutoff, so that no pool counts for the cutoff without the listing (the
// workers that never joined, which IBM's rotate counts, would be missing from that count), names a definitive answer of
// IBM, and is taken again at the next poll.
func TestCARotationLateWorkersListing(t *testing.T) {
	missed := controlplanev1.CertificateAuthorityRotation{RequestedAfter: metav1.NewTime(caIKSStart.Add(-time.Minute))}
	t.Run("the listing goes on record with the cutoff, and the rotate waits for the pools to count with it", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		gomock.InOrder(
			kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(caWorkers(t).IBM, nil),
			kube.EXPECT().ListWorkerPools(gomock.Any(), "iksclusterid00000001", "rg-1").Return(caPools(caDone()).IBM, nil),
			kube.EXPECT().ListWorkerPools(gomock.Any(), "iksclusterid00000001", "rg-1").Return(caPools(caDone()).IBM, nil),
			kube.EXPECT().RotateCACertificate(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil),
		)
		scope, _ := caScope(t, kube, missed, nil, nil)
		pool := caManagedPool(t, scope, infrav1.PoolCARotationStatus{})

		scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())

		g.Expect(scope.CARotationOutcome().Kind).To(Equal(OutcomeNotDone))
		record := scope.ControlPlane.Status.CertificateAuthority.Rotation
		g.Expect(record.Step).To(Equal(CARotationStatusReadyForRotation))
		g.Expect(record.StartTime.Time).To(Equal(caIKSStart))
		g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff), "the cutoff goes on record with the listing")
		g.Expect(record.Workers.Step).To(Equal(CARotationStatusReadyForRotation), "a listing taken after the create step")
		g.Expect(record.Workers.ListTime.Time).To(Equal(caNow))
		g.Expect(record.Workers.IDs).To(Equal([]string{"kube-iksclusterid00000001-exampletest-example-0000015f"}))
		g.Expect(record.RotateRequestTime.IsZero()).To(BeTrue(), "the pool has not counted for the cutoff yet")
		condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
		g.Expect(condition).NotTo(BeNil())
		g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason))
		g.Expect(condition.Message).To(ContainSubstring("left: dev-default: not counted yet"))

		// The pool counts with the listing and reports none left; the next reconcile lists no workers and rotates.
		pool.Status.CARotation = caDone()
		g.Expect(scope.params.Client.Update(context.Background(), pool)).To(Succeed())
		scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())

		g.Expect(scope.CARotationOutcome().Kind).To(Equal(OutcomeNotDone))
		record = scope.ControlPlane.Status.CertificateAuthority.Rotation
		g.Expect(record.RotateRequestTime.Time).To(Equal(caNow), "the rotate went out")
		g.Expect(record.Workers.ListTime.Time).To(Equal(caNow), "the listing is kept, not taken again")
	})
	listingErr := func(status int, code string) error {
		return &kubernetesservice.APIError{Operation: kubernetesservice.OpListWorkers, StatusCode: status, Code: code,
			IncidentID: "incident-9"}
	}
	testCases := []struct {
		name        string
		err         error
		wantKind    OutcomeKind
		wantMessage []string
	}{
		{name: "a 403 names the roles the identity needs and lists no pool", err: listingErr(http.StatusForbidden, "E0033"),
			wantKind: OutcomeNotDone, wantMessage: []string{"; CAPIBM cannot list the cluster's workers for the rotation: IBM Cloud " +
				"refused listing the workers of IBM cluster iksclusterid00000001 for the CA rotation with HTTP 403 (IBM code E0033): " +
				"the credentials of the CAPIBM controller identity need", "on resource group rg-1"}},
		{name: "a 500 goes to the backoff and lists no pool", err: listingErr(http.StatusInternalServerError, ""), wantKind: OutcomeTransient,
			wantMessage: []string{"so it lists the cluster's workers for the rotation first, and the pools replace workers for it " +
				"once that listing is on record"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
			// Only the failed ListWorkers: gomock fails the test on a ListWorkerPools or a CA request.
			kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil, tc.err)
			scope, _ := caScope(t, kube, missed, nil, nil)
			caManagedPool(t, scope, infrav1.PoolCARotationStatus{})

			scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())

			g.Expect(scope.CARotationOutcome().Kind).To(Equal(tc.wantKind))
			record := scope.ControlPlane.Status.CertificateAuthority.Rotation
			g.Expect(record.Step).To(Equal(CARotationStatusReadyForRotation), "the step is on record without the listing")
			g.Expect(record.StartTime.Time).To(Equal(caIKSStart))
			g.Expect(record.Workers.ListTime.IsZero()).To(BeTrue(), "nothing is listed, so the next poll lists again")
			// The pools count only for a cutoff on record (CARotationCutoff), so none counts without the listing, which holds
			// the workers that never joined.
			g.Expect(record.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue(), "no cutoff without the listing")
			condition := conditions.Get(scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition)
			g.Expect(condition).NotTo(BeNil())
			g.Expect(condition.Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason))
			for _, part := range tc.wantMessage {
				g.Expect(condition.Message).To(ContainSubstring(part))
			}
			g.Expect(condition.Message).NotTo(ContainSubstring("incident"))
		})
	}
	t.Run("after a failed listing the next poll lists again, records both, and does not rotate on counts without it", func(t *testing.T) {
		g := NewWithT(t)
		kube := ksmock.NewMockKubernetesService(gomock.NewController(t))
		never := caWorkers(t).IBM
		never = append(never, kubernetesservice.Worker{ID: "kube-iksclusterid00000001-never-joined", PoolID: "pool-default",
			ActualState: WorkerStateDeployed, HealthState: "normal"})
		gomock.InOrder(
			kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(nil, listingErr(http.StatusInternalServerError, "")),
			kube.EXPECT().ListWorkers(gomock.Any(), "iksclusterid00000001", "rg-1").Return(never, nil),
			kube.EXPECT().ListWorkerPools(gomock.Any(), "iksclusterid00000001", "rg-1").Return(caPools(caDone()).IBM, nil),
		)
		scope, _ := caScope(t, kube, missed, nil, nil)
		caManagedPool(t, scope, infrav1.PoolCARotationStatus{})

		scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())
		g.Expect(scope.CARotationOutcome().Kind).To(Equal(OutcomeTransient))
		g.Expect(scope.ControlPlane.Status.CertificateAuthority.Rotation.ReplaceWorkersCreatedBefore.IsZero()).To(BeTrue(),
			"the pools got no cutoff to count for without the listing")

		scope.reconcileCARotation(context.Background(), caCapture(t, "ready_for_rotation"), Done())
		record := scope.ControlPlane.Status.CertificateAuthority.Rotation
		g.Expect(record.ReplaceWorkersCreatedBefore.Time).To(Equal(caIKSCutoff))
		g.Expect(record.Workers.IDs).To(ContainElement("kube-iksclusterid00000001-never-joined"))
		g.Expect(record.RotateRequestTime.IsZero()).To(BeTrue(), "no RotateCACertificate: the pool has not counted with the listing")
	})
}

// TestCARotationWorkerListing pins the record of a listing (H10): the workers IBM did not report deleted, sorted and
// once each, the step and the time; a listing of more workers than the record holds is recorded without IDs, so the
// pools tell the workers by their Nodes alone instead of missing one.
func TestCARotationWorkerListing(t *testing.T) {
	g := NewWithT(t)
	workers := []kubernetesservice.Worker{{ID: "w2", ActualState: "deployed"}, {ID: "w1", ActualState: "provisioning"},
		{ID: "w3", ActualState: WorkerStateDeleted}, {ID: "w2", ActualState: "deployed"}, {ID: "", ActualState: "deployed"}}
	listing := caRotationWorkerListing(workers, CARotationStatusCreateInProgress, caNow)
	g.Expect(listing).To(Equal(controlplanev1.CertificateAuthorityRotationWorkers{ListTime: metav1.NewTime(caNow),
		Step: CARotationStatusCreateInProgress, IDs: []string{"w1", "w2"}}))

	none := caRotationWorkerListing(nil, CARotationStatusReadyForRotation, caNow)
	g.Expect(none.IDs).To(BeEmpty())
	g.Expect(caRotationListingFor(controlplanev1.CertificateAuthorityRotation{Workers: none})).To(BeTrue(),
		"a listing of no workers is a listing")
	g.Expect(caRotationListingFor(controlplanev1.CertificateAuthorityRotation{})).To(BeFalse())

	many := make([]kubernetesservice.Worker, 0, CARotationMaxListedWorkers+1)
	for i := range CARotationMaxListedWorkers + 1 {
		many = append(many, kubernetesservice.Worker{ID: fmt.Sprintf("w%04d", i), ActualState: "deployed"})
	}
	long := caRotationWorkerListing(many, CARotationStatusCreateInProgress, caNow)
	g.Expect(long.IDs).To(BeEmpty(), "more than the record holds: none, so the pools decide by their Nodes")
	g.Expect(long.ListTime.Time).To(Equal(caNow), "the listing is on record, so it is not taken again at every poll")
	g.Expect(caRotationWorkerListing(many[:CARotationMaxListedWorkers], CARotationStatusCreateInProgress, caNow).IDs).
		To(HaveLen(CARotationMaxListedWorkers))
}

// TestControlPlaneUpdateInFlightIgnoresPatches pins what holds the start of a CA rotation (H8): a control plane update IBM
// shows that is not a patch, or CAPIBM's own request that IBM does not show yet; a patch IBM applies on its own holds
// nothing, although the control plane's RollingOut is True for it, because IBM applies patches during a CA rotation. It
// also pins which of them CAPIBM knows to be a minor update, whose message names IBM's refusal: CAPIBM's own request and
// a target on another minor; an update without a target, or with one CAPIBM cannot read, is not known to be one. And a
// patch holds nothing also while spec.version asks for a newer minor that the version step does not request yet because
// of it: that minor is not in flight, so the rotation starts first (D-r3ca-6).
func TestControlPlaneUpdateInFlightIgnoresPatches(t *testing.T) {
	rollingOut := func(status metav1.ConditionStatus) *controlplanev1.IBMCloudManagedControlPlane {
		cp := &controlplanev1.IBMCloudManagedControlPlane{}
		conditions.Set(cp, metav1.Condition{Type: controlplanev1.IBMCloudManagedControlPlaneRollingOutCondition, Status: status,
			Reason: "x"})
		return cp
	}
	base := func(mutate func(c *kubernetesservice.Cluster)) *kubernetesservice.Cluster {
		c := caCapture(t, "none")
		mutate(c)
		return c
	}
	minorAsked := rollingOut(metav1.ConditionTrue)
	minorAsked.Spec.Version = "1.37"
	testCases := []struct {
		name      string
		cp        *controlplanev1.IBMCloudManagedControlPlane
		c         *kubernetesservice.Cluster
		want      string
		wantMinor bool
	}{
		{name: "a patch IBM applies", cp: rollingOut(metav1.ConditionTrue), c: base(func(c *kubernetesservice.Cluster) {
			c.ControlPlaneState, c.ControlPlaneKubeVersion, c.TargetVersion = "updating", "1.36.5_1537", "1.36.6_1541"
		})},
		{name: "a patch IBM shows queued", cp: rollingOut(metav1.ConditionTrue), c: base(func(c *kubernetesservice.Cluster) {
			c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537", "1.36.6_1541"
		})},
		{name: "a patch IBM shows queued while spec.version asks for the next minor", cp: minorAsked,
			c: base(func(c *kubernetesservice.Cluster) {
				c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537", "1.36.6_1541"
			})},
		{name: "a minor update IBM shows", cp: rollingOut(metav1.ConditionTrue), c: base(func(c *kubernetesservice.Cluster) {
			c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537 --> 1.37.1_1549 (pending)", "1.37.1_1549"
		}), want: "IBM is updating the control plane of cluster iksclusterid00000001 to 1.37.1_1549", wantMinor: true},
		{name: "an update IBM shows without a target", cp: rollingOut(metav1.ConditionTrue), c: base(func(c *kubernetesservice.Cluster) {
			c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537 (pending)", "1.36.5_1537"
		}), want: "IBM is updating the control plane of cluster iksclusterid00000001 to 1.36.5_1537"},
		{name: "a refresh IBM applies", cp: rollingOut(metav1.ConditionFalse), c: base(func(c *kubernetesservice.Cluster) {
			c.State = "updating"
		}), want: "IBM is updating the control plane of cluster iksclusterid00000001 (masterState deployed)"},
		{name: "a target CAPIBM cannot read", cp: rollingOut(metav1.ConditionTrue), c: base(func(c *kubernetesservice.Cluster) {
			c.ControlPlaneKubeVersion, c.TargetVersion = "1.36.5_1537", "next"
		}), want: "IBM is updating the control plane of cluster iksclusterid00000001 to next"},
		{name: "CAPIBM's own request IBM does not show yet", cp: rollingOut(metav1.ConditionTrue), c: caCapture(t, "none"),
			want: "CAPIBM requested a control plane update of cluster iksclusterid00000001 that IBM does not show yet", wantMinor: true},
		{name: "nothing in flight", cp: rollingOut(metav1.ConditionFalse), c: caCapture(t, "none")},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, minor := versionUpdateInFlight(tc.cp, tc.c)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(minor).To(Equal(tc.wantMinor), "known to be a minor update")
		})
	}
}
