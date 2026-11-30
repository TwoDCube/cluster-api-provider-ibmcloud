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
	"net/http"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	ksmock "sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice/mock"

	. "github.com/onsi/gomega"
)

// The outbound traffic protection tests cover the pure decision row by row, the IBM facts it rests on
// (OutboundTrafficProtectionLostAnswerBackoff, OutboundTrafficProtectionChangeBlocker), and the step on a scope with a
// gomock IBM client: the write before the request, and how every class of IBM answer lands in status, the condition,
// the events and the outcome. The reconcile flow through the API server is tested in internal/controllers/managed.

// otpNow is the time of the decisions under test.
var otpNow = time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

// otpCluster returns a normal cluster with its control plane deployed, no update pending, no CA rotation, whose IBM
// value of outboundTrafficProtection is protection.
func otpCluster(protection string) *kubernetesservice.Cluster {
	return &kubernetesservice.Cluster{
		ID: "iksclusterid00000001", State: "normal", ControlPlaneState: "deployed", ControlPlaneStatus: "Ready",
		ControlPlaneURL: "https://c111.eu-de.containers.cloud.ibm.com:30101", ControlPlaneKubeVersion: "1.36.5_1537",
		TargetVersion: "1.36.5_1537", OutboundTrafficProtection: protection,
	}
}

// otpWith returns otpCluster(protection) changed by mutate.
func otpWith(protection string, mutate func(c *kubernetesservice.Cluster)) *kubernetesservice.Cluster {
	c := otpCluster(protection)
	mutate(c)
	return c
}

// otpRecord returns a request record for value, sent at otpNow + at, attempts times, accepted when accepted.
func otpRecord(value controlplanev1.OutboundTrafficProtectionPolicy, at time.Duration, attempts int32, accepted bool) controlplanev1.OutboundTrafficProtectionChange {
	sent := metav1.NewTime(otpNow.Add(at))
	change := controlplanev1.OutboundTrafficProtectionChange{Value: value, LastRequestTime: sent, Attempts: attempts}
	if accepted {
		change.AcceptedTime = sent
	}
	return change
}

func TestDecideOutboundTrafficProtection(t *testing.T) {
	enabled, disabled := controlplanev1.OutboundTrafficProtectionEnabled, controlplanev1.OutboundTrafficProtectionDisabled
	const (
		upToDate    = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateReason
		changing    = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason
		waiting     = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason
		notReported = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotReportedReason
		notManaged  = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason
	)
	testCases := []struct {
		name          string
		in            OutboundTrafficProtectionInput
		wantStatus    metav1.ConditionStatus
		wantReason    string
		wantMessage   []string
		wantKeep      bool
		wantSend      bool
		wantChange    controlplanev1.OutboundTrafficProtectionChange
		wantRecheckAt time.Time
	}{
		// Row 0.
		{name: "row 0: an omitted spec leaves a cluster IBM reports disabled as it is", in: OutboundTrafficProtectionInput{
			Cluster: otpCluster("disabled")},
			wantStatus: metav1.ConditionTrue, wantReason: notManaged,
			wantMessage: []string{"spec.outboundTrafficProtection is not set, so CAPIBM does not change the outbound traffic " +
				"protection; IBM reports outbound traffic protection Disabled for IBM cluster iksclusterid00000001; set the field to " +
				"Enabled or Disabled to have CAPIBM keep the cluster at that value"}},
		{name: "row 0: an omitted spec reports an enabled cluster too", in: OutboundTrafficProtectionInput{Cluster: otpCluster("enabled")},
			wantStatus: metav1.ConditionTrue, wantReason: notManaged, wantMessage: []string{"IBM reports outbound traffic protection Enabled"}},
		{name: "row 0: removing the field drops a request in progress", in: OutboundTrafficProtectionInput{Cluster: otpCluster("enabled"),
			Change: otpRecord(disabled, -30*time.Second, 1, true)},
			wantStatus: metav1.ConditionTrue, wantReason: notManaged},
		{name: "row 0: an omitted spec with IBM reporting nothing", in: OutboundTrafficProtectionInput{Cluster: otpCluster("")},
			wantStatus: metav1.ConditionTrue, wantReason: notManaged,
			wantMessage: []string{"IBM does not report the outbound traffic protection of IBM cluster iksclusterid00000001"}},
		{name: "row 0: an omitted spec is never sent even while the change would be allowed after a busy answer",
			in:         OutboundTrafficProtectionInput{Cluster: otpCluster("disabled"), Change: otpRecord(enabled, -time.Hour, 3, false), Busy: true},
			wantStatus: metav1.ConditionTrue, wantReason: notManaged},
		// Row 1.
		{name: "row 1: IBM does not report it", in: OutboundTrafficProtectionInput{Desired: disabled, Cluster: otpCluster(""),
			Change: otpRecord(disabled, -time.Hour, 2, true)},
			wantStatus: metav1.ConditionUnknown, wantReason: notReported, wantChange: otpRecord(disabled, -time.Hour, 2, true),
			wantMessage: []string{"IBM does not report the outbound traffic protection of IBM cluster iksclusterid00000001, so " +
				"CAPIBM can neither confirm nor change it; spec.outboundTrafficProtection asks for Disabled"}},
		{name: "row 1: IBM reports a value CAPIBM does not know", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpCluster("partial")},
			wantStatus: metav1.ConditionUnknown, wantReason: notReported,
			wantMessage: []string{`IBM reports outbound traffic protection "partial" for IBM cluster iksclusterid00000001, a value CAPIBM ` +
				`does not know`, "asks for Enabled"}},
		{name: "row 1: no cluster, whatever the spec", in: OutboundTrafficProtectionInput{},
			wantStatus: metav1.ConditionUnknown, wantReason: notReported, wantMessage: []string{"CAPIBM has not read the IBM cluster"}},
		{name: "row 1: no cluster", in: OutboundTrafficProtectionInput{Desired: disabled},
			wantStatus: metav1.ConditionUnknown, wantReason: notReported, wantMessage: []string{"CAPIBM has not read the IBM cluster"}},
		// Row 2.
		{name: "row 2: IBM reports the desired value and the confirmed request is cleared",
			in:         OutboundTrafficProtectionInput{Desired: disabled, Cluster: otpCluster("disabled"), Change: otpRecord(disabled, -time.Minute, 1, true)},
			wantStatus: metav1.ConditionTrue, wantReason: upToDate,
			wantMessage: []string{"IBM reports outbound traffic protection Disabled for IBM cluster iksclusterid00000001"}},
		{name: "row 2: an explicit Enabled", in: OutboundTrafficProtectionInput{Desired: enabled, Cluster: otpCluster("enabled")},
			wantStatus: metav1.ConditionTrue, wantReason: upToDate, wantMessage: []string{"outbound traffic protection Enabled"}},
		{name: "row 2: a request for the other value is cleared too", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -time.Minute, 1, false)},
			wantStatus: metav1.ConditionTrue, wantReason: upToDate},
		// Row 3.
		{name: "row 3: a refusal is kept within its hold", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -30*time.Minute, 1, false), Refused: true},
			wantKeep: true, wantChange: otpRecord(disabled, -30*time.Minute, 1, false), wantRecheckAt: otpNow.Add(30 * time.Minute)},
		{name: "row 3 over: asked again an hour after the refused request", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -time.Hour, 1, false), Refused: true, Now: otpNow},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true,
			wantChange: otpRecord(disabled, 0, 2, false), wantRecheckAt: otpNow.Add(time.Minute),
			wantMessage: []string{"CAPIBM asks IBM to disable outbound traffic protection of IBM cluster iksclusterid00000001 " +
				"(request 2 at 2026-11-27T10:00:00Z); IBM reports Enabled"}},
		{name: "row 3: a busy answer is kept within the backoff of a lost answer", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -90*time.Second, 2, false), Busy: true},
			wantKeep: true, wantChange: otpRecord(disabled, -90*time.Second, 2, false), wantRecheckAt: otpNow.Add(30 * time.Second)},
		{name: "row 3 over: a busy answer is asked again after its backoff", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -2*time.Minute, 2, false), Busy: true},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 3, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		{name: "row 3 over: a busy answer while the cluster is now visibly busy waits for it", in: OutboundTrafficProtectionInput{
			Desired: disabled, Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusRotating }),
			Change: otpRecord(disabled, -time.Hour, 5, false), Busy: true},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantChange: otpRecord(disabled, -time.Hour, 5, false),
			wantMessage: []string{"step of the CA rotation it works on (rotating)"}},
		{name: "row 3: a busy answer for the other value does not hold", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpCluster("disabled"), Change: otpRecord(disabled, -10*time.Second, 1, false), Busy: true},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(enabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		// Row 4.
		{name: "row 4: an accepted request is confirmed at the next poll", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -2*time.Minute, 1, true)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantChange: otpRecord(disabled, -2*time.Minute, 1, true),
			wantRecheckAt: otpNow.Add(time.Minute),
			wantMessage: []string{"CAPIBM asked IBM to disable outbound traffic protection of IBM cluster iksclusterid00000001 at " +
				"2026-11-27T09:58:00Z (request 1), and IBM accepted it; IBM still reports Enabled; CAPIBM reads the cluster every 1m0s " +
				"and asks again at 2026-11-27T10:13:00Z if IBM still reports Enabled then"}},
		{name: "row 4: the recheck is the end of the window when it comes first", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpCluster("disabled"), Change: otpRecord(enabled, -15*time.Minute+30*time.Second, 3, true)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantChange: otpRecord(enabled, -15*time.Minute+30*time.Second, 3, true),
			wantRecheckAt: otpNow.Add(30 * time.Second), wantMessage: []string{"CAPIBM asked IBM to enable", "(request 3)"}},
		{name: "row 4 over: IBM still reports the old value 15 minutes later", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -15*time.Minute, 1, true)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 2, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		// Row 5.
		{name: "row 5: a lost answer is looked at before it is sent again", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -30*time.Second, 1, false)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantChange: otpRecord(disabled, -30*time.Second, 1, false),
			wantRecheckAt: otpNow.Add(30 * time.Second),
			wantMessage: []string{"and IBM did not confirm it (no answer, a rate limit or a server error)",
				"asks again at 2026-11-27T10:00:30Z"}},
		{name: "row 5: the third lost answer waits 4 minutes", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -3*time.Minute, 3, false)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantChange: otpRecord(disabled, -3*time.Minute, 3, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		{name: "row 5 over: the third lost answer is followed by a fourth request after 4 minutes",
			in:         OutboundTrafficProtectionInput{Desired: disabled, Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -4*time.Minute, 3, false)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 4, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		// Row 6.
		{name: "row 6: the control plane is updating", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.ControlPlaneState = "updating" })},
			wantStatus: metav1.ConditionFalse, wantReason: waiting,
			wantMessage: []string{"IBM reports outbound traffic protection Enabled for IBM cluster iksclusterid00000001, and " +
				"spec.outboundTrafficProtection asks for Disabled; CAPIBM changes it once IBM reports the control plane deployed (masterState is updating)"}},
		{name: "row 6: the cluster is still being created", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "pending" })},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantMessage: []string{"normal, warning or critical (state is pending)"}},
		{name: "row 6: a CA rotation step runs", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusRotating })},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantMessage: []string{"step of the CA rotation it works on (rotating)"}},
		{name: "row 6: a control plane update is pending", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.TargetVersion = "1.37.1_1517" })},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantMessage: []string{"control plane update that is pending or running"}},
		{name: "row 6: CAPIBM requested a control plane update IBM may not show yet", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), VersionUpdateRequested: otpNow.Add(-2 * time.Minute)},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantRecheckAt: otpNow.Add(3 * time.Minute),
			wantMessage: []string{"IBM shows the control plane update CAPIBM requested at 2026-11-27T09:58:00Z, or 5m0s after it"}},
		// A CA step CAPIBM asked for in this reconcile (or earlier) that IBM's answer does not show yet, or works on.
		{name: "row 6: CAPIBM's createCA is in flight", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster:             otpCluster("enabled"),
			CARotationRequested: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason},
			wantStatus: metav1.ConditionFalse, wantReason: waiting,
			wantMessage: []string{"CAPIBM changes it once IBM has finished the step of the CA rotation that CAPIBM asked for " +
				"(CertificateAuthorityUpToDate is CreatingCertificateAuthority)"}},
		{name: "row 6: CAPIBM's rotateCACert is in flight", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster:             otpCluster("enabled"),
			CARotationRequested: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantMessage: []string{"(CertificateAuthorityUpToDate is RotatingCertificateAuthority)"}},
		{name: "row 6: IBM's own CA step is named before CAPIBM's request", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster:             otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusCreateInProgress }),
			CARotationRequested: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantMessage: []string{"the CA rotation it works on (create_in_progress)"}},
		{name: "row 6: an expired request stays on record while the change is blocked", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "unavailable" }),
			Change:  otpRecord(disabled, -time.Hour, 2, true)},
			wantStatus: metav1.ConditionFalse, wantReason: waiting, wantChange: otpRecord(disabled, -time.Hour, 2, true)},
		// Row 7.
		{name: "row 7: a normal cluster gets its first request", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled")},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute), wantMessage: []string{"(request 1 at 2026-11-27T10:00:00Z)"}},
		{name: "row 7: warning does not block (worker availability)", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpWith("disabled", func(c *kubernetesservice.Cluster) { c.State = "warning" })},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(enabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute), wantMessage: []string{"CAPIBM asks IBM to enable"}},
		{name: "row 7: ready_for_rotation does not block (IBM waits for the owner)", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusReadyForRotation })},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		{name: "row 7: a request for the other value is replaced and counting starts over", in: OutboundTrafficProtectionInput{Desired: enabled,
			Cluster: otpCluster("disabled"), Change: otpRecord(disabled, -time.Minute, 4, true)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(enabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
		{name: "row 7: CAPIBM's control plane update request is older than the grace", in: OutboundTrafficProtectionInput{Desired: disabled,
			Cluster: otpCluster("enabled"), VersionUpdateRequested: otpNow.Add(-5 * time.Minute)},
			wantStatus: metav1.ConditionFalse, wantReason: changing, wantSend: true, wantChange: otpRecord(disabled, 0, 1, false),
			wantRecheckAt: otpNow.Add(time.Minute)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			in := tc.in
			in.Now = otpNow
			action := DecideOutboundTrafficProtection(in)
			g.Expect(action.Send).To(Equal(tc.wantSend))
			g.Expect(action.KeepCondition).To(Equal(tc.wantKeep))
			g.Expect(action.Change).To(Equal(tc.wantChange))
			g.Expect(action.RecheckAt).To(Equal(tc.wantRecheckAt))
			if tc.wantKeep {
				return
			}
			g.Expect(action.Condition.Type).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition))
			g.Expect(action.Condition.Status).To(Equal(tc.wantStatus))
			g.Expect(action.Condition.Reason).To(Equal(tc.wantReason))
			for _, part := range tc.wantMessage {
				g.Expect(action.Condition.Message).To(ContainSubstring(part))
			}
		})
	}

	t.Run("a waiting or changing decision gives the same message at every poll", func(t *testing.T) {
		g := NewWithT(t)
		in := OutboundTrafficProtectionInput{Desired: disabled, Cluster: otpCluster("enabled"), Change: otpRecord(disabled, -2*time.Minute, 1, true), Now: otpNow}
		first := DecideOutboundTrafficProtection(in)
		in.Now = otpNow.Add(7 * time.Minute)
		g.Expect(DecideOutboundTrafficProtection(in).Condition).To(Equal(first.Condition), "a message with the current time would patch status at every poll")
	})
}

func TestOutboundTrafficProtectionAssumptions(t *testing.T) {
	t.Run("lost answer backoff doubles from one minute to the confirm window", func(t *testing.T) {
		g := NewWithT(t)
		for attempts, want := range map[int32]time.Duration{0: time.Minute, 1: time.Minute, 2: 2 * time.Minute, 3: 4 * time.Minute,
			4: 8 * time.Minute, 5: 15 * time.Minute, 6: 15 * time.Minute, 1 << 30: 15 * time.Minute} {
			g.Expect(OutboundTrafficProtectionLostAnswerBackoff(attempts)).To(Equal(want), "attempts %d", attempts)
		}
	})
	t.Run("the confirm poll is shorter than every window", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(OutboundTrafficProtectionConfirmPoll).To(Equal(time.Minute))
		g.Expect(OutboundTrafficProtectionConfirmWindow).To(Equal(15 * time.Minute))
		g.Expect(OutboundTrafficProtectionRefusalHold).To(Equal(time.Hour))
	})
	blockers := []struct {
		name    string
		cluster *kubernetesservice.Cluster
		want    string
	}{
		{name: "normal and deployed", cluster: otpCluster("enabled")},
		{name: "warning", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "warning" })},
		{name: "ready_for_rotation", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusReadyForRotation })},
		{name: "rotation_complete", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusComplete })},
		{name: "nil", want: "CAPIBM has read the IBM cluster"},
		{name: "control plane deploying", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.ControlPlaneState = "deploying" }),
			want: "IBM reports the control plane deployed (masterState is deploying)"},
		{name: "control plane state not reported", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.ControlPlaneState = "" }),
			want: "IBM reports the control plane deployed (masterState is not reported)"},
		{name: "deployed during the create", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "deployed" }),
			want: "IBM reports the cluster normal, warning or critical (state is deployed)"},
		{name: "unavailable", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "unavailable" }),
			want: "IBM reports the cluster normal, warning or critical (state is unavailable)"},
		// Confirmed by the IKS API team (2026-11-28): warning and critical do not prohibit state transitions.
		{name: "critical", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.State = "critical" }), want: ""},
		{name: "create_in_progress", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) { c.CARotationStatus = CARotationStatusCreateInProgress }),
			want: "IBM has finished the step of the CA rotation it works on (create_in_progress)"},
		{name: "pending marker", cluster: otpWith("enabled", func(c *kubernetesservice.Cluster) {
			c.ControlPlaneKubeVersion = "1.36.5_1537 --> 1.37.1_1517 (pending)"
		}),
			want: "IBM has finished the control plane update that is pending or running"},
	}
	for _, tc := range blockers {
		t.Run("change blocker: "+tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(OutboundTrafficProtectionChangeBlocker(tc.cluster)).To(Equal(tc.want))
		})
	}
	t.Run("the create-time and live fixtures are not blocked", func(t *testing.T) {
		g := NewWithT(t)
		normal := loadCluster(t, "iks-getCluster-normal.json")
		g.Expect(OutboundTrafficProtectionChangeBlocker(&normal)).To(BeEmpty())
		pending := loadCluster(t, "iks-getCluster-pending.json")
		g.Expect(OutboundTrafficProtectionChangeBlocker(&pending)).To(ContainSubstring("state is pending"))
	})
}

// otpFixture is one control plane scope over a gomock IBM client, bound to otpCluster's IBM cluster, whose
// spec.outboundTrafficProtection is Disabled.
type otpFixture struct {
	scope    *ControlPlaneScope
	kube     *ksmock.MockKubernetesService
	builder  *cpScopeBuilder
	recorder *record.FakeRecorder
	clock    *clocktesting.FakePassiveClock
	// persisted records the status.outboundTrafficProtectionChange of every persist call, in order.
	persisted []controlplanev1.OutboundTrafficProtectionChange
	// persistErr is what the next persist call returns.
	persistErr error
}

// newOTPFixture returns the fixture at otpNow.
func newOTPFixture(t *testing.T) *otpFixture {
	t.Helper()
	f := &otpFixture{kube: ksmock.NewMockKubernetesService(gomock.NewController(t))}
	f.builder = &cpScopeBuilder{kubernetes: f.kube}
	params := newCPScopeParams(f.builder)
	f.recorder = record.NewFakeRecorder(10)
	params.Recorder = f.recorder
	f.clock = clocktesting.NewFakePassiveClock(otpNow)
	params.Clock = f.clock
	cp := &controlplanev1.IBMCloudManagedControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev", Generation: 2},
		Spec: controlplanev1.IBMCloudManagedControlPlaneSpec{Distribution: controlplanev1.DistributionKubernetes, Version: "1.36",
			OutboundTrafficProtection: controlplanev1.OutboundTrafficProtectionDisabled},
		Status: controlplanev1.IBMCloudManagedControlPlaneStatus{ClusterID: "iksclusterid00000001"},
	}
	persist := func(context.Context) error {
		f.persisted = append(f.persisted, cp.Status.OutboundTrafficProtectionChange)
		return f.persistErr
	}
	scope, err := NewControlPlaneScope(params, &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev"}}, cp, persist)
	if err != nil {
		t.Fatalf("NewControlPlaneScope: %v", err)
	}
	scope.InfraCluster = &infrav1.IBMCloudManagedCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev"},
		Spec: infrav1.IBMCloudManagedClusterSpec{Region: "eu-de", ResourceGroup: infrav1.ResourceGroupReference{ID: "0123456789abcdef0123456789abcdef"}}}
	f.scope = scope
	return f
}

// condition returns the OutboundTrafficProtectionUpToDate condition of the fixture's control plane.
func (f *otpFixture) condition() *metav1.Condition {
	return conditions.Get(f.scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)
}

// events drains the recorded events.
func (f *otpFixture) events() []string {
	var events []string
	for {
		select {
		case event := <-f.recorder.Events:
			events = append(events, event)
		default:
			return events
		}
	}
}

// otpAPIError returns an IBM answer of SetOutboundTrafficProtection with status, code and a synthesized description.
func otpAPIError(status int, code string) error {
	return &kubernetesservice.APIError{Operation: kubernetesservice.OpSetOutboundTrafficProtection, StatusCode: status, Code: code,
		Description: "synthesized: IBM's description", IncidentID: "inc-1"}
}

func TestOutboundTrafficProtectionStepRequests(t *testing.T) {
	const (
		changing         = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangingReason
		refused          = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateChangeRefusedReason
		permissionDenied = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDatePermissionDeniedReason
		waiting          = controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateWaitingForClusterReason
	)
	testCases := []struct {
		name            string
		answer          error
		wantReason      string
		wantMessage     []string
		wantAccepted    bool
		wantOutcome     OutcomeKind
		wantRequeue     time.Duration
		wantEvent       string
		wantInvalidated bool
	}{
		{name: "202 is accepted and confirmed at the next poll", wantReason: changing, wantAccepted: true,
			wantOutcome: OutcomeNotDone, wantRequeue: time.Minute,
			wantMessage: []string{"at 2026-11-27T10:00:00Z (request 1), and IBM accepted it; IBM still reports Enabled"},
			wantEvent: "Normal OutboundTrafficProtectionChanged IBM accepted CAPIBM's request to disable outbound traffic protection of " +
				"IBM cluster iksclusterid00000001 (IBM reported enabled; spec.outboundTrafficProtection is Disabled)"},
		{name: "a 5xx is a lost answer, looked at before the next request", answer: otpAPIError(http.StatusInternalServerError, "E0004"),
			wantReason: changing, wantOutcome: OutcomeNotDone, wantRequeue: time.Minute,
			wantMessage: []string{"and IBM did not confirm it", "asks again at 2026-11-27T10:01:00Z"}},
		{name: "no answer at all is a lost answer", answer: errors.New("context deadline exceeded"),
			wantReason: changing, wantOutcome: OutcomeNotDone, wantRequeue: time.Minute},
		{name: "a 429 waits for IBM's Retry-After", answer: otpAPIError(http.StatusTooManyRequests, ""),
			wantReason: changing, wantOutcome: OutcomeRateLimited, wantMessage: []string{"and IBM did not confirm it"}},
		{name: "a 400 is refused and asked again an hour later", answer: otpAPIError(http.StatusBadRequest, "E0000"),
			wantReason: refused, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour,
			wantMessage: []string{"IBM Cloud refused to disable outbound traffic protection of IBM cluster iksclusterid00000001 with " +
				"HTTP 400 (IBM code E0000); the OutboundTrafficProtectionChangeRefused event has IBM's description; CAPIBM asks again " +
				"at 2026-11-27T11:00:00Z"},
			wantEvent: "Warning OutboundTrafficProtectionChangeRefused IBM Cloud refused to disable outbound traffic protection of IBM " +
				"cluster iksclusterid00000001 with HTTP 400 (IBM code E0000): synthesized: IBM's description"},
		// The busy answers: IBM took nothing, so no refusal, no event, and the backoff of a lost answer.
		{name: "a 409 is a busy cluster, asked again after the backoff", answer: otpAPIError(http.StatusConflict, "E0000"),
			wantReason: waiting, wantOutcome: OutcomeNotDone, wantRequeue: time.Minute,
			wantMessage: []string{"IBM Cloud answered CAPIBM's request to disable outbound traffic protection of IBM cluster " +
				"iksclusterid00000001 with HTTP 409 (IBM code E0000): another operation on the cluster is in progress, so IBM took " +
				"nothing; CAPIBM asks again at 2026-11-27T10:01:00Z, once IBM reports the cluster ready for the change"}},
		{name: "a 409 E27fd is a CA rotation step", answer: otpAPIError(http.StatusConflict, "E27fd"),
			wantReason: waiting, wantOutcome: OutcomeNotDone, wantRequeue: time.Minute,
			wantMessage: []string{"with HTTP 409 (IBM code E27fd): a step of a CA rotation of the cluster is in progress"}},
		{name: "a 400 Ef9cc is a control plane that is not deployed", answer: otpAPIError(http.StatusBadRequest, "Ef9cc"),
			wantReason: waiting, wantOutcome: OutcomeNotDone, wantRequeue: time.Minute,
			wantMessage: []string{"with HTTP 400 (IBM code Ef9cc): the control plane is not in the deployed state"}},
		{name: "a 404 is refused", answer: otpAPIError(http.StatusNotFound, "G0004"),
			wantReason: refused, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour, wantEvent: "Warning OutboundTrafficProtectionChangeRefused"},
		{name: "a 404 A0022 is PermissionDenied naming the resource group", answer: otpAPIError(http.StatusNotFound, "A0022"),
			wantReason: permissionDenied, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour,
			wantMessage: []string{"IBM Cloud refused disabling outbound traffic protection of IBM cluster iksclusterid00000001 " +
				"with HTTP 404 (IBM code A0022): IBM does not find resource group 0123456789abcdef0123456789abcdef, or the " +
				"credentials of", "check spec.resourceGroup.id", "CAPIBM asks again at 2026-11-27T11:00:00Z"}},
		{name: "a 403 is PermissionDenied with the roles", answer: otpAPIError(http.StatusForbidden, ""),
			wantReason: permissionDenied, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour,
			wantMessage: []string{"IBM Cloud refused disabling outbound traffic protection of IBM cluster iksclusterid00000001 with HTTP 403",
				"need the Administrator platform role and the Manager service role of Kubernetes Service on resource group " +
					"0123456789abcdef0123456789abcdef", "CAPIBM asks again at 2026-11-27T11:00:00Z"}},
		{name: "a 401 is PermissionDenied and rebuilds the authenticator", answer: otpAPIError(http.StatusUnauthorized, "G0001"),
			wantReason: permissionDenied, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour, wantInvalidated: true,
			wantMessage: []string{"IBM Cloud rejected the credentials of", "with HTTP 401 while disabling outbound traffic protection",
				"CAPIBM rebuilds its authenticator and asks again at 2026-11-27T11:00:00Z"}},
		{name: "credentials the IAM token service refused are PermissionDenied", answer: &kubernetesservice.CredentialsRejectedError{
			Operation: kubernetesservice.OpSetOutboundTrafficProtection, IAMStatus: http.StatusBadRequest, Err: errors.New("invalid key")},
			wantReason: permissionDenied, wantOutcome: OutcomeNotDone, wantRequeue: time.Hour, wantInvalidated: true,
			wantMessage: []string{"The IAM token service of IBM Cloud rejected the credentials", "so the request was not sent"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			f := newOTPFixture(t)
			f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), "iksclusterid00000001", "0123456789abcdef0123456789abcdef",
				kubernetesservice.OutboundTrafficProtectionDisabled).DoAndReturn(func(context.Context, string, string, string) error {
				// The request is on record before it is sent.
				g.Expect(f.persisted).To(Equal([]controlplanev1.OutboundTrafficProtectionChange{otpRecord(controlplanev1.OutboundTrafficProtectionDisabled, 0, 1, false)}))
				return tc.answer
			})

			f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())

			change := f.scope.ControlPlane.Status.OutboundTrafficProtectionChange
			g.Expect(change).To(Equal(otpRecord(controlplanev1.OutboundTrafficProtectionDisabled, 0, 1, tc.wantAccepted)))
			condition := f.condition()
			g.Expect(condition).NotTo(BeNil())
			g.Expect(condition.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(condition.Reason).To(Equal(tc.wantReason))
			for _, part := range tc.wantMessage {
				g.Expect(condition.Message).To(ContainSubstring(part))
			}
			g.Expect(condition.Message).NotTo(ContainSubstring("synthesized"), "IBM's description goes to the event, never into status")
			g.Expect(condition.Message).NotTo(ContainSubstring("inc-1"), "IBM's per-answer incident never reaches status")
			g.Expect(f.scope.OutboundTrafficProtectionOutcome().Kind).To(Equal(tc.wantOutcome))
			if tc.wantRequeue > 0 {
				g.Expect(f.scope.OutboundTrafficProtectionRequeueAfter()).To(Equal(tc.wantRequeue))
			}
			events := f.events()
			if tc.wantEvent == "" {
				g.Expect(events).To(BeEmpty())
			} else {
				g.Expect(events).To(ConsistOf(HavePrefix(tc.wantEvent)))
			}
			if tc.wantInvalidated {
				g.Expect(f.builder.invalidated).To(HaveLen(1))
			} else {
				g.Expect(f.builder.invalidated).To(BeEmpty())
			}
		})
	}

	t.Run("a failed write sends nothing and takes the record back", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.persistErr = errors.New("conflict")
		// No SetOutboundTrafficProtection is expected: gomock fails the test on a call.

		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())

		g.Expect(f.scope.OutboundTrafficProtectionOutcome().Kind).To(Equal(OutcomeTransient))
		g.Expect(f.scope.OutboundTrafficProtectionOutcome().Err).To(MatchError(ContainSubstring("recording the outbound traffic protection change")))
		g.Expect(f.scope.ControlPlane.Status.OutboundTrafficProtectionChange).To(BeZero())
		g.Expect(f.condition()).To(BeNil(), "the condition of a request that was never sent is taken back")
	})

	t.Run("a refusal is kept within its hold: no request, no new condition", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), "iksclusterid00000001", testResourceGroupID, gomock.Any()).Return(otpAPIError(http.StatusBadRequest, "E0000"))
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())
		refusal := *f.condition()
		f.events()

		f.clock.SetTime(otpNow.Add(59 * time.Minute))
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())

		g.Expect(*f.condition()).To(Equal(refusal))
		g.Expect(f.scope.OutboundTrafficProtectionRequeueAfter()).To(Equal(time.Minute), "asked again when the hold ends")
		g.Expect(f.events()).To(BeEmpty())
	})

	t.Run("a busy answer is kept within its backoff, then asked again as the next attempt", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), "iksclusterid00000001", testResourceGroupID, gomock.Any()).Return(otpAPIError(http.StatusConflict, "E27fd"))
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())
		busy := *f.condition()

		f.clock.SetTime(otpNow.Add(30 * time.Second))
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())
		g.Expect(*f.condition()).To(Equal(busy), "the busy answer, with IBM's code, stays the record within the backoff")
		g.Expect(f.scope.OutboundTrafficProtectionRequeueAfter()).To(Equal(30 * time.Second))

		f.clock.SetTime(otpNow.Add(time.Minute))
		f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), "iksclusterid00000001", testResourceGroupID, gomock.Any()).Return(nil)
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())
		g.Expect(f.scope.ControlPlane.Status.OutboundTrafficProtectionChange.Attempts).To(Equal(int32(2)))
		g.Expect(f.events()).To(ConsistOf(HavePrefix("Normal OutboundTrafficProtectionChanged")), "a busy answer emits no refusal event")
	})

	t.Run("an omitted spec sends nothing to a cluster IBM reports disabled", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.scope.ControlPlane.Spec.OutboundTrafficProtection = ""
		// No SetOutboundTrafficProtection is expected: gomock fails the test on a call.

		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("disabled"), Done())

		g.Expect(f.condition().Reason).To(Equal(controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateNotManagedReason))
		g.Expect(f.scope.OutboundTrafficProtectionOutcome()).To(Equal(Done()))
		g.Expect(f.persisted).To(BeEmpty())
	})

	t.Run("an accepted change is confirmed by the next read and the record is cleared", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.kube.EXPECT().SetOutboundTrafficProtection(gomock.Any(), "iksclusterid00000001", testResourceGroupID, gomock.Any()).Return(nil)
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())

		f.clock.SetTime(otpNow.Add(time.Minute))
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("disabled"), Done())

		g.Expect(f.scope.ControlPlane.Status.OutboundTrafficProtectionChange).To(BeZero())
		g.Expect(conditions.IsTrue(f.scope.ControlPlane, controlplanev1.IBMCloudManagedControlPlaneOutboundTrafficProtectionUpToDateCondition)).To(BeTrue())
		g.Expect(f.scope.OutboundTrafficProtectionOutcome()).To(Equal(Done()))
		g.Expect(f.scope.OutboundTrafficProtectionRequeueAfter()).To(BeZero())
	})

	t.Run("the step is skipped after a rate limit of this reconcile", func(t *testing.T) {
		g := NewWithT(t)
		f := newOTPFixture(t)
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), RateLimited(time.Minute))
		g.Expect(f.scope.OutboundTrafficProtectionOutcome().Kind).To(BeEmpty())
		f.scope.controlPlaneStep = controlPlaneVersionStep{outcome: RateLimited(time.Minute)}
		f.scope.reconcileOutboundTrafficProtection(context.Background(), otpCluster("enabled"), Done())
		g.Expect(f.scope.OutboundTrafficProtectionOutcome().Kind).To(BeEmpty())
		g.Expect(f.condition()).To(BeNil())
	})
}

// TestCAStepInFlight pins which CertificateAuthorityUpToDate conditions hold the outbound traffic protection change: only
// a CA step CAPIBM asked for that IBM works on or does not show yet (False CreatingCertificateAuthority or
// RotatingCertificateAuthority); IBM's refusal, busy answer or Effc1 and every True condition do not.
func TestCAStepInFlight(t *testing.T) {
	const caType = controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCondition
	testCases := []struct {
		name      string
		condition *metav1.Condition
		want      string
	}{
		{name: "no condition"},
		{name: "a create step in flight", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionFalse,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason},
			want: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateCreatingCertificateAuthorityReason},
		{name: "a rotate step in flight", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionFalse,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason},
			want: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotatingCertificateAuthorityReason},
		{name: "IBM's busy answer or Effc1", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionFalse,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateWaitingForIBMReason}},
		{name: "a refusal", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionFalse,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationRefusedReason}},
		{name: "workers being replaced", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionFalse,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateReplacingWorkersReason}},
		{name: "a rotation complete", condition: &metav1.Condition{Type: caType, Status: metav1.ConditionTrue,
			Reason: controlplanev1.IBMCloudManagedControlPlaneCertificateAuthorityUpToDateRotationCompleteReason}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cp := &controlplanev1.IBMCloudManagedControlPlane{}
			if tc.condition != nil {
				conditions.Set(cp, *tc.condition)
			}
			g.Expect(caStepInFlight(cp)).To(Equal(tc.want))
		})
	}
}
