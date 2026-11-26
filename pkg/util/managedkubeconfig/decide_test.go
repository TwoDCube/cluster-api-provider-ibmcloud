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

package managedkubeconfig

import (
	"math"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	clocktesting "k8s.io/utils/clock/testing"
)

const day = 24 * time.Hour

// The four values of IBM's caCertRotationStatus.status, one per step of a CA rotation (the constants
// CARotationStatus* of pkg/cloud/scope/managed/assumptions.go, which this package cannot import).
const (
	statusCreateInProgress = "create_in_progress"
	statusReadyForRotation = "ready_for_rotation"
	statusRotating         = "rotating"
	statusComplete         = "rotation_complete"
)

// The dates of one in-test CA rotation, in IBM's layout: the create request, the end of the create, the rotate
// request and the end of the rotate.
const (
	createRequested = "2026-11-16T04:00:00+0000"
	createCompleted = "2026-11-16T04:06:00+0000"
	rotateRequested = "2026-11-16T05:30:00+0000"
	rotateCompleted = "2026-11-16T05:40:08+0000"
)

// decideFunc is the signature Decide must keep: no credential-identity input.
type decideFunc func(time.Time, Desired, Current, Policy) (Decision, error)

// issuedAt is when the in-test admin certificate starts; like IBM's admin certificate it is valid exactly two years
// (731 days, as the two years include 29 February 2028).
var issuedAt = time.Date(2026, 11, 16, 3, 40, 8, 0, time.UTC)

// farFuture plays an annotation someone edited to a time that cannot be a real attempt or fetch.
var farFuture = time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)

// testPolicy returns the values KubeconfigPolicy holds in pkg/cloud/scope/managed/assumptions.go.
func testPolicy() Policy {
	return Policy{
		RefreshFraction:       0.85,
		SameCertificateRetry:  24 * time.Hour,
		ExpiryWarningFraction: 0.9,
		CARecheckInterval:     12 * time.Hour,
		RotationPollInterval:  time.Minute,
		AuthFailureBackoffMin: time.Minute,
		AuthFailureBackoffMax: 10 * time.Minute,
		MinRequeue:            time.Minute,
		MaxRequeue:            12 * time.Hour,
	}
}

// inspected builds and inspects in, returning the Info Decide receives for a stored CAPIBM Secret.
func inspected(t *testing.T, in Input) *Info {
	t.Helper()
	info, err := Inspect(mustBuild(t, in))
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	return &info
}

// withCANotAfter returns a copy of info whose CA expires at notAfter.
func withCANotAfter(info *Info, notAfter time.Time) *Info {
	out := *info
	ca := *info.CA
	ca.NotAfter = notAfter
	out.CA = &ca
	return &out
}

func TestDecide(t *testing.T) {
	f := newFixture(t)
	iks := inspected(t, f.iksInput())
	roks := inspected(t, f.roksInput())
	notAfter := iks.Certificate.NotAfter
	marker := CARotationMarker(statusRotating, rotateRequested, "")
	// IBM issues a new admin certificate once 15% of the lifetime is left: 109.65 days before notAfter of the 731-day
	// certificate. The warning comes once 10% is left, 73.1 days before. Both are computed the way Decide computes them,
	// so that float rounding cannot make the cases at the exact points flaky.
	refreshAt := issuedAt.Add(time.Duration(float64(731*day) * 0.85))
	warnAt := issuedAt.Add(time.Duration(float64(731*day) * 0.9))

	testCases := []struct {
		name    string
		now     time.Time
		desired Desired
		current Current
		want    Decision
	}{
		{
			name:    "missing secret refreshes CA and credential",
			now:     issuedAt,
			desired: Desired{Server: testServer},
			current: Current{},
			want:    Decision{Refresh: true, RefreshCA: true, Reasons: []Reason{ReasonMissing}, RequeueAfter: time.Minute},
		},
		{
			name:    "user-provided secret is never refreshed",
			now:     issuedAt.Add(400 * day),
			desired: Desired{Server: testServer},
			current: Current{UserProvided: true, Kubeconfig: iks, LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: issuedAt}},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "user-provided secret needs no desired server",
			now:     issuedAt,
			current: Current{UserProvided: true},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "server change refreshes CA and credential",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: "https://c100.us-south.containers.cloud.ibm.com:443"},
			current: Current{Kubeconfig: iks, CAFetchedAt: issuedAt},
			want:    Decision{Refresh: true, RefreshCA: true, Reasons: []Reason{ReasonServerChanged}, RequeueAfter: time.Minute},
		},
		{
			name:    "CA marker change refreshes CA and credential and polls 1m",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer, CARotationMarker: marker, CARotationInProgress: true},
			current: Current{Kubeconfig: iks, CAFetchedAt: issuedAt},
			want:    Decision{Refresh: true, RefreshCA: true, Reasons: []Reason{ReasonCARotation}, RequeueAfter: time.Minute},
		},
		{
			name:    "CA rotation step IBM works on after the refresh polls 1m",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer, CARotationMarker: marker, CARotationInProgress: true},
			current: Current{Kubeconfig: iks, CARotationMarker: marker, RefreshCheckedAt: issuedAt.Add(time.Hour), CAFetchedAt: issuedAt.Add(time.Hour)},
			want:    Decision{RequeueAfter: time.Minute},
		},
		{
			// ready_for_rotation: IBM waits for the user's ca rotate, which can take days, so the caller passes
			// CARotationInProgress false and the steady deadlines apply (here the 12 h CA re-check).
			name: "CA rotation waiting for the user after the refresh keeps the steady deadlines",
			now:  issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer,
				CARotationMarker: CARotationMarker(statusReadyForRotation, createRequested, createCompleted)},
			current: Current{Kubeconfig: iks, CARotationMarker: CARotationMarker(statusReadyForRotation, createRequested, createCompleted),
				CAFetchedAt: issuedAt.Add(time.Hour)},
			want: Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "CA rotation completed refreshes again",
			now:     issuedAt.Add(2 * time.Hour),
			desired: Desired{Server: testServer, CARotationMarker: CARotationMarker(statusComplete, rotateRequested, rotateCompleted)},
			current: Current{Kubeconfig: iks, CARotationMarker: marker, RefreshCheckedAt: issuedAt.Add(time.Hour), CAFetchedAt: issuedAt.Add(time.Hour)},
			want:    Decision{Refresh: true, RefreshCA: true, Reasons: []Reason{ReasonCARotation}, RequeueAfter: time.Minute},
		},
		{
			// rotation_complete stays until the next ca create: a cluster that rotated once is steady again.
			name:    "CA rotation complete long ago keeps the steady deadlines",
			now:     issuedAt.Add(100 * day),
			desired: Desired{Server: roks.Server, CARotationMarker: CARotationMarker(statusComplete, rotateRequested, rotateCompleted)},
			current: Current{Kubeconfig: roks, CARotationMarker: CARotationMarker(statusComplete, rotateRequested, rotateCompleted)},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "2y certificate fetched 1h ago no refresh requeue MaxRequeue",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			// With an embedded CA the 12 h CA re-check comes before MaxRequeue.
			name:    "2y certificate fetched 1h ago with cluster CA requeues at the CA recheck",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks, CAFetchedAt: issuedAt},
			want:    Decision{RequeueAfter: 11 * time.Hour},
		},
		{
			// Half the lifetime was the kubeadm ratio of the earlier rule; IBM would only serve the stored certificate.
			name:    "2y certificate at half its lifetime is not refreshed",
			now:     issuedAt.Add(366 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			// The requeue lands on the 15%-remaining point.
			name:    "2y certificate 110 days before notAfter is not refreshed and requeues at the refresh point",
			now:     notAfter.Add(-110 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks},
			want:    Decision{RequeueAfter: refreshAt.Sub(notAfter.Add(-110 * day))},
		},
		{
			name:    "2y certificate at the 15%-remaining point is refreshed",
			now:     refreshAt,
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks},
			want:    Decision{Refresh: true, Reasons: []Reason{ReasonCertificateAging}, RequeueAfter: time.Minute},
		},
		{
			name:    "2y certificate 109 days before notAfter is refreshed",
			now:     notAfter.Add(-109 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks},
			want:    Decision{Refresh: true, Reasons: []Reason{ReasonCertificateAging}, RequeueAfter: time.Minute},
		},
		{
			name:    "same certificate returned again no refresh until SameCertificateRetry",
			now:     refreshAt.Add(time.Hour),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: refreshAt},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "same certificate retried SameCertificateRetry later",
			now:     refreshAt.Add(24 * time.Hour),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: refreshAt},
			want:    Decision{Refresh: true, Reasons: []Reason{ReasonCertificateAging}, RequeueAfter: time.Minute},
		},
		{
			// 10% of the 731 days is 73.1 days: after about 36 daily attempts IBM still served the stored certificate.
			name:    "73 days before notAfter warns while IBM serves the same certificate",
			now:     notAfter.Add(-73 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: notAfter.Add(-73*day - time.Hour)},
			want:    Decision{Warnings: []Warning{WarningCertificateExpiring}, RequeueAfter: 12 * time.Hour},
		},
		{
			name:    "74 days before notAfter does not warn",
			now:     notAfter.Add(-74 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: notAfter.Add(-74*day - time.Hour)},
			want:    Decision{RequeueAfter: 12 * time.Hour},
		},
		{
			// The refresh due at the warning point is asked for, and the warning stays until a new certificate is in.
			name:    "a warning comes with the due refresh",
			now:     warnAt,
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: warnAt.Add(-24 * time.Hour)},
			want: Decision{Refresh: true, Reasons: []Reason{ReasonCertificateAging}, Warnings: []Warning{WarningCertificateExpiring},
				RequeueAfter: time.Minute},
		},
		{
			name:    "401 first attempt is immediate",
			now:     issuedAt.Add(10 * day),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks, CAFetchedAt: issuedAt.Add(10 * day), LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: issuedAt.Add(10 * day)}},
			want:    Decision{Refresh: true, Reasons: []Reason{ReasonUnauthorized}, RequeueAfter: time.Minute},
		},
		{
			// 401s since 5 minutes, last attempt 1 minute ago (4 minutes into the run): the next one is 4 minutes after
			// it. The aging rule is due as well but must not bypass the backoff.
			name:    "401 backoff wins over the aging rule",
			now:     refreshAt.Add(10 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: refreshAt.Add(10*day - time.Minute),
				LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: refreshAt.Add(10*day - 5*time.Minute)}},
			want: Decision{RequeueAfter: 3 * time.Minute},
		},
		{
			name:    "CA recheck 12h after the CA fetch",
			now:     issuedAt.Add(13 * time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks, CAFetchedAt: issuedAt.Add(time.Hour)},
			want:    Decision{RefreshCA: true, Reasons: []Reason{ReasonCARecheck}, RequeueAfter: time.Minute},
		},
		{
			name:    "CA recheck when the CA fetch time is unknown",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks},
			want:    Decision{RefreshCA: true, Reasons: []Reason{ReasonCARecheck}, RequeueAfter: time.Minute},
		},
		{
			name:    "CA near expiry is fetched again",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: withCANotAfter(iks, issuedAt.Add(7*time.Hour)), CAFetchedAt: issuedAt.Add(58 * time.Minute)},
			want:    Decision{RefreshCA: true, Reasons: []Reason{ReasonCANearExpiry}, RequeueAfter: time.Minute},
		},
		{
			name:    "CA near expiry fetched seconds ago waits MinRequeue",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: withCANotAfter(iks, issuedAt.Add(7*time.Hour)), CAFetchedAt: issuedAt.Add(time.Hour - 30*time.Second)},
			want:    Decision{RequeueAfter: time.Minute},
		},
		{
			name:    "CA approaching its near expiry window requeues at its start",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: withCANotAfter(iks, issuedAt.Add(15*time.Hour)), CAFetchedAt: issuedAt.Add(time.Hour)},
			want:    Decision{RequeueAfter: 2 * time.Hour},
		},
		{
			// An edited annotation must not postpone the aging refresh: a future refresh-checked-at counts as absent,
			// and the caller's next write replaces it with a real time.
			name:    "refresh-checked-at in the future counts as absent",
			now:     refreshAt.Add(day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: farFuture},
			want:    Decision{Refresh: true, Reasons: []Reason{ReasonCertificateAging}, RequeueAfter: time.Minute},
		},
		{
			name:    "401 with refresh-checked-at in the future refreshes at once",
			now:     issuedAt.Add(10 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: farFuture,
				LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: issuedAt.Add(10*day - time.Hour)}},
			want: Decision{Refresh: true, Reasons: []Reason{ReasonUnauthorized}, RequeueAfter: time.Minute},
		},
		{
			name:    "ca-fetched-at in the future counts as absent",
			now:     issuedAt.Add(time.Hour),
			desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks, CAFetchedAt: farFuture},
			want:    Decision{RefreshCA: true, Reasons: []Reason{ReasonCARecheck}, RequeueAfter: time.Minute},
		},
		{
			// UnauthorizedSince comes from the caller, not from an annotation; a future value (clock skew) counts as
			// now, which can only make the next attempt earlier, never later.
			name:    "UnauthorizedSince in the future counts as now",
			now:     issuedAt.Add(10 * day),
			desired: Desired{Server: roks.Server},
			current: Current{Kubeconfig: roks, RefreshCheckedAt: issuedAt.Add(10*day - 30*time.Second),
				LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: farFuture}},
			want: Decision{Refresh: true, Reasons: []Reason{ReasonUnauthorized}, RequeueAfter: time.Minute},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := Decide(tc.now, tc.desired, tc.current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestDecideOverTime(t *testing.T) {
	f := newFixture(t)
	roks := inspected(t, f.roksInput())
	desired := Desired{Server: roks.Server}

	t.Run("same certificate is retried after 24h and not earlier", func(t *testing.T) {
		g := NewWithT(t)
		clk := clocktesting.NewFakeClock(roks.Certificate.NotAfter.Add(-100 * day))
		current := Current{Kubeconfig: roks}

		d, err := Decide(clk.Now(), desired, current, testPolicy())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(d.Refresh).To(BeTrue())
		// The caller fetched; IBM returned the same certificate: only refresh-checked-at is written.
		firstAttempt := clk.Now()
		current.RefreshCheckedAt = firstAttempt

		for {
			clk.Step(d.RequeueAfter)
			d, err = Decide(clk.Now(), desired, current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			if d.Refresh {
				break
			}
			g.Expect(clk.Now().Sub(firstAttempt)).To(BeNumerically("<", 24*time.Hour))
		}
		g.Expect(clk.Now().Sub(firstAttempt)).To(Equal(24 * time.Hour))
	})

	// IBM issues a new admin certificate once 15% of its lifetime is left. The certificate is first fetched again at
	// that point, then daily while IBM still serves the stored one; the warning comes once 10% is left, and the first
	// new certificate ends both.
	t.Run("a two-year certificate is renewed from the 15%-remaining point and warned about from 10%", func(t *testing.T) {
		g := NewWithT(t)
		notAfter := roks.Certificate.NotAfter
		refreshAt := issuedAt.Add(time.Duration(float64(notAfter.Sub(issuedAt)) * 0.85))
		warnAt := issuedAt.Add(time.Duration(float64(notAfter.Sub(issuedAt)) * 0.9))
		clk := clocktesting.NewFakeClock(issuedAt)
		current := Current{Kubeconfig: roks}

		var attempts []time.Time
		var firstWarning time.Time
		for firstWarning.IsZero() {
			d, err := Decide(clk.Now(), desired, current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			if d.Refresh {
				g.Expect(d.Reasons).To(Equal([]Reason{ReasonCertificateAging}))
				attempts = append(attempts, clk.Now())
				// IBM served the stored certificate again: only refresh-checked-at is written.
				current.RefreshCheckedAt = clk.Now()
			}
			if len(d.Warnings) > 0 {
				firstWarning = clk.Now()
			}
			clk.Step(d.RequeueAfter)
		}
		g.Expect(attempts[0]).To(Equal(refreshAt), "no attempt before 15%% of the lifetime is left")
		g.Expect(notAfter.Sub(attempts[0]).Hours()/24).To(BeNumerically("~", 109.65, 0.01), "about 110 days before notAfter")
		for i := 1; i < len(attempts); i++ {
			g.Expect(attempts[i].Sub(attempts[i-1])).To(Equal(24*time.Hour), "attempt %d", i)
		}
		g.Expect(firstWarning).To(Equal(warnAt))
		g.Expect(notAfter.Sub(firstWarning).Hours()/24).To(BeNumerically("~", 73.1, 0.01), "about 73 days before notAfter")
		g.Expect(attempts).To(HaveLen(37), "36.55 days of daily attempts before the warning")

		// The next attempt gets a new two-year certificate: no refresh, no warning, steady requeue.
		in := f.roksInput()
		in.Credential = f.ca.issueClient(t, "KubeCert#<synthetic-iam-id>", clk.Now(), clk.Now().AddDate(2, 0, 0))
		current = Current{Kubeconfig: inspected(t, in)}
		d, err := Decide(clk.Now(), Desired{Server: current.Kubeconfig.Server}, current, testPolicy())
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(d).To(Equal(Decision{RequeueAfter: 12 * time.Hour}))
	})

	// Every step of a CA rotation changes the marker, so the kubeconfig is refreshed once per step; only the steps IBM
	// works on (the caller's CARotationInProgress) poll every minute. A second rotation refreshes at every step again.
	t.Run("a CA rotation refreshes once per step and polls fast only while IBM works", func(t *testing.T) {
		const second = "2027-03-01T10:00:00+0000"
		steps := []struct {
			name                       string
			status, trigger, completed string
			inProgress                 bool
			wantRefresh                bool
			wantSteady                 time.Duration
		}{
			{name: "never rotated", wantSteady: 12 * time.Hour},
			{name: "create", status: statusCreateInProgress, trigger: createRequested, inProgress: true, wantRefresh: true,
				wantSteady: time.Minute},
			{name: "waiting for the user", status: statusReadyForRotation, trigger: createRequested, completed: createCompleted,
				wantRefresh: true, wantSteady: 12 * time.Hour},
			{name: "rotate", status: statusRotating, trigger: rotateRequested, inProgress: true, wantRefresh: true,
				wantSteady: time.Minute},
			{name: "complete", status: statusComplete, trigger: rotateRequested, completed: rotateCompleted, wantRefresh: true,
				wantSteady: 12 * time.Hour},
			{name: "complete stays", status: statusComplete, trigger: rotateRequested, completed: rotateCompleted,
				wantSteady: 12 * time.Hour},
			{name: "second create", status: statusCreateInProgress, trigger: second, inProgress: true, wantRefresh: true,
				wantSteady: time.Minute},
			// actionCompletedDate is unset while IBM rotates, in both rotations: only actionTriggerDate tells this rotate
			// from the first one, so a controller that missed the steps in between still refreshes.
			{name: "second rotate", status: statusRotating, trigger: "2027-03-02T10:00:00+0000", inProgress: true,
				wantRefresh: true, wantSteady: time.Minute},
		}
		g := NewWithT(t)
		now := issuedAt.Add(time.Hour)
		current := Current{Kubeconfig: roks}
		for _, step := range steps {
			desired := Desired{Server: roks.Server, CARotationMarker: CARotationMarker(step.status, step.trigger, step.completed),
				CARotationInProgress: step.inProgress}
			d, err := Decide(now, desired, current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			if step.wantRefresh {
				g.Expect(d).To(Equal(Decision{Refresh: true, RefreshCA: true, Reasons: []Reason{ReasonCARotation},
					RequeueAfter: time.Minute}), step.name)
				// The caller refreshed and recorded the marker.
				current.CARotationMarker = desired.CARotationMarker
				d, err = Decide(now, desired, current, testPolicy())
				g.Expect(err).ToNot(HaveOccurred())
			}
			g.Expect(d).To(Equal(Decision{RequeueAfter: step.wantSteady}), step.name)
			now = now.Add(time.Hour)
		}
	})

	t.Run("401 backoff grows from 1m to 10m", func(t *testing.T) {
		g := NewWithT(t)
		since := issuedAt.Add(30 * day)
		clk := clocktesting.NewFakeClock(since)
		current := Current{Kubeconfig: roks, LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: since}}

		var attempts []time.Duration
		for len(attempts) < 8 {
			d, err := Decide(clk.Now(), desired, current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			if d.Refresh {
				g.Expect(d.Reasons).To(Equal([]Reason{ReasonUnauthorized}))
				attempts = append(attempts, clk.Now().Sub(since))
				// IBM returned the same certificate and the stored one is still answered 401.
				current.RefreshCheckedAt = clk.Now()
			}
			clk.Step(d.RequeueAfter)
		}
		// Waits between attempts: 1m, 1m, 2m, 4m, 8m, then capped at 10m.
		g.Expect(attempts).To(Equal([]time.Duration{0, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute,
			16 * time.Minute, 26 * time.Minute, 36 * time.Minute}))
	})

	t.Run("future annotations never postpone a 401 refresh or the CA recheck", func(t *testing.T) {
		g := NewWithT(t)
		iks := inspected(t, f.iksInput())
		since := issuedAt.Add(time.Hour)
		current := Current{Kubeconfig: iks, RefreshCheckedAt: farFuture, CAFetchedAt: farFuture,
			LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: since}}
		for _, lasted := range []time.Duration{0, time.Hour, 30 * day, 700 * day} {
			d, err := Decide(since.Add(lasted), Desired{Server: testServer}, current, testPolicy())
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(d.Refresh).To(BeTrue(), "401 for %s", lasted)
			g.Expect(d.RefreshCA).To(BeTrue(), "401 for %s", lasted)
			g.Expect(d.Reasons).To(HaveExactElements(ReasonUnauthorized, ReasonCARecheck), "401 for %s", lasted)
			g.Expect(d.RequeueAfter).To(Equal(time.Minute))
		}
	})
}

// TestDecideIgnoresCredentialIdentity proves that no refresh decision depends on which IAM identity fetched the
// certificate: Decide has no identity input, and certificates that differ only in their subject's CN give the same
// decision.
func TestDecideIgnoresCredentialIdentity(t *testing.T) {
	t.Run("Decide has no identity parameter", func(t *testing.T) {
		g := NewWithT(t)
		// Compile-time: adding a parameter to Decide breaks this conversion. That no input type carries the certificate
		// subject is shown by behaviour below: two certificates differing only in their CN give equal Info and equal
		// decisions.
		decide := decideFunc(Decide)
		g.Expect(decide).ToNot(BeNil())
	})

	t.Run("certificates differing only in CN give the same decision", func(t *testing.T) {
		g := NewWithT(t)
		f := newFixture(t)
		notAfter := issuedAt.AddDate(2, 0, 0)
		credA := f.ca.issueClient(t, "KubeCert#<synthetic-iam-id-a>", issuedAt, notAfter)
		credB := f.ca.issueClient(t, "KubeCert#<synthetic-iam-id-b>", issuedAt, notAfter)
		inA, inB := f.iksInput(), f.iksInput()
		inA.Credential, inB.Credential = credA, credB
		infoA, infoB := inspected(t, inA), inspected(t, inB)

		// Inspect exposes nothing that tells the two apart except the fingerprint of the certificate bytes.
		g.Expect(infoA.Certificate.Fingerprint).ToNot(Equal(infoB.Certificate.Fingerprint))
		strippedA, strippedB := *infoA, *infoB
		strippedA.Certificate.Fingerprint, strippedB.Certificate.Fingerprint = "", ""
		g.Expect(strippedA).To(Equal(strippedB))

		scenarios := []struct {
			now     time.Time
			current Current
		}{
			{now: issuedAt.Add(time.Hour), current: Current{CAFetchedAt: issuedAt}},
			{now: notAfter.Add(-100 * day), current: Current{CAFetchedAt: notAfter.Add(-100 * day)}},
			{now: notAfter.Add(-100 * day), current: Current{RefreshCheckedAt: notAfter.Add(-100 * day)}},
			{now: notAfter.Add(-10 * day), current: Current{RefreshCheckedAt: notAfter.Add(-10*day - time.Hour)}},
			{now: issuedAt.Add(5 * day), current: Current{LastProbe: ProbeStatus{Unauthorized: true, UnauthorizedSince: issuedAt.Add(5*day - 3*time.Minute)},
				RefreshCheckedAt: issuedAt.Add(5*day - time.Minute)}},
		}
		for _, s := range scenarios {
			currentA, currentB := s.current, s.current
			currentA.Kubeconfig, currentB.Kubeconfig = infoA, infoB
			decisionA, errA := Decide(s.now, Desired{Server: testServer}, currentA, testPolicy())
			decisionB, errB := Decide(s.now, Desired{Server: testServer}, currentB, testPolicy())
			g.Expect(errA).ToNot(HaveOccurred())
			g.Expect(errB).ToNot(HaveOccurred())
			g.Expect(decisionA).To(Equal(decisionB))
		}
	})
}

func TestDecideRejectsInvalidInput(t *testing.T) {
	f := newFixture(t)
	iks := inspected(t, f.iksInput())
	badPolicy := testPolicy()
	badPolicy.MinRequeue = 0

	testCases := []struct {
		name    string
		now     time.Time
		desired Desired
		current Current
		policy  Policy
		wantErr string
	}{
		{name: "invalid policy", now: issuedAt, desired: Desired{Server: testServer}, policy: badPolicy, wantErr: "Policy.MinRequeue"},
		{name: "zero now", desired: Desired{Server: testServer}, policy: testPolicy(), wantErr: "now is zero"},
		{name: "empty desired server", now: issuedAt, current: Current{Kubeconfig: iks}, policy: testPolicy(), wantErr: "Desired.Server is empty"},
		{
			name: "401 without its start", now: issuedAt, desired: Desired{Server: testServer},
			current: Current{Kubeconfig: iks, LastProbe: ProbeStatus{Unauthorized: true}}, policy: testPolicy(),
			wantErr: "UnauthorizedSince is zero",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			d, err := Decide(tc.now, tc.desired, tc.current, tc.policy)
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
			g.Expect(d).To(Equal(Decision{}))
		})
	}
}

func TestPolicyValidate(t *testing.T) {
	testCases := []struct {
		name    string
		change  func(*Policy)
		wantErr string
	}{
		{name: "valid", change: func(*Policy) {}},
		{name: "zero fraction", change: func(p *Policy) { p.RefreshFraction = 0 }, wantErr: "RefreshFraction"},
		{name: "fraction of one", change: func(p *Policy) { p.RefreshFraction = 1 }, wantErr: "RefreshFraction"},
		// NaN fails every comparison, so a plain range check would accept it and refresh every certificate at once.
		{name: "NaN fraction", change: func(p *Policy) { p.RefreshFraction = math.NaN() }, wantErr: "RefreshFraction is NaN"},
		{name: "infinite fraction", change: func(p *Policy) { p.RefreshFraction = math.Inf(1) }, wantErr: "RefreshFraction"},
		{name: "zero same-certificate retry", change: func(p *Policy) { p.SameCertificateRetry = 0 }, wantErr: "Policy.SameCertificateRetry"},
		// The warning must come after the refresh point: before it, IBM has not been asked for a new certificate yet.
		{name: "warning fraction at the refresh point", change: func(p *Policy) { p.ExpiryWarningFraction = p.RefreshFraction },
			wantErr: "Policy.ExpiryWarningFraction is 0.85; want a value above RefreshFraction (0.85)"},
		{name: "warning fraction before the refresh point", change: func(p *Policy) { p.ExpiryWarningFraction = 0.5 },
			wantErr: "Policy.ExpiryWarningFraction"},
		{name: "warning fraction of one", change: func(p *Policy) { p.ExpiryWarningFraction = 1 }, wantErr: "Policy.ExpiryWarningFraction"},
		{name: "NaN warning fraction", change: func(p *Policy) { p.ExpiryWarningFraction = math.NaN() },
			wantErr: "Policy.ExpiryWarningFraction is NaN"},
		{name: "zero warning fraction", change: func(p *Policy) { p.ExpiryWarningFraction = 0 }, wantErr: "Policy.ExpiryWarningFraction"},
		{name: "zero CA recheck", change: func(p *Policy) { p.CARecheckInterval = 0 }, wantErr: "Policy.CARecheckInterval"},
		{name: "zero rotation poll", change: func(p *Policy) { p.RotationPollInterval = 0 }, wantErr: "Policy.RotationPollInterval"},
		{name: "zero backoff min", change: func(p *Policy) { p.AuthFailureBackoffMin = 0 }, wantErr: "Policy.AuthFailureBackoffMin"},
		{name: "zero backoff max", change: func(p *Policy) { p.AuthFailureBackoffMax = 0 }, wantErr: "Policy.AuthFailureBackoffMax"},
		{name: "backoff max below min", change: func(p *Policy) { p.AuthFailureBackoffMax = time.Second }, wantErr: "is below AuthFailureBackoffMin"},
		{name: "zero max requeue", change: func(p *Policy) { p.MaxRequeue = 0 }, wantErr: "Policy.MaxRequeue"},
		{name: "max requeue below min", change: func(p *Policy) { p.MaxRequeue = time.Second }, wantErr: "is below MinRequeue"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			p := testPolicy()
			tc.change(&p)
			err := p.Validate()
			if tc.wantErr == "" {
				g.Expect(err).ToNot(HaveOccurred())
				return
			}
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
		})
	}
}

// TestCARotationMarker pins the marker of every step of IBM's CA rotation, with the dates IBM sets per step (the table
// of the IKS API team's answer of 2026-11-23): actionTriggerDate is the create request (desired) for the two create
// steps and the rotate request (reconcile) for the two rotate steps; actionCompletedDate is the end of the create or
// the rotate (actual), unset while IBM works.
func TestCARotationMarker(t *testing.T) {
	testCases := []struct {
		name, status, trigger, completed, want string
	}{
		{name: "no rotation ever started (or IBM's error path)", want: ""},
		{name: "create in progress", status: statusCreateInProgress, trigger: createRequested,
			want: "create_in_progress|2026-11-16T04:00:00+0000|"},
		{name: "ready for rotation", status: statusReadyForRotation, trigger: createRequested, completed: createCompleted,
			want: "ready_for_rotation|2026-11-16T04:00:00+0000|2026-11-16T04:06:00+0000"},
		{name: "rotating", status: statusRotating, trigger: rotateRequested,
			want: "rotating|2026-11-16T05:30:00+0000|"},
		{name: "rotation complete", status: statusComplete, trigger: rotateRequested, completed: rotateCompleted,
			want: "rotation_complete|2026-11-16T05:30:00+0000|2026-11-16T05:40:08+0000"},
		{name: "dates without a status", trigger: createRequested, completed: createCompleted,
			want: "|2026-11-16T04:00:00+0000|2026-11-16T04:06:00+0000"},
	}
	markers := map[string]string{}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got := CARotationMarker(tc.status, tc.trigger, tc.completed)
			g.Expect(got).To(Equal(tc.want))
			g.Expect(markers).NotTo(ContainElement(got), "every step has its own marker")
			markers[tc.name] = got
		})
	}
}
