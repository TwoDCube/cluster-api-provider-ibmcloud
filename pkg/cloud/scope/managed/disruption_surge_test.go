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
	"testing"
	"time"

	. "github.com/onsi/gomega"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
)

// TestCheckDisruptionSurgeIsAReplacement checks that IBM's cluster minimum (CheckDisruption's rule 3) never holds a surge cycle's removal,
// as it never holds an in-place replacement (ClusterMinimumHoldsReplace): the cycle returns the pool to its size, and its
// own availability bound is the stricter guard. Rules 1 and 2 still apply.
func TestCheckDisruptionSurgeIsAReplacement(t *testing.T) {
	g := NewWithT(t)
	in := replaceCheckInput()
	in.Operation = infrav1.WorkerDisruptionOperationSurge
	in.RemovedReady = len(in.Workers)
	result, err := CheckDisruption(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Allowed).To(BeTrue(), "removing every ready worker is a replacement for rule 3: %s", result.Message)

	in.Pools[1].Status.LastDisruptionTime.Time = in.Now.Add(-time.Minute)
	result, err = CheckDisruption(in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Reason).To(Equal(ReasonWaitingForSettledCluster), "the settle delay still holds a surge's removal")
}

// TestDecideDisruptionStepSurgeValidation checks the phases a Surge never passes to DecideDisruptionStep: its own
// Surging, the empty Gated phase (the surge flow gates itself), and WaitingForReplacement (its own wait for the
// re-created workers).
func TestDecideDisruptionStepSurgeValidation(t *testing.T) {
	testCases := []struct {
		name    string
		phase   infrav1.WorkerDisruptionPhase
		wantErr string
	}{
		{name: "the surge flow's own phase", phase: infrav1.WorkerDisruptionPhaseSurging, wantErr: "it is the surge flow's own phase"},
		{name: "a surge is never gated here", phase: "", wantErr: "DisruptionObservation.Phase is empty for operation Surge"},
		{name: "a surge waits for its re-created workers itself", phase: infrav1.WorkerDisruptionPhaseWaitingForReplacement,
			wantErr: "only a Replace waits for a replacement"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			_, err := DecideDisruptionStep(passingObservation(infrav1.WorkerDisruptionOperationSurge, tc.phase))
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
		})
	}
	g := NewWithT(t)
	_, err := DecideDisruptionStep(passingObservation(infrav1.WorkerDisruptionOperationReplace, infrav1.WorkerDisruptionPhaseSurging))
	g.Expect(err).To(MatchError(ContainSubstring("it is the surge flow's own phase")), "no operation passes Surging")
}

// TestDecideDisruptionStepSurgeRemovesLikeAScaleDown checks that a Surge goes from Draining to its removal by name as a
// scale-down of chosen workers does, reported as ReplacingWorker on WorkersUpToDate, completes once IBM removed its
// victims (the surge flow then resizes the pool back), and aborts before its IBM call when its trigger went away (the
// surge flow then sends the cycle back to Surging).
func TestDecideDisruptionStepSurgeRemovesLikeAScaleDown(t *testing.T) {
	const surge = infrav1.WorkerDisruptionOperationSurge
	testCases := []struct {
		name       string
		phase      infrav1.WorkerDisruptionPhase
		modify     func(o *DisruptionObservation)
		want       DisruptionStep
		wantPhase  infrav1.WorkerDisruptionPhase
		wantReason DisruptionReason
	}{
		{name: "draining drains", phase: infrav1.WorkerDisruptionPhaseDraining, modify: func(o *DisruptionObservation) { o.Drain.Done = false },
			want: StepDrain, wantPhase: infrav1.WorkerDisruptionPhaseDraining, wantReason: ReasonDrainingNode},
		{name: "drained victims go to the volume detach wait", phase: infrav1.WorkerDisruptionPhaseDraining,
			want: StepWaitForVolumeDetach, wantPhase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach, wantReason: ReasonDrainingNode},
		{name: "the pre-call gate passes and IBM is asked", phase: infrav1.WorkerDisruptionPhaseWaitingForIBM,
			want: StepCallIBM, wantPhase: infrav1.WorkerDisruptionPhaseWaitingForIBM, wantReason: ReasonReplacingWorker},
		{name: "IBM removes the victims", phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval, modify: func(o *DisruptionObservation) {
			o.IBMRequestTime = o.Now.Add(-time.Minute)
		}, want: StepWaitForRemoval, wantPhase: infrav1.WorkerDisruptionPhaseWaitingForRemoval, wantReason: ReasonReplacingWorker},
		{name: "IBM removed the victims: complete, the surge flow resizes back", phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval,
			modify: func(o *DisruptionObservation) {
				o.IBMRequestTime = o.Now.Add(-time.Minute)
				o.IBM = RemovalProgress{Removing: true, Removed: true}
			}, want: StepComplete},
		{name: "trigger gone before the call aborts", phase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach,
			modify: func(o *DisruptionObservation) { o.TriggerActive = false }, want: StepAbort, wantPhase: infrav1.WorkerDisruptionPhaseWaitingForVolumeDetach},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			o := passingObservation(surge, tc.phase)
			if tc.modify != nil {
				tc.modify(&o)
			}
			d, err := DecideDisruptionStep(o)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(d.Step).To(Equal(tc.want), d.Message)
			g.Expect(d.Phase).To(Equal(tc.wantPhase))
			g.Expect(d.Reason).To(Equal(tc.wantReason))
		})
	}
}
