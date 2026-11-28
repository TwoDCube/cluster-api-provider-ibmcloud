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
	"testing"

	. "github.com/onsi/gomega"
)

// replaceMessage is CAPIBM's WorkerReplaceRequested message for a worker of pool p1 replaced for reason (the form the
// pool scope's tests pin: pkg/cloud/scope/managed TestMachinePoolScopeRolloutUpdateFlag). CAPIBM always sends
// update=true; the check must still refuse any other flag, should one ever be sent.
func replaceMessage(worker, flag, reason string) string {
	return "asked IBM to replace worker " + worker + " of pool p1 with update=" + flag + " (" + reason + ")"
}

func TestWorkerIDOfProviderID(t *testing.T) {
	testCases := []struct {
		name       string
		providerID string
		want       string
		wantErr    string
	}{
		{name: "CAPIBM's form", providerID: "ibm://acc123///c0cluster/kube-c0cluster-default-0000017a-w1", want: "kube-c0cluster-default-0000017a-w1"},
		{name: "another scheme", providerID: "aws:///us-east-1a/i-0123", wantErr: "does not start with ibm://"},
		{name: "a missing worker", providerID: "ibm://acc123///c0cluster/", wantErr: "is not of the form"},
		{name: "a missing cluster", providerID: "ibm://acc123////w1", wantErr: "is not of the form"},
		{name: "a missing account", providerID: "ibm:////c0cluster/w1", wantErr: "is not of the form"},
		{name: "one slash too few", providerID: "ibm://acc123//c0cluster/w1", wantErr: "is not of the form"},
		{name: "a further segment", providerID: "ibm://acc123///c0cluster/w1/x", wantErr: "is not of the form"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := WorkerIDOfProviderID(tc.providerID)
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				g.Expect(err.Error()).To(ContainSubstring(tc.providerID), "the error names the provider ID")
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
		})
	}
}

func TestReplaceRequests(t *testing.T) {
	// The CA rotation lane's two checks: CAPIBM's own replaces of an Automatic pool take IBM's update (any reason), and
	// the owner's spec.rollout.after replaces a Manual pool's workers.
	const anyReason, rollout = "with update=true (", "with update=true (RolloutRequested)"
	workers := []string{"w1", "w2", "w10"}

	t.Run("readings are merged and a message is kept once", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		// The first reading sees w1's request; by the last one it has expired, and w2's and w10's are there.
		requests.Record([]string{replaceMessage("w1", "true", "CARotationRequested"), "an unrelated message"}, workers)
		requests.Record([]string{replaceMessage("w1", "true", "CARotationRequested")}, workers)
		requests.Record([]string{replaceMessage("w2", "true", "PatchAvailable"), replaceMessage("w10", "true", "CARotationRequested")}, workers)
		g.Expect(requests).To(Equal(ReplaceRequests{
			"w1":  {replaceMessage("w1", "true", "CARotationRequested")},
			"w2":  {replaceMessage("w2", "true", "PatchAvailable")},
			"w10": {replaceMessage("w10", "true", "CARotationRequested")},
		}), "w1 does not also match w10's message")
		g.Expect(requests.Check(workers, anyReason)).To(Succeed())
		g.Expect(requests.Check(workers, rollout)).To(MatchError(ContainSubstring(`says none of ["`+rollout+`"]`)),
			"none of them was the owner's rollout")
	})

	t.Run("a worker the step did not record is left out", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		requests.Record([]string{replaceMessage("w9", "true", "RolloutRequested")}, workers)
		g.Expect(requests).To(BeEmpty())
	})

	t.Run("a missing worker and an update=false are both named", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		requests.Record([]string{replaceMessage("w1", "true", "RolloutRequested"), replaceMessage("w1", "false", "RolloutRequested"),
			replaceMessage("w10", "true", "RolloutRequested")}, workers)
		err := requests.Check(workers, rollout)
		g.Expect(err).To(MatchError(ContainSubstring(`worker w1: "` + replaceMessage("w1", "false", "RolloutRequested") +
			`" says none of ["` + rollout + `"]`)))
		g.Expect(err).To(MatchError(ContainSubstring("no WorkerReplaceRequested or WorkerRemoveRequested event named worker w2")))
		g.Expect(err.Error()).NotTo(ContainSubstring("worker w10"), "w10's request is fine")
	})

	t.Run("no worker is refused", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(ReplaceRequests{}.Check(nil, rollout)).To(MatchError(ContainSubstring("no worker to check")))
		g.Expect(ReplaceRequests{}.Check(workers)).To(MatchError(ContainSubstring("no text to check")))
	})

	t.Run("a removal by name of the surge path counts with its reason", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		surge := func(worker string) string {
			return "asked IBM to remove worker " + worker + " of pool p1 by name for the rolling update (RolloutRequested)"
		}
		requests.Record([]string{surge("w1"), replaceMessage("w2", "true", "RolloutRequested"), surge("w10")}, workers)
		g.Expect(requests.Check(workers, rollout, "for the rolling update (RolloutRequested)")).To(Succeed())
		g.Expect(requests.Check(workers, rollout)).To(MatchError(ContainSubstring("worker w1")), "a surge removal needs its own text")
	})
}
