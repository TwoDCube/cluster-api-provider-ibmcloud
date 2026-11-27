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

// replaceMessage is CAPIBM's WorkerReplaceRequested message for a worker of pool p1 (the form the pool scope's tests
// pin: pkg/cloud/scope/managed TestMachinePoolScopeRolloutUpdateFlag).
func replaceMessage(worker, flag string) string {
	return "asked IBM to replace worker " + worker + " of pool p1 with update=" + flag + " (CARotationRequested)"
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
	const want = "with update=false (CARotationRequested)"
	workers := []string{"w1", "w2", "w10"}

	t.Run("readings are merged and a message is kept once", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		// The first reading sees w1's request; by the last one it has expired, and w2's and w10's are there.
		requests.Record([]string{replaceMessage("w1", "false"), "an unrelated message"}, workers)
		requests.Record([]string{replaceMessage("w1", "false")}, workers)
		requests.Record([]string{replaceMessage("w2", "false"), replaceMessage("w10", "false")}, workers)
		g.Expect(requests).To(Equal(ReplaceRequests{
			"w1":  {replaceMessage("w1", "false")},
			"w2":  {replaceMessage("w2", "false")},
			"w10": {replaceMessage("w10", "false")},
		}), "w1 does not also match w10's message")
		g.Expect(requests.Check(workers, want)).To(Succeed())
	})

	t.Run("a worker the step did not record is left out", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		requests.Record([]string{replaceMessage("w9", "true")}, workers)
		g.Expect(requests).To(BeEmpty())
	})

	t.Run("a missing worker and an update=true are both named", func(t *testing.T) {
		g := NewWithT(t)
		requests := ReplaceRequests{}
		requests.Record([]string{replaceMessage("w1", "false"), replaceMessage("w1", "true"), replaceMessage("w10", "false")}, workers)
		err := requests.Check(workers, want)
		g.Expect(err).To(MatchError(ContainSubstring(`worker w1: "` + replaceMessage("w1", "true") + `" does not say "` + want + `"`)))
		g.Expect(err).To(MatchError(ContainSubstring("no WorkerReplaceRequested event named worker w2")))
		g.Expect(err.Error()).NotTo(ContainSubstring("worker w10"), "w10's request is fine")
	})

	t.Run("no worker is refused", func(t *testing.T) {
		g := NewWithT(t)
		g.Expect(ReplaceRequests{}.Check(nil, want)).To(MatchError(ContainSubstring("no worker to check")))
	})
}
