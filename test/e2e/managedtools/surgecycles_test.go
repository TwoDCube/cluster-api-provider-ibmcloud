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

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

// surgeRequested and surgeCompleted are the messages CAPIBM writes for pool default (machinepool_surge.go).
func surgeRequested(cycle string) string {
	return "asked IBM to grow pool default to 3 workers per zone for the rolling update of workers kube-a, kube-b and 4 more (cycle " +
		cycle + ")"
}

func surgeCompleted(cycle, left string) string {
	return "rolling update cycle " + cycle + " of pool default is back at 2 workers per zone; " + left + " due workers left"
}

// TestSurgeCycles checks the record of a rollout's surge cycles: the two-cycle rollout of the rollout part passes, also
// with a cycle that gave its new workers back and ran again under its number, with events read more than once, with a
// SurgeRequested event of a growth IBM's pool showed after a lost answer, and with a cycle that has no SurgeRequested
// event at all (its growth's answer lost and the request sent again refused); a rollout that took fewer or more cycles,
// was numbered from 1 again, left due workers, or whose events changed form fails, naming why; and the events of
// another pool or another reason are left out.
func TestSurgeCycles(t *testing.T) {
	twoCycles := [][2]string{
		{managed.EventSurgeRequested, surgeRequested("1")},
		{managed.EventSurgeCompleted, surgeCompleted("1", "3")},
		{managed.EventSurgeRequested, surgeRequested("2")},
		{managed.EventSurgeCompleted, surgeCompleted("2", "0")},
	}
	testCases := []struct {
		name    string
		events  [][2]string
		cycles  int
		wantErr []string
	}{
		{name: "two cycles", events: twoCycles, cycles: 2},
		{name: "every event read twice (two polls)", events: append(append([][2]string{}, twoCycles...), twoCycles...), cycles: 2},
		{name: "a cycle given back runs again under its number", events: append([][2]string{
			{managed.EventSurgeRequested, surgeRequested("1")},
			{managed.EventSurgeCompleted, surgeCompleted("1", "6")},
		}, twoCycles...), cycles: 2},
		{name: "another pool's and another reason's events are left out", events: append([][2]string{
			{managed.EventSurgeRequested, "asked IBM to grow pool extra to 2 workers per zone for the rolling update of workers kube-x (cycle 3)"},
			{managed.EventSurgeCompleted, "rolling update cycle 3 of pool extra is back at 1 workers per zone; 0 due workers left"},
			{managed.EventWorkerRemoveRequested, "asked IBM to remove worker kube-a of pool default by name for the rolling update (RolloutRequested)"},
		}, twoCycles...), cycles: 2},
		{name: "one cycle where two were due", events: twoCycles[:2], cycles: 2,
			wantErr: []string{"no SurgeCompleted event of pool default for cycle 2"}},
		{name: "a growth IBM's pool showed after a lost answer names its cycle", events: [][2]string{
			{managed.EventSurgeRequested, surgeRequested("1") + "; IBM's pool shows the size, although IBM's answer did not " +
				"say whether it took the request (HTTP 500, code E0000: Internal error)"},
			{managed.EventSurgeCompleted, surgeCompleted("1", "3")},
			{managed.EventSurgeRequested, surgeRequested("2")},
			{managed.EventSurgeCompleted, surgeCompleted("2", "0")},
		}, cycles: 2},
		{name: "a cycle without SurgeRequested (lost answer, request sent again refused) passes on SurgeCompleted",
			events: [][2]string{
				{managed.EventSurgeCompleted, surgeCompleted("1", "3")},
				{managed.EventSurgeRequested, surgeRequested("2")},
				{managed.EventSurgeCompleted, surgeCompleted("2", "0")},
			}, cycles: 2},
		{name: "a cycle requested whose number is out of the rollout's", events: append(append([][2]string{}, twoCycles...),
			[2]string{managed.EventSurgeRequested, surgeRequested("3") + "; IBM's pool shows the size, although ..."}), cycles: 2,
			wantErr: []string{"pool default ran cycle 3; the rollout takes 2"}},
		{name: "a rollout renumbered from 1 again lacks its second cycle", events: [][2]string{
			{managed.EventSurgeRequested, surgeRequested("1")}, {managed.EventSurgeCompleted, surgeCompleted("1", "3")},
			{managed.EventSurgeRequested, surgeRequested("1")}, {managed.EventSurgeCompleted, surgeCompleted("1", "0")},
		}, cycles: 2, wantErr: []string{"no SurgeCompleted event of pool default for cycle 2"}},
		{name: "a third cycle", events: append(append([][2]string{}, twoCycles...),
			[2]string{managed.EventSurgeRequested, surgeRequested("3")}), cycles: 2,
			wantErr: []string{"pool default ran cycle 3; the rollout takes 2"}},
		{name: "the last cycle left due workers", events: [][2]string{
			{managed.EventSurgeRequested, surgeRequested("1")}, {managed.EventSurgeCompleted, surgeCompleted("1", "2")},
		}, cycles: 1, wantErr: []string{"the last cycle, 1, of pool default left 2 due workers"}},
		{name: "a message in another form", events: append(append([][2]string{}, twoCycles...),
			[2]string{managed.EventSurgeCompleted, "rolling update cycle of pool default is back at 2 workers per zone"}), cycles: 2,
			wantErr: []string{"events not in the form CAPIBM writes: SurgeCompleted: rolling update cycle of pool default"}},
		{name: "no events at all", cycles: 1,
			wantErr: []string{"no SurgeCompleted event of pool default for cycle 1"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			record := NewSurgeCycles("default")
			for _, event := range tc.events {
				record.Record(event[0], event[1])
			}
			err := record.Check(tc.cycles)
			if len(tc.wantErr) == 0 {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			g.Expect(err).To(HaveOccurred())
			for _, want := range tc.wantErr {
				g.Expect(err.Error()).To(ContainSubstring(want))
			}
		})
	}
	t.Run("a cycle count below 1 is refused", func(t *testing.T) {
		NewWithT(t).Expect(NewSurgeCycles("default").Check(0)).To(MatchError(ContainSubstring("at least 1")))
	})
	t.Run("a zero record checks without a panic", func(t *testing.T) {
		NewWithT(t).Expect((&SurgeCycles{Pool: "default"}).Check(1)).To(MatchError(ContainSubstring("cycle 1")))
	})
}
