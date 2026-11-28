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
	"time"

	. "github.com/onsi/gomega"
)

// poolSample is a sample of a 3-zone pool with every zone at live workers and the Node counts.
func poolSample(size, live int64, ready, schedulable int) PoolSizeSample {
	return PoolSizeSample{At: time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC), SizePerZone: size,
		LivePerZone: map[string]int64{"z1": live, "z2": live, "z3": live}, ReadyNodes: ready, SchedulableReadyNodes: schedulable}
}

// TestCheckPoolSizeSamples is the decision table of the rollout capacity check: a default surge of a 3-zone pool of
// 1 worker per zone (N -> N+1 -> N, never below 3 Ready and schedulable Nodes), the in-place path (never above the
// base, never below the desired workers minus maxUnavailable), and the regressions it exists to catch.
func TestCheckPoolSizeSamples(t *testing.T) {
	zones := []string{"z1", "z2", "z3"}
	surge := PoolSizeExpectation{Zones: zones, Base: 1, Surge: 1}
	inPlace := PoolSizeExpectation{Zones: zones, Base: 1, MaxUnavailable: 1}
	// A surge cycle: before, grown and provisioning, grown and Ready, victims cordoned, victims removed, resized back.
	surgeCycle := []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(2, 2, 3, 3), poolSample(2, 2, 6, 6),
		poolSample(2, 2, 6, 3), poolSample(2, 1, 3, 3), poolSample(1, 1, 3, 3)}
	testCases := []struct {
		name    string
		want    PoolSizeExpectation
		samples func() []PoolSizeSample
		wantErr string
	}{
		{name: "a surge cycle keeps every guarantee", want: surge, samples: func() []PoolSizeSample { return surgeCycle }},
		{name: "an in-place rollout never above the base, one worker short at most", want: inPlace,
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(1, 1, 2, 2), poolSample(1, 1, 3, 3)}
			}},
		{name: "a victim removed before the new workers were Ready", want: surge, wantErr: "1 Ready Nodes, 1 of them schedulable",
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(2, 2, 1, 1), poolSample(1, 1, 3, 3)}
			}},
		{name: "a victim cordoned before the new workers were Ready", want: surge, wantErr: "2 of them schedulable",
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(2, 2, 3, 2), poolSample(1, 1, 3, 3)}
			}},
		{name: "one zone shrunk below its base", want: surge, wantErr: "zone z2 lists 0 live workers, fewer than its 1",
			samples: func() []PoolSizeSample {
				shrunk := poolSample(2, 2, 5, 5)
				shrunk.LivePerZone["z2"] = 0
				return []PoolSizeSample{poolSample(1, 1, 3, 3), shrunk, poolSample(1, 1, 3, 3)}
			}},
		{name: "a pool grown twice", want: surge, wantErr: "asks for 3 workers per zone",
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(3, 3, 9, 9), poolSample(1, 1, 3, 3)}
			}},
		{name: "a zone with more workers than the grown size", want: surge, wantErr: "zone z1 lists 3 live workers, more than 2",
			samples: func() []PoolSizeSample {
				more := poolSample(2, 2, 7, 7)
				more.LivePerZone["z1"] = 3
				return []PoolSizeSample{poolSample(1, 1, 3, 3), more, poolSample(1, 1, 3, 3)}
			}},
		{name: "no surge seen", want: surge, wantErr: "did not surge",
			samples: func() []PoolSizeSample { return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(1, 1, 3, 3)} }},
		{name: "not resized back", want: surge, wantErr: "must end at its base 1",
			samples: func() []PoolSizeSample { return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(2, 2, 6, 6)} }},
		{name: "an in-place rollout that grew the pool", want: inPlace, wantErr: "neither the base 1 nor the grown size 1",
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(2, 2, 4, 4), poolSample(1, 1, 3, 3)}
			}},
		{name: "an in-place rollout two workers short", want: inPlace, wantErr: "the rollout must keep at least 2",
			samples: func() []PoolSizeSample {
				return []PoolSizeSample{poolSample(1, 1, 3, 3), poolSample(1, 1, 1, 1), poolSample(1, 1, 3, 3)}
			}},
		{name: "too few samples", want: surge, wantErr: "at least two",
			samples: func() []PoolSizeSample { return surgeCycle[:1] }},
		{name: "no zones", want: PoolSizeExpectation{Base: 1}, wantErr: "want zones",
			samples: func() []PoolSizeSample { return surgeCycle }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			err := CheckPoolSizeSamples(tc.want, tc.samples())
			if tc.wantErr == "" {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
		})
	}
}
