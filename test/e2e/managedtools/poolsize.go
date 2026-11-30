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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// This file holds the pure part of the e2e check of a rollout's capacity guarantee: a surge rollout takes a pool from N
// to N+1 workers per zone and back to N, and the Ready Nodes never fall below the desired workers. The lanes sample a
// pool every 15 seconds while a rollout runs, from IBM (the pool's size per zone, and the workers IBM lists per zone
// that it neither lists deleted nor removes) and from the workload cluster (the pool's Nodes that are Ready, and Ready
// and schedulable), and CheckPoolSizeSamples judges the samples afterwards. The providerIDList the steps checked before
// shows only what CAPIBM published; a regression that removed a worker before the surge workers were Ready, or that
// shrank one zone, passed it.

// PoolSizeSample is one observation of a pool during a rollout.
type PoolSizeSample struct {
	// At is when the sample was taken.
	At time.Time
	// SizePerZone is IBM's size per zone of the pool (getWorkerPools sizePerZone).
	SizePerZone int64
	// LivePerZone counts, per zone, the pool's workers IBM lists that it neither lists as deleted nor is removing
	// (deleting, or a delete pending).
	LivePerZone map[string]int64
	// ReadyNodes counts the pool's Nodes whose Ready condition is True; SchedulableReadyNodes those of them that are not
	// cordoned.
	ReadyNodes            int
	SchedulableReadyNodes int
}

// PoolSizeExpectation is what a rollout of a pool must keep.
type PoolSizeExpectation struct {
	// Zones are the pool's zones. Required.
	Zones []string
	// Base is the pool's desired size per zone (the MachinePool's replicas divided by the zones). At least 1.
	Base int64
	// Surge is the workers per zone the strategy adds (status.rollout.maxSurgePerZone, at most the most due workers of a
	// zone); 0 for the in-place path.
	Surge int64
	// MaxUnavailable is status.rollout.maxUnavailable: how far below the desired workers the available ones may go.
	MaxUnavailable int64
}

// CheckPoolSizeSamples returns an error naming every sample that breaks the rollout's capacity guarantee, or nil:
//
//   - IBM's size per zone is Base or Base + Surge in every sample (never another size, so no zone was shrunk or grown
//     twice), at least one sample shows Base + Surge when Surge is above 0 (the surge happened), and the last shows Base
//     (the pool was resized back);
//   - no zone lists more than Base + Surge live workers, and with MaxUnavailable 0 none lists fewer than Base (a worker
//     removed before its zone's new one counted);
//   - the Ready Nodes, and the Ready and schedulable ones, are never fewer than the desired workers (Base x zones) minus
//     MaxUnavailable: a drained victim is cordoned, so the schedulable count proves the new workers took over first.
//
// It is pure.
//
// Parameters:
//   - want is the expectation; see PoolSizeExpectation.
//   - samples are the samples in the order they were taken; at least two.
func CheckPoolSizeSamples(want PoolSizeExpectation, samples []PoolSizeSample) error {
	switch {
	case len(want.Zones) == 0 || want.Base < 1 || want.Surge < 0 || want.MaxUnavailable < 0:
		return fmt.Errorf("the expectation has zones %v, base %d, surge %d and maxUnavailable %d; want zones, a base of at "+
			"least 1, and neither a negative surge nor a negative maxUnavailable", want.Zones, want.Base, want.Surge,
			want.MaxUnavailable)
	case len(samples) < 2:
		return fmt.Errorf("%d samples; a rollout needs at least two to be judged (sample every 15 seconds)", len(samples))
	}
	desired := want.Base * int64(len(want.Zones))
	floor := desired - want.MaxUnavailable
	var problems []string
	surged := false
	for i, s := range samples {
		at := fmt.Sprintf("sample %d (%s)", i, s.At.UTC().Format(time.RFC3339))
		switch s.SizePerZone {
		case want.Base:
		case want.Base + want.Surge:
			surged = true
		default:
			problems = append(problems, fmt.Sprintf("%s: IBM's pool asks for %d workers per zone, neither the base %d nor the "+
				"grown size %d", at, s.SizePerZone, want.Base, want.Base+want.Surge))
		}
		for _, z := range want.Zones {
			live := s.LivePerZone[z]
			if live > want.Base+want.Surge {
				problems = append(problems, fmt.Sprintf("%s: zone %s lists %d live workers, more than %d", at, z, live,
					want.Base+want.Surge))
			}
			if want.MaxUnavailable == 0 && live < want.Base {
				problems = append(problems, fmt.Sprintf("%s: zone %s lists %d live workers, fewer than its %d (maxUnavailable 0)",
					at, z, live, want.Base))
			}
		}
		if int64(s.ReadyNodes) < floor || int64(s.SchedulableReadyNodes) < floor {
			problems = append(problems, fmt.Sprintf("%s: %d Ready Nodes, %d of them schedulable; the rollout must keep at "+
				"least %d (%d desired minus maxUnavailable %d)", at, s.ReadyNodes, s.SchedulableReadyNodes, floor, desired,
				want.MaxUnavailable))
		}
	}
	if want.Surge > 0 && !surged {
		problems = append(problems, fmt.Sprintf("no sample shows IBM's pool at the grown size %d: the rollout did not surge",
			want.Base+want.Surge))
	}
	if last := samples[len(samples)-1]; last.SizePerZone != want.Base {
		problems = append(problems, fmt.Sprintf("the last sample shows IBM's pool at %d workers per zone; the rollout must "+
			"end at its base %d", last.SizePerZone, want.Base))
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(slices.Compact(problems), "; "))
}
