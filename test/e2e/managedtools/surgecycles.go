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
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

// This file holds the pure part of the e2e check that a surge rollout ran in the cycles it should: CAPIBM numbers the
// surge cycles of a rollout (status.disruption.surge.cycle) and names the number in the SurgeCompleted event of each
// cycle that ends with the pool back at its base ("rolling update cycle 2 of pool <pool> is back at 2 workers per zone;
// 0 due workers left") and in the SurgeRequested event of its growth ("... (cycle 2)"). CAPIBM emits SurgeRequested when
// IBM accepted the growth, and when IBM's pool shows a growth whose answer did not say whether IBM took it ("... (cycle
// 2); IBM's pool shows the size, although ..."); a growth whose answer was lost and whose request sent again IBM refused
// before its pool showed the first has none, so the check requires SurgeCompleted for every cycle and reads
// SurgeRequested only for the cycle numbers. A rollout of 2 workers per zone with maxSurge 1 takes two cycles; one that
// took fewer replaced more workers at once than the strategy allows, and one that took more gave a cycle back. A listing
// of the events can miss a cycle (the event recorder combines similar events, and the kind management cluster deletes an
// event after an hour), so the lanes feed the messages from a watch of the events (EventRecord, in events.go) into the
// record (SurgeCycles.Record) and check it at the end (SurgeCycles.Check). The watch's record has each message in the
// form CAPIBM writes it: a combined event's message starts with the recorder's prefix, which the record removes, and
// which Record would not read.

var (
	// surgeRequestedMessage is the message of a SurgeRequested event: the pool, the size asked for, the cycle's number,
	// and, for a growth IBM's pool showed after a lost answer, a note after it.
	surgeRequestedMessage = regexp.MustCompile(`^asked IBM to grow pool (\S+) to \d+ workers per zone for the rolling update ` +
		`of .*? \(cycle (\d+)\)(?:; .+)?$`)
	// surgeCompletedMessage is the message of a SurgeCompleted event: the cycle's number, the pool, the base and the due
	// workers left.
	surgeCompletedMessage = regexp.MustCompile(`^rolling update cycle (\d+) of pool (\S+) is back at \d+ workers per zone; ` +
		`(\d+) due workers left$`)
)

// SurgeCycles are the surge cycles of one pool's rollout that a lane saw in its events: the numbers of the cycles whose
// growth was asked for, and, for each cycle that completed, the fewest due workers it left. A cycle number can appear
// more than once: a cycle that gives its new workers back (IBM failed it) ends without removing a due worker, and the
// next one carries its number again.
type SurgeCycles struct {
	// Pool is the IBM pool name (spec.poolName) whose events count.
	Pool string
	// Requested are the cycle numbers of the SurgeRequested events.
	Requested map[int]bool
	// Completed maps a cycle number of the SurgeCompleted events to the due workers it left.
	Completed map[int]int
	// Unreadable are the messages of those events that do not have their documented form, which Check reports.
	Unreadable []string
}

// NewSurgeCycles returns an empty record for pool.
//
// Parameters:
//   - pool is the IBM pool name whose events count.
func NewSurgeCycles(pool string) *SurgeCycles {
	return &SurgeCycles{Pool: pool, Requested: map[int]bool{}, Completed: map[int]int{}}
}

// Record adds one event: a SurgeRequested or SurgeCompleted event of the pool; any other reason, and the events of other
// pools, are left out. An event of the two reasons whose message does not have the form CAPIBM writes is kept in
// Unreadable, so that a changed message fails Check instead of making the record look empty.
//
// Parameters:
//   - reason is the event's reason.
//   - message is the event's message.
func (c *SurgeCycles) Record(reason, message string) {
	switch reason {
	case managed.EventSurgeRequested:
		m := surgeRequestedMessage.FindStringSubmatch(message)
		if m == nil {
			c.unreadable(reason, message)
			return
		}
		if m[1] == c.Pool {
			c.Requested[atoi(m[2])] = true
		}
	case managed.EventSurgeCompleted:
		m := surgeCompletedMessage.FindStringSubmatch(message)
		if m == nil {
			c.unreadable(reason, message)
			return
		}
		if m[2] != c.Pool {
			return
		}
		cycle, left := atoi(m[1]), atoi(m[3])
		if earlier, seen := c.Completed[cycle]; !seen || left < earlier {
			c.Completed[cycle] = left
		}
	}
}

// unreadable keeps a message that does not have its documented form, once.
func (c *SurgeCycles) unreadable(reason, message string) {
	entry := reason + ": " + message
	if !slices.Contains(c.Unreadable, entry) {
		c.Unreadable = append(c.Unreadable, entry)
	}
}

// atoi parses a number the regular expressions matched as digits; it cannot fail on them.
func atoi(digits string) int {
	n, err := strconv.Atoi(digits)
	if err != nil {
		panic(fmt.Sprintf("%q matched \\d+ but does not parse: %v", digits, err))
	}
	return n
}

// Check returns an error naming what is wrong unless the record shows a rollout of exactly cycles surge cycles: each of
// cycles 1 to cycles completed (SurgeCompleted), no other cycle number in either event, the last one leaving no due
// worker, and no event in another form. A cycle without a SurgeRequested event passes: IBM's answer to its growth can
// have been lost with its request sent again refused before IBM's pool showed the growth, and the pool size samples
// (CheckPoolSizeSamples) prove the growth itself.
//
// Parameters:
//   - cycles is the number of cycles the rollout takes; at least 1.
func (c *SurgeCycles) Check(cycles int) error {
	if cycles < 1 {
		return fmt.Errorf("%d cycles to check; pass the number of cycles the rollout takes, at least 1", cycles)
	}
	var problems []string
	if len(c.Unreadable) > 0 {
		problems = append(problems, "events not in the form CAPIBM writes: "+strings.Join(c.Unreadable, "; "))
	}
	for cycle := 1; cycle <= cycles; cycle++ {
		if _, done := c.Completed[cycle]; !done {
			problems = append(problems, fmt.Sprintf("no SurgeCompleted event of pool %s for cycle %d", c.Pool, cycle))
		}
	}
	seen := map[int]bool{}
	maps.Copy(seen, c.Requested)
	for cycle := range c.Completed {
		seen[cycle] = true
	}
	for _, cycle := range slices.Sorted(maps.Keys(seen)) {
		if cycle < 1 || cycle > cycles {
			problems = append(problems, fmt.Sprintf("pool %s ran cycle %d; the rollout takes %d", c.Pool, cycle, cycles))
		}
	}
	if left, done := c.Completed[cycles]; done && left != 0 {
		problems = append(problems, fmt.Sprintf("the last cycle, %d, of pool %s left %d due workers", cycles, c.Pool, left))
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(slices.Compact(problems), "; "))
}
