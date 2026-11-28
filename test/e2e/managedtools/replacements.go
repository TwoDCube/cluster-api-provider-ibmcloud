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
)

// This file holds the pure part of the CA rotation lane's check of how each worker was replaced: CAPIBM replaced the
// Automatic pool's workers on its own with IBM's update, and the owner's spec.rollout.after replaced the Manual pool's
// worker with it (CAPIBM sends every replace with update=true, and replaces no worker of a Manual pool on its own).
// CAPIBM records one WorkerReplaceRequested event per ReplaceWorker call ("asked IBM to replace worker <id> of pool
// <pool> with update=<flag> (<reason>)"), and the kind management cluster keeps events for kube-apiserver's default
// --event-ttl of one hour, while the replacements of a rotation take up to an hour or more. So the lane records the
// messages on every poll of its waits (ReplaceRequests.Record) instead of reading them once at the end, when the first
// ones may have expired, and checks the record afterwards (ReplaceRequests.Check).

// WorkerIDOfProviderID returns the IBM worker ID that a CAPIBM provider ID ends with: CAPIBM writes
// ibm://<account>///<cluster ID>/<worker ID> into spec.providerIDList. It returns an error naming the provider ID when
// it is not of that form. providerID is one entry of spec.providerIDList.
func WorkerIDOfProviderID(providerID string) (string, error) {
	rest, ok := strings.CutPrefix(providerID, "ibm://")
	if !ok {
		return "", fmt.Errorf("provider ID %q does not start with ibm://; want ibm://<account>///<cluster ID>/<worker ID>", providerID)
	}
	segments := strings.Split(rest, "/")
	if len(segments) != 5 || segments[0] == "" || segments[1] != "" || segments[2] != "" || segments[3] == "" || segments[4] == "" {
		return "", fmt.Errorf("provider ID %q is not of the form ibm://<account>///<cluster ID>/<worker ID>", providerID)
	}
	return segments[4], nil
}

// ReplaceRequests are the WorkerReplaceRequested event messages a lane has seen, by the worker each names. A worker
// whose replace was asked for more than once (a call sent again after a lost answer) has each distinct message once;
// the event recorder folds identical messages into one event with a count.
type ReplaceRequests map[string][]string

// Record adds every message that names one of workers ("worker <id> of pool ") to the worker it names, once. Messages
// that name none of them, for example of a worker the lane did not record before the step, are left out.
//
// Parameters:
//   - messages are the messages of the namespace's WorkerReplaceRequested events of one reading.
//   - workers are the IBM worker IDs the step expects to be replaced.
func (r ReplaceRequests) Record(messages []string, workers []string) {
	for _, message := range messages {
		for _, worker := range workers {
			if strings.Contains(message, "worker "+worker+" of pool ") && !slices.Contains(r[worker], message) {
				r[worker] = append(r[worker], message)
			}
		}
	}
}

// Check returns an error that names every worker without a recorded request and every recorded message that does not
// contain want, or nil when each worker has at least one message and every message of theirs contains want.
//
// Parameters:
//   - workers are the IBM worker IDs the step expects to be replaced; at least one.
//   - want is the text every message must contain, for example "with update=true (RolloutRequested)".
func (r ReplaceRequests) Check(workers []string, want string) error {
	if len(workers) == 0 {
		return errors.New("no worker to check; pass the IBM worker IDs the step expects to be replaced")
	}
	var problems []string
	for _, worker := range slices.Sorted(slices.Values(workers)) {
		messages := r[worker]
		if len(messages) == 0 {
			problems = append(problems, fmt.Sprintf("no WorkerReplaceRequested event named worker %s", worker))
			continue
		}
		for _, message := range messages {
			if !strings.Contains(message, want) {
				problems = append(problems, fmt.Sprintf("worker %s: %q does not say %q", worker, message, want))
			}
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}
