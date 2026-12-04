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
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// This file holds the lanes' record of CAPIBM's events, which every check that reads what an event said takes its
// messages from (ReplaceRequests, SurgeCycles). The lanes used to list the namespace's events on every poll of their
// waits, which misses messages for two reasons:
//
//   - The event recorder that controller-runtime gives CAPIBM's controllers (client-go's tools/record with its default
//     correlator) combines similar events. For one object, one reason and one source, it writes the first 9 distinct
//     messages as events of their own; the 10th distinct message, while the previous similar event is less than 10
//     minutes old, becomes an event of its own whose message reads "(combined from similar events): <message>", and
//     every later distinct message overwrites that event's message (EventAggregator with defaultAggregateMaxEvents 10
//     and defaultAggregateIntervalInSeconds 600, k8s.io/client-go v0.36 tools/record/events_cache.go). A rollout emits
//     one WorkerReplaceRequested or WorkerRemoveRequested message per worker, minutes apart, so from its 10th worker on
//     a message lives only until the next one. In the IKS lane's runs on IBM Cloud of 2026-12-04 an in-place batch of
//     two sent its two replaces 0.6 seconds apart, the first one's message was overwritten before any listing saw it,
//     and the lane's two-at-a-time step failed on a worker CAPIBM had replaced correctly.
//   - kube-apiserver deletes an event after --event-ttl, one hour by default (also the kind management cluster's),
//     while a rollout or a CA rotation can take longer.
//
// A watch delivers every write of an Event, so WatchEvents records each message an event held, also one overwritten
// a moment later, and the record keeps it after the event expired. The record strips the combining prefix, so that the
// checks read every message in the form CAPIBM writes it.

// combinedPrefix is the text client-go's event aggregator puts before the message of an event that combines similar
// events (EventAggregatorByReasonMessageFunc, k8s.io/client-go tools/record/events_cache.go). The tests pin it against
// client-go's own recorder, so that a changed prefix fails them instead of reaching the checks.
const combinedPrefix = "(combined from similar events): "

// EventEntry is one message of an EventRecord.
type EventEntry struct {
	// Reason is the reason of the event that held the message, for example WorkerReplaceRequested.
	Reason string
	// Message is the event's message as CAPIBM wrote it, without the prefix of a combined event.
	Message string
}

// EventRecord is the record of every message that the Events of one namespace held while a watch fed it (WatchEvents):
// each reason and message once, in the order first seen. It is safe for concurrent use: the watch writes it while the
// lane reads it. Create it with NewEventRecord.
type EventRecord struct {
	mu            sync.Mutex
	entries       []EventEntry
	seen          map[EventEntry]bool
	interruptions []string
}

// NewEventRecord returns an empty record.
func NewEventRecord() *EventRecord {
	return &EventRecord{seen: map[EventEntry]bool{}}
}

// Observe adds the reason and message of event, once: a message the record holds already under the same reason, for
// example from an earlier version of the same event or from the second of two events with the same message, is not
// added again. The prefix of a combined event is removed first. A nil event is ignored.
//
// Parameters:
//   - event is one version of an Event, as the watch delivered it.
func (r *EventRecord) Observe(event *corev1.Event) {
	if event == nil {
		return
	}
	entry := EventEntry{Reason: event.Reason, Message: strings.TrimPrefix(event.Message, combinedPrefix)}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen[entry] {
		return
	}
	r.seen[entry] = true
	r.entries = append(r.entries, entry)
}

// Entries returns a copy of the record's entries, in the order first seen.
func (r *EventRecord) Entries() []EventEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.entries)
}

// Messages returns the messages of the entries whose reason is one of reasons, in the order first seen; with no reason,
// none.
//
// Parameters:
//   - reasons are the event reasons whose messages are wanted, for example WorkerReplaceRequested.
func (r *EventRecord) Messages(reasons ...string) []string {
	var messages []string
	for _, entry := range r.Entries() {
		if slices.Contains(reasons, entry.Reason) {
			messages = append(messages, entry.Message)
		}
	}
	return messages
}

// Interruptions returns the errors the watch reported, each with its time, in order. The watch resumes after an error,
// but when it has to list the events again, a message that an event held only in between is not in the record; a check
// that misses a message names them, so that such a gap is not taken for a defect of CAPIBM.
func (r *EventRecord) Interruptions() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.interruptions)
}

// WatchErrorsText returns Interruptions for a failure message: "no watch error", or "watch errors: " and each error
// with its time.
func (r *EventRecord) WatchErrorsText() string {
	interruptions := r.Interruptions()
	if len(interruptions) == 0 {
		return "no watch error"
	}
	return "watch errors: " + strings.Join(interruptions, "; ")
}

// interrupted keeps one error of the watch.
func (r *EventRecord) interrupted(at time.Time, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.interruptions = append(r.interruptions, at.UTC().Format(time.RFC3339)+": "+err.Error())
}

// WatchEvents starts a watch of the Events of namespace that feeds record until ctx ends or stop is called, and
// returns once record holds the events the namespace has now (the watch's first listing), so that the caller's next
// action is recorded in full. It returns an error, and leaves no watch running, when an argument is missing or the
// first listing does not complete within syncTimeout.
//
// The watch is client-go's informer of core/v1 Events, the kind CAPIBM records: it hands every creation and every
// change of an Event to record (Observe), in order, and after a broken connection it resumes from the last version it
// saw, so that nothing is lost. Only when it has to list the events again (the API server no longer holds the version
// it would resume from) can a message that an event held only in between be missing; the watch's errors are kept in
// record (Interruptions).
//
// Parameters:
//   - ctx bounds the watch: it runs until ctx ends.
//   - client is a clientset of the management cluster. The informer takes the clientset rather than its core/v1 part,
//     because client-go asks the clientset whether it can stream the first listing (a fake clientset cannot).
//   - namespace is the namespace of the events, the lane's; required, because an empty namespace would watch the
//     events of every namespace.
//   - record receives the messages; required.
//   - syncTimeout is how long the first listing may take; positive.
//
// stop ends the watch and returns once it has ended, so that record no longer changes; it may be called more than once.
func WatchEvents(ctx context.Context, client kubernetes.Interface, namespace string, record *EventRecord,
	syncTimeout time.Duration) (stop func(), err error) {
	var problems []string
	if client == nil {
		problems = append(problems, "no client; pass a clientset of the management cluster")
	}
	if namespace == "" {
		problems = append(problems, "no namespace; pass the lane's namespace (an empty one would watch every namespace)")
	}
	if record == nil {
		problems = append(problems, "no record; pass one from NewEventRecord")
	}
	if syncTimeout <= 0 {
		problems = append(problems, fmt.Sprintf("sync timeout %s; pass how long the first listing may take, more than 0", syncTimeout))
	}
	if len(problems) > 0 {
		return nil, errors.New("watching events: " + strings.Join(problems, "; "))
	}

	// No resync: a resync hands the same versions to the handler again, which adds nothing to the record.
	informer := coreinformers.NewFilteredEventInformer(client, namespace, 0, cache.Indexers{}, nil)
	observe := func(obj any) {
		if event, ok := obj.(*corev1.Event); ok {
			record.Observe(event)
		}
	}
	// Every version counts, the first listing's included: an update can carry the next message of a combined event.
	registration, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    observe,
		UpdateFunc: func(_, obj any) { observe(obj) },
	})
	if err != nil {
		return nil, fmt.Errorf("watching the Events of namespace %s: %w", namespace, err)
	}
	if err := informer.SetWatchErrorHandlerWithContext(func(ctx context.Context, r *cache.Reflector, err error) {
		// io.EOF is a watch the API server closed normally; the informer resumes it without a gap.
		if !errors.Is(err, io.EOF) {
			record.interrupted(time.Now(), err)
		}
		cache.DefaultWatchErrorHandler(ctx, r, err)
	}); err != nil {
		return nil, fmt.Errorf("watching the Events of namespace %s: %w", namespace, err)
	}

	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		informer.RunWithContext(watchCtx)
	}()
	stop = func() {
		cancel()
		<-done
	}
	timer := time.NewTimer(syncTimeout)
	defer timer.Stop()
	select {
	case <-registration.HasSyncedChecker().Done():
		return stop, nil
	case <-timer.C:
		stop()
		return nil, fmt.Errorf("the first listing of the Events of namespace %s did not complete within %s (%s)",
			namespace, syncTimeout, record.WatchErrorsText())
	case <-ctx.Done():
		stop()
		return nil, fmt.Errorf("watching the Events of namespace %s: %w", namespace, context.Cause(ctx))
	}
}
