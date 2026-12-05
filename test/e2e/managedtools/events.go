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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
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
//     and defaultAggregateIntervalInSeconds 600, k8s.io/client-go v0.36 tools/record/events_cache.go). CAPIBM's
//     manager, deployed with --leader-elect, hands every event to two writers that each combine on their own
//     (controller-runtime v0.24 starts a second one on the broadcaster that cmd/main.go passes once the leader election
//     records its first event), so there are two such combined events, both with the latest message; the record keeps
//     it once. A rollout emits one WorkerReplaceRequested or WorkerRemoveRequested message per worker, minutes apart,
//     and the count goes on across rollouts as long as each message comes less than 10 minutes after the one before:
//     from the 10th such message about a pool on, a message lives only until the next one, so a rollout that directly
//     follows another of 6 workers is hit from its 4th worker on. In the IKS lane's runs on IBM Cloud of 2026-12-04 the
//     second in-place rollout's batch of two sent its two replaces (the pool's 11th and 12th such messages) 0.6
//     seconds apart, the first one's message was overwritten before any listing saw it, and the lane's two-at-a-time
//     step failed on a worker CAPIBM had replaced correctly.
//   - kube-apiserver deletes an event after --event-ttl, one hour by default (also the kind management cluster's),
//     while a rollout or a CA rotation can take longer.
//
// A watch delivers every write of an Event, so WatchEvents records each message an event held, also one overwritten
// a moment later, and the record keeps it after the event expired. The record strips the combining prefix, so that the
// checks read every message in the form CAPIBM writes it. The one gap a watch has is a listing again, when it cannot
// resume where it broke off (WatchEvents); the record names every such listing (Interruptions).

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

// Interruptions returns, each with its time and in order, what may have left a gap in the record: every time the watch
// listed the events again after its first listing because it could not resume where it broke off (WatchEvents), and
// every error that client-go hands to the watch's error handler, but for an end of file (WatchEvents); the informer
// lists again after each such error. A streamed listing is named as soon as its request opens, so one whose stream then
// fails is named along with the listing that follows it (eventsListWatch). A listing shows each event as it is then,
// so a message that an event held only between the last change the watch delivered and that listing is not in the
// record. Not every failed request is here: client-go handles some failed calls itself, without the handler
// (eventsListWatch says which), and after each of them it either resumes the watch without a gap or lists again, and
// that listing is here. A check that misses a message names the interruptions (WatchErrorsText), so that such a gap is
// not taken for a defect of CAPIBM.
func (r *EventRecord) Interruptions() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.interruptions)
}

// WatchErrorsText returns Interruptions for a failure message: "no watch error", or "watch errors: " and each
// interruption with its time. Each interruption is an error of the watch or a listing again, which client-go makes only
// after one. "no watch error" means that the watch did not list again and that no error reached its error handler, not
// that every request of the watch succeeded: client-go retries a watch request refused at connect time or answered
// 429 itself and resumes the watch without a gap (eventsListWatch).
func (r *EventRecord) WatchErrorsText() string {
	interruptions := r.Interruptions()
	if len(interruptions) == 0 {
		return "no watch error"
	}
	return "watch errors: " + strings.Join(interruptions, "; ")
}

// interrupted keeps one interruption of the watch: an error, or a listing again.
func (r *EventRecord) interrupted(at time.Time, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.interruptions = append(r.interruptions, at.UTC().Format(time.RFC3339)+": "+err.Error())
}

// eventsListWatch returns the list and watch calls of the Events of namespace for the informer of WatchEvents: the
// calls client-go's generated Event informer makes (k8s.io/client-go informers/core/v1 NewEventInformerWithOptions),
// which in addition keep in record every listing once listedOnce reports true, as an interruption.
//
// client-go's informer lists the events first and then watches them from the version of that listing. What it does
// when a watch ends or a call fails (k8s.io/client-go v0.36 tools/cache/reflector.go: Reflector's
// ListAndWatchWithContext, watch, list and watchList, and isWatchErrorRetriable):
//   - A watch that ends when its request times out (after 5 to 10 minutes) or its connection is closed or reset (an end
//     of file, a reset, or the API server's GOAWAY: k8s.io/apimachinery util/net IsProbableEOF), a watch request
//     refused at connect time or answered 429, and a watch that ends with a 429 inside its stream: it resumes from the
//     version of the last change it saw (after a backoff for a refusal or a 429), and nothing is lost. None of these
//     reaches the watch error handler.
//   - Any other failed watch request: its error reaches the watch error handler, and the informer lists again.
//   - A watch that ends with any other error inside its stream, or that closes within a second without delivering
//     anything: the informer lists again, and the watch error handler sees nothing (Reflector.watch returns nil).
//     kube-apiserver ends a watch with an error inside its stream when the version to resume from was compacted (410
//     Expired; it compacts its history every 5 minutes by default, so a watch of a namespace that had no change for
//     longer than that can meet it when its request times out), and on an internal error, which an informer does not
//     retry. Over HTTP/2, which client-go speaks with kube-apiserver, a connection that stops answering (a network
//     partition, a host that is gone) ends a watch the same way: client-go's HTTP/2 health check
//     (k8s.io/apimachinery util/net with golang.org/x/net http2: a ping after 30 seconds without a frame, given up
//     after 15 more) closes it with "http2: client connection lost", which is neither an end of file nor a timeout, so
//     the watch's stream decoder (k8s.io/apimachinery watch StreamWatcher) passes it on as a 500 inside the stream; so
//     does any other such stream error, for example an HTTP/2 stream reset. A watch that closes at once is how
//     client-go's REST client answers a watch request whose connection ended or timed out before the response
//     (k8s.io/client-go v0.36 rest/request.go, Request.Watch), not with an error.
//   - A listing that fails: client-go repeats a list request answered 410 Expired or "too large resource version" once,
//     from the latest version, and repeats a streamed listing that fails that way, is refused at connect time or is
//     answered 429; it falls back from any other failed streamed listing to a list request. Only a list request that
//     still fails hands its error to the watch error handler, and the informer then lists again.
//
// Only the listing itself shows that the record may have a gap, so these calls record each one: a list request that
// succeeds without a continue token (the later pages of a listing are part of it), and a watch that sends the initial
// events (sendInitialEvents, client-go's streamed listing, its default against kube-apiserver) as soon as its request
// opens, before its stream has delivered the listing. If that stream fails before the bookmark that ends the initial
// events, client-go repeats the streamed listing or falls back to a list request, and that listing is recorded too:
// two entries for one listing again (accepted: both name the same gap, and the calls need not follow the stream). A
// watch that resumes is no listing. A request that fails is no listing either: after it client-go resumes or lists,
// and that listing is recorded.
//
// Parameters:
//   - client is the clientset of the management cluster.
//   - namespace is the namespace of the events.
//   - record receives the listings again, as interruptions.
//   - listedOnce reports whether the informer's first listing is done; a listing until then is the first one, no gap.
func eventsListWatch(client kubernetes.Interface, namespace string, record *EventRecord,
	listedOnce func() bool) *cache.ListWatch {
	listedAgain := func(how string) {
		if listedOnce() {
			record.interrupted(time.Now(), fmt.Errorf("the watch could not resume and listed the events again (%s); a message "+
				"that an event held only between the last change the watch delivered and this listing may be missing", how))
		}
	}
	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			list, err := client.CoreV1().Events(namespace).List(ctx, options)
			if err == nil && options.Continue == "" {
				listedAgain("a list request")
			}
			return list, err
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			w, err := client.CoreV1().Events(namespace).Watch(ctx, options)
			if err == nil && ptr.Deref(options.SendInitialEvents, false) {
				listedAgain("a streamed listing")
			}
			return w, err
		},
	}
}

// WatchEvents starts a watch of the Events of namespace that feeds record until ctx ends or stop is called, and
// returns once record holds the events the namespace has now (the watch's first listing), so that the caller's next
// action is recorded in full. It returns an error, and leaves no watch running, when an argument is missing or the
// first listing does not complete within syncTimeout.
//
// The watch is client-go's informer of core/v1 Events, the kind CAPIBM records: it hands every creation and every
// change of an Event to record (Observe), in order. After a timed-out request or a connection that was closed or reset
// it resumes from the last version it saw, so that nothing is lost; after a connection that stopped answering it lists
// the events again (eventsListWatch). Only when it cannot resume and lists the events again (after such a connection,
// or when the API server no longer holds the version it would resume from: 410 Expired, which kube-apiserver sends
// inside the watch's stream) can a message that an event held only in between be missing. record keeps every
// such listing and every error that reaches client-go's watch error handler but for an end of file (Interruptions;
// eventsListWatch says which failed calls client-go handles itself without the handler, and why the listings are taken
// from the list and watch calls rather than from the handler, which never sees an error inside a stream).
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

	// The informer client-go's generated Event informer builds (NewEventInformerWithOptions), with list and watch calls
	// that record every listing after the first (eventsListWatch). ToListWatcherWithWatchListSemantics asks the clientset
	// whether it streams its listings, as the generated informer does. No resync (the zero options): a resync hands the
	// same versions to the handler again, which adds nothing to the record. listedOnce reads informer, which is set
	// before the informer runs and so before any list or watch call.
	var informer cache.SharedIndexInformer
	listedOnce := func() bool { return informer.HasSynced() }
	informer = cache.NewSharedIndexInformerWithOptions(
		cache.ToListWatcherWithWatchListSemantics(eventsListWatch(client, namespace, record, listedOnce), client),
		&corev1.Event{}, cache.SharedIndexInformerOptions{})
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
		// An end of file (io.EOF, bare or wrapped: a request whose connection closed) is not kept as an error, as
		// client-go's DefaultWatchErrorHandler takes a bare one for a watch closed normally. The informer does not resume
		// after it all the same: it lists again after every error that reaches this handler, and eventsListWatch records
		// that listing, so a gap after an end of file is named too.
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
