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
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

// eventsNamespace is the namespace of the tests' events, the lane's in the e2e.
const eventsNamespace = "managed-iks-ns"

// watchedClientset returns a fake clientset and a channel that receives a value each time a watch of its Events starts.
// A test creates its events only once the watch has started: unlike an API server, the fake does not replay to a
// watch what happened between the informer's listing and the watch.
func watchedClientset() (*fake.Clientset, <-chan struct{}) {
	client := fake.NewClientset()
	watching := make(chan struct{}, 16)
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		var options metav1.ListOptions
		if watchAction, ok := action.(clienttesting.WatchActionImpl); ok {
			options = watchAction.ListOptions
		}
		w, err := client.Tracker().Watch(action.GetResource(), action.GetNamespace(), options)
		if err != nil {
			return false, nil, err
		}
		select {
		case watching <- struct{}{}:
		default:
		}
		return true, w, nil
	})
	return client, watching
}

// poolRecorder returns client-go's event recorder with its default correlator, writing to client, as controller-runtime
// gives it to CAPIBM's pool controller, and the pool object its events are about. The broadcaster is shut down when the
// test ends.
func poolRecorder(t *testing.T, g Gomega, client *fake.Clientset) (record.EventRecorder, *infrav1.IBMCloudManagedMachinePool) {
	t.Helper()
	scheme := runtime.NewScheme()
	g.Expect(infrav1.AddToScheme(scheme)).To(Succeed())
	broadcaster := record.NewBroadcaster()
	t.Cleanup(broadcaster.Shutdown)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: client.CoreV1().Events("")})
	recorder := broadcaster.NewRecorder(scheme, corev1.EventSource{Component: "ibmcloudmanagedmachinepool-controller"})
	pool := &infrav1.IBMCloudManagedMachinePool{ObjectMeta: metav1.ObjectMeta{Namespace: eventsNamespace,
		Name: "managed-cluster-capi-tst-iks-default", UID: "8c1b7a42-0000-4000-8000-000000000001"}}
	return recorder, pool
}

// startWatch starts WatchEvents on client's events of eventsNamespace, stops it when the test ends, and waits until the
// watch has started.
func startWatch(t *testing.T, g Gomega, client *fake.Clientset, watching <-chan struct{}) *EventRecord {
	t.Helper()
	events := NewEventRecord()
	stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(stop)
	g.Eventually(watching, 10*time.Second).Should(Receive(), "the watch of the events started")
	return events
}

// listedMessages returns the messages of the Events of eventsNamespace with reason, read with one listing, as the lanes
// read them before the watch.
func listedMessages(g Gomega, client *fake.Clientset, reason string) []string {
	list, err := client.CoreV1().Events(eventsNamespace).List(context.Background(), metav1.ListOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	var messages []string
	for _, event := range list.Items {
		if event.Reason == reason {
			messages = append(messages, event.Message)
		}
	}
	return messages
}

func TestEventRecord(t *testing.T) {
	event := func(reason, message string) *corev1.Event { return &corev1.Event{Reason: reason, Message: message} }

	t.Run("each reason and message once, in the order first seen", func(t *testing.T) {
		g := NewWithT(t)
		events := NewEventRecord()
		events.Observe(event("WorkerReplaceRequested", "w2"))
		events.Observe(event("DrainCompleted", "w2"))
		events.Observe(event("WorkerReplaceRequested", "w1"))
		events.Observe(event("WorkerReplaceRequested", "w2"))
		events.Observe(nil)
		g.Expect(events.Entries()).To(Equal([]EventEntry{
			{Reason: "WorkerReplaceRequested", Message: "w2"},
			{Reason: "DrainCompleted", Message: "w2"},
			{Reason: "WorkerReplaceRequested", Message: "w1"},
		}), "the same message under another reason is another entry; a nil event is ignored")
		g.Expect(events.Messages("WorkerReplaceRequested")).To(Equal([]string{"w2", "w1"}))
		g.Expect(events.Messages("WorkerReplaceRequested", "DrainCompleted")).To(Equal([]string{"w2", "w2", "w1"}))
		g.Expect(events.Messages()).To(BeEmpty(), "no reason, no message")
	})

	t.Run("a combined event's message is recorded as CAPIBM wrote it", func(t *testing.T) {
		g := NewWithT(t)
		events := NewEventRecord()
		events.Observe(event("WorkerReplaceRequested", "w1"))
		events.Observe(event("WorkerReplaceRequested", "(combined from similar events): w1"))
		events.Observe(event("WorkerReplaceRequested", "(combined from similar events): w2"))
		events.Observe(event("WorkerReplaceRequested", "w3 (combined from similar events): x"))
		g.Expect(events.Messages("WorkerReplaceRequested")).To(Equal([]string{"w1", "w2", "w3 (combined from similar events): x"}),
			"only a leading prefix is the recorder's")
	})

	t.Run("Entries returns a copy", func(t *testing.T) {
		g := NewWithT(t)
		events := NewEventRecord()
		events.Observe(event("WorkerReplaceRequested", "w1"))
		entries := events.Entries()
		entries[0].Message = "changed"
		g.Expect(events.Messages("WorkerReplaceRequested")).To(Equal([]string{"w1"}))
	})

	t.Run("watch errors in a failure message", func(t *testing.T) {
		g := NewWithT(t)
		events := NewEventRecord()
		g.Expect(events.WatchErrorsText()).To(Equal("no watch error"))
		events.interrupted(time.Date(2026, 12, 4, 12, 1, 28, 0, time.UTC), errors.New("too old resource version: 1 (20930)"))
		events.interrupted(time.Date(2026, 12, 4, 12, 2, 0, 0, time.FixedZone("CET", 3600)), errors.New("connection refused"))
		g.Expect(events.Interruptions()).To(Equal([]string{
			"2026-12-04T12:01:28Z: too old resource version: 1 (20930)",
			"2026-12-04T11:02:00Z: connection refused",
		}), "in UTC")
		g.Expect(events.WatchErrorsText()).To(Equal("watch errors: 2026-12-04T12:01:28Z: too old resource version: 1 (20930); " +
			"2026-12-04T11:02:00Z: connection refused"))
	})
}

func TestWatchEventsRefusesMissingArguments(t *testing.T) {
	client := fake.NewClientset()
	testCases := []struct {
		name        string
		client      *fake.Clientset
		namespace   string
		record      *EventRecord
		syncTimeout time.Duration
		want        []string
	}{
		{name: "no client", namespace: eventsNamespace, record: NewEventRecord(), syncTimeout: time.Second,
			want: []string{"no client; pass a clientset of the management cluster"}},
		{name: "no namespace", client: client, record: NewEventRecord(), syncTimeout: time.Second,
			want: []string{"no namespace; pass the lane's namespace (an empty one would watch every namespace)"}},
		{name: "no record", client: client, namespace: eventsNamespace, syncTimeout: time.Second,
			want: []string{"no record; pass one from NewEventRecord"}},
		{name: "no sync timeout", client: client, namespace: eventsNamespace, record: NewEventRecord(),
			want: []string{"sync timeout 0s; pass how long the first listing may take, more than 0"}},
		{name: "everything missing, each named", syncTimeout: -time.Second, want: []string{"no client", "no namespace",
			"no record", "sync timeout -1s"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			var err error
			var stop func()
			if tc.client == nil {
				// A nil *fake.Clientset in the interface would not be a nil interface.
				stop, err = WatchEvents(context.Background(), nil, tc.namespace, tc.record, tc.syncTimeout)
			} else {
				stop, err = WatchEvents(context.Background(), tc.client, tc.namespace, tc.record, tc.syncTimeout)
			}
			g.Expect(stop).To(BeNil())
			g.Expect(err).To(MatchError(HavePrefix("watching events: ")))
			for _, want := range tc.want {
				g.Expect(err.Error()).To(ContainSubstring(want))
			}
		})
	}
}

// TestWatchEventsRecordsWhatTheRecorderCombines reproduces, with client-go's own recorder, the IKS lane's failure in its
// runs on IBM Cloud of 2026-12-04: CAPIBM asks IBM to replace 12 workers of one pool within the recorder's 10 minutes,
// and the recorder writes the 10th to 12th messages into one combined event, each overwriting the one before (in those
// runs the 11th lived 0.6 seconds). A listing, the lanes' way before the watch, misses the overwritten ones, and the
// lane's check fails on a worker CAPIBM replaced correctly; the watch's record has every message.
func TestWatchEventsRecordsWhatTheRecorderCombines(t *testing.T) {
	g := NewWithT(t)
	client, watching := watchedClientset()
	recorder, pool := poolRecorder(t, g, client)
	events := startWatch(t, g, client, watching)

	const want = "with update=true (RolloutRequested)"
	var workers []string
	for i := 1; i <= 12; i++ {
		worker := fmt.Sprintf("kube-c0cluster-managedclus-default-%08x", 0x1000+i)
		workers = append(workers, worker)
		recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested,
			"asked IBM to replace worker %s of pool default with update=true (RolloutRequested)", worker)
	}
	g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
		Should(HaveLen(12), "the watch recorded every message, each once and without the combining prefix")
	for i, message := range events.Messages(managed.EventWorkerReplaceRequested) {
		g.Expect(message).To(Equal("asked IBM to replace worker "+workers[i]+" of pool default "+want), "in the order sent")
	}
	requests := ReplaceRequests{}
	requests.Record(events.Messages(managed.EventWorkerReplaceRequested, managed.EventWorkerRemoveRequested), workers)
	g.Expect(requests.Check(workers, want)).To(Succeed())

	// The listing: 9 events of their own and one combined event that holds only the last message; the 10th and 11th
	// are gone. This is client-go's behaviour that made the watch necessary; should it change, this part says so.
	listed := listedMessages(g, client, managed.EventWorkerReplaceRequested)
	g.Expect(listed).To(HaveLen(10))
	g.Expect(listed).To(ContainElement("(combined from similar events): asked IBM to replace worker " + workers[11] +
		" of pool default " + want))
	fromListing := ReplaceRequests{}
	fromListing.Record(listed, workers)
	g.Expect(fromListing.Check(workers, want)).To(MatchError(
		"no WorkerReplaceRequested or WorkerRemoveRequested event named worker " + workers[9] + "; " +
			"no WorkerReplaceRequested or WorkerRemoveRequested event named worker " + workers[10]))

	// kube-apiserver deletes events after --event-ttl; the record keeps what it saw.
	all, err := client.CoreV1().Events(eventsNamespace).List(context.Background(), metav1.ListOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	for _, event := range all.Items {
		g.Expect(client.CoreV1().Events(eventsNamespace).Delete(context.Background(), event.Name, metav1.DeleteOptions{})).To(Succeed())
	}
	g.Expect(listedMessages(g, client, managed.EventWorkerReplaceRequested)).To(BeEmpty())
	g.Expect(events.Messages(managed.EventWorkerReplaceRequested)).To(HaveLen(12))
	g.Expect(events.Interruptions()).To(BeEmpty())
}

// TestWatchEventsSurgeCyclesReadCombinedEvents checks that the surge cycle check reads cycles the recorder combined:
// SurgeCycles takes only messages in the form CAPIBM writes, and a combined event's message starts with the recorder's
// prefix, which the record removes.
func TestWatchEventsSurgeCyclesReadCombinedEvents(t *testing.T) {
	g := NewWithT(t)
	client, watching := watchedClientset()
	recorder, pool := poolRecorder(t, g, client)
	events := startWatch(t, g, client, watching)

	const cycles = 11
	for cycle := 1; cycle <= cycles; cycle++ {
		recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventSurgeCompleted,
			"rolling update cycle %d of pool default is back at 2 workers per zone; %d due workers left", cycle, cycles-cycle)
	}
	g.Eventually(func() []string { return events.Messages(managed.EventSurgeCompleted) }, 10*time.Second).Should(HaveLen(cycles))
	fromWatch := NewSurgeCycles("default")
	for _, entry := range events.Entries() {
		fromWatch.Record(entry.Reason, entry.Message)
	}
	g.Expect(fromWatch.Check(cycles)).To(Succeed())

	fromListing := NewSurgeCycles("default")
	for _, message := range listedMessages(g, client, managed.EventSurgeCompleted) {
		fromListing.Record(managed.EventSurgeCompleted, message)
	}
	err := fromListing.Check(cycles)
	g.Expect(err).To(MatchError(ContainSubstring("events not in the form CAPIBM writes: SurgeCompleted: (combined from similar events): "+
		"rolling update cycle 11 of pool default")), "the listing holds the combined event with its prefix")
	g.Expect(err).To(MatchError(ContainSubstring("no SurgeCompleted event of pool default for cycle 10")))
}

// TestWatchEventsKeepsWatchErrors checks that an error of the watch is kept with its time and that the watch goes on
// afterwards: it lists the events again and records the next ones.
func TestWatchEventsKeepsWatchErrors(t *testing.T) {
	g := NewWithT(t)
	client, watching := watchedClientset()
	refused := false
	// Runs before watchedClientset's reactor: the first watch fails, the next ones go to the tracker.
	client.PrependWatchReactor("events", func(clienttesting.Action) (bool, watch.Interface, error) {
		if refused {
			return false, nil, nil
		}
		refused = true
		return true, nil, errors.New("the watch broke")
	})
	recorder, pool := poolRecorder(t, g, client)
	events := NewEventRecord()
	stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
	g.Expect(err).NotTo(HaveOccurred(), "the first listing worked")
	t.Cleanup(stop)
	g.Eventually(events.Interruptions, 10*time.Second).Should(ConsistOf(HaveSuffix(": the watch broke")))
	g.Eventually(watching, 30*time.Second).Should(Receive(), "the watch started again")
	recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested, "after the break")
	g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
		Should(Equal([]string{"after the break"}))
	g.Expect(events.WatchErrorsText()).To(HavePrefix("watch errors: "))
}

// TestWatchEventsStops checks the ends of a watch: a first listing that does not complete in time is an error that
// names the namespace, the time limit and the watch's errors, and leaves no watch running; stop ends the watch, so the
// record no longer changes; and a context that ends before the first listing is an error too.
func TestWatchEventsStops(t *testing.T) {
	t.Run("the first listing does not complete in time", func(t *testing.T) {
		g := NewWithT(t)
		client := fake.NewClientset()
		client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("the API server is unavailable")
		})
		events := NewEventRecord()
		stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 2*time.Second)
		g.Expect(stop).To(BeNil())
		g.Expect(err).To(MatchError(ContainSubstring("the first listing of the Events of namespace " + eventsNamespace +
			" did not complete within 2s (watch errors: ")))
		g.Expect(err).To(MatchError(ContainSubstring("the API server is unavailable")))
		calls := len(client.Actions())
		g.Consistently(func() int { return len(client.Actions()) }, 2*time.Second, 100*time.Millisecond).Should(Equal(calls),
			"no watch runs after the error")
	})

	t.Run("stop ends the watch", func(t *testing.T) {
		g := NewWithT(t)
		client, watching := watchedClientset()
		recorder, pool := poolRecorder(t, g, client)
		events := NewEventRecord()
		stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
		g.Expect(err).NotTo(HaveOccurred())
		g.Eventually(watching, 10*time.Second).Should(Receive())
		recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested, "before the stop")
		g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
			Should(HaveLen(1))
		stop()
		stop()
		recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested, "after the stop")
		g.Eventually(func() []string { return listedMessages(g, client, managed.EventWorkerReplaceRequested) }, 10*time.Second).
			Should(HaveLen(2), "the recorder wrote the second event")
		g.Consistently(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, time.Second).
			Should(Equal([]string{"before the stop"}))
	})

	t.Run("the context ends before the first listing", func(t *testing.T) {
		g := NewWithT(t)
		client := fake.NewClientset()
		client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("the API server is unavailable")
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		stop, err := WatchEvents(ctx, client, eventsNamespace, NewEventRecord(), 10*time.Second)
		g.Expect(stop).To(BeNil())
		g.Expect(err).To(MatchError(And(ContainSubstring("watching the Events of namespace "+eventsNamespace),
			ContainSubstring(context.Canceled.Error()))))
	})
}
