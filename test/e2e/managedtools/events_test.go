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
	"net"
	"net/url"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

// eventsNamespace is the namespace of the tests' events, the lane's in the e2e.
const eventsNamespace = "managed-iks-ns"

// trackerWatch answers a watch action from the object tracker of client, as the fake clientset's own watch reactor
// does; a reactor that drives some watches itself hands the others to it.
func trackerWatch(client *fake.Clientset, action clienttesting.Action) (bool, watch.Interface, error) {
	var options metav1.ListOptions
	if watchAction, ok := action.(clienttesting.WatchActionImpl); ok {
		options = watchAction.ListOptions
	}
	w, err := client.Tracker().Watch(action.GetResource(), action.GetNamespace(), options)
	if err != nil {
		return false, nil, err
	}
	return true, w, nil
}

// watchedClientset returns a fake clientset and a channel that receives a value each time a watch of its Events starts.
// A test creates its events only once the watch has started: unlike an API server, the fake does not replay to a
// watch what happened between the informer's listing and the watch.
func watchedClientset() (*fake.Clientset, <-chan struct{}) {
	client := fake.NewClientset()
	watching := make(chan struct{}, 16)
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		handled, w, err := trackerWatch(client, action)
		if err != nil {
			return handled, w, err
		}
		select {
		case watching <- struct{}{}:
		default:
		}
		return handled, w, nil
	})
	return client, watching
}

// handDrivenClientset returns a fake clientset whose first watch of the Events is first, a hand-driven fake watcher
// that delivers only what the test sends it, while every later watch goes to the tracker, and lists, which counts the
// clientset's List calls of the Events (1 is the informer's first listing; more are listings again). A test changes
// events that first therefore never delivers, as if its connection were broken, and then ends first with an error
// inside its stream, the way kube-apiserver ends a watch whose version to resume from was compacted.
func handDrivenClientset() (client *fake.Clientset, first *watch.RaceFreeFakeWatcher, lists func() int) {
	client = fake.NewClientset()
	first = watch.NewRaceFreeFake()
	var mu sync.Mutex
	watches, listed := 0, 0
	client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		listed++
		return false, nil, nil
	})
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		watches++
		n := watches
		mu.Unlock()
		if n == 1 {
			return true, first, nil
		}
		return trackerWatch(client, action)
	})
	return client, first, func() int {
		mu.Lock()
		defer mu.Unlock()
		return listed
	}
}

// streamingClientset is a fake clientset that streams its listings: client-go then lists with a watch that sends the
// initial events (sendInitialEvents, its WatchListClient feature, on by default), as it does against kube-apiserver,
// which streams the listings of Events too. The fake clientset itself says it does not.
type streamingClientset struct {
	*fake.Clientset
}

// IsWatchListSemanticsUnSupported tells client-go that the clientset streams its listings.
func (streamingClientset) IsWatchListSemanticsUnSupported() bool { return false }

// newStreamingClientset returns a streamingClientset that answers every watch of the Events with sendInitialEvents
// with a hand-driven fake watcher: it sends the tracker's events as they are then, followed by the bookmark that ends
// the initial events, and afterwards only what the test sends it. streams returns those watchers in the order of the
// listings. A watch without sendInitialEvents goes to the tracker.
func newStreamingClientset() (client streamingClientset, streams func() []*watch.RaceFreeFakeWatcher) {
	client = streamingClientset{Clientset: fake.NewClientset()}
	var mu sync.Mutex
	var started []*watch.RaceFreeFakeWatcher
	client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
		watchAction, ok := action.(clienttesting.WatchActionImpl)
		if !ok || watchAction.ListOptions.SendInitialEvents == nil || !*watchAction.ListOptions.SendInitialEvents {
			return trackerWatch(client.Clientset, action)
		}
		// The tracker, not the clientset: the clientset holds its lock while a reactor runs.
		listed, err := client.Tracker().List(corev1.SchemeGroupVersion.WithResource("events"),
			corev1.SchemeGroupVersion.WithKind("Event"), action.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		stream := watch.NewRaceFreeFake()
		for i := range listed.(*corev1.EventList).Items {
			stream.Add(&listed.(*corev1.EventList).Items[i])
		}
		stream.Action(watch.Bookmark, &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "1",
			Annotations: map[string]string{metav1.InitialEventsAnnotationKey: "true"}}})
		mu.Lock()
		started = append(started, stream)
		mu.Unlock()
		return true, stream, nil
	})
	return client, func() []*watch.RaceFreeFakeWatcher {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(started)
	}
}

// overwriteUnseen creates the combined event of the 10th similar message, about worker w10, and overwrites its message
// with the 11th, about w11, as the event recorder does, while the test's watch delivers nothing: a watch that resumed
// would deliver both, a listing has only the latest.
func overwriteUnseen(g Gomega, client kubernetes.Interface) {
	event := &corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: eventsNamespace,
		Name: "managed-cluster-capi-tst-iks-default.18a3c0d1e2f4a5b6"},
		Reason:  managed.EventWorkerReplaceRequested,
		Message: combinedPrefix + replaceMessage("w10", "true", "RolloutRequested")}
	_, err := client.CoreV1().Events(eventsNamespace).Create(context.Background(), event, metav1.CreateOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	event.Message = combinedPrefix + replaceMessage("w11", "true", "RolloutRequested")
	_, err = client.CoreV1().Events(eventsNamespace).Update(context.Background(), event, metav1.UpdateOptions{})
	g.Expect(err).NotTo(HaveOccurred())
}

// watchEndStatuses are the errors with which a watch's stream can end that make client-go list the events again
// without calling the watch error handler: kube-apiserver's 410 Expired, which it sends inside the stream when the
// version the watch resumes from was compacted, and an internal error inside the stream, which an informer does not
// retry (its reflector's MaxInternalErrorRetryDuration is 0).
var watchEndStatuses = []struct {
	name   string
	status metav1.Status
}{
	{name: "410 Expired, the version to resume from was compacted", status: metav1.Status{Status: metav1.StatusFailure,
		Code: 410, Reason: metav1.StatusReasonExpired, Message: "The resourceVersion for the provided watch is too old."}},
	{name: "500 inside the stream", status: metav1.Status{Status: metav1.StatusFailure, Code: 500,
		Reason: metav1.StatusReasonInternalError, Message: "etcd watch channel closed"}},
}

// relistedInterruption matches the interruption that a listing after the first adds to the record, by how it listed.
func relistedInterruption(how string) OmegaMatcher {
	return MatchRegexp(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ: the watch could not resume and listed the events again \(` + how +
		`\); a message that an event held only between the last change the watch delivered and this listing may be missing$`)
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

// TestWatchEventsKeepsWatchErrors checks that an error of a watch request that client-go does not retry itself, and so
// hands to the watch error handler, is kept with its time and that the watch goes on afterwards: it lists the events
// again, which the record names too, and records the next ones. TestWatchEventsLeavesOutWhatClientGoHandles covers the
// failed calls client-go handles itself.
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
	g.Eventually(watching, 30*time.Second).Should(Receive(), "the watch started again")
	g.Expect(events.Interruptions()).To(ConsistOf(HaveSuffix(": the watch broke"), relistedInterruption("a list request")),
		"the failed watch request, then the listing that followed it")
	recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested, "after the break")
	g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
		Should(Equal([]string{"after the break"}))
	g.Expect(events.WatchErrorsText()).To(HavePrefix("watch errors: "))
}

// answerNth returns a reactor for watches of the Events that answers the nth watch whose options match (counting from
// 1) with w and err, and hands every other watch to the next reactor. Its count needs no lock of its own: the fake
// clientset holds its lock while a reactor runs.
func answerNth(n int, matches func(metav1.ListOptions) bool, w watch.Interface,
	err error) clienttesting.WatchReactionFunc {
	seen := 0
	return func(action clienttesting.Action) (bool, watch.Interface, error) {
		var options metav1.ListOptions
		if watchAction, ok := action.(clienttesting.WatchActionImpl); ok {
			options = watchAction.ListOptions
		}
		if !matches(options) {
			return false, nil, nil
		}
		seen++
		if seen != n {
			return false, nil, nil
		}
		return true, w, err
	}
}

// failNthList returns a reactor for lists of the Events that fails the nth list (counting from 1) with err and hands
// every other list to the next reactor. Like answerNth's, its count is guarded by the fake clientset's lock.
func failNthList(n int, err error) clienttesting.ReactionFunc {
	seen := 0
	return func(clienttesting.Action) (bool, runtime.Object, error) {
		seen++
		if seen != n {
			return false, nil, nil
		}
		return true, nil, err
	}
}

// listActions returns the List calls of client's Events, in order.
func listActions(client *fake.Clientset) []clienttesting.ListActionImpl {
	var lists []clienttesting.ListActionImpl
	for _, action := range client.Actions() {
		if list, ok := action.(clienttesting.ListActionImpl); ok && action.GetResource().Resource == "events" {
			lists = append(lists, list)
		}
	}
	return lists
}

// requestError is a failed request of the Events as client-go's REST client returns it: the URL error around what the
// transport met.
func requestError(cause error) error {
	return &url.Error{Op: "Get", URL: "https://kube-apiserver.invalid/api/v1/namespaces/" + eventsNamespace + "/events",
		Err: cause}
}

// TestWatchEventsLeavesOutWhatClientGoHandles pins what the record holds when a call of the watch fails and client-go
// handles the failure itself instead of handing it to the watch error handler (eventsListWatch, Interruptions,
// WatchErrorsText):
//   - a watch request refused at connect time or answered 429 is retried and the watch resumes without a gap, so the
//     record stays empty and reads "no watch error";
//   - a watch that closes at once without delivering anything, the REST client's answer to a watch request whose
//     connection ended before the response, makes the informer list again: the record holds only that listing;
//   - a list request answered 410 Expired is repeated from the latest version, a failed streamed listing falls back to
//     a list request, and a streamed listing answered 410 Expired is repeated: the record holds the listing that
//     succeeds after the failure, not the failure (and the error that made the watch list, when the handler saw it);
//   - a list request that ends with an end of file reaches the handler, which does not keep it, and the listing after
//     it is recorded;
//   - a streamed listing whose request opens and whose stream then fails before the bookmark that ends the initial
//     events is recorded when its request opens, and the list request client-go falls back to is recorded too: two
//     entries for one listing again.
//
// Each case waits until the watch runs again after the failure before it reads the record, so that whatever the
// failure added to the record is in it by then. TestWatchEventsOverAConnectionThatBreaks covers the ends of a watch
// whose connection breaks, over a real HTTP/2 connection.
func TestWatchEventsLeavesOutWhatClientGoHandles(t *testing.T) {
	anyWatch := func(metav1.ListOptions) bool { return true }
	streamed := func(options metav1.ListOptions) bool { return ptr.Deref(options.SendInitialEvents, false) }
	refused := requestError(&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)})
	tooMany := apierrors.NewTooManyRequests("too many requests, please try again later", 1)
	expired := apierrors.NewResourceExpired("too old resource version: 1 (20930)")

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "a watch request refused at connect time", err: refused},
		{name: "a watch request answered 429", err: tooMany},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			client, watching := watchedClientset()
			// Runs before watchedClientset's reactor: the first watch fails, the next ones go to the tracker.
			client.PrependWatchReactor("events", answerNth(1, anyWatch, nil, tc.err))
			recorder, pool := poolRecorder(t, g, client)
			events := startWatch(t, g, client, watching)
			g.Expect(events.Interruptions()).To(BeEmpty(), "client-go retried the watch request and resumed")
			g.Expect(events.WatchErrorsText()).To(Equal("no watch error"))
			g.Expect(listActions(client)).To(HaveLen(1), "no listing after the first")
			recorder.Eventf(pool, corev1.EventTypeNormal, managed.EventWorkerReplaceRequested, "after the retry")
			g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
				Should(Equal([]string{"after the retry"}))
		})
	}

	t.Run("a watch that closes at once without delivering anything", func(t *testing.T) {
		g := NewWithT(t)
		client, watching := watchedClientset()
		client.PrependWatchReactor("events", answerNth(1, anyWatch, watch.NewEmptyWatch(), nil))
		events := startWatch(t, g, client, watching)
		g.Expect(events.Interruptions()).To(ConsistOf(relistedInterruption("a list request")),
			"the listing after the empty watch, which no watch error handler saw")
		g.Expect(listActions(client)).To(HaveLen(2))
	})

	t.Run("a list request answered 410 Expired", func(t *testing.T) {
		g := NewWithT(t)
		client, watching := watchedClientset()
		client.PrependWatchReactor("events", answerNth(1, anyWatch, nil, errors.New("the watch broke")))
		// The second list is the first one after the failed watch.
		client.PrependReactor("list", "events", failNthList(2, expired))
		events := startWatch(t, g, client, watching)
		g.Expect(events.Interruptions()).To(
			ConsistOf(HaveSuffix(": the watch broke"), relistedInterruption("a list request")),
			"the failed watch request and the one listing after it; client-go repeated the expired list request itself")
		lists := listActions(client)
		g.Expect(lists).To(HaveLen(3), "the first listing, the expired list request and its repeat")
		g.Expect(lists[2].ListOptions.ResourceVersion).To(BeEmpty(), "the repeat lists from the latest version")
	})

	t.Run("a list request that ends with an end of file", func(t *testing.T) {
		g := NewWithT(t)
		client, watching := watchedClientset()
		client.PrependWatchReactor("events", answerNth(1, anyWatch, nil, errors.New("the watch broke")))
		client.PrependReactor("list", "events", failNthList(2, requestError(io.EOF)))
		events := startWatch(t, g, client, watching)
		g.Expect(events.Interruptions()).To(
			ConsistOf(HaveSuffix(": the watch broke"), relistedInterruption("a list request")),
			"the failed watch request and the listing after the end of file, not the end of file")
		g.Expect(listActions(client)).To(HaveLen(3), "the first listing, the list request that ended and the next listing")
	})

	// startStreamedWatch starts WatchEvents on a streaming clientset whose second streamed listing is answered with
	// answer and err (err fails its request; answer is the stream of a request that opens), ends the first listing's
	// watch with a 410 Expired inside its stream, so that the informer lists again, and returns the record, the
	// clientset, the clientset's own streams and a channel that receives a value each time a watch without the initial
	// events starts.
	startStreamedWatch := func(t *testing.T, g Gomega, answer watch.Interface, err error) (*EventRecord,
		streamingClientset, func() []*watch.RaceFreeFakeWatcher, <-chan struct{}) {
		t.Helper()
		client, streams := newStreamingClientset()
		resumed := make(chan struct{}, 16)
		client.PrependWatchReactor("events", func(action clienttesting.Action) (bool, watch.Interface, error) {
			if watchAction, ok := action.(clienttesting.WatchActionImpl); ok && !streamed(watchAction.ListOptions) {
				select {
				case resumed <- struct{}{}:
				default:
				}
			}
			return false, nil, nil
		})
		// The second streamed listing is the first one after the first listing's watch ended.
		client.PrependWatchReactor("events", answerNth(2, streamed, answer, err))
		events := NewEventRecord()
		stop, watchErr := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
		g.Expect(watchErr).NotTo(HaveOccurred())
		t.Cleanup(stop)
		g.Expect(streams()).To(HaveLen(1), "the first listing was a streamed one")
		status := watchEndStatuses[0].status
		streams()[0].Error(&status)
		return events, client, streams, resumed
	}

	t.Run("a streamed listing that fails", func(t *testing.T) {
		g := NewWithT(t)
		failed := apierrors.NewInternalError(errors.New("the streamed listing failed"))
		events, _, streams, resumed := startStreamedWatch(t, g, nil, failed)
		g.Eventually(resumed, 10*time.Second).Should(Receive(), "the watch after the list request client-go fell back to")
		g.Expect(events.Interruptions()).To(ConsistOf(relistedInterruption("a list request")),
			"only the list request after the failed streamed listing")
		g.Expect(streams()).To(HaveLen(1), "no second stream: the streamed listing failed")
	})

	t.Run("a streamed listing whose stream fails before its bookmark", func(t *testing.T) {
		g := NewWithT(t)
		// The request opens; its stream's first event is a 500, before any initial event and the bookmark.
		failing := watch.NewRaceFreeFake()
		status := watchEndStatuses[1].status
		failing.Error(&status)
		events, client, streams, resumed := startStreamedWatch(t, g, failing, nil)
		g.Eventually(resumed, 10*time.Second).Should(Receive(), "the watch after the list request client-go fell back to")
		g.Expect(events.Interruptions()).To(HaveExactElements(relistedInterruption("a streamed listing"),
			relistedInterruption("a list request")), "the streamed listing when its request opened, then the list "+
			"request client-go fell back to when its stream failed: two entries for one listing again")
		g.Expect(listActions(client.Clientset)).To(HaveLen(1), "one list request, the fallback (the first listing was "+
			"a streamed one)")
		g.Expect(streams()).To(HaveLen(1), "the failing stream is the test's own answer, no stream of the clientset's")
	})

	t.Run("a streamed listing answered 410 Expired", func(t *testing.T) {
		g := NewWithT(t)
		events, _, streams, _ := startStreamedWatch(t, g, nil, expired)
		g.Eventually(streams, 10*time.Second).Should(HaveLen(2), "client-go repeated the streamed listing")
		// The informer watches on in the repeated listing's stream: what that stream delivers is recorded.
		streams()[1].Add(&corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: eventsNamespace,
			Name: "managed-cluster-capi-tst-iks-default.18a3c0d1e2f4a5b7", ResourceVersion: "2"},
			Reason: managed.EventWorkerReplaceRequested, Message: "after the repeat"})
		g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
			Should(Equal([]string{"after the repeat"}))
		g.Expect(events.Interruptions()).To(ConsistOf(relistedInterruption("a streamed listing")),
			"only the repeated streamed listing")
	})
}

// TestWatchEventsNamesListingsAgain reproduces the gap a watch of a quiet namespace meets in a long step on a real API
// server: kube-apiserver compacts its history every 5 minutes by default, and a watch whose request timed out (after 5
// to 10 minutes in client-go) resumes from the version of the last change it saw; when that version was compacted, the
// API server ends the watch with 410 Expired inside its stream. client-go then lists the events again without calling
// the watch error handler, and the listing shows each event as it is then: a message that an event held only while the
// watch was broken, overwritten by the event recorder's next combined message, is lost. The record must name that
// listing, so that a check that misses the message names it instead of blaming CAPIBM. The test covers both ways
// client-go lists: with a list request (the fake clientset's way) and with a streamed listing (sendInitialEvents, its
// way against kube-apiserver).
func TestWatchEventsNamesListingsAgain(t *testing.T) {
	for _, end := range watchEndStatuses {
		t.Run("a list request after "+end.name, func(t *testing.T) {
			g := NewWithT(t)
			client, first, lists := handDrivenClientset()
			events := NewEventRecord()
			stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(stop)
			g.Expect(lists()).To(Equal(1))
			g.Expect(events.Interruptions()).To(BeEmpty(), "the first listing is no interruption")

			overwriteUnseen(g, client)
			status := end.status
			first.Error(&status)
			g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
				Should(Equal([]string{replaceMessage("w11", "true", "RolloutRequested")}),
					"the listing has only the latest message; w10's is lost")
			g.Expect(lists()).To(Equal(2), "the informer listed the events again")
			g.Expect(events.Interruptions()).To(ConsistOf(relistedInterruption("a list request")),
				"the listing again, which no watch error handler saw")
			g.Expect(events.WatchErrorsText()).To(HavePrefix("watch errors: "))
		})
		t.Run("a streamed listing after "+end.name, func(t *testing.T) {
			g := NewWithT(t)
			client, streams := newStreamingClientset()
			events := NewEventRecord()
			stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
			g.Expect(err).NotTo(HaveOccurred())
			t.Cleanup(stop)
			g.Expect(streams()).To(HaveLen(1), "the first listing was a streamed one")
			g.Expect(events.Interruptions()).To(BeEmpty(), "the first listing is no interruption")

			overwriteUnseen(g, client)
			status := end.status
			streams()[0].Error(&status)
			g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
				Should(Equal([]string{replaceMessage("w11", "true", "RolloutRequested")}),
					"the listing has only the latest message; w10's is lost")
			g.Expect(streams()).To(HaveLen(2), "the informer streamed a listing again")
			g.Expect(events.Interruptions()).To(ConsistOf(relistedInterruption("a streamed listing")),
				"the listing again, which no watch error handler saw")
		})
	}
}

// TestEventsListWatchNamesOnlyListingsAgain checks which calls of the informer's list and watch the record names: a list
// request or a streamed listing that succeeds once the first listing is done, and nothing else. A later page of a
// listing is part of it, a watch that resumes lists nothing, a call that fails is followed by the listing that counts
// (client-go repeats the call or lists another way; TestWatchEventsLeavesOutWhatClientGoHandles), and the first listing
// is no gap.
func TestEventsListWatchNamesOnlyListingsAgain(t *testing.T) {
	list := func(continueToken string) func(*cache.ListWatch) error {
		return func(lw *cache.ListWatch) error {
			_, err := lw.ListWithContext(context.Background(), metav1.ListOptions{Continue: continueToken})
			return err
		}
	}
	watchWith := func(sendInitialEvents *bool) func(*cache.ListWatch) error {
		return func(lw *cache.ListWatch) error {
			w, err := lw.WatchWithContext(context.Background(), metav1.ListOptions{SendInitialEvents: sendInitialEvents})
			if w != nil {
				w.Stop()
			}
			return err
		}
	}
	testCases := []struct {
		name       string
		listedOnce bool
		fail       bool
		call       func(*cache.ListWatch) error
		want       []OmegaMatcher
	}{
		{name: "a list request after the first listing", listedOnce: true, call: list(""),
			want: []OmegaMatcher{relistedInterruption("a list request")}},
		{name: "a streamed listing after the first listing", listedOnce: true, call: watchWith(ptr.To(true)),
			want: []OmegaMatcher{relistedInterruption("a streamed listing")}},
		{name: "the first listing, a list request", call: list("")},
		{name: "the first listing, a streamed one", call: watchWith(ptr.To(true))},
		{name: "a later page of a listing", listedOnce: true, call: list("the-next-page")},
		{name: "a watch that resumes", listedOnce: true, call: watchWith(nil)},
		{name: "a watch that asks for no initial events", listedOnce: true, call: watchWith(ptr.To(false))},
		{name: "a list request that fails", listedOnce: true, fail: true, call: list("")},
		{name: "a streamed listing that fails", listedOnce: true, fail: true, call: watchWith(ptr.To(true))},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			client := fake.NewClientset()
			if tc.fail {
				client.PrependReactor("list", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("the API server is unavailable")
				})
				client.PrependWatchReactor("events", func(clienttesting.Action) (bool, watch.Interface, error) {
					return true, nil, errors.New("the API server is unavailable")
				})
			}
			events := NewEventRecord()
			err := tc.call(eventsListWatch(client, eventsNamespace, events, func() bool { return tc.listedOnce }))
			if tc.fail {
				g.Expect(err).To(MatchError("the API server is unavailable"), "the call's error goes to the informer")
			} else {
				g.Expect(err).NotTo(HaveOccurred())
			}
			if len(tc.want) == 0 {
				g.Expect(events.Interruptions()).To(BeEmpty())
			} else {
				g.Expect(events.Interruptions()).To(ConsistOf(tc.want))
			}
			for _, action := range client.Actions() {
				g.Expect(action.GetNamespace()).To(Equal(eventsNamespace), "the calls are about the namespace's Events only")
				g.Expect(action.GetResource().Resource).To(Equal("events"))
			}
			g.Expect(client.Actions()).To(HaveLen(1), "one call to the clientset")
		})
	}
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
