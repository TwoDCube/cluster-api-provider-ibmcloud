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
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/scope/managed"
)

// This file runs WatchEvents with a real clientset over a real HTTP/2 connection with TLS, through a TCP proxy that
// breaks the connection the way a network does. What client-go does when a watch's connection breaks depends on how it
// breaks, in its transport and in the watch's stream decoder, which the fake clientsets of events_test.go do not have
// (eventsListWatch): after a connection that is reset it resumes the watch, while a connection that stops answering is
// closed by client-go's HTTP/2 health check with an error that the stream decoder passes on as a 500 inside the
// stream, and the informer lists the events again.

// eventsServerPath is the path of the Events of eventsNamespace, the only path eventsServer answers.
const eventsServerPath = "/api/v1/namespaces/" + eventsNamespace + "/events"

// eventsRequest is one request of the Events that eventsServer received.
type eventsRequest struct {
	// Proto is the request's protocol: HTTP/2.0, whose health check is what the test covers.
	Proto string
	// Watch tells a watch from a list request.
	Watch bool
	// Streamed is a watch that asks for the initial events (sendInitialEvents): client-go's streamed listing.
	Streamed bool
	// ResourceVersion is the version the request lists or watches from.
	ResourceVersion string
}

// connectionEvents returns the two events eventsServer holds: first, at version 5, which its first streamed listing
// sends, and later, at version 6, which its first watch sends after the bookmark that ends the initial events, as a
// change the watch delivers.
func connectionEvents() (first, later corev1.Event) {
	event := func(resourceVersion, worker string) corev1.Event {
		return corev1.Event{TypeMeta: metav1.TypeMeta{Kind: "Event", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Namespace: eventsNamespace, Name: "managed-cluster-capi-tst-iks-default." + worker,
				ResourceVersion: resourceVersion},
			Reason: managed.EventWorkerReplaceRequested, Message: replaceMessage(worker, "true", "RolloutRequested")}
	}
	return event("5", "w01"), event("6", "w02")
}

// eventsServer is a minimal kube-apiserver for the Events of eventsNamespace. Its first watch, a streamed listing,
// sends the first event and the bookmark that ends the initial events, at version 5, and then the later event, at
// version 6: the watch has delivered a change when a test breaks its connection, because a watch that delivered nothing
// within a second makes client-go list again however it ends. A later streamed listing sends both events and the
// bookmark at version 6, a list request gets both in an EventList, and a watch that resumes gets nothing. Every watch
// then stays open until its request ends or the server stops. The server records every request; anything but the
// Events of eventsNamespace is answered 404 and recorded as unexpected.
type eventsServer struct {
	// stop ends every open watch; the test closes it before it closes the server.
	stop chan struct{}

	mu         sync.Mutex
	requests   []eventsRequest
	unexpected []string
}

// Requests returns the requests of the Events received so far, in order.
func (s *eventsServer) Requests() []eventsRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Unexpected returns the method and path of every request that was not one of the Events of eventsNamespace.
func (s *eventsServer) Unexpected() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.unexpected)
}

// ServeHTTP answers one request as the type's doc says.
func (s *eventsServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != eventsServerPath {
		s.mu.Lock()
		s.unexpected = append(s.unexpected, r.Method+" "+r.URL.Path)
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	query := r.URL.Query()
	request := eventsRequest{Proto: r.Proto, Watch: query.Get("watch") == "true",
		Streamed: query.Get("sendInitialEvents") == "true", ResourceVersion: query.Get("resourceVersion")}
	s.mu.Lock()
	s.requests = append(s.requests, request)
	firstRequest := len(s.requests) == 1
	s.mu.Unlock()

	first, later := connectionEvents()
	if !request.Watch {
		writeJSON(w, http.StatusOK, &corev1.EventList{TypeMeta: metav1.TypeMeta{Kind: "EventList", APIVersion: "v1"},
			ListMeta: metav1.ListMeta{ResourceVersion: later.ResourceVersion}, Items: []corev1.Event{first, later}})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := writeWatchStream(w, request.Streamed, firstRequest); err != nil {
		return
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	select {
	case <-r.Context().Done():
	case <-s.stop:
	}
}

// writeWatchStream writes what eventsServer sends on a watch before it waits: for a streamed listing the initial events
// and the bookmark that ends them, and on the first watch the later event after them. It returns the first error of a
// write, which means that the connection is gone.
//
// Parameters:
//   - w is the watch's stream.
//   - streamed tells a streamed listing from a watch that resumes.
//   - firstRequest is true for the server's first request.
func writeWatchStream(w io.Writer, streamed, firstRequest bool) error {
	first, later := connectionEvents()
	if streamed {
		initial, version := []corev1.Event{first, later}, later.ResourceVersion
		if firstRequest {
			initial, version = []corev1.Event{first}, first.ResourceVersion
		}
		for i := range initial {
			if err := writeWatchEvent(w, watch.Added, &initial[i]); err != nil {
				return err
			}
		}
		bookmark := &corev1.Event{TypeMeta: metav1.TypeMeta{Kind: "Event", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{ResourceVersion: version,
				Annotations: map[string]string{metav1.InitialEventsAnnotationKey: "true"}}}
		if err := writeWatchEvent(w, watch.Bookmark, bookmark); err != nil {
			return err
		}
	}
	if firstRequest {
		return writeWatchEvent(w, watch.Added, &later)
	}
	return nil
}

// encodeJSONLine writes value as JSON followed by a new line and returns the error of the write.
//
// Parameters:
//   - w receives the JSON.
//   - value is what is written.
func encodeJSONLine(w io.Writer, value any) error {
	return json.NewEncoder(w).Encode(value)
}

// writeWatchEvent writes one event of a watch's stream as kube-apiserver writes it in JSON, the kind of change and the
// changed object on one line, and returns the error of the write.
//
// Parameters:
//   - w is the watch's stream.
//   - eventType is the kind of change, for example watch.Added.
//   - event is the changed Event.
func writeWatchEvent(w io.Writer, eventType watch.EventType, event *corev1.Event) error {
	return encodeJSONLine(w, struct {
		Type   watch.EventType `json:"type"`
		Object *corev1.Event   `json:"object"`
	}{Type: eventType, Object: event})
}

// tcpProxy forwards every TCP connection it accepts to backend, so that a test can break the connections the way a
// network does: stop answering (a network partition, a host that is gone) or reset.
type tcpProxy struct {
	listener net.Listener
	backend  string
	// running counts the proxy's goroutines, which close waits for.
	running sync.WaitGroup

	mu     sync.Mutex
	conns  []*proxiedConn
	closed bool
}

// proxiedConn is one connection through the proxy.
type proxiedConn struct {
	// client is the side of the connection the proxy accepted, server the side it dialled to the backend.
	client, server net.Conn
	// silent makes the proxy drop whatever either side sends, without closing anything.
	silent atomic.Bool
	// broken marks a connection a test has broken already; guarded by the proxy's mu.
	broken bool
}

// closeBoth closes both sides of the connection. Its errors are left out: closing a side that is closed already
// fails, and either way the side is closed.
func (c *proxiedConn) closeBoth() {
	_ = c.client.Close()
	_ = c.server.Close()
}

// startTCPProxy starts a proxy on a free port of the loopback address that forwards to backend, and closes it when the
// test ends.
//
// Parameters:
//   - t is the test.
//   - backend is the address of the server the proxy forwards to, as host:port.
func startTCPProxy(t *testing.T, backend string) *tcpProxy {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the proxy: %v", err)
	}
	proxy := &tcpProxy{listener: listener, backend: backend}
	proxy.running.Add(1)
	go proxy.accept()
	t.Cleanup(proxy.close)
	return proxy
}

// accept forwards every connection the listener accepts, until the listener is closed.
func (p *tcpProxy) accept() {
	defer p.running.Done()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.backend)
		if err != nil {
			_ = client.Close()
			continue
		}
		conn := &proxiedConn{client: client, server: server}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			conn.closeBoth()
			return
		}
		p.conns = append(p.conns, conn)
		p.running.Add(2)
		p.mu.Unlock()
		go p.pipe(conn, server, client)
		go p.pipe(conn, client, server)
	}
}

// pipe copies what src sends to dst, or drops it while the connection is silent, until either side fails; then it
// closes both, as a proxy passes a closed connection on.
//
// Parameters:
//   - conn is the connection both sides belong to.
//   - dst is the side that receives.
//   - src is the side that sends.
func (p *tcpProxy) pipe(conn *proxiedConn, dst, src net.Conn) {
	defer p.running.Done()
	defer conn.closeBoth()
	buffer := make([]byte, 32*1024)
	for {
		n, err := src.Read(buffer)
		if n > 0 && !conn.silent.Load() {
			if _, writeErr := dst.Write(buffer[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// breakConnections applies how to every connection that is not broken yet and returns how many it broke.
//
// Parameters:
//   - how breaks one connection.
func (p *tcpProxy) breakConnections(how func(*proxiedConn)) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	broke := 0
	for _, conn := range p.conns {
		if conn.broken {
			continue
		}
		how(conn)
		conn.broken = true
		broke++
	}
	return broke
}

// stopAnswering makes every connection that is not broken yet drop whatever either side sends, as a network partition
// or a host that is gone does: nothing is closed, nothing arrives. It returns how many connections it broke.
func (p *tcpProxy) stopAnswering() int {
	return p.breakConnections(func(conn *proxiedConn) { conn.silent.Store(true) })
}

// reset closes every connection that is not broken yet with a TCP reset to the client, as a firewall or a restarted
// load balancer does. It returns how many connections it broke.
func (p *tcpProxy) reset() int {
	return p.breakConnections(func(conn *proxiedConn) {
		if tcp, ok := conn.client.(*net.TCPConn); ok {
			// A linger of 0 makes Close send a reset instead of the normal end of the connection.
			_ = tcp.SetLinger(0)
		}
		conn.closeBoth()
	})
}

// closeConnections closes every connection that is not broken yet the normal way, an end of the connection to the
// client, as a server or a proxy that goes away does. It returns how many connections it broke.
func (p *tcpProxy) closeConnections() int {
	return p.breakConnections((*proxiedConn).closeBoth)
}

// close stops the proxy: no connection is accepted any more, every connection is closed, and it returns once the
// proxy's goroutines have ended.
func (p *tcpProxy) close() {
	_ = p.listener.Close()
	p.mu.Lock()
	p.closed = true
	for _, conn := range p.conns {
		conn.closeBoth()
	}
	p.mu.Unlock()
	p.running.Wait()
}

// startConnectedWatch starts eventsServer over HTTP/2 with TLS, a tcpProxy in front of it and WatchEvents with a real
// clientset that talks to the server through the proxy, and returns once the watch's first listing is done and the
// watch has delivered the later event. Everything stops when the test ends.
//
// Parameters:
//   - t is the test; it must not run in parallel, because it sets environment variables of the process.
//   - g is the test's Gomega.
func startConnectedWatch(t *testing.T, g Gomega) (*eventsServer, *tcpProxy, *EventRecord) {
	t.Helper()
	// client-go's HTTP/2 health check: a ping after 1 second without a frame, given up after 1 more second (30 and 15
	// seconds by default), so that a connection that stops answering is closed within seconds. client-go reads both
	// when it makes the clientset's transport, below.
	t.Setenv("HTTP2_READ_IDLE_TIMEOUT_SECONDS", "1")
	t.Setenv("HTTP2_PING_TIMEOUT_SECONDS", "1")

	server := &eventsServer{stop: make(chan struct{})}
	backend := httptest.NewUnstartedServer(server)
	backend.EnableHTTP2 = true
	backend.StartTLS()
	t.Cleanup(func() {
		close(server.stop)
		backend.Close()
	})
	proxy := startTCPProxy(t, backend.Listener.Addr().String())

	client, err := kubernetes.NewForConfig(&rest.Config{
		Host: "https://" + proxy.listener.Addr().String(),
		TLSClientConfig: rest.TLSClientConfig{
			CAData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: backend.Certificate().Raw}),
		},
		// No proxy of the environment: the requests go to the test's proxy. A proxy function also makes client-go
		// build a transport of its own for this clientset rather than reuse a cached one that an earlier test built
		// with other health check settings.
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
	})
	g.Expect(err).NotTo(HaveOccurred())
	events := NewEventRecord()
	stop, err := WatchEvents(context.Background(), client, eventsNamespace, events, 10*time.Second)
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(stop)

	first, later := connectionEvents()
	g.Eventually(func() []string { return events.Messages(managed.EventWorkerReplaceRequested) }, 10*time.Second).
		Should(Equal([]string{first.Message, later.Message}), "the listing's event, then the change the watch delivered")
	g.Expect(server.Requests()).To(Equal([]eventsRequest{{Proto: "HTTP/2.0", Watch: true, Streamed: true}}),
		"the first listing was a streamed one, over HTTP/2")
	g.Expect(events.Interruptions()).To(BeEmpty(), "the first listing is no interruption")
	return server, proxy, events
}

// TestWatchEventsOverAConnectionThatBreaks pins what client-go v0.36 does when the connection of a watch breaks, which
// eventsListWatch and WatchEvents describe: after a connection that is reset (or closed) the watch resumes from the
// version of the last change it saw, and the record stays empty; after a connection that stops answering, client-go's
// HTTP/2 health check closes it with "http2: client connection lost", the stream decoder passes that on as a 500
// inside the stream, and the informer lists the events again with a streamed listing, which the record names. A
// client-go upgrade that changes either fails here, so that the docs are checked again.
func TestWatchEventsOverAConnectionThatBreaks(t *testing.T) {
	first, later := connectionEvents()

	t.Run("a connection that stops answering", func(t *testing.T) {
		g := NewWithT(t)
		server, proxy, events := startConnectedWatch(t, g)
		g.Expect(proxy.stopAnswering()).To(Equal(1), "the watch's one connection")
		g.Eventually(func() int { return len(server.Requests()) }, 30*time.Second).Should(BeNumerically(">=", 2),
			"the watch's next request, after the health check closed the connection")
		g.Expect(server.Requests()[1]).To(Equal(eventsRequest{Proto: "HTTP/2.0", Watch: true, Streamed: true,
			ResourceVersion: later.ResourceVersion}), "a streamed listing again, not a watch that resumes")
		g.Eventually(events.Interruptions, 10*time.Second).Should(ConsistOf(relistedInterruption("a streamed listing")),
			"the listing again, which no watch error handler saw")
		g.Expect(events.Messages(managed.EventWorkerReplaceRequested)).To(Equal([]string{first.Message, later.Message}))
		g.Expect(server.Requests()).To(HaveLen(2), "no other request")
		g.Expect(server.Unexpected()).To(BeEmpty())
	})

	for _, tc := range []struct {
		name            string
		breakConnection func(*tcpProxy) int
	}{
		{name: "a connection that is reset", breakConnection: (*tcpProxy).reset},
		{name: "a connection that is closed", breakConnection: (*tcpProxy).closeConnections},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			server, proxy, events := startConnectedWatch(t, g)
			g.Expect(tc.breakConnection(proxy)).To(Equal(1), "the watch's one connection")
			g.Eventually(func() int { return len(server.Requests()) }, 30*time.Second).Should(BeNumerically(">=", 2),
				"the watch's next request")
			g.Expect(server.Requests()[1]).To(Equal(eventsRequest{Proto: "HTTP/2.0", Watch: true,
				ResourceVersion: later.ResourceVersion}), "a watch that resumes from the version of the last change it saw")
			g.Expect(events.Interruptions()).To(BeEmpty(), "no listing again and no error for the handler")
			g.Expect(events.WatchErrorsText()).To(Equal("no watch error"))
			g.Expect(server.Requests()).To(HaveLen(2), "no other request")
			g.Expect(server.Unexpected()).To(BeEmpty())
		})
	}
}
