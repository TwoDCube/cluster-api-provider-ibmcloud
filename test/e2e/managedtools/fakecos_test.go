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
	"cmp"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"
)

// fakeCOS is a set of httptest servers, one per COS location, that answer the bucket listing of BucketService from one
// shared in-memory instance and record every request. The listing answers on every server with every bucket, as IBM's
// does. Every other request fails the test: the e2e tooling only lists buckets, and IBM deletes the registry buckets.
// The servers speak plain HTTP: the client under test takes its endpoint from EndpointURL, whatever its scheme.
type fakeCOS struct {
	t *testing.T
	// servers maps a location to its server.
	servers map[string]*httptest.Server

	mu       sync.Mutex
	requests []cosRequest
	// buckets maps a bucket name to the bucket.
	buckets map[string]*fakeBucket
	// pageSize is the size of every listed page; 0 means 1000, IBM's default.
	pageSize int
	// listStatus, when not 0, is the status of every bucket listing.
	listStatus int
}

// cosRequest is one request a fakeCOS server received.
type cosRequest struct {
	// Location is the location of the server that received it.
	Location string
	Method   string
	Path     string
	Query    string
	Header   http.Header
}

// fakeBucket is one bucket of the fake instance.
type fakeBucket struct {
	constraint string
	created    time.Time
}

// newFakeCOS starts one server per location and stops them when the test ends.
//
// Parameters:
//   - t is the test.
//   - locations are the COS locations to serve, for example "eu-de" and "us-south".
func newFakeCOS(t *testing.T, locations ...string) *fakeCOS {
	t.Helper()
	f := &fakeCOS{t: t, servers: map[string]*httptest.Server{}, buckets: map[string]*fakeBucket{}}
	for _, location := range locations {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			f.serve(location, w, r)
		}))
		t.Cleanup(server.Close)
		f.servers[location] = server
	}
	return f
}

// endpointURL is the EndpointURL of the clients under test.
//
// Parameters:
//   - location is the location the client asks for.
func (f *fakeCOS) endpointURL(location string) string {
	server, ok := f.servers[location]
	if !ok {
		f.t.Errorf("the client asked for the endpoint of location %q, which the fake does not serve", location)
		return "http://127.0.0.1:1"
	}
	return server.URL
}

// options returns BucketServiceOptions for the fake: the test CRN, listings on listLocation, a bearer-token
// authenticator and a plain HTTP client.
//
// Parameters:
//   - listLocation is the location of the bucket listings.
func (f *fakeCOS) options(listLocation string) BucketServiceOptions {
	auth, err := core.NewBearerTokenAuthenticator(testToken)
	if err != nil {
		f.t.Fatalf("building the test authenticator: %v", err)
	}
	return BucketServiceOptions{InstanceCRN: testCOSInstanceCRN, ListLocation: listLocation, EndpointURL: f.endpointURL,
		Authenticator: auth, HTTPClient: &http.Client{Timeout: 10 * time.Second}}
}

// service returns a BucketService for the fake.
//
// Parameters:
//   - listLocation is the location of the bucket listings.
func (f *fakeCOS) service(listLocation string) *BucketService {
	service, err := NewBucketService(f.options(listLocation))
	if err != nil {
		f.t.Fatalf("building the bucket service: %v", err)
	}
	return service
}

// add puts a bucket into the instance, as IBM does when it creates a cluster's registry bucket.
//
// Parameters:
//   - name is the bucket name.
//   - bucket is its location constraint and creation time.
func (f *fakeCOS) add(name string, bucket *fakeBucket) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.buckets[name] = bucket
}

// remove takes a bucket out of the instance, as IBM does when a cluster's DELETE asks for its registry bucket.
//
// Parameters:
//   - name is the bucket name.
func (f *fakeCOS) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.buckets, name)
}

// recorded returns a copy of the recorded requests.
func (f *fakeCOS) recorded() []cosRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

// serve answers one request of the server of location: only the bucket listing, path-style "/".
func (f *fakeCOS) serve(location string, w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, cosRequest{Location: location, Method: r.Method, Path: r.URL.Path,
		Query: r.URL.RawQuery, Header: r.Header.Clone()})

	if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
		f.t.Errorf("%s %s: Authorization %q, want the bearer token of the caller's authenticator", r.Method, r.URL.Path, got)
		writeCOSError(w, http.StatusForbidden, "AccessDenied")
		return
	}
	if ua := r.Header.Get("User-Agent"); !strings.Contains(ua, DefaultUserAgent) {
		f.t.Errorf("%s %s: User-Agent %q does not contain %q", r.Method, r.URL.Path, ua, DefaultUserAgent)
	}
	if r.URL.Path != "/" || r.Method != http.MethodGet || !r.URL.Query().Has("extended") {
		f.t.Errorf("unexpected request %s %s?%s; the e2e tooling only lists buckets, with ?extended", r.Method,
			r.URL.Path, r.URL.RawQuery)
		writeCOSError(w, http.StatusNotImplemented, "NotImplemented")
		return
	}
	if got := r.Header.Get("ibm-service-instance-id"); got != testCOSInstanceCRN {
		f.t.Errorf("bucket listing for instance %q, want %q", got, testCOSInstanceCRN)
		writeCOSError(w, http.StatusBadRequest, "InvalidArgument")
		return
	}
	if f.listStatus != 0 {
		writeCOSError(w, f.listStatus, http.StatusText(f.listStatus))
		return
	}
	names := make([]string, 0, len(f.buckets))
	for name := range f.buckets {
		names = append(names, name)
	}
	slices.Sort(names)
	marker := r.URL.Query().Get("marker")
	names = slices.DeleteFunc(names, func(name string) bool { return name <= marker })
	size := cmp.Or(f.pageSize, 1000)
	page, truncated := len(names), false
	if page > size {
		page, truncated = size, true
	}
	result := xmlBucketList{IsTruncated: truncated}
	for _, name := range names[:page] {
		bucket := f.buckets[name]
		result.Buckets = append(result.Buckets, xmlBucket{Name: name, LocationConstraint: bucket.constraint,
			CreationDate: bucket.created.UTC().Format(time.RFC3339)})
	}
	writeXML(w, result)
}

// The XML documents of the fake, in the shapes of IBM's object storage API for the bucket listing and for errors
// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-compatibility-api-bucket-operations). The
// SDK matches elements by their local names.
type (
	xmlBucketList struct {
		XMLName     xml.Name    `xml:"ListAllMyBucketsResult"`
		IsTruncated bool        `xml:"IsTruncated"`
		Buckets     []xmlBucket `xml:"Buckets>Bucket"`
	}
	xmlBucket struct {
		Name               string `xml:"Name"`
		CreationDate       string `xml:"CreationDate"`
		LocationConstraint string `xml:"LocationConstraint"`
	}
	xmlError struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}
)

// writeXML writes body as a 200 XML answer; a body that does not encode becomes a 500, which fails the request.
func writeXML(w http.ResponseWriter, body any) {
	data, err := xml.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write(append([]byte(xml.Header), data...))
}

// writeCOSError writes an error answer in the form of IBM's object storage API.
func writeCOSError(w http.ResponseWriter, status int, code string) {
	data, _ := xml.Marshal(xmlError{Code: code, Message: http.StatusText(status)})
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = w.Write(append([]byte(xml.Header), data...))
}
