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
	"net/http"
	"net/url"
	"testing"
	"time"

	. "github.com/onsi/gomega"
)

func TestNewBucketServiceRejectsInvalidOptions(t *testing.T) {
	fake := newFakeCOS(t)
	testCases := []struct {
		name    string
		mutate  func(*BucketServiceOptions)
		wantErr []string
	}{
		{name: "nil authenticator", mutate: func(o *BucketServiceOptions) { o.Authenticator = nil },
			wantErr: []string{"Cloud Object Storage client: the authenticator is nil"}},
		{name: "nil HTTP client", mutate: func(o *BucketServiceOptions) { o.HTTPClient = nil },
			wantErr: []string{"Cloud Object Storage client: the HTTP client is nil"}},
		{name: "not a COS instance CRN", mutate: func(o *BucketServiceOptions) { o.InstanceCRN = "11111111-2222" },
			wantErr: []string{`COS_INSTANCE_CRN "11111111-2222" is not the CRN of a Cloud Object Storage instance`}},
		{name: "empty listing location", mutate: func(o *BucketServiceOptions) { o.ListLocation = "" },
			wantErr: []string{`the listing location "" is not a COS location`}},
		{name: "listing location that is a host name", mutate: func(o *BucketServiceOptions) { o.ListLocation = "evil.example.com" },
			wantErr: []string{`the listing location "evil.example.com" is not a COS location`}},
		{
			name: "every invalid field at once",
			mutate: func(o *BucketServiceOptions) {
				*o = BucketServiceOptions{}
			},
			wantErr: []string{"the authenticator is nil", "the HTTP client is nil", "is not the CRN", "is not a COS location"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			opts := fake.options("eu-de")
			tc.mutate(&opts)
			service, err := NewBucketService(opts)
			g.Expect(service).To(BeNil())
			for _, want := range tc.wantErr {
				g.Expect(err).To(MatchError(ContainSubstring(want)))
			}
		})
	}
}

func TestBucketServiceListBuckets(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeCOS(t, "eu-de", "us-south")
	created := time.Date(2026, 11, 16, 3, 5, 33, 0, time.UTC)
	fake.add(runRegistryBucket, &fakeBucket{constraint: "us-south-smart", created: created})
	fake.add(sharedBucket, &fakeBucket{constraint: "eu-de-standard", created: created})
	fake.add("zz-cross-region", &fakeBucket{constraint: "us-standard", created: created})
	fake.pageSize = 2

	buckets, err := fake.service("eu-de").ListBuckets(context.Background())
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(buckets).To(Equal([]Bucket{
		{Name: runRegistryBucket, LocationConstraint: "us-south-smart", Created: created},
		{Name: sharedBucket, LocationConstraint: "eu-de-standard", Created: created},
		{Name: "zz-cross-region", LocationConstraint: "us-standard", Created: created},
	}), "every bucket of the instance, whatever its location, from both pages")

	requests := fake.recorded()
	g.Expect(requests).To(HaveLen(2))
	for _, r := range requests {
		g.Expect(r.Location).To(Equal("eu-de"), "the listings go to the endpoint of the listing location")
		g.Expect(r.Method).To(Equal(http.MethodGet))
		g.Expect(r.Path).To(Equal("/"))
		g.Expect(r.Header.Get("ibm-service-instance-id")).To(Equal(testCOSInstanceCRN))
	}
	second, err := url.ParseQuery(requests[1].Query)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(second.Get("marker")).To(Equal(sharedBucket), "the second page starts after the first page's last bucket")
}

func TestBucketServiceListBucketsError(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeCOS(t, "eu-de")
	fake.listStatus = http.StatusForbidden
	_, err := fake.service("eu-de").ListBuckets(context.Background())
	var apiErr *APIError
	g.Expect(errors.As(err, &apiErr)).To(BeTrue(), "error %v", err)
	g.Expect(apiErr.Operation).To(Equal("ListBuckets"))
	g.Expect(apiErr.StatusCode).To(Equal(http.StatusForbidden))
	g.Expect(apiErr.Message).To(ContainSubstring("Forbidden"))
	g.Expect(IsNotFound(err)).To(BeFalse())
}

// failingAuthenticator is a core.Authenticator whose every Authenticate call fails, as an IAM authenticator does when
// IAM refuses the API key.
type failingAuthenticator struct{}

func (failingAuthenticator) AuthenticationType() string { return "iam" }

func (failingAuthenticator) Authenticate(*http.Request) error {
	return errors.New("IAM refused the API key")
}

func (failingAuthenticator) Validate() error { return nil }

func TestBucketServiceAuthenticatorError(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeCOS(t, "eu-de")
	opts := fake.options("eu-de")
	opts.Authenticator = failingAuthenticator{}
	service, err := NewBucketService(opts)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = service.ListBuckets(context.Background())
	g.Expect(err).To(MatchError(And(ContainSubstring("ListBuckets"), ContainSubstring("authenticating the request"),
		ContainSubstring("IAM refused the API key"))))
	g.Expect(fake.recorded()).To(BeEmpty(), "an unsigned request is never sent")
}

func TestBucketServiceWithoutAnAnswer(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeCOS(t)
	opts := fake.options("eu-de")
	// A listener that is closed at once: the request gets no answer.
	opts.EndpointURL = func(string) string { return "http://127.0.0.1:1" }
	service, err := NewBucketService(opts)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = service.ListBuckets(context.Background())
	var apiErr *APIError
	g.Expect(errors.As(err, &apiErr)).To(BeTrue(), "error %v", err)
	g.Expect(apiErr.StatusCode).To(BeZero())
	g.Expect(err).To(MatchError(ContainSubstring("ListBuckets: no answer from IBM Cloud")))
}

// TestCheckRegistryBucketsWithBucketService runs the ROKS lane's bucket check against the fake COS endpoints: the
// run's registry bucket counts as remaining until IBM removes it, another new bucket fails the account scope, and the
// check sends nothing but listings, to the endpoint of the listing location.
func TestCheckRegistryBucketsWithBucketService(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeCOS(t, "eu-de", "us-south")
	fake.add(sharedBucket, &fakeBucket{constraint: "eu-de-standard"})
	service := fake.service("eu-de")
	baseline, err := service.ListBuckets(context.Background())
	g.Expect(err).NotTo(HaveOccurred())

	// During the run IBM creates the registry bucket of the run's cluster, and someone else a bucket of their own.
	fake.add(runRegistryBucket, &fakeBucket{constraint: "us-south-smart"})
	fake.add(otherRegistryBucket, &fakeBucket{constraint: "eu-de-smart"})
	check := RegistryBucketCheck{Baseline: baseline, RunClusterIDs: []string{testClusterID}, Scope: AccountScope()}

	report, err := CheckRegistryBuckets(context.Background(), service, check)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(report.RemainingError()).To(MatchError(ContainSubstring(runRegistryBucket)),
		"IBM still lists the run's registry bucket")
	g.Expect(report.Leftovers).To(Equal([]Bucket{{Name: otherRegistryBucket, LocationConstraint: "eu-de-smart",
		Created: time.Time{}.UTC()}}))

	// IBM deletes the run's registry bucket with its cluster: the next listing no longer counts it.
	fake.remove(runRegistryBucket)
	report, err = CheckRegistryBuckets(context.Background(), service, check)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(report.RemainingError()).NotTo(HaveOccurred())
	g.Expect(report.Err()).To(MatchError(ContainSubstring(otherRegistryBucket)), "the other new bucket fails the account scope")

	for _, r := range fake.recorded() {
		g.Expect(r.Method).To(Equal(http.MethodGet), "the check deletes nothing")
		g.Expect(r.Path).To(Equal("/"), "no request names a bucket")
		g.Expect(r.Location).To(Equal("eu-de"), "every listing goes to the endpoint of the listing location")
	}
}
