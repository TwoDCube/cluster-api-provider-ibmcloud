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
	"net/http"
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
)

// The cluster IDs, bucket names and CRN of the bucket tests are made up; the bucket names follow the form IBM was observed
// to create, roks-<cluster ID>-<random suffix>.
const (
	testCOSInstanceCRN  = "crn:v1:bluemix:public:cloud-object-storage:global:a/0123456789abcdef0123456789abcdef:11111111-2222-3333-4444-555555555555::"
	otherRunClusterID   = "c0otheraaaaaaaaaaaaa"
	runRegistryBucket   = "roks-" + testClusterID + "-a1b2c3"
	otherRegistryBucket = "roks-" + otherRunClusterID + "-d4e5f6"
	sharedBucket        = "team-backups"
)

func TestValidateCOSInstanceCRN(t *testing.T) {
	testCases := []struct {
		name    string
		crn     string
		wantErr bool
	}{
		{name: "instance CRN", crn: testCOSInstanceCRN},
		{name: "empty", crn: "", wantErr: true},
		{name: "instance GUID only", crn: "11111111-2222-3333-4444-555555555555", wantErr: true},
		{name: "CRN of another service", crn: "crn:v1:bluemix:public:containers-kubernetes:eu-de:a/0123:c0abc::", wantErr: true},
		{name: "old CRN version", crn: "crn:v0:bluemix:public:cloud-object-storage:global:a/0123:1111::", wantErr: true},
		{name: "trailing newline", crn: testCOSInstanceCRN + "\n", wantErr: true},
		{name: "space inside", crn: "crn:v1:bluemix:public:cloud-object-storage:global:a/0123: 1111::", wantErr: true},
		// The rule of the control plane API: an instance CRN, never a bucket CRN, always with an account scope.
		{name: "staging instance CRN", crn: strings.Replace(testCOSInstanceCRN, ":bluemix:", ":staging:", 1)},
		{name: "bucket CRN", crn: strings.TrimSuffix(testCOSInstanceCRN, "::") + ":bucket:roks-registry", wantErr: true},
		{name: "no account scope", crn: "crn:v1:bluemix:public:cloud-object-storage:global::11111111-2222-3333-4444-555555555555::", wantErr: true},
		{name: "no instance", crn: "crn:v1:bluemix:public:cloud-object-storage:global:a/0123456789abcdef0123456789abcdef:::", wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			err := ValidateCOSInstanceCRN(tc.crn)
			if !tc.wantErr {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			g.Expect(err).To(MatchError(And(ContainSubstring(COSInstanceCRNVariable),
				ContainSubstring("crn:v1:bluemix:public:cloud-object-storage:global:"))))
		})
	}
}

func TestRegistryBucketNamePrefix(t *testing.T) {
	g := NewWithT(t)
	prefix := RegistryBucketNamePrefix(testClusterID)
	g.Expect(prefix).To(Equal("roks-" + testClusterID + "-"))
	owner, ok := RegistryBucketOwner(prefix+"a1b2c3", []string{testClusterID})
	g.Expect(ok).To(BeTrue(), "a bucket named with the prefix belongs to the cluster")
	g.Expect(owner).To(Equal(testClusterID))
}

func TestRegistryBucketOwner(t *testing.T) {
	testCases := []struct {
		name       string
		bucket     string
		clusterIDs []string
		wantID     string
	}{
		{name: "the run's registry bucket", bucket: runRegistryBucket, clusterIDs: []string{testClusterID}, wantID: testClusterID},
		{name: "second of two run clusters", bucket: otherRegistryBucket, clusterIDs: []string{testClusterID, otherRunClusterID}, wantID: otherRunClusterID},
		{name: "a suffix of another form still matches", bucket: "roks-" + testClusterID + "-registry.backup", clusterIDs: []string{testClusterID}, wantID: testClusterID},
		{name: "registry bucket of a cluster of another run", bucket: otherRegistryBucket, clusterIDs: []string{testClusterID}},
		{name: "no run cluster", bucket: runRegistryBucket},
		{name: "empty ID never matches", bucket: "roks--a1b2c3", clusterIDs: []string{""}},
		{name: "an ID with a hyphen is not an ID", bucket: "roks-c0-run-a1b2c3", clusterIDs: []string{"c0-run"}},
		{name: "a name in place of an ID is not an ID", bucket: "roks-capibm-e2e-abc123-roks-a1b2c3", clusterIDs: []string{"capibm-e2e-abc123-roks"}},
		{name: "prefix without suffix", bucket: "roks-" + testClusterID + "-", clusterIDs: []string{testClusterID}},
		{name: "prefix without hyphen", bucket: "roks-" + testClusterID, clusterIDs: []string{testClusterID}},
		{name: "ID is only the start of the name's ID", bucket: "roks-" + testClusterID + "x-a1b2c3", clusterIDs: []string{testClusterID}},
		{name: "longer ID does not match a shorter one", bucket: runRegistryBucket, clusterIDs: []string{testClusterID + "x"}},
		{name: "ID elsewhere in the name", bucket: "backup-roks-" + testClusterID + "-a1b2c3", clusterIDs: []string{testClusterID}},
		{name: "unrelated bucket", bucket: sharedBucket, clusterIDs: []string{testClusterID}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			id, ok := RegistryBucketOwner(tc.bucket, tc.clusterIDs)
			g.Expect(ok).To(Equal(tc.wantID != ""))
			g.Expect(id).To(Equal(tc.wantID))
		})
	}
}

func TestDiffBuckets(t *testing.T) {
	lane, err := NewLaneScope(DefaultNamePrefix, laneRunID, testVPCID)
	if err != nil {
		t.Fatalf("building the lane scope: %v", err)
	}
	// The cluster scope of a ROKS lane that shares its VPC with other runs: its bucket check must judge the other new
	// buckets as the lane scope does, because DiffBuckets singles out only the account scope.
	cluster, err := NewClusterScope("capibm-e2e-lane01-roks")
	if err != nil {
		t.Fatalf("building the cluster scope: %v", err)
	}
	cluster = cluster.WithClusterIDs([]string{testClusterID})
	baseline := []Bucket{{Name: sharedBucket}, {Name: "roks-c0olderaaaaaaaaaaaaa-zzzzzz"}}
	after := []Bucket{
		{Name: "zz-new-by-someone"},
		{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"},
		{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"},
		{Name: sharedBucket},
		{Name: "roks-c0olderaaaaaaaaaaaaa-zzzzzz"},
	}
	testCases := []struct {
		name          string
		before, after []Bucket
		clusterIDs    []string
		scope         InventoryScope
		want          BucketDiff
	}{
		{
			name: "account scope: the run's bucket is deleted, every other new bucket is a leftover",
			// The order of after differs from the result's: both lists come back sorted by name.
			before: baseline, after: after, clusterIDs: []string{testClusterID}, scope: AccountScope(),
			want: BucketDiff{
				RunRegistry: []Bucket{{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"}},
				Leftovers:   []Bucket{{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"}, {Name: "zz-new-by-someone"}},
			},
		},
		{
			name:   "lane scope: other runs' buckets are not the lane's, and are reported as not attributed",
			before: baseline, after: after, clusterIDs: []string{testClusterID}, scope: lane,
			want: BucketDiff{
				RunRegistry:   []Bucket{{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"}},
				NotAttributed: []Bucket{{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"}, {Name: "zz-new-by-someone"}},
			},
		},
		{
			name:   "cluster scope: other runs' buckets are not the lane's, and are reported as not attributed",
			before: baseline, after: after, clusterIDs: []string{testClusterID}, scope: cluster,
			want: BucketDiff{
				RunRegistry:   []Bucket{{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"}},
				NotAttributed: []Bucket{{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"}, {Name: "zz-new-by-someone"}},
			},
		},
		{
			name:   "cluster scope, no run cluster ID: the run's own registry bucket is reported as not attributed",
			before: baseline, after: []Bucket{{Name: runRegistryBucket}}, scope: cluster,
			want: BucketDiff{NotAttributed: []Bucket{{Name: runRegistryBucket}}},
		},
		{
			name:   "two run clusters",
			before: baseline, after: after, clusterIDs: []string{otherRunClusterID, testClusterID}, scope: lane,
			want: BucketDiff{
				RunRegistry: []Bucket{
					{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"},
					{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"},
				},
				NotAttributed: []Bucket{{Name: "zz-new-by-someone"}},
			},
		},
		{
			name:   "no run cluster ID: nothing is the run's, so the registry-looking bucket is a leftover",
			before: baseline, after: []Bucket{{Name: runRegistryBucket}}, scope: AccountScope(),
			want: BucketDiff{Leftovers: []Bucket{{Name: runRegistryBucket}}},
		},
		{
			name:   "lane scope, no run cluster ID: the run's own registry bucket is reported as not attributed",
			before: baseline, after: []Bucket{{Name: runRegistryBucket}}, scope: lane,
			want: BucketDiff{NotAttributed: []Bucket{{Name: runRegistryBucket}}},
		},
		{
			name:   "a bucket of the baseline is never the run's, whatever its name",
			before: []Bucket{{Name: runRegistryBucket}}, after: []Bucket{{Name: runRegistryBucket}},
			clusterIDs: []string{testClusterID}, scope: AccountScope(),
		},
		{
			name:   "a bucket deleted during the run is no leftover",
			before: baseline, after: nil, clusterIDs: []string{testClusterID}, scope: AccountScope(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(DiffBuckets(tc.before, tc.after, tc.clusterIDs, tc.scope)).To(Equal(tc.want))
		})
	}
}

// fakeBucketLister is an in-memory BucketLister with scripted listing errors, for the tests of CheckRegistryBuckets.
type fakeBucketLister struct {
	// buckets is the instance's current listing.
	buckets []Bucket
	// listErrs are the errors of the next ListBuckets calls, in order; a nil entry, or none left, lists.
	listErrs []error
	// calls counts the ListBuckets calls.
	calls int
}

var _ BucketLister = &fakeBucketLister{}

func (f *fakeBucketLister) ListBuckets(context.Context) ([]Bucket, error) {
	f.calls++
	if len(f.listErrs) > 0 {
		err := f.listErrs[0]
		f.listErrs = f.listErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return slices.Clone(f.buckets), nil
}

// apiError returns an APIError with the status code, as BucketService returns it.
func apiError(operation string, status int) error {
	return &APIError{Operation: operation, StatusCode: status, Message: http.StatusText(status)}
}

// TestCheckRegistryBuckets checks the ROKS lane's bucket check: one listing, no other request, the run's registry
// buckets that IBM still lists reported as remaining (IBM was asked to delete them), the other new buckets judged by
// the scope, and an error only for a failed listing.
func TestCheckRegistryBuckets(t *testing.T) {
	lane, err := NewLaneScope(DefaultNamePrefix, laneRunID, testVPCID)
	if err != nil {
		t.Fatalf("building the lane scope: %v", err)
	}
	cluster, err := NewClusterScope("capibm-e2e-lane01-roks")
	if err != nil {
		t.Fatalf("building the cluster scope: %v", err)
	}
	own := Bucket{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"}
	others := Bucket{Name: otherRegistryBucket, LocationConstraint: "eu-de-smart"}
	stranger := Bucket{Name: "zz-new-by-someone", LocationConstraint: "eu-de-standard"}
	shared := Bucket{Name: sharedBucket, LocationConstraint: "eu-de-standard"}

	testCases := []struct {
		name       string
		api        *fakeBucketLister
		check      RegistryBucketCheck
		wantReport BucketCheckReport
		// wantRemainingErr and wantErr are substrings of RemainingError and Err; none means nil.
		wantRemainingErr []string
		wantErr          []string
	}{
		{
			name:       "IBM deleted the run's registry bucket: nothing remains",
			api:        &fakeBucketLister{buckets: []Bucket{shared}},
			check:      RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID}},
			wantReport: BucketCheckReport{},
		},
		{
			name:             "IBM still lists the run's registry bucket: it is named, and nothing is deleted",
			api:              &fakeBucketLister{buckets: []Bucket{shared, own}},
			check:            RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID}},
			wantReport:       BucketCheckReport{Remaining: []Bucket{own}},
			wantRemainingErr: []string{own.Name, "deleteOpenShiftRegistryCOSBucket=true", "deletes no bucket"},
			wantErr:          []string{own.Name},
		},
		{
			name: "account scope: every other new bucket fails the check, named, and is never touched",
			api:  &fakeBucketLister{buckets: []Bucket{shared, stranger, others}},
			check: RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID},
				Scope: AccountScope()},
			wantReport: BucketCheckReport{Leftovers: []Bucket{others, stranger}},
			wantErr:    []string{others.Name + ", " + stranger.Name, "left untouched"},
		},
		{
			name: "lane scope: other new buckets are not the lane's; reported without an error",
			api:  &fakeBucketLister{buckets: []Bucket{shared, stranger, others}},
			check: RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID},
				Scope: lane},
			wantReport: BucketCheckReport{NotAttributed: []Bucket{others, stranger}},
		},
		{
			name:       "lane scope, no run cluster ID: the run's own registry bucket is reported, without an error",
			api:        &fakeBucketLister{buckets: []Bucket{shared, own}},
			check:      RegistryBucketCheck{Baseline: []Bucket{shared}, Scope: lane},
			wantReport: BucketCheckReport{NotAttributed: []Bucket{own}},
		},
		{
			name: "cluster scope: other new buckets are not the lane's; reported without an error",
			api:  &fakeBucketLister{buckets: []Bucket{shared, stranger, others}},
			check: RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID},
				Scope: cluster.WithClusterIDs([]string{testClusterID})},
			wantReport: BucketCheckReport{NotAttributed: []Bucket{others, stranger}},
		},
		{
			name: "cluster scope: the run's registry bucket that IBM still lists remains, and fails the check",
			api:  &fakeBucketLister{buckets: []Bucket{shared, own, stranger}},
			check: RegistryBucketCheck{Baseline: []Bucket{shared}, RunClusterIDs: []string{testClusterID},
				Scope: cluster.WithClusterIDs([]string{testClusterID})},
			wantReport:       BucketCheckReport{Remaining: []Bucket{own}, NotAttributed: []Bucket{stranger}},
			wantRemainingErr: []string{own.Name},
			wantErr:          []string{own.Name},
		},
		{
			name:       "account scope, no run cluster ID: a registry-looking bucket is a leftover",
			api:        &fakeBucketLister{buckets: []Bucket{shared, own}},
			check:      RegistryBucketCheck{Baseline: []Bucket{shared}},
			wantReport: BucketCheckReport{Leftovers: []Bucket{own}},
			wantErr:    []string{own.Name},
		},
		{
			name:             "a remaining bucket and a leftover are both named",
			api:              &fakeBucketLister{buckets: []Bucket{own, stranger}},
			check:            RegistryBucketCheck{RunClusterIDs: []string{testClusterID}},
			wantReport:       BucketCheckReport{Remaining: []Bucket{own}, Leftovers: []Bucket{stranger}},
			wantRemainingErr: []string{own.Name},
			wantErr:          []string{own.Name, stranger.Name},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			report, err := CheckRegistryBuckets(context.Background(), tc.api, tc.check)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(tc.api.calls).To(Equal(1), "one listing, no other request")
			g.Expect(report).To(Equal(tc.wantReport))
			expectErrorContaining(g, report.RemainingError(), tc.wantRemainingErr)
			expectErrorContaining(g, report.Err(), tc.wantErr)
		})
	}

	t.Run("a failed listing is the only error and reports nothing", func(t *testing.T) {
		g := NewWithT(t)
		api := &fakeBucketLister{buckets: []Bucket{own}, listErrs: []error{apiError("ListBuckets", http.StatusForbidden)}}
		report, err := CheckRegistryBuckets(context.Background(), api,
			RegistryBucketCheck{RunClusterIDs: []string{testClusterID}})
		g.Expect(err).To(MatchError(And(ContainSubstring("listing the buckets"), ContainSubstring("HTTP 403"))))
		g.Expect(report).To(Equal(BucketCheckReport{}))
	})

	t.Run("a bucket IBM removes between two listings stops remaining", func(t *testing.T) {
		g := NewWithT(t)
		api := &fakeBucketLister{buckets: []Bucket{own}}
		check := RegistryBucketCheck{RunClusterIDs: []string{testClusterID}}
		first, err := CheckRegistryBuckets(context.Background(), api, check)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(first.RemainingError()).To(HaveOccurred())
		api.buckets = nil
		second, err := CheckRegistryBuckets(context.Background(), api, check)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(second.Err()).NotTo(HaveOccurred())
	})
}

// expectErrorContaining expects err to be nil when wants is empty, and otherwise to contain every one of wants.
//
// Parameters:
//   - g is the test's gomega.
//   - err is the error under test.
//   - wants are the substrings the error must contain.
func expectErrorContaining(g *WithT, err error, wants []string) {
	if len(wants) == 0 {
		g.Expect(err).NotTo(HaveOccurred())
		return
	}
	for _, want := range wants {
		g.Expect(err).To(MatchError(ContainSubstring(want)))
	}
}

func TestBucketCheckReportString(t *testing.T) {
	g := NewWithT(t)
	g.Expect(BucketCheckReport{}.String()).To(Equal("no new bucket: IBM deleted the registry buckets of the run's clusters\n"))
	report := BucketCheckReport{
		Remaining: []Bucket{{Name: runRegistryBucket, LocationConstraint: "eu-de-smart"}},
		Leftovers: []Bucket{{Name: "zz-new-by-someone", LocationConstraint: "eu-de-standard"}},
	}
	g.Expect(report.String()).To(Equal(
		"registry bucket " + runRegistryBucket + " (eu-de-smart) of a cluster of this run is still listed\n" +
			"leftover bucket zz-new-by-someone (eu-de-standard), left untouched: its name does not start with roks-<ID of a cluster of this run>-\n"))

	// The lane scope's report: the buckets it does not attribute to the run are named, so that none leaks unseen.
	laneReport := BucketCheckReport{NotAttributed: []Bucket{{Name: otherRegistryBucket, LocationConstraint: "us-south-smart"}}}
	g.Expect(laneReport.String()).To(Equal(
		"new bucket " + otherRegistryBucket + " (us-south-smart), not attributed to this run, left untouched: its name " +
			"does not start with roks-<ID of a cluster of this run>-; if it is the registry bucket of a cluster of this " +
			"run, IBM left it: delete it by hand\n"))
}

// TestSkippedRegistryBucketCheckMessage checks what a ROKS lane logs when -e2e.skip-resource-cleanup skips its registry
// bucket check. The flag does not skip the lane's delete step, so once that step deleted the Cluster the message must
// not claim that the clusters keep running: it says that IBM was asked to delete the buckets and that nothing checked
// it. Every variant names the instance and the bucket name prefixes, so that an operator finds the buckets.
func TestSkippedRegistryBucketCheckMessage(t *testing.T) {
	ids := []string{testClusterID, otherRunClusterID}
	prefixes := "roks-" + testClusterID + "-..., roks-" + otherRunClusterID + "-..."
	testCases := []struct {
		name           string
		clusterIDs     []string
		clusterDeleted bool
		want           []string
		wantNot        []string
	}{
		{
			name: "the delete step deleted the Cluster", clusterIDs: ids, clusterDeleted: true,
			want: []string{"Skipping the registry bucket check (-e2e.skip-resource-cleanup). The delete step deleted the " +
				"lane's Cluster, so CAPIBM's DELETE asked IBM to delete the registry buckets of the clusters [" +
				testClusterID + " " + otherRunClusterID + "] with them (spec.deletion.registryBucket Delete), and nothing " +
				"checked that IBM did: once IBM answers 404 for those clusters, look in COS instance " + testCOSInstanceCRN +
				" for buckets named " + prefixes + " and delete those that remain by hand"},
			wantNot: []string{"keep running", "may still run"},
		},
		{
			name: "the delete step did not delete the Cluster", clusterIDs: ids,
			want: []string{"The delete step did not delete the lane's Cluster, so the clusters [" + testClusterID + " " +
				otherRunClusterID + "] may still run, with their registry buckets named " + prefixes + " in COS instance " +
				testCOSInstanceCRN, "deleteOpenShiftRegistryCOSBucket=true"},
			wantNot: []string{"CAPIBM's DELETE asked IBM"},
		},
		{
			name: "no cluster ID was recorded",
			want: []string{"Skipping the registry bucket check (-e2e.skip-resource-cleanup): the run recorded no IBM " +
				"cluster ID, so no bucket in COS instance " + testCOSInstanceCRN + " can be attributed to it"},
			wantNot: []string{"roks-"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			message := SkippedRegistryBucketCheckMessage(testCOSInstanceCRN, tc.clusterIDs, tc.clusterDeleted)
			for _, want := range tc.want {
				g.Expect(message).To(ContainSubstring(want))
			}
			for _, notWanted := range tc.wantNot {
				g.Expect(message).NotTo(ContainSubstring(notWanted))
			}
		})
	}
}
