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
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// This file is the registry bucket check of the ROKS lane.
//
// A ROKS cluster on VPC is created with a Cloud Object Storage instance (openShift.imageRegistry.cos, which the ROKS
// lane points at COS_INSTANCE_CRN by CRN, GUID or name, cosreference.go), and IBM creates a bucket in that instance to
// back the cluster's internal image registry. Deleting the cluster keeps the bucket and everything in it unless the
// DELETE carries deleteOpenShiftRegistryCOSBucket=true, which asks IBM to delete the bucket and its service key. The
// lane's cluster is created with spec.deletion.registryBucket: Delete (DELETION_REGISTRY_BUCKET in the e2e config), so
// CAPIBM's DELETE carries that parameter, and so do the DELETEs of the IBM backstop and the janitor
// (ClusterService.DeleteCluster).
// The inventory diff (inventory.go) lists no buckets and would not notice a bucket that IBM left.
//
// So the ROKS lane lists the instance's buckets before it creates anything and, once IBM answers 404 for its cluster,
// waits, bounded, until IBM no longer lists a new bucket named after that cluster, and fails naming the bucket if one
// remains (CheckRegistryBuckets). That proves live that CAPIBM's DELETE asked for the deletion and that IBM carried it
// out. The e2e tooling deletes no bucket itself: a bucket IBM left is a finding to report, not something to clean up
// silently. It touches no other new bucket either: the account scope fails the lane naming them, and the lane and
// cluster scopes only report them as not attributed to the run.

// COSInstanceCRNVariable is the e2e configuration variable with the CRN of the Cloud Object Storage instance that the
// ROKS lane's clusters store their image registry in, and whose buckets the lane checks.
const COSInstanceCRNVariable = "COS_INSTANCE_CRN"

// registryBucketPrefix starts the name of every ROKS registry bucket that the check attributes to a cluster, which it
// takes to be roks-<cluster ID>-<random suffix>: the form IBM was observed to create (managed.RegistryBucketNamePattern,
// for example roks-dc3n7nkf024gfd3v55f0-c451) and documents for a registry bucket created by hand
// (https://cloud.ibm.com/docs/openshift?topic=openshift-registry#cos-registry-steps, "Configuring the COS bucket"). A
// new bucket of another form is never attributed to the run (see DiffBuckets for what each scope does with those).
const registryBucketPrefix = "roks-"

// cosInstanceCRNPattern is the rule of the IBMCloudManagedControlPlane API for
// spec.openShift.imageRegistry.cos.reference.crn (api/managed/controlplane/v1alpha1), so that the lane refuses a CRN
// before it creates anything that the API server would refuse later. It admits no white space, so a value with a
// trailing newline is refused too.
var cosInstanceCRNPattern = regexp.MustCompile(`^crn:v1:[^:\s]+:[^:\s]+:cloud-object-storage:[^:\s]+:a/[^:\s]+:[^:\s]+::$`)

// cosLocationPattern accepts the COS locations that IBM's endpoints are named after: regions such as "us-south", the
// cross-region geographies "us", "eu" and "ap", and single sites such as "ams03"
// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-endpoints). It never accepts a dot, a
// slash or a colon, so a location cannot turn an endpoint into another host.
var cosLocationPattern = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// Bucket is one bucket of a Cloud Object Storage instance, as the extended bucket listing returns it.
type Bucket struct {
	// Name is the bucket name. Bucket names are unique across all of Cloud Object Storage, so the name identifies the
	// bucket across listings.
	Name string
	// LocationConstraint is IBM's location and storage class of the bucket, for example "us-south-smart" or
	// "eu-de-standard"; the check only reports it.
	LocationConstraint string
	// Created is the bucket's creation time; zero when IBM sent none.
	Created time.Time
}

// BucketLister lists the buckets of one Cloud Object Storage instance. BucketService implements it.
type BucketLister interface {
	// ListBuckets returns every bucket of the instance, whatever its location.
	ListBuckets(ctx context.Context) ([]Bucket, error)
}

// ValidateCOSInstanceCRN returns an error unless crn has the form of a Cloud Object Storage instance CRN: the form that
// the IBMCloudManagedControlPlane API accepts for openShift.imageRegistry.cos.reference.crn,
// crn:v1:<cname>:<ctype>:cloud-object-storage:<location>:a/<account ID>:<instance GUID>:: (cosInstanceCRNPattern), so
// neither a bucket CRN nor one of another service.
//
// Parameters:
//   - crn is the value of COSInstanceCRNVariable.
func ValidateCOSInstanceCRN(crn string) error {
	if !cosInstanceCRNPattern.MatchString(crn) {
		return fmt.Errorf("%s %q is not the CRN of a Cloud Object Storage instance: set the CRN (for example "+
			"crn:v1:bluemix:public:cloud-object-storage:global:a/<account ID>:<instance GUID>::) of the standard COS "+
			"instance that the ROKS clusters store their image registry in", COSInstanceCRNVariable, crn)
	}
	return nil
}

// RegistryBucketNamePrefix returns "roks-<cluster ID>-", the start of the name of every registry bucket that the
// check attributes to the cluster (RegistryBucketOwner). The lanes also name it in their messages, so that an operator
// can find a registry bucket that IBM left behind or that a skipped check did not look at.
//
// Parameters:
//   - clusterID is the IBM ID of a ROKS cluster.
func RegistryBucketNamePrefix(clusterID string) string {
	return registryBucketPrefix + clusterID + "-"
}

// RegistryBucketOwner returns the ID, among clusterIDs, of the ROKS cluster that the bucket name belongs to: the name
// starts with the cluster's RegistryBucketNamePrefix and goes on after it. That prefix is the only proof of ownership
// the check accepts. An entry that is not an IBM cluster ID (ValidateClusterID), "" in particular, never matches, so
// a bucket can never be attributed to a missing ID. IBM cluster IDs contain no hyphen, so at most one ID matches.
//
// Parameters:
//   - name is a bucket name.
//   - clusterIDs are the IBM IDs of the run's clusters.
func RegistryBucketOwner(name string, clusterIDs []string) (string, bool) {
	for _, id := range clusterIDs {
		if ValidateClusterID(id) != nil {
			continue
		}
		prefix := RegistryBucketNamePrefix(id)
		if strings.HasPrefix(name, prefix) && len(name) > len(prefix) {
			return id, true
		}
	}
	return "", false
}

// BucketDiff is what a run added to a Cloud Object Storage instance, split by the lane's leftover scope.
type BucketDiff struct {
	// RunRegistry are the new buckets named after one of the run's clusters (RegistryBucketOwner): the registry
	// buckets IBM created for them, which IBM was asked to delete with their clusters.
	RunRegistry []Bucket
	// Leftovers are the other new buckets in the account scope. The lane fails naming them and never touches them.
	Leftovers []Bucket
	// NotAttributed are the other new buckets in the lane and cluster scopes. The lane never touches them and does not
	// fail on them, because nothing proves they are the run's, but it reports them: one of them may still be the run's
	// own registry bucket, if IBM named it in another form or the lane never learnt its cluster's ID.
	NotAttributed []Bucket
}

// DiffBuckets returns the buckets of after that are not in before, split into the run's registry buckets and the
// other new buckets, each list sorted by name. A bucket that was already in before is never the run's, whatever its
// name, so it is in no list. Buckets that disappeared during the run are not reported.
//
// The scope decides about the other new buckets, as it does for the inventory diff: the account scope reports every
// one of them as a leftover, whoever created it; the lane and cluster scopes report them as not attributed to the
// run, because only the name of a registry bucket says which cluster, and so which run, it belongs to.
//
// Parameters:
//   - before is the listing taken before the lane created anything.
//   - after is the listing taken after the run's clusters were gone.
//   - runClusterIDs are the IBM IDs of the run's clusters.
//   - scope is the lane's leftover scope.
func DiffBuckets(before, after []Bucket, runClusterIDs []string, scope InventoryScope) BucketDiff {
	known := make(map[string]bool, len(before))
	for _, bucket := range before {
		known[bucket.Name] = true
	}
	var diff BucketDiff
	for _, bucket := range after {
		if known[bucket.Name] {
			continue
		}
		if _, ok := RegistryBucketOwner(bucket.Name, runClusterIDs); ok {
			diff.RunRegistry = append(diff.RunRegistry, bucket)
			continue
		}
		if scope.Scope() == LeftoverScopeAccount {
			diff.Leftovers = append(diff.Leftovers, bucket)
		} else {
			diff.NotAttributed = append(diff.NotAttributed, bucket)
		}
	}
	slices.SortFunc(diff.RunRegistry, compareBuckets)
	slices.SortFunc(diff.Leftovers, compareBuckets)
	slices.SortFunc(diff.NotAttributed, compareBuckets)
	return diff
}

// RegistryBucketCheck configures CheckRegistryBuckets.
type RegistryBucketCheck struct {
	// Baseline is the instance's bucket listing taken before the lane created anything.
	Baseline []Bucket
	// RunClusterIDs are the IBM IDs of the run's clusters. IBM must answer 404 for every one of them before the check
	// counts: IBM deletes a registry bucket only with its cluster.
	RunClusterIDs []string
	// Scope is the lane's leftover scope (see DiffBuckets).
	Scope InventoryScope
}

// BucketCheckReport is what one listing of CheckRegistryBuckets found.
type BucketCheckReport struct {
	// Remaining are the run's registry buckets that IBM still lists, although the DELETE of their clusters asked IBM
	// to delete them. Each fails the check once the lane's wait for them is over (RemainingError).
	Remaining []Bucket
	// Leftovers are the other new buckets in the account scope, untouched; each fails the check.
	Leftovers []Bucket
	// NotAttributed are the other new buckets in the lane and cluster scopes, untouched; they do not fail the check.
	NotAttributed []Bucket
}

// RemainingError returns nil when IBM lists none of the run's registry buckets, and otherwise an error that names each
// one, so that the run's report says which bucket IBM left and where.
func (r BucketCheckReport) RemainingError() error {
	if len(r.Remaining) == 0 {
		return nil
	}
	return fmt.Errorf("IBM still lists the registry buckets %s of the run's clusters, although their DELETE asked IBM to "+
		"delete them (deleteOpenShiftRegistryCOSBucket=true); the e2e tooling deletes no bucket: delete them by hand "+
		"once you have recorded the finding", bucketNames(r.Remaining))
}

// Err returns nil when the listing shows nothing that fails the check, and otherwise one error that names every
// remaining registry bucket of the run (RemainingError) and every leftover of the account scope.
func (r BucketCheckReport) Err() error {
	var errs []error
	if err := r.RemainingError(); err != nil {
		errs = append(errs, err)
	}
	if len(r.Leftovers) > 0 {
		errs = append(errs, fmt.Errorf("new buckets that are not the registry bucket of a cluster of this run, left "+
			"untouched: %s; delete them by hand once you know whose they are", bucketNames(r.Leftovers)))
	}
	return errors.Join(errs...)
}

// String renders the report for the suite log, one bucket per line.
func (r BucketCheckReport) String() string {
	var b strings.Builder
	for _, bucket := range r.Remaining {
		fmt.Fprintf(&b, "registry bucket %s (%s) of a cluster of this run is still listed\n", bucket.Name,
			bucket.LocationConstraint)
	}
	for _, bucket := range r.Leftovers {
		fmt.Fprintf(&b, "leftover bucket %s (%s), left untouched: its name does not start with %s<ID of a cluster of "+
			"this run>-\n", bucket.Name, bucket.LocationConstraint, registryBucketPrefix)
	}
	for _, bucket := range r.NotAttributed {
		fmt.Fprintf(&b, "new bucket %s (%s), not attributed to this run, left untouched: its name does not start with "+
			"%s<ID of a cluster of this run>-; if it is the registry bucket of a cluster of this run, IBM left it: "+
			"delete it by hand\n", bucket.Name, bucket.LocationConstraint, registryBucketPrefix)
	}
	if b.Len() == 0 {
		return "no new bucket: IBM deleted the registry buckets of the run's clusters\n"
	}
	return b.String()
}

// SkippedRegistryBucketCheckMessage is the suite log line of a ROKS lane whose registry bucket check is skipped
// (-e2e.skip-resource-cleanup). The flag skips only the cleanup nodes, not the lane's delete step, so what is left
// depends on whether that step deleted the lane's Cluster. If it did, CAPIBM's DELETE asked IBM to delete the
// clusters' registry buckets with them (the lane runs with spec.deletion.registryBucket Delete), and the clusters no
// longer run: the message says that nothing checked whether IBM deleted the buckets and where to look. If it did not,
// the clusters may still run, with their buckets. Either way it names the instance and the bucket name prefixes, so
// that an operator can find what the skipped check would have looked at.
//
// Parameters:
//   - instance is the CRN of the Cloud Object Storage instance (COSInstanceCRNVariable).
//   - clusterIDs are the IBM IDs of the run's clusters.
//   - clusterDeleted is true once the lane's delete step saw its Cluster deleted.
func SkippedRegistryBucketCheckMessage(instance string, clusterIDs []string, clusterDeleted bool) string {
	const skipped = "Skipping the registry bucket check (-e2e.skip-resource-cleanup)"
	if len(clusterIDs) == 0 {
		return fmt.Sprintf("%s: the run recorded no IBM cluster ID, so no bucket in COS instance %s can be attributed "+
			"to it", skipped, instance)
	}
	prefixes := make([]string, 0, len(clusterIDs))
	for _, id := range clusterIDs {
		prefixes = append(prefixes, RegistryBucketNamePrefix(id)+"...")
	}
	if clusterDeleted {
		return fmt.Sprintf("%s. The delete step deleted the lane's Cluster, so CAPIBM's DELETE asked IBM to delete the "+
			"registry buckets of the clusters %v with them (spec.deletion.registryBucket Delete), and nothing checked "+
			"that IBM did: once IBM answers 404 for those clusters, look in COS instance %s for buckets named %v and "+
			"delete those that remain by hand", skipped, clusterIDs, instance, strings.Join(prefixes, ", "))
	}
	return fmt.Sprintf("%s. The delete step did not delete the lane's Cluster, so the clusters %v may still run, with "+
		"their registry buckets named %v in COS instance %s; a deletion with deleteOpenShiftRegistryCOSBucket=true "+
		"(spec.deletion.registryBucket Delete, or the janitor) asks IBM to delete the buckets with the clusters: once "+
		"IBM answers 404 for them, look in the instance for those buckets and delete those that remain by hand",
		skipped, clusterIDs, strings.Join(prefixes, ", "), instance)
}

// CheckRegistryBuckets lists the instance's buckets once and compares the listing with the baseline (DiffBuckets): the
// run's registry buckets that IBM still lists, and the other new buckets of the scope. It sends no request but the
// listing and changes nothing. The returned error is the listing's only; what the listing shows is in the report
// (BucketCheckReport.Err), so that a caller can wait for IBM to delete the run's buckets (RemainingError) before it
// judges the leftovers.
//
// Parameters:
//   - ctx bounds the listing.
//   - api lists the buckets of the COS instance, with the credentials that create the run's clusters.
//   - check is the baseline, the run's cluster IDs and the scope.
func CheckRegistryBuckets(ctx context.Context, api BucketLister, check RegistryBucketCheck) (BucketCheckReport, error) {
	after, err := api.ListBuckets(ctx)
	if err != nil {
		return BucketCheckReport{}, fmt.Errorf("registry bucket check: listing the buckets: %w", err)
	}
	diff := DiffBuckets(check.Baseline, after, check.RunClusterIDs, check.Scope)
	return BucketCheckReport{Remaining: diff.RunRegistry, Leftovers: diff.Leftovers, NotAttributed: diff.NotAttributed}, nil
}

// bucketNames returns the names of buckets, comma-separated, for an error message.
//
// Parameters:
//   - buckets are the buckets to name.
func bucketNames(buckets []Bucket) string {
	names := make([]string, 0, len(buckets))
	for _, bucket := range buckets {
		names = append(names, bucket.Name)
	}
	return strings.Join(names, ", ")
}

// compareBuckets orders buckets by name.
//
// Parameters:
//   - a and b are the buckets to order.
func compareBuckets(a, b Bucket) int {
	return cmp.Compare(a.Name, b.Name)
}
