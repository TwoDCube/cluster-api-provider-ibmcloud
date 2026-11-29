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
	"net/http"
	"testing"
	"time"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// janitorNow is the fixed "now" of the janitor tests.
var janitorNow = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

// ibmDate formats t as IBM's createdDate (the form observed on IBM Cloud).
func ibmDate(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05-0700")
}

// janitorFixture is a cluster list that holds one cluster for every rule of the janitor.
func janitorFixture() []map[string]any {
	old := ibmDate(janitorNow.Add(-6 * time.Hour))
	return []map[string]any{
		// Deleted: prefixed and older than JanitorMinimumAge.
		ibmCluster("c0stale1aaaaaaaaaaaa", "capibm-e2e-old111-iks", old, "normal"),
		ibmROKSCluster("c0stale2aaaaaaaaaaaa", "capibm-e2e-old222-roks", ibmDate(janitorNow.Add(-JanitorMinimumAge)), "warning"),
		// Kept: young (a run that may still be going).
		ibmCluster("c0youngaaaaaaaaaaaaa", "capibm-e2e-new333-iks", ibmDate(janitorNow.Add(-3*time.Hour)), "deploying"),
		// Never selected: no prefix, a lookalike prefix, the prefix without its separator.
		ibmCluster("c0foreignaaaaaaaaaaa", "production-iks", old, "normal"),
		ibmCluster("c0lookalikeaaaaaaaaa", "capibm-e2e2-old444-iks", old, "normal"),
		ibmCluster("c0bareprefixaaaaaaaa", "capibm-e2e", old, "normal"),
		// Kept: already deleting, unknown age.
		ibmCluster("c0deletingaaaaaaaaaa", "capibm-e2e-old555-iks", old, "deleting"),
		ibmCluster("c0nodateaaaaaaaaaaaa", "capibm-e2e-old666-iks", "yesterday", "normal"),
	}
}

func TestRunJanitorDeletesOnlyStalePrefixedClustersByID(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()

	report, err := RunJanitor(context.Background(), fake.clusterService("rg-e2e"), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow,
	})

	g.Expect(err).NotTo(HaveOccurred())
	// Exactly the two stale prefixed clusters, each addressed by its ID.
	g.Expect(fake.deletes()).To(ConsistOf("/global/v1/clusters/c0stale1aaaaaaaaaaaa", "/global/v1/clusters/c0stale2aaaaaaaaaaaa"))
	// The janitor asks IBM to delete the persistent storage of the stale clusters too, and the registry bucket of the
	// ROKS one, like the backstop for the run's own clusters, and its report says that it asked, not that IBM deleted
	// anything.
	g.Expect(fake.deleteQueries()).To(Equal([]string{"deleteResources=true",
		"deleteOpenShiftRegistryCOSBucket=true&deleteResources=true"}))
	g.Expect(report.PersistentStorage).To(Equal(kubernetesservice.DeletePersistentStorage))
	g.Expect(report.RegistryBucket).To(Equal(kubernetesservice.DeleteRegistryBucket))
	g.Expect(report.String()).To(MatchRegexp(`(?m)^deleted capibm-e2e-old111-iks \(ID c0stale1aaaaaaaaaaaa, created [^)]+\), ` +
		`asking IBM to delete its persistent storage$`))
	g.Expect(report.String()).To(MatchRegexp(`(?m)^deleted capibm-e2e-old222-roks \(ID c0stale2aaaaaaaaaaaa, created [^)]+\), ` +
		`asking IBM to delete its persistent storage and its registry bucket$`))
	for _, path := range fake.deletes() {
		for _, cluster := range janitorFixture() {
			g.Expect(path).NotTo(HaveSuffix("/"+cluster["name"].(string)), "a DELETE addressed a cluster by name")
		}
	}
	g.Expect(names(report.Deleted)).To(ConsistOf("capibm-e2e-old111-iks", "capibm-e2e-old222-roks"))
	skipped := map[string]string{}
	for _, s := range report.Skipped {
		skipped[s.Cluster.Name] = s.Reason
	}
	g.Expect(skipped).To(HaveLen(3))
	g.Expect(skipped["capibm-e2e-new333-iks"]).To(Equal("created 3h0m0s ago, younger than 5h10m0s"))
	g.Expect(skipped["capibm-e2e-old555-iks"]).To(Equal("IBM is already deleting it (state deleting)"))
	g.Expect(skipped["capibm-e2e-old666-iks"]).To(HavePrefix("its age is unknown"))
	// The report never names clusters outside the prefix.
	g.Expect(report.String()).NotTo(ContainSubstring("production-iks"))
	g.Expect(report.String()).NotTo(ContainSubstring("capibm-e2e2"))
}

// TestRunJanitorSendsEachClustersResourceGroup checks that an unscoped janitor addresses every DELETE with the resource
// group of the cluster it deletes, which IBM needs on every request that names a cluster, Confirmed by the IKS API
// team (2026-11-28): without it IBM may answer a live cluster with the 404 it gives a deleted one, which the janitor
// would report as already gone. A listed cluster without a resource group is not deleted but reported as failed.
func TestRunJanitorSendsEachClustersResourceGroup(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	// Older than JanitorMinimumAge, so that the janitor deletes each of them whatever the minimum is.
	old := ibmDate(janitorNow.Add(-JanitorMinimumAge - time.Hour))
	fake.clusters = []map[string]any{
		ibmClusterInGroup("c0groupaaaaaaaaaaaaa", "capibm-e2e-old111-iks", old, "normal", "rg-a"),
		ibmClusterInGroup("c0groupbbbbbbbbbbbbb", "capibm-e2e-old222-iks", old, "normal", "rg-b"),
		ibmClusterInGroup("c0nogroupaaaaaaaaaaa", "capibm-e2e-old333-iks", old, "normal", ""),
	}

	report, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow,
	})

	g.Expect(err).To(MatchError(ContainSubstring("DeleteCluster: the resource group of cluster c0nogroupaaaaaaaaaaa is empty")))
	groups := map[string]string{}
	for _, r := range fake.recorded() {
		if r.Method == http.MethodDelete {
			groups[r.Path] = r.Header.Get("X-Auth-Resource-Group")
		}
	}
	g.Expect(groups).To(Equal(map[string]string{
		"/global/v1/clusters/c0groupaaaaaaaaaaaaa": "rg-a",
		"/global/v1/clusters/c0groupbbbbbbbbbbbbb": "rg-b",
	}))
	g.Expect(names(report.Deleted)).To(ConsistOf("capibm-e2e-old111-iks", "capibm-e2e-old222-iks"))
	g.Expect(report.AlreadyGone).To(BeEmpty())
	g.Expect(report.Failed).To(HaveLen(1))
	g.Expect(report.Failed[0].Cluster.Name).To(Equal("capibm-e2e-old333-iks"))
}

func TestJanitorAndBackstopNeverDeleteOutsideTheResourceGroup(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	// IBM ignores X-Auth-Resource-Group in this answer (the fake server always does): a prefixed cluster older than
	// JanitorMinimumAge, named exactly like the run's cluster and created after the run started, sits in another
	// resource group.
	runStart := janitorNow.Add(-6 * time.Hour)
	created := ibmDate(runStart.Add(time.Minute))
	fake.clusters = []map[string]any{
		ibmClusterInGroup("c0otherrgaaaaaaaaaaa", "capibm-e2e-abc123-iks", created, "normal", "rg-other"),
		ibmClusterInGroup("c0nogroupaaaaaaaaaaa", "capibm-e2e-abc123-roks", created, "normal", ""),
	}
	service := fake.clusterService("rg-e2e")

	janitor, err := RunJanitor(context.Background(), service, JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow,
	})
	g.Expect(err).NotTo(HaveOccurred())
	backstop, err := DeleteRunClusters(context.Background(), service,
		[]string{"capibm-e2e-abc123-iks", "capibm-e2e-abc123-roks"}, runStart, false)
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(fake.deletes()).To(BeEmpty())
	g.Expect(janitor.Deleted).To(BeEmpty())
	g.Expect(backstop.Deleted).To(BeEmpty())
	// Clusters outside the scope are not even reported, like clusters without the prefix.
	g.Expect(janitor.String()).To(Equal("no matching cluster\n"))
	g.Expect(backstop.String()).To(Equal("no matching cluster\n"))
}

func TestRunJanitorDryRunSendsNoDelete(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()

	report, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow, DryRun: true,
	})

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(fake.deletes()).To(BeEmpty())
	g.Expect(report.DryRun).To(BeTrue())
	g.Expect(names(report.Deleted)).To(ConsistOf("capibm-e2e-old111-iks", "capibm-e2e-old222-roks"))
	g.Expect(report.String()).To(ContainSubstring("would delete (dry run) capibm-e2e-old111-iks (ID c0stale1aaaaaaaaaaaa"))
}

func TestRunJanitorRefusesAYoungMinimumAgeWithoutDeleting(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()

	_, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: time.Hour, Now: janitorNow,
	})

	g.Expect(err).To(MatchError(ContainSubstring("janitor minimum age 1h0m0s is shorter than 5h10m0s")))
	g.Expect(fake.deletes()).To(BeEmpty())
}

func TestRunJanitorRefusesAnInvalidPrefixWithoutDeleting(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()

	_, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: "c", MinAge: JanitorMinimumAge, Now: janitorNow,
	})

	g.Expect(err).To(MatchError(ContainSubstring(`E2E_NAME_PREFIX "c"`)))
	g.Expect(fake.deletes()).To(BeEmpty())
}

func TestRunJanitorListFailure(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.listStatus = http.StatusInternalServerError

	_, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow,
	})

	g.Expect(err).To(MatchError(ContainSubstring("janitor: listing clusters")))
	g.Expect(fake.deletes()).To(BeEmpty())
}

func TestRunJanitorContinuesAfterARefusedDeletion(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()
	fake.deleteStatus["c0stale1aaaaaaaaaaaa"] = http.StatusConflict
	fake.deleteStatus["c0stale2aaaaaaaaaaaa"] = http.StatusNotFound

	report, err := RunJanitor(context.Background(), fake.clusterService(""), JanitorOptions{
		NamePrefix: DefaultNamePrefix, MinAge: JanitorMinimumAge, Now: janitorNow,
	})

	g.Expect(err).To(MatchError(ContainSubstring("deleting cluster capibm-e2e-old111-iks (ID c0stale1aaaaaaaaaaaa): DeleteCluster: IBM Cloud answered HTTP 409")))
	g.Expect(fake.deletes()).To(HaveLen(2))
	g.Expect(report.Deleted).To(BeEmpty())
	g.Expect(names(report.AlreadyGone)).To(ConsistOf("capibm-e2e-old222-roks"))
	g.Expect(report.Failed).To(HaveLen(1))
	g.Expect(report.String()).To(ContainSubstring("NOT deleted: capibm-e2e-old111-iks"))
	g.Expect(report.String()).To(ContainSubstring("already gone: capibm-e2e-old222-roks"))
}

func TestPlanStaleClustersSkipsNameShapedIDs(t *testing.T) {
	g := NewWithT(t)
	old := ibmDate(janitorNow.Add(-6 * time.Hour))
	clusters := []Cluster{{ID: "capibm-e2e-old111-iks", Name: "capibm-e2e-old111-iks", CreatedDate: old, State: "normal"}}

	plan, err := PlanStaleClusters(clusters, DefaultNamePrefix, JanitorMinimumAge, janitorNow)

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(plan.Delete).To(BeEmpty())
	g.Expect(plan.Skipped).To(HaveLen(1))
	g.Expect(plan.Skipped[0].Reason).To(ContainSubstring("is not an IBM cluster ID"))
}

func TestDeleteRunClusters(t *testing.T) {
	runStart := janitorNow.Add(-2 * time.Hour)
	testCases := []struct {
		name        string
		clusters    []map[string]any
		wantDeletes []string
		wantSkipped []string
	}{
		{
			name: "the run's cluster, created after the run started",
			clusters: []map[string]any{
				ibmCluster("c0runaaaaaaaaaaaaaaa", "capibm-e2e-abc123-iks", ibmDate(runStart.Add(time.Minute)), "normal"),
			},
			wantDeletes: []string{"/global/v1/clusters/c0runaaaaaaaaaaaaaaa"},
		},
		{
			name: "clock skew within RunCleanupClockSkew",
			clusters: []map[string]any{
				ibmCluster("c0runaaaaaaaaaaaaaaa", "capibm-e2e-abc123-iks", ibmDate(runStart.Add(-RunCleanupClockSkew)), "normal"),
			},
			wantDeletes: []string{"/global/v1/clusters/c0runaaaaaaaaaaaaaaa"},
		},
		{
			name: "same name, created before the run started",
			clusters: []map[string]any{
				ibmCluster("c0earlieraaaaaaaaaaa", "capibm-e2e-abc123-iks", ibmDate(runStart.Add(-time.Hour)), "normal"),
			},
			wantSkipped: []string{"capibm-e2e-abc123-iks"},
		},
		{
			name: "only whole names: another run, a longer name and a foreign cluster stay",
			clusters: []map[string]any{
				ibmCluster("c0otherrunaaaaaaaaaa", "capibm-e2e-zzz999-iks", ibmDate(runStart.Add(time.Minute)), "normal"),
				ibmCluster("c0longeraaaaaaaaaaaa", "capibm-e2e-abc123-iks-2", ibmDate(runStart.Add(time.Minute)), "normal"),
				ibmCluster("c0foreignaaaaaaaaaaa", "production-iks", ibmDate(runStart.Add(time.Minute)), "normal"),
			},
		},
		{
			name: "already deleting",
			clusters: []map[string]any{
				ibmCluster("c0runaaaaaaaaaaaaaaa", "capibm-e2e-abc123-iks", ibmDate(runStart.Add(time.Minute)), "deleting"),
			},
			wantSkipped: []string{"capibm-e2e-abc123-iks"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			fake := newFakeIBM(t)
			fake.clusters = tc.clusters

			report, err := DeleteRunClusters(context.Background(), fake.clusterService(""), []string{"capibm-e2e-abc123-iks"}, runStart, false)

			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(fake.deletes()).To(ConsistOf(toAny(tc.wantDeletes)...))
			// The backstop asks IBM to delete the persistent storage of the run's own clusters, so that the run leaves no
			// volumes, and its report says that it asked, not that IBM deleted it.
			for _, query := range fake.deleteQueries() {
				g.Expect(query).To(Equal("deleteResources=true"))
			}
			if len(tc.wantDeletes) > 0 {
				g.Expect(report.String()).To(MatchRegexp(`^deleted capibm-e2e-abc123-iks \(ID c0runaaaaaaaaaaaaaaa, created [^)]+\), asking IBM to delete its persistent storage\n`))
			}
			skipped := make([]string, 0, len(report.Skipped))
			for _, s := range report.Skipped {
				skipped = append(skipped, s.Cluster.Name)
			}
			g.Expect(skipped).To(ConsistOf(toAny(tc.wantSkipped)...))
		})
	}
}

func TestPlanRunClustersValidation(t *testing.T) {
	g := NewWithT(t)
	_, err := PlanRunClusters(nil, nil, janitorNow)
	g.Expect(err).To(MatchError(ContainSubstring("run cleanup needs the full cluster names of the run")))
	_, err = PlanRunClusters(nil, []string{""}, janitorNow)
	g.Expect(err).To(MatchError(ContainSubstring("run cleanup needs the full cluster names of the run")))
	_, err = PlanRunClusters(nil, []string{"capibm-e2e-abc123-iks"}, time.Time{})
	g.Expect(err).To(MatchError(ContainSubstring("run cleanup needs the run's start time")))
}

func TestDeleteRunClustersListFailure(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.listStatus = http.StatusUnauthorized

	_, err := DeleteRunClusters(context.Background(), fake.clusterService(""), []string{"capibm-e2e-abc123-iks"}, janitorNow, false)

	g.Expect(err).To(MatchError(ContainSubstring("run cleanup: listing clusters")))
	g.Expect(fake.deletes()).To(BeEmpty())
}

func TestDeleteRunClustersInvalidNames(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIBM(t)
	fake.clusters = janitorFixture()

	_, err := DeleteRunClusters(context.Background(), fake.clusterService(""), nil, janitorNow, false)

	g.Expect(err).To(MatchError(ContainSubstring("run cleanup: run cleanup needs the full cluster names")))
	g.Expect(fake.deletes()).To(BeEmpty())
}

func TestExecutePlanWithFakeAPI(t *testing.T) {
	g := NewWithT(t)
	api := &recordingAPI{errs: map[string]error{"c0bbbbbbbbbbbbbbbbbb": errors.New("connection reset")}}
	plan := DeletionPlan{Delete: []Cluster{
		{ID: "c0aaaaaaaaaaaaaaaaaa", Name: "capibm-e2e-a-iks", Type: "kubernetes", ResourceGroupID: "rg-a"},
		{ID: "c0bbbbbbbbbbbbbbbbbb", Name: "capibm-e2e-b-roks", Type: "openshift", ResourceGroupID: "rg-b"},
	}, PersistentStorage: kubernetesservice.DeletePersistentStorage, RegistryBucket: kubernetesservice.DeleteRegistryBucket}

	report, err := ExecutePlan(context.Background(), api, plan, false)

	g.Expect(api.deleted).To(Equal([]string{"c0aaaaaaaaaaaaaaaaaa", "c0bbbbbbbbbbbbbbbbbb"}))
	g.Expect(api.resourceGroups).To(Equal([]string{"rg-a", "rg-b"}), "every DELETE carries its cluster's own resource group")
	g.Expect(api.options).To(Equal([]kubernetesservice.DeleteClusterOptions{
		{PersistentStorage: kubernetesservice.DeletePersistentStorage},
		{PersistentStorage: kubernetesservice.DeletePersistentStorage, RegistryBucket: kubernetesservice.DeleteRegistryBucket},
	}), "every DELETE carries the plan's storage choice, and only the ROKS cluster's its registry bucket choice")
	g.Expect(err).To(MatchError(ContainSubstring("deleting cluster capibm-e2e-b-roks (ID c0bbbbbbbbbbbbbbbbbb): connection reset")))
	g.Expect(names(report.Deleted)).To(ConsistOf("capibm-e2e-a-iks"))
	g.Expect(report.Failed).To(HaveLen(1))
}

// TestExecutePlanRefusesAPlanWithoutAStorageChoice checks that a plan that does not say what happens to the
// persistent storage sends nothing, not even in a dry run: only PlanStaleClusters and PlanRunClusters build plans, and
// each sets the choice, so a plan without one is a programming error that must not reach IBM.
func TestExecutePlanRefusesAPlanWithoutAStorageChoice(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprintf("dry run %t", dryRun), func(t *testing.T) {
			g := NewWithT(t)
			api := &recordingAPI{}
			plan := DeletionPlan{Delete: []Cluster{{ID: "c0aaaaaaaaaaaaaaaaaa", Name: "capibm-e2e-a-iks"}},
				RegistryBucket: kubernetesservice.DeleteRegistryBucket}

			report, err := ExecutePlan(context.Background(), api, plan, dryRun)

			g.Expect(err).To(MatchError(ContainSubstring(`deletion plan: the persistent storage choice "" is neither "Retain" nor "Delete"`)))
			g.Expect(api.deleted).To(BeEmpty())
			g.Expect(report.Deleted).To(BeEmpty())
		})
	}
}

// TestExecutePlanRefusesAPlanWithoutARegistryBucketChoice checks the same for the registry bucket: a plan decides for
// every ROKS cluster it may meet, so a plan without the choice, or with one that is not IBM's, sends nothing, even
// when it holds no ROKS cluster.
func TestExecutePlanRefusesAPlanWithoutARegistryBucketChoice(t *testing.T) {
	for _, bucket := range []kubernetesservice.RegistryBucket{"", "delete"} {
		t.Run(fmt.Sprintf("%q", bucket), func(t *testing.T) {
			g := NewWithT(t)
			api := &recordingAPI{}
			plan := DeletionPlan{Delete: []Cluster{{ID: "c0aaaaaaaaaaaaaaaaaa", Name: "capibm-e2e-a-iks"}},
				PersistentStorage: kubernetesservice.DeletePersistentStorage, RegistryBucket: bucket}

			report, err := ExecutePlan(context.Background(), api, plan, false)

			g.Expect(err).To(MatchError(ContainSubstring(fmt.Sprintf(`deletion plan: the registry bucket choice %q is `+
				`neither "Retain" nor "Delete"`, bucket))))
			g.Expect(api.deleted).To(BeEmpty())
			g.Expect(report.Deleted).To(BeEmpty())
		})
	}
}

// TestPlansChooseThePersistentStorage locks that both plans ask IBM to delete the persistent storage of the clusters
// they delete, and the registry bucket of a ROKS cluster: the backstop's plan of the run's own clusters and the
// janitor's plan of stale clusters alike, also when they select nothing, so that no e2e deletion leaves billed volumes
// or a registry bucket behind.
func TestPlansChooseThePersistentStorage(t *testing.T) {
	g := NewWithT(t)
	stale, err := PlanStaleClusters(nil, DefaultNamePrefix, JanitorMinimumAge, janitorNow)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(stale.PersistentStorage).To(Equal(kubernetesservice.DeletePersistentStorage))
	g.Expect(stale.RegistryBucket).To(Equal(kubernetesservice.DeleteRegistryBucket))
	run, err := PlanRunClusters(nil, []string{"capibm-e2e-abc123-iks"}, janitorNow)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(run.PersistentStorage).To(Equal(kubernetesservice.DeletePersistentStorage))
	g.Expect(run.RegistryBucket).To(Equal(kubernetesservice.DeleteRegistryBucket))
}

// TestDeleteRunClustersAsksForTheRegistryBucketOfAROKSCluster checks the backstop of the ROKS lane: its DELETE of the
// run's ROKS cluster also asks IBM to delete the cluster's registry bucket, which the lane's bucket check then verifies.
func TestDeleteRunClustersAsksForTheRegistryBucketOfAROKSCluster(t *testing.T) {
	g := NewWithT(t)
	runStart := janitorNow.Add(-time.Hour)
	fake := newFakeIBM(t)
	fake.clusters = []map[string]any{
		ibmROKSCluster("c0runaaaaaaaaaaaaaaa", "capibm-e2e-abc123-roks", ibmDate(runStart.Add(time.Minute)), "normal"),
	}

	report, err := DeleteRunClusters(context.Background(), fake.clusterService(""), []string{"capibm-e2e-abc123-roks"},
		runStart, false)

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(fake.deleteQueries()).To(Equal([]string{"deleteOpenShiftRegistryCOSBucket=true&deleteResources=true"}))
	g.Expect(report.String()).To(HaveSuffix(", asking IBM to delete its persistent storage and its registry bucket\n"))
}

func TestDeletionReportStringEmpty(t *testing.T) {
	g := NewWithT(t)
	g.Expect(DeletionReport{}.String()).To(Equal("no matching cluster\n"))
}

// recordingAPI is a ClusterAPI that records the deleted IDs, their resource groups and their deletion choices and fails
// the IDs in errs.
type recordingAPI struct {
	deleted        []string
	resourceGroups []string
	options        []kubernetesservice.DeleteClusterOptions
	errs           map[string]error
}

func (a *recordingAPI) ListClusters(context.Context) ([]Cluster, error) { return nil, nil }

func (a *recordingAPI) DeleteCluster(_ context.Context, clusterID, resourceGroupID string, options kubernetesservice.DeleteClusterOptions) error {
	a.deleted = append(a.deleted, clusterID)
	a.resourceGroups = append(a.resourceGroups, resourceGroupID)
	a.options = append(a.options, options)
	return a.errs[clusterID]
}

// names returns the cluster names.
func names(clusters []Cluster) []string {
	out := make([]string, 0, len(clusters))
	for _, c := range clusters {
		out = append(out, c.Name)
	}
	return out
}

// toAny converts a want list for ConsistOf; an empty list means "none".
func toAny(values []string) []any {
	out := make([]any, 0, len(values))
	for _, v := range values {
		out = append(out, v)
	}
	return out
}
