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

package managed

// The upgrade path cache: IBM's upgrade path of a cluster's master (kubernetesservice.ListMasterUpgrades), cached by
// the VersionsCache like IBM's offered versions. The control plane reads it on every reconcile of an initialized
// control plane, for status.availableDistributionVersions and status.availablePatchVersion, and before a master
// update; IBM changes it only when it publishes a version or when the master's own version moves. So an answer is
// reused for the cache's TTL, but never for another master version: the master version is part of the key, and a
// master that moved (an update CAPIBM requested, or a patch IBM applied) is asked again at once. A failed read is held
// like a failed listing (failureHold), so that an IBM outage is not called on every reconcile.

import (
	"context"
	"fmt"
	"slices"
	"time"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
)

// upgradesKey keys one cached upgrade path: the identity whose client read it and the region that selected the
// client's URL (as versionsKey, so that one identity's answer never answers another's question), and the IBM cluster.
// The master version is in the entry, not the key, so that a cluster keeps one entry, whichever versions its master
// passes through.
type upgradesKey struct {
	identity  credentials.IdentityKey
	region    string
	clusterID string
}

// upgradesEntry is one cached upgrade path: the answer or the error of a failed read, how long that error is held, the
// master version it was read for, and when.
type upgradesEntry struct {
	masterVersion string
	upgrades      kubernetesservice.MasterUpgrades
	err           error
	hold          time.Duration
	fetchedAt     time.Time
}

// MasterUpgrades returns the cached upgrade path of one cluster's master, calling list on a miss, once the entry is
// the cache's TTL old (a failed read: once its hold is over, failureHold), or when the entry was read for another
// master version. Like Get, an error of list is returned and held, except the caller's own context ending, and an error
// for its own arguments is returned without a call. The result is a copy: a caller that changes it does not change the
// cache. Entries whose answer or hold has run out are dropped whenever a new one is stored, so that the cache holds at
// most the clusters read within the last TTL.
//
// Parameters:
//   - ctx is passed to list.
//   - key is the identity whose client list uses; it must not be the zero key.
//   - region is the IBM Cloud region of that client; it must not be empty.
//   - clusterID is the IBM cluster ID; it must not be empty.
//   - masterVersion is the version the master runs, without IBM's " (pending)" marker, for example "1.36.5_1537"; it
//     must not be empty.
//   - list reads the path, normally the identity's KubernetesService.ListMasterUpgrades for the cluster and its
//     resource group.
func (c *VersionsCache) MasterUpgrades(ctx context.Context, key credentials.IdentityKey, region, clusterID, masterVersion string,
	list func(context.Context) (*kubernetesservice.MasterUpgrades, error)) (*kubernetesservice.MasterUpgrades, error) {
	if key.Kind == "" || region == "" || clusterID == "" || masterVersion == "" || list == nil {
		return nil, fmt.Errorf("managed: VersionsCache.MasterUpgrades needs an identity key, a region, a cluster ID, a master "+
			"version and a list function, got key %q, region %q, cluster %q, master version %q, list set %t",
			key, region, clusterID, masterVersion, list != nil)
	}
	cacheKey := upgradesKey{identity: key, region: region, clusterID: clusterID}

	c.mu.Lock()
	entry, ok := c.upgrades[cacheKey]
	c.mu.Unlock()
	if ok && entry.masterVersion == masterVersion {
		age := c.clock.Since(entry.fetchedAt)
		switch {
		case entry.err != nil && age < entry.hold:
			return nil, entry.err
		case entry.err == nil && age < c.ttl:
			return copyMasterUpgrades(entry.upgrades), nil
		}
	}

	// list runs without the lock: it is an IBM call, and one slow cluster must not block the others. Two concurrent
	// misses both call IBM once, which is harmless.
	upgrades, err := list(ctx)
	if err == nil && upgrades == nil {
		err = fmt.Errorf("managed: reading the upgrade path of IBM cluster %s returned no answer and no error", clusterID)
	}
	if err != nil {
		if ctx.Err() == nil {
			c.storeUpgrades(cacheKey, upgradesEntry{masterVersion: masterVersion, err: err,
				hold: c.failureHold(kubernetesservice.OpListMasterUpgrades, err), fetchedAt: c.clock.Now()})
		}
		return nil, err
	}
	stored := copyMasterUpgrades(*upgrades)
	c.storeUpgrades(cacheKey, upgradesEntry{masterVersion: masterVersion, upgrades: *stored, fetchedAt: c.clock.Now()})
	return copyMasterUpgrades(*stored), nil
}

// storeUpgrades records entry as the upgrade path of key and drops every other entry that can no longer answer: an
// answer older than the TTL or an error whose hold is over.
//
// Parameters:
//   - key is the (identity, region, cluster) the entry belongs to.
//   - entry is the answer or the error of a failed read.
func (c *VersionsCache) storeUpgrades(key upgradesKey, entry upgradesEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	for other, old := range c.upgrades {
		limit := c.ttl
		if old.err != nil {
			limit = old.hold
		}
		if now.Sub(old.fetchedAt) >= limit {
			delete(c.upgrades, other)
		}
	}
	c.upgrades[key] = entry
}

// copyMasterUpgrades returns a copy of u whose slice shares nothing with u. An empty list stays an empty, non-nil list:
// it is IBM's answer that it lists no version, which callers tell apart from no answer.
func copyMasterUpgrades(u kubernetesservice.MasterUpgrades) *kubernetesservice.MasterUpgrades {
	versions := slices.Clone(u.Versions)
	if versions == nil {
		versions = []kubernetesservice.MasterUpgradeVersion{}
	}
	return &kubernetesservice.MasterUpgrades{Versions: versions}
}
