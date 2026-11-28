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

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/credentials"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"

	. "github.com/onsi/gomega"
)

// upgradesReader counts its calls and answers the scripted results in order.
type upgradesReader struct {
	mu      sync.Mutex
	calls   int
	results []error // nil: answer one version whose build is the call number
}

// read implements the list function of VersionsCache.MasterUpgrades.
func (r *upgradesReader) read(context.Context) (*kubernetesservice.MasterUpgrades, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if len(r.results) >= r.calls && r.results[r.calls-1] != nil {
		return nil, r.results[r.calls-1]
	}
	return &kubernetesservice.MasterUpgrades{Versions: []kubernetesservice.MasterUpgradeVersion{
		{Major: 1, Minor: 37, Patch: 1, Build: r.calls}}}, nil
}

// count returns the number of calls so far.
func (r *upgradesReader) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestVersionsCacheMasterUpgrades(t *testing.T) {
	ctx := context.Background()
	key := credentials.ControllerKey()
	const cluster, master = "c1", "1.36.5_1537"
	newCache := func(g Gomega) (*VersionsCache, *clocktesting.FakeClock) {
		clk := clocktesting.NewFakeClock(time.Now())
		cache, err := NewVersionsCache(clk, time.Hour)
		g.Expect(err).NotTo(HaveOccurred())
		return cache, clk
	}

	t.Run("a hit within the TTL reuses the answer, an aged entry is read again", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		reader := &upgradesReader{}

		first, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(first.Versions[0].Build).To(Equal(1))
		clk.Step(59 * time.Minute)
		second, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(second.Versions[0].Build).To(Equal(1))
		g.Expect(reader.count()).To(Equal(1))

		clk.Step(time.Minute)
		third, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(third.Versions[0].Build).To(Equal(2))
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a master whose version moved is read again at once, and keeps one entry", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		moved, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, "1.36.6_1550", reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(moved.Versions[0].Build).To(Equal(2))
		g.Expect(reader.count()).To(Equal(2))
		g.Expect(cache.upgrades).To(HaveLen(1), "one entry per cluster, whichever versions its master passes through")
	})

	t.Run("clusters, regions and identities are cached apart", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		for _, call := range []struct {
			key             credentials.IdentityKey
			region, cluster string
		}{
			{key: key, region: testRegion, cluster: "c1"},
			{key: key, region: testRegion, cluster: "c2"},
			{key: key, region: "eu-de", cluster: "c1"},
			{key: credentials.IdentityKey{Kind: "TestIdentity", Name: "a"}, region: testRegion, cluster: "c1"},
		} {
			_, err := cache.MasterUpgrades(ctx, call.key, call.region, call.cluster, master, reader.read)
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(reader.count()).To(Equal(4), "data read with one identity's client never answers another's question")
	})

	t.Run("IBM's empty list is an answer, cached and returned as an empty, non-nil list", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		calls := 0
		empty := func(context.Context) (*kubernetesservice.MasterUpgrades, error) {
			calls++
			return &kubernetesservice.MasterUpgrades{}, nil
		}
		for range 2 {
			got, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, empty)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Versions).NotTo(BeNil())
			g.Expect(got.Versions).To(BeEmpty())
		}
		g.Expect(calls).To(Equal(1))
	})

	t.Run("a failure is held for VersionsFailureHold, then read again", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		failure := &kubernetesservice.APIError{Operation: kubernetesservice.OpListMasterUpgrades, StatusCode: http.StatusServiceUnavailable}
		reader := &upgradesReader{results: []error{failure}}
		_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(MatchError(failure))
		clk.Step(VersionsFailureHold - time.Second)
		_, err = cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(MatchError(failure), "the held failure, without a call")
		g.Expect(reader.count()).To(Equal(1))
		clk.Step(time.Second)
		got, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.Versions).To(HaveLen(1))
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a 429 is held for IBM's Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		limited := &kubernetesservice.APIError{Operation: kubernetesservice.OpListMasterUpgrades, StatusCode: http.StatusTooManyRequests,
			RetryAfter: 10 * time.Minute}
		reader := &upgradesReader{results: []error{limited}}
		_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(MatchError(limited))
		clk.Step(9 * time.Minute)
		_, err = cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(MatchError(limited))
		clk.Step(time.Minute)
		_, err = cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a held failure is not held for another master version", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{results: []error{errors.New("connection reset")}}
		_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(HaveOccurred())
		_, err = cache.MasterUpgrades(ctx, key, testRegion, cluster, "1.37.1_1517", reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("the caller's own context ending is not held", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		reader := &upgradesReader{results: []error{context.Canceled}}
		_, err := cache.MasterUpgrades(cancelled, key, testRegion, cluster, master, reader.read)
		g.Expect(err).To(MatchError(context.Canceled))
		_, err = cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a nil answer without error is an error", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master,
			func(context.Context) (*kubernetesservice.MasterUpgrades, error) { return nil, nil })
		g.Expect(err).To(MatchError(ContainSubstring("reading the upgrade path of IBM cluster c1 returned no answer and no error")))
	})

	t.Run("callers cannot change the cached answer", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		first, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		first.Versions[0].Minor = 99
		second, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(second.Versions[0].Minor).To(Equal(37))
	})

	t.Run("entries that can no longer answer are dropped when another is stored", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		reader := &upgradesReader{results: []error{nil, errors.New("connection reset")}}
		_, err := cache.MasterUpgrades(ctx, key, testRegion, "aged", master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		_, err = cache.MasterUpgrades(ctx, key, testRegion, "held", master, reader.read)
		g.Expect(err).To(HaveOccurred())
		g.Expect(cache.upgrades).To(HaveLen(2))
		clk.Step(time.Hour)
		_, err = cache.MasterUpgrades(ctx, key, testRegion, "fresh", master, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cache.upgrades).To(HaveLen(1), "the aged answer and the failure whose hold is over are gone")
		g.Expect(cache.upgrades).To(HaveKey(upgradesKey{identity: key, region: testRegion, clusterID: "fresh"}))
	})

	t.Run("its own arguments are checked without a call", func(t *testing.T) {
		reader := &upgradesReader{}
		for _, tc := range []struct {
			name                           string
			key                            credentials.IdentityKey
			region, cluster, masterVersion string
			list                           func(context.Context) (*kubernetesservice.MasterUpgrades, error)
		}{
			{name: "zero key", region: testRegion, cluster: cluster, masterVersion: master, list: reader.read},
			{name: "no region", key: key, cluster: cluster, masterVersion: master, list: reader.read},
			{name: "no cluster", key: key, region: testRegion, masterVersion: master, list: reader.read},
			{name: "no master version", key: key, region: testRegion, cluster: cluster, list: reader.read},
			{name: "no list function", key: key, region: testRegion, cluster: cluster, masterVersion: master},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g := NewWithT(t)
				cache, _ := newCache(g)
				_, err := cache.MasterUpgrades(ctx, tc.key, tc.region, tc.cluster, tc.masterVersion, tc.list)
				g.Expect(err).To(MatchError(ContainSubstring("VersionsCache.MasterUpgrades needs an identity key, a region, " +
					"a cluster ID, a master version and a list function")))
				g.Expect(cache.upgrades).To(BeEmpty())
			})
		}
		NewWithT(t).Expect(reader.count()).To(BeZero())
	})

	t.Run("concurrent readers are safe", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.MasterUpgrades(ctx, key, testRegion, cluster, master, reader.read)
				g.Expect(err).NotTo(HaveOccurred())
			}()
		}
		wg.Wait()
		g.Expect(reader.count()).To(BeNumerically(">=", 1))
	})
}

func TestCopyMasterUpgrades(t *testing.T) {
	g := NewWithT(t)
	g.Expect(copyMasterUpgrades(kubernetesservice.MasterUpgrades{}).Versions).To(Equal([]kubernetesservice.MasterUpgradeVersion{}))
	source := kubernetesservice.MasterUpgrades{Versions: []kubernetesservice.MasterUpgradeVersion{{Major: 1, Minor: 37}}}
	copied := copyMasterUpgrades(source)
	copied.Versions[0].Minor = 99
	g.Expect(source.Versions[0].Minor).To(Equal(37))
}
