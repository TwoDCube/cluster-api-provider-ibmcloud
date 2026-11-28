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

// read implements the list function of VersionsCache.ControlPlaneUpgrades.
func (r *upgradesReader) read(context.Context) (*kubernetesservice.ControlPlaneUpgrades, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if len(r.results) >= r.calls && r.results[r.calls-1] != nil {
		return nil, r.results[r.calls-1]
	}
	return &kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{
		{Major: 1, Minor: 37, Patch: 1, Build: r.calls}}}, nil
}

// count returns the number of calls so far.
func (r *upgradesReader) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestVersionsCacheControlPlaneUpgrades(t *testing.T) {
	ctx := context.Background()
	key := credentials.ControllerKey()
	const cluster, controlPlane = "c1", "1.36.5_1537"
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

		first, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(first.Versions[0].Build).To(Equal(1))
		clk.Step(59 * time.Minute)
		second, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(second.Versions[0].Build).To(Equal(1))
		g.Expect(reader.count()).To(Equal(1))

		clk.Step(time.Minute)
		third, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(third.Versions[0].Build).To(Equal(2))
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a control plane whose version moved is read again at once, and keeps one entry", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		moved, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, "1.36.6_1550", reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(moved.Versions[0].Build).To(Equal(2))
		g.Expect(reader.count()).To(Equal(2))
		g.Expect(cache.upgrades).To(HaveLen(1), "one entry per cluster, whichever versions its control plane passes through")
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
			_, err := cache.ControlPlaneUpgrades(ctx, call.key, call.region, call.cluster, controlPlane, reader.read)
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(reader.count()).To(Equal(4), "data read with one identity's client never answers another's question")
	})

	t.Run("IBM's empty list is an answer, cached and returned as an empty, non-nil list", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		calls := 0
		empty := func(context.Context) (*kubernetesservice.ControlPlaneUpgrades, error) {
			calls++
			return &kubernetesservice.ControlPlaneUpgrades{}, nil
		}
		for range 2 {
			got, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, empty)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got.Versions).NotTo(BeNil())
			g.Expect(got.Versions).To(BeEmpty())
		}
		g.Expect(calls).To(Equal(1))
	})

	t.Run("a failure is held for VersionsFailureHold, then read again", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		failure := &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusServiceUnavailable}
		reader := &upgradesReader{results: []error{failure}}
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(MatchError(failure))
		clk.Step(VersionsFailureHold - time.Second)
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(MatchError(failure), "the held failure, without a call")
		g.Expect(reader.count()).To(Equal(1))
		clk.Step(time.Second)
		got, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.Versions).To(HaveLen(1))
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a 429 is held for IBM's Retry-After", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		limited := &kubernetesservice.APIError{Operation: kubernetesservice.OpListControlPlaneUpgrades, StatusCode: http.StatusTooManyRequests,
			RetryAfter: 10 * time.Minute}
		reader := &upgradesReader{results: []error{limited}}
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(MatchError(limited))
		clk.Step(9 * time.Minute)
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(MatchError(limited))
		clk.Step(time.Minute)
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a held failure is not held for another control plane version", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{results: []error{errors.New("connection reset")}}
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(HaveOccurred())
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, "1.37.1_1517", reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("the caller's own context ending is not held", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		reader := &upgradesReader{results: []error{context.Canceled}}
		_, err := cache.ControlPlaneUpgrades(cancelled, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).To(MatchError(context.Canceled))
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(reader.count()).To(Equal(2))
	})

	t.Run("a nil answer without error is an error", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane,
			func(context.Context) (*kubernetesservice.ControlPlaneUpgrades, error) { return nil, nil })
		g.Expect(err).To(MatchError(ContainSubstring("reading the upgrade path of IBM cluster c1 returned no answer and no error")))
	})

	t.Run("callers cannot change the cached answer", func(t *testing.T) {
		g := NewWithT(t)
		cache, _ := newCache(g)
		reader := &upgradesReader{}
		first, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		first.Versions[0].Minor = 99
		second, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(second.Versions[0].Minor).To(Equal(37))
	})

	t.Run("entries that can no longer answer are dropped when another is stored", func(t *testing.T) {
		g := NewWithT(t)
		cache, clk := newCache(g)
		reader := &upgradesReader{results: []error{nil, errors.New("connection reset")}}
		_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, "aged", controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, "held", controlPlane, reader.read)
		g.Expect(err).To(HaveOccurred())
		g.Expect(cache.upgrades).To(HaveLen(2))
		clk.Step(time.Hour)
		_, err = cache.ControlPlaneUpgrades(ctx, key, testRegion, "fresh", controlPlane, reader.read)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cache.upgrades).To(HaveLen(1), "the aged answer and the failure whose hold is over are gone")
		g.Expect(cache.upgrades).To(HaveKey(upgradesKey{identity: key, region: testRegion, clusterID: "fresh"}))
	})

	t.Run("its own arguments are checked without a call", func(t *testing.T) {
		reader := &upgradesReader{}
		for _, tc := range []struct {
			name                                 string
			key                                  credentials.IdentityKey
			region, cluster, controlPlaneVersion string
			list                                 func(context.Context) (*kubernetesservice.ControlPlaneUpgrades, error)
		}{
			{name: "zero key", region: testRegion, cluster: cluster, controlPlaneVersion: controlPlane, list: reader.read},
			{name: "no region", key: key, cluster: cluster, controlPlaneVersion: controlPlane, list: reader.read},
			{name: "no cluster", key: key, region: testRegion, controlPlaneVersion: controlPlane, list: reader.read},
			{name: "no control plane version", key: key, region: testRegion, cluster: cluster, list: reader.read},
			{name: "no list function", key: key, region: testRegion, cluster: cluster, controlPlaneVersion: controlPlane},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g := NewWithT(t)
				cache, _ := newCache(g)
				_, err := cache.ControlPlaneUpgrades(ctx, tc.key, tc.region, tc.cluster, tc.controlPlaneVersion, tc.list)
				g.Expect(err).To(MatchError(ContainSubstring("VersionsCache.ControlPlaneUpgrades needs an identity key, a region, " +
					"a cluster ID, a control plane version and a list function")))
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
				_, err := cache.ControlPlaneUpgrades(ctx, key, testRegion, cluster, controlPlane, reader.read)
				g.Expect(err).NotTo(HaveOccurred())
			}()
		}
		wg.Wait()
		g.Expect(reader.count()).To(BeNumerically(">=", 1))
	})
}

func TestCopyControlPlaneUpgrades(t *testing.T) {
	g := NewWithT(t)
	g.Expect(copyControlPlaneUpgrades(kubernetesservice.ControlPlaneUpgrades{}).Versions).To(Equal([]kubernetesservice.ControlPlaneUpgradeVersion{}))
	source := kubernetesservice.ControlPlaneUpgrades{Versions: []kubernetesservice.ControlPlaneUpgradeVersion{{Major: 1, Minor: 37}}}
	copied := copyControlPlaneUpgrades(source)
	copied.Versions[0].Minor = 99
	g.Expect(source.Versions[0].Minor).To(Equal(37))
}
