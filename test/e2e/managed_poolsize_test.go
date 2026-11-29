//go:build e2e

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

package e2e

import (
	"context"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/cluster-api-provider-ibmcloud/pkg/cloud/services/kubernetesservice"
	"sigs.k8s.io/cluster-api-provider-ibmcloud/test/e2e/managedtools"
)

// This file samples a pool while a rollout runs, for the check of the rollout's capacity guarantee
// (managedtools.CheckPoolSizeSamples): IBM's size per zone and live workers per zone, and the pool's Ready (and Ready and
// schedulable) Nodes, every poolSizeSampleInterval. The rollout steps start a sampler before they trigger the rollout
// and judge its samples once the pool has settled, with one more sample taken then.

// poolSizeSampleInterval is how often a sampler samples: IBM's growth takes minutes and a drain at least seconds, so
// every step of a cycle is seen several times, at two IBM reads per sample.
const poolSizeSampleInterval = 15 * time.Second

// poolSizeFinalReads bounds the tries of the sample stopAndExpect takes after the rollout has settled, poolSizeFinalWait
// apart: a read that fails (an IBM 5xx) costs one try, never the step.
const (
	poolSizeFinalReads = 4
	poolSizeFinalWait  = 5 * time.Second
)

// poolLister lists the pools and the workers of an IBM cluster; CAPIBM's kubernetesservice.KubernetesService is one. Both
// requests name the cluster, so they carry its resource group as X-Auth-Resource-Group, as CAPIBM sends it.
type poolLister interface {
	ListWorkerPools(ctx context.Context, clusterID, resourceGroupID string) ([]kubernetesservice.WorkerPool, error)
	ListWorkers(ctx context.Context, clusterID, resourceGroupID string) ([]kubernetesservice.Worker, error)
}

// poolSizeSampler samples one pool in the background until it is stopped.
type poolSizeSampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	// final takes the sample after the stop (stopAndExpect) with the step's context; it reports whether it took one.
	final func() bool
	mu    sync.Mutex
	// samples are the samples so far; readErrors counts the samples skipped because a read failed (CAPIBM's client
	// sends each IBM request once and never retries, so an IBM 5xx costs one sample, never the step).
	samples    []managedtools.PoolSizeSample
	readErrors int
}

// startPoolSizeSampler starts sampling the IBM pool poolName of cluster clusterID in resource group resourceGroupID.
//
// Parameters:
//   - ctx bounds the sampler (the step's context); stopAndExpect ends it before.
//   - ibm reads IBM's pools and workers; the lanes pass CAPIBM's own client.
//   - workload is the workload cluster's client.
//   - clusterID is the IBM cluster ID; poolName the IBM pool's name (the pool's spec.poolName).
//   - resourceGroupID is the cluster's resource group (the lane's IBMCLOUD_RESOURCE_GROUP_ID, which the
//     IBMCloudManagedCluster names), sent with every read.
func startPoolSizeSampler(ctx context.Context, ibm poolLister, workload client.Client, clusterID, resourceGroupID, poolName string) *poolSizeSampler {
	sampling, cancel := context.WithCancel(ctx)
	s := &poolSizeSampler{cancel: cancel, done: make(chan struct{})}
	s.final = func() bool { return s.sample(ctx, ibm, workload, clusterID, resourceGroupID, poolName) }
	go func() {
		defer GinkgoRecover()
		defer close(s.done)
		ticker := time.NewTicker(poolSizeSampleInterval)
		defer ticker.Stop()
		for {
			s.sample(sampling, ibm, workload, clusterID, resourceGroupID, poolName)
			select {
			case <-sampling.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return s
}

// sample takes one sample, or counts a failed read and takes none: a partial sample would read as a shrunk zone. It
// reports whether it took one.
func (s *poolSizeSampler) sample(ctx context.Context, ibm poolLister, workload client.Client, clusterID, resourceGroupID, poolName string) bool {
	pools, err := ibm.ListWorkerPools(ctx, clusterID, resourceGroupID)
	if err != nil {
		s.failed()
		return false
	}
	var pool *kubernetesservice.WorkerPool
	for i := range pools {
		if pools[i].Name == poolName {
			pool = &pools[i]
		}
	}
	workers, err := ibm.ListWorkers(ctx, clusterID, resourceGroupID)
	if err != nil || pool == nil {
		s.failed()
		return false
	}
	nodes, err := poolNodes(ctx, workload, poolName)
	if err != nil {
		s.failed()
		return false
	}
	sample := managedtools.PoolSizeSample{At: time.Now(), SizePerZone: pool.SizePerZone, LivePerZone: map[string]int64{}}
	for _, w := range workers {
		removing := w.ActualState == "deleted" || w.ActualState == "deleting" || w.PendingOperation != ""
		if w.PoolID == pool.ID && !removing {
			sample.LivePerZone[w.Zone]++
		}
	}
	for i := range nodes {
		for _, c := range nodes[i].Status.Conditions {
			if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
				sample.ReadyNodes++
				if !nodes[i].Spec.Unschedulable {
					sample.SchedulableReadyNodes++
				}
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples = append(s.samples, sample)
	return true
}

// failed counts a sample whose read failed.
func (s *poolSizeSampler) failed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readErrors++
}

// stopAndExpect stops the sampler once the step's rollout has settled, takes one more sample, and fails the step unless
// the samples keep want (managedtools.CheckPoolSizeSamples): IBM's size per zone only ever the base or the grown size,
// at the base at the end, no zone shrunk, and never fewer Ready and schedulable Nodes than the desired workers minus
// maxUnavailable. The sample after the stop is what makes "at the base at the end" hold: a cycle ends in the reconcile
// right after IBM's pool shows the resize back (the status write of the one before triggers it), and a step sees the end
// on its next poll, often before the sampler's next tick, so the last periodic sample can predate the resize back. It is
// tried poolSizeFinalReads times; when every try fails the check runs on the periodic samples, and the failed reads are
// in the step's output.
//
// Parameters:
//   - step names the rollout in the failure message.
//   - want is the rollout's expectation.
func (s *poolSizeSampler) stopAndExpect(step string, want managedtools.PoolSizeExpectation) {
	s.cancel()
	<-s.done
	for try := 1; !s.final() && try < poolSizeFinalReads; try++ {
		time.Sleep(poolSizeFinalWait)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	Byf("Pool size samples of the %s: %d taken, %d skipped after a failed read", step, len(s.samples), s.readErrors)
	Expect(managedtools.CheckPoolSizeSamples(want, s.samples)).To(Succeed(), "the capacity guarantee of the %s", step)
}
