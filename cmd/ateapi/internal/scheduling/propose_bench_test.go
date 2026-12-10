// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scheduling

import (
	"fmt"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func BenchmarkProposeWorkers(b *testing.B) {
	b.Run("burst_new_workers_5000_actors", func(b *testing.B) {
		workers := make([]*ateapi.Worker, 10)
		for i := range workers {
			workers[i] = testWorker(fmt.Sprintf("a-%02d", i)).inPool("a").withCPUs(16).withUsedCPUs(16).w
		}
		pools := []Pool{pool("a").withReplicas(10).withMaxReplicas(600)}
		waiting := []WaitingGroup{waiting(5000).withCPUs(1.6)}
		b.ResetTimer()
		for b.Loop() {
			ProposeWorkers(workers, pools, waiting)
		}
	})

	b.Run("burst_500_pending_workers_5000_actors", func(b *testing.B) {
		workers := make([]*ateapi.Worker, 10)
		for i := range workers {
			workers[i] = testWorker(fmt.Sprintf("a-%02d", i)).inPool("a").withCPUs(16).withUsedCPUs(16).w
		}
		pools := []Pool{pool("a").withReplicas(510).withMaxReplicas(600)}
		waiting := []WaitingGroup{waiting(5000).withCPUs(1.6)}
		b.ResetTimer()
		for b.Loop() {
			ProposeWorkers(workers, pools, waiting)
		}
	})

	b.Run("burst_100_groups_20_pools", func(b *testing.B) {
		var workers []*ateapi.Worker
		var pools []Pool
		for i := range 20 {
			name := fmt.Sprintf("pool-%02d", i)
			workers = append(workers, testWorker(name+"-1").inPool(name).withCPUs(16).withUsedCPUs(16).w)
			pools = append(pools, pool(name).withReplicas(1).withMaxReplicas(50))
		}
		waiting := make([]WaitingGroup, 100)
		for i := range waiting {
			waiting[i] = waitingGroup(10, float64(1+i%4), fmt.Sprintf("pool-%02d", i%20))
		}
		b.ResetTimer()
		for b.Loop() {
			ProposeWorkers(workers, pools, waiting)
		}
	})
}

func waitingGroup(count int, cpus float64, poolName string) WaitingGroup {
	return waiting(count).withCPUs(cpus).withActorSelector(labels.Set{"pool": poolName})
}
