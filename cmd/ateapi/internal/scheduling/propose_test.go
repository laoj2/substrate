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
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/hardware"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/labels"
)

func TestProposeWorkers(t *testing.T) {
	// sixFree is pool a with two 16-CPU workers that have 6 CPU free each,
	// plus extra.
	sixFree := func(extra ...*workerBuilder) []*workerBuilder {
		return append([]*workerBuilder{
			testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(10),
			testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(10),
		}, extra...)
	}
	// oneFree has 16-CPU workers in pool a and 4-CPU workers in pool b. Each
	// has 1 CPU free.
	oneFree := []*workerBuilder{
		testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(15),
		testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(15),
		testWorker("b-1").inPool("b").withCPUs(4).withUsedCPUs(3),
		testWorker("b-2").inPool("b").withCPUs(4).withUsedCPUs(3),
	}
	// eightFourTwo are actors of 8, 4, and 2 CPU. All three fit together on one
	// worker of pool a. Only the 4-CPU or 2-CPU actor fits on one worker of pool b.
	eightFourTwo := []WaitingGroup{
		waiting(1).withCPUs(2),
		waiting(1).withCPUs(8),
		waiting(1).withCPUs(4),
	}
	var tenPercentUsed []*workerBuilder
	for i := range 20 {
		name := fmt.Sprintf("a-%02d", i)
		tenPercentUsed = append(tenPercentUsed, testWorker(name).inPool("a").withCPUs(16).withUsedCPUs(1.6))
	}

	tests := []struct {
		name    string
		workers []*workerBuilder
		pools   []Pool
		waiting []WaitingGroup
		want    Proposal
	}{
		{
			// a-1 can host the actor at ROOTFS. Pool a sorts first and a-1 is
			// less loaded, but b-1 restores the actor at MEMORY.
			name: "worker that restores at MEMORY has priority",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withBundle("new"),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(10).withBundle("old"),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(2).withSnapshot("old")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 0, "b": 1})},
		},
		{
			// b-1 restores the actor at MEMORY, but the pending workers of
			// both pools restore it at ROOTFS only. The one of pool a goes
			// first and takes the actor.
			name: "pending worker: does not copy the runtime of the newest worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).withUsedCPUs(4).withBundle("new"),
				testWorker("b-1").inPool("b").withCPUs(4).withUsedCPUs(4).withBundle("old"),
			},
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(2).withSnapshot("old")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 1})},
		},
		{
			// Two actors fill c-1 (PreferredNode at MEMORY) first, then b-1
			// (other node at MEMORY, smaller name than d-1), leaving d-1 and
			// a-1 (ROOTFS only) empty.
			name: "multi-actor group with PreferredNode: fills preferred MEMORY, then other MEMORY, before ROOTFS",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").onNode("node-a").withCPUs(16).withBundle("new"),
				testWorker("b-1").inPool("b").onNode("node-b").withCPUs(4).withBundle("old"),
				testWorker("c-1").inPool("c").onNode("node-c").withCPUs(4).withBundle("old"),
				testWorker("d-1").inPool("d").onNode("node-d").withCPUs(4).withBundle("old"),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
				pool("c").withReplicas(1).withMaxReplicas(5),
				pool("d").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(2).withCPUs(4).withSnapshot("old").withPreferredNode("node-c")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 0, "b": 1, "c": 1, "d": 0})},
		},
		{
			name:    "worker with no actors: not counted",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16)),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(5)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			name:    "large actor in a used pool: adds one worker",
			workers: tenPercentUsed,
			pools:   []Pool{pool("a").withReplicas(20).withMaxReplicas(50)},
			waiting: []WaitingGroup{waiting(1).withCPUs(15.2)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 21})},
		},
		{
			name:    "actor that fits no worker: adds one worker",
			workers: sixFree(),
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// The pool is at its limit, so only the pending worker can
			// host the waiting actor.
			name:    "pending worker: takes the actor",
			workers: sixFree(),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "unregistered worker: counts as a pending worker",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16).unregistered()),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "UNAVAILABLE worker with no actors: takes the actor",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name: "pending worker: counts toward the limit",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{pool("a").withReplicas(3).withMaxReplicas(3)},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(10),
				waiting(1).withCPUs(10),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 3}), Unplaced: 1},
		},
		{
			// If the pending worker in pool a were left out, all three
			// actors would fit together on a new worker of pool b.
			name: "pending worker: takes an actor before a new worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).withUsedCPUs(4),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(3),
				waiting(1).withCPUs(3),
				waiting(1).withCPUs(3),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 2})},
		},
		{
			name: "new worker: has the capacity of the newest worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(8).withUsedCPUs(8).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// a-2 registered, and it is not Ready yet.
			name: "new worker: has the capacity of the newest worker when it is UNAVAILABLE",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(8).withUsedCPUs(8).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// Each actor books 16 GiB of overhead, so a new worker of 64 GiB fits 4.
			name:    "new worker: has the actor overhead and capabilities of the newest worker",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).withOverheadGiB(16).withCapabilities("erofs-v1")},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(8).withCPUs(1).requiresCapabilities("erofs-v1")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name: "new worker: does not copy a DRAINING worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(8).withUsedCPUs(8).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2).withState(ateapi.WorkerState_WORKER_STATE_DRAINING),
			},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1}), Unplaced: 1},
		},
		{
			// The rollout of a pool of one worker deletes the old worker
			// before it starts the new one.
			name:    "pool with only a DRAINING worker: gets no count",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).withState(ateapi.WorkerState_WORKER_STATE_DRAINING)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{}), Unplaced: 1},
		},
		{
			name:    "UNAVAILABLE worker with actors: counted",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(10).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 4})},
		},
		{
			// a-3 can take the actor when it is ACTIVE again.
			name:    "UNAVAILABLE worker with actors and room: takes the actor",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(4).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// A rollout from 4-CPU to 16-CPU workers left the empty a-1. The
			// HPA adds a worker only above spec.replicas.
			name: "empty worker too small for the actor: does not hold back a new worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "DRAINING worker: takes no actor",
			workers: sixFree(testWorker("a-3").inPool("a").withCPUs(16).withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(2)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2}), Unplaced: 1},
		},
		{
			// A rollout replaced a-4 with a-5. The pool keeps no room for the
			// actor on a-4.
			name: "DRAINING worker with actors: not counted",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(8),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(8),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(8),
				testWorker("a-4").inPool("a").withCPUs(16).withUsedCPUs(8).withState(ateapi.WorkerState_WORKER_STATE_DRAINING),
				testWorker("a-5").inPool("a").withCPUs(16),
			},
			pools: []Pool{pool("a").withReplicas(4).withMaxReplicas(5)},
			want:  Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// The Deployment does not count the terminating a-2, so
			// spec.replicas still asks for a pending worker.
			name: "DRAINING worker: does not take the place of a pending worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).withState(ateapi.WorkerState_WORKER_STATE_DRAINING),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(2)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			name:    "actors that fit together: share one new worker",
			workers: oneFree,
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: eightFourTwo,
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3, "b": 2})},
		},
		{
			name:    "actors that fit together: share a pending worker",
			workers: oneFree,
			pools: []Pool{
				pool("a").withReplicas(3).withMaxReplicas(3),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: eightFourTwo,
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3, "b": 2})},
		},
		{
			name:    "pool at its limit: does not grow",
			workers: sixFree(),
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(2)},
			waiting: []WaitingGroup{
				waiting(2).withCPUs(8),
				waiting(1).withCPUs(7),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 2}), Unplaced: 3},
		},
		{
			name:    "pool at its limit: leaves actors to another pool",
			workers: oneFree,
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(2),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: eightFourTwo,
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 4}), Unplaced: 1},
		},
		{
			name:    "selector excludes a pool: other pool grows",
			workers: oneFree,
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(2).withActorSelector(labels.Set{"pool": "b"})},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 3})},
		},
		{
			name: "pools with different worker sizes: pool that fits the most waiting actors grows",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).withUsedCPUs(4),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(3).withCPUs(3)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 2})},
		},
		{
			// Two 4-CPU actors fill a-1. A new worker of pool b fits the third one
			// and the four 1-CPU actors. A new worker of pool a fits only 4 actors.
			name: "placed actors of the group: not counted again when a pool is picked",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(8).withMaxActors(4),
				testWorker("b-1").inPool("b").withCPUs(8).withUsedCPUs(8),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(3).withCPUs(4),
				waiting(4).withCPUs(1),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 2})},
		},
		{
			// The four 1-CPU pool-a actors fit on a-1, so selectPool does not
			// count them toward pool a and picks pool b for the 8-CPU actor and
			// the two 4-CPU pool-b actors together.
			name: "smaller actors that fit existing workers: not counted by selectPool",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(12),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(8),
				waiting(2).withCPUs(4).withActorSelector(labels.Set{"pool": "b"}),
				waiting(4).withCPUs(1).withActorSelector(labels.Set{"pool": "a"}),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 2})},
		},
		{
			name: "tie between pools: smallest namespace grows",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").inNamespace("ns-2").withCPUs(16).withUsedCPUs(16),
				testWorker("a-2").inPool("a").inNamespace("ns-1").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").inNamespace("ns-2").withReplicas(1).withMaxReplicas(5),
				pool("a").inNamespace("ns-1").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want: Proposal{Workers: map[PoolKey]int32{
				{Namespace: "ns-1", Name: "a"}: 2,
				{Namespace: "ns-2", Name: "a"}: 1,
			}},
		},
		{
			// Best fit would put the waiting actor on a-1 and leave a-2 empty.
			name: "idle and used workers: idle worker takes the actor",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(10),
				testWorker("a-2").inPool("a").withCPUs(16),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(6)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			// The pending worker counts as an ACTIVE worker, and it is less
			// loaded than a-1.
			name:    "pending worker and used ACTIVE worker: pending worker takes the actor",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(10)},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			name:    "pending workers: actors spread over them",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(5).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(4).withCPUs(1)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 5})},
		},
		{
			name: "tie on load: smallest name takes the actor",
			workers: []*workerBuilder{
				testWorker("b-1").inPool("b").withCPUs(16),
				testWorker("a-1").inPool("a").withCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 0})},
		},
		{
			// Smallest first would put both 4-CPU actors on one new worker, then
			// each 6-CPU actor on its own worker.
			name:    "actors of different sizes: largest go first",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(10).withUsedCPUs(10)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{
				waiting(2).withCPUs(4),
				waiting(2).withCPUs(6),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// Smallest first would put both 24-GiB actors on one new worker, then
			// each 40-GiB actor on its own worker.
			name:    "groups with equal CPU: larger memory goes first",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{
				waiting(2).withCPUs(1).withMemoryGiB(24),
				waiting(2).withCPUs(1).withMemoryGiB(40),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "group larger than the limit: fills new workers up to the limit",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(5).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3}), Unplaced: 1},
		},
		{
			// On the first new worker (3 remaining), both pools fit two 8-CPU
			// actors (0 CPU left), so pool a wins the tie. On the second new
			// worker (1 remaining), selectPool must re-evaluate and pick pool b
			// because it fits the remaining 8-CPU actor and the 2-CPU 48-GiB
			// actor together.
			name: "selectPool re-evaluates once remaining count drops below one worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withMemoryGiB(16).withUsedCPUs(16),
				testWorker("b-1").inPool("b").withCPUs(16).withMemoryGiB(64).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(3).withCPUs(8).withMemoryGiB(4),
				waiting(1).withCPUs(2).withMemoryGiB(48),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 2})},
		},
		{
			// One 0-CPU 48-GiB actor fills b-1's memory; the second stays in
			// leftovers. Even after two 8-CPU actors use all 16 CPUs of a trial
			// worker, pool b still fits the 0-CPU 48-GiB actor, so selectPool
			// must not stop scanning remaining groups on CPU exhaustion alone.
			name: "selectPool still considers zero-CPU groups after a trial worker fills CPU",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withMemoryGiB(16).withUsedCPUs(16),
				testWorker("b-1").inPool("b").withCPUs(16).withMemoryGiB(64).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(2).withCPUs(8).withMemoryGiB(4),
				waiting(2).withCPUs(0).withMemoryGiB(48),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 2})},
		},
		{
			name: "pool reaches its limit: other pool gets the rest",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(2),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(3).withCPUs(10)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 3})},
		},
		{
			name:    "pool with no registered worker: gets no count",
			workers: sixFree(testWorker("b-1").inPool("b").withCPUs(16).unregistered()),
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(3).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "unknown pool: ignored",
			workers: sixFree(testWorker("c-1").inPool("c").withCPUs(16)),
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name: "workers at their actor slot limit: pool gets a new worker for each actor",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(1).withMaxActors(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(1).withMaxActors(1),
			},
			pools: []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(1),
				waiting(1).withCPUs(1),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 4})},
		},
		{
			// Follow-up tick after HPA honors the scale-up from 2 to 3. The
			// empty a-1 is too small for the actor, so it waits for the pending worker.
			name: "3 replicas, 2 registered workers: actor goes on the pending worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
			},
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// Only one of the three pending workers takes the actor, so the two
			// unused ones are not counted.
			name: "5 replicas, 2 registered workers: unused pending workers are not counted",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
			},
			pools:   []Pool{pool("a").withReplicas(5).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// Rollout surge leaves three registered workers for spec.replicas=2.
			// The empty old a-1 is not counted on top of the two busy workers.
			name: "rollout surge above spec.replicas: empty surge worker does not overcount",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(3),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			// Kubernetes removes the extra surge worker, so it does not add to
			// the size.
			name: "rollout surge, all workers busy, actor needs a new worker: spec.replicas plus the new worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(3),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name: "rollout surge, all workers busy, no waiting actors: pool stays at spec.replicas",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(4).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(4).createdAt(3),
			},
			pools: []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			want:  Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			name: "rollout surge at maxReplicas registered workers: pool still grows to maxReplicas",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(3),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(3)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name: "rollout surge, burst above maxReplicas: pool reaches maxReplicas before unplaced",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(3),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(4).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 5}), Unplaced: 1},
		},
		{
			name: "rollout surge with empty UNAVAILABLE surge worker: does not hide scale-up",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).createdAt(3).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(2).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 4})},
		},
		{
			name: "rollout surge on capped pool: empty surge worker does not absorb actors for autoscaled pool",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).createdAt(3).withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16).createdAt(1),
			},
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(2),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 2})},
		},
		{
			name: "rollout surge with two empty workers: keeps the newer worker",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4).createdAt(1),
				testWorker("a-2").inPool("a").withCPUs(16).createdAt(2),
				testWorker("a-3").inPool("a").withCPUs(16).withUsedCPUs(16).createdAt(3),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2})},
		},
		{
			name:    "sandbox class mismatch: other class pool does not grow",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(2).withCPUs(4).withSandboxClass("microvm")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1}), Unplaced: 2},
		},
		{
			name: "sandbox class mismatch: only matching class pool grows",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
				testWorker("b-1").inPool("b").withSandboxClass("microvm").withCPUs(8).withUsedCPUs(8),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(2).withCPUs(4).withSandboxClass("microvm"),
				waiting(1).withCPUs(4).withSandboxClass("gvisor"),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 2})},
		},
		{
			name:    "snapshot sandbox class mismatch: other class pool does not grow",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(4).withSnapshotClass("microvm", "old")},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1}), Unplaced: 1},
		},
		{
			// Compute-heavy actor fits only on cpu pool; memory-heavy actor
			// fits only on mem pool.
			name: "mixed CPU and memory heavy actors across pools",
			workers: []*workerBuilder{
				testWorker("cpu-1").inPool("cpu").withCPUs(16).withMemoryGiB(16).withUsedCPUs(16),
				testWorker("mem-1").inPool("mem").withCPUs(4).withMemoryGiB(64).withUsedCPUs(4),
			},
			pools: []Pool{
				pool("cpu").withReplicas(1).withMaxReplicas(5),
				pool("mem").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(12).withMemoryGiB(4),
				waiting(1).withCPUs(2).withMemoryGiB(48),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"cpu": 2, "mem": 2})},
		},
		{
			// 100 waiting actors of 4 CPU (4 per 16-CPU worker = 25 workers): pool
			// a grows by 9 to its limit of 10, pool b takes 15 workers (limit 16),
			// leaving 4 actors unplaced.
			name: "burst of waiting actors: fills to maxReplicas and spills to second pool",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
				testWorker("b-1").inPool("b").withCPUs(16).withUsedCPUs(16),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(10),
				pool("b").withReplicas(1).withMaxReplicas(16),
			},
			waiting: []WaitingGroup{waiting(100).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 10, "b": 16}), Unplaced: 4},
		},
		{
			// Mid-burst after HPA stepped spec.replicas from 1 to 10 (9 pending
			// workers): the total proposed stays 26 without overshooting.
			name: "burst during multi-step scale-up: pending workers hold target steady",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16),
			},
			pools:   []Pool{pool("a").withReplicas(10).withMaxReplicas(50)},
			waiting: []WaitingGroup{waiting(100).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 26})},
		},
		{
			name:    "TemplateSelector excludes a pool: other pool grows",
			workers: oneFree,
			pools: []Pool{
				pool("a").withReplicas(2).withMaxReplicas(5),
				pool("b").withReplicas(2).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{waiting(1).withCPUs(2).withTemplateSelector(labels.Set{"pool": "b"})},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 3})},
		},
		{
			// Each 16-GiB actor books 16 GiB of per-GiB overhead (32 GiB total),
			// so a 64-GiB new worker fits 2 actors instead of 4.
			name:    "per-GiB runtime overhead: copied to new workers",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16).withOverheadPerGiB(1 << 30)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(4).withCPUs(1).withMemoryGiB(16)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "zero-count waiting group: ignored",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(0).withCPUs(8)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 0})},
		},
		{
			name: "empty inputs: empty proposal",
			want: Proposal{Workers: map[PoolKey]int32{}},
		},
		{
			// Both workers have nil CreateTime; the larger name (a-2) gives the
			// template for the new worker regardless of input order.
			name: "new worker: larger name breaks equal CreateTime tie",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(8).withUsedCPUs(8),
				testWorker("a-2").inPool("a").withCPUs(16).withUsedCPUs(16),
			},
			pools:   []Pool{pool("a").withReplicas(2).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3})},
		},
		{
			name:    "worker with nil capacity: actor unplaced and pool does not grow",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withoutCapacity()},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 0}), Unplaced: 1},
		},
		{
			name:    "worker with zero actor slots: actor unplaced and pool does not grow",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withMaxActors(0)},
			pools:   []Pool{pool("a").withReplicas(1).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(4)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 0}), Unplaced: 1},
		},
		{
			name:    "zero spec.replicas with active worker and waiting actor: grows from zero",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(0).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1})},
		},
		{
			name:    "zero spec.replicas with empty active worker and waiting actor: grows from zero",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(0).withMaxReplicas(5)},
			waiting: []WaitingGroup{waiting(1).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 1})},
		},
		{
			name:    "spec.replicas above maxReplicas: pending workers used, no new workers added",
			workers: []*workerBuilder{testWorker("a-1").inPool("a").withCPUs(16).withUsedCPUs(16)},
			pools:   []Pool{pool("a").withReplicas(3).withMaxReplicas(2)},
			waiting: []WaitingGroup{waiting(3).withCPUs(12)},
			want:    Proposal{Workers: nsSizes(map[string]int32{"a": 3}), Unplaced: 1},
		},
		{
			// Two equal-size groups can both use a-1. ProposeWorkers keeps
			// their input order: the constrained group goes first and takes
			// a-1, leaving b-1 for the unconstrained group.
			name: "equal size groups: input order kept, constrained first",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4),
				testWorker("b-1").inPool("b").withCPUs(4),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(4).withActorSelector(labels.Set{"pool": "a"}),
				waiting(1).withCPUs(4),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 1, "b": 1})},
		},
		{
			// Same groups reversed: the unconstrained group goes first and
			// takes a-1 (smaller name), so the pool-a group adds a worker.
			name: "equal size groups: input order kept, unconstrained first",
			workers: []*workerBuilder{
				testWorker("a-1").inPool("a").withCPUs(4),
				testWorker("b-1").inPool("b").withCPUs(4),
			},
			pools: []Pool{
				pool("a").withReplicas(1).withMaxReplicas(5),
				pool("b").withReplicas(1).withMaxReplicas(5),
			},
			waiting: []WaitingGroup{
				waiting(1).withCPUs(4),
				waiting(1).withCPUs(4).withActorSelector(labels.Set{"pool": "a"}),
			},
			want: Proposal{Workers: nsSizes(map[string]int32{"a": 2, "b": 0})},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			input := build(tc.workers)
			workers := cloneWorkers(input)
			waiting := cloneWaiting(tc.waiting)

			got := ProposeWorkers(input, tc.pools, tc.waiting)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("ProposeWorkers() mismatch (-want +got):\n%s", diff)
			}

			if diff := cmp.Diff(workers, input, protocmp.Transform()); diff != "" {
				t.Errorf("ProposeWorkers() changed the workers (-before +after):\n%s", diff)
			}
			if diff := cmp.Diff(waiting, tc.waiting, protocmp.Transform(), constraintsComparers); diff != "" {
				t.Errorf("ProposeWorkers() changed the waiting actors (-before +after):\n%s", diff)
			}

			reversed := slices.Clone(input)
			slices.Reverse(reversed)
			pools := slices.Clone(tc.pools)
			slices.Reverse(pools)
			gotReversed := ProposeWorkers(reversed, pools, tc.waiting)
			if diff := cmp.Diff(tc.want, gotReversed); diff != "" {
				t.Errorf("ProposeWorkers() with workers and pools reversed mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestScheduleManyMatchesSchedule verifies that scheduleMany produces the same
// placements and final allocations as calling schedule in a loop with a
// deterministic picker ordered by betterWorker.
func TestScheduleManyMatchesSchedule(t *testing.T) {
	deterministicPick := func(workers []*ateapi.Worker, candidates []int32) *ateapi.Worker {
		best := workers[candidates[0]]
		for _, idx := range candidates[1:] {
			if betterWorker(workers[idx], best) {
				best = workers[idx]
			}
		}
		return best
	}

	fleetBuilders := func() []*workerBuilder {
		return []*workerBuilder{
			testWorker("w-0").inPool("a").onNode("node-a").withCPUs(8).withUsedCPUs(2).withBundle("new"),
			testWorker("w-1").inPool("a").onNode("node-b").withCPUs(8).withUsedCPUs(0).withBundle("old"),
			testWorker("w-2").inPool("b").onNode("node-c").withCPUs(8).withUsedCPUs(4).withBundle("old").withOverheadGiB(2),
			testWorker("w-3").inPool("b").onNode("node-c").withCPUs(8).withUsedCPUs(0).withBundle("new"),
			testWorker("w-4").inPool("c").onNode("node-d").withCPUs(4).withMaxActors(2).withBundle("old"),
		}
	}

	tests := []struct {
		name  string
		group WaitingGroup
	}{
		{
			name:  "spread across mixed load and capacities",
			group: waiting(10).withCPUs(2),
		},
		{
			name:  "PreferredNode with MEMORY and ROOTFS fallback",
			group: waiting(12).withCPUs(2).withSnapshot("old").withPreferredNode("node-c"),
		},
		{
			name:  "single actor",
			group: waiting(1).withCPUs(2).withSnapshot("old").withPreferredNode("node-c"),
		},
		{
			name:  "selector subset",
			group: waiting(8).withCPUs(2).withActorSelector(labels.Set{"pool": "b"}),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wantWorkers := build(fleetBuilders())
			gotWorkers := build(fleetBuilders())

			buf := new([]int32)
			wantPlaced := 0
			for range tc.group.Count {
				p := schedule(buf, wantWorkers, tc.group.Constraints, deterministicPick)
				if p.Worker == nil {
					break
				}
				bookInPlace(p.Worker, p.Booking.GetCpuMillicores(), p.Booking.GetMemoryBytes())
				wantPlaced++
			}

			var candBuf []batchCandidate
			gotPlaced := scheduleMany(&candBuf, gotWorkers, tc.group.Constraints, tc.group.Count)

			if gotPlaced != wantPlaced {
				t.Errorf("scheduleMany() placed %d actors, want %d", gotPlaced, wantPlaced)
			}
			if diff := cmp.Diff(wantWorkers, gotWorkers, protocmp.Transform()); diff != "" {
				t.Errorf("scheduleMany() allocations mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// workerBuilder builds a worker for TestProposeWorkers. Each method changes the
// worker and returns it, so calls chain.
type workerBuilder struct {
	w *ateapi.Worker
}

// testWorker is a registered gVisor worker named name, with 64 GiB of memory
// and room for 100 actors.
func testWorker(name string) *workerBuilder {
	w := worker(name, "gvisor", "node-a", nil, withCapacity(0, 64<<30), withMaxActors(100))
	w.Metadata = &ateapi.ResourceMetadata{Name: name}
	return &workerBuilder{w: w}
}

// inPool puts the worker in pool name of namespace "ns", and gives it the
// label pool=name.
func (t *workerBuilder) inPool(name string) *workerBuilder {
	t.w.WorkerNamespace = "ns"
	t.w.WorkerPool = name
	t.w.Labels = map[string]string{"pool": name}
	return t
}

func (t *workerBuilder) inNamespace(namespace string) *workerBuilder {
	t.w.WorkerNamespace = namespace
	return t
}

func (t *workerBuilder) onNode(node string) *workerBuilder {
	t.w.NodeName = node
	return t
}

func (t *workerBuilder) withCPUs(cpus float64) *workerBuilder {
	t.w.Status.Capacity.CpuMillicores = int64(cpus * 1000)
	return t
}

func (t *workerBuilder) withMemoryGiB(gib int64) *workerBuilder {
	t.w.Status.Capacity.MemoryBytes = gib << 30
	return t
}

func (t *workerBuilder) withSandboxClass(class string) *workerBuilder {
	t.w.Status.SandboxClasses[0].SandboxClass = class
	return t
}

// withUsedCPUs adds one actor that books cpus.
func (t *workerBuilder) withUsedCPUs(cpus float64) *workerBuilder {
	assignedFor("demo", "resident", &ateapi.Resources{CpuMillicores: int64(cpus * 1000)})(t.w)
	return t
}

func (t *workerBuilder) withMaxActors(n int32) *workerBuilder {
	withMaxActors(n)(t.w)
	return t
}

func (t *workerBuilder) withState(state ateapi.WorkerState) *workerBuilder {
	withState(state)(t.w)
	return t
}

func (t *workerBuilder) createdAt(unixSeconds int64) *workerBuilder {
	t.w.Metadata.CreateTime = timestamppb.New(time.Unix(unixSeconds, 0))
	return t
}

// withBundle sets the gVisor bundle hash of the worker. A worker restores a
// snapshot of another bundle at ROOTFS only.
func (t *workerBuilder) withBundle(hash string) *workerBuilder {
	withRuntimes(sandboxRuntime("gvisor", "amd64", hash))(t.w)
	return t
}

// withOverheadGiB makes each actor on the worker book gib of memory on top of
// its limits.
func (t *workerBuilder) withOverheadGiB(gib int64) *workerBuilder {
	withOverhead(&ateapi.RuntimeOverhead{MemoryBytes: gib << 30})(t.w)
	return t
}

// withOverheadPerGiB makes each actor book bytesPerGiB per GiB of its memory
// limit on top of its limits.
func (t *workerBuilder) withOverheadPerGiB(bytesPerGiB int64) *workerBuilder {
	withOverhead(&ateapi.RuntimeOverhead{MemoryBytesPerGib: bytesPerGiB})(t.w)
	return t
}

func (t *workerBuilder) withCapabilities(caps ...string) *workerBuilder {
	withCapabilities(caps...)(t.w)
	return t
}

func (t *workerBuilder) unregistered() *workerBuilder {
	t.w.Status.RegisteredEpoch = 0
	return t
}

func (t *workerBuilder) withoutCapacity() *workerBuilder {
	t.w.Status.Capacity = nil
	return t
}

func build(workers []*workerBuilder) []*ateapi.Worker {
	out := make([]*ateapi.Worker, len(workers))
	for i, t := range workers {
		out[i] = t.w
	}
	return out
}

// pool is pool name of namespace "ns", with no replicas and no room to grow.
func pool(name string) Pool {
	return Pool{Key: PoolKey{Namespace: "ns", Name: name}}
}

func (p Pool) inNamespace(namespace string) Pool {
	p.Key.Namespace = namespace
	return p
}

func (p Pool) withReplicas(replicas int32) Pool {
	p.SpecReplicas = replicas
	return p
}

func (p Pool) withMaxReplicas(maxReplicas int32) Pool {
	p.MaxReplicas = maxReplicas
	return p
}

// waiting is a group of count waiting actors with no constraints.
func waiting(count int) WaitingGroup {
	return WaitingGroup{Count: count}
}

func (g WaitingGroup) withCPUs(cpus float64) WaitingGroup {
	g.Constraints.Limits = &ateapi.Resources{
		CpuMillicores: int64(cpus * 1000),
		MemoryBytes:   g.Constraints.Limits.GetMemoryBytes(),
	}
	return g
}

func (g WaitingGroup) withMemoryGiB(gib int64) WaitingGroup {
	g.Constraints.Limits = &ateapi.Resources{
		CpuMillicores: g.Constraints.Limits.GetCpuMillicores(),
		MemoryBytes:   gib << 30,
	}
	return g
}

func (g WaitingGroup) requiresCapabilities(caps ...string) WaitingGroup {
	g.Constraints.RequiredCapabilities = NewCapabilityRequirement(caps)
	return g
}

func (g WaitingGroup) withActorSelector(set labels.Set) WaitingGroup {
	g.Constraints.ActorSelector = labels.SelectorFromSet(set)
	return g
}

func (g WaitingGroup) withTemplateSelector(set labels.Set) WaitingGroup {
	g.Constraints.TemplateSelector = labels.SelectorFromSet(set)
	return g
}

func (g WaitingGroup) withSandboxClass(class string) WaitingGroup {
	g.Constraints.SandboxClass = class
	return g
}

// withSnapshot gives the actors a gVisor snapshot of bundle hash, which a
// worker of another bundle may restore at ROOTFS.
func (g WaitingGroup) withSnapshot(hash string) WaitingGroup {
	return g.withSnapshotClass("gvisor", hash)
}

func (g WaitingGroup) withSnapshotClass(class, hash string) WaitingGroup {
	g.Constraints.SnapshotRuntime = hardware.NewRequirement(sandboxRuntime(class, "amd64", hash))
	g.Constraints.MinFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	return g
}

func (g WaitingGroup) withPreferredNode(node string) WaitingGroup {
	g.Constraints.PreferredNode = node
	return g
}

// nsSizes keys the sizes of pools in namespace "ns" by PoolKey.
func nsSizes(sizes map[string]int32) map[PoolKey]int32 {
	out := make(map[PoolKey]int32, len(sizes))
	for name, n := range sizes {
		out[PoolKey{Namespace: "ns", Name: name}] = n
	}
	return out
}

func cloneWorkers(workers []*ateapi.Worker) []*ateapi.Worker {
	out := make([]*ateapi.Worker, len(workers))
	for i, w := range workers {
		out[i] = proto.CloneOf(w)
	}
	return out
}

func cloneWaiting(groups []WaitingGroup) []WaitingGroup {
	if groups == nil {
		return nil
	}
	out := make([]WaitingGroup, len(groups))
	for i, g := range groups {
		c := g.Constraints
		c.SnapshotRuntime = hardware.NewRequirement(proto.CloneOf(c.SnapshotRuntime.Runtime()))
		c.RequiredCapabilities = CapabilityRequirement{required: slices.Clone(c.RequiredCapabilities.required)}
		if c.TemplateSelector != nil {
			c.TemplateSelector = c.TemplateSelector.DeepCopySelector()
		}
		if c.ActorSelector != nil {
			c.ActorSelector = c.ActorSelector.DeepCopySelector()
		}
		c.Limits = proto.CloneOf(c.Limits)
		out[i] = WaitingGroup{Constraints: c, Count: g.Count}
	}
	return out
}

var constraintsComparers = cmp.Options{
	cmp.Comparer(func(a, b labels.Selector) bool {
		if a == nil || b == nil {
			return a == nil && b == nil
		}
		return a.String() == b.String()
	}),
	cmp.Comparer(func(a, b hardware.Requirement) bool {
		return proto.Equal(a.Runtime(), b.Runtime())
	}),
	cmp.AllowUnexported(CapabilityRequirement{}),
}
