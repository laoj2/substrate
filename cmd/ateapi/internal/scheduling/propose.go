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
	"cmp"
	"maps"
	"slices"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

// PoolKey names a WorkerPool.
type PoolKey struct {
	Namespace string
	Name      string
}

// Pool is the size and the limit of a WorkerPool for ProposeWorkers.
type Pool struct {
	Key PoolKey
	// SpecReplicas is spec.replicas.
	SpecReplicas int32
	// MaxReplicas is the largest size the pool can get. It is SpecReplicas for a pool
	// that does not autoscale.
	MaxReplicas int32
}

// WaitingGroup is the count of waiting actors with the same constraints. A
// waiting actor is one whose last resume found no worker with room.
type WaitingGroup struct {
	Constraints Constraints
	Count       int
}

// Proposal is the result of ProposeWorkers.
type Proposal struct {
	// Workers is the proposed size of each pool in pools that has a
	// registered ACTIVE or UNAVAILABLE worker. A pool with none has no entry,
	// because ProposeWorkers cannot tell what its workers can host.
	Workers map[PoolKey]int32
	// Unplaced is the count of waiting actors that no pool has room for.
	Unplaced int
}

// ProposeWorkers returns the count of workers each pool needs to host its
// actors and the waiting actors.
//
// It simulates placing the waiting actors on three kinds of workers:
//   - Registered: ACTIVE and UNAVAILABLE workers that have registered. They
//     can already hold actors. UNAVAILABLE workers count as ACTIVE.
//   - Pending: empty workers for the pods that have no registered ACTIVE or
//     UNAVAILABLE worker (spec.replicas minus the Registered workers).
//   - New: when a waiting actor fits nowhere else, the simulation adds one
//     worker to the pool where the most remaining waiting actors fit on one
//     new worker. A pool stops at MaxReplicas.
//
// Pending and New workers copy the newest Registered worker of their pool,
// without runtime versions, because those depend on the node the pod lands on.
// So they restore a snapshot at ROOTFS only.
//
// ProposeWorkers places waiting groups largest first by CPU, then memory.
// Groups with equal limits keep their input order. The result does not depend
// on the order of workers or pools.
//
// The count for a pool is the count of its simulated workers that hold an
// actor after the placement, at most spec.replicas, because Kubernetes removes
// the extra workers of a rollout surge. If the pool gets New workers, the count
// is spec.replicas plus the New workers. Else, if a Pending worker holds an
// actor, the count is the Registered workers plus the busy Pending workers,
// because Kubernetes deletes a pod that has not registered before a pod that
// has.
func ProposeWorkers(workers []*ateapi.Worker, pools []Pool, waiting []WaitingGroup) Proposal {
	// buf holds the candidates of every place call.
	buf := new([]int32)
	// 1. Clone the ACTIVE and UNAVAILABLE workers of each pool and count its
	// workers. Sort the clones by name, so the result does not depend on the
	// order of workers.
	knownPools := make(map[PoolKey]bool, len(pools))
	for _, p := range pools {
		knownPools[p.Key] = true
	}

	// simulatedWorkers holds the workers of the simulation. Steps 3 and 5 add to it.
	var simulatedWorkers []*ateapi.Worker
	// registeredPerPool is the count of Registered workers of each pool.
	registeredPerPool := make(map[PoolKey]int32, len(pools))
	// The newest worker of each pool gives the capacity of the Pending and New
	// workers. If the pool changed, the newest worker is the
	// most likely to run the current pod template.
	newestWorkerPerPool := make(map[PoolKey]*ateapi.Worker, len(pools))
	for _, w := range workers {
		key := poolKeyOf(w)
		// A deleted pool can still have workers.
		if !knownPools[key] || !Registered(w) {
			continue
		}

		switch w.GetStatus().GetState() {
		case ateapi.WorkerState_WORKER_STATE_ACTIVE:
			simulatedWorkers = append(simulatedWorkers, proto.CloneOf(w))
		case ateapi.WorkerState_WORKER_STATE_UNAVAILABLE:
			c := proto.CloneOf(w)
			// This assumes that UNAVAILABLE workers will eventually become ACTIVE
			// so, they count as capacity in the simulations.
			c.Status.State = ateapi.WorkerState_WORKER_STATE_ACTIVE
			simulatedWorkers = append(simulatedWorkers, c)
		default:
			// DRAINING workers aren't schedulable and are final.
			continue
		}
		registeredPerPool[key]++
		if n, ok := newestWorkerPerPool[key]; !ok || newer(w, n) {
			newestWorkerPerPool[key] = w
		}
	}
	slices.SortFunc(simulatedWorkers, func(a, b *ateapi.Worker) int {
		return cmp.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())
	})
	numRegistered := len(simulatedWorkers)

	// 2. Make a template for a worker of each pool. We assume that this
	// is what a new, empty worker of such pool would be like.
	workerTmplPerPool := make(map[PoolKey]*ateapi.Worker, len(newestWorkerPerPool))
	for key, w := range newestWorkerPerPool {
		workerTmplPerPool[key] = cloneWorkerForSimulation(w)
	}

	// 3. Add Pending (spec.replicas - Registered) empty workers for each pool:
	// this assumes that those workers will eventually register, so we don't
	// overshoot.
	sortedPools := slices.Clone(pools)
	slices.SortFunc(sortedPools, func(a, b Pool) int {
		return cmp.Or(cmp.Compare(a.Key.Namespace, b.Key.Namespace), cmp.Compare(a.Key.Name, b.Key.Name))
	})
	for _, p := range sortedPools {
		w, ok := workerTmplPerPool[p.Key]
		notRegistered := p.SpecReplicas - registeredPerPool[p.Key]
		if !ok || notRegistered <= 0 {
			continue
		}
		for range notRegistered {
			simulatedWorkers = append(simulatedWorkers, proto.CloneOf(w))
		}
	}

	// 4. Sort the waiting actor groups, so the largest actors go first.
	// Real retries come in any order and can need more workers. Those
	// actors stay waiting, and the next call adds workers for them.
	waitingActors := slices.Clone(waiting)
	slices.SortStableFunc(waitingActors, func(a, b WaitingGroup) int {
		return cmp.Or(
			cmp.Compare(b.Constraints.Limits.GetCpuMillicores(), a.Constraints.Limits.GetCpuMillicores()),
			cmp.Compare(b.Constraints.Limits.GetMemoryBytes(), a.Constraints.Limits.GetMemoryBytes()),
		)
	})

	// 5. Place each waiting actor on a simulated worker. Add a new worker
	// only when no simulated worker has room.
	unplaced := 0
	// newWorkersPerPool is the count of New workers of each pool.
	newWorkersPerPool := make(map[PoolKey]int32, len(pools))
	for i, actorGroup := range waitingActors {
		// Workers only fill, and the actors of a group have the same
		// constraints. So the workers before fullBefore have no room for the
		// rest of the group.
		fullBefore := 0
		for placed := range actorGroup.Count {
			// 5.1. Book the worker that Schedule ranks highest.
			if place(buf, simulatedWorkers[fullBefore:], actorGroup.Constraints) {
				continue
			}

			// 5.2. No worker has room, so add a New worker to the pool that
			// selectPool returns, and place the actor on it. selectPool gets
			// the remaining actors: the rest of this group and the groups
			// after it.
			fullBefore = len(simulatedWorkers)
			remaining := slices.Clone(waitingActors[i:])
			remaining[0].Count -= placed
			key, ok := selectPool(buf, sortedPools, workerTmplPerPool, newWorkersPerPool, remaining)
			if !ok {
				// Nothing changed, so the rest of the group fails too.
				unplaced += actorGroup.Count - placed
				break
			}
			w := proto.CloneOf(workerTmplPerPool[key])
			// selectPool checked that the actor fits on an empty worker of this pool.
			place(buf, []*ateapi.Worker{w}, actorGroup.Constraints)
			simulatedWorkers = append(simulatedWorkers, w)
			newWorkersPerPool[key]++
		}
	}

	// 6. Count the simulated workers that hold an actor, and propose the size
	// of each pool from that count, as the doc comment says.
	busyWorkersPerPool := make(map[PoolKey]int32, len(pools))
	busyPending := make(map[PoolKey]int32, len(pools))
	for i, w := range simulatedWorkers {
		if w.GetStatus().GetAllocated().GetActors() == 0 {
			continue
		}
		busyWorkersPerPool[poolKeyOf(w)]++
		// Pending and New workers sit at index >= numRegistered. busyPending is
		// read only for a pool with no New workers.
		if i >= numRegistered {
			busyPending[poolKeyOf(w)]++
		}
	}
	proposed := make(map[PoolKey]int32, len(pools))
	for _, p := range pools {
		if _, ok := workerTmplPerPool[p.Key]; !ok {
			continue
		}
		if addedCount := newWorkersPerPool[p.Key]; addedCount > 0 { // Grow pools
			proposed[p.Key] = p.SpecReplicas + addedCount
		} else if busyPending[p.Key] > 0 { // Keep all Registered workers plus the busy Pending workers.
			proposed[p.Key] = registeredPerPool[p.Key] + busyPending[p.Key]
		} else { // Keep only the busy workers.
			proposed[p.Key] = min(busyWorkersPerPool[p.Key], p.SpecReplicas)
		}
	}
	return Proposal{Workers: proposed, Unplaced: unplaced}
}

// cloneWorkerForSimulation returns an empty ACTIVE worker with only the
// pool-level fields of w that a new worker inherits.
func cloneWorkerForSimulation(w *ateapi.Worker) *ateapi.Worker {
	classes := make([]*ateapi.WorkerSandboxClass, len(w.GetStatus().GetSandboxClasses()))
	for i, class := range w.GetStatus().GetSandboxClasses() {
		classes[i] = &ateapi.WorkerSandboxClass{
			SandboxClass: class.GetSandboxClass(),
			DefaultRuntime: &ateapi.WorkerSandboxRuntime{
				ActorOverhead: proto.CloneOf(class.GetDefaultRuntime().GetActorOverhead()),
			},
			DeclaredCapabilities: proto.CloneOf(class.GetDeclaredCapabilities()),
		}
	}
	return &ateapi.Worker{
		WorkerNamespace: w.GetWorkerNamespace(),
		WorkerPool:      w.GetWorkerPool(),
		Labels:          maps.Clone(w.GetLabels()),
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:        proto.CloneOf(w.GetStatus().GetCapacity()),
			RegisteredEpoch: 1,
			SandboxClasses:  classes,
		},
	}
}

// newer reports whether a was created after b. The larger name breaks a tie.
// In a WorkerPool update, the newest worker is the most likely to have the new
// template.
func newer(a, b *ateapi.Worker) bool {
	aCreated := a.GetMetadata().GetCreateTime().AsTime()
	bCreated := b.GetMetadata().GetCreateTime().AsTime()
	return cmp.Or(aCreated.Compare(bCreated), cmp.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())) > 0
}

func poolKeyOf(w *ateapi.Worker) PoolKey {
	return PoolKey{Namespace: w.GetWorkerNamespace(), Name: w.GetWorkerPool()}
}

// place books the actor on the worker of workers that schedule ranks highest,
// and reports whether one had room.
func place(buf *[]int32, workers []*ateapi.Worker, constraints Constraints) bool {
	s := schedule(buf, workers, constraints, leastLoaded)
	if s.Worker == nil {
		return false
	}
	assignment := &ateapi.ActorAssignment{Resources: s.Booking}
	s.Worker.Status.Allocated = resources.AddToAllocated(s.Worker.GetStatus().GetAllocated(), assignment, +1)
	return true
}

// selectPool returns the pool that gets a new worker for the first actor of
// remaining. Of the pools below their MaxReplicas that can host it, it selects
// the pool where the most of remaining fit together on one new worker. Ties go
// to the first pool in pools.
func selectPool(buf *[]int32, pools []Pool, workerTmplForPool map[PoolKey]*ateapi.Worker, newWorkers map[PoolKey]int32, remaining []WaitingGroup) (PoolKey, bool) {
	var (
		best      PoolKey
		bestCount int
	)
	for _, p := range pools {
		// 1. Skip a pool with no template, because we don't know what its
		// workers can host. Skip a pool at its MaxReplicas, because the HPA
		// cannot add a worker to it.
		workerTmpl, ok := workerTmplForPool[p.Key]
		if !ok || p.SpecReplicas+newWorkers[p.Key] >= p.MaxReplicas {
			continue
		}

		// 2. Place the first actor on a trial worker.
		trial := []*ateapi.Worker{proto.CloneOf(workerTmpl)}
		if !place(buf, trial, remaining[0].Constraints) {
			continue
		}

		// 3. Fill the trial worker with the rest of remaining, in order, and
		// count the actors that fit. A pool that fits more of them needs fewer
		// new workers in total. When one actor of a group does not fit, the rest
		// of the group does not fit either, because they have the same
		// constraints. A smaller actor of a later group can still fit.
		count := 1
		capActors := trial[0].GetStatus().GetCapacity().GetActors()
		for i, g := range remaining {
			if trial[0].GetStatus().GetAllocated().GetActors() >= capActors {
				break
			}
			n := g.Count
			if i == 0 {
				n--
			}
			for range n {
				if !place(buf, trial, g.Constraints) {
					break
				}
				count++
			}
		}

		// 4. Keep the pool with the highest count. Only a higher count
		// replaces best, so a tie goes to the first pool. ProposeWorkers
		// sorts pools by name, so each call gives the same result.
		if count > bestCount {
			best, bestCount = p.Key, count
		}
	}
	return best, bestCount > 0
}
