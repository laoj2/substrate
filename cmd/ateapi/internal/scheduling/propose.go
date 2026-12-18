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
	"slices"

	"go.ate.dev/substrate/api/ateapi/v1"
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
	// MaxReplicas caps the New workers added beyond SpecReplicas. It is
	// SpecReplicas for a pool that does not autoscale. If SpecReplicas already
	// exceeds MaxReplicas, no New workers are added, and the proposal can still
	// be up to SpecReplicas.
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
//   - Registered: ACTIVE and UNAVAILABLE workers that have registered, at most
//     spec.replicas per pool (keeping the busiest, newest on a tie, because
//     Kubernetes removes the extra workers of a rollout surge). They can
//     already hold actors. UNAVAILABLE workers count as ACTIVE.
//   - Pending: empty workers for the pods that have no registered ACTIVE or
//     UNAVAILABLE worker (spec.replicas minus the Registered workers).
//   - New: after placing as many waiting actors as fit on Registered and
//     Pending workers, when a remaining actor fits nowhere else, the simulation
//     adds one worker to the pool where the most remaining waiting actors fit
//     on one new worker. A pool stops at MaxReplicas.
//
// Pending and New workers copy the newest registered ACTIVE or UNAVAILABLE
// worker of their pool, without runtime versions, because those depend on the
// node the pod lands on. So they restore a snapshot at ROOTFS only.
//
// ProposeWorkers places waiting groups largest first by CPU, then memory.
// Groups with equal limits keep their input order. The result does not depend
// on the order of workers or pools. Callers must pass unique Pool.Key entries
// with non-negative SpecReplicas, and unique worker Metadata.Name values.
//
// The count for a pool is the count of its simulated workers that hold an
// actor after the placement. If the pool gets New workers, the count is
// spec.replicas plus the New workers. Else, if a Pending worker holds an
// actor, the count is the Registered workers plus the busy Pending workers,
// because Kubernetes deletes a pod that has not registered before a pod that
// has.
func ProposeWorkers(workers []*ateapi.Worker, pools []Pool, waiting []WaitingGroup) Proposal {
	// 1. Group registered ACTIVE and UNAVAILABLE workers by pool, and track the
	// newest one of each pool for Pending and New worker templates.
	registeredByPool, newestPerPool := indexRegisteredWorkers(workers, pools)

	// 2. Filter positive-count waiting groups and sort them largest first. When
	// none wait, no worker is mutated, so skip cloning and count busy workers.
	waitingActors := prepareWaitingGroups(waiting)
	if len(waitingActors) == 0 {
		return proposeSteadyState(pools, registeredByPool, newestPerPool)
	}

	sortedPools := slices.Clone(pools)
	slices.SortFunc(sortedPools, func(a, b Pool) int {
		return cmp.Or(cmp.Compare(a.Key.Namespace, b.Key.Namespace), cmp.Compare(a.Key.Name, b.Key.Name))
	})

	// 3. Build the initial simulated fleet from Registered and Pending workers.
	fleet := buildSimulatedFleet(sortedPools, registeredByPool, newestPerPool)

	// 4. Place waiting actors on Registered and Pending workers first, then add
	// New workers for any leftovers.
	var candBuf []batchCandidate
	leftovers := placeOnExisting(&candBuf, fleet.workers, waitingActors)
	newWorkers, unplaced := placeOnNew(&candBuf, &fleet, sortedPools, leftovers)

	// 5. Count busy simulated workers and propose each pool's size.
	return buildProposal(sortedPools, fleet, newWorkers, unplaced)
}

// simulatedFleet holds the simulated workers and pool metadata shared across
// the phases of ProposeWorkers.
type simulatedFleet struct {
	// workers holds Registered workers at indices < numRegistered, followed by
	// Pending workers, and then New workers appended during placement.
	workers       []*ateapi.Worker
	numRegistered int
	registered    map[PoolKey]int32
	templates     map[PoolKey]*ateapi.Worker
}

// indexRegisteredWorkers groups registered ACTIVE and UNAVAILABLE workers of
// known pools by PoolKey and returns the newest such worker per pool.
func indexRegisteredWorkers(workers []*ateapi.Worker, pools []Pool) (map[PoolKey][]*ateapi.Worker, map[PoolKey]*ateapi.Worker) {
	knownPools := make(map[PoolKey]bool, len(pools))
	for _, p := range pools {
		knownPools[p.Key] = true
	}

	byPool := make(map[PoolKey][]*ateapi.Worker, len(pools))
	newest := make(map[PoolKey]*ateapi.Worker, len(pools))
	for _, w := range workers {
		key := poolKeyOf(w)
		// A deleted pool can still have workers.
		if !knownPools[key] || !Registered(w) {
			continue
		}
		state := w.GetStatus().GetState()
		if state != ateapi.WorkerState_WORKER_STATE_ACTIVE && state != ateapi.WorkerState_WORKER_STATE_UNAVAILABLE {
			// DRAINING workers are not schedulable and are final.
			continue
		}
		byPool[key] = append(byPool[key], w)
		if n, ok := newest[key]; !ok || newer(w, n) {
			newest[key] = w
		}
	}
	return byPool, newest
}

// prepareWaitingGroups drops non-positive counts and sorts waiting groups
// largest first by CPU, then memory, keeping input order on ties.
func prepareWaitingGroups(waiting []WaitingGroup) []WaitingGroup {
	var groups []WaitingGroup
	for _, g := range waiting {
		if g.Count > 0 {
			groups = append(groups, g)
		}
	}
	slices.SortStableFunc(groups, func(a, b WaitingGroup) int {
		return cmp.Or(
			cmp.Compare(b.Constraints.Limits.GetCpuMillicores(), a.Constraints.Limits.GetCpuMillicores()),
			cmp.Compare(b.Constraints.Limits.GetMemoryBytes(), a.Constraints.Limits.GetMemoryBytes()),
		)
	})
	return groups
}

// proposeSteadyState computes pool sizes when no actors wait, avoiding worker
// cloning by counting busy registered workers directly.
func proposeSteadyState(pools []Pool, registeredByPool map[PoolKey][]*ateapi.Worker, newestPerPool map[PoolKey]*ateapi.Worker) Proposal {
	proposed := make(map[PoolKey]int32, len(newestPerPool))
	for _, p := range pools {
		if _, ok := newestPerPool[p.Key]; !ok {
			continue
		}
		var busy int32
		for _, w := range registeredByPool[p.Key] {
			if w.GetStatus().GetAllocated().GetActors() > 0 {
				busy++
			}
		}
		proposed[p.Key] = min(busy, max(0, p.SpecReplicas))
	}
	return Proposal{Workers: proposed}
}

// buildSimulatedFleet constructs the initial simulated workers: at most
// spec.replicas Registered workers per pool (busiest first) sorted by name,
// followed by empty Pending workers (spec.replicas minus Registered).
func buildSimulatedFleet(sortedPools []Pool, registeredByPool map[PoolKey][]*ateapi.Worker, newestPerPool map[PoolKey]*ateapi.Worker) simulatedFleet {
	// 1. Shallow-clone at most spec.replicas Registered workers per pool so
	// extra rollout-surge workers do not absorb waiting actors.
	var workers []*ateapi.Worker
	registered := make(map[PoolKey]int32, len(sortedPools))
	for _, p := range sortedPools {
		reg := registeredByPool[p.Key]
		limit := max(0, int(p.SpecReplicas))
		if len(reg) > limit {
			slices.SortFunc(reg, cmpBusiest)
			reg = reg[:limit]
		}
		for _, w := range reg {
			workers = append(workers, shallowCloneWorker(w))
		}
		registered[p.Key] = int32(len(reg))
	}
	slices.SortFunc(workers, func(a, b *ateapi.Worker) int {
		return cmp.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())
	})
	numRegistered := len(workers)

	// 2. Build an empty template for each pool and add Pending workers so the
	// simulation does not overshoot while new pods are starting.
	templates := make(map[PoolKey]*ateapi.Worker, len(newestPerPool))
	for key, w := range newestPerPool {
		templates[key] = workerTemplate(w)
	}
	for _, p := range sortedPools {
		tmpl, ok := templates[p.Key]
		notRegistered := p.SpecReplicas - registered[p.Key]
		if !ok || notRegistered <= 0 {
			continue
		}
		for range notRegistered {
			workers = append(workers, newSimulatedWorker(tmpl))
		}
	}

	return simulatedFleet{
		workers:       workers,
		numRegistered: numRegistered,
		registered:    registered,
		templates:     templates,
	}
}

// placeOnExisting books as many waiting actors as fit on Registered and Pending
// workers and returns the remaining groups that need New workers.
func placeOnExisting(candBuf *[]batchCandidate, workers []*ateapi.Worker, waiting []WaitingGroup) []WaitingGroup {
	var leftovers []WaitingGroup
	for _, g := range waiting {
		placed := scheduleMany(candBuf, workers, g.Constraints, g.Count)
		if rem := g.Count - placed; rem > 0 {
			leftovers = append(leftovers, WaitingGroup{Constraints: g.Constraints, Count: rem})
		}
	}
	return leftovers
}

// placeOnNew places leftovers onto New workers appended to fleet.workers,
// adding a worker only when no New worker has room.
func placeOnNew(candBuf *[]batchCandidate, fleet *simulatedFleet, sortedPools []Pool, leftovers []WaitingGroup) (map[PoolKey]int32, int) {
	newWorkers := make(map[PoolKey]int32, len(sortedPools))
	if len(leftovers) == 0 {
		return newWorkers, 0
	}

	// 1. Precompute suffix minimums so selectPool stops scanning remaining
	// groups once a trial worker lacks CPU or memory for any of them.
	// leftovers is sorted descending by CPU, so its last element has the
	// minimum CPU of every suffix.
	minLeftoverCPU := leftovers[len(leftovers)-1].Constraints.Limits.GetCpuMillicores()
	suffixMinMem := make([]int64, len(leftovers))
	suffixMinMem[len(leftovers)-1] = leftovers[len(leftovers)-1].Constraints.Limits.GetMemoryBytes()
	for k := len(leftovers) - 2; k >= 0; k-- {
		suffixMinMem[k] = min(suffixMinMem[k+1], leftovers[k].Constraints.Limits.GetMemoryBytes())
	}

	// 2. For each group, fill any New workers added by earlier groups first,
	// then add New workers from the pool selectPool picks until none remain.
	numExisting := len(fleet.workers)
	unplaced := 0
	for i, g := range leftovers {
		placed := scheduleMany(candBuf, fleet.workers[numExisting:], g.Constraints, g.Count)
		for placed < g.Count {
			leftovers[i].Count = g.Count - placed
			key, ok := selectPool(sortedPools, fleet.templates, newWorkers, leftovers[i:], minLeftoverCPU, suffixMinMem[i:])
			if !ok {
				unplaced += g.Count - placed
				break
			}
			w := newSimulatedWorker(fleet.templates[key])
			// w is the only worker with room for g, so fill it before picking
			// another pool.
			single := [1]*ateapi.Worker{w}
			placed += scheduleMany(candBuf, single[:], g.Constraints, g.Count-placed)
			fleet.workers = append(fleet.workers, w)
			newWorkers[key]++
		}
	}
	return newWorkers, unplaced
}

// buildProposal counts busy simulated workers and computes the proposed size
// of each pool with a registered worker template.
func buildProposal(sortedPools []Pool, fleet simulatedFleet, newWorkers map[PoolKey]int32, unplaced int) Proposal {
	busyWorkers := make(map[PoolKey]int32, len(sortedPools))
	busyPending := make(map[PoolKey]int32, len(sortedPools))
	for i, w := range fleet.workers {
		if w.GetStatus().GetAllocated().GetActors() == 0 {
			continue
		}
		key := poolKeyOf(w)
		busyWorkers[key]++
		// Pending and New workers sit at index >= numRegistered. busyPending is
		// read only for a pool with no New workers.
		if i >= fleet.numRegistered {
			busyPending[key]++
		}
	}

	proposed := make(map[PoolKey]int32, len(sortedPools))
	for _, p := range sortedPools {
		if _, ok := fleet.templates[p.Key]; !ok {
			continue
		}
		if addedCount := newWorkers[p.Key]; addedCount > 0 {
			proposed[p.Key] = p.SpecReplicas + addedCount
		} else if busyPending[p.Key] > 0 {
			proposed[p.Key] = fleet.registered[p.Key] + busyPending[p.Key]
		} else {
			proposed[p.Key] = busyWorkers[p.Key]
		}
	}
	return Proposal{Workers: proposed, Unplaced: unplaced}
}

// shallowCloneWorker returns an ACTIVE simulated copy of w sharing its
// immutable fields and owning a private copy of Allocated.
func shallowCloneWorker(w *ateapi.Worker) *ateapi.Worker {
	var alloc *ateapi.WorkerResources
	if a := w.GetStatus().GetAllocated(); a != nil {
		alloc = &ateapi.WorkerResources{
			CpuMillicores: a.CpuMillicores,
			MemoryBytes:   a.MemoryBytes,
			Actors:        a.Actors,
		}
	}
	return &ateapi.Worker{
		Metadata:        w.Metadata,
		WorkerNamespace: w.WorkerNamespace,
		WorkerPool:      w.WorkerPool,
		NodeName:        w.NodeName,
		Labels:          w.Labels,
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:        w.GetStatus().GetCapacity(),
			Allocated:       alloc,
			RegisteredEpoch: w.GetStatus().GetRegisteredEpoch(),
			SandboxClasses:  w.GetStatus().GetSandboxClasses(),
		},
	}
}

// workerTemplate returns an empty ACTIVE worker with only the pool-level fields
// of w that a new worker inherits, sharing immutable submessages.
func workerTemplate(w *ateapi.Worker) *ateapi.Worker {
	classes := make([]*ateapi.WorkerSandboxClass, len(w.GetStatus().GetSandboxClasses()))
	for i, class := range w.GetStatus().GetSandboxClasses() {
		classes[i] = &ateapi.WorkerSandboxClass{
			SandboxClass: class.GetSandboxClass(),
			DefaultRuntime: &ateapi.WorkerSandboxRuntime{
				ActorOverhead: class.GetDefaultRuntime().GetActorOverhead(),
			},
			DeclaredCapabilities: class.GetDeclaredCapabilities(),
		}
	}
	return &ateapi.Worker{
		WorkerNamespace: w.GetWorkerNamespace(),
		WorkerPool:      w.GetWorkerPool(),
		Labels:          w.GetLabels(),
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:        w.GetStatus().GetCapacity(),
			RegisteredEpoch: 1,
			SandboxClasses:  classes,
		},
	}
}

// newSimulatedWorker returns an empty worker sharing tmpl's immutable fields
// with its own mutable Status.
func newSimulatedWorker(tmpl *ateapi.Worker) *ateapi.Worker {
	return &ateapi.Worker{
		WorkerNamespace: tmpl.WorkerNamespace,
		WorkerPool:      tmpl.WorkerPool,
		Labels:          tmpl.Labels,
		Status: &ateapi.WorkerStatus{
			State:           tmpl.Status.State,
			Capacity:        tmpl.Status.Capacity,
			RegisteredEpoch: tmpl.Status.RegisteredEpoch,
			SandboxClasses:  tmpl.Status.SandboxClasses,
		},
	}
}

// cmpBusiest orders workers busiest first so rollout-surge trimming drops the
// least loaded extras. Busy workers come before empty ones, then higher
// dominant load, then more allocated actors, then newer workers.
func cmpBusiest(a, b *ateapi.Worker) int {
	aActors := a.GetStatus().GetAllocated().GetActors()
	bActors := b.GetStatus().GetAllocated().GetActors()
	if (aActors > 0) != (bActors > 0) {
		if aActors > 0 {
			return -1
		}
		return 1
	}
	if aActors > 0 {
		if c := cmp.Compare(dominantLoad(b), dominantLoad(a)); c != 0 {
			return c
		}
		if c := cmp.Compare(bActors, aActors); c != 0 {
			return c
		}
	}
	if newer(a, b) {
		return -1
	}
	if newer(b, a) {
		return 1
	}
	return 0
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

// selectPool returns the pool that gets a new worker for the first actor of
// remaining. Of the pools below their MaxReplicas that can host it, it selects
// the pool where the most of remaining fit together on one new worker. Ties go
// to the first pool in pools.
func selectPool(
	pools []Pool,
	workerTmplForPool map[PoolKey]*ateapi.Worker,
	newWorkers map[PoolKey]int32,
	remaining []WaitingGroup,
	minCPU int64,
	suffixMinMem []int64,
) (PoolKey, bool) {
	var (
		best      PoolKey
		bestCount int
	)
	for _, p := range pools {
		// 1. Skip pools with no template or already at MaxReplicas.
		workerTmpl, ok := workerTmplForPool[p.Key]
		if !ok || int64(p.SpecReplicas)+int64(newWorkers[p.Key]) >= int64(p.MaxReplicas) {
			continue
		}

		// 2. Place as many of remaining[0] as fit on a trial worker.
		trial := [1]*ateapi.Worker{newSimulatedWorker(workerTmpl)}
		count := scheduleMany(nil, trial[:], remaining[0].Constraints, remaining[0].Count)
		if count == 0 {
			continue
		}

		// 3. Fill the trial worker with the rest of remaining, stopping once
		// free slots, CPU, or memory cannot fit any later group.
		capRes := trial[0].GetStatus().GetCapacity()
		capActors := capRes.GetActors()
		capCPU := capRes.GetCpuMillicores()
		capMem := capRes.GetMemoryBytes()
		for j := 1; j < len(remaining); j++ {
			alloc := trial[0].GetStatus().GetAllocated()
			if alloc.GetActors() >= capActors {
				break
			}
			if minCPU > 0 && capCPU-alloc.GetCpuMillicores() < minCPU {
				break
			}
			if minMem := suffixMinMem[j]; minMem > 0 && capMem-alloc.GetMemoryBytes() < minMem {
				break
			}
			count += scheduleMany(nil, trial[:], remaining[j].Constraints, remaining[j].Count)
		}

		// 4. Keep the pool with the highest count. Ties go to the first pool in
		// sorted order.
		if count > bestCount {
			best, bestCount = p.Key, count
		}
	}
	return best, bestCount > 0
}
