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

package autoscaler

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/ateattr"
	"go.opentelemetry.io/otel/metric"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	tickInterval = 2 * time.Second
	// tickTimeout bounds the store calls of one calculation, below
	// resultMaxAge.
	tickTimeout = 5 * time.Second
	// resultMaxAge is how long the gauges report a result. After failed
	// ticks, the gauges report nothing once the last result is older.
	resultMaxAge = 10 * time.Second

	recommendedWorkersMetric = "ate.workerpool.recommended_workers"
	waitingActorsMetric      = "ate.autoscaler.waiting_actors"
	unplacedActorsMetric     = "ate.autoscaler.unplaced_actors"
)

type waitingStore interface {
	ListWaitingActorGroups(ctx context.Context) ([]store.WaitingActorGroup, error)
}

// Recommender calculates the number of workers each autoscaled WorkerPool
// needs, and reports it as a gauge. Each ateapi replica runs one. They read
// the same waiting actors, so they report the same values once their worker
// caches agree.
type Recommender struct {
	waiting      waitingStore
	workers      func() ([]*ateapi.Worker, error)
	pools        func() ([]*atev1.WorkerPool, error)
	tickInterval time.Duration
	resultMaxAge time.Duration
	now          func() time.Time

	result atomic.Pointer[recommendation]

	// lastUnplaced is the last unplaced count, so tick logs only when it
	// rises from zero.
	lastUnplaced int
}

type recommendation struct {
	at time.Time
	// workers holds the autoscaled pools that have a registered ACTIVE or
	// UNAVAILABLE worker.
	workers  map[scheduling.PoolKey]int32
	waiting  int
	unplaced int
}

type recommenderOption func(*Recommender)

// NewRecommender returns a Recommender. workers lists all Workers, and pools
// lists all WorkerPools.
func NewRecommender(
	waiting waitingStore,
	workers func() ([]*ateapi.Worker, error),
	pools func() ([]*atev1.WorkerPool, error),
	opts ...recommenderOption,
) *Recommender {
	r := &Recommender{
		waiting:      waiting,
		workers:      workers,
		pools:        pools,
		tickInterval: tickInterval,
		resultMaxAge: resultMaxAge,
		now:          time.Now,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Run calculates every tickInterval until ctx ends.
func (r *Recommender) Run(ctx context.Context) {
	wait.UntilWithContext(ctx, r.tick, r.tickInterval)
}

// tick calculates the recommendation. On an error it keeps the last result,
// which goes stale after resultMaxAge.
func (r *Recommender) tick(ctx context.Context) {
	tickCtx, cancel := context.WithTimeout(ctx, tickTimeout)
	defer cancel()
	if err := r.calculate(tickCtx); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "Failed to calculate the recommended WorkerPool sizes", slog.Any("error", err))
	}
}

func (r *Recommender) calculate(ctx context.Context) error {
	groups, err := r.waiting.ListWaitingActorGroups(ctx)
	if err != nil {
		return err
	}
	workers, err := r.workers()
	if err != nil {
		return fmt.Errorf("listing workers: %w", err)
	}
	wps, err := r.pools()
	if err != nil {
		return fmt.Errorf("listing WorkerPools: %w", err)
	}

	waiting := make([]scheduling.WaitingGroup, len(groups))
	total := 0
	for i, g := range groups {
		waiting[i] = scheduling.WaitingGroup{Constraints: fromProto(g.Actor), Count: g.Count}
		total += g.Count
	}
	pools, bounds := poolInputs(wps)
	p := scheduling.ProposeWorkers(workers, pools, waiting)

	recommended := make(map[scheduling.PoolKey]int32, len(bounds))
	for key, b := range bounds {
		n, ok := p.Workers[key]
		if !ok {
			continue
		}
		recommended[key] = min(max(n, b.min), b.max)
	}
	r.result.Store(&recommendation{at: r.now(), workers: recommended, waiting: total, unplaced: p.Unplaced})

	if r.lastUnplaced == 0 && p.Unplaced > 0 {
		slog.WarnContext(ctx, "Waiting actors that no WorkerPool has room for", slog.Int("count", p.Unplaced))
	}
	r.lastUnplaced = p.Unplaced
	return nil
}

type bounds struct {
	min, max int32
}

// poolInputs returns the size and the limit of each pool, and the bounds of
// each autoscaled pool. The limit of a pool with no spec.autoscaling is
// spec.replicas, so the waiting actors go to another pool.
func poolInputs(wps []*atev1.WorkerPool) ([]scheduling.Pool, map[scheduling.PoolKey]bounds) {
	pools := make([]scheduling.Pool, 0, len(wps))
	autoscaled := map[scheduling.PoolKey]bounds{}
	for _, wp := range wps {
		key := scheduling.PoolKey{Namespace: wp.Namespace, Name: wp.Name}
		p := scheduling.Pool{Key: key, SpecReplicas: wp.Spec.Replicas, MaxReplicas: wp.Spec.Replicas}
		if a := wp.Spec.Autoscaling; a != nil {
			b := bounds{min: 1, max: a.MaxReplicas}
			if a.MinReplicas != nil {
				b.min = *a.MinReplicas
			}
			p.MaxReplicas = max(a.MaxReplicas, wp.Spec.Replicas)
			autoscaled[key] = b
		}
		pools = append(pools, p)
	}
	return pools, autoscaled
}

// RegisterMetrics registers the gauges of the recommendation on meter.
func (r *Recommender) RegisterMetrics(meter metric.Meter) error {
	recommended, err := meter.Int64ObservableGauge(
		recommendedWorkersMetric,
		metric.WithUnit("{worker}"),
		metric.WithDescription("Number of workers an autoscaled WorkerPool needs for its actors and the actors that wait for room."),
	)
	if err != nil {
		return fmt.Errorf("create %s gauge: %w", recommendedWorkersMetric, err)
	}
	waiting, err := meter.Int64ObservableGauge(
		waitingActorsMetric,
		metric.WithUnit("{actor}"),
		metric.WithDescription("Number of actors whose last resume found no worker with room."),
	)
	if err != nil {
		return fmt.Errorf("create %s gauge: %w", waitingActorsMetric, err)
	}
	unplaced, err := meter.Int64ObservableGauge(
		unplacedActorsMetric,
		metric.WithUnit("{actor}"),
		metric.WithDescription("Number of waiting actors that no WorkerPool has room for, even at its largest size."),
	)
	if err != nil {
		return fmt.Errorf("create %s gauge: %w", unplacedActorsMetric, err)
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		res := r.result.Load()
		if res == nil || r.now().Sub(res.at) > r.resultMaxAge {
			return nil
		}
		o.ObserveInt64(waiting, int64(res.waiting))
		o.ObserveInt64(unplaced, int64(res.unplaced))
		for k, n := range res.workers {
			o.ObserveInt64(recommended, int64(n), metric.WithAttributes(
				ateattr.WorkerPoolNamespaceKey.String(k.Namespace),
				ateattr.WorkerPoolNameKey.String(k.Name),
			))
		}
		return nil
	}, recommended, waiting, unplaced)
	if err != nil {
		return fmt.Errorf("register the recommendation callback: %w", err)
	}
	return nil
}
