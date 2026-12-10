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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// fullWorker is a registered 16-CPU worker of pool ns/pool with all its CPU
// used.
func fullWorker(name, pool string) *ateapi.Worker {
	w := testWorker("gvisor", pool)
	w.Metadata = &ateapi.ResourceMetadata{Name: name}
	w.WorkerNamespace = "ns"
	w.WorkerPool = pool
	w.Status.Capacity.CpuMillicores = 16000
	w.Status.Allocated = &ateapi.WorkerResources{Actors: 1, CpuMillicores: 16000}
	return w
}

// emptyWorker is fullWorker with no actors.
func emptyWorker(name, pool string) *ateapi.Worker {
	w := fullWorker(name, pool)
	w.Status.Allocated = nil
	return w
}

func workerPool(name string, replicas int32, autoscaling *atev1.WorkerPoolAutoscaling) *atev1.WorkerPool {
	return &atev1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
		Spec:       atev1.WorkerPoolSpec{Replicas: replicas, Autoscaling: autoscaling},
	}
}

func bounded(minReplicas *int32, maxReplicas int32) *atev1.WorkerPoolAutoscaling {
	return &atev1.WorkerPoolAutoscaling{MinReplicas: minReplicas, MaxReplicas: maxReplicas}
}

// eightCPU is three actors of 8 CPU. Two of them fit on one new worker.
var eightCPU = []store.WaitingActorGroup{{
	Actor: &autoscalerpb.WaitingActor{Limits: &ateapi.Resources{CpuMillicores: 8000}},
	Count: 3,
}}

type fakeWaitingStore struct {
	groups []store.WaitingActorGroup
	err    atomic.Pointer[error]
}

func (f *fakeWaitingStore) ListWaitingActorGroups(context.Context) ([]store.WaitingActorGroup, error) {
	if err := f.err.Load(); err != nil {
		return nil, *err
	}
	return f.groups, nil
}

// fakeClock is a time that tests move by hand.
type fakeClock struct{ now atomic.Int64 }

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.now.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.now.Add(int64(d)) }

func newTestRecommender(t *testing.T, waiting waitingStore, workers []*ateapi.Worker, pools []*atev1.WorkerPool) (*Recommender, *fakeClock, *sdkmetric.ManualReader) {
	t.Helper()
	clock := &fakeClock{}
	r := NewRecommender(waiting,
		func() ([]*ateapi.Worker, error) { return workers, nil },
		func() ([]*atev1.WorkerPool, error) { return pools, nil },
		func(r *Recommender) { r.now = clock.Now },
	)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	if err := r.RegisterMetrics(mp.Meter("ateapi")); err != nil {
		t.Fatalf("RegisterMetrics: %v", err)
	}
	return r, clock, reader
}

// gauges holds the collected values of the recommendation gauges.
type gauges struct {
	// recommended is the value of each pool, by name.
	recommended map[string]int64
	waiting     *int64
	unplaced    *int64
}

// collect returns the gauge values. It fails t if a gauge has the wrong unit,
// kind, or attributes.
func collect(t *testing.T, reader *sdkmetric.ManualReader) gauges {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	got := gauges{recommended: map[string]int64{}}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[int64])
			if !ok {
				t.Fatalf("%s data = %T, want an int64 gauge", m.Name, m.Data)
			}
			switch m.Name {
			case recommendedWorkersMetric:
				if m.Unit != "{worker}" {
					t.Errorf("%s unit = %q, want {worker}", m.Name, m.Unit)
				}
				for _, dp := range g.DataPoints {
					ns, _ := dp.Attributes.Value(ateattr.WorkerPoolNamespaceKey)
					name, _ := dp.Attributes.Value(ateattr.WorkerPoolNameKey)
					if dp.Attributes.Len() != 2 || ns.AsString() != "ns" {
						t.Errorf("attributes = %v, want the pool namespace ns and the pool name", dp.Attributes.ToSlice())
					}
					got.recommended[name.AsString()] = dp.Value
				}
			case waitingActorsMetric, unplacedActorsMetric:
				if m.Unit != "{actor}" {
					t.Errorf("%s unit = %q, want {actor}", m.Name, m.Unit)
				}
				if len(g.DataPoints) != 1 || g.DataPoints[0].Attributes.Len() != 0 {
					t.Fatalf("%s points = %v, want one with no attributes", m.Name, g.DataPoints)
				}
				v := g.DataPoints[0].Value
				if m.Name == waitingActorsMetric {
					got.waiting = &v
				} else {
					got.unplaced = &v
				}
			}
		}
	}
	return got
}

func TestRecommenderGauges(t *testing.T) {
	tests := []struct {
		name    string
		workers []*ateapi.Worker
		pools   []*atev1.WorkerPool
		// noWaiting gives no waiting actors, instead of eightCPU.
		noWaiting bool
		// noResult skips the calculation.
		noResult bool
		// age is how old the result is when the gauges are read.
		age  time.Duration
		want gauges
	}{
		{
			name:    "pool without autoscaling has no series and does not grow",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, nil)},
			want:    gauges{recommended: map[string]int64{}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](3)},
		},
		{
			name:    "autoscaled pool grows",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10))},
			want:    gauges{recommended: map[string]int64{"a": 3}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](0)},
		},
		{
			name:    "maxReplicas stops the growth",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 2))},
			want:    gauges{recommended: map[string]int64{"a": 2}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](1)},
		},
		{
			name:    "pool without autoscaling leaves the actors to an autoscaled pool",
			workers: []*ateapi.Worker{fullWorker("a-1", "a"), fullWorker("b-1", "b")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, nil), workerPool("b", 1, bounded(nil, 10))},
			want:    gauges{recommended: map[string]int64{"b": 3}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](0)},
		},
		{
			name:      "idle pool gets the default minReplicas",
			workers:   []*ateapi.Worker{emptyWorker("a-1", "a"), emptyWorker("a-2", "a")},
			pools:     []*atev1.WorkerPool{workerPool("a", 2, bounded(nil, 10))},
			noWaiting: true,
			want:      gauges{recommended: map[string]int64{"a": 1}, waiting: ptr.To[int64](0), unplaced: ptr.To[int64](0)},
		},
		{
			name:      "minReplicas floors the recommendation",
			workers:   []*ateapi.Worker{emptyWorker("a-1", "a"), emptyWorker("a-2", "a"), emptyWorker("a-3", "a"), emptyWorker("a-4", "a")},
			pools:     []*atev1.WorkerPool{workerPool("a", 4, bounded(ptr.To[int32](3), 10))},
			noWaiting: true,
			want:      gauges{recommended: map[string]int64{"a": 3}, waiting: ptr.To[int64](0), unplaced: ptr.To[int64](0)},
		},
		{
			name:    "pool with no registered worker has no series",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10)), workerPool("b", 2, bounded(nil, 10))},
			want:    gauges{recommended: map[string]int64{"a": 3}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](0)},
		},
		{
			name:     "no result reports nothing",
			workers:  []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:    []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10))},
			noResult: true,
			want:     gauges{recommended: map[string]int64{}},
		},
		{
			name:    "stale result reports nothing",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10))},
			age:     resultMaxAge + time.Second,
			want:    gauges{recommended: map[string]int64{}},
		},
		{
			name:    "result at the maximum age is reported",
			workers: []*ateapi.Worker{fullWorker("a-1", "a")},
			pools:   []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10))},
			age:     resultMaxAge,
			want:    gauges{recommended: map[string]int64{"a": 3}, waiting: ptr.To[int64](3), unplaced: ptr.To[int64](0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			waiting := &fakeWaitingStore{groups: eightCPU}
			if tc.noWaiting {
				waiting.groups = nil
			}
			r, clock, reader := newTestRecommender(t, waiting, tc.workers, tc.pools)
			if !tc.noResult {
				if err := r.calculate(t.Context()); err != nil {
					t.Fatalf("calculate: %v", err)
				}
			}
			clock.Advance(tc.age)
			if diff := cmp.Diff(tc.want, collect(t, reader), cmp.AllowUnexported(gauges{})); diff != "" {
				t.Errorf("gauges mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// A failed calculation keeps the last result until it is stale.
func TestRecommenderKeepsResultOnError(t *testing.T) {
	waiting := &fakeWaitingStore{groups: eightCPU}
	r, clock, reader := newTestRecommender(t, waiting, []*ateapi.Worker{fullWorker("a-1", "a")}, []*atev1.WorkerPool{workerPool("a", 1, bounded(nil, 10))})
	if err := r.calculate(t.Context()); err != nil {
		t.Fatalf("calculate: %v", err)
	}

	storeErr := errors.New("store down")
	waiting.err.Store(&storeErr)
	clock.Advance(resultMaxAge / 2)
	if err := r.calculate(t.Context()); !errors.Is(err, storeErr) {
		t.Fatalf("calculate() = %v, want %v", err, storeErr)
	}
	if diff := cmp.Diff(map[string]int64{"a": 3}, collect(t, reader).recommended); diff != "" {
		t.Errorf("gauge after a failed calculation mismatch (-want +got):\n%s", diff)
	}
	clock.Advance(resultMaxAge)
	if got := collect(t, reader).recommended; len(got) != 0 {
		t.Errorf("gauge after the result went stale = %v, want nothing", got)
	}
}
