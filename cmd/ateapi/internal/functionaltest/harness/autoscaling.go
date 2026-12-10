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

package harness

import (
	"context"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/ateattr"
)

// recommendedWorkersMetric is the gauge ate-api exports for each autoscaled
// pool.
const recommendedWorkersMetric = "ate.workerpool.recommended_workers"

// Autoscale does what an operator does to autoscale pool: it creates the
// WorkerPool object with replicas and spec.autoscaling.maxReplicas, which
// ate-api watches.
func (h *Harness) Autoscale(pool *WorkerPool, replicas, maxReplicas int32) {
	h.t.Helper()
	wp := &atev1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: workerNamespace, Name: pool.Name},
		Spec: atev1.WorkerPoolSpec{
			Replicas:    replicas,
			Autoscaling: &atev1.WorkerPoolAutoscaling{MaxReplicas: maxReplicas},
		},
	}
	if _, err := h.ate.AteV1().WorkerPools(workerNamespace).Create(h.ctx, wp, metav1.CreateOptions{}); err != nil {
		h.t.Fatalf("creating WorkerPool %s: %v", pool.Name, err)
	}
}

// RecommendedWorkers returns the number of workers ate-api recommends for
// pool, and false while it reports none.
func (h *Harness) RecommendedWorkers(pool *WorkerPool) (int64, bool) {
	h.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := h.metrics.Collect(context.Background(), &rm); err != nil {
		h.t.Fatalf("collecting metrics: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != recommendedWorkersMetric {
				continue
			}
			g, ok := m.Data.(metricdata.Gauge[int64])
			if !ok {
				h.t.Fatalf("%s data = %T, want an int64 gauge", m.Name, m.Data)
			}
			for _, dp := range g.DataPoints {
				ns, _ := dp.Attributes.Value(ateattr.WorkerPoolNamespaceKey)
				name, _ := dp.Attributes.Value(ateattr.WorkerPoolNameKey)
				if ns.AsString() == workerNamespace && name.AsString() == pool.Name {
					return dp.Value, true
				}
			}
		}
	}
	return 0, false
}
