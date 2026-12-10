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

package functionaltest

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

// An autoscaled pool of one worker with room for one actor gets a
// recommendation of 1 worker. Resuming a second actor while the worker hosts
// the first fails with RESOURCE_EXHAUSTED, and ate-api eventually recommends 2
// workers for the pool.
func TestWorkerPool_RecommendsWorkerForWaitingActor(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateWorkerPoolAutoscaling))
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.Autoscale(pool, 1, 3)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)
	h.RunningActor(as, tmpl)
	h.Eventually("ate-api recommends 1 worker", func() bool {
		n, ok := h.RecommendedWorkers(pool)
		return ok && n == 1
	})

	actor := h.NewActor(as, tmpl)
	_, err := h.Control.ResumeActor(t.Context(), &ateapi.ResumeActorRequest{Actor: harness.ActorRef(actor)})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("ResumeActor with the only worker full = %v, want ResourceExhausted", err)
	}
	h.Eventually("ate-api recommends 2 workers", func() bool {
		n, ok := h.RecommendedWorkers(pool)
		return ok && n == 2
	})
}
