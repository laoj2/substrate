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
	"log/slog"
	"sync"
	"time"

	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	flushInterval = 500 * time.Millisecond
	// flushTimeout bounds the store calls of one flush.
	flushTimeout = 5 * time.Second
	// maxPending caps the records that each replica keeps between two
	// flushes.
	maxPending = 1000
	// maxResolving caps the resolved actors that each replica keeps between
	// two flushes. It is larger than maxPending because the actors that wait
	// can all resume after one scale-up. A dropped resolve leaves the row
	// until it expires, and the worker assignment hides it from the list while
	// the actor runs.
	maxResolving = 10 * maxPending
)

type waitingWriter interface {
	UpsertWaitingActors(ctx context.Context, actors []store.WaitingActor, ttl time.Duration) error
	ResolveWaitingActors(ctx context.Context, resolved []store.ResolvedActor, ttl time.Duration) error
}

// Recorder keeps the actors whose resume found no worker with room, and the
// actors that resumed, and writes them to the store in the background.
type Recorder struct {
	store         waitingWriter
	ttl           time.Duration
	flushInterval time.Duration
	maxPending    int

	mu        sync.Mutex
	pending   map[string]store.WaitingActor
	resolving map[string]int64
	dropped   int
}

type recorderOption func(*Recorder)

// NewRecorder returns a Recorder that writes to w. Each row expires ttl
// after the last resume of its actor that found no room.
func NewRecorder(w waitingWriter, ttl time.Duration, opts ...recorderOption) *Recorder {
	r := &Recorder{
		store:         w,
		ttl:           ttl,
		flushInterval: flushInterval,
		maxPending:    maxPending,
		pending:       map[string]store.WaitingActor{},
		resolving:     map[string]int64{},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Record adds the actor, or replaces its record of the same or an older
// version. It does not block on the store.
func (r *Recorder) Record(a store.WaitingActor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old, ok := r.pending[a.ActorUID]
	if !ok && len(r.pending) >= r.maxPending {
		r.dropped++
		return
	}
	if ok && old.ActorVersion > a.ActorVersion {
		return
	}
	r.pending[a.ActorUID] = a
}

// Resolve marks the actor as no longer waiting at version, so that the store
// stops counting its older record. It does not block on the store.
func (r *Recorder) Resolve(actorUID string, version int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a, ok := r.pending[actorUID]; ok && a.ActorVersion < version {
		delete(r.pending, actorUID)
	}
	old, ok := r.resolving[actorUID]
	if !ok && len(r.resolving) >= maxResolving {
		return
	}
	r.resolving[actorUID] = max(old, version)
}

// Run writes the recorded actors every flushInterval until ctx ends.
func (r *Recorder) Run(ctx context.Context) {
	wait.UntilWithContext(ctx, r.flush, r.flushInterval)
}

// flush writes the recorded and the resolved actors. On a store error it drops
// the batch. The next retries of the actors record them again.
func (r *Recorder) flush(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, flushTimeout)
	defer cancel()
	r.mu.Lock()
	pending, resolving, dropped := r.pending, r.resolving, r.dropped
	r.pending, r.resolving, r.dropped = map[string]store.WaitingActor{}, map[string]int64{}, 0
	r.mu.Unlock()

	if dropped > 0 {
		slog.WarnContext(ctx, "Dropped waiting actors over the cap", slog.Int("dropped", dropped), slog.Int("cap", r.maxPending))
	}
	if len(pending) > 0 {
		batch := make([]store.WaitingActor, 0, len(pending))
		for _, a := range pending {
			batch = append(batch, a)
		}
		if err := r.store.UpsertWaitingActors(ctx, batch, r.ttl); err != nil {
			slog.WarnContext(ctx, "Failed to write waiting actors", slog.Int("count", len(batch)), slog.Any("error", err))
		}
	}

	if len(resolving) > 0 {
		resolved := make([]store.ResolvedActor, 0, len(resolving))
		for uid, version := range resolving {
			resolved = append(resolved, store.ResolvedActor{ActorUID: uid, ActorVersion: version})
		}
		if err := r.store.ResolveWaitingActors(ctx, resolved, r.ttl); err != nil {
			slog.WarnContext(ctx, "Failed to resolve waiting actors", slog.Int("count", len(resolved)), slog.Any("error", err))
		}
	}
}
