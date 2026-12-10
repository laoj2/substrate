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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	"google.golang.org/protobuf/testing/protocmp"
)

// fakeWriter sends each upsert batch on batches, and keeps the resolve
// batches. It fails each upsert while err is set.
type fakeWriter struct {
	batches  chan []store.WaitingActor
	err      error
	resolves [][]store.ResolvedActor
}

const testTTL = 2 * time.Minute

func (f *fakeWriter) ResolveWaitingActors(_ context.Context, resolved []store.ResolvedActor, ttl time.Duration) error {
	if ttl != testTTL {
		return errors.New("unexpected ttl")
	}
	f.resolves = append(f.resolves, resolved)
	return nil
}

func (f *fakeWriter) UpsertWaitingActors(_ context.Context, actors []store.WaitingActor, ttl time.Duration) error {
	if ttl != testTTL {
		return errors.New("unexpected ttl")
	}
	slices.SortFunc(actors, func(a, b store.WaitingActor) int { return strings.Compare(a.ActorUID, b.ActorUID) })
	f.batches <- actors
	return f.err
}

// waitingCPU is the record of actor uid at version 1 that waits with milli
// CPU.
func waitingCPU(uid string, milli int64) store.WaitingActor {
	return waitingAt(uid, 1, milli)
}

func waitingAt(uid string, version, milli int64) store.WaitingActor {
	return store.WaitingActor{
		ActorUID:     uid,
		ActorVersion: version,
		Actor:        &autoscalerpb.WaitingActor{Limits: &ateapi.Resources{CpuMillicores: milli}},
	}
}

func TestRecorderFlush(t *testing.T) {
	tests := []struct {
		name       string
		maxPending int
		records    []store.WaitingActor
		want       []store.WaitingActor
	}{
		{
			name:       "latest record of an actor wins",
			maxPending: 10,
			records:    []store.WaitingActor{waitingCPU("a", 1000), waitingCPU("b", 1000), waitingCPU("a", 2000)},
			want:       []store.WaitingActor{waitingCPU("a", 2000), waitingCPU("b", 1000)},
		},
		{
			name:       "record of an older version does not replace a newer one",
			maxPending: 10,
			records:    []store.WaitingActor{waitingAt("a", 2, 2000), waitingAt("a", 1, 1000)},
			want:       []store.WaitingActor{waitingAt("a", 2, 2000)},
		},
		{
			name:       "records over the cap are dropped",
			maxPending: 2,
			records:    []store.WaitingActor{waitingCPU("a", 1000), waitingCPU("b", 1000), waitingCPU("c", 1000), waitingCPU("a", 3000)},
			want:       []store.WaitingActor{waitingCPU("a", 3000), waitingCPU("b", 1000)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := &fakeWriter{batches: make(chan []store.WaitingActor, 1)}
			r := NewRecorder(w, testTTL, func(r *Recorder) { r.maxPending = tc.maxPending })
			for _, rec := range tc.records {
				r.Record(rec)
			}
			r.flush(t.Context())
			if diff := cmp.Diff(tc.want, <-w.batches, protocmp.Transform()); diff != "" {
				t.Errorf("flushed batch mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRecorderDropsBatchOnStoreError(t *testing.T) {
	w := &fakeWriter{batches: make(chan []store.WaitingActor, 1), err: errors.New("store down")}
	r := NewRecorder(w, testTTL)
	r.Record(waitingCPU("a", 1000))
	r.flush(t.Context())
	<-w.batches

	w.err = nil
	r.Record(waitingCPU("b", 1000))
	r.flush(t.Context())
	want := []store.WaitingActor{waitingCPU("b", 1000)}
	if diff := cmp.Diff(want, <-w.batches, protocmp.Transform()); diff != "" {
		t.Errorf("batch after a store error mismatch (-want +got):\n%s", diff)
	}
}

func TestRecorderRun(t *testing.T) {
	w := &fakeWriter{batches: make(chan []store.WaitingActor)}
	r := NewRecorder(w, testTTL, func(r *Recorder) { r.flushInterval = time.Millisecond })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()

	r.Record(waitingCPU("a", 1000))
	want := []store.WaitingActor{waitingCPU("a", 1000)}
	if diff := cmp.Diff(want, <-w.batches, protocmp.Transform()); diff != "" {
		t.Errorf("flushed batch mismatch (-want +got):\n%s", diff)
	}
	cancel()
	<-done
}

func TestRecorderResolve(t *testing.T) {
	w := &fakeWriter{batches: make(chan []store.WaitingActor, 1)}
	r := NewRecorder(w, testTTL)

	// A resume at a newer version drops the record that is not written yet.
	r.Record(waitingAt("a", 1, 1000))
	r.Record(waitingAt("b", 5, 1000))
	r.Resolve("a", 2)
	r.Resolve("b", 4)
	r.flush(t.Context())
	if diff := cmp.Diff([]store.WaitingActor{waitingAt("b", 5, 1000)}, <-w.batches, protocmp.Transform()); diff != "" {
		t.Errorf("flushed batch mismatch (-want +got):\n%s", diff)
	}
	want := [][]store.ResolvedActor{{{ActorUID: "a", ActorVersion: 2}, {ActorUID: "b", ActorVersion: 4}}}
	sortResolved := cmpopts.SortSlices(func(a, b store.ResolvedActor) bool { return a.ActorUID < b.ActorUID })
	if diff := cmp.Diff(want, w.resolves, sortResolved); diff != "" {
		t.Errorf("resolves after the flush mismatch (-want +got):\n%s", diff)
	}

	// The next flush has nothing to resolve.
	r.flush(t.Context())
	if diff := cmp.Diff(want, w.resolves, sortResolved); diff != "" {
		t.Errorf("resolves after the second flush mismatch (-want +got):\n%s", diff)
	}
}
