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

package atepg

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

// waitingRecord is the record of actor uid at version.
func waitingRecord(uid string, version int64, class string) store.WaitingActor {
	return store.WaitingActor{
		ActorUID:     uid,
		ActorVersion: version,
		Actor:        waitingProto(class),
	}
}

// seedWaiting inserts the row of actor uid with raw proto bytes.
func seedWaiting(t *testing.T, p *Persistence, uid string, proto []byte, expiresIn time.Duration) {
	t.Helper()
	if _, err := p.pool.Exec(context.Background(), `
		INSERT INTO actors_waiting (actor_uid, actor_version, proto, expires_at)
		VALUES ($1, 1, $2, clock_timestamp() + make_interval(secs => $3))`,
		uid, proto, expiresIn.Seconds()); err != nil {
		t.Fatalf("seeding waiting actor %q: %v", uid, err)
	}
}

func waitingProto(class string) *autoscalerpb.WaitingActor {
	return &autoscalerpb.WaitingActor{
		SandboxClass: class,
		Limits:       &ateapi.Resources{CpuMillicores: 1000},
	}
}

// waitingExpiry returns the expires_at of uid as seconds from now.
func waitingExpiry(t *testing.T, p *Persistence, uid string) float64 {
	t.Helper()
	var secs float64
	if err := p.pool.QueryRow(context.Background(), `
		SELECT EXTRACT(EPOCH FROM expires_at - clock_timestamp())::float8
		FROM actors_waiting WHERE actor_uid = $1`, uid).Scan(&secs); err != nil {
		t.Fatalf("reading expires_at of %q: %v", uid, err)
	}
	return secs
}

func countWaiting(t *testing.T, p *Persistence) int {
	t.Helper()
	var n int
	if err := p.pool.QueryRow(context.Background(), `SELECT count(*) FROM actors_waiting`).Scan(&n); err != nil {
		t.Fatalf("counting waiting actors: %v", err)
	}
	return n
}

func listWaiting(t *testing.T, p *Persistence) []store.WaitingActorGroup {
	t.Helper()
	got, err := p.ListWaitingActorGroups(context.Background())
	if err != nil {
		t.Fatalf("ListWaitingActorGroups: %v", err)
	}
	return got
}

func TestUpsertWaitingActors_InsertsAndUpdates(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := context.Background()
	const uid = "a"

	if err := p.UpsertWaitingActors(ctx, []store.WaitingActor{waitingRecord(uid, 1, "gvisor")}, time.Minute); err != nil {
		t.Fatalf("first UpsertWaitingActors: %v", err)
	}
	first := waitingExpiry(t, p, uid)
	if err := p.UpsertWaitingActors(ctx, []store.WaitingActor{waitingRecord(uid, 1, "microvm")}, time.Hour); err != nil {
		t.Fatalf("second UpsertWaitingActors: %v", err)
	}
	if second := waitingExpiry(t, p, uid); second <= first {
		t.Errorf("expires_at after the second upsert is %.0fs from now, want later than %.0fs", second, first)
	}

	want := []store.WaitingActorGroup{{Actor: waitingProto("microvm"), Count: 1}}
	if diff := cmp.Diff(want, listWaiting(t, p), protocmp.Transform()); diff != "" {
		t.Errorf("ListWaitingActorGroups() mismatch (-want +got):\n%s", diff)
	}
}

func TestUpsertWaitingActors_Empty(t *testing.T) {
	p := setupPostgresPersistence(t)
	if err := p.UpsertWaitingActors(context.Background(), nil, time.Minute); err != nil {
		t.Fatalf("UpsertWaitingActors(nil): %v", err)
	}
}

// TestUpsertWaitingActors_KeepsNewerVersion writes the record of a resume
// after the record of a later resume, as two replicas can.
func TestUpsertWaitingActors_KeepsNewerVersion(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := context.Background()
	newer := waitingRecord("a", 2, "microvm")
	older := waitingRecord("a", 1, "gvisor")
	for _, rec := range []store.WaitingActor{newer, older} {
		if err := p.UpsertWaitingActors(ctx, []store.WaitingActor{rec}, time.Hour); err != nil {
			t.Fatalf("UpsertWaitingActors: %v", err)
		}
	}

	want := []store.WaitingActorGroup{{Actor: waitingProto("microvm"), Count: 1}}
	if diff := cmp.Diff(want, listWaiting(t, p), protocmp.Transform()); diff != "" {
		t.Errorf("ListWaitingActorGroups() mismatch (-want +got):\n%s", diff)
	}
}

// TestListWaitingActorGroups_GroupsEqualConstraints writes actors whose label
// maps have many keys, so that a map order that varies between marshals would
// split a group.
func TestListWaitingActorGroups_GroupsEqualConstraints(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := context.Background()

	labeled := func(class string) *autoscalerpb.WaitingActor {
		w := waitingProto(class)
		w.ActorMatchLabels = map[string]string{}
		for i := range 20 {
			w.ActorMatchLabels[fmt.Sprintf("key-%02d", i)] = "value"
		}
		return w
	}
	var records []store.WaitingActor
	for i := range 11 {
		class := "gvisor"
		if i == 10 {
			class = "microvm"
		}
		rec := waitingRecord(fmt.Sprintf("actor-%d", i), 1, class)
		rec.Actor = labeled(class)
		records = append(records, rec)
	}
	if err := p.UpsertWaitingActors(ctx, records, time.Hour); err != nil {
		t.Fatalf("UpsertWaitingActors: %v", err)
	}

	want := []store.WaitingActorGroup{
		{Actor: labeled("gvisor"), Count: 10},
		{Actor: labeled("microvm"), Count: 1},
	}
	sortGroups := cmpopts.SortSlices(func(a, b store.WaitingActorGroup) bool {
		return a.Actor.GetSandboxClass() < b.Actor.GetSandboxClass()
	})
	if diff := cmp.Diff(want, listWaiting(t, p), protocmp.Transform(), sortGroups); diff != "" {
		t.Errorf("ListWaitingActorGroups() mismatch (-want +got):\n%s", diff)
	}
}

func TestWaitingActorsStaleRows(t *testing.T) {
	liveBytes, err := proto.Marshal(waitingProto("gvisor"))
	if err != nil {
		t.Fatalf("marshaling: %v", err)
	}
	// A field from a newer binary.
	unknownBytes := protowire.AppendTag(slices.Clone(liveBytes), 99, protowire.BytesType)
	unknownBytes = protowire.AppendString(unknownBytes, "new")

	tests := []struct {
		name string
		// expiresIn is the expires_at of the row, from now.
		expiresIn time.Duration
		// proto is nil for a resolved row.
		proto []byte
		// assigned gives the actor a worker.
		assigned    bool
		wantListed  bool
		wantDeleted bool
	}{
		{
			name:       "live row is listed and kept",
			expiresIn:  time.Hour,
			proto:      liveBytes,
			wantListed: true,
		},
		{
			name:        "expired row is deleted",
			expiresIn:   -time.Minute,
			proto:       liveBytes,
			wantDeleted: true,
		},
		{
			name:      "resolved row is not listed",
			expiresIn: time.Hour,
		},
		{
			name:        "expired resolved row is deleted",
			expiresIn:   -time.Minute,
			wantDeleted: true,
		},
		{
			name:      "row of an assigned actor is not listed",
			expiresIn: time.Hour,
			proto:     liveBytes,
			assigned:  true,
		},
		{
			name:       "unknown field is ignored",
			expiresIn:  time.Hour,
			proto:      unknownBytes,
			wantListed: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := setupPostgresPersistence(t)
			ctx := context.Background()
			seedWaiting(t, p, "a", tc.proto, tc.expiresIn)
			if tc.assigned {
				if _, err := p.pool.Exec(ctx, `
					WITH w AS (INSERT INTO workers (name, uid, version, proto) VALUES ('w1', 'w1-uid', 1, ''))
					INSERT INTO worker_assignments (actor_uid, worker_name, proto) VALUES ('a', 'w1', '')`); err != nil {
					t.Fatalf("seeding assignment: %v", err)
				}
			}

			var want []store.WaitingActorGroup
			if tc.wantListed {
				want = []store.WaitingActorGroup{{Actor: waitingProto("gvisor"), Count: 1}}
			}
			if diff := cmp.Diff(want, listWaiting(t, p), protocmp.Transform()); diff != "" {
				t.Errorf("ListWaitingActorGroups() mismatch (-want +got):\n%s", diff)
			}

			deleted, err := p.cleanupExpiredWaitingActors(ctx)
			if err != nil {
				t.Fatalf("cleanupExpiredWaitingActors: %v", err)
			}
			var wantDeleted int64
			if tc.wantDeleted {
				wantDeleted = 1
			}
			if deleted != wantDeleted {
				t.Errorf("cleanupExpiredWaitingActors() = %d, want %d", deleted, wantDeleted)
			}
			if n := countWaiting(t, p); n != 1-int(wantDeleted) {
				t.Errorf("rows after cleanupExpiredWaitingActors = %d, want %d", n, 1-wantDeleted)
			}
		})
	}
}

// TestResolveWaitingActors writes the records of actor "a" before and after a
// resolve, as replicas can in either order.
func TestResolveWaitingActors(t *testing.T) {
	tests := []struct {
		name string
		// before and after are upserted before and after the resolve.
		before     []store.WaitingActor
		resolved   []store.ResolvedActor
		after      []store.WaitingActor
		wantListed bool
	}{
		{
			name:     "resolve at a newer version hides the row",
			before:   []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
			resolved: []store.ResolvedActor{{ActorUID: "a", ActorVersion: 3}},
		},
		{
			name:       "resolve at the same version keeps the row",
			before:     []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
			resolved:   []store.ResolvedActor{{ActorUID: "a", ActorVersion: 2}},
			wantListed: true,
		},
		{
			name:       "resolve at an older version keeps the row",
			before:     []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
			resolved:   []store.ResolvedActor{{ActorUID: "a", ActorVersion: 1}},
			wantListed: true,
		},
		{
			name:       "resolve of another actor keeps the row",
			before:     []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
			resolved:   []store.ResolvedActor{{ActorUID: "b", ActorVersion: 3}},
			wantListed: true,
		},
		{
			name:       "empty batch keeps the row",
			before:     []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
			wantListed: true,
		},
		{
			name:     "late write of an older version stays hidden",
			resolved: []store.ResolvedActor{{ActorUID: "a", ActorVersion: 3}},
			after:    []store.WaitingActor{waitingRecord("a", 2, "gvisor")},
		},
		{
			name:       "write at the resolved version is listed",
			resolved:   []store.ResolvedActor{{ActorUID: "a", ActorVersion: 3}},
			after:      []store.WaitingActor{waitingRecord("a", 3, "gvisor")},
			wantListed: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := setupPostgresPersistence(t)
			ctx := context.Background()
			if err := p.UpsertWaitingActors(ctx, tc.before, time.Hour); err != nil {
				t.Fatalf("UpsertWaitingActors before: %v", err)
			}
			if err := p.ResolveWaitingActors(ctx, tc.resolved, time.Hour); err != nil {
				t.Fatalf("ResolveWaitingActors: %v", err)
			}
			if err := p.UpsertWaitingActors(ctx, tc.after, time.Hour); err != nil {
				t.Fatalf("UpsertWaitingActors after: %v", err)
			}
			var want []store.WaitingActorGroup
			if tc.wantListed {
				want = []store.WaitingActorGroup{{Actor: waitingProto("gvisor"), Count: 1}}
			}
			if diff := cmp.Diff(want, listWaiting(t, p), protocmp.Transform()); diff != "" {
				t.Errorf("ListWaitingActorGroups() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestCleanupExpiredWaitingActors_DrainsAcrossBatches seeds more expired
// rows than one batch holds, and one live row. A single pass deletes every
// expired row and keeps the live one.
func TestCleanupExpiredWaitingActors_DrainsAcrossBatches(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := context.Background()
	const seeded = waitingCleanupBatch*2 + 7
	if _, err := p.pool.Exec(ctx, `
		INSERT INTO actors_waiting (actor_uid, actor_version, proto, expires_at)
		SELECT 'actor-' || i, 1, '', clock_timestamp() - interval '1 minute'
		FROM generate_series(1, $1) AS i`, seeded); err != nil {
		t.Fatalf("seeding expired rows: %v", err)
	}
	seedWaiting(t, p, "live", []byte{}, time.Hour)

	deleted, err := p.cleanupExpiredWaitingActors(ctx)
	if err != nil {
		t.Fatalf("cleanupExpiredWaitingActors: %v", err)
	}
	if deleted != seeded {
		t.Errorf("deleted = %d, want %d", deleted, seeded)
	}
	if n := countWaiting(t, p); n != 1 {
		t.Errorf("rows left after a full pass = %d, want 1", n)
	}
}

// TestUpsertWaitingActors_ConcurrentSameUIDs runs two replicas that write the
// same rows in opposite orders while a third deletes expired rows and
// resolves rows. None of them may deadlock.
func TestUpsertWaitingActors_ConcurrentSameUIDs(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := context.Background()

	var actors []store.WaitingActor
	for i := range 100 {
		name := fmt.Sprintf("actor-%03d", i)
		actors = append(actors, waitingRecord(name, 1, "gvisor"))
	}
	reversed := slices.Clone(actors)
	slices.Reverse(reversed)
	var resolved []store.ResolvedActor
	for _, a := range reversed {
		resolved = append(resolved, store.ResolvedActor{ActorUID: a.ActorUID, ActorVersion: 2})
	}

	// Half of the rows expire at once, so the cleanup deletes rows the
	// upserts write.
	if _, err := p.pool.Exec(ctx, `
		INSERT INTO actors_waiting (actor_uid, actor_version, proto, expires_at)
		SELECT 'actor-' || lpad(i::text, 3, '0'), 1, '', clock_timestamp() - interval '1 minute'
		FROM generate_series(0, 99, 2) AS i`); err != nil {
		t.Fatalf("seeding expired rows: %v", err)
	}

	const rounds = 20
	var (
		mu   sync.Mutex
		errs []string
	)
	record := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, err.Error())
	}
	var writers sync.WaitGroup
	upsert := func(batch []store.WaitingActor, ttl time.Duration) {
		defer writers.Done()
		for range rounds {
			if err := p.UpsertWaitingActors(ctx, batch, ttl); err != nil {
				record(err)
			}
		}
	}
	writers.Add(2)
	go upsert(actors, time.Minute)
	// A TTL of zero makes every row this writer touches expire at once.
	go upsert(reversed, 0)

	done := make(chan struct{})
	cleaned := make(chan struct{})
	go func() {
		defer close(cleaned)
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := p.cleanupExpiredWaitingActors(ctx); err != nil {
				record(err)
			}
			if err := p.ResolveWaitingActors(ctx, resolved, time.Minute); err != nil {
				record(err)
			}
		}
	}()
	writers.Wait()
	close(done)
	<-cleaned

	if len(errs) > 0 {
		t.Fatalf("concurrent calls failed:\n%s", strings.Join(errs, "\n"))
	}
}
