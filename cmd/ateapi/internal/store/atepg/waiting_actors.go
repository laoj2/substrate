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
	"time"

	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	"google.golang.org/protobuf/proto"
)

func (p *Persistence) UpsertWaitingActors(ctx context.Context, actors []store.WaitingActor, ttl time.Duration) error {
	if len(actors) == 0 {
		return nil
	}
	uids := make([]string, len(actors))
	versions := make([]int64, len(actors))
	protos := make([][]byte, len(actors))
	for i, a := range actors {
		// ListWaitingActorGroups groups rows by their bytes, so equal
		// constraints must marshal to equal bytes.
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(a.Actor)
		if err != nil {
			return fmt.Errorf("marshaling waiting actor %s: %w", a.ActorUID, err)
		}
		uids[i], versions[i], protos[i] = a.ActorUID, a.ActorVersion, b
	}
	// ORDER BY locks the rows in one order, so two replicas that write the
	// same UIDs do not deadlock. The WHERE keeps a row of a newer version, so
	// a late write of an older resume does not hide a newer one.
	_, err := p.pool.Exec(ctx, `
		INSERT INTO actors_waiting (actor_uid, actor_version, proto, expires_at)
		SELECT u.actor_uid, u.actor_version, u.proto, clock_timestamp() + make_interval(secs => $4)
		FROM unnest($1::text[], $2::bigint[], $3::bytea[]) AS u(actor_uid, actor_version, proto)
		ORDER BY u.actor_uid
		ON CONFLICT (actor_uid) DO UPDATE
		SET actor_version = EXCLUDED.actor_version,
		    proto = EXCLUDED.proto,
		    expires_at = EXCLUDED.expires_at
		WHERE actors_waiting.actor_version <= EXCLUDED.actor_version`, uids, versions, protos, ttl.Seconds())
	if err != nil {
		return fmt.Errorf("upserting waiting actors: %w", err)
	}
	return nil
}

func (p *Persistence) ResolveWaitingActors(ctx context.Context, resolved []store.ResolvedActor, ttl time.Duration) error {
	if len(resolved) == 0 {
		return nil
	}
	uids := make([]string, len(resolved))
	versions := make([]int64, len(resolved))
	for i, r := range resolved {
		uids[i], versions[i] = r.ActorUID, r.ActorVersion
	}
	// ORDER BY locks the rows in UID order, as UpsertWaitingActors does, so
	// the two do not deadlock. The WHERE keeps a row that a resume wrote at
	// the resolved version or later, because that resume read the actor
	// after the write that resolved it.
	_, err := p.pool.Exec(ctx, `
		INSERT INTO actors_waiting (actor_uid, actor_version, proto, expires_at)
		SELECT r.actor_uid, r.actor_version, NULL, clock_timestamp() + make_interval(secs => $3)
		FROM unnest($1::text[], $2::bigint[]) AS r(actor_uid, actor_version)
		ORDER BY r.actor_uid
		ON CONFLICT (actor_uid) DO UPDATE
		SET actor_version = EXCLUDED.actor_version,
		    proto = NULL,
		    expires_at = EXCLUDED.expires_at
		WHERE actors_waiting.actor_version < EXCLUDED.actor_version`, uids, versions, ttl.Seconds())
	if err != nil {
		return fmt.Errorf("resolving waiting actors: %w", err)
	}
	return nil
}

func (p *Persistence) ListWaitingActorGroups(ctx context.Context) ([]store.WaitingActorGroup, error) {
	// The assignment check covers an actor that resumed before the resolve
	// of its row. ORDER BY gives each ateapi replica the same order, so they
	// propose the same sizes.
	rows, err := p.pool.Query(ctx, `
		SELECT w.proto, count(*)
		FROM actors_waiting w
		WHERE w.proto IS NOT NULL
		  AND w.expires_at > clock_timestamp()
		  AND NOT EXISTS (SELECT 1 FROM worker_assignments a WHERE a.actor_uid = w.actor_uid)
		GROUP BY w.proto
		ORDER BY w.proto`)
	if err != nil {
		return nil, fmt.Errorf("listing waiting actors: %w", err)
	}
	defer rows.Close()
	var out []store.WaitingActorGroup
	for rows.Next() {
		var (
			b     []byte
			count int
		)
		if err := rows.Scan(&b, &count); err != nil {
			return nil, fmt.Errorf("scanning waiting actors: %w", err)
		}
		// A newer binary can write fields this one does not know.
		a := &autoscalerpb.WaitingActor{}
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(b, a); err != nil {
			return nil, fmt.Errorf("unmarshaling waiting actor: %w", err)
		}
		out = append(out, store.WaitingActorGroup{Actor: a, Count: count})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing waiting actors: %w", err)
	}
	return out, nil
}

// waitingCleanupBatch bounds one DELETE of a cleanup pass.
const waitingCleanupBatch = 1000

// cleanupExpiredWaitingActorsQuery deletes one batch of expired rows. SKIP
// LOCKED takes rows that no upsert or resolve holds, so it never waits on
// them, and two replicas delete disjoint rows. = ANY(ARRAY(...)) runs the
// outer DELETE as a Tid Scan, as in cleanupExpiredLeasesQuery. The table has
// no index on expires_at, because each upsert writes it.
const cleanupExpiredWaitingActorsQuery = `
	DELETE FROM actors_waiting
	WHERE ctid = ANY(ARRAY(
		SELECT ctid FROM actors_waiting
		WHERE expires_at <= statement_timestamp()
		LIMIT $1
		FOR UPDATE SKIP LOCKED))`

// cleanupExpiredWaitingActors deletes expired waiting rows and returns how
// many it removed. ListWaitingActorGroups skips expired rows, so this only
// keeps the table small. It runs from the maintenance loop, and keeps going
// while batches come back full.
func (p *Persistence) cleanupExpiredWaitingActors(ctx context.Context) (int64, error) {
	var deleted int64
	for {
		tag, err := p.watchPool.Exec(ctx, cleanupExpiredWaitingActorsQuery, waitingCleanupBatch)
		if err != nil {
			return deleted, fmt.Errorf("deleting expired waiting actors: %w", err)
		}
		deleted += tag.RowsAffected()
		if tag.RowsAffected() < waitingCleanupBatch {
			return deleted, nil
		}
	}
}
