-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

-- Actors whose last resume found no worker with room. Each ateapi replica
-- places them to calculate the size of each autoscaled WorkerPool. The key is
-- the actor UID, so a retry on a different ateapi replica updates the same row.
-- actor_version is the version of the actor that the failed resume read. A
-- write of an older version leaves a row of a newer version in place.
-- A NULL proto marks an actor that resumed, suspended, or was deleted at
-- actor_version. The row stays until it expires, so a late write of an older
-- resume from another replica does not count the actor again.
-- UNLOGGED: a crash empties the table, and the next retries write the rows again.
CREATE UNLOGGED TABLE actors_waiting (
    actor_uid      text PRIMARY KEY,
    actor_version  bigint NOT NULL,
    proto          bytea,
    expires_at     timestamptz NOT NULL
);
