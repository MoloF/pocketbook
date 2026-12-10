-- An event with an id that is already in the table is an SQL error: the
-- caller gave two events one id.
-- name: InsertEvent :exec
INSERT INTO outbox_events (id, event_type, topic, partition_key, headers, payload)
VALUES ($1, $2, $3, $4, $5, $6);

-- Takes the lease or extends it, in one statement. The primary key allows
-- one row per name, so the insert meets the row of the present holder, and
-- the update goes through only when that holder is the caller or its lease
-- has run out. One row changed: the caller holds the lease. None: another
-- relay does.
--
-- Both times are the clock of the database, the same for every relay: the
-- clocks of two machines never meet here.
-- name: TakeLease :execrows
INSERT INTO outbox_relay_lease (name, holder, expires_at)
VALUES (sqlc.arg(name), sqlc.arg(holder), now() + sqlc.arg(ttl)::interval)
ON CONFLICT (name) DO UPDATE
SET holder = EXCLUDED.holder, expires_at = EXCLUDED.expires_at
WHERE outbox_relay_lease.holder = EXCLUDED.holder
   OR outbox_relay_lease.expires_at <= now();

-- Whether another relay holds a lease that has not run out, by the clock of
-- the database. A relay that waits for the lease asks this and writes
-- nothing: TakeLease, which writes, follows only when the answer is no.
-- name: LeaseHeldByAnother :one
SELECT EXISTS (
  SELECT 1
  FROM outbox_relay_lease
  WHERE name = sqlc.arg(name)
    AND holder <> sqlc.arg(holder)
    AND expires_at > now()
) AS held;

-- name: ReleaseLease :exec
DELETE FROM outbox_relay_lease
WHERE name = sqlc.arg(name) AND holder = sqlc.arg(holder);

-- The head of the queue. The condition is the status alone and the order is
-- seq: there is no "everything after the last one seen". Transactions do not
-- commit in the order they took their seq, and an event that commits late
-- would be behind such a mark and never sent.
-- name: ListPending :many
SELECT id, event_type, topic, partition_key, headers, payload
FROM outbox_events
WHERE status = 'pending'
ORDER BY seq
LIMIT sqlc.arg(batch);

-- Only a pending event becomes sent: one that another relay has marked
-- keeps its time, one that an operator has set to failed stays failed.
-- name: MarkSent :exec
UPDATE outbox_events
SET status = 'sent', published_at = now()
WHERE id = ANY(sqlc.arg(ids)::uuid[]) AND status = 'pending';

-- One batch of the sent events that are older than the retention, the
-- oldest first. An event that is not sent has no published_at and is never
-- among them.
-- name: DeleteSent :execrows
DELETE FROM outbox_events
WHERE id IN (
  SELECT id
  FROM outbox_events
  WHERE published_at IS NOT NULL
    AND published_at < now() - sqlc.arg(retention)::interval
    AND status = 'sent'
  ORDER BY published_at
  LIMIT sqlc.arg(batch)
);

-- How many events wait and how long the oldest of them has waited, by the
-- clock of the database; zero when none waits.
-- name: QueueState :one
SELECT count(*) AS pending,
       coalesce(extract(epoch FROM now() - min(created_at)), 0)::double precision AS oldest_age_seconds
FROM outbox_events
WHERE status = 'pending';

-- The schema the statements above find their tables in: the first schema of
-- the search path of the role. Empty when the search path names no schema
-- that exists.
-- name: CurrentSchema :one
SELECT coalesce(current_schema(), '')::text AS schema;

-- Which of the named tables and indexes exist in that schema.
-- name: FindRelations :many
SELECT c.relname::text AS name
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema()
  AND c.relname = ANY(sqlc.arg(names)::text[]);
