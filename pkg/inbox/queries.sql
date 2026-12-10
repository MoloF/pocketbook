-- The primary key decides whether the event is new to the consumer. One row
-- inserted: it is. None: the event is recorded already, which is an answer
-- and not an SQL error. A row of the same event that another transaction
-- has not committed yet is waited for: when that transaction commits,
-- nothing is inserted here; when it rolls back, this insert goes through.
--
-- The conflict names its columns, so the statement fails on a table that
-- has lost its primary key instead of recording every event as new.
-- name: InsertEvent :execrows
INSERT INTO inbox (consumer, event_id)
VALUES ($1, $2)
ON CONFLICT (consumer, event_id) DO NOTHING;

-- The schema the statement above finds its table in: the first schema of the
-- search path of the role. Empty when the search path names no schema that
-- exists.
-- name: CurrentSchema :one
SELECT coalesce(current_schema(), '')::text AS schema;

-- Which of the named tables and indexes exist in that schema.
-- name: FindRelations :many
SELECT c.relname::text AS name
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema()
  AND c.relname = ANY(sqlc.arg(names)::text[]);
