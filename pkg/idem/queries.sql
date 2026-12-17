-- The primary key decides whether the key is new. One row inserted: it is.
-- None: the key is taken, which is an answer and not an SQL error. A row of
-- the same key that another transaction has not committed yet is waited
-- for, within the lock_timeout the package sets before: when that
-- transaction commits, nothing is inserted here; when it rolls back, this
-- insert goes through.
--
-- The conflict names its columns, so the statement fails on a table that
-- has lost its primary key instead of taking every key as new.
-- name: InsertKey :execrows
INSERT INTO idempotency_keys (scope, key, request_hash, expires_at)
VALUES (sqlc.arg(scope), sqlc.arg(key), sqlc.arg(request_hash), now() + sqlc.arg(ttl)::interval)
ON CONFLICT (scope, key) DO NOTHING;

-- name: FindKey :one
SELECT request_hash, response
FROM idempotency_keys
WHERE scope = sqlc.arg(scope) AND key = sqlc.arg(key);

-- Only a key without an answer gets one: an answer is written once.
-- name: CompleteKey :execrows
UPDATE idempotency_keys
SET response = sqlc.arg(response), completed_at = now()
WHERE scope = sqlc.arg(scope) AND key = sqlc.arg(key) AND completed_at IS NULL;

-- One batch of the keys past their time, the oldest first.
-- name: DeleteExpired :execrows
DELETE FROM idempotency_keys
WHERE (scope, key) IN (
  SELECT scope, key
  FROM idempotency_keys
  WHERE expires_at < now()
  ORDER BY expires_at
  LIMIT sqlc.arg(batch)
);
