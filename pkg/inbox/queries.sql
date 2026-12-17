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
