-- +goose Up

-- The table of package inbox. No name here carries a schema: the migration
-- runs under the role of a service, and the stand has set the schema of
-- that role (deploy/compose/postgres/init.sh), so the table lands in the
-- schema of the service that uses the package.

-- The events a consumer has processed. The handler of an event inserts its
-- row in the transaction that makes the changes of the event, so the row is
-- there exactly when the changes are.
--
-- The primary key is what keeps an event from being processed twice: the
-- same event_id cannot be inserted for the same consumer a second time.
-- event_id is the event_id of the envelope, the id the outbox of the sender
-- gave the event.
CREATE TABLE inbox (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
