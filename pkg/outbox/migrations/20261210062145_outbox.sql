-- +goose Up

-- The tables of package outbox. No name here carries a schema: the
-- migration runs under the role of a service, and the stand has set the
-- schema of that role (deploy/compose/postgres/init.sh), so the tables land
-- in the schema of the service that uses the package.

-- An event on its way to Kafka, written by the transaction that made the
-- change the event tells of.
--
-- id is the event_id of the envelope: the same value in this row, in the
-- Kafka message and in the inbox of a consumer.
--
-- seq is the place of the event in the queue. The database gives it out at
-- the insert, so it does not depend on a clock, and the relay sends the
-- events in its order.
--
-- status is text and has no CHECK: the list of values lives in the code of
-- the package. pending: not sent yet. sent: Kafka has confirmed it. failed:
-- set by an operator by hand, to take an event that cannot be sent out of
-- the queue; the package itself never sets it.
CREATE TABLE outbox_events (
  id            uuid PRIMARY KEY,
  seq           bigint GENERATED ALWAYS AS IDENTITY,
  event_type    text NOT NULL,
  topic         text NOT NULL,
  partition_key text NOT NULL,
  headers       jsonb NOT NULL DEFAULT '{}',
  payload       bytea NOT NULL,
  status        text NOT NULL DEFAULT 'pending',
  published_at  timestamptz,
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- The head of the queue is read through this index and the old sent events
-- are found through the next one. Without them both would scan the whole
-- table, so the package checks at the start of a service that they exist.
CREATE INDEX outbox_pending_claim ON outbox_events (seq) WHERE status = 'pending';
CREATE INDEX outbox_cleanup ON outbox_events (published_at) WHERE published_at IS NOT NULL;

-- Who sends. The relay that holds the row is the one that sends; the primary
-- key lets one relay hold it at a time. A lease nobody extended runs out at
-- expires_at, by the clock of the database, and another relay takes it.
CREATE TABLE outbox_relay_lease (
  name       text PRIMARY KEY,
  holder     uuid NOT NULL,
  expires_at timestamptz NOT NULL
);
