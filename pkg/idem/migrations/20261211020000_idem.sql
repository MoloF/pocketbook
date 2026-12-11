-- +goose Up

-- The table of package idem. No name here carries a schema: the migration
-- runs under the role of a service, and the stand has set the schema of
-- that role (deploy/compose/postgres/init.sh), so the table lands in the
-- schema of the service that uses the package.

-- The idempotency keys of an API: one row per key a caller sent, with the
-- hash of the request it came with and, once the request is answered, the
-- answer. The row is inserted and answered in the transaction of the
-- request, so it is there exactly when what the request did is.
--
-- scope is whose key it is, such as a brand and a player: the same key of
-- two callers is two keys. The primary key lets a key in once per scope,
-- and that, not a look for the key, is what decides whether a request is
-- new.
--
-- A row has its answer and the moment of it together or neither, and the
-- answer comes no earlier than the key; a row without them is a request
-- whose transaction is still open.
CREATE TABLE idempotency_keys (
  scope        text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 128),
  key          text NOT NULL CHECK (octet_length(key) BETWEEN 1 AND 255),
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  response     bytea,
  completed_at timestamptz,
  created_at   timestamptz NOT NULL DEFAULT now(),
  expires_at   timestamptz NOT NULL,
  PRIMARY KEY (scope, key),
  CHECK ((response IS NULL) = (completed_at IS NULL)),
  CHECK (completed_at >= created_at),
  CHECK (expires_at > created_at)
);

-- The cleanup finds the keys past their time through this index, without a
-- scan of the whole table; the package checks at the start of a service
-- that it exists.
CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);
