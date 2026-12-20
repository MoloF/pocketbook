-- +goose Up

-- The last check of the ledger: one row, which every replica of the service
-- reads and writes. A replica checks the ledger when the last check began
-- nine tenths of an interval ago or more, and claims the check by moving
-- started_at in the same statement; a replica that finds the check not due
-- publishes what the last one found. So the replicas check the ledger in
-- turn, once an interval in all: a check reads the whole ledger, and every
-- replica checking it on its own multiplied that by their number. A replica
-- that stops in the middle of a check holds nothing: the next one is due
-- nine tenths of an interval after the claim.
CREATE TABLE wallet.reconciliation (
  -- The key can only be true: the table holds one row at most.
  one        boolean PRIMARY KEY DEFAULT true CHECK (one),
  started_at timestamptz NOT NULL,
  -- checked_at is null until a check has run to its end.
  checked_at timestamptz,
  operations bigint NOT NULL DEFAULT 0 CHECK (operations >= 0),
  balances   bigint NOT NULL DEFAULT 0 CHECK (balances >= 0),
  currencies bigint NOT NULL DEFAULT 0 CHECK (currencies >= 0)
);

INSERT INTO wallet.reconciliation (started_at) VALUES ('-infinity');

-- +goose Down
DROP TABLE wallet.reconciliation;
