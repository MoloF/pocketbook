-- +goose Up

-- The ledger: accounts, operations and the entries of an operation. The
-- schema is there already: the stand creates it before the first migration
-- runs.
--
-- Operations and entries are only added: a correction is a new operation.
-- Nothing in the database enforces that; the queries of the ledger do, and
-- a test of the ledger reads them to make sure.

CREATE TABLE wallet.accounts (
  id             bigserial PRIMARY KEY,
  brand_id       uuid NOT NULL,
  owner_id       uuid NOT NULL,        -- player_id; a fixed system UUID for house accounts
  kind           text NOT NULL,        -- cash, hold, debt, house_bets, house_deposits
  currency       varchar(8) NOT NULL,
  balance        numeric(36,18) NOT NULL DEFAULT 0,
  allow_negative boolean NOT NULL DEFAULT false,
  CHECK (allow_negative OR balance >= 0),
  UNIQUE (brand_id, owner_id, kind, currency)
);

CREATE TABLE wallet.ledger_tx (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  kind            text NOT NULL,
  bet_id          uuid,                -- set for bet-related operations
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE wallet.ledger_entries (
  id         bigserial PRIMARY KEY,
  tx_id      uuid NOT NULL REFERENCES wallet.ledger_tx(id),
  account_id bigint NOT NULL REFERENCES wallet.accounts(id),
  amount     numeric(36,18) NOT NULL   -- positive = credit, negative = debit
);

-- The entries of one operation and the entries of one account are read
-- without a scan of the whole table.
CREATE INDEX ledger_entries_tx_id_idx ON wallet.ledger_entries (tx_id);
CREATE INDEX ledger_entries_account_id_idx ON wallet.ledger_entries (account_id);

-- The operations of one bet are read by the bet: a resettlement sums what
-- was already paid for it.
CREATE INDEX ledger_tx_bet_id_idx ON wallet.ledger_tx (bet_id);

-- The money held for a bet leaves the hold once: a release returns it to the
-- player, or the first settlement of the bet, a loss or a win, gives it to
-- the house. A second such operation for the same bet cannot be inserted,
-- whatever its idempotency key: no release after a settlement, no settlement
-- after a release, no second first settlement.
CREATE UNIQUE INDEX ledger_tx_bet_closed_once_idx ON wallet.ledger_tx (bet_id)
  WHERE kind IN ('release', 'loss', 'win');
