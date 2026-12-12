-- +goose Up

-- The tables of settlement-service: the schema settlement (MEC-SERVICES).
-- The stand creates the schema, owned by the role of the service; the
-- tables are named with it. The tables of the shared packages, the inbox and
-- the outbox, land in the same schema by the search path of the role.
--
-- What must not be in a table is kept out by the table itself: a primary
-- key or a CHECK refuses the wrong row, whoever inserts it. Outcomes are
-- text, and their list lives in the code (win, lose, void).

-- A version of the result of a market, and the job of settling the bets of
-- the market by it. The primary key lets in one row a version: a delivery
-- of the same version again finds its row and carries on with its job.
--
-- The job goes through the bets a page at a time, in the order of
-- (selection_id, bet_id), and keeps the last bet of the last page here, in
-- the transaction of that page: a job cut off between two pages carries on
-- after the last one that committed. done_at is set when a page comes back
-- short.
CREATE TABLE settlement.results (
  market_id          uuid NOT NULL CHECK (market_id <> '00000000-0000-0000-0000-000000000000'),
  version            bigint NOT NULL CHECK (version >= 1),
  event_id           uuid NOT NULL CHECK (event_id <> '00000000-0000-0000-0000-000000000000'),
  received_at        timestamptz NOT NULL DEFAULT now(),
  after_selection_id uuid,
  after_bet_id       uuid,
  done_at            timestamptz,
  PRIMARY KEY (market_id, version),
  CONSTRAINT results_cursor_whole CHECK ((after_selection_id IS NULL) = (after_bet_id IS NULL)),
  CONSTRAINT results_done_after_received CHECK (done_at >= received_at)
);

-- A selection, and the latest version of the result that names it: where a
-- bet meets its result (DEC-100136). A result writes the rows of its
-- selections, and only over an older version. An accepted bet makes the row
-- of its selection when there is none yet, without a result, and reads it
-- FOR SHARE: a result that comes at the same moment waits for the bet to
-- commit, and its job then finds the bet; a bet that comes after the result
-- finds the result on the row and is settled at once.
CREATE TABLE settlement.selections (
  selection_id   uuid PRIMARY KEY CHECK (selection_id <> '00000000-0000-0000-0000-000000000000'),
  market_id      uuid,
  result_version bigint CHECK (result_version >= 1),
  outcome        text CHECK (outcome <> ''),
  CONSTRAINT selections_result_whole CHECK (
    (market_id IS NULL) = (result_version IS NULL) AND (result_version IS NULL) = (outcome IS NULL)
  )
);

-- The selections of a market with their result: what a job joins its bets
-- through.
CREATE INDEX selections_market_idx ON settlement.selections (market_id, selection_id);

-- The accepted bets, as BetAccepted of bet.events told them, and the void of
-- a bet as BetVoided told it. A voided bet is not settled again.
CREATE TABLE settlement.bets (
  bet_id       uuid PRIMARY KEY CHECK (bet_id <> '00000000-0000-0000-0000-000000000000'),
  brand_id     uuid NOT NULL CHECK (brand_id <> '00000000-0000-0000-0000-000000000000'),
  player_id    uuid NOT NULL CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  selection_id uuid NOT NULL CHECK (selection_id <> '00000000-0000-0000-0000-000000000000'),
  currency     varchar(8) NOT NULL CHECK (currency <> ''),
  stake        numeric(36,18) NOT NULL CHECK (stake > 0),
  odds         numeric(36,18) NOT NULL CHECK (odds > 1),
  accepted_at  timestamptz NOT NULL,
  voided_at    timestamptz
);

-- The bets of a selection in the order a job pages through them.
CREATE INDEX bets_selection_idx ON settlement.bets (selection_id, bet_id);

-- A bet settled by a version of a result: what its BetSettled said. The
-- primary key lets a bet be settled once by a version, whoever comes first,
-- the job of the result or the handler of a late bet; BetSettled is written
-- only by the one whose row went in.
CREATE TABLE settlement.settlements (
  bet_id         uuid NOT NULL REFERENCES settlement.bets (bet_id),
  result_version bigint NOT NULL CHECK (result_version >= 1),
  outcome        text NOT NULL CHECK (outcome <> ''),
  payout         numeric(36,18) NOT NULL CHECK (payout >= 0),
  settled_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (bet_id, result_version)
);
