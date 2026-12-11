-- +goose Up

-- The bets: the schema bet of wallet-service (MEC-SERVICES). The stand
-- creates the schema, owned by the role of the service; the tables are
-- named with it, because the search path of the role is the schema wallet.
--
-- What must not be in a table is kept out by the table itself: a unique
-- index or a CHECK refuses the wrong row, whoever inserts it. Kinds and
-- statuses are text, and their list lives in the code.

-- A bet exists only once it is accepted: the row is inserted with its hold
-- and its events, in one transaction (MEC-BET-PLACEMENT). A refused bet is
-- no row here; its refusal is the answer stored under the idempotency key.
--
-- The status is a projection of the latches accepted_at, settled_at and
-- voided_at (MEC-BET-STATUS): the CHECK below lets in no status the latches
-- do not give, so a new status comes only with a new latch and a migration.
-- A latch is never earlier than the acceptance.
--
-- A key of the client gives one bet: the unique index decides, also for a
-- request whose key has run out and been deleted from the keys of the API.
--
-- An identifier is never the zero UUID, which is no brand, player or
-- selection, and a currency is never empty: the code refuses both before a
-- row is written, and the table refuses them whoever writes.
CREATE TABLE bet.bets (
  id              uuid PRIMARY KEY,
  brand_id        uuid NOT NULL CHECK (brand_id <> '00000000-0000-0000-0000-000000000000'),
  player_id       uuid NOT NULL CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  idempotency_key text NOT NULL CHECK (octet_length(idempotency_key) BETWEEN 1 AND 255),
  currency        varchar(8) NOT NULL CHECK (currency <> ''),
  stake           numeric(36,18) NOT NULL CHECK (stake > 0),
  status          text NOT NULL,
  accepted_at     timestamptz NOT NULL,
  settled_at      timestamptz,
  voided_at       timestamptz,
  CONSTRAINT bets_one_per_key UNIQUE (brand_id, player_id, idempotency_key),
  CONSTRAINT bets_settled_after_accepted CHECK (settled_at >= accepted_at),
  CONSTRAINT bets_voided_after_accepted CHECK (voided_at >= accepted_at),
  CONSTRAINT bets_status_of_latches CHECK (status = CASE
    WHEN voided_at IS NOT NULL THEN 'voided'
    WHEN settled_at IS NOT NULL THEN 'settled'
    ELSE 'accepted'
  END)
);

-- The bets of a player, the newest first, a page after a page: ListBets
-- reads them through this index. The second one serves a member of staff,
-- who lists the bets of a brand.
CREATE INDEX bets_player_newest_idx ON bet.bets (brand_id, player_id, accepted_at DESC, id DESC);
CREATE INDEX bets_brand_newest_idx ON bet.bets (brand_id, accepted_at DESC, id DESC);

-- The selections of a bet, with the odds and their version the bet was
-- accepted at. Only single bets are taken: the unique bet_id lets a bet
-- have one selection, and a stage that takes more drops it.
CREATE TABLE bet.bet_selections (
  bet_id       uuid NOT NULL REFERENCES bet.bets (id),
  selection_id uuid NOT NULL CHECK (selection_id <> '00000000-0000-0000-0000-000000000000'),
  odds         numeric(36,18) NOT NULL CHECK (odds > 1),
  odds_version bigint NOT NULL CHECK (odds_version >= 1),
  PRIMARY KEY (bet_id, selection_id),
  CONSTRAINT bet_selections_single UNIQUE (bet_id)
);

-- The copy of a player that player-service owns: the status, the active
-- currency and the daily limit of stakes, as player.events last told them
-- (MEC-PROJECTIONS). A state is applied only over an older version, so a
-- repeated or late event changes nothing. A deleted player stays as a
-- tombstone, deleted_at set, with the version of its deletion.
--
-- daily_stake is the limit of one day in every currency, the same number in
-- each; NULL is no limit (DEC-100077). currency is the active currency of
-- the player, NULL until an event names one, never empty.
CREATE TABLE bet.player_projection (
  player_id   uuid PRIMARY KEY CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  brand_id    uuid NOT NULL CHECK (brand_id <> '00000000-0000-0000-0000-000000000000'),
  status      text NOT NULL CHECK (status <> ''),
  currency    varchar(8) CHECK (currency <> ''),
  daily_stake numeric(36,18) CHECK (daily_stake >= 0),
  version     bigint NOT NULL CHECK (version >= 1),
  deleted_at  timestamptz,
  applied_at  timestamptz NOT NULL DEFAULT now()
);

-- What a player has staked on a day, in a currency. A bet locks the row of
-- its day before it holds the money, and the lock is what keeps two bets of
-- the player from passing the daily limit together. The primary key lets in
-- one row per day; the CHECK, no sum below zero. The day is the day in UTC
-- of the database clock.
CREATE TABLE bet.player_daily_stakes (
  brand_id  uuid NOT NULL CHECK (brand_id <> '00000000-0000-0000-0000-000000000000'),
  player_id uuid NOT NULL CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  currency  varchar(8) NOT NULL CHECK (currency <> ''),
  day       date NOT NULL,
  staked    numeric(36,18) NOT NULL DEFAULT 0 CHECK (staked >= 0),
  PRIMARY KEY (brand_id, player_id, currency, day)
);
