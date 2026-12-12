-- The queries of the bets, schema bet. Every one names its schema: the
-- search path of the role is the schema wallet.

-- A bet accepted with the key: the key of the API is new, and still the
-- bet exists, because the key ran out and was deleted. The unique index of
-- the bets decides all the same, at the insert of the bet.
-- name: BetExistsForKey :one
SELECT EXISTS (
  SELECT 1
  FROM bet.bets
  WHERE brand_id = sqlc.arg(brand_id)
    AND player_id = sqlc.arg(player_id)
    AND idempotency_key = sqlc.arg(idempotency_key)
) AS found;

-- The player as the projection holds it, read without a lock: an event of
-- player-service that comes while the bet is placed is applied after it.
-- name: FindPlayer :one
SELECT brand_id,
       status,
       (daily_stake IS NOT NULL)::bool AS limited,
       coalesce(daily_stake, 0)::numeric AS daily_stake,
       (deleted_at IS NOT NULL)::bool AS deleted
FROM bet.player_projection
WHERE player_id = sqlc.arg(player_id);

-- The row of the day of the player in the currency, made when it is
-- missing. Two bets that make it at once: the second waits for the first
-- and inserts nothing.
-- name: OpenDay :exec
INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day)
VALUES (sqlc.arg(brand_id), sqlc.arg(player_id), sqlc.arg(currency), (now() AT TIME ZONE 'UTC')::date)
ON CONFLICT (brand_id, player_id, currency, day) DO NOTHING;

-- The first lock of a bet: the row of its day. The bets of the player in the
-- currency queue up here, before any of them holds money.
-- name: LockDay :one
SELECT staked
FROM bet.player_daily_stakes
WHERE brand_id = sqlc.arg(brand_id)
  AND player_id = sqlc.arg(player_id)
  AND currency = sqlc.arg(currency)
  AND day = (now() AT TIME ZONE 'UTC')::date
FOR NO KEY UPDATE;

-- The stake goes onto the day, and only within the limit: no row changed
-- means the limit would be passed, which the check under the lock has
-- refused already, so the caller rolls back.
-- name: AddToDay :execrows
UPDATE bet.player_daily_stakes
SET staked = staked + sqlc.arg(stake)
WHERE brand_id = sqlc.arg(brand_id)
  AND player_id = sqlc.arg(player_id)
  AND currency = sqlc.arg(currency)
  AND day = (now() AT TIME ZONE 'UTC')::date
  AND (NOT sqlc.arg(limited)::bool OR staked + sqlc.arg(stake) <= sqlc.arg(daily_stake)::numeric);

-- The bet, accepted now. A bet with the key of the client exists already
-- when no row comes back: an answer, not an SQL error.
-- name: InsertBet :one
INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
VALUES (sqlc.arg(id), sqlc.arg(brand_id), sqlc.arg(player_id), sqlc.arg(idempotency_key),
        sqlc.arg(currency), sqlc.arg(stake), sqlc.arg(status), now())
ON CONFLICT (brand_id, player_id, idempotency_key) DO NOTHING
RETURNING accepted_at;

-- name: InsertSelection :exec
INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
VALUES (sqlc.arg(bet_id), sqlc.arg(selection_id), sqlc.arg(odds), sqlc.arg(odds_version));

-- A bet of the brand, of the player when one is named.
-- name: GetBet :one
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.id = sqlc.arg(id)
  AND b.brand_id = sqlc.arg(brand_id)
  AND (sqlc.narg(player_id)::uuid IS NULL OR b.player_id = sqlc.narg(player_id)::uuid);

-- One page of the bets of a player, the newest first, after the last bet of
-- the page before: by the index bets_player_newest_idx.
-- name: ListPlayerBets :many
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.brand_id = sqlc.arg(brand_id)
  AND b.player_id = sqlc.arg(player_id)
  AND (b.accepted_at, b.id) < (sqlc.arg(after_accepted_at)::timestamptz, sqlc.arg(after_id)::uuid)
ORDER BY b.accepted_at DESC, b.id DESC
LIMIT sqlc.arg(page_size);

-- The same for every player of a brand: by the index bets_brand_newest_idx.
-- name: ListBrandBets :many
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.brand_id = sqlc.arg(brand_id)
  AND (b.accepted_at, b.id) < (sqlc.arg(after_accepted_at)::timestamptz, sqlc.arg(after_id)::uuid)
ORDER BY b.accepted_at DESC, b.id DESC
LIMIT sqlc.arg(page_size);

-- The state of a player from player.events, applied only over an older
-- version: one statement creates, updates and deletes, and a repeated or
-- late event changes nothing (MEC-PROJECTIONS). No row changed: the
-- projection has this version or a newer one already.
-- name: ApplyPlayer :execrows
INSERT INTO bet.player_projection (player_id, brand_id, status, currency, daily_stake, version, deleted_at, applied_at)
VALUES (
  sqlc.arg(player_id), sqlc.arg(brand_id), sqlc.arg(status),
  NULLIF(sqlc.arg(currency)::text, ''),
  CASE WHEN sqlc.arg(limited)::bool THEN sqlc.arg(daily_stake)::numeric END,
  sqlc.arg(version),
  CASE WHEN sqlc.arg(deleted)::bool THEN now() END,
  now()
)
ON CONFLICT (player_id) DO UPDATE
SET brand_id    = EXCLUDED.brand_id,
    status      = EXCLUDED.status,
    currency    = EXCLUDED.currency,
    daily_stake = EXCLUDED.daily_stake,
    version     = EXCLUDED.version,
    deleted_at  = EXCLUDED.deleted_at,
    applied_at  = now()
WHERE bet.player_projection.version < EXCLUDED.version;

-- The bet a settlement or a void is applied to, locked for the rest of the
-- transaction: the settlements and the void of one bet go one after the
-- other, and each reads what the one before it left (DEC-100089). The lock
-- lets the foreign key of a selection through, as an update of the bet
-- would. A bet of no result yet has the empty outcome, version 0 and payout 0.
-- name: LockBet :one
SELECT b.id, b.brand_id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout, b.version,
       (b.manual_settlement_at IS NOT NULL)::bool AS settled_by_hand,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.id = sqlc.arg(id)
FOR NO KEY UPDATE OF b;

-- The first settlement of a bet: the latch settled_at with the result it is
-- settled by, and the next version of the bet. No row comes back when the
-- bet is settled or voided already.
-- name: SettleBet :one
UPDATE bet.bets
SET settled_at     = now(),
    status         = sqlc.arg(status),
    outcome        = sqlc.arg(outcome)::text,
    result_version = sqlc.arg(result_version)::bigint,
    payout         = sqlc.arg(payout)::numeric,
    version        = version + 1
WHERE id = sqlc.arg(id)
  AND settled_at IS NULL
  AND voided_at IS NULL
RETURNING version, settled_at;

-- A later version of the result of a settled bet: the latch stays, the
-- result changes. No row comes back for a version that is not newer than
-- the one applied, or for a voided bet.
-- name: ResettleBet :one
UPDATE bet.bets
SET outcome        = sqlc.arg(outcome)::text,
    result_version = sqlc.arg(result_version)::bigint,
    payout         = sqlc.arg(payout)::numeric,
    version        = version + 1
WHERE id = sqlc.arg(id)
  AND settled_at IS NOT NULL
  AND voided_at IS NULL
  AND result_version < sqlc.arg(result_version)::bigint
RETURNING version;

-- The latch voided_at and the next version of the bet. No row comes back
-- when the bet is voided already.
-- name: VoidBet :one
UPDATE bet.bets
SET voided_at = now(),
    status    = sqlc.arg(status),
    version   = version + 1
WHERE id = sqlc.arg(id)
  AND voided_at IS NULL
RETURNING version, voided_at;
