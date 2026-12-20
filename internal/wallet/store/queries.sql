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
       coalesce(b.payout, 0)::numeric AS payout, b.manual_settlement_at,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.id = sqlc.arg(id)
  AND b.brand_id = sqlc.arg(brand_id)
  AND (sqlc.narg(player_id)::uuid IS NULL OR b.player_id = sqlc.narg(player_id)::uuid);

-- One page of the bets of a player, the newest first, after the last bet of
-- the page before, accepted at accepted_from or later: by the index
-- bets_player_newest_idx. The end of the period is where the first page
-- starts. A status, when one is named, is a filter on the few bets of the
-- player.
-- name: ListPlayerBets :many
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout, b.manual_settlement_at,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.brand_id = sqlc.arg(brand_id)
  AND b.player_id = sqlc.arg(player_id)
  AND (sqlc.narg(status)::text IS NULL OR b.status = sqlc.narg(status)::text)
  AND b.accepted_at >= sqlc.arg(accepted_from)::timestamptz
  AND (b.accepted_at, b.id) < (sqlc.arg(after_accepted_at)::timestamptz, sqlc.arg(after_id)::uuid)
ORDER BY b.accepted_at DESC, b.id DESC
LIMIT sqlc.arg(page_size);

-- The same for every player of a brand: by the index bets_brand_newest_idx.
-- name: ListBrandBets :many
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout, b.manual_settlement_at,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.brand_id = sqlc.arg(brand_id)
  AND b.accepted_at >= sqlc.arg(accepted_from)::timestamptz
  AND (b.accepted_at, b.id) < (sqlc.arg(after_accepted_at)::timestamptz, sqlc.arg(after_id)::uuid)
ORDER BY b.accepted_at DESC, b.id DESC
LIMIT sqlc.arg(page_size);

-- The bets of a brand in one status: by the index
-- bets_brand_status_newest_idx, a query of its own so that the plan of the
-- statement always has the status to go by.
-- name: ListBrandBetsOfStatus :many
SELECT b.id, b.player_id, b.currency, b.stake, b.accepted_at, b.settled_at, b.voided_at,
       coalesce(b.outcome, '')::text AS outcome, coalesce(b.result_version, 0)::bigint AS result_version,
       coalesce(b.payout, 0)::numeric AS payout, b.manual_settlement_at,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.brand_id = sqlc.arg(brand_id)
  AND b.status = sqlc.arg(status)
  AND b.accepted_at >= sqlc.arg(accepted_from)::timestamptz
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
       (b.manual_settlement_at IS NOT NULL)::bool AS settled_by_hand, b.manual_settlement_at,
       s.selection_id, s.odds, s.odds_version
FROM bet.bets AS b
JOIN bet.bet_selections AS s ON s.bet_id = b.id
WHERE b.id = sqlc.arg(id)
FOR NO KEY UPDATE OF b;

-- The first settlement of a bet: the latch settled_at with the result it is
-- settled by, and the next version of the bet. No row comes back when the
-- bet is settled, settled by hand or voided already: the second line behind
-- the check under the lock of the bet.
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
  AND manual_settlement_at IS NULL
  AND voided_at IS NULL
RETURNING version, settled_at;

-- A later version of the result of a settled bet: the latch stays, the
-- result changes. No row comes back for a version that is not newer than
-- the one applied, for a bet settled by hand, whose result the hand keeps,
-- or for a voided bet.
-- name: ResettleBet :one
UPDATE bet.bets
SET outcome        = sqlc.arg(outcome)::text,
    result_version = sqlc.arg(result_version)::bigint,
    payout         = sqlc.arg(payout)::numeric,
    version        = version + 1
WHERE id = sqlc.arg(id)
  AND settled_at IS NOT NULL
  AND manual_settlement_at IS NULL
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

-- The settlement by hand of a bet (DEC-100168): the latch
-- manual_settlement_at, the latch settled_at when the bet had no settlement
-- yet, the outcome and the payout of the hand, and the next version of the
-- bet. The version of the result stays that of the last result applied, 0
-- when there was none. No row comes back for a bet settled by hand or
-- voided already.
-- name: SettleBetManually :one
UPDATE bet.bets
SET manual_settlement_at = now(),
    settled_at           = coalesce(settled_at, now()),
    status               = sqlc.arg(status),
    outcome              = sqlc.arg(outcome)::text,
    result_version       = coalesce(result_version, 0),
    payout               = sqlc.arg(payout)::numeric,
    version              = version + 1
WHERE id = sqlc.arg(id)
  AND manual_settlement_at IS NULL
  AND voided_at IS NULL
RETURNING version, settled_at, manual_settlement_at;

-- The currency of a brand a bet or a deposit is checked against, by the
-- keys of the two tables and without a lock: a change of the settings
-- committed meanwhile is read by the next request. No row comes back for a
-- brand without settings; listed is false for a currency the brand has not
-- listed.
-- name: FindBrandCurrency :one
SELECT (c.currency IS NOT NULL)::bool AS listed,
       coalesce(c.decimals, 0)::int AS decimals,
       coalesce(c.stake_min, 0)::numeric AS stake_min,
       coalesce(c.stake_max, 0)::numeric AS stake_max,
       coalesce(c.enabled, false)::bool AS enabled
FROM wallet.brands AS b
LEFT JOIN wallet.brand_currencies AS c ON c.brand_id = b.id AND c.currency = sqlc.arg(currency)
WHERE b.id = sqlc.arg(brand_id);

-- name: GetBrand :one
SELECT id, name, domain, region, locale, theme, operator, license, accept_higher_odds, version
FROM wallet.brands
WHERE id = sqlc.arg(id);

-- The brand of a domain, the case aside: by the index brands_domain_unique.
-- name: GetBrandByDomain :one
SELECT id, name, domain, region, locale, theme, operator, license, accept_higher_odds, version
FROM wallet.brands
WHERE lower(domain) = lower(sqlc.arg(domain)::text);

-- name: ListBrandCurrencies :many
SELECT currency, decimals::int AS decimals, stake_min, stake_max, enabled, is_default
FROM wallet.brand_currencies
WHERE brand_id = sqlc.arg(brand_id)
ORDER BY currency;

-- One page of the brands with settings after the last one of the page
-- before, by the primary key.
-- name: ListBrands :many
SELECT id, name, domain
FROM wallet.brands
WHERE id > sqlc.arg(after_id)
ORDER BY id
LIMIT sqlc.arg(page_size);

-- The first settings of a brand, at version 1. No row is inserted when the
-- brand has settings already: the caller read a version that is gone. A
-- domain another brand has is an error of the unique index of the domain.
-- name: InsertBrand :execrows
INSERT INTO wallet.brands (id, name, domain, region, locale, theme, operator, license, accept_higher_odds, version)
VALUES (sqlc.arg(id), sqlc.arg(name), sqlc.arg(domain), sqlc.arg(region), sqlc.arg(locale), sqlc.arg(theme),
        sqlc.arg(operator), sqlc.arg(license), sqlc.arg(accept_higher_odds), 1)
ON CONFLICT (id) DO NOTHING;

-- The settings of a brand from the version the caller read to the next
-- one. No row changes when that version is not the current one.
-- name: UpdateBrand :execrows
UPDATE wallet.brands
SET name               = sqlc.arg(name),
    domain             = sqlc.arg(domain),
    region             = sqlc.arg(region),
    locale             = sqlc.arg(locale),
    theme              = sqlc.arg(theme),
    operator           = sqlc.arg(operator),
    license            = sqlc.arg(license),
    accept_higher_odds = sqlc.arg(accept_higher_odds),
    version            = version + 1,
    updated_at         = now()
WHERE id = sqlc.arg(id)
  AND version = sqlc.arg(version);

-- The currencies of a brand are written whole with every change of its
-- settings: the old ones go, under the lock the change of the brand holds.
-- name: DeleteBrandCurrencies :exec
DELETE FROM wallet.brand_currencies
WHERE brand_id = sqlc.arg(brand_id);

-- name: InsertBrandCurrency :exec
INSERT INTO wallet.brand_currencies (brand_id, currency, decimals, stake_min, stake_max, enabled, is_default)
VALUES (sqlc.arg(brand_id), sqlc.arg(currency), sqlc.arg(decimals)::smallint, sqlc.arg(stake_min), sqlc.arg(stake_max),
        sqlc.arg(enabled), sqlc.arg(is_default));

-- The check of the ledger is shared by the replicas of the service: this
-- claims it when the last one began due_after_ms ago or more, and returns
-- the claim; no row when it is not due. Concurrent claims wait on the row,
-- and the one that waited finds the check claimed.
-- name: ClaimReconciliation :one
UPDATE wallet.reconciliation
SET started_at = now()
WHERE started_at <= now() - sqlc.arg(due_after_ms)::bigint * interval '1 millisecond'
RETURNING started_at;

-- A check records what it found only under its own claim: a check that
-- outlived its turn finds a newer claim and records nothing over it.
-- name: RecordReconciliation :one
UPDATE wallet.reconciliation
SET checked_at = now(), operations = sqlc.arg(operations), balances = sqlc.arg(balances), currencies = sqlc.arg(currencies)
WHERE started_at = sqlc.arg(claim)
RETURNING checked_at;

-- name: LastReconciliation :one
SELECT checked_at, operations, balances, currencies
FROM wallet.reconciliation;
