-- The queries of settlement-service, schema settlement. Every one names its
-- schema; the tables of the shared packages are found by the search path of
-- the role.

-- A version of a result. No row comes back when the version is in already:
-- an answer, not an SQL error.
-- name: InsertResult :execrows
INSERT INTO settlement.results (market_id, version, event_id)
VALUES (sqlc.arg(market_id), sqlc.arg(version), sqlc.arg(event_id))
ON CONFLICT (market_id, version) DO NOTHING;

-- The latest version of the result of a market, 0 when there is none.
-- name: LatestResultVersion :one
SELECT coalesce(max(version), 0)::bigint AS version
FROM settlement.results
WHERE market_id = sqlc.arg(market_id);

-- The job of a version: how far it has got.
-- name: GetJob :one
SELECT after_selection_id, after_bet_id, done_at
FROM settlement.results
WHERE market_id = sqlc.arg(market_id) AND version = sqlc.arg(version);

-- The results of the selections of a result as their rows have them now: a
-- selection without one is missing from the answer.
-- name: ListSelectionResults :many
SELECT selection_id, result_version::bigint AS result_version, outcome::text AS outcome
FROM settlement.selections
WHERE selection_id = ANY(sqlc.arg(selection_ids)::uuid[])
  AND result_version IS NOT NULL;

-- The result of a selection, written only over an older version or over a
-- row a bet made without one. A row a bet holds FOR SHARE is waited for.
-- name: ApplySelectionResult :exec
INSERT INTO settlement.selections (selection_id, market_id, result_version, outcome)
VALUES (sqlc.arg(selection_id), sqlc.arg(market_id)::uuid, sqlc.arg(result_version)::bigint, sqlc.arg(outcome)::text)
ON CONFLICT (selection_id) DO UPDATE
SET market_id      = EXCLUDED.market_id,
    result_version = EXCLUDED.result_version,
    outcome        = EXCLUDED.outcome
WHERE settlement.selections.result_version IS NULL
   OR settlement.selections.result_version < EXCLUDED.result_version;

-- One page of the job: the bets of the selections that carry this version of
-- the result, after the last bet of the page before. A selection whose row
-- has moved on to a later version is left to the job of that version.
-- name: ListBetsToSettle :many
SELECT b.bet_id, b.brand_id, b.player_id, b.selection_id, b.currency, b.stake, b.odds, s.outcome::text AS outcome
FROM settlement.selections AS s
JOIN settlement.bets AS b ON b.selection_id = s.selection_id
WHERE s.market_id = sqlc.arg(market_id)::uuid
  AND s.result_version = sqlc.arg(version)::bigint
  AND b.voided_at IS NULL
  AND (b.selection_id, b.bet_id) > (sqlc.arg(after_selection_id)::uuid, sqlc.arg(after_bet_id)::uuid)
ORDER BY b.selection_id, b.bet_id
LIMIT sqlc.arg(page_size);

-- The settlement of a bet by a version. No row comes back when the bet is
-- settled by this version already, and its BetSettled is written: an
-- answer, not an SQL error.
-- name: InsertSettlement :one
INSERT INTO settlement.settlements (bet_id, result_version, outcome, payout)
VALUES (sqlc.arg(bet_id), sqlc.arg(result_version), sqlc.arg(outcome), sqlc.arg(payout))
ON CONFLICT (bet_id, result_version) DO NOTHING
RETURNING settled_at;

-- The job has settled every bet up to this one.
-- name: AdvanceJob :exec
UPDATE settlement.results
SET after_selection_id = sqlc.arg(after_selection_id),
    after_bet_id       = sqlc.arg(after_bet_id)
WHERE market_id = sqlc.arg(market_id) AND version = sqlc.arg(version);

-- name: FinishJob :exec
UPDATE settlement.results
SET done_at = now()
WHERE market_id = sqlc.arg(market_id) AND version = sqlc.arg(version) AND done_at IS NULL;

-- An accepted bet. A repeat inserts nothing.
-- name: InsertBet :exec
INSERT INTO settlement.bets (bet_id, brand_id, player_id, selection_id, currency, stake, odds, accepted_at)
VALUES (sqlc.arg(bet_id), sqlc.arg(brand_id), sqlc.arg(player_id), sqlc.arg(selection_id),
        sqlc.arg(currency), sqlc.arg(stake), sqlc.arg(odds), sqlc.arg(accepted_at))
ON CONFLICT (bet_id) DO NOTHING;

-- The row of the selection of a bet, made without a result when there is
-- none. A row another transaction is inserting is waited for.
-- name: OpenSelection :exec
INSERT INTO settlement.selections (selection_id)
VALUES (sqlc.arg(selection_id))
ON CONFLICT (selection_id) DO NOTHING;

-- The result of the selection of a bet, read under a shared lock: a result
-- that writes the row waits for the bet to commit, or the bet waits for the
-- result and reads it. Version 0 and the empty outcome: no result yet.
-- name: ShareSelection :one
SELECT coalesce(result_version, 0)::bigint AS result_version, coalesce(outcome, '')::text AS outcome
FROM settlement.selections
WHERE selection_id = sqlc.arg(selection_id)
FOR SHARE;

-- name: VoidBet :execrows
UPDATE settlement.bets
SET voided_at = sqlc.arg(voided_at)::timestamptz
WHERE bet_id = sqlc.arg(bet_id) AND voided_at IS NULL;
