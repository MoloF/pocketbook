-- The queries of player-service, schema player. Every one names its schema;
-- the table of the shared outbox is found by the search path of the role.

-- A new player, active, at version 1, its registration unfinished until
-- its login is made. No row comes back when the player has a row already,
-- live or erased: an answer, not an SQL error.
-- name: InsertPlayer :execrows
INSERT INTO player.players (player_id, brand_id, status, kyc_status, currency, version, full_name, email, signup_key_hash)
VALUES (sqlc.arg(player_id), sqlc.arg(brand_id), 'active', 'not_submitted', sqlc.arg(currency)::text, 1, sqlc.arg(full_name), sqlc.arg(email), sqlc.arg(signup_key_hash))
ON CONFLICT (player_id) DO NOTHING;

-- The live player that holds an email in a brand, locked with its index
-- until the transaction ends: whether its registration is finished, the
-- hash of the key of an unfinished one, and whether that one has outlived
-- its time to live, by the clock of the database.
-- name: LockEmailHolder :one
SELECT p.player_id, (p.login_made_at IS NOT NULL)::bool AS finished, p.signup_key_hash,
       (p.created_at < now() - make_interval(secs => sqlc.arg(ttl_seconds)::float8))::bool AS expired
FROM player.player_index AS i
JOIN player.players AS p ON p.player_id = i.player_id
WHERE i.brand_id = sqlc.arg(brand_id) AND i.email_hmac = sqlc.arg(email_hmac)
FOR UPDATE;

-- Finishes the registration of a live player of the brand: its login is
-- made, and the hash of its key goes. No row comes back for a finished one,
-- an erased one or one that is not there.
-- name: FinishRegistration :execrows
UPDATE player.players
SET login_made_at = now(),
    signup_key_hash = NULL,
    updated_at = now()
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL
  AND login_made_at IS NULL;

-- Links a live player of the brand to its user in the identity provider;
-- another link of the player replaces it. No row is written for an erased
-- player or one that is not there.
-- name: RecordLogin :execrows
INSERT INTO player.player_logins (player_id, issuer, user_id)
SELECT p.player_id, sqlc.arg(issuer), sqlc.arg(user_id)
FROM player.players AS p
WHERE p.player_id = sqlc.arg(player_id)
  AND p.brand_id = sqlc.arg(brand_id)
  AND p.erased_at IS NULL
ON CONFLICT (player_id) DO UPDATE
SET issuer = EXCLUDED.issuer,
    user_id = EXCLUDED.user_id,
    recorded_at = now();

-- The link of a player of the brand, live or erased, to its user.
-- name: GetLogin :one
SELECT l.issuer, l.user_id
FROM player.player_logins AS l
JOIN player.players AS p ON p.player_id = l.player_id
WHERE l.player_id = sqlc.arg(player_id)
  AND p.brand_id = sqlc.arg(brand_id);

-- Whether a live player of the brand has finished its registration.
-- name: GetRegistration :one
SELECT (login_made_at IS NOT NULL)::bool AS finished
FROM player.players
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL;

-- name: InsertKey :exec
INSERT INTO player.player_keys (player_id, wrapped)
VALUES (sqlc.arg(player_id), sqlc.arg(wrapped));

-- The blind index of the email. The unique index (brand_id, email_hmac)
-- refuses an address the brand has already.
-- name: InsertIndex :exec
INSERT INTO player.player_index (player_id, brand_id, email_hmac)
VALUES (sqlc.arg(player_id), sqlc.arg(brand_id), sqlc.arg(email_hmac));

-- Whether a player of another call holds the id: erased or not, and its
-- brand.
-- name: GetPlayerState :one
SELECT brand_id, erased_at
FROM player.players
WHERE player_id = sqlc.arg(player_id);

-- A live player of the brand with its wrapped key and its ciphertexts.
-- name: GetProfile :one
SELECT p.status, p.kyc_status, coalesce(p.currency, '')::text AS currency,
       coalesce(p.daily_stake::text, '')::text AS daily_stake, p.full_name, p.email, k.wrapped
FROM player.players AS p
JOIN player.player_keys AS k ON k.player_id = p.player_id
WHERE p.player_id = sqlc.arg(player_id)
  AND p.brand_id = sqlc.arg(brand_id)
  AND p.erased_at IS NULL;

-- The wrapped key of a live player of the brand.
-- name: GetKey :one
SELECT k.wrapped
FROM player.player_keys AS k
JOIN player.players AS p ON p.player_id = k.player_id
WHERE k.player_id = sqlc.arg(player_id)
  AND p.brand_id = sqlc.arg(brand_id)
  AND p.erased_at IS NULL;

-- The row of a read of personal data.
-- name: InsertAudit :exec
INSERT INTO player.access_audit (player_id, actor_id, actor_role, purpose, trace_id)
VALUES (sqlc.arg(player_id), sqlc.arg(actor_id), sqlc.arg(actor_role), sqlc.arg(purpose), sqlc.arg(trace_id));

-- The daily limit of a live player of the brand, only when it changes: the
-- version grows with it, under the lock of the row. No row comes back when
-- the limit is the one in force, or the player is not there. A limit is the
-- decimal text of an amount, NULL for none, and compares as a number: 150
-- and 150.00 are the same limit.
-- name: SetLimits :one
UPDATE player.players
SET daily_stake = sqlc.narg(daily_stake)::text::numeric,
    version = version + 1,
    updated_at = now()
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL
  AND daily_stake IS DISTINCT FROM sqlc.narg(daily_stake)::text::numeric
RETURNING status, coalesce(currency, '')::text AS currency, coalesce(daily_stake::text, '')::text AS daily_stake, version;

-- The limits of a live player of the brand as they are.
-- name: GetLimits :one
SELECT coalesce(daily_stake::text, '')::text AS daily_stake
FROM player.players
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL;

-- The document of the KYC stub, sealed.
-- name: SubmitKyc :execrows
UPDATE player.players
SET document_number = sqlc.arg(document_number),
    kyc_status = 'submitted',
    updated_at = now()
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL;

-- Erases a live player of the brand: no ciphertext is left on the row, the
-- version grows, and the row is locked until the transaction ends. No row
-- comes back when the player is erased already, or not there.
-- name: ErasePlayer :one
UPDATE player.players
SET full_name = NULL,
    email = NULL,
    document_number = NULL,
    signup_key_hash = NULL,
    erased_at = now(),
    version = version + 1,
    updated_at = now()
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL
RETURNING status, coalesce(currency, '')::text AS currency, coalesce(daily_stake::text, '')::text AS daily_stake, version;

-- name: DeleteKey :exec
DELETE FROM player.player_keys WHERE player_id = sqlc.arg(player_id);

-- name: DeleteIndex :exec
DELETE FROM player.player_index WHERE player_id = sqlc.arg(player_id);

-- The tombstone of a player erased before it registered. No row comes back
-- when the player has a row already.
-- name: InsertTombstone :execrows
INSERT INTO player.players (player_id, brand_id, status, kyc_status, version, erased_at)
VALUES (sqlc.arg(player_id), sqlc.arg(brand_id), 'active', 'not_submitted', 1, now())
ON CONFLICT (player_id) DO NOTHING;

-- The player of an email in a brand whose registration is finished, by its
-- blind index: no field is decrypted to find it.
-- name: FindByEmailIndex :one
SELECT i.player_id
FROM player.player_index AS i
JOIN player.players AS p ON p.player_id = i.player_id
WHERE i.brand_id = sqlc.arg(brand_id) AND i.email_hmac = sqlc.arg(email_hmac)
  AND p.login_made_at IS NOT NULL;

-- A page of the live players of a brand whose registration is finished, the
-- newest first, after the last player of the page before: by the index
-- players_brand_newest_idx. Nothing personal is read.
-- name: ListPlayers :many
SELECT player_id, status, kyc_status, coalesce(currency, '')::text AS currency,
       coalesce(daily_stake::text, '')::text AS daily_stake, created_at
FROM player.players
WHERE brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL
  AND login_made_at IS NOT NULL
  AND (created_at < sqlc.arg(after_created_at)::timestamptz
       OR (created_at = sqlc.arg(after_created_at)::timestamptz AND player_id > sqlc.arg(after_player_id)::uuid))
ORDER BY created_at DESC, player_id
LIMIT sqlc.arg(page_size);

-- The summary of a live player of the brand whose registration is
-- finished: nothing personal.
-- name: GetSummary :one
SELECT player_id, status, kyc_status, coalesce(currency, '')::text AS currency,
       coalesce(daily_stake::text, '')::text AS daily_stake, created_at
FROM player.players
WHERE player_id = sqlc.arg(player_id)
  AND brand_id = sqlc.arg(brand_id)
  AND erased_at IS NULL
  AND login_made_at IS NOT NULL;
