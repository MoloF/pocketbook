-- +goose Up

-- The tables of player-service: the schema player (MEC-SERVICES), the only
-- place that keeps personal data, and only encrypted (MEC-PII). The stand
-- creates the schema, owned by the role of the service; the tables are named
-- with it. The table of the shared outbox lands in the same schema by the
-- search path of the role.
--
-- What must not be in a table is kept out by the table itself: a primary
-- key, a unique index or a CHECK refuses the wrong row, whoever inserts it.
-- Statuses are text, and their list lives in the code.

-- A player. The personal fields are ciphertexts of pkg/pii: a byte of
-- version 1, a nonce of 12 bytes and the ciphertext with its tag of 16; a
-- field of n bytes takes n + 29. The names are at most 200 bytes, the email
-- 254 and the number of the document 64.
--
-- An erased player keeps its row as a tombstone, without a ciphertext and
-- without its key: the version goes on from it, and a late Register finds
-- it. The row of a player that erased itself before it ever registered is a
-- tombstone from the start, with no currency.
--
-- A registration is written here first and finished once BFF has made the
-- login of the player in Keycloak (PR-100308): until then login_made_at is
-- NULL, signup_key_hash holds the SHA-256 of the Idempotency-Key of the
-- sign-up, which alone may finish it, and the player cannot be found by its
-- email. An unfinished registration older than its time to live gives its
-- email up to the next sign-up.
CREATE TABLE player.players (
  player_id       uuid PRIMARY KEY CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  brand_id        uuid NOT NULL CHECK (brand_id <> '00000000-0000-0000-0000-000000000000'),
  status          text NOT NULL CHECK (status IN ('active', 'blocked')),
  kyc_status      text NOT NULL CHECK (kyc_status IN ('not_submitted', 'submitted')),
  currency        varchar(8) CHECK (currency <> ''),
  daily_stake     numeric(36,18) CHECK (daily_stake >= 0),
  version         bigint NOT NULL CHECK (version >= 1),
  full_name       bytea CHECK (octet_length(full_name) BETWEEN 30 AND 229 AND get_byte(full_name, 0) = 1),
  email           bytea CHECK (octet_length(email) BETWEEN 30 AND 283 AND get_byte(email, 0) = 1),
  document_number bytea CHECK (octet_length(document_number) BETWEEN 30 AND 93 AND get_byte(document_number, 0) = 1),
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  erased_at       timestamptz,
  login_made_at   timestamptz,
  signup_key_hash bytea CHECK (octet_length(signup_key_hash) = 32),
  -- A live player has its name, its email and its currency; an erased one
  -- has no ciphertext at all.
  CONSTRAINT players_live_whole CHECK (erased_at IS NOT NULL OR (full_name IS NOT NULL AND email IS NOT NULL AND currency IS NOT NULL)),
  CONSTRAINT players_erased_empty CHECK (erased_at IS NULL OR (full_name IS NULL AND email IS NULL AND document_number IS NULL AND signup_key_hash IS NULL)),
  -- An unfinished registration keeps the hash of its key, a finished one
  -- does not.
  CONSTRAINT players_signup_key CHECK (erased_at IS NOT NULL OR (login_made_at IS NULL) = (signup_key_hash IS NOT NULL)),
  CONSTRAINT players_kyc_with_document CHECK ((kyc_status = 'submitted') = (document_number IS NOT NULL) OR erased_at IS NOT NULL)
);

-- The data key of a live player, wrapped by the master key: 61 bytes. Erase
-- deletes the row, and with it every ciphertext of the player becomes
-- unreadable.
CREATE TABLE player.player_keys (
  player_id uuid PRIMARY KEY REFERENCES player.players (player_id),
  wrapped   bytea NOT NULL CHECK (octet_length(wrapped) = 61 AND get_byte(wrapped, 0) = 1)
);

-- The blind index of the email of a live player: HMAC-SHA256 of the brand
-- and the normalized email. One address a brand: the unique index refuses
-- the second, which Register answers EMAIL_TAKEN. Erase deletes the row, so
-- an erased address can be neither found nor confirmed.
CREATE TABLE player.player_index (
  player_id  uuid PRIMARY KEY REFERENCES player.players (player_id),
  brand_id   uuid NOT NULL,
  email_hmac bytea NOT NULL CHECK (octet_length(email_hmac) = 32),
  CONSTRAINT player_index_brand_email_unique UNIQUE (brand_id, email_hmac)
);

-- The link of a player to its user in the identity provider: issuer, the
-- URL of the realm that signs its tokens, and user_id, the id of the user
-- there. The identity provider is infrastructure that may be replaced, so
-- the link is kept here and not in the realm. BFF records it as soon as the
-- realm has made the user, before its membership of the brand (RecordLogin):
-- a repeat of the sign-up and DELETE /me reach the user by it, without a
-- search. One user a player, and a user is the login of one player. It is no
-- personal data, and an erased player keeps it, so that a repeated DELETE /me
-- still removes the user.
CREATE TABLE player.player_logins (
  player_id   uuid PRIMARY KEY REFERENCES player.players (player_id),
  issuer      text NOT NULL CHECK (issuer ~ '^https?://' AND octet_length(issuer) <= 255),
  user_id     text NOT NULL CHECK (octet_length(user_id) BETWEEN 1 AND 255),
  recorded_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT player_logins_user_unique UNIQUE (issuer, user_id)
);

-- Every read of personal data: whose data, who read it with which role, why,
-- in which trace and when. A row is written in the transaction of the read,
-- so a read without its row does not answer. The rows are only added.
CREATE TABLE player.access_audit (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  player_id   uuid NOT NULL CHECK (player_id <> '00000000-0000-0000-0000-000000000000'),
  actor_id    uuid NOT NULL CHECK (actor_id <> '00000000-0000-0000-0000-000000000000'),
  actor_role  text NOT NULL CHECK (actor_role IN ('player')),
  purpose     text NOT NULL CHECK (purpose IN ('self_view')),
  trace_id    text NOT NULL CHECK (trace_id ~ '^([0-9a-f]{32})?$'),
  accessed_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX access_audit_player_time ON player.access_audit (player_id, accessed_at);
