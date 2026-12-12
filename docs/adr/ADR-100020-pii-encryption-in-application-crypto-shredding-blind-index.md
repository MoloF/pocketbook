---
class: decision
id: ADR-100020
title: "PII: encryption in the application, a data key per player, erasure by crypto-shredding, a blind index for the email"
status: accepted
date: "2026-12-12"
scope: [player]
canon: MEC-PII
---

# ADR-100020. PII: encryption in the application, a data key per player, erasure by crypto-shredding, a blind index for the email

## Context

Stage 10 (RM-0010) brings player-service, the one place of the personal data of the players: a name, an email and the number of a document. The data must be unreadable outside that service, a player must be erasable while its bets and its ledger entries stay whole, and a player must sign in by its email. The stand has no key store, and the repository is public, so no real key can be in it. The owner decided the questions in DEC-100141, DEC-100142, DEC-100144, DEC-100145, DEC-100147 and DEC-100148.

## Decision

**Encryption in the application.** `pkg/pii` seals every personal field with AES-256-GCM before player-service takes a connection, and opens it after the connection is back. A field is a version byte, a nonce of 12 bytes and the ciphertext with its tag. The additional data is the `player_id`, a zero byte and the name of the field, so a ciphertext moved to another row or column does not open. PostgreSQL never sees a key or a plaintext.

**A data key per player.** Every player gets 32 random bytes as its data key. The key is kept in `player.player_keys`, wrapped with AES-256-GCM by the master key, with the `player_id` as additional data, and is never cached. The master key is derived with HKDF-SHA256 from the secret `PLAYER_MASTER_KEY` of the environment (DEC-100141).

**Erasure by crypto-shredding.** `Erase` deletes the wrapped key and the row of the blind index, clears the ciphertexts and keeps the row of the player as a tombstone, with `PlayerUpdated` `deleted` through the outbox, in one transaction (DEC-100142). Bets and the ledger know the player by `player_id` alone and do not change.

**A blind index for the email.** The email is found by HMAC-SHA256 of the brand, a zero byte and the email trimmed and in lower case, under a key derived from a second secret, `PLAYER_BLIND_INDEX_KEY`. A unique index keeps one address per brand. Sign-in finds the player by the index alone and decrypts nothing (DEC-100145). The index is deleted on erasure: an erased address can be neither found nor confirmed.

**Keycloak keeps no personal data.** The login of a player is its `player_id`, a UUID v7, with a password, a role and a brand; registration and sign-in go through BFF (DEC-100145, DEC-100147, DEC-100148).

## The limit of the erasure

After `Erase` the data cannot be read in the live database. Deleting does not wipe bytes, though. A backup taken before holds the wrapped key and the ciphertexts, and with the live master key they open. `DELETE` and `UPDATE` leave the old versions of the rows of the key, the index and the ciphertexts in the heap of the table until `VACUUM` removes them and new rows take their place, and their records stay in the WAL, its archive and the replicas. The promise "unreadable in the backups too" holds only once the data keys live outside the database and its backups, in a key store. That is not in this stage; the idea is a card of "Ideas beyond the scope" (Vault Transit). The stand has no backups, no WAL archive and no replicas.

## Rejected options

- **Encryption in the database** (pgcrypto, or encryption of the storage). pgcrypto puts the key into SQL statements, where logs and statistics may keep it; encryption of the storage protects a disk, not a dump or a reader with a role.
- **One key for all players.** No key would be destroyed by an erasure: the ciphertexts of an erased player would stay readable wherever a copy of them lies, for as long as the key lives.
- **Data keys in Vault Transit.** It keeps the backups unreadable after an erasure, but every read and write becomes a network call, and an outage of Vault stops the service: the size of a stage of its own (PR-100297).
- **The master key in Vault in dev mode on the stand.** Another container with its limits and token, 3 to 5 hours, and the backups not solved: the data keys stay in the database.
- **Deterministic encryption of the email** instead of a blind index. Equal ciphertexts tell as much as equal indexes, and whoever holds the key can read the email back; an HMAC cannot be reversed.
- **The email in Keycloak for the sign-in.** A second place of personal data, readable in its database and its log (DEC-100145).

## Consequences

- Every read of a field unwraps a key and opens the field; nothing personal is cached, and every read of a profile writes a row of the access journal in its own transaction.
- Both secrets come from the environment: whoever has them and a dump reads everything. The values of `.env.example` are placeholders of the stand.
- The labels of HKDF end in `/v1`, and every sealed value starts with the version byte 1: a rotation of the master key or a new format has room, but rewrapping the data keys is not built.
- The email is searchable only by its exact normalized form, and only within a brand.
- The blind index of an email is personal data too: Redis keys and logs name the `player_id`, never the email or its hash.
- A canary searches every log, span, topic, table, the database of Keycloak and its log for a marker of the run in every load run (MEC-PII).
