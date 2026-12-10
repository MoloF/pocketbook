---
class: decision
id: ADR-100006
title: "Money: numeric(36,18), double entry, entries are only added"
status: accepted
date: "2026-12-10"
scope: [money]
canon: MEC-LEDGER
---

# ADR-100006. Money: numeric(36,18), double entry, entries are only added

## Context

The project rests on one rule: money is neither lost nor duplicated, whatever fails. Every later stage builds on the ledger and does not check it again (RM-0003), so the ledger has to be provably right: any balance can be recounted, a thousand bets at once do not overdraw an account, and a repeated call does not move money twice. Crypto currencies need 18 decimal places.

## Decision

**An amount is `numeric(36,18)` in the database and `money.Amount` in Go.** The type is an exact decimal with no way to take or give a float. It never rounds: a number with more than 18 digits on either side of the point is a parse error, and a sum that does not fit is refused by the column (DEC-100059, DEC-100072). The linter forbids the seven float functions of the decimal library everywhere, and a fixture proves the rule.

**Double entry.** An operation is one row of `wallet.ledger_tx` and the entries of its transfers; a transfer is two entries of one amount with opposite signs, written by one command. There are six operations: deposit, hold, release, loss, win and resettlement (DEC-100055). An operation works in one currency and one brand: there are no rates and no conversion (DEC-100077).

**Entries are only added.** A correction is a new operation for the difference: a resettlement moves the signed delta between the new payout and what the bet has paid. What the cash of a player no longer holds of an amount to take back goes to the debt account of the player, the only balance that may be negative, so a resettlement is never refused (DEC-100066).

**The balance is a cache beside the entries**, changed by the same transaction; a `CHECK` keeps the cash and the hold of a player from going below zero. The house accounts keep no cached balance: every bet of a brand touches the same one (DEC-100065).

**Unique indexes decide, row locks come second** (RULE-CONSTRAINTS-BEFORE-LOCKS). The idempotency key is unique and stored with a prefix; the three settlement operations share one, `settle:<bet>:<version>`. A partial unique index allows a bet one operation among release, loss and win (DEC-100057, DEC-100067, DEC-100069). An operation is inserted with `ON CONFLICT DO NOTHING`, and the insert says whether it is new. A refusal is decided before the insert, from the balances read under a row lock on the accounts of the player, the smaller id first; the conditional debit of the canon stays as the second line (DEC-100068). The transaction is the caller's, at READ COMMITTED.

**A background reconciliation recounts the invariants** and publishes the number of violations and the time of its last successful pass (DEC-100062, DEC-100085).

## Rejected options

- **`bigint` in minor units.** With 18 decimal places it overflows at 9.2 ETH.
- **The decimal type of the library used directly.** Its float constructors stay within reach, and the rules of parsing would be repeated wherever a string becomes money.
- **Append-only kept by the database**: a second role for migrations with the rights on entries revoked from the service, or a trigger. The owner chose one role per service and a simpler project (DEC-100063). A trigger can still be added by a later migration.
- **Look the key up, then insert.** Two calls at once both find nothing; the unique index is what stops the second (DEC-100068).
- **A key prefix per kind for the settlements**, `loss:` and `win:`. A second settlement of a bet by the same version with another outcome would be inserted (DEC-100069).
- **REPEATABLE READ or SERIALIZABLE.** A wait for a row ends with a serialization failure, and every caller would have to retry its whole transaction.
- **A cached balance for the house, or N sub-accounts by a hash of the player.** The first queues all bets of a brand on one row; the second only divides the queue, and N and the hash become data for ever (DEC-100065).
- **Refusing a resettlement the player cannot cover, or a negative cash.** The first leaves a settlement event that cannot be applied; the second removes the `CHECK` that protects the player (DEC-100066).
- **One currency per operation kept by the schema.** The schema of the canon stays (DEC-100079); the code cannot make an operation across currencies, and the reconciliation finds one.
- **A list of kinds in the database**, an enum or a `CHECK`. Kinds are text, and the list lives in the code (RULE-TEXT-NOT-ENUM).

## Consequences

- The five refusals of the ledger are answers: nothing was written, and the transaction of the caller stays usable. Any other error leaves a transaction that can only be rolled back.
- The database does not stop a row changed past the code: the role of the service owns the tables. No query of the ledger updates or deletes an operation or an entry, and a test reads the queries to make sure. An operation across two currencies or two brands written past the code is accepted by the database and found by the reconciliation.
- The ledger settles a bet once by one version of a result and does not order the versions: a version older than the last applied is cut off by the caller, with a test due at RM-0009 (DEC-100089).
- The kinds of operations and accounts and the prefixes of the keys are data and are never renamed. The first migration is frozen once merged: a new kind that closes a hold needs a migration that rebuilds the partial index.
- A refused hold can leave behind the empty account it was going to credit. Nothing pays a debt off by itself: repaying it is an operation the plan does not have.
- A deposit key is at most 512 bytes: a longer one could fail the insert into the unique index and break the transaction of the caller (DEC-100087).
- The level of isolation is not checked at run time: the check would be one more query on the hot path.
