---
class: decision
id: ADR-100013
title: "Bet status: latches, and a status column kept only as their projection"
status: accepted
date: "2026-12-11"
scope: [betting]
canon: MEC-BET-STATUS
---

# ADR-100013. Bet status: latches, and a status column kept only as their projection

## Context

A bet is accepted, then settled, and may be voided before or after settlement. The events that move it arrive late, twice and out of order: a result is sent again, a void comes after a settlement or races one. A status field rewritten at each step makes the outcome depend on the order of delivery, and it forgets when each step happened. Yet bets are listed and reported by status (`ListBets`, reports), and an index wants one column to filter on. Stage 5 (RM-0005) creates `bet.bets` and `pkg/latch`; settlement and void come with RM-0009.

## Decision

**The latches are the truth.** A bet has three timestamps: `accepted_at`, `settled_at` and `voided_at`. Each is set once, by a conditional update: `settled_at` only where both `settled_at` and `voided_at` are null, `voided_at` only where it is null. Zero rows changed means the step is done or forbidden; the handler ends without an error and writes no event, so a repeated or late event is harmless. `accepted_at` is set when the row is created: a bet row exists only once it is accepted, in the transaction of its hold (ADR-100012). There is no pending state, and a refusal is not a bet but an answer stored under the idempotency key.

**The status is derived by priority:** voided over settled over accepted. `pkg/latch` carries the conditional transition and the derivation; the betting module names its latches and their priorities, and `Bet.Status()` derives the status in code.

**The column `status` is a projection** for indexes and reports, written by the same statement that sets a latch. It is text, and the list of its values lives in the code (RULE-TEXT-NOT-ENUM). The database keeps it in step with the latches (DEC-100111):

- `accepted_at` is `NOT NULL`;
- a `CHECK`: `settled_at` and `voided_at`, when set, are not earlier than `accepted_at`;
- a `CHECK`: `status = CASE WHEN voided_at IS NOT NULL THEN 'voided' WHEN settled_at IS NOT NULL THEN 'settled' ELSE 'accepted' END`.

PostgreSQL checks a `CHECK` on every row a statement writes, so a latch and its status go into one `UPDATE`: a latch written without its status fails at once. The set of statuses grows only with a new latch: its column, a migration that replaces the `CHECK`, and its priority in the code.

## Rejected options

- **A status field moved by a state machine in code** (`UPDATE … SET status = 'settled' WHERE status = 'accepted'`). One column, and the conditional update is as idempotent as a latch. But the time of each step is lost unless a history table is added, the allowed moves live only in code, and one handler that forgets its condition moves a bet back.
- **No stored status, derived on read only.** Nothing to keep in step, but `ListBets` and reports filter on an expression over three columns, and every index and query repeats the priority.
- **A generated column** (`GENERATED ALWAYS AS (CASE …) STORED`). The database writes the status, and code cannot get it wrong. But a new latch changes the expression, and a new expression of a stored generated column rewrites the whole table under an exclusive lock. A `CHECK` is replaced without a scan (`NOT VALID`) and then validated while writes go on.
- **A pending bet row before the hold.** Two transactions, an expiry for pending bets and a sweep of stuck holds; under ADR-100012 the row appears already accepted.
- **An enum type for the status.** Against the owner's rule (RULE-TEXT-NOT-ENUM), and a value of an enum type cannot be removed without recreating the type.

## Consequences

- A latch costs two columns written by one statement. A bug that writes a status out of step with the latches fails at once, with an error of the database, instead of leaving a wrong projection.
- A new state, a cash-out for example, is a deliberate change: a latch column, a migration of the `CHECK` and a priority in the betting module.
- Reports and indexes read `status`; the truth stays in the latches, and the two agree by construction and by the `CHECK`.
- One test feeds the events of one bet in random order and with repeats: the status and the entries come out the same. A schema test inserts each wrong row and expects the database, not the code, to refuse it.
- Two questions of settlement stay open in MEC-BET-STATUS, the outcome `void` in a result and the money of a void after settlement; this record does not answer them.
