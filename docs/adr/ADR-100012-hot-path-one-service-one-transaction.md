---
class: decision
id: ADR-100012
title: "Hot path: one service accepts a bet in one transaction (option A)"
status: accepted
date: "2026-12-11"
scope: [betting]
canon: MEC-BET-PLACEMENT
---

# ADR-100012. Hot path: one service accepts a bet in one transaction (option A)

## Context

Accepting a bet decides three things at once: whether the rules let it in (the line, the state and the limits of the player), whether the money is there (a hold in the ledger), and what the others learn about it (settlement needs the bet, realtime the new balance). The project holds one rule above the rest: money and events are never lost or doubled, whatever fails. Every step between the request and the answer is one more place where a failure leaves a bet without a hold, a hold without a bet, or a client without an answer. Stage 5 (RM-0005) builds this path in wallet-service; the owners of the line and of the player and the gateway come later (RM-0006, RM-0010, RM-0007). Four shapes were compared in MEC-BET-PLACEMENT.

## Decision

**Option A: one service, one transaction** (RULE-HOT-PATH-ONE-TX). wallet-service runs two modules in one process, `internal/wallet/betting` and `internal/wallet/ledger`. Betting calls `ledger.Reserve` inside its own transaction; ledger never imports betting, and the import linter checks it. `PlaceBet` checks the request against the projections of the service, the line in memory from `line.odds` and the player in `bet.player_projection` from `player.events`, so the path makes no network call (RULE-PROJECTIONS). One transaction writes the idempotency key, the bet with its latch `accepted_at`, the hold, `BetAccepted` and `BalanceChanged` into the outbox, and the answer into the row of the key. A refusal by a rule stores only the key with its answer. Kafka starts after the answer: the relay publishes from the outbox (ADR-100008).

**The transaction locks in one order, and only the wait for a busy key is bounded.** It runs at READ COMMITTED through PgBouncer in transaction mode. The key is its first write: `pkg/idem` sets `SET LOCAL lock_timeout` to 100 ms (DEC-100111), inserts the key, and sets `lock_timeout` back to the default of the role; a test checks that the limit is back after the key. A wait for the key longer than that rolls everything back and answers `Aborted`, HTTP 409, which means only that a request with this key is still running; the client repeats with the same key. Locks come in one order: the key (the uncommitted entry of its unique index), the row of the day of the player in `bet.player_daily_stakes`, then the `cash` and `hold` accounts of the player by ascending id. Deposits and settlement never take the row of the day, so no wait cycle can form. A bet queued behind another bet or a deposit of the same player, on the row of the day or on the accounts, is ordinary contention and waits like any transaction: bets with different keys never get a 409. The database refuses a wrong row first, by unique indexes and checks; row locks are the second line, and there are no table locks, advisory locks or savepoints (RULE-CONSTRAINTS-BEFORE-LOCKS).

**The daily limit is a counter row.** The bet reads the row of the day under `FOR NO KEY UPDATE` before the hold and adds its stake to it after the hold; the conditional update is the second line (DEC-100111).

## Rejected options

- **B. A bet-service calls the hold of the wallet over gRPC.** Two calls and three commits before the answer. A domain calls a domain (RULE-NO-DOMAIN-CALLS); the bet and the hold are not atomic, so the window between them needs a timeout and a compensating event. It buys independent releases of the betting rules and nothing else: every bet still goes through the database of the wallet.
- **C. Events only.** `BetPlaced` to the wallet, `FundsHeld` back, `BetAccepted` to the BFF: three trips through Kafka before the answer. Acceptance stops with Kafka and slows with consumer lag; the BFF holds pending requests, and pending bets need an expiry and a sweep of stuck holds.
- **D. The BFF orchestrates:** create the bet, reserve, confirm. Three calls and three commits; money logic moves into the gateway, which has no business rules, with the same windows of failure as B.
- **A pending key row and a 409 on a unique conflict**, as the canon said before DEC-100111. The key, the bet and the hold commit together, so no other transaction ever sees a pending row: a second request with the same key waits on the unique index, holding a server connection, and without a bound on the wait it never gets a 409.
- **A bound on every wait of the transaction**, `lock_timeout` left on until the commit. Every wait on the path would be bounded, but a bet queued behind another bet or a deposit of the same player would get a 409 though nobody else used its key: a 409 would mean two things, and clients would retry plain contention.
- **The daily limit as a sum of the bets of the day.** No new table, but the sum needs a point that orders two bets of one player before the hold, and the only lock is taken inside `Reserve`: two bets pass the limit together. Locking the projection row of the player instead turns it into a lock that the updates from `player.events` wait on.
- **The exposure of a market in the transaction.** One row per market would be shared by every player who bets on it. The exposure is counted from `BetAccepted` with a delay; the transaction checks only the limits of the player and the bounds of a stake.

## Consequences

- The rules of acceptance are deployed together with the ledger. The boundary of the modules and the own tests of the ledger soften this; if releases start to get in the way of money, betting moves out into a service of its own together with the schema `bet`.
- Every instance reads `line.odds` and keeps the line in memory. If the stream gets in the way, a signed quote with a short life replaces the full line, and the projection keeps only the statuses of markets.
- A 409 means one thing: the same key is still in flight. Bets and deposits of one player queue on the row of the day and on the accounts for as long as the transaction ahead holds them; the soak watches the latency of a bet against its budget.
- The background work of the service that needs the database (relay, reconciliation, the consumer of `player.events`, the cleanup of keys) goes through a pool and an alias of its own, `wallet_worker`, so it cannot take the connections that `PlaceBet` needs (DEC-100110).
