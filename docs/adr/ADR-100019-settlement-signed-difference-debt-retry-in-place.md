---
class: decision
id: ADR-100019
title: "Settlement: a new version of a result moves the signed difference, a shortfall goes to debt, a failure is retried in place"
status: accepted
date: "2026-12-12"
scope: [betting]
canon: MEC-SETTLEMENT
---

# ADR-100019. Settlement: a new version of a result moves the signed difference, a shortfall goes to debt, a failure is retried in place

## Context

Stage 9 (RM-0009) ends the path of a bet with a payout. A result comes from the feed with a version and may be corrected by a later one; the bets of a market are settled by settlement-service and the money is moved by wallet-service, which never call each other. Events reach a consumer late, twice or out of order across topics. Three questions had to be settled: how a correction moves money, what happens when a correction takes back more than the player's cash holds, and what a consumer does with a message it cannot process now. The owner decided them in DEC-100055, DEC-100066, DEC-100089, DEC-100135, DEC-100136 and DEC-100140.

## Decision

**A new version moves the signed difference.** Every version of a result gives a new `BetSettled` with the target payout of the bet, what it pays in all by that version. The first settlement is a loss or a win; every later one is a resettlement that moves only the difference between the target and what the bet has paid so far, from the house to the cash of the player or back. There is no command that cancels a settlement. wallet-service applies a version under the lock of the row of the bet and skips one that is not newer than the version the bet has (DEC-100089); the ledger keeps one settlement of a bet by one version (DEC-100069). A bet voided after its settlement gets the operation `void`, which brings what it has paid to its stake in the same way, under its own key `void:<bet_id>` (DEC-100136).

**A shortfall goes to debt.** A resettlement or a void downward is never refused. Under the lock of the cash account it takes what the cash holds, up to the amount, and the rest from the debt account of the player, which may go below zero. The debt is not repaid by itself: later deposits and payouts go to the cash whole (DEC-100066).

**A failure is retried in place.** A temporary failure is tried again where it is, without a limit, and the later messages of its key wait. A message that can never be processed goes to the dead-letter topic of its group with headers that say why, which group and where it lay. There is no retry topic for any consumer. `bin/dlq` lists a dead-letter topic and sends a message back to its topic once the cause is fixed; every group of the topic reads the copy, and only the one that failed applies it (DEC-100135).

## Rejected options

- **Cancel and settle again.** A correction as two operations, a reversal of the old payout and a new settlement. The balance would show the state between them, a cancel event would need an order with the new settlement across topics, and a second reversal of one version would need a guard of its own. The difference needs neither.
- **A void after settlement as a resettlement with a made-up version.** No change to the ledger, but the ledger would keep a version of a result that never was, and the history of the bet would read wrong (PR-100275).
- **Refuse a resettlement that the cash does not cover.** The settlement would sit in the dead-letter topic, and the house would keep paying a corrected result. Letting the cash go below zero instead breaks the check that keeps the available money of a player non-negative.
- **A retry topic.** A message moved to a delayed retry lets the later messages of its key go first: the events of a player, or two versions of one bet, would be applied out of order. A stuck message holding its key is visible as consumer lag; a lost order is not visible at all.

## Consequences

- The debt is not part of the balance, which is the cash and the hold: a resettlement that goes to the debt whole moves no part of the balance and writes no `BalanceChanged`. Repaying a debt is an operation of its own, outside the plan.
- What a bet has paid is read from its entries on the cash and the debt every time a correction runs; corrections of one bet go one at a time behind the lock of the cash account.
- A message that fails without end holds its worker and the commit of its partition; the lag shows it. Every message in a dead-letter topic is an alert, and `bin/dlq` refuses to replay into a topic compacted by key, where an old state would become the latest.
- A bet whose payout cannot be stored, more than 18 digits before the point, is left out by its version and counted, while the other bets of the market are settled (DEC-100138).
