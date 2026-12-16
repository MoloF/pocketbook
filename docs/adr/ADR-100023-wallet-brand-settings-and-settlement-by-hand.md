---
class: decision
id: ADR-100023
title: "Wallet: brand settings read in the transaction of the bet, settlement by hand under the lock of the bet"
status: accepted
date: "2026-12-15"
scope: [betting]
canon: MEC-BET-PLACEMENT
---

# ADR-100023. Wallet: brand settings read in the transaction of the bet, settlement by hand under the lock of the bet

## Context

The site and the back-office of stage 11 (RM-100001) need settings per brand: what the site shows (name, domain, region, locale, theme, operator, licence), the default of the coupon box "take the bet if the odds rose", and the currencies of the brand with their decimals and the bounds of a stake. Until now every brand took the currencies and the bounds of the configuration of wallet-service. The rules are one schema per service, no calls between domain services, projections instead of queries; the brands are organizations of the realm. The owner decided where the settings live in DEC-100166, the flag of the coupon in DEC-100167, how settings are created in DEC-100175 and that the back-office settles a bet by hand in DEC-100168. Before, the latch `manual_settlement_at` and the skip of later results existed, but no code set the latch.

## Decision

**The settings live in wallet-service, the service that checks the bet.** Two tables of the schema `wallet`: `brands`, one row per brand with a version, and `brand_currencies`, one row per currency; their `CHECK`s and unique indexes keep a wrong row out (one default currency, enabled; bounds above zero, the minimum not above the maximum, within the decimals of the currency; one domain per brand, the case aside). No event and no projection carries them. A brand without a row keeps the configuration. `UpdateBrand` writes the settings from the version the caller read: 0 creates them at version 1, any other version moves to the next, a version that is gone is `ABORTED` `STALE_VERSION`. The currencies are written whole in the transaction of the brand row, whose lock puts two changes one after the other. `stake_max` is at most `WALLET_STAKE_MAX`, so a payout stays within DEC-100138 (PR-100398). `make up` seeds the two brands of the stand and keeps a brand that has settings.

**A bet reads its currency in its own transaction, without a lock.** Right after the idempotency key, `PlaceBet` and `Deposit` read the row of the currency of the brand by its key. A currency the brand has not enabled, or an amount with more digits than the currency has, is `INVALID_ARGUMENT`: the transaction rolls back, so nothing is stored under the key, as for any request that cannot be read. The check comes before the player. The bounds of the currency replace those of the configuration; a deposit is not bounded. No cache: a change is seen by the next request, and a bet does not wait for a change in flight.

**Two reads, two methods.** `GetBrand` reads the settings of the brand of the caller by its id, with the version, for the back-office. `GetPublicBrand` finds a brand by its domain and returns what a site shows: no version, only the currencies the brand has enabled. The service decides what a guest sees; BFF passes the answer on, and at most `BFF_OPEN_WALLET_MAX_IN_FLIGHT` calls of it run at once per BFF replica, because they use the pool the bets use (DEC-100172).

**The coupon flag is part of the request.** `refuse_higher_odds` refuses odds of the line above the requested ones with `ODDS_CHANGED`. It enters the hash of the idempotency key only when true, so a key stored before the flag still answers its repeat.

**A settlement by hand is a latch next to the void.** `SettleBetManually` runs in wallet-service in one transaction under the lock of the row of the bet, as `VoidBet` does: the target payout of the outcome by the rules of the settlement; a bet without a result gets its first settlement, a loss or a win, a settled bet a resettlement by the signed difference, both under the ledger key `manual:<bet_id>`; the latch `manual_settlement_at`, and `settled_at` when it was empty; `BetSettlementApplied` with `manual` and `BalanceChanged`. The version of the result stays that of the last result of the feed, 0 when there was none, and two `CHECK`s allow 0 only with the latch and the latch only with `settled_at`. A repeat with the same outcome moves nothing; another outcome is `ALREADY_SETTLED_MANUALLY`, a voided bet `BET_VOIDED`; BFF answers both 409 with the reason as the code. Later results of the feed are skipped with the reason `manual` and a warn line, without an alert: after a settlement by hand they are expected.

## Rejected options

- **A brand service, or attributes of the organizations in Keycloak.** A new service with a schema and a pool, or a call to Keycloak on the path of the bet; and the realm keeps no data of the system (PR-100324).
- **Settings in another service, delivered to wallet-service by events.** A projection of data wallet-service would be the only one to check, with a lag between a change and the bets.
- **A cache of the settings in the memory of wallet-service.** Every replica would see a change at its own time, and an invalidation needs an event or a timer; one read by a primary key in the transaction costs about 15 000 reads in a five-minute soak and kept `PlaceBet` within its budgets.
- **The check before the transaction, or under `FOR SHARE`.** Before the transaction it is one more trip to the database apart from the key; under a share lock a bet would wait for a change of the settings, and the change for every bet in flight.
- **One `GetBrand` by id or by domain (the wording of DEC-100166).** The open route would read the version and the disabled currencies, and BFF would have to decide what a guest may see.
- **The flag always in the hash.** Every key stored before the flag would answer its repeat with `IDEMPOTENCY_KEY_REUSED`.
- **Settlement by hand in settlement-service, or as a forged `BetSettled`.** settlement-service has no API, and a forged result would carry a version the feed may reuse; the money and the latch would not move in one transaction.
- **An idempotency key for the settlement by hand.** The latch is set once and the ledger key holds a second line; a key would add a table read and nothing more.

## Consequences

- Every bet and every deposit reads one more row; the soak of 11c read it about 15 000 times a run, and `PlaceBet` p99 in the service was 16.3 and 10.2 ms on the branch against 10.8 and 10.0 on `main`.
- A change of the settings applies to the next request; a bet in flight keeps what it read.
- A brand without a row behaves as before, so an old stand needs nothing; the run of the soak gives its brand settings through `PUT /admin/brand`, so that every bet of the run reads them.
- A bet settled by hand keeps its outcome whatever the feed says later; settlement-service still records each new result, and the skipped settlements are counted by `settlement_skipped_total{reason="manual"}`.
- The open route reaches the database of the wallet, bounded by `BFF_OPEN_WALLET_MAX_IN_FLIGHT`.
