---
class: decision
id: ADR-100026
title: "Typed entity ids and money values"
status: accepted
date: "2026-12-18"
scope: [platform]
canon: MEC-PACKAGES
links:
  amends: [ADR-100025]
---

# ADR-100026. Typed entity ids and money values

## Context

Stage 12 (ADR-100025) gave every service its layers; the values that cross them stayed bare. Production code on `main` names `uuid.UUID` 269 times in 61 files: a brand, a player, a bet, a selection, a market, a match, a ledger operation and the envelope of a Kafka event share one type, and a call with two of them swapped compiles. One name makes it worse: the contracts call a match `event_id` (MEC-CONTRACTS), while `EventID` in settlement-service is the id of an event's envelope, the one inbox deduplicates by. Money has the same gap. `pkg/money.Amount` holds every sum (DEC-100059), but the currency travels beside it as a bare `string` in some forty declarations across a dozen packages, with its 1 to 8 byte check written four times (betting, ledger, settle, profile); and odds are an `Amount` too, so `Payout(outcome, stake, odds)` in betting and `settle.Bet{Stake, Odds}` take two values of one type that swap silently. The owner asked for the compiler to catch these mix-ups with no change of behaviour.

## Decision

**Entity ids: `pkg/ids`, one file** (DEC-100210). `BrandID`, `PlayerID`, `BetID`, `SelectionID`, `MarketID`, `MatchID` (the match; `event_id` in proto), `OperationID` (a ledger operation) and `EventID` (the id of an event's envelope). Each is `struct{ uuid.UUID }`: `String`, `MarshalText`, `Value` and `Scan` come by embedding, so errors, logs, ledger keys, idempotency hashes and protobuf strings stay byte for byte the same, while one entity's id in another's place does not compile. sqlc and pgx are untouched: `store/` converts at the boundary, `id.UUID` into query parameters and `ids.BetID{UUID: row.ID}` out of rows. Parsing a string stays with each service's transport (DEC-100198), which only wraps the result. BFF, realtime-service and `pkg/ticket` hold ids as strings they never parse, and stay as they are. `uuid.UUID` stays in sqlc rows, in unexported code and in `pkg/{outbox,inbox,pagetoken}`.

**Money values: three types beside `Amount` in `pkg/money`** (DEC-100211).

- `Currency`: `ParseCurrency` accepts 1 to 8 bytes of text with no NUL byte, one copy instead of four. Whether a brand enables the currency and how many decimals it takes stays with the scenario, which has the data.
- `Money`: an amount and its currency; `New` rejects an empty currency. One amount with its own currency travels as `Money`; several amounts of one currency, such as a balance or a payout beside a stake, travel as one `Currency` beside `Amount`s.
- `Odds`: `ParseOdds` requires a decimal above 1, and `MulTrunc` multiplies an `Amount` by `Odds` only.

sqlc column overrides give the odds and currency columns `Odds` and `Currency`, as `numeric` gets `Amount`. Strings of events, answers and idempotency hashes stay the same: `Odds.String` is `Amount.String`. The types are taken by wallet-service and settlement-service, and the currency by player-service. line-service, realtime-service, BFF and feed-simulator keep odds in their own notation: the line writes "1.90", the type would print "1.9".

**This amends ADR-100025:** a domain package imports `pkg/ids` as it imports `pkg/money`; the rest of its list stands.

**Fences.** `tools/codestyle` in `make style` rejects an exported declaration under `internal/`, sqlc's generated code aside, that names `uuid.UUID`; the fixture `testdata/typedids` in `make lint` proves that a swapped id does not compile (PRA-STYLE-TYPES). The glossary MEC-GLOSSARY maps each spec term to its name in code, and `tools/codestyle` rejects a name it cannot find.

## Rejected options

- **Id types in each service's domain.** `ledger` does not import `betting`, so wallet-service would hold two copies of every id and convert on each ledger call; the same declarations in five services are the repetition dupl exists to catch.
- **sqlc overrides per column for ids.** About 50 entries in four `sqlc.yaml`; the types would encode themselves in pgx, which changes the encoding on the hot path; and the conversions between sqlc rows of one shape break.
- **`type BetID uuid.UUID`, without embedding.** `String` and `MarshalText` written by hand for every type, or errors and logs print a byte array; again a repetition for dupl.
- **`Currency` and `Odds` without `Money`.** Fewer edits, but an amount and its currency keep travelling apart, which is what the work set out to end.
- **`Odds` in line-service too.** The line's odds would turn from "1.90" to "1.9" in `line.odds`, the catalog and the realtime clients: a change of behaviour.
- **A package of its own for odds.** One more import for the domain and a second home for decimal arithmetic.

## Consequences

- A bet's id in a player's place, a stake in the place of odds, a match in the place of an envelope: each is a compile error.
- Proto, migrations, routes, metric names, log lines and idempotency hashes do not change; golden hashes taken on `main` before the change prove it, with the tests, e2e and paired soaks against `main`.
- The currency check lives in one place, `money.ParseCurrency`.
- A store converts ids by hand at the boundary: there, not in the compiler, a wrong id could still slip through, and review holds it.
- The glossary names the new types only once their code is on `main`.
