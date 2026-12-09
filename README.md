# Pocketbook

A bet acceptance and settlement core in Go. The project rests on one rule: money and
events are neither lost nor duplicated, whatever fails.

**Status: planning.** No service runs yet. The repository holds the specification and an
eleven-stage plan; each stage lands as one pull request with its acceptance criteria
checked in CI.

## What it will be

Seven services in one Go module: `bff`, `wallet`, `settlement`, `line`, `player` and
`feed-simulator` in the core, `realtime` in the outer contour. They share one PostgreSQL
instance with a schema per service, talk to each other only through Kafka events, and are
reached from outside only through the BFF.

The guarantees come from six mechanisms that work only together: a double-entry ledger, a
transactional outbox, idempotency keys with a consumer inbox, bet status as a projection
of latches, Kafka as the log, and observability with PII isolation.

## Where things are

| Path | What |
| --- | --- |
| `docs/spec/` | How the system works: domains and mechanisms (in Russian) |
| `docs/features/` | The plan: stages `RM-0001` to `RM-0011` with acceptance criteria (in Russian) |
| `docs/adr/` | Architecture decision records |
| `docs/index.md` | Generated index of the documentation |
| `specengine.toml` | Schema of the documentation, checked by `spec check` |

## Plan

| Stage | Result |
| --- | --- |
| 1. Skeleton and observability | Local stand in one command; an empty service with health, metrics and traces; CI |
| 2. Contracts | gRPC and Kafka event contracts in `proto/`, breaking changes fail CI |
| 3. Ledger | Double-entry ledger with property and concurrency tests |
| 4. Shared packages | Outbox, inbox and the Kafka consumer with per-key ordering |
| 5. Bet placement | A bet, its hold and its events in one transaction |
| 6. Feed and line | Feed simulator and the line service |
| 7. BFF | REST, Keycloak JWT and roles; a bet travels from REST to a ledger entry |
| 8. Realtime | WebSocket push of odds and personal events |
| 9. Settlement | Settlement in batches, re-settlement by signed deltas |
| 10. Player and PII | Field encryption, blind index, crypto-shredding, a canary test |
| 11. Stand and proof | Full stand in kind through Terraform, dashboards, alerts, load report, failure scenarios |
