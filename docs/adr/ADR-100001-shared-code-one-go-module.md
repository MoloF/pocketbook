---
class: decision
id: ADR-100001
rev: 2
title: "Shared code: one Go module per repository, mechanisms in pkg/, import boundaries held by the linter"
status: accepted
date: "2026-12-09"
scope: [platform]
canon: MEC-PACKAGES
---

# ADR-100001. Shared code: one Go module per repository, mechanisms in pkg/, import boundaries held by the linter

## Context

The project has seven services, and the mechanisms that keep its one rule (money and events are neither lost nor duplicated) are the same wherever they are needed: the outbox, the inbox, idempotency keys, latches, the Kafka wrapper. A second copy of such a mechanism, or two services built against two versions of it, can break the rule without a line of domain code changing.

## Decision

The repository is one Go module, `github.com/MoloF/pocketbook`, with one `go.mod` (MEC-REPOSITORY).

- **Layout.** `cmd/<service>/` is the entry point of a service, `internal/<service>/` its code, `pkg/` the code every service may import.
- **A shared mechanism is written once, in `pkg/`** (RULE-SHARED-PACKAGES, MEC-PACKAGES). Projection tables are not shared: each service writes its own.
- **Four import boundaries** (PRA-ENG-BOUNDARIES): `pkg/` does not import `internal/`; a service does not import the `internal/` of another service; `ledger` does not import `betting`; the BFF does not import a Kafka client.
- **The linter holds them.** The boundaries are `depguard` rules in `.golangci.yml`; `make lint` runs them, and a violation fails CI. With this layout the compiler does not help: a top-level `internal/` is closed to other modules, not to the packages of this one.
- **The guard is checked too.** `testdata/boundaries/` holds packages that break a boundary on purpose: one under `pkg/` that imports `internal/` and, since stage 3, one under `internal/wallet/ledger/` that imports `betting`. `make lint` fails unless the linter rejects each of them by the name of its rule. That proves the first and the third rule and that the linter runs with the project's configuration; the other two rules have no fixture.

## Rejected options

- **A module per service, or shared packages published with versions.** Services could be built against different versions of a package or of the contracts. With one module all of them are built from one commit; nothing is published and there are no version ranges to keep in step.
- **Each service brings its own outbox, inbox or idempotency.** The mechanisms the money depends on would exist in several copies, each to be tested and fixed separately.
- **A shared package for projections.** Projections are partial: a service keeps only the fields it needs, so the table and the code that applies events to it belong to the service. What the services share is the typed event contract.
- **Boundaries kept by review alone.** A forbidden import compiles and passes the tests, so only a reader would catch it.

## Consequences

- A change in `pkg/` is built and tested with every service in the same commit: `make test` is `go test -race ./...` over the whole module, and CI calls the same `make` targets (DEC-100004).
- All services share one Go version, the `go` line of `go.mod`, and one version of every dependency. Upgrading a library upgrades it for all of them at once.
- `pkg/` knows nothing about the domains, so a shared package cannot come to depend on a service.
- The linter already has a rule for each of the seven services. At the first stage only `cmd/wallet`, `internal/wallet/app` and `pkg/obs` exist: a directory appears together with its first real file (DEC-100002).
