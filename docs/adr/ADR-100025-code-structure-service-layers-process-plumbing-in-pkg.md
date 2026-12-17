---
class: decision
id: ADR-100025
title: "Code structure: layers inside a service, process plumbing in pkg/"
status: accepted
date: "2026-12-17"
scope: [platform]
canon: MEC-REPOSITORY
---

# ADR-100025. Code structure: layers inside a service, process plumbing in pkg/

## Context

The behaviour of the backend is proven by tests and soaks; its form is not. The audit of 2026-12-16 (RM-100002) counted 18,854 lines of production code in 891 functions with a median of 11 lines: the trouble is the structure, not the complexity of functions. MEC-REPOSITORY named the layout `internal/<service>/{domain,app,adapters}/`, yet six services of seven are one flat package. A gRPC method runs its whole scenario, from the protobuf request to the sqlc queries and the outbox: `place` in wallet-service is 171 lines; `Register` in player-service is 128 lines with a cognitive complexity of 44, in a file of 995 lines that also holds encryption, SQL, paging and error codes. ADR-100001 wrote the mechanisms the money depends on once, in `pkg/`; the plumbing of a process stayed with each service. About 5,300 lines of it (start, configuration, `/healthz`, shutdown, the PostgreSQL pool, the gRPC server, the reader of a compacted topic, the ticker loop under the watchdog) are written up to seven times, and the copies already drift. DEC-100002 kept a shared HTTP skeleton out "while there is one service"; there are seven. The owner settled the stage in DEC-100189.

## Decision

**Layers inside a service, as deep as the service needs.**

- `<domain>/`: types and rules. It imports the standard library, `pkg/money`, `pkg/latch`, uuid and, where a projection applies an event, the generated event types; never pgx, franz-go, grpc, net/http or go-redis, nor gRPC requests and answers.
- `app/`: the scenarios, one function per operation: the transaction (`pgx.BeginFunc`) and the calls of the domain, store, outbox, inbox and idem.
- `store/`: the sqlc queries and the translation of rows to domain types.
- `grpcapi/`, `httpapi/`, `events/`: transport. A request or a record becomes a command of a scenario, an error becomes a code; no pgx and no sqlc.
- `service.go`: Config and Validate, the wiring of the parts, Run through `pkg/svc`.

A package appears where there is something to separate: every service has its domain and its scenarios, store only with a database, transport only where requests or events come in. Dependencies go one way, transport → app → domain and store, and depguard holds both boundaries with fixtures as each service gets its packages, like the other boundaries (PRA-ENG-BOUNDARIES). The hot path stays one transaction (ADR-100012): a function is split into steps, the transaction is not.

**Process plumbing in `pkg/`, written once.** `pkg/svc` (Main: configuration, signals, the last line and the exit code; Serve: `/healthz`, `/metrics`, the servers and the background stopped in one order), `pkg/pgpool` (a pool with an explicit limit), `pkg/grpcx` (a server with the interceptor and health, start and stop, `ErrorInfo`), additions to `pkg/kafkax` (a reader in its own group without commits, from the start or the ends, readiness at the ends, `Header`, backoff), `Watchdog.Every` in `pkg/obs`, `pkg/pgcheck` (the start check of a package's tables), `pkg/pagetoken` (the page cursor), and `NewPool` and `Eventually` in `pkg/standtest`. In the services forbidigo rejects the raw constructors `signal.NotifyContext`, `pgxpool.NewWithConfig`, `grpc.NewServer` and `kadm.NewClient`. The contracts are in MEC-PACKAGES.

**What stays with the service:** its configuration and the names of its variables (DEC-100037, DEC-100097); its projections; what it does with a message it cannot read; the staged shutdown of realtime-service (DEC-100090); the pools of wallet-service and their budgets (DEC-100110, DEC-100137); the registration key of player-service (MEC-PII); the table of codes of BFF; the domain rules.

**Fences from the first day.** `make style`, the first step of `make lint`, holds the code style (PRA-ENG-CODE-STYLE): complexity thresholds, clones across packages, comments, test names and file length, each check with a fixture. The directories not yet brought to the style are listed in `STYLE_EXCEPTIONS`, one directory per entry; the list only shrinks, part by part, to nothing.

## Rejected options

- **A flat package per service, tidied up.** depguard guards packages: a boundary inside one package cannot be checked, and a scenario would keep reaching the queries.
- **An interface per layer and a dependency container.** Indirection with no second implementation; the owner would read the wiring instead of the code (PRA-ENG-SCOPE, PRA-ENG-READABLE).
- **A shared configuration in `pkg/`.** Against DEC-100097: the defaults live in the structures of the packages, and the variables appear with the service that uses a package.
- **`{domain,app,adapters}` in every service.** Packages of 100 to 300 lines for the scheme's sake: BFF is transport by nature, and four services of seven have no PostgreSQL.
- **A framework (go-kit, fx, kratos).** A dependency and its conventions for what a few hundred lines of `pkg/` do.

## Consequences

- `main.go` of a service is a call to `svc.Main`; a change of the plumbing is made once.
- The doc of each package names its layer.
- Behaviour does not change: the same contracts, migrations, variables, routes, metric names and budgets, proven part by part by the tests, e2e and paired soaks against `main`.
- New code meets the fences from its first commit; old code is listed until its part comes.
