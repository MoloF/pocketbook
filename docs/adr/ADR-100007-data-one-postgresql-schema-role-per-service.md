---
class: decision
id: ADR-100007
title: "Data: one PostgreSQL, a schema and a role per service"
status: accepted
date: "2026-12-10"
scope: [platform]
canon: MEC-SERVICES
---

# ADR-100007. Data: one PostgreSQL, a schema and a role per service

## Context

Domain services never call each other and never read each other's data: they exchange events, and what a service needs of another it keeps as a projection of its own (RULE-NO-DOMAIN-CALLS, RULE-PROJECTIONS). The data of a service therefore has to be closed to the others, and a service has to be movable to a database of its own later. The stand must still run on one laptop, and the owner wants the project simple enough to explain every file of it.

## Decision

**One PostgreSQL instance, and every service with data has its own schemas** (RULE-SCHEMA-PER-SERVICE): `wallet` and `bet` for wallet-service, `settlement` for settlement-service, `player` for player-service. No query names a table of another service.

**A service has one role** (DEC-100063). The role owns the schemas of the service and may do anything inside them; the migrations of the service run under it and the service connects with it, by one connection string with one password. Outside its schemas the role has nothing: no other schema lets it in, and it can create neither a schema nor a table in `public`.

**The stand creates the roles and the schemas, not a migration** (DEC-100022). The init script of the PostgreSQL container does it once, under the account of the stand, which is used for nothing else. No migration names a role.

**Migrations are goose files, one directory and one history per service**, recorded in `<service>.goose_db_version` (DEC-100012). `make up` applies them, and a second `make migrate` applies nothing; CI applies them from nothing and, for a pull request, on top of those of `main` (DEC-100076).

**The connection string is a required variable with no default in the code**: it holds a password, and a password is not written in the code, not even the one of the local stand (DEC-100060). It reaches the tools through the environment, never a command line, and never a log line or an error.

**The queries of a service are compiled by sqlc from one configuration per service**, which knows only the tables of that service: a query into the schema of another service does not compile. The generated code is not kept in git and is written by the same step as the code of the contracts (DEC-100070).

At this stage one service has a database: wallet-service, with the role `wallet` and the schema `wallet`.

## Rejected options

- **A database instance per service.** Several servers on a laptop and in CI for no gain yet: with a schema and a connection string of its own, a service moves to another instance by changing that string.
- **Two roles per service**: one with the right to change the structure for the migrations, and one for the service that can only read and insert, with the right to update the ledger entries revoked. The service could then not change an entry even by a bug. The price was two accounts for every service, default privileges and revokes in the migrations, and the name of a role in a merged migration for ever. The owner chose one role: the project is a learning one and has to stay simple (DEC-100063).
- **A trigger that forbids changing an entry for any role.** A function and two triggers in the first migration. It can be added later by a migration of its own, if the protection is wanted in the database.
- **The schema created by a migration.** goose creates its table of versions in the schema before it applies anything, so the schema has to be there first (DEC-100022).
- **A default connection string with the local password in the code.** The service would start with no setup, but a password would sit in a struct tag of a public repository and be copied by the next six services (DEC-100060).
- **Keeping the generated query code in git.** The same choice the owner refused for the contracts: generated lines in every pull request and a regeneration committed with every change of a query (DEC-100070).

## Consequences

- The rule "entries are only added" is held by the code and the tests of the ledger, not by rights: the role owns the tables and could change a row (ADR-100006).
- wallet-service gets its second schema, `bet`, at stage 5 under the same role `wallet`: a bet and its hold are written by one transaction.
- The service does not start without its connection string and does not build before the generation. `make test`, `make lint`, `make proto` and `make load` generate first; running the service by hand needs the generation and the local values in its environment, and the README shows how.
- sqlc reads the migrations, which create no schema, so a one-line file next to its configuration creates the schema for sqlc alone (DEC-100071).
- The tests use a real PostgreSQL built the same way: the init script of the stand, then the migrations under the role of the service, in a container of the image the stand uses (DEC-100084).
- In kind the migration job runs under the same role of the service; there is no separate role that may change the structure (DEC-100063).
- A role is created only when the data directory of the stand is empty. The stand keeps no data, so that is every `make up` after a `make down`.
