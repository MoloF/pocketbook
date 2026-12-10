---
class: decision
id: ADR-100010
title: "Data: PgBouncer in transaction mode, connection limits per role on every layer"
status: accepted
date: "2026-12-10"
scope: [platform]
canon: MEC-ARCH-RULES
---

# ADR-100010. Data: PgBouncer in transaction mode, connection limits per role on every layer

## Context

Every service with data reaches the one PostgreSQL instance under a role of its own (ADR-100007). Until now it connected directly with the driver's default pool, and no layer limited its connections: the role had no `CONNECTION LIMIT`, and `max_connections` was the default. The soak program opens up to 48 connections under the role `wallet`, beside the service and with nothing between them. The owner made PgBouncer mandatory and put it on the stand right after stage 4, before bets bring the first real flow of queries (DEC-100100). He set two rules for it: every service, role and schema has its own limits, written explicitly from the start, so that service A can never starve service B; and the pooler works in transaction mode only.

## Decision

**Services reach PostgreSQL only through PgBouncer, in transaction mode** (RULE-TRANSACTION-POOLING). `pool_mode=transaction` is set globally, on every alias and on every user, and a check rejects any other mode. A server connection belongs to a client for one transaction only, so the code keeps no session state: no session `SET`, no session advisory locks, no `LISTEN`, no temporary tables, no `WITH HOLD` cursors. A setting a role needs on every connection is set on the role (`ALTER ROLE … SET`). pgx keeps its default mode, a cache of named prepared statements, which PgBouncer carries across server connections (`max_prepared_statements`). The image is PgBouncer 1.26.1 by an exact tag: the client limits used here appeared in 1.24 and the per-user wait timeout in 1.26.

**One role and one password, two connection strings** (DEC-100106). The service connects through PgBouncer, to an alias of its own; the migrations connect directly to PostgreSQL, so goose and its DDL never run under transaction pooling. For wallet-service these are `WALLET_POSTGRES_DSN` and `WALLET_POSTGRES_MIGRATE_DSN`, both required and with no default in the code (DEC-100060). PgBouncer checks passwords by `scram-sha-256` against an auth file its container builds from the environment at start: no new role.

**The unit of a limit is the role of a service, limited on every layer** (DEC-100105, RULE-CONNECTION-LIMITS-PER-ROLE). PostgreSQL has no limit per schema, so the schemas of a service share the limit of its role: `wallet` and `bet` share the one of `wallet`. Every layer is set explicitly: the pool of the service per replica; the client and server connections of its alias in PgBouncer, and of its user across aliases; the role's `CONNECTION LIMIT` in PostgreSQL, its server pools plus two for the migrations. There is no shared reserve: `reserve_pool_size` is 0 everywhere and the stand has no catch-all alias `*`. The role limits add up to less than `max_connections` minus the superuser's reserve, with room left for the administrator. A client over its limit waits in its own queue and gets an error after `query_wait_timeout`; it never takes a connection of another role. The numbers live in MEC-INFRA; a test of the stand files rejects a role, an alias or a user without a limit, and CI checks the running stand.

**Every client of a role gets its own pool.** The soak program runs under the role `wallet` but through an alias of its own, `wallet_load`, with its own limits, so the load cannot take the connections of the service (DEC-100107).

**Tests go through the pooler too** (DEC-100107). `pkg/standtest` starts PgBouncer of the stand's image beside PostgreSQL: the code under test connects through it, the migrations and the administrator directly. An integration test proves the isolation: one role holds all its connections in open transactions, and another is answered without a wait.

This record replaces one part of ADR-100007 and of DEC-100063: "one connection string with one password" becomes one password and two strings. The rest of both stands. It extends DEC-100084: the code under test connects through the pooler.

## Rejected options

- **A role per schema**, to limit literally per schema. The bet and its hold could no longer be written by one transaction (RULE-HOT-PATH-ONE-TX), and it undoes one role per service (DEC-100063).
- **Limits only in PgBouncer.** No change to the database, but the migrations and any direct connection would have no limit at all.
- **One string through the pooler for everything.** Canon would stay as it was, but goose would run in transaction mode, against DEC-100100, with a risk for DDL that runs outside a transaction.
- **Session mode.** Session state would be allowed, but a client holds a server connection for its whole life: the pooler shares nothing, and a service's pool is again its share of the database. The owner ruled for transaction mode only.
- **Statement mode.** A transaction of more than one statement is refused, and the bet, the hold and the outbox are written by one.
- **The simple protocol in pgx.** No prepared statements to carry, but every query costs more and types are encoded differently.
- **`auth_query`.** PgBouncer would read the passwords from the database, at the price of one more role, a function in the database and a limit of its own.
- **A separate role for the migrations.** Different strings and passwords, but two accounts per service; it undoes one role per service (DEC-100063).
- **Numbers later, from measurements.** The stand would run on defaults until then, against the owner's rule that limits are written from the start. The soak confirms the starting numbers instead.

## Consequences

- One more container on the stand and in every test package with a database: a second or two per run.
- One more variable per service. A new service brings its alias, its user and its role limit into the stand files and MEC-INFRA when it gets its data; the limits change only together with that table and its test.
- Code cannot use session state. A feature that needs it, a `LISTEN` for example, needs a direct connection and a new decision.
- The soak goes through PgBouncer and reports the wait for a connection per pool against a budget of its own (PRA-STAB-SOAK).
- In kind the pooler and the same limits come with the data layer of Terraform; how is decided there.
- An exporter of PgBouncer metrics for Prometheus and its dashboard are out of scope: the soak reads `SHOW POOLS` itself.
