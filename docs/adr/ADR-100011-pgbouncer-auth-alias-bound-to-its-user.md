---
class: decision
id: ADR-100011
title: "PgBouncer authentication: every alias bound to its own user by pg_hba.conf"
status: accepted
date: "2026-12-11"
scope: [platform]
canon: MEC-INFRA
links:
  amends: [ADR-100010]
---

# ADR-100011. PgBouncer authentication: every alias bound to its own user by pg_hba.conf

## Context

ADR-100010 has PgBouncer check passwords by `scram-sha-256` against an auth file its container builds from the environment. That checks who a client is, not which alias it may ask for: any user with a password could connect to any alias. PgBouncer keeps a pool for every alias and user, so a user that asked for the alias of another service got a pool there and used up the client and server limits of that alias, which belong to the other service. A wrong connection string of one service, an alias name copied from another, would then starve a service it has nothing to do with. And the check of the stand files could not tell whose an alias is, so it could not hold the aliases of a role inside the limits of that role (RULE-CONNECTION-LIMITS-PER-ROLE).

## Decision

**`auth_type = hba`.** `pg_hba.conf` names, for every alias, the one user that may ask for it, by name, with the method `scram-sha-256`. On the stand the aliases `wallet` and `wallet_load` belong to the user `wallet`, and the console `pgbouncer` to `pgbouncer_stats`. A user that asks for an alias that is not its own matches no line, and PgBouncer 1.26.1 refuses it: "no authentication method is found". No line names `all`, `sameuser` or a file of names: they would open an alias to users nobody wrote down.

**The passwords stay where ADR-100010 put them.** The SCRAM secrets are in the auth file that `start.sh` writes from the environment of the container; `pg_hba.conf` decides only who may ask for what. No new role and no `auth_query`.

**The check follows the binding.** A test of `pkg/standtest` reads `pg_hba.conf` with the other files of the stand and fails when an alias belongs to no user or to more than one; when a line names `all`, a database that is no alias, the console for an account that is not the console's, or a method other than `scram-sha-256`; and when `auth_type` is not `hba`. Since every alias has one owner, the test sums the aliases of every user against the limits of that user: their server pools against `max_user_connections`, their clients against `max_user_client_connections`.

The PgBouncer of the tests uses the same file with one line more, which lets the role of the service in to the databases `test_N` through the alias `*` the tests add.

This record adds the binding to ADR-100010 and changes nothing else in it.

## Rejected options

- **`auth_type = scram-sha-256` alone**, as ADR-100010 wrote. One file less, but any user could ask for any alias: the clients and server connections of one service would be open to a wrong connection string of another, and the sums per user could not be checked.
- **Lines for `all` users or `sameuser`.** Fewer lines, but an alias is open to users nobody wrote down, and the file no longer says whose an alias is.

## Consequences

- A new service brings its line of `pg_hba.conf` together with its alias and its limits; without it PgBouncer refuses its role.
- A wrong connection string fails at once, with a refusal of PgBouncer, instead of taking the connections of another service.
- One more file of the stand, read by the PgBouncer container and by the test.
