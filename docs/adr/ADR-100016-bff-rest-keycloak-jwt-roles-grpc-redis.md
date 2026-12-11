---
class: decision
id: ADR-100016
title: "BFF: REST in, gRPC out, Keycloak tokens checked in memory, the shared Redis for the catalog and rate limits"
status: accepted
date: "2026-12-11"
scope: [edge]
canon: MEC-BFF
---

# ADR-100016. BFF: REST in, gRPC out, Keycloak tokens checked in memory, the shared Redis for the catalog and rate limits

## Context

Stage 7 (RM-0007) brings BFF: the only entry for requests (RULE-BFF-ONLY) and the only place that knows users, roles and rights (RULE-RBAC-IN-BFF). The fixed decisions of MEC-ARCH-RULES give it REST, the check of Keycloak JWTs and roles, gRPC and Redis, and keep Kafka, business rules and a balance cache out of it (RULE-BFF-NO-KAFKA). MEC-BFF chose Keycloak. Open were: where the player and the brand come from, how the keys are held, the order of the checks, the REST code of each wallet answer, the limits of each layer (the owner's rule: every consumer of a shared resource has its own explicit limits) and the ticket for realtime-service. Redis is one, with common limits, by the owner's choice (DEC-100116). The owner settled the rest in DEC-100121, DEC-100122, DEC-100125 and DEC-100126; this record gathers them.

## Decision

**Keycloak is the identity provider.** It issues JWTs; a brand is an Organization in one realm; the roles are the realm roles `player`, `support`, `finance` and `admin`. Keycloak is Apache 2.0 and has organizations; the comparison is in MEC-BFF. The stand imports its realm from a file in the repository whose passwords and secrets are placeholders filled from `.env` (MEC-INFRA).

**Who and which brand: from the verified token only.** `player_id` is `sub`; `brand_id` is the id of the one organization the user belongs to; a token with none or two gets 403 on every operation but the catalog, which any valid token reads. No path, body or header can name another player or brand.

**Keys in memory, refreshed by BFF's own loop.** BFF reads the JWKS once at start, before it serves: if the realm's keys cannot be read, or it has none, the start ends with an error and the process exits. A loop then refreshes them every 5 minutes and keeps the old set when a refresh fails, so a running BFF always has keys. go-oidc checks the RS256 signature against the keys for signatures in that set, the expiry, the issuer and the audience `pocketbook-bff`. A token signed by a key not in memory gets 401, and BFF does not go to Keycloak for it.

**A fixed order of checks.** The in-flight limit (`BFF_MAX_IN_FLIGHT`, 503 beyond it), the token (401), the right of the role from the table "role → operations" (403), the rate limit (429), then the request itself. The in-flight limit comes first, so it also shields the token check. The rate limit comes after the right, so a request without a valid token or right spends no one's quota, and the counter is keyed by a verified `player_id`.

**The rate limit: a one-second window in the shared Redis, failing open.** `INCR` and `PEXPIRE` of `ratelimit:<player_id>:<second>` in one `MULTI`, 20 requests a second. BFF connects as its own ACL user, which reads `catalog:*` and writes only `ratelimit:*`, with its own pool summed against `maxclients` (DEC-100116); pipelines and transactions run inside that pool (DEC-100126). When Redis fails, the limit lets the request through with a log line and a metric, and the catalog answers 503: no money lives in Redis, so the bet path does not depend on it.

**gRPC to wallet-service with a deadline, and a REST code for each answer.** Every call carries BFF's own deadline (`BFF_WALLET_TIMEOUT`, 5 s) and the trace context in its metadata. An accepted bet is 201; a refusal by rule is 422 with its code; `FAILED_PRECONDITION` is 422 `IDEMPOTENCY_KEY_REUSED`; `ABORTED` 409; `INVALID_ARGUMENT` 400; `NOT_FOUND` 404; `UNAVAILABLE` 503; `DEADLINE_EXCEEDED` 504. Amounts and odds are decimal strings in JSON. The text of a gRPC status never reaches the client: each code has a constant message. The limit in Redis and the call of the wallet run under `BFF_WRITE_TIMEOUT` less 500 ms, and the body is read within `BFF_READ_TIMEOUT`, which the start holds shorter than that, so a 504 still reaches the client. The import linter keeps Kafka and PostgreSQL clients out of BFF.

**Each request starts a trace of its own.** BFF drops the client's `traceparent` and `tracestate`; its call of the wallet carries BFF's span on, down to the ledger.

**The realtime ticket: a short HMAC string of BFF's own.** `pkg/ticket` makes `v1.<payload>.<signature>`: `player_id`, `brand_id`, an expiry 30 s ahead and the expiry of the access token, signed by HMAC-SHA256 with `REALTIME_TICKET_KEY` from `.env`, 32 bytes at least. realtime-service verifies it with the same package (MEC-REALTIME).

## Rejected options

- **go-oidc's remote key set**, which fetches keys when it meets an unknown `kid`. Less code, but anyone can make BFF call Keycloak on the hot path by sending such tokens.
- **Token introspection at Keycloak on each request.** A revoked token stops at once, for a network call and Keycloak's availability on every request.
- **Rights in Keycloak's authorization services.** The policies would live in Keycloak's configuration instead of reviewed code, and each decision costs a call.
- **The brand by the organization's alias.** Readable, but it needs a second map from alias to id, and an alias can be renamed.
- **The rate limit before the token check.** It would count anonymous floods, but its key would be an unverified `sub`: a forged token spends a real player's quota.
- **A rate limit that fails closed.** A Redis failure would stop bets, though no money lives in Redis.
- **A rate limit in each BFF's memory.** No Redis on the path, but the limit multiplies by the replicas BFF scales with (MEC-SCALING) and resets on a restart.
- **A sliding window or a token bucket in Lua.** Smoother at the edge of a window, for `EVAL` among the ACL user's commands and a script to test. A fixed window lets through at most twice the limit around one boundary, which is acceptable here.
- **429 for the in-flight limit too.** One code for two causes: 429 says the client sent too much, while the in-flight limit is BFF's own overload, which 503 names.
- **A Redis of BFF's own.** It isolates BFF's memory and connections, for one more container, its users and checks now; rejected by the owner (DEC-100116).
- **A JWT (HS256) as the ticket.** A standard format, for a library doing what a few dozen lines do; the ticket never leaves BFF and realtime-service.
- **A refusal by rule as 200.** The client would read the body to tell an accepted bet from a refused one.
- **Continuing the client's trace.** One trace from the browser, but the client would choose the trace_id of BFF and the services behind it, and so the traces the Collector keeps.
- **Timeouts that add up to the write timeout.** Would break today's defaults (5 + 1 + 5 s against 10 s) and still not cover a step added later; one deadline per request does.

## Consequences

- A token is honoured until its expiry: blocking a player or logging out takes effect then. Money is still guarded by wallet-service, which refuses a blocked player (`PLAYER_BLOCKED`).
- A new Keycloak key must be in the JWKS at least one refresh interval before it signs; its tokens get 401 until then.
- Requests without a valid token are not rate-limited per client; the in-flight limit and the cost of a signature check in memory bound them.
- While Redis is down, nobody is rate-limited; the metric shows it. Until Redis is scaled, the catalog and the counters share one memory and one connection limit (DEC-100116).
- A ticket is not single-use: within its 30 s it opens a connection again. realtime-service knows no Redis to remember used tickets; the short life is the guard.
- The limits are starting values; the soak through BFF checks them.
- Profile, KYC and the void of a bet reach BFF on their stages (RM-0010, RM-0009).
