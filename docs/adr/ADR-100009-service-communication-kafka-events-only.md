---
class: decision
id: ADR-100009
title: "Service communication: Kafka events only"
status: accepted
date: "2026-12-10"
scope: [events]
canon: RULE-NO-DOMAIN-CALLS
---

# ADR-100009. Service communication: Kafka events only

## Context

Pocketbook is seven services: the BFF at the entrance, five domain services in the core and realtime-service in the outer contour (MEC-SERVICES). The project rests on one rule: money and events are neither lost nor duplicated, whatever fails, and the rule has to hold under load. How the services reach each other decides what the failure of one does to the others. Canon fixed the answer before the first line of code (MEC-ARCH-RULES, the row "Связь сервисов"). It is recorded at RM-0004, the stage that builds the one road an event takes: the outbox, the inbox and the Kafka wrapper.

## Decision

**Between domain services there are only Kafka events** (RULE-NO-DOMAIN-CALLS). No domain service calls another, by gRPC or by any other request, and none reads the tables of another. A service publishes facts about itself and the others react to them; there are no commands between services (MEC-KAFKA).

**gRPC reaches a service only from the BFF** (RULE-BFF-ONLY). The BFF takes the REST requests, checks the token and the role and calls wallet-service or player-service; what belongs to the request it brings in the call (RULE-BFF-BRINGS-REQUEST-DATA). The BFF itself neither reads nor publishes events (RULE-BFF-NO-KAFKA).

| From | To | Allowed |
| --- | --- | --- |
| Client | BFF | REST |
| BFF | Domain service | gRPC |
| Domain service | Domain service | Kafka events, no call |
| Core | realtime-service | Kafka events; the core neither calls it nor waits for it (RULE-CORE-AND-OUTER) |

**What a service needs of another it keeps as a projection** (RULE-PROJECTIONS, MEC-PROJECTIONS): a copy fed by events, with only the fields it needs, applied only when the version of the event is greater. wallet-service keeps the line and the status and limits of a player; settlement-service keeps the accepted bets.

**The decision about money does not cross a service** (RULE-HOT-PATH-ONE-TX). wallet-service checks a bet against its own projections and writes the bet, the hold and the events by one transaction, with no network call; Kafka starts after the answer to the client.

**Three things hold the rule.**

- The import linter fails CI when a service imports the `internal/` of another service, one rule per service, and when the BFF imports a Kafka client (PRA-ENG-BOUNDARIES, ADR-100001).
- The network: in kind a NetworkPolicy lets only the BFF reach the gRPC of a domain service (MEC-INFRA); it comes with RM-0011.
- The database: the role of a service has rights on its own schemas only, so reading the tables of another service is no way round (ADR-100007).

## Rejected options

- **Synchronous calls between domain services.** Failures cascade: accepting a bet would wait for every service on its path, a slow or stopped one would slow or stop the bets, and the latency of a request would be the sum of the path. A change in two services would need a distributed transaction, or a compensation for every half that went through alone. Every call would need a timeout, retries and idempotency of its own.
- **The BFF orchestrating the services**: one call to check a bet, one to hold the money, one to store it. The rules of accepting a bet would move to the entrance, and a failure between two calls would leave a hold without a bet. Canon keeps business rules out of the BFF and the acceptance of a bet in wallet-service (MEC-ARCH-RULES, the row "Горячий путь").
- **Reading the tables of another service.** No call, but the same coupling hidden in SQL: the tables of one service become the contract of another (ADR-100007).

## Consequences

- **Consistency is eventual.** A service sees a change of another once the event has arrived and been applied, so a projection is always a little behind its owner. The client has its answer before settlement-service knows of the bet. A rule of acceptance decides what to do with a lag: wallet-service refuses a bet on a market whose line is behind (MEC-PROJECTIONS).
- **Money is never projected.** Whatever needs strict consistency stays with its owner: only the wallet checks that a balance is enough.
- **Events are delivered at least once and not in one order across keys.** A service that publishes needs the outbox; a handler needs the inbox or, for a projection, the condition on the version, which drops a repeated and a late event alike (ADR-100008). The envelope of every event has `entity_version` (ADR-100005).
- **A service cannot ask another a question.** What it needs is in a projection of its own or comes in the call from the BFF. A new need is a new field or event and a projection: more work than a call, and one more copy to keep, to reconcile and to rebuild.
- **A flow across services has no call stack.** It is followed by the trace: the outbox stores it with the event, and the Kafka message carries it on.
- **Kafka is on the road of everything but the transaction of a bet.** With Kafka away that transaction can still commit and its events wait in the outbox, but settlement stops, the projections fall behind, and bets on a stale line are refused.
- **What nothing checks yet.** The linter looks at the imports of `internal/`. It does not stop a domain service from using the generated gRPC client of another: the generated contracts are shared by all services. The NetworkPolicy stops that call, and it comes with RM-0011 (DEC-100017); on the compose stand nothing does. The rule between services has no fixture that proves the linter rejects a violation (PRA-ENG-BOUNDARIES). Today only wallet-service has code, and no gRPC server exists before RM-0005.
