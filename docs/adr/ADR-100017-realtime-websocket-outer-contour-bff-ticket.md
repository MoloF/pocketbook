---
class: decision
id: ADR-100017
title: "realtime-service: WebSocket, outside the core, entry by a BFF ticket"
status: accepted
date: "2026-12-11"
scope: [edge]
canon: MEC-REALTIME
---

# ADR-100017. realtime-service: WebSocket, outside the core, entry by a BFF ticket

## Context

Stage 8 (RM-0008) brings realtime-service, the one service of the outer contour (MEC-CONTOURS): it shows a client the line and the client's own events without polling, and the core must neither call it nor wait for it (RULE-CORE-AND-OUTER). A betting client changes the set of events and markets it watches all the time. Clients sign in at BFF with Keycloak tokens, and only BFF knows users, roles and rights (RULE-BFF-ONLY, RULE-RBAC-IN-BFF, ADR-100016). The owner's rule gives every consumer of a shared resource its own explicit limits on each layer. DEC-100090 already settled the hub: one per instance, a delta encoded once, collapsing in the queue of a client, 1001 at the stop.

## Decision

**WebSocket, not SSE.** A client sends three commands, `subscribe`, `unsubscribe` and `ping`; anything else, a binary frame or a frame above the limit closes the connection with 1008, so requests do not move into the socket, and every action stays a REST request to BFF. Changing a subscription is one command on a connection already checked: one entry in the subscribers of a topic and one snapshot. The library is coder/websocket.

**A service of the outer contour that writes nowhere.** It reads `line.odds`, `bet.events` and `wallet.events` and nothing else: no producer, no database, no Redis, no gRPC, held by the import linter. Every instance keeps the line in memory, read from the compacted `line.odds` at each start by a consumer group of its own that commits nothing, up to the ends the partitions had at start; until then `/healthz` and every handshake answer 503. The personal events come from another such group, from the moment of start: they are hints to read the state again through BFF, not records.

**Entry by a short ticket of BFF.** A client takes a ticket from BFF, `POST /realtime/ticket`: `pkg/ticket`, HMAC-SHA256 with `REALTIME_TICKET_KEY`, which the two services share, good for 30 s, with `player_id`, `brand_id` and the expiry of the access token (ADR-100016). realtime-service checks the signature, both expiries and `Origin` before the upgrade, and knows no Keycloak and no roles. It closes the connection with 1000 when the token's expiry comes, so a connection never outlives the token it was opened with. The access token never travels in the connection address.

**Snapshot, then deltas; a bounded queue; the slow client goes.** A subscription gets `ack` and a snapshot of each new topic, then deltas with the topic's `seq`. A delta carries the whole state of its selections, so a newer delta of the same selection replaces one still waiting in the queue; the `seq` may jump then, and a client takes any delta above the last one it had. A full queue closes the client with 1013, and nothing under the hub's lock waits for a client.

**No dead-letter topic.** A message the service cannot use is skipped, counted and logged without its body.

**Limits of its own on every layer.** 1000 connections an instance (503 beyond); per connection 200 topics, a message of 4 KB, 10 commands a second with a burst of 20, a queue of 256 messages, 5 s to write one, a ping every 30 s; two Kafka clients with fetches of 256 KiB; the stop within `REALTIME_SHUTDOWN_TIMEOUT`. Each is a `REALTIME_*` variable.

## Rejected options

- **SSE.** Every change of the filter is a new connection: a new ticket, a new routing decision at the entry, snapshots of every topic instead of one, and updates lost between the close and the open. Right where the set of channels is given once.
- **The access token in the connection address.** Addresses land in the logs of proxies and in the history of a browser; the ticket lives 30 s.
- **Checking Keycloak tokens in realtime-service.** A second place that knows keys, tokens and roles, against RULE-RBAC-IN-BFF.
- **A single-use ticket.** A store of used tickets, Redis or a database, for a string that lives 30 s.
- **A reliable feed**: PostgreSQL as the source with a `seq` cursor, Redis Pub/Sub, a composite `Last-Event-ID`, a `reset` frame. Nothing the project sends must not be lost.
- **Groups that commit, or one group for all instances.** After a restart a batch of stale hints; one group would give each instance a part of the partitions, while each needs the whole line.
- **A dead-letter topic, as the line reader of wallet-service has.** A producer in realtime-service, two more topics, and each bad message written and alerted once per instance.
- **One shared reader of the compacted topic in `pkg/` now.** It changes the hot path of wallet-service and line-service and needs their soak in this stage; a third copy instead.
- **Joining deltas into one frame per tick.** No `seq` gaps, for up to a tick of delay on every delta and a protocol without "one message, one frame" (DEC-100090).
- **Close codes of its own, 4000 and up.** One more table; the standard codes 1000, 1001, 1008 and 1013 name every case.

## Consequences

- realtime-service has no Redis user, no pool and no PostgreSQL role; the pools of the shared Redis still add up to 15 of 28.
- A ticket is not single-use: within its 30 s it opens a connection again. Nothing remembers used tickets; the short life is the guard.
- A bad message is seen only as `realtime_messages_skipped_total` and a log line; the soak judges it at 0.
- A personal event reaches only the connections of its player and brand open at the moment; after a reconnect the client reads its bets and balance through BFF.
- Every start reads the whole compacted `line.odds`, as wallet-service and line-service do (ADR-100014); the soak judges the time.
- Three copies of the reader of the compacted topic: wallet-service, line-service, realtime-service. Moving it into `pkg/` is a task of its own.
- The service scales by instances: a client reconnects to any and subscribes again; its snapshots are fresh.
- The limits are starting values, held by the soak through BFF with WebSocket clients and probes.
