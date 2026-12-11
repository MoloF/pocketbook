---
class: decision
id: ADR-100018
title: "realtime-service: personal events start at the partition ends taken at start; one readiness for /healthz and the handshake"
status: accepted
date: "2026-12-12"
scope: [edge]
canon: MEC-REALTIME
links:
  amends: [ADR-100017]
---

# ADR-100018. realtime-service: personal events start at the partition ends taken at start; one readiness for /healthz and the handshake

## Context

ADR-100017 has the personal events read by a group of their own "from the moment of start", and `/healthz` and every handshake answer 503 until the line is read back. The start was taken by time: the group began at the first message whose timestamp came after the start. A timestamp is the producer's clock, so a message written while the group joined could fall before it and be lost. A group that lost its membership and got its partitions again began at that time once more and sent every event since the start again. And an instance let clients in before its reader knew where the personal events start, so an event written in that moment could miss a client already connected. The owner decided the three (DEC-100132, DEC-100133, DEC-100134).

## Decision

**The personal events start at the ends taken at start, by offset** (DEC-100132). Before it reads, the reader asks Kafka for the ends of every partition of `bet.events` and `wallet.events`, again until it answers, and its group starts each partition it gets exactly there. A partition made after the start is read from its beginning. Everything written after the ends were taken is read, however long the group takes to join and whatever clock a producer has.

**After a lost membership the reader goes on where it stopped** (DEC-100133). It keeps, for each partition, the offset after the last message it handed on, and starts a partition it gets again from the larger of that and the end at start.

**One readiness for `/healthz` and the handshake** (DEC-100134): the line read back up to the ends taken at start, and the ends of the personal topics taken. Until both, `/healthz` and every handshake answer 503.

The rest of ADR-100017 stands.

## Rejected options

- **The start by time**, as before. No request to Kafka at start, but the start rests on the producers' clocks, and an event written during the join can fall before it.
- **A regained partition from the end at start again, or from its end at that moment.** The first sends a player every event since the start again; the second loses the events written during the outage.
- **Readiness of the line only.** The instance would take clients before it knows where its personal events start.

## Consequences

- The events of the last fetch before a lost membership may come twice. A personal event is a hint to read the state again through BFF, so a second one does no harm.
- While the ends of the personal topics cannot be taken, because the topics are missing or Kafka does not answer, the instance takes no client, not even for the line; the stand declares the topics before the services start.
- `realtime_handshakes_refused_total{status="503"}` counts an instance not ready yet, full or stopping.
