---
class: decision
id: ADR-100008
title: "Event delivery: transactional outbox and inbox, an own relay instead of CDC"
status: accepted
date: "2026-12-10"
scope: [events]
canon: MEC-OUTBOX
---

# ADR-100008. Event delivery: transactional outbox and inbox, an own relay instead of CDC

## Context

Domain services exchange nothing but Kafka events (RULE-NO-DOMAIN-CALLS), so an event that is lost or applied twice is money that is lost or moved twice. A service cannot write to PostgreSQL and to Kafka in one step. If it publishes after the commit and the publish fails, the bet exists and settlement never learns of it; if it publishes first and the transaction rolls back, a bet that does not exist is settled (MEC-OUTBOX). Kafka itself delivers at least once: after a restart or a rebalance the messages past the last committed offset come again (MEC-KAFKA). The mechanism is written once, in `pkg/`, for every service (RULE-SHARED-PACKAGES); RM-0004 builds it.

## Decision

**An event is a row written by the transaction that makes the change.** `outbox.Add` inserts into `outbox_events` in the transaction of the caller: the event and the change commit together or not at all, and nothing is published to Kafka from a business transaction. The id of the row is the `event_id` of the envelope, and the type is read from the message itself, so the `event-type` header cannot differ from the payload (DEC-100040, DEC-100098).

**A relay of our own moves the rows to Kafka, and one relay is active per table** (DEC-100092). The lease is one row of `outbox_relay_lease`, taken and extended by a single `INSERT … ON CONFLICT DO UPDATE` that goes through only for the holder or once the lease has run out; the primary key allows one holder, and the clock of the database decides when a lease has run out. The holder remembers until when the lease is its own, counted from before it asked, and writes the row again only when less is left than a turn may take, every 3 s by default; a relay that waits only reads the row until the lease is there to take. The holder reads the head of the queue, the `pending` rows in the order of `seq`, sends the batch under a deadline through the idempotent producer of `pkg/kafkax` with `acks=all`, and marks `sent` only what Kafka confirmed. A failed send leaves the rows `pending`: the relay pauses, longer each time, and tries again, with no limit of attempts. There are no shards.

**The order within a key is the order of `seq`**, a counter the database gives a row at its insert (DEC-100093). Every relay sends the head of the queue in that order, and `Send` of `pkg/kafkax` never writes an event ahead of an earlier one of its key: it hands the client the whole batch before any of it is sent, and nothing of the batch stays in the client when it returns. Two relays at once therefore write copies, but the first copy of an event is never behind the first copy of a later event of its key: a lease kept by time is enough. The queue is read by status alone, never as "everything after the last row seen": transactions do not commit in the order they took their `seq`.

**A consumer drops a repeated event by its inbox.** A handler works in one transaction and starts it with `INSERT INTO inbox … ON CONFLICT DO NOTHING` on `(consumer, event_id)`; no row inserted means the event was processed before, and the handler changes nothing. An offset is committed only when everything before it is processed. A temporary error is retried in place with no limit; a permanent one sends the message to `<topic>.dlq` with the reason (DEC-100095).

**The tables belong to the packages.** `outbox_events`, `outbox_relay_lease` and `inbox` come with the migrations of `pkg/outbox` and `pkg/inbox`, which `make migrate` applies as histories of their own in the schema of the service, before its own; the SQL names no schema (DEC-100036, DEC-100091). `Check` of a package tells a service at its start whether the tables and the indexes are there. Sent rows older than the retention are deleted in batches (DEC-100097).

## Rejected options

- **CDC: Debezium reads the WAL and publishes the rows of the outbox table; there is no relay.** It adds a moving part to every stand, the laptop, CI and kind: a connector, usually on Kafka Connect, to deploy, configure and watch. It holds a replication slot, and the slot of a stopped connector keeps the WAL growing on the disk of the database. What it publishes is the change of a row, so the events of the contracts would follow the columns of a table or need a transform of the connector on top. For a learning project of seven services that costs more than a relay of one file, which the owner can read and explain (MEC-OUTBOX).
- **Publishing from the business transaction, or right after its commit.** The two failures of the context; canon forbids it (MEC-ARCH-RULES).
- **The relay as canon first described it**: leases on rows with `FOR UPDATE SKIP LOCKED`, `pg_advisory_lock` for one relay per shard, shards by key. Three mechanisms where one does. `SKIP LOCKED` splits the events of a key between relays, and the order then rests on a session lock alone: it needs a connection of its own, is dropped silently when that connection breaks and shows in no table. Constraints come before locks (RULE-CONSTRAINTS-BEFORE-LOCKS, DEC-100092).
- **A limit of attempts, then `failed`.** A long outage of Kafka would move the whole queue to `failed`, and a skipped event breaks the order of its key. Only an operator sets `failed`, by hand.
- **The order by `created_at` or by the time in a UUID v7.** Both depend on a clock.
- **A retry topic for the consumer.** It breaks the order within a player, which money events need. It waits, with the command that resends from the DLQ, for a consumer that needs it (DEC-100095).

## Consequences

- **Delivery is at least once.** An event comes again after a relay died between the send and the mark; after a send that failed or was cut off at its deadline with some of its events already written; while two relays send at once, as when the machine of the holder was paused: it counts on a lease that has run out until it next asks the database, up to 3 s by default; and after a restart or a rebalance of a consumer. A handler that is not a projection applied by version (MEC-PROJECTIONS) has to start with the inbox, or it does its work twice.
- **The order is a contract with the caller.** The transactions that write events of one key must take the same row lock before `Add` and hold it until they commit; in wallet-service it is the lock on the account rows of the player. Without it two transactions can commit in the other order than they took their `seq`, and the relay sends the later change first. The package cannot check this.
- **An event leaves after the commit, not with it**: by default up to 100 ms later, the pause of a relay that found the queue empty, and up to the 15 s of the lease when the holder has died.
- **One relay sends for a whole table**, a batch at a time and in order. That is the ceiling for the events of a service until shards are built; the soak run of the stage measures the pipeline (DEC-100094).
- **An event that cannot be sent holds the queue behind it.** `Add` refuses what it can tell in advance; the rest shows as the age of the oldest pending event, and an operator takes the row out by hand.
- **The relay is code of the project.** The lease, the retries, the deadline, the cleanup, the metrics and their tests are ours to keep, where a tool would have brought them. Nothing of it lives in a session, so it works through a connection pooler.
- Nothing deletes the rows of the inbox yet. Not built: the retry topic, the command for the DLQ, the DLQ topics of the stand, shards. No service runs a relay or a consumer before RM-0005.
