---
class: decision
id: ADR-100014
title: "Line: in memory, restored from the compacted line.odds; the catalog in one shared Redis"
status: accepted
date: "2026-12-11"
scope: [betting]
canon: MEC-LINE
---

# ADR-100014. Line: in memory, restored from the compacted line.odds; the catalog in one shared Redis

## Context

Stage 6 (RM-0006) brings line-service. It reads raw odds from the feed, takes an update only when its feed version is newer than the one it holds, applies the margin, sets the market status and publishes `LineUpdated` to `line.odds`, keyed by selection. The line changes thousands of times a second, so writing each change to PostgreSQL is what projections avoid (MEC-PROJECTIONS). Matches end all the time: a line that only grows is a leak, a critical defect (ADR-001). wallet-service already keeps a copy of the line in memory, read from the start of `line.odds` at each start (DEC-100113). BFF will list events and markets (RM-0007), while RULE-CACHE-IN-BFF lets no service cache in Redis. And the owner's rule gives each consumer of a shared resource its own explicit limits, which Redis cannot hold per user for memory or connections.

## Decision

**The line lives in memory and nowhere else.** line-service has no database. A `LineUpdated` carries the full state of its selection, the feed version it applied included, so the last record of a key is all line-service needs about that selection.

**It is restored from the compacted topic before the feed.** On start line-service opens a new consumer group with no commits and reads every partition of `line.odds` from the start to the end the broker named at start; only then does it read the feed, and `/healthz` is ready only then. The restore is done when the reader's position in each partition reaches that end: the offset after the last record read, control records included, never a count of messages, since compaction leaves gaps in the offsets and a transaction marker is no message. An update applied before a restart and replayed after it is no newer than the restored version, and is dropped.

**No transactions.** The producer is idempotent with `acks=all`. A handler returns once the broker has acknowledged its `LineUpdated`, and the offset of the feed is committed after that. A crash between the two replays the update, and the version drops it.

**A closed selection leaves by a tombstone after a pause** (DEC-100115). A selection whose market has been closed for `LINE_REMOVE_AFTER` (30 s; the configuration refuses 6 s or less: the commit interval of the feed, 1 s, plus its commit timeout, 5 s) gets a tombstone, its key with an empty value, and leaves the memory and the catalog. The pause outlasts any replay of the feed, so a replay cannot bring the selection back. A selection restored as closed waits a whole pause again. No tombstone is kept in memory, by line-service or by a copy: a key has one writer and one partition, and a copy applies the records of a key in offset order, so nothing older than a tombstone reaches it afterwards. The memory holds the live selections and those in the pause.

**Compaction is set on the topic.** `line.odds` has `segment.ms` 10 min, `min.cleanable.dirty.ratio` 0.1 and `delete.retention.ms` 1 h; the stand sets and checks them. With the broker's seven-day segments the active segment is never compacted, and the start time would grow with uptime. A tombstone must outlive any read from the start, or the reader misses it and keeps a removed selection.

**One instance of line-service.** The feed is keyed by event and the line by selection, so a rebalance would give an instance partitions of the feed whose selections it has not read; every instance would have to read `line.odds` continuously and wait to catch up after each rebalance. One instance reads the whole feed; the soak measures it at the feed's rate.

**The catalog in Redis is the agreed exception to RULE-CACHE-IN-BFF.** line-service builds a ready index: events, their markets and selections, the status of each market; no odds and no names. Once a `LINE_CATALOG_SYNC_INTERVAL` it writes the changed and removed events in one `MULTI`; after the restore it rewrites the whole catalog and drops what the line does not hold. BFF only reads it (RM-0007). Odds stay out of Redis: realtime-service holds and pushes them.

**One shared Redis with common limits; the risk is accepted until RM-0007** (DEC-100116). Every client has its own ACL user, kept to its keys and commands, and its own explicit pool; the user `default` only answers `PING`. Redis bounds memory and connections for the whole instance only, so the pools are summed against `maxclients` statically, as with PgBouncer, and the memory is shared under `noeviction`. When BFF brings its rate-limit counters, they and the catalog share one memory and one connection limit, and whichever fills it makes the other's writes fail. The owner accepts this: one Redis is enough now, and when it becomes the bottleneck it is scaled, to a cluster of several instances and further to a cluster per service, which isolates them.

## Rejected options

- **The line in PostgreSQL.** A restart needs no read, but thousands of updates a second become writes, and line-service gains a schema and a pool for state the topic already holds.
- **A tombstone kept in memory**, as the player projection keeps one. The rule of MEC-PROJECTIONS without an exception, but the memory grows with every match: a leak.
- **Never removing a selection.** The memory, the topic and the start time grow without end.
- **Removing at once on close.** A replay of the feed after a crash brings the closed selection back open.
- **A transactional producer.** Exactly-once that the version already gives, for a coordinator on the path and markers in the topic.
- **Several instances.** A continuous read of `line.odds` and a wait to catch up at every rebalance.
- **A Redis per writing service**: the catalog's own now, another for BFF's counters on RM-0007. The only way to give each service its own memory limit, for one more container and Helm release and a second client in BFF. Rejected by the owner (DEC-100116).

## Consequences

- line-service has no role, schema or migrations in PostgreSQL. Its start is the read of `line.odds`, kept short by compaction and watched by the soak.
- wallet-service takes a tombstone as the removal of a selection, not as an error for the DLQ; a bet on a removed selection gets `MARKET_SUSPENDED`. Its readiness counts by position, control records included.
- The size of the line is a gauge in line-service and wallet-service with soak budgets. It has no ceiling: a ceiling would drop live selections.
- Running line-service on more than one instance needs a new decision.
- Until Redis is scaled, the rule of own limits per consumer does not hold there; the stand's check keeps each user to its keys and commands and the pools within `maxclients`.
