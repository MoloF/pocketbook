---
class: decision
id: ADR-100022
title: "Line: match descriptions from the feed in a compacted topic of their own, names for the history in Redis with a time to live"
status: accepted
date: "2026-12-13"
scope: [betting]
canon: MEC-LINE
---

# ADR-100022. Line: match descriptions from the feed in a compacted topic of their own, names for the history in Redis with a time to live

## Context

The site and the back-office of stage 11 (RM-100001) show the sport, the league, the teams, the start, the state and the score of a match, and the kind of every market and selection: in the line, on the scoreboard, in "My bets" and in the bets of the back-office. The catalog had none of it, since the feed gave odds and results only. The history of bets must name the match of a bet long after the match has left the line. The line lives in memory and is read back from the compacted `line.odds` at the start (ADR-100014); a match leaves it by its closed markets or by its silence (ADR-100015). The stand has one shared Redis of 64 MiB with `noeviction` (DEC-100116). The owner decided in DEC-100165 and DEC-100174; how the feed keeps the topic and when it publishes is the working answer of PR-100385.

## Decision

**The feed describes a match on `feed.events`.** feed-simulator writes `EventDescribed`, keyed by `event_id`, whole every time, with a version of its own counted from 1 per match: when the match comes into the feed, at the kick-off a quarter of its life later, at the start of every later period, at every goal, and as `FINISHED` right after its results. A tombstone follows `FINISHED`, and a stop finishes and tombstones every live match, so the compacted topic holds the matches of the feed and not every match it ever had. The names are made up, from a data file of the scenario; the story of a match is drawn from a second stream of the seed, PCG(seed, 1), so the odds and the results of every seed stay as they were. The start, like `occurred_at`, comes from the clock.

**line-service keeps the last description beside the line.** Its group `line` reads `feed.events` with the feed. A description applies by its version, writes nothing to `line.odds`, and goes with its match by both ways out of ADR-100015; the description of a match the line does not have lives `LINE_FORGET_AFTER` from its `occurred_at`, but from no later than when it was applied. At the start the service reads `line.odds` and then `feed.events` to the ends `kadm` gives: the line first, because which descriptions are kept depends on it. The catalog entry carries the description. The state is a hint for the screen: the line still decides the status of a market.

**Names outlive the line in Redis, with a time to live.** In the `MULTI` of the catalog, line-service writes `catalog:event-name:<event_id>` once per match and `catalog:selection:<selection_id>` once per selection, compact protobuf values, each with `LINE_NAMES_TTL`; nothing but the time to live deletes them. BFF answers `GET /catalog/selections` with two `MGET`s. The default is 30 days; the stand keeps them 6 hours: its feed names 16 500 selections and matches an hour at 228 bytes a name, 21.6 MiB of its 64 MiB, and a test holds that under half of `maxmemory`. The labels ("Total over 2.5") are built by the screen from the kind and the parameter.

## Rejected options

- **Descriptions inside `line.odds`.** `line.odds` is keyed by selection and compacts to the last state of a selection; a description is of a match, so it would repeat on every selection. Every copy of the line in wallet-service and realtime-service would read and keep names it does not need, on the path of the bet, and line-service would publish every selection again at every goal.
- **Descriptions in `feed.odds` or `feed.results`.** Those topics are deleted by time, not compacted: a restarted line-service could not read the description of a match being played, which the feed describes again only at its next change, maybe never.
- **A description every minute.** About 40 messages a second on the stand over 100 of odds, and a catalog write of every live match every second; the minute of the last change is enough for a screen.
- **No tombstone after the match.** The topic would keep about 36 000 matches a day, and the read at the start would outgrow its budget of one second within days of uptime.
- **Names in the bet.** wallet-service would keep descriptions in its copy of the line: memory and the hot path of the bet.
- **Names in a database of line-service.** line-service has no PostgreSQL: a new role, a pool and rows of MEC-CONNECTION-LIMITS for a cache.
- **Names only in the UI.** The feed and the site would drift, and a new match of the simulator would have no name.
- **30 days on the stand, or eviction.** 30 days fill its Redis in less than a day and stop the catalog; `volatile-ttl` would silently drop entries of the catalog (MEC-INFRA).

## Consequences

- The stand has an eighth topic, `feed.events`, with the compaction settings of `line.odds`, and `feed.events.dlq`; a stand made before needs `make up`.
- A full Redis fails the whole sync, the catalog with the names, because one `MULTI` keeps the index and its entries together. The time to live keeps the names in bounds; a name key without one is a leak, and the stand refuses to run line-service without an explicit `LINE_NAMES_TTL`.
- Names live only in Redis, which keeps nothing between its runs: after a restart of Redis, or past the time to live, an older bet shows that its event has left the line.
- `feed.events` and `feed.odds` have no order between them: a description may come before or after the first odds of its match, and the tests wait for neither order.
- The start reads two topics, both bound by tombstones; the soak judges it by `line_restore_worst_s`.
