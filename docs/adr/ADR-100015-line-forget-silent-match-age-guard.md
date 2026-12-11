---
class: decision
id: ADR-100015
title: "Line: a silent match is forgotten, and late odds are kept out by their age"
status: accepted
date: "2026-12-11"
scope: [betting]
canon: MEC-LINE
links:
  amends: [ADR-100014]
---

# ADR-100015. Line: a silent match is forgotten, and late odds are kept out by their age

## Context

ADR-100014 bounds the memory of the line by its tombstones: a selection leaves only when its market has been closed for `LINE_REMOVE_AFTER`, so "the memory holds the live selections and those in the pause". The review of stage 6 found the gap (DEC-100118): a match that never gets its result, because the feed died, dropped or cancelled it, stays suspended for ever, in line-service, in every copy, in the compacted `line.odds` and in the catalog. Each such failure of the feed adds hundreds of selections that are never freed: a leak (ADR-001).

ADR-100014 also says that the pause outlasts any replay of the feed, so a replay cannot bring a removed selection back. Since the line decides the status itself (DEC-100114, DEC-100117), the result that closes a market comes on `feed.results` and the odds on `feed.odds`, with no order between the two topics. Odds of a market that arrive after its tombstone are no replay, and the line, which keeps no tombstone, would take them for a new selection and publish it open after the end of its match.

## Decision

**A silent match is forgotten** (DEC-100118). A match the feed has said nothing about for `LINE_FORGET_AFTER` (10 min) leaves the line the way a closed market does: a tombstone for each of its selections, whatever its markets, and its closed markets are taken off their queue. `LINE_FORGET_AFTER` must be longer than `LINE_SUSPEND_AFTER` and `LINE_REMOVE_AFTER`, and, in `.env.example`, longer than the silence the simulator keeps about a live match. Should the feed speak of the match again, it comes back with fresh odds, its selections from version 1, and a copy that has forgotten them takes them.

**A restart does not reset the silence.** A restored match counts as heard of at the latest `occurred_at` of its restored states, not at the start: a service restarted more often than `LINE_FORGET_AFTER` would otherwise never forget a dropped match. The side effect reaches bets: after a restart, a match whose last state is older than `LINE_SUSPEND_AFTER` is suspended at the first pass, and bets on it get `MARKET_SUSPENDED` until the feed sends its next odds.

**Late odds are kept out by their age** (DEC-100119). A selection the line does not know enters it only with odds the feed sent less than `LINE_REMOVE_AFTER` before line-service handles them, and a closed market is remembered until it is forgotten. The feed sends no odds of a market after its result, and a market is forgotten no sooner than `LINE_REMOVE_AFTER` after it closed, so odds that arrive after a tombstone are older than the pause. The guard needs no memory beyond the line.

This record adds the second way out of the line and the guard to ADR-100014 and changes nothing else in it.

## Rejected options

- **Leave a silent match in the line.** The memory, the copies, the topic and the start time grow with every failure of the feed; the stand is cleaned only by being made again.
- **Forget a selection by a time to live of its own**, whatever the feed says. It would close live markets that are merely slow.
- **Keep tombstones in memory** to keep late odds out: the leak ADR-100014 rejected.
- **Results and odds in one topic and partition**, so that a result always follows the last odds of its market. A change of the topics of MEC-KAFKA and of the contracts, for a guard the age gives without one.

## Consequences

- The memory of the line holds the live selections, those of markets closed less than `LINE_REMOVE_AFTER` ago, and those of matches silent for less than `LINE_FORGET_AFTER`. It still has no ceiling.
- The guard sits on the safe side and depends on clocks and lag. If line-service lags the feed or is down for longer than the pause, the first odds of new selections are refused, counted by `line_late_updates_total`, and the selections enter with their next odds. Clocks of the feed and of line-service apart by a fair share of the pause move its threshold.
- The guard holds only while the feed sends no odds of a market after its result. The simulator keeps that promise; line-service does not check it, and a feed that broke it later than the pause would reopen a closed selection.
