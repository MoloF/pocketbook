---
class: decision
id: ADR-001
title: "Stability policy: soak runs, a robust memory slope and loop watchdogs"
status: accepted
date: "2026-12-09"
scope: [platform]
canon: PRA-ENG-STABILITY
---

# ADR-001. Stability policy: soak runs, a robust memory slope and loop watchdogs

## Context

The services run for days. A slow leak, a loop that stops making progress or a crash after an hour are invisible to unit tests, and each of them breaks the one rule of the project: money and events are neither lost nor duplicated.

## Decision

A crash, a hang or a leak is a critical defect, ranked above any logic bug. Work that causes one is not done, and an open finding blocks acceptance of whatever it touches.

- **Soak run.** `make load` has a soak profile that drives the stand for minutes at the target rate and writes a report: request latency p50, p95, p99 and worst; memory of every process; goroutines, connection pool usage, outbox age and consumer lag over time; hangs. Budgets are written down next to the scenario, and a breach fails the run with a non-zero exit code.
- **Memory growth is a robust slope.** It is the median of all pairwise slopes (Theil-Sen) over the last two thirds of the run. Memory is judged on runs of five minutes or more.
- **Loop watchdog.** In dev builds every long-running loop (the outbox relay, consumer workers, the WebSocket hub) has a watchdog: if no iteration completes for a few seconds, it logs and saves a goroutine dump to a temporary file.
- **When.** Before handing over any change to the hot path: bet placement, the ledger, the outbox relay, `kafkax`, realtime fan-out. A hypothesis is tested with at least two runs per variant.
- **Findings.** Each finding is a card on the project board with the report as evidence. The fix is targeted and accepted by a clean re-run.

## Rejected options

- **Two endpoints or a least-squares line for memory growth.** One transient dip of a hundred megabytes flips the verdict between two runs of the same build.
- **One run per hypothesis.** A single run cannot tell a cause from randomness.
- **Short runs.** Warm-up allocations can keep creeping past the first minutes, so a short run reports a leak that is not there, or misses one that is.

## Consequences

Every stage that touches the hot path is handed over with a soak report. The soak profile and its report exist from the first stage, when there is only an empty service to drive, so later stages extend a working tool instead of adding one under pressure.
