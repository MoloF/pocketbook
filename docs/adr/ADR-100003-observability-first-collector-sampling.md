---
class: decision
id: ADR-100003
title: "Observability from day one: logs, metrics and traces in the first service, trace sampling in the Collector"
status: accepted
date: "2026-12-09"
scope: [platform]
canon: MEC-OBSERVABILITY
---

# ADR-100003. Observability from day one: logs, metrics and traces in the first service, trace sampling in the Collector

## Context

Observability here has one goal: from one `bet_id` or `trace_id`, to say within a minute what happened to a bet (MEC-OBSERVABILITY). A bet crosses HTTP, gRPC, the outbox and Kafka, and its trace must not break on the way, so each of these mechanisms has to carry the trace from the day it is written. Telemetry therefore comes first: every later stage is written into a frame that already has it (RM-0001).

Traces are kept selectively, and every trace with an error is kept (RULE-OBSERVABILITY-FIRST). Whether a trace has an error or ran slow is known only when it has ended.

## Decision

**All three signals exist in the first service.** One shared package, `pkg/obs`, gives them to a service, and the service of the first stage, which has no business logic yet, already uses it.

- **Logs:** `slog`, one JSON object per line on stdout. A line written with the context of a request carries the `trace_id` and `span_id` of its span.
- **Metrics:** Prometheus, on `/metrics`: the Go runtime and the process, a request counter by status and a histogram of request duration. Labels never hold `player_id` or `bet_id`.
- **Traces:** the OpenTelemetry SDK exports spans over OTLP to the OpenTelemetry Collector, and the Collector passes the traces it keeps to Tempo.

The local stand has the receiving side from the same stage: the Collector, Prometheus, Tempo, Loki and Grafana (MEC-INFRA).

**Which traces are kept is decided in the Collector, after a trace has ended** (tail sampling).

- A service sends every span and samples nothing itself.
- Three policies, joined by "or": every trace with an error, every trace slower than a threshold, and a share of the rest. The defaults are 500 ms and 10%.
- The Collector waits before it decides, 30 seconds by default, so that the spans that arrive late, from the relay and the consumers, are judged together with their trace.
- The three values are configuration: they are kept in `.env.example` and substituted into the Collector's configuration (DEC-100010, PRA-ENG-DEFAULTS).
- Metrics count every request, before sampling. Logs are not sampled. Every error-level line written for a request has a `trace_id`, and sampling does not drop the trace behind it.

## Rejected options

- **Sampling in the service, when the request starts.** At that moment nobody knows whether the request will fail or run slow, so a share chosen there drops failed and slow traces along with the rest.
- **Delivering logs to Loki at the first stage**, through the Collector or with a separate log collector in the stand. The owner chose stdout only for this stage (DEC-100007): Loki is up and connected to Grafana but empty, and the owner names the stage that delivers logs. Until then the jump from a trace to its log lines does not work.
- **A special sampling mode for the manual check of a trace:** raising the share to 100% for the check, or an "always keep" policy for a debug request. The check would test a configuration the stand does not run with. It sends fifty requests under the real policy instead (DEC-100010).

## Consequences

- The first stage delivers the frame, not all of MEC-OBSERVABILITY. `bet_id` in log lines, the trace across gRPC, the outbox and Kafka, exemplars, business metrics, dashboards and alerts are left to later stages.
- What is kept changes in the Collector's configuration; no service is rebuilt for it.
- A service exports every span, kept or not.
- All spans of a trace must reach the same Collector instance. There is one in the MVP; when it is scaled out, a layer that balances by `trace_id` goes in front of it.
- With the defaults a fast successful request is kept one time in ten and shows up in Tempo only after the decision window.
- Not fixed by this record: the transport of the export, what the exporter does while the Collector is down, how HTTP requests are instrumented and which routes get a span. These are implementation choices of the first stage that wait for the owner's confirmation.
