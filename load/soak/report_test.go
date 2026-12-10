package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// soakReport is the report of a healthy five-minute soak: memory that grows
// by half a MiB a minute from 100 MiB, 60 goroutines, the ledger operations
// of healthyLedger and the pipeline of healthyPipeline, in a harness whose
// memory grows by a quarter of a MiB a minute from 40 MiB, and the pools of
// PgBouncer of fiveMinutesOfPgBouncerSamples. One event of the pipeline had
// its effect taken on the word of the inbox, as after a commit whose answer
// was lost: the report has a number to show for it.
func soakReport(t *testing.T) report {
	t.Helper()
	p := soakOfFiveMinutes()
	samples := fiveMinutesOfSamples(growing(100, 0.5), flat(60))
	measured, err := measure(p, healthySummary(), samples, healthyLedger())
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	pipelineSamples := fiveMinutesOfPipelineSamples(growing(40, 0.25), flat(100))
	carried := healthyPipeline(t)
	carried.OnTrust = 1
	pipelineMeasured, err := measurePipeline(p, carried, pipelineSamples)
	if err != nil {
		t.Fatalf("measurePipeline: %v", err)
	}
	measured.Pipeline = &pipelineMeasured
	pgbouncerSamples := fiveMinutesOfPgBouncerSamples()
	if measured.PgBouncer, err = measurePgBouncer(pgbouncerSamples); err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	checks := judge(p.Budgets, measured)
	return report{
		Profile:          p.Name,
		StartedAt:        time.Date(2026, 12, 9, 6, 0, 0, 0, time.UTC),
		Duration:         p.Duration,
		Rate:             p.Rate,
		LedgerRate:       p.LedgerRate,
		PipelineRate:     p.PipelineRate,
		Host:             thisHost(),
		Passed:           allPass(checks),
		Failures:         []string{},
		Checks:           checks,
		Outcome:          &measured,
		Samples:          samples,
		PipelineSamples:  pipelineSamples,
		PgBouncerSamples: pgbouncerSamples,
	}
}

// field returns the value at a dotted path of a decoded JSON object.
func field(document map[string]any, path string) (any, bool) {
	var current any = document
	for _, key := range strings.Split(path, ".") {
		object, isObject := current.(map[string]any)
		if !isObject {
			return nil, false
		}
		value, present := object[key]
		if !present {
			return nil, false
		}
		current = value
	}
	return current, true
}

// RM-0001 AC-06, PRA-STAB-SOAK: the report of a soak holds the request time p50, p95,
// p99 and worst, the memory of the process, the goroutines over time and the
// hangs, with the memory slope of PRA-STAB-SLOPE. Since the ledger
// (DEC-100073) it also holds the time of the ledger operations, the pool of
// connections in use and the violations of the invariants, and since the
// pipeline (DEC-100094) the age of the outbox and the lag of the consumer
// over time, with what became of the events. The JSON file is what a program
// reads, so its field names are part of the report.
func TestReportFileHoldsWhatASoakMustShow(t *testing.T) {
	base := filepath.Join(t.TempDir(), "soak-20261209T060000Z")
	if err := soakReport(t).write(base); err != nil {
		t.Fatalf("write: %v", err)
	}
	data, err := os.ReadFile(base + ".json")
	if err != nil {
		t.Fatalf("read the report: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("report is not JSON: %v", err)
	}

	fields := []struct {
		path string
		want any
	}{
		{path: "profile", want: "soak"},
		{path: "started_at", want: "2026-12-09T06:00:00Z"},
		{path: "duration", want: "5m0s"},
		{path: "rate", want: 100.0},
		{path: "passed", want: true},
		{path: "outcome.requests", want: 30000.0},
		{path: "outcome.rate_share", want: 1.0},
		{path: "outcome.latency_ms.p50", want: 0.5},
		{path: "outcome.latency_ms.p95", want: 1.0},
		{path: "outcome.latency_ms.p99", want: 2.0},
		{path: "outcome.latency_ms.worst", want: 20.0},
		{path: "outcome.errors", want: 0.0},
		{path: "outcome.hangs", want: 0.0},
		{path: "outcome.rss_peak_mib", want: 102.5},
		{path: "outcome.goroutines_slope_per_min", want: 0.0},
		{path: "outcome.goroutines_peak", want: 60.0},
		{path: "ledger_rate", want: 50.0},
		{path: "outcome.ledger.operations", want: 15000.0},
		{path: "outcome.ledger.rate_per_second", want: 50.0},
		{path: "outcome.ledger.rate_share", want: 1.0},
		{path: "outcome.ledger.by_kind.deposit", want: 3000.0},
		{path: "outcome.ledger.by_kind.hold", want: 5000.0},
		{path: "outcome.ledger.by_kind.release", want: 500.0},
		{path: "outcome.ledger.by_kind.loss", want: 2500.0},
		{path: "outcome.ledger.by_kind.win", want: 2000.0},
		{path: "outcome.ledger.by_kind.resettlement", want: 1500.0},
		{path: "outcome.ledger.refused", want: 500.0},
		{path: "outcome.ledger.errors", want: 0.0},
		{path: "outcome.ledger.dropped", want: 0.0},
		{path: "outcome.ledger.latency_ms.p50", want: 3.0},
		{path: "outcome.ledger.latency_ms.p95", want: 3.0},
		{path: "outcome.ledger.latency_ms.p99", want: 12.0},
		{path: "outcome.ledger.latency_ms.worst", want: 40.0},
		{path: "outcome.ledger_invariant_violations", want: 0.0},
		{path: "outcome.reconcile_age_worst_s", want: 2.0},
		{path: "outcome.pool_in_use_peak_share", want: 0.1},
		{path: "pipeline_rate", want: 100.0},
		{path: "outcome.pipeline.events", want: 30000.0},
		{path: "outcome.pipeline.rate_per_second", want: 100.0},
		{path: "outcome.pipeline.rate_share", want: 1.0},
		{path: "outcome.pipeline.dropped", want: 0.0},
		{path: "outcome.pipeline.write_errors", want: 0.0},
		{path: "outcome.pipeline.lost", want: 0.0},
		{path: "outcome.pipeline.duplicates", want: 0.0},
		{path: "outcome.pipeline.order_violations", want: 0.0},
		{path: "outcome.pipeline.repeated_batches", want: 4.0},
		{path: "outcome.pipeline.redelivered", want: 40.0},
		{path: "outcome.pipeline.effects_on_trust", want: 1.0},
		{path: "outcome.service_watchdog_stalls", want: 0.0},
		{path: "outcome.pipeline.foreign", want: 0.0},
		{path: "outcome.pipeline.latency_ms.p50", want: 60.0},
		{path: "outcome.pipeline.latency_ms.p99", want: 60.0},
		{path: "outcome.pipeline.latency_ms.worst", want: 60.0},
		{path: "outcome.pipeline.outbox_age_worst_s", want: 0.06},
		{path: "outcome.pipeline.outbox_pending_peak", want: 2.0},
		{path: "outcome.pipeline.consumer_lag_worst", want: 1.0},
		{path: "outcome.pipeline.watchdog_stalls", want: 0.0},
		{path: "outcome.pipeline.harness_rss_peak_mib", want: 41.25},
		{path: "outcome.pipeline.harness_goroutines_slope_per_min", want: 0.0},
		{path: "outcome.pipeline.harness_goroutines_peak", want: 100.0},
	}
	for _, tt := range fields {
		t.Run(tt.path, func(t *testing.T) {
			got, present := field(document, tt.path)
			if !present {
				t.Fatalf("the report has no field %s", tt.path)
			}
			if got != tt.want {
				t.Errorf("%s = %v, want %v", tt.path, got, tt.want)
			}
		})
	}

	t.Run("memory slope over the last two thirds", func(t *testing.T) {
		got, _ := field(document, "outcome.rss_slope_mib_per_min")
		slope, isNumber := got.(float64)
		if !isNumber || !near(slope, 0.5) {
			t.Errorf("outcome.rss_slope_mib_per_min = %v, want 0.5", got)
		}
		got, _ = field(document, "outcome.pipeline.harness_rss_slope_mib_per_min")
		slope, isNumber = got.(float64)
		if !isNumber || !near(slope, 0.25) {
			t.Errorf("outcome.pipeline.harness_rss_slope_mib_per_min = %v, want 0.25", got)
		}
	})

	t.Run("one check for each budget, the one of PgBouncer for each pool", func(t *testing.T) {
		checks, _ := document["checks"].([]any)
		if want := len(soakOfFiveMinutes().Budgets.named()) - 1 + 2; len(checks) != want {
			t.Fatalf("the report has %d checks, want %d: one for each budget but the waits in PgBouncer, and one for each of the 2 pools",
				len(checks), want)
		}
		for _, entry := range checks {
			c, _ := entry.(map[string]any)
			for _, key := range []string{"name", "unit", "value", "budget", "at_least", "pass"} {
				if _, present := c[key]; !present {
					t.Errorf("check %v has no field %s", c["name"], key)
				}
			}
		}
	})

	t.Run("the service over time", func(t *testing.T) {
		samples, _ := document["samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		want := map[string]any{
			"at_seconds": 300.0, "rss_mib": 102.5, "goroutines": 60.0,
			"ledger_invariant_violations": 0.0, "reconcile_age_seconds": 2.0,
			"pool_acquired": 1.0, "pool_max": 10.0, "watchdog_stalls": 0.0,
		}
		if len(last) != len(want) {
			t.Errorf("last sample = %v, want exactly the fields of %v", last, want)
		}
		for key, value := range want {
			if last[key] != value {
				t.Errorf("last sample: %s = %v, want %v", key, last[key], value)
			}
		}
	})

	t.Run("the pools of PgBouncer", func(t *testing.T) {
		pools, _ := field(document, "outcome.pgbouncer")
		list, _ := pools.([]any)
		want := []map[string]any{
			{"database": "wallet", "user": "wallet", "wait_worst_ms": 0.5, "waiting_peak": 1.0, "transactions": 720.0},
			{"database": "wallet_load", "user": "wallet", "wait_worst_ms": 12.25, "waiting_peak": 3.0, "transactions": 9000.0, "wait_total_ms": 45.0},
		}
		if len(list) != len(want) {
			t.Fatalf("outcome.pgbouncer = %v, want %v", pools, want)
		}
		for i, pool := range list {
			got, _ := pool.(map[string]any)
			for key, value := range want[i] {
				if got[key] != value {
					t.Errorf("outcome.pgbouncer[%d].%s = %v, want %v", i, key, got[key], value)
				}
			}
		}

		samples, _ := document["pgbouncer_samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples of PgBouncer, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		lastPools, _ := last["pools"].([]any)
		if last["at_seconds"] != 300.0 || len(lastPools) != 2 {
			t.Fatalf("last sample of PgBouncer = %v, want the two pools at 300 s", last)
		}
		first, _ := lastPools[0].(map[string]any)
		wantFirst := map[string]any{
			"database": "wallet", "user": "wallet", "cl_waiting": 0.0, "maxwait_ms": 0.0,
			"total_wait_ms": 2.72, "total_xact_count": 820.0,
		}
		if len(first) != len(wantFirst) {
			t.Errorf("a pool of a sample = %v, want exactly the fields of %v", first, wantFirst)
		}
		for key, value := range wantFirst {
			if first[key] != value {
				t.Errorf("a pool of the last sample: %s = %v, want %v", key, first[key], value)
			}
		}
	})

	t.Run("the pipeline over time", func(t *testing.T) {
		samples, _ := document["pipeline_samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples of the pipeline, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		want := map[string]any{
			"at_seconds": 300.0, "harness_rss_mib": 41.25, "harness_goroutines": 100.0,
			"outbox_pending_rows": 2.0, "outbox_oldest_age_seconds": 0.06,
			"consumer_lag": 1.0, "watchdog_stalls": 0.0,
		}
		if len(last) != len(want) {
			t.Errorf("last sample of the pipeline = %v, want exactly the fields of %v", last, want)
		}
		for key, value := range want {
			if last[key] != value {
				t.Errorf("last sample of the pipeline: %s = %v, want %v", key, last[key], value)
			}
		}
	})
}

// The Markdown file is the report a person reads and the pull request quotes.
func TestMarkdownReport(t *testing.T) {
	passing := soakReport(t)

	exceeded := soakReport(t)
	exceeded.Outcome.Hangs, exceeded.Outcome.Errors = 2, 2
	exceeded.Checks = judge(soakOfFiveMinutes().Budgets, *exceeded.Outcome)
	exceeded.Passed = allPass(exceeded.Checks)

	// The money went wrong: an operation failed, and the service found a
	// violation and then stopped looking.
	broken := soakReport(t)
	broken.Outcome.Ledger.Errors, broken.Outcome.Ledger.FirstError = 1, "win: the hold account refused a debit"
	broken.Outcome.InvariantViolations, broken.Outcome.ReconcileAgeWorstS = 3, 180
	broken.Samples[60].Violations, broken.Samples[60].ReconcileAge = 3, 180*time.Second
	broken.Checks = judge(soakOfFiveMinutes().Budgets, *broken.Outcome)
	broken.Passed = allPass(broken.Checks)

	// The pipeline went wrong: an event never reached the handler, another
	// reached it out of its order, and a write failed.
	leaky := soakReport(t)
	leaky.Outcome.Pipeline.Lost, leaky.Outcome.Pipeline.OrderViolations = 1, 1
	leaky.Outcome.Pipeline.WriteErrors, leaky.Outcome.Pipeline.FirstWriteError = 1, "outbox: store the event: the database is gone"
	leaky.Checks = judge(soakOfFiveMinutes().Budgets, *leaky.Outcome)
	leaky.Passed = allPass(leaky.Checks)

	// A profile that runs no ledger operations.
	requestsOnly := soakReport(t)
	requestsOnly.LedgerRate, requestsOnly.Outcome.Ledger = 0, nil

	// The clients of the load waited for half a second in PgBouncer.
	starved := soakReport(t)
	starved.Outcome.PgBouncer[1].WaitWorstMs = 480
	starved.Checks = judge(soakOfFiveMinutes().Budgets, *starved.Outcome)
	starved.Passed = allPass(starved.Checks)

	// A profile that does not judge the waits in PgBouncer.
	withoutPgBouncer := soakReport(t)
	withoutPgBouncer.Outcome.PgBouncer, withoutPgBouncer.PgBouncerSamples = nil, nil
	withoutPgBouncer.Checks = judge(soakOfFiveMinutes().Budgets, *withoutPgBouncer.Outcome)

	// A profile that runs no pipeline.
	withoutPipeline := soakReport(t)
	withoutPipeline.PipelineRate, withoutPipeline.Outcome.Pipeline, withoutPipeline.PipelineSamples = 0, nil, nil
	withoutPipeline.Checks = judge(soakOfFiveMinutes().Budgets, *withoutPipeline.Outcome)

	// A run with nothing measured: the service crashed under load.
	crashed := soakReport(t)
	crashed.Passed, crashed.Outcome, crashed.Checks = false, nil, nil
	crashed.Failures = []string{"the service exited during the run: exit status 2"}
	crashed.Samples, crashed.PipelineSamples = crashed.Samples[:7], crashed.PipelineSamples[:7]

	tests := []struct {
		name   string
		report report
		// want are lines of the report; wantAbsent must not be in it.
		want       []string
		wantAbsent []string
		// wantRows is the number of rows in the table of the service over
		// time, wantPipelineRows in that of the pipeline; with zero of the
		// latter the report has no such table.
		wantRows         int
		wantPipelineRows int
	}{
		{
			name:   "a soak within its budgets",
			report: passing,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /healthz at 100 requests/s for 5m0s",
				"| Requests | 30000, 100 per second, 100% of the target rate |",
				"| Errors | 0 |",
				"| Hangs, no reply within 5s | 0 |",
				"| Latency p50 / p95 / p99 / worst, ms | 0.5 / 1 / 2 / 20 |",
				"| RSS of wallet-service | slope 0.5 MiB/min, peak 102.5 MiB |",
				"| Goroutines of wallet-service | slope 0 per minute, peak 60 |",
				"| RSS slope, MiB/min | 0.5 | <= 1 | ok |",
				"| hangs, requests | 0 | <= 0 | ok |",
				"| rate, % of target | 100 | >= 95 | ok |",
				"| 300 | 102.5 | 60 | 0 | 2 | 1 of 10 |",
				"- Ledger load: 50 operations/s on the database of the stand, 100 players, USD, EUR, USDT",
				"| Ledger invariant violations, highest in a sample | 0 |",
				"| Age of the last successful ledger check, oldest in a sample | 2 s |",
				"| Pool of wallet-service in use, highest in a sample | 10% |",
				"## Ledger operations",
				"| Operations | 15000, 50 per second, 100% of the target rate |",
				"| Made: deposit | 3000 |",
				"| Made: hold | 5000 |",
				"| Made: release | 500 |",
				"| Made: loss | 2500 |",
				"| Made: win | 2000 |",
				"| Made: resettlement | 1500 |",
				"| Holds refused for insufficient funds | 500 |",
				"| Operations the harness could not start | 0 |",
				"| Latency p50 / p95 / p99 / worst, ms | 3 / 3 / 12 / 40 |",
				"| ledger p99, ms | 12 | <= 100 | ok |",
				"| ledger errors, operations | 0 | <= 0 | ok |",
				"| ledger rate, % of target | 100 | >= 95 | ok |",
				"| invariant violations, violations | 0 | <= 0 | ok |",
				"| reconcile age worst, s | 2 | <= 15 | ok |",
				"| pool in use peak, % of pool | 10 | <= 90 | ok |",
				"- Pipeline load: 100 events/s over 100 keys: outbox, relay, Kafka topic load.soak, consumer with an inbox",
				"## Pipeline",
				"| Events written | 30000, 100 per second, 100% of the target rate |",
				"| Events the harness could not start | 0 |",
				"| Events whose write failed | 0 |",
				"| Events lost: no effect 30s after the last write | 0 |",
				"| Duplicate effects | 0 |",
				"| Events processed out of the order of their key | 0 |",
				"| Batches the relay was told to send again | 4 |",
				"| Deliveries the inbox dropped as repeated | 40 |",
				"| Effects taken on the word of the inbox | 1 |",
				"| Watchdog stalls of wallet-service | 0 |",
				"| Latency p50 / p95 / p99 / worst, ms | 60 / 60 / 60 / 60 |",
				"| Oldest event waiting in the outbox, worst sample | 0.06 s |",
				"| Events waiting in the outbox, highest in a sample | 2 |",
				"| Consumer lag, highest in a sample | 1 |",
				"| Watchdog stalls of the harness | 0 |",
				"| RSS of the harness | slope 0.25 MiB/min, peak 41.25 MiB |",
				"| Goroutines of the harness | slope 0 per minute, peak 100 |",
				"| events lost, events | 0 | <= 0 | ok |",
				"| duplicate effects, effects | 0 | <= 0 | ok |",
				"| order violations, events | 0 | <= 0 | ok |",
				"| watchdog stalls, stalls | 0 | <= 0 | ok |",
				"| outbox age worst, s | 0.06 | <= 5 | ok |",
				"| consumer lag worst, messages | 1 | <= 500 | ok |",
				"| pipeline p50, ms | 60 | <= 250 | ok |",
				"| pipeline p99, ms | 60 | <= 1000 | ok |",
				"| pipeline rate, % of target | 100 | >= 95 | ok |",
				"| harness RSS slope, MiB/min | 0.25 | <= 1 | ok |",
				"| harness goroutines slope, per min | 0 | <= 1 | ok |",
				"| 300 | 2 | 0.06 | 1 | 0 | 41.25 | 100 |",
				"## PgBouncer",
				"| wallet/wallet | 0.5 | 1 | 720 | 0.72 | 0.001 |",
				"| wallet_load/wallet | 12.25 | 3 | 9000 | 45 | 0.005 |",
				"| PgBouncer wait worst wallet/wallet, ms | 0.5 | <= 100 | ok |",
				"| PgBouncer wait worst wallet_load/wallet, ms | 12.25 | <= 100 | ok |",
			},
			wantAbsent:       []string{"EXCEEDED", "## Failures", "First error", "First failed write"},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a soak whose pipeline lost an event",
			report: leaky,
			want: []string{
				"# Load report: soak, FAIL",
				"| Events lost: no effect 30s after the last write | 1 |",
				"| Events processed out of the order of their key | 1 |",
				"| Events whose write failed | 1 |",
				"| First failed write | outbox: store the event: the database is gone |",
				"| events lost, events | 1 | <= 0 | EXCEEDED |",
				"| order violations, events | 1 | <= 0 | EXCEEDED |",
				"| duplicate effects, effects | 0 | <= 0 | ok |",
			},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a soak whose load waited in PgBouncer",
			report: starved,
			want: []string{
				"# Load report: soak, FAIL",
				"| wallet_load/wallet | 480 | 3 | 9000 | 45 | 0.005 |",
				"| PgBouncer wait worst wallet_load/wallet, ms | 480 | <= 100 | EXCEEDED |",
				// The pool of the service is judged on its own and holds.
				"| PgBouncer wait worst wallet/wallet, ms | 0.5 | <= 100 | ok |",
			},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:             "a run that does not judge the waits in PgBouncer",
			report:           withoutPgBouncer,
			want:             []string{"# Load report: soak, PASS"},
			wantAbsent:       []string{"PgBouncer"},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a run without the pipeline",
			report: withoutPipeline,
			want: []string{
				"# Load report: soak, PASS",
				"## Ledger operations",
				// The watchdog of the service is judged without a pipeline
				// too.
				"| Watchdog stalls of wallet-service | 0 |",
				"| watchdog stalls, stalls | 0 | <= 0 | ok |",
			},
			wantAbsent: []string{"Pipeline", "RSS of the harness", "in the outbox", "events lost", "of the harness"},
			wantRows:   61,
		},
		{
			name:   "a soak in which the money went wrong",
			report: broken,
			want: []string{
				"# Load report: soak, FAIL",
				"| Ledger invariant violations, highest in a sample | 3 |",
				"| Age of the last successful ledger check, oldest in a sample | 180 s |",
				"| Errors | 1 |",
				"| First error | win: the hold account refused a debit |",
				"| ledger errors, operations | 1 | <= 0 | EXCEEDED |",
				"| invariant violations, violations | 3 | <= 0 | EXCEEDED |",
				"| reconcile age worst, s | 180 | <= 15 | EXCEEDED |",
				"| 300 | 102.5 | 60 | 3 | 180 | 1 of 10 |",
			},
			wantAbsent:       []string{"## Failures"},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a run without ledger operations",
			report: requestsOnly,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /healthz at 100 requests/s for 5m0s",
				// What the service says of its ledger is there all the same.
				"| Ledger invariant violations, highest in a sample | 0 |",
			},
			wantAbsent:       []string{"Ledger load", "## Ledger operations"},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a soak with hangs",
			report: exceeded,
			want: []string{
				"# Load report: soak, FAIL",
				"| Hangs, no reply within 5s | 2 |",
				"| hangs, requests | 2 | <= 0 | EXCEEDED |",
				"| errors, requests | 2 | <= 0 | EXCEEDED |",
				"| latency p99, ms | 2 | <= 50 | ok |",
			},
			wantAbsent:       []string{"## Failures"},
			wantRows:         61,
			wantPipelineRows: 61,
		},
		{
			name:   "a run the service did not survive",
			report: crashed,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- the service exited during the run: exit status 2",
				// What was sampled before the crash is still evidence.
				"| 30 | 100.25 | 60 | 0 | 2 | 1 of 10 |",
				"| 30 | 2 | 0.06 | 1 | 0 | 40.125 | 100 |",
			},
			wantAbsent:       []string{"## Measured", "## Budgets"},
			wantRows:         7,
			wantPipelineRows: 7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			markdown := tt.report.markdown()
			lines := map[string]bool{}
			for _, line := range strings.Split(markdown, "\n") {
				lines[line] = true
			}
			for _, want := range tt.want {
				if !lines[want] {
					t.Errorf("the report has no line %q:\n%s", want, markdown)
				}
			}
			for _, absent := range tt.wantAbsent {
				if strings.Contains(markdown, absent) {
					t.Errorf("the report contains %q:\n%s", absent, markdown)
				}
			}

			_, series, found := strings.Cut(markdown, "## Service over time\n\n"+
				"| Time, s | RSS, MiB | Goroutines | Violations | Last ledger check, s ago | Pool in use |\n"+
				"| --- | --- | --- | --- | --- | --- |\n")
			if !found {
				t.Fatalf("the report has no table of the service over time:\n%s", markdown)
			}
			// The table of the pipeline, when the run has one, comes last.
			series, pipelineSeries, hasPipeline := strings.Cut(series, "\n## Pipeline over time\n\n"+
				"| Time, s | Outbox pending | Oldest pending, s | Consumer lag | Watchdog stalls | Harness RSS, MiB | Harness goroutines |\n"+
				"| --- | --- | --- | --- | --- | --- | --- |\n")
			if rows := strings.Count(series, "\n"); rows != tt.wantRows {
				t.Errorf("the table of the service over time has %d rows, want %d", rows, tt.wantRows)
			}
			if hasPipeline != (tt.wantPipelineRows > 0) {
				t.Errorf("the report has a table of the pipeline over time: %v, want %v", hasPipeline, tt.wantPipelineRows > 0)
			}
			if rows := strings.Count(pipelineSeries, "\n"); rows != tt.wantPipelineRows {
				t.Errorf("the table of the pipeline over time has %d rows, want %d", rows, tt.wantPipelineRows)
			}
		})
	}
}

// DEC-100005 records the two profiles and their first eleven budgets,
// DEC-100073 and DEC-100081 the ledger operations of the soak and its nine
// new ones, DEC-100082 the median of an operation at 20 ms, DEC-100094 and
// DEC-100097 the pipeline and its rates; the eleven budgets of the pipeline
// came with it, and five of them were set anew from the numbers of a laptop
// and of a CI runner: the worst of the two machines times two to three.
// DEC-100107 adds the wait for a server connection in PgBouncer, judged in
// both profiles. A budget made looser turns a soak that should fail into one
// that passes, so a change of the shipped file has to be repeated here,
// where a review sees it.
func TestShippedBudgetsAreTheRecordedOnes(t *testing.T) {
	tests := []struct {
		profile      string
		rate         int
		ledgerRate   int
		pipelineRate int
		duration     time.Duration
		budgets      map[string]float64
	}{
		{
			// Errors only, of the requests and of the ledger alike: a
			// violation of an invariant is an error of the ledger. And zero
			// violations count only while the service keeps checking, so
			// the age of its last check is judged with them. Of the
			// pipeline, the four budgets that are zero: half a minute is
			// enough to lose an event, and too short to judge a latency or
			// a slope.
			profile:      "smoke",
			rate:         20,
			ledgerRate:   10,
			pipelineRate: 20,
			duration:     30 * time.Second,
			budgets: map[string]float64{
				"errors":                      0,
				"ledger_errors":               0,
				"ledger_invariant_violations": 0,
				"reconcile_age_worst_s":       15,
				"pipeline_lost":               0,
				"pipeline_duplicates":         0,
				"pipeline_order_violations":   0,
				"watchdog_stalls":             0,
				"pgbouncer_wait_worst_ms":     100,
			},
		},
		{
			profile:      "soak",
			rate:         100,
			ledgerRate:   50,
			pipelineRate: 100,
			duration:     5 * time.Minute,
			budgets: map[string]float64{
				"latency_p50_ms":                   5,
				"latency_p95_ms":                   20,
				"latency_p99_ms":                   50,
				"latency_worst_ms":                 1000,
				"errors":                           0,
				"hangs":                            0,
				"rss_slope_mib_per_min":            1,
				"rss_peak_mib":                     200,
				"goroutines_slope_per_min":         1,
				"goroutines_peak":                  300,
				"rate_share":                       0.95,
				"ledger_latency_p50_ms":            20,
				"ledger_latency_p95_ms":            50,
				"ledger_latency_p99_ms":            100,
				"ledger_latency_worst_ms":          2000,
				"ledger_errors":                    0,
				"ledger_rate_share":                0.95,
				"ledger_invariant_violations":      0,
				"reconcile_age_worst_s":            15,
				"pool_in_use_share":                0.9,
				"pipeline_lost":                    0,
				"pipeline_duplicates":              0,
				"pipeline_order_violations":        0,
				"watchdog_stalls":                  0,
				"outbox_age_worst_s":               1,
				"consumer_lag_worst":               100,
				"pipeline_latency_p50_ms":          150,
				"pipeline_latency_p99_ms":          500,
				"pipeline_rate_share":              0.95,
				"harness_rss_slope_mib_per_min":    2,
				"harness_goroutines_slope_per_min": 1,
				"pgbouncer_wait_worst_ms":          100,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.profile, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", tt.profile)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if p.Rate != tt.rate {
				t.Errorf("rate = %d requests/s, want %d", p.Rate, tt.rate)
			}
			if p.LedgerRate != tt.ledgerRate {
				t.Errorf("ledger rate = %d operations/s, want %d", p.LedgerRate, tt.ledgerRate)
			}
			if p.PipelineRate != tt.pipelineRate {
				t.Errorf("pipeline rate = %d events/s, want %d", p.PipelineRate, tt.pipelineRate)
			}
			if got := time.Duration(p.Duration); got != tt.duration {
				t.Errorf("duration = %s, want %s", got, tt.duration)
			}

			set := map[string]float64{}
			for _, budget := range p.Budgets.named() {
				if budget.value != nil {
					set[budget.name] = *budget.value
				}
			}
			if len(set) != len(tt.budgets) {
				t.Errorf("budgets set: %v, want exactly %v", set, tt.budgets)
			}
			for name, want := range tt.budgets {
				if got, isSet := set[name]; !isSet || got != want {
					t.Errorf("budget %s = %v (set: %v), want %v", name, got, isSet, want)
				}
			}
		})
	}
}
