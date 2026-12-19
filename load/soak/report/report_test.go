package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// soakReport is the report of a healthy five-minute soak: memory that grows
// by half a MiB a minute from 100 MiB, 60 goroutines, the bets of
// HealthyBets, the chain of HealthyChain and the pools of PgBouncer of
// FiveMinutesOfPgBouncerSamples.
func soakReport(t *testing.T) Report {
	t.Helper()
	p := measuretest.SoakOfFiveMinutes()
	samples := measuretest.FiveMinutesOfSamples(measuretest.Growing(100, 0.5), measuretest.Flat(60))
	chainSamples := measuretest.FiveMinutesOfChainSamples(measuretest.Growing(40, 0.2), measuretest.Flat(20))
	measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), samples, measuretest.HealthyBets(), measuretest.HealthyChain(), chainSamples, measuretest.HealthyRealtime(), measuretest.HealthySettlement())
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	pgbouncerSamples := measuretest.FiveMinutesOfPgBouncerSamples()
	if measured.PgBouncer, err = measure.PgBouncer(pgbouncerSamples); err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	measured.Player, measured.Canary = measuretest.HealthyPlayer(), measuretest.HealthyCanary()
	measured.Site = measuretest.HealthySite()
	measured.Keycloak = &measure.KeycloakOutcome{
		Readings: 60, CPUPercentP50: 40, CPUPercentP95: 120, CPUPercentPeak: 210.5, CPUPeakAtS: 245,
		MemoryFirstMiB: 900, MemoryLastMiB: 950.25, MemoryPeakMiB: 960,
		GC: &measure.GCPauses{Count: 30, Seconds: 0.42, LongestSeconds: 0.031},
	}
	checks := verdict.Judge(p.Budgets, measured)
	return Report{
		Profile:            p.Name,
		StartedAt:          time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC),
		Duration:           p.Duration,
		Rate:               p.Rate,
		BetRate:            p.BetRate,
		FeedRate:           p.FeedRate,
		SiteWarmup:         p.SiteWarmup,
		SiteAgeAtLoadStart: p.SiteWarmup + profile.Duration(12500*time.Millisecond),
		Host:               ThisHost(),
		Passed:             verdict.AllPass(checks),
		Failures:           []string{},
		Checks:             checks,
		Outcome:            &measured,
		Samples:            samples,
		ChainSamples:       chainSamples,
		PgBouncerSamples:   pgbouncerSamples,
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

// A soak report holds the request time p50, p95, p99 and worst, the
// process memory, the goroutines over time and the hangs, the memory slope
// among them; the service's ledger and pools; the bets, their events, the
// outbox, the consumer and the service's line copy, and every PgBouncer
// pool's waits. The JSON file is
// what a program reads, so its field names are part of the report.
func TestWrite_whatASoakMustShow(t *testing.T) {
	base := filepath.Join(t.TempDir(), "soak-20261211T060000Z")
	if err := soakReport(t).Write(base); err != nil {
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

	fieldsOfTheRun(t, document)
	t.Run("memory slope over the last two thirds", func(t *testing.T) { memorySlope(t, document) })
	t.Run("one check for each budget, for each pool where a budget holds per pool", func(t *testing.T) {
		checksOfTheRun(t, document)
	})
	t.Run("the service over time", func(t *testing.T) { samplesOfTheService(t, document) })
	t.Run("the chain over time", func(t *testing.T) { samplesOfTheChain(t, document) })
	t.Run("the pools of PgBouncer", func(t *testing.T) { pgBouncerPools(t, document) })
	t.Run("the topics that grew most in Kafka", func(t *testing.T) { kafkaTopTopics(t, document) })
}

// kafkaTopTopics checks the topics that grew most in the Kafka log, the
// largest growth first.
func kafkaTopTopics(t *testing.T, document map[string]any) {
	topics, present := field(document, "outcome.chain.kafka_log.top_topics")
	if !present {
		t.Fatal("the report has no field outcome.chain.kafka_log.top_topics")
	}
	want := []any{
		map[string]any{"topic": "feed.odds", "growth_mib": 20.0},
		map[string]any{"topic": "line.odds", "growth_mib": 12.5},
		map[string]any{"topic": "bet.events", "growth_mib": 6.0},
	}
	if !reflect.DeepEqual(topics, want) {
		t.Errorf("outcome.chain.kafka_log.top_topics = %v, want %v", topics, want)
	}
}

// fieldsOfTheRun checks the value at every field of the report a program
// reads, one subtest a field.
func fieldsOfTheRun(t *testing.T, document map[string]any) {
	fields := []struct {
		path string
		want any
	}{
		{path: "profile", want: "soak"},
		{path: "started_at", want: "2026-12-11T06:00:00Z"},
		{path: "duration", want: "5m0s"},
		{path: "rate", want: 100.0},
		{path: "bet_rate", want: 50.0},
		{path: "site_warmup", want: "3m0s"},
		{path: "site_age_at_load_start", want: "3m12.5s"},
		{path: "passed", want: true},
		{path: "outcome.requests", want: 30000.0},
		{path: "outcome.rate_share", want: 1.0},
		{path: "outcome.latency_ms.p50", want: 0.5},
		{path: "outcome.latency_ms.worst", want: 20.0},
		{path: "outcome.errors", want: 0.0},
		{path: "outcome.hangs", want: 0.0},
		{path: "outcome.memory_peak_mib", want: 102.5},
		{path: "outcome.goroutines_peak", want: 60.0},
		{path: "outcome.ledger_invariant_violations", want: 0.0},
		{path: "outcome.reconcile_age_worst_s", want: 2.0},
		{path: "outcome.pool_in_use_peak_share.requests", want: 0.1},
		{path: "outcome.pool_in_use_peak_share.worker", want: 0.25},
		{path: "outcome.service_watchdog_stalls", want: 0.0},
		{path: "outcome.outbox_age_worst_s", want: 0.0},
		{path: "outcome.consumer_lag_worst", want: 0.0},
		{path: "outcome.projection_lag_worst_s", want: 0.0},
		{path: "outcome.bets.bets", want: 15000.0},
		{path: "outcome.bets.rate_per_second", want: 50.0},
		{path: "outcome.bets.rate_share", want: 1.0},
		{path: "outcome.bets.answers.accepted", want: 9000.0},
		{path: "outcome.bets.repeats", want: 1500.0},
		{path: "outcome.bets.aborted", want: 20.0},
		{path: "outcome.bets.errors", want: 0.0},
		{path: "outcome.bets.idempotency_violations", want: 0.0},
		{path: "outcome.bets.latency_ms.p99", want: 15.0},
		{path: "outcome.bets.events_lost", want: 0.0},
		{path: "outcome.bets.events_duplicate_effects", want: 0.0},
		{path: "outcome.bets.event_latency_ms.p50", want: 40.0},
		{path: "outcome.bets.event_latency_ms.p99", want: 120.0},
		{path: "outcome.line_selections_peak", want: 500.0},
		{path: "outcome.chain.feed_seed", want: 4242.0},
		{path: "outcome.chain.updates_seen", want: 30100.0},
		{path: "outcome.chain.updates_in_window", want: 30000.0},
		{path: "outcome.chain.feed_rate_share", want: 1.0},
		{path: "outcome.chain.line_updates_seen", want: 27000.0},
		{path: "outcome.chain.tombstones_seen", want: 600.0},
		{path: "outcome.chain.line_latency_ms.p50", want: 8.0},
		{path: "outcome.chain.line_latency_ms.p99", want: 35.0},
		{path: "outcome.chain.line_updates_lost", want: 0.0},
		{path: "outcome.chain.line_updates_excused", want: 0.0},
		{path: "outcome.chain.line_updates_in_flight", want: 0.0},
		{path: "outcome.chain.line_version_regressions", want: 0.0},
		{path: "outcome.chain.line_selections_peak.line-service", want: 500.0},
		{path: "outcome.chain.line_selections_peak.wallet-service", want: 500.0},
		{path: "outcome.chain.restore_s.line-service", want: 1.5},
		{path: "outcome.chain.restore_s.wallet-service", want: 0.8},
		{path: "outcome.chain.line_consumer_lag_worst", want: 2.0},
		{path: "outcome.chain.catalog_age_worst_s", want: 1.0},
		{path: "outcome.chain.redis_used_memory_peak_mib", want: 4.0},
		{path: "outcome.chain.kafka_log.at_start_mib", want: 2.0},
		{path: "outcome.chain.kafka_log.at_end_mib", want: 50.5},
		{path: "outcome.chain.kafka_log.growth_mib", want: 48.5},
		{path: "outcome.chain.line_memory.memory_peak_mib", want: 41.0},
		{path: "outcome.chain.line_goroutines_peak", want: 40.0},
		{path: "outcome.chain.feed_memory.memory_peak_mib", want: 20.0},
		{path: "outcome.chain.feed_goroutines_peak", want: 20.0},
		{path: "outcome.chain.line_watchdog_stalls", want: 0.0},
		{path: "outcome.chain.feed_watchdog_stalls", want: 0.0},
		{path: "outcome.chain.catalog_mismatches", want: 0.0},
		{path: "outcome.chain.catalog_settling", want: 0.0},
		{path: "outcome.bets.unauthorized", want: 300.0},
		{path: "outcome.bets.forbidden", want: 300.0},
		{path: "outcome.bets.rate_limited", want: 600.0},
		{path: "outcome.bets.rate_limited_unexpected", want: 0.0},
		{path: "outcome.bff.memory_peak_mib", want: 30.0},
		{path: "outcome.bff.raw_memory_slope_mib_per_min", want: 0.0},
		{path: "outcome.bff.goroutines_peak", want: 25.0},
		{path: "outcome.bff.watchdog_stalls", want: 0.0},
		{path: "outcome.bff.redis_pool_peak_share", want: 0.25},
		{path: "outcome.bff.rate_limit_failures", want: 0.0},
		{path: "outcome.bff.redis_pool_timeouts", want: 0.0},
		{path: "outcome.bff.redis_pool_waits", want: 0.0},
		{path: "outcome.bff.redis_pool_wait_s", want: 0.0},
		{path: "outcome.pool_in_use_peak_share.bff redis", want: 0.25},
		{path: "outcome.realtime.deltas_before_load", want: 110000.0},
		{path: "outcome.site.heap_total_slope_mib_per_min", want: 0.02},
		{path: "outcome.site.heap_total_peak_mib", want: 48.0},
		{path: "outcome.site.new_space_peak_mib", want: 16.0},
		{path: "outcome.site.outside_heap_slope_mib_per_min", want: 0.08},
		{path: "outcome.site.outside_heap_peak_mib", want: 74.0},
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
}

// memorySlope checks the slope of the memory of the service, less the
// reserve of its runtime, and the raw slope beside it; the site, which is
// not Go, has none.
func memorySlope(t *testing.T, document map[string]any) {
	for _, path := range []string{"outcome.memory_slope_mib_per_min", "outcome.raw_memory_slope_mib_per_min"} {
		got, _ := field(document, path)
		slope, isNumber := got.(float64)
		if !isNumber || !measuretest.Near(slope, 0.5) {
			t.Errorf("%s = %v, want 0.5", path, got)
		}
	}
	if got, present := field(document, "outcome.site.raw_memory_slope_mib_per_min"); present {
		t.Errorf("outcome.site.raw_memory_slope_mib_per_min = %v, want none", got)
	}
}

// checksOfTheRun counts the checks of the report and the fields of each.
func checksOfTheRun(t *testing.T, document map[string]any) {
	checks, _ := document["checks"].([]any)
	// The pool budget, the two PgBouncer budgets, the two chain budgets
	// held per process, the dead-letter budget and the settlement lag
	// budget are a check each: the two pools
	// of wallet-service judged by their share and the one of
	// settlement-service (the background and BFF's Redis pool are
	// judged by their waits, budgets of their own), two pools, three
	// copies of the line and three services that open, six consumer
	// groups, and the three groups of the settlement. The heap slope of
	// the site adds the check of its live heap readings.
	if want := len(measuretest.SoakOfFiveMinutes().Budgets.Named()) - 7 + 3 + 2*2 + 3*2 + 6 + 3 + 1; len(checks) != want {
		t.Fatalf("the report has %d checks, want %d", len(checks), want)
	}
	for _, entry := range checks {
		c, _ := entry.(map[string]any)
		for _, key := range []string{"name", "unit", "value", "budget", "at_least", "pass"} {
			if _, present := c[key]; !present {
				t.Errorf("check %v has no field %s", c["name"], key)
			}
		}
	}
}

// samplesOfTheService checks the samples of the service: one a sample of the
// run, the last of them holding every field and the pools.
func samplesOfTheService(t *testing.T, document map[string]any) {
	samples, _ := document["samples"].([]any)
	if len(samples) != 61 {
		t.Fatalf("the report has %d samples, want the 61 of the run", len(samples))
	}
	last, _ := samples[len(samples)-1].(map[string]any)
	want := map[string]any{
		"at_seconds": 300.0, "rss_mib": 102.5, "heap_inuse_mib": 0.0, "runtime_reserve_mib": 3.0, "goroutines": 60.0,
		"ledger_invariant_violations": 0.0, "reconcile_age_seconds": 2.0, "watchdog_stalls": 0.0,
		"outbox_pending_rows": 0.0, "outbox_oldest_age_seconds": 0.0, "consumer_lag": 0.0, "projection_lag_seconds": 0.0,
		"line_selections": 500.0, "settlement_consumer_lag": 0.0,
	}
	if len(last) != len(want)+1 {
		t.Errorf("last sample = %v, want exactly the fields of %v and the pools", last, want)
	}
	for key, value := range want {
		if last[key] != value {
			t.Errorf("last sample: %s = %v, want %v", key, last[key], value)
		}
	}
	if requests, _ := field(last, "pools.requests.max"); requests != 10.0 {
		t.Errorf("last sample: the size of the pool of the requests = %v, want 10", requests)
	}
}

// samplesOfTheChain checks the samples of the chain, which carry every
// process beside line-service and feed-simulator.
func samplesOfTheChain(t *testing.T, document map[string]any) {
	samples, _ := document["chain_samples"].([]any)
	if len(samples) != 61 {
		t.Fatalf("the report has %d samples of the chain, want the 61 of the run", len(samples))
	}
	last, _ := samples[len(samples)-1].(map[string]any)
	want := map[string]any{
		"at_seconds": 300.0, "line_rss_mib": 41.0, "line_heap_inuse_mib": 0.0, "line_runtime_reserve_mib": 2.0, "line_goroutines": 40.0, "line_selections": 500.0,
		"line_watchdog_stalls": 0.0, "line_consumer_lag": 2.0, "catalog_age_seconds": 1.0,
		"feed_rss_mib": 20.0, "feed_heap_inuse_mib": 0.0, "feed_runtime_reserve_mib": 1.5, "feed_goroutines": 20.0, "feed_watchdog_stalls": 0.0,
		"redis_used_memory_mib": 4.0,
		"bff_rss_mib":           30.0, "bff_heap_inuse_mib": 0.0, "bff_runtime_reserve_mib": 3.0, "bff_goroutines": 25.0, "bff_watchdog_stalls": 0.0, "bff_redis_in_use": 2.0,
		"bff_rate_limit_failures": 0.0, "bff_redis_pool_timeouts": 0.0, "bff_redis_pool_wait_seconds": 0.0, "bff_requests_in_flight": 0.0,
		"realtime_rss_mib": 25.0, "realtime_heap_inuse_mib": 0.0, "realtime_runtime_reserve_mib": 2.5, "realtime_goroutines": 230.0, "realtime_connections": 101.0,
		"realtime_line_selections": 500.0, "realtime_projection_lag_seconds": 0.0,
		"realtime_messages_skipped": 0.0, "realtime_watchdog_stalls": 0.0,
		"settlement_rss_mib": 30.0, "settlement_heap_inuse_mib": 0.0, "settlement_runtime_reserve_mib": 2.0, "settlement_goroutines": 150.0, "settlement_outbox_oldest_age_seconds": 0.2,
		"settlement_pool_in_use": 3.0, "settlement_watchdog_stalls": 0.0,
	}
	if lags, _ := field(last, "settlement_consumer_lag.settlement-bets"); lags != 4.0 {
		t.Errorf("last sample of the chain: the lag of settlement-bets = %v, want 4", lags)
	}
	// The lags of the settlement are one field, an object by group, and
	// the site another, its /metrics in bytes.
	if len(last) != len(want)+2 {
		t.Errorf("last sample of the chain = %v, want exactly the fields of %v", last, want)
	}
	for key, value := range want {
		if last[key] != value {
			t.Errorf("last sample of the chain: %s = %v, want %v", key, last[key], value)
		}
	}
	for path, value := range map[string]any{
		"site.heap_total_bytes": 48.0 * measure.MiB, "site.heap_physical_bytes": 46.0 * measure.MiB,
		"site.heap_space_bytes.new_space": 16.0 * measure.MiB,
	} {
		if got, _ := field(last, path); got != value {
			t.Errorf("last sample of the chain: %s = %v, want %v", path, got, value)
		}
	}
}

// pgBouncerPools checks the pools of PgBouncer and their samples.
func pgBouncerPools(t *testing.T, document map[string]any) {
	pools, _ := field(document, "outcome.pgbouncer")
	list, _ := pools.([]any)
	if len(list) != 2 {
		t.Fatalf("outcome.pgbouncer = %v, want the two pools", pools)
	}
	second, _ := list[1].(map[string]any)
	for key, value := range map[string]any{"database": "wallet_load", "wait_worst_ms": 12.25, "transactions": 9000.0, "wait_total_ms": 45.0, "wait_per_transaction_ms": 0.005} {
		if second[key] != value {
			t.Errorf("outcome.pgbouncer[1].%s = %v, want %v", key, second[key], value)
		}
	}
	samples, _ := document["pgbouncer_samples"].([]any)
	if len(samples) != 61 {
		t.Fatalf("the report has %d samples of PgBouncer, want the 61 of the run", len(samples))
	}
}
