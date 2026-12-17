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
// by half a MiB a minute from 100 MiB, 60 goroutines, the bets of
// healthyBets, the chain of healthyChain and the pools of PgBouncer of
// fiveMinutesOfPgBouncerSamples.
func soakReport(t *testing.T) report {
	t.Helper()
	p := soakOfFiveMinutes()
	samples := fiveMinutesOfSamples(growing(100, 0.5), flat(60))
	chainSamples := fiveMinutesOfChainSamples(growing(40, 0.2), flat(20))
	measured, err := measure(p, healthySummary(), samples, healthyBets(), healthyChain(), chainSamples, healthyRealtime(), healthySettlement())
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	pgbouncerSamples := fiveMinutesOfPgBouncerSamples()
	if measured.PgBouncer, err = measurePgBouncer(pgbouncerSamples); err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	measured.Player, measured.Canary = healthyPlayer(), healthyCanary()
	measured.Site = healthySite()
	measured.Keycloak = &keycloakOutcome{
		Readings: 60, CPUPercentP50: 40, CPUPercentP95: 120, CPUPercentPeak: 210.5, CPUPeakAtS: 245,
		MemoryFirstMiB: 900, MemoryLastMiB: 950.25, MemoryPeakMiB: 960,
		GC: &gcPauses{Count: 30, Seconds: 0.42, LongestSeconds: 0.031},
	}
	checks := judge(p.Budgets, measured)
	return report{
		Profile:          p.Name,
		StartedAt:        time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC),
		Duration:         p.Duration,
		Rate:             p.Rate,
		BetRate:          p.BetRate,
		FeedRate:         p.FeedRate,
		Host:             thisHost(),
		Passed:           allPass(checks),
		Failures:         []string{},
		Checks:           checks,
		Outcome:          &measured,
		Samples:          samples,
		ChainSamples:     chainSamples,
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

// RM-0001 AC-06, PRA-STAB-SOAK: the report of a soak holds the request time p50,
// p95, p99 and worst, the memory of the process, the goroutines over time and
// the hangs, with the memory slope of PRA-STAB-SLOPE; the state of the ledger
// and of the pools of the service; since RM-0005 the bets, their events,
// the outbox, the consumer and the copy of the line of the service, and the
// waits of every pool in PgBouncer. The JSON file is what a program reads,
// so its field names are part of the report.
func TestReportFileHoldsWhatASoakMustShow(t *testing.T) {
	base := filepath.Join(t.TempDir(), "soak-20261211T060000Z")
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
		{path: "started_at", want: "2026-12-11T06:00:00Z"},
		{path: "duration", want: "5m0s"},
		{path: "rate", want: 100.0},
		{path: "bet_rate", want: 50.0},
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
		{path: "outcome.bff.goroutines_peak", want: 25.0},
		{path: "outcome.bff.watchdog_stalls", want: 0.0},
		{path: "outcome.bff.redis_pool_peak_share", want: 0.25},
		{path: "outcome.bff.rate_limit_failures", want: 0.0},
		{path: "outcome.bff.redis_pool_timeouts", want: 0.0},
		{path: "outcome.bff.redis_pool_waits", want: 0.0},
		{path: "outcome.bff.redis_pool_wait_s", want: 0.0},
		{path: "outcome.pool_in_use_peak_share.bff redis", want: 0.25},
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
		got, _ := field(document, "outcome.memory_slope_mib_per_min")
		slope, isNumber := got.(float64)
		if !isNumber || !near(slope, 0.5) {
			t.Errorf("outcome.memory_slope_mib_per_min = %v, want 0.5", got)
		}
	})

	t.Run("one check for each budget, for each pool where a budget holds per pool", func(t *testing.T) {
		checks, _ := document["checks"].([]any)
		// The budget of the pools, the two of PgBouncer, the two of the
		// chain that hold per process, the one of the dead letters and the
		// one of the lag of the settlement are a check each: the two pools
		// of wallet-service judged by their share and the one of
		// settlement-service (the background and BFF's Redis pool are
		// judged by their waits, budgets of their own), two pools, three
		// copies of the line and three services that open, six consumer
		// groups, and the three groups of the settlement. The heap slope of
		// the site adds the check of its live heap readings.
		if want := len(soakOfFiveMinutes().Budgets.named()) - 7 + 3 + 2*2 + 3*2 + 6 + 3 + 1; len(checks) != want {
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
	})

	t.Run("the service over time", func(t *testing.T) {
		samples, _ := document["samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		want := map[string]any{
			"at_seconds": 300.0, "rss_mib": 102.5, "heap_inuse_mib": 0.0, "goroutines": 60.0,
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
	})

	t.Run("the chain over time", func(t *testing.T) {
		samples, _ := document["chain_samples"].([]any)
		if len(samples) != 61 {
			t.Fatalf("the report has %d samples of the chain, want the 61 of the run", len(samples))
		}
		last, _ := samples[len(samples)-1].(map[string]any)
		want := map[string]any{
			"at_seconds": 300.0, "line_rss_mib": 41.0, "line_heap_inuse_mib": 0.0, "line_goroutines": 40.0, "line_selections": 500.0,
			"line_watchdog_stalls": 0.0, "line_consumer_lag": 2.0, "catalog_age_seconds": 1.0,
			"feed_rss_mib": 20.0, "feed_heap_inuse_mib": 0.0, "feed_goroutines": 20.0, "feed_watchdog_stalls": 0.0,
			"redis_used_memory_mib": 4.0,
			"bff_rss_mib":           30.0, "bff_heap_inuse_mib": 0.0, "bff_goroutines": 25.0, "bff_watchdog_stalls": 0.0, "bff_redis_in_use": 2.0,
			"bff_rate_limit_failures": 0.0, "bff_redis_pool_timeouts": 0.0, "bff_redis_pool_wait_seconds": 0.0, "bff_requests_in_flight": 0.0,
			"realtime_rss_mib": 25.0, "realtime_heap_inuse_mib": 0.0, "realtime_goroutines": 230.0, "realtime_connections": 101.0,
			"realtime_line_selections": 500.0, "realtime_projection_lag_seconds": 0.0,
			"realtime_messages_skipped": 0.0, "realtime_watchdog_stalls": 0.0,
			"settlement_rss_mib": 30.0, "settlement_heap_inuse_mib": 0.0, "settlement_goroutines": 150.0, "settlement_outbox_oldest_age_seconds": 0.2,
			"settlement_pool_in_use": 3.0, "settlement_watchdog_stalls": 0.0,
		}
		if lags, _ := field(last, "settlement_consumer_lag.settlement-bets"); lags != 4.0 {
			t.Errorf("last sample of the chain: the lag of settlement-bets = %v, want 4", lags)
		}
		// The lags of the settlement are one field, an object by group.
		if len(last) != len(want)+1 {
			t.Errorf("last sample of the chain = %v, want exactly the fields of %v", last, want)
		}
		for key, value := range want {
			if last[key] != value {
				t.Errorf("last sample of the chain: %s = %v, want %v", key, last[key], value)
			}
		}
	})

	t.Run("the pools of PgBouncer", func(t *testing.T) {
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
	})
}

// tableRows is the number of rows of the table under the heading, and zero
// when the report has no such heading.
func tableRows(t *testing.T, markdown, heading string) int {
	t.Helper()
	_, under, found := strings.Cut(markdown, heading+"\n\n")
	if !found {
		return 0
	}
	table, _, _ := strings.Cut(under, "\n#")
	// The header and the line under it, then a row a sample.
	return strings.Count(strings.TrimRight(table, "\n"), "\n") - 1
}

// The Markdown file is the report a person reads and the pull request quotes.
func TestMarkdownReport(t *testing.T) {
	passing := soakReport(t)

	exceeded := soakReport(t)
	exceeded.Outcome.Hangs, exceeded.Outcome.Errors = 2, 2
	exceeded.Checks = judge(soakOfFiveMinutes().Budgets, *exceeded.Outcome)
	exceeded.Passed = allPass(exceeded.Checks)

	// The bets went wrong: a call failed, a key got two answers, an event
	// never came.
	broken := soakReport(t)
	broken.Outcome.Bets.Errors, broken.Outcome.Bets.FirstError = 1, "PlaceBet: rpc error: code = Internal"
	broken.Outcome.Bets.IdempotencyViolations, broken.Outcome.Bets.FirstViolation = 1, "the key k got two answers"
	broken.Outcome.Bets.EventsLost, broken.Outcome.Bets.FirstEventProblem = 1, "no BetAccepted of the bet b"
	broken.Failures = []string{"no bet was answered PLACE_BET_REJECTION_CODE_ODDS_CHANGED: the scenario did not reach that rule"}
	broken.Checks = judge(soakOfFiveMinutes().Budgets, *broken.Outcome)
	broken.Passed = false

	// A profile that places no bets and has no feed.
	requestsOnly := soakReport(t)
	requestsOnly.BetRate, requestsOnly.Outcome.Bets = 0, nil
	requestsOnly.FeedRate, requestsOnly.Outcome.Chain, requestsOnly.ChainSamples = 0, nil, nil
	requestsOnly.Checks = judge(soakOfFiveMinutes().Budgets, *requestsOnly.Outcome)

	// BFF's Redis pool was full and kept requests waiting for 1.5 s.
	waited := soakReport(t)
	waited.Outcome.PoolInUsePeakShare[bffRedisPool], waited.Outcome.BFF.RedisPoolPeakShare = 1, 1
	waited.Outcome.BFF.RedisPoolWaits, waited.Outcome.BFF.RedisPoolWaitS = 40, 1.5
	waited.Checks = judge(soakOfFiveMinutes().Budgets, *waited.Outcome)
	waited.Passed = allPass(waited.Checks)

	// A profile that does not judge the waits in PgBouncer.
	withoutPgBouncer := soakReport(t)
	withoutPgBouncer.Outcome.PgBouncer, withoutPgBouncer.PgBouncerSamples = nil, nil
	withoutPgBouncer.Checks = judge(soakOfFiveMinutes().Budgets, *withoutPgBouncer.Outcome)

	// Keycloak fell behind for a moment: the sign-ins and the renewals were
	// repeated, by the harness and by k6, and its container could not be
	// read.
	repeated := soakReport(t)
	repeated.Outcome.Player.SigninRetries, repeated.Outcome.Player.RefreshRetries = 2, 1
	repeated.Outcome.SigninRetries, repeated.Outcome.RefreshRetries = 2, 0
	repeated.Outcome.Keycloak = &keycloakOutcome{StatsFailures: 1, FirstFailure: "the container keycloak is not running"}
	repeated.Outcome.BFF.KeycloakWaits, repeated.Outcome.BFF.KeycloakWaitP99Ms, repeated.Outcome.BFF.KeycloakWaitWorstMs = 1200, 750, 1000
	repeated.Outcome.BFF.OpenOverloaded = 118
	repeated.Checks = judge(soakOfFiveMinutes().Budgets, *repeated.Outcome)
	repeated.Passed = allPass(repeated.Checks)

	// A run with nothing measured: the service crashed under load.
	crashed := soakReport(t)
	crashed.Passed, crashed.Outcome, crashed.Checks = false, nil, nil
	crashed.Failures = []string{"the service exited during the run: exit status 2"}
	crashed.Samples, crashed.ChainSamples = crashed.Samples[:7], crashed.ChainSamples[:7]

	tests := []struct {
		name   string
		report report
		// want are lines of the report; wantAbsent must not be in it.
		want       []string
		wantAbsent []string
		// wantRows is the number of rows in the table of the service over
		// time, wantChainRows in the table of the chain over time.
		wantRows      int
		wantChainRows int
	}{
		{
			name:   "a soak within its budgets",
			report: passing,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /catalog/events of BFF at 100 requests/s for 5m0s",
				"- Bets: 50 POST /bets/s through BFF against the line of line-service, 100 players of Keycloak in USD, EUR, USDT, registered in player-service through BFF",
				"- Chain: feed-simulator at 100 updates of odds/s with the seed 4242, line-service, wallet-service",
				"| Requests | 30000, 100 per second, 100% of the target rate |",
				"| Pool requests of wallet-service in use, highest in a sample | 10% |",
				"| Pool worker of wallet-service in use, highest in a sample, no budget | 25% |",
				"| Pool bff redis of BFF in use, highest in a sample, no budget | 25% |",
				"| Requests that waited for a Redis pool turn over the run, time waited | 0, 0 s |",
				"| BFF Redis pool wait, s | 0 | <= 1 | ok |",
				"## Bets",
				"| Bets | 15000, 50 per second, 100% of the target rate |",
				"| Answered accepted | 9000 |",
				"| Answered PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED | 3000 |",
				"| Keys sent again | 1500 |",
				"| Calls answered ABORTED while another call of their key ran | 20 |",
				"| PlaceBet latency p50 / p95 / p99 / worst, ms | 4 / 9 / 15 / 60 |",
				"| BetAccepted latency p50 / p95 / p99 / worst, ms | 40 / 90 / 120 / 300 |",
				"## PgBouncer",
				"| wallet_load/wallet | 12.25 | 3 | 9000 | 45 | 0.005 |",
				"| bet p99, ms | 15 | <= 100 | ok |",
				"| PgBouncer wait per transaction wallet_load/wallet, ms | 0.005 | <= 5 | ok |",
				"## Chain",
				"| Seed of the feed | 4242 |",
				"| Updates of odds read from feed.odds | 30100, 30000 inside the load, 100% of the target rate |",
				"| States of the line read from line.odds | 27000, and 600 tombstones |",
				"| Feed to line latency p50 / p95 / p99 / worst, ms | 8 / 20 / 35 / 120 |",
				"| Updates lost | 0, 0 excused by the close of their market, 0 still on their way |",
				"| Selections of the line of line-service, highest in a sample | 500 |",
				"| Selections of the line of wallet-service, highest in a sample | 500 |",
				"| Time line-service took to open | 1.5 s |",
				"| Time wallet-service took to open | 0.8 s |",
				"| Mismatches of the catalog in Redis | 0, 0 matches still settling |",
				"| RSS of line-service | slope 0.2 MiB/min, peak 41 MiB |",
				"| RSS of feed-simulator | slope 0 MiB/min, peak 20 MiB |",
				"| line updates lost, updates | 0 | <= 0 | ok |",
				"| catalog mismatches, mismatches | 0 | <= 0 | ok |",
				"| restore line-service, s | 1.5 | <= 10 | ok |",
				"| line selections peak wallet-service, selections | 500 | <= 800 | ok |",
				"| feed rate, % of target | 100 | >= 95 | ok |",
				"| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | 0, 0, 0, 0 |",
				"| k6 users' repeats after a 503: POST /signin, POST /token/refresh | 0, 0 |",
				"| signin retries, repeats | 0 | <= 3 | ok |",
				"| refresh retries, repeats | 0 | <= 3 | ok |",
				"## Keycloak, not judged",
				"| Container readings; failed: docker stats, metrics | 60; 0, 0 |",
				"| CPU, % of one CPU: p50 / p95 / peak; the peak's second into the load | 40 / 120 / 210.5; 245 |",
				"| Container memory: first, last, peak, MiB | 900, 950.25, 960 |",
				"| JVM collector pauses over the load: count, s in all, longest s | 30, 0.42, 0.031 |",
				"| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | 0; 0 / 0 |",
				"| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | 0 |",
			},
			wantAbsent:    []string{"EXCEEDED", "## Failures", "First error", "First violation", "First failed reading"},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:   "a soak whose bets went wrong",
			report: broken,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- no bet was answered PLACE_BET_REJECTION_CODE_ODDS_CHANGED: the scenario did not reach that rule",
				"| First error | PlaceBet: rpc error: code = Internal |",
				"| First violation | the key k got two answers |",
				"| First problem of the events | no BetAccepted of the bet b |",
				"| bet errors, calls | 1 | <= 0 | EXCEEDED |",
				"| idempotency violations, keys | 1 | <= 0 | EXCEEDED |",
				"| events lost, events | 1 | <= 0 | EXCEEDED |",
			},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:   "a soak whose sign-ins and renewals were repeated",
			report: repeated,
			want: []string{
				"# Load report: soak, FAIL",
				"| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | 0, 0, 2, 1 |",
				"| k6 users' repeats after a 503: POST /signin, POST /token/refresh | 2, 0 |",
				"| signin retries, repeats | 4 | <= 3 | EXCEEDED |",
				"| refresh retries, repeats | 1 | <= 3 | ok |",
				"| Container readings; failed: docker stats, metrics | 0; 1, 0 |",
				"| First failed reading | the container keycloak is not running |",
				"| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | 1200; 750 / 1000 |",
				"| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | 118 |",
			},
			wantAbsent:    []string{"| CPU, % of one CPU", "JVM collector pauses"},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:   "a soak whose BFF Redis pool waited",
			report: waited,
			want: []string{
				"# Load report: soak, FAIL",
				"| Pool bff redis of BFF in use, highest in a sample, no budget | 100% |",
				"| Requests that waited for a Redis pool turn over the run, time waited | 40, 1.5 s |",
				"| BFF Redis pool wait, s | 1.5 | <= 1 | EXCEEDED |",
			},
			wantAbsent:    []string{"pool in use peak bff redis", "Pool of Redis in use"},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:       "a run without bets",
			report:     requestsOnly,
			want:       []string{"# Load report: soak, PASS"},
			wantAbsent: []string{"- Bets:", "## Bets", "bet p50", "- Chain:", "## Chain", "line updates lost"},
			wantRows:   61,
		},
		{
			name:          "a run that does not judge the waits in PgBouncer",
			report:        withoutPgBouncer,
			want:          []string{"# Load report: soak, PASS"},
			wantAbsent:    []string{"PgBouncer"},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:          "a soak with hangs",
			report:        exceeded,
			want:          []string{"# Load report: soak, FAIL", "| hangs, requests | 2 | <= 0 | EXCEEDED |"},
			wantRows:      61,
			wantChainRows: 61,
		},
		{
			name:   "a run the service did not survive",
			report: crashed,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- the service exited during the run: exit status 2",
			},
			wantAbsent:    []string{"## Measured", "## Budgets", "## Chain\n"},
			wantRows:      7,
			wantChainRows: 7,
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
			if rows := tableRows(t, markdown, "## Service over time"); rows != tt.wantRows {
				t.Errorf("the table of the service over time has %d rows, want %d", rows, tt.wantRows)
			}
			if rows := tableRows(t, markdown, "## Chain over time"); rows != tt.wantChainRows {
				t.Errorf("the table of the chain over time has %d rows, want %d", rows, tt.wantChainRows)
			}
		})
	}
}

// DEC-100005 records the two profiles and their first eleven budgets; the
// ledger (DEC-100073, DEC-100081, DEC-100082) and the pipeline of the
// harness (DEC-100094, DEC-100097) added theirs, and DEC-100107 the wait in
// PgBouncer. RM-0005 replaces the loads of the harness with the bets
// through the service (DEC-100112): their budgets go with them, and the
// bets bring eleven of their own, the lag of the line and the wait per
// transaction of every pool of PgBouncer (DEC-100110); the outbox and the
// consumer are those of the service now. A budget made looser turns a soak
// that should fail into one that passes, so a change of the shipped file
// has to be repeated here, where a review sees it.
func TestShippedBudgetsAreTheRecordedOnes(t *testing.T) {
	tests := []struct {
		profile  string
		rates    [5]int // rate, bet_rate, read_rate, feed_rate, player_rate
		duration time.Duration
		budgets  map[string]float64
	}{
		{
			// Errors only: of the requests, of the bets, of their keys and
			// events, of the ledger, with the age of its check; half a
			// minute is too short to judge a latency or a slope.
			profile:  "smoke",
			rates:    [5]int{20, 10, 4, 20, 1},
			duration: 30 * time.Second,
			budgets: map[string]float64{
				"errors":                         0,
				"bet_errors":                     0,
				"idempotency_violations":         0,
				"events_lost":                    0,
				"events_duplicate_effects":       0,
				"ledger_invariant_violations":    0,
				"reconcile_age_worst_s":          15,
				"watchdog_stalls":                0,
				"dlq_messages":                   0,
				"pgbouncer_wait_worst_ms":        100,
				"line_updates_lost":              0,
				"line_version_regressions":       0,
				"catalog_mismatches":             0,
				"redis_used_memory_growth_mib":   0.5,
				"line_names_keys_end":            30,
				"line_names_missing":             0,
				"rate_limited_unexpected":        0,
				"bff_rate_limit_failures":        0,
				"bff_redis_pool_timeouts":        0,
				"realtime_events_missed":         0,
				"realtime_seq_violations":        0,
				"realtime_unexpected_closes":     0,
				"realtime_guest_personal_events": 0,
				"realtime_messages_skipped":      0,
				"settlement_unsettled_end":       0,
				"settlement_money_mismatches":    0,
				"settlement_stale_applied":       0,
				// player-service, its players and the canary, RM-0010.
				"player_events_lost":           0,
				"player_projection_mismatches": 0,
				"signin_latency_p99_ms":        1000,
				"pii_canary_hits":              0,
				// The site, RM-100001: its errors, its watchdog and its
				// worst stall of the event loop.
				"site_5xx_share":           0,
				"site_loop_delay_worst_ms": 400,
				"site_watchdog_stalls":     0,
			},
		},
		{
			profile:  "soak",
			rates:    [5]int{100, 50, 20, 100, 1},
			duration: 5 * time.Minute,
			budgets: map[string]float64{
				"latency_p50_ms":              5,
				"latency_p95_ms":              20,
				"latency_p99_ms":              50,
				"latency_worst_ms":            1000,
				"errors":                      0,
				"hangs":                       0,
				"memory_slope_mib_per_min":    1,
				"heap_slope_mib_per_min":      1,
				"memory_peak_mib":             200,
				"goroutines_slope_per_min":    1,
				"goroutines_peak":             400,
				"rate_share":                  0.95,
				"ledger_invariant_violations": 0,
				"reconcile_age_worst_s":       15,
				"pool_in_use_share":           0.9,
				"worker_pool_acquire_wait_s":  1,
				"watchdog_stalls":             0,
				"dlq_messages":                0,
				"outbox_age_worst_s":          1,
				"consumer_lag_worst":          100,
				"projection_lag_worst_s":      5,
				"bet_latency_p50_ms":          20,
				"bet_latency_p95_ms":          50,
				"bet_latency_p99_ms":          100,
				"bet_latency_worst_ms":        2000,
				"bet_errors":                  0,
				"bet_rate_share":              0.95,
				"idempotency_violations":      0,
				"events_lost":                 0,
				"events_duplicate_effects":    0,
				"event_latency_p50_ms":        150,
				"event_latency_p99_ms":        500,
				// BFF, RM-0007.
				"rate_limited_unexpected":      0,
				"bff_memory_slope_mib_per_min": 1,
				"bff_heap_slope_mib_per_min":   1,
				"bff_memory_peak_mib":          150,
				"bff_goroutines_slope_per_min": 1,
				"bff_goroutines_peak":          300,
				"bff_rate_limit_failures":      0,
				"bff_redis_pool_timeouts":      0,
				"bff_redis_pool_wait_s":        1,
				"pgbouncer_wait_worst_ms":      100,
				"pgbouncer_wait_per_xact_ms":   5,
				// realtime-service, RM-0008.
				"realtime_memory_slope_mib_per_min": 1,
				"realtime_heap_slope_mib_per_min":   1,
				"realtime_memory_peak_mib":          100,
				"realtime_goroutines_slope_per_min": 1,
				"realtime_goroutines_peak":          600,
				"realtime_goroutines_end_excess":    4,
				"realtime_connections_end":          0,
				"realtime_delta_latency_p50_ms":     5,
				"realtime_delta_latency_p99_ms":     15,
				"realtime_event_latency_p99_ms":     300,
				"realtime_events_missed":            0,
				"realtime_seq_violations":           0,
				"realtime_unexpected_closes":        0,
				"realtime_guest_personal_events":    0,
				"realtime_messages_skipped":         0,
				"realtime_projection_lag_worst_s":   5,
				"realtime_shutdown_worst_s":         1,
				// The chain of the feed, RM-0006.
				"feed_rate_share":               0.95,
				"line_latency_p50_ms":           3,
				"line_latency_p99_ms":           9,
				"line_updates_lost":             0,
				"line_version_regressions":      0,
				"line_consumer_lag_worst":       15,
				"line_selections_peak":          1500,
				"line_restore_worst_s":          1,
				"catalog_age_worst_s":           3,
				"catalog_mismatches":            0,
				"redis_used_memory_growth_mib":  1.5,
				"line_names_keys_end":           40,
				"line_names_missing":            0,
				"line_memory_slope_mib_per_min": 1,
				"line_heap_slope_mib_per_min":   1,
				"line_memory_peak_mib":          100,
				"line_goroutines_slope_per_min": 1,
				"line_goroutines_peak":          400,
				"feed_memory_slope_mib_per_min": 1,
				"feed_heap_slope_mib_per_min":   1,
				"feed_memory_peak_mib":          80,
				"feed_goroutines_slope_per_min": 1,
				"feed_goroutines_peak":          40,
				// settlement-service and the settlement, RM-0009.
				"settlement_memory_slope_mib_per_min": 1,
				"settlement_heap_slope_mib_per_min":   1,
				"settlement_memory_peak_mib":          100,
				"settlement_goroutines_slope_per_min": 1,
				"settlement_goroutines_peak":          300,
				"settlement_latency_p50_ms":           750,
				"settlement_latency_p99_ms":           8000,
				"settlement_unsettled_end":            0,
				"settlement_money_mismatches":         0,
				"settlement_stale_applied":            0,
				"settlement_outbox_age_worst_s":       1,
				"settlement_consumer_lag_worst":       150,
				// player-service, its players and the canary, RM-0010.
				"player_memory_slope_mib_per_min": 1,
				"player_heap_slope_mib_per_min":   1,
				"player_memory_peak_mib":          100,
				"player_goroutines_slope_per_min": 1,
				"player_goroutines_peak":          300,
				"player_latency_p99_ms":           200,
				"signin_latency_p99_ms":           1000,
				"player_outbox_age_worst_s":       1,
				"player_pool_acquire_wait_s":      1,
				"player_events_lost":              0,
				"player_projection_mismatches":    0,
				"player_signup_retries":           3,
				"player_erase_retries":            3,
				"signin_retries":                  3,
				"refresh_retries":                 3,
				"pii_canary_hits":                 0,
				// The site and web-proxy, RM-100001 (MEC-WEB, «Выдержка»).
				"site_ttfb_p50_ms":               25,
				"site_ttfb_p95_ms":               75,
				"site_ttfb_p99_ms":               175,
				"site_5xx_share":                 0,
				"site_memory_slope_mib_per_min":  1,
				"site_heap_slope_mib_per_min":    1,
				"site_memory_peak_mib":           500,
				"site_loop_delay_p99_ms":         100,
				"site_loop_delay_worst_ms":       700,
				"site_watchdog_stalls":           0,
				"proxy_memory_slope_mib_per_min": 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.profile, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", tt.profile)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := [5]int{p.Rate, p.BetRate, p.ReadRate, p.FeedRate, p.PlayerRate}; got != tt.rates {
				t.Errorf("rates = %v, want %v", got, tt.rates)
			}
			if got := time.Duration(p.Duration); got != tt.duration {
				t.Errorf("duration = %s, want %s", got, tt.duration)
			}
			// Both profiles correct a share of the results, so that a run
			// settles bets again: the smoke at the stop of the feed.
			if p.ResultCorrectionShare != 0.05 {
				t.Errorf("result_correction_share = %v, want 0.05", p.ResultCorrectionShare)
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

// The report names the processor of its host: the first model name of
// /proc/cpuinfo on Linux.
func TestModelName(t *testing.T) {
	tests := []struct{ cpuinfo, want string }{
		{"processor\t: 0\nvendor_id\t: AuthenticAMD\nmodel name\t: AMD EPYC 7763 64-Core Processor\n\nprocessor\t: 1\nmodel name\t: AMD EPYC 7763 64-Core Processor\n", "AMD EPYC 7763 64-Core Processor"},
		{"processor\t: 0\nBogoMIPS\t: 50.00\nCPU implementer\t: 0x41\n", "unknown"},
		{"", "unknown"},
	}
	for _, tt := range tests {
		if got := modelName(tt.cpuinfo); got != tt.want {
			t.Errorf("modelName(%q) = %q, want %q", tt.cpuinfo, got, tt.want)
		}
	}
	if thisHost().CPUModel == "" {
		t.Error("the host has an empty model of CPU")
	}
}
