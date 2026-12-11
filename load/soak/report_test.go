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
// healthyBets, and the pools of PgBouncer of fiveMinutesOfPgBouncerSamples.
func soakReport(t *testing.T) report {
	t.Helper()
	p := soakOfFiveMinutes()
	samples := fiveMinutesOfSamples(growing(100, 0.5), flat(60))
	measured, err := measure(p, healthySummary(), samples, healthyBets())
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	pgbouncerSamples := fiveMinutesOfPgBouncerSamples()
	if measured.PgBouncer, err = measurePgBouncer(pgbouncerSamples); err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	checks := judge(p.Budgets, measured)
	return report{
		Profile:          p.Name,
		StartedAt:        time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC),
		Duration:         p.Duration,
		Rate:             p.Rate,
		BetRate:          p.BetRate,
		Host:             thisHost(),
		Passed:           allPass(checks),
		Failures:         []string{},
		Checks:           checks,
		Outcome:          &measured,
		Samples:          samples,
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
		{path: "outcome.rss_peak_mib", want: 102.5},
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
	})

	t.Run("one check for each budget, for each pool where a budget holds per pool", func(t *testing.T) {
		checks, _ := document["checks"].([]any)
		// The budget of the pools of the service and the two of PgBouncer
		// are a check per pool: two pools of each.
		if want := len(soakOfFiveMinutes().Budgets.named()) - 3 + 2 + 2*2; len(checks) != want {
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
			"at_seconds": 300.0, "rss_mib": 102.5, "goroutines": 60.0,
			"ledger_invariant_violations": 0.0, "reconcile_age_seconds": 2.0, "watchdog_stalls": 0.0,
			"outbox_pending_rows": 0.0, "outbox_oldest_age_seconds": 0.0, "consumer_lag": 0.0, "projection_lag_seconds": 0.0,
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

	// A profile that places no bets.
	requestsOnly := soakReport(t)
	requestsOnly.BetRate, requestsOnly.Outcome.Bets = 0, nil
	requestsOnly.Checks = judge(soakOfFiveMinutes().Budgets, *requestsOnly.Outcome)

	// A profile that does not judge the waits in PgBouncer.
	withoutPgBouncer := soakReport(t)
	withoutPgBouncer.Outcome.PgBouncer, withoutPgBouncer.PgBouncerSamples = nil, nil
	withoutPgBouncer.Checks = judge(soakOfFiveMinutes().Budgets, *withoutPgBouncer.Outcome)

	// A run with nothing measured: the service crashed under load.
	crashed := soakReport(t)
	crashed.Passed, crashed.Outcome, crashed.Checks = false, nil, nil
	crashed.Failures = []string{"the service exited during the run: exit status 2"}
	crashed.Samples = crashed.Samples[:7]

	tests := []struct {
		name   string
		report report
		// want are lines of the report; wantAbsent must not be in it.
		want       []string
		wantAbsent []string
		// wantRows is the number of rows in the table of the service over
		// time.
		wantRows int
	}{
		{
			name:   "a soak within its budgets",
			report: passing,
			want: []string{
				"# Load report: soak, PASS",
				"- Load: GET /healthz at 100 requests/s for 5m0s",
				"- Bets: 50 PlaceBet/s over gRPC, 500 selections, 100 players in USD, EUR, USDT; the harness publishes the line and the players",
				"| Requests | 30000, 100 per second, 100% of the target rate |",
				"| Pool requests of wallet-service in use, highest in a sample | 10% |",
				"| Pool worker of wallet-service in use, highest in a sample | 25% |",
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
			},
			wantAbsent: []string{"EXCEEDED", "## Failures", "First error", "First violation"},
			wantRows:   61,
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
			wantRows: 61,
		},
		{
			name:       "a run without bets",
			report:     requestsOnly,
			want:       []string{"# Load report: soak, PASS"},
			wantAbsent: []string{"- Bets:", "## Bets", "bet p50"},
			wantRows:   61,
		},
		{
			name:       "a run that does not judge the waits in PgBouncer",
			report:     withoutPgBouncer,
			want:       []string{"# Load report: soak, PASS"},
			wantAbsent: []string{"PgBouncer"},
			wantRows:   61,
		},
		{
			name:     "a soak with hangs",
			report:   exceeded,
			want:     []string{"# Load report: soak, FAIL", "| hangs, requests | 2 | <= 0 | EXCEEDED |"},
			wantRows: 61,
		},
		{
			name:   "a run the service did not survive",
			report: crashed,
			want: []string{
				"# Load report: soak, FAIL",
				"## Failures",
				"- the service exited during the run: exit status 2",
			},
			wantAbsent: []string{"## Measured", "## Budgets"},
			wantRows:   7,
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
			_, series, found := strings.Cut(markdown, "## Service over time\n\n")
			if !found {
				t.Fatalf("the report has no table of the service over time:\n%s", markdown)
			}
			// The header and the line under it, then a row a sample.
			if rows := strings.Count(series, "\n") - 2; rows != tt.wantRows {
				t.Errorf("the table of the service over time has %d rows, want %d", rows, tt.wantRows)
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
		rates    [5]int // rate, bet_rate, read_rate, line_rate, player_rate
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
				"errors":                      0,
				"bet_errors":                  0,
				"idempotency_violations":      0,
				"events_lost":                 0,
				"events_duplicate_effects":    0,
				"ledger_invariant_violations": 0,
				"reconcile_age_worst_s":       15,
				"watchdog_stalls":             0,
				"pgbouncer_wait_worst_ms":     100,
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
				"rss_slope_mib_per_min":       1,
				"rss_peak_mib":                200,
				"goroutines_slope_per_min":    1,
				"goroutines_peak":             400,
				"rate_share":                  0.95,
				"ledger_invariant_violations": 0,
				"reconcile_age_worst_s":       15,
				"pool_in_use_share":           0.9,
				"watchdog_stalls":             0,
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
				"pgbouncer_wait_worst_ms":     100,
				"pgbouncer_wait_per_xact_ms":  5,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.profile, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", tt.profile)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := [5]int{p.Rate, p.BetRate, p.ReadRate, p.LineRate, p.PlayerRate}; got != tt.rates {
				t.Errorf("rates = %v, want %v", got, tt.rates)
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
