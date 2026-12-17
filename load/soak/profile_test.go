package main

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// allBudgets is the budgets object of a profile that sets every budget.
// Twenty of them are about the bets, with BFF they go through,
// twenty-three about the chain of the feed, sixteen about realtime-service,
// twelve about the settlement and twelve about player-service and the
// canary, so the profile has to place bets and have a feed:
// soakRates, in the place of the rate, makes it.
const allBudgets = `{
	"latency_p50_ms": 5, "latency_p95_ms": 20, "latency_p99_ms": 50, "latency_worst_ms": 1000,
	"errors": 0, "hangs": 0,
	"memory_slope_mib_per_min": 1, "heap_slope_mib_per_min": 1, "memory_peak_mib": 200,
	"goroutines_slope_per_min": 1, "goroutines_peak": 400,
	"rate_share": 0.95,
	"ledger_invariant_violations": 0, "reconcile_age_worst_s": 15, "pool_in_use_share": 0.9,
	"worker_pool_acquire_wait_s": 1, "watchdog_stalls": 0, "dlq_messages": 0, "outbox_age_worst_s": 1, "consumer_lag_worst": 100, "projection_lag_worst_s": 5,
	"bet_latency_p50_ms": 20, "bet_latency_p95_ms": 50, "bet_latency_p99_ms": 100, "bet_latency_worst_ms": 2000,
	"bet_errors": 0, "bet_rate_share": 0.95, "idempotency_violations": 0,
	"events_lost": 0, "events_duplicate_effects": 0, "event_latency_p50_ms": 150, "event_latency_p99_ms": 500,
	"rate_limited_unexpected": 0, "bff_memory_slope_mib_per_min": 1, "bff_heap_slope_mib_per_min": 1, "bff_memory_peak_mib": 150,
	"bff_goroutines_slope_per_min": 1, "bff_goroutines_peak": 300,
	"bff_rate_limit_failures": 0, "bff_redis_pool_timeouts": 0, "bff_redis_pool_wait_s": 1,
	"pgbouncer_wait_worst_ms": 100, "pgbouncer_wait_per_xact_ms": 5,
	"feed_rate_share": 0.95, "line_latency_p50_ms": 3, "line_latency_p99_ms": 9,
	"line_updates_lost": 0, "line_version_regressions": 0, "line_consumer_lag_worst": 10,
	"line_selections_peak": 1500, "line_restore_worst_s": 1,
	"catalog_age_worst_s": 3, "catalog_mismatches": 0, "redis_used_memory_growth_mib": 1.5, "line_names_keys_end": 10, "line_names_missing": 0,
	"line_memory_slope_mib_per_min": 1, "line_heap_slope_mib_per_min": 1, "line_memory_peak_mib": 100,
	"line_goroutines_slope_per_min": 1, "line_goroutines_peak": 300,
	"feed_memory_slope_mib_per_min": 1, "feed_heap_slope_mib_per_min": 1, "feed_memory_peak_mib": 80,
	"feed_goroutines_slope_per_min": 1, "feed_goroutines_peak": 40,
	"realtime_memory_slope_mib_per_min": 1, "realtime_heap_slope_mib_per_min": 1, "realtime_memory_peak_mib": 100,
	"realtime_goroutines_slope_per_min": 1, "realtime_goroutines_peak": 400,
	"realtime_goroutines_end_excess": 10, "realtime_connections_end": 0,
	"realtime_delta_latency_p50_ms": 20, "realtime_delta_latency_p99_ms": 100, "realtime_event_latency_p99_ms": 500,
	"realtime_events_missed": 0, "realtime_seq_violations": 0, "realtime_unexpected_closes": 0, "realtime_guest_personal_events": 0,
	"realtime_messages_skipped": 0, "realtime_projection_lag_worst_s": 5, "realtime_shutdown_worst_s": 10,
	"settlement_memory_slope_mib_per_min": 1, "settlement_heap_slope_mib_per_min": 1, "settlement_memory_peak_mib": 100,
	"settlement_goroutines_slope_per_min": 1, "settlement_goroutines_peak": 300,
	"settlement_latency_p50_ms": 500, "settlement_latency_p99_ms": 2000,
	"settlement_unsettled_end": 0, "settlement_money_mismatches": 0, "settlement_stale_applied": 0,
	"settlement_outbox_age_worst_s": 1, "settlement_consumer_lag_worst": 100,
	"player_memory_slope_mib_per_min": 1, "player_heap_slope_mib_per_min": 1, "player_memory_peak_mib": 100,
	"player_goroutines_slope_per_min": 1, "player_goroutines_peak": 300,
	"player_latency_p99_ms": 200, "signin_latency_p99_ms": 1000, "player_outbox_age_worst_s": 1, "player_pool_acquire_wait_s": 1,
	"player_events_lost": 0, "player_projection_mismatches": 0,
	"player_signup_retries": 3, "player_erase_retries": 3, "signin_retries": 3, "refresh_retries": 3, "pii_canary_hits": 0,
	"site_ttfb_p50_ms": 25, "site_ttfb_p95_ms": 75, "site_ttfb_p99_ms": 175, "site_5xx_share": 0,
	"site_memory_slope_mib_per_min": 1, "site_heap_slope_mib_per_min": 1, "site_memory_peak_mib": 500,
	"site_loop_delay_p99_ms": 100, "site_loop_delay_worst_ms": 700, "site_watchdog_stalls": 0,
	"proxy_memory_slope_mib_per_min": 1
}`

// smokeRates is the five rates of a smoke that places bets.
const smokeRates = `"rate": 20, "bet_rate": 10, "read_rate": 4, "feed_rate": 20, "player_rate": 1`

// soakRates is the five rates of the soak profile.
const soakRates = `"rate": 100, "bet_rate": 50, "read_rate": 20, "feed_rate": 100, "player_rate": 1, "site_rate": 20`

func writeBudgets(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "budgets.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write budgets: %v", err)
	}
	return path
}

// The budgets file shipped next to the scenario must hold the profiles
// `make load` runs.
func TestShippedProfilesLoad(t *testing.T) {
	for _, name := range []string{"smoke", "soak", "soak-ci"} {
		t.Run(name, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", name)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if p.Name != name {
				t.Errorf("profile name = %q, want %q", p.Name, name)
			}
		})
	}
}

func TestLoadProfile(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		profile string
		// wantErr is a part of the expected error; empty means no error.
		wantErr      string
		wantDuration time.Duration
	}{
		{
			name:         "soak of five minutes",
			file:         `{"soak": {` + soakRates + `, "duration": "5m", "budgets": ` + allBudgets + `}}`,
			profile:      "soak",
			wantDuration: 5 * time.Minute,
		},
		{
			name:         "soak longer than five minutes",
			file:         `{"soak": {` + soakRates + `, "duration": "30m", "budgets": ` + allBudgets + `}}`,
			profile:      "soak",
			wantDuration: 30 * time.Minute,
		},
		{
			// RM-0001 AC-06, DEC-100005: a soak shorter than five minutes is refused.
			name:    "soak a second short of five minutes is refused",
			file:    `{"soak": {` + soakRates + `, "duration": "4m59s", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "a run of 4m59s with the budget memory_slope_mib_per_min is refused",
		},
		{
			name:    "soak of one minute is refused",
			file:    `{"soak": {` + soakRates + `, "duration": "1m", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "a run of 1m0s with the budget memory_slope_mib_per_min is refused",
		},
		{
			// The refusal follows the RSS slope budget, whatever the profile
			// is called.
			name:    "another profile with the RSS slope budget a second short of five minutes is refused",
			file:    `{"stress": {"rate": 100, "duration": "4m59s", "budgets": {"errors": 0, "memory_peak_mib": 200, "memory_slope_mib_per_min": 1}}}`,
			profile: "stress",
			wantErr: "a run of 4m59s with the budget memory_slope_mib_per_min is refused",
		},
		{
			name:         "the same profile without the RSS slope budget is accepted",
			file:         `{"stress": {"rate": 100, "duration": "4m59s", "budgets": {"errors": 0, "memory_peak_mib": 200}}}`,
			profile:      "stress",
			wantDuration: 4*time.Minute + 59*time.Second,
		},
		{
			name:         "another profile with the RSS slope budget of exactly five minutes is accepted",
			file:         `{"stress": {"rate": 100, "duration": "5m", "budgets": {"errors": 0, "memory_peak_mib": 200, "memory_slope_mib_per_min": 1}}}`,
			profile:      "stress",
			wantDuration: 5 * time.Minute,
		},
		{
			// The profile `make load` runs by default: the budget alone turns
			// its half a minute into a refusal that names the shortest run.
			name:    "smoke with the RSS slope budget is refused",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "memory_slope_mib_per_min": 1}}}`,
			profile: "smoke",
			wantErr: "a run of 30s with the budget memory_slope_mib_per_min is refused: memory growth is not judged on a run shorter than 5m0s",
		},
		{
			name:    "soak with a budget left out",
			file:    `{"soak": {"rate": 100, "duration": "5m", "budgets": {"errors": 0}}}`,
			profile: "soak",
			wantErr: "is not set: a soak checks every budget",
		},
		{
			// RM-0001 AC-06: the length of a soak hangs on the RSS slope budget, so a
			// soak must not get shorter by leaving that budget out.
			name: "a short soak without the RSS slope budget is refused all the same",
			file: `{"soak": {"rate": 100, "duration": "1m", "budgets": {
				"latency_p50_ms": 5, "latency_p95_ms": 20, "latency_p99_ms": 50, "latency_worst_ms": 1000,
				"errors": 0, "hangs": 0, "memory_peak_mib": 200,
				"goroutines_slope_per_min": 1, "goroutines_peak": 300, "rate_share": 0.95
			}}}`,
			profile: "soak",
			wantErr: "budget memory_slope_mib_per_min is not set: a soak checks every budget",
		},
		{
			name:         "smoke may be short and check errors only",
			file:         `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "profile without any budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {}}}`,
			profile: "smoke",
			wantErr: "no budget is set",
		},
		{
			name:    "negative budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": -1}}}`,
			profile: "smoke",
			wantErr: "budget errors is -1",
		},
		{
			name:    "rate share above one",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "rate_share is 95",
		},
		{
			name:    "bet rate share above one",
			file:    `{"smoke": {` + smokeRates + `, "duration": "30s", "budgets": {"bet_rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "bet_rate_share is 95",
		},
		{
			name:    "pool share above one",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"pool_in_use_share": 90}}}`,
			profile: "smoke",
			wantErr: "pool_in_use_share is 90",
		},
		{
			name:         "smoke with bets and budgets on their errors",
			file:         `{"smoke": {` + smokeRates + `, "duration": "30s", "budgets": {"errors": 0, "bet_errors": 0, "events_lost": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			// A budget with nothing to measure would hold whatever the bets
			// do.
			name:    "a budget on the bets in a profile that places none",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "bet_errors": 0}}}`,
			profile: "smoke",
			wantErr: "budget bet_errors is set and bet_rate is not",
		},
		{
			name:    "a budget on realtime-service in a profile that places no bets",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"realtime_unexpected_closes": 0}}}`,
			profile: "smoke",
			wantErr: "budget realtime_unexpected_closes is set and bet_rate is not: realtime-service runs with the bets",
		},
		{
			name:    "a budget on the events in a profile that places no bets",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"event_latency_p99_ms": 500}}}`,
			profile: "smoke",
			wantErr: "budget event_latency_p99_ms is set and bet_rate is not",
		},
		{
			// What the service says of its ledger, its outbox, its consumer
			// and its line needs no bets: the service has them all.
			name:         "budgets on the service in a profile without bets",
			file:         `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"ledger_invariant_violations": 0, "outbox_age_worst_s": 1, "projection_lag_worst_s": 5, "watchdog_stalls": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "a soak that places no bets",
			file:    `{"soak": {"rate": 100, "duration": "5m", "budgets": ` + allBudgets + `}}`,
			profile: "soak",
			wantErr: "budget bet_latency_p50_ms is set and bet_rate is not",
		},
		{
			name:    "bets without the feed to make the line they are placed against",
			file:    `{"smoke": {"rate": 20, "bet_rate": 10, "read_rate": 4, "player_rate": 1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "bet_rate, read_rate, feed_rate and player_rate are all set or all zero",
		},
		{
			// The budgets of the chain, like those of the bets, have nothing
			// to measure without the processes that make it.
			name:    "a budget of the chain in a profile without a feed",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "line_updates_lost": 0}}}`,
			profile: "smoke",
			wantErr: "budget line_updates_lost is set and feed_rate is not: the run would have no feed to judge",
		},
		{
			name:    "a budget of the memory of line-service in a profile without a feed",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "line_memory_peak_mib": 100}}}`,
			profile: "smoke",
			wantErr: "budget line_memory_peak_mib is set and feed_rate is not",
		},
		{
			name:    "a budget of the catalog in a profile without a feed",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0, "catalog_mismatches": 0}}}`,
			profile: "smoke",
			wantErr: "budget catalog_mismatches is set and feed_rate is not",
		},
		{
			name:         "the budgets of the chain with a feed",
			file:         `{"smoke": {` + smokeRates + `, "duration": "30s", "budgets": {"line_updates_lost": 0, "line_version_regressions": 0, "catalog_mismatches": 0}}}`,
			profile:      "smoke",
			wantDuration: 30 * time.Second,
		},
		{
			name:    "the share of the feed above one",
			file:    `{"smoke": {` + smokeRates + `, "duration": "30s", "budgets": {"feed_rate_share": 95}}}`,
			profile: "smoke",
			wantErr: "feed_rate_share is 95",
		},
		{
			// The rate of the line the harness published until RM-0006 is
			// gone: feed-simulator publishes the feed now.
			name:    "the rate of the line the harness published",
			file:    `{"smoke": {"rate": 20, "bet_rate": 10, "read_rate": 4, "line_rate": 20, "player_rate": 1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: `unknown field "line_rate"`,
		},
		{
			name:    "states of the players without bets",
			file:    `{"smoke": {"rate": 20, "player_rate": 1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "all set or all zero",
		},
		{
			name:    "negative bet rate",
			file:    `{"smoke": {"rate": 20, "bet_rate": -1, "read_rate": 4, "feed_rate": 20, "player_rate": 1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "bet_rate is -1",
		},
		{
			name:    "a feed faster than the harness takes",
			file:    `{"smoke": {"rate": 20, "bet_rate": 10, "read_rate": 4, "feed_rate": 1001, "player_rate": 1, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "feed_rate is 1001",
		},
		{
			name:    "a budget of the loads that are gone",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"pipeline_lost": 0}}}`,
			profile: "smoke",
			wantErr: "unknown field",
		},
		{
			name:    "a rate of the loads that are gone",
			file:    `{"smoke": {"rate": 20, "ledger_rate": 50, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "unknown field",
		},
		{
			name:    "share of the pool above one",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"pool_in_use_share": 90}}}`,
			profile: "smoke",
			wantErr: "pool_in_use_share is 90",
		},
		{
			name:    "zero rate",
			file:    `{"smoke": {"rate": 0, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "rate is 0",
		},
		{
			name:    "zero duration",
			file:    `{"smoke": {"rate": 20, "duration": "0s", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "duration is 0s",
		},
		{
			name:    "duration that is not one",
			file:    `{"smoke": {"rate": 20, "duration": "half a minute", "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "invalid duration",
		},
		{
			name:    "duration as a number",
			file:    `{"smoke": {"rate": 20, "duration": 30, "budgets": {"errors": 0}}}`,
			profile: "smoke",
			wantErr: "want a duration in quotes",
		},
		{
			// A misspelled budget must not be skipped together with its check.
			name:    "misspelled budget",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"erors": 0}}}`,
			profile: "smoke",
			wantErr: `unknown field "erors"`,
		},
		{
			name:    "profile the file does not have",
			file:    `{"smoke": {"rate": 20, "duration": "30s", "budgets": {"errors": 0}}}`,
			profile: "stress",
			wantErr: `no profile "stress", only smoke`,
		},
		{
			name:    "file that is not JSON",
			file:    `rate: 20`,
			profile: "smoke",
			wantErr: "budgets file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := loadProfile(writeBudgets(t, tt.file), tt.profile)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("loadProfile succeeded, want an error with %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("loadProfile error = %q, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := time.Duration(p.Duration); got != tt.wantDuration {
				t.Errorf("duration = %s, want %s", got, tt.wantDuration)
			}
		})
	}
}

// RM-0001 AC-06, DEC-100005, DEC-100107, RM-0005, RM-0006, RM-0007,
// RM-0008, RM-0009, RM-0010: a soak checks every one of the one hundred and three budgets
// written down for it. The names are listed
// here and not taken from the code, so a budget the code stopped asking for
// is noticed.
func TestSoakWithoutOneBudgetIsRefused(t *testing.T) {
	var limits map[string]float64
	if err := json.Unmarshal([]byte(allBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	// soakWithout is a budgets file with a soak of five minutes that sets
	// every budget but the one named.
	soakWithout := func(t *testing.T, missing string) string {
		t.Helper()
		kept := make(map[string]float64, len(limits))
		for name, limit := range limits {
			if name != missing {
				kept[name] = limit
			}
		}
		set, err := json.Marshal(kept)
		if err != nil {
			t.Fatalf("encode the budgets: %v", err)
		}
		return writeBudgets(t, `{"soak": {`+soakRates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
	}

	// With nothing left out the profile is accepted: each refusal below is
	// about the one missing budget and nothing else in the file.
	if _, err := loadProfile(soakWithout(t, ""), "soak"); err != nil {
		t.Fatalf("soak with all one hundred and three budgets: %v", err)
	}

	tests := []struct {
		missing string
	}{
		{missing: "latency_p50_ms"},
		{missing: "latency_p95_ms"},
		{missing: "latency_p99_ms"},
		{missing: "latency_worst_ms"},
		{missing: "errors"},
		{missing: "hangs"},
		{missing: "memory_slope_mib_per_min"},
		{missing: "heap_slope_mib_per_min"},
		{missing: "memory_peak_mib"},
		{missing: "goroutines_slope_per_min"},
		{missing: "goroutines_peak"},
		{missing: "rate_share"},
		{missing: "ledger_invariant_violations"},
		{missing: "reconcile_age_worst_s"},
		{missing: "pool_in_use_share"},
		{missing: "worker_pool_acquire_wait_s"},
		{missing: "watchdog_stalls"},
		{missing: "dlq_messages"},
		{missing: "outbox_age_worst_s"},
		{missing: "consumer_lag_worst"},
		{missing: "projection_lag_worst_s"},
		{missing: "bet_latency_p50_ms"},
		{missing: "bet_latency_p95_ms"},
		{missing: "bet_latency_p99_ms"},
		{missing: "bet_latency_worst_ms"},
		{missing: "bet_errors"},
		{missing: "bet_rate_share"},
		{missing: "idempotency_violations"},
		{missing: "events_lost"},
		{missing: "events_duplicate_effects"},
		{missing: "event_latency_p50_ms"},
		{missing: "event_latency_p99_ms"},
		{missing: "rate_limited_unexpected"},
		{missing: "bff_memory_slope_mib_per_min"},
		{missing: "bff_heap_slope_mib_per_min"},
		{missing: "bff_memory_peak_mib"},
		{missing: "bff_goroutines_slope_per_min"},
		{missing: "bff_goroutines_peak"},
		{missing: "bff_rate_limit_failures"},
		{missing: "bff_redis_pool_timeouts"},
		{missing: "bff_redis_pool_wait_s"},
		{missing: "pgbouncer_wait_worst_ms"},
		{missing: "pgbouncer_wait_per_xact_ms"},
		{missing: "feed_rate_share"},
		{missing: "line_latency_p50_ms"},
		{missing: "line_latency_p99_ms"},
		{missing: "line_updates_lost"},
		{missing: "line_version_regressions"},
		{missing: "line_consumer_lag_worst"},
		{missing: "line_selections_peak"},
		{missing: "line_restore_worst_s"},
		{missing: "catalog_age_worst_s"},
		{missing: "catalog_mismatches"},
		{missing: "redis_used_memory_growth_mib"},
		{missing: "line_names_keys_end"},
		{missing: "line_names_missing"},
		{missing: "line_memory_slope_mib_per_min"},
		{missing: "line_heap_slope_mib_per_min"},
		{missing: "line_memory_peak_mib"},
		{missing: "line_goroutines_slope_per_min"},
		{missing: "line_goroutines_peak"},
		{missing: "feed_memory_slope_mib_per_min"},
		{missing: "feed_heap_slope_mib_per_min"},
		{missing: "feed_memory_peak_mib"},
		{missing: "feed_goroutines_slope_per_min"},
		{missing: "feed_goroutines_peak"},
		{missing: "realtime_memory_slope_mib_per_min"},
		{missing: "realtime_heap_slope_mib_per_min"},
		{missing: "realtime_memory_peak_mib"},
		{missing: "realtime_goroutines_slope_per_min"},
		{missing: "realtime_goroutines_peak"},
		{missing: "realtime_goroutines_end_excess"},
		{missing: "realtime_connections_end"},
		{missing: "realtime_delta_latency_p50_ms"},
		{missing: "realtime_delta_latency_p99_ms"},
		{missing: "realtime_event_latency_p99_ms"},
		{missing: "realtime_events_missed"},
		{missing: "realtime_seq_violations"},
		{missing: "realtime_unexpected_closes"},
		{missing: "realtime_guest_personal_events"},
		{missing: "realtime_messages_skipped"},
		{missing: "realtime_projection_lag_worst_s"},
		{missing: "realtime_shutdown_worst_s"},
		{missing: "settlement_memory_slope_mib_per_min"},
		{missing: "settlement_heap_slope_mib_per_min"},
		{missing: "settlement_memory_peak_mib"},
		{missing: "settlement_goroutines_slope_per_min"},
		{missing: "settlement_goroutines_peak"},
		{missing: "settlement_latency_p50_ms"},
		{missing: "settlement_latency_p99_ms"},
		{missing: "settlement_unsettled_end"},
		{missing: "settlement_money_mismatches"},
		{missing: "settlement_stale_applied"},
		{missing: "settlement_outbox_age_worst_s"},
		{missing: "settlement_consumer_lag_worst"},
		{missing: "player_memory_slope_mib_per_min"},
		{missing: "player_heap_slope_mib_per_min"},
		{missing: "player_memory_peak_mib"},
		{missing: "player_goroutines_slope_per_min"},
		{missing: "player_goroutines_peak"},
		{missing: "player_latency_p99_ms"},
		{missing: "signin_latency_p99_ms"},
		{missing: "player_outbox_age_worst_s"},
		{missing: "player_pool_acquire_wait_s"},
		{missing: "player_events_lost"},
		{missing: "player_projection_mismatches"},
		{missing: "player_signup_retries"},
		{missing: "player_erase_retries"},
		{missing: "signin_retries"},
		{missing: "refresh_retries"},
		{missing: "pii_canary_hits"},
		// The site and web-proxy, RM-100001.
		{missing: "site_ttfb_p50_ms"},
		{missing: "site_ttfb_p95_ms"},
		{missing: "site_ttfb_p99_ms"},
		{missing: "site_5xx_share"},
		{missing: "site_memory_slope_mib_per_min"},
		{missing: "site_heap_slope_mib_per_min"},
		{missing: "site_memory_peak_mib"},
		{missing: "site_loop_delay_p99_ms"},
		{missing: "site_loop_delay_worst_ms"},
		{missing: "site_watchdog_stalls"},
		{missing: "proxy_memory_slope_mib_per_min"},
	}
	if len(tests) != len(limits) || len(tests) != 122 || len(tests) != len(budgets{}.named()) {
		t.Fatalf("%d budgets are left out in turn, want each of the %d", len(tests), len(limits))
	}

	for _, tt := range tests {
		t.Run(tt.missing, func(t *testing.T) {
			_, err := loadProfile(soakWithout(t, tt.missing), "soak")
			want := "budget " + tt.missing + " is not set: a soak checks every budget"
			if err == nil {
				t.Fatalf("loadProfile succeeded, want an error with %q", want)
			}
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %q, want it to contain %q", err, want)
			}
		})
	}
}

// soakCIRates holds the five rates of soak-ci: the soak's, with no site
// pages.
const soakCIRates = `"rate": 100, "bet_rate": 50, "read_rate": 20, "feed_rate": 100, "player_rate": 1`

// soak-ci runs without the site, so it may leave out the site budgets and
// nothing else.
func TestSoakCIWithoutOneBudgetIsRefused(t *testing.T) {
	var limits map[string]float64
	if err := json.Unmarshal([]byte(allBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	for _, budget := range (budgets{}).ofSite() {
		delete(limits, budget.name)
	}
	if len(limits) != 111 {
		t.Fatalf("%d budgets besides the site's, want 111", len(limits))
	}
	// soakCIWithout writes a budgets file whose soak-ci sets every budget
	// except the site's and the one named.
	soakCIWithout := func(t *testing.T, missing string) string {
		t.Helper()
		kept := maps.Clone(limits)
		delete(kept, missing)
		set, err := json.Marshal(kept)
		if err != nil {
			t.Fatalf("encode the budgets: %v", err)
		}
		return writeBudgets(t, `{"soak-ci": {`+soakCIRates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
	}

	if _, err := loadProfile(soakCIWithout(t, ""), soakCIProfile); err != nil {
		t.Fatalf("soak-ci with every budget but the site's: %v", err)
	}
	for _, missing := range slices.Sorted(maps.Keys(limits)) {
		t.Run(missing, func(t *testing.T) {
			_, err := loadProfile(soakCIWithout(t, missing), soakCIProfile)
			want := "budget " + missing + " is not set: soak-ci checks every budget but the site's"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, want)
			}
		})
	}
}

// soak-ci always runs with SITE=off, which would drop its pages and its site
// budgets without a word, so it may not set any of them.
func TestSoakCIWithTheSiteIsRefused(t *testing.T) {
	var limits map[string]float64
	if err := json.Unmarshal([]byte(allBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	siteBudgets := (budgets{}).ofSite()
	withoutSite := maps.Clone(limits)
	for _, budget := range siteBudgets {
		delete(withoutSite, budget.name)
	}
	soakCI := func(t *testing.T, rates string, values map[string]float64) string {
		t.Helper()
		set, err := json.Marshal(values)
		if err != nil {
			t.Fatalf("encode the budgets: %v", err)
		}
		return writeBudgets(t, `{"soak-ci": {`+rates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
	}

	_, err := loadProfile(soakCI(t, soakCIRates+`, "site_rate": 20`, withoutSite), soakCIProfile)
	if want := "site_rate is 20: soak-ci runs without the site"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("soak-ci with site pages: error %v, want it to contain %q", err, want)
	}
	for _, budget := range siteBudgets {
		t.Run(budget.name, func(t *testing.T) {
			withOne := maps.Clone(withoutSite)
			withOne[budget.name] = limits[budget.name]
			_, err := loadProfile(soakCI(t, soakCIRates, withOne), soakCIProfile)
			want := "budget " + budget.name + " is set: soak-ci runs without the site"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, want)
			}
		})
	}
}

// soak-ci is the soak with the latency budgets and BFF's Redis pool wait
// measured on CI: the same load without the site, every other budget equal
// to the soak's, and no budget measured on CI below the soak's, which the
// laptop keeps.
func TestSoakCIDiffersOnlyWhereCIMeasured(t *testing.T) {
	soak, err := loadProfile("../healthz.budgets.json", soakProfile)
	if err != nil {
		t.Fatalf("soak: %v", err)
	}
	ci, err := loadProfile("../healthz.budgets.json", soakCIProfile)
	if err != nil {
		t.Fatalf("soak-ci: %v", err)
	}

	load := func(p profile) profile {
		p.Name, p.Budgets = "", budgets{}
		return p
	}
	if got, want := load(ci), load(soak.withoutSite()); got != want {
		t.Errorf("the load of soak-ci is %+v, want the soak's without the site, %+v", got, want)
	}

	// The names are listed here rather than taken from the code, so a
	// budget added later stays held to the soak's value.
	measuredOnCI := []string{
		"latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "latency_worst_ms",
		"bet_latency_p50_ms", "bet_latency_p95_ms", "bet_latency_p99_ms", "bet_latency_worst_ms",
		"event_latency_p50_ms", "event_latency_p99_ms",
		"line_latency_p50_ms", "line_latency_p99_ms",
		"realtime_delta_latency_p50_ms", "realtime_delta_latency_p99_ms", "realtime_event_latency_p99_ms",
		"settlement_latency_p50_ms", "settlement_latency_p99_ms",
		"player_latency_p99_ms", "signin_latency_p99_ms",
		"bff_redis_pool_wait_s",
	}
	isSiteBudget := make(map[string]bool)
	for _, budget := range (budgets{}).ofSite() {
		isSiteBudget[budget.name] = true
	}
	soakValue := make(map[string]*float64)
	for _, budget := range soak.Budgets.named() {
		soakValue[budget.name] = budget.value
	}
	for _, name := range measuredOnCI {
		if _, known := soakValue[name]; !known {
			t.Errorf("%s is no budget", name)
		}
	}

	for _, budget := range ci.Budgets.named() {
		want := soakValue[budget.name]
		switch {
		case isSiteBudget[budget.name]:
			if budget.value != nil {
				t.Errorf("soak-ci sets %s: CI runs it without the site", budget.name)
			}
		case budget.value == nil:
			t.Errorf("soak-ci does not set %s", budget.name)
		case slices.Contains(measuredOnCI, budget.name):
			if *budget.value < *want {
				t.Errorf("soak-ci holds %s to %v, under the soak's %v", budget.name, *budget.value, *want)
			}
		case *budget.value != *want:
			t.Errorf("soak-ci holds %s to %v, want the soak's %v: only the latency budgets and BFF's Redis pool wait follow CI", budget.name, *budget.value, *want)
		}
	}
}

// The budgets that need the bets and those that need the feed are listed
// apart from the rest, so that a profile without either is refused. Each
// list must hold budgets the whole list knows.
func TestTheBudgetsOfTheBetsAndOfTheChain(t *testing.T) {
	all := map[string]bool{}
	for _, budget := range (budgets{}).named() {
		all[budget.name] = true
	}
	tests := []struct {
		name  string
		of    []namedBudget
		count int
	}{
		{name: "the bets", of: (budgets{}).ofBets(), count: 20},
		{name: "the chain", of: (budgets{}).ofChain(), count: 23},
		{name: "realtime-service", of: (budgets{}).ofRealtime(), count: 17},
		{name: "the settlement", of: (budgets{}).ofSettlement(), count: 12},
		{name: "player-service and the canary", of: (budgets{}).ofPlayer(), count: 16},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.of) != tt.count {
				t.Errorf("%d budgets of %s, want %d", len(tt.of), tt.name, tt.count)
			}
			for _, budget := range tt.of {
				if !all[budget.name] {
					t.Errorf("the budget %s of %s is in no profile", budget.name, tt.name)
				}
			}
		})
	}
}

func TestLoadProfileWithoutAFile(t *testing.T) {
	_, err := loadProfile(filepath.Join(t.TempDir(), "absent.json"), "smoke")
	if err == nil {
		t.Fatal("loadProfile succeeded without a file, want an error")
	}
}
