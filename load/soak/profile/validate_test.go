package profile

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// smokeRates is the five rates of a smoke that places bets.
const smokeRates = `"rate": 20, "bet_rate": 10, "read_rate": 4, "feed_rate": 20, "player_rate": 1`

// soakCIRates holds the five rates of soak-ci: the soak's, with no site
// pages.
const soakCIRates = `"rate": 100, "bet_rate": 50, "read_rate": 20, "feed_rate": 100, "player_rate": 1`

func TestLoad(t *testing.T) {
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
			file:         `{"soak": {` + soaktest.SoakRates + `, "duration": "5m", "budgets": ` + soaktest.AllBudgets + `}}`,
			profile:      "soak",
			wantDuration: 5 * time.Minute,
		},
		{
			name:         "soak longer than five minutes",
			file:         `{"soak": {` + soaktest.SoakRates + `, "duration": "30m", "budgets": ` + soaktest.AllBudgets + `}}`,
			profile:      "soak",
			wantDuration: 30 * time.Minute,
		},
		{
			name:    "soak a second short of five minutes is refused",
			file:    `{"soak": {` + soaktest.SoakRates + `, "duration": "4m59s", "budgets": ` + soaktest.AllBudgets + `}}`,
			profile: "soak",
			wantErr: "a run of 4m59s with the budget memory_slope_mib_per_min is refused",
		},
		{
			name:    "soak of one minute is refused",
			file:    `{"soak": {` + soaktest.SoakRates + `, "duration": "1m", "budgets": ` + soaktest.AllBudgets + `}}`,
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
			// A soak's length hangs on the RSS slope budget, so a soak must
			// not get shorter by leaving that budget out.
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
			file:    `{"soak": {"rate": 100, "duration": "5m", "budgets": ` + soaktest.AllBudgets + `}}`,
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
			// The rate of the line the harness published is gone:
			// feed-simulator publishes the feed now.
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
			p, err := Load(soaktest.WriteBudgets(t, tt.file), tt.profile)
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

// The site needs BFF, which needs the bets, and its pages need k6 to ask for
// them; the shipped e2e profile runs the tests without k6.
func TestLoad_site(t *testing.T) {
	e2e, err := Load(shippedBudgets, "e2e")
	if err != nil {
		t.Fatalf("loadProfile e2e: %v", err)
	}
	if !e2e.EndToEnd || e2e.SiteRate != 0 || time.Duration(e2e.EventLifetime) != time.Minute {
		t.Errorf("e2e = %+v, want the end-to-end tests, no k6 of pages and matches of a minute", e2e)
	}
	for _, refused := range []struct{ json, want string }{
		{`{"x": {"rate": 1, "site_rate": 5, "duration": "30s", "budgets": {"errors": 0}}}`, "the site runs with BFF"},
		{`{"x": {` + smokeRates + `, "duration": "30s", "budgets": {"site_ttfb_p50_ms": 50}}}`, "site_rate is not"},
		{`{"x": {"rate": 1, "duration": "30s", "budgets": {"errors": 0, "site_watchdog_stalls": 0}}}`, "the site runs with the bets"},
	} {
		if _, err := Load(soaktest.WriteBudgets(t, refused.json), "x"); err == nil || !strings.Contains(err.Error(), refused.want) {
			t.Errorf("%s: error %v, want %q", refused.json, err, refused.want)
		}
	}
}

// A soak checks every one of the budgets written down for it. The names are
// listed here and not taken from the code, so a budget the code stopped
// asking for is noticed.
func TestLoad_soakNeedsEveryBudget(t *testing.T) {
	var limits map[string]float64
	if err := json.Unmarshal([]byte(soaktest.AllBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	// soakWithout is a budgets file with a soak of five minutes that sets
	// every budget but the one named.
	soakWithout := func(t *testing.T, missing string) string {
		t.Helper()
		kept := maps.Clone(limits)
		delete(kept, missing)
		set, err := json.Marshal(kept)
		if err != nil {
			t.Fatalf("encode the budgets: %v", err)
		}
		return soaktest.WriteBudgets(t, `{"soak": {`+soaktest.SoakRates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
	}

	// With nothing left out the profile is accepted: each refusal below is
	// about the one missing budget and nothing else in the file.
	if _, err := Load(soakWithout(t, ""), "soak"); err != nil {
		t.Fatalf("soak with every budget: %v", err)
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
		// The site and web-proxy.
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
	if len(tests) != len(limits) || len(tests) != 122 || len(tests) != len(Budgets{}.Named()) {
		t.Fatalf("%d budgets are left out in turn, want each of the %d", len(tests), len(limits))
	}

	for _, tt := range tests {
		t.Run(tt.missing, func(t *testing.T) {
			_, err := Load(soakWithout(t, tt.missing), "soak")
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

// soak-ci runs without the site, so it may leave out the site budgets and
// nothing else.
func TestLoad_soakCINeedsEveryBudget(t *testing.T) {
	limits := budgetsBesidesTheSite(t)
	if len(limits) != 111 {
		t.Fatalf("%d budgets besides the site's, want 111", len(limits))
	}
	// soakCIWithout writes a budgets file whose soak-ci sets every budget
	// except the site's and the one named.
	soakCIWithout := func(t *testing.T, missing string) string {
		t.Helper()
		kept := maps.Clone(limits)
		delete(kept, missing)
		return soakCIFile(t, soakCIRates, kept)
	}

	if _, err := Load(soakCIWithout(t, ""), SoakCIProfile); err != nil {
		t.Fatalf("soak-ci with every budget but the site's: %v", err)
	}
	for _, missing := range slices.Sorted(maps.Keys(limits)) {
		t.Run(missing, func(t *testing.T) {
			_, err := Load(soakCIWithout(t, missing), SoakCIProfile)
			want := "budget " + missing + " is not set: soak-ci checks every budget but the site's"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, want)
			}
		})
	}
}

// soak-ci always runs with SITE=off, which would drop its pages and its site
// budgets without a word, so it may not set any of them.
func TestLoad_soakCIWithoutTheSite(t *testing.T) {
	var limits map[string]float64
	if err := json.Unmarshal([]byte(soaktest.AllBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	withoutSite := budgetsBesidesTheSite(t)

	_, err := Load(soakCIFile(t, soakCIRates+`, "site_rate": 20`, withoutSite), SoakCIProfile)
	if want := "site_rate is 20: soak-ci runs without the site"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("soak-ci with site pages: error %v, want it to contain %q", err, want)
	}
	for _, budget := range (Budgets{}).ofSite() {
		t.Run(budget.Name, func(t *testing.T) {
			withOne := maps.Clone(withoutSite)
			withOne[budget.Name] = limits[budget.Name]
			_, err := Load(soakCIFile(t, soakCIRates, withOne), SoakCIProfile)
			want := "budget " + budget.Name + " is set: soak-ci runs without the site"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, want)
			}
		})
	}
}

// budgetsBesidesTheSite are the budgets of a run with every load but the
// site's pages.
func budgetsBesidesTheSite(t *testing.T) map[string]float64 {
	t.Helper()
	var limits map[string]float64
	if err := json.Unmarshal([]byte(soaktest.AllBudgets), &limits); err != nil {
		t.Fatal(err)
	}
	for _, budget := range (Budgets{}).ofSite() {
		delete(limits, budget.Name)
	}
	return limits
}

// soakCIFile writes a budgets file with a soak-ci of five minutes.
func soakCIFile(t *testing.T, rates string, values map[string]float64) string {
	t.Helper()
	set, err := json.Marshal(values)
	if err != nil {
		t.Fatalf("encode the budgets: %v", err)
	}
	return soaktest.WriteBudgets(t, `{"soak-ci": {`+rates+`, "duration": "5m", "budgets": `+string(set)+`}}`)
}
