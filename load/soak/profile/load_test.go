package profile

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// shippedBudgets is the budgets file `make load` runs.
const shippedBudgets = "../../healthz.budgets.json"

func TestLoad_shippedProfiles(t *testing.T) {
	for _, name := range []string{"smoke", "soak", "soak-ci"} {
		t.Run(name, func(t *testing.T) {
			p, err := Load(shippedBudgets, name)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if p.Name != name {
				t.Errorf("profile name = %q, want %q", p.Name, name)
			}
		})
	}
}

// A budget made looser turns a soak that should fail into one that passes,
// so a change of the shipped file has to be repeated here, where a review
// sees it.
func TestLoad_shippedBudgets(t *testing.T) {
	tests := []struct {
		profile    string
		rates      [5]int // rate, bet_rate, read_rate, feed_rate, player_rate
		duration   time.Duration
		siteWarmup time.Duration
		budgets    map[string]float64
	}{
		{
			// Errors only: the requests, the bets, their keys and events,
			// and the ledger, with its check's age; half a minute is too
			// short to judge a latency or a slope.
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
				// player-service, its players and the canary.
				"player_events_lost":           0,
				"player_projection_mismatches": 0,
				"signin_latency_p99_ms":        1000,
				"pii_canary_hits":              0,
				// The site: its errors, its watchdog and the worst stall of
				// its event loop.
				"site_5xx_share":           0,
				"site_loop_delay_worst_ms": 400,
				"site_watchdog_stalls":     0,
			},
		},
		{
			profile:  "soak",
			rates:    [5]int{100, 50, 20, 100, 1},
			duration: 5 * time.Minute,
			// The site's footprint settles after its early falls, at 75
			// to 215 s of its life: the judged window opens past them.
			siteWarmup: 3 * time.Minute,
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
				// BFF.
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
				// realtime-service.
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
				// The chain of the feed.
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
				"redis_used_memory_growth_mib":  2,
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
				// settlement-service and the settlement.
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
				// player-service, its players and the canary.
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
				// The site and web-proxy.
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
			p, err := Load(shippedBudgets, tt.profile)
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := [5]int{p.Rate, p.BetRate, p.ReadRate, p.FeedRate, p.PlayerRate}; got != tt.rates {
				t.Errorf("rates = %v, want %v", got, tt.rates)
			}
			if got := time.Duration(p.Duration); got != tt.duration {
				t.Errorf("duration = %s, want %s", got, tt.duration)
			}
			if got := time.Duration(p.SiteWarmup); got != tt.siteWarmup {
				t.Errorf("site_warmup = %s, want %s", got, tt.siteWarmup)
			}
			// Both profiles correct a share of the results, so that a run
			// settles bets again: the smoke at the stop of the feed.
			if p.ResultCorrectionShare != 0.05 {
				t.Errorf("result_correction_share = %v, want 0.05", p.ResultCorrectionShare)
			}
			checkBudgets(t, setBudgets(p), tt.budgets)
		})
	}
}

// setBudgets lists the budgets the profile sets, by their name in the file.
func setBudgets(p Profile) map[string]float64 {
	set := map[string]float64{}
	for _, budget := range p.Budgets.Named() {
		if budget.Value != nil {
			set[budget.Name] = *budget.Value
		}
	}
	return set
}

// checkBudgets fails the test for every budget that differs from want, and
// for a profile that sets another number of them.
func checkBudgets(t *testing.T, got, want map[string]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("budgets set: %v, want exactly %v", got, want)
	}
	for name, limit := range want {
		if value, isSet := got[name]; !isSet || value != limit {
			t.Errorf("budget %s = %v (set: %v), want %v", name, value, isSet, limit)
		}
	}
}

// soak-ci is the soak with the latency budgets and BFF's Redis pool wait
// measured on CI: the same load without the site, every other budget equal
// to the soak's, and no budget measured on CI below the soak's, which the
// laptop keeps. The growth of Redis was measured on soaks that warm the site
// up: soak-ci, without the site, holds it no higher than the soak.
func TestLoad_soakCIFollowsTheSoak(t *testing.T) {
	soak, err := Load(shippedBudgets, SoakProfile)
	if err != nil {
		t.Fatalf("soak: %v", err)
	}
	ci, err := Load(shippedBudgets, SoakCIProfile)
	if err != nil {
		t.Fatalf("soak-ci: %v", err)
	}

	load := func(p Profile) Profile {
		p.Name, p.Budgets = "", Budgets{}
		return p
	}
	if got, want := load(ci), load(soak.WithoutSite()); got != want {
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
	grownByTheSite := []string{"redis_used_memory_growth_mib"}
	soakValue := make(map[string]*float64)
	for _, budget := range soak.Budgets.Named() {
		soakValue[budget.Name] = budget.Value
	}
	for _, name := range slices.Concat(measuredOnCI, grownByTheSite) {
		if _, known := soakValue[name]; !known {
			t.Errorf("%s is no budget", name)
		}
	}

	isSiteBudget := make(map[string]bool)
	for _, budget := range (Budgets{}).ofSite() {
		isSiteBudget[budget.Name] = true
	}
	for _, budget := range ci.Budgets.Named() {
		rule := ciEqual
		switch {
		case isSiteBudget[budget.Name]:
			rule = ciUnset
		case slices.Contains(measuredOnCI, budget.Name):
			rule = ciAtLeast
		case slices.Contains(grownByTheSite, budget.Name):
			rule = ciAtMost
		}
		checkCIBudget(t, budget, soakValue[budget.Name], rule)
	}
}

// ciRule is how soak-ci holds one of its budgets to the soak's.
type ciRule int

const (
	ciEqual   ciRule = iota // equal to the soak's
	ciAtLeast               // measured on CI: at least the soak's
	ciAtMost                // grown by the site: at most the soak's
	ciUnset                 // the site's: CI runs without it
)

// checkCIBudget holds one budget of soak-ci to the soak's want by its rule.
func checkCIBudget(t *testing.T, budget NamedBudget, want *float64, rule ciRule) {
	t.Helper()
	switch {
	case rule == ciUnset:
		if budget.Value != nil {
			t.Errorf("soak-ci sets %s: CI runs it without the site", budget.Name)
		}
	case budget.Value == nil:
		t.Errorf("soak-ci does not set %s", budget.Name)
	case rule == ciAtLeast && *budget.Value < *want:
		t.Errorf("soak-ci holds %s to %v, under the soak's %v", budget.Name, *budget.Value, *want)
	case rule == ciAtMost && *budget.Value > *want:
		t.Errorf("soak-ci holds %s to %v, over the soak's %v", budget.Name, *budget.Value, *want)
	case rule == ciEqual && *budget.Value != *want:
		t.Errorf("soak-ci holds %s to %v, want the soak's %v: only the latency budgets and BFF's Redis pool wait follow CI, and the growth of Redis may be lower", budget.Name, *budget.Value, *want)
	}
}

func TestLoad_withoutAFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "absent.json"), "smoke")
	if err == nil {
		t.Fatal("loadProfile succeeded without a file, want an error")
	}
}
