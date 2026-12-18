package soaktest

import (
	"os"
	"path/filepath"
	"testing"
)

// AllBudgets is the budgets object of a profile that sets every budget.
// Most of them need bets, a feed and pages, so the profile must run all
// three: SoakRates, in the place of the rates, does.
const AllBudgets = `{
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

// SoakRates is the five rates of the soak profile, its page rate and the
// site's warm-up at that rate.
const SoakRates = `"rate": 100, "bet_rate": 50, "read_rate": 20, "feed_rate": 100, "player_rate": 1, "site_rate": 20, "site_warmup": "3m"`

// WriteBudgets writes content as a budgets file of the test and returns its
// path.
func WriteBudgets(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "budgets.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write budgets: %v", err)
	}
	return path
}
