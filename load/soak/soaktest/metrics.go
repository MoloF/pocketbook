package soaktest

// RuntimeReserveText is what a Go process says of the reserve of its
// runtime: 3 MiB of free heap, 1 MiB of it given back to the OS, and
// 1.5 MiB of goroutine stacks, a reserve of 3.5 MiB.
const RuntimeReserveText = `# TYPE go_memstats_heap_idle_bytes gauge
go_memstats_heap_idle_bytes 3.145728e+06
# TYPE go_memstats_heap_released_bytes gauge
go_memstats_heap_released_bytes 1.048576e+06
# TYPE go_memstats_stack_inuse_bytes gauge
go_memstats_stack_inuse_bytes 1.572864e+06
`

// ProcessMetricsText is what the service says of its process, and one of
// its counters, which the harness does not read.
const ProcessMetricsText = `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 61
# HELP http_requests_total HTTP requests served, by route and response status.
# TYPE http_requests_total counter
http_requests_total{route="GET /healthz",status="200"} 30001
# HELP process_resident_memory_bytes Resident memory size in bytes.
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.9360128e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
` + RuntimeReserveText

// LedgerMetricsFormat is what the service says of its ledger, its pools, its
// outbox and its copy of the line; the three verbs are the violation count,
// the Unix time of the last successful check, and the selections its copy
// holds.
const LedgerMetricsFormat = `# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections{pool="requests"} 1
db_pool_acquired_connections{pool="worker"} 2
db_pool_acquired_connections{pool="settlement"} 3
# TYPE db_pool_max_connections gauge
db_pool_max_connections{pool="requests"} 10
db_pool_max_connections{pool="worker"} 4
db_pool_max_connections{pool="settlement"} 4
# TYPE db_pool_acquire_waits_total counter
db_pool_acquire_waits_total{pool="requests"} 2
db_pool_acquire_waits_total{pool="worker"} 7
db_pool_acquire_waits_total{pool="settlement"} 2
# TYPE db_pool_acquire_wait_seconds_total counter
db_pool_acquire_wait_seconds_total{pool="requests"} 0.004
db_pool_acquire_wait_seconds_total{pool="worker"} 0.25
db_pool_acquire_wait_seconds_total{pool="settlement"} 0.003
# TYPE ledger_invariant_violations gauge
ledger_invariant_violations %d
# TYPE ledger_reconcile_last_success_timestamp_seconds gauge
ledger_reconcile_last_success_timestamp_seconds %v
# TYPE outbox_pending_rows gauge
outbox_pending_rows 3
# TYPE outbox_oldest_age_seconds gauge
outbox_oldest_age_seconds 0.25
# TYPE projection_lag_seconds gauge
projection_lag_seconds{projection="line"} 0.5
# TYPE line_selections gauge
line_selections %d
`

// LineMetricsFormat is what line-service says of itself: its process, its
// line, its catalog sync, its feed consumer's lag and its watchdog's stalls.
// The two verbs are the selections its line holds and the Unix time of the
// catalog's last sync.
const LineMetricsFormat = `# TYPE go_goroutines gauge
go_goroutines 44
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 4.194304e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE line_selections gauge
line_selections %d
# TYPE line_stale_updates_total counter
line_stale_updates_total 1200
# TYPE catalog_synced_timestamp_seconds gauge
catalog_synced_timestamp_seconds %v
# TYPE kafka_consumer_lag gauge
kafka_consumer_lag{group="line",partition="0",topic="feed.odds"} 3
kafka_consumer_lag{group="line",partition="1",topic="feed.odds"} 4
kafka_consumer_lag{group="line",partition="0",topic="feed.results"} 0
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="catalog-sync"} 1
watchdog_stalls_total{loop="line-pass"} 2
` + RuntimeReserveText

// FeedMetricsText is a whole /metrics of a feed-simulator that is well.
const FeedMetricsText = `# TYPE go_goroutines gauge
go_goroutines 21
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.097152e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE feed_published_total counter
feed_published_total{topic="feed.odds"} 30000
feed_published_total{topic="feed.results"} 120
` + RuntimeReserveText
