package profile

import "slices"

// Budgets are the limits of a run. A budget that is not set is not checked;
// the soak sets every one of them and soak-ci all but the site's. The
// groups below name the load each budget needs — bets, a feed, pages — and
// a profile that does not run that load may not set it.
type Budgets struct {
	LatencyP50Ms   *float64 `json:"latency_p50_ms,omitempty"`
	LatencyP95Ms   *float64 `json:"latency_p95_ms,omitempty"`
	LatencyP99Ms   *float64 `json:"latency_p99_ms,omitempty"`
	LatencyWorstMs *float64 `json:"latency_worst_ms,omitempty"`
	// Errors is the number of requests that may get anything but 200.
	Errors *float64 `json:"errors,omitempty"`
	// Hangs is the number of requests that may get no reply within harness.HangAfter.
	Hangs *float64 `json:"hangs,omitempty"`
	// The slopes are judged over the last two thirds of the run, the peaks
	// over all of it. A process's memory is its physical footprint on macOS
	// and its RSS on Linux; its heap is its Go runtime's heap in use,
	// go_memstats_heap_inuse_bytes, on both. The memory slope of a Go
	// process is taken of its memory less the reserve of its runtime
	// (measure.MemoryOutcome), the peak of the memory itself. The other
	// processes have the same three budgets under their own prefix.
	MemorySlopeMiBPerMin  *float64 `json:"memory_slope_mib_per_min,omitempty"`
	HeapSlopeMiBPerMin    *float64 `json:"heap_slope_mib_per_min,omitempty"`
	MemoryPeakMiB         *float64 `json:"memory_peak_mib,omitempty"`
	GoroutinesSlopePerMin *float64 `json:"goroutines_slope_per_min,omitempty"`
	GoroutinesPeak        *float64 `json:"goroutines_peak,omitempty"`
	// RateShare is the share of the target rate the run must reach at least,
	// for example 0.95.
	RateShare *float64 `json:"rate_share,omitempty"`

	// InvariantViolations is the highest value the metric
	// ledger_invariant_violations of the service may show in a sample.
	InvariantViolations *float64 `json:"ledger_invariant_violations,omitempty"`
	// ReconcileAgeWorstS is how old, in seconds, the service's last
	// successful ledger check may be in a sample: a service that keeps
	// checking keeps it under its interval.
	ReconcileAgeWorstS *float64 `json:"reconcile_age_worst_s,omitempty"`
	// PoolInUseShare is the share of a connection pool a service may have in
	// use in a sample, for example 0.9: for each pool the run follows, but
	// those poolsJudgedByWait names.
	PoolInUseShare *float64 `json:"pool_in_use_share,omitempty"`
	// WorkerPoolAcquireWaitS is how long, in seconds over the run, the
	// acquires of the service's background pool may have waited for a
	// connection, all of them together.
	WorkerPoolAcquireWaitS *float64 `json:"worker_pool_acquire_wait_s,omitempty"`
	// WatchdogStalls is the number of stalls the service's watchdog may
	// report, all its loops together.
	WatchdogStalls *float64 `json:"watchdog_stalls,omitempty"`
	// DeadLetters is the number of messages a consumer may send to a
	// dead-letter topic, for every consumer group on its own: the line and
	// player readers of wallet-service, and the feed consumer of
	// line-service. A message there is one the service can never process,
	// and the run names the group that sent it.
	DeadLetters *float64 `json:"dlq_messages,omitempty"`
	// OutboxAgeWorstS is how long, in seconds, the oldest unsent event in
	// the service's outbox may have waited in a sample.
	OutboxAgeWorstS *float64 `json:"outbox_age_worst_s,omitempty"`
	// ConsumerLagWorst is how many messages the player.events consumer may
	// be behind the end of its topic in a sample, all partitions together.
	ConsumerLagWorst *float64 `json:"consumer_lag_worst,omitempty"`
	// ProjectionLagWorstS is how far behind line.odds, in seconds, the
	// service's copy of the line may be in a sample: projection_lag_seconds.
	ProjectionLagWorstS *float64 `json:"projection_lag_worst_s,omitempty"`

	// The time of a PlaceBet call, from its start to its answer.
	BetLatencyP50Ms   *float64 `json:"bet_latency_p50_ms,omitempty"`
	BetLatencyP95Ms   *float64 `json:"bet_latency_p95_ms,omitempty"`
	BetLatencyP99Ms   *float64 `json:"bet_latency_p99_ms,omitempty"`
	BetLatencyWorstMs *float64 `json:"bet_latency_worst_ms,omitempty"`
	// BetErrors is the number of API calls that may fail: anything but an
	// answer, a refusal by a rule included, and ABORTED to a repeat of a key
	// sent while its first request ran.
	BetErrors *float64 `json:"bet_errors,omitempty"`
	// BetRateShare is the share of the bets' target rate the run must reach
	// at least.
	BetRateShare *float64 `json:"bet_rate_share,omitempty"`
	// IdempotencyViolations is the number of keys that may have got two
	// answers, or other than one bet, one hold and one key in the database.
	IdempotencyViolations *float64 `json:"idempotency_violations,omitempty"`
	// EventsLost is the number of bet and balance events that may not have
	// reached the harness once it was given its time after the load;
	// EventsDuplicateEffects the number of events beyond the first for a bet
	// or for a ledger operation.
	EventsLost             *float64 `json:"events_lost,omitempty"`
	EventsDuplicateEffects *float64 `json:"events_duplicate_effects,omitempty"`
	// The time of BetAccepted, from the answer to PlaceBet to the moment the
	// harness reads the event from bet.events.
	EventLatencyP50Ms *float64 `json:"event_latency_p50_ms,omitempty"`
	EventLatencyP99Ms *float64 `json:"event_latency_p99_ms,omitempty"`
	// RateLimitedUnexpected is the number of the scenario's requests that
	// may get 429 from BFF: only the noisy player is meant to.
	RateLimitedUnexpected *float64 `json:"rate_limited_unexpected,omitempty"`
	// BFF's memory and goroutines, as the service's: the slopes over the
	// last two thirds of the run, the peaks over all of it.
	BFFMemorySlopeMiBPerMin  *float64 `json:"bff_memory_slope_mib_per_min,omitempty"`
	BFFHeapSlopeMiBPerMin    *float64 `json:"bff_heap_slope_mib_per_min,omitempty"`
	BFFMemoryPeakMiB         *float64 `json:"bff_memory_peak_mib,omitempty"`
	BFFGoroutinesSlopePerMin *float64 `json:"bff_goroutines_slope_per_min,omitempty"`
	BFFGoroutinesPeak        *float64 `json:"bff_goroutines_peak,omitempty"`
	// BFFRateLimitFailures is the number of requests BFF's limit may let
	// through because Redis did not answer, and BFFRedisPoolTimeouts the
	// number that may find no connection of its Redis pool in time: either
	// way the limit is open, and nothing else shows it.
	BFFRateLimitFailures *float64 `json:"bff_rate_limit_failures,omitempty"`
	BFFRedisPoolTimeouts *float64 `json:"bff_redis_pool_timeouts,omitempty"`
	// BFFRedisPoolWaitS is how long, in seconds over the run, requests may
	// have waited for a turn of BFF's Redis pool and got it, all of them
	// together.
	BFFRedisPoolWaitS *float64 `json:"bff_redis_pool_wait_s,omitempty"`

	// PgBouncerWaitWorstMs is how long, in milliseconds, a client may wait
	// for a server connection in PgBouncer, in every pool on its own: the
	// longest wait of a client still waiting (maxwait of SHOW POOLS) in a
	// sample.
	PgBouncerWaitWorstMs *float64 `json:"pgbouncer_wait_worst_ms,omitempty"`
	// PgBouncerWaitPerXactMs is how long a transaction may have waited for a
	// server connection on average over the run, in milliseconds, in every
	// pool on its own: total_wait_time over total_xact_count of SHOW STATS,
	// from the first sample to the last.
	PgBouncerWaitPerXactMs *float64 `json:"pgbouncer_wait_per_xact_ms,omitempty"`

	// FeedRateShare is the share of the feed's target rate the run must
	// reach at least: the odds updates the harness read from feed.odds with
	// a timestamp inside the load, over feed_rate times the duration.
	FeedRateShare *float64 `json:"feed_rate_share,omitempty"`
	// The time one feed update takes to reach line.odds, from the timestamp
	// of the OddsReceived to that of the first LineUpdated which carries its
	// feed version.
	LineLatencyP50Ms *float64 `json:"line_latency_p50_ms,omitempty"`
	LineLatencyP99Ms *float64 `json:"line_latency_p99_ms,omitempty"`
	// LineUpdatesLost is the number of feed updates that may reach line.odds
	// in no state at all; LineVersionRegressions the number of states whose
	// line version does not count up.
	LineUpdatesLost        *float64 `json:"line_updates_lost,omitempty"`
	LineVersionRegressions *float64 `json:"line_version_regressions,omitempty"`
	// LineConsumerLagWorst is the number of messages the feed consumer of
	// line-service may be behind in a sample, all its partitions together.
	LineConsumerLagWorst *float64 `json:"line_consumer_lag_worst,omitempty"`
	// LineSelectionsPeak is the number of selections a copy of the line may
	// hold in a sample: for line-service and for wallet-service, each on its
	// own. The closed markets' tombstones are what keeps it bounded.
	LineSelectionsPeak *float64 `json:"line_selections_peak,omitempty"`
	// LineRestoreWorstS is how long, in seconds, a service may take to read
	// its line back and open: for line-service, from its start to its first
	// 200 on /healthz, and for wallet-service, from its start to SERVING.
	LineRestoreWorstS *float64 `json:"line_restore_worst_s,omitempty"`
	// CatalogAgeWorstS is how old, in seconds, the last sync of the catalog
	// in Redis may be in a sample.
	CatalogAgeWorstS *float64 `json:"catalog_age_worst_s,omitempty"`
	// CatalogMismatches is the number of matches, markets, statuses and
	// selection sets the catalog in Redis may differ from the line in at the
	// end of the run.
	CatalogMismatches *float64 `json:"catalog_mismatches,omitempty"`
	// RedisUsedMemoryGrowthMiB is how much used_memory of INFO memory of the
	// shared Redis may grow over the run: the highest of the samples minus
	// what it was when the chain started. The memory the server has anyway,
	// and the names earlier runs left for LINE_NAMES_TTL, are no part of it;
	// whether the stand's names fit its Redis is a test of
	// internal/line/catalog.
	RedisUsedMemoryGrowthMiB *float64 `json:"redis_used_memory_growth_mib,omitempty"`
	// LineNamesKeysEnd is how many keys Redis may hold at the end, once the
	// line is empty, beyond one for every selection and every match the line
	// published in the run: the names of the history, and nothing more than
	// BFF's counters that still live. INFO keyspace counts an expired key
	// until the server reclaims it, so a run's own counters count at its
	// end while the earlier run's may be reclaimed during it: the number may
	// come out below zero.
	LineNamesKeysEnd *float64 `json:"line_names_keys_end,omitempty"`
	// LineNamesMissing is how many selections and matches of the run may go
	// without their names through GET /catalog/selections of BFF at the end:
	// line-service writes them and BFF reads them, each under its own key
	// prefixes.
	LineNamesMissing *float64 `json:"line_names_missing,omitempty"`
	// The memory and the goroutines of line-service and of feed-simulator,
	// as the service's: the slopes over the last two thirds of the run, the
	// peaks over all of it.
	LineMemorySlopeMiBPerMin  *float64 `json:"line_memory_slope_mib_per_min,omitempty"`
	LineHeapSlopeMiBPerMin    *float64 `json:"line_heap_slope_mib_per_min,omitempty"`
	LineMemoryPeakMiB         *float64 `json:"line_memory_peak_mib,omitempty"`
	LineGoroutinesSlopePerMin *float64 `json:"line_goroutines_slope_per_min,omitempty"`
	LineGoroutinesPeak        *float64 `json:"line_goroutines_peak,omitempty"`
	FeedMemorySlopeMiBPerMin  *float64 `json:"feed_memory_slope_mib_per_min,omitempty"`
	FeedHeapSlopeMiBPerMin    *float64 `json:"feed_heap_slope_mib_per_min,omitempty"`
	FeedMemoryPeakMiB         *float64 `json:"feed_memory_peak_mib,omitempty"`
	FeedGoroutinesSlopePerMin *float64 `json:"feed_goroutines_slope_per_min,omitempty"`
	FeedGoroutinesPeak        *float64 `json:"feed_goroutines_peak,omitempty"`

	// The memory and the goroutines of realtime-service, as the service's:
	// the slopes over the last two thirds of the run, the peaks over all of
	// it.
	RealtimeMemorySlopeMiBPerMin  *float64 `json:"realtime_memory_slope_mib_per_min,omitempty"`
	RealtimeHeapSlopeMiBPerMin    *float64 `json:"realtime_heap_slope_mib_per_min,omitempty"`
	RealtimeMemoryPeakMiB         *float64 `json:"realtime_memory_peak_mib,omitempty"`
	RealtimeGoroutinesSlopePerMin *float64 `json:"realtime_goroutines_slope_per_min,omitempty"`
	RealtimeGoroutinesPeak        *float64 `json:"realtime_goroutines_peak,omitempty"`
	// RealtimeGoroutinesEndExcess is how many goroutines the service may
	// have above the ones it had before its first client, once every client
	// has gone; RealtimeConnectionsEnd how many connections it may still
	// count then. A goroutine of a connection that does not end shows here.
	RealtimeGoroutinesEndExcess *float64 `json:"realtime_goroutines_end_excess,omitempty"`
	RealtimeConnectionsEnd      *float64 `json:"realtime_connections_end,omitempty"`
	// The time of a delta, from the timestamp of the LineUpdated in
	// line.odds to the moment a client reads the delta with its version.
	RealtimeDeltaLatencyP50Ms *float64 `json:"realtime_delta_latency_p50_ms,omitempty"`
	RealtimeDeltaLatencyP99Ms *float64 `json:"realtime_delta_latency_p99_ms,omitempty"`
	// RealtimeEventLatencyP99Ms is the time of an accepted bet's event, from
	// the answer to POST /bets to the moment a connection of its player
	// reads it; RealtimeEventsMissed the number of such events a player
	// connected all along may not get.
	RealtimeEventLatencyP99Ms *float64 `json:"realtime_event_latency_p99_ms,omitempty"`
	RealtimeEventsMissed      *float64 `json:"realtime_events_missed,omitempty"`
	// RealtimeSeqViolations is the number of messages a client may get
	// against the protocol: a delta before its snapshot, a seq that does not
	// grow, a topic not asked for, an error. RealtimeUnexpectedCloses the
	// number of player connections that may end, or not open, for any reason
	// but their client, their session's end or the service's stop.
	RealtimeSeqViolations    *float64 `json:"realtime_seq_violations,omitempty"`
	RealtimeUnexpectedCloses *float64 `json:"realtime_unexpected_closes,omitempty"`
	// RealtimeGuestPersonalEvents is how many personal events the run's
	// guests may get: a guest has no player.
	RealtimeGuestPersonalEvents *float64 `json:"realtime_guest_personal_events,omitempty"`
	// RealtimeMessagesSkipped is the number of Kafka messages the service
	// may pass by unread: realtime_messages_skipped_total.
	RealtimeMessagesSkipped *float64 `json:"realtime_messages_skipped,omitempty"`
	// RealtimeProjectionLagWorstS is how far behind line.odds its copy of the
	// line may be in a sample.
	RealtimeProjectionLagWorstS *float64 `json:"realtime_projection_lag_worst_s,omitempty"`
	// RealtimeShutdownWorstS is how long the service may take to stop with
	// clients connected, from SIGTERM to its exit.
	RealtimeShutdownWorstS *float64 `json:"realtime_shutdown_worst_s,omitempty"`

	// The memory and the goroutines of settlement-service, as the service's:
	// the slopes over the last two thirds of the run, the peaks over all of
	// it.
	SettlementMemorySlopeMiBPerMin  *float64 `json:"settlement_memory_slope_mib_per_min,omitempty"`
	SettlementHeapSlopeMiBPerMin    *float64 `json:"settlement_heap_slope_mib_per_min,omitempty"`
	SettlementMemoryPeakMiB         *float64 `json:"settlement_memory_peak_mib,omitempty"`
	SettlementGoroutinesSlopePerMin *float64 `json:"settlement_goroutines_slope_per_min,omitempty"`
	SettlementGoroutinesPeak        *float64 `json:"settlement_goroutines_peak,omitempty"`
	// The time a settlement takes, from a result version's timestamp in
	// feed.results to that of the BetSettlementApplied a bet got by it in
	// bet.events.
	SettlementLatencyP50Ms *float64 `json:"settlement_latency_p50_ms,omitempty"`
	SettlementLatencyP99Ms *float64 `json:"settlement_latency_p99_ms,omitempty"`
	// SettlementUnsettledEnd is how many accepted bets may be neither
	// settled by their result's latest version nor voided when the run ends;
	// SettlementMoneyMismatches the number whose money
	// in the ledger, or whose payout, may differ from that version's target,
	// the stake for a voided one; SettlementStaleApplied the number of
	// BetSettlementApplied whose result version does not grow over the one
	// applied to the bet before.
	SettlementUnsettledEnd    *float64 `json:"settlement_unsettled_end,omitempty"`
	SettlementMoneyMismatches *float64 `json:"settlement_money_mismatches,omitempty"`
	SettlementStaleApplied    *float64 `json:"settlement_stale_applied,omitempty"`
	// SettlementOutboxAgeWorstS is how long the oldest event in the outbox of
	// settlement-service may have waited in a sample.
	SettlementOutboxAgeWorstS *float64 `json:"settlement_outbox_age_worst_s,omitempty"`
	// SettlementConsumerLagWorst is the number of messages a consumer group
	// of the settlement may be behind in a sample, each on its own:
	// settlement-results and settlement-bets of settlement-service and
	// wallet-settlement of wallet-service.
	SettlementConsumerLagWorst *float64 `json:"settlement_consumer_lag_worst,omitempty"`

	// The memory and the goroutines of player-service, as the service's: the
	// slopes over the last two thirds of the run, the peaks over all of it.
	PlayerMemorySlopeMiBPerMin  *float64 `json:"player_memory_slope_mib_per_min,omitempty"`
	PlayerHeapSlopeMiBPerMin    *float64 `json:"player_heap_slope_mib_per_min,omitempty"`
	PlayerMemoryPeakMiB         *float64 `json:"player_memory_peak_mib,omitempty"`
	PlayerGoroutinesSlopePerMin *float64 `json:"player_goroutines_slope_per_min,omitempty"`
	PlayerGoroutinesPeak        *float64 `json:"player_goroutines_peak,omitempty"`
	// PlayerLatencyP99Ms is the time of a /me request, from its start to the
	// answer of BFF.
	PlayerLatencyP99Ms *float64 `json:"player_latency_p99_ms,omitempty"`
	// SigninLatencyP99Ms is the time of POST /signin, a sign-in by an email
	// through BFF, from its start to the answer.
	SigninLatencyP99Ms *float64 `json:"signin_latency_p99_ms,omitempty"`
	// PlayerOutboxAgeWorstS is how long the oldest event in the outbox of
	// player-service may have waited in a sample; PlayerPoolAcquireWaitS how
	// long, in seconds over the run, the acquires of its pool may have
	// waited for a connection, all together, as the background pool of
	// wallet-service is judged.
	PlayerOutboxAgeWorstS  *float64 `json:"player_outbox_age_worst_s,omitempty"`
	PlayerPoolAcquireWaitS *float64 `json:"player_pool_acquire_wait_s,omitempty"`
	// PlayerEventsLost is the number of player versions the run's calls
	// caused that may not reach player.events;
	// PlayerProjectionMismatches the number of the run's players the
	// projection of wallet-service may hold at another version, deleted or
	// not, or with another limit at the end.
	PlayerEventsLost           *float64 `json:"player_events_lost,omitempty"`
	PlayerProjectionMismatches *float64 `json:"player_projection_mismatches,omitempty"`
	// PlayerSignupRetries and PlayerEraseRetries are how many times in a run
	// a POST /signup and a DELETE /me BFF answered 503 may be repeated: a
	// floor for a rare transient of a slow runner, not a share of the
	// requests.
	PlayerSignupRetries *float64 `json:"player_signup_retries,omitempty"`
	PlayerEraseRetries  *float64 `json:"player_erase_retries,omitempty"`
	// SigninRetries and RefreshRetries are how many times a run may repeat
	// a POST /signin and a POST /token/refresh BFF answered 503, the
	// harness's players and k6's users together. Each is a floor chosen by
	// analogy with the sign-ups and the erasures, before any run measured
	// them.
	SigninRetries  *float64 `json:"signin_retries,omitempty"`
	RefreshRetries *float64 `json:"refresh_retries,omitempty"`
	// PIICanaryHits is the number of places the canary may find the run's
	// personal data marker in: the logs, the spans, Kafka and the tables.
	PIICanaryHits *float64 `json:"pii_canary_hits,omitempty"`

	// The site's server and web-proxy, which run with the bets: a page's
	// time to the first byte and the share of 5xx, which need k6 to ask
	// pages (site_rate); the process memory and V8's heap, their slopes and
	// peak; the event loop's delay, its p99 between two samples and its
	// worst; the stalls of its watchdog; the memory slope of web-proxy.
	SiteTTFBP50Ms             *float64 `json:"site_ttfb_p50_ms,omitempty"`
	SiteTTFBP95Ms             *float64 `json:"site_ttfb_p95_ms,omitempty"`
	SiteTTFBP99Ms             *float64 `json:"site_ttfb_p99_ms,omitempty"`
	SiteServerErrorShare      *float64 `json:"site_5xx_share,omitempty"`
	SiteMemorySlopeMiBPerMin  *float64 `json:"site_memory_slope_mib_per_min,omitempty"`
	SiteHeapSlopeMiBPerMin    *float64 `json:"site_heap_slope_mib_per_min,omitempty"`
	SiteMemoryPeakMiB         *float64 `json:"site_memory_peak_mib,omitempty"`
	SiteLoopDelayP99Ms        *float64 `json:"site_loop_delay_p99_ms,omitempty"`
	SiteLoopDelayWorstMs      *float64 `json:"site_loop_delay_worst_ms,omitempty"`
	SiteWatchdogStalls        *float64 `json:"site_watchdog_stalls,omitempty"`
	ProxyMemorySlopeMiBPerMin *float64 `json:"proxy_memory_slope_mib_per_min,omitempty"`
}

// NamedBudget is a budget with its name in the budgets file; Value is nil
// when the profile does not set it.
type NamedBudget struct {
	Name  string
	Value *float64
}

// Named lists the budgets with the names they have in the budgets file, in
// the order of the file: the groups below, one after another.
func (b Budgets) Named() []NamedBudget {
	return slices.Concat(
		b.ofService(), b.ofBets(), b.ofPgBouncer(), b.ofChain(),
		b.ofRealtime(), b.ofSettlement(), b.ofPlayer(), b.ofSite(),
	)
}

// ofService lists the budgets every profile can be judged by: the requests,
// the process, and what the service says of its ledger, its pools, its
// outbox, its consumer and its copy of the line.
func (b Budgets) ofService() []NamedBudget {
	return []NamedBudget{
		{"latency_p50_ms", b.LatencyP50Ms},
		{"latency_p95_ms", b.LatencyP95Ms},
		{"latency_p99_ms", b.LatencyP99Ms},
		{"latency_worst_ms", b.LatencyWorstMs},
		{"errors", b.Errors},
		{"hangs", b.Hangs},
		{"memory_slope_mib_per_min", b.MemorySlopeMiBPerMin},
		{"heap_slope_mib_per_min", b.HeapSlopeMiBPerMin},
		{"memory_peak_mib", b.MemoryPeakMiB},
		{"goroutines_slope_per_min", b.GoroutinesSlopePerMin},
		{"goroutines_peak", b.GoroutinesPeak},
		{"rate_share", b.RateShare},
		{"ledger_invariant_violations", b.InvariantViolations},
		{"reconcile_age_worst_s", b.ReconcileAgeWorstS},
		{"pool_in_use_share", b.PoolInUseShare},
		{"worker_pool_acquire_wait_s", b.WorkerPoolAcquireWaitS},
		{"watchdog_stalls", b.WatchdogStalls},
		{"dlq_messages", b.DeadLetters},
		{"outbox_age_worst_s", b.OutboxAgeWorstS},
		{"consumer_lag_worst", b.ConsumerLagWorst},
		{"projection_lag_worst_s", b.ProjectionLagWorstS},
	}
}

// ofBets lists the budgets that only a run that places bets can be judged
// by. BFF's are among them: every request of a bet goes through it.
func (b Budgets) ofBets() []NamedBudget {
	return []NamedBudget{
		{"bet_latency_p50_ms", b.BetLatencyP50Ms},
		{"bet_latency_p95_ms", b.BetLatencyP95Ms},
		{"bet_latency_p99_ms", b.BetLatencyP99Ms},
		{"bet_latency_worst_ms", b.BetLatencyWorstMs},
		{"bet_errors", b.BetErrors},
		{"bet_rate_share", b.BetRateShare},
		{"idempotency_violations", b.IdempotencyViolations},
		{"events_lost", b.EventsLost},
		{"events_duplicate_effects", b.EventsDuplicateEffects},
		{"event_latency_p50_ms", b.EventLatencyP50Ms},
		{"event_latency_p99_ms", b.EventLatencyP99Ms},
		{"rate_limited_unexpected", b.RateLimitedUnexpected},
		{"bff_memory_slope_mib_per_min", b.BFFMemorySlopeMiBPerMin},
		{"bff_heap_slope_mib_per_min", b.BFFHeapSlopeMiBPerMin},
		{"bff_memory_peak_mib", b.BFFMemoryPeakMiB},
		{"bff_goroutines_slope_per_min", b.BFFGoroutinesSlopePerMin},
		{"bff_goroutines_peak", b.BFFGoroutinesPeak},
		{"bff_rate_limit_failures", b.BFFRateLimitFailures},
		{"bff_redis_pool_timeouts", b.BFFRedisPoolTimeouts},
		{"bff_redis_pool_wait_s", b.BFFRedisPoolWaitS},
	}
}

// ofPgBouncer lists the waits in PgBouncer: every service and the harness
// reach PostgreSQL through it, whatever the profile loads.
func (b Budgets) ofPgBouncer() []NamedBudget {
	return []NamedBudget{
		{"pgbouncer_wait_worst_ms", b.PgBouncerWaitWorstMs},
		{"pgbouncer_wait_per_xact_ms", b.PgBouncerWaitPerXactMs},
	}
}

// ofChain lists the budgets that only a run with a feed can be judged by:
// without feed-simulator and line-service there is no chain to measure.
func (b Budgets) ofChain() []NamedBudget {
	return []NamedBudget{
		{"feed_rate_share", b.FeedRateShare},
		{"line_latency_p50_ms", b.LineLatencyP50Ms},
		{"line_latency_p99_ms", b.LineLatencyP99Ms},
		{"line_updates_lost", b.LineUpdatesLost},
		{"line_version_regressions", b.LineVersionRegressions},
		{"line_consumer_lag_worst", b.LineConsumerLagWorst},
		{"line_selections_peak", b.LineSelectionsPeak},
		{"line_restore_worst_s", b.LineRestoreWorstS},
		{"catalog_age_worst_s", b.CatalogAgeWorstS},
		{"catalog_mismatches", b.CatalogMismatches},
		{"redis_used_memory_growth_mib", b.RedisUsedMemoryGrowthMiB},
		{"line_names_keys_end", b.LineNamesKeysEnd},
		{"line_names_missing", b.LineNamesMissing},
		{"line_memory_slope_mib_per_min", b.LineMemorySlopeMiBPerMin},
		{"line_heap_slope_mib_per_min", b.LineHeapSlopeMiBPerMin},
		{"line_memory_peak_mib", b.LineMemoryPeakMiB},
		{"line_goroutines_slope_per_min", b.LineGoroutinesSlopePerMin},
		{"line_goroutines_peak", b.LineGoroutinesPeak},
		{"feed_memory_slope_mib_per_min", b.FeedMemorySlopeMiBPerMin},
		{"feed_heap_slope_mib_per_min", b.FeedHeapSlopeMiBPerMin},
		{"feed_memory_peak_mib", b.FeedMemoryPeakMiB},
		{"feed_goroutines_slope_per_min", b.FeedGoroutinesSlopePerMin},
		{"feed_goroutines_peak", b.FeedGoroutinesPeak},
	}
}

// ofRealtime lists the budgets of realtime-service. It runs with the bets:
// its clients are the run's players, with BFF's tickets, and the events they
// wait for are the bets'.
func (b Budgets) ofRealtime() []NamedBudget {
	return []NamedBudget{
		{"realtime_memory_slope_mib_per_min", b.RealtimeMemorySlopeMiBPerMin},
		{"realtime_heap_slope_mib_per_min", b.RealtimeHeapSlopeMiBPerMin},
		{"realtime_memory_peak_mib", b.RealtimeMemoryPeakMiB},
		{"realtime_goroutines_slope_per_min", b.RealtimeGoroutinesSlopePerMin},
		{"realtime_goroutines_peak", b.RealtimeGoroutinesPeak},
		{"realtime_goroutines_end_excess", b.RealtimeGoroutinesEndExcess},
		{"realtime_connections_end", b.RealtimeConnectionsEnd},
		{"realtime_delta_latency_p50_ms", b.RealtimeDeltaLatencyP50Ms},
		{"realtime_delta_latency_p99_ms", b.RealtimeDeltaLatencyP99Ms},
		{"realtime_event_latency_p99_ms", b.RealtimeEventLatencyP99Ms},
		{"realtime_events_missed", b.RealtimeEventsMissed},
		{"realtime_seq_violations", b.RealtimeSeqViolations},
		{"realtime_unexpected_closes", b.RealtimeUnexpectedCloses},
		{"realtime_guest_personal_events", b.RealtimeGuestPersonalEvents},
		{"realtime_messages_skipped", b.RealtimeMessagesSkipped},
		{"realtime_projection_lag_worst_s", b.RealtimeProjectionLagWorstS},
		{"realtime_shutdown_worst_s", b.RealtimeShutdownWorstS},
	}
}

// ofSettlement lists the budgets of settlement-service and of the settlement
// itself. It runs with the bets: what it settles are the run's bets, by the
// results of its feed.
func (b Budgets) ofSettlement() []NamedBudget {
	return []NamedBudget{
		{"settlement_memory_slope_mib_per_min", b.SettlementMemorySlopeMiBPerMin},
		{"settlement_heap_slope_mib_per_min", b.SettlementHeapSlopeMiBPerMin},
		{"settlement_memory_peak_mib", b.SettlementMemoryPeakMiB},
		{"settlement_goroutines_slope_per_min", b.SettlementGoroutinesSlopePerMin},
		{"settlement_goroutines_peak", b.SettlementGoroutinesPeak},
		{"settlement_latency_p50_ms", b.SettlementLatencyP50Ms},
		{"settlement_latency_p99_ms", b.SettlementLatencyP99Ms},
		{"settlement_unsettled_end", b.SettlementUnsettledEnd},
		{"settlement_money_mismatches", b.SettlementMoneyMismatches},
		{"settlement_stale_applied", b.SettlementStaleApplied},
		{"settlement_outbox_age_worst_s", b.SettlementOutboxAgeWorstS},
		{"settlement_consumer_lag_worst", b.SettlementConsumerLagWorst},
	}
}

// ofPlayer lists the budgets of player-service, its players and the canary.
// They run with the bets: the players are the ones placing them, and their
// personal data is what the canary searches for.
func (b Budgets) ofPlayer() []NamedBudget {
	return []NamedBudget{
		{"player_memory_slope_mib_per_min", b.PlayerMemorySlopeMiBPerMin},
		{"player_heap_slope_mib_per_min", b.PlayerHeapSlopeMiBPerMin},
		{"player_memory_peak_mib", b.PlayerMemoryPeakMiB},
		{"player_goroutines_slope_per_min", b.PlayerGoroutinesSlopePerMin},
		{"player_goroutines_peak", b.PlayerGoroutinesPeak},
		{"player_latency_p99_ms", b.PlayerLatencyP99Ms},
		{"signin_latency_p99_ms", b.SigninLatencyP99Ms},
		{"player_outbox_age_worst_s", b.PlayerOutboxAgeWorstS},
		{"player_pool_acquire_wait_s", b.PlayerPoolAcquireWaitS},
		{"player_events_lost", b.PlayerEventsLost},
		{"player_projection_mismatches", b.PlayerProjectionMismatches},
		{"player_signup_retries", b.PlayerSignupRetries},
		{"player_erase_retries", b.PlayerEraseRetries},
		{"signin_retries", b.SigninRetries},
		{"refresh_retries", b.RefreshRetries},
		{"pii_canary_hits", b.PIICanaryHits},
	}
}

// ofSite lists the site's budgets and web-proxy's: the site runs with BFF,
// which runs with the bets.
func (b Budgets) ofSite() []NamedBudget {
	return append(b.ofSitePages(), []NamedBudget{
		{"site_memory_slope_mib_per_min", b.SiteMemorySlopeMiBPerMin},
		{"site_heap_slope_mib_per_min", b.SiteHeapSlopeMiBPerMin},
		{"site_memory_peak_mib", b.SiteMemoryPeakMiB},
		{"site_loop_delay_p99_ms", b.SiteLoopDelayP99Ms},
		{"site_loop_delay_worst_ms", b.SiteLoopDelayWorstMs},
		{"site_watchdog_stalls", b.SiteWatchdogStalls},
		{"proxy_memory_slope_mib_per_min", b.ProxyMemorySlopeMiBPerMin},
	}...)
}

// ofSitePages lists the budgets that need k6 to ask the site for pages.
func (b Budgets) ofSitePages() []NamedBudget {
	return []NamedBudget{
		{"site_ttfb_p50_ms", b.SiteTTFBP50Ms},
		{"site_ttfb_p95_ms", b.SiteTTFBP95Ms},
		{"site_ttfb_p99_ms", b.SiteTTFBP99Ms},
		{"site_5xx_share", b.SiteServerErrorShare},
	}
}

// WithoutSite clears the page rate, the site's warm-up and the site and
// web-proxy budgets.
func (p Profile) WithoutSite() Profile {
	p.SiteRate, p.SiteWarmup = 0, 0
	b := &p.Budgets
	b.SiteTTFBP50Ms, b.SiteTTFBP95Ms, b.SiteTTFBP99Ms, b.SiteServerErrorShare = nil, nil, nil, nil
	b.SiteMemorySlopeMiBPerMin, b.SiteHeapSlopeMiBPerMin, b.SiteMemoryPeakMiB = nil, nil, nil
	b.SiteLoopDelayP99Ms, b.SiteLoopDelayWorstMs, b.SiteWatchdogStalls = nil, nil, nil
	b.ProxyMemorySlopeMiBPerMin = nil
	return p
}
