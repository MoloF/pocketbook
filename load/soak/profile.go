package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// minGrowthRun is the shortest run on which memory growth is judged. Memory
// allocated while a process warms up can keep creeping past the first
// minutes, so a shorter run reports a leak that is not there, or misses one
// that is.
const minGrowthRun = 5 * time.Minute

// soakProfile is the laptop's soak, soakCIProfile the CI soak. CI runners of
// the same size differ tenfold and more in chain latency, so soak-ci takes
// its latency budgets and BFF's Redis pool wait from CI runs while the
// laptop keeps the strict ones. CI runs it without the site, so it has no
// site budgets.
const (
	soakProfile   = "soak"
	soakCIProfile = "soak-ci"
)

// maxBetRate is the highest rate of bets, reads, updates of the feed or
// states of the players a profile may ask for: the harness hands the bets,
// the reads and the states out by a ticker, one tick a call, and
// feed-simulator paces the feed itself.
const maxBetRate = 1000

// profile is one way to run the scenario: how hard, for how long, and what
// the run must hold. The profiles are written in the budgets file next to
// the scenario.
type profile struct {
	// Name is the key of the profile in the budgets file.
	Name string `json:"-"`
	// Rate is the number of GET /healthz requests started per second.
	Rate int `json:"rate"`
	// BetRate is the number of PlaceBet calls the harness starts per
	// second, over gRPC straight to the service, while the requests run.
	// Zero: the run places no bets, and the four rates below are zero too.
	BetRate int `json:"bet_rate,omitempty"`
	// ReadRate is the number of GetBalance and GetBet calls per second.
	ReadRate int `json:"read_rate,omitempty"`
	// FeedRate is the number of updates of odds, OddsReceived, that
	// feed-simulator publishes per second to feed.odds; line-service turns
	// them into the line the bets are placed against.
	FeedRate int `json:"feed_rate,omitempty"`
	// PlayerRate is the number of states of the players per second: a
	// daily limit set with PUT /me/limits and a profile read with GET /me,
	// through BFF to player-service.
	PlayerRate int `json:"player_rate,omitempty"`
	// ResultCorrectionShare is the share of the markets whose result
	// feed-simulator corrects with a version 2 after the first one, which
	// settles their bets again (FEED_RESULT_CORRECTION_SHARE).
	ResultCorrectionShare float64 `json:"result_correction_share,omitempty"`
	// SiteRate is the number of pages of the site k6 asks per second
	// through web-proxy, both brands in turn (load/site.js). The site runs
	// in every run with bets; zero: no k6 asks its pages. The soak asks 20,
	// for CPU: a page costs the site about 3 ms of CPU on the laptop, so 20
	// a second take less than half of what 50 took, the rate at which the 4
	// CPUs of a runner of CI held the catalog of BFF over its budgets. 20
	// also asks twice the pages of 10, so a leak of 0.9 KiB a page fails the
	// slope. The memory verdict of the site still depends on when its
	// footprint falls in the run (card C-0019; README, «The site in the
	// soak»).
	SiteRate int `json:"site_rate,omitempty"`
	// EndToEnd runs the end-to-end tests of the web layer against the
	// services of the run while its load goes on, and the run waits for
	// them (`make e2e`).
	EndToEnd bool `json:"e2e,omitempty"`
	// Demo runs the whole system for a person to try by hand until it is
	// interrupted (`make demo`): nothing loads it and nothing is judged.
	Demo bool `json:"demo,omitempty"`
	// EventLifetime is how long a match of feed-simulator lasts; zero: its
	// default. The end-to-end tests wait for a match to end and settle.
	EventLifetime duration `json:"event_lifetime,omitempty"`
	// Duration is how long the load runs.
	Duration duration `json:"duration"`
	Budgets  budgets  `json:"budgets"`
}

// budgets are the limits of a run. A budget that is not set is not checked;
// the soak profile must set every one of them, and soak-ci all but the
// site's.
//
// The first eleven are about the requests and about the process of the
// service. The next three are about what the service says of its ledger and
// of its pools of connections, then the stalls of its watchdog, the age of
// its outbox and the lag of its consumer, the lag of its copy of the line.
// Twenty are about the bets, their events and BFF, which they go through,
// and are set only by a profile that places bets. Two are about the waits
// in PgBouncer. Nineteen are about the chain the feed drives —
// feed-simulator, line-service and the catalog in Redis — and are set only
// by a profile with a feed. Fifteen are about realtime-service and its
// clients, eleven about settlement-service and the settlement of the bets,
// ten about player-service, its players and the canary; the three are set
// only by a profile that places bets. The last eleven are about the server
// of the site and web-proxy, which run with the bets too.
type budgets struct {
	LatencyP50Ms   *float64 `json:"latency_p50_ms,omitempty"`
	LatencyP95Ms   *float64 `json:"latency_p95_ms,omitempty"`
	LatencyP99Ms   *float64 `json:"latency_p99_ms,omitempty"`
	LatencyWorstMs *float64 `json:"latency_worst_ms,omitempty"`
	// Errors is the number of requests that may get anything but 200.
	Errors *float64 `json:"errors,omitempty"`
	// Hangs is the number of requests that may get no reply within hangAfter.
	Hangs *float64 `json:"hangs,omitempty"`
	// The slopes are judged over the last two thirds of the run, the peaks
	// over all of it. The memory of a process is its physical footprint on
	// macOS and its RSS on Linux (PR-100308, footprint.go); the heap is the
	// heap in use of its Go runtime, go_memstats_heap_inuse_bytes, on both.
	// The other processes have budgets of the same three under their
	// prefix.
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
	// ReconcileAgeWorstS is how old, in seconds, the last successful check
	// of the ledger may be in a sample: a service that keeps checking keeps
	// it under its interval.
	ReconcileAgeWorstS *float64 `json:"reconcile_age_worst_s,omitempty"`
	// PoolInUseShare is the share of a pool of connections a service may
	// have in use in a sample, for example 0.9: for each pool the run
	// follows, but those poolsJudgedByWait names.
	PoolInUseShare *float64 `json:"pool_in_use_share,omitempty"`
	// WorkerPoolAcquireWaitS is how long, in seconds over the run, the
	// acquires of the pool of the background of the service may have waited
	// for a connection, all of them together (C-0011).
	WorkerPoolAcquireWaitS *float64 `json:"worker_pool_acquire_wait_s,omitempty"`
	// WatchdogStalls is the number of stalls the watchdog of the service may
	// report, all its loops together.
	WatchdogStalls *float64 `json:"watchdog_stalls,omitempty"`
	// DeadLetters is the number of messages a consumer may send to a
	// dead-letter topic, for every consumer group on its own: the readers
	// of the line and of the players of wallet-service, and the consumer of
	// the feed of line-service. A message there is one the service can never
	// process, and the run names the group that sent it.
	DeadLetters *float64 `json:"dlq_messages,omitempty"`
	// OutboxAgeWorstS is how long, in seconds, the oldest event of the
	// outbox of the service that is not sent yet may have waited in a
	// sample.
	OutboxAgeWorstS *float64 `json:"outbox_age_worst_s,omitempty"`
	// ConsumerLagWorst is the number of messages the consumer of
	// player.events may be behind the end of its topic in a sample, all
	// partitions together.
	ConsumerLagWorst *float64 `json:"consumer_lag_worst,omitempty"`
	// ProjectionLagWorstS is how far behind line.odds, in seconds, the copy
	// of the line may be in a sample: projection_lag_seconds.
	ProjectionLagWorstS *float64 `json:"projection_lag_worst_s,omitempty"`

	// The time of a PlaceBet call, from its start to its answer.
	BetLatencyP50Ms   *float64 `json:"bet_latency_p50_ms,omitempty"`
	BetLatencyP95Ms   *float64 `json:"bet_latency_p95_ms,omitempty"`
	BetLatencyP99Ms   *float64 `json:"bet_latency_p99_ms,omitempty"`
	BetLatencyWorstMs *float64 `json:"bet_latency_worst_ms,omitempty"`
	// BetErrors is the number of calls of the API that may fail: anything
	// but an answer, a refusal by a rule included, and ABORTED to a repeat
	// of a key sent while its first request ran.
	BetErrors *float64 `json:"bet_errors,omitempty"`
	// BetRateShare is the share of the target rate of the bets the run must
	// reach at least.
	BetRateShare *float64 `json:"bet_rate_share,omitempty"`
	// IdempotencyViolations is the number of keys that may have got two
	// answers, or other than one bet, one hold and one key in the database.
	IdempotencyViolations *float64 `json:"idempotency_violations,omitempty"`
	// EventsLost is the number of events of the bets and the balances that
	// may not have reached the harness once it was given its time after
	// the load; EventsDuplicateEffects the number of events beyond the
	// first one of a bet or of an operation of the ledger.
	EventsLost             *float64 `json:"events_lost,omitempty"`
	EventsDuplicateEffects *float64 `json:"events_duplicate_effects,omitempty"`
	// The time of BetAccepted, from the answer to PlaceBet to the moment
	// the harness reads the event from bet.events.
	EventLatencyP50Ms *float64 `json:"event_latency_p50_ms,omitempty"`
	EventLatencyP99Ms *float64 `json:"event_latency_p99_ms,omitempty"`
	// RateLimitedUnexpected is the number of requests of the scenario that
	// may get 429 from BFF: only the noisy player is meant to.
	RateLimitedUnexpected *float64 `json:"rate_limited_unexpected,omitempty"`
	// The memory and the goroutines of BFF, as those of the service: the
	// slopes over the last two thirds of the run, the peaks over all of it.
	BFFMemorySlopeMiBPerMin  *float64 `json:"bff_memory_slope_mib_per_min,omitempty"`
	BFFHeapSlopeMiBPerMin    *float64 `json:"bff_heap_slope_mib_per_min,omitempty"`
	BFFMemoryPeakMiB         *float64 `json:"bff_memory_peak_mib,omitempty"`
	BFFGoroutinesSlopePerMin *float64 `json:"bff_goroutines_slope_per_min,omitempty"`
	BFFGoroutinesPeak        *float64 `json:"bff_goroutines_peak,omitempty"`
	// BFFRateLimitFailures is the number of requests the limit of BFF may
	// let through because Redis did not answer, and BFFRedisPoolTimeouts
	// the number that may find no connection of its pool of Redis in time:
	// either way the limit is open, and nothing else shows it.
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
	// PgBouncerWaitPerXactMs is how long a transaction may have waited for
	// a server connection on average over the run, in milliseconds, in
	// every pool on its own: total_wait_time over total_xact_count of SHOW
	// STATS, from the first sample to the last.
	PgBouncerWaitPerXactMs *float64 `json:"pgbouncer_wait_per_xact_ms,omitempty"`

	// FeedRateShare is the share of the target rate of the feed the run must
	// reach at least: the updates of odds the harness read from feed.odds
	// with a timestamp inside the load, over feed_rate times the duration.
	FeedRateShare *float64 `json:"feed_rate_share,omitempty"`
	// The time one update of the feed takes to reach line.odds, from the
	// timestamp of the OddsReceived to that of the first LineUpdated which
	// carries its version of the feed.
	LineLatencyP50Ms *float64 `json:"line_latency_p50_ms,omitempty"`
	LineLatencyP99Ms *float64 `json:"line_latency_p99_ms,omitempty"`
	// LineUpdatesLost is the number of updates of the feed that may reach
	// line.odds in no state at all; LineVersionRegressions the number of
	// states whose version of the line does not count up.
	LineUpdatesLost        *float64 `json:"line_updates_lost,omitempty"`
	LineVersionRegressions *float64 `json:"line_version_regressions,omitempty"`
	// LineConsumerLagWorst is the number of messages the consumer of the
	// feed of line-service may be behind in a sample, all its partitions
	// together.
	LineConsumerLagWorst *float64 `json:"line_consumer_lag_worst,omitempty"`
	// LineSelectionsPeak is the number of selections a copy of the line may
	// hold in a sample: for line-service and for wallet-service, each on its
	// own. The tombstones of the closed markets are what keeps it bounded.
	LineSelectionsPeak *float64 `json:"line_selections_peak,omitempty"`
	// LineRestoreWorstS is how long, in seconds, a service may take to read
	// its line back and open: for line-service, from its start to its first
	// 200 on /healthz, and for wallet-service, from its start to SERVING.
	LineRestoreWorstS *float64 `json:"line_restore_worst_s,omitempty"`
	// CatalogAgeWorstS is how old, in seconds, the last sync of the catalog
	// in Redis may be in a sample.
	CatalogAgeWorstS *float64 `json:"catalog_age_worst_s,omitempty"`
	// CatalogMismatches is the number of matches, markets, statuses and sets
	// of selections the catalog in Redis may differ from the line in at the
	// end of the run.
	CatalogMismatches *float64 `json:"catalog_mismatches,omitempty"`
	// RedisUsedMemoryGrowthMiB is how much the used_memory of INFO memory of
	// the shared Redis may grow over the run: the highest of the samples
	// minus what it was when the chain started. The memory the server has
	// anyway, and the names earlier runs left for LINE_NAMES_TTL, are no
	// part of it; whether the names of the stand fit the Redis is a test
	// of internal/line/catalog, by the formula of DEC-100174.
	RedisUsedMemoryGrowthMiB *float64 `json:"redis_used_memory_growth_mib,omitempty"`
	// LineNamesKeysEnd is how many keys Redis may hold at the end, once the
	// line is empty, beyond one for every selection and every match the
	// line published in the run: the names of the history (DEC-100174),
	// and nothing more than the counters of BFF that still live. INFO
	// keyspace counts an expired key until the server reclaims it, so the
	// counters of the end of a run count, and those of the run before it
	// may be reclaimed during it: the number may come out below zero.
	LineNamesKeysEnd *float64 `json:"line_names_keys_end,omitempty"`
	// LineNamesMissing is how many selections and matches of the run may go
	// without their names through GET /catalog/selections of BFF at the end:
	// line-service writes them and BFF reads them, each under its own
	// prefixes of the keys.
	LineNamesMissing *float64 `json:"line_names_missing,omitempty"`
	// The memory and the goroutines of line-service and of feed-simulator,
	// as those of the service: the slopes over the last two thirds of the
	// run, the peaks over all of it.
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

	// The memory and the goroutines of realtime-service, as those of the
	// service: the slopes over the last two thirds of the run, the peaks
	// over all of it.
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
	// RealtimeEventLatencyP99Ms is the time of the event of an accepted bet,
	// from the answer to POST /bets to the moment a connection of its
	// player reads it; RealtimeEventsMissed the number of such events a
	// player connected all along may not get.
	RealtimeEventLatencyP99Ms *float64 `json:"realtime_event_latency_p99_ms,omitempty"`
	RealtimeEventsMissed      *float64 `json:"realtime_events_missed,omitempty"`
	// RealtimeSeqViolations is the number of messages a client may get
	// against the protocol: a delta before its snapshot, a seq that does not
	// grow, a topic not asked for, an error. RealtimeUnexpectedCloses the
	// number of connections of the players that may end, or not open, for
	// any reason but their client, the end of their session or the stop of
	// the service.
	RealtimeSeqViolations    *float64 `json:"realtime_seq_violations,omitempty"`
	RealtimeUnexpectedCloses *float64 `json:"realtime_unexpected_closes,omitempty"`
	// RealtimeGuestPersonalEvents is how many personal events the guests of
	// the run may get: a guest has no player (DEC-100172).
	RealtimeGuestPersonalEvents *float64 `json:"realtime_guest_personal_events,omitempty"`
	// RealtimeMessagesSkipped is the number of messages of Kafka the service
	// may pass by unread: realtime_messages_skipped_total.
	RealtimeMessagesSkipped *float64 `json:"realtime_messages_skipped,omitempty"`
	// RealtimeProjectionLagWorstS is how far behind line.odds its copy of the
	// line may be in a sample.
	RealtimeProjectionLagWorstS *float64 `json:"realtime_projection_lag_worst_s,omitempty"`
	// RealtimeShutdownWorstS is how long the service may take to stop with
	// clients connected, from SIGTERM to its exit.
	RealtimeShutdownWorstS *float64 `json:"realtime_shutdown_worst_s,omitempty"`

	// The memory and the goroutines of settlement-service, as those of the
	// service: the slopes over the last two thirds of the run, the peaks
	// over all of it.
	SettlementMemorySlopeMiBPerMin  *float64 `json:"settlement_memory_slope_mib_per_min,omitempty"`
	SettlementHeapSlopeMiBPerMin    *float64 `json:"settlement_heap_slope_mib_per_min,omitempty"`
	SettlementMemoryPeakMiB         *float64 `json:"settlement_memory_peak_mib,omitempty"`
	SettlementGoroutinesSlopePerMin *float64 `json:"settlement_goroutines_slope_per_min,omitempty"`
	SettlementGoroutinesPeak        *float64 `json:"settlement_goroutines_peak,omitempty"`
	// The time of a settlement, from the timestamp of a version of a result
	// in feed.results to that of the BetSettlementApplied of a bet by that
	// version in bet.events.
	SettlementLatencyP50Ms *float64 `json:"settlement_latency_p50_ms,omitempty"`
	SettlementLatencyP99Ms *float64 `json:"settlement_latency_p99_ms,omitempty"`
	// SettlementUnsettledEnd is the number of accepted bets that may be
	// neither settled by the latest version of their result nor voided at
	// the end of the run; SettlementMoneyMismatches the number whose money
	// in the ledger, or whose payout, may differ from the target of that
	// version, the stake for a voided one; SettlementStaleApplied the number
	// of BetSettlementApplied whose version of the result does not grow over
	// the one applied to the bet before.
	SettlementUnsettledEnd    *float64 `json:"settlement_unsettled_end,omitempty"`
	SettlementMoneyMismatches *float64 `json:"settlement_money_mismatches,omitempty"`
	SettlementStaleApplied    *float64 `json:"settlement_stale_applied,omitempty"`
	// SettlementOutboxAgeWorstS is how long the oldest event of the outbox of
	// settlement-service may have waited in a sample.
	SettlementOutboxAgeWorstS *float64 `json:"settlement_outbox_age_worst_s,omitempty"`
	// SettlementConsumerLagWorst is the number of messages a consumer group
	// of the settlement may be behind in a sample, each on its own:
	// settlement-results and settlement-bets of settlement-service and
	// wallet-settlement of wallet-service.
	SettlementConsumerLagWorst *float64 `json:"settlement_consumer_lag_worst,omitempty"`

	// The memory and the goroutines of player-service, as those of the
	// service: the slopes over the last two thirds of the run, the peaks
	// over all of it.
	PlayerMemorySlopeMiBPerMin  *float64 `json:"player_memory_slope_mib_per_min,omitempty"`
	PlayerHeapSlopeMiBPerMin    *float64 `json:"player_heap_slope_mib_per_min,omitempty"`
	PlayerMemoryPeakMiB         *float64 `json:"player_memory_peak_mib,omitempty"`
	PlayerGoroutinesSlopePerMin *float64 `json:"player_goroutines_slope_per_min,omitempty"`
	PlayerGoroutinesPeak        *float64 `json:"player_goroutines_peak,omitempty"`
	// PlayerLatencyP99Ms is the time of a request of /me, from its start to
	// the answer of BFF.
	PlayerLatencyP99Ms *float64 `json:"player_latency_p99_ms,omitempty"`
	// SigninLatencyP99Ms is the time of POST /signin, a sign-in by an email
	// through BFF, from its start to the answer (PR-100308).
	SigninLatencyP99Ms *float64 `json:"signin_latency_p99_ms,omitempty"`
	// PlayerOutboxAgeWorstS is how long the oldest event of the outbox of
	// player-service may have waited in a sample; PlayerPoolAcquireWaitS how
	// long, in seconds over the run, the acquires of its pool may have
	// waited for a connection, all together, as the pool of the background
	// of wallet-service is judged (DEC-100139).
	PlayerOutboxAgeWorstS  *float64 `json:"player_outbox_age_worst_s,omitempty"`
	PlayerPoolAcquireWaitS *float64 `json:"player_pool_acquire_wait_s,omitempty"`
	// PlayerEventsLost is the number of versions of the players the calls
	// of the run caused that may not reach player.events;
	// PlayerProjectionMismatches the number of players of the run the
	// projection of wallet-service may hold at another version, deleted or
	// not, or with another limit at the end.
	PlayerEventsLost           *float64 `json:"player_events_lost,omitempty"`
	PlayerProjectionMismatches *float64 `json:"player_projection_mismatches,omitempty"`
	// PlayerSignupRetries and PlayerEraseRetries are how many times in a run
	// a POST /signup and a DELETE /me BFF answered 503 may be repeated: a
	// floor for a rare transient of a slow runner, not a share of the
	// requests (review #4 of T-0015).
	PlayerSignupRetries *float64 `json:"player_signup_retries,omitempty"`
	PlayerEraseRetries  *float64 `json:"player_erase_retries,omitempty"`
	// SigninRetries and RefreshRetries are how many times a run may repeat
	// a POST /signin and a POST /token/refresh BFF answered 503, the
	// harness's players and k6's users together. Each is a floor chosen by
	// analogy with the sign-ups and the erasures, before any run measured
	// them.
	SigninRetries  *float64 `json:"signin_retries,omitempty"`
	RefreshRetries *float64 `json:"refresh_retries,omitempty"`
	// PIICanaryHits is the number of places the canary may find the marker
	// of the personal data of the run in: the logs, the spans, Kafka and
	// the tables (MEC-PII).
	PIICanaryHits *float64 `json:"pii_canary_hits,omitempty"`

	// The server of the site and web-proxy (MEC-WEB, «Выдержка»): the
	// time to the first byte of a page and the share of 5xx, which need
	// k6 to ask pages (site_rate); the memory of the process and the heap
	// of V8, their slopes and peak; the delay of the event loop, its p99
	// between two samples and its worst; the stalls of its watchdog; the
	// slope of the memory of web-proxy. Set only by a profile with bets.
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

// named lists the budgets with the names they have in the budgets file.
func (b budgets) named() []namedBudget {
	return []namedBudget{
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
		{"pgbouncer_wait_worst_ms", b.PgBouncerWaitWorstMs},
		{"pgbouncer_wait_per_xact_ms", b.PgBouncerWaitPerXactMs},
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
		{"site_ttfb_p50_ms", b.SiteTTFBP50Ms},
		{"site_ttfb_p95_ms", b.SiteTTFBP95Ms},
		{"site_ttfb_p99_ms", b.SiteTTFBP99Ms},
		{"site_5xx_share", b.SiteServerErrorShare},
		{"site_memory_slope_mib_per_min", b.SiteMemorySlopeMiBPerMin},
		{"site_heap_slope_mib_per_min", b.SiteHeapSlopeMiBPerMin},
		{"site_memory_peak_mib", b.SiteMemoryPeakMiB},
		{"site_loop_delay_p99_ms", b.SiteLoopDelayP99Ms},
		{"site_loop_delay_worst_ms", b.SiteLoopDelayWorstMs},
		{"site_watchdog_stalls", b.SiteWatchdogStalls},
		{"proxy_memory_slope_mib_per_min", b.ProxyMemorySlopeMiBPerMin},
	}
}

// withoutSite clears the page rate and the site and web-proxy budgets.
func (p profile) withoutSite() profile {
	p.SiteRate = 0
	b := &p.Budgets
	b.SiteTTFBP50Ms, b.SiteTTFBP95Ms, b.SiteTTFBP99Ms, b.SiteServerErrorShare = nil, nil, nil, nil
	b.SiteMemorySlopeMiBPerMin, b.SiteHeapSlopeMiBPerMin, b.SiteMemoryPeakMiB = nil, nil, nil
	b.SiteLoopDelayP99Ms, b.SiteLoopDelayWorstMs, b.SiteWatchdogStalls = nil, nil, nil
	b.ProxyMemorySlopeMiBPerMin = nil
	return p
}

// ofSite lists the budgets of the site and of web-proxy: the site runs with
// BFF, which runs with the bets.
func (b budgets) ofSite() []namedBudget {
	return append(b.ofSitePages(), []namedBudget{
		{"site_memory_slope_mib_per_min", b.SiteMemorySlopeMiBPerMin},
		{"site_heap_slope_mib_per_min", b.SiteHeapSlopeMiBPerMin},
		{"site_memory_peak_mib", b.SiteMemoryPeakMiB},
		{"site_loop_delay_p99_ms", b.SiteLoopDelayP99Ms},
		{"site_loop_delay_worst_ms", b.SiteLoopDelayWorstMs},
		{"site_watchdog_stalls", b.SiteWatchdogStalls},
		{"proxy_memory_slope_mib_per_min", b.ProxyMemorySlopeMiBPerMin},
	}...)
}

// ofSitePages lists the budgets of the pages k6 asks.
func (b budgets) ofSitePages() []namedBudget {
	return []namedBudget{
		{"site_ttfb_p50_ms", b.SiteTTFBP50Ms},
		{"site_ttfb_p95_ms", b.SiteTTFBP95Ms},
		{"site_ttfb_p99_ms", b.SiteTTFBP99Ms},
		{"site_5xx_share", b.SiteServerErrorShare},
	}
}

// ofPlayer lists the budgets of player-service, its players and the canary.
// They run with the bets: the players are the players of the bets, and
// their personal data is what the canary searches for.
func (b budgets) ofPlayer() []namedBudget {
	return []namedBudget{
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

// ofSettlement lists the budgets of settlement-service and of the settlement
// of the bets. It runs with the bets: what it settles are the bets of the
// run, by the results of its feed.
func (b budgets) ofSettlement() []namedBudget {
	return []namedBudget{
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

// ofRealtime lists the budgets of realtime-service. It runs with the bets:
// its clients are the players of the run, with tickets of BFF, and their
// events are those of the bets.
func (b budgets) ofRealtime() []namedBudget {
	return []namedBudget{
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

// ofChain lists the budgets that only a run with a feed can be judged by:
// without feed-simulator and line-service there is no chain to measure.
func (b budgets) ofChain() []namedBudget {
	return []namedBudget{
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

// ofBets lists the budgets that only a run that places bets can be judged
// by.
func (b budgets) ofBets() []namedBudget {
	return []namedBudget{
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
		// BFF runs with the bets: every request of them goes through it.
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

type namedBudget struct {
	name  string
	value *float64
}

// duration is a time.Duration written in JSON as a string like "5m".
type duration time.Duration

func (d *duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return errors.New(`want a duration in quotes, like "5m"`)
	}
	parsed, err := time.ParseDuration(text)
	if err != nil {
		return err
	}
	*d = duration(parsed)
	return nil
}

func (d duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// loadProfile reads the profile called name from the budgets file at path
// and refuses one that must not be run.
func loadProfile(path, name string) (profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return profile{}, fmt.Errorf("read budgets: %w", err)
	}

	// A misspelled budget would otherwise be skipped in silence, and its
	// check with it.
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var profiles map[string]profile
	if err := decoder.Decode(&profiles); err != nil {
		return profile{}, fmt.Errorf("budgets file %s: %w", path, err)
	}

	p, found := profiles[name]
	if !found {
		known := make([]string, 0, len(profiles))
		for key := range profiles {
			known = append(known, key)
		}
		sort.Strings(known)
		return profile{}, fmt.Errorf("budgets file %s has no profile %q, only %s", path, name, strings.Join(known, ", "))
	}
	p.Name = name

	if err := p.validate(); err != nil {
		return profile{}, fmt.Errorf("profile %s in %s: %w", name, path, err)
	}
	return p, nil
}

func (p profile) validate() error {
	if p.Demo {
		return p.validateDemo()
	}
	if p.Rate <= 0 {
		return fmt.Errorf("rate is %d, want a positive number of requests per second", p.Rate)
	}
	for _, rate := range []struct {
		name  string
		value int
	}{
		{"bet_rate", p.BetRate},
		{"read_rate", p.ReadRate},
		{"feed_rate", p.FeedRate},
		{"player_rate", p.PlayerRate},
	} {
		if rate.value < 0 || rate.value > maxBetRate {
			return fmt.Errorf("%s is %d, want a number per second from 0 to %d", rate.name, rate.value, maxBetRate)
		}
	}
	// The bets need the line and the players to be placed against: a run
	// with one of them and not the other has nothing sensible to measure.
	placesBets := p.BetRate > 0
	for _, rate := range []int{p.ReadRate, p.FeedRate, p.PlayerRate} {
		if (rate > 0) != placesBets {
			return errors.New("bet_rate, read_rate, feed_rate and player_rate are all set or all zero")
		}
	}
	if p.Duration <= 0 {
		return fmt.Errorf("duration is %s, want a positive one", time.Duration(p.Duration))
	}

	isSiteBudget := make(map[string]bool)
	for _, budget := range p.Budgets.ofSite() {
		isSiteBudget[budget.name] = true
	}
	set := 0
	for _, budget := range p.Budgets.named() {
		switch {
		case budget.value == nil:
			switch {
			case p.Name == soakProfile:
				return fmt.Errorf("budget %s is not set: a soak checks every budget", budget.name)
			case p.Name == soakCIProfile && !isSiteBudget[budget.name]:
				return fmt.Errorf("budget %s is not set: soak-ci checks every budget but the site's", budget.name)
			}
		// SITE=off would drop it without a word, and soak-ci always runs
		// with SITE=off.
		case p.Name == soakCIProfile && isSiteBudget[budget.name]:
			return fmt.Errorf("budget %s is set: soak-ci runs without the site", budget.name)
		case *budget.value < 0:
			return fmt.Errorf("budget %s is %v, want zero or more", budget.name, *budget.value)
		default:
			set++
		}
	}
	if set == 0 {
		return errors.New("no budget is set: the run would check nothing")
	}
	for _, share := range []namedBudget{
		{"rate_share", p.Budgets.RateShare},
		{"bet_rate_share", p.Budgets.BetRateShare},
		{"pool_in_use_share", p.Budgets.PoolInUseShare},
		{"feed_rate_share", p.Budgets.FeedRateShare},
		{"site_5xx_share", p.Budgets.SiteServerErrorShare},
	} {
		if share.value != nil && *share.value > 1 {
			return fmt.Errorf("budget %s is %v, want a share between 0 and 1", share.name, *share.value)
		}
	}
	// A budget with nothing to measure would hold whatever the bets do.
	if !placesBets {
		for _, budget := range p.Budgets.ofBets() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: the run would have no bet to judge", budget.name)
			}
		}
	}
	if !placesBets {
		for _, budget := range p.Budgets.ofRealtime() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: realtime-service runs with the bets", budget.name)
			}
		}
		for _, budget := range p.Budgets.ofSettlement() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: settlement-service runs with the bets", budget.name)
			}
		}
		for _, budget := range p.Budgets.ofPlayer() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: player-service and its players run with the bets", budget.name)
			}
		}
	}
	if p.Name == soakCIProfile && p.SiteRate != 0 {
		return fmt.Errorf("site_rate is %d: soak-ci runs without the site", p.SiteRate)
	}
	if (p.SiteRate > 0 || p.EndToEnd) && !placesBets {
		return errors.New("site_rate or e2e is set and bet_rate is not: the site runs with BFF, which runs with the bets")
	}
	if p.SiteRate < 0 || p.SiteRate > maxBetRate {
		return fmt.Errorf("site_rate is %d, want a number per second from 0 to %d", p.SiteRate, maxBetRate)
	}
	for _, budget := range p.Budgets.ofSite() {
		if budget.value != nil && !placesBets {
			return fmt.Errorf("budget %s is set and bet_rate is not: the site runs with the bets", budget.name)
		}
	}
	for _, budget := range p.Budgets.ofSitePages() {
		if budget.value != nil && p.SiteRate == 0 {
			return fmt.Errorf("budget %s is set and site_rate is not: no page of the site would be asked", budget.name)
		}
	}
	if p.ResultCorrectionShare < 0 || p.ResultCorrectionShare > 1 {
		return fmt.Errorf("result_correction_share is %v, want a share between 0 and 1", p.ResultCorrectionShare)
	}
	if p.ResultCorrectionShare > 0 && !placesBets {
		return errors.New("result_correction_share is set and bet_rate is not: a correction settles bets again, and there would be none")
	}
	// The same for the chain: without the feed neither feed-simulator nor
	// line-service runs, and nothing of them is measured.
	if p.FeedRate == 0 {
		for _, budget := range p.Budgets.ofChain() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and feed_rate is not: the run would have no feed to judge", budget.name)
			}
		}
	}

	// The rule is about the budget, not the name of the profile. A soak sets
	// every budget, so a short soak is refused here too.
	if p.Budgets.MemorySlopeMiBPerMin != nil && time.Duration(p.Duration) < minGrowthRun {
		return fmt.Errorf("a run of %s with the budget memory_slope_mib_per_min is refused: memory growth is not judged on a run shorter than %s",
			time.Duration(p.Duration), minGrowthRun)
	}
	return nil
}

// The pace of a demo's feed: odds that visibly move without a flood, and a
// match live long enough to bet on it and see it settled.
const (
	demoFeedRateMax = 20
	demoLiveMin     = 5 * time.Minute
	demoLiveMax     = 15 * time.Minute
)

// watchesTheLine tells whether a run reads the topics of the feed and the
// line to judge them. The watch keeps every message until the run ends, so
// a demo, which judges nothing and runs until it is stopped, has none.
func (p profile) watchesTheLine() bool {
	return !p.Demo
}

// demoLive is how long a match of a demo is live. feed-simulator kicks a
// match off a quarter into its lifetime and plays it to the end
// (internal/feedsim/scenario, story.go).
func demoLive(p profile) time.Duration {
	return eventLifetime(p) * 3 / 4
}

// validateDemo holds a demo to a pace a person can follow and keeps out
// what only a measured run has: a load, a length, budgets.
func (p profile) validateDemo() error {
	switch {
	case p.Rate != 0 || p.BetRate != 0 || p.ReadRate != 0 || p.PlayerRate != 0 || p.SiteRate != 0 || p.EndToEnd:
		return errors.New("a demo loads nothing: rate, bet_rate, read_rate, player_rate, site_rate and e2e stay unset")
	case p.Duration != 0:
		return errors.New("a demo runs until it is interrupted: duration stays unset")
	case p.FeedRate < 1 || p.FeedRate > demoFeedRateMax:
		return fmt.Errorf("feed_rate is %d, want 1 to %d updates a second, a pace a person can follow", p.FeedRate, demoFeedRateMax)
	case demoLive(p) < demoLiveMin || demoLive(p) > demoLiveMax:
		return fmt.Errorf("event_lifetime is %s: a match would be live %s, want %s to %s", eventLifetime(p), demoLive(p), demoLiveMin, demoLiveMax)
	}
	for _, budget := range p.Budgets.named() {
		if budget.value != nil {
			return fmt.Errorf("budget %s is set: a demo judges nothing", budget.name)
		}
	}
	return nil
}
