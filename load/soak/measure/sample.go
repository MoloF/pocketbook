package measure

import (
	"encoding/json"
	"time"
)

// Sample is the state of the service at one moment of the run, as its
// /metrics reports it.
type Sample struct {
	// At is the time since the load started.
	At       time.Duration
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	// RuntimeReserveBytes is the reserve of its Go runtime: the free heap it
	// keeps and the stacks of its goroutines (runtimeReserve).
	RuntimeReserveBytes float64
	Goroutines          float64
	// Violations is what the metric ledger_invariant_violations showed.
	Violations float64
	// ReconcileAge is how long before the sample the service last checked
	// its ledger with success. While it has not done so once, the age is
	// counted from the start of the service.
	ReconcileAge time.Duration
	// Pools are the pools of connections of the service, by name.
	Pools map[string]PoolUse
	// WatchdogStalls is what the counter watchdog_stalls_total of the
	// service showed, all its loops together.
	WatchdogStalls float64
	// The relay, the consumer and the copy of the line of the service.
	OutboxPending  float64
	OutboxAge      time.Duration
	ConsumerLag    float64
	ProjectionLag  time.Duration
	LineSelections float64
	// SettlementLag is the lag of the consumer of settlement.events, the
	// group wallet-settlement: the settlement judges it, not ConsumerLag.
	SettlementLag float64
	// DeadLetters is what dlq_messages_total of the service showed, by its
	// consumer group.
	DeadLetters map[string]float64
}

// MarshalJSON writes the sample as the report holds it: memory in MiB and
// times in seconds.
func (s Sample) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		AtSeconds            float64            `json:"at_seconds"`
		RSSMiB               float64            `json:"rss_mib"`
		FootprintMiB         float64            `json:"footprint_mib,omitempty"`
		HeapInuseMiB         float64            `json:"heap_inuse_mib"`
		RuntimeReserveMiB    float64            `json:"runtime_reserve_mib"`
		Goroutines           float64            `json:"goroutines"`
		InvariantViolations  float64            `json:"ledger_invariant_violations"`
		ReconcileAgeSeconds  float64            `json:"reconcile_age_seconds"`
		Pools                map[string]PoolUse `json:"pools"`
		WatchdogStalls       float64            `json:"watchdog_stalls"`
		OutboxPending        float64            `json:"outbox_pending_rows"`
		OutboxAgeSeconds     float64            `json:"outbox_oldest_age_seconds"`
		ConsumerLag          float64            `json:"consumer_lag"`
		SettlementLag        float64            `json:"settlement_consumer_lag"`
		ProjectionLagSeconds float64            `json:"projection_lag_seconds"`
		LineSelections       float64            `json:"line_selections"`
	}{
		AtSeconds:            Round(s.At.Seconds()),
		RSSMiB:               Round(s.RSSBytes / MiB),
		FootprintMiB:         Round(s.FootprintBytes / MiB),
		HeapInuseMiB:         Round(s.HeapInuseBytes / MiB),
		RuntimeReserveMiB:    Round(s.RuntimeReserveBytes / MiB),
		Goroutines:           s.Goroutines,
		InvariantViolations:  s.Violations,
		ReconcileAgeSeconds:  Round(s.ReconcileAge.Seconds()),
		Pools:                s.Pools,
		WatchdogStalls:       s.WatchdogStalls,
		OutboxPending:        s.OutboxPending,
		OutboxAgeSeconds:     Round(s.OutboxAge.Seconds()),
		ConsumerLag:          s.ConsumerLag,
		SettlementLag:        s.SettlementLag,
		ProjectionLagSeconds: Round(s.ProjectionLag.Seconds()),
		LineSelections:       s.LineSelections,
	})
}

// ChainSample is the state of line-service, feed-simulator and the stand's
// Redis at one moment of the run. Chain samples are taken together with the
// service's; a run without a feed takes none.
type ChainSample struct {
	// At is the time since the load started.
	At   time.Duration
	Line LineScraped
	// CatalogAge is how long before the sample the catalog in Redis was last
	// synced. While it has not been synced once, the age is counted from the
	// start of line-service.
	CatalogAge time.Duration
	Feed       FeedScraped
	// RedisUsedMemoryBytes is the shared stand Redis's used_memory from
	// INFO memory: every stand service together.
	RedisUsedMemoryBytes float64
	// BFF is nil before BFF runs, and in a run without bets.
	BFF *BFFScraped
	// Realtime is nil before realtime-service runs, and in a run without
	// bets.
	Realtime *RealtimeScraped
	// Settlement is nil before settlement-service runs, and in a run
	// without bets.
	Settlement *SettlementScraped
	// Player is nil before player-service runs, and in a run without bets.
	Player *PlayerScraped
	// Site is nil before the site runs, and in a run without bets.
	Site *SiteScraped
	// Keycloak is its container's latest reading; nil before the first,
	// after a failed one, and in a run without bets.
	Keycloak *keycloakReading
}

// chainSampleJSON is the sample of the chain as the report holds it: memory
// in MiB, times in seconds, and nothing of a process that did not run. Its
// field order is the order of the report.
type chainSampleJSON struct {
	AtSeconds float64 `json:"at_seconds"`
	// line-service.
	LineRSSMiB         float64 `json:"line_rss_mib"`
	LineFootprintMiB   float64 `json:"line_footprint_mib,omitempty"`
	LineHeapInuseMiB   float64 `json:"line_heap_inuse_mib"`
	LineReserveMiB     float64 `json:"line_runtime_reserve_mib"`
	LineGoroutines     float64 `json:"line_goroutines"`
	LineSelections     float64 `json:"line_selections"`
	LineWatchdogStalls float64 `json:"line_watchdog_stalls"`
	LineConsumerLag    float64 `json:"line_consumer_lag"`
	CatalogAgeSeconds  float64 `json:"catalog_age_seconds"`
	// feed-simulator.
	FeedRSSMiB         float64 `json:"feed_rss_mib"`
	FeedFootprintMiB   float64 `json:"feed_footprint_mib,omitempty"`
	FeedHeapInuseMiB   float64 `json:"feed_heap_inuse_mib"`
	FeedReserveMiB     float64 `json:"feed_runtime_reserve_mib"`
	FeedGoroutines     float64 `json:"feed_goroutines"`
	FeedWatchdogStalls float64 `json:"feed_watchdog_stalls"`
	// The shared Redis of the stand.
	RedisUsedMemoryMiB float64 `json:"redis_used_memory_mib"`
	// BFF, once it runs.
	BFFFootprintMiB *float64 `json:"bff_footprint_mib,omitempty"`
	BFFHeapInuseMiB *float64 `json:"bff_heap_inuse_mib,omitempty"`
	BFFReserveMiB   *float64 `json:"bff_runtime_reserve_mib,omitempty"`
	BFFRSSMiB       *float64 `json:"bff_rss_mib,omitempty"`
	BFFGoroutines   *float64 `json:"bff_goroutines,omitempty"`
	// BFFRequestsInFlight are the requests BFF was serving at the sample,
	// which the slope of its goroutines leaves out.
	BFFRequestsInFlight *float64 `json:"bff_requests_in_flight,omitempty"`
	BFFWatchdogStalls   *float64 `json:"bff_watchdog_stalls,omitempty"`
	BFFRedisInUse       *float64 `json:"bff_redis_in_use,omitempty"`
	// The requests the limit let through uncounted, since BFF started.
	BFFRateLimitFailures *float64 `json:"bff_rate_limit_failures,omitempty"`
	BFFRedisPoolTimeouts *float64 `json:"bff_redis_pool_timeouts,omitempty"`
	// The time requests waited for a Redis connection, since BFF started.
	BFFRedisPoolWaitSeconds *float64 `json:"bff_redis_pool_wait_seconds,omitempty"`
	// realtime-service, once it runs.
	RealtimeFootprintMiB    *float64 `json:"realtime_footprint_mib,omitempty"`
	RealtimeHeapInuseMiB    *float64 `json:"realtime_heap_inuse_mib,omitempty"`
	RealtimeReserveMiB      *float64 `json:"realtime_runtime_reserve_mib,omitempty"`
	RealtimeRSSMiB          *float64 `json:"realtime_rss_mib,omitempty"`
	RealtimeGoroutines      *float64 `json:"realtime_goroutines,omitempty"`
	RealtimeConnections     *float64 `json:"realtime_connections,omitempty"`
	RealtimeLineSelections  *float64 `json:"realtime_line_selections,omitempty"`
	RealtimeProjectionLag   *float64 `json:"realtime_projection_lag_seconds,omitempty"`
	RealtimeMessagesSkipped *float64 `json:"realtime_messages_skipped,omitempty"`
	RealtimeWatchdogStalls  *float64 `json:"realtime_watchdog_stalls,omitempty"`
	// settlement-service, once it runs.
	SettlementFootprintMiB   *float64           `json:"settlement_footprint_mib,omitempty"`
	SettlementHeapInuseMiB   *float64           `json:"settlement_heap_inuse_mib,omitempty"`
	SettlementReserveMiB     *float64           `json:"settlement_runtime_reserve_mib,omitempty"`
	SettlementRSSMiB         *float64           `json:"settlement_rss_mib,omitempty"`
	SettlementGoroutines     *float64           `json:"settlement_goroutines,omitempty"`
	SettlementOutboxAge      *float64           `json:"settlement_outbox_oldest_age_seconds,omitempty"`
	SettlementPoolInUse      *float64           `json:"settlement_pool_in_use,omitempty"`
	SettlementWatchdogStalls *float64           `json:"settlement_watchdog_stalls,omitempty"`
	SettlementConsumerLag    map[string]float64 `json:"settlement_consumer_lag,omitempty"`
	// player-service, once it runs.
	PlayerRSSMiB          *float64 `json:"player_rss_mib,omitempty"`
	PlayerFootprintMiB    *float64 `json:"player_footprint_mib,omitempty"`
	PlayerHeapInuseMiB    *float64 `json:"player_heap_inuse_mib,omitempty"`
	PlayerHeapAllocMiB    *float64 `json:"player_heap_alloc_mib,omitempty"`
	PlayerReserveMiB      *float64 `json:"player_runtime_reserve_mib,omitempty"`
	PlayerGoroutines      *float64 `json:"player_goroutines,omitempty"`
	PlayerOutboxAge       *float64 `json:"player_outbox_oldest_age_seconds,omitempty"`
	PlayerPoolInUse       *float64 `json:"player_pool_in_use,omitempty"`
	PlayerPoolWaitSeconds *float64 `json:"player_pool_acquire_wait_seconds,omitempty"`
	PlayerWatchdogStalls  *float64 `json:"player_watchdog_stalls,omitempty"`
	// The site and web-proxy, once the site runs.
	Site *SiteScraped `json:"site,omitempty"`
	// The container of Keycloak, once it is read.
	Keycloak *keycloakReading `json:"keycloak,omitempty"`
}

// MarshalJSON writes the sample of the chain as the report holds it.
func (s ChainSample) MarshalJSON() ([]byte, error) {
	out := chainSampleJSON{
		AtSeconds:          Round(s.At.Seconds()),
		LineRSSMiB:         Round(s.Line.RSSBytes / MiB),
		LineFootprintMiB:   Round(s.Line.FootprintBytes / MiB),
		LineHeapInuseMiB:   Round(s.Line.HeapInuseBytes / MiB),
		LineReserveMiB:     Round(s.Line.RuntimeReserveBytes / MiB),
		LineGoroutines:     s.Line.Goroutines,
		LineSelections:     s.Line.Selections,
		LineWatchdogStalls: s.Line.WatchdogStalls,
		LineConsumerLag:    s.Line.ConsumerLag,
		CatalogAgeSeconds:  Round(s.CatalogAge.Seconds()),
		FeedRSSMiB:         Round(s.Feed.RSSBytes / MiB),
		FeedFootprintMiB:   Round(s.Feed.FootprintBytes / MiB),
		FeedHeapInuseMiB:   Round(s.Feed.HeapInuseBytes / MiB),
		FeedReserveMiB:     Round(s.Feed.RuntimeReserveBytes / MiB),
		FeedGoroutines:     s.Feed.Goroutines,
		FeedWatchdogStalls: s.Feed.WatchdogStalls,
		RedisUsedMemoryMiB: Round(s.RedisUsedMemoryBytes / MiB),
		Site:               s.Site,
		Keycloak:           s.Keycloak,
	}
	out.takeBFF(s.BFF)
	out.takeRealtime(s.Realtime)
	out.takeSettlement(s.Settlement)
	out.takePlayer(s.Player)
	return json.Marshal(out)
}

func (j *chainSampleJSON) takeBFF(b *BFFScraped) {
	j.BFFRSSMiB = sampleValue(b, func(b BFFScraped) float64 { return Round(b.RSSBytes / MiB) })
	j.BFFFootprintMiB = measured(sampleValue(b, func(b BFFScraped) float64 { return Round(b.FootprintBytes / MiB) }))
	j.BFFHeapInuseMiB = sampleValue(b, func(b BFFScraped) float64 { return Round(b.HeapInuseBytes / MiB) })
	j.BFFReserveMiB = sampleValue(b, func(b BFFScraped) float64 { return Round(b.RuntimeReserveBytes / MiB) })
	j.BFFGoroutines = sampleValue(b, func(b BFFScraped) float64 { return b.Goroutines })
	j.BFFRequestsInFlight = sampleValue(b, func(b BFFScraped) float64 { return b.RequestsInFlight })
	j.BFFWatchdogStalls = sampleValue(b, func(b BFFScraped) float64 { return b.WatchdogStalls })
	j.BFFRedisInUse = sampleValue(b, func(b BFFScraped) float64 { return b.RedisInUse })
	j.BFFRateLimitFailures = sampleValue(b, func(b BFFScraped) float64 { return b.RateLimitFailures })
	j.BFFRedisPoolTimeouts = sampleValue(b, func(b BFFScraped) float64 { return b.PoolTimeouts })
	j.BFFRedisPoolWaitSeconds = sampleValue(b, func(b BFFScraped) float64 { return Round(b.RedisWaitSeconds) })
}

func (j *chainSampleJSON) takeRealtime(r *RealtimeScraped) {
	j.RealtimeRSSMiB = sampleValue(r, func(r RealtimeScraped) float64 { return Round(r.RSSBytes / MiB) })
	j.RealtimeFootprintMiB = measured(sampleValue(r, func(r RealtimeScraped) float64 { return Round(r.FootprintBytes / MiB) }))
	j.RealtimeHeapInuseMiB = sampleValue(r, func(r RealtimeScraped) float64 { return Round(r.HeapInuseBytes / MiB) })
	j.RealtimeReserveMiB = sampleValue(r, func(r RealtimeScraped) float64 { return Round(r.RuntimeReserveBytes / MiB) })
	j.RealtimeGoroutines = sampleValue(r, func(r RealtimeScraped) float64 { return r.Goroutines })
	j.RealtimeConnections = sampleValue(r, func(r RealtimeScraped) float64 { return r.Connections })
	j.RealtimeLineSelections = sampleValue(r, func(r RealtimeScraped) float64 { return r.LineSelections })
	j.RealtimeProjectionLag = sampleValue(r, func(r RealtimeScraped) float64 { return Round(r.ProjectionLag) })
	j.RealtimeMessagesSkipped = sampleValue(r, func(r RealtimeScraped) float64 { return r.Skipped })
	j.RealtimeWatchdogStalls = sampleValue(r, func(r RealtimeScraped) float64 { return r.WatchdogStalls })
}

func (j *chainSampleJSON) takeSettlement(st *SettlementScraped) {
	j.SettlementRSSMiB = sampleValue(st, func(st SettlementScraped) float64 { return Round(st.RSSBytes / MiB) })
	j.SettlementFootprintMiB = measured(sampleValue(st, func(st SettlementScraped) float64 { return Round(st.FootprintBytes / MiB) }))
	j.SettlementHeapInuseMiB = sampleValue(st, func(st SettlementScraped) float64 { return Round(st.HeapInuseBytes / MiB) })
	j.SettlementReserveMiB = sampleValue(st, func(st SettlementScraped) float64 { return Round(st.RuntimeReserveBytes / MiB) })
	j.SettlementGoroutines = sampleValue(st, func(st SettlementScraped) float64 { return st.Goroutines })
	j.SettlementOutboxAge = sampleValue(st, func(st SettlementScraped) float64 { return Round(st.OutboxAge) })
	j.SettlementPoolInUse = sampleValue(st, func(st SettlementScraped) float64 { return st.PoolAcquired })
	j.SettlementWatchdogStalls = sampleValue(st, func(st SettlementScraped) float64 { return st.WatchdogStalls })
	if st != nil {
		j.SettlementConsumerLag = st.ConsumerLag
	}
}

func (j *chainSampleJSON) takePlayer(p *PlayerScraped) {
	j.PlayerRSSMiB = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.RSSBytes / MiB) })
	j.PlayerFootprintMiB = measured(sampleValue(p, func(p PlayerScraped) float64 { return Round(p.FootprintBytes / MiB) }))
	j.PlayerHeapInuseMiB = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.HeapInuseBytes / MiB) })
	j.PlayerHeapAllocMiB = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.HeapAllocBytes / MiB) })
	j.PlayerReserveMiB = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.RuntimeReserveBytes / MiB) })
	j.PlayerGoroutines = sampleValue(p, func(p PlayerScraped) float64 { return p.Goroutines })
	j.PlayerOutboxAge = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.OutboxAge) })
	j.PlayerPoolInUse = sampleValue(p, func(p PlayerScraped) float64 { return p.PoolAcquired })
	j.PlayerPoolWaitSeconds = sampleValue(p, func(p PlayerScraped) float64 { return Round(p.PoolWaitSeconds) })
	j.PlayerWatchdogStalls = sampleValue(p, func(p PlayerScraped) float64 { return p.WatchdogStalls })
}

// sampleValue is one number of a process's sample, nil when the process did not
// run.
func sampleValue[T any](sample *T, read func(T) float64) *float64 {
	if sample == nil {
		return nil
	}
	v := read(*sample)
	return &v
}
