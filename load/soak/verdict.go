package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

const bytesInMiB = 1024 * 1024

// The processes of a run, as the report and the checks per process name
// them.
const (
	walletProcess = "wallet-service"
	lineProcess   = "line-service"
	feedProcess   = "feed-simulator"
)

// k6Summary is the result load/healthz.js writes when the load ends.
type k6Summary struct {
	// Requests is the number of requests that ended, with a reply or not.
	Requests int `json:"requests"`
	// Errors is the number of requests that got anything but 200, hangs
	// included.
	Errors int `json:"errors"`
	// Hangs is the number of requests that got no reply within hangAfter.
	Hangs int `json:"hangs"`
	// Dropped is the number of requests k6 did not start because all its
	// virtual users were still waiting for replies.
	Dropped   int     `json:"dropped"`
	LatencyMs latency `json:"latency_ms"`
	// SigninRetries and RefreshRetries are k6 users' repeats of POST /signin
	// and POST /token/refresh after a 503.
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
}

type latency struct {
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Worst float64 `json:"worst"`
}

// sample is the state of the service at one moment of the run, as its
// /metrics reports it.
type sample struct {
	// At is the time since the load started.
	At       time.Duration
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	// Violations is what the metric ledger_invariant_violations showed.
	Violations float64
	// ReconcileAge is how long before the sample the service last checked
	// its ledger with success. While it has not done so once, the age is
	// counted from the start of the service.
	ReconcileAge time.Duration
	// Pools are the pools of connections of the service, by name.
	Pools map[string]poolUse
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

// chainSample is the state of line-service, of feed-simulator and of the
// Redis of the stand at one moment of the run. The samples of the chain are
// taken together with those of the service; a run without a feed takes none.
type chainSample struct {
	// At is the time since the load started.
	At   time.Duration
	Line lineScraped
	// CatalogAge is how long before the sample the catalog in Redis was last
	// synced. While it has not been synced once, the age is counted from the
	// start of line-service.
	CatalogAge time.Duration
	Feed       feedScraped
	// RedisUsedMemoryBytes is used_memory of INFO memory of the shared Redis
	// of the stand: every service of the stand together.
	RedisUsedMemoryBytes float64
	// BFF is nil before BFF runs, and in a run without bets.
	BFF *bffScraped
	// Realtime is nil before realtime-service runs, and in a run without
	// bets.
	Realtime *realtimeScraped
	// Settlement is nil before settlement-service runs, and in a run
	// without bets.
	Settlement *settlementScraped
	// Player is nil before player-service runs, and in a run without bets.
	Player *playerScraped
	// Site is nil before the site runs, and in a run without bets.
	Site *siteScraped
	// Keycloak is its container's latest reading; nil before the first,
	// after a failed one, and in a run without bets.
	Keycloak *keycloakReading
}

// outcome is what a run measured, in the units of the budgets.
type outcome struct {
	Requests int `json:"requests"`
	Errors   int `json:"errors"`
	Hangs    int `json:"hangs"`
	Dropped  int `json:"dropped"`
	// RatePerSecond is the number of requests that ended per second of the
	// run, RateShare the same as a share of the target rate.
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	LatencyMs     latency `json:"latency_ms"`
	// SigninRetries and RefreshRetries are k6 users' repeats; k6 signs in
	// and renews only in a run with bets.
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
	// The memory of the service, and its goroutines: the slopes are taken
	// over the last two thirds of the run, the peaks over all of it.
	memoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	// The next ones are the worst of all the samples.
	InvariantViolations float64 `json:"ledger_invariant_violations"`
	ReconcileAgeWorstS  float64 `json:"reconcile_age_worst_s"`
	// PoolInUsePeakShare is, for every pool of the service, the largest
	// share of it in use.
	PoolInUsePeakShare map[string]float64 `json:"pool_in_use_peak_share"`
	// PoolAcquireWaits and PoolAcquireWaitS are, for every pool of the
	// service, the acquires that waited for a connection over the run and
	// how long they waited in all, in seconds: the last sample less the
	// first.
	PoolAcquireWaits map[string]float64 `json:"pool_acquire_waits"`
	PoolAcquireWaitS map[string]float64 `json:"pool_acquire_wait_s"`
	// ServiceWatchdogStalls is the count the watchdog of the service has
	// reached: the pieces of work of its loops that outlived their deadline.
	ServiceWatchdogStalls float64 `json:"service_watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	OutboxPendingPeak     float64 `json:"outbox_pending_peak"`
	ConsumerLagWorst      float64 `json:"consumer_lag_worst"`
	ProjectionLagWorstS   float64 `json:"projection_lag_worst_s"`
	// LineSelectionsPeak is the most selections the copy of the line of the
	// service held in a sample.
	LineSelectionsPeak float64 `json:"line_selections_peak"`
	// DeadLetters is, for every consumer group the run judges, the messages
	// it sent to a dead-letter topic: the last count a sample saw.
	DeadLetters map[string]float64 `json:"dead_letters"`
	// Bets is nil when the profile places no bets.
	Bets *betsOutcome `json:"bets"`
	// Chain is nil when the profile has no feed.
	Chain *chainOutcome `json:"chain"`
	// PgBouncer has the pools of PgBouncer the samples saw; none when the
	// profile does not judge the waits there.
	PgBouncer []poolOutcome `json:"pgbouncer"`
	// BFF is nil when the profile places no bets, and BFF does not run.
	BFF *bffOutcome `json:"bff"`
	// Site is the server of the site and web-proxy; nil in a run without
	// bets, which starts no site.
	Site *siteOutcome `json:"site,omitempty"`
	// Realtime is nil when the profile places no bets, and realtime-service
	// does not run.
	Realtime *realtimeOutcome `json:"realtime"`
	// Settlement is nil when the profile places no bets, and
	// settlement-service does not run.
	Settlement *settlementOutcome `json:"settlement"`
	// Player is nil when the profile places no bets, and player-service
	// does not run; Canary as well, or when the run did not reach it.
	Player *playerOutcome `json:"player"`
	Canary *canaryOutcome `json:"canary"`
	// Keycloak is nil when the profile places no bets: no player signs in.
	Keycloak *keycloakOutcome `json:"keycloak,omitempty"`
}

// settlementOutcome is what settlement-service and the settlement of the
// bets came to: its process, its outbox, its pool and the lags of the three
// groups of the settlement from the samples, the rest from the check of the
// bets at the end of the run.
type settlementOutcome struct {
	settlementMeasured
	memoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	WatchdogStalls        float64 `json:"watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	PoolPeakShare         float64 `json:"pool_peak_share"`
	// ConsumerLagWorst is, for every consumer group of the settlement, the
	// most messages it was behind in a sample, all its partitions together.
	ConsumerLagWorst map[string]float64 `json:"consumer_lag_worst"`
	// DeadLetters is, for the two groups of settlement-service, the messages
	// they sent to a dead-letter topic: the last count a sample saw. The
	// outcome judges them with the other groups.
	DeadLetters map[string]float64 `json:"-"`
}

// fromSamples fills in what the samples of the chain say of
// settlement-service, the ones taken while it ran, and what those of
// wallet-service say of its consumer of settlement.events.
func (o *settlementOutcome) fromSamples(samples []chainSample, ofService []sample, run time.Duration) error {
	o.ConsumerLagWorst = map[string]float64{settlementResultsGroup: 0, settlementBetsGroup: 0, walletSettlementGroup: 0}
	o.DeadLetters = map[string]float64{settlementResultsGroup: 0, settlementBetsGroup: 0}
	var memory memoryTrack
	var goroutines []point
	for _, s := range samples {
		st := s.Settlement
		if st == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: st.RSSBytes, footprint: st.FootprintBytes, heap: st.HeapInuseBytes})
		goroutines = append(goroutines, point{at: s.At, value: st.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, st.Goroutines)
		o.WatchdogStalls = max(o.WatchdogStalls, st.WatchdogStalls)
		o.OutboxAgeWorstS = max(o.OutboxAgeWorstS, st.OutboxAge)
		if st.PoolMax > 0 {
			o.PoolPeakShare = max(o.PoolPeakShare, st.PoolAcquired/st.PoolMax)
		}
		for _, group := range []string{settlementResultsGroup, settlementBetsGroup} {
			o.ConsumerLagWorst[group] = max(o.ConsumerLagWorst[group], st.ConsumerLag[group])
			o.DeadLetters[group] = max(o.DeadLetters[group], st.DeadLetters[group])
		}
	}
	for _, s := range ofService {
		o.ConsumerLagWorst[walletSettlementGroup] = max(o.ConsumerLagWorst[walletSettlementGroup], s.SettlementLag)
	}
	var ok bool
	if o.memoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of settlement-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("settlement-service: %w", err)
	}
	return nil
}

// realtimeOutcome is what realtime-service and its clients came to: its
// process and its copy of the line from the samples of the chain, the rest
// from the clients, the probes and the end of the run.
type realtimeOutcome struct {
	memoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	// The goroutines before the first client and once the last one had
	// gone, and how many more there were then.
	GoroutinesBaseline  float64 `json:"goroutines_baseline"`
	GoroutinesEnd       float64 `json:"goroutines_end"`
	GoroutinesEndExcess float64 `json:"goroutines_end_excess"`
	ConnectionsPeak     float64 `json:"connections_peak"`
	ConnectionsEnd      float64 `json:"connections_end"`
	ProjectionLagWorstS float64 `json:"projection_lag_worst_s"`
	LineSelectionsPeak  float64 `json:"line_selections_peak"`
	MessagesSkipped     float64 `json:"messages_skipped"`
	WatchdogStalls      float64 `json:"watchdog_stalls"`
	// Deltas counts the selections the deltas carried to the clients, and
	// DeltasUnmatched those with no state of line.odds the harness read.
	Deltas          int     `json:"deltas"`
	DeltasUnmatched int     `json:"deltas_unmatched"`
	DeltaLatencyMs  latency `json:"delta_latency_ms"`
	// The events of the accepted bets: those a player had to get, those it
	// did not, and those it was excused for, having had no connection then.
	BetEvents      int     `json:"bet_events"`
	EventsExpected int     `json:"events_expected"`
	EventsMissed   int     `json:"events_missed"`
	EventsExcused  int     `json:"events_excused"`
	EventLatencyMs latency `json:"event_latency_ms"`
	// SeqViolations and UnexpectedCloses are counted by the clients, each
	// with the first one.
	SeqViolations        int    `json:"seq_violations"`
	FirstSeqViolation    string `json:"first_seq_violation,omitempty"`
	UnexpectedCloses     int    `json:"unexpected_closes"`
	FirstUnexpectedClose string `json:"first_unexpected_close,omitempty"`
	// GuestPersonalEvents is how many personal events the guests got.
	GuestPersonalEvents int `json:"guest_personal_events"`
	// The probes that got their close: 1013 and 1008.
	SlowClientsClosed     int `json:"slow_clients_closed"`
	UnknownCommandsClosed int `json:"unknown_commands_closed"`
	// ShutdownS is how long the service took to stop with clients
	// connected, from SIGTERM to its exit.
	ShutdownS float64 `json:"shutdown_s"`
}

// measured is what the clients of realtime-service came to, against the
// states of line.odds the harness read and the bets accepted. The process of
// the service is measured from the samples, by measure.
func (rt *realtimeRun) measured(lineRecords []lineRecord, answered map[string]time.Time, accepted map[string]acceptedBet) *realtimeOutcome {
	written := map[deltaKey]time.Time{}
	for _, r := range lineRecords {
		if !r.Tombstone {
			written[deltaKey{selection: r.Selection, version: r.Version}] = r.At
		}
	}
	t := rt.tally
	expected, missed, excused := t.missedEvents(accepted, rt.players)
	t.mu.Lock()
	defer t.mu.Unlock()
	o := &realtimeOutcome{
		GoroutinesBaseline:    rt.baseline,
		GoroutinesEnd:         rt.goroutinesEnd,
		GoroutinesEndExcess:   max(rt.goroutinesEnd-rt.baseline, 0),
		ConnectionsEnd:        rt.connectionsEnd,
		Deltas:                len(t.deltas),
		BetEvents:             len(t.events),
		EventsExpected:        expected,
		EventsMissed:          missed,
		EventsExcused:         excused,
		SeqViolations:         t.violations,
		FirstSeqViolation:     t.firstViolation,
		UnexpectedCloses:      t.unexpected,
		GuestPersonalEvents:   t.guestEvents,
		FirstUnexpectedClose:  t.firstUnexpected,
		SlowClientsClosed:     t.slowClients,
		UnknownCommandsClosed: t.badCommands,
		ShutdownS:             rt.shutdown.Seconds(),
	}
	var deltas []time.Duration
	for _, d := range t.deltas {
		at, found := written[deltaKey{selection: d.selection, version: d.version}]
		if !found {
			o.DeltasUnmatched++
			continue
		}
		deltas = append(deltas, max(d.at.Sub(at), 0))
	}
	o.DeltaLatencyMs = percentiles(deltas)
	var events []time.Duration
	for id, at := range t.events {
		if answer, found := answered[id]; found {
			events = append(events, max(at.Sub(answer), 0))
		}
	}
	o.EventLatencyMs = percentiles(events)
	return o
}

// deltaKey is a state of a selection: what a delta carries, and what the
// harness read from line.odds.
type deltaKey struct {
	selection string
	version   int64
}

// probeNotes are what the probes of realtime-service gave in a run that does
// not judge them: the failures they would have added, or that they all got
// their closes.
func probeNotes(withProbes, without []string) []string {
	if len(withProbes) == len(without) {
		return []string{"realtime-service: the probes got their closes, a slow client 1013 and an unknown command 1008"}
	}
	return withProbes[len(without):]
}

// realtimeFailures are the reasons realtime-service fails the run beyond
// its budgets: a probe that never got its close or got another one, the end
// of the run, and its stop.
//
// probes also fails the run for a probe of the scenario — a slow client, an
// unknown command — that never got its close; a run of the end-to-end tests
// is too light and short for them, and judges the money only.
func (rt *realtimeRun) realtimeFailures(probes bool) []string {
	failures := append([]string{}, rt.failures...)
	if !probes {
		return failures
	}
	t := rt.tally
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.slowClients == 0 {
		failures = append(failures, "realtime-service: no slow client was closed with 1013: the probe never got its close")
	}
	if t.badCommands == 0 {
		failures = append(failures, "realtime-service: no unknown command was closed with 1008: the probe never got its close")
	}
	if t.probeProblems > 0 {
		failures = append(failures, fmt.Sprintf("realtime-service: %d probes did not get their close, the first: %s", t.probeProblems, t.firstProbeReport))
	}
	return failures
}

// fromSamples fills in what the samples of the chain say of
// realtime-service: the ones taken while it ran.
func (o *realtimeOutcome) fromSamples(samples []chainSample, run time.Duration) error {
	var memory memoryTrack
	var goroutines []point
	for _, s := range samples {
		r := s.Realtime
		if r == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: r.RSSBytes, footprint: r.FootprintBytes, heap: r.HeapInuseBytes})
		goroutines = append(goroutines, point{at: s.At, value: r.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, r.Goroutines)
		o.ConnectionsPeak = max(o.ConnectionsPeak, r.Connections)
		o.ProjectionLagWorstS = max(o.ProjectionLagWorstS, r.ProjectionLag)
		o.LineSelectionsPeak = max(o.LineSelectionsPeak, r.LineSelections)
		o.MessagesSkipped = max(o.MessagesSkipped, r.Skipped)
		o.WatchdogStalls = max(o.WatchdogStalls, r.WatchdogStalls)
	}
	var ok bool
	if o.memoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of realtime-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("realtime-service: %w", err)
	}
	return nil
}

// bffOutcome is what the samples of BFF showed: its process as that of the
// service, the stalls of its watchdog, which watchdog_stalls counts with
// the others, and its Redis pool, judged by its wait.
type bffOutcome struct {
	memoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	// GoroutineMinima are the minima of every 30 s of the goroutines less
	// the requests in flight, which GoroutinesSlopePerMin is the slope of.
	GoroutineMinima    []float64 `json:"goroutine_minima"`
	GoroutinesPeak     float64   `json:"goroutines_peak"`
	WatchdogStalls     float64   `json:"watchdog_stalls"`
	RedisPoolPeakShare float64   `json:"redis_pool_peak_share"`
	// RateLimitFailures and RedisPoolTimeouts are the counters of BFF at
	// their highest: BFF starts with the run, so they count the run. Each
	// is a request the limit let through uncounted.
	RateLimitFailures float64 `json:"rate_limit_failures"`
	RedisPoolTimeouts float64 `json:"redis_pool_timeouts"`
	// RedisPoolWaits and RedisPoolWaitS are the requests that waited for a
	// Redis pool turn over the run and got it, and how long they waited in
	// all, in seconds: the last sample less the first.
	RedisPoolWaits float64 `json:"redis_pool_waits"`
	RedisPoolWaitS float64 `json:"redis_pool_wait_s"`
	// The load's Keycloak calls: how many waited for a connection, the wait
	// at p99 and worst, each a histogram bound, so at most that; and the
	// token-free requests refused at once, BFF_OPEN_MAX_IN_FLIGHT full.
	// Nothing judges them.
	KeycloakWaits       float64 `json:"keycloak_connection_waits"`
	KeycloakWaitP99Ms   float64 `json:"keycloak_connection_wait_p99_ms"`
	KeycloakWaitWorstMs float64 `json:"keycloak_connection_wait_worst_ms"`
	OpenOverloaded      float64 `json:"open_overloaded"`
}

// keycloakWaitBeyondMs is the wait a run reports past the last bound of
// BFF's histogram, 2.5 s, which only a longer BFF_KEYCLOAK_TIMEOUT allows.
const keycloakWaitBeyondMs = 5000

// bffRedisPool is the name BFF's Redis pool is reported under.
const bffRedisPool = "bff redis"

// poolsJudgedByWait are the pools pool_in_use_share skips: a full pool in a
// sample is not starvation. The background's four loops may hold all four
// connections at once, and BFF's Redis pool holds its connections longer on
// a slow CPU. Starvation is a wait, and each of them has a wait budget.
var poolsJudgedByWait = []string{workerPool, bffRedisPool}

// measureBFF fills in what the samples of the chain say of BFF: the ones
// taken while it ran.
func measureBFF(samples []chainSample, run time.Duration) (*bffOutcome, error) {
	var b bffOutcome
	var memory memoryTrack
	var goroutines []point
	var first, last *bffScraped
	for _, s := range samples {
		if s.BFF == nil {
			continue
		}
		if first == nil {
			first = s.BFF
		}
		last = s.BFF
		memory.add(s.At, memoryReading{rss: s.BFF.RSSBytes, footprint: s.BFF.FootprintBytes, heap: s.BFF.HeapInuseBytes})
		// Every request BFF is serving holds goroutines while it is
		// served: they are taken off before the minimum, as the owner
		// decided.
		goroutines = append(goroutines, point{at: s.At, value: s.BFF.Goroutines - s.BFF.RequestsInFlight})
		b.GoroutinesPeak = max(b.GoroutinesPeak, s.BFF.Goroutines)
		b.WatchdogStalls = max(b.WatchdogStalls, s.BFF.WatchdogStalls)
		b.RateLimitFailures = max(b.RateLimitFailures, s.BFF.RateLimitFailures)
		b.RedisPoolTimeouts = max(b.RedisPoolTimeouts, s.BFF.PoolTimeouts)
		if s.BFF.RedisMax > 0 {
			b.RedisPoolPeakShare = max(b.RedisPoolPeakShare, s.BFF.RedisInUse/s.BFF.RedisMax)
		}
	}
	if first != nil {
		b.RedisPoolWaits = last.RedisWaits - first.RedisWaits
		b.RedisPoolWaitS = last.RedisWaitSeconds - first.RedisWaitSeconds
		b.OpenOverloaded = last.OpenOverloaded - first.OpenOverloaded
		b.KeycloakWaitP99Ms, b.KeycloakWaitWorstMs = boundsMs(first.KeycloakWaits, last.KeycloakWaits, keycloakWaitBeyondMs)
		if n := len(last.KeycloakWaits); n > 0 && n == len(first.KeycloakWaits) {
			b.KeycloakWaits = last.KeycloakWaits[n-1].Count - first.KeycloakWaits[n-1].Count
		}
	}
	var ok bool
	if b.memoryOutcome, ok = memory.result(run); !ok {
		return nil, fmt.Errorf("%d samples of the memory of BFF in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if b.GoroutinesSlopePerMin, err = goroutineSlope(goroutines, run); err != nil {
		return nil, fmt.Errorf("BFF: %w", err)
	}
	for _, minimum := range goroutineMinima(goroutines, run) {
		b.GoroutineMinima = append(b.GoroutineMinima, minimum.value)
	}
	return &b, nil
}

// chainOutcome is what the chain of the feed came to: what the harness read
// of the two topics, what the samples of line-service, of feed-simulator and
// of Redis showed, and the catalog at the end.
type chainOutcome struct {
	// Seed is the scenario of feed-simulator: one number names the whole
	// feed of the run, and repeats it.
	Seed uint64 `json:"feed_seed"`
	chainMeasured
	// LineSelectionsPeak is, for line-service and for wallet-service, the
	// most selections its copy of the line held in a sample.
	LineSelectionsPeak map[string]float64 `json:"line_selections_peak"`
	// RestoreS is how long each service took to open, in seconds:
	// line-service to its first 200 on /healthz, wallet-service to SERVING.
	RestoreS map[string]float64 `json:"restore_s"`
	// The worst of all the samples.
	LineConsumerLagWorst   float64 `json:"line_consumer_lag_worst"`
	CatalogAgeWorstS       float64 `json:"catalog_age_worst_s"`
	RedisUsedMemoryPeakMiB float64 `json:"redis_used_memory_peak_mib"`
	// RedisUsedMemoryAtStartMiB is used_memory when the chain started, and
	// RedisUsedMemoryGrowthMiB the peak above it: what the run added to the
	// shared Redis, without the empty server and the names of earlier runs,
	// which live LINE_NAMES_TTL.
	RedisUsedMemoryAtStartMiB float64 `json:"redis_used_memory_at_start_mib"`
	RedisUsedMemoryGrowthMiB  float64 `json:"redis_used_memory_growth_mib"`
	// The memory and the goroutines of the two processes, as those of the
	// service: the slopes over the last two thirds, the peaks over all of
	// the run.
	LineMemory                memoryOutcome `json:"line_memory"`
	LineGoroutinesSlopePerMin float64       `json:"line_goroutines_slope_per_min"`
	LineGoroutinesPeak        float64       `json:"line_goroutines_peak"`
	FeedMemory                memoryOutcome `json:"feed_memory"`
	FeedGoroutinesSlopePerMin float64       `json:"feed_goroutines_slope_per_min"`
	FeedGoroutinesPeak        float64       `json:"feed_goroutines_peak"`
	// The stalls of the watchdogs of the two processes: the budget
	// watchdog_stalls counts them with those of the service.
	LineWatchdogStalls float64 `json:"line_watchdog_stalls"`
	FeedWatchdogStalls float64 `json:"feed_watchdog_stalls"`
	// CatalogMismatches is what the comparison of the catalog in Redis with
	// the line found at the end, CatalogSettling the matches it left out
	// because the harness had just read a message about them.
	CatalogMismatches int      `json:"catalog_mismatches"`
	CatalogSettling   int      `json:"catalog_settling"`
	Mismatches        []string `json:"mismatches,omitempty"`
	// RedisKeysAdded is how many keys more than at the start Redis holds
	// once the line is empty at the end: the names of the history of the
	// run, one a match and one a selection, which live LINE_NAMES_TTL
	// (DEC-100174), and the counters of BFF that still live. LineSelections
	// is how many selections and matches the line published in the run,
	// and LineNamesKeysEnd the keys added beyond one for each of them.
	RedisKeysAdded   float64       `json:"redis_keys_added"`
	LineSelections   lineSelection `json:"line_selections_of_the_run"`
	LineNamesKeysEnd float64       `json:"line_names_keys_end"`
	// LineNamesMissing counts the selections and the matches of the run
	// whose names BFF did not give at the end, through GET
	// /catalog/selections, as the history of bets asks for them; -1 when
	// they were not asked for.
	LineNamesMissing int `json:"line_names_missing"`
}

// lineSelection counts the selections and the matches of the line of a run.
type lineSelection struct {
	Selections int `json:"selections"`
	Matches    int `json:"matches"`
}

// selectionsOfTheRun counts the selections and the matches the states of
// line.odds name.
func selectionsOfTheRun(records []lineRecord) lineSelection {
	selections, matches := map[string]bool{}, map[string]bool{}
	for _, r := range records {
		if r.Tombstone {
			continue
		}
		selections[r.Selection], matches[r.Event] = true, true
	}
	return lineSelection{Selections: len(selections), Matches: len(matches)}
}

// watchdogStalls is what the watchdogs of the chain counted; a run without a
// feed has none.
func (o outcome) watchdogStalls() float64 {
	stalls := o.ServiceWatchdogStalls
	if o.Chain != nil {
		stalls += o.Chain.LineWatchdogStalls + o.Chain.FeedWatchdogStalls
	}
	if o.BFF != nil {
		stalls += o.BFF.WatchdogStalls
	}
	if o.Realtime != nil {
		stalls += o.Realtime.WatchdogStalls
	}
	if o.Settlement != nil {
		stalls += o.Settlement.WatchdogStalls
	}
	if o.Player != nil {
		stalls += o.Player.WatchdogStalls
	}
	return stalls
}

// measure turns what k6, the samples, the bets and the chain say into the
// numbers the budgets are written in. bets is nil when the profile places
// none, chain when it has no feed. It fails when there is nothing to judge:
// no request was sent, no bet was placed, or the samples are too few to tell
// a slope.
func measure(p profile, summary k6Summary, samples []sample, bets *betsOutcome, chain *chainOutcome, chainSamples []chainSample, realtime *realtimeOutcome, settlement *settlementOutcome) (outcome, error) {
	run := time.Duration(p.Duration)

	// A load that sent nothing has no errors either, and would pass.
	if summary.Requests == 0 {
		return outcome{}, errors.New("k6 sent no requests")
	}
	if bets != nil && bets.Bets == 0 {
		return outcome{}, errors.New("no bet was placed")
	}

	measured := outcome{
		Requests:           summary.Requests,
		Errors:             summary.Errors,
		Hangs:              summary.Hangs,
		Dropped:            summary.Dropped,
		LatencyMs:          summary.LatencyMs,
		SigninRetries:      summary.SigninRetries,
		RefreshRetries:     summary.RefreshRetries,
		PoolInUsePeakShare: map[string]float64{},
		PoolAcquireWaits:   map[string]float64{},
		PoolAcquireWaitS:   map[string]float64{},
		DeadLetters:        map[string]float64{walletLineGroup: 0, walletPlayersGroup: 0},
		Bets:               bets,
		Chain:              chain,
	}
	// The consumer of settlement.events runs in wallet-service whenever
	// settlement-service runs.
	if settlement != nil {
		measured.DeadLetters[walletSettlementGroup] = 0
	}
	var memory memoryTrack
	goroutines := make([]point, 0, len(samples))
	for _, s := range samples {
		memory.add(s.At, memoryReading{rss: s.RSSBytes, footprint: s.FootprintBytes, heap: s.HeapInuseBytes})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		measured.GoroutinesPeak = max(measured.GoroutinesPeak, s.Goroutines)
		measured.InvariantViolations = max(measured.InvariantViolations, s.Violations)
		measured.ReconcileAgeWorstS = max(measured.ReconcileAgeWorstS, s.ReconcileAge.Seconds())
		measured.ServiceWatchdogStalls = max(measured.ServiceWatchdogStalls, s.WatchdogStalls)
		measured.OutboxAgeWorstS = max(measured.OutboxAgeWorstS, s.OutboxAge.Seconds())
		measured.OutboxPendingPeak = max(measured.OutboxPendingPeak, s.OutboxPending)
		measured.ConsumerLagWorst = max(measured.ConsumerLagWorst, s.ConsumerLag)
		measured.ProjectionLagWorstS = max(measured.ProjectionLagWorstS, s.ProjectionLag.Seconds())
		measured.LineSelectionsPeak = max(measured.LineSelectionsPeak, s.LineSelections)
		for _, group := range slices.Collect(maps.Keys(measured.DeadLetters)) {
			measured.DeadLetters[group] = max(measured.DeadLetters[group], s.DeadLetters[group])
		}
		for name, pool := range s.Pools {
			if pool.Max > 0 {
				measured.PoolInUsePeakShare[name] = max(measured.PoolInUsePeakShare[name], pool.Acquired/pool.Max)
			}
		}
	}

	if len(samples) > 0 {
		first, last := samples[0], samples[len(samples)-1]
		for name, pool := range last.Pools {
			measured.PoolAcquireWaits[name] = pool.Waits - first.Pools[name].Waits
			measured.PoolAcquireWaitS[name] = pool.WaitSeconds - first.Pools[name].WaitSeconds
		}
	}

	var ok bool
	if measured.memoryOutcome, ok = memory.result(run); !ok {
		return outcome{}, fmt.Errorf("%d samples of the memory of the service in a run of %s: too few in its last two thirds to tell a slope",
			memory.samplesWith(), run)
	}
	var err error
	if measured.GoroutinesSlopePerMin, err = goroutineSlope(goroutines, run); err != nil {
		return outcome{}, fmt.Errorf("the service: %w", err)
	}

	measured.RatePerSecond = float64(summary.Requests) / run.Seconds()
	measured.RateShare = measured.RatePerSecond / float64(p.Rate)
	if bets != nil {
		bets.RatePerSecond = float64(bets.Bets) / run.Seconds()
		bets.RateShare = bets.RatePerSecond / float64(p.BetRate)
	}
	if chain != nil {
		if err := chain.fromSamples(chainSamples, measured.LineSelectionsPeak, run); err != nil {
			return outcome{}, err
		}
		measured.DeadLetters[lineGroup] = 0
		for _, s := range chainSamples {
			measured.DeadLetters[lineGroup] = max(measured.DeadLetters[lineGroup], s.Line.DeadLetters)
		}
	}
	// BFF runs with the bets, and the samples of the chain read it.
	if bets != nil && bets.ThroughBFF {
		bff, err := measureBFF(chainSamples, run)
		if err != nil {
			return outcome{}, err
		}
		measured.BFF = bff
		measured.PoolInUsePeakShare[bffRedisPool] = bff.RedisPoolPeakShare
	}
	// realtime-service runs with the bets too; its copy of the line is
	// judged with the other two.
	if realtime != nil {
		if err := realtime.fromSamples(chainSamples, run); err != nil {
			return outcome{}, err
		}
		measured.Realtime = realtime
		if chain != nil {
			chain.LineSelectionsPeak[realtimeProcess] = realtime.LineSelectionsPeak
		}
	}
	// settlement-service runs with the bets: its pool is judged with the
	// other pools, its dead letters with the other groups.
	if settlement != nil {
		if err := settlement.fromSamples(chainSamples, samples, run); err != nil {
			return outcome{}, err
		}
		measured.Settlement = settlement
		measured.PoolInUsePeakShare[settlementPool] = settlement.PoolPeakShare
		for group, count := range settlement.DeadLetters {
			measured.DeadLetters[group] = count
		}
	}
	return measured, nil
}

// fromSamples fills in what the samples of line-service, of feed-simulator
// and of Redis say. selectionsOfTheService is the peak of line_selections of
// wallet-service: both copies of the line are judged by one budget, each on
// its own.
func (c *chainOutcome) fromSamples(samples []chainSample, selectionsOfTheService float64, run time.Duration) error {
	c.LineSelectionsPeak = map[string]float64{walletProcess: selectionsOfTheService}
	var lineMemory, feedMemory memoryTrack
	lineGoroutines := make([]point, 0, len(samples))
	feedGoroutines := make([]point, 0, len(samples))
	for _, s := range samples {
		lineMemory.add(s.At, memoryReading{rss: s.Line.RSSBytes, footprint: s.Line.FootprintBytes, heap: s.Line.HeapInuseBytes})
		lineGoroutines = append(lineGoroutines, point{at: s.At, value: s.Line.Goroutines})
		feedMemory.add(s.At, memoryReading{rss: s.Feed.RSSBytes, footprint: s.Feed.FootprintBytes, heap: s.Feed.HeapInuseBytes})
		feedGoroutines = append(feedGoroutines, point{at: s.At, value: s.Feed.Goroutines})
		c.LineGoroutinesPeak = max(c.LineGoroutinesPeak, s.Line.Goroutines)
		c.FeedGoroutinesPeak = max(c.FeedGoroutinesPeak, s.Feed.Goroutines)
		c.LineSelectionsPeak[lineProcess] = max(c.LineSelectionsPeak[lineProcess], s.Line.Selections)
		c.LineConsumerLagWorst = max(c.LineConsumerLagWorst, s.Line.ConsumerLag)
		c.CatalogAgeWorstS = max(c.CatalogAgeWorstS, s.CatalogAge.Seconds())
		c.RedisUsedMemoryPeakMiB = max(c.RedisUsedMemoryPeakMiB, s.RedisUsedMemoryBytes/bytesInMiB)
		c.LineWatchdogStalls = max(c.LineWatchdogStalls, s.Line.WatchdogStalls)
		c.FeedWatchdogStalls = max(c.FeedWatchdogStalls, s.Feed.WatchdogStalls)
	}
	// RedisUsedMemoryAtStartMiB is set by the chain before the samples are
	// read.
	c.RedisUsedMemoryGrowthMiB = c.RedisUsedMemoryPeakMiB - c.RedisUsedMemoryAtStartMiB

	var lineOK, feedOK bool
	c.LineMemory, lineOK = lineMemory.result(run)
	c.FeedMemory, feedOK = feedMemory.result(run)
	if !lineOK || !feedOK {
		return fmt.Errorf("%d and %d samples of the memory of line-service and feed-simulator in a run of %s: too few in their last two thirds to tell a slope",
			lineMemory.samplesWith(), feedMemory.samplesWith(), run)
	}
	var err error
	if c.LineGoroutinesSlopePerMin, err = goroutineSlope(lineGoroutines, run); err != nil {
		return fmt.Errorf("line-service: %w", err)
	}
	if c.FeedGoroutinesSlopePerMin, err = goroutineSlope(feedGoroutines, run); err != nil {
		return fmt.Errorf("feed-simulator: %w", err)
	}
	return nil
}

// check is one budget next to the value the run measured for it.
type check struct {
	Name   string  `json:"name"`
	Unit   string  `json:"unit"`
	Value  float64 `json:"value"`
	Budget float64 `json:"budget"`
	// AtLeast tells which way the budget works: false, and the value must not
	// exceed it; true, and the value must reach it.
	AtLeast bool `json:"at_least"`
	Pass    bool `json:"pass"`
}

// judge sets every budget of the profile against the outcome of the run.
// Budgets the profile does not set are not checked.
func judge(b budgets, o outcome) []check {
	var checks []check
	atMost := func(name, unit string, value float64, budget *float64) {
		if budget != nil {
			checks = append(checks, check{Name: name, Unit: unit, Value: value, Budget: *budget, Pass: value <= *budget})
		}
	}
	// The memory of a process, its footprint on macOS and its RSS on Linux,
	// and the heap of its runtime (PR-100308).
	memoryChecks := func(process string, m memoryOutcome, slope, peak, heap *float64) {
		atMost(process+"memory slope", "MiB/min", m.MemorySlopeMiBPerMin, slope)
		atMost(process+"memory peak", "MiB", m.MemoryPeakMiB, peak)
		atMost(process+"heap slope", "MiB/min", m.HeapSlopeMiBPerMin, heap)
	}

	atMost("latency p50", "ms", o.LatencyMs.P50, b.LatencyP50Ms)
	atMost("latency p95", "ms", o.LatencyMs.P95, b.LatencyP95Ms)
	atMost("latency p99", "ms", o.LatencyMs.P99, b.LatencyP99Ms)
	atMost("latency worst", "ms", o.LatencyMs.Worst, b.LatencyWorstMs)
	atMost("errors", "requests", float64(o.Errors), b.Errors)
	atMost("hangs", "requests", float64(o.Hangs), b.Hangs)
	memoryChecks("", o.memoryOutcome, b.MemorySlopeMiBPerMin, b.MemoryPeakMiB, b.HeapSlopeMiBPerMin)
	atMost("goroutines slope", "per min", o.GoroutinesSlopePerMin, b.GoroutinesSlopePerMin)
	atMost("goroutines peak", "goroutines", o.GoroutinesPeak, b.GoroutinesPeak)
	if b.RateShare != nil {
		checks = append(checks, check{
			Name: "rate", Unit: "% of target", Value: o.RateShare * 100, Budget: *b.RateShare * 100,
			AtLeast: true, Pass: o.RateShare >= *b.RateShare,
		})
	}

	atMost("invariant violations", "violations", o.InvariantViolations, b.InvariantViolations)
	atMost("reconcile age worst", "s", o.ReconcileAgeWorstS, b.ReconcileAgeWorstS)
	// One budget, a check for every pool: a pool that is full is not
	// averaged away by one that is empty.
	if b.PoolInUseShare != nil {
		for _, name := range slices.Sorted(maps.Keys(o.PoolInUsePeakShare)) {
			if slices.Contains(poolsJudgedByWait, name) {
				continue
			}
			share := o.PoolInUsePeakShare[name]
			checks = append(checks, check{
				Name: "pool in use peak " + name, Unit: "% of pool", Value: share * 100, Budget: *b.PoolInUseShare * 100,
				Pass: share <= *b.PoolInUseShare,
			})
		}
	}
	atMost("worker pool acquire wait", "s", o.PoolAcquireWaitS[workerPool], b.WorkerPoolAcquireWaitS)
	// The watchdogs of every process the harness started: one budget over
	// all of them.
	atMost("watchdog stalls", "stalls", o.watchdogStalls(), b.WatchdogStalls)
	// One budget, a check for every consumer group: the run names the one
	// that sent a message it could not process.
	for _, group := range slices.Sorted(maps.Keys(o.DeadLetters)) {
		atMost("dead letters "+group, "messages", o.DeadLetters[group], b.DeadLetters)
	}
	atMost("outbox age worst", "s", o.OutboxAgeWorstS, b.OutboxAgeWorstS)
	atMost("consumer lag worst", "messages", o.ConsumerLagWorst, b.ConsumerLagWorst)
	atMost("projection lag worst", "s", o.ProjectionLagWorstS, b.ProjectionLagWorstS)

	// A profile sets a budget of the bets only when it places them, and
	// then there is an outcome to set it against.
	if bets := o.Bets; bets != nil {
		atMost("bet p50", "ms", bets.LatencyMs.P50, b.BetLatencyP50Ms)
		atMost("bet p95", "ms", bets.LatencyMs.P95, b.BetLatencyP95Ms)
		atMost("bet p99", "ms", bets.LatencyMs.P99, b.BetLatencyP99Ms)
		atMost("bet worst", "ms", bets.LatencyMs.Worst, b.BetLatencyWorstMs)
		atMost("bet errors", "calls", float64(bets.Errors), b.BetErrors)
		if b.BetRateShare != nil {
			checks = append(checks, check{
				Name: "bet rate", Unit: "% of target", Value: bets.RateShare * 100, Budget: *b.BetRateShare * 100,
				AtLeast: true, Pass: bets.RateShare >= *b.BetRateShare,
			})
		}
		atMost("idempotency violations", "keys", float64(bets.IdempotencyViolations), b.IdempotencyViolations)
		atMost("events lost", "events", float64(bets.EventsLost), b.EventsLost)
		atMost("duplicate effects", "events", float64(bets.EventsDuplicateEffects), b.EventsDuplicateEffects)
		atMost("event p50", "ms", bets.EventLatencyMs.P50, b.EventLatencyP50Ms)
		atMost("event p99", "ms", bets.EventLatencyMs.P99, b.EventLatencyP99Ms)
		atMost("rate limited unexpected", "requests", float64(bets.RateLimitedUnexpected), b.RateLimitedUnexpected)
	}
	if bff := o.BFF; bff != nil {
		memoryChecks("BFF ", bff.memoryOutcome, b.BFFMemorySlopeMiBPerMin, b.BFFMemoryPeakMiB, b.BFFHeapSlopeMiBPerMin)
		atMost("BFF goroutines slope", "per min", bff.GoroutinesSlopePerMin, b.BFFGoroutinesSlopePerMin)
		atMost("BFF goroutines peak", "goroutines", bff.GoroutinesPeak, b.BFFGoroutinesPeak)
		atMost("BFF rate limit failures", "requests", bff.RateLimitFailures, b.BFFRateLimitFailures)
		atMost("BFF Redis pool timeouts", "requests", bff.RedisPoolTimeouts, b.BFFRedisPoolTimeouts)
		atMost("BFF Redis pool wait", "s", bff.RedisPoolWaitS, b.BFFRedisPoolWaitS)
	}

	if s := o.Site; s != nil {
		atMost("site TTFB p50", "ms", s.TTFBMs.P50, b.SiteTTFBP50Ms)
		atMost("site TTFB p95", "ms", s.TTFBMs.P95, b.SiteTTFBP95Ms)
		atMost("site TTFB p99", "ms", s.TTFBMs.P99, b.SiteTTFBP99Ms)
		atMost("site 5xx share", "share", s.ServerErrorShare, b.SiteServerErrorShare)
		memoryChecks("site ", s.memoryOutcome, b.SiteMemorySlopeMiBPerMin, b.SiteMemoryPeakMiB, nil)
		if b.SiteHeapSlopeMiBPerMin != nil {
			enough := s.LiveHeapReadings >= minLiveHeapReadings
			checks = append(checks, check{
				Name: "site live heap readings", Unit: "readings", Value: float64(s.LiveHeapReadings), Budget: minLiveHeapReadings,
				AtLeast: true, Pass: enough,
			})
			if enough {
				atMost("site heap slope", "MiB/min", s.HeapSlopeMiBPerMin, b.SiteHeapSlopeMiBPerMin)
			}
		}
		atMost("site event loop delay p99", "ms", s.LoopDelayP99Ms, b.SiteLoopDelayP99Ms)
		atMost("site event loop delay worst", "ms", s.LoopDelayWorstMs, b.SiteLoopDelayWorstMs)
		atMost("site watchdog stalls", "stalls", s.WatchdogStalls, b.SiteWatchdogStalls)
		atMost("web-proxy memory slope", "MiB/min", s.ProxyMemorySlopeMiBPerMin, b.ProxyMemorySlopeMiBPerMin)
	}

	if r := o.Realtime; r != nil {
		memoryChecks("realtime ", r.memoryOutcome, b.RealtimeMemorySlopeMiBPerMin, b.RealtimeMemoryPeakMiB, b.RealtimeHeapSlopeMiBPerMin)
		atMost("realtime goroutines slope", "per min", r.GoroutinesSlopePerMin, b.RealtimeGoroutinesSlopePerMin)
		atMost("realtime goroutines peak", "goroutines", r.GoroutinesPeak, b.RealtimeGoroutinesPeak)
		atMost("realtime goroutines end excess", "goroutines", r.GoroutinesEndExcess, b.RealtimeGoroutinesEndExcess)
		atMost("realtime connections end", "connections", r.ConnectionsEnd, b.RealtimeConnectionsEnd)
		atMost("realtime delta p50", "ms", r.DeltaLatencyMs.P50, b.RealtimeDeltaLatencyP50Ms)
		atMost("realtime delta p99", "ms", r.DeltaLatencyMs.P99, b.RealtimeDeltaLatencyP99Ms)
		atMost("realtime event p99", "ms", r.EventLatencyMs.P99, b.RealtimeEventLatencyP99Ms)
		atMost("realtime events missed", "events", float64(r.EventsMissed), b.RealtimeEventsMissed)
		atMost("realtime seq violations", "messages", float64(r.SeqViolations), b.RealtimeSeqViolations)
		atMost("realtime unexpected closes", "connections", float64(r.UnexpectedCloses), b.RealtimeUnexpectedCloses)
		atMost("realtime guest personal events", "events", float64(r.GuestPersonalEvents), b.RealtimeGuestPersonalEvents)
		atMost("realtime messages skipped", "messages", r.MessagesSkipped, b.RealtimeMessagesSkipped)
		atMost("realtime projection lag worst", "s", r.ProjectionLagWorstS, b.RealtimeProjectionLagWorstS)
		atMost("realtime shutdown", "s", r.ShutdownS, b.RealtimeShutdownWorstS)
	}

	if st := o.Settlement; st != nil {
		memoryChecks("settlement ", st.memoryOutcome, b.SettlementMemorySlopeMiBPerMin, b.SettlementMemoryPeakMiB, b.SettlementHeapSlopeMiBPerMin)
		atMost("settlement goroutines slope", "per min", st.GoroutinesSlopePerMin, b.SettlementGoroutinesSlopePerMin)
		atMost("settlement goroutines peak", "goroutines", st.GoroutinesPeak, b.SettlementGoroutinesPeak)
		atMost("settlement p50", "ms", st.LatencyMs.P50, b.SettlementLatencyP50Ms)
		atMost("settlement p99", "ms", st.LatencyMs.P99, b.SettlementLatencyP99Ms)
		atMost("settlement unsettled at the end", "bets", float64(st.UnsettledEnd), b.SettlementUnsettledEnd)
		atMost("settlement money mismatches", "bets", float64(st.MoneyMismatches), b.SettlementMoneyMismatches)
		atMost("settlement stale applied", "events", float64(st.StaleApplied), b.SettlementStaleApplied)
		atMost("settlement outbox age worst", "s", st.OutboxAgeWorstS, b.SettlementOutboxAgeWorstS)
		// One budget, a check for every group of the settlement.
		if b.SettlementConsumerLagWorst != nil {
			for _, group := range slices.Sorted(maps.Keys(st.ConsumerLagWorst)) {
				atMost("settlement consumer lag worst "+group, "messages", st.ConsumerLagWorst[group], b.SettlementConsumerLagWorst)
			}
		}
	}

	if pl := o.Player; pl != nil {
		memoryChecks("player ", pl.memoryOutcome, b.PlayerMemorySlopeMiBPerMin, b.PlayerMemoryPeakMiB, b.PlayerHeapSlopeMiBPerMin)
		atMost("player goroutines slope", "per min", pl.GoroutinesSlopePerMin, b.PlayerGoroutinesSlopePerMin)
		atMost("player goroutines peak", "goroutines", pl.GoroutinesPeak, b.PlayerGoroutinesPeak)
		atMost("player /me p99", "ms", pl.LatencyMs.P99, b.PlayerLatencyP99Ms)
		atMost("player /signin p99", "ms", pl.SigninLatencyMs.P99, b.SigninLatencyP99Ms)
		atMost("player outbox age worst", "s", pl.OutboxAgeWorstS, b.PlayerOutboxAgeWorstS)
		atMost("player pool acquire wait", "s", pl.PoolAcquireWaitS, b.PlayerPoolAcquireWaitS)
		atMost("player events lost", "events", float64(pl.EventsLost), b.PlayerEventsLost)
		atMost("player projection mismatches", "players", float64(pl.ProjectionMismatches), b.PlayerProjectionMismatches)
		atMost("player signup retries", "repeats", float64(pl.SignUpRetries), b.PlayerSignupRetries)
		atMost("player erase retries", "repeats", float64(pl.EraseRetries), b.PlayerEraseRetries)
		// Their budgets count the harness's and k6's repeats together.
		atMost("signin retries", "repeats", float64(pl.SigninRetries+o.SigninRetries), b.SigninRetries)
		atMost("refresh retries", "repeats", float64(pl.RefreshRetries+o.RefreshRetries), b.RefreshRetries)
	}
	// The canary judges every run that places bets: a run that did not get
	// to it has failed already.
	if c := o.Canary; c != nil {
		atMost("PII canary hits", "hits", float64(c.Hits), b.PIICanaryHits)
	}

	// A profile sets a budget of the chain only when it has a feed.
	if chain := o.Chain; chain != nil {
		if b.FeedRateShare != nil {
			checks = append(checks, check{
				Name: "feed rate", Unit: "% of target", Value: chain.FeedRateShare * 100, Budget: *b.FeedRateShare * 100,
				AtLeast: true, Pass: chain.FeedRateShare >= *b.FeedRateShare,
			})
		}
		atMost("line latency p50", "ms", chain.LatencyMs.P50, b.LineLatencyP50Ms)
		atMost("line latency p99", "ms", chain.LatencyMs.P99, b.LineLatencyP99Ms)
		atMost("line updates lost", "updates", float64(chain.UpdatesLost), b.LineUpdatesLost)
		atMost("line version regressions", "states", float64(chain.VersionRegressions), b.LineVersionRegressions)
		atMost("line consumer lag worst", "messages", chain.LineConsumerLagWorst, b.LineConsumerLagWorst)
		// One budget, a check for every copy of the line: a copy that grows
		// is not hidden by one that does not.
		if b.LineSelectionsPeak != nil {
			for _, name := range slices.Sorted(maps.Keys(chain.LineSelectionsPeak)) {
				atMost("line selections peak "+name, "selections", chain.LineSelectionsPeak[name], b.LineSelectionsPeak)
			}
		}
		if b.LineRestoreWorstS != nil {
			for _, name := range slices.Sorted(maps.Keys(chain.RestoreS)) {
				atMost("restore "+name, "s", chain.RestoreS[name], b.LineRestoreWorstS)
			}
		}
		atMost("catalog age worst", "s", chain.CatalogAgeWorstS, b.CatalogAgeWorstS)
		atMost("catalog mismatches", "mismatches", float64(chain.CatalogMismatches), b.CatalogMismatches)
		atMost("Redis used memory growth", "MiB", chain.RedisUsedMemoryGrowthMiB, b.RedisUsedMemoryGrowthMiB)
		atMost("line names keys at the end", "keys", chain.LineNamesKeysEnd, b.LineNamesKeysEnd)
		// Names never asked for are as many missing as there could be.
		missing := float64(chain.LineNamesMissing)
		if chain.LineNamesMissing < 0 {
			missing = float64(chain.LineSelections.Selections + chain.LineSelections.Matches)
		}
		atMost("line names missing", "names", missing, b.LineNamesMissing)
		memoryChecks("line ", chain.LineMemory, b.LineMemorySlopeMiBPerMin, b.LineMemoryPeakMiB, b.LineHeapSlopeMiBPerMin)
		atMost("line goroutines slope", "per min", chain.LineGoroutinesSlopePerMin, b.LineGoroutinesSlopePerMin)
		atMost("line goroutines peak", "goroutines", chain.LineGoroutinesPeak, b.LineGoroutinesPeak)
		memoryChecks("feed ", chain.FeedMemory, b.FeedMemorySlopeMiBPerMin, b.FeedMemoryPeakMiB, b.FeedHeapSlopeMiBPerMin)
		atMost("feed goroutines slope", "per min", chain.FeedGoroutinesSlopePerMin, b.FeedGoroutinesSlopePerMin)
		atMost("feed goroutines peak", "goroutines", chain.FeedGoroutinesPeak, b.FeedGoroutinesPeak)
	}

	// As with the pools of the service: a check for every pool of
	// PgBouncer.
	for _, pool := range o.PgBouncer {
		atMost("PgBouncer wait worst "+pool.String(), "ms", pool.WaitWorstMs, b.PgBouncerWaitWorstMs)
		atMost("PgBouncer wait per transaction "+pool.String(), "ms", pool.WaitPerTransactionMs, b.PgBouncerWaitPerXactMs)
	}
	return checks
}

// allPass reports whether no budget is exceeded.
func allPass(checks []check) bool {
	for _, c := range checks {
		if !c.Pass {
			return false
		}
	}
	return true
}
