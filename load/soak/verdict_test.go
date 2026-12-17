package main

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

func value(v float64) *float64 { return &v }

// soakOfFiveMinutes is the soak profile with the budgets of the plan.
func soakOfFiveMinutes() profile {
	return profile{
		Name:       soakProfile,
		Rate:       100,
		BetRate:    50,
		ReadRate:   20,
		FeedRate:   100,
		PlayerRate: 1,
		SiteRate:   20,
		Duration:   duration(5 * time.Minute),
		Budgets: budgets{
			LatencyP50Ms:             value(5),
			LatencyP95Ms:             value(20),
			LatencyP99Ms:             value(50),
			LatencyWorstMs:           value(1000),
			Errors:                   value(0),
			Hangs:                    value(0),
			MemorySlopeMiBPerMin:     value(1),
			HeapSlopeMiBPerMin:       value(1),
			MemoryPeakMiB:            value(200),
			GoroutinesSlopePerMin:    value(1),
			GoroutinesPeak:           value(400),
			RateShare:                value(0.95),
			InvariantViolations:      value(0),
			ReconcileAgeWorstS:       value(15),
			PoolInUseShare:           value(0.9),
			WorkerPoolAcquireWaitS:   value(1),
			WatchdogStalls:           value(0),
			DeadLetters:              value(0),
			OutboxAgeWorstS:          value(1),
			ConsumerLagWorst:         value(100),
			ProjectionLagWorstS:      value(5),
			BetLatencyP50Ms:          value(20),
			BetLatencyP95Ms:          value(50),
			BetLatencyP99Ms:          value(100),
			BetLatencyWorstMs:        value(2000),
			BetErrors:                value(0),
			BetRateShare:             value(0.95),
			IdempotencyViolations:    value(0),
			EventsLost:               value(0),
			EventsDuplicateEffects:   value(0),
			EventLatencyP50Ms:        value(150),
			EventLatencyP99Ms:        value(500),
			RateLimitedUnexpected:    value(0),
			BFFMemorySlopeMiBPerMin:  value(1),
			BFFHeapSlopeMiBPerMin:    value(1),
			BFFMemoryPeakMiB:         value(150),
			BFFGoroutinesSlopePerMin: value(1),
			BFFGoroutinesPeak:        value(300),
			BFFRateLimitFailures:     value(0),
			BFFRedisPoolTimeouts:     value(0),
			BFFRedisPoolWaitS:        value(1),
			PgBouncerWaitWorstMs:     value(100),
			PgBouncerWaitPerXactMs:   value(5),

			FeedRateShare:             value(0.95),
			LineLatencyP50Ms:          value(50),
			LineLatencyP99Ms:          value(200),
			LineUpdatesLost:           value(0),
			LineVersionRegressions:    value(0),
			LineConsumerLagWorst:      value(100),
			LineSelectionsPeak:        value(800),
			LineRestoreWorstS:         value(10),
			CatalogAgeWorstS:          value(5),
			CatalogMismatches:         value(0),
			RedisUsedMemoryGrowthMiB:  value(32),
			LineNamesKeysEnd:          value(5),
			LineNamesMissing:          value(0),
			LineMemorySlopeMiBPerMin:  value(1),
			LineHeapSlopeMiBPerMin:    value(1),
			LineMemoryPeakMiB:         value(100),
			LineGoroutinesSlopePerMin: value(1),
			LineGoroutinesPeak:        value(150),
			FeedMemorySlopeMiBPerMin:  value(1),
			FeedHeapSlopeMiBPerMin:    value(1),
			FeedMemoryPeakMiB:         value(64),
			FeedGoroutinesSlopePerMin: value(1),
			FeedGoroutinesPeak:        value(50),

			RealtimeMemorySlopeMiBPerMin:  value(1),
			RealtimeHeapSlopeMiBPerMin:    value(1),
			RealtimeMemoryPeakMiB:         value(100),
			RealtimeGoroutinesSlopePerMin: value(1),
			RealtimeGoroutinesPeak:        value(400),
			RealtimeGoroutinesEndExcess:   value(10),
			RealtimeConnectionsEnd:        value(0),
			RealtimeDeltaLatencyP50Ms:     value(20),
			RealtimeDeltaLatencyP99Ms:     value(100),
			RealtimeEventLatencyP99Ms:     value(500),
			RealtimeEventsMissed:          value(0),
			RealtimeSeqViolations:         value(0),
			RealtimeUnexpectedCloses:      value(0),
			RealtimeGuestPersonalEvents:   value(0),
			RealtimeMessagesSkipped:       value(0),
			RealtimeProjectionLagWorstS:   value(5),
			RealtimeShutdownWorstS:        value(10),

			SettlementMemorySlopeMiBPerMin:  value(1),
			SettlementHeapSlopeMiBPerMin:    value(1),
			SettlementMemoryPeakMiB:         value(100),
			SettlementGoroutinesSlopePerMin: value(1),
			SettlementGoroutinesPeak:        value(300),
			SettlementLatencyP50Ms:          value(500),
			SettlementLatencyP99Ms:          value(2000),
			SettlementUnsettledEnd:          value(0),
			SettlementMoneyMismatches:       value(0),
			SettlementStaleApplied:          value(0),
			SettlementOutboxAgeWorstS:       value(1),
			SettlementConsumerLagWorst:      value(100),
			PlayerMemorySlopeMiBPerMin:      value(1),
			PlayerHeapSlopeMiBPerMin:        value(1),
			PlayerMemoryPeakMiB:             value(100),
			PlayerGoroutinesSlopePerMin:     value(1),
			PlayerGoroutinesPeak:            value(300),
			PlayerLatencyP99Ms:              value(200),
			SigninLatencyP99Ms:              value(1000),
			PlayerOutboxAgeWorstS:           value(1),
			PlayerPoolAcquireWaitS:          value(1),
			PlayerEventsLost:                value(0),
			PlayerProjectionMismatches:      value(0),
			PlayerSignupRetries:             value(3),
			PlayerEraseRetries:              value(3),
			SigninRetries:                   value(3),
			RefreshRetries:                  value(3),
			PIICanaryHits:                   value(0),
			SiteTTFBP50Ms:                   value(25),
			SiteTTFBP95Ms:                   value(75),
			SiteTTFBP99Ms:                   value(175),
			SiteServerErrorShare:            value(0),
			SiteMemorySlopeMiBPerMin:        value(1),
			SiteHeapSlopeMiBPerMin:          value(1),
			SiteMemoryPeakMiB:               value(500),
			SiteLoopDelayP99Ms:              value(100),
			SiteLoopDelayWorstMs:            value(700),
			SiteWatchdogStalls:              value(0),
			ProxyMemorySlopeMiBPerMin:       value(1),
		},
	}
}

// healthyChain is what five minutes of a feed at 100 updates a second come
// to when line-service keeps up with it.
func healthyChain() *chainOutcome {
	return &chainOutcome{
		Seed: 4242,
		chainMeasured: chainMeasured{
			UpdatesSeen:     30100,
			UpdatesInWindow: 30000,
			FeedRateShare:   1,
			StatesSeen:      27000,
			Tombstones:      600,
			LatencyMs:       latency{P50: 8, P95: 20, P99: 35, Worst: 120},
		},
		LineSelectionsPeak: map[string]float64{lineProcess: 500, walletProcess: 500, realtimeProcess: 500},
		RestoreS:           map[string]float64{lineProcess: 1.5, walletProcess: 0.8, realtimeProcess: 0.6},
	}
}

// healthyRealtime is what the clients of realtime-service come to in five
// minutes on a service that is well; the samples of the chain give the
// rest.
func healthyRealtime() *realtimeOutcome {
	return &realtimeOutcome{
		GoroutinesBaseline: 30, GoroutinesEnd: 32, GoroutinesEndExcess: 2,
		Deltas: 300000, DeltaLatencyMs: latency{P50: 3, P95: 8, P99: 15, Worst: 80},
		BetEvents: 9000, EventsExpected: 8900, EventsExcused: 100,
		EventLatencyMs:    latency{P50: 40, P95: 90, P99: 130, Worst: 400},
		SlowClientsClosed: 10, UnknownCommandsClosed: 60,
		ShutdownS: 0.4,
	}
}

// healthySettlement is what the check of the bets at the end of five
// minutes comes to on services that are well; the samples of the chain give
// the rest.
func healthySettlement() *settlementOutcome {
	return &settlementOutcome{settlementMeasured: settlementMeasured{
		Results: 3000, Corrections: 150,
		Settled: 8800, Resettled: 300, VoidedBefore: 90, VoidedAfter: 90,
		LatencyMs: latency{P50: 120, P95: 300, P99: 600, Worst: 1500},
	}}
}

// fiveMinutesOfChainSamples is a sample of the chain every 5 s of a
// five-minute run: line-service and feed-simulator with the memory and the
// goroutines given, a line of 500 selections, a catalog synced a moment ago
// and a Redis of 4 MiB.
func fiveMinutesOfChainSamples(lineRSSMiB, feedRSSMiB func(time.Duration) float64) []chainSample {
	samples := make([]chainSample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, chainSample{
			At: at,
			Line: lineScraped{
				RSSBytes: lineRSSMiB(at) * bytesInMiB, Goroutines: 40,
				Selections: 500, ConsumerLag: 2,
			},
			CatalogAge:           time.Second,
			Feed:                 feedScraped{RSSBytes: feedRSSMiB(at) * bytesInMiB, Goroutines: 20},
			RedisUsedMemoryBytes: 4 * bytesInMiB,
			BFF:                  &bffScraped{RSSBytes: 30 * bytesInMiB, Goroutines: 25, RedisInUse: 2, RedisMax: 8},
			Realtime:             &realtimeScraped{RSSBytes: 25 * bytesInMiB, Goroutines: 230, Connections: 101, LineSelections: 500},
			Settlement: &settlementScraped{
				RSSBytes: 30 * bytesInMiB, Goroutines: 150, OutboxAge: 0.2, PoolAcquired: 3, PoolMax: 10,
				ConsumerLag: map[string]float64{settlementResultsGroup: 1, settlementBetsGroup: 4},
				DeadLetters: map[string]float64{},
			},
		})
	}
	return samples
}

// healthyBets is what five minutes at 50 bets per second come to on a
// service that is well.
func healthyBets() *betsOutcome {
	return &betsOutcome{
		Bets:           15000,
		Answers:        map[string]int{"accepted": 9000, "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED": 3000},
		RefusedHigher:  60,
		Repeats:        1500,
		Aborted:        20,
		LatencyMs:      latency{P50: 4, P95: 9, P99: 15, Worst: 60},
		EventLatencyMs: latency{P50: 40, P95: 90, P99: 120, Worst: 300},
		ThroughBFF:     true,
		Unauthorized:   300,
		Forbidden:      300,
		RateLimited:    600,
	}
}

// healthySummary is what k6 reports after five minutes at 100 requests per
// second against a service that is well.
func healthySummary() k6Summary {
	return k6Summary{
		Requests:  30000,
		LatencyMs: latency{P50: 0.5, P95: 1, P99: 2, Worst: 20},
	}
}

// fiveMinutesOfSamples is a sample every 5 s of a five-minute run. The
// ledger of the service is sound in each of them: no violation, the last
// check two seconds old, one connection of each pool in use, and 500
// selections in its copy of the line.
func fiveMinutesOfSamples(rssMiB, goroutines func(time.Duration) float64) []sample {
	samples := make([]sample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, sample{
			At: at, RSSBytes: rssMiB(at) * bytesInMiB, Goroutines: goroutines(at),
			ReconcileAge:   2 * time.Second,
			Pools:          map[string]poolUse{"requests": {Acquired: 1, Max: 10}, "worker": {Acquired: 1, Max: 4}, "settlement": {Acquired: 1, Max: 4}},
			LineSelections: 500,
		})
	}
	return samples
}

// failed lists the names of the checks that did not pass.
func failed(checks []check) string {
	var names []string
	for _, c := range checks {
		if !c.Pass {
			names = append(names, c.Name)
		}
	}
	return strings.Join(names, ", ")
}

// RM-0001 AC-06: the verdict on memory and goroutines over the last two thirds of
// the run, and its indifference to one brief dip.
func TestVerdictOnGrowth(t *testing.T) {
	// withBump changes one sample, the one taken at the given moment.
	withBump := func(series func(time.Duration) float64, moment time.Duration, by float64) func(time.Duration) float64 {
		return func(at time.Duration) float64 {
			if at == moment {
				return series(at) + by
			}
			return series(at)
		}
	}
	// thenFlat follows the series for the first third of the run and stays
	// at the level it has reached.
	thenFlat := func(series func(time.Duration) float64) func(time.Duration) float64 {
		return func(at time.Duration) float64 { return series(min(at, 100*time.Second)) }
	}
	// flatThen stays level for the first third and follows the series after.
	flatThen := func(series func(time.Duration) float64) func(time.Duration) float64 {
		return func(at time.Duration) float64 { return series(max(at, 100*time.Second)) }
	}

	tests := []struct {
		name       string
		rssMiB     func(time.Duration) float64
		goroutines func(time.Duration) float64
		// wantFailed is the names of the checks expected to fail; empty
		// means the run passes.
		wantFailed string
	}{
		{
			name:       "flat memory passes",
			rssMiB:     flat(120),
			goroutines: flat(60),
		},
		{
			name:       "memory growing by 2 MiB a minute exceeds the budget of 1",
			rssMiB:     growing(40, 2),
			goroutines: flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "memory growing by half a MiB a minute stays within the budget",
			rssMiB:     growing(40, 0.5),
			goroutines: flat(60),
		},
		{
			name:       "flat memory with a dip at the start of the judged part still passes",
			rssMiB:     withBump(flat(120), 100*time.Second, -100),
			goroutines: flat(60),
		},
		{
			name:       "flat memory with a dip in the middle still passes",
			rssMiB:     withBump(flat(120), 200*time.Second, -100),
			goroutines: flat(60),
		},
		{
			name:       "flat memory with a dip in the last sample still passes",
			rssMiB:     withBump(flat(120), 300*time.Second, -100),
			goroutines: flat(60),
		},
		{
			name:       "growing memory with a dip in the last sample still fails",
			rssMiB:     withBump(growing(40, 2), 300*time.Second, -100),
			goroutines: flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "growing memory with a dip at the start of the judged part still fails",
			rssMiB:     withBump(growing(40, 2), 100*time.Second, -100),
			goroutines: flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "warm-up growth in the first third is not judged",
			rssMiB:     thenFlat(growing(20, 30)),
			goroutines: thenFlat(growing(10, 30)),
		},
		{
			name:       "growth that starts after the first third is judged",
			rssMiB:     flatThen(growing(40, 2)),
			goroutines: flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "goroutines growing by 2 a minute exceed the budget of 1",
			rssMiB:     flat(120),
			goroutines: growing(60, 2),
			wantFailed: "goroutines slope",
		},
		{
			name:       "a peak of the first third counts",
			rssMiB:     withBump(flat(120), 10*time.Second, 100),
			goroutines: withBump(flat(60), 10*time.Second, 400),
			wantFailed: "memory peak, goroutines peak",
		},
	}

	p := soakOfFiveMinutes()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured, err := measure(p, healthySummary(), fiveMinutesOfSamples(tt.rssMiB, tt.goroutines), healthyBets(), healthyChain(), fiveMinutesOfChainSamples(flat(50), flat(30)), nil, nil)
			if err != nil {
				t.Fatalf("measure: %v", err)
			}
			checks := judge(p.Budgets, measured)
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q (RSS slope %v MiB/min, goroutines slope %v per minute)",
					got, tt.wantFailed, measured.MemorySlopeMiBPerMin, measured.GoroutinesSlopePerMin)
			}
			if allPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", allPass(checks), failed(checks))
			}
		})
	}
}

// RM-0001 AC-06, RM-0005: a budget that is exceeded fails the run, each
// budget on its own.
func TestJudge(t *testing.T) {
	within := outcome{
		Requests:              30000,
		RatePerSecond:         100,
		RateShare:             1,
		LatencyMs:             latency{P50: 0.5, P95: 1, P99: 2, Worst: 20},
		MemorySlopeMiBPerMin:  0.1,
		MemoryPeakMiB:         30,
		GoroutinesSlopePerMin: 0,
		GoroutinesPeak:        61,
		ReconcileAgeWorstS:    5.1,
		OutboxAgeWorstS:       0.2,
		ConsumerLagWorst:      3,
		ProjectionLagWorstS:   0.1,
	}
	// The pools of the service and of PgBouncer. Every row gets a copy of
	// its own to change.
	poolsWithin := []poolOutcome{
		{poolKey: poolKey{Database: "wallet", User: "wallet"}, WaitWorstMs: 0.3, WaitPerTransactionMs: 0.01},
		{poolKey: poolKey{Database: "wallet_worker", User: "wallet"}, WaitWorstMs: 4, WaitingPeak: 2, WaitPerTransactionMs: 0.2},
	}
	betsWithin := *healthyBets()
	betsWithin.RatePerSecond, betsWithin.RateShare = 50, 1
	// The chain of the feed: what the records and the samples of a healthy
	// run come to.
	chainWithin := *healthyChain()
	chainWithin.LineConsumerLagWorst, chainWithin.CatalogAgeWorstS = 4, 1.2
	chainWithin.RedisUsedMemoryPeakMiB, chainWithin.RedisUsedMemoryGrowthMiB, chainWithin.LineNamesKeysEnd = 8, 0.4, 2
	chainWithin.LineMemory.MemorySlopeMiBPerMin, chainWithin.LineMemory.MemoryPeakMiB = 0.1, 45
	chainWithin.LineGoroutinesSlopePerMin, chainWithin.LineGoroutinesPeak = 0, 40
	chainWithin.FeedMemory.MemorySlopeMiBPerMin, chainWithin.FeedMemory.MemoryPeakMiB = 0.1, 22
	chainWithin.FeedGoroutinesSlopePerMin, chainWithin.FeedGoroutinesPeak = 0, 20
	realtimeWithin := *healthyRealtime()
	realtimeWithin.MemorySlopeMiBPerMin, realtimeWithin.MemoryPeakMiB = 0.1, 25
	realtimeWithin.GoroutinesSlopePerMin, realtimeWithin.GoroutinesPeak = 0, 230
	realtimeWithin.ProjectionLagWorstS = 0.2
	settlementWithin := *healthySettlement()
	settlementWithin.MemorySlopeMiBPerMin, settlementWithin.MemoryPeakMiB = 0.1, 30
	settlementWithin.GoroutinesSlopePerMin, settlementWithin.GoroutinesPeak = 0, 150
	settlementWithin.OutboxAgeWorstS, settlementWithin.PoolPeakShare = 0.2, 0.3

	tests := []struct {
		name       string
		change     func(*outcome)
		wantFailed string
	}{
		{name: "everything within the budgets", change: func(*outcome) {}},
		{name: "p50 over 5 ms", change: func(o *outcome) { o.LatencyMs.P50 = 5.1 }, wantFailed: "latency p50"},
		{name: "p95 over 20 ms", change: func(o *outcome) { o.LatencyMs.P95 = 21 }, wantFailed: "latency p95"},
		{name: "p99 over 50 ms", change: func(o *outcome) { o.LatencyMs.P99 = 51 }, wantFailed: "latency p99"},
		{name: "worst over 1 s", change: func(o *outcome) { o.LatencyMs.Worst = 1001 }, wantFailed: "latency worst"},
		{name: "one error", change: func(o *outcome) { o.Errors = 1 }, wantFailed: "errors"},
		{name: "one hang is an error too", change: func(o *outcome) { o.Errors, o.Hangs = 1, 1 }, wantFailed: "errors, hangs"},
		{name: "RSS slope over 1 MiB a minute", change: func(o *outcome) { o.MemorySlopeMiBPerMin = 1.01 }, wantFailed: "memory slope"},
		{name: "RSS peak over 200 MiB", change: func(o *outcome) { o.MemoryPeakMiB = 201 }, wantFailed: "memory peak"},
		{name: "goroutine slope over 1 a minute", change: func(o *outcome) { o.GoroutinesSlopePerMin = 1.5 }, wantFailed: "goroutines slope"},
		{name: "goroutine peak over 400", change: func(o *outcome) { o.GoroutinesPeak = 401 }, wantFailed: "goroutines peak"},
		{name: "rate under 95% of the target", change: func(o *outcome) { o.RateShare = 0.94 }, wantFailed: "rate"},
		{name: "one violation of the invariants in one sample", change: func(o *outcome) { o.InvariantViolations = 1 }, wantFailed: "invariant violations"},
		{name: "a ledger check a little over 15 s old", change: func(o *outcome) { o.ReconcileAgeWorstS = 15.1 }, wantFailed: "reconcile age worst"},
		// The budget of the pools holds for each pool of the service.
		{name: "the requests over 90% of their pool", change: func(o *outcome) { o.PoolInUsePeakShare["requests"] = 0.91 }, wantFailed: "pool in use peak requests"},
		// The background is judged by its wait (C-0011): full in a sample
		// with no wait is the pool at work, a wait over the run is a pool
		// that starves.
		{name: "the background full in a sample without a wait", change: func(o *outcome) { o.PoolInUsePeakShare["worker"] = 1 }},
		{name: "the background waited over its budget", change: func(o *outcome) { o.PoolAcquireWaitS["worker"] = 1.5 }, wantFailed: "worker pool acquire wait"},
		{name: "one stall of the watchdog of the service", change: func(o *outcome) { o.ServiceWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		// One budget over the watchdogs of all three processes.
		{name: "one stall of the watchdog of line-service", change: func(o *outcome) { o.Chain.LineWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "one stall of the watchdog of feed-simulator", change: func(o *outcome) { o.Chain.FeedWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "an event that waited in the outbox for over 1 s", change: func(o *outcome) { o.OutboxAgeWorstS = 1.1 }, wantFailed: "outbox age worst"},
		{name: "a consumer over 100 messages behind", change: func(o *outcome) { o.ConsumerLagWorst = 101 }, wantFailed: "consumer lag worst"},
		{name: "a line over 5 s behind", change: func(o *outcome) { o.ProjectionLagWorstS = 5.5 }, wantFailed: "projection lag worst"},
		{name: "bet p50 over 20 ms", change: func(o *outcome) { o.Bets.LatencyMs.P50 = 21 }, wantFailed: "bet p50"},
		{name: "bet p95 over 50 ms", change: func(o *outcome) { o.Bets.LatencyMs.P95 = 51 }, wantFailed: "bet p95"},
		{name: "bet p99 over 100 ms", change: func(o *outcome) { o.Bets.LatencyMs.P99 = 101 }, wantFailed: "bet p99"},
		{name: "bet worst over 2 s", change: func(o *outcome) { o.Bets.LatencyMs.Worst = 2001 }, wantFailed: "bet worst"},
		{name: "one failed call", change: func(o *outcome) { o.Bets.Errors = 1 }, wantFailed: "bet errors"},
		{name: "bets under 95% of the target", change: func(o *outcome) { o.Bets.RateShare = 0.94 }, wantFailed: "bet rate"},
		{name: "one key with two answers", change: func(o *outcome) { o.Bets.IdempotencyViolations = 1 }, wantFailed: "idempotency violations"},
		{name: "one lost event", change: func(o *outcome) { o.Bets.EventsLost = 1 }, wantFailed: "events lost"},
		{name: "one effect twice", change: func(o *outcome) { o.Bets.EventsDuplicateEffects = 1 }, wantFailed: "duplicate effects"},
		{name: "event p50 over 150 ms", change: func(o *outcome) { o.Bets.EventLatencyMs.P50 = 151 }, wantFailed: "event p50"},
		{name: "event p99 over 500 ms", change: func(o *outcome) { o.Bets.EventLatencyMs.P99 = 501 }, wantFailed: "event p99"},
		{name: "the feed under 95% of the target", change: func(o *outcome) { o.Chain.FeedRateShare = 0.94 }, wantFailed: "feed rate"},
		{name: "line p50 over 50 ms", change: func(o *outcome) { o.Chain.LatencyMs.P50 = 51 }, wantFailed: "line latency p50"},
		{name: "line p99 over 200 ms", change: func(o *outcome) { o.Chain.LatencyMs.P99 = 201 }, wantFailed: "line latency p99"},
		{name: "one update of the feed that reached no state of the line", change: func(o *outcome) { o.Chain.UpdatesLost = 1 }, wantFailed: "line updates lost"},
		{name: "one version of the line that did not count up", change: func(o *outcome) { o.Chain.VersionRegressions = 1 }, wantFailed: "line version regressions"},
		{name: "the consumer of the feed over 100 messages behind", change: func(o *outcome) { o.Chain.LineConsumerLagWorst = 101 }, wantFailed: "line consumer lag worst"},
		// The budget of the selections holds for each copy of the line.
		{name: "the line of line-service over 800 selections", change: func(o *outcome) { o.Chain.LineSelectionsPeak[lineProcess] = 801 }, wantFailed: "line selections peak line-service"},
		{name: "the line of wallet-service over 800 selections", change: func(o *outcome) { o.Chain.LineSelectionsPeak[walletProcess] = 900 }, wantFailed: "line selections peak wallet-service"},
		// And the budget of the restore for each service that reads it back.
		{name: "line-service took over 10 s to read its line back", change: func(o *outcome) { o.Chain.RestoreS[lineProcess] = 10.5 }, wantFailed: "restore line-service"},
		{name: "wallet-service took over 10 s to open to bets", change: func(o *outcome) { o.Chain.RestoreS[walletProcess] = 12 }, wantFailed: "restore wallet-service"},
		{name: "a catalog over 5 s out of date", change: func(o *outcome) { o.Chain.CatalogAgeWorstS = 5.1 }, wantFailed: "catalog age worst"},
		{name: "one mismatch of the catalog", change: func(o *outcome) { o.Chain.CatalogMismatches = 1 }, wantFailed: "catalog mismatches"},
		{name: "a Redis grown by over 32 MiB", change: func(o *outcome) { o.Chain.RedisUsedMemoryGrowthMiB = 32.5 }, wantFailed: "Redis used memory growth"},
		{name: "more than 5 keys left beyond the names of the run", change: func(o *outcome) { o.Chain.LineNamesKeysEnd = 6 }, wantFailed: "line names keys at the end"},
		{name: "a selection of the run without its name", change: func(o *outcome) { o.Chain.LineNamesMissing = 1 }, wantFailed: "line names missing"},
		{name: "names never asked for", change: func(o *outcome) {
			o.Chain.LineNamesMissing, o.Chain.LineSelections = -1, lineSelection{Selections: 20, Matches: 2}
		}, wantFailed: "line names missing"},
		{name: "the memory of line-service growing by 2 MiB a minute", change: func(o *outcome) { o.Chain.LineMemory.MemorySlopeMiBPerMin = 2 }, wantFailed: "line memory slope"},
		{name: "the memory of line-service over 100 MiB", change: func(o *outcome) { o.Chain.LineMemory.MemoryPeakMiB = 101 }, wantFailed: "line memory peak"},
		{name: "the goroutines of line-service growing by 2 a minute", change: func(o *outcome) { o.Chain.LineGoroutinesSlopePerMin = 2 }, wantFailed: "line goroutines slope"},
		{name: "the goroutines of line-service over 150", change: func(o *outcome) { o.Chain.LineGoroutinesPeak = 151 }, wantFailed: "line goroutines peak"},
		{name: "the memory of feed-simulator growing by 2 MiB a minute", change: func(o *outcome) { o.Chain.FeedMemory.MemorySlopeMiBPerMin = 2 }, wantFailed: "feed memory slope"},
		{name: "the memory of feed-simulator over 64 MiB", change: func(o *outcome) { o.Chain.FeedMemory.MemoryPeakMiB = 65 }, wantFailed: "feed memory peak"},
		{name: "the goroutines of feed-simulator growing by 2 a minute", change: func(o *outcome) { o.Chain.FeedGoroutinesSlopePerMin = 2 }, wantFailed: "feed goroutines slope"},
		{name: "the goroutines of feed-simulator over 50", change: func(o *outcome) { o.Chain.FeedGoroutinesPeak = 51 }, wantFailed: "feed goroutines peak"},
		// Updates excused by the close of their market, updates still on
		// their way and matches left to settle are no fault.
		{name: "updates excused and matches settling", change: func(o *outcome) {
			o.Chain.UpdatesExcused, o.Chain.UpdatesInFlight, o.Chain.CatalogSettling = 120, 30, 4
		}},
		// Refusals and ABORTED repeats are answers, not errors.
		{name: "refusals and repeats sent away while their key ran", change: func(o *outcome) {
			o.Bets.Answers["PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS"] = 5000
			o.Bets.Aborted = 700
		}},
		{
			name: "a value equal to its budget is within it",
			change: func(o *outcome) {
				o.LatencyMs = latency{P50: 5, P95: 20, P99: 50, Worst: 1000}
				o.MemorySlopeMiBPerMin, o.MemoryPeakMiB = 1, 200
				o.GoroutinesSlopePerMin, o.GoroutinesPeak = 1, 400
				o.RateShare = 0.95
				o.ReconcileAgeWorstS = 15
				o.PoolInUsePeakShare["requests"], o.PoolInUsePeakShare["worker"] = 0.9, 0.9
				o.OutboxAgeWorstS, o.ConsumerLagWorst, o.ProjectionLagWorstS = 1, 100, 5
				o.Bets.LatencyMs = latency{P50: 20, P95: 50, P99: 100, Worst: 2000}
				o.Bets.RateShare = 0.95
				o.Bets.EventLatencyMs = latency{P50: 150, P95: 300, P99: 500, Worst: 9000}
				o.PgBouncer[0].WaitWorstMs, o.PgBouncer[0].WaitPerTransactionMs = 100, 5
				o.Chain.FeedRateShare = 0.95
				o.Chain.LatencyMs = latency{P50: 50, P95: 120, P99: 200, Worst: 900}
				o.Chain.LineConsumerLagWorst, o.Chain.CatalogAgeWorstS = 100, 5
				o.Chain.LineSelectionsPeak[lineProcess], o.Chain.LineSelectionsPeak[walletProcess] = 800, 800
				o.Chain.RestoreS[lineProcess], o.Chain.RestoreS[walletProcess] = 10, 10
				o.Chain.RedisUsedMemoryGrowthMiB, o.Chain.LineNamesKeysEnd = 32, 5
				o.Chain.LineMemory.MemorySlopeMiBPerMin, o.Chain.LineMemory.MemoryPeakMiB = 1, 100
				o.Chain.LineGoroutinesSlopePerMin, o.Chain.LineGoroutinesPeak = 1, 150
				o.Chain.FeedMemory.MemorySlopeMiBPerMin, o.Chain.FeedMemory.MemoryPeakMiB = 1, 64
				o.Chain.FeedGoroutinesSlopePerMin, o.Chain.FeedGoroutinesPeak = 1, 50
				o.Chain.LineSelectionsPeak[realtimeProcess], o.Chain.RestoreS[realtimeProcess] = 800, 10
				o.Realtime.MemorySlopeMiBPerMin, o.Realtime.MemoryPeakMiB = 1, 100
				o.Realtime.GoroutinesSlopePerMin, o.Realtime.GoroutinesPeak, o.Realtime.GoroutinesEndExcess = 1, 400, 10
				o.Realtime.DeltaLatencyMs = latency{P50: 20, P95: 60, P99: 100, Worst: 900}
				o.Realtime.EventLatencyMs = latency{P50: 200, P95: 400, P99: 500, Worst: 2000}
				o.Realtime.ProjectionLagWorstS, o.Realtime.ShutdownS = 5, 10
			},
		},
		{name: "memory that shrinks is within its budget", change: func(o *outcome) { o.MemorySlopeMiBPerMin = -3 }},
		// The budgets of PgBouncer hold for every pool on its own.
		{name: "a client of the requests waited over 100 ms in PgBouncer", change: func(o *outcome) { o.PgBouncer[0].WaitWorstMs = 100.5 }, wantFailed: "PgBouncer wait worst wallet/wallet"},
		{name: "a client of the background waited over 100 ms in PgBouncer", change: func(o *outcome) { o.PgBouncer[1].WaitWorstMs = 250 }, wantFailed: "PgBouncer wait worst wallet_worker/wallet"},
		{name: "the transactions of the background waited over 5 ms each", change: func(o *outcome) { o.PgBouncer[1].WaitPerTransactionMs = 5.2 }, wantFailed: "PgBouncer wait per transaction wallet_worker/wallet"},
		// Clients that waited a moment and were served are no fault.
		{name: "clients waiting in PgBouncer for a moment", change: func(o *outcome) { o.PgBouncer[1].WaitingPeak = 12 }},
		// A dead letter of any consumer fails the run, under its group.
		{name: "a dead letter of the consumer of the feed", change: func(o *outcome) { o.DeadLetters[lineGroup] = 1 }, wantFailed: "dead letters line"},
		{name: "a dead letter of the reader of the line", change: func(o *outcome) { o.DeadLetters[walletLineGroup] = 2 }, wantFailed: "dead letters wallet-line"},
		{name: "a dead letter of the consumer of the players", change: func(o *outcome) { o.DeadLetters[walletPlayersGroup] = 1 }, wantFailed: "dead letters wallet-player"},
		// BFF, RM-0007.
		{name: "a 429 to a player of the scenario", change: func(o *outcome) { o.Bets.RateLimitedUnexpected = 1 }, wantFailed: "rate limited unexpected"},
		{name: "BFF over its memory", change: func(o *outcome) { o.BFF.MemoryPeakMiB = 151 }, wantFailed: "BFF memory peak"},
		{name: "BFF whose memory grows", change: func(o *outcome) { o.BFF.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "BFF memory slope"},
		{name: "BFF over its goroutines", change: func(o *outcome) { o.BFF.GoroutinesPeak = 301 }, wantFailed: "BFF goroutines peak"},
		{name: "BFF whose goroutines grow", change: func(o *outcome) { o.BFF.GoroutinesSlopePerMin = 2 }, wantFailed: "BFF goroutines slope"},
		{name: "a stall of the watchdog of BFF", change: func(o *outcome) { o.BFF.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		// BFF's Redis pool is judged by its wait, as the background is.
		{name: "BFF's Redis pool full in a sample without a wait", change: func(o *outcome) { o.PoolInUsePeakShare[bffRedisPool] = 1 }},
		{name: "BFF's Redis pool waited over its budget", change: func(o *outcome) { o.BFF.RedisPoolWaits, o.BFF.RedisPoolWaitS = 40, 1.5 }, wantFailed: "BFF Redis pool wait"},
		{name: "a request the limit let through, Redis away", change: func(o *outcome) { o.BFF.RateLimitFailures = 1 }, wantFailed: "BFF rate limit failures"},
		{name: "a request that found no connection of the pool in time", change: func(o *outcome) { o.BFF.RedisPoolTimeouts = 1 }, wantFailed: "BFF Redis pool timeouts"},
		// realtime-service, RM-0008.
		{name: "realtime whose memory grows", change: func(o *outcome) { o.Realtime.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "realtime memory slope"},
		{name: "realtime over its memory", change: func(o *outcome) { o.Realtime.MemoryPeakMiB = 101 }, wantFailed: "realtime memory peak"},
		{name: "realtime whose goroutines grow", change: func(o *outcome) { o.Realtime.GoroutinesSlopePerMin = 2 }, wantFailed: "realtime goroutines slope"},
		{name: "realtime over its goroutines", change: func(o *outcome) { o.Realtime.GoroutinesPeak = 401 }, wantFailed: "realtime goroutines peak"},
		{name: "a goroutine of a connection left behind", change: func(o *outcome) { o.Realtime.GoroutinesEndExcess = 11 }, wantFailed: "realtime goroutines end excess"},
		{name: "a connection still counted once the clients have gone", change: func(o *outcome) { o.Realtime.ConnectionsEnd = 1 }, wantFailed: "realtime connections end"},
		{name: "deltas slower than 20 ms at p50", change: func(o *outcome) { o.Realtime.DeltaLatencyMs.P50 = 21 }, wantFailed: "realtime delta p50"},
		{name: "deltas slower than 100 ms at p99", change: func(o *outcome) { o.Realtime.DeltaLatencyMs.P99 = 101 }, wantFailed: "realtime delta p99"},
		{name: "events slower than 500 ms at p99", change: func(o *outcome) { o.Realtime.EventLatencyMs.P99 = 501 }, wantFailed: "realtime event p99"},
		{name: "an event a connected player missed", change: func(o *outcome) { o.Realtime.EventsMissed = 1 }, wantFailed: "realtime events missed"},
		{name: "a delta out of order", change: func(o *outcome) { o.Realtime.SeqViolations = 1 }, wantFailed: "realtime seq violations"},
		{name: "a connection the service closed for no reason", change: func(o *outcome) { o.Realtime.UnexpectedCloses = 1 }, wantFailed: "realtime unexpected closes"},
		{name: "a personal event a guest got", change: func(o *outcome) { o.Realtime.GuestPersonalEvents = 1 }, wantFailed: "realtime guest personal events"},
		{name: "a message of Kafka realtime passed by", change: func(o *outcome) { o.Realtime.MessagesSkipped = 1 }, wantFailed: "realtime messages skipped"},
		{name: "the line of realtime over 5 s behind", change: func(o *outcome) { o.Realtime.ProjectionLagWorstS = 5.5 }, wantFailed: "realtime projection lag worst"},
		{name: "a stop of realtime over 10 s", change: func(o *outcome) { o.Realtime.ShutdownS = 10.5 }, wantFailed: "realtime shutdown"},
		{name: "a stall of the watchdog of realtime", change: func(o *outcome) { o.Realtime.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "the line of realtime over 800 selections", change: func(o *outcome) { o.Chain.LineSelectionsPeak[realtimeProcess] = 801 }, wantFailed: "line selections peak realtime-service"},
		{name: "realtime took over 10 s to read its line back", change: func(o *outcome) { o.Chain.RestoreS[realtimeProcess] = 11 }, wantFailed: "restore realtime-service"},
		// Events excused for a player without a connection are no fault.
		{name: "events excused", change: func(o *outcome) { o.Realtime.EventsExcused = 40 }},
		// settlement-service and the settlement of the bets, RM-0009.
		{name: "settlement whose memory grows", change: func(o *outcome) { o.Settlement.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "settlement memory slope"},
		{name: "settlement over its memory", change: func(o *outcome) { o.Settlement.MemoryPeakMiB = 101 }, wantFailed: "settlement memory peak"},
		{name: "settlement whose goroutines grow", change: func(o *outcome) { o.Settlement.GoroutinesSlopePerMin = 2 }, wantFailed: "settlement goroutines slope"},
		{name: "settlement over its goroutines", change: func(o *outcome) { o.Settlement.GoroutinesPeak = 301 }, wantFailed: "settlement goroutines peak"},
		{name: "settlements slower than 500 ms at p50", change: func(o *outcome) { o.Settlement.LatencyMs.P50 = 501 }, wantFailed: "settlement p50"},
		{name: "settlements slower than 2 s at p99", change: func(o *outcome) { o.Settlement.LatencyMs.P99 = 2001 }, wantFailed: "settlement p99"},
		{name: "a job left unfinished: a bet not at the latest version", change: func(o *outcome) { o.Settlement.UnsettledEnd = 1 }, wantFailed: "settlement unsettled at the end"},
		{name: "a resettlement that moved the delta instead of reaching its target", change: func(o *outcome) { o.Settlement.MoneyMismatches = 1 }, wantFailed: "settlement money mismatches"},
		{name: "an older version applied after a newer one", change: func(o *outcome) { o.Settlement.StaleApplied = 1 }, wantFailed: "settlement stale applied"},
		{name: "a settlement that waited in the outbox for over 1 s", change: func(o *outcome) { o.Settlement.OutboxAgeWorstS = 1.1 }, wantFailed: "settlement outbox age worst"},
		{name: "the results over 100 messages behind", change: func(o *outcome) { o.Settlement.ConsumerLagWorst[settlementResultsGroup] = 101 }, wantFailed: "settlement consumer lag worst settlement-results"},
		{name: "the projection of the bets over 100 messages behind", change: func(o *outcome) { o.Settlement.ConsumerLagWorst[settlementBetsGroup] = 101 }, wantFailed: "settlement consumer lag worst settlement-bets"},
		{name: "the consumer of the settlements over 100 messages behind", change: func(o *outcome) { o.Settlement.ConsumerLagWorst[walletSettlementGroup] = 101 }, wantFailed: "settlement consumer lag worst wallet-settlement"},
		{name: "a stall of the watchdog of settlement", change: func(o *outcome) { o.Settlement.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "the pool of settlement-service over its share", change: func(o *outcome) { o.PoolInUsePeakShare[settlementPool] = 0.95 }, wantFailed: "pool in use peak settlement-service"},
		{name: "the pool of the settlements of wallet-service over its share", change: func(o *outcome) { o.PoolInUsePeakShare["settlement"] = 1 }, wantFailed: "pool in use peak settlement"},
		{name: "a dead letter of the results", change: func(o *outcome) { o.DeadLetters[settlementResultsGroup] = 1 }, wantFailed: "dead letters settlement-results"},
		{name: "a dead letter of the projection of the bets", change: func(o *outcome) { o.DeadLetters[settlementBetsGroup] = 1 }, wantFailed: "dead letters settlement-bets"},
		{name: "a dead letter of the consumer of the settlements", change: func(o *outcome) { o.DeadLetters[walletSettlementGroup] = 1 }, wantFailed: "dead letters wallet-settlement"},
		{
			name: "settlement values equal to their budgets are within them",
			change: func(o *outcome) {
				o.Settlement.MemorySlopeMiBPerMin, o.Settlement.MemoryPeakMiB = 1, 100
				o.Settlement.GoroutinesSlopePerMin, o.Settlement.GoroutinesPeak = 1, 300
				o.Settlement.LatencyMs = latency{P50: 500, P95: 1000, P99: 2000, Worst: 9000}
				o.Settlement.OutboxAgeWorstS = 1
				for group := range o.Settlement.ConsumerLagWorst {
					o.Settlement.ConsumerLagWorst[group] = 100
				}
			},
		},
	}

	b := soakOfFiveMinutes().Budgets
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured := within
			measured.PoolInUsePeakShare = map[string]float64{"requests": 0.3, "worker": 0.5, "settlement": 0.5, bffRedisPool: 0.25, settlementPool: 0.3}
			measured.PoolAcquireWaits = map[string]float64{"requests": 2, "worker": 3, "settlement": 2}
			measured.PoolAcquireWaitS = map[string]float64{"requests": 0.01, "worker": 0.2, "settlement": 0.01}
			measured.BFF = &bffOutcome{MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 40, GoroutinesSlopePerMin: 0, GoroutinesPeak: 30, RedisPoolPeakShare: 0.25}
			bets := betsWithin
			bets.Answers = map[string]int{"accepted": 9000}
			measured.Bets = &bets
			chain := chainWithin
			chain.LineSelectionsPeak = maps.Clone(chainWithin.LineSelectionsPeak)
			chain.RestoreS = maps.Clone(chainWithin.RestoreS)
			measured.Chain = &chain
			measured.PgBouncer = slices.Clone(poolsWithin)
			measured.DeadLetters = map[string]float64{
				lineGroup: 0, walletLineGroup: 0, walletPlayersGroup: 0,
				walletSettlementGroup: 0, settlementResultsGroup: 0, settlementBetsGroup: 0,
			}
			realtime := realtimeWithin
			measured.Realtime = &realtime
			settlement := settlementWithin
			settlement.ConsumerLagWorst = map[string]float64{settlementResultsGroup: 2, settlementBetsGroup: 5, walletSettlementGroup: 3}
			measured.Settlement = &settlement
			tt.change(&measured)
			checks := judge(b, measured)
			if len(checks) != 110 {
				t.Fatalf("judge made %d checks, want 110: 88 single-check budgets, the background's and BFF's Redis pool waits among them; "+
					"3 pool shares, wallet-service's requests and settlement pools and settlement-service's; 2 for each PgBouncer pool; "+
					"3 line copies; 3 services that read the line back; 6 consumer groups; 3 settlement groups", len(checks))
			}
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q", got, tt.wantFailed)
			}
			if allPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", allPass(checks), failed(checks))
			}
		})
	}
}

// pool_in_use_share skips the two pools judged by their wait, by name, and
// still judges every other pool a run follows.
func TestJudge_poolShare(t *testing.T) {
	tests := []struct {
		pool   string
		judged bool
	}{
		{pool: "requests", judged: true},
		{pool: "settlement", judged: true},
		{pool: settlementPool, judged: true},
		{pool: workerPool},
		{pool: bffRedisPool},
	}
	for _, tt := range tests {
		t.Run(tt.pool, func(t *testing.T) {
			full := outcome{PoolInUsePeakShare: map[string]float64{tt.pool: 1}}
			checks := judge(budgets{PoolInUseShare: value(0.9)}, full)
			want := ""
			if tt.judged {
				want = "pool in use peak " + tt.pool
			}
			if got := failed(checks); got != want {
				t.Errorf("failed checks = %q, want %q", got, want)
			}
		})
	}
}

// The smoke profile has a budget on errors only: nothing else is checked,
// however bad it looks.
func TestJudgeChecksOnlyTheBudgetsThatAreSet(t *testing.T) {
	measured := outcome{LatencyMs: latency{P50: 900, Worst: 4000}, MemoryPeakMiB: 5000, RateShare: 0.1}

	checks := judge(budgets{Errors: value(0)}, measured)
	if len(checks) != 1 || checks[0].Name != "errors" || !checks[0].Pass {
		t.Fatalf("checks = %+v, want one passed check of the errors", checks)
	}

	measured.Errors = 2
	if checks := judge(budgets{Errors: value(0)}, measured); allPass(checks) {
		t.Errorf("two errors passed a budget of none: %+v", checks)
	}
}

func TestMeasure(t *testing.T) {
	p := soakOfFiveMinutes()
	steady := fiveMinutesOfSamples(flat(120), flat(60))
	steadyChain := fiveMinutesOfChainSamples(flat(50), flat(30))

	t.Run("rate is the requests over the length of the run", func(t *testing.T) {
		summary := healthySummary()
		summary.Requests = 27000
		measured, err := measure(p, summary, steady, healthyBets(), healthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if !near(measured.RatePerSecond, 90) || !near(measured.RateShare, 0.9) {
			t.Errorf("rate = %v per second, share %v; want 90 and 0.9", measured.RatePerSecond, measured.RateShare)
		}
	})

	t.Run("the bets: every first call of a key that ended, over the length of the run", func(t *testing.T) {
		bets := healthyBets()
		bets.Bets = 13500
		measured, err := measure(p, healthySummary(), steady, bets, healthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if got := measured.Bets; got == nil || !near(got.RatePerSecond, 45) || !near(got.RateShare, 0.9) {
			t.Errorf("bets %+v, want 45 per second, share 0.9", got)
		}
	})

	t.Run("a profile without bets has no outcome of bets", func(t *testing.T) {
		measured, err := measure(p, healthySummary(), steady, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.Bets != nil {
			t.Errorf("bets = %+v, want none", measured.Bets)
		}
	})

	t.Run("a profile without a feed has no outcome of the chain", func(t *testing.T) {
		measured, err := measure(p, healthySummary(), steady, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.Chain != nil {
			t.Errorf("chain = %+v, want none", measured.Chain)
		}
	})

	t.Run("the state of the chain is the worst of all the samples", func(t *testing.T) {
		chainSamples := fiveMinutesOfChainSamples(flat(50), flat(30))
		// One bad sample each, the first of them in the part of the run a
		// slope leaves to the warm-up: a peak counts whenever it shows.
		chainSamples[3].Line.Selections = 900
		chainSamples[30].Line.ConsumerLag = 250
		chainSamples[40].CatalogAge = 9 * time.Second
		chainSamples[50].RedisUsedMemoryBytes = 40 * bytesInMiB
		chainSamples[51].Line.WatchdogStalls = 1
		chainSamples[52].Feed.WatchdogStalls = 2
		chainSamples[53].Feed.Goroutines = 60
		samples := fiveMinutesOfSamples(flat(120), flat(60))
		samples[10].LineSelections = 1000
		measured, err := measure(p, healthySummary(), samples, healthyBets(), healthyChain(), chainSamples, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		chain := measured.Chain
		if chain.LineSelectionsPeak[lineProcess] != 900 || chain.LineSelectionsPeak[walletProcess] != 1000 ||
			chain.LineConsumerLagWorst != 250 || chain.CatalogAgeWorstS != 9 ||
			!near(chain.RedisUsedMemoryPeakMiB, 40) || chain.LineWatchdogStalls != 1 || chain.FeedWatchdogStalls != 2 {
			t.Errorf("chain = %+v, want 900 and 1000 selections, a lag of 250, a catalog of 9 s, 40 MiB of Redis and 1 and 2 stalls", chain)
		}
		want := "watchdog stalls, line consumer lag worst, line selections peak line-service, line selections peak wallet-service, catalog age worst, Redis used memory growth, feed goroutines peak"
		if got := failed(judge(p.Budgets, measured)); got != want {
			t.Errorf("failed checks = %q, want %q", got, want)
		}
	})

	t.Run("a dead letter of any consumer reaches the verdict under its group", func(t *testing.T) {
		samples := fiveMinutesOfSamples(flat(120), flat(60))
		chainSamples := fiveMinutesOfChainSamples(flat(50), flat(30))
		// A counter only grows; one sample that shows it is enough.
		samples[20].DeadLetters = map[string]float64{walletLineGroup: 1}
		chainSamples[25].Line.DeadLetters = 2
		measured, err := measure(p, healthySummary(), samples, healthyBets(), healthyChain(), chainSamples, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		want := map[string]float64{lineGroup: 2, walletLineGroup: 1, walletPlayersGroup: 0}
		if !maps.Equal(measured.DeadLetters, want) {
			t.Errorf("dead letters = %v, want %v", measured.DeadLetters, want)
		}
		if got := failed(judge(p.Budgets, measured)); got != "dead letters line, dead letters wallet-line" {
			t.Errorf("failed checks = %q, want the dead letters of line and of wallet-line", got)
		}
	})

	t.Run("the state of the service is the worst of all the samples", func(t *testing.T) {
		samples := fiveMinutesOfSamples(flat(120), flat(60))
		// One bad sample each, the first of them in the part of the run a
		// slope leaves to the warm-up: a violation counts whenever it shows.
		samples[3].Violations = 2
		samples[30].ReconcileAge = 42 * time.Second
		samples[50].Pools = map[string]poolUse{"requests": {Acquired: 9, Max: 10}, "worker": {Acquired: 4, Max: 4}}
		samples[51].OutboxAge = 3 * time.Second
		samples[52].ConsumerLag = 250
		samples[53].ProjectionLag = 6 * time.Second
		measured, err := measure(p, healthySummary(), samples, healthyBets(), healthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.InvariantViolations != 2 || measured.ReconcileAgeWorstS != 42 ||
			!near(measured.PoolInUsePeakShare["requests"], 0.9) || !near(measured.PoolInUsePeakShare["worker"], 1) {
			t.Errorf("violations %v, oldest check %v s, pools in use %v; want 2, 42, 0.9 and 1",
				measured.InvariantViolations, measured.ReconcileAgeWorstS, measured.PoolInUsePeakShare)
		}
		// The background full in a sample is no failure: it is judged by
		// its wait (C-0011).
		want := "invariant violations, reconcile age worst, outbox age worst, consumer lag worst, projection lag worst"
		if got := failed(judge(p.Budgets, measured)); got != want {
			t.Errorf("failed checks = %q, want %q", got, want)
		}
	})

	t.Run("the wait of a pool is the one of the run, and a starved background fails", func(t *testing.T) {
		samples := fiveMinutesOfSamples(flat(120), flat(60))
		// The counters run from the start of the service: what the pool
		// waited before the first sample, while the service opened its
		// connections, is not the run's.
		for i := range samples {
			samples[i].Pools = map[string]poolUse{
				"requests":   {Acquired: 1, Max: 10, Waits: 2, WaitSeconds: 0.005},
				"worker":     {Acquired: 4, Max: 4, Waits: 3 + float64(i)*20, WaitSeconds: 0.5 + float64(i)*0.05},
				"settlement": {Acquired: 1, Max: 4, Waits: 2, WaitSeconds: 0.005},
			}
		}
		measured, err := measure(p, healthySummary(), samples, healthyBets(), healthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		last := float64(len(samples) - 1)
		if !near(measured.PoolAcquireWaitS["worker"], last*0.05) || measured.PoolAcquireWaits["worker"] != last*20 ||
			measured.PoolAcquireWaitS["requests"] != 0 {
			t.Errorf("waits over the run %v, %v s; want %v waits and %v s of the background, none of the requests",
				measured.PoolAcquireWaits, measured.PoolAcquireWaitS, last*20, last*0.05)
		}
		if got := failed(judge(p.Budgets, measured)); got != "worker pool acquire wait" {
			t.Errorf("failed checks = %q, want the wait of the background, and not its share in use", got)
		}
	})

	failures := []struct {
		name         string
		requests     int
		samples      []sample
		bets         *betsOutcome
		chain        *chainOutcome
		chainSamples []chainSample
	}{
		{name: "a load that sent nothing cannot pass", requests: 0, samples: steady, bets: healthyBets(), chain: healthyChain(), chainSamples: steadyChain},
		{name: "no samples", requests: 30000, samples: nil, bets: healthyBets(), chain: healthyChain(), chainSamples: steadyChain},
		{name: "one sample in the judged part", requests: 30000, samples: steady[:21], bets: healthyBets(), chain: healthyChain(), chainSamples: steadyChain}, // 0 s ... 100 s
		{name: "samples of the first third only", requests: 30000, samples: steady[:10], bets: healthyBets(), chain: healthyChain(), chainSamples: steadyChain},
		// Like a load that sent nothing: no bet, no error, no latency.
		{name: "bets of which none ended cannot pass", requests: 30000, samples: steady, bets: &betsOutcome{Dropped: 15000}, chain: healthyChain(), chainSamples: steadyChain},
		// A chain whose samples cannot tell a slope either.
		{name: "no samples of the chain", requests: 30000, samples: steady, bets: healthyBets(), chain: healthyChain(), chainSamples: nil},
		{name: "samples of the chain of the first third only", requests: 30000, samples: steady, bets: healthyBets(), chain: healthyChain(), chainSamples: steadyChain[:10]},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			summary := healthySummary()
			summary.Requests = tt.requests
			if measured, err := measure(p, summary, tt.samples, tt.bets, tt.chain, tt.chainSamples, nil, nil); err == nil {
				t.Errorf("measure = %+v, want an error", measured)
			}
		})
	}
}

func TestPercentiles(t *testing.T) {
	ms := func(values ...int) []time.Duration {
		durations := make([]time.Duration, len(values))
		for i, value := range values {
			durations[i] = time.Duration(value) * time.Millisecond
		}
		return durations
	}
	// 1 ms to 100 ms, one of each, in no order.
	var hundred []time.Duration
	for i := range 100 {
		hundred = append(hundred, time.Duration((i*37)%100+1)*time.Millisecond)
	}

	tests := []struct {
		name      string
		durations []time.Duration
		want      latency
	}{
		{name: "none", durations: nil, want: latency{}},
		{name: "one", durations: ms(7), want: latency{P50: 7, P95: 7, P99: 7, Worst: 7}},
		{name: "two", durations: ms(9, 1), want: latency{P50: 1, P95: 9, P99: 9, Worst: 9}},
		{name: "a hundred", durations: hundred, want: latency{P50: 50, P95: 95, P99: 99, Worst: 100}},
		{name: "one slow among many", durations: append(ms(500), make([]time.Duration, 999)...), want: latency{Worst: 500}},
		{name: "parts of a millisecond", durations: []time.Duration{1500 * time.Microsecond}, want: latency{P50: 1.5, P95: 1.5, P99: 1.5, Worst: 1.5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := append([]time.Duration(nil), tt.durations...)
			if got := percentiles(tt.durations); got != tt.want {
				t.Errorf("percentiles = %+v, want %+v", got, tt.want)
			}
			for i := range before {
				if tt.durations[i] != before[i] {
					t.Fatal("percentiles changed the order of the durations it was given")
				}
			}
		})
	}
}

// The age of the last successful check of the ledger, as a sample sees it.
func TestReconcileAge(t *testing.T) {
	serviceStarted := time.Unix(1_796_860_000, 0)
	unix := func(at time.Time) float64 { return float64(at.UnixNano()) / float64(time.Second) }

	tests := []struct {
		name        string
		now         time.Time
		lastSuccess float64
		want        time.Duration
	}{
		{
			name:        "a check two seconds ago",
			now:         serviceStarted.Add(60 * time.Second),
			lastSuccess: unix(serviceStarted.Add(58 * time.Second)),
			want:        2 * time.Second,
		},
		{
			// No check has succeeded: the age is that of the service, and
			// grows with the run.
			name:        "a service that has not checked yet",
			now:         serviceStarted.Add(300 * time.Millisecond),
			lastSuccess: 0,
			want:        300 * time.Millisecond,
		},
		{
			name:        "a service that never checks",
			now:         serviceStarted.Add(5 * time.Minute),
			lastSuccess: 0,
			want:        5 * time.Minute,
		},
		{
			// The clock of the sample read a moment before the check ended.
			name:        "a check later than the sample",
			now:         serviceStarted.Add(10 * time.Second),
			lastSuccess: unix(serviceStarted.Add(10*time.Second + time.Millisecond)),
			want:        0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileAge(tt.now, tt.lastSuccess, serviceStarted)
			// The metric is a float64 of seconds: a Unix time of today keeps
			// less than a microsecond of it.
			if difference := (got - tt.want).Abs(); difference > time.Microsecond {
				t.Errorf("reconcileAge = %s, want %s", got, tt.want)
			}
		})
	}
}
