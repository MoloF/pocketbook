package verdict

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// failed lists the names of the checks that did not pass.
func failed(checks []Check) string {
	var names []string
	for _, c := range checks {
		if !c.Pass {
			names = append(names, c.Name)
		}
	}
	return strings.Join(names, ", ")
}

// The verdict on memory and on goroutines is taken over the last two thirds
// of the run, and one brief dip does not change it.
func TestJudge_growth(t *testing.T) {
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
			rssMiB:     measuretest.Flat(120),
			goroutines: measuretest.Flat(60),
		},
		{
			name:       "memory growing by 2 MiB a minute exceeds the budget of 1",
			rssMiB:     measuretest.Growing(40, 2),
			goroutines: measuretest.Flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "memory growing by half a MiB a minute stays within the budget",
			rssMiB:     measuretest.Growing(40, 0.5),
			goroutines: measuretest.Flat(60),
		},
		{
			name:       "flat memory with a dip at the start of the judged part still passes",
			rssMiB:     withBump(measuretest.Flat(120), 100*time.Second, -100),
			goroutines: measuretest.Flat(60),
		},
		{
			name:       "flat memory with a dip in the middle still passes",
			rssMiB:     withBump(measuretest.Flat(120), 200*time.Second, -100),
			goroutines: measuretest.Flat(60),
		},
		{
			name:       "flat memory with a dip in the last sample still passes",
			rssMiB:     withBump(measuretest.Flat(120), 300*time.Second, -100),
			goroutines: measuretest.Flat(60),
		},
		{
			name:       "growing memory with a dip in the last sample still fails",
			rssMiB:     withBump(measuretest.Growing(40, 2), 300*time.Second, -100),
			goroutines: measuretest.Flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "growing memory with a dip at the start of the judged part still fails",
			rssMiB:     withBump(measuretest.Growing(40, 2), 100*time.Second, -100),
			goroutines: measuretest.Flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "warm-up growth in the first third is not judged",
			rssMiB:     thenFlat(measuretest.Growing(20, 30)),
			goroutines: thenFlat(measuretest.Growing(10, 30)),
		},
		{
			name:       "growth that starts after the first third is judged",
			rssMiB:     flatThen(measuretest.Growing(40, 2)),
			goroutines: measuretest.Flat(60),
			wantFailed: "memory slope",
		},
		{
			name:       "goroutines growing by 2 a minute exceed the budget of 1",
			rssMiB:     measuretest.Flat(120),
			goroutines: measuretest.Growing(60, 2),
			wantFailed: "goroutines slope",
		},
		{
			name:       "a peak of the first third counts",
			rssMiB:     withBump(measuretest.Flat(120), 10*time.Second, 100),
			goroutines: withBump(measuretest.Flat(60), 10*time.Second, 400),
			wantFailed: "memory peak, goroutines peak",
		},
	}

	p := measuretest.SoakOfFiveMinutes()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), measuretest.FiveMinutesOfSamples(tt.rssMiB, tt.goroutines), measuretest.HealthyBets(), measuretest.HealthyChain(), measuretest.FiveMinutesOfChainSamples(measuretest.Flat(50), measuretest.Flat(30)), nil, nil)
			if err != nil {
				t.Fatalf("measure: %v", err)
			}
			checks := Judge(p.Budgets, measured)
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q (RSS slope %v MiB/min, goroutines slope %v per minute)",
					got, tt.wantFailed, measured.MemorySlopeMiBPerMin, measured.GoroutinesSlopePerMin)
			}
			if AllPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", AllPass(checks), failed(checks))
			}
		})
	}
}

// A budget that is exceeded fails the run, each budget on its own.
func TestJudge(t *testing.T) {
	within := measure.Outcome{
		Requests:              30000,
		RatePerSecond:         100,
		RateShare:             1,
		LatencyMs:             measure.Latency{P50: 0.5, P95: 1, P99: 2, Worst: 20},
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
	poolsWithin := []measure.PoolOutcome{
		{PoolKey: measure.PoolKey{Database: "wallet", User: "wallet"}, WaitWorstMs: 0.3, WaitPerTransactionMs: 0.01},
		{PoolKey: measure.PoolKey{Database: "wallet_worker", User: "wallet"}, WaitWorstMs: 4, WaitingPeak: 2, WaitPerTransactionMs: 0.2},
	}
	betsWithin := *measuretest.HealthyBets()
	betsWithin.RatePerSecond, betsWithin.RateShare = 50, 1
	// The chain of the feed: what the records and the samples of a healthy
	// run come to.
	chainWithin := *measuretest.HealthyChain()
	chainWithin.LineConsumerLagWorst, chainWithin.CatalogAgeWorstS = 4, 1.2
	chainWithin.RedisUsedMemoryPeakMiB, chainWithin.RedisUsedMemoryGrowthMiB, chainWithin.LineNamesKeysEnd = 8, 0.4, 2
	chainWithin.LineMemory.MemorySlopeMiBPerMin, chainWithin.LineMemory.MemoryPeakMiB = 0.1, 45
	chainWithin.LineGoroutinesSlopePerMin, chainWithin.LineGoroutinesPeak = 0, 40
	chainWithin.FeedMemory.MemorySlopeMiBPerMin, chainWithin.FeedMemory.MemoryPeakMiB = 0.1, 22
	chainWithin.FeedGoroutinesSlopePerMin, chainWithin.FeedGoroutinesPeak = 0, 20
	realtimeWithin := *measuretest.HealthyRealtime()
	realtimeWithin.MemorySlopeMiBPerMin, realtimeWithin.MemoryPeakMiB = 0.1, 25
	realtimeWithin.GoroutinesSlopePerMin, realtimeWithin.GoroutinesPeak = 0, 230
	realtimeWithin.ProjectionLagWorstS = 0.2
	settlementWithin := *measuretest.HealthySettlement()
	settlementWithin.MemorySlopeMiBPerMin, settlementWithin.MemoryPeakMiB = 0.1, 30
	settlementWithin.GoroutinesSlopePerMin, settlementWithin.GoroutinesPeak = 0, 150
	settlementWithin.OutboxAgeWorstS, settlementWithin.PoolPeakShare = 0.2, 0.3

	tests := []struct {
		name       string
		change     func(*measure.Outcome)
		wantFailed string
	}{
		{name: "everything within the budgets", change: func(*measure.Outcome) {}},
		{name: "p50 over 5 ms", change: func(o *measure.Outcome) { o.LatencyMs.P50 = 5.1 }, wantFailed: "latency p50"},
		{name: "p95 over 20 ms", change: func(o *measure.Outcome) { o.LatencyMs.P95 = 21 }, wantFailed: "latency p95"},
		{name: "p99 over 50 ms", change: func(o *measure.Outcome) { o.LatencyMs.P99 = 51 }, wantFailed: "latency p99"},
		{name: "worst over 1 s", change: func(o *measure.Outcome) { o.LatencyMs.Worst = 1001 }, wantFailed: "latency worst"},
		{name: "one error", change: func(o *measure.Outcome) { o.Errors = 1 }, wantFailed: "errors"},
		{name: "one hang is an error too", change: func(o *measure.Outcome) { o.Errors, o.Hangs = 1, 1 }, wantFailed: "errors, hangs"},
		{name: "RSS slope over 1 MiB a minute", change: func(o *measure.Outcome) { o.MemorySlopeMiBPerMin = 1.01 }, wantFailed: "memory slope"},
		{name: "RSS peak over 200 MiB", change: func(o *measure.Outcome) { o.MemoryPeakMiB = 201 }, wantFailed: "memory peak"},
		{name: "goroutine slope over 1 a minute", change: func(o *measure.Outcome) { o.GoroutinesSlopePerMin = 1.5 }, wantFailed: "goroutines slope"},
		{name: "goroutine peak over 400", change: func(o *measure.Outcome) { o.GoroutinesPeak = 401 }, wantFailed: "goroutines peak"},
		{name: "rate under 95% of the target", change: func(o *measure.Outcome) { o.RateShare = 0.94 }, wantFailed: "rate"},
		{name: "one violation of the invariants in one sample", change: func(o *measure.Outcome) { o.InvariantViolations = 1 }, wantFailed: "invariant violations"},
		{name: "a ledger check a little over 15 s old", change: func(o *measure.Outcome) { o.ReconcileAgeWorstS = 15.1 }, wantFailed: "reconcile age worst"},
		// The budget of the pools holds for each pool of the service.
		{name: "the requests over 90% of their pool", change: func(o *measure.Outcome) { o.PoolInUsePeakShare["requests"] = 0.91 }, wantFailed: "pool in use peak requests"},
		// The background is judged by its wait: full in a sample with no
		// wait is the pool at work, a wait over the run is a pool that
		// starves.
		{name: "the background full in a sample without a wait", change: func(o *measure.Outcome) { o.PoolInUsePeakShare["worker"] = 1 }},
		{name: "the background waited over its budget", change: func(o *measure.Outcome) { o.PoolAcquireWaitS["worker"] = 1.5 }, wantFailed: "worker pool acquire wait"},
		{name: "one stall of the watchdog of the service", change: func(o *measure.Outcome) { o.ServiceWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		// One budget over the watchdogs of all three processes.
		{name: "one stall of the watchdog of line-service", change: func(o *measure.Outcome) { o.Chain.LineWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "one stall of the watchdog of feed-simulator", change: func(o *measure.Outcome) { o.Chain.FeedWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "an event that waited in the outbox for over 1 s", change: func(o *measure.Outcome) { o.OutboxAgeWorstS = 1.1 }, wantFailed: "outbox age worst"},
		{name: "a consumer over 100 messages behind", change: func(o *measure.Outcome) { o.ConsumerLagWorst = 101 }, wantFailed: "consumer lag worst"},
		{name: "a line over 5 s behind", change: func(o *measure.Outcome) { o.ProjectionLagWorstS = 5.5 }, wantFailed: "projection lag worst"},
		{name: "bet p50 over 20 ms", change: func(o *measure.Outcome) { o.Bets.LatencyMs.P50 = 21 }, wantFailed: "bet p50"},
		{name: "bet p95 over 50 ms", change: func(o *measure.Outcome) { o.Bets.LatencyMs.P95 = 51 }, wantFailed: "bet p95"},
		{name: "bet p99 over 100 ms", change: func(o *measure.Outcome) { o.Bets.LatencyMs.P99 = 101 }, wantFailed: "bet p99"},
		{name: "bet worst over 2 s", change: func(o *measure.Outcome) { o.Bets.LatencyMs.Worst = 2001 }, wantFailed: "bet worst"},
		{name: "one failed call", change: func(o *measure.Outcome) { o.Bets.Errors = 1 }, wantFailed: "bet errors"},
		{name: "bets under 95% of the target", change: func(o *measure.Outcome) { o.Bets.RateShare = 0.94 }, wantFailed: "bet rate"},
		{name: "one key with two answers", change: func(o *measure.Outcome) { o.Bets.IdempotencyViolations = 1 }, wantFailed: "idempotency violations"},
		{name: "one lost event", change: func(o *measure.Outcome) { o.Bets.EventsLost = 1 }, wantFailed: "events lost"},
		{name: "one effect twice", change: func(o *measure.Outcome) { o.Bets.EventsDuplicateEffects = 1 }, wantFailed: "duplicate effects"},
		{name: "event p50 over 150 ms", change: func(o *measure.Outcome) { o.Bets.EventLatencyMs.P50 = 151 }, wantFailed: "event p50"},
		{name: "event p99 over 500 ms", change: func(o *measure.Outcome) { o.Bets.EventLatencyMs.P99 = 501 }, wantFailed: "event p99"},
		{name: "the feed under 95% of the target", change: func(o *measure.Outcome) { o.Chain.FeedRateShare = 0.94 }, wantFailed: "feed rate"},
		{name: "line p50 over 50 ms", change: func(o *measure.Outcome) { o.Chain.LatencyMs.P50 = 51 }, wantFailed: "line latency p50"},
		{name: "line p99 over 200 ms", change: func(o *measure.Outcome) { o.Chain.LatencyMs.P99 = 201 }, wantFailed: "line latency p99"},
		{name: "one update of the feed that reached no state of the line", change: func(o *measure.Outcome) { o.Chain.UpdatesLost = 1 }, wantFailed: "line updates lost"},
		{name: "one version of the line that did not count up", change: func(o *measure.Outcome) { o.Chain.VersionRegressions = 1 }, wantFailed: "line version regressions"},
		{name: "the consumer of the feed over 100 messages behind", change: func(o *measure.Outcome) { o.Chain.LineConsumerLagWorst = 101 }, wantFailed: "line consumer lag worst"},
		// The budget of the selections holds for each copy of the line.
		{name: "the line of line-service over 800 selections", change: func(o *measure.Outcome) { o.Chain.LineSelectionsPeak[measure.LineProcess] = 801 }, wantFailed: "line selections peak line-service"},
		{name: "the line of wallet-service over 800 selections", change: func(o *measure.Outcome) { o.Chain.LineSelectionsPeak[measure.WalletProcess] = 900 }, wantFailed: "line selections peak wallet-service"},
		// And the budget of the restore for each service that reads it back.
		{name: "line-service took over 10 s to read its line back", change: func(o *measure.Outcome) { o.Chain.RestoreS[measure.LineProcess] = 10.5 }, wantFailed: "restore line-service"},
		{name: "wallet-service took over 10 s to open to bets", change: func(o *measure.Outcome) { o.Chain.RestoreS[measure.WalletProcess] = 12 }, wantFailed: "restore wallet-service"},
		{name: "a catalog over 5 s out of date", change: func(o *measure.Outcome) { o.Chain.CatalogAgeWorstS = 5.1 }, wantFailed: "catalog age worst"},
		{name: "one mismatch of the catalog", change: func(o *measure.Outcome) { o.Chain.CatalogMismatches = 1 }, wantFailed: "catalog mismatches"},
		{name: "a Redis grown by over 32 MiB", change: func(o *measure.Outcome) { o.Chain.RedisUsedMemoryGrowthMiB = 32.5 }, wantFailed: "Redis used memory growth"},
		{name: "more than 5 keys left beyond the names of the run", change: func(o *measure.Outcome) { o.Chain.LineNamesKeysEnd = 6 }, wantFailed: "line names keys at the end"},
		{name: "a selection of the run without its name", change: func(o *measure.Outcome) { o.Chain.LineNamesMissing = 1 }, wantFailed: "line names missing"},
		{name: "names never asked for", change: func(o *measure.Outcome) {
			o.Chain.LineNamesMissing, o.Chain.LineSelections = -1, measure.LineSelection{Selections: 20, Matches: 2}
		}, wantFailed: "line names missing"},
		{name: "the memory of line-service growing by 2 MiB a minute", change: func(o *measure.Outcome) { o.Chain.LineMemory.MemorySlopeMiBPerMin = 2 }, wantFailed: "line memory slope"},
		{name: "the memory of line-service over 100 MiB", change: func(o *measure.Outcome) { o.Chain.LineMemory.MemoryPeakMiB = 101 }, wantFailed: "line memory peak"},
		{name: "the goroutines of line-service growing by 2 a minute", change: func(o *measure.Outcome) { o.Chain.LineGoroutinesSlopePerMin = 2 }, wantFailed: "line goroutines slope"},
		{name: "the goroutines of line-service over 150", change: func(o *measure.Outcome) { o.Chain.LineGoroutinesPeak = 151 }, wantFailed: "line goroutines peak"},
		{name: "the memory of feed-simulator growing by 2 MiB a minute", change: func(o *measure.Outcome) { o.Chain.FeedMemory.MemorySlopeMiBPerMin = 2 }, wantFailed: "feed memory slope"},
		{name: "the memory of feed-simulator over 64 MiB", change: func(o *measure.Outcome) { o.Chain.FeedMemory.MemoryPeakMiB = 65 }, wantFailed: "feed memory peak"},
		{name: "the goroutines of feed-simulator growing by 2 a minute", change: func(o *measure.Outcome) { o.Chain.FeedGoroutinesSlopePerMin = 2 }, wantFailed: "feed goroutines slope"},
		{name: "the goroutines of feed-simulator over 50", change: func(o *measure.Outcome) { o.Chain.FeedGoroutinesPeak = 51 }, wantFailed: "feed goroutines peak"},
		// Updates excused by the close of their market, updates still on
		// their way and matches left to settle are no fault.
		{name: "updates excused and matches settling", change: func(o *measure.Outcome) {
			o.Chain.UpdatesExcused, o.Chain.UpdatesInFlight, o.Chain.CatalogSettling = 120, 30, 4
		}},
		// Refusals and ABORTED repeats are answers, not errors.
		{name: "refusals and repeats sent away while their key ran", change: func(o *measure.Outcome) {
			o.Bets.Answers["PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS"] = 5000
			o.Bets.Aborted = 700
		}},
		{
			name: "a value equal to its budget is within it",
			change: func(o *measure.Outcome) {
				o.LatencyMs = measure.Latency{P50: 5, P95: 20, P99: 50, Worst: 1000}
				o.MemorySlopeMiBPerMin, o.MemoryPeakMiB = 1, 200
				o.GoroutinesSlopePerMin, o.GoroutinesPeak = 1, 400
				o.RateShare = 0.95
				o.ReconcileAgeWorstS = 15
				o.PoolInUsePeakShare["requests"], o.PoolInUsePeakShare["worker"] = 0.9, 0.9
				o.OutboxAgeWorstS, o.ConsumerLagWorst, o.ProjectionLagWorstS = 1, 100, 5
				o.Bets.LatencyMs = measure.Latency{P50: 20, P95: 50, P99: 100, Worst: 2000}
				o.Bets.RateShare = 0.95
				o.Bets.EventLatencyMs = measure.Latency{P50: 150, P95: 300, P99: 500, Worst: 9000}
				o.PgBouncer[0].WaitWorstMs, o.PgBouncer[0].WaitPerTransactionMs = 100, 5
				o.Chain.FeedRateShare = 0.95
				o.Chain.LatencyMs = measure.Latency{P50: 50, P95: 120, P99: 200, Worst: 900}
				o.Chain.LineConsumerLagWorst, o.Chain.CatalogAgeWorstS = 100, 5
				o.Chain.LineSelectionsPeak[measure.LineProcess], o.Chain.LineSelectionsPeak[measure.WalletProcess] = 800, 800
				o.Chain.RestoreS[measure.LineProcess], o.Chain.RestoreS[measure.WalletProcess] = 10, 10
				o.Chain.RedisUsedMemoryGrowthMiB, o.Chain.LineNamesKeysEnd = 32, 5
				o.Chain.LineMemory.MemorySlopeMiBPerMin, o.Chain.LineMemory.MemoryPeakMiB = 1, 100
				o.Chain.LineGoroutinesSlopePerMin, o.Chain.LineGoroutinesPeak = 1, 150
				o.Chain.FeedMemory.MemorySlopeMiBPerMin, o.Chain.FeedMemory.MemoryPeakMiB = 1, 64
				o.Chain.FeedGoroutinesSlopePerMin, o.Chain.FeedGoroutinesPeak = 1, 50
				o.Chain.LineSelectionsPeak[measure.RealtimeProcess], o.Chain.RestoreS[measure.RealtimeProcess] = 800, 10
				o.Realtime.MemorySlopeMiBPerMin, o.Realtime.MemoryPeakMiB = 1, 100
				o.Realtime.GoroutinesSlopePerMin, o.Realtime.GoroutinesPeak, o.Realtime.GoroutinesEndExcess = 1, 400, 10
				o.Realtime.DeltaLatencyMs = measure.Latency{P50: 20, P95: 60, P99: 100, Worst: 900}
				o.Realtime.EventLatencyMs = measure.Latency{P50: 200, P95: 400, P99: 500, Worst: 2000}
				o.Realtime.ProjectionLagWorstS, o.Realtime.ShutdownS = 5, 10
			},
		},
		{name: "memory that shrinks is within its budget", change: func(o *measure.Outcome) { o.MemorySlopeMiBPerMin = -3 }},
		// The budgets of PgBouncer hold for every pool on its own.
		{name: "a client of the requests waited over 100 ms in PgBouncer", change: func(o *measure.Outcome) { o.PgBouncer[0].WaitWorstMs = 100.5 }, wantFailed: "PgBouncer wait worst wallet/wallet"},
		{name: "a client of the background waited over 100 ms in PgBouncer", change: func(o *measure.Outcome) { o.PgBouncer[1].WaitWorstMs = 250 }, wantFailed: "PgBouncer wait worst wallet_worker/wallet"},
		{name: "the transactions of the background waited over 5 ms each", change: func(o *measure.Outcome) { o.PgBouncer[1].WaitPerTransactionMs = 5.2 }, wantFailed: "PgBouncer wait per transaction wallet_worker/wallet"},
		// Clients that waited a moment and were served are no fault.
		{name: "clients waiting in PgBouncer for a moment", change: func(o *measure.Outcome) { o.PgBouncer[1].WaitingPeak = 12 }},
		// A dead letter of any consumer fails the run, under its group.
		{name: "a dead letter of the consumer of the feed", change: func(o *measure.Outcome) { o.DeadLetters[measure.LineGroup] = 1 }, wantFailed: "dead letters line"},
		{name: "a dead letter of the reader of the line", change: func(o *measure.Outcome) { o.DeadLetters[measure.WalletLineGroup] = 2 }, wantFailed: "dead letters wallet-line"},
		{name: "a dead letter of the consumer of the players", change: func(o *measure.Outcome) { o.DeadLetters[measure.WalletPlayersGroup] = 1 }, wantFailed: "dead letters wallet-player"},
		// BFF.
		{name: "a 429 to a player of the scenario", change: func(o *measure.Outcome) { o.Bets.RateLimitedUnexpected = 1 }, wantFailed: "rate limited unexpected"},
		{name: "BFF over its memory", change: func(o *measure.Outcome) { o.BFF.MemoryPeakMiB = 151 }, wantFailed: "BFF memory peak"},
		{name: "BFF whose memory grows", change: func(o *measure.Outcome) { o.BFF.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "BFF memory slope"},
		{name: "BFF over its goroutines", change: func(o *measure.Outcome) { o.BFF.GoroutinesPeak = 301 }, wantFailed: "BFF goroutines peak"},
		{name: "BFF whose goroutines grow", change: func(o *measure.Outcome) { o.BFF.GoroutinesSlopePerMin = 2 }, wantFailed: "BFF goroutines slope"},
		{name: "a stall of the watchdog of BFF", change: func(o *measure.Outcome) { o.BFF.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		// BFF's Redis pool is judged by its wait, as the background is.
		{name: "BFF's Redis pool full in a sample without a wait", change: func(o *measure.Outcome) { o.PoolInUsePeakShare[measure.BFFRedisPool] = 1 }},
		{name: "BFF's Redis pool waited over its budget", change: func(o *measure.Outcome) { o.BFF.RedisPoolWaits, o.BFF.RedisPoolWaitS = 40, 1.5 }, wantFailed: "BFF Redis pool wait"},
		{name: "a request the limit let through, Redis away", change: func(o *measure.Outcome) { o.BFF.RateLimitFailures = 1 }, wantFailed: "BFF rate limit failures"},
		{name: "a request that found no connection of the pool in time", change: func(o *measure.Outcome) { o.BFF.RedisPoolTimeouts = 1 }, wantFailed: "BFF Redis pool timeouts"},
		// realtime-service.
		{name: "realtime whose memory grows", change: func(o *measure.Outcome) { o.Realtime.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "realtime memory slope"},
		{name: "realtime over its memory", change: func(o *measure.Outcome) { o.Realtime.MemoryPeakMiB = 101 }, wantFailed: "realtime memory peak"},
		{name: "realtime whose goroutines grow", change: func(o *measure.Outcome) { o.Realtime.GoroutinesSlopePerMin = 2 }, wantFailed: "realtime goroutines slope"},
		{name: "realtime over its goroutines", change: func(o *measure.Outcome) { o.Realtime.GoroutinesPeak = 401 }, wantFailed: "realtime goroutines peak"},
		{name: "a goroutine of a connection left behind", change: func(o *measure.Outcome) { o.Realtime.GoroutinesEndExcess = 11 }, wantFailed: "realtime goroutines end excess"},
		{name: "a connection still counted once the clients have gone", change: func(o *measure.Outcome) { o.Realtime.ConnectionsEnd = 1 }, wantFailed: "realtime connections end"},
		{name: "deltas slower than 20 ms at p50", change: func(o *measure.Outcome) { o.Realtime.DeltaLatencyMs.P50 = 21 }, wantFailed: "realtime delta p50"},
		{name: "deltas slower than 100 ms at p99", change: func(o *measure.Outcome) { o.Realtime.DeltaLatencyMs.P99 = 101 }, wantFailed: "realtime delta p99"},
		{name: "events slower than 500 ms at p99", change: func(o *measure.Outcome) { o.Realtime.EventLatencyMs.P99 = 501 }, wantFailed: "realtime event p99"},
		{name: "an event a connected player missed", change: func(o *measure.Outcome) { o.Realtime.EventsMissed = 1 }, wantFailed: "realtime events missed"},
		{name: "a delta out of order", change: func(o *measure.Outcome) { o.Realtime.SeqViolations = 1 }, wantFailed: "realtime seq violations"},
		{name: "a connection the service closed for no reason", change: func(o *measure.Outcome) { o.Realtime.UnexpectedCloses = 1 }, wantFailed: "realtime unexpected closes"},
		{name: "a personal event a guest got", change: func(o *measure.Outcome) { o.Realtime.GuestPersonalEvents = 1 }, wantFailed: "realtime guest personal events"},
		{name: "a message of Kafka realtime passed by", change: func(o *measure.Outcome) { o.Realtime.MessagesSkipped = 1 }, wantFailed: "realtime messages skipped"},
		{name: "the line of realtime over 5 s behind", change: func(o *measure.Outcome) { o.Realtime.ProjectionLagWorstS = 5.5 }, wantFailed: "realtime projection lag worst"},
		{name: "a stop of realtime over 10 s", change: func(o *measure.Outcome) { o.Realtime.ShutdownS = 10.5 }, wantFailed: "realtime shutdown"},
		{name: "a stall of the watchdog of realtime", change: func(o *measure.Outcome) { o.Realtime.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "the line of realtime over 800 selections", change: func(o *measure.Outcome) { o.Chain.LineSelectionsPeak[measure.RealtimeProcess] = 801 }, wantFailed: "line selections peak realtime-service"},
		{name: "realtime took over 10 s to read its line back", change: func(o *measure.Outcome) { o.Chain.RestoreS[measure.RealtimeProcess] = 11 }, wantFailed: "restore realtime-service"},
		// Events excused for a player without a connection are no fault.
		{name: "events excused", change: func(o *measure.Outcome) { o.Realtime.EventsExcused = 40 }},
		// settlement-service and the settlement of the bets.
		{name: "settlement whose memory grows", change: func(o *measure.Outcome) { o.Settlement.MemorySlopeMiBPerMin = 1.5 }, wantFailed: "settlement memory slope"},
		{name: "settlement over its memory", change: func(o *measure.Outcome) { o.Settlement.MemoryPeakMiB = 101 }, wantFailed: "settlement memory peak"},
		{name: "settlement whose goroutines grow", change: func(o *measure.Outcome) { o.Settlement.GoroutinesSlopePerMin = 2 }, wantFailed: "settlement goroutines slope"},
		{name: "settlement over its goroutines", change: func(o *measure.Outcome) { o.Settlement.GoroutinesPeak = 301 }, wantFailed: "settlement goroutines peak"},
		{name: "settlements slower than 500 ms at p50", change: func(o *measure.Outcome) { o.Settlement.LatencyMs.P50 = 501 }, wantFailed: "settlement p50"},
		{name: "settlements slower than 2 s at p99", change: func(o *measure.Outcome) { o.Settlement.LatencyMs.P99 = 2001 }, wantFailed: "settlement p99"},
		{name: "a job left unfinished: a bet not at the latest version", change: func(o *measure.Outcome) { o.Settlement.UnsettledEnd = 1 }, wantFailed: "settlement unsettled at the end"},
		{name: "a resettlement that moved the delta instead of reaching its target", change: func(o *measure.Outcome) { o.Settlement.MoneyMismatches = 1 }, wantFailed: "settlement money mismatches"},
		{name: "an older version applied after a newer one", change: func(o *measure.Outcome) { o.Settlement.StaleApplied = 1 }, wantFailed: "settlement stale applied"},
		{name: "a settlement that waited in the outbox for over 1 s", change: func(o *measure.Outcome) { o.Settlement.OutboxAgeWorstS = 1.1 }, wantFailed: "settlement outbox age worst"},
		{name: "the results over 100 messages behind", change: func(o *measure.Outcome) { o.Settlement.ConsumerLagWorst[measure.SettlementResultsGroup] = 101 }, wantFailed: "settlement consumer lag worst settlement-results"},
		{name: "the projection of the bets over 100 messages behind", change: func(o *measure.Outcome) { o.Settlement.ConsumerLagWorst[measure.SettlementBetsGroup] = 101 }, wantFailed: "settlement consumer lag worst settlement-bets"},
		{name: "the consumer of the settlements over 100 messages behind", change: func(o *measure.Outcome) { o.Settlement.ConsumerLagWorst[measure.WalletSettlementGroup] = 101 }, wantFailed: "settlement consumer lag worst wallet-settlement"},
		{name: "a stall of the watchdog of settlement", change: func(o *measure.Outcome) { o.Settlement.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "the pool of settlement-service over its share", change: func(o *measure.Outcome) { o.PoolInUsePeakShare[measure.SettlementPool] = 0.95 }, wantFailed: "pool in use peak settlement-service"},
		{name: "the pool of the settlements of wallet-service over its share", change: func(o *measure.Outcome) { o.PoolInUsePeakShare["settlement"] = 1 }, wantFailed: "pool in use peak settlement"},
		{name: "a dead letter of the results", change: func(o *measure.Outcome) { o.DeadLetters[measure.SettlementResultsGroup] = 1 }, wantFailed: "dead letters settlement-results"},
		{name: "a dead letter of the projection of the bets", change: func(o *measure.Outcome) { o.DeadLetters[measure.SettlementBetsGroup] = 1 }, wantFailed: "dead letters settlement-bets"},
		{name: "a dead letter of the consumer of the settlements", change: func(o *measure.Outcome) { o.DeadLetters[measure.WalletSettlementGroup] = 1 }, wantFailed: "dead letters wallet-settlement"},
		{
			name: "settlement values equal to their budgets are within them",
			change: func(o *measure.Outcome) {
				o.Settlement.MemorySlopeMiBPerMin, o.Settlement.MemoryPeakMiB = 1, 100
				o.Settlement.GoroutinesSlopePerMin, o.Settlement.GoroutinesPeak = 1, 300
				o.Settlement.LatencyMs = measure.Latency{P50: 500, P95: 1000, P99: 2000, Worst: 9000}
				o.Settlement.OutboxAgeWorstS = 1
				for group := range o.Settlement.ConsumerLagWorst {
					o.Settlement.ConsumerLagWorst[group] = 100
				}
			},
		},
	}

	b := measuretest.SoakOfFiveMinutes().Budgets
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured := within
			measured.PoolInUsePeakShare = map[string]float64{"requests": 0.3, "worker": 0.5, "settlement": 0.5, measure.BFFRedisPool: 0.25, measure.SettlementPool: 0.3}
			measured.PoolAcquireWaits = map[string]float64{"requests": 2, "worker": 3, "settlement": 2}
			measured.PoolAcquireWaitS = map[string]float64{"requests": 0.01, "worker": 0.2, "settlement": 0.01}
			measured.BFF = &measure.BFFOutcome{MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 40, GoroutinesSlopePerMin: 0, GoroutinesPeak: 30, RedisPoolPeakShare: 0.25}
			bets := betsWithin
			bets.Answers = map[string]int{"accepted": 9000}
			measured.Bets = &bets
			chain := chainWithin
			chain.LineSelectionsPeak = maps.Clone(chainWithin.LineSelectionsPeak)
			chain.RestoreS = maps.Clone(chainWithin.RestoreS)
			measured.Chain = &chain
			measured.PgBouncer = slices.Clone(poolsWithin)
			measured.DeadLetters = map[string]float64{
				measure.LineGroup: 0, measure.WalletLineGroup: 0, measure.WalletPlayersGroup: 0,
				measure.WalletSettlementGroup: 0, measure.SettlementResultsGroup: 0, measure.SettlementBetsGroup: 0,
			}
			realtime := realtimeWithin
			measured.Realtime = &realtime
			settlement := settlementWithin
			settlement.ConsumerLagWorst = map[string]float64{measure.SettlementResultsGroup: 2, measure.SettlementBetsGroup: 5, measure.WalletSettlementGroup: 3}
			measured.Settlement = &settlement
			tt.change(&measured)
			checks := Judge(b, measured)
			if len(checks) != 110 {
				t.Fatalf("judge made %d checks, want 110: 88 single-check budgets, the background's and BFF's Redis pool waits among them; "+
					"3 pool shares, wallet-service's requests and settlement pools and settlement-service's; 2 for each PgBouncer pool; "+
					"3 line copies; 3 services that read the line back; 6 consumer groups; 3 settlement groups", len(checks))
			}
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q", got, tt.wantFailed)
			}
			if AllPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", AllPass(checks), failed(checks))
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
		{pool: measure.SettlementPool, judged: true},
		{pool: measure.WorkerPool},
		{pool: measure.BFFRedisPool},
	}
	for _, tt := range tests {
		t.Run(tt.pool, func(t *testing.T) {
			full := measure.Outcome{PoolInUsePeakShare: map[string]float64{tt.pool: 1}}
			checks := Judge(profile.Budgets{PoolInUseShare: measuretest.Value(0.9)}, full)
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
func TestJudge_onlyTheBudgetsThatAreSet(t *testing.T) {
	measured := measure.Outcome{LatencyMs: measure.Latency{P50: 900, Worst: 4000}, MemoryPeakMiB: 5000, RateShare: 0.1}

	checks := Judge(profile.Budgets{Errors: measuretest.Value(0)}, measured)
	if len(checks) != 1 || checks[0].Name != "errors" || !checks[0].Pass {
		t.Fatalf("checks = %+v, want one passed check of the errors", checks)
	}

	measured.Errors = 2
	if checks := Judge(profile.Budgets{Errors: measuretest.Value(0)}, measured); AllPass(checks) {
		t.Errorf("two errors passed a budget of none: %+v", checks)
	}
}

// steadyRun is a five-minute run whose samples neither grow nor shrink.
func steadyRun() (profile.Profile, []measure.Sample, []measure.ChainSample) {
	return measuretest.SoakOfFiveMinutes(),
		measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60)),
		measuretest.FiveMinutesOfChainSamples(measuretest.Flat(50), measuretest.Flat(30))
}

// The state of the chain is the worst of all the samples, and every budget
// of it is set against that.
func TestJudge_worstChainSample(t *testing.T) {
	p, _, _ := steadyRun()
	chainSamples := measuretest.FiveMinutesOfChainSamples(measuretest.Flat(50), measuretest.Flat(30))
	// One bad sample each, the first of them in the part of the run a
	// slope leaves to the warm-up: a peak counts whenever it shows.
	chainSamples[3].Line.Selections = 900
	chainSamples[30].Line.ConsumerLag = 250
	chainSamples[40].CatalogAge = 9 * time.Second
	chainSamples[50].RedisUsedMemoryBytes = 40 * measure.MiB
	chainSamples[51].Line.WatchdogStalls = 1
	chainSamples[52].Feed.WatchdogStalls = 2
	chainSamples[53].Feed.Goroutines = 60
	samples := measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60))
	samples[10].LineSelections = 1000
	measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), samples, measuretest.HealthyBets(), measuretest.HealthyChain(), chainSamples, nil, nil)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	chain := measured.Chain
	if chain.LineSelectionsPeak[measure.LineProcess] != 900 || chain.LineSelectionsPeak[measure.WalletProcess] != 1000 ||
		chain.LineConsumerLagWorst != 250 || chain.CatalogAgeWorstS != 9 ||
		!measuretest.Near(chain.RedisUsedMemoryPeakMiB, 40) || chain.LineWatchdogStalls != 1 || chain.FeedWatchdogStalls != 2 {
		t.Errorf("chain = %+v, want 900 and 1000 selections, a lag of 250, a catalog of 9 s, 40 MiB of Redis and 1 and 2 stalls", chain)
	}
	want := "watchdog stalls, line consumer lag worst, line selections peak line-service, line selections peak wallet-service, catalog age worst, Redis used memory growth, feed goroutines peak"
	if got := failed(Judge(p.Budgets, measured)); got != want {
		t.Errorf("failed checks = %q, want %q", got, want)
	}
}

// A dead letter of any consumer reaches the verdict under its group.
func TestJudge_deadLetters(t *testing.T) {
	p, _, _ := steadyRun()
	samples := measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60))
	chainSamples := measuretest.FiveMinutesOfChainSamples(measuretest.Flat(50), measuretest.Flat(30))
	// A counter only grows; one sample that shows it is enough.
	samples[20].DeadLetters = map[string]float64{measure.WalletLineGroup: 1}
	chainSamples[25].Line.DeadLetters = 2
	measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), samples, measuretest.HealthyBets(), measuretest.HealthyChain(), chainSamples, nil, nil)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	want := map[string]float64{measure.LineGroup: 2, measure.WalletLineGroup: 1, measure.WalletPlayersGroup: 0}
	if !maps.Equal(measured.DeadLetters, want) {
		t.Errorf("dead letters = %v, want %v", measured.DeadLetters, want)
	}
	if got := failed(Judge(p.Budgets, measured)); got != "dead letters line, dead letters wallet-line" {
		t.Errorf("failed checks = %q, want the dead letters of line and of wallet-line", got)
	}
}

// The state of the service is the worst of all the samples, and every budget
// of it is set against that.
func TestJudge_worstServiceSample(t *testing.T) {
	p, _, steadyChain := steadyRun()
	samples := measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60))
	// One bad sample each, the first of them in the part of the run a
	// slope leaves to the warm-up: a violation counts whenever it shows.
	samples[3].Violations = 2
	samples[30].ReconcileAge = 42 * time.Second
	samples[50].Pools = map[string]measure.PoolUse{"requests": {Acquired: 9, Max: 10}, "worker": {Acquired: 4, Max: 4}}
	samples[51].OutboxAge = 3 * time.Second
	samples[52].ConsumerLag = 250
	samples[53].ProjectionLag = 6 * time.Second
	measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), samples, measuretest.HealthyBets(), measuretest.HealthyChain(), steadyChain, nil, nil)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	if measured.InvariantViolations != 2 || measured.ReconcileAgeWorstS != 42 ||
		!measuretest.Near(measured.PoolInUsePeakShare["requests"], 0.9) || !measuretest.Near(measured.PoolInUsePeakShare["worker"], 1) {
		t.Errorf("violations %v, oldest check %v s, pools in use %v; want 2, 42, 0.9 and 1",
			measured.InvariantViolations, measured.ReconcileAgeWorstS, measured.PoolInUsePeakShare)
	}
	// The background full in a sample is no failure: it is judged by its
	// wait.
	want := "invariant violations, reconcile age worst, outbox age worst, consumer lag worst, projection lag worst"
	if got := failed(Judge(p.Budgets, measured)); got != want {
		t.Errorf("failed checks = %q, want %q", got, want)
	}
}

// The wait of a pool is the wait of the run, and a background that starves
// fails its budget while its share in use does not.
func TestJudge_poolWait(t *testing.T) {
	p, _, steadyChain := steadyRun()
	samples := measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60))
	// The counters run from the start of the service: what the pool
	// waited before the first sample, while the service opened its
	// connections, is not the run's.
	for i := range samples {
		samples[i].Pools = map[string]measure.PoolUse{
			"requests":   {Acquired: 1, Max: 10, Waits: 2, WaitSeconds: 0.005},
			"worker":     {Acquired: 4, Max: 4, Waits: 3 + float64(i)*20, WaitSeconds: 0.5 + float64(i)*0.05},
			"settlement": {Acquired: 1, Max: 4, Waits: 2, WaitSeconds: 0.005},
		}
	}
	measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), samples, measuretest.HealthyBets(), measuretest.HealthyChain(), steadyChain, nil, nil)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	last := float64(len(samples) - 1)
	if !measuretest.Near(measured.PoolAcquireWaitS["worker"], last*0.05) || measured.PoolAcquireWaits["worker"] != last*20 ||
		measured.PoolAcquireWaitS["requests"] != 0 {
		t.Errorf("waits over the run %v, %v s; want %v waits and %v s of the background, none of the requests",
			measured.PoolAcquireWaits, measured.PoolAcquireWaitS, last*20, last*0.05)
	}
	if got := failed(Judge(p.Budgets, measured)); got != "worker pool acquire wait" {
		t.Errorf("failed checks = %q, want the wait of the background, and not its share in use", got)
	}
}
