package main

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func value(v float64) *float64 { return &v }

// soakOfFiveMinutes is the soak profile with the starting budgets.
func soakOfFiveMinutes() profile {
	return profile{
		Name:         soakProfile,
		Rate:         100,
		LedgerRate:   50,
		PipelineRate: 100,
		Duration:     duration(5 * time.Minute),
		Budgets: budgets{
			LatencyP50Ms:                 value(5),
			LatencyP95Ms:                 value(20),
			LatencyP99Ms:                 value(50),
			LatencyWorstMs:               value(1000),
			Errors:                       value(0),
			Hangs:                        value(0),
			RSSSlopeMiBPerMin:            value(1),
			RSSPeakMiB:                   value(200),
			GoroutinesSlopePerMin:        value(1),
			GoroutinesPeak:               value(300),
			RateShare:                    value(0.95),
			LedgerLatencyP50Ms:           value(10),
			LedgerLatencyP95Ms:           value(50),
			LedgerLatencyP99Ms:           value(100),
			LedgerLatencyWorstMs:         value(2000),
			LedgerErrors:                 value(0),
			LedgerRateShare:              value(0.95),
			InvariantViolations:          value(0),
			ReconcileAgeWorstS:           value(15),
			PoolInUseShare:               value(0.9),
			PipelineLost:                 value(0),
			PipelineDuplicates:           value(0),
			PipelineOrderViolations:      value(0),
			WatchdogStalls:               value(0),
			OutboxAgeWorstS:              value(5),
			ConsumerLagWorst:             value(500),
			PipelineLatencyP50Ms:         value(250),
			PipelineLatencyP99Ms:         value(1000),
			PipelineRateShare:            value(0.95),
			HarnessRSSSlopeMiBPerMin:     value(1),
			HarnessGoroutinesSlopePerMin: value(1),
			PgBouncerWaitWorstMs:         value(100),
		},
	}
}

// healthyLedger is what five minutes at 50 operations per second come to on
// a database that is well: every operation takes 3 ms, one in a hundred
// 12 ms, and one of them all 40 ms.
func healthyLedger() *ledgerResult {
	result := &ledgerResult{
		Accepted: map[string]int{opDeposit: 3000, opHold: 5000, opRelease: 500, opLoss: 2500, opWin: 2000, opResettlement: 1500},
		Refused:  500,
	}
	for i := range 15000 {
		took := 3 * time.Millisecond
		if i%100 == 0 {
			took = 12 * time.Millisecond
		}
		result.Durations = append(result.Durations, took)
	}
	result.Durations[7] = 40 * time.Millisecond
	return result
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
// check two seconds old, one connection of ten in use.
func fiveMinutesOfSamples(rssMiB, goroutines func(time.Duration) float64) []sample {
	samples := make([]sample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, sample{
			At: at, RSSBytes: rssMiB(at) * bytesInMiB, Goroutines: goroutines(at),
			ReconcileAge: 2 * time.Second, PoolAcquired: 1, PoolMax: 10,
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
			wantFailed: "RSS slope",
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
			wantFailed: "RSS slope",
		},
		{
			name:       "growing memory with a dip at the start of the judged part still fails",
			rssMiB:     withBump(growing(40, 2), 100*time.Second, -100),
			goroutines: flat(60),
			wantFailed: "RSS slope",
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
			wantFailed: "RSS slope",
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
			goroutines: withBump(flat(60), 10*time.Second, 300),
			wantFailed: "RSS peak, goroutines peak",
		},
	}

	p := soakOfFiveMinutes()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured, err := measure(p, healthySummary(), fiveMinutesOfSamples(tt.rssMiB, tt.goroutines), healthyLedger())
			if err != nil {
				t.Fatalf("measure: %v", err)
			}
			checks := judge(p.Budgets, measured)
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q (RSS slope %v MiB/min, goroutines slope %v per minute)",
					got, tt.wantFailed, measured.RSSSlopeMiBPerMin, measured.GoroutinesSlopePerMin)
			}
			if allPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", allPass(checks), failed(checks))
			}
		})
	}
}

// RM-0001 AC-06: a budget that is exceeded fails the run, each budget on its own.
func TestJudge(t *testing.T) {
	within := outcome{
		Requests:              30000,
		RatePerSecond:         100,
		RateShare:             1,
		LatencyMs:             latency{P50: 0.5, P95: 1, P99: 2, Worst: 20},
		RSSSlopeMiBPerMin:     0.1,
		RSSPeakMiB:            30,
		GoroutinesSlopePerMin: 0,
		GoroutinesPeak:        61,
		ReconcileAgeWorstS:    5.1,
		PoolInUsePeakShare:    0.1,
	}
	// The pools of PgBouncer: the one of the service and the one of the
	// load. Every row gets a copy of its own to change.
	poolsWithin := []poolOutcome{
		{poolKey: poolKey{Database: "wallet", User: "wallet"}, WaitWorstMs: 0.3},
		{poolKey: poolKey{Database: "wallet_load", User: "wallet"}, WaitWorstMs: 4, WaitingPeak: 2},
	}
	// Every row gets a ledger outcome of its own to change.
	ledgerWithin := ledgerOutcome{
		Operations:    15000,
		RatePerSecond: 50,
		RateShare:     1,
		LatencyMs:     latency{P50: 3, P95: 6, P99: 12, Worst: 40},
	}
	// And a pipeline outcome.
	pipelineWithin := pipelineOutcome{
		Events:                   30000,
		RatePerSecond:            100,
		RateShare:                1,
		LatencyMs:                latency{P50: 60, P95: 115, P99: 130, Worst: 400},
		OutboxAgeWorstS:          0.1,
		OutboxPendingPeak:        3,
		ConsumerLagWorst:         2,
		HarnessRSSSlopeMiBPerMin: 0.3,
		HarnessRSSPeakMiB:        40,
		HarnessGoroutinesPeak:    100,
	}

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
		{name: "RSS slope over 1 MiB a minute", change: func(o *outcome) { o.RSSSlopeMiBPerMin = 1.01 }, wantFailed: "RSS slope"},
		{name: "RSS peak over 200 MiB", change: func(o *outcome) { o.RSSPeakMiB = 201 }, wantFailed: "RSS peak"},
		{name: "goroutine slope over 1 a minute", change: func(o *outcome) { o.GoroutinesSlopePerMin = 1.5 }, wantFailed: "goroutines slope"},
		{name: "goroutine peak over 300", change: func(o *outcome) { o.GoroutinesPeak = 301 }, wantFailed: "goroutines peak"},
		{name: "rate under 95% of the target", change: func(o *outcome) { o.RateShare = 0.94 }, wantFailed: "rate"},
		{name: "ledger p50 over 10 ms", change: func(o *outcome) { o.Ledger.LatencyMs.P50 = 10.1 }, wantFailed: "ledger p50"},
		{name: "ledger p95 over 50 ms", change: func(o *outcome) { o.Ledger.LatencyMs.P95 = 51 }, wantFailed: "ledger p95"},
		{name: "ledger p99 over 100 ms", change: func(o *outcome) { o.Ledger.LatencyMs.P99 = 101 }, wantFailed: "ledger p99"},
		{name: "ledger worst over 2 s", change: func(o *outcome) { o.Ledger.LatencyMs.Worst = 2001 }, wantFailed: "ledger worst"},
		{name: "one failed ledger operation", change: func(o *outcome) { o.Ledger.Errors = 1 }, wantFailed: "ledger errors"},
		{name: "refused holds are not errors", change: func(o *outcome) { o.Ledger.Refused = 5000 }},
		{name: "ledger rate under 95% of the target", change: func(o *outcome) { o.Ledger.RateShare = 0.94 }, wantFailed: "ledger rate"},
		{name: "one violation of the invariants in one sample", change: func(o *outcome) { o.InvariantViolations = 1 }, wantFailed: "invariant violations"},
		{name: "a ledger check that stood still for the whole run", change: func(o *outcome) { o.ReconcileAgeWorstS = 300 }, wantFailed: "reconcile age worst"},
		{name: "a ledger check a little over 15 s old", change: func(o *outcome) { o.ReconcileAgeWorstS = 15.1 }, wantFailed: "reconcile age worst"},
		{name: "pool over 90% in use", change: func(o *outcome) { o.PoolInUsePeakShare = 0.91 }, wantFailed: "pool in use peak"},
		// One lost event, one repeated effect, one event out of its order
		// or one stall of the watchdog fails the run.
		{name: "one lost event", change: func(o *outcome) { o.Pipeline.Lost = 1 }, wantFailed: "events lost"},
		{name: "one effect applied twice", change: func(o *outcome) { o.Pipeline.Duplicates = 1 }, wantFailed: "duplicate effects"},
		{name: "one event out of the order of its key", change: func(o *outcome) { o.Pipeline.OrderViolations = 1 }, wantFailed: "order violations"},
		{name: "one stall of the watchdog of the harness", change: func(o *outcome) { o.Pipeline.WatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{name: "one stall of the watchdog of the service", change: func(o *outcome) { o.ServiceWatchdogStalls = 1 }, wantFailed: "watchdog stalls"},
		{
			name:       "a stall of each watchdog is one budget broken",
			change:     func(o *outcome) { o.ServiceWatchdogStalls, o.Pipeline.WatchdogStalls = 1, 2 },
			wantFailed: "watchdog stalls",
		},
		{name: "an event that waited in the outbox for over 5 s", change: func(o *outcome) { o.Pipeline.OutboxAgeWorstS = 5.1 }, wantFailed: "outbox age worst"},
		{name: "a consumer over 500 messages behind", change: func(o *outcome) { o.Pipeline.ConsumerLagWorst = 501 }, wantFailed: "consumer lag worst"},
		{name: "pipeline p50 over 250 ms", change: func(o *outcome) { o.Pipeline.LatencyMs.P50 = 251 }, wantFailed: "pipeline p50"},
		{name: "pipeline p99 over 1 s", change: func(o *outcome) { o.Pipeline.LatencyMs.P99 = 1001 }, wantFailed: "pipeline p99"},
		{name: "pipeline rate under 95% of the target", change: func(o *outcome) { o.Pipeline.RateShare = 0.94 }, wantFailed: "pipeline rate"},
		{name: "harness RSS slope over 1 MiB a minute", change: func(o *outcome) { o.Pipeline.HarnessRSSSlopeMiBPerMin = 1.01 }, wantFailed: "harness RSS slope"},
		{name: "harness goroutine slope over 1 a minute", change: func(o *outcome) { o.Pipeline.HarnessGoroutinesSlopePerMin = 1.5 }, wantFailed: "harness goroutines slope"},
		// What the inbox dropped and what an earlier run left are not
		// faults of this run.
		{name: "deliveries the inbox dropped are not duplicates", change: func(o *outcome) { o.Pipeline.Redelivered, o.Pipeline.Foreign = 40, 7 }},
		{
			name: "a value equal to its budget is within it",
			change: func(o *outcome) {
				o.LatencyMs = latency{P50: 5, P95: 20, P99: 50, Worst: 1000}
				o.RSSSlopeMiBPerMin, o.RSSPeakMiB = 1, 200
				o.GoroutinesSlopePerMin, o.GoroutinesPeak = 1, 300
				o.RateShare = 0.95
				o.Ledger.LatencyMs = latency{P50: 10, P95: 50, P99: 100, Worst: 2000}
				o.Ledger.RateShare = 0.95
				o.ReconcileAgeWorstS, o.PoolInUsePeakShare = 15, 0.9
				o.Pipeline.OutboxAgeWorstS, o.Pipeline.ConsumerLagWorst = 5, 500
				o.Pipeline.LatencyMs = latency{P50: 250, P95: 600, P99: 1000, Worst: 9000}
				o.Pipeline.RateShare = 0.95
				o.Pipeline.HarnessRSSSlopeMiBPerMin, o.Pipeline.HarnessGoroutinesSlopePerMin = 1, 1
			},
		},
		{name: "memory that shrinks is within its budget", change: func(o *outcome) { o.RSSSlopeMiBPerMin = -3 }},
		// The budget holds for every pool on its own.
		{name: "a client of the service waited over 100 ms in PgBouncer", change: func(o *outcome) { o.PgBouncer[0].WaitWorstMs = 100.5 }, wantFailed: "PgBouncer wait worst wallet/wallet"},
		{name: "a client of the load waited over 100 ms in PgBouncer", change: func(o *outcome) { o.PgBouncer[1].WaitWorstMs = 250 }, wantFailed: "PgBouncer wait worst wallet_load/wallet"},
		{name: "a wait of 100 ms in PgBouncer is within its budget", change: func(o *outcome) { o.PgBouncer[0].WaitWorstMs, o.PgBouncer[1].WaitWorstMs = 100, 100 }},
		// Clients that waited a moment and were served are no fault.
		{name: "clients waiting in PgBouncer for a moment", change: func(o *outcome) { o.PgBouncer[1].WaitingPeak = 12 }},
	}

	b := soakOfFiveMinutes().Budgets
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured := within
			ledgerMeasured := ledgerWithin
			measured.Ledger = &ledgerMeasured
			pipelineMeasured := pipelineWithin
			measured.Pipeline = &pipelineMeasured
			measured.PgBouncer = slices.Clone(poolsWithin)
			tt.change(&measured)
			checks := judge(b, measured)
			if len(checks) != 33 {
				t.Fatalf("judge made %d checks, want one for each of the 31 other budgets and one for each of the 2 pools of PgBouncer", len(checks))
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

// The smoke profile has a budget on errors only: nothing else is checked,
// however bad it looks.
func TestJudgeChecksOnlyTheBudgetsThatAreSet(t *testing.T) {
	measured := outcome{LatencyMs: latency{P50: 900, Worst: 4000}, RSSPeakMiB: 5000, RateShare: 0.1}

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

	t.Run("rate is the requests over the length of the run", func(t *testing.T) {
		summary := healthySummary()
		summary.Requests = 27000
		measured, err := measure(p, summary, steady, healthyLedger())
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if !near(measured.RatePerSecond, 90) || !near(measured.RateShare, 0.9) {
			t.Errorf("rate = %v per second, share %v; want 90 and 0.9", measured.RatePerSecond, measured.RateShare)
		}
	})

	t.Run("the ledger operations: every one that ended, over the length of the run", func(t *testing.T) {
		load := healthyLedger()
		// 13500 ended, 1500 the harness could not start.
		load.Durations, load.Dropped = load.Durations[:13500], 1500
		load.Errors, load.FirstError = 2, "hold: the database is gone"
		measured, err := measure(p, healthySummary(), steady, load)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		got := measured.Ledger
		if got == nil {
			t.Fatal("the outcome has no ledger operations")
		}
		if got.Operations != 13500 || !near(got.RatePerSecond, 45) || !near(got.RateShare, 0.9) {
			t.Errorf("%d operations, %v per second, share %v; want 13500, 45 and 0.9", got.Operations, got.RatePerSecond, got.RateShare)
		}
		if got.Refused != 500 || got.Errors != 2 || got.FirstError != "hold: the database is gone" || got.Dropped != 1500 {
			t.Errorf("refused %d, errors %d (%q), dropped %d; want 500, 2 with the text of the first and 1500", got.Refused, got.Errors, got.FirstError, got.Dropped)
		}
		if got.ByKind[opWin] != 2000 || len(got.ByKind) != 6 {
			t.Errorf("operations by kind = %v, want the six kinds as the load counted them", got.ByKind)
		}
		if want := (latency{P50: 3, P95: 3, P99: 12, Worst: 40}); got.LatencyMs != want {
			t.Errorf("latency = %+v, want %+v", got.LatencyMs, want)
		}
	})

	t.Run("a profile without ledger operations has no ledger outcome", func(t *testing.T) {
		measured, err := measure(p, healthySummary(), steady, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.Ledger != nil {
			t.Errorf("ledger outcome = %+v, want none", measured.Ledger)
		}
	})

	t.Run("the state of the ledger is the worst of all the samples", func(t *testing.T) {
		samples := fiveMinutesOfSamples(flat(120), flat(60))
		// One bad sample each, the first of them in the part of the run a
		// slope leaves to the warm-up: a violation counts whenever it shows.
		samples[3].Violations = 2
		samples[30].ReconcileAge = 42 * time.Second
		samples[50].PoolAcquired = 9
		measured, err := measure(p, healthySummary(), samples, healthyLedger())
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.InvariantViolations != 2 || measured.ReconcileAgeWorstS != 42 || !near(measured.PoolInUsePeakShare, 0.9) {
			t.Errorf("violations %v, oldest check %v s, pool in use %v; want 2, 42 and 0.9",
				measured.InvariantViolations, measured.ReconcileAgeWorstS, measured.PoolInUsePeakShare)
		}
		if got := failed(judge(p.Budgets, measured)); got != "invariant violations, reconcile age worst" {
			t.Errorf("failed checks = %q, want the violations and the age of the check", got)
		}
	})

	failures := []struct {
		name     string
		requests int
		samples  []sample
		ledger   *ledgerResult
	}{
		{name: "a load that sent nothing cannot pass", requests: 0, samples: steady, ledger: healthyLedger()},
		{name: "no samples", requests: 30000, samples: nil, ledger: healthyLedger()},
		{name: "one sample in the judged part", requests: 30000, samples: steady[:21], ledger: healthyLedger()}, // 0 s ... 100 s
		{name: "samples of the first third only", requests: 30000, samples: steady[:10], ledger: healthyLedger()},
		// Like a load that sent nothing: no operation, no error, no latency.
		{name: "ledger operations of which none ended cannot pass", requests: 30000, samples: steady, ledger: &ledgerResult{Dropped: 15000}},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			summary := healthySummary()
			summary.Requests = tt.requests
			if measured, err := measure(p, summary, tt.samples, tt.ledger); err == nil {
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
