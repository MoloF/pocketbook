package main

import (
	"strings"
	"testing"
	"time"
)

func value(v float64) *float64 { return &v }

// soakOfFiveMinutes is the soak profile with the starting budgets.
func soakOfFiveMinutes() profile {
	return profile{
		Name:     soakProfile,
		Rate:     100,
		Duration: duration(5 * time.Minute),
		Budgets: budgets{
			LatencyP50Ms:          value(5),
			LatencyP95Ms:          value(20),
			LatencyP99Ms:          value(50),
			LatencyWorstMs:        value(1000),
			Errors:                value(0),
			Hangs:                 value(0),
			RSSSlopeMiBPerMin:     value(1),
			RSSPeakMiB:            value(200),
			GoroutinesSlopePerMin: value(1),
			GoroutinesPeak:        value(300),
			RateShare:             value(0.95),
		},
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

// fiveMinutesOfSamples is a sample every 5 s of a five-minute run.
func fiveMinutesOfSamples(rssMiB, goroutines func(time.Duration) float64) []sample {
	samples := make([]sample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, sample{At: at, RSSBytes: rssMiB(at) * bytesInMiB, Goroutines: goroutines(at)})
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

// AC-06: the verdict on memory and goroutines over the last two thirds of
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
			measured, err := measure(p, healthySummary(), fiveMinutesOfSamples(tt.rssMiB, tt.goroutines))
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

// AC-06: a budget that is exceeded fails the run, each budget on its own.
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
		{
			name: "a value equal to its budget is within it",
			change: func(o *outcome) {
				o.LatencyMs = latency{P50: 5, P95: 20, P99: 50, Worst: 1000}
				o.RSSSlopeMiBPerMin, o.RSSPeakMiB = 1, 200
				o.GoroutinesSlopePerMin, o.GoroutinesPeak = 1, 300
				o.RateShare = 0.95
			},
		},
		{name: "memory that shrinks is within its budget", change: func(o *outcome) { o.RSSSlopeMiBPerMin = -3 }},
	}

	b := soakOfFiveMinutes().Budgets
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured := within
			tt.change(&measured)
			checks := judge(b, measured)
			if len(checks) != 11 {
				t.Fatalf("judge made %d checks, want one for each of the 11 budgets", len(checks))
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
		measured, err := measure(p, summary, steady)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if !near(measured.RatePerSecond, 90) || !near(measured.RateShare, 0.9) {
			t.Errorf("rate = %v per second, share %v; want 90 and 0.9", measured.RatePerSecond, measured.RateShare)
		}
	})

	failures := []struct {
		name     string
		requests int
		samples  []sample
	}{
		{name: "a load that sent nothing cannot pass", requests: 0, samples: steady},
		{name: "no samples", requests: 30000, samples: nil},
		{name: "one sample in the judged part", requests: 30000, samples: steady[:21]}, // 0 s ... 100 s
		{name: "samples of the first third only", requests: 30000, samples: steady[:10]},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			summary := healthySummary()
			summary.Requests = tt.requests
			if measured, err := measure(p, summary, tt.samples); err == nil {
				t.Errorf("measure = %+v, want an error", measured)
			}
		})
	}
}
