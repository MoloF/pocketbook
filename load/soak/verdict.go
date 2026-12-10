package main

import (
	"errors"
	"fmt"
	"time"
)

const bytesInMiB = 1024 * 1024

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
	At         time.Duration
	RSSBytes   float64
	Goroutines float64
	// Violations is what the metric ledger_invariant_violations showed.
	Violations float64
	// ReconcileAge is how long before the sample the service last checked
	// its ledger with success. While it has not done so once, the age is
	// counted from the start of the service.
	ReconcileAge time.Duration
	// PoolAcquired is the number of connections of the pool of the service
	// in use, PoolMax the size of that pool.
	PoolAcquired float64
	PoolMax      float64
}

// ledgerOutcome is what the operations of the ledger measured.
type ledgerOutcome struct {
	// Operations is the number of operations that ended: made by the
	// ledger, refused by it, or failed.
	Operations int `json:"operations"`
	// ByKind counts the operations the ledger made, by their kind.
	ByKind map[string]int `json:"by_kind"`
	// Refused is the number of holds answered with "insufficient funds".
	Refused int `json:"refused"`
	Errors  int `json:"errors"`
	// FirstError says how the first failed operation failed.
	FirstError string `json:"first_error,omitempty"`
	// Dropped is the number of operations the harness did not start
	// because all its workers were still busy.
	Dropped       int     `json:"dropped"`
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	LatencyMs     latency `json:"latency_ms"`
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
	// The slopes are taken over the last two thirds of the run, the peaks
	// over all of it.
	RSSSlopeMiBPerMin     float64 `json:"rss_slope_mib_per_min"`
	RSSPeakMiB            float64 `json:"rss_peak_mib"`
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	// The next three are the worst of all the samples.
	InvariantViolations float64 `json:"ledger_invariant_violations"`
	ReconcileAgeWorstS  float64 `json:"reconcile_age_worst_s"`
	PoolInUsePeakShare  float64 `json:"pool_in_use_peak_share"`
	// Ledger is nil when the profile runs no operations of the ledger.
	Ledger *ledgerOutcome `json:"ledger"`
}

// measure turns what k6, the samples and the operations of the ledger say
// into the numbers the budgets are written in. ledgerLoad is nil when the
// profile runs no such operations. It fails when there is nothing to judge:
// no request was sent, no operation ended, or the samples are too few to
// tell a slope.
func measure(p profile, summary k6Summary, samples []sample, ledgerLoad *ledgerResult) (outcome, error) {
	run := time.Duration(p.Duration)

	// A load that sent nothing has no errors either, and would pass.
	if summary.Requests == 0 {
		return outcome{}, errors.New("k6 sent no requests")
	}
	var ledgerMeasured *ledgerOutcome
	if ledgerLoad != nil {
		if ledgerLoad.ended() == 0 {
			return outcome{}, errors.New("no operation of the ledger ended")
		}
		rate := float64(ledgerLoad.ended()) / run.Seconds()
		ledgerMeasured = &ledgerOutcome{
			Operations:    ledgerLoad.ended(),
			ByKind:        ledgerLoad.Accepted,
			Refused:       ledgerLoad.Refused,
			Errors:        ledgerLoad.Errors,
			FirstError:    ledgerLoad.FirstError,
			Dropped:       ledgerLoad.Dropped,
			RatePerSecond: rate,
			RateShare:     rate / float64(p.LedgerRate),
			LatencyMs:     percentiles(ledgerLoad.Durations),
		}
	}

	rss := make([]point, 0, len(samples))
	goroutines := make([]point, 0, len(samples))
	var rssPeak, goroutinesPeak, violations, reconcileAge, poolInUse float64
	for _, s := range samples {
		rss = append(rss, point{at: s.At, value: s.RSSBytes / bytesInMiB})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		rssPeak = max(rssPeak, s.RSSBytes/bytesInMiB)
		goroutinesPeak = max(goroutinesPeak, s.Goroutines)
		violations = max(violations, s.Violations)
		reconcileAge = max(reconcileAge, s.ReconcileAge.Seconds())
		if s.PoolMax > 0 {
			poolInUse = max(poolInUse, s.PoolAcquired/s.PoolMax)
		}
	}

	rssSlope, ok := theilSen(lastTwoThirds(rss, run))
	if !ok {
		return outcome{}, fmt.Errorf("%d samples of the service in a run of %s: too few in its last two thirds to tell a slope",
			len(samples), run)
	}
	// Both series come from the same samples: if one has a slope, so has
	// the other.
	goroutinesSlope, _ := theilSen(lastTwoThirds(goroutines, run))

	rate := float64(summary.Requests) / run.Seconds()
	return outcome{
		Requests:              summary.Requests,
		Errors:                summary.Errors,
		Hangs:                 summary.Hangs,
		Dropped:               summary.Dropped,
		RatePerSecond:         rate,
		RateShare:             rate / float64(p.Rate),
		LatencyMs:             summary.LatencyMs,
		RSSSlopeMiBPerMin:     rssSlope,
		RSSPeakMiB:            rssPeak,
		GoroutinesSlopePerMin: goroutinesSlope,
		GoroutinesPeak:        goroutinesPeak,
		InvariantViolations:   violations,
		ReconcileAgeWorstS:    reconcileAge,
		PoolInUsePeakShare:    poolInUse,
		Ledger:                ledgerMeasured,
	}, nil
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

	atMost("latency p50", "ms", o.LatencyMs.P50, b.LatencyP50Ms)
	atMost("latency p95", "ms", o.LatencyMs.P95, b.LatencyP95Ms)
	atMost("latency p99", "ms", o.LatencyMs.P99, b.LatencyP99Ms)
	atMost("latency worst", "ms", o.LatencyMs.Worst, b.LatencyWorstMs)
	atMost("errors", "requests", float64(o.Errors), b.Errors)
	atMost("hangs", "requests", float64(o.Hangs), b.Hangs)
	atMost("RSS slope", "MiB/min", o.RSSSlopeMiBPerMin, b.RSSSlopeMiBPerMin)
	atMost("RSS peak", "MiB", o.RSSPeakMiB, b.RSSPeakMiB)
	atMost("goroutines slope", "per min", o.GoroutinesSlopePerMin, b.GoroutinesSlopePerMin)
	atMost("goroutines peak", "goroutines", o.GoroutinesPeak, b.GoroutinesPeak)
	if b.RateShare != nil {
		checks = append(checks, check{
			Name: "rate", Unit: "% of target", Value: o.RateShare * 100, Budget: *b.RateShare * 100,
			AtLeast: true, Pass: o.RateShare >= *b.RateShare,
		})
	}

	// A profile sets a budget of the ledger operations only when it runs
	// them, and then there is an outcome to set it against.
	if l := o.Ledger; l != nil {
		atMost("ledger p50", "ms", l.LatencyMs.P50, b.LedgerLatencyP50Ms)
		atMost("ledger p95", "ms", l.LatencyMs.P95, b.LedgerLatencyP95Ms)
		atMost("ledger p99", "ms", l.LatencyMs.P99, b.LedgerLatencyP99Ms)
		atMost("ledger worst", "ms", l.LatencyMs.Worst, b.LedgerLatencyWorstMs)
		atMost("ledger errors", "operations", float64(l.Errors), b.LedgerErrors)
		if b.LedgerRateShare != nil {
			checks = append(checks, check{
				Name: "ledger rate", Unit: "% of target", Value: l.RateShare * 100, Budget: *b.LedgerRateShare * 100,
				AtLeast: true, Pass: l.RateShare >= *b.LedgerRateShare,
			})
		}
	}
	atMost("invariant violations", "violations", o.InvariantViolations, b.InvariantViolations)
	atMost("reconcile age worst", "s", o.ReconcileAgeWorstS, b.ReconcileAgeWorstS)
	if b.PoolInUseShare != nil {
		checks = append(checks, check{
			Name: "pool in use peak", Unit: "% of pool", Value: o.PoolInUsePeakShare * 100, Budget: *b.PoolInUseShare * 100,
			Pass: o.PoolInUsePeakShare <= *b.PoolInUseShare,
		})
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
