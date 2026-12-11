package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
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
	// Pools are the pools of connections of the service, by name.
	Pools map[string]poolUse
	// WatchdogStalls is what the counter watchdog_stalls_total of the
	// service showed, all its loops together.
	WatchdogStalls float64
	// The relay, the consumer and the copy of the line of the service.
	OutboxPending float64
	OutboxAge     time.Duration
	ConsumerLag   float64
	ProjectionLag time.Duration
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
	// The next ones are the worst of all the samples.
	InvariantViolations float64 `json:"ledger_invariant_violations"`
	ReconcileAgeWorstS  float64 `json:"reconcile_age_worst_s"`
	// PoolInUsePeakShare is, for every pool of the service, the largest
	// share of it in use.
	PoolInUsePeakShare map[string]float64 `json:"pool_in_use_peak_share"`
	// ServiceWatchdogStalls is the count the watchdog of the service has
	// reached: the pieces of work of its loops that outlived their deadline.
	ServiceWatchdogStalls float64 `json:"service_watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	OutboxPendingPeak     float64 `json:"outbox_pending_peak"`
	ConsumerLagWorst      float64 `json:"consumer_lag_worst"`
	ProjectionLagWorstS   float64 `json:"projection_lag_worst_s"`
	// Bets is nil when the profile places no bets.
	Bets *betsOutcome `json:"bets"`
	// PgBouncer has the pools of PgBouncer the samples saw; none when the
	// profile does not judge the waits there.
	PgBouncer []poolOutcome `json:"pgbouncer"`
}

// measure turns what k6, the samples and the bets say into the numbers the
// budgets are written in. bets is nil when the profile places none. It
// fails when there is nothing to judge: no request was sent, no bet was
// placed, or the samples are too few to tell a slope.
func measure(p profile, summary k6Summary, samples []sample, bets *betsOutcome) (outcome, error) {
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
		PoolInUsePeakShare: map[string]float64{},
		Bets:               bets,
	}
	rss := make([]point, 0, len(samples))
	goroutines := make([]point, 0, len(samples))
	for _, s := range samples {
		rss = append(rss, point{at: s.At, value: s.RSSBytes / bytesInMiB})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		measured.RSSPeakMiB = max(measured.RSSPeakMiB, s.RSSBytes/bytesInMiB)
		measured.GoroutinesPeak = max(measured.GoroutinesPeak, s.Goroutines)
		measured.InvariantViolations = max(measured.InvariantViolations, s.Violations)
		measured.ReconcileAgeWorstS = max(measured.ReconcileAgeWorstS, s.ReconcileAge.Seconds())
		measured.ServiceWatchdogStalls = max(measured.ServiceWatchdogStalls, s.WatchdogStalls)
		measured.OutboxAgeWorstS = max(measured.OutboxAgeWorstS, s.OutboxAge.Seconds())
		measured.OutboxPendingPeak = max(measured.OutboxPendingPeak, s.OutboxPending)
		measured.ConsumerLagWorst = max(measured.ConsumerLagWorst, s.ConsumerLag)
		measured.ProjectionLagWorstS = max(measured.ProjectionLagWorstS, s.ProjectionLag.Seconds())
		for name, pool := range s.Pools {
			if pool.Max > 0 {
				measured.PoolInUsePeakShare[name] = max(measured.PoolInUsePeakShare[name], pool.Acquired/pool.Max)
			}
		}
	}

	var ok bool
	measured.RSSSlopeMiBPerMin, ok = theilSen(lastTwoThirds(rss, run))
	if !ok {
		return outcome{}, fmt.Errorf("%d samples of the service in a run of %s: too few in its last two thirds to tell a slope",
			len(samples), run)
	}
	// Both series come from the same samples: if one has a slope, so has
	// the other.
	measured.GoroutinesSlopePerMin, _ = theilSen(lastTwoThirds(goroutines, run))

	measured.RatePerSecond = float64(summary.Requests) / run.Seconds()
	measured.RateShare = measured.RatePerSecond / float64(p.Rate)
	if bets != nil {
		bets.RatePerSecond = float64(bets.Bets) / run.Seconds()
		bets.RateShare = bets.RatePerSecond / float64(p.BetRate)
	}
	return measured, nil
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

	atMost("invariant violations", "violations", o.InvariantViolations, b.InvariantViolations)
	atMost("reconcile age worst", "s", o.ReconcileAgeWorstS, b.ReconcileAgeWorstS)
	// One budget, a check for every pool: a pool that is full is not
	// averaged away by one that is empty.
	if b.PoolInUseShare != nil {
		for _, name := range slices.Sorted(maps.Keys(o.PoolInUsePeakShare)) {
			share := o.PoolInUsePeakShare[name]
			checks = append(checks, check{
				Name: "pool in use peak " + name, Unit: "% of pool", Value: share * 100, Budget: *b.PoolInUseShare * 100,
				Pass: share <= *b.PoolInUseShare,
			})
		}
	}
	atMost("watchdog stalls", "stalls", o.ServiceWatchdogStalls, b.WatchdogStalls)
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
