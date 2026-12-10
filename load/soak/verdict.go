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
	// WatchdogStalls is what the counter watchdog_stalls_total of the
	// service showed, all its loops together.
	WatchdogStalls float64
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
	// The next four are the worst of all the samples.
	InvariantViolations float64 `json:"ledger_invariant_violations"`
	ReconcileAgeWorstS  float64 `json:"reconcile_age_worst_s"`
	PoolInUsePeakShare  float64 `json:"pool_in_use_peak_share"`
	// ServiceWatchdogStalls is the count the watchdog of the service has
	// reached: the checks of its ledger that outlived their deadline.
	ServiceWatchdogStalls float64 `json:"service_watchdog_stalls"`
	// Ledger is nil when the profile runs no operations of the ledger.
	Ledger *ledgerOutcome `json:"ledger"`
	// Pipeline is nil when the profile runs no pipeline.
	Pipeline *pipelineOutcome `json:"pipeline"`
	// PgBouncer has the pools of PgBouncer the samples saw; none when the
	// profile does not judge the waits there.
	PgBouncer []poolOutcome `json:"pgbouncer"`
}

// pipelineOutcome is what the pipeline measured.
type pipelineOutcome struct {
	// Events is the number of events written into the outbox.
	Events        int     `json:"events"`
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	// Dropped is the number of events the harness did not write because all
	// its writers were still busy.
	Dropped int `json:"dropped"`
	// WriteErrors is the number of events whose transaction failed, and
	// FirstWriteError says how the first of them did.
	WriteErrors     int    `json:"write_errors"`
	FirstWriteError string `json:"first_write_error,omitempty"`
	// Lost is the number of events that had no effect, Duplicates the
	// number of effects beyond the first of an event, OrderViolations the
	// number of events processed after a later event of their key.
	Lost            int `json:"lost"`
	Duplicates      int `json:"duplicates"`
	OrderViolations int `json:"order_violations"`
	// Repeated is the number of batches the harness had the relay send
	// twice, Redelivered the number of deliveries the inbox dropped, and
	// Foreign the number of deliveries of events of an earlier run.
	Repeated    int `json:"repeated_batches"`
	Redelivered int `json:"redelivered"`
	Foreign     int `json:"foreign"`
	// OnTrust is the number of events whose effect the harness has only
	// the word of the inbox for: see pipelineResult.
	OnTrust int `json:"effects_on_trust"`
	// LatencyMs runs from the commit that wrote an event to the commit of
	// the handler that processed it.
	LatencyMs latency `json:"latency_ms"`
	// The next four are the worst of all the samples.
	OutboxAgeWorstS   float64 `json:"outbox_age_worst_s"`
	OutboxPendingPeak float64 `json:"outbox_pending_peak"`
	ConsumerLagWorst  float64 `json:"consumer_lag_worst"`
	// WatchdogStalls is the count of the watchdog of the harness, which
	// watches the relay and the consumer of the pipeline.
	WatchdogStalls float64 `json:"watchdog_stalls"`
	// The memory and the goroutines of the harness, which runs the relay
	// and the consumer: the slopes over the last two thirds of the run, the
	// peaks over all of it.
	HarnessRSSSlopeMiBPerMin     float64 `json:"harness_rss_slope_mib_per_min"`
	HarnessRSSPeakMiB            float64 `json:"harness_rss_peak_mib"`
	HarnessGoroutinesSlopePerMin float64 `json:"harness_goroutines_slope_per_min"`
	HarnessGoroutinesPeak        float64 `json:"harness_goroutines_peak"`
}

// measurePipeline turns what the pipeline came to and its samples into the
// numbers the budgets are written in. It fails when there is nothing to
// judge: no event was written, or the samples are too few to tell a slope.
func measurePipeline(p profile, result pipelineResult, samples []pipelineSample) (pipelineOutcome, error) {
	run := time.Duration(p.Duration)

	// A pipeline that carried nothing lost nothing either, and would pass.
	if result.Verdict.Written == 0 {
		return pipelineOutcome{}, errors.New("no event of the pipeline was written")
	}

	rss := make([]point, 0, len(samples))
	goroutines := make([]point, 0, len(samples))
	measured := pipelineOutcome{
		Events:          result.Verdict.Written,
		Dropped:         result.Dropped,
		WriteErrors:     result.WriteErrors,
		FirstWriteError: result.FirstWriteError,
		Lost:            result.Verdict.Lost,
		Duplicates:      result.Verdict.Duplicates,
		OrderViolations: result.Verdict.OrderViolations,
		Repeated:        result.Repeated,
		Redelivered:     result.Redelivered,
		Foreign:         result.Verdict.Foreign,
		OnTrust:         result.OnTrust,
		LatencyMs:       percentiles(result.Verdict.Latencies),
	}
	measured.RatePerSecond = float64(measured.Events) / run.Seconds()
	measured.RateShare = measured.RatePerSecond / float64(p.PipelineRate)
	for _, s := range samples {
		rss = append(rss, point{at: s.At, value: s.RSSBytes / bytesInMiB})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		measured.HarnessRSSPeakMiB = max(measured.HarnessRSSPeakMiB, s.RSSBytes/bytesInMiB)
		measured.HarnessGoroutinesPeak = max(measured.HarnessGoroutinesPeak, s.Goroutines)
		measured.OutboxAgeWorstS = max(measured.OutboxAgeWorstS, s.OutboxAge.Seconds())
		measured.OutboxPendingPeak = max(measured.OutboxPendingPeak, s.OutboxPending)
		measured.ConsumerLagWorst = max(measured.ConsumerLagWorst, s.ConsumerLag)
		measured.WatchdogStalls = max(measured.WatchdogStalls, s.WatchdogStalls)
	}

	var ok bool
	measured.HarnessRSSSlopeMiBPerMin, ok = theilSen(lastTwoThirds(rss, run))
	if !ok {
		return pipelineOutcome{}, fmt.Errorf("%d samples of the pipeline in a run of %s: too few in its last two thirds to tell a slope",
			len(samples), run)
	}
	// Both series come from the same samples: if one has a slope, so has
	// the other.
	measured.HarnessGoroutinesSlopePerMin, _ = theilSen(lastTwoThirds(goroutines, run))
	return measured, nil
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
	var rssPeak, goroutinesPeak, violations, reconcileAge, poolInUse, watchdogStalls float64
	for _, s := range samples {
		rss = append(rss, point{at: s.At, value: s.RSSBytes / bytesInMiB})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		rssPeak = max(rssPeak, s.RSSBytes/bytesInMiB)
		goroutinesPeak = max(goroutinesPeak, s.Goroutines)
		violations = max(violations, s.Violations)
		reconcileAge = max(reconcileAge, s.ReconcileAge.Seconds())
		watchdogStalls = max(watchdogStalls, s.WatchdogStalls)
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
		ServiceWatchdogStalls: watchdogStalls,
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

	// As with the ledger: a profile sets a budget of the pipeline only when
	// it runs one.
	l := o.Pipeline
	if l != nil {
		atMost("events lost", "events", float64(l.Lost), b.PipelineLost)
		atMost("duplicate effects", "effects", float64(l.Duplicates), b.PipelineDuplicates)
		atMost("order violations", "events", float64(l.OrderViolations), b.PipelineOrderViolations)
	}
	// Every watchdog of the run counts: the one of the service, which
	// watches the checks of the ledger, and the one of the harness, which
	// watches the relay and the consumer of the pipeline when there is one.
	stalls := o.ServiceWatchdogStalls
	if l != nil {
		stalls += l.WatchdogStalls
	}
	atMost("watchdog stalls", "stalls", stalls, b.WatchdogStalls)
	if l != nil {
		atMost("outbox age worst", "s", l.OutboxAgeWorstS, b.OutboxAgeWorstS)
		atMost("consumer lag worst", "messages", l.ConsumerLagWorst, b.ConsumerLagWorst)
		atMost("pipeline p50", "ms", l.LatencyMs.P50, b.PipelineLatencyP50Ms)
		atMost("pipeline p99", "ms", l.LatencyMs.P99, b.PipelineLatencyP99Ms)
		if b.PipelineRateShare != nil {
			checks = append(checks, check{
				Name: "pipeline rate", Unit: "% of target", Value: l.RateShare * 100, Budget: *b.PipelineRateShare * 100,
				AtLeast: true, Pass: l.RateShare >= *b.PipelineRateShare,
			})
		}
		atMost("harness RSS slope", "MiB/min", l.HarnessRSSSlopeMiBPerMin, b.HarnessRSSSlopeMiBPerMin)
		atMost("harness goroutines slope", "per min", l.HarnessGoroutinesSlopePerMin, b.HarnessGoroutinesSlopePerMin)
	}

	// One budget, a check for every pool: the wait of one pool is not
	// averaged away by the others.
	for _, pool := range o.PgBouncer {
		atMost("PgBouncer wait worst "+pool.String(), "ms", pool.WaitWorstMs, b.PgBouncerWaitWorstMs)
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
