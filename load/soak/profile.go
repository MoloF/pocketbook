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

const soakProfile = "soak"

// maxLedgerRate is the highest rate of ledger operations a profile may ask
// for: the harness hands them out by a ticker, one tick an operation.
const maxLedgerRate = 1000

// profile is one way to run the scenario: how hard, for how long, and what
// the run must hold. The profiles are written in the budgets file next to
// the scenario.
type profile struct {
	// Name is the key of the profile in the budgets file.
	Name string `json:"-"`
	// Rate is the number of GET /healthz requests started per second.
	Rate int `json:"rate"`
	// LedgerRate is the number of operations of the ledger the harness
	// starts per second, straight on the database of the stand, while the
	// requests run. Zero: the run has no such operations.
	LedgerRate int `json:"ledger_rate,omitempty"`
	// PipelineRate is the number of events the harness writes per second
	// into the outbox of the stand and carries through Kafka to its own
	// consumer, while the requests run. Zero: the run has no pipeline.
	PipelineRate int `json:"pipeline_rate,omitempty"`
	// Duration is how long the load runs.
	Duration duration `json:"duration"`
	Budgets  budgets  `json:"budgets"`
}

// budgets are the limits of a run. A budget that is not set is not checked;
// the soak profile must set every one of them.
//
// The first eleven are about the requests and about the process of the
// service. The next six are about the operations of the ledger, and are set
// only by a profile that runs them. Three more are about what the service
// says of its ledger and of its pool of connections. The next eleven came
// with the pipeline: ten are about it, and are set only by a profile that
// runs it; the stalls of the watchdogs are counted in the service too. The
// last one came with PgBouncer: the wait for a server connection there.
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
	// over all of it.
	RSSSlopeMiBPerMin     *float64 `json:"rss_slope_mib_per_min,omitempty"`
	RSSPeakMiB            *float64 `json:"rss_peak_mib,omitempty"`
	GoroutinesSlopePerMin *float64 `json:"goroutines_slope_per_min,omitempty"`
	GoroutinesPeak        *float64 `json:"goroutines_peak,omitempty"`
	// RateShare is the share of the target rate the run must reach at least,
	// for example 0.95.
	RateShare *float64 `json:"rate_share,omitempty"`

	LedgerLatencyP50Ms   *float64 `json:"ledger_latency_p50_ms,omitempty"`
	LedgerLatencyP95Ms   *float64 `json:"ledger_latency_p95_ms,omitempty"`
	LedgerLatencyP99Ms   *float64 `json:"ledger_latency_p99_ms,omitempty"`
	LedgerLatencyWorstMs *float64 `json:"ledger_latency_worst_ms,omitempty"`
	// LedgerErrors is the number of operations that may fail. A hold
	// refused for insufficient funds did not fail: it was answered.
	LedgerErrors *float64 `json:"ledger_errors,omitempty"`
	// LedgerRateShare is the share of the target rate of the operations the
	// run must reach at least.
	LedgerRateShare *float64 `json:"ledger_rate_share,omitempty"`

	// InvariantViolations is the highest value the metric
	// ledger_invariant_violations of the service may show in a sample.
	InvariantViolations *float64 `json:"ledger_invariant_violations,omitempty"`
	// ReconcileAgeWorstS is how old, in seconds, the last successful check
	// of the ledger may be in a sample: a service that keeps checking keeps
	// it under its interval.
	ReconcileAgeWorstS *float64 `json:"reconcile_age_worst_s,omitempty"`
	// PoolInUseShare is the share of its pool of connections the service
	// may have in use in a sample, for example 0.9.
	PoolInUseShare *float64 `json:"pool_in_use_share,omitempty"`

	// PipelineLost is the number of events that may have no effect once
	// the pipeline was given its time after the last write.
	PipelineLost *float64 `json:"pipeline_lost,omitempty"`
	// PipelineDuplicates is the number of effects an event may have beyond
	// its first: a delivery the inbox did not drop.
	PipelineDuplicates *float64 `json:"pipeline_duplicates,omitempty"`
	// PipelineOrderViolations is the number of events that may have their
	// effect after a later event of their key had its own.
	PipelineOrderViolations *float64 `json:"pipeline_order_violations,omitempty"`
	// WatchdogStalls is the number of stalls the watchdogs of the run may
	// report, all of them together: the one of the service, which watches
	// the checks of its ledger, and the one of the harness, which watches
	// the relay and the consumer of the pipeline. It needs no pipeline: the
	// service has its watchdog either way.
	WatchdogStalls *float64 `json:"watchdog_stalls,omitempty"`
	// OutboxAgeWorstS is how long, in seconds, the oldest event of the
	// outbox that is not sent yet may have waited in a sample.
	OutboxAgeWorstS *float64 `json:"outbox_age_worst_s,omitempty"`
	// ConsumerLagWorst is the number of messages the consumer may be behind
	// the end of its topic in a sample, all partitions together.
	ConsumerLagWorst *float64 `json:"consumer_lag_worst,omitempty"`
	// The latency of the pipeline runs from the commit that wrote an event
	// to the commit of the handler that processed it.
	PipelineLatencyP50Ms *float64 `json:"pipeline_latency_p50_ms,omitempty"`
	PipelineLatencyP99Ms *float64 `json:"pipeline_latency_p99_ms,omitempty"`
	// PipelineRateShare is the share of the target rate of the events the
	// run must reach at least.
	PipelineRateShare *float64 `json:"pipeline_rate_share,omitempty"`
	// The harness runs the relay and the consumer in its own process, so a
	// leak of either shows in its memory and its goroutines. The slopes are
	// judged over the last two thirds of the run.
	HarnessRSSSlopeMiBPerMin     *float64 `json:"harness_rss_slope_mib_per_min,omitempty"`
	HarnessGoroutinesSlopePerMin *float64 `json:"harness_goroutines_slope_per_min,omitempty"`

	// PgBouncerWaitWorstMs is how long, in milliseconds, a client may wait
	// for a server connection in PgBouncer, in every pool on its own: the
	// longest wait of a client still waiting (maxwait of SHOW POOLS) in a
	// sample.
	PgBouncerWaitWorstMs *float64 `json:"pgbouncer_wait_worst_ms,omitempty"`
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
		{"rss_slope_mib_per_min", b.RSSSlopeMiBPerMin},
		{"rss_peak_mib", b.RSSPeakMiB},
		{"goroutines_slope_per_min", b.GoroutinesSlopePerMin},
		{"goroutines_peak", b.GoroutinesPeak},
		{"rate_share", b.RateShare},
		{"ledger_latency_p50_ms", b.LedgerLatencyP50Ms},
		{"ledger_latency_p95_ms", b.LedgerLatencyP95Ms},
		{"ledger_latency_p99_ms", b.LedgerLatencyP99Ms},
		{"ledger_latency_worst_ms", b.LedgerLatencyWorstMs},
		{"ledger_errors", b.LedgerErrors},
		{"ledger_rate_share", b.LedgerRateShare},
		{"ledger_invariant_violations", b.InvariantViolations},
		{"reconcile_age_worst_s", b.ReconcileAgeWorstS},
		{"pool_in_use_share", b.PoolInUseShare},
		{"pipeline_lost", b.PipelineLost},
		{"pipeline_duplicates", b.PipelineDuplicates},
		{"pipeline_order_violations", b.PipelineOrderViolations},
		{"watchdog_stalls", b.WatchdogStalls},
		{"outbox_age_worst_s", b.OutboxAgeWorstS},
		{"consumer_lag_worst", b.ConsumerLagWorst},
		{"pipeline_latency_p50_ms", b.PipelineLatencyP50Ms},
		{"pipeline_latency_p99_ms", b.PipelineLatencyP99Ms},
		{"pipeline_rate_share", b.PipelineRateShare},
		{"harness_rss_slope_mib_per_min", b.HarnessRSSSlopeMiBPerMin},
		{"harness_goroutines_slope_per_min", b.HarnessGoroutinesSlopePerMin},
		{"pgbouncer_wait_worst_ms", b.PgBouncerWaitWorstMs},
	}
}

// ofLedgerOperations lists the budgets that only a run with operations of
// the ledger can be judged by.
func (b budgets) ofLedgerOperations() []namedBudget {
	return []namedBudget{
		{"ledger_latency_p50_ms", b.LedgerLatencyP50Ms},
		{"ledger_latency_p95_ms", b.LedgerLatencyP95Ms},
		{"ledger_latency_p99_ms", b.LedgerLatencyP99Ms},
		{"ledger_latency_worst_ms", b.LedgerLatencyWorstMs},
		{"ledger_errors", b.LedgerErrors},
		{"ledger_rate_share", b.LedgerRateShare},
	}
}

// ofPipeline lists the budgets that only a run with the pipeline can be
// judged by.
func (b budgets) ofPipeline() []namedBudget {
	return []namedBudget{
		{"pipeline_lost", b.PipelineLost},
		{"pipeline_duplicates", b.PipelineDuplicates},
		{"pipeline_order_violations", b.PipelineOrderViolations},
		{"outbox_age_worst_s", b.OutboxAgeWorstS},
		{"consumer_lag_worst", b.ConsumerLagWorst},
		{"pipeline_latency_p50_ms", b.PipelineLatencyP50Ms},
		{"pipeline_latency_p99_ms", b.PipelineLatencyP99Ms},
		{"pipeline_rate_share", b.PipelineRateShare},
		{"harness_rss_slope_mib_per_min", b.HarnessRSSSlopeMiBPerMin},
		{"harness_goroutines_slope_per_min", b.HarnessGoroutinesSlopePerMin},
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
	if p.Rate <= 0 {
		return fmt.Errorf("rate is %d, want a positive number of requests per second", p.Rate)
	}
	if p.LedgerRate < 0 || p.LedgerRate > maxLedgerRate {
		return fmt.Errorf("ledger_rate is %d, want a number of operations per second from 0 to %d", p.LedgerRate, maxLedgerRate)
	}
	if p.PipelineRate < 0 || p.PipelineRate > maxPipelineRate {
		return fmt.Errorf("pipeline_rate is %d, want a number of events per second from 0 to %d", p.PipelineRate, maxPipelineRate)
	}
	if p.Duration <= 0 {
		return fmt.Errorf("duration is %s, want a positive one", time.Duration(p.Duration))
	}

	set := 0
	for _, budget := range p.Budgets.named() {
		switch {
		case budget.value == nil:
			if p.Name == soakProfile {
				return fmt.Errorf("budget %s is not set: a soak checks every budget", budget.name)
			}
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
		{"ledger_rate_share", p.Budgets.LedgerRateShare},
		{"pool_in_use_share", p.Budgets.PoolInUseShare},
		{"pipeline_rate_share", p.Budgets.PipelineRateShare},
	} {
		if share.value != nil && *share.value > 1 {
			return fmt.Errorf("budget %s is %v, want a share between 0 and 1", share.name, *share.value)
		}
	}
	// A budget with nothing to measure would hold whatever the ledger does.
	if p.LedgerRate == 0 {
		for _, budget := range p.Budgets.ofLedgerOperations() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and ledger_rate is not: the run would have no operation of the ledger to judge", budget.name)
			}
		}
	}

	// The same for the pipeline: without it the harness runs neither a relay
	// nor a consumer, and has no event to lose.
	if p.PipelineRate == 0 {
		for _, budget := range p.Budgets.ofPipeline() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and pipeline_rate is not: the run would have no pipeline to judge", budget.name)
			}
		}
	}

	// The rule is about the budget, not the name of the profile. A soak sets
	// every budget, so a short soak is refused here too.
	for _, slope := range []namedBudget{
		{"rss_slope_mib_per_min", p.Budgets.RSSSlopeMiBPerMin},
		{"harness_rss_slope_mib_per_min", p.Budgets.HarnessRSSSlopeMiBPerMin},
	} {
		if slope.value != nil && time.Duration(p.Duration) < minGrowthRun {
			return fmt.Errorf("a run of %s with the budget %s is refused: memory growth is not judged on a run shorter than %s",
				time.Duration(p.Duration), slope.name, minGrowthRun)
		}
	}
	return nil
}
