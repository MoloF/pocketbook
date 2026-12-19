package measure

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// K6Summary is the result load/healthz.js writes when the load ends.
type K6Summary struct {
	// Requests is the number of requests that ended, with a reply or not.
	Requests int `json:"requests"`
	// Errors is the number of requests that got anything but 200, hangs
	// included.
	Errors int `json:"errors"`
	// Hangs is the number of requests that got no reply within harness.HangAfter.
	Hangs int `json:"hangs"`
	// Dropped is the number of requests k6 did not start because all its
	// virtual users were still waiting for replies.
	Dropped   int     `json:"dropped"`
	LatencyMs Latency `json:"latency_ms"`
	// SigninRetries and RefreshRetries are k6 users' repeats of POST /signin
	// and POST /token/refresh after a 503.
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
}

// Outcome is what a run measured, in the units of the budgets.
type Outcome struct {
	Requests int `json:"requests"`
	Errors   int `json:"errors"`
	Hangs    int `json:"hangs"`
	Dropped  int `json:"dropped"`
	// RatePerSecond is how many requests ended per second of the run,
	// RateShare the same as a share of the target rate.
	RatePerSecond float64 `json:"rate_per_second"`
	RateShare     float64 `json:"rate_share"`
	LatencyMs     Latency `json:"latency_ms"`
	// SigninRetries and RefreshRetries are k6 users' repeats; k6 signs in
	// and renews only in a run with bets.
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
	// The memory of the service, and its goroutines: the slopes are taken
	// over the last two thirds of the run, the peaks over all of it.
	MemoryOutcome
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
	Bets *BetsOutcome `json:"bets"`
	// Chain is nil when the profile has no feed.
	Chain *ChainOutcome `json:"chain"`
	// PgBouncer has the pools of PgBouncer the samples saw; none when the
	// profile does not judge the waits there.
	PgBouncer []PoolOutcome `json:"pgbouncer"`
	// BFF is nil when the profile places no bets, and BFF does not run.
	BFF *BFFOutcome `json:"bff"`
	// Site is the server of the site and web-proxy; nil in a run without
	// bets, which starts no site.
	Site *SiteOutcome `json:"site,omitempty"`
	// Realtime is nil when the profile places no bets, and realtime-service
	// does not run.
	Realtime *RealtimeOutcome `json:"realtime"`
	// Settlement is nil when the profile places no bets, and
	// settlement-service does not run.
	Settlement *SettlementOutcome `json:"settlement"`
	// Player is nil when the profile places no bets, and player-service
	// does not run; Canary as well, or when the run did not reach it.
	Player *PlayerOutcome  `json:"player"`
	Canary *canary.Outcome `json:"canary"`
	// Keycloak is nil when the profile places no bets: no player signs in.
	Keycloak *KeycloakOutcome `json:"keycloak,omitempty"`
}

// WatchdogStalls is what the watchdogs of the chain counted; a run without a
// feed has none.
func (o Outcome) WatchdogStalls() float64 {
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

// ReadOutcome reads the summary k6 has written and turns it, with the
// samples, the bets and the chain, into the outcome of the run.
func ReadOutcome(
	p profile.Profile, summaryPath string, samples []Sample, bets *BetsOutcome,
	chain *ChainOutcome, chainSamples []ChainSample, realtime *RealtimeOutcome, settlement *SettlementOutcome,
) (Outcome, error) {
	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return Outcome{}, fmt.Errorf("read the summary of k6: %w", err)
	}
	var summary K6Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return Outcome{}, fmt.Errorf("summary of k6 in %s: %w", summaryPath, err)
	}
	return NewOutcome(p, summary, samples, bets, chain, chainSamples, realtime, settlement)
}

// NewOutcome turns what k6, the samples, the bets and the chain say into the
// numbers the budgets are written in. bets is nil when the profile places
// none, chain when it has no feed. It fails when there is nothing to judge:
// no request was sent, no bet was placed, or the samples are too few to tell
// a slope.
func NewOutcome(
	p profile.Profile, summary K6Summary, samples []Sample, bets *BetsOutcome,
	chain *ChainOutcome, chainSamples []ChainSample, realtime *RealtimeOutcome, settlement *SettlementOutcome,
) (Outcome, error) {
	run := time.Duration(p.Duration)

	// A load that sent nothing has no errors either, and would pass.
	if summary.Requests == 0 {
		return Outcome{}, errors.New("k6 sent no requests")
	}
	if bets != nil && bets.Bets == 0 {
		return Outcome{}, errors.New("no bet was placed")
	}

	measured := outcomeOfK6(summary, bets, chain, settlement)
	if err := measured.fromSamples(samples, run); err != nil {
		return Outcome{}, err
	}

	measured.RatePerSecond = float64(summary.Requests) / run.Seconds()
	measured.RateShare = measured.RatePerSecond / float64(p.Rate)
	if bets != nil {
		bets.RatePerSecond = float64(bets.Bets) / run.Seconds()
		bets.RateShare = bets.RatePerSecond / float64(p.BetRate)
	}
	if err := measured.takeChain(chain, chainSamples, run); err != nil {
		return Outcome{}, err
	}
	if err := measured.takeBFF(bets, chainSamples, run); err != nil {
		return Outcome{}, err
	}
	if err := measured.takeRealtime(realtime, chain, chainSamples, run); err != nil {
		return Outcome{}, err
	}
	if err := measured.takeSettlement(settlement, chainSamples, samples, run); err != nil {
		return Outcome{}, err
	}
	return measured, nil
}

// outcomeOfK6 is the outcome as the summary of k6 leaves it, with the groups
// whose dead letters the run judges.
func outcomeOfK6(summary K6Summary, bets *BetsOutcome, chain *ChainOutcome, settlement *SettlementOutcome) Outcome {
	measured := Outcome{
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
		DeadLetters:        map[string]float64{WalletLineGroup: 0, WalletPlayersGroup: 0},
		Bets:               bets,
		Chain:              chain,
	}
	// The consumer of settlement.events runs in wallet-service whenever
	// settlement-service runs.
	if settlement != nil {
		measured.DeadLetters[WalletSettlementGroup] = 0
	}
	return measured
}

// fromSamples fills in what the samples of the service say: its memory and
// its goroutines over the run, the worst of every gauge, and its pools.
func (o *Outcome) fromSamples(samples []Sample, run time.Duration) error {
	memory := memoryTrack{goRuntime: true}
	goroutines := make([]point, 0, len(samples))
	for _, s := range samples {
		memory.add(s.At, memoryReading{rss: s.RSSBytes, footprint: s.FootprintBytes, heap: s.HeapInuseBytes, reserve: s.RuntimeReserveBytes})
		goroutines = append(goroutines, point{at: s.At, value: s.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, s.Goroutines)
		o.InvariantViolations = max(o.InvariantViolations, s.Violations)
		o.ReconcileAgeWorstS = max(o.ReconcileAgeWorstS, s.ReconcileAge.Seconds())
		o.ServiceWatchdogStalls = max(o.ServiceWatchdogStalls, s.WatchdogStalls)
		o.OutboxAgeWorstS = max(o.OutboxAgeWorstS, s.OutboxAge.Seconds())
		o.OutboxPendingPeak = max(o.OutboxPendingPeak, s.OutboxPending)
		o.ConsumerLagWorst = max(o.ConsumerLagWorst, s.ConsumerLag)
		o.ProjectionLagWorstS = max(o.ProjectionLagWorstS, s.ProjectionLag.Seconds())
		o.LineSelectionsPeak = max(o.LineSelectionsPeak, s.LineSelections)
		for _, group := range slices.Collect(maps.Keys(o.DeadLetters)) {
			o.DeadLetters[group] = max(o.DeadLetters[group], s.DeadLetters[group])
		}
		for name, pool := range s.Pools {
			if pool.Max > 0 {
				o.PoolInUsePeakShare[name] = max(o.PoolInUsePeakShare[name], pool.Acquired/pool.Max)
			}
		}
	}

	if len(samples) > 0 {
		first, last := samples[0], samples[len(samples)-1]
		for name, pool := range last.Pools {
			o.PoolAcquireWaits[name] = pool.Waits - first.Pools[name].Waits
			o.PoolAcquireWaitS[name] = pool.WaitSeconds - first.Pools[name].WaitSeconds
		}
	}

	var ok bool
	if o.MemoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of the service in a run of %s: too few in its last two thirds to tell a slope",
			memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, _, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("the service: %w", err)
	}
	return nil
}

// takeChain fills in what the samples of the chain say of line-service and
// feed-simulator; chain is nil in a run without a feed.
func (o *Outcome) takeChain(chain *ChainOutcome, samples []ChainSample, run time.Duration) error {
	if chain == nil {
		return nil
	}
	if err := chain.fromSamples(samples, o.LineSelectionsPeak, run); err != nil {
		return err
	}
	o.DeadLetters[LineGroup] = 0
	for _, s := range samples {
		o.DeadLetters[LineGroup] = max(o.DeadLetters[LineGroup], s.Line.DeadLetters)
	}
	return nil
}

// takeBFF fills in what the samples of the chain say of BFF, which runs with
// the bets and is read by those samples. Its Redis pool is judged with the
// pools of the service.
func (o *Outcome) takeBFF(bets *BetsOutcome, samples []ChainSample, run time.Duration) error {
	if bets == nil || !bets.ThroughBFF {
		return nil
	}
	bff, err := measureBFF(samples, run)
	if err != nil {
		return err
	}
	o.BFF = bff
	o.PoolInUsePeakShare[BFFRedisPool] = bff.RedisPoolPeakShare
	return nil
}

// takeRealtime fills in what the samples of the chain say of
// realtime-service, which runs with the bets too; its copy of the line is
// judged with the other two.
func (o *Outcome) takeRealtime(realtime *RealtimeOutcome, chain *ChainOutcome, samples []ChainSample, run time.Duration) error {
	if realtime == nil {
		return nil
	}
	if err := realtime.fromSamples(samples, run); err != nil {
		return err
	}
	o.Realtime = realtime
	if chain != nil {
		chain.LineSelectionsPeak[RealtimeProcess] = realtime.LineSelectionsPeak
	}
	return nil
}

// takeSettlement fills in what the samples say of settlement-service, which
// runs with the bets: its pool is judged with the other pools, its dead
// letters with the other groups.
func (o *Outcome) takeSettlement(settlement *SettlementOutcome, chainSamples []ChainSample, samples []Sample, run time.Duration) error {
	if settlement == nil {
		return nil
	}
	if err := settlement.fromSamples(chainSamples, samples, run); err != nil {
		return err
	}
	o.Settlement = settlement
	o.PoolInUsePeakShare[SettlementPool] = settlement.PoolPeakShare
	for group, count := range settlement.DeadLetters {
		o.DeadLetters[group] = count
	}
	return nil
}
