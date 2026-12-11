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

// maxBetRate is the highest rate of bets, reads, states of the line or of
// the players a profile may ask for: the harness hands each out by a
// ticker, one tick a call.
const maxBetRate = 1000

// profile is one way to run the scenario: how hard, for how long, and what
// the run must hold. The profiles are written in the budgets file next to
// the scenario.
type profile struct {
	// Name is the key of the profile in the budgets file.
	Name string `json:"-"`
	// Rate is the number of GET /healthz requests started per second.
	Rate int `json:"rate"`
	// BetRate is the number of PlaceBet calls the harness starts per
	// second, over gRPC straight to the service, while the requests run.
	// Zero: the run places no bets, and the four rates below are zero too.
	BetRate int `json:"bet_rate,omitempty"`
	// ReadRate is the number of GetBalance and GetBet calls per second.
	ReadRate int `json:"read_rate,omitempty"`
	// LineRate is the number of states of the line, LineUpdated, the
	// harness publishes per second to line.odds, in place of line-service.
	LineRate int `json:"line_rate,omitempty"`
	// PlayerRate is the number of states of a player, PlayerUpdated, the
	// harness publishes per second to player.events, in place of
	// player-service.
	PlayerRate int `json:"player_rate,omitempty"`
	// Duration is how long the load runs.
	Duration duration `json:"duration"`
	Budgets  budgets  `json:"budgets"`
}

// budgets are the limits of a run. A budget that is not set is not checked;
// the soak profile must set every one of them.
//
// The first eleven are about the requests and about the process of the
// service. The next three are about what the service says of its ledger and
// of its pools of connections, then the stalls of its watchdog, the age of
// its outbox and the lag of its consumer, the lag of its copy of the line.
// Eleven are about the bets and their events, and are set only by a profile
// that places bets. The last two are about the waits in PgBouncer.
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

	// InvariantViolations is the highest value the metric
	// ledger_invariant_violations of the service may show in a sample.
	InvariantViolations *float64 `json:"ledger_invariant_violations,omitempty"`
	// ReconcileAgeWorstS is how old, in seconds, the last successful check
	// of the ledger may be in a sample: a service that keeps checking keeps
	// it under its interval.
	ReconcileAgeWorstS *float64 `json:"reconcile_age_worst_s,omitempty"`
	// PoolInUseShare is the share of a pool of connections the service may
	// have in use in a sample, for example 0.9: for each of its pools.
	PoolInUseShare *float64 `json:"pool_in_use_share,omitempty"`
	// WatchdogStalls is the number of stalls the watchdog of the service may
	// report, all its loops together.
	WatchdogStalls *float64 `json:"watchdog_stalls,omitempty"`
	// OutboxAgeWorstS is how long, in seconds, the oldest event of the
	// outbox of the service that is not sent yet may have waited in a
	// sample.
	OutboxAgeWorstS *float64 `json:"outbox_age_worst_s,omitempty"`
	// ConsumerLagWorst is the number of messages the consumer of
	// player.events may be behind the end of its topic in a sample, all
	// partitions together.
	ConsumerLagWorst *float64 `json:"consumer_lag_worst,omitempty"`
	// ProjectionLagWorstS is how far behind line.odds, in seconds, the copy
	// of the line may be in a sample: projection_lag_seconds.
	ProjectionLagWorstS *float64 `json:"projection_lag_worst_s,omitempty"`

	// The time of a PlaceBet call, from its start to its answer.
	BetLatencyP50Ms   *float64 `json:"bet_latency_p50_ms,omitempty"`
	BetLatencyP95Ms   *float64 `json:"bet_latency_p95_ms,omitempty"`
	BetLatencyP99Ms   *float64 `json:"bet_latency_p99_ms,omitempty"`
	BetLatencyWorstMs *float64 `json:"bet_latency_worst_ms,omitempty"`
	// BetErrors is the number of calls of the API that may fail: anything
	// but an answer, a refusal by a rule included, and ABORTED to a repeat
	// of a key sent while its first request ran.
	BetErrors *float64 `json:"bet_errors,omitempty"`
	// BetRateShare is the share of the target rate of the bets the run must
	// reach at least.
	BetRateShare *float64 `json:"bet_rate_share,omitempty"`
	// IdempotencyViolations is the number of keys that may have got two
	// answers, or other than one bet, one hold and one key in the database.
	IdempotencyViolations *float64 `json:"idempotency_violations,omitempty"`
	// EventsLost is the number of events of the bets and the balances that
	// may not have reached the harness once it was given its time after
	// the load; EventsDuplicateEffects the number of events beyond the
	// first one of a bet or of an operation of the ledger.
	EventsLost             *float64 `json:"events_lost,omitempty"`
	EventsDuplicateEffects *float64 `json:"events_duplicate_effects,omitempty"`
	// The time of BetAccepted, from the answer to PlaceBet to the moment
	// the harness reads the event from bet.events.
	EventLatencyP50Ms *float64 `json:"event_latency_p50_ms,omitempty"`
	EventLatencyP99Ms *float64 `json:"event_latency_p99_ms,omitempty"`

	// PgBouncerWaitWorstMs is how long, in milliseconds, a client may wait
	// for a server connection in PgBouncer, in every pool on its own: the
	// longest wait of a client still waiting (maxwait of SHOW POOLS) in a
	// sample.
	PgBouncerWaitWorstMs *float64 `json:"pgbouncer_wait_worst_ms,omitempty"`
	// PgBouncerWaitPerXactMs is how long a transaction may have waited for
	// a server connection on average over the run, in milliseconds, in
	// every pool on its own: total_wait_time over total_xact_count of SHOW
	// STATS, from the first sample to the last.
	PgBouncerWaitPerXactMs *float64 `json:"pgbouncer_wait_per_xact_ms,omitempty"`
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
		{"ledger_invariant_violations", b.InvariantViolations},
		{"reconcile_age_worst_s", b.ReconcileAgeWorstS},
		{"pool_in_use_share", b.PoolInUseShare},
		{"watchdog_stalls", b.WatchdogStalls},
		{"outbox_age_worst_s", b.OutboxAgeWorstS},
		{"consumer_lag_worst", b.ConsumerLagWorst},
		{"projection_lag_worst_s", b.ProjectionLagWorstS},
		{"bet_latency_p50_ms", b.BetLatencyP50Ms},
		{"bet_latency_p95_ms", b.BetLatencyP95Ms},
		{"bet_latency_p99_ms", b.BetLatencyP99Ms},
		{"bet_latency_worst_ms", b.BetLatencyWorstMs},
		{"bet_errors", b.BetErrors},
		{"bet_rate_share", b.BetRateShare},
		{"idempotency_violations", b.IdempotencyViolations},
		{"events_lost", b.EventsLost},
		{"events_duplicate_effects", b.EventsDuplicateEffects},
		{"event_latency_p50_ms", b.EventLatencyP50Ms},
		{"event_latency_p99_ms", b.EventLatencyP99Ms},
		{"pgbouncer_wait_worst_ms", b.PgBouncerWaitWorstMs},
		{"pgbouncer_wait_per_xact_ms", b.PgBouncerWaitPerXactMs},
	}
}

// ofBets lists the budgets that only a run that places bets can be judged
// by.
func (b budgets) ofBets() []namedBudget {
	return []namedBudget{
		{"bet_latency_p50_ms", b.BetLatencyP50Ms},
		{"bet_latency_p95_ms", b.BetLatencyP95Ms},
		{"bet_latency_p99_ms", b.BetLatencyP99Ms},
		{"bet_latency_worst_ms", b.BetLatencyWorstMs},
		{"bet_errors", b.BetErrors},
		{"bet_rate_share", b.BetRateShare},
		{"idempotency_violations", b.IdempotencyViolations},
		{"events_lost", b.EventsLost},
		{"events_duplicate_effects", b.EventsDuplicateEffects},
		{"event_latency_p50_ms", b.EventLatencyP50Ms},
		{"event_latency_p99_ms", b.EventLatencyP99Ms},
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
	for _, rate := range []struct {
		name  string
		value int
	}{
		{"bet_rate", p.BetRate},
		{"read_rate", p.ReadRate},
		{"line_rate", p.LineRate},
		{"player_rate", p.PlayerRate},
	} {
		if rate.value < 0 || rate.value > maxBetRate {
			return fmt.Errorf("%s is %d, want a number per second from 0 to %d", rate.name, rate.value, maxBetRate)
		}
	}
	// The bets need the line and the players to be placed against: a run
	// with one of them and not the other has nothing sensible to measure.
	placesBets := p.BetRate > 0
	for _, rate := range []int{p.ReadRate, p.LineRate, p.PlayerRate} {
		if (rate > 0) != placesBets {
			return errors.New("bet_rate, read_rate, line_rate and player_rate are all set or all zero")
		}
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
		{"bet_rate_share", p.Budgets.BetRateShare},
		{"pool_in_use_share", p.Budgets.PoolInUseShare},
	} {
		if share.value != nil && *share.value > 1 {
			return fmt.Errorf("budget %s is %v, want a share between 0 and 1", share.name, *share.value)
		}
	}
	// A budget with nothing to measure would hold whatever the bets do.
	if !placesBets {
		for _, budget := range p.Budgets.ofBets() {
			if budget.value != nil {
				return fmt.Errorf("budget %s is set and bet_rate is not: the run would have no bet to judge", budget.name)
			}
		}
	}

	// The rule is about the budget, not the name of the profile. A soak sets
	// every budget, so a short soak is refused here too.
	if p.Budgets.RSSSlopeMiBPerMin != nil && time.Duration(p.Duration) < minGrowthRun {
		return fmt.Errorf("a run of %s with the budget rss_slope_mib_per_min is refused: memory growth is not judged on a run shorter than %s",
			time.Duration(p.Duration), minGrowthRun)
	}
	return nil
}
