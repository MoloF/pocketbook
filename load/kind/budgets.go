package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/profile"
)

// The profiles a budgets file holds, each by its name.
const (
	// steady loads the stand at one rate for a long time and judges its
	// memory, goroutines, restarts and alerts.
	profileSteady = "steady"
	// limit raises the rate step by step to the last step the stand keeps.
	profileLimit = "limit"
	// scale searches the limit at each count of wallet-service's replicas.
	profileScale = "scale"
	// scenario breaks a part of the stand under a load and judges what the
	// clients saw, the alerts and the money.
	profileScenario = "scenario"
)

// perPlayerRate is the most bets a second one player of a run may place:
// half the limit BFF holds a player to, BFF_RATE_LIMIT_PER_SECOND 20, so a
// burst of one player never reaches it.
const perPlayerRate = 10

// Profile is one run of the kind stand under load and the budgets it is
// judged by.
type Profile struct {
	// Name is the profile's name in the file.
	Name string `json:"-"`

	// BetRate is the bets a second of steady and of the load beside a
	// scenario, for Duration after the warm-up of the site.
	BetRate  int              `json:"bet_rate,omitempty"`
	Duration profile.Duration `json:"duration,omitempty"`

	// The steps of limit and scale: from StartRate bets a second up by
	// RateStep to MaxRate, StepDuration each.
	StartRate    int              `json:"start_rate,omitempty"`
	RateStep     int              `json:"rate_step,omitempty"`
	MaxRate      int              `json:"max_rate,omitempty"`
	StepDuration profile.Duration `json:"step_duration,omitempty"`

	// Replicas are the counts of wallet-service's replicas scale searches
	// the limit at, in order.
	Replicas []int `json:"replicas,omitempty"`

	// SiteRate is the pages of the site a second beside the bets; the site
	// is warmed up with them for SiteWarmup before the bets start.
	SiteRate   int              `json:"site_rate,omitempty"`
	SiteWarmup profile.Duration `json:"site_warmup,omitempty"`

	// Players is how many players of one brand the run signs up and bets
	// as; MaxVUs is the most bets k6 may have in flight at once.
	Players int `json:"players"`
	MaxVUs  int `json:"max_vus"`

	Budgets Budgets `json:"budgets"`
}

// Budgets are what a run must hold. A budget that is not set is not
// checked, and every profile has to set those requiredBudgets names for it.
// The rate, the time and the failures of the bets judge steady's whole load
// and each step of limit and scale, where they find the limit instead of
// failing the run.
type Budgets struct {
	// Restarts counts the containers of the stand that restarted during the
	// run and the pods made anew in it, an evicted one among them; OOMKills
	// those the kernel killed for memory.
	Restarts *float64 `json:"restarts,omitempty"`
	OOMKills *float64 `json:"oom_kills,omitempty"`
	// Alerts counts the alerts with a severity that reached Alertmanager.
	Alerts *float64 `json:"alerts,omitempty"`

	// MemorySlopeMiBPerMin is how fast the working set of a container of
	// Pocketbook may grow, the Theil-Sen slope of its floor over the last
	// two thirds of the load (memoryFloor); StackMemorySlopeMiBPerMin the
	// same of the operators, the data and the observability. Either needs
	// a load of minSlopeLoad at least.
	MemorySlopeMiBPerMin      *float64 `json:"memory_slope_mib_per_min,omitempty"`
	StackMemorySlopeMiBPerMin *float64 `json:"stack_memory_slope_mib_per_min,omitempty"`
	// GoroutinesSlopePerMin is how fast the goroutines of a Go process may
	// grow: the slope of their floor, as the soak takes it.
	GoroutinesSlopePerMin *float64 `json:"goroutines_slope_per_min,omitempty"`
	// WorkingSetShare is the share of its memory limit a container's RSS may
	// reach. The name is older than the measure: the working set counts the
	// cache of files, which the kernel gives back before it kills a
	// container for memory.
	WorkingSetShare *float64 `json:"working_set_share,omitempty"`

	// BetP99Ms is the 99th percentile of the time of an accepted POST /bets
	// through web-proxy; BetErrors the bets that may fail; RateShare the
	// share of the target rate the bets must reach at least; RefusedShare
	// the share of the bets that may be refused for a market closed since
	// the catalog was read.
	BetP99Ms     *float64 `json:"bet_p99_ms,omitempty"`
	BetErrors    *float64 `json:"bet_errors,omitempty"`
	RateShare    *float64 `json:"rate_share,omitempty"`
	RefusedShare *float64 `json:"refused_share,omitempty"`

	// The money: the highest ledger_invariant_violations of the run, and
	// how old the last check behind it may get, ReconcileAgeWorstS; the
	// operations whose entries do not sum to zero; the bets k6 saw accepted
	// that the database does not have; the bets of the run without exactly
	// one hold; and the messages sent to a dead-letter topic.
	LedgerInvariantViolations *float64 `json:"ledger_invariant_violations,omitempty"`
	ReconcileAgeWorstS        *float64 `json:"reconcile_age_worst_s,omitempty"`
	UnbalancedOperations      *float64 `json:"unbalanced_operations,omitempty"`
	BetsLost                  *float64 `json:"bets_lost,omitempty"`
	BetsNotHeldOnce           *float64 `json:"bets_not_held_once,omitempty"`
	DeadLetters               *float64 `json:"dlq_messages,omitempty"`

	// A failure scenario's own: the logical bets with more than one bet in
	// the database, the bets settlement-service has not projected, and how
	// many seconds after the return the outboxes took to empty.
	IdempotencyViolations *float64 `json:"idempotency_violations,omitempty"`
	BetsNotProjected      *float64 `json:"bets_not_projected,omitempty"`
	OutboxDrainS          *float64 `json:"outbox_drain_s,omitempty"`

	// DiskGrowthGiB is how much the disk of the Docker VM may fill during
	// the run.
	DiskGrowthGiB *float64 `json:"disk_growth_gib,omitempty"`
}

// moneyBudgets are those every profile sets: no run may lose money or a bet.
var moneyBudgets = []string{
	"ledger_invariant_violations", "reconcile_age_worst_s", "unbalanced_operations", "bets_lost", "bets_not_held_once", "dlq_messages",
}

// requiredBudgets are the budgets each profile must set.
var requiredBudgets = map[string][]string{
	profileSteady: append([]string{
		"restarts", "oom_kills", "alerts", "memory_slope_mib_per_min", "stack_memory_slope_mib_per_min",
		"goroutines_slope_per_min", "working_set_share", "bet_p99_ms", "bet_errors", "rate_share", "refused_share", "disk_growth_gib",
	}, moneyBudgets...),
	profileLimit:    append([]string{"restarts", "oom_kills", "bet_p99_ms", "bet_errors", "rate_share", "refused_share"}, moneyBudgets...),
	profileScale:    append([]string{"restarts", "oom_kills", "bet_p99_ms", "bet_errors", "rate_share", "refused_share"}, moneyBudgets...),
	profileScenario: append([]string{"idempotency_violations", "bets_not_projected", "outbox_drain_s"}, moneyBudgets...),
}

// loadProfile reads the profile of the name from the budgets file at path
// and checks it before anything runs.
func loadProfile(path, name string) (Profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Profile{}, fmt.Errorf("read budgets: %w", err)
	}
	// A misspelled budget would otherwise be skipped in silence, and its
	// check with it.
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var profiles map[string]Profile
	if err := decoder.Decode(&profiles); err != nil {
		return Profile{}, fmt.Errorf("budgets file %s: %w", path, err)
	}
	p, found := profiles[name]
	if !found {
		return Profile{}, fmt.Errorf("budgets file %s has no profile %q", path, name)
	}
	p.Name = name
	if err := p.validate(); err != nil {
		return Profile{}, fmt.Errorf("profile %s in %s: %w", name, path, err)
	}
	return p, nil
}

func (p Profile) validate() error {
	required, known := requiredBudgets[p.Name]
	if !known {
		return fmt.Errorf("no such profile: want %s, %s, %s or %s", profileSteady, profileLimit, profileScale, profileScenario)
	}
	var problems []error
	if p.Name == profileSteady || p.Name == profileScenario {
		problems = p.validateRate()
	} else {
		problems = p.validateSteps()
	}
	// The players are counted against the top rate, which only rates that
	// hold tell.
	if len(problems) == 0 {
		problems = p.validateLoad()
	}
	if (p.Budgets.MemorySlopeMiBPerMin != nil || p.Budgets.StackMemorySlopeMiBPerMin != nil) && p.load() < minSlopeLoad {
		problems = append(problems, fmt.Errorf("a slope of memory needs a load of %s at least, its floor the lowest of %s: this one is %s",
			minSlopeLoad, memoryFloorSpan, p.load()))
	}
	var missing []string
	for _, name := range required {
		if !slices.Contains(p.Budgets.set(), name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		problems = append(problems, fmt.Errorf("budgets missing: %s", strings.Join(missing, ", ")))
	}
	return errors.Join(problems...)
}

func (p Profile) validateRate() []error {
	var problems []error
	if p.BetRate <= 0 || p.Duration <= 0 {
		problems = append(problems, errors.New("bet_rate and duration must be positive"))
	}
	if p.StartRate != 0 || p.RateStep != 0 || p.MaxRate != 0 || p.StepDuration != 0 || len(p.Replicas) != 0 {
		problems = append(problems, errors.New("the steps and the replicas belong to limit and scale"))
	}
	return problems
}

// validateLoad checks the players, the VUs and the pages beside the bets.
func (p Profile) validateLoad() []error {
	var problems []error
	if p.Players <= 0 || p.MaxVUs < p.Players {
		problems = append(problems, errors.New("players must be positive, and max_vus as many at least: a VU plays one player"))
	} else if top := p.topRate(); top > p.Players*perPlayerRate {
		need := (top + perPlayerRate - 1) / perPlayerRate
		problems = append(problems, fmt.Errorf("%d bets a second need %d players at least: BFF lets a player place 20 a second", top, need))
	}
	if p.SiteRate < 0 || p.SiteWarmup < 0 || (p.SiteWarmup > 0 && p.SiteRate == 0) {
		problems = append(problems, errors.New("site_rate and site_warmup must not be negative, and a warm-up needs site_rate"))
	}
	return problems
}

func (p Profile) validateSteps() []error {
	var problems []error
	if p.BetRate != 0 || p.Duration != 0 {
		problems = append(problems, errors.New("bet_rate and duration belong to steady and scenario"))
	}
	if p.StartRate <= 0 || p.RateStep <= 0 || p.StepDuration <= 0 || p.MaxRate < p.StartRate || (p.MaxRate-p.StartRate)%p.RateStep != 0 {
		problems = append(problems, errors.New("start_rate, rate_step and step_duration must be positive, and max_rate start_rate plus whole steps"))
	}
	if p.Name == profileScale && len(p.Replicas) == 0 {
		problems = append(problems, errors.New("scale needs the replicas to search the limit at"))
	}
	if p.Name == profileLimit && len(p.Replicas) != 0 {
		problems = append(problems, errors.New("the replicas belong to scale"))
	}
	for _, n := range p.Replicas {
		if n < 1 {
			problems = append(problems, fmt.Errorf("replicas: %d is not a count of replicas", n))
		}
	}
	return problems
}

// steps are the rates of the run's steps of bets, in order: one for steady
// and scenario.
func (p Profile) steps() []int {
	if p.StartRate == 0 {
		return []int{p.BetRate}
	}
	var rates []int
	for rate := p.StartRate; rate <= p.MaxRate; rate += p.RateStep {
		rates = append(rates, rate)
	}
	return rates
}

// stepDuration is how long each step of bets lasts: the whole load of
// steady and scenario.
func (p Profile) stepDuration() time.Duration {
	if p.StartRate == 0 {
		return time.Duration(p.Duration)
	}
	return time.Duration(p.StepDuration)
}

// minSlopeLoad is the shortest load a slope of memory is taken over: its
// floor starts once memoryFloorSpan lies behind a sample, and a third of the
// load at least has to lie past that.
const minSlopeLoad = memoryFloorSpan * 3 / 2

// load is how long the bets of the profile last at most.
func (p Profile) load() time.Duration {
	return time.Duration(len(p.steps())) * p.stepDuration()
}

func (p Profile) topRate() int {
	return slices.Max(p.steps())
}

// set names the budgets that are set, as the file writes them.
func (b Budgets) set() []string {
	var names []string
	for name, value := range b.byName() {
		if value != nil {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// byName is every budget by the name the file writes it under.
func (b Budgets) byName() map[string]*float64 {
	return map[string]*float64{
		"restarts":                       b.Restarts,
		"oom_kills":                      b.OOMKills,
		"alerts":                         b.Alerts,
		"memory_slope_mib_per_min":       b.MemorySlopeMiBPerMin,
		"stack_memory_slope_mib_per_min": b.StackMemorySlopeMiBPerMin,
		"goroutines_slope_per_min":       b.GoroutinesSlopePerMin,
		"working_set_share":              b.WorkingSetShare,
		"bet_p99_ms":                     b.BetP99Ms,
		"bet_errors":                     b.BetErrors,
		"rate_share":                     b.RateShare,
		"refused_share":                  b.RefusedShare,
		"ledger_invariant_violations":    b.LedgerInvariantViolations,
		"reconcile_age_worst_s":          b.ReconcileAgeWorstS,
		"unbalanced_operations":          b.UnbalancedOperations,
		"bets_lost":                      b.BetsLost,
		"bets_not_held_once":             b.BetsNotHeldOnce,
		"dlq_messages":                   b.DeadLetters,
		"idempotency_violations":         b.IdempotencyViolations,
		"bets_not_projected":             b.BetsNotProjected,
		"outbox_drain_s":                 b.OutboxDrainS,
		"disk_growth_gib":                b.DiskGrowthGiB,
	}
}
