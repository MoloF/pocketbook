package main

import (
	"fmt"
	"slices"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// measured is a number of a run a budget judges, the worst the run had,
// and what it was measured on.
type measured struct {
	Value float64 `json:"value"`
	Where string  `json:"where,omitempty"`
}

// breach is a budget the run did not hold.
type breach struct {
	Budget string  `json:"budget"`
	Limit  float64 `json:"limit"`
	Value  float64 `json:"value"`
	Where  string  `json:"where,omitempty"`
	// Unmeasured is a budget the run has no number for: a budget nobody
	// checked must not pass for one that held.
	Unmeasured bool `json:"unmeasured,omitempty"`
}

func (b breach) String() string {
	if b.Unmeasured {
		return fmt.Sprintf("%s: not measured", b.Budget)
	}
	text := fmt.Sprintf("%s: %v, budget %v", b.Budget, measure.Round(b.Value), b.Limit)
	if b.Where != "" {
		text += " (" + b.Where + ")"
	}
	return text
}

// atLeast are the budgets a run holds by reaching them; every other one it
// holds by staying at it or under.
var atLeast = map[string]bool{"rate_share": true}

// stepBudgets judge each step of limit and scale, where breaking them finds
// the limit: they do not fail the run.
var stepBudgets = []string{"bet_p99_ms", "bet_errors", "rate_share"}

// judge compares what the run measured with every budget set, but those
// skipped, and returns the breaches in the order of their names.
func judge(b Budgets, outcome map[string]measured, skipped []string) []breach {
	var breaches []breach
	for _, name := range b.set() {
		if slices.Contains(skipped, name) {
			continue
		}
		limit := *b.byName()[name]
		m, found := outcome[name]
		switch {
		case !found:
			breaches = append(breaches, breach{Budget: name, Limit: limit, Unmeasured: true})
		case atLeast[name] && m.Value < limit, !atLeast[name] && m.Value > limit:
			breaches = append(breaches, breach{Budget: name, Limit: limit, Value: m.Value, Where: m.Where})
		}
	}
	return breaches
}

// judgeRun judges what a run read by the budgets, but those skipped. Alerts
// that could not be read leave their budget unmeasured, a breach like any
// budget the run has no number for.
func judgeRun(b Budgets, result runResult, skipped []string) []breach {
	alerts := judgedAlerts(result.Alerts, result.LoadStart, result.LoadEnd)
	outcome := outcomeOf(result.Stand, result.Steps, alerts, result.Money, result.DiskGrowthGiB)
	if result.AlertsUnread != "" {
		delete(outcome, "alerts")
	}
	if s := result.Scenario; s != nil {
		outcome["idempotency_violations"] = measured{Value: float64(s.Bets.IdempotencyViolations)}
		outcome["bets_not_projected"] = measured{Value: float64(s.NotProjected)}
		// A scenario that never returned the stand measured no drain.
		if !s.Timeline.Returned.IsZero() {
			outcome["outbox_drain_s"] = measured{Value: s.OutboxDrainS}
		}
	}
	return judge(b, outcome, skipped)
}

// outcomeOf turns what a run read into the numbers its budgets judge: the
// worst of each, and where it was.
func outcomeOf(stand standOutcome, steps []step, alerts []firedAlert, money moneyOutcome, diskGrowthGiB float64) map[string]measured {
	outcome := map[string]measured{
		"ledger_invariant_violations": {Value: stand.InvariantViolations},
		"dlq_messages":                {Value: stand.DeadLetters},
		"unbalanced_operations":       {Value: float64(money.UnbalancedOperations)},
		"bets_lost":                   {Value: float64(money.BetsLost)},
		"bets_not_held_once":          {Value: float64(money.BetsNotHeldOnce)},
		"disk_growth_gib":             {Value: diskGrowthGiB},
	}
	fired := measured{Value: float64(len(alerts))}
	if len(alerts) > 0 {
		fired.Where = alerts[0].Name
	}
	outcome["alerts"] = fired
	if age := stand.ReconcileAgeWorstS; age != nil {
		oldest := measured{Value: *age}
		if stand.ReconcileNever {
			oldest.Where = "no check of the ledger during the run"
		}
		outcome["reconcile_age_worst_s"] = oldest
	}

	var restarts, killed measured
	for _, r := range stand.Restarts {
		restarts.Value += float64(r.Restarts)
		restarts.Where = r.Container
		if r.OOMKilled {
			killed.Value++
			killed.Where = r.Container
		}
	}
	outcome["restarts"], outcome["oom_kills"] = restarts, killed

	// A slope no container or process had points for is left unmeasured,
	// which fails where it is budgeted: a load too short proves no slope.
	app, stack, share := worstMemory(stand.Memory)
	outcome["working_set_share"] = share
	if app.Where != "" {
		outcome["memory_slope_mib_per_min"] = app
	}
	if stack.Where != "" {
		outcome["stack_memory_slope_mib_per_min"] = stack
	}
	var goroutines measured
	for _, g := range stand.Goroutines {
		if !g.NoSlope && (g.SlopePerMin > goroutines.Value || goroutines.Where == "") {
			goroutines = measured{Value: g.SlopePerMin, Where: g.Pod}
		}
	}
	if goroutines.Where != "" {
		outcome["goroutines_slope_per_min"] = goroutines
	}

	// A run of one step, steady's and a scenario's, is judged by it.
	if len(steps) == 1 {
		outcome["bet_p99_ms"] = measured{Value: steps[0].P99Ms}
		outcome["bet_errors"] = measured{Value: steps[0].Errors}
		outcome["rate_share"] = measured{Value: steps[0].RateShare}
	}
	outcome["refused_share"] = measured{Value: refusedShare(steps)}
	return outcome
}

// refusedShare is the share of the bets of all the steps that were refused
// for their market.
func refusedShare(steps []step) float64 {
	var all step
	for _, s := range steps {
		all.Sent += s.Sent
		all.Refused += s.Refused
	}
	return all.refusedShare()
}

// worstMemory is the steepest slope of the memory of a container of
// Pocketbook and of one of the stack, of those that have one, with Where
// empty when none has, and the highest share of its limit a container's RSS
// reached.
func worstMemory(memory []containerMemory) (app, stack, share measured) {
	for _, c := range memory {
		where := c.Namespace + "/" + c.Pod + "/" + c.Container
		worst := &stack
		if c.Namespace == appNamespace {
			worst = &app
		}
		if !c.NoSlope && (c.SlopeMiBPerMin > worst.Value || worst.Where == "") {
			*worst = measured{Value: c.SlopeMiBPerMin, Where: where}
		}
		if c.LimitMiB > 0 && c.judgedMiB()/c.LimitMiB > share.Value {
			share = measured{Value: c.judgedMiB() / c.LimitMiB, Where: where}
		}
	}
	return app, stack, share
}
