package main

import (
	"fmt"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// step is one step of the bets: its target rate, what k6 counted of the
// bets that started in it, and the stand's signals over it.
type step struct {
	// Rate is the target, bets a second.
	Rate     int     `json:"rate"`
	Sent     float64 `json:"sent"`
	Accepted float64 `json:"accepted"`
	// Refused are the bets refused for a market that closed since the
	// catalog was read; Errors every other bet that was not accepted, and
	// Failures those by their answer: a refusal's code, a class of status,
	// none at all.
	Refused  float64            `json:"refused"`
	Errors   float64            `json:"errors"`
	Failures map[string]float64 `json:"failures,omitempty"`
	// Interrupted are the bets sent and never answered because the step or
	// the run ended under them. In limit and scale they judge nothing; a run
	// of one step counts them among its Errors as well.
	Interrupted float64 `json:"interrupted,omitempty"`
	// The time of an accepted POST /bets through web-proxy, as k6 saw it.
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
	// RateShare is the bets sent over the target of the whole step: k6
	// drops the bets it has no free VU for.
	RateShare float64 `json:"rate_share"`
	// Held tells whether the step held the rule of a step; Broken names
	// the part it broke, empty when it held. A step the run never reached
	// is neither held nor broken.
	Held    bool               `json:"held"`
	Broken  string             `json:"broken,omitempty"`
	Signals map[string]float64 `json:"signals,omitempty"`
}

// ran tells whether the run reached the step.
func (s step) ran() bool {
	return s.Sent > 0
}

// refusedShare is the share of the bets sent that were refused for their
// market.
func (s step) refusedShare() float64 {
	if s.Sent == 0 {
		return 0
	}
	return s.Refused / s.Sent
}

// judgeStep judges a step by the rule of a step: at most BetErrors failed,
// the 99th percentile of the accepted bets at most BetP99Ms, and at least
// RateShare of the target rate sent. The bets refused for their market are
// not its business: the feed closes markets in bursts, a step of a minute
// has few bets, and a correct refusal says nothing of capacity. The run
// judges them over all its steps. A budget the profile does not set is not
// judged: the background of a failure scenario is no measure of capacity.
// It returns the step with Held and Broken set.
func judgeStep(s step, b Budgets) step {
	s.Held, s.Broken = false, ""
	switch {
	case !s.ran():
		return s
	case b.BetErrors != nil && s.Errors > *b.BetErrors:
		s.Broken = fmt.Sprintf("%v bets failed, at most %v", s.Errors, *b.BetErrors)
	case b.BetP99Ms != nil && s.P99Ms > *b.BetP99Ms:
		s.Broken = fmt.Sprintf("p99 %s ms, at most %v", measure.Format(s.P99Ms), *b.BetP99Ms)
	case b.RateShare != nil && s.RateShare < *b.RateShare:
		s.Broken = fmt.Sprintf("%s of the rate, at least %v", measure.Format(s.RateShare), *b.RateShare)
	default:
		s.Held = true
	}
	return s
}

// limit is what the search of the limit found.
type limit struct {
	// Rate is the rate of the last step held before the first one broken,
	// 0 when the first step broke.
	Rate int `json:"rate"`
	// AtLeast is true when no step broke: the stand keeps more than the
	// last step asked, and Rate is the most the search tried.
	AtLeast bool `json:"at_least"`
	// BrokenAt is the rate of the first step broken, and Why what it broke.
	BrokenAt int    `json:"broken_at,omitempty"`
	Why      string `json:"why,omitempty"`
}

// failure says why a search of the limit measured nothing: no step held,
// and a limit below the first step tells nothing of the stand. Empty when a
// step held.
func (l limit) failure() string {
	if l.Rate > 0 {
		return ""
	}
	return fmt.Sprintf("no step held: the first, %d bets a second, broke: %s", l.BrokenAt, l.Why)
}

// findLimit judges the steps in order, and the limit is the last one held
// before the first broken: the steps after a broken one say nothing more,
// and the run stops at the first failed bet anyway.
func findLimit(steps []step, b Budgets) ([]step, limit) {
	judgedSteps := make([]step, len(steps))
	found := limit{}
	broken := false
	for i, s := range steps {
		judgedSteps[i] = judgeStep(s, b)
		switch {
		case broken || !judgedSteps[i].ran():
		case judgedSteps[i].Held:
			found.Rate = s.Rate
		default:
			broken = true
			found.BrokenAt, found.Why = s.Rate, judgedSteps[i].Broken
		}
	}
	found.AtLeast = !broken && found.Rate == steps[len(steps)-1].Rate
	return judgedSteps, found
}
