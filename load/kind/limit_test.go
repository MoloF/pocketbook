package main

import (
	"strings"
	"testing"
)

func ptr(v float64) *float64 { return &v }

// stepBudgetsOf are the rule of a step of the file: p99 of 200 ms, no
// failed bet, 0.95 of the rate.
func stepBudgetsOf() Budgets {
	return Budgets{BetP99Ms: ptr(200), BetErrors: ptr(0), RateShare: ptr(0.95), RefusedShare: ptr(0.05)}
}

// held is a step that holds the rule at rate.
func held(rate int) step {
	return step{Rate: rate, Sent: float64(rate * 60), P99Ms: 80, RateShare: 1}
}

func TestFindLimit(t *testing.T) {
	slow := held(300)
	slow.P99Ms = 250
	failing := held(300)
	failing.Errors = 1
	short := held(300)
	short.RateShare = 0.9
	refused := held(300)
	refused.Refused = refused.Sent / 10
	notReached := step{Rate: 400}

	tests := []struct {
		name     string
		steps    []step
		want     limit
		wantHeld []bool
		wantWhy  string
	}{
		{
			name:     "every step held",
			steps:    []step{held(100), held(200), held(300)},
			want:     limit{Rate: 300, AtLeast: true},
			wantHeld: []bool{true, true, true},
		},
		{
			name:     "p99 above the budget",
			steps:    []step{held(100), held(200), slow, notReached},
			want:     limit{Rate: 200, BrokenAt: 300},
			wantHeld: []bool{true, true, false, false},
			wantWhy:  "p99 250 ms",
		},
		{
			name:     "a failed bet, and the run ended there",
			steps:    []step{held(100), held(200), failing, notReached},
			want:     limit{Rate: 200, BrokenAt: 300},
			wantHeld: []bool{true, true, false, false},
			wantWhy:  "1 bets failed",
		},
		{
			name:     "too little of the rate",
			steps:    []step{held(100), held(200), short},
			want:     limit{Rate: 200, BrokenAt: 300},
			wantHeld: []bool{true, true, false},
			wantWhy:  "0.9 of the rate",
		},
		{
			// Markets close in bursts, and a correct refusal says nothing of
			// capacity: the run judges refusals over all its steps.
			name:     "a burst of refusals breaks no step",
			steps:    []step{held(100), held(200), refused},
			want:     limit{Rate: 300, AtLeast: true},
			wantHeld: []bool{true, true, true},
		},
		{
			name:     "the first step broken",
			steps:    []step{slow, held(400)},
			want:     limit{BrokenAt: 300},
			wantHeld: []bool{false, true},
			wantWhy:  "p99",
		},
		{
			name:     "a step held after a broken one moves nothing",
			steps:    []step{held(100), slow, held(400)},
			want:     limit{Rate: 100, BrokenAt: 300},
			wantHeld: []bool{true, false, true},
			wantWhy:  "p99",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			steps, got := findLimit(tt.steps, stepBudgetsOf())
			why := got.Why
			got.Why = ""
			if got != tt.want {
				t.Errorf("findLimit = %+v, want %+v", got, tt.want)
			}
			if !strings.Contains(why, tt.wantWhy) || (tt.wantWhy == "" && why != "") {
				t.Errorf("why = %q, want it to tell %q", why, tt.wantWhy)
			}
			for i, s := range steps {
				if s.Held != tt.wantHeld[i] {
					t.Errorf("step %d (%d bets/s) held = %v, want %v", i, s.Rate, s.Held, tt.wantHeld[i])
				}
			}
		})
	}
}

func TestJudgeStep_notReached(t *testing.T) {
	s := judgeStep(step{Rate: 500}, stepBudgetsOf())
	if s.Held || s.Broken != "" {
		t.Errorf("a step not reached: held %v, broken %q; want neither", s.Held, s.Broken)
	}
}

// A search whose first step broke measured nothing, and its run fails with
// a line that says so; one where a step held, or that never broke, does not.
func TestLimit_failure(t *testing.T) {
	tests := []struct {
		name  string
		limit limit
		want  string
	}{
		{name: "a step held", limit: limit{Rate: 200, BrokenAt: 300, Why: "p99 250 ms, at most 200"}},
		{name: "every step held", limit: limit{Rate: 300, AtLeast: true}},
		{
			name:  "the first step broke",
			limit: limit{BrokenAt: 100, Why: "4 bets failed, at most 0"},
			want:  "no step held: the first, 100 bets a second, broke: 4 bets failed, at most 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.limit.failure(); got != tt.want {
				t.Errorf("failure = %q, want %q", got, tt.want)
			}
		})
	}
}

// A run passes when it measured what it was asked to and every budget held.
func TestRunResult_passed(t *testing.T) {
	tests := []struct {
		name string
		run  runResult
		want bool
	}{
		{name: "every budget held", run: runResult{}, want: true},
		{name: "a budget broken", run: runResult{Breaches: []breach{{Budget: "restarts", Value: 1}}}},
		{name: "no step held", run: runResult{Failure: "no step held: the first, 100 bets a second, broke"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.run.passed(); got != tt.want {
				t.Errorf("passed = %v, want %v", got, tt.want)
			}
		})
	}
}

// A profile without the budgets of a step, the scenario's, holds every step
// that ran.
func TestJudgeStep_noStepBudgets(t *testing.T) {
	s := judgeStep(step{Rate: 50, Sent: 3000, Accepted: 2900, Errors: 100, P99Ms: 900, RateShare: 0.5}, Budgets{DeadLetters: ptr(0)})
	if !s.Held || s.Broken != "" {
		t.Errorf("step = %+v, want it held: no budget of a step is set", s)
	}
}
