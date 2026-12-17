package measure

import (
	"strings"
	"testing"
)

// Every answer of the scenario has to come once, but LINE_STALE, and a bet
// with refuse_higher_odds has to be refused for odds that rose.
func TestBetsOutcome_answers(t *testing.T) {
	answers := map[string]int{}
	for _, code := range codesOfTheScenario {
		answers[code] = 1
	}
	if failures := (BetsOutcome{Answers: answers, RefusedHigher: 1}).Failures(); len(failures) != 0 {
		t.Errorf("failures = %q, want none when every answer came", failures)
	}
	if failures := (BetsOutcome{Answers: answers}).Failures(); len(failures) != 1 || !strings.Contains(failures[0], "refuse_higher_odds") {
		t.Errorf("failures = %q, want the one about the flag that never refused a bet", failures)
	}
	delete(answers, "PLACE_BET_REJECTION_CODE_ODDS_CHANGED")
	failures := BetsOutcome{Answers: answers, RefusedHigher: 1}.Failures()
	if len(failures) != 1 || !strings.Contains(failures[0], "ODDS_CHANGED") {
		t.Errorf("failures = %q, want the one answer that never came", failures)
	}
}

// A run through BFF fails when one answer of access never came.
func TestBetsOutcome_accessAnswers(t *testing.T) {
	all := BetsOutcome{Answers: map[string]int{}, ThroughBFF: true, Unauthorized: 1, Forbidden: 1, RateLimited: 1, RefusedHigher: 1}
	for _, code := range codesOfTheScenario {
		all.Answers[code] = 1
	}
	if failures := all.Failures(); len(failures) != 0 {
		t.Fatalf("failures = %q, want none", failures)
	}
	for _, tt := range []struct {
		name   string
		change func(*BetsOutcome)
		want   string
	}{
		{name: "no 401", change: func(o *BetsOutcome) { o.Unauthorized = 0 }, want: "401"},
		{name: "no 403", change: func(o *BetsOutcome) { o.Forbidden = 0 }, want: "403"},
		{name: "no 429", change: func(o *BetsOutcome) { o.RateLimited = 0 }, want: "429"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o := all
			tt.change(&o)
			if failures := o.Failures(); len(failures) != 1 || !strings.Contains(failures[0], tt.want) {
				t.Errorf("failures = %q, want one about %s", failures, tt.want)
			}
		})
	}
}
