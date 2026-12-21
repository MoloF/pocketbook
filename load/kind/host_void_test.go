package main

import (
	"strings"
	"testing"
)

// A host is quiet below both bounds of the rule, never at one of them.
func TestHostRule_quiet(t *testing.T) {
	tests := []struct {
		name string
		s    hostSample
		want bool
	}{
		{name: "below both", s: hostSample{Load: 7.99, OthersPct: 149.9}, want: true},
		{name: "the load at its bound", s: hostSample{Load: 8, OthersPct: 10}},
		{name: "the others at their bound", s: hostSample{Load: 1, OthersPct: 150}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := testRule.quiet(tt.s); got != tt.want {
				t.Errorf("quiet = %v, want %v", got, tt.want)
			}
		})
	}
}

// Only samples above the share in a row make a run void: one at the share
// breaks the row.
func TestHostRule_voidRow(t *testing.T) {
	tests := []struct {
		name   string
		others []float64
		void   bool
	}{
		{name: "two just above", others: []float64{301, 301}, void: true},
		{name: "at the share, then above", others: []float64{300, 301}},
		{name: "broken by one at the share", others: []float64{301, 300, 301}},
		{name: "one above at the end", others: []float64{100, 100, 900}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			samples := make([]hostSample, len(tt.others))
			for i, others := range tt.others {
				samples[i] = hostSample{OthersPct: others}
			}
			if got := len(testRule.voidSamples(samples)) > 0; got != tt.void {
				t.Errorf("void = %v, want %v", got, tt.void)
			}
		})
	}
}

// A void run reads as void whatever its budgets said: in its verdict and in
// the title of its report, never as passed.
func TestReport_verdictVoid(t *testing.T) {
	tests := []struct {
		name string
		rep  report
		want string
	}{
		{name: "void, budgets held", rep: report{Void: true, Passed: true}, want: "void"},
		{name: "void, budgets broken", rep: report{Void: true}, want: "void"},
		{name: "passed", rep: report{Passed: true}, want: "passed"},
		{name: "failed", rep: report{}, want: "failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.rep.Profile = profileScenario
			if got := tt.rep.verdict(); got != tt.want {
				t.Errorf("verdict = %s, want %s", got, tt.want)
			}
			title, _, _ := strings.Cut(tt.rep.markdown(), "\n")
			if !strings.HasSuffix(title, "scenario, "+tt.want) {
				t.Errorf("the report is titled %q, want it to end in %q", title, tt.want)
			}
		})
	}
}
