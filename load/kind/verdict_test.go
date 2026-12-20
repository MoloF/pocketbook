package main

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestJudge(t *testing.T) {
	budgets := Budgets{Restarts: ptr(0), RateShare: ptr(0.95), BetP99Ms: ptr(200), WorkingSetShare: ptr(0.9)}
	tests := []struct {
		name    string
		outcome map[string]measured
		skipped []string
		want    []breach
	}{
		{
			name: "every budget held",
			outcome: map[string]measured{
				"restarts": {}, "rate_share": {Value: 0.95}, "bet_p99_ms": {Value: 200}, "working_set_share": {Value: 0.5},
			},
		},
		{
			name: "at most and at least broken",
			outcome: map[string]measured{
				"restarts": {Value: 2, Where: "pocketbook/wallet-1/wallet"}, "rate_share": {Value: 0.94},
				"bet_p99_ms": {Value: 200.5}, "working_set_share": {Value: 0.5},
			},
			want: []breach{
				{Budget: "bet_p99_ms", Limit: 200, Value: 200.5},
				{Budget: "rate_share", Limit: 0.95, Value: 0.94},
				{Budget: "restarts", Limit: 0, Value: 2, Where: "pocketbook/wallet-1/wallet"},
			},
		},
		{
			name:    "a budget not measured",
			outcome: map[string]measured{"restarts": {}, "rate_share": {Value: 1}, "bet_p99_ms": {Value: 10}},
			want:    []breach{{Budget: "working_set_share", Limit: 0.9, Unmeasured: true}},
		},
		{
			name:    "the budgets of a step skipped",
			outcome: map[string]measured{"restarts": {}, "rate_share": {Value: 0.1}, "bet_p99_ms": {Value: 900}, "working_set_share": {Value: 0.2}},
			skipped: stepBudgets,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := judge(budgets, tt.outcome, tt.skipped); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("judge = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The outcome is the worst of the run, with where it was: Pocketbook's
// containers and the stack's apart, the share of the memory limit, the
// restarts and kills, the goroutines, and the bets of a run of one step.
func TestOutcomeOf(t *testing.T) {
	stand := standOutcome{
		Memory: []containerMemory{
			{Namespace: "pocketbook", Pod: "wallet-1", Container: "wallet", PeakMiB: 100, RSSPeakMiB: 90, LimitMiB: 320, SlopeMiBPerMin: 0.4},
			{Namespace: "pocketbook", Pod: "site-1", Container: "site", PeakMiB: 700, RSSPeakMiB: 600, LimitMiB: 768, SlopeMiBPerMin: 0.9},
			{Namespace: "data", Pod: "postgres-1", Container: "postgres", PeakMiB: 500, RSSPeakMiB: 100, LimitMiB: 1024, SlopeMiBPerMin: 1.5},
			{Namespace: "observability", Pod: "loki-1", Container: "loki", PeakMiB: 200, SlopeMiBPerMin: -2},
		},
		Goroutines: []processGoroutines{{Pod: "bff-1", SlopePerMin: 0.2}, {Pod: "wallet-1", SlopePerMin: 1.4}},
		Restarts:   []restart{{Container: "pocketbook/bff-1/bff", Restarts: 1}, {Container: "data/redis-1/redis", Restarts: 2, OOMKilled: true}},
	}
	steps := []step{{Rate: 100, P99Ms: 120, Errors: 3, RateShare: 0.97}}
	alerts := []firedAlert{{Name: "SlowBets", Severity: "warning"}}
	got := outcomeOf(stand, steps, alerts, moneyOutcome{BetsLost: 1}, 0.5)

	want := map[string]measured{
		"memory_slope_mib_per_min":       {Value: 0.9, Where: "pocketbook/site-1/site"},
		"stack_memory_slope_mib_per_min": {Value: 1.5, Where: "data/postgres-1/postgres"},
		"working_set_share":              {Value: 600.0 / 768, Where: "pocketbook/site-1/site"},
		"goroutines_slope_per_min":       {Value: 1.4, Where: "wallet-1"},
		"restarts":                       {Value: 3, Where: "data/redis-1/redis"},
		"oom_kills":                      {Value: 1, Where: "data/redis-1/redis"},
		"alerts":                         {Value: 1, Where: "SlowBets"},
		"bets_lost":                      {Value: 1},
		"bet_p99_ms":                     {Value: 120},
		"bet_errors":                     {Value: 3},
		"rate_share":                     {Value: 0.97},
		"disk_growth_gib":                {Value: 0.5},
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s = %+v, want %+v", name, got[name], w)
		}
	}

	stepped := outcomeOf(stand, []step{steps[0], steps[0]}, nil, moneyOutcome{}, 0)
	if _, found := stepped["bet_p99_ms"]; found {
		t.Error("a run of steps has its p99 in the outcome, want it judged step by step")
	}
}

// The share of its limit a container reached is that of its RSS: a working
// set full of the cache of files is no nearer to a kill for memory.
func TestWorstMemory_shareOfRSS(t *testing.T) {
	grafana := containerMemory{Namespace: "observability", Pod: "grafana-1", Container: "grafana", PeakMiB: 355, RSSPeakMiB: 227, LimitMiB: 384}
	keycloak := containerMemory{Namespace: "data", Pod: "keycloak-1", Container: "keycloak", PeakMiB: 947, RSSPeakMiB: 935, LimitMiB: 1024}
	unlimited := containerMemory{Namespace: "observability", Pod: "loki-1", Container: "loki", PeakMiB: 500, RSSPeakMiB: 450}
	noRSS := containerMemory{Namespace: "data", Pod: "redis-1", Container: "redis", PeakMiB: 100, NoRSS: true, LimitMiB: 128}
	tests := []struct {
		name   string
		memory []containerMemory
		want   measured
	}{
		{name: "cache in the working set", memory: []containerMemory{grafana}, want: measured{Value: 227.0 / 384, Where: "observability/grafana-1/grafana"}},
		{name: "the highest RSS share", memory: []containerMemory{grafana, keycloak}, want: measured{Value: 935.0 / 1024, Where: "data/keycloak-1/keycloak"}},
		{name: "no limit, no share", memory: []containerMemory{unlimited}},
		{name: "no RSS, the working set", memory: []containerMemory{noRSS}, want: measured{Value: 100.0 / 128, Where: "data/redis-1/redis"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, got := worstMemory(tt.memory); got != tt.want {
				t.Errorf("share = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The refusals of a run are judged over all its steps: a burst of closures
// in one short step weighs what it is in the run.
func TestRefusedShare(t *testing.T) {
	tests := []struct {
		name  string
		steps []step
		want  float64
	}{
		{name: "one step", steps: []step{{Sent: 6000, Refused: 60}}, want: 0.01},
		{name: "a burst in a short step", steps: []step{{Sent: 6000, Refused: 0}, {Sent: 12000, Refused: 60}, {Sent: 2000, Refused: 340}}, want: 0.02},
		{name: "no bet", steps: []step{{}}, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := outcomeOf(standOutcome{}, tt.steps, nil, moneyOutcome{}, 0)["refused_share"]
			if got != (measured{Value: tt.want}) {
				t.Errorf("refused_share = %+v, want %v", got, tt.want)
			}
		})
	}
}

// A slope no container or process had points for, a load too short, is
// unmeasured and fails where it is budgeted; one measured container is
// enough to judge it.
func TestOutcomeOf_unmeasuredSlopes(t *testing.T) {
	budgets := Budgets{MemorySlopeMiBPerMin: ptr(1), StackMemorySlopeMiBPerMin: ptr(2), GoroutinesSlopePerMin: ptr(1)}
	wallet := containerMemory{Namespace: "pocketbook", Pod: "wallet-1", Container: "wallet", NoSlope: true}
	tempo := containerMemory{Namespace: "observability", Pod: "tempo-1", Container: "tempo", NoSlope: true}
	tests := []struct {
		name           string
		stand          standOutcome
		wantUnmeasured []string
	}{
		{
			name:           "a load too short for any slope",
			stand:          standOutcome{Memory: []containerMemory{wallet, tempo}, Goroutines: []processGoroutines{{Pod: "wallet-1", NoSlope: true}}},
			wantUnmeasured: []string{"goroutines_slope_per_min", "memory_slope_mib_per_min", "stack_memory_slope_mib_per_min"},
		},
		{
			name: "one container measured of each",
			stand: standOutcome{
				Memory:     []containerMemory{wallet, tempo, {Namespace: "pocketbook", Pod: "bff-1", Container: "bff"}, {Namespace: "data", Pod: "redis-1", Container: "redis"}},
				Goroutines: []processGoroutines{{Pod: "wallet-1", NoSlope: true}, {Pod: "bff-1"}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var unmeasured []string
			for _, b := range judge(budgets, outcomeOf(tt.stand, nil, nil, moneyOutcome{}, 0), nil) {
				if b.Unmeasured {
					unmeasured = append(unmeasured, b.Budget)
				}
			}
			if !slices.Equal(unmeasured, tt.wantUnmeasured) {
				t.Errorf("unmeasured budgets = %v, want %v", unmeasured, tt.wantUnmeasured)
			}
		})
	}
}

func TestBreach_text(t *testing.T) {
	text := breach{Budget: "restarts", Limit: 0, Value: 2, Where: "data/redis-1/redis"}.String()
	if !strings.Contains(text, "restarts: 2, budget 0 (data/redis-1/redis)") {
		t.Errorf("breach reads %q", text)
	}
	if text := (breach{Budget: "alerts", Unmeasured: true}).String(); text != "alerts: not measured" {
		t.Errorf("an unmeasured breach reads %q", text)
	}
}

// Alerts that could not be read leave their budget unmeasured, a breach like
// any other budget without a number; read, none is no breach and one is.
func TestJudgeRun_alertsUnread(t *testing.T) {
	budgets := Budgets{Alerts: ptr(0)}
	loadStart := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	fired := firedAlert{Name: "SlowBets", Severity: "warning", StartsAt: loadStart.Add(time.Minute), LastSeen: loadStart.Add(2 * time.Minute)}
	tests := []struct {
		name   string
		result runResult
		want   []breach
	}{
		{name: "unread", result: runResult{AlertsUnread: "read the alerts of Alertmanager: status 503"}, want: []breach{{Budget: "alerts", Unmeasured: true}}},
		{name: "read, none", result: runResult{}},
		{name: "read, one", result: runResult{Alerts: []firedAlert{fired}}, want: []breach{{Budget: "alerts", Value: 1, Where: "SlowBets"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.result.LoadStart, tt.result.LoadEnd = loadStart, loadStart.Add(30*time.Minute)
			if got := judgeRun(budgets, tt.result, nil); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("breaches = %+v, want %+v", got, tt.want)
			}
		})
	}
}
