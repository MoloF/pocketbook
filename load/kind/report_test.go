package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func limitReport() report {
	loadStart := time.Date(2026, 12, 19, 15, 5, 0, 0, time.UTC)
	p := Profile{Name: profileLimit, StartRate: 100, RateStep: 100, MaxRate: 300, StepDuration: durationOf(time.Minute), Players: 30, MaxVUs: 60}
	steps := []step{
		{Rate: 100, Sent: 6000, Accepted: 5990, Refused: 10, P99Ms: 40, RateShare: 1, Held: true, Signals: map[string]float64{
			"cpu_cores pocketbook/wallet": 0.4, "cpu_throttled_share pocketbook/wallet": 0.05, "bets_accepted_per_s": 100,
			"wallet_bets_per_s wallet-1": 60, "wallet_bets_per_s wallet-2": 40, "pgbouncer_wait_s_per_s wallet": 0.2, "wal_mib_per_s": 1.5,
		}},
		{
			Rate: 200, Sent: 12000, Accepted: 11980, Errors: 20, Failures: map[string]float64{"bet_5xx": 5, "LINE_STALE": 15},
			P99Ms: 260, RateShare: 1, Broken: "20 bets failed, at most 0", Signals: map[string]float64{
				"cpu_cores pocketbook/wallet": 1, "cpu_throttled_share pocketbook/wallet": 0.6, "bets_accepted_per_s": 199,
			},
		},
		{Rate: 300},
	}
	return report{
		Profile: profileLimit, Run: "20261219-150405", Started: time.Date(2026, 12, 19, 15, 4, 5, 0, time.UTC), Asked: p,
		Runs: []runResult{{
			WalletReplicas: 1, BetsAtStart: 18254, Steps: steps, Limit: &limit{Rate: 100, BrokenAt: 200, Why: "p99 260 ms, at most 200"},
			Pages: &pageStats{P99Ms: 35, Failed: 2},
			Stand: standOutcome{
				Memory: []containerMemory{
					{Namespace: "pocketbook", Pod: "wallet-1", Container: "wallet", PeakMiB: 150, RSSPeakMiB: 120, LimitMiB: 320, SlopeMiBPerMin: 0.2},
					{Namespace: "data", Pod: "redis-1", Container: "redis", PeakMiB: 64, NoRSS: true, LimitMiB: 128},
				},
				Goroutines: []processGoroutines{{Pod: "wallet-1", FloorStart: 60, FloorEnd: 61, SlopePerMin: 0.1}},
				Restarts:   []restart{{Container: "data/redis-1/redis", Restarts: 1, OOMKilled: true}},
			},
			LoadStart: loadStart, LoadEnd: loadStart.Add(3 * time.Minute),
			Alerts: []firedAlert{
				{Name: "ConnectionPoolWaiting", Severity: "warning", StartsAt: loadStart.Add(-5 * time.Minute), LastSeen: loadStart.Add(20 * time.Second), Labels: "pod=wallet-2"},
				{Name: "ContainerNearMemoryLimit", Severity: "warning", StartsAt: loadStart.Add(-4 * time.Minute), LastSeen: loadStart.Add(3*time.Minute + 10*time.Second), Labels: "container=keycloak"},
				{Name: "SlowBets", Severity: "warning", StartsAt: loadStart.Add(time.Minute), LastSeen: loadStart.Add(2 * time.Minute), Labels: "route=POST /bets"},
				{Name: "MemoryGrowing", Severity: "warning", StartsAt: loadStart.Add(time.Minute), LastSeen: loadStart.Add(3 * time.Minute), Labels: "container=site"},
			},
			Breaches: []breach{{Budget: "restarts", Limit: 0, Value: 1, Where: "data/redis-1/redis"}},
		}},
	}
}

// The Markdown tells the limit and what broke it, every step with the
// stand beside it, and the memory, goroutines, money, restarts, alerts and
// budgets of the run.
func TestReport_markdown(t *testing.T) {
	text := limitReport().markdown()
	for _, want := range []string{
		"# Load of the kind stand: limit, failed",
		"from 100 to 300 a second by 100, 1m0s a step",
		"**Limit: 100 bets a second**; 200 broke it: p99 260 ms, at most 200",
		"- Database: 18254 bets before the run",
		"| 100 | 6000 | 1 | 5990 | 10 | 0 | - | 0 | 0 | 40 | 0 | yes |",
		"| 200 | 12000 | 1 | 11980 | 0 | 20 | LINE_STALE 15, bet_5xx 5 | 0 | 0 | 260 | 0 | no: 20 bets failed, at most 0 |",
		"| 300 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | not reached |",
		"| 100 | 100 | wallet-1 60, wallet-2 40 | - | 0 | pocketbook/wallet 0.4 | - | - | wallet 0.2 | 0 | 0 | 0 | 1.5 | 0 |",
		"| 200 | 199 | - | - | 0 | pocketbook/wallet 1 | pocketbook/wallet 0.6 |",
		"| pocketbook/wallet-1/wallet | 150 | 120 | 320 | 0.375 | 0.2 |",
		"| data/redis-1/redis | 64 | - | 128 | 0.5 | 0 |",
		"| wallet-1 | 60 | 61 | 0.1 |",
		"data/redis-1/redis restarted 1 times, killed for memory",
		"- Alert SlowBets (warning) from 2026-12-19T15:06:00Z: route=POST /bets",
		"- Alert ConnectionPoolWaiting (warning) from 2026-12-19T15:00:00Z, before the load, last firing at 2026-12-19T15:05:20Z, not judged: pod=wallet-2",
		"- Alert ContainerNearMemoryLimit (warning) from 2026-12-19T15:01:00Z, before the load, still firing at its end: container=keycloak",
		"- Alert MemoryGrowing (warning) from 2026-12-19T15:06:00Z, a growth over a window that began before the load, not judged: container=site",
		"**restarts: 1, budget 0 (data/redis-1/redis)**",
		"- Pages of the site: p99 35 ms, 2 failed, not judged",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the report lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "| 300 | - |") {
		t.Error("the stand is shown for a step the run never reached")
	}
}

// scale shows the limit at each count of replicas, as a table and a chart.
func TestReport_markdownScale(t *testing.T) {
	r := limitReport()
	r.Profile = profileScale
	second := r.Runs[0]
	second.WalletReplicas, second.BetsAtStart, second.Limit = 2, 1462336, &limit{Rate: 300, AtLeast: true}
	third := r.Runs[0]
	third.WalletReplicas, third.Limit = 3, &limit{BrokenAt: 100, Why: "p99 300 ms, at most 200"}
	third.Failure = third.Limit.failure()
	r.Runs = append(r.Runs, second, third)
	text := r.markdown()
	for _, want := range []string{
		"| 1 | 18254 | 100 | 200 | p99 260 ms, at most 200 |",
		"| 2 | 1462336 | 300 or more | - |  |",
		"| 3 | 18254 | below 100 | 100 | p99 300 ms, at most 200 |",
		`x-axis "Replicas" [1, 2, 3]`,
		"line [100, 300, 0]",
		"## 2 replicas of wallet-service",
		"- **The run measured nothing: no step held: the first, 100 bets a second, broke: p99 300 ms, at most 200**",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the report lacks %q:\n%s", want, text)
		}
	}
}

func TestReport_write(t *testing.T) {
	dir := t.TempDir()
	path, err := limitReport().write(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(path, "kind-20261219-150405-limit.md") {
		t.Errorf("the report is %s", path)
	}
	data, err := os.ReadFile(strings.TrimSuffix(path, ".md") + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var back report
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.Runs[0].Limit.Rate != 100 || back.Asked.StartRate != 100 || len(back.Runs[0].Steps) != 3 {
		t.Errorf("the JSON reads back as %+v", back)
	}
}

// A run whose alerts could not be read says so, and what that leaves
// unjudged in its own profile: steady has a budget of alerts, limit and
// scale none. It never claims that no alert fired.
func TestReport_alertsUnread(t *testing.T) {
	const unread = "read the alerts of Alertmanager: status 503"
	tests := []struct {
		profile string
		want    string
	}{
		{profile: profileSteady, want: "- The alerts could not be read, so the alerts budget is not measured: " + unread},
		{profile: profileLimit, want: "- The alerts could not be read, and this profile does not judge them: " + unread},
		{profile: profileScale, want: "- The alerts could not be read, and this profile does not judge them: " + unread},
	}
	for _, tt := range tests {
		t.Run(tt.profile, func(t *testing.T) {
			p, err := loadProfile("../kind.budgets.json", tt.profile)
			if err != nil {
				t.Fatal(err)
			}
			run := runResult{AlertsUnread: unread}
			run.Breaches = judgeRun(p.Budgets, run, nil)
			var b strings.Builder
			runSection(&b, run, false)
			text := b.String()
			if !strings.Contains(text, tt.want) {
				t.Errorf("the report does not say %q:\n%s", tt.want, text)
			}
			if strings.Contains(text, "no alert fired") {
				t.Errorf("the report claims no alert fired though it read none:\n%s", text)
			}
		})
	}
}

// A void run passes nothing, in its JSON too, whatever its runs held.
func TestReport_passed(t *testing.T) {
	held := []runResult{{}}
	tests := []struct {
		name string
		rep  report
		want bool
	}{
		{name: "held", rep: report{Runs: held}, want: true},
		{name: "void", rep: report{Runs: held, Void: true}},
		{name: "a failure", rep: report{Runs: held, Failure: "the stand is not ready"}},
		{name: "a run broke a budget", rep: report{Runs: []runResult{{}, {Breaches: []breach{{Budget: "bets_lost"}}}}}},
		{name: "a scenario failed", rep: report{Runs: []runResult{{Scenario: &scenarioResult{Failures: []string{"no check"}}}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.rep.passed(); got != tt.want {
				t.Errorf("passed = %v, want %v", got, tt.want)
			}
		})
	}
}
