package main

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"
)

// tries is a logical bet of the client under its keys, one attempt per
// key and answer, the key "-" for a bet that never reached its request.
func tries(attempts ...[2]string) logicalBet {
	var bet logicalBet
	for _, a := range attempts {
		bet.Attempts = append(bet.Attempts, attempt{Key: a[0], Answer: a[1]})
	}
	return bet
}

// Each logical bet is weighed alone against the bets the database holds
// under its keys: retries under its key are one bet, a retry under a new
// key that placed both is two, an accepted bet the database lacks is lost,
// and one the stand only refused with 503 must not be there.
func TestCheckBets_logical(t *testing.T) {
	tests := []struct {
		name string
		bet  logicalBet
		db   map[string]int
		want betChecks
	}{
		{name: "accepted", bet: tries([2]string{"k", "accepted"}), db: map[string]int{"k": 1}},
		{name: "accepted by a retry", bet: tries([2]string{"k", "no_answer"}, [2]string{"k", "status_504"}, [2]string{"k", "accepted"}), db: map[string]int{"k": 1}},
		{name: "in progress, then accepted", bet: tries([2]string{"k", "IN_PROGRESS"}, [2]string{"k", "accepted"}), db: map[string]int{"k": 1}},
		{name: "accepted, not in the db", bet: tries([2]string{"k", "accepted"}), want: betChecks{Lost: 1}},
		{name: "accepted twice under its key", bet: tries([2]string{"k", "accepted"}), db: map[string]int{"k": 2}, want: betChecks{IdempotencyViolations: 1}},
		{name: "a new key, both placed", bet: tries([2]string{"k", "no_answer"}, [2]string{"k-again", "accepted"}), db: map[string]int{"k": 1, "k-again": 1}, want: betChecks{IdempotencyViolations: 1}},
		{name: "a new key, one placed", bet: tries([2]string{"k", "no_answer"}, [2]string{"k-again", "accepted"}), db: map[string]int{"k-again": 1}},
		{name: "refused for its market", bet: tries([2]string{"k", "MARKET_SUSPENDED"})},
		{name: "only 503, not placed", bet: tries([2]string{"k", "status_503"}, [2]string{"k", "status_503"})},
		{name: "only 503, placed", bet: tries([2]string{"k", "status_503"}, [2]string{"k", "status_503"}), db: map[string]int{"k": 1}, want: betChecks{PlacedOn503: 1}},
		{name: "503 then a cut-off, placed", bet: tries([2]string{"k", "status_503"}, [2]string{"k", "no_answer"}), db: map[string]int{"k": 1}},
		{name: "a cut-off then 503, placed", bet: tries([2]string{"k", "no_answer"}, [2]string{"k", "status_503"}), db: map[string]int{"k": 1}},
		{name: "never sent", bet: tries([2]string{"-", "signin_5xx"}), db: map[string]int{"other": 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := checkBets([]logicalBet{tt.bet}, tt.db); got != tt.want {
				t.Errorf("checkBets = %+v, want %+v", got, tt.want)
			}
		})
	}
	all := make([]logicalBet, len(tests))
	var want betChecks
	db := map[string]int{}
	for i, tt := range tests {
		all[i] = tt.bet
		want.IdempotencyViolations += tt.want.IdempotencyViolations
		want.Lost += tt.want.Lost
		want.PlacedOn503 += tt.want.PlacedOn503
		// Each bet under keys of its own, as the client's keys are.
		for key, n := range tt.db {
			db[tt.name+"/"+key] = n
		}
		for j := range all[i].Attempts {
			all[i].Attempts[j].Key = tt.name + "/" + all[i].Attempts[j].Key
		}
	}
	if got := checkBets(all, db); got != want {
		t.Errorf("checkBets of every bet = %+v, want the sum %+v", got, want)
	}
}

// An outbox under load is empty when its oldest waiting event is 5 s old
// at most: older, it is a backlog, named in the order of the services.
func TestBacklogged(t *testing.T) {
	tests := []struct {
		name string
		ages map[string]float64
		want []string
	}{
		{name: "none waiting", ages: map[string]float64{"wallet": 0, "settlement": 0, "player": 0}},
		{name: "the flow", ages: map[string]float64{"wallet": 5, "settlement": 4.9, "player": 0}},
		{name: "past the flow", ages: map[string]float64{"wallet": 5.4, "settlement": 70, "player": 0}, want: []string{"wallet 5 s", "settlement 70 s"}},
		{name: "another schema", ages: map[string]float64{"bet": 600}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := backlogged(tt.ages); !slices.Equal(got, tt.want) {
				t.Errorf("backlogged = %q, want %q", got, tt.want)
			}
		})
	}
}

// Every budget of a scenario holds at its number and breaks one past it;
// the count of alerts and of restarts is no budget of it: its alert sets
// and its rule of restarts judge them.
func TestJudgeRun_scenarioBudgets(t *testing.T) {
	tests := []struct {
		name   string
		change func(*runResult)
		want   string
	}{
		{name: "clean", change: func(*runResult) {}},
		{name: "a logical bet placed twice", change: func(r *runResult) { r.Scenario.Bets.IdempotencyViolations = 1 }, want: "idempotency_violations"},
		{name: "a bet not projected", change: func(r *runResult) { r.Scenario.NotProjected = 1 }, want: "bets_not_projected"},
		{name: "outboxes empty at 60 s", change: func(r *runResult) { r.Scenario.OutboxDrainS = ptr(60) }},
		{name: "outboxes empty at 61 s", change: func(r *runResult) { r.Scenario.OutboxDrainS = ptr(61) }, want: "outbox_drain_s"},
		{name: "a check 180 s old", change: func(r *runResult) { r.Stand.ReconcileAgeWorstS = ptr(180) }},
		{name: "a check 181 s old", change: func(r *runResult) { r.Stand.ReconcileAgeWorstS = ptr(181) }, want: "reconcile_age_worst_s"},
		{name: "a dead letter", change: func(r *runResult) { r.Stand.DeadLetters = 1 }, want: "dlq_messages"},
		{name: "an invariant broken", change: func(r *runResult) { r.Stand.InvariantViolations = 1 }, want: "ledger_invariant_violations"},
		{name: "an extra posting", change: func(r *runResult) { r.Money.UnbalancedOperations = 1 }, want: "unbalanced_operations"},
		{name: "a second hold", change: func(r *runResult) { r.Money.BetsNotHeldOnce = 1 }, want: "bets_not_held_once"},
		{name: "a bet lost", change: func(r *runResult) { r.Money.BetsLost = 1 }, want: "bets_lost"},
		{name: "an alert", change: func(r *runResult) { r.Alerts = []firedAlert{firing("BetErrorBudgetBurn", "critical", "bff", 0)} }},
		{name: "a pod made anew", change: func(r *runResult) {
			r.Stand.Restarts = []restart{{Container: "pocketbook/wallet-2", Restarts: 1, Created: true}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := cleanScenarioRun()
			tt.change(&run)
			got := breachNames(judgeRun(scenarioBudgetsOf(), run, nil))
			if want := slices.DeleteFunc([]string{tt.want}, func(s string) bool { return s == "" }); !slices.Equal(got, want) {
				t.Errorf("breaches %v, want %v", got, want)
			}
		})
	}
}

// A run of the profile scenario passes only when its scenario did as well:
// a failure of the scenario fails a run that held every budget.
func TestRunResult_passedScenario(t *testing.T) {
	run := cleanScenarioRun()
	run.Breaches = judgeRun(scenarioBudgetsOf(), run, nil)
	if !run.passed() {
		t.Fatalf("a clean scenario fails: %v", run.Breaches)
	}
	run.Scenario.Failures = []string{"5 kills did not provoke a bet in flight answered by a retry: the run proved nothing"}
	if run.passed() {
		t.Error("a run whose scenario failed passes")
	}
}

// The profile scenario of the repository holds the canon's numbers: no
// logical bet placed twice, every bet projected, the outboxes empty within
// 60 s, the money all at 0 and a check of the ledger 180 s old at most;
// alerts and restarts are its scenario's to judge, not budgets of counts.
func TestScenarioProfile_canon(t *testing.T) {
	p, err := loadProfile("../kind.budgets.json", profileScenario)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"idempotency_violations": 0, "bets_not_projected": 0, "outbox_drain_s": 60, "reconcile_age_worst_s": 180,
		"ledger_invariant_violations": 0, "unbalanced_operations": 0, "bets_lost": 0, "bets_not_held_once": 0, "dlq_messages": 0,
	}
	got := map[string]float64{}
	for _, name := range p.Budgets.set() {
		got[name] = *p.Budgets.byName()[name]
	}
	if !maps.Equal(got, want) {
		t.Errorf("the budgets of scenario are %v, want %v", got, want)
	}
	if p.BetRate != 50 || len(p.steps()) != 1 {
		t.Errorf("the background bets %d a second in %d steps, want 50 in one", p.BetRate, len(p.steps()))
	}
	if outboxDrained != 5*time.Second || recoveryLimit != 5*time.Minute || maxKills != 5 || scenarioBefore != time.Minute {
		t.Errorf("an outbox is empty at %s, the stand recovers within %s, a loop kills %d times, the fault comes %s in; want 5s, 5m0s, 5 and 1m0s",
			outboxDrained, recoveryLimit, maxKills, scenarioBefore)
	}
}

// scenarioSummary is the summary of a background that sent bets in its
// one step, whose setup ended at setupEnd.
func scenarioSummary(t *testing.T, setupEnd time.Time) k6Summary {
	t.Helper()
	var s k6Summary
	text := `{"metrics": {"bets_sent{step:0}": {"values": {"count": 45000}}}, "setup_data": {"setupEnd": ` +
		strconv.FormatInt(setupEnd.UnixMilli(), 10) + `}}`
	if err := json.Unmarshal([]byte(text), &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// The age of the ledger check is not judged from the fault's start to the
// return, a reconcile interval and a check's time after it, both ends
// included; past that a check older than the budget breaks it again. A
// fault never undone leaves the rest of the load out; a run with no fault
// leaves out nothing.
func TestScenarioWindow_reconcileAge(t *testing.T) {
	p, err := loadProfile("../kind.budgets.json", profileScenario)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{profile: p}
	load := time.Unix(1_790_000_000, 0).UTC()
	fault, returned := load.Add(5*time.Minute), load.Add(7*time.Minute)
	withFault := func(start, back time.Time) *runResult {
		return &runResult{Scenario: &scenarioResult{Timeline: timeline{FaultStart: start, Returned: back}}}
	}
	windowFor := func(result *runResult) window {
		t.Helper()
		w, err := r.windowOf(scenarioSummary(t, load), load.Add(-time.Minute), 0, result)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}

	w := windowFor(withFault(fault, returned))
	if !w.notJudgedFrom.Equal(fault) || !w.notJudgedTo.Equal(returned.Add(90*time.Second)) {
		t.Errorf("not judged from %s to %s, want from the fault to 90 s past the return", w.notJudgedFrom.Sub(load), w.notJudgedTo.Sub(load))
	}
	if w := windowFor(withFault(fault, time.Time{})); !w.notJudgedTo.Equal(w.loadEnd) || !w.loadEnd.Equal(load.Add(15*time.Minute)) {
		t.Errorf("a fault never undone is not judged to %s, want the end of the load", w.notJudgedTo.Sub(load))
	}
	for _, result := range []*runResult{{}, withFault(time.Time{}, time.Time{})} {
		if w := windowFor(result); !w.notJudgedFrom.IsZero() || !w.notJudgedTo.IsZero() {
			t.Errorf("a run with no fault leaves out %s to %s", w.notJudgedFrom, w.notJudgedTo)
		}
	}

	tests := []struct {
		name      string
		freshFrom time.Duration // since the load: the first check after the return
		want      float64
	}{
		{name: "a check at the window's end", freshFrom: 8*time.Minute + 35*time.Second, want: 55},
		{name: "no check past the window", freshFrom: 8*time.Minute + 40*time.Second, want: 275},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var values []float64
			for at := time.Duration(0); at <= 15*time.Minute; at += scrapeStep {
				switch {
				case at < 5*time.Minute:
					values = append(values, float64(load.Add(at.Truncate(time.Minute)).Unix()))
				case at < tt.freshFrom:
					// The last check before the fault: its age grows through
					// the fault and while the first check after it runs.
					values = append(values, float64(load.Add(4*time.Minute).Unix()))
				default:
					values = append(values, float64(load.Add(at-10*time.Second).Unix()))
				}
			}
			prom := fakePrometheus(t, map[string][]map[string]any{
				"ledger_reconcile_last_success_timestamp_seconds": {rangeSeries(nil, load, values...)},
			})
			o, err := readStand(context.Background(), prom, w)
			if err != nil {
				t.Fatal(err)
			}
			if o.ReconcileAgeWorstS == nil || *o.ReconcileAgeWorstS != tt.want {
				t.Errorf("the oldest check judged is %v s, want %v", deref(o.ReconcileAgeWorstS), tt.want)
			}
		})
	}
}
