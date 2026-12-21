package main

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// scenarioBudgetsOf are the budgets of the profile scenario.
func scenarioBudgetsOf() Budgets {
	return Budgets{
		LedgerInvariantViolations: ptr(0), ReconcileAgeWorstS: ptr(180), UnbalancedOperations: ptr(0), BetsLost: ptr(0),
		BetsNotHeldOnce: ptr(0), DeadLetters: ptr(0), IdempotencyViolations: ptr(0), BetsNotProjected: ptr(0), OutboxDrainS: ptr(60),
	}
}

// A run that kept every promise, as the money of a scenario reads it.
func cleanScenarioRun() runResult {
	at := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	age := 40.0
	return runResult{
		LoadStart: at, LoadEnd: at.Add(15 * time.Minute),
		Stand: standOutcome{ReconcileAgeWorstS: &age},
		Scenario: &scenarioResult{
			Name: "bff", Timeline: timeline{FaultStart: at.Add(time.Minute), Returned: at.Add(2 * time.Minute)},
			OutboxDrainS: ptr(3), CheckedAfterReturn: true,
		},
	}
}

func breachNames(breaches []breach) []string {
	var names []string
	for _, b := range breaches {
		names = append(names, b.Budget)
	}
	return names
}

// The money a scenario guards fails its run: a retry under a new key gives
// one logical bet two bets, and an extra posting unbalances an operation.
// A clean run holds every budget.
func TestJudgeRun_scenarioMoney(t *testing.T) {
	if got := judgeRun(scenarioBudgetsOf(), cleanScenarioRun(), nil); len(got) != 0 {
		t.Fatalf("a clean scenario breaches %v", got)
	}

	// The client repeated the bet under a new key: both keys were placed.
	retried := logicalBet{Attempts: []attempt{{Key: "run-bet-1-1", Answer: "no_answer"}, {Key: "run-bet-1-1-again", Answer: "accepted"}}}
	newKey := cleanScenarioRun()
	newKey.Scenario.Bets = checkBets([]logicalBet{retried}, map[string]int{"run-bet-1-1": 1, "run-bet-1-1-again": 1})
	if got := breachNames(judgeRun(scenarioBudgetsOf(), newKey, nil)); len(got) != 1 || got[0] != "idempotency_violations" {
		t.Errorf("a retry under a new key breaches %v, want idempotency_violations", got)
	}

	extra := cleanScenarioRun()
	extra.Money.UnbalancedOperations = 1
	if got := breachNames(judgeRun(scenarioBudgetsOf(), extra, nil)); len(got) != 1 || got[0] != "unbalanced_operations" {
		t.Errorf("an extra posting breaches %v, want unbalanced_operations", got)
	}

	// A run that never returned the stand, or was interrupted before its
	// outboxes were watched, measured no drain: it is not taken for 0 s.
	never := cleanScenarioRun()
	never.Scenario.Timeline.Returned, never.Scenario.OutboxDrainS = time.Time{}, nil
	if got := judgeRun(scenarioBudgetsOf(), never, nil); len(got) != 1 || got[0].Budget != "outbox_drain_s" || !got[0].Unmeasured {
		t.Errorf("a scenario that never watched the outboxes breaches %+v, want outbox_drain_s unmeasured", got)
	}
}

// One logical bet is at most one bet; an accepted one is exactly one; one
// the stand only refused with 503 is none.
func TestCheckBets(t *testing.T) {
	accepted := logicalBet{Attempts: []attempt{{Key: "a", Answer: "accepted"}}}
	refused := logicalBet{Attempts: []attempt{{Key: "b", Answer: "status_503"}, {Key: "b", Answer: "status_503"}}}
	got := checkBets([]logicalBet{accepted, refused}, map[string]int{"a": 1})
	if got != (betChecks{}) {
		t.Errorf("checks = %+v, want none broken", got)
	}
	got = checkBets([]logicalBet{accepted, refused}, map[string]int{"a": 2, "b": 1})
	if got.IdempotencyViolations != 1 || got.PlacedOn503 != 1 {
		t.Errorf("checks = %+v, want a bet placed twice and one placed on 503", got)
	}
	if got := checkBets([]logicalBet{accepted}, map[string]int{}); got.Lost != 1 {
		t.Errorf("checks = %+v, want the accepted bet lost", got)
	}
}

// The alerts of a scenario are judged by its sets: the required one in its
// time from the fault, the allowed ones, any other critical one fails, a
// warning is shown. With the outbox rule off, the relay fails.
func TestJudgeScenarioAlerts(t *testing.T) {
	relay, err := scenarioNamed("relay")
	if err != nil {
		t.Fatal(err)
	}
	fault := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	end := fault.Add(10 * time.Minute)
	fired := func(name, severity, job string, after time.Duration) firedAlert {
		return firedAlert{Name: name, Severity: severity, StartsAt: fault.Add(after), LastSeen: fault.Add(after + time.Minute), Labels: "job=" + job + ",namespace=pocketbook"}
	}
	tests := []struct {
		name   string
		alerts []firedAlert
		want   []string
	}{
		{name: "in time", alerts: []firedAlert{fired("OutboxNotPublishing", "critical", "wallet", 170*time.Second)}},
		{name: "the outbox rule off", want: []string{"OutboxNotPublishing of wallet did not fire"}},
		{name: "late", alerts: []firedAlert{fired("OutboxNotPublishing", "critical", "wallet", 200*time.Second)}, want: []string{"fired 200 s after the fault, later than 180 s"}},
		{name: "another critical", alerts: []firedAlert{
			fired("OutboxNotPublishing", "critical", "wallet", 160*time.Second), fired("ServiceDown", "critical", "player", time.Minute),
		}, want: []string{"the critical alert ServiceDown fired"}},
		{name: "a warning", alerts: []firedAlert{
			fired("OutboxNotPublishing", "critical", "wallet", 160*time.Second), fired("ConsumerLagGrowing", "warning", "settlement", time.Minute),
		}},
		{name: "one before the fault", alerts: []firedAlert{
			fired("OutboxNotPublishing", "critical", "wallet", -10*time.Minute), fired("OutboxNotPublishing", "critical", "wallet", 150*time.Second),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := judgeScenarioAlerts(relay, tt.alerts, fault, end).failures()
			if len(got) != len(tt.want) {
				t.Fatalf("failures = %v, want %v", got, tt.want)
			}
			for i, want := range tt.want {
				if !strings.Contains(got[i], want) {
					t.Errorf("failure %q, want it to say %q", got[i], want)
				}
			}
		})
	}
	kafka, _ := scenarioNamed("kafka")
	v := judgeScenarioAlerts(kafka, []firedAlert{
		fired("OutboxNotPublishing", "critical", "wallet", 170*time.Second), fired("OutboxNotPublishing", "critical", "settlement", 175*time.Second),
	}, fault, end)
	if len(v.failures()) != 0 || len(v.Allowed) != 1 {
		t.Errorf("kafka: failures %v, allowed %v; want the other service's outbox allowed", v.failures(), v.Allowed)
	}
}

// A scenario that provoked nothing, a container that restarted, a bet
// placed on 503 or no check after the return fail it.
func TestScenarioFailures(t *testing.T) {
	consumer, _ := scenarioNamed("consumer")
	clean := scenarioResult{Provoked: true, CheckedAfterReturn: true}
	if got := scenarioFailures(consumer, clean, []restart{{Container: "pocketbook/wallet-2", Restarts: 1, Created: true}}); len(got) != 0 {
		t.Errorf("a clean consumer fails on %v", got)
	}
	broken := scenarioResult{Bets: betChecks{PlacedOn503: 2}}
	got := scenarioFailures(consumer, broken, []restart{{Container: "operators/strimzi/strimzi-cluster-operator", Restarts: 1}})
	for _, want := range []string{"restarted 1 times", "did not provoke a copy dropped", "2 bets that got only 503", "no check of the ledger"} {
		if !strings.Contains(strings.Join(got, "; "), want) {
			t.Errorf("failures %v, want one that says %q", got, want)
		}
	}
}

// The age of the ledger check is not judged while a fault holds and for a
// check after the return.
func TestJudgedPoints(t *testing.T) {
	start := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	points := []measure.Point{{At: time.Minute, Value: 1}, {At: 3 * time.Minute, Value: 2}, {At: 6 * time.Minute, Value: 3}}
	w := window{loadStart: start, notJudgedFrom: start.Add(2 * time.Minute), notJudgedTo: start.Add(5 * time.Minute)}
	got := judgedPoints(points, w)
	if len(got) != 2 || got[0].Value != 1 || got[1].Value != 3 {
		t.Errorf("judged points = %v, want those at 1 and 6 minutes", got)
	}
	if len(judgedPoints(points, window{loadStart: start})) != 3 {
		t.Error("a run with no fault left points out")
	}
}

// A scenario is named by NAME, one of the six.
func TestScenarioNamed(t *testing.T) {
	for _, name := range []string{"consumer", "relay", "kafka", "wallet", "realtime", "bff"} {
		if _, err := scenarioNamed(name); err != nil {
			t.Error(err)
		}
	}
	if _, err := scenarioNamed("dns"); err == nil || !strings.Contains(err.Error(), "NAME is one of") {
		t.Errorf("an unknown scenario: %v", err)
	}
}

// The consumer kills the running wallet pod that settled most over the last
// minute; a pod gone since, or rates of none, leave the first running pod.
func TestBusiestSettler(t *testing.T) {
	pods := []string{"wallet-a", "wallet-b"}
	rate := func(pod string, value float64) map[string]any {
		return instantSeries(map[string]string{"pod": pod}, value)
	}
	tests := []struct {
		name  string
		rates []map[string]any
		want  string
	}{
		{name: "the second settles most", rates: []map[string]any{rate("wallet-a", 3), rate("wallet-b", 9)}, want: "wallet-b"},
		{name: "the first settles most", rates: []map[string]any{rate("wallet-a", 9), rate("wallet-b", 3)}, want: "wallet-a"},
		{name: "the busiest is gone", rates: []map[string]any{rate("wallet-killed", 20), rate("wallet-b", 3)}, want: "wallet-b"},
		{name: "no rates", want: "wallet-a"},
		{name: "rates of zero", rates: []map[string]any{rate("wallet-a", 0), rate("wallet-b", 0)}, want: "wallet-a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := fakePrometheus(t, map[string][]map[string]any{`rate(ledger_tx_total{namespace="pocketbook", kind=~"win|loss|void|release|resettlement"}[1m])`: tt.rates})
			got, err := busiestSettler(t.Context(), p, pods)
			if err != nil || got != tt.want {
				t.Errorf("busiestSettler = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}
