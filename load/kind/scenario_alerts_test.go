package main

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// faultAt is when the fault of a judged scenario began.
var faultAt = time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)

// firing is an alert of the job that began after the fault's start and was
// still firing a minute later.
func firing(name, severity, job string, after time.Duration) firedAlert {
	return firedAlert{
		Name: name, Severity: severity, StartsAt: faultAt.Add(after), LastSeen: faultAt.Add(after + time.Minute),
		Labels: "job=" + job + ",namespace=pocketbook",
	}
}

func mustScenario(t *testing.T, name string) scenarioDef {
	t.Helper()
	def, err := scenarioNamed(name)
	if err != nil {
		t.Fatal(err)
	}
	return def
}

// sayAll fails the test unless got has as many failures as want and each
// says its part of want, in order.
func sayAll(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("failures = %q, want %d: %q", got, len(want), want)
	}
	for i := range want {
		if !strings.Contains(got[i], want[i]) {
			t.Errorf("failure %q, want it to say %q", got[i], want[i])
		}
	}
}

// A required alert counts at its first firing from the fault's start: at
// its deadline it passes, a second past it fails, and one that never came,
// came for another job or only before the fault did not fire. It must come
// with the canon's severity, and one of that severity counts before an
// earlier one of another.
func TestScenarioAlerts_deadline(t *testing.T) {
	const s = time.Second
	outbox := func(after time.Duration) firedAlert {
		return firing("OutboxNotPublishing", "critical", "wallet", after)
	}
	down := func(severity, job string, after time.Duration) firedAlert {
		return firing("ServiceDown", severity, job, after)
	}
	before := down("critical", "wallet", -5*time.Minute)
	before.LastSeen = faultAt.Add(time.Minute)
	tests := []struct {
		name     string
		scenario string
		alerts   []firedAlert
		want     []string
	}{
		{name: "relay at 180 s", scenario: "relay", alerts: []firedAlert{outbox(180 * s)}},
		{name: "relay at 181 s", scenario: "relay", alerts: []firedAlert{outbox(181 * s)}, want: []string{"fired 181 s after the fault, later than 180 s"}},
		{name: "kafka at 180 s", scenario: "kafka", alerts: []firedAlert{outbox(180 * s)}},
		{name: "kafka at 181 s", scenario: "kafka", alerts: []firedAlert{outbox(181 * s)}, want: []string{"later than 180 s"}},
		{name: "wallet at 90 s", scenario: "wallet", alerts: []firedAlert{down("critical", "wallet", 90*s)}},
		{name: "wallet at 91 s", scenario: "wallet", alerts: []firedAlert{down("critical", "wallet", 91*s)}, want: []string{"later than 90 s"}},
		{name: "realtime at 90 s", scenario: "realtime", alerts: []firedAlert{down("warning", "realtime", 90*s)}},
		{name: "realtime at 91 s", scenario: "realtime", alerts: []firedAlert{down("warning", "realtime", 91*s)}, want: []string{"later than 90 s"}},
		{name: "the earliest firing counts", scenario: "relay", alerts: []firedAlert{outbox(250 * s), outbox(100 * s)}},
		{name: "wallet as a warning", scenario: "wallet", alerts: []firedAlert{down("warning", "wallet", 60*s)}, want: []string{"ServiceDown of wallet fired as warning, not critical"}},
		{name: "realtime as critical", scenario: "realtime", alerts: []firedAlert{down("critical", "realtime", 60*s)}, want: []string{"ServiceDown of realtime fired as critical, not warning"}},
		{name: "relay as a warning", scenario: "relay", alerts: []firedAlert{firing("OutboxNotPublishing", "warning", "wallet", 60*s)}, want: []string{"fired as warning, not critical"}},
		{name: "wanted severity counts first", scenario: "wallet", alerts: []firedAlert{down("warning", "wallet", 30*s), down("critical", "wallet", 80*s)}},
		{name: "the outbox rule off", scenario: "relay", want: []string{"OutboxNotPublishing of wallet did not fire"}},
		{name: "ServiceDown rule off", scenario: "wallet", want: []string{"ServiceDown of wallet did not fire"}},
		{
			name: "for another job", scenario: "wallet", alerts: []firedAlert{down("critical", "bff", 30*s)},
			want: []string{"ServiceDown of wallet did not fire", "the critical alert ServiceDown fired (job=bff"},
		},
		{
			name: "only before the fault", scenario: "wallet", alerts: []firedAlert{before},
			want: []string{"ServiceDown of wallet did not fire", "the critical alert ServiceDown fired (job=wallet"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := judgeScenarioAlerts(mustScenario(t, tt.scenario), tt.alerts, faultAt, faultAt.Add(10*time.Minute))
			sayAll(t, v.failures(), tt.want)
		})
	}
}

// bucketOf names the part of the verdict that holds the alert.
func bucketOf(v alertVerdict, a firedAlert) string {
	for _, group := range []struct {
		name   string
		alerts []firedAlert
	}{{"allowed", v.Allowed}, {"failing", v.Failing}, {"warning", v.Warnings}} {
		if slices.Contains(group.alerts, a) {
			return group.name
		}
	}
	return "not judged"
}

// Beside the required alerts each scenario allows its own; any other
// critical alert fails it and a warning is only shown. An alert counts
// from the fault's start to the end of the run, both ends included.
func TestScenarioAlerts_sets(t *testing.T) {
	end := faultAt.Add(10 * time.Minute)
	resolved := firing("ServiceDown", "critical", "player", -3*time.Minute)
	resolved.LastSeen = faultAt.Add(-time.Second)
	lastAtFault := resolved
	lastAtFault.LastSeen = faultAt
	// The wallet's own outbox, already firing when the fault began: the
	// required alert counts only from the fault, and the allowance of the
	// other services' outboxes is not its.
	walletBefore := firing("OutboxNotPublishing", "critical", "wallet", -time.Minute)
	tests := []struct {
		scenario string
		alert    firedAlert
		want     string
	}{
		{scenario: "kafka", alert: firing("ConsumerLagGrowing", "warning", "settlement", time.Minute), want: "allowed"},
		{scenario: "kafka", alert: firing("LineProjectionLagging", "warning", "wallet", time.Minute), want: "allowed"},
		{scenario: "kafka", alert: firing("OutboxNotPublishing", "critical", "settlement", 2*time.Minute), want: "allowed"},
		{scenario: "kafka", alert: firing("OutboxNotPublishing", "critical", "player", 2*time.Minute), want: "allowed"},
		{scenario: "kafka", alert: walletBefore, want: "failing"},
		{scenario: "kafka", alert: firing("ServiceDown", "critical", "settlement", time.Minute), want: "failing"},
		{scenario: "kafka", alert: firing("DeadLetters", "critical", "settlement", time.Minute), want: "failing"},
		{scenario: "wallet", alert: firing("BetErrorBudgetBurn", "critical", "bff", time.Minute), want: "allowed"},
		{scenario: "wallet", alert: firing("LedgerReconcileStale", "critical", "wallet", 4*time.Minute), want: "failing"},
		{scenario: "wallet", alert: firing("ServiceDown", "critical", "bff", time.Minute), want: "failing"},
		{scenario: "bff", alert: firing("ServiceDown", "critical", "bff", time.Minute), want: "allowed"},
		{scenario: "bff", alert: firing("ServiceDown", "critical", "wallet", time.Minute), want: "failing"},
		{scenario: "bff", alert: firing("BetErrorBudgetBurn", "critical", "bff", time.Minute), want: "failing"},
		{scenario: "relay", alert: firing("OutboxNotPublishing", "critical", "settlement", time.Minute), want: "failing"},
		{scenario: "realtime", alert: firing("ServiceDown", "warning", "site", time.Minute), want: "warning"},
		{scenario: "consumer", alert: firing("LedgerReconcileStale", "critical", "wallet", time.Minute), want: "failing"},
		{scenario: "consumer", alert: firing("RealtimeSkippingMessages", "warning", "realtime", time.Minute), want: "warning"},
		{scenario: "consumer", alert: resolved, want: "not judged"},
		{scenario: "consumer", alert: lastAtFault, want: "failing"},
		{scenario: "consumer", alert: firing("ServiceDown", "critical", "player", 10*time.Minute), want: "failing"},
		{scenario: "consumer", alert: firing("ServiceDown", "critical", "player", 10*time.Minute+time.Second), want: "not judged"},
	}
	for _, tt := range tests {
		job := labelValue(tt.alert.Labels, "job")
		t.Run(tt.scenario+" "+tt.alert.Name+" of "+job+" from "+tt.alert.StartsAt.Sub(faultAt).String(), func(t *testing.T) {
			v := judgeScenarioAlerts(mustScenario(t, tt.scenario), []firedAlert{tt.alert}, faultAt, end)
			if got := bucketOf(v, tt.alert); got != tt.want {
				t.Errorf("%s from %s is %s, want %s", tt.alert.Name, tt.alert.StartsAt.Sub(faultAt), got, tt.want)
			}
			if failed := strings.Join(v.failures(), "; "); (tt.want == "failing") != strings.Contains(failed, "the critical alert") {
				t.Errorf("failures %q, want a critical alert among them: %v", failed, tt.want == "failing")
			}
		})
	}
}

// The six scenarios hold the canon's faults, deadlines and sets: a
// required alert loosened, one more allowed or a hold cut short would let a
// run pass that proves less.
func TestScenarioDefs_canon(t *testing.T) {
	type want struct {
		hold     time.Duration
		required []alertRule
		allowed  []alertMatch
		provokes bool
	}
	outbox := []alertRule{{Name: "OutboxNotPublishing", Job: "wallet", Severity: "critical", Within: 180 * time.Second}}
	tests := map[string]want{
		"consumer": {provokes: true},
		"relay":    {hold: 4 * time.Minute, required: outbox},
		"kafka": {hold: 4 * time.Minute, required: outbox, allowed: []alertMatch{
			{Name: "ConsumerLagGrowing"}, {Name: "LineProjectionLagging"}, {Name: "OutboxNotPublishing", NotJob: "wallet"},
		}},
		"wallet": {
			hold: 2 * time.Minute, required: []alertRule{{Name: "ServiceDown", Job: "wallet", Severity: "critical", Within: 90 * time.Second}},
			allowed: []alertMatch{{Name: "BetErrorBudgetBurn"}},
		},
		"realtime": {hold: 2 * time.Minute, required: []alertRule{{Name: "ServiceDown", Job: "realtime", Severity: "warning", Within: 90 * time.Second}}},
		"bff":      {allowed: []alertMatch{{Name: "ServiceDown", Job: "bff"}}, provokes: true},
	}
	if len(scenarios) != len(tests) {
		t.Errorf("%d scenarios, want the six of the canon", len(scenarios))
	}
	for name, w := range tests {
		t.Run(name, func(t *testing.T) {
			def := mustScenario(t, name)
			if def.Hold != w.hold || !slices.Equal(def.Required, w.required) || !slices.Equal(def.Allowed, w.allowed) || (def.Provokes != "") != w.provokes {
				t.Errorf("%s holds %s, requires %+v, allows %+v, provokes %q; want %s, %+v, %+v, provokes: %v",
					name, def.Hold, def.Required, def.Allowed, def.Provokes, w.hold, w.required, w.allowed, w.provokes)
			}
			if def.start == nil || def.undo == nil {
				t.Errorf("%s has no fault or no return of the stand", name)
			}
		})
	}
}

// Any container that restarted fails a scenario, the Strimzi operator's
// and one killed for memory too, of a workload the scenario breaks as well.
// A pod made anew is the fault itself only when it is of a workload the
// scenario breaks; any other fails it.
func TestRestartFailures(t *testing.T) {
	tests := []struct {
		name     string
		scenario string
		restarts []restart
		want     []string
	}{
		{name: "none", scenario: "relay"},
		{name: "a pod of what it breaks", scenario: "bff", restarts: []restart{{Container: "pocketbook/bff-c98596f8d-vtkhh", Restarts: 1, Created: true}}},
		{
			name:     "BFF beside wallet's replicas",
			scenario: "consumer",
			restarts: []restart{{Container: "pocketbook/bff-546d99bbc-jtxpm", Restarts: 1, Created: true}, {Container: "pocketbook/wallet-fd9c6467f-nrths", Restarts: 1, Created: true}},
		},
		{
			name:     "the broker and the operator",
			scenario: "kafka",
			restarts: []restart{{Container: "data/kafka-dual-role-0", Restarts: 1, Created: true}, {Container: "operators/strimzi-cluster-operator-fd5879ccc-4tb4p", Restarts: 1, Created: true}},
		},
		{
			name:     "a pod of what it does not break",
			scenario: "wallet",
			restarts: []restart{{Container: "pocketbook/bff-c98596f8d-vtkhh", Restarts: 1, Created: true}},
			want:     []string{"pocketbook/bff-c98596f8d-vtkhh was made anew, though the scenario does not break it"},
		},
		{name: "a pod when it breaks none", scenario: "relay", restarts: []restart{{Container: "data/kafka-dual-role-0", Restarts: 1, Created: true}}, want: []string{"data/kafka-dual-role-0 was made anew"}},
		{name: "a name that only begins alike", scenario: "wallet", restarts: []restart{{Container: "pocketbook/wallet-worker-5d9f8-abcde", Restarts: 1, Created: true}}, want: []string{"wallet-worker-5d9f8-abcde was made anew"}},
		{name: "a service", scenario: "wallet", restarts: []restart{{Container: "pocketbook/wallet-1/wallet", Restarts: 2}}, want: []string{"pocketbook/wallet-1/wallet restarted 2 times"}},
		{name: "the Strimzi operator", scenario: "kafka", restarts: []restart{{Container: "operators/strimzi-1/strimzi-cluster-operator", Restarts: 1}}, want: []string{"strimzi-cluster-operator restarted 1 times"}},
		{name: "killed for memory", scenario: "relay", restarts: []restart{{Container: "data/redis-1/redis", Restarts: 1, OOMKilled: true}}, want: []string{"data/redis-1/redis restarted"}},
		{
			name:     "a new pod that restarted",
			scenario: "wallet",
			restarts: []restart{{Container: "pocketbook/wallet-fd9c6467f-lqrnx", Restarts: 1, Created: true}, {Container: "pocketbook/wallet-fd9c6467f-lqrnx/wallet", Restarts: 1}},
			want:     []string{"pocketbook/wallet-fd9c6467f-lqrnx/wallet restarted 1 times"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sayAll(t, restartFailures(tt.restarts, mustScenario(t, tt.scenario).Breaks), tt.want)
		})
	}
}

// Each rule fails a scenario that made its fault on its own: its alerts, a
// restart, a kill loop that provoked nothing, a bet placed though only
// refused with 503, no check of the ledger after the return, and a log of
// k6 that holds fewer or more bets than k6 sent.
func TestScenarioFailures_eachRule(t *testing.T) {
	clean := scenarioResult{Provoked: true, CheckedAfterReturn: true, BetsLogged: 44999, BetsSent: 44999}
	with := func(change func(*scenarioResult)) scenarioResult {
		res := clean
		change(&res)
		return res
	}
	tests := []struct {
		name     string
		scenario string
		res      scenarioResult
		restarts []restart
		want     []string
	}{
		{name: "clean bff", scenario: "bff", res: clean},
		{name: "relay provokes nothing", scenario: "relay", res: with(func(r *scenarioResult) { r.Provoked = false })},
		{name: "bff caught no bet", scenario: "bff", res: with(func(r *scenarioResult) { r.Provoked = false }), want: []string{"5 kills did not provoke a bet in flight answered by a retry"}},
		{name: "consumer saw no copy", scenario: "consumer", res: with(func(r *scenarioResult) { r.Provoked = false }), want: []string{"did not provoke a copy dropped by the inbox"}},
		{name: "a bet placed on 503", scenario: "wallet", res: with(func(r *scenarioResult) { r.Bets.PlacedOn503 = 1 }), want: []string{"1 bets that got only 503 were placed"}},
		{name: "no check after the return", scenario: "wallet", res: with(func(r *scenarioResult) { r.CheckedAfterReturn = false }), want: []string{"no check of the ledger ended after the return"}},
		{name: "a log rotated", scenario: "kafka", res: with(func(r *scenarioResult) { r.BetsLogged = 31000 }), want: []string{"the log of k6 holds 31000 logical bets of the 44999 it sent"}},
		{name: "a log with more", scenario: "bff", res: with(func(r *scenarioResult) { r.BetsLogged = 45000 }), want: []string{"holds 45000 logical bets of the 44999"}},
		{name: "a restart", scenario: "realtime", res: clean, restarts: []restart{{Container: "pocketbook/line-1/line", Restarts: 1}}, want: []string{"line restarted 1 times"}},
		{
			name: "a critical alert", scenario: "bff",
			res: with(func(r *scenarioResult) {
				r.Alerts.Failing = []firedAlert{firing("DeadLetters", "critical", "wallet", time.Minute)}
			}),
			want: []string{"the critical alert DeadLetters fired"},
		},
		{
			name: "a late required alert", scenario: "relay",
			res: with(func(r *scenarioResult) {
				r.Alerts = judgeScenarioAlerts(mustScenario(t, "relay"), []firedAlert{firing("OutboxNotPublishing", "critical", "wallet", 200*time.Second)}, faultAt, faultAt.Add(time.Hour))
			}),
			want: []string{"later than 180 s"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sayAll(t, scenarioFailures(mustScenario(t, tt.scenario), tt.res, tt.restarts), tt.want)
		})
	}
}
