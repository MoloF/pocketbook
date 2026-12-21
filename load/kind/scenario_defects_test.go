package main

import (
	"strings"
	"testing"
)

// A scenario whose alerts could not be read proves no absence of an alert:
// a critical one may have fired unseen, and a budget nobody measured must
// not pass for one that held. The profile scenario has no budget of alerts,
// so the run itself has to fail.
func TestScenarioRun_alertsUnread(t *testing.T) {
	for _, name := range []string{"bff", "consumer"} {
		t.Run(name, func(t *testing.T) {
			run := cleanScenarioRun()
			run.Scenario.Name, run.Scenario.Provoked = name, true
			run.AlertsUnread = "read the alerts of Alertmanager: status 503"
			run.Scenario.judgeFault(mustScenario(t, name), run, run.LoadEnd)
			run.Breaches = judgeRun(scenarioBudgetsOf(), run, nil)
			if run.passed() {
				t.Error("the scenario passes with its alerts unread: the absence of an alert is not confirmed")
			}
			if failed := strings.Join(run.Scenario.Failures, "; "); !strings.Contains(failed, "the alerts could not be read") {
				t.Errorf("failures %q do not say the alerts were not read", failed)
			}
			var b strings.Builder
			runSection(&b, run, false)
			if text := b.String(); strings.Contains(text, "alerts budget") || strings.Contains(text, "does not judge them") ||
				!strings.Contains(text, "- Could not be read, so none is judged") {
				t.Errorf("the report speaks of an alerts budget or not of the alerts unread:\n%s", text)
			}
		})
	}
}
