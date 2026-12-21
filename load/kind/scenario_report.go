package main

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// projectionWait is how long a scenario waits, after the background, for
// settlement-service to project the last bets it took.
const projectionWait = 2 * time.Minute

// judgeScenario reads what a scenario left of its logical bets, alerts and
// ledger, and records what failed it besides its budgets.
func (r runner) judgeScenario(ctx context.Context, res *scenarioResult, result *runResult, summary k6Summary, w window, keyPrefix string) error {
	res.Client = viewOf(summary.Client, res.Timeline)
	res.BetsLogged, res.LogBytes = len(summary.Client.Bets), summary.LogBytes
	for _, s := range result.Steps {
		res.BetsSent += int(math.Round(s.Sent))
	}
	conn, err := pgx.Connect(ctx, r.cfg.postgresDSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	counts, err := betsByKey(ctx, conn, keyPrefix)
	if err != nil {
		return err
	}
	res.Bets = checkBets(summary.Client.Bets, counts)
	result.Money.BetsLost = max(result.Money.BetsLost, res.Bets.Lost)
	if res.NotProjected, err = waitProjected(ctx, conn, keyPrefix, projectionWait); err != nil {
		return err
	}
	checks, err := r.prom.query(ctx, `max(ledger_reconcile_last_success_timestamp_seconds{namespace="`+appNamespace+`"})`, time.Now())
	if err != nil {
		return err
	}
	res.CheckedAfterReturn = !res.Timeline.Returned.IsZero() && highest(checks) >= float64(res.Timeline.Returned.Unix())

	if res.Timeline.FaultStart.IsZero() {
		return nil
	}
	def, err := scenarioNamed(res.Name)
	if err != nil {
		return err
	}
	res.judgeFault(def, *result, w.loadEnd.Add(settle))
	return nil
}

// judgeFault judges a scenario that made its fault by what its run read up
// to end: its alerts against its sets, or that they could not be read, and
// what fails it besides its budgets.
func (res *scenarioResult) judgeFault(def scenarioDef, run runResult, end time.Time) {
	res.Alerts = judgeScenarioAlerts(def, run.Alerts, res.Timeline.FaultStart, end)
	res.Alerts.Unread = run.AlertsUnread
	res.Failures = append(res.Failures, scenarioFailures(def, *res, run.Stand.Restarts)...)
}

// scenarioFailures are what fails a scenario that made its fault, besides
// its budgets: its alerts, a restart of what it does not break, nothing
// provoked, a bet placed on a refusal, no check of the ledger after the
// return, and a log of k6 that lacks bets it sent.
func scenarioFailures(def scenarioDef, res scenarioResult, restarts []restart) []string {
	failed := res.Alerts.failures()
	failed = append(failed, restartFailures(restarts, def.Breaks)...)
	if def.Provokes != "" && !res.Provoked {
		failed = append(failed, fmt.Sprintf("%d kills did not provoke %s: the run proved nothing", maxKills, def.Provokes))
	}
	if res.Bets.PlacedOn503 > 0 {
		failed = append(failed, fmt.Sprintf("%d bets that got only 503 were placed", res.Bets.PlacedOn503))
	}
	if !res.CheckedAfterReturn {
		failed = append(failed, "no check of the ledger ended after the return")
	}
	// kubectl logs serves only the current file of the log, which the
	// kubelet rotates: the bets judged must be all the bets sent.
	if res.BetsLogged != res.BetsSent {
		failed = append(failed, fmt.Sprintf("the log of k6 holds %d logical bets of the %d it sent, so the client is judged on a part of the run",
			res.BetsLogged, res.BetsSent))
	}
	return failed
}

// scenarioSection is a scenario's part of the report: its timeline, what the
// client saw by phase, the alerts with their delays, and the money.
func scenarioSection(b *strings.Builder, res *scenarioResult) {
	fmt.Fprintf(b, "\n### Scenario %s\n\n- Fault: %s\n", res.Name, res.Fault)
	if !res.Timeline.FaultStart.IsZero() {
		fmt.Fprintf(b, "- %s\n", timelineLine(res))
	}
	for _, e := range res.Events {
		fmt.Fprintf(b, "  - %s\n", e)
	}
	if len(res.Failures) > 0 {
		b.WriteString("\n**The scenario failed:**\n\n")
		for _, f := range res.Failures {
			fmt.Fprintf(b, "- %s\n", f)
		}
	}
	b.WriteString("\n#### What the client saw\n\n")
	phaseTable(b, "Logical bets", res.Client.Bets)
	phaseTable(b, "Attempts of the bets", res.Client.Attempts)
	phaseTable(b, "Pages of the site", res.Client.Pages)
	phaseTable(b, "WebSocket clients", res.Client.Sockets)
	fmt.Fprintf(b, "- Bets begun in the fault that got their answer by a retry: %d\n", res.Client.AnsweredByRetry)
	fmt.Fprintf(b, "- The log of k6: %d logical bets of the %d sent, %.1f MiB read\n", res.BetsLogged, res.BetsSent, float64(res.LogBytes)/(1<<20))
	switch {
	case res.Client.Tail503S > 0 && res.Client.Tail503FromReturn:
		fmt.Fprintf(b, "- The last 503 came %.1f s after the return\n", res.Client.Tail503S)
	case res.Client.Tail503S > 0:
		fmt.Fprintf(b, "- The last 503 came %.1f s after the pods were ready again\n", res.Client.Tail503S)
	}
	alertsSection(b, res.Alerts)
	b.WriteString("\n#### Money and events\n\n")
	fmt.Fprintf(b, "- Logical bets with more than one bet in the database: %d; accepted ones with none: %d; placed though only refused with 503: %d\n",
		res.Bets.IdempotencyViolations, res.Bets.Lost, res.Bets.PlacedOn503)
	fmt.Fprintf(b, "- Bets settlement-service has not projected: %d\n", res.NotProjected)
	fmt.Fprintf(b, "- A check of the ledger ended after the return: %v\n", res.CheckedAfterReturn)
}

// timelineLine is the times of the fault as far as the run saw them: what
// it never saw, ready pods or empty outboxes, is named so, never shown as a
// zero time or 0 s; the failures and the interrupt say why.
func timelineLine(res *scenarioResult) string {
	t := res.Timeline
	parts := []string{"Fault from " + t.FaultStart.Format(time.TimeOnly), "not undone"}
	if !t.Returned.IsZero() {
		parts[1] = fmt.Sprintf("undone %s (%s)", t.Returned.Format(time.TimeOnly), t.Returned.Sub(t.FaultStart).Round(time.Second))
	}
	if t.Ready.IsZero() {
		parts = append(parts, "pods not seen ready")
	} else {
		parts = append(parts, "pods ready "+t.Ready.Format(time.TimeOnly))
	}
	switch {
	case res.OutboxDrainS == nil:
		parts = append(parts, "outboxes not seen empty")
	case len(res.OutboxesWaiting) > 0:
		parts = append(parts, fmt.Sprintf("outboxes still waiting %.0f s after the return: %s", *res.OutboxDrainS, strings.Join(res.OutboxesWaiting, ", ")))
	default:
		parts = append(parts, fmt.Sprintf("outboxes empty %.0f s after the return", *res.OutboxDrainS))
	}
	line := strings.Join(parts, ", ")
	if res.Interrupted != "" {
		line += "; the run was interrupted " + res.Interrupted
	}
	return line
}

// phaseTable is one count of what the client saw, a row per answer and a
// column per phase.
func phaseTable(b *strings.Builder, title string, by map[string]map[string]int) {
	answers := map[string]bool{}
	for _, phase := range by {
		for answer := range phase {
			answers[answer] = true
		}
	}
	if len(answers) == 0 {
		return
	}
	fmt.Fprintf(b, "%s:\n\n| | Before the fault | During it | After the return |\n| --- | --- | --- | --- |\n", title)
	for _, answer := range slices.Sorted(maps.Keys(answers)) {
		fmt.Fprintf(b, "| %s | %d | %d | %d |\n", answer, by[phaseBefore][answer], by[phaseDuring][answer], by[phaseAfter][answer])
	}
	b.WriteString("\n")
}

// alertsSection is how the alerts of a scenario were judged.
func alertsSection(b *strings.Builder, v alertVerdict) {
	b.WriteString("\n#### Alerts\n\n")
	if v.Unread != "" {
		fmt.Fprintf(b, "- Could not be read, so none is judged: %s\n", v.Unread)
		return
	}
	if len(v.Required) == 0 {
		b.WriteString("- Required: none\n")
	}
	for _, r := range v.Required {
		if r.DelayS == nil {
			fmt.Fprintf(b, "- Required %s of %s, %s, within %.0f s: did not fire\n", r.Name, r.Job, r.WantSeverity, r.WithinS)
			continue
		}
		fmt.Fprintf(b, "- Required %s of %s, %s, within %.0f s: %s, %.0f s after the fault began\n", r.Name, r.Job, r.WantSeverity, r.WithinS, r.Severity, *r.DelayS)
	}
	for _, group := range []struct {
		what   string
		alerts []firedAlert
	}{{"Allowed", v.Allowed}, {"Critical, not allowed", v.Failing}, {"Warning, shown", v.Warnings}} {
		for _, a := range group.alerts {
			fmt.Fprintf(b, "- %s: %s (%s) from %s: %s\n", group.what, a.Name, a.Severity, a.StartsAt.Format(time.TimeOnly), a.Labels)
		}
	}
}
