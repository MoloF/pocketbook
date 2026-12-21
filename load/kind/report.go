package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	soakreport "github.com/MoloF/pocketbook/load/soak/report"
)

// The targets of the stand's load: what the report measures against, not
// what it guarantees.
const (
	targetBetsPerSecond        = 1000
	targetFeedUpdatesPerSecond = 10000
)

// report is a run of the kind stand: what it was asked to do, what it
// measured and how it was judged. scale has a run for each count of
// wallet-service's replicas, the others one.
type report struct {
	Profile string          `json:"profile"`
	Run     string          `json:"run"`
	Host    soakreport.Host `json:"host"`
	Started time.Time       `json:"started"`
	// Asked is the profile the run was given.
	Asked  Profile     `json:"asked"`
	Runs   []runResult `json:"runs"`
	Passed bool        `json:"passed"`
	// Failure is why a run could not be made or judged at all.
	Failure string `json:"failure,omitempty"`
	// HostLoad is what the programs of the host outside the stand did, and
	// Void a run they took the cores in, whatever its budgets say.
	HostLoad hostLoad `json:"host_load"`
	Void     bool     `json:"void,omitempty"`
	// Unreturned is what the run could not set back on the stand, which
	// the next run would find so.
	Unreturned string `json:"unreturned,omitempty"`
}

// runResult is one run of bets.js and what the stand did under it.
type runResult struct {
	WalletReplicas int          `json:"wallet_replicas"`
	LoadStart      time.Time    `json:"load_start,omitzero"`
	LoadEnd        time.Time    `json:"load_end,omitzero"`
	Steps          []step       `json:"steps"`
	Limit          *limit       `json:"limit,omitempty"`
	Stand          standOutcome `json:"stand"`
	Alerts         []firedAlert `json:"alerts"`
	// AlertsUnread is why Alertmanager could not be read, if it could not:
	// the alerts above are then only those seen before.
	AlertsUnread  string       `json:"alerts_unread,omitempty"`
	Money         moneyOutcome `json:"money"`
	DiskGrowthGiB float64      `json:"disk_growth_gib"`
	// BetsAtStart are the bets the database held before the run: the
	// reconciliation reads the whole ledger, so runs compare only on alike
	// databases.
	BetsAtStart int64 `json:"bets_at_start"`
	// Failure is why the run measured nothing it could be judged by: in
	// limit and scale, that no step held.
	Failure string `json:"failure,omitempty"`
	// Pages is what the pages of the site beside the bets got: shown, not
	// judged.
	Pages    *pageStats `json:"pages,omitempty"`
	Breaches []breach   `json:"breaches"`
	// Scenario is the failure scenario of a run of the profile scenario.
	Scenario *scenarioResult `json:"scenario,omitempty"`
}

// write writes the report as JSON and as Markdown, side by side under dir,
// and returns the path of the Markdown.
func (r report) write(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	base := filepath.Join(dir, "kind-"+r.Run+"-"+r.Profile)
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(base+".json", append(data, '\n'), 0o644); err != nil {
		return "", err
	}
	return base + ".md", os.WriteFile(base+".md", []byte(r.markdown()), 0o644)
}

// passed tells whether the run measured what it was asked to and held
// every budget.
func (r runResult) passed() bool {
	return r.Failure == "" && len(r.Breaches) == 0 && (r.Scenario == nil || len(r.Scenario.Failures) == 0)
}

// passed tells whether the whole run passed: it failed nothing, each of its
// runs passed, and the host left it its cores. A void run passed nothing,
// in its JSON too.
func (r report) passed() bool {
	if r.Failure != "" || r.Void || r.Unreturned != "" {
		return false
	}
	for _, run := range r.Runs {
		if !run.passed() {
			return false
		}
	}
	return true
}

// verdict names the run: one that left the stand unreturned failed, void
// or not.
func (r report) verdict() string {
	switch {
	case r.Unreturned != "":
		return "failed"
	case r.Void:
		return "void"
	case r.Passed:
		return "passed"
	}
	return "failed"
}

// markdown is the report a person reads.
func (r report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Load of the kind stand: %s, %s\n\n", r.Profile, r.verdict())
	fmt.Fprintf(&b, "- Run: %s, started %s\n", r.Run, r.Started.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Host: %s/%s, %d CPUs, %s\n", r.Host.OS, r.Host.Arch, r.Host.CPUs, r.Host.CPUModel)
	fmt.Fprintf(&b, "- Bets: %s through web-proxy, %d players of one brand, at most %d in flight\n", r.Asked.rates(), r.Asked.Players, r.Asked.MaxVUs)
	if r.Asked.SiteRate > 0 {
		fmt.Fprintf(&b, "- Pages of the site: %d a second", r.Asked.SiteRate)
		if r.Asked.SiteWarmup > 0 {
			fmt.Fprintf(&b, ", after a warm-up of %s", time.Duration(r.Asked.SiteWarmup))
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "- Targets: %d bets a second and %d updates of the feed a second\n", targetBetsPerSecond, targetFeedUpdatesPerSecond)
	hostSection(&b, r.HostLoad)
	if r.Unreturned != "" {
		fmt.Fprintf(&b, "\n**The stand is not returned:** %s; make infra-down and make infra-up make it anew\n", r.Unreturned)
	}
	if r.Failure != "" {
		fmt.Fprintf(&b, "\n**The run could not be judged:** %s\n", r.Failure)
	}
	if len(r.Runs) > 1 {
		scaleSection(&b, r.Runs)
	}
	for _, run := range r.Runs {
		runSection(&b, run, len(r.Runs) > 1)
	}
	return b.String()
}

// rates describes the steps the profile asks for.
func (p Profile) rates() string {
	if p.StartRate == 0 {
		return fmt.Sprintf("%d a second for %s", p.BetRate, time.Duration(p.Duration))
	}
	return fmt.Sprintf("from %d to %d a second by %d, %s a step", p.StartRate, p.MaxRate, p.RateStep, time.Duration(p.StepDuration))
}

// scaleSection is the limit at each count of replicas, as a table and a
// chart.
func scaleSection(b *strings.Builder, runs []runResult) {
	b.WriteString("\n## Limit by replicas of wallet-service\n\n")
	b.WriteString("| Replicas | Bets in the database | Limit, bets/s | Broken at | Why |\n| --- | --- | --- | --- | --- |\n")
	var replicas, limits []string
	for _, run := range runs {
		if run.Limit == nil {
			continue
		}
		fmt.Fprintf(b, "| %d | %d | %s | %s | %s |\n", run.WalletReplicas, run.BetsAtStart, run.Limit.text(), rateText(run.Limit.BrokenAt), run.Limit.Why)
		replicas = append(replicas, fmt.Sprint(run.WalletReplicas))
		limits = append(limits, fmt.Sprint(run.Limit.Rate))
	}
	b.WriteString("\n```mermaid\nxychart-beta\n    title \"Limit by replicas of wallet-service\"\n")
	fmt.Fprintf(b, "    x-axis \"Replicas\" [%s]\n    y-axis \"Bets a second\"\n    line [%s]\n```\n", strings.Join(replicas, ", "), strings.Join(limits, ", "))
}

func (l limit) text() string {
	switch {
	case l.AtLeast:
		return fmt.Sprintf("%d or more", l.Rate)
	case l.Rate == 0 && l.BrokenAt > 0:
		return fmt.Sprintf("below %d", l.BrokenAt)
	}
	return fmt.Sprint(l.Rate)
}

func rateText(rate int) string {
	if rate == 0 {
		return "-"
	}
	return fmt.Sprint(rate)
}

// inherited says why an alert is not the run's own: a growth judged over a
// window that began before the load, or one already firing when the load
// began, judged only if still firing at its end; nothing of any other.
func inherited(a firedAlert, run runResult) string {
	switch {
	case a.before(run.LoadStart):
		return ", a growth over a window that began before the load, not judged"
	case !a.StartsAt.Before(run.LoadStart):
		return ""
	case a.judged(run.LoadStart, run.LoadEnd):
		return ", before the load, still firing at its end"
	}
	return fmt.Sprintf(", before the load, last firing at %s, not judged", a.LastSeen.Format(time.RFC3339))
}

// runSection is one run: its steps, the limit, the stand and the verdict.
func runSection(b *strings.Builder, run runResult, titled bool) {
	if titled {
		fmt.Fprintf(b, "\n## %d replicas of wallet-service\n", run.WalletReplicas)
	}
	// A run cut short before k6 ended has no window of its load to show.
	if run.LoadStart.IsZero() {
		fmt.Fprintf(b, "\n- Load: not measured, %d replicas of wallet-service\n", run.WalletReplicas)
	} else {
		fmt.Fprintf(b, "\n- Load: %s to %s, %d replicas of wallet-service\n",
			run.LoadStart.Format(time.RFC3339), run.LoadEnd.Format(time.RFC3339), run.WalletReplicas)
	}
	fmt.Fprintf(b, "- Database: %d bets before the run\n", run.BetsAtStart)
	if run.Limit != nil {
		fmt.Fprintf(b, "- **Limit: %s bets a second**", run.Limit.text())
		if run.Limit.BrokenAt > 0 {
			fmt.Fprintf(b, "; %d broke it: %s", run.Limit.BrokenAt, run.Limit.Why)
		}
		b.WriteString("\n")
	}
	if run.Pages != nil {
		fmt.Fprintf(b, "- Pages of the site: p99 %s ms, %.0f failed, not judged\n", measure.Format(run.Pages.P99Ms), run.Pages.Failed)
	}
	if run.Failure != "" {
		fmt.Fprintf(b, "- **The run measured nothing: %s**\n", run.Failure)
	}
	stepsTable(b, run.Steps)
	bottleneckTable(b, run.Steps)
	memoryTable(b, run.Stand.Memory)
	goroutinesTable(b, run.Stand.Goroutines)
	if run.Scenario != nil {
		scenarioSection(b, run.Scenario)
	}
	moneySection(b, run)
	fmt.Fprintf(b, "- Disk of the Docker VM filled by %s GiB\n", measure.Format(run.DiskGrowthGiB))
	restartsSection(b, run)
	b.WriteString("\n### Budgets\n\n")
	if len(run.Breaches) == 0 {
		b.WriteString("Every budget held.\n")
	}
	for _, breach := range run.Breaches {
		fmt.Fprintf(b, "- **%s**\n", breach)
	}
}

// restartsSection is what restarted during the run and the alerts it saw,
// or that it could not read them.
func restartsSection(b *strings.Builder, run runResult) {
	b.WriteString("\n### Restarts and alerts\n\n")
	if len(run.Stand.Restarts) == 0 && len(run.Alerts) == 0 && run.AlertsUnread == "" {
		b.WriteString("No container restarted, no alert fired.\n")
	}
	// Only a profile with a budget of alerts has it unmeasured among its
	// breaches: limit and scale judge no alert at all.
	budgeted := slices.ContainsFunc(run.Breaches, func(br breach) bool { return br.Budget == "alerts" && br.Unmeasured })
	switch {
	case run.AlertsUnread != "" && run.Scenario != nil:
		fmt.Fprintf(b, "- The alerts could not be read, which fails the scenario: %s\n", run.AlertsUnread)
	case run.AlertsUnread != "" && budgeted:
		fmt.Fprintf(b, "- The alerts could not be read, so the alerts budget is not measured: %s\n", run.AlertsUnread)
	case run.AlertsUnread != "":
		fmt.Fprintf(b, "- The alerts could not be read, and this profile does not judge them: %s\n", run.AlertsUnread)
	}
	for _, r := range run.Stand.Restarts {
		switch {
		case r.Created:
			fmt.Fprintf(b, "- %s was made anew during the run\n", r.Container)
		case r.OOMKilled:
			fmt.Fprintf(b, "- %s restarted %d times, killed for memory\n", r.Container, r.Restarts)
		default:
			fmt.Fprintf(b, "- %s restarted %d times\n", r.Container, r.Restarts)
		}
	}
	for _, a := range run.Alerts {
		fmt.Fprintf(b, "- Alert %s (%s) from %s%s: %s\n", a.Name, a.Severity, a.StartsAt.Format(time.RFC3339), inherited(a, run), a.Labels)
	}
}

// moneySection is the money of the run: the bets in the database against
// those k6 saw, their holds, the operations, the invariants and how fresh
// their check was, and the dead letters.
func moneySection(b *strings.Builder, run runResult) {
	m := run.Money
	fmt.Fprintf(b, "\n### Money\n\n- Bets of the run in the database: %d, of them %d whose request failed; lost: %d; cut off in flight: %d; "+
		"beyond those k6 saw and those cut off: %d\n",
		m.BetsInDatabase, m.PlacedUnanswered, m.BetsLost, m.BetsInterrupted, m.BetsUnexpected)
	fmt.Fprintf(b, "- Bets without exactly one hold: %d; operations of the ledger that do not sum to zero: %d\n", m.BetsNotHeldOnce, m.UnbalancedOperations)
	age := "not seen, in a run too short for a check"
	switch a := run.Stand.ReconcileAgeWorstS; {
	case run.Stand.ReconcileNever:
		age = "none during the run"
	case a != nil:
		age = measure.Format(*a) + " s"
	}
	fmt.Fprintf(b, "- Highest ledger_invariant_violations: %s, the oldest check behind it %s; messages to a dead-letter topic: %s\n",
		measure.Format(run.Stand.InvariantViolations), age, measure.Format(run.Stand.DeadLetters))
}

func stepsTable(b *strings.Builder, steps []step) {
	b.WriteString("\n### Steps\n\nThe time is of the accepted bets. A bet refused for a market closed since the catalog was read is refused; " +
		"any other refusal, status or a missing answer is a failure.\n\n")
	b.WriteString("| Rate | Sent | Share | Accepted | Refused | Failed | Failed by answer | p50, ms | p95, ms | p99, ms | Max, ms | Held |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, s := range steps {
		held := "not reached"
		switch {
		case s.Held:
			held = "yes"
		case s.Broken != "":
			held = "no: " + s.Broken
		}
		fmt.Fprintf(b, "| %d | %.0f | %s | %.0f | %.0f | %.0f | %s | %s | %s | %s | %s | %s |\n", s.Rate, s.Sent, measure.Format(s.RateShare),
			s.Accepted, s.Refused, s.Errors, byAnswer(s.Failures),
			measure.Format(s.P50Ms), measure.Format(s.P95Ms), measure.Format(s.P99Ms), measure.Format(s.MaxMs), held)
	}
}

// byAnswer lists the failures by answer, the most first.
func byAnswer(failures map[string]float64) string {
	answers := slices.Collect(maps.Keys(failures))
	slices.SortFunc(answers, func(a, b string) int {
		if c := cmp.Compare(failures[b], failures[a]); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	})
	parts := make([]string, len(answers))
	for i, answer := range answers {
		parts[i] = fmt.Sprintf("%s %.0f", answer, failures[answer])
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ", ")
}

// bottleneckTable shows, step by step, where the stand spent its time:
// the bets it accepted, each replica of wallet-service's share and CPU,
// their time in BFF, the three busiest containers, the throttled ones, the
// waits of the pools and of PgBouncer, the outbox, the consumers,
// PostgreSQL with its WAL, and the feed.
func bottleneckTable(b *strings.Builder, steps []step) {
	b.WriteString("\n### The stand by step\n\nThe means of each step, without its first window of a rate.\n\n")
	b.WriteString("| Rate | Accepted/s | Wallet pods, bets/s | Wallet pods, cores | BFF p99, ms | Busiest CPU, cores | Throttled share " +
		"| Pool waits, s/s | PgBouncer waits, s/s | Outbox age, s | Lag | Commits/s | WAL, MiB/s | Feed/s |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, s := range steps {
		if !s.ran() {
			continue
		}
		v := s.Signals
		fmt.Fprintf(b, "| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", s.Rate,
			measure.Format(v["bets_accepted_per_s"]), listed(v, topSignals(v, "wallet_bets_per_s", 4), 0),
			listed(v, topSignals(v, "wallet_cpu_cores", 4), 0), measure.Format(v["bff_bet_p99_ms"]),
			listed(v, topSignals(v, "cpu_cores", 3), 0), listed(v, topSignals(v, "cpu_throttled_share", 3), 0.1),
			listed(v, topSignals(v, "pool_wait_s_per_s", 2), 0.01), listed(v, topSignals(v, "pgbouncer_wait_s_per_s", 2), 0.01),
			measure.Format(v["outbox_age_s"]), measure.Format(v["consumer_lag"]),
			measure.Format(v["postgres_commits_per_s"]), measure.Format(v["wal_mib_per_s"]), measure.Format(v["feed_odds_per_s"]))
	}
}

// listed writes the named values from at, without the signal's name.
func listed(values map[string]float64, names []string, from float64) string {
	var parts []string
	for _, name := range names {
		if values[name] >= from {
			_, what, _ := strings.Cut(name, " ")
			parts = append(parts, what+" "+measure.Format(values[name]))
		}
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ", ")
}

func memoryTable(b *strings.Builder, memory []containerMemory) {
	b.WriteString("\n### Memory\n\nThe working set of each container and its RSS: their peaks over the load, its limit, " +
		"the share of the limit its RSS reached, and the Theil-Sen slope of the floor of its working set over the last two " +
		"thirds of the load, every sample lowered to the lowest of the ten minutes up to it, once ten minutes lie behind it. " +
		"The limit judges the RSS: the working set counts the cache of files, which the kernel gives back before it kills a " +
		"container for memory; RSS leaves out shared memory, tmpfs and the kernel's, which the kill of a container shows " +
		"instead. A container without an RSS, shown -, is judged by its working set; a slope shown - had too few points, " +
		"and a budget no slope could be taken for is unmeasured. The reserve of a Go runtime, its free heap and its stacks, " +
		"is not taken off, as the soak takes it off.\n\n")
	b.WriteString("| Container | Working set, MiB | RSS, MiB | Limit, MiB | Share | Slope, MiB/min |\n| --- | --- | --- | --- | --- | --- |\n")
	for _, c := range memory {
		share, rss := "-", "-"
		if c.LimitMiB > 0 {
			share = measure.Format(c.judgedMiB() / c.LimitMiB)
		}
		if !c.NoRSS {
			rss = measure.Format(c.RSSPeakMiB)
		}
		fmt.Fprintf(b, "| %s/%s/%s | %s | %s | %s | %s | %s |\n", c.Namespace, c.Pod, c.Container,
			measure.Format(c.PeakMiB), rss, measure.Format(c.LimitMiB), share, slopeText(c.SlopeMiBPerMin, c.NoSlope))
	}
}

func goroutinesTable(b *strings.Builder, goroutines []processGoroutines) {
	b.WriteString("\n### Goroutines\n\nThe floor of each Go process, every sample lowered to the lowest of the last three, " +
		"at the start and the end of the last two thirds of the load, and its slope; - when the floor had too few points.\n\n")
	b.WriteString("| Pod | Floor at start | Floor at end | Slope, /min |\n| --- | --- | --- | --- |\n")
	for _, g := range goroutines {
		fmt.Fprintf(b, "| %s | %s | %s | %s |\n", g.Pod, measure.Format(g.FloorStart), measure.Format(g.FloorEnd), slopeText(g.SlopePerMin, g.NoSlope))
	}
}

func slopeText(slope float64, none bool) string {
	if none {
		return "-"
	}
	return measure.Format(slope)
}
