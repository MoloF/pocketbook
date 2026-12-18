package report

import (
	"fmt"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// Markdown is the report a person reads: what the run was asked to do, what
// it measured section by section, how it was judged and the samples behind
// it.
func (r Report) Markdown() string {
	var b strings.Builder
	r.head(&b)
	bullets(&b, "## Failures", r.Failures)
	bullets(&b, "## Notes, not judged", r.Notes)
	if o := r.Outcome; o != nil {
		measuredSection(&b, o)
		betsSection(&b, o.Bets)
		siteSection(&b, o.Site)
		bffSection(&b, o.BFF, o.Bets)
		realtimeSection(&b, o.Realtime)
		settlementSection(&b, o.Settlement)
		playersSection(&b, o)
		keycloakSection(&b, o.Keycloak, o.BFF)
		canarySection(&b, o.Canary)
		chainSection(&b, o.Chain)
		pgBouncerSection(&b, o.PgBouncer)
	}
	budgetsSection(&b, r.Checks)
	serviceOverTime(&b, r.Samples)
	chainOverTime(&b, r.ChainSamples)
	siteOverTime(&b, r.ChainSamples)
	return b.String()
}

// head writes the title and what the run was asked to do.
func (r Report) head(b *strings.Builder) {
	fmt.Fprintf(b, "# Load report: %s, %s\n\n", r.Profile, r.verdict())
	fmt.Fprintf(b, "- Started: %s\n", r.StartedAt.Format(time.RFC3339))
	// With bets every request goes through BFF.
	if r.BetRate > 0 {
		fmt.Fprintf(b, "- Load: GET /catalog/events of BFF at %d requests/s for %s\n", r.Rate, time.Duration(r.Duration))
		fmt.Fprintf(b, "- Bets: %d POST /bets/s through BFF against the line of line-service, "+
			"%d players of Keycloak in %s, registered in player-service through BFF\n",
			r.BetRate, profile.PlayerCount, strings.Join(profile.ScenarioCurrencies, ", "))
	} else {
		fmt.Fprintf(b, "- Load: GET /healthz at %d requests/s for %s\n", r.Rate, time.Duration(r.Duration))
	}
	if chain := r.chain(); chain != nil {
		fmt.Fprintf(b, "- Chain: feed-simulator at %d updates of odds/s with the seed %d, line-service, wallet-service\n", r.FeedRate, chain.Seed)
	}
	if r.Outcome != nil && r.Outcome.Realtime != nil {
		fmt.Fprintf(b, "- Realtime: realtime-service with a WebSocket for each of the %d players, and its probes\n", profile.PlayerCount)
	}
	if r.Outcome != nil && r.Outcome.Settlement != nil {
		b.WriteString("- Settlement: settlement-service settles the bets by the results of the feed; some results are corrected, some bets voided\n")
	}
	if age := time.Duration(r.SiteAgeAtLoadStart); age > 0 {
		warmup := "no warm-up"
		if r.SiteWarmup > 0 {
			warmup = "warmed up by k6 on its pages for " + time.Duration(r.SiteWarmup).String()
		}
		fmt.Fprintf(b, "- Site: %s old when the load started, %s\n", age, warmup)
	}
	fmt.Fprintf(b, "- Host: %s/%s, %d CPUs, %s\n", r.Host.OS, r.Host.Arch, r.Host.CPUs, r.Host.CPUModel)
}

// bullets writes a heading and one line per entry, and nothing at all when
// there is nothing to tell.
func bullets(b *strings.Builder, heading string, lines []string) {
	if len(lines) == 0 {
		return
	}
	fmt.Fprintf(b, "\n%s\n\n", heading)
	for _, line := range lines {
		fmt.Fprintf(b, "- %s\n", line)
	}
}

// budgetsSection writes every check of the run: the budget, the value
// measured for it and the verdict.
func budgetsSection(b *strings.Builder, checks []verdict.Check) {
	if len(checks) == 0 {
		return
	}
	b.WriteString("\n## Budgets\n\n")
	tableHead(b, "Check", "Measured", "Budget", "Result")
	for _, c := range checks {
		fmt.Fprintf(b, "| %s, %s | %s | %s | %s |\n", c.Name, c.Unit, measure.Format(c.Value), bound(c), result(c))
	}
}

// bound is the budget with the way it works: a value that must not exceed
// it, or one that must reach it.
func bound(c verdict.Check) string {
	if c.AtLeast {
		return ">= " + measure.Format(c.Budget)
	}
	return "<= " + measure.Format(c.Budget)
}

// result is the verdict of one check.
func result(c verdict.Check) string {
	if c.Pass {
		return "ok"
	}
	return "EXCEEDED"
}

// tableHead writes a table's header row and the line under it.
func tableHead(b *strings.Builder, columns ...string) {
	dashes := make([]string, len(columns))
	for i := range dashes {
		dashes[i] = "---"
	}
	fmt.Fprintf(b, "| %s |\n| %s |\n", strings.Join(columns, " | "), strings.Join(dashes, " | "))
}
