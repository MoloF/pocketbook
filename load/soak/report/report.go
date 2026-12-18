// Package report is the evidence of one soak run. It renders what the run
// measured and how it was judged as the Markdown a person reads and the JSON
// a program reads, and writes both; it measures nothing and judges nothing.
//
// Step 5 of a soak run (PRA-STAB-SOAK, PRA-ENG-SOAK-BUDGETS).
package report

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// Report is the evidence of one run: what was asked, what was measured and
// how it was judged. It is written as JSON for programs and as Markdown for
// people.
type Report struct {
	Profile   string           `json:"profile"`
	StartedAt time.Time        `json:"started_at"`
	Duration  profile.Duration `json:"duration"`
	// Rate is the target rate, in requests per second.
	Rate int `json:"rate"`
	// BetRate is the target rate of the bets, in PlaceBet calls per second;
	// zero when the run places none.
	BetRate int `json:"bet_rate"`
	// FeedRate is the target rate of the feed, in updates of odds per
	// second; zero when the run has no feed.
	FeedRate int `json:"feed_rate"`
	// SiteWarmup is how long k6 asked the site's pages before the load, left
	// out when it asked none; SiteAgeAtLoadStart is how long the site had
	// run when the load started, left out when the site did not run.
	SiteWarmup         profile.Duration `json:"site_warmup,omitempty"`
	SiteAgeAtLoadStart profile.Duration `json:"site_age_at_load_start,omitempty"`
	Host               Host             `json:"host"`
	Passed             bool             `json:"passed"`
	// Failures are the reasons the run failed other than a budget: the
	// service crashed, a sample got no answer, the load did not end, an
	// answer of the scenario never came.
	Failures []string `json:"failures"`
	// Notes tell what a profile does not judge, for information: the
	// probes of realtime-service in a run of the end-to-end tests.
	Notes  []string        `json:"notes,omitempty"`
	Checks []verdict.Check `json:"checks"`
	// Outcome is nil when the load did not run to its end.
	Outcome *measure.Outcome `json:"outcome"`
	Samples []measure.Sample `json:"samples"`
	// ChainSamples are the line-service, feed-simulator and stand Redis
	// samples; none when the run has no feed.
	ChainSamples []measure.ChainSample `json:"chain_samples,omitempty"`
	// PgBouncerSamples are the samples of the pools of PgBouncer; none when
	// the run does not judge the waits there.
	PgBouncerSamples []measure.PgBouncerSample `json:"pgbouncer_samples,omitempty"`
}

// Write saves the report as base.json and base.md.
func (r Report) Write(base string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the report: %w", err)
	}
	if err := os.WriteFile(base+".json", append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	if err := os.WriteFile(base+".md", []byte(r.Markdown()), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	return nil
}

// Print shows the verdict on the terminal.
func (r Report) Print(logger *log.Logger) {
	for _, c := range r.Checks {
		logger.Printf("%-24s %10s %-12s budget %-8s %s", c.Name, measure.Format(c.Value), c.Unit, bound(c), result(c))
	}
	for _, failure := range r.Failures {
		logger.Printf("failure: %s", failure)
	}
	logger.Print(r.verdict())
}

// chain is what the chain of the feed measured, nil when the run had none or
// there was nothing to measure.
func (r Report) chain() *measure.ChainOutcome {
	if r.Outcome == nil {
		return nil
	}
	return r.Outcome.Chain
}

func (r Report) verdict() string {
	if r.Passed {
		return "PASS"
	}
	return "FAIL"
}
