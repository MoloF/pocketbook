package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// report is the evidence of one run: what was asked, what was measured and
// how it was judged. It is written as JSON for programs and as Markdown for
// people.
type report struct {
	Profile   string    `json:"profile"`
	StartedAt time.Time `json:"started_at"`
	Duration  duration  `json:"duration"`
	// Rate is the target rate, in requests per second.
	Rate int `json:"rate"`
	// LedgerRate is the target rate of the operations of the ledger, in
	// operations per second; zero when the run has none.
	LedgerRate int  `json:"ledger_rate"`
	Host       host `json:"host"`
	Passed     bool `json:"passed"`
	// Failures are the reasons the run failed other than a budget: the
	// service crashed, a sample got no answer, the load did not end.
	Failures []string `json:"failures"`
	Checks   []check  `json:"checks"`
	// Outcome is nil when the load did not run to its end.
	Outcome *outcome `json:"outcome"`
	Samples []sample `json:"samples"`
}

// host is the machine of the run: latency budgets held on one machine say
// little about another.
type host struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
	CPUs int    `json:"cpus"`
}

func thisHost() host {
	return host{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU()}
}

func (s sample) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		AtSeconds           float64 `json:"at_seconds"`
		RSSMiB              float64 `json:"rss_mib"`
		Goroutines          float64 `json:"goroutines"`
		InvariantViolations float64 `json:"ledger_invariant_violations"`
		ReconcileAgeSeconds float64 `json:"reconcile_age_seconds"`
		PoolAcquired        float64 `json:"pool_acquired"`
		PoolMax             float64 `json:"pool_max"`
	}{
		AtSeconds:           rounded(s.At.Seconds()),
		RSSMiB:              rounded(s.RSSBytes / bytesInMiB),
		Goroutines:          s.Goroutines,
		InvariantViolations: s.Violations,
		ReconcileAgeSeconds: rounded(s.ReconcileAge.Seconds()),
		PoolAcquired:        s.PoolAcquired,
		PoolMax:             s.PoolMax,
	})
}

// write saves the report as base.json and base.md.
func (r report) write(base string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the report: %w", err)
	}
	if err := os.WriteFile(base+".json", append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	if err := os.WriteFile(base+".md", []byte(r.markdown()), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	return nil
}

func (r report) verdict() string {
	if r.Passed {
		return "PASS"
	}
	return "FAIL"
}

func (r report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Load report: %s, %s\n\n", r.Profile, r.verdict())
	fmt.Fprintf(&b, "- Started: %s\n", r.StartedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Load: GET /healthz at %d requests/s for %s\n", r.Rate, time.Duration(r.Duration))
	if r.LedgerRate > 0 {
		fmt.Fprintf(&b, "- Ledger load: %d operations/s on the database of the stand, %d players, %s\n",
			r.LedgerRate, ledgerPlayers, strings.Join(ledgerCurrencies, ", "))
	}
	fmt.Fprintf(&b, "- Host: %s/%s, %d CPUs\n", r.Host.OS, r.Host.Arch, r.Host.CPUs)

	if len(r.Failures) > 0 {
		b.WriteString("\n## Failures\n\n")
		for _, failure := range r.Failures {
			fmt.Fprintf(&b, "- %s\n", failure)
		}
	}

	if o := r.Outcome; o != nil {
		b.WriteString("\n## Measured\n\n")
		b.WriteString("| What | Value |\n| --- | --- |\n")
		fmt.Fprintf(&b, "| Requests | %d, %s per second, %s%% of the target rate |\n",
			o.Requests, number(o.RatePerSecond), number(o.RateShare*100))
		fmt.Fprintf(&b, "| Errors | %d |\n", o.Errors)
		fmt.Fprintf(&b, "| Hangs, no reply within %s | %d |\n", hangAfter, o.Hangs)
		fmt.Fprintf(&b, "| Requests k6 could not start | %d |\n", o.Dropped)
		fmt.Fprintf(&b, "| Latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
			number(o.LatencyMs.P50), number(o.LatencyMs.P95), number(o.LatencyMs.P99), number(o.LatencyMs.Worst))
		fmt.Fprintf(&b, "| RSS of wallet-service | slope %s MiB/min, peak %s MiB |\n",
			number(o.RSSSlopeMiBPerMin), number(o.RSSPeakMiB))
		fmt.Fprintf(&b, "| Goroutines of wallet-service | slope %s per minute, peak %s |\n",
			number(o.GoroutinesSlopePerMin), number(o.GoroutinesPeak))
		fmt.Fprintf(&b, "| Ledger invariant violations, highest in a sample | %s |\n", number(o.InvariantViolations))
		fmt.Fprintf(&b, "| Age of the last successful ledger check, oldest in a sample | %s s |\n", number(o.ReconcileAgeWorstS))
		fmt.Fprintf(&b, "| Pool of wallet-service in use, highest in a sample | %s%% |\n", number(o.PoolInUsePeakShare*100))
		b.WriteString("\nA slope is the median of the slopes between all pairs of samples (Theil-Sen)\n")
		b.WriteString("over the last two thirds of the run; a peak is taken over the whole run.\n")

		if l := o.Ledger; l != nil {
			b.WriteString("\n## Ledger operations\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Operations | %d, %s per second, %s%% of the target rate |\n",
				l.Operations, number(l.RatePerSecond), number(l.RateShare*100))
			for _, kind := range []string{opDeposit, opHold, opRelease, opLoss, opWin, opResettlement} {
				fmt.Fprintf(&b, "| Made: %s | %d |\n", kind, l.ByKind[kind])
			}
			fmt.Fprintf(&b, "| Holds refused for insufficient funds | %d |\n", l.Refused)
			fmt.Fprintf(&b, "| Errors | %d |\n", l.Errors)
			if l.FirstError != "" {
				fmt.Fprintf(&b, "| First error | %s |\n", l.FirstError)
			}
			fmt.Fprintf(&b, "| Operations the harness could not start | %d |\n", l.Dropped)
			fmt.Fprintf(&b, "| Latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(l.LatencyMs.P50), number(l.LatencyMs.P95), number(l.LatencyMs.P99), number(l.LatencyMs.Worst))
			b.WriteString("\nAn operation is one transaction: its latency runs from the begin to the end\n")
			b.WriteString("of the commit. A refused hold is an answer of the ledger, not an error.\n")
		}
	}

	if len(r.Checks) > 0 {
		b.WriteString("\n## Budgets\n\n")
		b.WriteString("| Check | Measured | Budget | Result |\n| --- | --- | --- | --- |\n")
		for _, c := range r.Checks {
			fmt.Fprintf(&b, "| %s, %s | %s | %s | %s |\n", c.Name, c.Unit, number(c.Value), c.bound(), c.result())
		}
	}

	b.WriteString("\n## Service over time\n\n")
	b.WriteString("| Time, s | RSS, MiB | Goroutines | Violations | Last ledger check, s ago | Pool in use |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
	for _, s := range r.Samples {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s of %s |\n",
			number(math.Round(s.At.Seconds())), number(s.RSSBytes/bytesInMiB), number(s.Goroutines),
			number(s.Violations), number(s.ReconcileAge.Seconds()), number(s.PoolAcquired), number(s.PoolMax))
	}
	return b.String()
}

// print shows the verdict on the terminal.
func (r report) print(logger *log.Logger) {
	for _, c := range r.Checks {
		logger.Printf("%-20s %10s %-12s budget %-8s %s", c.Name, number(c.Value), c.Unit, c.bound(), c.result())
	}
	for _, failure := range r.Failures {
		logger.Printf("failure: %s", failure)
	}
	logger.Print(r.verdict())
}

func (c check) bound() string {
	if c.AtLeast {
		return ">= " + number(c.Budget)
	}
	return "<= " + number(c.Budget)
}

func (c check) result() string {
	if c.Pass {
		return "ok"
	}
	return "EXCEEDED"
}

// number prints a value with at most three decimals.
func number(value float64) string {
	return strconv.FormatFloat(rounded(value), 'f', -1, 64)
}

func rounded(value float64) float64 {
	r := math.Round(value*1000) / 1000
	if r == 0 {
		// Not "-0" for a small negative value.
		return 0
	}
	return r
}
