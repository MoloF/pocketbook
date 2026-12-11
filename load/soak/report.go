package main

import (
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"runtime"
	"slices"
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
	// BetRate is the target rate of the bets, in PlaceBet calls per second;
	// zero when the run places none.
	BetRate int  `json:"bet_rate"`
	Host    host `json:"host"`
	Passed  bool `json:"passed"`
	// Failures are the reasons the run failed other than a budget: the
	// service crashed, a sample got no answer, the load did not end, an
	// answer of the scenario never came.
	Failures []string `json:"failures"`
	Checks   []check  `json:"checks"`
	// Outcome is nil when the load did not run to its end.
	Outcome *outcome `json:"outcome"`
	Samples []sample `json:"samples"`
	// PgBouncerSamples are the samples of the pools of PgBouncer; none when
	// the run does not judge the waits there.
	PgBouncerSamples []pgbouncerSample `json:"pgbouncer_samples,omitempty"`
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
		AtSeconds            float64            `json:"at_seconds"`
		RSSMiB               float64            `json:"rss_mib"`
		Goroutines           float64            `json:"goroutines"`
		InvariantViolations  float64            `json:"ledger_invariant_violations"`
		ReconcileAgeSeconds  float64            `json:"reconcile_age_seconds"`
		Pools                map[string]poolUse `json:"pools"`
		WatchdogStalls       float64            `json:"watchdog_stalls"`
		OutboxPending        float64            `json:"outbox_pending_rows"`
		OutboxAgeSeconds     float64            `json:"outbox_oldest_age_seconds"`
		ConsumerLag          float64            `json:"consumer_lag"`
		ProjectionLagSeconds float64            `json:"projection_lag_seconds"`
	}{
		AtSeconds:            rounded(s.At.Seconds()),
		RSSMiB:               rounded(s.RSSBytes / bytesInMiB),
		Goroutines:           s.Goroutines,
		InvariantViolations:  s.Violations,
		ReconcileAgeSeconds:  rounded(s.ReconcileAge.Seconds()),
		Pools:                s.Pools,
		WatchdogStalls:       s.WatchdogStalls,
		OutboxPending:        s.OutboxPending,
		OutboxAgeSeconds:     rounded(s.OutboxAge.Seconds()),
		ConsumerLag:          s.ConsumerLag,
		ProjectionLagSeconds: rounded(s.ProjectionLag.Seconds()),
	})
}

func (s pgbouncerSample) MarshalJSON() ([]byte, error) {
	type pool struct {
		poolKey
		Waiting       int64   `json:"cl_waiting"`
		MaxWaitMillis float64 `json:"maxwait_ms"`
		// The totals of the alias since PgBouncer started.
		WaitedMillis float64 `json:"total_wait_ms"`
		Transactions int64   `json:"total_xact_count"`
	}
	pools := make([]pool, len(s.Pools))
	for i, p := range s.Pools {
		pools[i] = pool{
			poolKey: p.poolKey, Waiting: p.Waiting,
			MaxWaitMillis: rounded(float64(p.MaxWait) / float64(time.Millisecond)),
			WaitedMillis:  rounded(float64(p.Waited) / float64(time.Millisecond)),
			Transactions:  p.Transactions,
		}
	}
	return json.Marshal(struct {
		AtSeconds float64 `json:"at_seconds"`
		Pools     []pool  `json:"pools"`
	}{AtSeconds: rounded(s.At.Seconds()), Pools: pools})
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
	if r.BetRate > 0 {
		fmt.Fprintf(&b, "- Bets: %d PlaceBet/s over gRPC, %d selections, %d players in %s; the harness publishes the line and the players\n",
			r.BetRate, selectionCount, playerCount, strings.Join(scenarioCurrencies, ", "))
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
		for _, name := range slices.Sorted(maps.Keys(o.PoolInUsePeakShare)) {
			fmt.Fprintf(&b, "| Pool %s of wallet-service in use, highest in a sample | %s%% |\n", name, number(o.PoolInUsePeakShare[name]*100))
		}
		fmt.Fprintf(&b, "| Watchdog stalls of wallet-service | %s |\n", number(o.ServiceWatchdogStalls))
		fmt.Fprintf(&b, "| Oldest event waiting in the outbox, worst sample | %s s |\n", number(o.OutboxAgeWorstS))
		fmt.Fprintf(&b, "| Events waiting in the outbox, highest in a sample | %s |\n", number(o.OutboxPendingPeak))
		fmt.Fprintf(&b, "| Lag of the consumer of player.events, highest in a sample | %s |\n", number(o.ConsumerLagWorst))
		fmt.Fprintf(&b, "| Lag of the copy of the line, highest in a sample | %s s |\n", number(o.ProjectionLagWorstS))
		b.WriteString("\nA slope is the median of the slopes between all pairs of samples (Theil-Sen)\n")
		b.WriteString("over the last two thirds of the run; a peak is taken over the whole run.\n")

		if bets := o.Bets; bets != nil {
			b.WriteString("\n## Bets\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Bets | %d, %s per second, %s%% of the target rate |\n",
				bets.Bets, number(bets.RatePerSecond), number(bets.RateShare*100))
			for _, answer := range slices.Sorted(maps.Keys(bets.Answers)) {
				fmt.Fprintf(&b, "| Answered %s | %d |\n", answer, bets.Answers[answer])
			}
			fmt.Fprintf(&b, "| Keys sent again | %d |\n", bets.Repeats)
			fmt.Fprintf(&b, "| Calls answered ABORTED while another call of their key ran | %d |\n", bets.Aborted)
			fmt.Fprintf(&b, "| Bets the harness could not start | %d |\n", bets.Dropped)
			fmt.Fprintf(&b, "| Reads, deposits | %d, %d |\n", bets.Reads, bets.Deposits)
			fmt.Fprintf(&b, "| States published: line, players | %d, %d |\n", bets.LineStates, bets.PlayerStates)
			fmt.Fprintf(&b, "| Errors | %d |\n", bets.Errors)
			if bets.FirstError != "" {
				fmt.Fprintf(&b, "| First error | %s |\n", bets.FirstError)
			}
			fmt.Fprintf(&b, "| Idempotency violations | %d |\n", bets.IdempotencyViolations)
			if bets.FirstViolation != "" {
				fmt.Fprintf(&b, "| First violation | %s |\n", bets.FirstViolation)
			}
			fmt.Fprintf(&b, "| PlaceBet latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(bets.LatencyMs.P50), number(bets.LatencyMs.P95), number(bets.LatencyMs.P99), number(bets.LatencyMs.Worst))
			fmt.Fprintf(&b, "| Events lost, %s after the load | %d |\n", eventsDrain, bets.EventsLost)
			fmt.Fprintf(&b, "| Duplicate effects | %d |\n", bets.EventsDuplicateEffects)
			if bets.FirstEventProblem != "" {
				fmt.Fprintf(&b, "| First problem of the events | %s |\n", bets.FirstEventProblem)
			}
			fmt.Fprintf(&b, "| BetAccepted latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(bets.EventLatencyMs.P50), number(bets.EventLatencyMs.P95), number(bets.EventLatencyMs.P99), number(bets.EventLatencyMs.Worst))
			b.WriteString("\nA bet is a PlaceBet with a new key; a refusal by a rule is an answer, not an\n")
			b.WriteString("error. Some keys are sent again, after the answer or at the same time, and\n")
			b.WriteString("must get the same answer, or ABORTED while the first request runs. The latency\n")
			b.WriteString("of an event runs from the answer to PlaceBet to the moment the harness reads\n")
			b.WriteString("BetAccepted from bet.events. At the end the harness reads the bets of the run\n")
			b.WriteString("from the database: one row, one hold and one key for every accepted bet,\n")
			b.WriteString("and no other. LINE_STALE is not expected: a stand that works never falls\n")
			b.WriteString("five seconds behind its line.\n")
		}

		if len(o.PgBouncer) > 0 {
			b.WriteString("\n## PgBouncer\n\n")
			b.WriteString("| Pool: alias/user | Longest wait for a server connection, worst sample, ms | Clients waiting, highest in a sample | Transactions | Waited in all, ms | Waited per transaction, ms |\n")
			b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
			for _, pool := range o.PgBouncer {
				fmt.Fprintf(&b, "| %s | %s | %d | %d | %s | %s |\n", pool.String(), number(pool.WaitWorstMs), pool.WaitingPeak,
					pool.Transactions, number(pool.WaitTotalMs), number(pool.WaitPerTransactionMs))
			}
			b.WriteString("\nEvery sample reads SHOW POOLS from the console of PgBouncer: maxwait is how\n")
			b.WriteString("long the oldest client still waiting for a server connection has waited.\n")
			b.WriteString("A wait that ended between two samples is not in it, so the last three columns\n")
			b.WriteString("add up the waits of SHOW STATS between the samples, from the first to the\n")
			b.WriteString("last. Two budgets judge every pool: the worst sample, and the wait per\n")
			b.WriteString("transaction. A total that goes back fails the run: PgBouncer restarted.\n")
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
	b.WriteString("| Time, s | RSS, MiB | Goroutines | Violations | Last ledger check, s ago | Pools in use | Outbox pending | Oldest pending, s | Consumer lag | Line lag, s |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, s := range r.Samples {
		var pools []string
		for _, name := range slices.Sorted(maps.Keys(s.Pools)) {
			pools = append(pools, fmt.Sprintf("%s %s of %s", name, number(s.Pools[name].Acquired), number(s.Pools[name].Max)))
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			number(math.Round(s.At.Seconds())), number(s.RSSBytes/bytesInMiB), number(s.Goroutines),
			number(s.Violations), number(s.ReconcileAge.Seconds()), strings.Join(pools, ", "),
			number(s.OutboxPending), number(s.OutboxAge.Seconds()), number(s.ConsumerLag), number(s.ProjectionLag.Seconds()))
	}
	return b.String()
}

// print shows the verdict on the terminal.
func (r report) print(logger *log.Logger) {
	for _, c := range r.Checks {
		logger.Printf("%-24s %10s %-12s budget %-8s %s", c.Name, number(c.Value), c.Unit, c.bound(), c.result())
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
