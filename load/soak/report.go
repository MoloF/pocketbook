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
	LedgerRate int `json:"ledger_rate"`
	// PipelineRate is the target rate of the events of the pipeline, in
	// events per second; zero when the run has none.
	PipelineRate int  `json:"pipeline_rate"`
	Host         host `json:"host"`
	Passed       bool `json:"passed"`
	// Failures are the reasons the run failed other than a budget: the
	// service crashed, a sample got no answer, the load did not end.
	Failures []string `json:"failures"`
	Checks   []check  `json:"checks"`
	// Outcome is nil when the load did not run to its end.
	Outcome *outcome `json:"outcome"`
	Samples []sample `json:"samples"`
	// PipelineSamples are the samples of the pipeline and of the harness
	// that runs it; none when the run has no pipeline.
	PipelineSamples []pipelineSample `json:"pipeline_samples,omitempty"`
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
		AtSeconds           float64 `json:"at_seconds"`
		RSSMiB              float64 `json:"rss_mib"`
		Goroutines          float64 `json:"goroutines"`
		InvariantViolations float64 `json:"ledger_invariant_violations"`
		ReconcileAgeSeconds float64 `json:"reconcile_age_seconds"`
		PoolAcquired        float64 `json:"pool_acquired"`
		PoolMax             float64 `json:"pool_max"`
		WatchdogStalls      float64 `json:"watchdog_stalls"`
	}{
		AtSeconds:           rounded(s.At.Seconds()),
		RSSMiB:              rounded(s.RSSBytes / bytesInMiB),
		Goroutines:          s.Goroutines,
		InvariantViolations: s.Violations,
		ReconcileAgeSeconds: rounded(s.ReconcileAge.Seconds()),
		PoolAcquired:        s.PoolAcquired,
		PoolMax:             s.PoolMax,
		WatchdogStalls:      s.WatchdogStalls,
	})
}

func (s pipelineSample) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		AtSeconds         float64 `json:"at_seconds"`
		HarnessRSSMiB     float64 `json:"harness_rss_mib"`
		HarnessGoroutines float64 `json:"harness_goroutines"`
		OutboxPending     float64 `json:"outbox_pending_rows"`
		OutboxAgeSeconds  float64 `json:"outbox_oldest_age_seconds"`
		ConsumerLag       float64 `json:"consumer_lag"`
		WatchdogStalls    float64 `json:"watchdog_stalls"`
	}{
		AtSeconds:         rounded(s.At.Seconds()),
		HarnessRSSMiB:     rounded(s.RSSBytes / bytesInMiB),
		HarnessGoroutines: s.Goroutines,
		OutboxPending:     s.OutboxPending,
		OutboxAgeSeconds:  rounded(s.OutboxAge.Seconds()),
		ConsumerLag:       s.ConsumerLag,
		WatchdogStalls:    s.WatchdogStalls,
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
	if r.LedgerRate > 0 {
		fmt.Fprintf(&b, "- Ledger load: %d operations/s on the database of the stand, %d players, %s\n",
			r.LedgerRate, ledgerPlayers, strings.Join(ledgerCurrencies, ", "))
	}
	if r.PipelineRate > 0 {
		fmt.Fprintf(&b, "- Pipeline load: %d events/s over %d keys: outbox, relay, Kafka topic %s, consumer with an inbox\n",
			r.PipelineRate, pipelineKeys, pipelineTopic)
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
		fmt.Fprintf(&b, "| Watchdog stalls of wallet-service | %s |\n", number(o.ServiceWatchdogStalls))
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

		if l := o.Pipeline; l != nil {
			b.WriteString("\n## Pipeline\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Events written | %d, %s per second, %s%% of the target rate |\n",
				l.Events, number(l.RatePerSecond), number(l.RateShare*100))
			fmt.Fprintf(&b, "| Events the harness could not start | %d |\n", l.Dropped)
			fmt.Fprintf(&b, "| Events whose write failed | %d |\n", l.WriteErrors)
			if l.FirstWriteError != "" {
				fmt.Fprintf(&b, "| First failed write | %s |\n", l.FirstWriteError)
			}
			fmt.Fprintf(&b, "| Events lost: no effect %s after the last write | %d |\n", pipelineDrain, l.Lost)
			fmt.Fprintf(&b, "| Duplicate effects | %d |\n", l.Duplicates)
			fmt.Fprintf(&b, "| Events processed out of the order of their key | %d |\n", l.OrderViolations)
			fmt.Fprintf(&b, "| Batches the relay was told to send again | %d |\n", l.Repeated)
			fmt.Fprintf(&b, "| Deliveries the inbox dropped as repeated | %d |\n", l.Redelivered)
			fmt.Fprintf(&b, "| Effects taken on the word of the inbox | %d |\n", l.OnTrust)
			fmt.Fprintf(&b, "| Deliveries of events of an earlier run | %d |\n", l.Foreign)
			fmt.Fprintf(&b, "| Latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(l.LatencyMs.P50), number(l.LatencyMs.P95), number(l.LatencyMs.P99), number(l.LatencyMs.Worst))
			fmt.Fprintf(&b, "| Oldest event waiting in the outbox, worst sample | %s s |\n", number(l.OutboxAgeWorstS))
			fmt.Fprintf(&b, "| Events waiting in the outbox, highest in a sample | %s |\n", number(l.OutboxPendingPeak))
			fmt.Fprintf(&b, "| Consumer lag, highest in a sample | %s |\n", number(l.ConsumerLagWorst))
			fmt.Fprintf(&b, "| Watchdog stalls of the harness | %s |\n", number(l.WatchdogStalls))
			fmt.Fprintf(&b, "| RSS of the harness | slope %s MiB/min, peak %s MiB |\n",
				number(l.HarnessRSSSlopeMiBPerMin), number(l.HarnessRSSPeakMiB))
			fmt.Fprintf(&b, "| Goroutines of the harness | slope %s per minute, peak %s |\n",
				number(l.HarnessGoroutinesSlopePerMin), number(l.HarnessGoroutinesPeak))
			b.WriteString("\nThe latency of an event runs from the commit that wrote it into the outbox\n")
			b.WriteString("to the commit of the handler that processed it. The relay and the consumer\n")
			b.WriteString("run in the process of the harness, with the defaults of their packages.\n")
			b.WriteString("A few times a run the harness tells the relay that a batch Kafka has taken\n")
			b.WriteString("failed: the relay sends it again, and the inbox has to drop the copies.\n")
			b.WriteString("An effect taken on the word of the inbox is an event the inbox called\n")
			b.WriteString("processed before the harness saw its handler finish: an attempt that\n")
			b.WriteString("committed and lost the answer of the database, or an inbox that turned a new\n")
			b.WriteString("event away. It counts as processed; a run that goes well has none.\n")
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
			b.WriteString("add up the waits of SHOW STATS from the first sample to the last. The budget\n")
			b.WriteString("judges the worst sample; the totals are shown, not judged.\n")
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

	if len(r.PipelineSamples) > 0 {
		b.WriteString("\n## Pipeline over time\n\n")
		b.WriteString("| Time, s | Outbox pending | Oldest pending, s | Consumer lag | Watchdog stalls | Harness RSS, MiB | Harness goroutines |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")
		for _, s := range r.PipelineSamples {
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s |\n",
				number(math.Round(s.At.Seconds())), number(s.OutboxPending), number(s.OutboxAge.Seconds()),
				number(s.ConsumerLag), number(s.WatchdogStalls), number(s.RSSBytes/bytesInMiB), number(s.Goroutines))
		}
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
