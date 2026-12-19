package report

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// measuredSection writes what the load and wallet-service came to. It holds
// the requests, the process, the ledger, the pools and the events on their
// way out.
func measuredSection(b *strings.Builder, o *measure.Outcome) {
	b.WriteString("\n## Measured\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Requests | %d, %s per second, %s%% of the target rate |\n",
		o.Requests, measure.Format(o.RatePerSecond), measure.Format(o.RateShare*100))
	fmt.Fprintf(b, "| Errors | %d |\n", o.Errors)
	fmt.Fprintf(b, "| Hangs, no reply within %s | %d |\n", harness.HangAfter, o.Hangs)
	fmt.Fprintf(b, "| Requests k6 could not start | %d |\n", o.Dropped)
	fmt.Fprintf(b, "| Latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(o.LatencyMs.P50), measure.Format(o.LatencyMs.P95), measure.Format(o.LatencyMs.P99), measure.Format(o.LatencyMs.Worst))
	memoryRows(b, "wallet-service", "Heap in use of wallet-service", o.MemoryOutcome)
	fmt.Fprintf(b, "| Goroutines of wallet-service | slope %s per minute, peak %s |\n",
		measure.Format(o.GoroutinesSlopePerMin), measure.Format(o.GoroutinesPeak))
	fmt.Fprintf(b, "| Ledger invariant violations, highest in a sample | %s |\n", measure.Format(o.InvariantViolations))
	fmt.Fprintf(b, "| Age of the last successful ledger check, oldest in a sample | %s s |\n", measure.Format(o.ReconcileAgeWorstS))
	poolRows(b, o.PoolInUsePeakShare)
	poolWaitRows(b, o.PoolAcquireWaits, o.PoolAcquireWaitS)
	fmt.Fprintf(b, "| Watchdog stalls of wallet-service | %s |\n", measure.Format(o.ServiceWatchdogStalls))
	fmt.Fprintf(b, "| Oldest event waiting in the outbox, worst sample | %s s |\n", measure.Format(o.OutboxAgeWorstS))
	fmt.Fprintf(b, "| Events waiting in the outbox, highest in a sample | %s |\n", measure.Format(o.OutboxPendingPeak))
	fmt.Fprintf(b, "| Lag of the consumer of player.events, highest in a sample | %s |\n", measure.Format(o.ConsumerLagWorst))
	fmt.Fprintf(b, "| Lag of the copy of the line, highest in a sample | %s s |\n", measure.Format(o.ProjectionLagWorstS))
	fmt.Fprintf(b, "| Selections of the copy of the line of wallet-service, highest in a sample | %s |\n", measure.Format(o.LineSelectionsPeak))
	b.WriteString("\nA slope is the median of the slopes between all pairs of samples (Theil-Sen)\n")
	b.WriteString("over the last two thirds of the run; a peak is taken over the whole run. The\n")
	b.WriteString("slope of the goroutines is that of their floor, every sample lowered to the\n")
	b.WriteString("lowest of the last three; BFF's are less its requests in flight, those of\n")
	b.WriteString("realtime-service less two for every connection. The memory slope of a Go\n")
	b.WriteString("process is that of its memory less the reserve of its runtime, the free heap\n")
	b.WriteString("it keeps and the stacks of its goroutines, which step up once as the load\n")
	b.WriteString("arrives; its peak is that of the memory itself.\n")
}

// poolRows writes a row for every pool a sample saw, by name in order: the
// largest share of it in use, who owns it and whether a budget holds.
func poolRows(b *strings.Builder, peakShare map[string]float64) {
	for _, name := range slices.Sorted(maps.Keys(peakShare)) {
		owner := "wallet-service"
		switch name {
		case measure.BFFRedisPool:
			owner = "BFF"
		case measure.SettlementPool:
			owner = "itself"
		}
		judged := ""
		if verdict.JudgedByWait(name) {
			judged = ", no budget"
		}
		fmt.Fprintf(b, "| Pool %s of %s in use, highest in a sample%s | %s%% |\n", name, owner, judged, measure.Format(peakShare[name]*100))
	}
}

// poolWaitRows writes, for every pool of wallet-service, the acquires that
// waited for a connection over the run.
func poolWaitRows(b *strings.Builder, waits, waitS map[string]float64) {
	for _, name := range slices.Sorted(maps.Keys(waitS)) {
		fmt.Fprintf(b, "| Pool %s of wallet-service, acquires that waited for a connection over the run, time waited | %s, %s s |\n",
			name, measure.Format(waits[name]), measure.Format(waitS[name]))
	}
}

// memoryRows writes a process's memory rows: the memory a budget judges —
// the footprint on macOS, the RSS on Linux — and the heap of its runtime
// under the heading given. On macOS the RSS is shown as well, with no budget.
func memoryRows(b *strings.Builder, process, heap string, m measure.MemoryOutcome) {
	if measure.FootprintMeasured {
		fmt.Fprintf(b, "| Physical footprint of %s | %s, peak %s MiB |\n", process, memorySlopes(m), measure.Format(m.MemoryPeakMiB))
		fmt.Fprintf(b, "| RSS of %s, no budget on macOS | slope %s MiB/min, peak %s MiB |\n",
			process, measure.Format(m.RSSSlopeMiBPerMin), measure.Format(m.RSSPeakMiB))
	} else {
		fmt.Fprintf(b, "| RSS of %s | %s, peak %s MiB |\n", process, memorySlopes(m), measure.Format(m.MemoryPeakMiB))
	}
	fmt.Fprintf(b, "| %s | slope %s MiB/min, peak %s MiB |\n", heap, measure.Format(m.HeapSlopeMiBPerMin), measure.Format(m.HeapPeakMiB))
	if m.MissingFootprints > 0 {
		fmt.Fprintf(b, "| Samples of %s without a footprint | %d |\n", process, m.MissingFootprints)
	}
}

// memorySlopes tells the slopes of a process's memory as its row shows
// them: for a Go process the slope the budget judges, of its memory less the
// reserve of its runtime, with the slope of the memory itself beside it.
func memorySlopes(m measure.MemoryOutcome) string {
	if m.RawMemorySlopeMiBPerMin == nil {
		return fmt.Sprintf("slope %s MiB/min", measure.Format(m.MemorySlopeMiBPerMin))
	}
	return fmt.Sprintf("slope less the Go runtime's reserve %s MiB/min, raw slope %s MiB/min with no budget",
		measure.Format(m.MemorySlopeMiBPerMin), measure.Format(*m.RawMemorySlopeMiBPerMin))
}
