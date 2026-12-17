package report

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// settlementSection writes what the settlement of the bets came to: the
// results it read, the bets it settled and the money it moved.
func settlementSection(b *strings.Builder, st *measure.SettlementOutcome) {
	if st == nil {
		return
	}
	b.WriteString("\n## Settlement\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Versions of results read from feed.results | %d, %d of them corrections |\n", st.Results, st.Corrections)
	fmt.Fprintf(b, "| Bets settled by the latest version of their result | %d, %d of them settled again by a later version |\n", st.Settled, st.Resettled)
	fmt.Fprintf(b, "| Bets voided before and after their settlement | %d, %d |\n", st.VoidedBefore, st.VoidedAfter)
	fmt.Fprintf(b, "| Bets settled by hand before and after their result | %d, %d |\n", st.ManualBefore, st.ManualAfter)
	fmt.Fprintf(b, "| Bets neither at their latest version nor voided at the end | %d |\n", st.UnsettledEnd)
	fmt.Fprintf(b, "| Bets whose money or payout is not the target | %d |\n", st.MoneyMismatches)
	fmt.Fprintf(b, "| Versions applied after a newer one | %d |\n", st.StaleApplied)
	if st.FirstProblem != "" {
		fmt.Fprintf(b, "| First problem of the settlement | %s |\n", st.FirstProblem)
	}
	fmt.Fprintf(b, "| Result to BetSettlementApplied p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(st.LatencyMs.P50), measure.Format(st.LatencyMs.P95), measure.Format(st.LatencyMs.P99), measure.Format(st.LatencyMs.Worst))
	memoryRows(b, "settlement-service", "Heap in use of settlement-service", st.MemoryOutcome)
	fmt.Fprintf(b, "| Goroutines of settlement-service | slope %s per minute, peak %s |\n",
		measure.Format(st.GoroutinesSlopePerMin), measure.Format(st.GoroutinesPeak))
	fmt.Fprintf(b, "| Oldest event waiting in its outbox, worst sample | %s s |\n", measure.Format(st.OutboxAgeWorstS))
	fmt.Fprintf(b, "| Watchdog stalls of settlement-service | %s |\n", measure.Format(st.WatchdogStalls))
	for _, group := range slices.Sorted(maps.Keys(st.ConsumerLagWorst)) {
		fmt.Fprintf(b, "| Lag of the group %s, highest in a sample | %s |\n", group, measure.Format(st.ConsumerLagWorst[group]))
	}
	settlementScenario(b)
}

// settlementScenario tells what the run settled and what its end demands.
func settlementScenario(b *strings.Builder) {
	b.WriteString("\nsettlement-service settles the bets of the run by the results of its feed,\n")
	b.WriteString("and a share of the results is corrected by a version 2, which settles their\n")
	b.WriteString("bets again. One bet in a hundred is voided by a member of staff through BFF\n")
	b.WriteString("as soon as it is accepted, and one more once its settlement is applied; two\n")
	b.WriteString("more are settled by hand the same way, whose later results are skipped. The\n")
	b.WriteString("latency runs from the timestamp of a version of a result in feed.results to\n")
	b.WriteString("that of the BetSettlementApplied of a bet by it. At the end, once the feed\n")
	b.WriteString("has stopped and the markets are closed, every bet of the run has 30 s to be\n")
	b.WriteString("settled by the latest version of its result or voided, and its money in the\n")
	b.WriteString("ledger, on the cash and the debt of its player, must be the target of that\n")
	b.WriteString("version: its payout, or its stake for a void; a bet settled by hand keeps the\n")
	b.WriteString("outcome of the hand and its payout.\n")
}
