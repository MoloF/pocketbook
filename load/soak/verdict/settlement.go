package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// settlement adds the checks for settlement-service and for the settlement
// of the bets it applied.
func (l *checklist) settlement(b profile.Budgets, st *measure.SettlementOutcome) {
	if st == nil {
		return
	}
	l.memory("settlement ", st.MemoryOutcome, b.SettlementMemorySlopeMiBPerMin, b.SettlementMemoryPeakMiB, b.SettlementHeapSlopeMiBPerMin)
	l.atMost("settlement goroutines slope", "per min", st.GoroutinesSlopePerMin, b.SettlementGoroutinesSlopePerMin)
	l.atMost("settlement goroutines peak", "goroutines", st.GoroutinesPeak, b.SettlementGoroutinesPeak)
	l.atMost("settlement p50", "ms", st.LatencyMs.P50, b.SettlementLatencyP50Ms)
	l.atMost("settlement p99", "ms", st.LatencyMs.P99, b.SettlementLatencyP99Ms)
	l.atMost("settlement unsettled at the end", "bets", float64(st.UnsettledEnd), b.SettlementUnsettledEnd)
	l.atMost("settlement money mismatches", "bets", float64(st.MoneyMismatches), b.SettlementMoneyMismatches)
	l.atMost("settlement stale applied", "events", float64(st.StaleApplied), b.SettlementStaleApplied)
	l.atMost("settlement outbox age worst", "s", st.OutboxAgeWorstS, b.SettlementOutboxAgeWorstS)
	l.each("settlement consumer lag worst ", "messages", st.ConsumerLagWorst, b.SettlementConsumerLagWorst)
}
