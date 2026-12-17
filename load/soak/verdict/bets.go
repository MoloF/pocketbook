package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// bets adds the checks of the bets: their calls, their keys and the events
// they caused. A profile budgets them only when it places them, and then
// there is an outcome to set the budgets against.
func (l *checklist) bets(b profile.Budgets, bets *measure.BetsOutcome) {
	if bets == nil {
		return
	}
	l.atMost("bet p50", "ms", bets.LatencyMs.P50, b.BetLatencyP50Ms)
	l.atMost("bet p95", "ms", bets.LatencyMs.P95, b.BetLatencyP95Ms)
	l.atMost("bet p99", "ms", bets.LatencyMs.P99, b.BetLatencyP99Ms)
	l.atMost("bet worst", "ms", bets.LatencyMs.Worst, b.BetLatencyWorstMs)
	l.atMost("bet errors", "calls", float64(bets.Errors), b.BetErrors)
	l.shareAtLeast("bet rate", bets.RateShare, b.BetRateShare)
	l.atMost("idempotency violations", "keys", float64(bets.IdempotencyViolations), b.IdempotencyViolations)
	l.atMost("events lost", "events", float64(bets.EventsLost), b.EventsLost)
	l.atMost("duplicate effects", "events", float64(bets.EventsDuplicateEffects), b.EventsDuplicateEffects)
	l.atMost("event p50", "ms", bets.EventLatencyMs.P50, b.EventLatencyP50Ms)
	l.atMost("event p99", "ms", bets.EventLatencyMs.P99, b.EventLatencyP99Ms)
	l.atMost("rate limited unexpected", "requests", float64(bets.RateLimitedUnexpected), b.RateLimitedUnexpected)
}

// bff adds the checks of BFF, which takes every request of a run with bets.
func (l *checklist) bff(b profile.Budgets, bff *measure.BFFOutcome) {
	if bff == nil {
		return
	}
	l.memory("BFF ", bff.MemoryOutcome, b.BFFMemorySlopeMiBPerMin, b.BFFMemoryPeakMiB, b.BFFHeapSlopeMiBPerMin)
	l.atMost("BFF goroutines slope", "per min", bff.GoroutinesSlopePerMin, b.BFFGoroutinesSlopePerMin)
	l.atMost("BFF goroutines peak", "goroutines", bff.GoroutinesPeak, b.BFFGoroutinesPeak)
	l.atMost("BFF rate limit failures", "requests", bff.RateLimitFailures, b.BFFRateLimitFailures)
	l.atMost("BFF Redis pool timeouts", "requests", bff.RedisPoolTimeouts, b.BFFRedisPoolTimeouts)
	l.atMost("BFF Redis pool wait", "s", bff.RedisPoolWaitS, b.BFFRedisPoolWaitS)
}
