package verdict

import (
	"maps"
	"slices"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// poolsJudgedByWait are the pools pool_in_use_share skips: a full pool in a
// sample is not starvation. The background's four loops may hold all four
// connections at once, and BFF's Redis pool holds its connections longer on
// a slow CPU. Starvation is a wait, and each of them has a wait budget.
var poolsJudgedByWait = []string{measure.WorkerPool, measure.BFFRedisPool}

// JudgedByWait tells whether pool_in_use_share skips the pool, which a wait
// budget judges instead.
func JudgedByWait(pool string) bool {
	return slices.Contains(poolsJudgedByWait, pool)
}

// service adds the checks of the load and of wallet-service, which takes it.
// They cover the requests, the process, the ledger, the pools and the events
// on their way out.
func (l *checklist) service(b profile.Budgets, o measure.Outcome) {
	l.atMost("latency p50", "ms", o.LatencyMs.P50, b.LatencyP50Ms)
	l.atMost("latency p95", "ms", o.LatencyMs.P95, b.LatencyP95Ms)
	l.atMost("latency p99", "ms", o.LatencyMs.P99, b.LatencyP99Ms)
	l.atMost("latency worst", "ms", o.LatencyMs.Worst, b.LatencyWorstMs)
	l.atMost("errors", "requests", float64(o.Errors), b.Errors)
	l.atMost("hangs", "requests", float64(o.Hangs), b.Hangs)
	l.memory("", o.MemoryOutcome, b.MemorySlopeMiBPerMin, b.MemoryPeakMiB, b.HeapSlopeMiBPerMin)
	l.atMost("goroutines slope", "per min", o.GoroutinesSlopePerMin, b.GoroutinesSlopePerMin)
	l.atMost("goroutines peak", "goroutines", o.GoroutinesPeak, b.GoroutinesPeak)
	l.shareAtLeast("rate", o.RateShare, b.RateShare)

	l.atMost("invariant violations", "violations", o.InvariantViolations, b.InvariantViolations)
	l.atMost("reconcile age worst", "s", o.ReconcileAgeWorstS, b.ReconcileAgeWorstS)
	l.pools(b, o.PoolInUsePeakShare)
	l.atMost("worker pool acquire wait", "s", o.PoolAcquireWaitS[measure.WorkerPool], b.WorkerPoolAcquireWaitS)
	// One budget over the watchdogs of every process the harness started.
	l.atMost("watchdog stalls", "stalls", o.WatchdogStalls(), b.WatchdogStalls)
	l.each("dead letters ", "messages", o.DeadLetters, b.DeadLetters)
	l.atMost("outbox age worst", "s", o.OutboxAgeWorstS, b.OutboxAgeWorstS)
	l.atMost("consumer lag worst", "messages", o.ConsumerLagWorst, b.ConsumerLagWorst)
	l.atMost("projection lag worst", "s", o.ProjectionLagWorstS, b.ProjectionLagWorstS)
}

// pools adds a check for every pool of the service judged by its share in
// use. The pools that have a budget on their wait are left out: full in a
// sample with nothing waiting is a pool at work, while a wait over the run
// is a pool that starves.
func (l *checklist) pools(b profile.Budgets, peakShare map[string]float64) {
	if b.PoolInUseShare == nil {
		return
	}
	for _, name := range slices.Sorted(maps.Keys(peakShare)) {
		if JudgedByWait(name) {
			continue
		}
		share := peakShare[name]
		l.checks = append(l.checks, Check{
			Name: "pool in use peak " + name, Unit: "% of pool", Value: share * 100, Budget: *b.PoolInUseShare * 100,
			Pass: share <= *b.PoolInUseShare,
		})
	}
}
