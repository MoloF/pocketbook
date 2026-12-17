package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// player adds the checks of player-service: its process, its calls and the
// repeats they needed.
func (l *checklist) player(b profile.Budgets, o measure.Outcome) {
	pl := o.Player
	if pl == nil {
		return
	}
	l.memory("player ", pl.MemoryOutcome, b.PlayerMemorySlopeMiBPerMin, b.PlayerMemoryPeakMiB, b.PlayerHeapSlopeMiBPerMin)
	l.atMost("player goroutines slope", "per min", pl.GoroutinesSlopePerMin, b.PlayerGoroutinesSlopePerMin)
	l.atMost("player goroutines peak", "goroutines", pl.GoroutinesPeak, b.PlayerGoroutinesPeak)
	l.atMost("player /me p99", "ms", pl.LatencyMs.P99, b.PlayerLatencyP99Ms)
	l.atMost("player /signin p99", "ms", pl.SigninLatencyMs.P99, b.SigninLatencyP99Ms)
	l.atMost("player outbox age worst", "s", pl.OutboxAgeWorstS, b.PlayerOutboxAgeWorstS)
	l.atMost("player pool acquire wait", "s", pl.PoolAcquireWaitS, b.PlayerPoolAcquireWaitS)
	l.atMost("player events lost", "events", float64(pl.EventsLost), b.PlayerEventsLost)
	l.atMost("player projection mismatches", "players", float64(pl.ProjectionMismatches), b.PlayerProjectionMismatches)
	l.atMost("player signup retries", "repeats", float64(pl.SignUpRetries), b.PlayerSignupRetries)
	l.atMost("player erase retries", "repeats", float64(pl.EraseRetries), b.PlayerEraseRetries)
	// Their budgets count the harness's and k6's repeats together.
	l.atMost("signin retries", "repeats", float64(pl.SigninRetries+o.SigninRetries), b.SigninRetries)
	l.atMost("refresh retries", "repeats", float64(pl.RefreshRetries+o.RefreshRetries), b.RefreshRetries)
}

// canary adds the check for the run's personal-data marker. The
// canary judges every run that places bets: a run that did not get to it has
// failed already.
func (l *checklist) canary(b profile.Budgets, c *canary.Outcome) {
	if c == nil {
		return
	}
	l.atMost("PII canary hits", "hits", float64(c.Hits), b.PIICanaryHits)
}
