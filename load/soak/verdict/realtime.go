package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// realtime adds the checks of realtime-service: its process, its clients and
// what it sent them.
func (l *checklist) realtime(b profile.Budgets, r *measure.RealtimeOutcome) {
	if r == nil {
		return
	}
	l.memory("realtime ", r.MemoryOutcome, b.RealtimeMemorySlopeMiBPerMin, b.RealtimeMemoryPeakMiB, b.RealtimeHeapSlopeMiBPerMin)
	l.atMost("realtime goroutines slope", "per min", r.GoroutinesSlopePerMin, b.RealtimeGoroutinesSlopePerMin)
	l.atMost("realtime goroutines peak", "goroutines", r.GoroutinesPeak, b.RealtimeGoroutinesPeak)
	l.atMost("realtime goroutines end excess", "goroutines", r.GoroutinesEndExcess, b.RealtimeGoroutinesEndExcess)
	l.atMost("realtime connections end", "connections", r.ConnectionsEnd, b.RealtimeConnectionsEnd)
	l.atMost("realtime delta p50", "ms", r.DeltaLatencyMs.P50, b.RealtimeDeltaLatencyP50Ms)
	l.atMost("realtime delta p99", "ms", r.DeltaLatencyMs.P99, b.RealtimeDeltaLatencyP99Ms)
	l.atMost("realtime event p99", "ms", r.EventLatencyMs.P99, b.RealtimeEventLatencyP99Ms)
	l.atMost("realtime events missed", "events", float64(r.EventsMissed), b.RealtimeEventsMissed)
	l.atMost("realtime seq violations", "messages", float64(r.SeqViolations), b.RealtimeSeqViolations)
	l.atMost("realtime unexpected closes", "connections", float64(r.UnexpectedCloses), b.RealtimeUnexpectedCloses)
	l.atMost("realtime guest personal events", "events", float64(r.GuestPersonalEvents), b.RealtimeGuestPersonalEvents)
	l.atMost("realtime messages skipped", "messages", r.MessagesSkipped, b.RealtimeMessagesSkipped)
	l.atMost("realtime projection lag worst", "s", r.ProjectionLagWorstS, b.RealtimeProjectionLagWorstS)
	l.atMost("realtime shutdown", "s", r.ShutdownS, b.RealtimeShutdownWorstS)
}
