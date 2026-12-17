package load

import (
	"testing"
	"time"
)

// The slow probe keeps within the limit of the commands of the service, 10
// a second and 20 at once: a command above it would close the probe with
// 1008, not 1013. Three rounds as close together as the probe sends them,
// the first right after its subscription.
func TestProbeSchedule_commandLimit(t *testing.T) {
	const perSecond, burst = 10.0, 20.0
	tokens := burst - 1
	var last time.Duration
	take := func(at time.Duration) {
		t.Helper()
		tokens = min(burst, tokens+(at-last).Seconds()*perSecond)
		last = at
		if tokens < 1 {
			t.Fatalf("a command at %s finds no token: the service would close the probe with 1008", at)
		}
		tokens--
	}
	var start time.Duration
	for round := range probeRounds {
		if round > 0 {
			// The reading of a round ends after probeQuiet without a
			// message at the least.
			start = last + probeQuiet + probeRefill
		}
		schedule := probeSchedule()
		if len(schedule) != probeBurst+probePaced {
			t.Fatalf("a round sends %d commands, want %d", len(schedule), probeBurst+probePaced)
		}
		if end := schedule[len(schedule)-1]; end > 3*time.Second {
			t.Errorf("a round goes without reading for %s: a write of the service waits 5 s at most, and the close would come as a timeout", end)
		}
		for _, at := range schedule {
			take(start + at)
		}
	}
}
