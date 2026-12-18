package load

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// realtimeTally is what the clients and the probes of a run came to.
type realtimeTally struct {
	mu sync.Mutex
	// deltas are the selections the deltas carried, with the moment they
	// came; their latency is counted at the end against the timestamps of
	// line.odds.
	deltas []deltaSeen
	// events has, by bet, the moment the first event of its acceptance
	// came to a connection of its player.
	events          map[string]time.Time
	violations      int
	firstViolation  string
	unexpected      int
	firstUnexpected string
	slowClients     int
	badCommands     int
	// guestEvents counts the personal events a guest got.
	guestEvents      int
	probeProblems    int
	firstProbeReport string
}

type deltaSeen struct {
	selection string
	version   int64
	at        time.Time
}

func newRealtimeTally() *realtimeTally {
	return &realtimeTally{events: map[string]time.Time{}}
}

func (t *realtimeTally) delta(selection string, version int64, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.deltas = append(t.deltas, deltaSeen{selection: selection, version: version, at: at})
}

func (t *realtimeTally) event(betID string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, seen := t.events[betID]; !seen {
		t.events[betID] = at
	}
}

func (t *realtimeTally) guestEvent() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.guestEvents++
}

func (t *realtimeTally) violation(what string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.violations++
	if t.firstViolation == "" {
		t.firstViolation = what
	}
}

func (t *realtimeTally) unexpectedClose(what string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.unexpected++
	if t.firstUnexpected == "" {
		t.firstUnexpected = what
	}
}

// probe notes a probe that did not get its close; one cut short by the end
// of the scenario is not a problem.
func (t *realtimeTally) probe(ctx context.Context, which string, err error) {
	if ctx.Err() != nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.probeProblems++
	if t.firstProbeReport == "" {
		t.firstProbeReport = fmt.Sprintf("%s: the probe of the %s: %v", stamp(), which, err)
	}
}

func (t *realtimeTally) probed(counter *int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	*counter++
}

// missedEvents counts the accepted bets whose player had to get their event,
// and of those the ones whose event never came; excused are those whose
// player had no connection around the bet.
func (t *realtimeTally) missedEvents(accepted map[string]acceptedBet, players map[string]*rtPlayer) (expected, missed, excused int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, bet := range accepted {
		p := players[bet.player]
		if p == nil {
			continue
		}
		if !p.expects(bet.sent) {
			excused++
			continue
		}
		expected++
		if _, came := t.events[id]; !came {
			missed++
		}
	}
	return expected, missed, excused
}

// stamp is a problem's time of day, as the report's other first problems
// have it.
func stamp() string {
	return time.Now().UTC().Format("15:04:05.000")
}

// deltaKey is a state of a selection: what a delta carries, and what the
// harness read from line.odds.
type deltaKey struct {
	selection string
	version   int64
}

// Measured is what the clients of realtime-service came to, against the
// states of line.odds the harness read and the bets accepted. A delta is
// timed only when line.odds got its state from loadStarted on: the clients
// connect before the load and run through the site's warm-up. The process
// of the service is measured from the samples, by measure.
func (rt *Realtime) Measured(lineRecords []measure.LineRecord, loadStarted time.Time) *measure.RealtimeOutcome {
	answered, accepted := rt.bets.acceptedBets(), rt.bets.acceptedByPlayers()
	written := map[deltaKey]time.Time{}
	for _, r := range lineRecords {
		if !r.Tombstone {
			written[deltaKey{selection: r.Selection, version: r.Version}] = r.At
		}
	}
	t := rt.tally
	expected, missed, excused := t.missedEvents(accepted, rt.players)
	t.mu.Lock()
	defer t.mu.Unlock()
	o := &measure.RealtimeOutcome{
		GoroutinesBaseline:    rt.baseline,
		GoroutinesEnd:         rt.goroutinesEnd,
		GoroutinesEndExcess:   max(rt.goroutinesEnd-rt.baseline, 0),
		ConnectionsEnd:        rt.connectionsEnd,
		Deltas:                len(t.deltas),
		BetEvents:             len(t.events),
		EventsExpected:        expected,
		EventsMissed:          missed,
		EventsExcused:         excused,
		SeqViolations:         t.violations,
		FirstSeqViolation:     t.firstViolation,
		UnexpectedCloses:      t.unexpected,
		GuestPersonalEvents:   t.guestEvents,
		FirstUnexpectedClose:  t.firstUnexpected,
		SlowClientsClosed:     t.slowClients,
		UnknownCommandsClosed: t.badCommands,
		ShutdownS:             rt.shutdown.Seconds(),
	}
	var deltas []time.Duration
	for _, d := range t.deltas {
		at, found := written[deltaKey{selection: d.selection, version: d.version}]
		switch {
		case !found:
			o.DeltasUnmatched++
		case at.Before(loadStarted):
			o.DeltasBeforeLoad++
		default:
			deltas = append(deltas, max(d.at.Sub(at), 0))
		}
	}
	o.DeltaLatencyMs = measure.Percentiles(deltas)
	var events []time.Duration
	for id, at := range t.events {
		if answer, found := answered[id]; found {
			events = append(events, max(at.Sub(answer), 0))
		}
	}
	o.EventLatencyMs = measure.Percentiles(events)
	return o
}

// Failures are the reasons realtime-service fails the run beyond its
// budgets: a probe that never got its close or got another one, the run's
// end, and the service's stop.
//
// probes also fails the run for a probe of the scenario — a slow client, an
// unknown command — that never got its close; a run of the end-to-end tests
// is too light and short for them, and judges the money only.
func (rt *Realtime) Failures(probes bool) []string {
	failures := append([]string{}, rt.failures...)
	if !probes {
		return failures
	}
	t := rt.tally
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.slowClients == 0 {
		failures = append(failures, "realtime-service: no slow client was closed with 1013: the probe never got its close")
	}
	if t.badCommands == 0 {
		failures = append(failures, "realtime-service: no unknown command was closed with 1008: the probe never got its close")
	}
	if t.probeProblems > 0 {
		failures = append(failures, fmt.Sprintf("realtime-service: %d probes did not get their close, the first: %s", t.probeProblems, t.firstProbeReport))
	}
	return failures
}
