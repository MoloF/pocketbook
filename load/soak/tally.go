package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// tally is what the pipeline knows of its events: which of them are on their
// way, and what has become of the ones that arrived.
//
// It keeps an event only until the event has had its effect, and a few
// numbers for every key. The memory of the harness then does not grow with
// the events it has carried, and a relay or a consumer that does keep
// something for every event shows in the memory of the process.
//
// A run is a brand of its own, as the players of the ledger load are: its
// events carry the brand in their envelope, and an event of another brand is
// one an earlier run left in the outbox or in the topic.
type tally struct {
	// brand is the brand_id of the events of this run.
	brand string

	// mu guards the fields below.
	mu sync.Mutex
	// inFlight has the events that are written, or being written, and have
	// not had their effect yet, by their event_id.
	inFlight map[uuid.UUID]flight
	// written is, for every key, the number of its last event that was
	// written, and latest the highest number that has had its effect.
	written [pipelineKeys]int
	latest  [pipelineKeys]int

	events          int
	duplicates      int
	orderViolations int
	foreign         int
	redelivered     int
	onTrust         int
	dropped         int
	writeErrors     int
	firstWriteError string
	// latencies has, for every event that had its effect, the time from the
	// commit that wrote it to the commit of that effect: eight bytes an
	// event, the one thing here that grows with the run.
	latencies []time.Duration
}

// flight is an event on its way: written into the outbox, or about to be,
// and not processed yet.
type flight struct {
	// key and number are the key of the event and its place among the
	// events of that key, from one.
	key, number int
	// committed is when the transaction that wrote the event had committed,
	// counted from the start of the pipeline. It means something once noted
	// is set: the writer notes its commit a moment after the database made
	// it, and the event can be through the pipeline by then.
	committed time.Duration
	noted     bool
}

func newTally() *tally {
	return &tally{brand: uuid.NewString(), inFlight: map[uuid.UUID]flight{}}
}

// begin gives the next event of the key its id and its number and notes the
// event as on its way. It is called before the transaction that writes the
// event, so an effect never meets an event the tally has not heard of. The
// caller holds the lock of the key.
func (t *tally) begin(key int) (id uuid.UUID, number int, err error) {
	id, err = uuid.NewV7()
	if err != nil {
		return uuid.Nil, 0, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	number = t.written[key] + 1
	t.inFlight[id] = flight{key: key, number: number}
	return id, number, nil
}

// wrote notes that the transaction of the event has committed, at the moment
// at.
func (t *tally) wrote(id uuid.UUID, key, number int, at time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.written[key] = number
	t.events++
	// An event that is no longer on its way has had its effect already.
	if f, flying := t.inFlight[id]; flying {
		f.committed, f.noted = at, true
		t.inFlight[id] = f
	}
}

// failed notes that the transaction of the event did not commit: the event
// does not exist.
func (t *tally) failed(id uuid.UUID, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.inFlight, id)
	t.writeErrors++
	if t.firstWriteError == "" {
		t.firstWriteError = err.Error()
	}
}

// drop counts an event that was due and not written: every writer was busy.
func (t *tally) drop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropped++
}

// handled notes one delivery of an event that the handler has finished, at
// the moment at: the transaction of the handler has committed. first is
// what the inbox said: whether the consumer sees the event for the first
// time, in which case the handler did its work on it.
func (t *tally) handled(id uuid.UUID, brand string, first bool, at time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	f, flying := t.inFlight[id]
	switch {
	case flying:
		// The event has had its effect. When the inbox says it has seen the
		// event before, an earlier attempt of the handler committed and
		// lost the answer of the database: the effect is that one. The
		// harness has only the word of the inbox for it, and an inbox that
		// turned a new event away would say the same, so such an effect is
		// counted apart and shown in the report.
		if !first {
			t.onTrust++
		}
		delete(t.inFlight, id)
		took := time.Duration(0)
		if f.noted {
			took = max(at-f.committed, 0)
		}
		t.latencies = append(t.latencies, took)
		if f.number < t.latest[f.key] {
			// A later event of the key had its effect before this one.
			t.orderViolations++
		} else {
			t.latest[f.key] = f.number
		}
	case brand != t.brand:
		t.foreign++
	case first:
		// An event of this run that has had its effect, and the inbox let
		// it in once more: the handler did its work a second time.
		t.duplicates++
	default:
		// A repeated delivery, dropped by the inbox as it must be.
		t.redelivered++
	}
}

// onTheWay is the number of events written and not processed yet.
func (t *tally) onTheWay() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.inFlight)
}

// pipelineVerdict is what the events of a run and their effects add up to.
type pipelineVerdict struct {
	// Written is the number of events put into the outbox.
	Written int
	// Lost is the number of them that had no effect.
	Lost int
	// Duplicates is the number of effects an event had beyond its first.
	Duplicates int
	// OrderViolations is the number of events that had their effect after a
	// later event of their key had its own.
	OrderViolations int
	// Foreign is the number of deliveries of events this run did not write:
	// an earlier run that was cut short left them in the outbox or the
	// topic.
	Foreign int
	// Latencies has, for every event that had an effect, the time from the
	// commit that wrote it to the commit of its effect.
	Latencies []time.Duration
}

// pipelineResult is what the pipeline of one run came to.
type pipelineResult struct {
	Verdict pipelineVerdict
	// Redelivered counts the deliveries the inbox dropped.
	Redelivered int
	// OnTrust counts the events whose effect the harness took on the word
	// of the inbox: the inbox said it had seen the event when the harness
	// had not seen the handler finish with it. An attempt that committed
	// and lost the answer of the database looks so, and so would an inbox
	// that turned a new event away.
	OnTrust int
	// Repeated counts the batches the harness had the relay send twice.
	Repeated int
	// Dropped counts the events that were due and not written: every writer
	// was busy.
	Dropped int
	// WriteErrors counts the events whose transaction failed, and
	// FirstWriteError says how the first of them did.
	WriteErrors     int
	FirstWriteError string
}

// failures are the reasons, other than a budget, for which a run with this
// result is not a good one.
func (r pipelineResult) failures() []string {
	var failures []string
	// An event that was not written is not a lost one, and no budget counts
	// it: the database refused the harness, and the run is not a clean one.
	if r.WriteErrors > 0 {
		failures = append(failures, fmt.Sprintf("%d events of the pipeline were not written, the first: %s",
			r.WriteErrors, r.FirstWriteError))
	}
	// "No duplicate effects" means something only when the inbox had copies
	// to drop. The harness makes the relay send batches twice for that; a
	// run in which the inbox still dropped nothing has not checked it.
	if r.Redelivered == 0 {
		failures = append(failures, fmt.Sprintf(
			"the inbox dropped no repeated delivery, of %d batches the relay was told to send again: the run did not check that a repeated event has no second effect",
			r.Repeated))
	}
	return failures
}

// result is what the events have come to so far. What is still on its way
// counts as lost: the caller asks once the pipeline has had its time.
func (t *tally) result() pipelineResult {
	t.mu.Lock()
	defer t.mu.Unlock()
	return pipelineResult{
		Verdict: pipelineVerdict{
			Written:         t.events,
			Lost:            len(t.inFlight),
			Duplicates:      t.duplicates,
			OrderViolations: t.orderViolations,
			Foreign:         t.foreign,
			Latencies:       append([]time.Duration(nil), t.latencies...),
		},
		Redelivered:     t.redelivered,
		OnTrust:         t.onTrust,
		Dropped:         t.dropped,
		WriteErrors:     t.writeErrors,
		FirstWriteError: t.firstWriteError,
	}
}
