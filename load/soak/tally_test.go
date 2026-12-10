package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// journey drives a tally the way the pipeline does: its writers write
// events, its handler is handed deliveries. An event is written 10 ms after
// the one before it and handled 60 ms after it was written.
type journey struct {
	tally *tally
	clock time.Duration
	// events has every event written, by its key and its number.
	events map[[2]int]journeyEvent
}

type journeyEvent struct {
	id        uuid.UUID
	committed time.Duration
}

func newJourney() *journey {
	return &journey{tally: newTally(), events: map[[2]int]journeyEvent{}}
}

// write writes the next event of the key and returns its number.
func (j *journey) write(t *testing.T, key int) int {
	t.Helper()
	id, number, err := j.tally.begin(key)
	if err != nil {
		t.Fatal(err)
	}
	j.clock += 10 * time.Millisecond
	j.tally.wrote(id, key, number, j.clock)
	j.events[[2]int{key, number}] = journeyEvent{id: id, committed: j.clock}
	return number
}

// deliver hands the handler one delivery of the event; first is what the
// inbox says of it.
func (j *journey) deliver(t *testing.T, key, number int, first bool) {
	t.Helper()
	event, written := j.events[[2]int{key, number}]
	if !written {
		t.Fatalf("the test delivers event %d of key %d, which it did not write", number, key)
	}
	j.tally.handled(event.id, j.tally.brand, first, event.committed+60*time.Millisecond)
}

// place names an event by its key and its number among the events of the
// key, from one.
type place struct{ key, number int }

// What becomes of the events of a run. An event with no effect is lost, a
// second effect of an event is a duplicate, an event that has its effect
// after a later event of its key is out of order, and a delivery the inbox
// drops is none of the three.
func TestTallyJudgesTheEvents(t *testing.T) {
	// Three keys with four events each, written in rounds. The deliveries
	// of a case name the events in the order the handler gets them; every
	// one of them is the first delivery of its event unless the case says
	// otherwise.
	inOrder := []place{
		{0, 1}, {1, 1}, {2, 1},
		{0, 2}, {1, 2}, {2, 2},
		{0, 3}, {1, 3}, {2, 3},
		{0, 4}, {1, 4}, {2, 4},
	}
	without := func(lost place) []place {
		var kept []place
		for _, p := range inOrder {
			if p != lost {
				kept = append(kept, p)
			}
		}
		return kept
	}

	// counts is the result less the latencies.
	type counts struct{ written, lost, duplicates, orderViolations, redelivered int }

	tests := []struct {
		name       string
		deliveries []place
		// again are deliveries of events that have had their effect, made
		// after the ones above; dropped tells what the inbox says of them:
		// true, it has seen the event and the handler does nothing.
		again   []place
		dropped bool
		want    counts
	}{
		{
			name:       "every event has its effect, in the order it was written",
			deliveries: inOrder,
			want:       counts{written: 12},
		},
		{
			name:       "an event without an effect is lost",
			deliveries: without(place{1, 2}),
			want:       counts{written: 12, lost: 1},
		},
		{
			// The events behind the lost one came in their order: nothing
			// overtook anything.
			name:       "the events after a lost one are not out of order",
			deliveries: without(place{0, 1}),
			want:       counts{written: 12, lost: 1},
		},
		{
			name: "nothing was processed",
			want: counts{written: 12, lost: 12},
		},
		{
			name:       "an event the inbox let in a second time is a duplicate",
			deliveries: inOrder,
			again:      []place{{2, 3}},
			want:       counts{written: 12, duplicates: 1},
		},
		{
			name:       "an event the inbox let in three times is two duplicates",
			deliveries: inOrder,
			again:      []place{{2, 3}, {2, 3}},
			want:       counts{written: 12, duplicates: 2},
		},
		{
			// What a relay that sends a batch twice comes to when the inbox
			// works.
			name:       "repeated deliveries the inbox dropped are no effects",
			deliveries: inOrder,
			again:      []place{{0, 1}, {1, 1}, {2, 1}},
			dropped:    true,
			want:       counts{written: 12, redelivered: 3},
		},
		{
			// The writers send the events of a key in a row, so two
			// neighbours travel in one batch of the relay: this is the order
			// the pipeline could break.
			name: "two neighbours of one key the other way round",
			deliveries: []place{
				{0, 1}, {1, 1}, {2, 1},
				{0, 3}, {0, 2}, {1, 2}, {2, 2},
				{1, 3}, {2, 3},
				{0, 4}, {1, 4}, {2, 4},
			},
			want: counts{written: 12, orderViolations: 1},
		},
		{
			// One event came late, behind two later ones: it alone is out
			// of order.
			name: "an event overtaken by two later events of its key",
			deliveries: []place{
				{0, 1}, {0, 3}, {0, 4}, {0, 2},
				{1, 1}, {1, 2}, {1, 3}, {1, 4},
				{2, 1}, {2, 2}, {2, 3}, {2, 4},
			},
			want: counts{written: 12, orderViolations: 1},
		},
		{
			name: "a key processed backwards",
			deliveries: []place{
				{0, 4}, {0, 3}, {0, 2}, {0, 1},
				{1, 1}, {1, 2}, {1, 3}, {1, 4},
				{2, 1}, {2, 2}, {2, 3}, {2, 4},
			},
			want: counts{written: 12, orderViolations: 3},
		},
		{
			// The order is kept within a key and promised between no two
			// keys.
			name: "the keys one after another, the last one first",
			deliveries: []place{
				{2, 1}, {2, 2}, {2, 3}, {2, 4},
				{0, 1}, {0, 2}, {0, 3}, {0, 4},
				{1, 1}, {1, 2}, {1, 3}, {1, 4},
			},
			want: counts{written: 12},
		},
		{
			name: "a lost event, a duplicate and a swap at once",
			deliveries: []place{
				{0, 2}, {0, 1}, {0, 3}, {0, 4},
				{1, 1}, {1, 2}, {1, 3}, {1, 4},
				{2, 1}, {2, 2}, {2, 4},
			},
			again: []place{{1, 2}},
			want:  counts{written: 12, lost: 1, duplicates: 1, orderViolations: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			j := newJourney()
			for range 4 {
				for key := range 3 {
					j.write(t, key)
				}
			}
			for _, p := range tt.deliveries {
				j.deliver(t, p.key, p.number, true)
			}
			for _, p := range tt.again {
				j.deliver(t, p.key, p.number, !tt.dropped)
			}

			result := j.tally.result()
			got := counts{
				written: result.Verdict.Written, lost: result.Verdict.Lost, duplicates: result.Verdict.Duplicates,
				orderViolations: result.Verdict.OrderViolations, redelivered: result.Redelivered,
			}
			if got != tt.want {
				t.Errorf("result = %+v, want %+v", got, tt.want)
			}
			if result.Verdict.Foreign != 0 {
				t.Errorf("%d deliveries were taken for events of another run, want none", result.Verdict.Foreign)
			}
			// One latency for every event that had an effect.
			if len(result.Verdict.Latencies) != result.Verdict.Written-result.Verdict.Lost {
				t.Errorf("%d latencies for %d events of which %d are lost",
					len(result.Verdict.Latencies), result.Verdict.Written, result.Verdict.Lost)
			}
			for _, took := range result.Verdict.Latencies {
				if took != 60*time.Millisecond {
					t.Fatalf("an event took %s from its commit to its effect, want the 60ms of the test", took)
				}
			}
			// What is still on its way is what is lost.
			if j.tally.onTheWay() != tt.want.lost {
				t.Errorf("%d events are on their way, want the %d that had no effect", j.tally.onTheWay(), tt.want.lost)
			}
		})
	}
}

func TestTally(t *testing.T) {
	t.Run("the numbers of a key follow each other from one", func(t *testing.T) {
		j := newJourney()
		for want := 1; want <= 3; want++ {
			if got := j.write(t, 7); got != want {
				t.Errorf("event %d of the key got the number %d", want, got)
			}
		}
		if got := j.write(t, 8); got != 1 {
			t.Errorf("the first event of another key got the number %d, want 1", got)
		}
	})

	t.Run("an event of another run is nobody's fault", func(t *testing.T) {
		j := newJourney()
		j.write(t, 0)
		j.tally.handled(uuid.New(), uuid.NewString(), true, time.Second)
		j.tally.handled(uuid.New(), uuid.NewString(), false, time.Second)
		result := j.tally.result()
		if result.Verdict.Foreign != 2 || result.Verdict.Duplicates != 0 || result.Redelivered != 0 || result.Verdict.Lost != 1 {
			t.Errorf("result = %+v, want two foreign deliveries and the one event of the run still on its way", result)
		}
	})

	// The handler committed and the answer of the database was lost: the
	// consumer hands the event over again, and the inbox says it has seen
	// it. That delivery is the effect of the event, not a lost event and a
	// repeated delivery.
	t.Run("a commit whose answer was lost is the effect all the same", func(t *testing.T) {
		j := newJourney()
		j.write(t, 0)
		j.deliver(t, 0, 1, false)
		result := j.tally.result()
		if result.Verdict.Lost != 0 || len(result.Verdict.Latencies) != 1 || result.Redelivered != 0 || result.Verdict.Duplicates != 0 {
			t.Errorf("result = %+v, want the event processed once: not lost, not repeated", result)
		}
		// The harness has only the word of the inbox for that effect, and
		// an inbox that turned a new event away would look the same: the
		// effect is counted apart.
		if result.OnTrust != 1 {
			t.Errorf("%d effects were taken on the word of the inbox, want the 1", result.OnTrust)
		}
	})

	t.Run("an effect the handler had itself, and a copy the inbox dropped, are not taken on trust", func(t *testing.T) {
		j := newJourney()
		j.write(t, 0)
		j.deliver(t, 0, 1, true)
		j.deliver(t, 0, 1, false)
		if result := j.tally.result(); result.OnTrust != 0 || result.Redelivered != 1 {
			t.Errorf("result = %+v, want no effect taken on the word of the inbox and one delivery dropped", result)
		}
	})

	t.Run("an effect that comes before the writer has noted its commit took no time", func(t *testing.T) {
		tally := newTally()
		id, number, err := tally.begin(0)
		if err != nil {
			t.Fatal(err)
		}
		// The event is through the pipeline before its writer comes back
		// from the commit.
		tally.handled(id, tally.brand, true, time.Second)
		tally.wrote(id, 0, number, time.Second+time.Millisecond)
		result := tally.result()
		if result.Verdict.Written != 1 || result.Verdict.Lost != 0 || len(result.Verdict.Latencies) != 1 || result.Verdict.Latencies[0] != 0 {
			t.Errorf("result = %+v, want one event written and processed with a latency of zero", result)
		}
	})

	t.Run("an event whose write failed does not exist", func(t *testing.T) {
		tally := newTally()
		id, _, err := tally.begin(0)
		if err != nil {
			t.Fatal(err)
		}
		tally.failed(id, errors.New("the database is gone"))
		// The key gives the same number to its next event.
		if _, number, _ := tally.begin(0); number != 1 {
			t.Errorf("the event after a failed write got the number %d, want 1 again", number)
		}
		result := tally.result()
		if result.Verdict.Written != 0 || result.WriteErrors != 1 || result.FirstWriteError != "the database is gone" {
			t.Errorf("result = %+v, want no event written and one failed write with its error", result)
		}
	})

	t.Run("events that were due and not written are counted", func(t *testing.T) {
		tally := newTally()
		tally.drop()
		tally.drop()
		if got := tally.result().Dropped; got != 2 {
			t.Errorf("dropped = %d, want 2", got)
		}
	})

	// The memory of the harness must not grow with the events it has
	// carried: nothing but the latency of an event is kept once the event
	// has had its effect.
	t.Run("an event is forgotten once it has had its effect", func(t *testing.T) {
		j := newJourney()
		for range 1000 {
			number := j.write(t, 3)
			j.deliver(t, 3, number, true)
		}
		if got := len(j.tally.inFlight); got != 0 {
			t.Errorf("the tally still holds %d events after every one of them had its effect, want none", got)
		}
	})
}

// A run is not a good one, whatever its budgets say, when an event could
// not be written or when the inbox was given nothing to drop.
func TestPipelineFailures(t *testing.T) {
	tests := []struct {
		name   string
		result pipelineResult
		// want are parts of the failures, one each; none: the run is good.
		want []string
	}{
		{
			name:   "batches were sent twice and the inbox dropped the copies",
			result: pipelineResult{Repeated: 4, Redelivered: 40},
		},
		{
			// "No duplicates" would then be true of an inbox that drops
			// nothing.
			name:   "the inbox dropped nothing",
			result: pipelineResult{Repeated: 4},
			want:   []string{"the inbox dropped no repeated delivery, of 4 batches"},
		},
		{
			name:   "no batch was sent twice",
			result: pipelineResult{},
			want:   []string{"the inbox dropped no repeated delivery, of 0 batches"},
		},
		{
			name:   "an event was not written",
			result: pipelineResult{Repeated: 4, Redelivered: 40, WriteErrors: 2, FirstWriteError: "the database is gone"},
			want:   []string{"2 events of the pipeline were not written, the first: the database is gone"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.result.failures()
			if len(got) != len(tt.want) {
				t.Fatalf("failures = %q, want %d", got, len(tt.want))
			}
			for i, want := range tt.want {
				if !strings.Contains(got[i], want) {
					t.Errorf("failure %d = %q, want it to contain %q", i, got[i], want)
				}
			}
		})
	}
}
