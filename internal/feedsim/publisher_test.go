package feedsim

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// RM-0006 AC-01: the feed holds the rate it is configured with, through a
// real broker. Five hundred updates a second: ten whole seconds of the run
// hold no more than five thousand and two percent, and no less than nine
// tenths of them; no second holds more than five hundred and a tenth.
//
// This test proves the wiring: FEED_RATE reaches the publisher, and the
// feed comes in slots and not in bursts. The exact count of a rate is
// proved without a broker and without the clock, in
// TestEverySlotSendsTheQuotaOfTheRate. Here the total is judged mostly from
// above (C-0009): every slot waits for the broker to confirm its batch, a
// slot the publisher was late for is dropped and never caught up, so a
// loaded runner, with the race detector and other containers beside this
// one, loses whole slots to slow confirmations. That is a shortfall, no
// fault of the feed; nine tenths still tells a feed that ignored FEED_RATE,
// or sent everything at once, from one that kept it.
func TestFeedHoldsItsRate(t *testing.T) {
	ctx := testContext(t)
	const (
		rate = 500
		// measured is how many whole seconds of the run the rate is judged
		// over, and skipped how many seconds before them are left out: the
		// first send of a client of Kafka has to find the cluster, and the
		// slots of those few hundred milliseconds are missed. The half
		// second at the end keeps the last measured second whole.
		measured = 10
		skipped  = 1
		length   = (skipped+measured)*time.Second + 500*time.Millisecond
		// A slot the publisher was late for is a shortfall of the run and
		// never a burst afterwards, so a loaded machine shows up here as
		// messages that are missing.
		want       = rate * measured
		totalLeast = want * 90 / 100
		totalMost  = want * 102 / 100
		secondMost = rate + rate*10/100
	)

	writeTo := newTopics(ctx, t)
	feed := startPublisher(t, standConfig(t, 42, rate, writeTo))
	select {
	case <-time.After(length):
	case <-ctx.Done():
		t.Fatalf("the test ran out of time before the %s of the run: %v", length, ctx.Err())
	}
	feed.stop(t)

	// By the timestamps of the records, the moments the publisher handed
	// them to its client.
	records := readRecords(ctx, t, writeTo.odds, recordsIn(ctx, t, writeTo.odds))
	first, last := spanOf(records)
	perSecond := map[int]int{}
	for _, r := range records {
		perSecond[int(r.Timestamp.Sub(first)/time.Second)]++
	}
	// The second the run was stopped in is not whole and does not count.
	whole := int(last.Sub(first) / time.Second)
	if whole < skipped+measured {
		t.Fatalf("the records of the run span %s, with %d whole seconds in them, want the %d of the run; the log of the publisher: %s",
			last.Sub(first), whole, skipped+measured, feed.log.String())
	}

	// Every whole second, the skipped one too: a burst is a fault wherever
	// it lands.
	for second := range whole {
		if count := perSecond[second]; count > secondMost {
			t.Errorf("the second %d of the run holds %d updates, want at most %d: the feed sends in bursts; all its seconds: %v",
				second, count, secondMost, perSecond)
		}
	}
	var total int
	for second := skipped; second < skipped+measured; second++ {
		total += perSecond[second]
	}
	if total < totalLeast || total > totalMost {
		t.Errorf("%d seconds at the rate %d hold %d updates, want from %d to %d; all the seconds of the run: %v; the log of the publisher: %s",
			measured, rate, total, totalLeast, totalMost, perSecond, feed.log.String())
	}
}

// RM-0006 AC-02: two runs of one seed write the same messages to Kafka, in
// the same order. Only the envelope differs: its event_id names the
// delivery and not the scenario, so the inbox of a consumer does not take
// the second run for a repeat of the first.
func TestFeedIsReproducibleThroughKafka(t *testing.T) {
	ctx := testContext(t)
	const (
		rate = 500
		// Enough messages for events to end and be replaced within the
		// stretch that is compared.
		want = 200
	)

	// A life of a hundred steps at this rate, so that the three topics are
	// written in a run of a moment.
	run := func(t *testing.T) (odds, results, descriptions []published) {
		t.Helper()
		writeTo := newTopics(ctx, t)
		cfg := standConfig(t, 42, rate, writeTo)
		cfg.EventLifetime = 200 * time.Millisecond

		feed := startPublisher(t, cfg)
		odds = readPublished(ctx, t, writeTo.odds, want)
		results = readPublished(ctx, t, writeTo.results, want)
		descriptions = readPublished(ctx, t, writeTo.events, want)
		feed.stop(t)
		return odds, results, descriptions
	}

	firstOdds, firstResults, firstDescriptions := run(t)
	secondOdds, secondResults, secondDescriptions := run(t)

	for _, topic := range []struct {
		name          string
		first, second []published
	}{
		{name: "odds", first: firstOdds, second: secondOdds},
		{name: "results", first: firstResults, second: secondResults},
		{name: "descriptions", first: firstDescriptions, second: secondDescriptions},
	} {
		t.Run("the messages of "+topic.name+" are the same", func(t *testing.T) {
			for i := range want {
				if !sameMessage(topic.first[i].record, topic.second[i].record) {
					t.Fatalf("message %d of the two runs differs:\n%s\n%s", i,
						describe(topic.first[i].record), describe(topic.second[i].record))
				}
			}
		})

		t.Run("every delivery of "+topic.name+" has an id of its own", func(t *testing.T) {
			ids := map[string]bool{}
			for i := range want {
				for _, read := range []published{topic.first[i], topic.second[i]} {
					if read.record.Event == nil {
						// A tombstone has no envelope.
						continue
					}
					id, err := uuid.Parse(read.eventID)
					if err != nil || id.Version() != 7 {
						t.Fatalf("message %d carries the event_id %q, want a UUID v7: %v", i, read.eventID, err)
					}
					if ids[read.eventID] {
						t.Fatalf("the event_id %s was published twice", read.eventID)
					}
					ids[read.eventID] = true
					if read.occurredAt.IsZero() {
						t.Fatalf("message %d carries no occurred_at", i)
					}
				}
			}
		})
	}
}

// A run that stops reports the result of every market it was carrying.
// line-service suspends a match the feed goes quiet about and forgets a
// market only when its result comes (DEC-100114): a match left without a
// result would stay in the line for ever, and every run would add more
// (ADR-001).
func TestFeedEndsItsEventsWhenItStops(t *testing.T) {
	ctx := testContext(t)
	writeTo := newTopics(ctx, t)
	cfg := standConfig(t, 77, 100, writeTo)
	cfg.Events, cfg.Markets, cfg.Selections = 3, 2, 2
	// The life of .env.example is far longer than this run: no event ends
	// while the slots run, so every result in the topic is one of the stop.
	feed := startPublisher(t, cfg)

	// The run has begun once its first updates are in the topic.
	readPublished(ctx, t, writeTo.odds, 3)
	feed.stop(t)

	// What was live when the slots stopped. The publisher has returned, so
	// nothing writes the scenario any more.
	want := map[string]bool{}
	for _, event := range feed.publisher.scenario.live {
		for _, market := range event.markets {
			want[event.id+"/"+market.id] = true
		}
	}
	if len(want) != cfg.Events*cfg.Markets {
		t.Fatalf("%d markets were live at the stop, want %d", len(want), cfg.Events*cfg.Markets)
	}

	if total := recordsIn(ctx, t, writeTo.results); total != len(want) {
		t.Fatalf("%s holds %d results, want %d, one for every market that was live; the log of the publisher: %s",
			writeTo.results, total, len(want), feed.log.String())
	}
	if published := testutil.ToFloat64(feed.publisher.published.WithLabelValues(writeTo.results)); published != float64(len(want)) {
		t.Errorf("feed_published_total{topic=%q} = %v, want %d", writeTo.results, published, len(want))
	}

	for _, read := range readPublished(ctx, t, writeTo.results, len(want)) {
		result, is := read.record.Event.(*feedv1.ResultReported)
		if !is {
			t.Fatalf("%s holds a %T", writeTo.results, read.record.Event)
		}
		market := result.GetEventId() + "/" + result.GetMarketId()
		if !want[market] {
			t.Errorf("%s holds the result of %s, which was not live at the stop, or holds it twice", writeTo.results, market)
		}
		delete(want, market)
		if version := result.GetEnvelope().GetEntityVersion(); version != 1 {
			t.Errorf("the result of %s has the version %d, want 1", market, version)
		}
		if len(result.GetResults()) != cfg.Selections {
			t.Errorf("the result of %s reports %d selections, want %d", market, len(result.GetResults()), cfg.Selections)
		}
	}
	if len(want) != 0 {
		t.Errorf("%d markets that were live got no result: %v", len(want), want)
	}

	// Every match that was live is described as over, and then taken out
	// of the compacted topic of the descriptions.
	last := map[string][]published{}
	for _, read := range readPublished(ctx, t, writeTo.events, recordsIn(ctx, t, writeTo.events)) {
		last[read.record.Key] = append(last[read.record.Key], read)
	}
	for _, event := range feed.publisher.scenario.live {
		read := last[event.id]
		if len(read) < 3 {
			t.Errorf("the match %s has %d messages in %s, want a description as it came, one as it ended and a tombstone", event.id, len(read), writeTo.events)
			continue
		}
		over, tombstone := read[len(read)-2].record, read[len(read)-1].record
		described, is := over.Event.(*feedv1.EventDescribed)
		if !is || described.GetState() != commonv1.EventState_EVENT_STATE_FINISHED || tombstone.Event != nil {
			t.Errorf("the match %s ends its messages with %s and %s, want a description of the state FINISHED and a tombstone",
				event.id, describe(over), describe(tombstone))
		}
	}

	// Nothing of the feed follows those results: the last update of odds
	// was handed to Kafka before the first of them.
	_, lastOdds := spanOf(readRecords(ctx, t, writeTo.odds, recordsIn(ctx, t, writeTo.odds)))
	firstResult, _ := spanOf(readRecords(ctx, t, writeTo.results, cfg.Events*cfg.Markets))
	if lastOdds.After(firstResult) {
		t.Errorf("an update of odds was published %s after the results of the stop", lastOdds.Sub(firstResult))
	}
}

// A send the brokers confirmed only in part loses nothing and reorders
// nothing: what was not confirmed goes first in the next slot, which takes
// that many fewer new steps. Only the confirmed messages are counted.
func TestPublisherSendsTheTailOfAFailedSendFirst(t *testing.T) {
	writeTo := topics{odds: "odds-of-the-test", results: "results-of-the-test", events: "events-of-the-test"}
	fake := &fakeProducer{err: errors.New("the broker is silent")}
	log := &lockedBuffer{}
	// One step a slot: the quota of a slot is then exactly one step, and a
	// tail of one message leaves no room for a new one.
	p := newPublisher(newScenario(31, testParams(), writeTo), fake, writeTo, slotsPerSecond,
		slog.New(slog.NewJSONHandler(log, nil)), newTestWatchdog(t, log))

	ctx := context.Background()
	p.slot(ctx)
	if len(fake.batches) != 1 || len(fake.batches[0]) == 0 {
		t.Fatalf("the first slot sent %d batches, want one that is not empty", len(fake.batches))
	}
	if published := testutil.ToFloat64(p.published.WithLabelValues(writeTo.odds)); published != 0 {
		t.Errorf("feed_published_total{topic=%q} = %v after a send nothing was confirmed of, want 0", writeTo.odds, published)
	}

	// The second slot sends the tail again, and only the tail.
	fake.err = nil
	p.slot(ctx)
	if len(fake.batches) != 2 {
		t.Fatalf("the second slot sent %d batches in all, want two", len(fake.batches))
	}
	if !sameBatch(fake.batches[0], fake.batches[1]) {
		t.Fatalf("the second slot sent %d messages, want the %d of the first one again",
			len(fake.batches[1]), len(fake.batches[0]))
	}
	if published := testutil.ToFloat64(p.published.WithLabelValues(writeTo.odds)); published != 1 {
		t.Errorf("feed_published_total{topic=%q} = %v after the tail was confirmed, want 1", writeTo.odds, published)
	}

	// With nothing left over, the next slot takes a new step.
	p.slot(ctx)
	if len(fake.batches) != 3 {
		t.Fatalf("the third slot sent %d batches in all, want three", len(fake.batches))
	}
	if sameBatch(fake.batches[1], fake.batches[2]) {
		t.Error("the third slot sent the messages of the second one again, want new ones")
	}
}

// RM-0006 AC-01, the pacing: a slot the publisher missed, because a send ran
// late and the ticker dropped its ticks, is a shortfall of the run and not a
// burst. Here the publisher gets one tick, then nothing for 300 ms, thirty
// slots, then one tick again: what it sends after the second tick is the
// quota of one slot, not of thirty-one, whether it looks at the clock or at
// the time of its tick, and in one batch or in many.
func TestPublisherDoesNotCatchUpMissedSlots(t *testing.T) {
	writeTo := topics{odds: "odds-of-the-test", results: "results-of-the-test", events: "events-of-the-test"}
	fake := &countingProducer{odds: writeTo.odds, sent: make(chan struct{}, 1)}
	log := &lockedBuffer{}
	// Five steps a slot: five updates of odds, and the results of the
	// events that end at them.
	const rate = 500
	p := newPublisher(newScenario(17, testParams(), writeTo), fake, writeTo, rate,
		slog.New(slog.NewJSONHandler(log, nil)), newTestWatchdog(t, log))

	ctx, cancel := context.WithCancel(context.Background())
	ticks := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.every(ctx, ticks)
	}()
	defer func() {
		cancel()
		<-done
	}()

	first := time.Now()
	ticks <- first
	fake.waitFor(t, 1)
	if got := fake.updatesFrom(0); got != rate/slotsPerSecond {
		t.Fatalf("the first slot sent %d updates of odds, want %d", got, rate/slotsPerSecond)
	}
	time.Sleep(30 * slotInterval)
	ticks <- first.Add(30 * slotInterval)
	fake.waitFor(t, 2)
	// Whatever a catch-up would send is sent at once: the producer answers
	// at once.
	time.Sleep(100 * time.Millisecond)
	if got := fake.updatesFrom(1); got != rate/slotsPerSecond {
		t.Errorf("after thirty missed slots the publisher sent %d updates of odds, want the %d of one slot: missed slots are not caught up", got, rate/slotsPerSecond)
	}
}

// RM-0006 AC-01, the arithmetic of the rate, without Kafka and without the
// clock: every tick is a slot, and N slots send exactly floor(N × rate /
// slotsPerSecond) updates of odds, a rate that is not a multiple of the
// slots of a second included. Every slot sends what the slot before left
// unconfirmed first, then exactly the new steps its quota leaves for:
// max(0, due − the messages left), due by acc += rate, due = acc /
// slotsPerSecond, acc %= slotsPerSecond. A step is one update of odds. The
// rate against a real broker is TestFeedHoldsItsRate's.
func TestEverySlotSendsTheQuotaOfTheRate(t *testing.T) {
	writeTo := topics{odds: "odds-of-the-test", results: "results-of-the-test", events: "events-of-the-test"}
	const slots = 250 // two and a half seconds: the remainders of the quota show
	tests := []struct {
		name string
		rate int
		// keep is how many messages of every second batch the broker leaves
		// unconfirmed: they go first in the next slot.
		keep int
	}{
		{name: "500 a second", rate: 500},
		{name: "333 a second", rate: 333},
		{name: "7 a second", rate: 7},
		{name: "the highest rate", rate: maxRate},
		{name: "333 a second with a broker that leaves a tail", rate: 333, keep: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := &tailingProducer{odds: writeTo.odds, keep: tt.keep}
			log := &lockedBuffer{}
			p := newPublisher(newScenario(17, testParams(), writeTo), broker, writeTo, tt.rate,
				slog.New(slog.NewJSONHandler(log, nil)), newTestWatchdog(t, log))

			// An unbuffered channel: a tick is taken only once the slot
			// before it has ended, so when the last tick has been taken and
			// the context is cancelled, exactly the slots of the ticks ran.
			ctx, cancel := context.WithCancel(context.Background())
			ticks := make(chan time.Time)
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.every(ctx, ticks)
			}()
			at := time.Now()
			for range slots {
				ticks <- at
				at = at.Add(slotInterval)
			}
			cancel()
			<-done

			// A slot that owes no step and has nothing left over sends no
			// batch; every other slot sends one.
			batches := broker.batches()
			acc, left, next := 0, 0, 0
			for slot := range slots {
				acc += tt.rate
				due := acc / slotsPerSecond
				acc %= slotsPerSecond
				if due == 0 && left == 0 {
					continue
				}
				if next == len(batches) {
					t.Fatalf("slot %d sent no batch, want one: %d steps owed, %d messages left before it", slot, due, left)
				}
				b := batches[next]
				next++
				if want := max(0, due-left); b.newUpdates != want {
					t.Fatalf("slot %d sent %d new steps after the %d messages left before it, want %d: a quota of %d",
						slot, b.newUpdates, left, want, due)
				}
				left = b.unconfirmed
			}
			if next != len(batches) {
				t.Fatalf("%d slots that owed something sent %d batches, want one each", next, len(batches))
			}
			if tt.keep > 0 {
				return
			}
			if want := slots * tt.rate / slotsPerSecond; broker.confirmedUpdates() != want {
				t.Errorf("%d slots at the rate %d sent %d updates of odds, want %d", slots, tt.rate, broker.confirmedUpdates(), want)
			}
		})
	}
}

// tailingProducer confirms the batches of the publisher, but for the last
// keep messages of every second one, and remembers what each batch held.
// It never makes the publisher wait.
type tailingProducer struct {
	odds string
	keep int
	mu   sync.Mutex
	sent []sentBatch
}

// sentBatch is one batch: the updates of odds among its new messages, the
// ones after what the batch before left unconfirmed, the updates the broker
// confirmed, and how many of its messages the broker did not confirm.
type sentBatch struct {
	newUpdates, confirmedUpdates, unconfirmed int
}

func (f *tailingProducer) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	left := 0
	if len(f.sent) > 0 {
		left = f.sent[len(f.sent)-1].unconfirmed
	}
	confirmed := len(messages)
	if len(f.sent)%2 == 1 {
		confirmed = max(0, len(messages)-f.keep)
	}
	b := sentBatch{unconfirmed: len(messages) - confirmed}
	for i, message := range messages {
		if message.Topic != f.odds {
			continue
		}
		if i >= left {
			b.newUpdates++
		}
		if i < confirmed {
			b.confirmedUpdates++
		}
	}
	f.sent = append(f.sent, b)
	if confirmed < len(messages) {
		return confirmed, errors.New("the broker confirmed only a part of the batch")
	}
	return confirmed, nil
}

func (f *tailingProducer) batches() []sentBatch {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

func (f *tailingProducer) confirmedUpdates() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := 0
	for _, b := range f.sent {
		sum += b.confirmedUpdates
	}
	return sum
}

// countingProducer confirms every batch and counts the updates of odds in
// each. It never makes the publisher wait, so a test that fails does not
// hang.
type countingProducer struct {
	odds string
	// sent is told, without waiting, that a batch came.
	sent    chan struct{}
	mu      sync.Mutex
	updates []int
}

func (f *countingProducer) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	updates := 0
	for _, message := range messages {
		if message.Topic == f.odds {
			updates++
		}
	}
	f.mu.Lock()
	f.updates = append(f.updates, updates)
	f.mu.Unlock()
	select {
	case f.sent <- struct{}{}:
	default:
	}
	return len(messages), nil
}

// waitFor waits, 10 seconds at the most, until the producer has had batches
// batches.
func (f *countingProducer) waitFor(t *testing.T, batches int) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		f.mu.Lock()
		got := len(f.updates)
		f.mu.Unlock()
		if got >= batches {
			return
		}
		select {
		case <-f.sent:
		case <-deadline:
			t.Fatalf("the publisher sent %d batches within 10 s, want %d", got, batches)
		}
	}
}

// updatesFrom adds up the updates of odds of the batches from the one given.
func (f *countingProducer) updatesFrom(batch int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := 0
	for _, updates := range f.updates[batch:] {
		sum += updates
	}
	return sum
}

// fakeProducer takes the batches of the publisher and confirms all of them
// or none, as err says. It is called from one goroutine at a time: the
// publisher sends one slot after another.
type fakeProducer struct {
	// err is what the next send returns; nil confirms the whole batch.
	err     error
	batches [][]kafkax.Message
}

func (f *fakeProducer) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	// A copy: the publisher keeps the batch it sent and may append to what
	// is left of it, and the test compares the batches afterwards.
	f.batches = append(f.batches, slices.Clone(messages))
	if f.err != nil {
		return 0, f.err
	}
	return len(messages), nil
}

// sameBatch tells whether two batches hold the same messages in the same
// order, the envelope of the event included: a message that was sent again
// is the same bytes.
func sameBatch(a, b []kafkax.Message) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Topic != b[i].Topic || a[i].Key != b[i].Key || a[i].EventType != b[i].EventType || !bytes.Equal(a[i].Payload, b[i].Payload) {
			return false
		}
	}
	return true
}
