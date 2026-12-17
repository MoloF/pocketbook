package feedsim

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/feedsim/scenario"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The feed holds the rate it is configured with, through a real broker.
// Five hundred updates a second: ten whole seconds of the run hold no more
// than five thousand and two percent, and no less than nine tenths of them;
// no second holds more than five hundred and a tenth.
//
// This test proves the wiring: FEED_RATE reaches the publisher, and the
// feed comes in slots and not in bursts. The exact count of a rate is
// proved without a broker and without the clock, in TestSlot_quota. Here
// the total is judged mostly from above: every slot waits for the broker to
// confirm its batch, a slot the publisher was late for is dropped and never
// caught up, so a loaded runner, with the race detector and other
// containers beside this one, loses whole slots to slow confirmations. That
// is a shortfall, no fault of the feed; nine tenths still tells a feed that
// ignored FEED_RATE, or sent everything at once, from one that kept it.
func TestPublisher_holdsRate(t *testing.T) {
	ctx := testContext(t)
	const (
		rate = 500
		// measured is how many whole seconds of the run the rate is judged
		// over, and skipped how many seconds before them are left out: a
		// Kafka client's first send has to find the cluster, and the slots
		// of those few hundred milliseconds are missed. The half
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
	records := readRecords(ctx, t, writeTo.Odds, recordsIn(ctx, t, writeTo.Odds))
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

// Two runs of one seed write the same messages to Kafka, in the same order.
// Only the envelope differs: its event_id names the delivery and not the
// scenario, so the inbox of a consumer does not take the second run for a
// repeat of the first.
func TestPublisher_reproducible(t *testing.T) {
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
		odds = readPublished(ctx, t, writeTo.Odds, want)
		results = readPublished(ctx, t, writeTo.Results, want)
		descriptions = readPublished(ctx, t, writeTo.Events, want)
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
			checkOwnIDs(t, topic.first[:want], topic.second[:want])
		})
	}
}

// checkOwnIDs checks that every delivery of two runs carries an event_id
// of its own, a UUID v7, and an occurred_at.
func checkOwnIDs(t *testing.T, first, second []published) {
	t.Helper()
	ids := map[string]bool{}
	for i := range first {
		for _, read := range []published{first[i], second[i]} {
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
}

// liveAtStart returns the markets of the matches the configuration's
// scenario starts with, by match: those it describes at its first step. A
// run shorter than an event's life still carries all of them when it
// stops.
func liveAtStart(t *testing.T, cfg Config) map[string][]string {
	t.Helper()
	params, err := cfg.params()
	if err != nil {
		t.Fatal(err)
	}
	live := map[string][]string{}
	for _, r := range scenario.New(cfg.Seed, params, cfg.topicsOrStand()).Next() {
		if described, is := r.Event.(*feedv1.EventDescribed); is {
			for _, market := range described.GetMarkets() {
				live[r.Key] = append(live[r.Key], market.GetMarketId())
			}
		}
	}
	return live
}

// A run that stops reports the result of every market it was carrying.
// line-service suspends a match the feed goes quiet about and forgets a
// market only when its result comes: a match left without a result would
// stay in the line for ever, and every run would add more.
func TestFinish_endsLiveEvents(t *testing.T) {
	ctx := testContext(t)
	writeTo := newTopics(ctx, t)
	cfg := standConfig(t, 77, 100, writeTo)
	cfg.Events, cfg.Markets, cfg.Selections = 3, 2, 2
	// The life of .env.example is far longer than this run: no event ends
	// while the slots run, so every result in the topic is one of the stop.
	feed := startPublisher(t, cfg)

	// The run has begun once its first updates are in the topic.
	readPublished(ctx, t, writeTo.Odds, 3)
	feed.stop(t)

	live := liveAtStart(t, cfg)
	want := map[string]bool{}
	for match, markets := range live {
		for _, market := range markets {
			want[match+"/"+market] = true
		}
	}
	if len(want) != cfg.Events*cfg.Markets {
		t.Fatalf("%d markets were live at the stop, want %d", len(want), cfg.Events*cfg.Markets)
	}
	if total := recordsIn(ctx, t, writeTo.Results); total != len(want) {
		t.Fatalf("%s holds %d results, want %d, one for every market that was live; the log of the publisher: %s",
			writeTo.Results, total, len(want), feed.log.String())
	}
	if published := testutil.ToFloat64(feed.publisher.published.WithLabelValues(writeTo.Results)); published != float64(len(want)) {
		t.Errorf("feed_published_total{topic=%q} = %v, want %d", writeTo.Results, published, len(want))
	}
	checkStopResults(ctx, t, writeTo.Results, want, cfg.Selections)
	checkStopDescriptions(ctx, t, writeTo.Events, live)

	// Nothing of the feed follows those results: the last update of odds
	// was handed to Kafka before the first of them.
	_, lastOdds := spanOf(readRecords(ctx, t, writeTo.Odds, recordsIn(ctx, t, writeTo.Odds)))
	firstResult, _ := spanOf(readRecords(ctx, t, writeTo.Results, cfg.Events*cfg.Markets))
	if lastOdds.After(firstResult) {
		t.Errorf("an update of odds was published %s after the results of the stop", lastOdds.Sub(firstResult))
	}
}

// checkStopResults checks that the topic holds a first version of the
// result of every market in want, once each and with every selection, and
// no other.
func checkStopResults(ctx context.Context, t *testing.T, topic string, want map[string]bool, selections int) {
	t.Helper()
	for _, read := range readPublished(ctx, t, topic, len(want)) {
		result, is := read.record.Event.(*feedv1.ResultReported)
		if !is {
			t.Fatalf("%s holds a %T", topic, read.record.Event)
		}
		market := result.GetEventId() + "/" + result.GetMarketId()
		if !want[market] {
			t.Errorf("%s holds the result of %s, which was not live at the stop, or holds it twice", topic, market)
		}
		delete(want, market)
		if version := result.GetEnvelope().GetEntityVersion(); version != 1 {
			t.Errorf("the result of %s has the version %d, want 1", market, version)
		}
		if len(result.GetResults()) != selections {
			t.Errorf("the result of %s reports %d selections, want %d", market, len(result.GetResults()), selections)
		}
	}
	if len(want) != 0 {
		t.Errorf("%d markets that were live got no result: %v", len(want), want)
	}
}

// checkStopDescriptions checks that every match that was live is described
// as over, and then taken out of the compacted topic of the descriptions.
func checkStopDescriptions(ctx context.Context, t *testing.T, topic string, live map[string][]string) {
	t.Helper()
	last := map[string][]published{}
	for _, read := range readPublished(ctx, t, topic, recordsIn(ctx, t, topic)) {
		last[read.record.Key] = append(last[read.record.Key], read)
	}
	for match := range live {
		read := last[match]
		if len(read) < 3 {
			t.Errorf("the match %s has %d messages in %s, want a description as it came, one as it ended and a tombstone", match, len(read), topic)
			continue
		}
		over, tombstone := read[len(read)-2].record, read[len(read)-1].record
		described, is := over.Event.(*feedv1.EventDescribed)
		if !is || described.GetState() != commonv1.EventState_EVENT_STATE_FINISHED || tombstone.Event != nil {
			t.Errorf("the match %s ends its messages with %s and %s, want a description of the state FINISHED and a tombstone",
				match, describe(over), describe(tombstone))
		}
	}
}

// A send the brokers confirmed only in part loses nothing and reorders
// nothing: what was not confirmed goes first in the next slot, which takes
// that many fewer new steps. Only the confirmed messages are counted.
func TestSlot_tailFirst(t *testing.T) {
	fake := &fakeProducer{err: errors.New("the broker is silent")}
	// One step a slot: the quota of a slot is then exactly one step, and a
	// tail of one message leaves no room for a new one.
	p := newTestPublisher(t, 31, fake, slotsPerSecond)

	ctx := context.Background()
	var send *sendError
	if err := p.slot(ctx); !errors.As(err, &send) || send.sent != 0 || send.of != len(fake.batches[0]) {
		t.Fatalf("the first slot = %v, want the send of its messages, none confirmed", err)
	}
	if len(fake.batches) != 1 || len(fake.batches[0]) == 0 {
		t.Fatalf("the first slot sent %d batches, want one that is not empty", len(fake.batches))
	}
	if published := testutil.ToFloat64(p.published.WithLabelValues(testTopics.Odds)); published != 0 {
		t.Errorf("feed_published_total{topic=%q} = %v after a send nothing was confirmed of, want 0", testTopics.Odds, published)
	}

	// The second slot sends the tail again, and only the tail.
	fake.err = nil
	if err := p.slot(ctx); err != nil {
		t.Fatal(err)
	}
	if len(fake.batches) != 2 {
		t.Fatalf("the second slot sent %d batches in all, want two", len(fake.batches))
	}
	if !sameBatch(fake.batches[0], fake.batches[1]) {
		t.Fatalf("the second slot sent %d messages, want the %d of the first one again",
			len(fake.batches[1]), len(fake.batches[0]))
	}
	if published := testutil.ToFloat64(p.published.WithLabelValues(testTopics.Odds)); published != 1 {
		t.Errorf("feed_published_total{topic=%q} = %v after the tail was confirmed, want 1", testTopics.Odds, published)
	}

	// With nothing left over, the next slot takes a new step.
	if err := p.slot(ctx); err != nil {
		t.Fatal(err)
	}
	if len(fake.batches) != 3 {
		t.Fatalf("the third slot sent %d batches in all, want three", len(fake.batches))
	}
	if sameBatch(fake.batches[1], fake.batches[2]) {
		t.Error("the third slot sent the messages of the second one again, want new ones")
	}
}

// The pacing: a slot the publisher missed, because a send ran late and the
// ticker dropped its ticks, is a shortfall of the run and not a burst. Here
// the publisher sends one slot, then nothing for 300 ms, thirty slots, then
// one slot again: what the second sends is the quota of one slot, not of
// thirty-one, whether it looks at the clock or not, and in one batch or in
// many.
func TestSlot_noCatchUp(t *testing.T) {
	fake := &countingProducer{odds: testTopics.Odds, sent: make(chan struct{}, 1)}
	// Five steps a slot: five updates of odds, and the results of the
	// events that end at them.
	const rate = 500
	p := newTestPublisher(t, 17, fake, rate)

	ctx := context.Background()
	if err := p.slot(ctx); err != nil {
		t.Fatal(err)
	}
	fake.waitFor(t, 1)
	if got := fake.updatesFrom(0); got != rate/slotsPerSecond {
		t.Fatalf("the first slot sent %d updates of odds, want %d", got, rate/slotsPerSecond)
	}
	time.Sleep(30 * slotInterval)
	if err := p.slot(ctx); err != nil {
		t.Fatal(err)
	}
	fake.waitFor(t, 2)
	// Whatever a catch-up would send is sent at once: the producer answers
	// at once.
	time.Sleep(100 * time.Millisecond)
	if got := fake.updatesFrom(1); got != rate/slotsPerSecond {
		t.Errorf("after thirty missed slots the publisher sent %d updates of odds, want the %d of one slot: missed slots are not caught up", got, rate/slotsPerSecond)
	}
}

// The rate's arithmetic, without Kafka and without the clock: every tick is
// a slot, and N slots send exactly floor(N × rate / slotsPerSecond) updates
// of odds, a rate that is not a multiple of a second's slots included.
// Every slot sends what the slot before left unconfirmed first, then
// exactly the new steps its quota leaves room for: max(0, due − the
// messages left), due by acc += rate, due = acc / slotsPerSecond, acc %=
// slotsPerSecond. A step is one update of odds. The rate against a real
// broker is TestPublisher_holdsRate's.
func TestSlot_quota(t *testing.T) {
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
			broker := &tailingProducer{odds: testTopics.Odds, keep: tt.keep}
			p := newTestPublisher(t, 17, broker, tt.rate)

			// The broker that leaves a tail fails the send of it, which
			// the next slot sends again.
			for range slots {
				if err := p.slot(context.Background()); err != nil && tt.keep == 0 {
					t.Fatal(err)
				}
			}
			checkQuota(t, broker.batches(), tt.rate, slots)
			if tt.keep > 0 {
				return
			}
			if want := slots * tt.rate / slotsPerSecond; broker.confirmedUpdates() != want {
				t.Errorf("%d slots at the rate %d sent %d updates of odds, want %d", slots, tt.rate, broker.confirmedUpdates(), want)
			}
		})
	}
}

// checkQuota checks the batches of slots at the rate: a slot that owes no
// step and has nothing left over sends no batch, and every other slot sends
// one, with the new steps its quota leaves room for after what the slot
// before left.
func checkQuota(t *testing.T, batches []sentBatch, rate, slots int) {
	t.Helper()
	acc, left, next := 0, 0, 0
	for slot := range slots {
		acc += rate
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
}

// The publisher writes a tombstone as a message without a value, and a
// match's start as the time of its kick-off step at the rate:
// origin + step / rate.
func TestMessageOf_startAndTombstone(t *testing.T) {
	const rate = 400
	p := newTestPublisher(t, 9, &fakeProducer{}, rate)
	p.origin = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	described, tombstone := describedAndTombstone(t, p.scenario)
	message, err := p.messageOf(described)
	if err != nil {
		t.Fatal(err)
	}
	if message.Topic != testTopics.Events || message.Key != described.Key || message.EventType != descriptionEventType {
		t.Fatalf("the description went out as %s %s %s", message.Topic, message.Key, message.EventType)
	}
	got := &feedv1.EventDescribed{}
	if err := proto.Unmarshal(message.Payload, got); err != nil {
		t.Fatal(err)
	}
	want := p.origin.Add(time.Duration(described.Kickoff) * time.Second / rate)
	if !got.GetStartsAt().AsTime().Equal(want) {
		t.Errorf("starts_at = %s, want %s: the kick-off step %d at %d steps a second", got.GetStartsAt().AsTime(), want, described.Kickoff, rate)
	}
	if got.GetEnvelope().GetEventId() == "" || got.GetEnvelope().GetOccurredAt() == nil {
		t.Errorf("the envelope of the description is %v, want an event_id and an occurred_at", got.GetEnvelope())
	}

	gone, err := p.messageOf(tombstone)
	if err != nil {
		t.Fatal(err)
	}
	if gone.Payload != nil || gone.Key != tombstone.Key || gone.EventType != descriptionEventType || gone.Topic != testTopics.Events {
		t.Errorf("the tombstone went out as %+v, want the key of the match, the type of a description and no value", gone)
	}

	// A step far into a long run at the highest rate does not overflow.
	p.rate = maxRate
	if late := p.timeOfStep(30 * 24 * 3600 * maxRate); !late.Equal(p.origin.Add(30 * 24 * time.Hour)) {
		t.Errorf("the step of thirty days at %d a second is at %s", maxRate, late)
	}
}

// describedAndTombstone returns the first description and the first
// tombstone of the scenario's next two steps: the first step describes
// every match it starts with, and the second ends the first match.
func describedAndTombstone(t *testing.T, s *scenario.Scenario) (described, tombstone scenario.Record) {
	t.Helper()
	var hasDescription, hasTombstone bool
	for _, r := range slices.Concat(s.Next(), s.Next()) {
		switch {
		case r.EventType != descriptionEventType:
		case r.Event != nil && !hasDescription:
			described, hasDescription = r, true
		case r.Event == nil && !hasTombstone:
			tombstone, hasTombstone = r, true
		}
	}
	if !hasDescription || !hasTombstone {
		t.Fatalf("two steps made a description: %t, a tombstone: %t; want both", hasDescription, hasTombstone)
	}
	return described, tombstone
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
