// Package scenario is feed-simulator's domain: the feed of one run, a pure
// function of its seed and its parameters, made step by step: the odds, the
// results and their corrections, and the matches' descriptions. It also
// reads the configuration's numbers the way the feed holds them, as
// integers and never as floats. It is the domain layer: it sends nothing,
// and the publisher paces its steps to Kafka.
//
// The feed's scenario is written in MEC-LINE.
package scenario

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

const (
	// shareScale is what a share of the configuration is held in: parts per
	// 10 000. A share such as "0.05" is then an integer, and the feed has no
	// float in it at all.
	shareScale = 10000
	// OddsScale is what raw odds are held in: hundredths, the two decimals
	// of the decimal string the contract carries.
	OddsScale = 100
	// voidParts is the share of markets whose result is void, 2 %: a result
	// settlement has to handle, rare enough not to shape a run. The feed is
	// the only place that decides it, so it is not a variable.
	voidParts = 200
)

// The full names of the three protobuf messages, which travel in the Kafka
// header event-type; a description's tombstone carries its message's name
// too.
var (
	oddsEventType        = string((&feedv1.OddsReceived{}).ProtoReflect().Descriptor().FullName())
	resultEventType      = string((&feedv1.ResultReported{}).ProtoReflect().Descriptor().FullName())
	descriptionEventType = string((&feedv1.EventDescribed{}).ProtoReflect().Descriptor().FullName())
)

// Params are a scenario's parameters: everything the generator needs
// besides the seed. The service builds them from its variables and checks
// them there: the generator takes them as given.
type Params struct {
	// Events is how many events the feed keeps live, Markets how many
	// markets an event has, Selections how many selections a market has.
	Events, Markets, Selections int
	// Lifetime is how many steps an event lives.
	Lifetime int
	// Silence is how long a silent window is, in steps.
	Silence int
	// SilentParts is the share of events that get a silent window,
	// RepeatParts the share of steps that send their selection's last
	// message again and StaleParts the share that send an older version;
	// each in parts per 10 000.
	SilentParts, RepeatParts, StaleParts int
	// RawOddsMin and RawOddsMax bound the raw odds, in hundredths, both
	// included.
	RawOddsMin, RawOddsMax int
	// CorrectionParts is the share of markets whose result gets a second
	// version, in parts per 10 000, and CorrectionDelay how many steps
	// after the first one it comes, 1 or more.
	CorrectionParts, CorrectionDelay int
}

// Topics are the three topics of the feed.
type Topics struct {
	Odds, Results, Events string
}

// Record is one message of the feed as the generator makes it: where it
// goes, under which key, what it is, and the event itself with its
// envelope's entity_version. The envelope's event_id and occurred_at are
// the publisher's, from the clock.
//
// A record is made for one send and is not kept by the generator: the
// publisher fills those two fields in the event it holds here, and a
// description's match start from Kickoff. A record without an event is a
// tombstone: the feed is done with the match of its key.
type Record struct {
	Topic     string
	Key       string
	EventType string
	Event     Enveloped
	// Kickoff is the step a description's match kicks off at.
	Kickoff int
}

// Enveloped is an event of the feed. Every one of them carries the envelope
// as its first field, and the publisher finishes it.
type Enveloped interface {
	proto.Message
	GetEnvelope() *commonv1.Envelope
}

// Scenario is the feed of one run, a pure function of the seed and the
// parameters: the same pair gives the same steps, message for message, in
// the same order. Only the envelope's event_id and occurred_at differ
// between two runs, because the publisher takes them from the clock.
//
// A step is one selection's update, then the descriptions of matches that
// changed at that step, and the results of an event that ends there, with
// its last description. The feed carries no market status: line-service
// decides the status itself, from the feed's silence and from the market's
// result.
//
// The matches' stories, their names and goals, come from a stream of their
// own, and so does each market's outcome, its winner, its void and whether
// it is corrected: PCG of the seed and the low 64 bits of the market's id.
// So the share of corrections moves nothing else in the feed, and a market
// has one result whether it ends at the end of its life or at a stop.
type Scenario struct {
	params Params
	topics Topics
	// seed seeds the streams of the markets' results, one a market.
	seed    uint64
	rng     *rand.Rand
	stories *rand.Rand
	// stepNo is the number of the last step made, from 1.
	stepNo int
	// live are the events of the feed, one slot per event of the
	// parameters. An event that ends is replaced in its slot at once, so
	// the round-robin below goes on undisturbed.
	live []*liveEvent
	// cursor is the slot the round-robin looks at first.
	cursor int
	// corrections are the second versions of results still to publish, in
	// the order they are due: they all wait the same delay.
	corrections []correction
}

// correction is the second version of a market's result and the step it is
// published at.
type correction struct {
	due    int
	result Record
}

// liveEvent is one match while the feed carries it.
type liveEvent struct {
	id      string
	markets []*liveMarket
	// endStep is the step the event ends at: its results are published then
	// and a new event takes its slot.
	endStep int
	// silentFrom and silentTo bound the one window the feed says nothing
	// about the event in, both steps included; silentFrom is zero when the
	// event has no window. The window silences the odds: the match's
	// descriptions go out all the same.
	silentFrom, silentTo int
	story                *story
}

type liveMarket struct {
	id         string
	selections []*liveSelection
}

// liveSelection is one selection and the last message the feed published
// for it.
type liveSelection struct {
	id string
	// version is that message's entity_version, zero until the first one.
	version int64
	// rawOdds are that message's raw odds, in hundredths.
	rawOdds int
}

// silentAt tells whether the event's window covers the step.
func (e *liveEvent) silentAt(step int) bool {
	return e.silentFrom > 0 && step >= e.silentFrom && step <= e.silentTo
}

// New returns a seed's scenario: the events of the first step, with their
// ends spread over one lifetime.
func New(seed uint64, p Params, t Topics) *Scenario {
	s := &Scenario{
		params: p,
		topics: t,
		seed:   seed,
		// PCG of math/rand/v2: its stream is fixed by the two words it is
		// seeded with, so one FEED_SEED is one feed on every machine. The
		// second word is a constant, because the configuration has one
		// number for the whole stream.
		rng: rand.New(rand.NewPCG(seed, 0)),
		// The same seed with another second word: one more stream of
		// the seed, apart from the first.
		stories: rand.New(rand.NewPCG(seed, 1)),
		live:    make([]*liveEvent, p.Events),
	}
	for k := range s.live {
		// The initial event k ends at (k+1)·L/E, so the feed replaces one
		// event after another instead of all of them at once. At least at
		// step 1: with a lifetime shorter than the number of events,
		// several events share an end step.
		s.live[k] = s.newEvent(0, max(1, (k+1)*p.Lifetime/p.Events))
	}
	return s
}

// Next makes the next step's messages: one OddsReceived, the corrections
// due at this step, and then, slot by slot, the description of a match that
// changed, or the results of an event whose end step this is with its last
// description and its tombstone, the event replaced at once by a new one
// that is described as it comes.
func (s *Scenario) Next() []Record {
	s.stepNo++
	records := []Record{s.odds(s.pick())}
	due := 0
	for due < len(s.corrections) && s.corrections[due].due <= s.stepNo {
		records = append(records, s.corrections[due].result)
		due++
	}
	s.corrections = slices.Delete(s.corrections, 0, due)
	for slot, event := range s.live {
		if event.story.due(s.stepNo) {
			records = append(records, s.description(event, false))
		}
		if event.endStep != s.stepNo {
			continue
		}
		records = append(records, s.results(event)...)
		records = append(records, s.description(event, true), s.tombstone(event))
		s.live[slot] = s.newEvent(s.stepNo, s.stepNo+s.params.Lifetime)
		if s.live[slot].story.due(s.stepNo) {
			records = append(records, s.description(s.live[slot], false))
		}
	}
	return records
}

// EndAll is the result of every market of every event still live, slot by
// slot and market by market: what the feed owes its consumers when a run
// stops.
//
// Without them a match of the run stays in line-service's line for ever:
// the line suspends a match the feed is silent about and forgets a market
// only when its result comes, so every run would leave matches behind and
// the line would grow without a bound.
//
// The corrections still due go out after those results, their own events'
// included, without waiting for their step: a correction the feed has drawn
// is part of its run, and a run that stops owes it as it owes the results.
//
// Every event also gets its last description, over at the stop's step, and
// its tombstone: what the feed owes the compacted topic of the
// descriptions.
//
// It is a scenario's last call: it draws from the stream like a step does,
// so the steps after it would not be the ones of a run that was not
// stopped.
func (s *Scenario) EndAll() []Record {
	// A run that made no step owes nothing: no consumer has heard of its
	// events.
	if s.stepNo == 0 {
		return nil
	}
	records := make([]Record, 0, len(s.live)*(s.params.Markets+2))
	for _, event := range s.live {
		records = append(records, s.results(event)...)
		records = append(records, s.description(event, true), s.tombstone(event))
	}
	for _, c := range s.corrections {
		records = append(records, c.result)
	}
	s.corrections = nil
	return records
}

// pick returns this step's event: the next one the round-robin comes to
// that the feed is not silent about. When every live event is silent the
// one at the cursor is taken all the same, so that a step always has its
// message and the choice stays a function of the seed.
func (s *Scenario) pick() *liveEvent {
	chosen := s.cursor
	for i := range s.live {
		slot := (s.cursor + i) % len(s.live)
		if !s.live[slot].silentAt(s.stepNo) {
			chosen = slot
			break
		}
	}
	s.cursor = (chosen + 1) % len(s.live)
	return s.live[chosen]
}

// odds is one step's OddsReceived: a selection of the event drawn
// uniformly, with the version and the odds the roll gives it.
func (s *Scenario) odds(event *liveEvent) Record {
	market := event.markets[s.rng.IntN(len(event.markets))]
	selection := market.selections[s.rng.IntN(len(market.selections))]

	var version int64
	var raw int
	switch {
	case selection.version >= 2 && s.roll(s.params.StaleParts):
		// An update that reaches the topic late: the version before the
		// current one, with odds of its own. The selection keeps the
		// version it had, so the feed goes on from there.
		version, raw = selection.version-1, s.rawOdds()
	case selection.version >= 1 && s.roll(s.params.RepeatParts):
		// The last message again, field for field: a delivery of the feed
		// that repeats itself.
		version, raw = selection.version, selection.rawOdds
	default:
		version, raw = selection.version+1, s.rawOdds()
		selection.version, selection.rawOdds = version, raw
	}

	return Record{
		Topic:     s.topics.Odds,
		Key:       event.id,
		EventType: oddsEventType,
		Event: &feedv1.OddsReceived{
			// brand_id stays empty: the feed is one for all brands.
			Envelope:    &commonv1.Envelope{EntityVersion: version},
			EventId:     event.id,
			MarketId:    market.id,
			SelectionId: selection.id,
			RawOdds:     oddsString(raw),
		},
	}
}

// results is the result of every market of an event that ends: one
// ResultReported each, version 1 of that result. A share of the markets
// also gets version 2, queued for CorrectionDelay steps later.
func (s *Scenario) results(event *liveEvent) []Record {
	records := make([]Record, 0, len(event.markets))
	for _, market := range event.markets {
		o := s.outcomeOf(market)
		records = append(records, s.result(event, market, 1, o.winner, o.void))
		if !o.corrected {
			continue
		}
		// Another outcome: a void market gets the winner it would have
		// had, and a market with a winner another one, the next selection;
		// a market of one selection has no other winner and is void.
		correctedWinner, correctedVoid := o.winner, false
		if !o.void {
			correctedWinner, correctedVoid = (o.winner+1)%len(market.selections), len(market.selections) == 1
		}
		s.corrections = append(s.corrections, correction{
			due:    s.stepNo + s.params.CorrectionDelay,
			result: s.result(event, market, 2, correctedWinner, correctedVoid),
		})
	}
	return records
}

// outcome is what a market's result says: its winner, or that it is void,
// and whether a second version corrects it.
type outcome struct {
	winner          int
	void, corrected bool
}

// outcomeOf draws a market's outcome from a stream of the market's own,
// seeded with the feed's seed and its id: a function of the market alone,
// whichever step publishes the result. EndAll publishes the results of the
// markets live at the stop early; a simulator started again with the seed
// makes the same markets and publishes their results at their end, and a
// version of a result is final for settlement, so both must say the same.
// Drawn from the feed's stream, an outcome took the place of the stop in
// that stream: version 1 of a market came again with another winner.
func (s *Scenario) outcomeOf(market *liveMarket) outcome {
	id := uuid.MustParse(market.id)
	rng := rand.New(rand.NewPCG(s.seed, binary.BigEndian.Uint64(id[8:])))
	o := outcome{void: roll(rng, voidParts), winner: rng.IntN(len(market.selections))}
	o.corrected = s.params.CorrectionParts > 0 && roll(rng, s.params.CorrectionParts)
	return o
}

// result is a version of a market's result: the winner wins and the other
// selections lose, or every selection is void.
func (s *Scenario) result(event *liveEvent, market *liveMarket, version int64, winner int, void bool) Record {
	results := make([]*feedv1.ResultReported_SelectionResult, len(market.selections))
	for i, selection := range market.selections {
		outcome := commonv1.Outcome_OUTCOME_LOSE
		switch {
		case void:
			outcome = commonv1.Outcome_OUTCOME_VOID
		case i == winner:
			outcome = commonv1.Outcome_OUTCOME_WIN
		}
		results[i] = &feedv1.ResultReported_SelectionResult{SelectionId: selection.id, Outcome: outcome}
	}
	return Record{
		Topic:     s.topics.Results,
		Key:       event.id,
		EventType: resultEventType,
		Event: &feedv1.ResultReported{
			Envelope: &commonv1.Envelope{EntityVersion: version},
			EventId:  event.id,
			MarketId: market.id,
			Results:  results,
		},
	}
}

// newEvent makes a fresh event: new ids, selections with no message yet,
// and the silent window the roll gives it. created is the step the event
// was made at, so that its window starts after it.
func (s *Scenario) newEvent(created, end int) *liveEvent {
	event := &liveEvent{id: s.newID(), endStep: end, markets: make([]*liveMarket, s.params.Markets)}
	for m := range event.markets {
		market := &liveMarket{id: s.newID(), selections: make([]*liveSelection, s.params.Selections)}
		for i := range market.selections {
			market.selections[i] = &liveSelection{id: s.newID()}
		}
		event.markets[m] = market
	}
	if s.roll(s.params.SilentParts) {
		event.silentFrom, event.silentTo = s.silentWindow(created, end)
	}
	event.story = newStory(s.stories, created, end)
	return event
}

// description is the event's description as it stands at this step; with
// finished, the event is over.
func (s *Scenario) description(event *liveEvent, finished bool) Record {
	return Record{
		Topic:     s.topics.Events,
		Key:       event.id,
		EventType: descriptionEventType,
		Event:     event.story.describe(event, s.stepNo, finished),
		Kickoff:   event.story.kickoff,
	}
}

// tombstone takes the description of an event that is over out of the
// compacted topic: a message of its key with no event.
func (s *Scenario) tombstone(event *liveEvent) Record {
	return Record{Topic: s.topics.Events, Key: event.id, EventType: descriptionEventType}
}

// silentWindow is the one window the feed says nothing about an event in,
// both steps included. It lies inside the event's life and ends before its
// last step, so an event is never silent when it ends.
//
// A window never covers more than half a life: a longer silence is cut to
// half the life. An event is then carried for at least half of its life,
// and there is always a step left to put the window at. A life of one step
// gets no window at all.
func (s *Scenario) silentWindow(created, end int) (from, to int) {
	life := end - created
	length := min(s.params.Silence, life/2)
	if length <= 0 {
		return 0, 0
	}
	// The event's first step at the earliest, the last step that still
	// leaves room for the window at the latest.
	from = created + 1 + s.rng.IntN(life-length)
	return from, from + length - 1
}

// roll takes a share of parts per shareScale from the feed's stream: it is
// true that often. It draws one number of the stream whatever the share is.
func (s *Scenario) roll(parts int) bool {
	return roll(s.rng, parts)
}

func roll(rng *rand.Rand, parts int) bool {
	return rng.IntN(shareScale) < parts
}

// rawOdds draws a message's raw odds, in hundredths, uniform between the
// parameters' bounds, both included.
func (s *Scenario) rawOdds() int {
	return s.params.RawOddsMin + s.rng.IntN(s.params.RawOddsMax-s.params.RawOddsMin+1)
}

// newID is an id of the feed: a UUID v4 whose bytes come from the
// scenario's stream, so that a run's ids are the seed's and not the
// machine's.
func (s *Scenario) newID() string {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:8], s.rng.Uint64())
	binary.BigEndian.PutUint64(id[8:], s.rng.Uint64())
	// A random UUID's version and variant (RFC 9562): without them the text
	// would not read back as a UUID v4 everywhere it is parsed.
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return id.String()
}

// oddsString writes odds in hundredths as the contract's decimal string,
// with both its decimals: 185 is "1.85".
func oddsString(hundredths int) string {
	return fmt.Sprintf("%d.%02d", hundredths/OddsScale, hundredths%OddsScale)
}
