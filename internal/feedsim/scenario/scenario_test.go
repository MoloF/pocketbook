package scenario

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// standTopics are the stand's topics of the feed.
func standTopics() Topics {
	return Topics{Odds: "feed.odds", Results: "feed.results", Events: "feed.events"}
}

// testParams are the parameters the generator tests start from:
// .env.example's, with the durations already in steps at one step a second.
// A test that needs other numbers changes the copy it gets.
func testParams() Params {
	return Params{
		Events:      50,
		Markets:     5,
		Selections:  2,
		Lifetime:    120,
		Silence:     20,
		SilentParts: 1000,
		RepeatParts: 500,
		StaleParts:  500,
		RawOddsMin:  110,
		RawOddsMax:  800,
	}
}

// stepsOf makes the given number of steps of a scenario and returns their
// records, one after another.
func stepsOf(s *Scenario, steps int) []Record {
	var records []Record
	for range steps {
		records = append(records, s.Next()...)
	}
	return records
}

// withoutDescriptions leaves out the matches' descriptions and their
// tombstones: a step's odds and results are what the tests of odds and
// results look at.
func withoutDescriptions(records []Record) []Record {
	return slices.DeleteFunc(slices.Clone(records), func(r Record) bool { return r.EventType == descriptionEventType })
}

// sameMessage tells whether two records carry the same message: the key,
// the type, the event and a description's kick-off. The topic is left out:
// two runs of one test may write to topics of their own.
func sameMessage(a, b Record) bool {
	return a.Key == b.Key && a.EventType == b.EventType && a.Kickoff == b.Kickoff && proto.Equal(a.Event, b.Event)
}

// describe names a record in a failure message.
func describe(r Record) string {
	return fmt.Sprintf("%s %s key=%s %v", r.Topic, r.EventType, r.Key, r.Event)
}

// The same seed gives the same feed, message for message, and another seed
// another feed. The envelope's event_id and occurred_at are not in a record
// at all: the publisher adds them from the clock.
func TestScenario_reproducible(t *testing.T) {
	const steps = 400
	p := testParams()
	// A life short enough for results and replacements to fall into the
	// stretch that is compared.
	p.Lifetime = 100

	first := stepsOf(New(7, p, standTopics()), steps)
	second := stepsOf(New(7, p, standTopics()), steps)
	if len(first) != len(second) {
		t.Fatalf("two runs of the seed 7 made %d and %d messages in %d steps", len(first), len(second), steps)
	}
	if len(first) <= steps {
		t.Fatalf("%d steps made %d messages, want more than one each: no event ended", steps, len(first))
	}
	for i := range first {
		if !sameMessage(first[i], second[i]) || first[i].Topic != second[i].Topic {
			t.Fatalf("message %d of two runs of the seed 7 differs:\n%s\n%s", i, describe(first[i]), describe(second[i]))
		}
	}

	t.Run("another seed gives another feed", func(t *testing.T) {
		other := stepsOf(New(8, p, standTopics()), steps)
		same := len(other) == len(first)
		for i := 0; same && i < len(first); i++ {
			same = sameMessage(first[i], other[i])
		}
		if same {
			t.Error("the seeds 7 and 8 give the same feed")
		}
	})
}

// kindOf checks that message i goes to its type's topic, under its type's
// event-type and its match's key, and names what it is.
func kindOf(t *testing.T, i int, r Record, writeTo Topics) string {
	t.Helper()
	var kind, topic, eventType, match string
	switch event := r.Event.(type) {
	case nil:
		kind, topic, eventType, match = "tombstone", writeTo.Events, "pocketbook.feed.v1.EventDescribed", r.Key
	case *feedv1.EventDescribed:
		kind, topic, eventType, match = "description", writeTo.Events, "pocketbook.feed.v1.EventDescribed", event.GetEventId()
	case *feedv1.OddsReceived:
		kind, topic, eventType, match = "odds", writeTo.Odds, "pocketbook.feed.v1.OddsReceived", event.GetEventId()
	case *feedv1.ResultReported:
		kind, topic, eventType, match = "result", writeTo.Results, "pocketbook.feed.v1.ResultReported", event.GetEventId()
	default:
		t.Fatalf("message %d is a %T, which the feed does not publish", i, r.Event)
	}
	if r.Topic != topic || r.EventType != eventType || r.Key == "" || r.Key != match {
		t.Fatalf("message %d: %s", i, describe(r))
	}
	return kind
}

// Every message says which match it is about in its key, and which message
// it is in its event type: that is what the three topics are read by. A
// description's tombstone has no event, and a description's type.
func TestNext_keysByMatch(t *testing.T) {
	p := testParams()
	p.Lifetime = 20
	writeTo := Topics{Odds: "odds-of-the-test", Results: "results-of-the-test", Events: "events-of-the-test"}

	kinds := map[string]int{}
	for i, r := range stepsOf(New(3, p, writeTo), 200) {
		kinds[kindOf(t, i, r, writeTo)]++
	}
	if kinds["odds"] != 200 || kinds["result"] == 0 || kinds["description"] == 0 || kinds["tombstone"] == 0 {
		t.Errorf("200 steps made %d updates of odds, %d results, %d descriptions and %d tombstones, want 200 updates and some of the rest",
			kinds["odds"], kinds["result"], kinds["description"], kinds["tombstone"])
	}
}

// The ends of the events are staggered: the initial events end one after
// another over the first lifetime, and every replacement a lifetime later.
// An event that ended is gone from the feed.
func TestNext_endsOneAfterAnother(t *testing.T) {
	// Four events of two markets, a life of eight steps: the initial events
	// end at the steps 2, 4, 6 and 8, their replacements at 10, 12, 14, 16.
	p := Params{Events: 4, Markets: 2, Selections: 2, Lifetime: 8, Silence: 2, RawOddsMin: 110, RawOddsMax: 800}
	tests := []struct {
		step        int
		wantResults int
	}{
		{step: 1, wantResults: 0},
		{step: 2, wantResults: 2},
		{step: 3, wantResults: 0},
		{step: 4, wantResults: 2},
		{step: 5, wantResults: 0},
		{step: 6, wantResults: 2},
		{step: 7, wantResults: 0},
		{step: 8, wantResults: 2},
		{step: 9, wantResults: 0},
		{step: 10, wantResults: 2},
		{step: 11, wantResults: 0},
		{step: 12, wantResults: 2},
		{step: 13, wantResults: 0},
		{step: 14, wantResults: 2},
		{step: 15, wantResults: 0},
		{step: 16, wantResults: 2},
	}
	s := New(1, p, standTopics())
	ended := map[string]int{}

	for _, tt := range tests {
		records := s.Next()
		var results int
		for _, r := range records {
			endedAt, gone := ended[r.Key]
			// The last description of a match and its tombstone follow its
			// results in the step it ends at; nothing else does.
			lastWords := r.EventType == descriptionEventType && endedAt == tt.step
			if _, is := r.Event.(*feedv1.ResultReported); is {
				results++
				ended[r.Key] = tt.step
			} else if gone && !lastWords {
				t.Errorf("step %d: the match %s was updated after it ended at the step %d", tt.step, r.Key, endedAt)
			}
		}
		if results != tt.wantResults {
			t.Errorf("step %d: %d results, want %d", tt.step, results, tt.wantResults)
		}
	}
}

// checkEndedEvent checks the results one event reported at a step: one per
// market, each version 1, with one winner or every selection void. It
// returns how many of them were void.
func checkEndedEvent(t *testing.T, step int, eventID string, results []*feedv1.ResultReported, p Params) (void int) {
	t.Helper()
	if len(results) != p.Markets {
		t.Fatalf("step %d: the match %s reported %d results, want one per market, %d", step, eventID, len(results), p.Markets)
	}
	ids := map[string]bool{}
	for _, result := range results {
		if version := result.GetEnvelope().GetEntityVersion(); version != 1 {
			t.Errorf("step %d: the result of %s/%s has the version %d, want 1", step, eventID, result.GetMarketId(), version)
		}
		if ids[result.GetMarketId()] {
			t.Errorf("step %d: the match %s reported the market %s twice", step, eventID, result.GetMarketId())
		}
		ids[result.GetMarketId()] = true

		outcomes := map[commonv1.Outcome]int{}
		for _, selection := range result.GetResults() {
			outcomes[selection.GetOutcome()]++
		}
		switch {
		case outcomes[commonv1.Outcome_OUTCOME_VOID] == p.Selections:
			void++
		case outcomes[commonv1.Outcome_OUTCOME_WIN] == 1 && outcomes[commonv1.Outcome_OUTCOME_LOSE] == p.Selections-1:
		default:
			t.Errorf("step %d: the result of %s/%s is %v, want one winner or every selection void", step, eventID, result.GetMarketId(), outcomes)
		}
	}
	return void
}

// An event that ends reports the result of every one of its markets: one
// message each, the first version of that result, with one winner, or every
// selection void.
func TestNext_resultsOfEndedEvent(t *testing.T) {
	p := Params{Events: 3, Markets: 4, Selections: 3, Lifetime: 30, Silence: 2, RawOddsMin: 110, RawOddsMax: 800}
	s := New(17, p, standTopics())

	var markets, void int
	for step := 1; step <= 1000; step++ {
		// The results of one step belong to the events that ended at it:
		// each has to report every market once.
		perEvent := map[string][]*feedv1.ResultReported{}
		for _, r := range s.Next() {
			if result, is := r.Event.(*feedv1.ResultReported); is {
				perEvent[r.Key] = append(perEvent[r.Key], result)
			}
		}
		for eventID, results := range perEvent {
			markets += len(results)
			void += checkEndedEvent(t, step, eventID, results, p)
		}
	}

	// Void is the rare case, 2 % of the markets: it has to happen, and it
	// must not be what usually happens.
	if void == 0 || void > markets/10 {
		t.Errorf("%d of %d markets were void, want a few of them", void, markets)
	}
}

// The feed says nothing about an event during its silent window: the
// round-robin skips it for exactly those steps, and takes it again after.
func TestPick_skipsSilentEvent(t *testing.T) {
	// Two events, both silent for five steps of their sixty: the first end
	// is at the step 30, so within the steps below no event is replaced and
	// the two windows stay the ones the scenario started with.
	p := Params{Events: 2, Markets: 1, Selections: 1, Lifetime: 60, Silence: 5, SilentParts: shareScale, RawOddsMin: 110, RawOddsMax: 800}
	const steps = 29
	s := New(5, p, standTopics())

	slots := map[string]int{}
	for slot, event := range s.live {
		slots[event.id] = slot
		if event.silentFrom == 0 {
			t.Fatalf("the event in the slot %d has no silent window: the test checks nothing", slot)
		}
	}
	silent := slices.Clone(s.live)

	// The slot the round-robin is expected to take: the first one from the
	// cursor the feed is not silent about, and the cursor itself when it is
	// silent about both.
	cursor := 0
	for step := 1; step <= steps; step++ {
		want := cursor
		for i := range silent {
			slot := (cursor + i) % len(silent)
			if !silent[slot].silentAt(step) {
				want = slot
				break
			}
		}

		records := s.Next()
		got, known := slots[records[0].Key]
		if !known {
			t.Fatalf("step %d: the update is about the match %s, which is not one of the two events", step, records[0].Key)
		}
		if got != want {
			t.Fatalf("step %d: the update is about the event in the slot %d, want the slot %d (windows %d-%d and %d-%d)",
				step, got, want, silent[0].silentFrom, silent[0].silentTo, silent[1].silentFrom, silent[1].silentTo)
		}
		cursor = (want + 1) % len(silent)
	}
}

// A silent window lies inside its event's life and ends before the event
// does, whatever the configuration's silence is.
func TestSilentWindow_fitsLife(t *testing.T) {
	tests := []struct {
		name                      string
		silence, lifetime, events int
		silentParts               int
		wantWindow                bool
	}{
		{name: "a silence that fits", silence: 5, lifetime: 100, events: 10, silentParts: shareScale, wantWindow: true},
		{name: "a silence longer than half a life is cut to half", silence: 1000, lifetime: 100, events: 10, silentParts: shareScale, wantWindow: true},
		{name: "a silence of no steps gives no window", silence: 0, lifetime: 100, events: 5, silentParts: shareScale},
		{name: "an event of one step gets no window", silence: 5, lifetime: 1, events: 5, silentParts: shareScale},
		{name: "no silent share: no event is silent", silence: 5, lifetime: 100, events: 10, silentParts: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Params{
				Events: tt.events, Markets: 1, Selections: 1,
				Lifetime: tt.lifetime, Silence: tt.silence, SilentParts: tt.silentParts,
				RawOddsMin: 110, RawOddsMax: 800,
			}
			s := New(23, p, standTopics())
			for slot, event := range s.live {
				// The initial events were made at the step 0, so their life
				// is the step they end at.
				life := event.endStep
				wantLength := min(tt.silence, life/2)
				if !tt.wantWindow {
					wantLength = 0
				}
				length := 0
				if event.silentFrom > 0 {
					length = event.silentTo - event.silentFrom + 1
				}
				if length != wantLength {
					t.Errorf("the window of the event in the slot %d is %d steps (%d-%d), want %d of a life of %d",
						slot, length, event.silentFrom, event.silentTo, wantLength, life)
				}
				if length > 0 && (event.silentFrom < 1 || event.silentTo >= event.endStep) {
					t.Errorf("the window of the event in the slot %d is %d-%d, want it inside the steps 1-%d and over before the end",
						slot, event.silentFrom, event.silentTo, event.endStep)
				}
			}
		})
	}
}

// A selection's versions start at 1 and grow by one, unless the roll sends
// the last message again or an older version.
func TestOdds_versions(t *testing.T) {
	tests := []struct {
		name                    string
		repeatParts, staleParts int
		wantVersions            []int64
		// wantIdentical: every message after the first is the first again.
		wantIdentical bool
	}{
		{
			name:         "no repeats and no stale updates: the next version every time",
			wantVersions: []int64{1, 2, 3, 4, 5, 6},
		},
		{
			name:          "every update repeats the last message",
			repeatParts:   shareScale,
			wantVersions:  []int64{1, 1, 1, 1, 1, 1},
			wantIdentical: true,
		},
		{
			// A stale update needs a version to go back from: the first two
			// steps are the ordinary ones, and from the third on the feed
			// sends the version before the current one, which stays 2.
			name:         "every update that can be stale is",
			staleParts:   shareScale,
			wantVersions: []int64{1, 2, 1, 1, 1, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// One event of one selection: every step is about it. Its life
			// is longer than the steps below, so nothing ends.
			p := Params{
				Events: 1, Markets: 1, Selections: 1, Lifetime: 100, Silence: 2,
				RepeatParts: tt.repeatParts, StaleParts: tt.staleParts,
				RawOddsMin: 110, RawOddsMax: 800,
			}
			s := New(11, p, standTopics())

			records := make([]Record, 0, len(tt.wantVersions))
			versions := make([]int64, 0, len(tt.wantVersions))
			for range tt.wantVersions {
				step := withoutDescriptions(s.Next())
				if len(step) != 1 {
					t.Fatalf("a step made %d messages, want one update of odds and nothing else", len(step))
				}
				records = append(records, step[0])
				versions = append(versions, step[0].Event.GetEnvelope().GetEntityVersion())
			}
			if !slices.Equal(versions, tt.wantVersions) {
				t.Errorf("the versions are %v, want %v", versions, tt.wantVersions)
			}
			for i, r := range records[1:] {
				if same := sameMessage(records[0], r); same != tt.wantIdentical {
					t.Errorf("message %d is the first one again: %t, want %t\n%s\n%s", i+2, same, tt.wantIdentical, describe(records[0]), describe(r))
				}
			}
		})
	}
}

// Raw odds are a decimal string with two decimals, inside the parameters'
// bounds: the feed holds them in hundredths and never as a float.
func TestRawOdds_decimalStrings(t *testing.T) {
	p := testParams()
	p.RawOddsMin, p.RawOddsMax = 110, 800
	seen := map[string]bool{}

	for _, r := range stepsOf(New(13, p, standTopics()), 500) {
		odds, is := r.Event.(*feedv1.OddsReceived)
		if !is {
			continue
		}
		text := odds.GetRawOdds()
		if seen[text] {
			continue
		}
		seen[text] = true

		integer, fraction, hasPoint := strings.Cut(text, ".")
		if !hasPoint || len(fraction) != 2 || !isDigits(integer) || !isDigits(fraction) {
			t.Fatalf("the raw odds %q are not a decimal number with two decimals", text)
		}
		units, _ := strconv.Atoi(integer)
		hundredths, _ := strconv.Atoi(fraction)
		if value := units*OddsScale + hundredths; value < p.RawOddsMin || value > p.RawOddsMax {
			t.Errorf("the raw odds %q are %d hundredths, want between %d and %d", text, value, p.RawOddsMin, p.RawOddsMax)
		}
	}
	if len(seen) < 2 {
		t.Errorf("500 steps gave %d different odds, want many: the odds are drawn for every update", len(seen))
	}
}

// resultOf names a version of a market's result in the tests of the
// corrections.
type resultOf struct {
	step     int
	key      string
	topic    string
	outcomes []commonv1.Outcome
}

// versionsOfResults makes the steps of a scenario and returns the results it
// published, by market and by version.
func versionsOfResults(t *testing.T, s *Scenario, steps int) map[string]map[int64]resultOf {
	t.Helper()
	versions := map[string]map[int64]resultOf{}
	for step := 1; step <= steps; step++ {
		for _, r := range s.Next() {
			result, is := r.Event.(*feedv1.ResultReported)
			if !is {
				continue
			}
			version := result.GetEnvelope().GetEntityVersion()
			if versions[result.GetMarketId()] == nil {
				versions[result.GetMarketId()] = map[int64]resultOf{}
			}
			if _, twice := versions[result.GetMarketId()][version]; twice {
				t.Fatalf("step %d: the market %s got version %d twice", step, result.GetMarketId(), version)
			}
			if r.Key != result.GetEventId() {
				t.Fatalf("step %d: the result of %s has the key %s, want its match %s", step, result.GetMarketId(), r.Key, result.GetEventId())
			}
			var outcomes []commonv1.Outcome
			for _, selection := range result.GetResults() {
				outcomes = append(outcomes, selection.GetOutcome())
			}
			versions[result.GetMarketId()][version] = resultOf{step: step, key: r.Key, topic: r.Topic, outcomes: outcomes}
		}
	}
	return versions
}

// checkCorrection checks a market's versions of its result: version 1 is
// there, and version 2, when there is one, comes delay steps later under
// the same key in the same topic with another outcome that is a result. It
// tells whether the market's correction was due within the steps, and
// whether it came.
func checkCorrection(t *testing.T, market string, of map[int64]resultOf, delay, steps int) (due, corrected bool) {
	t.Helper()
	first, hasFirst := of[1]
	second, hasSecond := of[2]
	if !hasFirst {
		t.Fatalf("the market %s got version 2 without version 1", market)
	}
	if len(of) > 2 {
		t.Errorf("the market %s got %d versions, want 2 at the most", market, len(of))
	}
	// A correction drawn near the end is still due.
	if first.step+delay > steps {
		return false, false
	}
	if !hasSecond {
		return true, false
	}
	if second.step != first.step+delay || second.key != first.key || second.topic != first.topic {
		t.Errorf("the market %s: version 1 at step %d, version 2 at step %d under key %s in %s; want it %d steps later under %s in %s",
			market, first.step, second.step, second.key, second.topic, delay, first.key, first.topic)
	}
	if slices.Equal(first.outcomes, second.outcomes) {
		t.Errorf("the market %s: version 2 has the outcomes of version 1, %v", market, first.outcomes)
	}
	if !isResult(second.outcomes) {
		t.Errorf("the market %s: version 2 is %v, want one winner or every selection void", market, second.outcomes)
	}
	return true, true
}

// A share of the markets gets a second version of its result
// FEED_RESULT_CORRECTION_DELAY after the first, with another outcome, under
// the same key and in the same topic. With no share the feed corrects
// nothing; with all of it, every market once.
func TestResults_correctedShare(t *testing.T) {
	const (
		steps = 1000
		delay = 7
	)
	tests := []struct {
		name       string
		selections int
		parts      int
		// wantShare is what share of the markets has to be corrected:
		// "none", "some" or "all".
		wantShare string
	}{
		{name: "no share", selections: 3, parts: 0, wantShare: "none"},
		{name: "half", selections: 3, parts: shareScale / 2, wantShare: "some"},
		{name: "all", selections: 3, parts: shareScale, wantShare: "all"},
		{name: "all, markets of one selection", selections: 1, parts: shareScale, wantShare: "all"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Params{Events: 3, Markets: 4, Selections: tt.selections, Lifetime: 30, Silence: 2, RawOddsMin: 110, RawOddsMax: 800,
				CorrectionParts: tt.parts, CorrectionDelay: delay}
			versions := versionsOfResults(t, New(17, p, standTopics()), steps)

			var settled, corrected int
			for market, of := range versions {
				due, came := checkCorrection(t, market, of, delay, steps)
				if due {
					settled++
				}
				if came {
					corrected++
				}
			}
			switch {
			case settled == 0:
				t.Fatal("no market got its result")
			case tt.wantShare == "none" && corrected != 0,
				tt.wantShare == "all" && corrected != settled,
				tt.wantShare == "some" && (corrected == 0 || corrected == settled):
				t.Errorf("%d of %d markets were corrected, want %s", corrected, settled, tt.wantShare)
			}
		})
	}
}

// isResult tells whether a market's outcomes are a result: one winner and
// the rest lost, or every selection void.
func isResult(outcomes []commonv1.Outcome) bool {
	count := map[commonv1.Outcome]int{}
	for _, outcome := range outcomes {
		count[outcome]++
	}
	return count[commonv1.Outcome_OUTCOME_VOID] == len(outcomes) ||
		(count[commonv1.Outcome_OUTCOME_WIN] == 1 && count[commonv1.Outcome_OUTCOME_LOSE] == len(outcomes)-1)
}

// The corrections are part of a seed's feed: two runs make the same ones. A
// run that stops publishes the corrections still due after the results of
// its live events, those of the live events included, and owes nothing
// more.
func TestEndAll_corrections(t *testing.T) {
	p := testParams()
	p.Lifetime, p.CorrectionParts, p.CorrectionDelay = 100, shareScale, 500

	first := stepsOf(New(7, p, standTopics()), 400)
	second := stepsOf(New(7, p, standTopics()), 400)
	if len(first) != len(second) {
		t.Fatalf("two runs of the seed 7 made %d and %d messages", len(first), len(second))
	}
	for i := range first {
		if !sameMessage(first[i], second[i]) {
			t.Fatalf("message %d of two runs of the seed 7 differs:\n%s\n%s", i, describe(first[i]), describe(second[i]))
		}
	}

	s := New(7, p, standTopics())
	published := map[string]map[int64]bool{}
	note := func(records []Record) {
		for _, r := range records {
			if result, is := r.Event.(*feedv1.ResultReported); is {
				if published[result.GetMarketId()] == nil {
					published[result.GetMarketId()] = map[int64]bool{}
				}
				published[result.GetMarketId()][result.GetEnvelope().GetEntityVersion()] = true
			}
		}
	}
	note(stepsOf(s, 400))
	if len(published) == 0 {
		t.Fatal("no market got its result in 400 steps")
	}
	for market, versions := range published {
		if versions[2] {
			t.Fatalf("the market %s got its correction before its delay of %d steps", market, p.CorrectionDelay)
		}
	}
	note(s.EndAll())
	for market, versions := range published {
		if !versions[1] || !versions[2] {
			t.Errorf("after the stop the market %s has the versions %v, want 1 and 2", market, versions)
		}
	}
	if len(s.corrections) != 0 {
		t.Errorf("%d corrections are still due after the stop, want none", len(s.corrections))
	}
}
