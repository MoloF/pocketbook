package feedsim

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// The data file of the scenario reads, and a file the scenario could not
// name a match from is refused: a league of one team has no match, and a
// sport without a minute has no time to put a goal in.
func TestTheDataFileOfNames(t *testing.T) {
	if len(sports) == 0 {
		t.Fatal("names.json gives no sport")
	}
	tests := []struct {
		name, file, wantErr string
	}{
		{name: "not JSON", file: `{`, wantErr: "unexpected end"},
		{name: "no sport", file: `{"sports": []}`, wantErr: "no sport"},
		{name: "a sport without a name", file: `{"sports": [{"periods": 2, "period_minutes": 45, "leagues": [{"name": "L", "teams": ["A", "B"]}]}]}`, wantErr: "without a name"},
		{name: "no period", file: `{"sports": [{"sport": "s", "period_minutes": 45, "leagues": [{"name": "L", "teams": ["A", "B"]}]}]}`, wantErr: "a period of a minute"},
		{name: "no league", file: `{"sports": [{"sport": "s", "periods": 2, "period_minutes": 45}]}`, wantErr: "no league"},
		{name: "a league of one team", file: `{"sports": [{"sport": "s", "periods": 2, "period_minutes": 45, "leagues": [{"name": "L", "teams": ["A"]}]}]}`, wantErr: "two teams"},
		{name: "a team twice", file: `{"sports": [{"sport": "s", "periods": 2, "period_minutes": 45, "leagues": [{"name": "L", "teams": ["A", "B", "A"]}]}]}`, wantErr: "named once"},
		{name: "a team without a name", file: `{"sports": [{"sport": "s", "periods": 2, "period_minutes": 45, "leagues": [{"name": "L", "teams": ["A", ""]}]}]}`, wantErr: "two teams"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := readSports([]byte(tt.file)); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("readSports = %v, want an error about %q", err, tt.wantErr)
			}
		})
	}
}

// The kind of a market and of its selections is a function of the place of
// the market and of the number of its selections: the feed of a seed is the
// same whatever the kinds are.
func TestMarketKinds(t *testing.T) {
	tests := []struct {
		m, n              int
		kind, parameter   string
		wantKinds, params []string
	}{
		{m: 0, n: 2, kind: "total", parameter: "2.5", wantKinds: []string{"over", "under"}, params: []string{"", ""}},
		{m: 1, n: 2, kind: "handicap", parameter: "-1.5", wantKinds: []string{"home", "away"}, params: []string{"-1.5", "+1.5"}},
		{m: 2, n: 2, kind: "total", parameter: "1.5", wantKinds: []string{"over", "under"}, params: []string{"", ""}},
		{m: 3, n: 2, kind: "handicap", parameter: "-0.5", wantKinds: []string{"home", "away"}, params: []string{"-0.5", "+0.5"}},
		{m: 5, n: 2, kind: "handicap", parameter: "+0.5", wantKinds: []string{"home", "away"}, params: []string{"+0.5", "-0.5"}},
		{m: 0, n: 3, kind: "match_result", parameter: "", wantKinds: []string{"home", "draw", "away"}, params: []string{"", "", ""}},
		{m: 1, n: 3, kind: "handicap", parameter: "-1", wantKinds: []string{"home", "draw", "away"}, params: []string{"", "", ""}},
		{m: 0, n: 1, kind: "exact_goals", parameter: "", wantKinds: []string{"goals"}, params: []string{"0+"}},
		{m: 0, n: 4, kind: "exact_goals", parameter: "", wantKinds: []string{"goals", "goals", "goals", "goals"}, params: []string{"0", "1", "2", "3+"}},
	}
	for _, tt := range tests {
		kind, parameter, selections := marketKind(tt.m, tt.n)
		var kinds, params []string
		for _, s := range selections {
			kinds, params = append(kinds, s.kind), append(params, s.parameter)
		}
		if kind != tt.kind || parameter != tt.parameter || !slices.Equal(kinds, tt.wantKinds) || !slices.Equal(params, tt.params) {
			t.Errorf("market %d of %d selections: %s %q %v %v, want %s %q %v %v",
				tt.m, tt.n, kind, parameter, kinds, params, tt.kind, tt.parameter, tt.wantKinds, tt.params)
		}
	}
}

// descriptionsOf collects the descriptions and tombstones of records by
// match, in order, with the step each came at.
type describedAt struct {
	step   int
	record record
}

func descriptionsOf(s *scenario, steps int) map[string][]describedAt {
	byMatch := map[string][]describedAt{}
	for range steps {
		for _, r := range s.nextStep() {
			if r.EventType == descriptionEventType {
				byMatch[r.Key] = append(byMatch[r.Key], describedAt{step: s.stepNo, record: r})
			}
		}
	}
	return byMatch
}

// DEC-100165: the feed describes a match as it comes into the feed, before
// the kick-off, and then whenever its state, its period or its score
// changes, never otherwise; once over, it describes it as finished and
// takes it out of the compacted topic with a tombstone, and nothing follows.
// The names are those of the data file, the markets and selections those
// of the event, each with its kind.
func TestScenarioDescribesEveryMatch(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 6, 400
	s := newScenario(19, p, standTopics())
	byMatch := descriptionsOf(s, 3*p.Lifetime)

	ended, scored := 0, 0
	for match, messages := range byMatch {
		first := messages[0].record.Event.(*feedv1.EventDescribed)
		if first.GetState() != commonv1.EventState_EVENT_STATE_PREMATCH || first.GetEnvelope().GetEntityVersion() != 1 {
			t.Errorf("the match %s is first described as %s, version %d, want PREMATCH, version 1", match, first.GetState(), first.GetEnvelope().GetEntityVersion())
		}
		if !namedFromTheDataFile(first) {
			t.Errorf("the match %s is named %s, %s, %s against %s, which the data file does not give", match,
				first.GetSport(), first.GetLeague(), first.GetHomeTeam(), first.GetAwayTeam())
		}
		var previous *feedv1.EventDescribed
		for i, at := range messages {
			if at.record.Event == nil {
				if i != len(messages)-1 || previous.GetState() != commonv1.EventState_EVENT_STATE_FINISHED {
					t.Errorf("the match %s has a tombstone at the step %d that is not its last message after its end", match, at.step)
				}
				ended++
				continue
			}
			described := at.record.Event.(*feedv1.EventDescribed)
			if at.record.Key != described.GetEventId() || at.record.Kickoff != messages[0].record.Kickoff {
				t.Errorf("the match %s: a description keyed %s with the kick-off %d, want its own key and one kick-off", match, at.record.Key, at.record.Kickoff)
			}
			if len(described.GetMarkets()) != p.Markets {
				t.Errorf("the match %s is described with %d markets, want %d", match, len(described.GetMarkets()), p.Markets)
			}
			for _, market := range described.GetMarkets() {
				if market.GetKind() == "" || len(market.GetSelections()) != p.Selections {
					t.Errorf("the match %s: the market %s is described as %q with %d selections", match, market.GetMarketId(), market.GetKind(), len(market.GetSelections()))
				}
			}
			if previous == nil {
				previous = described
				continue
			}
			if v := described.GetEnvelope().GetEntityVersion(); v != previous.GetEnvelope().GetEntityVersion()+1 {
				t.Errorf("the match %s: the version %d follows %d", match, v, previous.GetEnvelope().GetEntityVersion())
			}
			changed := described.GetState() != previous.GetState() || described.GetPeriod() != previous.GetPeriod() ||
				described.GetHomeScore() != previous.GetHomeScore() || described.GetAwayScore() != previous.GetAwayScore()
			backwards := described.GetState() < previous.GetState() || described.GetPeriod() < previous.GetPeriod() ||
				described.GetMinute() < previous.GetMinute() ||
				described.GetHomeScore() < previous.GetHomeScore() || described.GetAwayScore() < previous.GetAwayScore()
			if !changed || backwards {
				t.Errorf("the match %s at the step %d: %v after %v, want a change, and none backwards", match, at.step, described, previous)
			}
			if described.GetHomeScore()+described.GetAwayScore() > 0 {
				scored++
			}
			previous = described
		}
	}
	if ended == 0 || scored == 0 {
		t.Errorf("%d matches ended and %d descriptions had a goal in %d steps, want some of each", ended, scored, 3*p.Lifetime)
	}
}

// namedFromTheDataFile tells whether the league is one of the sport, and
// the teams two teams of the league.
func namedFromTheDataFile(d *feedv1.EventDescribed) bool {
	for _, sp := range sports {
		if sp.Name != d.GetSport() {
			continue
		}
		for _, l := range sp.Leagues {
			if l.Name == d.GetLeague() {
				return d.GetHomeTeam() != d.GetAwayTeam() && slices.Contains(l.Teams, d.GetHomeTeam()) && slices.Contains(l.Teams, d.GetAwayTeam())
			}
		}
	}
	return false
}

// A match is played from its kick-off to its end in equal periods: at the
// end it is FINISHED in its last period, at its last minute, with every
// goal of its story; at the start of a period, it is in that period.
func TestStoryOfAMatch(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 1, 1000
	s := newScenario(3, p, standTopics())
	event := s.live[0]
	st := event.story
	if st.kickoff != event.endStep/4 {
		t.Fatalf("the match kicks off at the step %d, want a quarter of its life, %d", st.kickoff, event.endStep/4)
	}
	if st.changes[0] != 0 || !slices.Contains(st.changes, st.kickoff) || !slices.IsSorted(st.changes) || st.changes[len(st.changes)-1] >= event.endStep {
		t.Errorf("the changes are at %v, want the step it came at, the kick-off and the rest before the end %d", st.changes, event.endStep)
	}

	before := st.describe(event, st.kickoff-1, false)
	if before.GetState() != commonv1.EventState_EVENT_STATE_PREMATCH || before.GetPeriod() != 0 || before.GetMinute() != 0 || before.GetHomeScore()+before.GetAwayScore() != 0 {
		t.Errorf("before the kick-off: %v, want PREMATCH, period 0, minute 0, no goal", before)
	}
	kickoff := st.describe(event, st.kickoff, false)
	if kickoff.GetState() != commonv1.EventState_EVENT_STATE_LIVE || kickoff.GetPeriod() != 1 || kickoff.GetMinute() != 0 {
		t.Errorf("at the kick-off: %v, want LIVE, period 1, minute 0", kickoff)
	}
	length := event.endStep - st.kickoff
	for period := 2; period <= st.sport.Periods; period++ {
		at := st.describe(event, st.kickoff+(period-1)*length/st.sport.Periods, false)
		if at.GetPeriod() != int32(period) || at.GetMinute() < int32((period-1)*st.sport.PeriodMinutes) {
			t.Errorf("at the start of the period %d: period %d, minute %d", period, at.GetPeriod(), at.GetMinute())
		}
	}
	end := st.describe(event, event.endStep, true)
	var home, away int32
	for _, g := range st.goals {
		if g.home {
			home++
		} else {
			away++
		}
	}
	if end.GetState() != commonv1.EventState_EVENT_STATE_FINISHED || end.GetPeriod() != int32(st.sport.Periods) ||
		end.GetMinute() != int32(st.sport.Periods*st.sport.PeriodMinutes) || end.GetHomeScore() != home || end.GetAwayScore() != away {
		t.Errorf("at the end: %v, want FINISHED in the period %d at the minute %d, %d:%d", end, st.sport.Periods, st.sport.Periods*st.sport.PeriodMinutes, home, away)
	}
}

// The stories come from a stream of their own: two seeds draw the same odds
// and results whatever their stories are, so the stream of the odds of a
// seed is the one it had before the feed described its matches. Here the
// stories of one scenario are drawn from another seed: its odds and results
// do not change.
func TestStoriesLeaveTheOddsOfASeedAlone(t *testing.T) {
	p := testParams()
	p.Lifetime = 100
	plain := newScenario(7, p, standTopics())
	other := newScenario(7, p, standTopics())
	// Before the first step: the initial events already have their
	// stories, and the replacements draw theirs from this stream.
	other.stories = newScenario(99, p, standTopics()).stories
	first, second := withoutDescriptions(stepsOf(plain, 400)), withoutDescriptions(stepsOf(other, 400))
	if len(first) != len(second) {
		t.Fatalf("%d and %d messages of odds and results", len(first), len(second))
	}
	for i := range first {
		if !sameMessage(first[i], second[i]) {
			t.Fatalf("message %d differs with other stories:\n%s\n%s", i, describe(first[i]), describe(second[i]))
		}
	}
}

// A run that stops describes every live match as over, at the step of the
// stop, after the results of its markets, and takes it out of the topic
// with a tombstone.
func TestScenarioEndAllDescribesTheLiveMatchesAsOver(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 3, 1000
	s := newScenario(5, p, standTopics())
	stepsOf(s, 300)
	records := s.endAll()

	for _, event := range s.live {
		var kinds []string
		for _, r := range records {
			if r.Key != event.id {
				continue
			}
			switch e := r.Event.(type) {
			case *feedv1.ResultReported:
				kinds = append(kinds, "result")
			case *feedv1.EventDescribed:
				kinds = append(kinds, e.GetState().String())
			case nil:
				kinds = append(kinds, "tombstone")
			}
		}
		want := append(slices.Repeat([]string{"result"}, p.Markets), "EVENT_STATE_FINISHED", "tombstone")
		if !slices.Equal(kinds, want) {
			t.Errorf("the match %s at the stop: %v, want %v", event.id, kinds, want)
		}
	}
}

// The publisher writes a tombstone as a message without a value, and the
// start of a match as the time of its kick-off step at the rate:
// origin + step / rate.
func TestPublisherWritesTheStartOfAMatchAndTombstones(t *testing.T) {
	writeTo := topics{odds: "odds-of-the-test", results: "results-of-the-test", events: "events-of-the-test"}
	log := &lockedBuffer{}
	const rate = 400
	p := newPublisher(newScenario(9, testParams(), writeTo), &fakeProducer{}, writeTo, rate,
		slog.New(slog.NewJSONHandler(log, nil)), newTestWatchdog(t, log))
	p.origin = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	event := p.scenario.live[0]
	described := p.scenario.description(event, false)
	message, err := p.messageOf(described)
	if err != nil {
		t.Fatal(err)
	}
	if message.Topic != writeTo.events || message.Key != event.id || message.EventType != descriptionEventType {
		t.Fatalf("the description went out as %s %s %s", message.Topic, message.Key, message.EventType)
	}
	got := &feedv1.EventDescribed{}
	if err := proto.Unmarshal(message.Payload, got); err != nil {
		t.Fatal(err)
	}
	want := p.origin.Add(time.Duration(event.story.kickoff) * time.Second / rate)
	if !got.GetStartsAt().AsTime().Equal(want) {
		t.Errorf("starts_at = %s, want %s: the kick-off step %d at %d steps a second", got.GetStartsAt().AsTime(), want, event.story.kickoff, rate)
	}
	if got.GetEnvelope().GetEventId() == "" || got.GetEnvelope().GetOccurredAt() == nil {
		t.Errorf("the envelope of the description is %v, want an event_id and an occurred_at", got.GetEnvelope())
	}

	tombstone, err := p.messageOf(p.scenario.tombstone(event))
	if err != nil {
		t.Fatal(err)
	}
	if tombstone.Payload != nil || tombstone.Key != event.id || tombstone.EventType != descriptionEventType || tombstone.Topic != writeTo.events {
		t.Errorf("the tombstone went out as %+v, want the key of the match, the type of a description and no value", tombstone)
	}

	// A step far into a long run at the highest rate does not overflow.
	p.rate = maxRate
	if late := p.timeOfStep(30 * 24 * 3600 * maxRate); !late.Equal(p.origin.Add(30 * 24 * time.Hour)) {
		t.Errorf("the step of thirty days at %d a second is at %s", maxRate, late)
	}
}

// DEC-100165: a match is described at the step it comes into the feed, at
// the kick-off, at the start of every later period, at every goal, and at
// its end; at no other step. The steps are taken from the story, its
// kick-off, its periods and its goals, and from the end of the event.
func TestAMatchIsDescribedAtEveryChangeAndOnlyThen(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 6, 1200
	s := newScenario(31, p, standTopics())
	type seen struct {
		st           *story
		created, end int
	}
	matches := map[string]seen{}
	for _, event := range s.live {
		matches[event.id] = seen{st: event.story, created: 0, end: event.endStep}
	}
	described := map[string][]int{}
	const steps = 3000
	for range steps {
		for _, r := range s.nextStep() {
			if r.EventType == descriptionEventType && r.Event != nil {
				described[r.Key] = append(described[r.Key], s.stepNo)
			}
		}
		for _, event := range s.live {
			if _, known := matches[event.id]; !known {
				matches[event.id] = seen{st: event.story, created: s.stepNo, end: event.endStep}
			}
		}
	}

	checked, goals := 0, 0
	for id, m := range matches {
		if m.end > steps {
			continue
		}
		st := m.st
		// A match that comes in with the feed is described at its first
		// step.
		want := []int{max(m.created, 1), st.kickoff}
		for period := 2; period <= st.sport.Periods; period++ {
			want = append(want, st.kickoff+(period-1)*(m.end-st.kickoff)/st.sport.Periods)
		}
		for _, g := range st.goals {
			if g.step < st.kickoff || g.step >= m.end {
				t.Errorf("the match %s has a goal at the step %d, outside its play from %d to %d", id, g.step, st.kickoff, m.end)
			}
			want = append(want, g.step)
			goals++
		}
		slices.Sort(want)
		want = append(slices.Compact(want), m.end)
		if !slices.Equal(described[id], want) {
			t.Errorf("the match %s of %s (%d periods, kick-off %d, goals %v) is described at the steps %v, want %v",
				id, st.sport.Name, st.sport.Periods, st.kickoff, st.goals, described[id], want)
		}
		checked++
	}
	if checked < 10 || goals == 0 {
		t.Errorf("%d matches ended with %d goals in %d steps, want ten matches at least and some goals", checked, goals, steps)
	}
}

// The feeds of seeds before the descriptions: the odds and the results of
// the seed 7, with and without corrections and silent windows, are those
// of the feed before it described its matches, on main at 22ef04c. The
// second stream of the stories does not disturb the first; a change of the
// scenario that changes the odds or the results of a seed changes these
// fingerprints, and is a change of RM-0006 AC-02 to make on purpose.
func TestTheOddsAndResultsOfASeedAreThoseBeforeTheDescriptions(t *testing.T) {
	base := testParams()
	base.Lifetime = 100
	corrected := base
	corrected.Events, corrected.Markets, corrected.Selections = 7, 3, 3
	corrected.SilentParts, corrected.CorrectionParts, corrected.CorrectionDelay = 300, 400, 5
	tests := []struct {
		name string
		p    params
		want string
	}{
		{name: "the parameters of the tests", p: base, want: "97656c04560282368329f47f64338915a9a321d8da1ca497f9f6c06245aa5923"},
		{name: "with corrections and more silence", p: corrected, want: "23392f23631eb43e3f8307fd04e7df44286ee9d1974729b6ebd69bd62e174a59"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScenario(7, tt.p, standTopics())
			records := stepsOf(s, 1000)
			records = withoutDescriptions(append(records, s.endAll()...))
			h := sha256.New()
			for _, r := range records {
				payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(r.Event)
				if err != nil {
					t.Fatal(err)
				}
				// A hash never fails to take what is written to it.
				_, _ = fmt.Fprintf(h, "%s|%s|%s|%x\n", r.Topic, r.Key, r.EventType, payload)
			}
			if got := hex.EncodeToString(h.Sum(nil)); got != tt.want {
				t.Errorf("the %d messages of odds and results of the seed 7 have the fingerprint %s, want %s", len(records), got, tt.want)
			}
		})
	}
}
