package scenario

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// The scenario's data file reads, and a file the scenario could not name a
// match from is refused: a league of one team has no match, and a sport
// without a minute has no time to put a goal in.
func TestReadSports(t *testing.T) {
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

// A market's kind follows from its position and selection count alone, so
// the kinds leave a seed's feed unchanged.
func TestMarketKind(t *testing.T) {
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

// describedAt is a description or a tombstone with the step it came at.
type describedAt struct {
	step   int
	record Record
}

// descriptionsOf collects the descriptions and tombstones of records by
// match, in order, with the step each came at.
func descriptionsOf(s *Scenario, steps int) map[string][]describedAt {
	byMatch := map[string][]describedAt{}
	for range steps {
		for _, r := range s.Next() {
			if r.EventType == descriptionEventType {
				byMatch[r.Key] = append(byMatch[r.Key], describedAt{step: s.stepNo, record: r})
			}
		}
	}
	return byMatch
}

// The feed describes a match as it comes into the feed, before the
// kick-off, and then whenever its state, its period or its score changes,
// never otherwise; once over, it describes it as finished and takes it out
// of the compacted topic with a tombstone, and nothing follows. The names
// are those of the data file, the markets and selections those of the
// event, each with its kind.
func TestNext_describesEveryMatch(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 6, 400
	s := New(19, p, standTopics())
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
		matchEnded, matchScored := checkDescriptions(t, match, messages, p)
		ended += matchEnded
		scored += matchScored
	}
	if ended == 0 || scored == 0 {
		t.Errorf("%d matches ended and %d descriptions had a goal in %d steps, want some of each", ended, scored, 3*p.Lifetime)
	}
}

// checkDescriptions checks a match's descriptions in order: each keyed by
// the match with one kick-off and every market described, each one after
// the first a change, and a tombstone last, after the match is finished. It
// returns whether the match ended and how many descriptions after the
// first had a goal.
func checkDescriptions(t *testing.T, match string, messages []describedAt, p Params) (ended, scored int) {
	t.Helper()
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
		checkMarketsDescribed(t, match, described, p)
		if previous != nil {
			checkChange(t, match, at.step, previous, described)
			if described.GetHomeScore()+described.GetAwayScore() > 0 {
				scored++
			}
		}
		previous = described
	}
	return ended, scored
}

// checkMarketsDescribed checks that a description has every market of the
// event, each with its kind and all its selections.
func checkMarketsDescribed(t *testing.T, match string, described *feedv1.EventDescribed, p Params) {
	t.Helper()
	if len(described.GetMarkets()) != p.Markets {
		t.Errorf("the match %s is described with %d markets, want %d", match, len(described.GetMarkets()), p.Markets)
	}
	for _, market := range described.GetMarkets() {
		if market.GetKind() == "" || len(market.GetSelections()) != p.Selections {
			t.Errorf("the match %s: the market %s is described as %q with %d selections", match, market.GetMarketId(), market.GetKind(), len(market.GetSelections()))
		}
	}
}

// checkChange checks that a description follows the previous one with the
// next version and a change of the state, the period or the score, and
// nothing that goes backwards.
func checkChange(t *testing.T, match string, step int, previous, described *feedv1.EventDescribed) {
	t.Helper()
	if v := described.GetEnvelope().GetEntityVersion(); v != previous.GetEnvelope().GetEntityVersion()+1 {
		t.Errorf("the match %s: the version %d follows %d", match, v, previous.GetEnvelope().GetEntityVersion())
	}
	changed := described.GetState() != previous.GetState() || described.GetPeriod() != previous.GetPeriod() ||
		described.GetHomeScore() != previous.GetHomeScore() || described.GetAwayScore() != previous.GetAwayScore()
	backwards := described.GetState() < previous.GetState() || described.GetPeriod() < previous.GetPeriod() ||
		described.GetMinute() < previous.GetMinute() ||
		described.GetHomeScore() < previous.GetHomeScore() || described.GetAwayScore() < previous.GetAwayScore()
	if !changed || backwards {
		t.Errorf("the match %s at the step %d: %v after %v, want a change, and none backwards", match, step, described, previous)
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
func TestStory(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 1, 1000
	s := New(3, p, standTopics())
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
	checkEndOfStory(t, st, event)
}

// checkEndOfStory checks the match's description at its end: FINISHED in
// its last period, at its last minute, with every goal of its story.
func checkEndOfStory(t *testing.T, st *story, event *liveEvent) {
	t.Helper()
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
// and results whatever their stories are, so the stream of a seed's odds
// is the one it had before the feed described its matches. Here the stories
// of one scenario are drawn from another seed: its odds and results do not
// change.
func TestScenario_storiesApart(t *testing.T) {
	p := testParams()
	p.Lifetime = 100
	plain := New(7, p, standTopics())
	other := New(7, p, standTopics())
	// Before the first step: the initial events already have their
	// stories, and the replacements draw theirs from this stream.
	other.stories = New(99, p, standTopics()).stories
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

// A run that stops describes every live match as over, at the stop's step,
// after its markets' results, and takes it out of the topic with a
// tombstone.
func TestEndAll_describesOver(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 3, 1000
	s := New(5, p, standTopics())
	stepsOf(s, 300)
	records := s.EndAll()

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

// A match is described at the step it comes into the feed, at the
// kick-off, at the start of every later period, at every goal, and at its
// end; at no other step. The steps are taken from the story, its kick-off,
// its periods and its goals, and from the event's end.
func TestDue_everyChangeOnly(t *testing.T) {
	p := testParams()
	p.Events, p.Lifetime = 6, 1200
	s := New(31, p, standTopics())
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
		for _, r := range s.Next() {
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

// The feeds of a seed: the odds and the results of the seed 7, with and
// without corrections and silent windows. The streams of the stories and
// of the markets' results do not disturb the feed's own. A scenario change
// that changes a seed's odds or results changes these fingerprints and
// breaks the feed's reproducibility: it is made on purpose or not at all.
// The last was the results drawn from a stream of each market's own, so
// that a result says the same at the stop as at its market's end.
func TestScenario_seedFingerprint(t *testing.T) {
	base := testParams()
	base.Lifetime = 100
	corrected := base
	corrected.Events, corrected.Markets, corrected.Selections = 7, 3, 3
	corrected.SilentParts, corrected.CorrectionParts, corrected.CorrectionDelay = 300, 400, 5
	tests := []struct {
		name string
		p    Params
		want string
	}{
		{name: "the parameters of the tests", p: base, want: "a6263868b01fb9a83248331f1021ea9abd9c732eb012e2e920dd4261e19adffe"},
		{name: "with corrections and more silence", p: corrected, want: "1b241b9a136313ecf51ea8c9f659c605f807896dd5a7ee783f865e27ae753e7b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := New(7, tt.p, standTopics())
			records := stepsOf(s, 1000)
			records = withoutDescriptions(append(records, s.EndAll()...))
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
