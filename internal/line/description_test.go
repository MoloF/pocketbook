package line

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The descriptions of the matches beside the line, without Kafka: what the
// catalog gets of them, when the line forgets them, and the names it writes
// for the history of bets (DEC-100165, DEC-100174).

// kickoffOfTheTests is when the matches of these tests start.
var kickoffOfTheTests = timestamppb.New(start.Add(time.Hour))

// description is a description of the match by the feed, written at
// written: its two markets, a total and a handicap, each with its two
// selections.
func (m match) description(version int64, state commonv1.EventState, home, away int32, written time.Time) *feedv1.EventDescribed {
	d := &feedv1.EventDescribed{
		Envelope:  &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.New(written)},
		EventId:   m.event.String(),
		Sport:     "football",
		League:    "Vellmoor League",
		HomeTeam:  "Brenmarsh Otters",
		AwayTeam:  "Quillford Herons",
		StartsAt:  kickoffOfTheTests,
		State:     state,
		HomeScore: home,
		AwayScore: away,
	}
	if state != commonv1.EventState_EVENT_STATE_PREMATCH {
		d.Period, d.Minute = 1, 12
	}
	kinds := [2]struct {
		kind, parameter string
		selections      [2][2]string
	}{
		{kind: "total", parameter: "2.5", selections: [2][2]string{{"over", ""}, {"under", ""}}},
		{kind: "handicap", parameter: "-1.5", selections: [2][2]string{{"home", "-1.5"}, {"away", "+1.5"}}},
	}
	for i, k := range kinds {
		market := &feedv1.EventDescribed_Market{MarketId: m.markets[i].String(), Kind: k.kind, Parameter: k.parameter}
		for j, s := range k.selections {
			market.Selections = append(market.Selections, &feedv1.EventDescribed_Selection{
				SelectionId: m.selections[i][j].String(), Kind: s[0], Parameter: s[1],
			})
		}
		d.Markets = append(d.Markets, market)
	}
	return d
}

// describe applies a description and fails the test when it is refused.
func describe(t *testing.T, l *Line, d *feedv1.EventDescribed, now time.Time) (stale bool) {
	t.Helper()
	stale, err := l.onDescription(d, now)
	if err != nil {
		t.Fatalf("the description was refused: %v", err)
	}
	return stale
}

// descriptionOf tells whether the line keeps a description of the match.
func descriptionOf(l *Line, id uuid.UUID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.descriptions[id] != nil
}

// openMatch puts the four selections of the match into the line at the
// time at.
func openMatch(t *testing.T, l *Line, m match, at time.Time) {
	t.Helper()
	for i := range 2 {
		for j := range 2 {
			applyOdds(t, l, m.odds(i, j, "2.00", 1, at), at)
		}
	}
}

// AC-100007: the catalog entry of a match carries the description the feed
// gave last, its markets their kinds and their selections theirs, whatever
// came first of the odds and the description: there is no order between
// two topics.
func TestDescriptionReachesTheCatalogEntry(t *testing.T) {
	for _, describedFirst := range []bool{true, false} {
		m := newMatch()
		l := newTestLine()
		if describedFirst {
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
		}
		openMatch(t, l, m, start)
		l.catalogEntries(false)
		if !describedFirst {
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
		}
		describe(t, l, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, start), start)

		entries, _, _ := l.catalogEntries(false)
		entry := entries[m.event]
		if entry == nil {
			t.Fatalf("described first: %t: the description left the entry of the match unwritten", describedFirst)
		}
		if entry.GetSport() != "football" || entry.GetLeague() != "Vellmoor League" || entry.GetHomeTeam() != "Brenmarsh Otters" ||
			entry.GetAwayTeam() != "Quillford Herons" || !entry.GetStartsAt().AsTime().Equal(kickoffOfTheTests.AsTime()) ||
			entry.GetState() != commonv1.EventState_EVENT_STATE_LIVE || entry.GetPeriod() != 1 || entry.GetMinute() != 12 ||
			entry.GetHomeScore() != 1 || entry.GetAwayScore() != 0 {
			t.Errorf("described first: %t: the entry is %v, want the second description", describedFirst, entry)
		}
		handicap := entry.GetMarkets()[marketIndex(entry, m.markets[1])]
		if handicap.GetKind() != "handicap" || handicap.GetParameter() != "-1.5" || len(handicap.GetSelections()) != 2 {
			t.Fatalf("described first: %t: the handicap is %v", describedFirst, handicap)
		}
		for _, s := range handicap.GetSelections() {
			want := map[string][2]string{m.selections[1][0].String(): {"home", "-1.5"}, m.selections[1][1].String(): {"away", "+1.5"}}[s.GetSelectionId()]
			if s.GetKind() != want[0] || s.GetParameter() != want[1] {
				t.Errorf("described first: %t: the selection %s is %q %q, want %v", describedFirst, s.GetSelectionId(), s.GetKind(), s.GetParameter(), want)
			}
		}
	}
}

// A description not newer than the one the line has changes nothing, and
// leaves the entry of the catalog as it is.
func TestDescriptionNotNewerIsStale(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	describe(t, l, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, start), start)
	l.catalogEntries(false)
	for _, version := range []int64{2, 1} {
		if stale := describe(t, l, m.description(version, commonv1.EventState_EVENT_STATE_LIVE, 0, 3, start), start); !stale {
			t.Errorf("the version %d after 2 is not stale", version)
		}
	}
	if entries, _, _ := l.catalogEntries(false); len(entries) != 0 {
		t.Errorf("a stale description changed %d entries, want none", len(entries))
	}
}

// What the feed sends and the line cannot keep goes to feed.events.dlq.
func TestDescriptionsTheLineCannotTakeAreInvalid(t *testing.T) {
	m := newMatch()
	tests := []struct {
		name   string
		change func(d *feedv1.EventDescribed)
	}{
		{"a match that is no UUID", func(d *feedv1.EventDescribed) { d.EventId = "match-1" }},
		{"version 0", func(d *feedv1.EventDescribed) { d.Envelope.EntityVersion = 0 }},
		{"no time it was sent", func(d *feedv1.EventDescribed) { d.Envelope.OccurredAt = nil }},
		{"no state", func(d *feedv1.EventDescribed) { d.State = commonv1.EventState_EVENT_STATE_UNSPECIFIED }},
		{"a market that is no UUID", func(d *feedv1.EventDescribed) { d.Markets[0].MarketId = "total" }},
		{"a selection that is no UUID", func(d *feedv1.EventDescribed) { d.Markets[1].Selections[0].SelectionId = "home" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start)
			tt.change(d)
			if _, err := newTestLine().onDescription(d, start); !errors.Is(err, ErrInvalid) {
				t.Errorf("onDescription = %v, want ErrInvalid", err)
			}
		})
	}
}

// ADR-100015: a description is forgotten with its match, whichever way the
// match leaves the line; and the description of a match the line does not
// have is forgotten once the feed has not renewed it for forgetAfter. Should
// the feed bring a forgotten match back, it comes back without its old
// description.
func TestDescriptionIsForgottenWithItsMatch(t *testing.T) {
	tests := []struct {
		name string
		// leave takes the match out of the line, or not, and returns when
		// the pass after it looks.
		leave func(t *testing.T, l *Line, m match) time.Time
		// wantKept: the description is still there after that pass.
		wantKept bool
	}{
		{
			name: "its markets closed and forgotten",
			leave: func(t *testing.T, l *Line, m match) time.Time {
				openMatch(t, l, m, start)
				for i := range 2 {
					c, err := l.onResult(m.result(i))
					applied(t, l, c, err, start)
				}
				return start.Add(testRemoveAfter)
			},
		},
		{
			name: "silent for longer than forgetAfter",
			leave: func(t *testing.T, l *Line, m match) time.Time {
				openMatch(t, l, m, start)
				return start.Add(testForgetAfter + time.Second)
			},
		},
		{
			name: "one market closed and forgotten, the match stays",
			leave: func(t *testing.T, l *Line, m match) time.Time {
				openMatch(t, l, m, start)
				c, err := l.onResult(m.result(0))
				applied(t, l, c, err, start)
				return start.Add(testRemoveAfter)
			},
			wantKept: true,
		},
		{
			// Only the description of a match the line does not have is
			// forgotten by its age: a match the feed keeps speaking of
			// keeps its description, however old.
			name: "in the line with fresh odds, the description older than forgetAfter",
			leave: func(t *testing.T, l *Line, m match) time.Time {
				openMatch(t, l, m, start)
				fresh := start.Add(testForgetAfter)
				applyOdds(t, l, m.odds(0, 0, "2.40", 2, fresh), fresh)
				return fresh.Add(time.Second)
			},
			wantKept: true,
		},
		{
			name: "described, never in the line, not renewed for forgetAfter",
			leave: func(*testing.T, *Line, match) time.Time {
				return start.Add(testForgetAfter + time.Second)
			},
		},
		{
			name: "described, not in the line yet, renewed in time",
			leave: func(*testing.T, *Line, match) time.Time {
				return start.Add(testForgetAfter)
			},
			wantKept: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newMatch()
			l := newTestLine()
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_LIVE, 0, 0, start), start)
			at := tt.leave(t, l, m)
			applied(t, l, l.due(at), nil, at)
			if kept := descriptionOf(l, m.event); kept != tt.wantKept {
				t.Fatalf("the description is kept: %t, want %t", kept, tt.wantKept)
			}
			if tt.wantKept {
				return
			}
			back := at.Add(time.Second)
			applyOdds(t, l, m.odds(0, 0, "2.40", 5, back), back)
			entries, _, _ := l.catalogEntries(false)
			if entry := entries[m.event]; entry == nil || entry.GetSport() != "" || entry.GetMarkets()[0].GetKind() != "" {
				t.Errorf("the match back in the line is %v, want it without the description it had", entry)
			}
		})
	}
}

// Read back from feed.events after line.odds, a description of a match the
// line has is kept, and so is one of a match it does not have that the feed
// wrote less than forgetAfter ago; an older one is not. A tombstone forgets
// the description of a match the line does not have, and leaves that of a
// match the line still has to go with the match. The match is heard of
// when the feed wrote its description.
func TestDescriptionsReadBack(t *testing.T) {
	now := start.Add(time.Hour)
	inTheLine, recent, old := newMatch(), newMatch(), newMatch()
	l := newTestLine()
	openMatch(t, l, inTheLine, now)

	for _, d := range []*feedv1.EventDescribed{
		inTheLine.description(3, commonv1.EventState_EVENT_STATE_FINISHED, 2, 1, now.Add(-time.Hour)),
		recent.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now.Add(-testForgetAfter)),
		old.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now.Add(-testForgetAfter-time.Second)),
	} {
		if err := l.restoreDescription(d, now); err != nil {
			t.Fatal(err)
		}
	}
	if !descriptionOf(l, inTheLine.event) || !descriptionOf(l, recent.event) || descriptionOf(l, old.event) {
		t.Fatalf("kept: of the match in the line %t, recent %t, old %t; want true, true, false",
			descriptionOf(l, inTheLine.event), descriptionOf(l, recent.event), descriptionOf(l, old.event))
	}
	for _, m := range []match{inTheLine, recent} {
		if err := l.restoreDescriptionRemoval(m.event.String()); err != nil {
			t.Fatal(err)
		}
	}
	if !descriptionOf(l, inTheLine.event) || descriptionOf(l, recent.event) {
		t.Errorf("after the tombstones: of the match in the line %t, of the other %t; want true, false",
			descriptionOf(l, inTheLine.event), descriptionOf(l, recent.event))
	}
	if err := l.restoreDescriptionRemoval("match-1"); !errors.Is(err, ErrInvalid) {
		t.Errorf("a tombstone of a key that is no UUID: %v, want ErrInvalid", err)
	}
}

// The names of the history: a sync writes the name of a described match
// once and of every described selection in it once, and a whole sync all of
// them again, their time to live with them. A selection the feed described
// in another market than the line has it in gets no name. A sync that
// failed leaves its names to the next one.
func TestNamesOfTheHistory(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	if _, _, toName := l.catalogEntries(false); len(toName.events)+len(toName.selections) != 0 {
		t.Fatalf("a match without a description is named: %v", toName)
	}

	d := m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start)
	// The feed has the last selection in the other market.
	d.Markets[1].Selections[1], d.Markets[0].Selections[1] = d.Markets[0].Selections[1], d.Markets[1].Selections[1]
	describe(t, l, d, start)
	_, _, toName := l.catalogEntries(false)
	wantEvent := &linev1.CatalogEventName{Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons", StartsAt: kickoffOfTheTests}
	if name := toName.events[m.event]; len(toName.events) != 1 || name.String() != wantEvent.String() {
		t.Errorf("the match is named %v, want %v", toName.events, wantEvent)
	}
	if len(toName.selections) != 2 {
		t.Fatalf("%d selections are named, want the 2 described in the markets the line has them in: %v", len(toName.selections), toName.selections)
	}
	wantSelection := &linev1.CatalogSelectionName{EventId: m.event.String(), MarketKind: "handicap", MarketParameter: "-1.5", SelectionKind: "home", SelectionParameter: "-1.5"}
	if name := toName.selections[m.selections[1][0]]; name.String() != wantSelection.String() {
		t.Errorf("the home side of the handicap is named %v, want %v", name, wantSelection)
	}

	// The next description renames nothing; one that puts the selections
	// right names the two others.
	describe(t, l, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, start), start)
	if _, _, again := l.catalogEntries(false); len(again.events) != 0 || len(again.selections) != 2 {
		t.Errorf("a later description names %d matches and %d selections, want 0 and the 2 not named yet", len(again.events), len(again.selections))
	}

	// A failed sync leaves its names to the next one.
	other := newMatch()
	openMatch(t, l, other, start)
	describe(t, l, other.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
	_, _, failed := l.catalogEntries(false)
	l.catalogNotSynced([]uuid.UUID{other.event}, failed)
	if _, _, next := l.catalogEntries(false); len(next.events) != 1 || len(next.selections) != 4 {
		t.Errorf("the sync after a failed one names %d matches and %d selections, want the 1 and the 4 it failed to name", len(next.events), len(next.selections))
	}

	if _, _, whole := l.catalogEntries(true); len(whole.events) != 2 || len(whole.selections) != 8 {
		t.Errorf("a whole sync names %d matches and %d selections, want all: 2 and 8", len(whole.events), len(whole.selections))
	}
}

// A description of a match the line does not have marks no entry of the
// catalog out of date and names nothing: the catalog lists the matches of
// the line, and a sync has nothing to write or delete for it.
func TestDescriptionOfAMatchNotInTheLineTouchesNoEntry(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
	entries, index, toName := l.catalogEntries(false)
	if len(entries) != 0 || len(index.GetEventIds()) != 0 || len(toName.events)+len(toName.selections) != 0 {
		t.Errorf("a description of a match the line does not have gives the entries %v, the index %v and the names %v, want none",
			entries, index.GetEventIds(), toName)
	}
}

// A description renewed between the decision of a pass and its commit is no
// orphan any more: the commit keeps it. Descriptions take no turn, so one
// may come in while the pass writes its tombstones.
func TestDescriptionRenewedDuringAPassIsKept(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
	at := start.Add(testForgetAfter + time.Second)
	c := l.due(at)
	if len(c.orphans) != 1 {
		t.Fatalf("the pass forgets the descriptions %v, want the one of the match", c.orphans)
	}
	describe(t, l, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 0, 0, at), at)
	applied(t, l, c, nil, at)
	if !descriptionOf(l, m.event) {
		t.Error("the description renewed during the pass was forgotten by it")
	}
}

// A description read back from feed.events is heard of when the feed wrote
// it, not at the restart: the description of a match the line does not have
// leaves forgetAfter after the feed wrote it, however often the service
// restarts, as a match of the line does (ADR-100015).
func TestDescriptionReadBackIsHeardOfWhenTheFeedWroteIt(t *testing.T) {
	now := start.Add(time.Hour)
	m := newMatch()
	l := newTestLine()
	if err := l.restoreDescription(m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now.Add(-testForgetAfter)), now); err != nil {
		t.Fatal(err)
	}
	if !descriptionOf(l, m.event) {
		t.Fatal("a description written forgetAfter before the reading was not read back")
	}
	firstPass := now.Add(passInterval)
	applied(t, l, l.due(firstPass), nil, firstPass)
	if descriptionOf(l, m.event) {
		t.Errorf("the description is kept at the first pass after the reading, %s after the feed wrote it; want it forgotten", testForgetAfter+passInterval)
	}
}

// A description is heard of when the feed wrote it, in normal work as when
// it is read back: one of a match over long ago that comes out of a backlog
// after a long pause is forgotten at the first pass, not forgetAfter later.
// A clock of the feed ahead of the line keeps no description longer than
// forgetAfter after it came.
func TestDescriptionIsHeardOfWhenTheFeedWroteIt(t *testing.T) {
	now := start.Add(time.Hour)
	tests := []struct {
		name     string
		written  time.Time
		passAt   time.Time
		wantKept bool
	}{
		{name: "out of a backlog, at the first pass", written: now.Add(-testForgetAfter - time.Second), passAt: now.Add(passInterval)},
		{name: "written a moment ago, at the first pass", written: now.Add(-time.Second), passAt: now.Add(passInterval), wantKept: true},
		{name: "written ahead of the clock of the line, forgetAfter after it came", written: now.Add(time.Hour), passAt: now.Add(testForgetAfter + time.Second)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newMatch()
			l := newTestLine()
			describe(t, l, m.description(3, commonv1.EventState_EVENT_STATE_FINISHED, 2, 1, tt.written), now)
			applied(t, l, l.due(tt.passAt), nil, tt.passAt)
			if kept := descriptionOf(l, m.event); kept != tt.wantKept {
				t.Errorf("the description is kept: %t, want %t", kept, tt.wantKept)
			}
		})
	}
}

// Read back, a description written ahead of the clock of the line is heard
// of when it is read, as in normal work: it is forgotten forgetAfter after
// the reading, not forgetAfter after a time still to come.
func TestDescriptionReadBackAheadOfTheClockIsHeardOfWhenRead(t *testing.T) {
	now := start.Add(time.Hour)
	m := newMatch()
	l := newTestLine()
	if err := l.restoreDescription(m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now.Add(time.Hour)), now); err != nil {
		t.Fatal(err)
	}
	at := now.Add(testForgetAfter + time.Second)
	applied(t, l, l.due(at), nil, at)
	if descriptionOf(l, m.event) {
		t.Errorf("the description written an hour ahead is kept %s after the reading, want it forgotten", testForgetAfter+time.Second)
	}
}

// ADR-001: the descriptions do not leak. Matches come and go in every way
// the feed and the line have: described and played to their results, the
// last description after the results and its tombstone too; silent until
// forgotten; described and never in the line; described once more after
// they left; never described. Once the last of them is gone, the line, its
// descriptions, its queue of closed markets and its entries out of date are
// empty, as they were before the first.
func TestDescriptionsLeaveNothingBehind(t *testing.T) {
	const rounds = 50
	ways := []struct {
		name string
		// play brings a match in at the time at and returns when the feed
		// last spoke of it.
		play func(t *testing.T, l *Line, m match, at time.Time) time.Time
	}{
		{name: "played to its results", play: func(t *testing.T, l *Line, m match, at time.Time) time.Time {
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, at), at)
			openMatch(t, l, m, at)
			describe(t, l, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, at), at)
			for i := range 2 {
				c, err := l.onResult(m.result(i))
				applied(t, l, c, err, at)
			}
			describe(t, l, m.description(3, commonv1.EventState_EVENT_STATE_FINISHED, 1, 0, at), at)
			return at
		}},
		{name: "silent until forgotten", play: func(t *testing.T, l *Line, m match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_LIVE, 0, 0, at), at)
			return at
		}},
		{name: "described, never in the line", play: func(t *testing.T, l *Line, m match, at time.Time) time.Time {
			describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, at), at)
			return at
		}},
		{name: "described once more after it left", play: func(t *testing.T, l *Line, m match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			for i := range 2 {
				c, err := l.onResult(m.result(i))
				applied(t, l, c, err, at)
			}
			gone := at.Add(testRemoveAfter)
			applied(t, l, l.due(gone), nil, gone)
			describe(t, l, m.description(4, commonv1.EventState_EVENT_STATE_FINISHED, 0, 2, gone), gone)
			return gone
		}},
		{name: "never described", play: func(t *testing.T, l *Line, m match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			return at
		}},
	}
	l := newTestLine()
	at, last := start, start
	for round := range rounds {
		for _, way := range ways {
			if heard := way.play(t, l, newMatch(), at); heard.After(last) {
				last = heard
			}
		}
		// A sync after every round, as the catalog makes one a second.
		l.catalogEntries(round%10 == 0)
		at = at.Add(time.Second)
		applied(t, l, l.due(at), nil, at)
	}
	end := last.Add(testForgetAfter + time.Second)
	applied(t, l, l.due(end), nil, end)
	l.catalogEntries(false)

	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.events) != 0 || len(l.selections) != 0 || len(l.descriptions) != 0 || len(l.closing) != 0 || len(l.changed) != 0 {
		t.Errorf("after %d matches came and went the line holds %d matches, %d selections, %d descriptions, %d closed markets and %d entries out of date; want none",
			rounds*len(ways), len(l.events), len(l.selections), len(l.descriptions), len(l.closing), len(l.changed))
	}
}
