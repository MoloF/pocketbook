package line

import (
	"errors"
	"testing"
	"time"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/line/linetest"
)

// The matches' descriptions beside the line, without Kafka: what the offers
// get of them, when the line forgets them, and the names it hands out for
// the bet history.

const (
	prematch = commonv1.EventState_EVENT_STATE_PREMATCH
	live     = commonv1.EventState_EVENT_STATE_LIVE
	finished = commonv1.EventState_EVENT_STATE_FINISHED
)

// describe applies a description and fails the test when it is refused.
func describe(t *testing.T, l *Line, d *feedv1.EventDescribed, now time.Time) (stale bool) {
	t.Helper()
	stale, err := l.OnDescription(d, now)
	if err != nil {
		t.Fatalf("the description was refused: %v", err)
	}
	return stale
}

// descriptionOf tells whether the line keeps a description of the match.
func descriptionOf(l *Line, m linetest.Match) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.descriptions[m.Event] != nil
}

// The offer on a match carries the description the feed gave last, its
// markets their kinds and their selections theirs, whatever came first of
// the odds and the description: there is no order between two topics.
func TestOnDescription_reachesOffer(t *testing.T) {
	for _, describedFirst := range []bool{true, false} {
		m := linetest.NewMatch()
		l := newTestLine()
		if describedFirst {
			describe(t, l, m.Description(1, prematch, 0, 0, start), start)
		}
		openMatch(t, l, m, start)
		l.TakeChanges(false)
		if !describedFirst {
			describe(t, l, m.Description(1, prematch, 0, 0, start), start)
		}
		describe(t, l, m.Description(2, live, 1, 0, start), start)

		offer := l.TakeChanges(false).Offers[m.Event]
		if offer == nil {
			t.Fatalf("described first: %t: the description left the offer on the match unchanged", describedFirst)
		}
		checkSecondDescription(t, offer, m, describedFirst)
	}
}

// checkSecondDescription checks that the offer carries the match's second
// description and the kinds of the handicap and of its selections.
func checkSecondDescription(t *testing.T, offer *Offer, m linetest.Match, describedFirst bool) {
	t.Helper()
	got := offer.Match
	want := Match{
		Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons",
		StartsAt: got.StartsAt, State: Live, Period: 1, Minute: 12, HomeScore: 1, AwayScore: 0,
	}
	if got != want || !got.StartsAt.Equal(linetest.Kickoff.AsTime()) {
		t.Errorf("described first: %t: the match is %+v, want the second description", describedFirst, got)
	}
	handicap := offer.Markets[marketIndex(offer, m.Markets[1])]
	if handicap.Kind != (Kind{Name: "handicap", Parameter: "-1.5"}) || len(handicap.Selections) != 2 {
		t.Fatalf("described first: %t: the handicap is %+v", describedFirst, handicap)
	}
	for _, s := range handicap.Selections {
		want := map[string]Kind{m.Selections[1][0].String(): {"home", "-1.5"}, m.Selections[1][1].String(): {"away", "+1.5"}}[s.ID.String()]
		if s.Kind != want {
			t.Errorf("described first: %t: the selection %s is %+v, want %+v", describedFirst, s.ID, s.Kind, want)
		}
	}
}

// A description not newer than the one the line has changes nothing, and
// leaves the offer as it is.
func TestOnDescription_notNewerIsStale(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	describe(t, l, m.Description(2, live, 1, 0, start), start)
	l.TakeChanges(false)
	for _, version := range []int64{2, 1} {
		if stale := describe(t, l, m.Description(version, live, 0, 3, start), start); !stale {
			t.Errorf("the version %d after 2 is not stale", version)
		}
	}
	if offers := l.TakeChanges(false).Offers; len(offers) != 0 {
		t.Errorf("a stale description changed %d offers, want none", len(offers))
	}
}

// What the feed sends and the line cannot keep goes to feed.events.dlq.
func TestOnDescription_invalid(t *testing.T) {
	m := linetest.NewMatch()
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
			d := m.Description(1, prematch, 0, 0, start)
			tt.change(d)
			if _, err := newTestLine().OnDescription(d, start); !errors.Is(err, ErrInvalid) {
				t.Errorf("OnDescription = %v, want ErrInvalid", err)
			}
		})
	}
}

// A description is forgotten with its match, whichever way the match
// leaves the line; and the description of a match the line does not have
// is forgotten once the feed has not renewed it for forgetAfter. Should the
// feed bring a forgotten match back, it comes back without its old
// description.
func TestDue_descriptionForgottenWithMatch(t *testing.T) {
	tests := []struct {
		name string
		// leave takes the match out of the line, or not, and returns when
		// the pass after it looks.
		leave func(t *testing.T, l *Line, m linetest.Match) time.Time
		// wantKept: the description is still there after that pass.
		wantKept bool
	}{
		{
			name: "its markets closed and forgotten",
			leave: func(t *testing.T, l *Line, m linetest.Match) time.Time {
				openMatch(t, l, m, start)
				for i := range 2 {
					c, err := l.OnResult(m.Result(i))
					applied(t, l, c, err, start)
				}
				return start.Add(testRemoveAfter)
			},
		},
		{
			name: "silent for longer than forgetAfter",
			leave: func(t *testing.T, l *Line, m linetest.Match) time.Time {
				openMatch(t, l, m, start)
				return start.Add(testForgetAfter + time.Second)
			},
		},
		{
			name: "one market closed and forgotten, the match stays",
			leave: func(t *testing.T, l *Line, m linetest.Match) time.Time {
				openMatch(t, l, m, start)
				c, err := l.OnResult(m.Result(0))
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
			leave: func(t *testing.T, l *Line, m linetest.Match) time.Time {
				openMatch(t, l, m, start)
				fresh := start.Add(testForgetAfter)
				applyOdds(t, l, m.Odds(0, 0, "2.40", 2, fresh), fresh)
				return fresh.Add(time.Second)
			},
			wantKept: true,
		},
		{
			name: "described, never in the line, not renewed for forgetAfter",
			leave: func(*testing.T, *Line, linetest.Match) time.Time {
				return start.Add(testForgetAfter + time.Second)
			},
		},
		{
			name: "described, not in the line yet, renewed in time",
			leave: func(*testing.T, *Line, linetest.Match) time.Time {
				return start.Add(testForgetAfter)
			},
			wantKept: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := linetest.NewMatch()
			l := newTestLine()
			describe(t, l, m.Description(1, live, 0, 0, start), start)
			at := tt.leave(t, l, m)
			applied(t, l, l.Due(at), nil, at)
			if kept := descriptionOf(l, m); kept != tt.wantKept {
				t.Fatalf("the description is kept: %t, want %t", kept, tt.wantKept)
			}
			if tt.wantKept {
				return
			}
			back := at.Add(time.Second)
			applyOdds(t, l, m.Odds(0, 0, "2.40", 5, back), back)
			if offer := l.TakeChanges(false).Offers[m.Event]; offer == nil || offer.Match.Sport != "" || offer.Markets[0].Kind.Name != "" {
				t.Errorf("the match back in the line is %+v, want it without the description it had", offer)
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
func TestRestoreDescription(t *testing.T) {
	now := start.Add(time.Hour)
	inTheLine, recent, old := linetest.NewMatch(), linetest.NewMatch(), linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, inTheLine, now)

	for _, d := range []*feedv1.EventDescribed{
		inTheLine.Description(3, finished, 2, 1, now.Add(-time.Hour)),
		recent.Description(1, prematch, 0, 0, now.Add(-testForgetAfter)),
		old.Description(1, prematch, 0, 0, now.Add(-testForgetAfter-time.Second)),
	} {
		if err := l.RestoreDescription(d, now); err != nil {
			t.Fatal(err)
		}
	}
	if !descriptionOf(l, inTheLine) || !descriptionOf(l, recent) || descriptionOf(l, old) {
		t.Fatalf("kept: of the match in the line %t, recent %t, old %t; want true, true, false",
			descriptionOf(l, inTheLine), descriptionOf(l, recent), descriptionOf(l, old))
	}
	for _, m := range []linetest.Match{inTheLine, recent} {
		if err := l.RestoreDescriptionRemoval(m.Event.String()); err != nil {
			t.Fatal(err)
		}
	}
	if !descriptionOf(l, inTheLine) || descriptionOf(l, recent) {
		t.Errorf("after the tombstones: of the match in the line %t, of the other %t; want true, false",
			descriptionOf(l, inTheLine), descriptionOf(l, recent))
	}
	if err := l.RestoreDescriptionRemoval("match-1"); !errors.Is(err, ErrInvalid) {
		t.Errorf("a tombstone of a key that is no UUID: %v, want ErrInvalid", err)
	}
}

// The names of the history: a take hands out a described match's name once
// and each described selection's name once, and a whole take hands them all
// out again. A selection the feed described in another market than the
// line has it in gets no name. A take put back leaves its names to the
// next one.
func TestTakeChanges_names(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	if c := l.TakeChanges(false); len(c.MatchNames)+len(c.SelectionNames) != 0 {
		t.Fatalf("a match without a description is named: %+v", c)
	}

	d := m.Description(1, prematch, 0, 0, start)
	// The feed has the last selection in the other market.
	d.Markets[1].Selections[1], d.Markets[0].Selections[1] = d.Markets[0].Selections[1], d.Markets[1].Selections[1]
	describe(t, l, d, start)
	c := l.TakeChanges(false)
	name := c.MatchNames[m.Event]
	if len(c.MatchNames) != 1 || name.Sport != "football" || name.League != "Vellmoor League" || name.HomeTeam != "Brenmarsh Otters" ||
		name.AwayTeam != "Quillford Herons" || !name.StartsAt.Equal(linetest.Kickoff.AsTime()) {
		t.Errorf("the match is named %+v, want it by its description", c.MatchNames)
	}
	if len(c.SelectionNames) != 2 {
		t.Fatalf("%d selections are named, want the 2 described in the markets the line has them in: %+v", len(c.SelectionNames), c.SelectionNames)
	}
	want := SelectionName{Event: m.Event, Market: Kind{"handicap", "-1.5"}, Selection: Kind{"home", "-1.5"}}
	if got := c.SelectionNames[m.Selections[1][0]]; got != want {
		t.Errorf("the home side of the handicap is named %+v, want %+v", got, want)
	}

	// The next description renames nothing; one that puts the selections
	// right names the two others.
	describe(t, l, m.Description(2, live, 1, 0, start), start)
	if again := l.TakeChanges(false); len(again.MatchNames) != 0 || len(again.SelectionNames) != 2 {
		t.Errorf("a later description names %d matches and %d selections, want 0 and the 2 not named yet", len(again.MatchNames), len(again.SelectionNames))
	}

	// A take put back leaves its names to the next one.
	other := linetest.NewMatch()
	openMatch(t, l, other, start)
	describe(t, l, other.Description(1, prematch, 0, 0, start), start)
	l.PutBack(l.TakeChanges(false))
	if next := l.TakeChanges(false); len(next.MatchNames) != 1 || len(next.SelectionNames) != 4 {
		t.Errorf("the take after one put back names %d matches and %d selections, want the 1 and the 4 it failed to name", len(next.MatchNames), len(next.SelectionNames))
	}

	if whole := l.TakeChanges(true); len(whole.MatchNames) != 2 || len(whole.SelectionNames) != 8 {
		t.Errorf("a whole take names %d matches and %d selections, want all: 2 and 8", len(whole.MatchNames), len(whole.SelectionNames))
	}
}

// A description of a match the line does not have changes no offer and
// names nothing: the line offers only on its own matches, and the catalog
// has nothing to write or delete for it.
func TestOnDescription_matchNotInLine(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	describe(t, l, m.Description(1, prematch, 0, 0, start), start)
	c := l.TakeChanges(false)
	if len(c.Offers) != 0 || len(c.Offered) != 0 || len(c.MatchNames)+len(c.SelectionNames) != 0 {
		t.Errorf("a description of a match the line does not have gives the offers %v, offered %v and the names %+v, want none",
			c.Offers, c.Offered, c)
	}
}

// A description renewed between a pass's decision and its commit is no
// orphan any more: the commit keeps it. Descriptions take no turn, so one
// may come in while the pass writes its tombstones.
func TestCommit_renewedDescriptionKept(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	describe(t, l, m.Description(1, prematch, 0, 0, start), start)
	at := start.Add(testForgetAfter + time.Second)
	c := l.Due(at)
	if len(c.orphans) != 1 {
		t.Fatalf("the pass forgets the descriptions %v, want the one of the match", c.orphans)
	}
	describe(t, l, m.Description(2, live, 0, 0, at), at)
	applied(t, l, c, nil, at)
	if !descriptionOf(l, m) {
		t.Error("the description renewed during the pass was forgotten by it")
	}
}

// A description read back from feed.events is heard of when the feed wrote
// it, not at the restart: the description of a match the line does not have
// leaves forgetAfter after the feed wrote it, however often the service
// restarts, as a match of the line does.
func TestRestoreDescription_heardWhenWritten(t *testing.T) {
	now := start.Add(time.Hour)
	m := linetest.NewMatch()
	l := newTestLine()
	if err := l.RestoreDescription(m.Description(1, prematch, 0, 0, now.Add(-testForgetAfter)), now); err != nil {
		t.Fatal(err)
	}
	if !descriptionOf(l, m) {
		t.Fatal("a description written forgetAfter before the reading was not read back")
	}
	firstPass := now.Add(PassInterval)
	applied(t, l, l.Due(firstPass), nil, firstPass)
	if descriptionOf(l, m) {
		t.Errorf("the description is kept at the first pass after the reading, %s after the feed wrote it; want it forgotten", testForgetAfter+PassInterval)
	}
}

// A description is heard of when the feed wrote it, in normal work as when
// it is read back: one of a match over long ago that comes out of a backlog
// after a long pause is forgotten at the first pass, not forgetAfter later.
// A feed's clock ahead of the line's keeps no description longer than
// forgetAfter after it came.
func TestOnDescription_heardWhenWritten(t *testing.T) {
	now := start.Add(time.Hour)
	tests := []struct {
		name     string
		written  time.Time
		passAt   time.Time
		wantKept bool
	}{
		{name: "out of a backlog, at the first pass", written: now.Add(-testForgetAfter - time.Second), passAt: now.Add(PassInterval)},
		{name: "written a moment ago, at the first pass", written: now.Add(-time.Second), passAt: now.Add(PassInterval), wantKept: true},
		{name: "written ahead of the clock of the line, forgetAfter after it came", written: now.Add(time.Hour), passAt: now.Add(testForgetAfter + time.Second)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := linetest.NewMatch()
			l := newTestLine()
			describe(t, l, m.Description(3, finished, 2, 1, tt.written), now)
			applied(t, l, l.Due(tt.passAt), nil, tt.passAt)
			if kept := descriptionOf(l, m); kept != tt.wantKept {
				t.Errorf("the description is kept: %t, want %t", kept, tt.wantKept)
			}
		})
	}
}

// Read back, a description written ahead of the line's clock is heard of
// when it is read, as in normal work: it is forgotten forgetAfter after the
// reading, not forgetAfter after a time still to come.
func TestRestoreDescription_aheadOfClock(t *testing.T) {
	now := start.Add(time.Hour)
	m := linetest.NewMatch()
	l := newTestLine()
	if err := l.RestoreDescription(m.Description(1, prematch, 0, 0, now.Add(time.Hour)), now); err != nil {
		t.Fatal(err)
	}
	at := now.Add(testForgetAfter + time.Second)
	applied(t, l, l.Due(at), nil, at)
	if descriptionOf(l, m) {
		t.Errorf("the description written an hour ahead is kept %s after the reading, want it forgotten", testForgetAfter+time.Second)
	}
}

// The descriptions do not leak. Matches come and go in every way the feed
// and the line have: described and played to their results, the last
// description after the results and its tombstone too; silent until
// forgotten; described and never in the line; described once more after
// they left; never described. Once the last of them is gone, the line, its
// descriptions, its queue of closed markets and its changes not taken are
// empty, as they were before the first.
func TestLine_descriptionsLeaveNothing(t *testing.T) {
	const rounds = 50
	ways := []struct {
		name string
		// play brings a match in at the time at and returns when the feed
		// last spoke of it.
		play func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time
	}{
		{name: "played to its results", play: func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time {
			describe(t, l, m.Description(1, prematch, 0, 0, at), at)
			openMatch(t, l, m, at)
			describe(t, l, m.Description(2, live, 1, 0, at), at)
			for i := range 2 {
				c, err := l.OnResult(m.Result(i))
				applied(t, l, c, err, at)
			}
			describe(t, l, m.Description(3, finished, 1, 0, at), at)
			return at
		}},
		{name: "silent until forgotten", play: func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			describe(t, l, m.Description(1, live, 0, 0, at), at)
			return at
		}},
		{name: "described, never in the line", play: func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time {
			describe(t, l, m.Description(1, prematch, 0, 0, at), at)
			return at
		}},
		{name: "described once more after it left", play: func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			for i := range 2 {
				c, err := l.OnResult(m.Result(i))
				applied(t, l, c, err, at)
			}
			gone := at.Add(testRemoveAfter)
			applied(t, l, l.Due(gone), nil, gone)
			describe(t, l, m.Description(4, finished, 0, 2, gone), gone)
			return gone
		}},
		{name: "never described", play: func(t *testing.T, l *Line, m linetest.Match, at time.Time) time.Time {
			openMatch(t, l, m, at)
			return at
		}},
	}
	l := newTestLine()
	at, last := start, start
	for round := range rounds {
		for _, way := range ways {
			if heard := way.play(t, l, linetest.NewMatch(), at); heard.After(last) {
				last = heard
			}
		}
		// A take after every round, as the catalog makes one a second.
		l.TakeChanges(round%10 == 0)
		at = at.Add(time.Second)
		applied(t, l, l.Due(at), nil, at)
	}
	end := last.Add(testForgetAfter + time.Second)
	applied(t, l, l.Due(end), nil, end)
	l.TakeChanges(false)

	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.events) != 0 || len(l.selections) != 0 || len(l.descriptions) != 0 || len(l.closing) != 0 || len(l.changed) != 0 {
		t.Errorf("after %d matches came and went the line holds %d matches, %d selections, %d descriptions, %d closed markets and %d changes not taken; want none",
			rounds*len(ways), len(l.events), len(l.selections), len(l.descriptions), len(l.closing), len(l.changed))
	}
}
