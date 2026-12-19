package line

import (
	"errors"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The rules of the line without Kafka: what a message of the feed or a pass
// decides, and what a commit keeps. The writer runs them the same way with
// a write to line.odds between the two.

const (
	testSuspendAfter = 10 * time.Second
	testRemoveAfter  = 30 * time.Second
	testForgetAfter  = 10 * time.Minute
)

var start = linetest.Start

// The contract's statuses, which line.odds carries.
const (
	wireOpen      = linev1.MarketStatus_MARKET_STATUS_OPEN
	wireSuspended = linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	wireClosed    = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

func newTestLine() *Line {
	return New(decimal.RequireFromString("0.05"), testSuspendAfter, testRemoveAfter, testForgetAfter)
}

// applied commits a change as if Kafka confirmed all of it, and returns its
// writes.
func applied(t *testing.T, l *Line, c Change, err error, now time.Time) []Write {
	t.Helper()
	if err != nil {
		t.Fatalf("the change was refused: %v", err)
	}
	l.Commit(c, len(c.Writes), now)
	return c.Writes
}

func applyOdds(t *testing.T, l *Line, update *feedv1.OddsReceived, now time.Time) []Write {
	t.Helper()
	c, err := l.OnOdds(update, now)
	return applied(t, l, c, err, now)
}

// stateIn returns the state a write carries, and fails the test when the
// write is a tombstone: a check that fails, not a panic that stops the
// package.
func stateIn(t *testing.T, w Write) State {
	t.Helper()
	if w.State == nil {
		t.Fatalf("the write of the selection %s is a tombstone, want a state", w.Selection)
	}
	return *w.State
}

// stateOf returns the state the line keeps for the selection; ok is false
// when the line does not have it.
func stateOf(l *Line, id ids.SelectionID) (State, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.selections[id]
	if s == nil {
		return State{}, false
	}
	return s.state, true
}

// openMatch puts the four selections of the match into the line at the
// time at.
func openMatch(t *testing.T, l *Line, m linetest.Match, at time.Time) {
	t.Helper()
	for i := range 2 {
		for j := range 2 {
			applyOdds(t, l, m.Odds(i, j, "2.00", 1, at), at)
		}
	}
}

// Odds with the house's margin: raw / (1 + margin), rounded down to two
// places, never below 1.01.
func TestWithMargin(t *testing.T) {
	tests := []struct {
		raw, margin, want string
	}{
		{"2.00", "0.05", "1.90"},
		{"2", "0.05", "1.90"},
		// 1.85 / 1.05 = 1.7619...: down, not to the nearest.
		{"1.85", "0.05", "1.76"},
		// 2.1 / 1.05 = 2 exactly: nothing to cut.
		{"2.1", "0.05", "2.00"},
		// 1.999 / 1.05 = 1.9038...
		{"1.999", "0.05", "1.90"},
		{"8.00", "0.05", "7.61"},
		{"8.00", "0", "8.00"},
		// 1.06 / 1.05 = 1.0095...: below the floor.
		{"1.06", "0.05", "1.01"},
		{"1.01", "0.05", "1.01"},
		{"1.0000001", "0.05", "1.01"},
	}
	for _, tt := range tests {
		t.Run(tt.raw+" at "+tt.margin, func(t *testing.T) {
			raw, err := parseRawOdds(tt.raw)
			if err != nil {
				t.Fatal(err)
			}
			margin, err := ParseMargin(tt.margin)
			if err != nil {
				t.Fatal(err)
			}
			if got := withMargin(raw, margin); got != tt.want {
				t.Errorf("withMargin(%s, %s) = %s, want %s", tt.raw, tt.margin, got, tt.want)
			}
		})
	}
}

// wallet-service reads line.odds with money.ParseOdds, which takes odds
// above 1 only: odds the line wrote at or below 1 would go to its
// dead-letter topic instead of refusing a bet with ODDS_CHANGED. The lowest
// the line writes, the floor, is above 1.
func TestMinOdds_walletTakesThem(t *testing.T) {
	raw, err := parseRawOdds("1.0000001")
	if err != nil {
		t.Fatal(err)
	}
	margin, err := ParseMargin("0.99")
	if err != nil {
		t.Fatal(err)
	}
	lowest := withMargin(raw, margin)
	if lowest != minOdds.StringFixed(2) {
		t.Fatalf("the lowest odds the line writes = %s, want the floor %s", lowest, minOdds.StringFixed(2))
	}
	if _, err := money.ParseOdds(lowest); err != nil {
		t.Errorf("wallet-service refuses the line's floor %s: %v", lowest, err)
	}
}

// What the feed sends and the line cannot take goes to feed.odds.dlq: the
// consumer sends what the line refuses with ErrInvalid there.
func TestOnOdds_invalid(t *testing.T) {
	m := linetest.NewMatch()
	tests := []struct {
		name   string
		update func() *feedv1.OddsReceived
	}{
		{"raw odds of 1", func() *feedv1.OddsReceived { return m.Odds(0, 0, "1", 1, start) }},
		{"raw odds of 1.00", func() *feedv1.OddsReceived { return m.Odds(0, 0, "1.00", 1, start) }},
		{"raw odds below 1", func() *feedv1.OddsReceived { return m.Odds(0, 0, "0.95", 1, start) }},
		{"raw odds that are no number", func() *feedv1.OddsReceived { return m.Odds(0, 0, "evens", 1, start) }},
		{"raw odds with an exponent", func() *feedv1.OddsReceived { return m.Odds(0, 0, "2e0", 1, start) }},
		{"no raw odds", func() *feedv1.OddsReceived { return m.Odds(0, 0, "", 1, start) }},
		{"version zero", func() *feedv1.OddsReceived { return m.Odds(0, 0, "2", 0, start) }},
		{"a selection that is no UUID", func() *feedv1.OddsReceived {
			u := m.Odds(0, 0, "2", 1, start)
			u.SelectionId = "home"
			return u
		}},
		{"a match that is no UUID", func() *feedv1.OddsReceived {
			u := m.Odds(0, 0, "2", 1, start)
			u.EventId = ""
			return u
		}},
		{"no time it was sent", func() *feedv1.OddsReceived {
			u := m.Odds(0, 0, "2", 1, start)
			u.Envelope.OccurredAt = nil
			return u
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLine()
			if _, err := l.OnOdds(tt.update(), start); !errors.Is(err, ErrInvalid) {
				t.Errorf("OnOdds = %v, want ErrInvalid", err)
			}
		})
	}
}

// A result of version zero is one the line cannot take either.
func TestOnResult_invalid(t *testing.T) {
	r := linetest.NewMatch().Result(0)
	r.Envelope.EntityVersion = 0
	if _, err := newTestLine().OnResult(r); !errors.Is(err, ErrInvalid) {
		t.Errorf("OnResult = %v, want ErrInvalid", err)
	}
}

// An update whose version of the feed is not greater than the one the line
// has changes nothing and writes nothing to line.odds; a greater one is
// applied, with the line's next version.
func TestOnOdds_notNewer(t *testing.T) {
	m := linetest.NewMatch()
	tests := []struct {
		name string
		// applied are the versions of the feed applied first, in order.
		applied []int64
		// next is the version of the update under test.
		next      int64
		wantWrite bool
		// wantVersions are the versions of the feed and of the line the
		// selection has after it.
		wantFeed, wantLine int64
	}{
		{name: "a lower version", applied: []int64{3}, next: 2, wantFeed: 3, wantLine: 1},
		{name: "the same version, a repeat", applied: []int64{3}, next: 3, wantFeed: 3, wantLine: 1},
		{name: "a greater version", applied: []int64{3}, next: 4, wantWrite: true, wantFeed: 4, wantLine: 2},
		{name: "an older version after a newer one", applied: []int64{1, 5}, next: 4, wantFeed: 5, wantLine: 2},
		{name: "the first version", next: 1, wantWrite: true, wantFeed: 1, wantLine: 1},
		{name: "a version after a gap", applied: []int64{1}, next: 7, wantWrite: true, wantFeed: 7, wantLine: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLine()
			for _, version := range tt.applied {
				applyOdds(t, l, m.Odds(0, 0, "2.00", version, start), start)
			}
			before, _ := stateOf(l, m.Selections[0][0])

			c, err := l.OnOdds(m.Odds(0, 0, "3.00", tt.next, start), start)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(c.Writes) == 1; got != tt.wantWrite {
				t.Fatalf("the update writes %d messages to line.odds, want a write: %v", len(c.Writes), tt.wantWrite)
			}
			if c.Stale == tt.wantWrite {
				t.Errorf("stale = %v, want %v", c.Stale, !tt.wantWrite)
			}
			l.Commit(c, len(c.Writes), start)

			after, _ := stateOf(l, m.Selections[0][0])
			if after.FeedVersion != tt.wantFeed || after.Version != tt.wantLine {
				t.Errorf("versions after the update: feed %d, line %d; want feed %d, line %d", after.FeedVersion, after.Version, tt.wantFeed, tt.wantLine)
			}
			if !tt.wantWrite && after != before {
				t.Errorf("the update changed the line: %+v, then %+v", before, after)
			}
			if tt.wantWrite && after.Odds != "2.85" {
				t.Errorf("the odds are %s, want 2.85: 3.00 with the margin", after.Odds)
			}
		})
	}
}

// A write Kafka did not confirm may have reached the topic all the same: its
// version is used up, and the state written next takes a greater one.
func TestCommit_failedVersionUsedUp(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	applyOdds(t, l, m.Odds(0, 0, "2.00", 1, start), start)

	c, err := l.OnOdds(m.Odds(0, 0, "2.50", 2, start), start)
	if err != nil {
		t.Fatal(err)
	}
	l.Commit(c, 0, start)
	if got, _ := stateOf(l, m.Selections[0][0]); got.Odds != "1.90" || got.Version != 1 {
		t.Fatalf("after the failed write the line has %+v, want the state of version 1 kept", got)
	}

	// The silence of the match comes before the update is tried again.
	writes := applied(t, l, l.Due(start.Add(testSuspendAfter+time.Second)), nil, start.Add(testSuspendAfter+time.Second))
	if len(writes) != 1 || stateIn(t, writes[0]).Version != 3 {
		t.Fatalf("the suspension writes %+v, want version 3: version 2 may be in the topic", writes)
	}
	again := applyOdds(t, l, m.Odds(0, 0, "2.50", 2, start), start.Add(testSuspendAfter+2*time.Second))
	if len(again) != 1 || stateIn(t, again[0]).Version != 4 || stateIn(t, again[0]).Status != Open {
		t.Errorf("the update tried again writes %+v, want version 4, open", again)
	}
}

// The feed silent about a match for suspendAfter suspends its open
// selections; a selection opens again with its next odds.
func TestDue_silenceSuspends(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	if writes := l.Due(start.Add(testSuspendAfter)).Writes; len(writes) != 0 {
		t.Fatalf("after exactly %s of silence the pass writes %d states, want none", testSuspendAfter, len(writes))
	}
	later := start.Add(testSuspendAfter + time.Second)
	writes := applied(t, l, l.Due(later), nil, later)
	if len(writes) != 4 {
		t.Fatalf("the pass writes %d states, want the 4 selections of the match suspended", len(writes))
	}
	for _, w := range writes {
		if stateIn(t, w).Status != Suspended || stateIn(t, w).Version != 2 || stateIn(t, w).FeedVersion != 1 {
			t.Errorf("the pass writes %+v, want suspended at version 2 with the feed at version 1", *w.State)
		}
	}
	if writes := l.Due(later.Add(time.Minute)).Writes; len(writes) != 0 {
		t.Errorf("a suspended match is suspended again: %d writes", len(writes))
	}

	// A repeat of old odds is the feed speaking, but no fresh odds.
	applyOdds(t, l, m.Odds(0, 0, "2.00", 1, later), later)
	if got, _ := stateOf(l, m.Selections[0][0]); got.Status != Suspended {
		t.Errorf("a repeat opened the selection: %s", got.Status)
	}
	reopened := applyOdds(t, l, m.Odds(0, 0, "2.40", 2, later), later)
	if len(reopened) != 1 || stateIn(t, reopened[0]).Status != Open || stateIn(t, reopened[0]).Version != 3 {
		t.Errorf("fresh odds write %+v, want the selection open at version 3", reopened)
	}
	if got, _ := stateOf(l, m.Selections[0][1]); got.Status != Suspended {
		t.Errorf("the other selection of the market is %s, want it suspended until its own odds", got.Status)
	}
}

// A result closes its market for good; the market is forgotten removeAfter
// later, its selections with tombstones, and not sooner; odds that come
// after its result, or late after it was forgotten, do not bring a
// selection back.
func TestOnResult_closesThenForgets(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	closing := start.Add(time.Second)
	c, err := l.OnResult(m.Result(1))
	writes := applied(t, l, c, err, closing)
	if len(writes) != 2 {
		t.Fatalf("the result writes %d states, want the 2 selections of its market", len(writes))
	}
	for _, w := range writes {
		if stateIn(t, w).Status != Closed || stateIn(t, w).Version != 2 || stateIn(t, w).Odds != "1.90" {
			t.Errorf("the result writes %+v, want closed at version 2 with the last odds", *w.State)
		}
	}
	checkClosedForGood(t, l, m, closing)
	due := checkForgottenAfterPause(t, l, m, closing)

	// Late odds of the forgotten market: the feed sent them before the
	// result, more than removeAfter ago.
	late := due.Add(time.Second)
	if c, _ := l.OnOdds(m.Odds(1, 0, "3.00", 2, start), late); len(c.Writes) != 0 || !c.Stale {
		t.Errorf("late odds of a forgotten market write %+v, want nothing", c.Writes)
	}
	// A selection the line does not know enters it with fresh odds.
	other := linetest.NewMatch()
	if c, _ := l.OnOdds(other.Odds(0, 0, "2.00", 1, late), late); len(c.Writes) != 1 || stateIn(t, c.Writes[0]).Status != Open {
		t.Errorf("fresh odds of a new match write %+v, want it open", c.Writes)
	}
}

// checkClosedForGood checks that market 1, closed at closing, stays closed:
// fresh odds of its selections change nothing, and its result again writes
// nothing.
func checkClosedForGood(t *testing.T, l *Line, m linetest.Match, closing time.Time) {
	t.Helper()
	if c, _ := l.OnOdds(m.Odds(1, 0, "3.00", 2, closing), closing); len(c.Writes) != 0 || !c.Stale {
		t.Errorf("odds after the result write %d states, want none", len(c.Writes))
	}
	if c, _ := l.OnResult(m.Result(1)); len(c.Writes) != 0 {
		t.Errorf("the result again writes %d states, want none", len(c.Writes))
	}
}

// checkForgottenAfterPause checks that market 1, closed at closing, is
// forgotten by the pass removeAfter later and not sooner, while market 0
// keeps the match alive, and returns when it was.
func checkForgottenAfterPause(t *testing.T, l *Line, m linetest.Match, closing time.Time) time.Time {
	t.Helper()
	alive := func(at time.Time) { applyOdds(t, l, m.Odds(0, 0, "2.00", int64(at.Sub(start)/time.Second)+2, at), at) }
	almost := closing.Add(testRemoveAfter - time.Second)
	alive(almost)
	if c := l.Due(almost); len(c.Writes) != 0 || len(c.forgets) != 0 {
		t.Fatalf("%s after the result the pass writes %d messages, want none yet", testRemoveAfter-time.Second, len(c.Writes))
	}
	due := closing.Add(testRemoveAfter)
	alive(due)
	c := l.Due(due)
	if len(c.Writes) != 2 || c.Writes[0].State != nil || c.Writes[1].State != nil {
		t.Fatalf("%s after the result the pass writes %+v, want the 2 tombstones", testRemoveAfter, c.Writes)
	}
	l.Commit(c, len(c.Writes), due)
	for j := range 2 {
		if _, kept := stateOf(l, m.Selections[1][j]); kept {
			t.Errorf("selection %d of the closed market is still in the line", j)
		}
	}
	if got := l.Selections(); got != 2 {
		t.Errorf("the line holds %d selections, want the 2 of the open market", got)
	}
	offer := l.TakeChanges(false).Offers[m.Event]
	if offer == nil || len(offer.Markets) != 1 || offer.Markets[0].ID != m.Markets[0] {
		t.Errorf("the offer on the match is %+v, want the open market only", offer)
	}
	return due
}

// A result whose writes Kafka confirmed in part is decided again; in the
// meantime the selection Kafka has closed stays closed: odds that come before
// the result is tried again do not open it.
func TestOnResult_retriedStaysClosed(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	applyOdds(t, l, m.Odds(0, 0, "2.00", 1, start), start)
	applyOdds(t, l, m.Odds(0, 1, "2.00", 1, start), start)
	c, err := l.OnResult(m.Result(0))
	if err != nil || len(c.Writes) != 2 {
		t.Fatalf("the result writes %d states, %v; want 2", len(c.Writes), err)
	}
	l.Commit(c, 1, start)
	closedOne, other := 0, 1
	if c.Writes[0].Selection == m.Selections[0][1] {
		closedOne, other = 1, 0
	}

	if c, _ := l.OnOdds(m.Odds(0, closedOne, "3.00", 2, start), start); len(c.Writes) != 0 || !c.Stale {
		t.Errorf("odds of the closed selection write %+v, want nothing", c.Writes)
	}
	again, err := l.OnResult(m.Result(0))
	if err != nil || len(again.Writes) != 1 || again.Writes[0].Selection != m.Selections[0][other] || stateIn(t, again.Writes[0]).Version != 3 {
		t.Fatalf("the result tried again writes %+v, %v; want the other selection closed at version 3", again.Writes, err)
	}
}

// A result of a match the line has no odds of is kept as a closed market
// until removeAfter: odds and results travel on two topics, and first odds
// the result beat to the line would open their selection after the match
// was over. The market writes nothing, is offered and named nowhere, and
// leaves with its pause; another market of the match opens with its odds.
func TestOnResult_matchNotInLine(t *testing.T) {
	tests := []struct {
		name string
		// market is the one whose first odds come after the result of
		// market 1, sent with it.
		market int
		// wantOpen: the odds open their selection; wantKept: the match is
		// still in the line removeAfter after the result.
		wantOpen, wantKept bool
	}{
		{name: "first odds of its market stay out", market: 1},
		{name: "first odds of another market open it", market: 0, wantOpen: true, wantKept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := linetest.NewMatch()
			l := newTestLine()
			describe(t, l, m.Description(1, prematch, 0, 0, start), start)
			c, err := l.OnResult(m.Result(1))
			if writes := applied(t, l, c, err, start); len(writes) != 0 {
				t.Fatalf("the result writes %+v, want nothing", writes)
			}
			if changes := l.TakeChanges(false); len(changes.Offered) != 0 || len(changes.MatchNames)+len(changes.SelectionNames) != 0 {
				t.Errorf("after the result the line offers %v and names %+v, want nothing", changes.Offered, changes)
			}

			late := start.Add(time.Millisecond)
			c, err = l.OnOdds(m.Odds(tt.market, 0, "2.00", 1, start), late)
			writes := applied(t, l, c, err, late)
			opened := len(writes) == 1 && stateIn(t, writes[0]).Status == Open
			if opened != tt.wantOpen || c.Stale == tt.wantOpen {
				t.Errorf("the first odds of market %d write %+v, stale %t; want open %t", tt.market, writes, c.Stale, tt.wantOpen)
			}

			due := start.Add(testRemoveAfter)
			applied(t, l, l.Due(due), nil, due)
			l.mu.Lock()
			_, kept := l.events[m.Event]
			l.mu.Unlock()
			if kept != tt.wantKept {
				t.Errorf("removeAfter after the result the line holds the match: %t, want %t", kept, tt.wantKept)
			}
		})
	}
}

// writesOf counts a pass's tombstones and suspensions.
func writesOf(c Change) (tombstones, suspensions int) {
	for _, w := range c.Writes {
		switch {
		case w.State == nil:
			tombstones++
		case w.State.Status == Suspended:
			suspensions++
		}
	}
	return tombstones, suspensions
}

// A match the feed has been silent about for forgetAfter leaves the line
// and its offer with a tombstone for each of its selections, whatever its
// markets; a match the feed speaks of in time stays. Should the feed speak
// of it again, fresh odds bring it back from version 1, and old odds stay
// out.
func TestDue_silentMatchForgotten(t *testing.T) {
	tests := []struct {
		name string
		// silence is how long after the last odds the pass looks.
		silence time.Duration
		// closeOne closes market 1 by its result before the pass.
		closeOne  bool
		wantDrops bool
		// wantTombstones and wantSuspended count the writes of the pass.
		wantTombstones, wantSuspended int
	}{
		{name: "silent for less than the pause, suspended only", silence: testForgetAfter, wantSuspended: 4},
		{name: "silent for longer, every selection forgotten", silence: testForgetAfter + time.Second, wantDrops: true, wantTombstones: 4},
		{name: "a market closed a moment ago goes with the match", silence: testForgetAfter + time.Second, closeOne: true, wantDrops: true, wantTombstones: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := linetest.NewMatch()
			l := newTestLine()
			openMatch(t, l, m, start)
			at := start.Add(tt.silence)
			if tt.closeOne {
				c, err := l.OnResult(m.Result(1))
				applied(t, l, c, err, at.Add(-time.Second))
			}

			c := l.Due(at)
			tombstones, suspensions := writesOf(c)
			if tombstones != tt.wantTombstones || suspensions != tt.wantSuspended || (len(c.drops) > 0) != tt.wantDrops {
				t.Fatalf("the pass writes %d tombstones and %d suspensions and forgets %v, want %d, %d and a match forgotten: %v",
					tombstones, suspensions, c.drops, tt.wantTombstones, tt.wantSuspended, tt.wantDrops)
			}
			l.Commit(c, len(c.Writes), at)
			if tt.wantDrops {
				checkSilentMatchGone(t, l, m, at)
			}
		})
	}
}

// checkSilentMatchGone checks a match forgotten at the time at: the line
// and its offer hold nothing of it, a later pass writes nothing, its old
// odds stay out, and fresh ones bring it back from version 1.
func checkSilentMatchGone(t *testing.T, l *Line, m linetest.Match, at time.Time) {
	t.Helper()
	if got := l.Selections(); got != 0 {
		t.Errorf("the line holds %d selections, want none", got)
	}
	changes := l.TakeChanges(false)
	if offer, listed := changes.Offers[m.Event]; !listed || offer != nil || len(changes.Offered) != 0 {
		t.Errorf("the changes have %v under the match and offer %v, want both empty", offer, changes.Offered)
	}
	if c := l.Due(at.Add(time.Minute)); len(c.Writes) != 0 {
		t.Errorf("a later pass writes %d messages, want none", len(c.Writes))
	}

	back := at.Add(time.Second)
	if c, _ := l.OnOdds(m.Odds(0, 0, "2.40", 2, start), back); len(c.Writes) != 0 || !c.Late {
		t.Errorf("odds sent before the silence write %+v, want them refused by their age", c.Writes)
	}
	again := applyOdds(t, l, m.Odds(0, 0, "2.40", 2, back), back)
	if len(again) != 1 || stateIn(t, again[0]).Version != 1 || stateIn(t, again[0]).Status != Open {
		t.Errorf("fresh odds after the silence write %+v, want the selection open at version 1", again)
	}
}

// restoreMatch reads back market 0 of the match at readAt as line.odds has
// it: both selections in the status, the last state written at start.
func restoreMatch(t *testing.T, l *Line, m linetest.Match, status linev1.MarketStatus, readAt time.Time) {
	t.Helper()
	for i, written := range []time.Time{start.Add(-time.Minute), start} {
		if err := l.RestoreState(&linev1.LineUpdated{
			Envelope:    &commonv1.Envelope{EntityVersion: 3, OccurredAt: timestamppb.New(written)},
			SelectionId: m.Selections[0][i].String(), EventId: m.Event.String(), MarketId: m.Markets[0].String(),
			Odds: "1.90", MarketStatus: status, FeedVersion: 2,
		}, readAt); err != nil {
			t.Fatal(err)
		}
	}
}

// A match read back from line.odds counts as heard of when its last state
// was written, wherever the reading falls. So it is forgotten forgetAfter
// after that state, and a service that restarts more often than
// forgetAfter, a crash loop or frequent deploys, still forgets what a feed
// that died left in the topic. The same holds for the silence: an open
// match whose last state is older than suspendAfter is suspended at the
// first pass after the reading, one written a moment before stays open.
func TestRestoreState_heardWhenWritten(t *testing.T) {
	tests := []struct {
		name string
		// readAt is when the service reads the topic back, after the last
		// state of the match was written at start.
		readAt time.Duration
		status linev1.MarketStatus
		// wantSuspended is how many selections the first pass after the
		// reading suspends.
		wantSuspended int
		// forgets: the row checks when the match is forgotten.
		forgets bool
	}{
		{name: "read back at once", readAt: 0, status: wireSuspended, forgets: true},
		{name: "read back by a restart a minute before the pause ends", readAt: testForgetAfter - time.Minute, status: wireSuspended, forgets: true},
		{name: "read back by a restart after the pause", readAt: testForgetAfter + time.Hour, status: wireSuspended, forgets: true},
		{name: "an open match written longer ago than the silence is suspended at the first pass", readAt: testSuspendAfter + time.Minute, status: wireOpen, wantSuspended: 2},
		{name: "an open match written a moment before the restart stays open", readAt: 2 * time.Second, status: wireOpen},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := linetest.NewMatch()
			l := newTestLine()
			readAt := start.Add(tt.readAt)
			restoreMatch(t, l, m, tt.status, readAt)

			if _, suspensions := writesOf(l.Due(readAt.Add(PassInterval))); suspensions != tt.wantSuspended {
				t.Errorf("the first pass after the reading suspends %d selections, want %d", suspensions, tt.wantSuspended)
			}
			if tt.forgets {
				checkForgottenAfterLastState(t, l, readAt)
			}
		})
	}
}

// checkForgottenAfterLastState checks that the match read back at readAt,
// its last state written at start, is forgotten forgetAfter after that
// state and not sooner, with the tombstones of its two selections.
func checkForgottenAfterLastState(t *testing.T, l *Line, readAt time.Time) {
	t.Helper()
	forgetsAt := start.Add(testForgetAfter + time.Second)
	if readAt.Before(forgetsAt) {
		if c := l.Due(forgetsAt.Add(-time.Second)); len(c.drops) != 0 {
			t.Fatalf("the match is forgotten %s after its last state, want it kept until then", testForgetAfter)
		}
	}
	at := forgetsAt
	if readAt.After(at) {
		at = readAt
	}
	c := l.Due(at)
	if len(c.drops) != 1 || len(c.Writes) != 2 {
		t.Fatalf("the pass writes %d messages and forgets %v, want the two tombstones and the match", len(c.Writes), c.drops)
	}
	for _, w := range c.Writes {
		if w.State != nil {
			t.Errorf("the pass writes a state of %s, want its tombstone", w.Selection)
		}
	}
}

// A first state Kafka did not confirm may be in line.odds all the same. The
// selection stays in the line with that state, so that the line can
// suspend, close and forget what the copies may hold; its version is used
// up, and its version of the feed counts as not applied, so the update
// tried again writes it once more, however late that is.
func TestCommit_unconfirmedFirstStays(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	update := m.Odds(0, 0, "2.00", 1, start)
	c, err := l.OnOdds(update, start)
	if err != nil || len(c.Writes) != 1 {
		t.Fatalf("the first odds write %d states, %v; want 1", len(c.Writes), err)
	}
	l.Commit(c, 0, start)

	kept, found := stateOf(l, m.Selections[0][0])
	if !found || kept.Version != 1 || kept.Status != Open || kept.Odds != "1.90" {
		t.Fatalf("the line keeps %+v (found %v), want the state handed to Kafka", kept, found)
	}
	// Kafka is away for longer than the pause: the update tried again is
	// not refused by its age, and takes the next version.
	late := start.Add(testRemoveAfter + time.Minute)
	again := applyOdds(t, l, update, late)
	if len(again) != 1 || stateIn(t, again[0]).Version != 2 || stateIn(t, again[0]).FeedVersion != 1 {
		t.Fatalf("the update tried again writes %+v, want version 2 with the feed at version 1", again)
	}
	if c, _ := l.OnOdds(update, late); len(c.Writes) != 0 {
		t.Errorf("the update once confirmed writes %d states again, want none", len(c.Writes))
	}
	silent := late.Add(testSuspendAfter + time.Second)
	if writes := applied(t, l, l.Due(silent), nil, silent); len(writes) != 1 || stateIn(t, writes[0]).Status != Suspended || stateIn(t, writes[0]).Version != 3 {
		t.Errorf("the silence writes %+v, want the selection suspended at version 3", writes)
	}
}

// A match whose markets are all closed and forgotten leaves the line and
// the catalog: the line's memory holds the live matches and the ones that
// closed a moment ago.
func TestDue_matchLeavesWithLastMarket(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	applyOdds(t, l, m.Odds(0, 0, "2.00", 1, start), start)
	applyOdds(t, l, m.Odds(1, 1, "2.00", 1, start), start)
	for i := range 2 {
		c, err := l.OnResult(m.Result(i))
		applied(t, l, c, err, start)
	}
	l.TakeChanges(false)

	due := start.Add(testRemoveAfter)
	writes := applied(t, l, l.Due(due), nil, due)
	if len(writes) != 2 {
		t.Fatalf("the pass writes %d tombstones, want 2", len(writes))
	}
	if got := l.Selections(); got != 0 {
		t.Errorf("the line holds %d selections, want none", got)
	}
	l.mu.Lock()
	events := len(l.events)
	l.mu.Unlock()
	if events != 0 {
		t.Errorf("the line holds %d matches, want none", events)
	}
	changes := l.TakeChanges(false)
	if offer, listed := changes.Offers[m.Event]; !listed || offer != nil {
		t.Errorf("the offer on the match is %+v, want it gone", offer)
	}
	if len(changes.Offered) != 0 {
		t.Errorf("the line offers %v, want nothing", changes.Offered)
	}
}

// An offer names every market with its status: Closed once it has its
// result, Open while a selection of it is open, Suspended when none is.
func TestTakeChanges_marketStatus(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	openMatch(t, l, m, start)
	silent := start.Add(testSuspendAfter + time.Second)
	applied(t, l, l.Due(silent), nil, silent)
	applyOdds(t, l, m.Odds(0, 1, "2.00", 2, silent), silent)

	changes := l.TakeChanges(true)
	if len(changes.Offered) != 1 || changes.Offered[0] != m.Event {
		t.Fatalf("the line offers %v, want the one match", changes.Offered)
	}
	statuses := map[ids.MarketID]Status{}
	for _, market := range changes.Offers[m.Event].Markets {
		statuses[market.ID] = market.Status
		if len(market.Selections) != 2 {
			t.Errorf("the market %s offers %v, want its 2 selections", market.ID, market.Selections)
		}
	}
	if statuses[m.Markets[0]] != Open || statuses[m.Markets[1]] != Suspended {
		t.Errorf("the statuses are %v, want market 0 open with one selection open, market 1 suspended", statuses)
	}

	c, err := l.OnResult(m.Result(1))
	applied(t, l, c, err, silent)
	offer := l.TakeChanges(false).Offers[m.Event]
	if got := offer.Markets[marketIndex(offer, m.Markets[1])].Status; got != Closed {
		t.Errorf("the market with its result is %s, want closed", got)
	}
}

// An offer has the markets with selections in the line: a market the line
// knows only from its result, kept to keep late odds out, is not in it, and
// a match left with nothing else is not offered.
func TestTakeChanges_offeredMarketsOnly(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	applyOdds(t, l, m.Odds(0, 0, "2.00", 1, start), start)
	c, err := l.OnResult(m.Result(0))
	applied(t, l, c, err, start)
	later := start.Add(5 * time.Second)
	c, err = l.OnResult(m.Result(1))
	applied(t, l, c, err, later)

	changes := l.TakeChanges(true)
	if offer := changes.Offers[m.Event]; offer == nil || len(offer.Markets) != 1 || offer.Markets[0].ID != m.Markets[0] {
		t.Errorf("the offer on the match is %+v, want the market with a selection only", offer)
	}
	if len(changes.Offered) != 1 {
		t.Errorf("the line offers %v, want the match", changes.Offered)
	}

	// The market with the selection is forgotten; the one without waits for
	// its own pause, and keeps the match in the line until then.
	due := start.Add(testRemoveAfter)
	applied(t, l, l.Due(due), nil, due)
	changes = l.TakeChanges(false)
	if offer, listed := changes.Offers[m.Event]; !listed || offer != nil {
		t.Errorf("the offer on a match with no selection left is %+v, want none", offer)
	}
	if len(changes.Offered) != 0 {
		t.Errorf("the line offers %v, want nothing", changes.Offered)
	}
}

func marketIndex(offer *Offer, market ids.MarketID) int {
	for i, m := range offer.Markets {
		if m.ID == market {
			return i
		}
	}
	return -1
}

// Read back from line.odds, the line has each selection's state of the
// greatest version, none for a tombstone, and a closed market waits
// removeAfter from the reading before it is forgotten.
func TestRestoreState(t *testing.T) {
	m := linetest.NewMatch()
	l := newTestLine()
	updated := func(i, j int, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
		return &linev1.LineUpdated{
			Envelope:     &commonv1.Envelope{EntityVersion: version},
			SelectionId:  m.Selections[i][j].String(),
			EventId:      m.Event.String(),
			MarketId:     m.Markets[i].String(),
			Odds:         "1.90",
			MarketStatus: status,
			FeedVersion:  version + 10,
		}
	}
	for _, u := range []*linev1.LineUpdated{
		updated(0, 0, wireOpen, 1), updated(0, 0, wireSuspended, 3), updated(0, 0, wireOpen, 2),
		updated(0, 1, wireOpen, 1),
		updated(1, 0, wireClosed, 4), updated(1, 1, wireClosed, 2),
	} {
		if err := l.RestoreState(u, start); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.RestoreRemoval(m.Selections[0][1].String()); err != nil {
		t.Fatal(err)
	}
	if got, _ := stateOf(l, m.Selections[0][0]); got.Version != 3 || got.Status != Suspended || got.FeedVersion != 13 {
		t.Errorf("selection 0/0 read back as %+v, want version 3, suspended, the feed at 13", got)
	}
	if _, kept := stateOf(l, m.Selections[0][1]); kept {
		t.Error("the selection of the tombstone was read back")
	}
	if got := l.Due(start.Add(testRemoveAfter - time.Second)); len(got.Writes) != 0 {
		t.Errorf("before removeAfter from the reading the pass writes %d messages, want none", len(got.Writes))
	}
	if got := l.Due(start.Add(testRemoveAfter)); len(got.Writes) != 2 {
		t.Errorf("removeAfter from the reading the pass writes %d messages, want the 2 tombstones of the closed market", len(got.Writes))
	}
	if err := l.RestoreRemoval("home"); !errors.Is(err, ErrInvalid) {
		t.Errorf("a tombstone of the key home = %v, want ErrInvalid", err)
	}
}
