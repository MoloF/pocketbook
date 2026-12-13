package line

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The rules of the line without Kafka: what a message of the feed or a pass
// decides, and what a commit keeps. The writer runs them the same way with
// a write to line.odds between the two.

const (
	testSuspendAfter = 10 * time.Second
	testRemoveAfter  = 30 * time.Second
	testForgetAfter  = 10 * time.Minute
)

var start = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

// match is one match of a test: two markets of two selections each.
type match struct {
	event      uuid.UUID
	markets    [2]uuid.UUID
	selections [2][2]uuid.UUID
}

func newMatch() match {
	m := match{event: uuid.Must(uuid.NewV7())}
	for i := range m.markets {
		m.markets[i] = uuid.Must(uuid.NewV7())
		for j := range m.selections[i] {
			m.selections[i][j] = uuid.Must(uuid.NewV7())
		}
	}
	return m
}

// odds is an update of the feed for selection j of market i, sent at sent.
func (m match) odds(i, j int, raw string, version int64, sent time.Time) *feedv1.OddsReceived {
	return &feedv1.OddsReceived{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.New(sent)},
		EventId:     m.event.String(),
		MarketId:    m.markets[i].String(),
		SelectionId: m.selections[i][j].String(),
		RawOdds:     raw,
	}
}

func (m match) result(i int) *feedv1.ResultReported {
	return &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, OccurredAt: timestamppb.New(start)},
		EventId:  m.event.String(),
		MarketId: m.markets[i].String(),
	}
}

func newTestLine() *Line {
	return NewLine(decimal.RequireFromString("0.05"), testSuspendAfter, testRemoveAfter, testForgetAfter)
}

// applied decides and commits a change as if Kafka confirmed all of it, and
// returns its writes.
func applied(t *testing.T, l *Line, c change, err error, now time.Time) []write {
	t.Helper()
	if err != nil {
		t.Fatalf("the change was refused: %v", err)
	}
	l.commit(c, len(c.writes), now)
	return c.writes
}

func applyOdds(t *testing.T, l *Line, update *feedv1.OddsReceived, now time.Time) []write {
	t.Helper()
	c, err := l.onOdds(update, now)
	return applied(t, l, c, err, now)
}

// stateIn returns the state a write carries, and fails the test when the
// write is a tombstone: a check that fails, not a panic that stops the
// package.
func stateIn(t *testing.T, w write) state {
	t.Helper()
	if w.state == nil {
		t.Fatalf("the write of the selection %s is a tombstone, want a state", w.selection)
	}
	return *w.state
}

// stateOf returns the state the line keeps for the selection; ok is false
// when the line does not have it.
func stateOf(l *Line, id uuid.UUID) (state, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.selections[id]
	if s == nil {
		return state{}, false
	}
	return s.state, true
}

// Odds with the margin of the house: raw / (1 + margin), rounded down to two
// places, never below 1.01.
func TestMargin(t *testing.T) {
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
			margin, err := parseMargin(tt.margin)
			if err != nil {
				t.Fatal(err)
			}
			if got := withMargin(raw, margin); got != tt.want {
				t.Errorf("withMargin(%s, %s) = %s, want %s", tt.raw, tt.margin, got, tt.want)
			}
		})
	}
}

// What the feed sends and the line cannot take goes to feed.odds.dlq: the
// consumer sends what the line refuses with ErrInvalid there.
func TestUpdatesTheLineCannotTakeAreInvalid(t *testing.T) {
	m := newMatch()
	tests := []struct {
		name   string
		update func() *feedv1.OddsReceived
	}{
		{"raw odds of 1", func() *feedv1.OddsReceived { return m.odds(0, 0, "1", 1, start) }},
		{"raw odds of 1.00", func() *feedv1.OddsReceived { return m.odds(0, 0, "1.00", 1, start) }},
		{"raw odds below 1", func() *feedv1.OddsReceived { return m.odds(0, 0, "0.95", 1, start) }},
		{"raw odds that are no number", func() *feedv1.OddsReceived { return m.odds(0, 0, "evens", 1, start) }},
		{"raw odds with an exponent", func() *feedv1.OddsReceived { return m.odds(0, 0, "2e0", 1, start) }},
		{"no raw odds", func() *feedv1.OddsReceived { return m.odds(0, 0, "", 1, start) }},
		{"version zero", func() *feedv1.OddsReceived { return m.odds(0, 0, "2", 0, start) }},
		{"a selection that is no UUID", func() *feedv1.OddsReceived {
			u := m.odds(0, 0, "2", 1, start)
			u.SelectionId = "home"
			return u
		}},
		{"a match that is no UUID", func() *feedv1.OddsReceived {
			u := m.odds(0, 0, "2", 1, start)
			u.EventId = ""
			return u
		}},
		{"no time it was sent", func() *feedv1.OddsReceived {
			u := m.odds(0, 0, "2", 1, start)
			u.Envelope.OccurredAt = nil
			return u
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLine()
			if _, err := l.onOdds(tt.update(), start); !errors.Is(err, ErrInvalid) {
				t.Errorf("onOdds = %v, want ErrInvalid", err)
			}
		})
	}
	t.Run("a result of version zero", func(t *testing.T) {
		r := m.result(0)
		r.Envelope.EntityVersion = 0
		if _, err := newTestLine().onResult(r); !errors.Is(err, ErrInvalid) {
			t.Errorf("onResult = %v, want ErrInvalid", err)
		}
	})
}

// T-0011 AC-03: an update whose version of the feed is not greater than the
// one the line has changes nothing and writes nothing to line.odds; a
// greater one is applied, with the next version of the line.
func TestUpdateNotNewerChangesNothing(t *testing.T) {
	m := newMatch()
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
				applyOdds(t, l, m.odds(0, 0, "2.00", version, start), start)
			}
			before, _ := stateOf(l, m.selections[0][0])

			c, err := l.onOdds(m.odds(0, 0, "3.00", tt.next, start), start)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(c.writes) == 1; got != tt.wantWrite {
				t.Fatalf("the update writes %d messages to line.odds, want a write: %v", len(c.writes), tt.wantWrite)
			}
			if c.stale == tt.wantWrite {
				t.Errorf("stale = %v, want %v", c.stale, !tt.wantWrite)
			}
			l.commit(c, len(c.writes), start)

			after, _ := stateOf(l, m.selections[0][0])
			if after.feedVersion != tt.wantFeed || after.version != tt.wantLine {
				t.Errorf("versions after the update: feed %d, line %d; want feed %d, line %d", after.feedVersion, after.version, tt.wantFeed, tt.wantLine)
			}
			if !tt.wantWrite && after != before {
				t.Errorf("the update changed the line: %+v, then %+v", before, after)
			}
			if tt.wantWrite && after.odds != "2.85" {
				t.Errorf("the odds are %s, want 2.85: 3.00 with the margin", after.odds)
			}
		})
	}
}

// A write Kafka did not confirm may have reached the topic all the same: its
// version is used up, and the state written next takes a greater one.
func TestVersionOfAWriteThatFailedIsNotUsedAgain(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	applyOdds(t, l, m.odds(0, 0, "2.00", 1, start), start)

	c, err := l.onOdds(m.odds(0, 0, "2.50", 2, start), start)
	if err != nil {
		t.Fatal(err)
	}
	l.commit(c, 0, start)
	if got, _ := stateOf(l, m.selections[0][0]); got.odds != "1.90" || got.version != 1 {
		t.Fatalf("after the failed write the line has %+v, want the state of version 1 kept", got)
	}

	// The silence of the match comes before the update is tried again.
	writes := applied(t, l, l.due(start.Add(testSuspendAfter+time.Second)), nil, start.Add(testSuspendAfter+time.Second))
	if len(writes) != 1 || stateIn(t, writes[0]).version != 3 {
		t.Fatalf("the suspension writes %+v, want version 3: version 2 may be in the topic", writes)
	}
	again := applyOdds(t, l, m.odds(0, 0, "2.50", 2, start), start.Add(testSuspendAfter+2*time.Second))
	if len(again) != 1 || stateIn(t, again[0]).version != 4 || stateIn(t, again[0]).status != open {
		t.Errorf("the update tried again writes %+v, want version 4, open", again)
	}
}

// DEC-100114: the feed silent about a match for suspendAfter suspends its
// open selections; a selection opens again with its next odds.
func TestSilenceOfTheFeedSuspendsTheMatch(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	for i := range 2 {
		for j := range 2 {
			applyOdds(t, l, m.odds(i, j, "2.00", 1, start), start)
		}
	}
	if writes := l.due(start.Add(testSuspendAfter)).writes; len(writes) != 0 {
		t.Fatalf("after exactly %s of silence the pass writes %d states, want none", testSuspendAfter, len(writes))
	}
	later := start.Add(testSuspendAfter + time.Second)
	writes := applied(t, l, l.due(later), nil, later)
	if len(writes) != 4 {
		t.Fatalf("the pass writes %d states, want the 4 selections of the match suspended", len(writes))
	}
	for _, w := range writes {
		if stateIn(t, w).status != suspended || stateIn(t, w).version != 2 || stateIn(t, w).feedVersion != 1 {
			t.Errorf("the pass writes %+v, want suspended at version 2 with the feed at version 1", *w.state)
		}
	}
	if writes := l.due(later.Add(time.Minute)).writes; len(writes) != 0 {
		t.Errorf("a suspended match is suspended again: %d writes", len(writes))
	}

	// A repeat of old odds is the feed speaking, but no fresh odds.
	applyOdds(t, l, m.odds(0, 0, "2.00", 1, later), later)
	if got, _ := stateOf(l, m.selections[0][0]); got.status != suspended {
		t.Errorf("a repeat opened the selection: %s", got.status)
	}
	reopened := applyOdds(t, l, m.odds(0, 0, "2.40", 2, later), later)
	if len(reopened) != 1 || stateIn(t, reopened[0]).status != open || stateIn(t, reopened[0]).version != 3 {
		t.Errorf("fresh odds write %+v, want the selection open at version 3", reopened)
	}
	if got, _ := stateOf(l, m.selections[0][1]); got.status != suspended {
		t.Errorf("the other selection of the market is %s, want it suspended until its own odds", got.status)
	}
}

// DEC-100114, DEC-100115: a result closes its market for good; the market is
// forgotten removeAfter later, its selections with tombstones, and not
// sooner; odds that come after its result, or late after it was forgotten,
// do not bring a selection back.
func TestResultClosesTheMarketAndItIsForgottenAfterAPause(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	for i := range 2 {
		for j := range 2 {
			applyOdds(t, l, m.odds(i, j, "2.00", 1, start), start)
		}
	}
	closing := start.Add(time.Second)
	c, err := l.onResult(m.result(1))
	writes := applied(t, l, c, err, closing)
	if len(writes) != 2 {
		t.Fatalf("the result writes %d states, want the 2 selections of its market", len(writes))
	}
	for _, w := range writes {
		if stateIn(t, w).status != closed || stateIn(t, w).version != 2 || stateIn(t, w).odds != "1.90" {
			t.Errorf("the result writes %+v, want closed at version 2 with the last odds", *w.state)
		}
	}

	// Closed for good: fresh odds of its selections change nothing, and a
	// result that comes again writes nothing.
	if c, _ := l.onOdds(m.odds(1, 0, "3.00", 2, closing), closing); len(c.writes) != 0 || !c.stale {
		t.Errorf("odds after the result write %d states, want none", len(c.writes))
	}
	if c, _ := l.onResult(m.result(1)); len(c.writes) != 0 {
		t.Errorf("the result again writes %d states, want none", len(c.writes))
	}

	// The open market keeps the match alive in the meantime.
	alive := func(at time.Time) { applyOdds(t, l, m.odds(0, 0, "2.00", int64(at.Sub(start)/time.Second)+2, at), at) }
	almost := closing.Add(testRemoveAfter - time.Second)
	alive(almost)
	if c := l.due(almost); len(c.writes) != 0 || len(c.forgets) != 0 {
		t.Fatalf("%s after the result the pass writes %d messages, want none yet", testRemoveAfter-time.Second, len(c.writes))
	}
	due := closing.Add(testRemoveAfter)
	alive(due)
	c = l.due(due)
	if len(c.writes) != 2 || c.writes[0].state != nil || c.writes[1].state != nil {
		t.Fatalf("%s after the result the pass writes %+v, want the 2 tombstones", testRemoveAfter, c.writes)
	}
	l.commit(c, len(c.writes), due)
	for j := range 2 {
		if _, kept := stateOf(l, m.selections[1][j]); kept {
			t.Errorf("selection %d of the closed market is still in the line", j)
		}
	}
	if got := l.Selections(); got != 2 {
		t.Errorf("the line holds %d selections, want the 2 of the open market", got)
	}
	entries, _, _ := l.catalogEntries(false)
	if entry := entries[m.event]; entry == nil || len(entry.GetMarkets()) != 1 || entry.GetMarkets()[0].GetMarketId() != m.markets[0].String() {
		t.Errorf("the catalog entry of the match is %v, want the open market only", entry)
	}

	// Late odds of the forgotten market: the feed sent them before the
	// result, more than removeAfter ago.
	late := due.Add(time.Second)
	if c, _ := l.onOdds(m.odds(1, 0, "3.00", 2, start), late); len(c.writes) != 0 || !c.stale {
		t.Errorf("late odds of a forgotten market write %+v, want nothing", c.writes)
	}
	// A selection the line does not know enters it with fresh odds.
	other := newMatch()
	if c, _ := l.onOdds(other.odds(0, 0, "2.00", 1, late), late); len(c.writes) != 1 || stateIn(t, c.writes[0]).status != open {
		t.Errorf("fresh odds of a new match write %+v, want it open", c.writes)
	}
}

// A result whose writes Kafka confirmed in part is decided again; in the
// meantime the selection Kafka has closed stays closed: odds that come before
// the result is tried again do not open it.
func TestSelectionClosedByAResultTriedAgainStaysClosed(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	applyOdds(t, l, m.odds(0, 0, "2.00", 1, start), start)
	applyOdds(t, l, m.odds(0, 1, "2.00", 1, start), start)
	c, err := l.onResult(m.result(0))
	if err != nil || len(c.writes) != 2 {
		t.Fatalf("the result writes %d states, %v; want 2", len(c.writes), err)
	}
	l.commit(c, 1, start)
	closedOne, other := 0, 1
	if c.writes[0].selection == m.selections[0][1] {
		closedOne, other = 1, 0
	}

	if c, _ := l.onOdds(m.odds(0, closedOne, "3.00", 2, start), start); len(c.writes) != 0 || !c.stale {
		t.Errorf("odds of the closed selection write %+v, want nothing", c.writes)
	}
	again, err := l.onResult(m.result(0))
	if err != nil || len(again.writes) != 1 || again.writes[0].selection != m.selections[0][other] || stateIn(t, again.writes[0]).version != 3 {
		t.Fatalf("the result tried again writes %+v, %v; want the other selection closed at version 3", again.writes, err)
	}
}

// DEC-100118: a match the feed has been silent about for forgetAfter leaves
// the line and the catalog with a tombstone for each of its selections,
// whatever its markets; a match the feed speaks of in time stays. Should the
// feed speak of it again, fresh odds bring it back from version 1, and old
// odds stay out.
func TestSilentMatchIsForgotten(t *testing.T) {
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
			m := newMatch()
			l := newTestLine()
			for i := range 2 {
				for j := range 2 {
					applyOdds(t, l, m.odds(i, j, "2.00", 1, start), start)
				}
			}
			at := start.Add(tt.silence)
			if tt.closeOne {
				c, err := l.onResult(m.result(1))
				applied(t, l, c, err, at.Add(-time.Second))
			}

			c := l.due(at)
			tombstones, suspensions := 0, 0
			for _, w := range c.writes {
				if w.state == nil {
					tombstones++
				} else if w.state.status == suspended {
					suspensions++
				}
			}
			if tombstones != tt.wantTombstones || suspensions != tt.wantSuspended || (len(c.drops) > 0) != tt.wantDrops {
				t.Fatalf("the pass writes %d tombstones and %d suspensions and forgets %v, want %d, %d and a match forgotten: %v",
					tombstones, suspensions, c.drops, tt.wantTombstones, tt.wantSuspended, tt.wantDrops)
			}
			l.commit(c, len(c.writes), at)
			if !tt.wantDrops {
				return
			}
			if got := l.Selections(); got != 0 {
				t.Errorf("the line holds %d selections, want none", got)
			}
			entries, index, _ := l.catalogEntries(false)
			if entry, listed := entries[m.event]; !listed || entry != nil || len(index.GetEventIds()) != 0 {
				t.Errorf("the catalog has %v under the match and the index %v, want both empty", entry, index.GetEventIds())
			}
			if c := l.due(at.Add(time.Minute)); len(c.writes) != 0 {
				t.Errorf("a later pass writes %d messages, want none", len(c.writes))
			}

			// Old odds of the match stay out; fresh ones bring it back.
			back := at.Add(time.Second)
			if c, _ := l.onOdds(m.odds(0, 0, "2.40", 2, start), back); len(c.writes) != 0 || !c.late {
				t.Errorf("odds sent before the silence write %+v, want them refused by their age", c.writes)
			}
			again := applyOdds(t, l, m.odds(0, 0, "2.40", 2, back), back)
			if len(again) != 1 || stateIn(t, again[0]).version != 1 || stateIn(t, again[0]).status != open {
				t.Errorf("fresh odds after the silence write %+v, want the selection open at version 1", again)
			}
		})
	}
}

// A match read back from line.odds counts as heard of when its last state
// was written, wherever the reading falls. So it is forgotten forgetAfter
// after that state, and a service that restarts more often than
// forgetAfter, a crash loop or frequent deploys, still forgets what a feed
// that died left in the topic. The same holds for the silence: an open
// match whose last state is older than suspendAfter is suspended at the
// first pass after the reading, one written a moment before stays open.
func TestMatchReadBackAndNeverHeardOfIsForgotten(t *testing.T) {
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
		{name: "read back at once", readAt: 0, status: suspended, forgets: true},
		{name: "read back by a restart a minute before the pause ends", readAt: testForgetAfter - time.Minute, status: suspended, forgets: true},
		{name: "read back by a restart after the pause", readAt: testForgetAfter + time.Hour, status: suspended, forgets: true},
		{name: "an open match written longer ago than the silence is suspended at the first pass", readAt: testSuspendAfter + time.Minute, status: open, wantSuspended: 2},
		{name: "an open match written a moment before the restart stays open", readAt: 2 * time.Second, status: open},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newMatch()
			l := newTestLine()
			readAt := start.Add(tt.readAt)
			for i, written := range []time.Time{start.Add(-time.Minute), start} {
				if err := l.restoreState(&linev1.LineUpdated{
					Envelope:    &commonv1.Envelope{EntityVersion: 3, OccurredAt: timestamppb.New(written)},
					SelectionId: m.selections[0][i].String(), EventId: m.event.String(), MarketId: m.markets[0].String(),
					Odds: "1.90", MarketStatus: tt.status, FeedVersion: 2,
				}, readAt); err != nil {
					t.Fatal(err)
				}
			}

			firstPass := readAt.Add(passInterval)
			suspensions := 0
			for _, w := range l.due(firstPass).writes {
				if w.state != nil && w.state.status == suspended {
					suspensions++
				}
			}
			if suspensions != tt.wantSuspended {
				t.Errorf("the first pass after the reading suspends %d selections, want %d", suspensions, tt.wantSuspended)
			}
			if !tt.forgets {
				return
			}

			forgetsAt := start.Add(testForgetAfter + time.Second)
			if readAt.Before(forgetsAt) {
				if c := l.due(forgetsAt.Add(-time.Second)); len(c.drops) != 0 {
					t.Fatalf("the match is forgotten %s after its last state, want it kept until then", testForgetAfter)
				}
			}
			at := forgetsAt
			if readAt.After(at) {
				at = readAt
			}
			c := l.due(at)
			if len(c.drops) != 1 || len(c.writes) != 2 {
				t.Fatalf("the pass writes %d messages and forgets %v, want the two tombstones and the match", len(c.writes), c.drops)
			}
			for _, w := range c.writes {
				if w.state != nil {
					t.Errorf("the pass writes a state of %s, want its tombstone", w.selection)
				}
			}
		})
	}
}

// NB1 of the review: a first state Kafka did not confirm may be in line.odds
// all the same. The selection stays in the line with that state, so that
// the line can suspend, close and forget what the copies may hold; its
// version is used up, and its version of the feed counts as not applied, so
// the update tried again writes it once more, however late that is.
func TestFirstStateKafkaDidNotConfirmStaysInTheLine(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	update := m.odds(0, 0, "2.00", 1, start)
	c, err := l.onOdds(update, start)
	if err != nil || len(c.writes) != 1 {
		t.Fatalf("the first odds write %d states, %v; want 1", len(c.writes), err)
	}
	l.commit(c, 0, start)

	kept, found := stateOf(l, m.selections[0][0])
	if !found || kept.version != 1 || kept.status != open || kept.odds != "1.90" {
		t.Fatalf("the line keeps %+v (found %v), want the state handed to Kafka", kept, found)
	}
	// Kafka is away for longer than the pause: the update tried again is
	// not refused by its age, and takes the next version.
	late := start.Add(testRemoveAfter + time.Minute)
	again := applyOdds(t, l, update, late)
	if len(again) != 1 || stateIn(t, again[0]).version != 2 || stateIn(t, again[0]).feedVersion != 1 {
		t.Fatalf("the update tried again writes %+v, want version 2 with the feed at version 1", again)
	}
	if c, _ := l.onOdds(update, late); len(c.writes) != 0 {
		t.Errorf("the update once confirmed writes %d states again, want none", len(c.writes))
	}
	silent := late.Add(testSuspendAfter + time.Second)
	if writes := applied(t, l, l.due(silent), nil, silent); len(writes) != 1 || stateIn(t, writes[0]).status != suspended || stateIn(t, writes[0]).version != 3 {
		t.Errorf("the silence writes %+v, want the selection suspended at version 3", writes)
	}
}

// A match whose markets are all closed and forgotten leaves the line and the
// catalog: the memory of the line holds the live matches and the ones that
// closed a moment ago.
func TestMatchLeavesTheLineWithItsLastMarket(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	applyOdds(t, l, m.odds(0, 0, "2.00", 1, start), start)
	applyOdds(t, l, m.odds(1, 1, "2.00", 1, start), start)
	for i := range 2 {
		c, err := l.onResult(m.result(i))
		applied(t, l, c, err, start)
	}
	l.catalogEntries(false)

	due := start.Add(testRemoveAfter)
	writes := applied(t, l, l.due(due), nil, due)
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
	entries, index, _ := l.catalogEntries(false)
	if entry, listed := entries[m.event]; !listed || entry != nil {
		t.Errorf("the catalog entry of the match is %v, want it removed", entry)
	}
	if len(index.GetEventIds()) != 0 {
		t.Errorf("the index lists %v, want nothing", index.GetEventIds())
	}
}

// The catalog names every market with its status: CLOSED once it has its
// result, OPEN while a selection of it is open, SUSPENDED when none is.
func TestStatusOfAMarketInTheCatalog(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	for i := range 2 {
		for j := range 2 {
			applyOdds(t, l, m.odds(i, j, "2.00", 1, start), start)
		}
	}
	silent := start.Add(testSuspendAfter + time.Second)
	applied(t, l, l.due(silent), nil, silent)
	applyOdds(t, l, m.odds(0, 1, "2.00", 2, silent), silent)

	entries, index, _ := l.catalogEntries(true)
	if len(index.GetEventIds()) != 1 || index.GetEventIds()[0] != m.event.String() {
		t.Fatalf("the index is %v, want the one match", index.GetEventIds())
	}
	statuses := map[string]linev1.MarketStatus{}
	for _, market := range entries[m.event].GetMarkets() {
		statuses[market.GetMarketId()] = market.GetStatus()
		if len(market.GetSelectionIds()) != 2 {
			t.Errorf("the market %s lists %v, want its 2 selections", market.GetMarketId(), market.GetSelectionIds())
		}
	}
	if statuses[m.markets[0].String()] != open || statuses[m.markets[1].String()] != suspended {
		t.Errorf("the statuses are %v, want market 0 open with one selection open, market 1 suspended", statuses)
	}

	c, err := l.onResult(m.result(1))
	applied(t, l, c, err, silent)
	entries, _, _ = l.catalogEntries(false)
	if got := entries[m.event].GetMarkets()[marketIndex(entries[m.event], m.markets[1])].GetStatus(); got != closed {
		t.Errorf("the market with its result is %s, want closed", got)
	}
}

// The catalog lists the markets with selections in the line: a market the
// line knows only from its result, kept to keep late odds out, is not in it,
// and neither is a match left with nothing else.
func TestCatalogListsMarketsWithSelectionsOnly(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	applyOdds(t, l, m.odds(0, 0, "2.00", 1, start), start)
	c, err := l.onResult(m.result(0))
	applied(t, l, c, err, start)
	later := start.Add(5 * time.Second)
	c, err = l.onResult(m.result(1))
	applied(t, l, c, err, later)

	entries, index, _ := l.catalogEntries(true)
	if entry := entries[m.event]; len(entry.GetMarkets()) != 1 || entry.GetMarkets()[0].GetMarketId() != m.markets[0].String() {
		t.Errorf("the entry of the match is %v, want the market with a selection only", entry)
	}
	if len(index.GetEventIds()) != 1 {
		t.Errorf("the index lists %v, want the match", index.GetEventIds())
	}

	// The market with the selection is forgotten; the one without waits for
	// its own pause, and keeps the match in the line until then.
	due := start.Add(testRemoveAfter)
	applied(t, l, l.due(due), nil, due)
	entries, index, _ = l.catalogEntries(false)
	if entry, listed := entries[m.event]; !listed || entry != nil {
		t.Errorf("the entry of a match with no selection left is %v, want it removed", entry)
	}
	if len(index.GetEventIds()) != 0 {
		t.Errorf("the index lists %v, want nothing", index.GetEventIds())
	}
}

func marketIndex(entry *linev1.CatalogEvent, market uuid.UUID) int {
	for i, m := range entry.GetMarkets() {
		if m.GetMarketId() == market.String() {
			return i
		}
	}
	return -1
}

// Read back from line.odds, the line has the state of the greatest version
// of every selection, none of a tombstone, and a closed market waits
// removeAfter from the reading before it is forgotten.
func TestLineReadBack(t *testing.T) {
	m := newMatch()
	l := newTestLine()
	updated := func(i, j int, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
		return &linev1.LineUpdated{
			Envelope:     &commonv1.Envelope{EntityVersion: version},
			SelectionId:  m.selections[i][j].String(),
			EventId:      m.event.String(),
			MarketId:     m.markets[i].String(),
			Odds:         "1.90",
			MarketStatus: status,
			FeedVersion:  version + 10,
		}
	}
	for _, u := range []*linev1.LineUpdated{
		updated(0, 0, open, 1), updated(0, 0, suspended, 3), updated(0, 0, open, 2),
		updated(0, 1, open, 1),
		updated(1, 0, closed, 4), updated(1, 1, closed, 2),
	} {
		if err := l.restoreState(u, start); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.restoreRemoval(m.selections[0][1].String()); err != nil {
		t.Fatal(err)
	}
	if got, _ := stateOf(l, m.selections[0][0]); got.version != 3 || got.status != suspended || got.feedVersion != 13 {
		t.Errorf("selection 0/0 read back as %+v, want version 3, suspended, the feed at 13", got)
	}
	if _, kept := stateOf(l, m.selections[0][1]); kept {
		t.Error("the selection of the tombstone was read back")
	}
	if got := l.due(start.Add(testRemoveAfter - time.Second)); len(got.writes) != 0 {
		t.Errorf("before removeAfter from the reading the pass writes %d messages, want none", len(got.writes))
	}
	if got := l.due(start.Add(testRemoveAfter)); len(got.writes) != 2 {
		t.Errorf("removeAfter from the reading the pass writes %d messages, want the 2 tombstones of the closed market", len(got.writes))
	}
	if err := l.restoreRemoval("home"); !errors.Is(err, ErrInvalid) {
		t.Errorf("a tombstone of the key home = %v, want ErrInvalid", err)
	}
}

func TestConfigValidate(t *testing.T) {
	valid := Config{
		ShutdownTimeout:     10 * time.Second,
		KafkaBrokers:        []string{"localhost:9092"},
		Margin:              "0.05",
		SuspendAfter:        10 * time.Second,
		RemoveAfter:         30 * time.Second,
		ForgetAfter:         10 * time.Minute,
		CatalogSyncInterval: time.Second,
		NamesTTL:            30 * 24 * time.Hour,
		RedisAddr:           "localhost:6379",
		RedisUser:           "line",
		RedisPassword:       "line",
		RedisPoolSize:       4,
		RedisTimeout:        2 * time.Second,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("the defaults are refused: %v", err)
	}
	tests := []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"no time to stop", func(c *Config) { c.ShutdownTimeout = 0 }, "LINE_SHUTDOWN_TIMEOUT"},
		{"no brokers", func(c *Config) { c.KafkaBrokers = nil }, "LINE_KAFKA_BROKERS"},
		{"a margin that is no number", func(c *Config) { c.Margin = "five" }, "LINE_MARGIN"},
		{"a margin below zero", func(c *Config) { c.Margin = "-0.05" }, "LINE_MARGIN"},
		{"a margin of 1", func(c *Config) { c.Margin = "1" }, "LINE_MARGIN"},
		{"a silence shorter than a pass", func(c *Config) { c.SuspendAfter = 500 * time.Millisecond }, "LINE_SUSPEND_AFTER"},
		{"a pause of 6 s, the time a repeat of the feed may take", func(c *Config) { c.RemoveAfter = 6 * time.Second }, "LINE_REMOVE_AFTER"},
		{"a pause shorter than that", func(c *Config) { c.RemoveAfter = time.Second }, "LINE_REMOVE_AFTER"},
		{"forgetting a silent match before its pause", func(c *Config) { c.ForgetAfter = 30 * time.Second }, "LINE_FORGET_AFTER"},
		{"forgetting a silent match before suspending it", func(c *Config) { c.SuspendAfter, c.ForgetAfter = time.Hour, 50*time.Minute }, "LINE_FORGET_AFTER"},
		{"no sync interval", func(c *Config) { c.CatalogSyncInterval = 0 }, "LINE_CATALOG_SYNC_INTERVAL"},
		{"names that live no time", func(c *Config) { c.NamesTTL = 0 }, "LINE_NAMES_TTL"},
		{"names that live less than a second", func(c *Config) { c.NamesTTL = 999 * time.Millisecond }, "LINE_NAMES_TTL"},
		{"no Redis", func(c *Config) { c.RedisAddr = "" }, "LINE_REDIS_ADDR"},
		{"no user of Redis", func(c *Config) { c.RedisUser = "" }, "LINE_REDIS_USER"},
		{"a pool of none", func(c *Config) { c.RedisPoolSize = 0 }, "LINE_REDIS_POOL_SIZE"},
		{"no time for Redis", func(c *Config) { c.RedisTimeout = 0 }, "LINE_REDIS_TIMEOUT"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)
			err := cfg.Validate()
			if err == nil || !containsName(err.Error(), tt.want) {
				t.Errorf("Validate = %v, want an error about %s", err, tt.want)
			}
		})
	}
	sevenSeconds := valid
	sevenSeconds.RemoveAfter = 7 * time.Second
	if err := sevenSeconds.Validate(); err != nil {
		t.Errorf("LINE_REMOVE_AFTER of 7 s is refused: %v", err)
	}
}

func containsName(text, name string) bool {
	return len(text) >= len(name) && text[:len(name)] == name
}
