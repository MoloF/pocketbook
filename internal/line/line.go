// Package line is line-service: it turns the raw odds of the feed into the
// line, keeps the line in memory, publishes every state of a selection to
// line.odds and keeps the catalog of events in Redis (MEC-LINE).
package line

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The statuses of a market, as line-service decides them (DEC-100114).
const (
	open      = linev1.MarketStatus_MARKET_STATUS_OPEN
	suspended = linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	closed    = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

// ErrInvalid means that a message of the feed can never be applied: an
// identifier that is no UUID, a version below 1, raw odds that are no number
// above 1. The consumer sends it to the dead-letter topic of its topic.
var ErrInvalid = errors.New("line: not an update the line can apply")

// Line is the line: the last state of every selection, in memory. It is
// not kept anywhere else but line.odds, where every state goes, and is read
// back from there when the service starts (MEC-LINE).
//
// The service decides the status of a market itself (DEC-100114):
//
//   - A selection with fresh odds from the feed is OPEN.
//   - A match the feed has said nothing about for suspendAfter is SUSPENDED:
//     every open selection of it. A selection opens again with its next
//     odds.
//   - A market whose result has come is CLOSED, for good: odds that come
//     later change nothing.
//   - A closed market is forgotten removeAfter after it closed, its
//     selections with a tombstone each. The line keeps nothing of them, so
//     its memory holds the live matches and the ones that closed a moment
//     ago, and no more (DEC-100115).
//   - A match the feed has said nothing about for forgetAfter is forgotten
//     the same way, whatever its markets: a match that never gets its
//     result, because the feed died or dropped it, would otherwise stay
//     suspended for ever (DEC-100118). Should the feed speak of it again,
//     it comes back with its fresh odds.
//
// A selection the line does not know enters it only with odds the feed
// sent less than removeAfter ago. The feed sends no odds of a market after
// its result, so odds that arrive after the market was forgotten were sent
// more than removeAfter before: they belong to a market that is over, and
// would bring a selection back open after the end of its match.
//
// The version of a state is the line's own: the state before it plus 1, for
// a change of the odds and of the status alike. The version of the feed is
// kept beside it, and an update of the feed that is not newer than that
// changes nothing, a repeat after a restart included.
//
// A state Kafka did not confirm may have reached line.odds all the same. Its
// version is used up, so the next state of the selection is newer than it
// whatever the copies hold; and a selection whose first state was such a
// one stays in the line, so the line can still suspend, close and forget
// what the copies may have. Its version of the feed is not taken as applied:
// the update tried again writes it once more.
//
// The methods that decide take nothing from the line and give back the
// writes a change makes; commit applies them once Kafka has them. One
// change is decided, sent and committed at a time (service.change).
type Line struct {
	margin       decimal.Decimal
	suspendAfter time.Duration
	removeAfter  time.Duration
	forgetAfter  time.Duration

	mu         sync.Mutex
	selections map[uuid.UUID]*selection
	events     map[uuid.UUID]*event
	// closing are the closed markets in the order they closed: the pass
	// forgets them from the front.
	closing []marketKey
	// changed are the events whose entry in the catalog is not up to date:
	// a selection came or went, or a status changed.
	changed map[uuid.UUID]bool
}

// state is a state of a selection, the content of one LineUpdated.
type state struct {
	selection, event, market uuid.UUID
	// odds with the margin, a decimal string with two places.
	odds        string
	status      linev1.MarketStatus
	version     int64
	feedVersion int64
}

type selection struct {
	// state is the last state Kafka confirmed.
	state state
	// version is the last version handed to Kafka for the selection: that
	// of state, or of a later state whose write failed. A failed write may
	// still have reached the topic, so its version is never used again: the
	// next state gets version + 1.
	version int64
}

type event struct {
	// heardAt is when the service last had odds of the match from the feed.
	heardAt time.Time
	markets map[uuid.UUID]*market
}

type market struct {
	selections map[uuid.UUID]bool
	// closedAt is when the result of the market came, or when the line was
	// read back with the market closed; zero while the market is not
	// closed.
	closedAt time.Time
}

// write is one message of line.odds: a state of a selection, or its
// tombstone when state is nil.
type write struct {
	selection uuid.UUID
	state     *state
}

// change is what one message of the feed, or one pass over the line, does to
// the line.
type change struct {
	writes []write
	// heard is the match the feed spoke of, uuid.Nil when none.
	heard uuid.UUID
	// closes is the market a result closed; zero when none.
	closes marketKey
	// forgets are the closed markets the pass forgets with the tombstones of
	// their last selections, or that never had one: the first ones of
	// closing.
	forgets []marketKey
	// drops are the matches the pass forgets because the feed has been
	// silent about them for forgetAfter, with the tombstones of all their
	// selections.
	drops []uuid.UUID
	// stale: an update of the feed that changes nothing; late: one of those,
	// refused by its age for a selection the line does not know.
	stale, late bool
}

type marketKey struct{ event, market uuid.UUID }

// NewLine returns an empty line.
func NewLine(margin decimal.Decimal, suspendAfter, removeAfter, forgetAfter time.Duration) *Line {
	return &Line{
		margin:       margin,
		suspendAfter: suspendAfter,
		removeAfter:  removeAfter,
		forgetAfter:  forgetAfter,
		selections:   map[uuid.UUID]*selection{},
		events:       map[uuid.UUID]*event{},
		changed:      map[uuid.UUID]bool{},
	}
}

// Selections returns how many selections the line holds.
func (l *Line) Selections() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.selections)
}

// onOdds decides what an update of the feed changes, at the time now.
func (l *Line) onOdds(update *feedv1.OddsReceived, now time.Time) (change, error) {
	eventID, err := parseID("event_id", update.GetEventId())
	if err != nil {
		return change{}, err
	}
	marketID, err := parseID("market_id", update.GetMarketId())
	if err != nil {
		return change{}, err
	}
	selectionID, err := parseID("selection_id", update.GetSelectionId())
	if err != nil {
		return change{}, err
	}
	feedVersion := update.GetEnvelope().GetEntityVersion()
	if feedVersion < 1 {
		return change{}, fmt.Errorf("%w: the odds of the selection %s have the version %d, versions start at 1", ErrInvalid, selectionID, feedVersion)
	}
	sent := update.GetEnvelope().GetOccurredAt()
	if sent == nil {
		return change{}, fmt.Errorf("%w: the odds of the selection %s do not say when the feed sent them", ErrInvalid, selectionID)
	}
	raw, err := parseRawOdds(update.GetRawOdds())
	if err != nil {
		return change{}, fmt.Errorf("%w: the selection %s: %w", ErrInvalid, selectionID, err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	c := change{heard: eventID, stale: true}
	current := l.selections[selectionID]
	switch {
	case current != nil && (current.state.event != eventID || current.state.market != marketID):
		return change{}, fmt.Errorf("%w: the selection %s is in the market %s of the match %s, not in the market %s of the match %s",
			ErrInvalid, selectionID, current.state.market, current.state.event, marketID, eventID)
	case current != nil && current.state.status == closed, l.isClosed(eventID, marketID):
		return c, nil
	case current != nil && feedVersion <= current.state.feedVersion:
		return c, nil
	case current == nil && now.Sub(sent.AsTime()) > l.removeAfter:
		c.late = true
		return c, nil
	}
	next := state{
		selection:   selectionID,
		event:       eventID,
		market:      marketID,
		odds:        withMargin(raw, l.margin),
		status:      open,
		version:     1,
		feedVersion: feedVersion,
	}
	if current != nil {
		next.version = current.version + 1
	}
	c.writes, c.stale = []write{{selection: selectionID, state: &next}}, false
	return c, nil
}

// onResult decides what a result of the feed changes: its market closes.
func (l *Line) onResult(result *feedv1.ResultReported) (change, error) {
	eventID, err := parseID("event_id", result.GetEventId())
	if err != nil {
		return change{}, err
	}
	marketID, err := parseID("market_id", result.GetMarketId())
	if err != nil {
		return change{}, err
	}
	if version := result.GetEnvelope().GetEntityVersion(); version < 1 {
		return change{}, fmt.Errorf("%w: the result of the market %s has the version %d, versions start at 1", ErrInvalid, marketID, version)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	c := change{closes: marketKey{eventID, marketID}}
	ev := l.events[eventID]
	if ev == nil {
		// The line has no odds of the match: nothing to close, and odds
		// that come late are kept out by their age.
		return c, nil
	}
	if m := ev.markets[marketID]; m != nil {
		for _, id := range sortedIDs(m.selections) {
			current := l.selections[id]
			if current.state.status == closed {
				continue
			}
			next := current.state
			next.status, next.version = closed, current.version+1
			c.writes = append(c.writes, write{selection: id, state: &next})
		}
	}
	return c, nil
}

// due decides what the pass over the line at the time now changes: the
// markets closed for removeAfter are forgotten, their selections with
// tombstones; the matches the feed has been silent about for forgetAfter are
// forgotten the same way; the open selections of the other matches it is
// silent about are suspended.
func (l *Line) due(now time.Time) change {
	l.mu.Lock()
	defer l.mu.Unlock()
	var c change
	dropped := map[uuid.UUID]bool{}
	for _, eventID := range sortedIDs(l.events) {
		if now.Sub(l.events[eventID].heardAt) > l.forgetAfter {
			dropped[eventID] = true
			c.drops = append(c.drops, eventID)
		}
	}
	for _, key := range l.closing {
		m := l.marketAt(key)
		// A key whose market is gone, or is no longer the closed one,
		// because its match was forgotten and came back, is only taken
		// off the queue.
		closedHere := m != nil && !m.closedAt.IsZero() && !dropped[key.event]
		if closedHere && now.Sub(m.closedAt) < l.removeAfter {
			break
		}
		if closedHere {
			for _, id := range sortedIDs(m.selections) {
				c.writes = append(c.writes, write{selection: id})
			}
		}
		c.forgets = append(c.forgets, key)
	}
	for _, eventID := range c.drops {
		ev := l.events[eventID]
		for _, marketID := range sortedIDs(ev.markets) {
			for _, id := range sortedIDs(ev.markets[marketID].selections) {
				c.writes = append(c.writes, write{selection: id})
			}
		}
	}
	for _, eventID := range sortedIDs(l.events) {
		ev := l.events[eventID]
		if dropped[eventID] || now.Sub(ev.heardAt) <= l.suspendAfter {
			continue
		}
		for _, marketID := range sortedIDs(ev.markets) {
			m := ev.markets[marketID]
			if !m.closedAt.IsZero() {
				continue
			}
			for _, id := range sortedIDs(m.selections) {
				current := l.selections[id]
				if current.state.status != open {
					continue
				}
				next := current.state
				next.status, next.version = suspended, current.version+1
				c.writes = append(c.writes, write{selection: id, state: &next})
			}
		}
	}
	return c
}

// marketAt returns the market, nil when the line no longer has it. The
// caller holds mu.
func (l *Line) marketAt(key marketKey) *market {
	ev := l.events[key.event]
	if ev == nil {
		return nil
	}
	return ev.markets[key.market]
}

// commit applies a change of which Kafka has confirmed the first confirmed
// writes, at the time now. A write that was not confirmed is not applied,
// and its version is used up. The rest of the change, what the feed spoke of
// and what it closed and forgot, is applied only when every write was
// confirmed: otherwise the change is decided again, from the message of the
// feed that is tried again or from the next pass.
func (l *Line) commit(c change, confirmed int, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, w := range c.writes {
		switch {
		case i >= confirmed && w.state == nil:
			// A tombstone not confirmed: the selection stays, and the next
			// pass writes its tombstone again.
		case i >= confirmed && l.selections[w.selection] == nil:
			unconfirmed := *w.state
			unconfirmed.feedVersion = 0
			l.put(unconfirmed, now)
		case i >= confirmed:
			current := l.selections[w.selection]
			current.version = max(current.version, w.state.version)
		case w.state == nil:
			l.remove(w.selection)
		default:
			l.put(*w.state, now)
		}
	}
	if confirmed < len(c.writes) {
		return
	}
	if ev := l.events[c.heard]; ev != nil {
		ev.heardAt = now
	}
	if c.closes.event != uuid.Nil {
		if ev := l.events[c.closes.event]; ev != nil {
			l.close(c.closes, now)
		}
	}
	// The markets forgotten are the first ones of closing: the turn lets
	// nothing close a market between the decision and this.
	for _, key := range c.forgets {
		l.forget(key)
	}
	l.closing = l.closing[len(c.forgets):]
	for _, id := range c.drops {
		delete(l.events, id)
		l.changed[id] = true
	}
}

// close marks the market closed at the time now and puts it at the end of
// closing, once. The caller holds mu, and the match is in the line.
func (l *Line) close(key marketKey, now time.Time) {
	m := l.events[key.event].marketOf(key.market)
	if !m.closedAt.IsZero() {
		return
	}
	m.closedAt = now
	l.closing = append(l.closing, key)
	l.changed[key.event] = true
}

// put keeps a state of a selection, the selection, its market and its match
// coming into the line with their first state. The caller holds mu.
func (l *Line) put(next state, now time.Time) {
	current := l.selections[next.selection]
	if current == nil {
		current = &selection{}
		l.selections[next.selection] = current
		ev := l.events[next.event]
		if ev == nil {
			ev = &event{heardAt: now, markets: map[uuid.UUID]*market{}}
			l.events[next.event] = ev
		}
		ev.marketOf(next.market).selections[next.selection] = true
		l.changed[next.event] = true
	}
	if current.state.status != next.status {
		l.changed[next.event] = true
	}
	current.state = next
	current.version = max(current.version, next.version)
}

// remove takes a selection out of the line. The caller holds mu.
func (l *Line) remove(id uuid.UUID) {
	current := l.selections[id]
	if current == nil {
		return
	}
	delete(l.selections, id)
	if ev := l.events[current.state.event]; ev != nil {
		if m := ev.markets[current.state.market]; m != nil {
			delete(m.selections, id)
		}
	}
	l.changed[current.state.event] = true
}

// forget takes a closed market out of the line once its selections are gone,
// and its match with its last market. The caller holds mu.
func (l *Line) forget(key marketKey) {
	ev := l.events[key.event]
	if ev == nil {
		return
	}
	if m := ev.markets[key.market]; m != nil && len(m.selections) == 0 {
		delete(ev.markets, key.market)
	}
	if len(ev.markets) == 0 {
		delete(l.events, key.event)
	}
	l.changed[key.event] = true
}

// marketOf returns the market of the match, made empty when the match has
// none yet.
func (ev *event) marketOf(id uuid.UUID) *market {
	m := ev.markets[id]
	if m == nil {
		m = &market{selections: map[uuid.UUID]bool{}}
		ev.markets[id] = m
	}
	return m
}

// isClosed tells whether the market has its result. The caller holds mu.
func (l *Line) isClosed(eventID, marketID uuid.UUID) bool {
	ev := l.events[eventID]
	if ev == nil {
		return false
	}
	m := ev.markets[marketID]
	return m != nil && !m.closedAt.IsZero()
}

// restoreState keeps a state read back from line.odds at the time now: of
// a selection, the state with the greatest version. The selection of a
// closed market waits for its tombstone removeAfter from now, as if the
// result had come now: the line does not know when it came. Its match was
// heard of last when the latest of its states was written.
func (l *Line) restoreState(update *linev1.LineUpdated, now time.Time) error {
	next, err := readState(update)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if current := l.selections[next.selection]; current != nil && current.state.version >= next.version {
		return nil
	}
	if current := l.selections[next.selection]; current != nil && (current.state.event != next.event || current.state.market != next.market) {
		// A selection does not move; were it to, it would be kept once.
		l.remove(next.selection)
	}
	_, known := l.events[next.event]
	l.put(next, now)
	if next.status == closed {
		l.close(marketKey{next.event, next.market}, now)
	}
	// The match was last heard of when its last state was written, not when
	// the service started: a service that restarts more often than
	// forgetAfter would otherwise never forget a match the feed dropped.
	if written := update.GetEnvelope().GetOccurredAt(); written != nil {
		if ev := l.events[next.event]; !known || written.AsTime().After(ev.heardAt) {
			ev.heardAt = written.AsTime()
		}
	}
	return nil
}

// restoreRemoval applies a tombstone read back from line.odds: its key is
// the selection.
func (l *Line) restoreRemoval(key string) error {
	id, err := uuid.Parse(key)
	if err != nil {
		return fmt.Errorf("%w: the tombstone of %q, which is no UUID", ErrInvalid, key)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	current := l.selections[id]
	if current == nil {
		return nil
	}
	l.remove(id)
	l.forget(marketKey{current.state.event, current.state.market})
	return nil
}

// readState reads a state of a selection out of its event of line.odds.
func readState(update *linev1.LineUpdated) (state, error) {
	selectionID, err := parseID("selection_id", update.GetSelectionId())
	if err != nil {
		return state{}, err
	}
	eventID, err := parseID("event_id", update.GetEventId())
	if err != nil {
		return state{}, err
	}
	marketID, err := parseID("market_id", update.GetMarketId())
	if err != nil {
		return state{}, err
	}
	version := update.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return state{}, fmt.Errorf("%w: the selection %s has the version %d in line.odds", ErrInvalid, selectionID, version)
	}
	switch update.GetMarketStatus() {
	case open, suspended, closed:
	default:
		return state{}, fmt.Errorf("%w: the selection %s has the status %s in line.odds", ErrInvalid, selectionID, update.GetMarketStatus())
	}
	return state{
		selection:   selectionID,
		event:       eventID,
		market:      marketID,
		odds:        update.GetOdds(),
		status:      update.GetMarketStatus(),
		version:     version,
		feedVersion: update.GetFeedVersion(),
	}, nil
}

func parseID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: %s %q is not a UUID", ErrInvalid, field, value)
	}
	return id, nil
}

// sortedIDs returns the keys of a map in one order: a change lists its
// writes the same way every time.
func sortedIDs[V any](m map[uuid.UUID]V) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	return ids
}
