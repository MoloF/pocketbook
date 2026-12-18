package line

import (
	"fmt"
	"time"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// State is a selection's state, the content of one LineUpdated.
type State struct {
	Selection ids.SelectionID
	Event     ids.MatchID
	Market    ids.MarketID
	// Odds are the odds with the margin, a decimal string with two places.
	Odds   string
	Status Status
	// Version is the line's own: it grows with every state of the
	// selection. FeedVersion is the version of the feed's odds.
	Version     int64
	FeedVersion int64
}

// Write is one message of line.odds: a selection's state, or its tombstone
// when State is nil.
type Write struct {
	Selection ids.SelectionID
	State     *State
}

// Change is what one message of the feed, or one pass, does to the line:
// the writes to line.odds, in order, and what Commit keeps once Kafka has
// all of them.
type Change struct {
	Writes []Write
	// Stale is an update of the feed that changes nothing; Late is one of
	// those, refused by its age for a selection the line does not know.
	Stale, Late bool

	// heard is the match the feed spoke of, zero when none.
	heard ids.MatchID
	// closes is the market a result closed; zero when none.
	closes marketKey
	// forgets are the first markets of closing, which the pass forgets.
	forgets []marketKey
	// drops are the matches the feed has been silent about for forgetAfter.
	drops []ids.MatchID
	// orphans are the descriptions of matches the line does not have that
	// the feed has not renewed for forgetAfter.
	orphans []ids.MatchID
}

// OnOdds decides what an update of the feed changes at the time now.
func (l *Line) OnOdds(update *feedv1.OddsReceived, now time.Time) (Change, error) {
	o, err := readOdds(update)
	if err != nil {
		return Change{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	c := Change{heard: o.event, Stale: true}
	current := l.selections[o.selection]
	switch {
	case current != nil && (current.state.Event != o.event || current.state.Market != o.market):
		return Change{}, fmt.Errorf("%w: the selection %s is in the market %s of the match %s, not in the market %s of the match %s",
			ErrInvalid, o.selection, current.state.Market, current.state.Event, o.market, o.event)
	case current != nil && current.state.Status == Closed, l.isClosed(o.event, o.market):
		return c, nil
	case current != nil && o.feedVersion <= current.state.FeedVersion:
		return c, nil
	case current == nil && now.Sub(o.sent) > l.removeAfter:
		c.Late = true
		return c, nil
	}
	next := State{
		Selection:   o.selection,
		Event:       o.event,
		Market:      o.market,
		Odds:        withMargin(o.raw, l.margin),
		Status:      Open,
		Version:     1,
		FeedVersion: o.feedVersion,
	}
	if current != nil {
		next.Version = current.version + 1
	}
	c.Writes, c.Stale = []Write{{Selection: o.selection, State: &next}}, false
	return c, nil
}

// OnResult decides what a result of the feed changes: its market closes.
func (l *Line) OnResult(result *feedv1.ResultReported) (Change, error) {
	key, err := readResult(result)
	if err != nil {
		return Change{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	c := Change{closes: key}
	ev := l.events[key.event]
	if ev == nil {
		// The line has no odds of the match: nothing to close, and odds
		// that come late are kept out by their age.
		return c, nil
	}
	if m := ev.markets[key.market]; m != nil {
		for _, id := range sortedIDs(m.selections) {
			if current := l.selections[id]; current.state.Status != Closed {
				c.Writes = append(c.Writes, current.restated(Closed))
			}
		}
	}
	return c, nil
}

// Due decides what the pass over the line at the time now changes: the
// markets closed for removeAfter are forgotten, their selections with
// tombstones; the matches the feed has been silent about for forgetAfter
// are forgotten the same way; the open selections of the other matches it
// has been silent about for suspendAfter are suspended.
func (l *Line) Due(now time.Time) Change {
	l.mu.Lock()
	defer l.mu.Unlock()
	var c Change
	dropped := map[ids.MatchID]bool{}
	for _, id := range sortedIDs(l.events) {
		if now.Sub(l.events[id].heardAt) > l.forgetAfter {
			dropped[id] = true
			c.drops = append(c.drops, id)
		}
	}
	c.Writes, c.forgets = l.closedFor(now, dropped)
	for _, id := range c.drops {
		ev := l.events[id]
		for _, marketID := range sortedIDs(ev.markets) {
			c.Writes = append(c.Writes, tombstones(ev.markets[marketID].selections)...)
		}
	}
	for _, id := range sortedIDs(l.descriptions) {
		if l.isOrphan(id, now) {
			c.orphans = append(c.orphans, id)
		}
	}
	c.Writes = append(c.Writes, l.silentFor(now, dropped)...)
	return c
}

// closedFor returns the tombstones of the markets closed for removeAfter at
// the time now, and the front of closing the pass takes off with them. A
// key whose market is gone, or is no longer the closed one because its
// match was forgotten and came back, is only taken off; so is the key of a
// match dropped now, whose tombstones the drop writes. The caller holds mu.
func (l *Line) closedFor(now time.Time, dropped map[ids.MatchID]bool) (writes []Write, forgets []marketKey) {
	for _, key := range l.closing {
		m := l.marketAt(key)
		closedHere := m != nil && !m.closedAt.IsZero() && !dropped[key.event]
		if closedHere && now.Sub(m.closedAt) < l.removeAfter {
			break
		}
		if closedHere {
			writes = append(writes, tombstones(m.selections)...)
		}
		forgets = append(forgets, key)
	}
	return writes, forgets
}

// silentFor returns the suspended states of the open selections of the
// matches the feed has been silent about for suspendAfter at the time now,
// in the markets still open; a dropped match is left to its tombstones. The
// caller holds mu.
func (l *Line) silentFor(now time.Time, dropped map[ids.MatchID]bool) []Write {
	var writes []Write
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
				if current := l.selections[id]; current.state.Status == Open {
					writes = append(writes, current.restated(Suspended))
				}
			}
		}
	}
	return writes
}

// restated is the selection's last state with another status, under the
// next version.
func (s *selection) restated(status Status) Write {
	next := s.state
	next.Status, next.Version = status, s.version+1
	return Write{Selection: next.Selection, State: &next}
}

// tombstones returns a tombstone for each of the selections, in order.
func tombstones(selections map[ids.SelectionID]bool) []Write {
	writes := make([]Write, 0, len(selections))
	for _, id := range sortedIDs(selections) {
		writes = append(writes, Write{Selection: id})
	}
	return writes
}

// Commit keeps a change of which Kafka has confirmed the first confirmed
// writes, at the time now. A write that was not confirmed is not kept, and
// its version is used up. The rest of the change, what the feed spoke of and
// what it closed and forgot, is kept only when every write was confirmed:
// otherwise the change is decided again, from the message of the feed that
// is tried again or from the next pass.
func (l *Line) Commit(c Change, confirmed int, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, w := range c.Writes {
		if i < confirmed {
			l.keep(w, now)
		} else {
			l.keepUnconfirmed(w, now)
		}
	}
	if confirmed < len(c.Writes) {
		return
	}
	if ev := l.events[c.heard]; ev != nil {
		ev.heardAt = now
	}
	if c.closes.event != (ids.MatchID{}) && l.events[c.closes.event] != nil {
		l.close(c.closes, now)
	}
	// The markets forgotten are the first ones of closing: one change at a
	// time lets nothing close a market between the decision and this.
	for _, key := range c.forgets {
		l.forget(key)
	}
	l.closing = l.closing[len(c.forgets):]
	for _, id := range c.drops {
		delete(l.events, id)
		delete(l.descriptions, id)
		l.changed[id] = true
	}
	// A description renewed since the decision is no orphan any more.
	for _, id := range c.orphans {
		if l.isOrphan(id, now) {
			delete(l.descriptions, id)
		}
	}
}

// keep applies a write Kafka confirmed. The caller holds mu.
func (l *Line) keep(w Write, now time.Time) {
	if w.State == nil {
		l.remove(w.Selection)
		return
	}
	l.put(*w.State, now)
}

// keepUnconfirmed keeps what a write Kafka did not confirm leaves behind.
// The write may have reached the topic all the same: its version is used
// up, and a selection whose first state it was stays in the line with the
// feed's version 0, so the line can still suspend, close and forget what
// the copies may hold, and the update tried again writes it once more. The
// caller holds mu.
func (l *Line) keepUnconfirmed(w Write, now time.Time) {
	if w.State == nil {
		// The selection stays, and the next pass writes its tombstone again.
		return
	}
	current := l.selections[w.Selection]
	if current == nil {
		unconfirmed := *w.State
		unconfirmed.FeedVersion = 0
		l.put(unconfirmed, now)
		return
	}
	current.version = max(current.version, w.State.Version)
}
