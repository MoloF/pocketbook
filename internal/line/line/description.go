package line

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// MatchState is the state a match is described in.
type MatchState int

// The states of a match.
const (
	Prematch MatchState = iota + 1
	Live
	Finished
)

// Match is the feed's last description of a match: a hint for the pages,
// which the line's statuses never follow. It is zero until the feed
// describes the match.
type Match struct {
	Sport, League      string
	HomeTeam, AwayTeam string
	// StartsAt is zero when the feed gives no start.
	StartsAt             time.Time
	State                MatchState
	Period, Minute       int32
	HomeScore, AwayScore int32
}

// Kind is the kind of a market or a selection and its parameter, such as
// "handicap" and "-1.5".
type Kind struct {
	Name, Parameter string
}

// description is the feed's last description of a match: the match, the
// kinds of its markets and those of its selections, each with the market
// the feed has it in.
type description struct {
	version int64
	// written is when the feed wrote it, by occurred_at; heardAt is that,
	// and not later than when the line kept it.
	written, heardAt time.Time
	match            Match
	markets          map[ids.MarketID]Kind
	selections       map[ids.SelectionID]selectionKind
}

type selectionKind struct {
	Kind
	market ids.MarketID
}

// hearAt sets heardAt: when the feed wrote the description, and not later
// than now.
func (d *description) hearAt(now time.Time) {
	d.heardAt = d.written
	if d.heardAt.After(now) {
		d.heardAt = now
	}
}

// selectionIn returns the selection's kind when the description has it in
// the market; a nil description has none.
func (d *description) selectionIn(selectionID ids.SelectionID, marketID ids.MarketID) (Kind, bool) {
	if d == nil {
		return Kind{}, false
	}
	s, has := d.selections[selectionID]
	if !has || s.market != marketID {
		return Kind{}, false
	}
	return s.Kind, true
}

// OnDescription keeps a description of the feed at the time now: a match's
// last one, by its version. A description writes nothing to line.odds; the
// offer of a match the line has changes with it. A description not newer
// than the one kept is stale.
//
// The match is heard of when the feed wrote the description, as when it is
// read back, and not later than now: a backlog's description of a match long
// over is not kept forgetAfter more, and a feed's clock ahead of the line's
// keeps none longer.
func (l *Line) OnDescription(update *feedv1.EventDescribed, now time.Time) (stale bool, err error) {
	eventID, d, err := readDescription(update)
	if err != nil {
		return false, err
	}
	d.hearAt(now)
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.keepDescription(eventID, d), nil
}

// RestoreDescription keeps a description read back from feed.events at the
// time now, heard of as in OnDescription. One of a match that the line read
// back from line.odds does not have, written longer than forgetAfter ago,
// is skipped: the first pass would forget it.
func (l *Line) RestoreDescription(update *feedv1.EventDescribed, now time.Time) error {
	eventID, d, err := readDescription(update)
	if err != nil {
		return err
	}
	d.hearAt(now)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.events[eventID] == nil && now.Sub(d.heardAt) > l.forgetAfter {
		return nil
	}
	l.keepDescription(eventID, d)
	return nil
}

// RestoreDescriptionRemoval applies a tombstone read back from feed.events:
// the feed is done with the match of its key. A match the line has keeps
// its description until it leaves the line with it; any other's is
// forgotten.
func (l *Line) RestoreDescriptionRemoval(key string) error {
	parsed, err := uuid.Parse(key)
	if err != nil {
		return fmt.Errorf("%w: the tombstone of the description %q, which is no UUID", ErrInvalid, key)
	}
	id := ids.MatchID{UUID: parsed}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.events[id] == nil {
		delete(l.descriptions, id)
	}
	return nil
}

// keepDescription keeps a description newer than the one the line has, and
// marks the offer of its match changed. The caller holds mu.
func (l *Line) keepDescription(eventID ids.MatchID, d *description) bool {
	if current := l.descriptions[eventID]; current != nil && d.version <= current.version {
		return false
	}
	l.descriptions[eventID] = d
	if l.events[eventID] != nil {
		l.changed[eventID] = true
	}
	return true
}

// isOrphan tells whether the description is one of a match the line does
// not have, and the feed has not renewed it for forgetAfter. The caller
// holds mu.
func (l *Line) isOrphan(id ids.MatchID, now time.Time) bool {
	d := l.descriptions[id]
	return d != nil && l.events[id] == nil && now.Sub(d.heardAt) > l.forgetAfter
}
