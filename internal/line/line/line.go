// Package line is line-service's domain: the line in memory, the last state
// of every selection and its market's status, made from the feed's odds and
// results and read back from line.odds, and the feed's last description of
// every match beside it. It decides what a change writes and keeps the
// writes Kafka confirms. It is the domain layer: it reads the contract
// events it is handed, builds none, and reaches no broker, Redis or network.
//
// The rules are written in MEC-LINE.
package line

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"

	"github.com/MoloF/pocketbook/pkg/ids"
)

// PassInterval is how often the line is looked over for silent matches and
// markets due to be forgotten.
const PassInterval = time.Second

// ErrInvalid means that a message of the feed can never be applied: an
// identifier that is no UUID, a version below 1, raw odds that are no number
// above 1. The consumer sends it to the dead-letter topic of its topic.
var ErrInvalid = errors.New("line: not an update the line can apply")

// Status is a market's status, as Line lists them. The line decides it; the
// feed never sends one.
type Status int

// The statuses of a market.
const (
	Open Status = iota + 1
	Suspended
	Closed
)

func (s Status) String() string {
	switch s {
	case Open:
		return "open"
	case Suspended:
		return "suspended"
	case Closed:
		return "closed"
	}
	return "unknown"
}

// Line is the line in memory: every selection's last state, kept nowhere
// but in line.odds and read back from there at the start. A method that
// decides returns the writes its change makes, and Commit keeps them once
// Kafka has them; the service decides, sends and commits one change at a
// time. The statuses of a market:
//
//   - Open: the selection has fresh odds from the feed.
//   - Suspended: the feed has been silent about the match for suspendAfter;
//     the selection's next odds open it again.
//   - Closed: the market has its result, for good.
type Line struct {
	margin       decimal.Decimal
	suspendAfter time.Duration
	removeAfter  time.Duration
	forgetAfter  time.Duration

	mu         sync.Mutex
	selections map[ids.SelectionID]*selection
	events     map[ids.MatchID]*event
	// closing are the closed markets in the order they closed: the pass
	// forgets them from the front.
	closing []marketKey
	// changed are the matches whose offer has changed since the catalog
	// last took them: a selection came or went, a status or the
	// description changed.
	changed      map[ids.MatchID]bool
	descriptions map[ids.MatchID]*description
}

type selection struct {
	// state is the last state Kafka confirmed.
	state State
	// version is the last version handed to Kafka: that of state, or of a
	// later state whose write failed. Such a write may have reached the
	// topic all the same, so its version is never used again.
	version int64
	// named is set once the selection's name is handed out for the bet
	// history.
	named bool
}

type event struct {
	// heardAt is when the line last had the match's odds from the feed; a
	// match that came into the line with a result is heard of when the
	// result came.
	heardAt time.Time
	markets map[ids.MarketID]*market
	named   bool
}

type market struct {
	selections map[ids.SelectionID]bool
	// closedAt is when the result came, or when the line was read back
	// with the market closed; zero while the market is not closed.
	closedAt time.Time
}

type marketKey struct {
	event  ids.MatchID
	market ids.MarketID
}

// New returns an empty line.
func New(margin decimal.Decimal, suspendAfter, removeAfter, forgetAfter time.Duration) *Line {
	return &Line{
		margin:       margin,
		suspendAfter: suspendAfter,
		removeAfter:  removeAfter,
		forgetAfter:  forgetAfter,
		selections:   map[ids.SelectionID]*selection{},
		events:       map[ids.MatchID]*event{},
		changed:      map[ids.MatchID]bool{},
		descriptions: map[ids.MatchID]*description{},
	}
}

// Selections returns how many selections the line holds.
func (l *Line) Selections() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.selections)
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

// isClosed tells whether the market has its result. The caller holds mu.
func (l *Line) isClosed(eventID ids.MatchID, marketID ids.MarketID) bool {
	m := l.marketAt(marketKey{eventID, marketID})
	return m != nil && !m.closedAt.IsZero()
}

// close marks the market closed at the time now and puts it at the end of
// closing, once. A match the line has no odds of comes in with the closed
// market alone: odds and results travel on two topics, and the market keeps
// out the first odds its result beat to the line until it is forgotten. The
// caller holds mu.
func (l *Line) close(key marketKey, now time.Time) {
	m := l.eventOf(key.event, now).marketOf(key.market)
	if !m.closedAt.IsZero() {
		return
	}
	m.closedAt = now
	l.closing = append(l.closing, key)
	l.changed[key.event] = true
}

// put keeps a selection's state; the selection, its market and its match
// come into the line with their first state. The caller holds mu.
func (l *Line) put(next State, now time.Time) {
	current := l.selections[next.Selection]
	if current == nil {
		current = &selection{}
		l.selections[next.Selection] = current
		l.eventOf(next.Event, now).marketOf(next.Market).selections[next.Selection] = true
		l.changed[next.Event] = true
	}
	if current.state.Status != next.Status {
		l.changed[next.Event] = true
	}
	current.state = next
	current.version = max(current.version, next.Version)
}

// remove takes a selection out of the line. The caller holds mu.
func (l *Line) remove(id ids.SelectionID) {
	current := l.selections[id]
	if current == nil {
		return
	}
	delete(l.selections, id)
	if m := l.marketAt(marketKey{current.state.Event, current.state.Market}); m != nil {
		delete(m.selections, id)
	}
	l.changed[current.state.Event] = true
}

// forget takes a closed market out of the line once its selections are
// gone, and its match with its last market, the description too. The caller
// holds mu.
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
		delete(l.descriptions, key.event)
	}
	l.changed[key.event] = true
}

// eventOf returns the match, which comes into the line heard of at the time
// now when the line does not have it. The caller holds mu.
func (l *Line) eventOf(id ids.MatchID, now time.Time) *event {
	ev := l.events[id]
	if ev == nil {
		ev = &event{heardAt: now, markets: map[ids.MarketID]*market{}}
		l.events[id] = ev
	}
	return ev
}

// marketOf returns the match's market, made empty when the match has none
// yet.
func (ev *event) marketOf(id ids.MarketID) *market {
	m := ev.markets[id]
	if m == nil {
		m = &market{selections: map[ids.SelectionID]bool{}}
		ev.markets[id] = m
	}
	return m
}

// sortedIDs returns a map's keys, ids of pkg/ids, in one order, so that a
// change lists its writes the same way every time.
func sortedIDs[K interface {
	comparable
	fmt.Stringer
}, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for id := range m {
		keys = append(keys, id)
	}
	slices.SortFunc(keys, func(a, b K) int { return strings.Compare(a.String(), b.String()) })
	return keys
}
