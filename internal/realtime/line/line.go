// Package line is the line as realtime-service shows it: the copy the
// instance keeps of line.odds, the topics a client subscribes to, a topic's
// snapshot and a change's deltas. It is the domain layer: it reaches no
// broker or network. The hub changes the copy and reads it under its own
// lock; the events transport hands it what it read.
//
// The rules are written in MEC-REALTIME and MEC-KAFKA.
package line

import (
	"errors"
	"fmt"
	"sync"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// Line is the copy of the line: the last state of every selection in the
// compacted topic line.odds, with each event's markets and each market's
// selections. Every instance reads the whole topic from its start at every
// start and keeps a copy of its own.
//
// A state is applied only over an older version of its selection, so a
// repeated or late state changes nothing. A tombstone takes its selection
// out, which keeps the copy bounded.
//
// The hub changes the copy and reads its snapshots under its own lock, so a
// snapshot and the deltas after it agree. The copy's own lock covers what is
// read beside the hub: its size, lag and readiness.
type Line struct {
	now func() time.Time

	mu         sync.RWMutex
	selections map[string]selectionState
	// markets holds each market's selections and events each event's
	// markets; a market or an event left without selections is dropped.
	markets map[string]map[string]struct{}
	events  map[string]map[string]struct{}
	// open counts each event's open or suspended selections: the event is
	// live while it has one.
	open map[string]int

	partitions map[int32]*partitionProgress
	// toReach is each partition's end when the reader started, for the
	// partitions that had messages; started tells whether it is known yet.
	// The copy is ready once its reader has come to all of them, and stays
	// ready.
	toReach map[int32]int64
	started bool
	ready   chan struct{}
}

// Change is what one message did to the copy, for the hub to tell the
// topics it touched.
type Change struct {
	selection string
	// state is the selection's new state, or its last one when removed is
	// set.
	state   selectionState
	removed bool
	// liveChanged tells whether the selection's event came into live or
	// left it; live is where the event is now.
	liveChanged, live bool
}

// ErrInvalidState means that a message of line.odds is not a selection's
// state the copy can keep. The reader skips it and counts it.
var ErrInvalidState = errors.New("not a state of the line")

// New returns an empty copy, not ready. now is the clock the lag is counted
// by.
func New(now func() time.Time) *Line {
	return &Line{
		now:        now,
		selections: map[string]selectionState{},
		markets:    map[string]map[string]struct{}{},
		events:     map[string]map[string]struct{}{},
		open:       map[string]int{},
		partitions: map[int32]*partitionProgress{},
		ready:      make(chan struct{}),
	}
}

// Apply applies the state of a selection read at the position. changed is
// false when the copy has that state or a newer one. The position counts as
// read whether the state is applied, older or refused.
func (l *Line) Apply(update *linev1.LineUpdated, at Position) (c Change, changed bool, err error) {
	id, state, err := readState(update)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	if err != nil {
		return Change{}, false, err
	}
	current, found := l.selections[id]
	if found && (current.event != state.event || current.market != state.market) {
		// line-service never moves a selection: a state that did would leave
		// both markets wrong in the copy.
		return Change{}, false, fmt.Errorf("%w: the selection %s moved from the market %s of the event %s to the market %s of the event %s",
			ErrInvalidState, id, current.market, current.event, state.market, state.event)
	}
	if found && current.version >= state.version {
		return Change{}, false, nil
	}
	wasLive := l.open[state.event] > 0
	if found && current.live() {
		l.open[state.event]--
	}
	if state.live() {
		l.open[state.event]++
	}
	if l.open[state.event] == 0 {
		delete(l.open, state.event)
	}
	l.selections[id] = state
	addTo(l.markets, state.market, id)
	addTo(l.events, state.event, state.market)
	isLive := l.open[state.event] > 0
	return Change{selection: id, state: state, liveChanged: wasLive != isLive, live: isLive}, true, nil
}

// Remove takes the selection out of the copy for the tombstone line-service
// wrote. A selection the copy does not have changes nothing.
func (l *Line) Remove(selectionID string, at Position) (c Change, changed bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	if selectionID == "" {
		return Change{}, false, fmt.Errorf("%w: a tombstone without a key", ErrInvalidState)
	}
	state, found := l.selections[selectionID]
	if !found {
		return Change{}, false, nil
	}
	wasLive := l.open[state.event] > 0
	delete(l.selections, selectionID)
	if state.live() {
		l.open[state.event]--
	}
	if removeFrom(l.markets, state.market, selectionID) {
		removeFrom(l.events, state.event, state.market)
	}
	if l.open[state.event] == 0 {
		delete(l.open, state.event)
	}
	isLive := l.open[state.event] > 0
	return Change{selection: selectionID, state: state, removed: true, liveChanged: wasLive != isLive, live: isLive}, true, nil
}

// Skip counts as read a message that is no state of the line: one of a type
// the reader does not know, one it could not decode, or a transaction's
// control record.
func (l *Line) Skip(at Position) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
}

// Selections returns how many selections the copy holds.
func (l *Line) Selections() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.selections)
}

func addTo(index map[string]map[string]struct{}, key, member string) {
	members := index[key]
	if members == nil {
		members = map[string]struct{}{}
		index[key] = members
	}
	members[member] = struct{}{}
}

// removeFrom takes member out of key's set and drops the set once it is
// empty; it reports whether it did.
func removeFrom(index map[string]map[string]struct{}, key, member string) bool {
	members := index[key]
	delete(members, member)
	if len(members) == 0 {
		delete(index, key)
		return true
	}
	return false
}
