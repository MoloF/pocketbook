package realtime

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Line is the copy of the line the instance shows its clients: the last
// state of every selection, read from the compacted topic line.odds, in
// memory, with the markets of every event and the selections of every
// market. Every instance reads the whole topic from its start at every start
// and keeps a copy of its own (MEC-REALTIME).
//
// A state is applied only over an older version of its selection, so a
// repeated or late state changes nothing. A tombstone takes its selection
// out, which is what keeps the copy bounded.
//
// The hub changes the copy and reads it under its own lock, so that a
// snapshot and the deltas after it agree. The copy has a lock of its own for
// what is read beside the hub: its size, its lag and its readiness.
type Line struct {
	now func() time.Time

	mu         sync.RWMutex
	selections map[string]selectionState
	// markets has the selections of every market, events the markets of
	// every event; a market or an event without selections is not there.
	markets map[string]map[string]struct{}
	events  map[string]map[string]struct{}
	// open counts, for every event, its selections that are open or
	// suspended: the event is live while it has one.
	open map[string]int

	partitions map[int32]*partitionProgress
	// toReach is the end of every partition that had messages when the
	// reader started; started tells whether that is known yet. The copy is
	// ready once its reader has come to all of them, and stays ready.
	toReach map[int32]int64
	started bool
	ready   chan struct{}
}

// selectionState is the last state of a selection.
type selectionState struct {
	event, market string
	odds          string
	status        linev1.MarketStatus
	version       int64
}

func (s selectionState) live() bool {
	return s.status == linev1.MarketStatus_MARKET_STATUS_OPEN || s.status == linev1.MarketStatus_MARKET_STATUS_SUSPENDED
}

// partitionProgress is how far the reader of a partition has come.
type partitionProgress struct {
	// next is the offset after the last message read, end the end of the
	// partition the last fetch saw: the reader is behind while next < end.
	next int64
	end  int64
	// written is when the last message read was written to Kafka.
	written time.Time
}

// Position is where a message of line.odds was: its partition, its offset,
// the time Kafka has for it and the end of the partition as the fetch that
// brought it saw it.
type Position struct {
	Partition int32
	Offset    int64
	Written   time.Time
	End       int64
}

// change is what one message did to the copy, for the hub to tell the
// subscribers of the topics it touched.
type change struct {
	selection string
	// state is the new state of the selection, or the last one it had when
	// removed is set.
	state   selectionState
	removed bool
	// liveChanged says the event of the selection came into the topic live,
	// or left it: live is where it is now.
	liveChanged, live bool
}

// errInvalidState means that a message of the topic is not a state of a
// selection the copy can keep. The reader skips it and counts it.
var errInvalidState = errors.New("not a state of the line")

// NewLine returns an empty copy of the line, not ready. now is the clock the
// lag is counted by.
func NewLine(now func() time.Time) *Line {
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

// apply applies the state of a selection that was at the position. changed
// is false when the copy has the state or a newer one. The position counts
// as read whether the state is applied, older or refused.
func (l *Line) apply(update *linev1.LineUpdated, at Position) (c change, changed bool, err error) {
	id, state, err := readState(update)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	if err != nil {
		return change{}, false, err
	}
	current, found := l.selections[id]
	if found && (current.event != state.event || current.market != state.market) {
		// line-service never moves a selection: a state that does would
		// leave the copy of the old market and of the new one wrong.
		return change{}, false, fmt.Errorf("%w: the selection %s moved from the market %s of the event %s to the market %s of the event %s",
			errInvalidState, id, current.market, current.event, state.market, state.event)
	}
	if found && current.version >= state.version {
		return change{}, false, nil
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
	return change{selection: id, state: state, liveChanged: wasLive != isLive, live: isLive}, true, nil
}

// remove takes the selection out of the copy: line-service wrote a tombstone
// for it. A selection the copy does not have changes nothing.
func (l *Line) remove(selectionID string, at Position) (c change, changed bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	if selectionID == "" {
		return change{}, false, fmt.Errorf("%w: a tombstone without a key", errInvalidState)
	}
	state, found := l.selections[selectionID]
	if !found {
		return change{}, false, nil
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
	return change{selection: selectionID, state: state, removed: true, liveChanged: wasLive != isLive, live: isLive}, true, nil
}

func addTo(index map[string]map[string]struct{}, key, member string) {
	members := index[key]
	if members == nil {
		members = map[string]struct{}{}
		index[key] = members
	}
	members[member] = struct{}{}
}

// removeFrom takes member out of the set of key and drops the set once it
// is empty; it reports whether it did.
func removeFrom(index map[string]map[string]struct{}, key, member string) bool {
	members := index[key]
	delete(members, member)
	if len(members) == 0 {
		delete(index, key)
		return true
	}
	return false
}

// skip counts a message as read that is not a state of the line: one of a
// type the reader does not know, one it could not read, or a control record
// of a transaction.
func (l *Line) skip(at Position) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
}

// readState reads a state of a selection out of its event.
func readState(update *linev1.LineUpdated) (string, selectionState, error) {
	id := update.GetSelectionId()
	state := selectionState{
		event:   update.GetEventId(),
		market:  update.GetMarketId(),
		odds:    update.GetOdds(),
		status:  update.GetMarketStatus(),
		version: update.GetEnvelope().GetEntityVersion(),
	}
	switch {
	case !validID(id):
		return "", selectionState{}, fmt.Errorf("%w: selection_id %q", errInvalidState, id)
	case !validID(state.event) || !validID(state.market):
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has the event %q and the market %q", errInvalidState, id, state.event, state.market)
	case state.version < 1:
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has version %d, versions start at 1", errInvalidState, id, state.version)
	case statusName(state.status) == "":
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has the status %s", errInvalidState, id, state.status)
	}
	if _, err := money.Parse(state.odds); err != nil {
		return "", selectionState{}, fmt.Errorf("%w: the odds of the selection %s: %w", errInvalidState, id, err)
	}
	return id, state, nil
}

// The views the snapshots are made of, read under the lock of the copy.

func (l *Line) eventView(eventID string) eventSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	view := eventSnapshot{EventID: eventID, Markets: []marketSnapshot{}}
	for _, market := range slices.Sorted(maps.Keys(l.events[eventID])) {
		view.Markets = append(view.Markets, l.marketLocked(market))
	}
	return view
}

func (l *Line) marketView(marketID string) marketSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.marketLocked(marketID)
}

func (l *Line) marketLocked(marketID string) marketSnapshot {
	view := marketSnapshot{MarketID: marketID, Selections: []selectionView{}}
	for _, id := range slices.Sorted(maps.Keys(l.markets[marketID])) {
		state := l.selections[id]
		view.Selections = append(view.Selections, selectionView{
			SelectionID: id, Odds: state.odds, Status: statusName(state.status), Version: state.version,
		})
	}
	return view
}

func (l *Line) liveView() liveSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	events := slices.AppendSeq(make([]string, 0, len(l.open)), maps.Keys(l.open))
	slices.Sort(events)
	return liveSnapshot{Events: events}
}

// Selections returns how many selections the copy holds.
func (l *Line) Selections() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.selections)
}

// notePosition moves the progress of the partition past the message. The
// caller holds mu.
func (l *Line) notePosition(at Position) {
	progress := l.partitions[at.Partition]
	if progress == nil {
		progress = &partitionProgress{}
		l.partitions[at.Partition] = progress
	}
	progress.next = max(progress.next, at.Offset+1)
	progress.end = max(progress.end, at.End)
	progress.written = at.Written
	l.markReady()
}

// StartFrom gives the copy the ends of the partitions that had messages when
// its reader started: the copy is ready once it has read up to them.
func (l *Line) StartFrom(ends map[int32]int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.toReach = ends
	l.started = true
	l.markReady()
}

// markReady closes ready once every partition has been read up to its end
// at the start. The caller holds mu. A control record of a transaction
// counts as read like any message: the reader asks for them, and a
// partition that ends with one would otherwise never be read to its end.
func (l *Line) markReady() {
	if !l.started || l.isReady() {
		return
	}
	for partition, end := range l.toReach {
		if progress := l.partitions[partition]; progress == nil || progress.next < end {
			return
		}
	}
	close(l.ready)
}

func (l *Line) isReady() bool {
	select {
	case <-l.ready:
		return true
	default:
		return false
	}
}

// Ready is closed once the copy has caught up with the topic as it was when
// the reader started. Until then /healthz answers 503.
func (l *Line) Ready() <-chan struct{} {
	return l.ready
}

// Lag returns how far behind the copy is: that of the partition furthest
// behind, zero when none is.
func (l *Line) Lag() time.Duration {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var worst time.Duration
	for _, progress := range l.partitions {
		if progress.next < progress.end {
			worst = max(worst, l.now().Sub(progress.written))
		}
	}
	return worst
}
