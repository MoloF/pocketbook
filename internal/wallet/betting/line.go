package betting

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Line is the in-memory copy of the line that bets are checked against: the
// last state of every selection in the compacted topic line.odds. Every
// instance of the service reads the whole topic and keeps its own copy.
//
// A state is applied only over an older version of its selection, so a
// repeated or late state changes nothing, in whatever order they come.
//
// A partition is behind while its reader has not reached the partition's
// end; the lag is the time since the last state read from it was written.
// A partition read to its end is not behind however quiet it is, so a
// market nobody changes does not go stale.
type Line struct {
	staleAfter time.Duration
	now        func() time.Time

	mu         sync.RWMutex
	selections map[ids.SelectionID]lineState
	partitions map[int32]*partitionProgress
	// toReach holds each partition's end when the reader started, known
	// once started is true. The copy is ready, for good, once the reader
	// has come to all of them.
	toReach map[int32]int64
	started bool
	ready   chan struct{}
}

type lineState struct {
	odds      money.Odds
	status    linev1.MarketStatus
	version   int64
	partition int32
}

// partitionProgress is how far a partition's reader has come: it is behind
// while next < end.
type partitionProgress struct {
	// next is the offset after the last message read; end is the partition's
	// end as the last fetch saw it.
	next int64
	end  int64
	// written is when Kafka took the last message read.
	written time.Time
}

// Position is where a message of line.odds was: its partition and offset,
// Kafka's time for it, and the partition's end as the fetch saw it.
type Position struct {
	Partition int32
	Offset    int64
	Written   time.Time
	End       int64
}

// NewLine returns an empty copy, not ready. A partition more than staleAfter
// behind refuses the bets on its selections; now is the clock of the lag.
func NewLine(staleAfter time.Duration, now func() time.Time) *Line {
	return &Line{
		staleAfter: staleAfter,
		now:        now,
		selections: map[ids.SelectionID]lineState{},
		partitions: map[int32]*partitionProgress{},
		ready:      make(chan struct{}),
	}
}

// ErrInvalidState means that a message of the topic is not a selection's
// state the copy can keep, and never will be: the reader sends it to the
// dead-letter topic.
var ErrInvalidState = errors.New("betting: not a state of the line")

// Apply applies a selection's state read at the position. The position
// counts as read whether the state is applied, older than the copy's, or
// refused: the reader goes past it either way.
func (l *Line) Apply(update *linev1.LineUpdated, at Position) error {
	state, id, err := readLineState(update, at.Partition)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	if err != nil {
		return err
	}
	if current, found := l.selections[id]; !found || current.version < state.version {
		l.selections[id] = state
	}
	return nil
}

// Remove takes the selection out of the copy for a tombstone, a message
// without a value that line-service writes a while after the market closed.
// The copy keeps no trace of it, so a bet on it is refused as on a selection
// the copy never had. No state comes after a tombstone: line-service forgets
// the selection with it. The position counts as read whatever the id is.
func (l *Line) Remove(selectionID string, at Position) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	id, err := uuid.Parse(selectionID)
	if err != nil {
		return fmt.Errorf("%w: the tombstone of %q, which is not a UUID", ErrInvalidState, selectionID)
	}
	delete(l.selections, ids.SelectionID{UUID: id})
	return nil
}

// Selections returns how many selections the copy holds.
func (l *Line) Selections() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.selections)
}

// Skip counts as read a message that is no state of the line: one of a type
// the reader does not know, or a transaction's control record.
func (l *Line) Skip(at Position) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
}

// notePosition moves the partition's progress past the message. The caller
// holds mu.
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

// StartFrom gives the copy the partitions' ends when its reader started: the
// copy is ready once it has read up to them.
func (l *Line) StartFrom(ends map[int32]int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.toReach = ends
	l.started = true
	l.markReady()
}

// markReady closes ready once every partition is read up to its end at the
// start. The caller holds mu.
//
// Progress is the offset after the last record the reader was given,
// whatever that record was: a state, a tombstone, a message the copy could
// not keep, or a control record. A control record ends a partition after a
// transaction, and the reader asks for them; counted by applied states
// alone, the copy would never be ready there. Compaction cannot take the
// partition's last record away: it never touches the segment written last.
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
// the reader started. Until then the service takes no bets.
func (l *Line) Ready() <-chan struct{} {
	return l.ready
}

// Lag returns how far behind the copy is: the lag of the partition furthest
// behind, zero when none is.
func (l *Line) Lag() time.Duration {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var worst time.Duration
	for _, progress := range l.partitions {
		worst = max(worst, l.lagOf(progress))
	}
	return worst
}

// lagOf is how far behind a partition's reader is. The caller holds mu.
func (l *Line) lagOf(progress *partitionProgress) time.Duration {
	if progress.next >= progress.end {
		return 0
	}
	return max(l.now().Sub(progress.written), 0)
}

// Check checks a bet on the selection at the odds against the copy, market
// first, then the lag, then the odds. With OddsChanged it also returns the
// selection's odds now. A bet passes when the line's odds are not below the
// requested ones, and is fixed at those; with refuseHigher, only when they
// are equal.
func (l *Line) Check(selectionID ids.SelectionID, odds money.Odds, refuseHigher bool) (Refusal, money.Odds) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	state, found := l.selections[selectionID]
	switch {
	case !found, state.status != linev1.MarketStatus_MARKET_STATUS_OPEN:
		return MarketSuspended, money.Odds{}
	case l.lagOf(l.partitions[state.partition]) > l.staleAfter:
		return LineStale, money.Odds{}
	case state.odds.Cmp(odds) < 0, refuseHigher && state.odds.Cmp(odds) > 0:
		return OddsChanged, state.odds
	}
	return NotRefused, money.Odds{}
}

func readLineState(update *linev1.LineUpdated, partition int32) (lineState, ids.SelectionID, error) {
	id, err := uuid.Parse(update.GetSelectionId())
	if err != nil {
		return lineState{}, ids.SelectionID{}, fmt.Errorf("%w: selection_id %q is not a UUID", ErrInvalidState, update.GetSelectionId())
	}
	version := update.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return lineState{}, ids.SelectionID{}, fmt.Errorf("%w: the selection %s has version %d, versions start at 1", ErrInvalidState, id, version)
	}
	// line-service writes no odds below its floor of 1.01: odds of 1 or
	// less are a broken state, not a change of the line.
	odds, err := money.ParseOdds(update.GetOdds())
	if err != nil {
		return lineState{}, ids.SelectionID{}, fmt.Errorf("%w: the odds of the selection %s: %w", ErrInvalidState, id, err)
	}
	return lineState{odds: odds, status: update.GetMarketStatus(), version: version, partition: partition}, ids.SelectionID{UUID: id}, nil
}
