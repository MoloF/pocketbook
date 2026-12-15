package betting

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Line is the copy of the line the bets are checked against: the last
// state of every selection, read from the compacted topic line.odds, in
// memory (MEC-PROJECTIONS). Every instance of the service reads the whole
// topic from its start and keeps a copy of its own.
//
// A state is applied only over an older version of its selection, so a
// repeated or late state changes nothing, whatever order they come in.
//
// The copy is behind the topic when its reader is behind the end of a
// partition. How far: the time since the last state it applied of that
// partition was written. A partition whose reader has read everything there
// is is not behind however quiet it is: a market nobody changes does not go
// stale (DEC-100112).
type Line struct {
	staleAfter time.Duration
	now        func() time.Time

	mu         sync.RWMutex
	selections map[uuid.UUID]lineState
	partitions map[int32]*partitionProgress
	// toReach is the end of every partition that had messages when the
	// reader started; started tells whether that is known yet. The copy is
	// ready once its reader has come to all of them, and stays ready.
	toReach map[int32]int64
	started bool
	ready   chan struct{}
}

// lineState is the last state of a selection.
type lineState struct {
	odds      money.Amount
	status    linev1.MarketStatus
	version   int64
	partition int32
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

// NewLine returns an empty copy of the line, not ready. staleAfter is how
// far behind a partition may be before the bets on its selections are
// refused; now is the clock the lag is counted by.
func NewLine(staleAfter time.Duration, now func() time.Time) *Line {
	return &Line{
		staleAfter: staleAfter,
		now:        now,
		selections: map[uuid.UUID]lineState{},
		partitions: map[int32]*partitionProgress{},
		ready:      make(chan struct{}),
	}
}

// ErrInvalidState means that a message of the topic is not a state of a
// selection the copy can keep: it will never be one. The reader sends it to
// the dead-letter topic.
var ErrInvalidState = errors.New("betting: not a state of the line")

// Apply applies the state of a selection that was at the position. The
// position counts as read whether the state is applied, older than the one
// the copy has, or refused: the reader goes past it either way.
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

// Remove takes the selection out of the copy: line-service wrote a
// tombstone for it, a message with no value, once its market had been closed
// for a while. The copy keeps no trace of it, whatever version it had: a bet
// on it is then refused as on a selection the copy never had. A state of it
// that came later would be taken as new, and none comes: the tombstone is the
// last message of its key, written a while after the market closed, and
// line-service forgets the selection with it (MEC-PROJECTIONS). The position
// counts as read whatever selectionID is.
func (l *Line) Remove(selectionID string, at Position) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
	id, err := uuid.Parse(selectionID)
	if err != nil {
		return fmt.Errorf("%w: the tombstone of %q, which is not a UUID", ErrInvalidState, selectionID)
	}
	delete(l.selections, id)
	return nil
}

// Selections returns how many selections the copy holds.
func (l *Line) Selections() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.selections)
}

// Skip counts a message as read that is not a state of the line: one of a
// type the reader does not know, or a control record of a transaction.
func (l *Line) Skip(at Position) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notePosition(at)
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
// at the start. The caller holds mu.
//
// The copy goes by the position of its reader in a partition: the offset
// after the last record it was given, whatever that record was. A state, a
// tombstone, a message it could not keep and a control record of a
// transaction all count, so the offset before the end of a partition is
// always one the reader is given. A control record ends a partition after a
// transaction, and the reader asks for them (KeepControlRecords); counted by
// the states it applied, the copy would never be ready there. Compaction
// does not take the last record of a partition away: it never touches the
// segment written last, and the last record is in it.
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

// Lag returns how far behind the copy is: that of the partition furthest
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

// lagOf is how far behind the reader of a partition is. The caller holds mu.
func (l *Line) lagOf(progress *partitionProgress) time.Duration {
	if progress.next >= progress.end {
		return 0
	}
	return max(l.now().Sub(progress.written), 0)
}

// check checks a bet on the selection at the odds against the copy. It
// returns the code of the refusal and, with ODDS_CHANGED, the odds of the
// selection now; UNSPECIFIED when the bet passes. refuseHigher refuses odds
// of the line above the requested ones too (DEC-100167).
func (l *Line) check(selectionID uuid.UUID, odds money.Amount, refuseHigher bool) (walletv1.PlaceBetRejectionCode, money.Amount) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	state, found := l.selections[selectionID]
	// The order of the checks is that of MEC-BET-PLACEMENT: the market, the
	// lag of the line, the odds.
	switch {
	case !found, state.status != linev1.MarketStatus_MARKET_STATUS_OPEN:
		return walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED, money.Amount{}
	case l.lagOf(l.partitions[state.partition]) > l.staleAfter:
		return walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LINE_STALE, money.Amount{}
	// The bet is taken when the odds now are not below the ones the client
	// saw, and is fixed at those; with refuseHigher, only when they are the
	// same.
	case state.odds.Cmp(odds) < 0, refuseHigher && state.odds.Cmp(odds) > 0:
		return walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED, state.odds
	}
	return walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_UNSPECIFIED, money.Amount{}
}

// readLineState reads a state of a selection out of its event.
func readLineState(update *linev1.LineUpdated, partition int32) (lineState, uuid.UUID, error) {
	id, err := uuid.Parse(update.GetSelectionId())
	if err != nil {
		return lineState{}, uuid.Nil, fmt.Errorf("%w: selection_id %q is not a UUID", ErrInvalidState, update.GetSelectionId())
	}
	version := update.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return lineState{}, uuid.Nil, fmt.Errorf("%w: the selection %s has version %d, versions start at 1", ErrInvalidState, id, version)
	}
	odds, err := money.Parse(update.GetOdds())
	if err != nil {
		return lineState{}, uuid.Nil, fmt.Errorf("%w: the odds of the selection %s: %w", ErrInvalidState, id, err)
	}
	return lineState{odds: odds, status: update.GetMarketStatus(), version: version, partition: partition}, id, nil
}
