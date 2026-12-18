package line

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// RestoreState keeps a state read back from line.odds at the time now: of a
// selection, the state with the greatest version. A closed market waits for
// its tombstone removeAfter from now, as if its result had come now: the
// line does not know when it came.
//
// The match was last heard of when the latest of its states was written,
// not when the service started: a service that restarts more often than
// forgetAfter would otherwise never forget a match the feed dropped.
func (l *Line) RestoreState(update *linev1.LineUpdated, now time.Time) error {
	next, written, err := readState(update)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	current := l.selections[next.Selection]
	if current != nil && current.state.Version >= next.Version {
		return nil
	}
	if current != nil && (current.state.Event != next.Event || current.state.Market != next.Market) {
		// A selection does not move; were it to, it would be kept once.
		l.remove(next.Selection)
	}
	_, known := l.events[next.Event]
	l.put(next, now)
	if next.Status == Closed {
		l.close(marketKey{next.Event, next.Market}, now)
	}
	if ev := l.events[next.Event]; !written.IsZero() && (!known || written.After(ev.heardAt)) {
		ev.heardAt = written
	}
	return nil
}

// RestoreRemoval applies a tombstone read back from line.odds: its key is
// the selection.
func (l *Line) RestoreRemoval(key string) error {
	parsed, err := uuid.Parse(key)
	if err != nil {
		return fmt.Errorf("%w: the tombstone of %q, which is no UUID", ErrInvalid, key)
	}
	id := ids.SelectionID{UUID: parsed}
	l.mu.Lock()
	defer l.mu.Unlock()
	current := l.selections[id]
	if current == nil {
		return nil
	}
	l.remove(id)
	l.forget(marketKey{current.state.Event, current.state.Market})
	return nil
}
