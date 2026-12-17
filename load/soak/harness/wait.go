package harness

import (
	"context"
	"errors"
	"time"
)

// HangAfter is how long a request may wait for its reply: one that waits
// longer is a hang. The same limit holds for the harness's own requests.
const HangAfter = 5 * time.Second

// ErrInterrupted ends a harness wait when the run is interrupted: a run cut
// short is not judged.
var ErrInterrupted = errors.New("the run was interrupted")

// Until calls done every so often until it is true, and returns nil then. It
// returns failed's error when limit passes first, and ErrInterrupted when
// ctx ends first.
func Until(ctx context.Context, limit time.Duration, done func() bool, failed func() error) error {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()
	for {
		if done() {
			return nil
		}
		select {
		case <-retry.C:
		case <-deadline.C:
			return failed()
		case <-ctx.Done():
			return ErrInterrupted
		}
	}
}

// Sleep waits for the given time; it returns false when ctx ended first.
func Sleep(ctx context.Context, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
