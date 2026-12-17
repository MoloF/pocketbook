package kafkax

import (
	"context"
	"math/rand/v2"
	"time"
)

// Backoff gives the pauses between the attempts at one thing: the first is
// the shortest, each next one twice as long, up to a limit. Every pause is
// moved by a random share of itself, so that the workers stopped by one
// outage do not all try again at the same instant.
type Backoff struct {
	next   time.Duration // the pause to give next, before the random share
	max    time.Duration
	jitter float64
}

// NewBackoff returns the pauses from shortest up to longest, each moved by
// up to jitter of itself either way: 0.2 is 20 %, 0 moves none.
func NewBackoff(shortest, longest time.Duration, jitter float64) *Backoff {
	return &Backoff{next: shortest, max: longest, jitter: jitter}
}

// Pause returns the next pause.
func (b *Backoff) Pause() time.Duration {
	base := b.next
	b.next = min(b.next*2, b.max)

	// A number in [-jitter, +jitter).
	share := (rand.Float64()*2 - 1) * b.jitter
	return base + time.Duration(float64(base)*share)
}

// Wait waits for the next pause and reports true, or false when ctx is done
// first.
func (b *Backoff) Wait(ctx context.Context) bool {
	timer := time.NewTimer(b.Pause())
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
