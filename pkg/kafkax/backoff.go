package kafkax

import (
	"context"
	"math/rand/v2"
	"time"
)

// backoff gives the pauses between the attempts at one message: the first
// is the shortest, each next one twice as long, up to a limit. Every pause
// is moved by a random share of itself, so that the workers stopped by one
// outage do not all try again at the same instant.
type backoff struct {
	next   time.Duration // the pause to give next, before the random share
	max    time.Duration
	jitter float64 // the share: 0.2 moves a pause by up to 20 % either way
}

func newBackoff(shortest, longest time.Duration, jitter float64) *backoff {
	return &backoff{next: shortest, max: longest, jitter: jitter}
}

// pause returns the next pause.
func (b *backoff) pause() time.Duration {
	base := b.next
	b.next = min(b.next*2, b.max)

	// A number in [-jitter, +jitter).
	share := (rand.Float64()*2 - 1) * b.jitter
	return base + time.Duration(float64(base)*share)
}

// sleep waits for d. It returns false when ctx is done first.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
