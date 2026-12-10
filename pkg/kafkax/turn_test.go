package kafkax

import (
	"context"
	"errors"
	"testing"
	"time"
)

// mustBeFree fails the test unless the turn can be taken now, by one caller
// and not by two, and gives it back.
func mustBeFree(ctx context.Context, t *testing.T, writing turn) {
	t.Helper()
	free, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	if err := writing.take(free); err != nil {
		t.Fatalf("the turn was not free within %s (%v): a caller that gave up has kept the place", waitTimeout, err)
	}
	// While it is taken, the next caller waits out its own time.
	busy, cancelBusy := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelBusy()
	if err := writing.take(busy); err == nil {
		t.Fatal("two callers hold the turn at once")
	}
	writing.give()
}

// A caller that stops waiting for the turn takes nothing with it. The turn
// has one place: a place kept by a caller that gave up would never be given
// back, and every Send of the producer, or every dead-letter write of the
// consumer, would stand behind it for ever.
func TestTurnIsFreeAgainAfterWaitersGaveUp(t *testing.T) {
	tests := []struct {
		name string
		// waiters is how many callers wait for the turn while it is taken.
		waiters int
		// doneBefore: the context of the waiters is done before they ask.
		doneBefore bool
	}{
		{name: "one waiter is cancelled", waiters: 1},
		{name: "a hundred waiters are cancelled at once", waiters: 100},
		{name: "a hundred callers ask with a context that is done", waiters: 100, doneBefore: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			writing := newTurn()
			if err := writing.take(ctx); err != nil {
				t.Fatal(err)
			}

			waiting, cancel := context.WithCancel(ctx)
			defer cancel()
			if tt.doneBefore {
				cancel()
			}
			gaveUp := make(chan error, tt.waiters)
			for range tt.waiters {
				go func() { gaveUp <- writing.take(waiting) }()
			}
			cancel()
			for range tt.waiters {
				if err := receive(t, gaveUp, "a waiter to give up"); !errors.Is(err, context.Canceled) {
					t.Errorf("a waiter that was cancelled got %v, want the cancellation: the turn was not its to take", err)
				}
			}

			// The holder gives the turn back: it is free, and stays one place.
			writing.give()
			for range 3 {
				mustBeFree(ctx, t, writing)
			}
		})
	}

	// With the turn free and the context done, a caller may be given the
	// turn or be told that its context is done: both are ready at once. Either
	// way the turn is accounted for: taken, it is given back by the caller;
	// refused, it was never taken.
	t.Run("the turn is free and the context is done", func(t *testing.T) {
		ctx := testContext(t)
		writing := newTurn()
		done, cancel := context.WithCancel(ctx)
		cancel()

		taken, refused := 0, 0
		for range 1000 {
			if err := writing.take(done); err == nil {
				taken++
				writing.give()
			} else {
				refused++
			}
		}
		mustBeFree(ctx, t, writing)
		t.Logf("of 1000 callers with a context that was done, %d were given the free turn and %d were refused", taken, refused)
	})
}
