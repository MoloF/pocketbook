package kafkax

import "context"

// Turns lets a number of callers work at once and makes the others wait,
// each no longer than its context lets it: a caller does not stand behind
// another's work past its own deadline, or after it was told to stop.
//
// The handlers of a consumer that share a pool take their turns here, one
// turn for each connection they may take: the workers above them wait for a
// turn, not for the pool.
type Turns struct {
	held chan struct{}
}

// NewTurns returns n turns.
func NewTurns(n int) Turns {
	return Turns{held: make(chan struct{}, n)}
}

// Run waits for a turn and runs work with it. It returns work's error, or
// ctx's when ctx was done before a turn came, and then work did not run.
func (t Turns) Run(ctx context.Context, work func() error) error {
	if err := t.take(ctx); err != nil {
		return err
	}
	defer t.give()
	return work()
}

// take waits until a turn is the caller's. With an error, the one of ctx,
// no turn was taken and none is to be given back.
func (t Turns) take(ctx context.Context) error {
	select {
	case t.held <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t Turns) give() { <-t.held }
