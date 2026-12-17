package obs

import (
	"context"
	"time"
)

// Loop is a loop of passes a Watchdog runs and watches.
type Loop struct {
	// Name is the loop's watchdog_stalls_total label and part of its dump
	// file names.
	Name string
	// Interval is the time between passes.
	Interval time.Duration
	// Timeout bounds one pass: its context ends then, and the watchdog
	// reports the pass Grace later.
	Timeout time.Duration
	// AtOnce makes the first pass at the start, before the first tick.
	AtOnce bool
}

// Every runs a pass on every tick of loop.Interval until ctx is done, each
// as Pass runs it. A pass that outlives the interval delays the next one:
// two never run at once.
func (w *Watchdog) Every(ctx context.Context, loop Loop, pass func(context.Context) error, failed func(error)) {
	ticker := time.NewTicker(loop.Interval)
	defer ticker.Stop()
	if loop.AtOnce {
		w.Pass(ctx, loop, pass, failed)
	}
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		w.Pass(ctx, loop, pass, failed)
	}
}

// Pass runs pass once under the watchdog, with a context that ends after
// loop.Timeout. failed gets the pass's error only while ctx lives: a pass
// cut off by ctx's end has not failed.
func (w *Watchdog) Pass(ctx context.Context, loop Loop, pass func(context.Context) error, failed func(error)) {
	if err := w.watched(ctx, loop, pass); err != nil && ctx.Err() == nil {
		failed(err)
	}
}

func (w *Watchdog) watched(ctx context.Context, loop Loop, pass func(context.Context) error) error {
	end := w.Begin(loop.Name, loop.Timeout)
	defer end()
	ctx, cancel := context.WithTimeout(ctx, loop.Timeout)
	defer cancel()
	return pass(ctx)
}
