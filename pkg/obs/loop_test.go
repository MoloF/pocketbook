package obs

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// The loops run on the clock of synctest: three and a half seconds of passes
// take no time, and every pass is where the clock says it is.

func TestEvery(t *testing.T) {
	tests := []struct {
		name   string
		atOnce bool
		// took is how long a pass works.
		took time.Duration
		want []time.Duration
	}{
		{name: "a pass on every tick", want: []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}},
		{name: "at once, then on every tick", atOnce: true, want: []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}},
		// The ticks the pass outlived are not made up for: whatever the
		// clock says, the passes are a pass apart.
		{name: "a pass longer than the interval", took: 1500 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loop := newWatchedLoop(t)
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				var passes []time.Duration
				running := 0
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})
				go func() {
					defer close(done)
					loop.watchdog.Every(ctx, Loop{Name: testLoop, Interval: time.Second, Timeout: testTimeout, AtOnce: tt.atOnce},
						func(context.Context) error {
							running++
							if running > 1 {
								t.Error("two passes run at once")
							}
							passes = append(passes, time.Since(started))
							time.Sleep(tt.took)
							running--
							return nil
						},
						func(err error) { t.Errorf("failed(%v), want no failure", err) })
				}()

				time.Sleep(3500 * time.Millisecond)
				cancel()
				<-done
				if tt.want != nil && !slices.Equal(passes, tt.want) {
					t.Errorf("the passes ran at %v, want %v", passes, tt.want)
				}
				for i := 1; i < len(passes); i++ {
					if gap := passes[i] - passes[i-1]; gap < tt.took {
						t.Errorf("the passes ran at %v: two of them %v apart, closer than a pass", passes, gap)
					}
				}
			})
			loop.checkSilent(t)
		})
	}
}

// A pass has Timeout, under the watchdog, and its error is a failure only
// while the loop lives.
func TestPass(t *testing.T) {
	broken := errors.New("redis is away")
	tests := []struct {
		name       string
		pass       func(ctx context.Context, stop context.CancelFunc) error
		wantFailed error
		wantStalls float64
	}{
		{
			name:       "a pass that fails",
			pass:       func(context.Context, context.CancelFunc) error { return broken },
			wantFailed: broken,
		},
		{
			name: "a pass the stop cut off",
			pass: func(_ context.Context, stop context.CancelFunc) error {
				stop()
				return broken
			},
		},
		{
			name: "a pass that ends with its time",
			pass: func(ctx context.Context, _ context.CancelFunc) error {
				<-ctx.Done()
				return ctx.Err()
			},
			wantFailed: context.DeadlineExceeded,
		},
		{
			name: "a pass that outlives its time and the grace",
			pass: func(context.Context, context.CancelFunc) error {
				time.Sleep(testTimeout + testGrace + time.Second)
				return nil
			},
			wantStalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loop := newWatchedLoop(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var failed error
				loop.watchdog.Pass(ctx, Loop{Name: testLoop, Timeout: testTimeout},
					func(passCtx context.Context) error {
						if deadline, _ := passCtx.Deadline(); time.Until(deadline) != testTimeout {
							t.Errorf("the pass ends at %v, want %v from its start", deadline, testTimeout)
						}
						return tt.pass(passCtx, cancel)
					},
					func(err error) { failed = err })
				synctest.Wait()

				if !errors.Is(failed, tt.wantFailed) {
					t.Errorf("failed(%v), want failed(%v)", failed, tt.wantFailed)
				}
				if stalls, _ := loop.stalls(t, testLoop); stalls != tt.wantStalls {
					t.Errorf("watchdog_stalls_total = %v, want %v", stalls, tt.wantStalls)
				}
			})
		})
	}
}
