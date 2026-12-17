package load

import (
	"context"
	"net/http"
	"time"

	"github.com/google/uuid"
)

// The repeats of a client after BFF answered 503 to a sign-up, an erasure,
// a sign-in or a renewal: retryTries in all, the first repeat after
// retryFirst, every next one after twice as long, up to retryCeiling. k6
// repeats the sign-ins and the renewals of its users by the same numbers
// (K6Args).
const (
	retryTries   = 5
	retryFirst   = 250 * time.Millisecond
	retryCeiling = 4 * time.Second
)

// retryPause is how long a client waits before its repeat-th repeat.
func retryPause(repeat int) time.Duration {
	pause := retryFirst
	for range repeat - 1 {
		pause = min(2*pause, retryCeiling)
	}
	return pause
}

// whileUnavailable sends a request through send, which reports whether BFF
// answered it 503, until BFF answers otherwise or retryTries were sent,
// waiting pause(n) before the n-th repeat and calling repeated as it sends
// one. The end of ctx ends the repeats, and a repeat never sent is never
// counted.
func whileUnavailable(ctx context.Context, pause func(repeat int) time.Duration, send func() bool, repeated func()) {
	for try := 1; send() && try < retryTries; try++ {
		timer := time.NewTimer(pause(try))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		if ctx.Err() != nil {
			return
		}
		repeated()
	}
}

// sendRetried sends the request until BFF answers it with anything but 503,
// as a client repeats a request that did not finish (whileUnavailable): the
// same body and headers, the Idempotency-Key of a sign-up among them. Every
// repeat is counted under its route; the run counts a failure only by the
// last answer, which it returns.
func (m *meRun) sendRetried(ctx context.Context, method, path string, player uuid.UUID, body any, headers map[string]string) (int, []byte, error) {
	var status int
	var answer []byte
	var err error
	whileUnavailable(ctx, m.pause, func() bool {
		status, answer, err = m.sendWith(ctx, method, path, player, body, headers)
		return status == http.StatusServiceUnavailable
	}, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.retries[method+" "+path]++
	})
	return status, answer, err
}
