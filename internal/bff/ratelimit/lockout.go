package ratelimit

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// signinPrefix keys a player's count of wrong passwords:
// ratelimit:signin:<player_id>. The key names the player_id the email
// resolved to, never the email or a hash of it: a hash of an email is
// personal data, and Redis keeps none.
const signinPrefix = keyPrefix + "signin:"

// Lockout counts each player's wrong passwords. The count lives for the
// window from the first wrong password, and the limit of them locks the
// player's sign-in until it is gone; a sign-in that takes clears it. Redis
// that does not answer locks nobody: the lock slows down a guess, and a
// player must not lose its sign-in to Redis.
type Lockout struct {
	client  *redis.Client
	timeout time.Duration
	limit   int64
	window  time.Duration
	logger  *slog.Logger

	locked   prometheus.Counter
	failures prometheus.Counter
	// loggedAt is the Unix nanosecond of the last failure's log line.
	loggedAt atomic.Int64
}

// NewLockout returns a lockout after limit wrong passwords within window;
// timeout bounds one call of Redis.
func NewLockout(client *redis.Client, timeout time.Duration, limit int64, window time.Duration, logger *slog.Logger) *Lockout {
	return &Lockout{
		client:  client,
		timeout: timeout,
		limit:   limit,
		window:  window,
		logger:  logger,
		locked: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_signin_locked_total",
			Help: "Sign-ins refused without asking the realm: the player had BFF_SIGNIN_FAILURES_MAX wrong passwords within BFF_SIGNIN_LOCKOUT.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_signin_lockout_failures_total",
			Help: "Counts of wrong passwords not read or not written, because Redis did not answer.",
		}),
	}
}

// Collectors are the lockout's metrics.
func (l *Lockout) Collectors() []prometheus.Collector {
	return []prometheus.Collector{l.locked, l.failures}
}

// IsLocked reports whether the player's sign-in is locked. It reads Redis
// once for any id, nobody's too, so that the sign-in of an unknown email
// waits for Redis as long as a player's.
func (l *Lockout) IsLocked(request context.Context, playerID string) bool {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	count, err := l.client.Get(ctx, signinPrefix+playerID).Int64()
	if errors.Is(err, redis.Nil) {
		return false
	}
	if err != nil {
		l.failed(request, err)
		return false
	}
	if count >= l.limit {
		l.locked.Inc()
		return true
	}
	return false
}

// WrongPassword counts a wrong password of the player. The count and its
// expiry are set in one transaction, the expiry only with the first, so that
// the lock ends a window after the first wrong password, however many
// follow.
func (l *Lockout) WrongPassword(request context.Context, playerID string) {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	key := signinPrefix + playerID
	_, err := l.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Incr(ctx, key)
		pipe.Do(ctx, "pexpire", key, l.window.Milliseconds(), "nx")
		return nil
	})
	if err != nil {
		l.failed(request, err)
	}
}

// SignedIn clears the player's count: a PEXPIRE of zero removes the key,
// within BFF's rights in Redis.
func (l *Lockout) SignedIn(request context.Context, playerID string) {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	if err := l.client.Do(ctx, "pexpire", signinPrefix+playerID, 0).Err(); err != nil {
		l.failed(request, err)
	}
}

// failed counts a call Redis did not answer and logs it now and then. A
// client that went away is no failure of Redis.
func (l *Lockout) failed(request context.Context, err error) {
	if errors.Is(request.Err(), context.Canceled) {
		return
	}
	l.failures.Inc()
	if now := time.Now().UnixNano(); now-l.loggedAt.Load() >= int64(failureLogEvery) {
		l.loggedAt.Store(now)
		l.logger.WarnContext(request, "the wrong passwords of the players are not counted, Redis does not answer: nobody is locked", "error", err.Error())
	}
}
