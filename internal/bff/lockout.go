package bff

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// signinPrefix is the key of the count of the wrong passwords of a player:
// ratelimit:signin:<player_id>. The key names the player_id, which the email
// resolved to, and never the email or a hash of it: a hash of an email is
// personal data, and Redis keeps none (MEC-PII, PR-100308).
const signinPrefix = rateLimitPrefix + "signin:"

// signinLockout counts the wrong passwords of every player in Redis, so that
// the replicas of BFF count together. The count lives for window from the
// first wrong password; max of them lock the sign-in of the player until it
// is gone. A sign-in that takes clears it.
//
// Redis that does not answer locks nobody: the lock slows down a guess of a
// password, and a player must not lose its sign-in to Redis. Every such call
// is counted, and logged now and then.
type signinLockout struct {
	client  *redis.Client
	timeout time.Duration
	limit   int64
	window  time.Duration
	logger  *slog.Logger

	locked   prometheus.Counter
	failures prometheus.Counter
	// loggedAt is the Unix nanosecond of the last log line of a failure.
	loggedAt atomic.Int64
}

func newSigninLockout(client *redis.Client, timeout time.Duration, limit int64, window time.Duration, logger *slog.Logger) *signinLockout {
	return &signinLockout{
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

func (l *signinLockout) collectors() []prometheus.Collector {
	return []prometheus.Collector{l.locked, l.failures}
}

// isLocked reports whether the sign-in of the player is locked. It reads
// Redis once for any id, one that is nobody's too, so that the sign-in of an
// email of nobody waits for Redis as long as that of a player.
func (l *signinLockout) isLocked(request context.Context, playerID string) bool {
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

// wrongPassword counts a wrong password of the player. The count and its
// expiry are set in one transaction; the expiry only with the first, so that
// the lock ends window after the first wrong password, however many follow.
func (l *signinLockout) wrongPassword(request context.Context, playerID string) {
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

// signedIn clears the count of the player: a PEXPIRE of zero removes the
// key, within the rights of BFF in Redis.
func (l *signinLockout) signedIn(request context.Context, playerID string) {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	if err := l.client.Do(ctx, "pexpire", signinPrefix+playerID, 0).Err(); err != nil {
		l.failed(request, err)
	}
}

// failed counts a call Redis did not answer and logs it now and then. A
// client that went away is no failure of Redis.
func (l *signinLockout) failed(request context.Context, err error) {
	if errors.Is(request.Err(), context.Canceled) {
		return
	}
	l.failures.Inc()
	if now := time.Now().UnixNano(); now-l.loggedAt.Load() >= int64(failureLogEvery) {
		l.loggedAt.Store(now)
		l.logger.WarnContext(request, "the wrong passwords of the players are not counted, Redis does not answer: nobody is locked", "error", err.Error())
	}
}
