package bff

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// The counter of a player for one second lives under
// ratelimit:<player_id>:<unix second> for two seconds: long enough to count
// the whole second, short enough that the counters of a player are never
// more than two. The counter of an address that calls the routes without a
// token lives the same way under ratelimit:ip:<address>:<unix second>.
const (
	rateLimitPrefix = "ratelimit:"
	rateLimitTTL    = 2 * time.Second
	// failureLogEvery is how often a Redis that does not answer is logged:
	// every request would log it otherwise.
	failureLogEvery = 10 * time.Second
)

// rateLimiter counts the requests of every player, or of every address, in
// Redis, a window of one calendar second, so that the replicas of BFF count
// together.
//
// Redis that does not answer lets the request through: the limit protects
// the services from a noisy client, and taking money must not depend on
// Redis. Every such request is counted, and logged now and then.
type rateLimiter struct {
	client    *redis.Client
	timeout   time.Duration
	perSecond int64
	now       func() time.Time
	logger    *slog.Logger

	limited  prometheus.Counter
	failures prometheus.Counter
	// loggedAt is the Unix nanosecond of the last log line of a failure.
	loggedAt atomic.Int64
}

func newRateLimiter(client *redis.Client, timeout time.Duration, perSecond int64, now func() time.Time, logger *slog.Logger) *rateLimiter {
	return &rateLimiter{
		client:    client,
		timeout:   timeout,
		perSecond: perSecond,
		now:       now,
		logger:    logger,
		limited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_rate_limited_total",
			Help: "Requests answered 429: the player made more than its limit in one second.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_rate_limit_failures_total",
			Help: "Requests let through without being counted, because Redis did not answer.",
		}),
	}
}

// ipPrefix is put before an address in the key of its counter.
const ipPrefix = "ip:"

// newIPRateLimiter counts the requests of the routes without a token by the
// address they come from (PR-100308), apart from the limit of the players
// and with counters of its own.
func newIPRateLimiter(client *redis.Client, timeout time.Duration, perSecond int64, now func() time.Time, logger *slog.Logger) *rateLimiter {
	l := newRateLimiter(client, timeout, perSecond, now, logger)
	l.limited = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bff_ip_rate_limited_total",
		Help: "Requests of the routes without a token answered 429: their address made more than its limit in one second.",
	})
	l.failures = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bff_ip_rate_limit_failures_total",
		Help: "Requests of the routes without a token let through without being counted, because Redis did not answer.",
	})
	return l
}

func (l *rateLimiter) collectors() []prometheus.Collector {
	return []prometheus.Collector{l.limited, l.failures}
}

// allow counts the request of the player and reports whether it is within
// the limit of its second. It waits for Redis timeout at the most.
func (l *rateLimiter) allow(request context.Context, playerID string) bool {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	key := fmt.Sprintf("%s%s:%d", rateLimitPrefix, playerID, l.now().Unix())
	var count *redis.IntCmd
	// The counter and its expiry in one transaction: a counter is never
	// left without an expiry.
	_, err := l.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		count = pipe.Incr(ctx, key)
		pipe.PExpire(ctx, key, rateLimitTTL)
		return nil
	})
	// A client that went away ended its request: Redis did not fail, and
	// nothing is counted or logged. The request, already over, ends at its
	// next wait.
	if err != nil && errors.Is(request.Err(), context.Canceled) {
		return true
	}
	if err != nil {
		l.failures.Inc()
		if now := time.Now().UnixNano(); now-l.loggedAt.Load() >= int64(failureLogEvery) {
			l.loggedAt.Store(now)
			l.logger.WarnContext(ctx, "the limit of requests is not counted, Redis does not answer: requests pass", "error", err.Error())
		}
		return true
	}
	if count.Val() > l.perSecond {
		l.limited.Inc()
		return false
	}
	return true
}
