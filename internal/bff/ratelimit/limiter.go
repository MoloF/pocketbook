// Package ratelimit keeps BFF's counters in Redis, so that its replicas
// count together: each player's and each client address's requests in a
// window of one calendar second, and each player's wrong passwords. Redis
// that does not answer limits nobody: the counters protect the services from
// a noisy client, and taking money must not depend on Redis. It is an
// adapter: the HTTP transport asks it and answers 429 or 401 itself.
//
// The keys are written in MEC-BFF.
package ratelimit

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

// A player's counter of one second lives under ratelimit:<player_id>:<unix
// second>, an address's under ratelimit:ip:<address>:<unix second>, for two
// seconds: long enough to count the whole second, short enough that a
// player's counters are never more than two.
const (
	keyPrefix = "ratelimit:"
	ipPrefix  = keyPrefix + "ip:"
	window    = 2 * time.Second
	// failureLogEvery is how often a Redis that does not answer is logged:
	// every request would log it otherwise.
	failureLogEvery = 10 * time.Second
)

// Limiter counts requests by player or by address and refuses those over
// the limit of their second. A request it could not count is let through,
// counted as a failure and logged now and then.
type Limiter struct {
	client    *redis.Client
	prefix    string
	timeout   time.Duration
	perSecond int64
	now       func() time.Time
	logger    *slog.Logger

	limited  prometheus.Counter
	failures prometheus.Counter
	// loggedAt is the Unix nanosecond of the last failure's log line.
	loggedAt atomic.Int64
}

// Config is a limit and what its calls of Redis may take.
type Config struct {
	PerSecond int64
	// Timeout bounds one call of Redis.
	Timeout time.Duration
	// Now is the clock of the window.
	Now func() time.Time
}

// NewPlayers returns the limit of each player's requests.
func NewPlayers(client *redis.Client, cfg Config, logger *slog.Logger) *Limiter {
	return &Limiter{
		client: client, prefix: keyPrefix, timeout: cfg.Timeout, perSecond: cfg.PerSecond, now: cfg.Now, logger: logger,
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

// NewAddresses returns the limit of the token-free routes' requests by the
// client address they come from, with counters apart from the players'.
func NewAddresses(client *redis.Client, cfg Config, logger *slog.Logger) *Limiter {
	return &Limiter{
		client: client, prefix: ipPrefix, timeout: cfg.Timeout, perSecond: cfg.PerSecond, now: cfg.Now, logger: logger,
		limited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_ip_rate_limited_total",
			Help: "Requests of the routes without a token answered 429: their address made more than its limit in one second.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_ip_rate_limit_failures_total",
			Help: "Requests of the routes without a token let through without being counted, because Redis did not answer.",
		}),
	}
}

// Collectors are the limit's metrics.
func (l *Limiter) Collectors() []prometheus.Collector {
	return []prometheus.Collector{l.limited, l.failures}
}

// Allow counts a request of who, a player_id or an address, and reports
// whether it is within the limit of its second. It waits for Redis its
// timeout at the most.
func (l *Limiter) Allow(request context.Context, who string) bool {
	ctx, cancel := context.WithTimeout(request, l.timeout)
	defer cancel()
	key := fmt.Sprintf("%s%s:%d", l.prefix, who, l.now().Unix())
	var count *redis.IntCmd
	// The counter and its expiry in one transaction: a counter is never
	// left without an expiry.
	_, err := l.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		count = pipe.Incr(ctx, key)
		pipe.PExpire(ctx, key, window)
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
