// Package redisclient opens BFF's client of the shared Redis, which the
// catalog reader and the counters share: a pool that is BFF's hard share of
// the server's connections, no retries, and the pool's metrics. It is
// process plumbing of BFF alone: what BFF reads and writes there is the
// catalog's and the counters' own.
//
// BFF's share of Redis is written in MEC-BFF and MEC-INFRA.
package redisclient

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// Config is the server, BFF's ACL user there and its pool.
type Config struct {
	Addr, User, Password string
	// PoolSize is the most connections BFF opens: its share of the shared
	// Redis's maxclients.
	PoolSize int
	// Timeout is all one use of Redis has: a connection, a read, a write.
	Timeout time.Duration
}

// New returns the client. Nothing connects yet.
func New(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Username: cfg.User,
		Password: cfg.Password,
		// The pool is a hard limit: no connection is opened beyond it.
		PoolSize:       cfg.PoolSize,
		MaxActiveConns: cfg.PoolSize,
		// go-redis keeps a second pool for pipelines, ten connections by
		// default, outside MaxActiveConns, and the limit of requests runs in
		// a pipeline. Without it pipelines run on the pool above, and BFF's
		// share stays what maxclients counts.
		PipelinePoolSize: -1,
		// A use waits for a connection half of its time. Only a wait that
		// ends on this timer counts in PoolStats().Timeouts, which the soak
		// judges: a wait as long as the command's deadline would end on that
		// deadline, uncounted.
		PoolTimeout:  cfg.Timeout / 2,
		DialTimeout:  cfg.Timeout,
		ReadTimeout:  cfg.Timeout,
		WriteTimeout: cfg.Timeout,
		// One attempt: while Redis is away go-redis probes it by itself.
		DialerRetries: 1,
		// The request's deadline ends its commands too.
		ContextTimeoutEnabled: true,
		// A request is not held up by retries: the limit lets it through,
		// the catalog answers 503 and the client asks again.
		MaxRetries: -1,
		// CLIENT SETINFO and CLIENT MAINT_NOTIFICATIONS: BFF's ACL user has
		// no right to them, and no use for them.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

// Collectors are the pool's metrics, read at every scrape. In-use over max is
// the pool's share in use; a full pool that kept nobody waiting is the pool
// at work, so its waits tell starvation and the share does not.
func Collectors(client *redis.Client, size int) []prometheus.Collector {
	return []prometheus.Collector{
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bff_redis_pool_in_use_connections",
			Help: "Connections of the pool of Redis that are in use at the moment.",
		}, func() float64 {
			stats := client.PoolStats()
			return float64(stats.TotalConns - stats.IdleConns)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bff_redis_pool_max_connections",
			Help: "Size of the pool of Redis: the most connections it opens.",
		}, func() float64 { return float64(size) }),
		// A request that waited until the pool's timeout got no connection:
		// the limit let it through uncounted, or the catalog answered 503.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "bff_redis_pool_timeouts_total",
			Help: "Times a request waited for a connection of the pool of Redis until its timeout and got none.",
		}, func() float64 { return float64(client.PoolStats().Timeouts) }),
		// go-redis counts a wait here once it got its turn, before it takes
		// an idle connection or dials one: a wait that timed out is in the
		// counter above, and one its caller gave up on is in neither.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "bff_redis_pool_waits_total",
			Help: "Times a request found every connection of the Redis pool in use, waited and got its turn.",
		}, func() float64 { return float64(client.PoolStats().WaitCount) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "bff_redis_pool_wait_seconds_total",
			Help: "Time the waits of bff_redis_pool_waits_total took, in all.",
		}, func() float64 { return time.Duration(client.PoolStats().WaitDurationNs).Seconds() }),
	}
}
