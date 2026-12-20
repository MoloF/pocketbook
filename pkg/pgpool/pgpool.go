// Package pgpool opens and closes a service's PostgreSQL connection pool:
// with the limit the configuration sets, the database reached once before
// the service starts, and a close that a hanging database cannot hold up.
//
// The connections lead to PgBouncer in transaction mode: each lends a server
// connection for one transaction, so the pool keeps nothing in a session.
// Every role has its own limit at every layer. A connection string never
// reaches an error: it holds a password.
//
// Process plumbing (MEC-PACKAGES, RULE-CONNECTION-LIMITS-PER-ROLE).
package pgpool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// ConnectTimeout is the time a service has at its start to reach its
// database, and to check what is in it.
const ConnectTimeout = 10 * time.Second

// CloseTimeout is the time Close waits for the pool to close. A pool whose
// database answers closes in milliseconds.
const CloseTimeout = time.Second

// Config is a pool to open.
type Config struct {
	// DSN is the connection string, a URL or key=value pairs.
	DSN string
	// Variable names the environment variable DSN came from: every error
	// of Open begins with it.
	Variable string
	// MaxConns is the most connections the pool opens: the share of the
	// service in the connections PgBouncer lets in under its alias.
	MaxConns int32
}

// Open returns the pool, with the database reached once already: a service
// that cannot reach its database does not start. The pool opens connections
// as they are needed, up to MaxConns, and keeps none open for nothing,
// whatever the connection string asks.
func Open(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	// The driver would read zero as unset and size the pool by the
	// machine's processors, past PgBouncer's limits.
	if cfg.MaxConns <= 0 {
		return nil, fmt.Errorf("%s: a pool of %d connections: the limit must be positive", cfg.Variable, cfg.MaxConns)
	}
	config, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		// The error of the driver quotes the string it could not read, and
		// hides a password in it only as well as it finds one.
		return nil, errors.New(cfg.Variable + ": not a connection string of PostgreSQL")
	}
	config.MaxConns = cfg.MaxConns
	config.MinConns = 0
	config.MinIdleConns = 0

	// ctx serves the pool's creation only.
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("%s: create the pool of PostgreSQL connections: %w", cfg.Variable, err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, ConnectTimeout)
	defer cancel()
	// The error names the user, the database and the address, never the
	// password.
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("%s: reach PostgreSQL: %w", cfg.Variable, err)
	}
	return pool, nil
}

// Close closes the pool and reports whether it closed within CloseTimeout.
//
// The driver closes a connection whose query was just cancelled only once
// the server has answered the cancel, and waits up to 15 seconds for one
// that does not: a service stopped because its database hangs would hang
// with it. The connections left at the deadline are closed by the driver in
// the background, or by the exit of the process.
func Close(pool *pgxpool.Pool) bool {
	closed := make(chan struct{})
	go func() {
		pool.Close()
		close(closed)
	}()
	limit := time.NewTimer(CloseTimeout)
	defer limit.Stop()
	select {
	case <-closed:
		return true
	case <-limit.C:
		return false
	}
}

// Collectors returns the metrics of the pool, read from it at every scrape,
// with name in the label pool. The share of the pool in use is the first
// gauge divided by the second; the counters are the acquires that waited
// for a connection, how long they waited in all, and all the acquires.
func Collectors(pool *pgxpool.Pool, name string) []prometheus.Collector {
	labels := prometheus.Labels{"pool": name}
	return []prometheus.Collector{
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "db_pool_acquired_connections",
			Help:        "Connections of the PostgreSQL pool that are in use at the moment.",
			ConstLabels: labels,
		}, func() float64 { return float64(pool.Stat().AcquiredConns()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "db_pool_max_connections",
			Help:        "Size of the PostgreSQL pool: the most connections it opens.",
			ConstLabels: labels,
		}, func() float64 { return float64(pool.Stat().MaxConns()) }),
		// The wait starves a pool, not its share in use: a pool whose loops
		// each hold a connection may be full at an instant and keep none
		// of them waiting.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "db_pool_acquire_waits_total",
			Help:        "Acquires of a connection of the PostgreSQL pool that found no idle one and waited for one to be released or opened.",
			ConstLabels: labels,
		}, func() float64 { return float64(pool.Stat().EmptyAcquireCount()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "db_pool_acquire_wait_seconds_total",
			Help:        "Time the acquires of db_pool_acquire_waits_total waited, in all.",
			ConstLabels: labels,
		}, func() float64 { return pool.Stat().EmptyAcquireWaitTime().Seconds() }),
		// The wait over all the acquires is what each caller waits on
		// average, which more traffic alone does not raise.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "db_pool_acquires_total",
			Help:        "Acquires of a connection of the PostgreSQL pool that got one, whether they waited or not.",
			ConstLabels: labels,
		}, func() float64 { return float64(pool.Stat().AcquireCount()) }),
	}
}
