package player

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// connectTimeout is how long the service waits at its start for the
	// database to answer.
	connectTimeout = 10 * time.Second
	// poolCloseTimeout is how long the service waits at its stop for the
	// pool to close. A pool whose database answers closes in milliseconds.
	poolCloseTimeout = time.Second
)

// openPool returns the pool of the service, with the database reached once
// already: a service that cannot reach its database does not start.
//
// The connections lead to PgBouncer, in transaction mode: each lends a
// server connection for one transaction, so the pool keeps nothing in a
// session. The pool opens them as they are needed, up to maxConns, and
// keeps none open for nothing: MinConns is 0, written out.
func openPool(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The error of the driver is not passed on: it quotes the string it
		// could not read, and hides the password in it only as well as it
		// could find one in a string that is not valid.
		return nil, errors.New("PLAYER_POSTGRES_DSN: not a connection string of PostgreSQL")
	}
	config.MaxConns = maxConns
	config.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("PLAYER_POSTGRES_DSN: create the pool of PostgreSQL connections: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	// The error names the user, the database and the address, never the
	// password.
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("PLAYER_POSTGRES_DSN: reach PostgreSQL: %w", err)
	}
	return pool, nil
}

// closePool closes the pool and reports whether it closed within
// poolCloseTimeout. The driver waits up to 15 seconds for a server that does
// not answer the cancel of a query: a service stopped because its database
// hangs would hang with it.
func closePool(pool *pgxpool.Pool) bool {
	closed := make(chan struct{})
	go func() {
		pool.Close()
		close(closed)
	}()
	limit := time.NewTimer(poolCloseTimeout)
	defer limit.Stop()
	select {
	case <-closed:
		return true
	case <-limit.C:
		return false
	}
}

// poolName is the name of the pool in the label pool of its metrics, as
// wallet-service names its pools.
const poolName = "player"

// poolMetrics are the metrics of the pool, read from it at every scrape: the
// share of the pool in use is the first gauge divided by the second; the two
// counters are the acquires that waited for a connection and how long.
func poolMetrics(pool *pgxpool.Pool) []prometheus.Collector {
	labels := prometheus.Labels{"pool": poolName}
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
		// The wait is what starves a pool, not its share in use: a pool
		// whose loops each hold a connection may be full at an instant
		// and keep none of them waiting (C-0011).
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
	}
}
