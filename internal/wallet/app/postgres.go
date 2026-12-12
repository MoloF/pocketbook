package app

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

// openPool returns a pool of connections of the service, with the database
// reached once already: a service that cannot reach its database does not
// start.
//
// The pool opens connections as they are needed, up to maxConns. They are
// connections to PgBouncer, in transaction mode: each lends a server
// connection for one transaction, so the pool keeps nothing in a session.
// The driver stays in its default mode, which prepares every statement
// under a name; PgBouncer prepares it again on a server connection that
// lacks it (max_prepared_statements in pgbouncer.ini).
//
// variable is the environment variable the connection string came in: the
// name an error gives.
func openPool(ctx context.Context, dsn string, maxConns int32, variable string) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The error of the driver is not passed on: it quotes the string it
		// could not read, and hides the password in it only as well as it
		// could find one in a string that is not valid.
		return nil, errors.New(variable + ": not a connection string of PostgreSQL")
	}
	config.MaxConns = maxConns

	// The context of the pool is only that of its creation; ctx ends with
	// the service, long after.
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("%s: create the pool of PostgreSQL connections: %w", variable, err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	// The error names the user, the database and the address, never the
	// password.
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("%s: reach PostgreSQL: %w", variable, err)
	}
	return pool, nil
}

// closePool closes the pool and reports whether it closed within
// poolCloseTimeout.
//
// Close returns when every connection is closed, and the driver takes its
// time over one whose query was just cancelled: it first asks the server to
// cancel the query, and waits up to 15 seconds for a server that does not
// answer. A service that is stopped because its database hangs would hang
// with it. So the wait has an end; the connections left then are closed by
// the driver in the background, or by the exit of the process.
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

// The names of the three pools of the service in the label pool of their
// metrics.
const (
	requestsPool   = "requests"
	workerPool     = "worker"
	settlementPool = "settlement"
)

// poolMetrics are the metrics of a pool, read from it at every scrape, with
// the name of the pool as a label: the requests, the background and the
// settlements each have one. The share of a pool in use is the first gauge
// divided by the second; the two counters are the acquires that waited for a
// connection and how long they waited.
func poolMetrics(pool *pgxpool.Pool, name string) []prometheus.Collector {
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
