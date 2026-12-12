package app

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// C-0011: a pool is judged by its wait. An acquire that finds no idle
// connection and waits for one to be released is counted by
// db_pool_acquire_waits_total, and the time it waited by
// db_pool_acquire_wait_seconds_total; an acquire that finds one is not.
func TestPoolMetricsCountTheAcquiresThatWaited(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	metric := func(name string) float64 {
		t.Helper()
		for _, collector := range poolMetrics(pool, workerPool) {
			if got := testutil.CollectAndCount(collector, name); got == 1 {
				return testutil.ToFloat64(collector)
			}
		}
		t.Fatalf("no %s among the metrics of the pool", name)
		return 0
	}

	// The one connection is opened first: opening it is a wait of its own.
	opened, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	opened.Release()
	waitsBefore, secondsBefore := metric("db_pool_acquire_waits_total"), metric("db_pool_acquire_wait_seconds_total")

	// An idle connection: no wait.
	idle, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := metric("db_pool_acquire_waits_total"); got != waitsBefore {
		t.Errorf("db_pool_acquire_waits_total = %v after an acquire that found an idle connection, want %v", got, waitsBefore)
	}
	if got := metric("db_pool_acquire_wait_seconds_total"); got != secondsBefore {
		t.Errorf("db_pool_acquire_wait_seconds_total = %v after an acquire that found an idle connection, want %v", got, secondsBefore)
	}

	// The pool is full: the next acquire waits until the connection is
	// released, a second later.
	waited := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		conn, err := pool.Acquire(ctx)
		if err == nil {
			conn.Release()
		}
		waited <- err
	}()
	<-started
	time.Sleep(time.Second)
	idle.Release()
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	if got := metric("db_pool_acquire_waits_total"); got != waitsBefore+1 {
		t.Errorf("db_pool_acquire_waits_total = %v after an acquire that waited, want %v", got, waitsBefore+1)
	}
	// It waited about a second; a loaded runner may start it late, so the
	// test asks only that the time grew.
	if got := metric("db_pool_acquire_wait_seconds_total") - secondsBefore; got <= 0 {
		t.Errorf("db_pool_acquire_wait_seconds_total grew by %v s for an acquire that waited", got)
	}
}
