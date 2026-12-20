package pgpool

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests open their pools on the stand's PostgreSQL, through its
// PgBouncer and under a service's role, as the services do.

const repoRoot = "../.."

// variable is the name the tests give the connection string.
const variable = "TEST_POSTGRES_DSN"

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{Service: "settlement"},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func TestOpen(t *testing.T) {
	const password = "the-password-of-the-test"
	tests := []struct {
		name string
		// dsn is the connection string; one of the stand when empty, with
		// query added.
		dsn, query string
		maxConns   int32
		wantErr    string
	}{
		{name: "a pool of the limit set", maxConns: 3},
		{name: "a string that asks for another pool", query: "&pool_max_conns=50&pool_min_conns=2&pool_min_idle_conns=2", maxConns: 3},
		{name: "no limit", maxConns: 0, wantErr: variable + ": a pool of 0 connections: the limit must be positive"},
		{
			name:     "not a connection string",
			dsn:      "postgres://settlement:" + password + "@db:port/settlement",
			maxConns: 3,
			wantErr:  variable + ": not a connection string of PostgreSQL",
		},
		{
			name:     "a database out of reach",
			dsn:      "postgres://settlement:" + password + "@127.0.0.1:1/settlement?connect_timeout=1",
			maxConns: 3,
			wantErr:  variable + ": reach PostgreSQL: ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			dsn := tt.dsn
			if dsn == "" {
				dsn = theStand.NewDatabase(ctx, t) + tt.query
			}
			pool, err := Open(ctx, Config{DSN: dsn, Variable: variable, MaxConns: tt.maxConns})
			if tt.wantErr != "" {
				if err == nil || !strings.HasPrefix(err.Error(), tt.wantErr) {
					t.Fatalf("Open = %v, want an error that begins %q", err, tt.wantErr)
				}
				if strings.Contains(err.Error(), password) {
					t.Errorf("the error shows the password: %q", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			if got := pool.Config(); got.MaxConns != tt.maxConns || got.MinConns != 0 || got.MinIdleConns != 0 {
				t.Errorf("the pool keeps %d to %d connections, %d idle at least; want 0 to %d, none idle", got.MinConns, got.MaxConns, got.MinIdleConns, tt.maxConns)
			}
			// The connection of the ping, given back.
			if stat := pool.Stat(); stat.TotalConns() != 1 || stat.AcquiredConns() != 0 {
				t.Errorf("after Open the pool holds %d connections, %d in use; want the one of the ping, idle", stat.TotalConns(), stat.AcquiredConns())
			}
		})
	}
}

// A connection that is not given back holds the close of its pool: Close
// waits CloseTimeout for it and no longer.
func TestClose(t *testing.T) {
	tests := []struct {
		name     string
		keepConn bool
		want     bool
	}{
		{name: "a pool with nothing in use", want: true},
		{name: "a connection never given back", keepConn: true, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool, err := Open(ctx, Config{DSN: theStand.NewDatabase(ctx, t), Variable: variable, MaxConns: 2})
			if err != nil {
				t.Fatal(err)
			}
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !tt.keepConn {
				conn.Release()
			}

			started := time.Now()
			got := Close(pool)
			took := time.Since(started)
			if tt.keepConn {
				// The close goes on in the background and ends with it.
				conn.Release()
			}
			if got != tt.want {
				t.Errorf("Close = %t, want %t", got, tt.want)
			}
			if took > CloseTimeout+500*time.Millisecond {
				t.Errorf("Close took %s, want at most %s", took, CloseTimeout)
			}
		})
	}
}

func TestCollectors(t *testing.T) {
	ctx := testContext(t)
	pool := theStand.NewPool(ctx, t, 4)
	want := map[string]string{
		"db_pool_acquired_connections":       "Connections of the PostgreSQL pool that are in use at the moment.",
		"db_pool_max_connections":            "Size of the PostgreSQL pool: the most connections it opens.",
		"db_pool_acquire_waits_total":        "Acquires of a connection of the PostgreSQL pool that found no idle one and waited for one to be released or opened.",
		"db_pool_acquire_wait_seconds_total": "Time the acquires of db_pool_acquire_waits_total waited, in all.",
		"db_pool_acquires_total":             "Acquires of a connection of the PostgreSQL pool that got one, whether they waited or not.",
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(Collectors(pool, "requests")...)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		help, known := want[family.GetName()]
		if !known || family.GetHelp() != help {
			t.Errorf("%s with the help %q, want one of the five metrics of the pool with its help", family.GetName(), family.GetHelp())
		}
		delete(want, family.GetName())
		labels := family.GetMetric()[0].GetLabel()
		if len(labels) != 1 || labels[0].GetName() != "pool" || labels[0].GetValue() != "requests" {
			t.Errorf("%s has the labels %v, want pool=requests alone", family.GetName(), labels)
		}
	}
	if len(want) > 0 {
		t.Errorf("the pool has no metric %v", want)
	}
	if got := testutil.ToFloat64(Collectors(pool, "requests")[1]); got != 4 {
		t.Errorf("db_pool_max_connections = %v, want 4", got)
	}
}

// An acquire that finds no idle connection and waits for one is counted by
// db_pool_acquire_waits_total, and its wait by
// db_pool_acquire_wait_seconds_total; one that finds an idle connection is
// not. Both are counted by db_pool_acquires_total.
func TestCollectors_waits(t *testing.T) {
	ctx := testContext(t)
	pool := theStand.NewPool(ctx, t, 1)
	collectors := Collectors(pool, "test")
	waits := func() float64 { return testutil.ToFloat64(collectors[2]) }
	seconds := func() float64 { return testutil.ToFloat64(collectors[3]) }
	acquires := func() float64 { return testutil.ToFloat64(collectors[4]) }

	// The one connection is opened first: opening it is a wait of its own.
	opened, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	opened.Release()
	waitsBefore, secondsBefore, acquiresBefore := waits(), seconds(), acquires()

	held, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if waits() != waitsBefore || seconds() != secondsBefore {
		t.Errorf("an acquire that found an idle connection counted as a wait: %v waits, %v s", waits(), seconds())
	}
	if got := acquires(); got != acquiresBefore+1 {
		t.Errorf("db_pool_acquires_total = %v after an acquire that found an idle connection, want %v", got, acquiresBefore+1)
	}

	// The pool is full: the next acquire waits until the connection is
	// released, a second later.
	waited := make(chan error, 1)
	go func() {
		conn, err := pool.Acquire(ctx)
		if err == nil {
			conn.Release()
		}
		waited <- err
	}()
	time.Sleep(time.Second)
	held.Release()
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	if got := waits(); got != waitsBefore+1 {
		t.Errorf("db_pool_acquire_waits_total = %v after an acquire that waited, want %v", got, waitsBefore+1)
	}
	if got := acquires(); got != acquiresBefore+2 {
		t.Errorf("db_pool_acquires_total = %v after an acquire that waited, want %v", got, acquiresBefore+2)
	}
	// A loaded runner may start the acquire late: the test asks only that
	// the time grew.
	if got := seconds() - secondsBefore; got <= 0 {
		t.Errorf("db_pool_acquire_wait_seconds_total grew by %v s for an acquire that waited", got)
	}
}
