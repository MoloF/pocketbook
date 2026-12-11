package main

import (
	"context"
	"errors"
	"math/big"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// fiveMinutesOfPgBouncerSamples is a sample every 5 s of a five-minute run
// of the pools of the service and of the load. The service had a client
// waiting for half a millisecond once, the load three clients for 12.25 ms.
// The totals of SHOW STATS count from before the run: the service ran 12
// transactions between two samples and its clients waited 0.72 ms in the
// run, the load 150 and 45 ms.
func fiveMinutesOfPgBouncerSamples() []pgbouncerSample {
	service := poolKey{Database: "wallet", User: "wallet"}
	load := poolKey{Database: "wallet_load", User: "wallet"}
	samples := make([]pgbouncerSample, 0, 61)
	for k, at := 0, time.Duration(0); at <= 5*time.Minute; k, at = k+1, at+5*time.Second {
		s := pgbouncerSample{At: at, Pools: []poolWait{
			{poolKey: service, Waited: 2 * time.Millisecond, Transactions: 100 + 12*int64(k)},
			{poolKey: load, Waited: 10 * time.Millisecond, Transactions: 400 + 150*int64(k)},
		}}
		switch at {
		case time.Minute:
			s.Pools[0].Waiting, s.Pools[0].MaxWait = 1, 500*time.Microsecond
		case 2 * time.Minute:
			s.Pools[1].Waiting, s.Pools[1].MaxWait = 3, 12250*time.Microsecond
		}
		// Waits between two samples show in the totals only.
		if at >= time.Minute {
			s.Pools[0].Waited += 720 * time.Microsecond
		}
		if at >= 2*time.Minute {
			s.Pools[1].Waited += 45 * time.Millisecond
		}
		samples = append(samples, s)
	}
	return samples
}

// A row of SHOW POOLS as the driver hands it over: the numbers in the Go
// type of their column, int4 for those the harness reads.
func TestPoolOf(t *testing.T) {
	row := func(change func(map[string]any)) map[string]any {
		r := map[string]any{
			"database": "wallet", "user": "wallet", "cl_active": int32(4), "cl_waiting": int32(2),
			"sv_active": int32(10), "maxwait": int32(1), "maxwait_us": int32(250000),
			"pool_mode": "transaction", "load_balance_hosts": nil,
		}
		change(r)
		return r
	}
	tests := []struct {
		name    string
		row     map[string]any
		want    poolWait
		wantErr string
	}{
		{
			name: "seconds and microseconds of the wait add up",
			row:  row(func(map[string]any) {}),
			want: poolWait{poolKey: poolKey{Database: "wallet", User: "wallet"}, Waiting: 2, MaxWait: 1250 * time.Millisecond},
		},
		{
			name: "no client waits",
			row:  row(func(r map[string]any) { r["cl_waiting"], r["maxwait"], r["maxwait_us"] = int32(0), int32(0), int32(0) }),
			want: poolWait{poolKey: poolKey{Database: "wallet", User: "wallet"}},
		},
		{
			name: "a number of a wider type",
			row:  row(func(r map[string]any) { r["maxwait_us"] = int64(7) }),
			want: poolWait{poolKey: poolKey{Database: "wallet", User: "wallet"}, Waiting: 2, MaxWait: time.Second + 7*time.Microsecond},
		},
		{name: "a version without the wait", row: row(func(r map[string]any) { delete(r, "maxwait") }), wantErr: "no column maxwait"},
		{name: "a version without the microseconds", row: row(func(r map[string]any) { delete(r, "maxwait_us") }), wantErr: "no column maxwait_us"},
		{name: "a wait given as text", row: row(func(r map[string]any) { r["maxwait"] = "1" }), wantErr: "column maxwait is string"},
		{name: "a pool without its alias", row: row(func(r map[string]any) { r["database"] = nil }), wantErr: "column database is <nil>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := poolOf(tt.row)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("poolOf = %+v, %v, want an error with %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("poolOf: %v", err)
			}
			if got != tt.want {
				t.Errorf("poolOf = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// A row of SHOW STATS: the totals are numeric, a version of PgBouncer may
// give them in another integer type.
func TestTotalsOf(t *testing.T) {
	numeric := func(n int64) pgtype.Numeric { return pgtype.Numeric{Int: big.NewInt(n), Valid: true} }
	row := func(change func(map[string]any)) map[string]any {
		r := map[string]any{
			"database": "wallet", "total_xact_count": numeric(1500), "total_query_count": numeric(3000),
			"total_wait_time": numeric(2750), "avg_wait_time": numeric(1),
		}
		change(r)
		return r
	}
	tests := []struct {
		name    string
		row     map[string]any
		want    aliasTotals
		wantErr string
	}{
		{name: "numeric totals", row: row(func(map[string]any) {}), want: aliasTotals{database: "wallet", waited: 2750 * time.Microsecond, transactions: 1500}},
		{name: "integer totals", row: row(func(r map[string]any) { r["total_wait_time"], r["total_xact_count"] = int64(9), int64(3) }), want: aliasTotals{database: "wallet", waited: 9 * time.Microsecond, transactions: 3}},
		{name: "a version without the wait", row: row(func(r map[string]any) { delete(r, "total_wait_time") }), wantErr: "no column total_wait_time"},
		{name: "a wait given as text", row: row(func(r map[string]any) { r["total_wait_time"] = "9" }), wantErr: "column total_wait_time is string"},
		{name: "a numeric that is not whole", row: row(func(r map[string]any) {
			r["total_xact_count"] = pgtype.Numeric{Int: big.NewInt(15), Exp: -1, Valid: true}
		}), wantErr: "column total_xact_count"},
		{name: "a row without its alias", row: row(func(r map[string]any) { r["database"] = nil }), wantErr: "column database is <nil>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := totalsOf(tt.row)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("totalsOf = %+v, %v, want an error with %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("totalsOf: %v", err)
			}
			if got != tt.want {
				t.Errorf("totalsOf = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Every pool is judged by its own worst sample, whatever the other pools did
// at the time.
func TestMeasurePgBouncer(t *testing.T) {
	got, err := measurePgBouncer(fiveMinutesOfPgBouncerSamples())
	if err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	want := []poolOutcome{
		{
			poolKey: poolKey{Database: "wallet", User: "wallet"}, WaitWorstMs: 0.5, WaitingPeak: 1,
			Transactions: 720, WaitTotalMs: 0.72, WaitPerTransactionMs: 0.001,
		},
		{
			poolKey: poolKey{Database: "wallet_load", User: "wallet"}, WaitWorstMs: 12.25, WaitingPeak: 3,
			Transactions: 9000, WaitTotalMs: 45, WaitPerTransactionMs: 0.005,
		},
	}
	if len(got) != len(want) {
		t.Fatalf("measurePgBouncer = %+v, want %+v", got, want)
	}
	for i := range got {
		// The share per transaction is a division: compared rounded.
		got[i].WaitTotalMs, got[i].WaitPerTransactionMs = rounded(got[i].WaitTotalMs), rounded(got[i].WaitPerTransactionMs)
		if got[i] != want[i] {
			t.Errorf("pool %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// Nothing seen is nothing to judge, not a pass.
	if pools, err := measurePgBouncer(nil); err == nil {
		t.Errorf("measurePgBouncer without samples = %+v, want an error", pools)
	}
}

// T-0009, DEC-100110: a PgBouncer that starts again during the run begins
// its totals from zero. The run fails and says why, instead of reading the
// totals of the new PgBouncer as the waits of the run.
func TestARestartOfPgBouncerFailsTheRun(t *testing.T) {
	for _, total := range []string{"total_wait_time", "total_xact_count"} {
		t.Run(total, func(t *testing.T) {
			samples := fiveMinutesOfPgBouncerSamples()
			restarted := &samples[30].Pools[1]
			if total == "total_wait_time" {
				restarted.Waited = 0
			} else {
				restarted.Transactions = 3
			}
			_, err := measurePgBouncer(samples)
			if !errors.Is(err, errPgBouncerRestarted) || !strings.Contains(err.Error(), "wallet_load/wallet") {
				t.Errorf("measurePgBouncer = %v, want PgBouncer restarted, naming the pool", err)
			}
		})
	}
}

// The pools whose waits a run judges are those its connection strings lead
// to, and a run that judges them needs the console.
func TestPoolsToWatch(t *testing.T) {
	const (
		service = "postgres://wallet:" + passwordOfTheTest + "@127.0.0.1:6432/wallet?sslmode=disable"
		worker  = "postgres://wallet:" + passwordOfTheTest + "@127.0.0.1:6432/wallet_worker?sslmode=disable"
		load    = "postgres://wallet:" + passwordOfTheTest + "@127.0.0.1:6432/wallet_load?sslmode=disable"
		console = "postgres://pgbouncer_stats:" + passwordOfTheTest + "@127.0.0.1:6432/pgbouncer?sslmode=disable"
	)
	withBets := profile{Name: "soak", BetRate: 50, ReadRate: 20, FeedRate: 100, PlayerRate: 1}
	requestsOnly := profile{Name: "smoke"}
	tests := []struct {
		name    string
		cfg     config
		p       profile
		want    []poolKey
		wantErr string
	}{
		{
			name: "the requests, the background and the harness",
			cfg:  config{ServiceDSN: service, WorkerDSN: worker, LoadDSN: load, StatsDSN: console},
			p:    withBets,
			want: []poolKey{{Database: "wallet", User: "wallet"}, {Database: "wallet_worker", User: "wallet"}, {Database: "wallet_load", User: "wallet"}},
		},
		{
			// The harness opens no pool of its own then.
			name: "a profile without bets",
			cfg:  config{ServiceDSN: service, WorkerDSN: worker, LoadDSN: load, StatsDSN: console},
			p:    requestsOnly,
			want: []poolKey{{Database: "wallet", User: "wallet"}, {Database: "wallet_worker", User: "wallet"}},
		},
		{
			// The tests give every connection string the one database of
			// the test.
			name: "strings that lead to one pool watch it once",
			cfg:  config{ServiceDSN: load, WorkerDSN: load, LoadDSN: load, StatsDSN: console},
			p:    withBets,
			want: []poolKey{{Database: "wallet_load", User: "wallet"}},
		},
		{name: "no console", cfg: config{ServiceDSN: service, LoadDSN: load}, p: withBets, wantErr: "PGBOUNCER_STATS_DSN is not set"},
		{name: "no pool to watch", cfg: config{LoadDSN: load, StatsDSN: console}, p: requestsOnly, wantErr: "no connection string of the run leads there"},
		{
			name:    "a connection string of the service that is not one",
			cfg:     config{ServiceDSN: "user=wallet password = " + passwordOfTheTest + " host", StatsDSN: console},
			p:       requestsOnly,
			wantErr: "WALLET_POSTGRES_DSN is not a connection string of PostgreSQL",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := poolsToWatch(tt.cfg, tt.p)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("poolsToWatch = %v, %v, want an error with %q", got, err, tt.wantErr)
				}
				if strings.Contains(err.Error(), passwordOfTheTest) {
					t.Errorf("the error shows the password: %q", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("poolsToWatch: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("poolsToWatch = %v, want %v", got, tt.want)
			}
		})
	}
}

// DEC-100107: the harness reads the pools from the console of a real
// PgBouncer, the one in front of the database of the tests. A pool shows
// once a client has connected through it; the console is no pool of server
// connections and is left out.
func TestReadPoolsFromTheConsole(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dsn := newDatabase(t)
	client, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect through PgBouncer: %v", err)
	}
	defer func() { _ = client.Close(ctx) }()
	if _, err := client.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("query through PgBouncer: %v", err)
	}
	want, err := expectedPool(dsn, loadDSNVariable)
	if err != nil {
		t.Fatal(err)
	}
	console := theStand.PgBouncerStats(t)

	t.Run("the pool of the client", func(t *testing.T) {
		taken, err := takePgBouncerSample(ctx, console, []poolKey{want}, time.Now())
		if err != nil {
			t.Fatalf("takePgBouncerSample: %v", err)
		}
		for _, pool := range taken.Pools {
			if pool.Database == consoleDatabase {
				t.Errorf("the sample has the pool of the console: %+v", taken.Pools)
			}
			if pool.poolKey == want && (pool.Waiting != 0 || pool.MaxWait != 0) {
				t.Errorf("pool %s = %+v, want no client waiting: its only client is idle", want, pool)
			}
			// The query of the client is a transaction of its alias.
			if pool.poolKey == want && pool.Transactions < 1 {
				t.Errorf("pool %s = %+v, want the transaction of its client counted", want, pool)
			}
		}
	})

	t.Run("a pool nobody goes through", func(t *testing.T) {
		absent := poolKey{Database: "wallet", User: "wallet"}
		_, err := takePgBouncerSample(ctx, console, []poolKey{want, absent}, time.Now())
		if err == nil || !strings.Contains(err.Error(), "SHOW POOLS has no pool wallet/wallet") {
			t.Errorf("takePgBouncerSample = %v, want an error naming the pool that is not there", err)
		}
	})

	t.Run("a password the console does not accept", func(t *testing.T) {
		wrong, err := url.Parse(console)
		if err != nil {
			t.Fatal(err)
		}
		wrong.User = url.UserPassword(wrong.User.Username(), passwordOfTheTest)
		_, err = readPools(ctx, wrong.String())
		if err == nil || !strings.Contains(err.Error(), "connect to the console of PgBouncer") {
			t.Fatalf("readPools = %v, want an error of the connection", err)
		}
		if strings.Contains(err.Error(), passwordOfTheTest) {
			t.Errorf("the error shows the password: %q", err)
		}
	})

	t.Run("a connection string that is not one", func(t *testing.T) {
		_, err := readPools(ctx, "user=pgbouncer_stats password = "+passwordOfTheTest+" host")
		if err == nil || !strings.Contains(err.Error(), "PGBOUNCER_STATS_DSN is not a connection string") {
			t.Fatalf("readPools = %v, want an error naming the variable", err)
		}
		if strings.Contains(err.Error(), passwordOfTheTest) {
			t.Errorf("the error shows the password: %q", err)
		}
	})

	t.Run("nothing listens at the address", func(t *testing.T) {
		started := time.Now()
		if _, err := readPools(ctx, "postgres://pgbouncer_stats:x@"+freeAddr(t)+"/pgbouncer?sslmode=disable"); err == nil {
			t.Fatal("readPools succeeded with nothing listening, want an error")
		}
		if elapsed := time.Since(started); elapsed > hangAfter {
			t.Errorf("readPools returned after %s, want it within %s", elapsed, hangAfter)
		}
	})
}

// The service gets its own two connection strings and none of the others:
// the one of the load, the one of the console and the passwords of Redis are
// of no use to it.
func TestServiceEnvKeepsTheOtherConnectionStringsOut(t *testing.T) {
	t.Setenv(serviceDSNVariable, "postgres://wallet:from-make@db/wallet")
	t.Setenv(workerDSNVariable, "postgres://wallet:from-make@db/wallet_worker")
	t.Setenv(loadDSNVariable, "postgres://wallet:secret@db/wallet_load")
	t.Setenv(statsDSNVariable, "postgres://pgbouncer_stats:secret@db/pgbouncer")
	t.Setenv(lineRedisPasswordVariable, passwordOfTheTest)
	t.Setenv(redisPasswordVariable, passwordOfTheTest)

	env := serviceEnv(config{ServiceDSN: "postgres://wallet:given@db/wallet", WorkerDSN: "postgres://wallet:given@db/wallet_worker"})
	got := map[string][]string{}
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		switch name {
		case loadDSNVariable, statsDSNVariable, lineRedisPasswordVariable, redisPasswordVariable:
			t.Errorf("the service gets %s", name)
		case serviceDSNVariable, workerDSNVariable:
			got[name] = append(got[name], value)
		}
	}
	// Of two values for one variable the later wins: the one of the config.
	for name, want := range map[string]string{
		serviceDSNVariable: "postgres://wallet:given@db/wallet",
		workerDSNVariable:  "postgres://wallet:given@db/wallet_worker",
	} {
		if values := got[name]; len(values) == 0 || values[len(values)-1] != want {
			t.Errorf("the service gets %s = %q, want the one of the config last", name, values)
		}
	}
}

// DEC-100107, T-0009 AC-05: a run that judges the waits in PgBouncer reads the
// pools of its connection strings in every sample and judges each of them.
// A connection string whose pool never shows does not go through PgBouncer,
// and the run fails.
func TestRunJudgesTheWaitsInPgBouncer(t *testing.T) {
	const profiles = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {
		"errors": 0, "pgbouncer_wait_worst_ms": 100, "pgbouncer_wait_per_xact_ms": 5}}}`

	tests := []struct {
		name string
		// workerDSN is the connection string of the background the
		// stand-in service is given; it connects nowhere.
		workerDSN   func(service string) string
		wantFailure string
	}{
		{name: "the pool of the service", workerDSN: func(service string) string { return service }},
		{
			name: "a background whose pool never shows",
			workerDSN: func(service string) string {
				u, err := url.Parse(service)
				if err != nil {
					t.Fatal(err)
				}
				u.Path = "/wallet_worker"
				return u.String()
			},
			wantFailure: "SHOW POOLS has no pool wallet_worker/wallet",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", profiles)
			h.cfg.ServiceDSN = newDatabase(t)
			h.cfg.WorkerDSN = tt.workerDSN(h.cfg.ServiceDSN)
			h.cfg.StatsDSN = theStand.PgBouncerStats(t)
			// The stand-in service connects nowhere: the test goes through
			// the pool of the service once, so that it shows.
			conn, err := pgx.Connect(context.Background(), h.cfg.ServiceDSN)
			if err == nil {
				_, err = conn.Exec(context.Background(), "SELECT 1")
				_ = conn.Close(context.Background())
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv(statsDSNVariable, h.cfg.StatsDSN)
			t.Setenv(k6SummaryEnv, cleanSummary)

			passed, err := h.run(context.Background(), t)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			written := h.report(t)
			if written == nil {
				t.Fatal("no report was written")
			}
			if tt.wantFailure != "" {
				if passed || !slices.ContainsFunc(written.Failures, func(f string) bool { return strings.Contains(f, tt.wantFailure) }) {
					t.Errorf("run passed = %v with failures %q, want a failure with %q", passed, written.Failures, tt.wantFailure)
				}
				return
			}
			if !passed {
				t.Fatalf("run failed: %q, checks %+v", written.Failures, written.Checks)
			}
			pool, err := expectedPool(h.cfg.ServiceDSN, serviceDSNVariable)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"PgBouncer wait worst " + pool.String(), "PgBouncer wait per transaction " + pool.String()} {
				if !slices.ContainsFunc(written.Checks, func(c check) bool { return c.Name == name && c.Pass }) {
					t.Errorf("the checks %+v have no passed check %q", written.Checks, name)
				}
			}
			if !strings.Contains(written.markdown, "| "+pool.String()+" | ") {
				t.Errorf("the report has no row of the pool %s:\n%s", pool, written.markdown)
			}
		})
	}
}
