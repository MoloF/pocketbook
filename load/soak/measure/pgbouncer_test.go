package measure

import (
	"context"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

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
		want    PoolWait
		wantErr string
	}{
		{
			name: "seconds and microseconds of the wait add up",
			row:  row(func(map[string]any) {}),
			want: PoolWait{PoolKey: PoolKey{Database: "wallet", User: "wallet"}, Waiting: 2, MaxWait: 1250 * time.Millisecond},
		},
		{
			name: "no client waits",
			row:  row(func(r map[string]any) { r["cl_waiting"], r["maxwait"], r["maxwait_us"] = int32(0), int32(0), int32(0) }),
			want: PoolWait{PoolKey: PoolKey{Database: "wallet", User: "wallet"}},
		},
		{
			name: "a number of a wider type",
			row:  row(func(r map[string]any) { r["maxwait_us"] = int64(7) }),
			want: PoolWait{PoolKey: PoolKey{Database: "wallet", User: "wallet"}, Waiting: 2, MaxWait: time.Second + 7*time.Microsecond},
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

// The harness reads the pools from the console of a real PgBouncer, the one
// in front of the database of the tests. A pool shows once a client has
// connected through it; the console is no pool of server connections and is
// left out.
func TestReadPools_console(t *testing.T) {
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
	want, err := ExpectedPool(dsn, "WALLET_LOAD_POSTGRES_DSN")
	if err != nil {
		t.Fatal(err)
	}
	console := theStand.PgBouncerStats(t)

	t.Run("the pool of the client", func(t *testing.T) { clientsPool(ctx, t, console, want) })
	t.Run("a pool nobody goes through", func(t *testing.T) { absentPool(ctx, t, console, want) })
	t.Run("a password the console does not accept", func(t *testing.T) { wrongPassword(ctx, t, console) })
	t.Run("a connection string that is not one", func(t *testing.T) { noConnectionString(ctx, t) })
	t.Run("nothing listens at the address", func(t *testing.T) { nothingListening(ctx, t) })
}

// clientsPool: the sample holds the pool of the client, with its
// transaction counted and nobody waiting, and not the console.
func clientsPool(ctx context.Context, t *testing.T, console string, want PoolKey) {
	t.Helper()
	taken, err := TakePgBouncerSample(ctx, console, []PoolKey{want}, time.Now())
	if err != nil {
		t.Fatalf("takePgBouncerSample: %v", err)
	}
	for _, pool := range taken.Pools {
		if pool.Database == consoleDatabase {
			t.Errorf("the sample has the pool of the console: %+v", taken.Pools)
		}
		if pool.PoolKey == want && (pool.Waiting != 0 || pool.MaxWait != 0) {
			t.Errorf("pool %s = %+v, want no client waiting: its only client is idle", want, pool)
		}
		// The query of the client is a transaction of its alias.
		if pool.PoolKey == want && pool.Transactions < 1 {
			t.Errorf("pool %s = %+v, want the transaction of its client counted", want, pool)
		}
	}
}

// absentPool: a pool nobody connected through is not in SHOW POOLS, and the
// sample fails instead of passing its budget unseen.
func absentPool(ctx context.Context, t *testing.T, console string, want PoolKey) {
	t.Helper()
	absent := PoolKey{Database: "wallet", User: "wallet"}
	_, err := TakePgBouncerSample(ctx, console, []PoolKey{want, absent}, time.Now())
	if err == nil || !strings.Contains(err.Error(), "SHOW POOLS has no pool wallet/wallet") {
		t.Errorf("takePgBouncerSample = %v, want an error naming the pool that is not there", err)
	}
}

func wrongPassword(ctx context.Context, t *testing.T, console string) {
	t.Helper()
	wrong, err := url.Parse(console)
	if err != nil {
		t.Fatal(err)
	}
	wrong.User = url.UserPassword(wrong.User.Username(), soaktest.PasswordOfTheTest)
	_, err = readPools(ctx, wrong.String())
	if err == nil || !strings.Contains(err.Error(), "connect to the console of PgBouncer") {
		t.Fatalf("readPools = %v, want an error of the connection", err)
	}
	if strings.Contains(err.Error(), soaktest.PasswordOfTheTest) {
		t.Errorf("the error shows the password: %q", err)
	}
}

func noConnectionString(ctx context.Context, t *testing.T) {
	t.Helper()
	_, err := readPools(ctx, "user=pgbouncer_stats password = "+soaktest.PasswordOfTheTest+" host")
	if err == nil || !strings.Contains(err.Error(), "PGBOUNCER_STATS_DSN is not a connection string") {
		t.Fatalf("readPools = %v, want an error naming the variable", err)
	}
	if strings.Contains(err.Error(), soaktest.PasswordOfTheTest) {
		t.Errorf("the error shows the password: %q", err)
	}
}

func nothingListening(ctx context.Context, t *testing.T) {
	t.Helper()
	started := time.Now()
	if _, err := readPools(ctx, "postgres://pgbouncer_stats:x@"+soaktest.FreeAddr(t)+"/pgbouncer?sslmode=disable"); err == nil {
		t.Fatal("readPools succeeded with nothing listening, want an error")
	}
	if elapsed := time.Since(started); elapsed > harness.HangAfter {
		t.Errorf("readPools returned after %s, want it within %s", elapsed, harness.HangAfter)
	}
}
