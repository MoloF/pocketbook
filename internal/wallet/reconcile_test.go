package wallet

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// passwordOfTheTest stands in a connection string where a real password
// would: no log line and no error may show it.
const passwordOfTheTest = "pa55word-of-the-test"

// An account with five on it and no entry: the ledger broken in one place,
// past its code. The role of the service owns the tables, so the database
// lets it through.
const breakTheLedger = `
	INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, balance)
	VALUES (uuidv7(), uuidv7(), 'cash', 'EUR', 5)`

const mendTheLedger = `UPDATE wallet.accounts SET balance = 0`

// The two metrics of the checks, step by step, each step on what the one
// before it left. A check that did not run to its end changes neither of
// them: zero violations must mean that the ledger was read and is sound.
func TestCheck_publishesFindings(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	pool := testPool(ctx, t, dsn)
	// A pool whose database does not listen: it connects only when asked
	// for a connection.
	nowhere := testPool(ctx, t, "postgres://wallet:"+passwordOfTheTest+"@"+closedAddr(t)+"/pocketbook?sslmode=disable")
	// Another session, to hold the lock that keeps a check waiting.
	locker, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = locker.Close(ctx) }()

	var log bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&log, nil))
	// An interval of 0: every check is due, as the checks of one replica
	// an interval apart are.
	checks := newReconciler(pool, 0, 30*time.Second, logger, newTestWatchdog(t, logger))
	if got := gaugeValue(t, checks.lastSuccess); got != 0 {
		t.Fatalf("last success before the first check = %v, want 0: no check has run", got)
	}

	steps := []struct {
		name string
		// prepare sets the scene of the step.
		prepare func(t *testing.T)
		// wantViolations is the metric after the check of the step.
		wantViolations float64
		// wantSuccess: the check runs to its end and moves the time of the
		// last success; otherwise the time must stay where it was.
		wantSuccess bool
		// wantLine is the message of the error line the check writes; empty
		// when it must write none.
		wantLine string
	}{
		{
			name:        "a sound ledger",
			prepare:     func(*testing.T) {},
			wantSuccess: true,
		},
		{
			name:           "a balance written past the ledger",
			prepare:        func(t *testing.T) { execute(ctx, t, pool, breakTheLedger) },
			wantViolations: 1,
			wantSuccess:    true,
			wantLine:       "ledger invariants are broken",
		},
		{
			// The violation is still in the tables; the metric keeps
			// saying so, and the time says since when nobody looked.
			name:           "the database cannot be reached",
			prepare:        func(*testing.T) { checks.pool = nowhere },
			wantViolations: 1,
			wantLine:       "ledger check failed",
		},
		{
			name: "the check runs out of its time",
			prepare: func(t *testing.T) {
				checks.pool, checks.timeout = pool, 200*time.Millisecond
				if _, err := locker.Exec(ctx, `BEGIN; LOCK TABLE wallet.ledger_entries IN ACCESS EXCLUSIVE MODE`); err != nil {
					t.Fatalf("lock the entries: %v", err)
				}
			},
			wantViolations: 1,
			wantLine:       "ledger check ran out of time",
		},
		{
			name: "the ledger is put right",
			prepare: func(t *testing.T) {
				checks.timeout = 30 * time.Second
				if _, err := locker.Exec(ctx, `ROLLBACK`); err != nil {
					t.Fatalf("release the lock: %v", err)
				}
				execute(ctx, t, pool, mendTheLedger)
			},
			wantSuccess: true,
		},
	}

	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			step.prepare(t)
			before := gaugeValue(t, checks.lastSuccess)
			log.Reset()

			checks.check(ctx)

			if got := gaugeValue(t, checks.violations); got != step.wantViolations {
				t.Errorf("ledger_invariant_violations = %v, want %v", got, step.wantViolations)
			}
			after := gaugeValue(t, checks.lastSuccess)
			if step.wantSuccess && after <= before {
				t.Errorf("ledger_reconcile_last_success_timestamp_seconds stayed at %v, want it to move: the check ran to its end", after)
			}
			if !step.wantSuccess && after != before {
				t.Errorf("ledger_reconcile_last_success_timestamp_seconds moved from %v to %v, want it to stay: the check did not run to its end", before, after)
			}

			lines := logLines(t, log.String())
			switch {
			case step.wantLine == "" && len(lines) != 0:
				t.Errorf("the check wrote %v, want no line", lines)
			case step.wantLine != "" && (len(lines) != 1 || lines[0]["msg"] != step.wantLine || lines[0]["level"] != "ERROR"):
				t.Errorf("the check wrote %v, want the one ERROR line %q", lines, step.wantLine)
			}
			if strings.Contains(log.String(), passwordOfTheTest) {
				t.Errorf("the log shows the password of the connection string:\n%s", log.String())
			}
		})
	}
}

// The checks as the service runs them: the first one at the start, the next
// ones at the interval, their metrics and those of the pool on /metrics.
func TestReconciler_inService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	pool := testPool(ctx, t, dsn)

	// Sizes that are not the defaults: each pool gets the one it is given.
	const poolSize, workerPoolSize = 7, 3
	service := startService(t, Config{
		TracesEndpoint:             "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:            10 * time.Second,
		PostgresDSN:                dsn,
		PostgresPoolMaxConns:       poolSize,
		WorkerPostgresPoolMaxConns: workerPoolSize,
		ReconcileInterval:          20 * time.Millisecond,
	})

	const lastSuccess = "ledger_reconcile_last_success_timestamp_seconds"
	started := float64(time.Now().Add(-time.Minute).Unix())
	first := service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > started })
	if got, found := service.gauge(t, "ledger_invariant_violations"); !found || got != 0 {
		t.Errorf("ledger_invariant_violations = %v (served: %v), want 0 for the ledger of a new database", got, found)
	}
	service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > first })

	execute(ctx, t, pool, breakTheLedger)
	service.waitForGauge(t, "ledger_invariant_violations", func(value float64) bool { return value == 1 })
	execute(ctx, t, pool, mendTheLedger)
	service.waitForGauge(t, "ledger_invariant_violations", func(value float64) bool { return value == 0 })

	// The checks are watched from the first one on: the series of their loop
	// is served, and nothing has hung.
	if stalls, found := service.watchdogStalls(t, watchdogLoop); !found || stalls != 0 {
		t.Errorf("watchdog_stalls_total{loop=%q} = %v (served: %v), want 0", watchdogLoop, stalls, found)
	}

	for _, pool := range []struct {
		name string
		size float64
	}{{requestsPool, poolSize}, {workerPool, workerPoolSize}} {
		if size, found := service.labeledGauge(t, "db_pool_max_connections", "pool", pool.name); !found || size != pool.size {
			t.Errorf("db_pool_max_connections{pool=%q} = %v (served: %v), want the size of the pool, %v", pool.name, size, found, pool.size)
		}
		if _, found := service.labeledGauge(t, "db_pool_acquired_connections", "pool", pool.name); !found {
			t.Errorf("db_pool_acquired_connections{pool=%q} is not served", pool.name)
		}
	}
	if status, _ := service.do(t, http.MethodGet, "/healthz"); status != http.StatusOK {
		t.Errorf("GET /healthz = %d, want 200", status)
	}

	if _, err := service.stop(t); err != nil {
		t.Errorf("service stopped with %v, want nil", err)
	}
}

// newTestWatchdog returns a watchdog that reports to logger and keeps its
// dumps in a directory of the test.
func newTestWatchdog(t *testing.T, logger *slog.Logger) *obs.Watchdog {
	t.Helper()
	cfg := obs.DefaultWatchdogConfig()
	cfg.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(logger, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return watchdog
}

// testPool returns a pool that is closed when the test ends.
func testPool(ctx context.Context, t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("create the pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func execute(ctx context.Context, t *testing.T, pool *pgxpool.Pool, statement string) {
	t.Helper()
	if _, err := pool.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func gaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	var metric dto.Metric
	if err := gauge.Write(&metric); err != nil {
		t.Fatalf("read the gauge: %v", err)
	}
	return metric.GetGauge().GetValue()
}

// logLines decodes the JSON lines a logger wrote.
func logLines(t *testing.T, log string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for text := range strings.Lines(log) {
		var line map[string]any
		if err := json.Unmarshal([]byte(text), &line); err != nil {
			t.Fatalf("log line %q is not a JSON object: %v", text, err)
		}
		lines = append(lines, line)
	}
	return lines
}
