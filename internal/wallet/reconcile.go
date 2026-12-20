package wallet

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogLoop names the ledger's checks to the watchdog.
const watchdogLoop = "ledger-reconcile"

// database is what a check runs on.
type database interface {
	ledgerdb.DBTX
	BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error)
}

// reconciler checks the ledger's invariants in the background, again and
// again, and publishes what it finds as two metrics.
//
// The replicas of the service check the ledger in turn, once an interval in
// all (wallet.reconciliation): a check reads the whole ledger, and each
// replica checking it on its own multiplied the load of the database by
// their number. A replica whose check is not due publishes what the last
// check found and when, so every replica shows the same two metrics.
//
// The turn is sticky, a limitation kept: the replica that checked last
// ticks an interval after its claim and finds the check due first, so it
// keeps checking while it lives. If its checks fail for a reason of its
// own, no other replica takes over; the time of the last check stops
// growing on every replica, and LedgerReconcileStale fires.
//
// ledger_invariant_violations alone cannot tell "no violations" from "the
// check does not run": both read zero. So a check that failed, or ran out of
// its time, changes neither metric and writes an error line, and
// ledger_reconcile_last_success_timestamp_seconds stops growing: that is how
// a broken check shows.
type reconciler struct {
	// pool is what a check reads the ledger through, the service's pool. A
	// test puts a database that fails or hangs in its place.
	pool     database
	interval time.Duration
	// timeout is the time one check has.
	timeout time.Duration
	logger  *slog.Logger
	// watchdog reports a check that is still running after its timeout: one
	// that the cancelled query did not stop.
	watchdog *obs.Watchdog

	violations  prometheus.Gauge
	lastSuccess prometheus.Gauge
}

func newReconciler(pool *pgxpool.Pool, interval, timeout time.Duration, logger *slog.Logger, watchdog *obs.Watchdog) *reconciler {
	return &reconciler{
		pool:     pool,
		interval: interval,
		timeout:  timeout,
		logger:   logger,
		watchdog: watchdog,
		violations: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_invariant_violations",
			Help: "Violations of the ledger invariants found by the last check that ran to its end. Anything above zero means money is wrong.",
		}),
		// Zero until the first check has run to its end.
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_reconcile_last_success_timestamp_seconds",
			Help: "Unix time of the last check of the ledger invariants that ran to its end.",
		}),
	}
}

func (r *reconciler) metrics() []prometheus.Collector {
	return []prometheus.Collector{r.violations, r.lastSuccess}
}

// run checks the ledger at once and then every interval, until ctx is
// cancelled. A check that takes longer than the interval delays the next
// one: two checks of one replica never run at the same time. Those of two
// replicas can, when one outlives nine tenths of the interval, and then
// only the newer claim records what it found.
func (r *reconciler) run(ctx context.Context) {
	r.watchdog.Every(ctx, r.loop(), r.reconcile, r.failed)
}

// check makes one pass over the ledger. Nothing it runs into stops the
// service: the next pass may well succeed.
func (r *reconciler) check(ctx context.Context) {
	r.watchdog.Pass(ctx, r.loop(), r.reconcile, r.failed)
}

func (r *reconciler) loop() obs.Loop {
	return obs.Loop{Name: watchdogLoop, Interval: r.interval, Timeout: r.timeout, AtOnce: true}
}

// failed says why a check did not run to its end; the metrics keep what the
// last one found.
func (r *reconciler) failed(err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		r.logger.Error("ledger check ran out of time", "timeout", r.timeout.String(), "error", err.Error())
		return
	}
	r.logger.Error("ledger check failed", "error", err.Error())
}

// dueAfter is how long after the start of the last check, by any replica,
// the next one is due: an interval less a tenth. A replica ticks an interval
// after its claim, and its next claim may reach the database a moment
// sooner after it than the last one did; without the tenth, that replica
// would skip a check.
func (r *reconciler) dueAfter() time.Duration {
	return r.interval - r.interval/10
}

// reconcile checks the invariants once when the check is due, and publishes
// what the last check found.
func (r *reconciler) reconcile(ctx context.Context) error {
	claim, claimed, err := store.ClaimReconciliation(ctx, r.pool, r.dueAfter())
	if err != nil {
		return err
	}
	if !claimed {
		return r.publishLast(ctx)
	}

	found, err := r.readLedger(ctx)
	if err != nil {
		return err
	}
	if found.Total() > 0 {
		r.logger.Error("ledger invariants are broken",
			"operations", found.Operations,
			"balances", found.Balances,
			"currencies", found.Currencies,
		)
	}
	last, recorded, err := store.RecordReconciliation(ctx, r.pool, claim, store.Reconciliation{
		Operations: found.Operations, Balances: found.Balances, Currencies: found.Currencies,
	})
	if err != nil {
		return err
	}
	// A check that outlived its turn, its timeout above nine tenths of the
	// interval, leaves the newer claim's check to count.
	if !recorded {
		return r.publishLast(ctx)
	}
	r.publish(last)
	return nil
}

// readLedger checks the invariants in a read-only transaction whose queries
// take no parallel workers. With two, a check took a leader and two workers,
// every CPU of the stand's PostgreSQL, for its seconds, and the bets waited
// for their connections behind it; on one CPU it takes a little longer.
func (r *reconciler) readLedger(ctx context.Context) (ledger.Violations, error) {
	var found ledger.Violations
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL max_parallel_workers_per_gather = 0"); err != nil {
			return err
		}
		var err error
		found, err = ledger.Reconcile(ctx, tx)
		return err
	})
	return found, err
}

// publishLast publishes what the last check found, by whichever replica;
// nothing before the first has run to its end.
func (r *reconciler) publishLast(ctx context.Context) error {
	last, found, err := store.LastReconciliation(ctx, r.pool)
	if err != nil || !found {
		return err
	}
	r.publish(last)
	return nil
}

func (r *reconciler) publish(last store.Reconciliation) {
	r.violations.Set(float64(last.Operations + last.Balances + last.Currencies))
	r.lastSuccess.Set(float64(last.CheckedAt.UnixNano()) / float64(time.Second))
}
