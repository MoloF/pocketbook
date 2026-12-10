package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogLoop is the name the checks of the ledger are watched under.
const watchdogLoop = "ledger-reconcile"

// reconciler checks the invariants of the ledger in the background, again
// and again, and publishes what it finds as two metrics.
//
// ledger_invariant_violations alone cannot tell "no violations" from "the
// check does not run": both read zero. So a check that failed, or ran out of
// its time, changes neither metric and writes an error line, and
// ledger_reconcile_last_success_timestamp_seconds stops growing: that is how
// a broken check shows.
type reconciler struct {
	// pool is what a check reads the ledger through: the pool of the
	// service. A test puts a database that fails or hangs in its place.
	pool     ledgerdb.DBTX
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
// one: two never run at the same time.
func (r *reconciler) run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		r.check(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// check makes one pass over the ledger. Nothing it runs into stops the
// service: the next pass may well succeed.
func (r *reconciler) check(ctx context.Context) {
	passCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	end := r.watchdog.Begin(watchdogLoop, r.timeout)
	defer end()

	found, err := ledger.Reconcile(passCtx, r.pool)
	switch {
	case err == nil:
	case ctx.Err() != nil:
		// The service is stopping and took the pass with it.
		return
	case errors.Is(err, context.DeadlineExceeded):
		r.logger.Error("ledger check ran out of time", "timeout", r.timeout.String(), "error", err.Error())
		return
	default:
		r.logger.Error("ledger check failed", "error", err.Error())
		return
	}

	r.violations.Set(float64(found.Total()))
	r.lastSuccess.SetToCurrentTime()
	if found.Total() > 0 {
		r.logger.Error("ledger invariants are broken",
			"operations", found.Operations,
			"balances", found.Balances,
			"currencies", found.Currencies,
		)
	}
}
