package wallet

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogKeys names the cleanup's passes to the watchdog.
	watchdogKeys = "idempotency-cleanup"
	// keyCleanupInterval is the pause between two passes, keyCleanupTimeout
	// the time one pass has, and keyCleanupBatch the most keys one of its
	// statements deletes.
	keyCleanupInterval = time.Minute
	keyCleanupTimeout  = 30 * time.Second
	keyCleanupBatch    = 1000
)

// keyCleanup deletes the idempotency keys past their time, in the
// background, on the background's pool.
type keyCleanup struct {
	pool     *pgxpool.Pool
	every    time.Duration
	logger   *slog.Logger
	watchdog *obs.Watchdog
}

func newKeyCleanup(pool *pgxpool.Pool, every time.Duration, logger *slog.Logger, watchdog *obs.Watchdog) *keyCleanup {
	return &keyCleanup{pool: pool, every: every, logger: logger, watchdog: watchdog}
}

// run makes a pass at once and then every interval, until ctx is
// cancelled. A failed pass is not repeated before the next one: the keys
// wait.
func (c *keyCleanup) run(ctx context.Context) {
	var deleted int64
	c.watchdog.Every(ctx, obs.Loop{Name: watchdogKeys, Interval: c.every, Timeout: keyCleanupTimeout, AtOnce: true},
		func(ctx context.Context) (err error) {
			deleted, err = idem.Cleanup(ctx, c.pool, keyCleanupBatch)
			return err
		},
		func(err error) {
			c.logger.Warn("the cleanup of the idempotency keys failed, the next pass tries again", "deleted", deleted, "error", err.Error())
		})
}
