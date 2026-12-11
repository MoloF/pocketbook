package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogKeys is the name the passes of the cleanup of the keys are
	// watched under.
	watchdogKeys = "idempotency-cleanup"
	// keyCleanupInterval is the pause between two passes, keyCleanupTimeout
	// the time one pass has and keyCleanupBatch how many keys one statement
	// of it deletes at most.
	keyCleanupInterval = time.Minute
	keyCleanupTimeout  = 30 * time.Second
	keyCleanupBatch    = 1000
)

// keyCleanup deletes the idempotency keys of PlaceBet past their time, in
// the background, on the pool of the background.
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
// cancelled. A pass that failed is not repeated before the next one: the
// keys wait.
func (c *keyCleanup) run(ctx context.Context) {
	ticker := time.NewTicker(c.every)
	defer ticker.Stop()
	for {
		c.pass(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (c *keyCleanup) pass(ctx context.Context) {
	passCtx, cancel := context.WithTimeout(ctx, keyCleanupTimeout)
	defer cancel()
	end := c.watchdog.Begin(watchdogKeys, keyCleanupTimeout)
	defer end()

	deleted, err := idem.Cleanup(passCtx, c.pool, keyCleanupBatch)
	if err != nil && ctx.Err() == nil {
		c.logger.Warn("the cleanup of the idempotency keys failed, the next pass tries again", "deleted", deleted, "error", err.Error())
	}
}
