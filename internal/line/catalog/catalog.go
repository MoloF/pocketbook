// Package catalog keeps line-service's catalog in Redis: every match the
// line offers something on, its index and the names of the bet history,
// written from the line's changes in one MULTI. BFF only reads it. It is
// an adapter: it turns the line's offers into the catalog's keys and values
// and never decides what the line offers.
package catalog

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogCatalog is the name the syncs are watched under.
const watchdogCatalog = "catalog-sync"

// Config is the catalog's Redis and its syncs.
type Config struct {
	// Addr is the shared Redis of the stand; User is the service's ACL
	// user, which may touch the catalog's keys with the commands the
	// catalog needs and nothing else.
	Addr, User, Password string
	// PoolSize is the most connections the catalog opens: the service's
	// share of the shared Redis's maxclients.
	PoolSize int
	// Timeout bounds one connection, read or write.
	Timeout time.Duration
	// Interval is how often the line's changes are written.
	Interval time.Duration
	// NamesTTL is how long a name of the bet history lives once written.
	NamesTTL time.Duration
}

// Catalog keeps the catalog in Redis up to the line: every interval it
// writes what changed in the line since the last sync, and the names not
// written yet.
type Catalog struct {
	line     *line.Line
	redis    *redis.Client
	interval time.Duration
	namesTTL time.Duration
	// timeout is the time one sync has: two round trips to Redis.
	timeout  time.Duration
	logger   *slog.Logger
	watchdog *obs.Watchdog
	// whole makes the next sync write the whole catalog. It is set until a
	// whole sync has succeeded: Redis away holds back the catalog, not the
	// line.
	whole bool

	synced prometheus.Gauge
}

// New returns the catalog of the line. Nothing connects yet.
func New(cfg Config, l *line.Line, logger *slog.Logger, watchdog *obs.Watchdog) *Catalog {
	return &Catalog{
		line:     l,
		redis:    newClient(cfg),
		interval: cfg.Interval,
		namesTTL: cfg.NamesTTL,
		timeout:  2 * cfg.Timeout,
		logger:   logger,
		watchdog: watchdog,
		whole:    true,
		synced: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "catalog_synced_timestamp_seconds",
			Help: "When the catalog of matches in Redis was last found or made up to date with the line, as a Unix time.",
		}),
	}
}

// newClient returns the client of the shared Redis as the service's user.
func newClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Username: cfg.User,
		Password: cfg.Password,
		// The pool is the service's share of the shared Redis's
		// connections, a hard limit: no connection is opened beyond it.
		PoolSize:       cfg.PoolSize,
		MaxActiveConns: cfg.PoolSize,
		// go-redis keeps a second pool for pipelines, ten connections by
		// default, outside MaxActiveConns, and a sync is a pipeline.
		// Without that pool pipelines run on the pool above.
		PipelinePoolSize: -1,
		PoolTimeout:      cfg.Timeout,
		DialTimeout:      cfg.Timeout,
		ReadTimeout:      cfg.Timeout,
		WriteTimeout:     cfg.Timeout,
		// A sync's deadline ends its commands too.
		ContextTimeoutEnabled: true,
		// A sync that failed is done again by the next one.
		MaxRetries: -1,
		// Commands the service's ACL user has no right to, and no use for:
		// CLIENT SETINFO and CLIENT MAINT_NOTIFICATIONS.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

// Close closes the connections to Redis.
func (c *Catalog) Close() error {
	return c.redis.Close()
}

// Collectors returns the catalog's metrics.
func (c *Catalog) Collectors() []prometheus.Collector {
	return []prometheus.Collector{c.synced}
}

// First writes the whole catalog once, right after the line is read back,
// and removes the entries of matches the line does not have: the catalog
// may hold what an earlier run left.
func (c *Catalog) First(ctx context.Context) {
	c.watchdog.Pass(ctx, c.loop(), c.syncNext, c.failed)
}

// Run syncs the catalog every interval until ctx is cancelled.
func (c *Catalog) Run(ctx context.Context) {
	c.watchdog.Every(ctx, c.loop(), c.syncNext, c.failed)
}

func (c *Catalog) loop() obs.Loop {
	return obs.Loop{Name: watchdogCatalog, Interval: c.interval, Timeout: c.timeout}
}

// syncNext is one sync, a whole one while whole is set.
func (c *Catalog) syncNext(ctx context.Context) error {
	if err := c.sync(ctx, c.whole); err != nil {
		return err
	}
	c.whole = false
	c.synced.SetToCurrentTime()
	return nil
}

func (c *Catalog) failed(err error) {
	c.logger.Warn("the catalog of matches is not synced with Redis, it is tried again", "whole", c.whole, "error", err.Error())
}

// sync writes the line's changes: the entries out of date, the index and
// the names not written yet. A sync that failed puts the changes back for
// the next one.
func (c *Catalog) sync(ctx context.Context, whole bool) error {
	changes := c.line.TakeChanges(whole)
	entries := make(map[ids.MatchID]*linev1.CatalogEvent, len(changes.Offers))
	for id, offer := range changes.Offers {
		entries[id] = entryOf(id, offer)
	}
	if err := c.write(ctx, entries, indexOf(changes.Offered), namesOf(changes), whole); err != nil {
		c.line.PutBack(changes)
		return err
	}
	return nil
}
