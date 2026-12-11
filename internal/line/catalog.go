package line

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// The keys of the catalog in Redis: one per match, and the index of the
// matches. The ACL user of line-service may touch these keys and no other
// (deploy/compose/redis/users.acl).
const (
	catalogEventPrefix = "catalog:event:"
	catalogIndexKey    = "catalog:events"
)

// watchdogCatalog is the name the syncs of the catalog are watched under.
const watchdogCatalog = "catalog-sync"

// catalogEntries returns the entries of the catalog that are not up to date
// and forgets that they are not: an entry of every such match, or nil for a
// match the catalog is not to list, and the index of the matches it lists.
// With all, every match of the line is out of date.
func (l *Line) catalogEntries(all bool) (map[uuid.UUID]*linev1.CatalogEvent, *linev1.CatalogIndex) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if all {
		for id := range l.events {
			l.changed[id] = true
		}
	}
	entries := make(map[uuid.UUID]*linev1.CatalogEvent, len(l.changed))
	for id := range l.changed {
		entries[id] = l.entryOf(id)
	}
	clear(l.changed)
	index := &linev1.CatalogIndex{}
	for _, id := range sortedIDs(l.events) {
		if l.entryOf(id) != nil {
			index.EventIds = append(index.EventIds, id.String())
		}
	}
	return entries, index
}

// catalogNotSynced marks the matches out of date again: the sync that took
// them failed.
func (l *Line) catalogNotSynced(ids []uuid.UUID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		l.changed[id] = true
	}
}

// entryOf is the entry of the match in the catalog, nil when the catalog
// does not list it. The caller holds mu.
//
// The catalog lists the markets that have selections in the line, and the
// matches that have such a market: a market the line knows only from its
// result, kept to keep late odds out, has nothing to offer, and neither has
// a match whose selections have all left the line.
//
// The status of a market is that of its selections: a market with a result
// is CLOSED; otherwise it is OPEN while one of its selections is, and
// SUSPENDED when none is.
func (l *Line) entryOf(id uuid.UUID) *linev1.CatalogEvent {
	ev := l.events[id]
	if ev == nil {
		return nil
	}
	entry := &linev1.CatalogEvent{EventId: id.String()}
	for _, marketID := range sortedIDs(ev.markets) {
		m := ev.markets[marketID]
		if len(m.selections) == 0 {
			continue
		}
		market := &linev1.CatalogEvent_Market{MarketId: marketID.String(), Status: suspended}
		if !m.closedAt.IsZero() {
			market.Status = closed
		}
		for _, selectionID := range sortedIDs(m.selections) {
			market.SelectionIds = append(market.SelectionIds, selectionID.String())
			if market.Status != closed && l.selections[selectionID].state.status == open {
				market.Status = open
			}
		}
		entry.Markets = append(entry.Markets, market)
	}
	if len(entry.Markets) == 0 {
		return nil
	}
	return entry
}

// catalog keeps the catalog of matches in Redis up to the line: every
// interval it writes what changed in the line since the last sync.
type catalog struct {
	line     *Line
	redis    *redis.Client
	interval time.Duration
	// timeout is the time one sync has: two round trips to Redis.
	timeout  time.Duration
	logger   *slog.Logger
	watchdog *obs.Watchdog

	synced prometheus.Gauge
}

func newCatalog(line *Line, client *redis.Client, interval, redisTimeout time.Duration, logger *slog.Logger, watchdog *obs.Watchdog) *catalog {
	return &catalog{
		line:     line,
		redis:    client,
		interval: interval,
		timeout:  2 * redisTimeout,
		logger:   logger,
		watchdog: watchdog,
		synced: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "catalog_synced_timestamp_seconds",
			Help: "When the catalog of matches in Redis was last found or made up to date with the line, as a Unix time.",
		}),
	}
}

func (c *catalog) collectors() []prometheus.Collector {
	return []prometheus.Collector{c.synced}
}

// first writes the whole catalog once, right after the line is read back,
// and removes the entries of matches the line does not have: the catalog may
// hold what an earlier run left. It reports whether the whole catalog is
// still to be written: Redis away holds back the catalog, not the line.
func (c *catalog) first(ctx context.Context) (whole bool) {
	return !c.pass(ctx, true)
}

// run syncs the catalog every interval until ctx is cancelled. Until a
// whole sync has succeeded, every sync is a whole one.
func (c *catalog) run(ctx context.Context, whole bool) {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		if c.pass(ctx, whole) {
			whole = false
		}
	}
}

// pass is one sync under the watchdog. It reports whether the catalog is up
// to date now.
func (c *catalog) pass(ctx context.Context, whole bool) bool {
	end := c.watchdog.Begin(watchdogCatalog, c.timeout)
	defer end()
	syncCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := c.sync(syncCtx, whole); err != nil {
		if ctx.Err() == nil {
			c.logger.Warn("the catalog of matches is not synced with Redis, it is tried again", "whole", whole, "error", err.Error())
		}
		return false
	}
	c.synced.SetToCurrentTime()
	return true
}

// sync writes the entries that are out of date, and the index, in one
// transaction: a reader never sees an index that names a match without its
// entry. A sync that failed leaves its entries out of date for the next one.
func (c *catalog) sync(ctx context.Context, whole bool) error {
	entries, index := c.line.catalogEntries(whole)
	ids := make([]uuid.UUID, 0, len(entries))
	for id := range entries {
		ids = append(ids, id)
	}
	if err := c.write(ctx, entries, index, whole); err != nil {
		c.line.catalogNotSynced(ids)
		return err
	}
	return nil
}

func (c *catalog) write(ctx context.Context, entries map[uuid.UUID]*linev1.CatalogEvent, index *linev1.CatalogIndex, whole bool) error {
	if len(entries) == 0 && !whole {
		return nil
	}
	var stale []string
	if whole {
		// The matches an earlier run left in the catalog and the line does
		// not have.
		previous, err := c.index(ctx)
		if err != nil {
			return err
		}
		for _, id := range previous.GetEventIds() {
			if !slices.Contains(index.GetEventIds(), id) {
				stale = append(stale, catalogEventPrefix+id)
			}
		}
	}
	indexValue, err := proto.Marshal(index)
	if err != nil {
		return err
	}
	_, err = c.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for id, entry := range entries {
			key := catalogEventPrefix + id.String()
			if entry == nil {
				pipe.Del(ctx, key)
				continue
			}
			value, err := proto.Marshal(entry)
			if err != nil {
				return err
			}
			pipe.Set(ctx, key, value, 0)
		}
		if len(stale) > 0 {
			pipe.Del(ctx, stale...)
		}
		pipe.Set(ctx, catalogIndexKey, indexValue, 0)
		return nil
	})
	if err != nil {
		return fmt.Errorf("write the catalog to Redis: %w", err)
	}
	return nil
}

// index reads the index of the catalog as Redis has it; empty when there is
// none.
func (c *catalog) index(ctx context.Context) (*linev1.CatalogIndex, error) {
	value, err := c.redis.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return &linev1.CatalogIndex{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the index of the catalog: %w", err)
	}
	index := &linev1.CatalogIndex{}
	if err := proto.Unmarshal(value, index); err != nil {
		// What is there is no index the service wrote: it is written anew.
		return &linev1.CatalogIndex{}, nil
	}
	return index, nil
}
