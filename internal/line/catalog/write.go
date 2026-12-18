package catalog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// The catalog's keys: an entry per match and the index of the matches, and
// the names of the matches and selections, which stay after the line has
// forgotten them, for the bet history. The service's ACL user may touch
// these keys and no other (deploy/compose/redis/users.acl).
const (
	eventPrefix     = "catalog:event:"
	indexKey        = "catalog:events"
	eventNamePrefix = "catalog:event-name:"
	selectionPrefix = "catalog:selection:"
)

// names are the names a sync writes: of the matches, and of the selections.
type names struct {
	events     map[ids.MatchID]*linev1.CatalogEventName
	selections map[ids.SelectionID]*linev1.CatalogSelectionName
}

// write writes the entries, a nil one deleted, the index and the names in
// one transaction: a reader never sees an index that names a match without
// its entry. A whole write also deletes the entries an earlier run left
// that the index no longer names.
func (c *Catalog) write(ctx context.Context, entries map[ids.MatchID]*linev1.CatalogEvent, index *linev1.CatalogIndex, toName names, whole bool) error {
	if len(entries) == 0 && !whole && len(toName.events) == 0 && len(toName.selections) == 0 {
		return nil
	}
	var stale []string
	if whole {
		var err error
		if stale, err = c.leftOver(ctx, index); err != nil {
			return err
		}
	}
	indexValue, err := proto.Marshal(index)
	if err != nil {
		return err
	}
	_, err = c.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		if err := setEntries(ctx, pipe, entries); err != nil {
			return err
		}
		if len(stale) > 0 {
			pipe.Del(ctx, stale...)
		}
		pipe.Set(ctx, indexKey, indexValue, 0)
		// Every name has its time to live: the names are not the line, and
		// nothing else ever deletes them.
		if err := setAll(ctx, pipe, eventNamePrefix, toName.events, c.namesTTL); err != nil {
			return err
		}
		return setAll(ctx, pipe, selectionPrefix, toName.selections, c.namesTTL)
	})
	if err != nil {
		return fmt.Errorf("write the catalog to Redis: %w", err)
	}
	return nil
}

// setEntries queues the entries' SET, or DEL for a nil one.
func setEntries(ctx context.Context, pipe redis.Pipeliner, entries map[ids.MatchID]*linev1.CatalogEvent) error {
	for id, entry := range entries {
		key := eventPrefix + id.String()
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
	return nil
}

// setAll queues a SET of every message under its prefixed id, with the time
// to live ttl.
func setAll[K interface {
	comparable
	fmt.Stringer
}, M proto.Message](ctx context.Context, pipe redis.Pipeliner, prefix string, messages map[K]M, ttl time.Duration) error {
	for id, message := range messages {
		value, err := proto.Marshal(message)
		if err != nil {
			return err
		}
		pipe.Set(ctx, prefix+id.String(), value, ttl)
	}
	return nil
}

// leftOver returns the keys of the entries an earlier run left in the
// catalog that index does not name.
func (c *Catalog) leftOver(ctx context.Context, index *linev1.CatalogIndex) ([]string, error) {
	previous, err := c.index(ctx)
	if err != nil {
		return nil, err
	}
	var stale []string
	for _, id := range previous.GetEventIds() {
		if !slices.Contains(index.GetEventIds(), id) {
			stale = append(stale, eventPrefix+id)
		}
	}
	return stale, nil
}

// index reads the catalog's index as Redis has it; empty when there is
// none.
func (c *Catalog) index(ctx context.Context) (*linev1.CatalogIndex, error) {
	value, err := c.redis.Get(ctx, indexKey).Bytes()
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
