package bff

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The keys line-service keeps the catalog under (MEC-CONTRACTS), and the
// names of the matches and of the selections it keeps for the history of
// bets (DEC-100165, DEC-100174).
const (
	catalogIndexKey        = "catalog:events"
	catalogEventPrefix     = "catalog:event:"
	catalogEventNamePrefix = "catalog:event-name:"
	catalogSelectionPrefix = "catalog:selection:"
	// maxCatalogEvents bounds what one answer reads: the line of the stand
	// has fifty events, and a catalog a thousand times larger is not one
	// BFF serves in one answer.
	maxCatalogEvents = 1000
	// maxSelectionNames is how many selections one request may name: a
	// page of the history of bets, and one MGET of each kind.
	maxSelectionNames = 100
)

// errCatalogTooLarge is an index that names more events than one answer
// reads.
var errCatalogTooLarge = errors.New("the catalog names more events than one answer reads")

// catalogReader reads the catalog line-service writes. BFF never writes it:
// its user of Redis may only read catalog:*.
type catalogReader struct {
	client *redis.Client
	// timeout bounds one read of the catalog, every command of it.
	timeout time.Duration
}

// events returns every event the index names, in its order. An event that
// left the catalog between the two reads is left out.
func (c *catalogReader) events(ctx context.Context) ([]*linev1.CatalogEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	value, err := c.client.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the index of the catalog: %w", err)
	}
	var index linev1.CatalogIndex
	if err := proto.Unmarshal(value, &index); err != nil {
		return nil, fmt.Errorf("read the index of the catalog: %w", err)
	}
	ids := index.GetEventIds()
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) > maxCatalogEvents {
		return nil, errCatalogTooLarge
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = catalogEventPrefix + id
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("read the events of the catalog: %w", err)
	}
	events := make([]*linev1.CatalogEvent, 0, len(values))
	for _, value := range values {
		text, isText := value.(string)
		if !isText {
			continue
		}
		event := &linev1.CatalogEvent{}
		if err := proto.Unmarshal([]byte(text), event); err != nil {
			return nil, fmt.Errorf("read an event of the catalog: %w", err)
		}
		events = append(events, event)
	}
	return events, nil
}

// names returns the names of the selections that have one, by their id, and
// of the matches they name, by theirs: two MGETs, the selections first. A
// selection whose name is gone, its time to live over, or was never written
// is left out, and so is a match whose name is gone.
func (c *catalogReader) names(ctx context.Context, ids []string) (map[string]*linev1.CatalogSelectionName, map[string]*linev1.CatalogEventName, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = catalogSelectionPrefix + id
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, nil, fmt.Errorf("read the names of the selections: %w", err)
	}
	selections := make(map[string]*linev1.CatalogSelectionName, len(values))
	var events []string
	for i, value := range values {
		text, isText := value.(string)
		if !isText {
			continue
		}
		name := &linev1.CatalogSelectionName{}
		if err := proto.Unmarshal([]byte(text), name); err != nil {
			return nil, nil, fmt.Errorf("read the name of a selection: %w", err)
		}
		selections[ids[i]] = name
		if !slices.Contains(events, name.GetEventId()) {
			events = append(events, name.GetEventId())
		}
	}
	matches := make(map[string]*linev1.CatalogEventName, len(events))
	if len(events) == 0 {
		return selections, matches, nil
	}
	keys = keys[:0]
	for _, id := range events {
		keys = append(keys, catalogEventNamePrefix+id)
	}
	if values, err = c.client.MGet(ctx, keys...).Result(); err != nil {
		return nil, nil, fmt.Errorf("read the names of the matches: %w", err)
	}
	for i, value := range values {
		text, isText := value.(string)
		if !isText {
			continue
		}
		name := &linev1.CatalogEventName{}
		if err := proto.Unmarshal([]byte(text), name); err != nil {
			return nil, nil, fmt.Errorf("read the name of a match: %w", err)
		}
		matches[events[i]] = name
	}
	return selections, matches, nil
}

// event returns one event of the catalog, nil when there is none.
func (c *catalogReader) event(ctx context.Context, id string) (*linev1.CatalogEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	value, err := c.client.Get(ctx, catalogEventPrefix+id).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read an event of the catalog: %w", err)
	}
	event := &linev1.CatalogEvent{}
	if err := proto.Unmarshal(value, event); err != nil {
		return nil, fmt.Errorf("read an event of the catalog: %w", err)
	}
	return event, nil
}
