package bff

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The keys line-service keeps the catalog under (MEC-CONTRACTS).
const (
	catalogIndexKey    = "catalog:events"
	catalogEventPrefix = "catalog:event:"
	// maxCatalogEvents bounds what one answer reads: the line of the stand
	// has fifty events, and a catalog a thousand times larger is not one
	// BFF serves in one answer.
	maxCatalogEvents = 1000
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
