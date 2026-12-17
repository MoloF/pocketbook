// Package catalog reads the catalog line-service keeps in Redis: the index
// of events, each event with its markets, and the names of matches and
// selections kept for the bet history. BFF never writes it: its Redis user
// may only read catalog:*. It is an adapter: it turns keys and values into
// the contract's messages and decides nothing of what they say.
//
// The keys are written in MEC-CONTRACTS and MEC-LINE.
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
)

// The keys line-service writes.
const (
	indexKey        = "catalog:events"
	eventPrefix     = "catalog:event:"
	eventNamePrefix = "catalog:event-name:"
	selectionPrefix = "catalog:selection:"
)

// maxEvents bounds what one answer reads: the stand's line has fifty events,
// and a catalog a thousand times larger is not one BFF serves in one answer.
const maxEvents = 1000

// MaxSelectionNames is how many selections one request may name: a page of
// the bet history, and one MGET of each kind.
const MaxSelectionNames = 100

// ErrTooLarge is an index that names more events than one answer reads.
var ErrTooLarge = errors.New("the catalog names more events than one answer reads")

// Reader reads the catalog, each read within its timeout.
type Reader struct {
	client  *redis.Client
	timeout time.Duration
}

// NewReader returns a reader of the catalog; timeout bounds one read, every
// command of it.
func NewReader(client *redis.Client, timeout time.Duration) *Reader {
	return &Reader{client: client, timeout: timeout}
}

// Events returns every event the index names, in its order. An event that
// left the catalog between the two reads is left out.
func (c *Reader) Events(ctx context.Context) ([]*linev1.CatalogEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	value, err := c.client.Get(ctx, indexKey).Bytes()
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
	if len(ids) > maxEvents {
		return nil, ErrTooLarge
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = eventPrefix + id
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

// Event returns one event of the catalog, nil when there is none.
func (c *Reader) Event(ctx context.Context, id string) (*linev1.CatalogEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	value, err := c.client.Get(ctx, eventPrefix+id).Bytes()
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

// Names returns the names of the selections that have one, by their id, and
// of the matches they name, by theirs: two MGETs, the selections first. A
// selection whose name is gone, its time to live over, or was never written
// is left out, and so is a match whose name is gone.
func (c *Reader) Names(ctx context.Context, ids []string) (map[string]*linev1.CatalogSelectionName, map[string]*linev1.CatalogEventName, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	selections, err := c.selectionNames(ctx, ids)
	if err != nil {
		return nil, nil, err
	}
	var events []string
	for _, id := range ids {
		if name, found := selections[id]; found && !slices.Contains(events, name.GetEventId()) {
			events = append(events, name.GetEventId())
		}
	}
	matches, err := c.matchNames(ctx, events)
	if err != nil {
		return nil, nil, err
	}
	return selections, matches, nil
}

func (c *Reader) selectionNames(ctx context.Context, ids []string) (map[string]*linev1.CatalogSelectionName, error) {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = selectionPrefix + id
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("read the names of the selections: %w", err)
	}
	selections := make(map[string]*linev1.CatalogSelectionName, len(values))
	for i, value := range values {
		text, isText := value.(string)
		if !isText {
			continue
		}
		name := &linev1.CatalogSelectionName{}
		if err := proto.Unmarshal([]byte(text), name); err != nil {
			return nil, fmt.Errorf("read the name of a selection: %w", err)
		}
		selections[ids[i]] = name
	}
	return selections, nil
}

func (c *Reader) matchNames(ctx context.Context, events []string) (map[string]*linev1.CatalogEventName, error) {
	matches := make(map[string]*linev1.CatalogEventName, len(events))
	if len(events) == 0 {
		return matches, nil
	}
	keys := make([]string, len(events))
	for i, id := range events {
		keys[i] = eventNamePrefix + id
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("read the names of the matches: %w", err)
	}
	for i, value := range values {
		text, isText := value.(string)
		if !isText {
			continue
		}
		name := &linev1.CatalogEventName{}
		if err := proto.Unmarshal([]byte(text), name); err != nil {
			return nil, fmt.Errorf("read the name of a match: %w", err)
		}
		matches[events[i]] = name
	}
	return matches, nil
}
