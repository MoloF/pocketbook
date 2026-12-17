package load

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// playersEventTopic is the topic the players of a run are published to.
const playersEventTopic = "player.events"

// playerWatch reads player.events from the ends its partitions had when it
// started, and keeps every version it read of every player of the run's
// brand.
type playerWatch struct {
	client *kgo.Client
	brand  string

	mu sync.Mutex
	// versions has, by player, every version read and whether it said the
	// player was deleted.
	versions    map[string]map[int64]bool
	undecodable int
}

func startPlayerWatch(ctx context.Context, broker, brand string) (*playerWatch, error) {
	ends, err := measure.EndsOf(ctx, broker, playersEventTopic)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(ends))
	if err != nil {
		return nil, fmt.Errorf("the reader of player.events: %w", err)
	}
	return &playerWatch{client: client, brand: brand, versions: map[string]map[int64]bool{}}, nil
}

// run reads until ctx is cancelled.
func (w *playerWatch) run(ctx context.Context) {
	for {
		fetches := w.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(w.note)
	}
}

func (w *playerWatch) note(record *kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var event playerv1.PlayerUpdated
	if err := proto.Unmarshal(record.Value, &event); err != nil {
		w.undecodable++
		return
	}
	if event.GetEnvelope().GetBrandId() != w.brand {
		return
	}
	seen := w.versions[event.GetPlayerId()]
	if seen == nil {
		seen = map[int64]bool{}
		w.versions[event.GetPlayerId()] = seen
	}
	seen[event.GetEnvelope().GetEntityVersion()] = seen[event.GetEnvelope().GetEntityVersion()] || event.GetDeleted()
}

func (w *playerWatch) stop() {
	w.client.Close()
}

// lost counts the versions the calls of the harness caused that the reader
// has not seen, and the erasures whose version did not say deleted.
func (w *playerWatch) lost(expected map[string]meState) (expectedEvents, lost int, first string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(expected)) {
		s := expected[id]
		for version := int64(1); version <= s.version; version++ {
			expectedEvents++
			deleted, seen := w.versions[id][version]
			switch {
			case !seen:
				lost++
				if first == "" {
					first = fmt.Sprintf("the version %d of the player %s never reached player.events", version, id)
				}
			case s.erased && version == s.version && !deleted:
				lost++
				if first == "" {
					first = fmt.Sprintf("the version %d of the erased player %s does not say deleted", version, id)
				}
			}
		}
	}
	return expectedEvents, lost, first
}

// projectionRow is a player of the run as the projection of wallet-service
// holds it.
type projectionRow struct {
	version int64
	deleted bool
	limit   string
}

// readProjection reads the projection of the players of the brand.
func readProjection(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID) (map[string]projectionRow, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `
		SELECT player_id::text, version, deleted_at IS NOT NULL, coalesce(daily_stake::text, '')
		FROM bet.player_projection WHERE brand_id = $1`, brand)
	if err != nil {
		return nil, fmt.Errorf("read the projection of the players: %w", err)
	}
	defer rows.Close()
	found := map[string]projectionRow{}
	for rows.Next() {
		var id string
		var row projectionRow
		if err := rows.Scan(&id, &row.version, &row.deleted, &row.limit); err != nil {
			return nil, err
		}
		found[id] = row
	}
	return found, rows.Err()
}

// projectionMismatches compares the projection with what the harness did:
// every player at its version, erased or not, with its limit.
func projectionMismatches(expected map[string]meState, found map[string]projectionRow) (count int, first string) {
	for _, id := range slices.Sorted(maps.Keys(expected)) {
		want := expected[id]
		got, there := found[id]
		problem := ""
		switch {
		case !there:
			problem = "is not in the projection"
		case got.version != want.version:
			problem = fmt.Sprintf("has the version %d in the projection, want %d", got.version, want.version)
		case got.deleted != want.erased:
			problem = fmt.Sprintf("is deleted %v in the projection, want %v", got.deleted, want.erased)
		case !sameLimit(got.limit, want.limit):
			problem = "has another daily limit in the projection"
		}
		if problem != "" {
			count++
			if first == "" {
				first = "the player " + id + " " + problem
			}
		}
	}
	return count, first
}

// waitForPlayers waits until the projection of the service has every
// player of the run, for 30 seconds at most.
func waitForPlayers(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID, want int) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		var have int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM bet.player_projection WHERE brand_id = $1`, brand).Scan(&have)
		if err == nil && have >= want {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("the projection of the service has %d of the %d players of the run after 30 s", have, want)
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("read the projection of the players: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
