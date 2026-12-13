package line

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// A sync of the catalog is a pipeline, and it stays inside the pool of the
// service, LINE_REDIS_POOL_SIZE, which the stand counts against maxclients:
// with the one connection of a pool of one held, a sync waits for it and
// fails, and the server sees no second connection of the user line.
// go-redis would otherwise take a connection for the pipeline from a pool
// of its own, outside the limit.
func TestTheCatalogIsWrittenInsideThePoolOfTheService(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t, topics{})
	cfg.RedisPoolSize, cfg.RedisTimeout = 1, 300*time.Millisecond
	admin := redisAs(t, "admin")
	connectionsOfLine := func() int {
		t.Helper()
		list, err := admin.ClientList(ctx).Result()
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, client := range strings.Split(list, "\n") {
			if strings.Contains(client+" ", " user=line ") {
				count++
			}
		}
		return count
	}
	before := connectionsOfLine()

	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	held := client.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	c := newCatalog(newTestLine(), client, time.Second, time.Hour, cfg.RedisTimeout, logger, watchdog)
	id := uuid.Must(uuid.NewV7())
	err = c.write(ctx, map[uuid.UUID]*linev1.CatalogEvent{id: {EventId: id.String()}}, &linev1.CatalogIndex{EventIds: []string{id.String()}}, names{}, false)
	if err == nil {
		t.Error("the catalog was written while the one connection of the pool was held: its pipeline took a connection outside the pool")
	}
	if more := connectionsOfLine() - before; more != 1 {
		t.Errorf("the server has %d more connections of the user line, want the 1 of the pool", more)
	}
}
