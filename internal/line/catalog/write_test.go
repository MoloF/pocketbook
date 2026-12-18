package catalog

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/types/known/timestamppb"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// emptyLine is a line with nothing in it.
func emptyLine() *line.Line {
	return line.New(decimal.RequireFromString("0.05"), 10*time.Second, 30*time.Second, 10*time.Minute)
}

// A write is a pipeline, and it stays inside the service's pool,
// LINE_REDIS_POOL_SIZE, which the stand counts against maxclients: with a
// one-connection pool's connection held, a write waits for it and fails,
// and the server sees no second connection of the user line. go-redis would
// otherwise take a connection for the pipeline from a pool of its own,
// outside the limit.
func TestWrite_insidePool(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.PoolSize, cfg.Timeout = 1, 300*time.Millisecond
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

	c := openTestCatalog(t, cfg, emptyLine())
	held := c.redis.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()

	id := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}
	err := c.write(ctx, map[ids.MatchID]*linev1.CatalogEvent{id: {EventId: id.String()}}, &linev1.CatalogIndex{EventIds: []string{id.String()}}, names{}, false)
	if err == nil {
		t.Error("the catalog was written while the one connection of the pool was held: its pipeline took a connection outside the pool")
	}
	if more := connectionsOfLine() - before; more != 1 {
		t.Errorf("the server has %d more connections of the user line, want the 1 of the pool", more)
	}
}

// The names of the stand fit its Redis: the matches .env.example's feed
// brings in its LINE_NAMES_TTL, each with its markets and selections, named
// as the catalog names them, take no more than half of redis.conf's
// maxmemory; the other half is the catalog's, BFF's counters' and the
// server's own. What a match costs is measured here, on the Redis of the
// stand's image: the used_memory a thousand of them add.
func TestWrite_namesFitStandRedis(t *testing.T) {
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	env := readEnvFile(t, filepath.Join(repoRoot, ".env.example"))
	number := func(name string) int {
		t.Helper()
		n, err := strconv.Atoi(env[name])
		if err != nil || n < 1 {
			t.Fatalf("%s of .env.example is %q", name, env[name])
		}
		return n
	}
	duration := func(name string) time.Duration {
		t.Helper()
		d, err := time.ParseDuration(env[name])
		if err != nil || d <= 0 {
			t.Fatalf("%s of .env.example is %q", name, env[name])
		}
		return d
	}
	events, markets, selections := number("FEED_EVENTS"), number("FEED_MARKETS"), number("FEED_SELECTIONS")
	lifetime, ttl := duration("FEED_EVENT_LIFETIME"), duration("LINE_NAMES_TTL")
	maxmemory := maxmemoryOf(t, filepath.Join(repoRoot, "deploy/compose/redis/redis.conf"))

	const sample = 1000
	toName := sampleNames(sample, markets*selections)
	cfg := testConfig(t)
	cfg.NamesTTL = ttl
	c := openTestCatalog(t, cfg, emptyLine())
	admin := redisAs(t, "admin")
	before := usedMemory(ctx, t, admin)
	if err := c.write(ctx, nil, &linev1.CatalogIndex{}, toName, false); err != nil {
		t.Fatal(err)
	}
	perMatch := float64(usedMemory(ctx, t, admin)-before) / sample

	matchesAtTheTTL := float64(events) * ttl.Seconds() / lifetime.Seconds()
	atTheTTL := matchesAtTheTTL * perMatch
	t.Logf("a match with its %d names costs %.0f B of Redis, %.0f B a name; the feed of .env.example names %.0f matches in %s: %.1f MiB of the %d MiB of the stand",
		1+markets*selections, perMatch, perMatch/float64(1+markets*selections), matchesAtTheTTL, ttl, atTheTTL/(1<<20), maxmemory>>20)
	if atTheTTL > float64(maxmemory)/2 {
		t.Errorf("the names of the stand take %.1f MiB at LINE_NAMES_TTL %s, more than half of the maxmemory of %d MiB", atTheTTL/(1<<20), ttl, maxmemory>>20)
	}
}

// sampleNames names matches, each with its selections, with names as long
// as the longest of feed-simulator's data file and kinds as long as its
// longest.
func sampleNames(matches, selections int) names {
	toName := names{events: map[ids.MatchID]*linev1.CatalogEventName{}, selections: map[ids.SelectionID]*linev1.CatalogSelectionName{}}
	for range matches {
		event := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}
		toName.events[event] = &linev1.CatalogEventName{
			Sport: "ice_hockey", League: "Ostrand Premier Division", HomeTeam: "Glimmerfjord Ptarmigans", AwayTeam: "Dravik Snow Leopards",
			StartsAt: timestamppb.Now(),
		}
		for range selections {
			toName.selections[ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}] = &linev1.CatalogSelectionName{
				EventId: event.String(), MarketKind: "match_result", MarketParameter: "-1.5", SelectionKind: "under", SelectionParameter: "+1.5",
			}
		}
	}
	return toName
}

// readEnvFile reads the variables of an env file.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for text := range strings.Lines(string(data)) {
		text = strings.TrimSpace(text)
		if key, value, found := strings.Cut(text, "="); found && !strings.HasPrefix(text, "#") {
			env[key] = value
		}
	}
	return env
}

// maxmemoryOf reads maxmemory out of a redis.conf, written in mb.
func maxmemoryOf(t *testing.T, path string) int64 {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && fields[0] == "maxmemory" {
			mb, err := strconv.ParseInt(strings.TrimSuffix(fields[1], "mb"), 10, 64)
			if err != nil || !strings.HasSuffix(fields[1], "mb") {
				t.Fatalf("maxmemory of %s is %q, want a number of mb", path, fields[1])
			}
			return mb << 20
		}
	}
	t.Fatalf("%s sets no maxmemory", path)
	return 0
}

// usedMemory is used_memory of INFO memory: what maxmemory is judged by.
func usedMemory(ctx context.Context, t *testing.T, admin *redis.Client) int64 {
	t.Helper()
	info, err := admin.Info(ctx, "memory").Result()
	if err != nil {
		t.Fatal(err)
	}
	for text := range strings.Lines(info) {
		if value, found := strings.CutPrefix(strings.TrimSpace(text), "used_memory:"); found {
			bytes, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return bytes
		}
	}
	t.Fatalf("INFO memory says no used_memory: %s", info)
	return 0
}
