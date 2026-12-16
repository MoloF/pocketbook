package main

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The keys of the catalog line-service keeps in Redis (MEC-LINE): the index
// of the matches, and one entry a match.
const (
	catalogIndexKey    = "catalog:events"
	catalogEventPrefix = "catalog:event:"
)

// standRedis is the harness at the shared Redis of the stand, as the ACL
// user kept for the load: it may ping, read the keys of the catalog and ask
// INFO, and nothing else (deploy/compose/redis/users.acl).
type standRedis struct {
	client *redis.Client
	// count counts the keys of the server, which the user of the harness
	// may not list.
	count keyCounter
}

// openRedis connects the harness to the Redis of the stand and returns once
// the server has answered a ping.
func openRedis(ctx context.Context, cfg config) (*standRedis, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Username: cfg.RedisUser,
		Password: cfg.RedisPassword,
		// The pool is the share of the harness in the connections of the
		// shared Redis, a hard limit: it reads one key set at a time and
		// one INFO a sample.
		PoolSize:       cfg.RedisPoolSize,
		MaxActiveConns: cfg.RedisPoolSize,
		PoolTimeout:    hangAfter,
		DialTimeout:    hangAfter,
		ReadTimeout:    hangAfter,
		WriteTimeout:   hangAfter,
		// The deadline of a sample ends its commands too.
		ContextTimeoutEnabled: true,
		// A read that failed fails the sample, as a scrape that failed does;
		// nothing is tried again behind the harness's back.
		MaxRetries: -1,
		// Commands the ACL user has no right to, and no use for: CLIENT
		// SETINFO and CLIENT MAINT_NOTIFICATIONS.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	pingCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		// The error of the library would quote the user and not the
		// password, but the address is all the harness has to say here.
		return nil, fmt.Errorf("the Redis of the stand at %s does not answer as the user %s: is %s the password of %s?",
			cfg.RedisAddr, cfg.RedisUser, redisPasswordVariable, cfg.RedisUser)
	}
	count := cfg.RedisKeys
	if count == nil {
		count = adminCount(cfg)
	}
	return &standRedis{client: client, count: count}, nil
}

func (r *standRedis) close() {
	_ = r.client.Close()
}

// usedMemory is used_memory of INFO memory: the bytes the server holds.
func (r *standRedis) usedMemory(ctx context.Context) (float64, error) {
	info, err := r.client.Info(ctx, "memory").Result()
	if err != nil {
		return 0, fmt.Errorf("ask the Redis of the stand for INFO memory: %w", err)
	}
	return usedMemoryOf(info)
}

// usedMemoryOf reads used_memory out of the answer to INFO: lines of
// `name:value`, with a section under a line that begins with #.
func usedMemoryOf(info string) (float64, error) {
	for line := range strings.Lines(info) {
		name, value, found := strings.Cut(strings.TrimSpace(line), ":")
		if !found || name != "used_memory" {
			continue
		}
		bytes, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return 0, fmt.Errorf("INFO memory says used_memory is %q", value)
		}
		return bytes, nil
	}
	return 0, errors.New("INFO memory says no used_memory")
}

// keys is the number of live keys the server holds (liveKeys).
func (r *standRedis) keys(ctx context.Context) (float64, error) {
	return liveKeys(ctx, r.count)
}

// keyCounter counts the live keys of the Redis of the stand where they are
// and gives back only the number, as it printed it.
type keyCounter func(ctx context.Context) ([]byte, error)

// countLiveKeys is the count inside the container of Redis: SCAN, which
// returns no expired key, and wc, so that no name of a key — some name a
// player or the address of a client, ratelimit:ip:<address> — leaves Redis.
const countLiveKeys = `redis-cli --no-auth-warning --user admin --scan --count 1000 | wc -l`

// adminCount runs countLiveKeys as the user admin inside the container of
// Redis of the stand, as the tests of the web layer and CI read the stand:
// the password of admin stays in the environment of the container, and the
// user of the harness, line_load, keeps its rights to the catalog alone.
func adminCount(cfg config) keyCounter {
	return func(ctx context.Context) ([]byte, error) {
		script := `REDISCLI_AUTH="$ADMIN_REDIS_PASSWORD" ` + countLiveKeys
		out, err := exec.CommandContext(ctx, "docker", "compose", "--env-file", cfg.EnvFile, "--file", cfg.ComposeFile, "exec", "-T", "redis", "sh", "-c", script).Output()
		if err != nil {
			return nil, fmt.Errorf("count the keys in the container of Redis: %w", err)
		}
		return out, nil
	}
}

// liveKeys is the number of live keys of the server, twice a run. INFO
// keyspace would count an expired key until the server reclaims it, and the
// server reclaims by sampling the keys that have a TTL: among the names of
// the history of the stand, which live six hours, the counters of the
// limits of BFF — a key per client and second, two seconds of life — stay
// counted there for minutes after they expired, and the more names the
// stand holds, the longer. SCAN returns no expired key.
func liveKeys(ctx context.Context, count keyCounter) (float64, error) {
	out, err := count(ctx)
	if err != nil {
		return 0, err
	}
	keys, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil {
		return 0, fmt.Errorf("the count of the keys of Redis is %q, no number", strings.TrimSpace(string(out)))
	}
	return keys, nil
}

// keysBesideTheCatalog is how many keys the server holds outside the
// catalog of matches: all of them but the index and the entries it names.
// The catalog changes on its own clock: entries a run left at its stop go at
// the first sync of the next, and the last ones of a run may be on their way
// out when its end is read.
func (r *standRedis) keysBesideTheCatalog(ctx context.Context) (float64, error) {
	all, err := r.keys(ctx)
	if err != nil {
		return 0, err
	}
	value, err := r.client.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return all, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", catalogIndexKey, err)
	}
	index := &linev1.CatalogIndex{}
	if err := proto.Unmarshal(value, index); err != nil {
		return 0, fmt.Errorf("%s is no CatalogIndex: %w", catalogIndexKey, err)
	}
	return all - 1 - float64(len(index.GetEventIds())), nil
}

// catalog reads the catalog of matches as Redis holds it: the index names
// the matches, and the entries are read in one MGET.
func (r *standRedis) catalog(ctx context.Context) (map[string]catalogMatch, error) {
	value, err := r.client.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return map[string]catalogMatch{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", catalogIndexKey, err)
	}
	index := &linev1.CatalogIndex{}
	if err := proto.Unmarshal(value, index); err != nil {
		return nil, fmt.Errorf("%s is no CatalogIndex: %w", catalogIndexKey, err)
	}
	if len(index.GetEventIds()) == 0 {
		return map[string]catalogMatch{}, nil
	}

	keys := make([]string, 0, len(index.GetEventIds()))
	for _, id := range index.GetEventIds() {
		keys = append(keys, catalogEventPrefix+id)
	}
	values, err := r.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("read the entries of the catalog: %w", err)
	}
	matches := make(map[string]catalogMatch, len(values))
	for i, value := range values {
		id := index.GetEventIds()[i]
		// A match the index names and the entries do not have: the catalog
		// is compared as it is read, and the missing entry shows there.
		text, isString := value.(string)
		if !isString {
			continue
		}
		entry := &linev1.CatalogEvent{}
		if err := proto.Unmarshal([]byte(text), entry); err != nil {
			return nil, fmt.Errorf("%s%s is no CatalogEvent: %w", catalogEventPrefix, id, err)
		}
		matches[id] = matchOfEntry(entry)
	}
	return matches, nil
}

// matchOfEntry turns one entry of the catalog into the markets of its match.
func matchOfEntry(entry *linev1.CatalogEvent) catalogMatch {
	match := catalogMatch{}
	for _, market := range entry.GetMarkets() {
		selections := slices.Clone(market.GetSelectionIds())
		slices.Sort(selections)
		match[market.GetMarketId()] = catalogMarket{Status: market.GetStatus(), Selections: selections}
	}
	return match
}
