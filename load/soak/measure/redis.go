package measure

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
)

// The keys of the catalog line-service keeps in Redis: the index of the
// matches, and one entry a match.
const (
	catalogIndexKey    = "catalog:events"
	catalogEventPrefix = "catalog:event:"
)

// RedisPasswordVariable is the password of the ACL user kept for the load.
const RedisPasswordVariable = "LINE_LOAD_REDIS_PASSWORD"

// Redis is the harness at the shared Redis of the stand, as the ACL
// user kept for the load: it may ping, read the keys of the catalog and ask
// INFO, and nothing else (deploy/compose/redis/users.acl).
type Redis struct {
	client *redis.Client
	// count counts the keys of the server, which the user of the harness
	// may not list.
	count KeyCounter
}

// RedisConfig is how the harness reaches the stand's Redis. Keys counts the
// server's live keys; nil counts them as the admin user inside the
// container of the compose project ComposeFile names.
type RedisConfig struct {
	Addr, User, Password string
	PoolSize             int
	Keys                 KeyCounter
	ComposeFile, EnvFile string
}

// OpenRedis connects the harness to the Redis of the stand and returns once
// the server has answered a ping.
func OpenRedis(ctx context.Context, cfg RedisConfig) (*Redis, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Username: cfg.User,
		Password: cfg.Password,
		// The pool is the share of the harness in the connections of the
		// shared Redis, a hard limit: it reads one key set at a time and
		// one INFO a sample.
		PoolSize:       cfg.PoolSize,
		MaxActiveConns: cfg.PoolSize,
		PoolTimeout:    harness.HangAfter,
		DialTimeout:    harness.HangAfter,
		ReadTimeout:    harness.HangAfter,
		WriteTimeout:   harness.HangAfter,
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
	pingCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		// The error of the library would quote the user and not the
		// password, but the address is all the harness has to say here.
		return nil, fmt.Errorf("the Redis of the stand at %s does not answer as the user %s: is %s the password of %s?",
			cfg.Addr, cfg.User, RedisPasswordVariable, cfg.User)
	}
	count := cfg.Keys
	if count == nil {
		count = adminCount(cfg.ComposeFile, cfg.EnvFile)
	}
	return &Redis{client: client, count: count}, nil
}

// Close ends the connections of the harness to the Redis of the stand.
func (r *Redis) Close() {
	_ = r.client.Close()
}

// UsedMemory is used_memory of INFO memory: the bytes the server holds.
func (r *Redis) UsedMemory(ctx context.Context) (float64, error) {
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

// Catalog reads the catalog of matches as Redis holds it: the index names
// the matches, and the entries are read in one MGET.
func (r *Redis) Catalog(ctx context.Context) (map[string]CatalogMatch, error) {
	value, err := r.client.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return map[string]CatalogMatch{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", catalogIndexKey, err)
	}
	index := &linev1.CatalogIndex{}
	if err := proto.Unmarshal(value, index); err != nil {
		return nil, fmt.Errorf("%s is no CatalogIndex: %w", catalogIndexKey, err)
	}
	if len(index.GetEventIds()) == 0 {
		return map[string]CatalogMatch{}, nil
	}

	keys := make([]string, 0, len(index.GetEventIds()))
	for _, id := range index.GetEventIds() {
		keys = append(keys, catalogEventPrefix+id)
	}
	values, err := r.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("read the entries of the catalog: %w", err)
	}
	matches := make(map[string]CatalogMatch, len(values))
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
func matchOfEntry(entry *linev1.CatalogEvent) CatalogMatch {
	match := CatalogMatch{}
	for _, market := range entry.GetMarkets() {
		selections := slices.Clone(market.GetSelectionIds())
		slices.Sort(selections)
		match[market.GetMarketId()] = catalogMarket{Status: market.GetStatus(), Selections: selections}
	}
	return match
}
