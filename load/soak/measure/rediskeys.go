package measure

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// KeyCounter counts the live keys of the Redis of the stand where they are
// and gives back only the number, as it printed it.
type KeyCounter func(ctx context.Context) ([]byte, error)

// countLiveKeys is the count inside the container of Redis: SCAN, which
// returns no expired key, and wc, so that no name of a key — some name a
// player or the address of a client, ratelimit:ip:<address> — leaves Redis.
const countLiveKeys = `redis-cli --no-auth-warning --user admin --scan --count 1000 | wc -l`

// adminCount runs countLiveKeys as the admin user inside the stand's Redis
// container, as the web layer's tests and CI read the stand: admin's
// password stays in the container's environment, and the harness's user,
// line_load, keeps its rights to the catalog alone.
func adminCount(composeFile, envFile string) KeyCounter {
	return func(ctx context.Context) ([]byte, error) {
		script := `REDISCLI_AUTH="$ADMIN_REDIS_PASSWORD" ` + countLiveKeys
		out, err := exec.CommandContext(ctx, "docker", "compose", "--env-file", envFile, "--file", composeFile, "exec", "-T", "redis", "sh", "-c", script).Output()
		if err != nil {
			return nil, fmt.Errorf("count the keys in the container of Redis: %w", err)
		}
		return out, nil
	}
}

// liveKeys is the server's live key count, twice a run. INFO keyspace would
// count an expired key until the server reclaims it, and the server reclaims
// by sampling the keys that have a TTL: among the stand's history names,
// which live six hours, BFF's rate counters (a key per client and second,
// two seconds of life) stay counted for minutes after they expired, and the
// more names the stand holds, the longer. SCAN returns no expired key.
func liveKeys(ctx context.Context, count KeyCounter) (float64, error) {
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

// keys is the number of live keys the server holds (liveKeys).
func (r *Redis) keys(ctx context.Context) (float64, error) {
	return liveKeys(ctx, r.count)
}

// KeysBesideTheCatalog is how many keys the server holds outside the
// catalog of matches: all of them but the index and the entries it names.
// The catalog changes on its own clock: entries a run left at its stop go at
// the first sync of the next, and the last ones of a run may be on their way
// out when its end is read.
func (r *Redis) KeysBesideTheCatalog(ctx context.Context) (float64, error) {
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
