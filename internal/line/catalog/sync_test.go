package catalog

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/MoloF/pocketbook/internal/line/linetest"
)

// commandsSeen records what a client of Redis sends: the commands sent one
// by one, and those of every pipeline, MULTI and EXEC of a transaction
// included.
type commandsSeen struct {
	mu        sync.Mutex
	alone     [][]any
	pipelines [][][]any
}

func (h *commandsSeen) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *commandsSeen) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.alone = append(h.alone, cmd.Args())
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *commandsSeen) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		pipeline := make([][]any, 0, len(cmds))
		for _, cmd := range cmds {
			pipeline = append(pipeline, cmd.Args())
		}
		h.mu.Lock()
		h.pipelines = append(h.pipelines, pipeline)
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// take returns what was seen so far and forgets it.
func (h *commandsSeen) take() (alone [][]any, pipelines [][][]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	alone, pipelines = h.alone, h.pipelines
	h.alone, h.pipelines = nil, nil
	return alone, pipelines
}

// namesSet returns the keys of the names a list of commands sets, each with
// the time to live it is set with, and how many times each is set.
func namesSet(t *testing.T, commands [][]any) (map[string]time.Duration, map[string]int) {
	t.Helper()
	ttls, times := map[string]time.Duration{}, map[string]int{}
	for _, args := range commands {
		if len(args) < 2 || !strings.EqualFold(fmt.Sprint(args[0]), "set") {
			continue
		}
		key := fmt.Sprint(args[1])
		if !strings.HasPrefix(key, eventNamePrefix) && !strings.HasPrefix(key, selectionPrefix) {
			continue
		}
		times[key]++
		ttls[key] = ttlOf(args)
	}
	return ttls, times
}

// ttlOf is the time to live a SET sets, by its EX or PX; zero with neither.
func ttlOf(args []any) time.Duration {
	ttl := time.Duration(0)
	for i := 3; i+1 < len(args); i++ {
		n, err := strconv.ParseInt(fmt.Sprint(args[i+1]), 10, 64)
		switch {
		case err != nil:
		case strings.EqualFold(fmt.Sprint(args[i]), "ex"):
			ttl = time.Duration(n) * time.Second
		case strings.EqualFold(fmt.Sprint(args[i]), "px"):
			ttl = time.Duration(n) * time.Millisecond
		}
	}
	return ttl
}

// checkNamesInMulti checks that a pipeline that sets names is the
// catalog's MULTI, with the index in it, and sets each name once with the
// time to live ttl. It returns how many names it sets.
func checkNamesInMulti(t *testing.T, name string, pipeline [][]any, ttl time.Duration) int {
	t.Helper()
	ttls, times := namesSet(t, pipeline)
	if len(ttls) == 0 {
		return 0
	}
	first, last := fmt.Sprint(pipeline[0][0]), fmt.Sprint(pipeline[len(pipeline)-1][0])
	index := false
	for _, args := range pipeline {
		index = index || (strings.EqualFold(fmt.Sprint(args[0]), "set") && fmt.Sprint(args[1]) == indexKey)
	}
	if !strings.EqualFold(first, "multi") || !strings.EqualFold(last, "exec") || !index {
		t.Errorf("%s: the names are set in a pipeline from %s to %s, with the index: %t; want the MULTI of the catalog", name, first, last, index)
	}
	for key, n := range times {
		if n != 1 || ttls[key] != ttl {
			t.Errorf("%s: %s is set %d times with the time to live %s, want once with %s", name, key, n, ttls[key], ttl)
		}
	}
	return len(ttls)
}

// A sync writes the names in its one MULTI, beside the entries and the
// index, every name once and with LINE_NAMES_TTL; a sync with nothing new
// names nothing, and a whole sync names every match and selection of the
// line again, in its MULTI too.
func TestSync_namesInTransaction(t *testing.T) {
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t)
	cfg.NamesTTL = 3*time.Hour + 7*time.Minute
	c := openTestCatalog(t, cfg, describedLine(t, linetest.NewMatch()))
	seen := &commandsSeen{}
	c.redis.AddHook(seen)

	for _, tt := range []struct {
		name  string
		whole bool
		// wantNames is how many names the sync writes.
		wantNames int
	}{
		{name: "the first sync after the description", wantNames: 5},
		{name: "a sync with nothing new", wantNames: 0},
		{name: "a whole sync", whole: true, wantNames: 5},
	} {
		if err := c.sync(ctx, tt.whole); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		alone, pipelines := seen.take()
		if ttls, _ := namesSet(t, alone); len(ttls) != 0 {
			t.Errorf("%s: the names %v are set outside a transaction", tt.name, ttls)
		}
		named := 0
		for _, pipeline := range pipelines {
			named += checkNamesInMulti(t, tt.name, pipeline, cfg.NamesTTL)
		}
		if named != tt.wantNames {
			t.Errorf("%s: %d names are set, want %d", tt.name, named, tt.wantNames)
		}
	}
}

// A sync that fails puts its changes back: the next sync, not a whole one,
// writes the entry and the names the failed one did not. Here the sync
// fails as a Redis timeout would, waiting for the one connection of a pool
// someone else holds.
func TestSync_failedPutsBack(t *testing.T) {
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t)
	cfg.PoolSize, cfg.Timeout = 1, 300*time.Millisecond
	m := linetest.NewMatch()
	c := openTestCatalog(t, cfg, describedLine(t, m))

	held := c.redis.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	failed := c.sync(ctx, false)
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if failed == nil {
		t.Fatal("the sync succeeded while the pool's one connection was held")
	}
	if err := c.sync(ctx, false); err != nil {
		t.Fatal(err)
	}

	admin := redisAs(t, "admin")
	keys := []string{eventPrefix + m.Event.String(), eventNamePrefix + m.Event.String()}
	for i := range 2 {
		for j := range 2 {
			keys = append(keys, selectionPrefix+m.Selections[i][j].String())
		}
	}
	for _, key := range keys {
		if exists, err := admin.Exists(ctx, key).Result(); err != nil || exists != 1 {
			t.Errorf("%s after the sync that followed a failed one: exists %d, %v; want it written", key, exists, err)
		}
	}
}
