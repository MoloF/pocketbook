package redisclient

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/MoloF/pocketbook/internal/bff/ratelimit"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

const repoRoot = "../../.."

// theStand is the package's Redis, set by TestMain.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Redis: true}, func(stand *standtest.Stand) { theStand = stand }))
}

// collector is the one of collectors that describes the metric name, by its
// fqName: a help may mention another metric's name.
func collector(t *testing.T, collectors []prometheus.Collector, name string) prometheus.Collector {
	t.Helper()
	for _, c := range collectors {
		descs := make(chan *prometheus.Desc, 1)
		c.Describe(descs)
		if strings.Contains((<-descs).String(), `fqName: "`+name+`"`) {
			return c
		}
	}
	t.Fatalf("no metric %s", name)
	return nil
}

// A request that finds every connection of the pool busy is counted in
// bff_redis_pool_timeouts_total, which the soak judges: the limit lets such
// a request through uncounted. The request is the limit's call, under its
// own deadline of the client's timeout: the pool has to give up before that
// deadline, or the wait ends on the deadline and is not counted.
func TestNew_starvedPoolCounted(t *testing.T) {
	ctx := context.Background()
	// Seconds, so that the pool gives up 1 s before the first call's
	// deadline and 500 ms before the second's: a loaded runner with the race
	// detector may wake a timer late, but not by that much.
	cfg := Config{Addr: theStand.RedisAddr(t), User: "bff", Password: theStand.RedisPassword(t, "bff"), PoolSize: 1, Timeout: 2 * time.Second}
	client := New(cfg)
	t.Cleanup(func() { _ = client.Close() })
	metrics := Collectors(client, cfg.PoolSize)
	timeouts := collector(t, metrics, "bff_redis_pool_timeouts_total")
	waits := collector(t, metrics, "bff_redis_pool_waits_total")

	// The pool's one connection, held.
	held := client.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()

	// A call with the whole timeout, and a call of a request that has less
	// left, as a request near its own deadline has, or a catalog read's MGET
	// after its GET: the pool has to give up before the command's deadline,
	// or the wait ends on that deadline, uncounted.
	limiter := ratelimit.NewPlayers(client, ratelimit.Config{PerSecond: 20, Timeout: cfg.Timeout, Now: time.Now}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	for _, left := range []time.Duration{0, 1500 * time.Millisecond} {
		request, cancel := ctx, context.CancelFunc(func() {})
		if left > 0 {
			request, cancel = context.WithTimeout(ctx, left)
		}
		allowed := limiter.Allow(request, "a-player")
		cancel()
		if !allowed {
			t.Fatal("a request the limit could not count was refused, want it let through")
		}
	}
	if got := testutil.ToFloat64(timeouts); got != 2 {
		t.Errorf("bff_redis_pool_timeouts_total = %v, want 2: a wait for a connection ended on the deadline of the command, uncounted", got)
	}
	failures := collector(t, limiter.Collectors(), "bff_rate_limit_failures_total")
	if got := testutil.ToFloat64(failures); got != 2 {
		t.Errorf("bff_rate_limit_failures_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(waits); got != 0 {
		t.Errorf("bff_redis_pool_waits_total = %v, want 0: a wait that timed out got no connection", got)
	}
}

// A request that waits for the busy pool and then gets its turn counts in
// bff_redis_pool_waits_total, and its wait in
// bff_redis_pool_wait_seconds_total: the soak judges the pool by them.
func TestCollectors_wait(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Addr: theStand.RedisAddr(t), User: "bff", Password: theStand.RedisPassword(t, "bff"), PoolSize: 1, Timeout: 2 * time.Second}
	client := New(cfg)
	t.Cleanup(func() { _ = client.Close() })
	metrics := Collectors(client, cfg.PoolSize)
	waits := collector(t, metrics, "bff_redis_pool_waits_total")
	waited := collector(t, metrics, "bff_redis_pool_wait_seconds_total")

	// A ping dials the one connection and the held one takes it idle:
	// neither waits.
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	held := client.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(waits); got != 0 {
		t.Fatalf("bff_redis_pool_waits_total = %v with the connection free, want 0", got)
	}
	pinged := make(chan error, 1)
	go func() { pinged <- client.Ping(ctx).Err() }()
	// PendingRequests rises when getConn starts, before it waits for a turn,
	// so it only shows the ping has started. The hold below is what makes it
	// wait: 200 ms is ample for it to reach the wait, and well under the
	// pool's 1 s timeout.
	for client.PoolStats().PendingRequests == 0 {
		select {
		case err := <-pinged:
			t.Fatalf("the ping ended without waiting for the held connection: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	time.Sleep(200 * time.Millisecond)
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-pinged; err != nil {
		t.Fatalf("the ping that waited: %v", err)
	}

	if got := testutil.ToFloat64(waits); got != 1 {
		t.Errorf("bff_redis_pool_waits_total = %v, want 1", got)
	}
	// The pool gives up at half the timeout, so a wait that got its turn is
	// shorter.
	if got, limit := testutil.ToFloat64(waited), cfg.Timeout.Seconds()/2; got <= 0 || got >= limit {
		t.Errorf("bff_redis_pool_wait_seconds_total = %v, want more than 0 and less than %v", got, limit)
	}
}
