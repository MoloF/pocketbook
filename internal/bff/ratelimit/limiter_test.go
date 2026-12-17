package ratelimit

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/bff/redisclient"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of this package count in the stand's Redis, as BFF's user.

const repoRoot = "../../.."

// theStand is the package's Redis, set by TestMain.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	// After failed dials go-redis probes the server once a second and sees
	// that its pool was closed only when it wakes up.
	probe := goleak.IgnoreAnyFunction("github.com/redis/go-redis/v9/internal/pool.(*ConnPool).tryDial")
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Redis: true, Ignore: []goleak.Option{probe}},
		func(stand *standtest.Stand) { theStand = stand }))
}

// lockedBuffer is a test's log: the limit writes to it while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A client that went away is no failure of Redis: the failures' counter has
// a budget of zero in the soak, and a client may hang up at any time. Redis
// that does not answer still counts.
func TestAllow_clientLeft(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	away := listener.Addr().String()
	_ = listener.Close()

	left, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name         string
		addr         string
		ctx          context.Context
		wantFailures float64
	}{
		{name: "the client went away", addr: theStand.RedisAddr(t), ctx: left, wantFailures: 0},
		{name: "the client went away, Redis away too", addr: away, ctx: left, wantFailures: 0},
		{name: "Redis away", addr: away, ctx: context.Background(), wantFailures: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := redisclient.New(redisclient.Config{
				Addr: tt.addr, User: "bff", Password: theStand.RedisPassword(t, "bff"), PoolSize: 8, Timeout: time.Second,
			})
			t.Cleanup(func() { _ = client.Close() })
			logs := &lockedBuffer{}
			limiter := NewPlayers(client, Config{PerSecond: 20, Timeout: time.Second, Now: time.Now}, slog.New(slog.NewJSONHandler(logs, nil)))
			if !limiter.Allow(tt.ctx, "a-player") {
				t.Error("the request was refused, want it let through")
			}
			if got := testutil.ToFloat64(limiter.failures); got != tt.wantFailures {
				t.Errorf("bff_rate_limit_failures_total = %v, want %v", got, tt.wantFailures)
			}
			if logged := strings.Contains(logs.String(), "not counted"); logged != (tt.wantFailures > 0) {
				t.Errorf("logged = %v, want %v: %s", logged, tt.wantFailures > 0, logs.String())
			}
		})
	}
}
