package bff

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The catalog BFF serves is the one line-service wrote: the events of the
// index, in its order, each with its markets; an event the index names but
// that left the catalog is left out, and one not in the catalog is 404.
func TestTheCatalogIsReadFromRedis(t *testing.T) {
	b := newBFF(t, options{})
	ctx := context.Background()
	first, second, gone := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	writeCatalog(ctx, t, []string{first, gone, second}, map[string]*linev1.CatalogEvent{
		first:  {EventId: first, Markets: []*linev1.CatalogEvent_Market{{MarketId: "m-1", Status: linev1.MarketStatus_MARKET_STATUS_OPEN, SelectionIds: []string{"s-1", "s-2"}}}},
		second: {EventId: second},
	})
	token := player(b.now).as("support").sign(t)

	status, body := b.do(t, request{method: http.MethodGet, path: "/catalog/events", token: token})
	if status != http.StatusOK {
		t.Fatalf("GET /catalog/events: status %d, body %s", status, body)
	}
	var list struct {
		Events []struct {
			EventID string `json:"event_id"`
			Markets []struct {
				MarketID     string   `json:"market_id"`
				Status       string   `json:"status"`
				SelectionIDs []string `json:"selection_ids"`
			} `json:"markets"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Events) != 2 || list.Events[0].EventID != first || list.Events[1].EventID != second {
		t.Fatalf("GET /catalog/events = %s, want the events %s and %s in this order", body, first, second)
	}
	if markets := list.Events[0].Markets; len(markets) != 1 || markets[0].Status != "MARKET_STATUS_OPEN" || len(markets[0].SelectionIDs) != 2 {
		t.Errorf("the markets of the first event = %+v, want its one open market with two selections", markets)
	}

	for _, tt := range []struct {
		id   string
		want int
	}{{first, http.StatusOK}, {gone, http.StatusNotFound}, {"not-an-id", http.StatusNotFound}} {
		if status, body := b.do(t, request{method: http.MethodGet, path: "/catalog/events/" + tt.id, token: token}); status != tt.want {
			t.Errorf("GET /catalog/events/%s: status %d, want %d; body %s", tt.id, status, tt.want, body)
		}
	}
}

// writeCatalog writes the catalog as line-service does, under the user
// admin of the tests: BFF may not write it.
func writeCatalog(ctx context.Context, t *testing.T, index []string, events map[string]*linev1.CatalogEvent) {
	t.Helper()
	admin := redis.NewClient(&redis.Options{
		Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin"),
		DisableIdentity: true, MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	defer func() { _ = admin.Close() }()
	value, err := proto.Marshal(&linev1.CatalogIndex{EventIds: index})
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Set(ctx, catalogIndexKey, value, 0).Err(); err != nil {
		t.Fatal(err)
	}
	for id, event := range events {
		value, err := proto.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, catalogEventPrefix+id, value, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
}

// Redis away: the limit lets every request through and counts it, the
// catalog answers 503, and a bet still reaches wallet-service, because
// taking money does not depend on Redis.
func TestWithoutRedisBetsPassAndTheCatalogIs503(t *testing.T) {
	// An address nothing listens on.
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	b := newBFF(t, options{redis: bffRedis(t, addr)})
	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	token := player(b.now).sign(t)

	// More than the limit: none of them is counted, so none is refused.
	for i := range 25 {
		if status, body := b.do(t, request{method: http.MethodPost, path: "/bets", token: token, body: betBody, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}}); status != http.StatusCreated {
			t.Fatalf("bet %d: status %d, want 201; body %s", i+1, status, body)
		}
	}
	if placed := len(b.wallet.calls()); placed != 25 {
		t.Errorf("wallet-service got %d bets, want 25", placed)
	}
	if failures := testutil.ToFloat64(b.api.limiter.failures); failures != 25 {
		t.Errorf("bff_rate_limit_failures_total = %v, want 25", failures)
	}
	if status, body := b.do(t, request{method: http.MethodGet, path: "/catalog/events", token: token}); status != http.StatusServiceUnavailable {
		t.Errorf("GET /catalog/events: status %d, want 503; body %s", status, body)
	}
	if status, body := b.do(t, request{method: http.MethodGet, path: "/catalog/events/" + uuid.Must(uuid.NewV7()).String(), token: token}); status != http.StatusServiceUnavailable {
		t.Errorf("GET /catalog/events/{id}: status %d, want 503; body %s", status, body)
	}
}

// A request that finds every connection of the pool busy is counted in
// bff_redis_pool_timeouts_total, which the soak judges: the limit lets such
// a request through uncounted. The client is the one of the service, with
// its settings, and the request is the call of the limit, under its own
// deadline of RedisTimeout: the pool has to give up before that deadline,
// or the wait ends on the deadline and is not counted.
func TestAStarvedPoolIsCounted(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig("")
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = theStand.RedisAddr(t), "bff", theStand.RedisPassword(t, "bff")
	// Seconds, so that the pool gives up 1 s before the deadline of the
	// first call and 500 ms before that of the second: a loaded runner with
	// the race detector may wake a timer late, but not by that much.
	cfg.RedisPoolSize, cfg.RedisTimeout = 1, 2*time.Second
	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	var timeouts prometheus.Collector
	for _, metric := range redisPoolMetrics(client, cfg.RedisPoolSize) {
		if strings.Contains(metric.(prometheus.Metric).Desc().String(), "bff_redis_pool_timeouts_total") {
			timeouts = metric
		}
	}
	if timeouts == nil {
		t.Fatal("no metric bff_redis_pool_timeouts_total")
	}

	// The one connection of the pool, held.
	held := client.Conn()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()

	// A call with the whole of RedisTimeout, and a call of a request that
	// has less left, as a request near its own deadline has, or the MGET of
	// a read of the catalog after its GET: the pool has to give up before
	// the deadline of the command, or the wait ends on that deadline,
	// uncounted.
	logs := &lockedBuffer{}
	limiter := newRateLimiter(client, cfg.RedisTimeout, cfg.RateLimitPerSecond, time.Now, slog.New(slog.NewJSONHandler(logs, nil)))
	for _, left := range []time.Duration{0, 1500 * time.Millisecond} {
		request, cancel := ctx, context.CancelFunc(func() {})
		if left > 0 {
			request, cancel = context.WithTimeout(ctx, left)
		}
		allowed := limiter.allow(request, "a-player")
		cancel()
		if !allowed {
			t.Fatal("a request the limit could not count was refused, want it let through")
		}
	}
	if got := testutil.ToFloat64(timeouts); got != 2 {
		t.Errorf("bff_redis_pool_timeouts_total = %v, want 2: a wait for a connection ended on the deadline of the command, uncounted", got)
	}
	if got := testutil.ToFloat64(limiter.failures); got != 2 {
		t.Errorf("bff_rate_limit_failures_total = %v, want 2", got)
	}
}

// A client that went away is no failure of Redis: the counter of failures
// has a budget of zero in the soak, and a client may hang up at any time.
// Redis that does not answer still counts.
func TestARequestTheClientLeftIsNoFailureOfRedis(t *testing.T) {
	cfg := testConfig("")
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = theStand.RedisAddr(t), "bff", theStand.RedisPassword(t, "bff")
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
		{name: "the client went away", addr: cfg.RedisAddr, ctx: left, wantFailures: 0},
		{name: "the client went away, Redis away too", addr: away, ctx: left, wantFailures: 0},
		{name: "Redis away", addr: away, ctx: context.Background(), wantFailures: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := cfg
			c.RedisAddr = tt.addr
			client := newRedisClient(c)
			t.Cleanup(func() { _ = client.Close() })
			logs := &lockedBuffer{}
			limiter := newRateLimiter(client, c.RedisTimeout, c.RateLimitPerSecond, time.Now, slog.New(slog.NewJSONHandler(logs, nil)))
			if !limiter.allow(tt.ctx, "a-player") {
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
