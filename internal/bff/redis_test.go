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
	"google.golang.org/protobuf/types/known/timestamppb"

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

// AC-100007, DEC-100174: the names of the history come from Redis in two
// MGETs, the selections and the matches they name, with or without a token:
// a selection that has a name maps to it, and its match to its own; one
// without a name, its time to live over or never written, is left out, and
// so is a match whose name is gone. Up to 100 UUIDs, separated by commas, in
// one ids or several; anything else is 400.
func TestSelectionNamesAreReadFromRedis(t *testing.T) {
	b := newBFF(t, options{})
	ctx := context.Background()
	match, lost := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	home, away, ofLost, unknown := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	startsAt := timestamppb.New(time.Date(2026, 12, 13, 18, 0, 0, 0, time.UTC))
	writeNames(ctx, t,
		map[string]*linev1.CatalogEventName{match: {Sport: "football", League: "Vellmoor League", HomeTeam: "Brenmarsh Otters", AwayTeam: "Quillford Herons", StartsAt: startsAt}},
		map[string]*linev1.CatalogSelectionName{
			home:   {EventId: match, MarketKind: "handicap", MarketParameter: "-1.5", SelectionKind: "home", SelectionParameter: "-1.5"},
			away:   {EventId: match, MarketKind: "handicap", MarketParameter: "-1.5", SelectionKind: "away", SelectionParameter: "+1.5"},
			ofLost: {EventId: lost, MarketKind: "total", MarketParameter: "2.5", SelectionKind: "over"},
		})
	many := make([]string, maxSelectionNames+1)
	for i := range many {
		many[i] = uuid.Must(uuid.NewV7()).String()
	}

	type answer struct {
		Selections map[string]struct {
			EventID            string `json:"event_id"`
			MarketKind         string `json:"market_kind"`
			MarketParameter    string `json:"market_parameter"`
			SelectionKind      string `json:"selection_kind"`
			SelectionParameter string `json:"selection_parameter"`
		} `json:"selections"`
		Events map[string]struct {
			Sport    string `json:"sport"`
			League   string `json:"league"`
			HomeTeam string `json:"home_team"`
			AwayTeam string `json:"away_team"`
			StartsAt string `json:"starts_at"`
		} `json:"events"`
	}
	tests := []struct {
		name           string
		query          string
		token          bool
		want           int
		wantSelections []string
		wantEvents     []string
	}{
		{name: "known ids of one match", query: "ids=" + home + "," + away, want: http.StatusOK, wantSelections: []string{home, away}, wantEvents: []string{match}},
		{name: "known and unknown ids", query: "ids=" + home + "," + unknown, want: http.StatusOK, wantSelections: []string{home}, wantEvents: []string{match}},
		{name: "unknown ids only", query: "ids=" + unknown, want: http.StatusOK},
		{name: "a match whose name is gone", query: "ids=" + ofLost, want: http.StatusOK, wantSelections: []string{ofLost}},
		{name: "several ids, one asked twice, in capitals", query: "ids=" + home + "&ids=" + strings.ToUpper(home) + "," + away, want: http.StatusOK, wantSelections: []string{home, away}, wantEvents: []string{match}},
		{name: "an id in capitals only", query: "ids=" + strings.ToUpper(away), want: http.StatusOK, wantSelections: []string{away}, wantEvents: []string{match}},
		{name: "with a token", query: "ids=" + away, token: true, want: http.StatusOK, wantSelections: []string{away}, wantEvents: []string{match}},
		{name: "100 ids", query: "ids=" + strings.Join(many[:maxSelectionNames], ","), want: http.StatusOK},
		{name: "101 ids", query: "ids=" + strings.Join(many, ","), want: http.StatusBadRequest},
		{name: "no ids", query: "", want: http.StatusBadRequest},
		{name: "an empty ids", query: "ids=", want: http.StatusBadRequest},
		{name: "an id that is no UUID", query: "ids=" + home + ",selection-1", want: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := request{method: http.MethodGet, path: "/catalog/selections?" + tt.query}
			if tt.token {
				req.token = player(b.now).sign(t)
			}
			status, body := b.do(t, req)
			if status != tt.want {
				t.Fatalf("status %d, want %d; body %s", status, tt.want, body)
			}
			if status != http.StatusOK {
				if !strings.Contains(body, `"code":"BAD_REQUEST"`) {
					t.Errorf("the refusal is %s, want the code BAD_REQUEST", body)
				}
				return
			}
			var got answer
			if err := json.Unmarshal([]byte(body), &got); err != nil {
				t.Fatal(err)
			}
			if len(got.Selections) != len(tt.wantSelections) || len(got.Events) != len(tt.wantEvents) {
				t.Fatalf("the answer names %d selections and %d matches, want %v and %v: %s", len(got.Selections), len(got.Events), tt.wantSelections, tt.wantEvents, body)
			}
			for _, id := range tt.wantSelections {
				if got.Selections[id].EventID == "" || got.Selections[id].SelectionKind == "" {
					t.Errorf("the selection %s is named %+v", id, got.Selections[id])
				}
			}
			for _, id := range tt.wantEvents {
				event := got.Events[id]
				if event.Sport != "football" || event.HomeTeam != "Brenmarsh Otters" || event.AwayTeam != "Quillford Herons" || event.StartsAt != "2026-12-13T18:00:00Z" {
					t.Errorf("the match %s is named %+v", id, event)
				}
			}
			if s, has := got.Selections[away]; has && (s.MarketKind != "handicap" || s.MarketParameter != "-1.5" || s.SelectionParameter != "+1.5") {
				t.Errorf("the away side of the handicap is named %+v", s)
			}
		})
	}
}

// writeNames writes names of the history as line-service does, with a time
// to live, under the user admin of the tests: BFF may not write them.
func writeNames(ctx context.Context, t *testing.T, events map[string]*linev1.CatalogEventName, selections map[string]*linev1.CatalogSelectionName) {
	t.Helper()
	admin := redis.NewClient(&redis.Options{
		Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin"),
		DisableIdentity: true, MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	defer func() { _ = admin.Close() }()
	for id, name := range events {
		value, err := proto.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, catalogEventNamePrefix+id, value, time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for id, name := range selections {
		value, err := proto.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, catalogSelectionPrefix+id, value, time.Hour).Err(); err != nil {
			t.Fatal(err)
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
	if status, body := b.do(t, request{method: http.MethodGet, path: "/catalog/selections?ids=" + uuid.Must(uuid.NewV7()).String(), token: token}); status != http.StatusServiceUnavailable {
		t.Errorf("GET /catalog/selections: status %d, want 503; body %s", status, body)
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
	metrics := redisPoolMetrics(client, cfg.RedisPoolSize)
	timeouts := redisPoolMetric(t, metrics, "bff_redis_pool_timeouts_total")
	waits := redisPoolMetric(t, metrics, "bff_redis_pool_waits_total")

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
	if got := testutil.ToFloat64(waits); got != 0 {
		t.Errorf("bff_redis_pool_waits_total = %v, want 0: a wait that timed out got no connection", got)
	}
}

// A request that waits for the busy pool and then gets its turn counts in
// bff_redis_pool_waits_total, and its wait in
// bff_redis_pool_wait_seconds_total: the soak judges the pool by them.
func TestRedisPoolMetrics_wait(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig("")
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = theStand.RedisAddr(t), "bff", theStand.RedisPassword(t, "bff")
	cfg.RedisPoolSize, cfg.RedisTimeout = 1, 2*time.Second
	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	metrics := redisPoolMetrics(client, cfg.RedisPoolSize)
	waits := redisPoolMetric(t, metrics, "bff_redis_pool_waits_total")
	waited := redisPoolMetric(t, metrics, "bff_redis_pool_wait_seconds_total")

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
	// The pool gives up at half RedisTimeout, so a wait that got its turn is
	// shorter.
	if got, limit := testutil.ToFloat64(waited), cfg.RedisTimeout.Seconds()/2; got <= 0 || got >= limit {
		t.Errorf("bff_redis_pool_wait_seconds_total = %v, want more than 0 and less than %v", got, limit)
	}
}

// redisPoolMetric is the collector of metrics named name. The name alone
// would also match a help that mentions it.
func redisPoolMetric(t *testing.T, metrics []prometheus.Collector, name string) prometheus.Collector {
	t.Helper()
	for _, metric := range metrics {
		if strings.Contains(metric.(prometheus.Metric).Desc().String(), `fqName: "`+name+`"`) {
			return metric
		}
	}
	t.Fatalf("no metric %s", name)
	return nil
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
