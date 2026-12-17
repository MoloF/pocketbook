package httpapi

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/catalog"
)

// The catalog BFF serves is the one line-service wrote: the index's events,
// in its order, each with its markets; an event the index names but that
// left the catalog is left out, and one not in the catalog is 404.
func TestListEvents(t *testing.T) {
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

// The history's names come from Redis in two MGETs, the selections and the
// matches they name, with or without a token: a selection that has a name
// maps to it, and its match to its own; one without a name, its time to live
// over or never written, is left out, and so is a match whose name is gone.
// Up to 100 UUIDs, separated by commas, in one ids or several; anything else
// is 400.
func TestSelectionNames(t *testing.T) {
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
	many := make([]string, catalog.MaxSelectionNames+1)
	for i := range many {
		many[i] = uuid.Must(uuid.NewV7()).String()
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
		{name: "100 ids", query: "ids=" + strings.Join(many[:catalog.MaxSelectionNames], ","), want: http.StatusOK},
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
			checkNames(t, body, tt.wantSelections, tt.wantEvents, away)
		})
	}
}

// namesAnswer is GET /catalog/selections's answer as a test reads it.
type namesAnswer struct {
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

// checkNames fails the test unless body names exactly the selections and the
// matches wanted, each with the names the test wrote; away is the handicap's
// away side, whose parameters differ from the home side's.
func checkNames(t *testing.T, body string, wantSelections, wantEvents []string, away string) {
	t.Helper()
	var got namesAnswer
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Selections) != len(wantSelections) || len(got.Events) != len(wantEvents) {
		t.Fatalf("the answer names %d selections and %d matches, want %v and %v: %s", len(got.Selections), len(got.Events), wantSelections, wantEvents, body)
	}
	for _, id := range wantSelections {
		if got.Selections[id].EventID == "" || got.Selections[id].SelectionKind == "" {
			t.Errorf("the selection %s is named %+v", id, got.Selections[id])
		}
	}
	for _, id := range wantEvents {
		event := got.Events[id]
		if event.Sport != "football" || event.HomeTeam != "Brenmarsh Otters" || event.AwayTeam != "Quillford Herons" || event.StartsAt != "2026-12-13T18:00:00Z" {
			t.Errorf("the match %s is named %+v", id, event)
		}
	}
	if s, has := got.Selections[away]; has && (s.MarketKind != "handicap" || s.MarketParameter != "-1.5" || s.SelectionParameter != "+1.5") {
		t.Errorf("the away side of the handicap is named %+v", s)
	}
}

// writeNames writes the history's names as line-service does, with a time to
// live, as the tests' admin user: BFF may not write them.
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
		if err := admin.Set(ctx, "catalog:event-name:"+id, value, time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for id, name := range selections {
		value, err := proto.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, "catalog:selection:"+id, value, time.Hour).Err(); err != nil {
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
	if err := admin.Set(ctx, "catalog:events", value, 0).Err(); err != nil {
		t.Fatal(err)
	}
	for id, event := range events {
		value, err := proto.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, "catalog:event:"+id, value, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
}

// Redis away: the limit lets every request through and counts it, the
// catalog answers 503, and a bet still reaches wallet-service, because
// taking money does not depend on Redis.
func TestHandler_redisAway(t *testing.T) {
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
	if failures := b.metric(t, "bff_rate_limit_failures_total"); failures != 25 {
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
