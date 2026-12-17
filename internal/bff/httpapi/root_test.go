package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// Root is the staff of every brand: its token has the role root alone and
// no organization, and each request of a brand operation names its brand in
// brand_id.

// root returns a token of root, valid at now.
func root(now time.Time) tokenOf {
	return tokenOf{subject: "root", roles: []string{"root"}, expires: now.Add(5 * time.Minute)}
}

// brandRoute is a route root serves in the brand its request names, and
// the call it makes there.
type brandRoute struct {
	method, path, body string
	call               proto.Message
}

func brandRoutes() []brandRoute {
	bet := uuid.Must(uuid.NewV7()).String()
	return []brandRoute{
		{method: http.MethodGet, path: "/bets", call: &walletv1.ListBetsRequest{}},
		{method: http.MethodGet, path: "/bets/" + bet, call: &walletv1.GetBetRequest{}},
		{method: http.MethodGet, path: "/entries?bet_id=" + bet, call: &walletv1.ListEntriesRequest{}},
		{method: http.MethodPost, path: "/admin/bets/" + bet + "/void", call: &walletv1.VoidBetRequest{}},
		{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", body: `{"outcome":"win"}`, call: &walletv1.SettleBetManuallyRequest{}},
		{method: http.MethodGet, path: "/admin/players", call: &playerv1.ListPlayersRequest{}},
		{method: http.MethodPost, path: "/admin/players/search", body: `{"email":"a@example.test"}`, call: &playerv1.FindPlayerRequest{}},
		{method: http.MethodGet, path: "/admin/brand", call: &walletv1.GetBrandRequest{}},
		{method: http.MethodPut, path: "/admin/brand", body: `{"name":"Brand B"}`, call: &walletv1.UpdateBrandRequest{}},
	}
}

// inBrand adds the brand to the query of path.
func inBrand(path, brandID string) string {
	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}
	return path + separator + brandParam + "=" + brandID
}

// withBrand makes the fake wallet know brandID: settings at version 1.
func withBrand(b *testBFF, brandID string) {
	b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: &walletv1.Brand{BrandId: brandID, Name: "Brand B", Version: 1}}, nil)
}

// callsSince returns what calls the services got since: wallet-service's, then
// player-service's.
func callsSince(b *testBFF) func() []proto.Message {
	wallet, players := len(b.wallet.calls()), len(b.player.calls())
	return func() []proto.Message {
		return append(b.wallet.calls()[wallet:], b.player.calls()[players:]...)
	}
}

// brandOfCall is the brand_id a service request starts with.
func brandOfCall(m proto.Message) string {
	r := m.ProtoReflect()
	return r.Get(r.Descriptor().Fields().ByName("brand_id")).String()
}

// A token is root only when root is its one known role and it has no
// organization; otherwise root is dropped from it.
func TestAuthenticate_root(t *testing.T) {
	b := newBFF(t, options{})
	ofA, ofAAndB := map[string]string{"brand-a": brandA}, map[string]string{"brand-a": brandA, "brand-b": brandB}
	for _, tt := range []struct {
		name  string
		who   tokenOf
		roles []string
		brand string
	}{
		{name: "root", who: root(b.now), roles: []string{"root"}},
		{name: "root with roles BFF does not know", who: root(b.now).as("root", "offline_access"), roles: []string{"root"}},
		{name: "root with an empty organization claim", who: root(b.now).in(map[string]string{}), roles: []string{"root"}},
		{name: "root and a player", who: root(b.now).as("root", "player").in(ofA), roles: []string{"player"}, brand: brandA},
		{name: "root and a player without a brand", who: root(b.now).as("player", "root"), roles: []string{"player"}},
		{name: "root and support", who: root(b.now).as("root", "support"), roles: []string{"support"}},
		{name: "root of a brand", who: root(b.now).in(ofA), roles: []string{}, brand: brandA},
		{name: "root of two brands", who: root(b.now).in(ofAAndB), roles: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			status, body := b.do(t, request{method: http.MethodGet, path: "/session", token: tt.who.sign(t)})
			var view sessionView
			if err := json.Unmarshal([]byte(body), &view); err != nil || status != http.StatusOK {
				t.Fatalf("GET /session: status %d, body %s", status, body)
			}
			if fmt.Sprint(view.Roles) != fmt.Sprint(tt.roles) || view.BrandID != tt.brand {
				t.Errorf("the session has the roles %v and the brand %q, want %v and %q", view.Roles, view.BrandID, tt.roles, tt.brand)
			}
		})
	}

	// Root mixed with a player is that player: its own bets, in its brand.
	mixed := root(b.now).as("root", "player").in(ofA)
	withBrand(b, brandB)
	if status, body := b.do(t, request{method: http.MethodGet, path: inBrand("/bets", brandB), token: mixed.sign(t)}); status != http.StatusForbidden {
		t.Errorf("root and a player naming brand-b: status %d, want 403; body %s", status, body)
	}
	if status, body := b.do(t, request{method: http.MethodGet, path: "/bets", token: mixed.sign(t)}); status != http.StatusOK {
		t.Fatalf("root and a player: status %d, want 200; body %s", status, body)
	}
	calls := b.wallet.calls()
	if got := calls[len(calls)-1].(*walletv1.ListBetsRequest); got.GetBrandId() != brandA || got.GetPlayerId() != mixed.subject {
		t.Errorf("ListBets got brand %s and player %s, want brand-a and the player %s", got.GetBrandId(), got.GetPlayerId(), mixed.subject)
	}
}

// Root names its brand on every brand operation: no UUID there is 400 and a
// brand without settings 404, before the operation's call; a wallet that
// fails answers as for any call.
func TestRootBrand(t *testing.T) {
	b := newBFF(t, options{})
	token := root(b.now).sign(t)
	getBrandB := []string{"GetBrandRequest " + brandB}
	for _, tt := range []struct {
		name  string
		path  string
		brand *walletv1.Brand
		err   error
		want  int
		// asked are the calls of the wallet, each with its brand.
		asked []string
	}{
		{name: "no brand", path: "/bets", want: http.StatusBadRequest},
		{name: "a brand that is no UUID", path: inBrand("/bets", "brand-b"), want: http.StatusBadRequest},
		{name: "an empty brand", path: inBrand("/bets", ""), want: http.StatusBadRequest},
		{name: "a brand without settings", path: inBrand("/bets", brandB), brand: &walletv1.Brand{BrandId: brandB}, want: http.StatusNotFound, asked: getBrandB},
		{name: "a wallet that is down", path: inBrand("/bets", brandB), err: status.Error(codes.Unavailable, "down"), want: http.StatusServiceUnavailable, asked: getBrandB},
		{name: "a wallet too slow", path: inBrand("/bets", brandB), err: status.Error(codes.DeadlineExceeded, "slow"), want: http.StatusGatewayTimeout, asked: getBrandB},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: tt.brand}, tt.err)
			since := callsSince(b)
			if got, body := b.do(t, request{method: http.MethodGet, path: tt.path, token: token}); got != tt.want {
				t.Fatalf("status %d, want %d; body %s", got, tt.want, body)
			}
			var asked []string
			for _, call := range since() {
				asked = append(asked, string(proto.MessageName(call).Name())+" "+brandOfCall(call))
			}
			if !slices.Equal(asked, tt.asked) {
				t.Errorf("the services got %v, want %v", asked, tt.asked)
			}
		})
	}

}

// Root is served in the brand it names: the brand, canonical, reaches every
// call of the operation, and a search names root to the journal.
func TestRootBrand_served(t *testing.T) {
	b := newBFF(t, options{})
	token := root(b.now).sign(t)
	withBrand(b, brandB)
	for _, route := range brandRoutes() {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			since := callsSince(b)
			got, body := b.do(t, request{method: route.method, path: inBrand(route.path, strings.ToUpper(brandB)), token: token, body: route.body})
			if got == http.StatusForbidden || got == http.StatusBadRequest || got == http.StatusNotFound {
				t.Fatalf("status %d, want root served in brand-b; body %s", got, body)
			}
			calls := since()
			if len(calls) == 0 || proto.MessageName(calls[len(calls)-1]) != proto.MessageName(route.call) {
				t.Fatalf("the services got %v, want GetBrand, then a %s", calls, proto.MessageName(route.call))
			}
			for _, call := range calls {
				if brandOfCall(call) != brandB {
					t.Errorf("%s got the brand %q, want brand-b as a canonical UUID", proto.MessageName(call), brandOfCall(call))
				}
			}
			if search, isSearch := calls[len(calls)-1].(*playerv1.FindPlayerRequest); isSearch && (search.GetActorRole() != "root" || search.GetActorId() != "root") {
				t.Errorf("FindPlayer names %s as %s to the journal, want root as root", search.GetActorId(), search.GetActorRole())
			}
		})
	}
}

// Root reads its brand's settings once: the brand check's GetBrand is the
// answer of GET /admin/brand.
func TestRootBrand_readOnce(t *testing.T) {
	b := newBFF(t, options{})
	withBrand(b, brandB)
	since := callsSince(b)
	got, body := b.do(t, request{method: http.MethodGet, path: inBrand("/admin/brand", brandB), token: root(b.now).sign(t)})
	var brand map[string]any
	if err := json.Unmarshal([]byte(body), &brand); err != nil || got != http.StatusOK || brand["name"] != "Brand B" {
		t.Fatalf("status %d, body %s; want 200 and Brand B", got, body)
	}
	if calls := since(); len(calls) != 1 {
		t.Errorf("the services got %v, want GetBrand once", calls)
	}
}

// A token that is not root and names a brand gets 403 on every brand
// operation, its own brand too: before any call, and before its limit counts
// the request.
func TestGuard_onlyRootNamesBrand(t *testing.T) {
	b := newBFF(t, options{})
	withBrand(b, brandB)
	since := callsSince(b)
	for _, role := range []string{"player", "support", "finance", "admin"} {
		t.Run(role, func(t *testing.T) {
			token := player(b.now).as(role).sign(t)
			for _, route := range brandRoutes() {
				for _, brand := range []string{brandA, brandB} {
					if got, body := b.do(t, request{method: route.method, path: inBrand(route.path, brand), token: token, body: route.body}); got != http.StatusForbidden {
						t.Errorf("%s %s naming %s: status %d, want 403; body %s", route.method, route.path, brand, got, body)
					}
				}
			}
			for i := 1; i <= 21; i++ {
				want := http.StatusOK
				if i == 21 {
					want = http.StatusTooManyRequests
				}
				if got, _ := b.do(t, request{method: http.MethodGet, path: "/session", token: token}); got != want {
					t.Fatalf("request %d after the refusals: status %d, want %d: a refusal counted against the limit", i, got, want)
				}
			}
		})
	}
	if calls := since(); len(calls) != 0 {
		t.Errorf("the services got %v, want no call", calls)
	}
}

// GET /admin/brands is root's alone: the page of the wallet's brands, with
// the query's size and token, and stored nowhere on the way.
func TestListBrands(t *testing.T) {
	b := newBFF(t, options{})
	b.wallet.answer("ListBrands", &walletv1.ListBrandsResponse{
		Brands:        []*walletv1.BrandSummary{{BrandId: brandA, Name: "Brand A", Domain: "brand-a.localhost"}},
		NextPageToken: "next",
	}, nil)
	got := b.browse(t, request{method: http.MethodGet, path: "/admin/brands?page_size=100&page_token=p2"}, accessCookieOf(root(b.now).sign(t)))
	var body map[string]any
	_ = json.Unmarshal([]byte(got.body), &body)
	want := map[string]any{"brands": []any{map[string]any{"brand_id": brandA, "name": "Brand A", "domain": "brand-a.localhost"}}, "next_page_token": "next"}
	if got.status != http.StatusOK || fmt.Sprint(body) != fmt.Sprint(want) || got.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("status %d, Cache-Control %q, body %s; want 200, no-store and %v", got.status, got.header.Get("Cache-Control"), got.body, want)
	}
	calls := b.wallet.calls()
	if list := calls[len(calls)-1].(*walletv1.ListBrandsRequest); list.GetPageSize() != 100 || list.GetPageToken() != "p2" || list.GetBrandId() != "" {
		t.Errorf("ListBrands got %v, want the page of the query and no brand", list)
	}
}

// A request root makes in a brand leaves one INFO line: the route, the
// operation, the brand, the subject and the status, and no body, token or
// path. No other request leaves one.
func TestServeRoot_log(t *testing.T) {
	b := newBFF(t, options{})
	withBrand(b, brandB)
	b.wallet.answer("VoidBet", nil, status.Error(codes.NotFound, "no such bet"))
	token := root(b.now).sign(t)
	bet := uuid.Must(uuid.NewV7()).String()
	b.do(t, request{method: http.MethodPost, path: inBrand("/admin/bets/"+bet+"/void", brandB), token: token})
	b.do(t, request{method: http.MethodGet, path: "/bets", token: token})
	b.do(t, request{method: http.MethodGet, path: "/admin/brands", token: token})
	b.do(t, request{method: http.MethodGet, path: "/bets", token: player(b.now).as("support").sign(t)})

	var lines []map[string]any
	for line := range strings.Lines(b.logs.String()) {
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) == nil && entry["msg"] == "root request" {
			lines = append(lines, entry)
		}
	}
	if len(lines) != 1 {
		t.Fatalf("the log has %d lines of root, want the one of the void: %s", len(lines), b.logs.String())
	}
	want := map[string]any{"level": "INFO", "route": "POST /admin/bets/{id}/void", "operation": "void a bet", "brand_id": brandB, "sub": "root", "status": float64(http.StatusNotFound)}
	for key, value := range want {
		if lines[0][key] != value {
			t.Errorf("the line has %s %v, want %v: %v", key, lines[0][key], value, lines[0])
		}
	}
	for _, secret := range []string{token, bet} {
		if strings.Contains(fmt.Sprint(lines[0]), secret) {
			t.Errorf("the line of root holds %.40q: %v", secret, lines[0])
		}
	}
}
