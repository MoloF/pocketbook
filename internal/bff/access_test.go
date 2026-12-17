package bff

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// A bet the fake wallet accepts, and the body of POST /bets that asks for
// it.
const betBody = `{"selections":[{"selection_id":"6f0c2a7e-3c1d-4b8a-9f5e-1d2c3b4a5f60","odds":"1.85","odds_version":3}],"stake":"10","currency":"USD"}`

// RM-0007 AC-01: the refusals of access differ. A request without a token
// the service takes gets 401, and none of them makes BFF ask for keys; a
// role without the right gets 403; the 21st request of a player in one
// second gets 429.
func TestRefusalsOfAccessDiffer(t *testing.T) {
	b := newBFF(t, options{})
	readsAtStart := b.jwks.reads.Load()
	_, foreignKey := testKeys(t)

	expired := player(b.now)
	expired.expires = b.now.Add(-time.Second)
	otherAudience := player(b.now)
	otherAudience.audience = "pocketbook-dev"
	foreignSignature := player(b.now)
	foreignSignature.key = foreignKey
	unknownKey := player(b.now)
	unknownKey.key, unknownKey.keyID = foreignKey, "a-key-the-realm-has-not"
	otherIssuer := player(b.now)
	otherIssuer.issuer = "https://keycloak.test/realms/other"
	ofBrandB := player(b.now)
	ofBrandB.brands = map[string]string{"brand-b": brandB}
	twoBrands := player(b.now)
	twoBrands.brands = map[string]string{"brand-a": brandA, "brand-b": brandB}
	noBrand := player(b.now)
	noBrand.brands = nil
	noSubject := player(b.now)
	noSubject.subject = ""

	bet := func(token string) request {
		return request{method: http.MethodPost, path: "/bets", token: token, body: betBody, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}}
	}
	tests := []struct {
		name string
		req  request
		want int
	}{
		{name: "no token", req: bet(""), want: http.StatusUnauthorized},
		{name: "not a bearer token", req: request{method: http.MethodPost, path: "/bets", body: betBody, headers: map[string]string{"Authorization": "Basic cGxheWVyOnB3"}}, want: http.StatusUnauthorized},
		{name: "a token that is no JWT", req: bet("not-a-token"), want: http.StatusUnauthorized},
		{name: "a foreign signature", req: bet(foreignSignature.sign(t)), want: http.StatusUnauthorized},
		{name: "expired", req: bet(expired.sign(t)), want: http.StatusUnauthorized},
		{name: "another audience", req: bet(otherAudience.sign(t)), want: http.StatusUnauthorized},
		{name: "another issuer", req: bet(otherIssuer.sign(t)), want: http.StatusUnauthorized},
		{name: "an unknown key", req: bet(unknownKey.sign(t)), want: http.StatusUnauthorized},
		// Every request of a token without a subject would count against one
		// key of the limit, ratelimit::<second>.
		{name: "no subject", req: bet(noSubject.sign(t)), want: http.StatusUnauthorized},
		{name: "no subject, the catalog", req: request{method: http.MethodGet, path: "/catalog/events", token: noSubject.sign(t)}, want: http.StatusUnauthorized},
		{name: "support places a bet", req: bet(player(b.now).as("support").sign(t)), want: http.StatusForbidden},
		{name: "finance reads a balance", req: request{method: http.MethodGet, path: "/balance", token: player(b.now).as("finance").sign(t)}, want: http.StatusForbidden},
		{name: "no role", req: bet(player(b.now).as().sign(t)), want: http.StatusForbidden},
		{name: "a player without a brand", req: bet(noBrand.sign(t)), want: http.StatusForbidden},
		{name: "a player of two brands", req: bet(twoBrands.sign(t)), want: http.StatusForbidden},
		{name: "a player places a bet", req: bet(player(b.now).sign(t)), want: http.StatusCreated},
		{name: "a player of brand-b places a bet", req: bet(ofBrandB.sign(t)), want: http.StatusCreated},
	}
	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, body := b.do(t, tt.req); got != tt.want {
				t.Errorf("status %d, want %d; body %s", got, tt.want, body)
			}
		})
	}
	if reads := b.jwks.reads.Load(); reads != readsAtStart {
		t.Errorf("BFF read the keys %d times while it served the requests, want none: a token is checked by the keys in memory", reads-readsAtStart)
	}

	t.Run("the 21st request of a player in one second", func(t *testing.T) {
		token := player(b.now).sign(t)
		for i := 1; i <= 21; i++ {
			got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: token})
			want := http.StatusOK
			if i == 21 {
				want = http.StatusTooManyRequests
			}
			if got != want {
				t.Fatalf("request %d: status %d, want %d; body %s", i, got, want, body)
			}
		}
	})
}

// The brand of a request is the brand of its token, never a value the
// client sends: a player of brand-b that names brand-a is refused, and a
// player it names is not read.
func TestTheBrandIsTheOneOfTheToken(t *testing.T) {
	b := newBFF(t, options{})
	ofBrandB := player(b.now)
	ofBrandB.brands = map[string]string{"brand-b": brandB}
	if status, body := b.do(t, request{method: http.MethodGet, path: "/bets?brand_id=" + brandA, token: ofBrandB.sign(t)}); status != http.StatusForbidden {
		t.Fatalf("a player that names a brand: status %d, want 403; body %s", status, body)
	}
	status, body := b.do(t, request{method: http.MethodGet, path: "/bets?player_id=" + uuid.Must(uuid.NewV7()).String(), token: ofBrandB.sign(t)})
	if status != http.StatusOK {
		t.Fatalf("status %d, want 200; body %s", status, body)
	}
	calls := b.wallet.calls()
	got := calls[len(calls)-1].(*walletv1.ListBetsRequest)
	if got.GetBrandId() != brandB || got.GetPlayerId() != ofBrandB.subject {
		t.Errorf("ListBets got brand %s and player %s, want those of the token: %s and %s", got.GetBrandId(), got.GetPlayerId(), brandB, ofBrandB.subject)
	}
}

// The checks run in the order of MEC-BFF: 401, then 403 CSRF for a request
// by the cookie from another site, then 403 for a right, then 429. A request
// that is refused earlier never reaches a later check: a player over its
// limit gets 401 for a bad token, 403 CSRF for a request of another site
// before the check of its right, and 403 for an operation it may not do;
// and the requests refused for CSRF or for a right do not count against its
// limit (DEC-100177).
func TestTheChecksRunInTheirOrder(t *testing.T) {
	b := newBFF(t, options{})
	who := player(b.now)
	token := who.sign(t)
	foreign := map[string]string{"Origin": "http://evil.localhost:8000", csrfHeader: csrfValue}
	byCookie := func(token string) map[string]string {
		return withHeaders(foreign, map[string]string{"Cookie": accessCookie + "=" + token})
	}
	// Twenty-five requests refused for a right and twenty-five refused for
	// CSRF, by the cookie of the player: none counts.
	for i := range 25 {
		if got, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: who.as("finance").sign(t)}); got != http.StatusForbidden {
			t.Fatalf("forbidden request %d: status %d, want 403", i, got)
		}
		if got, body := b.do(t, request{method: http.MethodPost, path: "/realtime/ticket", headers: byCookie(token)}); got != http.StatusForbidden || !strings.Contains(body, `"code":"CSRF"`) {
			t.Fatalf("request %d of another site: status %d, body %s; want 403 CSRF", i, got, body)
		}
	}
	for i := range 20 {
		if got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: token}); got != http.StatusOK {
			t.Fatalf("request %d of the limit: status %d, want 200: refused requests counted against the limit; body %s", i+1, got, body)
		}
	}
	expired := who
	expired.expires = b.now.Add(-time.Second)
	tests := []struct {
		name string
		req  request
		want int
		code string
	}{
		{name: "an expired token of the player", req: request{method: http.MethodGet, path: "/balance", token: expired.sign(t)}, want: http.StatusUnauthorized, code: codeUnauthenticated},
		{name: "an expired cookie from another site", req: request{method: http.MethodPost, path: "/realtime/ticket", headers: byCookie(expired.sign(t))}, want: http.StatusUnauthorized, code: codeUnauthenticated},
		{name: "a cookie without the right from another site", req: request{method: http.MethodPost, path: "/realtime/ticket", headers: byCookie(who.as("finance").sign(t))}, want: http.StatusForbidden, code: codeCSRF},
		{name: "an operation the player may not do", req: request{method: http.MethodGet, path: "/balance", token: who.as("finance").sign(t)}, want: http.StatusForbidden, code: codeForbidden},
		{name: "one more request", req: request{method: http.MethodGet, path: "/balance", token: token}, want: http.StatusTooManyRequests, code: codeRateLimited},
		{name: "one more request by the cookie from another site", req: request{method: http.MethodPost, path: "/realtime/ticket", headers: byCookie(token)}, want: http.StatusForbidden, code: codeCSRF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, body := b.do(t, tt.req); got != tt.want || !strings.Contains(body, `"code":"`+tt.code+`"`) {
				t.Errorf("status %d, body %s; want %d %s", got, body, tt.want, tt.code)
			}
		})
	}
}

// The checks of a route without a token run in the order of MEC-BFF: 403
// CSRF on a route of the session for a request of another site, then 429
// of the limit of the address. A request refused for CSRF does not count
// against the limit of its address (DEC-100177).
func TestTheChecksOfAnOpenRouteRunInTheirOrder(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 3 }})
	knownPlayer(t, b, "the password")
	body := signInBodyOf("ann@example.test", "the password")
	for i := range 10 {
		got, answer := b.do(t, request{method: http.MethodPost, path: "/session", body: body, headers: map[string]string{"Origin": "http://evil.localhost:8000", csrfHeader: csrfValue}})
		if got != http.StatusForbidden || !strings.Contains(answer, `"code":"CSRF"`) {
			t.Fatalf("sign-in %d of another site: status %d, body %s; want 403 CSRF", i+1, got, answer)
		}
	}
	for i := range 3 {
		if got, answer := b.do(t, request{method: http.MethodPost, path: "/session", body: body, headers: fromPage()}); got != http.StatusOK {
			t.Fatalf("sign-in %d from a page within the limit of the address: status %d, body %s; want 200: refusals for CSRF counted against it", i+1, got, answer)
		}
	}
	if got, answer := b.do(t, request{method: http.MethodPost, path: "/session", body: body, headers: fromPage()}); got != http.StatusTooManyRequests {
		t.Errorf("the fourth sign-in from a page in a second: status %d, body %s; want 429", got, answer)
	}
	if got, answer := b.do(t, request{method: http.MethodPost, path: "/session", body: body, headers: map[string]string{"Origin": "http://evil.localhost:8000"}}); got != http.StatusForbidden || !strings.Contains(answer, `"code":"CSRF"`) {
		t.Errorf("a sign-in of another site over the limit of the address: status %d, body %s; want 403 CSRF: the check of the origin comes first", got, answer)
	}
}

// The table "role -> operations" of MEC-BFF for the routes of RM-0007, the
// void of RM-0009, the profile of RM-0010, the session and the back-office
// of stage 11:
// every route with a token, every role, allowed or 403. Every staff role
// reads the bets of its brand (DEC-100173), and every valid token reads
// its session. Root does what the staff does, in the brand its request
// names, and lists the brands; it does nothing a player does.
func TestEveryRoleGetsTheRightsOfItsRow(t *testing.T) {
	b := newBFF(t, options{})
	eventID := uuid.Must(uuid.NewV7()).String()
	staff := []string{"support", "finance", "admin", "root"}
	everyone := append([]string{"player"}, staff...)
	routes := []struct {
		req     request
		allowed []string
		// inBrand: root names its brand on the route.
		inBrand bool
	}{
		{req: request{method: http.MethodGet, path: "/catalog/events"}, allowed: everyone},
		{req: request{method: http.MethodGet, path: "/catalog/events/" + eventID}, allowed: everyone},
		{req: request{method: http.MethodGet, path: "/catalog/selections?ids=" + eventID}, allowed: everyone},
		{req: request{method: http.MethodPost, path: "/bets", body: betBody}, allowed: []string{"player"}},
		{req: request{method: http.MethodGet, path: "/bets"}, allowed: everyone, inBrand: true},
		{req: request{method: http.MethodGet, path: "/bets/" + uuid.Must(uuid.NewV7()).String()}, allowed: everyone, inBrand: true},
		{req: request{method: http.MethodGet, path: "/balance"}, allowed: []string{"player"}},
		{req: request{method: http.MethodPost, path: "/deposits", body: `{"amount":"300","currency":"USD"}`}, allowed: []string{"player"}},
		{req: request{method: http.MethodPost, path: "/realtime/ticket"}, allowed: []string{"player"}},
		{req: request{method: http.MethodPost, path: "/admin/bets/" + uuid.Must(uuid.NewV7()).String() + "/void"}, allowed: []string{"finance", "admin", "root"}, inBrand: true},
		// RM-0010: a player and its own profile; staff, support included,
		// gets 403 on every route of /me.
		{req: request{method: http.MethodGet, path: "/me"}, allowed: []string{"player"}},
		{req: request{method: http.MethodDelete, path: "/me"}, allowed: []string{"player"}},
		{req: request{method: http.MethodPut, path: "/me/limits", body: `{"daily_stake":"150"}`}, allowed: []string{"player"}},
		{req: request{method: http.MethodPost, path: "/me/kyc", body: `{"document_number":"A1"}`}, allowed: []string{"player"}},
		{req: request{method: http.MethodGet, path: "/session"}, allowed: everyone},
		// Stage 11, the back-office (DEC-100173): the staff reads, finance
		// and admin settle by hand, admin alone edits the brand; a player
		// reads the entries of its own bets.
		{req: request{method: http.MethodPost, path: "/admin/bets/" + uuid.Must(uuid.NewV7()).String() + "/settle", body: `{"outcome":"win"}`}, allowed: []string{"finance", "admin", "root"}, inBrand: true},
		{req: request{method: http.MethodGet, path: "/entries?bet_id=" + uuid.Must(uuid.NewV7()).String()}, allowed: everyone, inBrand: true},
		{req: request{method: http.MethodGet, path: "/admin/players"}, allowed: staff, inBrand: true},
		{req: request{method: http.MethodPost, path: "/admin/players/search", body: `{"email":"a@example.test"}`}, allowed: staff, inBrand: true},
		{req: request{method: http.MethodGet, path: "/admin/brand"}, allowed: staff, inBrand: true},
		{req: request{method: http.MethodPut, path: "/admin/brand", body: `{"name":"Brand A"}`}, allowed: []string{"admin", "root"}, inBrand: true},
		{req: request{method: http.MethodGet, path: "/admin/brands"}, allowed: []string{"root"}},
	}
	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: &walletv1.Brand{BrandId: brandB, Version: 1}}, nil)
	for _, route := range routes {
		for _, role := range everyone {
			t.Run(fmt.Sprintf("%s %s as %s", route.req.method, route.req.path, role), func(t *testing.T) {
				req := route.req
				req.token = player(b.now).as(role).sign(t)
				if role == "root" {
					req.token = root(b.now).sign(t)
					if route.inBrand {
						req.path = inBrand(req.path, brandB)
					}
				}
				req.headers = map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}
				got, body := b.do(t, req)
				mayDo := slices.Contains(route.allowed, role)
				// The event of the catalog does not exist: 404 is an
				// answer of a request that was let through.
				switch {
				case mayDo && (got == http.StatusForbidden || got == http.StatusUnauthorized || got == http.StatusTooManyRequests):
					t.Errorf("status %d, want the request let through; body %s", got, body)
				case !mayDo && got != http.StatusForbidden:
					t.Errorf("status %d, want 403; body %s", got, body)
				}
			})
		}
	}
}

// RM-0007 AC-03: POST /realtime/ticket issues a ticket for the player and
// the brand of the token, valid for 30 seconds.
func TestATicketNamesThePlayerAndTheBrandOfTheToken(t *testing.T) {
	b := newBFF(t, options{})
	who := player(b.now)
	status, body := b.do(t, request{method: http.MethodPost, path: "/realtime/ticket", token: who.sign(t)})
	if status != http.StatusOK {
		t.Fatalf("status %d, want 200; body %s", status, body)
	}
	var answer ticketAnswer
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		t.Fatal(err)
	}
	signer, err := ticket.NewSigner([]byte(testTicket))
	if err != nil {
		t.Fatal(err)
	}
	claims, err := signer.Verify(answer.Ticket, b.now.Add(29*time.Second))
	if err != nil {
		t.Fatalf("the ticket is not taken 29 s later: %v", err)
	}
	if claims.PlayerID != who.subject || claims.BrandID != brandA {
		t.Errorf("the ticket names player %s of brand %s, want %s of %s", claims.PlayerID, claims.BrandID, who.subject, brandA)
	}
	if !claims.SessionExpires.Equal(who.expires.Truncate(time.Second)) {
		t.Errorf("the session of the ticket ends %s, want the end of the token, %s", claims.SessionExpires, who.expires)
	}
	if _, err := signer.Verify(answer.Ticket, b.now.Add(30*time.Second)); err == nil {
		t.Error("the ticket is taken 30 s later, want it expired")
	}
}
