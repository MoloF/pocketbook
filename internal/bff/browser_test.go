package bff

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// answer is an answer of BFF as a test of the browser reads it: the status,
// the body, the headers and the cookies it sets, by name.
type answer struct {
	status  int
	body    string
	header  http.Header
	cookies map[string]*http.Cookie
	// ended is how many sessions the fake realm ended while the request
	// was served, for a test that counts them.
	ended int
}

// browse sends the request with the cookies, as a browser would, and
// follows no redirect.
func (b *testBFF) browse(t testing.TB, r request, cookies ...*http.Cookie) answer {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), r.method, b.URL+r.path, strings.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	for name, value := range r.headers {
		req.Header.Set(name, value)
	}
	for _, cookie := range cookies {
		req.AddCookie(cookie)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	set := map[string]*http.Cookie{}
	for _, cookie := range response.Cookies() {
		set[cookie.Name] = cookie
	}
	return answer{status: response.StatusCode, body: string(body), header: response.Header, cookies: set}
}

// fromPage are the headers a page of brand A sends with every request.
func fromPage() map[string]string {
	return map[string]string{"Origin": brandAOrigin, csrfHeader: csrfValue}
}

// withHeaders adds headers to those of a page.
func withHeaders(base map[string]string, more map[string]string) map[string]string {
	all := map[string]string{}
	for name, value := range base {
		all[name] = value
	}
	for name, value := range more {
		all[name] = value
	}
	return all
}

// accessCookieOf and refreshCookieOf are the cookies of a session, as the
// browser sends them back.
func accessCookieOf(token string) *http.Cookie {
	return &http.Cookie{Name: accessCookie, Value: token}
}

func refreshCookieOf(token string) *http.Cookie {
	return &http.Cookie{Name: refreshCookie, Value: token}
}

// AC-100003: BFF sets the cookies of a session with the attributes of
// MEC-WEB, each for the lifetime of its token: the access token for every
// path, the refresh token for the routes of the session only; HttpOnly,
// Secure and SameSite=Strict, so that no script and no other site reaches
// them. POST /session, POST /session/refresh and the callback of the staff
// set them the same way; DELETE /session and a refresh the realm refuses
// clear them.
func TestTheCookiesOfASessionHaveTheirAttributes(t *testing.T) {
	b := newBFF(t, options{})
	playerID := knownPlayer(t, b, "the password")
	opened := b.browse(t, request{method: http.MethodPost, path: "/session", body: signInBodyOf("ann@example.test", "the password"), headers: fromPage()})
	if opened.status != http.StatusOK {
		t.Fatalf("POST /session: status %d, body %s; want 200", opened.status, opened.body)
	}
	renewed := b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
	if renewed.status != http.StatusOK {
		t.Fatalf("POST /session/refresh: status %d, body %s; want 200", renewed.status, renewed.body)
	}
	staff := b.staffSignIn(t, player(b.now).as("support"))
	if staff.status != http.StatusFound {
		t.Fatalf("GET /staff/callback of a member of the staff: status %d, body %s; want 302", staff.status, staff.body)
	}

	type want struct {
		name, value, path string
		maxAge            int
	}
	for _, tt := range []struct {
		name string
		got  answer
		want []want
	}{
		{name: "POST /session", got: opened, want: []want{
			{name: accessCookie, value: "token-of-" + playerID, path: "/", maxAge: 300},
			{name: refreshCookie, value: "refresh-of-" + playerID, path: "/api/session", maxAge: 2592000},
		}},
		{name: "POST /session/refresh", got: renewed, want: []want{
			{name: accessCookie, value: "token-of-" + playerID, path: "/", maxAge: 300},
			{name: refreshCookie, value: "refresh-of-" + playerID, path: "/api/session", maxAge: 2592000},
		}},
		{name: "GET /staff/callback", got: staff, want: []want{
			{name: accessCookie, value: staff.cookies[accessCookie].Value, path: "/", maxAge: 1800},
			{name: refreshCookie, value: "refresh-of-the-staff", path: "/api/session", maxAge: 36000},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, w := range tt.want {
				cookie := tt.got.cookies[w.name]
				if cookie == nil {
					t.Fatalf("no cookie %s among %v", w.name, tt.got.header.Values("Set-Cookie"))
				}
				if cookie.Value == "" || cookie.Value != w.value || cookie.Path != w.path || cookie.MaxAge != w.maxAge ||
					!cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode || cookie.Domain != "" {
					t.Errorf("Set-Cookie %q, want %s with its token, Path=%s, Max-Age=%d, HttpOnly, Secure, SameSite=Strict and no Domain", cookie.Raw, w.name, w.path, w.maxAge)
				}
			}
		})
	}

	closed := b.browse(t, request{method: http.MethodDelete, path: "/session", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
	refused := b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
	if closed.status != http.StatusNoContent || refused.status != http.StatusUnauthorized {
		t.Fatalf("DELETE /session: %d, then a refresh by its token: %d; want 204 and 401", closed.status, refused.status)
	}
	for name, got := range map[string]answer{"DELETE /session": closed, "a refresh the realm refuses": refused} {
		for _, cookie := range []string{accessCookie, refreshCookie} {
			if c := got.cookies[cookie]; c == nil || c.MaxAge != -1 || c.Value != "" {
				t.Errorf("%s: Set-Cookie of %s is %v, want it cleared with Max-Age=0", name, cookie, got.header.Values("Set-Cookie"))
			}
		}
	}
	if ended := b.accounts.endedSessions(); !slices.Equal(ended, []string{"refresh-of-" + playerID}) {
		t.Errorf("the realm ended the sessions %v, want the one of the refresh cookie", ended)
	}
}

// AC-100003: no token reaches a body a script reads. The routes of the
// session answer the lifetimes of the tokens, the session that is open, a
// redirect, or nothing; the tokens go to the cookies alone.
func TestNoSessionAnswerCarriesAToken(t *testing.T) {
	b := newBFF(t, options{})
	playerID := knownPlayer(t, b, "the password")
	staffToken := player(b.now).as("finance")
	tests := []struct {
		name string
		send func() answer
		want int
	}{
		{name: "POST /session", want: http.StatusOK, send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session", body: signInBodyOf("ann@example.test", "the password"), headers: fromPage()})
		}},
		{name: "POST /session/refresh", want: http.StatusOK, send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
		}},
		{name: "GET /session", want: http.StatusOK, send: func() answer {
			return b.browse(t, request{method: http.MethodGet, path: "/session"}, accessCookieOf(player(b.now).sign(t)))
		}},
		{name: "GET /staff/callback", want: http.StatusFound, send: func() answer { return b.staffSignIn(t, staffToken) }},
		{name: "DELETE /session", want: http.StatusNoContent, send: func() answer {
			return b.browse(t, request{method: http.MethodDelete, path: "/session", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.send()
			if got.status != tt.want {
				t.Fatalf("status %d, body %s; want %d", got.status, got.body, tt.want)
			}
			tokens := []string{"access_token", "refresh_token", "id_token", "token-of-", "refresh-of-", "eyJ"}
			for _, cookie := range got.cookies {
				if cookie.Value != "" {
					tokens = append(tokens, cookie.Value)
				}
			}
			for _, token := range tokens {
				if strings.Contains(got.body, token) {
					t.Errorf("the body %s holds %.40q: a token is for the cookies alone", got.body, token)
				}
			}
		})
	}
}

// AC-100003, MEC-WEB: a request whose token comes from the cookie, but GET
// and HEAD, and every request of the routes of the session, passes only
// from a page of the site: its Origin one of BFF_WEB_ORIGINS and the header
// X-Pocketbook-Request: 1. The Origin is one of them as a browser writes it,
// whole: another port or scheme, a host that only begins with one, upper
// case, a path or the origin null is none. Else it is 403 CSRF, and no
// service and no realm is called: no bet is placed. A request with the
// header Authorization and the routes without a token that k6 calls need no
// check.
func TestTheOriginOfACookieRequestIsChecked(t *testing.T) {
	b := newBFF(t, options{})
	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	playerID := knownPlayer(t, b, "the password")
	token := player(b.now).sign(t)
	cookie := accessCookieOf(token)
	foreign := map[string]string{"Origin": "http://evil.localhost:8000", csrfHeader: csrfValue}
	noHeader := map[string]string{"Origin": brandAOrigin}
	wrongHeader := map[string]string{"Origin": brandAOrigin, csrfHeader: "true"}
	noOrigin := map[string]string{csrfHeader: csrfValue}
	// fromOrigin is the header of the pages with the Origin value: only an
	// origin of BFF_WEB_ORIGINS, as the browser writes it, passes.
	fromOrigin := func(value string) map[string]string {
		return map[string]string{"Origin": value, csrfHeader: csrfValue}
	}
	key := func() map[string]string {
		return map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}
	}
	bet := func(headers map[string]string, cookies ...*http.Cookie) func() answer {
		return func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/bets", body: betBody, headers: withHeaders(headers, key())}, cookies...)
		}
	}
	signIn := `{"brand_id":"` + brandA + `","email":"ann@example.test","password":"the password"}`

	tests := []struct {
		name string
		send func() answer
		// csrf: the request is refused 403 CSRF; else it passes the check.
		csrf bool
	}{
		{name: "a bet by the cookie from a page", send: bet(fromPage(), cookie)},
		{name: "a bet by the cookie from another site", send: bet(foreign, cookie), csrf: true},
		{name: "a bet by the cookie without the header", send: bet(noHeader, cookie), csrf: true},
		{name: "a bet by the cookie with another value of the header", send: bet(wrongHeader, cookie), csrf: true},
		{name: "a bet by the cookie without Origin", send: bet(noOrigin, cookie), csrf: true},
		{name: "a bet by the cookie from the back-office, the other origin of the list", send: bet(fromOrigin(backOfficeOrigin), cookie)},
		{name: "a bet by the cookie from a host that begins with an origin", send: bet(fromOrigin(brandAOrigin+".evil.test"), cookie), csrf: true},
		{name: "a bet by the cookie from another port of an origin", send: bet(fromOrigin("http://brand-a.localhost:8001"), cookie), csrf: true},
		{name: "a bet by the cookie from an origin without its port", send: bet(fromOrigin("http://brand-a.localhost"), cookie), csrf: true},
		{name: "a bet by the cookie from an origin of another scheme", send: bet(fromOrigin("https://brand-a.localhost:8000"), cookie), csrf: true},
		{name: "a bet by the cookie from the origin null", send: bet(fromOrigin("null"), cookie), csrf: true},
		{name: "a bet by the cookie from an origin in upper case", send: bet(fromOrigin(strings.ToUpper(brandAOrigin)), cookie), csrf: true},
		{name: "a bet by the cookie from an origin with a path", send: bet(fromOrigin(brandAOrigin+"/"), cookie), csrf: true},
		{name: "an erasure by the cookie from another port of an origin", send: func() answer {
			return b.browse(t, request{method: http.MethodDelete, path: "/me", headers: fromOrigin("http://brand-a.localhost:8001")}, cookie)
		}, csrf: true},
		{name: "a sign-in of the browser from the origin null", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session", body: signIn, headers: fromOrigin("null")})
		}, csrf: true},
		{name: "a bet by the header Authorization from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/bets", body: betBody, token: token, headers: withHeaders(foreign, key())})
		}},
		{name: "a bet by the header Authorization beside a cookie", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/bets", body: betBody, token: token, headers: key()}, cookie)
		}},
		{name: "a ticket by the cookie without the header", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/realtime/ticket", headers: noHeader}, cookie)
		}, csrf: true},
		{name: "new limits by the cookie from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodPut, path: "/me/limits", body: `{"daily_stake":"5"}`, headers: foreign}, cookie)
		}, csrf: true},
		{name: "an erasure by the cookie without Origin", send: func() answer {
			return b.browse(t, request{method: http.MethodDelete, path: "/me", headers: noOrigin}, cookie)
		}, csrf: true},
		{name: "the bets read by the cookie from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodGet, path: "/bets", headers: foreign}, cookie)
		}},
		{name: "the balance read by HEAD from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodHead, path: "/balance"}, cookie)
		}},
		{name: "the session read by the cookie", send: func() answer {
			return b.browse(t, request{method: http.MethodGet, path: "/session"}, cookie)
		}},
		{name: "a sign-in of the browser from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session", body: signIn, headers: foreign})
		}, csrf: true},
		{name: "a sign-in of the browser without the header", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session", body: signIn, headers: noHeader})
		}, csrf: true},
		{name: "a sign-in of the browser with Authorization from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session", body: signIn, token: token, headers: foreign})
		}, csrf: true},
		{name: "a refresh of the session without Origin", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: noOrigin}, refreshCookieOf("refresh-of-"+playerID))
		}, csrf: true},
		{name: "the end of the session from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodDelete, path: "/session", headers: foreign}, refreshCookieOf("refresh-of-"+playerID))
		}, csrf: true},
		{name: "a sign-in of k6 from no page", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/signin", body: signIn})
		}},
		{name: "a ticket of a guest from no page", send: func() answer {
			return b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"` + brandA + `"}`})
		}},
		{name: "the catalog without a token from another site", send: func() answer {
			return b.browse(t, request{method: http.MethodGet, path: "/catalog/events", headers: foreign})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bets, attempts, ended := len(b.wallet.calls()), len(b.accounts.signInAttempts()), len(b.accounts.endedSessions())
			got := tt.send()
			refused := got.status == http.StatusForbidden && strings.Contains(got.body, `"code":"CSRF"`)
			if tt.csrf != refused {
				t.Fatalf("status %d, body %s; want refused with 403 CSRF: %t", got.status, got.body, tt.csrf)
			}
			if !tt.csrf && got.status >= http.StatusBadRequest && got.status != http.StatusUnauthorized {
				t.Fatalf("status %d, body %s; want the request served", got.status, got.body)
			}
			if tt.csrf && (len(b.wallet.calls()) != bets || len(b.accounts.signInAttempts()) != attempts || len(b.accounts.endedSessions()) != ended) {
				t.Errorf("a request refused for CSRF reached a service or the realm: no bet is placed and no session changes")
			}
		})
	}
}

// DEC-100172: the catalog takes a token or none. With one, from the header
// or the cookie, it takes the checks of a token: the places of
// BFF_MAX_IN_FLIGHT, the token itself, and the limit of its player, as k6
// reads it. Without, those of an open route: the places of
// BFF_OPEN_MAX_IN_FLIGHT and the limit of the address. A token that is not
// valid is 401, never a guest.
func TestTheCatalogTakesTheChecksOfItsToken(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) {
		c.MaxInFlight, c.OpenMaxInFlight = 1, 1
		c.IPRateLimitPerSecond, c.RateLimitPerSecond = 2, 3
	}})
	expired := player(b.now)
	expired.expires = b.now.Add(-time.Second)
	token := player(b.now).sign(t)
	catalog := func(r request, cookies ...*http.Cookie) int {
		r.method, r.path = http.MethodGet, "/catalog/events"
		return b.browse(t, r, cookies...).status
	}

	if got := catalog(request{token: expired.sign(t)}); got != http.StatusUnauthorized {
		t.Errorf("the catalog with an expired token: status %d, want 401", got)
	}
	if got := catalog(request{}, accessCookieOf(expired.sign(t))); got != http.StatusUnauthorized {
		t.Errorf("the catalog with an expired cookie: status %d, want 401", got)
	}
	if got := catalog(request{headers: map[string]string{"Authorization": "Basic cGxheWVyOnB3"}}); got != http.StatusUnauthorized {
		t.Errorf("the catalog with a header that is no bearer token: status %d, want 401", got)
	}

	// The places: each kind waits on its own.
	b.api.inFlight <- struct{}{}
	if got := catalog(request{token: token}); got != http.StatusServiceUnavailable {
		t.Errorf("the catalog with a token while the places of the tokens are taken: status %d, want 503", got)
	}
	if got := catalog(request{}); got != http.StatusOK {
		t.Errorf("the catalog without a token while the places of the tokens are taken: status %d, want 200", got)
	}
	<-b.api.inFlight
	b.api.openInFlight <- struct{}{}
	if got := catalog(request{}); got != http.StatusServiceUnavailable {
		t.Errorf("the catalog without a token while the open places are taken: status %d, want 503", got)
	}
	if got := catalog(request{}, accessCookieOf(token)); got != http.StatusOK {
		t.Errorf("the catalog with a cookie while the open places are taken: status %d, want 200", got)
	}
	<-b.api.openInFlight

	// The limits: the address counts the guests, the player its token. The
	// two requests above count for each.
	if got := catalog(request{}); got != http.StatusOK {
		t.Errorf("the second request of the address: status %d, want 200", got)
	}
	if got := catalog(request{}); got != http.StatusTooManyRequests {
		t.Errorf("the third request of the address in a second: status %d, want 429", got)
	}
	for i := 2; i <= 3; i++ {
		if got := catalog(request{token: token}); got != http.StatusOK {
			t.Errorf("request %d of the player beside the guests of its address: status %d, want 200", i, got)
		}
	}
	if got := catalog(request{token: token}); got != http.StatusTooManyRequests {
		t.Errorf("the fourth request of the player in a second: status %d, want 429", got)
	}
}

// AC-100004: behind a trusted proxy the limit of an address counts the
// client the proxy names, the right-most address of X-Forwarded-For that is
// no trusted proxy; two clients behind one proxy have a limit each. A
// connection that is no trusted proxy counts by its own address, whatever
// header it sends.
func TestTheLimitOfAnAddressCountsTheClientOfATrustedProxy(t *testing.T) {
	limited := func(trusted []string) *testBFF {
		return newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond, c.TrustedProxies = 1, trusted }})
	}
	catalog := func(b *testBFF, forwarded string) int {
		return b.browse(t, request{method: http.MethodGet, path: "/catalog/events", headers: map[string]string{forwardedFor: forwarded}}).status
	}

	behind := limited([]string{"127.0.0.1/32", "::1/128"})
	if a, c := catalog(behind, "203.0.113.7"), catalog(behind, "198.51.100.9"); a != http.StatusOK || c != http.StatusOK {
		t.Errorf("two clients behind the trusted proxy: %d and %d, want 200 each", a, c)
	}
	if got := catalog(behind, "203.0.113.7"); got != http.StatusTooManyRequests {
		t.Errorf("the second request of a client behind the trusted proxy: %d, want 429", got)
	}

	direct := limited([]string{"192.0.2.1"})
	if a, c := catalog(direct, "203.0.113.7"), catalog(direct, "198.51.100.9"); a != http.StatusOK || c != http.StatusTooManyRequests {
		t.Errorf("two headers from a connection that is no trusted proxy: %d and %d, want 200 and 429: one address, one limit", a, c)
	}
}

// AC-100004: the address of a request, by the connection and the header,
// for every shape the header takes.
func TestTheClientAddressOfARequest(t *testing.T) {
	trusted, err := parseTrustedProxies([]string{"10.250.0.0/28", "127.0.0.1", "::1"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		remote    string
		forwarded []string
		want      string
	}{
		{name: "no proxy, no header", remote: "203.0.113.7:51000", want: "203.0.113.7"},
		{name: "a header from a connection that is no proxy", remote: "203.0.113.7:51000", forwarded: []string{"198.51.100.9"}, want: "203.0.113.7"},
		{name: "the client of the trusted proxy", remote: "10.250.0.2:40000", forwarded: []string{"198.51.100.9"}, want: "198.51.100.9"},
		{name: "a forged address before the one the proxy saw", remote: "127.0.0.1:40000", forwarded: []string{"6.6.6.6, 198.51.100.9"}, want: "198.51.100.9"},
		{name: "a chain of trusted proxies", remote: "127.0.0.1:40000", forwarded: []string{"198.51.100.9, 10.250.0.3"}, want: "198.51.100.9"},
		{name: "the header written twice", remote: "127.0.0.1:40000", forwarded: []string{"6.6.6.6", "198.51.100.9"}, want: "198.51.100.9"},
		{name: "the header written twice, the trusted proxy last", remote: "127.0.0.1:40000", forwarded: []string{"198.51.100.9", "10.250.0.3"}, want: "198.51.100.9"},
		{name: "a long list the client wrote before the address the proxy saw", remote: "127.0.0.1:40000", forwarded: []string{strings.Repeat("6.6.6.6, ", 500) + "198.51.100.9"}, want: "198.51.100.9"},
		{name: "addresses without spaces and with tabs", remote: "127.0.0.1:40000", forwarded: []string{"6.6.6.6,198.51.100.9\t, 10.250.0.3"}, want: "198.51.100.9"},
		{name: "the trusted proxy written as IPv6", remote: "[::ffff:127.0.0.1]:40000", forwarded: []string{"198.51.100.9"}, want: "198.51.100.9"},
		{name: "an empty header from the trusted proxy", remote: "127.0.0.1:40000", forwarded: []string{""}, want: "127.0.0.1"},
		{name: "every address trusted", remote: "127.0.0.1:40000", forwarded: []string{"10.250.0.4, 127.0.0.1"}, want: "127.0.0.1"},
		{name: "the trusted proxy without a header", remote: "127.0.0.1:40000", want: "127.0.0.1"},
		{name: "no address where the proxy writes one", remote: "127.0.0.1:40000", forwarded: []string{"198.51.100.9, unknown"}, want: "127.0.0.1"},
		{name: "an IPv6 client behind the proxy", remote: "[::1]:40000", forwarded: []string{"2001:db8::7"}, want: "2001:db8::7"},
		{name: "an IPv4 client written as IPv6", remote: "[::1]:40000", forwarded: []string{"::ffff:198.51.100.9"}, want: "198.51.100.9"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &http.Request{RemoteAddr: tt.remote, Header: http.Header{}}
			for _, line := range tt.forwarded {
				r.Header.Add(forwardedFor, line)
			}
			if got := proxies(trusted).clientAddress(r); got != tt.want {
				t.Errorf("clientAddress = %q, want %q", got, tt.want)
			}
		})
	}
	if _, err := parseTrustedProxies([]string{"a proxy"}); err == nil {
		t.Error("parseTrustedProxies took a value that is no address")
	}
	if _, err := parseTrustedProxies(nil); err == nil {
		t.Error("parseTrustedProxies took no proxy at all")
	}
	if got, _ := parseTrustedProxies([]string{"192.0.2.9"}); len(got) != 1 || got[0] != netip.MustParsePrefix("192.0.2.9/32") {
		t.Errorf("an address is the network %v, want itself alone", got)
	}
}

// staffSignIn runs a sign-in of the staff to its end: GET /staff/login,
// then the realm sends the browser back to GET /staff/callback with a code
// the fake realm trades for the access token of who, an ID token with the
// nonce of the sign-in, and a refresh token. The answer is the callback's.
func (b *testBFF) staffSignIn(t *testing.T, who tokenOf) answer {
	t.Helper()
	login := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	pkce := login.cookies[pkceCookie]
	if login.status != http.StatusFound || pkce == nil {
		t.Fatalf("GET /staff/login: status %d, cookies %v; want 302 with the cookie of the sign-in", login.status, login.header.Values("Set-Cookie"))
	}
	to, err := url.Parse(login.header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	query := to.Query()
	_, nonce, verifier, _ := pkceOf(pkce.Value)
	idToken := who
	idToken.audience, idToken.nonce = staffClient, query.Get("nonce")
	if query.Get("nonce") != nonce {
		t.Fatalf("the realm was sent the nonce %q, want the one of the cookie", query.Get("nonce"))
	}
	code := uuid.Must(uuid.NewV7()).String()
	b.accounts.mu.Lock()
	if b.accounts.codes == nil {
		b.accounts.codes = map[string]fakeCode{}
	}
	b.accounts.codes[code] = fakeCode{verifier: verifier, idToken: idToken.sign(t), tokens: signedIn{
		AccessToken: who.sign(t), TokenType: "Bearer", ExpiresIn: 1800, RefreshToken: "refresh-of-the-staff", RefreshExpiresIn: 36000,
	}}
	b.accounts.mu.Unlock()
	back := url.Values{"code": {code}, "state": {query.Get("state")}, "session_state": {"x"}}
	return b.browse(t, request{method: http.MethodGet, path: "/staff/callback?" + back.Encode()}, &http.Cookie{Name: pkceCookie, Value: pkce.Value})
}

// MEC-WEB: GET /staff/login sends the browser to the realm for a code of
// the client of the staff, with the address of the callback, PKCE S256, a
// state and a nonce, which the cookie of the sign-in keeps for five
// minutes, SameSite=Lax: the realm sends the browser back from another
// site.
func TestTheStaffSignsInWithACodeAndPKCE(t *testing.T) {
	b := newBFF(t, options{})
	login := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	if login.status != http.StatusFound {
		t.Fatalf("GET /staff/login: status %d, body %s; want 302", login.status, login.body)
	}
	to, err := url.Parse(login.header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	pkce := login.cookies[pkceCookie]
	if pkce == nil || pkce.Path != "/" || pkce.MaxAge != 300 || !pkce.HttpOnly || !pkce.Secure || pkce.SameSite != http.SameSiteLaxMode {
		t.Fatalf("the cookie of the sign-in is %v, want %s with Path=/, Max-Age=300, HttpOnly, Secure, SameSite=Lax", login.header.Values("Set-Cookie"), pkceCookie)
	}
	state, nonce, verifier, found := pkceOf(pkce.Value)
	if !found || len(verifier) < 43 {
		t.Fatalf("the cookie of the sign-in holds %q, want a state, a nonce and a verifier of 43 characters at least", pkce.Value)
	}
	query := to.Query()
	wantQuery := map[string]string{
		"response_type": "code", "client_id": staffClient, "redirect_uri": "http://bo.localhost:8000/api/staff/callback",
		"scope": "openid", "state": state, "nonce": nonce, "code_challenge_method": "S256",
		"code_challenge": base64Challenge(verifier),
	}
	if to.Scheme+"://"+to.Host+to.Path != "http://keycloak.test/auth" {
		t.Errorf("GET /staff/login sends the browser to %s, want the authorization endpoint", to)
	}
	for name, want := range wantQuery {
		if got := query.Get(name); got != want {
			t.Errorf("the query names %s=%q, want %q", name, got, want)
		}
	}
	if strings.Contains(to.RawQuery, verifier) {
		t.Error("the verifier left BFF in the address of the realm")
	}
	again := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	if again.cookies[pkceCookie].Value == pkce.Value {
		t.Error("two sign-ins got the same state, nonce and verifier")
	}
}

// base64Challenge is the S256 challenge of a verifier (RFC 7636): its
// SHA-256 in base64url without padding.
func base64Challenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// The callback of the staff (AC-100010 in part): the cookies of a member of
// the staff and 302 to the back-office; a player 403 and no session; a
// state, a nonce or a code that is not the one of the sign-in, a code traded
// already, an ID token of another client or issuer or expired, or no
// sign-in started, no session either. The cookie of the sign-in is cleared
// whatever the answer.
func TestTheCallbackOfTheStaffLetsOnlyTheStaffIn(t *testing.T) {
	b := newBFF(t, options{})
	for _, tt := range []struct {
		name string
		who  tokenOf
		want int
	}{
		{name: "support", who: player(b.now).as("support"), want: http.StatusFound},
		{name: "finance", who: player(b.now).as("finance"), want: http.StatusFound},
		{name: "admin", who: player(b.now).as("admin"), want: http.StatusFound},
		{name: "root", who: root(b.now), want: http.StatusFound},
		{name: "root of a brand", who: root(b.now).in(map[string]string{"brand-a": brandA}), want: http.StatusForbidden},
		{name: "a player", who: player(b.now), want: http.StatusForbidden},
		{name: "no role", who: player(b.now).as(), want: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			endedBefore := len(b.accounts.endedSessions())
			got := b.staffSignIn(t, tt.who)
			if got.status != tt.want {
				t.Fatalf("status %d, body %s; want %d", got.status, got.body, tt.want)
			}
			// A refused sign-in leaves no session of its tokens in the realm:
			// the refresh token of the code is logged out before the 403.
			ended := b.accounts.endedSessions()[endedBefore:]
			if refused := tt.want == http.StatusForbidden; refused != (len(ended) == 1 && ended[0] == "refresh-of-the-staff") || (!refused && len(ended) != 0) {
				t.Errorf("the realm ended the sessions %v, want the one of the code: %t", ended, refused)
			}
			if pkce := got.cookies[pkceCookie]; pkce == nil || pkce.MaxAge != -1 {
				t.Errorf("the cookie of the sign-in is not cleared: %v", got.header.Values("Set-Cookie"))
			}
			signedIn := got.cookies[accessCookie] != nil && got.cookies[accessCookie].Value != ""
			if signedIn != (tt.want == http.StatusFound) {
				t.Errorf("the session cookies are set: %t, want %t", signedIn, tt.want == http.StatusFound)
			}
			if tt.want == http.StatusFound && got.header.Get("Location") != "/" {
				t.Errorf("the callback sends the browser to %q, want /", got.header.Get("Location"))
			}
		})
	}

	login := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	pkce := &http.Cookie{Name: pkceCookie, Value: login.cookies[pkceCookie].Value}
	state, _, verifier, _ := pkceOf(pkce.Value)
	staff := player(b.now).as("admin")
	// codeOf is a code the fake realm trades once, with the verifier of the
	// sign-in, for the tokens of the staff and the ID token id.
	codeOf := func(id tokenOf) string {
		c := uuid.Must(uuid.NewV7()).String()
		b.accounts.mu.Lock()
		b.accounts.codes[c] = fakeCode{verifier: verifier, idToken: id.sign(t), tokens: signedIn{AccessToken: staff.sign(t), ExpiresIn: 1800, RefreshToken: "refresh-of-the-staff", RefreshExpiresIn: 36000}}
		b.accounts.mu.Unlock()
		return c
	}
	_, nonce, _, _ := pkceOf(pkce.Value)
	// idToken is the ID token the realm gives the client of the staff for
	// the sign-in, changed by change.
	idToken := func(change func(*tokenOf)) tokenOf {
		id := staff
		id.audience, id.nonce = staffClient, nonce
		change(&id)
		return id
	}
	code := func(nonce string) string { return codeOf(idToken(func(id *tokenOf) { id.nonce = nonce })) }
	callback := func(query url.Values, cookies ...*http.Cookie) answer {
		before := len(b.accounts.endedSessions())
		got := b.browse(t, request{method: http.MethodGet, path: "/staff/callback?" + query.Encode()}, cookies...)
		got.ended = len(b.accounts.endedSessions()) - before
		return got
	}
	// A callback the browser repeats, or an attacker who keeps its address
	// and the cookie: the realm trades a code once.
	repeated := url.Values{"code": {code(nonce)}, "state": {state}}
	if first := callback(repeated, pkce); first.status != http.StatusFound || first.ended != 0 {
		t.Fatalf("the first callback of a sign-in: status %d, %d sessions ended, body %s; want 302 and none ended", first.status, first.ended, first.body)
	}
	// noIDToken is a code the realm trades for tokens and no ID token.
	noIDToken := func() string {
		c := codeOf(idToken(func(*tokenOf) {}))
		b.accounts.mu.Lock()
		given := b.accounts.codes[c]
		given.idToken = ""
		b.accounts.codes[c] = given
		b.accounts.mu.Unlock()
		return c
	}
	// ended is 1 for a refusal once the realm gave the tokens: their
	// session ends; 0 for one before, which has no session to end.
	for _, tt := range []struct {
		name  string
		got   answer
		want  int
		ended int
	}{
		{name: "no sign-in started", got: callback(url.Values{"code": {code(nonce)}, "state": {state}}), want: http.StatusBadRequest},
		{name: "another state", got: callback(url.Values{"code": {code(nonce)}, "state": {"another"}}, pkce), want: http.StatusBadRequest},
		{name: "no code", got: callback(url.Values{"error": {"access_denied"}, "state": {state}}, pkce), want: http.StatusBadRequest},
		{name: "a code the realm does not know", got: callback(url.Values{"code": {"forged"}, "state": {state}}, pkce), want: http.StatusUnauthorized},
		{name: "an ID token of another nonce", got: callback(url.Values{"code": {code("another-nonce")}, "state": {state}}, pkce), want: http.StatusUnauthorized, ended: 1},
		{name: "an ID token without a nonce", got: callback(url.Values{"code": {code("")}, "state": {state}}, pkce), want: http.StatusUnauthorized, ended: 1},
		{name: "an ID token of another client", got: callback(url.Values{"code": {codeOf(idToken(func(id *tokenOf) { id.audience = "pocketbook-dev" }))}, "state": {state}}, pkce), want: http.StatusUnauthorized, ended: 1},
		{name: "an expired ID token", got: callback(url.Values{"code": {codeOf(idToken(func(id *tokenOf) { id.expires = b.now.Add(-time.Second) }))}, "state": {state}}, pkce), want: http.StatusUnauthorized, ended: 1},
		{name: "an ID token of another issuer", got: callback(url.Values{"code": {codeOf(idToken(func(id *tokenOf) { id.issuer = "http://keycloak.test/realms/another" }))}, "state": {state}}, pkce), want: http.StatusUnauthorized, ended: 1},
		{name: "tokens without an ID token", got: callback(url.Values{"code": {noIDToken()}, "state": {state}}, pkce), want: http.StatusServiceUnavailable, ended: 1},
		{name: "a code traded already", got: callback(repeated, pkce), want: http.StatusUnauthorized},
		{name: "a cookie of the sign-in that is not one", got: callback(url.Values{"code": {code(nonce)}, "state": {state}}, &http.Cookie{Name: pkceCookie, Value: state + "." + nonce}), want: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got.status != tt.want {
				t.Fatalf("status %d, body %s; want %d", tt.got.status, tt.got.body, tt.want)
			}
			if tt.got.ended != tt.ended {
				t.Errorf("the realm ended %d sessions, want %d", tt.got.ended, tt.ended)
			}
			if c := tt.got.cookies[accessCookie]; c != nil && c.Value != "" {
				t.Errorf("a refused callback set the session: %v", tt.got.header.Values("Set-Cookie"))
			}
		})
	}
}

// DEC-100173: GET /session tells the page the brand, the roles and the end
// of the token it cannot read, from the cookie or the header, and nothing
// personal.
func TestTheSessionTellsTheBrandAndTheRoles(t *testing.T) {
	b := newBFF(t, options{})
	who := player(b.now).as("finance", "admin")
	got := b.browse(t, request{method: http.MethodGet, path: "/session"}, accessCookieOf(who.sign(t)))
	if got.status != http.StatusOK || got.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET /session: status %d, Cache-Control %q, body %s; want 200 and no-store", got.status, got.header.Get("Cache-Control"), got.body)
	}
	var view map[string]any
	if err := json.Unmarshal([]byte(got.body), &view); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"brand_id": brandA, "roles": []any{"finance", "admin"}, "expires_at": who.expires.UTC().Format(time.RFC3339)}
	if fmt.Sprint(view) != fmt.Sprint(want) {
		t.Errorf("GET /session = %v, want %v and nothing else", view, want)
	}
	if got := b.browse(t, request{method: http.MethodGet, path: "/session"}); got.status != http.StatusUnauthorized {
		t.Errorf("GET /session without a token: status %d, want 401", got.status)
	}
}

// DEC-100164: POST /realtime/guest-ticket gives a guest of the brand a
// ticket with no player, whose session ends after BFF_GUEST_SESSION; the
// brand is a UUID or the request is 400. The route takes no token and is
// counted by its address.
func TestAGuestGetsATicketOfItsBrand(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 2 }})
	got := b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"` + brandA + `"}`})
	if got.status != http.StatusOK || got.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("status %d, Cache-Control %q, body %s; want 200 and no-store", got.status, got.header.Get("Cache-Control"), got.body)
	}
	var issued ticketAnswer
	if err := json.Unmarshal([]byte(got.body), &issued); err != nil {
		t.Fatal(err)
	}
	signer, err := ticket.NewSigner([]byte(testTicket))
	if err != nil {
		t.Fatal(err)
	}
	claims, err := signer.Verify(issued.Ticket, b.now)
	if err != nil || !claims.Guest() || claims.BrandID != brandA || !claims.SessionExpires.Equal(b.now.Add(30*time.Minute).Truncate(time.Millisecond)) {
		t.Errorf("the ticket says %+v, %v; want a guest of brand A whose session ends in 30 minutes", claims, err)
	}
	if got := b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"brand-a"}`}); got.status != http.StatusBadRequest {
		t.Errorf("a brand that is no UUID: status %d, want 400", got.status)
	}
	if got := b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"` + brandA + `"}`}); got.status != http.StatusTooManyRequests {
		t.Errorf("the third ticket of the address in a second: status %d, want 429", got.status)
	}
}

// The table of the routes is the mux: every row answers, by its method and
// its path, something else than the 404 or the 405 of the mux, and the
// rights of every row with a token are in the table of rights. A path or a
// method outside the table is the mux's. The open routes of stage 11 are
// open and the catalog takes a token or none (AC-100011 reads the same
// table).
func TestTheTableOfTheRoutesIsTheMux(t *testing.T) {
	b := newBFF(t, options{})
	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	kinds := map[string]routeKind{}
	for _, rt := range b.api.routeTable() {
		pattern := rt.Method + " " + rt.Path
		kinds[pattern] = rt.Kind
		if _, has := rights[rt.Operation]; (rt.Kind == kindOpen) == has {
			t.Errorf("%s of kind %s has the operation %q in the table of rights: %t", pattern, rt.Kind, rt.Operation, has)
		}
		path := strings.ReplaceAll(rt.Path, "{id}", uuid.Must(uuid.NewV7()).String())
		got := b.browse(t, request{method: rt.Method, path: path, body: "{}", headers: fromPage()})
		mux := got.status == http.StatusMethodNotAllowed || (got.status == http.StatusNotFound && !strings.Contains(got.body, `"code"`))
		if mux {
			t.Errorf("%s answers the %d of the mux: the route is not served", pattern, got.status)
		}
	}
	for pattern, want := range map[string]routeKind{
		"POST /session": kindOpen, "POST /session/refresh": kindOpen, "DELETE /session": kindOpen, "GET /session": kindToken,
		"GET /staff/login": kindOpen, "GET /staff/callback": kindOpen, "POST /realtime/guest-ticket": kindOpen,
		"GET /catalog/events": kindOptional, "GET /catalog/events/{id}": kindOptional, "GET /catalog/selections": kindOptional,
		"GET /brands/by-domain/{domain}": kindOpen, "GET /admin/brand": kindToken, "PUT /admin/brand": kindToken,
		"POST /admin/bets/{id}/settle": kindToken, "GET /entries": kindToken, "GET /admin/players": kindToken, "POST /admin/players/search": kindToken,
	} {
		if kinds[pattern] != want {
			t.Errorf("%s is of kind %q, want %q", pattern, kinds[pattern], want)
		}
	}
	for _, r := range []request{{method: http.MethodGet, path: "/nowhere"}, {method: http.MethodPut, path: "/session"}} {
		if got := b.browse(t, r); got.status != http.StatusNotFound && got.status != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: status %d, want the 404 or the 405 of the mux", r.method, r.path, got.status)
		}
	}
}

// No cookie and no Set-Cookie reaches the log or a span of BFF (MEC-WEB,
// MEC-PII), on any route of the session, taken or refused, when the realm
// fails too.
func TestTheLogAndTheSpansHoldNoCookie(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	b := newBFF(t, options{provider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))})
	playerID := knownPlayer(t, b, "the password")
	const marker = "cookie-marker-0f3a"
	staff := player(b.now).as("support")
	b.browse(t, request{method: http.MethodPost, path: "/session", body: signInBodyOf("ann@example.test", "the password"), headers: fromPage()})
	b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID))
	b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf(marker+"-refresh"))
	b.browse(t, request{method: http.MethodGet, path: "/session"}, accessCookieOf(marker+"-access"))
	b.browse(t, request{method: http.MethodPost, path: "/bets", body: betBody, headers: map[string]string{"Origin": "http://evil.test"}}, accessCookieOf(marker+"-forged"))
	b.staffSignIn(t, staff)
	b.accounts.fail(fmt.Errorf("the realm is down"))
	b.browse(t, request{method: http.MethodDelete, path: "/session", headers: fromPage()}, refreshCookieOf(marker+"-logout"))
	b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf(marker+"-failed"))

	var dump strings.Builder
	for _, span := range recorder.Ended() {
		fmt.Fprintf(&dump, "%s %v %v %v\n", span.Name(), span.Attributes(), span.Events(), span.Status())
	}
	logs, spans := b.logs.String(), dump.String()
	if !strings.Contains(logs, "the realm did not end a session") {
		t.Fatalf("the failure of the realm left no line: %s", logs)
	}
	for _, secret := range []string{marker, "token-of-" + playerID, "refresh-of-", "Cookie", "cookie", accessCookie, refreshCookie, pkceCookie, "eyJ"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log holds %q: %s", secret, logs)
		}
		if strings.Contains(spans, secret) {
			t.Errorf("a span holds %q: %s", secret, spans)
		}
	}
}

// MEC-WEB, MEC-PII: the sign-in of the staff and the tickets of
// realtime-service leave no secret in the log or the spans of BFF: not the
// state, the nonce or the verifier of the cookie of the sign-in, not the
// code of the realm, the ID token or the tokens it gives, and no ticket,
// whatever the callback answers, the realm failing too.
func TestTheStaffAndTheTicketsLeaveNoSecretInTheLogAndTheSpans(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	b := newBFF(t, options{provider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))})
	staff := player(b.now).as("support")
	login := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	pkce := login.cookies[pkceCookie]
	if login.status != http.StatusFound || pkce == nil {
		t.Fatalf("GET /staff/login: status %d, cookies %v; want 302 with the cookie of the sign-in", login.status, login.header.Values("Set-Cookie"))
	}
	state, nonce, verifier, _ := pkceOf(pkce.Value)
	id := staff
	id.audience, id.nonce = staffClient, nonce
	idToken := id.sign(t)
	const refreshMarker = "refresh-marker-of-the-staff"
	var codes []string
	// code gives the fake realm a code of the sign-in to trade once.
	code := func() string {
		c := "code-marker-" + uuid.Must(uuid.NewV7()).String()
		b.accounts.mu.Lock()
		if b.accounts.codes == nil {
			b.accounts.codes = map[string]fakeCode{}
		}
		b.accounts.codes[c] = fakeCode{verifier: verifier, idToken: idToken, tokens: signedIn{
			AccessToken: staff.sign(t), TokenType: "Bearer", ExpiresIn: 1800, RefreshToken: refreshMarker, RefreshExpiresIn: 36000,
		}}
		b.accounts.mu.Unlock()
		codes = append(codes, c)
		return c
	}
	callback := func(query url.Values) int {
		return b.browse(t, request{method: http.MethodGet, path: "/staff/callback?" + query.Encode()}, &http.Cookie{Name: pkceCookie, Value: pkce.Value}).status
	}
	ticketOf := func(got answer) string {
		var issued ticketAnswer
		if got.status != http.StatusOK || json.Unmarshal([]byte(got.body), &issued) != nil || issued.Ticket == "" {
			t.Fatalf("a ticket: status %d, body %s; want 200 and a ticket", got.status, got.body)
		}
		return issued.Ticket
	}

	statuses := []int{
		callback(url.Values{"code": {code()}, "state": {state}}),
		callback(url.Values{"code": {code()}, "state": {"another-state"}}),
		callback(url.Values{"code": {"code-marker-forged"}, "state": {state}}),
	}
	guest := ticketOf(b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"` + brandA + `"}`}))
	mine := ticketOf(b.browse(t, request{method: http.MethodPost, path: "/realtime/ticket", token: player(b.now).sign(t)}))
	b.accounts.fail(fmt.Errorf("the realm is down"))
	statuses = append(statuses, callback(url.Values{"code": {code()}, "state": {state}}))
	if want := []int{http.StatusFound, http.StatusBadRequest, http.StatusUnauthorized, http.StatusServiceUnavailable}; !slices.Equal(statuses, want) {
		t.Fatalf("the callbacks answered %v, want %v", statuses, want)
	}

	var dump strings.Builder
	for _, span := range recorder.Ended() {
		fmt.Fprintf(&dump, "%s %v %v %v\n", span.Name(), span.Attributes(), span.Events(), span.Status())
	}
	logs, spans := b.logs.String(), dump.String()
	if !strings.Contains(logs, "the realm did not trade the code of a sign-in of the staff") {
		t.Fatalf("the failure of the realm left no line: %s", logs)
	}
	secrets := []string{state, nonce, verifier, pkce.Value, idToken, refreshMarker, "code-marker", guest, mine,
		guest[strings.LastIndex(guest, ".")+1:], mine[strings.LastIndex(mine, ".")+1:], "eyJ"}
	secrets = append(secrets, codes...)
	for _, secret := range secrets {
		if strings.Contains(logs, secret) {
			t.Errorf("the log holds %.40q: %s", secret, logs)
		}
		if strings.Contains(spans, secret) {
			t.Errorf("a span holds %.40q: %s", secret, spans)
		}
	}
}

// AC-100003, DEC-100177: after DELETE /session the realm refuses the old
// refresh token. A realm that fails to end the session gets 503 and leaves
// the cookies as they are: clearing them alone would leave the refresh token
// alive in the realm for its lifetime, and the page could not repeat the
// logout. The repeat, once the realm answers, ends the session and clears
// the cookies.
func TestALogoutTheRealmFailsKeepsTheSession(t *testing.T) {
	b := newBFF(t, options{})
	playerID := knownPlayer(t, b, "the password")
	refresh := refreshCookieOf("refresh-of-" + playerID)
	logout := func() answer {
		return b.browse(t, request{method: http.MethodDelete, path: "/session", headers: fromPage()}, refresh)
	}

	b.accounts.fail(fmt.Errorf("the realm is down"))
	failed := logout()
	if failed.status != http.StatusServiceUnavailable || len(failed.cookies) != 0 {
		t.Fatalf("DELETE /session while the realm fails: status %d, Set-Cookie %v; want 503 and the cookies kept", failed.status, failed.header.Values("Set-Cookie"))
	}
	if ended := b.accounts.endedSessions(); len(ended) != 0 {
		t.Fatalf("the realm ended %v while it failed", ended)
	}

	b.accounts.fail(nil)
	repeated := logout()
	if repeated.status != http.StatusNoContent {
		t.Fatalf("DELETE /session once the realm answers: status %d, body %s; want 204", repeated.status, repeated.body)
	}
	for _, name := range []string{accessCookie, refreshCookie} {
		if c := repeated.cookies[name]; c == nil || c.MaxAge != -1 {
			t.Errorf("the repeat left the cookie %s: %v", name, repeated.header.Values("Set-Cookie"))
		}
	}
	if ended := b.accounts.endedSessions(); !slices.Equal(ended, []string{"refresh-of-" + playerID}) {
		t.Errorf("the realm ended %v, want the session of the refresh cookie", ended)
	}
	if got := b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refresh); got.status != http.StatusUnauthorized {
		t.Errorf("a refresh by the old token after the logout: status %d, want 401", got.status)
	}
}

// ADR-001: a leak is a critical defect. Sessions of the browser by the
// hundred, opened, read, refused for CSRF, closed and refused a refresh
// after, the sign-ins of the staff and the tickets of guests leave no
// goroutine behind once their connections are closed.
func TestManySessionsLeaveNoGoroutineBehind(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.RateLimitPerSecond, c.IPRateLimitPerSecond = 1_000_000, 1_000_000 }})
	playerID := knownPlayer(t, b, "the password")
	token := player(b.now).sign(t)
	staff := player(b.now).as("admin")
	baseline := goleak.IgnoreCurrent()
	for i := range 100 {
		steps := []struct {
			name string
			got  answer
			want int
		}{
			{name: "POST /session", got: b.browse(t, request{method: http.MethodPost, path: "/session", body: signInBodyOf("ann@example.test", "the password"), headers: fromPage()}), want: http.StatusOK},
			{name: "GET /session", got: b.browse(t, request{method: http.MethodGet, path: "/session"}, accessCookieOf(token)), want: http.StatusOK},
			{name: "a bet by the cookie from another site", got: b.browse(t, request{method: http.MethodPost, path: "/bets", body: betBody, headers: map[string]string{"Origin": "http://evil.localhost:8000", csrfHeader: csrfValue}}, accessCookieOf(token)), want: http.StatusForbidden},
			{name: "a ticket of a guest", got: b.browse(t, request{method: http.MethodPost, path: "/realtime/guest-ticket", body: `{"brand_id":"` + brandA + `"}`}), want: http.StatusOK},
			{name: "the callback of the staff", got: b.staffSignIn(t, staff), want: http.StatusFound},
			{name: "DELETE /session", got: b.browse(t, request{method: http.MethodDelete, path: "/session", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID)), want: http.StatusNoContent},
			// The realm ended the session above: the refresh is refused,
			// and the cookies are cleared.
			{name: "POST /session/refresh", got: b.browse(t, request{method: http.MethodPost, path: "/session/refresh", headers: fromPage()}, refreshCookieOf("refresh-of-"+playerID)), want: http.StatusUnauthorized},
		}
		for _, step := range steps {
			if step.got.status != step.want {
				t.Fatalf("round %d, %s: status %d, body %s; want %d", i, step.name, step.got.status, step.got.body, step.want)
			}
		}
	}
	http.DefaultClient.CloseIdleConnections()
	goleak.VerifyNone(t, baseline, redisProbe)
}

// MEC-BFF: no answer of the catalog is stored on the way, the one a guest
// gets without a token and its refusals too, as for every route without a
// token.
func TestTheCatalogIsNotStoredOnTheWay(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 2 }})
	for _, tt := range []struct {
		name string
		req  request
		want int
	}{
		{name: "the catalog without a token", req: request{method: http.MethodGet, path: "/catalog/events"}, want: http.StatusOK},
		{name: "an event of no catalog without a token", req: request{method: http.MethodGet, path: "/catalog/events/" + uuid.Must(uuid.NewV7()).String()}, want: http.StatusNotFound},
		{name: "the catalog over the limit of the address", req: request{method: http.MethodGet, path: "/catalog/events"}, want: http.StatusTooManyRequests},
		{name: "the names of selections over the limit of the address", req: request{method: http.MethodGet, path: "/catalog/selections?ids=" + uuid.Must(uuid.NewV7()).String()}, want: http.StatusTooManyRequests},
		{name: "the catalog with a token", req: request{method: http.MethodGet, path: "/catalog/events", token: player(b.now).sign(t)}, want: http.StatusOK},
		{name: "the names of selections with a token", req: request{method: http.MethodGet, path: "/catalog/selections?ids=" + uuid.Must(uuid.NewV7()).String(), token: player(b.now).sign(t)}, want: http.StatusOK},
		{name: "the catalog with an expired cookie", req: request{method: http.MethodGet, path: "/catalog/events", headers: map[string]string{"Cookie": accessCookie + "=" + func() string {
			expired := player(b.now)
			expired.expires = b.now.Add(-time.Second)
			return expired.sign(t)
		}()}}, want: http.StatusUnauthorized},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := b.browse(t, tt.req)
			if got.status != tt.want || got.header.Get("Cache-Control") != "no-store" {
				t.Errorf("status %d, Cache-Control %q; want %d and no-store", got.status, got.header.Get("Cache-Control"), tt.want)
			}
		})
	}
}

// A browser that goes away right after the realm gave the tokens of a sign-in
// the callback refuses does not keep their session alive: the logout does
// not end with the request. The request here is over before it is served.
func TestARefusedSignInEndsItsSessionWhenTheBrowserHasGone(t *testing.T) {
	b := newBFF(t, options{})
	login := b.browse(t, request{method: http.MethodGet, path: "/staff/login"})
	pkce := login.cookies[pkceCookie]
	state, _, verifier, _ := pkceOf(pkce.Value)
	who := player(b.now)
	id := who
	id.audience, id.nonce = staffClient, "a nonce of another sign-in"
	b.accounts.mu.Lock()
	b.accounts.codes = map[string]fakeCode{"the-code": {verifier: verifier, idToken: id.sign(t), tokens: signedIn{
		AccessToken: who.sign(t), ExpiresIn: 1800, RefreshToken: "refresh-of-a-browser-gone", RefreshExpiresIn: 36000,
	}}}
	b.accounts.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/staff/callback?"+url.Values{"code": {"the-code"}, "state": {state}}.Encode(), nil)
	r.AddCookie(&http.Cookie{Name: pkceCookie, Value: pkce.Value})
	w := httptest.NewRecorder()
	b.api.staffCallback(w, r, identity{})
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status %d, body %s; want 401", w.Code, w.Body)
	}
	if ended := b.accounts.endedSessions(); !slices.Equal(ended, []string{"refresh-of-a-browser-gone"}) {
		t.Errorf("the realm ended the sessions %v, want the one of the refused sign-in", ended)
	}
}
