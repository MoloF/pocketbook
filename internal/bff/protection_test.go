package bff

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// signInBodyOf is a body of POST /signin in brand A.
func signInBodyOf(email, password string) string {
	return `{"brand_id":"` + brandA + `","email":"` + email + `","password":"` + password + `"}`
}

// knownPlayer makes the login of a player in the fake realm and has
// player-service find it by any email.
func knownPlayer(t *testing.T, b *testBFF, password string) string {
	t.Helper()
	player := uuid.Must(uuid.NewV7()).String()
	if err := b.accounts.create(context.Background(), player, password, brandA); err != nil {
		t.Fatal(err)
	}
	b.player.answer("FindPlayer", &playerv1.FindPlayerResponse{PlayerId: player}, nil)
	return player
}

// PR-100308: an email of nobody takes the steps of a wrong password. BFF
// asks the realm once, with the password given and a login that never
// exists, reads no answer of it and refuses with the same 401.
func TestAnUnknownEmailAsksTheRealmOnce(t *testing.T) {
	b := newBFF(t, options{})
	known := knownPlayer(t, b, "the password")
	b.player.answer("FindPlayer", nil, status.Error(codes.NotFound, "no such player"))
	got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("nobody@example.test", "the password")})
	if got != http.StatusUnauthorized || !strings.Contains(body, wrongCredentials) {
		t.Fatalf("an email of nobody: status %d, body %s; want 401", got, body)
	}
	attempts := b.accounts.signInAttempts()
	if len(attempts) != 1 {
		t.Fatalf("the realm was asked %d times for an email of nobody, want once", len(attempts))
	}
	if id, err := uuid.Parse(attempts[0]); err != nil || id.Version() != 7 || attempts[0] == known {
		t.Fatalf("the realm was asked for %q, want a login of a UUID v7 that is nobody's", attempts[0])
	}
}

// PR-100308: SigninFailuresMax wrong passwords lock the sign-in of the
// player for SigninLockout from the first of them. A locked sign-in gets
// the 401 of a wrong password, byte for byte, even with the right password,
// and the realm sees a login that is nobody's instead of the player's; once
// the lock has passed the player signs in. A sign-in that takes clears the
// count.
func TestWrongPasswordsLockTheSignIn(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.SigninFailuresMax, c.SigninLockout = 3, 2*time.Second }})
	player := knownPlayer(t, b, "the password")
	signIn := func(password string) (int, string) {
		return b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("ann@example.test", password)})
	}

	// Two wrong, one right: the count is cleared, and two more wrong do not
	// lock.
	for range 2 {
		signIn("a wrong password")
	}
	if got, body := signIn("the password"); got != http.StatusOK {
		t.Fatalf("the right password after two wrong: status %d, body %s; want 200", got, body)
	}
	for range 2 {
		signIn("a wrong password")
	}
	if got, body := signIn("the password"); got != http.StatusOK {
		t.Fatalf("the right password after a cleared count and two wrong: status %d, body %s; want 200", got, body)
	}

	_, wrongBody := signIn("a wrong password")
	for range 2 {
		signIn("a wrong password")
	}
	before := len(b.accounts.signInAttempts())
	got, body := signIn("the password")
	if got != http.StatusUnauthorized || body != wrongBody {
		t.Fatalf("the right password after three wrong: status %d, body %s; want the 401 of a wrong password %s", got, body, wrongBody)
	}
	attempts := b.accounts.signInAttempts()[before:]
	if len(attempts) != 1 || attempts[0] == player {
		t.Fatalf("a locked sign-in asked the realm for %v, want one login that is nobody's", attempts)
	}

	time.Sleep(2500 * time.Millisecond)
	if got, body := signIn("the password"); got != http.StatusOK {
		t.Fatalf("the right password after the lock: status %d, body %s; want 200", got, body)
	}
}

// PR-100308, review #6: a realm that refuses the client of BFF is 503 and a
// line of the log, for the sign-in and the refresh, never the 401 of a wrong
// password.
func TestARefusedClientIsNotAWrongPassword(t *testing.T) {
	b := newBFF(t, options{})
	knownPlayer(t, b, "the password")
	b.accounts.fail(fmt.Errorf("sign the player in: %w: status 401, invalid_client", errClientRefused))
	for _, route := range []struct{ path, body string }{
		{"/signin", signInBodyOf("ann@example.test", "the password")},
		{"/token/refresh", `{"refresh_token":"refresh-of-somebody"}`},
	} {
		if got, body := b.do(t, request{method: http.MethodPost, path: route.path, body: route.body}); got != http.StatusServiceUnavailable {
			t.Fatalf("POST %s with a refused client: status %d, body %s; want 503", route.path, got, body)
		}
	}
	if logs := b.logs.String(); strings.Count(logs, "check its secret") != 2 {
		t.Fatalf("the refused client is not logged twice as an error of the setup: %s", logs)
	}
}

// PR-100308: POST /signin gives a short access token and a long refresh
// token, and POST /token/refresh renews them through BFF. A refresh token the
// realm does not take is 401, a body without one 400.
func TestTheRefreshRenewsTheTokens(t *testing.T) {
	b := newBFF(t, options{})
	player := knownPlayer(t, b, "the password")
	got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("ann@example.test", "the password")})
	var tokens signedIn
	if got != http.StatusOK || json.Unmarshal([]byte(body), &tokens) != nil || tokens.RefreshToken == "" || tokens.RefreshExpiresIn <= tokens.ExpiresIn {
		t.Fatalf("POST /signin: status %d, body %s; want an access token and a longer refresh token", got, body)
	}
	got, body = b.do(t, request{method: http.MethodPost, path: "/token/refresh", body: `{"refresh_token":"` + tokens.RefreshToken + `"}`})
	var renewed signedIn
	if got != http.StatusOK || json.Unmarshal([]byte(body), &renewed) != nil || renewed.AccessToken != "token-of-"+player {
		t.Fatalf("POST /token/refresh: status %d, body %s; want new tokens of the player", got, body)
	}
	if got, body := b.do(t, request{method: http.MethodPost, path: "/token/refresh", body: `{"refresh_token":"not a refresh token"}`}); got != http.StatusUnauthorized {
		t.Fatalf("a refresh token the realm does not take: status %d, body %s; want 401", got, body)
	}
	if got, body := b.do(t, request{method: http.MethodPost, path: "/token/refresh", body: `{}`}); got != http.StatusBadRequest {
		t.Fatalf("a refresh without a token: status %d, body %s; want 400", got, body)
	}
}

// PR-100308: one address makes IPRateLimitPerSecond requests of the routes
// without a token in a second; the next is 429. The counters of Redis name
// the address, a player_id or a player and a second, and never an email or
// anything made of one (MEC-PII).
func TestAnAddressAboveItsLimitGets429(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 3 }})
	knownPlayer(t, b, "the password")
	const email = "marker-limit@example.test"
	for i := range 3 {
		if got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf(email, "a wrong password")}); got != http.StatusUnauthorized {
			t.Fatalf("request %d within the limit: status %d, body %s; want 401", i+1, got, body)
		}
	}
	if got, body := b.do(t, request{method: http.MethodPost, path: "/token/refresh", body: `{"refresh_token":"x"}`}); got != http.StatusTooManyRequests || !strings.Contains(body, codeRateLimited) {
		t.Fatalf("the fourth request of the second: status %d, body %s; want 429", got, body)
	}

	admin := redis.NewClient(&redis.Options{Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin")})
	defer func() { _ = admin.Close() }()
	keys, err := admin.Keys(context.Background(), "*").Result()
	if err != nil {
		t.Fatal(err)
	}
	allowed := regexp.MustCompile(`^ratelimit:(ip:[0-9a-f.:]+:\d+|signin:[0-9a-f-]{36})$`)
	if len(keys) == 0 {
		t.Fatal("Redis holds no counter after the requests")
	}
	for _, key := range keys {
		if !allowed.MatchString(key) || strings.Contains(key, "marker") {
			t.Fatalf("Redis holds the key %q: a counter names an address or a player_id and nothing else", key)
		}
	}
}

// PR-100308: the routes without a token have slots of their own. When all
// of them are taken, the next one is 503 at once, and a request with a token
// still finds its slot.
func TestTheOpenRoutesHaveSlotsOfTheirOwn(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.MaxInFlight, c.OpenMaxInFlight = 1, 1 }})
	b.wallet.answer("GetBalance", &walletv1.GetBalanceResponse{}, nil)
	hold := make(chan struct{})
	entered := make(chan struct{}, 1)
	b.api.players = holdingPlayer{fakePlayer: b.player, entered: entered, hold: hold}

	var group sync.WaitGroup
	defer group.Wait()
	defer sync.OnceFunc(func() { close(hold) })()
	group.Go(func() {
		b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("held@example.test", "a password"), within: 10 * time.Second})
	})
	<-entered
	got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest, within: 5 * time.Second})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeOverloaded) {
		t.Fatalf("a sign-up while the slot of the open routes is taken: status %d, body %s; want 503 %s", got, body, codeOverloaded)
	}
	if got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), within: 5 * time.Second}); got != http.StatusOK {
		t.Fatalf("a request with a token while the open routes are full: status %d, body %s; want 200", got, body)
	}
}

// holdingPlayer holds every FindPlayer until hold is closed or its call
// ends.
type holdingPlayer struct {
	*fakePlayer
	entered chan<- struct{}
	hold    <-chan struct{}
}

func (h holdingPlayer) FindPlayer(ctx context.Context, in *playerv1.FindPlayerRequest, opts ...grpc.CallOption) (*playerv1.FindPlayerResponse, error) {
	select {
	case h.entered <- struct{}{}:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-h.hold:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return h.fakePlayer.FindPlayer(ctx, in, opts...)
}

// Round 4 of T-0015 (the owner's measure of the goroutines): BFF counts the
// requests it is serving, with a token or without, in bff_requests_in_flight,
// which the soak takes from its goroutines before it judges their slope. The
// gauge falls back to zero once they are answered.
func TestTheRequestsInFlightAreCounted(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.MaxInFlight, c.OpenMaxInFlight = 4, 4 }})
	b.wallet.answer("GetBalance", &walletv1.GetBalanceResponse{}, nil)
	hold := make(chan struct{})
	walletEntered, playerEntered := make(chan struct{}, 1), make(chan struct{}, 1)
	b.api.wallet = holdingWallet{fakeWallet: b.wallet, entered: walletEntered, hold: hold}
	b.api.players = holdingPlayer{fakePlayer: b.player, entered: playerEntered, hold: hold}
	if got := testutil.ToFloat64(b.api.requestsInFlight); got != 0 {
		t.Fatalf("bff_requests_in_flight before any request = %v, want 0", got)
	}

	var group sync.WaitGroup
	release := sync.OnceFunc(func() { close(hold) })
	defer group.Wait()
	defer release()
	group.Go(func() {
		b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t), within: 10 * time.Second})
	})
	group.Go(func() {
		b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("held@example.test", "a password"), within: 10 * time.Second})
	})
	<-walletEntered
	<-playerEntered
	if got := testutil.ToFloat64(b.api.requestsInFlight); got != 2 {
		t.Fatalf("bff_requests_in_flight while two requests are served = %v, want 2", got)
	}
	release()
	group.Wait()
	if got := testutil.ToFloat64(b.api.requestsInFlight); got != 0 {
		t.Fatalf("bff_requests_in_flight after the answers = %v, want 0", got)
	}
}
