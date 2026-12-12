package bff

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// T-0015, round 3 (tester), PR-100308: POST /token/refresh renews tokens by
// a refresh token, which only the realm judges. An access token BFF itself
// would take on a route with a token is no refresh token: in the body it is
// refused 401, and in the header Authorization, with no refresh token in
// the body, it is 400.
func TestAnAccessTokenIsNoRefreshToken(t *testing.T) {
	b := newBFF(t, options{})
	access := player(b.now).sign(t)
	if got, body := b.do(t, request{method: http.MethodPost, path: "/token/refresh", body: `{"refresh_token":"` + access + `"}`}); got != http.StatusUnauthorized {
		t.Fatalf("an access token as the refresh token: status %d, body %s; want 401", got, body)
	}
	if got, body := b.do(t, request{method: http.MethodPost, path: "/token/refresh", token: access, body: `{}`}); got != http.StatusBadRequest {
		t.Fatalf("an access token in the header and no refresh token: status %d, body %s; want 400", got, body)
	}
	b.accounts.mu.Lock()
	defer b.accounts.mu.Unlock()
	if len(b.accounts.refreshed) != 0 {
		t.Fatalf("the realm renewed %v, want nothing", b.accounts.refreshed)
	}
}

// T-0015, round 3 (tester), PR-100308: a locked sign-in is refused with the
// 401 of a wrong password in every header, not only in its status and body:
// only a known email gets locked, so a header of its own would tell that the
// email is known. Date is the one header that may differ.
func TestALockedSignInIsAlikeInEveryHeader(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.SigninFailuresMax = 2 }})
	knownPlayer(t, b, "the password")
	wrongStatus, wrongHeader, wrongBody := signInAs(t, b, "ann@example.test", "a wrong password")
	signInAs(t, b, "ann@example.test", "a wrong password")
	lockedStatus, lockedHeader, lockedBody := signInAs(t, b, "ann@example.test", "the password")

	if wrongStatus != http.StatusUnauthorized || lockedStatus != wrongStatus || lockedBody != wrongBody {
		t.Fatalf("a wrong password: %d %s; a locked sign-in: %d %s; want the same 401", wrongStatus, wrongBody, lockedStatus, lockedBody)
	}
	wrongHeader.Del("Date")
	lockedHeader.Del("Date")
	if !reflect.DeepEqual(wrongHeader, lockedHeader) {
		t.Fatalf("the headers differ:\n a wrong password %v\n a locked sign-in %v", wrongHeader, lockedHeader)
	}
}

// T-0015, round 3 (tester), PR-100308: the wrong passwords are counted for
// the player_id the email resolves to, not for the email as it was written.
// Three spellings of one address that player-service finds as one player
// lock it together, and the count lives under the player_id alone.
func TestTheLockCountsThePlayerWhateverTheSpellingOfItsEmail(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.SigninFailuresMax = 3 }})
	id := knownPlayer(t, b, "the password")
	for _, email := range []string{"Ann@Example.test", "ANN@EXAMPLE.TEST", " ann@example.test"} {
		if got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf(email, "a wrong password")}); got != http.StatusUnauthorized {
			t.Fatalf("a wrong password for %q: status %d, body %s; want 401", email, got, body)
		}
	}
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("ann@example.test", "the password")}); got != http.StatusUnauthorized {
		t.Fatalf("the right password after three wrong ones under three spellings of the email: status %d, body %s; want the 401 of a locked sign-in", got, body)
	}

	admin := redis.NewClient(&redis.Options{Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin")})
	defer func() { _ = admin.Close() }()
	if count, err := admin.Get(context.Background(), signinPrefix+id).Int64(); err != nil || count != 3 {
		t.Fatalf("the count of the player %s is %d, %v; want 3 wrong passwords under its player_id", id, count, err)
	}
}

// T-0015, round 3 (tester), PR-100308: the limit of the routes without a
// token counts an address, whatever connection its requests come on. Four
// connections open at once from one address have four ports; the fourth
// request of the second is 429 all the same.
func TestAnAddressIsLimitedAcrossItsConnections(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 3 }})
	// A transport of its own for every request keeps its connection open to
	// the end of the test, so that no two requests share a port.
	var transports []*http.Transport
	defer func() {
		for _, transport := range transports {
			transport.CloseIdleConnections()
		}
	}()
	for i := range 4 {
		transport := &http.Transport{}
		transports = append(transports, transport)
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, b.URL+"/token/refresh", strings.NewReader(`{"refresh_token":"x"}`))
		if err != nil {
			t.Fatal(err)
		}
		response, err := (&http.Client{Transport: transport}).Do(request)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		want := http.StatusUnauthorized
		if i == 3 {
			want = http.StatusTooManyRequests
		}
		if response.StatusCode != want {
			t.Fatalf("request %d of the second, on a connection of its own: status %d, body %s; want %d", i+1, response.StatusCode, body, want)
		}
	}
}

// signinReads records the keys of the lock of the sign-in BFF reads from
// Redis.
type signinReads struct {
	mu   sync.Mutex
	keys []string
}

func (h *signinReads) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *signinReads) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if args := cmd.Args(); cmd.Name() == "get" && len(args) == 2 {
			if key, ok := args[1].(string); ok && strings.HasPrefix(key, signinPrefix) {
				h.mu.Lock()
				h.keys = append(h.keys, key)
				h.mu.Unlock()
			}
		}
		return next(ctx, cmd)
	}
}

func (h *signinReads) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// taken returns the keys read so far and forgets them.
func (h *signinReads) taken() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	keys := h.keys
	h.keys = nil
	return keys
}

// T-0015, round 3 (tester), PR-100308: an email of nobody takes the steps of
// a known one. Besides the one call of the realm, it reads the lock in Redis
// once, of a login that is nobody's, as a wrong password reads the lock of
// its player, so that it waits for Redis as long.
func TestAnUnknownEmailReadsTheLockLikeAPlayer(t *testing.T) {
	reads := &signinReads{}
	client := bffRedis(t, theStand.RedisAddr(t))
	client.AddHook(reads)
	b := newBFF(t, options{redis: client})
	id := knownPlayer(t, b, "the password")

	if got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("ann@example.test", "a wrong password")}); got != http.StatusUnauthorized {
		t.Fatalf("a wrong password: status %d, body %s; want 401", got, body)
	}
	if keys := reads.taken(); len(keys) != 1 || keys[0] != signinPrefix+id {
		t.Fatalf("a wrong password read the locks %v, want the one of the player %s", keys, id)
	}

	b.player.answer("FindPlayer", nil, status.Error(codes.NotFound, "no such player"))
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signin", body: signInBodyOf("nobody@example.test", "a wrong password")}); got != http.StatusUnauthorized {
		t.Fatalf("an email of nobody: status %d, body %s; want 401", got, body)
	}
	keys := reads.taken()
	if len(keys) != 1 {
		t.Fatalf("an email of nobody read the locks %v, want one read as a known email makes", keys)
	}
	if nobody, err := uuid.Parse(strings.TrimPrefix(keys[0], signinPrefix)); err != nil || nobody.Version() != 7 || nobody.String() == id {
		t.Fatalf("an email of nobody read the lock %q, want the one of a login of a UUID v7 that is nobody's", keys[0])
	}
}
