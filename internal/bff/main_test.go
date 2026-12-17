package bff

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The tests of this package run BFF against the Redis of the stand, as its
// user bff, with a realm of their own: an RSA key, a JWKS server that
// counts its requests and tokens signed by the test. wallet-service is a
// fake that answers what a test tells it to.

const repoRoot = "../.."

// theStand is the Redis of the package, set by TestMain.
var theStand *standtest.Stand

// The one goroutine a closed client of Redis may leave for a moment: after
// failed dials go-redis probes the server once a second and sees that its
// pool was closed only when it wakes up.
var redisProbe = goleak.IgnoreAnyFunction("github.com/redis/go-redis/v9/internal/pool.(*ConnPool).tryDial")

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Redis: true, Ignore: []goleak.Option{redisProbe}},
		func(stand *standtest.Stand) { theStand = stand }))
}

const (
	testIssuer   = "https://keycloak.test/realms/pocketbook"
	testAudience = "pocketbook-bff"
	testKeyID    = "test-key"
	testTicket   = "0123456789abcdef0123456789abcdef"
)

// The brands of the realm of the tests, as the realm of the stand has them.
var (
	brandA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	brandB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

// The keys of the realm: the one it signs with, and one it does not know.
var (
	keysOnce          sync.Once
	realmKey, foreign *rsa.PrivateKey
)

func testKeys(t testing.TB) (*rsa.PrivateKey, *rsa.PrivateKey) {
	t.Helper()
	keysOnce.Do(func() {
		var err error
		if realmKey, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			panic(err)
		}
		if foreign, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			panic(err)
		}
	})
	return realmKey, foreign
}

// jwksServer serves the public key of the realm under testKeyID and counts
// the reads.
type jwksServer struct {
	*httptest.Server
	reads atomic.Int64
	mu    sync.Mutex
	set   jose.JSONWebKeySet
}

func newJWKSServer(t testing.TB) *jwksServer {
	t.Helper()
	key, _ := testKeys(t)
	s := &jwksServer{set: jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RS256), Use: "sig"}}}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.reads.Add(1)
		s.mu.Lock()
		defer s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(s.set)
	}))
	t.Cleanup(s.Close)
	return s
}

// serve makes the server serve keys from now on.
func (s *jwksServer) serve(keys ...jose.JSONWebKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set = jose.JSONWebKeySet{Keys: keys}
}

// tokenOf is what a token of the test says.
type tokenOf struct {
	subject  string
	roles    []string
	brands   map[string]string // alias -> id; nil: no organization claim
	audience string
	issuer   string
	expires  time.Time
	key      *rsa.PrivateKey
	keyID    string
	// nonce is the nonce of an ID token; none when empty.
	nonce string
}

// player returns a token of a new player of brand-a, valid at now.
func player(now time.Time) tokenOf {
	return tokenOf{subject: uuid.Must(uuid.NewV7()).String(), roles: []string{"player"}, brands: map[string]string{"brand-a": brandA}, expires: now.Add(5 * time.Minute)}
}

func (o tokenOf) as(roles ...string) tokenOf { o.roles = roles; return o }

// in sets the organizations of the token: alias -> id, nil for no claim.
func (o tokenOf) in(brands map[string]string) tokenOf { o.brands = brands; return o }

func (o tokenOf) sign(t testing.TB) string {
	t.Helper()
	key, keyID := o.key, o.keyID
	if key == nil {
		key, _ = testKeys(t)
	}
	if keyID == "" {
		keyID = testKeyID
	}
	if o.audience == "" {
		o.audience = testAudience
	}
	if o.issuer == "" {
		o.issuer = testIssuer
	}
	claims := map[string]any{
		"iss":          o.issuer,
		"aud":          o.audience,
		"sub":          o.subject,
		"exp":          o.expires.Unix(),
		"iat":          o.expires.Add(-5 * time.Minute).Unix(),
		"typ":          "Bearer",
		"realm_access": map[string]any{"roles": o.roles},
	}
	if o.nonce != "" {
		claims["nonce"] = o.nonce
	}
	if o.brands != nil {
		organizations := map[string]any{}
		for alias, id := range o.brands {
			organizations[alias] = map[string]string{"id": id}
		}
		claims["organization"] = organizations
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: keyID}}, (&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(payload)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signed.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// testConfig is the configuration of BFF in the tests: the defaults of the
// service, the realm of the test and the profile dev.
func testConfig(jwksURL string) Config {
	return Config{
		ShutdownTimeout: 10 * time.Second, Profile: profileDev,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
		MaxHeaderBytes: 16384, MaxBodyBytes: 16384, MaxInFlight: 256, OpenMaxInFlight: 32, OpenWalletMaxInFlight: 2,
		IPRateLimitPerSecond: 1000, SigninFailuresMax: 5, SigninLockout: 15 * time.Minute,
		Issuer: testIssuer, Audience: testAudience, JWKSURL: jwksURL, JWKSRefreshInterval: 5 * time.Minute, JWKSTimeout: 5 * time.Second,
		WalletTimeout: 5 * time.Second, RedisPoolSize: 8, RedisTimeout: time.Second, RateLimitPerSecond: 20,
		TicketKey: testTicket, PlayerTimeout: time.Second, KeycloakTimeout: 750 * time.Millisecond,
		// Nothing listens there: a test that needs player-service or the
		// realm gives the API fakes of them.
		PlayerAddr: "127.0.0.1:1", KeycloakAdminURL: "http://127.0.0.1:1/admin/realms/pocketbook",
		KeycloakTokenURL: "http://127.0.0.1:1/token", KeycloakAdminClient: "pocketbook-bff-admin", KeycloakAdminSecret: "realm-secret",
		KeycloakSigninClient: "pocketbook-bff-signin", KeycloakSigninSecret: "signin-secret",
		KeycloakAuthURL: "http://keycloak.test/auth", KeycloakLogoutURL: "http://127.0.0.1:1/logout",
		KeycloakStaffClient: staffClient, KeycloakStaffSecret: "staff-secret", StaffRedirectURL: "http://bo.localhost:8000/api/staff/callback",
		// The requests of the tests come from the loopback, which is no
		// proxy here: a test that needs one trusts it itself.
		TrustedProxies: []string{"192.0.2.1"},
		WebOrigins:     []string{brandAOrigin, backOfficeOrigin},
		GuestSession:   30 * time.Minute,
	}
}

// The origins of the pages of the tests, and the client of the staff.
const (
	brandAOrigin     = "http://brand-a.localhost:8000"
	backOfficeOrigin = "http://bo.localhost:8000"
	staffClient      = "pocketbook-bff-staff"
)

// testBFF is the API of BFF on a test server, with what a test looks at.
type testBFF struct {
	*httptest.Server
	api      *api
	wallet   *fakeWallet
	player   *fakePlayer
	accounts *fakeAccounts
	jwks     *jwksServer
	keys     *keySet
	logs     *lockedBuffer
	now      time.Time
}

// options change the BFF of one test.
type options struct {
	cfg   func(*Config)
	redis *redis.Client // nil: the Redis of the stand as bff
	// provider starts the spans of BFF; nil: they are not recorded.
	provider trace.TracerProvider
}

// newBFF starts the API of BFF for one test. The clock stands still at
// now, in the middle of a second, so that every request of the test falls
// into one window of the limit.
func newBFF(t *testing.T, o options) *testBFF {
	t.Helper()
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	jwks := newJWKSServer(t)
	cfg := testConfig(jwks.URL)
	if o.cfg != nil {
		o.cfg(&cfg)
	}
	client := o.redis
	if client == nil {
		client = bffRedis(t, theStand.RedisAddr(t))
	}
	logs := &lockedBuffer{}
	provider := o.provider
	if provider == nil {
		provider = noop.NewTracerProvider()
	}
	telemetry := obs.New(logs, provider)
	watchdog, err := obs.NewWatchdog(telemetry.Logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	keys := newKeySet(jwks.URL, cfg.JWKSTimeout)
	if err := keys.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	tickets, err := ticket.NewSigner([]byte(cfg.TicketKey))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Truncate(time.Second).Add(500 * time.Millisecond)
	fake, player, users := &fakeWallet{}, &fakePlayer{}, &fakeAccounts{}
	a := newAPI(cfg, fake, player, users, client, keys, tickets, func() time.Time { return now }, telemetry.Logger, watchdog)
	server := httptest.NewServer(a.routes(telemetry))
	t.Cleanup(server.Close)
	return &testBFF{Server: server, api: a, wallet: fake, player: player, accounts: users, jwks: jwks, keys: keys, logs: logs, now: now}
}

// bffRedis is the client of Redis of the service, as the user bff, with
// the settings of the tests.
func bffRedis(t *testing.T, addr string) *redis.Client {
	t.Helper()
	cfg := testConfig("")
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = addr, "bff", theStand.RedisPassword(t, "bff")
	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// request is one request of a test.
type request struct {
	method, path string
	token        string
	body         string
	headers      map[string]string
	// within is how long the client waits for the answer; zero: as long as
	// the test.
	within time.Duration
}

// do sends the request and returns the status and the body of the answer.
func (b *testBFF) do(t testing.TB, r request) (int, string) {
	t.Helper()
	var body *bytes.Reader
	if r.body != "" {
		body = bytes.NewReader([]byte(r.body))
	} else {
		body = bytes.NewReader(nil)
	}
	ctx := context.Background()
	if r.within > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.within)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, r.method, b.URL+r.path, body)
	if err != nil {
		t.Fatal(err)
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	for name, value := range r.headers {
		req.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var answer bytes.Buffer
	_, _ = answer.ReadFrom(response.Body)
	return response.StatusCode, answer.String()
}

// fakeWallet answers every call with what the test set for its method, and
// remembers the requests.
type fakeWallet struct {
	mu       sync.Mutex
	answers  map[string]proto.Message
	errors   map[string]error
	requests []proto.Message
}

func (f *fakeWallet) answer(method string, response proto.Message, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.answers == nil {
		f.answers, f.errors = map[string]proto.Message{}, map[string]error{}
	}
	f.answers[method], f.errors[method] = response, err
}

func (f *fakeWallet) calls() []proto.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]proto.Message(nil), f.requests...)
}

func call[T proto.Message](f *fakeWallet, method string, req proto.Message, empty T) (T, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	if err := f.errors[method]; err != nil {
		var zero T
		return zero, err
	}
	if answer, found := f.answers[method]; found && answer != nil {
		return answer.(T), nil
	}
	return empty, nil
}

func (f *fakeWallet) PlaceBet(_ context.Context, in *walletv1.PlaceBetRequest, _ ...grpc.CallOption) (*walletv1.PlaceBetResponse, error) {
	return call(f, "PlaceBet", in, &walletv1.PlaceBetResponse{})
}

func (f *fakeWallet) GetBet(_ context.Context, in *walletv1.GetBetRequest, _ ...grpc.CallOption) (*walletv1.GetBetResponse, error) {
	return call(f, "GetBet", in, &walletv1.GetBetResponse{})
}

func (f *fakeWallet) ListBets(_ context.Context, in *walletv1.ListBetsRequest, _ ...grpc.CallOption) (*walletv1.ListBetsResponse, error) {
	return call(f, "ListBets", in, &walletv1.ListBetsResponse{})
}

func (f *fakeWallet) VoidBet(_ context.Context, in *walletv1.VoidBetRequest, _ ...grpc.CallOption) (*walletv1.VoidBetResponse, error) {
	return call(f, "VoidBet", in, &walletv1.VoidBetResponse{})
}

func (f *fakeWallet) GetBalance(_ context.Context, in *walletv1.GetBalanceRequest, _ ...grpc.CallOption) (*walletv1.GetBalanceResponse, error) {
	return call(f, "GetBalance", in, &walletv1.GetBalanceResponse{})
}

func (f *fakeWallet) Deposit(_ context.Context, in *walletv1.DepositRequest, _ ...grpc.CallOption) (*walletv1.DepositResponse, error) {
	return call(f, "Deposit", in, &walletv1.DepositResponse{})
}

func (f *fakeWallet) GetBrand(_ context.Context, in *walletv1.GetBrandRequest, _ ...grpc.CallOption) (*walletv1.GetBrandResponse, error) {
	return call(f, "GetBrand", in, &walletv1.GetBrandResponse{})
}

func (f *fakeWallet) GetPublicBrand(_ context.Context, in *walletv1.GetPublicBrandRequest, _ ...grpc.CallOption) (*walletv1.GetPublicBrandResponse, error) {
	return call(f, "GetPublicBrand", in, &walletv1.GetPublicBrandResponse{})
}

func (f *fakeWallet) UpdateBrand(_ context.Context, in *walletv1.UpdateBrandRequest, _ ...grpc.CallOption) (*walletv1.UpdateBrandResponse, error) {
	return call(f, "UpdateBrand", in, &walletv1.UpdateBrandResponse{})
}

func (f *fakeWallet) SettleBetManually(_ context.Context, in *walletv1.SettleBetManuallyRequest, _ ...grpc.CallOption) (*walletv1.SettleBetManuallyResponse, error) {
	return call(f, "SettleBetManually", in, &walletv1.SettleBetManuallyResponse{})
}

func (f *fakeWallet) ListEntries(_ context.Context, in *walletv1.ListEntriesRequest, _ ...grpc.CallOption) (*walletv1.ListEntriesResponse, error) {
	return call(f, "ListEntries", in, &walletv1.ListEntriesResponse{})
}

func (f *fakeWallet) ListBrands(_ context.Context, in *walletv1.ListBrandsRequest, _ ...grpc.CallOption) (*walletv1.ListBrandsResponse, error) {
	return call(f, "ListBrands", in, &walletv1.ListBrandsResponse{})
}

// fakePlayer is player-service for the tests of BFF: it answers what a test
// set and keeps the requests, as fakeWallet does.
type fakePlayer struct{ fakeWallet }

func (f *fakePlayer) Register(_ context.Context, in *playerv1.RegisterRequest, _ ...grpc.CallOption) (*playerv1.RegisterResponse, error) {
	return call(&f.fakeWallet, "Register", in, &playerv1.RegisterResponse{})
}

func (f *fakePlayer) FindPlayer(_ context.Context, in *playerv1.FindPlayerRequest, _ ...grpc.CallOption) (*playerv1.FindPlayerResponse, error) {
	return call(&f.fakeWallet, "FindPlayer", in, &playerv1.FindPlayerResponse{})
}

func (f *fakePlayer) RecordLogin(_ context.Context, in *playerv1.RecordLoginRequest, _ ...grpc.CallOption) (*playerv1.RecordLoginResponse, error) {
	return call(&f.fakeWallet, "RecordLogin", in, &playerv1.RecordLoginResponse{})
}

func (f *fakePlayer) FinishRegistration(_ context.Context, in *playerv1.FinishRegistrationRequest, _ ...grpc.CallOption) (*playerv1.FinishRegistrationResponse, error) {
	return call(&f.fakeWallet, "FinishRegistration", in, &playerv1.FinishRegistrationResponse{})
}

func (f *fakePlayer) ListPlayers(_ context.Context, in *playerv1.ListPlayersRequest, _ ...grpc.CallOption) (*playerv1.ListPlayersResponse, error) {
	return call(&f.fakeWallet, "ListPlayers", in, &playerv1.ListPlayersResponse{})
}

func (f *fakePlayer) GetProfile(_ context.Context, in *playerv1.GetProfileRequest, _ ...grpc.CallOption) (*playerv1.GetProfileResponse, error) {
	return call(&f.fakeWallet, "GetProfile", in, &playerv1.GetProfileResponse{})
}

func (f *fakePlayer) SetLimits(_ context.Context, in *playerv1.SetLimitsRequest, _ ...grpc.CallOption) (*playerv1.SetLimitsResponse, error) {
	return call(&f.fakeWallet, "SetLimits", in, &playerv1.SetLimitsResponse{})
}

func (f *fakePlayer) SubmitKyc(_ context.Context, in *playerv1.SubmitKycRequest, _ ...grpc.CallOption) (*playerv1.SubmitKycResponse, error) {
	return call(&f.fakeWallet, "SubmitKyc", in, &playerv1.SubmitKycResponse{})
}

func (f *fakePlayer) Erase(_ context.Context, in *playerv1.EraseRequest, _ ...grpc.CallOption) (*playerv1.EraseResponse, error) {
	return call(&f.fakeWallet, "Erase", in, &playerv1.EraseResponse{})
}

// fakeAccounts is the realm for the tests of BFF: it makes, signs in and
// removes the logins of players, and fails while failing is set.
type fakeAccounts struct {
	mu      sync.Mutex
	created []fakeLogin
	removed []string
	// removedLogins are the logins removed by their id; known the ids of
	// logins made before each makeLogin was given.
	removedLogins []string
	known         []string
	// searching makes every login made before found by a search.
	searching bool
	signedIn  []string
	failing   error
	passwords map[string]string
	// attempts are the logins of every sign-in asked for, taken or not.
	attempts []string
	// noBrands are the brands the fake realm has no organization of.
	noBrands map[string]bool
	// refreshed are the refresh tokens the fake realm took.
	refreshed []string
	// ended are the refresh tokens whose sessions the fake realm ended: it
	// takes them no more.
	ended []string
	// codes are the codes of sign-ins of the staff the fake realm trades,
	// each once.
	codes map[string]fakeCode
}

// fakeCode is a code of a sign-in of the staff: the verifier the fake realm
// wants with it, and the tokens it gives for it.
type fakeCode struct {
	verifier string
	tokens   signedIn
	idToken  string
}

// exchangeCode trades a code the test gave the fake realm, with its
// verifier, once.
func (f *fakeAccounts) exchangeCode(_ context.Context, code, verifier string) (signedIn, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return signedIn{}, "", f.failing
	}
	given, found := f.codes[code]
	if !found || given.verifier != verifier {
		return signedIn{}, "", errWrongCredentials
	}
	delete(f.codes, code)
	if given.idToken == "" {
		return given.tokens, "", errNoIDToken
	}
	return given.tokens, given.idToken, nil
}

// logout ends the session of the refresh token: the fake realm refuses it
// from then on.
func (f *fakeAccounts) logout(ctx context.Context, refreshToken string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return f.failing
	}
	// A call of a context that is over never reaches the realm.
	if err := ctx.Err(); err != nil {
		return err
	}
	f.ended = append(f.ended, refreshToken)
	return nil
}

// endedSessions are the refresh tokens whose sessions the fake realm ended.
func (f *fakeAccounts) endedSessions() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ended...)
}

// fakeLogin is a login the fake realm made.
type fakeLogin struct {
	playerID, password, brandID string
}

// create makes the login of a player in the fake realm, as a sign-up with
// no login made before does.
func (f *fakeAccounts) create(ctx context.Context, playerID, password, brandID string) error {
	_, err := f.makeLogin(ctx, playerID, password, brandID, "", nil)
	return err
}

// makeLogin makes the login of the player, login-of-<player_id>, and gives
// its id to record; a known id sets the password of that login.
func (f *fakeAccounts) makeLogin(ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error) (bool, error) {
	f.mu.Lock()
	if f.failing != nil {
		f.mu.Unlock()
		return false, f.failing
	}
	f.created = append(f.created, fakeLogin{playerID: playerID, password: password, brandID: brandID})
	f.known = append(f.known, known)
	if f.passwords == nil {
		f.passwords = map[string]string{}
	}
	f.passwords[playerID] = password
	searched := f.searching
	f.mu.Unlock()
	if known == "" && record != nil {
		return searched, record(ctx, "login-of-"+playerID)
	}
	return searched, nil
}

// removeLogin removes the login of the id.
func (f *fakeAccounts) removeLogin(_ context.Context, loginID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return f.failing
	}
	f.removedLogins = append(f.removedLogins, loginID)
	return nil
}

// brandExists answers whatever fail sets: a realm that fails is tried on the
// logins, after the brand.
func (f *fakeAccounts) brandExists(_ context.Context, brandID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.noBrands[brandID], nil
}

func (f *fakeAccounts) signIn(_ context.Context, playerID, password string) (signedIn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, playerID)
	if f.failing != nil {
		return signedIn{}, f.failing
	}
	if want, found := f.passwords[playerID]; !found || want != password {
		return signedIn{}, errWrongCredentials
	}
	f.signedIn = append(f.signedIn, playerID)
	return signedIn{AccessToken: "token-of-" + playerID, TokenType: "Bearer", ExpiresIn: 300, RefreshToken: "refresh-of-" + playerID, RefreshExpiresIn: 2592000}, nil
}

func (f *fakeAccounts) refresh(_ context.Context, refreshToken string) (signedIn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return signedIn{}, f.failing
	}
	playerID, found := strings.CutPrefix(refreshToken, "refresh-of-")
	if !found || slices.Contains(f.ended, refreshToken) {
		return signedIn{}, errWrongCredentials
	}
	f.refreshed = append(f.refreshed, refreshToken)
	return signedIn{AccessToken: "token-of-" + playerID, TokenType: "Bearer", ExpiresIn: 300, RefreshToken: refreshToken, RefreshExpiresIn: 2592000}, nil
}

// signInAttempts are the logins of every sign-in the fake realm was asked
// for.
func (f *fakeAccounts) signInAttempts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.attempts...)
}

func (f *fakeAccounts) logins() []fakeLogin {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeLogin(nil), f.created...)
}

func (f *fakeAccounts) remove(_ context.Context, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return f.failing
	}
	f.removed = append(f.removed, userID)
	return nil
}

func (f *fakeAccounts) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failing = err
}

func (f *fakeAccounts) removals() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.removed...)
}

// lockedBuffer is the log of a test: the requests write to it while the
// test reads it.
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

// throughGRPC puts a real gRPC server on localhost in front of the fake
// wallet, and gives the API the client of the service: every answer then
// travels as it does in BFF, through the interceptor of the calls and the
// codes and texts of gRPC.
func (b *testBFF) throughGRPC(t *testing.T) {
	t.Helper()
	server := grpc.NewServer()
	walletv1.RegisterWalletServiceServer(server, walletServer{fake: b.wallet})
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	conn, err := newGRPCClient(listener.Addr().String(), b.api.cfg.WalletTimeout, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		<-served
	})
	b.api.wallet = walletv1.NewWalletServiceClient(conn)
}

// walletServer serves the answers of the fake wallet over gRPC.
type walletServer struct {
	walletv1.UnimplementedWalletServiceServer
	fake *fakeWallet
}

func (s walletServer) PlaceBet(ctx context.Context, in *walletv1.PlaceBetRequest) (*walletv1.PlaceBetResponse, error) {
	return s.fake.PlaceBet(ctx, in)
}

func (s walletServer) GetBet(ctx context.Context, in *walletv1.GetBetRequest) (*walletv1.GetBetResponse, error) {
	return s.fake.GetBet(ctx, in)
}

func (s walletServer) ListBets(ctx context.Context, in *walletv1.ListBetsRequest) (*walletv1.ListBetsResponse, error) {
	return s.fake.ListBets(ctx, in)
}

func (s walletServer) VoidBet(ctx context.Context, in *walletv1.VoidBetRequest) (*walletv1.VoidBetResponse, error) {
	return s.fake.VoidBet(ctx, in)
}

func (s walletServer) GetBalance(ctx context.Context, in *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	return s.fake.GetBalance(ctx, in)
}

func (s walletServer) Deposit(ctx context.Context, in *walletv1.DepositRequest) (*walletv1.DepositResponse, error) {
	return s.fake.Deposit(ctx, in)
}

func (s walletServer) GetBrand(ctx context.Context, in *walletv1.GetBrandRequest) (*walletv1.GetBrandResponse, error) {
	return s.fake.GetBrand(ctx, in)
}

func (s walletServer) GetPublicBrand(ctx context.Context, in *walletv1.GetPublicBrandRequest) (*walletv1.GetPublicBrandResponse, error) {
	return s.fake.GetPublicBrand(ctx, in)
}

func (s walletServer) UpdateBrand(ctx context.Context, in *walletv1.UpdateBrandRequest) (*walletv1.UpdateBrandResponse, error) {
	return s.fake.UpdateBrand(ctx, in)
}

func (s walletServer) SettleBetManually(ctx context.Context, in *walletv1.SettleBetManuallyRequest) (*walletv1.SettleBetManuallyResponse, error) {
	return s.fake.SettleBetManually(ctx, in)
}

func (s walletServer) ListEntries(ctx context.Context, in *walletv1.ListEntriesRequest) (*walletv1.ListEntriesResponse, error) {
	return s.fake.ListEntries(ctx, in)
}

func (s walletServer) ListBrands(ctx context.Context, in *walletv1.ListBrandsRequest) (*walletv1.ListBrandsResponse, error) {
	return s.fake.ListBrands(ctx, in)
}
