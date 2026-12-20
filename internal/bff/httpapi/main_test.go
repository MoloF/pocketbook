package httpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/catalog"
	"github.com/MoloF/pocketbook/internal/bff/grpcclient"
	"github.com/MoloF/pocketbook/internal/bff/ratelimit"
	"github.com/MoloF/pocketbook/internal/bff/realm"
	"github.com/MoloF/pocketbook/internal/bff/redisclient"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// This package's tests run the API against the stand's Redis, as its user bff,
// with their own realm: an RSA key, a JWKS server that counts its reads, and
// tokens the test signs. wallet-service, player-service and the realm's other
// endpoints are fakes that answer what a test tells them.

const repoRoot = "../../.."

// theStand is the package's Redis, set by TestMain.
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

// The test realm's brands, as the stand's realm has them.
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

// player returns a new brand-a player's token, valid at now.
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

// setup is what a test's API is built from: its configuration, the
// counters' limits and the calls' timeouts.
type setup struct {
	Config
	RateLimitPerSecond, IPRateLimitPerSecond, SigninFailuresMax int64
	SigninLockout, RedisTimeout, WalletTimeout, PlayerTimeout   time.Duration
}

// testSetup is the service's defaults, the test realm and the dev routes.
func testSetup() setup {
	return setup{
		Config: Config{
			Issuer: testIssuer, Audience: testAudience,
			StaffClient: staffClient, AuthURL: "http://keycloak.test/auth", StaffRedirectURL: "http://bo.localhost:8000/api/staff/callback",
			WriteTimeout: 10 * time.Second, MaxBodyBytes: 16384,
			MaxInFlight: 256, OpenMaxInFlight: 32, OpenWalletMaxInFlight: 2,
			// The tests' requests come from the loopback, which is no proxy
			// here: a test that needs one trusts it itself.
			TrustedProxies: prefixes("192.0.2.1/32"),
			WebOrigins:     []string{brandAOrigin, backOfficeOrigin},
			GuestSession:   30 * time.Minute,
			DevRoutes:      true,
		},
		RateLimitPerSecond: 20, IPRateLimitPerSecond: 1000, SigninFailuresMax: 5,
		SigninLockout: 15 * time.Minute, RedisTimeout: time.Second, WalletTimeout: 5 * time.Second, PlayerTimeout: time.Second,
	}
}

func prefixes(values ...string) []netip.Prefix {
	parsed := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		parsed = append(parsed, netip.MustParsePrefix(value))
	}
	return parsed
}

// The origins of the tests' pages, and the staff's client.
const (
	brandAOrigin     = "http://brand-a.localhost:8000"
	backOfficeOrigin = "http://bo.localhost:8000"
	staffClient      = "pocketbook-bff-staff"
)

// testBFF is the API on a test server, with what a test looks at.
type testBFF struct {
	*httptest.Server
	api      *API
	setup    setup
	wallet   *fakeWallet
	player   *fakePlayer
	realm    *fakeRealm
	jwks     *jwksServer
	keys     *realm.Keys
	registry *prometheus.Registry
	// telemetry serves the metrics of the routes, http_requests_total.
	telemetry *obs.Telemetry
	logs      *lockedBuffer
	now       time.Time
	// limitClock is the players' limit's clock, which a test may move on.
	limitClock atomic.Pointer[time.Time]
}

// options change one test's API.
type options struct {
	setup func(*setup)
	redis *redis.Client // nil: the stand's Redis as bff
	// provider starts the API's spans; nil: they are not recorded.
	provider trace.TracerProvider
}

// newBFF starts the API for one test. The clock stands still at now,
// mid-second, so that all the test's requests fall into one limit window.
func newBFF(t *testing.T, o options) *testBFF {
	t.Helper()
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	b := &testBFF{setup: testSetup(), wallet: &fakeWallet{}, player: &fakePlayer{}, realm: &fakeRealm{codes: map[string]fakeCode{}}, logs: &lockedBuffer{}}
	if o.setup != nil {
		o.setup(&b.setup)
	}
	client := o.redis
	if client == nil {
		client = bffRedis(t, theStand.RedisAddr(t))
	}
	provider := o.provider
	if provider == nil {
		provider = noop.NewTracerProvider()
	}
	telemetry := obs.New(b.logs, provider)
	watchdog, err := obs.NewWatchdog(telemetry.Logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	b.jwks = newJWKSServer(t)
	b.keys = realm.NewKeys(b.jwks.URL, 5*time.Second)
	if err := b.keys.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	tickets, err := ticket.NewSigner([]byte(testTicket))
	if err != nil {
		t.Fatal(err)
	}
	b.now = time.Now().Truncate(time.Second).Add(500 * time.Millisecond)
	b.limitClock.Store(&b.now)
	now := func() time.Time { return b.now }
	cfg := b.setup
	playerLimit := ratelimit.NewPlayers(client, ratelimit.Config{
		PerSecond: cfg.RateLimitPerSecond, Timeout: cfg.RedisTimeout, Now: func() time.Time { return *b.limitClock.Load() },
	}, telemetry.Logger)
	addressLimit := ratelimit.NewAddresses(client, ratelimit.Config{PerSecond: cfg.IPRateLimitPerSecond, Timeout: cfg.RedisTimeout, Now: now}, telemetry.Logger)
	lockout := ratelimit.NewLockout(client, cfg.RedisTimeout, cfg.SigninFailuresMax, cfg.SigninLockout, telemetry.Logger)
	b.api = New(cfg.Config, Deps{
		Wallet: b.wallet, Players: b.player, Realm: b.realm, Keys: b.keys,
		Catalog:     catalog.NewReader(client, cfg.RedisTimeout),
		PlayerLimit: playerLimit, AddressLimit: addressLimit, Lockout: lockout,
		Tickets: tickets, Now: now, Logger: telemetry.Logger, Watchdog: watchdog,
	})
	b.registry = prometheus.NewRegistry()
	b.registry.MustRegister(slices.Concat(
		b.api.Collectors(), playerLimit.Collectors(), addressLimit.Collectors(), lockout.Collectors(), b.keys.Collectors(),
	)...)
	b.telemetry = telemetry
	b.Server = httptest.NewServer(b.api.Handler(telemetry))
	t.Cleanup(b.Close)
	return b
}

// bffRedis is the service's client of Redis, as the user bff, with the
// tests' settings.
func bffRedis(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redisclient.New(redisclient.Config{
		Addr: addr, User: "bff", Password: theStand.RedisPassword(t, "bff"), PoolSize: 8, Timeout: time.Second,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// metric reads a counter or a gauge of the API, its counters or its keys.
func (b *testBFF) metric(t testing.TB, name string) float64 {
	t.Helper()
	families, err := b.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		metric := family.GetMetric()[0]
		if counter := metric.GetCounter(); counter != nil {
			return counter.GetValue()
		}
		return metric.GetGauge().GetValue()
	}
	t.Fatalf("no metric %s", name)
	return 0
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

// fakeRealm is the realm for the tests of BFF: it makes, signs in and
// removes the logins of players, and fails while failing is set.
type fakeRealm struct {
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
	// codes are the staff sign-in codes the fake realm trades, each once.
	codes map[string]fakeCode
}

// fakeCode is a staff sign-in's code: the verifier the fake realm wants with
// it, and the tokens it gives for it.
type fakeCode struct {
	verifier string
	tokens   realm.Tokens
	idToken  string
}

// exchangeCode trades a code the test gave the fake realm, with its
// verifier, once.
func (f *fakeRealm) ExchangeCode(_ context.Context, code, verifier string) (realm.Tokens, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return realm.Tokens{}, "", f.failing
	}
	given, found := f.codes[code]
	if !found || given.verifier != verifier {
		return realm.Tokens{}, "", realm.ErrWrongCredentials
	}
	delete(f.codes, code)
	if given.idToken == "" {
		return given.tokens, "", realm.ErrNoIDToken
	}
	return given.tokens, given.idToken, nil
}

// logout ends the session of the refresh token: the fake realm refuses it
// from then on.
func (f *fakeRealm) Logout(ctx context.Context, refreshToken string) error {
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
func (f *fakeRealm) endedSessions() []string {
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
func (f *fakeRealm) create(ctx context.Context, playerID, password, brandID string) error {
	_, err := f.MakeLogin(ctx, playerID, password, brandID, "", nil)
	return err
}

// MakeLogin makes the player's login, login-of-<player_id>, and gives its id to
// record; a known id sets the password of that login.
func (f *fakeRealm) MakeLogin(ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error) (bool, error) {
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
func (f *fakeRealm) RemoveLogin(_ context.Context, loginID string) error {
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
func (f *fakeRealm) BrandExists(_ context.Context, brandID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.noBrands[brandID], nil
}

func (f *fakeRealm) SignIn(_ context.Context, playerID, password string) (realm.Tokens, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, playerID)
	if f.failing != nil {
		return realm.Tokens{}, f.failing
	}
	if want, found := f.passwords[playerID]; !found || want != password {
		return realm.Tokens{}, realm.ErrWrongCredentials
	}
	f.signedIn = append(f.signedIn, playerID)
	return realm.Tokens{AccessToken: "token-of-" + playerID, TokenType: "Bearer", ExpiresIn: 300, RefreshToken: "refresh-of-" + playerID, RefreshExpiresIn: 2592000}, nil
}

func (f *fakeRealm) Refresh(_ context.Context, refreshToken string) (realm.Tokens, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return realm.Tokens{}, f.failing
	}
	playerID, found := strings.CutPrefix(refreshToken, "refresh-of-")
	if !found || slices.Contains(f.ended, refreshToken) {
		return realm.Tokens{}, realm.ErrWrongCredentials
	}
	f.refreshed = append(f.refreshed, refreshToken)
	return realm.Tokens{AccessToken: "token-of-" + playerID, TokenType: "Bearer", ExpiresIn: 300, RefreshToken: refreshToken, RefreshExpiresIn: 2592000}, nil
}

// signInAttempts are the logins of every sign-in the fake realm was asked
// for.
func (f *fakeRealm) signInAttempts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.attempts...)
}

func (f *fakeRealm) logins() []fakeLogin {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeLogin(nil), f.created...)
}

func (f *fakeRealm) Remove(_ context.Context, userID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing != nil {
		return f.failing
	}
	f.removed = append(f.removed, userID)
	return nil
}

func (f *fakeRealm) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failing = err
}

func (f *fakeRealm) removals() []string {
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

// serveGRPC serves what register registers on a real gRPC server on
// localhost and returns BFF's client of it, each call ending at timeout:
// every answer then travels as it does in BFF, through the calls'
// interceptor and gRPC's codes and texts.
func serveGRPC(t *testing.T, register func(*grpc.Server), timeout time.Duration) *grpc.ClientConn {
	t.Helper()
	server := grpc.NewServer()
	register(server)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	conn, err := grpcclient.New(listener.Addr().String(), timeout, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		<-served
	})
	return conn
}

// throughGRPC puts the fake wallet behind a real gRPC server.
func (b *testBFF) throughGRPC(t *testing.T) {
	t.Helper()
	conn := serveGRPC(t, func(s *grpc.Server) { walletv1.RegisterWalletServiceServer(s, walletServer{fake: b.wallet}) }, b.setup.WalletTimeout)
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

// refusedBy is a refusal of the service with the code and, unless it is
// empty, the reason in its ErrorInfo.
func refusedBy(t *testing.T, s service, code codes.Code, reason string) error {
	t.Helper()
	if reason == "" {
		return status.Error(code, "refused")
	}
	domain := [services]string{walletService: "wallet.pocketbook", playerService: "player.pocketbook"}[s]
	detailed, err := status.New(code, "refused").WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: domain})
	if err != nil {
		t.Fatal(err)
	}
	return detailed.Err()
}
