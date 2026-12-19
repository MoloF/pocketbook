// Package e2e drives requests through several services at once. BFF and
// wallet-service run in the test process; settlement-, player- and
// realtime-service run as child processes a test can kill. It is the only
// code that imports two services' internal packages, and only from tests.
//
// End-to-end tests (MEC-ARCH-RULES).
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/go-jose/go-jose/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/internal/player"
	"github.com/MoloF/pocketbook/internal/realtime"
	"github.com/MoloF/pocketbook/internal/settlement"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/grpcapi"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

const repoRoot = ".."

// theStand is one PostgreSQL behind PgBouncer in transaction mode, with the
// wallet, settlement and player schemas side by side as on the stand, plus
// the stand's Redis and a Kafka.
var theStand *standtest.Stand

// A test that kills a service starts this binary again with the service's
// variable set, and TestMain then runs the service instead of the tests.
const (
	runPlayerEnv     = "E2E_RUN_PLAYER"
	runRealtimeEnv   = "E2E_RUN_REALTIME"
	runSettlementEnv = "E2E_RUN_SETTLEMENT"
)

func TestMain(m *testing.M) {
	switch {
	case os.Getenv(runRealtimeEnv) != "":
		os.Exit(runService("realtime", realtime.Run))
	case os.Getenv(runSettlementEnv) != "":
		os.Exit(runService("settlement", settlement.Run))
	case os.Getenv(runPlayerEnv) != "":
		os.Exit(runService("player", player.Run))
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
			Others: map[string][]standtest.History{
				"settlement": standtest.ServiceHistories("settlement", "inbox", "outbox"),
				"player":     standtest.ServiceHistories("player", "outbox"),
			},
		},
		Redis: true,
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// runService runs a service from the configuration in the environment until
// SIGTERM, as its command does, and returns the exit code.
func runService[C any](name string, run func(context.Context, C) error) int {
	var cfg C
	if err := env.Parse(&cfg); err != nil {
		slog.Error(name+" failed", "error", err.Error())
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		slog.Error(name+" failed", "error", err.Error())
		return 1
	}
	return 0
}

// startService starts the service runEnv selects with vars added to the
// environment, and waits for its /healthz on admin. The process is killed
// when the test ends.
func startService(t *testing.T, service, runEnv, admin string, vars []string, output io.Writer) (*exec.Cmd, <-chan struct{}) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), runEnv+"=1")
	cmd.Env = append(cmd.Env, vars...)
	// Nothing listens there: the process's spans go nowhere.
	cmd.Env = append(cmd.Env, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:1/v1/traces")
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})
	waitForHealthz(context.Background(), t, service, admin, exited)
	return cmd, exited
}

// waitForHealthz polls /healthz on admin until it answers 200. The test fails
// when exited closes first or after 30 s.
func waitForHealthz(ctx context.Context, t *testing.T, service, admin string, exited <-chan struct{}) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-exited:
			t.Fatalf("%s exited before it was ready", service)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s does not answer /healthz 30 s after its start", service)
		}
	}
}

// freeAddr is a loopback address nothing listens on now.
func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return addr
}

// topicSet is topics created once per package, by whichever test needs them
// first: the child processes read the stand's topics by name.
type topicSet struct {
	once   sync.Once
	topics []string
}

var (
	walletTopics     = &topicSet{topics: []string{"line.odds", "bet.events", "wallet.events"}}
	settlementTopics = &topicSet{topics: []string{"feed.results", "settlement.events", "feed.results.dlq", "bet.events.dlq", "settlement.events.dlq"}}
	playerTopics     = &topicSet{topics: []string{"player.events", "player.events.dlq"}}
)

func (s *topicSet) create(ctx context.Context, t *testing.T) {
	t.Helper()
	s.once.Do(func() {
		for _, topic := range s.topics {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
}

// startWallet serves wallet-service's API with its interceptor on a free
// port, over a test database reached through PgBouncer. The line holds the
// selection, and the player may bet. It returns the address and the pool.
func startWallet(ctx context.Context, t *testing.T, provider trace.TracerProvider, logger *slog.Logger, brand, player, selection uuid.UUID) (string, *pgxpool.Pool) {
	t.Helper()
	pool := theStand.NewPool(ctx, t, 4)

	line := betting.NewLine(5*time.Second, time.Now)
	line.StartFrom(map[int32]int64{})
	err := line.Apply(&linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		SelectionId:  selection.String(),
		Odds:         "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	}, betting.Position{Partition: 0, Offset: 0, Written: time.Now(), End: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = walletapp.NewPlayers(pool).Apply(ctx, &playerv1.PlayerUpdated{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, BrandId: brand.String(), OccurredAt: timestamppb.Now()},
		PlayerId: player.String(),
		Status:   playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE,
		Currency: "USD",
		Limits:   &playerv1.Limits{},
	})
	if err != nil {
		t.Fatal(err)
	}
	stakeMin, err := money.Parse("1")
	if err != nil {
		t.Fatal(err)
	}
	stakeMax, err := money.Parse("1000")
	if err != nil {
		t.Fatal(err)
	}
	usd, err := money.ParseCurrency("USD")
	if err != nil {
		t.Fatal(err)
	}
	eur, err := money.ParseCurrency("EUR")
	if err != nil {
		t.Fatal(err)
	}
	cfg := walletapp.Config{
		Currencies: []money.Currency{usd, eur}, StakeMin: stakeMin, StakeMax: stakeMax,
		Keys: idem.DefaultConfig(), Topics: walletapp.DefaultTopics(),
	}
	wallet, err := walletapp.NewWallet(cfg, pool, line, walletapp.NewLedgerMetrics())
	if err != nil {
		t.Fatal(err)
	}
	api := grpcapi.NewServer(wallet, logger)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := grpcapi.NewGRPCServer(listener, api, logger, provider.Tracer("wallet"), 5*time.Second, 64)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve()
	}()
	t.Cleanup(func() {
		_ = server.Shutdown(context.Background())
		<-served
	})
	return listener.Addr().String(), pool
}

// startRelay runs wallet-service's outbox relay on the pool until the test
// ends.
func startRelay(t *testing.T, pool *pgxpool.Pool, logger *slog.Logger) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(outbox.DefaultRelayConfig(), pool, producer, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.Run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		producer.Close()
	})
}

// connectAs opens a pool on pool's test database under another service's
// role, and returns its connection string too.
func connectAs(ctx context.Context, t *testing.T, pool *pgxpool.Pool, service string) (string, *pgxpool.Pool) {
	t.Helper()
	dsn := theStand.DSNAs(t, pool.Config().ConnString(), service)
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return dsn, db
}

// waitForRows polls db until the query counts want rows, for at most within.
func waitForRows(ctx context.Context, t *testing.T, db *pgxpool.Pool, within time.Duration, want int, what, query string, args ...any) {
	t.Helper()
	var got int
	for deadline := time.Now().Add(within); ; time.Sleep(100 * time.Millisecond) {
		if err := db.QueryRow(ctx, query, args...).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d rows after %s, want %d", what, got, within, want)
		}
	}
}

// produceEvent writes a contract event with its type in the header.
func produceEvent(ctx context.Context, t *testing.T, topic, key string, event proto.Message) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{
		{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())},
	}}
	if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// The test realm whose tokens BFF accepts.
const (
	issuer   = "https://keycloak.test/realms/pocketbook"
	audience = "pocketbook-bff"
	keyID    = "e2e-key"
)

// ticketKey is shared by BFF, which signs realtime tickets, and
// realtime-service, which checks them.
const ticketKey = "0123456789abcdef0123456789abcdef"

func realmKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// jwksServer serves the realm's public key.
func jwksServer(t *testing.T, key *rsa.PrivateKey) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: keyID, Algorithm: string(jose.RS256), Use: "sig"}}})
	}))
	t.Cleanup(server.Close)
	return server
}

// signToken signs a player's token for the brand, shaped as Keycloak writes
// one.
func signToken(t *testing.T, key *rsa.PrivateKey, player, brand string) string {
	t.Helper()
	return signTokenAs(t, key, player, brand, "player")
}

// signTokenAs signs a brand user's token with one role.
func signTokenAs(t *testing.T, key *rsa.PrivateKey, player, brand, role string) string {
	t.Helper()
	now := time.Now()
	claims, err := json.Marshal(map[string]any{
		"iss": issuer, "aud": audience, "sub": player, "typ": "Bearer",
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
		"realm_access": map[string]any{"roles": []string{role}},
		"organization": map[string]any{"brand-e2e": map[string]string{"id": brand}},
	})
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: keyID}}, (&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(claims)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signed.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// startBFF runs BFF on free ports with the test's tracer and returns its API
// URL once it is ready. changes point it at a test's player-service and
// realm.
func startBFF(ctx context.Context, t *testing.T, provider trace.TracerProvider, walletAddr, jwksURL string, changes ...func(*bff.Config)) string {
	t.Helper()
	url, _ := startBFFWithLog(ctx, t, provider, walletAddr, jwksURL, changes...)
	return url
}

// startBFFWithLog is startBFF that also returns every line BFF writes, for
// the personal-data canary.
func startBFFWithLog(ctx context.Context, t *testing.T, provider trace.TracerProvider, walletAddr, jwksURL string, changes ...func(*bff.Config)) (string, *processLog) {
	t.Helper()
	api, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	admin, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := bff.Config{
		HTTPAddr: api.Addr().String(), AdminAddr: admin.Addr().String(),
		ShutdownTimeout: 10 * time.Second, Profile: "dev",
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
		MaxHeaderBytes: 16384, MaxBodyBytes: 16384, MaxInFlight: 256, OpenMaxInFlight: 32, OpenWalletMaxInFlight: 2,
		IPRateLimitPerSecond: 1000, SigninFailuresMax: 5, SigninLockout: 15 * time.Minute,
		Issuer: issuer, Audience: audience, JWKSURL: jwksURL, JWKSRefreshInterval: 5 * time.Minute, JWKSTimeout: 5 * time.Second,
		WalletAddr: walletAddr, WalletTimeout: 5 * time.Second,
		RedisAddr: theStand.RedisAddr(t), RedisUser: "bff", RedisPassword: theStand.RedisPassword(t, "bff"),
		RedisPoolSize: 8, RedisTimeout: time.Second, RateLimitPerSecond: 20,
		TicketKey:  ticketKey,
		PlayerAddr: "127.0.0.1:1", PlayerTimeout: time.Second,
		KeycloakAdminURL: "http://127.0.0.1:1/admin/realms/pocketbook", KeycloakTokenURL: "http://127.0.0.1:1/token",
		KeycloakAdminClient: "pocketbook-bff-admin", KeycloakTimeout: 750 * time.Millisecond, KeycloakAdminSecret: "realm-secret",
		KeycloakSigninClient: "pocketbook-bff-signin", KeycloakSigninSecret: "signin-secret",
		KeycloakAuthURL: "http://127.0.0.1:1/auth", KeycloakLogoutURL: "http://127.0.0.1:1/logout",
		KeycloakStaffClient: "pocketbook-bff-staff", KeycloakStaffSecret: "staff-secret",
		StaffRedirectURL: "http://bo.localhost:8000/api/staff/callback",
		TrustedProxies:   []string{"127.0.0.1/32"}, WebOrigins: []string{"http://brand-a.localhost:8000"}, GuestSession: 30 * time.Minute,
	}
	for _, change := range changes {
		change(&cfg)
	}
	runCtx, stop := context.WithCancel(ctx)
	logs := &processLog{}
	var serveErr error
	exited := make(chan struct{})
	go func() {
		serveErr = bff.Serve(runCtx, cfg, obs.New(logs, provider), api, admin)
		close(exited)
	}()
	t.Cleanup(func() {
		stop()
		<-exited
		if serveErr != nil {
			t.Errorf("BFF stopped with %v", serveErr)
		}
	})
	waitForHealthz(ctx, t, "BFF", admin.Addr().String(), exited)
	return "http://" + api.Addr().String(), logs
}

// processLog collects a process's output: exec copies stdout and stderr from
// goroutines of its own.
type processLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *processLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *processLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// caller sends requests to BFF with its token, each under a fresh
// Idempotency-Key.
type caller struct {
	t     *testing.T
	ctx   context.Context
	url   string
	token string
}

func (c caller) send(method, path, body string) (int, string) {
	c.t.Helper()
	request, err := http.NewRequestWithContext(c.ctx, method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Idempotency-Key", uuid.Must(uuid.NewV7()).String())
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var answer bytes.Buffer
	_, _ = answer.ReadFrom(response.Body)
	return response.StatusCode, answer.String()
}

func (c caller) expect(method, path, body string, want int) string {
	c.t.Helper()
	got, answer := c.send(method, path, body)
	if got != want {
		c.t.Fatalf("%s %s: status %d, body %s; want %d", method, path, got, answer, want)
	}
	return answer
}

// placeBet places a bet of 10 USD on the selection and returns its bet_id.
func (c caller) placeBet(selection uuid.UUID) string {
	c.t.Helper()
	return betIDOf(c.t, c.expect(http.MethodPost, "/bets", betBody(selection, "10", "USD"), http.StatusCreated))
}

// balance reads the USD balance. The answer is parsed, not compared as text:
// the contracts' JSON spacing is not stable.
func (c caller) balance() (available, held string) {
	c.t.Helper()
	answer := c.expect(http.MethodGet, "/balance?currency=USD", "", http.StatusOK)
	var read struct {
		Balance struct {
			Available string `json:"available"`
			Held      string `json:"held"`
		} `json:"balance"`
	}
	if err := json.Unmarshal([]byte(answer), &read); err != nil {
		c.t.Fatalf("GET /balance answered %s: %v", answer, err)
	}
	return read.Balance.Available, read.Balance.Held
}

// betBody is a POST /bets body: a single on the selection at odds 1.85.
func betBody(selection uuid.UUID, stake, currency string) string {
	return `{"selections":[{"selection_id":"` + selection.String() + `","odds":"1.85","odds_version":1}],"stake":"` + stake + `","currency":"` + currency + `"}`
}

// betIDOf is the bet_id of an accepted POST /bets.
func betIDOf(t *testing.T, answer string) string {
	t.Helper()
	var placed struct {
		Bet struct {
			BetID string `json:"bet_id"`
		} `json:"bet"`
	}
	if err := json.Unmarshal([]byte(answer), &placed); err != nil || placed.Bet.BetID == "" {
		t.Fatalf("POST /bets answered %s: %v", answer, err)
	}
	return placed.Bet.BetID
}
