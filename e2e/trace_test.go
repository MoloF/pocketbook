// Package e2e holds the tests that put a request through more than one
// service in one process: the only code that imports the internal/ of two
// services, and only in its tests (MEC-ARCH-RULES; the linter holds it).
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
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/bff"
	walletapp "github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

const repoRoot = ".."

// theStand is PostgreSQL with the tables of wallet-service and of
// settlement-service, behind PgBouncer in transaction mode (DEC-100107), the
// Redis of the stand and a Kafka, which realtime-service and
// settlement-service read.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	if os.Getenv(runRealtimeEnv) != "" {
		os.Exit(runRealtime())
	}
	if os.Getenv(runSettlementEnv) != "" {
		os.Exit(runSettlement())
	}
	if os.Getenv(runPlayerEnv) != "" {
		os.Exit(runPlayer())
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
			// settlement-service and player-service have their schemas in
			// the same database, as on the stand.
			Others: map[string][]standtest.History{
				"settlement": standtest.ServiceHistories("settlement", "inbox", "outbox"),
				"player":     standtest.ServiceHistories("player", "outbox"),
			},
		},
		Redis: true,
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

const (
	issuer   = "https://keycloak.test/realms/pocketbook"
	audience = "pocketbook-bff"
	keyID    = "e2e-key"
)

// RM-0007 AC-02: POST /bets reaches the ledger in one trace. BFF and
// wallet-service run in this process with one tracer provider: the server
// span of the request in BFF, the client span of its call, the server span
// of the call in wallet-service and the span of the hold in the ledger have
// one trace_id, and every span of the trace has its parent in it, from the
// ledger up to the request.
func TestABetIsOneTraceFromRESTToTheLedger(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	walletAddr, _ := startWallet(ctx, t, provider, logger, brand, player, selection)
	key := realmKey(t)
	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: keyID, Algorithm: string(jose.RS256), Use: "sig"}}})
	}))
	defer jwks.Close()
	bffURL := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	token := signToken(t, key, player.String(), brand.String())

	call := func(path, body string) (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, bffURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Idempotency-Key", uuid.Must(uuid.NewV7()).String())
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		var answer bytes.Buffer
		_, _ = answer.ReadFrom(response.Body)
		return response.StatusCode, answer.String()
	}
	if status, body := call("/deposits", `{"amount":"300","currency":"USD"}`); status != http.StatusOK {
		t.Fatalf("POST /deposits: status %d, body %s", status, body)
	}
	recorder.Reset()
	status, body := call("/bets", `{"selections":[{"selection_id":"`+selection.String()+`","odds":"1.85","odds_version":1}],"stake":"10","currency":"USD"}`)
	if status != http.StatusCreated {
		t.Fatalf("POST /bets: status %d, body %s", status, body)
	}

	spans := recorder.Ended()
	find := func(name string, kind trace.SpanKind) sdktrace.ReadOnlySpan {
		t.Helper()
		for _, span := range spans {
			if span.Name() == name && span.SpanKind() == kind {
				return span
			}
		}
		t.Fatalf("no %s span %q among %d spans: %v", kind, name, len(spans), names(spans))
		return nil
	}
	const placeBet = "/pocketbook.wallet.v1.WalletService/PlaceBet"
	request := find("POST /bets", trace.SpanKindServer)
	client := find(placeBet, trace.SpanKindClient)
	server := find(placeBet, trace.SpanKindServer)
	ledger := find("ledger.hold", trace.SpanKindInternal)

	traceID := request.SpanContext().TraceID()
	for _, span := range []sdktrace.ReadOnlySpan{client, server, ledger} {
		if span.SpanContext().TraceID() != traceID {
			t.Errorf("the span %s %q is in the trace %s, want the trace of the request, %s", span.SpanKind(), span.Name(), span.SpanContext().TraceID(), traceID)
		}
	}
	// The chain of parents, from the ledger up: no span of it is missing.
	byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	for _, span := range spans {
		byID[span.SpanContext().SpanID()] = span
	}
	var chain []string
	for span := ledger; span != nil; {
		chain = append(chain, span.SpanKind().String()+" "+span.Name())
		if span.SpanContext().SpanID() == request.SpanContext().SpanID() {
			break
		}
		parent, found := byID[span.Parent().SpanID()]
		if !found {
			t.Fatalf("the chain from the ledger breaks after %v: the parent of %q is no span of the request", chain, span.Name())
		}
		span = parent
	}
	if client.Parent().SpanID() != request.SpanContext().SpanID() || server.Parent().SpanID() != client.SpanContext().SpanID() {
		t.Errorf("the chain from the ledger is %v, want the client span a child of the request and the server span a child of the client span", chain)
	}
	t.Logf("the chain from the ledger: %v", chain)
}

func names(spans []sdktrace.ReadOnlySpan) []string {
	var all []string
	for _, span := range spans {
		all = append(all, span.SpanKind().String()+" "+span.Name())
	}
	return all
}

// startWallet serves the API of wallet-service with its interceptor on a
// free port, over a database of the test reached through PgBouncer, with a
// line that holds the selection and a player who may bet. It returns the
// address and the pool of the database.
func startWallet(ctx context.Context, t *testing.T, provider trace.TracerProvider, logger *slog.Logger, brand, player, selection uuid.UUID) (string, *pgxpool.Pool) {
	t.Helper()
	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	line := betting.NewLine(5*time.Second, time.Now)
	line.StartFrom(map[int32]int64{})
	err = line.Apply(&linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1},
		SelectionId:  selection.String(),
		Odds:         "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	}, betting.Position{Partition: 0, Offset: 0, Written: time.Now(), End: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = betting.ApplyPlayer(ctx, pool, &playerv1.PlayerUpdated{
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
	api, err := betting.NewServer(betting.Config{
		Currencies: []string{"USD", "EUR"}, StakeMin: stakeMin, StakeMax: stakeMax,
		Keys: idem.DefaultConfig(), Topics: betting.DefaultTopics(),
	}, pool, line, logger)
	if err != nil {
		t.Fatal(err)
	}
	server, _ := walletapp.NewGRPCServer(api, logger, provider.Tracer("wallet"), 5*time.Second, 64)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		<-served
	})
	return listener.Addr().String(), pool
}

// startBFF runs BFF with the telemetry of the test on free ports and
// returns the URL of its API once it serves. A change of the configuration
// points BFF at a player-service and a realm of the test.
func startBFF(ctx context.Context, t *testing.T, provider trace.TracerProvider, walletAddr, jwksURL string, changes ...func(*bff.Config)) string {
	t.Helper()
	url, _ := startBFFWithLog(ctx, t, provider, walletAddr, jwksURL, changes...)
	return url
}

// startBFFWithLog is startBFF, and returns the log BFF writes besides: every
// line of the run, for the checks of the canary (MEC-PII).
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
		TicketKey:  "0123456789abcdef0123456789abcdef",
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
	done := make(chan error, 1)
	logs := &processLog{}
	go func() { done <- bff.Serve(runCtx, cfg, obs.New(logs, provider), api, admin) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("BFF stopped with %v", err)
		}
	})
	health := "http://" + admin.Addr().String() + "/healthz"
	deadline := time.Now().Add(30 * time.Second)
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, health, nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return "http://" + api.Addr().String(), logs
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("BFF does not answer /healthz 30 s after its start")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func realmKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// signToken signs a token of a player of the brand, as Keycloak writes one.
func signToken(t *testing.T, key *rsa.PrivateKey, player, brand string) string {
	t.Helper()
	return signTokenAs(t, key, player, brand, "player")
}

// signTokenAs signs a token of a user of the brand with one role.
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
