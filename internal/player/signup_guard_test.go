package player

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// T-0015, round 3 (tester), PR-100308: PLAYER_SIGNUP_TTL is the time to
// live of an unfinished registration in the service as it runs, not only in
// Register. While it lasts another key gets EMAIL_TAKEN; once the clock of
// the database has passed it, another key takes the email and the
// registration that held it is erased. The test waits on the clock of the
// database, which judges the time to live, not on a sleep of its own.
func TestTheServiceFreesAnEmailAfterItsSignupTTL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	const ttl = 2 * time.Second
	dsn := theStand.NewDatabase(ctx, t)
	client := serveForTest(ctx, t, Config{
		AdminAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		TracesEndpoint:  "http://127.0.0.1:1/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     dsn, PostgresPoolMaxConns: 5, MaxInFlight: 2,
		KafkaBrokers:       theStand.KafkaBrokers(t),
		GRPCDefaultTimeout: 5 * time.Second, GRPCMaxConcurrentStreams: 64, GRPCMaxMessageBytes: 16384,
		Currencies: []string{"USD"},
		MasterKey:  strings.Repeat("m", 32), BlindIndexKey: strings.Repeat("i", 32),
		SignupTTL: ttl,
		topic:     theStand.NewTopic(ctx, t, 1),
	})

	brand, email := uuid.Must(uuid.NewV7()).String(), marker("email")+"@example.test"
	register := func(name string) (*playerv1.RegisterResponse, error) {
		return client.Register(ctx, &playerv1.RegisterRequest{
			IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(),
			FullName: name, Email: email, Currency: "USD",
		})
	}
	held, err := register("Held")
	if err != nil {
		t.Fatal(err)
	}
	heldID := held.GetProfile().GetPlayerId()
	if _, err := register("Too Early"); reasonOfStatus(status.Convert(err)) != ReasonEmailTaken {
		t.Fatalf("another key within PLAYER_SIGNUP_TTL of %s: %v, want EMAIL_TAKEN", ttl, err)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var expired bool
		if err := pool.QueryRow(ctx, `SELECT created_at < now() - make_interval(secs => $2) FROM player.players WHERE player_id = $1`,
			heldID, ttl.Seconds()).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		if expired {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the registration is not older than %s by the clock of the database 30 s after it was made", ttl)
		}
	}

	taken, err := register("After The TTL")
	if err != nil {
		t.Fatalf("another key once PLAYER_SIGNUP_TTL of %s has passed: %v, want the email", ttl, err)
	}
	if taken.GetProfile().GetPlayerId() == heldID {
		t.Fatalf("the sign-up after the time to live answered the expired registration %s, want a new player", heldID)
	}
	if _, err := client.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: heldID}); status.Code(err) != codes.NotFound {
		t.Fatalf("the expired registration after another key took its email: %v, want it erased", err)
	}
}

// T-0015, round 3 (tester), PR-100308: FinishRegistration finishes only a
// live registration. One erased before its login was made — a later sign-up
// took its email after PLAYER_SIGNUP_TTL while the repeat of its own sign-up
// was making the login — is NOT_FOUND, so that BFF answers 503 rather than
// 201 for a player that is gone, and its tombstone is never finished.
func TestFinishRegistrationOfAnErasedSignUpIsNotFound(t *testing.T) {
	f := newFixture(t)
	answer, err := f.signUp(newKey(), "Erased Before Its Login", marker("email")+"@example.test")
	if err != nil {
		t.Fatal(err)
	}
	id := answer.GetProfile().GetPlayerId()
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of a registration erased before its login: %v, want NOT_FOUND", err)
	}
	var finished bool
	if err := f.pool.QueryRow(f.ctx, `SELECT login_made_at IS NOT NULL FROM player.players WHERE player_id = $1`, id).Scan(&finished); err != nil {
		t.Fatal(err)
	}
	if finished {
		t.Fatal("the tombstone of an erased registration is marked finished")
	}
}

// serveForTest runs the whole service on cfg until the test ends, and
// returns a client of its API once it serves.
func serveForTest(ctx context.Context, t *testing.T, cfg Config) playerv1.PlayerServiceClient {
	t.Helper()
	var listenConfig net.ListenConfig
	admin, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		t.Fatal(err)
	}
	api, err := listenConfig.Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(runCtx, cfg, admin, api) }()
	t.Cleanup(func() {
		stop()
		if err := <-served; err != nil {
			t.Errorf("the service stopped with: %v", err)
		}
	})

	conn, err := grpc.NewClient(api.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	health := healthpb.NewHealthClient(conn)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		answer, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: playerv1.PlayerService_ServiceDesc.ServiceName})
		if err == nil && answer.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the service does not serve 30 s after its start: %v", err)
		}
	}
	return playerv1.NewPlayerServiceClient(conn)
}
