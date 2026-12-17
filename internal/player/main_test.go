package player

import (
	"bytes"
	"context"
	"encoding/hex"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests here run the whole service on a stand database built by its
// whole history and reached through PgBouncer under its role, against a
// Kafka topic of their own. The scenarios are tested in app.

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../.."

// testTimeout bounds the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "player",
			Histories: standtest.ServiceHistories("player", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// testConfig is the service on free ports, a database of its own and a
// topic of its own, with the stand's defaults otherwise.
func testConfig(ctx context.Context, t *testing.T) Config {
	t.Helper()
	return Config{
		AdminAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		TracesEndpoint:  "http://127.0.0.1:1/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     theStand.NewDatabase(ctx, t), PostgresPoolMaxConns: 5, MaxInFlight: 2,
		KafkaBrokers:       theStand.KafkaBrokers(t),
		GRPCDefaultTimeout: 5 * time.Second, GRPCMaxConcurrentStreams: 64, GRPCMaxMessageBytes: 16384,
		Currencies: []string{"USD"},
		SignupTTL:  24 * time.Hour,
		MasterKey:  strings.Repeat("m", 32), BlindIndexKey: strings.Repeat("i", 32),
		topic: theStand.NewTopic(ctx, t, 3),
	}
}

// running is the service a test runs.
type running struct {
	client playerv1.PlayerServiceClient
	// admin is where /healthz and /metrics are served.
	admin string
}

// serveForTest runs the whole service on cfg until the test ends, checks
// that it stopped cleanly, and returns a client of its API once it serves.
func serveForTest(ctx context.Context, t *testing.T, cfg Config) running {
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
	return running{client: playerv1.NewPlayerServiceClient(conn), admin: admin.Addr().String()}
}

// marker is a value no table, event or log may hold in the clear.
func marker(kind string) string {
	return "marker" + kind + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")[:12]
}

// newID is a new player's, brand's or sign-up key's id.
func newID() string {
	return uuid.Must(uuid.NewV7()).String()
}

// noForms fails the test when data holds a value as it is or in hex.
func noForms(t *testing.T, where string, data []byte, values ...string) {
	t.Helper()
	for _, value := range values {
		for _, form := range []string{value, hex.EncodeToString([]byte(value)), strings.ToUpper(hex.EncodeToString([]byte(value)))} {
			if bytes.Contains(data, []byte(form)) {
				t.Errorf("%s holds a personal value (%d bytes) in the clear or in hex", where, len(value))
			}
		}
	}
}
