package player

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The whole service on a database and a topic of the test: the gRPC API
// with its health and its limit of a message, the relay that carries
// PlayerUpdated to Kafka with the header of its type and no personal data,
// the metrics of its pool and its outbox, and a clean stop.
func TestTheServiceServesAndPublishes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	topic := theStand.NewTopic(ctx, t, 3)
	cfg := Config{
		AdminAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		TracesEndpoint:  "http://127.0.0.1:1/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     theStand.NewDatabase(ctx, t), PostgresPoolMaxConns: 5, MaxInFlight: 2,
		KafkaBrokers:       theStand.KafkaBrokers(t),
		GRPCDefaultTimeout: 5 * time.Second, GRPCMaxConcurrentStreams: 64, GRPCMaxMessageBytes: 16384,
		Currencies: []string{"USD"},
		MasterKey:  strings.Repeat("m", 32), BlindIndexKey: strings.Repeat("i", 32),
		topic: topic,
	}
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
	defer func() {
		stop()
		if err := <-served; err != nil {
			t.Errorf("the service stopped with: %v", err)
		}
	}()

	conn, err := grpc.NewClient(api.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	health := healthpb.NewHealthClient(conn)
	client := playerv1.NewPlayerServiceClient(conn)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		answer, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: playerv1.PlayerService_ServiceDesc.ServiceName})
		if err == nil && answer.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the service does not serve 30 s after its start: %v", err)
		}
	}

	brand, player := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	name, email := marker("name"), marker("email")+"@example.test"
	if _, err := client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: player, FullName: name, Email: email, Currency: "USD"}); err != nil {
		t.Fatal(err)
	}
	_, err = client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: strings.Repeat("x", 17<<10), Email: "a@b.test", Currency: "USD"})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("a request of 17 KiB = %v, want RESOURCE_EXHAUSTED", err)
	}

	records := readUntil(ctx, t, topic, func(records []*kgo.Record) bool { return len(records) >= 1 })
	record := records[0]
	if string(record.Key) != player || header(record, kafkax.HeaderEventType) != "pocketbook.player.v1.PlayerUpdated" {
		t.Fatalf("the record has the key %s and the type %q", record.Key, header(record, kafkax.HeaderEventType))
	}
	event := &playerv1.PlayerUpdated{}
	if err := proto.Unmarshal(record.Value, event); err != nil {
		t.Fatal(err)
	}
	if event.GetPlayerId() != player || event.GetEnvelope().GetBrandId() != brand || event.GetEnvelope().GetEntityVersion() != 1 ||
		event.GetStatus() != playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE || event.GetCurrency() != "USD" {
		t.Fatalf("the event is %v", event)
	}
	noForms(t, "the record", record.Value, name, email)

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin.Addr().String()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		`db_pool_max_connections{pool="player"} 5`,
		`db_pool_acquire_wait_seconds_total{pool="player"}`,
		"outbox_oldest_age_seconds",
		"watchdog_stalls_total",
	} {
		if !strings.Contains(string(body), line) {
			t.Errorf("/metrics has no %s", line)
		}
	}
}

// readUntil reads the topic from its start until done says it has seen
// enough, or fails the test after a deadline in seconds.
func readUntil(ctx context.Context, t *testing.T, topic string, done func(records []*kgo.Record) bool) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var records []*kgo.Record
	for !done(records) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s: %d records read before the deadline, not what the test waits for", topic, len(records))
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func header(r *kgo.Record, name string) string {
	for _, h := range r.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}

// The stop of the service can beat the start of its gRPC server to the
// listener: the service stopped the server before Serve registered the
// listener, because ctx was cancelled or the HTTP server failed. grpc-go
// then answers grpc.ErrServerStopped, which is the stop the service itself
// asked for and not a failure to serve, and closes the listener the stop
// of the service promises to leave closed.
func TestServeGRPCStartedAfterTheStop(t *testing.T) {
	server, healthServer := NewGRPCServer(
		playerv1.UnimplementedPlayerServiceServer{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		noop.NewTracerProvider().Tracer(""),
		time.Minute,
		2,
		16<<10,
	)
	if !stopGRPC(context.Background(), server, healthServer) {
		t.Fatal("stopGRPC reported calls in flight on a server that never served")
	}

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if err := serveGRPC(server, listener); err != nil {
		t.Errorf("serveGRPC after the stop = %v, want a clean stop", err)
	}
	// serve closes both of its listeners before it returns; on this path
	// only Serve closes this one.
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("listener.Accept() = %v, want it closed by serveGRPC", err)
	}
}
