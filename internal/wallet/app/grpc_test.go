package app

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// No call waits for ever for a connection: with every server connection of
// the pool of the requests held, a call whose caller set no deadline ends
// with DEADLINE_EXCEEDED once the default deadline is over.
func TestACallWaitingForAConnectionEndsByTheDefaultDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	database, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	bouncer := theStand.NewStandPgBouncer(ctx, t, database.Database)
	topics := newTopics(t)
	newMarket().open(t, topics)
	const defaultTimeout = 300 * time.Millisecond
	service := startService(t, Config{
		TracesEndpoint:        "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:       10 * time.Second,
		PostgresDSN:           bouncer.DSN("wallet"),
		WorkerPostgresDSN:     bouncer.DSN("wallet_worker"),
		SettlementPostgresDSN: bouncer.DSN("wallet_settlement"),
		GRPCDefaultTimeout:    defaultTimeout,
		topics:                topics,
	})
	wallet, health := clients(t, service)
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

	// The ten server connections of the alias wallet, held.
	var holders []*pgx.Conn
	defer func() {
		for _, holder := range holders {
			_ = holder.Close(context.Background())
		}
	}()
	for range 10 {
		holder, err := pgx.Connect(ctx, bouncer.DSN("wallet"))
		if err == nil {
			_, err = holder.Exec(ctx, "BEGIN")
		}
		if err == nil {
			_, err = holder.Exec(ctx, "SELECT 1")
		}
		if err != nil {
			t.Fatalf("hold a server connection of wallet: %v", err)
		}
		holders = append(holders, holder)
	}

	m := newMarket()
	started := time.Now()
	_, err = wallet.GetBalance(context.Background(), &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String(), Currency: "USD"})
	took := time.Since(started)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("GetBalance with the pool held = %v, want DEADLINE_EXCEEDED", err)
	}
	// The driver lets go of a query it cancelled within a second or so.
	if took < defaultTimeout || took > 3*time.Second {
		t.Errorf("GetBalance ended after %s, want it after the default deadline of %s and soon after", took, defaultTimeout)
	}
	t.Logf("GetBalance ended after %s with %v", took, err)
}

// Every call is a server span of wallet-service, in the trace of its caller
// when the caller sent one.
func TestEveryCallIsASpanOfItsCaller(t *testing.T) {
	collector := newFakeCollector(t)
	topics := newTopics(t)
	newMarket().open(t, topics)
	service := startService(t, Config{
		TracesEndpoint:  collector.endpoint(),
		ShutdownTimeout: 10 * time.Second,
		topics:          topics,
	})
	wallet, health := clients(t, service)
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

	const callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	m := newMarket()
	ctx := metadata.AppendToOutgoingContext(context.Background(), "traceparent", "00-"+callerTrace+"-00f067aa0ba902b7-01")
	if _, err := wallet.GetBalance(ctx, &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String()}); err != nil {
		t.Fatal(err)
	}
	// A call that fails is a span too.
	if _, err := wallet.GetBet(context.Background(), &walletv1.GetBetRequest{BrandId: m.brand.String(), BetId: "no bet"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetBet = %v, want INVALID_ARGUMENT", err)
	}
	if _, err := service.stop(t); err != nil {
		t.Fatal(err)
	}
	spans := collector.spanNames(t)
	for _, want := range []string{"/pocketbook.wallet.v1.WalletService/GetBalance", "/pocketbook.wallet.v1.WalletService/GetBet"} {
		if !slices.Contains(spans, want) {
			t.Errorf("the Collector received spans %v, want one %s", spans, want)
		}
	}
	if traces := collector.traceIDsOf("/pocketbook.wallet.v1.WalletService/GetBalance"); !slices.Equal(traces, []string{callerTrace}) {
		t.Errorf("the span of GetBalance is in traces %v, want the trace of its caller %s", traces, callerTrace)
	}
	if traces := collector.traceIDsOf("/pocketbook.wallet.v1.WalletService/GetBet"); len(traces) != 1 || traces[0] == callerTrace {
		t.Errorf("the span of GetBet is in traces %v, want one trace of its own", traces)
	}
}

// The server runs as many calls of one connection at once as its limit
// lets: with two calls held in their handler and a limit of two, a third
// does not reach its handler until one of the two is let go.
func TestTheServerRunsNoMoreCallsAtOnceThanItsLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	api := &heldBalances{entered: make(chan struct{}, 3), release: make(chan struct{})}
	listener := listen(t)
	server, err := NewGRPCServer(listener, api, slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer(""), time.Minute, 2)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve()
	}()
	defer func() {
		_ = server.Shutdown(ctx)
		<-served
	}()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	wallet := walletv1.NewWalletServiceClient(conn)

	results := make(chan error, 3)
	call := func() {
		_, err := wallet.GetBalance(ctx, &walletv1.GetBalanceRequest{})
		results <- err
	}
	for range 2 {
		go call()
	}
	for range 2 {
		select {
		case <-api.entered:
		case <-ctx.Done():
			t.Fatal("two calls did not reach their handler")
		}
	}
	go call()
	select {
	case <-api.entered:
		t.Fatal("a third call reached its handler while two were held: the server does not hold its limit of two")
	case <-time.After(500 * time.Millisecond):
	}
	api.release <- struct{}{}
	select {
	case <-api.entered:
	case <-ctx.Done():
		t.Fatal("the third call did not reach its handler after one of the two was let go")
	}
	close(api.release)
	for range 3 {
		if err := <-results; err != nil {
			t.Errorf("a call = %v, want it answered", err)
		}
	}
}

// heldBalances holds every GetBalance in its handler until it is let go.
type heldBalances struct {
	walletv1.UnimplementedWalletServiceServer
	// entered is told of every call that reached its handler.
	entered chan struct{}
	// release lets one call go, or all of them once closed.
	release chan struct{}
}

func (h *heldBalances) GetBalance(ctx context.Context, _ *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	h.entered <- struct{}{}
	select {
	case <-h.release:
		return &walletv1.GetBalanceResponse{}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}
