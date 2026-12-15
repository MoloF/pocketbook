package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// A call whose caller set no deadline gets the default one; a call that
// has a deadline keeps it, shorter or longer.
//
// The times are hundreds of milliseconds apart: a loaded runner with the
// race detector may wake a timer a hundred or two late, and each row has to
// tell one deadline from the next all the same.
func TestACallWithoutADeadlineGetsTheDefaultOne(t *testing.T) {
	const defaultTimeout = time.Second
	interceptor := unaryInterceptor(slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer(""), defaultTimeout)
	info := &grpc.UnaryServerInfo{FullMethod: "/pocketbook.wallet.v1.WalletService/GetBalance"}
	// The handler works for 2 s, or until its context ends.
	handler := func(ctx context.Context, _ any) (any, error) {
		select {
		case <-time.After(2 * time.Second):
			return "done", nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	tests := []struct {
		name     string
		deadline time.Duration // zero: none
		want     codes.Code
		within   time.Duration
	}{
		// Ended by the default, long before the handler would end.
		{name: "no deadline", want: codes.DeadlineExceeded, within: defaultTimeout + 500*time.Millisecond},
		// Ended by the deadline of the caller, long before the default.
		{name: "a shorter deadline of the caller", deadline: 100 * time.Millisecond, want: codes.DeadlineExceeded, within: 600 * time.Millisecond},
		// Not ended by the default: the handler answers at 2 s.
		{name: "a longer deadline of the caller", deadline: 4 * time.Second, want: codes.OK, within: 3 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			if tt.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.deadline)
				defer cancel()
			}
			started := time.Now()
			_, err := interceptor(ctx, nil, info, handler)
			took := time.Since(started)
			if status.Code(err) != tt.want {
				t.Errorf("the call = %v, want %s", err, tt.want)
			}
			if took > tt.within {
				t.Errorf("the call took %s, want it within %s", took, tt.within)
			}
		})
	}
}

// The span of a call has one attribute, the code of the answer, and is
// marked as an error only when the server failed the call: a request the
// client got wrong, a key in use or reused, a bet or a player not found are
// answers, and a trace kept for each of them would fill the Collector.
func TestTheSpanOfACallIsAnErrorOnlyWhenTheServerFailed(t *testing.T) {
	tests := []struct {
		code      codes.Code
		panics    bool
		wantName  string
		wantError bool
	}{
		{code: codes.OK, wantName: "OK"},
		{code: codes.Canceled, wantName: "CANCELLED"},
		{code: codes.Unknown, wantName: "UNKNOWN", wantError: true},
		{code: codes.InvalidArgument, wantName: "INVALID_ARGUMENT"},
		{code: codes.DeadlineExceeded, wantName: "DEADLINE_EXCEEDED", wantError: true},
		{code: codes.NotFound, wantName: "NOT_FOUND"},
		{code: codes.AlreadyExists, wantName: "ALREADY_EXISTS"},
		{code: codes.PermissionDenied, wantName: "PERMISSION_DENIED"},
		{code: codes.ResourceExhausted, wantName: "RESOURCE_EXHAUSTED"},
		{code: codes.FailedPrecondition, wantName: "FAILED_PRECONDITION"},
		{code: codes.Aborted, wantName: "ABORTED"},
		{code: codes.OutOfRange, wantName: "OUT_OF_RANGE"},
		{code: codes.Unimplemented, wantName: "UNIMPLEMENTED", wantError: true},
		{code: codes.Internal, wantName: "INTERNAL", wantError: true},
		{code: codes.Unavailable, wantName: "UNAVAILABLE", wantError: true},
		{code: codes.DataLoss, wantName: "DATA_LOSS", wantError: true},
		{code: codes.Unauthenticated, wantName: "UNAUTHENTICATED"},
		{code: codes.Code(99), wantName: "99"},
		// A handler that panics: the call is INTERNAL.
		{code: codes.Internal, panics: true, wantName: "INTERNAL", wantError: true},
	}
	const method = "/pocketbook.wallet.v1.WalletService/PlaceBet"
	for _, tt := range tests {
		name := tt.wantName
		if tt.panics {
			name = "a panic"
		}
		t.Run(name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			interceptor := unaryInterceptor(slog.New(slog.NewTextHandler(io.Discard, nil)), provider.Tracer(""), time.Second)
			handler := func(context.Context, any) (any, error) {
				if tt.panics {
					panic("boom")
				}
				if tt.code == codes.OK {
					return "done", nil
				}
				return nil, status.Error(tt.code, "the answer")
			}
			if _, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, handler); status.Code(err) != tt.code {
				t.Fatalf("the call = %v, want %s", err, tt.code)
			}
			spans := recorder.Ended()
			if len(spans) != 1 {
				t.Fatalf("%d spans ended, want 1", len(spans))
			}
			span := spans[0]
			if span.Name() != method || span.SpanKind() != trace.SpanKindServer {
				t.Errorf("the span is %q of kind %s, want %q of kind server", span.Name(), span.SpanKind(), method)
			}
			want := []attribute.KeyValue{attribute.String("rpc.status_code", tt.wantName)}
			if got := span.Attributes(); !slices.Equal(got, want) {
				t.Errorf("the span has the attributes %v, want only %v", got, want)
			}
			if isError := span.Status().Code == otelcodes.Error; isError != tt.wantError {
				t.Errorf("the span is an error: %v, want %v (status %+v)", isError, tt.wantError, span.Status())
			}
		})
	}
}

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
	waitFor(t, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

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
	waitFor(t, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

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
	server, _ := NewGRPCServer(api, slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer(""), time.Minute, 2)
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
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

// The stop of the service can beat the start of its gRPC server to the
// listener: the service stopped the server before Serve registered the
// listener, because ctx was cancelled or the HTTP server failed. grpc-go
// then answers grpc.ErrServerStopped, which is the stop the service itself
// asked for and not a failure to serve, and closes the listener the stop
// of the service promises to leave closed.
func TestServeGRPCStartedAfterTheStop(t *testing.T) {
	server, healthServer := NewGRPCServer(
		walletv1.UnimplementedWalletServiceServer{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		noop.NewTracerProvider().Tracer(""),
		time.Minute,
		2,
	)
	if !stopGRPC(context.Background(), server, healthServer) {
		t.Fatal("stopGRPC reported calls in flight on a server that never served")
	}

	listener := listen(t)
	if err := serveGRPC(server, listener); err != nil {
		t.Errorf("serveGRPC after the stop = %v, want a clean stop", err)
	}
	// serve closes both of its listeners before it returns; on this path
	// only Serve closes this one.
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("listener.Accept() = %v, want it closed by serveGRPC", err)
	}
}
