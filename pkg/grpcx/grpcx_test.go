package grpcx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	echoService = "pocketbook.test.Echo"
	echoMethod  = "/" + echoService + "/Echo"
)

// echoAPI is the API of the tests: a service written by hand, so that the
// package is tested without the contracts of any domain.
type echoAPI interface {
	echo(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: echoService,
	HandlerType: (*echoAPI)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(srv any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := &wrapperspb.StringValue{}
			if err := decode(in); err != nil {
				return nil, err
			}
			call := func(ctx context.Context, req any) (any, error) {
				return srv.(echoAPI).echo(ctx, req.(*wrapperspb.StringValue))
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: echoMethod}, call)
		},
	}},
}

// echo answers with what it was sent once release lets it, and gives up
// when its call is cut off; entered tells that a call has come in.
type echo struct {
	entered, release chan struct{}
}

func (e echo) echo(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	e.entered <- struct{}{}
	select {
	case <-e.release:
		return in, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConfig(t *testing.T) {
	valid := Config{DefaultTimeout: time.Second, MaxConcurrentStreams: 64}
	tests := []struct {
		name      string
		change    func(*Config)
		wantInErr string
	}{
		{name: "valid", change: func(*Config) {}},
		{name: "a message size", change: func(c *Config) { c.MaxRecvMsgSize = 1 << 20 }},
		{name: "no default timeout", change: func(c *Config) { c.DefaultTimeout = 0 }, wantInErr: "default timeout"},
		{name: "no limit of streams", change: func(c *Config) { c.MaxConcurrentStreams = 0 }, wantInErr: "concurrent streams"},
		{name: "a negative message size", change: func(c *Config) { c.MaxRecvMsgSize = -1 }, wantInErr: "message size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)
			err := cfg.Validate()
			if (err != nil) != (tt.wantInErr != "") || (err != nil && !strings.Contains(err.Error(), tt.wantInErr)) {
				t.Errorf("Validate = %v, want an error about %q", err, tt.wantInErr)
			}
		})
	}
}

func TestUnaryInterceptor(t *testing.T) {
	const defaultTimeout = 3 * time.Second
	refused := status.Error(codes.InvalidArgument, "stake 0 is below the minimum")
	tests := []struct {
		name         string
		deadline     time.Duration // the caller's deadline; zero sets none
		handler      func(context.Context) error
		wantCode     codes.Code
		wantDeadline time.Duration
		wantFailed   bool // the span has the status Error
		wantLines    []string
	}{
		{
			name: "a call without a deadline", handler: func(context.Context) error { return nil },
			wantCode: codes.OK, wantDeadline: defaultTimeout, wantLines: []string{"grpc request"},
		},
		{
			name: "a call with a deadline of its own", deadline: time.Second, handler: func(context.Context) error { return nil },
			wantCode: codes.OK, wantDeadline: time.Second, wantLines: []string{"grpc request"},
		},
		{
			name: "a refusal", handler: func(context.Context) error { return refused },
			wantCode: codes.InvalidArgument, wantDeadline: defaultTimeout, wantLines: []string{"grpc request"},
		},
		{
			name: "a failure of the server", handler: func(context.Context) error { return status.Error(codes.Unavailable, "the database") },
			wantCode: codes.Unavailable, wantDeadline: defaultTimeout, wantFailed: true, wantLines: []string{"grpc request"},
		},
		{
			name: "a handler that panics", handler: func(context.Context) error { panic("a nil map") },
			wantCode: codes.Internal, wantDeadline: defaultTimeout, wantFailed: true, wantLines: []string{"grpc handler panicked", "grpc request"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log bytes.Buffer
			spans := tracetest.NewSpanRecorder()
			tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test")
			intercept := unaryInterceptor(slog.New(slog.NewJSONHandler(&log, nil)), tracer, defaultTimeout)

			const caller = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("traceparent", caller))
			if tt.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.deadline)
				defer cancel()
			}
			var deadline time.Duration
			_, err := intercept(ctx, "request", &grpc.UnaryServerInfo{FullMethod: echoMethod}, func(ctx context.Context, _ any) (any, error) {
				at, _ := ctx.Deadline()
				deadline = time.Until(at)
				return "answer", tt.handler(ctx)
			})

			if got := status.Code(err); got != tt.wantCode {
				t.Errorf("the call ended with %s, want %s", got, tt.wantCode)
			}
			if deadline > tt.wantDeadline || deadline < tt.wantDeadline-time.Second {
				t.Errorf("the handler had %s, want %s", deadline, tt.wantDeadline)
			}
			checkSpan(t, spans.Ended(), tt.wantFailed)
			checkLines(t, log.String(), tt.wantLines, tt.wantCode)
		})
	}
}

// checkSpan fails the test unless the call's one server span ended, a child
// in the caller's trace, with the status Error when the server failed.
func checkSpan(t *testing.T, spans []sdktrace.ReadOnlySpan, wantFailed bool) {
	t.Helper()
	if len(spans) != 1 {
		t.Fatalf("%d spans ended, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != echoMethod || span.Parent().TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("the span %s of the trace %s, want %s of the caller's trace", span.Name(), span.Parent().TraceID(), echoMethod)
	}
	if failed := span.Status().Code.String() == "Error"; failed != wantFailed {
		t.Errorf("the span has the status %s, want Error: %t", span.Status().Code, wantFailed)
	}
}

// checkLines fails the test unless the log holds the lines named, in order,
// the last with the method and the code of the call.
func checkLines(t *testing.T, log string, want []string, code codes.Code) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(log), "\n")
	if len(lines) != len(want) {
		t.Fatalf("the log has %d lines, want %v:\n%s", len(lines), want, log)
	}
	for i, line := range lines {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		if fields["msg"] != want[i] || fields["method"] != echoMethod {
			t.Errorf("line %d is %s, want %q of %s", i+1, line, want[i], echoMethod)
		}
		if i == len(lines)-1 && fields["code"] != code.String() {
			t.Errorf("the last line has the code %v, want %s", fields["code"], code)
		}
	}
}

// The server serves its API and the health service, and stops within the
// time it is given, cutting off what outlives it.
func TestServer(t *testing.T) {
	tests := []struct {
		name string
		// stuck leaves a call in flight past the stop.
		stuck   bool
		wantErr string
	}{
		{name: "the calls end in time"},
		{name: "a call outlives the stop", stuck: true, wantErr: "stop grpc server: calls still in flight at the deadline"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := echo{entered: make(chan struct{}, 1), release: make(chan struct{})}
			server, conn := startServer(t, api)

			checkHealth(t, conn, healthpb.HealthCheckResponse_NOT_SERVING)
			server.SetServing(true)
			checkHealth(t, conn, healthpb.HealthCheckResponse_SERVING)

			answered := make(chan error, 1)
			go func() {
				answered <- conn.Invoke(t.Context(), echoMethod, wrapperspb.String("ping"), &wrapperspb.StringValue{})
			}()
			<-api.entered
			if tt.stuck {
				defer close(api.release)
			} else {
				close(api.release)
				if err := <-answered; err != nil {
					t.Fatalf("the call = %v, want an answer", err)
				}
			}

			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			err := server.Shutdown(ctx)
			if (err != nil) != (tt.wantErr != "") || (err != nil && err.Error() != tt.wantErr) {
				t.Errorf("Shutdown = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

// The stop of a service can beat the start of its gRPC server to the
// listener: the service stopped the server before Serve registered the
// listener, because its context was cancelled or another server failed.
// grpc-go then answers grpc.ErrServerStopped, the stop the service asked
// for and no failure to serve, and Serve still closes the listener.
func TestServer_shutdownFirst(t *testing.T) {
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(listener, Config{DefaultTimeout: time.Second, MaxConcurrentStreams: 2}, slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown of a server that never served = %v, want nil", err)
	}
	if err := server.Serve(); err != nil {
		t.Errorf("Serve after the stop = %v, want nil", err)
	}
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("listener.Accept() = %v, want it closed by Serve", err)
	}
}

// startServer serves api on a free port until the test ends, and returns a
// connection to it.
func startServer(t *testing.T, api echoAPI) (*Server, *grpc.ClientConn) {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, err := NewServer(listener, Config{DefaultTimeout: time.Second, MaxConcurrentStreams: 4}, logger, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	server.RegisterService(&echoDesc, api)
	served := make(chan error, 1)
	go func() { served <- server.Serve() }()
	t.Cleanup(func() {
		_ = server.Shutdown(context.Background())
		if err := <-served; err != nil {
			t.Errorf("Serve = %v after the stop, want nil", err)
		}
	})

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return server, conn
}

// checkHealth fails the test unless the server and the API both answer want.
func checkHealth(t *testing.T, conn *grpc.ClientConn, want healthpb.HealthCheckResponse_ServingStatus) {
	t.Helper()
	for _, service := range []string{"", echoService} {
		answer, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{Service: service})
		if err != nil {
			t.Fatal(err)
		}
		if got := answer.GetStatus(); got != want {
			t.Errorf("the health of %q is %s, want %s", service, got, want)
		}
	}
}

func TestReason(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "a refusal", err: Refusal(codes.FailedPrecondition, "player.pocketbook", "EMAIL_TAKEN", "the email is taken"), want: "EMAIL_TAKEN"},
		{name: "a status without a reason", err: status.Error(codes.NotFound, "no such player"), want: ""},
		{name: "no status at all", err: errors.New("the connection is gone"), want: ""},
		{name: "no error", err: nil, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Reason(tt.err); got != tt.want {
				t.Errorf("Reason = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRefusal(t *testing.T) {
	s := status.Convert(Refusal(codes.AlreadyExists, "wallet.pocketbook", "BRAND_EXISTS", "the brand exists"))
	if s.Code() != codes.AlreadyExists || s.Message() != "the brand exists" {
		t.Errorf("Refusal = %s %q, want AlreadyExists with its message", s.Code(), s.Message())
	}
	if len(s.Details()) != 1 {
		t.Fatalf("the refusal has %d details, want its ErrorInfo", len(s.Details()))
	}
	if Reason(s.Err()) != "BRAND_EXISTS" {
		t.Errorf("the reason of the refusal is %q, want BRAND_EXISTS", Reason(s.Err()))
	}
}
