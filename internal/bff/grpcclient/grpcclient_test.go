package grpcclient

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// countingServer is a gRPC server on the loopback that counts the calls it
// serves.
func countingServer(t *testing.T) (addr string, calls *atomic.Int64) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	calls = &atomic.Int64{}
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		calls.Add(1)
		return handler(ctx, req)
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), calls
}

// A name that resolves to two replicas gets its calls spread over both, as
// a headless Service of the cluster resolves.
func TestNew_roundRobin(t *testing.T) {
	first, firstCalls := countingServer(t)
	second, secondCalls := countingServer(t)
	replicas := manual.NewBuilderWithScheme("replicas")
	replicas.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: first}, {Addr: second}}})
	resolver.Register(replicas)

	conn, err := New("replicas:///wallet", 5*time.Second, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := healthpb.NewHealthClient(conn)
	const calls = 20
	for range calls {
		if _, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	if firstCalls.Load() == 0 || secondCalls.Load() == 0 || firstCalls.Load()+secondCalls.Load() != calls {
		t.Errorf("the replicas served %d and %d of %d calls, want both some", firstCalls.Load(), secondCalls.Load(), calls)
	}
}
