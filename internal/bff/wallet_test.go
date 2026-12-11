package bff

import (
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// BFF never waits for wallet-service longer than BFF_WALLET_TIMEOUT: the
// service gets the deadline with the call, and a call it does not answer
// ends at that deadline as DEADLINE_EXCEEDED, which the client gets as 504
// long before the answer to it would be cut off.
func TestACallOfTheWalletEndsAtItsDeadline(t *testing.T) {
	const timeout = 300 * time.Millisecond
	b := newBFF(t, options{})
	stuck := &stuckWallet{deadlines: make(chan time.Duration, 1)}
	server := grpc.NewServer()
	walletv1.RegisterWalletServiceServer(server, stuck)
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
	conn, err := newWalletClient(listener.Addr().String(), timeout, noop.NewTracerProvider().Tracer(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	b.api.wallet = walletv1.NewWalletServiceClient(conn)

	started := time.Now()
	got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: player(b.now).sign(t)})
	elapsed := time.Since(started)
	if got != http.StatusGatewayTimeout || !strings.Contains(body, codeDeadlineExceeded) {
		t.Errorf("status %d, body %s, want 504 %s", got, body, codeDeadlineExceeded)
	}
	// The answer to the client is cut off after WriteTimeout, 10 s here: a
	// call without a deadline of its own would run that long.
	if elapsed > 3*time.Second {
		t.Errorf("the answer came %s after the request, want about %s", elapsed, timeout)
	}
	select {
	case left := <-stuck.deadlines:
		if left <= 0 || left > timeout {
			t.Errorf("the service got the call with %s left, want %s at the most", left, timeout)
		}
	default:
		t.Error("the call did not reach the service")
	}
}

// stuckWallet answers no GetBalance: it waits until the call is over and
// tells how long the call had when it came.
type stuckWallet struct {
	walletv1.UnimplementedWalletServiceServer
	deadlines chan time.Duration
}

func (s *stuckWallet) GetBalance(ctx context.Context, _ *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	var left time.Duration
	if deadline, found := ctx.Deadline(); found {
		left = time.Until(deadline)
	}
	s.deadlines <- left
	<-ctx.Done()
	return nil, status.FromContextError(ctx.Err()).Err()
}
