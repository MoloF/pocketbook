package grpcapi

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The server runs as many calls of one connection at once as its limit
// lets: with two calls held in their handler and a limit of two, a third
// does not reach its handler until one of the two is let go.
func TestNewGRPCServer_streamLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	api := &heldBalances{entered: make(chan struct{}, 3), release: make(chan struct{})}
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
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
