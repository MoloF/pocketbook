package app

import (
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel/trace"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/grpcx"
)

// NewGRPCServer returns the gRPC server of the API on listener, with the
// health service beside it. The health service answers NOT_SERVING until
// the copy of the line has caught up with its topic. A connection runs
// maxStreams calls at once at the most. The tests of e2e/ serve the API with
// it, so that a request's path through BFF and this service is the one the
// service runs.
func NewGRPCServer(listener net.Listener, api walletv1.WalletServiceServer, logger *slog.Logger, tracer trace.Tracer, defaultTimeout time.Duration, maxStreams uint32) (*grpcx.Server, error) {
	server, err := grpcx.NewServer(listener, grpcx.Config{DefaultTimeout: defaultTimeout, MaxConcurrentStreams: maxStreams}, logger, tracer)
	if err != nil {
		return nil, err
	}
	walletv1.RegisterWalletServiceServer(server, api)
	return server, nil
}
