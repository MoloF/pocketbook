package player

import (
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel/trace"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/grpcx"
)

// NewGRPCServer returns the gRPC server of the API on listener, with the
// health service beside it, SERVING: the service keeps nothing in memory it
// would have to read first. A connection runs maxStreams calls at once at
// the most, and a request larger than maxMessageBytes is refused before it
// is read. The log line of a call never holds the request or the answer:
// they carry personal data.
func NewGRPCServer(listener net.Listener, api playerv1.PlayerServiceServer, logger *slog.Logger, tracer trace.Tracer, defaultTimeout time.Duration, maxStreams uint32, maxMessageBytes int) (*grpcx.Server, error) {
	server, err := grpcx.NewServer(listener, grpcx.Config{
		DefaultTimeout:       defaultTimeout,
		MaxConcurrentStreams: maxStreams,
		MaxRecvMsgSize:       maxMessageBytes,
	}, logger, tracer)
	if err != nil {
		return nil, err
	}
	playerv1.RegisterPlayerServiceServer(server, api)
	server.SetServing(true)
	return server, nil
}
