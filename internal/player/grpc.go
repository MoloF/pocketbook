package player

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"time"

	otelcodes "go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// NewGRPCServer returns the gRPC server of the API with the health service
// beside it, SERVING: the service keeps nothing in memory it would have to
// read first. A connection runs maxStreams calls at once at the most, and a
// request larger than maxMessageBytes is refused before it is read. The
// tests of e2e/ serve the API with it, so that the path of a request
// through BFF and this service is the one the service runs.
func NewGRPCServer(api playerv1.PlayerServiceServer, logger *slog.Logger, tracer trace.Tracer, defaultTimeout time.Duration, maxStreams uint32, maxMessageBytes int) (*grpc.Server, *health.Server) {
	server := grpc.NewServer(
		grpc.MaxConcurrentStreams(maxStreams),
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.ChainUnaryInterceptor(unaryInterceptor(logger, tracer, defaultTimeout)),
	)
	playerv1.RegisterPlayerServiceServer(server, api)
	healthServer := health.NewServer()
	for _, service := range []string{"", playerv1.PlayerService_ServiceDesc.ServiceName} {
		healthServer.SetServingStatus(service, healthpb.HealthCheckResponse_SERVING)
	}
	healthpb.RegisterHealthServer(server, healthServer)
	return server, healthServer
}

// unaryInterceptor wraps every call of the API, as the one of
// wallet-service does.
//
//   - It starts the server span of the call, a child of the trace of the
//     caller when its metadata carries traceparent: the log lines of the
//     call and the events it writes to the outbox carry that span on.
//   - A call whose caller set no deadline gets defaultTimeout.
//   - Every call leaves one line: the method, the code and the time. Never
//     the request or the answer: they carry personal data.
//   - A handler that panics fails its call with INTERNAL and leaves the
//     server running.
func unaryInterceptor(logger *slog.Logger, tracer trace.Tracer, defaultTimeout time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
		started := time.Now()
		if incoming, found := metadata.FromIncomingContext(ctx); found {
			if values := incoming.Get("traceparent"); len(values) > 0 {
				ctx = obs.ContextWithTraceParent(ctx, values[0])
			}
		}
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		if _, set := ctx.Deadline(); !set {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
			defer cancel()
		}
		defer func() {
			if panicValue := recover(); panicValue != nil {
				logger.ErrorContext(ctx, "grpc handler panicked",
					"method", info.FullMethod,
					"panic", fmt.Sprint(panicValue),
					"stack", string(debug.Stack()),
				)
				response, err = nil, status.Error(codes.Internal, "the request failed, try again")
			}
			code := status.Code(err)
			span.SetAttributes(semconv.RPCStatusCode(obs.GRPCCodeName(code)))
			if obs.GRPCServerFailed(code) {
				span.SetStatus(otelcodes.Error, obs.GRPCCodeName(code))
			}
			span.End()
			logger.InfoContext(ctx, "grpc request",
				"method", info.FullMethod,
				"code", code.String(),
				"duration_ms", float64(time.Since(started).Microseconds())/1000,
			)
		}()
		return handler(ctx, req)
	}
}

// serveGRPC serves the API on the listener until the server is stopped, and
// returns only what the service has to fail on. Serve answers
// grpc.ErrServerStopped when the service stopped the server before Serve
// registered the listener: ctx was cancelled or the HTTP server failed.
// Nothing else ever stops this server, so that is the stop the service
// asked for and not a failure to serve. Serve closes the listener on that
// path too, as the stop of the service promises.
func serveGRPC(server *grpc.Server, listener net.Listener) error {
	if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// stopGRPC stops the server: it takes no new calls and waits for the calls
// in flight until ctx is done, then cuts them off. It reports whether the
// calls ended within ctx. The health service says NOT_SERVING from the
// start of the stop.
func stopGRPC(ctx context.Context, server *grpc.Server, healthServer *health.Server) bool {
	healthServer.Shutdown()
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return true
	case <-ctx.Done():
		server.Stop()
		<-stopped
		return false
	}
}
