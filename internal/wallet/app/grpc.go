package app

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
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

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// newGRPCServer returns the gRPC server of the API with the health service
// beside it. The health service answers NOT_SERVING until the copy of the
// line has caught up with its topic.
func newGRPCServer(api walletv1.WalletServiceServer, logger *slog.Logger, tracer trace.Tracer, defaultTimeout time.Duration) (*grpc.Server, *health.Server) {
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(unaryInterceptor(logger, tracer, defaultTimeout)))
	walletv1.RegisterWalletServiceServer(server, api)
	healthServer := health.NewServer()
	setServing(healthServer, false)
	healthpb.RegisterHealthServer(server, healthServer)
	return server, healthServer
}

// setServing sets the status of the whole server, the service "", and of
// WalletService.
func setServing(healthServer *health.Server, serving bool) {
	status := healthpb.HealthCheckResponse_NOT_SERVING
	if serving {
		status = healthpb.HealthCheckResponse_SERVING
	}
	for _, service := range []string{"", walletv1.WalletService_ServiceDesc.ServiceName} {
		healthServer.SetServingStatus(service, status)
	}
}

// unaryInterceptor wraps every call of the API.
//
//   - It starts the server span of the call, a child of the trace of the
//     caller when its metadata carries traceparent: the log lines of the
//     call and the events it writes to the outbox carry that span on.
//   - A call whose caller set no deadline gets defaultTimeout: no call waits
//     for ever, for a connection of the pool or for anything else.
//   - Every call leaves one line, as an HTTP request does: the method, the
//     code and the time.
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
			// The span has one attribute, the code of the answer
			// (MEC-OBSERVABILITY): the method is its name.
			span.SetAttributes(semconv.RPCStatusCode(codeName(code)))
			if serverFailed(code) {
				span.SetStatus(otelcodes.Error, codeName(code))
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

// serverFailed tells the codes by which the server failed a call: they mark
// its span as an error, as a 5xx does over HTTP, and the Collector keeps the
// trace. The other codes answer a request the client got wrong or sent at a
// bad time, a key in use or reused among them, and are no error of the
// server, as the conventions of OpenTelemetry for a gRPC server have it: a
// refusal by a rule is not even a code but an answer.
func serverFailed(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

// codeNames are the names gRPC gives its codes, which rpc.status_code
// carries; Code.String of grpc-go spells them its own way.
var codeNames = map[codes.Code]string{
	codes.OK:                 "OK",
	codes.Canceled:           "CANCELLED",
	codes.Unknown:            "UNKNOWN",
	codes.InvalidArgument:    "INVALID_ARGUMENT",
	codes.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	codes.NotFound:           "NOT_FOUND",
	codes.AlreadyExists:      "ALREADY_EXISTS",
	codes.PermissionDenied:   "PERMISSION_DENIED",
	codes.ResourceExhausted:  "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION",
	codes.Aborted:            "ABORTED",
	codes.OutOfRange:         "OUT_OF_RANGE",
	codes.Unimplemented:      "UNIMPLEMENTED",
	codes.Internal:           "INTERNAL",
	codes.Unavailable:        "UNAVAILABLE",
	codes.DataLoss:           "DATA_LOSS",
	codes.Unauthenticated:    "UNAUTHENTICATED",
}

// codeName is the name of the code, its number for a code gRPC does not
// name.
func codeName(code codes.Code) string {
	if name, found := codeNames[code]; found {
		return name
	}
	return strconv.Itoa(int(code))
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
