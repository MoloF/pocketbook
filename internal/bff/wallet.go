package bff

import (
	"context"
	"time"

	otelcodes "go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// newGRPCClient returns the connection to the gRPC API of a service at addr:
// wallet-service or player-service. Every call through it has the deadline
// timeout, is a client span of the trace of its request and carries that
// span to the service as traceparent in its metadata, where the interceptor
// of the service reads it (MEC-OBSERVABILITY). The connection is opened on
// the first call.
func newGRPCClient(addr string, timeout time.Duration, tracer trace.Tracer) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		// The network of the stand: BFF and the service on one host, and in
		// the cluster a NetworkPolicy that lets only BFF in (MEC-BFF).
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(callInterceptor(timeout, tracer)),
	)
}

// callInterceptor wraps every call of a service.
func callInterceptor(timeout time.Duration, tracer trace.Tracer) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// BFF never waits without a deadline: a call that runs over it ends
		// with DEADLINE_EXCEEDED, which the client sees as 504.
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		ctx, span := tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", obs.TraceParent(ctx))

		err := invoker(ctx, method, req, reply, cc, opts...)
		code := status.Code(err)
		span.SetAttributes(semconv.RPCStatusCode(obs.GRPCCodeName(code)))
		if obs.GRPCServerFailed(code) {
			span.SetStatus(otelcodes.Error, obs.GRPCCodeName(code))
		}
		return err
	}
}

// wallet is the part of WalletService BFF calls.
type wallet = walletv1.WalletServiceClient
