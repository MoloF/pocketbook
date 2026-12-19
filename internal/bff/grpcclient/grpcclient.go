// Package grpcclient opens BFF's connections to the gRPC APIs of
// wallet-service and player-service. Every call has its deadline, is a
// client span of its request's trace and carries that span to the service
// as traceparent. It is an adapter: what a refusal means to the client is
// the HTTP transport's table.
//
// The calls are written in MEC-CONTRACTS and MEC-OBSERVABILITY.
package grpcclient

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

	"github.com/MoloF/pocketbook/pkg/obs"
)

// roundRobin hands the calls to every address the name of the service
// resolves to, in turn. In the cluster the name is a headless Service, one
// address per replica; one connection to a virtual address would have put
// every call on the one replica the connection landed on. On the compose
// stand the name is one address, and the calls go as they did.
const roundRobin = `{"loadBalancingConfig": [{"round_robin": {}}]}`

// New returns the connection to the service at addr; each call through it
// ends at timeout. The connection is opened on the first call.
//
// The addresses of addr are resolved again when a connection to one of them
// breaks, not while all hold: a replica added later takes calls once BFF
// connects anew.
func New(addr string, timeout time.Duration, tracer trace.Tracer) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		// The stand's network: BFF and the service on one host, and in the
		// cluster a NetworkPolicy that lets only BFF in.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(roundRobin),
		grpc.WithChainUnaryInterceptor(interceptor(timeout, tracer)),
	)
}

func interceptor(timeout time.Duration, tracer trace.Tracer) grpc.UnaryClientInterceptor {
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
