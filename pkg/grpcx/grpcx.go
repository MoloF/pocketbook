// Package grpcx is the gRPC side of a service: a server whose every call
// passes one interceptor, with the health service beside the API, and the
// refusals a client tells apart by their reason.
//
// The interceptor gives a call its server span in the caller's trace, a
// deadline when the caller set none, one log line and a recovery from a
// panic. The line names the method, the code and the time, never the request
// or the answer: they may carry personal data.
//
// Process plumbing (MEC-PACKAGES).
package grpcx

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
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// Config is the configuration of a Server.
type Config struct {
	// DefaultTimeout is the deadline of a call whose caller set none: no
	// call waits for ever, for a connection of a pool or anything else.
	DefaultTimeout time.Duration
	// MaxConcurrentStreams is the most calls one connection runs at once;
	// a call above it waits at its client, within its deadline.
	MaxConcurrentStreams uint32
	// MaxRecvMsgSize is the largest request read, in bytes; a larger one is
	// refused before it is read. Zero keeps the 4 MiB of grpc-go.
	MaxRecvMsgSize int
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c Config) Validate() error {
	switch {
	case c.DefaultTimeout <= 0:
		return errors.New("grpc default timeout: must be positive")
	// grpc-go takes zero for "no limit".
	case c.MaxConcurrentStreams == 0:
		return errors.New("grpc max concurrent streams: must be positive")
	case c.MaxRecvMsgSize < 0:
		return errors.New("grpc max message size: must not be negative")
	}
	return nil
}

// Server is a gRPC server on its listener, with the health service beside
// the services it serves. The health service answers NOT_SERVING until
// SetServing(true), for the server as a whole and for every service.
type Server struct {
	server   *grpc.Server
	health   *health.Server
	listener net.Listener
	// services are what the health service answers for: "", the server as
	// a whole, and every service registered.
	services []string
	serving  bool
}

// NewServer returns a server that will serve on listener.
func NewServer(listener net.Listener, cfg Config, logger *slog.Logger, tracer trace.Tracer) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	options := []grpc.ServerOption{
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.ChainUnaryInterceptor(unaryInterceptor(logger, tracer, cfg.DefaultTimeout)),
	}
	if cfg.MaxRecvMsgSize > 0 {
		options = append(options, grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize))
	}
	s := &Server{
		server:   grpc.NewServer(options...),
		health:   health.NewServer(),
		listener: listener,
		services: []string{""},
	}
	healthpb.RegisterHealthServer(s.server, s.health)
	s.SetServing(false)
	return s, nil
}

// RegisterService registers an API service; the service's generated
// Register function calls it. The health service answers for the service
// from then on. It is called before Serve.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	s.server.RegisterService(desc, impl)
	s.services = append(s.services, desc.ServiceName)
	s.SetServing(s.serving)
}

// SetServing sets what the health service answers for the server and for
// every service.
func (s *Server) SetServing(serving bool) {
	s.serving = serving
	answer := healthpb.HealthCheckResponse_NOT_SERVING
	if serving {
		answer = healthpb.HealthCheckResponse_SERVING
	}
	for _, service := range s.services {
		s.health.SetServingStatus(service, answer)
	}
}

// Serve serves until Shutdown and returns nil after it, also when Shutdown
// came first: then Serve closes the listener and returns at once.
func (s *Server) Serve() error {
	if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve grpc: %w", err)
	}
	return nil
}

// Shutdown stops taking calls, the health service answering NOT_SERVING
// from then on, and waits for the calls in flight until ctx is done, then
// cuts them off. grpc-go waits for every handler to return even then: a
// handler that ignores the end of its context holds the stop up.
func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()
	stopped := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return nil
	case <-ctx.Done():
		s.server.Stop()
		<-stopped
		return errors.New("stop grpc server: calls still in flight at the deadline")
	}
}

// unaryInterceptor wraps every call. A call whose metadata carries
// traceparent is a child of its caller's trace, so its log lines and the
// events it writes carry that trace on. A handler that panics fails its call
// with INTERNAL and leaves the server running.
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
					"method", info.FullMethod, "panic", fmt.Sprint(panicValue), "stack", string(debug.Stack()))
				response, err = nil, status.Error(codes.Internal, "the request failed, try again")
			}
			code := status.Code(err)
			// The method is the name of the span; the code is its one
			// attribute.
			span.SetAttributes(semconv.RPCStatusCode(obs.GRPCCodeName(code)))
			if obs.GRPCServerFailed(code) {
				span.SetStatus(otelcodes.Error, obs.GRPCCodeName(code))
			}
			span.End()
			logger.InfoContext(ctx, "grpc request",
				"method", info.FullMethod, "code", code.String(), "duration_ms", float64(time.Since(started).Microseconds())/1000)
		}()
		return handler(ctx, req)
	}
}

// Refusal returns a status of code whose ErrorInfo carries reason, the code
// a client branches on, in domain: the service that refuses.
func Refusal(code codes.Code, domain, reason, message string) error {
	plain := status.New(code, message)
	detailed, err := plain.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: domain})
	if err != nil {
		return plain.Err()
	}
	return detailed.Err()
}

// Reason returns the reason in the ErrorInfo of err's status, "" when it has
// none.
func Reason(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}
