package grpcx

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A call whose caller set no deadline gets the default one; a call that
// has a deadline keeps it, shorter or longer.
//
// The times are hundreds of milliseconds apart: a loaded runner with the
// race detector may wake a timer a hundred or two late, and each row has to
// tell one deadline from the next all the same.
func TestUnaryInterceptor_deadline(t *testing.T) {
	const defaultTimeout = time.Second
	interceptor := unaryInterceptor(slog.New(slog.NewTextHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer(""), defaultTimeout)
	info := &grpc.UnaryServerInfo{FullMethod: echoMethod}
	// The handler works for 2 s, or until its context ends.
	handler := func(ctx context.Context, _ any) (any, error) {
		select {
		case <-time.After(2 * time.Second):
			return "done", nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	tests := []struct {
		name     string
		deadline time.Duration // zero: none
		want     codes.Code
		within   time.Duration
	}{
		// Ended by the default, long before the handler would end.
		{name: "no deadline", want: codes.DeadlineExceeded, within: defaultTimeout + 500*time.Millisecond},
		// Ended by the deadline of the caller, long before the default.
		{name: "a shorter deadline of the caller", deadline: 100 * time.Millisecond, want: codes.DeadlineExceeded, within: 600 * time.Millisecond},
		// Not ended by the default: the handler answers at 2 s.
		{name: "a longer deadline of the caller", deadline: 4 * time.Second, want: codes.OK, within: 3 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			if tt.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.deadline)
				defer cancel()
			}
			started := time.Now()
			_, err := interceptor(ctx, nil, info, handler)
			took := time.Since(started)
			if status.Code(err) != tt.want {
				t.Errorf("the call = %v, want %s", err, tt.want)
			}
			if took > tt.within {
				t.Errorf("the call took %s, want it within %s", took, tt.within)
			}
		})
	}
}

// A call's span has one attribute, the answer's code, and is marked as an
// error only when the server failed the call: a request the
// client got wrong, a key in use or reused, a bet or a player not found are
// answers, and a trace kept for each of them would fill the Collector.
func TestUnaryInterceptor_spanStatus(t *testing.T) {
	tests := []struct {
		code      codes.Code
		panics    bool
		wantName  string
		wantError bool
	}{
		{code: codes.OK, wantName: "OK"},
		{code: codes.Canceled, wantName: "CANCELLED"},
		{code: codes.Unknown, wantName: "UNKNOWN", wantError: true},
		{code: codes.InvalidArgument, wantName: "INVALID_ARGUMENT"},
		{code: codes.DeadlineExceeded, wantName: "DEADLINE_EXCEEDED", wantError: true},
		{code: codes.NotFound, wantName: "NOT_FOUND"},
		{code: codes.AlreadyExists, wantName: "ALREADY_EXISTS"},
		{code: codes.PermissionDenied, wantName: "PERMISSION_DENIED"},
		{code: codes.ResourceExhausted, wantName: "RESOURCE_EXHAUSTED"},
		{code: codes.FailedPrecondition, wantName: "FAILED_PRECONDITION"},
		{code: codes.Aborted, wantName: "ABORTED"},
		{code: codes.OutOfRange, wantName: "OUT_OF_RANGE"},
		{code: codes.Unimplemented, wantName: "UNIMPLEMENTED", wantError: true},
		{code: codes.Internal, wantName: "INTERNAL", wantError: true},
		{code: codes.Unavailable, wantName: "UNAVAILABLE", wantError: true},
		{code: codes.DataLoss, wantName: "DATA_LOSS", wantError: true},
		{code: codes.Unauthenticated, wantName: "UNAUTHENTICATED"},
		{code: codes.Code(99), wantName: "99"},
		// A handler that panics: the call is INTERNAL.
		{code: codes.Internal, panics: true, wantName: "INTERNAL", wantError: true},
	}
	const method = echoMethod
	for _, tt := range tests {
		name := tt.wantName
		if tt.panics {
			name = "a panic"
		}
		t.Run(name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			interceptor := unaryInterceptor(slog.New(slog.NewTextHandler(io.Discard, nil)), provider.Tracer(""), time.Second)
			handler := func(context.Context, any) (any, error) {
				if tt.panics {
					panic("boom")
				}
				if tt.code == codes.OK {
					return "done", nil
				}
				return nil, status.Error(tt.code, "the answer")
			}
			if _, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, handler); status.Code(err) != tt.code {
				t.Fatalf("the call = %v, want %s", err, tt.code)
			}
			spans := recorder.Ended()
			if len(spans) != 1 {
				t.Fatalf("%d spans ended, want 1", len(spans))
			}
			span := spans[0]
			if span.Name() != method || span.SpanKind() != trace.SpanKindServer {
				t.Errorf("the span is %q of kind %s, want %q of kind server", span.Name(), span.SpanKind(), method)
			}
			want := []attribute.KeyValue{attribute.String("rpc.status_code", tt.wantName)}
			if got := span.Attributes(); !slices.Equal(got, want) {
				t.Errorf("the span has the attributes %v, want only %v", got, want)
			}
			if isError := span.Status().Code == otelcodes.Error; isError != tt.wantError {
				t.Errorf("the span is an error: %v, want %v (status %+v)", isError, tt.wantError, span.Status())
			}
		})
	}
}
