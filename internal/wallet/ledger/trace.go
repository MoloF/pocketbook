package ledger

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName is the instrumentation scope of the spans of the ledger.
const tracerName = "github.com/MoloF/pocketbook/internal/wallet/ledger"

// startSpan starts the span of one operation, a child of the span in ctx.
// The ledger has no telemetry of its own: the span is made by the tracer
// provider of its parent, so a call made without a span, as a test of the
// ledger makes it, leaves none. The span names the kind of the operation
// and nothing else: no player and no amount.
func startSpan(ctx context.Context, kind operationKind) (context.Context, trace.Span) {
	tracer := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName)
	return tracer.Start(ctx, "ledger."+string(kind), trace.WithAttributes(attribute.String("ledger.operation", string(kind))))
}

// endSpan ends the span of an operation. A refusal is an answer of the
// ledger and leaves the span as it is; any other error marks it as one.
func endSpan(span trace.Span, err error) {
	if err != nil && !isRefusal(err) {
		span.SetStatus(otelcodes.Error, "ledger operation failed")
	}
	span.End()
}

// isRefusal reports whether err is one of the five refusals of the ledger.
func isRefusal(err error) bool {
	return errors.Is(err, ErrInsufficientFunds) || errors.Is(err, ErrKeyReused) ||
		errors.Is(err, ErrNotHeld) || errors.Is(err, ErrHoldClosed) || errors.Is(err, ErrNotSettled)
}
