package ledger

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName is the ledger spans' instrumentation scope.
const tracerName = "github.com/MoloF/pocketbook/internal/wallet/ledger"

// startSpan starts an operation's span as a child of the one in ctx. The
// ledger has no telemetry of its own and uses the parent's tracer provider,
// so a call without a span, as a ledger test makes it, leaves none. The span
// names the operation kind and nothing else: no player, no amount.
func startSpan(ctx context.Context, kind operationKind) (context.Context, trace.Span) {
	tracer := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName)
	return tracer.Start(ctx, "ledger."+string(kind), trace.WithAttributes(attribute.String("ledger.operation", string(kind))))
}

// endSpan ends an operation's span. A refusal is an answer and leaves the
// span as it is; any other error marks it as an error.
func endSpan(span trace.Span, err error) {
	if err != nil && !isRefusal(err) {
		span.SetStatus(otelcodes.Error, "ledger operation failed")
	}
	span.End()
}

// isRefusal reports whether err is one of the ledger's five refusals.
func isRefusal(err error) bool {
	return errors.Is(err, ErrInsufficientFunds) || errors.Is(err, ErrKeyReused) ||
		errors.Is(err, ErrNotHeld) || errors.Is(err, ErrHoldClosed) || errors.Is(err, ErrNotSettled)
}
