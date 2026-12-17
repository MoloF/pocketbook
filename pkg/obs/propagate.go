package obs

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
)

// A trace crosses a boundary that is not a call, such as an outbox row or a
// Kafka message, as one string: the W3C traceparent header. The functions
// below turn a context's trace into that string and back.

// traceParentKey is the name the W3C propagator reads and writes.
const traceParentKey = "traceparent"

// TraceParent returns ctx's trace as a traceparent value to store or send
// with a message, or "" when ctx carries no trace.
func TraceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get(traceParentKey)
}

// ContextWithTraceParent returns ctx continuing the trace traceParent
// names: a log line written with it carries the trace_id, and a span
// started from it joins the trace. Any other value, empty included, leaves
// ctx as it is.
func ContextWithTraceParent(ctx context.Context, traceParent string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{traceParentKey: traceParent})
}
