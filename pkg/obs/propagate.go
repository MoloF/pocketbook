package obs

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
)

// A trace crosses a boundary that is not a call, a row of the outbox or a
// Kafka message, as one string: the W3C traceparent header. The two
// functions below turn the trace of a context into that string and back.

// traceParentKey is the name the W3C propagator reads and writes.
const traceParentKey = "traceparent"

// TraceParent returns the trace of ctx as a traceparent value, to be stored
// or sent with a message. It returns "" when ctx carries no trace.
func TraceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get(traceParentKey)
}

// ContextWithTraceParent returns ctx continuing the trace that traceParent
// names: a log line written with it carries the trace_id, a span started
// from it belongs to the trace. A value that is not a traceparent, the empty
// one included, leaves ctx as it is.
func ContextWithTraceParent(ctx context.Context, traceParent string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{traceParentKey: traceParent})
}
