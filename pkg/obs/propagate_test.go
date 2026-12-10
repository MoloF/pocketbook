package obs

import (
	"bytes"
	"context"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestTraceParent(t *testing.T) {
	t.Run("a context with a trace", func(t *testing.T) {
		got := TraceParent(contextWithSpan(t))
		// version, trace_id, span_id, flags: the span is not sampled.
		want := "00-" + testTraceID + "-" + testSpanID + "-00"
		if got != want {
			t.Errorf("TraceParent = %q, want %q", got, want)
		}
	})
	t.Run("a context without a trace", func(t *testing.T) {
		if got := TraceParent(context.Background()); got != "" {
			t.Errorf("TraceParent = %q, want it empty", got)
		}
	})
}

func TestContextWithTraceParent(t *testing.T) {
	tests := []struct {
		name        string
		traceParent string
		wantTraceID string // empty: the context carries no trace
	}{
		{
			name:        "the value TraceParent returned",
			traceParent: TraceParent(contextWithSpan(t)),
			wantTraceID: testTraceID,
		},
		{name: "no value", traceParent: ""},
		{name: "not a traceparent", traceParent: "player-42"},
		{name: "a trace of zeroes", traceParent: "00-00000000000000000000000000000000-" + testSpanID + "-01"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := ContextWithTraceParent(context.Background(), tt.traceParent)

			spanContext := trace.SpanContextFromContext(ctx)
			if tt.wantTraceID == "" {
				if spanContext.IsValid() {
					t.Errorf("the context carries the trace %s, want none", spanContext.TraceID())
				}
				return
			}
			if got := spanContext.TraceID().String(); got != tt.wantTraceID {
				t.Errorf("trace_id = %s, want %s", got, tt.wantTraceID)
			}
			if !spanContext.IsRemote() {
				t.Error("the span of the context is not marked as the span of another process")
			}

			// What the consumer of a message logs is found by the trace of
			// its sender.
			var out bytes.Buffer
			newLogger(&out).InfoContext(ctx, "handled")
			checkLogField(t, decodeLogLine(t, out.Bytes()), "trace_id", tt.wantTraceID)
		})
	}
}
