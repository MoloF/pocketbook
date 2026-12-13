package ledger

import (
	"slices"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Every operation is a span of its caller, made by the tracer provider of
// the caller's span: the trace of a bet reaches the ledger (RM-0007 AC-02).
// The span names the kind of the operation and nothing about the player or
// the money; a refusal is an answer and does not mark it as an error.
func TestEveryOperationIsASpanOfItsCaller(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	p := newPlayer(t, 2)
	ctx, parent := provider.Tracer("test").Start(p.ctx, "caller")
	p.ctx = ctx

	held, lost, released := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "deposit-1"))
	p.do(p.hold(held, "10"))
	p.do(p.lose(held, 1, "10"))
	p.do(p.resettle(held, 2, "15"))
	p.do(p.hold(lost, "10"))
	p.do(p.win(lost, 1, "10", "20"))
	p.do(p.hold(released, "10"))
	p.do(p.release(released, "10"))
	p.refused(p.hold(uuid.Must(uuid.NewV7()), "1000"), ErrInsufficientFunds)
	parent.End()

	tests := []struct{ name string }{
		{name: "ledger.deposit"},
		{name: "ledger.hold"},
		{name: "ledger.loss"},
		{name: "ledger.resettlement"},
		{name: "ledger.hold"},
		{name: "ledger.win"},
		{name: "ledger.hold"},
		{name: "ledger.release"},
		{name: "ledger.hold"}, // the refusal
	}
	var spans []sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() != "caller" {
			spans = append(spans, span)
		}
	}
	if len(spans) != len(tests) {
		t.Fatalf("the operations left %d spans, want %d", len(spans), len(tests))
	}
	for i, tt := range tests {
		span := spans[i]
		if span.Name() != tt.name {
			t.Errorf("span %d is %q, want %q", i, span.Name(), tt.name)
		}
		if span.Parent().SpanID() != parent.SpanContext().SpanID() || span.SpanContext().TraceID() != parent.SpanContext().TraceID() {
			t.Errorf("span %d, %s, is not a child of its caller's span", i, span.Name())
		}
		kind := tt.name[len("ledger."):]
		if want := []attribute.KeyValue{attribute.String("ledger.operation", kind)}; !slices.Equal(span.Attributes(), want) {
			t.Errorf("span %d, %s, has the attributes %v, want only %v", i, span.Name(), span.Attributes(), want)
		}
		if span.Status().Code != otelcodes.Unset {
			t.Errorf("span %d, %s, has the status %+v, want it unset", i, span.Name(), span.Status())
		}
	}
}
