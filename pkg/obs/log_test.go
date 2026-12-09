package obs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestLoggerAddsTraceIdentifiers(t *testing.T) {
	const (
		traceID = "0af7651916cd43dd8448eb211c80319c"
		spanID  = "b7ad6b7169203331"
	)
	spanContext := func(flags trace.TraceFlags) context.Context {
		tid, err := trace.TraceIDFromHex(traceID)
		if err != nil {
			t.Fatal(err)
		}
		sid, err := trace.SpanIDFromHex(spanID)
		if err != nil {
			t.Fatal(err)
		}
		return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    tid,
			SpanID:     sid,
			TraceFlags: flags,
		}))
	}

	tests := []struct {
		name string
		ctx  context.Context
		log  func(ctx context.Context, logger *slog.Logger)
		// Empty means the field must be absent.
		wantTraceID string
		wantSpanID  string
	}{
		{
			name:        "span in the context",
			ctx:         spanContext(trace.FlagsSampled),
			log:         func(ctx context.Context, l *slog.Logger) { l.InfoContext(ctx, "message") },
			wantTraceID: traceID,
			wantSpanID:  spanID,
		},
		{
			name:        "span not sampled by the caller",
			ctx:         spanContext(0),
			log:         func(ctx context.Context, l *slog.Logger) { l.InfoContext(ctx, "message") },
			wantTraceID: traceID,
			wantSpanID:  spanID,
		},
		{
			name:        "error level",
			ctx:         spanContext(trace.FlagsSampled),
			log:         func(ctx context.Context, l *slog.Logger) { l.ErrorContext(ctx, "message") },
			wantTraceID: traceID,
			wantSpanID:  spanID,
		},
		{
			name:        "logger with attributes",
			ctx:         spanContext(trace.FlagsSampled),
			log:         func(ctx context.Context, l *slog.Logger) { l.With("key", "value").InfoContext(ctx, "message") },
			wantTraceID: traceID,
			wantSpanID:  spanID,
		},
		{
			name: "no span in the context",
			ctx:  context.Background(),
			log:  func(ctx context.Context, l *slog.Logger) { l.InfoContext(ctx, "message") },
		},
		{
			name: "logged without a context",
			ctx:  spanContext(trace.FlagsSampled),
			log:  func(_ context.Context, l *slog.Logger) { l.Info("message") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			tt.log(tt.ctx, newLogger(&out))

			line := decodeLogLine(t, out.Bytes())
			if got := line["msg"]; got != "message" {
				t.Errorf("msg = %v, want %q", got, "message")
			}
			checkLogField(t, line, "trace_id", tt.wantTraceID)
			checkLogField(t, line, "span_id", tt.wantSpanID)
		})
	}
}

// BenchmarkLogger measures one log line with the identifiers of a trace. A
// logger without a group is what every request goes through; a logger with a
// group builds a handler for each line.
func BenchmarkLogger(b *testing.B) {
	ctx := contextWithSpan(b)

	benchmarks := []struct {
		name   string
		narrow func(*slog.Logger) *slog.Logger
	}{
		{
			name:   "no group",
			narrow: func(l *slog.Logger) *slog.Logger { return l },
		},
		{
			name:   "one group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request") },
		},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			logger := bm.narrow(newLogger(io.Discard))
			b.ReportAllocs()
			for b.Loop() {
				// The fields of the line Middleware writes.
				logger.InfoContext(ctx, "http request",
					"route", "GET /healthz",
					"status", http.StatusOK,
					"duration_ms", 0.5,
				)
			}
		})
	}
}

const (
	testTraceID = "0af7651916cd43dd8448eb211c80319c"
	testSpanID  = "b7ad6b7169203331"
)

// contextWithSpan returns a context that carries a span with the identifiers
// above.
func contextWithSpan(tb testing.TB) context.Context {
	tb.Helper()
	traceID, err := trace.TraceIDFromHex(testTraceID)
	if err != nil {
		tb.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex(testSpanID)
	if err != nil {
		tb.Fatal(err)
	}
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))
}

// decodeLogLine fails the test unless out is exactly one JSON object on one
// line.
func decodeLogLine(t *testing.T, out []byte) map[string]any {
	t.Helper()
	trimmed := bytes.TrimSuffix(out, []byte("\n"))
	if len(trimmed) == 0 || bytes.Contains(trimmed, []byte("\n")) {
		t.Fatalf("want exactly one log line, got %q", out)
	}
	var line map[string]any
	if err := json.Unmarshal(trimmed, &line); err != nil {
		t.Fatalf("log line is not JSON: %v: %q", err, out)
	}
	return line
}

// checkLogField checks a string field of a log line; an empty want means the
// field must be absent.
func checkLogField(t *testing.T, line map[string]any, field, want string) {
	t.Helper()
	got, present := line[field]
	switch {
	case want == "" && present:
		t.Errorf("%s = %v, want the field absent", field, got)
	case want != "" && got != want:
		t.Errorf("%s = %v, want %q", field, got, want)
	}
}
