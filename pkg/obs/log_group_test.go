package obs

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

// find returns the string value of the first field called key in a decoded
// log line, at the top level or inside a group.
func find(line map[string]any, key string) (string, bool) {
	if value, isString := line[key].(string); isString {
		return value, true
	}
	for _, nested := range line {
		if group, isGroup := nested.(map[string]any); isGroup {
			if value, found := find(group, key); found {
				return value, true
			}
		}
	}
	return "", false
}

// A logger narrowed with WithGroup still writes the identifiers of the trace.
// Where they land is slog's choice: whatever a handler adds to a record goes
// into the open group, next to the attributes of the call.
func TestGroupedLoggerKeepsTraceIdentifiers(t *testing.T) {
	const (
		traceID = "0af7651916cd43dd8448eb211c80319c"
		spanID  = "b7ad6b7169203331"
	)
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		t.Fatal(err)
	}
	sid, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		t.Fatal(err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: tid,
		SpanID:  sid,
	}))

	tests := []struct {
		name   string
		narrow func(*slog.Logger) *slog.Logger
	}{
		{
			name:   "one group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request") },
		},
		{
			name:   "group after attributes",
			narrow: func(l *slog.Logger) *slog.Logger { return l.With("key", "value").WithGroup("request") },
		},
		{
			name:   "attributes after a group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request").With("key", "value") },
		},
		{
			name:   "group inside a group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request").WithGroup("client") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			tt.narrow(newLogger(&out)).InfoContext(ctx, "message", "attempt", 1)

			line := decodeLogLine(t, out.Bytes())
			if got, _ := find(line, "trace_id"); got != traceID {
				t.Errorf("trace_id = %q, want %q: %s", got, traceID, out.String())
			}
			if got, _ := find(line, "span_id"); got != spanID {
				t.Errorf("span_id = %q, want %q: %s", got, spanID, out.String())
			}
		})
	}
}
