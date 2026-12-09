package obs

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"testing"
)

// A logger narrowed with WithGroup writes the identifiers of the trace as
// top-level fields of the line, like any other logger, and never inside a
// group. Everything else stays where slog puts it: the attributes of the call
// and those added after a group lie in the group, the attributes added before
// the first group at the top level.
func TestGroupedLoggerWritesTraceIdentifiersAtTheTopLevel(t *testing.T) {
	tests := []struct {
		name   string
		narrow func(*slog.Logger) *slog.Logger
		// want is the line of the call below without time, level, msg and
		// the identifiers.
		want map[string]any
	}{
		{
			name:   "one group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request") },
			want: map[string]any{
				"request": map[string]any{"attempt": 1.0},
			},
		},
		{
			name:   "group after attributes",
			narrow: func(l *slog.Logger) *slog.Logger { return l.With("key", "value").WithGroup("request") },
			want: map[string]any{
				"key":     "value",
				"request": map[string]any{"attempt": 1.0},
			},
		},
		{
			name:   "attributes after a group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request").With("key", "value") },
			want: map[string]any{
				"request": map[string]any{"key": "value", "attempt": 1.0},
			},
		},
		{
			name:   "group inside a group",
			narrow: func(l *slog.Logger) *slog.Logger { return l.WithGroup("request").WithGroup("client") },
			want: map[string]any{
				"request": map[string]any{
					"client": map[string]any{"attempt": 1.0},
				},
			},
		},
		{
			name: "attributes before, between and after two groups",
			narrow: func(l *slog.Logger) *slog.Logger {
				return l.With("first", 1).WithGroup("request").With("second", 2).WithGroup("client").With("third", 3)
			},
			want: map[string]any{
				"first": 1.0,
				"request": map[string]any{
					"second": 2.0,
					"client": map[string]any{"third": 3.0, "attempt": 1.0},
				},
			},
		},
	}

	contexts := []struct {
		name string
		ctx  context.Context
		// wantIdentifiers: the line has trace_id and span_id.
		wantIdentifiers bool
	}{
		{name: "span in the context", ctx: contextWithSpan(t), wantIdentifiers: true},
		{name: "no span in the context", ctx: context.Background()},
	}

	for _, tt := range tests {
		for _, in := range contexts {
			t.Run(tt.name+", "+in.name, func(t *testing.T) {
				var out bytes.Buffer
				tt.narrow(newLogger(&out)).InfoContext(in.ctx, "message", "attempt", 1)

				want := map[string]any{"level": "INFO", "msg": "message"}
				for key, value := range tt.want {
					want[key] = value
				}
				if in.wantIdentifiers {
					want["trace_id"] = testTraceID
					want["span_id"] = testSpanID
				}

				got := decodeLogLine(t, out.Bytes())
				delete(got, "time")
				// The whole line is compared, groups included: an identifier
				// inside a group, or a missing one, makes it differ.
				if !reflect.DeepEqual(got, want) {
					t.Errorf("line = %v, want %v: %s", got, want, out.String())
				}
			})
		}
	}
}

// Two loggers narrowed from the same grouped logger keep their own
// attributes: neither writes into what the other remembers.
func TestGroupedLoggersFromOneParentAreIndependent(t *testing.T) {
	ctx := contextWithSpan(t)
	var out bytes.Buffer
	// Three steps after the first group: a slice grown by append would have
	// room for a fourth here, and the two loggers below would share it.
	parent := newLogger(&out).WithGroup("request").With("a", 1).With("b", 2)
	first := parent.With("owner", "first")
	second := parent.With("owner", "second")

	for _, tt := range []struct {
		logger    *slog.Logger
		wantOwner string
	}{
		{logger: first, wantOwner: "first"},
		{logger: second, wantOwner: "second"},
	} {
		out.Reset()
		tt.logger.InfoContext(ctx, "message")

		line := decodeLogLine(t, out.Bytes())
		checkLogField(t, line, "trace_id", testTraceID)
		group, isGroup := line["request"].(map[string]any)
		if !isGroup {
			t.Fatalf("line has no group %q: %s", "request", out.String())
		}
		checkLogField(t, group, "owner", tt.wantOwner)
	}
}
