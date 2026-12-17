package obs

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A service's logger is slog's JSON handler plus the two trace IDs at the
// top level, and nothing else. The same calls on a plain slog.JSONHandler
// give the same line byte for byte once the IDs are cut out, and without a
// span the very same line.
//
// The bytes are compared because a decoded line hides a key written twice
// and the order of the keys.
func TestTraceHandler_likeJSONHandler(t *testing.T) {
	narrowings := []struct {
		name   string
		narrow func(*slog.Logger) *slog.Logger
	}{
		{
			name:   "logger as it is",
			narrow: func(l *slog.Logger) *slog.Logger { return l },
		},
		{
			name:   "attributes",
			narrow: func(l *slog.Logger) *slog.Logger { return l.With("key", "value") },
		},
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
		{
			name: "attributes before, between and after two groups",
			narrow: func(l *slog.Logger) *slog.Logger {
				return l.With("first", 1).WithGroup("request").With("second", 2).WithGroup("client").With("third", 3)
			},
		},
		{
			name: "attribute that is a group, before and after a group",
			narrow: func(l *slog.Logger) *slog.Logger {
				return l.With(slog.Group("build", "version", "1")).WithGroup("request").With(slog.Group("peer", "id", 7))
			},
		},
	}

	records := []struct {
		name string
		// args are the attributes of the call, as a logger takes them.
		args []any
	}{
		{
			// slog leaves a group out when nothing is written into it.
			name: "no attributes",
		},
		{
			name: "attributes",
			args: []any{"attempt", 1, "ok", true},
		},
		{
			name: "attribute that is a group",
			args: []any{slog.Group("peer", "id", 7), "attempt", 1},
		},
		{
			// A record keeps five attributes in itself and the rest in a
			// slice.
			name: "more attributes than a record keeps in itself",
			args: []any{"a", 1, "b", 2, "c", 3, "d", 4, "e", 5, "f", 6, "g", 7},
		},
	}

	contexts := []struct {
		name            string
		ctx             context.Context
		wantIdentifiers bool
	}{
		{name: "span in the context", ctx: contextWithSpan(t), wantIdentifiers: true},
		{name: "no span in the context", ctx: context.Background()},
	}

	for _, nn := range narrowings {
		for _, rr := range records {
			for _, in := range contexts {
				t.Run(nn.name+", "+rr.name+", "+in.name, func(t *testing.T) {
					checkLikeJSONHandler(in.ctx, t, nn.narrow, rr.args, in.wantIdentifiers)
				})
			}
		}
	}
}

// slog may hand one record to several handlers, and to one handler twice.
// Adding the IDs must not write into the caller's record: slog marks a
// record damaged that way with a "!BUG" attribute in its next line.
func TestHandle_callerRecord(t *testing.T) {
	ctx := contextWithSpan(t)

	// A record keeps five attributes inline and the rest in a slice. A
	// handler adding to its copy writes into that slice when it has spare
	// room, which depends on how many attributes were added one by one.
	// Hence several counts.
	for inSlice := 1; inSlice <= 12; inSlice++ {
		t.Run(strconv.Itoa(inSlice)+" attributes in the slice", func(t *testing.T) {
			record := slog.NewRecord(time.Time{}, slog.LevelInfo, "message", 0)
			for i := range 5 + inSlice {
				record.AddAttrs(slog.Int("k"+strconv.Itoa(i), i))
			}

			var first, second bytes.Buffer
			if err := newLogger(&first).Handler().Handle(ctx, record); err != nil {
				t.Fatalf("handle the record: %v", err)
			}
			if err := newLogger(&second).Handler().Handle(ctx, record); err != nil {
				t.Fatalf("handle the record again: %v", err)
			}

			if strings.Contains(second.String(), "!BUG") {
				t.Errorf("the first handling changed the record of the caller: %s", second.String())
			}
			if first.String() != second.String() {
				t.Errorf("the same record gave two lines:\n%s%s", first.String(), second.String())
			}
		})
	}
}

// traceIDs are the two IDs as a line holds them: side by side, after at
// least "level" and "msg", hence the leading comma.
const traceIDs = `,"trace_id":"` + testTraceID + `","span_id":"` + testSpanID + `"`

// checkLikeJSONHandler logs one record through newLogger and through a
// plain slog.JSONHandler, both narrowed alike, and compares the lines with
// the trace IDs cut out of the first.
func checkLikeJSONHandler(ctx context.Context, t *testing.T, narrow func(*slog.Logger) *slog.Logger, args []any, wantIDs bool) {
	t.Helper()
	// A record without a time: slog then writes no "time", and the two lines
	// compare byte for byte.
	record := slog.NewRecord(time.Time{}, slog.LevelInfo, "message", 0)
	record.Add(args...)

	var got, want bytes.Buffer
	if err := narrow(newLogger(&got)).Handler().Handle(ctx, record); err != nil {
		t.Fatalf("handle the record: %v", err)
	}
	if err := narrow(slog.New(slog.NewJSONHandler(&want, nil))).Handler().Handle(ctx, record); err != nil {
		t.Fatalf("handle the record with slog's handler: %v", err)
	}

	line := got.String()
	if wantIDs {
		line = cutTraceIDs(t, got.Bytes())
	}
	if line != want.String() {
		t.Errorf("line without the identifiers = %swant the line of slog's handler: %s", line, want.String())
	}
}

// cutTraceIDs checks that the line holds each trace ID once, at the top
// level and so in no group, and returns the line without them.
func cutTraceIDs(t *testing.T, out []byte) string {
	t.Helper()
	line := string(out)
	for _, key := range []string{`"trace_id":`, `"span_id":`} {
		if count := strings.Count(line, key); count != 1 {
			t.Errorf("line has %s %d times, want once: %s", key, count, line)
		}
	}
	topLevel := decodeLogLine(t, out)
	checkLogField(t, topLevel, "trace_id", testTraceID)
	checkLogField(t, topLevel, "span_id", testSpanID)
	return strings.Replace(line, traceIDs, "", 1)
}
