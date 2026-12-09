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

// The logger of a service is slog's JSON handler with the two identifiers of
// the trace added at the top level, and nothing else. The same calls on a
// plain slog.JSONHandler give the same line byte for byte once the
// identifiers are cut out, and without a span the very same line.
//
// The bytes are compared because a decoded line hides a key that is written
// twice and the order of the keys.
func TestLoggerAddsTraceIdentifiersAndNothingElse(t *testing.T) {
	// The identifiers as they are written into a line: next to each other,
	// after at least "level" and "msg", hence the leading comma.
	const identifiers = `,"trace_id":"` + testTraceID + `","span_id":"` + testSpanID + `"`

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
					// A record without a time: slog then writes no "time",
					// and the two lines can be compared byte for byte.
					record := slog.NewRecord(time.Time{}, slog.LevelInfo, "message", 0)
					record.Add(rr.args...)

					var got, want bytes.Buffer
					if err := nn.narrow(newLogger(&got)).Handler().Handle(in.ctx, record); err != nil {
						t.Fatalf("handle the record: %v", err)
					}
					if err := nn.narrow(slog.New(slog.NewJSONHandler(&want, nil))).Handler().Handle(in.ctx, record); err != nil {
						t.Fatalf("handle the record with slog's handler: %v", err)
					}

					line := got.String()
					if in.wantIdentifiers {
						// Each key once in the whole line, and that one at
						// the top level: so there is none inside a group.
						for _, key := range []string{`"trace_id":`, `"span_id":`} {
							if count := strings.Count(line, key); count != 1 {
								t.Errorf("line has %s %d times, want once: %s", key, count, line)
							}
						}
						topLevel := decodeLogLine(t, got.Bytes())
						checkLogField(t, topLevel, "trace_id", testTraceID)
						checkLogField(t, topLevel, "span_id", testSpanID)

						line = strings.Replace(line, identifiers, "", 1)
					}
					if line != want.String() {
						t.Errorf("line without the identifiers = %swant the line of slog's handler: %s", line, want.String())
					}
				})
			}
		}
	}
}

// slog may hand one record to several handlers, and to one handler twice.
// Adding the identifiers must not write into the record of the caller: slog
// marks a record damaged that way with a "!BUG" attribute in its next line.
func TestHandleLeavesTheRecordOfTheCallerAsItWas(t *testing.T) {
	ctx := contextWithSpan(t)

	// A record keeps five attributes in itself and the rest in a slice. A
	// handler that adds to its copy of the record writes into that slice
	// when it has room to spare, and whether it has depends on how many
	// attributes were added to it one by one. Hence several counts.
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
