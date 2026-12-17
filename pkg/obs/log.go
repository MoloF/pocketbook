package obs

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/pkg/pii"
)

// NewLogger returns a logger writing to w for the lines before telemetry is
// set up or after it failed: the same JSON lines and personal-data masks as
// Telemetry.Logger.
func NewLogger(w io.Writer) *slog.Logger {
	return newLogger(w)
}

// newLogger returns a logger that writes one JSON object per line to w. An
// attribute named as personal data is masked, whichever service logs it and
// however deep in a group.
func newLogger(w io.Writer) *slog.Logger {
	return slog.New(traceHandler{Handler: slog.NewJSONHandler(w, &slog.HandlerOptions{ReplaceAttr: pii.ReplaceAttr})})
}

// traceHandler adds the context span's trace_id and span_id to every record,
// so a log line leads to its trace and a trace to its log lines.
//
// The IDs are always top-level fields, even for a logger narrowed with
// WithGroup, so a line is found by its trace_id whichever logger wrote it.
type traceHandler struct {
	// Handler is the JSON handler with all the logger's attributes and
	// groups applied.
	slog.Handler

	// beforeGroups is the JSON handler as it was before the first group,
	// and sinceFirstGroup the groups and attributes added since, in order.
	// Both stay empty until the logger has a group.
	beforeGroups    slog.Handler
	sinceFirstGroup []narrowing
}

// narrowing is one WithGroup or WithAttrs call: either group or attrs is
// set.
type narrowing struct {
	group string
	attrs []slog.Attr
}

func (h traceHandler) Handle(ctx context.Context, record slog.Record) error {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return h.Handler.Handle(ctx, record)
	}
	traceID := slog.String("trace_id", spanContext.TraceID().String())
	spanID := slog.String("span_id", spanContext.SpanID().String())

	if h.beforeGroups == nil {
		// No group, so added attributes land at the top level. Another
		// handler may share the record: change a copy.
		record = record.Clone()
		record.AddAttrs(traceID, spanID)
		return h.Handler.Handle(ctx, record)
	}

	// With a group open, slog puts whatever is added to the record inside
	// it. So the IDs go to the handler as it was before the first group,
	// and the later groups and attributes are applied again. That builds a
	// handler per line; the loggers on the request path have no groups and
	// never get here.
	handler := h.beforeGroups.WithAttrs([]slog.Attr{traceID, spanID})
	for _, step := range h.sinceFirstGroup {
		if step.group != "" {
			handler = handler.WithGroup(step.group)
		} else {
			handler = handler.WithAttrs(step.attrs)
		}
	}
	return handler.Handle(ctx, record)
}

// WithAttrs and WithGroup keep the wrapper: the embedded handler would
// otherwise return itself unwrapped and the identifiers would be lost.

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	narrowed := traceHandler{Handler: h.Handler.WithAttrs(attrs)}
	if h.beforeGroups != nil {
		narrowed.beforeGroups = h.beforeGroups
		narrowed.sinceFirstGroup = h.with(narrowing{attrs: attrs})
	}
	return narrowed
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		// slog: a group without a name changes nothing.
		return h
	}
	narrowed := traceHandler{
		Handler:         h.Handler.WithGroup(name),
		beforeGroups:    h.beforeGroups,
		sinceFirstGroup: h.with(narrowing{group: name}),
	}
	if narrowed.beforeGroups == nil {
		// This is the first group of the logger.
		narrowed.beforeGroups = h.Handler
	}
	return narrowed
}

// with returns h's narrowings followed by step. It always copies: two
// loggers narrowed from one parent must not write into a shared slice.
func (h traceHandler) with(step narrowing) []narrowing {
	steps := make([]narrowing, len(h.sinceFirstGroup)+1)
	copy(steps, h.sinceFirstGroup)
	steps[len(h.sinceFirstGroup)] = step
	return steps
}
