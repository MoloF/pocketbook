package obs

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/pkg/pii"
)

// NewLogger returns the logger of the services, writing to w, for a line
// written before telemetry is set up or after it failed: the same JSON lines
// with the same masks of personal data as Telemetry.Logger.
func NewLogger(w io.Writer) *slog.Logger {
	return newLogger(w)
}

// newLogger returns a logger that writes one JSON object per line to w. An
// attribute named as personal data is written masked, whichever service
// logs it and however deep in a group (MEC-PII).
func newLogger(w io.Writer) *slog.Logger {
	return slog.New(traceHandler{Handler: slog.NewJSONHandler(w, &slog.HandlerOptions{ReplaceAttr: pii.ReplaceAttr})})
}

// traceHandler adds trace_id and span_id of the span in the context to every
// record, so a log line leads to its trace and a trace to its log lines.
//
// The identifiers are always top-level fields of the line, also for a logger
// narrowed with WithGroup: a line is then found by its trace_id in the same
// way whichever logger wrote it.
type traceHandler struct {
	// Handler is the JSON handler with every attribute and group of the
	// logger applied.
	slog.Handler

	// The two fields below are set only once the logger has a group.

	// beforeGroups is the JSON handler as it was before the first group.
	beforeGroups slog.Handler
	// sinceFirstGroup lists the groups and attributes added from the first
	// group on, in the order they were added.
	sinceFirstGroup []narrowing
}

// narrowing is one WithGroup or WithAttrs call on a logger: either group or
// attrs is set.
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
		// No group: what is added to the record lands at the top level.
		// A record may be shared with other handlers: change a copy.
		record = record.Clone()
		record.AddAttrs(traceID, spanID)
		return h.Handler.Handle(ctx, record)
	}

	// With a group open, slog puts whatever is added to the record inside
	// that group. So the identifiers are given to the handler as it was
	// before the first group, and the groups and attributes that followed
	// are applied to it again. This builds a handler for every line; the
	// loggers without groups, which are the ones on the request path, do not
	// come here.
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

// with returns the narrowings of h followed by step. It always copies: two
// loggers narrowed from the same logger must not write into one shared slice.
func (h traceHandler) with(step narrowing) []narrowing {
	steps := make([]narrowing, len(h.sinceFirstGroup)+1)
	copy(steps, h.sinceFirstGroup)
	steps[len(h.sinceFirstGroup)] = step
	return steps
}
