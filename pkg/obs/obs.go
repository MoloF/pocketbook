// Package obs is the telemetry of a service: JSON logs that carry the trace of
// the request, Prometheus metrics on an own registry and OpenTelemetry traces
// exported to the Collector.
package obs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Config is what a service tells the telemetry about itself.
type Config struct {
	// ServiceName is the service.name of every span.
	ServiceName string
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver,
	// for example http://localhost:4318/v1/traces.
	TracesEndpoint string
}

// Telemetry is the telemetry of one service process.
type Telemetry struct {
	// Logger writes JSON lines to stdout. Its *Context methods add trace_id
	// and span_id of the span found in the context.
	Logger *slog.Logger

	metrics    *metrics
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// Setup builds the telemetry of a service and returns it with the function
// that stops it.
//
// The stop function exports the spans still queued. It returns when its
// context is done even if the Collector has not answered; the export is then
// abandoned, so nothing keeps running behind the caller's back. Nothing the
// telemetry has to say is written after it has returned: the caller writes
// the last line of the process itself.
func Setup(ctx context.Context, cfg Config) (*Telemetry, func(context.Context) error, error) {
	return setup(ctx, cfg, os.Stdout)
}

// setup is Setup with the log lines going to w: the test of this package
// reads them to see what is written and when.
func setup(ctx context.Context, cfg Config, w io.Writer) (*Telemetry, func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		return nil, nil, errors.New("obs: service name is empty")
	}

	exporter, err := newExporter(ctx, cfg.TracesEndpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("obs: %w", err)
	}
	provider := newTracerProvider(exporter, cfg.ServiceName)
	logger := newLogger(w)

	// The SDK reports a failed export through this process-wide handler, by
	// default as plain text on stderr. The service has one log stream, so the
	// failure becomes a JSON line like any other.
	handler := &errorHandler{logger: logger}
	otel.SetErrorHandler(handler)

	stop := func(ctx context.Context) error {
		err := stopTraces(ctx, provider, exporter)
		// The caller writes its own last line from here on, and when the
		// service failed that line is the one the log pipeline reads as the
		// end of the process. stopTraces has waited for what the exporter
		// still had to report, and whatever reaches the handler after it is
		// not written at all.
		handler.close()
		return err
	}
	return newTelemetry(logger, newMetrics(), provider), stop, nil
}

// errorHandler is what the SDK reports a failed export to. It writes a line
// of the service's log until the telemetry stops, and nothing afterwards: a
// line written after the last line of the process would reach the log
// pipeline past the end of it.
type errorHandler struct {
	logger *slog.Logger

	// The lock serializes the lines and the close: a close returns only once
	// the line being written is out, and an error reported after it is never
	// written.
	mu sync.Mutex
	// closed: the telemetry has stopped.
	closed bool
	// afterClose counts the errors reported after the close, which no line
	// shows. They belong to an export that was given up on, and the service
	// has already reported those spans as lost.
	afterClose int64
}

func (h *errorHandler) Handle(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		h.afterClose++
		return
	}
	h.logger.Warn("telemetry error", "error", err.Error())
}

func (h *errorHandler) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
}

// errorsAfterClose is how many errors were reported after the close.
func (h *errorHandler) errorsAfterClose() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.afterClose
}

// New returns telemetry that writes its log lines to w and starts its spans
// with provider, and exports nothing itself: a test that runs a service in
// its own process reads the lines and the spans of the service this way,
// and services assembled in one process share one provider and one trace.
func New(w io.Writer, provider trace.TracerProvider) *Telemetry {
	return newTelemetry(newLogger(w), newMetrics(), provider)
}

func newTelemetry(logger *slog.Logger, m *metrics, provider trace.TracerProvider) *Telemetry {
	return &Telemetry{
		Logger:     logger,
		metrics:    m,
		tracer:     provider.Tracer("github.com/MoloF/pocketbook/pkg/obs"),
		propagator: propagation.TraceContext{},
	}
}

// Tracer returns the tracer the spans of the service are started with: what
// a server of another protocol than HTTP, gRPC for one, starts the span of a
// call with, as Middleware does for a request.
func (t *Telemetry) Tracer() trace.Tracer {
	return t.tracer
}
