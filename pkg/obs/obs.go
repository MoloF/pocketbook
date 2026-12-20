// Package obs is a service's telemetry: JSON logs that carry the request's
// trace and mask personal data, Prometheus metrics on the service's own
// registry, OpenTelemetry traces exported to the Collector, profiles pushed
// to Pyroscope when it is given, and a watchdog for work that hangs.
//
// A slow or absent Collector or Pyroscope costs spans and profiles, never
// memory, request time or a slow stop.
//
// Shared package (MEC-PACKAGES, MEC-OBSERVABILITY).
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

// Config names the service and the Collector to the telemetry.
type Config struct {
	// ServiceName is the service.name of every span.
	ServiceName string
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver,
	// for example http://localhost:4318/v1/traces.
	TracesEndpoint string
	// ProfilesAddress is the URL of Pyroscope, where the profiles of CPU,
	// memory, goroutines, mutexes and blocking are pushed, for example
	// http://localhost:4040. Empty profiles nothing.
	ProfilesAddress string
}

// Telemetry is one service process's logger, metrics and tracer.
type Telemetry struct {
	// Logger writes JSON lines to stdout. Its *Context methods add the
	// context span's trace_id and span_id.
	Logger *slog.Logger

	metrics    *metrics
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// Setup builds a service's telemetry and returns it with its stop function.
//
// The stop function exports the spans still queued. It returns when its
// context is done even if the Collector has not answered, so the service
// stops within its deadline and the export is given up on. The export may
// still end a moment later, but it writes nothing: the caller writes the
// process's last line after the stop, and no telemetry line may follow it.
func Setup(ctx context.Context, cfg Config) (*Telemetry, func(context.Context) error, error) {
	return setup(ctx, cfg, os.Stdout)
}

// setup is Setup writing its log lines to w, where the package's tests
// read them.
func setup(ctx context.Context, cfg Config, w io.Writer) (*Telemetry, func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		return nil, nil, errors.New("obs: service name is empty")
	}

	exporter, err := newExporter(ctx, cfg.TracesEndpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("obs: %w", err)
	}
	logger := newLogger(w)

	// The SDK reports a failed export through this process-wide handler, by
	// default as plain text on stderr. The service has one log stream, so the
	// failure becomes a JSON line like any other; a failed upload of
	// profiles too. A later Setup in the same process takes the handler
	// over.
	handler := &errorHandler{logger: logger}
	profiles, err := startProfiler(cfg.ServiceName, cfg.ProfilesAddress, handler)
	if err != nil {
		return nil, nil, fmt.Errorf("obs: %w", err)
	}
	provider := newTracerProvider(exporter, cfg.ServiceName)
	otel.SetErrorHandler(handler)

	stop := func(ctx context.Context) error {
		err := errors.Join(stopTraces(ctx, provider, exporter), profiles.stop(ctx))
		// From here on the caller writes its last line, which the log
		// pipeline reads as the process's end when the service failed. An
		// export given up on may still report its cancellation after this;
		// the closed handler drops it. Only that error's text is lost: the
		// stop returns its context's error, and the service logs the
		// unexported spans itself.
		handler.close()
		return err
	}
	return newTelemetry(logger, newMetrics(), provider), stop, nil
}

// errorHandler takes the SDK's failed exports. It writes them to the
// service log until the telemetry stops, and nothing afterwards: a line
// after the process's last one would reach the log pipeline past its end.
type errorHandler struct {
	logger *slog.Logger

	// mu serializes the lines and the close: close returns only once the
	// line in progress is out, and an error reported after it is dropped.
	mu     sync.Mutex
	closed bool
}

func (h *errorHandler) Handle(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.logger.Warn("telemetry error", "error", err.Error())
}

func (h *errorHandler) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
}

// New returns telemetry that logs to w, starts its spans with provider and
// exports nothing itself. A test reads a service's lines and spans this
// way, and services assembled in one process share one provider and trace.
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

// Tracer returns the service's tracer, for a non-HTTP server such as gRPC
// to start a call's span the way Middleware does for a request.
func (t *Telemetry) Tracer() trace.Tracer {
	return t.tracer
}
