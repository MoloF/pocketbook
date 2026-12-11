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
// abandoned, so nothing keeps running behind the caller's back.
func Setup(ctx context.Context, cfg Config) (*Telemetry, func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		return nil, nil, errors.New("obs: service name is empty")
	}

	exporter, err := newExporter(ctx, cfg.TracesEndpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("obs: %w", err)
	}
	provider := newTracerProvider(exporter, cfg.ServiceName)
	logger := newLogger(os.Stdout)

	// The SDK reports a failed export through this process-wide handler, by
	// default as plain text on stderr. The service has one log stream, so the
	// failure becomes a JSON line like any other.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Warn("telemetry error", "error", err.Error())
	}))

	stop := func(ctx context.Context) error {
		return stopTraces(ctx, provider, exporter)
	}
	return newTelemetry(logger, newMetrics(), provider), stop, nil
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
