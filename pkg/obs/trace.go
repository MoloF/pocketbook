package obs

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

// exportTimeout is how long one batch may take to reach the Collector. A
// Collector that accepts a batch and never answers is given up on after it.
const exportTimeout = 10 * time.Second

// quietGrace is how long stopTraces waits, past the deadline of its caller,
// for the shutdown it has given up on to end. The shutdown reports the export
// it was cancelled in the middle of, and that report is a line of the
// service's log: it belongs inside the stop, not after the last line the
// caller writes. The wait is bounded because a stop that does not return is
// a hung process (ADR-001).
const quietGrace = 2 * time.Second

// newExporter returns the exporter that sends spans to the Collector over
// OTLP/HTTP. It opens no connection: a Collector that is down does not stop
// the service from starting.
func newExporter(ctx context.Context, endpoint string) (*otlptrace.Exporter, error) {
	// The exporter keeps its default endpoint when it is given a URL it
	// cannot use, so the URL is checked here.
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("traces endpoint %q: %w", endpoint, err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("traces endpoint %q: want a URL like http://localhost:4318/v1/traces", endpoint)
	}

	// A batch gets one attempt on a connection of its own.
	client := &http.Client{
		// No keep-alive: a kept connection would sit idle between batches
		// and outlive the shutdown of the service, together with the
		// goroutines that watch it.
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   exportTimeout,
	}
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(endpoint),
		otlptracehttp.WithHTTPClient(client),
		// No retries. By default a batch that cannot be delivered is retried
		// for up to a minute, and that wait would hold the shutdown of the
		// service for its whole deadline whenever the Collector is down. A
		// failed batch is dropped instead: traces are not worth a slow stop.
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
	)
	if err != nil {
		return nil, fmt.Errorf("create OTLP exporter: %w", err)
	}
	return exporter, nil
}

// newTracerProvider returns the provider that hands every span to exporter in
// batches. The batch queue is bounded and drops spans when it is full, so a
// slow or absent Collector costs spans, never memory or request time.
func newTracerProvider(exporter sdktrace.SpanExporter, serviceName string) *sdktrace.TracerProvider {
	return sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(serviceName),
		)),
		// Every span is sent, whatever sampling flag the caller passed. The
		// Collector decides which traces to keep after they end: whether a
		// request fails or runs slow is not known when its span starts.
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
}

// stopTraces exports the spans still queued and stops the provider. It
// returns when ctx is done plus quietGrace at the latest, and nothing of the
// telemetry writes a line after it has returned.
func stopTraces(ctx context.Context, provider *sdktrace.TracerProvider, exporter *otlptrace.Exporter) error {
	// The provider is shut down with a context that never ends. Given one
	// that is already done, it returns without stopping its batch goroutine,
	// which then runs for the rest of the process. The deadline is kept by
	// the select below instead.
	flushed := make(chan error, 1)
	go func() { flushed <- provider.Shutdown(context.Background()) }()

	select {
	case err := <-flushed:
		return err
	case <-ctx.Done():
		// Stopping the exporter cancels the export in flight and makes any
		// further one fail at once, so the shutdown above ends within
		// moments instead of waiting for the Collector.
		_ = exporter.Shutdown(context.Background())
		// The last thing that shutdown does is report the export it just
		// cancelled, as a WARN line of the service's log. Waiting for it
		// keeps that line inside the stop: the caller writes the last line
		// of the process once this returns, and nothing may follow it.
		grace := time.NewTimer(quietGrace)
		defer grace.Stop()
		select {
		case flushErr := <-flushed:
			// Whatever the shutdown reports, the stop is the deadline that
			// passed: that is what the caller is told.
			_ = flushErr
		case <-grace.C:
		}
		return ctx.Err()
	}
}
