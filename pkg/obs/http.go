package obs

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// Middleware wraps the handler of one route. Every request gets a server
// span, is counted in the metrics and leaves one log line with the
// identifiers of its trace.
//
// pattern is the ServeMux pattern the handler is registered under, for
// example "GET /healthz". It names the span and labels the metrics, so the
// set of label values is fixed by the routes in the code and cannot grow with
// what clients send.
func (t *Telemetry) Middleware(pattern string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// A request that carries a traceparent header continues the trace of
		// its caller instead of starting a new one.
		ctx := t.propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := t.tracer.Start(ctx, pattern, trace.WithSpanKind(trace.SpanKindServer))

		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r.WithContext(ctx))

		status := recorder.status
		if status == 0 {
			// The handler never called WriteHeader: net/http answers 200.
			status = http.StatusOK
		}
		elapsed := time.Since(start)

		// The span and the log line carry the route and the status only. The
		// URL, the client address and the user agent may hold personal data,
		// which must not reach traces or logs.
		span.SetAttributes(semconv.HTTPResponseStatusCode(status))
		level := slog.LevelInfo
		if status >= http.StatusInternalServerError {
			// An error status makes the Collector keep the trace, so every
			// error line in the log has a stored trace behind its trace_id.
			span.SetStatus(codes.Error, http.StatusText(status))
			level = slog.LevelError
		}
		span.End()

		t.metrics.requests.WithLabelValues(pattern, strconv.Itoa(status)).Inc()
		t.metrics.duration.WithLabelValues(pattern).Observe(elapsed.Seconds())

		t.Logger.Log(ctx, level, "http request",
			"route", pattern,
			"status", status,
			"duration_ms", float64(elapsed.Microseconds())/1000,
		)
	})
}

// statusRecorder remembers the status code a handler sends.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}
