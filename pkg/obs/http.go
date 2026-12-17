package obs

import (
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// Middleware wraps one route's handler. Every request gets a server span,
// is counted in the metrics and leaves one log line with its trace IDs.
//
// pattern is the ServeMux pattern the handler is registered under, for
// example "GET /healthz". It names the span and labels the metrics, so the
// set of label values is fixed by the routes in the code and cannot grow with
// what clients send.
//
// A request whose handler panics is recorded as well, with status 500. The
// middleware answers nothing itself: it ends with a panic of
// http.ErrAbortHandler, on which net/http drops the response.
func (t *Telemetry) Middleware(pattern string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// A traceparent header continues the caller's trace instead of
		// starting a new one.
		ctx := t.propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := t.tracer.Start(ctx, pattern, trace.WithSpanKind(trace.SpanKindServer))

		recorder := &statusRecorder{ResponseWriter: w}

		// Deferred so that a panicking handler still leaves a span, a count
		// and a log line.
		defer func() {
			panicValue := recover()

			status := recorder.status
			if status == 0 {
				// The handler never called WriteHeader: net/http answers 200.
				status = http.StatusOK
			}
			if panicValue != nil {
				// The response is cut off whatever the handler has sent. The
				// client may have seen a 200 and a part of the body; the
				// telemetry says what happened to the request.
				status = http.StatusInternalServerError
			}
			elapsed := time.Since(start)

			// The span and the log line carry only the route and status: the
			// URL, client address and user agent may hold personal data.
			span.SetAttributes(semconv.HTTPResponseStatusCode(status))
			level := slog.LevelInfo
			if status >= http.StatusInternalServerError {
				// An error status makes the Collector keep the trace, so
				// every error line's trace_id leads to a stored trace.
				span.SetStatus(codes.Error, http.StatusText(status))
				level = slog.LevelError
			}
			span.End()

			t.metrics.requests.WithLabelValues(pattern, strconv.Itoa(status)).Inc()
			t.metrics.duration.WithLabelValues(pattern).Observe(elapsed.Seconds())

			fields := []any{
				"route", pattern,
				"status", status,
				"duration_ms", float64(elapsed.Microseconds()) / 1000,
			}
			if panicValue != nil {
				// The panic and its stack go to the log line only: the span
				// keeps its single attribute. The handler's frames are still
				// on the stack here, below this deferred call.
				fields = append(fields,
					"panic", fmt.Sprint(panicValue),
					"stack", string(debug.Stack()),
				)
			}
			t.Logger.Log(ctx, level, "http request", fields...)

			if panicValue != nil {
				// net/http recovers a handler's panic, closes the connection
				// (resets the stream in HTTP/2) and logs "http: panic serving
				// <client address>: ...", a line with a client address and no
				// trace_id. For this one value it skips the line and only
				// drops the response. It compares the value itself, so the
				// original panic cannot be passed on, not even wrapped.
				panic(http.ErrAbortHandler)
			}
		}()

		next.ServeHTTP(recorder, r.WithContext(ctx))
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
