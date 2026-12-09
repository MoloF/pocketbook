package obs

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestMiddleware(t *testing.T) {
	const (
		pattern       = "GET /things"
		callerTraceID = "0af7651916cd43dd8448eb211c80319c"
		callerSpanID  = "b7ad6b7169203331"
		// Sent with every request; must never show up in a span or a log line.
		queryValue = "5550100"
		userAgent  = "test-agent-7f3a"
	)

	writeStatus := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }
	}

	tests := []struct {
		name        string
		handler     http.HandlerFunc
		traceparent string

		wantStatus     int
		wantSpanStatus codes.Code
		wantLevel      string
		wantCallerSpan bool
	}{
		{
			name:           "handler writes 200",
			handler:        writeStatus(http.StatusOK),
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
		},
		{
			name:           "handler writes nothing",
			handler:        func(http.ResponseWriter, *http.Request) {},
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
		},
		{
			name: "handler writes a body without a status",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("body"))
			},
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
		},
		{
			name:           "client error is not a failure of the service",
			handler:        writeStatus(http.StatusNotFound),
			wantStatus:     http.StatusNotFound,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
		},
		{
			name:           "server error marks the span and the log line",
			handler:        writeStatus(http.StatusInternalServerError),
			wantStatus:     http.StatusInternalServerError,
			wantSpanStatus: codes.Error,
			wantLevel:      "ERROR",
		},
		{
			name:           "caller's trace is continued",
			handler:        writeStatus(http.StatusOK),
			traceparent:    "00-" + callerTraceID + "-" + callerSpanID + "-01",
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
			wantCallerSpan: true,
		},
		{
			name:           "span is recorded although the caller did not sample",
			handler:        writeStatus(http.StatusOK),
			traceparent:    "00-" + callerTraceID + "-" + callerSpanID + "-00",
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
			wantCallerSpan: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			exporter := tracetest.NewInMemoryExporter()
			provider := newTracerProvider(exporter, "test")
			telemetry := newTelemetry(newLogger(&logs), newMetrics(), provider)

			// The span the handler finds in its request context.
			var seenByHandler trace.SpanContext
			handler := telemetry.Middleware(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seenByHandler = trace.SpanContextFromContext(r.Context())
				tt.handler(w, r)
			}))

			request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/things?phone="+queryValue, nil)
			request.Header.Set("User-Agent", userAgent)
			if tt.traceparent != "" {
				request.Header.Set("traceparent", tt.traceparent)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != tt.wantStatus {
				t.Errorf("response status = %d, want %d", response.Code, tt.wantStatus)
			}

			if err := provider.ForceFlush(context.Background()); err != nil {
				t.Fatalf("flush spans: %v", err)
			}
			exported := exporter.GetSpans()
			// Shutdown stops the batch goroutine; it also empties the
			// in-memory exporter, hence the copy taken above.
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Fatalf("shut the provider down: %v", err)
			}

			if len(exported) != 1 {
				t.Fatalf("exported %d spans, want exactly 1", len(exported))
			}
			span := exported[0]
			if span.Name != pattern {
				t.Errorf("span name = %q, want %q", span.Name, pattern)
			}
			if span.SpanKind != trace.SpanKindServer {
				t.Errorf("span kind = %v, want server", span.SpanKind)
			}
			if span.Status.Code != tt.wantSpanStatus {
				t.Errorf("span status = %v, want %v", span.Status.Code, tt.wantSpanStatus)
			}
			if !seenByHandler.Equal(span.SpanContext) {
				t.Errorf("handler saw span %v in its context, exported span is %v", seenByHandler, span.SpanContext)
			}

			// The attribute set is a whitelist: anything else could carry
			// personal data into the traces.
			if len(span.Attributes) != 1 ||
				span.Attributes[0].Key != "http.response.status_code" ||
				span.Attributes[0].Value.AsInt64() != int64(tt.wantStatus) {
				t.Errorf("span attributes = %v, want only http.response.status_code=%d", span.Attributes, tt.wantStatus)
			}

			if tt.wantCallerSpan {
				if got := span.SpanContext.TraceID().String(); got != callerTraceID {
					t.Errorf("trace id = %s, want the caller's %s", got, callerTraceID)
				}
				if got := span.Parent.SpanID().String(); got != callerSpanID {
					t.Errorf("parent span id = %s, want the caller's %s", got, callerSpanID)
				}
			} else if span.Parent.IsValid() {
				t.Errorf("span has parent %v, want a new trace", span.Parent)
			}

			line := decodeLogLine(t, logs.Bytes())
			checkLogField(t, line, "level", tt.wantLevel)
			checkLogField(t, line, "msg", "http request")
			checkLogField(t, line, "route", pattern)
			checkLogField(t, line, "trace_id", span.SpanContext.TraceID().String())
			checkLogField(t, line, "span_id", span.SpanContext.SpanID().String())
			if got := line["status"]; got != float64(tt.wantStatus) {
				t.Errorf("log status = %v, want %d", got, tt.wantStatus)
			}
			wantFields := []string{"duration_ms", "level", "msg", "route", "span_id", "status", "time", "trace_id"}
			if got := sortedKeys(line); strings.Join(got, ",") != strings.Join(wantFields, ",") {
				t.Errorf("log fields = %v, want exactly %v", got, wantFields)
			}
			for _, secret := range []string{queryValue, userAgent} {
				if strings.Contains(logs.String(), secret) {
					t.Errorf("log line contains %q from the request: %s", secret, logs.String())
				}
			}

			requests := telemetry.metrics.requests.WithLabelValues(pattern, strconv.Itoa(tt.wantStatus))
			if got := testutil.ToFloat64(requests); got != 1 {
				t.Errorf("http_requests_total{route=%q,status=%d} = %v, want 1", pattern, tt.wantStatus, got)
			}
			if got := testutil.CollectAndCount(telemetry.metrics.requests); got != 1 {
				t.Errorf("http_requests_total has %d series, want 1", got)
			}
			if got := histogramCount(t, telemetry, pattern); got != 1 {
				t.Errorf("http_request_duration_seconds{route=%q} counted %d requests, want 1", pattern, got)
			}
		})
	}
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// histogramCount returns how many requests the duration histogram has
// observed for route.
func histogramCount(t *testing.T, telemetry *Telemetry, route string) uint64 {
	t.Helper()
	families, err := telemetry.metrics.registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "http_request_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "route" && label.GetValue() == route {
					return metric.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}
