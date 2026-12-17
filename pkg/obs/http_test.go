package obs

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// route is the pattern the tests register Middleware under.
const route = "GET /things"

// Sent with every request; neither may show up in a span or a log line.
const (
	queryValue = "5550100"
	userAgent  = "test-agent-7f3a"
)

// middlewareCase is one request through Middleware and what its telemetry
// must say.
type middlewareCase struct {
	name        string
	handler     http.HandlerFunc
	traceparent string

	// wantStatus is the status in the span, the metrics and the log line.
	wantStatus     int
	wantSpanStatus codes.Code
	wantLevel      string
	wantCallerSpan bool
	// wantBody is the body the client was sent.
	wantBody string
	// wantPanic is the panic text the log line gives; empty when the
	// handler returns.
	wantPanic string
}

func TestMiddleware(t *testing.T) {
	writeStatus := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }
	}
	callerTrace := func(flags string) string { return "00-" + testTraceID + "-" + testSpanID + "-" + flags }

	tests := []middlewareCase{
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
			wantBody:       "body",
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
			traceparent:    callerTrace("01"),
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
			wantCallerSpan: true,
		},
		{
			name:           "span is recorded although the caller did not sample",
			handler:        writeStatus(http.StatusOK),
			traceparent:    callerTrace("00"),
			wantStatus:     http.StatusOK,
			wantSpanStatus: codes.Unset,
			wantLevel:      "INFO",
			wantCallerSpan: true,
		},
		{
			name: "handler panics before it answers",
			handler: func(http.ResponseWriter, *http.Request) {
				panicWith("handler failed")
			},
			wantStatus:     http.StatusInternalServerError,
			wantSpanStatus: codes.Error,
			wantLevel:      "ERROR",
			wantPanic:      "handler failed",
		},
		{
			// The client may have seen the 200; the telemetry says 500.
			name: "handler panics after it sent 200 and a body",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("partial body"))
				panicWith("handler failed")
			},
			wantStatus:     http.StatusInternalServerError,
			wantSpanStatus: codes.Error,
			wantLevel:      "ERROR",
			wantBody:       "partial body",
			wantPanic:      "handler failed",
		},
		{
			// The value net/http stays silent for is a cut-off response like
			// any other panic when it comes from the handler.
			name: "handler panics with http.ErrAbortHandler",
			handler: func(http.ResponseWriter, *http.Request) {
				panicWith(http.ErrAbortHandler)
			},
			wantStatus:     http.StatusInternalServerError,
			wantSpanStatus: codes.Error,
			wantLevel:      "ERROR",
			wantPanic:      http.ErrAbortHandler.Error(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			served := serveOnce(t, tt)
			checkResponse(t, tt, served)
			span := checkServerSpan(t, tt, served)
			checkRequestLine(t, tt, served.logs, span)
			checkRequestMetrics(t, served.telemetry, tt.wantStatus)
		})
	}
}

// servedRequest is what one request through Middleware left behind.
type servedRequest struct {
	telemetry *Telemetry
	// passedOn is the panic Middleware ended with, nil when it returned.
	passedOn      any
	response      *httptest.ResponseRecorder
	seenByHandler trace.SpanContext
	spans         tracetest.SpanStubs
	logs          []byte
}

// serveOnce sends tt's request through Middleware with a query value and a
// user agent that must not leak into the telemetry.
func serveOnce(t *testing.T, tt middlewareCase) servedRequest {
	t.Helper()
	var logs bytes.Buffer
	exporter := tracetest.NewInMemoryExporter()
	provider := newTracerProvider(exporter, "test")
	served := servedRequest{
		telemetry: newTelemetry(newLogger(&logs), newMetrics(), provider),
		response:  httptest.NewRecorder(),
	}

	handler := served.telemetry.Middleware(route, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.seenByHandler = trace.SpanContextFromContext(r.Context())
		tt.handler(w, r)
	}))
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/things?phone="+queryValue, nil)
	request.Header.Set("User-Agent", userAgent)
	if tt.traceparent != "" {
		request.Header.Set("traceparent", tt.traceparent)
	}
	served.passedOn = serveAndRecover(handler, served.response, request)

	served.spans = flushSpans(t, provider, exporter)
	served.logs = logs.Bytes()
	return served
}

// checkResponse checks what the client got. After a panic Middleware
// answers nothing itself and ends with the panic net/http stays silent for,
// so the client keeps whatever the handler sent; the recorder reports 200
// even when that is nothing.
func checkResponse(t *testing.T, tt middlewareCase, served servedRequest) {
	t.Helper()
	var wantPassedOn any
	wantSent := tt.wantStatus
	if tt.wantPanic != "" {
		wantPassedOn = http.ErrAbortHandler
		wantSent = http.StatusOK
	}
	if served.passedOn != wantPassedOn {
		t.Errorf("middleware ended with panic %v, want %v", served.passedOn, wantPassedOn)
	}
	if served.response.Code != wantSent {
		t.Errorf("response status = %d, want %d", served.response.Code, wantSent)
	}
	if got := served.response.Body.String(); got != tt.wantBody {
		t.Errorf("response body = %q, want %q", got, tt.wantBody)
	}
}

// checkServerSpan checks the request's only span and returns it.
func checkServerSpan(t *testing.T, tt middlewareCase, served servedRequest) tracetest.SpanStub {
	t.Helper()
	if len(served.spans) != 1 {
		t.Fatalf("exported %d spans, want exactly 1", len(served.spans))
	}
	span := served.spans[0]
	if span.Name != route {
		t.Errorf("span name = %q, want %q", span.Name, route)
	}
	if span.SpanKind != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", span.SpanKind)
	}
	if span.Status.Code != tt.wantSpanStatus {
		t.Errorf("span status = %v, want %v", span.Status.Code, tt.wantSpanStatus)
	}
	// The description is the status name, never a panic's text.
	wantDescription := ""
	if tt.wantSpanStatus == codes.Error {
		wantDescription = http.StatusText(tt.wantStatus)
	}
	if span.Status.Description != wantDescription {
		t.Errorf("span status description = %q, want %q", span.Status.Description, wantDescription)
	}
	if !served.seenByHandler.Equal(span.SpanContext) {
		t.Errorf("handler saw span %v in its context, exported span is %v", served.seenByHandler, span.SpanContext)
	}

	// The attribute set is a whitelist: anything else could carry personal
	// data into the traces.
	if len(span.Attributes) != 1 ||
		span.Attributes[0].Key != "http.response.status_code" ||
		span.Attributes[0].Value.AsInt64() != int64(tt.wantStatus) {
		t.Errorf("span attributes = %v, want only http.response.status_code=%d", span.Attributes, tt.wantStatus)
	}
	if len(span.Events) != 0 {
		t.Errorf("span has events %v, want none", span.Events)
	}
	checkParent(t, span, tt.wantCallerSpan)
	return span
}

// checkParent checks that the span continues the caller's trace when the
// request named one, and starts a new trace otherwise.
func checkParent(t *testing.T, span tracetest.SpanStub, wantCaller bool) {
	t.Helper()
	if !wantCaller {
		if span.Parent.IsValid() {
			t.Errorf("span has parent %v, want a new trace", span.Parent)
		}
		return
	}
	if got := span.SpanContext.TraceID().String(); got != testTraceID {
		t.Errorf("trace id = %s, want the caller's %s", got, testTraceID)
	}
	if got := span.Parent.SpanID().String(); got != testSpanID {
		t.Errorf("parent span id = %s, want the caller's %s", got, testSpanID)
	}
}

// checkRequestLine checks the request's log line, field by field and as a
// whole.
func checkRequestLine(t *testing.T, tt middlewareCase, logs []byte, span tracetest.SpanStub) {
	t.Helper()
	line := decodeLogLine(t, logs)
	checkLogField(t, line, "level", tt.wantLevel)
	checkLogField(t, line, "msg", "http request")
	checkLogField(t, line, "route", route)
	checkLogField(t, line, "trace_id", span.SpanContext.TraceID().String())
	checkLogField(t, line, "span_id", span.SpanContext.SpanID().String())
	if got := line["status"]; got != float64(tt.wantStatus) {
		t.Errorf("log status = %v, want %d", got, tt.wantStatus)
	}
	wantFields := []string{"duration_ms", "level", "msg", "route", "span_id", "status", "time", "trace_id"}
	if tt.wantPanic != "" {
		// Only a panic adds "panic" and "stack".
		wantFields = []string{"duration_ms", "level", "msg", "panic", "route", "span_id", "stack", "status", "time", "trace_id"}
		checkLogField(t, line, "panic", tt.wantPanic)
		if stack, _ := line["stack"].(string); !strings.Contains(stack, "obs.panicWith") {
			t.Errorf("stack does not lead to the function that panicked: %q", stack)
		}
	}
	if got := sortedKeys(line); strings.Join(got, ",") != strings.Join(wantFields, ",") {
		t.Errorf("log fields = %v, want exactly %v", got, wantFields)
	}
	for _, secret := range []string{queryValue, userAgent} {
		if bytes.Contains(logs, []byte(secret)) {
			t.Errorf("log line contains %q from the request: %s", secret, logs)
		}
	}
}

// checkRequestMetrics checks that the request was counted once, in one
// series, and timed once.
func checkRequestMetrics(t *testing.T, telemetry *Telemetry, status int) {
	t.Helper()
	requests := telemetry.metrics.requests.WithLabelValues(route, strconv.Itoa(status))
	if got := testutil.ToFloat64(requests); got != 1 {
		t.Errorf("http_requests_total{route=%q,status=%d} = %v, want 1", route, status, got)
	}
	if got := testutil.CollectAndCount(telemetry.metrics.requests); got != 1 {
		t.Errorf("http_requests_total has %d series, want 1", got)
	}
	if got := histogramCount(t, telemetry, route); got != 1 {
		t.Errorf("http_request_duration_seconds{route=%q} counted %d requests, want 1", route, got)
	}
}

// flushSpans returns the spans provider has ended and shuts it down.
// Shutdown stops the batch goroutine and empties the in-memory exporter,
// hence the copy taken first.
func flushSpans(t *testing.T, provider *sdktrace.TracerProvider, exporter *tracetest.InMemoryExporter) tracetest.SpanStubs {
	t.Helper()
	if err := provider.ForceFlush(context.Background()); err != nil {
		t.Fatalf("flush spans: %v", err)
	}
	exported := exporter.GetSpans()
	if err := provider.Shutdown(context.Background()); err != nil {
		t.Fatalf("shut the provider down: %v", err)
	}
	return exported
}

// panicWith panics with value. It is a function of its own so that a test
// can find its name in the log line's stack.
func panicWith(value any) {
	panic(value)
}

// serveAndRecover serves the request and returns the value the handler
// panicked with, nil when it returned.
func serveAndRecover(handler http.Handler, w http.ResponseWriter, r *http.Request) (panicValue any) {
	defer func() { panicValue = recover() }()
	handler.ServeHTTP(w, r)
	return nil
}

// net/http logs its own line for a recovered panic, with the client address
// and no trace_id. Middleware ends with the one panic value the server stays
// silent for, so the only line about the panic is Middleware's. The server
// has a separate path per protocol, hence both.
func TestMiddleware_noServerLogLine(t *testing.T) {
	tests := []struct {
		name      string
		http2     bool
		wantProto int
	}{
		{name: "HTTP/1.1", wantProto: 1},
		{name: "HTTP/2", http2: true, wantProto: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs, serverLog bytes.Buffer
			exporter := tracetest.NewInMemoryExporter()
			provider := newTracerProvider(exporter, "test")
			telemetry := newTelemetry(newLogger(&logs), newMetrics(), provider)

			// Written by the handler; read after the server is closed.
			var servedProto int
			mux := http.NewServeMux()
			mux.Handle(route, telemetry.Middleware(route, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				servedProto = r.ProtoMajor
				panicWith("handler failed")
			})))

			server := httptest.NewUnstartedServer(mux)
			server.Config.ErrorLog = log.New(&serverLog, "", 0)
			if tt.http2 {
				server.EnableHTTP2 = true
				server.StartTLS()
			} else {
				server.Start()
			}
			// Closing a closed server is allowed: this call is for a test
			// that fails before it closes the server itself.
			defer server.Close()

			request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/things", nil)
			if err != nil {
				t.Fatalf("build the request: %v", err)
			}
			response, err := server.Client().Do(request)
			if err == nil {
				_ = response.Body.Close()
				t.Errorf("client got response %d, want the connection or the stream cut off", response.StatusCode)
			}

			// Close waits for each connection's goroutine. In HTTP/1.1
			// the handler runs on it, so nothing is written after Close.
			// In HTTP/2 the handler has its own goroutine that Close does
			// not wait for, and after a panic the server queues
			// RST_STREAM before it writes its line. What the handler and
			// the middleware write comes before that reset, so both rows
			// are deterministic while the server stays silent. If its line
			// came back, the HTTP/2 row could read serverLog too early:
			// only the HTTP/1.1 row is sure to fail.
			server.Close()
			exported := flushSpans(t, provider, exporter)

			if servedProto != tt.wantProto {
				t.Errorf("request served over HTTP/%d, want HTTP/%d", servedProto, tt.wantProto)
			}
			if serverLog.Len() != 0 {
				t.Errorf("server log is not empty: %s", serverLog.String())
			}
			if len(exported) != 1 {
				t.Fatalf("exported %d spans, want exactly 1", len(exported))
			}

			line := decodeLogLine(t, logs.Bytes())
			checkLogField(t, line, "level", "ERROR")
			checkLogField(t, line, "panic", "handler failed")
			checkLogField(t, line, "trace_id", exported[0].SpanContext.TraceID().String())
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
// observed for pattern.
func histogramCount(t *testing.T, telemetry *Telemetry, pattern string) uint64 {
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
				if label.GetName() == "route" && label.GetValue() == pattern {
					return metric.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}
