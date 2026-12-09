package obs

import (
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"
)

// TestMain fails the package if a test leaves a goroutine running: telemetry
// that outlives its stop function is a leak.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// receivedSpan is a span as the Collector sees it.
type receivedSpan struct {
	service string
	name    string
	traceID string
}

// fakeCollector stands in for the OpenTelemetry Collector: an OTLP/HTTP
// traces receiver that records what is posted to it.
type fakeCollector struct {
	server *httptest.Server

	mu       sync.Mutex
	spans    []receivedSpan
	problems []string
}

func newFakeCollector(t *testing.T) *fakeCollector {
	t.Helper()
	c := &fakeCollector{}
	c.server = httptest.NewServer(http.HandlerFunc(c.receive))
	t.Cleanup(c.server.Close)
	return c
}

// endpoint is the URL a service is configured with to reach this Collector.
func (c *fakeCollector) endpoint() string {
	return c.server.URL + "/v1/traces"
}

func (c *fakeCollector) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)

	c.mu.Lock()
	defer c.mu.Unlock()

	if err != nil {
		c.problems = append(c.problems, "read body: "+err.Error())
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/v1/traces" {
		c.problems = append(c.problems, "unexpected request "+r.Method+" "+r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if contentType := r.Header.Get("Content-Type"); contentType != "application/x-protobuf" {
		c.problems = append(c.problems, "unexpected content type "+contentType)
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}

	var request coltracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &request); err != nil {
		c.problems = append(c.problems, "decode body: "+err.Error())
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	for _, resourceSpans := range request.GetResourceSpans() {
		service := ""
		for _, kv := range resourceSpans.GetResource().GetAttributes() {
			if kv.GetKey() == "service.name" {
				service = kv.GetValue().GetStringValue()
			}
		}
		for _, scopeSpans := range resourceSpans.GetScopeSpans() {
			for _, span := range scopeSpans.GetSpans() {
				c.spans = append(c.spans, receivedSpan{
					service: service,
					name:    span.GetName(),
					traceID: hex.EncodeToString(span.GetTraceId()),
				})
			}
		}
	}
}

// received returns the spans recorded so far and fails the test if the
// Collector got a request it could not accept.
func (c *fakeCollector) received(t *testing.T) []receivedSpan {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, problem := range c.problems {
		t.Errorf("collector: %s", problem)
	}
	return append([]receivedSpan(nil), c.spans...)
}
