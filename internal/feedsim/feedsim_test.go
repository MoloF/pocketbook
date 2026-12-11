package feedsim

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// The service answers /healthz and /metrics, publishes its feed while it
// runs and stops when its context is cancelled, with no Collector to export
// its spans to. TestMain fails the package if anything of it is still
// running afterwards.
func TestServiceAnswersHealthzAndMetricsWhileItPublishes(t *testing.T) {
	ctx := testContext(t)
	writeTo := newTopics(ctx, t)
	cfg := standConfig(t, 99, 100, writeTo)
	// Nobody listens there: a Collector that is down must not be noticed.
	cfg.TracesEndpoint = "http://" + closedAddr(t) + "/v1/traces"

	listener := listen(t)
	addr := listener.Addr().String()
	serveCtx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(serveCtx, cfg, listener) }()

	// No keep-alive: an idle connection would hold goroutines on both sides
	// after the test.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
	do := func(t *testing.T, path string) (int, []byte) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("GET %s: read body: %v", path, err)
		}
		return response.StatusCode, body
	}

	for _, tt := range []struct {
		path       string
		wantStatus int
	}{
		{path: "/healthz", wantStatus: http.StatusOK},
		{path: "/metrics", wantStatus: http.StatusOK},
		{path: "/unknown", wantStatus: http.StatusNotFound},
	} {
		if status, _ := do(t, tt.path); status != tt.wantStatus {
			t.Errorf("GET %s = %d, want %d", tt.path, status, tt.wantStatus)
		}
	}

	// The feed reaches Kafka, and /metrics counts what the brokers
	// confirmed of it.
	readPublished(ctx, t, writeTo.odds, 10)
	_, body := do(t, "/metrics")
	published := seriesOf(t, body, "feed_published_total", map[string]string{"topic": writeTo.odds})
	if published < 10 {
		t.Errorf(`feed_published_total{topic=%q} = %v, want at least the 10 messages the test read`, writeTo.odds, published)
	}
	if watched := seriesOf(t, body, "watchdog_stalls_total", map[string]string{"loop": watchdogPublisher}); watched != 0 {
		t.Errorf("watchdog_stalls_total{loop=%q} = %v, want 0", watchdogPublisher, watched)
	}

	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("the service stopped with %v, want nil", err)
		}
	case <-time.After(waitTimeout):
		t.Fatalf("the service did not stop within %s", waitTimeout)
	}
}

// seriesOf returns the value of the series of a metric with those labels,
// read from a /metrics response. A metric that is missing fails the test:
// an absent series is not the value zero.
func seriesOf(t *testing.T, body []byte, name string, labels map[string]string) float64 {
	t.Helper()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("/metrics is not in the Prometheus text format: %v", err)
	}
	family := families[name]
	if family == nil {
		t.Fatalf("%s is missing from /metrics", name)
	}
	for _, metric := range family.GetMetric() {
		if hasLabels(metric, labels) {
			return metric.GetCounter().GetValue()
		}
	}
	t.Fatalf("%s has no series with the labels %v, only %v", name, labels, family.GetMetric())
	return 0
}

func hasLabels(metric *dto.Metric, labels map[string]string) bool {
	found := map[string]string{}
	for _, label := range metric.GetLabel() {
		found[label.GetName()] = label.GetValue()
	}
	for name, value := range labels {
		if found[name] != value {
			return false
		}
	}
	return true
}

// listen returns a listener on a free port of the loopback.
func listen(t *testing.T) net.Listener {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return listener
}

// closedAddr returns the address of a listener that was closed: nothing
// answers there.
func closedAddr(t *testing.T) string {
	t.Helper()
	listener := listen(t)
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}
