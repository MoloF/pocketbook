package obs

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metrics is the registry of one service process and the HTTP instruments
// that Middleware fills.
//
// Labels never hold player_id or bet_id: a label value per player or per bet
// would create a time series for each of them. Identifiers belong to traces
// and logs.
type metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func newMetrics() *metrics {
	m := &metrics{
		// An own registry instead of the global one: the service exposes
		// exactly what is registered here, and two instances in one test
		// binary do not collide.
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "HTTP requests served, by route and response status.",
		}, []string{"route", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "Time taken to serve an HTTP request, by route.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.requests,
		m.duration,
	)
	return m
}

// Register adds metrics of the service's own to the ones /metrics serves:
// what the service measures about its domain, which this package knows
// nothing of. The rule about labels above holds for them too.
//
// It fails when a metric of the same name is registered already.
func (t *Telemetry) Register(collectors ...prometheus.Collector) error {
	for _, collector := range collectors {
		if err := t.metrics.registry.Register(collector); err != nil {
			return fmt.Errorf("obs: register a metric: %w", err)
		}
	}
	return nil
}

// DescribeMetrics returns every registered metric, a line each, sorted:
// name, help, unit and labels. A vector that has no series yet is among
// them, which a scrape of /metrics leaves out.
func (t *Telemetry) DescribeMetrics() []string {
	descs := make(chan *prometheus.Desc)
	go func() {
		t.metrics.registry.Describe(descs)
		close(descs)
	}()
	var lines []string
	for desc := range descs {
		lines = append(lines, desc.String())
	}
	slices.Sort(lines)
	return lines
}

// MetricsHandler serves the metrics of the process in the Prometheus text
// format.
//
// Mount it without Middleware: a scrape every few seconds would otherwise
// add a trace and a log line each time and bury the requests that matter.
//
// The answer is never compressed, whatever the scrape accepts: the scrapes
// are local, Prometheus of the stand and the soak, and a gzip writer of
// about 1.5 MiB a scrape was the largest spike of the heap of a small
// service, which the soak judges (round 4 of T-0015).
func (t *Telemetry) MetricsHandler() http.Handler {
	return promhttp.HandlerFor(t.metrics.registry, promhttp.HandlerOpts{DisableCompression: true})
}
