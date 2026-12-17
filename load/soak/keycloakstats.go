package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Keycloak's container under the load: CPU and memory as docker stats gives
// them, and the JVM's collector pauses from /metrics on Keycloak's
// management port. Nothing here has a budget. The players' sign-ins and
// renewals are judged; these readings tell a Keycloak short of CPU from one
// that paused when they fail.

// keycloakReadTimeout bounds one reading: docker stats waits about a second
// for its second CPU count.
const keycloakReadTimeout = 10 * time.Second

// keycloakMetricsRequest asks Keycloak's management port for its metrics
// from inside the container, which publishes only its HTTP port. The image
// has neither curl nor wget, so bash writes the request to a TCP socket
// itself, as the stand's healthcheck does. It asks for the Prometheus text
// format, which the harness parses, not for OpenMetrics.
const keycloakMetricsRequest = `exec 3<>/dev/tcp/127.0.0.1/9000 && ` +
	`printf 'GET /metrics HTTP/1.1\r\nHost: localhost\r\nAccept: text/plain; version=0.0.4\r\nConnection: close\r\n\r\n' >&3 && cat <&3`

// keycloakReading is one reading of Keycloak's container.
type keycloakReading struct {
	// CPUPercent is a share of one CPU, as docker stats gives it: 250 is two
	// and a half CPUs.
	CPUPercent  float64 `json:"cpu_percent"`
	MemoryBytes float64 `json:"memory_bytes"`
	// GC is nil when Keycloak's metrics could not be read.
	GC *gcPauses `json:"gc,omitempty"`
}

// gcPauses are the JVM's collector pauses since it started, every collector
// and cause together: jvm_gc_pause_seconds.
type gcPauses struct {
	Count   float64 `json:"count"`
	Seconds float64 `json:"seconds"`
	// LongestSeconds is jvm_gc_pause_seconds_max, the longest pause of the
	// last minutes.
	LongestSeconds float64 `json:"longest_seconds"`
}

// readFailures counts the failed readings of one kind and keeps the first
// reason.
type readFailures struct {
	count int
	first string
}

func (f *readFailures) add(err error) {
	f.count++
	if f.first == "" {
		f.first = err.Error()
	}
}

// keycloakWatch reads Keycloak's container every sampleEvery in a goroutine
// of its own: finding the container and each docker stats take a second or
// more, and neither may hold up the load or the samples. The samples take
// the latest reading, as they take the footprints.
type keycloakWatch struct {
	mu sync.Mutex
	// latest is nil before the first reading and after a failed one: a
	// sample never carries a reading older than the last attempt.
	latest   *keycloakReading
	readings int
	stats    readFailures
	metrics  readFailures
}

// watchKeycloak starts reading Keycloak's container until ctx is done. A
// container it cannot find is a failure the report names, never a run
// failure: nothing of Keycloak is judged.
func watchKeycloak(ctx context.Context, cfg config, logger *log.Logger) *keycloakWatch {
	w := &keycloakWatch{}
	go w.run(ctx, cfg, logger)
	return w
}

func (w *keycloakWatch) run(ctx context.Context, cfg config, logger *log.Logger) {
	findCtx, cancel := context.WithTimeout(ctx, keycloakReadTimeout)
	container, err := standContainer(findCtx, cfg, "keycloak")
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			w.mu.Lock()
			w.stats.add(err)
			w.mu.Unlock()
			logger.Printf("Keycloak is not read: %v", err)
		}
		return
	}
	ticker := time.NewTicker(sampleEvery)
	defer ticker.Stop()
	for {
		w.readOnce(ctx, container)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// readOnce reads the container's CPU and memory, and the collector pauses
// when Keycloak's metrics answer. A reading the run's end cuts short is no
// failure.
func (w *keycloakWatch) readOnce(run context.Context, container string) {
	ctx, cancel := context.WithTimeout(run, keycloakReadTimeout)
	defer cancel()
	stats, statsErr := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.CPUPerc}};{{.MemUsage}}", container).Output()
	var reading keycloakReading
	if statsErr == nil {
		reading, statsErr = parseKeycloakStats(string(stats))
	}
	raw, metricsErr := exec.CommandContext(ctx, "docker", "exec", container, "bash", "-c", keycloakMetricsRequest).Output()
	var pauses gcPauses
	if metricsErr == nil {
		pauses, metricsErr = parseGCPauses(raw)
	}
	if run.Err() != nil {
		return
	}
	w.note(reading, statsErr, pauses, metricsErr)
}

// note keeps one reading, or drops the last one when docker stats failed.
func (w *keycloakWatch) note(reading keycloakReading, statsErr error, pauses gcPauses, metricsErr error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if metricsErr != nil {
		w.metrics.add(fmt.Errorf("the metrics of Keycloak: %w", metricsErr))
	} else {
		reading.GC = &pauses
	}
	if statsErr != nil {
		w.stats.add(fmt.Errorf("docker stats of Keycloak: %w", statsErr))
		w.latest = nil
		return
	}
	w.readings++
	w.latest = &reading
}

// last is the latest reading, nil before the first, after a failed one and
// without a watch.
func (w *keycloakWatch) last() *keycloakReading {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.latest == nil {
		return nil
	}
	reading := *w.latest
	return &reading
}

// parseKeycloakStats reads a docker stats line in the format
// "{{.CPUPerc}};{{.MemUsage}}": "12.34%;512.3MiB / 7.751GiB".
func parseKeycloakStats(line string) (keycloakReading, error) {
	cpu, memory, found := strings.Cut(strings.TrimSpace(line), ";")
	percent, err := strconv.ParseFloat(strings.TrimSuffix(cpu, "%"), 64)
	if !found || !strings.HasSuffix(cpu, "%") || err != nil {
		return keycloakReading{}, fmt.Errorf("docker stats gave %q, not a CPU share and a memory", strings.TrimSpace(line))
	}
	bytesInUse, err := parseMemUsage(memory)
	if err != nil {
		return keycloakReading{}, err
	}
	return keycloakReading{CPUPercent: percent, MemoryBytes: bytesInUse}, nil
}

// parseGCPauses takes the collector pauses out of Keycloak's /metrics answer
// as bash read it off the socket: status line, headers and body. A JVM that
// has not paused yet has no pause series, so its other metrics show that
// the JVM is measured at all.
func parseGCPauses(raw []byte) (gcPauses, error) {
	response, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(raw)), nil)
	if err != nil {
		return gcPauses{}, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return gcPauses{}, fmt.Errorf("status %d, want 200: the metrics are off without KC_METRICS_ENABLED", response.StatusCode)
	}
	families, err := metricFamilies(response.Body)
	if err != nil {
		return gcPauses{}, err
	}
	if families["jvm_memory_used_bytes"] == nil {
		return gcPauses{}, errors.New("no JVM metrics")
	}
	var pauses gcPauses
	for _, metric := range families["jvm_gc_pause_seconds"].GetMetric() {
		pauses.Count += float64(metric.GetSummary().GetSampleCount())
		pauses.Seconds += metric.GetSummary().GetSampleSum()
	}
	for _, metric := range families["jvm_gc_pause_seconds_max"].GetMetric() {
		pauses.LongestSeconds = max(pauses.LongestSeconds, metric.GetGauge().GetValue())
	}
	return pauses, nil
}

// keycloakOutcome is what Keycloak's container came to over the load.
// Nothing here is judged.
type keycloakOutcome struct {
	// Readings counts the watch's readings that went through; the samples
	// below may carry one reading twice.
	Readings int `json:"readings"`
	// The container's CPU over the samples, a share of one CPU in percent,
	// and when its peak came, in seconds since the load started.
	CPUPercentP50   float64 `json:"cpu_percent_p50"`
	CPUPercentP95   float64 `json:"cpu_percent_p95"`
	CPUPercentPeak  float64 `json:"cpu_percent_peak"`
	CPUPeakAtS      float64 `json:"cpu_peak_at_s"`
	MemoryPeakMiB   float64 `json:"memory_peak_mib"`
	MemoryFirstMiB  float64 `json:"memory_first_mib"`
	MemoryLastMiB   float64 `json:"memory_last_mib"`
	StatsFailures   int     `json:"stats_failures"`
	MetricsFailures int     `json:"metrics_failures"`
	FirstFailure    string  `json:"first_failure,omitempty"`
	// GC is the collector pauses between the first and the last metrics
	// reading; nil when none was read.
	GC *gcPauses `json:"gc,omitempty"`
}

// measured is what the samples say of Keycloak, with the watch's readings
// and failures.
func (w *keycloakWatch) measured(samples []chainSample) *keycloakOutcome {
	o := &keycloakOutcome{}
	var cpu []float64
	var firstGC, lastGC *gcPauses
	longest := 0.0
	for _, s := range samples {
		k := s.Keycloak
		if k == nil {
			continue
		}
		if k.CPUPercent > o.CPUPercentPeak {
			o.CPUPercentPeak, o.CPUPeakAtS = k.CPUPercent, rounded(s.At.Seconds())
		}
		memory := k.MemoryBytes / bytesInMiB
		if len(cpu) == 0 {
			o.MemoryFirstMiB = memory
		}
		cpu = append(cpu, k.CPUPercent)
		o.MemoryLastMiB = memory
		o.MemoryPeakMiB = max(o.MemoryPeakMiB, memory)
		if k.GC != nil {
			if firstGC == nil {
				firstGC = k.GC
			}
			lastGC = k.GC
			longest = max(longest, k.GC.LongestSeconds)
		}
	}
	if len(cpu) > 0 {
		slices.Sort(cpu)
		o.CPUPercentP50, o.CPUPercentP95 = cpu[nearestRank(len(cpu), 50)-1], cpu[nearestRank(len(cpu), 95)-1]
	}
	if lastGC != nil {
		o.GC = &gcPauses{Count: lastGC.Count - firstGC.Count, Seconds: lastGC.Seconds - firstGC.Seconds, LongestSeconds: longest}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	o.Readings = w.readings
	o.StatsFailures, o.MetricsFailures = w.stats.count, w.metrics.count
	o.FirstFailure = w.stats.first
	if o.FirstFailure == "" {
		o.FirstFailure = w.metrics.first
	}
	return o
}
