package main

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseKeycloakStats(t *testing.T) {
	tests := []struct {
		line    string
		want    keycloakReading
		wantErr bool
	}{
		{line: "12.34%;512.5MiB / 7.75GiB\n", want: keycloakReading{CPUPercent: 12.34, MemoryBytes: 512.5 * (1 << 20)}},
		{line: "312.08%;1.25GiB / 15.6GiB", want: keycloakReading{CPUPercent: 312.08, MemoryBytes: 1.25 * (1 << 30)}},
		{line: "0.00%;600MB / 8GB", want: keycloakReading{MemoryBytes: 600e6}},
		{line: "--;-- / --", wantErr: true},
		{line: "12.34;512MiB / 7GiB", wantErr: true},
		{line: "12.34%", wantErr: true},
		{line: "", wantErr: true},
	}
	for _, tt := range tests {
		got, err := parseKeycloakStats(tt.line)
		if (err != nil) != tt.wantErr || got.CPUPercent != tt.want.CPUPercent || got.MemoryBytes != tt.want.MemoryBytes {
			t.Errorf("parseKeycloakStats(%q) = %+v, %v; want %+v, an error %v", tt.line, got, err, tt.want, tt.wantErr)
		}
	}
}

// chunked is an answer 200 of /metrics with the body in the pieces given,
// as a chunked transfer sends them and bash reads them off the socket.
func chunked(pieces ...string) string {
	answer := "HTTP/1.1 200 OK\r\ncontent-type: text/plain; version=0.0.4; charset=utf-8\r\ntransfer-encoding: chunked\r\n\r\n"
	for _, piece := range pieces {
		answer += fmt.Sprintf("%x\r\n%s\r\n", len(piece), piece)
	}
	return answer + "0\r\n\r\n"
}

// keycloakMetrics is Keycloak 26's /metrics answer on its management port:
// two collectors that paused.
var keycloakMetrics = chunked(
	"# TYPE jvm_memory_used_bytes gauge\n"+
		"jvm_memory_used_bytes{area=\"heap\",id=\"G1 Eden Space\"} 2.5165824E7\n"+
		"# TYPE jvm_gc_pause_seconds summary\n",
	"jvm_gc_pause_seconds_count{action=\"end of minor GC\",cause=\"G1 Evacuation Pause\",gc=\"G1 Young Generation\"} 40\n"+
		"jvm_gc_pause_seconds_sum{action=\"end of minor GC\",cause=\"G1 Evacuation Pause\",gc=\"G1 Young Generation\"} 0.3\n"+
		"jvm_gc_pause_seconds_count{action=\"end of major GC\",cause=\"System.gc()\",gc=\"G1 Old Generation\"} 2\n"+
		"jvm_gc_pause_seconds_sum{action=\"end of major GC\",cause=\"System.gc()\",gc=\"G1 Old Generation\"} 0.2\n",
	"# TYPE jvm_gc_pause_seconds_max gauge\n"+
		"jvm_gc_pause_seconds_max{action=\"end of minor GC\",cause=\"G1 Evacuation Pause\",gc=\"G1 Young Generation\"} 0.012\n"+
		"jvm_gc_pause_seconds_max{action=\"end of major GC\",cause=\"System.gc()\",gc=\"G1 Old Generation\"} 0.15\n",
)

// errTestMetrics is a reading of the metrics that failed.
var errTestMetrics = errors.New("the metrics of Keycloak: status 404, want 200")

func TestParseGCPauses(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    gcPauses
		wantErr string
	}{
		{name: "two collectors", raw: keycloakMetrics, want: gcPauses{Count: 42, Seconds: 0.5, LongestSeconds: 0.15}},
		{
			name: "a JVM that has not paused yet",
			raw:  chunked("# TYPE jvm_memory_used_bytes gauge\njvm_memory_used_bytes{area=\"heap\",id=\"G1 Eden Space\"} 1024\n"),
		},
		{
			name: "OpenMetrics all the same",
			raw: chunked("# TYPE jvm_memory_used_bytes gauge\njvm_memory_used_bytes{area=\"heap\",id=\"G1 Eden Space\"} 1024\n" +
				"# TYPE jvm_gc_pause_seconds summary\n# UNIT jvm_gc_pause_seconds seconds\n" +
				"jvm_gc_pause_seconds_count{gc=\"G1 Young Generation\"} 3\njvm_gc_pause_seconds_sum{gc=\"G1 Young Generation\"} 0.03\n# EOF\n"),
			want: gcPauses{Count: 3, Seconds: 0.03},
		},
		{name: "metrics off", raw: "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n", wantErr: "KC_METRICS_ENABLED"},
		{name: "no JVM metrics", raw: chunked("# TYPE up gauge\nup 1\n"), wantErr: "no JVM metrics"},
		{name: "no answer", raw: "", wantErr: "EOF"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseGCPauses([]byte(tt.raw))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseGCPauses = %+v, %v; want an error with %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil || got.Count != tt.want.Count || rounded(got.Seconds) != tt.want.Seconds || got.LongestSeconds != tt.want.LongestSeconds {
				t.Fatalf("parseGCPauses = %+v, %v; want %+v", got, err, tt.want)
			}
		})
	}
}

// Chain samples carry Keycloak's latest reading: the outcome takes the CPU
// over them, its peak and when it came, the memory, and the collector
// pauses between the first and the last metrics reading.
func TestKeycloakOutcome(t *testing.T) {
	var samples []chainSample
	for i := range 20 {
		reading := &keycloakReading{CPUPercent: float64(10 * (i + 1)), MemoryBytes: float64(500+i) * bytesInMiB}
		if i >= 2 {
			reading.GC = &gcPauses{Count: float64(100 + i), Seconds: 1 + float64(i)/100, LongestSeconds: 0.01}
		}
		if i == 12 {
			reading.CPUPercent, reading.GC.LongestSeconds = 390, 0.4
		}
		samples = append(samples, chainSample{At: time.Duration(i) * 5 * time.Second, Keycloak: reading})
	}
	// Before the first reading the samples carry none.
	samples = append([]chainSample{{}}, samples...)
	w := &keycloakWatch{readings: 20}
	w.metrics.add(errTestMetrics)
	got := w.measured(samples)
	if got.GC != nil {
		got.GC.Seconds = rounded(got.GC.Seconds)
	}
	want := &keycloakOutcome{
		Readings: 20, CPUPercentP50: 100, CPUPercentP95: 200, CPUPercentPeak: 390, CPUPeakAtS: 60,
		MemoryPeakMiB: 519, MemoryFirstMiB: 500, MemoryLastMiB: 519,
		MetricsFailures: 1, FirstFailure: errTestMetrics.Error(),
		GC: &gcPauses{Count: 17, Seconds: 0.17, LongestSeconds: 0.4},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the samples give %+v with the pauses %+v, want %+v with %+v", got, got.GC, want, want.GC)
	}

	none := (&keycloakWatch{}).measured([]chainSample{{}, {}})
	if none.Readings != 0 || none.GC != nil || none.CPUPercentPeak != 0 {
		t.Fatalf("samples without a Keycloak reading give %+v, want nothing measured", none)
	}
}

// A failed docker stats drops the last reading, so no sample carries a
// stale one, and only the readings that went through are counted; metrics
// that fail leave a reading without its pauses.
func TestKeycloakWatch_note(t *testing.T) {
	cpu := func(percent float64) keycloakReading {
		return keycloakReading{CPUPercent: percent, MemoryBytes: bytesInMiB}
	}
	errStats := errors.New("docker stats timed out")
	pauses := gcPauses{Count: 3, Seconds: 0.03}
	tests := []struct {
		name         string
		statsErr     error
		metricsErr   error
		wantLast     *keycloakReading
		wantReadings int
	}{
		{name: "both read", wantLast: &keycloakReading{CPUPercent: 40, MemoryBytes: bytesInMiB, GC: &pauses}, wantReadings: 2},
		{name: "metrics failed", metricsErr: errTestMetrics, wantLast: &keycloakReading{CPUPercent: 40, MemoryBytes: bytesInMiB}, wantReadings: 2},
		{name: "docker stats failed", statsErr: errStats, wantReadings: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &keycloakWatch{}
			w.note(cpu(10), nil, pauses, nil)
			w.note(cpu(40), tt.statsErr, pauses, tt.metricsErr)
			if got := w.last(); !reflect.DeepEqual(got, tt.wantLast) || w.readings != tt.wantReadings {
				t.Fatalf("last %+v after %d readings, want %+v after %d", got, w.readings, tt.wantLast, tt.wantReadings)
			}
		})
	}
	if (*keycloakWatch)(nil).last() != nil {
		t.Fatal("a run without a watch has a reading")
	}
}
