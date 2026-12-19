package measure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// RealtimeProcess is realtime-service, as the report and the checks per
// process name it. With bets it runs once BFF does, with a connection per
// player, the brand's guests beside them, and the chain samples read its
// process.
const RealtimeProcess = "realtime-service"

// goroutinesPerConnection is what a client's connection holds of
// realtime-service: the goroutine that reads it and the one that writes to
// it and pings. Reconnections and probes move the connections by a few
// either way, each by two goroutines, so the slope is taken of the
// goroutines less those of the connections: a goroutine left behind stays
// in it. A connection whose goroutines never end stays counted, and the
// budget realtime_connections_end judges it.
const goroutinesPerConnection = 2

// RealtimeScraped is what one reading of the /metrics of realtime-service
// says.
type RealtimeScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	// RuntimeReserveBytes is the reserve of its Go runtime: the free heap it
	// keeps and the stacks of its goroutines (runtimeReserve).
	RuntimeReserveBytes float64
	Goroutines          float64
	Connections         float64
	LineSelections      float64
	ProjectionLag       float64
	Skipped             float64
	WatchdogStalls      float64
}

// ScrapeRealtime reads the state of realtime-service from its /metrics.
func ScrapeRealtime(ctx context.Context, client *http.Client, metricsURL string) (RealtimeScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return RealtimeScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseRealtimeMetrics(response.Body)
}

// parseRealtimeMetrics takes what the harness follows of realtime-service
// out of a response in the Prometheus text format. Every gauge must be
// there, as with the service.
func parseRealtimeMetrics(body io.Reader) (RealtimeScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return RealtimeScraped{}, err
	}
	var state RealtimeScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"line_selections", &state.LineSelections},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return RealtimeScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return RealtimeScraped{}, err
	}
	// The connections of the guests and of the players, one series each.
	for _, kind := range []string{"guest", "player"} {
		connections, err := labeledGauge(families, "realtime_connections", "kind", kind)
		if err != nil {
			return RealtimeScraped{}, err
		}
		state.Connections += connections
	}
	if state.ProjectionLag, err = labeledGauge(families, "projection_lag_seconds", "projection", "line"); err != nil {
		return RealtimeScraped{}, err
	}
	// A skipped message has a series for its topic and reason from then
	// on, and a loop a stall count from its first piece of work on: none
	// there is none.
	state.Skipped = sum(families["realtime_messages_skipped_total"])
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}

// RealtimeOutcome is what realtime-service and its clients came to: its
// process and its line copy from the chain samples, the rest from the
// clients, the probes and the run's end.
type RealtimeOutcome struct {
	MemoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	// GoroutinesFloorStart and GoroutinesFloorEnd are the floor the slope
	// is taken of, the goroutines less two for every connection, at the
	// start and at the end of the last two thirds.
	GoroutinesFloorStart float64 `json:"goroutines_floor_start"`
	GoroutinesFloorEnd   float64 `json:"goroutines_floor_end"`
	GoroutinesPeak       float64 `json:"goroutines_peak"`
	// The goroutines before the first client and once the last one had
	// gone, and how many more there were then.
	GoroutinesBaseline  float64 `json:"goroutines_baseline"`
	GoroutinesEnd       float64 `json:"goroutines_end"`
	GoroutinesEndExcess float64 `json:"goroutines_end_excess"`
	ConnectionsPeak     float64 `json:"connections_peak"`
	ConnectionsEnd      float64 `json:"connections_end"`
	ProjectionLagWorstS float64 `json:"projection_lag_worst_s"`
	LineSelectionsPeak  float64 `json:"line_selections_peak"`
	MessagesSkipped     float64 `json:"messages_skipped"`
	WatchdogStalls      float64 `json:"watchdog_stalls"`
	// Deltas counts the selections the deltas carried to the clients,
	// DeltasUnmatched those with no state of line.odds the harness read, and
	// DeltasBeforeLoad those whose state line.odds got before the load. The
	// latency is the rest's: the clients connect before the load and run
	// through the site's warm-up, and the budget was measured from the load's
	// start to the clients' end.
	Deltas           int     `json:"deltas"`
	DeltasUnmatched  int     `json:"deltas_unmatched"`
	DeltasBeforeLoad int     `json:"deltas_before_load"`
	DeltaLatencyMs   Latency `json:"delta_latency_ms"`
	// The events of the accepted bets: those a player had to get, those it
	// did not, and those it was excused for, having had no connection then.
	BetEvents      int     `json:"bet_events"`
	EventsExpected int     `json:"events_expected"`
	EventsMissed   int     `json:"events_missed"`
	EventsExcused  int     `json:"events_excused"`
	EventLatencyMs Latency `json:"event_latency_ms"`
	// SeqViolations and UnexpectedCloses are counted by the clients, each
	// with the first one.
	SeqViolations        int    `json:"seq_violations"`
	FirstSeqViolation    string `json:"first_seq_violation,omitempty"`
	UnexpectedCloses     int    `json:"unexpected_closes"`
	FirstUnexpectedClose string `json:"first_unexpected_close,omitempty"`
	// GuestPersonalEvents is how many personal events the guests got.
	GuestPersonalEvents int `json:"guest_personal_events"`
	// The probes that got their close: 1013 and 1008.
	SlowClientsClosed     int `json:"slow_clients_closed"`
	UnknownCommandsClosed int `json:"unknown_commands_closed"`
	// ShutdownS is how long the service took to stop with clients
	// connected, from SIGTERM to its exit.
	ShutdownS float64 `json:"shutdown_s"`
}

// fromSamples fills in what the samples of the chain say of
// realtime-service: the ones taken while it ran.
func (o *RealtimeOutcome) fromSamples(samples []ChainSample, run time.Duration) error {
	memory := memoryTrack{goRuntime: true}
	var goroutines []Point
	for _, s := range samples {
		r := s.Realtime
		if r == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: r.RSSBytes, footprint: r.FootprintBytes, heap: r.HeapInuseBytes, reserve: r.RuntimeReserveBytes})
		goroutines = append(goroutines, Point{At: s.At, Value: r.Goroutines - goroutinesPerConnection*r.Connections})
		o.GoroutinesPeak = max(o.GoroutinesPeak, r.Goroutines)
		o.ConnectionsPeak = max(o.ConnectionsPeak, r.Connections)
		o.ProjectionLagWorstS = max(o.ProjectionLagWorstS, r.ProjectionLag)
		o.LineSelectionsPeak = max(o.LineSelectionsPeak, r.LineSelections)
		o.MessagesSkipped = max(o.MessagesSkipped, r.Skipped)
		o.WatchdogStalls = max(o.WatchdogStalls, r.WatchdogStalls)
	}
	var ok bool
	if o.MemoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of realtime-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	var floor []Point
	if o.GoroutinesSlopePerMin, floor, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("realtime-service: %w", err)
	}
	o.GoroutinesFloorStart, o.GoroutinesFloorEnd = floorEnds(floor)
	return nil
}
