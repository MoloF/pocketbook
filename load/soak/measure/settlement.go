package measure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
)

const (
	// SettlementProcess is settlement-service, as the report and the checks
	// per process name it. It settles the bets of the run by the results of
	// its feed.
	SettlementProcess = "settlement-service"
	// ResultsTopic is where feed-simulator writes the results of the
	// markets, with their versions.
	ResultsTopic = "feed.results"
)

// The consumer groups of the settlement: the two of settlement-service and
// the one of wallet-service that applies what it writes.
const (
	SettlementResultsGroup = "settlement-results"
	SettlementBetsGroup    = "settlement-bets"
	WalletSettlementGroup  = "wallet-settlement"
)

// SettlementPool is the name the pool of settlement-service is judged under,
// beside the pools of wallet-service: both label a pool "settlement".
const SettlementPool = "settlement-service"

// SettlementScraped is what one reading of the /metrics of
// settlement-service says.
type SettlementScraped struct {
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
	WatchdogStalls      float64
	// OutboxAge is outbox_oldest_age_seconds of its relay.
	OutboxAge float64
	// ConsumerLag and DeadLetters are by consumer group: the results and
	// the bets.
	ConsumerLag map[string]float64
	DeadLetters map[string]float64
	// The one pool of the service: in use and its size.
	PoolAcquired float64
	PoolMax      float64
}

// ScrapeSettlement reads the state of settlement-service from its /metrics.
func ScrapeSettlement(ctx context.Context, client *http.Client, metricsURL string) (SettlementScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return SettlementScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseSettlementMetrics(response.Body)
}

// parseSettlementMetrics takes what the harness follows of
// settlement-service out of a response in the Prometheus text format. Every
// gauge must be there, as with the other services.
func parseSettlementMetrics(body io.Reader) (SettlementScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return SettlementScraped{}, err
	}
	var state SettlementScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return SettlementScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return SettlementScraped{}, err
	}
	if state.PoolAcquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", "settlement"); err != nil {
		return SettlementScraped{}, err
	}
	if state.PoolMax, err = labeledGauge(families, "db_pool_max_connections", "pool", "settlement"); err != nil {
		return SettlementScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	state.ConsumerLag = byGroup(families["kafka_consumer_lag"], gaugeValue)
	state.DeadLetters = byGroup(families[deadLettersMetric], counterValue)
	return state, nil
}

// ResultRecord is one ResultReported the harness read from feed.results:
// one version of a market's result, with every selection's outcome.
type ResultRecord struct {
	At       time.Time
	Market   string
	Version  int64
	Outcomes map[string]commonv1.Outcome
}

// AppliedRecord is one BetSettlementApplied the harness read from
// bet.events: a version of a result applied to a bet.
type AppliedRecord struct {
	At            time.Time
	Bet           string
	ResultVersion int64
	// Manual marks a settlement by hand, which carries the version of the
	// last result applied before it.
	Manual bool
}

// SettlementMeasured is what the settlement of the bets of a run came to.
type SettlementMeasured struct {
	// Results is the versions of results read from feed.results, and
	// Corrections those of a version above 1.
	Results     int `json:"results"`
	Corrections int `json:"corrections"`
	// Settled is the bets settled and not voided at the end; Resettled the
	// bets that had more than one version of their result applied;
	// VoidedBefore and VoidedAfter the bets voided before and after their
	// settlement.
	Settled      int `json:"settled"`
	Resettled    int `json:"resettled"`
	VoidedBefore int `json:"voided_before_settlement"`
	VoidedAfter  int `json:"voided_after_settlement"`
	// ManualBefore and ManualAfter are the bets settled by hand before a
	// result of the feed was applied to them, and after.
	ManualBefore int `json:"manual_before_result"`
	ManualAfter  int `json:"manual_after_result"`
	// UnsettledEnd, MoneyMismatches and StaleApplied are the numbers of the
	// budgets of the same names.
	UnsettledEnd    int     `json:"unsettled_end"`
	MoneyMismatches int     `json:"money_mismatches"`
	StaleApplied    int     `json:"stale_applied"`
	LatencyMs       Latency `json:"latency_ms"`
	FirstProblem    string  `json:"first_problem,omitempty"`
}

// Failures are the reasons the settlement fails a run beyond its budgets: a
// rule of the settlement the run never reached.
func (m SettlementMeasured) Failures() []string {
	var failures []string
	for _, reached := range []struct {
		count int
		what  string
	}{
		{m.Resettled, "no bet was settled again by a later version of its result: the run did not reach a resettlement"},
		{m.VoidedBefore, "no bet was voided before its settlement: the run did not reach a release"},
		{m.VoidedAfter, "no bet was voided after its settlement: the run did not reach the operation void"},
		{m.ManualBefore, "no bet was settled by hand before its result: the run did not reach a first settlement by hand"},
		{m.ManualAfter, "no bet was settled by hand after its result: the run did not reach a resettlement by hand"},
	} {
		if reached.count == 0 {
			failures = append(failures, reached.what)
		}
	}
	return failures
}

// SettlementOutcome is what settlement-service and the bets' settlement came
// to: its process, outbox, pool and the three settlement groups' lags from
// the samples, the rest from the bet check at the run's end.
type SettlementOutcome struct {
	SettlementMeasured
	MemoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	WatchdogStalls        float64 `json:"watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	PoolPeakShare         float64 `json:"pool_peak_share"`
	// ConsumerLagWorst is, for every consumer group of the settlement, the
	// most messages it was behind in a sample, all its partitions together.
	ConsumerLagWorst map[string]float64 `json:"consumer_lag_worst"`
	// DeadLetters is, for the two groups of settlement-service, the messages
	// they sent to a dead-letter topic: the last count a sample saw. The
	// outcome judges them with the other groups.
	DeadLetters map[string]float64 `json:"-"`
}

// fromSamples fills in what the chain samples taken while settlement-service
// ran say about it, and what wallet-service's samples say about its
// settlement.events consumer.
func (o *SettlementOutcome) fromSamples(samples []ChainSample, ofService []Sample, run time.Duration) error {
	o.ConsumerLagWorst = map[string]float64{SettlementResultsGroup: 0, SettlementBetsGroup: 0, WalletSettlementGroup: 0}
	o.DeadLetters = map[string]float64{SettlementResultsGroup: 0, SettlementBetsGroup: 0}
	memory := memoryTrack{goRuntime: true}
	var goroutines []point
	for _, s := range samples {
		st := s.Settlement
		if st == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: st.RSSBytes, footprint: st.FootprintBytes, heap: st.HeapInuseBytes, reserve: st.RuntimeReserveBytes})
		goroutines = append(goroutines, point{at: s.At, value: st.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, st.Goroutines)
		o.WatchdogStalls = max(o.WatchdogStalls, st.WatchdogStalls)
		o.OutboxAgeWorstS = max(o.OutboxAgeWorstS, st.OutboxAge)
		if st.PoolMax > 0 {
			o.PoolPeakShare = max(o.PoolPeakShare, st.PoolAcquired/st.PoolMax)
		}
		for _, group := range []string{SettlementResultsGroup, SettlementBetsGroup} {
			o.ConsumerLagWorst[group] = max(o.ConsumerLagWorst[group], st.ConsumerLag[group])
			o.DeadLetters[group] = max(o.DeadLetters[group], st.DeadLetters[group])
		}
	}
	for _, s := range ofService {
		o.ConsumerLagWorst[WalletSettlementGroup] = max(o.ConsumerLagWorst[WalletSettlementGroup], s.SettlementLag)
	}
	var ok bool
	if o.MemoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of settlement-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, _, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("settlement-service: %w", err)
	}
	return nil
}
