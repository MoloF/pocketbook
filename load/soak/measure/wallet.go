package measure

import (
	"context"
	"io"
	"math"
	"net/http"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// WalletProcess is wallet-service, as the report and the checks per process
// name it.
const WalletProcess = "wallet-service"

// WorkerPool is the service's background pool: the relay, the ledger check,
// the player.events handlers and the key cleanup. Its loops each take a connection, and the pool may be full at an
// instant without a wait: it is judged by its wait, not by its share in use.
const WorkerPool = "worker"

// servicePools are the service's pool names in its metrics' pool label;
// every sample has to have all three.
var servicePools = []string{"requests", WorkerPool, "settlement"}

// The consumer groups whose dead letters a run judges: wallet-service's two
// readers and line-service's feed consumer.
const (
	WalletLineGroup    = "wallet-line"
	WalletPlayersGroup = "wallet-player"
	LineGroup          = "line"
)

// PoolUse is one pool of connections of the service in a sample: its
// connections in use and its size.
type PoolUse struct {
	Acquired float64 `json:"acquired"`
	Max      float64 `json:"max"`
	// Waits and WaitSeconds are db_pool_acquire_waits_total and
	// db_pool_acquire_wait_seconds_total: the acquires that found no idle
	// connection, and how long they waited, since the service started.
	Waits       float64 `json:"waits"`
	WaitSeconds float64 `json:"wait_seconds"`
}

// WalletScraped is what one reading of wallet-service's /metrics says.
type WalletScraped struct {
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
	// Violations is ledger_invariant_violations.
	Violations float64
	// LastReconcile is ledger_reconcile_last_success_timestamp_seconds:
	// Unix time, and zero when no check of the ledger has succeeded yet.
	LastReconcile float64
	// Pools are the pools of connections of the service by their name, the
	// label pool: the requests, the background and the settlements.
	Pools map[string]PoolUse
	// WatchdogStalls is watchdog_stalls_total of the service, summed over
	// its loops: the pieces of work that outlived their deadline.
	WatchdogStalls float64
	// OutboxPending and OutboxAge are outbox_pending_rows and
	// outbox_oldest_age_seconds of the relay of the service.
	OutboxPending float64
	OutboxAge     float64
	// ConsumerLag is kafka_consumer_lag summed over the partitions: how far
	// the consumer of player.events is behind its topic. SettlementLag is
	// the same of the consumer of settlement.events, which the settlement
	// judges.
	ConsumerLag   float64
	SettlementLag float64
	// ProjectionLag is projection_lag_seconds of the copy of the line.
	ProjectionLag float64
	// LineSelections is line_selections: the selections the copy of the line
	// holds in memory, which the tombstones of line-service keep bounded.
	LineSelections float64
	// DeadLetters is dlq_messages_total of the service by its consumer
	// group: the reader of the line and the consumer of the players.
	DeadLetters map[string]float64
}

// ScrapeWallet reads wallet-service's state from its /metrics.
func ScrapeWallet(ctx context.Context, client *http.Client, metricsURL string) (WalletScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return WalletScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseMetrics(response.Body)
}

// parseMetrics takes the gauges the harness follows out of a response in
// the Prometheus text format. Every one of them must be there: a service
// that stopped publishing a gauge would otherwise pass the budget on it.
func parseMetrics(body io.Reader) (WalletScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return WalletScraped{}, err
	}

	var state WalletScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"ledger_invariant_violations", &state.Violations},
		{"ledger_reconcile_last_success_timestamp_seconds", &state.LastReconcile},
		{"outbox_pending_rows", &state.OutboxPending},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
		{"line_selections", &state.LineSelections},
	} {
		*read.into, err = gauge(families, read.name)
		if err != nil {
			return WalletScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return WalletScraped{}, err
	}
	if state.Pools, err = servicePoolUse(families); err != nil {
		return WalletScraped{}, err
	}
	if state.ProjectionLag, err = labeledGauge(families, "projection_lag_seconds", "projection", "line"); err != nil {
		return WalletScraped{}, err
	}
	// A loop has its count of stalls from its first piece of work on: a
	// service that has not checked its ledger yet has no series, and no
	// stall. The lag of a consumer has a series for every partition it
	// holds, and none before it holds one.
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	lags := byGroup(families["kafka_consumer_lag"], gaugeValue)
	state.SettlementLag = lags[WalletSettlementGroup]
	delete(lags, WalletSettlementGroup)
	for _, lag := range lags {
		state.ConsumerLag += lag
	}
	state.DeadLetters = byGroup(families[deadLettersMetric], counterValue)
	return state, nil
}

// servicePoolUse reads every pool of the service; one that is gone is an
// error, as a gone gauge is.
func servicePoolUse(families map[string]*dto.MetricFamily) (map[string]PoolUse, error) {
	pools := map[string]PoolUse{}
	for _, pool := range servicePools {
		var use PoolUse
		var err error
		if use.Acquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", pool); err != nil {
			return nil, err
		}
		if use.Max, err = labeledGauge(families, "db_pool_max_connections", "pool", pool); err != nil {
			return nil, err
		}
		if use.Waits, err = labeledCounter(families, "db_pool_acquire_waits_total", "pool", pool); err != nil {
			return nil, err
		}
		if use.WaitSeconds, err = labeledCounter(families, "db_pool_acquire_wait_seconds_total", "pool", pool); err != nil {
			return nil, err
		}
		pools[pool] = use
	}
	return pools, nil
}

// TakeSample reads the state of the service now.
func TakeSample(ctx context.Context, client *http.Client, metricsURL, program string, loadStarted, serviceStarted time.Time) (Sample, error) {
	at := time.Since(loadStarted)
	state, err := ScrapeWallet(ctx, client, metricsURL)
	if err != nil {
		return Sample{}, err
	}
	return Sample{
		At:                  at,
		RSSBytes:            state.RSSBytes,
		FootprintBytes:      ProcessFootprints.Of(program),
		HeapInuseBytes:      state.HeapInuseBytes,
		RuntimeReserveBytes: state.RuntimeReserveBytes,
		Goroutines:          state.Goroutines,
		Violations:          state.Violations,
		ReconcileAge:        ReconcileAge(time.Now(), state.LastReconcile, serviceStarted),
		Pools:               state.Pools,
		WatchdogStalls:      state.WatchdogStalls,
		OutboxPending:       state.OutboxPending,
		OutboxAge:           seconds(state.OutboxAge),
		ConsumerLag:         state.ConsumerLag,
		SettlementLag:       state.SettlementLag,
		ProjectionLag:       seconds(state.ProjectionLag),
		LineSelections:      state.LineSelections,
		DeadLetters:         state.DeadLetters,
	}, nil
}

// LastSample waits and then reads the state of the service once more. A
// cancelled ctx ends the wait with its error.
func LastSample(
	ctx context.Context, client *http.Client, wait time.Duration,
	loadStarted, serviceStarted time.Time, metricsURL, program string,
) (Sample, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return Sample{}, ctx.Err()
	}
	return TakeSample(ctx, client, metricsURL, program, loadStarted, serviceStarted)
}

// CheckWait is how long after the last bet the service has surely checked
// the ledger again: the interval between two checks, and
// a fifth of it for the check itself.
func CheckWait(reconcileEvery time.Duration) time.Duration {
	return reconcileEvery + reconcileEvery/5
}

// ReconcileAge returns how long before now the service last checked its
// ledger with success. lastSuccess is the Unix time its metric shows, zero
// when no check has succeeded yet: the age is then counted from the start of
// the service, so that a service that never checks grows as old as the run.
func ReconcileAge(now time.Time, lastSuccess float64, serviceStarted time.Time) time.Duration {
	seconds, fraction := math.Modf(lastSuccess)
	last := time.Unix(int64(seconds), int64(fraction*float64(time.Second)))
	if last.Before(serviceStarted) {
		last = serviceStarted
	}
	return max(now.Sub(last), 0)
}

// seconds turns a gauge in seconds into a duration.
func seconds(value float64) time.Duration {
	return time.Duration(value * float64(time.Second))
}
