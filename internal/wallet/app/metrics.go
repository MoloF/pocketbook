package app

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
)

// holdBuckets bound how long a stake stays held, in seconds: from a second
// to a week. A bet on the stand waits minutes for the end of its match; a
// bet on a match of next week waits days.
var holdBuckets = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 3 * 3600, 12 * 3600, 24 * 3600, 3 * 24 * 3600, 7 * 24 * 3600}

// LedgerMetrics counts the ledger's operations once their transaction has
// committed: a transaction that rolls back posted nothing. A repeat was
// counted by the call that made its operation, and is not counted again.
// The bets and the settlements share it, so it is made once per service.
type LedgerMetrics struct {
	// operations counts by kind, every kind from 0: increase() of a series
	// that appears with its first operation misses that one.
	operations      *prometheus.CounterVec
	operationByKind map[string]prometheus.Counter
	// holds observes the time from a bet's acceptance, which placed its
	// hold in the same transaction, to the release, loss or win that took
	// the stake out.
	holds prometheus.Histogram
}

// NewLedgerMetrics returns the metrics of the ledger, ledger_tx_total and
// wallet_hold_duration_seconds.
func NewLedgerMetrics() *LedgerMetrics {
	m := &LedgerMetrics{
		operations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_tx_total",
			Help: "Operations of the ledger committed, by kind: deposit, hold, release, loss, win, resettlement or void.",
		}, []string{"kind"}),
		operationByKind: map[string]prometheus.Counter{},
		holds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wallet_hold_duration_seconds",
			Help:    "How long a bet's stake stayed held: from the bet's acceptance to the release, loss or win that took it out of the hold.",
			Buckets: holdBuckets,
		}),
	}
	for _, kind := range ledger.Kinds() {
		m.operationByKind[kind] = m.operations.WithLabelValues(kind)
	}
	return m
}

// Collectors returns the metrics of the ledger, for Telemetry.Register.
func (m *LedgerMetrics) Collectors() []prometheus.Collector {
	return []prometheus.Collector{m.operations, m.holds}
}

// committed counts an operation of a committed transaction. The zero
// Operation, of a bet refused before its hold, counts nothing.
func (m *LedgerMetrics) committed(op ledger.Operation) {
	if counter, known := m.operationByKind[op.Kind]; known && !op.Repeated {
		counter.Inc()
	}
}

// committedFor counts an operation on the bet, and when it closes the
// bet's hold, how long the stake was held.
func (m *LedgerMetrics) committedFor(bet betting.Bet, op ledger.Operation) {
	m.committed(op)
	if op.ClosesHold && !op.Repeated {
		m.holds.Observe(op.CreatedAt.Sub(bet.AcceptedAt).Seconds())
	}
}
