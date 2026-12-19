package app

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// The steps of PlaceBet that write, for the tests that drive the scenarios
// through the API from outside the package.
const (
	StepKey            = stepKey
	StepDay            = stepDay
	StepHold           = stepHold
	StepDayTotal       = stepDayTotal
	StepBet            = stepBet
	StepSelection      = stepSelection
	StepBetAccepted    = stepBetAccepted
	StepBalanceChanged = stepBalanceChanged
	StepAnswer         = stepAnswer
)

// The reasons a settlement is skipped.
const (
	SkippedVoided = skippedVoided
	SkippedManual = skippedManual
	SkippedStale  = skippedStale
)

// SetAfterWrite sets the hook PlaceBet calls after each step that writes;
// nil takes it away.
func (w *Wallet) SetAfterWrite(hook func(ctx context.Context, step string) error) {
	w.afterWrite = hook
}

// Skipped returns settlement_skipped_total's counter for the reason.
func (s *Settler) Skipped(reason string) prometheus.Counter {
	return s.skipped.WithLabelValues(reason)
}

// Operations returns ledger_tx_total's counter for the kind.
func (m *LedgerMetrics) Operations(kind string) prometheus.Counter {
	return m.operationByKind[kind]
}

// Holds returns how many times wallet_hold_duration_seconds observed a
// hold and the sum of the observations, in seconds.
func (m *LedgerMetrics) Holds() (count uint64, sum float64) {
	var metric dto.Metric
	if err := m.holds.Write(&metric); err != nil {
		panic(err)
	}
	return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
}
