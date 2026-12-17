package app

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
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
