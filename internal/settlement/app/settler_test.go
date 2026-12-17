package app

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// A reason's series is on /metrics before its first bet, at zero:
// increase() over a series that appears with its first value sees nothing.
func TestNewLeftOutCounter(t *testing.T) {
	if n := testutil.CollectAndCount(newLeftOutCounter(), "settlement_bets_left_out_total"); n != 1 {
		t.Errorf("a new settlement_bets_left_out_total has %d series, want the one of overflow", n)
	}
}
