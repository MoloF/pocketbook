package measure_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
)

// Every pool is judged by its own worst sample, whatever the other pools did
// at the time.
func TestPgBouncer(t *testing.T) {
	got, err := measure.PgBouncer(measuretest.FiveMinutesOfPgBouncerSamples())
	if err != nil {
		t.Fatalf("measurePgBouncer: %v", err)
	}
	want := []measure.PoolOutcome{
		{
			PoolKey: measure.PoolKey{Database: "wallet", User: "wallet"}, WaitWorstMs: 0.5, WaitingPeak: 1,
			Transactions: 720, WaitTotalMs: 0.72, WaitPerTransactionMs: 0.001,
		},
		{
			PoolKey: measure.PoolKey{Database: "wallet_load", User: "wallet"}, WaitWorstMs: 12.25, WaitingPeak: 3,
			Transactions: 9000, WaitTotalMs: 45, WaitPerTransactionMs: 0.005,
		},
	}
	if len(got) != len(want) {
		t.Fatalf("measurePgBouncer = %+v, want %+v", got, want)
	}
	for i := range got {
		// The share per transaction is a division: compared rounded.
		got[i].WaitTotalMs, got[i].WaitPerTransactionMs = measure.Round(got[i].WaitTotalMs), measure.Round(got[i].WaitPerTransactionMs)
		if got[i] != want[i] {
			t.Errorf("pool %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// Nothing seen is nothing to judge, not a pass.
	if pools, err := measure.PgBouncer(nil); err == nil {
		t.Errorf("measurePgBouncer without samples = %+v, want an error", pools)
	}
}

// A PgBouncer that starts again during the run begins its totals from zero.
// The run fails and says why, instead of reading the totals of the new
// PgBouncer as the waits of the run.
func TestPgBouncer_restart(t *testing.T) {
	for _, total := range []string{"total_wait_time", "total_xact_count"} {
		t.Run(total, func(t *testing.T) {
			samples := measuretest.FiveMinutesOfPgBouncerSamples()
			restarted := &samples[30].Pools[1]
			if total == "total_wait_time" {
				restarted.Waited = 0
			} else {
				restarted.Transactions = 3
			}
			_, err := measure.PgBouncer(samples)
			if !errors.Is(err, measure.ErrPgBouncerRestarted) || !strings.Contains(err.Error(), "wallet_load/wallet") {
				t.Errorf("measurePgBouncer = %v, want PgBouncer restarted, naming the pool", err)
			}
		})
	}
}
