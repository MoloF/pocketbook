package measure_test

import (
	"testing"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// steadyRun is a five-minute run whose samples neither grow nor shrink.
func steadyRun() (profile.Profile, []measure.Sample, []measure.ChainSample) {
	return measuretest.SoakOfFiveMinutes(),
		measuretest.FiveMinutesOfSamples(measuretest.Flat(120), measuretest.Flat(60)),
		measuretest.FiveMinutesOfChainSamples(measuretest.Flat(50), measuretest.Flat(30))
}

// A rate is what ended over the length of the run: the requests of k6 and
// the bets of the harness alike.
func TestNewOutcome_rate(t *testing.T) {
	p, steady, steadyChain := steadyRun()

	t.Run("rate is the requests over the length of the run", func(t *testing.T) {
		summary := measuretest.HealthySummary()
		summary.Requests = 27000
		measured, err := measure.NewOutcome(p, summary, steady, measuretest.HealthyBets(), measuretest.HealthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if !measuretest.Near(measured.RatePerSecond, 90) || !measuretest.Near(measured.RateShare, 0.9) {
			t.Errorf("rate = %v per second, share %v; want 90 and 0.9", measured.RatePerSecond, measured.RateShare)
		}
	})

	t.Run("the bets: every first call of a key that ended, over the length of the run", func(t *testing.T) {
		bets := measuretest.HealthyBets()
		bets.Bets = 13500
		measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), steady, bets, measuretest.HealthyChain(), steadyChain, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if got := measured.Bets; got == nil || !measuretest.Near(got.RatePerSecond, 45) || !measuretest.Near(got.RateShare, 0.9) {
			t.Errorf("bets %+v, want 45 per second, share 0.9", got)
		}
	})
}

// What a profile does not run is not in the outcome, and so is not judged.
func TestNewOutcome_nothingToMeasure(t *testing.T) {
	p, steady, _ := steadyRun()

	t.Run("a profile without bets has no outcome of bets", func(t *testing.T) {
		measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), steady, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.Bets != nil {
			t.Errorf("bets = %+v, want none", measured.Bets)
		}
	})

	t.Run("a profile without a feed has no outcome of the chain", func(t *testing.T) {
		measured, err := measure.NewOutcome(p, measuretest.HealthySummary(), steady, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("measure: %v", err)
		}
		if measured.Chain != nil {
			t.Errorf("chain = %+v, want none", measured.Chain)
		}
	})
}

// A run whose samples cannot tell a slope, or whose load sent nothing, is
// not measured at all: there is nothing to judge.
func TestNewOutcome_failures(t *testing.T) {
	p, steady, steadyChain := steadyRun()
	tests := []struct {
		name         string
		requests     int
		samples      []measure.Sample
		bets         *measure.BetsOutcome
		chain        *measure.ChainOutcome
		chainSamples []measure.ChainSample
	}{
		{name: "a load that sent nothing cannot pass", requests: 0, samples: steady, bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: steadyChain},
		{name: "no samples", requests: 30000, samples: nil, bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: steadyChain},
		{name: "one sample in the judged part", requests: 30000, samples: steady[:21], bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: steadyChain}, // 0 s ... 100 s
		{name: "samples of the first third only", requests: 30000, samples: steady[:10], bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: steadyChain},
		// Like a load that sent nothing: no bet, no error, no latency.
		{name: "bets of which none ended cannot pass", requests: 30000, samples: steady, bets: &measure.BetsOutcome{Dropped: 15000}, chain: measuretest.HealthyChain(), chainSamples: steadyChain},
		// A chain whose samples cannot tell a slope either.
		{name: "no samples of the chain", requests: 30000, samples: steady, bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: nil},
		{name: "samples of the chain of the first third only", requests: 30000, samples: steady, bets: measuretest.HealthyBets(), chain: measuretest.HealthyChain(), chainSamples: steadyChain[:10]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary := measuretest.HealthySummary()
			summary.Requests = tt.requests
			if measured, err := measure.NewOutcome(p, summary, tt.samples, tt.bets, tt.chain, tt.chainSamples, nil, nil); err == nil {
				t.Errorf("measure = %+v, want an error", measured)
			}
		})
	}
}
