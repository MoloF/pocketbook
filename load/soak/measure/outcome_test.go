package measure_test

import (
	"testing"
	"time"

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

// Every Go process is judged on its memory less the reserve of its runtime,
// read in its own samples: a reserve that grows with the memory, 2 MiB a
// minute, leaves no slope to judge, while the raw slope and the peak show
// the memory itself.
func TestNewOutcome_runtimeReserve(t *testing.T) {
	run := 5 * time.Minute
	reserve := func(at time.Duration) float64 { return measuretest.Growing(4, 2)(at) * measure.MiB }
	memory := func(at time.Duration) float64 { return 30*measure.MiB + reserve(at) }
	samples := measuretest.FiveMinutesOfSamples(measuretest.Flat(0), measuretest.Flat(60))
	for i, s := range samples {
		samples[i].RSSBytes, samples[i].RuntimeReserveBytes = memory(s.At), reserve(s.At)
	}
	chainSamples := measuretest.FiveMinutesOfChainSamples(measuretest.Flat(0), measuretest.Flat(0))
	for i := range chainSamples {
		s := &chainSamples[i]
		m, r := memory(s.At), reserve(s.At)
		s.Line.RSSBytes, s.Line.RuntimeReserveBytes = m, r
		s.Feed.RSSBytes, s.Feed.RuntimeReserveBytes = m, r
		s.BFF.RSSBytes, s.BFF.RuntimeReserveBytes = m, r
		s.Realtime.RSSBytes, s.Realtime.RuntimeReserveBytes = m, r
		s.Settlement.RSSBytes, s.Settlement.RuntimeReserveBytes = m, r
		s.Player = &measure.PlayerScraped{RSSBytes: m, RuntimeReserveBytes: r, Goroutines: 40}
	}
	measured, err := measure.NewOutcome(measuretest.SoakOfFiveMinutes(), measuretest.HealthySummary(), samples,
		measuretest.HealthyBets(), measuretest.HealthyChain(), chainSamples, measuretest.HealthyRealtime(), measuretest.HealthySettlement())
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	var player measure.PlayerOutcome
	if err := player.FromSamples(chainSamples, run); err != nil {
		t.Fatalf("measure player-service: %v", err)
	}
	for _, tt := range []struct {
		process string
		memory  measure.MemoryOutcome
	}{
		{process: measure.WalletProcess, memory: measured.MemoryOutcome},
		{process: measure.LineProcess, memory: measured.Chain.LineMemory},
		{process: measure.FeedProcess, memory: measured.Chain.FeedMemory},
		{process: measure.BFFProcess, memory: measured.BFF.MemoryOutcome},
		{process: measure.RealtimeProcess, memory: measured.Realtime.MemoryOutcome},
		{process: measure.SettlementProcess, memory: measured.Settlement.MemoryOutcome},
		{process: measure.PlayerProcess, memory: player.MemoryOutcome},
	} {
		t.Run(tt.process, func(t *testing.T) {
			m := tt.memory
			if m.RawMemorySlopeMiBPerMin == nil {
				t.Fatal("no raw slope, want one beside the slope less the reserve")
			}
			if !measuretest.Near(m.MemorySlopeMiBPerMin, 0) || !measuretest.Near(*m.RawMemorySlopeMiBPerMin, 2) {
				t.Errorf("slope %v MiB/min, raw %v; want 0 less the reserve and 2 raw", m.MemorySlopeMiBPerMin, *m.RawMemorySlopeMiBPerMin)
			}
			if m.MemoryPeakMiB != 44 {
				t.Errorf("peak %v MiB, want the memory's own, 44", m.MemoryPeakMiB)
			}
		})
	}
}
