package measuretest

import (
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// FiveMinutesOfSamples is a sample every 5 s of a five-minute run. The
// ledger of the service is sound in each of them: no violation, the last
// check two seconds old, one connection of each pool in use, and 500
// selections in its copy of the line. Its Go runtime holds a reserve of
// 3 MiB.
func FiveMinutesOfSamples(rssMiB, goroutines func(time.Duration) float64) []measure.Sample {
	samples := make([]measure.Sample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, measure.Sample{
			At: at, RSSBytes: rssMiB(at) * measure.MiB, RuntimeReserveBytes: 3 * measure.MiB, Goroutines: goroutines(at),
			ReconcileAge:   2 * time.Second,
			Pools:          map[string]measure.PoolUse{"requests": {Acquired: 1, Max: 10}, "worker": {Acquired: 1, Max: 4}, "settlement": {Acquired: 1, Max: 4}},
			LineSelections: 500,
		})
	}
	return samples
}

// FiveMinutesOfChainSamples is a sample of the chain every 5 s of a
// five-minute run: line-service and feed-simulator with the memory and the
// goroutines given, a line of 500 selections, a catalog synced a moment ago,
// a Redis of 4 MiB and the site with its memory flat. The Go processes hold
// a reserve of their runtimes that stands, 1.5 to 3 MiB.
func FiveMinutesOfChainSamples(lineRSSMiB, feedRSSMiB func(time.Duration) float64) []measure.ChainSample {
	samples := make([]measure.ChainSample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, measure.ChainSample{
			At: at,
			Line: measure.LineScraped{
				RSSBytes: lineRSSMiB(at) * measure.MiB, RuntimeReserveBytes: 2 * measure.MiB, Goroutines: 40,
				Selections: 500, ConsumerLag: 2,
			},
			CatalogAge:           time.Second,
			Feed:                 measure.FeedScraped{RSSBytes: feedRSSMiB(at) * measure.MiB, RuntimeReserveBytes: 1.5 * measure.MiB, Goroutines: 20},
			RedisUsedMemoryBytes: 4 * measure.MiB,
			BFF:                  &measure.BFFScraped{RSSBytes: 30 * measure.MiB, RuntimeReserveBytes: 3 * measure.MiB, Goroutines: 25, RedisInUse: 2, RedisMax: 8},
			Realtime: &measure.RealtimeScraped{
				RSSBytes: 25 * measure.MiB, RuntimeReserveBytes: 2.5 * measure.MiB, Goroutines: 230, Connections: 101, LineSelections: 500,
			},
			Settlement: &measure.SettlementScraped{
				RSSBytes: 30 * measure.MiB, RuntimeReserveBytes: 2 * measure.MiB, Goroutines: 150, OutboxAge: 0.2, PoolAcquired: 3, PoolMax: 10,
				ConsumerLag: map[string]float64{measure.SettlementResultsGroup: 1, measure.SettlementBetsGroup: 4},
				DeadLetters: map[string]float64{},
			},
			Site: &measure.SiteScraped{
				RSSBytes: 120 * measure.MiB, FootprintBytes: 110 * measure.MiB,
				HeapUsedBytes: 30 * measure.MiB, HeapAfterMajorGCBytes: 16 * measure.MiB,
				HeapTotalBytes: 48 * measure.MiB, HeapPhysicalBytes: 46 * measure.MiB,
				HeapSpaceBytes: map[string]float64{measure.NewSpace: 16 * measure.MiB, "old_space": 28 * measure.MiB},
				ExternalBytes:  8 * measure.MiB, ArrayBuffersBytes: 2 * measure.MiB, MallocedBytes: 1 * measure.MiB,
				CatalogAgeSeconds: 0.5, ProxyMemoryBytes: 12 * measure.MiB,
			},
		})
	}
	return samples
}

// FiveMinutesOfPgBouncerSamples is a sample every 5 s of a five-minute run
// of the service's and the load's pools. The service had a client
// waiting for half a millisecond once, the load three clients for 12.25 ms.
// The totals of SHOW STATS count from before the run: the service ran 12
// transactions between two samples and its clients waited 0.72 ms in the
// run, the load 150 and 45 ms.
func FiveMinutesOfPgBouncerSamples() []measure.PgBouncerSample {
	service := measure.PoolKey{Database: "wallet", User: "wallet"}
	load := measure.PoolKey{Database: "wallet_load", User: "wallet"}
	samples := make([]measure.PgBouncerSample, 0, 61)
	for k, at := 0, time.Duration(0); at <= 5*time.Minute; k, at = k+1, at+5*time.Second {
		s := measure.PgBouncerSample{At: at, Pools: []measure.PoolWait{
			{PoolKey: service, Waited: 2 * time.Millisecond, Transactions: 100 + 12*int64(k)},
			{PoolKey: load, Waited: 10 * time.Millisecond, Transactions: 400 + 150*int64(k)},
		}}
		switch at {
		case time.Minute:
			s.Pools[0].Waiting, s.Pools[0].MaxWait = 1, 500*time.Microsecond
		case 2 * time.Minute:
			s.Pools[1].Waiting, s.Pools[1].MaxWait = 3, 12250*time.Microsecond
		}
		// Waits between two samples show in the totals only.
		if at >= time.Minute {
			s.Pools[0].Waited += 720 * time.Microsecond
		}
		if at >= 2*time.Minute {
			s.Pools[1].Waited += 45 * time.Millisecond
		}
		samples = append(samples, s)
	}
	return samples
}
