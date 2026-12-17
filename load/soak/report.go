package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// report is the evidence of one run: what was asked, what was measured and
// how it was judged. It is written as JSON for programs and as Markdown for
// people.
type report struct {
	Profile   string    `json:"profile"`
	StartedAt time.Time `json:"started_at"`
	Duration  duration  `json:"duration"`
	// Rate is the target rate, in requests per second.
	Rate int `json:"rate"`
	// BetRate is the target rate of the bets, in PlaceBet calls per second;
	// zero when the run places none.
	BetRate int `json:"bet_rate"`
	// FeedRate is the target rate of the feed, in updates of odds per
	// second; zero when the run has no feed.
	FeedRate int  `json:"feed_rate"`
	Host     host `json:"host"`
	Passed   bool `json:"passed"`
	// Failures are the reasons the run failed other than a budget: the
	// service crashed, a sample got no answer, the load did not end, an
	// answer of the scenario never came.
	Failures []string `json:"failures"`
	// Notes tell what a profile does not judge, for information: the
	// probes of realtime-service in a run of the end-to-end tests.
	Notes  []string `json:"notes,omitempty"`
	Checks []check  `json:"checks"`
	// Outcome is nil when the load did not run to its end.
	Outcome *outcome `json:"outcome"`
	Samples []sample `json:"samples"`
	// ChainSamples are the samples of line-service, of feed-simulator and of
	// the Redis of the stand; none when the run has no feed.
	ChainSamples []chainSample `json:"chain_samples,omitempty"`
	// PgBouncerSamples are the samples of the pools of PgBouncer; none when
	// the run does not judge the waits there.
	PgBouncerSamples []pgbouncerSample `json:"pgbouncer_samples,omitempty"`
}

// host is the machine of the run: latency budgets held on one machine say
// little about another. Runners of CI differ by their processor, and their
// latencies by some three times.
type host struct {
	OS       string `json:"os"`
	Arch     string `json:"arch"`
	CPUs     int    `json:"cpus"`
	CPUModel string `json:"cpu_model"`
}

func thisHost() host {
	return host{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), CPUModel: cpuModel()}
}

// cpuModel names the processor: the model name of /proc/cpuinfo on Linux,
// machdep.cpu.brand_string on macOS, "unknown" where neither is read.
func cpuModel() string {
	switch runtime.GOOS {
	case "linux":
		if data, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			return modelName(string(data))
		}
	case "darwin":
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil && strings.TrimSpace(string(out)) != "" {
			return strings.TrimSpace(string(out))
		}
	}
	return "unknown"
}

// modelName takes the first "model name" out of /proc/cpuinfo.
func modelName(cpuinfo string) string {
	for _, line := range strings.Split(cpuinfo, "\n") {
		if key, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(key) == "model name" {
			return strings.TrimSpace(value)
		}
	}
	return "unknown"
}

func (s sample) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		AtSeconds            float64            `json:"at_seconds"`
		RSSMiB               float64            `json:"rss_mib"`
		FootprintMiB         float64            `json:"footprint_mib,omitempty"`
		HeapInuseMiB         float64            `json:"heap_inuse_mib"`
		Goroutines           float64            `json:"goroutines"`
		InvariantViolations  float64            `json:"ledger_invariant_violations"`
		ReconcileAgeSeconds  float64            `json:"reconcile_age_seconds"`
		Pools                map[string]poolUse `json:"pools"`
		WatchdogStalls       float64            `json:"watchdog_stalls"`
		OutboxPending        float64            `json:"outbox_pending_rows"`
		OutboxAgeSeconds     float64            `json:"outbox_oldest_age_seconds"`
		ConsumerLag          float64            `json:"consumer_lag"`
		SettlementLag        float64            `json:"settlement_consumer_lag"`
		ProjectionLagSeconds float64            `json:"projection_lag_seconds"`
		LineSelections       float64            `json:"line_selections"`
	}{
		AtSeconds:            rounded(s.At.Seconds()),
		RSSMiB:               rounded(s.RSSBytes / bytesInMiB),
		FootprintMiB:         rounded(s.FootprintBytes / bytesInMiB),
		HeapInuseMiB:         rounded(s.HeapInuseBytes / bytesInMiB),
		Goroutines:           s.Goroutines,
		InvariantViolations:  s.Violations,
		ReconcileAgeSeconds:  rounded(s.ReconcileAge.Seconds()),
		Pools:                s.Pools,
		WatchdogStalls:       s.WatchdogStalls,
		OutboxPending:        s.OutboxPending,
		OutboxAgeSeconds:     rounded(s.OutboxAge.Seconds()),
		ConsumerLag:          s.ConsumerLag,
		SettlementLag:        s.SettlementLag,
		ProjectionLagSeconds: rounded(s.ProjectionLag.Seconds()),
		LineSelections:       s.LineSelections,
	})
}

func (s chainSample) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		AtSeconds float64 `json:"at_seconds"`
		// line-service.
		LineRSSMiB         float64 `json:"line_rss_mib"`
		LineFootprintMiB   float64 `json:"line_footprint_mib,omitempty"`
		LineHeapInuseMiB   float64 `json:"line_heap_inuse_mib"`
		LineGoroutines     float64 `json:"line_goroutines"`
		LineSelections     float64 `json:"line_selections"`
		LineWatchdogStalls float64 `json:"line_watchdog_stalls"`
		LineConsumerLag    float64 `json:"line_consumer_lag"`
		CatalogAgeSeconds  float64 `json:"catalog_age_seconds"`
		// feed-simulator.
		FeedRSSMiB         float64 `json:"feed_rss_mib"`
		FeedFootprintMiB   float64 `json:"feed_footprint_mib,omitempty"`
		FeedHeapInuseMiB   float64 `json:"feed_heap_inuse_mib"`
		FeedGoroutines     float64 `json:"feed_goroutines"`
		FeedWatchdogStalls float64 `json:"feed_watchdog_stalls"`
		// The shared Redis of the stand.
		RedisUsedMemoryMiB float64 `json:"redis_used_memory_mib"`
		// BFF, once it runs.
		BFFFootprintMiB *float64 `json:"bff_footprint_mib,omitempty"`
		BFFHeapInuseMiB *float64 `json:"bff_heap_inuse_mib,omitempty"`
		BFFRSSMiB       *float64 `json:"bff_rss_mib,omitempty"`
		BFFGoroutines   *float64 `json:"bff_goroutines,omitempty"`
		// BFFRequestsInFlight are the requests BFF was serving at the sample,
		// which the slope of its goroutines leaves out.
		BFFRequestsInFlight *float64 `json:"bff_requests_in_flight,omitempty"`
		BFFWatchdogStalls   *float64 `json:"bff_watchdog_stalls,omitempty"`
		BFFRedisInUse       *float64 `json:"bff_redis_in_use,omitempty"`
		// The requests the limit let through uncounted, since BFF started.
		BFFRateLimitFailures *float64 `json:"bff_rate_limit_failures,omitempty"`
		BFFRedisPoolTimeouts *float64 `json:"bff_redis_pool_timeouts,omitempty"`
		// The time requests waited for a Redis connection, since BFF started.
		BFFRedisPoolWaitSeconds *float64 `json:"bff_redis_pool_wait_seconds,omitempty"`
		// realtime-service, once it runs.
		RealtimeFootprintMiB    *float64 `json:"realtime_footprint_mib,omitempty"`
		RealtimeHeapInuseMiB    *float64 `json:"realtime_heap_inuse_mib,omitempty"`
		RealtimeRSSMiB          *float64 `json:"realtime_rss_mib,omitempty"`
		RealtimeGoroutines      *float64 `json:"realtime_goroutines,omitempty"`
		RealtimeConnections     *float64 `json:"realtime_connections,omitempty"`
		RealtimeLineSelections  *float64 `json:"realtime_line_selections,omitempty"`
		RealtimeProjectionLag   *float64 `json:"realtime_projection_lag_seconds,omitempty"`
		RealtimeMessagesSkipped *float64 `json:"realtime_messages_skipped,omitempty"`
		RealtimeWatchdogStalls  *float64 `json:"realtime_watchdog_stalls,omitempty"`
		// settlement-service, once it runs.
		SettlementFootprintMiB   *float64           `json:"settlement_footprint_mib,omitempty"`
		SettlementHeapInuseMiB   *float64           `json:"settlement_heap_inuse_mib,omitempty"`
		SettlementRSSMiB         *float64           `json:"settlement_rss_mib,omitempty"`
		SettlementGoroutines     *float64           `json:"settlement_goroutines,omitempty"`
		SettlementOutboxAge      *float64           `json:"settlement_outbox_oldest_age_seconds,omitempty"`
		SettlementPoolInUse      *float64           `json:"settlement_pool_in_use,omitempty"`
		SettlementWatchdogStalls *float64           `json:"settlement_watchdog_stalls,omitempty"`
		SettlementConsumerLag    map[string]float64 `json:"settlement_consumer_lag,omitempty"`
		// player-service, once it runs.
		PlayerRSSMiB          *float64 `json:"player_rss_mib,omitempty"`
		PlayerFootprintMiB    *float64 `json:"player_footprint_mib,omitempty"`
		PlayerHeapInuseMiB    *float64 `json:"player_heap_inuse_mib,omitempty"`
		PlayerHeapAllocMiB    *float64 `json:"player_heap_alloc_mib,omitempty"`
		PlayerGoroutines      *float64 `json:"player_goroutines,omitempty"`
		PlayerOutboxAge       *float64 `json:"player_outbox_oldest_age_seconds,omitempty"`
		PlayerPoolInUse       *float64 `json:"player_pool_in_use,omitempty"`
		PlayerPoolWaitSeconds *float64 `json:"player_pool_acquire_wait_seconds,omitempty"`
		PlayerWatchdogStalls  *float64 `json:"player_watchdog_stalls,omitempty"`
		// The site and web-proxy, once the site runs.
		Site *siteScraped `json:"site,omitempty"`
		// The container of Keycloak, once it is read.
		Keycloak *keycloakReading `json:"keycloak,omitempty"`
	}{
		Site:                     s.Site,
		Keycloak:                 s.Keycloak,
		AtSeconds:                rounded(s.At.Seconds()),
		LineRSSMiB:               rounded(s.Line.RSSBytes / bytesInMiB),
		LineFootprintMiB:         rounded(s.Line.FootprintBytes / bytesInMiB),
		LineHeapInuseMiB:         rounded(s.Line.HeapInuseBytes / bytesInMiB),
		LineGoroutines:           s.Line.Goroutines,
		LineSelections:           s.Line.Selections,
		LineWatchdogStalls:       s.Line.WatchdogStalls,
		LineConsumerLag:          s.Line.ConsumerLag,
		CatalogAgeSeconds:        rounded(s.CatalogAge.Seconds()),
		FeedRSSMiB:               rounded(s.Feed.RSSBytes / bytesInMiB),
		FeedFootprintMiB:         rounded(s.Feed.FootprintBytes / bytesInMiB),
		FeedHeapInuseMiB:         rounded(s.Feed.HeapInuseBytes / bytesInMiB),
		FeedGoroutines:           s.Feed.Goroutines,
		FeedWatchdogStalls:       s.Feed.WatchdogStalls,
		RedisUsedMemoryMiB:       rounded(s.RedisUsedMemoryBytes / bytesInMiB),
		BFFRSSMiB:                bffValue(s.BFF, func(b bffScraped) float64 { return rounded(b.RSSBytes / bytesInMiB) }),
		BFFFootprintMiB:          measured(bffValue(s.BFF, func(b bffScraped) float64 { return rounded(b.FootprintBytes / bytesInMiB) })),
		BFFHeapInuseMiB:          bffValue(s.BFF, func(b bffScraped) float64 { return rounded(b.HeapInuseBytes / bytesInMiB) }),
		BFFGoroutines:            bffValue(s.BFF, func(b bffScraped) float64 { return b.Goroutines }),
		BFFRequestsInFlight:      bffValue(s.BFF, func(b bffScraped) float64 { return b.RequestsInFlight }),
		BFFWatchdogStalls:        bffValue(s.BFF, func(b bffScraped) float64 { return b.WatchdogStalls }),
		BFFRedisInUse:            bffValue(s.BFF, func(b bffScraped) float64 { return b.RedisInUse }),
		BFFRateLimitFailures:     bffValue(s.BFF, func(b bffScraped) float64 { return b.RateLimitFailures }),
		BFFRedisPoolTimeouts:     bffValue(s.BFF, func(b bffScraped) float64 { return b.PoolTimeouts }),
		BFFRedisPoolWaitSeconds:  bffValue(s.BFF, func(b bffScraped) float64 { return rounded(b.RedisWaitSeconds) }),
		RealtimeRSSMiB:           realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return rounded(r.RSSBytes / bytesInMiB) }),
		RealtimeFootprintMiB:     measured(realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return rounded(r.FootprintBytes / bytesInMiB) })),
		RealtimeHeapInuseMiB:     realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return rounded(r.HeapInuseBytes / bytesInMiB) }),
		RealtimeGoroutines:       realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return r.Goroutines }),
		RealtimeConnections:      realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return r.Connections }),
		RealtimeLineSelections:   realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return r.LineSelections }),
		RealtimeProjectionLag:    realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return rounded(r.ProjectionLag) }),
		RealtimeMessagesSkipped:  realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return r.Skipped }),
		RealtimeWatchdogStalls:   realtimeValue(s.Realtime, func(r realtimeScraped) float64 { return r.WatchdogStalls }),
		SettlementRSSMiB:         settlementValue(s.Settlement, func(st settlementScraped) float64 { return rounded(st.RSSBytes / bytesInMiB) }),
		SettlementFootprintMiB:   measured(settlementValue(s.Settlement, func(st settlementScraped) float64 { return rounded(st.FootprintBytes / bytesInMiB) })),
		SettlementHeapInuseMiB:   settlementValue(s.Settlement, func(st settlementScraped) float64 { return rounded(st.HeapInuseBytes / bytesInMiB) }),
		SettlementGoroutines:     settlementValue(s.Settlement, func(st settlementScraped) float64 { return st.Goroutines }),
		SettlementOutboxAge:      settlementValue(s.Settlement, func(st settlementScraped) float64 { return rounded(st.OutboxAge) }),
		SettlementPoolInUse:      settlementValue(s.Settlement, func(st settlementScraped) float64 { return st.PoolAcquired }),
		SettlementWatchdogStalls: settlementValue(s.Settlement, func(st settlementScraped) float64 { return st.WatchdogStalls }),
		SettlementConsumerLag:    settlementLags(s.Settlement),
		PlayerRSSMiB:             playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.RSSBytes / bytesInMiB) }),
		PlayerFootprintMiB:       measured(playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.FootprintBytes / bytesInMiB) })),
		PlayerHeapInuseMiB:       playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.HeapInuseBytes / bytesInMiB) }),
		PlayerHeapAllocMiB:       playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.HeapAllocBytes / bytesInMiB) }),
		PlayerGoroutines:         playerValue(s.Player, func(p playerScraped) float64 { return p.Goroutines }),
		PlayerOutboxAge:          playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.OutboxAge) }),
		PlayerPoolInUse:          playerValue(s.Player, func(p playerScraped) float64 { return p.PoolAcquired }),
		PlayerPoolWaitSeconds:    playerValue(s.Player, func(p playerScraped) float64 { return rounded(p.PoolWaitSeconds) }),
		PlayerWatchdogStalls:     playerValue(s.Player, func(p playerScraped) float64 { return p.WatchdogStalls }),
	})
}

// playerValue is a value of a sample of player-service, nil when it did not
// run.
func playerValue(p *playerScraped, value func(playerScraped) float64) *float64 {
	if p == nil {
		return nil
	}
	v := value(*p)
	return &v
}

// settlementValue is a value of a sample of settlement-service, nil when it
// did not run.
func settlementValue(st *settlementScraped, value func(settlementScraped) float64) *float64 {
	if st == nil {
		return nil
	}
	v := value(*st)
	return &v
}

func settlementLags(st *settlementScraped) map[string]float64 {
	if st == nil {
		return nil
	}
	return st.ConsumerLag
}

// realtimeValue is a value of a sample of realtime-service, nil when it did
// not run.
func realtimeValue(r *realtimeScraped, value func(realtimeScraped) float64) *float64 {
	if r == nil {
		return nil
	}
	v := value(*r)
	return &v
}

// bffValue is a value of a sample of BFF, nil when BFF did not run.
func bffValue(b *bffScraped, value func(bffScraped) float64) *float64 {
	if b == nil {
		return nil
	}
	v := value(*b)
	return &v
}

func (s pgbouncerSample) MarshalJSON() ([]byte, error) {
	type pool struct {
		poolKey
		Waiting       int64   `json:"cl_waiting"`
		MaxWaitMillis float64 `json:"maxwait_ms"`
		// The totals of the alias since PgBouncer started.
		WaitedMillis float64 `json:"total_wait_ms"`
		Transactions int64   `json:"total_xact_count"`
	}
	pools := make([]pool, len(s.Pools))
	for i, p := range s.Pools {
		pools[i] = pool{
			poolKey: p.poolKey, Waiting: p.Waiting,
			MaxWaitMillis: rounded(float64(p.MaxWait) / float64(time.Millisecond)),
			WaitedMillis:  rounded(float64(p.Waited) / float64(time.Millisecond)),
			Transactions:  p.Transactions,
		}
	}
	return json.Marshal(struct {
		AtSeconds float64 `json:"at_seconds"`
		Pools     []pool  `json:"pools"`
	}{AtSeconds: rounded(s.At.Seconds()), Pools: pools})
}

// write saves the report as base.json and base.md.
func (r report) write(base string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the report: %w", err)
	}
	if err := os.WriteFile(base+".json", append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	if err := os.WriteFile(base+".md", []byte(r.markdown()), 0o644); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	return nil
}

// chain is what the chain of the feed measured, nil when the run had none or
// there was nothing to measure.
func (r report) chain() *chainOutcome {
	if r.Outcome == nil {
		return nil
	}
	return r.Outcome.Chain
}

func (r report) verdict() string {
	if r.Passed {
		return "PASS"
	}
	return "FAIL"
}

func (r report) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Load report: %s, %s\n\n", r.Profile, r.verdict())
	fmt.Fprintf(&b, "- Started: %s\n", r.StartedAt.Format(time.RFC3339))
	// With bets every request goes through BFF.
	if r.BetRate > 0 {
		fmt.Fprintf(&b, "- Load: GET /catalog/events of BFF at %d requests/s for %s\n", r.Rate, time.Duration(r.Duration))
		fmt.Fprintf(&b, "- Bets: %d POST /bets/s through BFF against the line of line-service, %d players of Keycloak in %s, registered in player-service through BFF\n",
			r.BetRate, playerCount, strings.Join(scenarioCurrencies, ", "))
	} else {
		fmt.Fprintf(&b, "- Load: GET /healthz at %d requests/s for %s\n", r.Rate, time.Duration(r.Duration))
	}
	if chain := r.chain(); chain != nil {
		fmt.Fprintf(&b, "- Chain: feed-simulator at %d updates of odds/s with the seed %d, line-service, wallet-service\n", r.FeedRate, chain.Seed)
	}
	if r.Outcome != nil && r.Outcome.Realtime != nil {
		fmt.Fprintf(&b, "- Realtime: realtime-service with a WebSocket for each of the %d players, and its probes\n", playerCount)
	}
	if r.Outcome != nil && r.Outcome.Settlement != nil {
		b.WriteString("- Settlement: settlement-service settles the bets by the results of the feed; some results are corrected, some bets voided\n")
	}
	fmt.Fprintf(&b, "- Host: %s/%s, %d CPUs, %s\n", r.Host.OS, r.Host.Arch, r.Host.CPUs, r.Host.CPUModel)

	if len(r.Failures) > 0 {
		b.WriteString("\n## Failures\n\n")
		for _, failure := range r.Failures {
			fmt.Fprintf(&b, "- %s\n", failure)
		}
	}
	if len(r.Notes) > 0 {
		b.WriteString("\n## Notes, not judged\n\n")
		for _, note := range r.Notes {
			fmt.Fprintf(&b, "- %s\n", note)
		}
	}

	if o := r.Outcome; o != nil {
		b.WriteString("\n## Measured\n\n")
		b.WriteString("| What | Value |\n| --- | --- |\n")
		fmt.Fprintf(&b, "| Requests | %d, %s per second, %s%% of the target rate |\n",
			o.Requests, number(o.RatePerSecond), number(o.RateShare*100))
		fmt.Fprintf(&b, "| Errors | %d |\n", o.Errors)
		fmt.Fprintf(&b, "| Hangs, no reply within %s | %d |\n", hangAfter, o.Hangs)
		fmt.Fprintf(&b, "| Requests k6 could not start | %d |\n", o.Dropped)
		fmt.Fprintf(&b, "| Latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
			number(o.LatencyMs.P50), number(o.LatencyMs.P95), number(o.LatencyMs.P99), number(o.LatencyMs.Worst))
		memoryRows(&b, "wallet-service", "Heap in use of wallet-service", o.memoryOutcome)
		fmt.Fprintf(&b, "| Goroutines of wallet-service | slope %s per minute, peak %s |\n",
			number(o.GoroutinesSlopePerMin), number(o.GoroutinesPeak))
		fmt.Fprintf(&b, "| Ledger invariant violations, highest in a sample | %s |\n", number(o.InvariantViolations))
		fmt.Fprintf(&b, "| Age of the last successful ledger check, oldest in a sample | %s s |\n", number(o.ReconcileAgeWorstS))
		for _, name := range slices.Sorted(maps.Keys(o.PoolInUsePeakShare)) {
			owner := "wallet-service"
			switch name {
			case bffRedisPool:
				owner = "BFF"
			case settlementPool:
				owner = "itself"
			}
			judged := ""
			if slices.Contains(poolsJudgedByWait, name) {
				judged = ", no budget"
			}
			fmt.Fprintf(&b, "| Pool %s of %s in use, highest in a sample%s | %s%% |\n", name, owner, judged, number(o.PoolInUsePeakShare[name]*100))
		}
		for _, name := range slices.Sorted(maps.Keys(o.PoolAcquireWaitS)) {
			fmt.Fprintf(&b, "| Pool %s of wallet-service, acquires that waited for a connection over the run, time waited | %s, %s s |\n",
				name, number(o.PoolAcquireWaits[name]), number(o.PoolAcquireWaitS[name]))
		}
		fmt.Fprintf(&b, "| Watchdog stalls of wallet-service | %s |\n", number(o.ServiceWatchdogStalls))
		fmt.Fprintf(&b, "| Oldest event waiting in the outbox, worst sample | %s s |\n", number(o.OutboxAgeWorstS))
		fmt.Fprintf(&b, "| Events waiting in the outbox, highest in a sample | %s |\n", number(o.OutboxPendingPeak))
		fmt.Fprintf(&b, "| Lag of the consumer of player.events, highest in a sample | %s |\n", number(o.ConsumerLagWorst))
		fmt.Fprintf(&b, "| Lag of the copy of the line, highest in a sample | %s s |\n", number(o.ProjectionLagWorstS))
		fmt.Fprintf(&b, "| Selections of the copy of the line of wallet-service, highest in a sample | %s |\n", number(o.LineSelectionsPeak))
		b.WriteString("\nA slope is the median of the slopes between all pairs of samples (Theil-Sen)\n")
		b.WriteString("over the last two thirds of the run; a peak is taken over the whole run.\n")

		if bets := o.Bets; bets != nil {
			b.WriteString("\n## Bets\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Bets | %d, %s per second, %s%% of the target rate |\n",
				bets.Bets, number(bets.RatePerSecond), number(bets.RateShare*100))
			for _, answer := range slices.Sorted(maps.Keys(bets.Answers)) {
				fmt.Fprintf(&b, "| Answered %s | %d |\n", answer, bets.Answers[answer])
			}
			fmt.Fprintf(&b, "| Bets with refuse_higher_odds answered ODDS_CHANGED | %d |\n", bets.RefusedHigher)
			fmt.Fprintf(&b, "| Keys sent again | %d |\n", bets.Repeats)
			fmt.Fprintf(&b, "| Calls answered ABORTED while another call of their key ran | %d |\n", bets.Aborted)
			fmt.Fprintf(&b, "| Bets the harness could not start | %d |\n", bets.Dropped)
			fmt.Fprintf(&b, "| Reads, deposits | %d, %d |\n", bets.Reads, bets.Deposits)
			fmt.Fprintf(&b, "| Limits the players set through BFF | %d |\n", bets.PlayerStates)
			fmt.Fprintf(&b, "| Errors | %d |\n", bets.Errors)
			if bets.FirstError != "" {
				fmt.Fprintf(&b, "| First error | %s |\n", bets.FirstError)
			}
			fmt.Fprintf(&b, "| Idempotency violations | %d |\n", bets.IdempotencyViolations)
			if bets.FirstViolation != "" {
				fmt.Fprintf(&b, "| First violation | %s |\n", bets.FirstViolation)
			}
			fmt.Fprintf(&b, "| PlaceBet latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(bets.LatencyMs.P50), number(bets.LatencyMs.P95), number(bets.LatencyMs.P99), number(bets.LatencyMs.Worst))
			fmt.Fprintf(&b, "| Events lost, %s after the load | %d |\n", eventsDrain, bets.EventsLost)
			fmt.Fprintf(&b, "| Duplicate effects | %d |\n", bets.EventsDuplicateEffects)
			if bets.FirstEventProblem != "" {
				fmt.Fprintf(&b, "| First problem of the events | %s |\n", bets.FirstEventProblem)
			}
			fmt.Fprintf(&b, "| BetAccepted latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(bets.EventLatencyMs.P50), number(bets.EventLatencyMs.P95), number(bets.EventLatencyMs.P99), number(bets.EventLatencyMs.Worst))
			b.WriteString("\nA bet is a PlaceBet with a new key; a refusal by a rule is an answer, not an\n")
			b.WriteString("error. Some keys are sent again, after the answer or at the same time, and\n")
			b.WriteString("must get the same answer, or ABORTED while the first request runs. The latency\n")
			b.WriteString("of an event runs from the answer to PlaceBet to the moment the harness reads\n")
			b.WriteString("BetAccepted from bet.events. At the end the harness reads the bets of the run\n")
			b.WriteString("from the database: one row, one hold and one key for every accepted bet,\n")
			b.WriteString("and no other. LINE_STALE is not expected: a stand that works never falls\n")
			b.WriteString("five seconds behind its line. The brand of the run has settings, which its\n")
			b.WriteString("admin writes through PUT /admin/brand at the start: every bet and deposit\n")
			b.WriteString("reads the currency of the brand, with two decimals and stakes of 1 to 1000.\n")
			b.WriteString("A tenth of the bets refuse higher odds, half of them asking for odds a step\n")
			b.WriteString("below the line, which must be answered ODDS_CHANGED.\n")
		}

		if site := o.Site; site != nil {
			b.WriteString("\n## The site and web-proxy\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			if site.Pages > 0 {
				fmt.Fprintf(&b, "| Pages asked through web-proxy, both brands | %s |\n", number(site.Pages))
				fmt.Fprintf(&b, "| Time to the first byte p50 / p95 / p99 / worst | %s / %s / %s / %s ms |\n",
					number(site.TTFBMs.P50), number(site.TTFBMs.P95), number(site.TTFBMs.P99), number(site.TTFBMs.Worst))
				fmt.Fprintf(&b, "| Pages answered 5xx | %s%% |\n", number(site.ServerErrorShare*100))
			}
			memoryRows(&b, "the site", "Live heap of the site, after a major GC", site.memoryOutcome)
			fmt.Fprintf(&b, "| Heap of V8 in use at the samples, a sawtooth of its young generation, no budget | slope %s MiB/min, peak %s MiB |\n", number(site.HeapUsedSlopeMiBPerMin), number(site.HeapUsedPeakMiB))
			fmt.Fprintf(&b, "| Readings of the live heap in the last two thirds, one a major GC at most | %d |\n", site.LiveHeapReadings)
			fmt.Fprintf(&b, "| Delay of the event loop over the run, p99 / worst, each at most | %s / %s ms |\n", number(site.LoopDelayP99Ms), number(site.LoopDelayWorstMs))
			fmt.Fprintf(&b, "| Memory outside the heap of V8: external, malloc of V8 | slope %s and %s MiB/min, peak %s and %s MiB |\n",
				number(site.ExternalSlopeMiBPerMin), number(site.MallocedSlopeMiBPerMin), number(site.ExternalPeakMiB), number(site.MallocedPeakMiB))
			fmt.Fprintf(&b, "| Watchdog stalls | %s |\n", number(site.WatchdogStalls))
			fmt.Fprintf(&b, "| Age of the catalog of the site, worst | %s s |\n", number(site.CatalogAgeWorstS))
			fmt.Fprintf(&b, "| Memory of web-proxy | slope %s MiB/min, peak %s MiB |\n", number(site.ProxyMemorySlopeMiBPerMin), number(site.ProxyMemoryPeakMiB))
			b.WriteString("\nThe live heap of the site is the heap of V8 in use right after its last major\n")
			b.WriteString("GC, which its budget judges; its limit is --max-old-space-size 256 MiB.\n")
		}

		if bff := o.BFF; bff != nil {
			b.WriteString("\n## BFF\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			if bets := o.Bets; bets != nil {
				fmt.Fprintf(&b, "| Answered 401, 403, and 429 to the noisy player | %d, %d, %d |\n", bets.Unauthorized, bets.Forbidden, bets.RateLimited)
				fmt.Fprintf(&b, "| 429 to anyone else | %d |\n", bets.RateLimitedUnexpected)
			}
			memoryRows(&b, "BFF", "Heap in use of BFF", bff.memoryOutcome)
			fmt.Fprintf(&b, "| Goroutines slope / peak | %s per min / %s |\n", number(bff.GoroutinesSlopePerMin), number(bff.GoroutinesPeak))
			minima := make([]string, 0, len(bff.GoroutineMinima))
			for _, minimum := range bff.GoroutineMinima {
				minima = append(minima, number(minimum))
			}
			fmt.Fprintf(&b, "| Goroutines less the requests in flight, minimum of every 30 s of the last two thirds | %s |\n", strings.Join(minima, ", "))
			fmt.Fprintf(&b, "| Watchdog stalls | %s |\n", number(bff.WatchdogStalls))
			fmt.Fprintf(&b, "| Requests that waited for a Redis pool turn over the run, time waited | %s, %s s |\n",
				number(bff.RedisPoolWaits), number(bff.RedisPoolWaitS))
			fmt.Fprintf(&b, "| Requests let through uncounted: Redis did not answer, no connection in time | %s, %s |\n",
				number(bff.RateLimitFailures), number(bff.RedisPoolTimeouts))
			b.WriteString("\nEvery request of the bets goes through BFF with the token of a player of the\n")
			b.WriteString("run, and k6 asks BFF for the catalog. Once a second a request without a token\n")
			b.WriteString("must get 401, and two of the support user to routes of players, the balance and\n")
			b.WriteString("the profile, 403; every few\n")
			b.WriteString("seconds the noisy player sends more than its limit of a second, four at a time, and must\n")
			b.WriteString("get 429 for some of it. A 429 to anyone else counts against its budget.\n")
		}

		if r := o.Realtime; r != nil {
			b.WriteString("\n## Realtime\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			memoryRows(&b, "realtime-service", "Heap in use of realtime-service", r.memoryOutcome)
			fmt.Fprintf(&b, "| Goroutines slope / peak | %s per min / %s |\n", number(r.GoroutinesSlopePerMin), number(r.GoroutinesPeak))
			fmt.Fprintf(&b, "| Goroutines before the clients, once they had gone, excess | %s, %s, %s |\n",
				number(r.GoroutinesBaseline), number(r.GoroutinesEnd), number(r.GoroutinesEndExcess))
			fmt.Fprintf(&b, "| Connections, highest in a sample and once the clients had gone | %s, %s |\n", number(r.ConnectionsPeak), number(r.ConnectionsEnd))
			fmt.Fprintf(&b, "| Selections the deltas carried, and those of no state the harness read | %d, %d |\n", r.Deltas, r.DeltasUnmatched)
			fmt.Fprintf(&b, "| Delta latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(r.DeltaLatencyMs.P50), number(r.DeltaLatencyMs.P95), number(r.DeltaLatencyMs.P99), number(r.DeltaLatencyMs.Worst))
			fmt.Fprintf(&b, "| Events of accepted bets: came, expected, missed, excused | %d, %d, %d, %d |\n",
				r.BetEvents, r.EventsExpected, r.EventsMissed, r.EventsExcused)
			fmt.Fprintf(&b, "| Event latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(r.EventLatencyMs.P50), number(r.EventLatencyMs.P95), number(r.EventLatencyMs.P99), number(r.EventLatencyMs.Worst))
			fmt.Fprintf(&b, "| Seq and protocol violations | %d |\n", r.SeqViolations)
			if r.FirstSeqViolation != "" {
				fmt.Fprintf(&b, "| First violation | %s |\n", r.FirstSeqViolation)
			}
			fmt.Fprintf(&b, "| Unexpected closes | %d |\n", r.UnexpectedCloses)
			if r.FirstUnexpectedClose != "" {
				fmt.Fprintf(&b, "| First unexpected close | %s |\n", r.FirstUnexpectedClose)
			}
			fmt.Fprintf(&b, "| Personal events the guests got | %d |\n", r.GuestPersonalEvents)
			fmt.Fprintf(&b, "| Probes closed: slow client 1013, unknown command 1008 | %d, %d |\n", r.SlowClientsClosed, r.UnknownCommandsClosed)
			fmt.Fprintf(&b, "| Messages of Kafka skipped | %s |\n", number(r.MessagesSkipped))
			fmt.Fprintf(&b, "| Lag of the copy of the line, highest in a sample | %s s |\n", number(r.ProjectionLagWorstS))
			fmt.Fprintf(&b, "| Watchdog stalls | %s |\n", number(r.WatchdogStalls))
			fmt.Fprintf(&b, "| Stop with %d clients connected, SIGTERM to exit | %s s |\n", shutdownClients, number(r.ShutdownS))
			b.WriteString("\nEvery player of the run keeps a connection with a ticket of BFF: live, five\n")
			b.WriteString("events and five markets; it swaps a topic every 20 s and connects again every\n")
			b.WriteString("minute, closing the old connection once the new one is subscribed. A delta\n")
			b.WriteString("runs from the timestamp of its LineUpdated in line.odds to the client; an event\n")
			b.WriteString("of a bet from the answer to POST /bets to a connection of its player, which has\n")
			b.WriteString("to get it unless it had no connection then. A probe that stops reading must be\n")
			b.WriteString("closed with 1013, one that sends an unknown command with 1008. At the end the\n")
			b.WriteString("clients go, and the service must come back to no connection and to the\n")
			b.WriteString("goroutines it had before them; then twenty clients connect and the service is\n")
			b.WriteString("stopped under them, and each must get 1001.\n")
		}

		if st := o.Settlement; st != nil {
			b.WriteString("\n## Settlement\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Versions of results read from feed.results | %d, %d of them corrections |\n", st.Results, st.Corrections)
			fmt.Fprintf(&b, "| Bets settled by the latest version of their result | %d, %d of them settled again by a later version |\n", st.Settled, st.Resettled)
			fmt.Fprintf(&b, "| Bets voided before and after their settlement | %d, %d |\n", st.VoidedBefore, st.VoidedAfter)
			fmt.Fprintf(&b, "| Bets settled by hand before and after their result | %d, %d |\n", st.ManualBefore, st.ManualAfter)
			fmt.Fprintf(&b, "| Bets neither at their latest version nor voided at the end | %d |\n", st.UnsettledEnd)
			fmt.Fprintf(&b, "| Bets whose money or payout is not the target | %d |\n", st.MoneyMismatches)
			fmt.Fprintf(&b, "| Versions applied after a newer one | %d |\n", st.StaleApplied)
			if st.FirstProblem != "" {
				fmt.Fprintf(&b, "| First problem of the settlement | %s |\n", st.FirstProblem)
			}
			fmt.Fprintf(&b, "| Result to BetSettlementApplied p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(st.LatencyMs.P50), number(st.LatencyMs.P95), number(st.LatencyMs.P99), number(st.LatencyMs.Worst))
			memoryRows(&b, "settlement-service", "Heap in use of settlement-service", st.memoryOutcome)
			fmt.Fprintf(&b, "| Goroutines of settlement-service | slope %s per minute, peak %s |\n", number(st.GoroutinesSlopePerMin), number(st.GoroutinesPeak))
			fmt.Fprintf(&b, "| Oldest event waiting in its outbox, worst sample | %s s |\n", number(st.OutboxAgeWorstS))
			fmt.Fprintf(&b, "| Watchdog stalls of settlement-service | %s |\n", number(st.WatchdogStalls))
			for _, group := range slices.Sorted(maps.Keys(st.ConsumerLagWorst)) {
				fmt.Fprintf(&b, "| Lag of the group %s, highest in a sample | %s |\n", group, number(st.ConsumerLagWorst[group]))
			}
			b.WriteString("\nsettlement-service settles the bets of the run by the results of its feed,\n")
			b.WriteString("and a share of the results is corrected by a version 2, which settles their\n")
			b.WriteString("bets again. One bet in a hundred is voided by a member of staff through BFF\n")
			b.WriteString("as soon as it is accepted, and one more once its settlement is applied; two\n")
			b.WriteString("more are settled by hand the same way, whose later results are skipped. The\n")
			b.WriteString("latency runs from the timestamp of a version of a result in feed.results to\n")
			b.WriteString("that of the BetSettlementApplied of a bet by it. At the end, once the feed\n")
			b.WriteString("has stopped and the markets are closed, every bet of the run has 30 s to be\n")
			b.WriteString("settled by the latest version of its result or voided, and its money in the\n")
			b.WriteString("ledger, on the cash and the debt of its player, must be the target of that\n")
			b.WriteString("version: its payout, or its stake for a void; a bet settled by hand keeps the\n")
			b.WriteString("outcome of the hand and its payout.\n")
		}

		if pl := o.Player; pl != nil {
			b.WriteString("\n## Players\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Players registered, erased | %d, %d |\n", pl.Registered, pl.Erased)
			fmt.Fprintf(&b, "| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | %d, %d, %d, %d |\n",
				pl.SignUpRetries, pl.EraseRetries, pl.SigninRetries, pl.RefreshRetries)
			fmt.Fprintf(&b, "| k6 users' repeats after a 503: POST /signin, POST /token/refresh | %d, %d |\n", o.SigninRetries, o.RefreshRetries)
			fmt.Fprintf(&b, "| Limits set, of them changed; profiles read | %d, %d; %d |\n", pl.LimitsSet, pl.LimitChanges, pl.Reads)
			fmt.Fprintf(&b, "| /me latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(pl.LatencyMs.P50), number(pl.LatencyMs.P95), number(pl.LatencyMs.P99), number(pl.LatencyMs.Worst))
			fmt.Fprintf(&b, "| Sign-ins by an email through BFF; their latency p50 / p95 / p99 / worst, ms | %d; %s / %s / %s / %s |\n",
				pl.SignIns, number(pl.SigninLatencyMs.P50), number(pl.SigninLatencyMs.P95), number(pl.SigninLatencyMs.P99), number(pl.SigninLatencyMs.Worst))
			fmt.Fprintf(&b, "| Versions of the players caused, lost in player.events | %d, %d |\n", pl.EventsExpected, pl.EventsLost)
			fmt.Fprintf(&b, "| Players the projection of wallet-service holds otherwise | %d |\n", pl.ProjectionMismatches)
			if pl.FirstProblem != "" {
				fmt.Fprintf(&b, "| First problem of the players | %s |\n", pl.FirstProblem)
			}
			memoryRows(&b, "player-service", "Heap in use of player-service", pl.memoryOutcome)
			fmt.Fprintf(&b, "| Goroutines of player-service | slope %s per minute, peak %s |\n", number(pl.GoroutinesSlopePerMin), number(pl.GoroutinesPeak))
			fmt.Fprintf(&b, "| Oldest event waiting in its outbox, worst sample | %s s |\n", number(pl.OutboxAgeWorstS))
			fmt.Fprintf(&b, "| Pool %s in use, highest share; acquires waited in all | %s%%; %s s |\n", playerPool, number(pl.PoolPeakShare*100), number(pl.PoolAcquireWaitS))
			fmt.Fprintf(&b, "| Watchdog stalls of player-service | %s |\n", number(pl.WatchdogStalls))
			b.WriteString("\nEvery player of the run signs up through BFF with a name, an email and a\n")
			b.WriteString("document that carry the marker of the run, and gets a login in Keycloak that\n")
			b.WriteString("holds none of them; it signs in through BFF by its email and renews its\n")
			b.WriteString("tokens through BFF. At the rate of the players one sets a daily limit,\n")
			b.WriteString("sometimes the one it has, another reads its profile, which must be the one\n")
			b.WriteString("it registered, and a third signs in. Halfway through, five players of their own bet and erase\n")
			b.WriteString("themselves: then a bet of theirs is refused PLAYER_BLOCKED, their profile and\n")
			b.WriteString("their login are gone and a sign-in by their email is refused. Every version\n")
			b.WriteString("the calls caused must reach player.events, and the projection of\n")
			b.WriteString("wallet-service must hold every player at its version, erased or not, with\n")
			b.WriteString("its limit. A sign-up, an erasure, a sign-in or a renewal BFF answers 503 is\n")
			b.WriteString("repeated, as a client repeats it; a repeat that succeeds is no error, and the\n")
			b.WriteString("repeats have budgets of their own. Each k6 virtual user first renews its\n")
			b.WriteString("token copy at a point of the token's life it draws itself.\n")
		}

		if k := o.Keycloak; k != nil {
			keycloakSection(&b, k, o.BFF)
		}

		if c := o.Canary; c != nil {
			b.WriteString("\n## Canary\n\n")
			fmt.Fprintf(&b, "The marker of the run, in %d forms, found %d times; the Collector wrote %s MiB of spans during the run, %d frames of them with spans of player-service.\n\n",
				c.Forms, c.Hits, number(float64(c.SpanBytesWritten)/bytesInMiB), c.PlayerSpanFrames)
			b.WriteString("| Source | Bytes | Items |\n| --- | --- | --- |\n")
			for _, source := range c.Sources {
				fmt.Fprintf(&b, "| %s | %d | %d |\n", source.Name, source.Bytes, source.Items)
			}
			if len(c.Shown) > 0 {
				b.WriteString("\n| Hit: source | Form |\n| --- | --- |\n")
				for _, hit := range c.Shown {
					fmt.Fprintf(&b, "| %s | %s |\n", hit.Source, hit.Form)
				}
			}
			b.WriteString("\nOnce the services have stopped, the canary searches the logs of the services,\n")
			b.WriteString("every span the Collector wrote during the run, every message of every topic\n")
			b.WriteString("of Kafka and every row of every table of every schema for the marker of the\n")
			b.WriteString("personal data of the run: as it is, in hex and in base64 at each of its three\n")
			b.WriteString("places in a group of three bytes. An item is a line, a frame of spans, a\n")
			b.WriteString("message or a row. A source with nothing in it fails the run.\n")
		}

		if chain := o.Chain; chain != nil {
			b.WriteString("\n## Chain\n\n")
			b.WriteString("| What | Value |\n| --- | --- |\n")
			fmt.Fprintf(&b, "| Seed of the feed | %d |\n", chain.Seed)
			fmt.Fprintf(&b, "| Updates of odds read from feed.odds | %d, %d inside the load, %s%% of the target rate |\n",
				chain.UpdatesSeen, chain.UpdatesInWindow, number(chain.FeedRateShare*100))
			fmt.Fprintf(&b, "| States of the line read from line.odds | %d, and %d tombstones |\n", chain.StatesSeen, chain.Tombstones)
			fmt.Fprintf(&b, "| Feed to line latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
				number(chain.LatencyMs.P50), number(chain.LatencyMs.P95), number(chain.LatencyMs.P99), number(chain.LatencyMs.Worst))
			fmt.Fprintf(&b, "| Updates lost | %d, %d excused by the close of their market, %d still on their way |\n",
				chain.UpdatesLost, chain.UpdatesExcused, chain.UpdatesInFlight)
			fmt.Fprintf(&b, "| Versions of the line that did not count up | %d |\n", chain.VersionRegressions)
			if chain.FirstProblem != "" {
				fmt.Fprintf(&b, "| First problem of the chain | %s |\n", chain.FirstProblem)
			}
			for _, name := range slices.Sorted(maps.Keys(chain.LineSelectionsPeak)) {
				fmt.Fprintf(&b, "| Selections of the line of %s, highest in a sample | %s |\n", name, number(chain.LineSelectionsPeak[name]))
			}
			for _, name := range slices.Sorted(maps.Keys(chain.RestoreS)) {
				fmt.Fprintf(&b, "| Time %s took to open | %s s |\n", name, number(chain.RestoreS[name]))
			}
			fmt.Fprintf(&b, "| Lag of the consumer of the feed, highest in a sample | %s |\n", number(chain.LineConsumerLagWorst))
			fmt.Fprintf(&b, "| Age of the last sync of the catalog, oldest in a sample | %s s |\n", number(chain.CatalogAgeWorstS))
			fmt.Fprintf(&b, "| Mismatches of the catalog in Redis | %d, %d matches still settling |\n", chain.CatalogMismatches, chain.CatalogSettling)
			if len(chain.Mismatches) > 0 {
				fmt.Fprintf(&b, "| First mismatch | %s |\n", chain.Mismatches[0])
			}
			fmt.Fprintf(&b, "| Memory of the Redis of the stand: at the start, highest in a sample, growth | %s MiB, %s MiB, %s MiB |\n",
				number(chain.RedisUsedMemoryAtStartMiB), number(chain.RedisUsedMemoryPeakMiB), number(chain.RedisUsedMemoryGrowthMiB))
			fmt.Fprintf(&b, "| Keys the run left in Redis, the names of the history | %s for %d selections of %d matches of the line: %s beyond one each |\n",
				number(chain.RedisKeysAdded), chain.LineSelections.Selections, chain.LineSelections.Matches, number(chain.LineNamesKeysEnd))
			fmt.Fprintf(&b, "| Selections and matches of the run without their names through BFF | %d |\n", chain.LineNamesMissing)
			memoryRows(&b, "line-service", "Heap in use of line-service", chain.LineMemory)
			fmt.Fprintf(&b, "| Goroutines of line-service | slope %s per minute, peak %s |\n",
				number(chain.LineGoroutinesSlopePerMin), number(chain.LineGoroutinesPeak))
			memoryRows(&b, "feed-simulator", "Heap in use of feed-simulator", chain.FeedMemory)
			fmt.Fprintf(&b, "| Goroutines of feed-simulator | slope %s per minute, peak %s |\n",
				number(chain.FeedGoroutinesSlopePerMin), number(chain.FeedGoroutinesPeak))
			fmt.Fprintf(&b, "| Watchdog stalls of line-service, of feed-simulator | %s, %s |\n",
				number(chain.LineWatchdogStalls), number(chain.FeedWatchdogStalls))
			b.WriteString("\nThe latency of the line runs from the timestamp of an OddsReceived to that of\n")
			b.WriteString("the first LineUpdated which carries its version of the feed; only the updates\n")
			b.WriteString("sent during the load are counted. An update of a version newer than every\n")
			b.WriteString("earlier one of its selection that reaches no state within 30 s is lost, unless\n")
			b.WriteString("its market was closed less than 5 s after it was sent: the line drops the odds\n")
			b.WriteString("of a closed market, and the odds and the results travel on two topics. At the\n")
			b.WriteString("end the feed is stopped, the markets it kept live close, and the catalog in\n")
			b.WriteString("Redis is compared with the line, match by match and market by market; a match\n")
			b.WriteString("the harness has just read a message about is left to settle, because the\n")
			b.WriteString("catalog follows the line by up to one sync. Then both copies of the line have\n")
			b.WriteString("to empty: the tombstones of the closed markets are what bounds their memory.\n")
		}

		if len(o.PgBouncer) > 0 {
			b.WriteString("\n## PgBouncer\n\n")
			b.WriteString("| Pool: alias/user | Longest wait for a server connection, worst sample, ms | Clients waiting, highest in a sample | Transactions | Waited in all, ms | Waited per transaction, ms |\n")
			b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
			for _, pool := range o.PgBouncer {
				fmt.Fprintf(&b, "| %s | %s | %d | %d | %s | %s |\n", pool.String(), number(pool.WaitWorstMs), pool.WaitingPeak,
					pool.Transactions, number(pool.WaitTotalMs), number(pool.WaitPerTransactionMs))
			}
			b.WriteString("\nEvery sample reads SHOW POOLS from the console of PgBouncer: maxwait is how\n")
			b.WriteString("long the oldest client still waiting for a server connection has waited.\n")
			b.WriteString("A wait that ended between two samples is not in it, so the last three columns\n")
			b.WriteString("add up the waits of SHOW STATS between the samples, from the first to the\n")
			b.WriteString("last. Two budgets judge every pool: the worst sample, and the wait per\n")
			b.WriteString("transaction. A total that goes back fails the run: PgBouncer restarted.\n")
		}
	}

	if len(r.Checks) > 0 {
		b.WriteString("\n## Budgets\n\n")
		b.WriteString("| Check | Measured | Budget | Result |\n| --- | --- | --- | --- |\n")
		for _, c := range r.Checks {
			fmt.Fprintf(&b, "| %s, %s | %s | %s | %s |\n", c.Name, c.Unit, number(c.Value), c.bound(), c.result())
		}
	}

	b.WriteString("\n## Service over time\n\n")
	b.WriteString("| Time, s | RSS, MiB | Goroutines | Violations | Last ledger check, s ago | Pools in use | Outbox pending | Oldest pending, s | Consumer lag | Line lag, s | Selections |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, s := range r.Samples {
		var pools []string
		for _, name := range slices.Sorted(maps.Keys(s.Pools)) {
			pools = append(pools, fmt.Sprintf("%s %s of %s", name, number(s.Pools[name].Acquired), number(s.Pools[name].Max)))
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			number(math.Round(s.At.Seconds())), number(s.RSSBytes/bytesInMiB), number(s.Goroutines),
			number(s.Violations), number(s.ReconcileAge.Seconds()), strings.Join(pools, ", "),
			number(s.OutboxPending), number(s.OutboxAge.Seconds()), number(s.ConsumerLag), number(s.ProjectionLag.Seconds()),
			number(s.LineSelections))
	}

	if len(r.ChainSamples) > 0 {
		b.WriteString("\n## Chain over time\n\n")
		b.WriteString("| Time, s | Line RSS, MiB | Line goroutines | Selections | Consumer lag | Catalog age, s | Line stalls | Feed RSS, MiB | Feed goroutines | Feed stalls | Redis, MiB |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
		for _, s := range r.ChainSamples {
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
				number(math.Round(s.At.Seconds())), number(s.Line.RSSBytes/bytesInMiB), number(s.Line.Goroutines),
				number(s.Line.Selections), number(s.Line.ConsumerLag), number(s.CatalogAge.Seconds()), number(s.Line.WatchdogStalls),
				number(s.Feed.RSSBytes/bytesInMiB), number(s.Feed.Goroutines), number(s.Feed.WatchdogStalls),
				number(s.RedisUsedMemoryBytes/bytesInMiB))
		}
	}
	return b.String()
}

// print shows the verdict on the terminal.
func (r report) print(logger *log.Logger) {
	for _, c := range r.Checks {
		logger.Printf("%-24s %10s %-12s budget %-8s %s", c.Name, number(c.Value), c.Unit, c.bound(), c.result())
	}
	for _, failure := range r.Failures {
		logger.Printf("failure: %s", failure)
	}
	logger.Print(r.verdict())
}

func (c check) bound() string {
	if c.AtLeast {
		return ">= " + number(c.Budget)
	}
	return "<= " + number(c.Budget)
}

func (c check) result() string {
	if c.Pass {
		return "ok"
	}
	return "EXCEEDED"
}

// number prints a value with at most three decimals.
func number(value float64) string {
	return strconv.FormatFloat(rounded(value), 'f', -1, 64)
}

func rounded(value float64) float64 {
	r := math.Round(value*1000) / 1000
	if r == 0 {
		// Not "-0" for a small negative value.
		return 0
	}
	return r
}

// keycloakSection writes what Keycloak's container and BFF's Keycloak calls
// came to. Nothing here is judged.
func keycloakSection(b *strings.Builder, k *keycloakOutcome, bff *bffOutcome) {
	b.WriteString("\n## Keycloak, not judged\n\n")
	b.WriteString("| What | Value |\n| --- | --- |\n")
	fmt.Fprintf(b, "| Container readings; failed: docker stats, metrics | %d; %d, %d |\n", k.Readings, k.StatsFailures, k.MetricsFailures)
	if k.Readings > 0 {
		fmt.Fprintf(b, "| CPU, %% of one CPU: p50 / p95 / peak; the peak's second into the load | %s / %s / %s; %s |\n",
			number(k.CPUPercentP50), number(k.CPUPercentP95), number(k.CPUPercentPeak), number(k.CPUPeakAtS))
		fmt.Fprintf(b, "| Container memory: first, last, peak, MiB | %s, %s, %s |\n",
			number(k.MemoryFirstMiB), number(k.MemoryLastMiB), number(k.MemoryPeakMiB))
	}
	if gc := k.GC; gc != nil {
		fmt.Fprintf(b, "| JVM collector pauses over the load: count, s in all, longest s | %s, %s, %s |\n",
			number(gc.Count), number(gc.Seconds), number(gc.LongestSeconds))
	}
	if k.FirstFailure != "" {
		fmt.Fprintf(b, "| First failed reading | %s |\n", k.FirstFailure)
	}
	if bff != nil {
		fmt.Fprintf(b, "| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | %s; %s / %s |\n",
			number(bff.KeycloakWaits), number(bff.KeycloakWaitP99Ms), number(bff.KeycloakWaitWorstMs))
		fmt.Fprintf(b, "| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | %s |\n", number(bff.OpenOverloaded))
	}
	b.WriteString("\nKeycloak signs the players in and renews their tokens for BFF. Every 5 s\n")
	b.WriteString("the harness reads Keycloak's container by docker stats, and the JVM's\n")
	b.WriteString("collector pauses from /metrics on Keycloak's management port; the longest\n")
	b.WriteString("pause is the greatest jvm_gc_pause_seconds_max a reading saw. BFF answers\n")
	b.WriteString("503 to a sign-in or a renewal when its Keycloak call does not fit\n")
	b.WriteString("BFF_KEYCLOAK_TIMEOUT, the wait for one of its two connections included, or\n")
	b.WriteString("when its limit on token-free routes is full. The connection wait comes from\n")
	b.WriteString("BFF's histogram, bff_keycloak_connection_wait_seconds: a wait near the\n")
	b.WriteString("timeout means the calls queued for the two connections, short waits beside\n")
	b.WriteString("failed calls mean Keycloak itself was slow.\n")
}

// memoryRows writes the memory rows of a process: the judged memory
// (footprint on macOS, RSS on Linux), RSS on macOS without a budget, and the
// heap row labelled heap (PR-100308).
func memoryRows(b *strings.Builder, process, heap string, m memoryOutcome) {
	if footprintMeasured {
		fmt.Fprintf(b, "| Physical footprint of %s | slope %s MiB/min, peak %s MiB |\n", process, number(m.MemorySlopeMiBPerMin), number(m.MemoryPeakMiB))
		fmt.Fprintf(b, "| RSS of %s, no budget on macOS | slope %s MiB/min, peak %s MiB |\n", process, number(m.RSSSlopeMiBPerMin), number(m.RSSPeakMiB))
	} else {
		fmt.Fprintf(b, "| RSS of %s | slope %s MiB/min, peak %s MiB |\n", process, number(m.MemorySlopeMiBPerMin), number(m.MemoryPeakMiB))
	}
	fmt.Fprintf(b, "| %s | slope %s MiB/min, peak %s MiB |\n", heap, number(m.HeapSlopeMiBPerMin), number(m.HeapPeakMiB))
	if m.MissingFootprints > 0 {
		fmt.Fprintf(b, "| Samples of %s without a footprint | %d |\n", process, m.MissingFootprints)
	}
}

// measured drops a value of a process that is zero: a footprint is read on
// macOS alone, and a report of Linux has none.
func measured(value *float64) *float64 {
	if value == nil || *value == 0 {
		return nil
	}
	return value
}
