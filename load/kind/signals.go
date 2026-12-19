package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// standSignal is a number of the stand the report follows step by step, where
// a bottleneck shows: a query whose series are each averaged over a step.
// $w in the query is the window of a rate; by names the labels a series is
// told apart by, none for one series.
type standSignal struct {
	name  string
	query string
	by    []string
}

// signals are what the report shows of each step: what the stand answered
// on its side, and each replica of wallet-service apart, where the CPU went
// and where it was throttled, the pools, the outbox, the consumers,
// PostgreSQL and its WAL, and the rate of the feed. PgBouncer's waits come
// from its console (pgbouncerWatch).
var signals = []standSignal{
	{name: "bets_accepted_per_s", query: `sum(rate(bets_total{namespace="pocketbook", result="accepted"}[$w]))`},
	{
		name:  "wallet_bets_per_s",
		query: `sum by (pod) (rate(bets_total{namespace="pocketbook", result="accepted"}[$w]))`,
		by:    []string{"pod"},
	},
	{
		name:  "wallet_cpu_cores",
		query: `sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="pocketbook", container="wallet"}[$w]))`,
		by:    []string{"pod"},
	},
	{
		name: "bff_bet_p99_ms",
		query: `1000 * histogram_quantile(0.99, sum by (le) ` +
			`(rate(http_request_duration_seconds_bucket{namespace="pocketbook", route="POST /bets"}[$w])))`,
	},
	{
		name:  "cpu_cores",
		query: `sum by (namespace, container) (rate(container_cpu_usage_seconds_total{` + judged + `}[$w]))`,
		by:    []string{"namespace", "container"},
	},
	{
		name: "cpu_throttled_share",
		query: `sum by (namespace, container) (rate(container_cpu_cfs_throttled_periods_total{` + judged + `}[$w]))` +
			` / sum by (namespace, container) (rate(container_cpu_cfs_periods_total{` + judged + `}[$w]))`,
		by: []string{"namespace", "container"},
	},
	{
		name:  "pool_wait_s_per_s",
		query: `sum by (container, pool) (rate(db_pool_acquire_wait_seconds_total{namespace="pocketbook"}[$w]))`,
		by:    []string{"container", "pool"},
	},
	{name: "outbox_age_s", query: `max(outbox_oldest_age_seconds{namespace="pocketbook"})`},
	{name: "consumer_lag", query: `max(kafka_consumer_lag{namespace="pocketbook"})`},
	{name: "postgres_commits_per_s", query: `sum(rate(cnpg_pg_stat_database_xact_commit{namespace="data"}[$w]))`},
	// CloudNativePG names the total of WAL written a gauge; it only grows.
	{name: "wal_mib_per_s", query: `sum(rate(cnpg_collector_wal_bytes{namespace="data"}[$w])) / 1048576`},
	{name: "feed_odds_per_s", query: `sum(rate(feed_published_total{namespace="pocketbook", topic="feed.odds"}[$w]))`},
}

// signalWindow is the window of the rates of a run whose steps last d:
// 30 s, or half a step when that is shorter, but two scrapes at least. A
// step's mean takes only the samples whose window lies wholly inside it,
// so no part of it is the step before.
func signalWindow(d time.Duration) time.Duration {
	window := min(30*time.Second, d/2).Truncate(scrapeStep)
	return max(window, 2*scrapeStep)
}

// stepSignals reads every signal over the load and averages it over each
// step of length d from w.loadStart: a value per step, named by the
// signal and the labels of its series.
func stepSignals(ctx context.Context, p prometheus, w window, steps int, d time.Duration) ([]map[string]float64, error) {
	values := make([]map[string]float64, steps)
	for i := range values {
		values[i] = map[string]float64{}
	}
	window := signalWindow(d)
	for _, s := range signals {
		query := strings.ReplaceAll(s.query, "$w", fmt.Sprintf("%ds", int(window.Seconds())))
		found, err := p.queryRange(ctx, query, w.loadStart, w.loadEnd, w.loadStart)
		if err != nil {
			return nil, err
		}
		for _, series := range found {
			name := signalName(s, series.labels)
			for i, mean := range stepMeans(series, steps, d, window) {
				if mean != nil {
					values[i][name] = *mean
				}
			}
		}
	}
	return values, nil
}

// signalName is the signal's name, with the values of its labels when it
// has several series: cpu_cores data/postgres.
func signalName(s standSignal, labels map[string]string) string {
	if len(s.by) == 0 {
		return s.name
	}
	parts := make([]string, len(s.by))
	for i, label := range s.by {
		parts[i] = labels[label]
	}
	return s.name + " " + strings.Join(parts, "/")
}

// stepMeans averages the samples of each step taken a window or more after
// its start; a step without such a sample has none.
func stepMeans(s series, steps int, d, window time.Duration) []*float64 {
	sums, counts := make([]float64, steps), make([]int, steps)
	for _, p := range s.points {
		i := int(p.At / d)
		if p.At < 0 || i >= steps || p.At-time.Duration(i)*d < window {
			continue
		}
		sums[i] += p.Value
		counts[i]++
	}
	means := make([]*float64, steps)
	for i := range means {
		if counts[i] > 0 {
			mean := sums[i] / float64(counts[i])
			means[i] = &mean
		}
	}
	return means
}

// topSignals returns the names of the step's values of the signal, highest
// first, at most n of them.
func topSignals(values map[string]float64, signal string, n int) []string {
	var names []string
	for name := range values {
		if strings.HasPrefix(name, signal+" ") {
			names = append(names, name)
		}
	}
	slices.SortFunc(names, func(a, b string) int {
		switch {
		case values[a] > values[b]:
			return -1
		case values[a] < values[b]:
			return 1
		}
		return strings.Compare(a, b)
	})
	return names[:min(n, len(names))]
}
