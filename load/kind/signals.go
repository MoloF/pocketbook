package main

import (
	"context"
	"slices"
	"strings"
	"time"
)

// standSignal is a number of the stand the report follows step by step, where
// a bottleneck shows: a query whose series are each averaged over a step.
// by names the labels a series is told apart by, none for one series.
type standSignal struct {
	name  string
	query string
	by    []string
}

// signals are what the report shows of each step: what the stand answered
// on its side, where the CPU went and where it was throttled, the pools,
// the outbox, the consumers, PostgreSQL and the rate of the feed.
var signals = []standSignal{
	{name: "bets_accepted_per_s", query: `sum(rate(bets_total{namespace="pocketbook", result="accepted"}[30s]))`},
	{
		name: "bff_bet_p99_ms",
		query: `1000 * histogram_quantile(0.99, sum by (le) ` +
			`(rate(http_request_duration_seconds_bucket{namespace="pocketbook", route="POST /bets"}[30s])))`,
	},
	{
		name:  "cpu_cores",
		query: `sum by (namespace, container) (rate(container_cpu_usage_seconds_total{` + judged + `}[30s]))`,
		by:    []string{"namespace", "container"},
	},
	{
		name: "cpu_throttled_share",
		query: `sum by (namespace, container) (rate(container_cpu_cfs_throttled_periods_total{` + judged + `}[30s]))` +
			` / sum by (namespace, container) (rate(container_cpu_cfs_periods_total{` + judged + `}[30s]))`,
		by: []string{"namespace", "container"},
	},
	{
		name:  "pool_wait_s_per_s",
		query: `sum by (container, pool) (rate(db_pool_acquire_wait_seconds_total{namespace="pocketbook"}[30s]))`,
		by:    []string{"container", "pool"},
	},
	{name: "outbox_age_s", query: `max(outbox_oldest_age_seconds{namespace="pocketbook"})`},
	{name: "consumer_lag", query: `max(kafka_consumer_lag{namespace="pocketbook"})`},
	{name: "postgres_commits_per_s", query: `sum(rate(cnpg_pg_stat_database_xact_commit{namespace="data"}[30s]))`},
	{name: "feed_odds_per_s", query: `sum(rate(feed_published_total{namespace="pocketbook", topic="feed.odds"}[30s]))`},
}

// stepSignals reads every signal over the load and averages it over each
// step of length d from w.loadStart: a value per step, named by the
// signal and the labels of its series.
func stepSignals(ctx context.Context, p prometheus, w window, steps int, d time.Duration) ([]map[string]float64, error) {
	values := make([]map[string]float64, steps)
	for i := range values {
		values[i] = map[string]float64{}
	}
	for _, s := range signals {
		found, err := p.queryRange(ctx, s.query, w.loadStart, w.loadEnd, w.loadStart)
		if err != nil {
			return nil, err
		}
		for _, series := range found {
			name := signalName(s, series.labels)
			for i, mean := range stepMeans(series, steps, d) {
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

// stepMeans averages the samples of each step; a step without a sample has
// none.
func stepMeans(s series, steps int, d time.Duration) []*float64 {
	sums, counts := make([]float64, steps), make([]int, steps)
	for _, p := range s.points {
		i := int(p.At / d)
		if p.At < 0 || i >= steps {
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
