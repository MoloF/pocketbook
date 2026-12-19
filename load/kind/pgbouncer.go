package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// showStats reads SHOW STATS of PgBouncer in its pod, as the account of its
// statistics, as infra/check.sh reads its console: the stand has no
// exporter of PgBouncer, and the console listens inside the cluster only.
const showStats = `PGPASSWORD="$PGBOUNCER_STATS_PASSWORD" psql --host 127.0.0.1 --port 6432 --username pgbouncer_stats ` +
	`--dbname pgbouncer --no-align --field-separator=, --pset=footer=off --command 'SHOW STATS'`

// pgbouncerSample is how long the clients of each alias of PgBouncer had
// waited for a server connection, in all, at a moment: total_wait_time.
type pgbouncerSample struct {
	at     time.Time
	waited map[string]time.Duration
}

// pgbouncerWatch reads SHOW STATS every scrape while a run goes on.
type pgbouncerWatch struct {
	cluster cluster

	mu      sync.Mutex
	samples []pgbouncerSample
	failed  error
}

// run reads the statistics every scrapeStep until ctx ends.
func (w *pgbouncerWatch) run(ctx context.Context) {
	ticker := time.NewTicker(scrapeStep)
	defer ticker.Stop()
	for {
		out, err := w.cluster.kubectlIn(ctx, "data", nil, "exec", "deploy/pgbouncer", "--", "sh", "-c", showStats)
		var sample pgbouncerSample
		if err == nil {
			sample, err = parseStats(time.Now(), out)
		}
		w.mu.Lock()
		if err == nil {
			w.samples = append(w.samples, sample)
		} else if ctx.Err() == nil {
			w.failed = err
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// parseStats reads the output of SHOW STATS: a header, then a line per
// database, total_wait_time in microseconds.
func parseStats(at time.Time, out string) (pgbouncerSample, error) {
	records, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil || len(records) == 0 {
		return pgbouncerSample{}, fmt.Errorf("SHOW STATS of PgBouncer printed %q: %w", out, err)
	}
	database, waited := slices.Index(records[0], "database"), slices.Index(records[0], "total_wait_time")
	if database < 0 || waited < 0 {
		return pgbouncerSample{}, fmt.Errorf("SHOW STATS of PgBouncer has no database or total_wait_time: %v", records[0])
	}
	sample := pgbouncerSample{at: at, waited: map[string]time.Duration{}}
	for _, record := range records[1:] {
		micros, err := strconv.ParseInt(record[waited], 10, 64)
		if err != nil {
			return pgbouncerSample{}, fmt.Errorf("SHOW STATS of PgBouncer: %w", err)
		}
		sample.waited[record[database]] = time.Duration(micros) * time.Microsecond
	}
	return sample, nil
}

// stepWaits is, for each step of length d from start, the seconds a second
// the clients of each alias waited for a server connection, between the
// first and the last sample a window or more inside the step.
func (w *pgbouncerWatch) stepWaits(start time.Time, steps int, d, window time.Duration) ([]map[string]float64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	waits := make([]map[string]float64, steps)
	for i := range waits {
		from, to := start.Add(time.Duration(i)*d+window), start.Add(time.Duration(i+1)*d)
		var inside []pgbouncerSample
		for _, s := range w.samples {
			if !s.at.Before(from) && !s.at.After(to) {
				inside = append(inside, s)
			}
		}
		waits[i] = map[string]float64{}
		if len(inside) < 2 {
			continue
		}
		first, last := inside[0], inside[len(inside)-1]
		for alias, waited := range last.waited {
			waits[i]["pgbouncer_wait_s_per_s "+alias] = (waited - first.waited[alias]).Seconds() / last.at.Sub(first.at).Seconds()
		}
	}
	return waits, w.failed
}
