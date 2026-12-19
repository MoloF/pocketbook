package main

import (
	"testing"
	"time"
)

// SHOW STATS as PgBouncer prints it, cut to some columns.
const statsOut = `database,total_xact_count,total_wait_time,avg_wait_time
pgbouncer,3,0,0
wallet,16,6098,381
`

func TestParseStats(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	got, err := parseStats(at, statsOut)
	if err != nil {
		t.Fatal(err)
	}
	if got.waited["wallet"] != 6098*time.Microsecond || got.waited["pgbouncer"] != 0 || !got.at.Equal(at) {
		t.Errorf("parseStats = %+v, want the wallet's 6098 µs", got)
	}
	if _, err := parseStats(at, "database,total_xact_count\nwallet,16\n"); err == nil {
		t.Error("parseStats of a table without total_wait_time succeeded, want an error")
	}
}

// The wait of a step is what the clients of an alias waited between its
// first and last samples a window or more inside it, a second.
func TestPgbouncerWatch_stepWaits(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	sample := func(after time.Duration, waited time.Duration) pgbouncerSample {
		return pgbouncerSample{at: start.Add(after), waited: map[string]time.Duration{"wallet": waited}}
	}
	w := &pgbouncerWatch{samples: []pgbouncerSample{
		// Inside the first window of the first step: left out.
		sample(5*time.Second, 0),
		sample(10*time.Second, 2*time.Second),
		sample(20*time.Second, 4*time.Second),
		// The second step, with one sample only: no wait.
		sample(35*time.Second, 9*time.Second),
	}}
	waits, err := w.stepWaits(start, 2, 30*time.Second, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := waits[0]["pgbouncer_wait_s_per_s wallet"]; got != 0.2 {
		t.Errorf("the wait of the first step = %v s/s, want 2 s over 10 s", got)
	}
	if len(waits[1]) != 0 {
		t.Errorf("the waits of the second step = %v, want none", waits[1])
	}
}
