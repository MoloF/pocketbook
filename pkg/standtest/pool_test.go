package standtest

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// The pool of a test is of the size asked, on a database of its own, and
// is gone before its database is dropped.
func TestNewPool(t *testing.T) {
	stand, err := start(Config{RepoRoot: repoRoot, Postgres: &Postgres{Service: "wallet"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stand.terminate(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	databases := map[string]bool{}
	for _, maxConns := range []int32{1, 3} {
		t.Run(fmt.Sprint(maxConns, " connections"), func(t *testing.T) {
			pool := stand.NewPool(ctx, t, maxConns)
			if got := pool.Config().MaxConns; got != maxConns {
				t.Errorf("MaxConns = %d, want %d", got, maxConns)
			}
			var database, user string
			if err := pool.QueryRow(ctx, "SELECT current_database(), current_user").Scan(&database, &user); err != nil {
				t.Fatal(err)
			}
			if databases[database] || user != "wallet" {
				t.Errorf("the pool is on the database %s as %s, want a database of its own as wallet", database, user)
			}
			databases[database] = true
			if got := pool.Config().ConnString(); got == "" {
				t.Error("the pool has no connection string to give a service")
			}
		})
	}
}

// failRecorder is a test that records its failure instead of ending.
type failRecorder struct {
	testing.TB
	failure string
}

func (r *failRecorder) Helper() {}

func (r *failRecorder) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
}

func TestEventually(t *testing.T) {
	tests := []struct {
		name        string
		trueAfter   int
		wait        time.Duration
		wantFailure string
	}{
		{name: "true at once", trueAfter: 0, wait: time.Second},
		{name: "true after a few looks", trueAfter: 3, wait: time.Second},
		{name: "never true", trueAfter: -1, wait: 100 * time.Millisecond, wantFailure: "not within 100ms: the thing to happen"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			looks := 0
			recorder := &failRecorder{TB: t}
			Eventually(recorder, tt.wait, "the thing to happen", func() bool {
				looks++
				return tt.trueAfter >= 0 && looks > tt.trueAfter
			})
			if recorder.failure != tt.wantFailure {
				t.Errorf("Eventually failed with %q, want %q", recorder.failure, tt.wantFailure)
			}
		})
	}
}
