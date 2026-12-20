package wallet

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/store"
)

// The replicas check the ledger in turn. A replica whose check is not due,
// the last one younger than the interval by whichever replica, publishes
// what that check found and when, instead of reading the ledger again: a
// ledger broken since shows only with the next check that is due.
func TestReconciler_inTurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool := testPool(ctx, t, theStand.NewDatabase(ctx, t))
	var log bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&log, nil))
	replica := func(interval time.Duration) *reconciler {
		return newReconciler(pool, interval, 30*time.Second, logger, newTestWatchdog(t, logger))
	}
	first, second := replica(time.Hour), replica(time.Hour)
	// A replica whose interval has passed since the last check.
	late := replica(0)

	steps := []struct {
		name    string
		prepare string
		checks  *reconciler
		// wantViolations is what the replica publishes; wantTimeOf, the
		// replica whose last check's time it publishes.
		wantViolations float64
		wantTimeOf     *reconciler
	}{
		{name: "the first check of all", checks: first, wantTimeOf: first},
		{name: "another replica within the interval", checks: second, wantTimeOf: first},
		{name: "a broken ledger, not checked again", prepare: breakTheLedger, checks: second, wantTimeOf: first},
		{name: "a check that is due", checks: late, wantViolations: 1, wantTimeOf: late},
		{name: "the replica after it", checks: first, wantViolations: 1, wantTimeOf: late},
	}
	for _, step := range steps {
		if step.prepare != "" {
			if _, err := pool.Exec(ctx, step.prepare); err != nil {
				t.Fatalf("%s: %v", step.name, err)
			}
		}
		step.checks.check(ctx)
		if got := gaugeValue(t, step.checks.violations); got != step.wantViolations {
			t.Errorf("%s: violations = %v, want %v", step.name, got, step.wantViolations)
		}
		got, want := gaugeValue(t, step.checks.lastSuccess), gaugeValue(t, step.wantTimeOf.lastSuccess)
		if got == 0 || got != want {
			t.Errorf("%s: the time of the last check = %v, want %v", step.name, got, want)
		}
	}
}

// Replicas that find the check due at the same moment claim it on the one
// row: exactly one of them gets it, the others wait on the row and find it
// claimed.
func TestReconciler_oneClaim(t *testing.T) {
	const replicas = 8
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool := testPool(ctx, t, theStand.NewDatabase(ctx, t))

	var (
		start   = make(chan struct{})
		group   sync.WaitGroup
		mu      sync.Mutex
		claimed int
	)
	for range replicas {
		group.Go(func() {
			<-start
			_, ok, err := store.ClaimReconciliation(ctx, pool, time.Minute)
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			if ok {
				mu.Lock()
				claimed++
				mu.Unlock()
			}
		})
	}
	close(start)
	group.Wait()
	if claimed != 1 {
		t.Errorf("%d of %d replicas claimed the check, want 1", claimed, replicas)
	}
}

// A check records what it found only under its own claim: one that outlived
// its turn, with a newer claim made since, records nothing over it.
func TestReconciler_recordUnderOwnClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool := testPool(ctx, t, theStand.NewDatabase(ctx, t))

	older, _, err := store.ClaimReconciliation(ctx, pool, 0)
	if err != nil {
		t.Fatal(err)
	}
	newer, _, err := store.ClaimReconciliation(ctx, pool, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, recorded, err := store.RecordReconciliation(ctx, pool, newer, store.Reconciliation{}); err != nil || !recorded {
		t.Fatalf("the newer check recorded: %v, %v; want true", recorded, err)
	}
	if _, recorded, err := store.RecordReconciliation(ctx, pool, older, store.Reconciliation{Operations: 7}); err != nil || recorded {
		t.Fatalf("the older check recorded: %v, %v; want false", recorded, err)
	}
	last, found, err := store.LastReconciliation(ctx, pool)
	if err != nil || !found || last.Operations != 0 {
		t.Errorf("the last check = %+v, %v, %v; want the newer one, with no violation", last, found, err)
	}
}
