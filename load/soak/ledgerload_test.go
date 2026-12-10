package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/ledger"
)

// The load on the ledger, on a real database: it must run all six
// operations, run into nothing but refused holds, and leave a ledger whose
// invariants hold. A load that broke the ledger by itself, or that stopped
// at deposits, would make the soak prove nothing.
func TestLedgerLoadRunsEveryOperationAndKeepsTheInvariants(t *testing.T) {
	const (
		rate   = 400
		length = 3 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := openLedgerPool(ctx, newDatabase(t))
	if err != nil {
		t.Fatalf("openLedgerPool: %v", err)
	}
	defer pool.Close()

	started := time.Now()
	result := runLedgerLoad(ctx, pool, rate, length)
	elapsed := time.Since(started)

	if result.Errors != 0 {
		t.Errorf("%d operations failed, the first: %s", result.Errors, result.FirstError)
	}
	for _, kind := range []string{opDeposit, opHold, opRelease, opLoss, opWin, opResettlement} {
		if result.Accepted[kind] == 0 {
			t.Errorf("the ledger made no %s: %v", kind, result.Accepted)
		}
	}
	if len(result.Accepted) != 6 {
		t.Errorf("operations by kind = %v, want the six kinds of the ledger and no other", result.Accepted)
	}
	// A load in which every hold finds its money never asks the ledger to
	// refuse one.
	if result.Refused == 0 {
		t.Error("no hold was refused for insufficient funds, want the load to run into some")
	}

	// Every operation that ended is counted once: made, refused or failed.
	made := 0
	for _, count := range result.Accepted {
		made += count
	}
	if made+result.Refused+result.Errors != result.ended() {
		t.Errorf("%d made, %d refused and %d failed do not add up to the %d that ended", made, result.Refused, result.Errors, result.ended())
	}
	// By the clock: the operations that were due were started or counted
	// as dropped. Only those of the last ticks may be missing, when the
	// machine was too busy to hand them out before the time was over.
	due := int(length.Seconds()) * rate
	if started := result.ended() + result.Dropped; started < due*90/100 || started > due {
		t.Errorf("%d operations ended and %d were dropped, want the %d that were due between them", result.ended(), result.Dropped, due)
	}
	if elapsed < length || elapsed > length+hangAfter {
		t.Errorf("the load took %s, want the %s it was given and no longer than its last operation", elapsed, length)
	}
	for _, took := range result.Durations {
		if took <= 0 || took > hangAfter {
			t.Fatalf("an operation took %s, want a time within the %s an operation may take", took, hangAfter)
		}
	}

	found, err := ledger.Reconcile(ctx, pool)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if found != (ledger.Violations{}) {
		t.Errorf("Reconcile found %+v after the load, want none", found)
	}
	// Three currencies, each with money in it.
	var currencies int
	err = pool.QueryRow(ctx, `SELECT count(DISTINCT currency) FROM wallet.accounts WHERE kind = 'cash' AND balance > 0`).Scan(&currencies)
	if err != nil {
		t.Fatalf("count the currencies: %v", err)
	}
	if currencies != len(ledgerCurrencies) {
		t.Errorf("players hold money in %d currencies, want the %d of the load", currencies, len(ledgerCurrencies))
	}
	var inDebt int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM wallet.accounts WHERE kind = 'debt' AND balance < 0`).Scan(&inDebt); err != nil {
		t.Fatalf("count the debts: %v", err)
	}
	t.Logf("%d operations in %s: %v, %d holds refused, %d dropped, %d players in debt; latency %+v ms",
		result.ended(), elapsed.Round(time.Millisecond), result.Accepted, result.Refused, result.Dropped, inDebt, percentiles(result.Durations))
}

// What goes wrong with an operation is an error of the load, with the words
// of the first one kept for the report: here the tables are not there, as
// on a stand whose migrations were not applied.
func TestLedgerLoadCountsTheOperationsThatFail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := openLedgerPool(ctx, databaseWithoutTables(t))
	if err != nil {
		t.Fatalf("openLedgerPool: %v", err)
	}
	defer pool.Close()

	result := runLedgerLoad(ctx, pool, 100, time.Second)

	if result.ended() == 0 || result.Errors != result.ended() {
		t.Errorf("%d of %d operations failed, want every one of them", result.Errors, result.ended())
	}
	if !strings.HasPrefix(result.FirstError, "deposit: ") || !strings.Contains(result.FirstError, `relation "wallet.accounts" does not exist`) {
		t.Errorf("the first error = %q, want the deposit that found no table", result.FirstError)
	}
	if len(result.Accepted) != 0 || result.Refused != 0 {
		t.Errorf("%v made and %d refused on a database without tables", result.Accepted, result.Refused)
	}
}

// An interrupted run does not wait for the load to run its time.
func TestLedgerLoadStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := openLedgerPool(ctx, newDatabase(t))
	if err != nil {
		t.Fatalf("openLedgerPool: %v", err)
	}
	defer pool.Close()

	loadCtx, interrupt := context.WithCancel(ctx)
	time.AfterFunc(300*time.Millisecond, interrupt)
	defer interrupt()

	started := time.Now()
	result := runLedgerLoad(loadCtx, pool, 100, time.Minute)
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("the load returned %s after it started, want it to stop at the interrupt and not run its minute", elapsed)
	}
	// What the interrupt did to the operations in flight is not an error
	// of the ledger.
	if result.Errors != 0 {
		t.Errorf("%d operations counted as failed, the first: %s", result.Errors, result.FirstError)
	}
}

// The lists the load picks its operations from stop growing: the memory of
// the harness must not follow the number of operations it has run. What a
// full list holds is a sample of the whole run, not its first entries and
// not only its last.
func TestLedgerLoadKeepsListsOfABoundedSize(t *testing.T) {
	const runs = 20
	var list []int
	for entry := 1; entry <= runs*ledgerKept; entry++ {
		keep(&list, entry)
		if len(list) > ledgerKept {
			t.Fatalf("the list holds %d entries after %d were kept, want %d at the most", len(list), entry, ledgerKept)
		}
		if entry == ledgerKept/2 && len(list) != entry {
			t.Fatalf("the list holds %d of the first %d entries, want all of them: it is not full yet", len(list), entry)
		}
	}
	if len(list) != ledgerKept {
		t.Fatalf("the list holds %d entries, want it full with %d", len(list), ledgerKept)
	}
	var first, last int
	for _, entry := range list {
		switch {
		case entry <= ledgerKept:
			first++
		case entry > (runs-1)*ledgerKept:
			last++
		}
	}
	// Each of the first entries had nineteen lists' worth of chances to be
	// replaced; of the last ones about two in three are still there.
	if first == ledgerKept {
		t.Error("the list still holds the entries it was first filled with: nothing was replaced")
	}
	if last == 0 || last == ledgerKept {
		t.Errorf("%d of the %d entries of the list are among the last %d kept, want some and not all", last, ledgerKept, ledgerKept)
	}
}
