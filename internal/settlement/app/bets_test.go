package app

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// A bet whose BetAccepted comes after its market's result is settled when
// it comes, by the latest version; the event again settles it no second
// time.
func TestAccepted_lateBet(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	if err := f.results.Apply(f.ctx, m.result(1, win, lose)); err != nil {
		t.Fatal(err)
	}
	if err := f.results.Apply(f.ctx, m.result(2, lose, win)); err != nil {
		t.Fatal(err)
	}
	late := f.accept(m.selections[1], "10", "2.5")
	f.wantCounted(1, "after the late bet")
	if err := f.bets.Accepted(f.ctx, late); err != nil {
		t.Fatal(err)
	}
	f.wantCounted(1, "after its event again")
	f.wantSettled(map[string][]string{late.GetBetId(): {formatSettled(2, win, "25")}})
}

// A bet and its market's result at the same moment. The selection's row is
// there already, made by an earlier bet, so the new bet's insert does not
// lock it. The bet has read the row without a result and holds it; the
// result waits for the bet on that row, as pg_stat_activity shows, and its
// job then finds the bet. Without the lock the job would miss a bet that had
// not committed, and the bet, which read no result, would never be settled.
func TestAccepted_resultWaitsForBet(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	earlier := f.accept(m.selections[0], "10", "2.5")
	bet := f.acceptedEvent(m.selections[0], "10", "2.5")

	holding, held := make(chan struct{}), make(chan struct{})
	// A failure below ends the test with the bet still held: it is let go
	// whichever way the test ends.
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	f.bets.afterRead = func(ctx context.Context) error {
		close(holding)
		select {
		case <-held:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	betDone := make(chan error, 1)
	go func() { betDone <- f.bets.Accepted(f.ctx, bet) }()
	select {
	case <-holding:
	case <-time.After(30 * time.Second):
		t.Fatal("the bet did not read its selection")
	}

	resultDone := make(chan error, 1)
	go func() { resultDone <- f.results.Apply(f.ctx, m.result(1, win, lose)) }()

	// The wait shows in pg_stat_activity of the test's database.
	standtest.Eventually(t, 10*time.Second, "the result to wait for the bet on the row of the selection", func() bool {
		select {
		case err := <-resultDone:
			t.Fatalf("the result was applied while the bet held its selection: %v", err)
		default:
		}
		return f.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) > 0
	})

	release()
	if err := <-betDone; err != nil {
		t.Fatal(err)
	}
	if err := <-resultDone; err != nil {
		t.Fatal(err)
	}
	f.wantSettled(map[string][]string{
		earlier.GetBetId(): {formatSettled(1, win, "25")},
		bet.GetBetId():     {formatSettled(1, win, "25")},
	})
}

// The other way round from TestAccepted_resultWaitsForBet: the result has
// written the selection's row and not committed yet when a bet comes. The
// bet waits on that row, as pg_stat_activity shows, and reads the result FOR
// SHARE once the result has committed. PostgreSQL makes it wait one
// statement before the FOR SHARE: the row's insert ON CONFLICT DO NOTHING
// checks the unique key against the row the result is updating, and waits
// for it. The result's job has run and ended without the bet, which had not
// committed; the bet settles itself on arrival, once. FOR SHARE itself is
// covered by TestAccepted_resultWaitsForBet: in this order the insert's
// unique check is what holds the bet.
func TestAccepted_waitsForResult(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	// The selection's row is there already, so the result updates it and
	// the bet inserts nothing: the lock is the row's.
	earlier := f.accept(m.selections[0], "10", "2.5")
	bet := f.acceptedEvent(m.selections[0], "10", "2.5")

	keepHeld, keepFree := make(chan struct{}), make(chan struct{})
	betRead, betFree := make(chan struct{}), make(chan struct{})
	// A failure below ends the test with a transaction held: both are let
	// go whichever way the test ends.
	releaseKeep := sync.OnceFunc(func() { close(keepFree) })
	releaseBet := sync.OnceFunc(func() { close(betFree) })
	defer releaseKeep()
	defer releaseBet()
	f.results.afterKeep = hold(keepHeld, keepFree)
	f.bets.afterRead = hold(betRead, betFree)

	resultDone := make(chan error, 1)
	go func() { resultDone <- f.results.Apply(f.ctx, m.result(1, win, lose)) }()
	select {
	case <-keepHeld:
	case <-time.After(30 * time.Second):
		t.Fatal("the result did not write its selections")
	}
	betDone := make(chan error, 1)
	go func() { betDone <- f.bets.Accepted(f.ctx, bet) }()

	if waiting := f.lockWait(); !strings.Contains(waiting, "settlement.selections") {
		t.Fatalf("the bet waits on %q, want it to wait on the row of its selection", waiting)
	}
	select {
	case <-betRead:
		t.Fatal("the bet read its selection while the result held the row")
	default:
	}

	releaseKeep()
	if err := <-resultDone; err != nil {
		t.Fatal(err)
	}
	if _, settled := f.settledByBet()[bet.GetBetId()]; settled {
		t.Fatal("the job settled a bet that had not committed")
	}
	select {
	case <-betRead:
	case <-time.After(30 * time.Second):
		t.Fatal("the bet did not read its selection once the result committed")
	}
	releaseBet()
	if err := <-betDone; err != nil {
		t.Fatal(err)
	}
	f.wantSettled(map[string][]string{
		earlier.GetBetId(): {formatSettled(1, win, "25")},
		bet.GetBetId():     {formatSettled(1, win, "25")},
	})
}

// hold is a hook that says it is held, then waits until it is freed or its
// context ends.
func hold(held, free chan struct{}) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		close(held)
		select {
		case <-free:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// lockWait waits until a query of the test's database waits on a lock, and
// returns it.
func (f *fixture) lockWait() string {
	f.t.Helper()
	var waiting string
	standtest.Eventually(f.t, 10*time.Second, "the bet to wait on a lock", func() bool {
		err := f.pool.QueryRow(f.ctx, `
			SELECT coalesce(min(query), '') FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		if err != nil {
			f.t.Fatal(err)
		}
		return waiting != ""
	})
	return waiting
}

// A bet event that can never be processed is invalid, which the consumer
// sends to the dead-letter topic, and it leaves nothing behind.
func TestBets_invalid(t *testing.T) {
	f := newFixture(t)
	m := newMarket(2)
	tests := []struct {
		name  string
		apply func() error
	}{
		{name: "a bet of two selections", apply: func() error {
			event := f.acceptedEvent(m.selections[0], "10", "2.5")
			event.Selections = append(event.Selections, event.Selections[0])
			return f.bets.Accepted(f.ctx, event)
		}},
		{name: "a bet at odds of 1", apply: func() error { return f.bets.Accepted(f.ctx, f.acceptedEvent(m.selections[0], "10", "1")) }},
		{name: "a bet without a stake", apply: func() error { return f.bets.Accepted(f.ctx, f.acceptedEvent(m.selections[0], "", "2.5")) }},
		{name: "a bet in a currency the table cannot hold", apply: func() error {
			event := f.acceptedEvent(m.selections[0], "10", "2.5")
			event.Currency = "USDOLLARS"
			return f.bets.Accepted(f.ctx, event)
		}},
		{name: "a void without a time", apply: func() error {
			return f.bets.Voided(f.ctx, &betv1.BetVoided{Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String()}, BetId: uuid.Must(uuid.NewV7()).String()})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.apply(); !errors.Is(err, settle.ErrInvalid) {
				t.Errorf("got %v, want an invalid message", err)
			}
		})
	}
	f.wantNothingWritten()
}
