package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// parallelConns is the size of the pool in the tests that call the ledger
// from many goroutines at once: so many clients call at once. They reach
// PostgreSQL through PgBouncer, which lends them up to
// standtest.TestDatabaseServerConns sessions at a time; a transaction that
// finds them all busy waits in PgBouncer for one.
const parallelConns = 50

// deadlockDetected is the SQLSTATE PostgreSQL aborts a transaction with when
// two of them wait for each other.
const deadlockDetected = "40P01"

// atOnce opens a transaction for each of the calls, lets all of them call
// the ledger at the same moment and commits those the ledger accepted. The
// pool must have a connection for every call.
//
// The transactions are open before the first call starts: without that the
// first call could commit while the others are still asking the pool for a
// connection, and nothing would have run at once. As many of them as
// PgBouncer has sessions for a database of the tests are opened before the
// start, each holding its session; the others begin with the start and wait
// in PgBouncer until a session comes free. Opened before the start, they
// would wait for a session nobody gives up.
func atOnce(ctx context.Context, pool *pgxpool.Pool, calls []call) ([]Operation, []error) {
	operations := make([]Operation, len(calls))
	results := make([]error, len(calls))
	start := make(chan struct{})
	early := min(len(calls), standtest.TestDatabaseServerConns)

	// Every goroutine ends by the deadline of ctx at the latest, and the
	// function waits for all of them.
	var opened, finished sync.WaitGroup
	opened.Add(early)
	for i, c := range calls {
		finished.Go(func() {
			if i >= early {
				<-start
			}
			tx, err := pool.Begin(ctx)
			if i < early {
				opened.Done()
			}
			if err != nil {
				results[i] = err
				return
			}
			// Does nothing after a commit.
			defer func() { _ = tx.Rollback(ctx) }()

			<-start
			operations[i], results[i] = c(tx)
			if results[i] == nil {
				results[i] = tx.Commit(ctx)
			}
		})
	}
	opened.Wait()
	close(start)
	finished.Wait()
	return operations, results
}

// times returns the same call n times.
func times(n int, c call) []call {
	calls := make([]call, n)
	for i := range calls {
		calls[i] = c
	}
	return calls
}

// tally sorts the answers of the ledger: how many calls made a new
// operation, how many got an operation back as a repeat, how many were
// refused with each of the errors of the ledger, and how many failed with
// any other error.
type tally struct {
	made     int
	repeated int
	refused  map[error]int
	failed   int
	// firstFailure is the first of the other errors.
	firstFailure error
	// ids has the id of every operation the calls returned.
	ids map[uuid.UUID]bool
}

func count(operations []Operation, results []error) tally {
	t := tally{refused: make(map[error]int), ids: make(map[uuid.UUID]bool)}
	for i, err := range results {
		switch {
		case err == nil && operations[i].Repeated:
			t.repeated++
			t.ids[operations[i].ID] = true
		case err == nil:
			t.made++
			t.ids[operations[i].ID] = true
		case errors.Is(err, ErrInsufficientFunds):
			t.refused[ErrInsufficientFunds]++
		case errors.Is(err, ErrKeyReused):
			t.refused[ErrKeyReused]++
		case errors.Is(err, ErrNotHeld):
			t.refused[ErrNotHeld]++
		case errors.Is(err, ErrHoldClosed):
			t.refused[ErrHoldClosed]++
		case errors.Is(err, ErrNotSettled):
			t.refused[ErrNotSettled]++
		default:
			t.failed++
			if t.firstFailure == nil {
				t.firstFailure = err
			}
		}
	}
	return t
}

// wantNoFailures fails the test when a call ended with an error that is not
// a refusal of the ledger: an error of the database, most likely.
func (tl tally) wantNoFailures(t *testing.T) {
	t.Helper()
	if tl.failed != 0 {
		t.Errorf("%d calls failed, the first with: %v", tl.failed, tl.firstFailure)
	}
}

// AC-02 of stage 3: a thousand holds at once on an account with money for a
// hundred give exactly a hundred holds. The other nine hundred are refused
// for want of money, not failed by the database.
func TestThousandParallelHolds(t *testing.T) {
	const (
		holds    = 1000
		moneyFor = 100
	)
	p := newPlayer(t, parallelConns)
	p.do(p.deposit("100", "hundred"))
	// The same player has money in a second currency, more than the holds
	// ask for in all. None of it may move: a balance is of one currency.
	usd := p.in("USD")
	usd.do(usd.deposit("5000", "five thousand in USD"))
	usd.do(usd.hold(uuid.Must(uuid.NewV7()), "2000"))

	// A thousand transactions cannot be open at once, so the calls share
	// the connections of the pool, all of them busy from the start. Every
	// goroutine ends by the deadline of the context at the latest, and
	// the test waits for all of them.
	operations := make([]Operation, holds)
	results := make([]error, holds)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range holds {
		wg.Go(func() {
			<-start
			operations[i], results[i] = commit(p.ctx, p.pool, p.hold(uuid.Must(uuid.NewV7()), "1"))
		})
	}
	close(start)
	wg.Wait()

	answers := count(operations, results)
	answers.wantNoFailures(t)
	if answers.made != moneyFor || answers.refused[ErrInsufficientFunds] != holds-moneyFor {
		t.Errorf("%d holds succeeded and %d were refused for want of money, want %d and %d",
			answers.made, answers.refused[ErrInsufficientFunds], moneyFor, holds-moneyFor)
	}

	p.wantBalances("0", "100", "0")
	usd.wantBalances("3000", "2000", "0")
	// The two deposits, the hold in USD and the hundred holds.
	p.wantRows(3+moneyFor, 2*(3+moneyFor))
	p.wantInvariants()
}

// The concurrent half of AC-03: fifty calls with one key at once make one
// operation, and each of the fifty gets it back. The call that inserts the
// operation is new; for the other forty-nine the insert runs into the
// unique key, and that is how they learn they are repeats.
func TestRepeatWithSameKeyAtOnce(t *testing.T) {
	const calls = 50
	won := uuid.Must(uuid.NewV7())

	tests := []struct {
		name string
		// before brings the player to the state the call starts from.
		before func(p *player)
		call   func(p *player) call
		// What the player holds after the fifty calls: what one call
		// leaves.
		cash, hold string
	}{
		{
			// A deposit locks no row before the insert, and its accounts
			// are there already: the unique key alone decides between
			// the fifty.
			name:   "fifty deposits with one key",
			before: func(p *player) { p.do(p.deposit("5", "another key")) },
			call:   func(p *player) call { return p.deposit("30", "one key") },
			cash:   "35", hold: "0",
		},
		{
			// 100 in cash: enough for the hold to be taken three times,
			// if the ledger were to allow that.
			name:   "fifty holds of one bet",
			before: func(p *player) { p.do(p.deposit("100", "hundred")) },
			call:   func(p *player) call { return p.hold(uuid.Must(uuid.NewV7()), "30") },
			cash:   "70", hold: "30",
		},
		{
			name: "fifty wins of one bet",
			before: func(p *player) {
				p.do(p.deposit("100", "hundred"))
				p.do(p.hold(won, "30"))
				// A second bet keeps money on hold for a second win.
				p.do(p.hold(uuid.Must(uuid.NewV7()), "30"))
			},
			call: func(p *player) call { return p.win(won, 1, "30", "45") },
			cash: "85", hold: "30",
		},
		{
			name: "fifty resettlements by one version",
			before: func(p *player) {
				p.do(p.deposit("100", "hundred"))
				p.do(p.hold(won, "30"))
				p.do(p.win(won, 1, "30", "45"))
			},
			call: func(p *player) call { return p.resettle(won, 2, "60") },
			cash: "130", hold: "0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPlayer(t, parallelConns)
			tt.before(p)
			before := p.rows()

			answers := count(atOnce(p.ctx, p.pool, times(calls, tt.call(p))))

			answers.wantNoFailures(t)
			if answers.made != 1 || answers.repeated != calls-1 {
				t.Errorf("%d calls made an operation and %d got one back as a repeat, want 1 and %d", answers.made, answers.repeated, calls-1)
			}
			if len(answers.ids) != 1 {
				t.Errorf("the calls returned %d different operations, want 1", len(answers.ids))
			}
			if after := p.rows(); after.operations != before.operations+1 {
				t.Errorf("the fifty calls added %d operations, want 1", after.operations-before.operations)
			}
			p.wantBalances(tt.cash, tt.hold, "0")
			p.wantInvariants()
		})
	}
}

// One key used at once for fifty different players: the calls lock nothing
// in common, so only the unique key stands between them. One deposit is
// made; the others find the key taken by another operation and are refused,
// without an error of the database and with their transactions intact.
func TestOneKeyForManyPlayersAtOnce(t *testing.T) {
	const players = 50
	first := newPlayer(t, parallelConns)

	// Every player has a deposit of 1 already, so that the accounts exist
	// and the calls below do not meet where an account is created.
	everyone := make([]*player, players)
	calls := make([]call, players)
	for i := range players {
		everyone[i] = first.another()
		everyone[i].do(everyone[i].deposit("1", fmt.Sprintf("own key %d", i)))
		calls[i] = everyone[i].deposit("10", "the same key")
	}
	operations, results := atOnce(first.ctx, first.pool, calls)

	answers := count(operations, results)
	answers.wantNoFailures(t)
	if answers.made != 1 || answers.refused[ErrKeyReused] != players-1 {
		t.Errorf("%d deposits were made and %d refused for the key, want 1 and %d", answers.made, answers.refused[ErrKeyReused], players-1)
	}
	for i, p := range everyone {
		want := "1"
		if results[i] == nil {
			want = "11"
		}
		p.wantBalances(want, "0", "0")
	}
	first.wantRows(players+1, 2*(players+1))
	first.wantInvariants()
}

// The money held for a bet leaves the hold once. A release, a loss and a
// win of one bet run at once, fifteen of each: one of the three kinds gets
// there first and makes its operation, its own repeats get that operation
// back, and the other kinds are refused. The hold account has the money of
// a second bet, so an empty account is not what stops them.
func TestHoldIsClosedOnceAtOnce(t *testing.T) {
	const each = 15
	p := newPlayer(t, parallelConns)
	betID := uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	p.do(p.hold(betID, "10"))
	p.do(p.hold(uuid.Must(uuid.NewV7()), "10"))

	var calls []call
	calls = append(calls, times(each, p.release(betID, "10"))...)
	calls = append(calls, times(each, p.lose(betID, 1, "10"))...)
	calls = append(calls, times(each, p.win(betID, 1, "10", "25"))...)
	answers := count(atOnce(p.ctx, p.pool, calls))

	answers.wantNoFailures(t)
	// A loss and a win share the key of version 1: when one of them is
	// first, the other is refused for the key, and the releases for the
	// closed hold. When a release is first, both are refused for the
	// closed hold.
	refused := answers.refused[ErrHoldClosed] + answers.refused[ErrKeyReused]
	if answers.made != 1 || answers.repeated != each-1 || refused != 2*each {
		t.Errorf("%d calls made an operation, %d repeated it and %d were refused (%v); want 1, %d and %d",
			answers.made, answers.repeated, refused, answers.refused, each-1, 2*each)
	}
	if len(answers.ids) != 1 {
		t.Errorf("the calls returned %d different operations, want 1", len(answers.ids))
	}

	var closing int
	err := p.pool.QueryRow(p.ctx,
		`SELECT count(*) FROM wallet.ledger_tx WHERE bet_id = $1 AND kind IN ('release', 'loss', 'win')`, betID,
	).Scan(&closing)
	if err != nil {
		t.Fatal(err)
	}
	if closing != 1 {
		t.Errorf("the bet has %d operations that closed its hold, want 1", closing)
	}
	// The stake of the bet left the hold once; the stake of the other bet
	// is still there.
	if got := p.balance(p.account(accountHold)); got.Cmp(amount(t, "10")) != 0 {
		t.Errorf("hold = %s, want 10", got)
	}
	p.wantInvariants()
}

// Resettlements of one bet by different versions at once: each reads what
// the bet has paid and moves the difference, so two of them must not read
// the same sum. Whatever order they end up in, the bet has paid exactly the
// payout of the one that came last.
func TestResettlementsAtOnceLeaveOnePayout(t *testing.T) {
	const versions = 40
	p := newPlayer(t, parallelConns)
	betID := uuid.Must(uuid.NewV7())
	p.do(p.deposit("1000", "thousand"))
	p.do(p.hold(betID, "10"))
	p.do(p.win(betID, 1, "10", "500"))

	// Version v asks for the payout v, from 2 to 41: all different, all
	// below what the cash holds.
	calls := make([]call, versions)
	payouts := make(map[string]bool)
	for i := range versions {
		version := int64(i + 2)
		payout := fmt.Sprint(version)
		calls[i] = p.resettle(betID, version, payout)
		payouts[payout] = true
	}
	answers := count(atOnce(p.ctx, p.pool, calls))

	answers.wantNoFailures(t)
	if answers.made != versions {
		t.Errorf("%d resettlements were made, want %d", answers.made, versions)
	}

	// 990 was in cash before the win.
	paid := p.balance(p.account(accountCash)).Sub(amount(t, "990"))
	if !payouts[paid.String()] {
		t.Errorf("the bet has paid %s, want the payout of one of the versions, a whole number from 2 to %d", paid, versions+1)
	}
	p.wantHouse(accountHouseBets, money.Amount{}.Sub(paid).Add(amount(t, "10")).String())
	p.wantInvariants()
}

// A hold debits the account a release credits. Fifty goroutines do both to
// one pair of accounts; the ledger locks the pair in the order of the ids,
// so no two of them wait for each other. Locked in the order of the
// transfer, they would: PostgreSQL finds the deadlock within a second and
// aborts one of the two with 40P01.
func TestHoldsAndReleasesDoNotDeadlock(t *testing.T) {
	const (
		goroutines = 50
		rounds     = 10
		// Half of the goroutines release: one bet of 1 for each release.
		releases = goroutines / 2 * rounds
	)
	p := newPlayer(t, parallelConns)
	// 1000 in cash, more than all the holds below take, and a held bet of
	// 1 for every release: nothing is refused whatever the order.
	p.do(p.deposit("1250", "top-up"))
	toRelease := make([]uuid.UUID, releases)
	err := pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
		for i := range toRelease {
			toRelease[i] = uuid.Must(uuid.NewV7())
			if _, err := p.hold(toRelease[i], "1")(tx); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("hold the bets to release: %v", err)
	}

	// The first failure stops everybody: it cancels the context the other
	// goroutines wait for their locks under. Left to themselves they
	// would fall into one deadlock after another, a second each.
	ctx, stop := context.WithCancel(p.ctx)
	defer stop()
	working := *p
	working.ctx = ctx

	var once sync.Once
	var failure error
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Go(func() {
			<-start
			for round := range rounds {
				c := working.hold(uuid.Must(uuid.NewV7()), "1")
				if i%2 == 1 {
					c = working.release(toRelease[i/2*rounds+round], "1")
				}
				if _, err := commit(ctx, p.pool, c); err != nil {
					once.Do(func() {
						failure = err
						stop()
					})
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()

	if failure != nil {
		var pgErr *pgconn.PgError
		if errors.As(failure, &pgErr) && pgErr.Code == deadlockDetected {
			t.Fatalf("deadlock: %v", failure)
		}
		t.Fatal(failure)
	}

	// As many holds as releases: the balances are back where they were.
	p.wantBalances("1000", "250", "0")
	// The deposit, the bets held to be released, then a hold or a release
	// from every goroutine in every round.
	p.wantRows(1+releases+goroutines*rounds, 2*(1+releases+goroutines*rounds))
	p.wantInvariants()
}
