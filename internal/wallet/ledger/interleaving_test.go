package ledger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The tests of concurrency_test.go start many calls at once and count the
// answers: which call gets where first is left to chance. The tests here put
// two calls in a fixed order instead. The first call has been answered and
// its transaction is still open; the second call is made beside it. Then the
// first transaction commits, or is rolled back, and the second call must
// answer for the ledger as it is after that, not as it was when the call
// started.

// lockWaitTimeout is how long a test waits for a call to return or to start
// waiting for a lock.
const lockWaitTimeout = 20 * time.Second

// pendingCall is a call of the ledger in a transaction of its own, made in a
// goroutine beside the test.
type pendingCall struct {
	tx pgx.Tx
	// serverPID is the session of PostgreSQL the transaction runs in.
	serverPID uint32
	// ctx is the context of the call and of its transaction; cancel cuts
	// the call off.
	ctx    context.Context
	cancel context.CancelFunc

	// done is closed when the ledger has answered; op and err are the
	// answer.
	done chan struct{}
	op   Operation
	err  error
}

// startCall opens a transaction and makes the call in it, in a goroutine.
// The call works under a context of its own, so the test can cut it off
// without touching anything else; makeCall gets the player with that
// context.
//
// When the test ends the call is cut off if it still waits, and the
// transaction is rolled back unless the test has ended it: the pool can
// close only with every connection back.
func startCall(t *testing.T, p *player, makeCall func(p *player) call) *pendingCall {
	t.Helper()
	ctx, cancel := context.WithCancel(p.ctx)
	caller := *p
	caller.ctx = ctx

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		cancel()
		t.Fatalf("begin: %v", err)
	}
	pending := &pendingCall{tx: tx, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	// The session is asked from inside the transaction: through PgBouncer
	// the process number the driver got when it connected is the key
	// PgBouncer gives its clients for a cancel request, and the server
	// connection is the client's only until the transaction ends.
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pending.serverPID); err != nil {
		cancel()
		_ = tx.Rollback(context.Background())
		t.Fatalf("the session of the call: %v", err)
	}
	c := makeCall(&caller)
	go func() {
		defer close(pending.done)
		pending.op, pending.err = c(tx)
	}()

	t.Cleanup(func() {
		cancel()
		<-pending.done
		// Does nothing after a commit or a rollback. A connection the
		// cancelled context has closed is dropped by the pool.
		_ = tx.Rollback(context.Background())
	})
	return pending
}

// answer waits for the ledger to answer the call and returns the answer. The
// transaction of the call stays open.
func (c *pendingCall) answer(t *testing.T) (Operation, error) {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(lockWaitTimeout):
		t.Fatalf("the call has not returned after %s", lockWaitTimeout)
	}
	return c.op, c.err
}

// waitsForLock reports how the call goes on: true once a session of the
// database of the test waits for a lock, false when the call has returned
// without waiting. Nothing else runs in that database, so a session that
// waits is the one of the call.
func (c *pendingCall) waitsForLock(t *testing.T, p *player) bool {
	t.Helper()
	deadline := time.Now().Add(lockWaitTimeout)
	for {
		select {
		case <-c.done:
			return false
		default:
		}
		if lockWaiters(t, p) > 0 {
			return true
		}
		if time.Now().After(deadline) {
			t.Fatalf("the call has neither returned nor started to wait for a lock after %s", lockWaitTimeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// lockWaiters returns how many sessions of the database of the test wait
// for a lock another transaction holds: a locked row, or a row of a unique
// index that is inserted and not committed yet.
func lockWaiters(t *testing.T, p *player) int {
	t.Helper()
	var waiting int
	err := p.pool.QueryRow(p.ctx,
		`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`,
	).Scan(&waiting)
	if err != nil {
		t.Fatalf("count the sessions that wait for a lock: %v", err)
	}
	return waiting
}

// end waits for the answer and ends the transaction of the call. It commits
// after an accepted call and after a refusal alike: a refusal must leave the
// transaction usable. After any other error it rolls back.
func (c *pendingCall) end(t *testing.T) (Operation, error) {
	t.Helper()
	op, err := c.answer(t)
	if err != nil && !isRefusal(err) {
		_ = c.tx.Rollback(c.ctx)
		return op, err
	}
	if commitErr := c.tx.Commit(c.ctx); commitErr != nil {
		t.Fatalf("commit after the answer %v: %v", err, commitErr)
	}
	return op, err
}

// behindAnswer is what the second call of a behindCase must get, and what
// the player holds once both transactions have ended.
type behindAnswer struct {
	// refusal is the ledger's error; nil: the call is accepted.
	refusal error
	// repeated: the call gets the first call's operation back.
	repeated         bool
	cash, hold, debt string
}

// behindCase is two calls about the same money or the same key, the second
// made while the first's transaction is still open.
type behindCase struct {
	name   string
	before func(p *player)
	first  func(p *player) call
	second func(p *player) call
	// free: the second call needs no lock the first one holds and answers
	// while the first transaction is still open.
	free bool
	// What the second call gets when the first transaction commits, and
	// when it is rolled back.
	afterCommit, afterRollback behindAnswer
}

// Two calls about the same money or the same key, the second made while the
// first's transaction is still open. Every case runs twice: the first
// transaction commits, and it is rolled back. A call whose first attempt was
// rolled back must be a new operation; a call behind a committed one must
// answer as a repeat or with the refusal the committed operation calls for.
func TestLockAccounts_behindUncommitted(t *testing.T) {
	bet, other, spare := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	// 100 in cash, and a hold account that exists: a call that has to wait
	// then waits for the rows of the accounts, not for an account another
	// transaction is still creating.
	funded := func(p *player) {
		p.do(p.deposit("101", "hundred and one"))
		p.do(p.hold(spare, "1"))
	}
	// 80 in cash and two bets of 10 on hold: the hold account keeps the
	// money of the second bet whatever becomes of the first.
	held := func(p *player) {
		p.do(p.deposit("100", "hundred"))
		p.do(p.hold(bet, "10"))
		p.do(p.hold(other, "10"))
	}
	// The first bet has won 25: 105 in cash, 10 on hold.
	won := func(p *player) {
		held(p)
		p.do(p.win(bet, 1, "10", "25"))
	}

	// The first bet has won 25 and the winnings are spent: all the cash,
	// 115, is held for the second bet.
	spent := func(p *player) {
		p.do(p.deposit("100", "hundred"))
		p.do(p.hold(bet, "10"))
		p.do(p.win(bet, 1, "10", "25"))
		p.do(p.hold(other, "115"))
	}

	tests := []behindCase{
		{
			name:          "the same deposit",
			before:        func(p *player) { p.do(p.deposit("5", "another key")) },
			first:         func(p *player) call { return p.deposit("30", "one key") },
			second:        func(p *player) call { return p.deposit("30", "one key") },
			afterCommit:   behindAnswer{repeated: true, cash: "35", hold: "0", debt: "0"},
			afterRollback: behindAnswer{cash: "35", hold: "0", debt: "0"},
		},
		{
			name:          "a deposit with the key of the first and another amount",
			before:        func(p *player) { p.do(p.deposit("5", "another key")) },
			first:         func(p *player) call { return p.deposit("30", "one key") },
			second:        func(p *player) call { return p.deposit("31", "one key") },
			afterCommit:   behindAnswer{refusal: ErrKeyReused, cash: "35", hold: "0", debt: "0"},
			afterRollback: behindAnswer{cash: "36", hold: "0", debt: "0"},
		},
		{
			name:          "the same hold",
			before:        funded,
			first:         func(p *player) call { return p.hold(bet, "30") },
			second:        func(p *player) call { return p.hold(bet, "30") },
			afterCommit:   behindAnswer{repeated: true, cash: "70", hold: "31", debt: "0"},
			afterRollback: behindAnswer{cash: "70", hold: "31", debt: "0"},
		},
		{
			name:          "a hold of all the cash behind a hold of all the cash",
			before:        funded,
			first:         func(p *player) call { return p.hold(bet, "100") },
			second:        func(p *player) call { return p.hold(other, "100") },
			afterCommit:   behindAnswer{refusal: ErrInsufficientFunds, cash: "0", hold: "101", debt: "0"},
			afterRollback: behindAnswer{cash: "0", hold: "101", debt: "0"},
		},
		{
			// The hold account does not exist yet: the first call creates
			// it, and the second waits for that row to be committed.
			name:          "a hold behind the hold that opens the hold account",
			before:        func(p *player) { p.do(p.deposit("100", "hundred")) },
			first:         func(p *player) call { return p.hold(bet, "30") },
			second:        func(p *player) call { return p.hold(other, "30") },
			afterCommit:   behindAnswer{cash: "40", hold: "60", debt: "0"},
			afterRollback: behindAnswer{cash: "70", hold: "30", debt: "0"},
		},
		{
			name:          "a hold behind a deposit",
			before:        func(p *player) { p.do(p.deposit("6", "six")); p.do(p.hold(spare, "1")) },
			first:         func(p *player) call { return p.deposit("100", "hundred") },
			second:        func(p *player) call { return p.hold(bet, "50") },
			afterCommit:   behindAnswer{cash: "55", hold: "51", debt: "0"},
			afterRollback: behindAnswer{refusal: ErrInsufficientFunds, cash: "5", hold: "1", debt: "0"},
		},
		{
			name:          "a deposit behind a hold",
			before:        funded,
			first:         func(p *player) call { return p.hold(bet, "30") },
			second:        func(p *player) call { return p.deposit("10", "ten") },
			afterCommit:   behindAnswer{cash: "80", hold: "31", debt: "0"},
			afterRollback: behindAnswer{cash: "110", hold: "1", debt: "0"},
		},
		{
			name:          "the same release",
			before:        held,
			first:         func(p *player) call { return p.release(bet, "10") },
			second:        func(p *player) call { return p.release(bet, "10") },
			afterCommit:   behindAnswer{repeated: true, cash: "90", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "90", hold: "10", debt: "0"},
		},
		{
			name:          "a loss behind a release",
			before:        held,
			first:         func(p *player) call { return p.release(bet, "10") },
			second:        func(p *player) call { return p.lose(bet, 1, "10") },
			afterCommit:   behindAnswer{refusal: ErrHoldClosed, cash: "90", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "80", hold: "10", debt: "0"},
		},
		{
			name:          "a release behind a win",
			before:        held,
			first:         func(p *player) call { return p.win(bet, 1, "10", "25") },
			second:        func(p *player) call { return p.release(bet, "10") },
			afterCommit:   behindAnswer{refusal: ErrHoldClosed, cash: "105", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "90", hold: "10", debt: "0"},
		},
		{
			name:          "the same loss",
			before:        held,
			first:         func(p *player) call { return p.lose(bet, 1, "10") },
			second:        func(p *player) call { return p.lose(bet, 1, "10") },
			afterCommit:   behindAnswer{repeated: true, cash: "80", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "80", hold: "10", debt: "0"},
		},
		{
			name:          "a win behind a loss by the same version",
			before:        held,
			first:         func(p *player) call { return p.lose(bet, 1, "10") },
			second:        func(p *player) call { return p.win(bet, 1, "10", "25") },
			afterCommit:   behindAnswer{refusal: ErrKeyReused, cash: "80", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "105", hold: "10", debt: "0"},
		},
		{
			// Another key, so only the index that lets a bet leave the
			// hold once stands between the two.
			name:          "a win behind a loss by a newer version",
			before:        held,
			first:         func(p *player) call { return p.lose(bet, 1, "10") },
			second:        func(p *player) call { return p.win(bet, 2, "10", "25") },
			afterCommit:   behindAnswer{refusal: ErrHoldClosed, cash: "80", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "105", hold: "10", debt: "0"},
		},
		{
			name:          "the same win",
			before:        held,
			first:         func(p *player) call { return p.win(bet, 1, "10", "25") },
			second:        func(p *player) call { return p.win(bet, 1, "10", "25") },
			afterCommit:   behindAnswer{repeated: true, cash: "105", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "105", hold: "10", debt: "0"},
		},
		{
			name:          "a win by the same version with another payout",
			before:        held,
			first:         func(p *player) call { return p.win(bet, 1, "10", "25") },
			second:        func(p *player) call { return p.win(bet, 1, "10", "30") },
			afterCommit:   behindAnswer{refusal: ErrKeyReused, cash: "105", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "110", hold: "10", debt: "0"},
		},
		{
			// The resettlement waits for the cash the win has locked, and
			// then reads what the win paid.
			name:          "a resettlement behind the win it corrects",
			before:        held,
			first:         func(p *player) call { return p.win(bet, 1, "10", "25") },
			second:        func(p *player) call { return p.resettle(bet, 2, "40") },
			afterCommit:   behindAnswer{cash: "120", hold: "10", debt: "0"},
			afterRollback: behindAnswer{refusal: ErrNotSettled, cash: "80", hold: "20", debt: "0"},
		},
		{
			// Every operation locks the player's cash and hold: the
			// resettlement waits for the loss it corrects, and then reads
			// it.
			name:          "a resettlement behind the loss it corrects",
			before:        held,
			first:         func(p *player) call { return p.lose(bet, 1, "10") },
			second:        func(p *player) call { return p.resettle(bet, 2, "5") },
			afterCommit:   behindAnswer{cash: "85", hold: "10", debt: "0"},
			afterRollback: behindAnswer{refusal: ErrNotSettled, cash: "80", hold: "20", debt: "0"},
		},
		{
			// A loss moves only the hold and a deposit only the cash, and
			// each still locks both: the balance is the two, and two
			// operations that read one version of it would give two
			// BalanceChanged of one version.
			name:          "a deposit behind a loss",
			before:        held,
			first:         func(p *player) call { return p.lose(bet, 1, "10") },
			second:        func(p *player) call { return p.deposit("10", "late") },
			afterCommit:   behindAnswer{cash: "90", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "90", hold: "20", debt: "0"},
		},
		{
			name:          "a loss behind a deposit",
			before:        held,
			first:         func(p *player) call { return p.deposit("10", "late") },
			second:        func(p *player) call { return p.lose(bet, 1, "10") },
			afterCommit:   behindAnswer{cash: "90", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "80", hold: "10", debt: "0"},
		},
		{
			name:          "the same resettlement",
			before:        won,
			first:         func(p *player) call { return p.resettle(bet, 2, "40") },
			second:        func(p *player) call { return p.resettle(bet, 2, "40") },
			afterCommit:   behindAnswer{repeated: true, cash: "120", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "120", hold: "10", debt: "0"},
		},
		{
			// A repeat of a resettlement is known by the bet and the
			// version alone: the second payout moves nothing.
			name:          "a resettlement by the same version with another payout",
			before:        won,
			first:         func(p *player) call { return p.resettle(bet, 2, "40") },
			second:        func(p *player) call { return p.resettle(bet, 2, "60") },
			afterCommit:   behindAnswer{repeated: true, cash: "120", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "140", hold: "10", debt: "0"},
		},
		{
			// The second must move the difference to what the first has
			// paid, 60 - 40, and not to what was paid when it started.
			name:          "a resettlement behind another one, by a newer version",
			before:        won,
			first:         func(p *player) call { return p.resettle(bet, 2, "40") },
			second:        func(p *player) call { return p.resettle(bet, 3, "60") },
			afterCommit:   behindAnswer{cash: "140", hold: "10", debt: "0"},
			afterRollback: behindAnswer{cash: "140", hold: "10", debt: "0"},
		},
		{
			// The winnings are being spent while they are taken back: the
			// cash the resettlement finds decides how much becomes debt.
			name: "a resettlement down behind a hold of all the cash",
			before: func(p *player) {
				p.do(p.deposit("100", "hundred"))
				p.do(p.hold(bet, "10"))
				p.do(p.win(bet, 1, "10", "25"))
			},
			first:         func(p *player) call { return p.hold(other, "115") },
			second:        func(p *player) call { return p.resettle(bet, 2, "0") },
			afterCommit:   behindAnswer{cash: "0", hold: "115", debt: "-25"},
			afterRollback: behindAnswer{cash: "90", hold: "0", debt: "0"},
		},
		{
			// Money comes in while the winnings are taken back. The debt is
			// worked out under the lock of the cash, so it is what the cash
			// does not hold with the deposit in it: 25 less the 10.
			name:          "a resettlement down into debt behind a deposit",
			before:        spent,
			first:         func(p *player) call { return p.deposit("10", "late") },
			second:        func(p *player) call { return p.resettle(bet, 2, "0") },
			afterCommit:   behindAnswer{cash: "0", hold: "115", debt: "-15"},
			afterRollback: behindAnswer{cash: "0", hold: "115", debt: "-25"},
		},
		{
			// The other way round: the deposit waits for the resettlement
			// that found the cash empty. It goes to the cash whole, and the
			// debt stays: nothing pays a debt off by itself.
			name:          "a deposit behind a resettlement down into debt",
			before:        spent,
			first:         func(p *player) call { return p.resettle(bet, 2, "0") },
			second:        func(p *player) call { return p.deposit("10", "late") },
			afterCommit:   behindAnswer{cash: "10", hold: "115", debt: "-25"},
			afterRollback: behindAnswer{cash: "10", hold: "115", debt: "0"},
		},
	}

	ends := []struct {
		name   string
		commit bool
	}{
		{name: "the first commits", commit: true},
		{name: "the first is rolled back", commit: false},
	}

	for _, tt := range tests {
		for _, how := range ends {
			t.Run(tt.name+"/"+how.name, func(t *testing.T) {
				runBehind(t, tt, how.commit)
			})
		}
	}
}

// runBehind makes the case's first call, then its second beside the open
// first transaction, ends the first by commit or rollback, and checks what
// the second answered and what the ledger holds.
func runBehind(t *testing.T, tt behindCase, commit bool) {
	t.Helper()
	// The two transactions, the session that watches them and one more
	// for the checks.
	p := newPlayer(t, 4)
	tt.before(p)
	before := p.rows()
	want := tt.afterRollback
	if commit {
		want = tt.afterCommit
	}

	first := startCall(t, p, tt.first)
	firstOp, err := first.answer(t)
	if err != nil {
		t.Fatalf("the first call: %v", err)
	}
	if firstOp.Repeated {
		t.Fatal("the first call is reported as a repeat")
	}

	second := startCall(t, p, tt.second)
	if waits := second.waitsForLock(t, p); waits == tt.free {
		t.Errorf("the second call waits for the first transaction: %v, want %v", waits, !tt.free)
	}

	made := before.operations
	if commit {
		if err := first.tx.Commit(first.ctx); err != nil {
			t.Fatalf("commit the first transaction: %v", err)
		}
		made++
	} else if err := first.tx.Rollback(first.ctx); err != nil {
		t.Fatalf("roll the first transaction back: %v", err)
	}

	got, err := second.end(t)
	if madeOwn := checkSecond(t, want, firstOp, got, err); madeOwn {
		made++
	}

	if after := p.rows(); after.operations != made {
		t.Errorf("the ledger holds %d operations, want %d", after.operations, made)
	}
	p.wantBalances(want.cash, want.hold, want.debt)
	p.wantInvariants()
}

// checkSecond checks the second call's answer against want. madeOwn tells
// whether the call was to make an operation of its own.
func checkSecond(t *testing.T, want behindAnswer, firstOp, got Operation, err error) (madeOwn bool) {
	t.Helper()
	switch {
	case want.refusal != nil:
		if !errors.Is(err, want.refusal) {
			t.Errorf("the second call: error = %v, want %v", err, want.refusal)
		}
	case err != nil:
		t.Errorf("the second call: %v, want it accepted", err)
	case want.repeated:
		if !got.Repeated || got.ID != firstOp.ID {
			t.Errorf("the second call returned %+v, want the operation %s of the first call as a repeat", got, firstOp.ID)
		}
	default:
		if got.Repeated || got.ID.UUID == uuid.Nil || got.ID == firstOp.ID {
			t.Errorf("the second call returned %+v, want an operation of its own", got)
		}
		return true
	}
	return false
}
