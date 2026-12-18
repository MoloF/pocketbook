package ledger

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// A call of the ledger that does not reach its commit must leave nothing
// behind: no operation, no entry, no account, no changed balance and no lock
// that keeps the next call waiting. The ledger works in the transaction of
// its caller, so this is the database's doing; the tests here make sure the
// ledger does nothing that would get in its way, for every operation and for
// every way a call can be cut short.

// accountsIn counts the rows of wallet.accounts.
func accountsIn(t *testing.T, p *player) int {
	t.Helper()
	var accounts int
	if err := p.pool.QueryRow(p.ctx, `SELECT count(*) FROM wallet.accounts`).Scan(&accounts); err != nil {
		t.Fatalf("count the accounts: %v", err)
	}
	return accounts
}

// cutConnection ends the session of the call on the server, as a failed
// network or a restarted database would, and waits until the session is
// gone.
func cutConnection(t *testing.T, p *player, c *pendingCall) {
	t.Helper()
	pid := c.serverPID
	if _, err := p.pool.Exec(p.ctx, `SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatalf("cut the connection of the call: %v", err)
	}
	deadline := time.Now().Add(lockWaitTimeout)
	for {
		var alive bool
		err := p.pool.QueryRow(p.ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)`, pid).Scan(&alive)
		if err != nil {
			t.Fatalf("look for the session of the call: %v", err)
		}
		if !alive {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the session of the call is still there %s after it was cut", lockWaitTimeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitForIdleDatabase waits until no other session of the database of the
// test is inside a transaction or waits for a lock: what a call that was cut
// short held on the server is released by then.
func waitForIdleDatabase(t *testing.T, p *player) {
	t.Helper()
	deadline := time.Now().Add(lockWaitTimeout)
	for {
		var busy int
		err := p.pool.QueryRow(p.ctx,
			`SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'`,
		).Scan(&busy)
		if err != nil {
			t.Fatalf("count the sessions that are not idle: %v", err)
		}
		if busy == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions are still inside a transaction %s after the call was cut short", busy, lockWaitTimeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// snapshot is what a test compares the ledger with after a call that must
// have left nothing.
type snapshot struct {
	rows             rowCounts
	accounts         int
	cash, hold, debt string
}

func takeSnapshot(t *testing.T, p *player) snapshot {
	t.Helper()
	return snapshot{
		rows:     p.rows(),
		accounts: accountsIn(t, p),
		cash:     p.balance(p.account(accountCash)).String(),
		hold:     p.balance(p.account(accountHold)).String(),
		debt:     p.balance(p.account(accountDebt)).String(),
	}
}

// The six operations, each from the state it needs, with what the player
// holds once the operation is made. Both tests below make each of them.
type interruptedOperation struct {
	name   string
	before func(p *player)
	call   func(p *player) call
	// What the player holds after the call was made for good.
	cash, hold, debt string
}

func interruptedOperations(bet, won uuid.UUID) []interruptedOperation {
	// 105 in cash and 10 on hold: one bet is held, another has won 25.
	state := func(p *player) {
		p.do(p.deposit("100", "hundred"))
		p.do(p.hold(bet, "10"))
		p.do(p.hold(won, "10"))
		p.do(p.win(won, 1, "10", "25"))
	}
	return []interruptedOperation{
		{name: "Deposit", before: state, call: func(p *player) call { return p.deposit("5", "five") }, cash: "110", hold: "10", debt: "0"},
		{name: "Reserve", before: state, call: func(p *player) call { return p.hold(uuid.MustParse("0e000000-0000-4000-8000-000000000001"), "5") }, cash: "100", hold: "15", debt: "0"},
		{name: "Release", before: state, call: func(p *player) call { return p.release(bet, "10") }, cash: "115", hold: "0", debt: "0"},
		{name: "Lose", before: state, call: func(p *player) call { return p.lose(bet, 1, "10") }, cash: "105", hold: "0", debt: "0"},
		{name: "Win", before: state, call: func(p *player) call { return p.win(bet, 1, "10", "30") }, cash: "135", hold: "0", debt: "0"},
		{name: "Resettle up", before: state, call: func(p *player) call { return p.resettle(won, 2, "40") }, cash: "120", hold: "10", debt: "0"},
		{
			// The cash is held for a third bet, so the resettlement opens
			// the debt account: a row of wallet.accounts that must go
			// with the call when the call does not commit.
			name: "Resettle into debt",
			before: func(p *player) {
				state(p)
				p.do(p.hold(uuid.MustParse("0e000000-0000-4000-8000-000000000002"), "105"))
			},
			call: func(p *player) call { return p.resettle(won, 2, "0") },
			cash: "0", hold: "115", debt: "-25",
		},
	}
}

// The ledger has answered the call, and the transaction then ends without a
// commit: it is rolled back, its connection is cut, or its context is
// cancelled before the commit. Nothing of the call stays, and the same call
// made again is a new operation, not a repeat of the one that never was.
func TestOperation_notCommitted(t *testing.T) {
	bet, won := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	ways := []struct {
		name string
		// end ends the transaction of the answered call without a commit.
		end func(t *testing.T, p *player, c *pendingCall)
	}{
		{
			name: "rolled back",
			end: func(t *testing.T, _ *player, c *pendingCall) {
				if err := c.tx.Rollback(c.ctx); err != nil {
					t.Fatalf("roll back: %v", err)
				}
			},
		},
		{
			name: "the connection is cut before the commit",
			end: func(t *testing.T, p *player, c *pendingCall) {
				cutConnection(t, p, c)
				if err := c.tx.Commit(c.ctx); err == nil {
					t.Fatal("the commit on a cut connection succeeded")
				}
			},
		},
		{
			name: "the context is cancelled before the commit",
			end: func(t *testing.T, _ *player, c *pendingCall) {
				c.cancel()
				if err := c.tx.Commit(c.ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("the commit under a cancelled context: error = %v, want context.Canceled", err)
				}
			},
		},
	}

	for _, op := range interruptedOperations(bet, won) {
		for _, way := range ways {
			t.Run(op.name+"/"+way.name, func(t *testing.T) {
				p := newPlayer(t, 3)
				op.before(p)
				before := takeSnapshot(t, p)

				cut := startCall(t, p, op.call)
				lost, err := cut.answer(t)
				if err != nil {
					t.Fatalf("the call: %v", err)
				}
				way.end(t, p, cut)
				waitForIdleDatabase(t, p)

				if after := takeSnapshot(t, p); after != before {
					t.Errorf("the call that did not commit left %+v, want %+v as before it", after, before)
				}
				p.wantInvariants()

				// The same call again, with the same key: the first one
				// never happened, so this is the operation.
				first := p.do(op.call(p))
				if first.ID == lost.ID {
					t.Errorf("the call returned the operation %s of the transaction that did not commit", lost.ID)
				}
				p.repeated(op.call(p), first)
				p.wantBalances(op.cash, op.hold, op.debt)
				p.wantInvariants()
			})
		}
	}
}

// The call is cut while it is in the middle of its work: it waits for a row
// another transaction has locked, and some of the calls have written their
// operation by then. Its context is cancelled, or its connection is cut on
// the server. The call returns an error that is not a refusal, nothing of it
// stays, no session is left waiting, and the same call goes through when it
// is made again.
func TestLockAccounts_cutWhileWaiting(t *testing.T) {
	bet, won := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	ways := []struct {
		name string
		cut  func(t *testing.T, p *player, c *pendingCall)
		// check looks at the error the cut call returned.
		check func(t *testing.T, err error)
	}{
		{
			name: "the context is cancelled",
			cut:  func(_ *testing.T, _ *player, c *pendingCall) { c.cancel() },
			check: func(t *testing.T, err error) {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("error = %v, want it to wrap context.Canceled", err)
				}
			},
		},
		{
			name:  "the connection is cut",
			cut:   cutConnection,
			check: func(*testing.T, error) {},
		},
	}

	for _, op := range interruptedOperations(bet, won) {
		for _, way := range ways {
			t.Run(op.name+"/"+way.name, func(t *testing.T) {
				// The transaction that holds the locks, the call, the
				// session that watches and one for the checks.
				p := newPlayer(t, 4)
				op.before(p)
				before := takeSnapshot(t, p)

				// Another transaction keeps every account of the player
				// locked, with the lock an operation takes.
				blocker, err := p.pool.Begin(p.ctx)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				// Does nothing after the rollback below.
				t.Cleanup(func() { _ = blocker.Rollback(context.Background()) })
				_, err = blocker.Exec(p.ctx, `SELECT id FROM wallet.accounts WHERE owner_id = $1 FOR NO KEY UPDATE`, p.playerID.UUID)
				if err != nil {
					t.Fatalf("lock the accounts of the player: %v", err)
				}

				cut := startCall(t, p, op.call)
				if !cut.waitsForLock(t, p) {
					_, err := cut.answer(t)
					t.Fatalf("the call returned (%v) while the accounts of the player were locked, want it to wait", err)
				}
				way.cut(t, p, cut)

				_, err = cut.answer(t)
				if err == nil || isRefusal(err) {
					t.Errorf("the cut call returned %v, want an error that is not a refusal", err)
				}
				way.check(t, err)
				// The transaction of a failed call can only be rolled
				// back; on a dead connection even that fails, and the
				// server has rolled it back itself.
				_ = cut.tx.Rollback(context.Background())

				if err := blocker.Rollback(p.ctx); err != nil {
					t.Fatalf("roll back the transaction that kept the accounts locked: %v", err)
				}
				waitForIdleDatabase(t, p)

				if after := takeSnapshot(t, p); after != before {
					t.Errorf("the cut call left %+v, want %+v as before it", after, before)
				}
				p.wantInvariants()

				p.do(op.call(p))
				p.wantBalances(op.cash, op.hold, op.debt)
				p.wantInvariants()
			})
		}
	}
}

// The rule the project stands on: money is neither lost nor doubled whatever
// fails. Several players deposit, hold, win and get resettled, and every
// call is given too little time at random: its context runs out before the
// call, in the middle of it or during its commit, where the caller cannot
// know whether the commit went through. The caller does what a caller does:
// it makes the same call again until it is answered. In the end every
// operation is in the ledger exactly once.
func TestOperation_retriedAfterCuts(t *testing.T) {
	const (
		players = 6
		cycles  = 15
		// maxTime is the longest time a call may get before it is cut: about
		// what a call takes, so that the cut falls anywhere in it.
		maxTime = 12 * time.Millisecond
		// patience is how many times a call is cut before it is given all
		// the time it needs.
		patience = 30
	)
	seed := uint64(time.Now().UnixNano())
	first := newPlayer(t, 2*players)

	var cuts, repeats atomic.Int64
	var mu sync.Mutex
	var failures []error
	everyone := make([]*player, players)

	var wg sync.WaitGroup
	for i := range players {
		p := first.another().in(sequenceCurrencies[i%len(sequenceCurrencies)])
		everyone[i] = p
		random := rand.New(rand.NewPCG(seed, uint64(i)))
		wg.Go(func() {
			for range cycles {
				bet, key := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()).String()
				// A cycle leaves the player 5 richer: 10 comes in, is
				// held, wins 15, and the win is corrected to 5.
				steps := []func(p *player) call{
					func(p *player) call { return p.deposit("10", key) },
					func(p *player) call { return p.hold(bet, "10") },
					func(p *player) call { return p.win(bet, 1, "10", "15") },
					func(p *player) call { return p.resettle(bet, 2, "5") },
				}
				for _, step := range steps {
					cut, repeated, err := retryCut(p, random, step, maxTime, patience)
					cuts.Add(cut)
					if repeated {
						// An attempt that was cut had committed.
						repeats.Add(1)
					}
					if err != nil {
						mu.Lock()
						failures = append(failures, err)
						mu.Unlock()
						return
					}
				}
			}
		})
	}
	wg.Wait()

	if len(failures) != 0 {
		t.Fatalf("seed %d: %d players stopped, the first with: %v", seed, len(failures), failures[0])
	}
	if cuts.Load() == 0 {
		t.Errorf("seed %d: no call was cut: the test proved nothing", seed)
	}
	t.Logf("seed %d: %d attempts were cut, %d of them had committed all the same", seed, cuts.Load(), repeats.Load())

	for i, p := range everyone {
		p.with(t).wantBalances("75", "0", "0")
		if t.Failed() {
			t.Fatalf("seed %d: the balances of player %d are wrong after %d cycles of +5", seed, i, cycles)
		}
	}
	// Four operations a cycle: two entries each, and four for the win.
	first.wantRows(players*cycles*4, players*cycles*10)
	first.wantInvariants()
}

// retryCut makes the call again until it is answered, as a caller whose
// call was cut does. Each attempt gets a random time below maxTime, and all
// it needs once patience attempts were cut. It returns how many attempts
// were cut and whether the answer was a repeat; err is a refusal or the end
// of the test's context, which no retry mends.
func retryCut(p *player, random *rand.Rand, step func(p *player) call, maxTime time.Duration, patience int) (cuts int64, repeated bool, err error) {
	for attempt := 1; ; attempt++ {
		allowed := time.Duration(random.Int64N(int64(maxTime)))
		if attempt > patience {
			allowed = testTimeout
		}
		ctx, cancel := context.WithTimeout(p.ctx, allowed)
		caller := *p
		caller.ctx = ctx
		op, err := commit(ctx, p.pool, step(&caller))
		cancel()

		if err == nil {
			return cuts, op.Repeated, nil
		}
		if isRefusal(err) || p.ctx.Err() != nil {
			return cuts, false, err
		}
		cuts++
	}
}
