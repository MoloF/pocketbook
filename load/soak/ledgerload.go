package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The load on the ledger. No request reaches the ledger through the service
// yet, so the harness calls it itself, the way the service will: one
// operation in one transaction, on the database of the stand, under the role
// of the service. The service meanwhile checks the invariants of the same
// tables.
//
// The operations follow the life of a bet. Players get deposits, in three
// currencies. A deposit pays for holds; a held bet is released, lost or won;
// a settled bet is resettled to another payout, again and again. All six
// operations of the ledger run, and a resettlement that takes back more than
// the player has left puts the rest on the debt account.

const (
	// ledgerWorkers is how many operations run at once, and the size of the
	// pool of the harness. When all are busy an operation that is due is
	// not started, and the run then misses its rate budget: a slow database
	// gets a gap in the load, not a queue that hides it.
	ledgerWorkers = 16
	// ledgerPlayers is how many players the operations are spread over.
	ledgerPlayers = 100
	// ledgerKept is the most deposits and the most settled bets the load
	// keeps to pick its next operation from. Kept without a limit the two
	// lists were a third of what the heap of the harness grew by in a run,
	// by the heap profiles of one, and the budget on the memory of the
	// harness is there to show a relay or a consumer that keeps something
	// for every event. Both lists are full within the first minute of a
	// soak.
	ledgerKept = 512
)

// The names of the six operations in the report: the kinds the ledger
// stores.
const (
	opDeposit      = "deposit"
	opHold         = "hold"
	opRelease      = "release"
	opLoss         = "loss"
	opWin          = "win"
	opResettlement = "resettlement"
)

var (
	ledgerCurrencies = []string{"USD", "EUR", "USDT"}
	// A deposit covers a few stakes and not always the next one: some holds
	// are refused for insufficient funds, as they are in life. A payout is
	// above or below its stake, and zero when a resettlement turns a win
	// into a loss; by then the player may have spent it, and owes it.
	ledgerDeposits = amounts("5", "20")
	ledgerStakes   = amounts("1", "2.5", "10")
	ledgerPayouts  = amounts("0", "1.5", "7.25", "20")
)

// amounts parses the sums written in this file.
func amounts(values ...string) []money.Amount {
	parsed := make([]money.Amount, len(values))
	for i, value := range values {
		amount, err := money.Parse(value)
		if err != nil {
			panic(err) // a constant above is not an amount
		}
		parsed[i] = amount
	}
	return parsed
}

// wallet is a player in one currency: the owner of one cash balance.
type wallet struct {
	brandID  uuid.UUID
	playerID uuid.UUID
	currency string
}

// bet is a bet as the load remembers it between two of its operations.
type bet struct {
	wallet wallet
	id     uuid.UUID
	stake  money.Amount
	// version is the version of the result the bet was last settled by;
	// zero while it is only held.
	version int64
}

// ledgerJob is one operation that is due.
type ledgerJob struct {
	kind string
	bet  bet
	// amount is the sum of a deposit and the payout of a win and of a
	// resettlement.
	amount money.Amount
}

// ledgerResult is what the operations of one run came to.
type ledgerResult struct {
	// Accepted counts the operations the ledger made, by their kind.
	Accepted map[string]int
	// Refused counts the holds answered with "insufficient funds": the
	// only refusal this load can run into, and an answer, not an error.
	Refused int
	// Errors counts the operations that failed, and FirstError says how the
	// first of them did.
	Errors     int
	FirstError string
	// Dropped counts the operations that were due and not started: every
	// worker was busy.
	Dropped int
	// Durations has the time of every operation that ended, from the start
	// of its transaction to the end of its commit.
	Durations []time.Duration
}

// ended is the number of operations that ran to an answer or to an error.
func (r ledgerResult) ended() int {
	return len(r.Durations)
}

// ledgerLoad is one run of the load: the bets it has made so far and what
// came of its operations. The mutex guards all of it.
type ledgerLoad struct {
	pool *pgxpool.Pool

	mu sync.Mutex
	// wallets is every player in every currency. funded has a wallet once
	// for each deposit it got, of the ledgerKept deposits that are kept:
	// the holds are drawn from it, so they follow the money.
	wallets []wallet
	funded  []wallet
	// held has the bets whose money is on hold, settled the bets that have
	// a loss or a win, ledgerKept of them at the most. A bet an operation
	// is running on is in neither: no two operations work on one bet at
	// once.
	held    []bet
	settled []bet
	result  ledgerResult
}

// openLedgerPool connects the ledger load to the database of the stand.
func openLedgerPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	return openPool(ctx, dsn, ledgerWorkers)
}

// openPool connects the harness to the database of the stand with a pool of
// the given size, and returns once the database has answered. The pool goes
// through the alias of PgBouncer kept for the load, whose limits hold the
// pools of the ledger load and of the pipeline together
// (deploy/compose/pgbouncer/pgbouncer.ini).
func openPool(ctx context.Context, dsn string, size int32) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return nil, errors.New(loadDSNVariable + " is not a connection string of PostgreSQL")
	}
	config.MaxConns = size
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create a pool of the harness: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("the database of the stand does not answer: %w", err)
	}
	return pool, nil
}

// runLedgerLoad starts rate operations a second for the given time and
// returns what came of them, once the last one has ended. A cancelled ctx
// ends the load early.
func runLedgerLoad(ctx context.Context, pool *pgxpool.Pool, rate int, length time.Duration) ledgerResult {
	load := &ledgerLoad{pool: pool, result: ledgerResult{Accepted: make(map[string]int)}}
	// New players in a new brand: a run does not meet the money an earlier
	// run left on the same stand.
	brandID := uuid.New()
	for range ledgerPlayers {
		playerID := uuid.New()
		for _, currency := range ledgerCurrencies {
			load.wallets = append(load.wallets, wallet{brandID: brandID, playerID: playerID, currency: currency})
		}
	}

	// Unbuffered: a job is handed to a worker that is free now, or not at
	// all.
	jobs := make(chan ledgerJob)
	var workers sync.WaitGroup
	for range ledgerWorkers {
		workers.Go(func() {
			for job := range jobs {
				load.do(ctx, job)
			}
		})
	}
	load.schedule(ctx, jobs, rate, length)
	close(jobs)
	workers.Wait()

	load.mu.Lock()
	defer load.mu.Unlock()
	return load.result
}

// schedule hands the workers rate jobs a second until the time is over or
// ctx is cancelled.
func (l *ledgerLoad) schedule(ctx context.Context, jobs chan<- ledgerJob, rate int, length time.Duration) {
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	end := time.NewTimer(length)
	defer end.Stop()

	started := time.Now()
	handed := 0
	for {
		select {
		case now := <-ticker.C:
			// By the clock, not by the count of the ticks: a tick that came
			// late, or was lost while the machine was busy, does not make
			// the load lighter. Every job that is due by now is handed out.
			for due := int(now.Sub(started) * time.Duration(rate) / time.Second); handed < due; handed++ {
				job := l.next()
				select {
				case jobs <- job:
				default:
					l.drop(job)
				}
			}
		case <-end.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

// next picks the operation to start now. An operation on a bet takes the
// bet out of its list until the operation has ended.
func (l *ledgerLoad) next() ledgerJob {
	l.mu.Lock()
	defer l.mu.Unlock()

	choice := rand.IntN(100)
	switch {
	case choice < 20 || len(l.funded) == 0:
		return l.deposit()
	case choice < 55:
		return ledgerJob{kind: opHold, bet: bet{
			wallet: pick(l.funded),
			id:     uuid.New(),
			stake:  pick(ledgerStakes),
		}}
	case choice < 90:
		if len(l.held) == 0 {
			return l.deposit()
		}
		job := ledgerJob{bet: take(&l.held)}
		switch outcome := rand.IntN(8); {
		case outcome == 0:
			job.kind = opRelease
		case outcome < 5:
			job.kind = opLoss
		default:
			// A win pays something: its payout is never the zero of the list.
			job.kind, job.amount = opWin, pick(ledgerPayouts[1:])
		}
		return job
	default:
		if len(l.settled) == 0 {
			return l.deposit()
		}
		return ledgerJob{kind: opResettlement, bet: take(&l.settled), amount: pick(ledgerPayouts)}
	}
}

func (l *ledgerLoad) deposit() ledgerJob {
	return ledgerJob{kind: opDeposit, bet: bet{wallet: pick(l.wallets)}, amount: pick(ledgerDeposits)}
}

func pick[T any](from []T) T {
	return from[rand.IntN(len(from))]
}

// keep adds an entry to a list the load picks from. A list that has
// ledgerKept entries gets the new one in the place of one picked at random:
// the list stays a sample of the run so far, and does not grow with it.
func keep[T any](list *[]T, entry T) {
	if len(*list) < ledgerKept {
		*list = append(*list, entry)
		return
	}
	(*list)[rand.IntN(len(*list))] = entry
}

// take removes a bet from the list and returns it.
func take(from *[]bet) bet {
	list := *from
	i := rand.IntN(len(list))
	taken := list[i]
	list[i] = list[len(list)-1]
	*from = list[:len(list)-1]
	return taken
}

// drop counts a job no worker was free for and puts its bet back.
func (l *ledgerLoad) drop(job ledgerJob) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.result.Dropped++
	switch job.kind {
	case opRelease, opLoss, opWin:
		l.held = append(l.held, job.bet)
	case opResettlement:
		keep(&l.settled, job.bet)
	}
}

// do runs one operation in a transaction of its own and records what came
// of it.
func (l *ledgerLoad) do(ctx context.Context, job ledgerJob) {
	// An operation that waits longer than a request may is a hang, and is
	// cut off: it ends as an error.
	opCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()

	started := time.Now()
	err := pgx.BeginFunc(opCtx, l.pool, func(tx pgx.Tx) error {
		return job.call(opCtx, tx)
	})
	took := time.Since(started)

	// An interrupted run is not judged, and what the interrupt did to its
	// last operations is not counted.
	if ctx.Err() != nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.result.Durations = append(l.result.Durations, took)

	switch {
	case err == nil:
		l.result.Accepted[job.kind]++
		l.accepted(job)
	case job.kind == opHold && errors.Is(err, ledger.ErrInsufficientFunds):
		// The player has spent the deposit: there is no bet.
		l.result.Refused++
	default:
		// The bet is not put back: whatever state it is in, the load no
		// longer knows it.
		l.result.Errors++
		if l.result.FirstError == "" {
			l.result.FirstError = fmt.Sprintf("%s: %v", job.kind, err)
		}
	}
}

// accepted moves the bet of an operation the ledger made to the list its
// next operation is picked from.
func (l *ledgerLoad) accepted(job ledgerJob) {
	b := job.bet
	switch job.kind {
	case opDeposit:
		keep(&l.funded, b.wallet)
	case opHold:
		l.held = append(l.held, b)
	case opRelease:
		// The bet is over.
	case opLoss, opWin:
		b.version = 1
		keep(&l.settled, b)
	case opResettlement:
		b.version++
		keep(&l.settled, b)
	}
}

// call makes the call of the ledger the job stands for.
func (j ledgerJob) call(ctx context.Context, tx pgx.Tx) error {
	w, b := j.bet.wallet, j.bet
	var err error
	switch j.kind {
	case opDeposit:
		_, err = ledger.Deposit(ctx, tx, ledger.DepositParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Amount: j.amount, IdempotencyKey: uuid.NewString(),
		})
	case opHold:
		_, err = ledger.Reserve(ctx, tx, ledger.ReserveParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Amount: b.stake, BetID: b.id,
		})
	case opRelease:
		_, err = ledger.Release(ctx, tx, ledger.ReleaseParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Amount: b.stake, BetID: b.id,
		})
	case opLoss:
		_, err = ledger.Lose(ctx, tx, ledger.LoseParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Stake: b.stake, BetID: b.id, ResultVersion: 1,
		})
	case opWin:
		_, err = ledger.Win(ctx, tx, ledger.WinParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Stake: b.stake, Payout: j.amount, BetID: b.id, ResultVersion: 1,
		})
	case opResettlement:
		_, err = ledger.Resettle(ctx, tx, ledger.ResettleParams{
			BrandID: w.brandID, PlayerID: w.playerID, Currency: w.currency,
			Payout: j.amount, BetID: b.id, ResultVersion: b.version + 1,
		})
	default:
		err = fmt.Errorf("the load has no operation %q", j.kind)
	}
	return err
}

// percentiles returns the median, the 95th and the 99th percentile and the
// worst of the durations, in milliseconds. A percentile is the smallest
// duration that at least that share of the operations did not exceed.
func percentiles(durations []time.Duration) latency {
	if len(durations) == 0 {
		return latency{}
	}
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	at := func(percent int) float64 {
		// The rank of the percentile, rounded up, counted from 1.
		rank := (len(sorted)*percent + 99) / 100
		return milliseconds(sorted[rank-1])
	}
	return latency{P50: at(50), P95: at(95), P99: at(99), Worst: milliseconds(sorted[len(sorted)-1])}
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
