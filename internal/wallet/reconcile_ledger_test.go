package wallet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The checks of the service over a ledger that its own operations wrote:
// every way of breaking that ledger past its code must reach the metric, and
// the operations themselves, while they run, must never look like a
// violation.

// ledgerCall is one call of the ledger, waiting for a transaction.
type ledgerCall func(ctx context.Context, tx pgx.Tx) error

// sum is for the amounts a test itself wrote down.
func sum(t *testing.T, s string) money.Amount {
	t.Helper()
	a, err := money.Parse(s)
	if err != nil {
		t.Fatalf("money.Parse(%q): %v", s, err)
	}
	return a
}

// sumIn is a sum the test wrote down, in a currency it wrote down.
func sumIn(t *testing.T, currency, s string) money.Money {
	t.Helper()
	c, err := money.ParseCurrency(currency)
	if err != nil {
		t.Fatalf("money.ParseCurrency(%q): %v", currency, err)
	}
	m, err := money.New(sum(t, s), c)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// bettor makes the calls of one player in one brand.
type bettor struct {
	t        *testing.T
	brandID  ids.BrandID
	playerID ids.PlayerID
}

func (b bettor) deposit(currency, amount, key string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Deposit(ctx, tx, ledger.DepositParams{BrandID: b.brandID, PlayerID: b.playerID, Money: sumIn(b.t, currency, amount), IdempotencyKey: key})
		return err
	}
}

func (b bettor) hold(currency string, betID uuid.UUID, amount string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Reserve(ctx, tx, ledger.ReserveParams{BrandID: b.brandID, PlayerID: b.playerID, Stake: sumIn(b.t, currency, amount), BetID: ids.BetID{UUID: betID}})
		return err
	}
}

func (b bettor) release(currency string, betID uuid.UUID, amount string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Release(ctx, tx, ledger.ReleaseParams{BrandID: b.brandID, PlayerID: b.playerID, Stake: sumIn(b.t, currency, amount), BetID: ids.BetID{UUID: betID}})
		return err
	}
}

func (b bettor) lose(currency string, betID uuid.UUID, stake string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Lose(ctx, tx, ledger.LoseParams{BrandID: b.brandID, PlayerID: b.playerID, Stake: sumIn(b.t, currency, stake), BetID: ids.BetID{UUID: betID}, ResultVersion: 1})
		return err
	}
}

func (b bettor) win(currency string, betID uuid.UUID, stake, payout string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Win(ctx, tx, ledger.WinParams{BrandID: b.brandID, PlayerID: b.playerID, Stake: sumIn(b.t, currency, stake), Payout: sum(b.t, payout), BetID: ids.BetID{UUID: betID}, ResultVersion: 1})
		return err
	}
}

func (b bettor) resettle(currency string, betID uuid.UUID, version int64, payout string) ledgerCall {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := ledger.Resettle(ctx, tx, ledger.ResettleParams{BrandID: b.brandID, PlayerID: b.playerID, Payout: sumIn(b.t, currency, payout), BetID: ids.BetID{UUID: betID}, ResultVersion: version})
		return err
	}
}

// commitCall makes the call in a transaction of its own and commits it.
func commitCall(ctx context.Context, pool *pgxpool.Pool, call ledgerCall) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return call(ctx, tx) })
}

// soundLedger fills the database with what all six operations leave, in two
// currencies, and returns the player they were made for.
func soundLedger(ctx context.Context, t *testing.T, pool *pgxpool.Pool) bettor {
	t.Helper()
	b := bettor{t: t, brandID: ids.BrandID{UUID: uuid.Must(uuid.NewV7())}, playerID: ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}}
	lost, won, released := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	calls := []ledgerCall{
		b.deposit("EUR", "100", "top-up in EUR"),
		b.deposit("USD", "100", "top-up in USD"),
		b.hold("EUR", lost, "10"),
		b.lose("EUR", lost, "10"),
		b.hold("USD", won, "10"),
		b.win("USD", won, "10", "25"),
		b.resettle("USD", won, 2, "40"),
		b.hold("EUR", released, "5"),
		b.release("EUR", released, "5"),
		// Stays on hold: the player has a hold account with money on it.
		b.hold("EUR", uuid.Must(uuid.NewV7()), "20"),
	}
	for i, call := range calls {
		if err := commitCall(ctx, pool, call); err != nil {
			t.Fatalf("call %d of the sound ledger: %v", i+1, err)
		}
	}
	return b
}

// Each row breaks a sound ledger in one way, with statements run straight
// on the tables, as the role of the service may. The next check of the
// service must publish what the row counts and say so in one error line; a
// check of the sound ledger before it publishes zero and says nothing.
func TestReconcile_brokenLedger(t *testing.T) {
	// The id of the first entry on the EUR cash of the player: the credit
	// entry of its deposit.
	const cashEntry = `(
		SELECT min(e.id) FROM wallet.ledger_entries AS e
		JOIN wallet.accounts AS a ON a.id = e.account_id
		WHERE a.owner_id = @player AND a.kind = 'cash' AND a.currency = 'EUR')`
	const forgedOperation = `INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'deposit')`

	tests := []struct {
		name string
		// statements break the ledger. @player is the player, @forged the
		// id of a new operation.
		statements []string
		// What the three counts of the error line must be: operations,
		// balances, currencies. The metric is their sum.
		operations, balances, currencies float64
	}{
		{
			name:       "the balance of a player was changed",
			statements: []string{`UPDATE wallet.accounts SET balance = balance - 0.000000000000000001 WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`},
			balances:   1,
		},
		{
			// NaN passes the CHECK of the table, and every debit of such
			// an account would pass its condition.
			name:       "the balance of a player is not a number",
			statements: []string{`UPDATE wallet.accounts SET balance = 'NaN' WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`},
			balances:   1,
		},
		{
			name:       "a house account was given a balance",
			statements: []string{`UPDATE wallet.accounts SET balance = 1 WHERE kind = 'house_bets' AND currency = 'USD'`},
			balances:   1,
		},
		{
			name: "an account with a balance and no entries",
			statements: []string{`INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, balance)
				VALUES (uuidv7(), uuidv7(), 'cash', 'EUR', 5)`},
			balances: 1,
		},
		{
			name:       "the amount of an entry was changed",
			statements: []string{`UPDATE wallet.ledger_entries SET amount = amount + 1 WHERE id = ` + cashEntry},
			operations: 1, balances: 1, currencies: 1,
		},
		{
			name:       "an entry was deleted",
			statements: []string{`DELETE FROM wallet.ledger_entries WHERE id = ` + cashEntry},
			operations: 1, balances: 1, currencies: 1,
		},
		{
			// The operation still sums to zero in one currency: the two
			// accounts no longer match their entries.
			name: "an entry was moved to another account of the player",
			statements: []string{`UPDATE wallet.ledger_entries
				SET account_id = (SELECT id FROM wallet.accounts WHERE owner_id = @player AND kind = 'hold' AND currency = 'EUR')
				WHERE id = ` + cashEntry},
			balances: 2,
		},
		{
			name:       "an operation without entries",
			statements: []string{forgedOperation},
			operations: 1,
		},
		{
			name: "an operation of one entry of zero",
			statements: []string{
				forgedOperation,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, 0 FROM wallet.accounts WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
			},
			operations: 1,
		},
		{
			// The balance follows the entry, so the account looks right:
			// the operation and the currency give the money away.
			name: "money from nowhere: one entry and the balance to match",
			statements: []string{
				forgedOperation,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, 10 FROM wallet.accounts WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
				`UPDATE wallet.accounts SET balance = balance + 10 WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
			},
			operations: 1, currencies: 1,
		},
		{
			// Sums to zero, and the balances follow: only the currencies
			// give it away.
			name: "an operation that takes EUR and gives USD",
			statements: []string{
				forgedOperation,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
				 FROM wallet.accounts WHERE owner_id = @player AND kind = 'cash'`,
				`UPDATE wallet.accounts SET balance = balance + CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
				 WHERE owner_id = @player AND kind = 'cash'`,
			},
			operations: 1, currencies: 2,
		},
		{
			// Sums to zero in one currency, and the balances follow: only
			// the two brands give it away. The other brand's account is made
			// for the transfer, with the balance its one entry will give it.
			name: "an operation that takes EUR in one brand and gives EUR in another",
			statements: []string{
				forgedOperation,
				`INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, balance)
				 VALUES ('0b000000-0000-4000-8000-0000000000bb', uuidv7(), 'cash', 'EUR', 10)`,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, CASE owner_id WHEN @player THEN -10 ELSE 10 END
				 FROM wallet.accounts
				 WHERE kind = 'cash' AND currency = 'EUR' AND (owner_id = @player OR brand_id = '0b000000-0000-4000-8000-0000000000bb')`,
				`UPDATE wallet.accounts SET balance = balance - 10 WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
			},
			operations: 1,
		},
		{
			// An account of the player changes its currency: every
			// operation that touched it now lies in two.
			name:       "the currency of an account was changed",
			statements: []string{`UPDATE wallet.accounts SET currency = 'GBP' WHERE owner_id = @player AND kind = 'hold' AND currency = 'EUR'`},
			// The three holds, the loss and the release of the player in
			// EUR; EUR and GBP no longer sum to zero.
			operations: 5, currencies: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			pool := testPool(ctx, t, theStand.NewDatabase(ctx, t))
			player := soundLedger(ctx, t, pool)

			var log bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&log, nil))
			// An interval of 0: every check is due, as the checks of one replica
			// an interval apart are.
			checks := newReconciler(pool, 0, 30*time.Second, logger, newTestWatchdog(t, logger))
			checks.check(ctx)
			if got := gaugeValue(t, checks.violations); got != 0 || log.Len() != 0 {
				t.Fatalf("the check of the sound ledger published %v violations and wrote %q, want 0 and nothing", got, log.String())
			}
			sound := gaugeValue(t, checks.lastSuccess)

			breakLedger(ctx, t, pool, tt.statements, pgx.NamedArgs{"player": player.playerID.UUID, "forged": uuid.Must(uuid.NewV7())})
			checks.check(ctx)

			want := tt.operations + tt.balances + tt.currencies
			if got := gaugeValue(t, checks.violations); got != want {
				t.Errorf("ledger_invariant_violations = %v, want %v", got, want)
			}
			if got := gaugeValue(t, checks.lastSuccess); got < sound {
				t.Errorf("ledger_reconcile_last_success_timestamp_seconds went back from %v to %v", sound, got)
			}
			wantBrokenLine(t, log.String(), map[string]float64{"operations": tt.operations, "balances": tt.balances, "currencies": tt.currencies})
		})
	}
}

// breakLedger runs the statements on the tables, each of which has to change
// a row: a statement that changed nothing did not break the ledger.
func breakLedger(ctx context.Context, t *testing.T, pool *pgxpool.Pool, statements []string, args pgx.NamedArgs) {
	t.Helper()
	for _, statement := range statements {
		tag, err := pool.Exec(ctx, statement, args)
		if err != nil {
			t.Fatalf("the database refused %s: %v", statement, err)
		}
		if tag.RowsAffected() == 0 {
			t.Fatalf("%s changed no row: the ledger was not broken", statement)
		}
	}
}

// wantBrokenLine checks that the log is the one ERROR line of a broken
// ledger, with the counts the row expects.
func wantBrokenLine(t *testing.T, log string, counts map[string]float64) {
	t.Helper()
	lines := logLines(t, log)
	if len(lines) != 1 || lines[0]["msg"] != "ledger invariants are broken" || lines[0]["level"] != "ERROR" {
		t.Fatalf("the check wrote %v, want the one ERROR line of a broken ledger", lines)
	}
	for field, count := range counts {
		if got, _ := lines[0][field].(float64); got != count {
			t.Errorf("the line counts %v %s, want %v", lines[0][field], field, count)
		}
	}
}

// The service checks the ledger every few milliseconds while players write
// to it: deposits, holds and every way a bet ends, transactions that are
// rolled back and holds that are refused. A check sees every operation whole
// or not at all, so the metric stays at zero in every reading, and the
// checks go on all the while.
func TestReconcile_whileWritten(t *testing.T) {
	const (
		players = 6
		cycles  = 100
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	pool := testPool(ctx, t, dsn)

	service := startService(t, Config{
		TracesEndpoint:    "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:   10 * time.Second,
		PostgresDSN:       dsn,
		ReconcileInterval: 5 * time.Millisecond,
	})
	const (
		lastSuccess = "ledger_reconcile_last_success_timestamp_seconds"
		violations  = "ledger_invariant_violations"
	)
	service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > 0 })

	currencies := []string{"USD", "EUR", "USDT"}
	brandID := ids.BrandID{UUID: uuid.Must(uuid.NewV7())}
	var mu sync.Mutex
	var failures []error
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		failures = append(failures, err)
	}

	var writers sync.WaitGroup
	for i := range players {
		b := bettor{t: t, brandID: brandID, playerID: ids.PlayerID{UUID: uuid.Must(uuid.NewV7())}}
		currency := currencies[i%len(currencies)]
		writers.Go(func() {
			if err := writeCycles(ctx, pool, b, currency, cycles); err != nil {
				fail(err)
			}
		})
	}
	written := make(chan struct{})
	go func() {
		writers.Wait()
		close(written)
	}()

	readings, checksSeen, lastSeen := readWhileWritten(t, service, written)
	if len(failures) != 0 {
		t.Fatalf("%d players stopped, the first with: %v", len(failures), failures[0])
	}
	if checksSeen < 10 {
		t.Errorf("the readings saw %d checks of the ledger end while it was written, want at least 10: the checks did not keep up", checksSeen)
	}
	t.Logf("%d readings of the metric, %d checks seen, while %d players made %d cycles each", readings, checksSeen, players, cycles)

	// And once everything is in: still nothing.
	after := service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > lastSeen })
	if found, _ := service.gauge(t, violations); found != 0 {
		t.Errorf("ledger_invariant_violations = %v after the last operation (check at %v), want 0", found, after)
	}
	if _, err := service.stop(t); err != nil {
		t.Errorf("service stopped with %v, want nil", err)
	}
}

// writeCycles makes the player's cycles: each a deposit and a hold, then a
// release or one way a bet ends, a deposit that is rolled back and a hold of
// more than the player has. It returns the first thing that went wrong.
func writeCycles(ctx context.Context, pool *pgxpool.Pool, b bettor, currency string, cycles int) error {
	for cycle := range cycles {
		bet := uuid.Must(uuid.NewV7())
		calls := []ledgerCall{b.deposit(currency, "10", uuid.Must(uuid.NewV7()).String()), b.hold(currency, bet, "10")}
		switch cycle % 4 {
		case 0:
			calls = append(calls, b.release(currency, bet, "10"))
		case 1:
			calls = append(calls, b.lose(currency, bet, "10"), b.resettle(currency, bet, 2, "5"))
		case 2:
			calls = append(calls, b.win(currency, bet, "10", "15"), b.resettle(currency, bet, 2, "0"))
		default:
			// A resettlement that changes nothing: an operation without
			// entries.
			calls = append(calls, b.win(currency, bet, "10", "15"), b.resettle(currency, bet, 2, "15"))
		}
		for _, call := range calls {
			if err := commitCall(ctx, pool, call); err != nil {
				return fmt.Errorf("an operation failed: %w", err)
			}
		}

		tx, err := pool.Begin(ctx)
		if err == nil {
			err = b.deposit(currency, "1000", uuid.Must(uuid.NewV7()).String())(ctx, tx)
			err = errors.Join(err, tx.Rollback(ctx))
		}
		if err != nil {
			return fmt.Errorf("a deposit that is rolled back: %w", err)
		}
		err = commitCall(ctx, pool, b.hold(currency, uuid.Must(uuid.NewV7()), "1000000"))
		if err == nil {
			return errors.New("a hold of more than the cash was accepted")
		}
		if !errors.Is(err, ledger.ErrInsufficientFunds) {
			return fmt.Errorf("a hold of more than the cash, want ErrInsufficientFunds: %w", err)
		}
	}
	return nil
}

// readWhileWritten reads the metrics for as long as the players write, both
// from one scrape, and fails the test on any violation. It returns how many
// readings it took, how many checks it saw end and the last one's time.
//
// The pause between scrapes matters: a scrape is a connection of its own,
// and a loop without one would open them as fast as the machine can for as
// long as the writing takes, which on a slow machine runs out of ports.
func readWhileWritten(t *testing.T, service *runningService, written <-chan struct{}) (readings, checksSeen int, lastSeen float64) {
	t.Helper()
	const pause = 5 * time.Millisecond
	for writing := true; writing; {
		select {
		case <-written:
			writing = false
		default:
		}
		found, at, served := ledgerGauges(t, service)
		if !served || found != 0 {
			t.Fatalf("reading %d: ledger_invariant_violations = %v (served: %v) while operations were committing, want 0", readings+1, found, served)
		}
		if at != lastSeen {
			lastSeen = at
			checksSeen++
		}
		readings++
		time.Sleep(pause)
	}
	return readings, checksSeen, lastSeen
}

// ledgerGauges reads the ledger checks' two metrics from one scrape: the
// violations the last check found and the time of the last check that ran
// to its end. served is false when either is missing.
func ledgerGauges(t *testing.T, service *runningService) (violations, lastSuccess float64, served bool) {
	t.Helper()
	status, body := service.do(t, http.MethodGet, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", status)
	}
	families := parseMetrics(t, body)
	gauge := func(name string) (float64, bool) {
		family := families[name]
		if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
			return 0, false
		}
		return family.GetMetric()[0].GetGauge().GetValue(), true
	}
	violations, foundViolations := gauge("ledger_invariant_violations")
	lastSuccess, foundLastSuccess := gauge("ledger_reconcile_last_success_timestamp_seconds")
	return violations, lastSuccess, foundViolations && foundLastSuccess
}

// The connections of the service are cut on the server, as a restart of the
// database or a failed network cuts them. The check in flight fails; the
// service stays up, opens new connections and goes on checking; nothing is
// reported as a violation; and the service still stops at once.
func TestReconciler_connectionsCut(t *testing.T) {
	const cuts = 5
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse the connection string of the stand: %v", err)
	}
	database := strings.TrimPrefix(parsed.Path, "/")
	soundLedger(ctx, t, testPool(ctx, t, dsn))

	service := startService(t, Config{
		TracesEndpoint:    "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:   10 * time.Second,
		PostgresDSN:       dsn,
		ReconcileInterval: 5 * time.Millisecond,
	})
	const lastSuccess = "ledger_reconcile_last_success_timestamp_seconds"
	service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > 0 })

	for cut := 1; cut <= cuts; cut++ {
		// Every session of the database of the test but this one.
		err := theStand.Admin(ctx, "postgres",
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '"+database+"'")
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		cutAt, _ := service.gauge(t, lastSuccess)
		// Two more checks run to their end, on connections opened anew.
		next := service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > cutAt })
		service.waitForGauge(t, lastSuccess, func(value float64) bool { return value > next })
		if found, served := service.gauge(t, "ledger_invariant_violations"); !served || found != 0 {
			t.Errorf("cut %d: ledger_invariant_violations = %v (served: %v), want 0: a cut connection is not a violation", cut, found, served)
		}
		if status, _ := service.do(t, "GET", "/healthz"); status != 200 {
			t.Errorf("cut %d: GET /healthz = %d, want 200", cut, status)
		}
	}

	elapsed, err := service.stop(t)
	if err != nil {
		t.Errorf("service stopped with %v, want nil", err)
	}
	if elapsed > 3*time.Second {
		t.Errorf("the service returned %s after it was told to stop, want it at once: its database answers", elapsed)
	}
}
