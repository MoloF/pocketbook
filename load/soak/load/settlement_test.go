package load

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	win  = commonv1.Outcome_OUTCOME_WIN
	lose = commonv1.Outcome_OUTCOME_LOSE
	void = commonv1.Outcome_OUTCOME_VOID
)

// The settlement tests' run: three bets of 10 at 2.5, on the
// two selections of one market. Version 1 lets the first selection win,
// version 2 corrects it to the second.
var (
	settlementAt = time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	threeBets    = map[string]acceptedBet{
		"bet-a": {selection: "sel-1", stake: "10", odds: "2.5"},
		"bet-b": {selection: "sel-2", stake: "10", odds: "2.5"},
		"bet-c": {selection: "sel-1", stake: "10", odds: "2.5"},
	}
	twoVersions = []measure.ResultRecord{
		{At: settlementAt, Market: "m", Version: 1, Outcomes: map[string]commonv1.Outcome{"sel-1": win, "sel-2": lose}},
		{At: settlementAt.Add(10 * time.Second), Market: "m", Version: 2, Outcomes: map[string]commonv1.Outcome{"sel-1": lose, "sel-2": win}},
	}
)

// wellSettled is what the database holds at the end when every bet reached
// version 2: bet-a lost after all, bet-b won after all, and bet-c was voided
// after it was settled.
func wellSettled() map[string]betRow {
	return map[string]betRow{
		"bet-a": {Status: "settled", Settled: true, ResultVersion: 2, Payout: "0", Moved: "0.000000000000000000"},
		"bet-b": {Status: "settled", Settled: true, ResultVersion: 2, Payout: "25.000000000000000000", Moved: "25"},
		"bet-c": {Status: "voided", Settled: true, ResultVersion: 1, Payout: "25", Moved: "10"},
	}
}

// wellApplied are the BetSettlementApplied of that end, in the order of
// their partition.
func wellApplied() []measure.AppliedRecord {
	return []measure.AppliedRecord{
		{At: settlementAt.Add(200 * time.Millisecond), Bet: "bet-a", ResultVersion: 1},
		{At: settlementAt.Add(300 * time.Millisecond), Bet: "bet-b", ResultVersion: 1},
		{At: settlementAt.Add(250 * time.Millisecond), Bet: "bet-c", ResultVersion: 1},
		{At: settlementAt.Add(10*time.Second + 400*time.Millisecond), Bet: "bet-a", ResultVersion: 2},
		{At: settlementAt.Add(10*time.Second + 500*time.Millisecond), Bet: "bet-b", ResultVersion: 2},
	}
}

// The check of the bets at the end of a run: a bet that is not at the latest
// version of its result is unsettled, money that is not the target of that
// version is a mismatch, and a version applied after a newer one is stale.
func TestMeasureSettlement(t *testing.T) {
	tests := []struct {
		name    string
		rows    func(map[string]betRow)
		applied func([]measure.AppliedRecord) []measure.AppliedRecord
		results []measure.ResultRecord
		// want are the numbers of the budgets: unsettled, mismatches, stale.
		want         [3]int
		wantProblem  string
		wantSettled  int
		wantVoids    [2]int
		wantResettle int
	}{
		{name: "every bet at its latest version or voided, with its money", want: [3]int{0, 0, 0}, wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2},
		{
			// The mutation of the criterion: a job left unfinished.
			name: "a job of version 2 that did not reach a bet",
			rows: func(r map[string]betRow) {
				r["bet-b"] = betRow{Status: "settled", Settled: true, ResultVersion: 1, Payout: "0", Moved: "0"}
			},
			want:        [3]int{1, 0, 0},
			wantProblem: "the bet bet-b is settled by version 1 of its result, the latest is 2",
			wantSettled: 1, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name:        "a bet no result settled",
			rows:        func(r map[string]betRow) { r["bet-a"] = betRow{Status: "accepted", Payout: "0", Moved: "0"} },
			want:        [3]int{1, 0, 0},
			wantProblem: "the bet bet-a is accepted by version 0",
			wantSettled: 1, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name:        "a bet missing from the database",
			rows:        func(r map[string]betRow) { delete(r, "bet-a") },
			want:        [3]int{1, 0, 0},
			wantProblem: "the bet bet-a is not in the database",
			wantSettled: 1, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name:        "a bet whose result the harness never read",
			results:     []measure.ResultRecord{twoVersions[0]},
			rows:        func(r map[string]betRow) {},
			want:        [3]int{2, 2, 0},
			wantProblem: "the bet bet-a is settled by version 2 of its result, the latest is 1",
			wantSettled: 0, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			// The other mutation of the criterion: a resettlement that moved
			// the difference as if it were the target. bet-b won 25 by
			// version 2 after losing by version 1, and the ledger moved 25 -
			// 0 again on top of the 25.
			name: "a resettlement that moved the delta on top of the target",
			rows: func(r map[string]betRow) {
				r["bet-b"] = betRow{Status: "settled", Settled: true, ResultVersion: 2, Payout: "25", Moved: "50"}
			},
			want:        [3]int{0, 1, 0},
			wantProblem: "the ledger moved 50 on the cash and the debt for the bet bet-b (settled), want 25",
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name: "a payout kept that is not the one of the version",
			rows: func(r map[string]betRow) {
				r["bet-a"] = betRow{Status: "settled", Settled: true, ResultVersion: 2, Payout: "25", Moved: "25"}
			},
			want:        [3]int{0, 1, 0},
			wantProblem: "the bet bet-a keeps the payout 25, version 2 of its result pays 0",
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name: "a void that did not bring the money to the stake",
			rows: func(r map[string]betRow) {
				r["bet-c"] = betRow{Status: "voided", Settled: true, ResultVersion: 1, Payout: "25", Moved: "25"}
			},
			want:        [3]int{0, 1, 0},
			wantProblem: "the ledger moved 25 on the cash and the debt for the bet bet-c (voided), want 10",
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name:        "a void before the settlement",
			rows:        func(r map[string]betRow) { r["bet-c"] = betRow{Status: "voided", Payout: "0", Moved: "10"} },
			want:        [3]int{0, 0, 0},
			wantSettled: 2, wantVoids: [2]int{1, 0}, wantResettle: 2,
		},
		{
			name:        "money moved for a bet that has no settlement",
			rows:        func(r map[string]betRow) { r["bet-a"] = betRow{Status: "accepted", Payout: "0", Moved: "10"} },
			want:        [3]int{1, 1, 0},
			wantProblem: "the bet bet-a is accepted by version 0",
			wantSettled: 1, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name: "version 1 applied after version 2",
			applied: func(a []measure.AppliedRecord) []measure.AppliedRecord {
				return append(a, measure.AppliedRecord{At: settlementAt.Add(11 * time.Second), Bet: "bet-a", ResultVersion: 1})
			},
			want:        [3]int{0, 0, 1},
			wantProblem: "version 1 of the result was applied to the bet bet-a after version 2",
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name: "the same version applied twice",
			applied: func(a []measure.AppliedRecord) []measure.AppliedRecord {
				return append(a, measure.AppliedRecord{At: settlementAt.Add(11 * time.Second), Bet: "bet-b", ResultVersion: 2})
			},
			want:        [3]int{0, 0, 1},
			wantProblem: "version 2 of the result was applied to the bet bet-b after version 2",
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
		{
			name: "the bets of another run are not judged",
			applied: func(a []measure.AppliedRecord) []measure.AppliedRecord {
				return append(a, measure.AppliedRecord{At: settlementAt, Bet: "bet-of-another-run", ResultVersion: 1})
			},
			want:        [3]int{0, 0, 0},
			wantSettled: 2, wantVoids: [2]int{0, 1}, wantResettle: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rows := wellSettled()
			if tt.rows != nil {
				tt.rows(rows)
			}
			applied := wellApplied()
			if tt.applied != nil {
				applied = tt.applied(applied)
			}
			results := twoVersions
			if tt.results != nil {
				results = tt.results
			}
			m := measureSettlement(threeBets, results, rows, applied, nil)
			if got := [3]int{m.UnsettledEnd, m.MoneyMismatches, m.StaleApplied}; got != tt.want {
				t.Errorf("unsettled, mismatches, stale = %v, want %v (first problem: %s)", got, tt.want, m.FirstProblem)
			}
			if !strings.Contains(m.FirstProblem, tt.wantProblem) || (tt.wantProblem == "") != (m.FirstProblem == "") {
				t.Errorf("first problem = %q, want %q", m.FirstProblem, tt.wantProblem)
			}
			if m.Settled != tt.wantSettled || [2]int{m.VoidedBefore, m.VoidedAfter} != tt.wantVoids || m.Resettled != tt.wantResettle {
				t.Errorf("settled %d, voided before/after %d/%d, resettled %d; want %d, %v, %d",
					m.Settled, m.VoidedBefore, m.VoidedAfter, m.Resettled, tt.wantSettled, tt.wantVoids, tt.wantResettle)
			}
		})
	}
}

// ledgerEntry is one entry of a ledger operation: the kind of account, the
// player's or the house's, and the amount.
type ledgerEntry struct {
	account string
	amount  string
}

// betLedger writes the bets of a brand and their ledger operations into the
// tables of wallet-service, the way the operations write them.
type betLedger struct {
	t        *testing.T
	ctx      context.Context
	pool     *pgxpool.Pool
	brand    uuid.UUID
	player   uuid.UUID
	accounts map[string]int64
}

// newBetLedger makes the brand, the player and its accounts of a test.
func newBetLedger(ctx context.Context, t *testing.T, pool *pgxpool.Pool) *betLedger {
	t.Helper()
	l := &betLedger{
		t: t, ctx: ctx, pool: pool,
		brand: uuid.Must(uuid.NewV7()), player: uuid.Must(uuid.NewV7()),
		accounts: map[string]int64{},
	}
	house := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	for _, kind := range []string{"cash", "hold", "debt", "house_bets"} {
		owner := l.player
		if strings.HasPrefix(kind, "house") {
			owner = house
		}
		var id int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, allow_negative)
			VALUES ($1, $2, $3, 'USD', true) RETURNING id`, l.brand, owner, kind).Scan(&id); err != nil {
			t.Fatal(err)
		}
		l.accounts[kind] = id
	}
	return l
}

func (l *betLedger) exec(statement string, args ...any) {
	l.t.Helper()
	if _, err := l.pool.Exec(l.ctx, statement, args...); err != nil {
		l.t.Fatalf("%s: %v", statement, err)
	}
}

// operation writes one operation of the ledger of the bet with its entries.
func (l *betLedger) operation(kind string, bet uuid.UUID, entries ...ledgerEntry) {
	l.t.Helper()
	tx := uuid.Must(uuid.NewV7())
	l.exec(`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind, bet_id) VALUES ($1, $2, $3, $4)`, tx, tx.String(), kind, bet)
	for _, e := range entries {
		l.exec(`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount) VALUES ($1, $2, $3::numeric)`, tx, l.accounts[e.account], e.amount)
	}
}

// bet writes an accepted bet of 10 with its hold and returns its id.
func (l *betLedger) bet(status string, settled bool, resultVersion int64, payout string) uuid.UUID {
	l.t.Helper()
	id := uuid.Must(uuid.NewV7())
	l.exec(`
		INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at,
		                      settled_at, voided_at, outcome, result_version, payout)
		VALUES ($1, $2, $3, $4, 'USD', 10, $5, now() - interval '1 minute',
		        CASE WHEN $6 THEN now() END, CASE WHEN $5 = 'voided' THEN now() END,
		        CASE WHEN $6 THEN 'win' END, CASE WHEN $6 THEN $7::bigint END, CASE WHEN $6 THEN $8::numeric END)`,
		id, l.brand, l.player, id.String(), status, settled, resultVersion, payout)
	l.operation("hold", id, ledgerEntry{"cash", "-10"}, ledgerEntry{"hold", "10"})
	return id
}

// The money of a bet the check compares with its target is read from the
// ledger of wallet-service, as the ledger writes it: what the operations of
// the bet but its hold moved on the cash and the debt of the player. The
// tables are written here the way the operations write them. A
// resettlement that moved the difference twice is a mismatch; a correction
// that took part of the money back from the debt is not.
func TestReadBetRows_money(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, newDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	tests := []struct {
		name string
		// resettled is what the resettlement of bet-b by version 2 moved
		// from the house to the cash: 25 is its target, the bet lost by
		// version 1.
		resettled        string
		wantMismatches   int
		wantFirstProblem string
	}{
		{name: "the ledger moved what the versions ask", resettled: "25"},
		{name: "a resettlement that moved the difference twice", resettled: "50", wantMismatches: 1, wantFirstProblem: "the ledger moved 50.000000000000000000 on the cash and the debt for the bet"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newBetLedger(ctx, t, pool)
			// bet-a won 25 by version 1 and lost by version 2: the 25 came
			// back, 15 from the cash and 10 from the debt.
			a := l.bet("settled", true, 2, "0")
			l.operation("win", a, ledgerEntry{"hold", "-10"}, ledgerEntry{"house_bets", "10"}, ledgerEntry{"house_bets", "-25"}, ledgerEntry{"cash", "25"})
			l.operation("resettlement", a, ledgerEntry{"cash", "-15"}, ledgerEntry{"debt", "-10"}, ledgerEntry{"house_bets", "25"})
			// bet-b lost by version 1 and won 25 by version 2.
			b := l.bet("settled", true, 2, "25")
			l.operation("loss", b, ledgerEntry{"hold", "-10"}, ledgerEntry{"house_bets", "10"})
			l.operation("resettlement", b, ledgerEntry{"house_bets", "-" + tt.resettled}, ledgerEntry{"cash", tt.resettled})
			// bet-c won 25 by version 1 and was voided after: 15 went back.
			c := l.bet("voided", true, 1, "25")
			l.operation("win", c, ledgerEntry{"hold", "-10"}, ledgerEntry{"house_bets", "10"}, ledgerEntry{"house_bets", "-25"}, ledgerEntry{"cash", "25"})
			l.operation("void", c, ledgerEntry{"cash", "-15"}, ledgerEntry{"house_bets", "15"})
			// bet-d was voided before its settlement: its hold was released.
			d := l.bet("voided", false, 0, "0")
			l.operation("release", d, ledgerEntry{"hold", "-10"}, ledgerEntry{"cash", "10"})

			rows, err := readBetRows(ctx, pool, l.brand)
			if err != nil {
				t.Fatal(err)
			}
			placed := map[string]acceptedBet{
				a.String(): {selection: "sel-1", stake: "10", odds: "2.5"},
				b.String(): {selection: "sel-2", stake: "10", odds: "2.5"},
				c.String(): {selection: "sel-1", stake: "10", odds: "2.5"},
				d.String(): {selection: "sel-2", stake: "10", odds: "2.5"},
			}
			applied := []measure.AppliedRecord{
				{At: settlementAt, Bet: a.String(), ResultVersion: 1},
				{At: settlementAt, Bet: b.String(), ResultVersion: 1},
				{At: settlementAt, Bet: c.String(), ResultVersion: 1},
				{At: settlementAt.Add(10 * time.Second), Bet: a.String(), ResultVersion: 2},
				{At: settlementAt.Add(10 * time.Second), Bet: b.String(), ResultVersion: 2},
			}
			m := measureSettlement(placed, twoVersions, rows, applied, nil)
			if m.MoneyMismatches != tt.wantMismatches || m.UnsettledEnd != 0 || m.StaleApplied != 0 {
				t.Errorf("unsettled, mismatches, stale = %d, %d, %d; want 0, %d, 0 (first problem: %s)",
					m.UnsettledEnd, m.MoneyMismatches, m.StaleApplied, tt.wantMismatches, m.FirstProblem)
			}
			if !strings.Contains(m.FirstProblem, tt.wantFirstProblem) || (tt.wantFirstProblem == "") != (m.FirstProblem == "") {
				t.Errorf("first problem = %q, want %q", m.FirstProblem, tt.wantFirstProblem)
			}
			if m.Settled != 2 || m.VoidedBefore != 1 || m.VoidedAfter != 1 {
				t.Errorf("settled %d, voided before %d, after %d; want 2, 1, 1", m.Settled, m.VoidedBefore, m.VoidedAfter)
			}
		})
	}
}

// A settlement's latency runs from the timestamp of the version of the
// result to that of its BetSettlementApplied, and the result versions are
// counted.
func TestMeasureSettlement_latency(t *testing.T) {
	m := measureSettlement(threeBets, twoVersions, wellSettled(), wellApplied(), nil)
	if m.Results != 2 || m.Corrections != 1 {
		t.Errorf("results %d, corrections %d; want 2 and 1", m.Results, m.Corrections)
	}
	if want := (measure.Latency{P50: 300, P95: 500, P99: 500, Worst: 500}); m.LatencyMs != want {
		t.Errorf("latency = %+v, want %+v", m.LatencyMs, want)
	}
}

// A bet settled by hand through BFF keeps the latch and the outcome of the
// hand, whatever result came after, and its money is the payout of that
// outcome; it counts before or after its result by the version it keeps.
func TestMeasureSettlement_byHand(t *testing.T) {
	byHand := map[string]commonv1.Outcome{"bet-a": void, "bet-b": lose}
	for _, tt := range []struct {
		name        string
		rows        func(map[string]betRow)
		want        [2]int
		wantProblem string
		wantHand    [2]int
	}{
		{name: "both kept by hand", wantHand: [2]int{1, 1}},
		{
			name: "the latch is not set",
			rows: func(r map[string]betRow) {
				r["bet-a"] = betRow{Status: "settled", Settled: true, ResultVersion: 2, Payout: "0", Moved: "0", Outcome: "lose"}
			},
			want:        [2]int{1, 0},
			wantProblem: "the bet bet-a, settled by hand void, is settled with the outcome \"lose\", by hand false",
			wantHand:    [2]int{1, 0},
		},
		{
			name: "money moved twice by hand",
			rows: func(r map[string]betRow) {
				r["bet-b"] = betRow{Status: "settled", Settled: true, ResultVersion: 0, Payout: "0", Moved: "-10", Manual: true, Outcome: "lose"}
			},
			want:        [2]int{0, 1},
			wantProblem: "the bet bet-b, settled by hand lose, keeps the payout 0 and the ledger moved -10, want 0",
			wantHand:    [2]int{1, 1},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rows := wellSettled()
			// bet-a won 25 by version 1 and was settled by hand void after:
			// 15 went back. bet-b was settled by hand lose before any result.
			rows["bet-a"] = betRow{Status: "settled", Settled: true, ResultVersion: 1, Payout: "10", Moved: "10", Manual: true, Outcome: "void"}
			rows["bet-b"] = betRow{Status: "settled", Settled: true, ResultVersion: 0, Payout: "0", Moved: "0", Manual: true, Outcome: "lose"}
			if tt.rows != nil {
				tt.rows(rows)
			}
			applied := append(wellApplied(), measure.AppliedRecord{At: settlementAt.Add(time.Minute), Bet: "bet-a", ResultVersion: 1, Manual: true})
			m := measureSettlement(threeBets, twoVersions, rows, applied, byHand)
			if got := [2]int{m.UnsettledEnd, m.MoneyMismatches}; got != tt.want {
				t.Errorf("unsettled, mismatches = %v, want %v (first problem: %s)", got, tt.want, m.FirstProblem)
			}
			if !strings.Contains(m.FirstProblem, tt.wantProblem) || (tt.wantProblem == "") != (m.FirstProblem == "") {
				t.Errorf("first problem = %q, want %q", m.FirstProblem, tt.wantProblem)
			}
			if got := [2]int{m.ManualBefore, m.ManualAfter}; got != tt.wantHand {
				t.Errorf("by hand before, after = %v, want %v", got, tt.wantHand)
			}
			if m.StaleApplied != 0 {
				t.Errorf("stale applied %d, want 0: a settlement by hand carries an older version and is not judged by it", m.StaleApplied)
			}
		})
	}
}

// The payout the check expects: the stake times the odds for a win, the
// digits past the 18th dropped, nothing for a loss, the stake for a void.
func TestPayoutOf(t *testing.T) {
	for _, tt := range []struct {
		outcome     commonv1.Outcome
		stake, odds string
		want        string
	}{
		{win, "10", "2.5", "25"},
		{win, "1.000000000000000001", "1.5", "1.500000000000000001"},
		{lose, "10", "2.5", "0"},
		{void, "12.34", "2.5", "12.34"},
	} {
		got, err := payoutOf(tt.outcome, tt.stake, tt.odds)
		if err != nil || got.String() != tt.want {
			t.Errorf("payoutOf(%s, %s, %s) = %s, %v; want %s", tt.outcome, tt.stake, tt.odds, got, err, tt.want)
		}
	}
	if _, err := payoutOf(commonv1.Outcome_OUTCOME_UNSPECIFIED, "10", "2.5"); err == nil {
		t.Error("a payout of no outcome, want an error")
	}
}
