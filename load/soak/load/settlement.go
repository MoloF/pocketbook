package load

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/pkg/money"
)

const (
	// settledWait is how long every bet has to reach the latest version of
	// its result, or its void, once the markets have closed.
	settledWait = 30 * time.Second
	// settledEvery is how often the bets are read while that is waited for.
	settledEvery = time.Second
)

// betRow is a bet of the run as the database has it at the end: its status,
// the result applied to it, and what its ledger operations but the hold
// moved on the player's cash and debt.
type betRow struct {
	Status        string
	Settled       bool
	ResultVersion int64
	Payout        string
	Moved         string
	// Manual is the latch of a settlement by hand, Outcome the outcome the
	// bet keeps.
	Manual  bool
	Outcome string
}

// readBetRows reads the run's bets, through the PgBouncer alias kept for the
// harness.
func readBetRows(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID) (map[string]betRow, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `
		SELECT b.id::text, b.status, b.settled_at IS NOT NULL,
		       coalesce(b.result_version, 0), coalesce(b.payout, 0)::text,
		       coalesce((
		         SELECT sum(e.amount)
		         FROM wallet.ledger_tx AS t
		         JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
		         JOIN wallet.accounts AS a ON a.id = e.account_id
		         WHERE t.bet_id = b.id AND t.kind <> 'hold' AND a.kind IN ('cash', 'debt')
		       ), 0)::text,
		       b.manual_settlement_at IS NOT NULL, coalesce(b.outcome, '')
		FROM bet.bets AS b
		WHERE b.brand_id = $1`, brand)
	if err != nil {
		return nil, fmt.Errorf("read the settlements of the bets of the run: %w", err)
	}
	defer rows.Close()
	read := map[string]betRow{}
	for rows.Next() {
		var id string
		var row betRow
		if err := rows.Scan(&id, &row.Status, &row.Settled, &row.ResultVersion, &row.Payout, &row.Moved, &row.Manual, &row.Outcome); err != nil {
			return nil, err
		}
		read[id] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the settlements of the bets of the run: %w", err)
	}
	return read, nil
}

// selectionResults are the versions of the result of one selection: its
// outcome by every version, the moment each version was written, and its
// latest version.
type selectionResults struct {
	outcomes map[int64]commonv1.Outcome
	at       map[int64]time.Time
	latest   int64
}

// measureSettlement judges the bets of the run at the end: placed are the
// bets accepted with their selection, their stake and their odds; results
// the versions of the results the harness read; rows the bets as the
// database has them; applied the BetSettlementApplied the harness read, in
// the order of their partition; manual the outcomes the bets settled by
// hand through BFF were given.
//
// A bet is unsettled at the end when it is not voided and is not settled by
// the latest version of its selection's result, or, settled by hand, does
// not keep the hand's latch and outcome. A bet's money is wrong when what
// its ledger moved on the player's cash and debt, or the payout it keeps, is
// not the target: the stake for a voided bet, the hand's payout for one
// settled by hand, the applied version's payout for a settled one, and
// nothing for a bet that is neither.
func measureSettlement(
	placed map[string]acceptedBet, results []measure.ResultRecord, rows map[string]betRow,
	applied []measure.AppliedRecord, manual map[string]commonv1.Outcome,
) measure.SettlementMeasured {
	var m measure.SettlementMeasured
	problem := func(format string, args ...any) {
		if m.FirstProblem == "" {
			m.FirstProblem = fmt.Sprintf(format, args...)
		}
	}
	selections := resultVersions(&m, results)
	for _, id := range slices.Sorted(maps.Keys(placed)) {
		bet := placed[id]
		row, found := rows[id]
		if !found {
			m.UnsettledEnd++
			problem("the bet %s is not in the database", id)
			continue
		}
		if outcome, byHand := manual[id]; byHand {
			measureManual(&m, id, bet, row, outcome, problem)
			continue
		}
		judged := settledBet{id: id, bet: bet, row: row, result: selections[bet.selection], voided: row.Status == "voided"}
		judged.measureSettlement(&m, problem)
		judged.measureMoney(&m, problem)
	}
	m.LatencyMs = measure.Percentiles(measureApplied(&m, placed, applied, selections, problem))
	return m
}

// resultVersions gathers the versions of every selection's result and counts
// the results read and the corrections among them.
func resultVersions(m *measure.SettlementMeasured, results []measure.ResultRecord) map[string]*selectionResults {
	selections := map[string]*selectionResults{}
	for _, r := range results {
		m.Results++
		if r.Version > 1 {
			m.Corrections++
		}
		for selection, o := range r.Outcomes {
			v := selections[selection]
			if v == nil {
				v = &selectionResults{outcomes: map[int64]commonv1.Outcome{}, at: map[int64]time.Time{}}
				selections[selection] = v
			}
			v.outcomes[r.Version] = o
			if _, seen := v.at[r.Version]; !seen {
				v.at[r.Version] = r.At
			}
			v.latest = max(v.latest, r.Version)
		}
	}
	return selections
}

// settledBet is one bet of the run at the end: what the harness knows of it,
// what the database holds and the versions of its selection's result, nil
// when the harness read none.
type settledBet struct {
	id     string
	bet    acceptedBet
	row    betRow
	result *selectionResults
	voided bool
}

// measureSettlement counts the bet as settled, voided or unsettled at the
// end.
func (s settledBet) measureSettlement(m *measure.SettlementMeasured, problem func(string, ...any)) {
	switch {
	case s.voided && s.row.Settled:
		m.VoidedAfter++
	case s.voided:
		m.VoidedBefore++
	case s.result == nil:
		m.UnsettledEnd++
		problem("no result of the selection %s of the bet %s was read from %s", s.bet.selection, s.id, measure.ResultsTopic)
	case !s.row.Settled || s.row.ResultVersion != s.result.latest:
		m.UnsettledEnd++
		problem("the bet %s is %s by version %d of its result, the latest is %d", s.id, s.row.Status, s.row.ResultVersion, s.result.latest)
	default:
		m.Settled++
	}
}

// measureMoney compares the payout the bet keeps and what its ledger moved
// with the target of its settlement.
func (s settledBet) measureMoney(m *measure.SettlementMeasured, problem func(string, ...any)) {
	target := "0"
	switch {
	case s.voided:
		target = s.bet.stake
	case s.row.Settled:
		payout, err := settledPayout(s.result, s.row.ResultVersion, s.bet)
		if err != nil {
			m.MoneyMismatches++
			problem("the bet %s: %v", s.id, err)
			return
		}
		if !sameAmount(s.row.Payout, payout.String()) {
			m.MoneyMismatches++
			problem("the bet %s keeps the payout %s, version %d of its result pays %s", s.id, s.row.Payout, s.row.ResultVersion, payout)
			return
		}
		target = payout.String()
	}
	if !sameAmount(s.row.Moved, target) {
		m.MoneyMismatches++
		problem("the ledger moved %s on the cash and the debt for the bet %s (%s), want %s", s.row.Moved, s.id, s.row.Status, target)
	}
}

// measureApplied checks that the versions applied to a bet only grow — they
// come by its player, one partition, in the order wallet-service applied
// them — counts the bets settled more than once and returns the latency of
// every version applied. A settlement by hand applies no result: it carries
// the version of the last one, and the order of the versions is not its own.
func measureApplied(
	m *measure.SettlementMeasured, placed map[string]acceptedBet, applied []measure.AppliedRecord,
	selections map[string]*selectionResults, problem func(string, ...any),
) []time.Duration {
	last := map[string]int64{}
	count := map[string]int{}
	var latencies []time.Duration
	for _, a := range applied {
		bet, ours := placed[a.Bet]
		if !ours || a.Manual {
			continue
		}
		if previous, seen := last[a.Bet]; seen && a.ResultVersion <= previous {
			m.StaleApplied++
			problem("version %d of the result was applied to the bet %s after version %d", a.ResultVersion, a.Bet, previous)
		}
		last[a.Bet] = max(last[a.Bet], a.ResultVersion)
		count[a.Bet]++
		if result := selections[bet.selection]; result != nil {
			if written, found := result.at[a.ResultVersion]; found {
				latencies = append(latencies, max(a.At.Sub(written), 0))
			}
		}
	}
	for _, n := range count {
		if n > 1 {
			m.Resettled++
		}
	}
	return latencies
}

// measureManual judges a bet settled by hand through BFF with the outcome:
// it keeps the latch, the outcome and its payout, whatever result came
// after, and the ledger moved that payout for it on the cash and the debt
// of its player.
func measureManual(m *measure.SettlementMeasured, id string, bet acceptedBet, row betRow, outcome commonv1.Outcome, problem func(string, ...any)) {
	want := strings.ToLower(strings.TrimPrefix(outcome.String(), "OUTCOME_"))
	if !row.Manual || !row.Settled || row.Status != "settled" || row.Outcome != want {
		m.UnsettledEnd++
		problem("the bet %s, settled by hand %s, is %s with the outcome %q, by hand %t", id, want, row.Status, row.Outcome, row.Manual)
		return
	}
	if row.ResultVersion == 0 {
		m.ManualBefore++
	} else {
		m.ManualAfter++
	}
	payout, err := payoutOf(outcome, bet.stake, bet.odds)
	if err != nil {
		m.MoneyMismatches++
		problem("the bet %s: %v", id, err)
		return
	}
	if !sameAmount(row.Payout, payout.String()) || !sameAmount(row.Moved, payout.String()) {
		m.MoneyMismatches++
		problem("the bet %s, settled by hand %s, keeps the payout %s and the ledger moved %s, want %s", id, want, row.Payout, row.Moved, payout)
	}
}

// settledPayout is what the bet pays by the version of its result.
func settledPayout(result *selectionResults, version int64, bet acceptedBet) (money.Amount, error) {
	if result == nil {
		return money.Amount{}, fmt.Errorf("settled by version %d of a result the harness did not read", version)
	}
	outcome, known := result.outcomes[version]
	if !known {
		return money.Amount{}, fmt.Errorf("settled by version %d of its result, which the harness did not read", version)
	}
	return payoutOf(outcome, bet.stake, bet.odds)
}

// payoutOf is what a bet pays in all under an outcome: the stake times the
// odds for a win, the digits past the 18th dropped; nothing for a loss; the
// stake for a void.
func payoutOf(outcome commonv1.Outcome, stake, odds string) (money.Amount, error) {
	s, err := money.Parse(stake)
	if err != nil {
		return money.Amount{}, err
	}
	switch outcome {
	case commonv1.Outcome_OUTCOME_WIN:
		o, err := money.ParseOdds(odds)
		if err != nil {
			return money.Amount{}, err
		}
		return s.MulTrunc(o)
	case commonv1.Outcome_OUTCOME_LOSE:
		return money.Amount{}, nil
	case commonv1.Outcome_OUTCOME_VOID:
		return s, nil
	default:
		return money.Amount{}, fmt.Errorf("the outcome %s", outcome)
	}
}

// sameAmount reports whether two decimal strings are one amount: "25" and
// "25.000000000000000000" are.
func sameAmount(a, b string) bool {
	x, err := money.Parse(a)
	if err != nil {
		return false
	}
	y, err := money.Parse(b)
	if err != nil {
		return false
	}
	return x.Cmp(y) == 0
}

// JudgeSettlement waits, settledWait at most, until every bet of the run is
// settled by the latest version of its result or voided, with its money;
// then it stops the voids and reads the bets once more. results reads what
// the harness has of feed.results.
func (b *Bets) JudgeSettlement(ctx context.Context, results func() []measure.ResultRecord) (measure.SettlementMeasured, error) {
	placed := b.load.Tally.acceptedByPlayers()
	deadline := time.Now().Add(settledWait)
	for {
		rows, err := readBetRows(ctx, b.pool, b.load.brand)
		if err == nil {
			m := measureSettlement(placed, results(), rows, b.events.appliedSoFar(), b.voids.settledByHand())
			if m.UnsettledEnd == 0 && m.MoneyMismatches == 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			break
		}
		if !harness.Sleep(ctx, settledEvery) {
			return measure.SettlementMeasured{}, harness.ErrInterrupted
		}
	}
	b.stopVoiding()
	rows, err := readBetRows(ctx, b.pool, b.load.brand)
	if err != nil {
		return measure.SettlementMeasured{}, err
	}
	return measureSettlement(placed, results(), rows, b.events.appliedSoFar(), b.voids.settledByHand()), nil
}
