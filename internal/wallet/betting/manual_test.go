package betting

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The settlement by hand (DEC-100168, AC-100009): the latch
// manual_settlement_at and the money to the payout of the outcome by the
// signed difference, in one transaction; a repeat with the same outcome
// moves nothing; another outcome and a voided bet are refused; a result of
// the feed that comes later is skipped as manual.

// settleByHand settles the bet of the brand of the fixture by hand, as BFF
// does for a member of staff: with no player.
func (f *fixture) settleByHand(bet uuid.UUID, outcome commonv1.Outcome) (*betv1.Bet, error) {
	response, err := f.client.SettleBetManually(f.ctx, &walletv1.SettleBetManuallyRequest{
		BrandId: f.brand.String(), BetId: bet.String(), Outcome: outcome,
	})
	return response.GetBet(), err
}

// appliedEvents reads the BetSettlementApplied of the bet in the outbox, in
// the order they were written.
func (f *fixture) appliedEvents(bet uuid.UUID) []*betv1.BetSettlementApplied {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox_events WHERE event_type = 'pocketbook.bet.v1.BetSettlementApplied' ORDER BY seq`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var events []*betv1.BetSettlementApplied
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			f.t.Fatal(err)
		}
		event := &betv1.BetSettlementApplied{}
		if err := proto.Unmarshal(payload, event); err != nil {
			f.t.Fatal(err)
		}
		if event.GetBetId() == bet.String() {
			events = append(events, event)
		}
	}
	return events
}

// A bet without a settlement settled by hand gets its first settlement under
// the key manual:<bet_id>: the stake leaves the hold, the payout of the
// outcome reaches the cash, the latches settled_at and manual_settlement_at
// are set, the version of the result stays 0, and BetSettlementApplied says
// manual. A repeat with the same outcome answers the bet and writes nothing;
// another outcome is FAILED_PRECONDITION ALREADY_SETTLED_MANUALLY.
func TestASettlementByHandOfABetWithoutAResult(t *testing.T) {
	for _, tt := range []struct {
		outcome    commonv1.Outcome
		payout     string
		cash, hold string
		kind       string
	}{
		{outcome: commonv1.Outcome_OUTCOME_WIN, payout: "25", cash: "1015", hold: "0", kind: "win"},
		{outcome: commonv1.Outcome_OUTCOME_LOSE, payout: "0", cash: "990", hold: "0", kind: "loss"},
		{outcome: commonv1.Outcome_OUTCOME_VOID, payout: "10", cash: "1000", hold: "0", kind: "win"},
	} {
		t.Run(tt.outcome.String(), func(t *testing.T) {
			f := newFixture(t)
			bet := f.placeAt(f.player, "10", "2.5")
			settled, err := f.settleByHand(bet, tt.outcome)
			if err != nil {
				t.Fatal(err)
			}
			if settled.GetStatus() != betv1.BetStatus_BET_STATUS_SETTLED || settled.GetManualSettlementAt() == nil || settled.GetSettledAt() == nil ||
				settled.GetOutcome() != tt.outcome || settled.GetPayout() != tt.payout || settled.GetResultVersion() != 0 {
				t.Fatalf("the bet is %v, want settled by hand %s with the payout %s and result version 0", settled, tt.outcome, tt.payout)
			}
			if cash, hold, _ := f.balances(f.player); cash != tt.cash || hold != tt.hold {
				t.Errorf("cash %s, hold %s; want %s, %s", cash, hold, tt.cash, tt.hold)
			}
			if got := f.operationsOf(bet); len(got) != 2 || !strings.HasPrefix(got[1], tt.kind+" ") {
				t.Errorf("the operations of the bet are %v, want hold and %s", got, tt.kind)
			}
			if n := f.count(`SELECT count(*) FROM wallet.ledger_tx WHERE idempotency_key = $1`, "manual:"+bet.String()); n != 1 {
				t.Errorf("%d operations under the key manual:<bet_id>, want 1", n)
			}
			events := f.appliedEvents(bet)
			if len(events) != 1 || !events[0].GetManual() || events[0].GetResultVersion() != 0 || events[0].GetEnvelope().GetEntityVersion() != 2 ||
				events[0].GetPayout() != tt.payout {
				t.Errorf("BetSettlementApplied %v, want one, manual, of version 2 with the payout %s", events, tt.payout)
			}

			written := f.written()
			again, err := f.settleByHand(bet, tt.outcome)
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(again, settled) {
				t.Errorf("the repeat answered %v, want %v", again, settled)
			}
			if f.written() != written {
				t.Errorf("the repeat wrote %+v, want nothing over %+v", f.written(), written)
			}
			other := commonv1.Outcome_OUTCOME_LOSE
			if tt.outcome == other {
				other = commonv1.Outcome_OUTCOME_WIN
			}
			_, err = f.settleByHand(bet, other)
			if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != ReasonAlreadySettledManually {
				t.Errorf("another outcome got %v, want FAILED_PRECONDITION %s", err, ReasonAlreadySettledManually)
			}
			if f.written() != written {
				t.Errorf("another outcome wrote %+v, want nothing over %+v", f.written(), written)
			}
		})
	}
}

// A bet settled by the feed and then by hand is moved to the payout of the
// hand by the signed difference, and keeps the version of the result it
// had; a later version of the result is skipped with the reason manual and
// moves nothing. A bet settled by hand before its result skips the result
// the same way. The repeat of the hand moves nothing in either.
func TestTheResultsAfterTheHandAreSkipped(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()

	afterFeed := f.placeAt(f.player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(afterFeed, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}
	if cash, _, _ := f.balances(f.player); cash != "1015" {
		t.Fatalf("cash %s after the win, want 1015", cash)
	}
	settled, err := f.settleByHand(afterFeed, commonv1.Outcome_OUTCOME_LOSE)
	if err != nil {
		t.Fatal(err)
	}
	if settled.GetResultVersion() != 1 || settled.GetPayout() != "0" || settled.GetOutcome() != commonv1.Outcome_OUTCOME_LOSE {
		t.Errorf("the bet is %v, want lost by hand with result version 1", settled)
	}
	if cash, _, _ := f.balances(f.player); cash != "990" {
		t.Errorf("cash %s after the hand took the win back, want 990", cash)
	}

	beforeFeed := f.placeAt(f.player, "10", "2.5")
	if _, err := f.settleByHand(beforeFeed, commonv1.Outcome_OUTCOME_WIN); err != nil {
		t.Fatal(err)
	}
	if cash, _, _ := f.balances(f.player); cash != "1005" {
		t.Errorf("cash %s after the second bet won by hand, want 1005", cash)
	}

	manualBefore := testutil.ToFloat64(settler.skipped.WithLabelValues(skippedManual))
	written := f.written()
	for _, late := range []*struct {
		bet     uuid.UUID
		version int64
	}{{afterFeed, 2}, {beforeFeed, 1}} {
		if err := settler.Apply(f.ctx, f.settledEvent(late.bet, f.player, late.version, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
			t.Fatal(err)
		}
	}
	if got := testutil.ToFloat64(settler.skipped.WithLabelValues(skippedManual)) - manualBefore; got != 2 {
		t.Errorf("settlement_skipped_total{reason=manual} grew by %v, want 2", got)
	}
	// The rows of the inbox are the two events; nothing else is written.
	if after := f.written(); after != written {
		t.Errorf("the late results wrote %+v, want nothing over %+v", after, written)
	}
	if cash, _, _ := f.balances(f.player); cash != "1005" {
		t.Errorf("cash %s after the late results, want 1005", cash)
	}
	if got := f.betState(beforeFeed); got.resultVersion != 0 || got.outcome != "win" {
		t.Errorf("the bet settled by hand before its result is %+v, want version 0 and win", got)
	}
}

// A voided bet is not settled by hand: FAILED_PRECONDITION BET_VOIDED, and
// nothing moves. A bet settled by hand is voided as any settled bet: its
// money goes back to its stake, and the hand again on it is BET_VOIDED
// too. A bet of another brand or player is NOT_FOUND.
func TestASettlementByHandAndTheVoid(t *testing.T) {
	f := newFixture(t)
	voided := f.placeAt(f.player, "10", "2.5")
	if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: voided.String()}); err != nil {
		t.Fatal(err)
	}
	written := f.written()
	_, err := f.settleByHand(voided, commonv1.Outcome_OUTCOME_WIN)
	if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != ReasonBetVoided {
		t.Errorf("a voided bet got %v, want FAILED_PRECONDITION %s", err, ReasonBetVoided)
	}
	if f.written() != written {
		t.Errorf("the refusal wrote %+v, want nothing over %+v", f.written(), written)
	}

	byHand := f.placeAt(f.player, "10", "2.5")
	if _, err := f.settleByHand(byHand, commonv1.Outcome_OUTCOME_WIN); err != nil {
		t.Fatal(err)
	}
	response, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: byHand.String()})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetBet().GetStatus() != betv1.BetStatus_BET_STATUS_VOIDED || response.GetBet().GetManualSettlementAt() == nil {
		t.Errorf("the void answered %v, want voided with the latch of the hand", response.GetBet())
	}
	if cash, _, _ := f.balances(f.player); cash != "1000" {
		t.Errorf("cash %s after the two bets were voided, want 1000", cash)
	}
	// The void wins over the latch of the hand: a repeat of the hand with
	// its own outcome, or another, on the bet voided after it is BET_VOIDED,
	// never the answer of a repeat, and moves nothing.
	written = f.written()
	for _, outcome := range []commonv1.Outcome{commonv1.Outcome_OUTCOME_WIN, commonv1.Outcome_OUTCOME_LOSE} {
		_, err := f.settleByHand(byHand, outcome)
		if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != ReasonBetVoided {
			t.Errorf("the hand %s again on a bet voided after it got %v, want FAILED_PRECONDITION %s", outcome, err, ReasonBetVoided)
		}
	}
	if f.written() != written {
		t.Errorf("the hand on a voided bet wrote %+v, want nothing over %+v", f.written(), written)
	}

	for _, tt := range []struct {
		name string
		req  *walletv1.SettleBetManuallyRequest
		want codes.Code
	}{
		{name: "another brand", req: &walletv1.SettleBetManuallyRequest{BrandId: uuid.Must(uuid.NewV7()).String(), BetId: byHand.String(), Outcome: commonv1.Outcome_OUTCOME_WIN}, want: codes.NotFound},
		{name: "another player", req: &walletv1.SettleBetManuallyRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), BetId: byHand.String(), Outcome: commonv1.Outcome_OUTCOME_WIN}, want: codes.NotFound},
		{name: "no outcome", req: &walletv1.SettleBetManuallyRequest{BrandId: f.brand.String(), BetId: byHand.String()}, want: codes.InvalidArgument},
		{name: "no bet", req: &walletv1.SettleBetManuallyRequest{BrandId: f.brand.String(), BetId: "x", Outcome: commonv1.Outcome_OUTCOME_WIN}, want: codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.client.SettleBetManually(f.ctx, tt.req); status.Code(err) != tt.want {
				t.Errorf("got %v, want %s", err, tt.want)
			}
		})
	}
}

// The table keeps the latch of the hand with the bet: a bet settled by hand
// is settled, and version 0 of a result is only that of a bet settled by
// hand (MEC-BET-STATUS, «Что держит база»).
func TestTheTableKeepsTheLatchOfTheHand(t *testing.T) {
	f := newFixture(t)
	bet := f.placeAt(f.player, "10", "2.5")
	for _, tt := range []struct{ name, statement string }{
		{name: "the latch of the hand without settled_at", statement: `UPDATE bet.bets SET manual_settlement_at = now() WHERE id = $1`},
		{name: "version 0 of a result without the hand", statement: `UPDATE bet.bets SET settled_at = now(), status = 'settled', outcome = 'win', result_version = 0, payout = 25 WHERE id = $1`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.pool.Exec(f.ctx, tt.statement, bet); err == nil {
				t.Error("the table let the row in")
			}
		})
	}
	if _, err := f.pool.Exec(f.ctx, `UPDATE bet.bets SET settled_at = now(), manual_settlement_at = now(), status = 'settled', outcome = 'win', result_version = 0, payout = 25 WHERE id = $1`, bet); err != nil {
		t.Errorf("a bet settled by hand with version 0 of a result was refused: %v", err)
	}
}

// The entries of a bet on the accounts of its player sum to what the bet
// gave the player in all: the payout less the stake for a settled bet,
// whoever settled it, nothing for a voided one or one that waits for its
// result (AC-100010). The entries of the player list the deposit too.
func TestTheEntriesOfABetSumToItsTotal(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	won := f.placeAt(f.player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(won, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}
	resettled := f.placeAt(f.player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(resettled, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.settleByHand(resettled, commonv1.Outcome_OUTCOME_LOSE); err != nil {
		t.Fatal(err)
	}
	byHand := f.placeAt(f.player, "10", "3")
	if _, err := f.settleByHand(byHand, commonv1.Outcome_OUTCOME_WIN); err != nil {
		t.Fatal(err)
	}
	voided := f.placeAt(f.player, "10", "2.5")
	if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: voided.String()}); err != nil {
		t.Fatal(err)
	}
	waiting := f.placeAt(f.player, "10", "2.5")

	for _, tt := range []struct {
		name       string
		bet        uuid.UUID
		total      string
		operations int
		manual     bool
	}{
		{name: "won by the feed", bet: won, total: "15", operations: 2},
		{name: "won by the feed, lost by hand", bet: resettled, total: "-10", operations: 3, manual: true},
		{name: "won by hand", bet: byHand, total: "20", operations: 2, manual: true},
		{name: "voided", bet: voided, total: "0", operations: 2},
		{name: "waiting for its result", bet: waiting, total: "0", operations: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			response, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), BetId: tt.bet.String()})
			if err != nil {
				t.Fatal(err)
			}
			if len(response.GetOperations()) != tt.operations {
				t.Fatalf("%d operations, want %d: %v", len(response.GetOperations()), tt.operations, response.GetOperations())
			}
			var sum money.Amount
			manual := false
			for _, op := range response.GetOperations() {
				if op.GetBetId() != tt.bet.String() || op.GetCurrency() != "USD" {
					t.Errorf("the operation %v is not of the bet in USD", op)
				}
				manual = manual || op.GetManual()
				for _, entry := range op.GetEntries() {
					if entry.GetAccount() != "cash" && entry.GetAccount() != "hold" && entry.GetAccount() != "debt" {
						t.Errorf("an entry on the account %s, want only those of the player", entry.GetAccount())
					}
					sum = sum.Add(mustAmount(entry.GetAmount()))
				}
			}
			if sum.Cmp(mustAmount(tt.total)) != 0 {
				t.Errorf("the entries of the bet sum to %s, want %s", sum, tt.total)
			}
			if manual != tt.manual {
				t.Errorf("an operation by hand among them: %t, want %t", manual, tt.manual)
			}
		})
	}

	// The player's own bet with its player named; the bet of another
	// player is NOT_FOUND, as is the bet of another brand.
	if _, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), BetId: won.String()}); err != nil {
		t.Errorf("the player's own bet: %v", err)
	}
	if _, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), BetId: won.String()}); status.Code(err) != codes.NotFound {
		t.Errorf("the bet of another player got %v, want NOT_FOUND", err)
	}
	if _, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: uuid.Must(uuid.NewV7()).String(), BetId: won.String()}); status.Code(err) != codes.NotFound {
		t.Errorf("the bet of another brand got %v, want NOT_FOUND", err)
	}
	if _, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String()}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no bet and no player got %v, want INVALID_ARGUMENT", err)
	}

	// The operations of the player, two a page, the newest first: the
	// deposit of the fixture last.
	var kinds []string
	token := ""
	for page := 0; ; page++ {
		response, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), PageSize: 2, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		if len(response.GetOperations()) > 2 || page > 10 {
			t.Fatalf("page %d has %d operations, want 2 at most", page, len(response.GetOperations()))
		}
		for _, op := range response.GetOperations() {
			kinds = append(kinds, op.GetKind())
		}
		if token = response.GetNextPageToken(); token == "" {
			break
		}
	}
	// 5 holds, 2 wins of the feed, the resettlement and the win by hand, the
	// release, and the deposit.
	if len(kinds) != 11 || kinds[len(kinds)-1] != "deposit" {
		t.Errorf("the operations of the player are %v, want 11 ending with the deposit", kinds)
	}
}

// ListBets filters by the status of a bet and by the period of its
// acceptance, for a player and for the brand (DEC-100169).
func TestListBetsFiltersByStatusAndPeriod(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	accepted := f.placeAt(f.player, "10", "2.5")
	settled := f.placeAt(f.player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(settled, f.player, 1, commonv1.Outcome_OUTCOME_LOSE, "0")); err != nil {
		t.Fatal(err)
	}
	voided := f.placeAt(f.player, "10", "2.5")
	if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: voided.String()}); err != nil {
		t.Fatal(err)
	}
	read := func(req *walletv1.ListBetsRequest) []string {
		t.Helper()
		req.BrandId = f.brand.String()
		response, err := f.client.ListBets(f.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, bet := range response.GetBets() {
			ids = append(ids, bet.GetBetId())
		}
		return ids
	}
	got, err := f.client.GetBet(f.ctx, &walletv1.GetBetRequest{BrandId: f.brand.String(), BetId: settled.String()})
	if err != nil {
		t.Fatal(err)
	}
	settledAt := got.GetBet().GetAcceptedAt()
	for _, player := range []string{"", f.player.String()} {
		for _, tt := range []struct {
			name string
			req  *walletv1.ListBetsRequest
			want []string
		}{
			{name: "every status", req: &walletv1.ListBetsRequest{}, want: []string{voided.String(), settled.String(), accepted.String()}},
			{name: "accepted", req: &walletv1.ListBetsRequest{Status: betv1.BetStatus_BET_STATUS_ACCEPTED}, want: []string{accepted.String()}},
			{name: "settled", req: &walletv1.ListBetsRequest{Status: betv1.BetStatus_BET_STATUS_SETTLED}, want: []string{settled.String()}},
			{name: "voided", req: &walletv1.ListBetsRequest{Status: betv1.BetStatus_BET_STATUS_VOIDED}, want: []string{voided.String()}},
			{name: "from the second", req: &walletv1.ListBetsRequest{AcceptedFrom: settledAt}, want: []string{voided.String(), settled.String()}},
			{name: "before the second", req: &walletv1.ListBetsRequest{AcceptedTo: settledAt}, want: []string{accepted.String()}},
			{name: "the second alone", req: &walletv1.ListBetsRequest{AcceptedFrom: settledAt, AcceptedTo: got.GetBet().GetSettledAt()}, want: []string{settled.String()}},
		} {
			t.Run(tt.name+" of the player "+player, func(t *testing.T) {
				tt.req.PlayerId = player
				if ids := read(tt.req); !equalStrings(ids, tt.want) {
					t.Errorf("listed %v, want %v", ids, tt.want)
				}
			})
		}
	}
	if _, err := f.client.ListBets(f.ctx, &walletv1.ListBetsRequest{BrandId: f.brand.String(), Status: betv1.BetStatus(9)}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("an unknown status got %v, want INVALID_ARGUMENT", err)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The statements of the settlements of the feed keep a bet settled by hand
// out by themselves, a second line behind the check under the lock of the
// bet: the first settlement changes no row of a bet settled by hand before
// its result, and a later version of the result none of a bet settled by
// hand after one (DEC-100168).
func TestTheStatementsOfTheFeedPassABetSettledByHand(t *testing.T) {
	f := newFixture(t)
	settler := f.newSettler()
	queries := betdb.New()

	beforeResult := f.placeAt(f.player, "10", "2.5")
	if _, err := f.settleByHand(beforeResult, commonv1.Outcome_OUTCOME_LOSE); err != nil {
		t.Fatal(err)
	}
	afterResult := f.placeAt(f.player, "10", "2.5")
	if err := settler.Apply(f.ctx, f.settledEvent(afterResult, f.player, 1, commonv1.Outcome_OUTCOME_WIN, "25")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.settleByHand(afterResult, commonv1.Outcome_OUTCOME_VOID); err != nil {
		t.Fatal(err)
	}
	statesBefore := []betState{f.betState(beforeResult), f.betState(afterResult)}

	_, err := queries.SettleBet(f.ctx, f.pool, betdb.SettleBetParams{
		ID: beforeResult, Status: string(StatusSettled), Outcome: string(OutcomeWin), ResultVersion: 1, Payout: mustAmount("25"),
	})
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("SettleBet on a bet settled by hand: %v, want no row", err)
	}
	_, err = queries.ResettleBet(f.ctx, f.pool, betdb.ResettleBetParams{
		ID: afterResult, Outcome: string(OutcomeLose), ResultVersion: 2, Payout: mustAmount("0"),
	})
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("ResettleBet on a bet settled by hand: %v, want no row", err)
	}
	if after := []betState{f.betState(beforeResult), f.betState(afterResult)}; after[0] != statesBefore[0] || after[1] != statesBefore[1] {
		t.Errorf("the bets are %+v after the statements, want %+v", after, statesBefore)
	}
}

// The owner of the accounts of the house is no player: GET /entries for it,
// which any member of staff of the brand could ask, is INVALID_ARGUMENT and
// lists nothing of the brand. The operations of a player list none of the
// entries of the house that balance them.
func TestTheHouseHasNoEntriesToList(t *testing.T) {
	f := newFixture(t)
	f.placeAt(f.player, "10", "2.5")
	for _, owner := range []string{"00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000000"} {
		_, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), PlayerId: owner})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("the entries of %s got %v, want INVALID_ARGUMENT", owner, err)
		}
	}
	response, err := f.client.ListEntries(f.ctx, &walletv1.ListEntriesRequest{BrandId: f.brand.String(), PlayerId: f.player.String()})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetOperations()) != 2 {
		t.Errorf("the player has %d operations, want its deposit and its hold", len(response.GetOperations()))
	}
	for _, op := range response.GetOperations() {
		for _, entry := range op.GetEntries() {
			if strings.HasPrefix(entry.GetAccount(), "house") {
				t.Errorf("the operation %s lists the entry of the house %s", op.GetKind(), entry.GetAccount())
			}
		}
	}
}
