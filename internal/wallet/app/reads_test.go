package app_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// GetBet answers the bet as PlaceBet did, to its player and to the brand's
// staff, and to no one else.
func TestGetBet(t *testing.T) {
	f := newFixture(t)
	placed, err := f.place(f.request())
	if err != nil {
		t.Fatal(err)
	}
	bet := placed.GetAccepted().GetBet()

	tests := []struct {
		name     string
		req      *walletv1.GetBetRequest
		wantCode codes.Code
	}{
		{"of the player", &walletv1.GetBetRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), BetId: bet.GetBetId()}, codes.OK},
		{"for a member of staff of the brand", &walletv1.GetBetRequest{BrandId: f.brand.String(), BetId: bet.GetBetId()}, codes.OK},
		{"of another player", &walletv1.GetBetRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), BetId: bet.GetBetId()}, codes.NotFound},
		{"of another brand", &walletv1.GetBetRequest{BrandId: uuid.Must(uuid.NewV7()).String(), BetId: bet.GetBetId()}, codes.NotFound},
		{"a bet that is no UUID", &walletv1.GetBetRequest{BrandId: f.brand.String(), BetId: "7"}, codes.InvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.client.GetBet(f.ctx, tt.req)
			if status.Code(err) != tt.wantCode {
				t.Fatalf("GetBet = %v, want %s", err, tt.wantCode)
			}
			if err == nil && !proto.Equal(got.GetBet(), bet) {
				t.Errorf("GetBet = %v, want the bet as PlaceBet answered it, %v", got.GetBet(), bet)
			}
		})
	}
}

// ListBets pages through the player's bets, or the brand's for a member of
// staff, two a page, the newest first.
func TestListBets_pages(t *testing.T) {
	f := newFixture(t)
	var placed []string
	for range 5 {
		response, err := f.place(f.withStake(f.request(), "1"))
		if err != nil {
			t.Fatal(err)
		}
		placed = append(placed, response.GetAccepted().GetBet().GetBetId())
	}
	// A bet of another player of the brand: only staff sees it.
	other := uuid.Must(uuid.NewV7())
	f.setPlayer(other, 1, active, "", false)
	f.deposit(other, "USD", "10")
	req := f.request()
	req.PlayerId = other.String()
	f.mustAccept(req)

	for _, tt := range []struct {
		name   string
		player string
		want   int
	}{
		{"the player", f.player.String(), 5},
		{"a member of staff", "", 6},
	} {
		t.Run(tt.name, func(t *testing.T) {
			seen := f.readBetPages(t, tt.player)
			if len(seen) != tt.want {
				t.Fatalf("%d bets over the pages, want %d", len(seen), tt.want)
			}
			newestFirst(t, seen)
			if tt.player != "" && seen[0].GetBetId() != placed[len(placed)-1] {
				t.Errorf("the first bet is %s, want the last one placed, %s", seen[0].GetBetId(), placed[len(placed)-1])
			}
		})
	}

	if _, err := f.client.ListBets(f.ctx, &walletv1.ListBetsRequest{BrandId: f.brand.String(), PageToken: "not a token"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListBets with a token it did not give = %v, want INVALID_ARGUMENT", err)
	}
}

// readBetPages reads the player's bets page after page, two a page, and
// fails the test on a page with more.
func (f *fixture) readBetPages(t *testing.T, player string) []*betv1.Bet {
	t.Helper()
	var seen []*betv1.Bet
	token := ""
	for page := 0; ; page++ {
		response, err := f.client.ListBets(f.ctx, &walletv1.ListBetsRequest{
			BrandId: f.brand.String(), PlayerId: player, PageSize: 2, PageToken: token,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(response.GetBets()) > 2 {
			t.Fatalf("page %d has %d bets, want 2 at most", page, len(response.GetBets()))
		}
		seen = append(seen, response.GetBets()...)
		if token = response.GetNextPageToken(); token == "" {
			return seen
		}
	}
}

// newestFirst fails the test unless every bet is older than the one before
// it, the id deciding between two of one moment.
func newestFirst(t *testing.T, bets []*betv1.Bet) {
	t.Helper()
	for i := 1; i < len(bets); i++ {
		newer, older := bets[i-1].GetAcceptedAt().AsTime(), bets[i].GetAcceptedAt().AsTime()
		sameMoment := newer.Equal(older)
		if newer.Before(older) || (sameMoment && bets[i-1].GetBetId() < bets[i].GetBetId()) {
			t.Errorf("bet %d is not older than bet %d: the newest come first", i, i-1)
		}
	}
}

// GetBalance reads the balances, and Deposit keeps its key: a repeat gets
// the first answer, another request under the key is refused, and a key
// that ran out does not let the deposit in again.
func TestBalances_deposits(t *testing.T) {
	f := newFixture(t)
	f.deposit(f.player, "EUR", "5.5")
	f.mustAccept(f.request())

	f.checkBalances(t)
	deposit := f.checkDepositRepeat(t)
	f.checkDepositKeys(t, deposit)
}

func (f *fixture) checkBalances(t *testing.T) {
	t.Helper()
	all, err := f.client.GetBalance(f.ctx, &walletv1.GetBalanceRequest{BrandId: f.brand.String(), PlayerId: f.player.String()})
	if err != nil {
		t.Fatal(err)
	}
	want := []*walletv1.Balance{
		{Currency: "EUR", Available: "5.5", Held: "0"},
		{Currency: "USD", Available: "990", Held: "10"},
	}
	if len(all.GetBalances()) != len(want) || all.GetBalance() != nil {
		t.Fatalf("GetBalance without a currency = %v, want the balances %v and no single one", all, want)
	}
	for i := range want {
		if !proto.Equal(all.GetBalances()[i], want[i]) {
			t.Errorf("balance %d = %v, want %v", i, all.GetBalances()[i], want[i])
		}
	}

	none, err := f.client.GetBalance(f.ctx, &walletv1.GetBalanceRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), Currency: "USDT"})
	if err != nil || !proto.Equal(none.GetBalance(), &walletv1.Balance{Currency: "USDT", Available: "0", Held: "0"}) {
		t.Errorf("GetBalance in a currency the player never had = %v, %v; want zero", none, err)
	}
	if _, err := f.client.GetBalance(f.ctx, &walletv1.GetBalanceRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), Currency: "GBP"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetBalance in a currency the service does not take = %v, want INVALID_ARGUMENT", err)
	}
}

// checkDepositRepeat makes a deposit, then a bet, then the deposit again:
// the repeat moves no money, writes no event and gets the first answer,
// though the balance has moved since. It returns the deposit.
func (f *fixture) checkDepositRepeat(t *testing.T) *walletv1.DepositRequest {
	t.Helper()
	deposit := &walletv1.DepositRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), IdempotencyKey: "top-up-1", Amount: "20", Currency: "USD"}
	first, err := f.client.Deposit(f.ctx, deposit)
	if err != nil {
		t.Fatal(err)
	}
	f.mustAccept(f.request())
	events := f.count(`SELECT count(*) FROM outbox_events`)
	again, err := f.client.Deposit(f.ctx, deposit)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(first, again) || first.GetBalance().GetAvailable() != "1010" {
		t.Errorf("the deposit and its repeat = %v and %v, want the first answer, 1010 available, both times", first, again)
	}
	if got := f.count(`SELECT count(*) FROM outbox_events`); got != events {
		t.Errorf("%d events after the repeat, want the %d before it", got, events)
	}
	if cash := f.cash(); cash != "1000" {
		t.Errorf("cash %s after the repeat, want 1000: 1010 less the bet", cash)
	}
	return deposit
}

// checkDepositKeys checks the deposit's key: the same key with another
// amount or currency is used for another request, a bet's key is apart
// from a deposit's, and a key that ran out is not made again.
func (f *fixture) checkDepositKeys(t *testing.T, deposit *walletv1.DepositRequest) {
	t.Helper()
	for _, other := range []*walletv1.DepositRequest{
		{BrandId: f.brand.String(), PlayerId: f.player.String(), IdempotencyKey: "top-up-1", Amount: "21", Currency: "USD"},
		{BrandId: f.brand.String(), PlayerId: f.player.String(), IdempotencyKey: "top-up-1", Amount: "20", Currency: "EUR"},
	} {
		_, err := f.client.Deposit(f.ctx, other)
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "IDEMPOTENCY_KEY_REUSED") {
			t.Errorf("Deposit of %s %s under the key of another deposit = %v, want FAILED_PRECONDITION IDEMPOTENCY_KEY_REUSED", other.GetAmount(), other.GetCurrency(), err)
		}
	}
	betKey := f.request()
	betKey.IdempotencyKey = "top-up-2"
	f.mustAccept(betKey)
	if _, err := f.client.Deposit(f.ctx, &walletv1.DepositRequest{BrandId: f.brand.String(), PlayerId: f.player.String(), IdempotencyKey: "top-up-2", Amount: "5", Currency: "USD"}); err != nil {
		t.Errorf("Deposit under the key of a bet = %v, want it made: the keys are apart", err)
	}

	if _, err := f.pool.Exec(f.ctx, `DELETE FROM idempotency_keys WHERE scope LIKE 'deposit:%'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.Deposit(f.ctx, deposit); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Deposit whose key ran out = %v, want FAILED_PRECONDITION", err)
	}
	for _, amount := range []string{"0", "-5", "five", ""} {
		bad := proto.Clone(deposit).(*walletv1.DepositRequest)
		bad.Amount, bad.IdempotencyKey = amount, uuid.Must(uuid.NewV7()).String()
		if _, err := f.client.Deposit(f.ctx, bad); status.Code(err) != codes.InvalidArgument {
			t.Errorf("Deposit of %q = %v, want INVALID_ARGUMENT", amount, err)
		}
	}
}

// A bet's and a balance's events: their topics, their keys and the versions
// consumers apply them by.
func TestAddEvents_versions(t *testing.T) {
	f := newFixture(t)
	f.mustAccept(f.request())
	f.mustAccept(f.request())

	rows, err := f.pool.Query(f.ctx, `SELECT event_type, topic, partition_key, payload FROM outbox_events ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var balanceVersions []int64
	for rows.Next() {
		var eventType, topic, key string
		var payload []byte
		if err := rows.Scan(&eventType, &topic, &key, &payload); err != nil {
			t.Fatal(err)
		}
		if key != f.player.String() {
			t.Errorf("%s has the key %q, want the player", eventType, key)
		}
		switch eventType {
		case "pocketbook.bet.v1.BetAccepted":
			event := &betv1.BetAccepted{}
			if err := proto.Unmarshal(payload, event); err != nil {
				t.Fatal(err)
			}
			if topic != "bet.events" || event.GetEnvelope().GetEntityVersion() != 1 || event.GetEnvelope().GetBrandId() != f.brand.String() {
				t.Errorf("BetAccepted in %s = %v, want bet.events, version 1, the brand", topic, event)
			}
		case "pocketbook.wallet.v1.BalanceChanged":
			event := &walletv1.BalanceChanged{}
			if err := proto.Unmarshal(payload, event); err != nil {
				t.Fatal(err)
			}
			if topic != "wallet.events" {
				t.Errorf("BalanceChanged in %s, want wallet.events", topic)
			}
			balanceVersions = append(balanceVersions, event.GetEnvelope().GetEntityVersion())
		default:
			t.Errorf("an event %s", eventType)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	// The deposit of the fixture, then the two holds.
	if len(balanceVersions) != 3 {
		t.Fatalf("%d BalanceChanged, want 3", len(balanceVersions))
	}
	for i := 1; i < len(balanceVersions); i++ {
		if balanceVersions[i] <= balanceVersions[i-1] {
			t.Errorf("the versions of the balance are %v, want each greater than the one before", balanceVersions)
		}
	}
}
