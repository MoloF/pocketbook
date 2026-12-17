package app_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// With refuse_higher_odds, the line's odds above the requested ones refuse
// the bet with ODDS_CHANGED and the odds now, as odds below them always do;
// without it the bet is taken at the requested odds. Equal odds pass
// either way.
func TestPlaceBet_refuseHigherOdds(t *testing.T) {
	f := newFixture(t)
	for _, tt := range []struct {
		name        string
		odds        string
		refuse      bool
		want        string
		wantOddsNow string
	}{
		{name: "the line rose, the flag set", odds: "1.80", refuse: true, want: "PLACE_BET_REJECTION_CODE_ODDS_CHANGED", wantOddsNow: "1.85"},
		{name: "the line rose, no flag", odds: "1.80", want: "accepted"},
		{name: "the same odds, the flag set", odds: "1.85", refuse: true, want: "accepted"},
		{name: "the line fell, the flag set", odds: "1.90", refuse: true, want: "PLACE_BET_REJECTION_CODE_ODDS_CHANGED", wantOddsNow: "1.85"},
		{name: "the line fell, no flag", odds: "1.90", want: "PLACE_BET_REJECTION_CODE_ODDS_CHANGED", wantOddsNow: "1.85"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request()
			req.Selections[0].Odds, req.RefuseHigherOdds = tt.odds, tt.refuse
			response, err := f.place(req)
			if err != nil {
				t.Fatal(err)
			}
			got := "accepted"
			if response.GetAccepted() == nil {
				got = response.GetRejected().GetCode().String()
			}
			if got != tt.want || response.GetRejected().GetCurrentOdds() != tt.wantOddsNow {
				t.Fatalf("got %s with the odds of now %q, want %s and %q", got, response.GetRejected().GetCurrentOdds(), tt.want, tt.wantOddsNow)
			}
			if bet := response.GetAccepted().GetBet(); bet != nil && bet.GetSelections()[0].GetOdds() != mustAmount(tt.odds).String() {
				t.Errorf("the bet is fixed at %s, want the requested %s", bet.GetSelections()[0].GetOdds(), tt.odds)
			}
		})
	}
}

// The same key with the flag set is another request: the flag enters the
// hash when it is set.
func TestPlaceBet_flagChangesHash(t *testing.T) {
	f := newFixture(t)
	req := f.request()
	if _, err := f.place(req); err != nil {
		t.Fatal(err)
	}
	again := &walletv1.PlaceBetRequest{
		BrandId: req.GetBrandId(), PlayerId: req.GetPlayerId(), IdempotencyKey: req.GetIdempotencyKey(),
		Selections: []*betv1.BetSelection{req.GetSelections()[0]}, Stake: req.GetStake(), Currency: req.GetCurrency(),
		RefuseHigherOdds: true,
	}
	if _, err := f.place(again); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("the key again with the flag got %v, want FAILED_PRECONDITION", err)
	}
}
