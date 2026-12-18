package settle

import (
	"errors"
	"testing"

	"github.com/MoloF/pocketbook/pkg/money"
)

// A win whose payout has more than 18 digits before the point can never be
// settled.
func TestPayout(t *testing.T) {
	tests := []struct {
		name        string
		outcome     Outcome
		stake, odds string
		want        string
		tooLarge    bool
	}{
		{name: "win", outcome: OutcomeWin, stake: "10", odds: "2.5", want: "25"},
		{name: "win of 18 places", outcome: OutcomeWin, stake: "0.333333333333333333", odds: "3", want: "0.999999999999999999"},
		{name: "win truncated past 18 places", outcome: OutcomeWin, stake: "1.000000000000000001", odds: "1.5", want: "1.500000000000000001"},
		{name: "lose", outcome: OutcomeLose, stake: "10", odds: "2.5", want: "0"},
		{name: "void", outcome: OutcomeVoid, stake: "12.34", odds: "2.5", want: "12.34"},
		{name: "win too large", outcome: OutcomeWin, stake: "999999999999999999", odds: "2", tooLarge: true},
	}
	usd, err := money.ParseCurrency("USD")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			amount, err := money.Parse(tt.stake)
			if err != nil {
				t.Fatal(err)
			}
			stake, err := money.New(amount, usd)
			if err != nil {
				t.Fatal(err)
			}
			odds, err := money.ParseOdds(tt.odds)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Bet{Stake: stake, Odds: odds}.Payout(tt.outcome)
			switch {
			case tt.tooLarge && !errors.Is(err, ErrPayoutTooLarge):
				t.Errorf("%s %s × %s: %v, want ErrPayoutTooLarge", tt.outcome, tt.stake, tt.odds, err)
			case !tt.tooLarge && (err != nil || got.String() != tt.want):
				t.Errorf("%s %s × %s = %s, %v; want %s", tt.outcome, tt.stake, tt.odds, got, err, tt.want)
			}
		})
	}
}
