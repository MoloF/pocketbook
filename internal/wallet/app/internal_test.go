package app

import (
	"context"
	"encoding/hex"
	"errors"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The flag is a field of a request's hash only when it is set: a request
// without it hashes as before the flag came, so a key stored then still
// answers its repeat. TestPlaceBet_flagChangesHash proves the other half.
func TestHash_refuseHigherOnlyWhenSet(t *testing.T) {
	selection := ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}
	r := BetRequest{
		Selection: betting.Selection{ID: selection, Odds: parseOdds(t, "1.85"), OddsVersion: 3},
		Stake:     inUSD(t, "10"),
	}
	before := idem.HashOf(selection.String(), "1.85", strconv.FormatInt(3, 10), "10", "USD")
	if r.hash() != before {
		t.Error("a request without the flag has another hash than before the flag came")
	}
	r.RefuseHigher = true
	if r.hash() == before {
		t.Error("a request with the flag has the hash of one without it")
	}
}

// A stored key keeps its request's hash, and a repeat that hashes otherwise
// is refused as another request: the hashes never change, whatever the
// types the fields are read from.
func TestBetRequest_hash(t *testing.T) {
	tests := []struct {
		name         string
		refuseHigher bool
		want         string
	}{
		{name: "without the flag", want: "e346cec6628d15dc49cf868f840450ffbb45ef86738f88ea7575d3c766c39e2a"},
		{name: "with the flag", refuseHigher: true, want: "018413bbe99c587b3b6a66a96d1f60a46e147a8868ee96a46c61c650f2e2b001"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := BetRequest{
				Selection: betting.Selection{
					ID:          ids.SelectionID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c8d")},
					Odds:        parseOdds(t, "1.85"),
					OddsVersion: 3,
				},
				Stake:        inUSD(t, "10.50"),
				RefuseHigher: tt.refuseHigher,
			}
			if got := r.hash(); hex.EncodeToString(got[:]) != tt.want {
				t.Errorf("hash = %x, want %s", got, tt.want)
			}
		})
	}
}

func TestDepositRequest_hash(t *testing.T) {
	d := DepositRequest{Money: inUSD(t, "100.50")}
	const want = "1b84c9e3aa61c5e1c2fc4c8cd252557eab2678b5a4c675a1e7271fa3fc7a4fe3"
	if got := d.hash(); hex.EncodeToString(got[:]) != want {
		t.Errorf("hash = %x, want %s", got, want)
	}
}

func parseOdds(t *testing.T, s string) money.Odds {
	t.Helper()
	odds, err := money.ParseOdds(s)
	if err != nil {
		t.Fatal(err)
	}
	return odds
}

func inUSD(t *testing.T, s string) money.Money {
	t.Helper()
	amount, err := money.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	usd, err := money.ParseCurrency("USD")
	if err != nil {
		t.Fatal(err)
	}
	m, err := money.New(amount, usd)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// ledgerError keeps a ledger's refusal apart from a failure that may pass.
func TestLedgerError(t *testing.T) {
	in := settled{betID: ids.BetID{UUID: uuid.Must(uuid.NewV7())}, resultVersion: 1}
	for _, refusal := range []error{ledger.ErrNotHeld, ledger.ErrHoldClosed, ledger.ErrKeyReused, ledger.ErrNotSettled, ledger.ErrInsufficientFunds} {
		if err := ledgerError(in, refusal); !errors.Is(err, ErrInvalidSettlement) || !errors.Is(err, refusal) {
			t.Errorf("ledgerError(%v) = %v, want ErrInvalidSettlement wrapping it", refusal, err)
		}
	}
	for _, failure := range []error{context.Canceled, pgx.ErrTxClosed} {
		if err := ledgerError(in, failure); errors.Is(err, ErrInvalidSettlement) {
			t.Errorf("ledgerError(%v) = %v, want it as it was", failure, err)
		}
	}
}
