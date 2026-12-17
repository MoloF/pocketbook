package app

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The flag is a field of a request's hash only when it is set: a request
// without it hashes as before the flag came, so a key stored then still
// answers its repeat. TestPlaceBet_flagChangesHash proves the other half.
func TestHash_refuseHigherOnlyWhenSet(t *testing.T) {
	odds, err := money.Parse("1.85")
	if err != nil {
		t.Fatal(err)
	}
	stake, err := money.Parse("10")
	if err != nil {
		t.Fatal(err)
	}
	selection := uuid.Must(uuid.NewV7())
	r := BetRequest{
		Selection: betting.Selection{ID: selection, Odds: odds, OddsVersion: 3},
		Stake:     stake, Currency: "USD",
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

// ledgerError keeps a ledger's refusal apart from a failure that may pass.
func TestLedgerError(t *testing.T) {
	in := settled{betID: uuid.Must(uuid.NewV7()), resultVersion: 1}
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
