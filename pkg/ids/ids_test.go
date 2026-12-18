package ids

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"encoding"
	"fmt"
	"reflect"
	"testing"

	"github.com/google/uuid"
)

// An id is its UUID to whatever reads it: the text of an error or a log, a
// ledger key, an idempotency hash, a field of a contract, a column.
func TestBetID_text(t *testing.T) {
	u := uuid.MustParse("01938a6e-5f00-7c3a-9d2e-4b1f0a6c8e21")
	wantText, err := u.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	wantValue, err := u.Value()
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		id   interface {
			fmt.Stringer
			encoding.TextMarshaler
			driver.Valuer
		}
		// scanned is a zero id of the same type, for Scan to fill.
		scanned interface {
			sql.Scanner
			fmt.Stringer
		}
	}{
		{name: "BrandID", id: BrandID{UUID: u}, scanned: new(BrandID)},
		{name: "PlayerID", id: PlayerID{UUID: u}, scanned: new(PlayerID)},
		{name: "BetID", id: BetID{UUID: u}, scanned: new(BetID)},
		{name: "SelectionID", id: SelectionID{UUID: u}, scanned: new(SelectionID)},
		{name: "MarketID", id: MarketID{UUID: u}, scanned: new(MarketID)},
		{name: "MatchID", id: MatchID{UUID: u}, scanned: new(MatchID)},
		{name: "OperationID", id: OperationID{UUID: u}, scanned: new(OperationID)},
		{name: "EventID", id: EventID{UUID: u}, scanned: new(EventID)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// An alias, of uuid.UUID or of another id, takes the name of
			// what it stands for.
			if got := reflect.TypeOf(tt.id).Name(); got != tt.name {
				t.Errorf("the type is named %s, want %s", got, tt.name)
			}
			if got := tt.id.String(); got != u.String() {
				t.Errorf("String = %q, want %q", got, u.String())
			}
			if got := fmt.Sprint(tt.id); got != u.String() {
				t.Errorf("fmt.Sprint = %q, want %q", got, u.String())
			}
			text, err := tt.id.MarshalText()
			if err != nil || !bytes.Equal(text, wantText) {
				t.Errorf("MarshalText = %q, %v, want %q", text, err, wantText)
			}
			value, err := tt.id.Value()
			if err != nil || value != wantValue {
				t.Errorf("Value = %v, %v, want %v", value, err, wantValue)
			}
			if err := tt.scanned.Scan(value); err != nil {
				t.Fatalf("Scan(%v) = %v", value, err)
			}
			if got := tt.scanned.String(); got != u.String() {
				t.Errorf("Scan(Value) = %q, want %q", got, u.String())
			}
		})
	}
}
