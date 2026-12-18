package money

import (
	"encoding/json"
	"os"
	"testing"
)

// The web layer's money tests (web/ui/app/money.test.ts) read the same
// testdata/multrunc.json, so the bet slip's payout and the ledger's drop
// the same digits. The table's b is odds of any value, as in TestMulTrunc.
func TestMulTrunc_sharedTable(t *testing.T) {
	data, err := os.ReadFile("testdata/multrunc.json")
	if err != nil {
		t.Fatal(err)
	}
	var table struct {
		Cases []struct{ A, B, Want string }
	}
	if err := json.Unmarshal(data, &table); err != nil {
		t.Fatal(err)
	}
	if len(table.Cases) == 0 {
		t.Fatal("testdata/multrunc.json has no cases")
	}
	for _, tt := range table.Cases {
		t.Run(tt.A+"×"+tt.B, func(t *testing.T) {
			got, err := mustParse(t, tt.A).MulTrunc(Odds{a: mustParse(t, tt.B)})
			if err != nil {
				t.Fatalf("MulTrunc: %v", err)
			}
			if got.String() != tt.Want {
				t.Errorf("%s × %s = %s, want %s", tt.A, tt.B, got, tt.Want)
			}
		})
	}
}
