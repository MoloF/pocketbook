package money

import (
	"encoding/json"
	"os"
	"testing"
)

// TestMulTruncSharedTable checks MulTrunc against testdata/multrunc.json, the
// table of edge values the money of the web layer is checked against too
// (web/ui/app/money.test.ts): the payout the bet slip shows and the payout
// the ledger writes drop the same digits (MEC-WEB-UI, «Деньги — строки»).
func TestMulTruncSharedTable(t *testing.T) {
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
			got, err := mustParse(t, tt.A).MulTrunc(mustParse(t, tt.B))
			if err != nil {
				t.Fatalf("MulTrunc: %v", err)
			}
			if got.String() != tt.Want {
				t.Errorf("%s × %s = %s, want %s", tt.A, tt.B, got, tt.Want)
			}
		})
	}
}
