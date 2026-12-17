package personal

import (
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// Each event reads into its player and what the player is shown; one that
// misses what a player needs is refused without quoting an amount.
func TestRead(t *testing.T) {
	envelope := func(brand string, version int64) *commonv1.Envelope {
		return &commonv1.Envelope{EventId: "e", BrandId: brand, EntityVersion: version}
	}
	owner := Player{ID: "p1", Brand: "b1"}
	tests := []struct {
		name      string
		event     proto.Message
		want      any
		wantInErr string
	}{
		{name: "an accepted bet", event: &betv1.BetAccepted{Envelope: envelope("b1", 1), PlayerId: "p1", BetId: "bet"},
			want: Bet{Kind: "bet", BetID: "bet", Status: "accepted"}},
		{name: "a settled bet", event: &betv1.BetSettlementApplied{Envelope: envelope("b1", 2), PlayerId: "p1", BetId: "bet"},
			want: Bet{Kind: "bet", BetID: "bet", Status: "settled"}},
		{name: "a voided bet", event: &betv1.BetVoided{Envelope: envelope("b1", 2), PlayerId: "p1", BetId: "bet"},
			want: Bet{Kind: "bet", BetID: "bet", Status: "voided"}},
		{name: "a balance", event: &walletv1.BalanceChanged{Envelope: envelope("b1", 7), PlayerId: "p1", Currency: "USD", Available: "290", Held: "10"},
			want: Balance{Kind: "balance", Currency: "USD", Available: "290", Held: "10", Version: 7}},
		{name: "no player", event: &betv1.BetAccepted{Envelope: envelope("b1", 1), BetId: "bet"}, wantInErr: "names no player or no brand"},
		{name: "no brand", event: &betv1.BetAccepted{Envelope: envelope("", 1), PlayerId: "p1", BetId: "bet"}, wantInErr: "names no player or no brand"},
		{name: "no bet", event: &betv1.BetVoided{Envelope: envelope("b1", 1), PlayerId: "p1"}, wantInErr: "names no bet"},
		{name: "a balance without currency", event: &walletv1.BalanceChanged{Envelope: envelope("b1", 1), PlayerId: "p1", Available: "123.45"},
			wantInErr: "no currency or no version"},
		{name: "a balance at version 0", event: &walletv1.BalanceChanged{Envelope: envelope("b1", 0), PlayerId: "p1", Currency: "USD", Available: "123.45"},
			wantInErr: "no currency or no version"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			to, shown, err := Read(tt.event)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) || strings.Contains(err.Error(), "123.45") {
					t.Fatalf("Read = %v, want an error about %q that quotes no amount", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if to != owner || !reflect.DeepEqual(shown, tt.want) {
				t.Errorf("Read = %+v, %+v; want %+v, %+v", to, shown, owner, tt.want)
			}
		})
	}
}
