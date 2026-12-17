package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// POST /admin/bets/{id}/void is for finance and admin. A staff member voids a
// bet in its token's brand: the call names that brand, no player, and the
// path's bet. The answer is the bet, in the JSON of GET /bets/{id}; a service
// error has its status's REST answer.
func TestVoidBet(t *testing.T) {
	b := newBFF(t, options{})
	b.throughGRPC(t)
	betID := uuid.Must(uuid.NewV7()).String()
	voided := &walletv1.VoidBetResponse{Bet: &betv1.Bet{BetId: betID, Stake: "10", Currency: "USD", Status: betv1.BetStatus_BET_STATUS_VOIDED}}
	ofBrandB := player(b.now).as("finance")
	ofBrandB.brands = map[string]string{"brand-b": brandB}

	tests := []struct {
		name       string
		who        tokenOf
		path       string
		err        error
		wantStatus int
		wantCode   string
		wantBrand  string
	}{
		{name: "finance", who: player(b.now).as("finance"), path: betID, wantStatus: http.StatusOK, wantBrand: brandA},
		{name: "admin", who: player(b.now).as("admin"), path: betID, wantStatus: http.StatusOK, wantBrand: brandA},
		{name: "finance of brand-b", who: ofBrandB, path: betID, wantStatus: http.StatusOK, wantBrand: brandB},
		{name: "a player", who: player(b.now), path: betID, wantStatus: http.StatusForbidden, wantCode: codeForbidden},
		{name: "support", who: player(b.now).as("support"), path: betID, wantStatus: http.StatusForbidden, wantCode: codeForbidden},
		{name: "a bet the brand does not have", who: player(b.now).as("finance"), path: betID, err: status.Error(codes.NotFound, "no such bet"), wantStatus: http.StatusNotFound, wantCode: codeNotFound, wantBrand: brandA},
		{name: "an id that is no UUID", who: player(b.now).as("admin"), path: "not-a-bet", err: status.Error(codes.InvalidArgument, `bet_id "not-a-bet" is not a UUID`), wantStatus: http.StatusBadRequest, wantCode: codeBadRequest, wantBrand: brandA},
		{name: "a service that does not answer in time", who: player(b.now).as("admin"), path: betID, err: status.Error(codes.DeadlineExceeded, "deadline"), wantStatus: http.StatusGatewayTimeout, wantCode: codeDeadlineExceeded, wantBrand: brandA},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b.wallet.answer("VoidBet", voided, tt.err)
			before := len(b.wallet.calls())
			got, body := b.do(t, request{method: http.MethodPost, path: "/admin/bets/" + tt.path + "/void", token: tt.who.sign(t)})
			if got != tt.wantStatus {
				t.Fatalf("status %d, want %d; body %s", got, tt.wantStatus, body)
			}
			checkVoidCalls(t, b.wallet.calls()[before:], tt.wantBrand, tt.path)
			if tt.wantCode != "" {
				var answer problem
				if err := json.Unmarshal([]byte(body), &answer); err != nil || answer.Code != tt.wantCode {
					t.Errorf("body %s, want the code %s", body, tt.wantCode)
				}
				return
			}
			checkVoidedBet(t, body, betID)
		})
	}
}

// checkVoidCalls fails the test unless the wallet got one VoidBet of the
// brand, with no player and the bet, or none when no brand is wanted.
func checkVoidCalls(t *testing.T, calls []proto.Message, brand, bet string) {
	t.Helper()
	if brand == "" {
		if len(calls) != 0 {
			t.Errorf("the service was called %d times, want never", len(calls))
		}
		return
	}
	if len(calls) != 1 {
		t.Fatalf("the service was called %d times, want once", len(calls))
	}
	request := calls[0].(*walletv1.VoidBetRequest)
	if request.GetBrandId() != brand || request.GetPlayerId() != "" || request.GetBetId() != bet {
		t.Errorf("VoidBet got brand %q, player %q, bet %q; want brand %q, no player and the bet %q",
			request.GetBrandId(), request.GetPlayerId(), request.GetBetId(), brand, bet)
	}
}

// checkVoidedBet fails the test unless body is the voided bet, in the JSON
// of GET /bets/{id}, its stake a string.
func checkVoidedBet(t *testing.T, body, betID string) {
	t.Helper()
	var answer struct {
		Bet struct {
			BetID  string `json:"bet_id"`
			Stake  string `json:"stake"`
			Status string `json:"status"`
		} `json:"bet"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		t.Fatalf("body %s is not the JSON of a bet: %v", body, err)
	}
	if answer.Bet.BetID != betID || answer.Bet.Stake != "10" || !strings.HasSuffix(answer.Bet.Status, "VOIDED") {
		t.Errorf("body %s, want the voided bet %s with its stake as a string", body, betID)
	}
}
