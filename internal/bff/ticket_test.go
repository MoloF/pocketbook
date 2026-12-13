package bff

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/pkg/ticket"
)

// RM-0007 AC-03: a ticket names the player and the brand of its token and
// nothing the client sends. A player of brand-b gets a ticket of brand-b,
// and a query or a body naming another player or brand changes nothing; a
// token without one brand gets no ticket.
func TestATicketIsForTheBrandOfItsToken(t *testing.T) {
	b := newBFF(t, options{})
	signer, err := ticket.NewSigner([]byte(testTicket))
	if err != nil {
		t.Fatal(err)
	}
	ofBrandA := player(b.now)
	ofBrandB := player(b.now)
	ofBrandB.brands = map[string]string{"brand-b": brandB}
	ofTwoBrands := player(b.now)
	ofTwoBrands.brands = map[string]string{"brand-a": brandA, "brand-b": brandB}
	someoneElse := uuid.Must(uuid.NewV7()).String()

	tests := []struct {
		name       string
		who        tokenOf
		query      string
		body       string
		wantStatus int
		wantBrand  string
	}{
		{name: "a player of brand-a", who: ofBrandA, wantStatus: http.StatusOK, wantBrand: brandA},
		{name: "a player of brand-b", who: ofBrandB, wantStatus: http.StatusOK, wantBrand: brandB},
		{
			name: "a player of brand-b naming brand-a and another player", who: ofBrandB,
			query:      "?brand_id=" + brandA + "&player_id=" + someoneElse,
			body:       `{"brand_id":"` + brandA + `","player_id":"` + someoneElse + `"}`,
			wantStatus: http.StatusOK, wantBrand: brandB,
		},
		{name: "a player of two brands", who: ofTwoBrands, wantStatus: http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := b.do(t, request{method: http.MethodPost, path: "/realtime/ticket" + tt.query, token: tt.who.sign(t), body: tt.body})
			if status != tt.wantStatus {
				t.Fatalf("status %d, want %d; body %s", status, tt.wantStatus, body)
			}
			if tt.wantStatus != http.StatusOK {
				return
			}
			var answer ticketAnswer
			if err := json.Unmarshal([]byte(body), &answer); err != nil {
				t.Fatal(err)
			}
			claims, err := signer.Verify(answer.Ticket, b.now)
			if err != nil {
				t.Fatalf("the ticket is not taken: %v", err)
			}
			if claims.PlayerID != tt.who.subject || claims.BrandID != tt.wantBrand {
				t.Errorf("the ticket names player %s of brand %s, want %s of %s", claims.PlayerID, claims.BrandID, tt.who.subject, tt.wantBrand)
			}
			if want := b.now.Add(ticket.Lifetime).UTC().Format(time.RFC3339Nano); answer.ExpiresAt != want {
				t.Errorf("expires_at = %s, want %s", answer.ExpiresAt, want)
			}
		})
	}
}
