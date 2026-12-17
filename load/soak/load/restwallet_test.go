package load

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The bets of the scenario go through BFF as REST, and BFF's every answer
// comes back as the answer of the gRPC API the tally knows: an accepted bet,
// a refusal by a rule with its code and odds, ABORTED for 409, and so on. A
// 429 is counted apart.
func TestRestWallet_placeBet(t *testing.T) {
	var answer atomic.Value
	var seen atomic.Value
	bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen.Store(r.Method + " " + r.URL.RequestURI() + " " + r.Header.Get("Authorization") + " " + r.Header.Get("Idempotency-Key") + " " + string(body))
		a := answer.Load().([2]string)
		w.Header().Set("Content-Type", "application/json")
		code := map[string]int{"201": 201, "422": 422, "409": 409, "429": 429, "503": 503, "200": 200}[a[0]]
		w.WriteHeader(code)
		_, _ = io.WriteString(w, a[1])
	}))
	defer bff.Close()
	r := newRealm("http://keycloak.invalid", "", "", bff.Client())
	r.tokens["player-1"] = &session{access: "token-of-player-1", expires: time.Now().Add(time.Hour)}
	r.tokens["support-1"] = &session{access: "token-of-support", expires: time.Now().Add(time.Hour)}
	api := &restWallet{url: bff.URL, client: bff.Client(), realm: r, support: "support-1"}
	ctx := context.Background()
	bet := &walletv1.PlaceBetRequest{
		PlayerId: "player-1", IdempotencyKey: "key-1", Stake: "10", Currency: "USD",
		Selections: []*betv1.BetSelection{{SelectionId: "s-1", Odds: "1.85", OddsVersion: 3}},
	}

	tests := []struct {
		name       string
		answer     [2]string
		wantResult string // accepted, the code of a refusal, or the gRPC code of the error
	}{
		{name: "accepted", answer: [2]string{"201", `{"bet":{"bet_id":"b-1"},"balance":{"currency":"USD","available":"90"}}`}, wantResult: "accepted b-1"},
		{name: "odds changed", answer: [2]string{"422", `{"code":"ODDS_CHANGED","current_odds":"1.90"}`}, wantResult: "PLACE_BET_REJECTION_CODE_ODDS_CHANGED 1.90"},
		{name: "player blocked", answer: [2]string{"422", `{"code":"PLAYER_BLOCKED"}`}, wantResult: "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED "},
		{name: "a key reused", answer: [2]string{"422", `{"code":"IDEMPOTENCY_KEY_REUSED"}`}, wantResult: codes.FailedPrecondition.String()},
		{name: "a key in use", answer: [2]string{"409", `{"code":"IN_PROGRESS"}`}, wantResult: codes.Aborted.String()},
		{name: "rate limited", answer: [2]string{"429", `{"code":"RATE_LIMITED"}`}, wantResult: codes.ResourceExhausted.String()},
		{name: "unavailable", answer: [2]string{"503", `{"code":"UNAVAILABLE"}`}, wantResult: codes.Unavailable.String()},
		{name: "a code of no rule", answer: [2]string{"422", `{"code":"SOMETHING"}`}, wantResult: codes.Unknown.String()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			answer.Store(tt.answer)
			response, err := api.PlaceBet(ctx, bet)
			got := ""
			switch {
			case err != nil:
				got = status.Code(err).String()
			default:
				got = answerText(response)
			}
			if got != tt.wantResult {
				t.Errorf("PlaceBet = %q (%v), want %q", got, err, tt.wantResult)
			}
		})
	}
	want := `POST /bets Bearer token-of-player-1 key-1 {"selections":[{"selection_id":"s-1","odds":"1.85","odds_version":3}],"stake":"10","currency":"USD"}`
	if got := seen.Load().(string); got != want {
		t.Errorf("BFF got %q, want %q", got, want)
	}
	if got := api.rateLimitedUnexpected(); got != 1 {
		t.Errorf("429 counted %d times, want 1", got)
	}

	// A bet is read as the support user, a balance as its player.
	answer.Store([2]string{"200", `{"bet":{"bet_id":"b-1"}}`})
	if _, err := api.GetBet(ctx, &walletv1.GetBetRequest{BetId: "b-1"}); err != nil {
		t.Fatal(err)
	}
	if got := seen.Load().(string); !strings.HasPrefix(got, "GET /bets/b-1 Bearer token-of-support") {
		t.Errorf("GetBet sent %q, want GET /bets/b-1 as the support user", got)
	}
	answer.Store([2]string{"200", `{"balance":{"currency":"EUR","available":"5"}}`})
	balance, err := api.GetBalance(ctx, &walletv1.GetBalanceRequest{PlayerId: "player-1", Currency: "EUR"})
	if err != nil || balance.GetBalance().GetAvailable() != "5" {
		t.Errorf("GetBalance = %v, %v", balance, err)
	}
	if got := seen.Load().(string); !strings.HasPrefix(got, "GET /balance?currency=EUR Bearer token-of-player-1") {
		t.Errorf("GetBalance sent %q", got)
	}
}

// A call of the staff that BFF refuses with 429 is tried again a moment
// later, as a client of the back-office does: the refusals it outlives are
// no unexpected 429, one that outlives the tries is.
func TestSendAsStaff_repeatsA429(t *testing.T) {
	for _, tt := range []struct {
		name       string
		limited    int
		wantStatus int
		unexpected int
	}{
		{"two refusals, then the answer", 2, http.StatusOK, 0},
		{"refused every time", staffTries, http.StatusTooManyRequests, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls <= tt.limited {
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				_, _ = w.Write([]byte(`{"bet":{}}`))
			}))
			defer bff.Close()
			wallet := &restWallet{client: bff.Client(), url: bff.URL, realm: &realm{}}
			status, _, err := wallet.sendAsStaff(context.Background(), http.MethodPost, "/admin/bets/b1/void", "finance", nil)
			if err != nil || status != tt.wantStatus {
				t.Fatalf("status %d, error %v; want %d", status, err, tt.wantStatus)
			}
			if wallet.rateLimitedUnexpected() != tt.unexpected {
				t.Errorf("unexpected 429s = %d, want %d", wallet.rateLimitedUnexpected(), tt.unexpected)
			}
		})
	}
}
