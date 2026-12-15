package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/MoloF/pocketbook/pkg/money"
)

// The settings of a brand and the settlement by hand through BFF and
// wallet-service (stage 11, AC-100008, AC-100009): the requests as the
// back-office and the site send them, the answers as their screens read
// them.

// caller sends requests to BFF with a token of its own.
type caller struct {
	t     *testing.T
	ctx   context.Context
	url   string
	token string
}

func (c caller) send(method, path, body string) (int, string) {
	c.t.Helper()
	request, err := http.NewRequestWithContext(c.ctx, method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Idempotency-Key", uuid.Must(uuid.NewV7()).String())
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var answer bytes.Buffer
	_, _ = answer.ReadFrom(response.Body)
	return response.StatusCode, answer.String()
}

func (c caller) expect(method, path, body string, want int) string {
	c.t.Helper()
	got, answer := c.send(method, path, body)
	if got != want {
		c.t.Fatalf("%s %s: status %d, body %s; want %d", method, path, got, answer, want)
	}
	return answer
}

// codeOf is the code of the body of a refusal.
func codeOf(t *testing.T, body string) string {
	t.Helper()
	var problem struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(body), &problem); err != nil {
		t.Fatalf("the body %s is no refusal: %v", body, err)
	}
	return problem.Code
}

// The settings of a brand reach its bets through BFF: admin creates them
// with version 0, a stale version is 409 STALE_VERSION and support gets 403
// on the change. Then a stake with more digits than the currency has, and a
// currency the brand has not enabled, are 400 BAD_REQUEST; a stake below the
// least of the brand, which the configuration would take, is 422
// LIMIT_EXCEEDED; one within the bounds is 201. The site reads the public
// settings by the domain without a token.
func TestTheSettingsOfABrandBoundItsBetsThroughBFF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	walletAddr, _ := startWallet(ctx, t, provider, logger, brand, player, selection)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	url := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	domain := "brand-" + strings.ReplaceAll(brand.String(), "-", "")[:12] + ".localhost"
	admin := caller{t: t, ctx: ctx, url: url, token: signTokenAs(t, key, "admin-a", brand.String(), "admin")}
	support := caller{t: t, ctx: ctx, url: url, token: signTokenAs(t, key, "support-a", brand.String(), "support")}
	gambler := caller{t: t, ctx: ctx, url: url, token: signToken(t, key, player.String(), brand.String())}

	read := admin.expect(http.MethodGet, "/admin/brand", "", http.StatusOK)
	if strings.Contains(read, `"version"`) {
		t.Errorf("a brand without settings reads %s, want version 0, the configuration", read)
	}
	settings := `{"name":"Brand E2E","domain":"` + domain + `","region":"EU","locale":"en-IE","theme":"nord","operator":"Op","license":"L",` +
		`"accept_higher_odds":true,"currencies":[` +
		`{"currency":"USD","decimals":2,"stake_min":"5","stake_max":"50","enabled":true,"is_default":true},` +
		`{"currency":"EUR","decimals":2,"stake_min":"1","stake_max":"1000","enabled":false,"is_default":false}],"version":0}`
	if got, body := support.send(http.MethodPut, "/admin/brand", settings); got != http.StatusForbidden {
		t.Errorf("support changes the brand: status %d, body %s; want 403", got, body)
	}
	created := admin.expect(http.MethodPut, "/admin/brand", settings, http.StatusOK)
	if !strings.Contains(created, `"version":"1"`) {
		t.Errorf("the settings created are %s, want version 1", created)
	}
	if got, body := admin.send(http.MethodPut, "/admin/brand", settings); got != http.StatusConflict || codeOf(t, body) != "STALE_VERSION" {
		t.Errorf("the settings again from version 0: status %d, body %s; want 409 STALE_VERSION", got, body)
	}
	public := caller{t: t, ctx: ctx, url: url}.expect(http.MethodGet, "/brands/by-domain/"+strings.ToUpper(domain), "", http.StatusOK)
	if !strings.Contains(public, `"name":"Brand E2E"`) || strings.Contains(public, "EUR") {
		t.Errorf("the public settings are %s, want the brand without the currency it has not enabled", public)
	}

	gambler.expect(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`, http.StatusOK)
	bet := func(stake, currency string) (int, string) {
		return gambler.send(http.MethodPost, "/bets", `{"selections":[{"selection_id":"`+selection.String()+`","odds":"1.85","odds_version":1}],"stake":"`+stake+`","currency":"`+currency+`"}`)
	}
	for _, tt := range []struct {
		name, stake, currency string
		wantStatus            int
		wantCode              string
	}{
		{name: "more decimals than the currency has", stake: "10.555", currency: "USD", wantStatus: http.StatusBadRequest, wantCode: "BAD_REQUEST"},
		{name: "a currency the brand has not enabled", stake: "10", currency: "EUR", wantStatus: http.StatusBadRequest, wantCode: "BAD_REQUEST"},
		{name: "below the least of the brand", stake: "4", currency: "USD", wantStatus: http.StatusUnprocessableEntity, wantCode: "LIMIT_EXCEEDED"},
		{name: "within the bounds", stake: "10.50", currency: "USD", wantStatus: http.StatusCreated},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, body := bet(tt.stake, tt.currency)
			if got != tt.wantStatus || (tt.wantCode != "" && codeOf(t, body) != tt.wantCode) {
				t.Errorf("status %d, body %s; want %d %s", got, body, tt.wantStatus, tt.wantCode)
			}
		})
	}
}

// A member of staff of finance settles a bet by hand through BFF: 200 with
// the latch; the repeat with the same outcome is 200 and moves nothing;
// another outcome is 409 ALREADY_SETTLED_MANUALLY; a voided bet is 409
// BET_VOIDED; support gets 403. The entries of the bet, as the card of the
// back-office and the player read them, sum to what the bet gave the
// player: the payout less the stake. A player names no player in GET
// /entries.
func TestASettlementByHandThroughBFF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	provider := sdktrace.NewTracerProvider()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	brand, player, selection := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	walletAddr, _ := startWallet(ctx, t, provider, logger, brand, player, selection)
	key := realmKey(t)
	jwks := jwksServer(t, key)
	url := startBFF(ctx, t, provider, walletAddr, jwks.URL)
	finance := caller{t: t, ctx: ctx, url: url, token: signTokenAs(t, key, "finance-a", brand.String(), "finance")}
	support := caller{t: t, ctx: ctx, url: url, token: signTokenAs(t, key, "support-a", brand.String(), "support")}
	gambler := caller{t: t, ctx: ctx, url: url, token: signToken(t, key, player.String(), brand.String())}
	gambler.expect(http.MethodPost, "/deposits", `{"amount":"300","currency":"USD"}`, http.StatusOK)
	place := func() string {
		answer := gambler.expect(http.MethodPost, "/bets", `{"selections":[{"selection_id":"`+selection.String()+`","odds":"1.85","odds_version":1}],"stake":"10","currency":"USD"}`, http.StatusCreated)
		var accepted struct {
			Bet struct {
				BetID string `json:"bet_id"`
			} `json:"bet"`
		}
		if err := json.Unmarshal([]byte(answer), &accepted); err != nil || accepted.Bet.BetID == "" {
			t.Fatalf("POST /bets answered %s", answer)
		}
		return accepted.Bet.BetID
	}
	balance := func() string {
		answer := gambler.expect(http.MethodGet, "/balance?currency=USD", "", http.StatusOK)
		var read struct {
			Balance struct {
				Available string `json:"available"`
			} `json:"balance"`
		}
		if err := json.Unmarshal([]byte(answer), &read); err != nil {
			t.Fatal(err)
		}
		return read.Balance.Available
	}

	bet := place()
	settle := "/admin/bets/" + bet + "/settle"
	if got, body := support.send(http.MethodPost, settle, `{"outcome":"win"}`); got != http.StatusForbidden {
		t.Errorf("support settles: status %d, body %s; want 403", got, body)
	}
	settled := finance.expect(http.MethodPost, settle, `{"outcome":"win"}`, http.StatusOK)
	if !strings.Contains(settled, `"manual_settlement_at"`) || !strings.Contains(settled, `"payout":"18.5"`) {
		t.Errorf("the settlement by hand answered %s, want the latch and the payout 18.5", settled)
	}
	after := balance()
	finance.expect(http.MethodPost, settle, `{"outcome":"win"}`, http.StatusOK)
	if again := balance(); again != after {
		t.Errorf("the repeat moved the balance from %s to %s", after, again)
	}
	if got, body := finance.send(http.MethodPost, settle, `{"outcome":"lose"}`); got != http.StatusConflict || codeOf(t, body) != "ALREADY_SETTLED_MANUALLY" {
		t.Errorf("another outcome: status %d, body %s; want 409 ALREADY_SETTLED_MANUALLY", got, body)
	}

	for _, reader := range []struct {
		name string
		c    caller
	}{{"the back-office", support}, {"the player", gambler}} {
		answer := reader.c.expect(http.MethodGet, "/entries?bet_id="+bet, "", http.StatusOK)
		var entries struct {
			Operations []struct {
				Kind    string `json:"kind"`
				Manual  bool   `json:"manual"`
				Entries []struct {
					Amount string `json:"amount"`
				} `json:"entries"`
			} `json:"operations"`
		}
		if err := json.Unmarshal([]byte(answer), &entries); err != nil {
			t.Fatal(err)
		}
		var sum money.Amount
		for _, op := range entries.Operations {
			for _, entry := range op.Entries {
				amount, err := money.Parse(entry.Amount)
				if err != nil {
					t.Fatal(err)
				}
				sum = sum.Add(amount)
			}
		}
		if len(entries.Operations) != 2 || !entries.Operations[0].Manual || sum.String() != "8.5" {
			t.Errorf("%s reads the entries %s, want the hold and the win by hand summing to 8.5", reader.name, answer)
		}
	}
	if got, _ := gambler.send(http.MethodGet, "/entries?player_id="+player.String(), ""); got != http.StatusBadRequest {
		t.Errorf("a player names a player in GET /entries: status %d, want 400", got)
	}

	voided := place()
	finance.expect(http.MethodPost, "/admin/bets/"+voided+"/void", "", http.StatusOK)
	if got, body := finance.send(http.MethodPost, "/admin/bets/"+voided+"/settle", `{"outcome":"win"}`); got != http.StatusConflict || codeOf(t, body) != "BET_VOIDED" {
		t.Errorf("a voided bet: status %d, body %s; want 409 BET_VOIDED", got, body)
	}
}

// The canary of MEC-PII in the answers of the back-office: players signed
// up through BFF with a marker in their name and their email; the list of
// the players and the search by the email, as support reads them, hold no
// marker, as it is or in base64, and neither does any line player-service
// or BFF wrote meanwhile, neither log empty.
func TestTheAnswersOfTheBackOfficeHoldNoPersonalData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := newPlayerChain(ctx, t)
	marker := "pii" + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")[:17]
	var emails []string
	for i := range 3 {
		email := marker + string(rune('a'+i)) + "@example.test"
		emails = append(emails, email)
		c.expect(t, "", http.MethodPost, "/signup", `{"brand_id":"`+c.brand.String()+`","full_name":"`+marker+` Player","email":"`+email+`","currency":"USD","password":"a-long-password"}`, http.StatusCreated)
	}
	support := signTokenAs(t, c.key, "support-a", c.brand.String(), "support")
	answers := []string{
		c.expect(t, support, http.MethodGet, "/admin/players", "", http.StatusOK),
		c.expect(t, support, http.MethodPost, "/admin/players/search", `{"email":"`+emails[1]+`"}`, http.StatusOK),
	}
	if !strings.Contains(answers[0], `"masked_id":"pl_`) || strings.Count(answers[0], `"player_id"`) != 3 {
		t.Errorf("the list of the players is %s, want the three, masked", answers[0])
	}
	for _, answer := range answers {
		for _, form := range []string{marker, base64Std(marker), base64URL(marker)} {
			if strings.Contains(answer, form) {
				t.Errorf("an answer of the back-office holds the marker of a personal value: %s", answer)
			}
		}
	}
	if got, _ := c.call(t, support, http.MethodPost, "/admin/players/search", `{"email":"nobody@example.test"}`); got != http.StatusNotFound {
		t.Errorf("an email of nobody: status %d, want 404", got)
	}
	for _, log := range []struct {
		service, text string
	}{
		{service: "player-service", text: c.player.logs.String()},
		{service: "BFF", text: c.bffLog.String()},
	} {
		if strings.TrimSpace(log.text) == "" {
			t.Fatalf("%s wrote no line: a search of the marker there proves nothing", log.service)
		}
		for _, form := range []string{marker, base64Std(marker), base64URL(marker)} {
			if strings.Contains(log.text, form) {
				t.Errorf("the log of %s holds the marker of a personal value in the form %q", log.service, form)
			}
		}
	}
}

// base64Std and base64URL are the forms a marker takes in base64, the
// stable core of the first three bytes on.
func base64Std(s string) string { return base64.StdEncoding.EncodeToString([]byte(s))[:16] }
func base64URL(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s))[:16] }
