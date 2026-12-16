package bff

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The routes of the screens of stage 11 (DEC-100166 to DEC-100169,
// DEC-100172, DEC-100173): who may call them, what each passes on, and the
// answers of the services they turn into.

// staff returns a token of a member of staff of brand-a with the role.
func staff(now time.Time, role string) tokenOf {
	return tokenOf{subject: role + "-a", roles: []string{role}, brands: map[string]string{"brand-a": brandA}, expires: now.Add(5 * time.Minute)}
}

// conflict is a refusal of the wallet with a reason in its ErrorInfo.
func conflict(t *testing.T, code codes.Code, reason string) error {
	t.Helper()
	detailed, err := status.New(code, "refused").WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "wallet.pocketbook"})
	if err != nil {
		t.Fatal(err)
	}
	return detailed.Err()
}

// support reads and never acts: 403 on the settlement by hand and on the
// change of the brand, as on the void; finance settles and voids and does
// not edit the brand; admin does all (DEC-100173, AC-100008, AC-100009).
func TestSupportGets403OnTheActionsOfTheBackOffice(t *testing.T) {
	b := newBFF(t, options{})
	bet := uuid.Must(uuid.NewV7()).String()
	settle := request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", body: `{"outcome":"win"}`}
	edit := request{method: http.MethodPut, path: "/admin/brand", body: `{"name":"Brand A","version":1}`}
	for _, tt := range []struct {
		role       string
		req        request
		wantStatus int
	}{
		{role: "support", req: settle, wantStatus: http.StatusForbidden},
		{role: "support", req: edit, wantStatus: http.StatusForbidden},
		{role: "finance", req: edit, wantStatus: http.StatusForbidden},
		{role: "player", req: settle, wantStatus: http.StatusForbidden},
		{role: "finance", req: settle, wantStatus: http.StatusOK},
		{role: "admin", req: settle, wantStatus: http.StatusOK},
		{role: "admin", req: edit, wantStatus: http.StatusOK},
	} {
		t.Run(tt.role+" "+tt.req.method+" "+tt.req.path, func(t *testing.T) {
			before := len(b.wallet.calls())
			req := tt.req
			req.token = staff(b.now, tt.role).sign(t)
			if got, body := b.do(t, req); got != tt.wantStatus {
				t.Fatalf("status %d, want %d; body %s", got, tt.wantStatus, body)
			}
			if called := len(b.wallet.calls()) > before; called != (tt.wantStatus == http.StatusOK) {
				t.Errorf("the wallet was called: %t, want %t", called, tt.wantStatus == http.StatusOK)
			}
		})
	}
}

// POST /admin/bets/{id}/settle passes the bet, the brand of the member of
// staff, no player and the outcome of the body to SettleBetManually; an
// outcome that is none of win, lose and void is 400 before the service.
func TestTheSettlementByHandPassesItsOutcome(t *testing.T) {
	b := newBFF(t, options{})
	token := staff(b.now, "finance").sign(t)
	bet := uuid.Must(uuid.NewV7()).String()
	for body, want := range map[string]commonv1.Outcome{`{"outcome":"win"}`: commonv1.Outcome_OUTCOME_WIN, `{"outcome":"lose"}`: commonv1.Outcome_OUTCOME_LOSE, `{"outcome":"void"}`: commonv1.Outcome_OUTCOME_VOID} {
		if got, answer := b.do(t, request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", token: token, body: body}); got != http.StatusOK {
			t.Fatalf("%s: status %d; body %s", body, got, answer)
		}
		calls := b.wallet.calls()
		req := calls[len(calls)-1].(*walletv1.SettleBetManuallyRequest)
		if req.GetOutcome() != want || req.GetBrandId() != brandA || req.GetPlayerId() != "" || req.GetBetId() != bet {
			t.Errorf("%s: SettleBetManually got %v, want %s of the bet in brand-a with no player", body, req, want)
		}
	}
	for _, body := range []string{`{"outcome":"WIN"}`, `{"outcome":"draw"}`, `{}`, `{"outcome":1}`} {
		before := len(b.wallet.calls())
		if got, _ := b.do(t, request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", token: token, body: body}); got != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", body, got)
		}
		if len(b.wallet.calls()) != before {
			t.Errorf("%s reached the wallet", body)
		}
	}
}

// A refusal of the wallet with a reason is 409 with the reason as the code,
// through the client of gRPC as in the service; ABORTED without a reason is
// still the 409 IN_PROGRESS of a key, and FAILED_PRECONDITION without one
// still the 422 of a key used for another request.
func TestTheConflictsOfTheWalletAre409(t *testing.T) {
	b := newBFF(t, options{})
	b.throughGRPC(t)
	finance := staff(b.now, "finance").sign(t)
	admin := staff(b.now, "admin").sign(t)
	settle := request{method: http.MethodPost, path: "/admin/bets/" + uuid.Must(uuid.NewV7()).String() + "/settle", token: finance, body: `{"outcome":"win"}`}
	edit := request{method: http.MethodPut, path: "/admin/brand", token: admin, body: `{"name":"Brand A","version":3}`}
	for _, tt := range []struct {
		name, method string
		err          error
		req          request
		wantStatus   int
		wantCode     string
	}{
		{name: "a voided bet", method: "SettleBetManually", err: conflict(t, codes.FailedPrecondition, "BET_VOIDED"), req: settle, wantStatus: http.StatusConflict, wantCode: "BET_VOIDED"},
		{name: "another outcome by hand", method: "SettleBetManually", err: conflict(t, codes.FailedPrecondition, "ALREADY_SETTLED_MANUALLY"), req: settle, wantStatus: http.StatusConflict, wantCode: "ALREADY_SETTLED_MANUALLY"},
		{name: "a stale version", method: "UpdateBrand", err: conflict(t, codes.Aborted, "STALE_VERSION"), req: edit, wantStatus: http.StatusConflict, wantCode: "STALE_VERSION"},
		{name: "a domain taken", method: "UpdateBrand", err: conflict(t, codes.AlreadyExists, "DOMAIN_TAKEN"), req: edit, wantStatus: http.StatusConflict, wantCode: "DOMAIN_TAKEN"},
		{name: "settings that break a rule", method: "UpdateBrand", err: status.Error(codes.InvalidArgument, "theme"), req: edit, wantStatus: http.StatusBadRequest, wantCode: codeBadRequest},
		{name: "no such bet", method: "SettleBetManually", err: status.Error(codes.NotFound, "no such bet"), req: settle, wantStatus: http.StatusNotFound, wantCode: codeNotFound},
		{name: "a key still running", method: "SettleBetManually", err: status.Error(codes.Aborted, "try again"), req: settle, wantStatus: http.StatusConflict, wantCode: codeInProgress},
		{name: "a key used for another request", method: "SettleBetManually", err: status.Error(codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED"), req: settle, wantStatus: http.StatusUnprocessableEntity, wantCode: codeKeyReused},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b.wallet.answer(tt.method, nil, tt.err)
			got, body := b.do(t, tt.req)
			if got != tt.wantStatus || !strings.Contains(body, `"code":"`+tt.wantCode+`"`) {
				t.Errorf("status %d, body %s; want %d with the code %s", got, body, tt.wantStatus, tt.wantCode)
			}
		})
	}
}

// GET /entries: a player reads the entries of its own bets, by bet_id, and
// names no player: 400; a member of staff reads those of any bet or player
// of its brand; exactly one of the two is named.
func TestTheEntriesAreReadByTheirRules(t *testing.T) {
	b := newBFF(t, options{})
	who := player(b.now)
	bet, other := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	for _, tt := range []struct {
		name       string
		token      tokenOf
		query      string
		wantStatus int
		wantPlayer string
		wantBet    string
	}{
		{name: "a player and its bet", token: who, query: "?bet_id=" + bet, wantStatus: http.StatusOK, wantPlayer: who.subject, wantBet: bet},
		{name: "a player names a player", token: who, query: "?player_id=" + other, wantStatus: http.StatusBadRequest},
		{name: "a player names its own id", token: who, query: "?player_id=" + who.subject, wantStatus: http.StatusBadRequest},
		{name: "support and a bet", token: staff(b.now, "support"), query: "?bet_id=" + bet, wantStatus: http.StatusOK, wantBet: bet},
		{name: "finance and a player", token: staff(b.now, "finance"), query: "?player_id=" + other, wantStatus: http.StatusOK, wantPlayer: other},
		{name: "both", token: staff(b.now, "admin"), query: "?bet_id=" + bet + "&player_id=" + other, wantStatus: http.StatusBadRequest},
		{name: "none", token: staff(b.now, "admin"), query: "", wantStatus: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := len(b.wallet.calls())
			got, body := b.do(t, request{method: http.MethodGet, path: "/entries" + tt.query, token: tt.token.sign(t)})
			if got != tt.wantStatus {
				t.Fatalf("status %d, want %d; body %s", got, tt.wantStatus, body)
			}
			calls := b.wallet.calls()
			if tt.wantStatus != http.StatusOK {
				if len(calls) != before {
					t.Error("a refused request reached the wallet")
				}
				return
			}
			req := calls[len(calls)-1].(*walletv1.ListEntriesRequest)
			if req.GetBrandId() != brandA || req.GetPlayerId() != tt.wantPlayer || req.GetBetId() != tt.wantBet {
				t.Errorf("ListEntries got %v, want brand-a, player %q and bet %q", req, tt.wantPlayer, tt.wantBet)
			}
		})
	}
}

// GET /bets filters by ?status=, ?from= and ?to=; a status or a time that is
// none is 400 before the wallet. A bet carries refuse_higher_odds to the
// wallet as its body names it.
func TestTheFiltersOfTheBetsAndTheFlagOfABet(t *testing.T) {
	b := newBFF(t, options{})
	token := staff(b.now, "support").sign(t)
	got, body := b.do(t, request{method: http.MethodGet, path: "/bets?status=settled&from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00%2B01:00", token: token})
	if got != http.StatusOK {
		t.Fatalf("status %d; body %s", got, body)
	}
	calls := b.wallet.calls()
	req := calls[len(calls)-1].(*walletv1.ListBetsRequest)
	if req.GetStatus() != betv1.BetStatus_BET_STATUS_SETTLED || req.GetPlayerId() != "" ||
		!req.GetAcceptedFrom().AsTime().Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) ||
		!req.GetAcceptedTo().AsTime().Equal(time.Date(2026, 12, 1, 23, 0, 0, 0, time.UTC)) {
		t.Errorf("ListBets got %v, want settled bets of the brand of the 1st of December", req)
	}
	for _, query := range []string{"?status=lost", "?from=yesterday", "?to=2026-12-01"} {
		before := len(b.wallet.calls())
		if got, _ := b.do(t, request{method: http.MethodGet, path: "/bets" + query, token: token}); got != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", query, got)
		}
		if len(b.wallet.calls()) != before {
			t.Errorf("%s reached the wallet", query)
		}
	}

	b.wallet.answer("PlaceBet", &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{}}}, nil)
	for _, tt := range []struct {
		body string
		want bool
	}{
		{body: betBody, want: false},
		{body: strings.Replace(betBody, `"currency":"USD"`, `"currency":"USD","refuse_higher_odds":true`, 1), want: true},
	} {
		got, answer := b.do(t, request{method: http.MethodPost, path: "/bets", token: player(b.now).sign(t), body: tt.body, headers: map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}})
		if got != http.StatusCreated {
			t.Fatalf("status %d; body %s", got, answer)
		}
		calls := b.wallet.calls()
		if placed := calls[len(calls)-1].(*walletv1.PlaceBetRequest); placed.GetRefuseHigherOdds() != tt.want {
			t.Errorf("PlaceBet got refuse_higher_odds %t, want %t", placed.GetRefuseHigherOdds(), tt.want)
		}
	}
}

// The settings of the brand: GET /admin/brand reads those of the brand of
// the token, PUT /admin/brand writes them from the version of the body,
// amounts as strings; a number for an amount is 400.
func TestTheBrandOfTheBackOffice(t *testing.T) {
	b := newBFF(t, options{})
	b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: &walletv1.Brand{BrandId: brandA, Name: "Brand A", Version: 4}}, nil)
	got, body := b.do(t, request{method: http.MethodGet, path: "/admin/brand", token: staff(b.now, "support").sign(t)})
	if got != http.StatusOK || !strings.Contains(body, `"version":"4"`) || !strings.Contains(body, `"name":"Brand A"`) {
		t.Errorf("status %d, body %s; want the settings of version 4", got, body)
	}
	calls := b.wallet.calls()
	if req := calls[len(calls)-1].(*walletv1.GetBrandRequest); req.GetBrandId() != brandA || req.GetPlayerId() != "" {
		t.Errorf("GetBrand got %v, want brand-a by its id", req)
	}

	admin := staff(b.now, "admin").sign(t)
	edit := `{"name":"Brand A","domain":"brand-a.localhost","region":"EU","locale":"en-IE","theme":"nord","operator":"Op","license":"L",` +
		`"accept_higher_odds":true,"currencies":[{"currency":"EUR","decimals":2,"stake_min":"1","stake_max":"1000","enabled":true,"is_default":true}],"version":4}`
	if got, body := b.do(t, request{method: http.MethodPut, path: "/admin/brand", token: admin, body: edit}); got != http.StatusOK {
		t.Fatalf("status %d; body %s", got, body)
	}
	calls = b.wallet.calls()
	req := calls[len(calls)-1].(*walletv1.UpdateBrandRequest)
	if req.GetBrandId() != brandA || req.GetVersion() != 4 || req.GetBrand().GetTheme() != "nord" || !req.GetBrand().GetAcceptHigherOdds() ||
		len(req.GetBrand().GetCurrencies()) != 1 || req.GetBrand().GetCurrencies()[0].GetStakeMax() != "1000" {
		t.Errorf("UpdateBrand got %v, want the settings of the body for brand-a from version 4", req)
	}
	numbers := strings.Replace(edit, `"stake_max":"1000"`, `"stake_max":1000`, 1)
	if got, _ := b.do(t, request{method: http.MethodPut, path: "/admin/brand", token: admin, body: numbers}); got != http.StatusBadRequest {
		t.Errorf("an amount as a number: status %d, want 400", got)
	}
}

// blockingWallet holds every GetPublicBrand until it is let go, to fill the
// places of the open routes in the wallet. A call whose request is gone
// returns, so that a call that should not have come fails its test at once
// instead of holding it.
type blockingWallet struct {
	*fakeWallet
	entered chan struct{}
	release chan struct{}
}

func (w *blockingWallet) GetPublicBrand(ctx context.Context, in *walletv1.GetPublicBrandRequest, opts ...grpc.CallOption) (*walletv1.GetPublicBrandResponse, error) {
	select {
	case w.entered <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-w.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return w.fakeWallet.GetPublicBrand(ctx, in, opts...)
}

// GET /brands/by-domain/{domain} takes no token and passes on the public
// settings of the brand of the domain as wallet-service gives them
// (GetPublicBrand): BFF decides nothing of what a guest sees. A domain of no
// brand is 404. At most BFF_OPEN_WALLET_MAX_IN_FLIGHT of them call the
// wallet at once; one more is 503 at once, counted apart from the places of
// the routes without a token, and so the guests hold no more of its
// connections (DEC-100172).
func TestTheBrandOfADomainIsReadWithFewCallsOfTheWallet(t *testing.T) {
	b := newBFF(t, options{})
	public := &walletv1.PublicBrand{
		BrandId: brandA, Name: "Brand A", Domain: "brand-a.localhost", Theme: "nord",
		Currencies: []*walletv1.BrandCurrency{{Currency: "EUR", Decimals: 2, StakeMin: "1", StakeMax: "1000", Enabled: true, IsDefault: true}},
	}
	b.wallet.answer("GetPublicBrand", &walletv1.GetPublicBrandResponse{Brand: public}, nil)
	got, body := b.do(t, request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost"})
	want, err := protoJSON.Marshal(public)
	if err != nil {
		t.Fatal(err)
	}
	if got != http.StatusOK || body != string(want) {
		t.Errorf("status %d, body %s; want the public settings of the wallet as they are, %s", got, body, want)
	}
	calls := b.wallet.calls()
	if req := calls[len(calls)-1].(*walletv1.GetPublicBrandRequest); req.GetDomain() != "brand-a.localhost" || req.GetBrandId() != "" || req.GetPlayerId() != "" {
		t.Errorf("GetPublicBrand got %v, want the domain alone", req)
	}

	b.wallet.answer("GetPublicBrand", nil, status.Error(codes.NotFound, "no brand"))
	if got, body := b.do(t, request{method: http.MethodGet, path: "/brands/by-domain/nowhere.localhost"}); got != http.StatusNotFound || !strings.Contains(body, `"code":"NOT_FOUND"`) {
		t.Errorf("a domain of no brand: status %d, body %s; want 404 NOT_FOUND", got, body)
	}

	blocking := &blockingWallet{fakeWallet: b.wallet, entered: make(chan struct{}), release: make(chan struct{})}
	b.api.wallet = blocking
	// The calls held are let go when the test ends, whatever it found: the
	// server of the test waits for its requests before it closes.
	var release sync.Once
	letGo := func() { release.Do(func() { close(blocking.release) }) }
	t.Cleanup(letGo)
	var held sync.WaitGroup
	for i := range b.api.cfg.OpenWalletMaxInFlight {
		statuses := make(chan int, 1)
		held.Go(func() {
			got, _ := b.do(t, request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost", within: 30 * time.Second})
			statuses <- got
		})
		select {
		case <-blocking.entered:
		case got := <-statuses:
			t.Fatalf("call %d of the wallet was answered %d before it reached the wallet: its place was not free", i+1, got)
		case <-time.After(10 * time.Second):
			t.Fatalf("call %d did not reach the wallet in 10 s", i+1)
		}
	}
	openBefore := testutil.ToFloat64(b.api.openOverloaded)
	got, body = b.do(t, request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost", within: 10 * time.Second})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, `"code":"OVERLOADED"`) {
		t.Errorf("a call above the places of the wallet: status %d, body %s; want 503 OVERLOADED", got, body)
	}
	if refused := testutil.ToFloat64(b.api.openWalletOverloaded); refused != 1 {
		t.Errorf("bff_open_wallet_overloaded_total = %v, want 1", refused)
	}
	if refused := testutil.ToFloat64(b.api.openOverloaded) - openBefore; refused != 0 {
		t.Errorf("bff_open_requests_overloaded_total grew by %v, want 0: the places of the wallet are counted apart", refused)
	}
	letGo()
	held.Wait()
	// Every place is given back, the answer of the wallet an error or not.
	if len(b.api.openWallet) != 0 {
		t.Errorf("%d places of the wallet are still taken", len(b.api.openWallet))
	}
}

// The players of the back-office: GET /admin/players lists those of the
// brand of the token; POST /admin/players/search sends the email of the body
// with the subject and the strongest role of the member of staff, for the
// journal of player-service, and the email reaches no log line. A player
// gets 403 on both.
func TestThePlayersOfTheBackOffice(t *testing.T) {
	b := newBFF(t, options{})
	b.player.answer("FindPlayer", &playerv1.FindPlayerResponse{PlayerId: uuid.Must(uuid.NewV7()).String(), Player: &playerv1.PlayerSummary{MaskedId: "pl_abcdef"}}, nil)
	support := staff(b.now, "support")
	support.roles = []string{"support", "finance"}
	const email = "markerstaffsearch@example.test"
	got, body := b.do(t, request{method: http.MethodPost, path: "/admin/players/search", token: support.sign(t), body: `{"email":"` + email + `"}`})
	if got != http.StatusOK || !strings.Contains(body, `"masked_id":"pl_abcdef"`) {
		t.Fatalf("status %d, body %s; want the summary of the player", got, body)
	}
	calls := b.player.calls()
	req := calls[len(calls)-1].(*playerv1.FindPlayerRequest)
	if req.GetEmail() != email || req.GetActorId() != "support-a" || req.GetActorRole() != "finance" || req.GetBrandId() != brandA {
		t.Errorf("FindPlayer got %v, want the email, support-a as finance, brand-a", req)
	}
	if strings.Contains(b.logs.String(), "markerstaffsearch") {
		t.Error("the email of a search reached the log of BFF")
	}

	b.player.answer("FindPlayer", nil, status.Error(codes.NotFound, "no such player"))
	if got, _ := b.do(t, request{method: http.MethodPost, path: "/admin/players/search", token: support.sign(t), body: `{"email":"nobody@example.test"}`}); got != http.StatusNotFound {
		t.Errorf("an email of nobody: status %d, want 404", got)
	}

	if got, body := b.do(t, request{method: http.MethodGet, path: "/admin/players?page_size=5&page_token=next", token: staff(b.now, "admin").sign(t)}); got != http.StatusOK {
		t.Fatalf("status %d; body %s", got, body)
	}
	calls = b.player.calls()
	list := calls[len(calls)-1].(*playerv1.ListPlayersRequest)
	if list.GetBrandId() != brandA || list.GetPageSize() != 5 || list.GetPageToken() != "next" || list.GetPlayerId() != "" {
		t.Errorf("ListPlayers got %v, want brand-a, a page of 5 after next", list)
	}
	for _, r := range []request{
		{method: http.MethodGet, path: "/admin/players"},
		{method: http.MethodPost, path: "/admin/players/search", body: `{"email":"a@example.test"}`},
	} {
		r.token = player(b.now).sign(t)
		if got, _ := b.do(t, r); got != http.StatusForbidden {
			t.Errorf("a player on %s %s: status %d, want 403", r.method, r.path, got)
		}
	}
}

// Every route of the screens of stage 11 answers each caller as the table
// of rights says (DEC-100166, DEC-100168, DEC-100169, DEC-100172,
// DEC-100173): 401 without a token on a route with one; 403 for a role
// without the right, before any service is called; 200 for one with it;
// the settings of a brand by its domain to anyone, with a token or not.
func TestEachCallerGetsItsAnswerOnTheRoutesOfTheScreens(t *testing.T) {
	b := newBFF(t, options{})
	b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: &walletv1.Brand{BrandId: brandA, Name: "Brand A", Domain: "brand-a.localhost", Version: 1}}, nil)
	b.wallet.answer("GetPublicBrand", &walletv1.GetPublicBrandResponse{Brand: &walletv1.PublicBrand{BrandId: brandA, Name: "Brand A", Domain: "brand-a.localhost"}}, nil)
	bet := uuid.Must(uuid.NewV7()).String()
	callers := []string{"", "player", "support", "finance", "admin"}
	for _, tt := range []struct {
		req request
		// want is the status of each caller, in the order of callers.
		want []int
	}{
		{req: request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", body: `{"outcome":"lose"}`}, want: []int{401, 403, 403, 200, 200}},
		{req: request{method: http.MethodGet, path: "/entries?bet_id=" + bet}, want: []int{401, 200, 200, 200, 200}},
		{req: request{method: http.MethodGet, path: "/admin/players"}, want: []int{401, 403, 200, 200, 200}},
		{req: request{method: http.MethodPost, path: "/admin/players/search", body: `{"email":"a@example.test"}`}, want: []int{401, 403, 200, 200, 200}},
		{req: request{method: http.MethodGet, path: "/admin/brand"}, want: []int{401, 403, 200, 200, 200}},
		{req: request{method: http.MethodPut, path: "/admin/brand", body: `{"name":"Brand A","version":1}`}, want: []int{401, 403, 403, 403, 200}},
		{req: request{method: http.MethodGet, path: "/bets?status=voided&from=2026-12-01T00:00:00Z&to=2026-12-02T00:00:00Z"}, want: []int{401, 200, 200, 200, 200}},
		{req: request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost"}, want: []int{200, 200, 200, 200, 200}},
	} {
		for i, caller := range callers {
			name := caller
			if name == "" {
				name = "no token"
			}
			t.Run(tt.req.method+" "+tt.req.path+" as "+name, func(t *testing.T) {
				req := tt.req
				if caller != "" {
					req.token = player(b.now).as(caller).sign(t)
				}
				before := len(b.wallet.calls()) + len(b.player.calls())
				got, body := b.do(t, req)
				if got != tt.want[i] {
					t.Fatalf("status %d, want %d; body %s", got, tt.want[i], body)
				}
				if called := len(b.wallet.calls())+len(b.player.calls()) > before; called != (got == http.StatusOK) {
					t.Errorf("a service was called: %t, want %t", called, got == http.StatusOK)
				}
			})
		}
	}
}

// GET /brands/by-domain/{domain} takes no token and so counts against the
// limit of its address, as every route without a token (DEC-100164,
// DEC-100172): over BFF_IP_RATE_LIMIT_PER_SECOND in a second it is 429
// before the wallet, a token or not.
func TestTheBrandOfADomainCountsAgainstItsAddress(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.IPRateLimitPerSecond = 2 }})
	b.wallet.answer("GetPublicBrand", &walletv1.GetPublicBrandResponse{Brand: &walletv1.PublicBrand{BrandId: brandA, Name: "Brand A"}}, nil)
	token := player(b.now).sign(t)
	for i, want := range []int{http.StatusOK, http.StatusOK, http.StatusTooManyRequests, http.StatusTooManyRequests} {
		req := request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost"}
		if i == 3 {
			req.token = token
		}
		before := len(b.wallet.calls())
		got, body := b.do(t, req)
		if got != want || (want == http.StatusTooManyRequests && !strings.Contains(body, `"code":"RATE_LIMITED"`)) {
			t.Fatalf("request %d: status %d, body %s; want %d", i+1, got, body, want)
		}
		if called := len(b.wallet.calls()) > before; called != (want == http.StatusOK) {
			t.Errorf("request %d reached the wallet: %t, want %t", i+1, called, want == http.StatusOK)
		}
	}
}

// ADR-001: requests of the back-office and of the site by the hundred, taken
// and refused, leave no goroutine behind once their connections are closed,
// and give back every place they took: of the requests with a token, of
// those without, and of the calls of the wallet the routes without a token
// make.
func TestManyRequestsOfTheScreensLeaveNothingBehind(t *testing.T) {
	b := newBFF(t, options{cfg: func(c *Config) { c.RateLimitPerSecond, c.IPRateLimitPerSecond = 1_000_000, 1_000_000 }})
	b.wallet.answer("GetBrand", &walletv1.GetBrandResponse{Brand: &walletv1.Brand{BrandId: brandA, Name: "Brand A"}}, nil)
	b.wallet.answer("GetPublicBrand", &walletv1.GetPublicBrandResponse{Brand: &walletv1.PublicBrand{BrandId: brandA, Name: "Brand A"}}, nil)
	finance, admin, support := player(b.now).as("finance").sign(t), player(b.now).as("admin").sign(t), player(b.now).as("support").sign(t)
	bet := uuid.Must(uuid.NewV7()).String()
	steps := []struct {
		req  request
		want int
	}{
		{req: request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", token: finance, body: `{"outcome":"win"}`}, want: http.StatusOK},
		{req: request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", token: support, body: `{"outcome":"win"}`}, want: http.StatusForbidden},
		{req: request{method: http.MethodPost, path: "/admin/bets/" + bet + "/settle", token: finance, body: `{"outcome":"draw"}`}, want: http.StatusBadRequest},
		{req: request{method: http.MethodGet, path: "/entries?bet_id=" + bet, token: support}, want: http.StatusOK},
		{req: request{method: http.MethodGet, path: "/admin/players?page_size=5", token: support}, want: http.StatusOK},
		{req: request{method: http.MethodPost, path: "/admin/players/search", token: support, body: `{"email":"a@example.test"}`}, want: http.StatusOK},
		{req: request{method: http.MethodGet, path: "/admin/brand", token: support}, want: http.StatusOK},
		{req: request{method: http.MethodPut, path: "/admin/brand", token: admin, body: `{"name":"Brand A","version":1}`}, want: http.StatusOK},
		{req: request{method: http.MethodGet, path: "/brands/by-domain/brand-a.localhost"}, want: http.StatusOK},
		{req: request{method: http.MethodGet, path: "/brands/by-domain/" + strings.Repeat("x", 300)}, want: http.StatusOK},
	}
	baseline := goleak.IgnoreCurrent()
	for round := range 100 {
		for _, step := range steps {
			if got, body := b.do(t, step.req); got != step.want {
				t.Fatalf("round %d, %s %s: status %d, body %s; want %d", round, step.req.method, step.req.path, got, body, step.want)
			}
		}
	}
	http.DefaultClient.CloseIdleConnections()
	goleak.VerifyNone(t, baseline, redisProbe)
	if taken := len(b.api.inFlight) + len(b.api.openInFlight) + len(b.api.openWallet); taken != 0 {
		t.Errorf("%d places of the limits are still taken after the requests", taken)
	}
}
