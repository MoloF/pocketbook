package httpapi

import (
	"net/http"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The back-office's routes: the brand's settings, the settlement by hand, the
// ledger's entries, the brand's players, and the public settings a page
// reads by its domain without a token. BFF checks who may and passes the
// request on; the rules live in the services.

type settleBody struct {
	Outcome string `json:"outcome"`
}

// outcomes are the outcomes a bet is settled by hand with, as the body names
// them.
var outcomes = map[string]commonv1.Outcome{
	"win":  commonv1.Outcome_OUTCOME_WIN,
	"lose": commonv1.Outcome_OUTCOME_LOSE,
	"void": commonv1.Outcome_OUTCOME_VOID,
}

// settleBet settles a bet of the staff member's brand by hand: the service
// takes an empty player for that. It needs no idempotency key: the latch
// manual_settlement_at is set once, a repeat with the same outcome gets the
// bet and moves nothing, another outcome or a voided bet is 409.
func (a *API) settleBet(w http.ResponseWriter, r *http.Request, who access.Identity) {
	var body settleBody
	if !a.readBody(w, r, &body) {
		return
	}
	outcome, known := outcomes[body.Outcome]
	if !known {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "outcome must be win, lose or void")
		return
	}
	response, err := a.wallet.SettleBetManually(r.Context(), &walletv1.SettleBetManuallyRequest{
		BrandId: who.BrandID, BetId: r.PathValue("id"), Outcome: outcome,
	})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "SettleBetManually", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// listEntries is GET /entries?bet_id= or ?player_id=: a bet's or a brand
// player's ledger operations, with their entries on the player's accounts.
// A player reads those of its own bets only, and names no player: 400. The
// staff reads those of any bet, or any player, of its brand.
func (a *API) listEntries(w http.ResponseWriter, r *http.Request, who access.Identity) {
	query := r.URL.Query()
	betID, playerID := query.Get("bet_id"), query.Get("player_id")
	request := &walletv1.ListEntriesRequest{BrandId: who.BrandID, BetId: betID, PageToken: query.Get("page_token")}
	switch {
	case (betID == "") == (playerID == ""):
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "exactly one of bet_id and player_id is needed")
		return
	case who.ReadsOwnOnly() && playerID != "":
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "a player reads the entries of its bets by bet_id")
		return
	case who.ReadsOwnOnly():
		request.PlayerId = who.PlayerID
	default:
		request.PlayerId = playerID
	}
	size, ok := pageSize(w, query.Get("page_size"))
	if !ok {
		return
	}
	request.PageSize = size
	response, err := a.wallet.ListEntries(r.Context(), request)
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "ListEntries", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// listPlayers is GET /admin/players: the brand's players without personal
// data, a page at a time.
func (a *API) listPlayers(w http.ResponseWriter, r *http.Request, who access.Identity) {
	query := r.URL.Query()
	size, ok := pageSize(w, query.Get("page_size"))
	if !ok {
		return
	}
	response, err := a.players.ListPlayers(r.Context(), &playerv1.ListPlayersRequest{
		BrandId: who.BrandID, PageSize: size, PageToken: query.Get("page_token"),
	})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "ListPlayers", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// searchBody holds the email in the body, never in the address, where a log
// on the way would keep it.
type searchBody struct {
	Email pii.String `json:"email"`
}

// searchPlayer is POST /admin/players/search: player-service finds the
// player of the email in the brand by its blind index and journals the
// search with the staff member's subject and role; the answer is the
// player's summary, nothing personal in it. No player of the email is 404.
func (a *API) searchPlayer(w http.ResponseWriter, r *http.Request, who access.Identity) {
	var body searchBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.FindPlayer(r.Context(), &playerv1.FindPlayerRequest{
		BrandId: who.BrandID, Email: body.Email.Reveal(), ActorId: who.PlayerID, ActorRole: string(who.StaffRole()),
	})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "FindPlayer", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// getBrand is GET /admin/brand: the settings of the staff member's brand; a
// brand without settings gets the configuration's, version 0. Root's were
// read with its brand.
func (a *API) getBrand(w http.ResponseWriter, r *http.Request, who access.Identity) {
	if brand, read := readBrand(r.Context()); read {
		writeProto(w, http.StatusOK, brand)
		return
	}
	response, err := a.wallet.GetBrand(r.Context(), &walletv1.GetBrandRequest{BrandId: who.BrandID})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "GetBrand", err)
		return
	}
	writeProto(w, http.StatusOK, response.GetBrand())
}

// brandBody is the body of PUT /admin/brand: the settings and the version
// they were read at, 0 for a brand without settings. Amounts are strings.
type brandBody struct {
	Name             string              `json:"name"`
	Domain           string              `json:"domain"`
	Region           string              `json:"region"`
	Locale           string              `json:"locale"`
	Theme            string              `json:"theme"`
	Operator         string              `json:"operator"`
	License          string              `json:"license"`
	AcceptHigherOdds bool                `json:"accept_higher_odds"`
	Currencies       []brandCurrencyBody `json:"currencies"`
	Version          int64               `json:"version"`
}

type brandCurrencyBody struct {
	Currency  string `json:"currency"`
	Decimals  int32  `json:"decimals"`
	StakeMin  string `json:"stake_min"`
	StakeMax  string `json:"stake_max"`
	Enabled   bool   `json:"enabled"`
	IsDefault bool   `json:"is_default"`
}

// updateBrand is PUT /admin/brand: admin writes its brand's settings from the
// version it read. A version that is gone, or another brand's domain, is
// 409; settings that break a rule 400.
func (a *API) updateBrand(w http.ResponseWriter, r *http.Request, who access.Identity) {
	var body brandBody
	if !a.readBody(w, r, &body) {
		return
	}
	brand := &walletv1.Brand{
		Name: body.Name, Domain: body.Domain, Region: body.Region, Locale: body.Locale, Theme: body.Theme,
		Operator: body.Operator, License: body.License, AcceptHigherOdds: body.AcceptHigherOdds,
	}
	for _, c := range body.Currencies {
		brand.Currencies = append(brand.Currencies, &walletv1.BrandCurrency{
			Currency: c.Currency, Decimals: c.Decimals, StakeMin: c.StakeMin, StakeMax: c.StakeMax,
			Enabled: c.Enabled, IsDefault: c.IsDefault,
		})
	}
	response, err := a.wallet.UpdateBrand(r.Context(), &walletv1.UpdateBrandRequest{BrandId: who.BrandID, Brand: brand, Version: body.Version})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "UpdateBrand", err)
		return
	}
	writeProto(w, http.StatusOK, response.GetBrand())
}

// brandByDomain is GET /brands/by-domain/{domain} without a token: the
// public settings of the domain's brand, for the brand's site, as
// wallet-service gives them; which settings a guest sees is its rule. At
// most OpenWalletMaxInFlight of these call wallet-service at once, and one
// over is 503 at once: guests hold no more of the connections bets are
// placed through.
func (a *API) brandByDomain(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	select {
	case a.openWallet <- struct{}{}:
	default:
		a.openWalletOverloaded.Inc()
		writeProblem(w, http.StatusServiceUnavailable, codeOverloaded, "too many requests at once, try again")
		return
	}
	defer func() { <-a.openWallet }()
	response, err := a.wallet.GetPublicBrand(r.Context(), &walletv1.GetPublicBrandRequest{Domain: r.PathValue("domain")})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "GetPublicBrand", err)
		return
	}
	if response.GetBrand() == nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no brand has this domain")
		return
	}
	writeProto(w, http.StatusOK, response.GetBrand())
}
