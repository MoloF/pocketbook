package bff

import (
	"net/http"
	"strconv"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The routes of stage 11 for the screens (DEC-100166 to DEC-100169,
// DEC-100173): the settings of the brand, the settlement by hand, the
// entries of the ledger, the players of the brand, and the public settings
// of a brand a page reads by its domain without a token. BFF checks who may
// and passes the request on; the rules live in the services.

// settleBody is the body of POST /admin/bets/{id}/settle.
type settleBody struct {
	Outcome string `json:"outcome"`
}

// outcomes are the outcomes a bet is settled by hand with, as the body
// names them.
var outcomes = map[string]commonv1.Outcome{
	"win":  commonv1.Outcome_OUTCOME_WIN,
	"lose": commonv1.Outcome_OUTCOME_LOSE,
	"void": commonv1.Outcome_OUTCOME_VOID,
}

// settleBet settles a bet of the brand of the member of staff by hand
// (DEC-100168): the service takes an empty player for that. It needs no key
// of idempotency: the latch manual_settlement_at is set once, a repeat with
// the same outcome gets the bet and moves nothing, another outcome or a
// voided bet 409.
func (a *api) settleBet(w http.ResponseWriter, r *http.Request, who identity) {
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
		BrandId: who.brandID, BetId: r.PathValue("id"), Outcome: outcome,
	})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "SettleBetManually", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// listEntries is GET /entries?bet_id= or ?player_id= (DEC-100169): the
// operations of the ledger of a bet or of a player of the brand with their
// entries on the accounts of the player. A player reads those of its own
// bets only, and names no player: 400. A member of staff reads those of any
// bet, or any player, of its brand.
func (a *api) listEntries(w http.ResponseWriter, r *http.Request, who identity) {
	query := r.URL.Query()
	betID, playerID := query.Get("bet_id"), query.Get("player_id")
	request := &walletv1.ListEntriesRequest{BrandId: who.brandID, BetId: betID, PageToken: query.Get("page_token")}
	switch {
	case (betID == "") == (playerID == ""):
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "exactly one of bet_id and player_id is needed")
		return
	case readsOwnOnly(who) && playerID != "":
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "a player reads the entries of its bets by bet_id")
		return
	case readsOwnOnly(who):
		request.PlayerId = who.playerID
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
		writeCallError(r.Context(), w, a.logger, "ListEntries", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// listPlayers is GET /admin/players (DEC-100169): the players of the brand
// without personal data, a page at a time. player-service reads them under
// its PLAYER_MAX_IN_FLIGHT.
func (a *api) listPlayers(w http.ResponseWriter, r *http.Request, who identity) {
	query := r.URL.Query()
	size, ok := pageSize(w, query.Get("page_size"))
	if !ok {
		return
	}
	response, err := a.players.ListPlayers(r.Context(), &playerv1.ListPlayersRequest{
		BrandId: who.brandID, PageSize: size, PageToken: query.Get("page_token"),
	})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "ListPlayers", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// searchBody is the body of POST /admin/players/search: the email is in the
// body, never in the address, where a log of the way would keep it.
type searchBody struct {
	Email pii.String `json:"email"`
}

// searchPlayer is POST /admin/players/search (DEC-100169): player-service
// finds the player of the email in the brand by its blind index and writes
// the search to its journal with the subject and the role of the member of
// staff; the answer is the summary of the player, nothing personal in it. No
// player of the email is 404.
func (a *api) searchPlayer(w http.ResponseWriter, r *http.Request, who identity) {
	var body searchBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.FindPlayer(r.Context(), &playerv1.FindPlayerRequest{
		BrandId: who.brandID, Email: body.Email.Reveal(), ActorId: who.playerID, ActorRole: string(staffRole(who)),
	})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "FindPlayer", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// getBrand is GET /admin/brand (DEC-100166, DEC-100175): the settings of the
// brand of the member of staff; a brand without settings gets those of the
// configuration with version 0. Root's were read with its brand.
func (a *api) getBrand(w http.ResponseWriter, r *http.Request, who identity) {
	if brand, read := readBrand(r.Context()); read {
		writeProto(w, http.StatusOK, brand)
		return
	}
	response, err := a.wallet.GetBrand(r.Context(), &walletv1.GetBrandRequest{BrandId: who.brandID})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "GetBrand", err)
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

// updateBrand is PUT /admin/brand (DEC-100166, DEC-100175): admin writes the
// settings of its brand from the version it read. A version that is gone,
// or a domain of another brand, is 409; settings that break a rule 400.
func (a *api) updateBrand(w http.ResponseWriter, r *http.Request, who identity) {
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
	response, err := a.wallet.UpdateBrand(r.Context(), &walletv1.UpdateBrandRequest{BrandId: who.brandID, Brand: brand, Version: body.Version})
	if err != nil {
		writeCallError(r.Context(), w, a.logger, "UpdateBrand", err)
		return
	}
	writeProto(w, http.StatusOK, response.GetBrand())
}

// brandByDomain is GET /brands/by-domain/{domain} without a token: the
// public settings of the brand of a domain, for the site of the brand, as
// wallet-service gives them (GetPublicBrand): which of the settings a guest
// sees is its rule. At most BFF_OPEN_WALLET_MAX_IN_FLIGHT of these call
// wallet-service at once, and one above them is 503 at once, counted by
// bff_open_wallet_overloaded_total (DEC-100172): guests hold no more of the
// connections bets are placed with.
func (a *api) brandByDomain(w http.ResponseWriter, r *http.Request, _ identity) {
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
		writeCallError(r.Context(), w, a.logger, "GetPublicBrand", err)
		return
	}
	if response.GetBrand() == nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no brand has this domain")
		return
	}
	writeProto(w, http.StatusOK, response.GetBrand())
}

// pageSize reads page_size, empty for the default of the service; else it
// writes 400 and reports false.
func pageSize(w http.ResponseWriter, value string) (int32, bool) {
	if value == "" {
		return 0, true
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "page_size is not a number")
		return 0, false
	}
	return int32(n), true
}
