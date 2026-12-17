package httpapi

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// handler serves a request. who is the caller its token names, the zero
// identity on a token-free route.
type handler func(w http.ResponseWriter, r *http.Request, who access.Identity)

// routeKind is how a route takes a token.
type routeKind string

const (
	// kindToken: a valid token and its roles' right are required.
	kindToken routeKind = "token"
	// kindOpen: no token, as before a sign-in, under the token-free limits.
	kindOpen routeKind = "open"
	// kindOptional: a request with a token, from the header or the cookie,
	// takes the checks of a token, and a bad token is 401; one without, the
	// checks of a token-free route.
	kindOptional routeKind = "optional"
)

// route is a row of the route table.
type route struct {
	// Method and Path are the route's pattern in the mux.
	Method, Path string
	Kind         routeKind
	// Operation is the route's row in the table of rights; empty on a
	// token-free route.
	Operation access.Operation
	// csrf makes every request of the route pass the Origin check, with a
	// token or without: the browser session's routes, which set and clear
	// its cookies.
	csrf bool
	// noStore marks every answer as one no cache may keep.
	noStore bool
	handle  handler
}

// routeTable is every route of BFF; the API serves these and no other. The
// tests walk it, and the web e2e reads its list in testdata/routes.txt.
//
// Personal data, sessions, token-free answers and the catalog a guest reads
// are never stored on the way, refusals included: their routes are noStore.
func (a *API) routeTable() []route {
	table := []route{
		{Method: http.MethodGet, Path: "/catalog/events", Kind: kindOptional, Operation: access.OpReadCatalog, noStore: true, handle: a.listEvents},
		{Method: http.MethodGet, Path: "/catalog/events/{id}", Kind: kindOptional, Operation: access.OpReadCatalog, noStore: true, handle: a.getEvent},
		{Method: http.MethodGet, Path: "/catalog/selections", Kind: kindOptional, Operation: access.OpReadCatalog, noStore: true, handle: a.selectionNames},
		{Method: http.MethodPost, Path: "/bets", Kind: kindToken, Operation: access.OpPlaceBet, handle: a.placeBet},
		{Method: http.MethodGet, Path: "/bets", Kind: kindToken, Operation: access.OpReadBets, handle: a.listBets},
		{Method: http.MethodGet, Path: "/bets/{id}", Kind: kindToken, Operation: access.OpReadBets, handle: a.getBet},
		{Method: http.MethodGet, Path: "/balance", Kind: kindToken, Operation: access.OpReadBalance, handle: a.getBalance},
	}
	if a.cfg.DevRoutes {
		table = append(table, route{Method: http.MethodPost, Path: "/deposits", Kind: kindToken, Operation: access.OpDeposit, handle: a.deposit})
	}
	return append(table,
		route{Method: http.MethodPost, Path: "/realtime/ticket", Kind: kindToken, Operation: access.OpIssueTicket, handle: a.issueTicket},
		route{Method: http.MethodPost, Path: "/realtime/guest-ticket", Kind: kindOpen, noStore: true, handle: a.issueGuestTicket},
		route{Method: http.MethodPost, Path: "/admin/bets/{id}/void", Kind: kindToken, Operation: access.OpVoidBet, handle: a.voidBet},
		route{Method: http.MethodPost, Path: "/admin/bets/{id}/settle", Kind: kindToken, Operation: access.OpSettleBet, handle: a.settleBet},
		route{Method: http.MethodGet, Path: "/entries", Kind: kindToken, Operation: access.OpReadEntries, handle: a.listEntries},
		route{Method: http.MethodGet, Path: "/admin/players", Kind: kindToken, Operation: access.OpReadPlayers, noStore: true, handle: a.listPlayers},
		route{Method: http.MethodPost, Path: "/admin/players/search", Kind: kindToken, Operation: access.OpReadPlayers, noStore: true, handle: a.searchPlayer},
		route{Method: http.MethodGet, Path: "/admin/brand", Kind: kindToken, Operation: access.OpReadBrand, noStore: true, handle: a.getBrand},
		route{Method: http.MethodPut, Path: "/admin/brand", Kind: kindToken, Operation: access.OpEditBrand, noStore: true, handle: a.updateBrand},
		route{Method: http.MethodGet, Path: "/admin/brands", Kind: kindToken, Operation: access.OpListBrands, noStore: true, handle: a.listBrands},
		route{Method: http.MethodGet, Path: "/brands/by-domain/{domain}", Kind: kindOpen, noStore: true, handle: a.brandByDomain},
		route{Method: http.MethodPost, Path: "/signup", Kind: kindOpen, noStore: true, handle: a.signUp},
		route{Method: http.MethodPost, Path: "/signin", Kind: kindOpen, noStore: true, handle: a.signIn},
		route{Method: http.MethodPost, Path: "/token/refresh", Kind: kindOpen, noStore: true, handle: a.refreshTokens},
		route{Method: http.MethodPost, Path: "/session", Kind: kindOpen, csrf: true, noStore: true, handle: a.openSession},
		route{Method: http.MethodPost, Path: "/session/refresh", Kind: kindOpen, csrf: true, noStore: true, handle: a.refreshSession},
		route{Method: http.MethodDelete, Path: "/session", Kind: kindOpen, csrf: true, noStore: true, handle: a.closeSession},
		route{Method: http.MethodGet, Path: "/session", Kind: kindToken, Operation: access.OpReadSession, noStore: true, handle: a.getSession},
		route{Method: http.MethodGet, Path: "/staff/login", Kind: kindOpen, noStore: true, handle: a.staffLogin},
		route{Method: http.MethodGet, Path: "/staff/callback", Kind: kindOpen, noStore: true, handle: a.staffCallback},
		route{Method: http.MethodGet, Path: "/me", Kind: kindToken, Operation: access.OpReadProfile, noStore: true, handle: a.getProfile},
		route{Method: http.MethodDelete, Path: "/me", Kind: kindToken, Operation: access.OpErase, noStore: true, handle: a.erase},
		route{Method: http.MethodPut, Path: "/me/limits", Kind: kindToken, Operation: access.OpSetLimits, noStore: true, handle: a.setLimits},
		route{Method: http.MethodPost, Path: "/me/kyc", Kind: kindToken, Operation: access.OpSubmitKyc, noStore: true, handle: a.submitKyc},
	)
}

// Handler returns the mux of the route table, each route behind the checks
// of its kind. A path that is no route gets the mux's 404.
func (a *API) Handler(telemetry *obs.Telemetry) http.Handler {
	mux := http.NewServeMux()
	for _, rt := range a.routeTable() {
		pattern := rt.Method + " " + rt.Path
		var h http.Handler
		switch rt.Kind {
		case kindToken:
			h = limitInFlight(a.inFlight, a.overloaded, a.guard(rt))
		case kindOpen:
			h = limitInFlight(a.openInFlight, a.openOverloaded, a.open(rt))
		case kindOptional:
			h = a.optional(rt)
		}
		if rt.noStore {
			h = noStore(h)
		}
		mux.Handle(pattern, newTrace(telemetry.Middleware(pattern, h)))
	}
	return mux
}

// noStore marks every answer of the route, a refusal of a check too, as one
// no cache on the way may keep: /me answers a player's personal data, the
// token-free routes a profile or a token.
func noStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

// newTrace makes every request start a trace of its own. A trace a client
// names in traceparent would let it choose the trace_id of BFF and the
// services behind it, and pick the traces the Collector keeps; pkg/obs's
// middleware continues such a header, as a service inside the stand must.
func newTrace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("traceparent")
		r.Header.Del("tracestate")
		next.ServeHTTP(w, r)
	})
}

// limitInFlight answers 503 at once to a request that finds every slot
// taken: a burst is refused before it takes memory and goroutines, not
// queued.
func limitInFlight(slots chan struct{}, overloaded prometheus.Counter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
		default:
			overloaded.Inc()
			writeProblem(w, http.StatusServiceUnavailable, codeOverloaded, "too many requests at once, try again")
			return
		}
		defer func() { <-slots }()
		next.ServeHTTP(w, r)
	})
}
