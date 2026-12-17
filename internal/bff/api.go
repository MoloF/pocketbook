package bff

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// watchdogRequest is the name the requests are watched under.
const watchdogRequest = "request"

// api is the REST API of BFF: it checks who asks and whether it may, and
// passes the request on to the service that answers it. It holds no
// business rule and no money (MEC-BFF).
type api struct {
	cfg       Config
	auth      *authenticator
	limiter   *rateLimiter
	ipLimiter *rateLimiter
	lockout   *signinLockout
	catalog   *catalogReader
	wallet    wallet
	players   players
	accounts  accounts
	tickets   *ticket.Signer
	proxies   proxies
	// staffIDTokens checks the ID token the realm gives at the end of a
	// sign-in of the staff: its signature, its audience, the client of the
	// staff, and its expiry.
	staffIDTokens *oidc.IDTokenVerifier
	now           func() time.Time
	logger        *slog.Logger
	watchdog      *obs.Watchdog

	// inFlight holds a token for every request of a route with a token
	// being served, openInFlight one for every request of a route without.
	inFlight       chan struct{}
	overloaded     prometheus.Counter
	openInFlight   chan struct{}
	openOverloaded prometheus.Counter
	// openWallet holds a token for every call of wallet-service a route
	// without a token makes (DEC-100172); openWalletOverloaded counts the
	// requests answered 503 for want of one, apart from those of
	// BFF_OPEN_MAX_IN_FLIGHT.
	openWallet           chan struct{}
	openWalletOverloaded prometheus.Counter
	// requestsInFlight is the gauge of the requests being served, the slots
	// of both limits taken: the soak takes them from the goroutines of BFF
	// before it judges their slope, since every request holds goroutines
	// for as long as it is served.
	requestsInFlight prometheus.GaugeFunc
}

// newAPI returns the API over its dependencies: the clients of
// wallet-service and of player-service, the users of the realm, the Redis
// of the catalog and of the counters, the keys of the realm and the signer
// of the tickets. now is the clock of the tokens, of the counters and of the
// tickets.
func newAPI(cfg Config, w wallet, p players, users accounts, client *redis.Client, keys oidc.KeySet, tickets *ticket.Signer, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog) *api {
	// The configuration is valid by now (Config.Validate).
	trusted, _ := parseTrustedProxies(cfg.TrustedProxies)
	a := &api{
		proxies: trusted,
		staffIDTokens: oidc.NewVerifier(cfg.Issuer, keys, &oidc.Config{
			ClientID:             cfg.KeycloakStaffClient,
			SupportedSigningAlgs: []string{oidc.RS256},
			Now:                  now,
		}),
		cfg:       cfg,
		auth:      newAuthenticator(cfg.Issuer, cfg.Audience, keys, now),
		limiter:   newRateLimiter(client, cfg.RedisTimeout, cfg.RateLimitPerSecond, now, logger),
		ipLimiter: newIPRateLimiter(client, cfg.RedisTimeout, cfg.IPRateLimitPerSecond, now, logger),
		lockout:   newSigninLockout(client, cfg.RedisTimeout, cfg.SigninFailuresMax, cfg.SigninLockout, logger),
		catalog:   &catalogReader{client: client, timeout: cfg.RedisTimeout},
		wallet:    w,
		players:   p,
		accounts:  users,
		tickets:   tickets,
		now:       now,
		logger:    logger,
		watchdog:  watchdog,
		inFlight:  make(chan struct{}, cfg.MaxInFlight),
		overloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_requests_overloaded_total",
			Help: "Requests answered 503 at once: BFF was serving BFF_MAX_IN_FLIGHT requests already.",
		}),
		openInFlight: make(chan struct{}, cfg.OpenMaxInFlight),
		openWallet:   make(chan struct{}, cfg.OpenWalletMaxInFlight),
		openWalletOverloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_open_wallet_overloaded_total",
			Help: "Requests of the routes without a token answered 503 at once: BFF_OPEN_WALLET_MAX_IN_FLIGHT of them were calling wallet-service already.",
		}),
		openOverloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_open_requests_overloaded_total",
			Help: "Requests of the routes without a token answered 503 at once: BFF was serving BFF_OPEN_MAX_IN_FLIGHT of them already.",
		}),
	}
	a.requestsInFlight = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "bff_requests_in_flight",
		Help: "Requests being served: the places of BFF_MAX_IN_FLIGHT and of BFF_OPEN_MAX_IN_FLIGHT taken.",
	}, func() float64 { return float64(len(a.inFlight) + len(a.openInFlight)) })
	return a
}

func (a *api) collectors() []prometheus.Collector {
	collectors := append(a.limiter.collectors(), a.ipLimiter.collectors()...)
	collectors = append(collectors, a.lockout.collectors()...)
	return append(collectors, a.overloaded, a.openOverloaded, a.openWalletOverloaded, a.requestsInFlight)
}

// handler serves a request. who is the caller its token names, the zero
// identity on a route without a token.
type handler func(w http.ResponseWriter, r *http.Request, who identity)

// routeKind is how a route takes a token.
type routeKind string

const (
	// kindToken: a valid token is required, and the right of its roles.
	kindToken routeKind = "token"
	// kindOpen: no token, as before a sign-in; the limits of the routes
	// without a token.
	kindOpen routeKind = "open"
	// kindOptional: a request with a token, from the header or the cookie,
	// takes the checks of a token, and a bad token is 401; one without, the
	// checks of an open route (DEC-100172).
	kindOptional routeKind = "optional"
)

// route is a row of the table of the routes of BFF.
type route struct {
	// Method and Path are the pattern of the route in the mux.
	Method, Path string
	Kind         routeKind
	// Operation is what the route does in the table of rights, for a route
	// that takes a token; empty on an open one.
	Operation operation
	// csrf makes every request of the route pass the check of its origin,
	// whether a token comes with it or not: the routes of the session of
	// the browser, which set and clear its cookies.
	csrf bool
	// noStore marks every answer as one no cache may keep.
	noStore bool
	handle  handler
}

// routeTable is every route of BFF; the routes of the API are these and no
// other. A test reads it to hold the checks of each kind, and the e2e of
// stage 11 to find a route no screen calls (AC-100011).
//
// The routes without a token share a limit of their own, so that a flood
// of them never takes the place of a bet (PR-100308). The answers of /me,
// of the session, of the routes without a token and of the catalog, which
// a guest reads without one, refusals too, are not stored on the way.
func (a *api) routeTable() []route {
	table := []route{
		{Method: http.MethodGet, Path: "/catalog/events", Kind: kindOptional, Operation: opReadCatalog, noStore: true, handle: a.listEvents},
		{Method: http.MethodGet, Path: "/catalog/events/{id}", Kind: kindOptional, Operation: opReadCatalog, noStore: true, handle: a.getEvent},
		{Method: http.MethodGet, Path: "/catalog/selections", Kind: kindOptional, Operation: opReadCatalog, noStore: true, handle: a.selectionNames},
		{Method: http.MethodPost, Path: "/bets", Kind: kindToken, Operation: opPlaceBet, handle: a.placeBet},
		{Method: http.MethodGet, Path: "/bets", Kind: kindToken, Operation: opReadBets, handle: a.listBets},
		{Method: http.MethodGet, Path: "/bets/{id}", Kind: kindToken, Operation: opReadBets, handle: a.getBet},
		{Method: http.MethodGet, Path: "/balance", Kind: kindToken, Operation: opReadBalance, handle: a.getBalance},
	}
	if a.cfg.Profile == profileDev {
		table = append(table, route{Method: http.MethodPost, Path: "/deposits", Kind: kindToken, Operation: opDeposit, handle: a.deposit})
	}
	return append(table,
		route{Method: http.MethodPost, Path: "/realtime/ticket", Kind: kindToken, Operation: opIssueTicket, handle: a.issueTicket},
		route{Method: http.MethodPost, Path: "/realtime/guest-ticket", Kind: kindOpen, noStore: true, handle: a.issueGuestTicket},
		route{Method: http.MethodPost, Path: "/admin/bets/{id}/void", Kind: kindToken, Operation: opVoidBet, handle: a.voidBet},
		route{Method: http.MethodPost, Path: "/admin/bets/{id}/settle", Kind: kindToken, Operation: opSettleBet, handle: a.settleBet},
		route{Method: http.MethodGet, Path: "/entries", Kind: kindToken, Operation: opReadEntries, handle: a.listEntries},
		route{Method: http.MethodGet, Path: "/admin/players", Kind: kindToken, Operation: opReadPlayers, noStore: true, handle: a.listPlayers},
		route{Method: http.MethodPost, Path: "/admin/players/search", Kind: kindToken, Operation: opReadPlayers, noStore: true, handle: a.searchPlayer},
		route{Method: http.MethodGet, Path: "/admin/brand", Kind: kindToken, Operation: opReadBrand, noStore: true, handle: a.getBrand},
		route{Method: http.MethodPut, Path: "/admin/brand", Kind: kindToken, Operation: opEditBrand, noStore: true, handle: a.updateBrand},
		route{Method: http.MethodGet, Path: "/admin/brands", Kind: kindToken, Operation: opListBrands, noStore: true, handle: a.listBrands},
		route{Method: http.MethodGet, Path: "/brands/by-domain/{domain}", Kind: kindOpen, noStore: true, handle: a.brandByDomain},
		route{Method: http.MethodPost, Path: "/signup", Kind: kindOpen, noStore: true, handle: a.signUp},
		route{Method: http.MethodPost, Path: "/signin", Kind: kindOpen, noStore: true, handle: a.signIn},
		route{Method: http.MethodPost, Path: "/token/refresh", Kind: kindOpen, noStore: true, handle: a.refreshTokens},
		route{Method: http.MethodPost, Path: "/session", Kind: kindOpen, csrf: true, noStore: true, handle: a.openSession},
		route{Method: http.MethodPost, Path: "/session/refresh", Kind: kindOpen, csrf: true, noStore: true, handle: a.refreshSession},
		route{Method: http.MethodDelete, Path: "/session", Kind: kindOpen, csrf: true, noStore: true, handle: a.closeSession},
		route{Method: http.MethodGet, Path: "/session", Kind: kindToken, Operation: opReadSession, noStore: true, handle: a.getSession},
		route{Method: http.MethodGet, Path: "/staff/login", Kind: kindOpen, noStore: true, handle: a.staffLogin},
		route{Method: http.MethodGet, Path: "/staff/callback", Kind: kindOpen, noStore: true, handle: a.staffCallback},
		route{Method: http.MethodGet, Path: "/me", Kind: kindToken, Operation: opReadProfile, noStore: true, handle: a.getProfile},
		route{Method: http.MethodDelete, Path: "/me", Kind: kindToken, Operation: opErase, noStore: true, handle: a.erase},
		route{Method: http.MethodPut, Path: "/me/limits", Kind: kindToken, Operation: opSetLimits, noStore: true, handle: a.setLimits},
		route{Method: http.MethodPost, Path: "/me/kyc", Kind: kindToken, Operation: opSubmitKyc, noStore: true, handle: a.submitKyc},
	)
}

// routes returns the API: the mux of the routes of routeTable, each behind
// the checks of its kind. A path that is no route gets 404 from the mux.
func (a *api) routes(telemetry *obs.Telemetry) http.Handler {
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

// noStore marks every answer of the route, a refusal of the guard or of a
// limit too, as one that no cache on the way may keep: the answers of /me
// carry the personal data of the player, those of the routes without a
// token a profile or a token.
func noStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

// newTrace makes every request the start of a trace of its own. BFF faces
// the clients, and a trace a client names in traceparent would let it
// choose the trace_id of BFF and of the services behind it, and pick the
// traces the Collector keeps. The middleware of pkg/obs continues such a
// header, as a service inside the stand must.
func newTrace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("traceparent")
		r.Header.Del("tracestate")
		next.ServeHTTP(w, r)
	})
}

// limitInFlight answers 503 at once to a request that finds every one of
// the slots taken: a burst is refused before it takes memory and
// goroutines, not queued.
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

// answerMargin is what a request keeps of WriteTimeout to write its answer
// in: the limit in Redis and the call of the wallet run under the deadline
// WriteTimeout - answerMargin, and the body is read within ReadTimeout,
// which Config.Validate holds shorter than that deadline. net/http
// counts WriteTimeout from the end of the headers and cuts off an answer
// written after it, so a call that ended with 504 just then would reach the
// client as a broken connection.
const answerMargin = 500 * time.Millisecond

// guard runs the checks of a route with a token, in the order of MEC-BFF:
// a request without a valid token gets 401; one whose token came from the
// cookie, other than GET and HEAD, and not from a page of the site, 403
// CSRF; one whose caller may not do the operation, or that names a brand
// and is not root, 403; one above the limit of its player 429. Root then
// gets the brand its request names. Only then does the handler run. A
// request has WriteTimeout - answerMargin to be served in, under the
// watchdog, and its body is bounded by MaxBodyBytes.
func (a *api) guard(rt route) http.Handler {
	inNamedBrand := rights[rt.Operation].inNamedBrand()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		end := a.watchdog.Begin(watchdogRequest, a.cfg.WriteTimeout)
		defer end()
		ctx, cancel := context.WithTimeout(r.Context(), a.cfg.WriteTimeout-answerMargin)
		defer cancel()
		r = r.WithContext(ctx)
		r.Body = http.MaxBytesReader(w, r.Body, a.cfg.MaxBodyBytes)

		raw, fromCookie := accessTokenOf(r)
		who, err := a.auth.authenticate(ctx, raw)
		if err != nil {
			// The reason stays here: it may quote the token, and the client
			// learns nothing it could use.
			writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "a valid token is required")
			return
		}
		// A request with the header Authorization needs no check: no page
		// of another site can make a browser send it.
		if (rt.csrf || fromCookie && !safeMethod(r.Method)) && !a.fromOwnPage(r) {
			refuseCSRF(w)
			return
		}
		if !allowed(who, rt.Operation) {
			writeProblem(w, http.StatusForbidden, codeForbidden, "the token does not allow this operation")
			return
		}
		// Any other token acts in its own brand: a brand it names would be
		// ignored, so the request is refused instead.
		if inNamedBrand && !isRoot(who) && r.URL.Query().Has(brandParam) {
			writeProblem(w, http.StatusForbidden, codeForbidden, "only root names a brand")
			return
		}
		if !a.limiter.allow(ctx, who.playerID) {
			writeProblem(w, http.StatusTooManyRequests, codeRateLimited, "too many requests this second, slow down")
			return
		}
		if inNamedBrand && isRoot(who) {
			a.serveRoot(w, r, rt, who)
			return
		}
		rt.handle(w, r, who)
	})
}

// open runs a route that takes no token: the same deadline, watchdog and
// bound of the body as guard, and instead of the checks of a token, of a
// right and of the limit of a player, who has no token yet, the check of
// the origin on a route of the session of the browser, 403 CSRF, then the
// limit of the address the request comes from, 429 above it.
func (a *api) open(rt route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		end := a.watchdog.Begin(watchdogRequest, a.cfg.WriteTimeout)
		defer end()
		ctx, cancel := context.WithTimeout(r.Context(), a.cfg.WriteTimeout-answerMargin)
		defer cancel()
		r = r.WithContext(ctx)
		r.Body = http.MaxBytesReader(w, r.Body, a.cfg.MaxBodyBytes)
		if rt.csrf && !a.fromOwnPage(r) {
			refuseCSRF(w)
			return
		}
		if !a.ipLimiter.allow(ctx, ipPrefix+a.proxies.clientAddress(r)) {
			writeProblem(w, http.StatusTooManyRequests, codeRateLimited, "too many requests this second, slow down")
			return
		}
		rt.handle(w, r, identity{})
	})
}

// optional runs a route whose token is optional (DEC-100172): a request
// that names a token takes every check of a route with a token, in the
// places of BFF_MAX_IN_FLIGHT and under the limit of its player, as k6
// reads the catalog; one without takes the checks of an open route, in the
// places of BFF_OPEN_MAX_IN_FLIGHT and under the limit of its address. A
// token that is not valid is 401, never a guest.
func (a *api) optional(rt route) http.Handler {
	withToken := limitInFlight(a.inFlight, a.overloaded, a.guard(rt))
	without := limitInFlight(a.openInFlight, a.openOverloaded, a.open(rt))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasToken(r) {
			withToken.ServeHTTP(w, r)
			return
		}
		without.ServeHTTP(w, r)
	})
}

// isTooLarge tells the error of a body above MaxBodyBytes.
func isTooLarge(err error) bool {
	var tooLarge *http.MaxBytesError
	return errors.As(err, &tooLarge)
}
