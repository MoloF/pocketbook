package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/internal/bff/access"
)

// watchdogRequest is the name the requests are watched under.
const watchdogRequest = "request"

// AnswerMargin is what a request keeps of WriteTimeout to write its answer
// in: Redis and the calls of the services run under the deadline
// WriteTimeout - AnswerMargin. net/http counts WriteTimeout from the end of
// the headers and cuts off an answer written after it, so a 504 that came
// just then would reach the client as a broken connection.
const AnswerMargin = 500 * time.Millisecond

// guard serves a route with a token, its checks in order: no valid token is
// 401; a token from the cookie on a request that changes something, not from
// the site's pages, 403 CSRF; a caller without the right, or not root and
// naming a brand, 403; over the player's limit 429. Root then gets the
// brand its request names. Only then does the handler run, under the
// request's deadline and the watchdog, its body bounded by MaxBodyBytes.
func (a *API) guard(rt route) http.Handler {
	inNamedBrand := access.InNamedBrand(rt.Operation)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r, done := a.begin(w, r)
		defer done()

		raw, fromCookie := accessTokenOf(r)
		who, err := a.auth.authenticate(r.Context(), raw)
		if err != nil {
			// The reason stays here: it may quote the token, and the client
			// learns nothing it could use.
			writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "a valid token is required")
			return
		}
		// A request with the header Authorization needs no check: no page of
		// another site can make a browser send it.
		if (rt.csrf || fromCookie && !safeMethod(r.Method)) && !a.fromOwnPage(r) {
			refuseCSRF(w)
			return
		}
		if !who.May(rt.Operation) {
			writeProblem(w, http.StatusForbidden, codeForbidden, "the token does not allow this operation")
			return
		}
		// Any other token acts in its own brand: a brand it names would be
		// ignored, so the request is refused instead.
		if inNamedBrand && !who.IsRoot() && r.URL.Query().Has(brandParam) {
			writeProblem(w, http.StatusForbidden, codeForbidden, "only root names a brand")
			return
		}
		if !a.playerLimit.Allow(r.Context(), who.PlayerID) {
			writeProblem(w, http.StatusTooManyRequests, codeRateLimited, "too many requests this second, slow down")
			return
		}
		if inNamedBrand && who.IsRoot() {
			a.serveRoot(w, r, rt, who)
			return
		}
		rt.handle(w, r, who)
	})
}

// open serves a token-free route: guard's deadline, watchdog and body
// limit; then, in place of the token, right and player checks, an Origin
// check on the browser session's routes (403) and a per-address rate limit
// (429).
func (a *API) open(rt route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r, done := a.begin(w, r)
		defer done()
		if rt.csrf && !a.fromOwnPage(r) {
			refuseCSRF(w)
			return
		}
		if !a.addressLimit.Allow(r.Context(), clientAddress(a.cfg.TrustedProxies, r)) {
			writeProblem(w, http.StatusTooManyRequests, codeRateLimited, "too many requests this second, slow down")
			return
		}
		rt.handle(w, r, access.Identity{})
	})
}

// optional serves a route whose token is optional. A request that names a
// token takes every check of a token, in the places of MaxInFlight and
// under its player's limit, as k6 reads the catalog; one without, the
// checks of a token-free route. A token that is not valid is 401, never a
// guest.
func (a *API) optional(rt route) http.Handler {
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

// begin puts the request under its deadline, WriteTimeout - AnswerMargin,
// and under the watchdog, and bounds its body. done ends both.
func (a *API) begin(w http.ResponseWriter, r *http.Request) (*http.Request, func()) {
	end := a.watchdog.Begin(watchdogRequest, a.cfg.WriteTimeout)
	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.WriteTimeout-AnswerMargin)
	r = r.WithContext(ctx)
	r.Body = http.MaxBytesReader(w, r.Body, a.cfg.MaxBodyBytes)
	return r, func() {
		cancel()
		end()
	}
}
