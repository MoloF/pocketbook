package httpapi

import (
	"net/http"
	"slices"

	"github.com/MoloF/pocketbook/internal/bff/realm"
)

// The browser's cookies. Only BFF sets and clears them, and every one is
// HttpOnly: no script of a page ever reads a token. Secure works on the
// stand's http://*.localhost, which the browser takes as a secure context.
const (
	// accessCookie holds the access token, sent to every route.
	accessCookie = "__Host-pb_access"
	// refreshCookie holds the refresh token, sent to the session's routes
	// only: the path is the browser's, behind the prefix /api the proxy
	// takes away.
	refreshCookie     = "__Secure-pb_refresh"
	refreshCookiePath = "/api/session"
	// pkceCookie holds a staff sign-in's state, nonce and verifier for the
	// five minutes it may take. It is SameSite=Lax: the realm sends the
	// browser back from another site.
	pkceCookie = "__Host-pb_pkce"
)

// csrfHeader is the header a page of a brand or of the back-office adds to
// every request it sends. No page of another site can send it without
// CORS, and BFF answers none.
const (
	csrfHeader = "X-Pocketbook-Request"
	csrfValue  = "1"
)

// codeCSRF is the code of a request the Origin check refused.
const codeCSRF = "CSRF"

// safeMethod is a method that changes nothing: its request needs no Origin
// check, and a browser sends no Origin with it on its own site.
func safeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// fromOwnPage reports whether the request comes from a page of a brand or
// of the back-office: its Origin is one of WebOrigins and it carries the
// pages' header. SameSite=Strict is the first line against a request forged
// by another site; this is the second.
func (a *API) fromOwnPage(r *http.Request) bool {
	return r.Header.Get(csrfHeader) == csrfValue && slices.Contains(a.cfg.WebOrigins, r.Header.Get("Origin"))
}

func refuseCSRF(w http.ResponseWriter) {
	writeProblem(w, http.StatusForbidden, codeCSRF, "the request does not come from a page of the site")
}

// setSessionCookies sets the tokens' cookies, each for its token's lifetime.
func setSessionCookies(w http.ResponseWriter, tokens realm.Tokens) {
	http.SetCookie(w, &http.Cookie{
		Name: accessCookie, Value: tokens.AccessToken, Path: "/", MaxAge: tokens.ExpiresIn,
		Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode,
	})
	http.SetCookie(w, &http.Cookie{
		Name: refreshCookie, Value: tokens.RefreshToken, Path: refreshCookiePath, MaxAge: tokens.RefreshExpiresIn,
		Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode,
	})
}

func clearSessionCookies(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{Name: accessCookie, Path: "/", MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
	http.SetCookie(w, &http.Cookie{Name: refreshCookie, Path: refreshCookiePath, MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
}
