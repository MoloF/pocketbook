package bff

import (
	"net/http"
	"slices"
	"strings"
)

// The cookies of the browser (MEC-WEB). Only BFF sets and clears them, and
// every one is HttpOnly: no script of a page ever reads a token. Secure
// works on http://*.localhost of the stand, which the browser takes as a
// secure context.
const (
	// accessCookie holds the access token, sent to every route.
	accessCookie = "__Host-pb_access"
	// refreshCookie holds the refresh token, sent to the routes of the
	// session only: the path is the one of the browser, behind the prefix
	// /api the proxy takes away.
	refreshCookie     = "__Secure-pb_refresh"
	refreshCookiePath = "/api/session"
	// pkceCookie holds the state, the nonce and the verifier of a sign-in
	// of the staff for the five minutes it may take. It is SameSite=Lax:
	// the realm sends the browser back from another site.
	pkceCookie = "__Host-pb_pkce"
)

// csrfHeader is the header a page of the brand or of the back-office adds
// to every request it sends (MEC-WEB). No page of another site can send it
// without CORS, and BFF answers none.
const (
	csrfHeader = "X-Pocketbook-Request"
	csrfValue  = "1"
)

// codeCSRF is the code of a request the check of its origin refused.
const codeCSRF = "CSRF"

// accessTokenOf returns the access token of the request and whether it
// came from the cookie: the header Authorization first, as k6 and the tests
// send it, else the cookie of the browser. A header that is no bearer token
// gives no token, never the cookie behind it.
func accessTokenOf(r *http.Request) (raw string, fromCookie bool) {
	if header := r.Header.Get("Authorization"); header != "" {
		raw, _ = strings.CutPrefix(header, "Bearer ")
		if raw == header {
			return "", false
		}
		return raw, false
	}
	cookie, err := r.Cookie(accessCookie)
	if err != nil {
		return "", false
	}
	return cookie.Value, true
}

// hasToken reports whether the request names a token at all, valid or
// not: a route whose token is optional then takes the checks of a token.
func hasToken(r *http.Request) bool {
	if r.Header.Get("Authorization") != "" {
		return true
	}
	_, err := r.Cookie(accessCookie)
	return err == nil
}

// safeMethod is a method that changes nothing: a request of it needs no
// check of its origin, and a browser sends no Origin with it on its own
// site.
func safeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// fromOwnPage reports whether the request comes from a page of a brand or
// of the back-office: its Origin is one of BFF_WEB_ORIGINS and it carries
// the header of the pages. SameSite=Strict is the first line against a
// request forged by another site; this is the second.
func (a *api) fromOwnPage(r *http.Request) bool {
	return r.Header.Get(csrfHeader) == csrfValue && slices.Contains(a.cfg.WebOrigins, r.Header.Get("Origin"))
}

// refuseCSRF answers a request the check of its origin refused.
func refuseCSRF(w http.ResponseWriter) {
	writeProblem(w, http.StatusForbidden, codeCSRF, "the request does not come from a page of the site")
}

// setSessionCookies sets the cookies of the tokens, each for the lifetime
// of its token.
func setSessionCookies(w http.ResponseWriter, tokens signedIn) {
	http.SetCookie(w, &http.Cookie{
		Name: accessCookie, Value: tokens.AccessToken, Path: "/", MaxAge: tokens.ExpiresIn,
		Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode,
	})
	http.SetCookie(w, &http.Cookie{
		Name: refreshCookie, Value: tokens.RefreshToken, Path: refreshCookiePath, MaxAge: tokens.RefreshExpiresIn,
		Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode,
	})
}

// clearSessionCookies clears the cookies of the tokens.
func clearSessionCookies(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{Name: accessCookie, Path: "/", MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
	http.SetCookie(w, &http.Cookie{Name: refreshCookie, Path: refreshCookiePath, MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
}
