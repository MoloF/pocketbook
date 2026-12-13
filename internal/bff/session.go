package bff

import (
	"errors"
	"net/http"
	"time"
)

// The session of the browser (MEC-WEB, DEC-100163): the tokens live in the
// HttpOnly cookies BFF sets and clears, never in a body a script reads. The
// routes of the session pass the check of the origin whether a token comes
// with them or not: a page of another site could otherwise sign a browser
// in to an account of its own.

// sessionAnswer is the body of POST /session and of POST /session/refresh:
// the lifetimes of the tokens in seconds, and no token.
type sessionAnswer struct {
	ExpiresIn        int `json:"expires_in"`
	RefreshExpiresIn int `json:"refresh_expires_in"`
}

// sessionView is the body of GET /session: what the page needs to know of a
// token it cannot read (DEC-100173). It names no email and no name.
type sessionView struct {
	BrandID   string   `json:"brand_id"`
	Roles     []string `json:"roles"`
	ExpiresAt string   `json:"expires_at"`
}

// openSession is POST /session: the sign-in of POST /signin, its body, its
// steps and its refusals, with the tokens in the cookies.
func (a *api) openSession(w http.ResponseWriter, r *http.Request, _ identity) {
	var body signInBody
	if !a.readBody(w, r, &body) {
		return
	}
	tokens, signedIn := a.signInPlayer(w, r, body)
	if !signedIn {
		return
	}
	setSessionCookies(w, tokens)
	writeJSON(w, http.StatusOK, sessionAnswer{ExpiresIn: tokens.ExpiresIn, RefreshExpiresIn: tokens.RefreshExpiresIn})
}

// refreshSession is POST /session/refresh: the realm renews the tokens of
// the refresh cookie through the client that issued them, and the new ones
// replace the cookies. A refresh token the realm does not take, or none,
// is 401 with the cookies cleared: the page shows the form of the sign-in.
func (a *api) refreshSession(w http.ResponseWriter, r *http.Request, _ identity) {
	cookie, err := r.Cookie(refreshCookie)
	if err != nil || cookie.Value == "" {
		clearSessionCookies(w)
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "no session, sign in again")
		return
	}
	tokens, err := a.accounts.refresh(r.Context(), cookie.Value)
	switch {
	case errors.Is(err, errWrongCredentials):
		clearSessionCookies(w)
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "the session is over, sign in again")
		return
	case err != nil:
		a.realmFailed(r.Context(), w, "the realm did not renew the tokens of a session", err)
		return
	}
	setSessionCookies(w, tokens)
	writeJSON(w, http.StatusOK, sessionAnswer{ExpiresIn: tokens.ExpiresIn, RefreshExpiresIn: tokens.RefreshExpiresIn})
}

// closeSession is DELETE /session: the realm ends the session of the
// refresh token, so that the token is refused from then on, and the cookies
// are cleared; 204. A session the realm ended before is ended. A realm that
// fails keeps the cookies and answers 503: a repeat ends the session, which
// clearing the cookies alone would leave alive for the lifetime of its
// refresh token.
func (a *api) closeSession(w http.ResponseWriter, r *http.Request, _ identity) {
	if cookie, err := r.Cookie(refreshCookie); err == nil && cookie.Value != "" {
		if err := a.accounts.logout(r.Context(), cookie.Value); err != nil {
			a.realmFailed(r.Context(), w, "the realm did not end a session", err)
			return
		}
	}
	clearSessionCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

// getSession is GET /session: the brand, the roles and the end of the
// token of the request, from the header or the cookie.
func (a *api) getSession(w http.ResponseWriter, _ *http.Request, who identity) {
	view := sessionView{BrandID: who.brandID, Roles: make([]string, 0, len(who.roles)), ExpiresAt: who.expires.UTC().Format(time.RFC3339)}
	for _, r := range who.roles {
		view.Roles = append(view.Roles, string(r))
	}
	writeJSON(w, http.StatusOK, view)
}
