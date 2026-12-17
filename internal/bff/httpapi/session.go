package httpapi

import (
	"errors"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/internal/bff/realm"
)

// The browser's session: the tokens live in the HttpOnly cookies BFF sets
// and clears, never in a body a script reads. The session's routes pass the
// Origin check with a token or without: a page of another site could
// otherwise sign a browser in to an account of its own.

// sessionAnswer is the body of POST /session and of POST /session/refresh:
// the tokens' lifetimes in seconds, and no token.
type sessionAnswer struct {
	ExpiresIn        int `json:"expires_in"`
	RefreshExpiresIn int `json:"refresh_expires_in"`
}

// sessionView is the body of GET /session: what a page needs to know of a
// token it cannot read. It names no email and no name.
type sessionView struct {
	BrandID   string   `json:"brand_id"`
	Roles     []string `json:"roles"`
	ExpiresAt string   `json:"expires_at"`
}

// openSession is POST /session: POST /signin's body, steps and refusals,
// with the tokens in the cookies.
func (a *API) openSession(w http.ResponseWriter, r *http.Request, _ access.Identity) {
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

// refreshSession is POST /session/refresh: the realm renews the refresh
// cookie's tokens through the client that issued them, and the new ones
// replace the cookies. A refresh token the realm does not take, or none, is
// 401 with the cookies cleared: the page shows the sign-in form.
func (a *API) refreshSession(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	cookie, err := r.Cookie(refreshCookie)
	if err != nil || cookie.Value == "" {
		clearSessionCookies(w)
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "no session, sign in again")
		return
	}
	tokens, err := a.realm.Refresh(r.Context(), cookie.Value)
	switch {
	case errors.Is(err, realm.ErrWrongCredentials):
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

// closeSession is DELETE /session: the realm ends the refresh token's
// session, so that the token is refused from then on, and the cookies are
// cleared; 204. A session the realm ended before is ended. A realm that
// fails keeps the cookies and answers 503: a repeat ends the session, which
// clearing the cookies alone would leave alive for its refresh token's
// lifetime.
func (a *API) closeSession(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	if cookie, err := r.Cookie(refreshCookie); err == nil && cookie.Value != "" {
		if err := a.realm.Logout(r.Context(), cookie.Value); err != nil {
			a.realmFailed(r.Context(), w, "the realm did not end a session", err)
			return
		}
	}
	clearSessionCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

// getSession is GET /session: the brand, the roles and the end of the
// request's token, from the header or the cookie.
func (a *API) getSession(w http.ResponseWriter, _ *http.Request, who access.Identity) {
	view := sessionView{BrandID: who.BrandID, Roles: make([]string, 0, len(who.Roles)), ExpiresAt: who.Expires.UTC().Format(time.RFC3339)}
	for _, r := range who.Roles {
		view.Roles = append(view.Roles, string(r))
	}
	writeJSON(w, http.StatusOK, view)
}
