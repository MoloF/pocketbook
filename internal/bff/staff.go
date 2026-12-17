package bff

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// The sign-in of the staff in the browser (MEC-WEB, DEC-100163): a code of
// the confidential client pocketbook-bff-staff with PKCE S256. BFF never
// sees the password of a member of the staff; the realm asks for it on its
// own page and sends the browser back with a code, which only BFF, with the
// secret of the client and the verifier of this sign-in, trades for the
// tokens.

// pkceLifetime is how long a sign-in of the staff may take, from GET
// /staff/login to GET /staff/callback.
const pkceLifetime = 5 * time.Minute

// staffLogin is GET /staff/login: a new state, nonce and verifier in the
// cookie of the sign-in, and 302 to the page of the realm with the state,
// the nonce and the challenge of the verifier.
func (a *api) staffLogin(w http.ResponseWriter, r *http.Request, _ identity) {
	state, nonce, verifier := randomValue(), randomValue(), randomValue()
	http.SetCookie(w, &http.Cookie{
		Name: pkceCookie, Value: state + "." + nonce + "." + verifier, Path: "/", MaxAge: int(pkceLifetime / time.Second),
		Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	})
	challenge := sha256.Sum256([]byte(verifier))
	query := url.Values{
		"response_type":         {"code"},
		"client_id":             {a.cfg.KeycloakStaffClient},
		"redirect_uri":          {a.cfg.StaffRedirectURL},
		"scope":                 {"openid"},
		"state":                 {state},
		"nonce":                 {nonce},
		"code_challenge":        {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}
	http.Redirect(w, r, a.cfg.KeycloakAuthURL+"?"+query.Encode(), http.StatusFound)
}

// staffCallback is GET /staff/callback, where the realm sends the browser
// back: the state of the query has to be the one of the cookie of the
// sign-in, the code is traded for the tokens with the verifier, the ID token
// has to carry the nonce, and the access token has to be one BFF takes, of
// a member of the staff. Then the cookies of the session are set on the
// host of the back-office, and 302 to its first page. A token of a player
// is 403: the back-office is not for players. A callback refused once the
// realm gave the tokens ends their session there, at the best: a realm that
// fails to is logged, and the answer stays. The cookie of the sign-in
// serves one callback, whatever it answers.
func (a *api) staffCallback(w http.ResponseWriter, r *http.Request, _ identity) {
	cookie, err := r.Cookie(pkceCookie)
	http.SetCookie(w, &http.Cookie{Name: pkceCookie, Path: "/", MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode})
	if err != nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "no sign-in started here, or it took too long: start again")
		return
	}
	state, nonce, verifier, found := pkceOf(cookie.Value)
	query := r.URL.Query()
	if !found || subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(state)) != 1 {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the sign-in is not the one started here: start again")
		return
	}
	code := query.Get("code")
	if code == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the realm gave no code: start again")
		return
	}
	tokens, idToken, err := a.accounts.exchangeCode(r.Context(), code, verifier)
	// Once the realm gave tokens it holds their session: a callback that
	// refuses them ends it, so that their refresh token is not left alive
	// for the hours of a session of the staff. The logout runs even when
	// the browser has gone: its own deadline bounds it.
	endSession := func() {
		if tokens.RefreshToken == "" {
			return
		}
		if err := a.accounts.logout(context.WithoutCancel(r.Context()), tokens.RefreshToken); err != nil {
			a.logger.WarnContext(r.Context(), "the session of a refused sign-in of the staff was not ended in the realm", "error", err.Error())
		}
	}
	switch {
	case errors.Is(err, errWrongCredentials):
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "the code of the sign-in is not valid: start again")
		return
	case err != nil:
		endSession()
		a.realmFailed(r.Context(), w, "the realm did not trade the code of a sign-in of the staff", err)
		return
	}
	refuse := func(status int, code, message string) {
		endSession()
		writeProblem(w, status, code, message)
	}
	if id, err := a.staffIDTokens.Verify(r.Context(), idToken); err != nil || subtle.ConstantTimeCompare([]byte(id.Nonce), []byte(nonce)) != 1 {
		refuse(http.StatusUnauthorized, codeUnauthenticated, "the sign-in is not the one started here: start again")
		return
	}
	who, err := a.auth.authenticate(r.Context(), tokens.AccessToken)
	if err != nil {
		refuse(http.StatusUnauthorized, codeUnauthenticated, "a valid token is required")
		return
	}
	if !isStaff(who) {
		refuse(http.StatusForbidden, codeForbidden, "the back-office is for the staff: support, finance, admin or root")
		return
	}
	setSessionCookies(w, tokens)
	http.Redirect(w, r, "/", http.StatusFound)
}

// randomValue is 32 random bytes in base64url: a state, a nonce or a
// verifier of 43 characters, the shortest verifier RFC 7636 takes.
func randomValue() string {
	value := make([]byte, 32)
	_, _ = rand.Read(value)
	return base64.RawURLEncoding.EncodeToString(value)
}

// pkceOf splits the cookie of a sign-in into its state, nonce and
// verifier.
func pkceOf(value string) (state, nonce, verifier string, found bool) {
	parts := strings.Split(value, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}
