package httpapi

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

	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/internal/bff/realm"
)

// The staff signs in to the back-office in the browser by a code of the
// realm's confidential staff client with PKCE S256. BFF never sees the
// password: the realm asks for it on its own page and sends the browser back
// with a code, which only BFF, with the client's secret and the sign-in's
// verifier, trades for the tokens.

// pkceLifetime is how long a staff sign-in may take, from GET /staff/login
// to GET /staff/callback.
const pkceLifetime = 5 * time.Minute

// staffLogin is GET /staff/login: a new state, nonce and verifier in the
// sign-in's cookie, and 302 to the realm's page with the state, the nonce
// and the verifier's challenge.
func (a *API) staffLogin(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	state, nonce, verifier := randomValue(), randomValue(), randomValue()
	http.SetCookie(w, &http.Cookie{
		Name: pkceCookie, Value: state + "." + nonce + "." + verifier, Path: "/", MaxAge: int(pkceLifetime / time.Second),
		Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	})
	challenge := sha256.Sum256([]byte(verifier))
	query := url.Values{
		"response_type":         {"code"},
		"client_id":             {a.cfg.StaffClient},
		"redirect_uri":          {a.cfg.StaffRedirectURL},
		"scope":                 {"openid"},
		"state":                 {state},
		"nonce":                 {nonce},
		"code_challenge":        {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}
	http.Redirect(w, r, a.cfg.AuthURL+"?"+query.Encode(), http.StatusFound)
}

// staffCallback is GET /staff/callback, where the realm sends the browser
// back. The query's state has to be the sign-in cookie's, the code is
// traded for the tokens with the verifier, the ID token has to carry the
// nonce, and the access token has to be one BFF takes, of a member of the
// staff: then the session's cookies are set on the back-office's host, and
// 302 to its first page. A player is 403: the back-office is not for
// players. A callback refused once the realm gave the tokens ends their
// session there at best: a realm that fails to is logged, and the answer
// stays. The sign-in's cookie serves one callback, whatever it answers.
func (a *API) staffCallback(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	nonce, verifier, code, ok := readCallback(w, r)
	if !ok {
		return
	}
	tokens, idToken, err := a.realm.ExchangeCode(r.Context(), code, verifier)
	// Once the realm gave tokens it holds their session: a callback that
	// refuses them ends it, so that their refresh token is not left alive
	// for the hours of a staff session. The logout runs even when the
	// browser has gone: its own deadline bounds it.
	endSession := func() {
		if tokens.RefreshToken == "" {
			return
		}
		if err := a.realm.Logout(context.WithoutCancel(r.Context()), tokens.RefreshToken); err != nil {
			a.logger.WarnContext(r.Context(), "the session of a refused sign-in of the staff was not ended in the realm", "error", err.Error())
		}
	}
	switch {
	case errors.Is(err, realm.ErrWrongCredentials):
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "the code of the sign-in is not valid: start again")
		return
	case err != nil:
		endSession()
		a.realmFailed(r.Context(), w, "the realm did not trade the code of a sign-in of the staff", err)
		return
	}
	if answer, ok := a.checkStaff(r.Context(), tokens, idToken, nonce); !ok {
		endSession()
		writeProblem(w, answer.status, answer.code, answer.message)
		return
	}
	setSessionCookies(w, tokens)
	http.Redirect(w, r, "/", http.StatusFound)
}

// readCallback clears the sign-in's cookie and reads the nonce and the
// verifier it holds and the code of a query whose state is the cookie's;
// else it writes 400 and reports false.
func readCallback(w http.ResponseWriter, r *http.Request) (nonce, verifier, code string, ok bool) {
	cookie, err := r.Cookie(pkceCookie)
	http.SetCookie(w, &http.Cookie{Name: pkceCookie, Path: "/", MaxAge: -1, Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode})
	if err != nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "no sign-in started here, or it took too long: start again")
		return "", "", "", false
	}
	state, nonce, verifier, found := pkceOf(cookie.Value)
	query := r.URL.Query()
	if !found || subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(state)) != 1 {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the sign-in is not the one started here: start again")
		return "", "", "", false
	}
	code = query.Get("code")
	if code == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the realm gave no code: start again")
		return "", "", "", false
	}
	return nonce, verifier, code, true
}

// checkStaff checks the traded tokens: an ID token with the sign-in's nonce,
// and an access token BFF takes, a staff member's. A sign-in that
// fails either gets the refusal and false.
func (a *API) checkStaff(ctx context.Context, tokens realm.Tokens, idToken, nonce string) (refusal, bool) {
	if id, err := a.staffIDTokens.Verify(ctx, idToken); err != nil || subtle.ConstantTimeCompare([]byte(id.Nonce), []byte(nonce)) != 1 {
		return refusal{http.StatusUnauthorized, codeUnauthenticated, "the sign-in is not the one started here: start again"}, false
	}
	who, err := a.auth.authenticate(ctx, tokens.AccessToken)
	if err != nil {
		return refusal{http.StatusUnauthorized, codeUnauthenticated, "a valid token is required"}, false
	}
	if !who.IsStaff() {
		return refusal{http.StatusForbidden, codeForbidden, "the back-office is for the staff: support, finance, admin or root"}, false
	}
	return refusal{}, true
}

// randomValue is 32 random bytes in base64url: a state, a nonce or a
// verifier of 43 characters, the shortest verifier RFC 7636 takes.
func randomValue() string {
	value := make([]byte, 32)
	_, _ = rand.Read(value)
	return base64.RawURLEncoding.EncodeToString(value)
}

// pkceOf splits a sign-in's cookie into its state, nonce and verifier.
func pkceOf(value string) (state, nonce, verifier string, found bool) {
	parts := strings.Split(value, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}
