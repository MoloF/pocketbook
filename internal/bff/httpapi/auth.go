package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"

	"github.com/MoloF/pocketbook/internal/bff/access"
)

// authenticator checks a request's token: its signature by the keys held in
// memory, its issuer, its audience and its expiry.
type authenticator struct {
	verifier *oidc.IDTokenVerifier
}

// newAuthenticator checks the tokens of issuer for audience; now is the
// clock the expiry is judged by.
func newAuthenticator(issuer, audience string, keys oidc.KeySet, now func() time.Time) *authenticator {
	return &authenticator{verifier: oidc.NewVerifier(issuer, keys, &oidc.Config{
		ClientID:             audience,
		SupportedSigningAlgs: []string{oidc.RS256},
		Now:                  now,
	})}
}

// errNoToken is a request without a token, errNoSubject a token that names
// no user: a request's player is its subject, and the limit of requests
// counts by it.
var (
	errNoToken   = errors.New("no token")
	errNoSubject = errors.New("the token names no subject")
)

// authenticate returns who the access token raw belongs to, or an error
// when there is none or BFF does not take it. The error never quotes the
// token.
func (a *authenticator) authenticate(ctx context.Context, raw string) (access.Identity, error) {
	if raw == "" {
		return access.Identity{}, errNoToken
	}
	token, err := a.verifier.Verify(ctx, raw)
	if err != nil {
		return access.Identity{}, err
	}
	if token.Subject == "" {
		return access.Identity{}, errNoSubject
	}
	var claims access.Claims
	if err := token.Claims(&claims); err != nil {
		return access.Identity{}, err
	}
	return access.Identify(token.Subject, token.Expiry, claims), nil
}

// accessTokenOf returns the request's access token and whether it came from
// the cookie: the header Authorization first, as k6 and the tests send it,
// else the browser's cookie. A header that is no bearer token gives no
// token, never the cookie behind it.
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

// hasToken reports whether the request names a token at all, valid or not:
// a route whose token is optional then takes the checks of a token.
func hasToken(r *http.Request) bool {
	if r.Header.Get("Authorization") != "" {
		return true
	}
	_, err := r.Cookie(accessCookie)
	return err == nil
}
