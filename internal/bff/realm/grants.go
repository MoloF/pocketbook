package realm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// grantAnswer is the token endpoint's answer to a grant: the tokens, and the
// ID token of a grant that asked for openid.
type grantAnswer struct {
	Tokens
	IDToken string `json:"id_token"`
}

// SignIn asks for the player's tokens by its player_id and password, through
// the sign-in client.
func (c *Client) SignIn(ctx context.Context, playerID, password string) (Tokens, error) {
	answer, err := c.grant(ctx, url.Values{
		"grant_type":    {"password"},
		"client_id":     {c.cfg.SigninClient},
		"client_secret": {c.cfg.SigninSecret},
		"username":      {playerID},
		"password":      {password},
	})
	if err != nil {
		return Tokens{}, fmt.Errorf("sign the player in: %w", err)
	}
	return answer.Tokens, nil
}

// Refresh asks for new tokens by a refresh token, through the client that
// issued it: the realm renews a token through its own client only.
func (c *Client) Refresh(ctx context.Context, refreshToken string) (Tokens, error) {
	client, secret := c.clientOf(refreshToken)
	answer, err := c.grant(ctx, url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {client},
		"client_secret": {secret},
		"refresh_token": {refreshToken},
	})
	if err != nil {
		return Tokens{}, fmt.Errorf("renew the tokens: %w", err)
	}
	return answer.Tokens, nil
}

// Logout ends the refresh token's session, through the client that issued
// it: the realm refuses the token from then on. invalid_grant is a session
// over already, so ended.
func (c *Client) Logout(ctx context.Context, refreshToken string) error {
	client, secret := c.clientOf(refreshToken)
	status, answer, err := c.post(ctx, c.cfg.LogoutURL, url.Values{"client_id": {client}, "client_secret": {secret}, "refresh_token": {refreshToken}})
	if err != nil {
		return fmt.Errorf("end the session: %w", err)
	}
	if status == http.StatusNoContent || status == http.StatusOK {
		return nil
	}
	switch reason := errorOf(answer); reason {
	case "invalid_grant":
		return nil
	case "invalid_client", "unauthorized_client":
		return fmt.Errorf("end the session: %w: status %d, %s", ErrClientRefused, status, reason)
	default:
		return fmt.Errorf("end the session: status %d, %q", status, reason)
	}
}

// ExchangeCode trades a staff sign-in's code for its tokens and ID token,
// through the staff client, with the verifier of the sign-in's PKCE and the
// address the realm sent the code to. An answer without an ID token is
// ErrNoIDToken with the tokens all the same: the realm holds their session,
// which the caller ends.
func (c *Client) ExchangeCode(ctx context.Context, code, verifier string) (tokens Tokens, idToken string, err error) {
	answer, err := c.grant(ctx, url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {c.cfg.StaffClient},
		"client_secret": {c.cfg.StaffSecret},
		"code":          {code},
		"code_verifier": {verifier},
		"redirect_uri":  {c.cfg.StaffRedirect},
	})
	if err != nil {
		return Tokens{}, "", fmt.Errorf("trade the code of the staff: %w", err)
	}
	if answer.IDToken == "" {
		return answer.Tokens, "", fmt.Errorf("trade the code of the staff: %w", ErrNoIDToken)
	}
	return answer.Tokens, answer.IDToken, nil
}

// clientOf is the client a refresh token was issued through, and its
// secret: the staff client when the token's azp names it, else the sign-in
// client. The azp is read without checking the token: the realm checks it,
// and refuses one whose azp lies as invalid_grant.
func (c *Client) clientOf(refreshToken string) (client, secret string) {
	if parts := strings.Split(refreshToken, "."); len(parts) == 3 {
		var claims struct {
			AZP string `json:"azp"`
		}
		if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil && json.Unmarshal(payload, &claims) == nil && claims.AZP == c.cfg.StaffClient {
			return c.cfg.StaffClient, c.cfg.StaffSecret
		}
	}
	return c.cfg.SigninClient, c.cfg.SigninSecret
}

// grant sends a grant of one of BFF's clients to the token endpoint.
// invalid_grant is the caller's, ErrWrongCredentials; invalid_client and
// unauthorized_client are BFF's, ErrClientRefused; any other refusal is a
// failure.
func (c *Client) grant(ctx context.Context, form url.Values) (grantAnswer, error) {
	status, body, err := c.post(ctx, c.cfg.TokenURL, form)
	if err != nil {
		return grantAnswer{}, err
	}
	if status != http.StatusOK {
		switch reason := errorOf(body); reason {
		case "invalid_grant":
			return grantAnswer{}, ErrWrongCredentials
		case "invalid_client", "unauthorized_client":
			return grantAnswer{}, fmt.Errorf("%w: status %d, %s", ErrClientRefused, status, reason)
		default:
			return grantAnswer{}, fmt.Errorf("status %d, %q", status, reason)
		}
	}
	var answer grantAnswer
	if err := json.Unmarshal(body, &answer); err != nil || answer.AccessToken == "" || answer.RefreshToken == "" {
		return grantAnswer{}, errors.New("no access_token and refresh_token in the answer")
	}
	if answer.TokenType == "" {
		answer.TokenType = "Bearer"
	}
	return answer, nil
}
