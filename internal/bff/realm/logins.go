package realm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
)

// A player's login keeps nothing personal: its user name is the player_id,
// with the password, the group of players and the brand's membership; the
// email lives in player-service, encrypted.

// playersGroup gives a user the role player.
const playersGroup = "/players"

// userNotFound is the error the admin API answers 404 with for a user it does
// not have. A 404 with another error, "Realm not found." for one, is a wrong
// address of BFF, not a user removed before.
const userNotFound = "User not found"

// organizationNotFound is Keycloak's errorMessage of a 404 for a missing
// organization; it tells a brand that is not there from a wrong address.
const organizationNotFound = "Organization not found."

// errLoginGone is a login whose id the realm no longer has.
var errLoginGone = errors.New("the realm has no login of the id")

// BrandExists reads the brand's organization: 200 is a brand, a 404 that
// names the organization as missing is none, anything else a failure.
func (c *Client) BrandExists(ctx context.Context, brandID string) (bool, error) {
	token, err := c.serviceToken(ctx)
	if err != nil {
		return false, err
	}
	status, answer, _, err := c.admin(ctx, token, http.MethodGet, c.cfg.AdminURL+"/organizations/"+url.PathEscape(brandID), nil)
	switch {
	case err != nil:
		return false, fmt.Errorf("read the organization of the brand: %w", err)
	case status == http.StatusOK:
		return true, nil
	case status == http.StatusNotFound && errorMessageOf(answer) == organizationNotFound:
		return false, nil
	}
	return false, fmt.Errorf("read the organization of the brand: status %d, %q", status, errorOf(answer))
}

// MakeLogin makes the player's user and makes it a member of its brand;
// searched is true when a login made before had no recorded id and was
// found by its user name.
//
// known is the id of a login an earlier sign-up of the player made: it is
// reached with no search, which the fine-grained permissions make slow, and
// takes this sign-up's password. A known id the realm no longer has is a
// login to make anew. The realm picks a new user's id, so record gets it as
// soon as the realm answers, before the membership: a repeat after a failed
// membership then finds it.
//
// A failed membership is an error and the login stays: it cannot sign in,
// because player-service finds a player by email only once the registration
// is finished, and the repeat finishes it. It is never removed here: a
// parallel repeat of the same sign-up may have finished the registration
// with it.
func (c *Client) MakeLogin(
	ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error,
) (searched bool, err error) {
	token, err := c.serviceToken(ctx)
	if err != nil {
		return false, err
	}
	id := known
	if id != "" {
		switch err := c.setPassword(ctx, token, id, password); {
		case errors.Is(err, errLoginGone):
			id = ""
		case err != nil:
			return false, err
		}
	}
	if id == "" {
		if id, searched, err = c.newLogin(ctx, token, playerID, password); err != nil {
			return searched, err
		}
		if err := record(ctx, id); err != nil {
			return searched, fmt.Errorf("record the id of the login of the player: %w", err)
		}
	}
	return searched, c.addMember(ctx, token, brandID, id)
}

// addMember makes the user a member of the brand; one that is a member
// already is no error.
func (c *Client) addMember(ctx context.Context, token, brandID, id string) error {
	member, err := json.Marshal(id)
	if err != nil {
		return err
	}
	status, answer, _, err := c.admin(ctx, token, http.MethodPost, c.cfg.AdminURL+"/organizations/"+url.PathEscape(brandID)+"/members", member)
	if err != nil {
		return fmt.Errorf("make the player a member of its brand: %w", err)
	}
	if status != http.StatusCreated && status != http.StatusConflict {
		return fmt.Errorf("make the player a member of its brand: status %d, %q", status, errorOf(answer))
	}
	return nil
}

// newLogin makes the player's user and returns its id. A user name the realm
// has already is a login made before whose id was not recorded: it is found
// by a search, searched, and takes the password.
func (c *Client) newLogin(ctx context.Context, token, playerID, password string) (id string, searched bool, err error) {
	user, err := json.Marshal(map[string]any{
		"username": playerID,
		"enabled":  true,
		"groups":   []string{playersGroup},
		"credentials": []map[string]any{
			{"type": "password", "value": password, "temporary": false},
		},
	})
	if err != nil {
		return "", false, err
	}
	status, answer, location, err := c.admin(ctx, token, http.MethodPost, c.cfg.AdminURL+"/users", user)
	switch {
	case err != nil:
		return "", false, fmt.Errorf("make the user of the player: %w", err)
	case status == http.StatusCreated && location != "":
		return path.Base(location), false, nil
	case status != http.StatusConflict:
		return "", false, fmt.Errorf("make the user of the player: status %d, %q", status, errorOf(answer))
	}
	ids, err := c.userIDs(ctx, token, playerID)
	if err != nil {
		return "", true, err
	}
	if len(ids) != 1 {
		return "", true, fmt.Errorf("the user of the player: the realm has %d users of its name", len(ids))
	}
	return ids[0], true, c.setPassword(ctx, token, ids[0], password)
}

// setPassword gives the user the password, errLoginGone when the realm has
// no user of the id.
func (c *Client) setPassword(ctx context.Context, token, id, password string) error {
	credential, err := json.Marshal(map[string]any{"type": "password", "value": password, "temporary": false})
	if err != nil {
		return err
	}
	status, answer, _, err := c.admin(ctx, token, http.MethodPut, c.cfg.AdminURL+"/users/"+url.PathEscape(id)+"/reset-password", credential)
	switch {
	case err != nil:
		return fmt.Errorf("set the password of the user of the player: %w", err)
	case status == http.StatusNoContent:
		return nil
	case status == http.StatusNotFound && errorOf(answer) == userNotFound:
		return errLoginGone
	}
	return fmt.Errorf("set the password of the user of the player: status %d, %q", status, errorOf(answer))
}

// RemoveLogin deletes the user of the id. A user the realm does not have was
// removed before: a repeat of DELETE /me after a failure ends here.
func (c *Client) RemoveLogin(ctx context.Context, loginID string) error {
	token, err := c.serviceToken(ctx)
	if err != nil {
		return err
	}
	return c.deleteUser(ctx, token, loginID)
}

// Remove finds the player's user by its user name and deletes it, for a
// login whose id a failure left unrecorded: a search the fine-grained
// permissions make slow. A user the realm does not have was removed before.
func (c *Client) Remove(ctx context.Context, playerID string) error {
	token, err := c.serviceToken(ctx)
	if err != nil {
		return err
	}
	ids, err := c.userIDs(ctx, token, playerID)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := c.deleteUser(ctx, token, id); err != nil {
			return err
		}
	}
	return nil
}

// deleteUser deletes the user of the id: 204, or a 404 that names the user
// as missing, is success.
func (c *Client) deleteUser(ctx context.Context, token, id string) error {
	status, answer, _, err := c.admin(ctx, token, http.MethodDelete, c.cfg.AdminURL+"/users/"+url.PathEscape(id), nil)
	if err != nil {
		return fmt.Errorf("remove the user from the realm: %w", err)
	}
	if status != http.StatusNoContent && (status != http.StatusNotFound || errorOf(answer) != userNotFound) {
		return fmt.Errorf("remove the user from the realm: status %d, %q", status, errorOf(answer))
	}
	return nil
}

// userIDs finds the users whose user name is the player_id: one, or none.
func (c *Client) userIDs(ctx context.Context, token, playerID string) ([]string, error) {
	query := url.Values{"username": {playerID}, "exact": {"true"}, "briefRepresentation": {"true"}}
	status, answer, _, err := c.admin(ctx, token, http.MethodGet, c.cfg.AdminURL+"/users?"+query.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("find the user of the player: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("find the user of the player: status %d, %q", status, errorOf(answer))
	}
	var users []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(answer, &users); err != nil {
		return nil, fmt.Errorf("find the user of the player: %w", err)
	}
	ids := make([]string, 0, len(users))
	for _, user := range users {
		ids = append(ids, user.ID)
	}
	return ids, nil
}

// serviceToken asks for a token of the service account for the admin API.
func (c *Client) serviceToken(ctx context.Context) (string, error) {
	status, answer, err := c.post(ctx, c.cfg.TokenURL, url.Values{
		"grant_type": {"client_credentials"}, "client_id": {c.cfg.AdminClient}, "client_secret": {c.cfg.AdminSecret},
	})
	if err != nil {
		return "", fmt.Errorf("the token of the service account: %w", err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("the token of the service account: status %d", status)
	}
	var body struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(answer, &body); err != nil || body.AccessToken == "" {
		return "", errors.New("the token of the service account: no access_token in the answer")
	}
	return body.AccessToken, nil
}

// errorOf is the error an answer of the realm names, empty without one.
func errorOf(answer []byte) string {
	var body struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(answer, &body)
	return body.Error
}

// errorMessageOf is the errorMessage an answer of the admin API names, empty
// without one: some of its 404s name their reason there.
func errorMessageOf(answer []byte) string {
	var body struct {
		ErrorMessage string `json:"errorMessage"`
	}
	_ = json.Unmarshal(answer, &body)
	return body.ErrorMessage
}
