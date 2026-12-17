package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/internal/bff/realm"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The routes of /me serve the token's player its own profile in
// player-service; POST /signup, POST /signin and POST /token/refresh make a
// player, sign it in by email and renew its tokens, with no token. A body's
// personal values, the password and the refresh token among them, are held
// as pii.String from the moment they are read: a log line or a span that
// meets one by mistake prints the mask.

type signUpBody struct {
	BrandID  string     `json:"brand_id"`
	FullName pii.String `json:"full_name"`
	Email    pii.String `json:"email"`
	Currency string     `json:"currency"`
	Password pii.String `json:"password"`
}

type signInBody struct {
	BrandID  string     `json:"brand_id"`
	Email    pii.String `json:"email"`
	Password pii.String `json:"password"`
}

type refreshBody struct {
	RefreshToken pii.String `json:"refresh_token"`
}

// limitsBody is the body of PUT /me/limits: an amount as a decimal string,
// empty for no limit.
type limitsBody struct {
	DailyStake string `json:"daily_stake"`
}

type kycBody struct {
	DocumentNumber pii.String `json:"document_number"`
}

// A sign-up's password has minPasswordChars characters at least and
// maxPasswordBytes bytes at most, the most BFF passes on to the realm.
const (
	minPasswordChars = 8
	maxPasswordBytes = 256
)

// maxIdempotencyKeyBytes bounds a sign-up's Idempotency-Key, as
// player-service does.
const maxIdempotencyKeyBytes = 128

const (
	// codeAccountNotRemoved: the player is erased and its user is still in
	// the realm; a repeat of DELETE /me removes it.
	codeAccountNotRemoved = "ACCOUNT_NOT_REMOVED"
	// codeSignUpNotFinished: the player is registered and its login is not
	// made yet; a repeat of POST /signup with the same Idempotency-Key and
	// email finishes it.
	codeSignUpNotFinished = "SIGNUP_NOT_FINISHED"
)

// wrongCredentials is the one answer to a sign-in that does not take: an
// unknown email and a wrong password get the same status, code and message,
// so that no answer tells whether an email is known.
const wrongCredentials = "the email or the password is wrong"

// signUp is POST /signup: everything in the stand's database first, then the
// login. player-service registers the player under a new player_id, a UUID
// v7, its profile encrypted and its registration unfinished; then the realm
// gets its login, the player_id as the user name with the password, the role
// player and the brand, and nothing personal; then player-service finishes
// the registration. A login that cannot be made loses nothing and blocks
// nobody: the answer is 503 SIGNUP_NOT_FINISHED, and a repeat with the same
// Idempotency-Key and email finds the registration it started and makes its
// login. Without that key nobody finishes it, and after PLAYER_SIGNUP_TTL
// its email is free again. A brand the realm has no organization of is
// refused before anything is written.
func (a *API) signUp(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	var body signUpBody
	if !a.readBody(w, r, &body) {
		return
	}
	key, brand, ok := a.checkSignUp(w, r, body)
	if !ok {
		return
	}
	response, err := a.players.Register(r.Context(), &playerv1.RegisterRequest{
		BrandId:        brand,
		PlayerId:       uuid.Must(uuid.NewV7()).String(),
		FullName:       body.FullName.Reveal(),
		Email:          body.Email.Reveal(),
		Currency:       body.Currency,
		IdempotencyKey: key,
	})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "Register", err)
		return
	}
	// A repeat answers the player of the registration it started, and the
	// link to its user when the first one recorded it.
	playerID := response.GetProfile().GetPlayerId()
	if !a.makeLogin(w, r, brand, playerID, body.Password.Reveal(), response.GetLogin()) {
		return
	}
	if _, err := a.players.FinishRegistration(r.Context(), &playerv1.FinishRegistrationRequest{BrandId: brand, PlayerId: playerID}); err != nil {
		a.logger.WarnContext(r.Context(), "the registration of a new player was not finished: it waits for a repeat",
			"player_id", playerID, "error", status.Convert(err).Message())
		writeProblem(w, http.StatusServiceUnavailable, codeSignUpNotFinished, "the sign-up did not finish, repeat it with the same Idempotency-Key")
		return
	}
	writeProto(w, http.StatusCreated, response)
}

// checkSignUp checks a sign-up before anything is written: its key, its
// brand, which the realm has to have, and its password. It returns the key
// and the brand's canonical id; else it writes the refusal and reports
// false.
func (a *API) checkSignUp(w http.ResponseWriter, r *http.Request, body signUpBody) (key, brand string, ok bool) {
	key = r.Header.Get(idempotencyKeyHeader)
	if key == "" || len(key) > maxIdempotencyKeyBytes {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, fmt.Sprintf("the header Idempotency-Key of 1 to %d bytes is required", maxIdempotencyKeyBytes))
		return "", "", false
	}
	id, err := uuid.Parse(body.BrandID)
	if err != nil || id == uuid.Nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "brand_id is not a UUID")
		return "", "", false
	}
	if password := body.Password.Reveal(); utf8.RuneCountInString(password) < minPasswordChars || len(password) > maxPasswordBytes {
		writeProblem(w, http.StatusBadRequest, codeBadRequest,
			fmt.Sprintf("the password must be %d characters at least and %d bytes at most", minPasswordChars, maxPasswordBytes))
		return "", "", false
	}
	exists, err := a.realm.BrandExists(r.Context(), id.String())
	if err != nil {
		a.logger.WarnContext(r.Context(), "the realm did not tell whether the brand exists", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the sign-up is not available now, try again")
		return "", "", false
	}
	if !exists {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "no such brand")
		return "", "", false
	}
	return key, id.String(), true
}

// makeLogin makes the registered player's login, reaching the one a link
// names, and records a new login's id in player-service. It reports whether
// the login is made; else it writes 503 SIGNUP_NOT_FINISHED.
func (a *API) makeLogin(w http.ResponseWriter, r *http.Request, brand, playerID, password string, link *playerv1.Login) bool {
	record := func(ctx context.Context, userID string) error {
		_, err := a.players.RecordLogin(ctx, &playerv1.RecordLoginRequest{
			BrandId: brand, PlayerId: playerID, Login: &playerv1.Login{Issuer: a.cfg.Issuer, UserId: userID},
		})
		return err
	}
	searched, err := a.realm.MakeLogin(r.Context(), playerID, password, brand, a.userOf(link), record)
	if searched {
		a.logger.WarnContext(r.Context(), "the login of a player was found by a search of the realm: its id had not been recorded", "player_id", playerID)
	}
	if err != nil {
		a.logger.WarnContext(r.Context(), "the login of a new player was not made: its registration waits for a repeat", "player_id", playerID, "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeSignUpNotFinished, "the sign-up did not finish, repeat it with the same Idempotency-Key")
		return false
	}
	return true
}

// signIn is POST /signin: the player's tokens in the body, for k6 and the
// tests. The browser signs in by POST /session, whose tokens go to its
// cookies instead.
func (a *API) signIn(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	var body signInBody
	if !a.readBody(w, r, &body) {
		return
	}
	if tokens, signedIn := a.signInPlayer(w, r, body); signedIn {
		writeJSON(w, http.StatusOK, tokens)
	}
}

// signInPlayer signs in the body's player: player-service finds the player
// of the email in the brand by its blind index, and the realm signs it in by
// its player_id and the password. Every refusal is the same 401 and takes
// the same steps: an unknown email and a player whose sign-in is locked read
// the lock of a login that never exists and send that login with the
// password to the realm, whose answer is not read; a wrong password counts
// towards its player's lock. A realm that refuses BFF's client is 503 and a
// log line, never a wrong password. It returns the tokens, or writes the
// refusal and reports false.
func (a *API) signInPlayer(w http.ResponseWriter, r *http.Request, body signInBody) (realm.Tokens, bool) {
	found, err := a.players.FindPlayer(r.Context(), &playerv1.FindPlayerRequest{BrandId: body.BrandID, Email: body.Email.Reveal()})
	if err != nil && status.Code(err) != codes.NotFound {
		a.writeCallError(r.Context(), w, playerService, "FindPlayer", err)
		return realm.Tokens{}, false
	}
	known, playerID := found.GetPlayerId() != "", found.GetPlayerId()
	if !known {
		playerID = uuid.Must(uuid.NewV7()).String()
	}
	if locked := a.lockout.IsLocked(r.Context(), playerID); !known || locked {
		_, _ = a.realm.SignIn(r.Context(), uuid.Must(uuid.NewV7()).String(), body.Password.Reveal())
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, wrongCredentials)
		return realm.Tokens{}, false
	}
	tokens, err := a.realm.SignIn(r.Context(), playerID, body.Password.Reveal())
	switch {
	case errors.Is(err, realm.ErrWrongCredentials):
		a.lockout.WrongPassword(r.Context(), playerID)
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, wrongCredentials)
		return realm.Tokens{}, false
	case err != nil:
		a.realmFailed(r.Context(), w, "the realm did not sign a player in", err)
		return realm.Tokens{}, false
	}
	a.lockout.SignedIn(r.Context(), playerID)
	return tokens, true
}

// refreshTokens is POST /token/refresh: the realm renews a player's tokens by
// its refresh token. A refresh token it does not take is 401; the player
// signs in again.
func (a *API) refreshTokens(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	var body refreshBody
	if !a.readBody(w, r, &body) {
		return
	}
	if body.RefreshToken.Reveal() == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "refresh_token is required")
		return
	}
	tokens, err := a.realm.Refresh(r.Context(), body.RefreshToken.Reveal())
	switch {
	case errors.Is(err, realm.ErrWrongCredentials):
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "the refresh token is not valid, sign in again")
		return
	case err != nil:
		a.realmFailed(r.Context(), w, "the realm did not renew the tokens of a player", err)
		return
	}
	writeJSON(w, http.StatusOK, tokens)
}

// realmFailed answers 503 to a grant the realm did not give for a reason of
// its own or of BFF. A refused client is a fault of the setup, its secret
// most likely, and logged as an error.
func (a *API) realmFailed(ctx context.Context, w http.ResponseWriter, what string, err error) {
	if errors.Is(err, realm.ErrClientRefused) {
		a.logger.ErrorContext(ctx, what+": the realm refused the client of BFF, check its secret", "error", err.Error())
	} else {
		a.logger.WarnContext(ctx, what, "error", err.Error())
	}
	writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the sign-in is not available now, try again")
}

func (a *API) getProfile(w http.ResponseWriter, r *http.Request, who access.Identity) {
	response, err := a.players.GetProfile(r.Context(), &playerv1.GetProfileRequest{BrandId: who.BrandID, PlayerId: who.PlayerID})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "GetProfile", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *API) setLimits(w http.ResponseWriter, r *http.Request, who access.Identity) {
	var body limitsBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.SetLimits(r.Context(), &playerv1.SetLimitsRequest{
		BrandId:  who.BrandID,
		PlayerId: who.PlayerID,
		Limits:   &playerv1.Limits{DailyStake: body.DailyStake},
	})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "SetLimits", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *API) submitKyc(w http.ResponseWriter, r *http.Request, who access.Identity) {
	var body kycBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.SubmitKyc(r.Context(), &playerv1.SubmitKycRequest{
		BrandId:        who.BrandID,
		PlayerId:       who.PlayerID,
		DocumentNumber: body.DocumentNumber.Reveal(),
	})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "SubmitKyc", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// erase is DELETE /me: player-service erases the player first, then its user
// leaves the realm. In this order a failure leaves a user who can still sign
// in and repeat the request, never an account that cannot sign in to finish
// its erasure. Both steps may be repeated: an erased player is erased again
// without an event, and a user removed before answers 404, which is
// success. A realm that fails is 503 and the request is repeated; 204 once
// both are done.
func (a *API) erase(w http.ResponseWriter, r *http.Request, who access.Identity) {
	erased, err := a.players.Erase(r.Context(), &playerv1.EraseRequest{BrandId: who.BrandID, PlayerId: who.PlayerID})
	if err != nil {
		a.writeCallError(r.Context(), w, playerService, "Erase", err)
		return
	}
	// The login is removed by the link player-service recorded; a search of
	// the realm, slow with the fine-grained permissions, only when none was.
	if user := a.userOf(erased.GetLogin()); user != "" {
		err = a.realm.RemoveLogin(r.Context(), user)
	} else {
		a.logger.WarnContext(r.Context(), "the login of an erased player is searched for in the realm: its id had not been recorded", "player_id", who.PlayerID)
		err = a.realm.Remove(r.Context(), who.PlayerID)
	}
	if err != nil {
		a.logger.WarnContext(r.Context(), "the user of an erased player is still in the realm", "player_id", who.PlayerID, "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeAccountNotRemoved, "the player is erased and its sign-in is not removed yet, repeat the request")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// userOf is the id of the user a link names in BFF's realm, empty for no
// link or a link to another realm.
func (a *API) userOf(login *playerv1.Login) string {
	if login.GetIssuer() != a.cfg.Issuer {
		return ""
	}
	return login.GetUserId()
}
