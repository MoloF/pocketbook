package bff

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// players is the API of player-service BFF calls (MEC-CONTRACTS).
type players = playerv1.PlayerServiceClient

// The routes of /me serve the player of the token its own profile in
// player-service (RM-0010); POST /signup, POST /signin and POST
// /token/refresh make a player, sign it in by its email and renew its
// tokens, with no token. The personal values of a body, the password and
// the refresh token among them, are held as pii.String from the moment they
// are read: a log line or a span that meets one by mistake prints the mask.

// signUpBody is the body of POST /signup: the brand the player signs up in,
// its profile and the password of its login.
type signUpBody struct {
	BrandID  string     `json:"brand_id"`
	FullName pii.String `json:"full_name"`
	Email    pii.String `json:"email"`
	Currency string     `json:"currency"`
	Password pii.String `json:"password"`
}

// signInBody is the body of POST /signin.
type signInBody struct {
	BrandID  string     `json:"brand_id"`
	Email    pii.String `json:"email"`
	Password pii.String `json:"password"`
}

// refreshBody is the body of POST /token/refresh.
type refreshBody struct {
	RefreshToken pii.String `json:"refresh_token"`
}

// A password of a sign-up has minPasswordChars characters at least
// (PR-100308) and maxPasswordBytes bytes at most, the most BFF passes on to
// the realm.
const (
	minPasswordChars = 8
	maxPasswordBytes = 256
)

// maxIdempotencyKeyBytes bounds the Idempotency-Key of a sign-up, as
// player-service does.
const maxIdempotencyKeyBytes = 128

// limitsBody is the body of PUT /me/limits: an amount as a decimal string,
// empty for no limit.
type limitsBody struct {
	DailyStake string `json:"daily_stake"`
}

// kycBody is the body of POST /me/kyc.
type kycBody struct {
	DocumentNumber pii.String `json:"document_number"`
}

// The codes of the refusals of player-service: the reason of its status,
// which BFF passes on as the code of the answer.
const (
	codePlayerExists = "PLAYER_EXISTS"
	codeEmailTaken   = "EMAIL_TAKEN"
	codePlayerErased = "PLAYER_ERASED"
	// codeAccountNotRemoved: the player is erased and its user is still in
	// the realm; a repeat of DELETE /me removes it.
	codeAccountNotRemoved = "ACCOUNT_NOT_REMOVED"
	// codeSignUpNotFinished: the player is registered and its login is not
	// made yet; a repeat of POST /signup with the same Idempotency-Key and
	// email finishes it.
	codeSignUpNotFinished = "SIGNUP_NOT_FINISHED"
)

// wrongCredentials is the one answer to a sign-in that does not take: an
// email of nobody and a wrong password get the same status, code and
// message, so that an answer tells nothing of whether an email is known.
const wrongCredentials = "the email or the password is wrong"

// signUp is POST /signup (PR-100303, PR-100308), in the order of the owner:
// everything in the database of the stand first, then the login.
// player-service registers the player under a new player_id, a UUID v7,
// with its profile encrypted and its registration unfinished; then the realm
// gets its login, the player_id as the user name with the password, the
// role player and the brand, and nothing personal; then player-service
// finishes the registration. A login that cannot be made loses nothing and
// blocks nobody: the answer is 503 SIGNUP_NOT_FINISHED, and a repeat with
// the same Idempotency-Key and email finds the registration it started and
// makes its login. Without that key nobody finishes it, and after
// PLAYER_SIGNUP_TTL its email is free again. A brand the realm has no
// organization of is refused before anything is written.
func (a *api) signUp(w http.ResponseWriter, r *http.Request, _ identity) {
	var body signUpBody
	if !a.readBody(w, r, &body) {
		return
	}
	key := r.Header.Get(idempotencyKeyHeader)
	if key == "" || len(key) > maxIdempotencyKeyBytes {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, fmt.Sprintf("the header Idempotency-Key of 1 to %d bytes is required", maxIdempotencyKeyBytes))
		return
	}
	brand, err := uuid.Parse(body.BrandID)
	if err != nil || brand == uuid.Nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "brand_id is not a UUID")
		return
	}
	if password := body.Password.Reveal(); utf8.RuneCountInString(password) < minPasswordChars || len(password) > maxPasswordBytes {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, fmt.Sprintf("the password must be %d characters at least and %d bytes at most", minPasswordChars, maxPasswordBytes))
		return
	}
	exists, err := a.accounts.brandExists(r.Context(), brand.String())
	if err != nil {
		a.logger.WarnContext(r.Context(), "the realm did not tell whether the brand exists", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the sign-up is not available now, try again")
		return
	}
	if !exists {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "no such brand")
		return
	}
	response, err := a.players.Register(r.Context(), &playerv1.RegisterRequest{
		BrandId:        brand.String(),
		PlayerId:       uuid.Must(uuid.NewV7()).String(),
		FullName:       body.FullName.Reveal(),
		Email:          body.Email.Reveal(),
		Currency:       body.Currency,
		IdempotencyKey: key,
	})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "Register", err)
		return
	}
	// A repeat answers the player of the registration it started, and the
	// link to its user when the first one recorded it.
	playerID := response.GetProfile().GetPlayerId()
	record := func(ctx context.Context, userID string) error {
		_, err := a.players.RecordLogin(ctx, &playerv1.RecordLoginRequest{BrandId: brand.String(), PlayerId: playerID, Login: &playerv1.Login{Issuer: a.cfg.Issuer, UserId: userID}})
		return err
	}
	searched, err := a.accounts.makeLogin(r.Context(), playerID, body.Password.Reveal(), brand.String(), a.userOf(response.GetLogin()), record)
	if searched {
		a.logger.WarnContext(r.Context(), "the login of a player was found by a search of the realm: its id had not been recorded", "player_id", playerID)
	}
	if err != nil {
		a.logger.WarnContext(r.Context(), "the login of a new player was not made: its registration waits for a repeat", "player_id", playerID, "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeSignUpNotFinished, "the sign-up did not finish, repeat it with the same Idempotency-Key")
		return
	}
	if _, err := a.players.FinishRegistration(r.Context(), &playerv1.FinishRegistrationRequest{BrandId: brand.String(), PlayerId: playerID}); err != nil {
		a.logger.WarnContext(r.Context(), "the registration of a new player was not finished: it waits for a repeat", "player_id", playerID, "error", status.Convert(err).Message())
		writeProblem(w, http.StatusServiceUnavailable, codeSignUpNotFinished, "the sign-up did not finish, repeat it with the same Idempotency-Key")
		return
	}
	writeProto(w, http.StatusCreated, response)
}

// signIn is POST /signin (PR-100303, PR-100308): the tokens of the player
// in the body, for k6 and the tests. The browser signs in by POST /session,
// whose tokens go to its cookies instead.
func (a *api) signIn(w http.ResponseWriter, r *http.Request, _ identity) {
	var body signInBody
	if !a.readBody(w, r, &body) {
		return
	}
	if token, signedIn := a.signInPlayer(w, r, body); signedIn {
		writeJSON(w, http.StatusOK, token)
	}
}

// signInPlayer signs in the player of the body: player-service finds the
// player of the email in the brand by its blind index, and the realm signs
// it in by its player_id and the password. Every refusal is the same 401 and
// takes the same steps: an email of nobody and a player whose sign-in is
// locked read the lock of a login that never exists and send that login with
// the password to the realm, whose answer is not read; a wrong password
// counts towards the lock of its player. A realm that refuses the client of
// BFF is 503 and a line of the log, never a wrong password. It returns the
// tokens, or writes the refusal and reports false.
func (a *api) signInPlayer(w http.ResponseWriter, r *http.Request, body signInBody) (signedIn, bool) {
	found, err := a.players.FindPlayer(r.Context(), &playerv1.FindPlayerRequest{BrandId: body.BrandID, Email: body.Email.Reveal()})
	if err != nil && status.Code(err) != codes.NotFound {
		writePlayerError(r.Context(), w, a.logger, "FindPlayer", err)
		return signedIn{}, false
	}
	known, playerID := found.GetPlayerId() != "", found.GetPlayerId()
	if !known {
		playerID = uuid.Must(uuid.NewV7()).String()
	}
	if locked := a.lockout.isLocked(r.Context(), playerID); !known || locked {
		_, _ = a.accounts.signIn(r.Context(), uuid.Must(uuid.NewV7()).String(), body.Password.Reveal())
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, wrongCredentials)
		return signedIn{}, false
	}
	token, err := a.accounts.signIn(r.Context(), playerID, body.Password.Reveal())
	switch {
	case errors.Is(err, errWrongCredentials):
		a.lockout.wrongPassword(r.Context(), playerID)
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, wrongCredentials)
		return signedIn{}, false
	case err != nil:
		a.realmFailed(r.Context(), w, "the realm did not sign a player in", err)
		return signedIn{}, false
	}
	a.lockout.signedIn(r.Context(), playerID)
	return token, true
}

// refreshTokens is POST /token/refresh (PR-100308): the realm renews the
// tokens of a player by its refresh token, through the client of the
// sign-in. A refresh token it does not take is 401; the player signs in
// again.
func (a *api) refreshTokens(w http.ResponseWriter, r *http.Request, _ identity) {
	var body refreshBody
	if !a.readBody(w, r, &body) {
		return
	}
	if body.RefreshToken.Reveal() == "" {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "refresh_token is required")
		return
	}
	token, err := a.accounts.refresh(r.Context(), body.RefreshToken.Reveal())
	switch {
	case errors.Is(err, errWrongCredentials):
		writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "the refresh token is not valid, sign in again")
		return
	case err != nil:
		a.realmFailed(r.Context(), w, "the realm did not renew the tokens of a player", err)
		return
	}
	writeJSON(w, http.StatusOK, token)
}

// realmFailed answers 503 to a grant the realm did not give for a reason of
// its own or of BFF. A refused client is an error of the setup, the secret
// of the client most likely, and logged as one.
func (a *api) realmFailed(ctx context.Context, w http.ResponseWriter, what string, err error) {
	if errors.Is(err, errClientRefused) {
		a.logger.ErrorContext(ctx, what+": the realm refused the client of BFF, check its secret", "error", err.Error())
	} else {
		a.logger.WarnContext(ctx, what, "error", err.Error())
	}
	writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the sign-in is not available now, try again")
}

func (a *api) getProfile(w http.ResponseWriter, r *http.Request, who identity) {
	response, err := a.players.GetProfile(r.Context(), &playerv1.GetProfileRequest{BrandId: who.brandID, PlayerId: who.playerID})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "GetProfile", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) setLimits(w http.ResponseWriter, r *http.Request, who identity) {
	var body limitsBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.SetLimits(r.Context(), &playerv1.SetLimitsRequest{
		BrandId:  who.brandID,
		PlayerId: who.playerID,
		Limits:   &playerv1.Limits{DailyStake: body.DailyStake},
	})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "SetLimits", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

func (a *api) submitKyc(w http.ResponseWriter, r *http.Request, who identity) {
	var body kycBody
	if !a.readBody(w, r, &body) {
		return
	}
	response, err := a.players.SubmitKyc(r.Context(), &playerv1.SubmitKycRequest{
		BrandId:        who.brandID,
		PlayerId:       who.playerID,
		DocumentNumber: body.DocumentNumber.Reveal(),
	})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "SubmitKyc", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// erase is DELETE /me: player-service erases the player first, then the user
// is removed from the realm (DEC-100142). In this order a failure leaves a
// user who can still sign in and repeat the request, never an account that
// cannot sign in to finish its erasure. Both steps may be repeated: an
// erased player is erased again without an event, and a user removed before
// answers 404, which is success. A realm that fails is 503 and the request
// is repeated; 204 once both are done.
func (a *api) erase(w http.ResponseWriter, r *http.Request, who identity) {
	erased, err := a.players.Erase(r.Context(), &playerv1.EraseRequest{BrandId: who.brandID, PlayerId: who.playerID})
	if err != nil {
		writePlayerError(r.Context(), w, a.logger, "Erase", err)
		return
	}
	// The login is removed by the link player-service recorded; a search of
	// the realm, slow with the fine-grained permissions, only when none was.
	if user := a.userOf(erased.GetLogin()); user != "" {
		err = a.accounts.removeLogin(r.Context(), user)
	} else {
		a.logger.WarnContext(r.Context(), "the login of an erased player is searched for in the realm: its id had not been recorded", "player_id", who.playerID)
		err = a.accounts.remove(r.Context(), who.playerID)
	}
	if err != nil {
		a.logger.WarnContext(r.Context(), "the user of an erased player is still in the realm", "player_id", who.playerID, "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeAccountNotRemoved, "the player is erased and its sign-in is not removed yet, repeat the request")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// userOf is the id of the user a link names in the realm of BFF, empty for
// no link or a link to another realm.
func (a *api) userOf(login *playerv1.Login) string {
	if login.GetIssuer() != a.cfg.Issuer {
		return ""
	}
	return login.GetUserId()
}

// writePlayerError answers the error of a call of player-service and logs
// it, as writeCallError does for wallet-service: a refusal with a reason
// gets the reason as its code. The text of a status goes to the log only
// on a 5xx; player-service never puts a value of the request in it.
func writePlayerError(ctx context.Context, w http.ResponseWriter, logger *slog.Logger, method string, err error) {
	s := status.Convert(err)
	answer, code, message := http.StatusInternalServerError, codeInternal, "the request failed, try again"
	switch s.Code() {
	case codes.InvalidArgument:
		answer, code, message = http.StatusBadRequest, codeBadRequest, "the request cannot be read"
	case codes.NotFound:
		answer, code, message = http.StatusNotFound, codeNotFound, "no profile of this player"
	case codes.AlreadyExists, codes.FailedPrecondition:
		answer, code, message = http.StatusConflict, reasonOf(s), "the profile cannot be registered"
		switch code {
		case codePlayerExists:
			message = "the player is registered already"
		case codeEmailTaken:
			message = "another player of the brand has this email"
		case codePlayerErased:
			message = "the player was erased"
		default:
			answer, code = http.StatusInternalServerError, codeInternal
		}
	case codes.Unavailable:
		answer, code, message = http.StatusServiceUnavailable, codeUnavailable, "the service is not available now, try again"
	case codes.DeadlineExceeded:
		answer, code, message = http.StatusGatewayTimeout, codeDeadlineExceeded, "the service did not answer in time, try again"
	}
	if answer >= http.StatusInternalServerError {
		logger.WarnContext(ctx, "the call of player-service failed", "method", method, "code", s.Code().String(), "error", s.Message())
	} else {
		logger.InfoContext(ctx, "the call of player-service failed", "method", method, "code", s.Code().String())
	}
	writeProblem(w, answer, code, message)
}

// reasonOf is the reason in the ErrorInfo of a status, empty without one.
func reasonOf(s *status.Status) string {
	for _, detail := range s.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}
