package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// Every route of /me calls player-service for the token's player and brand,
// with the request's body, and answers with what the service answered: 204
// for an erasure, 200 for the rest.
func TestGetProfile(t *testing.T) {
	b := newBFF(t, options{})
	token := player(b.now)
	tests := []struct {
		req    request
		status int
		method string
		want   proto.Message
	}{
		{
			req:    request{method: http.MethodGet, path: "/me"},
			status: http.StatusOK, method: "GetProfile",
			want: &playerv1.GetProfileRequest{BrandId: brandA, PlayerId: token.subject},
		},
		{
			req:    request{method: http.MethodPut, path: "/me/limits", body: `{"daily_stake":"150.00"}`},
			status: http.StatusOK, method: "SetLimits",
			want: &playerv1.SetLimitsRequest{BrandId: brandA, PlayerId: token.subject, Limits: &playerv1.Limits{DailyStake: "150.00"}},
		},
		{
			req:    request{method: http.MethodPost, path: "/me/kyc", body: `{"document_number":"AB123"}`},
			status: http.StatusOK, method: "SubmitKyc",
			want: &playerv1.SubmitKycRequest{BrandId: brandA, PlayerId: token.subject, DocumentNumber: "AB123"},
		},
		{
			req:    request{method: http.MethodDelete, path: "/me"},
			status: http.StatusNoContent, method: "Erase",
			want: &playerv1.EraseRequest{BrandId: brandA, PlayerId: token.subject},
		},
	}
	for i, tt := range tests {
		t.Run(tt.req.method+" "+tt.req.path, func(t *testing.T) {
			tt.req.token = token.sign(t)
			got, body := b.do(t, tt.req)
			if got != tt.status {
				t.Fatalf("status %d, want %d; body %s", got, tt.status, body)
			}
			calls := b.player.calls()
			if len(calls) != i+1 || !proto.Equal(calls[i], tt.want) {
				t.Fatalf("player-service was called with %v, want %v", calls[len(calls)-1], tt.want)
			}
		})
	}
	if removed := b.realm.removals(); len(removed) != 1 || removed[0] != token.subject {
		t.Fatalf("the realm removed %v, want the user of the token", removed)
	}
	// An amount as a number is refused before any call, as in POST /bets.
	got, _ := b.do(t, request{method: http.MethodPut, path: "/me/limits", token: token.sign(t), body: `{"daily_stake":150}`})
	if got != http.StatusBadRequest || len(b.player.calls()) != len(tests) {
		t.Fatalf("a limit as a number: status %d after %d calls, want 400 and no call", got, len(b.player.calls()))
	}
}

// player-service's refusals reach the client with their reason as the code,
// through a real gRPC connection, where a status's details travel in its
// trailer: here the sign-up's.
func TestWriteCallError_playerReasons(t *testing.T) {
	b := newBFF(t, options{})
	b.playerThroughGRPC(t)
	tests := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"registered already", refusedBy(t, playerService, codes.AlreadyExists, "PLAYER_EXISTS"), http.StatusConflict, "PLAYER_EXISTS"},
		{"an email of the brand", refusedBy(t, playerService, codes.AlreadyExists, "EMAIL_TAKEN"), http.StatusConflict, "EMAIL_TAKEN"},
		{"erased", refusedBy(t, playerService, codes.FailedPrecondition, "PLAYER_ERASED"), http.StatusConflict, "PLAYER_ERASED"},
		{"a refusal without a reason", status.Error(codes.AlreadyExists, "refused"), http.StatusInternalServerError, "INTERNAL"},
		{"a bad request", status.Error(codes.InvalidArgument, "email: must be an address"), http.StatusBadRequest, "BAD_REQUEST"},
		{"no profile", status.Error(codes.NotFound, "no such player"), http.StatusNotFound, "NOT_FOUND"},
		{"the service down", status.Error(codes.Unavailable, "player-service: the database: down"), http.StatusServiceUnavailable, "UNAVAILABLE"},
		{"too late", status.Error(codes.DeadlineExceeded, "late"), http.StatusGatewayTimeout, "DEADLINE_EXCEEDED"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b.player.answer("Register", nil, tt.err)
			got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest})
			if got != tt.status || !strings.Contains(body, `"code":"`+tt.code+`"`) {
				t.Fatalf("status %d, body %s; want %d with the code %s", got, body, tt.status, tt.code)
			}
		})
	}
}

// DELETE /me erases the player first and removes its user from the realm
// after. A failed erasure removes nobody; a realm that fails leaves the
// player erased and answers 503, and the repeat finishes with 204.
func TestErase(t *testing.T) {
	b := newBFF(t, options{})
	token := player(b.now)

	b.player.answer("Erase", nil, status.Error(codes.Unavailable, "player-service: the database: down"))
	got, _ := b.do(t, request{method: http.MethodDelete, path: "/me", token: token.sign(t)})
	if got != http.StatusServiceUnavailable || len(b.realm.removals()) != 0 {
		t.Fatalf("a failed erasure: status %d with %d users removed, want 503 and none", got, len(b.realm.removals()))
	}

	b.player.answer("Erase", &playerv1.EraseResponse{}, nil)
	b.realm.fail(errors.New("the realm is down"))
	got, body := b.do(t, request{method: http.MethodDelete, path: "/me", token: token.sign(t)})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeAccountNotRemoved) {
		t.Fatalf("a realm that fails: status %d, body %s; want 503 %s", got, body, codeAccountNotRemoved)
	}
	if calls := b.player.calls(); len(calls) != 2 {
		t.Fatalf("player-service was called %d times, want the erasure before the realm each time", len(calls))
	}

	b.realm.fail(nil)
	if got, body := b.do(t, request{method: http.MethodDelete, path: "/me", token: token.sign(t)}); got != http.StatusNoContent {
		t.Fatalf("the repeat: status %d, body %s; want 204", got, body)
	}
	if removed := b.realm.removals(); len(removed) != 1 || removed[0] != token.subject {
		t.Fatalf("the realm removed %v, want the user of the token once", removed)
	}
}

// A body's personal values reach no BFF log line, whether the service succeeds
// or fails.
func TestHandler_noPersonalDataInLogs(t *testing.T) {
	b := newBFF(t, options{})
	const name, email, document, password = "marker-name-bff", "marker-email-bff@example.test", "marker-doc-bff", "marker-password-bff"
	b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(),
		body: `{"brand_id":"` + brandA + `","full_name":"` + name + `","email":"` + email + `","currency":"EUR","password":"` + password + `"}`})
	b.realm.fail(errors.New("the realm is down"))
	b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(),
		body: `{"brand_id":"` + brandA + `","full_name":"` + name + `","email":"` + email + `","currency":"EUR","password":"` + password + `"}`})
	b.do(t, request{method: http.MethodPost, path: "/signin", body: `{"brand_id":"` + brandA + `","email":"` + email + `","password":"` + password + `"}`})
	b.realm.fail(nil)
	b.player.answer("SubmitKyc", nil, status.Error(codes.Internal, "player-service: the step failed"))
	b.do(t, request{method: http.MethodPost, path: "/me/kyc", token: player(b.now).sign(t), body: `{"document_number":"` + document + `"}`})
	b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(),
		body: `{"brand_id":"` + brandA + `","full_name":"` + name + `","email":7,"currency":"EUR","password":"` + password + `"}`})
	logs := b.logs.String()
	if !strings.Contains(logs, "the call of player-service failed") || !strings.Contains(logs, "the login of a new player was not made") {
		t.Fatalf("the failures are not logged: %s", logs)
	}
	for _, value := range []string{"marker-name", "marker-email", "marker-doc", "marker-password"} {
		if strings.Contains(logs, value) {
			t.Fatalf("the log holds a value of a body: %s", logs)
		}
	}
}

// playerThroughGRPC puts the fake player-service behind a real gRPC server,
// as throughGRPC does the wallet.
func (b *testBFF) playerThroughGRPC(t *testing.T) {
	t.Helper()
	conn := serveGRPC(t, func(s *grpc.Server) { playerv1.RegisterPlayerServiceServer(s, playerServer{fake: b.player}) }, b.setup.PlayerTimeout)
	b.api.players = playerv1.NewPlayerServiceClient(conn)
}

type playerServer struct {
	playerv1.UnimplementedPlayerServiceServer
	fake *fakePlayer
}

func (s playerServer) Register(ctx context.Context, in *playerv1.RegisterRequest) (*playerv1.RegisterResponse, error) {
	return s.fake.Register(ctx, in)
}

// No cache on the way may keep a /me or token-free route's answer, whether a
// profile, a token or a refusal, a token-less request's 401 included: they
// carry personal data or a token.
func TestNoStore_me(t *testing.T) {
	b := newBFF(t, options{})
	b.player.answer("GetProfile", nil, status.Error(codes.NotFound, "no such player"))
	routes := []struct {
		method, path, body string
		anonymous          bool
	}{
		{http.MethodPost, "/signup", signUpRequest, false},
		{http.MethodPost, "/signin", `{"brand_id":"` + brandA + `","email":"ann@example.test","password":"secret"}`, false},
		{http.MethodPost, "/token/refresh", `{"refresh_token":"not a token"}`, false},
		{http.MethodGet, "/me", "", false},
		{http.MethodGet, "/me", "", true},
		{http.MethodPut, "/me/limits", `{"daily_stake":"150"}`, false},
		{http.MethodPost, "/me/kyc", `{"document_number":"AB123"}`, false},
		{http.MethodDelete, "/me", "", false},
		{http.MethodDelete, "/me", "", true},
	}
	for _, route := range routes {
		name := route.method + " " + route.path
		if route.anonymous {
			name += " without a token"
		}
		t.Run(name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(context.Background(), route.method, b.URL+route.path, strings.NewReader(route.body))
			if err != nil {
				t.Fatal(err)
			}
			if !route.anonymous {
				request.Header.Set("Authorization", "Bearer "+player(b.now).sign(t))
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if got := response.Header.Get("Cache-Control"); got != "no-store" {
				t.Fatalf("status %d with Cache-Control %q, want no-store", response.StatusCode, got)
			}
		})
	}
}

// signUpKey is a new sign-up's Idempotency-Key header.
func signUpKey() map[string]string {
	return map[string]string{idempotencyKeyHeader: uuid.Must(uuid.NewV7()).String()}
}

// signUpRequest is a body of POST /signup.
var signUpRequest = `{"brand_id":"` + brandA + `","full_name":"Ann Example","email":"ann@example.test","currency":"EUR","password":"a password"}`

// POST /signup takes no token and writes the database first. The player gets
// a new player_id, a UUID v7, is registered in player-service with its
// profile and the Idempotency-Key, gets its login in the realm under the
// player_id player-service answers, a repeat the one of the registration it
// started, with its password and brand and no personal data, and then its
// registration is finished.
func TestSignUp(t *testing.T) {
	b := newBFF(t, options{})
	answered := uuid.Must(uuid.NewV7()).String()
	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: answered, FullName: "Ann Example"}}, nil)
	key := signUpKey()
	got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: key, body: signUpRequest})
	if got != http.StatusCreated {
		t.Fatalf("POST /signup: status %d, body %s; want 201", got, body)
	}
	calls := b.player.calls()
	if len(calls) != 3 {
		t.Fatalf("player-service was called with %v, want Register, RecordLogin and FinishRegistration", calls)
	}
	registered, ok := calls[0].(*playerv1.RegisterRequest)
	recorded, recordedOK := calls[1].(*playerv1.RecordLoginRequest)
	finished, finishedOK := calls[2].(*playerv1.FinishRegistrationRequest)
	if !ok || !recordedOK || !finishedOK {
		t.Fatalf("player-service was called with %v, want Register, RecordLogin and FinishRegistration", calls)
	}
	if recorded.GetPlayerId() != answered || recorded.GetLogin().GetUserId() != "login-of-"+answered || recorded.GetLogin().GetIssuer() != testIssuer {
		t.Fatalf("RecordLogin of %q with %v, want the user the realm made for %s in %s", recorded.GetPlayerId(), recorded.GetLogin(), answered, testIssuer)
	}
	id, err := uuid.Parse(registered.GetPlayerId())
	if err != nil || id.Version() != 7 || registered.GetBrandId() != brandA || registered.GetEmail() != "ann@example.test" || registered.GetIdempotencyKey() != key[idempotencyKeyHeader] {
		t.Fatalf("Register named the player %q (version %d) in %q with %q and the key %q, want a new UUID v7 in the brand of the body with the key of the header",
			registered.GetPlayerId(), id.Version(), registered.GetBrandId(), registered.GetEmail(), registered.GetIdempotencyKey())
	}
	logins := b.realm.logins()
	if len(logins) != 1 || logins[0] != (fakeLogin{playerID: answered, password: "a password", brandID: brandA}) {
		t.Fatalf("the realm made %+v, want the login of the player player-service answered", logins)
	}
	if finished.GetPlayerId() != answered || finished.GetBrandId() != brandA {
		t.Fatalf("FinishRegistration of %q in %q, want %s in the brand", finished.GetPlayerId(), finished.GetBrandId(), answered)
	}
}

// A refusal of player-service makes no login. A realm that fails, or a
// registration that is not finished, is 503 SIGNUP_NOT_FINISHED and erases
// nothing: the player waits for the repeat. A brand the realm does not have
// is refused before anything is written.
func TestSignUp_failures(t *testing.T) {
	b := newBFF(t, options{})
	answered := uuid.Must(uuid.NewV7()).String()
	b.player.answer("Register", nil, refusedBy(t, playerService, codes.AlreadyExists, "EMAIL_TAKEN"))
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest}); got != http.StatusConflict || !strings.Contains(body, "EMAIL_TAKEN") {
		t.Fatalf("a sign-up with a taken email: status %d, body %s; want 409 EMAIL_TAKEN", got, body)
	}
	if len(b.realm.logins()) != 0 {
		t.Fatal("a refused registration made a login")
	}

	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: answered}}, nil)
	b.realm.fail(errors.New("the realm is down"))
	before := len(b.player.calls())
	got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeSignUpNotFinished) {
		t.Fatalf("a sign-up with a realm that fails: status %d, body %s; want 503 %s", got, body, codeSignUpNotFinished)
	}
	if calls := b.player.calls()[before:]; len(calls) != 1 {
		t.Fatalf("a sign-up with a realm that fails called player-service with %v, want Register alone: the player waits for the repeat", calls)
	}
	b.realm.fail(nil)

	b.player.answer("FinishRegistration", nil, status.Error(codes.Unavailable, "the database"))
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest}); got != http.StatusServiceUnavailable || !strings.Contains(body, codeSignUpNotFinished) {
		t.Fatalf("a registration that is not finished: status %d, body %s; want 503 %s", got, body, codeSignUpNotFinished)
	}
	b.player.answer("FinishRegistration", &playerv1.FinishRegistrationResponse{}, nil)

	b.realm.mu.Lock()
	b.realm.noBrands = map[string]bool{brandB: true}
	b.realm.mu.Unlock()
	before = len(b.player.calls())
	missing := strings.Replace(signUpRequest, brandA, brandB, 1)
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: missing}); got != http.StatusBadRequest || !strings.Contains(body, "no such brand") {
		t.Fatalf("a sign-up in a brand the realm does not have: status %d, body %s; want 400", got, body)
	}
	if calls := b.player.calls()[before:]; len(calls) != 0 {
		t.Fatalf("a sign-up in a brand the realm does not have called player-service with %v", calls)
	}
}

// A sign-up without a UUID brand, an 8-character password within 256 bytes, or
// a 1 to 128 byte Idempotency-Key is 400; a password counts its characters, not
// its bytes.
func TestCheckSignUp(t *testing.T) {
	b := newBFF(t, options{})
	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: uuid.Must(uuid.NewV7()).String()}}, nil)
	for _, refused := range []struct {
		body string
		key  map[string]string
	}{
		{`{"brand_id":"brand","full_name":"A","email":"a@b.test","currency":"EUR","password":"a password"}`, signUpKey()},
		{`{"brand_id":"` + brandA + `","full_name":"A","email":"a@b.test","currency":"EUR","password":""}`, signUpKey()},
		{`{"brand_id":"` + brandA + `","full_name":"A","email":"a@b.test","currency":"EUR","password":"seven77"}`, signUpKey()},
		{`{"brand_id":"` + brandA + `","full_name":"A","email":"a@b.test","currency":"EUR","password":"пароль7"}`, signUpKey()},
		{signUpRequest, nil},
		{signUpRequest, map[string]string{idempotencyKeyHeader: strings.Repeat("k", maxIdempotencyKeyBytes+1)}},
	} {
		if got, answer := b.do(t, request{method: http.MethodPost, path: "/signup", headers: refused.key, body: refused.body}); got != http.StatusBadRequest {
			t.Errorf("POST /signup %s with %v: status %d, body %s; want 400", refused.body, refused.key, got, answer)
		}
	}
	if got, answer := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(),
		body: `{"brand_id":"` + brandA + `","full_name":"A","email":"a@b.test","currency":"EUR","password":"пароль78"}`}); got != http.StatusCreated {
		t.Errorf("a password of eight characters in sixteen bytes: status %d, body %s; want 201", got, answer)
	}
}

// POST /signin takes no token. player-service finds the email's player, the
// realm signs it in by its player_id and the password, and the token comes
// back. An unknown email and a wrong password get the same answer, byte for
// byte.
func TestSignIn(t *testing.T) {
	b := newBFF(t, options{})
	player := uuid.Must(uuid.NewV7()).String()
	if err := b.realm.create(context.Background(), player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	signIn := func(email, password string) (int, http.Header, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, b.URL+"/signin",
			strings.NewReader(`{"brand_id":"`+brandA+`","email":"`+email+`","password":"`+password+`"}`))
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		var answer strings.Builder
		_, _ = io.Copy(&answer, response.Body)
		return response.StatusCode, response.Header, answer.String()
	}

	b.player.answer("FindPlayer", &playerv1.FindPlayerResponse{PlayerId: player}, nil)
	got, _, body := signIn("ann@example.test", "the password")
	if got != http.StatusOK || !strings.Contains(body, `"access_token":"token-of-`+player+`"`) {
		t.Fatalf("POST /signin: status %d, body %s; want 200 with the token of the player", got, body)
	}
	if find, ok := b.player.calls()[0].(*playerv1.FindPlayerRequest); !ok || find.GetEmail() != "ann@example.test" || find.GetBrandId() != brandA {
		t.Fatalf("player-service was asked %v, want the email in the brand", b.player.calls()[0])
	}

	wrongStatus, wrongHeader, wrongBody := signIn("ann@example.test", "another password")
	b.player.answer("FindPlayer", nil, status.Error(codes.NotFound, "no such player"))
	unknownStatus, unknownHeader, unknownBody := signIn("nobody@example.test", "the password")
	if wrongStatus != http.StatusUnauthorized || unknownStatus != wrongStatus || unknownBody != wrongBody {
		t.Fatalf("a wrong password: %d %s; an unknown email: %d %s; want the same 401", wrongStatus, wrongBody, unknownStatus, unknownBody)
	}
	for _, name := range []string{"Content-Type", "Cache-Control", "Content-Length"} {
		if wrongHeader.Get(name) != unknownHeader.Get(name) {
			t.Errorf("%s differs: %q and %q", name, wrongHeader.Get(name), unknownHeader.Get(name))
		}
	}

	b.player.answer("FindPlayer", nil, status.Error(codes.Unavailable, "player-service: the database: down"))
	if got, _, body := signIn("ann@example.test", "the password"); got != http.StatusServiceUnavailable {
		t.Fatalf("a sign-in with player-service down: status %d, body %s; want 503", got, body)
	}
}

// DELETE /me removes the user by the link player-service recorded and
// answers, with no search; only an erased player with no link to BFF's realm
// is searched for, with a log line at WARN.
func TestErase_recordedLogin(t *testing.T) {
	b := newBFF(t, options{})
	b.player.answer("Erase", &playerv1.EraseResponse{Login: &playerv1.Login{Issuer: testIssuer, UserId: "the-login"}}, nil)
	if got, body := b.do(t, request{method: http.MethodDelete, path: "/me", token: player(b.now).sign(t)}); got != http.StatusNoContent {
		t.Fatalf("DELETE /me with a recorded login: status %d, body %s; want 204", got, body)
	}
	b.realm.mu.Lock()
	byID, bySearch := slices.Clone(b.realm.removedLogins), slices.Clone(b.realm.removed)
	b.realm.mu.Unlock()
	if !slices.Equal(byID, []string{"the-login"}) || len(bySearch) != 0 {
		t.Fatalf("the realm removed %v by id and %v by a search, want the login by its id alone", byID, bySearch)
	}

	for i, erased := range []*playerv1.EraseResponse{{}, {Login: &playerv1.Login{Issuer: "https://another.test/realms/pocketbook", UserId: "the-login"}}} {
		b.player.answer("Erase", erased, nil)
		if got, body := b.do(t, request{method: http.MethodDelete, path: "/me", token: player(b.now).sign(t)}); got != http.StatusNoContent {
			t.Fatalf("DELETE /me with the link %v: status %d, body %s; want 204", erased.GetLogin(), got, body)
		}
		if removed := b.realm.removals(); len(removed) != i+1 {
			t.Fatalf("with the link %v the realm removed %v by a search, want the player", erased.GetLogin(), removed)
		}
	}
	b.realm.mu.Lock()
	byID = slices.Clone(b.realm.removedLogins)
	b.realm.mu.Unlock()
	if len(byID) != 1 {
		t.Fatalf("the realm removed %v by id, want only the user of the link to its own realm", byID)
	}
	if !strings.Contains(b.logs.String(), "its id had not been recorded") {
		t.Fatalf("the search for a login is not logged: %s", b.logs.String())
	}
}

// A sign-up's repeat hands the realm the id of the login player-service
// answered with the registration, and records nothing again; a login found
// by a search of the realm instead is logged at WARN.
func TestSignUp_repeatHandsLoginOn(t *testing.T) {
	b := newBFF(t, options{})
	answered := uuid.Must(uuid.NewV7()).String()
	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: answered}, Login: &playerv1.Login{Issuer: testIssuer, UserId: "the-login"}}, nil)
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest}); got != http.StatusCreated {
		t.Fatalf("the repeat: status %d, body %s; want 201", got, body)
	}
	b.realm.mu.Lock()
	known := slices.Clone(b.realm.known)
	b.realm.mu.Unlock()
	if !slices.Equal(known, []string{"the-login"}) {
		t.Fatalf("the realm was given the logins %q made before, want the one player-service answered", known)
	}
	for _, call := range b.player.calls() {
		if _, recorded := call.(*playerv1.RecordLoginRequest); recorded {
			t.Fatalf("a repeat with a stored login recorded it again: %v", call)
		}
	}
	if strings.Contains(b.logs.String(), "found by a search") {
		t.Fatalf("a login reached by its id is logged as searched: %s", b.logs.String())
	}

	b.realm.mu.Lock()
	b.realm.searching = true
	b.realm.mu.Unlock()
	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: answered}, Login: &playerv1.Login{Issuer: "https://another.test/realms/pocketbook", UserId: "the-login"}}, nil)
	if got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest}); got != http.StatusCreated {
		t.Fatalf("the repeat with a link to another realm: status %d, body %s; want 201", got, body)
	}
	b.realm.mu.Lock()
	known = slices.Clone(b.realm.known)
	b.realm.mu.Unlock()
	if !slices.Equal(known, []string{"the-login", ""}) {
		t.Fatalf("the realm was given the logins %q made before, want none for a link to another realm", known)
	}
	if !strings.Contains(b.logs.String(), "found by a search of the realm") {
		t.Fatalf("a login found by a search is not logged: %s", b.logs.String())
	}
}

// A failed RecordLogin is a sign-up that did not finish: 503
// SIGNUP_NOT_FINISHED, and FinishRegistration is never called, so the repeat
// with the same key finds the registration unfinished.
func TestSignUp_failedRecordLogin(t *testing.T) {
	b := newBFF(t, options{})
	answered := uuid.Must(uuid.NewV7()).String()
	b.player.answer("Register", &playerv1.RegisterResponse{Profile: &playerv1.Profile{PlayerId: answered}}, nil)
	b.player.answer("RecordLogin", nil, status.Error(codes.Unavailable, "player-service: the database: down"))
	got, body := b.do(t, request{method: http.MethodPost, path: "/signup", headers: signUpKey(), body: signUpRequest})
	if got != http.StatusServiceUnavailable || !strings.Contains(body, codeSignUpNotFinished) {
		t.Fatalf("a sign-up whose RecordLogin fails: status %d, body %s; want 503 %s", got, body, codeSignUpNotFinished)
	}
	for _, call := range b.player.calls() {
		if _, finished := call.(*playerv1.FinishRegistrationRequest); finished {
			t.Fatalf("a sign-up whose link was not recorded was finished: %v", b.player.calls())
		}
	}
}
