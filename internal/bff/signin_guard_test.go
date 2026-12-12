package bff

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// signInAs posts a sign-in to BFF and returns the status, the headers and
// the body of the answer.
func signInAs(t *testing.T, b *testBFF, email, password string) (int, http.Header, string) {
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
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, response.Header, string(body)
}

// T-0015, round 2 (tester), PR-100303: an email of nobody and a wrong
// password get the same answer in every header, not only in the status, the
// body and the three headers TestSignInByEmail names. A header set on one of
// the two paths alone would tell a known email from an unknown one. Date is
// the one header that may differ.
func TestSignInRefusalsAreAlikeInEveryHeader(t *testing.T) {
	b := newBFF(t, options{})
	player := uuid.Must(uuid.NewV7()).String()
	if err := b.accounts.create(context.Background(), player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	b.player.answer("FindPlayer", &playerv1.FindPlayerResponse{PlayerId: player}, nil)
	wrongStatus, wrongHeader, wrongBody := signInAs(t, b, "ann@example.test", "another password")
	b.player.answer("FindPlayer", nil, status.Error(codes.NotFound, "no such player"))
	unknownStatus, unknownHeader, unknownBody := signInAs(t, b, "nobody@example.test", "the password")

	if wrongStatus != http.StatusUnauthorized || unknownStatus != wrongStatus || unknownBody != wrongBody {
		t.Fatalf("a wrong password: %d %s; an unknown email: %d %s; want the same 401", wrongStatus, wrongBody, unknownStatus, unknownBody)
	}
	wrongHeader.Del("Date")
	unknownHeader.Del("Date")
	if !reflect.DeepEqual(wrongHeader, unknownHeader) {
		t.Fatalf("the headers differ:\n a wrong password %v\n an unknown email %v", wrongHeader, unknownHeader)
	}
}

// T-0015, round 2 (tester): the routes that take no token keep the bound of
// the body the guarded routes have. A body above MaxBodyBytes is refused
// with 413 before player-service or the realm is called.
func TestSignUpAndSignInBoundTheirBody(t *testing.T) {
	b := newBFF(t, options{})
	large := strings.Repeat("a", int(b.api.cfg.MaxBodyBytes)+1)
	for _, route := range []struct{ path, body string }{
		{"/signup", `{"brand_id":"` + brandA + `","full_name":"` + large + `","email":"ann@example.test","currency":"EUR","password":"p"}`},
		{"/signin", `{"brand_id":"` + brandA + `","email":"` + large + `@example.test","password":"p"}`},
	} {
		t.Run(route.path, func(t *testing.T) {
			got, body := b.do(t, request{method: http.MethodPost, path: route.path, body: route.body})
			if got != http.StatusRequestEntityTooLarge {
				t.Fatalf("POST %s with %d bytes: status %d, body %.200s; want 413", route.path, len(route.body), got, body)
			}
		})
	}
	if calls := b.player.calls(); len(calls) != 0 {
		t.Fatalf("player-service was called %d times, want none", len(calls))
	}
	if logins := b.accounts.logins(); len(logins) != 0 {
		t.Fatalf("the realm made %d logins, want none", len(logins))
	}
}

// T-0015, round 2 (tester): the removal of a user tells a user removed
// before from any other 404, at the DELETE as at the search. Only a 404 that
// names the user as missing is success; a 404 of a missing realm, or one
// without a body, as a proxy on the way would answer, leaves the user in the
// realm and is a failure, which DELETE /me answers 503.
func TestRealmAdminTellsAFailedDeleteFromARemovedUser(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		success bool
	}{
		{"deleted", http.StatusNoContent, "", true},
		{"removed before", http.StatusNotFound, `{"error":"User not found"}`, true},
		{"a missing realm", http.StatusNotFound, `{"error":"Realm not found."}`, false},
		{"a 404 without a body", http.StatusNotFound, "", false},
		{"a realm that fails", http.StatusInternalServerError, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			deletes := 0
			mux := http.NewServeMux()
			mux.HandleFunc("POST /token", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"access_token":"admin-token","expires_in":60}`))
			})
			mux.HandleFunc("GET /admin/realms/pocketbook/users", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[{"id":"the-user"}]`))
			})
			mux.HandleFunc("DELETE /admin/realms/pocketbook/users/the-user", func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				deletes++
				mu.Unlock()
				if tt.body != "" {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			cfg := testConfig("")
			cfg.KeycloakAdminURL = server.URL + "/admin/realms/pocketbook"
			cfg.KeycloakTokenURL = server.URL + "/token"
			admin := newRealmAdmin(cfg)
			defer admin.close()

			err := admin.remove(testContext(t), uuid.Must(uuid.NewV7()).String())
			mu.Lock()
			defer mu.Unlock()
			if deletes != 1 {
				t.Fatalf("the realm got %d deletes, want 1", deletes)
			}
			if (err == nil) != tt.success {
				t.Fatalf("remove with a DELETE of %d %q = %v, want success %v", tt.status, tt.body, err, tt.success)
			}
		})
	}
}
