package httpapi

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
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

// An unknown email and a wrong password get the same answer in every header,
// not only in the status, the body and the three headers TestSignIn names. A
// header set on one of the two paths alone would tell a known email from an
// unknown one. Date is the one header that may differ.
func TestSignIn_refusalHeaders(t *testing.T) {
	b := newBFF(t, options{})
	player := uuid.Must(uuid.NewV7()).String()
	if err := b.realm.create(context.Background(), player, "the password", brandA); err != nil {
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

// The token-free routes keep the guarded routes' body limit. A body over
// MaxBodyBytes is refused with 413 before player-service or the realm is
// called.
func TestReadBody_tokenFreeRoutes(t *testing.T) {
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
	if logins := b.realm.logins(); len(logins) != 0 {
		t.Fatalf("the realm made %d logins, want none", len(logins))
	}
}
