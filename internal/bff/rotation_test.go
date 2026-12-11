package bff

import (
	"context"
	"net/http"
	"testing"

	"github.com/go-jose/go-jose/v4"
)

// The keys of a read replace the keys held, they are not added to them: once
// the realm has rotated its key out, a token signed with the old key gets
// 401 from the next read on, and a token of the new key is taken.
func TestAKeyTheRealmDroppedIsRefusedAfterTheNextRead(t *testing.T) {
	b := newBFF(t, options{})
	_, nextKey := testKeys(t)
	old := player(b.now)
	rotated := player(b.now)
	rotated.key, rotated.keyID = nextKey, "next"
	oldToken, newToken := old.sign(t), rotated.sign(t)

	balance := func(token string) int {
		t.Helper()
		status, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: token})
		return status
	}
	if got := balance(oldToken); got != http.StatusOK {
		t.Fatalf("a token of the key held: status %d, want 200", got)
	}
	if got := balance(newToken); got != http.StatusUnauthorized {
		t.Fatalf("a token of a key not read yet: status %d, want 401", got)
	}

	b.jwks.serve(jose.JSONWebKey{Key: &nextKey.PublicKey, KeyID: "next", Algorithm: string(jose.RS256), Use: "sig"})
	if err := b.keys.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := balance(oldToken); got != http.StatusUnauthorized {
		t.Errorf("a token of the key the realm dropped: status %d, want 401", got)
	}
	if got := balance(newToken); got != http.StatusOK {
		t.Errorf("a token of the new key: status %d, want 200", got)
	}
}
