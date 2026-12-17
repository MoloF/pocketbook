package load

import (
	"context"
	"strings"
	"testing"
)

// The harness signs the staff in through pocketbook-dev and the strangers,
// players who never register, through the client of BFF with its secret:
// pocketbook-dev denies a player.
func TestOpen_signInClients(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	if _, err := r.open(context.Background(), "run-test", []userGroup{{count: 2, path: playersGroup}, {count: 1, path: supportsGroup}}); err != nil {
		t.Fatal(err)
	}
	stand.mu.Lock()
	defer stand.mu.Unlock()
	want := []string{loadClient + " client_credentials", bffClient + " password", bffClient + " password", staffClient + " password"}
	if strings.Join(stand.grants, ",") != strings.Join(want, ",") {
		t.Fatalf("the realm was asked %v, want %v", stand.grants, want)
	}
}
