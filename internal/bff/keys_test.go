package bff

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// The keys are read by their own loop: a token signed with a key that came
// after the last read is refused, and taken once the loop has read the key.
// A read that fails keeps the keys held. The loop stops with its context.
func TestTheKeysAreReadAgainByTheirLoop(t *testing.T) {
	b := newBFF(t, options{})
	_, rotated := testKeys(t)
	newToken := player(b.now)
	newToken.key, newToken.keyID = rotated, "rotated"
	token := newToken.sign(t)

	if status, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: token}); status != http.StatusUnauthorized {
		t.Fatalf("a token of a key not read yet: status %d, want 401", status)
	}

	set := b.keys
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}

	realm, _ := testKeys(t)
	b.jwks.serve(
		jose.JSONWebKey{Key: &realm.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RS256), Use: "sig"},
		jose.JSONWebKey{Key: &rotated.PublicKey, KeyID: "rotated", Algorithm: string(jose.RS256), Use: "sig"},
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		set.Run(ctx, 50*time.Millisecond, logger, watchdog)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: token})
		if status == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a token of the new key: status %d ten seconds after the key was served, want 200", status)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Keycloak away: the reads fail, are counted, and the keys stay.
	b.jwks.Close()
	for testutil.ToFloat64(set.failures) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the failed reads of the keys are not counted")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: token}); status != http.StatusOK {
		t.Errorf("with Keycloak away: status %d, want 200 by the keys held", status)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop of the keys has not stopped 5 s after its context was cancelled")
	}
}

// A realm that cannot be read, or that has no key, stops the start: every
// request would be refused otherwise.
func TestARealmWithoutKeysIsAnError(t *testing.T) {
	jwks := newJWKSServer(t)
	jwks.serve()
	if err := newKeySet(jwks.URL, time.Second).Refresh(context.Background()); err == nil {
		t.Error("Refresh of a realm without keys = nil, want an error")
	}
	jwks.Close()
	if err := newKeySet(jwks.URL, time.Second).Refresh(context.Background()); err == nil {
		t.Error("Refresh of a realm that does not answer = nil, want an error")
	}
}

// A realm may publish an encryption key under the kid of a signing key:
// only a key for signatures, or one that names no use, checks a token.
func TestOnlyAKeyForSignaturesChecksAToken(t *testing.T) {
	b := newBFF(t, options{})
	realm, foreign := testKeys(t)
	token := player(b.now).sign(t)
	tests := []struct {
		name string
		keys []jose.JSONWebKey
		want int
	}{
		{name: "an encryption key before the signing key", keys: []jose.JSONWebKey{
			{Key: &foreign.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RSA_OAEP), Use: "enc"},
			{Key: &realm.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RS256), Use: "sig"},
		}, want: http.StatusOK},
		{name: "a key that names no use", keys: []jose.JSONWebKey{
			{Key: &realm.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RS256)},
		}, want: http.StatusOK},
		{name: "the kid on an encryption key only", keys: []jose.JSONWebKey{
			{Key: &realm.PublicKey, KeyID: testKeyID, Algorithm: string(jose.RSA_OAEP), Use: "enc"},
		}, want: http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b.jwks.serve(tt.keys...)
			if err := b.keys.Refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got, body := b.do(t, request{method: http.MethodGet, path: "/balance", token: token}); got != tt.want {
				t.Errorf("status %d, want %d; body %s", got, tt.want, body)
			}
		})
	}
}
