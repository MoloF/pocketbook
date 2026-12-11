package bff

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// BFF serves nothing before it has read the keys of the realm: with a realm
// that does not answer, Serve returns an error at once and neither the API
// nor /healthz is served. A BFF that ran without keys would answer 401 to
// every request while its /healthz said it was ready.
func TestBFFIsNotServedBeforeItHasReadTheKeys(t *testing.T) {
	jwks := newJWKSServer(t)
	jwks.Close()
	listen := func() net.Listener {
		t.Helper()
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return listener
	}
	api, admin := listen(), listen()
	cfg := testConfig(jwks.URL)
	cfg.HTTPAddr, cfg.AdminAddr = api.Addr().String(), admin.Addr().String()
	cfg.WalletAddr = "127.0.0.1:1"
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = theStand.RedisAddr(t), "bff", theStand.RedisPassword(t, "bff")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, cfg, obs.New(io.Discard, noop.NewTracerProvider()), api, admin) }()

	// healthy reports whether /healthz answers 200.
	healthy := func() bool {
		t.Helper()
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+cfg.AdminAddr+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "keys of the realm") {
				t.Fatalf("Serve = %v, want an error about the keys of the realm", err)
			}
			if healthy() {
				t.Error("/healthz answers 200 after Serve returned, want its port closed")
			}
			return
		default:
		}
		if healthy() {
			t.Fatal("/healthz answers 200 while BFF holds no key of the realm")
		}
		if time.Now().After(deadline) {
			t.Fatal("Serve has not returned 10 s after its start with a realm that does not answer: BFF runs without keys")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
