package load

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The probes count the answers of access the scenario wants, and any other
// answer is an error.
func TestProbes_tick(t *testing.T) {
	var requests, profilesOfSupport atomic.Int64
	bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "":
			w.WriteHeader(http.StatusUnauthorized)
		case "Bearer support":
			// Staff reads no profile of a player.
			if r.URL.Path == "/me" {
				profilesOfSupport.Add(1)
			}
			w.WriteHeader(http.StatusForbidden)
		case "Bearer noisy":
			// The first 20 of a burst pass, the rest are over the limit.
			if requests.Add(1) > 20 {
				w.WriteHeader(http.StatusTooManyRequests)
			}
		}
	}))
	defer bff.Close()
	r := newRealm("http://keycloak.invalid", "", "", bff.Client())
	r.tokens["support"] = &session{access: "support", expires: time.Now().Add(time.Hour)}
	r.tokens["noisy"] = &session{access: "noisy", expires: time.Now().Add(time.Hour)}
	p := &probes{url: bff.URL, client: bff.Client(), realm: r, support: "support", noisy: "noisy"}
	p.tick(context.Background())
	p.tick(context.Background()) // no burst: it came less than noisyEvery ago
	if p.unauthorized != 2 || p.forbidden != 4 || p.limited != noisyBurst-20 || p.errors != 0 {
		t.Errorf("probes counted 401 %d, 403 %d, 429 %d, errors %d (%s); want 2, 4, %d, 0",
			p.unauthorized, p.forbidden, p.limited, p.errors, p.firstError, noisyBurst-20)
	}
	if profilesOfSupport.Load() != 2 {
		t.Errorf("the support user asked for GET /me %d times, want once a tick", profilesOfSupport.Load())
	}

	// A BFF that lets a request without a token through is an error.
	open := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer open.Close()
	p = &probes{url: open.URL, client: open.Client(), realm: r, support: "support", noisy: "noisy", lastBurst: time.Now()}
	p.tick(context.Background())
	if p.errors != 3 || !strings.Contains(p.firstError, "want 401") {
		t.Errorf("a BFF that lets everything through: errors %d, first %q; want 3, the first about 401", p.errors, p.firstError)
	}
}
