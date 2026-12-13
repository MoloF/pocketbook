package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Round 4 of T-0015 (the soak of CI): BFF holds a goroutine for every
// connection open to it, and its goroutines are judged by their slope. The
// connections a burst of the harness opens must close once the burst is
// over, within bffIdleConnTimeout, and not stay until BFF closes them a
// minute later: the goroutines of BFF would follow the busiest minute of the
// harness.
func TestTheHarnessClosesTheConnectionsABurstOpened(t *testing.T) {
	var open atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	server.Start()
	defer server.Close()

	client := newBFFClient()
	const burst = 8
	var group sync.WaitGroup
	for range burst {
		group.Go(func() {
			request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
			if err != nil {
				t.Error(err)
				return
			}
			response, err := client.Do(request)
			if err != nil {
				t.Error(err)
				return
			}
			_ = response.Body.Close()
		})
	}
	group.Wait()
	if got := open.Load(); got < burst/2 {
		t.Fatalf("the burst opened %d connections, want several for the test to mean something", got)
	}
	deadline := time.Now().Add(3*bffIdleConnTimeout + time.Second)
	for open.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := open.Load(); got != 0 {
		t.Fatalf("%d connections of the burst are still open %s after it, want none: BFF would hold a goroutine for each", got, 3*bffIdleConnTimeout+time.Second)
	}
}

// countingTransport counts the requests it sends.
type countingTransport struct {
	sent atomic.Int64
}

func (c *countingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	c.sent.Add(1)
	return http.DefaultTransport.RoundTrip(request)
}

// refusingTransport fails a test that sends through it.
type refusingTransport struct{ t *testing.T }

func (r refusingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	r.t.Errorf("%s %s went through the client of Keycloak and the metrics, want the client of BFF", request.Method, request.URL.Path)
	return nil, http.ErrHandlerTimeout
}

// The renewals of the tokens of the players go to BFF through the client of
// the harness for BFF, whose idle connections close, and not through the
// client of Keycloak and the metrics.
func TestRenewalsGoThroughTheClientOfBFF(t *testing.T) {
	bff := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != refreshRoute {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"access","refresh_token":"refresh","expires_in":300}`))
	}))
	defer bff.Close()
	r := newRealm("http://keycloak.invalid", "secret", "signin secret", &http.Client{Transport: refusingTransport{t}})
	counting := &countingTransport{}
	r.renewThrough(bff.URL, &http.Client{Transport: counting}, newBetTally())

	if _, err := r.refreshThroughBFF(context.Background(), bff.URL, "a refresh token"); err != nil {
		t.Fatalf("a renewal through BFF: %v", err)
	}
	if got := counting.sent.Load(); got != 1 {
		t.Fatalf("the client of BFF sent %d requests, want the renewal", got)
	}
}
