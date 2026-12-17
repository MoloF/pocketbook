package bff

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// A call that finds both connections to Keycloak busy waits for one, and
// the wait is timed apart from Keycloak's answer: until a connection frees
// up, or until the call gives up without one.
func TestConnectionWait_busyConnections(t *testing.T) {
	tests := []struct {
		name string
		// thirdDeadline bounds the third call alone; release frees the
		// two busy connections this long after the third call starts.
		thirdDeadline, release time.Duration
		wantOK                 bool
	}{
		{name: "a connection frees up", thirdDeadline: 10 * time.Second, release: 300 * time.Millisecond, wantOK: true},
		{name: "no connection in time", thirdDeadline: 200 * time.Millisecond, release: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arrived, release := make(chan struct{}, 3), make(chan struct{})
			keycloak := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				arrived <- struct{}{}
				<-release
				_, _ = w.Write([]byte(`{"access_token":"a token"}`))
			}))
			releaseOnce := sync.OnceFunc(func() { close(release) })
			t.Cleanup(keycloak.Close)
			t.Cleanup(releaseOnce)
			cfg := testConfig("")
			cfg.KeycloakTokenURL, cfg.KeycloakTimeout = keycloak.URL, 10*time.Second
			admin := newRealmAdmin(cfg)
			t.Cleanup(admin.close)

			var busy sync.WaitGroup
			for range 2 {
				busy.Go(func() { _, _ = admin.token(t.Context()) })
			}
			for range 2 {
				<-arrived
			}
			time.AfterFunc(tt.release, releaseOnce)
			ctx, cancel := context.WithTimeout(t.Context(), tt.thirdDeadline)
			defer cancel()
			_, err := admin.token(ctx)
			releaseOnce()
			busy.Wait()

			if (err == nil) != tt.wantOK {
				t.Fatalf("the third call: %v, want it to succeed %v", err, tt.wantOK)
			}
			count, slow := connectionWaitsOf(t, admin)
			if count != 3 || slow != 1 {
				t.Fatalf("%d waits timed, %d of them over 0.1 s; want 3, the third one slow", count, slow)
			}
		})
	}
}

// connectionWaitsOf reads how many waits for a connection were timed and
// how many of them took over 0.1 s.
func connectionWaitsOf(t *testing.T, admin *realmAdmin) (count, slow uint64) {
	t.Helper()
	var metric dto.Metric
	if err := admin.connectionWaits.Write(&metric); err != nil {
		t.Fatal(err)
	}
	histogram := metric.GetHistogram()
	for _, bucket := range histogram.GetBucket() {
		if bucket.GetUpperBound() == 0.1 {
			return histogram.GetSampleCount(), histogram.GetSampleCount() - bucket.GetCumulativeCount()
		}
	}
	t.Fatal("the histogram has no bucket of 0.1 s")
	return 0, 0
}
