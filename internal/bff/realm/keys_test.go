package realm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A realm that cannot be read, or that has no key, stops the start: every
// request would be refused otherwise.
func TestKeys_noneRead(t *testing.T) {
	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	defer jwks.Close()
	if err := NewKeys(jwks.URL, time.Second).Refresh(context.Background()); err == nil {
		t.Error("Refresh of a realm without keys = nil, want an error")
	}
	jwks.Close()
	if err := NewKeys(jwks.URL, time.Second).Refresh(context.Background()); err == nil {
		t.Error("Refresh of a realm that does not answer = nil, want an error")
	}
}
