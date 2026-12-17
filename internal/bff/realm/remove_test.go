package realm

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// The removal of a user tells a user removed before from any other 404.
// Only a 404 that names the user as missing is success; a 404 of a missing
// realm, or one without a body, as a proxy on the way would answer, leaves
// the user in the realm and is a failure, which DELETE /me answers 503.
func TestRemove_failedDelete(t *testing.T) {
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
			cfg := testConfig()
			cfg.AdminURL = server.URL + "/admin/realms/pocketbook"
			cfg.TokenURL = server.URL + "/token"
			client := New(cfg)
			defer client.Close()

			err := client.Remove(testContext(t), uuid.Must(uuid.NewV7()).String())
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
