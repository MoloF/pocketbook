package load

import (
	"net/http"
	"testing"
)

// What the last answer of DELETE /me says about the player decides what the
// projection of wallet-service must hold: 204 and 503 ACCOUNT_NOT_REMOVED
// both erased it in player-service, whose tombstone the projection holds;
// any other answer erased nothing.
func TestNoteErasure_lastAnswer(t *testing.T) {
	m := meRunOf("http://bff.invalid")
	for _, tt := range []struct {
		name         string
		status       int
		body         string
		erased, done bool
	}{
		{"204", http.StatusNoContent, "", true, true},
		{"503 ACCOUNT_NOT_REMOVED", http.StatusServiceUnavailable, `{"code":"ACCOUNT_NOT_REMOVED"}`, true, false},
		{"503 of player-service", http.StatusServiceUnavailable, `{"code":"UNAVAILABLE"}`, false, false},
		{"401", http.StatusUnauthorized, `{"code":"UNAUTHENTICATED"}`, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &meState{version: 3}
			before := m.erased
			m.noteErasure(s, tt.status, []byte(tt.body))
			if s.erased != tt.erased || (s.version == 4) != tt.erased || (m.erased == before+1) != tt.done {
				t.Fatalf("after %s: erased %v at version %d, erasers done %d; want erased %v, one more done %v", tt.name, s.erased, s.version, m.erased-before, tt.erased, tt.done)
			}
		})
	}
}
