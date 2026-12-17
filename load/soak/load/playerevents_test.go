package load

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

// Every version the calls of the run caused has to reach player.events, and
// the last version of an erased player has to say deleted.
func TestPlayerWatch_lost(t *testing.T) {
	a, b := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	expected := map[string]meState{
		a: {version: 3},
		b: {version: 2, erased: true},
	}
	tests := []struct {
		name     string
		versions map[string]map[int64]bool
		lost     int
		first    string
	}{
		{"every version", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}, b: {1: false, 2: true}}, 0, ""},
		{"a version missing", map[string]map[int64]bool{a: {1: false, 3: false}, b: {1: false, 2: true}}, 1, "the version 2 of the player " + a},
		{"an erasure that does not say deleted", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}, b: {1: false, 2: false}}, 1, "does not say deleted"},
		{"a player never seen", map[string]map[int64]bool{a: {1: false, 2: false, 3: false}}, 2, "the version 1 of the player " + b},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &playerWatch{versions: tt.versions}
			expectedEvents, lost, first := w.lost(expected)
			if expectedEvents != 5 || lost != tt.lost || !strings.Contains(first, tt.first) {
				t.Errorf("lost = %d of %d, %q; want %d of 5, %q", lost, expectedEvents, first, tt.lost, tt.first)
			}
		})
	}
}

// The projection of wallet-service holds every player of the run at the
// version the harness caused, deleted when it was erased, with its limit.
func TestProjectionMismatches(t *testing.T) {
	a := uuid.Must(uuid.NewV7()).String()
	expected := map[string]meState{a: {version: 3, limit: "150"}}
	tests := []struct {
		name  string
		found map[string]projectionRow
		count int
		first string
	}{
		{"as expected", map[string]projectionRow{a: {version: 3, limit: "150.000000000000000000"}}, 0, ""},
		{"missing", map[string]projectionRow{}, 1, "is not in the projection"},
		{"behind", map[string]projectionRow{a: {version: 2, limit: "150"}}, 1, "the version 2"},
		{"deleted", map[string]projectionRow{a: {version: 3, deleted: true, limit: "150"}}, 1, "is deleted true"},
		{"another limit", map[string]projectionRow{a: {version: 3}}, 1, "another daily limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count, first := projectionMismatches(expected, tt.found)
			if count != tt.count || !strings.Contains(first, tt.first) {
				t.Errorf("mismatches = %d, %q; want %d, %q", count, first, tt.count, tt.first)
			}
		})
	}
}
