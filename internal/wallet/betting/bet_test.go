package betting

import (
	"testing"
	"time"
)

// A bet's status is derived from its latches, a void winning over a
// settlement.
func TestStatus(t *testing.T) {
	at := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	later := at.Add(time.Hour)
	tests := []struct {
		name                string
		settledAt, voidedAt *time.Time
		want                Status
	}{
		{"accepted", nil, nil, StatusAccepted},
		{"settled", &later, nil, StatusSettled},
		{"voided before it was settled", nil, &later, StatusVoided},
		{"voided after it was settled", &at, &later, StatusVoided},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bet := Bet{AcceptedAt: at, SettledAt: tt.settledAt, VoidedAt: tt.voidedAt}
			if got := bet.Status(); got != tt.want {
				t.Errorf("Status = %s, want %s", got, tt.want)
			}
		})
	}
}
