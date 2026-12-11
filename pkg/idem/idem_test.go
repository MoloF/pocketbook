package idem_test

import (
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/idem"
)

func TestHashOfTellsTheFieldsApart(t *testing.T) {
	tests := []struct {
		name string
		a, b []string
		same bool
	}{
		{"the same fields", []string{"a", "b"}, []string{"a", "b"}, true},
		{"another field", []string{"a", "b"}, []string{"a", "c"}, false},
		{"the same bytes cut elsewhere", []string{"ab", "c"}, []string{"a", "bc"}, false},
		{"another order", []string{"a", "b"}, []string{"b", "a"}, false},
		{"an empty field more", []string{"a"}, []string{"a", ""}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if same := idem.HashOf(tt.a...) == idem.HashOf(tt.b...); same != tt.same {
				t.Errorf("HashOf(%q) == HashOf(%q) is %v, want %v", tt.a, tt.b, same, tt.same)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     idem.Config
		wantErr bool
	}{
		{"the defaults", idem.DefaultConfig(), false},
		{"no time to live", idem.Config{TTL: 0, Wait: time.Second}, true},
		{"no wait", idem.Config{TTL: time.Hour, Wait: 0}, true},
		{"a wait below a millisecond", idem.Config{TTL: time.Hour, Wait: time.Microsecond}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.cfg.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("Validate = %v, want an error: %v", err, tt.wantErr)
			}
		})
	}
}
