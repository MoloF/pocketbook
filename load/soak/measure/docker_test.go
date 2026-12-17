package measure

import "testing"

func TestParseMemUsage(t *testing.T) {
	tests := []struct {
		text string
		want float64
	}{
		{"12.5MiB / 7.75GiB\n", 12.5 * (1 << 20)},
		{"900KiB / 1GiB", 900 * (1 << 10)},
		{"1.2GB / 8GB", 1.2e9},
	}
	for _, tt := range tests {
		got, err := parseMemUsage(tt.text)
		if err != nil || got != tt.want {
			t.Errorf("parseMemUsage(%q) = %v, %v, want %v", tt.text, got, err, tt.want)
		}
	}
	if _, err := parseMemUsage("--"); err == nil {
		t.Error("docker stats without a memory was taken")
	}
}
