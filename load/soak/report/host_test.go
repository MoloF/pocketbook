package report

import (
	"testing"
)

// The report names the processor of its host: the first model name of
// /proc/cpuinfo on Linux.
func TestModelName(t *testing.T) {
	tests := []struct{ cpuinfo, want string }{
		{"processor\t: 0\nvendor_id\t: AuthenticAMD\nmodel name\t: AMD EPYC 7763 64-Core Processor\n\nprocessor\t: 1\nmodel name\t: AMD EPYC 7763 64-Core Processor\n", "AMD EPYC 7763 64-Core Processor"},
		{"processor\t: 0\nBogoMIPS\t: 50.00\nCPU implementer\t: 0x41\n", "unknown"},
		{"", "unknown"},
	}
	for _, tt := range tests {
		if got := modelName(tt.cpuinfo); got != tt.want {
			t.Errorf("modelName(%q) = %q, want %q", tt.cpuinfo, got, tt.want)
		}
	}
	if ThisHost().CPUModel == "" {
		t.Error("the host has an empty model of CPU")
	}
}
