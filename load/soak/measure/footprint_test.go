package measure

import (
	"context"
	"errors"
	"testing"
)

// footprint -f bytes --noCategories writes the physical footprint of a
// process on a line of its own: the harness takes it, and refuses anything
// else as a footprint.
func TestParseFootprint(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		want    float64
		wantErr bool
	}{
		{name: "the output of macOS", output: "======================================================================\nbff [123]: 64-bit    Footprint: 22003712 B (16384 bytes per page)\n======================================================================\n\nAuxiliary data:\n    phys_footprint: 22003712 B\n    phys_footprint_peak: 23052288 B\n", want: 22003712},
		{name: "no footprint", output: "footprint: process 123 not found\n", wantErr: true},
		{name: "a footprint in another unit", output: "    phys_footprint: 21 MB\n", wantErr: true},
		{name: "a footprint of nothing", output: "    phys_footprint: 0 B\n", wantErr: true},
		{name: "a footprint that is no number", output: "    phys_footprint: many B\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFootprint([]byte(tt.output))
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Fatalf("parseFootprint = %v, %v; want %v, error %v", got, err, tt.want, tt.wantErr)
			}
		})
	}
}

// The footprints are read for every process started, under the name of its
// program. A process started again is the new one; a read of the old one
// that ends after it is dropped, and a read that fails is counted.
func TestFootprints_restartAndFailure(t *testing.T) {
	f := newFootprints()
	f.Watch("bff", 100)
	f.Watch("player", 200)
	read := func(_ context.Context, pid int) (float64, error) {
		switch pid {
		case 100:
			f.Watch("bff", 101) // restarted while it was read
			return 1 << 20, nil
		case 200:
			return 2 << 20, nil
		}
		return 0, errors.New("no such process")
	}
	f.readAll(context.Background(), read)
	if f.Of("bff") != 0 || f.Of("player") != 2<<20 {
		t.Fatalf("after one round: bff %v, player %v; want nothing of the old bff and the footprint of player", f.Of("bff"), f.Of("player"))
	}
	f.readAll(context.Background(), read)
	if f.failures != 1 || f.first == "" {
		t.Fatalf("a read of the new bff that failed: %d failures, %q; want one counted", f.failures, f.first)
	}
}
