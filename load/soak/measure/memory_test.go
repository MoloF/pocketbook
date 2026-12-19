package measure

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// On macOS the memory of a process is judged by its footprint, which falls
// when the runtime gives pages back, and its RSS, which keeps counting them,
// is beside it without a budget; elsewhere the RSS is judged. A sample on
// macOS without a footprint is left out of the memory judged and counted.
// The heap in use is judged on both.
func TestMemoryTrack_footprint(t *testing.T) {
	defer func(was bool) { FootprintMeasured = was }(FootprintMeasured)
	run := 5 * time.Minute
	track := func() *memoryTrack {
		var m memoryTrack
		for i := range 31 {
			at := time.Duration(i) * 10 * time.Second
			// The RSS climbs 2 MiB a minute, the footprint stands at 20 MiB,
			// the heap at 8 MiB; the first sample has no footprint yet.
			rss := (40 + 2*at.Minutes()) * MiB
			footprint := 20.0 * MiB
			if i == 0 {
				footprint = 0
			}
			m.add(at, memoryReading{rss: rss, footprint: footprint, heap: 8 * MiB})
		}
		return &m
	}

	FootprintMeasured = true
	got, ok := track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 0) || got.MemoryPeakMiB != 20 || !near(got.RSSSlopeMiBPerMin, 2) || got.MissingFootprints != 1 || !near(got.HeapSlopeMiBPerMin, 0) || got.HeapPeakMiB != 8 {
		t.Fatalf("on macOS: %+v, %v; want the footprint judged, slope 0 and peak 20, the RSS slope 2 beside it and one sample without a footprint", got, ok)
	}

	FootprintMeasured = false
	got, ok = track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 2) || got.MemoryPeakMiB != 50 || got.MissingFootprints != 0 {
		t.Fatalf("elsewhere: %+v, %v; want the RSS judged, slope 2 and peak 50", got, ok)
	}

	FootprintMeasured = true
	var none memoryTrack
	for i := range 31 {
		none.add(time.Duration(i)*10*time.Second, memoryReading{rss: 40 * MiB, heap: 8 * MiB})
	}
	if _, ok := none.result(run); ok {
		t.Fatal("on macOS a run without any footprint told a slope of the memory, want none")
	}
}

// The reserve of a Go runtime is the free heap it has not given back to the
// OS and the stacks of its goroutines; a gauge of the three that is gone is
// an error.
func TestRuntimeReserve(t *testing.T) {
	allReleased := strings.Replace(soaktest.RuntimeReserveText,
		"go_memstats_heap_released_bytes 1.048576e+06", "go_memstats_heap_released_bytes 3.145728e+06", 1)
	tests := []struct {
		name    string
		text    string
		want    float64
		wantErr bool
	}{
		{name: "free heap less what was given back, and stacks", text: soaktest.RuntimeReserveText, want: 3.5 * MiB},
		{name: "all the free heap given back", text: allReleased, want: 1.5 * MiB},
		{name: "no free heap", text: withoutIn(soaktest.RuntimeReserveText, "go_memstats_heap_idle_bytes"), wantErr: true},
		{name: "no heap given back", text: withoutIn(soaktest.RuntimeReserveText, "go_memstats_heap_released_bytes"), wantErr: true},
		{name: "no stacks", text: withoutIn(soaktest.RuntimeReserveText, "go_memstats_stack_inuse_bytes"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			families, err := metricFamilies(strings.NewReader(tt.text))
			if err != nil {
				t.Fatal(err)
			}
			got, err := runtimeReserve(families)
			if (err != nil) != tt.wantErr {
				t.Fatalf("runtimeReserve error = %v, want an error: %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("runtimeReserve = %v MiB, want %v MiB", got/MiB, tt.want/MiB)
			}
		})
	}
}

// stepUp is a series that stands at level, climbs by size over the four
// samples from the moment from on, and stands again.
func stepUp(level, size float64, from time.Duration) func(time.Duration) float64 {
	return func(at time.Duration) float64 {
		switch {
		case at < from:
			return level
		case at >= from+3*SampleEvery:
			return level + size
		default:
			return level + size*float64(at-from+SampleEvery)/float64(4*SampleEvery)
		}
	}
}

// swinging is a reserve that swings by 2 MiB from one sample to the next,
// as the collector frees spans and the allocations take them again.
func swinging(at time.Duration) float64 {
	if at/SampleEvery%2 == 1 {
		return 6
	}
	return 4
}

// The memory of a Go process is judged less the reserve of its runtime, on
// macOS and on Linux alike. The step the reserve takes once as the load
// arrives, 3 MiB over 20 s, is no growth, though the memory itself climbs
// over the budget of 1 MiB a minute; read a sample late in the memory, as a
// footprint read apart from /metrics may be, it is still none. A leak of
// 1.25 MiB a minute fails in the heap, into its free part, which the memory
// does not show, and outside it. Goroutines left behind lift their stacks
// and the memory alike: their own slope judges them. The peak is the
// memory's own.
func TestMemoryTrack_lessReserve(t *testing.T) {
	defer func(was bool) { FootprintMeasured = was }(FootprintMeasured)
	const budget = 1
	run := 5 * time.Minute
	load := 200 * time.Second
	tests := []struct {
		name            string
		memory, reserve func(time.Duration) float64
		// judgedFails and rawFails tell which slope is over the budget:
		// the one judged, less the reserve, and the memory's own.
		judgedFails, rawFails bool
	}{
		{name: "a step of the reserve", memory: stepUp(22, 3, load), reserve: stepUp(4, 3, load), rawFails: true},
		{name: "the step read late in the memory", memory: stepUp(22, 3, load+SampleEvery), reserve: stepUp(4, 3, load), rawFails: true},
		{name: "a leak of the heap", memory: growing(22, 1.25), reserve: swinging, judgedFails: true, rawFails: true},
		{name: "a leak into the free heap", memory: flat(22), reserve: growing(8, -1.25), judgedFails: true},
		{name: "a leak outside the heap", memory: growing(22, 1.25), reserve: flat(4), judgedFails: true, rawFails: true},
		{name: "goroutines left behind", memory: growing(22, 1.25), reserve: growing(4, 1.25), rawFails: true},
	}
	for _, tt := range tests {
		for _, footprint := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, footprint %v", tt.name, footprint), func(t *testing.T) {
				FootprintMeasured = footprint
				track := memoryTrack{goRuntime: true}
				peak := 0.0
				for at := time.Duration(0); at <= run; at += SampleEvery {
					memory := tt.memory(at) * MiB
					track.add(at, memoryReading{rss: memory, footprint: memory, heap: 10 * MiB, reserve: tt.reserve(at) * MiB})
					peak = max(peak, tt.memory(at))
				}
				got, ok := track.result(run)
				if !ok || got.RawMemorySlopeMiBPerMin == nil {
					t.Fatalf("%+v, %v; want a slope less the reserve and a raw slope", got, ok)
				}
				raw := *got.RawMemorySlopeMiBPerMin
				if judgedFails := got.MemorySlopeMiBPerMin > budget; judgedFails != tt.judgedFails {
					t.Errorf("the slope less the reserve is %.3f MiB/min, over the budget: %v, want %v", got.MemorySlopeMiBPerMin, judgedFails, tt.judgedFails)
				}
				if rawFails := raw > budget; rawFails != tt.rawFails {
					t.Errorf("the raw slope is %.3f MiB/min, over the budget: %v, want %v", raw, rawFails, tt.rawFails)
				}
				if got.MemoryPeakMiB != peak {
					t.Errorf("the peak is %v MiB, want the memory's own, %v", got.MemoryPeakMiB, peak)
				}
			})
		}
	}
}

// The site is not Go: its memory is judged as it is, whatever reserve a
// reading carries, and it has no raw slope beside it. Here the reserve grows
// with the memory, so taking it off would leave no slope.
func TestMemoryTrack_notGo(t *testing.T) {
	var track memoryTrack
	for at := time.Duration(0); at <= 5*time.Minute; at += SampleEvery {
		track.add(at, memoryReading{rss: (100 + 2*at.Minutes()) * MiB, reserve: (4 + 2*at.Minutes()) * MiB})
	}
	got, ok := track.result(5 * time.Minute)
	if !ok || !near(got.MemorySlopeMiBPerMin, 2) || got.RawMemorySlopeMiBPerMin != nil || len(track.raw) != 0 {
		t.Fatalf("%+v, %v, %d raw readings; want the slope of the memory itself, 2, and no raw slope", got, ok, len(track.raw))
	}
}
