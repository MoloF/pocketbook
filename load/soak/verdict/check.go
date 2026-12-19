package verdict

import (
	"maps"
	"slices"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// Check is one budget next to the value the run measured for it.
type Check struct {
	Name   string  `json:"name"`
	Unit   string  `json:"unit"`
	Value  float64 `json:"value"`
	Budget float64 `json:"budget"`
	// AtLeast tells which way the budget works: false, and the value must not
	// exceed it; true, and the value must reach it.
	AtLeast bool `json:"at_least"`
	Pass    bool `json:"pass"`
}

// checklist gathers the checks of a run as they are made: their order is
// the order of the report.
type checklist struct {
	checks []Check
}

// atMost adds a check the value must not exceed. A budget the profile
// leaves unset is not checked at all.
func (l *checklist) atMost(name, unit string, value float64, budget *float64) {
	if budget == nil {
		return
	}
	l.checks = append(l.checks, Check{Name: name, Unit: unit, Value: value, Budget: *budget, Pass: value <= *budget})
}

// shareAtLeast adds a check of a share the run has to reach. The value and
// the budget are shown as percentages of the target rate.
func (l *checklist) shareAtLeast(name string, share float64, budget *float64) {
	if budget == nil {
		return
	}
	l.checks = append(l.checks, Check{
		Name: name, Unit: "% of target", Value: share * 100, Budget: *budget * 100,
		AtLeast: true, Pass: share >= *budget,
	})
}

// memory adds a process's three memory budgets. Its memory is the physical
// footprint on macOS and the RSS on Linux, its slope for a Go process taken
// less the reserve of its runtime; its heap is the heap in use of its Go
// runtime.
func (l *checklist) memory(process string, m measure.MemoryOutcome, slope, peak, heap *float64) {
	l.atMost(process+"memory slope", "MiB/min", m.MemorySlopeMiBPerMin, slope)
	l.atMost(process+"memory peak", "MiB", m.MemoryPeakMiB, peak)
	l.atMost(process+"heap slope", "MiB/min", m.HeapSlopeMiBPerMin, heap)
}

// each adds a check for every name, by name in order. One budget judges
// every pool, group or copy on its own: a bad one is not averaged away by a
// good one, and the check names the one at fault.
func (l *checklist) each(prefix, unit string, values map[string]float64, budget *float64) {
	if budget == nil {
		return
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		l.atMost(prefix+name, unit, values[name], budget)
	}
}
