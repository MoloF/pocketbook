package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// minGrowthRun is the shortest run on which memory growth is judged. Memory
// allocated while a process warms up can keep creeping past the first
// minutes, so a shorter run reports a leak that is not there, or misses one
// that is.
const minGrowthRun = 5 * time.Minute

const soakProfile = "soak"

// profile is one way to run the scenario: how hard, for how long, and what
// the run must hold. The profiles are written in the budgets file next to
// the scenario.
type profile struct {
	// Name is the key of the profile in the budgets file.
	Name string `json:"-"`
	// Rate is the number of requests started per second.
	Rate int `json:"rate"`
	// Duration is how long the load runs.
	Duration duration `json:"duration"`
	Budgets  budgets  `json:"budgets"`
}

// budgets are the limits of a run. A budget that is not set is not checked;
// the soak profile must set every one of them.
type budgets struct {
	LatencyP50Ms   *float64 `json:"latency_p50_ms,omitempty"`
	LatencyP95Ms   *float64 `json:"latency_p95_ms,omitempty"`
	LatencyP99Ms   *float64 `json:"latency_p99_ms,omitempty"`
	LatencyWorstMs *float64 `json:"latency_worst_ms,omitempty"`
	// Errors is the number of requests that may get anything but 200.
	Errors *float64 `json:"errors,omitempty"`
	// Hangs is the number of requests that may get no reply within hangAfter.
	Hangs *float64 `json:"hangs,omitempty"`
	// The slopes are judged over the last two thirds of the run, the peaks
	// over all of it.
	RSSSlopeMiBPerMin     *float64 `json:"rss_slope_mib_per_min,omitempty"`
	RSSPeakMiB            *float64 `json:"rss_peak_mib,omitempty"`
	GoroutinesSlopePerMin *float64 `json:"goroutines_slope_per_min,omitempty"`
	GoroutinesPeak        *float64 `json:"goroutines_peak,omitempty"`
	// RateShare is the share of the target rate the run must reach at least,
	// for example 0.95.
	RateShare *float64 `json:"rate_share,omitempty"`
}

// named lists the budgets with the names they have in the budgets file.
func (b budgets) named() []namedBudget {
	return []namedBudget{
		{"latency_p50_ms", b.LatencyP50Ms},
		{"latency_p95_ms", b.LatencyP95Ms},
		{"latency_p99_ms", b.LatencyP99Ms},
		{"latency_worst_ms", b.LatencyWorstMs},
		{"errors", b.Errors},
		{"hangs", b.Hangs},
		{"rss_slope_mib_per_min", b.RSSSlopeMiBPerMin},
		{"rss_peak_mib", b.RSSPeakMiB},
		{"goroutines_slope_per_min", b.GoroutinesSlopePerMin},
		{"goroutines_peak", b.GoroutinesPeak},
		{"rate_share", b.RateShare},
	}
}

type namedBudget struct {
	name  string
	value *float64
}

// duration is a time.Duration written in JSON as a string like "5m".
type duration time.Duration

func (d *duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return errors.New(`want a duration in quotes, like "5m"`)
	}
	parsed, err := time.ParseDuration(text)
	if err != nil {
		return err
	}
	*d = duration(parsed)
	return nil
}

func (d duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// loadProfile reads the profile called name from the budgets file at path
// and refuses one that must not be run.
func loadProfile(path, name string) (profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return profile{}, fmt.Errorf("read budgets: %w", err)
	}

	// A misspelled budget would otherwise be skipped in silence, and its
	// check with it.
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var profiles map[string]profile
	if err := decoder.Decode(&profiles); err != nil {
		return profile{}, fmt.Errorf("budgets file %s: %w", path, err)
	}

	p, found := profiles[name]
	if !found {
		known := make([]string, 0, len(profiles))
		for key := range profiles {
			known = append(known, key)
		}
		sort.Strings(known)
		return profile{}, fmt.Errorf("budgets file %s has no profile %q, only %s", path, name, strings.Join(known, ", "))
	}
	p.Name = name

	if err := p.validate(); err != nil {
		return profile{}, fmt.Errorf("profile %s in %s: %w", name, path, err)
	}
	return p, nil
}

func (p profile) validate() error {
	if p.Rate <= 0 {
		return fmt.Errorf("rate is %d, want a positive number of requests per second", p.Rate)
	}
	if p.Duration <= 0 {
		return fmt.Errorf("duration is %s, want a positive one", time.Duration(p.Duration))
	}

	set := 0
	for _, budget := range p.Budgets.named() {
		switch {
		case budget.value == nil:
			if p.Name == soakProfile {
				return fmt.Errorf("budget %s is not set: a soak checks every budget", budget.name)
			}
		case *budget.value < 0:
			return fmt.Errorf("budget %s is %v, want zero or more", budget.name, *budget.value)
		default:
			set++
		}
	}
	if set == 0 {
		return errors.New("no budget is set: the run would check nothing")
	}
	if share := p.Budgets.RateShare; share != nil && *share > 1 {
		return fmt.Errorf("budget rate_share is %v, want a share of the target rate between 0 and 1", *share)
	}

	// The rule is about the budget, not the name of the profile. A soak sets
	// every budget, so a short soak is refused here too.
	if p.Budgets.RSSSlopeMiBPerMin != nil && time.Duration(p.Duration) < minGrowthRun {
		return fmt.Errorf("a run of %s with the budget rss_slope_mib_per_min is refused: memory growth is not judged on a run shorter than %s",
			time.Duration(p.Duration), minGrowthRun)
	}
	return nil
}
