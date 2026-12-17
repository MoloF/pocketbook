package profile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
)

// Load reads the profile called name from the budgets file at path
// and refuses one that must not be run.
func Load(path, name string) (Profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Profile{}, fmt.Errorf("read budgets: %w", err)
	}

	// A misspelled budget would otherwise be skipped in silence, and its
	// check with it.
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var profiles map[string]Profile
	if err := decoder.Decode(&profiles); err != nil {
		return Profile{}, fmt.Errorf("budgets file %s: %w", path, err)
	}

	p, found := profiles[name]
	if !found {
		known := make([]string, 0, len(profiles))
		for key := range profiles {
			known = append(known, key)
		}
		sort.Strings(known)
		return Profile{}, fmt.Errorf("budgets file %s has no profile %q, only %s", path, name, strings.Join(known, ", "))
	}
	p.Name = name

	if err := p.validate(); err != nil {
		return Profile{}, fmt.Errorf("profile %s in %s: %w", name, path, err)
	}
	return p, nil
}
