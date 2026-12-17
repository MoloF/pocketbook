package profile

import "testing"

// The line watch keeps every message of a run until it ends: a demo, which
// runs until it is stopped, starts none, and every measured run does.
func TestWatchesTheLine(t *testing.T) {
	for _, name := range []string{"smoke", "soak", "e2e", "demo"} {
		t.Run(name, func(t *testing.T) {
			p, err := Load(shippedBudgets, name)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := p.WatchesTheLine(), name != "demo"; got != want {
				t.Errorf("watches the line: %t, want %t", got, want)
			}
		})
	}
}
