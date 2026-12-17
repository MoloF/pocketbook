package measure

import "strings"

// withoutIn returns text with the lines of one metric taken out: a gauge
// that a service stopped publishing.
func withoutIn(text, metric string) string {
	var kept []string
	for line := range strings.Lines(text) {
		if !strings.Contains(line, metric) {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}
