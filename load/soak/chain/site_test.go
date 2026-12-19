package chain

import (
	"slices"
	"strings"
	"testing"
)

// The site renders with React's production build whatever the harness's
// own environment says: the site's environment is made afresh, not
// inherited.
func TestSiteEnv_productionReact(t *testing.T) {
	t.Setenv("NODE_ENV", "development")
	var modes []string
	for _, variable := range siteEnv(Config{}, "http://127.0.0.1:8084") {
		if value, found := strings.CutPrefix(variable, "NODE_ENV="); found {
			modes = append(modes, value)
		}
	}
	if !slices.Equal(modes, []string{"production"}) {
		t.Errorf("the site gets NODE_ENV %q, want production alone", modes)
	}
}
