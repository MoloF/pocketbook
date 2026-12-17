package chain

import (
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/profile"
)

// The end-to-end tests share a few staff users, so their BFF lets a user
// make more requests a second; the smoke and the soak keep the stand's
// limit, which their noisy player must run into. The last value of a
// variable is the one a child process sees.
func TestBFFEnv_e2eRaisesTheUserLimit(t *testing.T) {
	for _, tt := range []struct {
		name   string
		p      profile.Profile
		raised bool
	}{
		{name: "e2e", p: profile.Profile{EndToEnd: true}, raised: true},
		{name: "smoke", p: profile.Profile{BetRate: 10}},
		{name: "demo", p: profile.Profile{Demo: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var last string
			for _, variable := range BFFEnv(Config{}, tt.p) {
				if value, found := strings.CutPrefix(variable, "BFF_RATE_LIMIT_PER_SECOND="); found {
					last = value
				}
			}
			if (last == "200") != tt.raised {
				t.Errorf("the limit of a user is %q; raised: %t, want %t", last, last == "200", tt.raised)
			}
		})
	}
}
