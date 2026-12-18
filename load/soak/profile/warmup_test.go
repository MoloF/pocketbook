package profile

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// The site's warm-up asks its pages at the page rate before the load, so a
// profile without that rate has nothing to warm it up with, and soak-ci runs
// without the site.
func TestLoad_siteWarmup(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		profile string
		// wantErr is a part of the expected error; empty means none.
		wantErr    string
		wantWarmup time.Duration
	}{
		{
			name:       "a soak that warms the site up",
			path:       soaktest.WriteBudgets(t, `{"soak": {`+soaktest.SoakRates+`, "duration": "5m", "budgets": `+soaktest.AllBudgets+`}}`),
			profile:    SoakProfile,
			wantWarmup: 3 * time.Minute,
		},
		{
			name:    "a warm-up without pages",
			path:    soaktest.WriteBudgets(t, `{"smoke": {`+smokeRates+`, "site_warmup": "1m", "duration": "30s", "budgets": {"errors": 0}}}`),
			profile: "smoke",
			wantErr: "site_warmup is set and site_rate is not",
		},
		{
			name:    "a warm-up in soak-ci",
			path:    soakCIFile(t, soakCIRates+`, "site_warmup": "3m"`, budgetsBesidesTheSite(t)),
			profile: SoakCIProfile,
			wantErr: "site_warmup is 3m0s: soak-ci runs without the site",
		},
		{
			name:    "a negative warm-up",
			path:    soaktest.WriteBudgets(t, `{"smoke": {`+smokeRates+`, "site_rate": 10, "site_warmup": "-1m", "duration": "30s", "budgets": {"errors": 0}}}`),
			profile: "smoke",
			wantErr: "site_warmup is -1m0s, want zero or more",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := Load(tt.path, tt.profile)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("loadProfile error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadProfile: %v", err)
			}
			if got := time.Duration(p.SiteWarmup); got != tt.wantWarmup {
				t.Errorf("site_warmup = %s, want %s", got, tt.wantWarmup)
			}
			if got := p.WithoutSite().SiteWarmup; got != 0 {
				t.Errorf("site_warmup with SITE=off = %s, want none", time.Duration(got))
			}
		})
	}
}
