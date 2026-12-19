package chain

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	// siteStartTimeout is how long the site may take to read its first
	// catalog from BFF and answer its /healthz.
	siteStartTimeout = 30 * time.Second
	// siteHeapLimitMiB is --max-old-space-size the site runs with.
	siteHeapLimitMiB = 256
)

// SiteBrandHosts are the hosts of the stand's brands, which the pages are
// asked with (deploy/compose/wallet/brands.sql).
var SiteBrandHosts = []string{"brand-a.localhost", "brand-b.localhost"}

// Site is the server of the site in a run. Started is when its process
// started: the report gives the site's age when the load started.
type Site struct {
	Child      *Child
	Log        string
	MetricsURL string
	Started    time.Time
}

// siteEnv is the environment of the site's server: its addresses, on every
// interface so that web-proxy and Prometheus reach it from their
// containers; BFF; and the demo top-up, which a run's BFF has in its dev
// profile. NODE_ENV=production makes React render with its production
// build, as `pnpm --dir web/site start` does, so a run measures the build a
// real site runs. Nothing else of the harness's environment reaches it: it
// has no secret to know.
func siteEnv(cfg Config, bffURL string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"NODE_ENV=production",
		"SITE_HTTP_ADDR=" + cfg.SiteAddr,
		"SITE_ADMIN_ADDR=" + cfg.SiteAdminAddr,
		"SITE_BFF_URL=" + bffURL,
		"SITE_DEMO_DEPOSITS=true",
		"SITE_SHUTDOWN_TIMEOUT=" + ServiceShutdown.String(),
	}
}

// StartSite starts the site, which the build of `make load` and `make e2e`
// made, and waits for its first catalog.
func StartSite(ctx context.Context, cfg Config, client *http.Client, base, bffURL string, logger *log.Logger) (*Site, error) {
	adminURL, err := LocalURL(cfg.SiteAdminAddr)
	if err != nil {
		return nil, err
	}
	if harness.Answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, fmt.Errorf("something already answers at %s: stop the site running there", adminURL)
	}
	s := &Site{Log: base + "-site.log", MetricsURL: adminURL + "/metrics"}
	args := []string{"--max-old-space-size=" + strconv.Itoa(siteHeapLimitMiB), cfg.SitePath}
	s.Started = time.Now()
	if s.Child, err = StartChild(s.Log, StopGrace, cfg.OwnGroups, siteEnv(cfg, bffURL), cfg.NodePath, args...); err != nil {
		return nil, err
	}
	if err := WaitReady(ctx, client, s.Child, measure.SiteProcess, adminURL+"/healthz", siteStartTimeout); err != nil {
		s.Child.Halt()
		return nil, fmt.Errorf("%w; its log is %s", err, s.Log)
	}
	logger.Printf("the site is up on %s and %s, its log is %s", cfg.SiteAddr, cfg.SiteAdminAddr, s.Log)
	return s, nil
}
