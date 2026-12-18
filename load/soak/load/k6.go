package load

import (
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// The variables that name the users k6 signs in and the brand they belong
// to.
const (
	CatalogUsersVariable = "CATALOG_USERS"
	CatalogBrandVariable = "CATALOG_BRAND"
	// catalogRequestsPerUserSec is what one user of k6 keeps to: half the
	// limit of BFF.
	catalogRequestsPerUserSec = 10
)

// K6Env is k6's environment: the harness's own, less every connection
// string and both Redis passwords. k6 only sends requests to the service,
// and a secret is not handed to a process that has no use for it.
func K6Env(environ []string) []string {
	return chain.WithoutVariables(environ, chain.SecretVariables...)
}

// K6Args is the command line of k6: baseURL is the service without bets,
// BFF with them, through which k6 signs its users in. The users and their
// brand reach it in its environment. Its users repeat a sign-in and a
// renewal BFF answered 503 as the players of the harness do.
func K6Args(cfg chain.Config, p profile.Profile, baseURL, summaryPath string) []string {
	return []string{
		"run",
		// No progress bar: the output goes to a file.
		"--quiet",
		// k6 otherwise sends usage statistics to its vendor.
		"--no-usage-report",
		"--env", "BASE_URL=" + baseURL,
		"--env", "RATE=" + strconv.Itoa(p.Rate),
		"--env", "DURATION=" + time.Duration(p.Duration).String(),
		"--env", "HANG_TIMEOUT=" + harness.HangAfter.String(),
		"--env", "RETRY_TRIES=" + strconv.Itoa(retryTries),
		"--env", "RETRY_FIRST_MS=" + strconv.FormatInt(retryFirst.Milliseconds(), 10),
		"--env", "RETRY_CEILING_MS=" + strconv.FormatInt(retryCeiling.Milliseconds(), 10),
		"--env", "SUMMARY=" + summaryPath,
		cfg.ScriptPath,
	}
}

// SiteK6Args runs load/site.js at the page rate of the profile for length,
// the load's or the site's warm-up, through web-proxy at proxyURL.
func SiteK6Args(cfg chain.Config, p profile.Profile, proxyURL, summaryPath string, length time.Duration) []string {
	return []string{
		"run", "--quiet", "--no-usage-report",
		"--env", "PROXY_URL=" + proxyURL,
		"--env", "HOSTS=" + strings.Join(chain.SiteBrandHosts, ","),
		"--env", "RATE=" + strconv.Itoa(p.SiteRate),
		"--env", "DURATION=" + length.String(),
		"--env", "SUMMARY=" + summaryPath,
		filepath.Join(filepath.Dir(cfg.ScriptPath), "site.js"),
	}
}

// catalogUsers is what k6 is given to sign its users in: user:password
// pairs separated by commas, in its environment and never on its command
// line.
func catalogUsers(r *realm, ids []string) string {
	pairs := make([]string, 0, len(ids))
	for _, id := range ids {
		username, password := r.credentials(id)
		pairs = append(pairs, username+":"+password)
	}
	return strings.Join(pairs, ",")
}

// catalogUserCount is how many users k6 spreads its requests over: each of
// them stays at catalogRequestsPerUserSec, half the limit of BFF.
func catalogUserCount(rate int) int {
	return max(2, (rate+catalogRequestsPerUserSec-1)/catalogRequestsPerUserSec)
}
