package load

import (
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// bffIdleConnTimeout is how long the harness keeps a connection to BFF that
// no request uses. BFF holds a goroutine for every connection open to it,
// and the slope of its goroutines is judged: a connection the harness opened
// in a burst and then left idle would stay until BFF closes it after
// BFF_IDLE_TIMEOUT, a minute, and BFF's goroutines would follow the
// harness's busiest minute instead of BFF. Closed after two seconds, the
// connections follow the requests in flight.
const bffIdleConnTimeout = 2 * time.Second

// newBFFClient is the one client of the harness for the API of BFF: the
// bets, the reads, the probes, the players and the renewals of their
// tokens. It keeps a connection for every request that may run at once, so
// that the requests do not open a connection each, and closes the ones left
// idle for bffIdleConnTimeout.
func newBFFClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 2*betWorkers + noisyBurst, IdleConnTimeout: bffIdleConnTimeout},
		Timeout:   harness.HangAfter,
	}
}
