package chain

import (
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

const (
	// standInFeedEnv, set to an address, makes the test binary a stand-in
	// feed-simulator serving there.
	standInFeedEnv = "SOAK_TEST_CHAIN_FEED_ADDR"
	// feedStopCodeEnv is the stand-in's exit code when asked to stop; 0
	// unless set.
	feedStopCodeEnv = "SOAK_TEST_FEED_STOP_CODE"
)

// theStand holds the Redis the feed chain's end reads the catalog from.
// TestMain sets it before the first test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: each
// child is waited for by a goroutine, so a leak is also a child not stopped.
func TestMain(m *testing.M) {
	if addr := os.Getenv(standInFeedEnv); addr != "" {
		os.Exit(standInFeed(addr))
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: "../../..",
		Redis:    true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// standInFeed answers /healthz and /metrics like feed-simulator until
// SIGTERM, then exits with the code feedStopCodeEnv names.
func standInFeed(addr string) int {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, soaktest.FeedMetricsText)
	})
	if code := soaktest.ServeUntilStopped(addr, mux, 2*time.Minute); code != 0 {
		return code
	}
	stopCode, _ := strconv.Atoi(os.Getenv(feedStopCodeEnv))
	return stopCode
}
