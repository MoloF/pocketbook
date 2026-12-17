package chain

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// WaitReady returns nil once the process answers its /healthz with 200.
// name is what it is called in an error: line-service answers 503 until it
// has read its line back, so it is given more time than the others.
func WaitReady(ctx context.Context, client *http.Client, started *Child, name, healthzURL string, limit time.Duration) error {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()

	for {
		if harness.Answers(ctx, client, healthzURL) == nil {
			return nil
		}
		select {
		case <-retry.C:
		case <-started.Exited():
			return fmt.Errorf("%s exited before it answered /healthz: %s", name, started.Ending())
		case <-deadline.C:
			return fmt.Errorf("%s did not answer /healthz within %s", name, limit)
		case <-ctx.Done():
			return fmt.Errorf("interrupted while %s was starting", name)
		}
	}
}

// LocalURL returns the URL at which the harness reaches a service that
// listens on listenAddr.
func LocalURL(listenAddr string) (string, error) {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("service address %q: %w", listenAddr, err)
	}
	// A service on every interface is reached through loopback, by number:
	// the name localhost may resolve to IPv6 first.
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}
