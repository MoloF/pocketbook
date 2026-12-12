// Command settlement runs settlement-service, which settles the accepted
// bets by the results of the feed.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/caarlos0/env/v11"

	"github.com/MoloF/pocketbook/internal/settlement"
	"github.com/MoloF/pocketbook/pkg/obs"
)

func main() {
	if err := run(); err != nil {
		// Telemetry may be what failed to start, so the last line is written
		// by a logger of its own, in the same JSON format on stdout.
		obs.NewLogger(os.Stdout).Error("settlement-service failed", "error", err.Error())
		os.Exit(1)
	}
}

func run() error {
	cfg, err := configFromEnv(os.Environ())
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return settlement.Run(ctx, cfg)
}

// configFromEnv reads the configuration from environ, a list of KEY=value
// strings as os.Environ returns it, and checks its rules. Nothing but
// environ is read.
func configFromEnv(environ []string) (settlement.Config, error) {
	options := env.Options{Environment: env.ToMap(environ)}

	var cfg settlement.Config
	if err := env.ParseWithOptions(&cfg, options); err != nil {
		return settlement.Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return settlement.Config{}, err
	}
	return cfg, nil
}
