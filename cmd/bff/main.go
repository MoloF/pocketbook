// Command bff runs BFF, the REST entry of the clients.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/caarlos0/env/v11"

	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/pkg/obs"
)

func main() {
	if err := run(); err != nil {
		// Telemetry may be what failed to start, so the last line is written
		// by a logger of its own, in the same JSON format on stdout.
		obs.NewLogger(os.Stdout).Error("bff failed", "error", err.Error())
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

	return bff.Run(ctx, cfg)
}

// configFromEnv reads the configuration from environ, a list of KEY=value
// strings as os.Environ returns it, and checks its rules. Nothing but
// environ is read.
func configFromEnv(environ []string) (bff.Config, error) {
	options := env.Options{Environment: env.ToMap(environ)}

	var cfg bff.Config
	if err := env.ParseWithOptions(&cfg, options); err != nil {
		return bff.Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return bff.Config{}, err
	}
	return cfg, nil
}
