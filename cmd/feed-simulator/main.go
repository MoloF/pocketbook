// Command feed-simulator runs feed-simulator.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/caarlos0/env/v11"

	"github.com/MoloF/pocketbook/internal/feedsim"
	"github.com/MoloF/pocketbook/pkg/obs"
)

func main() {
	if err := run(); err != nil {
		// Telemetry may be what failed to start, so the last line is written
		// by a logger of its own, in the same JSON format on stdout.
		obs.NewLogger(os.Stdout).Error("feed-simulator failed", "error", err.Error())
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

	return feedsim.Run(ctx, cfg)
}

// configFromEnv reads the configuration from environ, a list of KEY=value
// strings as os.Environ returns it, and checks its rules. The variables and
// their defaults are the tags of feedsim.Config. Nothing but environ is
// read: the environment of the process counts only when it is what the
// caller passes.
func configFromEnv(environ []string) (feedsim.Config, error) {
	// The library reads the environment of the process when Environment is
	// nil. env.ToMap never returns nil, not even for an empty environ, so the
	// map below always replaces that environment.
	options := env.Options{Environment: env.ToMap(environ)}

	var cfg feedsim.Config
	if err := env.ParseWithOptions(&cfg, options); err != nil {
		return feedsim.Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return feedsim.Config{}, err
	}
	return cfg, nil
}
