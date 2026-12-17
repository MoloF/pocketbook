// Package svc runs a service process: Main from the process start to its
// exit code, Serve from the open listeners to the last resource closed.
//
// Every service stops in one order: the requests and the background first,
// then the resources both worked through, the telemetry last. What a service
// runs is its own; when and in what order it stops is decided here.
//
// The package reaches no database, broker or RPC system, so every service
// may import it.
//
// Process plumbing (MEC-PACKAGES).
package svc

import (
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/caarlos0/env/v11"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// Config is the configuration of a service: a struct whose fields name their
// environment variables in env tags, with the rules a value holds beyond its
// type.
type Config interface {
	Validate() error
}

// ConfigFromEnv reads a C from environ, KEY=value pairs as os.Environ returns
// them, and checks its rules. It reads nothing else: the environment of the
// process counts only when the caller passes it. C is a struct type.
func ConfigFromEnv[C Config](environ []string) (C, error) {
	var cfg C
	// env.ToMap never returns nil, and a nil map would make the library read
	// the environment of the process.
	err := env.ParseWithOptions(&cfg, env.Options{Environment: env.ToMap(environ)})
	if err == nil {
		err = cfg.Validate()
	}
	if err != nil {
		var zero C
		return zero, err
	}
	return cfg, nil
}

// Main runs a service process and returns its exit code. It reads the
// configuration from the environment and calls run with a context that
// SIGINT and SIGTERM cancel. The code is 0 once run returns nil; otherwise
// Main writes one last line, "<name> failed" with the error, and the code
// is 1.
func Main[C Config](name string, run func(context.Context, C) error) int {
	return exitCode(os.Stdout, name, start(os.Environ(), run))
}

// start reads the configuration from environ and runs the service until it
// returns.
func start[C Config](environ []string, run func(context.Context, C) error) error {
	cfg, err := ConfigFromEnv[C](environ)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return run(ctx, cfg)
}

// exitCode writes a failed process's last line to w. The line has its own
// logger, writing the telemetry's JSON: the telemetry may be what failed to
// start.
func exitCode(w io.Writer, name string, err error) int {
	if err == nil {
		return 0
	}
	obs.NewLogger(w).Error(name+" failed", "error", err.Error())
	return 1
}
