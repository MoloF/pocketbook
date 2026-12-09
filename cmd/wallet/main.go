// Command wallet runs wallet-service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/app"
)

func main() {
	if err := run(); err != nil {
		// Telemetry may be what failed to start, so the last line is written
		// by a logger of its own, in the same JSON format on stdout.
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("wallet-service failed", "error", err.Error())
		os.Exit(1)
	}
}

func run() error {
	cfg, err := configFromEnv(os.Getenv)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return app.Run(ctx, cfg)
}

// configFromEnv reads the configuration from environment variables. A
// variable that is unset or empty keeps its default; the defaults are the
// values of .env.example, so the service starts next to the local stand with
// no environment at all.
func configFromEnv(getenv func(string) string) (app.Config, error) {
	cfg := app.Config{
		HTTPAddr:        "127.0.0.1:8081",
		TracesEndpoint:  "http://localhost:4318/v1/traces",
		ShutdownTimeout: 10 * time.Second,
	}

	if value := getenv("WALLET_HTTP_ADDR"); value != "" {
		cfg.HTTPAddr = value
	}
	if value := getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"); value != "" {
		cfg.TracesEndpoint = value
	}
	if value := getenv("WALLET_SHUTDOWN_TIMEOUT"); value != "" {
		timeout, err := time.ParseDuration(value)
		if err != nil {
			return app.Config{}, fmt.Errorf("WALLET_SHUTDOWN_TIMEOUT: %w", err)
		}
		if timeout <= 0 {
			return app.Config{}, errors.New("WALLET_SHUTDOWN_TIMEOUT: must be positive")
		}
		cfg.ShutdownTimeout = timeout
	}

	return cfg, nil
}
