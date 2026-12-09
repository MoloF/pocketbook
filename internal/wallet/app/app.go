// Package app assembles and runs wallet-service.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// serviceName is the service.name of the spans: the name the service is
// searched by in Tempo.
const serviceName = "wallet"

// Timeouts of the HTTP server. Without them a client that stops sending its
// request or reading its response holds a connection and a goroutine for as
// long as it likes.
const (
	// readTimeout covers the whole request, headers and body.
	readTimeout = 5 * time.Second
	// writeTimeout covers the response, from the end of the request headers.
	writeTimeout = 10 * time.Second
	// idleTimeout is how long a kept-alive connection may wait for its next
	// request.
	idleTimeout = time.Minute
)

// Config is the configuration of wallet-service. cmd/wallet fills it from the
// environment by the tags: env names the variable of a field and envDefault
// the value the field gets when the variable is unset or empty. The defaults
// are the values of .env.example, so the service starts next to the local
// stand with no environment at all.
type Config struct {
	// HTTPAddr is the address /healthz and /metrics are served on.
	HTTPAddr string `env:"WALLET_HTTP_ADDR" envDefault:"127.0.0.1:8081"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"WALLET_SHUTDOWN_TIMEOUT" envDefault:"10s"`
}

// Validate checks the rules a value has to hold beyond having the type of its
// field. A broken rule is reported under the name of the environment variable.
func (c Config) Validate() error {
	// With no time to stop, every request in flight would be cut off and
	// every queued span lost the moment the service is asked to stop.
	if c.ShutdownTimeout <= 0 {
		return errors.New("WALLET_SHUTDOWN_TIMEOUT: must be positive")
	}
	return nil
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.HTTPAddr, err)
	}
	return serve(ctx, cfg, listener)
}

// serve runs the service on listener and closes it before returning. Run is
// split in two so that a test can listen on a free port and know its number.
func serve(ctx context.Context, cfg Config, listener net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:    serviceName,
		TracesEndpoint: cfg.TracesEndpoint,
	})
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	logger := telemetry.Logger

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(healthz)))
	mux.Handle("GET /metrics", telemetry.MetricsHandler())

	server := &http.Server{
		Handler:      mux,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
		// net/http reports its own errors as plain text on stderr unless it
		// is given a logger; the service has one JSON log stream.
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	// serveErr is written by the goroutine below and read only after served
	// is closed.
	var serveErr error
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveErr = server.Serve(listener)
	}()
	logger.Info("wallet-service started", "addr", listener.Addr().String())

	select {
	case <-served:
		// Serve returns before ctx is cancelled only if it has failed.
	case <-ctx.Done():
	}
	logger.Info("wallet-service stopping")

	// ctx is already cancelled, so the shutdown runs on a deadline of its
	// own, shared by the HTTP server and the telemetry.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// The deadline passed with requests still in flight. Their
		// connections are closed so that nothing outlives the service.
		_ = server.Close()
	}
	<-served

	// Spans that could not be exported in time are lost. That is reported
	// but is not a failure of the service: it has stopped as asked.
	if err := stopTelemetry(shutdownCtx); err != nil {
		logger.Warn("spans not exported before shutdown", "error", err.Error())
	}

	// Serve returns http.ErrServerClosed when it is stopped by Shutdown.
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serveErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop http server: %w", shutdownErr)
	}
	return nil
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}
