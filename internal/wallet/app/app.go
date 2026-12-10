// Package app assembles and runs wallet-service.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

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
// are the values of .env.example.
//
// One field has no default: the connection string holds a password, and a
// password is not written in the code, not even the one of the local stand.
// Without that variable the service does not start.
type Config struct {
	// HTTPAddr is the address /healthz and /metrics are served on.
	HTTPAddr string `env:"WALLET_HTTP_ADDR" envDefault:"127.0.0.1:8081"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"WALLET_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// PostgresDSN is the connection string of the service: a URL or the
	// key=value form, under the role that owns the schemas of the service,
	// to its alias of PgBouncer. The value never reaches a log line, a span
	// or an error.
	PostgresDSN string `env:"WALLET_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is the most connections the pool of the service
	// opens: its share of the clients PgBouncer lets in under its alias.
	PostgresPoolMaxConns int32 `env:"WALLET_POSTGRES_POOL_MAX_CONNS" envDefault:"10"`
	// ReconcileInterval is how often the invariants of the ledger are
	// checked.
	ReconcileInterval time.Duration `env:"WALLET_RECONCILE_INTERVAL" envDefault:"1m"`
	// ReconcileTimeout is how long one such check may take before it is
	// given up.
	ReconcileTimeout time.Duration `env:"WALLET_RECONCILE_TIMEOUT" envDefault:"30s"`
}

// Validate checks the rules a value has to hold beyond having the type of its
// field. A broken rule is reported under the name of the environment variable.
func (c Config) Validate() error {
	// With no time to stop, every request in flight would be cut off and
	// every queued span lost the moment the service is asked to stop.
	if c.ShutdownTimeout <= 0 {
		return errors.New("WALLET_SHUTDOWN_TIMEOUT: must be positive")
	}
	// A ticker cannot be made of such an interval, and a check with no time
	// to run would fail every time: the ledger would never be checked.
	if c.ReconcileInterval <= 0 {
		return errors.New("WALLET_RECONCILE_INTERVAL: must be positive")
	}
	if c.ReconcileTimeout <= 0 {
		return errors.New("WALLET_RECONCILE_TIMEOUT: must be positive")
	}
	// The driver would take a size of zero or less for "not set" and pick
	// one of its own, unrelated to the limits of PgBouncer.
	if c.PostgresPoolMaxConns <= 0 {
		return errors.New("WALLET_POSTGRES_POOL_MAX_CONNS: must be positive")
	}
	return nil
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add poolCloseTimeout to that.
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

	pool, checks, err := openLedger(ctx, cfg, telemetry)
	if err != nil {
		_ = listener.Close()
		// No request was traced: there is nothing to export, only the
		// exporter to stop.
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stopCtx)
		return err
	}

	// The loop has a context of its own: it also has to stop when the HTTP
	// server fails and ctx is never cancelled.
	checksCtx, stopChecks := context.WithCancel(ctx)
	checksDone := make(chan struct{})
	go func() {
		defer close(checksDone)
		checks.run(checksCtx)
	}()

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

	// What was started last stops first: the requests, then the loop, then
	// the pool they both read through.
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// The deadline passed with requests still in flight. Their
		// connections are closed so that nothing outlives the service.
		_ = server.Close()
	}
	<-served

	// A check in flight is cancelled with its query and returns at once.
	// The pool closes only after it: every connection has to be back.
	stopChecks()
	<-checksDone
	if !closePool(pool) {
		logger.Warn("PostgreSQL connections not closed before shutdown", "waited", poolCloseTimeout.String())
	}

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

// openLedger connects the service to its database and prepares the checks of
// the ledger that run on it, with their metrics on /metrics and a watchdog
// over every check. On an error nothing is left open.
func openLedger(ctx context.Context, cfg Config, telemetry *obs.Telemetry) (*pgxpool.Pool, *reconciler, error) {
	pool, err := openPool(ctx, cfg.PostgresDSN, cfg.PostgresPoolMaxConns)
	if err != nil {
		return nil, nil, err
	}
	watchdog, err := obs.NewWatchdog(telemetry.Logger, obs.DefaultWatchdogConfig())
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	checks := newReconciler(pool, cfg.ReconcileInterval, cfg.ReconcileTimeout, telemetry.Logger, watchdog)
	metrics := slices.Concat(checks.metrics(), poolMetrics(pool), watchdog.Collectors())
	if err := telemetry.Register(metrics...); err != nil {
		pool.Close()
		return nil, nil, err
	}
	return pool, checks, nil
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}
