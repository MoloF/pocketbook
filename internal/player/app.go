// Package player is player-service (MEC-PII): the one place that keeps the
// personal data of the players, and only encrypted. It serves PlayerService
// to BFF over gRPC — registration, the profile, the limits, the stub of KYC
// and the erasure — and writes PlayerUpdated, without personal data, through
// the outbox to player.events, where wallet-service keeps its projection. It
// calls no service and reads no topic.
package player

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// serviceName is the service.name of the spans.
const serviceName = "player"

// Timeouts of the HTTP server of /healthz and /metrics. Without them a
// client that stops sending its request or reading its response holds a
// connection and a goroutine for as long as it likes.
const (
	readTimeout  = 5 * time.Second
	writeTimeout = 10 * time.Second
	idleTimeout  = time.Minute
)

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add poolCloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	var listenConfig net.ListenConfig
	admin, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.AdminAddr, err)
	}
	grpcListener, err := listenConfig.Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		_ = admin.Close()
		return fmt.Errorf("listen on %q: %w", cfg.GRPCAddr, err)
	}
	return serve(ctx, cfg, admin, grpcListener)
}

// serve runs the service on the two listeners and closes them before
// returning. Run is split in two so that a test can listen on free ports and
// know their numbers.
func serve(ctx context.Context, cfg Config, admin, grpcListener net.Listener) error {
	closeListeners := func() {
		_ = admin.Close()
		_ = grpcListener.Close()
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		closeListeners()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	logger := telemetry.Logger
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := stopTelemetry(stopCtx); err != nil {
			logger.Warn("spans not exported before shutdown", "error", err.Error())
		}
	}()

	p, err := open(ctx, cfg, telemetry)
	if err != nil {
		closeListeners()
		return err
	}

	// The background has a context of its own: it also has to stop when a
	// server fails and ctx is never cancelled.
	backgroundCtx, stopBackground := context.WithCancel(ctx)
	backgroundDone := p.startBackground(backgroundCtx)

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The service keeps nothing in memory it could lose or still have
		// to read: it is ready as long as it runs.
		w.WriteHeader(http.StatusOK)
	})))
	mux.Handle("GET /metrics", telemetry.MetricsHandler())
	server := &http.Server{
		Handler:      mux,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
		ErrorLog:     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	var serveErr, grpcErr error
	served, grpcServed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(served)
		serveErr = server.Serve(admin)
	}()
	go func() {
		defer close(grpcServed)
		grpcErr = serveGRPC(p.grpc, grpcListener)
	}()
	logger.Info("player-service started", "admin_addr", admin.Addr().String(), "grpc_addr", grpcListener.Addr().String())

	select {
	case <-ctx.Done():
	case <-served:
		// Serve returns before ctx is cancelled only if it has failed.
	case <-grpcServed:
	}
	logger.Info("player-service stopping")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// What was started last stops first: the calls, then the relay, then
	// the pool they work through.
	grpcStopped := stopGRPC(shutdownCtx, p.grpc, p.health)
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	<-served
	<-grpcServed

	stopBackground()
	<-backgroundDone
	p.close()

	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve http: %w", serveErr)
	}
	if grpcErr != nil {
		return fmt.Errorf("serve grpc: %w", grpcErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop http server: %w", shutdownErr)
	}
	if !grpcStopped {
		return errors.New("stop grpc server: calls still in flight at the deadline")
	}
	return nil
}

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	pool     *pgxpool.Pool
	producer *kafkax.Producer
	relay    *outbox.Relay
	grpc     *grpc.Server
	health   *health.Server
	logger   *slog.Logger
}

// open derives the keys, connects the service to its database, checks that
// the table of the outbox is in its schema, and prepares the relay and the
// API, with the metrics on /metrics and a watchdog over the loops of the
// relay. Nothing runs yet. On an error nothing is left open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close()
			p = nil
		}
	}()

	keys, err := pii.NewKeys([]byte(cfg.MasterKey), []byte(cfg.BlindIndexKey))
	if err != nil {
		return p, err
	}
	if p.pool, err = openPool(ctx, cfg.PostgresDSN, cfg.PostgresPoolMaxConns); err != nil {
		return p, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := outbox.Check(checkCtx, p.pool); err != nil {
		return p, err
	}

	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers}); err != nil {
		return p, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.pool, p.producer, logger, watchdog); err != nil {
		return p, err
	}
	service := NewService(p.pool, keys, cfg.topicOrStand(), cfg.Currencies, cfg.MaxInFlight)
	service.signupTTL = cfg.SignupTTL
	p.grpc, p.health = NewGRPCServer(service, logger, telemetry.Tracer(), cfg.GRPCDefaultTimeout, cfg.GRPCMaxConcurrentStreams, cfg.GRPCMaxMessageBytes)

	metrics := slices.Concat(
		poolMetrics(p.pool),
		p.relay.Collectors(),
		watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// startBackground starts the relay in a goroutine of its own, and returns a
// channel that is closed when it has returned after ctx is cancelled.
func (p *parts) startBackground(ctx context.Context) <-chan struct{} {
	var group sync.WaitGroup
	group.Go(func() { p.relay.Run(ctx) })
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	return done
}

// close closes what open opened, the producer and the pool; what was never
// opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.pool != nil && !closePool(p.pool) {
		p.logger.Warn("PostgreSQL connections not closed before shutdown", "pool", poolName, "waited", poolCloseTimeout.String())
	}
}
