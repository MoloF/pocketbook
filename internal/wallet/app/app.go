// Package app assembles and runs wallet-service.
package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the service.name of the spans: the name the service is
// searched by in Tempo.
const serviceName = "wallet"

// Config is the configuration of wallet-service. cmd/wallet fills it from the
// environment by the tags: env names the variable of a field and envDefault
// the value the field gets when the variable is unset or empty. The defaults
// are the values of .env.example.
//
// Two fields have no default: the connection strings hold a password, and a
// password is not written in the code, not even the one of the local stand.
// Without either variable the service does not start.
type Config struct {
	// HTTPAddr is the address /healthz and /metrics are served on.
	HTTPAddr string `env:"WALLET_HTTP_ADDR" envDefault:"127.0.0.1:8081"`
	// GRPCAddr is the address the gRPC API, WalletService, is served on,
	// with the gRPC health service beside it.
	GRPCAddr string `env:"WALLET_GRPC_ADDR" envDefault:"127.0.0.1:9081"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"WALLET_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// PostgresDSN is the connection string of the requests: a URL or the
	// key=value form, under the role that owns the schemas of the service,
	// to its alias of PgBouncer. The value never reaches a log line, a span
	// or an error.
	PostgresDSN string `env:"WALLET_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is the most connections the pool of the requests
	// opens: its share of the clients PgBouncer lets in under its alias.
	PostgresPoolMaxConns int32 `env:"WALLET_POSTGRES_POOL_MAX_CONNS" envDefault:"10"`
	// WorkerPostgresDSN is the connection string of the background work:
	// the relay of the outbox, the check of the ledger, the handlers of
	// player.events and the cleanup of the idempotency keys. It leads to an
	// alias of PgBouncer of its own, so the background cannot take the
	// connections bets are placed with (DEC-100110). Kept like PostgresDSN.
	WorkerPostgresDSN string `env:"WALLET_WORKER_POSTGRES_DSN,notEmpty"`
	// WorkerPostgresPoolMaxConns is the most connections the pool of the
	// background opens.
	WorkerPostgresPoolMaxConns int32 `env:"WALLET_WORKER_POSTGRES_POOL_MAX_CONNS" envDefault:"4"`
	// SettlementPostgresDSN is the connection string of the handlers of
	// settlement.events, which apply the settlements of settlement-service.
	// It leads to an alias of PgBouncer of its own, so a burst of
	// settlements after a large match takes neither the connections of the
	// requests nor those of the relay and the checks (DEC-100137). Kept like
	// PostgresDSN.
	SettlementPostgresDSN string `env:"WALLET_SETTLEMENT_POSTGRES_DSN,notEmpty"`
	// SettlementPostgresPoolMaxConns is the most connections the pool of the
	// settlements opens. One connection fewer is the most handlers of
	// settlement.events that work on the database at once
	// (settlementHandlers).
	SettlementPostgresPoolMaxConns int32 `env:"WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS" envDefault:"4"`
	// ReconcileInterval is how often the invariants of the ledger are
	// checked.
	ReconcileInterval time.Duration `env:"WALLET_RECONCILE_INTERVAL" envDefault:"1m"`
	// ReconcileTimeout is how long one such check may take before it is
	// given up.
	ReconcileTimeout time.Duration `env:"WALLET_RECONCILE_TIMEOUT" envDefault:"30s"`
	// KafkaBrokers are the addresses the clients of Kafka first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"WALLET_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// Currencies are the currencies the service takes, separated by commas;
	// a request in another one is refused.
	Currencies []string `env:"WALLET_CURRENCIES" envDefault:"USD,EUR,USDT"`
	// StakeMin and StakeMax bound a stake, as decimal numbers: the same
	// numbers in every currency.
	StakeMin string `env:"WALLET_STAKE_MIN" envDefault:"1"`
	StakeMax string `env:"WALLET_STAKE_MAX" envDefault:"1000"`
	// LineStaleAfter is how far behind the copy of the line may be before
	// the bets on a selection are refused with LINE_STALE.
	LineStaleAfter time.Duration `env:"WALLET_LINE_STALE_AFTER" envDefault:"5s"`
	// IdempotencyWait is how long PlaceBet waits for another request with
	// the same key before it answers ABORTED.
	IdempotencyWait time.Duration `env:"WALLET_IDEMPOTENCY_WAIT" envDefault:"100ms"`
	// IdempotencyTTL is how long the key of a PlaceBet is kept.
	IdempotencyTTL time.Duration `env:"WALLET_IDEMPOTENCY_TTL" envDefault:"24h"`
	// GRPCDefaultTimeout is the deadline of a gRPC call whose caller set
	// none: no call waits for ever.
	GRPCDefaultTimeout time.Duration `env:"WALLET_GRPC_DEFAULT_TIMEOUT" envDefault:"5s"`
	// GRPCMaxConcurrentStreams is the most calls the gRPC server handles at
	// once on one connection; a call above it waits at its client, within
	// its deadline. Without it the server takes every call a client opens.
	GRPCMaxConcurrentStreams uint32 `env:"WALLET_GRPC_MAX_CONCURRENT_STREAMS" envDefault:"64"`

	// topics are the topics of the stand when the zero value; a test puts
	// topics of its own here. No variable sets them.
	topics topics
	// keyCleanup is the interval of the cleanup of the idempotency keys,
	// keyCleanupInterval when zero; a test that waits for the cleanup sets
	// a short one. No variable sets it.
	keyCleanup time.Duration
}

// keyCleanupEvery is the interval of the cleanup of the idempotency keys.
func (c Config) keyCleanupEvery() time.Duration {
	if c.keyCleanup > 0 {
		return c.keyCleanup
	}
	return keyCleanupInterval
}

// topics are the Kafka topics the service reads and writes, and the
// consumer groups of player.events and settlement.events.
type topics struct {
	bets, wallet, line, players, playersGroup, settlements, settlementsGroup string
}

// standTopics are the topics of MEC-KAFKA.
func standTopics() topics {
	defaults := betting.DefaultTopics()
	return topics{
		bets:             defaults.Bets,
		wallet:           defaults.Wallet,
		line:             "line.odds",
		players:          "player.events",
		playersGroup:     "wallet-player",
		settlements:      "settlement.events",
		settlementsGroup: betting.InboxSettlements,
	}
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
	if c.WorkerPostgresPoolMaxConns <= 0 {
		return errors.New("WALLET_WORKER_POSTGRES_POOL_MAX_CONNS: must be positive")
	}
	// One connection for a handler and one kept free (settlementHandlers).
	if c.SettlementPostgresPoolMaxConns < 2 {
		return errors.New("WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be at least 2")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("WALLET_KAFKA_BROKERS: at least one address is needed")
	}
	if c.LineStaleAfter <= 0 {
		return errors.New("WALLET_LINE_STALE_AFTER: must be positive")
	}
	if c.GRPCDefaultTimeout <= 0 {
		return errors.New("WALLET_GRPC_DEFAULT_TIMEOUT: must be positive")
	}
	// grpc-go takes zero for "no limit".
	if c.GRPCMaxConcurrentStreams == 0 {
		return errors.New("WALLET_GRPC_MAX_CONCURRENT_STREAMS: must be positive")
	}
	_, err := c.betting()
	return err
}

// betting returns the configuration of the bets, with each broken rule under
// the name of its variable.
func (c Config) betting() (betting.Config, error) {
	stakeMin, err := money.Parse(c.StakeMin)
	if err != nil {
		return betting.Config{}, fmt.Errorf("WALLET_STAKE_MIN: %w", err)
	}
	stakeMax, err := money.Parse(c.StakeMax)
	if err != nil {
		return betting.Config{}, fmt.Errorf("WALLET_STAKE_MAX: %w", err)
	}
	cfg := betting.Config{
		Currencies: c.Currencies,
		StakeMin:   stakeMin,
		StakeMax:   stakeMax,
		Topics:     betting.Topics{Bets: c.topicsOrStand().bets, Wallet: c.topicsOrStand().wallet},
	}
	cfg.Keys.TTL, cfg.Keys.Wait = c.IdempotencyTTL, c.IdempotencyWait
	if err := cfg.Validate(); err != nil {
		return betting.Config{}, fmt.Errorf("WALLET_CURRENCIES, WALLET_STAKE_MIN, WALLET_STAKE_MAX, WALLET_IDEMPOTENCY_TTL or WALLET_IDEMPOTENCY_WAIT: %w", err)
	}
	return cfg, nil
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add pgpool.CloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	listeners, err := svc.Listen(ctx, cfg.HTTPAddr, cfg.GRPCAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0], listeners[1])
}

// serve runs the service on the two listeners and closes them before
// returning. Run is split in two so that a test can listen on free ports and
// know their numbers.
func serve(ctx context.Context, cfg Config, httpListener, grpcListener net.Listener) error {
	closeListeners := func() {
		_ = httpListener.Close()
		_ = grpcListener.Close()
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:    serviceName,
		TracesEndpoint: cfg.TracesEndpoint,
	})
	if err != nil {
		closeListeners()
		return fmt.Errorf("set up telemetry: %w", err)
	}

	parts, err := open(ctx, cfg, telemetry, grpcListener)
	if err != nil {
		closeListeners()
		// No request was traced: there is nothing to export, only the
		// exporter to stop.
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stopCtx)
		return err
	}
	// The calls stop first, then the background, then the pools they read
	// through: a piece of work in flight is cancelled with its query, and
	// every connection is back before its pool closes.
	return svc.Serve(ctx, svc.Process{
		Name:            "wallet-service",
		StartAttrs:      []any{"addr", httpListener.Addr().String(), "grpc_addr", grpcListener.Addr().String()},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           httpListener,
		Servers:         []svc.Server{parts.grpc},
		Background:      parts.run,
		Close:           func(context.Context) { parts.close(telemetry.Logger) },
	})
}
