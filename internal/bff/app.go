// Package bff is BFF, the one entry of the clients: REST, the tokens of
// Keycloak and the rights of their roles, the limit of requests, the
// catalog from Redis, the calls of wallet-service and the tickets of
// realtime-service, and the profile in player-service with the removal of
// the user of an erased player from the realm (MEC-BFF). It knows no Kafka,
// no business rule and no balance of its own (RULE-BFF-NO-KAFKA).
package bff

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"google.golang.org/grpc"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// serviceName is the service.name of the spans.
const serviceName = "bff"

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	var listenConfig net.ListenConfig
	apiListener, err := listenConfig.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", cfg.HTTPAddr, err)
	}
	adminListener, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		_ = apiListener.Close()
		return fmt.Errorf("listen on %q: %w", cfg.AdminAddr, err)
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		_ = apiListener.Close()
		_ = adminListener.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	serveErr := Serve(ctx, cfg, telemetry, apiListener, adminListener)

	stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := stopTelemetry(stopCtx); err != nil {
		telemetry.Logger.Warn("spans not exported before shutdown", "error", err.Error())
	}
	return serveErr
}

// Serve runs BFF on the two listeners with the telemetry it is given, until
// ctx is cancelled, then stops within cfg.ShutdownTimeout and closes the
// listeners. The API is served on api; /healthz and /metrics on admin.
//
// Run is split so that a test can assemble BFF with telemetry of its own:
// e2e/ puts BFF and wallet-service in one trace this way.
func Serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, api, admin net.Listener) error {
	p, err := open(ctx, cfg, telemetry)
	if err != nil {
		_ = api.Close()
		_ = admin.Close()
		return err
	}
	defer p.close()
	return p.serve(ctx, cfg, telemetry, api, admin)
}

// parts are the pieces of BFF that run between its start and its stop.
type parts struct {
	api      *api
	keys     *keySet
	conn     *grpc.ClientConn
	player   *grpc.ClientConn
	realm    *realmAdmin
	redis    *redis.Client
	watchdog *obs.Watchdog
	logger   *slog.Logger
}

// open reads the keys of the realm and prepares everything else, with the
// metrics on /metrics and a watchdog over the requests and over the loop of
// the keys. A realm whose keys cannot be read stops the start: without them
// every request would get 401. On an error nothing is left open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close()
			p = nil
		}
	}()
	if err := cfg.Validate(); err != nil {
		return p, err
	}
	tickets, err := ticket.NewSigner([]byte(cfg.TicketKey))
	if err != nil {
		return p, fmt.Errorf("REALTIME_TICKET_KEY: %w", err)
	}
	if p.watchdog, err = obs.NewWatchdog(logger, obs.DefaultWatchdogConfig()); err != nil {
		return p, err
	}
	p.keys = newKeySet(cfg.JWKSURL, cfg.JWKSTimeout)
	if err := p.keys.Refresh(ctx); err != nil {
		return p, err
	}
	if p.conn, err = newGRPCClient(cfg.WalletAddr, cfg.WalletTimeout, telemetry.Tracer()); err != nil {
		return p, fmt.Errorf("BFF_WALLET_GRPC_ADDR: %w", err)
	}
	if p.player, err = newGRPCClient(cfg.PlayerAddr, cfg.PlayerTimeout, telemetry.Tracer()); err != nil {
		return p, fmt.Errorf("BFF_PLAYER_GRPC_ADDR: %w", err)
	}
	p.realm = newRealmAdmin(cfg)
	p.redis = newRedisClient(cfg)
	p.api = newAPI(cfg, walletv1.NewWalletServiceClient(p.conn), playerv1.NewPlayerServiceClient(p.player), p.realm, p.redis, p.keys, tickets, time.Now, logger, p.watchdog)

	metrics := slices.Concat(
		p.api.collectors(),
		p.keys.collectors(),
		redisPoolMetrics(p.redis, cfg.RedisPoolSize),
		p.watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// newRedisClient returns the client of the shared Redis as the user of
// BFF.
func newRedisClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Username: cfg.RedisUser,
		Password: cfg.RedisPassword,
		// The pool is the share of BFF in the connections of the shared
		// Redis, a hard limit: no connection is opened beyond it.
		PoolSize:       cfg.RedisPoolSize,
		MaxActiveConns: cfg.RedisPoolSize,
		// go-redis keeps a second pool for pipelines, ten connections by
		// default, outside MaxActiveConns; the limit of requests runs in a
		// pipeline. Without it pipelines run on the pool above, and the
		// share of BFF stays what is counted against maxclients.
		PipelinePoolSize: -1,
		// A use of Redis has RedisTimeout in all, and waits for a
		// connection half of it. Only a wait that ends on this timer counts
		// in PoolStats().Timeouts, and so in the metric the soak judges: a
		// wait as long as the deadline of the command would end on the
		// deadline, uncounted.
		PoolTimeout:  cfg.RedisTimeout / 2,
		DialTimeout:  cfg.RedisTimeout,
		ReadTimeout:  cfg.RedisTimeout,
		WriteTimeout: cfg.RedisTimeout,
		// One attempt: a request has RedisTimeout for Redis in all, and
		// while Redis is away go-redis probes it by itself.
		DialerRetries: 1,
		// The deadline of a request ends its commands too.
		ContextTimeoutEnabled: true,
		// A request is not held up by retries: the limit lets it through,
		// the catalog answers 503 and the client asks again.
		MaxRetries: -1,
		// Commands the ACL user of BFF has no right to, and no use for:
		// CLIENT SETINFO and CLIENT MAINT_NOTIFICATIONS.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

// redisPoolMetrics are the metrics of the pool of Redis, read at every
// scrape: the share of the pool in use is the first divided by the second,
// and the third counts the requests that found no connection in time.
func redisPoolMetrics(client *redis.Client, size int) []prometheus.Collector {
	return []prometheus.Collector{
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bff_redis_pool_in_use_connections",
			Help: "Connections of the pool of Redis that are in use at the moment.",
		}, func() float64 {
			stats := client.PoolStats()
			return float64(stats.TotalConns - stats.IdleConns)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bff_redis_pool_max_connections",
			Help: "Size of the pool of Redis: the most connections it opens.",
		}, func() float64 { return float64(size) }),
		// A request that waited for a connection until the timeout of the
		// pool got none: the limit let it through uncounted, or the catalog
		// answered 503.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "bff_redis_pool_timeouts_total",
			Help: "Times a request waited for a connection of the pool of Redis until its timeout and got none.",
		}, func() float64 { return float64(client.PoolStats().Timeouts) }),
	}
}

// serve runs the two servers and the loop of the keys until ctx is
// cancelled, then stops them within cfg.ShutdownTimeout.
func (p *parts) serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, apiListener, adminListener net.Listener) error {
	logger := p.logger
	errorLog := slog.NewLogLogger(logger.Handler(), slog.LevelWarn)
	apiServer := &http.Server{
		Handler:           p.api.routes(telemetry),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	adminMux := http.NewServeMux()
	adminMux.Handle("GET /healthz", telemetry.Middleware("GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The keys were read at the start, and BFF keeps nothing else it
		// could lose: it is ready as long as it runs.
		w.WriteHeader(http.StatusOK)
	})))
	adminMux.Handle("GET /metrics", telemetry.MetricsHandler())
	adminServer := &http.Server{
		Handler:           adminMux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}

	keysCtx, stopKeys := context.WithCancel(ctx)
	keysDone := make(chan struct{})
	go func() {
		defer close(keysDone)
		p.keys.Run(keysCtx, cfg.JWKSRefreshInterval, logger, p.watchdog)
	}()

	var apiErr, adminErr error
	apiServed, adminServed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(apiServed)
		apiErr = apiServer.Serve(apiListener)
	}()
	go func() {
		defer close(adminServed)
		adminErr = adminServer.Serve(adminListener)
	}()
	logger.Info("bff started", "addr", apiListener.Addr().String(), "admin_addr", adminListener.Addr().String(), "profile", cfg.Profile)

	select {
	case <-ctx.Done():
	case <-apiServed:
	case <-adminServed:
	}
	logger.Info("bff stopping")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	apiShutdown := apiServer.Shutdown(shutdownCtx)
	if apiShutdown != nil {
		_ = apiServer.Close()
	}
	adminShutdown := adminServer.Shutdown(shutdownCtx)
	if adminShutdown != nil {
		_ = adminServer.Close()
	}
	<-apiServed
	<-adminServed
	stopKeys()
	<-keysDone

	for _, err := range []error{apiErr, adminErr} {
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve http: %w", err)
		}
	}
	if err := errors.Join(apiShutdown, adminShutdown); err != nil {
		return fmt.Errorf("stop http server: %w", err)
	}
	return nil
}

// close closes what open opened; what was never opened is skipped.
func (p *parts) close() {
	if p.conn != nil {
		if err := p.conn.Close(); err != nil {
			p.logger.Warn("the connection to wallet-service not closed", "error", err.Error())
		}
	}
	if p.player != nil {
		if err := p.player.Close(); err != nil {
			p.logger.Warn("the connection to player-service not closed", "error", err.Error())
		}
	}
	if p.realm != nil {
		p.realm.close()
	}
	if p.redis != nil {
		if err := p.redis.Close(); err != nil {
			p.logger.Warn("the connections to Redis not closed", "error", err.Error())
		}
	}
}
