package bff

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/catalog"
	"github.com/MoloF/pocketbook/internal/bff/grpcclient"
	"github.com/MoloF/pocketbook/internal/bff/httpapi"
	"github.com/MoloF/pocketbook/internal/bff/ratelimit"
	"github.com/MoloF/pocketbook/internal/bff/realm"
	"github.com/MoloF/pocketbook/internal/bff/redisclient"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// parts are the pieces of BFF that run between its start and its stop.
type parts struct {
	api      *httpapi.API
	keys     *realm.Keys
	wallet   *grpc.ClientConn
	player   *grpc.ClientConn
	realm    *realm.Client
	redis    *redis.Client
	watchdog *obs.Watchdog
	logger   *slog.Logger
}

// open reads the realm's keys and prepares everything else, with the metrics
// on /metrics and a watchdog over the requests and the keys' loop. A realm
// whose keys cannot be read stops the start: without them every request
// would get 401. On an error nothing is left open.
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
	p.keys = realm.NewKeys(cfg.JWKSURL, cfg.JWKSTimeout)
	if err := p.keys.Refresh(ctx); err != nil {
		return p, err
	}
	if p.wallet, err = grpcclient.New(cfg.WalletAddr, cfg.WalletTimeout, telemetry.Tracer()); err != nil {
		return p, fmt.Errorf("BFF_WALLET_GRPC_ADDR: %w", err)
	}
	if p.player, err = grpcclient.New(cfg.PlayerAddr, cfg.PlayerTimeout, telemetry.Tracer()); err != nil {
		return p, fmt.Errorf("BFF_PLAYER_GRPC_ADDR: %w", err)
	}
	p.realm = realm.New(realmConfig(cfg))
	p.redis = redisclient.New(redisclient.Config{
		Addr: cfg.RedisAddr, User: cfg.RedisUser, Password: cfg.RedisPassword, PoolSize: cfg.RedisPoolSize, Timeout: cfg.RedisTimeout,
	})
	// The configuration is valid by now.
	trusted, _ := parseTrustedProxies(cfg.TrustedProxies)
	playerLimit := ratelimit.NewPlayers(p.redis, ratelimit.Config{PerSecond: cfg.RateLimitPerSecond, Timeout: cfg.RedisTimeout, Now: time.Now}, logger)
	addressLimit := ratelimit.NewAddresses(p.redis, ratelimit.Config{PerSecond: cfg.IPRateLimitPerSecond, Timeout: cfg.RedisTimeout, Now: time.Now}, logger)
	lockout := ratelimit.NewLockout(p.redis, cfg.RedisTimeout, cfg.SigninFailuresMax, cfg.SigninLockout, logger)
	p.api = httpapi.New(apiConfig(cfg, trusted), httpapi.Deps{
		Wallet:       walletv1.NewWalletServiceClient(p.wallet),
		Players:      playerv1.NewPlayerServiceClient(p.player),
		Realm:        p.realm,
		Keys:         p.keys,
		Catalog:      catalog.NewReader(p.redis, cfg.RedisTimeout),
		PlayerLimit:  playerLimit,
		AddressLimit: addressLimit,
		Lockout:      lockout,
		Tickets:      tickets,
		Now:          time.Now,
		Logger:       logger,
		Watchdog:     p.watchdog,
	})

	return p, telemetry.Register(slices.Concat(
		p.api.Collectors(),
		playerLimit.Collectors(),
		addressLimit.Collectors(),
		lockout.Collectors(),
		p.keys.Collectors(),
		p.realm.Collectors(),
		redisclient.Collectors(p.redis, cfg.RedisPoolSize),
		p.watchdog.Collectors(),
	)...)
}

func realmConfig(cfg Config) realm.Config {
	return realm.Config{
		AdminURL:      cfg.KeycloakAdminURL,
		TokenURL:      cfg.KeycloakTokenURL,
		LogoutURL:     cfg.KeycloakLogoutURL,
		AdminClient:   cfg.KeycloakAdminClient,
		AdminSecret:   cfg.KeycloakAdminSecret,
		SigninClient:  cfg.KeycloakSigninClient,
		SigninSecret:  cfg.KeycloakSigninSecret,
		StaffClient:   cfg.KeycloakStaffClient,
		StaffSecret:   cfg.KeycloakStaffSecret,
		StaffRedirect: cfg.StaffRedirectURL,
		Timeout:       cfg.KeycloakTimeout,
	}
}

func apiConfig(cfg Config, trusted []netip.Prefix) httpapi.Config {
	return httpapi.Config{
		Issuer:                cfg.Issuer,
		Audience:              cfg.Audience,
		StaffClient:           cfg.KeycloakStaffClient,
		AuthURL:               cfg.KeycloakAuthURL,
		StaffRedirectURL:      cfg.StaffRedirectURL,
		WriteTimeout:          cfg.WriteTimeout,
		MaxBodyBytes:          cfg.MaxBodyBytes,
		MaxInFlight:           cfg.MaxInFlight,
		OpenMaxInFlight:       cfg.OpenMaxInFlight,
		OpenWalletMaxInFlight: cfg.OpenWalletMaxInFlight,
		TrustedProxies:        trusted,
		WebOrigins:            cfg.WebOrigins,
		GuestSession:          cfg.GuestSession,
		DevRoutes:             cfg.Profile == profileDev,
	}
}

// serve runs the two servers and the keys' loop until ctx is cancelled, then
// stops them within cfg.ShutdownTimeout and closes the parts. The telemetry
// is the caller's to stop.
func (p *parts) serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, apiListener, adminListener net.Listener) error {
	errorLog := slog.NewLogLogger(p.logger.Handler(), slog.LevelWarn)
	apiServer := &http.Server{
		Handler:           p.api.Handler(telemetry),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	// The admin server has the API's limits, not those pkg/svc gives one of
	// its own. The keys were read at the start, and BFF keeps nothing else
	// it could lose: it is ready as long as it runs.
	adminServer := &http.Server{
		Handler:           svc.AdminHandler(telemetry, nil),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          errorLog,
	}
	return svc.Serve(ctx, svc.Process{
		Name:            "bff",
		StartAttrs:      []any{"addr", apiListener.Addr().String(), "admin_addr", adminListener.Addr().String(), "profile", cfg.Profile},
		Telemetry:       telemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Servers:         []svc.Server{svc.HTTPServer(apiServer, apiListener), svc.HTTPServer(adminServer, adminListener)},
		Background: func(ctx context.Context) error {
			p.keys.Run(ctx, cfg.JWKSRefreshInterval, p.logger, p.watchdog)
			return nil
		},
		Close: func(context.Context) { p.close() },
	})
}

// close closes what open opened; what was never opened is skipped.
func (p *parts) close() {
	if p.wallet != nil {
		if err := p.wallet.Close(); err != nil {
			p.logger.Warn("the connection to wallet-service not closed", "error", err.Error())
		}
	}
	if p.player != nil {
		if err := p.player.Close(); err != nil {
			p.logger.Warn("the connection to player-service not closed", "error", err.Error())
		}
	}
	if p.realm != nil {
		p.realm.Close()
	}
	if p.redis != nil {
		if err := p.redis.Close(); err != nil {
			p.logger.Warn("the connections to Redis not closed", "error", err.Error())
		}
	}
}
