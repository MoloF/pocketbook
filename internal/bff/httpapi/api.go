// Package httpapi serves BFF's REST API, the clients' one entry: the table
// of routes, the checks a request passes in their order, and the handlers
// that pass it on to wallet-service, player-service or the realm and write
// the answer. It is the transport layer: a request becomes a call, a refused
// call becomes a status by one table, and who may do what comes from access.
// It holds no business rule, no money and no copy of a balance, and reaches
// Redis only through the catalog reader and the counters.
//
// The routes, the checks and the codes are written in MEC-BFF and MEC-BFF-REST.
package httpapi

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/prometheus/client_golang/prometheus"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/catalog"
	"github.com/MoloF/pocketbook/internal/bff/ratelimit"
	"github.com/MoloF/pocketbook/internal/bff/realm"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// Config is the API's share of BFF's configuration, checked by the service.
type Config struct {
	// Issuer and Audience are the iss and aud a token must name.
	Issuer, Audience string
	// StaffClient is the realm's client of the staff's sign-in, and the
	// audience of its ID token. AuthURL is its authorization endpoint as the
	// browser reaches it, and StaffRedirectURL the callback the realm sends
	// the browser back to.
	StaffClient, AuthURL, StaffRedirectURL string
	// WriteTimeout is the HTTP server's: a request is served within it, less
	// AnswerMargin.
	WriteTimeout time.Duration
	MaxBodyBytes int64
	// MaxInFlight and OpenMaxInFlight are the requests served at once with a
	// token and without one; OpenWalletMaxInFlight the token-free routes'
	// calls of wallet-service at once.
	MaxInFlight, OpenMaxInFlight, OpenWalletMaxInFlight int
	// TrustedProxies are the proxies whose X-Forwarded-For names the client.
	TrustedProxies []netip.Prefix
	// WebOrigins are the origins of the brands' pages and the back-office.
	WebOrigins []string
	// GuestSession is how long a guest's ticket session lasts.
	GuestSession time.Duration
	// DevRoutes adds POST /deposits, the stand's test top-up.
	DevRoutes bool
}

// Realm is what the API asks of Keycloak: realm.Client in the service, a
// fake in the tests.
type Realm interface {
	BrandExists(ctx context.Context, brandID string) (bool, error)
	MakeLogin(ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error) (searched bool, err error)
	SignIn(ctx context.Context, playerID, password string) (realm.Tokens, error)
	Refresh(ctx context.Context, refreshToken string) (realm.Tokens, error)
	Logout(ctx context.Context, refreshToken string) error
	ExchangeCode(ctx context.Context, code, verifier string) (tokens realm.Tokens, idToken string, err error)
	RemoveLogin(ctx context.Context, loginID string) error
	Remove(ctx context.Context, playerID string) error
}

// Deps are what the API calls, reads and counts with.
type Deps struct {
	Wallet  walletv1.WalletServiceClient
	Players playerv1.PlayerServiceClient
	Realm   Realm
	// Keys check a token's signature.
	Keys    oidc.KeySet
	Catalog *catalog.Reader
	// PlayerLimit counts the requests with a token, AddressLimit the
	// token-free ones, and Lockout the players' wrong passwords.
	PlayerLimit, AddressLimit *ratelimit.Limiter
	Lockout                   *ratelimit.Lockout
	Tickets                   *ticket.Signer
	// Now is the clock of the tokens and the tickets.
	Now      func() time.Time
	Logger   *slog.Logger
	Watchdog *obs.Watchdog
}

// API serves the routes. It keeps nothing between requests but the places in
// flight.
type API struct {
	cfg           Config
	wallet        walletv1.WalletServiceClient
	players       playerv1.PlayerServiceClient
	realm         Realm
	auth          *authenticator
	staffIDTokens *oidc.IDTokenVerifier
	catalog       *catalog.Reader
	playerLimit   *ratelimit.Limiter
	addressLimit  *ratelimit.Limiter
	lockout       *ratelimit.Lockout
	tickets       *ticket.Signer
	now           func() time.Time
	logger        *slog.Logger
	watchdog      *obs.Watchdog

	// inFlight holds a token for every request with a token being served,
	// openInFlight one for every token-free request.
	inFlight       chan struct{}
	overloaded     prometheus.Counter
	openInFlight   chan struct{}
	openOverloaded prometheus.Counter
	// openWallet holds a token for every token-free call of wallet-service;
	// openWalletOverloaded counts the requests refused for want of one.
	openWallet           chan struct{}
	openWalletOverloaded prometheus.Counter
	// requestsInFlight is the places of both limits taken: the soak takes
	// them from BFF's goroutines before it judges their slope, since a
	// request holds goroutines for as long as it is served.
	requestsInFlight prometheus.GaugeFunc
}

// New returns the API over its dependencies.
func New(cfg Config, d Deps) *API {
	a := &API{
		cfg:     cfg,
		wallet:  d.Wallet,
		players: d.Players,
		realm:   d.Realm,
		auth:    newAuthenticator(cfg.Issuer, cfg.Audience, d.Keys, d.Now),
		staffIDTokens: oidc.NewVerifier(cfg.Issuer, d.Keys, &oidc.Config{
			ClientID:             cfg.StaffClient,
			SupportedSigningAlgs: []string{oidc.RS256},
			Now:                  d.Now,
		}),
		catalog:      d.Catalog,
		playerLimit:  d.PlayerLimit,
		addressLimit: d.AddressLimit,
		lockout:      d.Lockout,
		tickets:      d.Tickets,
		now:          d.Now,
		logger:       d.Logger,
		watchdog:     d.Watchdog,
		inFlight:     make(chan struct{}, cfg.MaxInFlight),
		overloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_requests_overloaded_total",
			Help: "Requests answered 503 at once: BFF was serving BFF_MAX_IN_FLIGHT requests already.",
		}),
		openInFlight: make(chan struct{}, cfg.OpenMaxInFlight),
		openOverloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_open_requests_overloaded_total",
			Help: "Requests of the routes without a token answered 503 at once: BFF was serving BFF_OPEN_MAX_IN_FLIGHT of them already.",
		}),
		openWallet: make(chan struct{}, cfg.OpenWalletMaxInFlight),
		openWalletOverloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_open_wallet_overloaded_total",
			Help: "Requests of the routes without a token answered 503 at once: BFF_OPEN_WALLET_MAX_IN_FLIGHT of them were calling wallet-service already.",
		}),
	}
	a.requestsInFlight = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "bff_requests_in_flight",
		Help: "Requests being served: the places of BFF_MAX_IN_FLIGHT and of BFF_OPEN_MAX_IN_FLIGHT taken.",
	}, func() float64 { return float64(len(a.inFlight) + len(a.openInFlight)) })
	return a
}

// Collectors are the API's own metrics; the counters' are theirs.
func (a *API) Collectors() []prometheus.Collector {
	return []prometheus.Collector{a.overloaded, a.openOverloaded, a.openWalletOverloaded, a.requestsInFlight}
}
