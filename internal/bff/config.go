package bff

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/internal/bff/httpapi"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The profiles of the service. dev adds POST /deposits, the stand's test
// top-up, which no other profile has.
const (
	profileDev  = "dev"
	profileProd = "prod"
)

// Config is BFF's configuration. cmd/bff fills it from the environment by
// the tags: env names a field's variable, and envDefault the value it gets
// when the variable is unset or empty. The defaults are .env.example's, but
// for BFF_PROFILE: a BFF started without it gives no free money.
//
// Redis's password, the tickets' key and the secrets of the realm's three
// clients have no default: a secret is not written in the code, not even
// the local stand's. Without any of them the service does not start.
type Config struct {
	// HTTPAddr is where the REST API is served.
	HTTPAddr string `env:"BFF_HTTP_ADDR" envDefault:"127.0.0.1:8084"`
	// AdminAddr is where /healthz and /metrics are served, apart from the
	// API: a client of the API never reaches them.
	AdminAddr string `env:"BFF_ADMIN_ADDR" envDefault:"127.0.0.1:8085"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"BFF_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// Profile is dev or prod.
	Profile string `env:"BFF_PROFILE" envDefault:"prod"`

	// The API's HTTP server. A client that sends its request or reads its
	// answer slowly is cut off by these, and a request may not be larger
	// than the two sizes.
	ReadHeaderTimeout time.Duration `env:"BFF_READ_HEADER_TIMEOUT" envDefault:"2s"`
	ReadTimeout       time.Duration `env:"BFF_READ_TIMEOUT" envDefault:"5s"`
	WriteTimeout      time.Duration `env:"BFF_WRITE_TIMEOUT" envDefault:"10s"`
	IdleTimeout       time.Duration `env:"BFF_IDLE_TIMEOUT" envDefault:"60s"`
	MaxHeaderBytes    int           `env:"BFF_MAX_HEADER_BYTES" envDefault:"16384"`
	MaxBodyBytes      int64         `env:"BFF_MAX_BODY_BYTES" envDefault:"16384"`
	// MaxInFlight is the most requests the API serves at once; one above it
	// is answered 503 at once.
	MaxInFlight int `env:"BFF_MAX_IN_FLIGHT" envDefault:"256"`
	// OpenMaxInFlight is the most token-free requests served at once, apart
	// from MaxInFlight: the sign-up, the sign-in and the refresh, the
	// browser's session, the staff's sign-in, a guest's ticket and the
	// catalog read without a token. A flood of them is answered 503 at once
	// and never takes a bet's place.
	OpenMaxInFlight int `env:"BFF_OPEN_MAX_IN_FLIGHT" envDefault:"32"`
	// OpenWalletMaxInFlight is the most calls of wallet-service the
	// token-free routes make at once, a brand's settings read by its domain:
	// one above it is answered 503 at once. Guests then hold at most this
	// many connections of the wallet's request pool, which places the bets.
	OpenWalletMaxInFlight int `env:"BFF_OPEN_WALLET_MAX_IN_FLIGHT" envDefault:"2"`
	// IPRateLimitPerSecond is how many token-free requests one address makes
	// in one second; the next ones of that second are answered 429. The
	// address is the connection's, or the client a trusted proxy names.
	IPRateLimitPerSecond int64 `env:"BFF_IP_RATE_LIMIT_PER_SECOND" envDefault:"10"`
	// TrustedProxies are the proxies whose X-Forwarded-For BFF takes,
	// addresses or networks separated by commas: on the stand the address
	// web-proxy's connections come from.
	TrustedProxies []string `env:"BFF_TRUSTED_PROXIES" envDefault:"127.0.0.1/32"`
	// WebOrigins are the origins of the brands' pages and the back-office,
	// scheme://host[:port], separated by commas. A request whose token comes
	// from the cookie, but GET and HEAD, and every request of the browser's
	// session comes from one of them with the header X-Pocketbook-Request,
	// or is answered 403 CSRF.
	WebOrigins []string `env:"BFF_WEB_ORIGINS" envDefault:"http://brand-a.localhost:8000,http://brand-b.localhost:8000,http://bo.localhost:8000"`
	// GuestSession is how long a guest's ticket session lasts:
	// realtime-service closes its connection then, and the page takes a new
	// ticket.
	GuestSession time.Duration `env:"BFF_GUEST_SESSION" envDefault:"30m"`
	// SigninFailuresMax wrong passwords of one player within SigninLockout
	// lock its sign-in until SigninLockout has passed since the first of
	// them: a locked sign-in gets a wrong password's 401.
	SigninFailuresMax int64         `env:"BFF_SIGNIN_FAILURES_MAX" envDefault:"5"`
	SigninLockout     time.Duration `env:"BFF_SIGNIN_LOCKOUT" envDefault:"15m"`

	// Issuer is the iss of the tokens BFF takes: Keycloak's realm.
	Issuer string `env:"BFF_OIDC_ISSUER" envDefault:"http://localhost:8080/realms/pocketbook"`
	// Audience is the aud a token must name: BFF's client in the realm.
	Audience string `env:"BFF_OIDC_AUDIENCE" envDefault:"pocketbook-bff"`
	// JWKSURL is where the realm's keys are read from: at the start, and
	// then every JWKSRefreshInterval. A token is never checked by a call of
	// Keycloak.
	JWKSURL             string        `env:"BFF_JWKS_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/certs"`
	JWKSRefreshInterval time.Duration `env:"BFF_JWKS_REFRESH_INTERVAL" envDefault:"5m"`
	// JWKSTimeout is the time one read of the keys has.
	JWKSTimeout time.Duration `env:"BFF_JWKS_TIMEOUT" envDefault:"5s"`

	// WalletAddr is wallet-service's gRPC API, and WalletTimeout the
	// deadline of each of its calls.
	WalletAddr    string        `env:"BFF_WALLET_GRPC_ADDR" envDefault:"127.0.0.1:9081"`
	WalletTimeout time.Duration `env:"BFF_WALLET_TIMEOUT" envDefault:"5s"`
	// PlayerAddr is player-service's gRPC API, and PlayerTimeout the
	// deadline of each of its calls.
	PlayerAddr    string        `env:"BFF_PLAYER_GRPC_ADDR" envDefault:"127.0.0.1:9089"`
	PlayerTimeout time.Duration `env:"BFF_PLAYER_TIMEOUT" envDefault:"1s"`

	// The realm's admin API, where POST /signup makes a new player's user
	// and DELETE /me removes it once player-service has erased the player,
	// by the service account KeycloakAdminClient, whose token comes from
	// KeycloakTokenURL by the client credentials. POST /signin signs a player
	// in by its player_id at the same endpoint through the confidential
	// client KeycloakSigninClient. KeycloakTimeout is each call's deadline;
	// BFF opens two connections to Keycloak at the most.
	KeycloakAdminURL     string        `env:"BFF_KEYCLOAK_ADMIN_URL" envDefault:"http://localhost:8080/admin/realms/pocketbook"`
	KeycloakTokenURL     string        `env:"BFF_KEYCLOAK_TOKEN_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/token"`
	KeycloakAdminClient  string        `env:"BFF_KEYCLOAK_ADMIN_CLIENT_ID" envDefault:"pocketbook-bff-admin"`
	KeycloakSigninClient string        `env:"BFF_KEYCLOAK_SIGNIN_CLIENT_ID" envDefault:"pocketbook-bff-signin"`
	KeycloakTimeout      time.Duration `env:"BFF_KEYCLOAK_TIMEOUT" envDefault:"750ms"`
	// The staff's sign-in in the browser: GET /staff/login sends the browser
	// to KeycloakAuthURL, the authorization endpoint as the browser reaches
	// it, for a code of the confidential client KeycloakStaffClient with
	// PKCE S256; the realm sends it back to StaffRedirectURL, GET
	// /staff/callback behind the back-office's proxy, where BFF trades the
	// code for the tokens at KeycloakTokenURL. DELETE /session ends a refresh
	// token's session at KeycloakLogoutURL, through the client that issued
	// the token.
	KeycloakAuthURL     string `env:"BFF_KEYCLOAK_AUTH_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/auth"`
	KeycloakLogoutURL   string `env:"BFF_KEYCLOAK_LOGOUT_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/logout"`
	KeycloakStaffClient string `env:"BFF_KEYCLOAK_STAFF_CLIENT_ID" envDefault:"pocketbook-bff-staff"`
	StaffRedirectURL    string `env:"BFF_STAFF_REDIRECT_URL" envDefault:"http://bo.localhost:8000/api/staff/callback"`
	// KeycloakAdminSecret is KeycloakAdminClient's secret, shared with the
	// stand's realm. The value never reaches a log line, a span or an error.
	KeycloakAdminSecret string `env:"KEYCLOAK_BFF_ADMIN_CLIENT_SECRET,notEmpty"`
	// KeycloakSigninSecret is KeycloakSigninClient's secret, kept like
	// KeycloakAdminSecret.
	KeycloakSigninSecret string `env:"KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET,notEmpty"`
	// KeycloakStaffSecret is KeycloakStaffClient's secret, kept like
	// KeycloakAdminSecret.
	KeycloakStaffSecret string `env:"KEYCLOAK_BFF_STAFF_CLIENT_SECRET,notEmpty"`

	// RedisAddr is the stand's shared Redis.
	RedisAddr string `env:"BFF_REDIS_ADDR" envDefault:"localhost:6379"`
	// RedisUser is the service's ACL user: it may read the catalog and keep
	// the counters, and nothing else.
	RedisUser string `env:"BFF_REDIS_USER" envDefault:"bff"`
	// RedisPassword is RedisUser's password. The value never reaches a log
	// line, a span or an error.
	RedisPassword string `env:"BFF_REDIS_PASSWORD,notEmpty"`
	// RedisPoolSize is the most connections the service opens to Redis: its
	// share of the shared Redis's maxclients (redis.conf), which every
	// user's pool fits into.
	RedisPoolSize int `env:"BFF_REDIS_POOL_SIZE" envDefault:"8"`
	// RedisTimeout is the time one connection, read or write to Redis has.
	RedisTimeout time.Duration `env:"BFF_REDIS_TIMEOUT" envDefault:"1s"`
	// RateLimitPerSecond is how many requests a player makes in one second;
	// the next ones of that second are answered 429.
	RateLimitPerSecond int64 `env:"BFF_RATE_LIMIT_PER_SECOND" envDefault:"20"`

	// TicketKey signs realtime-service's tickets, shared with that service.
	// The value never reaches a log line, a span or an error.
	TicketKey string `env:"REALTIME_TICKET_KEY,notEmpty"`
}

// Validate checks what the types of the fields do not. A broken rule is
// reported under its variable's name.
func (c Config) Validate() error {
	if err := c.validatePositive(); err != nil {
		return err
	}
	if err := c.validateRequired(); err != nil {
		return err
	}
	if err := c.validateWeb(); err != nil {
		return err
	}
	return c.validateDeadlines()
}

// validatePositive checks that every limit and time is written out and above
// zero: zero would mean "none" to the library that takes it, or nothing
// would pass.
func (c Config) validatePositive() error {
	positive := []struct {
		name  string
		value int64
	}{
		{"BFF_SHUTDOWN_TIMEOUT", int64(c.ShutdownTimeout)},
		{"BFF_READ_HEADER_TIMEOUT", int64(c.ReadHeaderTimeout)},
		{"BFF_READ_TIMEOUT", int64(c.ReadTimeout)},
		{"BFF_WRITE_TIMEOUT", int64(c.WriteTimeout)},
		{"BFF_IDLE_TIMEOUT", int64(c.IdleTimeout)},
		{"BFF_MAX_HEADER_BYTES", int64(c.MaxHeaderBytes)},
		{"BFF_MAX_BODY_BYTES", c.MaxBodyBytes},
		{"BFF_MAX_IN_FLIGHT", int64(c.MaxInFlight)},
		{"BFF_OPEN_MAX_IN_FLIGHT", int64(c.OpenMaxInFlight)},
		{"BFF_OPEN_WALLET_MAX_IN_FLIGHT", int64(c.OpenWalletMaxInFlight)},
		{"BFF_IP_RATE_LIMIT_PER_SECOND", c.IPRateLimitPerSecond},
		{"BFF_GUEST_SESSION", int64(c.GuestSession)},
		{"BFF_SIGNIN_FAILURES_MAX", c.SigninFailuresMax},
		{"BFF_SIGNIN_LOCKOUT", int64(c.SigninLockout)},
		{"BFF_JWKS_REFRESH_INTERVAL", int64(c.JWKSRefreshInterval)},
		{"BFF_JWKS_TIMEOUT", int64(c.JWKSTimeout)},
		{"BFF_WALLET_TIMEOUT", int64(c.WalletTimeout)},
		{"BFF_PLAYER_TIMEOUT", int64(c.PlayerTimeout)},
		{"BFF_KEYCLOAK_TIMEOUT", int64(c.KeycloakTimeout)},
		{"BFF_REDIS_POOL_SIZE", int64(c.RedisPoolSize)},
		{"BFF_REDIS_TIMEOUT", int64(c.RedisTimeout)},
		{"BFF_RATE_LIMIT_PER_SECOND", c.RateLimitPerSecond},
	}
	for _, p := range positive {
		if p.value <= 0 {
			return fmt.Errorf("%s: must be positive", p.name)
		}
	}
	return nil
}

func (c Config) validateRequired() error {
	required := []struct{ name, value string }{
		{"BFF_HTTP_ADDR", c.HTTPAddr},
		{"BFF_ADMIN_ADDR", c.AdminAddr},
		{"BFF_OIDC_ISSUER", c.Issuer},
		{"BFF_OIDC_AUDIENCE", c.Audience},
		{"BFF_JWKS_URL", c.JWKSURL},
		{"BFF_WALLET_GRPC_ADDR", c.WalletAddr},
		{"BFF_PLAYER_GRPC_ADDR", c.PlayerAddr},
		{"BFF_KEYCLOAK_ADMIN_URL", c.KeycloakAdminURL},
		{"BFF_KEYCLOAK_TOKEN_URL", c.KeycloakTokenURL},
		{"BFF_KEYCLOAK_ADMIN_CLIENT_ID", c.KeycloakAdminClient},
		{"BFF_KEYCLOAK_SIGNIN_CLIENT_ID", c.KeycloakSigninClient},
		{"KEYCLOAK_BFF_ADMIN_CLIENT_SECRET", c.KeycloakAdminSecret},
		{"KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET", c.KeycloakSigninSecret},
		{"BFF_KEYCLOAK_AUTH_URL", c.KeycloakAuthURL},
		{"BFF_KEYCLOAK_LOGOUT_URL", c.KeycloakLogoutURL},
		{"BFF_KEYCLOAK_STAFF_CLIENT_ID", c.KeycloakStaffClient},
		{"BFF_STAFF_REDIRECT_URL", c.StaffRedirectURL},
		{"KEYCLOAK_BFF_STAFF_CLIENT_SECRET", c.KeycloakStaffSecret},
		{"BFF_REDIS_ADDR", c.RedisAddr},
		{"BFF_REDIS_USER", c.RedisUser},
	}
	for _, r := range required {
		if r.value == "" {
			return fmt.Errorf("%s: must not be empty", r.name)
		}
	}
	return nil
}

// validateWeb checks the proxies, the pages' origins, the profile and the
// tickets' key.
func (c Config) validateWeb() error {
	if _, err := parseTrustedProxies(c.TrustedProxies); err != nil {
		return fmt.Errorf("BFF_TRUSTED_PROXIES: %w", err)
	}
	if len(c.WebOrigins) == 0 {
		return errors.New("BFF_WEB_ORIGINS: must not be empty")
	}
	for _, origin := range c.WebOrigins {
		if err := checkOrigin(origin); err != nil {
			return fmt.Errorf("BFF_WEB_ORIGINS: %w", err)
		}
	}
	if c.Profile != profileDev && c.Profile != profileProd {
		return fmt.Errorf("BFF_PROFILE: %q, want %s or %s", c.Profile, profileDev, profileProd)
	}
	if len(c.TicketKey) < ticket.MinKeyLength {
		return fmt.Errorf("REALTIME_TICKET_KEY: must be %d bytes at least", ticket.MinKeyLength)
	}
	return nil
}

// validateDeadlines checks the times against a request's deadline,
// WriteTimeout - httpapi.AnswerMargin, which Redis and the calls of the
// services end on. The body is read under ReadTimeout instead, so that has
// to end first; and a call's deadline that is not shorter would never be the
// one that ends the call. The calls of every route that calls Keycloak, one
// after another, each to its own deadline, end before it too.
func (c Config) validateDeadlines() error {
	margin := httpapi.AnswerMargin
	if c.WriteTimeout <= margin {
		return fmt.Errorf("BFF_WRITE_TIMEOUT: must be longer than %s, the time an answer is written in", margin)
	}
	deadline := c.WriteTimeout - margin
	if c.ReadTimeout >= deadline {
		return fmt.Errorf("BFF_READ_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", margin)
	}
	if c.WalletTimeout >= deadline {
		return fmt.Errorf("BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", margin)
	}
	if c.PlayerTimeout >= deadline {
		return fmt.Errorf("BFF_PLAYER_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", margin)
	}
	for _, route := range httpapi.KeycloakRoutes() {
		longest := time.Duration(route.Redis)*c.RedisTimeout + time.Duration(route.Player)*c.PlayerTimeout + time.Duration(route.Keycloak)*c.KeycloakTimeout
		if longest >= deadline {
			return fmt.Errorf("BFF_REDIS_TIMEOUT, BFF_PLAYER_TIMEOUT, BFF_KEYCLOAK_TIMEOUT: "+
				"%s makes %d calls of Redis, %d of player-service and %d of Keycloak, %s in all, which must end before BFF_WRITE_TIMEOUT less %s",
				route.Route, route.Redis, route.Player, route.Keycloak, longest, margin)
		}
	}
	return nil
}

// checkOrigin accepts an origin as a browser sends it in the header Origin:
// a scheme, a host and maybe a port. Anything more would never equal what a
// browser sends, and the origin would let no one in.
func checkOrigin(origin string) error {
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return fmt.Errorf("%q is not an origin like https://app.example.com", origin)
	}
	return nil
}

// parseTrustedProxies reads the trusted proxies: each an address, which
// stands for itself alone, or a network in CIDR notation. None at all is an
// error: the stand always has its proxy.
func parseTrustedProxies(values []string) ([]netip.Prefix, error) {
	if len(values) == 0 {
		return nil, errors.New("must not be empty")
	}
	prefixes := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if prefix, err := netip.ParsePrefix(value); err == nil {
			prefixes = append(prefixes, prefix.Masked())
			continue
		}
		addr, err := netip.ParseAddr(value)
		if err != nil {
			return nil, fmt.Errorf("%q is neither an address nor a network", value)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}
