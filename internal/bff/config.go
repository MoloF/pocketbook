package bff

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/pkg/ticket"
)

// The profiles of the service. dev adds POST /deposits, the test top-up of
// the stand, which no other profile has.
const (
	profileDev  = "dev"
	profileProd = "prod"
)

// Config is the configuration of BFF. cmd/bff fills it from the environment
// by the tags: env names the variable of a field and envDefault the value the
// field gets when the variable is unset or empty. The defaults are the
// values of .env.example, but for BFF_PROFILE: a BFF started without it
// gives no free money.
//
// Five values have no default: the password of Redis, the key of the
// tickets and the secrets of the three clients of the realm are secrets,
// and a secret is not written in the code, not even the one of the local
// stand. Without any of them the service does not start.
type Config struct {
	// HTTPAddr is the address the REST API is served on.
	HTTPAddr string `env:"BFF_HTTP_ADDR" envDefault:"127.0.0.1:8084"`
	// AdminAddr is the address /healthz and /metrics are served on, apart
	// from the API: a client of the API never reaches them.
	AdminAddr string `env:"BFF_ADMIN_ADDR" envDefault:"127.0.0.1:8085"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// requests in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"BFF_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// Profile is dev or prod.
	Profile string `env:"BFF_PROFILE" envDefault:"prod"`

	// The HTTP server of the API. A client that sends its request slowly or
	// reads its answer slowly is cut off by these, and a request may not be
	// larger than the two sizes.
	ReadHeaderTimeout time.Duration `env:"BFF_READ_HEADER_TIMEOUT" envDefault:"2s"`
	ReadTimeout       time.Duration `env:"BFF_READ_TIMEOUT" envDefault:"5s"`
	WriteTimeout      time.Duration `env:"BFF_WRITE_TIMEOUT" envDefault:"10s"`
	IdleTimeout       time.Duration `env:"BFF_IDLE_TIMEOUT" envDefault:"60s"`
	MaxHeaderBytes    int           `env:"BFF_MAX_HEADER_BYTES" envDefault:"16384"`
	MaxBodyBytes      int64         `env:"BFF_MAX_BODY_BYTES" envDefault:"16384"`
	// MaxInFlight is the most requests the API serves at once; one above it
	// is answered 503 at once.
	MaxInFlight int `env:"BFF_MAX_IN_FLIGHT" envDefault:"256"`
	// OpenMaxInFlight is the most requests of the routes without a token
	// served at once, apart from MaxInFlight: the sign-up, the sign-in and
	// the refresh, the session of the browser, the sign-in of the staff, the
	// ticket of a guest and the catalog read without a token. A flood of
	// them is answered 503 at once and never takes the place of a bet
	// (PR-100308).
	OpenMaxInFlight int `env:"BFF_OPEN_MAX_IN_FLIGHT" envDefault:"32"`
	// OpenWalletMaxInFlight is the most calls of wallet-service the routes
	// without a token make at once, the settings of a brand a page reads by
	// its domain: one above it is answered 503 at once. Guests then hold at
	// most this many connections of the pool of the requests of
	// wallet-service, which places the bets (DEC-100172).
	OpenWalletMaxInFlight int `env:"BFF_OPEN_WALLET_MAX_IN_FLIGHT" envDefault:"2"`
	// IPRateLimitPerSecond is how many requests of the routes without a
	// token one address makes in one second; the next ones of that second
	// are answered 429. The address is the one the connection comes from,
	// or the client a trusted proxy names (TrustedProxies).
	IPRateLimitPerSecond int64 `env:"BFF_IP_RATE_LIMIT_PER_SECOND" envDefault:"10"`
	// TrustedProxies are the proxies whose X-Forwarded-For BFF takes,
	// addresses or networks separated by commas: on the stand the address
	// the connections of web-proxy come from (DEC-100171). A request from
	// one of them is counted by the right-most address of the header that
	// is not one of them; any other request by the address of its
	// connection.
	TrustedProxies []string `env:"BFF_TRUSTED_PROXIES" envDefault:"127.0.0.1/32"`
	// WebOrigins are the origins of the pages of the brands and of the
	// back-office, scheme://host[:port], separated by commas. A request
	// whose token comes from the cookie, but GET and HEAD, and every
	// request of the session of the browser, comes from one of them with
	// the header X-Pocketbook-Request, or is answered 403 CSRF (MEC-WEB).
	WebOrigins []string `env:"BFF_WEB_ORIGINS" envDefault:"http://brand-a.localhost:8000,http://brand-b.localhost:8000,http://bo.localhost:8000"`
	// GuestSession is how long the session of the ticket of a guest lasts:
	// realtime-service closes its connection then, and the page takes a
	// new ticket (DEC-100164).
	GuestSession time.Duration `env:"BFF_GUEST_SESSION" envDefault:"30m"`
	// SigninFailuresMax wrong passwords of one player within SigninLockout
	// lock its sign-in until SigninLockout has passed since the first of
	// them: a locked sign-in gets the 401 of a wrong password.
	SigninFailuresMax int64         `env:"BFF_SIGNIN_FAILURES_MAX" envDefault:"5"`
	SigninLockout     time.Duration `env:"BFF_SIGNIN_LOCKOUT" envDefault:"15m"`

	// Issuer is the iss of the tokens BFF takes: the realm of Keycloak.
	Issuer string `env:"BFF_OIDC_ISSUER" envDefault:"http://localhost:8080/realms/pocketbook"`
	// Audience is the aud a token must name: the client of BFF in the realm.
	Audience string `env:"BFF_OIDC_AUDIENCE" envDefault:"pocketbook-bff"`
	// JWKSURL is where the keys of the realm are read from: at the start,
	// and then every JWKSRefreshInterval. A token is never checked by a
	// call to Keycloak.
	JWKSURL             string        `env:"BFF_JWKS_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/certs"`
	JWKSRefreshInterval time.Duration `env:"BFF_JWKS_REFRESH_INTERVAL" envDefault:"5m"`
	// JWKSTimeout is the time one read of the keys has.
	JWKSTimeout time.Duration `env:"BFF_JWKS_TIMEOUT" envDefault:"5s"`

	// WalletAddr is the address of the gRPC API of wallet-service, and
	// WalletTimeout the deadline of every call of it.
	WalletAddr    string        `env:"BFF_WALLET_GRPC_ADDR" envDefault:"127.0.0.1:9081"`
	WalletTimeout time.Duration `env:"BFF_WALLET_TIMEOUT" envDefault:"5s"`
	// PlayerAddr is the address of the gRPC API of player-service, and
	// PlayerTimeout the deadline of every call of it.
	PlayerAddr    string        `env:"BFF_PLAYER_GRPC_ADDR" envDefault:"127.0.0.1:9089"`
	PlayerTimeout time.Duration `env:"BFF_PLAYER_TIMEOUT" envDefault:"1s"`

	// The admin API of the realm, where POST /signup makes the user of a new
	// player and DELETE /me removes it after player-service has erased the
	// player (MEC-PII, PR-100303), by the service account
	// KeycloakAdminClient: its token comes from KeycloakTokenURL by the
	// client credentials. POST /signin signs a player in by its player_id
	// at the same endpoint through the confidential client
	// KeycloakSigninClient. KeycloakTimeout is the deadline of each call;
	// BFF opens two connections to Keycloak at the most.
	KeycloakAdminURL     string        `env:"BFF_KEYCLOAK_ADMIN_URL" envDefault:"http://localhost:8080/admin/realms/pocketbook"`
	KeycloakTokenURL     string        `env:"BFF_KEYCLOAK_TOKEN_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/token"`
	KeycloakAdminClient  string        `env:"BFF_KEYCLOAK_ADMIN_CLIENT_ID" envDefault:"pocketbook-bff-admin"`
	KeycloakSigninClient string        `env:"BFF_KEYCLOAK_SIGNIN_CLIENT_ID" envDefault:"pocketbook-bff-signin"`
	KeycloakTimeout      time.Duration `env:"BFF_KEYCLOAK_TIMEOUT" envDefault:"750ms"`
	// The sign-in of the staff in the browser (MEC-WEB): GET /staff/login
	// sends the browser to KeycloakAuthURL, the authorization endpoint as
	// the browser reaches it, with a code of the confidential client
	// KeycloakStaffClient and PKCE S256; the realm sends it back to
	// StaffRedirectURL, GET /staff/callback behind the proxy of the
	// back-office, where BFF trades the code for the tokens at
	// KeycloakTokenURL. DELETE /session ends the session of a refresh token
	// at KeycloakLogoutURL, through the client that issued the token.
	KeycloakAuthURL     string `env:"BFF_KEYCLOAK_AUTH_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/auth"`
	KeycloakLogoutURL   string `env:"BFF_KEYCLOAK_LOGOUT_URL" envDefault:"http://localhost:8080/realms/pocketbook/protocol/openid-connect/logout"`
	KeycloakStaffClient string `env:"BFF_KEYCLOAK_STAFF_CLIENT_ID" envDefault:"pocketbook-bff-staff"`
	StaffRedirectURL    string `env:"BFF_STAFF_REDIRECT_URL" envDefault:"http://bo.localhost:8000/api/staff/callback"`
	// KeycloakAdminSecret is the secret of KeycloakAdminClient, shared with
	// the realm of the stand. The value never reaches a log line, a span or
	// an error.
	KeycloakAdminSecret string `env:"KEYCLOAK_BFF_ADMIN_CLIENT_SECRET,notEmpty"`
	// KeycloakSigninSecret is the secret of KeycloakSigninClient, kept like
	// KeycloakAdminSecret.
	KeycloakSigninSecret string `env:"KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET,notEmpty"`
	// KeycloakStaffSecret is the secret of KeycloakStaffClient, kept like
	// KeycloakAdminSecret.
	KeycloakStaffSecret string `env:"KEYCLOAK_BFF_STAFF_CLIENT_SECRET,notEmpty"`

	// RedisAddr is the address of the shared Redis of the stand.
	RedisAddr string `env:"BFF_REDIS_ADDR" envDefault:"localhost:6379"`
	// RedisUser is the ACL user of the service: it may read the catalog and
	// keep the counters of the limit of requests, and nothing else.
	RedisUser string `env:"BFF_REDIS_USER" envDefault:"bff"`
	// RedisPassword is the password of RedisUser. The value never reaches a
	// log line, a span or an error.
	RedisPassword string `env:"BFF_REDIS_PASSWORD,notEmpty"`
	// RedisPoolSize is the most connections the service opens to Redis: its
	// share of the maxclients of the shared Redis (redis.conf), which the
	// pools of all the users fit into.
	RedisPoolSize int `env:"BFF_REDIS_POOL_SIZE" envDefault:"8"`
	// RedisTimeout is the time one connection, read or write to Redis has.
	RedisTimeout time.Duration `env:"BFF_REDIS_TIMEOUT" envDefault:"1s"`
	// RateLimitPerSecond is how many requests a player makes in one second;
	// the next ones of that second are answered 429.
	RateLimitPerSecond int64 `env:"BFF_RATE_LIMIT_PER_SECOND" envDefault:"20"`

	// TicketKey is the key the tickets of realtime-service are signed
	// with, shared with that service. The value never reaches a log line, a
	// span or an error.
	TicketKey string `env:"REALTIME_TICKET_KEY,notEmpty"`
}

// The most calls of the longest request, POST /signup, one after another:
// the limit of its address in Redis; the token and the organization of the
// brand in Keycloak; Register, RecordLogin and FinishRegistration in
// player-service; and in Keycloak between them the token, the user, and for
// a user made before whose id was not recorded its search and its password,
// and the membership of the brand.
//
// That is 7 calls of Keycloak at the most, and 8 in one rare recovery
// (review #3 of T-0015): a recorded user the realm no longer has, whose new
// password answers 404, is made anew, answered 409 because the realm has
// another user of its name, then searched, given the password and made a
// member. The budget stays 7: when every call takes its whole timeout, the
// deadline of the request cuts that last call, the client gets 503
// SIGNUP_NOT_FINISHED, and its repeat with the same Idempotency-Key
// finishes the sign-up, since the id the search found is recorded before
// the membership.
const (
	signUpRedisCalls    = 1
	signUpPlayerCalls   = 3
	signUpKeycloakCalls = 7
)

// The most calls of POST /signin and of POST /session, its twin of the
// browser: the limit of its address, the lock of the player and its count
// of failures in Redis, FindPlayer and one sign-in in Keycloak.
const (
	signInRedisCalls    = 3
	signInPlayerCalls   = 1
	signInKeycloakCalls = 1
)

// The most calls of the other routes that call Keycloak in the browser:
// the limit of the address, then one grant or one logout. POST
// /session/refresh and DELETE /session make these; GET /staff/callback
// makes one call of Keycloak more, the logout of a sign-in it refuses.
const (
	grantRedisCalls       = 1
	grantKeycloakCalls    = 1
	callbackKeycloakCalls = 2
)

// Validate checks the rules a value has to hold beyond having the type of its
// field. A broken rule is reported under the name of the environment variable.
func (c Config) Validate() error {
	// Every limit and every time is written out and above zero: zero would
	// mean "none" to the library that takes it, or nothing would pass.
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
	// A request runs under the deadline WriteTimeout - answerMargin: the
	// limit in Redis and the call of the wallet end on it, and the answer
	// is written in the margin. The body is not read under that deadline but
	// under ReadTimeout, so ReadTimeout has to end before it; and a deadline
	// of the call of the wallet that is not shorter would never be the one
	// that ends the call.
	if c.WriteTimeout <= answerMargin {
		return fmt.Errorf("BFF_WRITE_TIMEOUT: must be longer than %s, the time an answer is written in", answerMargin)
	}
	if c.ReadTimeout >= c.WriteTimeout-answerMargin {
		return fmt.Errorf("BFF_READ_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", answerMargin)
	}
	if c.WalletTimeout >= c.WriteTimeout-answerMargin {
		return fmt.Errorf("BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", answerMargin)
	}
	if c.PlayerTimeout >= c.WriteTimeout-answerMargin {
		return fmt.Errorf("BFF_PLAYER_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less %s", answerMargin)
	}
	// The calls of every route that calls Keycloak, one after another, each
	// to its own deadline, end before the deadline of the request; DELETE /me
	// makes fewer than the sign-up.
	for _, route := range []struct {
		name                    string
		redis, player, keycloak int
	}{
		{"POST /signup", signUpRedisCalls, signUpPlayerCalls, signUpKeycloakCalls},
		{"POST /signin", signInRedisCalls, signInPlayerCalls, signInKeycloakCalls},
		{"POST /session", signInRedisCalls, signInPlayerCalls, signInKeycloakCalls},
		{"POST /session/refresh", grantRedisCalls, 0, grantKeycloakCalls},
		{"DELETE /session", grantRedisCalls, 0, grantKeycloakCalls},
		{"GET /staff/callback", grantRedisCalls, 0, callbackKeycloakCalls},
	} {
		longest := time.Duration(route.redis)*c.RedisTimeout + time.Duration(route.player)*c.PlayerTimeout + time.Duration(route.keycloak)*c.KeycloakTimeout
		if longest >= c.WriteTimeout-answerMargin {
			return fmt.Errorf("BFF_REDIS_TIMEOUT, BFF_PLAYER_TIMEOUT, BFF_KEYCLOAK_TIMEOUT: %s makes %d calls of Redis, %d of player-service and %d of Keycloak, %s in all, which must end before BFF_WRITE_TIMEOUT less %s",
				route.name, route.redis, route.player, route.keycloak, longest, answerMargin)
		}
	}
	return nil
}

// checkOrigin accepts an origin as a browser sends it in the header Origin:
// a scheme, a host and maybe a port, nothing else. Anything more would never
// be equal to what a browser sends, and the origin would let no one in.
func checkOrigin(origin string) error {
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return fmt.Errorf("%q is not an origin like https://app.example.com", origin)
	}
	return nil
}

// parseTrustedProxies reads the trusted proxies: each an address, which
// stands for itself alone, or a network in CIDR notation. None at all is
// an error: the stand always has its proxy.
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
