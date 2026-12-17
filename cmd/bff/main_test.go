package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// theSecrets set the five values that have no default: nothing connects
// or signs with them in these tests.
var theSecrets = []string{"BFF_REDIS_PASSWORD=secret", "REALTIME_TICKET_KEY=0123456789abcdef0123456789abcdef", "KEYCLOAK_BFF_ADMIN_CLIENT_SECRET=realm-secret", "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET=signin-secret", "KEYCLOAK_BFF_STAFF_CLIENT_SECRET=staff-secret"}

// defaultConfig is what the service runs with when the secrets are the only
// variables set: the values of .env.example, but for the profile.
var defaultConfig = bff.Config{
	HTTPAddr:              "127.0.0.1:8084",
	AdminAddr:             "127.0.0.1:8085",
	TracesEndpoint:        "http://localhost:4318/v1/traces",
	ShutdownTimeout:       10 * time.Second,
	Profile:               "prod",
	ReadHeaderTimeout:     2 * time.Second,
	ReadTimeout:           5 * time.Second,
	WriteTimeout:          10 * time.Second,
	IdleTimeout:           time.Minute,
	MaxHeaderBytes:        16384,
	MaxBodyBytes:          16384,
	MaxInFlight:           256,
	OpenMaxInFlight:       32,
	OpenWalletMaxInFlight: 2,
	IPRateLimitPerSecond:  10,
	TrustedProxies:        []string{"127.0.0.1/32"},
	WebOrigins:            []string{"http://brand-a.localhost:8000", "http://brand-b.localhost:8000", "http://bo.localhost:8000"},
	GuestSession:          30 * time.Minute,
	SigninFailuresMax:     5,
	SigninLockout:         15 * time.Minute,
	Issuer:                "http://localhost:8080/realms/pocketbook",
	Audience:              "pocketbook-bff",
	JWKSURL:               "http://localhost:8080/realms/pocketbook/protocol/openid-connect/certs",
	JWKSRefreshInterval:   5 * time.Minute,
	JWKSTimeout:           5 * time.Second,
	WalletAddr:            "127.0.0.1:9081",
	WalletTimeout:         5 * time.Second,
	PlayerAddr:            "127.0.0.1:9089",
	PlayerTimeout:         time.Second,
	KeycloakAdminURL:      "http://localhost:8080/admin/realms/pocketbook",
	KeycloakTokenURL:      "http://localhost:8080/realms/pocketbook/protocol/openid-connect/token",
	KeycloakAdminClient:   "pocketbook-bff-admin",
	KeycloakSigninClient:  "pocketbook-bff-signin",
	KeycloakTimeout:       750 * time.Millisecond,
	KeycloakAuthURL:       "http://localhost:8080/realms/pocketbook/protocol/openid-connect/auth",
	KeycloakLogoutURL:     "http://localhost:8080/realms/pocketbook/protocol/openid-connect/logout",
	KeycloakStaffClient:   "pocketbook-bff-staff",
	StaffRedirectURL:      "http://bo.localhost:8000/api/staff/callback",
	KeycloakStaffSecret:   "staff-secret",
	KeycloakAdminSecret:   "realm-secret",
	KeycloakSigninSecret:  "signin-secret",
	RedisAddr:             "localhost:6379",
	RedisUser:             "bff",
	RedisPassword:         "secret",
	RedisPoolSize:         8,
	RedisTimeout:          time.Second,
	RateLimitPerSecond:    20,
	TicketKey:             "0123456789abcdef0123456789abcdef",
}

func with(variables ...string) []string {
	return append(variables, theSecrets...)
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      bff.Config
		wantInErr string
	}{
		{name: "the secrets alone keep the defaults", environ: theSecrets, want: defaultConfig},
		{name: "no password of Redis", environ: []string{theSecrets[1]}, wantInErr: "BFF_REDIS_PASSWORD"},
		{name: "no key of the tickets", environ: []string{theSecrets[0], theSecrets[2], theSecrets[3], theSecrets[4]}, wantInErr: "REALTIME_TICKET_KEY"},
		{name: "a key of the tickets too short", environ: []string{theSecrets[0], theSecrets[2], theSecrets[3], theSecrets[4], "REALTIME_TICKET_KEY=short"}, wantInErr: "REALTIME_TICKET_KEY"},
		{name: "no secret of the service account of the realm", environ: []string{theSecrets[0], theSecrets[1], theSecrets[3], theSecrets[4]}, wantInErr: "KEYCLOAK_BFF_ADMIN_CLIENT_SECRET"},
		{name: "no secret of the sign-in client of the realm", environ: []string{theSecrets[0], theSecrets[1], theSecrets[2], theSecrets[4]}, wantInErr: "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET"},
		{name: "no secret of the client of the staff", environ: theSecrets[:4], wantInErr: "KEYCLOAK_BFF_STAFF_CLIENT_SECRET"},
		// No pages' origin, or one a browser never sends, and no trusted proxy
		// are refused at the start.
		{name: "no origins of the pages", environ: with("BFF_WEB_ORIGINS=,"), wantInErr: "BFF_WEB_ORIGINS"},
		{name: "an origin with a path", environ: with("BFF_WEB_ORIGINS=http://brand-a.localhost:8000/"), wantInErr: "BFF_WEB_ORIGINS"},
		{name: "no trusted proxy", environ: with("BFF_TRUSTED_PROXIES=,"), wantInErr: "BFF_TRUSTED_PROXIES"},
		{name: "a trusted proxy that is no address", environ: with("BFF_TRUSTED_PROXIES=web-proxy"), wantInErr: "BFF_TRUSTED_PROXIES"},
		{name: "no session of a guest", environ: with("BFF_GUEST_SESSION=0s"), wantInErr: "BFF_GUEST_SESSION: must be positive"},
		{
			name:    "the proxies of the stand on Linux",
			environ: with("BFF_TRUSTED_PROXIES=172.31.250.0/28,127.0.0.1"),
			want: func() bff.Config {
				c := defaultConfig
				c.TrustedProxies = []string{"172.31.250.0/28", "127.0.0.1"}
				return c
			}(),
		},
		{name: "no deadline of a call of player-service", environ: with("BFF_PLAYER_TIMEOUT=0s"), wantInErr: "BFF_PLAYER_TIMEOUT: must be positive"},
		{name: "a call of player-service that outlives the answer", environ: with("BFF_PLAYER_TIMEOUT=9500ms"), wantInErr: "BFF_PLAYER_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		// POST /signup: a 1s Redis call, three 1s player-service calls and
		// seven Keycloak calls end before 10s less 500ms.
		{name: "a sign-up that outlives the answer", environ: with("BFF_KEYCLOAK_TIMEOUT=786ms"), wantInErr: "POST /signup makes 1 calls of Redis, 3 of player-service and 7 of Keycloak, 9.502s in all"},
		{name: "a sign-up that just fits", environ: with("BFF_KEYCLOAK_TIMEOUT=785ms"), want: func() bff.Config {
			cfg := defaultConfig
			cfg.KeycloakTimeout = 785 * time.Millisecond
			return cfg
		}()},
		{name: "no limit of the open routes in flight", environ: with("BFF_OPEN_MAX_IN_FLIGHT=0"), wantInErr: "BFF_OPEN_MAX_IN_FLIGHT: must be positive"},
		{name: "no limit of the calls of the wallet of the open routes", environ: with("BFF_OPEN_WALLET_MAX_IN_FLIGHT=0"), wantInErr: "BFF_OPEN_WALLET_MAX_IN_FLIGHT: must be positive"},
		{name: "no limit of an address", environ: with("BFF_IP_RATE_LIMIT_PER_SECOND=0"), wantInErr: "BFF_IP_RATE_LIMIT_PER_SECOND: must be positive"},
		{name: "no limit of wrong passwords", environ: with("BFF_SIGNIN_FAILURES_MAX=0"), wantInErr: "BFF_SIGNIN_FAILURES_MAX: must be positive"},
		{name: "no time of a lock", environ: with("BFF_SIGNIN_LOCKOUT=0s"), wantInErr: "BFF_SIGNIN_LOCKOUT: must be positive"},
		{name: "no deadline of a call of Keycloak", environ: with("BFF_KEYCLOAK_TIMEOUT=0s"), wantInErr: "BFF_KEYCLOAK_TIMEOUT: must be positive"},
		// Every limit and every time is above zero: zero means "none" to
		// the library that takes it, or lets nothing through.
		{name: "no limit of requests in flight", environ: with("BFF_MAX_IN_FLIGHT=0"), wantInErr: "BFF_MAX_IN_FLIGHT: must be positive"},
		{name: "no limit of the body", environ: with("BFF_MAX_BODY_BYTES=0"), wantInErr: "BFF_MAX_BODY_BYTES: must be positive"},
		{name: "no limit of the headers", environ: with("BFF_MAX_HEADER_BYTES=0"), wantInErr: "BFF_MAX_HEADER_BYTES: must be positive"},
		{name: "no time for the headers", environ: with("BFF_READ_HEADER_TIMEOUT=0s"), wantInErr: "BFF_READ_HEADER_TIMEOUT: must be positive"},
		{name: "no time for the request", environ: with("BFF_READ_TIMEOUT=0s"), wantInErr: "BFF_READ_TIMEOUT: must be positive"},
		{name: "no time for the answer", environ: with("BFF_WRITE_TIMEOUT=0s"), wantInErr: "BFF_WRITE_TIMEOUT: must be positive"},
		{name: "no time for an idle connection", environ: with("BFF_IDLE_TIMEOUT=0s"), wantInErr: "BFF_IDLE_TIMEOUT: must be positive"},
		{name: "no deadline of a call of the wallet", environ: with("BFF_WALLET_TIMEOUT=0s"), wantInErr: "BFF_WALLET_TIMEOUT: must be positive"},
		{name: "a call of the wallet that outlives the answer", environ: with("BFF_WALLET_TIMEOUT=10s"), wantInErr: "BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "a call of the wallet that leaves no time to answer", environ: with("BFF_WALLET_TIMEOUT=9600ms"), wantInErr: "BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "no time to write an answer", environ: with("BFF_WRITE_TIMEOUT=500ms", "BFF_WALLET_TIMEOUT=100ms"), wantInErr: "BFF_WRITE_TIMEOUT: must be longer than 500ms"},
		{name: "a body read after the deadline of the request", environ: with("BFF_READ_TIMEOUT=9500ms"), wantInErr: "BFF_READ_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "a body read just within it", environ: with("BFF_READ_TIMEOUT=9400ms"), want: func() bff.Config {
			c := defaultConfig
			c.ReadTimeout = 9400 * time.Millisecond
			return c
		}()},
		{name: "no pool of Redis", environ: with("BFF_REDIS_POOL_SIZE=0"), wantInErr: "BFF_REDIS_POOL_SIZE: must be positive"},
		{name: "no time for Redis", environ: with("BFF_REDIS_TIMEOUT=0s"), wantInErr: "BFF_REDIS_TIMEOUT: must be positive"},
		{name: "no limit of requests of a player", environ: with("BFF_RATE_LIMIT_PER_SECOND=0"), wantInErr: "BFF_RATE_LIMIT_PER_SECOND: must be positive"},
		{name: "no interval of the keys", environ: with("BFF_JWKS_REFRESH_INTERVAL=0s"), wantInErr: "BFF_JWKS_REFRESH_INTERVAL: must be positive"},
		{name: "no time to read the keys", environ: with("BFF_JWKS_TIMEOUT=0s"), wantInErr: "BFF_JWKS_TIMEOUT: must be positive"},
		{name: "no time to stop", environ: with("BFF_SHUTDOWN_TIMEOUT=0s"), wantInErr: "BFF_SHUTDOWN_TIMEOUT: must be positive"},
		{name: "a profile that is none", environ: with("BFF_PROFILE=staging"), wantInErr: "BFF_PROFILE"},
		{
			name:    "the profile of the stand",
			environ: with("BFF_PROFILE=dev", "BFF_RATE_LIMIT_PER_SECOND=5"),
			want: func() bff.Config {
				c := defaultConfig
				c.Profile, c.RateLimitPerSecond = "dev", 5
				return c
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[bff.Config](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv = %v, want an error about %s", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The configuration comes from the argument, never from the process's
// environment.
func TestConfigFromEnv_onlyItsArgument(t *testing.T) {
	t.Setenv("BFF_REDIS_PASSWORD", "from-the-process")
	t.Setenv("BFF_PROFILE", "dev")
	got, err := svc.ConfigFromEnv[bff.Config](theSecrets)
	if err != nil {
		t.Fatal(err)
	}
	if got.RedisPassword != "secret" || got.Profile != "prod" {
		t.Errorf("ConfigFromEnv read the environment of the process: %+v", got)
	}
}

// The service's defaults are the values of .env.example, which sets every
// variable the service has. Two are the exceptions: the secrets have no
// default in the code, and the stand's profile is dev, while a BFF started
// without BFF_PROFILE gives no free money.
func TestConfigFromEnv_envExample(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	example := map[string]string{}
	var environ []string
	for _, l := range strings.Split(string(data), "\n") {
		if key, value, found := strings.Cut(l, "="); found && !strings.HasPrefix(l, "#") {
			example[key] = value
			environ = append(environ, l)
		}
	}
	defaults, err := svc.ConfigFromEnv[bff.Config]([]string{
		"BFF_REDIS_PASSWORD=" + example["BFF_REDIS_PASSWORD"],
		"REALTIME_TICKET_KEY=" + example["REALTIME_TICKET_KEY"],
		"KEYCLOAK_BFF_ADMIN_CLIENT_SECRET=" + example["KEYCLOAK_BFF_ADMIN_CLIENT_SECRET"],
		"KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET=" + example["KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET"],
		"KEYCLOAK_BFF_STAFF_CLIENT_SECRET=" + example["KEYCLOAK_BFF_STAFF_CLIENT_SECRET"],
	})
	if err != nil {
		t.Fatal(err)
	}
	fromExample, err := svc.ConfigFromEnv[bff.Config](environ)
	if err != nil {
		t.Fatal(err)
	}
	for _, variable := range []string{
		"BFF_HTTP_ADDR", "BFF_ADMIN_ADDR", "BFF_SHUTDOWN_TIMEOUT", "BFF_PROFILE",
		"BFF_READ_HEADER_TIMEOUT", "BFF_READ_TIMEOUT", "BFF_WRITE_TIMEOUT", "BFF_IDLE_TIMEOUT",
		"BFF_MAX_HEADER_BYTES", "BFF_MAX_BODY_BYTES", "BFF_MAX_IN_FLIGHT",
		"BFF_OPEN_MAX_IN_FLIGHT", "BFF_OPEN_WALLET_MAX_IN_FLIGHT", "BFF_IP_RATE_LIMIT_PER_SECOND", "BFF_SIGNIN_FAILURES_MAX", "BFF_SIGNIN_LOCKOUT",
		"BFF_OIDC_ISSUER", "BFF_OIDC_AUDIENCE", "BFF_JWKS_URL", "BFF_JWKS_REFRESH_INTERVAL", "BFF_JWKS_TIMEOUT",
		"BFF_WALLET_GRPC_ADDR", "BFF_WALLET_TIMEOUT", "BFF_PLAYER_GRPC_ADDR", "BFF_PLAYER_TIMEOUT",
		"BFF_KEYCLOAK_ADMIN_URL", "BFF_KEYCLOAK_TOKEN_URL", "BFF_KEYCLOAK_ADMIN_CLIENT_ID", "BFF_KEYCLOAK_SIGNIN_CLIENT_ID", "BFF_KEYCLOAK_TIMEOUT",
		"KEYCLOAK_BFF_ADMIN_CLIENT_SECRET", "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET", "KEYCLOAK_BFF_STAFF_CLIENT_SECRET",
		"BFF_KEYCLOAK_AUTH_URL", "BFF_KEYCLOAK_LOGOUT_URL", "BFF_KEYCLOAK_STAFF_CLIENT_ID", "BFF_STAFF_REDIRECT_URL",
		"BFF_TRUSTED_PROXIES", "BFF_WEB_ORIGINS", "BFF_GUEST_SESSION",
		"BFF_REDIS_ADDR", "BFF_REDIS_USER", "BFF_REDIS_PASSWORD", "BFF_REDIS_POOL_SIZE", "BFF_REDIS_TIMEOUT",
		"BFF_RATE_LIMIT_PER_SECOND", "REALTIME_TICKET_KEY", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	} {
		if example[variable] == "" {
			t.Errorf(".env.example does not set %s", variable)
		}
	}
	if fromExample.Profile != "dev" {
		t.Errorf("BFF_PROFILE of .env.example = %q, want dev: the stand tops players up", fromExample.Profile)
	}
	fromExample.Profile = defaults.Profile
	if !reflect.DeepEqual(defaults, fromExample) {
		t.Errorf("defaults in the code = %+v, .env.example gives %+v", defaults, fromExample)
	}
}
