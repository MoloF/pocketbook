package bff

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// newJWKSServer serves a realm's one signing key.
func newJWKSServer(t *testing.T) *httptest.Server {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	set := jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test-key", Algorithm: string(jose.RS256), Use: "sig"}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(set)
	}))
	t.Cleanup(server.Close)
	return server
}

// testConfig is the service's defaults with the tests' secrets, a realm at
// jwksURL and nothing listening behind the other addresses.
func testConfig(jwksURL string) Config {
	return Config{
		HTTPAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0", ShutdownTimeout: 10 * time.Second, Profile: profileDev,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute,
		MaxHeaderBytes: 16384, MaxBodyBytes: 16384, MaxInFlight: 256, OpenMaxInFlight: 32, OpenWalletMaxInFlight: 2,
		IPRateLimitPerSecond: 10, TrustedProxies: []string{"127.0.0.1/32"}, WebOrigins: []string{"http://bo.localhost:8000"},
		GuestSession: 30 * time.Minute, SigninFailuresMax: 5, SigninLockout: 15 * time.Minute,
		Issuer: "https://keycloak.test/realms/pocketbook", Audience: "pocketbook-bff",
		JWKSURL: jwksURL, JWKSRefreshInterval: 5 * time.Minute, JWKSTimeout: 5 * time.Second,
		WalletAddr: "127.0.0.1:1", WalletTimeout: 5 * time.Second, PlayerAddr: "127.0.0.1:1", PlayerTimeout: time.Second,
		KeycloakAdminURL: "http://127.0.0.1:1/admin/realms/pocketbook", KeycloakTokenURL: "http://127.0.0.1:1/token",
		KeycloakAdminClient: "pocketbook-bff-admin", KeycloakSigninClient: "pocketbook-bff-signin", KeycloakTimeout: 750 * time.Millisecond,
		KeycloakAuthURL: "http://keycloak.test/auth", KeycloakLogoutURL: "http://127.0.0.1:1/logout",
		KeycloakStaffClient: "pocketbook-bff-staff", StaffRedirectURL: "http://bo.localhost:8000/api/staff/callback",
		KeycloakAdminSecret: "realm-secret", KeycloakSigninSecret: "signin-secret", KeycloakStaffSecret: "staff-secret",
		RedisAddr: "127.0.0.1:1", RedisUser: "bff", RedisPassword: "redis-secret", RedisPoolSize: 8, RedisTimeout: time.Second,
		RateLimitPerSecond: 20, TicketKey: "0123456789abcdef0123456789abcdef",
	}
}
