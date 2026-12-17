package chain

import (
	"os"
	"strconv"
	"time"

	"github.com/MoloF/pocketbook/load/soak/profile"
)

// BFFStartTimeout is how long BFF may take to answer its first /healthz: it
// reads the keys of the realm first.
const BFFStartTimeout = 15 * time.Second

// harnessAddressLimit is BFF's limit for one address in a run: far above the
// sign-ins the harness and k6 make in a second.
const harnessAddressLimit = 1000

// e2eUserLimit is BFF's limit for one user under the end-to-end tests. They
// run in parallel as the stand's few staff users, and a screen reads a
// handful of routes at once, so the stand's 20 a second would refuse what
// they check. The smoke and the soak keep 20: their noisy player must get
// 429, and nobody else may (rate_limited_unexpected).
const e2eUserLimit = 200

// BFFEnv is the environment of BFF: the harness's own without any secret but
// BFF's, and with BFF's variables set. BFF_TRUSTED_PROXIES comes from make
// with the address the stand's proxy has on its platform.
func BFFEnv(cfg Config, p profile.Profile) []string {
	env := append(WithoutVariables(os.Environ(), SecretVariables...),
		"BFF_HTTP_ADDR="+cfg.BFFAddr,
		"BFF_ADMIN_ADDR="+cfg.BFFAdminAddr,
		"BFF_PROFILE=dev",
		"BFF_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"BFF_WALLET_GRPC_ADDR="+cfg.ServiceGRPCAddr,
		"BFF_PLAYER_GRPC_ADDR="+cfg.PlayerGRPCAddr,
		"BFF_KEYCLOAK_ADMIN_URL="+cfg.KeycloakURL+"/admin/realms/"+RealmName,
		"BFF_KEYCLOAK_TOKEN_URL="+cfg.KeycloakURL+"/realms/"+RealmName+"/protocol/openid-connect/token",
		"BFF_REDIS_ADDR="+cfg.RedisAddr,
		"BFF_OIDC_ISSUER="+cfg.KeycloakURL+"/realms/"+RealmName,
		"BFF_JWKS_URL="+cfg.KeycloakURL+"/realms/"+RealmName+"/protocol/openid-connect/certs",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		BFFRedisPasswordVariable+"="+cfg.BFFRedisPassword,
		TicketKeyVariable+"="+cfg.TicketKey,
		RealmAdminSecretVariable+"="+cfg.RealmAdminSecret,
		RealmSigninSecretVariable+"="+cfg.RealmSigninSecret,
		RealmStaffSecretVariable+"="+cfg.RealmStaffSecret,
		// The harness, its players and k6 all sign in from 127.0.0.1: the
		// limit of an address, ten a second on the stand, would refuse the
		// sign-ups and the sign-ins of a run, which are not what a run
		// measures. The limit itself is tested in internal/bff.
		"BFF_IP_RATE_LIMIT_PER_SECOND="+strconv.Itoa(harnessAddressLimit),
	)
	if p.EndToEnd {
		env = append(env, "BFF_RATE_LIMIT_PER_SECOND="+strconv.Itoa(e2eUserLimit))
	}
	return env
}
