package chain

import (
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
)

// The variables a run's secrets come in, to the harness from make. They are
// all listed here, and SecretVariables holds every one of them, because a
// process is given the few it needs and never another: the environment the
// harness runs with is stripped of them all, and each *Env puts back what
// its process may see.
//
// The connection strings of wallet-service, which the harness passes on to
// the service, and its own, which reaches no service.
const (
	ServiceDSNVariable          = "WALLET_POSTGRES_DSN"
	WorkerDSNVariable           = "WALLET_WORKER_POSTGRES_DSN"
	WalletSettlementDSNVariable = "WALLET_SETTLEMENT_POSTGRES_DSN"
	LoadDSNVariable             = "WALLET_LOAD_POSTGRES_DSN"
)

// The connection string of settlement-service and those of player-service,
// each under its own role: only the service it belongs to is given it.
const (
	SettlementDSNVariable   = "SETTLEMENT_POSTGRES_DSN"
	PlayerDSNVariable       = "PLAYER_POSTGRES_DSN"
	PlayerMasterKeyVariable = "PLAYER_MASTER_KEY"
	PlayerIndexKeyVariable  = "PLAYER_BLIND_INDEX_KEY"
)

// LineRedisPasswordVariable is the password of line-service's Redis user;
// the harness keeps its own.
const LineRedisPasswordVariable = "LINE_REDIS_PASSWORD"

// LineNamesTTLVariable is no secret: it is how long the names of the
// history a run writes stay in the shared Redis of the stand. Without it
// line-service would keep them thirty days, its default.
const LineNamesTTLVariable = "LINE_NAMES_TTL"

// What BFF is given and nothing else is: its Redis user's password,
// realtime-service's ticket key and its own three client secrets in the
// realm. KeycloakSecretVariable is the service account the harness makes a
// run's brand and users with, and it stays with the harness.
const (
	BFFRedisPasswordVariable  = "BFF_REDIS_PASSWORD"
	TicketKeyVariable         = "REALTIME_TICKET_KEY"
	RealmAdminSecretVariable  = "KEYCLOAK_BFF_ADMIN_CLIENT_SECRET"
	RealmSigninSecretVariable = "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET"
	RealmStaffSecretVariable  = "KEYCLOAK_BFF_STAFF_CLIENT_SECRET"
	KeycloakSecretVariable    = "KEYCLOAK_LOAD_CLIENT_SECRET"
)

// SecretVariables are all of them: a process is given the ones it needs and
// never another.
var SecretVariables = []string{
	ServiceDSNVariable, WorkerDSNVariable, WalletSettlementDSNVariable, LoadDSNVariable, measure.StatsDSNVariable,
	SettlementDSNVariable, PlayerDSNVariable, canary.DSNVariable,
	LineRedisPasswordVariable, measure.RedisPasswordVariable,
	KeycloakSecretVariable, BFFRedisPasswordVariable, TicketKeyVariable, RealmAdminSecretVariable, RealmSigninSecretVariable,
	RealmStaffSecretVariable, PlayerMasterKeyVariable, PlayerIndexKeyVariable,
}

// WithoutVariables returns environ, a list of KEY=value strings, without
// the given variables, wherever and however often they are set.
func WithoutVariables(environ []string, variables ...string) []string {
	kept := make([]string, 0, len(environ))
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if !slices.Contains(variables, name) {
			kept = append(kept, entry)
		}
	}
	return kept
}
