package chain

import (
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	// StartTimeout is how long the service may take to answer its first
	// /healthz.
	StartTimeout = 15 * time.Second
	// ServiceShutdown is the time the service is given to stop.
	ServiceShutdown = 10 * time.Second
	// StopGrace is how long a process that was asked to stop may take before
	// it is killed. It is longer than ServiceShutdown, so a service that uses
	// its whole deadline still exits by itself and its exit code tells how
	// the stop went.
	StopGrace = ServiceShutdown + 5*time.Second
)

// Config is what the harness is told on its command line.
type Config struct {
	// OwnGroups starts every child in a process group of its own. The demo
	// turns it on, so a Ctrl+C at the terminal reaches only the harness,
	// which stops the children in order. Other runs leave it off: there a
	// Ctrl+C also reaches a child's own children, such as the browsers
	// Playwright starts under pnpm.
	OwnGroups   bool
	Profile     string
	BudgetsPath string
	ScriptPath  string
	ServicePath string
	// ServiceAddr is the address the service is started on.
	ServiceAddr string
	K6Path      string
	// TracesEndpoint is the Collector endpoint the service exports spans to.
	TracesEndpoint string
	// CollectorHealthURL answers with 200 when the stand is up.
	CollectorHealthURL string
	ReportsDir         string
	SampleEvery        time.Duration
	// ReconcileEvery is how often the service is told to check its ledger
	// under the load.
	ReconcileEvery time.Duration
	// ServiceGRPCAddr is the address the gRPC API of the service is started
	// on: the harness places its bets there.
	ServiceGRPCAddr string
	// LinePath and FeedPath are the binaries of line-service and
	// feed-simulator, LineAddr and FeedAddr the addresses they are started
	// on. A profile with a feed starts both.
	LinePath string
	LineAddr string
	FeedPath string
	FeedAddr string
	// LineRemoveAfter and CatalogSyncEvery are what line-service is told: how
	// long a closed market stays in the line, and how often the catalog in
	// Redis is synced. The harness waits by the same numbers at the end of a
	// run.
	LineRemoveAfter  time.Duration
	CatalogSyncEvery time.Duration
	// RedisAddr, RedisUser and RedisPoolSize are how the harness reaches the
	// shared Redis of the stand: the ACL user kept for the load, with the
	// share of the connections kept for it.
	RedisAddr     string
	RedisUser     string
	RedisPoolSize int
	// RedisKeys counts the keys of the server, which RedisUser may not list:
	// inside the container of Redis of the stand, as admin, when nil
	// (adminCount); the tests give the count of their own server.
	RedisKeys measure.KeyCounter
	// The connection strings come from the environment, not from flags: a
	// command line is printed by make and shown by ps.
	//
	// ServiceDSN and WorkerDSN are the two of wallet-service on the stand,
	// through PgBouncer, to its aliases wallet and wallet_worker: the
	// service is given them.
	ServiceDSN string
	WorkerDSN  string
	// WalletSettlementDSN is the third string of wallet-service, to its
	// alias wallet_settlement: the handlers of settlement.events.
	WalletSettlementDSN string
	// SettlementDSN is the one of settlement-service, through PgBouncer to
	// its alias settlement, under its own role: only it is given it.
	SettlementDSN string
	// LoadDSN is the harness's own, through PgBouncer to an alias of its
	// own: by it the harness waits for a run's players to reach the service
	// and checks its bets when it ends, and it cannot take the service's
	// connections.
	LoadDSN string
	// StatsDSN reaches the statistics console of PgBouncer, where the
	// harness reads the pools' waits.
	StatsDSN string
	// The Redis passwords come from the environment for the same reason:
	// RedisPassword belongs to the harness's own user and stays with it,
	// LineRedisPassword to line-service, and only the service the harness
	// starts is given it.
	RedisPassword     string
	LineRedisPassword string
	// LineNamesTTL is LINE_NAMES_TTL of .env, which line-service is given:
	// without it the service would keep the names of the run thirty days,
	// its default, in the shared Redis of the stand.
	LineNamesTTL string
	// KafkaBroker is the address of the Kafka of the stand: the service
	// reads and writes its topics there, and the harness publishes the
	// line and the players and reads the events of the bets.
	KafkaBroker string
	// BFFPath is BFF's binary, BFFAddr its API's address and BFFAdminAddr
	// the address of its /healthz and /metrics. A profile with bets starts
	// it, and every request of the scenario goes through it.
	BFFPath      string
	BFFAddr      string
	BFFAdminAddr string
	// KeycloakURL is the Keycloak of the stand, where a run makes the brand
	// and the users it signs in with.
	KeycloakURL string
	// BFF's secrets come from the environment too: KeycloakSecret is the
	// realm's service account, which the harness keeps to itself, while
	// BFFRedisPassword and TicketKey — BFF's Redis user and the ticket key —
	// reach BFF alone.
	KeycloakSecret   string
	BFFRedisPassword string
	TicketKey        string
	// RealtimePath is the binary of realtime-service, RealtimeAddr its
	// WebSocket's address and RealtimeAdminAddr the address of its /healthz
	// and /metrics; RealtimeOrigins are the origins it allows. A profile
	// with bets starts it after BFF.
	RealtimePath      string
	RealtimeAddr      string
	RealtimeAdminAddr string
	RealtimeOrigins   string
	// SettlementPath is the binary of settlement-service, SettlementAddr the
	// address of its /healthz and /metrics. A profile with bets starts it
	// after wallet-service.
	SettlementPath string
	SettlementAddr string
	// PlayerPath is player-service's binary, PlayerAddr the address of
	// its /healthz and /metrics, and PlayerGRPCAddr its gRPC API's,
	// which BFF calls. A profile with bets starts it before BFF.
	PlayerPath     string
	PlayerAddr     string
	PlayerGRPCAddr string
	// PlayerDSN, PlayerMasterKey and PlayerIndexKey are the secrets of
	// player-service, its connection string and the two secrets of its keys:
	// only it is given them.
	PlayerDSN       string
	PlayerMasterKey string
	PlayerIndexKey  string
	// RealmAdminSecret is the secret of the service account BFF makes and
	// removes the logins of the players with: only BFF is given it.
	RealmAdminSecret string
	// RealmSigninSecret is the secret of the client BFF signs a player in
	// through, by its player_id; only BFF is given it.
	RealmSigninSecret string
	// RealmStaffSecret is the secret of the client the staff signs in to
	// the back-office through, which BFF needs to start; only BFF is given
	// it.
	RealmStaffSecret string
	// ComposeFile and EnvFile are those of the stand: the canary reads the
	// database of Keycloak in its container through docker compose.
	ComposeFile string
	EnvFile     string
	// CanaryDSN is the account of the stand, to PostgreSQL directly: the
	// canary copies every table with it at the end of a run.
	CanaryDSN string
	// SpansDir is where the Collector writes every span, which the canary
	// searches (deploy/compose/otel-collector.yaml).
	SpansDir string
	// NodePath runs the server of the site, SitePath, which a profile with
	// bets starts after BFF; SiteAddr is the address of its pages and
	// SiteAdminAddr of its /healthz and /metrics.
	NodePath      string
	SitePath      string
	SiteAddr      string
	SiteAdminAddr string
	// ProxyURL is web-proxy of the stand, which k6 asks the pages of the
	// site through and the end-to-end tests open them through.
	ProxyURL string
	// E2ECommand runs the end-to-end tests of the web layer, for a profile
	// that has them (`make e2e`): a command and its arguments.
	E2ECommand []string
	// WithoutSite skips the site and its budgets.
	WithoutSite bool
}

// Redis is how the harness reaches the stand's Redis.
func (c Config) Redis() measure.RedisConfig {
	return measure.RedisConfig{
		Addr: c.RedisAddr, User: c.RedisUser, Password: c.RedisPassword, PoolSize: c.RedisPoolSize, Keys: c.RedisKeys,
		ComposeFile: c.ComposeFile, EnvFile: c.EnvFile,
	}
}
