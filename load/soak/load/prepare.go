package load

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// lineWait is how long the first odds of the feed have to become a line the
// harness can place a bet against.
const lineWait = 30 * time.Second

// PoolSize is the size of the pool of the harness: it waits for the
// players and checks the bets, one query at a time.
const PoolSize = 2

// Bets is everything a run's bets work with: player-service and BFF, the
// run's realm users, the bet and player traffic, the voids, and the readers
// that check what they caused.
type Bets struct {
	load      *betLoad
	events    *eventWatch
	pool      *pgxpool.Pool
	conn      *grpc.ClientConn
	stopWatch context.CancelFunc
	watchDone chan struct{}
	// Restore is how long the service took to open to bets: from its start
	// to SERVING on its gRPC health service.
	Restore time.Duration

	// Player is player-service's process, PlayerLog its log; playerWatch
	// reads player.events, me is the /me traffic.
	Player      *chain.Child
	PlayerLog   string
	playerWatch *playerWatch
	stopPlayers context.CancelFunc
	playersDone chan struct{}
	me          *meRun

	// realm holds the run's brand and users in Keycloak, and keeps their
	// tokens fresh until stopRenew.
	realm      *realm
	stopRenew  context.CancelFunc
	renewDone  chan struct{}
	renewError error
	// BFF is BFF's process, BFFURL its API and bffLog its log.
	BFF    *chain.Child
	BFFURL string
	bffLog string
	// catalogUsers are the users k6 asks for the catalog as.
	catalogUsers []string
	// Players are the IDs of the players the run publishes, the
	// realtime-service clients; Probe is the user its probes connect as.
	Players []string
	Probe   string
	// bffClient sends the scenario's requests to BFF. It keeps a connection
	// for every request that may run at once, so that the requests do not
	// open a connection each.
	bffClient *http.Client
	// voids voids some bets as a member of staff, from the bets' start until
	// the settlement is judged.
	voids     *voids
	stopVoids context.CancelFunc
	voidsDone chan struct{}

	// own are the users the harness makes in the realm itself, api the
	// service's REST API as the bets call it, and tally what they come to.
	own   runUsers
	api   *restWallet
	tally *betTally
}

// Run places the bets at the profile's rates for length, or until ctx ends.
func (b *Bets) Run(ctx context.Context, p profile.Profile, length time.Duration) {
	b.load.run(ctx, p, length)
}

// DrainEvents waits for the events of the bets accepted and the deposits
// made so far; it fails only when ctx ends first.
func (b *Bets) DrainEvents(ctx context.Context) error {
	return b.events.drain(ctx, b.tally.acceptedBets(), b.tally.depositCount())
}

// JudgePlayers checks what the players' /me calls changed against
// player.events and the service's projection.
func (b *Bets) JudgePlayers(ctx context.Context) (measure.PlayerMeasured, error) {
	return b.me.judge(ctx, b.playerWatch, b.pool)
}

// PlayerFailures are the reasons the players fail the run beyond their
// budgets.
func (b *Bets) PlayerFailures() []string {
	return b.me.playerFailures()
}

// VoidFailures are the voids and manual settlements that did not go
// through.
func (b *Bets) VoidFailures() []string {
	return b.voids.failures()
}

// CatalogUsers is what k6 signs its users in with, in the form of
// catalogUsers.
func (b *Bets) CatalogUsers() string {
	return catalogUsers(b.realm, b.catalogUsers)
}

// Brand is the run's brand: its organization's ID in Keycloak.
func (b *Bets) Brand() string {
	return b.realm.Brand
}

// PrepareBets waits for the service to take bets, makes the run's brand and
// users in Keycloak, starts player-service and BFF, begins to read the
// events, registers the players with token as the marker of their personal
// data, gives them their money and waits for a line to place a bet against.
// pool is the harness's own connection pool; feed is the chain of the feed,
// which samples BFF and player-service from then on. On an error nothing is
// left open.
func PrepareBets(
	ctx context.Context, cfg chain.Config, p profile.Profile, client *http.Client, base string,
	service *chain.Child, pool *pgxpool.Pool, feed *chain.Run, token string, serviceStarted time.Time,
	logger *log.Logger,
) (prepared *Bets, err error) {
	b := &Bets{pool: pool, bffLog: base + "-bff.log", PlayerLog: base + "-player.log"}
	defer func() {
		if err != nil {
			b.Close()
		}
	}()
	if err := b.waitForService(ctx, cfg, service, serviceStarted); err != nil {
		return nil, err
	}
	if err := requireSecrets(cfg, p.Name); err != nil {
		return nil, err
	}
	name, err := b.openRealm(ctx, cfg, client, feed.Seed(), logger)
	if err != nil {
		return nil, err
	}
	if err := b.startServices(ctx, cfg, p, client, feed, logger); err != nil {
		return nil, err
	}
	brand, err := uuid.Parse(b.realm.Brand)
	if err != nil {
		return nil, fmt.Errorf("the organization of the run: %w", err)
	}
	if err := b.watchEvents(ctx, cfg.KafkaBroker, brand); err != nil {
		return nil, err
	}
	b.bffClient = newBFFClient()
	b.api = &restWallet{
		url: b.BFFURL, client: b.bffClient, realm: b.realm,
		support: b.own.support, finance: b.own.finance, admin: b.own.admin,
	}
	// The brand of the run gets its settings, so that every bet and deposit
	// reads the currency row of its brand, as on a site.
	if err := setRunBrand(ctx, b.api, name); err != nil {
		return nil, err
	}
	b.tally = newBetTally()
	b.realm.renewThrough(b.BFFURL, b.bffClient, b.tally)
	noisy, err := b.signUpPlayers(ctx, brand, token, name, p.Rate)
	if err != nil {
		return nil, err
	}
	if err := b.startBetLoad(ctx, brand, feed.Watch(), noisy); err != nil {
		return nil, err
	}
	b.startVoiding(brand)
	logger.Printf("the bets of the brand %s: %d selections of the line, %d players in %v",
		brand, feed.Watch().Selections(), profile.PlayerCount, profile.ScenarioCurrencies)
	return b, nil
}

// waitForService opens the gRPC client of the service and waits until it
// takes bets, then notes how long it took from its start.
func (b *Bets) waitForService(ctx context.Context, cfg chain.Config, service *chain.Child, started time.Time) error {
	conn, err := grpc.NewClient(cfg.ServiceGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("the gRPC client of the service: %w", err)
	}
	b.conn = conn
	if err := waitServing(ctx, healthpb.NewHealthClient(conn), service); err != nil {
		return err
	}
	b.Restore = time.Since(started)
	return nil
}

// requireSecrets refuses a run whose profile places bets through BFF while
// a secret of the chain is missing.
func requireSecrets(cfg chain.Config, profileName string) error {
	for _, needed := range []struct{ value, variable string }{
		{cfg.KeycloakSecret, chain.KeycloakSecretVariable},
		{cfg.BFFRedisPassword, chain.BFFRedisPasswordVariable},
		{cfg.TicketKey, chain.TicketKeyVariable},
		{cfg.RealmAdminSecret, chain.RealmAdminSecretVariable},
		{cfg.RealmSigninSecret, chain.RealmSigninSecretVariable},
		{cfg.RealmStaffSecret, chain.RealmStaffSecretVariable},
		{cfg.PlayerDSN, chain.PlayerDSNVariable},
		{cfg.PlayerMasterKey, chain.PlayerMasterKeyVariable},
		{cfg.PlayerIndexKey, chain.PlayerIndexKeyVariable},
		{cfg.CanaryDSN, canary.DSNVariable},
	} {
		if needed.value == "" {
			return fmt.Errorf("profile %s places bets through BFF and %s is not set: `make load` takes it from .env", profileName, needed.variable)
		}
	}
	return nil
}

// runUsers are the users the harness makes in the realm itself: players that
// never register, so that the service does not know them, a user who reads
// as support, a member of staff of finance and an admin, who gives the brand
// its settings. Each is an opaque login of a UUID v7 and nothing personal.
type runUsers struct {
	strangers               []string
	support, finance, admin string
}

// openRealm makes the brand of the run — an organization of the realm whose
// members its users are — and keeps their tokens fresh until the run ends.
// BFF takes the player from the sub of a token, which is the user name, and
// the brand from its organization. It returns the name of the run.
func (b *Bets) openRealm(ctx context.Context, cfg chain.Config, client *http.Client, seed uint64, logger *log.Logger) (string, error) {
	b.realm = newRealm(cfg.KeycloakURL, cfg.KeycloakSecret, cfg.RealmSigninSecret, client)
	// Every token is first renewed at a point of its period the run's seed
	// draws, so that the renewals of the users, who all sign in here, come at
	// a steady rate over the run (firstRenewal).
	b.realm.seedRenewals(seed)
	name := "run-" + time.Now().UTC().Format("20060102t150405")
	users, err := b.realm.open(ctx, name, []userGroup{
		{count: strangerCount, path: playersGroup},
		{count: 1, path: supportsGroup},
		{count: 1, path: financesGroup},
		{count: 1, path: adminsGroup},
	})
	if err != nil {
		return "", fmt.Errorf("the users of the run in Keycloak: %w", err)
	}
	b.own = runUsers{strangers: users[0], support: users[1][0], finance: users[2][0], admin: users[3][0]}
	var renewCtx context.Context
	renewCtx, b.stopRenew = context.WithCancel(context.Background())
	b.renewDone = make(chan struct{})
	go func() {
		defer close(b.renewDone)
		b.realm.renew(renewCtx, func(err error) {
			if b.renewError == nil {
				b.renewError = err
			}
		})
	}()
	logger.Printf("the brand %s of the run in Keycloak: %d users", b.realm.Brand, len(b.realm.users))
	return name, nil
}

// startServices starts player-service and then BFF, which calls it, and
// waits for each to answer its /healthz.
func (b *Bets) startServices(ctx context.Context, cfg chain.Config, p profile.Profile, client *http.Client, feed *chain.Run, logger *log.Logger) error {
	bffURL, err := chain.LocalURL(cfg.BFFAddr)
	if err != nil {
		return err
	}
	adminURL, err := chain.LocalURL(cfg.BFFAdminAddr)
	if err != nil {
		return err
	}
	var playerMetricsURL string
	if b.Player, playerMetricsURL, err = chain.StartPlayer(ctx, cfg, client, b.PlayerLog, logger); err != nil {
		return err
	}
	feed.SamplePlayer(playerMetricsURL)
	if b.BFF, err = chain.StartChild(b.bffLog, chain.StopGrace, cfg.OwnGroups, chain.BFFEnv(cfg, p), cfg.BFFPath); err != nil {
		return err
	}
	if err := chain.WaitReady(ctx, client, b.BFF, measure.BFFProcess, adminURL+"/healthz", chain.BFFStartTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, b.bffLog)
	}
	b.BFFURL = bffURL
	feed.SampleBFF(adminURL + "/metrics")
	logger.Printf("BFF is up on %s, its log is %s", cfg.BFFAddr, b.bffLog)
	return nil
}

// watchEvents begins to read the bet and the player events, each from the
// ends of its topics and in a goroutine of its own, before the first
// registration.
func (b *Bets) watchEvents(ctx context.Context, broker string, brand uuid.UUID) error {
	events, err := startEventWatch(ctx, broker, brand.String())
	if err != nil {
		return err
	}
	b.events = events
	var watchCtx context.Context
	watchCtx, b.stopWatch = context.WithCancel(context.Background())
	b.watchDone = make(chan struct{})
	go func() {
		defer close(b.watchDone)
		b.events.run(watchCtx)
	}()
	players, err := startPlayerWatch(ctx, broker, brand.String())
	if err != nil {
		return err
	}
	b.playerWatch = players
	var playersCtx context.Context
	playersCtx, b.stopPlayers = context.WithCancel(context.Background())
	b.playersDone = make(chan struct{})
	go func() {
		defer close(b.playersDone)
		b.playerWatch.run(playersCtx)
	}()
	return nil
}

// signUpPlayers signs the players of the run up through BFF, which makes
// their logins: the players of the bets, the erasers, the noisy player, the
// users k6 asks for the catalog as and the probe of realtime-service. It
// returns the noisy player.
func (b *Bets) signUpPlayers(ctx context.Context, brand uuid.UUID, token, name string, rate int) (string, error) {
	catalogCount := catalogUserCount(rate)
	// The other players: the noisy one, the users of k6, the probe.
	b.me = newMeRun(b.BFFURL, b.bffClient, b.realm, brand, token, name, b.tally, 1+catalogCount+1)
	if err := b.me.signUp(ctx); err != nil {
		return "", fmt.Errorf("sign the players of the run up: %w", err)
	}
	b.Players = b.me.playerIDs()
	others := b.me.otherIDs()
	b.catalogUsers, b.Probe = others[1:1+catalogCount], others[1+catalogCount]
	return others[0], nil
}

// startBetLoad wires the bets of the run, gives every player its money and
// waits for the projection of the service and for a line to bet against.
func (b *Bets) startBetLoad(ctx context.Context, brand uuid.UUID, line *measure.LineWatch, noisy string) error {
	access := &probes{url: b.BFFURL, client: b.bffClient, realm: b.realm, support: b.own.support, noisy: noisy}
	b.load = newBetLoad(b.api, brand, line, b.tally, uuids(b.Players), uuids(b.own.strangers))
	b.load.wallet, b.load.probes, b.load.me, b.load.pool = b.api, access, b.me, b.pool
	if err := b.load.seed(ctx); err != nil {
		return fmt.Errorf("seed the players of the run: %w", err)
	}
	if err := waitForPlayers(ctx, b.pool, brand, b.me.registered()); err != nil {
		return err
	}
	// A bet needs a selection to be placed on: the first odds of the feed
	// have to have become a line by now.
	return b.load.line.WaitForTheLine(ctx, lineWait)
}

// startVoiding voids and settles bets by hand beside the bets, until the
// settlement is judged.
func (b *Bets) startVoiding(brand uuid.UUID) {
	b.voids = &voids{api: b.api, brand: brand.String(), tally: b.load.Tally, events: b.events}
	var voidsCtx context.Context
	voidsCtx, b.stopVoids = context.WithCancel(context.Background())
	b.voidsDone = make(chan struct{})
	go func() {
		defer close(b.voidsDone)
		b.voids.run(voidsCtx)
	}()
}

// runBrandSettings are a run brand's settings: every currency the scenario
// uses, enabled, with two decimals and the stand's configured bounds, 1 to
// 1000, so that a bet of the scenario is answered as it was without them and
// a stake outside the bounds still gets LIMIT_EXCEEDED. The domain is the run
// organization's.
func runBrandSettings(name string) *walletv1.Brand {
	brand := &walletv1.Brand{
		Name: name, Domain: name + ".test", Region: "EU", Locale: "en-IE", Theme: "nord",
		Operator: "Load run", License: "Load run", AcceptHigherOdds: true,
	}
	for i, currency := range profile.ScenarioCurrencies {
		brand.Currencies = append(brand.Currencies, &walletv1.BrandCurrency{
			Currency: currency, Decimals: 2, StakeMin: "1", StakeMax: "1000", Enabled: true, IsDefault: i == 0,
		})
	}
	return brand
}

// setRunBrand gives the brand of the run its settings through PUT
// /admin/brand, version 0, as its admin, and reads them back as support.
func setRunBrand(ctx context.Context, api *restWallet, name string) error {
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	written, err := api.UpdateBrand(callCtx, &walletv1.UpdateBrandRequest{Brand: runBrandSettings(name), Version: 0})
	if err != nil {
		return fmt.Errorf("the settings of the brand of the run: %w", err)
	}
	read, err := api.GetBrand(callCtx, &walletv1.GetBrandRequest{})
	if err != nil {
		return fmt.Errorf("the settings of the brand of the run, read back: %w", err)
	}
	if written.GetBrand().GetVersion() != 1 || read.GetBrand().GetVersion() != 1 ||
		len(read.GetBrand().GetCurrencies()) != len(profile.ScenarioCurrencies) {
		return fmt.Errorf("the settings of the brand of the run are %v, want version 1 with the %d currencies of the scenario",
			read.GetBrand(), len(profile.ScenarioCurrencies))
	}
	return nil
}

// waitServing returns nil once the health service of the service says it
// takes bets: it has read the line of the stand.
func waitServing(ctx context.Context, health healthpb.HealthClient, service *chain.Child) error {
	limit := time.NewTimer(chain.StartTimeout)
	defer limit.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()
	for {
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		response, err := health.Check(checkCtx, &healthpb.HealthCheckRequest{Service: walletv1.WalletService_ServiceDesc.ServiceName})
		cancel()
		if err == nil && response.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			return nil
		}
		select {
		case <-retry.C:
		case <-service.Exited():
			return fmt.Errorf("the service exited before it took bets: %s", service.Ending())
		case <-limit.C:
			return fmt.Errorf("the service did not take bets within %s: its gRPC health says %s", chain.StartTimeout, response.GetStatus())
		case <-ctx.Done():
			return errors.New("interrupted while the service was starting")
		}
	}
}

// uuids reads the ids of the users of the run: Keycloak makes them UUIDs.
func uuids(ids []string) []uuid.UUID {
	parsed := make([]uuid.UUID, len(ids))
	for i, id := range ids {
		parsed[i] = uuid.MustParse(id)
	}
	return parsed
}

// StopBFF stops BFF; the run judges how it stopped.
func (b *Bets) StopBFF() {
	if b.BFF != nil {
		b.BFF.Halt()
	}
}

// BFFFailures are the reasons BFF and the realm fail the run: BFF that did
// not stop cleanly, a token that could not be renewed.
func (b *Bets) BFFFailures() []string {
	var failures []string
	if b.BFF != nil && !b.BFF.HasExited() {
		b.BFF.Halt()
	}
	if b.BFF != nil && b.BFF.ExitCode() != 0 {
		failures = append(failures, fmt.Sprintf("BFF did not stop cleanly within %s: %s; its log is %s", chain.StopGrace, b.BFF.Ending(), b.bffLog))
	}
	if b.stopRenew != nil {
		b.stopRenew()
		<-b.renewDone
	}
	if b.renewError != nil {
		failures = append(failures, b.renewError.Error())
	}
	return failures
}

// Judge measures the bets once the load and the events have ended, and
// checks the database. coverage also fails the run for every rule of the
// scenario no bet reached; a run of the end-to-end tests is too light and
// short to reach them all, and judges the money only.
func (b *Bets) Judge(ctx context.Context, coverage bool) (measure.BetsOutcome, []string) {
	accepted := b.load.Tally.acceptedBets()
	violations, first, err := checkBets(ctx, b.pool, b.load.brand, accepted)
	if err != nil {
		return b.load.outcome(b.events.judge(accepted, b.load.Tally.depositCount())), []string{err.Error()}
	}
	b.load.Tally.violations(violations, first)
	measured := b.load.outcome(b.events.judge(accepted, b.load.Tally.depositCount()))
	if !coverage {
		return measured, nil
	}
	return measured, measured.Failures()
}

// stopVoiding stops the voids; it may be called more than once.
func (b *Bets) stopVoiding() {
	if b.stopVoids != nil {
		b.stopVoids()
		<-b.voidsDone
		b.stopVoids = nil
	}
}

// Close stops what PrepareBets started; what it did not get to is skipped.
// The pool of connections is not its own and stays open: the run opened it
// and closes it. The users and the brand of the run leave the realm.
func (b *Bets) Close() {
	b.stopVoiding()
	if b.bffClient != nil {
		b.bffClient.CloseIdleConnections()
	}
	b.StopBFF()
	if b.stopRenew != nil {
		b.stopRenew()
		<-b.renewDone
		b.stopRenew = nil
	}
	if b.realm != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := b.realm.close(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "load: the users of the run were not all removed from Keycloak: %v\n", err)
		}
	}
	if b.stopWatch != nil {
		b.stopWatch()
		<-b.watchDone
	}
	if b.events != nil {
		b.events.stop()
	}
	if b.stopPlayers != nil {
		b.stopPlayers()
		<-b.playersDone
		b.stopPlayers = nil
	}
	if b.playerWatch != nil {
		b.playerWatch.stop()
	}
	if b.Player != nil {
		b.Player.Halt()
	}
	if b.conn != nil {
		_ = b.conn.Close()
	}
}
