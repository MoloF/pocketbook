package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// demoProcess is a process the demo started and stops.
type demoProcess struct {
	name, log string
	child     *chain.Child
}

// demoStaff are the staff users of the stand's realm
// (deploy/compose/keycloak/pocketbook-realm.json), by brand.
var demoStaff = []struct{ brand, users string }{
	{"Brand A", "support-a, finance-a, admin-a"},
	{"Brand B", "support-b, finance-b, admin-b"},
}

// staffPasswordVariable names where the stand sets the staff's password; the
// demo prints its name, never its value.
const staffPasswordVariable = "KEYCLOAK_TEST_USER_PASSWORD"

// demo runs the whole system for a person to try by hand (`make demo`):
// the feed paced for people, every service, BFF in its dev profile with the
// test top-up, and the site behind the stand's web-proxy, which serves the
// back-office build too. Nothing loads it and nothing is judged. It runs
// until it is interrupted, then stops everything it started in reverse
// order; a process that exits on its own ends it with an error.
func demo(ctx context.Context, cfg chain.Config, p profile.Profile, logger *log.Logger) error {
	if err := checkDemoEnv(cfg); err != nil {
		return err
	}
	client := harness.NewClient()
	defer client.CloseIdleConnections()
	if err := checkDemoStand(ctx, client, cfg); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.ReportsDir, 0o750); err != nil {
		return fmt.Errorf("create the directory of the logs: %w", err)
	}
	d := &demoRun{
		cfg: cfg, p: p, logger: logger, client: client,
		base: filepath.Join(cfg.ReportsDir, "demo-"+time.Now().UTC().Format("20060102T150405Z")),
	}
	defer d.stop()

	redis, err := measure.OpenRedis(ctx, cfg.Redis())
	if err != nil {
		return err
	}
	defer redis.Close()
	feed, err := chain.Start(ctx, cfg, p, client, redis, d.base, logger)
	if err != nil {
		return err
	}
	defer feed.Halt()
	for _, process := range feed.Processes() {
		d.started = append(d.started, demoProcess{name: process.Name, log: process.Log, child: process.Child})
	}
	if err := d.startServices(ctx); err != nil {
		return err
	}

	lines, err := demoWelcome(cfg, p, d.base)
	if err != nil {
		return err
	}
	for _, line := range lines {
		logger.Print(line)
	}
	return d.wait(ctx)
}

// checkDemoEnv refuses a demo without every connection string and secret
// the services need.
func checkDemoEnv(cfg chain.Config) error {
	for _, needed := range []struct{ value, variable string }{
		{cfg.ServiceDSN, chain.ServiceDSNVariable},
		{cfg.WorkerDSN, chain.WorkerDSNVariable},
		{cfg.WalletSettlementDSN, chain.WalletSettlementDSNVariable},
		{cfg.SettlementDSN, chain.SettlementDSNVariable},
		{cfg.LineRedisPassword, chain.LineRedisPasswordVariable},
		{cfg.RedisPassword, measure.RedisPasswordVariable},
		{cfg.LineNamesTTL, chain.LineNamesTTLVariable},
		{cfg.KeycloakSecret, chain.KeycloakSecretVariable},
		{cfg.BFFRedisPassword, chain.BFFRedisPasswordVariable},
		{cfg.TicketKey, chain.TicketKeyVariable},
		{cfg.RealmAdminSecret, chain.RealmAdminSecretVariable},
		{cfg.RealmSigninSecret, chain.RealmSigninSecretVariable},
		{cfg.RealmStaffSecret, chain.RealmStaffSecretVariable},
		{cfg.PlayerDSN, chain.PlayerDSNVariable},
		{cfg.PlayerMasterKey, chain.PlayerMasterKeyVariable},
		{cfg.PlayerIndexKey, chain.PlayerIndexKeyVariable},
	} {
		if needed.value == "" {
			return fmt.Errorf("the demo needs %s: `make demo` takes it from .env", needed.variable)
		}
	}
	return nil
}

// checkDemoStand refuses to run without the stand's Collector, or beside a
// service left running.
func checkDemoStand(ctx context.Context, client *http.Client, cfg chain.Config) error {
	if err := harness.Answers(ctx, client, cfg.CollectorHealthURL); err != nil {
		return fmt.Errorf("the stand is not up, run `make up` first: its Collector does not answer: %w", err)
	}
	for _, addr := range []struct{ name, addr string }{
		{measure.WalletProcess, cfg.ServiceAddr}, {measure.LineProcess, cfg.LineAddr}, {measure.FeedProcess, cfg.FeedAddr},
		{measure.BFFProcess, cfg.BFFAdminAddr}, {measure.PlayerProcess, cfg.PlayerAddr}, {measure.SettlementProcess, cfg.SettlementAddr},
	} {
		base, err := chain.LocalURL(addr.addr)
		if err != nil {
			return err
		}
		if harness.Answers(ctx, client, base+"/healthz") == nil {
			return fmt.Errorf("something already answers at %s: stop the %s running there", base, addr.name)
		}
	}
	return nil
}

// demoRun is a running demo and the processes it started, in order.
type demoRun struct {
	cfg     chain.Config
	p       profile.Profile
	logger  *log.Logger
	client  *http.Client
	base    string
	started []demoProcess
	stopped bool
}

// startServices starts the services after the feed chain, each once the
// one it needs answers.
func (d *demoRun) startServices(ctx context.Context) error {
	cfg := d.cfg
	if err := d.startReady(ctx, measure.WalletProcess, "-wallet.log", chain.ServiceEnv(cfg), cfg.ServicePath,
		cfg.ServiceAddr, chain.StartTimeout); err != nil {
		return err
	}
	d.logger.Printf("wallet-service is up on %s and %s, its log is %s", cfg.ServiceAddr, cfg.ServiceGRPCAddr, d.base+"-wallet.log")

	player, _, err := chain.StartPlayer(ctx, cfg, d.client, d.base+"-player.log", d.logger)
	if err != nil {
		return err
	}
	d.started = append(d.started, demoProcess{measure.PlayerProcess, d.base + "-player.log", player})

	bffURL, err := chain.LocalURL(cfg.BFFAddr)
	if err != nil {
		return err
	}
	if err := d.startReady(ctx, measure.BFFProcess, "-bff.log", chain.BFFEnv(cfg, d.p), cfg.BFFPath,
		cfg.BFFAdminAddr, chain.BFFStartTimeout); err != nil {
		return err
	}
	d.logger.Printf("BFF is up on %s in its dev profile, its log is %s", cfg.BFFAddr, d.base+"-bff.log")

	settlement, _, err := chain.StartSettlement(ctx, cfg, d.client, d.base+"-settlement.log", d.logger)
	if err != nil {
		return err
	}
	d.started = append(d.started, demoProcess{measure.SettlementProcess, d.base + "-settlement.log", settlement})

	if err := d.startReady(ctx, measure.RealtimeProcess, "-realtime.log", chain.RealtimeEnv(cfg), cfg.RealtimePath,
		cfg.RealtimeAdminAddr, load.RealtimeStartTimeout); err != nil {
		return err
	}
	d.logger.Printf("realtime-service is up on %s, its log is %s", cfg.RealtimeAddr, d.base+"-realtime.log")

	site, err := chain.StartSite(ctx, cfg, d.client, d.base, bffURL, d.logger)
	if err != nil {
		return err
	}
	d.started = append(d.started, demoProcess{measure.SiteProcess, site.Log, site.Child})
	return nil
}

// startReady starts program with its log at the demo's base and logSuffix,
// and waits for /healthz at healthAddr.
func (d *demoRun) startReady(ctx context.Context, name, logSuffix string, env []string, program, healthAddr string, limit time.Duration) error {
	healthURL, err := chain.LocalURL(healthAddr)
	if err != nil {
		return err
	}
	logPath := d.base + logSuffix
	c, err := chain.StartChild(logPath, chain.StopGrace, d.cfg.OwnGroups, env, program)
	if err != nil {
		return err
	}
	d.started = append(d.started, demoProcess{name: name, log: logPath, child: c})
	if err := chain.WaitReady(ctx, d.client, c, name, healthURL+"/healthz", limit); err != nil {
		return fmt.Errorf("%w; its log is %s", err, logPath)
	}
	return nil
}

// wait runs the demo until it is interrupted, or until a process exits on
// its own.
func (d *demoRun) wait(ctx context.Context) error {
	ended := make(chan demoProcess, len(d.started))
	for _, process := range d.started {
		go func() {
			<-process.child.Exited()
			ended <- process
		}()
	}
	select {
	case <-ctx.Done():
		d.logger.Print("stopping the demo")
		if unclean := d.stop(); len(unclean) > 0 {
			return fmt.Errorf("the demo stopped, but not cleanly: %v", unclean)
		}
		d.logger.Print("the demo stopped: every process it started has exited cleanly")
		return nil
	case gone := <-ended:
		return errors.New(gone.name + " exited on its own: " + gone.child.Ending() + "; its log is " + gone.log)
	}
}

// stop stops what the demo started, last first, once; it returns the
// processes that did not exit cleanly.
func (d *demoRun) stop() []string {
	if d.stopped {
		return nil
	}
	d.stopped = true
	var unclean []string
	for i := len(d.started) - 1; i >= 0; i-- {
		process := d.started[i]
		process.child.Halt()
		if code := process.child.ExitCode(); code != 0 {
			unclean = append(unclean, fmt.Sprintf("%s: %s, its log is %s", process.name, process.child.Ending(), process.log))
		}
	}
	return unclean
}

// demoWelcome is what the demo prints once it runs: where the site and the
// back-office are, who signs in, and how fast a match goes.
func demoWelcome(cfg chain.Config, p profile.Profile, base string) ([]string, error) {
	proxy, err := url.Parse(cfg.ProxyURL)
	if err != nil {
		return nil, fmt.Errorf("the address of web-proxy %q: %w", cfg.ProxyURL, err)
	}
	at := func(host string) string { return "http://" + host + ":" + proxy.Port() }
	lines := []string{"the demo runs; stop it with Ctrl+C"}
	for i, host := range chain.SiteBrandHosts {
		lines = append(lines, fmt.Sprintf("the site of %s: %s", demoStaff[i].brand, at(host)))
	}
	lines = append(lines, "the back-office: "+at("bo.localhost"))
	for _, staff := range demoStaff {
		lines = append(lines, fmt.Sprintf("staff of %s: %s", staff.brand, staff.users))
	}
	lines = append(lines,
		"staff of every brand: root, who picks the brand in the menu",
		fmt.Sprintf("the staff's password is %s in .env", staffPasswordVariable),
		"a player signs up on a site with «Зарегистрироваться», tops up with «Пополнить» (test money) and bets from the line",
		fmt.Sprintf("a match comes into the line %s before it starts and is live %s; its bets are settled when it ends",
			p.MatchLifetime()-p.DemoLive(), p.DemoLive()),
		"the logs are "+base+"-*.log",
	)
	return lines, nil
}
