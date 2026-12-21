// Command kind is the program behind `make kind-load`: it loads the kind
// stand through web-proxy with k6, as a Job in the cluster, and judges the
// run against a profile of load/kind.budgets.json.
//
// steady holds one rate for a long time, after the site is warmed up, and
// judges the memory and goroutines of every process, the restarts, the
// alerts and the money. limit raises the rate of bets step by step and finds
// the last step the stand keeps; scale finds it again at each count of
// wallet-service's replicas. scenario breaks a part of the stand under a
// load; the failure scenarios are written with the stand's own part.
//
// A load run is the laptop's, never CI's: the Job of k6 asks for the core
// of its row of infra/stand.yaml, and scale runs wallet-service at up to
// four replicas. The stand fits the 4-CPU runner of CI only without them,
// and the table counts it so; the node of the laptop has the room.
//
// The program reads Prometheus at a step of its scrape, Alertmanager while
// the run goes on, and the database as the account of the stand, which reads
// every schema and writes none. It writes the report to load/reports/kind-*,
// as JSON and as Markdown. The exit code is 0 when the run held every budget
// and 1 otherwise, or when it could not be made.
//
// The run's rules: PRA-ENG-SOAK-BUDGETS, MEC-SCALING.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	// os.Exit skips deferred calls, so everything that has to be undone is
	// undone inside realMain.
	os.Exit(realMain())
}

// config is what a run is told by make: the flags, and the connection
// string of the account of the stand from the environment, where no
// command line shows it.
type config struct {
	profile        string
	budgets        string
	scenario       string
	clusterName    string
	script         string
	stand          string
	prometheus     string
	alertmanager   string
	reports        string
	diskProbeImage string
	terraform      string
	workloadsLayer string
	postgresDSN    string
	host           hostRule
}

func parseConfig() (config, error) {
	var c config
	flag.StringVar(&c.profile, "profile", "", "profile of the budgets file: steady, limit, scale or scenario")
	flag.StringVar(&c.budgets, "budgets", "load/kind.budgets.json", "file of the profiles and their budgets")
	flag.StringVar(&c.scenario, "name", "", "failure scenario of the profile scenario")
	flag.StringVar(&c.clusterName, "cluster", "pocketbook", "name of the kind cluster")
	flag.StringVar(&c.script, "script", "load/kind/bets.js", "script of k6")
	flag.StringVar(&c.stand, "stand", "infra/stand.yaml", "table of the stand, with the resources of k6")
	flag.StringVar(&c.prometheus, "prometheus", "http://127.0.0.1:9090", "Prometheus of the stand")
	flag.StringVar(&c.alertmanager, "alertmanager", "http://127.0.0.1:9093", "Alertmanager of the stand")
	flag.StringVar(&c.reports, "reports", "load/reports", "directory the report is written to")
	flag.StringVar(&c.diskProbeImage, "disk-probe-image", "", "image whose df reads the disk of the Docker VM")
	flag.StringVar(&c.terraform, "terraform", "bin/terraform", "Terraform, which scale applies the third layer with")
	flag.StringVar(&c.workloadsLayer, "workloads-layer", "infra/envs/local/03-workloads", "the third layer of the stand")
	flag.Float64Var(&c.host.QuietLoad, "host-quiet-load", 8, "load average under which the host may start a run")
	flag.Float64Var(&c.host.QuietOthersPct, "host-quiet-others", 150,
		"CPU of the host's programs outside the stand, in percent of one core, under which it may start a run")
	flag.IntVar(&c.host.QuietChecks, "host-quiet-checks", 3, "quiet checks in a row the host passes before a run starts")
	flag.DurationVar(&c.host.QuietEvery, "host-quiet-every", 20*time.Second, "time between the quiet checks")
	flag.DurationVar(&c.host.Wait, "host-wait", time.Hour, "the longest a run waits for a quiet host; past it the run is void")
	flag.DurationVar(&c.host.SampleEvery, "host-sample-every", 15*time.Second, "time between the samples of the host during a run")
	flag.Float64Var(&c.host.VoidOthersPct, "host-void-others", 300,
		"CPU of the programs outside the stand, in percent of one core, that makes a run void when held")
	flag.IntVar(&c.host.VoidSamples, "host-void-samples", 2, "samples in a row above -host-void-others that make a run void")
	flag.Parse()
	c.postgresDSN = os.Getenv("STAND_POSTGRES_DSN")
	switch {
	case flag.NArg() > 0:
		return c, fmt.Errorf("unexpected argument %q", flag.Arg(0))
	case c.profile == "":
		return c, errors.New("-profile is required")
	case c.diskProbeImage == "":
		return c, errors.New("-disk-probe-image is required")
	case c.postgresDSN == "":
		return c, errors.New("STAND_POSTGRES_DSN is not set: make kind-load passes the account of the stand")
	}
	return c, nil
}

// exitVoid is the exit code of a void run, which the programs of the host
// outside the stand made: it is no failure of the stand, and make names the
// code in its error.
const exitVoid = 3

func realMain() int {
	logger := log.New(os.Stdout, "kind-load: ", 0)
	cfg, err := parseConfig()
	if err != nil {
		logger.Print(err)
		return 1
	}
	p, err := loadProfile(cfg.budgets, cfg.profile)
	if err != nil {
		logger.Print(err)
		return 1
	}
	if p.Name == profileScenario {
		logger.Print(runScenario(cfg.scenario))
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	r, err := newRunner(cfg, p, logger)
	if err != nil {
		logger.Print(err)
		return 1
	}
	rep := r.run(ctx)
	path, err := rep.write(cfg.reports)
	if err != nil {
		logger.Printf("write the report: %v", err)
		return 1
	}
	logger.Printf("%s: the report is %s", rep.verdict(), path)
	switch {
	case rep.Void:
		return exitVoid
	case !rep.Passed:
		return 1
	}
	return 0
}

// runScenario breaks the stand by the failure scenario of the name under
// the profile's load. No failure scenario is written yet: they come with
// the stand's part of failures.
func runScenario(name string) error {
	return fmt.Errorf("no failure scenario %q: the stand has none written yet", name)
}
