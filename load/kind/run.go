package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	soakreport "github.com/MoloF/pocketbook/load/soak/report"
)

// setupDeadline is the longest the setup of bets.js may take to sign its
// players up, its setupTimeout.
const setupDeadline = 15 * time.Minute

// settle is how long a run waits after its load before it reads the stand:
// two scrapes, so the last moment of the load is in Prometheus.
const settle = 2 * scrapeStep

// runner makes the runs of one profile.
type runner struct {
	cfg      config
	profile  Profile
	cluster  cluster
	prom     prometheus
	logger   *log.Logger
	id       string
	script   string
	k6       resources
	password string
	started  time.Time
	// probe looks at the programs of the host; probeNote is why there is
	// none on this system.
	probe     hostProbe
	probeNote string
	// scenario is the failure scenario of the profile scenario.
	scenario *scenarioDef
}

func newRunner(cfg config, p Profile, logger *log.Logger) (runner, error) {
	script, err := os.ReadFile(cfg.script)
	if err != nil {
		return runner{}, err
	}
	k6, err := k6Resources(cfg.stand)
	if err != nil {
		return runner{}, err
	}
	// The players of a run sign up with a password of its own, which is
	// never kept: a run's players are of no use after it.
	secret := make([]byte, 18)
	if _, err := rand.Read(secret); err != nil {
		return runner{}, err
	}
	var scenario *scenarioDef
	if p.Name == profileScenario {
		def, err := scenarioNamed(cfg.scenario)
		if err != nil {
			return runner{}, err
		}
		scenario = &def
	}
	started := time.Now().UTC()
	probe, probeNote := newHostProbe()
	return runner{
		probe: probe, probeNote: probeNote, scenario: scenario,
		cfg: cfg, profile: p, logger: logger,
		cluster:  newCluster(cfg.clusterName, appNamespace),
		prom:     newPrometheus(cfg.prometheus),
		id:       started.Format("20060102-150405"),
		script:   string(script),
		k6:       k6,
		password: base64.RawURLEncoding.EncodeToString(secret),
		started:  started,
	}, nil
}

// k6Resources reads the row of k6 of the table of the stand.
func k6Resources(path string) (resources, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return resources{}, err
	}
	var stand struct {
		Workloads map[string]map[string]resources `yaml:"workloads"`
	}
	if err := yaml.Unmarshal(data, &stand); err != nil {
		return resources{}, fmt.Errorf("%s: %w", path, err)
	}
	row, found := stand.Workloads[appNamespace][k6Container]
	if !found {
		return resources{}, fmt.Errorf("%s has no row %s of the namespace %s", path, k6Container, appNamespace)
	}
	return row, nil
}

// run makes the profile's runs and judges them.
func (r runner) run(ctx context.Context) report {
	rep := report{Profile: r.profile.Name, Run: r.id, Host: soakreport.ThisHost(), Started: r.started, Asked: r.profile}
	if err := r.cluster.ready(ctx); err != nil {
		rep.Failure = err.Error()
		return rep
	}
	watch, started := r.quietHost(ctx, &rep)
	if !started {
		return rep
	}
	var err error
	if r.profile.Name == profileScale {
		rep.Runs, err = r.scale(ctx)
	} else {
		var replicas int
		if replicas, err = r.cluster.walletReplicas(ctx); err == nil {
			var result runResult
			result, err = r.load(ctx, replicas, r.id)
			rep.Runs = []runResult{result}
		}
	}
	rep.Failure = failureOf(ctx, err)
	rep.Unreturned = unreturned(rep.Runs, err)
	r.judgeHost(watch, &rep)
	rep.Passed = rep.passed()
	return rep
}

// failureOf is why a run could not be made or judged. A run a signal cut
// short was interrupted: what a cancelled kubectl or wait then says is not
// what failed, but an error of its own is kept.
func failureOf(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return ""
	case !errors.Is(context.Cause(ctx), errInterrupted):
		return err.Error()
	case errors.Is(err, context.Canceled):
		return "the run was interrupted"
	}
	return "the run was interrupted; " + err.Error()
}

// errScaleUnreturned is a scale that could not set wallet-service back to
// the replicas it had.
var errScaleUnreturned = errors.New("wallet-service is not back at its replicas")

// unreturned is what a run left on the stand and could not set back: the
// replicas scale set, or a scenario's fault.
func unreturned(runs []runResult, err error) string {
	if errors.Is(err, errScaleUnreturned) {
		return "wallet-service may be at the replicas scale set"
	}
	for _, run := range runs {
		if run.Scenario != nil && run.Scenario.Unreturned != "" {
			return run.Scenario.Unreturned
		}
	}
	return ""
}

// quietHost waits for a quiet host and starts watching it, and tells whether
// the run may begin. A host that stays busy past the rule's wait makes the
// run void before it began; an interrupt or a probe that fails is the run's
// failure. With no probe on this system the run begins unwatched, and its
// report says why.
func (r runner) quietHost(ctx context.Context, rep *report) (*hostWatch, bool) {
	rule := r.cfg.host
	rep.HostLoad = hostLoad{EveryS: rule.SampleEvery.Seconds(), VoidOthersPct: rule.VoidOthersPct, VoidSamples: rule.VoidSamples}
	if r.probe == nil {
		rep.HostLoad.Note = r.probeNote
		r.logger.Print(r.probeNote)
		return nil, true
	}
	waited, err := rule.waitQuiet(ctx, r.probe, r.logger)
	rep.HostLoad.WaitedS = waited.Seconds()
	switch {
	case errors.Is(err, errHostNotQuiet):
		rep.Void, rep.HostLoad.Note = true, err.Error()
		return nil, false
	case err != nil:
		rep.Failure = fmt.Sprintf("watch the host: %v", err)
		return nil, false
	}
	r.logger.Printf("the host is quiet after %s", waited.Round(time.Second))
	return watchHost(ctx, r.probe, rule.SampleEvery), true
}

// judgeHost stops watching the host and makes the run void when the
// programs outside the stand took the cores during it.
func (r runner) judgeHost(watch *hostWatch, rep *report) {
	if watch == nil {
		return
	}
	samples, err := watch.finish()
	rep.HostLoad.Samples = samples
	if err != nil {
		rep.HostLoad.Note = err.Error()
	}
	rep.HostLoad.Void = r.cfg.host.voidSamples(samples)
	rep.Void = len(rep.HostLoad.Void) > 0
}

// scale searches the limit at each count of replicas of wallet-service, and
// sets the stand back to the count it had.
func (r runner) scale(ctx context.Context) (runs []runResult, err error) {
	before, err := r.cluster.walletReplicas(ctx)
	if err != nil {
		return nil, err
	}
	now := before
	defer func() {
		if now == before {
			return
		}
		// The stand is set back even when the run was interrupted.
		restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Minute)
		defer cancel()
		r.logger.Printf("wallet-service back to %d replicas", before)
		if back := applyWalletReplicas(restore, r.cluster, r.cfg.terraform, r.cfg.workloadsLayer, before); back != nil {
			err = errors.Join(err, fmt.Errorf("%w: %w", errScaleUnreturned, back))
		}
	}()
	for _, replicas := range r.profile.Replicas {
		if replicas != now {
			r.logger.Printf("wallet-service to %d replicas", replicas)
			// Set before the apply: one that fails halfway is set back too.
			now = replicas
			if err := applyWalletReplicas(ctx, r.cluster, r.cfg.terraform, r.cfg.workloadsLayer, replicas); err != nil {
				return runs, err
			}
		}
		result, err := r.load(ctx, replicas, fmt.Sprintf("%s-r%d", r.id, replicas))
		runs = append(runs, result)
		if err != nil {
			return runs, err
		}
	}
	return runs, nil
}

// load runs bets.js once, as the Job name, and reads what the stand did.
func (r runner) load(ctx context.Context, replicas int, name string) (runResult, error) {
	result := runResult{WalletReplicas: replicas}
	diskBefore, err := diskUsedGiB(ctx, r.cfg.diskProbeImage)
	if err != nil {
		return result, err
	}
	if result.BetsAtStart, err = betsInDatabase(ctx, r.cfg.postgresDSN); err != nil {
		return result, err
	}
	lettersBefore, err := readDLQOffsets(ctx, r.cluster)
	if err != nil {
		return result, err
	}
	watch := r.startWatches(ctx)
	defer watch.stop()

	job, before := r.jobOf(name)
	summary, runStart, err := r.runLoadJob(ctx, job, name, &result)
	if err != nil {
		return result, err
	}
	result.Pages = summary.pages()
	w, err := r.windowOf(summary, runStart, before, &result)
	if err != nil {
		return result, err
	}
	if !sleepCtx(ctx, time.Until(w.loadEnd.Add(settle))) {
		return result, ctx.Err()
	}
	watch.stop()
	watch.alerts.last(ctx)

	if err := r.readAfter(ctx, &result, w, summary, name, watch, lettersBefore); err != nil {
		return result, err
	}
	if result.Failure != "" {
		r.logger.Printf("%d replicas of wallet-service: %s", replicas, result.Failure)
	}
	diskAfter, err := diskUsedGiB(ctx, r.cfg.diskProbeImage)
	if err != nil {
		return result, err
	}
	result.DiskGrowthGiB = max(0, diskAfter-diskBefore)

	var skipped []string
	if result.Limit != nil {
		skipped = stepBudgets
	}
	result.Breaches = judgeRun(r.profile.Budgets, result, skipped)
	return result, nil
}

// jobOf is the Job of k6 that runs the profile's load as name, and how long
// after its setup the bets start: once the site is warmed up and every VU
// has signed in.
func (r runner) jobOf(name string) (k6Job, time.Duration) {
	rates, d := r.profile.steps(), r.profile.stepDuration()
	before := time.Duration(r.profile.SiteWarmup) + signInPhase
	return k6Job{
		name:      jobPrefix + name,
		namespace: appNamespace,
		script:    r.script,
		env:       jobEnv(r.profile, name, r.password, len(rates) > 1),
		resources: r.k6,
		deadline:  setupDeadline + before + time.Duration(len(rates))*d + 2*time.Minute,
	}, before
}

// runLoadJob runs the Job, and the failure scenario of the profile scenario
// beside it, whose result it keeps in result.
func (r runner) runLoadJob(ctx context.Context, job k6Job, name string, result *runResult) (k6Summary, time.Time, error) {
	var fault *scenarioRun
	if r.scenario != nil {
		fault = r.startScenario(ctx, *r.scenario, job.name, name+"-bet-")
	}
	summary, runStart, err := r.runJob(ctx, job)
	if fault != nil {
		scenario := fault.finish()
		result.Scenario = &scenario
	}
	return summary, runStart, err
}

// windowOf is the window of the load the Job ran. The load ends with the
// last step k6 reached: the first failed bet of limit and scale ends it
// early. A scenario leaves out of the judged age of the ledger check its
// fault and a check after the return.
func (r runner) windowOf(summary k6Summary, runStart time.Time, before time.Duration, result *runResult) (window, error) {
	rates, d := r.profile.steps(), r.profile.stepDuration()
	reached := 0
	for i, s := range summary.steps(rates, d) {
		if s.ran() {
			reached = i + 1
		}
	}
	if reached == 0 {
		return window{}, errors.New("k6 sent no bet: no step ran")
	}
	w := window{runStart: runStart, loadStart: time.UnixMilli(summary.SetupData.SetupEnd).Add(before)}
	w.loadEnd = minTime(w.loadStart.Add(time.Duration(reached)*d), time.Now())
	result.LoadStart, result.LoadEnd = w.loadStart.UTC(), w.loadEnd.UTC()
	if s := result.Scenario; s != nil && !s.Timeline.FaultStart.IsZero() {
		w.notJudgedFrom, w.notJudgedTo = s.Timeline.FaultStart, w.loadEnd
		if !s.Timeline.Returned.IsZero() {
			w.notJudgedTo = s.Timeline.Returned.Add(reconcileEvery + reconcileCheckTime)
		}
	}
	return w, nil
}

// readAfter reads the stand once the load is over: its signals, money and
// alerts, the dead letters since lettersBefore, and what the scenario left.
func (r runner) readAfter(ctx context.Context, result *runResult, w window, summary k6Summary, name string, watch watches, lettersBefore dlqOffsets) error {
	if err := r.read(ctx, result, w, summary, name, watch); err != nil {
		return err
	}
	lettersAfter, err := readDLQOffsets(ctx, r.cluster)
	if err != nil {
		return err
	}
	result.Stand.DeadLetters = float64(deadLetters(lettersBefore, lettersAfter))
	if result.Scenario == nil {
		return nil
	}
	return r.judgeScenario(ctx, result.Scenario, result, summary, w, name+"-bet-")
}

// watches read the stand while a run goes on: the alerts of Alertmanager
// and the waits of PgBouncer.
type watches struct {
	alerts    *alertWatch
	pgbouncer *pgbouncerWatch
	stop      context.CancelFunc
}

func (r runner) startWatches(ctx context.Context) watches {
	ctx, stop := context.WithCancel(ctx)
	w := watches{alerts: newAlertWatch(r.cfg.alertmanager), pgbouncer: &pgbouncerWatch{cluster: r.cluster}, stop: stop}
	go w.alerts.run(ctx)
	go w.pgbouncer.run(ctx)
	return w
}

// read reads the stand over w into the result: the signals of each step and
// the limit the steps found, the containers and processes, the alerts and
// the money of the bets of the Job name.
func (r runner) read(ctx context.Context, result *runResult, w window, summary k6Summary, name string, watch watches) error {
	d := r.profile.stepDuration()
	steps := summary.steps(r.profile.steps(), d)
	values, err := stepSignals(ctx, r.prom, w, len(steps), d)
	if err != nil {
		return err
	}
	waits, err := watch.pgbouncer.stepWaits(w.loadStart, len(steps), d, signalWindow(d))
	if err != nil {
		r.logger.Printf("some waits of PgBouncer were not read: %v", err)
	}
	var counted betCounts
	for i := range steps {
		steps[i].Signals = values[i]
		maps.Copy(steps[i].Signals, waits[i])
		counted.accepted += int64(steps[i].Accepted)
		counted.interrupted += int64(steps[i].Interrupted)
	}
	if len(steps) > 1 {
		judgedSteps, found := findLimit(steps, r.profile.Budgets)
		steps, result.Limit = judgedSteps, &found
		result.Failure = found.failure()
	} else {
		steps[0] = judgeStep(steps[0], r.profile.Budgets)
	}
	result.Steps = steps

	if result.Stand, err = readStand(ctx, r.prom, w); err != nil {
		return err
	}
	// Alerts that could not be read leave a budget of them unmeasured and
	// fail a scenario, and the run goes on: in scale, so do the runs of more
	// replicas after it.
	var unread error
	if result.Alerts, unread = watch.alerts.alerts(); unread != nil {
		r.logger.Printf("the alerts could not be read: %v", unread)
		result.AlertsUnread = unread.Error()
	}
	result.Money, err = readMoney(ctx, r.cfg.postgresDSN, name+"-bet-", w, counted, summary.Unanswered)
	return err
}

// runJob starts the Job, waits for its end and reads its summary; the Job
// is taken away whatever happens. runStart is when it was created.
func (r runner) runJob(ctx context.Context, job k6Job) (k6Summary, time.Time, error) {
	manifest, err := job.manifest()
	if err != nil {
		return k6Summary{}, time.Time{}, err
	}
	runStart := time.Now()
	r.logger.Printf("k6 as the Job %s: %s", job.name, r.profile.rates())
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
		defer cancel()
		if err := r.cluster.deleteRun(cleanup, job.name); err != nil {
			r.logger.Printf("the Job %s is left: %v", job.name, err)
		}
	}()
	if _, err := r.cluster.kubectl(ctx, manifest, "apply", "--filename=-"); err != nil {
		return k6Summary{}, runStart, err
	}
	succeeded, err := r.cluster.waitJob(ctx, job.name, job.deadline)
	if err != nil {
		return k6Summary{}, runStart, err
	}
	log, err := r.cluster.kubectl(ctx, nil, "logs", "job/"+job.name, "--container="+k6Container)
	if err != nil {
		return k6Summary{}, runStart, err
	}
	summary, err := readSummary(log)
	if err != nil {
		return k6Summary{}, runStart, fmt.Errorf("%w; the end of its log:\n%s", err, tail(log, 20))
	}
	if !succeeded {
		r.logger.Print("k6 ended the run at the first failed bet")
	}
	return summary, runStart, nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// tail is the last n lines of text.
func tail(text string, n int) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
