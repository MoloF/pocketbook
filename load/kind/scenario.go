package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// A failure scenario breaks the stand under the background load of the
// profile scenario and judges what the client saw, which alerts came and
// what became of the money. One runs at a time, by its name.

// The deadlines of the required alerts, from the fault's start to their
// startsAt in Alertmanager: the outbox rule needs 30 s, two minutes held and
// a poll and an evaluation; ServiceDown a minute held and the same.
const (
	outboxAlertWithin  = 180 * time.Second
	serviceAlertWithin = 90 * time.Second
)

// The times of the run around the fault: the background bets before it, the
// attempts a kill loop makes at most, how long the run waits for the stand
// to recover, and the time one check of the ledger may take, which must end
// after the return.
const (
	scenarioBefore     = time.Minute
	maxKills           = 5
	recoveryLimit      = 5 * time.Minute
	reconcileCheckTime = 30 * time.Second
)

// An undo is tried undoTries times, undoPause apart, each within undoLimit:
// a kubectl or a Terraform that failed once may pass the next time, and a
// stand left broken spoils every run after it.
const (
	undoTries = 3
	undoPause = 5 * time.Second
	undoLimit = 15 * time.Minute
)

// scenarioDef is one failure scenario: its fault, how long it holds, the
// alerts it requires and those it allows, what a kill loop has to provoke
// before it counts, the workloads, as namespace/name, whose pods the fault
// takes away or replaces, and what the fault leaves when the stand cannot
// be returned. start makes the fault and holds it; undo returns the stand,
// runs on an interrupt too, and may run again after it failed.
type scenarioDef struct {
	Name     string
	Fault    string
	Hold     time.Duration
	Required []alertRule
	Allowed  []alertMatch
	Provokes string
	Breaks   []string
	Left     string
	start    func(ctx context.Context, s *scenarioRun) error
	undo     func(ctx context.Context, s *scenarioRun) error
}

// scenarios are the six of the stand, by name.
var scenarios = []scenarioDef{
	{
		Name:     "consumer",
		Fault:    "wallet-service in two replicas; the pod busiest settling is killed with --force, up to five times, until inbox drops a copy",
		Provokes: "a copy dropped by the inbox of wallet-settlement",
		// BFF is restarted whenever wallet-service's replicas change.
		Breaks: []string{appNamespace + "/wallet", appNamespace + "/bff"},
		Left:   "wallet-service may be at two replicas",
		start:  faultConsumer, undo: undoConsumer,
	},
	{
		Name:     "relay",
		Fault:    "the lease of wallet-service's relay held by another holder for 4 minutes",
		Hold:     4 * time.Minute,
		Required: []alertRule{{Name: "OutboxNotPublishing", Job: "wallet", Severity: "critical", Within: outboxAlertWithin}},
		Left:     "the relay of wallet-service may wait for the run's lease until it expires, an hour after the fault began",
		start:    faultRelay, undo: undoRelay,
	},
	{
		Name:     "kafka",
		Fault:    "the Strimzi operator at 0 replicas and the broker's pod deleted for 4 minutes, then the operator back",
		Hold:     4 * time.Minute,
		Required: []alertRule{{Name: "OutboxNotPublishing", Job: "wallet", Severity: "critical", Within: outboxAlertWithin}},
		Allowed:  []alertMatch{{Name: "ConsumerLagGrowing"}, {Name: "LineProjectionLagging"}, {Name: "OutboxNotPublishing", NotJob: "wallet"}},
		Breaks:   []string{dataNamespace + "/kafka-dual-role", operatorsNamespace + "/strimzi-cluster-operator"},
		Left:     "the Strimzi operator may be at 0 replicas and the broker without its pod",
		start:    faultKafka, undo: undoKafka,
	},
	{
		Name:     "wallet",
		Fault:    "wallet-service at 0 replicas for 2 minutes",
		Hold:     2 * time.Minute,
		Required: []alertRule{{Name: "ServiceDown", Job: "wallet", Severity: "critical", Within: serviceAlertWithin}},
		Allowed:  []alertMatch{{Name: "BetErrorBudgetBurn"}},
		Breaks:   []string{appNamespace + "/wallet"},
		Left:     "wallet-service may be at 0 replicas",
		start:    faultReplicas("wallet"), undo: undoReplicas("wallet"),
	},
	{
		Name:     "realtime",
		Fault:    "realtime-service at 0 replicas for 2 minutes",
		Hold:     2 * time.Minute,
		Required: []alertRule{{Name: "ServiceDown", Job: "realtime", Severity: "warning", Within: serviceAlertWithin}},
		Breaks:   []string{appNamespace + "/realtime"},
		Left:     "realtime-service may be at 0 replicas",
		start:    faultReplicas("realtime"), undo: undoReplicas("realtime"),
	},
	{
		Name:     "bff",
		Fault:    "BFF's pod killed with --force in the flow of bets, up to five times, until a bet in flight gets its answer by a retry",
		Allowed:  []alertMatch{{Name: "ServiceDown", Job: "bff"}},
		Provokes: "a bet in flight answered by a retry",
		Breaks:   []string{appNamespace + "/bff"},
		Left:     "the new pod of BFF may not be ready",
		start:    faultBFF, undo: undoBFF,
	},
}

// scenarioNamed finds a scenario by its name.
func scenarioNamed(name string) (scenarioDef, error) {
	i := slices.IndexFunc(scenarios, func(s scenarioDef) bool { return s.Name == name })
	if i < 0 {
		names := make([]string, len(scenarios))
		for j, s := range scenarios {
			names[j] = s.Name
		}
		return scenarioDef{}, fmt.Errorf("no failure scenario %q: NAME is one of %v", name, names)
	}
	return scenarios[i], nil
}

// scenarioResult is what a scenario did and found.
type scenarioResult struct {
	Name     string   `json:"name"`
	Fault    string   `json:"fault"`
	Timeline timeline `json:"timeline"`
	// Events are what the fault did, in their order.
	Events   []string `json:"events"`
	Provoked bool     `json:"provoked"`
	// Failures are what failed the scenario besides its budgets.
	Failures     []string     `json:"failures,omitempty"`
	Client       clientView   `json:"client"`
	Alerts       alertVerdict `json:"alerts"`
	Bets         betChecks    `json:"bets"`
	NotProjected int64        `json:"bets_not_projected"`
	OutboxDrainS *float64     `json:"outbox_drain_s,omitempty"`
	// CheckedAfterReturn is a check of the ledger that ended after the
	// return.
	CheckedAfterReturn bool `json:"checked_after_return"`
	// BetsLogged are the logical bets the log of k6 holds, BetsSent those
	// k6 counted as sent, and LogBytes the size of the log read.
	BetsLogged int `json:"bets_logged"`
	BetsSent   int `json:"bets_sent"`
	LogBytes   int `json:"log_bytes"`
	// Unreturned is what the fault left when the stand could not be
	// returned.
	Unreturned string `json:"unreturned,omitempty"`
	// Interrupted is the phase a signal cut the run short in.
	Interrupted string `json:"interrupted,omitempty"`
	// OutboxesWaiting are the outboxes still waiting when the run stopped
	// watching them, OutboxDrainS then being how long it watched.
	OutboxesWaiting []string `json:"outboxes_waiting,omitempty"`
}

// scenarioRun is a scenario under way beside the Job of the background.
type scenarioRun struct {
	r         runner
	def       scenarioDef
	job       string
	keyPrefix string

	mu        sync.Mutex
	result    scenarioResult
	faulted   bool
	returned  bool
	replicas  int
	cancel    context.CancelFunc
	done      chan struct{}
	completed bool
	// undoPause is the pause between tries of the undo; undoTried counts
	// the tries of the whole run and undoErr is the last one's error. Only
	// the goroutine of run touches them.
	undoPause time.Duration
	undoTried int
	undoErr   error
}

// startScenario runs the scenario beside the Job, which bets under keys of
// keyPrefix: it waits for the bets, checks the stand, makes the fault, holds
// it, returns the stand and waits for it to recover.
func (r runner) startScenario(ctx context.Context, def scenarioDef, job, keyPrefix string) *scenarioRun {
	ctx, cancel := context.WithCancel(ctx)
	s := &scenarioRun{r: r, def: def, job: job, keyPrefix: keyPrefix, cancel: cancel, done: make(chan struct{}),
		result: scenarioResult{Name: def.Name, Fault: def.Fault}, undoPause: undoPause}
	go s.run(ctx)
	return s
}

func (s *scenarioRun) event(format string, args ...any) {
	text := time.Now().UTC().Format(time.TimeOnly) + " " + fmt.Sprintf(format, args...)
	s.r.logger.Printf("scenario %s: %s", s.def.Name, text)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.result.Events = append(s.result.Events, text)
}

func (s *scenarioRun) fail(format string, args ...any) {
	s.event(format, args...)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.result.Failures = append(s.result.Failures, fmt.Sprintf(format, args...))
}

// markFault records the start of the fault; a kill loop marks its first
// kill.
func (s *scenarioRun) markFault() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.faulted {
		s.faulted, s.result.Timeline.FaultStart = true, time.Now().UTC()
	}
}

func (s *scenarioRun) provoked() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.result.Provoked = true
}

func (s *scenarioRun) run(ctx context.Context) {
	defer close(s.done)
	defer s.returnLast(ctx)
	conn, err := pgx.Connect(ctx, s.r.cfg.postgresDSN)
	if err != nil {
		s.fail("connect to PostgreSQL: %v", err)
		return
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if err := s.waitForBets(ctx, conn); err != nil {
		if !s.interrupted(ctx, phaseBefore) {
			s.fail("%v", err)
		}
		return
	}
	s.event("the background bets; the fault in %s", scenarioBefore)
	if !sleepCtx(ctx, scenarioBefore) {
		s.interrupted(ctx, phaseBefore)
		return
	}
	if problems := s.r.preFaultProblems(ctx, conn); len(problems) > 0 {
		if !s.interrupted(ctx, phaseBefore) {
			s.fail("the stand was not ready for the fault: %v", problems)
		}
		return
	}
	if s.makeFault(ctx) {
		s.recover(ctx, conn)
	}
}

// interrupted tells whether a signal cut the run short, and records so with
// the phase it came in: a kubectl it cut short says context canceled, which
// is not what failed.
func (s *scenarioRun) interrupted(ctx context.Context, phase string) bool {
	if !errors.Is(context.Cause(ctx), errInterrupted) {
		return false
	}
	s.fail("the run was interrupted %s", phaseWords[phase])
	s.mu.Lock()
	s.result.Interrupted = phaseWords[phase]
	s.mu.Unlock()
	return true
}

// phaseWords say where in the run a phase is.
var phaseWords = map[string]string{
	phaseBefore: "before the fault", phaseDuring: "during the fault and its hold", phaseAfter: "while the stand recovered",
}

// makeFault makes the fault, holds it and returns the stand, and tells
// whether the stand is back. A fault that failed or was cut short, and an
// undo that failed, leave the stand to returnLast.
func (s *scenarioRun) makeFault(ctx context.Context) bool {
	if err := s.def.start(ctx, s); err != nil {
		if !s.interrupted(ctx, phaseDuring) {
			s.fail("the fault: %v", err)
		}
		return false
	}
	return s.returnStand(ctx) == nil
}

// returnLast returns the stand as the run ends, whatever ended it: a fault
// cut short, or an interrupt before the undo. It tries only what makeFault
// left of the undo's tries. A stand it cannot return it describes, and how
// to make it anew.
func (s *scenarioRun) returnLast(ctx context.Context) {
	if err := s.returnStand(ctx); err != nil {
		s.unmarkReturned()
		s.fail("the stand is not returned in %d tries, the last: %v; %s; make infra-down and make infra-up make it anew",
			s.undoTried, err, s.def.Left)
		s.mu.Lock()
		s.result.Unreturned = s.def.Left
		s.mu.Unlock()
	}
}

// unmarkReturned takes back a return an undo marked before a wait that then
// failed: a stand never returned has no time of return for the drain of
// the outboxes and the check of the ledger to count from.
func (s *scenarioRun) unmarkReturned() {
	s.mu.Lock()
	at := s.result.Timeline.Returned
	s.result.Timeline.Returned = time.Time{}
	s.mu.Unlock()
	if !at.IsZero() {
		s.event("the return marked at %s does not count: the stand is not returned", at.Format(time.TimeOnly))
	}
}

// returnStand undoes the fault on a context no cancel reaches: a run
// interrupted, or whose background ended, still returns the stand. The run
// tries the undo undoTries times at most in all, so an interrupt waits for
// a bounded return. The stand counts as returned only once an undo
// succeeded; with no fault made, or the stand already back, it does
// nothing.
func (s *scenarioRun) returnStand(ctx context.Context) error {
	s.mu.Lock()
	pending := s.faulted && !s.returned
	s.mu.Unlock()
	if !pending {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	for s.undoTried < undoTries {
		if s.undoTried > 0 {
			time.Sleep(s.undoPause)
		}
		s.undoTried++
		undo, cancel := context.WithTimeout(ctx, undoLimit)
		err := s.def.undo(undo, s)
		cancel()
		if err == nil {
			s.mu.Lock()
			s.returned = true
			s.mu.Unlock()
			s.markReturned()
			return nil
		}
		s.undoErr = err
		s.event("the undo failed, try %d of %d: %v", s.undoTried, undoTries, err)
	}
	return s.undoErr
}

// markReturned records the return once: an undo that waits for its pods
// marks it when it has undone the fault, before the wait.
func (s *scenarioRun) markReturned() {
	s.mu.Lock()
	if !s.result.Timeline.Returned.IsZero() {
		s.mu.Unlock()
		return
	}
	s.result.Timeline.Returned = time.Now().UTC()
	s.mu.Unlock()
	s.event("the fault is undone")
}

// recover waits for the pods to be ready and the outboxes to empty, and
// measures how long the outboxes took.
func (s *scenarioRun) recover(ctx context.Context, conn *pgx.Conn) {
	deadline := time.Now().Add(recoveryLimit)
	for {
		notReady, err := s.r.cluster.podsNotReady(ctx)
		if err == nil && len(notReady) == 0 {
			s.mu.Lock()
			s.result.Timeline.Ready = time.Now().UTC()
			s.mu.Unlock()
			break
		}
		if s.interrupted(ctx, phaseAfter) {
			return
		}
		if time.Now().After(deadline) {
			s.fail("pods not ready %s after the return: %v %v", recoveryLimit, notReady, err)
			break
		}
		if !sleepCtx(ctx, 2*time.Second) {
			s.interrupted(ctx, phaseAfter)
			return
		}
	}
	s.mu.Lock()
	returned := s.result.Timeline.Returned
	s.mu.Unlock()
	drained, waiting, err := waitDrained(ctx, conn, returned, recoveryLimit)
	if err != nil {
		if !s.interrupted(ctx, phaseAfter) {
			s.fail("watch the outboxes: %v", err)
		}
		return
	}
	drainS := drained.Seconds()
	s.mu.Lock()
	s.result.OutboxDrainS, s.result.OutboxesWaiting = &drainS, waiting
	s.completed = true
	s.mu.Unlock()
	if len(waiting) > 0 {
		s.event("outboxes still waiting %s after the return: %v", recoveryLimit, waiting)
		return
	}
	s.event("the outboxes are empty %.0f s after the return", drained.Seconds())
}

// waitForBets waits until the background has placed its first bets.
func (s *scenarioRun) waitForBets(ctx context.Context, conn *pgx.Conn) error {
	deadline := time.Now().Add(setupDeadline + signInPhase + time.Duration(s.r.profile.SiteWarmup))
	for {
		n, err := betsSoFar(ctx, conn, s.keyPrefix)
		if err == nil && n > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("count the bets of the background: %w", err)
			}
			return errors.New("the background placed no bet")
		}
		if !sleepCtx(ctx, 2*time.Second) {
			return ctx.Err()
		}
	}
}

// finish ends the scenario once the background is over: a fault still
// going is cut short and the stand returned.
func (s *scenarioRun) finish() scenarioResult {
	s.cancel()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.completed && len(s.result.Failures) == 0 {
		s.result.Failures = append(s.result.Failures, "the background ended before the stand recovered from the fault")
	}
	return s.result
}

// preFaultProblems are what keeps the stand from a fault: pods not ready,
// critical alerts firing, outboxes with a backlog.
func (r runner) preFaultProblems(ctx context.Context, conn *pgx.Conn) []string {
	var problems []string
	notReady, err := r.cluster.podsNotReady(ctx)
	switch {
	case err != nil:
		problems = append(problems, err.Error())
	case len(notReady) > 0:
		problems = append(problems, fmt.Sprintf("pods not ready: %v", notReady))
	}
	critical, err := criticalFiring(ctx, newAlertWatch(r.cfg.alertmanager))
	switch {
	case err != nil:
		problems = append(problems, err.Error())
	case len(critical) > 0:
		problems = append(problems, fmt.Sprintf("critical alerts firing: %v", critical))
	}
	ages, err := outboxBacklog(ctx, conn)
	switch {
	case err != nil:
		problems = append(problems, err.Error())
	case len(backlogged(ages)) > 0:
		problems = append(problems, fmt.Sprintf("outboxes with a backlog: %v", backlogged(ages)))
	}
	return problems
}

// criticalFiring names the critical alerts Alertmanager holds now.
func criticalFiring(ctx context.Context, w *alertWatch) ([]string, error) {
	if err := w.read(ctx); err != nil {
		return nil, err
	}
	fired, _ := w.alerts()
	var names []string
	for _, a := range fired {
		if a.Severity == "critical" {
			names = append(names, a.Name+" "+a.Labels)
		}
	}
	return names, nil
}

// sleepCtx waits d, and tells whether it did before ctx ended.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

var errNoLease = errors.New("wallet-service's relay holds no lease to take")
