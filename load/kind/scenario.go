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
// to recover, and the ledger check that must follow the return: an interval
// of the reconciler and the time one check may take.
const (
	scenarioBefore     = time.Minute
	maxKills           = 5
	recoveryLimit      = 5 * time.Minute
	reconcileInterval  = time.Minute
	reconcileCheckTime = 30 * time.Second
)

// scenarioDef is one failure scenario: its fault, how long it holds, the
// alerts it requires and those it allows, what a kill loop has to provoke
// before it counts, and the workloads, as namespace/name, whose pods the
// fault takes away or replaces. start makes the fault and holds it; undo
// returns the stand, and runs on an interrupt too.
type scenarioDef struct {
	Name     string
	Fault    string
	Hold     time.Duration
	Required []alertRule
	Allowed  []alertMatch
	Provokes string
	Breaks   []string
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
		start:  faultConsumer, undo: undoConsumer,
	},
	{
		Name:     "relay",
		Fault:    "the lease of wallet-service's relay held by another holder for 4 minutes",
		Hold:     4 * time.Minute,
		Required: []alertRule{{Name: "OutboxNotPublishing", Job: "wallet", Within: outboxAlertWithin}},
		start:    faultRelay, undo: undoRelay,
	},
	{
		Name:     "kafka",
		Fault:    "the Strimzi operator at 0 replicas and the broker's pod deleted for 4 minutes, then the operator back",
		Hold:     4 * time.Minute,
		Required: []alertRule{{Name: "OutboxNotPublishing", Job: "wallet", Within: outboxAlertWithin}},
		Allowed:  []alertMatch{{Name: "ConsumerLagGrowing"}, {Name: "LineProjectionLagging"}, {Name: "OutboxNotPublishing", NotJob: "wallet"}},
		Breaks:   []string{dataNamespace + "/kafka-dual-role", operatorsNamespace + "/strimzi-cluster-operator"},
		start:    faultKafka, undo: undoKafka,
	},
	{
		Name:     "wallet",
		Fault:    "wallet-service at 0 replicas for 2 minutes",
		Hold:     2 * time.Minute,
		Required: []alertRule{{Name: "ServiceDown", Job: "wallet", Within: serviceAlertWithin}},
		Allowed:  []alertMatch{{Name: "BetErrorBudgetBurn"}},
		Breaks:   []string{appNamespace + "/wallet"},
		start:    faultReplicas("wallet"), undo: undoReplicas("wallet"),
	},
	{
		Name:     "realtime",
		Fault:    "realtime-service at 0 replicas for 2 minutes",
		Hold:     2 * time.Minute,
		Required: []alertRule{{Name: "ServiceDown", Job: "realtime", Within: serviceAlertWithin}},
		Breaks:   []string{appNamespace + "/realtime"},
		start:    faultReplicas("realtime"), undo: undoReplicas("realtime"),
	},
	{
		Name:     "bff",
		Fault:    "BFF's pod killed with --force in the flow of bets, up to five times, until a bet in flight gets its answer by a retry",
		Allowed:  []alertMatch{{Name: "ServiceDown", Job: "bff"}},
		Provokes: "a bet in flight answered by a retry",
		Breaks:   []string{appNamespace + "/bff"},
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
	OutboxDrainS float64      `json:"outbox_drain_s"`
	// CheckedAfterReturn is a check of the ledger that ended after the
	// return.
	CheckedAfterReturn bool `json:"checked_after_return"`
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
}

// startScenario runs the scenario beside the Job, which bets under keys of
// keyPrefix: it waits for the bets, checks the stand, makes the fault, holds
// it, returns the stand and waits for it to recover.
func (r runner) startScenario(ctx context.Context, def scenarioDef, job, keyPrefix string) *scenarioRun {
	ctx, cancel := context.WithCancel(ctx)
	s := &scenarioRun{r: r, def: def, job: job, keyPrefix: keyPrefix, cancel: cancel, done: make(chan struct{}),
		result: scenarioResult{Name: def.Name, Fault: def.Fault}}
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
	defer s.returnStand(context.WithoutCancel(ctx))
	conn, err := pgx.Connect(ctx, s.r.cfg.postgresDSN)
	if err != nil {
		s.fail("connect to PostgreSQL: %v", err)
		return
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if err := s.waitForBets(ctx, conn); err != nil {
		s.fail("%v", err)
		return
	}
	s.event("the background bets; the fault in %s", scenarioBefore)
	if !sleepCtx(ctx, scenarioBefore) {
		return
	}
	if problems := s.r.preFaultProblems(ctx, conn); len(problems) > 0 {
		s.fail("the stand was not ready for the fault: %v", problems)
		return
	}
	if err := s.def.start(ctx, s); err != nil {
		s.fail("the fault: %v", err)
		return
	}
	s.returnStand(ctx)
	s.recover(ctx, conn)
}

// returnStand undoes the fault once; it runs again, with no effect, when
// the run ends.
func (s *scenarioRun) returnStand(ctx context.Context) {
	s.mu.Lock()
	if !s.faulted || s.returned {
		s.mu.Unlock()
		return
	}
	s.returned = true
	s.mu.Unlock()
	undo, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	if err := s.def.undo(undo, s); err != nil {
		s.fail("return the stand: %v", err)
	}
	s.markReturned()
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
			break
		}
		if time.Now().After(deadline) {
			s.fail("pods not ready %s after the return: %v %v", recoveryLimit, notReady, err)
			break
		}
		if !sleepCtx(ctx, 2*time.Second) {
			return
		}
	}
	s.mu.Lock()
	s.result.Timeline.Ready = time.Now().UTC()
	returned := s.result.Timeline.Returned
	s.mu.Unlock()
	drained, waiting, err := waitDrained(ctx, conn, returned, recoveryLimit)
	if err != nil {
		s.fail("watch the outboxes: %v", err)
		return
	}
	s.mu.Lock()
	s.result.OutboxDrainS = drained.Seconds()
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
