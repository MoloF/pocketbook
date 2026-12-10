package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Two clauses of the rule about the last sample (DEC-100088) that the tests
// of run_test.go leave open: what an interrupt during the wait for that
// sample makes of the run, and which profiles take the sample at all.

// The harness waits for the service to check its ledger once more after the
// last operation. An interrupt during that wait is an interrupted run, like
// an interrupt at any other moment: the run returns at once, and its report
// says so. It is not a sample the service failed to give, and the run is not
// judged by what it measured.
func TestInterruptWhileWaitingForTheLastSampleIsAnInterruptedRun(t *testing.T) {
	const (
		// The wait is twelve seconds long, and the interrupt comes five
		// seconds into the run: the load of a second is over by then, and
		// the wait is not.
		reconcileEvery = 10 * time.Second
		interruptAfter = 5 * time.Second
	)
	h := newHarness(t, "smoke", `{"smoke": {"rate": 10, "ledger_rate": 50, "duration": "1s", "budgets": {
		"errors": 0, "ledger_errors": 0, "ledger_invariant_violations": 0}}}`)
	h.cfg.ReconcileEvery = reconcileEvery
	h.cfg.PostgresDSN = newDatabase(t)
	t.Setenv(k6SummaryEnv, cleanSummary)
	// The stand-in k6 exits with its load, not a second later.
	t.Setenv("GORACE", "atexit_sleep_ms=0")

	ctx, interrupt := context.WithCancel(context.Background())
	time.AfterFunc(interruptAfter, interrupt)
	defer interrupt()

	start := time.Now()
	passed, err := h.run(ctx, t)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if passed {
		t.Error("an interrupted run passed")
	}
	if elapsed > interruptAfter+checkWait(reconcileEvery)/2 {
		t.Errorf("run returned after %s, want it at the interrupt, %s into the run, and not after the %s of the wait",
			elapsed, interruptAfter, checkWait(reconcileEvery))
	}

	// k6 writes its summary when its load has run to the end: the
	// interrupt came after the load, so it fell into the wait.
	summaries, err := filepath.Glob(filepath.Join(h.cfg.ReportsDir, "smoke-*-k6.json"))
	if err != nil || len(summaries) != 1 {
		t.Fatalf("the summaries of k6 are %q (error %v), want one: the load had not ended when the run was interrupted, and the test did not reach the wait", summaries, err)
	}

	written := h.report(t)
	if written == nil {
		t.Fatal("no report was written")
	}
	failures := strings.Join(written.Failures, "\n")
	if !strings.Contains(failures, "interrupted") {
		t.Errorf("report names the failures %q, want the interrupt among them", written.Failures)
	}
	if strings.Contains(failures, "samples failed") {
		t.Errorf("report names the failures %q: the interrupt was taken for a sample the service did not give", written.Failures)
	}
	if written.Outcome != nil || len(written.Checks) != 0 {
		t.Errorf("report judges the run (%d checks), want an interrupted run left unjudged", len(written.Checks))
	}
}

// Only a profile that runs operations of the ledger takes the last sample:
// without them there is nothing the service could find after the load. Such
// a run ends with its load and is no longer for the wait.
func TestProfileWithoutLedgerOperationsTakesNoLastSample(t *testing.T) {
	// Were the sample taken, it would come six seconds after the load.
	const reconcileEvery = 5 * time.Second
	h := newHarness(t, "smoke", shortSmoke)
	h.cfg.ReconcileEvery = reconcileEvery
	t.Setenv(k6SummaryEnv, cleanSummary)
	t.Setenv("GORACE", "atexit_sleep_ms=0")

	start := time.Now()
	passed, err := h.run(context.Background(), t)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if !passed {
		t.Error("a clean run of a profile without ledger operations failed")
	}
	if elapsed > checkWait(reconcileEvery) {
		t.Errorf("run took %s, want a load of a second and no wait of %s for a sample this profile does not take", elapsed, checkWait(reconcileEvery))
	}

	written := h.report(t)
	if written == nil || len(written.Samples) == 0 {
		t.Fatalf("report = %+v, want one with the samples of the load", written)
	}
	last, _ := written.Samples[len(written.Samples)-1].(map[string]any)
	if at, _ := last["at_seconds"].(float64); at >= 1+checkWait(reconcileEvery).Seconds() {
		t.Errorf("the last sample was taken %v s into the run: a sample after the wait, which only a profile with ledger operations takes", at)
	}
}
