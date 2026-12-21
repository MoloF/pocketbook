package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The first signal cancels the run as interrupted, which then returns the
// stand, and says what a second one, which ends the program, would leave,
// on the terminal too.
func TestInterruptible_firstSignal(t *testing.T) {
	var out, tty bytes.Buffer
	ctx, stop := interruptible(log.New(&out, "kind-load: ", 0), &tty, "the fake stand may be broken")
	defer stop()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the signal did not cancel the run")
	}
	want := "a second interrupt ends it now, and the fake stand may be broken"
	if !strings.Contains(out.String(), want) || !strings.HasPrefix(tty.String(), "kind-load: ") || !strings.Contains(tty.String(), want) {
		t.Errorf("the log reads %q and the terminal %q, want both to say %q", out.String(), tty.String(), want)
	}
	if !errors.Is(context.Cause(ctx), errInterrupted) {
		t.Errorf("the run was cancelled by %v, want it interrupted", context.Cause(ctx))
	}
}

// A run's program ignores SIGPIPE: under make kind-load | tee a Ctrl+C ends
// tee, and a line to the dead pipe must not end the program before it
// returns the stand.
func TestInterruptible_ignoresSIGPIPE(t *testing.T) {
	_, stop := interruptible(log.New(io.Discard, "", 0), nil, "the fake stand may be broken")
	defer stop()
	if !signal.Ignored(syscall.SIGPIPE) {
		t.Error("SIGPIPE is not ignored")
	}
}

// The last word of an interrupted run says whether the stand is back, and
// how to make it anew when not.
func TestReturnedLine(t *testing.T) {
	if got := returnedLine(""); got != "the stand is returned" {
		t.Errorf("a returned stand reads %q", got)
	}
	if got := returnedLine("wallet-service may be at 0 replicas"); got != "the stand is not returned: wallet-service may be at 0 replicas; make infra-down and make infra-up make it anew" {
		t.Errorf("a stand not returned reads %q", got)
	}
}

// A run that ends with no signal says nothing of one and is not taken for
// interrupted.
func TestInterruptible_noSignal(t *testing.T) {
	var out, tty bytes.Buffer
	ctx, stop := interruptible(log.New(&out, "", 0), &tty, "the fake stand may be broken")
	stop()
	<-ctx.Done()
	if out.Len() > 0 || tty.Len() > 0 || errors.Is(context.Cause(ctx), errInterrupted) {
		t.Errorf("the log reads %q and the terminal %q with no signal, cause %v", out.String(), tty.String(), context.Cause(ctx))
	}
}

// A second interrupt in a scenario leaves what its fault may leave and the
// Job of k6; in another profile, the Job and the replicas scale set.
func TestLeftOnInterrupt(t *testing.T) {
	if got := leftOnInterrupt(config{profile: profileScenario, scenario: "consumer"}); got != "wallet-service may be at two replicas, and the Job of k6 may be left" {
		t.Errorf("consumer leaves %q", got)
	}
	if got := leftOnInterrupt(config{profile: profileScale}); !strings.Contains(got, "replicas of wallet-service") {
		t.Errorf("scale leaves %q", got)
	}
}

// A run that left the stand unreturned exits 1 before anything else, a void
// one too: a chain reruns a void run at once, and the next run would take
// the broken stand for the stand's own.
func TestExitCode(t *testing.T) {
	tests := []struct {
		name string
		rep  report
		want int
	}{
		{name: "passed", rep: report{Passed: true}, want: 0},
		{name: "failed", rep: report{}, want: 1},
		{name: "void", rep: report{Void: true}, want: exitVoid},
		{name: "void, stand unreturned", rep: report{Void: true, Unreturned: "wallet-service may be at two replicas"}, want: 1},
		{name: "passed, stand unreturned", rep: report{Passed: true, Unreturned: "wallet-service may be at 0 replicas"}, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := exitCode(tt.rep); got != tt.want {
				t.Errorf("exitCode = %d, want %d", got, tt.want)
			}
		})
	}
}

// What a run left unreturned comes from a scale that could not set the
// replicas back or from a scenario's fault, and its report fails.
func TestUnreturned(t *testing.T) {
	scaleErr := fmt.Errorf("%w: %w", errScaleUnreturned, errors.New("terraform: exit status 1"))
	if got := unreturned(nil, errors.Join(errors.New("400: bets failed"), scaleErr)); !strings.Contains(got, "replicas scale set") {
		t.Errorf("scale leaves %q", got)
	}
	runs := []runResult{{Scenario: &scenarioResult{Unreturned: "the Strimzi operator may be at 0 replicas"}}}
	if got := unreturned(runs, nil); got != "the Strimzi operator may be at 0 replicas" {
		t.Errorf("kafka leaves %q", got)
	}
	if got := unreturned([]runResult{{Scenario: &scenarioResult{}}}, errors.New("k6 failed")); got != "" {
		t.Errorf("a returned stand leaves %q", got)
	}
	rep := report{Runs: []runResult{{}}, Unreturned: "wallet-service may be at 0 replicas"}
	if rep.passed() || rep.verdict() != "failed" || !strings.Contains(rep.markdown(), "**The stand is not returned:** wallet-service may be at 0 replicas") {
		t.Errorf("an unreturned stand passed %v, verdict %q, report:\n%s", rep.passed(), rep.verdict(), rep.markdown())
	}
}

// A run a signal cut short fails as interrupted, whatever the wait it cut
// short said; any other run fails by its error.
func TestFailureOf(t *testing.T) {
	cut := errors.New("the Job kind-load-1 did not end within 32m30s: context canceled")
	interrupted, cancel := context.WithCancelCause(context.Background())
	cancel(errInterrupted)
	if got := failureOf(interrupted, cut); got != "the run was interrupted before its load ended" {
		t.Errorf("an interrupted run fails as %q", got)
	}
	if got := failureOf(context.Background(), cut); got != cut.Error() {
		t.Errorf("a run fails as %q, want its error", got)
	}
	if got := failureOf(interrupted, nil); got != "" {
		t.Errorf("an interrupted run with no error fails as %q", got)
	}
}
