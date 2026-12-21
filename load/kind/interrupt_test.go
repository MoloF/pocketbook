package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The first signal cancels the run, which then returns the stand, and says
// what a second one, which ends the program, would leave.
func TestInterruptible_firstSignal(t *testing.T) {
	var out bytes.Buffer
	ctx, stop := interruptible(log.New(&out, "", 0), "the fake stand may be broken")
	defer stop()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the signal did not cancel the run")
	}
	if want := "a second interrupt ends it now, and the fake stand may be broken"; !strings.Contains(out.String(), want) {
		t.Errorf("the log reads %q, want it to say %q", out.String(), want)
	}
}

// A run that ends with no signal says nothing of one.
func TestInterruptible_noSignal(t *testing.T) {
	var out bytes.Buffer
	ctx, stop := interruptible(log.New(&out, "", 0), "the fake stand may be broken")
	stop()
	<-ctx.Done()
	if out.Len() > 0 {
		t.Errorf("the log reads %q with no signal", out.String())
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
