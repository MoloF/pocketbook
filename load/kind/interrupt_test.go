package main

import (
	"bytes"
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

// A second interrupt in a scenario leaves what its fault may leave; in
// another profile, the Job of k6 and the replicas scale set.
func TestLeftOnInterrupt(t *testing.T) {
	if got := leftOnInterrupt(config{profile: profileScenario, scenario: "consumer"}); got != "wallet-service may be at two replicas" {
		t.Errorf("consumer leaves %q", got)
	}
	if got := leftOnInterrupt(config{profile: profileScale}); !strings.Contains(got, "replicas of wallet-service") {
		t.Errorf("scale leaves %q", got)
	}
}
