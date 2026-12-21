package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The apply runs in a process group of its own, with the replicas and the
// tag it is given, and waits for Terraform once it is interrupted.
func TestTerraformApply(t *testing.T) {
	for _, tt := range []struct {
		replicas int
		tag      string
	}{
		{replicas: 1, tag: "4dbb920a58c6"},
		{replicas: 4, tag: "026cf441816e-0dcaf1ef9ee8"},
	} {
		cmd := terraformApply(context.Background(), "bin/terraform", "infra/envs/local/03-workloads", tt.tag, tt.replicas)
		if cmd.SysProcAttr == nil || !cmd.SysProcAttr.Setpgid {
			t.Errorf("%d replicas: Terraform shares the process group of the terminal, want one of its own", tt.replicas)
		}
		if !slices.Contains(cmd.Args, "wallet_replicas="+strconv.Itoa(tt.replicas)) || !slices.Contains(cmd.Env, "TF_VAR_image_tag="+tt.tag) {
			t.Errorf("%d replicas: args %v, the tag %s in the environment: %v", tt.replicas, cmd.Args, tt.tag, slices.Contains(cmd.Env, "TF_VAR_image_tag="+tt.tag))
		}
		if cmd.Cancel == nil || cmd.WaitDelay != terraformWait {
			t.Errorf("%d replicas: no interrupt, or a wait of %s; want %s", tt.replicas, cmd.WaitDelay, terraformWait)
		}
		if _, isFile := cmd.Stdout.(*os.File); isFile || cmd.Stdout == nil || cmd.Stderr == nil {
			t.Errorf("%d replicas: Terraform writes to %T and %T, want a pipe of this program", tt.replicas, cmd.Stdout, cmd.Stderr)
		}
	}
}

// A kubectl that failed is named with its arguments and what it said, and
// one that said nothing, as one a cancel cut short, ends with its error.
func TestKubectlError(t *testing.T) {
	args := []string{"rollout", "status", "deployment/wallet"}
	if got := kubectlError(args, context.Canceled, "\n").Error(); got != "kubectl rollout status deployment/wallet: context canceled" {
		t.Errorf("a silent kubectl reads %q", got)
	}
	err := kubectlError(args, errors.New("exit status 1"), "error: deployment \"wallet\" not found\n")
	if got := err.Error(); got != `kubectl rollout status deployment/wallet: exit status 1: error: deployment "wallet" not found` {
		t.Errorf("a kubectl that said why reads %q", got)
	}
	if !errors.Is(kubectlError(args, context.Canceled, "said"), context.Canceled) {
		t.Error("the error of the kubectl is lost")
	}
}

// A lossy writer passes what it is given on, and takes it all even when
// what it writes to failed or went away.
func TestLossyWriter(t *testing.T) {
	var passed strings.Builder
	if n, err := (lossyWriter{&passed}).Write([]byte("applied")); n != 7 || err != nil || passed.String() != "applied" {
		t.Errorf("Write = %d, %v, passed %q; want 7, nil, applied", n, err, passed.String())
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	defer func() { _ = w.Close() }()
	if n, err := (lossyWriter{w}).Write([]byte("applied")); n != 7 || err != nil {
		t.Errorf("Write to a dead pipe = %d, %v; want 7, nil", n, err)
	}
}

// A child writing through a lossy writer to a pipe that went away, as
// Terraform's output to make kind-load | tee after a Ctrl+C ended tee, ends
// by itself and not by the dead pipe.
func TestLossyWriter_deadPipe(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	defer func() { _ = w.Close() }()
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", "i=0; while [ $i -lt 2000 ]; do echo applying; i=$((i+1)); done; echo done >&2")
	cmd.Stdout, cmd.Stderr = lossyWriter{w}, lossyWriter{w}
	if err := cmd.Run(); err != nil {
		t.Errorf("the child ended with %v, want it to finish", err)
	}
}

// Terraform is out of the process group a Ctrl+C at the terminal goes to,
// and the end of the run interrupts it once and lets it end by itself.
func TestTerraformApply_interrupt(t *testing.T) {
	dir := t.TempDir()
	terraform, log := filepath.Join(dir, "terraform"), filepath.Join(dir, "log")
	script := "#!/bin/sh\ntrap 'echo interrupted >> " + log + "; exit 0' INT\necho started >> " + log + "\nwhile :; do sleep 0.05; done\n"
	if err := os.WriteFile(terraform, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	read := func() string {
		data, _ := os.ReadFile(log)
		return string(data)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := terraformApply(ctx, terraform, dir, "tag", 1)
	cmd.Stdout, cmd.Stderr = nil, nil
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(read(), "started"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the fake Terraform did not start")
		}
	}
	if pgid, err := syscall.Getpgid(cmd.Process.Pid); err != nil || pgid == syscall.Getpgrp() {
		t.Errorf("Terraform is in the process group %d of the terminal (%v), want its own", pgid, err)
	}
	cancel()
	_ = cmd.Wait()
	if got := strings.Count(read(), "interrupted"); got != 1 {
		t.Errorf("Terraform was interrupted %d times, want once:\n%s", got, read())
	}
}
