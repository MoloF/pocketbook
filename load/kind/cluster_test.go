package main

import (
	"context"
	"os"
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
