package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// child is a process the harness has started and has to stop.
type child struct {
	cmd  *exec.Cmd
	stop context.CancelFunc
	// exited is closed once the process is gone and its log is closed.
	exited chan struct{}
}

// startChild starts program with its output written to the file at logPath.
//
// The process cannot outlive halt: it is asked to stop with SIGTERM and
// killed if it is still there after grace.
func startChild(logPath string, grace time.Duration, env []string, program string, args ...string) (*child, error) {
	return start(logPath, grace, env, program, program, args...)
}

// startNiceChild starts program as startChild does, through nice -n
// siteNice, so that every thread of it runs at the lower priority from its
// first instruction. nice replaces itself with program under the same pid:
// the footprint is read under the name of program, and SIGTERM reaches it.
func startNiceChild(logPath string, grace time.Duration, env []string, program string, args ...string) (*child, error) {
	return start(logPath, grace, env, program, "nice", append([]string{"-n", strconv.Itoa(siteNice), program}, args...)...)
}

// start runs command as the process of program.
func start(logPath string, grace time.Duration, env []string, program, command string, args ...string) (*child, error) {
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, fmt.Errorf("create the log of %s: %w", program, err)
	}

	ctx, stop := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Env = env
	// Files, not pipes: nothing has to copy the output, so Wait returns as
	// soon as the process has exited.
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// What exec does when ctx is cancelled: SIGTERM instead of the default
	// kill, then a kill once WaitDelay has passed.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = grace

	if err := cmd.Start(); err != nil {
		stop()
		_ = logFile.Close()
		return nil, fmt.Errorf("start %s: %w", program, err)
	}

	// The memory of the process is judged by its footprint on macOS: from
	// now on it is read under the name of its program.
	processFootprints.watch(filepath.Base(program), cmd.Process.Pid)
	c := &child{cmd: cmd, stop: stop, exited: make(chan struct{})}
	go func() {
		// The error of Wait is not used: after a stop it is the cancelled
		// context whatever the process did. exitCode tells how it ended.
		_ = cmd.Wait()
		_ = logFile.Close()
		close(c.exited)
	}()
	return c, nil
}

// halt stops the process if it still runs and returns when it is gone, at
// the latest a moment after the grace time. It may be called more than once.
func (c *child) halt() {
	c.stop()
	<-c.exited
}

// hasExited reports whether the process is gone already.
func (c *child) hasExited() bool {
	select {
	case <-c.exited:
		return true
	default:
		return false
	}
}

// exitCode is the exit code of a process that has exited, or -1 if a signal
// ended it.
func (c *child) exitCode() int {
	return c.cmd.ProcessState.ExitCode()
}

// ending says in words how a process that has exited ended, for example
// "exit status 1" or "signal: killed".
func (c *child) ending() string {
	return c.cmd.ProcessState.String()
}
