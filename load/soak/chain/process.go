package chain

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// Child is a process the harness has started and has to stop.
type Child struct {
	cmd  *exec.Cmd
	stop context.CancelFunc
	// exited is closed once the process is gone and its log is closed.
	exited chan struct{}
}

// StartChild starts program with its output written to the file at logPath,
// in a process group of its own when ownGroup is set (Config.OwnGroups).
//
// The process cannot outlive Halt: it is asked to stop with SIGTERM and
// killed if it is still there after grace.
func StartChild(logPath string, grace time.Duration, ownGroup bool, env []string, program string, args ...string) (*Child, error) {
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, fmt.Errorf("create the log of %s: %w", program, err)
	}

	ctx, stop := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Env = env
	// Files, not pipes: nothing has to copy the output, so Wait returns as
	// soon as the process has exited.
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// What exec does when ctx is cancelled: SIGTERM instead of the default
	// kill, then a kill once WaitDelay has passed.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = grace
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: ownGroup}

	if err := cmd.Start(); err != nil {
		stop()
		_ = logFile.Close()
		return nil, fmt.Errorf("start %s: %w", program, err)
	}

	// The memory of the process is judged by its footprint on macOS: from
	// now on it is read under the name of its program.
	measure.ProcessFootprints.Watch(filepath.Base(program), cmd.Process.Pid)
	c := &Child{cmd: cmd, stop: stop, exited: make(chan struct{})}
	go func() {
		// The error of Wait is not used: after a stop it is the cancelled
		// context whatever the process did. ExitCode tells how it ended.
		_ = cmd.Wait()
		_ = logFile.Close()
		close(c.exited)
	}()
	return c, nil
}

// Exited is closed once the process is gone and its log is closed.
func (c *Child) Exited() <-chan struct{} {
	return c.exited
}

// Halt stops the process if it still runs and returns when it is gone, at
// the latest a moment after the grace time. It may be called more than once.
func (c *Child) Halt() {
	c.stop()
	<-c.exited
}

// HasExited reports whether the process is gone already.
func (c *Child) HasExited() bool {
	select {
	case <-c.exited:
		return true
	default:
		return false
	}
}

// Pid is the process ID.
func (c *Child) Pid() int {
	return c.cmd.Process.Pid
}

// ExitCode is the exit code of a process that has exited, or -1 if a signal
// ended it.
func (c *Child) ExitCode() int {
	return c.cmd.ProcessState.ExitCode()
}

// Ending says in words how a process that has exited ended, for example
// "exit status 1" or "signal: killed".
func (c *Child) Ending() string {
	return c.cmd.ProcessState.String()
}
