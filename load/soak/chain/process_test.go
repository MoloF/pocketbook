package chain

import (
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// With OwnGroups, as the demo runs, a child has a process group of its own,
// so a Ctrl+C at the terminal reaches the harness alone; otherwise it shares
// the harness's group.
func TestStartChild_ownGroups(t *testing.T) {
	for _, tt := range []struct {
		name string
		own  bool
	}{{"the demo", true}, {"a measured run", false}} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := StartChild(filepath.Join(t.TempDir(), "sleep.log"), time.Second, tt.own, nil, "/bin/sleep", "30")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(c.Halt)
			group, err := syscall.Getpgid(c.Pid())
			if err != nil {
				t.Fatal(err)
			}
			if apart := group != syscall.Getpgrp(); apart != tt.own {
				t.Errorf("the child's group %d apart from the harness's %d: %t, want %t", group, syscall.Getpgrp(), apart, tt.own)
			}
		})
	}
}

// Every process the harness starts has its footprint read, under the name
// of its program.
func TestStartChild_footprint(t *testing.T) {
	started, err := StartChild(t.TempDir()+"/sleep.log", time.Second, false, nil, "/bin/sleep", "5")
	if err != nil {
		t.Fatal(err)
	}
	defer started.Halt()
	pid := measure.ProcessFootprints.PID("sleep")
	if pid != started.Pid() {
		t.Fatalf("the footprint of sleep is read for the process %d, want %d", pid, started.Pid())
	}
}
