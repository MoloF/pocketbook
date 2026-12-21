package main

import (
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"testing"
)

// fakeStand is a stand a fault breaks and an undo returns. The undo fails
// its first fails tries, and on a context already cancelled, as kubectl and
// Terraform do.
type fakeStand struct {
	broken       bool
	tries, fails int
}

func (f *fakeStand) undo(ctx context.Context, _ *scenarioRun) error {
	f.tries++
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.tries <= f.fails {
		return errors.New("kubectl: connection refused")
	}
	f.broken = false
	return nil
}

// faultStart is a fake fault: it breaks the stand, or fails before it does,
// and may cancel the run, as an interrupt or the end of the background
// does, at the end of its hold or during the undo after it.
type faultStart struct {
	breaks, cancelEnd, cancelUndo bool
	err                           error
}

// lifecycle makes the fault and returns the stand the way run does, with no
// stand behind it, and tells whether the stand came back in its turn.
func (f faultStart) lifecycle(stand *fakeStand) (*scenarioRun, bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	def := scenarioDef{Name: "fake", Left: "the fake stand may be broken", undo: stand.undo}
	def.start = func(_ context.Context, s *scenarioRun) error {
		if f.breaks {
			s.markFault()
			stand.broken = true
		}
		if f.cancelEnd {
			cancel()
		}
		return f.err
	}
	if f.cancelUndo {
		def.undo = func(ctx context.Context, s *scenarioRun) error {
			cancel()
			return stand.undo(ctx, s)
		}
	}
	s := &scenarioRun{r: runner{logger: log.New(io.Discard, "", 0)}, def: def, cancel: cancel, done: make(chan struct{})}
	made := s.makeFault(ctx)
	s.returnLast(ctx)
	return s, made
}

// An interrupt, or the end of the background, at any moment of the fault or
// of its undo still returns the stand. The undo is tried three times in all:
// as the run ends only the tries the fault left, so an interrupt waits for a
// bounded return; only a stand that stays broken says what is left and how
// to make it anew.
func TestScenarioRun_returnStand(t *testing.T) {
	tests := []struct {
		name       string
		fault      faultStart
		fails      int
		wantMade   bool
		wantTries  int
		wantBroken bool
		wantFail   []string
	}{
		{name: "cancel at the end of the hold", fault: faultStart{breaks: true, cancelEnd: true}, wantMade: true, wantTries: 1},
		{name: "cancel in the hold", fault: faultStart{breaks: true, cancelEnd: true, err: context.Canceled}, wantTries: 1,
			wantFail: []string{"the fault: context canceled"}},
		{name: "cancel in the undo", fault: faultStart{breaks: true, cancelUndo: true}, wantMade: true, wantTries: 1},
		{name: "undo passed at its last try", fault: faultStart{breaks: true}, fails: undoTries - 1, wantMade: true, wantTries: undoTries},
		{name: "cut short, then undone at last", fault: faultStart{breaks: true, cancelEnd: true, err: context.Canceled}, fails: undoTries - 1,
			wantTries: undoTries, wantFail: []string{"the fault: context canceled"}},
		{name: "undo never passed", fault: faultStart{breaks: true}, fails: 2 * undoTries, wantTries: undoTries, wantBroken: true,
			wantFail: []string{"not returned in 3 tries, the last: kubectl: connection refused; the fake stand may be broken; " +
				"make infra-down and make infra-up make it anew"}},
		{name: "no fault made", fault: faultStart{err: errors.New("no pod")}, wantFail: []string{"the fault: no pod"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stand := &fakeStand{fails: tt.fails}
			s, made := tt.fault.lifecycle(stand)
			if made != tt.wantMade || stand.tries != tt.wantTries || stand.broken != tt.wantBroken {
				t.Errorf("made %v, tries %d, broken %v; want %v, %d, %v", made, stand.tries, stand.broken, tt.wantMade, tt.wantTries, tt.wantBroken)
			}
			failed := strings.Join(s.result.Failures, "\n")
			if len(s.result.Failures) != len(tt.wantFail) {
				t.Errorf("failures:\n%s\nwant %d of them", failed, len(tt.wantFail))
			}
			for _, want := range tt.wantFail {
				if !strings.Contains(failed, want) {
					t.Errorf("failures:\n%s\nwant one with %q", failed, want)
				}
			}
		})
	}
}
