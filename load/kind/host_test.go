package main

import (
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
	"time"
)

// testRule is the rule of the stand, with pauses a test does not wait for.
var testRule = hostRule{
	QuietLoad: 8, QuietOthersPct: 150, QuietChecks: 3, QuietEvery: time.Millisecond, Wait: time.Second,
	SampleEvery: time.Millisecond, VoidOthersPct: 300, VoidSamples: 2,
}

// fakeProbe answers the samples in their order, then the last one again.
type fakeProbe struct {
	mu      sync.Mutex
	samples []hostSample
	err     error
	calls   int
}

func (p *fakeProbe) probe(context.Context) (hostSample, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.err != nil {
		return hostSample{}, p.err
	}
	s := p.samples[min(p.calls, len(p.samples))-1]
	s.At = time.Unix(int64(p.calls), 0).UTC()
	return s, nil
}

func TestParseLoadAvg(t *testing.T) {
	if load, err := parseLoadAvg("{ 3.27 2.10 1.95 }\n"); err != nil || load != 3.27 {
		t.Errorf("parseLoadAvg = %v, %v; want 3.27", load, err)
	}
	if _, err := parseLoadAvg("{ }"); err == nil {
		t.Error("an empty load average read as a number")
	}
}

// The programs of the stand and of the run are left out by their names;
// everything else is another program, its CPU summed and the busiest named.
func TestOthersCPU(t *testing.T) {
	ps := strings.Join([]string{
		"  98.8 /Applications/OrbStack.app/Contents/Frameworks/OrbStack Helper.app/Contents/MacOS/OrbStack Helper",
		" 120.0 /System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine",
		"  15.0 /Users/me/pocketbook/bin/kind-load",
		"  40.0 /usr/local/go/pkg/tool/darwin_arm64/compile",
		"  45.9 /Users/me/.rustup/toolchains/stable/bin/clippy-driver",
		"  44.6 /Users/me/.rustup/toolchains/stable/bin/clippy-driver",
		" 160.9 /System/Library/Frameworks/CoreServices.framework/mds_stores",
		"   0.0 /usr/sbin/cfprefsd",
		"   3.1 /usr/bin/linkd",
		"garbage",
	}, "\n")
	others, top := othersCPU(ps)
	if others < 254.4 || others > 254.6 {
		t.Errorf("others = %v %%, want 254.5: mds_stores, two clippy-drivers and linkd", others)
	}
	if want := "mds_stores 161 %, clippy-driver 90 %, linkd 3 %"; top != want {
		t.Errorf("top = %q, want %q", top, want)
	}
}

// A run is void on the rule's samples in a row above its share, and the
// samples are those that made it so.
func TestHostRule_voidSamples(t *testing.T) {
	sample := func(others float64) hostSample { return hostSample{OthersPct: others} }
	tests := []struct {
		name    string
		samples []hostSample
		want    []float64
	}{
		{name: "quiet", samples: []hostSample{sample(50), sample(120), sample(80)}},
		{name: "one busy sample at a time", samples: []hostSample{sample(400), sample(100), sample(500), sample(90)}},
		{name: "at the share, not above it", samples: []hostSample{sample(300), sample(300)}},
		{name: "two in a row", samples: []hostSample{sample(100), sample(350), sample(420), sample(500)}, want: []float64{350, 420}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := testRule.voidSamples(tt.samples)
			if len(got) != len(tt.want) {
				t.Fatalf("void samples = %+v, want %v", got, tt.want)
			}
			for i, s := range got {
				if s.OthersPct != tt.want[i] {
					t.Errorf("void sample %d = %v, want %v", i, s.OthersPct, tt.want[i])
				}
			}
		})
	}
}

// A run starts after the rule's quiet checks in a row: a busy one starts
// the count again, and a host busy past the wait is not quiet.
func TestHostRule_waitQuiet(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	quiet, busy, loaded := hostSample{Load: 3, OthersPct: 50}, hostSample{Load: 3, OthersPct: 400}, hostSample{Load: 9, OthersPct: 10}
	probe := &fakeProbe{samples: []hostSample{quiet, quiet, busy, loaded, quiet, quiet, quiet}}
	if _, err := testRule.waitQuiet(context.Background(), probe.probe, logger); err != nil {
		t.Fatal(err)
	}
	if probe.calls != 7 {
		t.Errorf("%d checks, want 7: two quiet, two busy, then three quiet in a row", probe.calls)
	}

	rule := testRule
	rule.Wait = 20 * time.Millisecond
	_, err := rule.waitQuiet(context.Background(), (&fakeProbe{samples: []hostSample{busy}}).probe, logger)
	if !errors.Is(err, errHostNotQuiet) {
		t.Errorf("error %v from a host busy past the wait, want errHostNotQuiet", err)
	}
	probeErr := errors.New("no ps")
	if _, err := rule.waitQuiet(context.Background(), (&fakeProbe{err: probeErr}).probe, logger); !errors.Is(err, probeErr) || errors.Is(err, errHostNotQuiet) {
		t.Errorf("error %v from a probe that fails, want its own", err)
	}
}

// The watch samples until it is finished, and stops then.
func TestWatchHost(t *testing.T) {
	probe := &fakeProbe{samples: []hostSample{{Load: 2, OthersPct: 40}}}
	watch := watchHost(context.Background(), probe.probe, time.Millisecond)
	for {
		probe.mu.Lock()
		calls := probe.calls
		probe.mu.Unlock()
		if calls >= 3 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	samples, err := watch.finish()
	if err != nil || len(samples) < 3 {
		t.Errorf("finish = %d samples, %v; want 3 at least and no error", len(samples), err)
	}
}

// A run waits for a quiet host and is void when other programs took the
// cores during it; with no probe it runs unwatched and says why; a host
// busy past the wait makes it void before it began.
func TestRunner_host(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	quiet, busy := hostSample{Load: 2, OthersPct: 40}, hostSample{Load: 6, OthersPct: 450}

	t.Run("no probe", func(t *testing.T) {
		r := runner{cfg: config{host: testRule}, logger: logger, probeNote: "not on linux"}
		var rep report
		watch, started := r.quietHost(context.Background(), &rep)
		if watch != nil || !started || rep.HostLoad.Note != "not on linux" {
			t.Errorf("watch %v, started %v, note %q; want an unwatched run with its note", watch, started, rep.HostLoad.Note)
		}
		r.judgeHost(watch, &rep)
		if rep.Void {
			t.Error("an unwatched run is void")
		}
	})
	t.Run("busy past the wait", func(t *testing.T) {
		rule := testRule
		rule.Wait = 10 * time.Millisecond
		r := runner{cfg: config{host: rule}, logger: logger, probe: (&fakeProbe{samples: []hostSample{busy}}).probe}
		var rep report
		if _, started := r.quietHost(context.Background(), &rep); started || !rep.Void || rep.Failure != "" {
			t.Errorf("started %v, void %v, failure %q; want a void run that never began", started, rep.Void, rep.Failure)
		}
	})
	t.Run("busy during the run", func(t *testing.T) {
		probe := &fakeProbe{samples: []hostSample{quiet, quiet, quiet, busy}}
		r := runner{cfg: config{host: testRule}, logger: logger, probe: probe.probe}
		var rep report
		watch, started := r.quietHost(context.Background(), &rep)
		if !started || watch == nil {
			t.Fatalf("started %v, watch %v; want a watched run", started, watch)
		}
		for {
			probe.mu.Lock()
			calls := probe.calls
			probe.mu.Unlock()
			if calls >= 6 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		r.judgeHost(watch, &rep)
		if !rep.Void || len(rep.HostLoad.Void) != 2 || rep.verdict() != "void" {
			t.Errorf("void %v with %d samples, verdict %s; want void on two busy samples", rep.Void, len(rep.HostLoad.Void), rep.verdict())
		}
	})
}

// The report says how busy the host was, and on a void run which samples
// made it void.
func TestHostSection(t *testing.T) {
	at := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	h := hostLoad{
		EveryS: 15, WaitedS: 60, VoidOthersPct: 300, VoidSamples: 2,
		Samples: []hostSample{{At: at, Load: 3, OthersPct: 50}, {At: at.Add(15 * time.Second), Load: 7, OthersPct: 420, Top: "clippy-driver 380 %"}, {At: at.Add(30 * time.Second), Load: 9, OthersPct: 500, Top: "mds_stores 400 %"}},
	}
	h.Void = testRule.voidSamples(h.Samples)
	var b strings.Builder
	hostSection(&b, h)
	text := b.String()
	for _, want := range []string{
		"every 15s: load median 7.00, highest 9.00; their CPU median 420 %, highest 500 % of one core; the run waited 1m0s",
		"**Void:** programs of the host outside the stand held more than 300 % of one core for 2 samples in a row",
		"| 2026-12-21T01:00:15Z | 7.00 | 420 | clippy-driver 380 % |",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the section has no %q:\n%s", want, text)
		}
	}
	b.Reset()
	hostSection(&b, hostLoad{Note: "the host was not sampled: on linux"})
	if !strings.Contains(b.String(), "- Programs of the host: the host was not sampled: on linux") {
		t.Errorf("an unsampled host reads %q", b.String())
	}
}

// On macOS the probe reads this machine: its load average and the CPU of
// its programs outside the stand.
func TestDarwinProbe(t *testing.T) {
	probe, note := newHostProbe()
	if probe == nil {
		t.Skip(note)
	}
	s, err := probe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if s.Load < 0 || s.OthersPct < 0 || s.At.IsZero() {
		t.Errorf("sample = %+v, want a load, a share and a time", s)
	}
}
