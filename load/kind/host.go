package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The laptop that runs the stand is shared, and while other programs of it
// take cores the stand measures them, not the code: on one code the limit
// came out anywhere from 100 to 700 bets a second. A run therefore starts on
// a quiet host and is void when other programs took the cores during it.

// hostSample is one look at the host: its load average over a minute, the
// CPU of its programs outside the stand in percent of one core, and the
// busiest of those.
type hostSample struct {
	At        time.Time `json:"at"`
	Load      float64   `json:"load"`
	OthersPct float64   `json:"others_pct"`
	Top       string    `json:"top,omitempty"`
}

func (s hostSample) String() string {
	return fmt.Sprintf("load %.2f, others %.0f %%; top: %s", s.Load, s.OthersPct, s.Top)
}

// hostRule is when the host is quiet enough to start, how it is watched,
// and when the programs outside the stand made a run void.
type hostRule struct {
	QuietLoad      float64
	QuietOthersPct float64
	QuietChecks    int
	QuietEvery     time.Duration
	Wait           time.Duration
	SampleEvery    time.Duration
	VoidOthersPct  float64
	VoidSamples    int
}

// hostLoad is what the programs of the host did during a run.
type hostLoad struct {
	// Note is why the host was not sampled, or some samples failed.
	Note string `json:"note,omitempty"`
	// EveryS is how often the host was sampled; VoidOthersPct and
	// VoidSamples are the rule that makes a run void.
	EveryS        float64 `json:"every_s"`
	VoidOthersPct float64 `json:"void_others_pct"`
	VoidSamples   int     `json:"void_samples"`
	// WaitedS is how long the run waited for a quiet host before it began.
	WaitedS float64      `json:"waited_s"`
	Samples []hostSample `json:"samples,omitempty"`
	// Void are the samples that made the run void, the first that held the
	// rule's share for its samples in a row; none for a valid run.
	Void []hostSample `json:"void,omitempty"`
}

// hostProbe looks at the host once.
type hostProbe func(ctx context.Context) (hostSample, error)

// newHostProbe is the probe of this machine, or why there is none. On macOS
// the stand runs in the virtual machine of OrbStack or Docker, so every
// process of it is one of theirs on the host; elsewhere its containers are
// processes of the host, which no name tells from the others.
func newHostProbe() (hostProbe, string) {
	if runtime.GOOS != "darwin" {
		return nil, fmt.Sprintf("the host was not sampled: on %s the processes of the stand are the host's own, "+
			"and no name tells them from other programs", runtime.GOOS)
	}
	return darwinProbe, ""
}

func darwinProbe(ctx context.Context) (hostSample, error) {
	loadavg, err := cLocale(exec.CommandContext(ctx, "sysctl", "-n", "vm.loadavg")).Output()
	if err != nil {
		return hostSample{}, fmt.Errorf("read the load average: %w", err)
	}
	load, err := parseLoadAvg(string(loadavg))
	if err != nil {
		return hostSample{}, err
	}
	ps, err := cLocale(exec.CommandContext(ctx, "ps", "-A", "-o", "pid=,ppid=,%cpu=,comm=")).Output()
	if err != nil {
		return hostSample{}, fmt.Errorf("read the CPU of the programs: %w", err)
	}
	others, top, err := othersCPU(string(ps), os.Getpid())
	if err != nil {
		return hostSample{}, err
	}
	return hostSample{At: time.Now().UTC(), Load: load, OthersPct: others, Top: top}, nil
}

// cLocale runs cmd in the C locale: under a locale with a decimal comma ps
// prints 0,0, which no float reads.
func cLocale(cmd *exec.Cmd) *exec.Cmd {
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	return cmd
}

// parseLoadAvg reads the load average over a minute from sysctl's
// "{ 1.23 1.10 1.05 }".
func parseLoadAvg(out string) (float64, error) {
	fields := strings.Fields(strings.Trim(strings.TrimSpace(out), "{}"))
	if len(fields) == 0 {
		return 0, fmt.Errorf("the load average reads %q", out)
	}
	load, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return 0, fmt.Errorf("the load average reads %q: %w", out, err)
	}
	return load, nil
}

// standNameParts name the programs of the virtual machine of OrbStack or
// Docker, which every container of the stand runs in.
var standNameParts = []string{"OrbStack", "Virtualization", "com.docker"}

// standProcess tells whether the program of a path is the stand's.
func standProcess(path string) bool {
	name := path[strings.LastIndex(path, "/")+1:]
	return slices.ContainsFunc(standNameParts, func(part string) bool { return strings.Contains(name, part) })
}

// psProcess is one line of ps -A -o pid=,ppid=,%cpu=,comm=.
type psProcess struct {
	pid, ppid int
	cpu       float64
	path      string
}

// parsePS reads the lines of ps -A -o pid=,ppid=,%cpu=,comm= and leaves out
// those it cannot read. The path of a program comes last and may hold
// spaces.
func parsePS(ps string) []psProcess {
	var procs []psProcess
	for _, line := range strings.Split(ps, "\n") {
		pidText, rest := cutField(line)
		ppidText, rest := cutField(rest)
		cpuText, rest := cutField(rest)
		pid, errPID := strconv.Atoi(pidText)
		ppid, errPPID := strconv.Atoi(ppidText)
		cpu, errCPU := strconv.ParseFloat(cpuText, 64)
		path := strings.TrimSpace(rest)
		if errors.Join(errPID, errPPID, errCPU) != nil || path == "" {
			continue
		}
		procs = append(procs, psProcess{pid: pid, ppid: ppid, cpu: cpu, path: path})
	}
	return procs
}

// cutField cuts the first field off a line of ps.
func cutField(line string) (string, string) {
	field, rest, _ := strings.Cut(strings.TrimLeft(line, " "), " ")
	return field, rest
}

// ownProcesses are the process self and its descendants: the program and
// what it runs on the host, kubectl, Terraform, docker and ps.
func ownProcesses(procs []psProcess, self int) map[int]bool {
	children := map[int][]int{}
	for _, p := range procs {
		children[p.ppid] = append(children[p.ppid], p.pid)
	}
	own := map[int]bool{}
	queue := []int{self}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		if own[pid] {
			continue
		}
		own[pid] = true
		queue = append(queue, children[pid]...)
	}
	return own
}

// othersCPU sums the CPU of the programs outside the stand and the run in
// the lines of ps -A -o pid=,ppid=,%cpu=,comm=, and names the four busiest
// of them by program. The run's own processes are self and its descendants,
// not those of a name: make kind-load has built the program before it
// starts and k6 runs in the cluster, so a go, compile or k6 on the host is
// another program's. An output with no line it reads is an error.
func othersCPU(ps string, self int) (float64, string, error) {
	procs := parsePS(ps)
	if len(procs) == 0 {
		// No program would read as a quiet host, and no run would be void.
		return 0, "", fmt.Errorf("no line of ps reads as a program: %q", tail(ps, 3))
	}
	own := ownProcesses(procs, self)
	byName := map[string]float64{}
	var others float64
	for _, p := range procs {
		if p.cpu == 0 || own[p.pid] || standProcess(p.path) {
			continue
		}
		others += p.cpu
		byName[p.path[strings.LastIndex(p.path, "/")+1:]] += p.cpu
	}
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	slices.SortFunc(names, func(a, b string) int {
		if byName[a] != byName[b] {
			if byName[a] > byName[b] {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})
	var top []string
	for _, name := range names[:min(4, len(names))] {
		top = append(top, fmt.Sprintf("%s %.0f %%", name, byName[name]))
	}
	return others, strings.Join(top, ", "), nil
}

// errHostNotQuiet is a host that stayed busy past the rule's wait.
var errHostNotQuiet = errors.New("the host was not quiet")

// quiet tells whether the host may start a run.
func (r hostRule) quiet(s hostSample) bool {
	return s.Load < r.QuietLoad && s.OthersPct < r.QuietOthersPct
}

// waitQuiet waits until the host is quiet for the rule's checks in a row and
// returns how long it waited; past the rule's wait it returns an error.
func (r hostRule) waitQuiet(ctx context.Context, probe hostProbe, logger *log.Logger) (time.Duration, error) {
	start, lastLog, quietChecks := time.Now(), time.Time{}, 0
	for {
		s, err := probe(ctx)
		if err != nil {
			return time.Since(start), err
		}
		if r.quiet(s) {
			quietChecks++
		} else {
			quietChecks = 0
			if time.Since(lastLog) >= 5*time.Minute {
				logger.Printf("waiting for a quiet host, load under %v and others under %.0f %%: %s", r.QuietLoad, r.QuietOthersPct, s)
				lastLog = time.Now()
			}
		}
		if quietChecks >= r.QuietChecks {
			return time.Since(start), nil
		}
		if time.Since(start) >= r.Wait {
			return time.Since(start), fmt.Errorf("%w for %d checks in a row within %s: %s", errHostNotQuiet, r.QuietChecks, r.Wait, s)
		}
		select {
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-time.After(r.QuietEvery):
		}
	}
}

// voidSamples are the first samples in a row, as many as the rule says,
// in which the programs outside the stand held more than its share; none
// when no such run of samples came.
func (r hostRule) voidSamples(samples []hostSample) []hostSample {
	busy := 0
	for i, s := range samples {
		if s.OthersPct <= r.VoidOthersPct {
			busy = 0
			continue
		}
		busy++
		if busy >= r.VoidSamples {
			return slices.Clone(samples[i-busy+1 : i+1])
		}
	}
	return nil
}

// hostWatch samples the host every SampleEvery until it is stopped.
type hostWatch struct {
	mu      sync.Mutex
	samples []hostSample
	errs    []error
	stop    context.CancelFunc
	done    chan struct{}
}

func watchHost(ctx context.Context, probe hostProbe, every time.Duration) *hostWatch {
	ctx, stop := context.WithCancel(ctx)
	w := &hostWatch{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			s, err := probe(ctx)
			w.mu.Lock()
			if err == nil {
				w.samples = append(w.samples, s)
			} else if ctx.Err() == nil {
				w.errs = append(w.errs, err)
			}
			w.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return w
}

// finish stops the watch and returns its samples and the first sample that
// failed, if one did.
func (w *hostWatch) finish() ([]hostSample, error) {
	w.stop()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	var err error
	if len(w.errs) > 0 {
		err = fmt.Errorf("%d samples of the host failed, the first: %w", len(w.errs), w.errs[0])
	}
	return w.samples, err
}

// hostSection is the host's part of the report: how busy its programs
// outside the stand were, and the samples that made the run void.
func hostSection(b *strings.Builder, h hostLoad) {
	if len(h.Samples) == 0 {
		if h.Note != "" {
			fmt.Fprintf(b, "- Programs of the host: %s\n", h.Note)
		}
		return
	}
	loads := make([]float64, len(h.Samples))
	others := make([]float64, len(h.Samples))
	for i, s := range h.Samples {
		loads[i], others[i] = s.Load, s.OthersPct
	}
	fmt.Fprintf(b, "- Programs of the host outside the stand, every %s: load median %.2f, highest %.2f; "+
		"their CPU median %.0f %%, highest %.0f %% of one core; the run waited %s for a quiet host\n",
		time.Duration(h.EveryS*float64(time.Second)), median(loads), slices.Max(loads), median(others), slices.Max(others),
		time.Duration(h.WaitedS*float64(time.Second)).Round(time.Second))
	if h.Note != "" {
		fmt.Fprintf(b, "- %s\n", h.Note)
	}
	if len(h.Void) == 0 {
		return
	}
	fmt.Fprintf(b, "\n**Void:** programs of the host outside the stand held more than %.0f %% of one core for %d samples in a row, "+
		"so the run measured them, not the stand:\n\n",
		h.VoidOthersPct, h.VoidSamples)
	b.WriteString("| Time | Load | Others, % of a core | Busiest |\n| --- | --- | --- | --- |\n")
	for _, s := range h.Void {
		fmt.Fprintf(b, "| %s | %.2f | %.0f | %s |\n", s.At.Format(time.RFC3339), s.Load, s.OthersPct, s.Top)
	}
}

// median is the middle of the values, the mean of the two middle ones for
// an even count.
func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}
