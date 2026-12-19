package obs

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/grafana/pyroscope-go"
)

// version is the code a process runs, the label version of its profiles.
// The images of the kind stand are built without the repository's history
// and are told their tag by the linker (Dockerfile); a build on the machine
// leaves it empty and the build's own record of its commit is read instead.
var version string

// The rates the runtime samples locks and blocking at for their profiles:
// one contended mutex in mutexFraction, and one blocking event per
// blockRate spent blocked, every longer one. The runtime pays for them on
// every lock and every block, the hot path's too, so they are set only
// while Pyroscope is given and taken back when it stops; the soaks with and
// without profiles measure what they cost.
const (
	mutexFraction = 5
	blockRate     = int(time.Millisecond)
)

// profiler pushes a process's profiles to Pyroscope, and cancels the upload
// in flight when it stops.
type profiler struct {
	pyroscope *pyroscope.Profiler
	cancel    context.CancelFunc
	// mutexFraction is the runtime's before the profiler set its own.
	mutexFraction int
}

// startProfiler starts pushing the process's profiles to the Pyroscope at
// address, labelled with the service and its version. An empty address
// turns profiling off: nothing is started and nothing allocated, and the
// profiler returned is nil. The profiler's failures reach the service log
// through failures.
func startProfiler(service, address string, failures *errorHandler) (*profiler, error) {
	if address == "" {
		return nil, nil
	}
	parsed, err := url.Parse(address)
	if err != nil {
		return nil, fmt.Errorf("profiles address %q: %w", address, err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("profiles address %q: want a URL like http://localhost:4040", address)
	}

	ctx, cancel := context.WithCancel(context.Background())
	previousFraction := runtime.SetMutexProfileFraction(mutexFraction)
	runtime.SetBlockProfileRate(blockRate)
	started, err := pyroscope.Start(pyroscope.Config{
		ApplicationName: service,
		ServerAddress:   address,
		Tags:            map[string]string{"service": service, "version": codeVersion()},
		ProfileTypes: []pyroscope.ProfileType{
			pyroscope.ProfileCPU,
			pyroscope.ProfileAllocObjects, pyroscope.ProfileAllocSpace,
			pyroscope.ProfileInuseObjects, pyroscope.ProfileInuseSpace,
			pyroscope.ProfileGoroutines,
			pyroscope.ProfileMutexCount, pyroscope.ProfileMutexDuration,
			pyroscope.ProfileBlockCount, pyroscope.ProfileBlockDuration,
		},
		// The profiles of the heap would force a collection at every
		// upload, which the heap a soak judges would show.
		DisableGCRuns: true,
		HTTPClient: uploadClient{
			ctx: ctx,
			client: &http.Client{
				Transport: &http.Transport{DisableKeepAlives: true},
				Timeout:   exportTimeout,
			},
		},
		Logger: profileLog{failures: failures},
	})
	if err != nil {
		cancel()
		runtime.SetMutexProfileFraction(previousFraction)
		runtime.SetBlockProfileRate(0)
		return nil, fmt.Errorf("start the profiler: %w", err)
	}
	return &profiler{pyroscope: started, cancel: cancel, mutexFraction: previousFraction}, nil
}

// stop stops the profiling and returns when ctx is done at the latest: the
// upload still in flight then is cancelled, so the stop ends within moments
// and leaves nothing running. A nil profiler has nothing to stop.
func (p *profiler) stop(ctx context.Context) error {
	if p == nil {
		return nil
	}
	defer func() {
		runtime.SetMutexProfileFraction(p.mutexFraction)
		runtime.SetBlockProfileRate(0)
	}()
	stopped := make(chan struct{})
	go func() {
		_ = p.pyroscope.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		p.cancel()
		return nil
	case <-ctx.Done():
		p.cancel()
		<-stopped
		return ctx.Err()
	}
}

// uploadClient sends an upload on a connection of its own, as the export of
// the spans does, under the profiler's context: stopping the profiler
// cancels it. An upload that is not answered is given up on after
// exportTimeout.
type uploadClient struct {
	ctx    context.Context
	client *http.Client
}

func (c uploadClient) Do(request *http.Request) (*http.Response, error) {
	return c.client.Do(request.WithContext(c.ctx))
}

// profileLog hands the profiler's failures to the service log, as a failed
// export of spans is handed: a JSON line while the telemetry runs, nothing
// after its stop. Its progress lines are dropped.
type profileLog struct {
	failures *errorHandler
}

func (l profileLog) Errorf(format string, args ...any) {
	l.failures.Handle(fmt.Errorf("profiles: "+format, args...))
}

func (profileLog) Infof(string, ...any)  {}
func (profileLog) Debugf(string, ...any) {}

// codeVersion is version, else the commit the build recorded, marked when
// the tree had changes, else "unknown".
func codeVersion() string {
	if version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	var revision, modified string
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			modified = setting.Value
		}
	}
	if revision == "" {
		return "unknown"
	}
	if modified == "true" {
		return revision + "-modified"
	}
	return revision
}
