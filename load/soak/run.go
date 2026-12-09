package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const (
	// hangAfter is how long a request may wait for its reply: one that waits
	// longer is a hang. The same limit holds for the requests of the harness.
	hangAfter = 5 * time.Second
	// sampleEvery is how often the state of the service is read.
	sampleEvery = 5 * time.Second
	// startTimeout is how long the service may take to answer its first
	// /healthz.
	startTimeout = 15 * time.Second
	// serviceShutdown is the time the service is given to stop.
	serviceShutdown = 10 * time.Second
	// stopGrace is how long a process that was asked to stop may take before
	// it is killed. It is longer than serviceShutdown, so a service that uses
	// its whole deadline still exits by itself and its exit code tells how
	// the stop went.
	stopGrace = serviceShutdown + 5*time.Second
	// k6Slack is the time k6 may take on top of the load: to start, to let
	// the last requests end and to write its summary.
	k6Slack = time.Minute
	// progressEvery: one sample in this many is printed.
	progressEvery = 6
)

// config is what the harness is told on its command line.
type config struct {
	Profile     string
	BudgetsPath string
	ScriptPath  string
	ServicePath string
	// ServiceAddr is the address the service is started on.
	ServiceAddr string
	K6Path      string
	// TracesEndpoint is the Collector endpoint the service exports spans to.
	TracesEndpoint string
	// CollectorHealthURL answers with 200 when the stand is up.
	CollectorHealthURL string
	ReportsDir         string
	SampleEvery        time.Duration
}

// run does one load run: it starts the service, drives it with k6, samples
// it, judges the result, writes the report and stops everything it started.
//
// passed tells whether the run held its budgets. An error means there was no
// run to judge: the profile was refused, the stand is down or the service did
// not start.
func run(ctx context.Context, cfg config, logger *log.Logger) (passed bool, err error) {
	p, err := loadProfile(cfg.BudgetsPath, cfg.Profile)
	if err != nil {
		return false, err
	}
	serviceURL, err := localURL(cfg.ServiceAddr)
	if err != nil {
		return false, err
	}

	client := newClient()
	defer client.CloseIdleConnections()

	if err := answers(ctx, client, cfg.CollectorHealthURL); err != nil {
		return false, fmt.Errorf("the stand is not up, run `make up` first: its Collector does not answer: %w", err)
	}
	// A service left over from another run would be measured instead of the
	// one started here.
	if answers(ctx, client, serviceURL+"/healthz") == nil {
		return false, fmt.Errorf("something already answers at %s: stop the wallet-service running there", serviceURL)
	}

	if err := os.MkdirAll(cfg.ReportsDir, 0o750); err != nil {
		return false, fmt.Errorf("create the reports directory: %w", err)
	}
	started := time.Now().UTC()
	base := filepath.Join(cfg.ReportsDir, p.Name+"-"+started.Format("20060102T150405Z"))
	serviceLog, k6Log := base+"-wallet.log", base+"-k6.log"
	// k6 resolves a relative path against its own idea of the working
	// directory, so it gets an absolute one.
	summaryPath, err := filepath.Abs(base + "-k6.json")
	if err != nil {
		return false, err
	}

	logger.Printf("profile %s: GET /healthz at %d requests/s for %s", p.Name, p.Rate, time.Duration(p.Duration))

	service, err := startChild(serviceLog, stopGrace, serviceEnv(cfg), cfg.ServicePath)
	if err != nil {
		return false, err
	}
	// From here on every way out of this function stops the service.
	defer service.halt()
	if err := waitReady(ctx, client, service, serviceURL+"/healthz"); err != nil {
		return false, fmt.Errorf("%w; its log is %s", err, serviceLog)
	}
	logger.Printf("wallet-service is up on %s, its log is %s", cfg.ServiceAddr, serviceLog)

	k6, err := startChild(k6Log, stopGrace, os.Environ(), cfg.K6Path, k6Args(cfg, p, serviceURL, summaryPath)...)
	if err != nil {
		return false, err
	}
	defer k6.halt()

	samples, failedSamples, abandoned := watch(ctx, client, cfg, p, service, k6, serviceURL+"/metrics", logger)
	// Nothing has asked the service to stop yet: if it is gone, it crashed.
	// This is checked here and not only inside watch, so that a crash in the
	// last moment of the load, when k6 exits too, is not missed.
	serviceDied := service.hasExited()
	switch {
	case ctx.Err() != nil:
		// An interrupt from the terminal reaches k6 and the service as well,
		// and either may have exited before the harness noticed the signal.
		// The reason is the interrupt, and a load cut short is not judged.
		abandoned = "the run was interrupted"
	case serviceDied:
		abandoned = "the service exited during the run: " + service.ending()
	}

	k6.halt()
	service.halt()

	rep := report{
		Profile:   p.Name,
		StartedAt: started,
		Duration:  p.Duration,
		Rate:      p.Rate,
		Host:      thisHost(),
		Failures:  []string{},
		Samples:   samples,
	}
	fail := func(format string, args ...any) {
		rep.Failures = append(rep.Failures, fmt.Sprintf(format, args...))
	}

	loadEnded := abandoned == "" && k6.exitCode() == 0
	switch {
	case abandoned != "":
		fail("%s", abandoned)
	case !loadEnded:
		fail("k6 failed: %s; its log is %s", k6.ending(), k6Log)
	}
	if failedSamples > 0 {
		fail("%d of %d samples failed: the service did not give its /metrics within %s",
			failedSamples, failedSamples+len(samples), hangAfter)
	}
	if !serviceDied && service.exitCode() != 0 {
		fail("the service did not stop cleanly within %s: %s; its log is %s",
			stopGrace, service.ending(), serviceLog)
	}

	if loadEnded {
		measured, err := readAndMeasure(p, summaryPath, samples)
		if err != nil {
			fail("%v", err)
		} else {
			rep.Outcome = &measured
			rep.Checks = judge(p.Budgets, measured)
		}
	}

	rep.Passed = len(rep.Failures) == 0 && allPass(rep.Checks)
	if err := rep.write(base); err != nil {
		return false, err
	}
	rep.print(logger)
	logger.Printf("report: %s.md and %s.json", base, base)
	return rep.Passed, nil
}

// watch samples the service while k6 runs. It returns when k6 or the service
// has exited, with abandoned empty, or when the run cannot go on for another
// reason, with that reason.
func watch(
	ctx context.Context, client *http.Client, cfg config, p profile,
	service, k6 *child, metricsURL string, logger *log.Logger,
) (samples []sample, failed int, abandoned string) {
	started := time.Now()
	ticker := time.NewTicker(cfg.SampleEvery)
	defer ticker.Stop()
	limit := time.NewTimer(time.Duration(p.Duration) + k6Slack)
	defer limit.Stop()

	take := func() {
		if ctx.Err() != nil {
			return
		}
		at := time.Since(started)
		rssBytes, goroutines, err := scrape(ctx, client, metricsURL)
		if err != nil {
			failed++
			logger.Printf("%s: sample failed: %v", at.Round(time.Second), err)
			return
		}
		if len(samples)%progressEvery == 0 {
			logger.Printf("%s: RSS %s MiB, %s goroutines", at.Round(time.Second), number(rssBytes/bytesInMiB), number(goroutines))
		}
		samples = append(samples, sample{At: at, RSSBytes: rssBytes, Goroutines: goroutines})
	}

	take()
	for {
		select {
		case <-ticker.C:
			take()
		case <-k6.exited:
			return samples, failed, ""
		case <-service.exited:
			// A crash: run finds the service gone and says so.
			return samples, failed, ""
		case <-limit.C:
			return samples, failed, fmt.Sprintf("k6 was still running %s after the load should have ended", k6Slack)
		case <-ctx.Done():
			return samples, failed, "the run was interrupted"
		}
	}
}

// waitReady returns nil once the service answers its /healthz.
func waitReady(ctx context.Context, client *http.Client, service *child, healthzURL string) error {
	limit := time.NewTimer(startTimeout)
	defer limit.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()

	for {
		if answers(ctx, client, healthzURL) == nil {
			return nil
		}
		select {
		case <-retry.C:
		case <-service.exited:
			return fmt.Errorf("the service exited before it answered /healthz: %s", service.ending())
		case <-limit.C:
			return fmt.Errorf("the service did not answer /healthz within %s", startTimeout)
		case <-ctx.Done():
			return errors.New("interrupted while the service was starting")
		}
	}
}

// readAndMeasure reads the summary k6 has written and turns it, with the
// samples, into the outcome of the run.
func readAndMeasure(p profile, summaryPath string, samples []sample) (outcome, error) {
	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return outcome{}, fmt.Errorf("read the summary of k6: %w", err)
	}
	var summary k6Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return outcome{}, fmt.Errorf("summary of k6 in %s: %w", summaryPath, err)
	}
	return measure(p, summary, samples)
}

// localURL returns the URL at which the harness reaches a service that
// listens on listenAddr.
func localURL(listenAddr string) (string, error) {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("service address %q: %w", listenAddr, err)
	}
	// A service on every interface is reached through loopback, by number:
	// the name localhost may resolve to IPv6 first.
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

// serviceEnv is the environment of the service: that of the harness with the
// service's own variables set. Of two values for one variable the later wins.
func serviceEnv(cfg config) []string {
	return append(os.Environ(),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
	)
}

func k6Args(cfg config, p profile, serviceURL, summaryPath string) []string {
	return []string{
		"run",
		// No progress bar: the output goes to a file.
		"--quiet",
		// k6 otherwise sends usage statistics to its vendor.
		"--no-usage-report",
		"--env", "BASE_URL=" + serviceURL,
		"--env", "RATE=" + strconv.Itoa(p.Rate),
		"--env", "DURATION=" + time.Duration(p.Duration).String(),
		"--env", "HANG_TIMEOUT=" + hangAfter.String(),
		"--env", "SUMMARY=" + summaryPath,
		cfg.ScriptPath,
	}
}
