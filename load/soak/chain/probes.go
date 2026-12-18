package chain

import (
	"context"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// Process is a process the chain started and the log it writes.
type Process struct {
	Name  string
	Log   string
	Child *Child
}

// Result is what the chain's samples and its end came to.
type Result struct {
	Samples []measure.ChainSample
	// Failed counts the samples that could not be taken, FirstError names
	// the first; Failures fail the run beyond its budgets.
	Failed     int
	FirstError string
	Failures   []string
	// Notes tell what the chain could not read and does not judge.
	Notes []string
	// LineRecords are the line.odds states the harness read.
	LineRecords []measure.LineRecord
}

// SampleBFF has the chain samples read BFF's /metrics from now on.
func (c *Run) SampleBFF(metricsURL string) {
	c.bffMetricsURL = metricsURL
}

// SampleRealtime has the chain samples read realtime-service's /metrics
// from now on.
func (c *Run) SampleRealtime(metricsURL string) {
	c.realtimeMetricsURL = metricsURL
}

// SampleSettlement has the chain samples read settlement-service's
// /metrics from now on.
func (c *Run) SampleSettlement(metricsURL string) {
	c.settlementMetricsURL = metricsURL
}

// SamplePlayer has the chain samples read player-service's /metrics from
// now on.
func (c *Run) SamplePlayer(metricsURL string) {
	c.playerMetricsURL = metricsURL
}

// SampleSite has the chain samples read the site's /metrics and, with
// proxyMemory, web-proxy's memory, until StopSamplingSite.
func (c *Run) SampleSite(metricsURL string, proxyMemory func(context.Context) (float64, error)) {
	c.siteMetricsURL, c.readProxyMemory = metricsURL, proxyMemory
}

// StopSamplingSite ends the site's samples once the site has stopped.
func (c *Run) StopSamplingSite() {
	c.siteMetricsURL = ""
}

// SampleKeycloak adds the latest reading of Keycloak's container to every
// chain sample from now on.
func (c *Run) SampleKeycloak(w *measure.KeycloakWatch) {
	c.keycloak = w
}

// Watch is the reader of feed.odds and line.odds; nil when the profile
// does not watch the line.
func (c *Run) Watch() *measure.LineWatch {
	return c.watch
}

// Processes are the processes the chain started: line-service, then
// feed-simulator.
func (c *Run) Processes() []Process {
	return []Process{
		{Name: measure.LineProcess, Log: c.lineLog, Child: c.line},
		{Name: measure.FeedProcess, Log: c.feedLog, Child: c.feed},
	}
}

// Result is what the chain's samples and end came to so far.
func (c *Run) Result() Result {
	return Result{
		Samples: c.samples, Failed: c.failed, FirstError: c.firstError, Failures: c.failures,
		Notes: c.notes, LineRecords: c.lineRecords,
	}
}

// Seed is feed-simulator's scenario: one number names and repeats the
// run's whole feed.
func (c *Run) Seed() uint64 {
	return c.seed
}
