package chain

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// Take reads every process of the run and the stand's Redis into one
// sample, or counts the sample failed. A sample that failed is nil: as with
// the service, a series with a hole in it proves nothing, and the run fails.
func (c *Run) Take(ctx context.Context, client *http.Client, loadStarted time.Time, logger *log.Logger) *measure.ChainSample {
	at := time.Since(loadStarted)
	taken, err := c.read(ctx, client, at)
	if err != nil {
		c.failed++
		if c.firstError == "" {
			c.firstError = err.Error()
		}
		logger.Printf("%s: sample of the chain failed: %v", at.Round(time.Second), err)
		return nil
	}
	taken.Keycloak = c.keycloak.Last()
	c.samples = append(c.samples, taken)
	return &c.samples[len(c.samples)-1]
}

// programNames are the program names the processes a chain sample reads are
// known by: their footprints are read under them.
type programNames struct {
	line, feed, bff, realtime, settlement, player string
	// site is Node, which runs the server of the site.
	site string
}

func programsOf(cfg Config) programNames {
	return programNames{
		line: filepath.Base(cfg.LinePath), feed: filepath.Base(cfg.FeedPath), bff: filepath.Base(cfg.BFFPath),
		realtime: filepath.Base(cfg.RealtimePath), settlement: filepath.Base(cfg.SettlementPath), player: filepath.Base(cfg.PlayerPath),
		site: filepath.Base(cfg.NodePath),
	}
}

// read scrapes line-service, feed-simulator and the stand's Redis, which
// every run with a feed has, then whatever else runs, and puts the numbers
// in one sample.
func (c *Run) read(ctx context.Context, client *http.Client, at time.Duration) (measure.ChainSample, error) {
	now := time.Now()
	line, err := measure.ScrapeLine(ctx, client, c.lineMetricsURL)
	if err != nil {
		return measure.ChainSample{}, fmt.Errorf("line-service: %w", err)
	}
	line.FootprintBytes = measure.ProcessFootprints.Of(c.programs.line)
	feed, err := measure.ScrapeFeed(ctx, client, c.feedMetricsURL)
	if err != nil {
		return measure.ChainSample{}, fmt.Errorf("feed-simulator: %w", err)
	}
	feed.FootprintBytes = measure.ProcessFootprints.Of(c.programs.feed)
	memory, err := c.redis.UsedMemory(ctx)
	if err != nil {
		return measure.ChainSample{}, err
	}
	taken := measure.ChainSample{
		At:   at,
		Line: line,
		// Before the first sync the gauge is zero, and the age is counted
		// from the start of line-service, so that a catalog that is never
		// synced grows as old as the run.
		CatalogAge:           measure.ReconcileAge(now, line.CatalogSynced, c.started),
		Feed:                 feed,
		RedisUsedMemoryBytes: memory,
	}
	if err := c.readTheRest(ctx, client, &taken); err != nil {
		return measure.ChainSample{}, err
	}
	return taken, nil
}

// readTheRest scrapes the processes a run starts around its chain, each as
// soon as it has one: BFF, realtime-service, settlement-service,
// player-service and the site, with web-proxy beside it. A process that does
// not run is left out of the sample.
func (c *Run) readTheRest(ctx context.Context, client *http.Client, taken *measure.ChainSample) error {
	if c.bffMetricsURL != "" {
		scraped, err := measure.ScrapeBFF(ctx, client, c.bffMetricsURL)
		if err != nil {
			return fmt.Errorf("bff: %w", err)
		}
		scraped.FootprintBytes = measure.ProcessFootprints.Of(c.programs.bff)
		taken.BFF = &scraped
	}
	if c.realtimeMetricsURL != "" {
		scraped, err := measure.ScrapeRealtime(ctx, client, c.realtimeMetricsURL)
		if err != nil {
			return fmt.Errorf("realtime-service: %w", err)
		}
		scraped.FootprintBytes = measure.ProcessFootprints.Of(c.programs.realtime)
		taken.Realtime = &scraped
	}
	if c.settlementMetricsURL != "" {
		scraped, err := measure.ScrapeSettlement(ctx, client, c.settlementMetricsURL)
		if err != nil {
			return fmt.Errorf("settlement-service: %w", err)
		}
		scraped.FootprintBytes = measure.ProcessFootprints.Of(c.programs.settlement)
		taken.Settlement = &scraped
	}
	if c.playerMetricsURL != "" {
		scraped, err := measure.ScrapePlayer(ctx, client, c.playerMetricsURL)
		if err != nil {
			return fmt.Errorf("player-service: %w", err)
		}
		scraped.FootprintBytes = measure.ProcessFootprints.Of(c.programs.player)
		taken.Player = &scraped
	}
	if c.siteMetricsURL != "" {
		scraped, err := measure.ScrapeSite(ctx, client, c.siteMetricsURL)
		if err != nil {
			return fmt.Errorf("site: %w", err)
		}
		scraped.FootprintBytes = measure.ProcessFootprints.Of(c.programs.site)
		if scraped.ProxyMemoryBytes, err = c.readProxyMemory(ctx); err != nil {
			return fmt.Errorf("web-proxy: %w", err)
		}
		taken.Site = &scraped
	}
	return nil
}
