package chain

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// Finish ends the chain of a run: feed-simulator stops and publishes the
// results of the markets it kept live, the line closes, the catalog in Redis
// is compared with it, and both copies of the line empty. Every step that
// does not happen is a failure of the run.
//
// wallet-service still runs here: its copy of the line has to empty too.
func (c *Run) Finish(ctx context.Context, client *http.Client, serviceMetricsURL string, logger *log.Logger) {
	fail := func(format string, args ...any) {
		c.failures = append(c.failures, fmt.Sprintf(format, args...))
	}

	// The feed is asked to stop; the results of its live markets go out in
	// its shutdown.
	c.feed.Halt()
	if code := c.feed.ExitCode(); code != 0 {
		fail("feed-simulator did not stop cleanly within %s: %s; its log is %s", StopGrace, c.feed.Ending(), c.feedLog)
	}
	logger.Print("feed-simulator has stopped; the markets it kept live are waited for")

	if err := c.watch.WaitForTheMarketsToClose(ctx, c.closeWait); err != nil {
		if errors.Is(err, harness.ErrInterrupted) {
			return
		}
		fail("%s", err)
		return
	}
	// The catalog follows the line by one sync; the line has just stopped
	// changing, so the sync that carries the last of it is waited for.
	if !harness.Sleep(ctx, catalogSettleSyncs*c.catalogSyncEvery) {
		return
	}
	c.compare(ctx, logger)

	// The tombstones of the closed markets are what bounds the memory of the
	// line: both copies have to come back to nothing.
	if err := c.emptied(ctx, client, serviceMetricsURL); err != nil {
		if errors.Is(err, harness.ErrInterrupted) {
			return
		}
		fail("the line did not empty: %s", err)
		return
	}
	logger.Print("every copy of the line is empty: the tombstones of the closed markets bound them")

	// The names of the history stay after the line: what the run left in
	// Redis is judged by its budget.
	keysCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	keys, err := c.redis.KeysBesideTheCatalog(keysCtx)
	if err != nil {
		fail("the keys of Redis at the end could not be read: %v", err)
		return
	}
	c.keysAdded = keys - c.keysAtStart
	logger.Printf("Redis holds %s keys more than at the start: the names of the history of the run", measure.Format(c.keysAdded))
}

// compare reads the catalog of matches from Redis and compares it with the
// line the harness has read. A match the harness has just read a message
// about is left out and counted: the sync that carries it may still be to
// come.
func (c *Run) compare(ctx context.Context, logger *log.Logger) {
	readCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	inRedis, err := c.redis.Catalog(readCtx)
	if err != nil {
		c.failures = append(c.failures, fmt.Sprintf("the catalog of matches could not be read: %v", err))
		return
	}
	wanted, settling := c.watch.CatalogOfTheLine(time.Now(), catalogSettleSyncs*c.catalogSyncEvery)
	c.mismatches, c.settling = measure.CompareCatalogs(wanted, measure.Settled(inRedis, settling)), len(settling)
	logger.Printf("the catalog of matches holds %d matches, the line %d; %d mismatches, %d matches still settling",
		len(inRedis), len(wanted), len(c.mismatches), c.settling)
}

// emptied returns once line-service, wallet-service and, when it runs,
// realtime-service all report no selection in their copy of the line.
func (c *Run) emptied(ctx context.Context, client *http.Client, serviceMetricsURL string) error {
	var ofLine, ofService, ofRealtime float64
	var readErr error
	err := harness.Until(ctx, c.emptyWait, func() bool {
		readCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
		defer cancel()
		line, err := measure.ScrapeLine(readCtx, client, c.lineMetricsURL)
		if err != nil {
			readErr = err
			return false
		}
		service, err := measure.ScrapeWallet(readCtx, client, serviceMetricsURL)
		if err != nil {
			readErr = err
			return false
		}
		ofRealtime = 0
		if c.realtimeMetricsURL != "" {
			realtime, err := measure.ScrapeRealtime(readCtx, client, c.realtimeMetricsURL)
			if err != nil {
				readErr = err
				return false
			}
			ofRealtime = realtime.LineSelections
		}
		readErr = nil
		ofLine, ofService = line.Selections, service.LineSelections
		return ofLine == 0 && ofService == 0 && ofRealtime == 0
	}, func() error {
		if readErr != nil {
			return fmt.Errorf("the selections of the line could not be read: %w", readErr)
		}
		// As with the markets that do not close: selections of an earlier
		// run stay in the line, because no result closes them and nothing
		// removes them.
		return fmt.Errorf("line-service still holds %s selections, wallet-service %s and realtime-service %s, %s after the markets closed;"+
			" a stand an earlier run left dirty keeps selections no tombstone removes",
			measure.Format(ofLine), measure.Format(ofService), measure.Format(ofRealtime), c.emptyWait)
	})
	return err
}

// ReadKafkaLog reads the stand's Kafka log at the end of the run: once
// every service has stopped writing to it, and before the canary reads
// every topic. Without a reading at the start there is no change to tell,
// and the note on the start says why.
func (c *Run) ReadKafkaLog(ctx context.Context, logger *log.Logger) {
	if c.kafkaAtStart == nil {
		return
	}
	atEnd := c.readKafkaLog(ctx, "at the end")
	if atEnd == nil {
		return
	}
	growth := measure.KafkaLogGrowthOf(*c.kafkaAtStart, *atEnd)
	c.kafkaGrowth = &growth
	logger.Printf("the Kafka log holds %s MiB, against %s MiB at the start of the chain",
		measure.Format(growth.AtEndMiB), measure.Format(growth.AtStartMiB))
}

// readKafkaLog asks the broker what its log holds. A broker that does not
// answer leaves a note and no reading: the log is reported, never judged.
func (c *Run) readKafkaLog(ctx context.Context, when string) *measure.KafkaLog {
	held, err := measure.LogSize(ctx, c.broker)
	if err != nil {
		c.notes = append(c.notes, fmt.Sprintf("The Kafka log was not read %s of the chain, so the report has no growth for it: %v", when, err))
		return nil
	}
	return &held
}
